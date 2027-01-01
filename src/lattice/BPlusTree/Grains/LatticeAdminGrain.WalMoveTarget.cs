using System.Buffers;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Operations;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The copy of a WAL move, and the check that the target holds the source's records and
/// no others (issue #7017). As much of both as possible is done while the source still
/// serves, so that the time it is fenced does not grow with its log.
/// </summary>
/// <remarks>
/// A resumed copy continues past the highest offset the target holds, so all of it
/// must be the source's. Comparing it takes as long as the log is long, and with the
/// source fenced it would outlast the lease at every attempt. So it is compared
/// while the source still serves, by reading only, and a fenced source is compared
/// only above that. What was compared cannot change afterwards:
/// <list type="bullet">
///   <item><description>A record either log returns is committed, and no provider
///     writes another one at its offset.</description></item>
///   <item><description>An offset neither log holds below a record both hold stays
///     empty. The target took that record when every offset below it was settled on the
///     source, or gave it to the source so: a copy goes as far as a quiesced tail, or as
///     the head below which the source has no append left open
///     (<see cref="IWalShardGrain.GetPublishedHeadAsync"/>).</description></item>
///   <item><description>A trim only removes records from below. The fenced move reads
///     both lowest offsets again.</description></item>
///   <item><description>The target's <see cref="IWalStorageProvider.ReconcileAsync"/>,
///     which comes before every copy, can commit an append that was left half-written.
///     That one lies above everything the target returned before: a failed append ends
///     its attempt, the next attempt reconciles before it copies, and what a former home
///     left half-written lies above its settled tail. The comparison after it covers
///     it.</description></item>
/// </list>
/// A difference found while the source serves decides nothing: the remembered offset
/// stays below it, and the fenced move finds it again. The record at the remembered
/// offset is compared once more by every check that starts there, which catches a log
/// that was purged and filled anew.
/// <para>
/// Then what the target lacks is copied in rounds, each up to the source's published
/// head, until less than a page is left or the writers keep up. With the source fenced
/// the move copies what was written since.
/// </para>
/// <para>
/// No fence is held during that, so a coordinator left over from a lost silo can still be
/// copying when its successor has moved the log. It looks at the placement before each
/// round, and what it does to the target in between harms no log that is live there: the
/// reconcile is made for a second writer and deletes nothing that one may still commit,
/// the trim removes only what the log's readers had released on the source before the
/// move, and every offset it copies lies at or below that log's highest, where a store
/// refuses an append, also once the record there has been trimmed. How far the source was
/// released is read before the placement, because a source that is no longer the partition's
/// log can be reclaimed.
/// </para>
/// </remarks>
internal sealed partial class LatticeAdminGrain
{
    /// <summary>How long a copy waits for its appends before it gives up remembering them.</summary>
    private static readonly TimeSpan RememberCopiedTimeout = TimeSpan.FromSeconds(5);

    /// <summary>A partition's log on one provider key, as the target of a move from another.</summary>
    private readonly record struct MoveTargetId(string PhysicalTreeId, int Partition, string SourceKey, string TargetKey);

    /// <summary>
    /// The outcome of a comparison: the highest offset at which both logs hold the same
    /// record (<c>-1</c> when none was compared), the first offset at which they differ,
    /// if any, and the lowest offset the source kept when it was trimmed past the
    /// comparison (<c>-1</c> when it was not).
    /// </summary>
    private readonly record struct MoveTargetCheck(long MatchedThrough, long? DivergentAt, long TrimmedTo);

    /// <summary>
    /// The offset through which each target was found to hold the source's records. It
    /// is a saving only: an activation that has lost it compares once more from the
    /// source's lowest offset.
    /// </summary>
    private readonly Dictionary<MoveTargetId, long> _checkedMoveTargets = [];

    /// <summary>One attempt's copy of a log, and how far it has come.</summary>
    private sealed class LogCopyAttempt
    {
        public required MoveTargetId Id { get; init; }
        public required IWalStorageProvider Source { get; init; }
        public required IWalStorageProvider Target { get; init; }
        public required IWalRecordEncoder Encoder { get; init; }
        public required int PageSize { get; init; }

        /// <summary>The lowest offset the source retains, or -1 when it is not known yet.</summary>
        public long SourceLowest { get; set; } = -1;

        /// <summary>The first offset copied, or -1.</summary>
        public long From { get; set; } = -1;

        /// <summary>The last offset copied, or -1.</summary>
        public long Through { get; set; } = -1;
    }

    /// <summary>
    /// What a coming move can do while its source still serves: it compares what the
    /// target holds, and copies what the target lacks. <see langword="null"/> when the
    /// partition is already at the target.
    /// </summary>
    private async Task<LogCopyAttempt?> CopyMoveAheadAsync(
        ILatticeRegistry registry,
        string physicalTreeId,
        int partition,
        string targetProviderKey,
        LatticeOptionsResolver resolver,
        IWalRecordEncoder encoder,
        WalMoveOptions opts,
        CancellationToken cancellationToken)
    {
        var pin = await registry.GetWalPlacementAsync(physicalTreeId);
        var id = new MoveTargetId(physicalTreeId, partition, pin.ResolveKey(partition), targetProviderKey);
        if (string.Equals(id.SourceKey, id.TargetKey, StringComparison.Ordinal))
        {
            return null;
        }

        var (source, _) = resolver.ResolveWalProvider(physicalTreeId, pin, partition);
        var (target, _) = resolver.ResolveWalProvider(
            physicalTreeId, pin.WithPartition(partition, targetProviderKey, pin.Version), partition);
        var copy = new LogCopyAttempt { Id = id, Source = source, Target = target, Encoder = encoder, PageSize = opts.EffectiveCopyPageSize };
        try
        {
            if (await target.GetLowestOffsetAsync(physicalTreeId, partition, cancellationToken) < 0
                || await CompareMoveAheadAsync(copy, cancellationToken))
            {
                await CopyMoveRoundsAsync(registry, copy, cancellationToken);
            }
        }
        catch (InvalidOperationException ex) when (ex is not LatticeSaturatedException)
        {
            // A refusal is the fenced move's to make, with a source that stands still.
            logger.LogDebug(
                ex, "WAL move of {TreeId}/{Partition} copies the rest with its source fenced.", physicalTreeId, partition);
        }

        return copy;
    }

    /// <summary>Compares the two logs by reading only and remembers how far they agree.</summary>
    /// <returns>Whether all the target holds is the source's.</returns>
    private async Task<bool> CompareMoveAheadAsync(LogCopyAttempt copy, CancellationToken cancellationToken)
    {
        var id = copy.Id;
        var lowest = await copy.Source.GetLowestOffsetAsync(id.PhysicalTreeId, id.Partition, cancellationToken);
        var through = await copy.Target.GetHighestOffsetAsync(id.PhysicalTreeId, id.Partition, cancellationToken);
        if (lowest < 0 || lowest > through)
        {
            return true;
        }

        var from = MoveTargetCheckStart(id, lowest, through);
        var check = await CompareAsync();
        if (check.MatchedThrough < 0 && from > lowest)
        {
            // Not the logs that were compared before.
            _checkedMoveTargets.Remove(id);
            from = lowest;
            check = await CompareAsync();
        }

        if (check.MatchedThrough >= 0)
        {
            _checkedMoveTargets[id] = check.MatchedThrough;
        }

        return check.DivergentAt is null;

        Task<MoveTargetCheck> CompareAsync() => CompareMoveTargetAsync(
            copy, from, through,
            onPage: reached => ReportMoveProgressAsync(
                LatticeMaintenanceProgress.Verifying, reached - from + 1, through - from + 1, LatticeMaintenanceProgress.Entries),
            cancellationToken);
    }

    /// <summary>
    /// Copies what the target lacks while the source serves, as far as no append is open
    /// below. Each round has only what was written during the one before it.
    /// </summary>
    private async Task CopyMoveRoundsAsync(ILatticeRegistry registry, LogCopyAttempt copy, CancellationToken cancellationToken)
    {
        var (treeId, partition) = (copy.Id.PhysicalTreeId, copy.Id.Partition);
        var wal = grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{partition}");
        var (cursor, before) = (-1L, long.MaxValue);
        for (var isReady = false; ; isReady = true)
        {
            long through;
            try
            {
                through = await wal.GetPublishedHeadAsync(cancellationToken) - 1;
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
                return;
            }

            if (through < copy.PageSize)
            {
                return;
            }

            var lowest = await copy.Source.GetLowestOffsetAsync(treeId, partition, cancellationToken);
            if (!isReady)
            {
                cursor = await copy.Target.GetHighestOffsetAsync(treeId, partition, cancellationToken);
            }

            var left = through - Math.Max(cursor, lowest - 1);
            if (lowest < 0 || left <= copy.PageSize || left >= before)
            {
                return;
            }

            // No fence is held yet. A coordinator that another one has replaced stops here
            // once the partition lives at the target.
            if ((await registry.GetWalPlacementAsync(treeId)).ResolveKey(partition) != copy.Id.SourceKey)
            {
                return;
            }

            before = left;
            if (!isReady)
            {
                copy.SourceLowest = lowest;
                cursor = await SettleMoveTargetAsync(copy, through, cancellationToken);
            }

            cursor = await CopyMoveRangeAsync(copy, cursor, through, cancellationToken);
            await RememberCopiedAsync(copy, cancellationToken);
        }
    }

    /// <summary>
    /// Makes the target ready for a copy that continues after what it holds: settles what an
    /// earlier attempt left half-written, checks that it holds the source's records and no
    /// others, and reserves its trim floor. Returns the offset after which the copy starts.
    /// </summary>
    /// <exception cref="InvalidOperationException">The target holds something else.</exception>
    private async Task<long> SettleMoveTargetAsync(LogCopyAttempt copy, long sourceHighest, CancellationToken cancellationToken)
    {
        var (treeId, partition) = (copy.Id.PhysicalTreeId, copy.Id.Partition);

        // No WAL grain opens the target, so nothing else settles what an
        // earlier attempt left half-written there; its rows would refuse
        // every append at their offsets (issue #7017).
        await copy.Target.ReconcileAsync(treeId, partition, cancellationToken);
        var targetHighest = await copy.Target.GetHighestOffsetAsync(treeId, partition, cancellationToken);
        if (!WalMoveResumeCore.IsTargetCleanPrefix(targetHighest, sourceHighest))
        {
            throw new InvalidOperationException(
                $"WAL move of {treeId}/{partition} aborted: the target already holds offset "
                + $"{targetHighest}, beyond the source highest {sourceHighest}. The target is not a clean "
                + "prefix of the source; resolve the divergence before retrying.");
        }

        var targetLowest = targetHighest < 0
            ? -1
            : await copy.Target.GetLowestOffsetAsync(treeId, partition, cancellationToken);
        if (targetHighest >= copy.SourceLowest)
        {
            if (!WalMoveResumeCore.TargetHoldsResumedPrefix(targetHighest, targetLowest, copy.SourceLowest))
            {
                throw new InvalidOperationException(
                    $"WAL move of {treeId}/{partition} aborted: the target's high-water mark "
                    + $"{targetHighest} covers source offsets from {copy.SourceLowest} that the target no longer "
                    + $"holds (its lowest live offset is {targetLowest}), typically because it was reclaimed "
                    + "after an earlier placement. Resuming past that mark would skip live entries. Move to a "
                    + $"different provider key, or retry once the source's retained range starts above {targetHighest}.");
            }

            // The copy resumes past everything the target holds, so all of it
            // must be the source's. The target may hold a write left over from
            // an earlier placement, at an offset the source has since given to
            // another record, or miss a record below one it holds. Checked on
            // every attempt: the reconcile above commits a leftover once, and
            // only the first attempt would see it as new.
            var check = await CompareMoveTargetAsync(
                copy, MoveTargetCheckStart(copy.Id, copy.SourceLowest, targetHighest), targetHighest, onPage: null, cancellationToken);
            if (check.DivergentAt is { } divergent)
            {
                throw new InvalidOperationException(
                    $"WAL move of {treeId}/{partition} aborted: the target does not hold the source's record at "
                    + $"offset {divergent}, although it holds records up to {targetHighest}. They were left by an "
                    + "earlier placement or an interrupted move. The pin was not flipped; the source remains live. Move to "
                    + $"a different provider key, or reclaim this partition on provider key '{copy.Id.TargetKey}' "
                    + $"({nameof(ReclaimMovedWalSourceAsync)}) and retry once the source's retained range starts above "
                    + $"{targetHighest}.");
            }

            copy.SourceLowest = Math.Max(copy.SourceLowest, check.TrimmedTo);
        }

        // Read after the source's lowest offset: a log that is the partition's is trimmed only as far as it was consumed. Once another
        // activation has finished this move, the source can be reclaimed, and the target takes the partition's writes.
        var pin = await grainFactory.GetLatticeRegistry().GetWalPlacementAsync(treeId);
        if (!string.Equals(pin.ResolveKey(partition), copy.Id.SourceKey, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"WAL move of {treeId}/{partition} aborted: the partition is no longer on provider key '{copy.Id.SourceKey}'.");
        }

        if (WalMoveResumeCore.NeedsFloorReserve(targetHighest, copy.SourceLowest)
            || (targetLowest >= 0 && targetLowest < copy.SourceLowest))
        {
            // Reserve the destination trim floor so the first append's
            // offset (the source's lowest) is contiguous with the reserved point, and
            // so the target keeps nothing below the source's floor, which
            // the check above has nothing to compare with.
            await copy.Target.TrimAsync(treeId, partition, copy.SourceLowest - 1, cancellationToken);
        }

        return WalMoveResumeCore.ResumeCursor(copy.SourceLowest, targetHighest);
    }

    /// <summary>
    /// Copies source entries with offset in
    /// <c>(<paramref name="fromExclusive"/>, <paramref name="throughInclusive"/>]</c> to the
    /// target, preserving offsets, and returns the new exclusive cursor. No append of the
    /// source may be open at or below <paramref name="throughInclusive"/>.
    /// A page can hold more entries than the target accepts in one append
    /// (the Azure Table provider caps a call at its 100-action transaction),
    /// so each page is written as dense runs of at most that many entries.
    /// </summary>
    private async Task<long> CopyMoveRangeAsync(LogCopyAttempt copy, long fromExclusive, long throughInclusive, CancellationToken cancellationToken)
    {
        var (treeId, partition) = (copy.Id.PhysicalTreeId, copy.Id.Partition);
        var maxAppend = copy.Target.MaxAppendBatchEntries;
        var cursor = fromExclusive;
        while (cursor < throughInclusive)
        {
            var page = await copy.Source.ReadEncodedAsync(treeId, partition, cursor, copy.PageSize, copy.Encoder, cancellationToken);
            var count = page.Offsets.Length;
            while (count > 0 && page.Offsets.Span[count - 1] > throughInclusive)
            {
                count--;
            }

            if (count == 0)
            {
                // Every entry up to throughInclusive is settled, so the source must
                // yield entries up to there. An empty page short of it
                // means the copy cannot reach the tail it is cutting over
                // (a suffix not yet readable from the source, or trimmed
                // under the copy). Fail closed here rather than lean on
                // the optional verification: with VerifyAfterCopy off, a
                // short copy would flip the pin and the target would
                // re-issue offsets the source already holds (#5466).
                throw new InvalidOperationException(
                    $"WAL move of {treeId}/{partition} aborted: the copy reached offset {cursor} but the "
                    + $"source returned no entries past it, short of the quiesced highest offset {throughInclusive}. "
                    + "The pin was not flipped; the source remains live; retry.");
            }

            for (var start = 0; start < count;)
            {
                var length = WalMoveResumeCore.CopyChunkLength(page.Offsets.Span[..count], start, maxAppend);
                await copy.Target.AppendEncodedBatchAsync(
                    treeId, partition, page.EncodedEntries.Slice(start, length), page.Offsets.Slice(start, length), copy.Encoder, cancellationToken);
                if (copy.From < 0)
                {
                    copy.From = page.Offsets.Span[start];
                }

                copy.Through = page.Offsets.Span[start + length - 1];
                start += length;
            }

            cursor = copy.Through;

            // Units are offsets of the live tail: a resumed copy counts the
            // prefix an earlier attempt already landed as done.
            var floor = copy.SourceLowest >= 0 && copy.SourceLowest <= copy.From ? copy.SourceLowest : copy.From;
            await ReportMoveProgressAsync(
                LatticeMaintenanceProgress.Copying,
                copy.Through - floor + 1,
                Math.Max(throughInclusive, copy.Through) - floor + 1,
                LatticeMaintenanceProgress.Entries);
        }

        return cursor;
    }

    /// <summary>Where a comparison of the target starts: at the remembered offset, or at the source's lowest.</summary>
    private long MoveTargetCheckStart(MoveTargetId id, long sourceLowest, long targetHighest) =>
        _checkedMoveTargets.TryGetValue(id, out var through) && through > sourceLowest && through <= targetHighest
            ? through
            : sourceLowest;

    /// <summary>
    /// Remembers what was copied, so that neither the fenced move nor the next attempt compares it.
    /// A returned append counts only once it is readable: a provider can lose one it
    /// returned before its commit. Never throws.
    /// </summary>
    private async Task RememberCopiedAsync(LogCopyAttempt copy, CancellationToken cancellationToken)
    {
        var id = copy.Id;
        if (copy.Through < 0 || cancellationToken.IsCancellationRequested)
        {
            return;
        }

        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(RememberCopiedTimeout);
            await copy.Target.WaitForAppendVisibilityAsync(id.PhysicalTreeId, id.Partition, timeout.Token);
            _checkedMoveTargets[id] = copy.Through;
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "What a WAL move of {TreeId}/{Partition} copied to '{Target}' is not known to be readable; it is compared again.",
                id.PhysicalTreeId, id.Partition, id.TargetKey);
        }
    }

    /// <summary>
    /// Compares the two logs over <c>[<paramref name="fromInclusive"/>, <paramref name="throughInclusive"/>]</c>.
    /// They differ at an offset that only one of them holds, or that they hold with
    /// different content. An offset neither holds is a hole of the source and is not a
    /// difference, and neither is one the source has trimmed since the comparison began.
    /// </summary>
    private static async Task<MoveTargetCheck> CompareMoveTargetAsync(
        LogCopyAttempt copy, long fromInclusive, long throughInclusive, Func<long, ValueTask>? onPage, CancellationToken cancellationToken)
    {
        var (source, target, encoder, pageSize) = (copy.Source, copy.Target, copy.Encoder, copy.PageSize);
        var (physicalTreeId, partition) = (copy.Id.PhysicalTreeId, copy.Id.Partition);
        long matched = -1, trimmedTo = -1;
        WalShardEncodedPage sourcePage = default, targetPage = default;
        int sourceIndex = 0, targetIndex = 0;
        long sourceCursor = fromInclusive - 1, targetCursor = fromInclusive - 1;
        while (true)
        {
            if (sourceIndex == sourcePage.Offsets.Length && sourceCursor < throughInclusive)
            {
                if (onPage is not null && matched >= 0)
                {
                    await onPage(matched);
                }
                sourcePage = await source.ReadEncodedAsync(
                    physicalTreeId, partition, sourceCursor, pageSize, encoder, cancellationToken);
                sourceIndex = 0;
                sourceCursor = sourcePage.Offsets.Length == 0 ? throughInclusive : sourcePage.Offsets.Span[^1];
            }
            if (targetIndex == targetPage.Offsets.Length && targetCursor < throughInclusive)
            {
                targetPage = await target.ReadEncodedAsync(
                    physicalTreeId, partition, targetCursor, pageSize, encoder, cancellationToken);
                targetIndex = 0;
                targetCursor = targetPage.Offsets.Length == 0 ? throughInclusive : targetPage.Offsets.Span[^1];
            }

            var sourceOffset = OffsetAt(sourcePage, sourceIndex, throughInclusive);
            var targetOffset = OffsetAt(targetPage, targetIndex, throughInclusive);
            if (sourceOffset is null && targetOffset is null)
            {
                return new MoveTargetCheck(matched, DivergentAt: null, trimmedTo);
            }

            if (targetOffset is { } extra && (sourceOffset is null || sourceOffset > extra))
            {
                var lowest = await source.GetLowestOffsetAsync(physicalTreeId, partition, cancellationToken);
                if (lowest < 0)
                {
                    return new MoveTargetCheck(matched, DivergentAt: null, TrimmedTo: throughInclusive + 1);
                }
                if (lowest <= extra)
                {
                    return new MoveTargetCheck(matched, extra, trimmedTo);
                }

                trimmedTo = lowest;
                sourcePage = targetPage = default;
                sourceIndex = targetIndex = 0;
                sourceCursor = targetCursor = lowest - 1;
                continue;
            }

            if (sourceOffset != targetOffset
                || !IsSameRecord(
                    sourcePage.EncodedEntries.Span[sourceIndex++], targetPage.EncodedEntries.Span[targetIndex++], encoder))
            {
                return new MoveTargetCheck(matched, sourceOffset, trimmedTo);
            }

            matched = sourceOffset!.Value;
        }

        static long? OffsetAt(WalShardEncodedPage page, int index, long throughInclusive) =>
            index < page.Offsets.Length && page.Offsets.Span[index] <= throughInclusive ? page.Offsets.Span[index] : null;
    }

    /// <summary>
    /// Whether two encoded records are the same record. A provider that stores
    /// decoded records re-encodes them on read, so bytes an older release wrote can
    /// differ while the record does not; differing bytes are compared re-encoded.
    /// </summary>
    private static bool IsSameRecord(ArraySegment<byte> left, ArraySegment<byte> right, IWalRecordEncoder encoder)
    {
        return left.AsSpan().SequenceEqual(right) || Reencode(left).AsSpan().SequenceEqual(Reencode(right));

        byte[] Reencode(ArraySegment<byte> encoded)
        {
            var writer = new ArrayBufferWriter<byte>(Math.Max(1, encoded.Count));
            encoder.Encode(encoder.Decode(encoded), writer);
            return writer.WrittenSpan.ToArray();
        }
    }
}
