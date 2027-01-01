using System.Buffers;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Operations;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The check that the target of a WAL move holds the source's records and no others
/// (issue #7017), and what the coordinator remembers of it between attempts.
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
///     empty. The target took that record from a source that was quiesced above it, or
///     gave it to the source so, and a quiesce settles every offset below its
///     tail.</description></item>
///   <item><description>A trim only removes records from below. The fenced move reads
///     both lowest offsets again.</description></item>
/// </list>
/// A difference found while the source serves decides nothing: the remembered offset
/// stays below it, and the fenced move finds it again. The record at the remembered
/// offset is compared once more by every check that starts there, which catches a log
/// that was purged and filled anew.
/// </remarks>
internal sealed partial class LatticeAdminGrain
{
    /// <summary>How long a failed attempt waits for its appends before it gives up remembering them.</summary>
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

    /// <summary>
    /// Compares what the target of a coming move holds with its source while the source
    /// still serves, and remembers how far they agree. Reads only. Does nothing when the
    /// partition is already at the target or the target holds nothing the source retains.
    /// </summary>
    private async Task CheckMoveTargetAheadAsync(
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
            return;
        }

        var (source, _) = resolver.ResolveWalProvider(physicalTreeId, pin, partition);
        var (target, _) = resolver.ResolveWalProvider(
            physicalTreeId, pin.WithPartition(partition, targetProviderKey, pin.Version), partition);
        if (await target.GetLowestOffsetAsync(physicalTreeId, partition, cancellationToken) < 0)
        {
            return;
        }

        var lowest = await source.GetLowestOffsetAsync(physicalTreeId, partition, cancellationToken);
        var through = await target.GetHighestOffsetAsync(physicalTreeId, partition, cancellationToken);
        if (lowest < 0 || lowest > through)
        {
            return;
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

        Task<MoveTargetCheck> CompareAsync() => CompareMoveTargetAsync(
            source, target, physicalTreeId, partition, from, through, opts.EffectiveCopyPageSize, encoder,
            onPage: reached => ReportMoveProgressAsync(
                LatticeMaintenanceProgress.Verifying, reached - from + 1, through - from + 1, LatticeMaintenanceProgress.Entries),
            cancellationToken);
    }

    /// <summary>Where a comparison of the target starts: at the remembered offset, or at the source's lowest.</summary>
    private long MoveTargetCheckStart(MoveTargetId id, long sourceLowest, long targetHighest) =>
        _checkedMoveTargets.TryGetValue(id, out var through) && through > sourceLowest && through <= targetHighest
            ? through
            : sourceLowest;

    /// <summary>
    /// Remembers what a failed attempt copied, so that the next one does not compare it.
    /// A returned append counts only once it is readable: a provider can lose one it
    /// returned before its commit. Never throws.
    /// </summary>
    private async Task RememberCopiedAsync(
        IWalStorageProvider target, MoveTargetId id, long copiedThrough, CancellationToken cancellationToken)
    {
        if (copiedThrough < 0 || cancellationToken.IsCancellationRequested)
        {
            return;
        }

        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(RememberCopiedTimeout);
            await target.WaitForAppendVisibilityAsync(id.PhysicalTreeId, id.Partition, timeout.Token);
            _checkedMoveTargets[id] = copiedThrough;
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "What an aborted WAL move of {TreeId}/{Partition} copied to '{Target}' is not known to be readable; the next attempt compares it.",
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
        IWalStorageProvider source,
        IWalStorageProvider target,
        string physicalTreeId,
        int partition,
        long fromInclusive,
        long throughInclusive,
        int pageSize,
        IWalRecordEncoder encoder,
        Func<long, ValueTask>? onPage,
        CancellationToken cancellationToken)
    {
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
