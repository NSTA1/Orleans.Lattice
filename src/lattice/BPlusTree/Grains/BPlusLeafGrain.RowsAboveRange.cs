using Microsoft.Extensions.Logging;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Issue #7040: rows a leaf holds at or above its own upper bound.
/// <para>
/// A division moves them away, but a leaf interrupted in its next division can open from a
/// snapshot that is older than both. The rows are then live here again, whatever their new owner
/// has done to them since. A read by key never finds them, but a scan returns them and so hides
/// the owner's own keys that sort before them, and a copy of the tree brings them back.
/// </para>
/// <para>
/// An unfinished bulk append leaves such rows here on purpose until it has handed them over, and
/// only the shard root knows of it. So the leaf asks it, and only when it holds such a row. A
/// row stored here because the chain named no next leaf is the only copy of a write, and stays.
/// </para>
/// <para>
/// A leaf whose range is empty is the exception. v10.6.0 could divide a leaf twice at one key: the second
/// new leaf got no range, but the parent sent the moved keys there, and v10.6.0 stored counter increases on it
/// without checking the range. No division left an old copy on such a leaf, so its rows are the only ones, and
/// it hands them to the leaf that owns their keys.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// How long a leaf waits for its shard root and its next leaf before it drops such rows. A count or a scan waits
    /// for it, and the next leaf may itself be waiting for this one.
    /// </summary>
    private static readonly TimeSpan RowOwnerAnswerLimit = TimeSpan.FromSeconds(2);

    /// <summary>How long counts and scans answer with such rows before they ask again, after an answer that did not come or did not help.</summary>
    private static readonly TimeSpan RowOwnerSilencePause = TimeSpan.FromSeconds(30);

    /// <summary>The <see cref="Environment.TickCount64"/> from which a count or a scan looks for rows above the range.</summary>
    private long _lookForRowsAboveRangeFrom;

    /// <summary>The leaf that owns the keys from this leaf's upper bound on, if the chain names one.</summary>
    private GrainId? NextOwner
    {
        get
        {
            // While a division is open the bound is the one from before it, and so is its next leaf.
            var next = HasInterruptedSplit && state.State.SplitKey != state.State.HighKeyExclusive
                ? state.State.OldNextSibling
                : state.State.NextSibling;
            return next == context.GrainId ? null : next;
        }
    }

    private bool HoldsRowsAboveRange =>
        state.State.HighKeyExclusive is { } high
        && NextOwner is not null
        && Cache.HasKeyAtOrAboveWithoutHydrating(high);

    /// <summary>
    /// Whether the leaf's range covers no key. Never for a leaf that divides now, or whose range is not set yet.
    /// </summary>
    private bool RangeIsEmpty =>
        state.State is { LowKeyInclusive: { } low, HighKeyExclusive: { } high }
        && string.CompareOrdinal(low, high) >= 0
        && !HasInterruptedSplit;

    /// <summary>
    /// Drops the rows at or above the upper bound. The caller holds <c>_splitGate</c>, so the
    /// bound cannot change meanwhile. Never throws: a leaf that cannot ask keeps the rows.
    /// </summary>
    /// <returns>Whether the leaf holds no such row now.</returns>
    private async Task<bool> DropRowsAboveRangeAsync()
    {
        if (!HoldsRowsAboveRange)
            return true;
        if (state.State.TreeId is null || RangeIsEmpty)
            return false;

        try
        {
            if ((await DivisionShardRoot().GetSamplingStatusAsync().WaitAsync(RowOwnerAnswerLimit)).HasPendingBulkOperation)
                return false;

            // Without the leaf that begins at the bound the chain is damaged, and a resumed division may have left
            // the only copy here (issue #7084).
            var next = grainFactory.GetGrain<IBPlusLeafGrain>(NextOwner!.Value);
            if ((await next.GetKeyRangeAndNextSiblingAsync().WaitAsync(RowOwnerAnswerLimit)).KeyRange.LowKeyInclusive != state.State.HighKeyExclusive)
            {
                PauseLookingForRowsAboveRange();
                return false;
            }
        }
        catch (Exception ex)
        {
            PauseLookingForRowsAboveRange();
            LogRowsAboveRange(LogLevel.Debug, ex, "keeps rows above its range: its shard root or its next leaf did not say whether another leaf has them");
            return false;
        }

        List<string> above = [];
        foreach (var (key, _) in Cache.EnumerateRange(state.State.HighKeyExclusive!, null))
            above.Add(key);
        foreach (var key in above)
            RemoveEntry(key);
        BumpLocalRevision();
        LogRowsAboveRange(LogLevel.Information, null, "dropped rows above its range that an earlier division had moved away");
        return true;
    }

    /// <summary>Whether the shard root has an unfinished bulk append, or does not say. Never throws.</summary>
    private async Task<bool> MayOweRowsToABulkAppendAsync()
    {
        if (state.State.TreeId is null)
            return false;

        try
        {
            return (await DivisionShardRoot().GetSamplingStatusAsync().WaitAsync(RowOwnerAnswerLimit)).HasPendingBulkOperation;
        }
        catch (Exception ex)
        {
            LogRowsAboveRange(LogLevel.Debug, ex, "opens with rows that a division has moved: its shard root did not say whether a bulk append still needs one", issue: 7048);
            return true;
        }
    }

    private void PauseLookingForRowsAboveRange() =>
        _lookForRowsAboveRangeFrom = Environment.TickCount64 + (long)RowOwnerSilencePause.TotalMilliseconds;

    /// <summary>
    /// Drops the rows above the range before a count or a scan answers, which would return them too. They come back
    /// only when the leaf opens, from a snapshot or from the log of a bulk append that broke off, or when its bound
    /// moves. So this looks once for each of these, and a healthy leaf pays one comparison per read. A leaf that gets
    /// no answer returns them, as before, and asks again after a pause; one with an unfinished bulk append asks again
    /// at the next read.
    /// </summary>
    private ValueTask SettleRowsAboveRangeAsync() =>
        Environment.TickCount64 < _lookForRowsAboveRangeFrom ? CompareEndWithNextLeafAsync() : new ValueTask(LookForRowsAboveRangeAsync());

    private async Task LookForRowsAboveRangeAsync()
    {
        // The watchdog hands on the rows of an empty range: that writes, which a read must not wait for.
        if (RangeIsEmpty || !HoldsRowsAboveRange)
            _lookForRowsAboveRangeFrom = long.MaxValue;
        else
            await TryDropRowsAboveRangeAsync();

        // A scan takes the next leaf for one it has passed if it reads that one's keys here, and a count counts them twice (issue #7087).
        await CompareEndWithNextLeafAsync();
    }

    /// <summary>
    /// As <see cref="DropRowsAboveRangeAsync"/>, unless something else holds the gate. It is held from the question to
    /// the shard root until the rows are gone, so no bulk append can narrow the leaf in between and owe them.
    /// </summary>
    private async Task TryDropRowsAboveRangeAsync()
    {
        if (!HoldsRowsAboveRange)
            return;
        if (RangeIsEmpty)
        {
            await HandOnRowsOfAnEmptyRangeAsync();
            return;
        }

        // The watchdog of a leaf that has just opened drops them as well. A read that comes meanwhile must not answer with them.
        if (_dropsRowsAboveRange is { IsCompleted: false } running)
        {
            await running;
            return;
        }

        if (!_splitGate.Wait(0))
            return;

        await (_dropsRowsAboveRange = DropAndReleaseAsync());

        async Task DropAndReleaseAsync()
        {
            try
            {
                await DropRowsAboveRangeAsync();
            }
            finally
            {
                _splitGate.Release();
            }
        }
    }

    /// <summary>The clean-up of <see cref="TryDropRowsAboveRangeAsync"/> under way, if any.</summary>
    private Task? _dropsRowsAboveRange;

    /// <summary>
    /// Hands every row of a leaf with an empty range to the leaf that owns its key, and drops it here once that leaf
    /// has it. A counter is joined there with what the owner holds. Never throws: the rows stay until it succeeds.
    /// </summary>
    /// <remarks>
    /// Without <c>_splitGate</c>: the owner can divide and publish to a parent that waits for this leaf's gate.
    /// The rows cannot change meanwhile, because this leaf passes on every write of a key above its range.
    /// </remarks>
    private Task HandOnRowsOfAnEmptyRangeAsync() =>
        _handOn is { IsCompleted: false } running ? running : _handOn = HandOnRowsOnceAsync();

    /// <summary>The hand-over under way, if any. A second caller waits for it: two at once could send a counter twice, one of them after a delete.</summary>
    private Task? _handOn;

    /// <summary>How often this activation has dropped rows it had handed on, and how many of these the stored snapshot reflects.</summary>
    private int _handOns;
    private int _handOnsStored;

    /// <summary>
    /// Whether the stored snapshot may still have rows that were handed on. No position in the log has moved, so this
    /// is a reason of its own to store one.
    /// </summary>
    private bool HasHandOnToStore => _handOns != _handOnsStored;

    private async Task HandOnRowsOnceAsync()
    {
        if (state.State.TreeId is null)
            return;

        try
        {
            var root = DivisionShardRoot();
            if ((await root.GetSamplingStatusAsync()).HasPendingBulkOperation)
                return;

            var rows = new Dictionary<string, LwwValue<byte[]>>();
            foreach (var (key, row) in Cache.EnumerateRange(state.State.HighKeyExclusive!, null))
                rows[key] = row;
            var toSend = await JoinedWithTheirOwnersAsync(rows);
            var partitionCount = (await GetOptionsAsync()).WalPartitions;
            Dictionary<string, LwwValue<byte[]>> notSent;
            SplitResult? division;
            using (LatticeMaintenanceContext.BeginScope())
            using (LatticeCrdtJoinMergeContext.BeginScope())
                (notSent, division) = await ForwardOutOfSpanMergeAsync(toSend, isCrossShardMigration: false, IsHandOffGateOpen() ? WalRoutingStamp.None : WalRoutingStamp.Unstamped);

            // A leaf that has read nothing of its log has no snapshot to open from and cannot store one.
            var canStoreSnapshot = Enumerable.Range(0, ResolveCoveragePartitionCount(partitionCount))
                .Any(p => IsPartitionProvenCheckpointed(p) || DurableSnapshotCoverageForPartition(p) >= 0);
            foreach (var (key, row) in rows)
            {
                if (!notSent.ContainsKey(key) && Cache.TryPeekRow(key, out var held, out _) && held.Timestamp == row.Timestamp)
                    RemoveEntry(key);
            }

            if (canStoreSnapshot)
                _handOns++;
            BumpLocalRevision();
            LogRowsAboveRange(LogLevel.Information, null, "handed the rows of its empty range to the leaf that owns them", issue: 7085);

            // Stored at once. Opened again from its older snapshot, the leaf would hand the same rows on again, perhaps
            // when the owner has deleted a key and compaction has removed that delete: the key would come back.
            // If the store does not keep it, the watchdog tries again.
            await TryCaptureSnapshotForAdvisoryAsync();
            if (HasHandOnToStore && _divisionWatchdog is null)
                TryArmDivisionWatchdog(DivisionWatchdogInitialDelay);
            if (division is not null)
                await root.LinkLeafSplitFromCaptureAsync(division);
        }
        catch (Exception ex)
        {
            LogRowsAboveRange(LogLevel.Warning, ex, "holds rows above its empty range and could not hand all of them to the leaf that owns them. It tries again", issue: 7085);
        }
    }

    /// <summary>
    /// Finishes the hand-over before this leaf passes on a call whose answer depends on the row (issue #7085): a delete,
    /// or a write with a condition. The owner would find no row, and the row would come later. Costs a healthy leaf one
    /// comparison of its bounds.
    /// </summary>
    private ValueTask HandOnBeforePassingOnAsync() =>
        RangeIsEmpty && HoldsRowsAboveRange ? new ValueTask(HandOnOrFailAsync()) : ValueTask.CompletedTask;

    private async Task HandOnOrFailAsync()
    {
        await HandOnRowsOfAnEmptyRangeAsync();
        if (HoldsRowsAboveRange)
        {
            throw new TimeoutException(
                $"Leaf {context.GrainId} of tree '{state.State.TreeId}' still holds rows of another leaf and could not hand them over (issue #7085). The call was not carried out; repeat it.");
        }
    }

    /// <summary>
    /// The rows to hand on, each counter joined with what its owner holds. The owner joins as well, but only if it knows
    /// that its row is a counter. One that got the row by a division may not, and would keep the newer row alone.
    /// </summary>
    private async Task<Dictionary<string, LwwValue<byte[]>>> JoinedWithTheirOwnersAsync(Dictionary<string, LwwValue<byte[]>> rows)
    {
        var joined = new Dictionary<string, LwwValue<byte[]>>(rows.Count);
        IBPlusLeafGrain? owner = null;
        string? ownedBelow = null;
        foreach (var (key, row) in rows.OrderBy(row => row.Key, StringComparer.Ordinal))
        {
            while (owner is null || (ownedBelow is not null && string.CompareOrdinal(key, ownedBelow) >= 0))
            {
                var next = owner is null ? NextOwner : await owner.GetNextSiblingAsync();
                if (next is not { } id)
                    throw new InvalidOperationException($"The chain names no leaf that owns '{key}'.");
                owner = grainFactory.GetGrain<IBPlusLeafGrain>(id);
                ownedBelow = (await owner.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive;
            }

            // An owner that knows the kind joins better: it also knows which deletes lie under its row.
            joined[key] = await owner.GetRawEntryAsync(key) is { MergeMode: null } held ? JoinedWith(key, row, held.ToLwwValue()) : row;
        }

        return joined;
    }

    private LwwValue<byte[]> JoinedWith(string key, in LwwValue<byte[]> row, in LwwValue<byte[]> held)
    {
        try
        {
            // Just above both, so that a delete or a write the owner takes meanwhile is still the newer one.
            return TryJoinMigratedCrdtRow(key, row, held, told: null, knowsDeletes: false, out var both, out _)
                ? both with { Timestamp = TreeShardConsolidationGrain.JustAbove(row.Timestamp > held.Timestamp ? row.Timestamp : held.Timestamp) }
                : row;
        }
        catch (Exception ex) when (ex is not LatticeCrdtShapeNotRegisteredException)
        {
            // The owner holds a plain value: the newer of the two counts.
            return row;
        }
    }

    private void LogRowsAboveRange(LogLevel level, Exception? ex, string what, int issue = 7040) =>
        ResolveLogger()?.Log(level, ex, "Leaf {LeafId} of tree {TreeId} " + what + " (issue #{Issue}). Its upper bound is '{High}'.",
            context.GrainId, state.State.TreeId, issue, state.State.HighKeyExclusive);
}