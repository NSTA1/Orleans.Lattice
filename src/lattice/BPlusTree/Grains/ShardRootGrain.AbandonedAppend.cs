using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The new leaves of a bulk append that has broken off (issues #7121 and #7122).
/// <para>
/// An append makes its leaves before it stores what it is about to attach. If it breaks off before that and is never made
/// again, nothing names them: they stay in storage, and each holds the log of the whole tree back. The shard's marker has
/// the operation and the number of its leaves, and their keys are derived from the two. So the shard root looks for them
/// once no chunk has come for a while, and clears those the tree does not lead to. A caller that makes the append again
/// after that gets new leaves.
/// </para>
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// How long an append that has broken off may wait to be made again before its leaves are cleared. Making it again later
    /// loses nothing either; it only has to make its leaves anew.
    /// </summary>
    private static TimeSpan AbandonedAppendAge => AbandonedAppendAgeForTest ?? TimeSpan.FromMinutes(10);

    /// <summary>Test seam: a shorter wait, for every shard root of the process.</summary>
    internal static TimeSpan? AbandonedAppendAgeForTest { get; set; }

    /// <summary>The appends whose leaves this activation has attached and whose switch is still open on the marker.</summary>
    private readonly HashSet<string> _attachedBulkAppends = new(StringComparer.Ordinal);

    /// <summary>
    /// How many calls are completing a graft. One can be slow and still go by a graft that another call has given up. While
    /// the leaves exist, an append made again keeps their layout and such a call does no harm; after a clear it would link
    /// leaves by separators that no longer hold.
    /// </summary>
    private int _graftCompletions;

    /// <summary>When this activation first saw leaves that no append is known to have attached; 0 while it sees none.</summary>
    private long _abandonedAppendSince;

    /// <summary>Notes that <paramref name="operationId"/>'s leaves are in the tree, so its switch's close can forget them.</summary>
    private async Task NoteAttachedBulkAppendAsync(string operationId)
    {
        if (HasHandOffStorage() && (await LoadHandOffMarkerAsync()).BulkLeafCounts.ContainsKey(operationId))
            _attachedBulkAppends.Add(operationId);
    }

    /// <summary>
    /// Clears the leaves of appends that broke off, once <see cref="AbandonedAppendAge"/> has passed. Runs in a turn of the
    /// idle close, which no append shares.
    /// </summary>
    /// <returns><see langword="false"/> when something failed and has to be tried again.</returns>
    private async Task<bool> ClearLeavesOfAbandonedAppendsAsync()
    {
        if (!HasHandOffStorage() || (await LoadHandOffMarkerAsync()).BulkLeafCounts.Count == 0)
        {
            _abandonedAppendSince = 0;
            return await RetryAllPendingLeafClearsAsync();
        }

        if (_abandonedAppendSince == 0)
            _abandonedAppendSince = Stopwatch.GetTimestamp();
        var left = AbandonedAppendAge - Stopwatch.GetElapsedTime(_abandonedAppendSince);
        if (left > TimeSpan.Zero)
        {
            var cleared = await RetryAllPendingLeafClearsAsync();
            if (cleared)
                ArmBulkIdleClose(left > BulkSwitchIdleClose ? left : BulkSwitchIdleClose);
            return cleared;
        }

        var (decided, failure) = await OweClearsOfAbandonedAppendsAsync();
        if (_pendingLeafClearsNeedPersist)
        {
            // Owed durably before anything is cleared or forgotten.
            await WriteShardStateAsync();
            _pendingLeafClearsNeedPersist = false;
        }

        if (decided.Count > 0)
        {
            await UpdateHandOffMarkerAsync(m =>
            {
                var changed = false;
                foreach (var operationId in decided)
                    changed |= m.BulkLeafCounts.Remove(operationId);
                return changed;
            });
        }

        if (!await RetryAllPendingLeafClearsAsync() || failure is not null)
            return false;

        _abandonedAppendSince = 0;
        if ((await LoadHandOffMarkerAsync()).BulkLeafCounts.Count > 0)
            ArmBulkIdleClose();
        return true;
    }

    /// <summary>Tries the clears that are owed, also from an earlier pass whose append the marker no longer names.</summary>
    /// <returns>Whether none is left.</returns>
    private async Task<bool> RetryAllPendingLeafClearsAsync()
    {
        // A pass clears a limited number. One that got on is no failure, so the next comes soon.
        if ((await RetryPendingLeafClearsAsync()).Count > 0)
            _failedIdleCloses = 0;
        return state.State.PendingLeafClears.Count == 0;
    }

    /// <summary>
    /// Records a clear, in memory, for every leaf of a broken off append that the tree does not lead to, and returns the
    /// appends about which nothing is open any more. A leaf about which the tree gives no clear answer is left alone. One
    /// that does not answer holds up only its own append.
    /// </summary>
    private async Task<(List<string> Decided, Exception? Failure)> OweClearsOfAbandonedAppendsAsync()
    {
        var decided = new List<string>();
        Exception? failure = null;
        if (!HasHandOffStorage())
            return (decided, failure);

        foreach (var (operationId, count) in (await LoadHandOffMarkerAsync()).BulkLeafCounts.ToArray())
        {
            if (operationId == state.State.PendingBulkGraft?.OperationId)
                continue;

            var unclear = false;
            var outside = new List<GrainId>();
            try
            {
                for (var i = 0; i < count; i++)
                {
                    var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(DeterministicGuid($"{context.GrainId.Key}/append/{operationId}/leaf/{i}"));

                    // Without a range it was never made, or it has been cleared.
                    if ((await leaf.GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive is not { } low)
                        continue;
                    if (await IsInTreeAsync(leaf.GetGrainId(), low) is not { } inTree)
                        unclear = true;
                    else if (!inTree)
                        outside.Add(leaf.GetGrainId());
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Shard {ShardIndex} of tree '{TreeId}' could not look at the leaves of bulk append '{OperationId}', which is not known to be complete. It tries again (issue #7121).",
                    MyShardIndex, TreeId, operationId);
                failure ??= ex;
                continue;
            }

            // One that is in the tree and one that is not cannot come from the same append; the tree is damaged then.
            if (unclear || (outside.Count > 0 && (_graftCompletions > 0 || _attachedBulkAppends.Contains(operationId))))
                continue;

            foreach (var leaf in outside)
            {
                if (state.State.PendingLeafClears.Contains(leaf))
                    continue;
                state.State.PendingLeafClears.Add(leaf);
                _pendingLeafClearsNeedPersist = true;
            }

            if (outside.Count > 0)
            {
                logger.LogInformation(
                    "Shard {ShardIndex} of tree '{TreeId}' clears {LeafCount} leaves of bulk append '{OperationId}', which broke off before it attached them and was not made again (issue #7121).",
                    MyShardIndex, TreeId, outside.Count, operationId);
            }

            decided.Add(operationId);
        }

        return (decided, failure);
    }

    /// <summary>
    /// Adds the new leaves that no append has attached to those the purge clears, also of an append that is stored: once the
    /// shard's rows are gone nothing names them. They need not be recorded durably, since a repeated purge finds them again.
    /// </summary>
    private async Task OweClearsOfUnattachedLeavesForPurgeAsync()
    {
        if (state.State.RootNodeId is null)
            return;

        var needsPersist = _pendingLeafClearsNeedPersist;
        if ((await OweClearsOfAbandonedAppendsAsync()).Failure is { } failure)
            ExceptionDispatchInfo.Throw(failure);
        foreach (var entry in state.State.PendingBulkGraft?.NewLeaves ?? [])
        {
            if (await IsInTreeAsync(entry.LeafId, entry.SeparatorKey) == false && !state.State.PendingLeafClears.Contains(entry.LeafId))
                state.State.PendingLeafClears.Add(entry.LeafId);
        }

        _pendingLeafClearsNeedPersist = needsPersist;
    }

    /// <summary>
    /// Whether the parents or the leaf chain lead to <paramref name="leaf"/>, which begins at <paramref name="low"/>;
    /// <see langword="null"/> when they give no clear answer.
    /// </summary>
    private async Task<bool?> IsInTreeAsync(GrainId leaf, string low)
    {
        var version = _structuralRoutingVersion;
        if (await DescendWithinBoundsAsync(low) is not { } current)
            return null;

        var walk = new WalkToTheRight();
        while (current != leaf)
        {
            var link = await grainFactory.GetGrain<IBPlusLeafGrain>(current).GetKeyRangeAndNextSiblingAsync();
            if (!walk.Reaches(current, link))
                return null;
            if (link.NextSibling is not { } next || (link.KeyRange.LowKeyInclusive is { } from && string.CompareOrdinal(from, low) > 0))
                return version == _structuralRoutingVersion ? false : null;
            current = next;
        }

        return true;
    }

    /// <summary>
    /// Rebuilds those new leaves of a stored graft that do not open. Every call to the shard completes the graft first and
    /// so fails at such a leaf, which the rebuild's walk along the tree does not reach (issue #7122).
    /// </summary>
    /// <returns>How many leaves were rebuilt.</returns>
    private async Task<int> RebuildNewLeavesThatCannotOpenAsync(PendingBulkGraft graft, CancellationToken cancellationToken)
    {
        var rebuilt = 0;
        foreach (var entry in graft.NewLeaves)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(entry.LeafId);
            try
            {
                await leaf.CountAsync();
                continue;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                logger.LogWarning(
                    ex,
                    "Shard {ShardIndex} of tree '{TreeId}' rebuilds leaf {LeafId} of bulk append '{OperationId}', which is stored and cannot be completed because the leaf does not open. If its log is no longer complete, entries of the append are missing until the append is made again with the same operation id (issue #7122).",
                    MyShardIndex, TreeId, entry.LeafId, graft.OperationId);
            }

            await NoteEntriesMayBeMissingAsync(graft.OperationId);
            await leaf.RebuildProjectionAndNextSiblingAsync();
            rebuilt++;
        }

        return rebuilt;
    }

    private async Task NoteEntriesMayBeMissingAsync(string operationId)
    {
        if (state.State.PendingBulkGraft is not { EntriesMayBeMissing: false } stored || stored.OperationId != operationId)
            return;

        NoteStructuralRoutingChange(); // #5876
        state.State.PendingBulkGraft = stored with { EntriesMayBeMissing = true };
        try
        {
            await WriteShardStateAsync();
        }
        catch
        {
            NoteStructuralRoutingChange(); // #5876
            state.State.PendingBulkGraft = stored;
            throw;
        }
    }
}
