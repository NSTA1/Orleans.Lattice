using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The leaves and parent nodes of a bulk load that has broken off (issue #7139).
/// <para>
/// A load makes them before it publishes its tree. If it breaks off before that and is never made again, nothing leads to
/// them: they stay in storage, and each leaf holds the log of the whole tree back. So a load notes itself in the shard's row
/// before it makes the first one. The write that publishes the tree takes the note away, and a note that stays names what
/// has to be cleared.
/// </para>
/// <para>
/// <b>Nothing confirmed is ever only there.</b> A load shows its tree before the row names it. A write that was confirmed in
/// it then was lost when the silo stopped, because no later activation finds those leaves. So a call that meets such a tree
/// stores the row first, and what a load has left holds only its own entries (issue #7145).
/// </para>
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// Whether this activation shows the tree of a load that the shard's row does not name yet, because its write is under
    /// way or has failed.
    /// </summary>
    private bool _shownRootIsUnstored;

    /// <summary>
    /// Waits for the write of the row that names the shown tree, or makes it. The load does not wait for any call between
    /// showing its tree and that write, so no two can wait for each other. A write that fails, or takes longer than
    /// <see cref="LatticeOptions.ActivationReadyTimeout"/>, ends the call with the exception that its caller retries on.
    /// </summary>
    private async Task StoreShownRootAsync()
    {
        try
        {
            await StoreAsync().WaitAsync((await GetOptionsAsync()).ActivationReadyTimeout)
                .ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
        }
        catch (Exception ex)
        {
            throw new TimeoutException(
                $"Shard {MyShardIndex} of tree '{TreeId}' could not store the root of a bulk load yet, so it takes no other call into that tree. Retry the call (issue #7145).", ex);
        }

        async Task StoreAsync()
        {
            await _stateWriteGate.WaitAsync().ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
            _stateWriteGate.Release();
            if (_shownRootIsUnstored)
                await WriteShardStateAsync();
        }
    }

    /// <summary>How many leaves and parents one turn clears, so that other calls of the shard get in between.</summary>
    internal const int MaxLoadPartsPerTurn = 256;

    private static readonly TimeSpan NextLoadParts = TimeSpan.FromSeconds(1);

    /// <summary>When this activation first saw the note of a load that is not running; 0 while it sees none.</summary>
    private long _abandonedLoadSince;

    /// <summary>The first part of the oldest noted load that this activation has not looked at yet.</summary>
    private int _nextLoadPart;

    /// <summary>Whether a part before that one could not be cleared.</summary>
    private bool _loadPartStays;

    /// <summary>How often in a row a load was gone through and something of it stayed.</summary>
    private int _failedLoadClears;

    /// <summary>Notes a load in the shard's row, before it makes its first leaf.</summary>
    private async Task NoteBulkLoadBegunAsync(string operationId, bool isRaw, int leafCount, int maxChildren)
    {
        (_abandonedLoadSince, _nextLoadPart, _loadPartStays) = (0, 0, false);
        ArmBulkIdleClose();

        var before = state.State.BulkLoadsBegun;
        var earlier = before?.Find(load => load.OperationId == operationId && load.IsRaw == isRaw);

        // An attempt that broke off can have made another number of leaves. More leaves and fewer children make more parents.
        var load = new BulkLoadBegun
        {
            OperationId = operationId,
            IsRaw = isRaw,
            LeafCount = Math.Max(leafCount, earlier?.LeafCount ?? 0),
            MaxChildren = earlier is { MaxChildren: > 0 } ? Math.Min(maxChildren, earlier.MaxChildren) : maxChildren,
        };
        if (load == earlier)
            return;

        state.State.BulkLoadsBegun = [.. before?.Where(other => other != earlier) ?? [], load];
        try
        {
            await WriteShardStateAsync();
        }
        catch
        {
            state.State.BulkLoadsBegun = before;
            throw;
        }
    }

    /// <summary>
    /// Takes the note of a load away, in memory, as its tree is published. A normal and a raw load of the same id have the
    /// same parents, so what the other one left behind is only its leaves.
    /// </summary>
    private void ForgetPublishedBulkLoad(string operationId, bool isRaw)
    {
        if (state.State.BulkLoadsBegun is not { Count: > 0 } begun)
            return;

        state.State.BulkLoadsBegun = begun.Count == 1 && begun[0].OperationId == operationId && begun[0].IsRaw == isRaw
            ? null
            : [.. begun.Where(load => load.OperationId != operationId || load.IsRaw != isRaw)
                .Select(load => load.OperationId == operationId ? load with { MaxChildren = 0 } : load)];
    }

    /// <summary>
    /// Clears what loads that broke off have left, once <see cref="AbandonedAppendAge"/> has passed. Runs in a turn of
    /// the idle close, which no load shares, and arms it again while something is left. The leaves go before their parents,
    /// to which a leaf can still report.
    /// </summary>
    private async Task ClearPartsOfAbandonedLoadsAsync()
    {
        if (state.State.BulkLoadsBegun is not { Count: > 0 } begun)
            return;

        if (_abandonedLoadSince == 0)
            _abandonedLoadSince = Stopwatch.GetTimestamp();
        var left = AbandonedAppendAge - Stopwatch.GetElapsedTime(_abandonedLoadSince);
        if (left > TimeSpan.Zero)
        {
            ComeBackForLoads(left > BulkSwitchIdleClose ? left : BulkSwitchIdleClose);
            return;
        }

        var load = begun[0];
        var total = load.LeafCount + CountParents(load);
        var end = Math.Min(_nextLoadPart + MaxLoadPartsPerTurn, _nextLoadPart < load.LeafCount ? load.LeafCount : total);
        await BoundedFanOut.ForEachAsync(Enumerable.Range(_nextLoadPart, end - _nextLoadPart).ToArray(), BoundedFanOut.DefaultWidth, async part =>
        {
            try
            {
                if (await ClearLoadPartAsync(load, part))
                    return;
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Shard {ShardIndex} of tree '{TreeId}' could not clear part {Part} of bulk load '{OperationId}', which broke off. It tries again (issue #7139).",
                    MyShardIndex, TreeId, part, load.OperationId);
            }

            _loadPartStays = true;
        });

        if (end < total)
        {
            _nextLoadPart = end;
            ComeBackForLoads(NextLoadParts);
            return;
        }

        var stays = _loadPartStays;
        (_nextLoadPart, _loadPartStays) = (0, false);
        if (stays)
        {
            // Another load gets its turn before this one is gone through again.
            state.State.BulkLoadsBegun = [.. begun.Skip(1), load];
            ComeBackForLoads(PauseAfterFailedIdleCloses(++_failedLoadClears));
            return;
        }

        _failedLoadClears = 0;
        state.State.BulkLoadsBegun = begun.Count > 1 ? begun.GetRange(1, begun.Count - 1) : null;
        try
        {
            await WriteShardStateAsync();
        }
        catch
        {
            state.State.BulkLoadsBegun = begun;
            throw;
        }

        logger.LogInformation(
            "Shard {ShardIndex} of tree '{TreeId}' has cleared what bulk load '{OperationId}' left behind, up to {PartCount} leaves and parent nodes. It broke off before it published its tree and was not made again (issue #7139).",
            MyShardIndex, TreeId, load.OperationId, total);
        if (begun.Count > 1)
            ComeBackForLoads(NextLoadParts);
    }

    /// <summary>Arms the idle close, unless it comes sooner anyway.</summary>
    private void ComeBackForLoads(TimeSpan due)
    {
        var wait = _bulkIdleCloseDueAt - Environment.TickCount64;
        if (wait <= 0 || due.TotalMilliseconds < wait)
            ArmBulkIdleClose(due);
    }

    /// <summary>Clears what every noted load has left, as part of a purge or of the shard's retirement.</summary>
    private async Task ClearPartsOfBulkLoadsForPurgeAsync()
    {
        foreach (var load in state.State.BulkLoadsBegun ?? [])
        {
            await ClearAsync(load, 0, load.LeafCount);
            await ClearAsync(load, load.LeafCount, CountParents(load));
        }

        Task ClearAsync(BulkLoadBegun load, int first, int count) => BoundedFanOut.ForEachAsync(
            Enumerable.Range(first, count).ToArray(),
            BoundedFanOut.DefaultWidth,
            part => ClearLoadPartAsync(load, part, evenIfUnclear: true));
    }

    /// <returns><see langword="false"/> when the tree gives no clear answer about a leaf, which then stays.</returns>
    private async Task<bool> ClearLoadPartAsync(BulkLoadBegun load, int part, bool evenIfUnclear = false)
    {
        if (part >= load.LeafCount)
        {
            // Without children it was never made, or it has been cleared.
            var parent = grainFactory.GetGrain<IBPlusInternalGrain>(LoadParentKey(load, part - load.LeafCount));
            if ((await parent.GetChildIdsAsync()).Count > 0)
                await parent.ClearGrainStateAsync();
            return true;
        }

        var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(BulkLoadLeafKey(load.OperationId, load.IsRaw ? RawLoadSegment : LoadSegment, part));
        var range = (await leaf.GetKeyRangeAndNextSiblingAsync()).KeyRange;

        // Without its range it was never made, or it has been cleared. The only leaf of a load has none either way.
        if (load.LeafCount > 1 && range is { LowKeyInclusive: null, HighKeyExclusive: null })
            return true;

        // An earlier load of the same id can have made the leaf that is the shard's root now.
        if (state.State.RootNodeId is not null)
        {
            var inTree = await IsInTreeAsync(leaf.GetGrainId(), range.LowKeyInclusive ?? string.Empty);
            if (inTree is true)
                return true;
            if (inTree is null && !evenIfUnclear)
                return false;
        }

        await leaf.ClearGrainStateAsync();
        _leafGrains.TryRemove(leaf.GetGrainId(), out _);
        return true;
    }

    private static int CountParents(BulkLoadBegun load)
    {
        var parents = 0;
        for (var level = load.LeafCount; level > 1 && load.MaxChildren > 1; parents += level)
            level = (level + load.MaxChildren - 1) / load.MaxChildren;
        return parents;
    }

    private Guid LoadParentKey(BulkLoadBegun load, int index)
    {
        var level = 0;
        for (var nodes = (load.LeafCount + load.MaxChildren - 1) / load.MaxChildren; index >= nodes; level++)
        {
            index -= nodes;
            nodes = (nodes + load.MaxChildren - 1) / load.MaxChildren;
        }

        return BulkLoadParentKey(load.OperationId, level, index);
    }
}
