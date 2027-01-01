using Microsoft.Extensions.Logging;
using Orleans.Lattice.Primitives;
using Orleans.Storage;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A division whose link this shard root never got. A leaf on a silo of v10.6.0 divides and tells its root, and that
/// answer can be lost: the root was an outdated activation, or the call failed. The parents then go on leading to the
/// old leaf for keys it has handed on. That leaf says "not there" for them, and adds a single CRDT change for one of
/// them to nothing, in its own rows, where no read finds it once the link is there. Since it offers the link again
/// only with a write of another kind, that lasted for minutes.
/// <para>
/// A leaf knows where it ends and which leaf comes next. So while such a silo may run, a read whose leaf did not vouch
/// for the key (<see cref="VersionedValue.LeafRoutingEpoch"/>) and every CRDT change ask the leaf for its end, after
/// they were answered: the leaf can divide at any time, and it never gets a key back. If the key lies past the end, the
/// root makes the link itself and goes on to the next leaf. A CRDT change is sent once more there, which adds nothing
/// twice. A leaf of this build passes all these calls on by itself.
/// </para>
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>How many leaves a call goes on. Each step makes a link, so there are never many.</summary>
    private const int MaxLeavesBehind = 16;

    private bool MayMeetOlderLeaf
    {
        get
        {
            _ = RoutedIncarnationGateOpen();
            return _routedIncarnationGate is { MayRunOlderSilo: true };
        }
    }

    /// <summary>
    /// The leaf that has <paramref name="key"/> if <paramref name="leafId"/>, to which the parents lead, has handed it
    /// on; otherwise <see langword="null"/>.
    /// </summary>
    private ValueTask<GrainId?> FindLeafBehindAsync(GrainId leafId, string key) =>
        MayMeetOlderLeaf && IsLeafGrainId(leafId) ? new(FindLeafBehindSlowAsync(leafId, key)) : default;

    private async Task<GrainId?> FindLeafBehindSlowAsync(GrainId leafId, string key)
    {
        GrainId? owner = null;
        for (var step = 0; step < MaxLeavesBehind; step++)
        {
            var link = await ResolveLeafGrain(leafId).GetKeyRangeAndNextSiblingAsync();
            if (link.KeyRange.HighKeyExclusive is not { } end || string.CompareOrdinal(key, end) < 0
                || link.NextSibling is not { } next || next == leafId)
            {
                return owner;
            }

            var begins = (await ResolveLeafGrain(next).GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive;
            if (begins is null || string.CompareOrdinal(key, begins) < 0)
                return owner;
            // A division that this root is driving is linked by its run.
            if (begins == end && !_leafDivisions.ContainsKey(leafId))
                await LinkLeafBehindAsync(leafId, next, end);
            owner = leafId = next;
        }

        throw new StaleShardRoutingException(-1, -1, -1);
    }

    private async Task LinkLeafBehindAsync(GrainId leafId, GrainId next, string begins)
    {
        try
        {
            if (!RootIsLeafTyped)
            {
                // The parents may have the link, and a routing table cached here is older. Not linked twice: a parent
                // on a silo of v10.6.0 can enter its first child again.
                var parents = await DescendForLinkAsync(begins);
                if ((await ResolveInternalGrain(parents[^1]).GetRoutingTableAsync()).Route(begins).ChildId == next)
                {
                    foreach (var parent in parents)
                        InvalidateRoutingTable(parent);
                    return;
                }
            }

            await LinkSplitAsync(new SplitResult { PromotedKey = begins, NewSiblingId = next, ChildIsLeaf = true, Donor = leafId });
            logger.LogWarning(
                "Shard {ShardIndex} of tree {TreeId} led keys from '{Begins}' on to leaf {LeafId}, which had handed them on to {NextLeafId}. "
                + "The link, whose report was lost, has been made.",
                MyShardIndex, TreeId, begins, leafId, next);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The call goes on to the next leaf all the same. The next one tries again.
            logger.LogWarning(ex, "Shard {ShardIndex} of tree {TreeId} could not link leaf {NextLeafId}, which begins at '{Begins}'", MyShardIndex, TreeId, next, begins);
            // Another activation has written the row, so this one would fail here with every such call.
            if (ex is InconsistentStateException)
                RequestDeactivationFencingPointWrites();
        }
    }

    /// <summary>
    /// Where a read of a range has to end in <paramref name="leaf"/>. A leaf of v10.6.0 can hold a row past its end, from
    /// a change that came before its link was made. A scan that meets it shows an old value, and takes the keys before
    /// it on the next leaf for read. Asked before the rows: the leaf can divide, and what it had before is still its own.
    /// </summary>
    private ValueTask<string?> EndWithinLeafAsync(IBPlusLeafGrain leaf, string? endExclusive)
    {
        return MayMeetOlderLeaf ? new(AskAsync()) : new(endExclusive);

        async Task<string?> AskAsync() =>
            OrdinalStrings.MinBound(endExclusive, (await leaf.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive);
    }

    /// <summary>
    /// The keys of <paramref name="keys"/> that <paramref name="leafId"/> has handed on, each with its leaf. Asks once if it is none.
    /// </summary>
    private async ValueTask<List<(string Key, GrainId Leaf)>> FindKeysBehindAsync(GrainId leafId, IEnumerable<string> keys)
    {
        List<(string, GrainId)> moved = [];
        if (!MayMeetOlderLeaf)
            return moved;
        foreach (var key in keys.Distinct().OrderDescending(StringComparer.Ordinal))
        {
            // From the highest key down: if the leaf still has one, it has all below it.
            if (await FindLeafBehindAsync(leafId, key) is not { } behind)
                break;
            moved.Add((key, behind));
        }

        return moved;
    }

    /// <summary>Puts right what a batch read found for keys that their leaf has handed on.</summary>
    private async ValueTask ReadAgainBehindAsync(GrainId leafId, List<string> keys, Dictionary<string, byte[]> found)
    {
        foreach (var (key, behind) in await FindKeysBehindAsync(leafId, keys))
        {
            found.Remove(key);
            foreach (var (k, value) in await ResolveLeafCacheGrain(behind).GetManyAsync([key]))
                found[k] = value;
        }
    }

    private async ValueTask ReadRawAgainBehindAsync(GrainId leafId, List<string> keys, List<LwwEntry?> found, bool resolvePending)
    {
        foreach (var (key, behind) in await FindKeysBehindAsync(leafId, keys))
        {
            var leaf = ResolveLeafGrain(behind);
            var row = (resolvePending ? await leaf.GetVisibleRawEntriesAsync([key]) : await leaf.GetRawEntriesAsync([key]))[0];
            for (var i = 0; i < keys.Count; i++)
            {
                if (keys[i] == key)
                    found[i] = row;
            }
        }
    }

    /// <summary>Sends the changes of keys that <paramref name="leafId"/> has handed on once more, to the leaf that has them.</summary>
    private async ValueTask SendChangesBehindAsync(GrainId leafId, List<KeyValuePair<string, byte[]>> changes, LatticeMergeMode mode, WalRoutingStamp routing)
    {
        foreach (var (key, behind) in await FindKeysBehindAsync(leafId, changes.Select(static change => change.Key)))
        {
            await RecordAffectedLeafIfPreparedAsync(behind);
            var split = await DispatchLeafCrdtBatchAsync(ResolveLeafGrain(behind), behind, [.. changes.Where(change => change.Key == key)], mode, routing);
            if (split is not null)
                await LinkSplitAsync(split);
        }
    }
}
