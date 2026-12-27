using System.Runtime.ExceptionServices;
using Orleans.Lattice.BPlusTree.Grains;
using Part = (int Shard, System.Collections.Generic.List<System.Collections.Generic.KeyValuePair<string, byte[]>> Entries);

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Sends the parts of a bulk load or append to the shards that own their keys (issue #7153). A shard whose keys have moved
/// refuses its part before it stores anything. The part's keys are then sorted by a fresh map and sent again, until every
/// shard has taken its part or <see cref="Budget"/> is spent.
/// </summary>
internal static class BulkParts
{
    /// <summary>How long refused parts are sent again: as long as every other write that follows its keys.</summary>
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(60);

    /// <param name="lattice">The tree, which names the fresh map.</param>
    /// <param name="treeId">The id of <paramref name="lattice"/>.</param>
    /// <param name="grainFactory">Finds the shards.</param>
    /// <param name="routing">The copy of the tree and the map the parts were sorted by.</param>
    /// <param name="operationId">Names the operation. The id of each part comes from it and from the part's keys.</param>
    /// <param name="parts">The entries by shard, in any order.</param>
    /// <param name="intoEmpty">
    /// Whether each shard has to be empty before its first part. What is left for it after that is appended.
    /// </param>
    /// <param name="cancellationToken">Ends the sending between two attempts.</param>
    /// <returns>The routing under which the last part was taken: the given one when nothing was refused.</returns>
    internal static async Task<RoutingInfo> SendAsync(
        ILattice lattice, string treeId, IGrainFactory grainFactory, RoutingInfo routing, string operationId, List<Part> parts, bool intoEmpty,
        CancellationToken cancellationToken)
    {
        var deadline = DateTime.UtcNow + Budget;
        var retry = new RefusedCallRetry();
        HashSet<int> loaded = [];
        while (true)
        {
            var refusals = await Task.WhenAll(parts.ConvertAll(SendPartAsync));
            if (Array.Find(refusals, static refusal => refusal is not null) is not { } refusal)
                return routing;
            if (DateTime.UtcNow >= deadline)
                ExceptionDispatchInfo.Throw(refusal);

            await Task.Delay(retry.NextPause(routing.PhysicalTreeId, routing.Map.Version, isForwardRefusal: false, deadline - DateTime.UtcNow), cancellationToken);
            var fresh = await lattice.GetRoutingAsync(forceRefresh: true, cancellationToken);
            var isSameCopy = fresh.PhysicalTreeId == routing.PhysicalTreeId;

            // A copy that has been given up says only that it is deleted. In the live copy that is a true answer.
            if (isSameCopy && Array.Find(refusals, static other => other is InvalidOperationException) is { } failure)
                ExceptionDispatchInfo.Throw(failure);

            // An append is passed on to the tree's new copy, a load is not.
            var resend = intoEmpty && !isSameCopy ? parts : parts.Where((_, i) => refusals[i] is not null);
            if (isSameCopy)
                loaded.UnionWith(parts.Where((_, i) => refusals[i] is null).Select(static part => part.Shard));
            else
                loaded.Clear();

            List<KeyValuePair<string, byte[]>> left = [.. resend.SelectMany(static part => part.Entries)];
            routing = fresh;
            var shards = fresh.Map.GetPhysicalShardIndices();
            parts = [];
            foreach (var (shard, entries) in ShardFanout.BucketEntries(left, fresh.Map, shards, ShardFanout.BucketCapacity(left.Count, shards.Count)))
                parts.Add((shard, entries));
        }

        async Task<Exception?> SendPartAsync(Part part)
        {
            Sort(part.Entries);

            // Set in here, so that it goes with this call and not with what the caller does next.
            RequestContext.Set(LatticeEventConstants.BulkTreeIdRequestContextKey, treeId);
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{part.Shard}");
            var id = BulkPartId.For(operationId, part.Shard, part.Entries);
            var isLoad = intoEmpty && !loaded.Contains(part.Shard);
            try
            {
                await ShardActivationRetry.RunAsync(
                    () => isLoad ? shard.BulkLoadAsync(id, part.Entries) : shard.BulkAppendAsync(id, part.Entries), cancellationToken);
                return null;
            }
            catch (Exception ex) when (ex is StaleShardRoutingException or StaleTreeRoutingException or LatticeTreePurgedException
                || (ex is InvalidOperationException && ex is not ILatticeDomainFault))
            {
                return ex;
            }
        }
    }

    private static void Sort(List<KeyValuePair<string, byte[]>> entries)
    {
        for (var i = 1; i < entries.Count; i++)
        {
            if (string.CompareOrdinal(entries[i - 1].Key, entries[i].Key) > 0)
            {
                entries.Sort(static (a, b) => string.CompareOrdinal(a.Key, b.Key));
                return;
            }
        }
    }
}