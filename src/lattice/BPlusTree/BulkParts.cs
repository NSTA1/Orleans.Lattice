using System.Runtime.ExceptionServices;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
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

    /// <summary>What a shard that holds data says to a load. Only the text of the exception gets here.</summary>
    internal const string ShardIsNotEmpty = "requires an empty shard. This shard already has data.";

    /// <param name="lattice">The tree, which names the fresh map.</param>
    /// <param name="treeId">The id of <paramref name="lattice"/>.</param>
    /// <param name="grainFactory">Finds the shards.</param>
    /// <param name="routing">
    /// The copy of the tree and the map the parts were sorted by, looked up anew (forced) as the call began. It may be older
    /// for a single part, such as a chunk of a streaming load: if that is refused, nothing is stored yet, and the time of
    /// the next look-up counts.
    /// </param>
    /// <param name="operationId">Names the operation. The id of each part comes from it and from the part's keys.</param>
    /// <param name="parts">The entries by shard, in any order.</param>
    /// <param name="intoEmpty">
    /// Whether each shard has to be empty before its first part. What is left for it after that is appended, and what
    /// is sent again to another copy of the tree is merged.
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
        var isReplaced = false;

        // Before the first part was stored, by the clock of the silo that answered: this may run in a client.
        var began = AnsweredAt(routing);
        var isBegun = false;

        // What the tree's current copy has taken from this call. A copy that replaces it has that too if a resize made it,
        // and lacks it if a restore did, so it is sent again. The shards in again get such keys.
        List<KeyValuePair<string, byte[]>> stored = [];
        HashSet<int> again = [];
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
            {
                if (isReplaced && failure.Message.Contains(ShardIsNotEmpty, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        $"Tree '{treeId}' was replaced, for example by a restore, while it was being loaded, and the copy it has now already holds data. "
                        + $"Some of the entries may be stored in it, so the same load cannot be repeated. Append the entries with {nameof(ILattice.BulkAppendChunkAsync)}, or load them into a new tree.",
                        failure);
                }

                ExceptionDispatchInfo.Throw(failure);
            }

            var taken = parts.Where((_, i) => refusals[i] is null).ToList();
            var refused = parts.Where((_, i) => refusals[i] is not null).ToList();
            stored.AddRange(taken.SelectMany(static part => part.Entries));
            loaded.UnionWith(taken.Select(static part => part.Shard));
            isBegun |= taken.Count > 0;
            if (!isBegun)
                began = AnsweredAt(fresh);
            List<KeyValuePair<string, byte[]>> left = [.. refused.SelectMany(static part => part.Entries)];
            List<KeyValuePair<string, byte[]>> sentBefore = [.. refused.Where(part => again.Contains(part.Shard)).SelectMany(static part => part.Entries)];
            if (!isSameCopy)
            {
                left.AddRange(stored);
                sentBefore.AddRange(stored);
                stored.Clear();
                loaded.Clear();
                isReplaced = true;
            }

            again = [.. sentBefore.Select(entry => fresh.Map.Resolve(entry.Key))];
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
            var isAgain = again.Contains(part.Shard);
            var isLoad = intoEmpty && !isAgain && !loaded.Contains(part.Shard);
            if (isAgain)
                RequestContext.Set(LatticeEventConstants.BulkSentAgainRequestContextKey, began);
            else
                RequestContext.Remove(LatticeEventConstants.BulkSentAgainRequestContextKey);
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

    /// <summary>An earlier build does not say it.</summary>
    private static HybridLogicalClock AnsweredAt(RoutingInfo routing) =>
        routing.AnsweredAt > HybridLogicalClock.Zero ? routing.AnsweredAt : HybridLogicalClock.Tick(HybridLogicalClock.Zero);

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