using System.Collections.Concurrent;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Lets a test hold a batch open over a whole merge of two shards. The merge waits for such a batch for
/// <see cref="TreeShardConsolidationGrain.LongestWaitForBatch"/> (issue #7023), and here it is told that it has.
/// </summary>
internal sealed class HasWaitedForBatches : IIncomingGrainCallFilter
{
    private static readonly ConcurrentDictionary<string, bool> Trees = new(StringComparer.Ordinal);

    /// <summary>From now on a merge in this tree has waited long enough for every open batch.</summary>
    internal static void In(string treeId) => Trees[treeId] = true;

    /// <inheritdoc />
    public async Task Invoke(IIncomingGrainCallContext context)
    {
        await context.Invoke();
        if (context.Grain is TxRegistryGrain
            && context.Result is Dictionary<Guid, TimeSpan> waits
            && Trees.ContainsKey(TxRegistryRouting.TreeIdFromKey(context.TargetId.Key.ToString()!)))
        {
            context.Result = waits.ToDictionary(static wait => wait.Key, static _ => TreeShardConsolidationGrain.LongestWaitForBatch);
        }
    }
}
