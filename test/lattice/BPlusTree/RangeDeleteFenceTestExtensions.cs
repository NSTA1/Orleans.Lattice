using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Reads a tree's range-delete fence as its shard roots do. A range delete returns before its
/// intent closes (#6940), and under a range-delete window its range and its close live in the
/// fence's row, not on a shard's marker (#6941), so a fixture that asserts on either waits for
/// the close first and reads the marker refined by that row.
/// </summary>
internal static class RangeDeleteFenceTestExtensions
{
    /// <summary>
    /// Returns once <paramref name="treeId"/>'s stored fence row holds no open range delete,
    /// failing the fixture if that takes longer than <paramref name="timeout"/>. A window's own
    /// token may stay open.
    /// </summary>
    public static async Task WaitForRangeDeleteClosesAsync(this TestCluster cluster, IGrainStorage storage, string treeId, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (true)
        {
            var row = await cluster.ReadRangeDeleteFenceAsync(storage, treeId);
            if (row.Intents.Keys.All(id => id == row.Window?.IntentId) && row.Window is not { Deletes.Count: > 0 })
            {
                return;
            }

            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), $"tree '{treeId}' still holds an open range-delete intent");
            await Task.Delay(50);
        }
    }

    /// <summary>The stored state of <paramref name="treeId"/>'s range-delete fence; empty when it has no row.</summary>
    public static async Task<TreeRangeDeleteFenceState> ReadRangeDeleteFenceAsync(this TestCluster cluster, IGrainStorage storage, string treeId)
    {
        var fence = cluster.Client.GetGrain<ITreeRangeDeleteFenceGrain>(treeId).GetGrainId();
        var row = new GrainState<TreeRangeDeleteFenceState>(new TreeRangeDeleteFenceState());
        await storage.ReadStateAsync(TreeRangeDeleteFenceGrain.StateName, fence, row);
        return row.State ?? new TreeRangeDeleteFenceState();
    }

    /// <summary>A shard's stored marker as its shard root projects it onto a leaf: refined by the fence's row.</summary>
    public static async Task<ShardHandOffState> ReadRefinedShardMarkerAsync(this TestCluster cluster, IGrainStorage storage, string treeId, int shard)
    {
        var marker = (await HandOffMarkerRows.ReadShardAsync(storage, treeId, shard)).State ?? throw new InvalidOperationException("The row read returned no state.");
        return (await cluster.ReadRangeDeleteFenceAsync(storage, treeId)).Window is { } window
            ? HandOffMarkerCore.RefineByWindow(marker, TreeRangeDeleteFenceGrain.MarkerToken(window.IntentId), window)
            : marker;
    }
}
