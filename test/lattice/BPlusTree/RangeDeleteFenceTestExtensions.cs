using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Waits for a tree's range-delete fence to close every intent (#6940). A range delete
/// returns before its intent closes, so a fixture that asserts on closed markers, or on the
/// fence's generation, waits for the close first.
/// </summary>
internal static class RangeDeleteFenceTestExtensions
{
    /// <summary>
    /// Returns once <paramref name="treeId"/>'s stored fence row holds no intent, failing the
    /// fixture if that takes longer than <paramref name="timeout"/>.
    /// </summary>
    public static async Task WaitForRangeDeleteClosesAsync(this TestCluster cluster, IGrainStorage storage, string treeId, TimeSpan? timeout = null)
    {
        var fence = cluster.Client.GetGrain<ITreeRangeDeleteFenceGrain>(treeId).GetGrainId();
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (true)
        {
            var row = new GrainState<TreeRangeDeleteFenceState>(new TreeRangeDeleteFenceState());
            await storage.ReadStateAsync("tree-range-delete-fence", fence, row);
            if (row.State is not { Intents.Count: > 0 })
            {
                return;
            }

            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), $"tree '{treeId}' still holds an open range-delete intent");
            await Task.Delay(50);
        }
    }
}
