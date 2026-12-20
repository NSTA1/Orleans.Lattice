using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Waits for the routed incarnation gate (issue #6903) to open on every silo of a
/// test cluster. A shard root of a tree re-created after a purge refuses an
/// unstamped routed call only while the gate is open, and a router that still holds
/// the purged tree's map sends no stamp; a fixture asserting that such a router is
/// re-routed waits for the gate first, so it never tests the rolling-upgrade path by
/// accident while the silos' manifests are still arriving.
/// </summary>
internal static class RoutedIncarnationGateTestExtensions
{
    /// <summary>
    /// Returns once every silo's <see cref="IRoutedIncarnationGate"/> is open, failing
    /// the fixture if that takes longer than <paramref name="timeout"/>.
    /// </summary>
    public static async Task WaitForRoutedIncarnationGateAsync(this TestCluster cluster, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (!cluster.Silos.All(s => ((InProcessSiloHandle)s).SiloHost.Services
                   .GetRequiredService<IRoutedIncarnationGate>().IsOpen))
        {
            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), "the routed incarnation gate never opened on every silo");
            await Task.Delay(100);
        }
    }
}
