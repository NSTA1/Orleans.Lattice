using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication.Tests.Chaos;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Issue #6990: a key that an atomic batch deletes stays deleted in both regions when its leaf
/// divides, in both, between the delete's prepare and the commit.
/// </summary>
[TestFixture]
[NonParallelizable]
[Category("Integration")]
public sealed class AtomicDeleteReplicaIntegrationTests
{
    private const string TreeName = "atomic-delete-replica";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    [Test]
    public async Task An_atomic_delete_reaches_a_replica_when_its_leaf_divides_before_the_commit()
    {
        await using var fixture = new ProductionShipperFixture(TreeName);
        await fixture.InitializeAsync();
        var (source, replica) = (fixture.ClientOf(0).GetGrain<ILattice>(TreeName), fixture.ClientOf(1).GetGrain<ILattice>(TreeName));
        await source.SetAsync("m", Bytes("old"));
        await source.SetAsync("z", Bytes("old"));
        await ArrivesAsync(replica, "z", "old");
        await ArrivesAsync(replica, "m", "old");
        var (sourceLeaf, replicaLeaf) = (await LeafAsync(fixture, 0), await LeafAsync(fixture, 1));

        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.BeforeOutgoingCall = (site, context) =>
        {
            if (site != fixture.ClusterIds[0]
                || context.InterfaceMethod?.Name != "AppendTxTerminalAsync"
                || context.SourceId?.Type.ToString()?.Contains("atomicwrite", StringComparison.OrdinalIgnoreCase) != true)
            {
                return Task.CompletedTask;
            }

            reached.TrySetResult();
            return release.Task;
        };
        var write = source.SetManyAtomicAsync([new("z", Bytes("saga"))], ["m"], Guid.NewGuid().ToString("N"));
        try
        {
            Assert.That(await Task.WhenAny(reached.Task, write, Task.Delay(Limit)), Is.SameAs(reached.Task), "precondition: the batch decided");
            for (var i = 0; i < 40; i++)
            {
                await source.SetAsync($"a-{i:D2}", Bytes("filler"));
            }

            await ArrivesAsync(replica, "a-39", "filler");
            Assert.That(await LeafAsync(fixture, 0), Is.Not.EqualTo(sourceLeaf), "precondition: the source's leaf divided");
            Assert.That(await LeafAsync(fixture, 1), Is.Not.EqualTo(replicaLeaf), "precondition: the replica's leaf divided");
        }
        finally
        {
            release.TrySetResult();
        }

        await write.WaitAsync(Limit);
        await ArrivesAsync(replica, "z", "saga");
        await source.SetAsync("zz", Bytes("last"));
        await ArrivesAsync(replica, "zz", "last");
        await Task.Delay(TimeSpan.FromSeconds(2));

        var (atSource, atReplica) = (await source.GetAsync("m"), await replica.GetAsync("m"));
        TestContext.Out.WriteLine($"get at source: {Show(atSource)}; get at replica: {Show(atReplica)}");
        Assert.Multiple(() =>
        {
            Assert.That(atSource, Is.Null, "at the source");
            Assert.That(atReplica, Is.Null, "at the replica");
        });
    }

    private static byte[] Bytes(string value) => Encoding.UTF8.GetBytes(value);

    private static string Show(byte[]? value) => value is null ? "<null>" : $"'{Encoding.UTF8.GetString(value)}'";

    private static async Task<GrainId?> LeafAsync(ProductionShipperFixture fixture, int site) =>
        await fixture.ClientOf(site).GetGrain<IShardRootGrain>($"{TreeName}/0").GetLeafIdForKeyAsync("m");

    private static async Task ArrivesAsync(ILattice tree, string key, string value)
    {
        var deadline = DateTime.UtcNow + Limit;
        while (await tree.GetAsync(key) is not { } read || Encoding.UTF8.GetString(read) != value)
        {
            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), $"precondition: {key} arrives");
            await Task.Delay(50);
        }
    }
}
