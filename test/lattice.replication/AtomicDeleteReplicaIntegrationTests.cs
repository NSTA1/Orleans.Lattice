using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication.Tests.Chaos;
using Orleans.Lattice.Testing;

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

    /// <summary>
    /// A batch adds to a counter and another one, prepared later, deletes it. The leaf divides, and the first one ends on the new leaf. That leaf logs
    /// the row it makes of it. A replica goes by the stamps, so that row's has to be older than the delete's (issue #7131).
    /// </summary>
    [Test]
    public async Task A_replica_deletes_what_an_older_batch_has_added_on_a_new_leaf()
    {
        await using var fixture = new ProductionShipperFixture(TreeName);
        await fixture.InitializeAsync();
        var (source, replica) = (fixture.ClientOf(0).GetGrain<ILattice>(TreeName), fixture.ClientOf(1).GetGrain<ILattice>(TreeName));
        var eight = new PnCounter();
        eight.Increment("before", 8);
        await source.SetAsync("m", CrdtShape.ForPnCounter().SerializeState(eight));
        await source.SetAsync("z", Bytes("old"));
        await ArrivesAsync(replica, "z", "old");
        var (sourceLeaf, replicaLeaf) = (await LeafAsync(fixture, 0), await LeafAsync(fixture, 1));

        TaskCompletionSource[] reached = [new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously)];
        TaskCompletionSource[] release = [new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously)];
        var prepared = -1;
        fixture.BeforeOutgoingCall = (site, context) =>
        {
            if (site != fixture.ClusterIds[0] || context.InterfaceMethod?.Name != "RegisterExternalDecisionAuthorityAsync" || Interlocked.Increment(ref prepared) is var nth && nth > 1)
                return Task.CompletedTask;
            reached[nth].TrySetResult();
            return release[nth].Task;
        };
        var client = fixture.ClientOf(0);
        // The tree holds plain values, so a new batch may not bring a change (issue #7192). One that was open when the tree was
        // enabled for replication does: this one passes the check as a write of a named cluster, its own.
        var change = await source.PnCounter("m").StageIncrementAsync("batch", 2);
        Task<CrossTreeAtomicWriteOutcome> add;
        using (LatticeOriginContext.With(fixture.ClusterIds[0]))
            add = client.BeginAtomicWrite($"add-{Guid.NewGuid():N}").ForTree(TreeName).Set(change).CommitAsync();
        try
        {
            Assert.That(await Task.WhenAny(reached[0].Task, add, Task.Delay(Limit)), Is.SameAs(reached[0].Task), "precondition: the change is prepared");
            var delete = client.BeginAtomicWrite($"delete-{Guid.NewGuid():N}").ForTree(TreeName).Delete("m").CommitAsync();
            Assert.That(await Task.WhenAny(reached[1].Task, delete, Task.Delay(Limit)), Is.SameAs(reached[1].Task), "precondition: the delete is prepared");
            for (var i = 0; i < 40; i++)
                await source.SetAsync($"a-{i:D2}", Bytes("filler"));
            await ArrivesAsync(replica, "a-39", "filler");
            Assert.That(await LeafAsync(fixture, 0), Is.Not.EqualTo(sourceLeaf), "precondition: the source's leaf divided");
            Assert.That(await LeafAsync(fixture, 1), Is.Not.EqualTo(replicaLeaf), "precondition: the replica's leaf divided");

            release[0].TrySetResult();
            await add.WaitAsync(Limit);
            Assert.That(((PnCounter)CrdtShape.ForPnCounter().DeserializeState((await source.GetAsync("m"))!)).Value, Is.EqualTo(10), "precondition: the change has ended");
            release[1].TrySetResult();
            await delete.WaitAsync(Limit);
        }
        finally
        {
            release[0].TrySetResult();
            release[1].TrySetResult();
        }

        await TestPoll.UntilAsync(async () => await source.GetAsync("m") is null && await replica.GetAsync("m") is null, "both have deleted it", timeout: Limit);
        // Nothing of either batch comes after what is written now.
        await source.SetAsync("zz", Bytes("last"));
        await ArrivesAsync(replica, "zz", "last");
        Assert.That((await source.GetAsync("m"), await replica.GetAsync("m")), Is.EqualTo(((byte[]?)null, (byte[]?)null)));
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
