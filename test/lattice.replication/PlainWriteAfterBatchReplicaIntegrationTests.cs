using Orleans.Core.Internal;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication.Tests.Chaos;


namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// A tree is declared to hold plain values, and a batch adds to a counter in it (issue #7094). What the same cluster writes to the
/// key afterwards replaces the counter in the other cluster as well, however late the batch gets there.
/// </summary>
[TestFixture]
[NonParallelizable]
[Category("Integration")]
public sealed class PlainWriteAfterBatchReplicaIntegrationTests
{
    private const string TreeName = "plain-write-after-batch";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    /// <summary>What happens to a key, in this order, and what it holds then. "add" is a batch that adds 2, "value" one that writes 100.</summary>
    private static readonly (string Steps, long? Holds)[] Orders =
    [
        ("add", 2), ("add, delete", null), ("add, write", 100), ("add, value", 100), ("add, value, delete", null), ("add, value, add", 102),
        ("add, write, add", 102), ("write, add", 102), ("write, add, delete", null),
    ];

    [Test]
    public async Task Both_clusters_hold_what_was_written_last([Values("ships at once", "ships later", "ships later, and both leaves divide")] string how)
    {
        await using var fixture = new ProductionShipperFixture(TreeName);
        await fixture.InitializeAsync();
        var (source, replica) = (fixture.ClientOf(0).GetGrain<ILattice>(TreeName), fixture.ClientOf(1).GetGrain<ILattice>(TreeName));
        var hundred = new PnCounter();
        hundred.Increment("plain", 100);
        var plain = CrdtShape.ForPnCounter().SerializeState(hundred);
        await source.SetAsync("first", plain);
        await ArrivesAsync(replica, "first");
        var before = (await LeafAsync(fixture, 0), await LeafAsync(fixture, 1));

        if (how != "ships at once")
            fixture.TransportOf(0).IsolateSite(fixture.ClusterIds[1]);
        foreach (var (steps, _) in Orders)
        {
            foreach (var step in steps.Split(", "))
                await DoAsync(step, KeyOf(steps));
        }

        if (how.EndsWith("divide"))
        {
            for (var i = 0; i < 40; i++)
                await source.SetAsync($"a-{i:D2}", plain);
        }

        fixture.TransportOf(0).HealSite(fixture.ClusterIds[1]);
        await source.SetAsync("z", plain);
        await ArrivesAsync(replica, "z");
        await Task.Delay(TimeSpan.FromSeconds(2));
        if (how.EndsWith("divide"))
        {
            Assert.That(await LeafAsync(fixture, 0), Is.Not.EqualTo(before.Item1), "precondition: the source's leaf divided");
            Assert.That(await LeafAsync(fixture, 1), Is.Not.EqualTo(before.Item2), "precondition: the replica's leaf divided");
        }

        await AreAsync("open");
        for (var site = 0; site < 2; site++)
            await fixture.ClientOf(site).GetGrain<IBPlusLeafGrain>((await LeafAsync(fixture, site))!.Value).AsReference<IGrainManagementExtension>().DeactivateOnIdle();
        await Task.Delay(TimeSpan.FromSeconds(1));
        await AreAsync("opened again");

        async Task DoAsync(string step, string key)
        {
            switch (step)
            {
                case "delete":
                    await source.DeleteAsync(key);
                    break;
                case "write":
                    await source.SetAsync(key, plain);
                    break;
                default:
                    var batch = fixture.ClientOf(0).BeginAtomicWrite($"{step}-{Guid.NewGuid():N}").ForTree(TreeName);
                    batch = step == "value" ? batch.Set(key, plain) : batch.Set(await source.PnCounter(key).StageIncrementAsync($"r{Guid.NewGuid():N}", 2));
                    Assert.That(await batch.CommitAsync().WaitAsync(Limit), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
                    break;
            }
        }

        async Task AreAsync(string when)
        {
            await HoldAsync(source, replica, [.. Orders.Select(static order => (KeyOf(order.Steps), order.Holds))], when);
        }
    }

    /// <summary>
    /// The keys move in the other cluster while the batch is open: to a new shard, or to the new leaf of one that divides. The new place gets the batch's
    /// change from the old one.
    /// </summary>
    [Test]
    public async Task Both_clusters_hold_what_was_written_last_when_the_keys_move_in_the_other_one_meanwhile([Values("to a new shard", "to a new leaf")] string where, [Values] bool newPlaceHasWritten)
    {
        await using var fixture = new ProductionShipperFixture(TreeName);
        await fixture.InitializeAsync();
        var (source, replica) = (fixture.ClientOf(0).GetGrain<ILattice>(TreeName), fixture.ClientOf(1).GetGrain<ILattice>(TreeName));
        var hundred = new PnCounter();
        hundred.Increment("plain", 100);
        var plain = CrdtShape.ForPnCounter().SerializeState(hundred);
        var keys = new[] { "nothing", "delete", "write" }.SelectMany(static then => Enumerable.Range(0, 4).Select(i => (Then: then, Key: $"m-{then}-{i}"))).ToArray();
        foreach (var (_, key) in keys)
            await source.SetAsync(key, plain);
        await source.SetAsync("first", plain);
        await ArrivesAsync(replica, "first");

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
        var batch = fixture.ClientOf(0).BeginAtomicWrite($"add-{Guid.NewGuid():N}").ForTree(TreeName);
        foreach (var (_, key) in keys)
            batch = batch.Set(await source.PnCounter(key).StageIncrementAsync("batch", 2));
        var write = batch.CommitAsync();
        try
        {
            Assert.That(await Task.WhenAny(reached.Task, write, Task.Delay(Limit)), Is.SameAs(reached.Task), "precondition: the batch decided");
            await source.SetAsync("then", plain);
            await ArrivesAsync(replica, "then");
            await Task.Delay(TimeSpan.FromSeconds(1));

            if (where == "to a new shard")
            {
                var split = fixture.ClientOf(1).GetGrain<ITreeShardSplitGrain>($"{TreeName}/0");
                await split.SplitAsync(0);
                await split.RunSplitPassAsync();
                Assert.That(await split.IsIdleAsync(), Is.True, "precondition: the split is done");
                var map = (await replica.GetRoutingAsync(forceRefresh: true)).Map;
                foreach (var group in keys.GroupBy(static key => key.Then))
                    Assert.That(group.Count(key => map.Resolve(key.Key) != 0), Is.Positive, $"precondition: a key of '{group.Key}' has moved");
                if (newPlaceHasWritten)
                    await replica.SetAsync(Enumerable.Range(0, 1000).Select(static i => $"n-{i}").First(key => map.Resolve(key) != 0), plain);
            }
            else
            {
                var before = await LeafAsync(fixture, 1);
                for (var i = 0; i < 40; i++)
                    await replica.SetAsync($"a-{i:D2}", plain);
                Assert.That(await LeafAsync(fixture, 1), Is.Not.EqualTo(before), "precondition: the leaf has divided");
                if (newPlaceHasWritten)
                    await replica.SetAsync("m-other", plain);
            }
        }
        finally
        {
            release.TrySetResult();
        }

        Assert.That(await write.WaitAsync(Limit), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
        foreach (var (then, key) in keys)
        {
            if (then == "delete")
                await source.DeleteAsync(key);
            else if (then == "write")
                await source.SetAsync(key, plain);
        }

        await source.SetAsync("z", plain);
        await ArrivesAsync(replica, "z");
        await HoldAsync(source, replica, [.. keys.Select(static key => (key.Key, key.Then switch { "delete" => (long?)null, "write" => 100, _ => 102 }))], "after the move");
    }

    /// <summary>
    /// A region is created anew and filled with an import, while batches of the other cluster change the same counters. The change can come before the row
    /// that it was made on, and the imported row can hold it already.
    /// </summary>
    [Test]
    public async Task A_region_that_is_filled_while_batches_run_holds_what_the_other_one_holds([Values(1, 50)] int importWaitsAt)
    {
        await using var fixture = new ProductionShipperFixture(TreeName);
        await fixture.InitializeAsync();
        var (source, replica) = (fixture.ClientOf(0).GetGrain<ILattice>(TreeName), fixture.ClientOf(1).GetGrain<ILattice>(TreeName));
        var hundred = new PnCounter();
        hundred.Increment("plain", 100);
        var plain = CrdtShape.ForPnCounter().SerializeState(hundred);
        var keys = Enumerable.Range(0, 100).Select(static i => $"m-{i:D3}").ToArray();
        var shipped = new System.Collections.Concurrent.ConcurrentDictionary<string, bool>();
        fixture.TransportOf(0).OnBatchObserved = batch =>
        {
            foreach (var record in batch)
                shipped[record.Key ?? ""] = true;
        };
        fixture.TransportOf(0).LosesWhatArrives = true;
        await Task.WhenAll(keys.Select(key => source.SetAsync(key, plain)));
        await UntilAsync(() => Task.FromResult(keys.All(shipped.ContainsKey)), "precondition: every row is shipped");
        await Task.Delay(TimeSpan.FromSeconds(1));
        fixture.TransportOf(0).OnBatchObserved = null;
        fixture.TransportOf(0).LosesWhatArrives = false;
        foreach (var key in keys)
            Assert.That(await replica.GetAsync(key), Is.Null, "precondition: the new region has nothing");

        var waits = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.BeforeImportedItem = place =>
        {
            if (place == importWaitsAt)
                waits.TrySetResult();
            return place >= importWaitsAt ? release.Task : Task.CompletedTask;
        };
        var added = new int[keys.Length];
        try
        {
            var coordinator = new LatticeBootstrapCoordinator(fixture.ClientOf(1));
            await coordinator.BootstrapAsync(TreeName, fixture.ClusterIds[0]);
            Assert.That(await Task.WhenAny(waits.Task, Task.Delay(Limit)), Is.SameAs(waits.Task), "precondition: the import waits");
            for (var i = 0; i < 40; i++)
            {
                var batch = fixture.ClientOf(0).BeginAtomicWrite($"add-{Guid.NewGuid():N}").ForTree(TreeName);
                foreach (var chosen in new[] { i, i + 20, (i * 7) % 60 }.Distinct())
                {
                    batch = batch.Set(await source.PnCounter(keys[chosen]).StageIncrementAsync($"batch-{i}", 2));
                    added[chosen] += 2;
                }

                Assert.That(await batch.CommitAsync().WaitAsync(Limit), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
            }

            await source.SetAsync("z", plain);
            await ArrivesAsync(replica, "z");
            release.TrySetResult();
            await UntilAsync(async () => (await coordinator.GetStatusAsync(TreeName)).Phase == LatticeBootstrapState.LiveIncremental, "precondition: the import ends");
        }
        finally
        {
            release.TrySetResult();
        }

        await HoldAsync(source, replica, [.. keys.Select((key, i) => (key, (long?)100 + added[i]))], "after the import");
    }

    /// <summary>The keys are shipped from several partitions of the log, so the last ones can arrive a little later. A difference that stays is the fault.</summary>
    private static async Task HoldAsync(ILattice source, ILattice replica, (string Key, long? Holds)[] keys, string when)
    {
        var expected = keys.Select(static key => (key.Key, key.Holds, key.Holds)).ToArray();
        List<(string, long?, long?)> held;
        var from = DateTime.UtcNow;
        while (true)
        {
            held = [];
            foreach (var (key, _) in keys)
                held.Add((key, await ReadAsync(source, key), await ReadAsync(replica, key)));
            if (held.SequenceEqual(expected) || DateTime.UtcNow - from > TimeSpan.FromSeconds(30))
                break;
            await Task.Delay(200);
        }

        TestContext.Out.WriteLine($"{when}: {(DateTime.UtcNow - from).TotalSeconds:F1} s");
        Assert.That(held, Is.EqualTo(expected), when);
        // What is right for a moment only is not: an end or a write can still be on its way.
        await Task.Delay(TimeSpan.FromSeconds(1));
        foreach (var (key, holds) in keys)
            Assert.That((await ReadAsync(source, key), await ReadAsync(replica, key)), Is.EqualTo((holds, holds)), $"{key} {when}, a second later");
    }

    private static string KeyOf(string steps) => $"m-{steps.Replace(", ", "-")}";

    private static async Task<long?> ReadAsync(ILattice tree, string key) =>
        await tree.GetAsync(key) is { } bytes ? ((PnCounter)CrdtShape.ForPnCounter().DeserializeState(bytes)).Value : null;

    private static async Task<GrainId?> LeafAsync(ProductionShipperFixture fixture, int site) =>
        await fixture.ClientOf(site).GetGrain<IShardRootGrain>($"{TreeName}/0").GetLeafIdForKeyAsync("m-add");

    private static Task ArrivesAsync(ILattice tree, string key) => UntilAsync(async () => await tree.GetAsync(key) is not null, $"precondition: {key} arrives");

    private static async Task UntilAsync(Func<Task<bool>> isSo, string what)
    {
        var deadline = DateTime.UtcNow + Limit;
        while (!await isSo())
        {
            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), what);
            await Task.Delay(50);
        }
    }
}
