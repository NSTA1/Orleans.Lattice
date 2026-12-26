using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A counter is increased while a range delete over it is on its way (issue #7033). Both calls succeed, so one of the
/// two came first: the counter holds the new amount alone, or nothing.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class CounterBesideARangeDeleteIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => RangeDeleteWalkHook.Disarm();

    [Test]
    public async Task An_increase_beside_a_range_delete_is_counted_without_what_was_deleted([Values] bool duringASplit)
    {
        var id = $"counter-beside-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 16).Select(static i => $"k-{i:D2}").ToArray();
        foreach (var key in keys)
            await tree.GCounter(key).IncrementAsync("one", 2);

        var increased = new List<string>();
        async Task IncreaseAsync(int shard)
        {
            var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
            foreach (var key in keys.Where(k => map.Resolve(k) == shard && !increased.Contains(k)).ToArray())
            {
                await tree.GCounter(key).IncrementAsync("one", 7);
                increased.Add(key);
            }
        }

        if (duringASplit)
        {
            // The old shard is walked while it is frozen, and the new one after the map has changed.
            var delete = Task.CompletedTask;
            var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{id}/0");
            BeforeFlip.Arm(id, async () =>
            {
                var walked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                RangeDeleteWalkHook.ArmAfter(id, () =>
                {
                    walked.TrySetResult();
                    return Task.CompletedTask;
                });
                delete = tree.DeleteRangeAsync("k", "l");
                await walked.Task.WaitAsync(Limit);
                RangeDeleteWalkHook.Arm(id, static () => Task.CompletedTask, shard => shard == 0 ? Task.CompletedTask : IncreaseAsync(shard));
            });
            await split.SplitAsync(0);
            await split.RunSplitPassAsync();
            await TestPoll.UntilAsync(() => split.IsIdleAsync(), "the split to complete", Limit);
            await delete.WaitAsync(Limit);
        }
        else
        {
            RangeDeleteWalkHook.Arm(id, () => IncreaseAsync(0));
            await tree.DeleteRangeAsync("k", "l");
        }

        await AssertWithoutOldAmountsAsync(id, tree, keys, increased);
    }

    /// <summary>
    /// Two shards are merged while the range delete is on its way to the retiring one. It has visited the surviving
    /// shard, and the counters get there after that, with what was in them before and the increase.
    /// </summary>
    [Test]
    public async Task An_increase_beside_a_range_delete_is_counted_without_what_was_deleted_after_a_merge()
    {
        var id = $"counter-beside-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 16).Select(static i => $"k-{i:D2}").ToArray();
        foreach (var key in keys)
            await tree.GCounter(key).IncrementAsync("one", 2);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var moving = keys.Where(key => map.Resolve(key) == 1).ToList();
        var merge = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{id}/1");
        var survivorIsVisited = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = 1;
        RangeDeleteWalkHook.ArmAfter(id, () =>
        {
            survivorIsVisited.TrySetResult();
            return Task.CompletedTask;
        });
        RangeDeleteWalkHook.Arm(id, static () => Task.CompletedTask, async shard =>
        {
            if (shard != 1 || Interlocked.Exchange(ref first, 0) == 0)
                return;
            await survivorIsVisited.Task.WaitAsync(Limit);
            foreach (var key in moving)
                await tree.GCounter(key).IncrementAsync("one", 7);
            await merge.StartAsync(0);
            await TestPoll.UntilAsync(
                async () =>
                {
                    await merge.RunConsolidationPassAsync();
                    return await merge.IsIdleAsync();
                },
                "the merge to complete", Limit);
        });

        await tree.DeleteRangeAsync("k", "l").WaitAsync(Limit);

        Assert.That((await tree.GetRoutingAsync(forceRefresh: true)).Map.GetPhysicalShardIndices(), Is.EqualTo(new[] { 0 }), "precondition: the shard is merged");
        await AssertWithoutOldAmountsAsync(id, tree, keys, moving);
    }

    /// <summary>
    /// Another region gets the range delete as it was logged, with the keys it had removed. A counter that was increased
    /// there meanwhile is not among them, and its own delete follows. This region gives neither of them a stamp of its own.
    /// </summary>
    [Test]
    public async Task Another_region_leaves_a_newer_counter_to_the_delete_that_follows([Values] bool namesItsKeys, [Values] bool followsFirst)
    {
        var id = $"counter-beside-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var peer = _cluster.GrainFactory.GetGrain<IReplicationApplyGrain>(id);
        await tree.GCounter("k-old").IncrementAsync("one", 2);
        await tree.GCounter("k-new").IncrementAsync("one", 2);
        var stamp = HybridLogicalClock.Tick(HybridLogicalClock.Merge(await StampAsync("k-old"), await StampAsync("k-new")));
        await tree.GCounter("k-new").IncrementAsync("one", 7);
        var follows = HybridLogicalClock.Tick(await StampAsync("k-new"));
        Assert.That(follows, Is.GreaterThan(stamp), "precondition: the increase is newer than the range delete");

        if (followsFirst)
            await peer.ApplyDeleteAsync("k-new", follows, "other", sourceVectorClock: null);
        await peer.ApplyDeleteRangeAsync("k", "l", stamp, "other", sourceVectorClock: null, namesItsKeys ? ["k-old"] : null);

        Assert.That(await tree.GCounter("k-old").ValueAsync(), Is.Zero);
        Assert.That(await tree.GCounter("k-new").ValueAsync(), Is.EqualTo(followsFirst ? 0 : 9));
        await peer.ApplyDeleteAsync("k-new", follows, "other", sourceVectorClock: null);
        await tree.GCounter("k-new").IncrementAsync("one", 5);
        Assert.That(await tree.GCounter("k-new").ValueAsync(), Is.EqualTo(5));

        async Task<HybridLogicalClock> StampAsync(string key) => (await tree.GetWithVersionAsync(key)).Version;
    }

    private async Task AssertWithoutOldAmountsAsync(string id, ILattice tree, string[] keys, List<string> increased)
    {
        Assert.That(increased, Is.Not.Empty, "precondition: some counters were increased while the delete was on its way");
        var wrong = await WrongAsync("open");
        foreach (var shard in (await tree.GetRoutingAsync(forceRefresh: true)).Map.GetPhysicalShardIndices())
            await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/{shard}").ReopenLeavesAsync(_cluster.GrainFactory);
        wrong.AddRange(await WrongAsync("opened again"));
        Assert.That(wrong, Is.Empty);

        async Task<List<string>> WrongAsync(string when)
        {
            var found = new List<string>();
            foreach (var key in keys)
            {
                var value = await tree.GCounter(key).ValueAsync();
                if (value != 0 && !(increased.Contains(key) && value == 7))
                    found.Add($"{when}: {key} = {value}{(increased.Contains(key) ? ", increased" : "")}");
            }

            return found;
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<RangeDeleteWalkHook>();
            siloBuilder.AddOutgoingGrainCallFilter<BeforeFlip>();
        }
    }

    /// <summary>Acts once before a split changes the map of a tree.</summary>
    private sealed class BeforeFlip : IOutgoingGrainCallFilter
    {
        private static string? s_tree;
        private static Func<Task>? s_action;

        internal static void Arm(string tree, Func<Task> action) => (s_action, s_tree) = (action, tree);

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (context.SourceContext?.GrainInstance is TreeShardSplitGrain
                && context.MethodName == nameof(ILatticeRegistry.ReassignSlotsAsync)
                && Equals(context.Request.GetArgument(0), s_tree)
                && context.Request.GetArgument(1) is int[] { Length: > 0 }
                && Interlocked.Exchange(ref s_action, null) is { } action)
            {
                Task run;
                using (ExecutionContext.SuppressFlow())
                {
                    run = Task.Run(action);
                }

                await run;
            }

            await context.Invoke();
        }
    }
}
