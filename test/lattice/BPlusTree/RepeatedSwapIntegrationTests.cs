using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A split or a fold whose coordinator stops after the shard map has changed and before it has noted that. It
/// repeats its swap. By then the new owner has taken writes, and can have handed the slot on itself (issue #7067).
/// </summary>
[TestFixture, Category("Integration"), NonParallelizable]
public sealed class RepeatedSwapIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(25);
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [TearDown]
    public void TearDown() => BatchEnd.Disarm();

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        MapChange.Disarm();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [Test]
    public async Task Repeated_swap_leaves_the_slots_and_the_rows_where_they_are_by_now(
        [Values] bool fold, [Values] bool handedOn, [Values] bool rangeDeleteBefore)
    {
        var id = $"repeated-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 64).Select(static i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
            await tree.SetAsync(key, "first"u8.ToArray());
        var (source, target) = fold ? (1, 0) : (0, 1);
        if (fold)
            await SplitAsync(id, 0);
        var before = await MapAsync(id);
        var written = Array.Empty<string>();
        var map = before;
        MapChange.Arm(
            id,
            beforeIt: async () =>
            {
                // A range delete that reaches the source after the last copy, and fails there. Its silo's clock is ahead.
                if (!rangeDeleteBefore)
                    return;
                using var ahead = LatticeHlcOverrideContext.With(new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks });
                await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{source}").DeleteRangeBoundedAsync("k-000", "k-999").WaitAsync(Limit);
            },
            afterIt: async () =>
            {
                if (handedOn)
                    await SplitAsync(id, target);
                await tree.GetRoutingAsync(forceRefresh: true);
                map = await MapAsync(id);
                written = [.. keys.Where(key => before.Resolve(key) == source && map.Resolve(key) != source)];
                foreach (var key in written)
                    await tree.SetAsync(key, "again"u8.ToArray());
            });

        await (fold ? FoldAsync(id, source, target) : SplitAsync(id, source));

        Assert.That(MapChange.Lost, Is.True, "precondition: the coordinator did not hear of its map change");
        Assert.That(written, Is.Not.Empty);
        if (handedOn)
            Assert.That(written.Any(key => map.Resolve(key) != target), Is.True, "precondition: keys moved on");
        Assert.That((await MapAsync(id)).Slots, Is.EqualTo(map.Slots), "each slot stays with its owner");
        await tree.GetRoutingAsync(forceRefresh: true);
        // The new owners read the log anew, and in it what the shards before them had logged for these keys.
        foreach (var owner in written.Select(map.Resolve).Distinct())
            await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{owner}").ReopenLeavesAsync(_cluster.Client);
        var wrong = new List<string>();
        foreach (var key in written)
        {
            if (await tree.GetAsync(key) is not { } value || Encoding.UTF8.GetString(value) != "again")
                wrong.Add(key);
        }

        Assert.That(wrong, Is.Empty, "acknowledged writes");
    }

    /// <summary>
    /// A frozen shard takes no write, but the end of a batch that it had prepared. Its clock was ahead when it did,
    /// and by the end the slot is with its second new owner, which has written the keys since (issue #7067).
    /// This has never been wrong: it holds the case, and is no proof of the rule for copies of other shards.
    /// </summary>
    [Test]
    public async Task A_batch_that_ends_on_a_frozen_shard_leaves_what_a_later_owner_wrote([Values] bool decidedBeforeTheSplit)
    {
        var id = $"batch-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 64).Select(static i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
            await tree.SetAsync(key, "first"u8.ToArray());
        var before = await MapAsync(id);
        // One write from a clock that is ahead takes the leaf's along. Its key stays, so the split does not carry it on.
        using (LatticeHlcOverrideContext.With(new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks }))
            await tree.SetAsync("k-000", "ahead"u8.ToArray());

        BatchEnd.Arm(id, holdsDecision: !decidedBeforeTheSplit);
        var batch = tree.SetManyAtomicAsync([.. keys[1..].Select(static key => KeyValuePair.Create(key, "batch"u8.ToArray()))]);
        await BatchEnd.Reached.WaitAsync(Limit);
        var map = before;
        var written = Array.Empty<string>();
        MapChange.Arm(
            id,
            beforeIt: () =>
            {
                BatchEnd.Decide();
                return BatchEnd.ReachedDonor.WaitAsync(Limit);
            },
            afterIt: async () =>
            {
                await SplitAsync(id, 1);
                await tree.GetRoutingAsync(forceRefresh: true);
                map = await MapAsync(id);
                written = [.. keys[1..].Where(key => map.Resolve(key) == 2)];
                foreach (var key in written)
                    await tree.SetAsync(key, "again"u8.ToArray());
                BatchEnd.Release();
                await batch.WaitAsync(Limit);
            });

        await SplitAsync(id, 0);

        Assert.That(written, Is.Not.Empty, "precondition: keys moved on");
        Assert.That(map.Resolve("k-000"), Is.Zero, "precondition: the write from a clock that is ahead was not copied");
        var root = _cluster.Client.GetGrain<IShardRootGrain>($"{id}/2");
        var open = await WrongAsync();
        await root.ReopenLeavesAsync(_cluster.Client);
        Assert.Multiple(async () =>
        {
            Assert.That(open, Is.Empty, "acknowledged writes");
            Assert.That(await WrongAsync(), Is.Empty, "acknowledged writes, the log read anew");
        });

        async Task<List<string>> WrongAsync()
        {
            var wrong = new List<string>();
            foreach (var key in written)
            {
                if (await tree.GetAsync(key) is not { } value || Encoding.UTF8.GetString(value) != "again")
                    wrong.Add(key);
            }

            return wrong;
        }
    }

    private async Task<ShardMap> MapAsync(string id) =>
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(id)
            ?? ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, 1);

    private async Task SplitAsync(string id, int source)
    {
        var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/{source}");
        await split.SplitAsync(source);
        await UntilIdleAsync(split.RunSplitPassAsync, split.IsIdleAsync);
    }

    private async Task FoldAsync(string id, int donor, int survivor)
    {
        var fold = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{donor}");
        await fold.StartAsync(survivor);
        await UntilIdleAsync(fold.RunConsolidationPassAsync, fold.IsIdleAsync);
    }

    private static Task UntilIdleAsync(Func<Task> pass, Func<Task<bool>> isIdle) => TestPoll.UntilAsync(
        async () =>
        {
            if (await isIdle())
                return true;
            try
            {
                await pass();
            }
            catch (IOException) when (MapChange.Lost)
            {
            }

            return false;
        },
        "the migration to end",
        timeout: TimeSpan.FromMinutes(2));

    /// <summary>Runs an action before and after a tree's next map change, and then loses the answer to it.</summary>
    private sealed class MapChange : IOutgoingGrainCallFilter
    {
        private static string? _tree;
        private static Func<Task>? _beforeIt;
        private static Func<Task>? _afterIt;

        internal static bool Lost { get; private set; }

        internal static void Arm(string tree, Func<Task> beforeIt, Func<Task> afterIt) =>
            (_beforeIt, _afterIt, Lost, _tree) = (beforeIt, afterIt, false, tree);

        internal static void Disarm() => _tree = null;

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (_tree is { } tree
                && context.SourceContext?.GrainInstance is TreeShardSplitGrain or TreeShardConsolidationGrain
                && context.MethodName == nameof(ILatticeRegistry.ReassignSlotsAsync)
                && Equals(context.Request.GetArgument(0), tree)
                && context.Request.GetArgument(1) is int[] { Length: > 0 }
                && Interlocked.CompareExchange(ref _tree, null, tree) == tree)
            {
                await RunAsync(_beforeIt!);
                await context.Invoke();
                await RunAsync(_afterIt!);
                Lost = true;
                throw new IOException("the answer was lost");
            }

            await context.Invoke();
        }

        private static async Task RunAsync(Func<Task> action)
        {
            Task run;
            using (ExecutionContext.SuppressFlow())
            {
                run = Task.Run(action);
            }

            await run;
        }
    }

    /// <summary>Holds back a batch's end from the shard it was prepared on, and before that its decision if asked to.</summary>
    private sealed class BatchEnd : IOutgoingGrainCallFilter
    {
        private static string? _tree;
        private static TaskCompletionSource _decision = new(), _end = new(), _reached = new(), _reachedDonor = new();

        internal static Task Reached => _reached.Task;

        internal static Task ReachedDonor => _reachedDonor.Task;

        internal static void Arm(string tree, bool holdsDecision)
        {
            _decision = New();
            _end = New();
            _reached = New();
            _reachedDonor = New();
            if (!holdsDecision)
                _decision.SetResult();
            _tree = tree;
            static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        internal static void Decide() => _decision.TrySetResult();

        internal static void Release() => _end.TrySetResult();

        internal static void Disarm()
        {
            _tree = null;
            _decision.TrySetResult();
            _end.TrySetResult();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (_tree is { } tree)
            {
                if (context.MethodName == nameof(ITxRegistryGrain.MarkCommittedAsync))
                {
                    if (!_decision.Task.IsCompleted)
                        _reached.TrySetResult();
                    await _decision.Task;
                }
                else if (context.MethodName == nameof(IShardRootGrain.AppendTxTerminalAsync) && context.TargetId.Key.ToString() == $"{tree}/0")
                {
                    _reached.TrySetResult();
                    _reachedDonor.TrySetResult();
                    await _end.Task;
                }
            }

            await context.Invoke();
        }
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<MapChange>();
            siloBuilder.AddOutgoingGrainCallFilter<BatchEnd>();
        }
    }
}
