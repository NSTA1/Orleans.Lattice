using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #4611 on a real cluster. A staged CRDT write rides a cross-tree atomic
/// batch and prepares on a key's leaf; its terminal is then held at the saga
/// coordinator. Writes below the key split that leaf, so the key's range moves to a
/// new sibling while the saga's bucket stays stranded on the donor, and an
/// acknowledged non-atomic CRDT write of the same key lands on the sibling. On
/// release, the saga's value reaches the sibling through the terminal's backstop,
/// which used to install the stage-time state last-writer-wins at a dominating
/// stamp and lose the acknowledged write. The backstop now joins the state into the
/// row, as the drain folds the delta.
/// <para>
/// The trees are declared CRDT through a merge-mode resolver, as the replication
/// package declares them: without one, the drain does not fold either, which is the
/// documented single-cluster caveat on <see cref="LatticeStagedCrdtWrite"/>.
/// </para>
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class CrdtBackstopJoinIntegrationTests
{
    private const string OrSetPrefix = "orset-backstop-";
    private const string GCounterPrefix = "gcounter-backstop-";

    /// <summary>Sorts above every filler key, so a split of its leaf moves it to the sibling.</summary>
    private const string Key = "z-key";

    private TestCluster _cluster = null!;

    /// <summary>The keys of which a shard has handed a batch's prepare on to another one, and that shard.</summary>
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, string> s_handedOn = new();

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        SagaTerminalHold.Release();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void ReleaseHold() => SagaTerminalHold.Release();

    private async Task<ILattice> CreateTreeAsync(string treeId)
    {
        var registry = _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        return _cluster.GrainFactory.GetGrain<ILattice>(treeId);
    }

    /// <summary>
    /// Commits <paramref name="staged"/> with its terminal held, runs
    /// <paramref name="whileHeld"/>, then releases the terminal and awaits the commit.
    /// </summary>
    private async Task CommitWithHeldTerminalAsync(
        string treeId, LatticeStagedCrdtWrite staged, Func<Task> whileHeld)
    {
        SagaTerminalHold.Arm();
        var commit = _cluster.GrainFactory.BeginAtomicWrite($"backstop-{Guid.NewGuid():N}")
            .ForTree(treeId).Set(staged)
            .CommitAsync();
        try
        {
            var reached = await Task.WhenAny(SagaTerminalHold.Reached, commit, Task.Delay(TimeSpan.FromSeconds(30)));
            Assert.That(reached, Is.SameAs(SagaTerminalHold.Reached),
                "precondition: the saga decided and its terminal broadcast is held");
            await whileHeld();
        }
        finally
        {
            SagaTerminalHold.Release();
        }

        Assert.That(await commit, Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
    }

    /// <summary>Splits the key's leaf: fills it from below with CRDT writes until it divides.</summary>
    private static async Task SplitBelowKeyAsync(ILattice tree, Func<string, Task> write, int fillers = 12)
    {
        for (var i = 0; i < fillers; i++)
            await write($"a-{i:D2}");
    }

    [Test]
    public async Task A_stranded_or_set_add_keeps_an_add_acknowledged_after_its_leaf_split()
    {
        var treeId = $"{OrSetPrefix}{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);
        var staged = await tree.OrSet(Key).StageAddAsync(Encoding.UTF8.GetBytes("x"), "r1");

        await CommitWithHeldTerminalAsync(treeId, staged, async () =>
        {
            await SplitBelowKeyAsync(tree, filler => tree.OrSet(filler).AddAsync(Encoding.UTF8.GetBytes("f"), "r3"));
            await AddYOfR2Async(tree);
        });

        Assert.Multiple(async () =>
        {
            Assert.That(await tree.OrSet(Key).ContainsAsync(Encoding.UTF8.GetBytes("x")), Is.True, "the saga's committed add");
            Assert.That(await tree.OrSet(Key).ContainsAsync(Encoding.UTF8.GetBytes("y")), Is.True,
                "the add acknowledged while the saga's terminal was in flight must survive it");
        });
    }

    [Test]
    public async Task A_stranded_g_counter_increment_keeps_an_increment_acknowledged_after_its_leaf_split()
    {
        var treeId = $"{GCounterPrefix}{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);
        var staged = await tree.GCounter(Key).StageIncrementAsync("A", 1);

        await CommitWithHeldTerminalAsync(treeId, staged, async () =>
        {
            await SplitBelowKeyAsync(tree, filler => tree.GCounter(filler).IncrementAsync("C", 1));
            await IncrementOfBAsync(tree);
        });

        Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(2),
            "A's committed increment and B's acknowledged increment must both count");
    }

    /// <summary>
    /// An increment mints its delta from what it reads. If the read misses the batch's committed increment of
    /// the same replica, both carry the same count, and the join keeps one of them (issue #7117). Whether or
    /// not another replica's change has already given the key a row on the new leaf.
    /// </summary>
    [Test]
    public async Task An_increment_of_the_replica_whose_committed_increment_is_on_its_way_counts([Values] bool hasOwnRow)
    {
        var treeId = $"{GCounterPrefix}{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);
        var staged = await tree.GCounter(Key).StageIncrementAsync("A", 1);

        var increment = Task.CompletedTask;
        await CommitWithHeldTerminalAsync(treeId, staged, async () =>
        {
            await SplitBelowKeyAsync(tree, filler => tree.GCounter(filler).IncrementAsync("C", 1), fillers: 11);
            if (hasOwnRow)
                await WriteRowThatStaysAsync(treeId, () => IncrementOfBAsync(tree));
            increment = tree.GCounter(Key).IncrementAsync("A", 1);
            // It may have to wait until the terminal is let go, so this only gives it time to come first.
            await Task.WhenAny(increment, Task.Delay(TimeSpan.FromSeconds(2)));
        });
        await increment;

        Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(hasOwnRow ? 3 : 2));
    }

    /// <summary>
    /// The batch's end is held back for good (issue #7128): the increment gets the batch's change from the old
    /// leaf and finishes before the end comes. Then the end brings the same change once more, and it counts once.
    /// </summary>
    [Test]
    public async Task An_increment_finishes_although_the_end_of_the_batch_before_it_is_held_back([Values] bool hasOwnRow)
    {
        var treeId = $"{GCounterPrefix}{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);
        var staged = await tree.GCounter(Key).StageIncrementAsync("A", 1);
        var expected = hasOwnRow ? 3 : 2;

        await CommitWithHeldTerminalAsync(treeId, staged, async () =>
        {
            await SplitBelowKeyAsync(tree, filler => tree.GCounter(filler).IncrementAsync("C", 1), fillers: 11);
            if (hasOwnRow)
                await WriteRowThatStaysAsync(treeId, () => IncrementOfBAsync(tree));
            await tree.GCounter(Key).IncrementAsync("A", 1).WaitAsync(TimeSpan.FromSeconds(20));
            Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(expected), "before the end has come");
        });

        Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(expected), "after the end has come as well");
    }

    /// <summary>The same for a remove: if it misses the committed add, it removes nothing.</summary>
    [Test]
    public async Task A_remove_takes_out_the_element_whose_committed_add_is_on_its_way([Values] bool hasOwnRow)
    {
        var treeId = $"{OrSetPrefix}{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);
        var staged = await tree.OrSet(Key).StageAddAsync(Encoding.UTF8.GetBytes("x"), "r1");

        var remove = Task.CompletedTask;
        await CommitWithHeldTerminalAsync(treeId, staged, async () =>
        {
            await SplitBelowKeyAsync(tree, filler => tree.OrSet(filler).AddAsync(Encoding.UTF8.GetBytes("f"), "r3"), fillers: 11);
            if (hasOwnRow)
                await WriteRowThatStaysAsync(treeId, () => AddYOfR2Async(tree));
            remove = tree.OrSet(Key).RemoveAsync(Encoding.UTF8.GetBytes("x"));
            // It may have to wait until the terminal is let go, so this only gives it time to come first.
            await Task.WhenAny(remove, Task.Delay(TimeSpan.FromSeconds(2)));
        });
        await remove;

        Assert.That(await tree.OrSet(Key).ContainsAsync(Encoding.UTF8.GetBytes("x")), Is.False);
        Assert.That(await tree.OrSet(Key).ContainsAsync(Encoding.UTF8.GetBytes("y")), Is.EqualTo(hasOwnRow));
    }

    /// <summary>
    /// Gives the key a row on its new leaf. If that divided the leaf again, the row would have moved, and a
    /// moved row is held back by a marker whatever its type.
    /// </summary>
    private async Task WriteRowThatStaysAsync(string treeId, Func<Task> write)
    {
        var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/0");
        var leaf = await shard.GetLeafIdForKeyAsync(Key);
        await write();
        Assert.That(await shard.GetLeafIdForKeyAsync(Key), Is.EqualTo(leaf), "precondition: the row was written where it is");
    }

    // The accessors read the key before they write, and that read waits for the batch's end. These write to the new
    // leaf before the end comes, so they send the delta that the accessor would mint.
    private static Task AddYOfR2Async(ILattice tree) =>
        tree.ApplyCrdtDeltaAsync(Key, LatticeMergeMode.OrSet, JsonLatticeSerializer<OrSetDelta>.Default.Serialize(new OrSetDelta
        {
            Adds = [new OrSetDeltaDot { Element = Encoding.UTF8.GetBytes("y"), ReplicaId = "r2", Counter = 1 }],
            Removes = [],
        }));

    private static Task IncrementOfBAsync(ILattice tree, string key = Key) =>
        tree.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, JsonLatticeSerializer<GCounterDelta>.Default.Serialize(
            new GCounterDelta { Increments = new Dictionary<string, long> { ["B"] = 1 } }));

    /// <summary>
    /// A value that reaches the owner while it is being merged away, and also the shard that takes
    /// over, counts once (issue #6991).
    /// </summary>
    [Test]
    public async Task An_increment_sent_to_a_shard_that_is_merged_away_and_to_its_receiver_counts_once()
    {
        var treeId = $"{GCounterPrefix}{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 2 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var key = Enumerable.Range(0, 100).Select(i => $"c-{i}").First(k => map.Resolve(k) == 1);
        await tree.GCounter(key).IncrementAsync("B", 1);
        var fold = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{treeId}/1");

        await CommitWithHeldTerminalAsync(
            treeId, await tree.GCounter(key).StageIncrementAsync("A", 1), () => fold.StartAsync(0));
        await fold.RunToEndAsync();

        Assert.That((await tree.GetRoutingAsync(forceRefresh: true)).Map.Resolve(key), Is.Zero, "precondition: the merge finished");
        Assert.That(await tree.GCounter(key).ValueAsync(), Is.EqualTo(2));
    }

    /// <summary>
    /// A batch that is prepared while its key's shard is being merged away hands each prepare on to the shard
    /// that takes over. If the change arrives there as a plain value, another replica's later change drops it,
    /// and it hides one that came after the batch had read the key (issue #7129).
    /// </summary>
    [Test]
    public async Task An_increment_prepared_while_its_shard_is_merged_away_counts_beside_another([Values] bool later)
    {
        var treeId = $"{GCounterPrefix}{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = 4 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var keys = Enumerable.Range(0, 1000).Select(i => $"c-{i:d3}").Where(k => map.Resolve(k) == 1).Take(60).ToArray();
        var key = keys[^1];
        foreach (var other in keys[..^1])
            await tree.GCounter(other).IncrementAsync("B", 1);
        var fold = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{treeId}/1");
        var staged = await tree.GCounter(key).StageIncrementAsync("A", 1);

        if (!later)
            await IncrementOfBAsync(tree, key);
        await fold.StartAsync(0);
        // The merge waits for every batch that is open at its first pass. That pass copies one leaf of many, so this batch comes after it and before the end.
        await fold.RunConsolidationPassAsync();
        await CommitWithHeldTerminalAsync(treeId, staged, async () =>
        {
            Assert.That((await tree.GetRoutingAsync(forceRefresh: true)).Map.Resolve(key), Is.EqualTo(1), "precondition: the batch was prepared before the key changed its shard");
            Assert.That(s_handedOn.GetValueOrDefault(key), Is.EqualTo($"{treeId}/0"), "precondition: the old shard handed the prepare on");
            await fold.RunUntilAsync(
                async () => (await tree.GetRoutingAsync(forceRefresh: true)).Map.Resolve(key) == 0,
                "the other shard to own the key before the batch's end comes");
            if (later)
                await IncrementOfBAsync(tree, key);
        });
        await fold.RunToEndAsync();

        Assert.That(await tree.GCounter(key).ValueAsync(), Is.EqualTo(2));
    }

    /// <summary>Declares the test trees CRDT, as the replication package's resolver does.</summary>
    private sealed class PrefixMergeModeResolver : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) =>
            treeId.StartsWith(OrSetPrefix, StringComparison.Ordinal) ? LatticeMergeMode.OrSet
            : treeId.StartsWith(GCounterPrefix, StringComparison.Ordinal) ? LatticeMergeMode.GCounter
            : null;
    }

    /// <summary>Holds the saga coordinator's terminal broadcast; every other terminal passes.</summary>
    private static class SagaTerminalHold
    {
        private static TaskCompletionSource _reached = NewSource();
        private static TaskCompletionSource _released = NewSource();
        private static int _armed;

        private static TaskCompletionSource NewSource() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static Task Reached => _reached.Task;

        internal static void Arm()
        {
            _reached = NewSource();
            _released = NewSource();
            Volatile.Write(ref _armed, 1);
        }

        internal static void Release()
        {
            Volatile.Write(ref _armed, 0);
            _released.TrySetResult();
        }

        internal static Task WaitIfArmedAsync()
        {
            if (Volatile.Read(ref _armed) == 0)
                return Task.CompletedTask;
            _reached.TrySetResult();
            return _released.Task;
        }
    }

    private sealed class SagaTerminalHoldFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (context.Grain is IShardRootGrain && context.InterfaceMethod?.Name == nameof(IShardRootGrain.SetAsync) && LatticePreparedContext.Current
                && context.SourceId?.Type == context.TargetId.Type && context.Request.GetArgument(0) is string key)
                s_handedOn[key] = context.TargetId.Key.ToString()!;

            if (context.InterfaceMethod?.Name == nameof(IShardRootGrain.AppendTxTerminalAsync)
                && context.SourceId is { } sourceId
                && sourceId.Type.ToString()?.Contains("atomicwrite", StringComparison.OrdinalIgnoreCase) == true)
            {
                await SagaTerminalHold.WaitIfArmedAsync();
            }

            await context.Invoke();
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, PrefixMergeModeResolver>();
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options => options.ConsolidationDrainLeavesPerPass = 1);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<SagaTerminalHoldFilter>();
        }
    }
}
