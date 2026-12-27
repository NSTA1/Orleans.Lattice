using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The leaves and parent nodes of a bulk load that breaks off before it has published its tree: nothing names them if it is
/// never made again (issue #7139).
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class AbandonedBulkLoadIntegrationTests
{
    private const string TreeId = "t";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Cadence = TimeSpan.FromMilliseconds(200);

    /// <summary>Longer than a shard root waits before it looks for what a load has left.</summary>
    private static readonly TimeSpan LongEnough = ShardRootGrain.BulkSwitchIdleClose + TimeSpan.FromSeconds(4);
    private static Storage s_storage = new();
    private static InMemoryWalStorageProvider s_wal = new();
    private static string? s_failsAt;
    private static int s_callsBefore;
    private static List<GrainId> s_failsFor = [];
    private static int s_failures;

    [SetUp]
    public void SetUp() => (s_storage, s_wal, s_failsAt, s_failsFor, s_failures, ShardRootGrain.AbandonedAppendAgeForTest) = (new(), new(), null, [], 0, TimeSpan.FromSeconds(1));

    [TearDown]
    public void TearDown() => ShardRootGrain.AbandonedAppendAgeForTest = null;

    [Test]
    public async Task Parts_of_a_load_that_is_never_repeated_are_cleared([Values] bool raw, [Values] bool shardHasALeaf, [Values] bool atTheParents)
    {
        await using var cluster = await DeployAsync();
        var (tree, shard) = await StartAsync(cluster);
        if (shardHasALeaf)
            await tree.CountAsync();
        var left = await BreakOffAsync(shard, raw, atTheParents);

        // The shard root that follows knows the load only from its row.
        await CollectAsync(cluster);
        await tree.SetAsync("z", [1]);

        await TestPoll.UntilAsync(() => !Rows().Intersect(left).Any(), "the parts are cleared", Limit, Cadence);
        await TestPoll.UntilAsync(async () => (await ShardRowAsync())!.BulkLoadsBegun is null, "the row does not name the load any more", Limit, Cadence);
        Assert.That(await tree.GetAsync("z"), Is.EqualTo(new byte[] { 1 }));
        await cluster.StopAllSilosAsync();
    }

    /// <summary>Nobody calls the shard again after the attempt that fails, so it has to come back by itself.</summary>
    [TestCase(nameof(IBPlusLeafGrain.GetKeyRangeAndNextSiblingAsync))]
    [TestCase(nameof(IBPlusInternalGrain.ClearGrainStateAsync))]
    [TestCase("the row's write")]
    public async Task A_clean_up_that_fails_is_tried_again(string failsAt)
    {
        await using var cluster = await DeployAsync();
        var (tree, shard) = await StartAsync(cluster);
        await tree.CountAsync();
        var left = await BreakOffAsync(shard, raw: false, atTheParents: true);
        (s_failsFor, s_failures) = (left, 2);
        if (failsAt == "the row's write")
            s_storage.RefusesToForget = true;
        else
            s_failsAt = failsAt;

        await TestPoll.UntilAsync(async () => (await ShardRowAsync())!.BulkLoadsBegun is null, "the row does not name the load any more", Limit, Cadence);
        Assert.That(s_failures, Is.LessThanOrEqualTo(0), "precondition: the first attempts failed");
        Assert.That(Rows().Intersect(left), Is.Empty);
        await cluster.StopAllSilosAsync();
    }

    [Test]
    public async Task A_purge_clears_the_parts_of_a_load_that_broke_off([Values] bool shardHasALeaf, [Values] bool atTheParents)
    {
        await using var cluster = await DeployAsync();
        var (tree, shard) = await StartAsync(cluster);
        if (shardHasALeaf)
            await tree.CountAsync();
        ShardRootGrain.AbandonedAppendAgeForTest = TimeSpan.FromHours(1);
        var left = await BreakOffAsync(shard, raw: false, atTheParents);

        await shard.PurgeAsync();

        Assert.That(Rows().Intersect(left), Is.Empty);
        await cluster.StopAllSilosAsync();
    }

    [Test]
    public async Task A_load_that_is_made_again_is_complete([Values] bool raw, [Values] bool afterTheCleanUp)
    {
        await using var cluster = await DeployAsync();
        var (tree, shard) = await StartAsync(cluster);
        if (!afterTheCleanUp)
            ShardRootGrain.AbandonedAppendAgeForTest = TimeSpan.FromHours(1);
        var left = await BreakOffAsync(shard, raw, atTheParents: true);
        if (afterTheCleanUp)
            await TestPoll.UntilAsync(() => !Rows().Intersect(left).Any(), "the parts are cleared, also without a root", Limit, Cadence);

        await LoadAsync(shard, raw);

        Assert.That((await ShardRowAsync())!.BulkLoadsBegun, Is.Null, "a published load leaves no note");
        ShardRootGrain.AbandonedAppendAgeForTest = TimeSpan.FromSeconds(1);
        var parts = Rows();
        Assert.That(await TestPoll.TryUntilAsync(() => parts.Except(Rows()).Any(), LongEnough, Cadence), Is.False, "nothing of a published tree is cleared");
        await ExpectAllAsync(tree);
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// A load shows its tree before the shard's row names it. A write that was confirmed there was gone after a crash.
    /// </summary>
    [Test]
    public async Task A_write_is_confirmed_in_a_shown_tree_only_once_the_row_names_it([Values] bool shardHasALeaf, [Values] bool theWriteFails)
    {
        await using (var first = await DeployAsync())
        {
            var (tree, shard) = await StartAsync(first);
            if (shardHasALeaf)
                await tree.CountAsync();
            s_storage.OnlyRoot = (await ShardRowAsync())?.RootNodeId;
            s_storage.RefusesRoots = theWriteFails;
            s_storage.HoldsRoots = theWriteFails ? null : new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var load = LoadAsync(shard, raw: false);
            if (theWriteFails)
                Assert.That(async () => await load, Throws.Exception, "precondition: the root is not stored");
            else
                await s_storage.Holding.Task.WaitAsync(Limit);

            var write = tree.SetManyAsync([new("m0005-late", [7])]);
            if (theWriteFails)
                Assert.That(async () => await write, Throws.InstanceOf<TimeoutException>().With.Message.Contains("#7145"), "the write is not confirmed");
            else
                Assert.That(await TestPoll.TryUntilAsync(() => write.IsCompleted, TimeSpan.FromSeconds(2), Cadence), Is.False, "the write waits");

            s_storage.RefusesRoots = false;
            s_storage.HoldsRoots?.SetResult();
            await (theWriteFails ? tree.SetManyAsync([new("m0005-late", [7])]) : write);
            Assert.That((await ShardRowAsync())!.RootNodeId, Is.Not.Null.And.Not.EqualTo(s_storage.OnlyRoot));
            await first.KillSiloAsync(first.Primary!);
        }

        await using var second = await DeployAsync();
        var after = second.Client.GetGrain<ILattice>(TreeId);
        Assert.That(await after.GetAsync("m0005-late"), Is.EqualTo(new byte[] { 7 }));
        Assert.That(await after.CountAsync(), Is.EqualTo(Entries.Count + 1));
        await second.StopAllSilosAsync();
    }

    /// <summary>
    /// A batch write with a condition decides by what the shard holds, so it waits until the load has moved what it finds on
    /// the old root. The load waits for the batch writes that came before that, and must not wait for this one (issue #7149).
    /// </summary>
    [Test]
    public async Task A_batch_with_a_condition_beside_the_end_of_a_load_is_not_refused()
    {
        await using var cluster = await DeployAsync();
        var (tree, shard) = await StartAsync(cluster);
        await tree.CountAsync();
        s_storage.OnlyRoot = (await ShardRowAsync())!.RootNodeId;
        s_storage.HoldsRoots = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var load = LoadAsync(shard, raw: false);
        await s_storage.Holding.Task.WaitAsync(Limit);

        var condition = LatticePredicateNode.Compare(
            LatticeComparisonOperator.Equal, LatticePredicateNode.Member("Score"), LatticePredicateNode.Const(LatticeConstant.Integer(1)));
        Task<IReadOnlyList<string>>[] batches = [.. Enumerable.Range(0, 3).Select(i => shard.SetManyWherePredicateAsync([new($"n{i}", [1])], condition))];
        Assert.That(await TestPoll.TryUntilAsync(() => batches.Any(static batch => batch.IsCompleted), TimeSpan.FromSeconds(2), Cadence), Is.False, "precondition: they wait for the root");
        s_storage.HoldsRoots.SetResult();

        await load;
        Assert.That(await Task.WhenAll(batches), Has.All.Empty, "no key has a value that matches");
        await ExpectAllAsync(tree);
        await cluster.StopAllSilosAsync();
    }

    private static List<KeyValuePair<string, byte[]>> Entries { get; } =
        [.. Enumerable.Range(0, 100).Select(static i => new KeyValuePair<string, byte[]>($"m{i:D4}", [1]))];

    private static async Task ExpectAllAsync(ILattice tree)
    {
        Assert.That(await tree.CountAsync(), Is.EqualTo(Entries.Count));
        foreach (var (key, value) in Entries)
            Assert.That(await tree.GetAsync(key), Is.EqualTo(value), key);
    }

    private static Task LoadAsync(IShardRootGrain shard, bool raw) => raw
        ? shard.BulkLoadRawAsync("op", [.. Entries.Select(static (e, i) => new LwwEntry(e.Key, LwwValue<byte[]>.Create(e.Value, new HybridLogicalClock { WallClockTicks = 1, Counter = i })))])
        : shard.BulkLoadAsync("op", Entries);

    /// <summary>Breaks the load off, and returns the rows of the leaves and parents it leaves behind.</summary>
    private static async Task<List<GrainId>> BreakOffAsync(IShardRootGrain shard, bool raw, bool atTheParents)
    {
        var before = Rows();
        (s_callsBefore, s_failsAt) = (2, atTheParents ? nameof(IBPlusInternalGrain.InitializeWithChildrenForTreeAsync) : nameof(IBPlusLeafGrain.InitializeSiblingAsync));
        Assert.That(async () => await LoadAsync(shard, raw), Throws.InstanceOf<IOException>(), "precondition: the load breaks off");
        s_failsAt = null;
        var left = Rows().Except(before).ToList();
        Assert.That(left, Has.Count.EqualTo(atTheParents ? 12 : 2), "precondition: its parts are left");
        return left;
    }

    private static List<GrainId> Rows() =>
        [.. s_storage.Inner.GrainIds(TopologySeedPersist.LeafStateName), .. s_storage.Inner.GrainIds(TopologySeedPersist.InternalStateName)];

    private static async Task<ShardRootState?> ShardRowAsync()
    {
        if (!s_storage.Inner.GrainIds(TopologySeedPersist.ShardRootStateName).Any(id => id.Key.ToString() == $"{TreeId}/0"))
            return null;
        var row = new GrainState<ShardRootState>(new ShardRootState());
        await s_storage.Inner.ReadStateAsync(TopologySeedPersist.ShardRootStateName, s_storage.Inner.GrainIds(TopologySeedPersist.ShardRootStateName).Single(id => id.Key.ToString() == $"{TreeId}/0"), row);
        return row.State;
    }

    private static async Task<(ILattice Tree, IShardRootGrain Shard)> StartAsync(TestCluster cluster)
    {
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(TreeId, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = 10, MaxInternalChildren = 4 });
        return (cluster.Client.GetGrain<ILattice>(TreeId), cluster.Client.GetGrain<IShardRootGrain>($"{TreeId}/0"));
    }

    private static Task CollectAsync(TestCluster cluster) => cluster.Client.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);

    private static async Task<TestCluster> DeployAsync()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<Silo>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    private sealed class FailingCall : IOutgoingGrainCallFilter
    {
        public Task Invoke(IOutgoingGrainCallContext context) =>
            context.MethodName == s_failsAt
                && (s_failsFor.Count == 0
                    ? Interlocked.Decrement(ref s_callsBefore) < 0
                    : s_failsFor.Contains(context.TargetId) && Interlocked.Decrement(ref s_failures) >= 0)
                ? throw new IOException("the call failed")
                : context.Invoke();
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => s_storage));
            siloBuilder.AddWalStorage(_ => s_wal);
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddOutgoingGrainCallFilter<FailingCall>();
            siloBuilder.UseInMemoryReminderService();
        }
    }

    /// <summary>Storage that outlives a silo and can refuse a shard's row that has another root.</summary>
    private sealed class Storage : IGrainStorage
    {
        public EnumerableMemoryGrainStorage Inner { get; } = new();

        public bool RefusesRoots { get; set; }

        public GrainId? OnlyRoot { get; set; }

        /// <summary>While set, the write of another root waits for it.</summary>
        public TaskCompletionSource? HoldsRoots { get; set; }

        public TaskCompletionSource Holding { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Refuses to store the shard's row without a load, as long as failures are left.</summary>
        public bool RefusesToForget { get; set; }

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => Inner.ReadStateAsync(stateName, grainId, grainState);

        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            if (grainState.State is ShardRootState row && grainId.Key.ToString() == $"{TreeId}/0")
            {
                var isAnotherRoot = row.RootNodeId is { } root && root != OnlyRoot;
                if ((RefusesRoots && isAnotherRoot) || (RefusesToForget && row.BulkLoadsBegun is null && Interlocked.Decrement(ref s_failures) >= 0))
                    throw new IOException("the write failed");
                if (HoldsRoots is { } held && isAnotherRoot)
                {
                    Holding.TrySetResult();
                    await held.Task;
                }
            }

            await Inner.WriteStateAsync(stateName, grainId, grainState);
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => Inner.ClearStateAsync(stateName, grainId, grainState);
    }
}
