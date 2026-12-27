using Orleans.Concurrency;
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
/// A bulk load or append gives keys to new leaves while other writes still store rows of them on an old one (issue #7149).
/// The new leaf does not know that something is missing until it reads the log. A delete that comes before that found
/// nothing, and a create-only write replaced the value.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class RowsBesideABulkCallIntegrationTests
{
    private const string Late = "m0005-late";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown()
    {
        Calls.Reset();
        ShardRootGrain.ReplacedRootLimitForTest = null;
    }

    public enum Decides { Delete, RangeDelete, GetOrSet, CreateOnly }

    /// <summary>The load has stored its root and breaks off before it has moved what a batch write had stored on the old one.</summary>
    [Test]
    public async Task What_a_batch_stored_on_a_replaced_root_is_there_when_a_call_decides_by_it(
        [Values] Decides decides, [Values] bool rootIsKnownOnlyFromStorage)
    {
        var (tree, shard) = await StartAsync();
        await BreakOffAsync(tree, shard);
        if (rootIsKnownOnlyFromStorage)
            await CollectAsync();

        await DecideAsync(tree, Late, decides);

        var expected = Entries.Count + (decides is Decides.Delete or Decides.RangeDelete ? 0 : 1);
        Assert.That(await tree.CountAsync(), Is.EqualTo(expected));
        await CollectAsync();
        await AssertDecidedAsync(tree, Late, decides);
        Assert.That(await tree.CountAsync(), Is.EqualTo(expected), "after an opening");
    }

    /// <summary>The same load again is complete, and another one is refused, as for every shard that holds data.</summary>
    [Test]
    public async Task A_load_after_one_that_broke_off_finds_the_rows([Values] bool sameLoad)
    {
        var (tree, shard) = await StartAsync();
        await BreakOffAsync(tree, shard);

        if (sameLoad)
            await shard.BulkLoadAsync("op", Entries);
        else
            Assert.That(async () => await shard.BulkLoadAsync("op2", [new("z", [1])]), Throws.InvalidOperationException.With.Message.Contains("empty shard"));

        Assert.That(await tree.GetAsync(Late), Is.EqualTo(new byte[] { 7 }));
        Assert.That(await tree.CountAsync(), Is.EqualTo(Entries.Count + 1));
    }

    /// <summary>A counter has an amount on the old root and gets another one in the loaded tree. Both count.</summary>
    [Test]
    public async Task A_counter_keeps_what_it_had_on_a_replaced_root([Values] bool changedBefore)
    {
        var (tree, shard) = await StartAsync();
        await BreakOffAsync(tree, shard, async root => await root.ApplyCrdtDeltaAsync("m0006-counter", LatticeMergeMode.GCounter, Amount("a", 5)));
        if (changedBefore)
            await shard.ApplyCrdtDeltaAsync("m0006-counter", LatticeMergeMode.GCounter, Amount("b", 3), 0);

        Assert.That(await ReadAsync(), Is.EqualTo(changedBefore ? 8 : 5));
        await CollectAsync();
        Assert.That(await ReadAsync(), Is.EqualTo(changedBefore ? 8 : 5), "after an opening");

        async Task<long> ReadAsync() => ((GCounter)CrdtShape.ForGCounter().DeserializeState((await tree.GetAsync("m0006-counter"))!)).Value;

        static byte[] Amount(string replica, long amount) => CrdtShape.ForGCounter().SerializeDelta!(new GCounterDelta { Increments = new() { [replica] = amount } });
    }

    /// <summary>A batch write with a condition finds the value it asks for on the old root, also if it is the first call since.</summary>
    [Test]
    public async Task A_batch_with_a_condition_finds_the_rows([Values] bool rootIsKnownOnlyFromStorage)
    {
        var (tree, shard) = await StartAsync();
        await BreakOffAsync(tree, shard, static root => root.SetAsync("m0006-scored", """{"Score":1}"""u8.ToArray()));
        if (rootIsKnownOnlyFromStorage)
            await CollectAsync();
        var condition = LatticePredicateNode.Compare(
            LatticeComparisonOperator.Equal, LatticePredicateNode.Member("Score"), LatticePredicateNode.Const(LatticeConstant.Integer(1)));

        Assert.That(await shard.SetManyWherePredicateAsync([new("m0006-scored", [9]), new("m0007-new", [9])], condition), Is.EqualTo(new[] { "m0006-scored" }));

        Assert.That(await tree.GetAsync("m0006-scored"), Is.EqualTo(new byte[] { 9 }));
        Assert.That(await tree.GetAsync("m0007-new"), Is.Null);
    }

    /// <summary>
    /// The old root does not answer. The shard goes on without its rows, but refuses for a time what would decide by a
    /// missing key. Nothing has to be opened again once the old root answers.
    /// </summary>
    [Test]
    public async Task An_old_root_that_does_not_answer_does_not_close_the_shard([Values] bool forLong)
    {
        var (tree, shard) = await StartAsync();
        var oldRoot = await BreakOffAsync(tree, shard);
        Calls.FailsToRead = oldRoot;
        if (forLong)
        {
            ShardRootGrain.ReplacedRootLimitForTest = TimeSpan.Zero;
            await CollectAsync();
        }

        Assert.That(await tree.GetAsync("m0001"), Is.EqualTo(new byte[] { 1 }));
        await tree.SetAsync("m0002", [5]);
        await tree.SetManyAsync([new("m0003", [5]), new("n", [5])]);
        Assert.That(await tree.GetAsync("m0002"), Is.EqualTo(new byte[] { 5 }));
        Assert.That(await tree.CountAsync(), Is.GreaterThanOrEqualTo(Entries.Count + 1));
        if (forLong)
            Assert.That(await shard.DeleteAsync("m0004"), Is.True);
        else
            Assert.That(async () => await shard.DeleteAsync("m0004"), Throws.InstanceOf<LatticeSaturatedException>());
        Assert.That(async () => await shard.BulkLoadAsync("op2", [new("z", [1])]), Throws.InstanceOf<LatticeSaturatedException>(), "another load would leave the rows behind");
        Assert.That(async () => await shard.BeginSplitAsync(1, [0], 64), Throws.InstanceOf<LatticeSaturatedException>(), "and so would a split");

        // Another load comes to its own check only when nothing is left to move.
        Calls.FailsToRead = null;
        var refusal = new Exception();
        await TestPoll.UntilAsync(
            async () => (refusal = Assert.CatchAsync(() => shard.BulkLoadAsync("op2", [new("z", [1])]))!) is not LatticeSaturatedException,
            "the rows are here");

        Assert.That(refusal.Message, Does.Contain("empty shard"));
        Assert.That(await tree.GetAsync(Late), Is.EqualTo(new byte[] { 7 }));
        Assert.That(await tree.CountAsync(), Is.EqualTo(Entries.Count + (forLong ? 1 : 2)));
        Assert.That(await shard.DeleteAsync("n"), Is.True);
    }

    /// <summary>A shard that is purged before the rows have moved clears the old root as well.</summary>
    [Test]
    public async Task A_purge_clears_a_replaced_root()
    {
        var (tree, shard) = await StartAsync();
        var oldRoot = _cluster.Client.GetGrain<IBPlusLeafGrain>(await BreakOffAsync(tree, shard));
        Assert.That(await oldRoot.GetTreeIdAsync(), Is.Not.Null, "precondition: it is stored");

        await shard.PurgeAsync();
        await CollectAsync();

        Assert.That(await oldRoot.GetTreeIdAsync(), Is.Null);
    }

    /// <summary>
    /// A bulk append goes behind the last leaf, which does not get done with a write in time. The leaf holds a confirmed row
    /// above the first key of the append, and the write that is under way stores another.
    /// </summary>
    [Test]
    public async Task What_the_last_leaf_held_is_there_when_an_append_did_not_wait_for_its_writes()
    {
        var (tree, shard) = await StartAsync();
        await tree.SetManyAsync([new("a", [1]), .. Enum.GetNames<Decides>().Select(static name => KeyValuePair.Create($"x-{name}", new byte[] { 7 }))]);
        Calls.HoldsAppendsOf = "x-slow";
        var slow = tree.SetManyAsync([new("x-slow", [7])]);
        await Calls.Holding.Task.WaitAsync(Limit);

        // Longer than the leaf waits for its running writes.
        await shard.BulkAppendAsync("op", Entries);

        foreach (var decides in Enum.GetValues<Decides>())
            await DecideAsync(tree, $"x-{decides}", decides);
        Calls.LetAppendsGo();
        await slow;
        await DecideAsync(tree, "x-slow", Decides.Delete);

        for (var opened = 0; opened < 2; opened++)
        {
            foreach (var decides in Enum.GetValues<Decides>())
                await AssertDecidedAsync(tree, $"x-{decides}", decides);
            Assert.That(await tree.GetAsync("x-slow"), Is.Null);
            Assert.That(await tree.CountAsync(), Is.EqualTo(Entries.Count + 3));
            Assert.That(await tree.ScanKeysAsync().ToListAsync(), Is.Ordered.Using((IComparer<string>)StringComparer.Ordinal).And.Count.EqualTo(Entries.Count + 3));
            await CollectAsync();
        }
    }

    private static async Task DecideAsync(ILattice tree, string key, Decides decides)
    {
        switch (decides)
        {
            case Decides.Delete:
                Assert.That(await tree.DeleteAsync(key), Is.True, key);
                break;
            case Decides.RangeDelete:
                Assert.That(await tree.DeleteRangeAsync(key, key + "\0"), Is.EqualTo(1), key);
                break;
            case Decides.GetOrSet:
                Assert.That(await tree.GetOrSetAsync(key, [9]), Is.EqualTo(new byte[] { 7 }), key);
                break;
            case Decides.CreateOnly:
                Assert.That(await tree.SetIfVersionAsync(key, [9], HybridLogicalClock.Zero), Is.False, key);
                break;
        }

        await AssertDecidedAsync(tree, key, decides);
    }

    private static async Task AssertDecidedAsync(ILattice tree, string key, Decides decides) =>
        Assert.That(await tree.GetAsync(key), decides is Decides.Delete or Decides.RangeDelete ? Is.Null : Is.EqualTo(new byte[] { 7 }), key);

    private static List<KeyValuePair<string, byte[]>> Entries { get; } =
        [.. Enumerable.Range(0, 40).Select(static i => new KeyValuePair<string, byte[]>($"m{i:D4}", [1]))];

    private async Task<(ILattice Tree, IShardRootGrain Shard)> StartAsync()
    {
        var id = $"t-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 2, MaxLeafKeys = 10, MaxInternalChildren = 4 });
        return (_cluster.Client.GetGrain<ILattice>(id), _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0"));
    }

    /// <summary>A batch write runs beside the load, before that shows its tree, and the load fails when it reads the old root.</summary>
    private async Task<GrainId> BreakOffAsync(ILattice tree, IShardRootGrain shard, Func<IBPlusLeafGrain, Task>? alsoOnTheOldRoot = null)
    {
        await tree.CountAsync();
        var oldRoot = (await shard.GetLeftmostLeafIdAsync())!.Value;
        Calls.BeforeFirstLeaf = async () =>
        {
            await tree.SetManyAsync([new(Late, [7])]);
            if (alsoOnTheOldRoot is not null)
                await alsoOnTheOldRoot(_cluster.Client.GetGrain<IBPlusLeafGrain>(oldRoot));
            Calls.FailsToRead = oldRoot;
        };
        Assert.That(async () => await shard.BulkLoadAsync("op", Entries), Throws.InstanceOf<IOException>(), "precondition: the load breaks off");
        Assert.That(await shard.GetLeftmostLeafIdAsync(), Is.Not.EqualTo(oldRoot), "precondition: its tree is there");
        Calls.FailsToRead = null;
        return oldRoot;
    }

    private Task CollectAsync() => _cluster.Client.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);

    private sealed class Calls : IOutgoingGrainCallFilter
    {
        internal static Func<Task>? BeforeFirstLeaf;
        internal static GrainId? FailsToRead;
        internal static string? HoldsAppendsOf;
        internal static TaskCompletionSource Holding = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private static TaskCompletionSource s_goes = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void LetAppendsGo() => s_goes.TrySetResult();

        internal static void Reset()
        {
            LetAppendsGo();
            (BeforeFirstLeaf, FailsToRead, HoldsAppendsOf) = (null, null, null);
            Holding = new(TaskCreationOptions.RunContinuationsAsynchronously);
            s_goes = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync) && Interlocked.Exchange(ref BeforeFirstLeaf, null) is { } before)
                await before();
            if (context.MethodName == nameof(IBPlusLeafGrain.CopyRowsForBulkLoadAsync) && FailsToRead == context.TargetId)
                throw new IOException("the old root does not answer");
            if (HoldsAppendsOf is { } key && context.InterfaceMethod.DeclaringType == typeof(IWalShardGrain) && Appends(context.Request, key))
            {
                Holding.TrySetResult();
                await s_goes.Task;
            }

            await context.Invoke();
        }

        private static bool Appends(Orleans.Serialization.Invocation.IInvokable request, string key)
        {
            for (var i = 0; i < request.GetArgumentCount(); i++)
            {
                if ((request.GetArgument(i) is WalRecord one && one.Key == key)
                    || (request.GetArgument(i) is IEnumerable<WalRecord> many && many.Any(record => record.Key == key)))
                    return true;
            }

            return false;
        }
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));

            // No leaf reads its log by itself while a test decides.
            siloBuilder.ConfigureLattice(static options => options.LeafSnapshotMaxCoverageLagSeconds = 0);
            siloBuilder.AddOutgoingGrainCallFilter<Calls>();
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
