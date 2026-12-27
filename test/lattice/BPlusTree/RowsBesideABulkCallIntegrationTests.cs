using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Concurrency;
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
    private static readonly Storage s_storage = new();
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
        s_storage.Refuses = null;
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

    /// <summary>
    /// The rows have moved, but the shard cannot store that they have, and its root stops. The next one finds the note and
    /// reads the old root again, so that must still be there.
    /// </summary>
    [Test]
    public async Task The_old_root_stays_until_the_shard_has_stored_that_its_rows_have_moved()
    {
        var (tree, shard) = await StartAsync();
        var oldRoot = await BreakOffAsync(tree, shard);
        s_storage.Refuses = static row => row.ReplacedRoot is null;

        await tree.CountAsync();

        Assert.That(s_storage.Refusals, Is.GreaterThan(0), "precondition: the shard tried");
        Assert.That(s_storage.Has(oldRoot), Is.True);
        await CollectAsync();
        s_storage.Refuses = null;
        await AssertAllIsMovedAsync(tree, shard, oldRoot);
    }

    /// <summary>
    /// The load has shown its root and cannot store it, so the stored row names only the old one. What the shard does by itself
    /// a few seconds later must not clear that.
    /// </summary>
    [Test]
    public async Task The_old_root_stays_while_the_loaded_one_is_not_stored()
    {
        var (tree, shard) = await StartAsync();
        await tree.CountAsync();
        var oldRoot = (await shard.GetLeftmostLeafIdAsync())!.Value;
        Calls.BeforeFirstLeaf = () => tree.SetManyAsync([new(Late, [7])]);
        s_storage.Refuses = row => row.RootNodeId != oldRoot;
        Assert.That(async () => await shard.BulkLoadAsync("op", Entries), Throws.Exception, "precondition: the root is not stored");
        var refusals = s_storage.Refusals;

        await TestPoll.UntilAsync(() => s_storage.Refusals > refusals, "the shard tries again by itself", Limit);

        Assert.That(await TestPoll.TryUntilAsync(() => !s_storage.Has(oldRoot), TimeSpan.FromSeconds(3), TimeSpan.FromMilliseconds(100)), Is.False, "it stays");
        await CollectAsync();
        s_storage.Refuses = null;
        Assert.That(await tree.GetAsync(Late), Is.EqualTo(new byte[] { 7 }), "the shard opens with its old root");
        await tree.DeleteAsync(Late);
    }

    /// <summary>
    /// The old root has not answered for some time, and nobody calls the shard any more. The shard goes on trying, since that
    /// leaf holds the log of the whole tree back.
    /// </summary>
    [Test]
    public async Task The_shard_goes_on_trying_when_nobody_calls_it()
    {
        var (tree, shard) = await StartAsync();
        var oldRoot = await BreakOffAsync(tree, shard);
        Calls.FailsToRead = oldRoot;

        // From the fourth failure on, the pause is longer than the time after which the shard looks for what is left to do.
        await TestPoll.UntilAsync(
            async () =>
            {
                await tree.CountAsync();
                return Calls.FailedReads >= 4;
            },
            "the move has failed four times",
            Limit);
        Calls.FailsToRead = null;

        await TestPoll.UntilAsync(() => !s_storage.Has(oldRoot), "the rows have moved without a call", Limit);
        Assert.That(await tree.GetAsync(Late), Is.EqualTo(new byte[] { 7 }));
    }

    /// <summary>The old root's own row is lost, so it never answers again. The shard says so and is open for everything.</summary>
    [Test]
    public async Task An_old_root_whose_row_is_lost_does_not_close_the_shard_for_good()
    {
        var (tree, shard) = await StartAsync();
        var oldRoot = await BreakOffAsync(tree, shard);
        await CollectAsync();
        s_storage.Lose(oldRoot);

        await tree.CountAsync();

        await AssertIsOpenForAllAsync(shard);
        Assert.That(await tree.CountAsync(), Is.GreaterThanOrEqualTo(Entries.Count));
    }

    private static async Task AssertAllIsMovedAsync(ILattice tree, IShardRootGrain shard, GrainId oldRoot)
    {
        Assert.That(await tree.GetAsync(Late), Is.EqualTo(new byte[] { 7 }));
        Assert.That(await tree.CountAsync(), Is.EqualTo(Entries.Count + 1));
        await AssertIsOpenForAllAsync(shard);
        await TestPoll.UntilAsync(() => !s_storage.Has(oldRoot), "the old root is cleared", Limit);
    }

    private static async Task AssertIsOpenForAllAsync(IShardRootGrain shard)
    {
        Assert.That(async () => await shard.BulkLoadAsync("op2", [new("z", [1])]), Throws.InvalidOperationException.With.Message.Contains("empty shard"), "a load comes to its own check");
        await shard.BeginSplitAsync(1, [0], 64);
        await shard.AbortSplitAsync();
    }

    public enum OldRootDivides { WhenTheLogIsCleanedUp, WhenItsMoveIsTriedAgain, ForABatchBesideTheLoad }

    /// <summary>
    /// The old root still has the whole range. Once it is awake it takes in what it finds in the log of the loaded keys, has far too
    /// many and divides. The leaves that it makes are not the loaded tree's: a key written to one of them would be found by its
    /// name, and by no scan.
    /// </summary>
    [Test]
    public async Task What_a_replaced_root_divides_into_does_not_become_part_of_the_loaded_tree([Values] OldRootDivides why)
    {
        var (tree, shard) = await StartAsync();
        var expected = Entries.Select(static entry => entry.Key).Append(Late).ToList();
        GrainId oldRoot;
        if (why == OldRootDivides.ForABatchBesideTheLoad)
        {
            await tree.CountAsync();
            oldRoot = (await shard.GetLeftmostLeafIdAsync())!.Value;
            var many = Enumerable.Range(0, 25).Select(static i => KeyValuePair.Create(InPartition($"x{i:D2}", 0), new byte[] { 7 })).ToList();
            var batch = Task.CompletedTask;
            Calls.OnceLeavesAreBorn = async () =>
            {
                await tree.SetManyAsync([new(Late, [7])]);
                Calls.HoldsAppendsOf = many[0].Key;
                batch = tree.SetManyAsync(many);
                await Calls.Holding.Task.WaitAsync(Limit);
            };
            var load = shard.BulkLoadAsync("op", Entries);
            await TestPoll.UntilAsync(() => s_storage.ReplacedRoots.ContainsKey(oldRoot), "the loaded root is stored", Limit);
            Calls.LetAppendsGo();
            await batch;
            await load;
            expected.AddRange(many.Select(static entry => entry.Key));
        }
        else
        {
            // It takes the whole log in when it opens.
            oldRoot = await BreakOffAsync(tree, shard);
            await CollectAsync();
            if (why == OldRootDivides.WhenTheLogIsCleanedUp)
            {
                await _cluster.Client.GetGrain<IBPlusLeafGrain>(oldRoot).DriveStarvedCheckpointAsync();
            }
            else
            {
                s_storage.Refuses = static row => row.ReplacedRoot is null;
                await tree.CountAsync();
            }

            // Four loaded leaves and the old root, which makes four more of 41 keys.
            await TestPoll.UntilAsync(() => s_storage.LeavesOf(tree.GetPrimaryKeyString()).Count >= 9, "it has divided as often as it has to", TimeSpan.FromSeconds(20));
            s_storage.Refuses = null;
        }

        string[] later = [.. Enumerable.Range(0, 8).Select(static i => $"m{(i * 5) + 1:D4}-later"), "n"];
        foreach (var key in later)
            await tree.SetAsync(key, [5]);
        expected.AddRange(later);

        for (var opened = 0; opened < 2; opened++)
        {
            Assert.That(await tree.ScanKeysAsync().ToListAsync(), Is.EqualTo(expected.Order(StringComparer.Ordinal)), $"opened {opened}");
            Assert.That(await tree.CountAsync(), Is.EqualTo(expected.Count), $"opened {opened}");
            foreach (var key in expected)
                Assert.That(await tree.GetAsync(key), Is.Not.Null, key);
            await CollectAsync();
        }

        await TestPoll.UntilAsync(() => !s_storage.Has(oldRoot), "the old root is cleared", Limit);
        var chain = new List<GrainId>();
        for (var next = await shard.GetLeftmostLeafIdAsync(); next is { } id; next = await _cluster.Client.GetGrain<IBPlusLeafGrain>(id).GetNextSiblingAsync())
            chain.Add(id);
        Assert.That(s_storage.LeavesOf(tree.GetPrimaryKeyString()).Select(static leaf => leaf.Id), Is.EquivalentTo(chain), "no leaf is left over");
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
    /// A bulk append goes behind the last leaf, which does not get done with a write in time. Since the append has looked at
    /// it, the leaf has got confirmed rows above the first key of the append, and the write that is under way stores another.
    /// </summary>
    [Test]
    public async Task What_the_last_leaf_held_is_there_when_an_append_did_not_wait_for_its_writes()
    {
        var (tree, shard) = await StartAsync();
        await tree.SetAsync("a", [1]);
        // A partition of the log that has not answered for so long refuses other writes.
        var slowKey = InPartition("x-slow", 1);
        var slow = Task.CompletedTask;
        Calls.BeforeFirstLeaf = async () =>
        {
            await tree.SetManyAsync([.. Enum.GetNames<Decides>().Select(static name => KeyValuePair.Create(InPartition($"x-{name}", 0), new byte[] { 7 }))]);
            Calls.HoldsAppendsOf = slowKey;
            slow = tree.SetManyAsync([new(slowKey, [7])]);
            await Calls.Holding.Task.WaitAsync(Limit);
        };

        // Longer than the leaf waits for its running writes.
        await shard.BulkAppendAsync("op", Entries);

        Assert.That(slow.IsCompleted, Is.False, "precondition: the write is still under way");
        Calls.LetAppendsGo();
        await slow;
        foreach (var decides in Enum.GetValues<Decides>())
            await DecideAsync(tree, InPartition($"x-{decides}", 0), decides);
        await DecideAsync(tree, slowKey, Decides.Delete);

        for (var opened = 0; opened < 2; opened++)
        {
            foreach (var decides in Enum.GetValues<Decides>())
                await AssertDecidedAsync(tree, InPartition($"x-{decides}", 0), decides);
            Assert.That(await tree.GetAsync(slowKey), Is.Null);
            Assert.That(await tree.CountAsync(), Is.EqualTo(Entries.Count + 3));
            Assert.That(await tree.ScanKeysAsync().ToListAsync(), Is.Ordered.Using((IComparer<string>)StringComparer.Ordinal).And.Count.EqualTo(Entries.Count + 3));
            await CollectAsync();
        }
    }

    /// <summary>
    /// Since an append has looked at the last leaf, that has got a counter above its first key, and gives it to the new leaf. A
    /// change that comes to the old leaf in between, as the end of a batch does, is passed on and gets there first. Both count.
    /// </summary>
    [Test]
    public async Task A_counter_keeps_what_it_had_when_a_change_reaches_the_new_leaf_first()
    {
        const string key = "x-counter";
        var (tree, shard) = await StartAsync();
        await tree.SetAsync("a", [1]);
        var last = _cluster.Client.GetGrain<IBPlusLeafGrain>((await shard.GetLeftmostLeafIdAsync())!.Value);
        Calls.BeforeFirstLeaf = () => last.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, Amount("a", 5));
        Calls.BeforeRowsAreGiven = () => last.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, Amount("b", 3));

        await shard.BulkAppendAsync("op", Entries);

        Assert.That(Calls.BeforeRowsAreGiven is null, Is.True, "precondition: the change came in between");
        Assert.That(await ReadAsync(), Is.EqualTo(8));
        await CollectAsync();
        Assert.That(await ReadAsync(), Is.EqualTo(8), "after an opening");

        async Task<long> ReadAsync() => ((GCounter)CrdtShape.ForGCounter().DeserializeState((await tree.GetAsync(key))!)).Value;
    }

    private static byte[] Amount(string replica, long amount) => CrdtShape.ForGCounter().SerializeDelta!(new GCounterDelta { Increments = new() { [replica] = amount } });

    private static string InPartition(string key, int partition) =>
        Enumerable.Range(0, 100).Select(i => $"{key}-{i}").First(candidate => WalPartitionHash.Compute(candidate, 2) == partition);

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
        internal static Func<Task>? BeforeRowsAreGiven;
        private static bool s_isNarrowed;
        internal static GrainId? FailsToRead;
        internal static int FailedReads;
        internal static string? HoldsAppendsOf;
        internal static TaskCompletionSource Holding = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private static TaskCompletionSource s_goes = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void LetAppendsGo() => s_goes.TrySetResult();

        internal static void Reset()
        {
            LetAppendsGo();
            FailedReads = 0;
            (BeforeFirstLeaf, BeforeRowsAreGiven, s_isNarrowed, FailsToRead, HoldsAppendsOf) = (null, null, false, null, null);
            Holding = new(TaskCreationOptions.RunContinuationsAsynchronously);
            s_goes = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync) && Interlocked.Exchange(ref BeforeFirstLeaf, null) is { } before)
                await before();
            if (context.MethodName == nameof(IBPlusLeafGrain.CopyRowsForBulkLoadAsync) && FailsToRead == context.TargetId)
            {
                Interlocked.Increment(ref FailedReads);
                throw new IOException("the old root does not answer");
            }

            if (HoldsAppendsOf is { } key && context.InterfaceMethod.DeclaringType == typeof(IWalShardGrain) && Appends(context.Request, key))
            {
                Holding.TrySetResult();
                await s_goes.Task;
            }

            if (context.MethodName == nameof(IBPlusLeafGrain.MergeBulkSeedAsync) && s_isNarrowed && Interlocked.Exchange(ref BeforeRowsAreGiven, null) is { } inBetween)
                await inBetween();

            await context.Invoke();
            s_isNarrowed |= context.MethodName == nameof(IBPlusLeafGrain.NarrowHighKeyAsync);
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

    /// <summary>Storage that can refuse the row of a shard, and lose the row of a leaf.</summary>
    private sealed class Storage : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();
        private readonly ConcurrentDictionary<GrainId, string> _leafRows = new();
        private int _refusals;

        internal Func<ShardRootState, bool>? Refuses { get; set; }

        internal int Refusals => Volatile.Read(ref _refusals);

        internal bool Has(GrainId leaf) => _leafRows.TryGetValue(leaf, out var name) && _inner.GrainIds(name).Contains(leaf);

        /// <summary>The old roots that a stored row of a shard has named.</summary>
        internal ConcurrentDictionary<GrainId, bool> ReplacedRoots { get; } = new();

        internal List<(GrainId Id, LeafNodeState Row)> LeavesOf(string tree)
        {
            var leaves = new List<(GrainId, LeafNodeState)>();
            foreach (var (id, name) in _leafRows)
            {
                var row = new GrainState<LeafNodeState>();
                _inner.ReadStateAsync(name, id, row).GetAwaiter().GetResult();
                if (row.RecordExists && row.State?.TreeId == tree)
                    leaves.Add((id, row.State));
            }

            return leaves;
        }

        internal void Lose(GrainId leaf) => _inner.ClearStateAsync(_leafRows[leaf], leaf, new GrainState<LeafNodeState>());

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ReadStateAsync(stateName, grainId, grainState);

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            if (grainState.State is LeafNodeState)
                _leafRows[grainId] = stateName;
            if (grainState.State is ShardRootState { ReplacedRoot: { } replaced })
                ReplacedRoots[replaced.RootId] = true;
            if (grainState.State is not ShardRootState row || Refuses?.Invoke(row) != true)
                return _inner.WriteStateAsync(stateName, grainId, grainState);
            Interlocked.Increment(ref _refusals);
            throw new IOException("the write failed");
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ClearStateAsync(stateName, grainId, grainState);
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => s_storage));

            // No leaf reads its log by itself while a test decides.
            siloBuilder.ConfigureLattice(static options => options.LeafSnapshotMaxCoverageLagSeconds = 0);
            siloBuilder.AddOutgoingGrainCallFilter<Calls>();
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
