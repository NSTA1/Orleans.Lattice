using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7153: keys move to another shard, or the tree to another copy, between the moment a bulk load or append reads
/// the map and the moment a shard stores its part. Every confirmed key can be read afterwards, and is counted once.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class BulkLoadBesideAMoveIntegrationTests
{
    public enum Move { None, Split, Merge, Grow, Shrink, Resize }

    private const int Leaf = 8;

    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder { Options = { InitialSilosCount = 1 } };
        builder.UseSharedInMemoryWal();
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
    public void TearDown() => BeforeBulkCall.Reset();

    private async Task<(string Id, ILattice Tree)> CreateAsync(Move move)
    {
        var id = $"{move}-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(
            id, new TreeRegistryEntry { ShardCount = move is Move.Merge or Move.Shrink ? 3 : move == Move.Split ? 1 : 2, MaxLeafKeys = Leaf });
        return (id, _cluster.Client.GetGrain<ILattice>(id));
    }

    /// <summary>Begins the move and waits for its end.</summary>
    private async Task MoveAsync(Move move, string id, ILattice tree)
    {
        switch (move)
        {
            case Move.Split:
                var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
                await split.SplitAsync(0);
                while (!await split.IsIdleAsync()) await split.RunSplitPassAsync();
                break;
            case Move.Merge:
                var fold = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/0");
                await fold.StartAsync(1);
                while (!await fold.IsIdleAsync()) await fold.RunConsolidationPassAsync();
                break;
            case Move.Grow or Move.Shrink:
                await tree.ReshardAsync(move == Move.Grow ? 4 : 2);
                while (!await tree.IsReshardCompleteAsync()) await Task.Delay(50);
                break;
            case Move.Resize:
                await tree.ResizeAsync(2 * Leaf, 16);
                while (!await tree.IsResizeCompleteAsync()) await Task.Delay(50);
                break;
        }
    }

    private static string Key(int i) => $"k{i:D5}";

    private static List<KeyValuePair<string, byte[]>> Entries(int from, int count, byte value = 1) =>
        [.. Enumerable.Range(from, count).Select(i => KeyValuePair.Create(Key(i), new[] { value }))];

    /// <summary>What the tree holds, now and after all its leaves have opened again, and whether each leaf keeps to its range.</summary>
    private async Task AssertHoldsAsync(ILattice tree, int count, byte value = 1)
    {
        await AssertReadsAsync(tree, count, value);
        await AssertRangesAsync(tree);
        await _cluster.Client.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);
        await AssertReadsAsync(tree, count, value);
    }

    private async Task AssertRangesAsync(ILattice tree)
    {
        var (copy, map) = await tree.GetRoutingAsync(forceRefresh: true);
        foreach (var shard in map.GetPhysicalShardIndices())
        {
            string? begins = null;
            for (var next = await _cluster.Client.GetGrain<IShardRootGrain>($"{copy}/{shard}").GetLeftmostLeafIdAsync(); next is { } id;)
            {
                var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(id);
                var link = await leaf.GetKeyRangeAndNextSiblingAsync();
                var range = link.KeyRange;
                Assert.That(range.LowKeyInclusive, Is.EqualTo(begins), "a leaf begins where the one before it ends");
                Assert.That(
                    await leaf.GetKeysAsync(),
                    Has.All.Matches<string>(key => string.CompareOrdinal(key, range.LowKeyInclusive) >= 0
                        && (range.HighKeyExclusive is null || string.CompareOrdinal(key, range.HighKeyExclusive) < 0)));
                (begins, next) = (range.HighKeyExclusive, link.NextSibling);
            }
        }
    }

    private static async Task AssertReadsAsync(ILattice tree, int count, byte value)
    {
        List<string> expected = [.. Enumerable.Range(0, count).Select(Key)], missing = [], scanned = [];
        foreach (var key in expected)
        {
            if ((await tree.GetAsync(key))?[0] != value)
                missing.Add(key);
        }

        await foreach (var key in tree.ScanKeysAsync())
            scanned.Add(key);
        Assert.Multiple(async () =>
        {
            Assert.That(missing, Is.Empty, "single reads");
            Assert.That(scanned, Is.EqualTo(expected), "the scan");
            Assert.That(await tree.CountAsync(), Is.EqualTo(count), "the count");
        });
    }

    /// <summary>A call that waited until its keys had moved. The shard refuses it, and the keys go to their new shard untouched.</summary>
    [Test]
    public async Task A_shard_refuses_a_bulk_call_for_keys_it_has_given_away(
        [Values(Move.Split, Move.Merge, Move.Grow, Move.Resize)] Move move, [Values("load", "raw load", "append")] string how)
    {
        var (id, tree) = await CreateAsync(move);
        if (how == "append" || move is Move.Split or Move.Merge or Move.Resize)
            await tree.SetAsync(Key(0), [1]);
        await MoveAsync(move, id, tree);
        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0");

        Assert.That(
            () => how switch
            {
                "load" => shard.BulkLoadAsync("late", Entries(1, 40)),
                "raw load" => shard.BulkLoadRawAsync("late", [.. Entries(1, 40).Select(static entry => new LwwEntry(entry.Key, LwwValue<byte[]>.Create(entry.Value, new() { WallClockTicks = 1 })))]),
                _ => shard.BulkAppendAsync("late", Entries(1, 40)),
            },
            Throws.Exception);

        var stored = await tree.CountAsync();
        Assert.That(stored, Is.LessThanOrEqualTo(1), "nothing of the call was stored");
        await tree.BulkAppendChunkAsync("again", Entries(0, 41));
        await AssertHoldsAsync(tree, 41);
    }

    /// <summary>One shard fails, the others are done, and then its keys go to one of those. The repeat has to bring them there.</summary>
    [Test]
    public async Task A_repeated_append_brings_keys_to_a_shard_that_had_done_its_part()
    {
        var (id, tree) = await CreateAsync(Move.Merge);
        BeforeBulkCall.FailOnce($"{id}/0");
        Assert.That(() => tree.BulkAppendChunkAsync("chunk", Entries(0, 100)), Throws.Exception);
        await MoveAsync(Move.Merge, id, tree);

        await tree.BulkAppendChunkAsync("chunk", Entries(0, 100));

        await AssertHoldsAsync(tree, 100);
    }

    /// <summary>All chunks come again under their ids after the keys have moved, as from a user who did not see the answers.</summary>
    [Test]
    public async Task All_appends_again_after_a_move_store_no_key_twice([Values(Move.None, Move.Split, Move.Grow, Move.Resize)] Move move)
    {
        var (id, tree) = await CreateAsync(move);
        for (var chunk = 0; chunk < 6; chunk++)
            await tree.BulkAppendChunkAsync($"chunk-{chunk}", Entries(chunk * 40, 40));
        await MoveAsync(move, id, tree);

        for (var chunk = 0; chunk < 6; chunk++)
            await tree.BulkAppendChunkAsync($"chunk-{chunk}", Entries(chunk * 40, 40));

        await AssertHoldsAsync(tree, 240);
    }

    [Test]
    public async Task An_append_again_with_other_values_is_answered_and_changes_nothing()
    {
        var (_, tree) = await CreateAsync(Move.None);
        await tree.BulkAppendChunkAsync("chunk", Entries(0, 100));

        Assert.That(await tree.BulkAppendChunkAsync("chunk", Entries(0, 100, value: 2)), Is.EqualTo(100));

        await AssertHoldsAsync(tree, 100, value: 1);
    }
    [Test]
    public async Task A_streaming_load_follows_its_keys([Values] Move move, [Values(30, 200)] int movesAt)
    {
        const int count = 400;
        var (id, tree) = await CreateAsync(move);

        await tree.BulkLoadAsync(StreamAsync(), _cluster.Client, chunkSize: 25);

        await AssertHoldsAsync(tree, count);

        async IAsyncEnumerable<KeyValuePair<string, byte[]>> StreamAsync()
        {
            foreach (var entry in Entries(0, count))
            {
                if (entry.Key == Key(movesAt))
                    await MoveAsync(move, id, tree);
                yield return entry;
            }
        }
    }

    /// <summary>The move ends when the call has read the map and none of the shards has got its part.</summary>
    [Test]
    public async Task An_append_follows_its_keys([Values] Move move, [Values] bool intoRows)
    {
        var (id, tree) = await CreateAsync(move);
        if (intoRows)
            await tree.BulkAppendChunkAsync("before", Entries(0, 100));
        BeforeBulkCall.Once(id, () => MoveAsync(move, id, tree));

        await tree.BulkAppendChunkAsync("chunk", Entries(100, 100));
        if (!intoRows)
            await tree.BulkAppendChunkAsync("before", Entries(0, 100));

        await AssertHoldsAsync(tree, 200);
    }

    [Test]
    public async Task A_load_of_a_list_follows_its_keys([Values(Move.None, Move.Grow, Move.Shrink)] Move move)
    {
        var (id, tree) = await CreateAsync(move);
        BeforeBulkCall.Once(id, () => MoveAsync(move, id, tree));

        await tree.BulkLoadAsync(Entries(0, 200));

        await AssertHoldsAsync(tree, 200);
    }

    public enum Swap { UndoneResize, Cutover }

    /// <summary>
    /// The tree goes back to its old copy, or on to a restored one, while the load runs. The copy it leaves is kept, and
    /// refuses only calls that name the tree. What is confirmed after that is in the copy the tree has now.
    /// </summary>
    [Test]
    public async Task What_is_loaded_after_a_swap_of_copies_is_in_the_live_one([Values] Swap swap, [Values] bool streaming)
    {
        const int count = 300, swapsAt = 100;
        var (id, tree) = await CreateAsync(Move.None);
        await tree.BulkAppendChunkAsync("before", Entries(0, swapsAt / 2));
        if (swap == Swap.UndoneResize)
            await MoveAsync(Move.Resize, id, tree);
        if (streaming)
        {
            await tree.BulkLoadAsync(StreamAsync(), _cluster.Client, chunkSize: 25);
        }
        else
        {
            BeforeBulkCall.Once((await tree.GetRoutingAsync(forceRefresh: true)).PhysicalTreeId, () => SwapAsync(swap, id, tree));
            await tree.BulkAppendChunkAsync("chunk", Entries(swapsAt, count - swapsAt));
        }

        List<string> missing = [];
        foreach (var (key, _) in Entries(swapsAt, count - swapsAt))
        {
            if (await tree.GetAsync(key) is null)
                missing.Add(key);
        }

        Assert.That(missing, Is.Empty);
        await AssertRangesAsync(tree);

        async IAsyncEnumerable<KeyValuePair<string, byte[]>> StreamAsync()
        {
            foreach (var entry in Entries(swapsAt / 2, count - swapsAt / 2))
            {
                if (entry.Key == Key(swapsAt))
                    await SwapAsync(swap, id, tree);
                yield return entry;
            }
        }
    }

    private async Task SwapAsync(Swap swap, string id, ILattice tree)
    {
        if (swap == Swap.UndoneResize)
        {
            await tree.UndoResizeAsync();
            return;
        }

        // As a restore does it: the copy that is replaced redirects the tree's calls, then the name moves.
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        var (copy, map) = await tree.GetRoutingAsync(forceRefresh: true);
        var restored = $"{id}-restored";
        await registry.RegisterAsync(restored, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = Leaf, DerivedFrom = id });
        await AliasCutoverShardMaps.ArmRedirectsAsync(_cluster.Client, copy, map, restored, id, "restore", CancellationToken.None);
        await registry.SetAliasAsync(id, restored);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, BeforeBulkCall>();
        }
    }

    /// <summary>Holds the bulk calls to the shards of one tree, before they are sent, until what was asked for has run, once.</summary>
    private sealed class BeforeBulkCall : IOutgoingGrainCallFilter
    {
        private static string? _tree;
        private static Lazy<Task>? _run;

        internal static void Once(string tree, Func<Task> run) => (_run, _tree) = (new(() => Task.Run(run)), tree);

        internal static void Reset() => (_tree, _run, _failing) = (null, null, null);

        private static string? _failing;

        /// <summary>The next bulk call to this shard fails before it is sent.</summary>
        internal static void FailOnce(string shard) => _failing = shard;

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (context.InterfaceMethod?.Name is nameof(IShardRootGrain.BulkAppendAsync) && _failing is { } failing && context.TargetId.Key.ToString() == failing)
            {
                _failing = null;
                throw new IOException("the call was lost");
            }

            if (_tree is { } tree && _run is { } run
                && context.InterfaceMethod?.Name is nameof(IShardRootGrain.BulkLoadAsync) or nameof(IShardRootGrain.BulkAppendAsync)
                && context.TargetId.Key.ToString()!.StartsWith(tree + "/", StringComparison.Ordinal))
            {
                await run.Value;
            }

            await context.Invoke();
        }
    }
}
