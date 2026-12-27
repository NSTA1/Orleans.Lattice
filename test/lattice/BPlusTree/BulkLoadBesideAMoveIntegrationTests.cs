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

    private static async Task AssertHoldsAsync(ILattice tree, int count, byte value = 1)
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
    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, BeforeBulkCall>();
        }
    }

    /// <summary>Stands before the bulk calls to the shards.</summary>
    private sealed class BeforeBulkCall : IOutgoingGrainCallFilter
    {
        internal static void Reset() => _failing = null;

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

            await context.Invoke();
        }
    }
}
