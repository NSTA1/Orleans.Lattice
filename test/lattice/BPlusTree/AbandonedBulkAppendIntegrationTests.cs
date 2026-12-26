using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The new leaves of a bulk append that breaks off: nothing names them if it is never made again (issue #7121), and every
/// call to the shard needs them once it is stored (issue #7122).
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class AbandonedBulkAppendIntegrationTests
{
    private const string TreeId = "t";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private static Storage s_storage = new();
    private static string? s_failsAt;
    private static int s_callsBefore;

    [SetUp]
    public void SetUp() => (s_storage, s_failsAt, ShardRootGrain.AbandonedAppendAgeForTest) = (new(), null, TimeSpan.FromSeconds(1));

    [TearDown]
    public void TearDown() => ShardRootGrain.AbandonedAppendAgeForTest = null;

    [Test]
    public async Task Leaves_of_an_append_that_is_never_repeated_are_cleared([Values] bool rootIsReplaced)
    {
        await using var cluster = await DeployAsync();
        var (tree, shard) = await StartAsync(cluster);
        var before = LeafRows();
        await BreakOffAsync(shard, nameof(IBPlusLeafGrain.InitializeSiblingAsync), callsBefore: 2);
        var left = LeafRows().Except(before).ToList();
        Assert.That(left, Has.Count.EqualTo(2), "precondition: two new leaves are left");
        await UntilAsync(async () => (await PinnedAsync(cluster, left)).Count > 0, "precondition: they hold the log");
        if (rootIsReplaced)
        {
            await CollectAsync(cluster);
            await tree.SetAsync("a00", [1]);
        }

        await UntilAsync(async () => !LeafRows().Intersect(left).Any() && (await PinnedAsync(cluster, left)).Count == 0, "they are cleared");
        Assert.That(await tree.CountAsync(), Is.GreaterThanOrEqualTo(10));

        // A caller that comes back after all makes them anew.
        await shard.BulkAppendAsync("op", Entries);
        await ExpectAllAsync(tree);
        await cluster.StopAllSilosAsync();
    }

    /// <summary>A new activation of the shard root does not know which appends were attached, and looks.</summary>
    [Test]
    public async Task Leaves_of_an_attached_append_stay_when_the_shard_root_has_forgotten_it()
    {
        await using var cluster = await DeployAsync();
        var (tree, shard) = await StartAsync(cluster);
        await shard.BulkAppendAsync("op", Entries);
        Assert.That((await MarkerAsync()).BulkLeafCounts, Contains.Key("op"), "precondition: its switch is still open");
        var leaves = LeafRows();
        await CollectAsync(cluster);
        await tree.SetAsync("a00", [1]);

        await UntilAsync(async () => (await MarkerAsync()).BulkLeafCounts.Count == 0, "the shard root has looked at the leaves");
        Assert.That(LeafRows(), Is.SupersetOf(leaves));
        await ExpectAllAsync(tree);
        await cluster.StopAllSilosAsync();
    }

    [Test]
    public async Task A_purge_clears_the_leaves_of_an_append_that_broke_off([Values] bool stored)
    {
        await using var cluster = await DeployAsync();
        var (_, shard) = await StartAsync(cluster);
        var first = (await shard.GetLeftmostLeafIdAsync())!.Value;
        var others = LeafRows().Where(leaf => leaf != first).ToList();
        ShardRootGrain.AbandonedAppendAgeForTest = TimeSpan.FromHours(1);
        await BreakOffAsync(shard, stored ? nameof(IBPlusLeafGrain.SetPrevSiblingAsync) : nameof(IBPlusLeafGrain.InitializeSiblingAsync), callsBefore: stored ? 0 : 2);
        Assert.That(LeafRows().Except(others).ToList(), Has.Count.GreaterThan(1), "precondition: new leaves are left");

        await shard.PurgeAsync();

        Assert.That(LeafRows().Except(others), Is.Empty);
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// The snapshot of a new leaf is damaged when the append is stored and not attached yet. The old last leaf holds a row
    /// that has to go into that leaf.
    /// </summary>
    [Test]
    public async Task A_rebuild_opens_a_new_leaf_that_a_stored_append_waits_for()
    {
        await using var cluster = await DeployAsync();
        var (tree, shard) = await StartAsync(cluster);
        var before = LeafRows();
        await BreakOffAsync(shard, nameof(IBPlusLeafGrain.SetPrevSiblingAsync), callsBefore: 0);
        await cluster.Client.GetGrain<IBPlusLeafGrain>((await shard.GetLeftmostLeafIdAsync())!.Value).SetAsync("m0099-late", [2]);

        // That row can divide the old last leaf, so the new leaf is the one that begins last.
        var (broken, from) = (cluster.Client.GetGrain<IBPlusLeafGrain>(before[0]), "");
        foreach (var id in LeafRows().Except(before))
        {
            var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>(id);
            if ((await leaf.GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive is { } low && string.CompareOrdinal(low, from) > 0)
                (broken, from) = (leaf, low);
        }

        await broken.DriveStarvedCheckpointAsync();
        await broken.CaptureSnapshotAsync();
        s_storage.Damaged = broken.GetGrainId();
        await CollectAsync(cluster);
        Assert.That(async () => await tree.GetAsync("a00"), Throws.Exception, "precondition: no call to the shard succeeds");
        Assert.That(async () => await tree.GetAsync("a00"), Throws.Exception);

        await tree.RebuildLeafProjectionAsync(0);

        Assert.That(await tree.GetAsync("a00"), Is.EqualTo(new byte[] { 1 }));
        await shard.BulkAppendAsync("op", Entries);
        Assert.That(await tree.GetAsync("m0099-late"), Is.EqualTo(new byte[] { 2 }));
        await ExpectAllAsync(tree, others: 1);
        await cluster.StopAllSilosAsync();
    }

    private static List<KeyValuePair<string, byte[]>> Entries { get; } =
        [.. Enumerable.Range(0, 100).Select(static i => new KeyValuePair<string, byte[]>($"m{i:D4}", [1]))];

    private static async Task ExpectAllAsync(ILattice tree, int others = 0)
    {
        Assert.That(await tree.CountAsync(), Is.EqualTo(110 + others));
        foreach (var (key, value) in Entries)
            Assert.That(await tree.GetAsync(key), Is.EqualTo(value), key);
    }

    private static IReadOnlyList<GrainId> LeafRows() => s_storage.Inner.GrainIds(TopologySeedPersist.LeafStateName);

    private static async Task<ShardHandOffState> MarkerAsync() => (await HandOffMarkerRows.ReadShardAsync(s_storage, TreeId, 0)).State ?? new();

    private static async Task<List<string>> PinnedAsync(TestCluster cluster, List<GrainId> leaves)
    {
        var pinned = new List<string>();
        foreach (var key in WalMaterialiserPinRouting.EnumerateReadKeys(TreeId, LatticeOptions.DefaultWalMaterialiserPinShards))
            pinned.AddRange((await cluster.Client.GetGrain<IWalMaterialiserPinGrain>(key).GetPinOffsetsAsync()).Keys
                .Where(consumer => leaves.Exists(leaf => consumer.Contains(leaf.Key.ToString()!, StringComparison.Ordinal))));
        return pinned;
    }

    private static async Task BreakOffAsync(IShardRootGrain shard, string call, int callsBefore)
    {
        (s_callsBefore, s_failsAt) = (callsBefore, call);
        Assert.That(async () => await shard.BulkAppendAsync("op", Entries), Throws.InstanceOf<IOException>(), "precondition: the append breaks off");
        s_failsAt = null;
    }

    private static async Task<(ILattice Tree, IShardRootGrain Shard)> StartAsync(TestCluster cluster)
    {
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(TreeId, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = 24 });
        var tree = cluster.Client.GetGrain<ILattice>(TreeId);
        for (var i = 0; i < 10; i++)
            await tree.SetAsync($"a{i:D2}", [1]);
        return (tree, cluster.Client.GetGrain<IShardRootGrain>($"{TreeId}/0"));
    }

    private static Task CollectAsync(TestCluster cluster) => cluster.Client.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);

    private static async Task UntilAsync(Func<Task<bool>> met, string expected)
    {
        for (var deadline = Environment.TickCount64 + (long)Limit.TotalMilliseconds; !await met(); await Task.Delay(200))
            Assert.That(Environment.TickCount64, Is.LessThan(deadline), $"not within {Limit}: {expected}");
    }

    private static async Task<TestCluster> DeployAsync()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    private sealed class FailingCall : IOutgoingGrainCallFilter
    {
        public Task Invoke(IOutgoingGrainCallContext context) =>
            context.MethodName == s_failsAt && Interlocked.Decrement(ref s_callsBefore) < 0
                ? throw new IOException("the call failed")
                : context.Invoke();
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => s_storage));
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddOutgoingGrainCallFilter<FailingCall>();
            siloBuilder.UseInMemoryReminderService();
        }
    }

    /// <summary>Storage that hands out one leaf's snapshot with damaged rows.</summary>
    private sealed class Storage : IGrainStorage
    {
        public EnumerableMemoryGrainStorage Inner { get; } = new();

        public GrainId? Damaged { get; set; }

        public async Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            await Inner.ReadStateAsync(stateName, grainId, grainState);
            if (grainState.State is LeafSnapshotBlob { EncodedRows: not null } blob && Damaged?.Key == grainId.Key)
                blob.EncodedRows = [1, 2, 3];
        }

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => Inner.WriteStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => Inner.ClearStateAsync(stateName, grainId, grainState);
    }
}
