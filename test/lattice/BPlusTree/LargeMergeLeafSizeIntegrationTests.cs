using Orleans.Core.Internal;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6997: rows that arrive in one large merge are spread over leaves of the configured size.
/// A merge divides its leaf once, so an online copy or the drain of a dividing shard used to leave
/// leaves of several times the limit until somebody wrote to them. Nothing here writes afterwards:
/// the leaves divide on by themselves, a little later.
/// </summary>
[TestFixture]
[Category("Integration")]
public class LargeMergeLeafSizeIntegrationTests
{
    private const int Keys = 1_600;
    private const int LeafKeys = 32;

    private FourShardClusterFixture _fixture = null!;
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _fixture = new FourShardClusterFixture();
        await _fixture.InitializeAsync();
        _cluster = _fixture.Cluster;
    }

    [OneTimeTearDown]
    public Task OneTimeTearDown() => _fixture.DisposeAsync();

    private ILatticeRegistry Registry => _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);

    private static string Key(int i) => $"key-{i:D5}";

    private async Task<ILattice> CreateTreeAsync(string treeId)
    {
        var tree = await _fixture.CreateTreeAsync(treeId);
        foreach (var part in Enumerable.Range(0, Keys).Chunk(400))
            await tree.SetManyAsync([.. part.Select(i => new KeyValuePair<string, byte[]>(Key(i), BitConverter.GetBytes(i)))]);
        return tree;
    }

    private async Task<List<int>> LeafSizesAsync(string physicalTreeId, int firstShard = 0)
    {
        var sizes = new List<int>();
        foreach (var index in await TopologyDrivers.PhysicalShardsAsync(_cluster.GrainFactory, physicalTreeId))
        {
            if (index < firstShard) continue;
            var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{index}");
            for (var leaf = await shard.GetLeftmostLeafIdAsync(); leaf is { } id;)
            {
                var grain = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id);
                sizes.Add(await grain.CountAsync());
                leaf = await grain.GetNextSiblingAsync();
            }
        }

        TestContext.Out.WriteLine($"{physicalTreeId}: {sizes.Count} leaves, largest {sizes.Max()}, {string.Join(' ', sizes)}");
        return sizes;
    }

    private async Task AssertLeavesReachAsync(int limit, string physicalTreeId, int firstShard = 0)
    {
        await TestPoll.UntilAsync(
            async () => (await LeafSizesAsync(physicalTreeId, firstShard)).Max() <= limit,
            $"every leaf of {physicalTreeId} to hold at most {limit} keys",
            timeout: TimeSpan.FromMinutes(2),
            cadence: TimeSpan.FromMilliseconds(500));
    }

    /// <summary>Ends the activation of a shard root, and only that: its leaves stay open.</summary>
    private Task StopShardRootAsync(string treeId, int shardIndex) =>
        _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shardIndex}").AsReference<IGrainManagementExtension>().DeactivateOnIdle().AsTask();

    private static async Task AssertHoldsEveryKeyAsync(ILattice tree)
    {
        Assert.That(await tree.CountAsync(), Is.EqualTo(Keys));
        var read = await tree.GetManyAsync([.. Enumerable.Range(0, Keys).Select(Key)]);
        Assert.That(Enumerable.Range(0, Keys).Where(i => read.GetValueOrDefault(Key(i)) is not { } v || BitConverter.ToInt32(v) != i), Is.Empty);
    }

    [Test]
    public async Task An_online_resize_leaves_no_leaf_above_the_new_size()
    {
        var treeId = $"leaf-size-resize-{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);

        var resize = _cluster.GrainFactory.GetGrain<ITreeResizeGrain>(treeId);
        await resize.ResizeAsync(LeafKeys, 16);
        await resize.RunResizePassAsync();
        Assert.That(await resize.IsIdleAsync(), Is.True, "precondition: the resize completed");

        var copy = await Registry.ResolveAsync(treeId);
        Assert.That(copy, Is.Not.EqualTo(treeId), "precondition");
        await AssertLeavesReachAsync(LeafKeys, copy);
        await AssertHoldsEveryKeyAsync(tree);
    }

    [Test]
    public async Task An_online_snapshot_leaves_no_leaf_above_the_size_of_its_tree()
    {
        var treeId = $"leaf-size-snapshot-{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);
        var copy = $"{treeId}-copy";

        var snapshot = _cluster.GrainFactory.GetGrain<ITreeSnapshotGrain>(treeId);
        await snapshot.SnapshotAsync(copy, SnapshotMode.Online, maxLeafKeys: LeafKeys, maxInternalChildren: 16);
        await snapshot.RunSnapshotPassAsync();

        await AssertLeavesReachAsync(LeafKeys, copy);
        await AssertHoldsEveryKeyAsync(_cluster.GrainFactory.GetGrain<ILattice>(copy));
    }

    [Test]
    public async Task A_dividing_shard_leaves_no_leaf_above_the_size_on_the_new_shard()
    {
        // The drain sends up to 1,024 rows at once, however small the leaves are.
        var treeId = $"leaf-size-split-{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);

        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/0");
        await split.SplitAsync(sourceShardIndex: 0);
        await split.RunSplitPassAsync();
        Assert.That(await split.IsIdleAsync(), Is.True, "precondition: the shard has divided");

        await AssertLeavesReachAsync(FourShardClusterFixture.SmallMaxLeafKeys, treeId, firstShard: FourShardClusterFixture.TestShardCount);
        await AssertHoldsEveryKeyAsync(tree);
    }

    [Test]
    public async Task The_leaves_of_a_new_shard_divide_on_after_its_root_has_stopped()
    {
        // Only the root knows after a merge which leaves have to divide, and it forgets them when it ends.
        var treeId = $"leaf-size-root-stops-{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);

        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/0");
        await split.SplitAsync(sourceShardIndex: 0);
        await split.RunSplitPassAsync();
        await TestPoll.UntilAsync(
            async () => (await LeafSizesAsync(treeId, firstShard: FourShardClusterFixture.TestShardCount)).Count >= 6,
            "several leaves to wait for their next division",
            cadence: TimeSpan.FromMilliseconds(5));
        await StopShardRootAsync(treeId, FourShardClusterFixture.TestShardCount);
        Assert.That(
            (await LeafSizesAsync(treeId, firstShard: FourShardClusterFixture.TestShardCount)).Max(), Is.GreaterThan(FourShardClusterFixture.SmallMaxLeafKeys),
            "precondition: the root ended before its leaves were done");

        await AssertLeavesReachAsync(FourShardClusterFixture.SmallMaxLeafKeys, treeId, firstShard: FourShardClusterFixture.TestShardCount);
        await AssertHoldsEveryKeyAsync(tree);
    }

    [Test]
    public async Task The_leaves_of_a_new_shard_divide_on_after_its_root_and_all_of_them_have_stopped()
    {
        var treeId = $"leaf-size-all-stop-{Guid.NewGuid():N}";
        var tree = await CreateTreeAsync(treeId);
        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/0");
        await split.SplitAsync(sourceShardIndex: 0);
        await split.RunSplitPassAsync();
        await TestPoll.UntilAsync(
            async () => (await LeafSizesAsync(treeId, firstShard: FourShardClusterFixture.TestShardCount)).Count >= 6,
            "several leaves to wait for their next division",
            cadence: TimeSpan.FromMilliseconds(5));
        await StopShardRootAsync(treeId, FourShardClusterFixture.TestShardCount);
        var large = await StopLeavesAsync(treeId, firstShard: FourShardClusterFixture.TestShardCount);
        Assert.That(large, Is.Positive, "precondition: they ended before they were done");

        await AssertLeavesReachAsync(FourShardClusterFixture.SmallMaxLeafKeys, treeId, firstShard: FourShardClusterFixture.TestShardCount);
        await AssertHoldsEveryKeyAsync(tree);
    }

    /// <summary>Ends the activation of every leaf, and returns how many were over their limit.</summary>
    private async Task<int> StopLeavesAsync(string treeId, int firstShard)
    {
        var large = 0;
        foreach (var index in await TopologyDrivers.PhysicalShardsAsync(_cluster.GrainFactory, treeId))
        {
            if (index < firstShard) continue;
            for (var leaf = await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{index}").GetLeftmostLeafIdAsync(); leaf is { } id;)
            {
                var grain = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id);
                if (await grain.CountAsync() > FourShardClusterFixture.SmallMaxLeafKeys)
                    large++;
                leaf = await grain.GetNextSiblingAsync();
                await grain.AsReference<IGrainManagementExtension>().DeactivateOnIdle();
            }
        }

        return large;
    }
}
