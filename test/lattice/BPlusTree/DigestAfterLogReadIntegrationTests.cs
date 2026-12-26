using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A leaf that has read its log tells its parent what it holds then (issues #7039 and #7063). Before,
/// it did so only with a stored position or its next write, so the digest of a quiet shard stayed at
/// what the leaf had held part-way.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class DigestAfterLogReadIntegrationTests
{
    private const string AfterEveryEntry = "digest-after-second-read";
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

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

    /// <summary>
    /// The range delete is applied last, after the positions are stored, so it is what a leaf is
    /// most likely not to have reported.
    /// </summary>
    [Test]
    public async Task A_rebuilt_shard_serves_the_digest_of_the_rows_its_leaves_hold([Values] bool withRangeDelete)
    {
        var tree = await CreateAsync($"digest-after-rebuild-{withRangeDelete}");
        var keys = Enumerable.Range(0, 84).Select(i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(key));
        if (withRangeDelete)
            await tree.DeleteRangeAsync("k-020", "k-060");
        await AssertRootKnowsItsLeavesAsync(tree, "precondition: before the rebuild");

        await tree.RebuildLeafProjectionAsync(0).WaitAsync(Patience);
        foreach (var key in keys)
            await tree.GetAsync(key).WaitAsync(Patience);

        await AssertRootKnowsItsLeavesAsync(tree, "after the rebuild");

        // Once more with a snapshot of every row, so that the leaves find nothing in the log to report.
        foreach (var leaf in await LeavesAsync(tree))
            await leaf.DriveStarvedCheckpointAsync().WaitAsync(Patience);
        await tree.RebuildLeafProjectionAsync(0).WaitAsync(Patience);
        foreach (var key in keys)
            await tree.GetAsync(key).WaitAsync(Patience);

        await AssertRootKnowsItsLeavesAsync(tree, "after the second rebuild");
    }

    /// <summary>
    /// The start of the range decides which part of the log the delete is in, and with it whether the
    /// read holds the delete back until the positions are stored. So every round takes another start.
    /// </summary>
    [Test]
    public async Task A_leaf_that_read_its_log_again_has_told_its_parent()
    {
        var tree = await CreateAsync(AfterEveryEntry);
        for (var i = 0; i < 12; i++)
            await tree.SetAsync($"k-{i:D3}", [1]);
        await tree.DeleteAsync("k-001");

        for (var round = 0; round < 8; round++)
        {
            await tree.SetAsync("k-002", [2]);
            await tree.DeleteRangeAsync($"k-000-{round}", "k-003");
            foreach (var leaf in await LeavesAsync(tree))
                await leaf.DriveStarvedCheckpointAsync().WaitAsync(Patience);

            await AssertRootKnowsItsLeavesAsync(tree, $"round {round}");
        }
    }

    private async Task<ILattice> CreateAsync(string treeId)
    {
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 8 });
        return _cluster.Client.GetGrain<ILattice>(treeId);
    }

    private async Task<List<IBPlusLeafGrain>> LeavesAsync(ILattice tree)
    {
        var leaves = new List<IBPlusLeafGrain>();
        var next = await _cluster.Client.GetGrain<IShardRootGrain>($"{tree.GetPrimaryKeyString()}/0").GetLeftmostLeafIdAsync();
        while (next is { } id)
        {
            leaves.Add(_cluster.Client.GetGrain<IBPlusLeafGrain>(id));
            next = await leaves[^1].GetNextSiblingAsync();
        }

        return leaves;
    }

    /// <summary>
    /// Compares the rows' hash and number, not the served digest, which also covers log positions.
    /// </summary>
    private async Task AssertRootKnowsItsLeavesAsync(ILattice tree, string when)
    {
        var root = await _cluster.Client.GetGrain<IShardRootGrain>($"{tree.GetPrimaryKeyString()}/0").GetRootNodeRefAsync();
        Assert.That(root!.Value.IsLeaf, Is.False, "precondition: the leaves have a parent");
        var parent = _cluster.Client.GetGrain<IBPlusInternalGrain>(root.Value.NodeId);

        var seen = "";
        await TestPoll.UntilAsync(async () =>
        {
            var hash = new byte[16];
            var rows = 0L;
            foreach (var leaf in await LeavesAsync(tree))
            {
                var own = await leaf.GetChildDigestSnapshotAsync();
                rows += own.EntryCount;
                for (var i = 0; i < hash.Length; i++)
                    hash[i] ^= own.Hash![i];
            }

            var known = await parent.GetChildDigestSnapshotAsync();
            var held = $"{rows} rows, {Convert.ToHexString(hash)}";
            var told = $"{known.EntryCount} rows, {Convert.ToHexString(known.Hash!)}";
            var now = $"{when}: the leaves hold {held}; the root knows {told}";
            if (now != seen)
                TestContext.Out.WriteLine(seen = now);
            return held == told;
        }, $"the root to know what its leaves hold, {when} (the test's output says what each had)", timeout: Patience);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options => options.WalGcInterval = TimeSpan.Zero);
            siloBuilder.ConfigureLattice(AfterEveryEntry, options => options.MaterialiserCheckpointInterval = TimeSpan.Zero);
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
