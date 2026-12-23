using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The new tree of an online resize gets its last write while an atomic batch is undecided, and
/// that batch holds more than a dividing leaf may put in its row (issue #6972). The leaf then
/// declines to divide. Once the batch is decided it must divide without another write.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class UndecidedBatchDivisionIntegrationTests
{
    private const int Keys = 800;
    private const int LeafKeys = 64;
    private const int BatchKeys = 8;
    private static readonly byte[] BatchValue = new byte[40 * 1024];
    private readonly FourShardClusterFixture _fixture = new();

    [OneTimeSetUp]
    public Task OneTimeSetUp() => _fixture.InitializeAsync();

    [OneTimeTearDown]
    public Task OneTimeTearDown() => _fixture.DisposeAsync();

    private IGrainFactory Grains => _fixture.Cluster.GrainFactory;

    [TestCase(true)]
    [TestCase(false)]
    public async Task Leaf_of_a_resized_tree_divides_once_the_batch_is_decided(bool committed)
    {
        Assert.That(BatchKeys * BatchValue.Length, Is.GreaterThan(BPlusLeafGrain.MaxRecordedPrepareBytesToDivide), "precondition");
        var id = $"undecided-batch-{Guid.NewGuid():N}";
        var registry = Grains.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(id, new TreeRegistryEntry { MaxLeafKeys = 128, ShardCount = 1 });
        var tree = Grains.GetGrain<ILattice>(id);
        for (var i = 0; i < Keys; i++) await tree.SetAsync(Key(i), [1]);
        var saga = Guid.NewGuid();
        await PrepareAsync(id, saga);
        var resize = Grains.GetGrain<ITreeResizeGrain>(id);
        await resize.ResizeAsync(LeafKeys, LeafKeys);
        await resize.RunResizePassAsync();
        var copy = await registry.ResolveAsync(id);
        Assert.That(await LeavesAsync(copy), Is.EqualTo(new[] { Keys }), "precondition: the one leaf of the copy declined to divide");

        await DecideAsync(id, saga, committed);

        // The copy is one merge, and a merge divides its leaf once, so half the keys is what a
        // leaf that did not have to wait would hold.
        var leaves = await LeavesAsync(copy);
        for (var i = 0; i < 100 && leaves.Max() > Keys / 2; i++)
        {
            await Task.Delay(200);
            leaves = await LeavesAsync(copy);
        }

        Assert.That(leaves.Max(), Is.LessThanOrEqualTo(Keys / 2), $"leaves: {string.Join(' ', leaves)}");
        Assert.That(await tree.CountAsync(), Is.EqualTo(Keys));
        for (var i = Keys - BatchKeys - 1; i < Keys; i++)
        {
            var expected = committed && i >= Keys - BatchKeys ? BatchValue.Length : 1;
            Assert.That(await tree.GetAsync(Key(i)), Has.Length.EqualTo(expected), Key(i));
        }
    }

    private static string Key(int i) => $"key-{i:D4}";

    private async Task<List<int>> LeavesAsync(string physicalTreeId)
    {
        var sizes = new List<int>();
        var leaf = await Grains.GetGrain<IShardRootGrain>($"{physicalTreeId}/0").GetLeftmostLeafIdAsync();
        while (leaf is { } leafId)
        {
            var grain = Grains.GetGrain<IBPlusLeafGrain>(leafId);
            sizes.Add(await grain.CountAsync());
            leaf = await grain.GetNextSiblingAsync();
        }

        return sizes;
    }

    /// <summary>Prepares the batch on the highest keys, which the leaf's division would move.</summary>
    private async Task PrepareAsync(string treeId, Guid saga)
    {
        var entries = Enumerable.Range(Keys - BatchKeys, BatchKeys)
            .Select(i => new KeyValuePair<string, byte[]>(Key(i), BatchValue)).ToList();
        using var prepared = LatticePreparedContext.BeginScope();
        LatticeTransactionContext.Set(saga);
        try
        {
            await Grains.GetGrain<IShardRootGrain>($"{treeId}/0").SetManyAsync(entries);
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    /// <summary>Decides the batch as its saga does: on the tree it is bound to, which mirrors it to the copy.</summary>
    private async Task DecideAsync(string treeId, Guid saga, bool committed)
    {
        var decisions = Grains.GetGrain<ITxRegistryGrain>(TxRegistryRouting.ShardKey(treeId, saga));
        await (committed ? decisions.MarkCommittedAsync(saga) : decisions.MarkAbortedAsync(saga));
        using (LatticeAtomicBindingContext.With(treeId))
        {
            await Grains.GetGrain<IShardRootGrain>($"{treeId}/0").AppendTxTerminalAsync(saga, committed);
        }
    }
}