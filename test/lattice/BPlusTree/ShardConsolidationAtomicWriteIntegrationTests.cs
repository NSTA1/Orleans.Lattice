using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6987: an atomic batch works on a folding key while the fold runs, although the survivor
/// has the key's slot sealed. It has when an earlier split took the slot from it, and when an
/// earlier fold of the same two shards was given up.
/// <para>
/// The fixture copies one donor leaf per pass, so that a started fold stays in its copy phase
/// for the seconds a test needs; each test asserts that it did.
/// </para>
/// </summary>
[TestFixture]
[Category("Integration")]
public class ShardConsolidationAtomicWriteIntegrationTests
{
    private const int FoldDonor = 3;
    private const int FoldSurvivor = 2;
    private const int FillerKeys = 400;

    private static readonly byte[] OldValue = Encoding.UTF8.GetBytes("old");
    private static readonly byte[] NewValue = Encoding.UTF8.GetBytes("new");

    private ConsolidationSlowPumpClusterFixture _fixture = null!;
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _fixture = new ConsolidationSlowPumpClusterFixture();
        await _fixture.InitializeAsync();
        _cluster = _fixture.Cluster;
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _fixture.DisposeAsync();

    [Test]
    public async Task An_atomic_batch_commits_during_a_fold_onto_a_shard_that_has_the_slot_sealed([Values] bool sealedByGiveUp)
    {
        var f = await CreateSealedFoldAsync("cons-atomic", sealedByGiveUp);
        var expected = await CountedAsync(f.Tree, f.FoldingKeys[0], f.FoldingKeys[1], f.SurvivorKey);
        await Consolidator(f.TreeId, f.Donor).StartAsync(f.Survivor);

        await f.Tree.SetManyAtomicAsync(
            [new(f.FoldingKeys[0], NewValue), new(f.SurvivorKey, NewValue)],
            deletes: [f.FoldingKeys[1]],
            operationId: Guid.NewGuid().ToString("N"));

        await AssertBatchAsync("during the fold");
        var progress = await Consolidator(f.TreeId, f.Donor).GetProgressAsync();
        Assert.That(progress.InProgress && progress.Phase < ShardConsolidationPhase.Swap, Is.True,
            "the batch did not have to wait for the fold to end");
        await RunFoldAsync(f.TreeId, f.Donor, f.Survivor);
        Assert.That((await GetMapAsync(f.TreeId)).Resolve(f.FoldingKeys[0]), Is.EqualTo(f.Survivor), "precondition: the fold committed");
        await AssertBatchAsync("after the fold");

        async Task AssertBatchAsync(string when)
        {
            await AssertBatchReadsAsync(f.Tree, f.FoldingKeys[0], f.SurvivorKey, NewValue, when);
            Assert.That(await f.Tree.GetAsync(f.FoldingKeys[1]), Is.Null, when);
            Assert.That(await f.Tree.CountAsync(), Is.EqualTo(expected - 1), when);
        }
    }

    [Test]
    public async Task A_prepare_older_than_the_fold_does_not_hold_up_a_fold_onto_a_shard_that_has_the_slot_sealed([Values] bool sealedByGiveUp)
    {
        var f = await CreateSealedFoldAsync("cons-pending", sealedByGiveUp);
        var txid = Guid.NewGuid();
        await PrepareAsync(f.TreeId, txid, f.FoldingKeys[0], f.SurvivorKey, f.Donor, f.Survivor);

        HasWaitedForBatches.In(f.TreeId);
        await RunFoldAsync(f.TreeId, f.Donor, f.Survivor);

        Assert.That((await GetMapAsync(f.TreeId)).Resolve(f.FoldingKeys[0]), Is.EqualTo(f.Survivor),
            "the fold ended although the batch is not decided");
        await AssertBatchReadsAsync(f.Tree, f.FoldingKeys[0], f.SurvivorKey, OldValue, "before the decision");
        await EndBatchAsync(f.TreeId, txid, committed: true);
        await AssertBatchReadsAsync(f.Tree, f.FoldingKeys[0], f.SurvivorKey, NewValue, "after the outcome");
    }

    [Test]
    public async Task A_batch_prepared_during_a_fold_that_is_given_up_stays_whole_and_lands_with_the_next_fold([Values] bool committed)
    {
        var f = await CreateSealedFoldAsync("cons-giveup", sealedByGiveUp: false);
        var expected = await f.Tree.CountAsync();
        var txid = Guid.NewGuid();
        await Consolidator(f.TreeId, f.Donor).StartAsync(f.Survivor);
        await PrepareAsync(f.TreeId, txid, f.FoldingKeys[0], f.SurvivorKey, f.Donor, f.Survivor);

        await GiveUpFoldAsync(f.TreeId, f.Donor);

        await AssertBatchReadsAsync(f.Tree, f.FoldingKeys[0], f.SurvivorKey, OldValue, "before the decision");
        var registry = TxRegistryRouting.GetRegistry(_cluster.GrainFactory, f.TreeId, txid);
        await (committed ? registry.MarkCommittedAsync(txid) : registry.MarkAbortedAsync(txid));
        var value = committed ? NewValue : OldValue;
        await AssertBatchReadsAsync(f.Tree, f.FoldingKeys[0], f.SurvivorKey, value, "after the decision");
        Assert.That(await f.Tree.CountAsync(), Is.EqualTo(expected), "a scan does not show what the survivor kept");

        // The batch is decided, and no shard has its end yet.
        HasWaitedForBatches.In(f.TreeId);
        await RunFoldAsync(f.TreeId, f.Donor, f.Survivor);
        await AssertBatchReadsAsync(f.Tree, f.FoldingKeys[0], f.SurvivorKey, value, "after the next fold");
        Assert.That(await f.Tree.CountAsync(), Is.EqualTo(expected));
    }

    /// <summary>
    /// The batch writes no key the survivor owns, so only the prepare it was given makes the
    /// survivor one of the shards the batch's outcome goes to.
    /// </summary>
    [Test]
    public async Task The_outcome_of_a_batch_reaches_the_prepare_a_given_up_fold_left_on_the_survivor([Values] bool committed)
    {
        var f = await CreateSealedFoldAsync("cons-outcome", sealedByGiveUp: false);
        var expected = await f.Tree.CountAsync();
        var (deleted, kept) = (f.FoldingKeys[0], f.FoldingKeys[1]);
        var txid = Guid.NewGuid();
        await Consolidator(f.TreeId, f.Donor).StartAsync(f.Survivor);
        await PrepareAsync(f.TreeId, txid, deleted, kept, f.Donor, f.Donor);
        await GiveUpFoldAsync(f.TreeId, f.Donor);
        Assert.That(await PendingOnSurvivorAsync(), Is.EquivalentTo(new[] { deleted, kept }), "precondition: the survivor took both prepares");
        Assert.That(await f.Tree.CountAsync(), Is.EqualTo(expected), "a scan shows no prepare");

        Assert.That(await EndBatchAsync(f.TreeId, txid, committed), Does.Contain(f.Survivor));

        Assert.That(await PendingOnSurvivorAsync(), Is.Empty, "the outcome ended the survivor's prepares");
        if (committed)
        {
            foreach (var (key, row) in await SurvivorRowsAsync())
                Assert.That(row.IsMigrated, Is.True, $"the fold's clean-up takes an unmarked row for the survivor's own: {key}");
        }

        await AssertBatchReadsAsync(f.Tree, deleted, kept, committed ? NewValue : OldValue, "after the outcome");
        Assert.That(await f.Tree.CountAsync(), Is.EqualTo(expected), "a scan shows no row the survivor does not own");

        await f.Tree.DeleteAsync(deleted);
        await RunFoldAsync(f.TreeId, f.Donor, f.Survivor);
        Assert.That(await f.Tree.GetAsync(deleted), Is.Null, "the next fold does not bring the survivor's copy back");
        Assert.That(await f.Tree.GetAsync(kept), Is.EqualTo(committed ? NewValue : OldValue));
        Assert.That(await f.Tree.CountAsync(), Is.EqualTo(expected - 1));

        async Task<Dictionary<string, LwwValue<byte[]>>> SurvivorRowsAsync()
        {
            var vsc = (await GetMapAsync(f.TreeId)).Slots.Length;
            var survivor = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{f.TreeId}/{f.Survivor}");
            var rows = new Dictionary<string, LwwValue<byte[]>>();
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                foreach (var key in f.FoldingKeys)
                {
                    var leaf = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>((await survivor.GetLeafIdForKeyAsync(key))!.Value);
                    var page = await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), [ShardMap.GetVirtualSlot(key, vsc)], vsc);
                    rows[key] = page.Delta.Entries[key];
                    Assert.That(rows[key].Value, Is.EqualTo(NewValue), key);
                }
            }

            return rows;
        }

        async Task<List<string>> PendingOnSurvivorAsync()
        {
            var vsc = (await GetMapAsync(f.TreeId)).Slots.Length;
            var survivor = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{f.TreeId}/{f.Survivor}");
            var pending = new List<string>();
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                foreach (var key in f.FoldingKeys)
                {
                    var leaf = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>((await survivor.GetLeafIdForKeyAsync(key))!.Value);
                    var found = await leaf.GetPendingMutationsForSlotsAsync([ShardMap.GetVirtualSlot(key, vsc)], vsc);
                    pending.AddRange(found.Where(m => m.Key == key && m.TransactionId == txid).Select(m => m.Key));
                }
            }

            return pending;
        }
    }
    private sealed record SealedFold(string TreeId, ILattice Tree, int Donor, int Survivor, string[] FoldingKeys, string SurvivorKey);

    /// <summary>
    /// A tree whose shard <c>Survivor</c> has the slots of its neighbour <c>Donor</c> sealed, with
    /// three keys at <see cref="OldValue"/>: two that a fold of the two would move, and one that
    /// the survivor owns.
    /// </summary>
    private async Task<SealedFold> CreateSealedFoldAsync(string prefix, bool sealedByGiveUp)
    {
        var treeId = $"{prefix}-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        foreach (var chunk in Enumerable.Range(0, FillerKeys).Chunk(50))
            await tree.SetManyAsync(chunk.Select(i => KeyValuePair.Create($"filler-{i:D4}", OldValue)).ToList());

        var (donor, survivor) = (FoldDonor, FoldSurvivor);
        if (sealedByGiveUp)
        {
            await _fixture.WaitForLongDonorAsync(treeId, donor);
            await Consolidator(treeId, donor).StartAsync(survivor);
            await GiveUpFoldAsync(treeId, donor);
        }
        else
        {
            var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/{FoldDonor}");
            await split.SplitAsync(sourceShardIndex: FoldDonor);
            await split.RunSplitPassAsync();
            Assert.That(await split.IsIdleAsync(), Is.True, "precondition: the split committed");
            (donor, survivor) = ((await GetMapAsync(treeId)).GetPhysicalShardIndices().Max(), FoldDonor);
        }

        var map = await GetMapAsync(treeId);
        var candidates = Enumerable.Range(0, 1000).Select(i => $"sealed-{i:D4}").ToList();
        var folding = candidates.Where(k => map.Resolve(k) == donor).Take(2).ToArray();
        var survivorKey = candidates.First(k => map.Resolve(k) == survivor);
        foreach (var key in folding.Append(survivorKey))
            await tree.SetAsync(key, OldValue);

        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            Assert.That(
                async () => await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{survivor}").SetAsync(folding[0], NewValue),
                Throws.InstanceOf<StaleShardRoutingException>(), "precondition: the survivor has the slot sealed");
        }

        await _fixture.WaitForLongDonorAsync(treeId, donor);
        return new SealedFold(treeId, tree, donor, survivor, folding, survivorKey);
    }

    private async Task GiveUpFoldAsync(string treeId, int donor)
    {
        var coordinator = Consolidator(treeId, donor);
        Assert.That(await coordinator.CancelAsync(), Is.True, "precondition: the fold can still be given up");
        await DriveToIdleAsync(coordinator);
        Assert.That((await coordinator.GetProgressAsync()).Cancelled, Is.True, "precondition: the fold was given up");
    }

    private async Task RunFoldAsync(string treeId, int donor, int survivor)
    {
        var coordinator = Consolidator(treeId, donor);
        await coordinator.StartAsync(survivor);
        await DriveToIdleAsync(coordinator);
    }

    private static async Task DriveToIdleAsync(ITreeShardConsolidationGrain coordinator)
    {
        for (var i = 0; i < 256 && !await coordinator.IsIdleAsync(); i++)
            await coordinator.RunConsolidationPassAsync();
        Assert.That(await coordinator.IsIdleAsync(), Is.True, "The fold must reach a terminal state.");
    }

    private ITreeShardConsolidationGrain Consolidator(string treeId, int donor) =>
        _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{treeId}/{donor}");

    private async Task<ShardMap> GetMapAsync(string treeId) =>
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(treeId)
        ?? ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, ConsolidationSlowPumpClusterFixture.TestShardCount);

    /// <summary>
    /// Prepares <see cref="NewValue"/> for two keys on the given shards, as the router does for a
    /// saga, and leaves the saga undecided.
    /// </summary>
    private async Task PrepareAsync(string treeId, Guid txid, string firstKey, string secondKey, int firstShard, int secondShard)
    {
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            LatticeTransactionContext.Set(txid);
            try
            {
                using var prepared = LatticePreparedContext.BeginScope();
                foreach (var (key, shard) in new[] { (firstKey, firstShard), (secondKey, secondShard) })
                {
                    LatticeOriginalPrepareStampContext.StampPreparedRoute($"{treeId}/{shard}");
                    await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shard}").SetAsync(key, NewValue);
                }
            }
            finally
            {
                RequestContext.Remove(LatticeEventConstants.PreparedRouteRequestContextKey);
                LatticeTransactionContext.Set(Guid.Empty);
            }
        }
    }

    /// <summary>
    /// Records a batch's decision and sends it to every shard that registered a prepare, as the
    /// saga does. Returns those shards.
    /// </summary>
    private async Task<IReadOnlyList<int>> EndBatchAsync(string treeId, Guid txid, bool committed)
    {
        var registry = TxRegistryRouting.GetRegistry(_cluster.GrainFactory, treeId, txid);
        var participants = await registry.GetParticipantsAsync(txid);
        await (committed ? registry.MarkCommittedAsync(txid) : registry.MarkAbortedAsync(txid));
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            foreach (var shard in participants)
                await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shard}").AppendTxTerminalAsync(txid, committed);
        }

        await registry.ForgetAsync(txid);
        return participants;
    }

    private static async Task AssertBatchReadsAsync(ILattice tree, string first, string second, byte[] expected, string when)
    {
        var read = await tree.GetManyAsync([first, second]);
        Assert.That(
            new[] { first, second }.Select(k => read.TryGetValue(k, out var v) ? Encoding.UTF8.GetString(v) : "<absent>"),
            Is.All.EqualTo(Encoding.UTF8.GetString(expected)), when);
    }

    private static async Task<int> CountedAsync(ILattice tree, params string[] present)
    {
        foreach (var key in present)
            Assert.That(await tree.GetAsync(key), Is.Not.Null);
        return await tree.CountAsync();
    }
}
