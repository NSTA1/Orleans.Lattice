using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Orphan repair on real leaves (issue #7099). A leaf passes a read above its range on to the leaf
/// behind it, and behind an orphan's predecessor that is the orphan. So a read alone does not prove
/// that another leaf holds a row, and stand-ins for the leaves cannot show that.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class OrphanRepairProofIntegrationTests
{
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [Test]
    public async Task A_leaf_whose_division_is_not_linked_yet_is_refused_and_keeps_its_rows()
    {
        var tree = await DivideWithoutALinkAsync("unlinked");

        await AssertRefusedAsync(tree, OrphanedLeafDisposition.RefusedUnverifiedKeys);
    }

    [Test]
    public async Task An_orphan_that_holds_the_only_copy_of_a_row_is_refused_and_keeps_its_rows()
    {
        var tree = await DivideWithoutALinkAsync("only-copy");

        // An orphan from before divisions were recorded: no leaf remembers that its link is owed.
        await Leaf(tree.Before).AcknowledgeSplitLinkRecordedAsync(tree.Orphan);

        await AssertRefusedAsync(tree, OrphanedLeafDisposition.RefusedUnverifiedKeys);
    }

    [Test]
    public async Task An_empty_leaf_that_still_takes_the_writes_of_its_range_is_refused()
    {
        var tree = await DivideWithoutALinkAsync("empty");
        await Leaf(tree.Before).AcknowledgeSplitLinkRecordedAsync(tree.Orphan);
        foreach (var key in tree.Keys.Where(key => string.CompareOrdinal(key, tree.OrphanLow) >= 0).ToList())
        {
            await tree.Router.DeleteAsync(key);
            tree.Keys.Remove(key);
        }

        Assert.That(await Leaf(tree.Orphan).GetKeysAsync(), Is.Empty, "precondition: the orphan is empty");

        await AssertRefusedAsync(tree, OrphanedLeafDisposition.RefusedBlockingState);

        // Its range is no other leaf's, so a write there must still find a leaf that reads it from the log again.
        await tree.Router.SetAsync(tree.OrphanLow, Value(tree.OrphanLow));
        await _cluster.GrainFactory.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);
        Assert.That(await tree.Router.GetAsync(tree.OrphanLow), Is.EqualTo(Value(tree.OrphanLow)));
    }

    [Test]
    public async Task An_orphan_whose_keys_all_have_a_second_copy_is_repaired()
    {
        var (router, shard, keys) = await CreateTreeAsync("second-copy");
        var first = (await shard.GetLeftmostLeafIdAsync())!.Value;
        var owner = (await Leaf(first).GetNextSiblingAsync())!.Value;
        var link = await Leaf(owner).GetKeyRangeAndNextSiblingAsync();
        Assert.That(link.NextSibling, Is.Not.Null, "precondition: the owner is not the last leaf");

        // The damage that was measured in the field: a leaf with a live leaf's range and rows, in the chain only.
        var orphan = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(Guid.NewGuid()).GetGrainId();
        using (LatticeNewLeafIntentContext.BeginScope(orphan))
        {
            await Leaf(orphan).InitializeSiblingAsync(new SiblingInitialization
            {
                TreeId = shard.GetPrimaryKeyString().Split('/')[0],
                ShardIndex = 0,
                LowKeyInclusive = link.KeyRange.LowKeyInclusive,
                HighKeyExclusive = link.KeyRange.HighKeyExclusive,
                PrevSibling = owner,
                NextSibling = link.NextSibling,
            });
        }

        var held = await Leaf(owner).GetKeysAsync();
        await Leaf(orphan).MergeEntriesAsync(held.ToDictionary(
            static key => key, static key => LwwValue<byte[]>.Create(Value(key), HybridLogicalClock.Tick(default))));
        await Leaf(owner).SetNextSiblingAsync(orphan);
        await Leaf(link.NextSibling!.Value).SetPrevSiblingAsync(orphan);

        var inspected = (await shard.RepairOrphanedLeavesAsync(null, dryRun: true)).Findings.Single();
        var repaired = (await shard.RepairOrphanedLeavesAsync(null, dryRun: false)).Findings.Single();

        Assert.Multiple(() =>
        {
            Assert.That(held, Is.Not.Empty, "precondition: there was something to verify");
            Assert.That(inspected.Disposition, Is.EqualTo(OrphanedLeafDisposition.Repairable));
            Assert.That(repaired.Disposition, Is.EqualTo(OrphanedLeafDisposition.Repaired));
            Assert.That(repaired.LeafId, Is.EqualTo(orphan.ToString()));
            Assert.That(repaired.VerifiedKeyCount, Is.EqualTo(held.Count));
        });
        Assert.That(await Leaf(owner).GetNextSiblingAsync(), Is.EqualTo(link.NextSibling));
        await AssertReadableAsync(router, keys);
    }

    private async Task AssertRefusedAsync(DividedTree tree, OrphanedLeafDisposition expected)
    {
        await AssertReadableAsync(tree.Router, tree.Keys);

        var inspected = (await tree.Shard.RepairOrphanedLeavesAsync(null, dryRun: true)).Findings.Single();
        var repaired = (await tree.Shard.RepairOrphanedLeavesAsync(null, dryRun: false)).Findings.Single();

        await AssertReadableAsync(tree.Router, tree.Keys);
        Assert.Multiple(() =>
        {
            Assert.That(repaired.LeafId, Is.EqualTo(tree.Orphan.ToString()), "precondition: the repair met the new leaf");
            Assert.That(repaired.Disposition, Is.EqualTo(expected));
            Assert.That(inspected, Is.EqualTo(repaired), "the dry run gives the same answer");
        });
        Assert.That(await Leaf(tree.Before).GetNextSiblingAsync(), Is.EqualTo(tree.Orphan));
    }

    private static async Task AssertReadableAsync(ILattice router, IEnumerable<string> keys)
    {
        var missing = new List<string>();
        foreach (var key in keys)
        {
            if (await router.GetAsync(key) is null)
            {
                missing.Add(key);
            }
        }

        Assert.That(missing, Is.Empty, "acknowledged keys that no read finds");
    }

    /// <summary>A tree in which <paramref name="Orphan"/> was born by a division of <paramref name="Before"/> that no parent knows of.</summary>
    private sealed record DividedTree(ILattice Router, IShardRootGrain Shard, GrainId Before, GrainId Orphan, string OrphanLow, List<string> Keys);

    /// <summary>
    /// Writes to the first leaf directly until it divides, so that nobody passes the report of the division on, as
    /// when the silo of the shard root stops. The leaf's own request for the link is held back.
    /// </summary>
    private async Task<DividedTree> DivideWithoutALinkAsync(string name)
    {
        var (router, shard, keys) = await CreateTreeAsync(name);
        var before = (await shard.GetLeftmostLeafIdAsync())!.Value;
        SplitResult? division = null;
        for (var i = 0; division is null && i < 32; i++)
        {
            var key = $"!{i:D2}";
            division = await Leaf(before).SetAsync(key, Value(key));
            keys.Add(key);
        }

        Assert.That(division, Is.Not.Null, "precondition: the leaf has divided");
        var orphan = division!.NewSiblingId;
        Assert.Multiple(async () =>
        {
            Assert.That(await Leaf(before).GetNextSiblingAsync(), Is.EqualTo(orphan));
            Assert.That((await Leaf(before).GetReclaimProbeAsync()).SplitTargetSiblingId, Is.Null, "precondition: the division has ended");
            Assert.That(await Leaf(orphan).GetKeysAsync(), Is.Not.Empty, "precondition: the new leaf holds rows");
        });
        return new DividedTree(router, shard, before, orphan, division.PromotedKey, keys);
    }

    private async Task<(ILattice Router, IShardRootGrain Shard, List<string> Keys)> CreateTreeAsync(string name)
    {
        var id = $"orphan-proof-{name}-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var router = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 24).Select(static i => $"k{i:D2}").ToList();
        foreach (var key in keys)
        {
            await router.SetAsync(key, Value(key));
        }

        return (router, _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0"), keys);
    }

    private IBPlusLeafGrain Leaf(GrainId id) => _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id);

    private static byte[] Value(string key) => Encoding.UTF8.GetBytes(key);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<IIncomingGrainCallFilter, NoLateLink>();
        }
    }

    /// <summary>Fails the calls with which a leaf or its snapshot asks for the link of an earlier division.</summary>
    private sealed class NoLateLink : IIncomingGrainCallFilter
    {
        public Task Invoke(IIncomingGrainCallContext context)
        {
            var isLateLink = context.InterfaceMethod?.Name switch
            {
                "LinkLeafSplitFromCaptureAsync" => true,
                "RequestLeafDivisionAsync" => context.Request.GetArgument(1) is false,
                _ => false,
            };
            return isLateLink ? throw new TimeoutException("The test holds the link back.") : context.Invoke();
        }
    }
}
