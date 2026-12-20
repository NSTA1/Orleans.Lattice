using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The routed incarnation (issue #6903): a shard of a tree re-created after a purge
/// records the lineage of the registration it was seeded under, and admits a routed
/// call only from a router that resolved that registration. A router still holding
/// the purged tree's map is refused with <see cref="StaleShardRoutingException"/>, so
/// it re-resolves its map, rather than having its write acknowledged on a shard the
/// re-created tree's map never reads.
/// </summary>
public sealed partial class ShardRootGrainPurgeTests
{
    private static async Task RoutedAsync(Guid? incarnation, Func<Task> call, string routedTree = PurgedTreeId)
    {
        RequestContext.Set(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey, routedTree);
        if (incarnation is { } stamped)
        {
            RequestContext.Set(LatticeEventConstants.RoutedIncarnationRequestContextKey, stamped);
        }

        try
        {
            await call();
        }
        finally
        {
            RequestContext.Remove(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey);
            RequestContext.Remove(LatticeEventConstants.RoutedIncarnationRequestContextKey);
        }
    }

    private static void SetRoutedIncarnationGate(PurgeHarness harness, bool open)
    {
        var gate = Substitute.For<IRoutedIncarnationGate>();
        gate.IsOpen.Returns(open);
        harness.Context.ActivationServices.GetService(typeof(IRoutedIncarnationGate)).Returns(gate);
    }

    private static TreeRegistryEntry Recreated(Guid lineage) =>
        new() { Lineage = lineage, RecreatedAfterPurge = true };

    /// <summary>A purged copy the registry names live again under <paramref name="entry"/>.</summary>
    private static async Task<(PurgeHarness Harness, ILatticeRegistry Registry)> ReusedCopyAsync(
        TreeRegistryEntry entry, bool gateOpen = true)
    {
        var (harness, registry) = await PurgedCopyAsync();
        registry.ResolveAsync(PurgedTreeId).Returns(PurgedTreeId);
        registry.GetEntryAsync(PurgedTreeId).Returns(entry);
        SetRoutedIncarnationGate(harness, gateOpen);
        return (harness, registry);
    }

    [Test]
    public async Task A_re_seed_under_a_re_created_registration_records_its_incarnation()
    {
        var lineage = Guid.NewGuid();
        var (harness, _) = await ReusedCopyAsync(Recreated(lineage));

        await RoutedAsync(lineage, () => harness.Grain.WarmUpAsync());

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.State.IsPurged, Is.False);
            Assert.That(harness.State.State.IncarnationLineage, Is.EqualTo(lineage));
        });
    }

    [Test]
    public async Task A_router_of_another_incarnation_is_refused_before_the_re_seed()
    {
        var (harness, _) = await ReusedCopyAsync(Recreated(Guid.NewGuid()));

        Assert.ThrowsAsync<StaleShardRoutingException>(
            () => RoutedAsync(Guid.NewGuid(), () => harness.Grain.WarmUpAsync()));

        AssertStillPurged(harness);
    }

    [Test]
    public async Task An_unstamped_router_is_refused_while_every_silo_stamps_and_admitted_while_one_does_not()
    {
        // A router that resolved the purged tree's row, or no row at all, sends no
        // stamp. It is refused once every silo stamps; until then an older build's
        // router could never send one, so it is admitted as before.
        var lineage = Guid.NewGuid();
        var (refusing, _) = await ReusedCopyAsync(Recreated(lineage), gateOpen: true);
        var (admitting, _) = await ReusedCopyAsync(Recreated(lineage), gateOpen: false);

        Assert.ThrowsAsync<StaleShardRoutingException>(
            () => RoutedAsync(incarnation: null, () => refusing.Grain.WarmUpAsync()));
        await RoutedAsync(incarnation: null, () => admitting.Grain.WarmUpAsync());

        AssertStillPurged(refusing);
        Assert.That(admitting.State.State.IncarnationLineage, Is.EqualTo(lineage),
            "the seed still records the incarnation, so the check applies once the gate opens");
    }

    [Test]
    public async Task An_unrouted_call_is_never_checked()
    {
        // Maintenance, a saga's terminal and a split's migration carry no routed
        // logical id: they hold no router's map of this copy.
        var lineage = Guid.NewGuid();
        var (harness, _) = await ReusedCopyAsync(Recreated(lineage));

        await harness.Grain.WarmUpAsync();

        Assert.That(harness.State.State.IncarnationLineage, Is.EqualTo(lineage));
    }

    [Test]
    public async Task A_call_routed_through_an_alias_is_never_checked()
    {
        // The routed logical id names another tree, whose router addresses this copy
        // through an alias and never stamps it.
        var lineage = Guid.NewGuid();
        var (harness, registry) = await ReusedCopyAsync(Recreated(lineage));
        registry.ResolveAsync("logical").Returns(PurgedTreeId);

        await RoutedAsync(Guid.NewGuid(), () => harness.Grain.WarmUpAsync(), routedTree: "logical");

        Assert.That(harness.State.State.IsPurged, Is.False);
    }

    [Test]
    public async Task A_seeded_shard_refuses_a_router_of_another_incarnation_and_admits_its_own()
    {
        var lineage = Guid.NewGuid();
        var (harness, _) = await ReusedCopyAsync(Recreated(lineage));
        await RoutedAsync(lineage, () => harness.Grain.WarmUpAsync());

        Assert.ThrowsAsync<StaleShardRoutingException>(
            () => RoutedAsync(Guid.NewGuid(), () => harness.Grain.WarmUpAsync()));
        Assert.ThrowsAsync<StaleShardRoutingException>(
            () => RoutedAsync(incarnation: null, () => harness.Grain.WarmUpAsync()));
        await RoutedAsync(lineage, () => harness.Grain.WarmUpAsync());

        Assert.That(harness.State.State.IncarnationLineage, Is.EqualTo(lineage));
    }

    [Test]
    public async Task A_seeded_shard_adopts_the_incarnation_the_registry_names_now()
    {
        // The row's lineage moves on without a purge when an alias leaves the tree's
        // own shards and comes back; a router stamping the new lineage is current.
        var seeded = Guid.NewGuid();
        var current = Guid.NewGuid();
        var (harness, registry) = await ReusedCopyAsync(Recreated(seeded));
        await RoutedAsync(seeded, () => harness.Grain.WarmUpAsync());
        registry.GetEntryAsync(PurgedTreeId).Returns(Recreated(current));

        await RoutedAsync(current, () => harness.Grain.WarmUpAsync());

        Assert.That(harness.State.State.IncarnationLineage, Is.EqualTo(current));
        Assert.ThrowsAsync<StaleShardRoutingException>(
            () => RoutedAsync(seeded, () => harness.Grain.WarmUpAsync()),
            "the incarnation it replaced is refused from then on");
    }

    [Test]
    public async Task A_seeded_shard_stops_checking_once_the_registry_no_longer_asks_for_a_stamp()
    {
        // An older build that rewrites the row drops the flag, and its routers stop
        // stamping; the shard follows the row rather than refusing every router.
        var lineage = Guid.NewGuid();
        var (harness, registry) = await ReusedCopyAsync(Recreated(lineage));
        await RoutedAsync(lineage, () => harness.Grain.WarmUpAsync());
        registry.GetEntryAsync(PurgedTreeId).Returns(new TreeRegistryEntry { Lineage = lineage });

        await RoutedAsync(incarnation: null, () => harness.Grain.WarmUpAsync());

        Assert.That(harness.State.State.IncarnationLineage, Is.Null);
    }

    [Test]
    public async Task A_seed_under_a_registration_that_re_created_nothing_records_no_incarnation()
    {
        var (harness, _) = await ReusedCopyAsync(new TreeRegistryEntry { Lineage = Guid.NewGuid() });

        await RoutedAsync(Guid.NewGuid(), () => harness.Grain.WarmUpAsync());
        await RoutedAsync(Guid.NewGuid(), () => harness.Grain.WarmUpAsync());

        Assert.That(harness.State.State.IncarnationLineage, Is.Null,
            "a tree that was never purged and re-created checks no stamp");
    }
}
