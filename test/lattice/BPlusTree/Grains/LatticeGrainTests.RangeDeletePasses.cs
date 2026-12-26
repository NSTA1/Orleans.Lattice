using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Configuration;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// How a range delete checks its routing and walks slots that moved (#6962): which shards each
/// pass covers, under which intent and stamp, and when it gives up.
/// </summary>
public partial class LatticeGrainTests
{
    private const string PassTree = "my-tree";

    /// <summary>A router over a registry whose map a test moves, with its shards and its fence recorded.</summary>
    private sealed class PassRig
    {
        public required LatticeGrain Grain { get; init; }

        /// <summary>The slots' owners the registry answers with, by the number of reads so far.</summary>
        public required Func<int, int[]> Owners { get; set; }

        public int RegistryReads { get; set; }

        /// <summary>What happened, in order: <c>open 0,1</c>, <c>walk 1</c>.</summary>
        public List<string> Steps { get; } = [];

        public List<Guid> Intents { get; } = [];

        public List<HybridLogicalClock> Stamps { get; } = [];

        public Dictionary<int, HybridLogicalClock> Clocks { get; } = [];

        /// <summary>The page a shard answers a walk with; one deleted key when it is absent.</summary>
        public Dictionary<int, ShardRangeDeletePage> Pages { get; } = [];

        /// <summary>How a shard answers the delete of one key. Nobody asks for one unless a page reports a counter.</summary>
        public Func<int, string, Task<bool>> DeleteKey { get; set; } = static (_, key) => throw new AssertionException($"{key} is deleted by itself");
    }

    private static PassRig CreatePassRig(Func<int, int[]> owners, TimeSpan? responseTimeout = null)
    {
        var gate = Substitute.For<IWalAppendFenceGate>();
        gate.IsOpen.Returns(true);
        var (grain, factory) = CreateGrain(
            PassTree,
            activationServices: new ServiceCollection()
                .AddSingleton(gate)
                .AddSingleton(Options.Create(new SiloMessagingOptions { ResponseTimeout = responseTimeout ?? TimeSpan.FromSeconds(30) }))
                .BuildServiceProvider());
        var rig = new PassRig { Grain = grain, Owners = owners };

        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(PassTree).Returns(_ =>
        {
            // The stubbed row is assembled from this call, so it counts the reads of the row.
            var slots = rig.Owners(rig.RegistryReads);
            return Task.FromResult<ShardMap?>(new ShardMap { Slots = slots, Version = ++rig.RegistryReads });
        });

        var fence = Substitute.For<ITreeRangeDeleteFenceGrain>();
        fence.OpenIntentAsync(Arg.Any<Guid>(), "b", "d", Arg.Any<long>(), Arg.Any<int[]>()).Returns(call =>
        {
            rig.Intents.Add(call.ArgAt<Guid>(0));
            rig.Steps.Add("open " + string.Join(',', call.ArgAt<int[]>(4)));
            return 3L;
        });
        factory.GetGrain<ITreeRangeDeleteFenceGrain>(PassTree, null).Returns(fence);

        for (var i = 0; i < 3; i++)
        {
            var index = i;
            var shard = Substitute.For<IShardRootGrain>();
            shard.GetRangeClockBoundedAsync("b", "d").Returns(_ =>
                new ShardRangeClockPage { MaxClock = rig.Clocks.GetValueOrDefault(index) });
            shard.DeleteRangeBoundedStampedAsync("b", "d", Arg.Any<LatticePredicateNode?>(), Arg.Any<RangeDeleteFenceTicket>()).Returns(_ =>
            {
                rig.Steps.Add("walk " + index);
                rig.Stamps.Add(LatticeHlcOverrideContext.Current!.Value);
                return rig.Pages.TryGetValue(index, out var page) ? page : new ShardRangeDeletePage { Deleted = 1 };
            });
            shard.DeleteAsync(Arg.Any<string>()).Returns(call => rig.DeleteKey(index, call.ArgAt<string>(0)));
            factory.GetGrain<IShardRootGrain>($"{PassTree}/{index}", Arg.Any<string>()).Returns(shard);
        }

        return rig;
    }

    /// <summary>Runs one delete, so that reads a router makes once in its life are not counted.</summary>
    private static async Task WarmAsync(PassRig rig)
    {
        await rig.Grain.DeleteRangeAsync("b", "d");
        rig.RegistryReads = 0;
        rig.Steps.Clear();
        rig.Stamps.Clear();
    }

    [Test]
    public async Task DeleteRangeAsync_walks_once_and_reads_the_registry_twice_while_nothing_moves()
    {
        var rig = CreatePassRig(static _ => [0, 1]);
        await WarmAsync(rig);

        await rig.Grain.DeleteRangeAsync("b", "d");

        Assert.That(rig.Steps, Is.EqualTo(new[] { "open 0,1", "walk 0", "walk 1" }));
        Assert.That(rig.RegistryReads, Is.EqualTo(2), "one beside the stamp's probe, one after the walks");
    }

    [Test]
    public async Task DeleteRangeAsync_walks_the_owners_of_moved_slots_under_a_new_intent_and_the_same_stamp()
    {
        // Slot 1 moves to shard 0, already walked, and slot 2 to shard 2 while the first pass walks.
        var moved = false;
        var rig = CreatePassRig(_ => moved ? [0, 0, 2, 1] : [0, 1, 1, 1]);
        rig.Owners = _ =>
        {
            moved = rig.Steps.Count > 0;
            return moved ? [0, 0, 2, 1] : [0, 1, 1, 1];
        };

        var deleted = await rig.Grain.DeleteRangeAsync("b", "d");

        Assert.That(rig.Steps, Is.EqualTo(new[] { "open 0,1", "walk 0", "walk 1", "open 0,2", "walk 0", "walk 2" }));
        Assert.That(rig.Intents.Distinct().Count(), Is.EqualTo(2), "an intent covers only the shards it was opened over");
        Assert.That(rig.Stamps.Distinct().Count(), Is.EqualTo(1), "a later stamp would delete newer writes");
        Assert.That(deleted, Is.EqualTo(4));
    }

    [Test]
    public async Task DeleteRangeAsync_stamps_above_the_clock_of_an_owner_its_map_did_not_know()
    {
        var rig = CreatePassRig(static read => read == 0 ? [0, 0] : [0, 1]);
        await rig.Grain.GetRoutingAsync();
        var ahead = new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddHours(1).Ticks };
        rig.Clocks[1] = ahead;

        await rig.Grain.DeleteRangeAsync("b", "d");

        Assert.That(rig.Steps, Is.EqualTo(new[] { "open 0,1", "walk 0", "walk 1" }), "the current owners are walked at once");
        Assert.That(rig.Stamps, Has.All.GreaterThan(ahead));
    }

    [Test]
    public async Task DeleteRangeAsync_keeps_a_pinned_stamp_and_reads_the_registry_only_after_the_walks()
    {
        var rig = CreatePassRig(static _ => [0, 1]);
        await WarmAsync(rig);
        var given = new HybridLogicalClock { WallClockTicks = 42 };

        using (LatticeHlcOverrideContext.With(given))
        {
            await rig.Grain.DeleteRangeAsync("b", "d");
        }

        Assert.That(rig.Stamps, Is.EqualTo(new[] { given, given }));
        Assert.That(rig.RegistryReads, Is.EqualTo(1));
    }

    [Test]
    public void DeleteRangeAsync_fails_when_the_map_never_settles()
    {
        // The two slots change places during every pass.
        var rig = CreatePassRig(static _ => [0, 1]);
        rig.Owners = _ => rig.Intents.Count % 2 == 0 ? [0, 1] : [1, 0];
        rig.Grain.RangeDeleteSettleBudget = TimeSpan.FromMilliseconds(50);

        var failure = Assert.ThrowsAsync<TimeoutException>(() => rig.Grain.DeleteRangeAsync("b", "d").WaitAsync(TimeSpan.FromSeconds(30)));

        Assert.That(failure!.Message, Does.Contain("Repeating the call is safe"));
        Assert.That(rig.Intents, Has.Count.GreaterThan(1), "it goes on until its budget is spent");
    }

    [Test]
    public void ChangedSlotOwners_names_every_shard_when_the_physical_tree_or_the_slot_count_changed()
    {
        var used = new RoutingInfo("a", new ShardMap { Slots = [0, 1] });

        Assert.That(LatticeGrain.ChangedSlotOwners(used, new RoutingInfo("b", new ShardMap { Slots = [0, 1] })), Is.EquivalentTo(new[] { 0, 1 }));
        Assert.That(LatticeGrain.ChangedSlotOwners(used, new RoutingInfo("a", new ShardMap { Slots = [0, 1, 0, 1] })), Is.EquivalentTo(new[] { 0, 1 }));
        Assert.That(LatticeGrain.ChangedSlotOwners(used, new RoutingInfo("a", new ShardMap { Slots = [0, 1], Version = 9 })), Is.Empty);
    }

    private static ShardRangeDeletePage FrozenPage(int slot, int deleted) => new()
    {
        FrozenSlots = new SealedSlotDeletes { VirtualShardCount = 2, Slots = [slot], Deleted = [deleted] },
    };

    [Test]
    public async Task DeleteRangeAsync_waits_for_a_frozen_slot_to_move_and_then_walks_its_new_owner()
    {
        // Slot 1 is frozen on shard 0; the map gives it to shard 1 only some reads later.
        var rig = CreatePassRig(static _ => [0, 0]);
        await WarmAsync(rig);
        rig.Owners = static read => read < 4 ? [0, 0] : [0, 1];
        rig.Pages[0] = FrozenPage(slot: 1, deleted: 3);
        rig.Pages[1] = new ShardRangeDeletePage { Deleted = 2 };

        var deleted = await rig.Grain.DeleteRangeAsync("b", "d");

        Assert.That(rig.Steps, Is.EqualTo(new[] { "open 0", "walk 0", "open 1", "walk 1" }));
        Assert.That(rig.RegistryReads, Is.GreaterThan(4));
        Assert.That(deleted, Is.EqualTo(3), "one of the three had its tombstone carried across before the second walk");
    }

    [Test]
    public void DeleteRangeAsync_fails_when_a_frozen_slot_never_moves()
    {
        var rig = CreatePassRig(static _ => [0, 0]);
        rig.Grain.RangeDeleteSettleBudget = TimeSpan.FromMilliseconds(50);
        rig.Pages[0] = FrozenPage(slot: 1, deleted: 1);

        Assert.ThrowsAsync<TimeoutException>(() => rig.Grain.DeleteRangeAsync("b", "d").WaitAsync(TimeSpan.FromSeconds(30)));
    }

    [Test]
    public async Task DeleteRangeAsync_does_not_wait_for_a_slot_its_map_already_gives_to_another_shard()
    {
        var rig = CreatePassRig(static _ => [0, 1]);
        await WarmAsync(rig);
        rig.Pages[0] = FrozenPage(slot: 1, deleted: 5);

        var deleted = await rig.Grain.DeleteRangeAsync("b", "d");

        Assert.That(rig.Steps, Is.EqualTo(new[] { "open 0,1", "walk 0", "walk 1" }));
        Assert.That(deleted, Is.EqualTo(1), "shard 1 counted its own keys");
    }
}
