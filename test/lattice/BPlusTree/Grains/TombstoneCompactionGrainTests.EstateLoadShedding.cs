using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Estate load shedding of tombstone compaction (epic #6907, item #6915): a
/// tick of a background pass, and the empty-leaf reclaim after a completed
/// shard, defer while the tree's storage targets shed and run once overdue; an
/// operator pass is never deferred.
/// </summary>
public partial class TombstoneCompactionGrainTests
{
    [Test]
    public async Task ProcessNextShard_defers_the_tick_and_then_the_reclaim_while_shedding_and_runs_each_once_overdue()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var (grain, state, _, grainFactory, _) = CreateGrain(activationServices: gate.Services());
        var leaf0 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var leaf1 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardWithLeaves(grainFactory, 0, leaf0);
        SetupShardWithLeaves(grainFactory, 1, leaf1);
        var shard0 = grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/0");
        await grain.BeginCompactionStateAsync(startFromShard: 0);
        var stampedAt = gate.Now;

        // Tick 1: the reminder pass's tick defers and does nothing.
        await grain.ProcessNextShardAsync();
        Assert.Multiple(() =>
        {
            Assert.That(state.State.NextShardIndex, Is.Zero);
            Assert.That(grain.TickDeferredSinceForTests, Is.EqualTo(stampedAt));
        });
        await grainFactory.GetGrain<IBPlusLeafGrain>(leaf0).DidNotReceive().CompactTombstonesAsync(Arg.Any<TimeSpan>());

        // Tick 2: overdue, so shard 0 compacts; its reclaim is a fresh item and defers.
        gate.Now += gate.MaxDeferral;
        await grain.ProcessNextShardAsync();
        Assert.Multiple(() =>
        {
            Assert.That(state.State.NextShardIndex, Is.EqualTo(1));
            Assert.That(grain.TickDeferredSinceForTests, Is.Null);
            Assert.That(grain.OwedReclaimShardForTests, Is.Zero);
            Assert.That(gate.ReleasedTickets, Has.Count.EqualTo(1));
        });
        await grainFactory.GetGrain<IBPlusLeafGrain>(leaf0).Received(1).CompactTombstonesAsync(Arg.Any<TimeSpan>());
        await shard0.DidNotReceiveWithAnyArgs().ReclaimEmptyLeavesAsync(default);

        // Tick 3: the owed reclaim still defers, and the pass holds before shard 1.
        await grain.ProcessNextShardAsync();
        await grainFactory.GetGrain<IBPlusLeafGrain>(leaf1).DidNotReceive().CompactTombstonesAsync(Arg.Any<TimeSpan>());

        // Tick 4: the overdue reclaim runs, on its own.
        gate.Now += gate.MaxDeferral;
        await grain.ProcessNextShardAsync();
        Assert.Multiple(() =>
        {
            Assert.That(grain.OwedReclaimShardForTests, Is.Null);
            Assert.That(gate.ReleasedTickets, Has.Count.EqualTo(2));
            Assert.That(gate.AsksFor(EstateWorkKind.TombstoneCompaction).Select(a => a.Decision),
                Is.EqualTo(new[] { EstateAdmissionDecision.Defer, EstateAdmissionDecision.Overdue }));
            Assert.That(gate.AsksFor(EstateWorkKind.EmptyLeafReclaim).Select(a => a.Decision),
                Is.EqualTo(new[] { EstateAdmissionDecision.Defer, EstateAdmissionDecision.Defer, EstateAdmissionDecision.Overdue }));
            Assert.That(gate.Asks[0].Targets, Does.Contain(ScriptedEstateLoadGate.GrainStateTarget));
        });
        await shard0.ReceivedWithAnyArgs(1).ReclaimEmptyLeavesAsync(default);
        await grainFactory.GetGrain<IBPlusLeafGrain>(leaf1).DidNotReceive().CompactTombstonesAsync(Arg.Any<TimeSpan>());
    }

    [Test]
    public async Task An_operator_pass_compacts_and_reclaims_while_shedding()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var (grain, _, _, grainFactory, _) = CreateGrain(activationServices: gate.Services());
        var leaf0 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var leaf1 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardWithLeaves(grainFactory, 0, leaf0);
        SetupShardWithLeaves(grainFactory, 1, leaf1);
        var shard0 = grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/0");

        // An operator-scoped pass runs through the same timer tick.
        Assert.That(await grain.TryBeginRequestedCompactionAsync(0, TombstoneCompactionGrain.TriggerOperator), Is.True);
        await grain.ProcessNextShardAsync();
        await grainFactory.GetGrain<IBPlusLeafGrain>(leaf0).Received(1).CompactTombstonesAsync(Arg.Any<TimeSpan>());
        await shard0.ReceivedWithAnyArgs(1).ReclaimEmptyLeavesAsync(default);

        // The synchronous full operator pass is never deferred either.
        await grain.RunCompactionPassAsync();
        await grainFactory.GetGrain<IBPlusLeafGrain>(leaf1).Received(1).CompactTombstonesAsync(Arg.Any<TimeSpan>());

        Assert.That(gate.Asks, Is.Empty, "an operator pass never consults the estate load gate");
    }

    [Test]
    public async Task Unregistering_the_reminder_drops_a_deferred_tick()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var (grain, _, _, grainFactory, _) = CreateGrain(activationServices: gate.Services());
        SetupShardWithLeaves(grainFactory, 0, GrainId.Create("leaf", Guid.NewGuid().ToString()));
        await grain.BeginCompactionStateAsync(startFromShard: 0);
        await grain.ProcessNextShardAsync();
        var stampWhileDeferred = grain.TickDeferredSinceForTests;

        await grain.UnregisterReminderAsync();

        Assert.Multiple(() =>
        {
            Assert.That(stampWhileDeferred, Is.Not.Null);
            Assert.That(grain.TickDeferredSinceForTests, Is.Null, "a stopped pass owes no tick");
        });
    }
}
