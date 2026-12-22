using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Estate load shedding of the hot-shard monitor (epic #6907, item #6915):
/// admitting a new split - occupancy probes included - and the monitor's own
/// state write defer while the tree's storage targets shed, and run once
/// overdue.
/// </summary>
public partial class HotShardMonitorGrainTests
{
    private static readonly ShardHotness HotShard = new() { Reads = 5_000, Writes = 5_000, Window = TimeSpan.FromSeconds(10) };

    [Test]
    public async Task RunSamplingPass_defers_a_new_split_and_its_occupancy_probe_while_shedding_and_splits_once_overdue()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var (grain, _, _, splitGrain, _, shardOf, _) = CreateGrain(
            activationServices: gate.Services(), state: ActivatedLongAgo());
        shardOf(1).StubHotness(HotShard);
        var stampedAt = gate.Now;

        await grain.RunSamplingPassAsync();
        var stampWhileDeferred = grain.SplitDeferredSinceForTests;
        await splitGrain.DidNotReceive().SplitAsync(Arg.Any<int>());
        await shardOf(1).DidNotReceive().CountAsync();

        gate.Now += gate.MaxDeferral;
        await grain.RunSamplingPassAsync();

        Assert.Multiple(() =>
        {
            Assert.That(stampWhileDeferred, Is.EqualTo(stampedAt));
            Assert.That(grain.SplitDeferredSinceForTests, Is.Null);
            Assert.That(gate.AsksFor(EstateWorkKind.HotShardSplit).Select(a => a.Decision),
                Is.EqualTo(new[] { EstateAdmissionDecision.Defer, EstateAdmissionDecision.Overdue }));
            Assert.That(gate.Asks[0].Targets, Does.Contain(ScriptedEstateLoadGate.GrainStateTarget));
            Assert.That(gate.ReleasedTickets, Has.Count.EqualTo(1), "the overdue split returns its trickle token once triggered");
        });
        await splitGrain.Received(1).SplitAsync(1);
    }

    [Test]
    public async Task RunSamplingPass_clears_a_split_deferral_once_no_split_is_owed()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var (grain, _, _, _, _, shardOf, _) = CreateGrain(
            activationServices: gate.Services(), state: ActivatedLongAgo());
        shardOf(1).StubHotness(HotShard);

        await grain.RunSamplingPassAsync();
        var stampWhileDeferred = grain.SplitDeferredSinceForTests;

        shardOf(1).StubHotness(new ShardHotness { Reads = 0, Writes = 0, Window = TimeSpan.FromSeconds(30) });
        await grain.RunSamplingPassAsync();

        Assert.Multiple(() =>
        {
            Assert.That(stampWhileDeferred, Is.Not.Null);
            Assert.That(grain.SplitDeferredSinceForTests, Is.Null,
                "a cooled shard owes no split, so its stamp must not jump a later episode's queue");
        });
    }

    [Test]
    public async Task The_monitors_activation_time_write_defers_while_shedding_and_keeps_its_first_observation()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var state = new FakePersistentState<HotShardMonitorState>();
        var clock = new VirtualTimeProvider();
        var (grain, _, _, _, _, _, _) = CreateGrain(activationServices: gate.Services(), state: state);
        grain.TimeProvider = clock;
        var firstObserved = clock.GetUtcNow().UtcDateTime;

        await grain.RunSamplingPassAsync();
        var writesWhileDeferred = state.WriteCount;
        var stampWhileDeferred = grain.StateWriteDeferredSinceForTests;

        clock.Advance(TimeSpan.FromMinutes(20));
        gate.Now += gate.MaxDeferral;
        await grain.RunSamplingPassAsync();

        Assert.Multiple(() =>
        {
            Assert.That(writesWhileDeferred, Is.Zero, "the monitor writes no state to a shedding target");
            Assert.That(stampWhileDeferred, Is.EqualTo(gate.Now - gate.MaxDeferral));
            Assert.That(state.WriteCount, Is.EqualTo(1), "the write runs once overdue");
            Assert.That(state.State.ActivationUtc, Is.EqualTo(firstObserved),
                "the grace period runs from the first observation, not from when the write was admitted");
            Assert.That(grain.StateWriteDeferredSinceForTests, Is.Null);
        });
    }

    private static FakePersistentState<HotShardMonitorState> ActivatedLongAgo() => new()
    {
        State = new HotShardMonitorState { ActivationUtc = DateTime.UtcNow.AddDays(-1) },
    };
}
