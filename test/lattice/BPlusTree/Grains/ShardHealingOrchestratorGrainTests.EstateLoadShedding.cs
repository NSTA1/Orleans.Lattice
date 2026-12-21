using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Estate load shedding of over-split healing (epic #6907, item #6915):
/// admitting a new fold defers while the tree's storage targets shed, a fold
/// already in flight is still driven, and the deferred fold is admitted once
/// overdue.
/// </summary>
public partial class ShardHealingOrchestratorGrainTests
{
    [Test]
    public async Task RunHealingPass_defers_a_new_fold_while_shedding_drives_the_one_in_flight_and_admits_once_overdue()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var h = CreateGrain(physicalShardCount: 8, baseShardCount: 2,
            options: new LatticeOptions { MaxConcurrentShardConsolidations = 2 },
            existingState: new ShardHealingOrchestratorState { InFlightDonorShardIndices = [7] });
        MarkInFlight(h, donor: 7, survivor: 6);
        gate.WireInto(h.Services);
        var stampedAt = gate.Now;

        await h.Grain.RunHealingPassAsync();
        var deferredReport = await h.Grain.GetHealingReportAsync();
        var writesWhileDeferred = h.State.WriteCount;
        var trackedWhileDeferred = h.State.State.InFlightDonorShardIndices.ToArray();
        var stampWhileDeferred = h.Grain.FoldDeferredSinceForTests;

        gate.Now += gate.MaxDeferral;
        await h.Grain.RunHealingPassAsync();

        Assert.Multiple(() =>
        {
            Assert.That(deferredReport.Decision, Is.EqualTo(ShardHealingDecision.EstateLoadShedding));
            Assert.That(trackedWhileDeferred, Is.EqualTo(new[] { 7 }), "a deferred fold records no intent");
            Assert.That(writesWhileDeferred, Is.Zero, "a deferral is not flushed to the shedding storage");
            Assert.That(stampWhileDeferred, Is.EqualTo(stampedAt));

            Assert.That(h.State.State.LastDecision, Is.EqualTo(ShardHealingDecision.Admitted));
            Assert.That(h.State.State.InFlightDonorShardIndices, Has.Count.EqualTo(2), "the overdue fold is admitted");
            Assert.That(h.Grain.FoldDeferredSinceForTests, Is.Null);
            Assert.That(gate.AsksFor(EstateWorkKind.ShardHealingFold).Select(a => a.Decision),
                Is.EqualTo(new[] { EstateAdmissionDecision.Defer, EstateAdmissionDecision.Overdue }));
            Assert.That(gate.Asks[0].Targets, Does.Contain(ScriptedEstateLoadGate.GrainStateTarget));
            Assert.That(gate.ReleasedTickets, Has.Count.EqualTo(1));
        });
        await h.ConsolidationOf(7).Received(2).RunConsolidationPassAsync();
    }

    [Test]
    public async Task RunHealingPass_clears_a_fold_deferral_once_no_fold_is_owed()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var h = CreateGrain(physicalShardCount: 8, baseShardCount: 2);
        gate.WireInto(h.Services);

        await h.Grain.RunHealingPassAsync();
        var stampWhileDeferred = h.Grain.FoldDeferredSinceForTests;

        // The tree heals by other means: nothing is owed, so the stamp goes.
        h.SetMap(ShardMap.CreateDefault(64, 2));
        await h.Grain.RunHealingPassAsync();

        Assert.Multiple(() =>
        {
            Assert.That(stampWhileDeferred, Is.Not.Null);
            Assert.That(h.State.State.LastDecision, Is.EqualTo(ShardHealingDecision.NotOverSplit));
            Assert.That(h.Grain.FoldDeferredSinceForTests, Is.Null);
        });
    }
}
