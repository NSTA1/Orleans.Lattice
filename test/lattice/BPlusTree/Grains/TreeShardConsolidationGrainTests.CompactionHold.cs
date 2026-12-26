using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6974, coordinator side: the fold keeps compaction off the survivor before it freezes
/// the donor, and again in every later step, which an older build may not have done.
/// </summary>
public partial class TreeShardConsolidationGrainTests
{
    [Test]
    public async Task Every_step_from_the_swap_on_keeps_compaction_off_the_survivor(
        [Values("swap", "reject", "finalise")] string step)
    {
        var phase = step switch
        {
            "swap" => ShardConsolidationPhase.Swap,
            "reject" => ShardConsolidationPhase.Reject,
            _ => ShardConsolidationPhase.Complete,
        };
        var h = CreateGrain(existingState: InFlightState(phase));
        var compaction = h.Factory.GetGrain<ITombstoneCompactionGrain>(TreeId);
        compaction.HoldReceivingShardAsync(TreeId, 0, 1).Returns(_ =>
        {
            h.Log.Record("hold");
            return Task.CompletedTask;
        });

        await (step switch
        {
            "swap" => h.Grain.SwapAsync(),
            "reject" => h.Grain.EnterRejectAsync(),
            _ => h.Grain.FinaliseAsync(),
        });

        Assert.That(h.Log.Entries, Does.Contain("hold"));
        Assert.That(h.Log.Entries[0], Is.EqualTo("hold"), "before the step does anything else");
    }

    [Test]
    public async Task A_fold_goes_on_without_a_compaction_grain_that_knows_the_hold_and_stops_before_the_freeze_on_any_other_failure(
        [Values] bool unknown)
    {
        var h = CreateGrain(existingState: InFlightState(ShardConsolidationPhase.Swap));
        Exception fault = unknown
            ? new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " 'x'")
            : new TimeoutException();
        h.Factory.GetGrain<ITombstoneCompactionGrain>(TreeId)
            .HoldReceivingShardAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<int>()).ThrowsAsync(fault);

        if (unknown)
        {
            await h.Grain.SwapAsync();
        }
        else
        {
            Assert.ThrowsAsync<TimeoutException>(h.Grain.SwapAsync);
        }

        Assert.That(h.Log.Entries, unknown ? Does.Contain("registry.ReassignSlots") : Is.Empty);
    }
}
