using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6981: a fold given up before the flip seals the folding slots on the survivor, which
/// keeps the rows already copied to it.
/// </summary>
public partial class TreeShardConsolidationGrainTests
{
    [Test]
    public async Task A_cancelled_fold_seals_the_slots_the_map_does_not_give_to_the_survivor()
    {
        // Slot 3 was handed to the survivor and slot 5 to a third shard in the meantime.
        var map = ShardMap.CreateDefault(VirtualShardCount, 2);
        map.Slots[3] = 0;
        map.Slots[5] = 7;
        var h = CreateGrain(existingState: InFlightState(ShardConsolidationPhase.Drain));
        h.PersistedMap = map;

        await h.Grain.AbandonAsync();

        await h.Survivor.Received(1).FenceMovedSlotsAsync(
            Arg.Is<int[]>(slots => slots.SequenceEqual(new[] { 1, 5, 7, 9, 11, 13, 15 })),
            Arg.Is<int[]>(owners => owners.SequenceEqual(new[] { 1, 7, 1, 1, 1, 1, 1 })),
            VirtualShardCount);
        Assert.That(h.Log.Entries, Is.EqualTo(new[] { "survivor.Seal", "donor.AbortSplit" }));
        Assert.That(h.State.State.InProgress, Is.False);
    }

    [Test]
    public void A_fold_whose_survivor_cannot_be_sealed_is_not_given_up_yet()
    {
        var h = CreateGrain(existingState: InFlightState(ShardConsolidationPhase.Drain));
        h.Survivor.FenceMovedSlotsAsync(Arg.Any<int[]>(), Arg.Any<int[]>(), Arg.Any<int>()).ThrowsAsync(new TimeoutException());

        Assert.ThrowsAsync<TimeoutException>(h.Grain.AbandonAsync);

        Assert.That(h.Log.Entries, Does.Not.Contain("donor.AbortSplit"));
        Assert.That(h.State.State.InProgress, Is.True);
    }
}
