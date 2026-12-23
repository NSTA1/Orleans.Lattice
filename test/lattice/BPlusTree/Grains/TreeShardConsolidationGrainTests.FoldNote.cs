using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The fold notes itself on the shard map before its last copy, so that a leaf of the survivor
/// which reactivates before the map changes keeps the copied rows (issue #6978).
/// </summary>
public partial class TreeShardConsolidationGrainTests
{
    [Test]
    public async Task Swap_notes_the_fold_on_the_physical_tree_before_it_freezes_the_donor()
    {
        var h = CreateGrain(existingState: BoundInFlightState(ShardConsolidationPhase.Swap));
        h.Registry.NoteFoldAsync(TreeId, 1, 0).Returns(_ =>
        {
            h.Log.Record("registry.NoteFold");
            return Task.CompletedTask;
        });

        await h.Grain.SwapAsync();

        Assert.That(
            h.Log.Entries.Where(entry => entry is "registry.NoteFold" or "donor.EnterReject" or "registry.ReassignSlots"),
            Is.EqualTo(new[] { "registry.NoteFold", "donor.EnterReject", "registry.ReassignSlots" }));
    }

    [Test]
    public async Task Swap_goes_on_when_the_registry_is_on_a_build_without_the_note()
    {
        var h = CreateGrain(existingState: BoundInFlightState(ShardConsolidationPhase.Swap));
        h.Registry.NoteFoldAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<int?>())
            .ThrowsAsync(new TypeLoadException("Unable to resolve type alias \"inv\"."));

        await h.Grain.SwapAsync();

        Assert.That(h.Log.Entries, Does.Contain("registry.ReassignSlots"));
    }

    [Test]
    public async Task A_fold_abandoned_at_the_swap_removes_its_note_before_it_retires()
    {
        var h = CreateGrain(existingState: BoundInFlightState(ShardConsolidationPhase.Swap));
        h.Registry.ReassignSlotsAsync(TreeId, Arg.Any<int[]>(), Arg.Any<int>(), Arg.Any<ShardMap>(), TreeId)
            .Returns(Task.FromResult<ShardMap?>(null));
        var inProgress = false;
        h.Registry.NoteFoldAsync(TreeId, 1, null).Returns(_ =>
        {
            inProgress = h.State.State.InProgress;
            return Task.CompletedTask;
        });

        await h.Grain.SwapAsync();

        Assert.Multiple(() =>
        {
            Assert.That(inProgress, Is.True, "a crash between the two must repeat both");
            Assert.That(h.State.State.InProgress, Is.False);
        });
    }
}
