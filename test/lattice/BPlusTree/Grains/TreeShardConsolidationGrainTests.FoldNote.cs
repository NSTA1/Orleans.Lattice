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

    /// <summary>
    /// Before the donor mirrors the first change of an open batch: a leaf of the survivor that opens after it would pass over it (issue #7131). The note of the last copy replaces this one, and a fold that is given up takes it back.
    /// The note of the last copy replaces this one, and a fold that is given up takes it back. A fold that is resumed while it copies writes it again: a coordinator of v10.6.0 that began it wrote none.
    /// </summary>
    [Test]
    public async Task A_fold_notes_itself_before_the_donor_opens_and_takes_the_note_back_when_it_is_given_up(
        [Values("", nameof(ShardConsolidationPhase.BeginShadowWrite), nameof(ShardConsolidationPhase.Drain))] string resumedIn, [Values] bool cancelled)
    {
        var h = resumedIn.Length > 0 ? CreateGrain(existingState: BoundInFlightState(Enum.Parse<ShardConsolidationPhase>(resumedIn)), leafEntries: DonorChain()) : CreateGrain(leafEntries: DonorChain());
        h.Registry.When(r => r.NoteFoldAsync(Arg.Any<string>(), 1, Arg.Any<int?>(), Arg.Any<bool>()))
            .Do(call => h.Log.Record(call[2] is null ? "note.Removed" : call[3] is true ? "note.Started" : "note.LastCopy"));

        await (resumedIn.Length == 0 ? h.Grain.StartAsync(0) : h.Grain.EnsureDrivenAsync());
        if (cancelled)
            await h.Grain.CancelAsync();
        await TickUntilIdleAsync(h);

        Assert.That(
            h.Log.Entries.Where(entry => entry.StartsWith("note.", StringComparison.Ordinal)).Distinct(),
            Is.EqualTo((resumedIn, cancelled) switch { ("", true) => new[] { "note.Started", "note.Removed" }, (_, true) => ["note.Removed"], _ => ["note.Started", "note.LastCopy"] }));
        if (!cancelled && resumedIn != nameof(ShardConsolidationPhase.Drain))
            Assert.That(h.Log.IndexOf("note.Started"), Is.LessThan(h.Log.IndexOf("donor.BeginSplit")));
    }

    /// <summary>The note's write fails once, or its registry is on a build that does not know it, as v10.6.0. The fold lands all the same.</summary>
    [Test]
    public async Task A_fold_lands_although_its_note_cannot_be_written([Values] bool isUnknown)
    {
        var h = CreateGrain(leafEntries: DonorChain());
        var failures = 0;
        h.Registry.NoteFoldAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<int?>(), Arg.Any<bool>()).Returns(_ =>
            isUnknown ? Task.FromException(ShardBulkLoadCompletionTests.MethodUnknown())
            : failures++ == 0 ? Task.FromException(new TimeoutException("no answer")) : Task.CompletedTask);

        if (isUnknown)
            await h.Grain.StartAsync(0);
        else
            Assert.ThrowsAsync<TimeoutException>(() => h.Grain.StartAsync(0));
        await TickUntilIdleAsync(h);

        AssertFoldLanded(h);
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
