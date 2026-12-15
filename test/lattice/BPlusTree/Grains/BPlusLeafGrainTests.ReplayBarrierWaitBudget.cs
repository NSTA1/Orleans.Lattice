using System.Diagnostics;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6447: a request waiting on a replay that never completes is bounded by
/// <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/>, and a replay pending for
/// longer than <see cref="BPlusLeafGrain.ReplayBarrierAbandonMultiple"/> budgets is
/// abandoned so the next request re-arms a fresh one instead of the activation
/// wedging for its whole lifetime.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly TimeSpan WaitBudgetForTest = TimeSpan.FromMilliseconds(200);

    [TestCase(true)]
    [TestCase(false)]
    public async Task GetAsync_on_wedged_replay_times_out_within_wait_budget(bool honoursCancellation)
    {
        using var leaf = new WedgedReplayLeaf(
            honoursCancellation,
            configureOptions: o => o.LeafReplayBarrierWaitBudget = WaitBudgetForTest);
        await leaf.ActivateAndParkAsync();

        var sw = Stopwatch.StartNew();
        var ex = Assert.ThrowsAsync<TimeoutException>(async () => await leaf.Grain.GetAsync("k"));
        sw.Stop();

        Assert.That(ex!.Message, Does.Contain(nameof(LatticeOptions.LeafReplayBarrierWaitBudget)));
        Assert.That(sw.Elapsed, Is.LessThan(TimeSpan.FromSeconds(10)),
            "the wait must be bounded by the budget, not by the activation lifetime");
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task Wedged_replay_keeps_its_barrier_until_abandon_multiple_then_is_rearmed(bool honoursCancellation)
    {
        using var leaf = new WedgedReplayLeaf(
            honoursCancellation,
            configureOptions: o => o.LeafReplayBarrierWaitBudget = WaitBudgetForTest);
        await leaf.ActivateAndParkAsync();
        var original = leaf.Grain.ReplayBarrierForTest;

        // Pending for about one budget: below the abandon multiple, so the replay
        // keeps its barrier and its gate position.
        Assert.ThrowsAsync<TimeoutException>(async () => await leaf.Grain.GetAsync("k"));
        Assert.That(leaf.Grain.ReplayBarrierForTest, Is.SameAs(original),
            "a replay pending for less than the abandon multiple must not be disarmed");
        Assert.That(leaf.Grain.IsReplayPending, Is.True);

        // Let the replay age past the abandon multiple; the next expiry abandons it.
        await Task.Delay(WaitBudgetForTest * BPlusLeafGrain.ReplayBarrierAbandonMultiple);
        var ex = Assert.ThrowsAsync<TimeoutException>(async () => await leaf.Grain.GetAsync("k"));
        Assert.That(ex!.Message, Does.Contain("abandoned"));

        // The next request re-arms a fresh replay rather than inheriting the parked one.
        Assert.ThrowsAsync<TimeoutException>(async () => await leaf.Grain.GetAsync("k"));
        Assert.That(leaf.Grain.ReplayBarrierForTest, Is.Not.Null.And.Not.SameAs(original),
            "the request after an abandonment must arm a new replay");
    }
}
