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
        var ex = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetAsync("k"));
        sw.Stop();

        Assert.That(ex!.Message, Does.Contain(nameof(LatticeOptions.LeafReplayBarrierWaitBudget)));
        Assert.That(ex.SaturationSource, Is.EqualTo(LatticeSaturationSource.ReplayPermitAdmission));
        Assert.That(ex.InnerException, Is.TypeOf<TimeoutException>(), "the budget's deadline is kept, never surfaced bare (#6865)");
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
        Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetAsync("k"));
        Assert.That(leaf.Grain.ReplayBarrierForTest, Is.SameAs(original),
            "a replay pending for less than the abandon multiple must not be disarmed");
        Assert.That(leaf.Grain.IsReplayPending, Is.True);

        // Let the replay age past the abandon multiple; the next expiry abandons it.
        await Task.Delay(WaitBudgetForTest * BPlusLeafGrain.ReplayBarrierAbandonMultiple);
        var ex = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetAsync("k"));
        Assert.That(ex!.Message, Does.Contain("abandoned"));

        // The next request re-arms a fresh replay rather than inheriting the parked one.
        Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetAsync("k"));
        Assert.That(leaf.Grain.ReplayBarrierForTest, Is.Not.Null.And.Not.SameAs(original),
            "the request after an abandonment must arm a new replay");
    }

    [Test]
    public async Task SetAsync_on_wedged_replay_is_refused_as_not_applied_within_wait_budget()
    {
        // Issue #6865: a point write awaits the barrier before it applies or stages
        // anything, so its expiry is a refused-before-work refusal, not a bare timeout.
        using var leaf = new WedgedReplayLeaf(
            honoursCancellation: true,
            configureOptions: o => o.LeafReplayBarrierWaitBudget = WaitBudgetForTest);
        await leaf.ActivateAndParkAsync();

        var ex = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.SetAsync("k", [1]));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.SaturationSource, Is.EqualTo(LatticeSaturationSource.ReplayPermitAdmission));
            Assert.That(ex.InnerException, Is.TypeOf<TimeoutException>());
            Assert.That(ex.WriteOutcomeUnknown, Is.False, "nothing was applied before the barrier");
            Assert.That(ex.Message, Does.Contain(nameof(LatticeOptions.LeafReplayBarrierWaitBudget)));
        });
    }

    private static readonly Dictionary<string, Func<BPlusLeafGrain, Task>> PointOperations = new()
    {
        ["get"] = leaf => leaf.GetAsync("k"),
        ["get with version"] = leaf => leaf.GetWithVersionAsync("k"),
        ["exists"] = leaf => leaf.ExistsAsync("k"),
        ["get many"] = leaf => leaf.GetManyAsync(["k"]),
        ["get raw entries"] = leaf => leaf.GetRawEntriesAsync(["k"]),
        ["refresh of the read cache"] = leaf => leaf.GetCacheRefreshAsync(default),
        ["set"] = leaf => leaf.SetAsync("k", [1]),
        ["set with expiry"] = leaf => leaf.SetAsync("k", [1], DateTime.UtcNow.AddHours(1).Ticks),
        ["set, stamped"] = leaf => leaf.SetStampedAsync("k", [1], 0, default),
        ["get or set"] = leaf => leaf.GetOrSetAsync("k", [1]),
        ["set if version"] = leaf => leaf.SetIfVersionAsync("k", [1], default),
        ["delete"] = leaf => leaf.DeleteAsync("k"),
        ["counter"] = leaf => leaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.PnCounter, []),
        ["counters"] = leaf => leaf.ApplyCrdtDeltaManyAsync([new("k", [])], LatticeMergeMode.PnCounter),
    };

    /// <summary>
    /// Issue #7015: the shard root serves most calls one at a time, so an operation that waits for a
    /// closed leaf holds up the other leaves. One wait is enough to know that the leaf takes long.
    /// </summary>
    [TestCaseSource(nameof(PointOperationNames))]
    public async Task Point_operation_after_one_that_waited_is_refused_without_waiting(string operation)
    {
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = WaitBudgetForTest);
        await leaf.ActivateAndParkAsync();
        var replay = leaf.Grain.ReplayBarrierForTest;
        var waited = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await PointOperations[operation](leaf.Grain));

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await PointOperations[operation](leaf.Grain));

        Assert.Multiple(() =>
        {
            Assert.That(waited!.InnerException, Is.TypeOf<TimeoutException>(), "the first one waits its whole budget");
            Assert.That(refused!.InnerException, Is.Null, "the second one does not");
            Assert.That(ShardRootGrain.IsRetriedStorageFault(refused), Is.False, "the shard root does not repeat it");
            Assert.That(ShardActivationRetry.IsRetryableSaturation(refused), Is.True, "a caller may, after a pause");
            Assert.That(leaf.Grain.ReplayBarrierForTest, Is.SameAs(replay), "the leaf goes on opening");
        });
    }

    private static IEnumerable<string> PointOperationNames => PointOperations.Keys;

    [Test]
    public async Task Step_of_a_shard_move_still_waits_after_another_operation_waited()
    {
        // Its coordinator gives up after a few attempts, so it needs the time a wait gives it.
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = WaitBudgetForTest);
        await leaf.ActivateAndParkAsync();
        Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetAsync("k"));

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetClockAsync());

        Assert.That(refused!.InnerException, Is.TypeOf<TimeoutException>());
    }
}
