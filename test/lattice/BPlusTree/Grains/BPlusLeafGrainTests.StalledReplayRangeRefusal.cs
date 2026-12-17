using System.Diagnostics;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    // Issue #6691: a cold leaf whose WAL replay was ADMITTED but is stalled (a
    // slice read failing at its deadline under storage back-pressure) must not
    // hold a range read's leaf turn for a whole wait budget on every visit. The
    // walk crosses cold leaves in sequence and its retry layers repeat it, so the
    // inline waits outlived the client's deadline with no page returned.

    [Test]
    public async Task Range_read_on_an_admitted_replay_stalled_past_the_budget_is_refused_fast()
    {
        var budget = TimeSpan.FromSeconds(3);
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = budget);
        await leaf.ActivateAndParkAsync();
        var replay = leaf.Grain.ReplayBarrierForTest;

        await WaitPastThresholdAsync(budget);

        var sw = Stopwatch.StartNew();
        var refusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        sw.Stop();

        Assert.Multiple(() =>
        {
            Assert.That(refusal!.SaturationSource, Is.EqualTo(LatticeSaturationSource.ReplayPermitAdmission));
            Assert.That(sw.Elapsed, Is.LessThan(budget / 2),
                "a replay already pending for a whole budget must not be waited out again inline");
            Assert.That(leaf.Grain.ReplayBarrierForTest, Is.SameAs(replay),
                "below the abandon multiple the refusal keeps the running replay armed");
        });
    }

    [Test]
    public async Task Range_read_whose_wait_budget_expires_is_refused_as_retryable_saturation()
    {
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = WaitBudgetForTest);
        await leaf.ActivateAndParkAsync();

        var refusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());

        Assert.That(refusal!.SaturationSource, Is.EqualTo(LatticeSaturationSource.ReplayPermitAdmission));
        Assert.That(ShardActivationRetry.IsRetryableSaturation(refusal), Is.True);
        Assert.That(leaf.Grain.IsReplayPending, Is.True);
    }

    [Test]
    public async Task Range_reads_alone_still_abandon_a_replay_stalled_past_the_abandon_multiple()
    {
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = WaitBudgetForTest);
        await leaf.ActivateAndParkAsync();
        var original = leaf.Grain.ReplayBarrierForTest;

        await WaitPastThresholdAsync(WaitBudgetForTest * BPlusLeafGrain.ReplayBarrierAbandonMultiple);
        var refusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        Assert.That(refusal!.Message, Does.Contain("abandoned"));

        Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        Assert.That(leaf.Grain.ReplayBarrierForTest, Is.Not.Null.And.Not.SameAs(original),
            "the range read after an abandonment must arm a new replay");
    }

    // Issue #6718: a ranged count walks cold leaves exactly as a scan does, so it
    // takes the same fast, retryable refusal. A count of the empty dead-letter
    // range otherwise waited a whole budget at each cold leaf and outlived the
    // caller's response timeout.

    // The grain compares Stopwatch time since arming against its thresholds, and
    // Task.Delay can return a hair before the requested span on that clock (run
    // 49028406862 measured 799.6 ms after an 800 ms delay). Wait on the Stopwatch
    // itself, plus a margin, so a wait meant to cross a threshold always does.
    // The replay was armed before the wait starts, so this is a lower bound.
    private static readonly TimeSpan BoundaryMargin = TimeSpan.FromMilliseconds(50);

    private static async Task WaitPastThresholdAsync(TimeSpan threshold)
    {
        var target = threshold + BoundaryMargin;
        var sw = Stopwatch.StartNew();
        await Task.Delay(target);
        while (sw.Elapsed < target)
            await Task.Delay(TimeSpan.FromMilliseconds(5));
    }

    [Test]
    public async Task Range_count_on_an_admitted_replay_stalled_past_the_budget_is_refused_fast()
    {
        var budget = TimeSpan.FromSeconds(3);
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = budget);
        await leaf.ActivateAndParkAsync();

        await WaitPastThresholdAsync(budget);

        var sw = Stopwatch.StartNew();
        var refusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.CountAsync("a", "z"));
        sw.Stop();

        Assert.Multiple(() =>
        {
            Assert.That(refusal!.SaturationSource, Is.EqualTo(LatticeSaturationSource.ReplayPermitAdmission));
            Assert.That(sw.Elapsed, Is.LessThan(budget / 2),
                "a count must not wait out a replay already pending for a whole budget");
        });
    }

    [Test]
    public async Task Range_count_whose_wait_budget_expires_is_refused_as_retryable_saturation()
    {
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = WaitBudgetForTest);
        await leaf.ActivateAndParkAsync();

        var refusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.CountAndNextSiblingAsync(null, null))
            ?? throw new InvalidOperationException("The refusal was not captured.");

        Assert.That(ShardActivationRetry.IsRetryableSaturation(refusal), Is.True,
            "the shard count fan-out retries only this refusal; a timeout fails the whole count");
        Assert.That(leaf.Grain.IsReplayPending, Is.True);
    }

    // Issue #6695: after a silo loss a replay admitted against activations on the
    // dead silo stays pending, and the membership edges leaf refused every
    // authorized request's group walk until the abandon multiple. The replay is
    // abandoned at its second stalled refusal instead, so the next read re-arms it
    // against the surviving activations.
    [Test]
    public async Task Second_stalled_range_refusal_of_the_same_replay_abandons_it_below_the_abandon_multiple()
    {
        var budget = TimeSpan.FromSeconds(3);
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = budget);
        await leaf.ActivateAndParkAsync();
        var original = leaf.Grain.ReplayBarrierForTest;

        await WaitPastThresholdAsync(budget);

        var first = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        Assert.That(first!.Message, Does.Contain("still running"));
        Assert.That(leaf.Grain.ReplayBarrierForTest, Is.SameAs(original));

        var second = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        Assert.Multiple(() =>
        {
            Assert.That(second!.Message, Does.Contain("abandoned"),
                "a replay already refused once as stalled must not keep refusing range reads");
            Assert.That(ShardActivationRetry.IsRetryableSaturation(second), Is.True);
            Assert.That(leaf.Grain.ReplayBarrierForTest, Is.Null);
        });

        Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        Assert.That(leaf.Grain.ReplayBarrierForTest, Is.Not.Null.And.Not.SameAs(original),
            "the range read after the abandonment must arm a new replay");
    }

    // Issue #6691 recurrence (Explorer Journeys run 49019818981): the read that
    // re-armed an abandoned replay waited a whole fresh budget on it, and each
    // ShardActivationRetry attempt of the walk repeated that, so the cursor call
    // outlived its 30 s grain timeout with no page.
    [Test]
    public async Task Range_read_that_rearms_an_abandoned_replay_is_refused_fast_rather_than_waiting_a_fresh_budget()
    {
        var budget = TimeSpan.FromSeconds(3);
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = budget);
        await leaf.ActivateAndParkAsync();
        var original = leaf.Grain.ReplayBarrierForTest;

        await WaitPastThresholdAsync(budget);
        Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        var abandon = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        Assert.That(abandon!.Message, Does.Contain("abandoned"));

        var sw = Stopwatch.StartNew();
        var refusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        sw.Stop();

        Assert.Multiple(() =>
        {
            Assert.That(sw.Elapsed, Is.LessThan(budget / 2),
                "a re-armed replay must not be waited out for another whole budget by a range read");
            Assert.That(ShardActivationRetry.IsRetryableSaturation(refusal!), Is.True);
            Assert.That(leaf.Grain.ReplayBarrierForTest, Is.Not.Null.And.Not.SameAs(original),
                "the refusal must still re-arm the replay so it can complete in the background");
        });
    }

    [Test]
    public async Task Point_read_still_waits_on_a_rearmed_replay()
    {
        var budget = TimeSpan.FromSeconds(3);
        using var leaf = new WedgedReplayLeaf(configureOptions: o => o.LeafReplayBarrierWaitBudget = budget);
        await leaf.ActivateAndParkAsync();

        await WaitPastThresholdAsync(budget);
        Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());

        var sw = Stopwatch.StartNew();
        var pointRefusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetAsync("k"));
        sw.Stop();

        Assert.That(pointRefusal!.InnerException, Is.TypeOf<TimeoutException>(),
            "the point read's single bounded wait expires with the budget's deadline inside (#6865)");
        Assert.That(sw.Elapsed, Is.GreaterThanOrEqualTo(budget - TimeSpan.FromMilliseconds(200)),
            "only range reads refuse a re-armed replay fast; a point read keeps its single bounded wait");
    }
}
