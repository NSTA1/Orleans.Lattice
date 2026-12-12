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

        await Task.Delay(budget);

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

        await Task.Delay(WaitBudgetForTest * BPlusLeafGrain.ReplayBarrierAbandonMultiple);
        var refusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        Assert.That(refusal!.Message, Does.Contain("abandoned"));

        Assert.ThrowsAsync<LatticeSaturatedException>(async () => await leaf.Grain.GetEntriesAsync());
        Assert.That(leaf.Grain.ReplayBarrierForTest, Is.Not.Null.And.Not.SameAs(original),
            "the range read after an abandonment must arm a new replay");
    }
}
