using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

// Issue 6878: an idle shard root rewrote its whole state row every flush window
// because each internal registry or maintenance read bumped a visit count. The
// live host showed every rewrite differed only in LeafAccessModel.Visits, with
// the ranked leaves unchanged. These tests drive the captured flush-timer
// callback directly, so no wall clock is involved.
public sealed partial class ShardRootGrainLeafAccessResilienceTests
{
    private static LeafAccessModelSnapshot Snapshot(params (GrainId Leaf, long Visits)[] entries) => new()
    {
        Leaves = entries.Select(e => e.Leaf.ToString()).ToList(),
        Visits = entries.Select(e => e.Visits).ToList(),
    };

    [Test]
    public async Task Flush_ticks_do_not_rewrite_the_state_row_when_reads_only_bump_an_unchanged_ranking()
    {
        var harness = CreateGrain();
        harness.State.State.LeafAccessModel = Snapshot((harness.LeafId, 1_000_000L));

        await harness.Grain.GetAsync("k-prime");
        var tick = CapturedTimerCallback(harness.TimerRegistry);
        for (var i = 0; i < 10; i++)
        {
            await harness.Grain.GetAsync($"k-{i}");
            await tick(CancellationToken.None);
        }

        Assert.That(harness.State.WriteCount, Is.Zero,
            "visit counts that do not move the pre-warm leaf set are not worth a whole-row rewrite");

        await ((IGrainBase)harness.Grain).OnDeactivateAsync(default, default);

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.WriteCount, Is.EqualTo(1),
                "clean deactivation still banks the accumulated counts once");
            Assert.That(harness.State.State.LeafAccessModel!.Visits, Is.EqualTo(new[] { 1_000_011L }));
        });
    }

    [Test]
    public async Task A_flush_tick_persists_the_model_once_the_observation_total_doubles()
    {
        var harness = CreateGrain();
        harness.State.State.LeafAccessModel = Snapshot((harness.LeafId, 4L));

        for (var i = 0; i < 3; i++) await harness.Grain.GetAsync($"k-{i}");
        var tick = CapturedTimerCallback(harness.TimerRegistry);
        await tick(CancellationToken.None);
        var writesBelowDoubling = harness.State.WriteCount;

        await harness.Grain.GetAsync("k-doubling");
        await tick(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(writesBelowDoubling, Is.Zero, "7 observations against a durable 4 is not yet material");
            Assert.That(harness.State.WriteCount, Is.EqualTo(1), "8 against a durable 4 is a doubling and is persisted");
            Assert.That(harness.State.State.LeafAccessModel!.Visits, Is.EqualTo(new[] { 8L }));
        });
    }

    [Test]
    public async Task A_flush_tick_persists_the_model_when_the_pre_warm_leaf_set_changes()
    {
        var harness = CreateGrain(preWarmCount: 1);
        var otherLeaf = GrainId.Create("leaf", "prewarm-resilience-leaf-other");
        harness.State.State.LeafAccessModel = Snapshot((otherLeaf, 100L), (harness.LeafId, 50L));

        for (var i = 0; i < 49; i++) await harness.Grain.GetAsync($"k-{i}");
        var tick = CapturedTimerCallback(harness.TimerRegistry);
        await tick(CancellationToken.None);
        var writesWhileOtherLeafLeads = harness.State.WriteCount;

        // Two more reads put the routed leaf at 101 visits, ahead of the other
        // leaf's 100, so the top-1 pre-warm set changes.
        await harness.Grain.GetAsync("k-overtake-0");
        await harness.Grain.GetAsync("k-overtake-1");
        await tick(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(writesWhileOtherLeafLeads, Is.Zero);
            Assert.That(harness.State.WriteCount, Is.EqualTo(1),
                "a change in the leaves a pre-warm would prime is material and is persisted");
            Assert.That(harness.State.State.LeafAccessModel!.Leaves[0], Is.EqualTo(harness.LeafId.ToString()));
        });
    }
}
