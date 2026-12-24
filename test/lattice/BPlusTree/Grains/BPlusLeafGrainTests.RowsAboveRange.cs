using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// Issue #7040: a leaf [, m) that opened with the live rows "p" and "t", which an earlier
    /// division moved to its next leaf.
    /// </summary>
    private static async Task<DeferredWorkLeaf> LeafWithRowsAboveItsRangeAsync(bool bulkAppendPending = false, bool hasNext = true)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, Timers = [] };
        leaf.ShardRoot.GetSamplingStatusAsync().Returns(new ShardSamplingStatus { HasPendingBulkOperation = bulkAppendPending });
        await leaf.ActivateAsync();
        foreach (var key in new[] { "a", "c", "e" })
            await leaf.Grain.SetAsync(key, DeferredWorkValue("own"));
        foreach (var key in new[] { "p", "t" })
        {
            leaf.Grain.CacheForTest.StoreRow(key, new LwwValue<byte[]>
            {
                Value = DeferredWorkValue("old"),
                Timestamp = new HybridLogicalClock { WallClockTicks = 100 },
            });
        }

        leaf.State.State.HighKeyExclusive = "m";
        leaf.State.State.NextSibling = hasNext ? GrainId.Create("leaf", Guid.NewGuid().ToString("N")) : null;
        return leaf;
    }

    [Test]
    public async Task Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy(
        [Values] bool bulkAppendPending, [Values] bool hasNext)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync(bulkAppendPending, hasNext);

        var page = await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();

        var kept = bulkAppendPending || !hasNext;
        Assert.That(page.Entries.Select(e => e.Key), Is.EquivalentTo(kept ? new[] { "a", "c", "e", "p", "t" } : ["a", "c", "e"]));
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.EqualTo(kept));
    }

    /// <summary>
    /// The shard root waits for a leaf it has asked to divide or to read, so it must answer meanwhile.
    /// </summary>
    [Test]
    public async Task Leaf_asks_the_shard_only_about_rows_above_its_range_and_never_waits_for_its_turn()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        leaf.ShardRoot.ClearReceivedCalls();
        leaf.State.State.HighKeyExclusive = "z";
        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        await leaf.ShardRoot.DidNotReceive().GetSamplingStatusAsync();

        leaf.State.State.HighKeyExclusive = "m";
        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        await leaf.ShardRoot.Received(1).GetSamplingStatusAsync();
        Assert.That(typeof(IShardRootGrain).GetMethod(nameof(IShardRootGrain.GetSamplingStatusAsync))!
            .IsDefined(typeof(Orleans.Concurrency.AlwaysInterleaveAttribute), inherit: false), Is.True);
    }

    [Test]
    public async Task Rows_above_the_range_stay_when_the_shard_does_not_answer()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        leaf.ShardRoot.GetSamplingStatusAsync().Returns<ShardSamplingStatus>(_ => throw new TimeoutException("no answer"));

        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();

        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.True);
    }

    /// <summary>The division that was open when the leaf's silo stopped moves [c, m) and nothing above it.</summary>
    [Test]
    public async Task Resumed_division_sends_no_row_above_the_range_it_had_before([Values] bool bulkAppendPending, [Values] bool shardAnswers)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync(bulkAppendPending);
        if (!shardAnswers)
            leaf.ShardRoot.GetSamplingStatusAsync().Returns<ShardSamplingStatus>(_ => throw new TimeoutException("no answer"));
        var sent = new List<string>();
        leaf.Sibling.MergeEntriesAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(rows => sent.AddRange(rows.Keys))).Returns(Task.CompletedTask);
        var row = leaf.State.State;
        row.SplitKey = "c";
        row.SplitSiblingId = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        row.OldNextSibling = row.NextSibling;
        row.SplitInFlight = true;

        var division = await leaf.Grain.CompleteRequestedDivisionAsync();

        Assert.That(division?.PromotedKey, Is.EqualTo("c"), "precondition: the division was resumed");
        Assert.That(sent, Is.EquivalentTo(new[] { "c", "e" }));
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.EqualTo(bulkAppendPending || !shardAnswers), "a bulk append still hands its rows over itself");
    }

    [Test]
    public async Task Leaf_that_takes_over_an_empty_neighbour_does_not_bring_back_what_was_deleted_there([Values] bool bulkAppendPending)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync(bulkAppendPending);

        var outcome = await leaf.Grain.TryUnlinkSuccessorAsync(leaf.State.State.NextSibling!.Value, newNext: null, absorbHighKeyExclusive: null);

        Assert.That(outcome, Is.EqualTo(bulkAppendPending ? LeafUnlinkOutcome.DeclinedReclaimPending : LeafUnlinkOutcome.Unlinked));
        Assert.That(leaf.State.State.HighKeyExclusive, Is.EqualTo(bulkAppendPending ? "m" : null));
        Assert.That(await leaf.Grain.CountAsync("m", null), Is.EqualTo(bulkAppendPending ? 2 : 0));
    }
}