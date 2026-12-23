using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6991: a scan page's version tells a scan whether the shard still keeps the slots it kept
/// when it filled an earlier page.
/// </summary>
public partial class ShardRootGrainConsistentScanTests
{
    [Test]
    public async Task Every_scan_page_carries_the_same_version_while_no_slot_moves()
    {
        var h = CreateHarness(leafKeys: KeysWithSlots(3));

        var versions = await PageVersionsAsync(h);

        Assert.That(versions, Has.Length.EqualTo(4));
        Assert.That(versions[0], Is.Not.Null);
        Assert.That(versions, Is.All.EqualTo(versions[0]));
        Assert.That((await PageVersionsAsync(CreateHarness(leafKeys: KeysWithSlots(3))))[0], Is.Not.EqualTo(versions[0]), "another activation");
    }

    [Test]
    public async Task A_shard_that_records_or_takes_back_moved_slots_gives_a_new_version()
    {
        var h = CreateHarness(leafKeys: KeysWithSlots(3));
        var first = (await PageVersionsAsync(h))[0];

        await h.Grain.FenceMovedSlotsAsync([1], [2], VirtualShardCount);
        var fenced = (await PageVersionsAsync(h))[0];
        await h.Grain.ReclaimSlotsAsync([1], VirtualShardCount);
        var reclaimed = (await PageVersionsAsync(h))[0];

        Assert.That(new[] { first, fenced, reclaimed }, Is.Unique.And.None.Null);
    }

    [TestCase(nameof(ShardSplitPhase.BeginShadowWrite), true)]
    [TestCase(nameof(ShardSplitPhase.Drain), true)]
    [TestCase(nameof(ShardSplitPhase.Swap), false)]
    [TestCase(nameof(ShardSplitPhase.Reject), false)]
    public async Task A_shard_that_may_lose_its_slots_at_any_moment_gives_no_version(string phase, bool hasVersion)
    {
        var h = CreateHarness(leafKeys: KeysWithSlots(3), splitInProgress: Migration(Enum.Parse<ShardSplitPhase>(phase)));

        Assert.That(await PageVersionsAsync(h), hasVersion ? Is.All.Not.Null : Is.All.Null);
    }

    [Test]
    public async Task A_seal_that_failed_half_way_gives_no_version_until_the_migration_ends()
    {
        var h = CreateHarness(leafKeys: KeysWithSlots(3), splitInProgress: Migration(ShardSplitPhase.Drain));
        h.State.ThrowOnWrite = new InvalidOperationException("storage");
        Assert.CatchAsync(() => h.Grain.SealMovedSlotsAndEnterRejectAsync([1], VirtualShardCount));
        h.State.ThrowOnWrite = null;
        h.State.State.SplitInProgress = Migration(ShardSplitPhase.Drain);

        Assert.That(await PageVersionsAsync(h), Is.All.Null);

        h.State.State.SplitInProgress = null;
        Assert.That(await PageVersionsAsync(h), Is.All.Not.Null);
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task A_page_filled_across_a_change_of_the_kept_slots_has_no_version(bool freezes)
    {
        var h = CreateHarness(leafKeys: KeysWithSlots(3));
        var leafAnswer = new TaskCompletionSource<List<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        h.Leaf.GetKeysAsync(Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>()).Returns(leafAnswer.Task);

        var page = h.Grain.GetSortedKeysBatchAsync(null, null, 100);
        Assert.That(page.IsCompleted, Is.False, "PRECONDITION: the page waits for the leaf");
        if (freezes)
            h.State.State.SplitInProgress = Migration(ShardSplitPhase.Reject);
        else
            await h.Grain.FenceMovedSlotsAsync([1], [2], VirtualShardCount);
        leafAnswer.SetResult(KeysWithSlots(3));

        Assert.That((await page).KeptSlotsVersion, Is.Null);
    }

    private static ShardSplitInProgress Migration(ShardSplitPhase phase) => new()
    {
        Phase = phase, ShadowTargetShardIndex = 1, MovedSlots = [1], VirtualShardCount = VirtualShardCount,
    };

    private static async Task<long?[]> PageVersionsAsync(Harness h) =>
    [
        (await h.Grain.GetSortedKeysBatchAsync(null, null, 100)).KeptSlotsVersion,
        (await h.Grain.GetSortedKeysBatchReverseAsync(null, null, 100)).KeptSlotsVersion,
        (await h.Grain.GetSortedEntriesBatchAsync(null, null, 100)).KeptSlotsVersion,
        (await h.Grain.GetSortedEntriesBatchReverseAsync(null, null, 100)).KeptSlotsVersion,
    ];
}
