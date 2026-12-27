using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// v10.6.0 could divide a leaf twice at once, and the leaf then ended above where its next leaf begins (issue #7087).
/// It holds rows of the keys between once it has opened, and they hide the next leaf's keys from a scan. So it asks
/// that leaf where it begins before it answers one.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const string Claimed = "x";
    private const string NextFrom = "m";

    /// <summary>A leaf [, x) that holds two keys of its own and "p" and "t", whose next leaf answers <paramref name="next"/>. It is not open.</summary>
    private static async Task<DeferredWorkLeaf> OverlappingLeafAsync(LeafKeyRange next)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, Timers = [] };
        leaf.ShardRoot.GetSamplingStatusAsync().Returns(new ShardSamplingStatus());
        leaf.Sibling.GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { KeyRange = next });
        await leaf.ActivateAsync();
        foreach (var key in new[] { "a", "c", "p", "t" })
            await leaf.Grain.SetAsync(key, DeferredWorkValue(key));
        leaf.Crash();
        leaf.EditRow(row =>
        {
            row.HighKeyExclusive = row.SplitKey = Claimed;
            row.NextSibling = row.SplitSiblingId = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        });
        return leaf;
    }

    /// <summary>The next leaf is the first division's, or the second one's, whose range begins above its end.</summary>
    private static LeafKeyRange BeginsAtNext(bool secondIsStillThere) => secondIsStillThere
        ? new() { LowKeyInclusive = Claimed, HighKeyExclusive = NextFrom }
        : new() { LowKeyInclusive = NextFrom };

    private static string[] KeysStored(DeferredWorkLeaf leaf)
    {
        var keys = new List<string>();
        foreach (var row in leaf.Stored!.EnumerateRows())
            keys.Add(row.Key);
        return [.. keys];
    }

    private static async Task<string[]> KeysReadAsync(DeferredWorkLeaf leaf, string read) => read switch
    {
        "keys" => [.. await leaf.Grain.GetKeysAsync()],
        "copy" => [.. (await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync()).Entries.Select(static entry => entry.Key).Order(StringComparer.Ordinal)],
        "delta" => [.. (await leaf.Grain.GetDeltaSinceAsync(new VersionVector())).Entries.Keys.Order(StringComparer.Ordinal)],
        "count" => new string[await leaf.Grain.CountAsync()],
        "statistics" => new string[(await leaf.Grain.GetStatsAsync()).LiveKeys],
        _ => [.. (await leaf.Grain.GetEntriesAsync()).Select(static entry => entry.Key)],
    };

    [Test]
    public async Task A_leaf_that_claims_keys_of_its_next_leaf_ends_where_that_begins_and_keeps_its_rows_of_them_unseen(
        [Values] bool secondIsStillThere, [Values("keys", "entries", "copy", "delta", "count", "statistics")] string read)
    {
        var leaf = await OverlappingLeafAsync(BeginsAtNext(secondIsStillThere));

        for (var opening = 1; opening <= 3; opening++)
        {
            await leaf.ActivateAsync();
            Assert.That(await KeysReadAsync(leaf, read), read is "count" or "statistics" ? Has.Length.EqualTo(2) : Is.EqualTo(new[] { "a", "c" }), $"opening {opening}");
            Assert.That(leaf.Row.HighKeyExclusive, Is.EqualTo(NextFrom));
            await leaf.Grain.SetAsync("a", DeferredWorkValue($"{opening}"));
            await leaf.Grain.CaptureSnapshotAsync();
            Assert.That(KeysStored(leaf), Is.EqualTo(new[] { "a", "c", "p", "t" }), "the snapshot keeps them");
            leaf.Crash();
        }

        await leaf.Sibling.Received(1).GetKeyRangeAndNextSiblingAsync();
        await leaf.Sibling.DidNotReceive().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
        await leaf.Sibling.DidNotReceive().MergeEntriesAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>());
        Assert.That(leaf.Logs.Warnings.Where(static line => line.Contains("#7087")), Has.Exactly(3).Items.And.All.Contains("holds 2 rows").And.All.Contains("Resizing the tree"));
    }

    /// <summary>Asking at the opening would wake the next leaf, which would wake the one behind it, for one read by key.</summary>
    [Test]
    public async Task A_leaf_asks_where_its_next_one_begins_for_the_first_walk_only()
    {
        var leaf = await OverlappingLeafAsync(new() { LowKeyInclusive = Claimed });

        await leaf.ActivateAsync();
        Assert.That(await leaf.Grain.GetAsync("a"), Is.Not.Null);
        await leaf.Grain.SetAsync("b", DeferredWorkValue("b"));
        await leaf.Sibling.DidNotReceive().GetKeyRangeAndNextSiblingAsync();

        await leaf.Grain.CountAsync();
        await leaf.State.WriteStateAsync();
        await leaf.RestartAsync(cleanly: true);
        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetKeysAsync(), Is.EqualTo(new[] { "a", "b", "c", "p", "t" }));
        await leaf.Sibling.Received(1).GetKeyRangeAndNextSiblingAsync();
        Assert.That(leaf.Row.HighKeyExclusive, Is.EqualTo(Claimed));
    }

    /// <summary>The old row "p" lies at the end of the range, and the next leaf's keys from "m" on lie in it.</summary>
    [Test]
    public async Task A_range_delete_goes_on_to_the_next_leaf_and_leaves_its_old_rows_alone([Values] bool answers, [Values] bool stamped)
    {
        var leaf = await OverlappingLeafAsync(BeginsAtNext(secondIsStillThere: false));
        if (!answers)
            leaf.Sibling.GetKeyRangeAndNextSiblingAsync().Returns<LeafChainLink>(_ => throw new TimeoutException("no answer"));
        await leaf.ActivateAsync();

        var result = stamped
            ? (await leaf.Grain.DeleteRangeAndNextSiblingAsync("b", "o")).Result
            : await leaf.Grain.DeleteRangeAsync("b", "o");

        Assert.That((result.PastRange, result.Deleted), Is.EqualTo((false, 1)));
    }

    /// <summary>Rows above a leaf's range are dropped soon after it opens (issue #7040). These ones may be the only copy.</summary>
    [Test]
    public async Task The_clean_up_of_rows_above_the_range_leaves_the_rows_set_aside()
    {
        var leaf = await OverlappingLeafAsync(BeginsAtNext(secondIsStillThere: false));
        await leaf.ActivateAsync();
        await leaf.Grain.CountAsync();
        for (var opening = 0; opening < 2; opening++)
        {
            await CleanUpAsync();
            await leaf.Grain.SetAsync("a", DeferredWorkValue($"{opening}"));
            await leaf.Grain.CaptureSnapshotAsync();
            Assert.That(KeysStored(leaf), Is.EqualTo(new[] { "a", "c", "p", "t" }), $"opening {opening}");
            leaf.Crash();
            await leaf.ActivateAsync();
        }

        async Task CleanUpAsync()
        {
            while (ArmedDivisionWatchdog(leaf) is { } armed)
                await armed.Turn(CancellationToken.None);
        }
    }

    [Test]
    public async Task The_clock_that_a_range_delete_stamps_past_comes_from_the_next_leaf_as_well()
    {
        var leaf = await OverlappingLeafAsync(BeginsAtNext(secondIsStillThere: false));
        await leaf.ActivateAsync();

        Assert.That((await leaf.Grain.GetClockAndNextSiblingAsync()).KeyRange.HighKeyExclusive, Is.EqualTo(NextFrom));
    }

    [Test]
    public async Task A_range_delete_ends_at_a_leaf_that_ends_where_its_next_one_begins()
    {
        var leaf = await OverlappingLeafAsync(new() { LowKeyInclusive = Claimed });
        await leaf.ActivateAsync();

        Assert.That((await leaf.Grain.DeleteRangeAsync("b", "o")).PastRange, Is.True);
        await leaf.Grain.DeleteRangeAsync("b", "o");
        await leaf.Sibling.Received(1).GetKeyRangeAndNextSiblingAsync();
    }

    /// <summary>The first walk has not narrowed the leaf yet when the second one comes.</summary>
    [Test]
    public async Task Two_walks_at_once_both_wait_for_the_one_answer()
    {
        var leaf = await OverlappingLeafAsync(BeginsAtNext(secondIsStillThere: false));
        var answer = new TaskCompletionSource<LeafChainLink>(TaskCreationOptions.RunContinuationsAsynchronously);
        leaf.Sibling.GetKeyRangeAndNextSiblingAsync().Returns(answer.Task);
        await leaf.ActivateAsync();

        var (first, second) = (leaf.Grain.CountAsync(), leaf.Grain.CountAsync());
        answer.SetResult(new LeafChainLink { KeyRange = BeginsAtNext(secondIsStillThere: false) });

        Assert.That(await Task.WhenAll(first, second), Is.EqualTo(new[] { 2, 2 }));
        await leaf.Sibling.Received(1).GetKeyRangeAndNextSiblingAsync();
    }

    /// <summary>
    /// The rows are nowhere but in the log, or nobody knows whose they are. The leaf would skip their records once it
    /// ends lower.
    /// </summary>
    [Test]
    public async Task A_leaf_stays_as_it_is_while_it_cannot_ask_or_store([Values("no answer", "bulk append", "snapshot declined", "divides", "begins below")] string why)
    {
        var leaf = await OverlappingLeafAsync(BeginsAtNext(secondIsStillThere: false));
        switch (why)
        {
            case "no answer":
                leaf.Sibling.GetKeyRangeAndNextSiblingAsync().Returns<LeafChainLink>(_ => throw new TimeoutException("no answer"));
                break;
            case "bulk append":
                leaf.ShardRoot.GetSamplingStatusAsync().Returns(new ShardSamplingStatus { HasPendingBulkOperation = true });
                break;
            case "snapshot declined":
                leaf.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
                break;
            case "divides":
                leaf.EditRow(static row => (row.SplitKey, row.SplitInFlight) = (NextFrom, true));
                break;
            case "begins below":
                leaf.EditRow(static row => row.LowKeyInclusive = NextFrom);
                break;
        }

        await leaf.ActivateAsync();
        await leaf.Grain.CountAsync();
        var unlinked = await leaf.Grain.TryUnlinkSuccessorAsync(leaf.Row.NextSibling!.Value, newNext: null, absorbHighKeyExclusive: null);

        Assert.That(unlinked, Is.Not.EqualTo(LeafUnlinkOutcome.Unlinked), "with the next leaf's range the old rows would be read");
        Assert.That(leaf.State.State.HighKeyExclusive, Is.EqualTo(Claimed));
        Assert.That(new[] { "p", "t" }.All(leaf.Grain.CacheForTest.ContainsKey), Is.True);
    }

    /// <summary>With the keys' range the rows would be read again: an old copy of a key that was deleted since.</summary>
    [Test]
    public async Task A_leaf_with_rows_set_aside_takes_over_no_range_and_is_not_taken_over([Values] bool walkedBefore)
    {
        var leaf = await OverlappingLeafAsync(BeginsAtNext(secondIsStillThere: false));
        await leaf.ActivateAsync();
        if (walkedBefore)
            await leaf.Grain.CountAsync();
        var next = leaf.Row.NextSibling!.Value;

        Assert.That(await leaf.Grain.TryUnlinkSuccessorAsync(next, newNext: null, absorbHighKeyExclusive: null), Is.EqualTo(LeafUnlinkOutcome.DeclinedWidenSealed));
        await leaf.Grain.AbsorbSuccessorRangeAsync(Claimed);

        Assert.That(leaf.State.State.HighKeyExclusive, Is.EqualTo(NextFrom));
        Assert.That((await leaf.Grain.GetReclaimProbeAsync()).HasBlockingState, Is.True, "nor does it go itself when its own keys are deleted");
    }

    [Test]
    public async Task A_later_division_leaves_the_rows_set_aside_where_they_are()
    {
        var leaf = await OverlappingLeafAsync(BeginsAtNext(secondIsStillThere: false));
        await leaf.ActivateAsync();
        await leaf.Grain.CountAsync();
        leaf.Crash();
        leaf.EditRow(static row => row.HighKeyExclusive = row.SplitKey = "c");

        await leaf.ActivateAsync();
        Assert.That(await leaf.Grain.GetKeysAsync(), Is.EqualTo(new[] { "a" }));
        await leaf.Grain.SetAsync("a", DeferredWorkValue("new"));
        await leaf.Grain.CaptureSnapshotAsync();

        Assert.That(KeysStored(leaf), Is.EqualTo(new[] { "a", "p", "t" }), "c has moved, and the others stay");
    }

    [Test]
    public async Task A_leaf_that_took_over_its_next_leaf_compares_its_end_again()
    {
        var leaf = await OverlappingLeafAsync(new() { LowKeyInclusive = Claimed });
        await leaf.ActivateAsync();
        await leaf.Grain.CountAsync();
        Assert.That(leaf.State.State.NextLeafBegan, Is.Empty, "precondition: compared");

        await leaf.Grain.TryUnlinkSuccessorAsync(leaf.Row.NextSibling!.Value, GrainId.Create("leaf", Guid.NewGuid().ToString("N")), "z");

        Assert.That((leaf.Row.HighKeyExclusive, leaf.Row.NextLeafBegan), Is.EqualTo(("z", (string?)null)));
    }
}
