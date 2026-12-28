using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf opens with a division that nobody has linked, or has to divide at once. The link can make its parent divide, and
/// the new parent asks this leaf for its digest, which waits until the leaf is open. So an opening must not wait for a link.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>After this long a story counts as a circle of waits. It is only reached when the test fails.</summary>
    private static readonly TimeSpan CircleOfWaits = TimeSpan.FromSeconds(60);

    private static byte[] LinkedValue(string key)
    {
        var value = new byte[400];
        value[0] = (byte)(int.Parse(key[1..]) - 100);
        return value;
    }

    private static async Task WriteLinkedAsync(StoryShard shard, List<string> keys, string key)
    {
        await shard.Root.SetAsync(key, LinkedValue(key));
        keys.Add(key);
        foreach (var leaf in shard.Leaves.Values.Where(static leaf => !leaf.IsGone).ToArray())
            if (leaf.Timers is not null && ArmedDivisionWatchdog(leaf) is { } armed)
                await armed.Turn(CancellationToken.None);
    }

    /// <summary>A shard of so many leaves, and its last one. A parent has room for four.</summary>
    private static async Task<(StoryShard Shard, DeferredWorkLeaf Last, List<string> Keys)> ShardWithLeavesAsync(
        int leaves, bool? dividesBesideWrites, bool keepsSnapshots, int maxLeafKeys = 4)
    {
        var shard = new StoryShard(maxLeafKeys)
        {
            AsyncSplits = dividesBesideWrites, OnSave = () => keepsSnapshots ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined,
        };
        await shard.OpenRootAsync();
        List<string> keys = [];
        while (keys.Count < 4)
            await WriteLinkedAsync(shard, keys, $"b{100 + keys.Count}");
        // A leaf without a position in the log would read that before it divides.
        await shard.Leaves.Values.Single().Grain.DriveStarvedCheckpointAsync();
        for (; shard.Leaves.Count < leaves; Assert.That(keys, Has.Count.LessThan(200), "the leaves divide"))
            await WriteLinkedAsync(shard, keys, $"b{100 + keys.Count}");
        return (shard, shard.Leaves.Values.Single(leaf => leaf.Row.HighKeyExclusive is null && (leaves == 1 || leaf.Row.LowKeyInclusive is not null)), keys);
    }

    /// <summary>The leaf divides by its bytes and stops, and its shard root, which does not answer, never hears of it.</summary>
    private static async Task DivideUnheardAsync(DeferredWorkLeaf leaf)
    {
        var limit = leaf.MaxLeafBytes;
        leaf.Crash();
        leaf.MaxLeafBytes = 700;
        await leaf.ActivateAsync();
        await TestPoll.UntilAsync(() => leaf.Row.UnlinkedSplitSiblingId is not null, "the leaf to divide", timeout: CircleOfWaits);
        leaf.Crash();
        leaf.MaxLeafBytes = limit;
    }

    /// <summary>The leaf takes note of the link later if it is told of its parent at that moment. Its timer does that at once.</summary>
    private static Task UntilLinkedAsync(DeferredWorkLeaf leaf) => TestPoll.UntilAsync(
        async () =>
        {
            foreach (var due in leaf.Timers?.Where(static timer => timer.Options.DueTime == TimeSpan.Zero).ToArray() ?? [])
                await due.Turn(CancellationToken.None);
            return leaf.Row.UnlinkedSplitSiblingId is null;
        },
        "the shard root to link the division",
        timeout: CircleOfWaits);

    private static async Task AssertServesAsync(StoryShard shard, List<string> keys, string when)
    {
        foreach (var key in keys)
            Assert.That((await shard.Root.GetAsync(key).WaitAsync(CircleOfWaits))?[0], Is.EqualTo(LinkedValue(key)[0]), $"{key} {when}");
        Assert.That(await shard.Root.CountAsync().WaitAsync(CircleOfWaits), Is.EqualTo(keys.Count), $"count {when}");
        List<string> scanned = [];
        for (var page = await shard.Root.GetSortedKeysBatchAsync(null, null, 5); ; page = await shard.Root.GetSortedKeysBatchAsync(null, null, 5, scanned.LastOrDefault(), resumeFromKey: page.ResumeFromKey))
        {
            scanned.AddRange(page.Keys);
            if (!page.HasMore)
                break;
        }

        Assert.That(scanned, Is.EqualTo(keys.Order(StringComparer.Ordinal)), $"scan {when}");
    }

    [Test]
    public Task Leaf_with_a_division_that_is_not_linked_opens_although_the_link_makes_its_parent_divide(
        [Values(3, 4, 5, 7)] int leaves, [Values(null, true, false)] bool? dividesBesideWrites, [Values(1, 2)] int openings, [Values] bool rootAnswersLate) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, leaf, keys) = await ShardWithLeavesAsync(leaves, dividesBesideWrites, keepsSnapshots: false);
        shard.IsRootSilent = true;
        await DivideUnheardAsync(leaf);
        shard.IsRootSilent = rootAnswersLate;
        for (var opening = 0; opening < openings; opening++)
        {
            leaf.Crash();
            await AssertServesAsync(shard, keys, $"after opening {opening}");
        }

        if (rootAnswersLate)
        {
            Assert.That(leaf.Row.UnlinkedSplitSiblingId, Is.Not.Null, "precondition: all that was before the link");
            await shard.Root.SetAsync("b998", LinkedValue("b998")).WaitAsync(CircleOfWaits);
            keys.Add("b998");
            await AssertServesAsync(shard, keys, "after a write to the new half before the link");
        }
        else
        {
            await UntilLinkedAsync(leaf);
        }

        shard.IsRootSilent = false;
        await WriteLinkedAsync(shard, keys, "b999").WaitAsync(CircleOfWaits);
        await WriteLinkedAsync(shard, keys, $"b{100 + keys.Count}").WaitAsync(CircleOfWaits);
        await UntilLinkedAsync(leaf);
        await AssertServesAsync(shard, keys, "after writes to the new half");
    });

    /// <summary>
    /// The leaf is several times over its byte limit, so one division is not enough. It is open and readable before the first, and gets
    /// within its limit with nobody writing. Then the log is trimmed and every leaf opens again: each row was stored before that.
    /// </summary>
    [Test]
    public Task Leaf_far_over_its_byte_limit_opens_and_then_divides_until_it_is_within_it(
        [Values(1, 4, 5)] int leaves, [Values(null, true, false)] bool? dividesBesideWrites, [Values] bool keepsSnapshots) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, leaf, keys) = await ShardWithLeavesAsync(leaves, dividesBesideWrites, keepsSnapshots, maxLeafKeys: 30);
        while (leaf.Grain.CacheForTest.StateBytes < 5 * 2_048)
            await WriteLinkedAsync(shard, keys, $"b{100 + keys.Count}");

        var before = shard.Leaves.Count;
        leaf.Crash();
        leaf.MaxLeafBytes = 2_048;

        await AssertServesAsync(shard, keys, "after the opening");

        await TestPoll.UntilAsync(() => leaf.Grain.CacheForTest.StateBytes <= 2_048, "the leaf to get within its limit", timeout: CircleOfWaits);
        // Without timers it is the next write to this leaf that has the link noted.
        if (dividesBesideWrites is null)
            await WriteLinkedAsync(shard, keys, "b1000").WaitAsync(CircleOfWaits);
        await UntilLinkedAsync(leaf);
        Assert.That(shard.Leaves.Count - before, Is.GreaterThanOrEqualTo(3), "precondition: one division was not enough");
        await AssertServesAsync(shard, keys, "after the divisions");
        if (!keepsSnapshots)
            return;
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored, Is.Not.Null, "its snapshot is stored");
        shard.Trim();
        foreach (var stopped in shard.Leaves.Values)
            stopped.Crash();
        await AssertServesAsync(shard, keys, "after the log was trimmed and every leaf opened again");
    });

    /// <summary>
    /// The leaf, or every leaf of the shard, stops after each call and each row write of the divisions that follow the opening. Then the
    /// log is trimmed as far as the leaves allow. The new half has its rows stored before the old one stores that it is without them.
    /// </summary>
    [Test]
    public Task Leaf_that_divides_after_its_opening_loses_nothing_wherever_it_stops(
        [Values(1, 4, 5)] int leaves, [Values] bool everyLeafStops, [Values] bool trimsBeforeItOpens) => OneTurnAtATimeAsync(async () =>
    {
        var betweenBothRows = 0;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            Assert.That(calls, Is.LessThan(500), "the divisions end");
            var (shard, leaf, keys) = await ShardWithLeavesAsync(leaves, dividesBesideWrites: null, keepsSnapshots: true, maxLeafKeys: 30);
            while (leaf.Grain.CacheForTest.StateBytes < 5 * 2_048)
                await WriteLinkedAsync(shard, keys, $"b{100 + keys.Count}");
            leaf.Crash();
            leaf.MaxLeafBytes = 2_048;
            shard.Cut(calls, () =>
            {
                if (leaf.Row.HighKeyExclusive is null && shard.Leaves.Values.Any(other => other != leaf && other.Grain.CacheForTest.Count > 0 && other.Row.HighKeyExclusive is null))
                    betweenBothRows++;
                foreach (var other in shard.Leaves.Values.Where(other => everyLeafStops || other == leaf))
                    other.Crash();
            });
            try
            {
                await shard.ReopenAsync(leaf).WaitAsync(CircleOfWaits);
            }
            catch (IOException)
            {
            }

            await TestPoll.UntilAsync(() => shard.WasCut || (leaf.Grain.CacheForTest.StateBytes <= 2_048 && leaf.Row.UnlinkedSplitSiblingId is null), "the divisions", timeout: CircleOfWaits);
            struck = shard.WasCut;
            shard.Heal();
            if (trimsBeforeItOpens)
                shard.Trim();
            await AssertServesAsync(shard, keys, $"stopped after {calls} calls");
            foreach (var other in shard.Leaves.Values.ToArray())
                await other.Grain.CaptureSnapshotAsync();
            shard.Trim();
            foreach (var other in shard.Leaves.Values)
                other.Crash();
            await AssertServesAsync(shard, keys, $"stopped after {calls} calls, trimmed and opened again");
        }

        Assert.That(betweenBothRows, Is.GreaterThan(0), "a stop came between the rows of both halves");
    });

    /// <summary>Whoever asks the leaf, its parent for instance, gets the answer although the shard root does not link yet.</summary>
    [Test]
    public Task Leaf_answers_while_the_shard_root_has_not_linked_its_division([Values] bool overItsLimit) => OneTurnAtATimeAsync(async () =>
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MaxLeafKeys = 100, Timers = [], AsyncSplits = false, OnSave = static _ => LeafSnapshotSaveOutcome.Declined };
        leaf.EditRow(static row => row.ShardIndex = 0);
        await leaf.ActivateAsync();
        for (var key = 100; key < 112; key++)
            await leaf.Grain.SetAsync($"b{key}", LinkedValue($"b{key}"));
        await leaf.Grain.DriveStarvedCheckpointAsync();
        if (!overItsLimit)
        {
            leaf.ShardRoot.LinkLeafSplitFromCaptureAsync(Arg.Any<SplitResult>()).Returns(Task.FromException(new IOException("not now")));
            await DivideUnheardAsync(leaf);
        }

        leaf.ShardRoot.ClearReceivedCalls();
        var links = new TaskCompletionSource();
        leaf.ShardRoot.LinkLeafSplitFromCaptureAsync(Arg.Any<SplitResult>()).Returns(links.Task);
        leaf.Crash();
        leaf.MaxLeafBytes = overItsLimit ? 2_048 : leaf.MaxLeafBytes;
        await leaf.ActivateAsync().WaitAsync(CircleOfWaits);

        Assert.That(await leaf.Grain.GetAsync("b100").WaitAsync(CircleOfWaits), Is.Not.Null);
        Assert.That((await leaf.Grain.GetChildDigestSnapshotAsync().WaitAsync(CircleOfWaits)).EntryCount, Is.GreaterThan(0));
        await leaf.ShardRoot.Received(1).LinkLeafSplitFromCaptureAsync(Arg.Any<SplitResult>());
        links.SetResult();
    });
}