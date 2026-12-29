using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch of another cluster is open on a key while the key moves to a new leaf. What it does there counts by the stamp it brings, so it
/// can lose to a row that is newer. The new leaf then has nothing to store, and nothing says later that the batch is over.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The new leaf opens from a snapshot that names the batch as open. It knows by the stamp in that name that its row is newer, and does not
    /// wait for a value that never comes (issue #7131). What the batch does counts as on a leaf whose key has not moved.
    /// </summary>
    [Test]
    public Task A_key_can_be_read_when_an_open_batch_of_another_cluster_has_lost_to_its_row(
        [Values("delete", "value", "change")] string what,
        [Values("none", "older", "older, a counter", "newer", "newer, a counter", "older and newer, a counter", "deleted later", "older, changed on the new leaf", "older, a counter, changed on the new leaf")] string row,
        [Values("no more", "before the end", "after the end")] string movesOn,
        [Values("nothing", "an opening before the end", "a snapshot after the end")] string between) => OneTurnAtATimeAsync(async () =>
    {
        var right = await TellAsync(moves: false, null);
        Assert.That(await TellAsync(moves: true, right), Is.EqualTo(right));

        async Task<string> TellAsync(bool moves, string? shownOnceDecided)
        {
            var refuses = false;
            var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => refuses ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept, EndsBringChanges = false };
            var key = await OpenWithRowAsync(shard, row, before: true);
            var batch = await PrepareTheirsAsync(shard, key, what);
            await OpenWithRowAsync(shard, row, before: false);
            if (moves)
                await MoveAsync(shard, key, "a0");
            if (row.EndsWith("on the new leaf"))
                await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("new", 1));
            var leaf = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
            await leaf.Grain.CaptureSnapshotAsync();
            if (moves)
                Assert.That(leaf.Stored!.BatchesOpenElsewhere, Contains.Key(key), "precondition: it is named as open");
            if (moves && movesOn == "before the end")
                await MoveAsync(shard, key, "m0");
            refuses = between != "a snapshot after the end";
            await shard.DecideAsync(batch, committed: true);
            if (shownOnceDecided is not null && between == "an opening before the end")
            {
                await OpenAllAsync(shard);
                try
                {
                    Assert.That(await ReadAsync(shard, key), Is.EqualTo(shownOnceDecided), "decided, and the end has not come: right, or no answer");
                }
                catch (StaleShardRoutingException)
                {
                }
            }

            await EndTheirsAsync(shard, batch);
            if (moves && movesOn == "after the end")
                await MoveAsync(shard, key, "m0");
            if (between == "a snapshot after the end")
                await shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value).Grain.CaptureSnapshotAsync();
            var shown = await ReadAsync(shard, key);
            for (var openings = 0; openings < 2; openings++)
            {
                await OpenAllAsync(shard);
                Assert.That(await ReadAsync(shard, key), Is.EqualTo(shown), $"moves {moves}, after {openings + 1} openings");
            }

            return shown;
        }
    });

    /// <summary>
    /// A later batch that deletes the key has removed the change of an open batch before the key moves. The open batch then does nothing to the key any
    /// more, whoever it belongs to, and what comes later counts from zero.
    /// </summary>
    [Test]
    public Task A_key_can_be_read_when_the_change_of_an_open_batch_was_deleted_before_it_moved(
        [Values] bool isOurs, [Values] bool commits, [Values("no more", "before the end", "after the end")] string movesOn) => OneTurnAtATimeAsync(async () =>
    {
        var refuses = false;
        var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => refuses ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept, EndsBringChanges = false };
        var key = await OpenWithRowAsync(shard, "none", before: true);
        StoryBatch batch;
        if (isOurs)
        {
            batch = new StoryBatch(4);
            batch.Changes[key] = (GCounterDeltaBytes("v", 4), LatticeMergeMode.GCounter);
            batch.Values[key] = GCounterState(("v", 4));
            Assert.That(await shard.PrepareAsync(batch), Is.True);
        }
        else
        {
            batch = await PrepareTheirsAsync(shard, key, "change");
        }

        var removes = new StoryBatch(1);
        removes.Values[key] = [];
        removes.Deletes.Add(key);
        Assert.That(await shard.PrepareAsync(removes), Is.True);
        await shard.DecideAsync(removes, committed: true);
        await shard.EndAsync(removes, logs: true);
        await MoveAsync(shard, key, "a0");
        var leaf = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored!.BatchesOpenElsewhere, Is.Null, "nobody waits for it");
        if (movesOn == "before the end")
            await MoveAsync(shard, key, "m0");
        refuses = true;
        await shard.DecideAsync(batch, commits);
        if (isOurs)
            await shard.EndAsync(batch, logs: true);
        else
            await EndTheirsAsync(shard, batch);
        if (movesOn == "after the end")
            await MoveAsync(shard, key, "m0");
        for (var openings = 0; openings < 3; openings++)
        {
            Assert.That(await ReadAsync(shard, key), Is.EqualTo("-"), $"after {openings} openings");
            await OpenAllAsync(shard);
        }

        await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("later", 16));
        await OpenAllAsync(shard);
        Assert.That(await ReadAsync(shard, key), Is.EqualTo("16"));
    });

    /// <summary>
    /// The stamp alone does not let a read pass. If the batch wins, or changes a counter, which counts beside a newer row too, the read waits until its value
    /// has come, and never shows the key without it. The new leaf may not find the prepare in the log.
    /// </summary>
    [TestCase("delete", "older", "-")]
    [TestCase("delete", "older, a counter", "-")]
    [TestCase("value", "older", "4")]
    [TestCase("value", "older, a counter", "4")]
    [TestCase("change", "older, a counter", "5")]
    [TestCase("change", "newer, a counter", "5")]
    public Task A_read_waits_for_what_an_open_batch_of_another_cluster_still_brings(string what, string row, string right) => OneTurnAtATimeAsync(async () =>
    {
        var refuses = false;
        var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => refuses ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept, EndsBringChanges = false };
        var key = await OpenWithRowAsync(shard, row, before: true);
        var batch = await PrepareTheirsAsync(shard, key, what);
        await OpenWithRowAsync(shard, row, before: false);
        await MoveAsync(shard, key, "a0");
        foreach (var leaf in shard.Leaves.Values)
            await leaf.Grain.CaptureSnapshotAsync();
        refuses = true;
        var (log, prepare) = (shard.Wal[1 - EndsPartition], shard.Wal[1 - EndsPartition].Records.ToList().FindIndex(static record => record.IsPrepared));
        log.TrimThrough(prepare);
        await OpenAllAsync(shard);
        Assert.That(await ReadAsync(shard, key), Is.EqualTo("1"), "undecided");
        await shard.DecideAsync(batch, committed: true);
        Assert.That(async () => await shard.Root.GetAsync(key), Throws.InstanceOf<StaleShardRoutingException>(), "decided, and the value has not come");
        await EndTheirsAsync(shard, batch);
        for (var openings = 0; openings < 3; openings++)
        {
            Assert.That(await ReadAsync(shard, key), Is.EqualTo(right), $"after {openings} openings");
            await OpenAllAsync(shard);
        }
    });

    /// <summary>What the key holds before the other cluster's batch has prepared it, and what is written beside it.</summary>
    private static async Task<string> OpenWithRowAsync(StoryShard shard, string row, bool before)
    {
        var key = KeyIn('m', 1 - EndsPartition);
        if (before)
        {
            await shard.OpenRootAsync();
            foreach (var other in new[] { "b10", "z20", "z21" })
                await shard.Root.SetAsync(other, [1]);
        }

        if (before ? row.StartsWith("older") : row.Contains("newer"))
        {
            if (row.Contains("counter"))
                await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes(before ? "old" : "new", 1));
            else
                await shard.Root.SetAsync(key, GCounterState(("row", 1)));
        }

        if (!before && row == "deleted later")
            await shard.Root.DeleteAsync(key);
        return key;
    }

    /// <summary>As a receiver does it: with the stamp and the cluster of the source.</summary>
    private static async Task<StoryBatch> PrepareTheirsAsync(StoryShard shard, string key, string what)
    {
        var batch = new StoryBatch(4);
        batch.Values[key] = what == "delete" ? [] : GCounterState(("v", 4));
        if (what == "delete")
            batch.Deletes.Add(key);
        if (what == "change")
            batch.Changes[key] = (GCounterDeltaBytes("v", 4), LatticeMergeMode.GCounter);
        using var theirs = LatticeOriginContext.With("west");
        using var stamp = LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await shard.Leaves.Values.First().Grain.GetClockAsync()));
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        return batch;
    }

    private static async Task EndTheirsAsync(StoryShard shard, StoryBatch batch)
    {
        using var theirs = LatticeOriginContext.With("west");
        var end = await shard.Root.AppendTxTerminalAsync(batch.Id, batch.Committed, null, CancellationToken.None, inlineWalAppend: false);
        await shard.Terminals.AppendAsync(end!.Value);
    }

    private static async Task MoveAsync(StoryShard shard, string key, string below)
    {
        var from = await shard.Root.GetLeafIdForKeyAsync(key);
        for (var i = 0; i < 9 && await shard.Root.GetLeafIdForKeyAsync(key) == from; i++)
            await shard.Root.SetAsync($"{below}{i}", [1]);
        Assert.That(await shard.Root.GetLeafIdForKeyAsync(key), Is.Not.EqualTo(from), "precondition: the key moved");
    }

    private static async Task OpenAllAsync(StoryShard shard)
    {
        foreach (var leaf in shard.Leaves.Values.ToArray())
        {
            leaf.Crash();
            await shard.ReopenAsync(leaf);
        }
    }

    private static async Task<string> ReadAsync(StoryShard shard, string key) =>
        await shard.Root.GetAsync(key) is { } value ? Held(value, "known counter") ?? "-" : "-";
}
