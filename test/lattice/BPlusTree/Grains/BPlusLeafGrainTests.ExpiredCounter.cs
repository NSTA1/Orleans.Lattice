using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>An expired counter is cleaned up while someone changes it.</summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public Task A_counter_that_is_cleaned_up_while_it_is_changed_reads_the_same_after_an_opening(
        [Values] bool expired, [Values("no clean-up", "the change comes after the clean-up", "the change is stored first", "the clean-up is stored first", "the clean-up ends first")] string order,
        [Values] bool undeclared, [Values] bool lives, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = undeclared };
        await it.OpenAsync();
        if (expired)
        {
            await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8), DateTimeOffset.UtcNow.AddHours(-1).UtcTicks);
        }
        else
        {
            await it.WriteAsync(it.Key, 8);
            await it.DeleteAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.Null, "precondition: it is gone");
        // One that brings a time to live makes the counter visible again. Any other keeps the old end.
        Task ChangeAsync() => lives
            ? it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r5", 5), DateTimeOffset.UtcNow.AddHours(1).UtcTicks)
            : it.WriteAsync(it.Key, 5);
        Task write, clean;
        var held = new TaskCompletionSource();
        if (order == "no clean-up")
        {
            write = ChangeAsync();
            clean = Task.CompletedTask;
        }
        else if (order == "the change comes after the clean-up")
        {
            clean = it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
            await clean;
            write = ChangeAsync();
        }
        else if (order == "the change is stored first")
        {
            it.Leaf.Writer!.HoldReplies = held;
            write = ChangeAsync();
            it.Leaf.Writer!.HoldReplies = null;
            clean = it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
            await clean;
            held.SetResult();
        }
        else if (order == "the clean-up is stored first")
        {
            it.Leaf.Writer!.HoldReplies = held;
            clean = it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
            it.Leaf.Writer!.HoldReplies = null;
            write = ChangeAsync();
            held.SetResult();
        }
        else
        {
            it.Leaf.Writer!.HoldAppends = held;
            write = ChangeAsync();
            it.Leaf.Writer!.HoldAppends = null;
            clean = it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
            await clean;
            held.SetResult();
        }

        await Task.WhenAll(write, clean);
        var open = await it.ReadAsync(it.Key);
        await it.PadAsync();
        var opened = await ReadAfterAsync(it, how, it.Key);
        Assert.That(opened, Is.EqualTo(open), "after an opening");
    });

    /// <summary>
    /// The same with the change of an atomic batch. Its end is in the log before the leaf hears of it. docs/lattice/ttl.md: "A durable (no-TTL) CRDT write leaves any existing expiry unchanged."
    /// So the counter starts from nothing once it is removed, and stays expired until then, as under a direct increase. A clean-up leaves the row while a batch is open on it.
    /// </summary>
    [Test]
    public Task A_counter_that_is_cleaned_up_while_a_batch_changes_it_reads_the_same_after_an_opening(
        [Values] bool expired,
        [Values("no clean-up", "before it is staged", "while it is staged", "between its end and the news of it", "logged before its end, ends after it", "logged before the news of it, ends after it")] string cleaned,
        [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int readLast) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, readLast);
        await it.OpenAsync();
        if (expired)
        {
            await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8), DateTimeOffset.UtcNow.AddHours(-1).UtcTicks);
        }
        else
        {
            await it.WriteAsync(it.Key, 8);
            await it.DeleteAsync();
        }

        var batch = Guid.NewGuid();
        if (cleaned == "before it is staged")
            await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        await it.PrepareAsync(batch, 5);
        if (cleaned == "while it is staged")
            await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);

        var clean = Task.CompletedTask;
        var held = new TaskCompletionSource();
        void HoldCleanUp()
        {
            it.Leaf.Writer!.HoldReplies = held;
            clean = it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
            it.Leaf.Writer!.HoldReplies = null;
        }

        if (cleaned == "logged before its end, ends after it")
            HoldCleanUp();
        it.LogCommit(batch);
        if (cleaned == "between its end and the news of it")
            await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        else if (cleaned == "logged before the news of it, ends after it")
            HoldCleanUp();
        var end = it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        held.SetResult();
        await Task.WhenAll(end, clean);

        var open = await it.ReadAsync(it.Key);
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(open), "after an opening");
        Assert.That(open, Is.EqualTo(expired && cleaned != "before it is staged" ? null : (int?)5));
    });

    /// <summary>The expired row came as a copy. One that a silo of v10.6.0 sends during an upgrade does not say what had been deleted under it, and is not covered.</summary>
    [Test]
    public async Task A_copied_counter_that_expired_and_was_cleaned_up_starts_from_nothing(
        [Values] bool undeclared, [Values] bool lives, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared));
        await from.OpenAsync();
        await to.OpenAsync();
        await from.Leaf.Grain.ApplyCrdtDeltaAsync(from.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8), DateTimeOffset.UtcNow.AddHours(-1).UtcTicks);
        await SendAsync((await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value, to);

        await to.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        await to.Leaf.Grain.ApplyCrdtDeltaAsync(to.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r5", 5), lives ? DateTimeOffset.UtcNow.AddHours(1).UtcTicks : 0);

        Assert.That(await to.ReadAsync(to.Key), Is.EqualTo(5));
        await to.PadAsync();
        Assert.That(await ReadAfterAsync(to, how, to.Key), Is.EqualTo(5));
    }
}