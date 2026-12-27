using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A batch deletes a key that another batch changes. The order of the two does not depend on when their ends arrive (issue #7162).</summary>
public partial class BPlusLeafGrainTests
{
    private static async Task StageDeleteAsync(DeletedBatchLeaf it, Guid batch, string? key = null)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        LatticeTransactionContext.Set(batch);
        using (LatticePreparedContext.BeginScope())
            await it.Leaf.Grain.DeleteAsync(key ?? it.Key);
        LatticeTransactionContext.Set(Guid.Empty);
    }

    /// <summary>The leaf drops its rows and its snapshot, and opens from the whole log.</summary>
    private static async Task RebuildAsync(DeletedBatchLeaf it)
    {
        await it.Leaf.Grain.RebuildProjectionFromWalAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
    }

    private static readonly string[] BatchDeleteStories =
    [
        "both ends arrive in order",
        "the change's end arrives last",
        "the change's end arrives after the delete is staged",
        "the change is decided last",
        "the change is aborted last",
        "a write follows",
        "a write follows before the delete's end has arrived",
        "a batch's change follows",
        "a batch's change follows before the delete's end has arrived",
        "a write follows, and the delete's end arrives again",
    ];

    /// <summary>Batch A changes the key, batch B deletes it, and in some stories a write or batch C comes after B was confirmed.</summary>
    [Test]
    public async Task A_batchs_delete_removes_what_came_before_it_and_nothing_else(
        [ValueSource(nameof(KindsOfABatch))] LatticeMergeMode mode, [ValueSource(nameof(BatchDeleteStories))] string story,
        [Values("in order", "the other way round", "only the delete's", "none")] string endsInLog,
        [Values("reads on", "opens from the log", "opens from a snapshot that claims less", "online snapshot")] string how)
    {
        if (how == "online snapshot" && !endsInLog.Contains("order") && !endsInLog.Contains("round"))
            Assert.Ignore("A fold of the log alone does not ask how a batch ended.");
        // Only a tree that declares no kind lets a caller delete a counter.
        var it = new DeletedBatchLeaf(mode, false, 1, readLast: story.Length % 2) { Undeclared = mode != LatticeMergeMode.LwwRegister };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (a, b, c) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await StageAsync(a, 2);
        if (!story.EndsWith("last") || story.Contains("arrives"))
            it.Decide(a);
        if (!story.StartsWith("the change"))
            await EndAsync(a);
        await StageDeleteAsync(it, b);
        if (story.EndsWith("is staged"))
            await EndAsync(a);
        it.Decide(b);
        var isLate = story.EndsWith("before the delete's end has arrived");
        if (!isLate)
            await EndAsync(b);
        if (story.EndsWith("last"))
        {
            if (story.Contains("decided"))
                it.Decide(a);
            await it.Leaf.Grain.ApplyTxTerminalAsync(a, committed: !story.Contains("aborted"));
        }

        int? expected = null;
        if (story.Contains("follow"))
        {
            expected = 4;
            if (story.StartsWith("a write"))
            {
                await it.WriteAsync(it.Key, 4);
            }
            else
            {
                await StageAsync(c, 4);
                it.Decide(c);
                await EndAsync(c);
            }

            if (isLate || story.EndsWith("again"))
                await EndAsync(b);
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        var inLog = endsInLog switch { "in order" => new[] { a, b, c }, "the other way round" => [c, b, a], "only the delete's" => [b], _ => [] };
        foreach (var batch in inLog)
            it.LogEnd(batch, committed: batch != a || !story.Contains("aborted"));
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);
        await RebuildAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "rebuilt");

        async Task StageAsync(Guid batch, int amount)
        {
            using var kind = LatticeStagedKindContext.With(it.Key, mode);
            await it.PrepareAsync(batch, amount);
        }

        Task EndAsync(Guid batch) => it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
    }

    /// <summary>
    /// The change ends over an ordinary delete that came after its prepare, while a batch's delete is open. The leaf logs the
    /// row then, and an opening has to see from that record that the batch's delete comes after the change. The ordinary
    /// delete can be newer than that one, so the row's stamp cannot say it.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_removes_a_change_that_ended_over_an_ordinary_delete(
        [Values("after", "before")] string isPrepared, [Values] bool endsAgain, [Values("log", "snapshot", "online snapshot")] string readsFrom)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        var staged = await StageAsync(it, 2);
        await PrepareAsync(it, a, staged);
        if (isPrepared == "before")
            await StageDeleteAsync(it, b);
        await it.Leaf.Grain.DeleteAsync(it.Key);
        it.Decide(a);
        if (isPrepared == "after")
            await StageDeleteAsync(it, b);
        await it.Leaf.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), "the open leaf");

        if (readsFrom == "online snapshot")
        {
            it.Decide(b);
            await it.Leaf.Grain.ApplyTxTerminalAsync(b, committed: true);
            it.LogEnd(a, committed: true);
            it.LogEnd(b, committed: true);
            await it.PadAsync();
            Assert.That(await ReadAfterAsync(it, readsFrom, it.Key), Is.Null);
            return;
        }

        await OpenAgainAsync();
        if (readsFrom == "snapshot")
            await StoreSnapshotAsync(it);
        await OpenAgainAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), "opened again");

        it.Decide(b);
        if (endsAgain)
            await EndAsync(it, a, staged);
        await it.Leaf.Grain.ApplyTxTerminalAsync(b, committed: true);
        Assert.That(await it.ReadAsync(it.Key), Is.Null);

        async Task OpenAgainAsync()
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }
    }

    /// <summary>
    /// An ordinary delete lies between the batch's delete and its decision, and a write follows. The row then says nothing of
    /// the batch's delete, so an opening that reads the older change's end first has to ask.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_removes_an_older_change_although_a_write_hides_it(
        [Values] bool opensBetween, [Values("in order", "the other way round", "none")] string endsInLog, [Values("opens from the log", "online snapshot", "is rebuilt")] string how)
    {
        if (how == "online snapshot" && endsInLog == "none")
            Assert.Ignore("A fold of the log alone does not ask how a batch ended.");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        await PrepareAsync(it, a, await StageAsync(it, 2));
        await it.WriteAsync(it.Key, 1);
        await StageDeleteAsync(it, b);
        await it.Leaf.Grain.DeleteAsync(it.Key);
        it.Decide(b);
        if (opensBetween)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        await it.WriteAsync(it.Key, 4);
        it.Decide(a);
        await it.Leaf.Grain.ApplyTxTerminalAsync(a, committed: true);
        await it.Leaf.Grain.ApplyTxTerminalAsync(b, committed: true);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "the open leaf");

        foreach (var batch in endsInLog switch { "in order" => new[] { a, b }, "the other way round" => [b, a], _ => [] })
            it.LogEnd(batch, committed: true);
        await it.PadAsync();
        if (how == "is rebuilt")
            await RebuildAsync(it);
        var read = how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key);
        Assert.That(read, Is.EqualTo(4), how);
    }

    /// <summary>
    /// The same in a random order of events. A batch is confirmed at some point, and its end reaches the leaf and the log
    /// later, or more than once, or never. The leaf always holds what was added since the last confirmed delete, and a batch
    /// that was prepared before a batch's delete adds nothing after it. Without the repair about one seed in eight was wrong.
    /// </summary>
    [Test]
    public async Task A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events(
        [Range(1, 120)] int seed, [Values] bool rarely)
    {
        var random = new Random(seed * 7919);
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, seed % 2) { Undeclared = true, WritesRowRarely = rarely };
        await it.OpenAsync();
        var story = new List<string>();
        var holds = new HashSet<int>();
        var open = new List<BatchInAStory>();
        var decided = new List<BatchInAStory>();
        var next = 1;
        var hasBeenBusy = false;
        async Task CheckAsync(string when)
        {
            var sum = holds.Sum();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(sum == 0 ? null : (int?)sum), $"{when}: {string.Join(", ", story)}");
        }

        for (var step = 0; step < 14; step++)
            await StepAsync(isMeanwhile: false);

        async Task StepAsync(bool isMeanwhile)
        {
            var isDeleteOpen = open.Exists(static batch => batch.Staged is null);
            switch (isMeanwhile ? random.Next(11) : random.Next(17))
            {
                // What begins beside an undecided delete has no place in the order that is certain.
                case <= 3 when isDeleteOpen:
                    break;
                case 0 or 1:
                    story.Add($"change {next}");
                    await it.WriteAsync(it.Key, next);
                    holds.Add(next);
                    next *= 2;
                    break;
                case 2 or 3:
                    story.Add($"prepare {next}");
                    open.Add(new(Guid.NewGuid(), next, await StageAsync(it, next)));
                    await PrepareAsync(it, open[^1].Id, open[^1].Staged!.Value);
                    next *= 2;
                    break;
                case 4 when open.Count > 0:
                    var one = open[random.Next(open.Count)];
                    Confirm(one);
                    break;
                case 5 or 6 when !isDeleteOpen:
                    story.Add("a batch prepares a delete");
                    var delete = new BatchInAStory(Guid.NewGuid(), 0, null);
                    await StageDeleteAsync(it, delete.Id);
                    open.Add(delete);
                    if (random.Next(2) == 0)
                        Confirm(delete);
                    break;
                case 7 or 8 when decided.Count > 0:
                    var ending = decided[random.Next(decided.Count)];
                    story.Add($"end of {ending.Amount}");
                    await EndAsync(ending);
                    break;
                case 9 when decided.Count > 0:
                    var logged = decided[random.Next(decided.Count)];
                    story.Add($"end of {logged.Amount} is logged");
                    it.LogEnd(logged.Id, committed: true);
                    break;
                case 10:
                    story.Add("delete");
                    await it.Leaf.Grain.DeleteAsync(it.Key);
                    holds.Clear();
                    break;
                case 11:
                    story.Add("snapshot");
                    await StoreSnapshotAsync(it);
                    break;
                case 12:
                    story.Add("opens");
                    it.Leaf.Crash();
                    await it.Leaf.ActivateAsync();
                    break;
                case 13:
                    var reads = random.Next(2) == 0;
                    story.Add(reads ? "reads on" : "is rebuilt");
                    await (reads ? it.Leaf.Grain.DriveStarvedCheckpointAsync() : RebuildAsync(it));
                    break;
                case 14:
                    // A leaf reads its log while it serves, and need not read as far as the log goes by now.
                    story.Add("reads on, and meanwhile (");
                    var (calls, before) = (random.Next(1, 4), random.Next(3));
                    foreach (var log in it.Leaf.Wal)
                    {
                        log.OnRead = async () =>
                        {
                            if (before-- > 0)
                                return;
                            while (calls-- > 0)
                                await StepAsync(isMeanwhile: true);
                        };
                    }

                    await it.Leaf.Grain.DriveStarvedCheckpointAsync();
                    foreach (var log in it.Leaf.Wal)
                        log.OnRead = null;
                    story.Add(")");
                    break;
                case 15:
                    story.Add("opens from a snapshot that claims less");
                    await ReadAfterAsync(it, "opens from a snapshot that claims less", it.Key);
                    break;
                case 16 when !hasBeenBusy:
                    // More than an opening leaf holds back until it has read all.
                    story.Add("70 batches end on another key");
                    hasBeenBusy = true;
                    await it.GoOnAsync(70);
                    break;
            }

            await CheckAsync("open leaf");
        }

        await it.PadAsync();
        foreach (var way in new[] { "reads on", "opens from the log", "opens from a snapshot", "is rebuilt" })
        {
            if (way == "is rebuilt")
                await RebuildAsync(it);
            else
                await ReadAfterAsync(it, way, it.Key);
            await CheckAsync(way);
            foreach (var batch in decided)
                await EndAsync(batch);
            await CheckAsync(way + ", all ends again");
        }

        void Confirm(BatchInAStory batch)
        {
            story.Add(batch.Staged is null ? "the delete is confirmed" : $"{batch.Amount} is confirmed");
            it.Decide(batch.Id);
            decided.Add(batch);
            open.Remove(batch);
            if (batch.Staged is null)
            {
                holds.Clear();
                open.ForEach(static earlier => earlier.IsDeleted = true);
            }
            else if (!batch.IsDeleted)
            {
                holds.Add(batch.Amount);
            }
        }

        async Task EndAsync(BatchInAStory batch)
        {
            if (batch.Staged is { } staged && random.Next(2) == 0)
                await BPlusLeafGrainTests.EndAsync(it, batch.Id, staged);
            else
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch.Id, committed: true);
        }
    }

    /// <summary>A batch that adds an amount, or one that deletes the key if nothing is staged.</summary>
    private sealed record BatchInAStory(Guid Id, int Amount, (byte[] Value, byte[] Delta)? Staged)
    {
        /// <summary>A batch's delete that was prepared later has been confirmed.</summary>
        internal bool IsDeleted { get; set; }
    }
}
