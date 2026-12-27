using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// An opening applies a batch's commit before it has read every delete, because it holds only so many commits back
/// (issue #7031).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A range delete is on its way to the log when a batch commits, and many others after it. The commit then comes
    /// first in the log, and the delete last. The batch's change stays, and what the delete removed does not come back.
    /// </summary>
    [Test]
    public Task A_batch_that_commits_while_a_range_delete_is_being_logged_opens_with_its_change_alone(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast, [Values(0, 63, 64, 140)] int others,
        [Values("nothing", "the key", "another key")] string writtenAfter, [Values("opens from the log", "online snapshot")] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 3);
        var landing = it.Leaf.Writer!.HoldAppends = new TaskCompletionSource();
        var delete = it.DeleteAsync();
        it.Leaf.Writer!.HoldAppends = null;
        var commit = it.CommitAsync(batch);
        await it.GoOnAsync(others);
        landing.SetResult();
        await delete;
        await commit;
        if (writtenAfter != "nothing")
            await it.WriteAsync(writtenAfter == "the key" ? it.Key : it.Neighbour, 5);
        var expected = writtenAfter == "the key" ? 8 : 3;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        for (var i = 0; i < 1 + (others / 40); i++)
            await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), "after it opened again");
    });

    /// <summary>
    /// Changes, batches and range deletes of one counter in a random order. Deletes take their time to get into the log,
    /// and more batches than an opening holds back come in between. The leaf opens with what it held, also after an
    /// opening that was cut short, and from a snapshot, which can claim less than it holds: while a batch is open, or when
    /// the leaf's position follows its own writes and another author's record holds it in one partition.
    /// </summary>
    [Test]
    public Task A_leaf_opens_with_the_counter_it_held_after_any_mix_of_changes_batches_and_deletes(
        [Range(1, 40)] int seed, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast,
        [Values("whole", "cut short", "from a snapshot", "from a snapshot, no list", "from a snapshot, position follows")] string opened) => OneTurnAtATimeAsync(async () =>
    {
        var random = new Random(seed);
        var (snapshots, follows) = (opened.StartsWith("from"), opened.EndsWith("follows"));
        var it = opened.EndsWith("no list")
            ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, rangeIn, readLast) { Cap = 0 }
            : new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, rangeIn, readLast);
        if (follows)
            it = await LeafThatFollowsItsWritesAsync(LatticeMergeMode.GCounter, rangeIn, readLast);
        else
            await it.OpenAsync();
        Task SnapshotAsync() => follows ? it.Leaf.Grain.CaptureSnapshotAsync() : StoreSnapshotAsync(it);
        List<string> story = [];
        List<Task> calls = [];
        List<Guid> open = [];
        TaskCompletionSource? landing = null;
        var amount = 1;
        void Land()
        {
            landing?.SetResult();
            landing = null;
        }

        for (var step = 0; step < 16; step++)
        {
            switch (random.Next(follows ? 10 : snapshots ? 8 : 7))
            {
                case 0:
                    story.Add($"change {amount}");
                    calls.Add(it.WriteAsync(it.Key, amount));
                    amount *= 2;
                    break;
                case 1 or 2:
                    story.Add($"prepare {amount}");
                    open.Add(Guid.NewGuid());
                    await it.PrepareAsync(open[^1], amount);
                    amount *= 2;
                    break;
                case 3 when open.Count > 0:
                    var ended = random.Next(open.Count);
                    story.Add($"commit {ended}");
                    calls.Add(it.CommitAsync(open[ended]));
                    open.RemoveAt(ended);
                    break;
                case 4 when landing is null:
                    story.Add("delete");
                    landing = it.Leaf.Writer!.HoldAppends = new TaskCompletionSource();
                    calls.Add(it.DeleteAsync());
                    it.Leaf.Writer!.HoldAppends = null;
                    break;
                case 5:
                    story.Add("the delete lands");
                    Land();
                    break;
                case 6:
                    story.Add("65 others");
                    await it.GoOnAsync(65);
                    break;
                case 7:
                    await SnapshotAsync();
                    story.Add("snapshot");
                    break;
                case 8:
                    var partition = random.Next(2);
                    WriteUnstampedByAnother(it, partition);
                    story.Add($"another author in {partition}");
                    break;
                case 9:
                    // It does not move while a batch is open or a call is under way.
                    Land();
                    await Task.WhenAll(calls);
                    foreach (var batch in open)
                        await it.CommitAsync(batch);
                    open.Clear();
                    await it.WriteAsync(DeferredWorkKey(random.Next(2), 30), 1);
                    story.Add($"all commit, position moves: {await it.Leaf.Grain.TryAdvanceLiveCheckpointAsync()}");
                    await SnapshotAsync();
                    break;
            }
        }

        Land();
        await Task.WhenAll(calls);
        for (var i = 0; i < 3; i++)
            await it.PadAsync();
        var held = await it.ReadAsync(it.Key);
        it.Leaf.Crash();

        await it.OpenCutShortAsync(opened == "cut short" ? random.Next(1, 30) : 0);
        if (snapshots)
        {
            await SnapshotAsync();
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(held), string.Join(", ", story));
    });

    /// <summary>
    /// A commit logs the row it leaves only above a delete that its prepare does not name. One that was prepared after the
    /// delete names it, and so does the next batch.
    /// </summary>
    [Test]
    public async Task A_commit_logs_its_row_only_above_a_delete_its_prepare_does_not_name(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.LwwRegister)] LatticeMergeMode mode, [Values] bool preparedFirst)
    {
        var it = new DeletedBatchLeaf(mode, range: true, 1, 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var batch = Guid.NewGuid();
        if (preparedFirst)
            await it.PrepareAsync(batch, 3);
        await it.DeleteAsync();
        if (!preparedFirst)
            await it.PrepareAsync(batch, 3);
        await it.CommitAsync(batch);
        var next = Guid.NewGuid();
        await it.PrepareAsync(next, 4);
        await it.CommitAsync(next);

        var rows = it.Leaf.Writer!.Appended.Where(static record => record.IsRowLeftByCommit).ToList();

        Assert.That(it.Leaf.Writer!.Appended.Where(static record => record.Delta is not null).Select(static record => record.IsRowLeftByCommit),
            Is.All.False, "a change goes to other regions");
        Assert.That(rows, Has.Count.EqualTo(preparedFirst && !it.IsPlain ? 1 : 0));
        Assert.That(rows.Select(row => (row.Key, it.Decode(row.Value!), row.Category)), Is.All.EqualTo((it.Key, 3, MutationCategory.Maintenance)));
    }

    /// <summary>The log refuses the row a commit has left. The batch's end fails, and sent again it logs the row.</summary>
    [Test]
    public async Task A_row_left_by_a_commit_is_logged_when_the_end_is_sent_again()
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 1, 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 3);
        await it.DeleteAsync();
        var refused = it.Leaf.Writer!.HoldAppends = new TaskCompletionSource();
        refused.SetException(new TimeoutException("no answer from the log"));
        Assert.That(async () => await it.CommitAsync(batch), Throws.InstanceOf<TimeoutException>());
        it.Leaf.Writer!.HoldAppends = null;

        await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);

        Assert.That(it.Leaf.Writer!.Appended.Count(static record => record.IsRowLeftByCommit), Is.EqualTo(1));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3));
    }

    /// <summary>
    /// A silo of v10.6.0 sends a record to other regions if it names this cluster, so the row a commit has left names none.
    /// The row of the leaf that reads it is its own again.
    /// </summary>
    [TestCase("west", "ol:leaf-only")]
    [TestCase("", "")]
    public async Task A_row_left_by_a_commit_does_not_name_the_cluster(string cluster, string named)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 1, 1) { ClusterId = cluster };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 3);
        await it.DeleteAsync();
        await it.CommitAsync(batch);
        Assert.That(it.Leaf.Writer!.Appended.Single(static record => record.IsRowLeftByCommit).OriginClusterId, Is.EqualTo(named));
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That((await it.Leaf.Grain.GetRawEntryAsync(it.Key))!.Value.OriginClusterId, Is.Null);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3));
    }
}
