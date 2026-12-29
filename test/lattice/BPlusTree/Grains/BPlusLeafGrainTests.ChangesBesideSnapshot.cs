using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf stores a snapshot while a batch that replaces a key is open and somebody has changed the key beside it. The leaf then stops, and opens from
/// that snapshot (issue #7182).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly string[] KindsChangedBeside = ["a counter", "a set", "a map"];

    private static DeletedBatchLeaf LeafOfKind(string kind, TimeProvider? clock = null)
    {
        var it = new DeletedBatchLeaf(kind == "a counter" ? LatticeMergeMode.GCounter : LatticeMergeMode.OrSet, false, 1, 0) { Undeclared = true, WritesWholeValues = kind == "a map" };
        it.Leaf.Clock = clock;
        return it;
    }

    /// <summary>A batch prepares to delete the key, or to write it as a plain value that counts <see cref="PlainAmount"/>.</summary>
    private static async Task<Guid> ReplaceKeyAsync(DeletedBatchLeaf it, string kind, string with)
    {
        if (kind == "a counter" || with == "a delete")
            return await ReplaceAsync(it, with);
        var batch = Guid.NewGuid();
        var shape = CrdtShape.ForOrSet();
        var state = shape.CreateEmpty();
        shape.MergeDelta(state, shape.DeserializeDelta(SingleAddOrSetDelta($"{PlainAmount}")));
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        await PrepareAsync(it.Leaf.Grain, batch, shape.SerializeState(state), it.Key);
        return batch;
    }

    /// <summary>What a leaf does again and again as it runs. It may or may not store a snapshot.</summary>
    private static async Task ReadOnAndCaptureAsync(DeletedBatchLeaf it)
    {
        await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        await it.Leaf.Grain.CaptureSnapshotAsync();
    }

    /// <summary>
    /// The leaf waits with its snapshot for as long as it may, and then stores it, with an open batch and a change beside it. Its clock is a
    /// <see cref="ManualTimeProvider"/>, set before it opened.
    /// </summary>
    private static async Task StoreSnapshotAfterItsWaitAsync(DeletedBatchLeaf it)
    {
        var projection = (ILeafProjection)it.Leaf.Grain;
        await projection.SetCheckpointOffsetAsync(Math.Max(0, await projection.GetCheckpointOffsetAsync()), CancellationToken.None);
        await it.Leaf.Grain.CaptureSnapshotAsync();
        ((ManualTimeProvider)it.Leaf.Clock!).Advance(BPlusLeafGrain.SnapshotWaits);
        await StoreSnapshotAsync(it);
    }

    private static async Task StopAndOpenAsync(DeletedBatchLeaf it)
    {
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
    }

    [Test]
    public async Task A_batchs_delete_or_value_counts_although_the_leaf_opens_from_a_snapshot_of_the_time_between(
        [ValueSource(nameof(KindsChangedBeside))] string kind, [Values("a delete", "a plain value")] string with, [Values] bool hadAmount, [Values("a write", "a batch")] string beside,
        [Values("snapshot, stop", "stop, another change, stop", "closed in good order")] string how, [Values] bool commits)
    {
        var it = LeafOfKind(kind);
        await it.OpenAsync();
        await it.GoOnAsync(1);
        if (hadAmount)
            await it.WriteAsync(it.Key, OldAmount);
        var replaces = await ReplaceKeyAsync(it, kind, with);
        var changed = BesideAmount;
        if (beside == "a write")
        {
            await it.WriteAsync(it.Key, BesideAmount);
        }
        else
        {
            var batch = Guid.NewGuid();
            using (LatticeStagedKindContext.With(it.Key, kind == "a counter" ? LatticeMergeMode.GCounter : LatticeMergeMode.OrSet))
                await it.PrepareAsync(batch, BesideAmount);
            await it.CommitAsync(batch);
        }

        switch (how)
        {
            case "snapshot, stop":
                await ReadOnAndCaptureAsync(it);
                await StopAndOpenAsync(it);
                break;
            case "closed in good order":
                await ReadOnAndCaptureAsync(it);
                await it.Leaf.RestartAsync(cleanly: true);
                break;
            default:
                await StopAndOpenAsync(it);
                await it.WriteAsync(it.Key, LastAmount);
                changed += LastAmount;
                await StopAndOpenAsync(it);
                break;
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(changed + (hadAmount ? OldAmount : 0)), "while the batch is open");
        await (commits ? it.CommitAsync(replaces) : it.AbortAsync(replaces));

        var expected = changed + (commits ? (with == "a delete" ? 0 : PlainAmount) : hadAmount ? OldAmount : 0);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "once it has ended");
        await ReadOnAndCaptureAsync(it);
        Assert.That(it.Leaf.Stored, Is.Not.Null, "a snapshot is stored again");
        await StopAndOpenAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "opened again");
    }

    /// <summary>
    /// An older batch's change ends on a row that a plain write or a delete has replaced since its prepare. The leaf then logs the whole row, and an
    /// opening reads that. The row holds nothing but what was there and that change.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_or_value_counts_although_the_log_has_the_row_that_an_older_change_has_left(
        [Values("a delete", "a plain value")] string with, [Values("a plain write", "a delete")] string between, [Values] bool changedBeforeTheEnd, [Values] bool changedLater, [Values] bool commits)
    {
        var it = LeafOfKind("a counter");
        await it.OpenAsync();
        await it.GoOnAsync(1);
        var older = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, older, OldAmount, it.Key);
        if (between == "a delete")
            await it.Leaf.Grain.DeleteAsync(it.Key);
        else
            await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("r16", 16)));
        var replaces = await ReplaceAsync(it, with);
        var changed = 0;
        if (changedBeforeTheEnd)
            await ChangeAsync(BesideAmount);
        await it.CommitAsync(older);
        await StopAndOpenAsync(it);
        if (changedLater)
            await ChangeAsync(LastAmount);

        await (commits ? it.CommitAsync(replaces) : it.AbortAsync(replaces));

        var expected = changed + (commits ? (with == "a delete" ? 0 : PlainAmount) : OldAmount + (between == "a delete" ? 0 : 16));
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected));
        await StopAndOpenAsync(it);
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "opened again");

        Task ChangeAsync(int amount)
        {
            changed += amount;
            return it.WriteAsync(it.Key, amount);
        }
    }
    /// <summary>More changes than are kept beside the batch: nothing is gained by waiting then, and the leaf stores its snapshot.</summary>
    [Test]
    public async Task A_leaf_that_has_given_the_changes_up_stores_its_snapshot([Values] bool isGivenUp)
    {
        var it = LeafOfKind("a counter");
        await it.OpenAsync();
        await it.GoOnAsync(1);
        await it.WriteAsync(it.Key, OldAmount);
        var replaces = await ReplaceAsync(it, "a delete");
        it.Leaf.Stored = null;
        var changes = BPlusLeafGrain.MaxChangesBesideBatch + (isGivenUp ? 1 : 0);
        for (var i = 0; i < changes; i++)
            await it.WriteAsync(it.Key, 1000 + i);

        await ReadOnAndCaptureAsync(it);

        Assert.That(it.Leaf.Stored is not null, Is.EqualTo(isGivenUp));
        await StopAndOpenAsync(it);
        await it.CommitAsync(replaces);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(Enumerable.Range(1000, changes).Sum() + (isGivenUp ? OldAmount : 0)), "no change is lost");
    }

    /// <summary>
    /// The leaf waits with its snapshot for two minutes in all. If they are not enough it stores snapshots as before, until it has stored one that
    /// had nothing to wait for. So one batch after the other over the same counter cannot hold back the log.
    /// </summary>
    [Test]
    public async Task A_leaf_waits_for_two_minutes_with_its_snapshot_and_then_not_again_until_one_was_stored_without([Values] bool batchFollowsBatch)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UtcNow);
        var it = LeafOfKind("a counter", clock);
        await it.OpenAsync();
        await it.GoOnAsync(1);
        await ReadOnAndCaptureAsync(it);
        Assert.That(it.Leaf.Stored, Is.Not.Null, "precondition");
        var amount = 1000;
        var replaces = await ChangeBesideAsync();
        Assert.That(await StoresAsync(), Is.False, "at first");
        clock.Advance(TimeSpan.FromSeconds(70));
        if (batchFollowsBatch)
        {
            await it.CommitAsync(replaces);
            replaces = await ChangeBesideAsync();
        }

        Assert.That(await StoresAsync(), Is.False, "after 70 seconds");
        clock.Advance(TimeSpan.FromSeconds(60));
        Assert.That(await StoresAsync(), Is.True, "after 130 seconds");

        await it.CommitAsync(replaces);
        replaces = await ChangeBesideAsync();
        Assert.That(await StoresAsync(), Is.True, "the next batch does not make it wait anew");

        await it.CommitAsync(replaces);
        Assert.That(await StoresAsync(), Is.True, "with nothing to wait for");
        await ChangeBesideAsync();
        Assert.That(await StoresAsync(), Is.False, "from then on it waits again");

        async Task<Guid> ChangeBesideAsync()
        {
            var batch = await ReplaceAsync(it, "a plain value");
            await it.WriteAsync(it.Key, ++amount);
            return batch;
        }

        async Task<bool> StoresAsync()
        {
            await it.WriteAsync(DeferredWorkKey(0, 70), ++amount);
            var before = it.Leaf.Stored;
            await ReadOnAndCaptureAsync(it);
            return !ReferenceEquals(before, it.Leaf.Stored);
        }
    }

    /// <summary>The snapshot that the leaf did not store is stored once the batch has ended, without anybody asking for it.</summary>
    [Test]
    public async Task A_snapshot_that_had_to_wait_for_a_batch_is_stored_after_its_end()
    {
        var it = LeafOfKind("a counter");
        await it.OpenAsync();
        await it.GoOnAsync(1);
        await ReadOnAndCaptureAsync(it);
        var replaces = await ReplaceAsync(it, "a delete");
        await it.WriteAsync(it.Key, BesideAmount);
        var before = it.Leaf.Stored;
        await ReadOnAndCaptureAsync(it);
        Assert.That(it.Leaf.Stored, Is.SameAs(before), "precondition: it waits");

        await it.Leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
        Assert.That(it.Leaf.Stored, Is.SameAs(before), "the batch is still open");
        await it.CommitAsync(replaces);
        await it.Leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None);

        Assert.That(it.Leaf.Stored, Is.Not.SameAs(before));
    }

    /// <summary>
    /// The leaf does not wait for its next regular attempt, which can be minutes away. That one would meet the next batch over the same counter with
    /// the time over, although the leaf had not waited for this one, and would store the change beside it.
    /// </summary>
    [Test]
    public async Task The_end_of_a_batch_has_the_leaf_store_the_snapshot_that_had_to_wait([Values("a delete", "a plain value")] string with, [Values] bool commits)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UtcNow);
        var it = LeafOfKind("a counter", clock);
        it.Leaf.Timers = [];
        await it.OpenAsync();
        await it.GoOnAsync(1);
        await it.WriteAsync(it.Key, OldAmount);
        await ReadOnAndCaptureAsync(it);
        var first = await ReplaceAsync(it, with);
        await it.WriteAsync(it.Key, BesideAmount);
        var before = it.Leaf.Stored;
        await ReadOnAndCaptureAsync(it);
        Assert.That(it.Leaf.Stored, Is.SameAs(before), "precondition: it waits");

        await (commits ? it.CommitAsync(first) : it.AbortAsync(first));
        foreach (var due in it.Leaf.Timers.Where(static timer => timer.Options.DueTime == TimeSpan.Zero).ToArray())
            await due.Turn(CancellationToken.None);
        Assert.That(it.Leaf.Stored, Is.Not.SameAs(before), "stored after the end");

        clock.Advance(TimeSpan.FromMinutes(3));
        var second = await ReplaceAsync(it, with);
        await it.WriteAsync(it.Key, LastAmount);
        await ReadOnAndCaptureAsync(it);
        await StopAndOpenAsync(it);
        await it.CommitAsync(second);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(LastAmount + (with == "a delete" ? 0 : PlainAmount)));
    }

    /// <summary>A leaf over its limit divides when a snapshot is asked for, and stores it as before. Growing leaves are the greater risk.</summary>
    [Test]
    public async Task A_leaf_that_has_to_divide_does_not_wait_for_a_batch()
    {
        var it = LeafOfKind("a counter");
        await it.OpenAsync();
        await it.GoOnAsync(1);
        await it.PadAsync();
        await ReadOnAndCaptureAsync(it);
        await ReplaceAsync(it, "a delete");
        await it.WriteAsync(it.Key, BesideAmount);
        var before = it.Leaf.Stored;
        it.Leaf.MaxLeafBytes = 1_024;
        await StopAndOpenAsync(it);

        await it.Leaf.Grain.CaptureSnapshotAsync();

        Assert.That(it.Leaf.Row.HighKeyExclusive, Is.Not.Null, "it divides");
        Assert.That(it.Leaf.Stored, Is.Not.SameAs(before), "and stores what is left");
    }
}