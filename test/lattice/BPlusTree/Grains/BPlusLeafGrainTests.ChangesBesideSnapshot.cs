using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf stores a snapshot while a batch that replaces a key is open and somebody has changed the key beside it. The leaf then stops, and opens from
/// that snapshot (issue #7182).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly string[] KindsChangedBeside = ["a counter", "a set", "a map"];

    private static DeletedBatchLeaf LeafOfKind(string kind) =>
        new(kind == "a counter" ? LatticeMergeMode.GCounter : LatticeMergeMode.OrSet, false, 1, 0) { Undeclared = true, WritesWholeValues = kind == "a map" };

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

    /// <summary>The leaf stores a snapshot, with an open batch and a change beside it.</summary>
    private static async Task StoreSnapshotBesideBatchAsync(DeletedBatchLeaf it)
    {
        var projection = (ILeafProjection)it.Leaf.Grain;
        await projection.SetCheckpointOffsetAsync(Math.Max(0, await projection.GetCheckpointOffsetAsync()), CancellationToken.None);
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

    /// <summary>
    /// The leaf does not wait with its snapshot for the batch, however many changes come beside it: the snapshot tells what the batch leaves of the row.
    /// </summary>
    [Test]
    public async Task A_leaf_stores_its_snapshot_beside_an_open_batch_and_loses_nothing(
        [Values("a delete", "a plain value")] string with, [Values(1, BPlusLeafGrain.MaxChangesBesideBatch, BPlusLeafGrain.MaxChangesBesideBatch + 1, 3 * BPlusLeafGrain.MaxChangesBesideBatch)] int changes)
    {
        var it = LeafOfKind("a counter");
        await it.OpenAsync();
        await it.GoOnAsync(1);
        await it.WriteAsync(it.Key, OldAmount);
        var replaces = await ReplaceAsync(it, with);
        for (var i = 0; i < changes; i++)
            await it.WriteAsync(it.Key, 1000 + i);
        it.Leaf.Stored = null;

        await ReadOnAndCaptureAsync(it);

        Assert.That(it.Leaf.Stored, Is.Not.Null);
        await StopAndOpenAsync(it);
        await it.CommitAsync(replaces);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(Enumerable.Range(1000, changes).Sum() + (with == "a delete" ? 0 : PlainAmount)));
    }

    /// <summary>
    /// What an open batch leaves of the row is said by the row's record, as long as the log's store takes the record then. One of a row that no such batch is open on
    /// says nothing more than before.
    /// </summary>
    [Test]
    public Task The_record_of_a_row_tells_what_an_open_batch_leaves_of_it_as_far_as_it_fits([Values] bool isOpen, [Values(10, 12_000, 30_000)] int length) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var key = KeyIn('q', 0);
        await shard.Root.ApplyCrdtDeltaAsync("other", LatticeMergeMode.OrSet, SingleAddOrSetDelta(new string('x', length)));
        var later = (await shard.Root.GetAsync("other"))!;
        var (change, replaces, value) = (new StoryBatch(1), new StoryBatch(2), new StoryBatch(3));
        change.Values[key] = await PlainAsync(LatticeMergeMode.OrSet, 1);
        change.Changes[key] = (SingleAddOrSetDelta("1"), LatticeMergeMode.OrSet);
        replaces.Values[key] = await PlainAsync(LatticeMergeMode.OrSet, 2);
        value.Values[key] = later;
        await shard.PrepareAsync(change);
        if (isOpen)
            await shard.PrepareAsync(replaces);
        await shard.PrepareAsync(value);
        await EndAsync(value);
        await EndAsync(change);

        var records = shard.Wal.SelectMany(static log => log.Entries).Select(static entry => entry.Mutation).Where(record => record.Key == key && !record.IsPrepared).ToList();
        var row = records.Single(static record => record.IsRowLeftByCommit);
        Assert.That(records.Where(record => record.Timestamp != row.Timestamp && record.DeleteScope?.WhatStays is not null), Is.Empty);
        if (!isOpen)
        {
            Assert.That(row.DeleteScope, Is.Null);
            return;
        }

        var isTooLarge = row.Value!.Length + later.Length > BPlusLeafGrain.MaxRecordBytesWithWhatStays;
        Assert.That(isTooLarge, Is.EqualTo(length == 30_000), "precondition");
        if (isTooLarge)
        {
            Assert.That(row.DeleteScope?.WhatStays, Is.Null);
            return;
        }

        var told = row.DeleteScope!.WhatStays!.Single();
        Assert.That((told.Batch, told.Under?.Value, told.Added, told.OnRow), Is.EqualTo((replaces.Id, later, (LwwValue<byte[]>?)null, (HybridLogicalClock?)row.Timestamp)));

        // The older change goes with the batch, also after an opening.
        var leaf = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        leaf.Crash();
        await shard.ReopenAsync(leaf);
        await EndAsync(replaces);
        Assert.That(await shard.Root.GetAsync(key), Is.EqualTo(later));

        async Task EndAsync(StoryBatch batch)
        {
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }
    });

    /// <summary>However many batches are open on the key, a store that takes 64 KiB for a record takes the row's.</summary>
    [Test]
    public Task The_record_of_a_row_is_no_larger_for_many_open_batches() => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var key = KeyIn('q', 0);
        var change = new StoryBatch(1);
        change.Values[key] = await PlainAsync(LatticeMergeMode.OrSet, 1);
        change.Changes[key] = (SingleAddOrSetDelta("1"), LatticeMergeMode.OrSet);
        await shard.PrepareAsync(change);
        await shard.Root.ApplyCrdtDeltaAsync("other", LatticeMergeMode.OrSet, SingleAddOrSetDelta(new string('x', 30_000)));
        await shard.Root.SetAsync(key, (await shard.Root.GetAsync("other"))!);
        for (var i = 0; i < 400; i++)
        {
            var replaces = new StoryBatch(2);
            replaces.Values[key] = await PlainAsync(LatticeMergeMode.OrSet, 2);
            await shard.PrepareAsync(replaces);
        }

        await shard.DecideAsync(change, committed: true);
        await shard.EndAsync(change, logs: true);

        var row = shard.Wal.SelectMany(static log => log.Entries).Select(static entry => entry.Mutation).Single(record => record.Key == key && record.IsRowLeftByCommit);
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        Assert.That(row.DeleteScope!.WhatStays, Is.Not.Empty, "precondition");
        Assert.That(services.GetRequiredService<Serializer>().SerializeToArray(row), Has.Length.LessThan(64 * 1024));
    });

    /// <summary>
    /// Many batches that delete a large set are open, and it is changed beside them. The snapshot says of each what stays, up to a limit for all. Those that it says
    /// nothing of take nothing out, so what was confirmed stays.
    /// </summary>
    [Test]
    public async Task A_snapshot_tells_what_open_batches_leave_up_to_a_limit()
    {
        var it = LeafOfKind("a set");
        await it.OpenAsync();
        await it.GoOnAsync(1);
        await it.WriteAsync(it.Key, OldAmount);
        List<Guid> deletes = [];
        for (var i = 0; i < 10; i++)
            deletes.Add(await ReplaceKeyAsync(it, "a set", "a delete"));
        var large = new string('0', 40_000) + BesideAmount;
        await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.OrSet, SingleAddOrSetDelta(large));

        await ReadOnAndCaptureAsync(it);

        var told = it.Leaf.Stored!.StampsOfBatchesOpenElsewhere!.Where(static one => one.OnRow is not null).ToList();
        Assert.That(told, Has.Count.InRange(1, deletes.Count - 1));
        Assert.That(told.Sum(static one => one.Added!.Value.Value!.Length), Is.LessThanOrEqualTo(BPlusLeafGrain.MaxBytesOfWhatStaysInSnapshot));
        await StopAndOpenAsync(it);
        foreach (var batch in deletes)
            await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(BesideAmount));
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