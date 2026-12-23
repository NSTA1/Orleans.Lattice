using System.Reflection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6999. The snapshot store after a write of the manifest row that failed. A leaf that opens again takes
/// what the store answers for durable and lets the WAL GC trim up to it, so the store may answer
/// only with what storage holds: the previous snapshot, or the new one if the write landed after all.
/// </summary>
public sealed partial class LeafSnapshotStorageGrainTests
{
    public enum SnapshotShape
    {
        Inline,
        Segmented,
        Staged,
    }

    /// <summary>The stored manifest row, apart from the grain's own memory of it.</summary>
    private sealed class StoredManifest
    {
        private readonly CleanupStore _store;
        private LeafSnapshotBlob _row = new();

        internal StoredManifest(CleanupStore store)
        {
            _store = store;
            store.State.OnWriteState = _ => Store();
            store.State.OnClearState = () => _row = new LeafSnapshotBlob();
            store.State.OnReadState = state =>
            {
                if (FailReads)
                    throw new TimeoutException("injected read fault");
                state.State = Copy(_row);
            };
        }

        internal bool FailReads { get; set; }

        internal void FailNextWrite(bool landed)
        {
            _store.State.BeforeWrite = () =>
            {
                _store.State.BeforeWrite = null;
                if (landed)
                    Store();
                throw new TimeoutException("injected write fault");
            };
        }

        private void Store()
        {
            _row = Copy(_store.State.State);
            _store.State.RecordExistsValue = true;
        }

        private static LeafSnapshotBlob Copy(LeafSnapshotBlob blob) =>
            (LeafSnapshotBlob)typeof(object).GetMethod("MemberwiseClone", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(blob, null)!;
    }

    private static async Task SaveShapeAsync(CleanupStore store, SnapshotShape shape, long offset, byte fill)
    {
        if (shape == SnapshotShape.Inline)
        {
            await store.Grain.SaveAsync(NewBlob(offset, ("k", [fill])), CancellationToken.None);
            return;
        }

        var blob = LargeBlob(offset, fill);
        if (shape == SnapshotShape.Segmented)
        {
            await store.Grain.SaveAsync(blob, CancellationToken.None);
            return;
        }

        await store.Grain.BeginStagedSnapshotAsync(CancellationToken.None);
        LeafSnapshotRow[] all = [.. blob.EnumerateRows()];
        foreach (var rows in all.Chunk(64))
            await store.Grain.StageSnapshotSegmentAsync(LeafSnapshotCodec.Encode(rows), rows.Length, CancellationToken.None);
        blob.EncodedRows = null;
        Assert.That(await store.Grain.CommitStagedSnapshotAsync(blob, CancellationToken.None), Is.True);
    }

    /// <summary>Loads the snapshot and every one of its rows, and returns its offset.</summary>
    private static async Task<long?> LoadWholeSnapshotAsync(CleanupStore store, byte fill)
    {
        var blob = await store.Grain.LoadAsync(CancellationToken.None);
        Assert.That(blob, Is.Not.Null);
        List<LeafSnapshotRow> rows = [.. blob!.EnumerateRows()];
        for (var i = 0; i < blob.SegmentCount; i++)
        {
            var frame = await store.Grain.LoadSegmentFrameAsync(i, CancellationToken.None);
            rows.AddRange([.. new LeafSnapshotBlob { EncodedRows = frame }.EnumerateRows()]);
        }

        Assert.That(rows.Select(row => row.Key), Is.Unique);
        Assert.That(rows, Has.Count.EqualTo(blob.SegmentCount == 0 ? 1 : 256));
        Assert.That(rows.Select(row => row.Value.Value![0]), Has.All.EqualTo(fill), "every row belongs to this snapshot");
        return blob.SnapshotOffset;
    }

    [Test]
    public async Task After_a_failed_save_the_store_answers_with_what_storage_holds([Values] SnapshotShape shape, [Values] bool landed)
    {
        var store = CreateCleanupStore();
        var stored = new StoredManifest(store);
        await SaveShapeAsync(store, shape, 10, fill: 1);
        Assert.That(await LoadWholeSnapshotAsync(store, fill: 1), Is.EqualTo(10));
        Assert.That(store.State.ReadCount, Is.Zero, "nothing is read again while no write has failed");

        stored.FailNextWrite(landed);
        Assert.That(async () => await SaveShapeAsync(store, shape, 20, fill: 2), Throws.InstanceOf<TimeoutException>());

        Assert.That(await LoadWholeSnapshotAsync(store, fill: landed ? (byte)2 : (byte)1), Is.EqualTo(landed ? 20 : 10));
        await store.Grain.LoadAsync(CancellationToken.None);
        Assert.That(store.State.ReadCount, Is.EqualTo(1), "one read settles it");

        await SaveShapeAsync(store, shape, 30, fill: 3);
        Assert.That(await LoadWholeSnapshotAsync(store, fill: 3), Is.EqualTo(30));
        Assert.That(store.StoredSegmentKeys(), Has.Length.EqualTo(store.State.State.SegmentCount), "no segment of an older snapshot is left behind");
    }

    [Test]
    public async Task While_the_row_cannot_be_read_again_the_store_answers_nothing()
    {
        var store = CreateCleanupStore();
        var stored = new StoredManifest(store) { FailReads = true };
        await SaveShapeAsync(store, SnapshotShape.Inline, 10, fill: 1);
        stored.FailNextWrite(landed: false);
        Assert.That(async () => await SaveShapeAsync(store, SnapshotShape.Inline, 20, fill: 2), Throws.InstanceOf<TimeoutException>());

        Assert.That(async () => await store.Grain.LoadAsync(CancellationToken.None), Throws.InstanceOf<TimeoutException>(), "null would mean that there is no snapshot");
        Assert.That(async () => await SaveShapeAsync(store, SnapshotShape.Inline, 20, fill: 2), Throws.InstanceOf<TimeoutException>());

        stored.FailReads = false;
        Assert.That(await LoadWholeSnapshotAsync(store, fill: 1), Is.EqualTo(10));
    }

    /// <summary>
    /// A write that timed out can land after the row was read again. Its manifest then names segments
    /// that a later capture must not have written over.
    /// </summary>
    [Test]
    public async Task Segments_of_a_manifest_whose_write_failed_are_not_written_over([Values(SnapshotShape.Segmented, SnapshotShape.Staged)] SnapshotShape shape)
    {
        var store = CreateCleanupStore();
        var stored = new StoredManifest(store);
        await SaveShapeAsync(store, shape, 10, fill: 1);
        var before = store.StoredSegmentKeys();
        stored.FailNextWrite(landed: false);
        Assert.That(async () => await SaveShapeAsync(store, shape, 20, fill: 2), Throws.InstanceOf<TimeoutException>());
        var unconfirmed = store.StoredSegmentKeys().Except(before).ToDictionary(key => key, key => store.Segments[key].Frame);
        Assert.That(unconfirmed, Is.Not.Empty, "precondition");

        Dictionary<string, byte[]?>? atCommit = null;
        store.State.BeforeWrite = () =>
        {
            atCommit = unconfirmed.Keys.ToDictionary(key => key, key => store.Segments[key].Frame);
            return Task.CompletedTask;
        };
        await SaveShapeAsync(store, shape, 30, fill: 3);

        Assert.That(atCommit, Is.EqualTo(unconfirmed));
    }

    [Test]
    public async Task A_clear_whose_write_failed_is_finished_by_a_retry([Values] SnapshotShape shape, [Values] bool landed)
    {
        var store = CreateCleanupStore();
        var stored = new StoredManifest(store);
        await SaveShapeAsync(store, shape, 10, fill: 1);
        if (shape == SnapshotShape.Inline)
            store.State.ThrowOnClear = new TimeoutException("injected clear fault");
        else
            stored.FailNextWrite(landed);
        Assert.That(async () => await store.Grain.ClearAsync(CancellationToken.None), Throws.InstanceOf<TimeoutException>());

        await store.Grain.ClearAsync(CancellationToken.None);

        Assert.That(store.State.ReadCount, Is.EqualTo(1), "the retry works from the stored row");
        Assert.That(await store.Grain.LoadAsync(CancellationToken.None), Is.Null);
        Assert.That((store.State.RecordExists, store.StoredSegmentKeys().Length), Is.EqualTo((false, 0)));
    }
}
