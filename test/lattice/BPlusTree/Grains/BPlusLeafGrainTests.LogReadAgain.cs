using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// An open leaf reads its log again beside live writes. It meets the prepare of a batch that ended long ago, and a plain
/// value or a delete can land before it meets that batch's end.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task An_old_change_is_not_added_to_what_lands_while_the_leaf_reads_its_log_again(
        [Values("one write", "many writes", "a batch's value", "a delete", "a batch's delete")] string lands,
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values("no snapshot", "a snapshot after it", "a snapshot at every read")] string snapshots,
        [Values("reads on", "opens from the log", "opens from a snapshot")] string how)
    {
        int? expected = lands.EndsWith("delete") ? null : 7;
        var reads = 0;
        for (var landsAt = 1; landsAt == 1 || landsAt <= reads; landsAt++)
        {
            var it = new DeletedBatchLeaf(mode, range: false, rangeIn: 0, readLast: 1) { Undeclared = true };
            await it.OpenAsync();
            var adds = Guid.NewGuid();
            using (LatticeStagedKindContext.With(it.Key, mode))
                await it.PrepareAsync(adds, 2);
            await it.CommitAsync(adds);
            for (var i = 0; i < 4; i++)
                await it.WriteAsync(DeferredWorkKey(1, 50 + i), 1);

            reads = 0;
            foreach (var wal in it.Leaf.Wal)
            {
                wal.MaxRecordsPerSlice = 1;
                wal.OnRead = async () =>
                {
                    var isNow = ++reads == landsAt;
                    if (isNow)
                        await LandAsync(it);
                    if (snapshots.EndsWith("every read") || (isNow && snapshots.EndsWith("after it")))
                        await StoreSnapshotAsync(it);
                };
            }

            await it.Leaf.Grain.DriveStarvedCheckpointAsync();
            foreach (var wal in it.Leaf.Wal)
                (wal.OnRead, wal.MaxRecordsPerSlice) = (null, int.MaxValue);

            Assert.That(reads, Is.GreaterThan(5), "precondition: the leaf reads its log again");
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"the open leaf, at read {landsAt}");
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), $"{how}, at read {landsAt}");
        }

        async Task LandAsync(DeletedBatchLeaf it)
        {
            var value = await PlainAsync(mode, 7);
            switch (lands)
            {
                case "one write": await it.Leaf.Grain.SetAsync(it.Key, value); return;
                case "many writes": await it.Leaf.Grain.SetManyAsync([new(it.Key, value)]); return;
                case "a delete": await it.Leaf.Grain.DeleteAsync(it.Key); return;
            }

            var batch = Guid.NewGuid();
            if (expected is not null)
            {
                await PrepareAsync(it.Leaf.Grain, batch, value, it.Key);
            }
            else
            {
                LatticeTransactionContext.Set(batch);
                using (LatticePreparedContext.BeginScope())
                    await it.Leaf.Grain.DeleteAsync(it.Key);
                LatticeTransactionContext.Set(Guid.Empty);
            }

            await it.CommitAsync(batch);
        }
    }
}
