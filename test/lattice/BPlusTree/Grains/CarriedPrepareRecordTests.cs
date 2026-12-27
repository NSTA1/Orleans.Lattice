using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// What a delete records about prepares with a stamp from elsewhere, and how it is read back (#7006).
/// </summary>
[TestFixture]
public sealed class CarriedPrepareRecordTests
{
    private static LatticeMutation Prepare(bool isMigrated = false, bool original = true, string? origin = null) => new()
    {
        TreeId = "t", Kind = MutationKind.Set, Key = "k", IsPrepared = true, TransactionId = Guid.NewGuid(),
        IsMigrated = isMigrated, PrepareStampOriginal = original, OriginClusterId = origin,
    };

    [TestCase(true, true, null, true, TestName = "Copied from another leaf or shard")]
    [TestCase(false, false, "cluster-a", true, TestName = "From another cluster")]
    [TestCase(false, true, null, false, TestName = "Stamped here")]
    [TestCase(false, false, null, false, TestName = "Gets a new stamp at its commit")]
    public void Only_a_prepare_that_keeps_a_stamp_from_elsewhere_is_carried(bool isMigrated, bool original, string? origin, bool expected)
    {
        var prepare = Prepare(isMigrated, original, origin);

        Assert.Multiple(() =>
        {
            Assert.That(CarriedPrepareRecord.Is(prepare), Is.EqualTo(expected));
            Assert.That(CarriedPrepareRecord.Is(WalRecordConverter.ToWalRecord(prepare, LatticeMergeMode.LwwRegister, "")), Is.EqualTo(expected));
            Assert.That(CarriedPrepareRecord.Is(prepare with { IsPrepared = false }), Is.False);
        });
    }

    [TestCase(0, 1, 7L, true)]
    [TestCase(0, 1, 8L, false, Description = "It came later.")]
    [TestCase(0, 0, 0L, false, Description = "The leaf knew of none in that partition.")]
    [TestCase(0, 2, 0L, false, Description = "No such partition.")]
    [TestCase(1, 1, 7L, false, Description = "Another shard's leaf took it in.")]
    public void A_delete_had_found_what_lies_at_or_below_its_offset(int shard, int partition, long offset, bool expected)
    {
        var delete = new LatticeMutation
        {
            TreeId = "t", Kind = MutationKind.DeleteRange, Key = "a", EndExclusiveKey = "z", ShardIndex = 0,
            DeleteScope = new() { CarriedPreparesUpTo = [-1, 7] },
        };

        Assert.That(delete.DeleteScope!.HadTakenIn(delete, new(shard, partition, offset)), Is.EqualTo(expected));
    }

    [Test]
    public void A_delete_from_an_older_build_had_found_nothing_it_can_name()
    {
        var delete = new LatticeMutation { TreeId = "t", Kind = MutationKind.Delete, Key = "k", DeleteScope = DeleteScope.NoneOpen };

        Assert.That(delete.DeleteScope!.HadTakenIn(delete, new(0, 0, 0)), Is.False);
    }

    [Test]
    public void The_own_shards_newest_record_counts([Values] bool ownReadFirst)
    {
        CarriedPrepareRecord older = new(2, 0, 5), newer = new(2, 0, 9), other = new(1, 0, 30);
        CarriedPrepareRecord[] read = ownReadFirst ? [newer, older, other] : [other, older, newer];

        Assert.That(read.Aggregate((known, found) => known.Or(found, ownShard: 2)), Is.EqualTo(newer));
    }

    [Test]
    public void The_offsets_survive_the_log_record_and_the_snapshot()
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var record = new WalRecord { TreeId = "t", Op = MutationKind.Delete, Key = "k", DeleteScope = new() { CarriedPreparesUpTo = [-1, 7] } };
        var records = services.GetRequiredService<Serializer<WalRecord>>();
        var blobs = services.GetRequiredService<Serializer<LeafSnapshotBlob>>();

        Assert.Multiple(() =>
        {
            Assert.That(records.Deserialize(records.SerializeToArray(record)).DeleteScope!.CarriedPreparesUpTo, Is.EqualTo(new long[] { -1, 7 }));
            var batch = Guid.NewGuid();
            var blob = blobs.Deserialize(blobs.SerializeToArray(new() { UnstoredWitnesses = [new(batch, ["k"], 7)], CarriedPreparesUpTo = [-1, 7], BatchesOpenElsewhere = new() { ["k"] = [batch] }, StampsOfBatchesOpenElsewhere = [new("k", batch, new() { WallClockTicks = 20 })] }))!;
            Assert.That(blob.CarriedPreparesUpTo, Is.EqualTo(new long[] { -1, 7 }));
            Assert.That(blob.BatchesOpenElsewhere!["k"], Is.EqualTo(new[] { batch }));
            Assert.That(blob.UnstoredWitnesses!.Single().Keys, Is.EqualTo(new[] { "k" }));
            Assert.That(blob.StampsOfBatchesOpenElsewhere, Is.EqualTo(new[] { new BatchOpenElsewhere("k", batch, new() { WallClockTicks = 20 }) }));
        });
    }

    /// <summary>A leaf on a v10.6.0 silo reads the delete, and the snapshot, as if the offsets were not there; and the other way round.</summary>
    [Test]
    public void An_older_silo_skips_the_offsets_and_what_it_wrote_names_none()
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var records = services.GetRequiredService<Serializer<WalRecord>>();
        var olderRecords = services.GetRequiredService<Serializer<RecordWithoutScope>>();
        var blobs = services.GetRequiredService<Serializer<LeafSnapshotBlob>>();
        var olderBlobs = services.GetRequiredService<Serializer<SnapshotWithoutOffsets>>();
        var stamp = new HybridLogicalClock { WallClockTicks = 20 };
        var record = new WalRecord
        {
            TreeId = "t", Op = MutationKind.DeleteRange, Key = "k", Timestamp = stamp, ShardIndex = 2,
            DeleteScope = new() { SparedKeys = ["m"], CarriedPreparesUpTo = [-1, 7] },
        };

        var older = olderRecords.Deserialize(records.SerializeToArray(record));
        var fromOlder = records.Deserialize(olderRecords.SerializeToArray(new() { Op = MutationKind.DeleteRange, Key = "k", Timestamp = stamp, ShardIndex = 2 }));
        var olderBlob = olderBlobs.Deserialize(blobs.SerializeToArray(new() { SnapshotOffset = 5, UnstoredWitnesses = [new(Guid.NewGuid(), ["k"], 7)], CarriedPreparesUpTo = [-1, 7], BatchesOpenElsewhere = new() { ["k"] = [Guid.NewGuid()] }, StampsOfBatchesOpenElsewhere = [new("k", Guid.NewGuid(), stamp)] }));
        var fromOlderBlob = blobs.Deserialize(olderBlobs.SerializeToArray(new() { SnapshotOffset = 5 }));

        Assert.Multiple(() =>
        {
            Assert.That((older.Op, older.Key, older.Timestamp, older.ShardIndex), Is.EqualTo((MutationKind.DeleteRange, "k", stamp, 2)));
            Assert.That((fromOlder.Key, fromOlder.Timestamp, fromOlder.DeleteScope), Is.EqualTo(("k", stamp, (DeleteScope?)null)));
            Assert.That(olderBlob!.SnapshotOffset, Is.EqualTo(5));
            Assert.That((fromOlderBlob!.SnapshotOffset, fromOlderBlob.CarriedPreparesUpTo), Is.EqualTo(((long?)5, (long[]?)null)));
            Assert.That(fromOlderBlob.BatchesOpenElsewhere, Is.Null);
        });
    }

    /// <summary>The members of v10.6.0's log record that say what a delete does.</summary>
    [GenerateSerializer]
    public readonly record struct RecordWithoutScope
    {
        [Id(1)] public MutationKind Op { get; init; }
        [Id(2)] public string Key { get; init; }
        [Id(5)] public HybridLogicalClock Timestamp { get; init; }
        [Id(18)] public int ShardIndex { get; init; }
    }

    /// <summary>The first member of a snapshot, as in every version.</summary>
    [GenerateSerializer]
    public sealed class SnapshotWithoutOffsets
    {
        [Id(0)] public long? SnapshotOffset { get; set; }
    }

    /// <summary>The online snapshot has no log offset for a prepare it was handed with the frozen rows, so that brings it.</summary>
    [Test]
    public void A_copy_removes_a_frozen_batchs_value_only_with_a_delete_that_had_found_it([Values] bool found, [Values] bool counter)
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register("t", CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder("t", shapes) { Shard = 0 };
        var batch = Guid.NewGuid();
        var delta = CrdtShape.ForGCounter().SerializeDelta!(new GCounterDelta { Increments = new Dictionary<string, long> { ["r"] = 3 } });
        folder.SeedPending(
            batch, "k", LwwValue<byte[]>.Create([3], new() { WallClockTicks = 10 }) with { IsMigrated = true }, counter ? delta : null,
            counter ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister, carried: new(0, 0, 5));
        folder.Apply(new()
        {
            TreeId = "t", Kind = MutationKind.DeleteRange, Key = "a", EndExclusiveKey = "z", Timestamp = new() { WallClockTicks = 20 },
            MatchedKeys = ["k"], DeleteScope = new() { CarriedPreparesUpTo = [found ? 5 : 4] },
        });
        folder.Apply(new() { TreeId = "t", Kind = MutationKind.TxCommit, TransactionId = batch, Timestamp = new() { WallClockTicks = 15 } });

        // The delete removed an older value of the key. A plain value that comes later loses to its stamp all the same.
        Assert.That(folder.Entries.TryGetValue("k", out var row) && !row.IsTombstone, Is.EqualTo(!found && counter));
    }
}
