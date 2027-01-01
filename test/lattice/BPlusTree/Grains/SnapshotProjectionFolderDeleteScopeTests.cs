using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A copy made from the log settles deletes and batches as the leaf did (#7006).</summary>
[TestFixture]
public sealed class SnapshotProjectionFolderDeleteScopeTests
{
    private const string TreeId = "t";

    /// <summary>The copy reads the prepare, then the held-back records in this order.</summary>
    [Test]
    public void A_batch_settled_before_the_delete_stays_deleted_and_one_settled_after_it_stays(
        [Values] bool counter, [Values] bool range, [Values] bool batchWasOpen, [Values] bool commitReadFirst)
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(TreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(TreeId, shapes);
        var batch = Guid.NewGuid();
        folder.Apply(new LatticeMutation
        {
            TreeId = TreeId,
            Kind = MutationKind.Set,
            Key = "k",
            TransactionId = batch,
            IsPrepared = true,
            PrepareStampOriginal = true,
            Value = counter ? null : [3],
            Delta = counter ? Delta(3) : null,
            Mode = counter ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister,
            Timestamp = Hlc(10),
        });
        var delete = new LatticeMutation
        {
            TreeId = TreeId,
            Kind = range ? MutationKind.DeleteRange : MutationKind.Delete,
            Key = "k",
            EndExclusiveKey = range ? "l" : null,
            Timestamp = Hlc(20),
            MatchedKeys = range ? [batchWasOpen && !counter ? "ka" : "k"] : null,
            DeleteScope = batchWasOpen && counter ? new() { OpenBatches = [batch] } : DeleteScope.NoneOpen,
        };
        var commit = new LatticeMutation { TreeId = TreeId, Kind = MutationKind.TxCommit, TransactionId = batch, Timestamp = Hlc(15) };

        // A single delete is not held back; it is applied as it is read.
        List<LatticeMutation> held = commitReadFirst ? [commit, delete] : [delete, commit];
        if (!range)
        {
            folder.Apply(delete);
            held = [commit];
        }

        foreach (var mutation in folder.InApplyOrder(held))
            folder.Apply(mutation);

        var live = folder.Entries.TryGetValue("k", out var row) && !row.IsTombstone;
        Assert.That(live, Is.EqualTo(batchWasOpen && (range || counter)));
    }

    /// <summary>The counter was newer than the delete when that reached the leaf, which kept all of it.</summary>
    [Test]
    public void A_counter_that_outlived_the_delete_is_copied_whole([Values] bool range)
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(TreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(TreeId, shapes);
        LatticeMutation Change(long amount, long at) => new()
        {
            TreeId = TreeId, Kind = MutationKind.Set, Key = "k", Delta = Delta(amount, $"r{at}"), Mode = LatticeMergeMode.GCounter, Timestamp = Hlc(at),
        };
        folder.Apply(Change(2, 10));
        folder.Apply(new LatticeMutation
        {
            TreeId = TreeId,
            Kind = range ? MutationKind.DeleteRange : MutationKind.Delete,
            Key = "k",
            EndExclusiveKey = range ? "l" : null,
            Timestamp = Hlc(20),
            MatchedKeys = range ? ["ka"] : null,
            DeleteScope = range ? DeleteScope.NoneOpen : new() { SparedKeys = ["k"] },
        });
        folder.Apply(Change(5, 25));

        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(folder.Entries["k"].Value!)).Value, Is.EqualTo(7));
    }

    /// <summary>
    /// A shard split copied the counter in while an increase was being logged (#7038), and two
    /// increases stand in the log in the other order (#7036): all of them count.
    /// </summary>
    [Test]
    public void Amounts_that_were_logged_at_the_same_time_all_count([Values] bool sawNoRow)
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(TreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(TreeId, shapes);
        LatticeMutation Change(long amount, long at) => new()
        {
            TreeId = TreeId, Kind = MutationKind.Set, Key = "k", Delta = Delta(amount, $"r{at}"), Mode = LatticeMergeMode.GCounter, Timestamp = Hlc(at),
        };
        var copied = CrdtShape.ForGCounter().CreateEmpty();
        CrdtShape.ForGCounter().MergeDelta(copied, new GCounterDelta { Increments = new Dictionary<string, long> { ["other"] = 10 } });
        folder.Apply(Change(5, 25));
        folder.Apply(Change(2, 20));
        folder.Apply(new LatticeMutation
        {
            TreeId = TreeId, Kind = MutationKind.Set, Key = "k", Value = CrdtShape.ForGCounter().SerializeState(copied), Timestamp = Hlc(30),
            IsMerge = true, IsMigrated = sawNoRow, JoinedAs = sawNoRow ? LatticeMergeMode.LwwRegister : LatticeMergeMode.GCounter,
        });

        long Held() => ((GCounter)CrdtShape.ForGCounter().DeserializeState(folder.Entries["k"].Value!)).Value;
        Assert.That(Held(), Is.EqualTo(17));

        // Deleted at 40 on the old shard; the range delete itself comes last. A later pass of the copy brings what is there now.
        folder.Apply(new LatticeMutation
        {
            TreeId = TreeId, Kind = MutationKind.Set, Key = "k", Value = CrdtShape.ForGCounter().SerializeState(copied), Timestamp = Hlc(50),
            IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.LwwRegister, BuildsOnDelete = Hlc(40),
        });
        Assert.That(Held(), Is.EqualTo(10));
        Assert.That(folder.GetMode("k"), Is.EqualTo(LatticeMergeMode.GCounter));
    }

    /// <summary>
    /// The rows the copy starts from are ahead of the log it reads (#7036): a change that was deleted
    /// since stays deleted, one that names the delete counts, and so does one that landed late.
    /// </summary>
    [TestCase(20L, 0L, false, 8)]
    [TestCase(20L, 0L, true, 10)]
    [TestCase(null, 0L, false, 10)]
    [TestCase(null, 15L, false, 8)]
    [TestCase(null, 5L, false, 10)]
    [TestCase(null, null, false, 8, Description = "from an older build")]
    [TestCase(null, 0L, false, 8, 1, Description = "logged by the shard the row was copied from")]
    public void An_older_change_counts_only_if_it_was_not_deleted_since(long? deletedAt, long? unknownUpTo, bool namesTheDelete, int expected, int shard = 0)
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(TreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(TreeId, shapes);
        var held = (GCounter)CrdtShape.ForGCounter().CreateEmpty();
        CrdtShape.ForGCounter().MergeDelta(held, new GCounterDelta { Increments = new Dictionary<string, long> { ["kept"] = 8 } });
        folder.SeedRow("k", new() { Value = CrdtShape.ForGCounter().SerializeState(held), Timestamp = Hlc(30) }, LatticeMergeMode.GCounter);
        folder.SeedDeletes(deletedAt is { } at ? new() { ["k"] = Hlc(at) } : null, unknownUpTo is { } limit ? Hlc(limit) : null, shard);

        folder.Apply(new LatticeMutation
        {
            TreeId = TreeId, Kind = MutationKind.Set, Key = "k", Delta = Delta(2, "older"), Mode = LatticeMergeMode.GCounter,
            Timestamp = Hlc(10), BuildsOnDelete = namesTheDelete ? Hlc(20) : null,
        });

        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(folder.Entries["k"].Value!)).Value, Is.EqualTo(expected));
    }

    /// <summary>A change can carry the stamp of the delete it names, and must not lose to it (#7036).</summary>
    [TestCase(0, 1)]
    [TestCase(1, 1)]
    [TestCase(1, 2)]
    [TestCase(2, 1)]
    public void A_change_just_above_a_delete_counts(int named, int stamped)
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(TreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(TreeId, shapes);
        LatticeMutation Change(long amount, HybridLogicalClock stamp, HybridLogicalClock? delete) => new()
        {
            TreeId = TreeId, Kind = MutationKind.Set, Key = "k", Delta = Delta(amount, $"r{amount}"), Mode = LatticeMergeMode.GCounter, Timestamp = stamp, BuildsOnDelete = delete,
        };

        folder.Apply(Change(2, Hlc(10), null));
        folder.Apply(Change(3, Hlc(20) with { Counter = stamped }, Hlc(20) with { Counter = named }));

        var row = folder.Entries["k"];
        Assert.That(row.IsTombstone, Is.False);
        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(row.Value!)).Value, Is.EqualTo(3));
    }

    /// <summary>docs/lattice/ttl.md: "A durable (no-TTL) CRDT write leaves any existing expiry unchanged." So with a batch's counter that came without a prepare, as on the open leaf.</summary>
    [Test]
    public void A_counter_a_batch_brings_is_joined_and_leaves_the_expiry_as_it_is()
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(TreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(TreeId, shapes);
        var brought = (GCounter)CrdtShape.ForGCounter().CreateEmpty();
        CrdtShape.ForGCounter().MergeDelta(brought, new GCounterDelta { Increments = new Dictionary<string, long> { ["other"] = 10 } });
        folder.Apply(new LatticeMutation { TreeId = TreeId, Kind = MutationKind.Set, Key = "k", Delta = Delta(5), Mode = LatticeMergeMode.GCounter, Timestamp = Hlc(12), ExpiresAtTicks = 99 });
        folder.Apply(new LatticeMutation
        {
            TreeId = TreeId, Kind = MutationKind.Set, Key = "k", Value = CrdtShape.ForGCounter().SerializeState(brought), Timestamp = Hlc(11),
            IsBackstop = true, Mode = LatticeMergeMode.GCounter, JoinedAs = LatticeMergeMode.GCounter,
        });

        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(folder.Entries["k"].Value!)).Value, Is.EqualTo(15));
        Assert.That(folder.Entries["k"].ExpiresAtTicks, Is.EqualTo(99));
    }

    [Test]
    public void A_counter_change_of_a_batch_is_added_to_a_row_written_after_its_prepare()
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(TreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(TreeId, shapes);
        var batch = Guid.NewGuid();
        folder.SeedPending(batch, "k", new LwwValue<byte[]> { Timestamp = Hlc(10) }, Delta(3), LatticeMergeMode.GCounter);
        folder.Apply(new LatticeMutation { TreeId = TreeId, Kind = MutationKind.Set, Key = "k", Delta = Delta(5, "other"), Mode = LatticeMergeMode.GCounter, Timestamp = Hlc(12) });

        folder.Apply(new LatticeMutation { TreeId = TreeId, Kind = MutationKind.TxCommit, TransactionId = batch, Timestamp = Hlc(15) });

        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(folder.Entries["k"].Value!)).Value, Is.EqualTo(8));
    }

    private static HybridLogicalClock Hlc(long ticks) => new() { WallClockTicks = ticks };

    private static byte[] Delta(long amount, string replica = "r") =>
        CrdtShape.ForGCounter().SerializeDelta!(new GCounterDelta { Increments = new Dictionary<string, long> { [replica] = amount } });
}
