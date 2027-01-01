using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A backup reads a shard's log and holds the ends of the batches back. It has to come to the row that the live leaf has (issue #7131).
/// The records are those that the leaf logs in the story each test tells.
/// </summary>
[TestFixture]
public sealed class SnapshotProjectionFolderBatchRowsTests
{
    private const string TreeId = "t";
    private const int Here = 1;

    /// <summary>
    /// The shard took a batch's plain value over while it was open, and the key was increased after that. The batch's end puts its value under the increase, as for one that was prepared here. The backup went
    /// by the stamp of the prepare, which is older than the row, and had the increase alone.
    /// </summary>
    [Test]
    public void A_value_that_was_passed_on_lies_under_the_increase_that_came_after_it([Values] bool wasPassedOn, [Values] bool hadARow)
    {
        var batch = Guid.NewGuid();
        var folder = NewFolder();
        if (hadARow)
            folder.Apply(Change("base", 8, at: 5));
        folder.Apply(Prepare(batch, at: 10, value: State(("v", 4)), wasPassedOn));
        folder.Apply(Change("i", 32, at: 20));
        folder.Apply(End(batch, at: 30));

        Assert.That(Amount(folder), Is.EqualTo(36));
    }

    /// <summary>
    /// A newer batch's value has replaced the change of a batch that is decided and has not ended. The leaf has divided before that, so the newer prepare and its row are logged again. What is left of the change
    /// is its prepare, a whole value with an older stamp. The backup stored that over the newer value.
    /// </summary>
    [Test]
    public void A_replaced_change_of_a_batch_that_has_not_ended_leaves_the_newer_value([Values] bool hasDivided)
    {
        var (older, newer) = (Guid.NewGuid(), Guid.NewGuid());
        var value = Prepare(newer, at: 12, value: State(("v", 4)), wasPassedOn: false);
        var folder = NewFolder();
        folder.Apply(PrepareChange(older, "b", 2, at: 10));
        folder.Apply(value);
        if (hasDivided)
        {
            folder.Apply(Row(State(("b", 2)), at: 11) with { IsMerge = true, IsMigrated = true, KnowsDeletes = true, JoinedAs = LatticeMergeMode.GCounter });
            folder.Apply(value with { IsMigrated = true });
        }

        folder.Apply(Row(State(("v", 4)), at: 12) with { TransactionId = newer, IsBackstop = true, KnowsDeletes = true, BuildsOnDelete = Hlc(12) });
        folder.CancelChangesBeforeDeletesOf([End(newer, at: 20)]);
        folder.Apply(End(newer, at: 20));
        folder.ResolvePendingAgainst(new Dictionary<Guid, TxStatus> { [older] = TxStatus.Committed }, null);

        Assert.That(Amount(folder), Is.EqualTo(4));
    }

    /// <summary>The row that a batch's change has left is logged, and a plain write has replaced it. The batch's end, which is read after that, does not add the change once more.</summary>
    [Test]
    public void A_change_that_is_in_a_logged_row_is_not_added_to_the_value_that_replaced_it([Values] bool wasPassedOn)
    {
        var batch = Guid.NewGuid();
        var folder = NewFolder();
        folder.Apply(PrepareChange(batch, "b", 2, at: 10) with { PrepareStampOriginal = !wasPassedOn, IsMigrated = wasPassedOn });
        folder.Apply(Row(State(("b", 2)), at: 11) with { TransactionId = batch, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true });
        folder.Apply(Row(State(("t", 4)), at: 30));
        folder.Apply(End(batch, at: 20));

        Assert.That(Amount(folder), Is.EqualTo(4));
    }

    private static SnapshotProjectionFolder NewFolder()
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(TreeId, CrdtShape.ForGCounter());
        return new SnapshotProjectionFolder(TreeId, shapes) { Shard = Here };
    }

    private static LatticeMutation Row(byte[] value, long at) =>
        new() { TreeId = TreeId, Kind = MutationKind.Set, Key = "k", ShardIndex = Here, Value = value, Timestamp = Hlc(at) };

    private static LatticeMutation Change(string replica, long amount, long at) => new()
    {
        TreeId = TreeId, Kind = MutationKind.Set, Key = "k", ShardIndex = Here, Delta = Delta(replica, amount), Mode = LatticeMergeMode.GCounter, Timestamp = Hlc(at), KnowsDeletes = true,
    };

    private static LatticeMutation Prepare(Guid batch, long at, byte[] value, bool wasPassedOn) => Row(value, at) with
    {
        TransactionId = batch, IsPrepared = true, PrepareStampOriginal = true, IsMigrated = wasPassedOn, ValueOrder = BatchValueOrder.ByPrepares,
    };

    private static LatticeMutation PrepareChange(Guid batch, string replica, long amount, long at) => Row(State((replica, amount)), at) with
    {
        TransactionId = batch, IsPrepared = true, PrepareStampOriginal = true, Delta = Delta(replica, amount), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = HybridLogicalClock.Zero,
    };

    private static LatticeMutation End(Guid batch, long at) =>
        new() { TreeId = TreeId, Kind = MutationKind.TxCommit, TransactionId = batch, ShardIndex = Here, Timestamp = Hlc(at) };

    private static long? Amount(SnapshotProjectionFolder folder) => folder.Entries.TryGetValue("k", out var row) && row is { IsTombstone: false, Value: { } value }
        ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value : null;

    private static byte[] State(params (string Replica, long Amount)[] parts)
    {
        var counter = new GCounter();
        foreach (var (replica, amount) in parts)
            counter.Increment(replica, amount);
        return CrdtShape.ForGCounter().SerializeState(counter);
    }

    private static byte[] Delta(string replica, long amount) =>
        CrdtShape.ForGCounter().SerializeDelta!(new GCounterDelta { Increments = new Dictionary<string, long> { [replica] = amount } });

    private static HybridLogicalClock Hlc(long ticks) => new() { WallClockTicks = ticks };
}
