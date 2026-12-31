using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What a copy that another shard has logged counts for, on the leaf and in a backup alike (issues #7067 and #7131). All shards share the log, and
/// the end of a move can bring a row late to a shard that has given the slot away since. That shard logs it, and a leaf of the new owner reads it.
/// <para>
/// Over what this shard has written, changed or deleted itself it says nothing. Where this shard has nothing or a copy too, the newer of the two
/// counts, whichever was logged first. What this shard does itself after it ends it, also from a clock that is behind: a delete is taken away, a
/// plain write or delete replaces a value, and an increase goes on top of what is left. A running leaf does not read the other's records.
/// </para>
/// </summary>
internal static class OtherShardsCopies
{
    /// <summary>Whether <paramref name="record"/> is a row that was copied, and not what the end of a batch left in the log.</summary>
    internal static bool IsCopy(in LatticeMutation record) =>
        record is { Kind: MutationKind.Set or MutationKind.Delete, IsMerge: true, IsPrepared: false, IsBackstop: false, IsRowLeftByCommit: false };

    /// <summary>
    /// Whether <paramref name="record"/> is a copied plain value that says so: it names itself as what replaced all that is older. Of another shard's late copy that is
    /// not noted. Its stamp says the same, and the note would outlive the row and take away what this shard does after it from a clock that is behind.
    /// </summary>
    internal static bool IsToldPlainValue(in LatticeMutation record) => IsCopy(record) && record.BuildsOnDelete == record.Timestamp;

    /// <summary>
    /// Whether a batch's plain value that was prepared at <paramref name="preparedAt"/> can still count under this shard's newer <paramref name="copy"/>. A delete or a plain value has
    /// replaced it. What was added to a counter, set or map since lies on top of it, and the sum does not say whether the value is in it, so the batch's end has to be read.
    /// </summary>
    /// <param name="copy">The copy.</param>
    /// <param name="preparedAt">The stamp of the batch's value.</param>
    /// <param name="declared">The kind that the tree declares, for a copy that does not say its own: one that a silo of v10.6.0 has sent.</param>
    internal static bool MayCountUnder(in LatticeMutation copy, HybridLogicalClock preparedAt, LatticeMergeMode? declared) =>
        copy is { Kind: MutationKind.Set, IsTombstone: false } && copy.Timestamp > preparedAt && !IsToldPlainValue(copy)
        && (copy is { JoinedAs: LatticeMergeMode.LwwRegister, KnowsDeletes: false } ? declared : copy.JoinedAs ?? declared) is not (null or LatticeMergeMode.LwwRegister);

    /// <summary>
    /// Whether another shard's <paramref name="record"/> is passed over: the row here is what this shard has done itself. What the end of a batch brought there
    /// may have nothing else to say it here, and is joined with a counter, set or map.
    /// <para>
    /// A late copy of a counter, set or map says nothing over a copy either. A move takes the last page of a row after the slot has been sealed, so all that was
    /// added there is in it or was passed on by itself, and all that is sent later is no more than that. Its amounts would come back over a delete,
    /// or be added to a plain value that replaced them. If this shard has the slot again, the copy it came back with is newer still.
    /// </para>
    /// A record with the stamp of the <paramref name="row"/> is that very row: the other shard has taken it over, and since this one has the slot, it is a copy that came back.
    /// Unless the two cannot be one row. A shard gives a late counter the next stamp above its own row, and this shard, whose clock goes on from there too, can have given
    /// the same one to a write.
    /// <para>
    /// What the end of a batch has left in the other shard's row says nothing over a newer row. The other shard can have given the slot away with the batch open, and ends it on
    /// its old row all the same, which would be joined with what came after that row. Over the copy of that old row it counts, since it is newer.
    /// </para>
    /// </summary>
    internal static bool IsPassedOver(in LatticeMutation record, bool hasRow, bool isStillACopy, bool isCrdt, in LwwValue<byte[]> row)
    {
        if (!hasRow)
            return false;
        if (record is { IsRowLeftByCommit: true, IsBackstop: false })
            return record.Timestamp < row.Timestamp;
        if (!record.IsMerge)
            return false;
        var isCounter = record.JoinedAs is not (null or LatticeMergeMode.LwwRegister);
        if (record.Timestamp == row.Timestamp && (isStillACopy || !IsCopy(record)
            || (row.IsTombstone == (record.IsTombstone || record.Kind == MutationKind.Delete) && (isCrdt ? !IsToldPlainValue(record) : !isCounter))))
            return false;
        if (!IsCopy(record))
            return !isStillACopy && !isCrdt;
        return !isStillACopy || (record is { Kind: MutationKind.Set, IsTombstone: false } && (isCrdt || isCounter));
    }

    /// <summary>
    /// Whether this shard's own write or delete had lost to a newer row when it was logged. One that brings its stamp along, as a call that is repeated does, can lose to a late
    /// copy that the leaf had read. Without the word it would look like one that was taken by a leaf that had not read it, and that counts.
    /// </summary>
    internal static bool HadLost(in LatticeMutation record) => record is { IsMerge: false, DeleteScope.SparedKeys: not null, Kind: MutationKind.Set or MutationKind.Delete };

    /// <summary>
    /// Whether the row is a copy once a copy, <paramref name="record"/>, has been applied to it. The record's own mark does not say so in two cases. A slot
    /// that comes back is copied at the stamps of the rows, and a counter without the mark: of two that are equal the marked one stays, as in
    /// <see cref="LwwValue{T}.Merge"/>, and that is the one the shard in between has logged. And a shard that had written the row itself logs a late copy
    /// of it without the mark, which makes it no write of this one.
    /// </summary>
    internal static bool LeavesACopy(in LatticeMutation record, bool isOtherShards, bool hasRow, bool isStillACopy, HybridLogicalClock row)
    {
        if (!hasRow)
            return record.IsMigrated;
        if (record.Timestamp == row)
            return record.IsMigrated || isStillACopy;
        return isOtherShards || record.Timestamp < row ? isStillACopy : record.IsMigrated;
    }

    /// <summary>
    /// Whether the <paramref name="row"/>, known only from another shard, is taken away before what this shard has done itself is applied, with the
    /// stamp <paramref name="own"/>. A plain write or delete that is newer replaces it anyway.
    /// </summary>
    internal static bool EndsBefore(HybridLogicalClock own, bool isPlain, bool isTold, in LwwValue<byte[]> row) => row.IsTombstone || (isTold ? own > row.Timestamp : isPlain && own < row.Timestamp);

    /// <summary>
    /// Whether <paramref name="record"/> is a change of a counter, set or map that the end of a batch brought to a shard which did not know it. If that is the first this shard logged of the key, its leaf held nothing else
    /// until the page came with the rest. Joined with the other shard's older row, the change would lift that row above the value or delete of a batch that ends in the log behind it.
    /// </summary>
    internal static bool IsToldChange(in LatticeMutation record) =>
        record is { IsBackstop: true, IsTombstone: false, JoinedAs: not (null or LatticeMergeMode.LwwRegister) };

    /// <summary>
    /// The delete to note under an increase stamped <paramref name="own"/> that counts alone after another shard's <paramref name="delete"/>: a copy from before
    /// both is not added when it is read again. If this shard's clock was behind, its next increase is older than the delete too and must count, so
    /// no more is noted than what is older than the first one.
    /// </summary>
    internal static HybridLogicalClock DeleteUnder(HybridLogicalClock own, HybridLogicalClock delete)
    {
        var below = own.Counter > 0 ? own with { Counter = own.Counter - 1 } : new HybridLogicalClock { WallClockTicks = own.WallClockTicks - 1, Counter = int.MaxValue };
        return delete < below ? delete : below;
    }
}
