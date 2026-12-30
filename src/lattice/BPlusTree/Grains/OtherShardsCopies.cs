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
    /// Whether another shard's <paramref name="record"/> is passed over: the row here is what this shard has done itself. A counter, set or map is no exception,
    /// for all that was in the other's row had been copied here before. But what the end of a batch left there may have nothing to say it here, and is joined.
    /// A record with the stamp of the <paramref name="row"/> is that very row: the other shard has taken it over, and since this one has the slot, it is a copy that came back.
    /// </summary>
    internal static bool IsPassedOver(in LatticeMutation record, bool hasRow, bool isStillACopy, bool isCrdt, HybridLogicalClock row) =>
        record.IsMerge && hasRow && !isStillACopy && record.Timestamp != row && (!isCrdt || IsCopy(record));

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
    internal static bool EndsBefore(HybridLogicalClock own, bool isPlain, in LwwValue<byte[]> row) => row.IsTombstone || (isPlain && own < row.Timestamp);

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
