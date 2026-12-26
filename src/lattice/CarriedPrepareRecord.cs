namespace Orleans.Lattice;

/// <summary>
/// Where the newest record of a prepare lies that brought its stamp from another leaf, shard or
/// cluster (issue #7006). See <see cref="DeleteScope.CarriedPreparesUpTo"/>.
/// </summary>
/// <param name="Shard">The shard that logged it.</param>
/// <param name="Partition">The log partition.</param>
/// <param name="Offset">The offset in it.</param>
internal readonly record struct CarriedPrepareRecord(int Shard, int Partition, long Offset)
{
    /// <summary>
    /// Whether the stamp of <paramref name="record"/>, a prepare, is from elsewhere: copied from
    /// another leaf or shard, or from another cluster, whose batches keep their stamp at the commit.
    /// Any other prepare without a marked stamp gets a new one there and is not meant.
    /// </summary>
    public static bool Is(in LatticeMutation record) =>
        record.IsPrepared && Is(record.IsMigrated, record.PrepareStampOriginal, record.OriginClusterId);

    /// <inheritdoc cref="Is(in LatticeMutation)"/>
    public static bool Is(in WalRecord record) =>
        record.IsPrepared && Is(record.IsMigrated, record.PrepareStampOriginal, record.OriginClusterId);

    private static bool Is(bool isMigrated, bool stampIsOriginal, string? origin) =>
        isMigrated || (!stampIsOriginal && !string.IsNullOrEmpty(origin));

    /// <summary>
    /// The record that counts if a reader finds <paramref name="found"/> after this one: the own
    /// shard's, and of one shard the newest.
    /// </summary>
    public CarriedPrepareRecord Or(in CarriedPrepareRecord found, int ownShard) =>
        found.Shard == Shard ? (found.Offset > Offset ? found : this)
        : found.Shard == ownShard ? found : this;
}
