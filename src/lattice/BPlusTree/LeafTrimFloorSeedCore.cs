namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Verified core for seeding a never-checkpointed WAL partition's projection
/// checkpoint at the partition's trim floor (issue #6877).
/// <para>
/// A leaf created after its partition was trimmed through (the trim watermark at
/// or above the newest entry, nothing left to read) can never advance that
/// partition's checkpoint by replay: the checkpoint moves only over entries a
/// replay reads, and there are none. It stays at <c>-1</c>, the never-written
/// release of <see cref="LeafDurablePinCore"/> (which needs a persisted
/// checkpoint <c>&gt;= 0</c>) can never fire, and the leaf publishes the
/// <c>(Zero, -1)</c> block pin, which stops WAL trimming for the whole tree.
/// </para>
/// <para>
/// <b>Why the seed cannot lose data.</b> Every offset at or below a trusted trim
/// watermark is unreadable to every reader, from every start: a replay from
/// <c>-1</c> and a replay from the watermark read exactly the same entries, so a
/// checkpoint at the watermark claims nothing the leaf could ever have applied.
/// The seed is taken only when the replay read nothing at all and the leaf never
/// checkpointed the partition (persisted and scan start both <c>-1</c>): a leaf
/// with a durable checkpoint below the trim is the fall-off case the activation
/// guard and the fall-off detector own, and seeding there would hide it. It is
/// bounded by the newest offset the replay probed, so an offset assigned after
/// the probe is never claimed, and by the watermark rather than the tail, so an
/// unreadable in-flight hole above the watermark is never claimed either.
/// </para>
/// <para>
/// <b>Why the pin invariants still hold.</b> The seed moves only the checkpoint;
/// the published pin is still <see cref="LeafDurablePinCore.Resolve"/>'s, so it
/// stays at or below the PERSISTED checkpoint (issue #3476) and, for a
/// never-written leaf, at or below durable snapshot coverage and only under it
/// (issues #4456 and #4523). Any trim entitlement it yields is at or below the
/// watermark, which the GC has already trimmed, so it authorises no new trim.
/// </para>
/// </summary>
internal static class LeafTrimFloorSeedCore
{
    /// <summary>
    /// Whether a replay of a partition owes the trim-floor probe: the leaf never
    /// checkpointed it, the replay started from the <c>-1</c> sentinel and read
    /// nothing, and the partition has at least one assigned offset. Lets the
    /// caller skip the watermark read on every other replay.
    /// </summary>
    /// <param name="persistedCheckpoint">The partition's persisted checkpoint.</param>
    /// <param name="scanStart">The checkpoint the replay read strictly past.</param>
    /// <param name="scannedThrough">The highest offset the replay scanned, or <paramref name="scanStart"/>.</param>
    /// <param name="newestOffset">The newest offset the replay probed (its head minus one).</param>
    /// <returns><see langword="true"/> when <see cref="Resolve"/> may seed.</returns>
    public static bool NeedsProbe(long persistedCheckpoint, long scanStart, long scannedThrough, long newestOffset)
        => persistedCheckpoint < 0 && scanStart < 0 && scannedThrough <= scanStart && newestOffset >= 0;

    /// <summary>
    /// Resolves the checkpoint to seed the partition at.
    /// </summary>
    /// <param name="persistedCheckpoint">The partition's persisted checkpoint.</param>
    /// <param name="scanStart">The checkpoint the replay read strictly past.</param>
    /// <param name="scannedThrough">The highest offset the replay scanned, or <paramref name="scanStart"/>.</param>
    /// <param name="newestOffset">The newest offset the replay probed (its head minus one).</param>
    /// <param name="trimWatermark">
    /// The partition's trim watermark - the highest offset any trim removed - or
    /// <see langword="null"/> when the shard cannot vouch for one, which seeds
    /// nothing.
    /// </param>
    /// <returns>The offset to seed the checkpoint at, or <c>-1</c> for no seed.</returns>
    public static long Resolve(
        long persistedCheckpoint,
        long scanStart,
        long scannedThrough,
        long newestOffset,
        long? trimWatermark)
    {
        if (!NeedsProbe(persistedCheckpoint, scanStart, scannedThrough, newestOffset)
            || trimWatermark is not { } watermark)
        {
            return -1L;
        }

        var seed = Math.Min(watermark, newestOffset);
        return seed >= 0 ? seed : -1L;
    }
}
