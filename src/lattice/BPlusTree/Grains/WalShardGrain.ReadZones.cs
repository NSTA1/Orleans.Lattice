namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The WAL shard's read zones (issue #6166): a summary of every contiguous run of
/// offsets this activation assigned, so a filtered reader can pass a span that holds no
/// record it keeps without reading it.
/// </summary>
/// <remarks>
/// <para>
/// A partition is chosen by key hash, so after a bulk seed every leaf's keys sit in
/// every partition, among every other shard's seed. A leaf the seed bore must still
/// read each partition to its birth close, and its filter keeps almost nothing of what
/// it reads: per activation, a span that grows with the seed. A zone records, per
/// append batch, the ordinal span of its keys and which of 64 slot buckets they hash
/// to, so the leaf can be told the span holds none of its keys without anything being
/// read.
/// </para>
/// <para>
/// Z1: a zone covers exactly the offsets it records, contiguously, and every record at
/// them: it is written in the append's allocation step under <see cref="_stateGate"/>,
/// the only place an offset is assigned.
/// </para>
/// <para>
/// Z2: a zone may hold a record a filter keeps only if it holds a record of a kind no
/// filter excludes, or a keyed record whose key is in the filter's range and whose slot
/// the filter owns. A slot is the key's hash modulo the virtual shard count, so where
/// that count is a multiple of 64 the low six bits of the hash are the slot's bucket;
/// otherwise the bucket test is skipped. Both tests are conservative, never exact.
/// </para>
/// <para>
/// Z3: a skip answers only for offsets below the durable gap-free tail, ends at the last
/// offset of a zone, and carries that offset's record routing-only, as recorded at
/// append. It is the filtered read of the skipped span with its intermediate markers
/// elided (condition A-a).
/// </para>
/// <para>
/// Z4: the zones are held in memory only, start empty at activation and are dropped by
/// a failure resync and by an incarnation advance, so they never describe an offset
/// that may be reassigned. A reader below the first zone reads, as before.
/// </para>
/// <para>
/// Memory: one 64-byte slot per zone, the array grown by doubling to
/// <see cref="MaxReadZones"/>, after which adjacent zones merge pairwise, which keeps
/// every offset covered and only widens what a zone may hold. A sorted batch's highest
/// and last keys are one string, so a zone pins about two keys. No allocation per
/// append once the array exists.
/// </para>
/// </remarks>
internal sealed partial class WalShardGrain
{
    /// <summary>The most zones one shard activation keeps before merging adjacent pairs.</summary>
    internal const int MaxReadZones = 4096;

    /// <summary>A batch smaller than this extends the previous small zone rather than opening its own.</summary>
    internal const int MinZoneBatch = 16;

    private const int InitialReadZones = 64;

    private ReadZone[]? _readZones;
    private int _readZoneCount;

    /// <summary>One contiguous run of assigned offsets and what its records may hold.</summary>
    private struct ReadZone
    {
        public long First;
        public long Last;
        public string? MinKey;
        public string? MaxKey;
        public string LastTreeId;
        public string? LastKey;
        public ulong Buckets;
        public MutationKind LastOp;

        /// <summary>The zone holds a record no filter excludes (Z2).</summary>
        public bool Unscoped;

        /// <summary>The zone was opened by a batch smaller than <see cref="MinZoneBatch"/>.</summary>
        public bool Small;
    }

    /// <summary>Drops every zone (Z4). Called under <see cref="_stateGate"/>, or before any append is admitted.</summary>
    private void ResetReadZonesLocked()
    {
        if (_readZones is not null)
        {
            Array.Clear(_readZones, 0, _readZoneCount);
        }

        _readZoneCount = 0;
    }

    /// <summary>
    /// Records <paramref name="entry"/> at <paramref name="offset"/> (Z1). A record that
    /// continues the previous zone's offsets extends it when it continues the same batch
    /// (<paramref name="continueBatch"/>), or when both it and that zone came from small
    /// batches; otherwise it opens a zone. Called under <see cref="_stateGate"/>.
    /// </summary>
    private void NoteReadZoneLocked(in WalRecord entry, long offset, bool continueBatch, bool smallBatch)
    {
        var zones = _readZones ??= new ReadZone[InitialReadZones];
        if (_readZoneCount > 0)
        {
            ref var last = ref zones[_readZoneCount - 1];
            if (last.Last == offset - 1 && (continueBatch || (smallBatch && last.Small)))
            {
                Extend(ref last, in entry, offset);
                return;
            }
        }

        if (_readZoneCount == zones.Length)
        {
            if (zones.Length < MaxReadZones)
            {
                Array.Resize(ref _readZones, zones.Length * 2);
                zones = _readZones;
            }
            else
            {
                FoldReadZonesLocked();
            }
        }

        ref var zone = ref zones[_readZoneCount++];
        zone = new ReadZone { First = offset, Last = offset, Small = smallBatch, LastTreeId = entry.TreeId };
        Extend(ref zone, in entry, offset);
    }

    private static void Extend(ref ReadZone zone, in WalRecord entry, long offset)
    {
        zone.Last = offset;
        zone.LastTreeId = entry.TreeId;
        zone.LastKey = entry.Key;
        zone.LastOp = entry.Op;
        if (entry.Key is not { } key || !WalKeyFilter.IsKeyScoped(entry.Op))
        {
            zone.Unscoped = true;
            return;
        }

        if (zone.MinKey is null || string.CompareOrdinal(key, zone.MinKey) < 0)
        {
            zone.MinKey = key;
        }

        if (zone.MaxKey is null || string.CompareOrdinal(key, zone.MaxKey) > 0)
        {
            zone.MaxKey = key;
        }

        zone.Buckets |= 1UL << ShardMap.GetVirtualSlot(key, 64);
    }

    /// <summary>
    /// Halves the zones by merging adjacent pairs, so every offset stays covered (Z1) and
    /// a merged zone may hold whatever either did. A pair that is not contiguous - only
    /// after a reset, which drops every zone, so never in practice - merges as unscoped,
    /// claiming nothing. Called under <see cref="_stateGate"/>.
    /// </summary>
    private void FoldReadZonesLocked()
    {
        var zones = _readZones!;
        var kept = 0;
        for (var i = 0; i < _readZoneCount; i += 2)
        {
            var merged = zones[i];
            if (i + 1 < _readZoneCount)
            {
                ref var next = ref zones[i + 1];
                merged.Unscoped |= next.Unscoped || next.First != merged.Last + 1;
                if (next.MinKey is not null && (merged.MinKey is null || string.CompareOrdinal(next.MinKey, merged.MinKey) < 0))
                {
                    merged.MinKey = next.MinKey;
                }

                if (next.MaxKey is not null && (merged.MaxKey is null || string.CompareOrdinal(next.MaxKey, merged.MaxKey) > 0))
                {
                    merged.MaxKey = next.MaxKey;
                }

                merged.Buckets |= next.Buckets;
                merged.Last = next.Last;
                merged.LastTreeId = next.LastTreeId;
                merged.LastKey = next.LastKey;
                merged.LastOp = next.LastOp;
                merged.Small = false;
            }

            zones[kept++] = merged;
        }

        Array.Clear(zones, kept, _readZoneCount - kept);
        _readZoneCount = kept;
        AwaitDiagnostics.Count("wal.read-zone.fold");
    }

    /// <inheritdoc />
    public ValueTask<WalShardPage> SkipUnownedAsync(
        long fromSequence,
        long toSequenceInclusive,
        WalKeyFilter filter,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        ArgumentOutOfRangeException.ThrowIfNegative(fromSequence);
        EnsureInitialized();

        if (filter.IsUnbounded)
        {
            return ValueTask.FromResult(WalShardPage.Empty(fromSequence));
        }

        var limit = Math.Min(toSequenceInclusive, DurableContiguousTailOffset() - 1);
        long through;
        long readThrough;
        WalRecord marker;
        lock (_stateGate)
        {
            through = SkippableThroughLocked(fromSequence, limit, in filter, out marker, out readThrough);
        }

        if (through < fromSequence)
        {
            // Nothing to pass: the page reports how far the zone that may hold a kept
            // record reaches, so the caller reads that far before it asks again.
            AwaitDiagnostics.Count(readThrough >= fromSequence ? "wal.read-zone.skip.read-first" : "wal.read-zone.skip.unknown");
            return ValueTask.FromResult(readThrough >= fromSequence
                ? new WalShardPage { Entries = Array.Empty<WalShardSequencedEntry>(), NextSequence = readThrough + 1 }
                : WalShardPage.Empty(fromSequence));
        }

        if (AwaitDiagnostics.Enabled)
        {
            AwaitDiagnostics.Count("wal.read-zone.skip");
            AwaitDiagnostics.Add("wal.read-zone.skip.offsets", through - fromSequence + 1);
        }

        return ValueTask.FromResult(new WalShardPage
        {
            Entries = [new WalShardSequencedEntry { Sequence = through, Entry = marker }],
            NextSequence = through + 1,
        });
    }

    /// <summary>
    /// The last offset of the longest run of contiguous zones from the one holding
    /// <paramref name="fromSequence"/> that ends at or below <paramref name="limit"/> and
    /// holds no record <paramref name="filter"/> keeps (Z2, Z3), with its record
    /// routing-only; <c>-1</c> when there is none, with <paramref name="readThrough"/> the
    /// last offset, at most <paramref name="limit"/>, of the zone holding
    /// <paramref name="fromSequence"/> when that zone may hold a kept record, else <c>-1</c>.
    /// Called under <see cref="_stateGate"/>.
    /// </summary>
    private long SkippableThroughLocked(long fromSequence, long limit, in WalKeyFilter filter, out WalRecord marker, out long readThrough)
    {
        marker = default!;
        readThrough = -1;
        var zones = _readZones;
        var count = _readZoneCount;
        if (zones is null || count == 0 || fromSequence > limit)
        {
            return -1;
        }

        int lo = 0, hi = count - 1, at = -1;
        while (lo <= hi)
        {
            var mid = (lo + hi) >>> 1;
            if (zones[mid].Last < fromSequence)
            {
                lo = mid + 1;
            }
            else
            {
                at = mid;
                hi = mid - 1;
            }
        }

        if (at < 0 || zones[at].First > fromSequence)
        {
            return -1;
        }

        var buckets = OwnedBuckets(in filter);
        var through = -1L;
        var found = -1;
        for (var i = at; i < count; i++)
        {
            ref readonly var zone = ref zones[i];
            if (zone.Last > limit
                || (i > at && zone.First != zones[i - 1].Last + 1)
                || MayHoldKept(in zone, in filter, buckets))
            {
                break;
            }

            through = zone.Last;
            found = i;
        }

        if (found < 0)
        {
            readThrough = Math.Min(zones[at].Last, limit);
        }

        if (found >= 0)
        {
            ref readonly var last = ref zones[found];
            marker = new WalRecord { TreeId = last.LastTreeId, Op = last.LastOp, Key = last.LastKey };
        }

        return through;
    }

    /// <summary>The slot buckets a filter owns any slot in, or every bucket where the buckets cannot tell (Z2).</summary>
    private static ulong OwnedBuckets(in WalKeyFilter filter)
    {
        if (!filter.HasShardConstraint || filter.VirtualShardCount % 64 != 0)
        {
            return ulong.MaxValue;
        }

        var owned = 0UL;
        foreach (var word in filter.OwnedSlots)
        {
            owned |= word;
        }

        return owned;
    }

    private static bool MayHoldKept(in ReadZone zone, in WalKeyFilter filter, ulong ownedBuckets) =>
        zone.Unscoped
        || ((zone.Buckets & ownedBuckets) != 0
            && (filter.HighKeyExclusive is null || string.CompareOrdinal(zone.MinKey, filter.HighKeyExclusive) < 0)
            && (filter.LowKeyInclusive is null || string.CompareOrdinal(zone.MaxKey, filter.LowKeyInclusive) >= 0));

    /// <summary>Merges adjacent zones as a full table would; test seam.</summary>
    internal void FoldReadZonesForTesting()
    {
        lock (_stateGate)
        {
            if (_readZoneCount > 0)
            {
                FoldReadZonesLocked();
            }
        }
    }

    /// <summary>The number of zones held; test seam.</summary>
    internal int ReadZoneCountForTesting
    {
        get
        {
            lock (_stateGate)
            {
                return _readZoneCount;
            }
        }
    }
}
