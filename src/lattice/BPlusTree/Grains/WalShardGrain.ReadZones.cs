namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The WAL shard's read zones (issue #6166): a summary of the offsets each append batch
/// was assigned, so a filtered reader can pass a span that holds no record it keeps
/// without reading it.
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
/// Z1: every offset this activation assigns belongs to exactly one zone, whose
/// <c>[First, Last]</c> contains it: it is noted in the append's allocation step under
/// <see cref="_stateGate"/>, the only place an offset is assigned. A batch takes the
/// lock per entry, so concurrent batches interleave their offsets; each batch extends
/// only its own zone (<see cref="ReadZoneCursor"/>), and zones may overlap. Zones are
/// ordered by <c>First</c>, the order they are opened in.
/// </para>
/// <para>
/// Z2: a zone may hold a record a filter keeps only if it holds a record of a kind no
/// filter excludes, or a keyed record whose key is in the filter's range and whose slot
/// the filter owns. A slot is the key's hash modulo the virtual shard count, so where
/// that count is a multiple of 64 the low six bits of the hash are the slot's bucket;
/// otherwise the bucket test is skipped. A reader with no shard map judges a keyed
/// record by its stamped shard index instead (<see cref="LeafReplayOwnership.StampedShard"/>),
/// so a zone holds a record it keeps only if one of its keyed records is stamped with a
/// shard index congruent to the reader's modulo 64. Every test is conservative, never exact.
/// </para>
/// <para>
/// Z3: a skip of <c>[from, through]</c> answers only below the durable gap-free tail and
/// from the first zone on, and every zone with an offset in it may hold no kept record:
/// <c>through</c> lies below the first offset of every zone that may and reaches
/// <c>from</c>. It ends at a zone's last offset and carries that record routing-only, as
/// recorded at append - its stamped shard index included, so a reader judging by the stamp
/// rejects the marker as it would the record - so it is the filtered read of the span with its intermediate
/// markers elided (condition A-a), less any record the reader's stamped-shard judge
/// rejects, which a replay applies nothing for.
/// </para>
/// <para>
/// Z4: the zones are held in memory only, start empty at activation and are dropped by
/// a failure resync and by an incarnation advance, so they never describe an offset
/// that may be reassigned. A reader below the first zone reads, as before.
/// </para>
/// <para>
/// Memory: one slot of about 80 bytes per zone, the array grown by doubling to
/// <see cref="MaxReadZones"/>, after which adjacent zones merge pairwise, which keeps
/// every offset covered and only widens what a zone may hold. A zone pins up to three
/// key strings. A single-entry append extends the previous single-entry zone, so
/// foreground writes do not open a zone each. No allocation per append once the array
/// exists.
/// </para>
/// </remarks>
internal sealed partial class WalShardGrain
{
    /// <summary>The most zones one shard activation keeps before merging adjacent pairs.</summary>
    internal const int MaxReadZones = 4096;

    private const int InitialReadZones = 64;

    private ReadZone[]? _readZones;
    private int _readZoneCount;

    // Advanced by every fold and reset, so a batch's cursor never names a moved zone.
    private int _readZoneEpoch;

    // The widest Last - First of any zone: a zone reaching an offset starts at most this far below it.
    private long _readZoneMaxSpan;

    /// <summary>One batch's zone: <c>Slot</c> is its index plus one, or zero before the batch has one.</summary>
    internal struct ReadZoneCursor
    {
        public int Slot;
        public int Epoch;
    }

    /// <summary>The offsets one append batch was assigned and what its records may hold.</summary>
    private struct ReadZone
    {
        public long First;
        public long Last;
        public string? MinKey;
        public string? MaxKey;
        public string LastTreeId;
        public string? LastKey;
        public ulong Buckets;
        public ulong StampedShards;
        public int LastShardIndex;
        public MutationKind LastOp;

        /// <summary>The zone holds a record no filter excludes (Z2).</summary>
        public bool Unscoped;

        /// <summary>The zone was opened by a single-entry append.</summary>
        public bool Single;
    }

    /// <summary>Drops every zone (Z4). Called under <see cref="_stateGate"/>, or before any append is admitted.</summary>
    private void ResetReadZonesLocked()
    {
        if (_readZones is not null)
        {
            Array.Clear(_readZones, 0, _readZoneCount);
        }

        _readZoneCount = 0;
        _readZoneMaxSpan = 0;
        _readZoneEpoch++;
    }

    /// <summary>
    /// Records <paramref name="entry"/> at <paramref name="offset"/> (Z1) in the zone of the
    /// batch <paramref name="cursor"/> tracks, opening one for its first entry. A
    /// <paramref name="single"/>-entry append extends the previous zone when that one was
    /// opened by a single-entry append too and ends just below. Called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private void NoteReadZoneLocked(in WalRecord entry, long offset, ref ReadZoneCursor cursor, bool single)
    {
        var zones = _readZones ??= new ReadZone[InitialReadZones];
        if (cursor.Slot > 0 && cursor.Epoch == _readZoneEpoch)
        {
            Extend(ref zones[cursor.Slot - 1], in entry, offset);
            return;
        }

        if (single && _readZoneCount > 0 && zones[_readZoneCount - 1].Single && zones[_readZoneCount - 1].Last == offset - 1)
        {
            Extend(ref zones[_readZoneCount - 1], in entry, offset);
            return;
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

        zones[_readZoneCount] = new ReadZone { First = offset, Last = offset, Single = single, LastTreeId = entry.TreeId };
        Extend(ref zones[_readZoneCount], in entry, offset);
        _readZoneCount++;
        cursor = new ReadZoneCursor { Slot = _readZoneCount, Epoch = _readZoneEpoch };
    }

    private void Extend(ref ReadZone zone, in WalRecord entry, long offset)
    {
        if (offset >= zone.Last)
        {
            zone.Last = offset;
            zone.LastTreeId = entry.TreeId;
            zone.LastKey = entry.Key;
            zone.LastOp = entry.Op;
            zone.LastShardIndex = entry.ShardIndex;
            _readZoneMaxSpan = Math.Max(_readZoneMaxSpan, offset - zone.First);
        }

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
        zone.StampedShards |= 1UL << (entry.ShardIndex & 63);
    }

    /// <summary>
    /// Halves the zones by merging adjacent pairs, so every offset stays covered (Z1) and
    /// a merged zone may hold whatever either did. Advances the epoch, so a batch still
    /// appending opens a fresh zone for its remaining entries. Called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private void FoldReadZonesLocked()
    {
        var zones = _readZones!;
        var kept = 0;
        var span = 0L;
        for (var i = 0; i < _readZoneCount; i += 2)
        {
            var merged = zones[i];
            if (i + 1 < _readZoneCount)
            {
                ref var next = ref zones[i + 1];
                merged.Unscoped |= next.Unscoped;
                if (next.MinKey is not null && (merged.MinKey is null || string.CompareOrdinal(next.MinKey, merged.MinKey) < 0))
                {
                    merged.MinKey = next.MinKey;
                }

                if (next.MaxKey is not null && (merged.MaxKey is null || string.CompareOrdinal(next.MaxKey, merged.MaxKey) > 0))
                {
                    merged.MaxKey = next.MaxKey;
                }

                merged.Buckets |= next.Buckets;
                merged.StampedShards |= next.StampedShards;
                if (next.Last > merged.Last)
                {
                    merged.Last = next.Last;
                    merged.LastTreeId = next.LastTreeId;
                    merged.LastKey = next.LastKey;
                    merged.LastOp = next.LastOp;
                    merged.LastShardIndex = next.LastShardIndex;
                }

                merged.Single = false;
            }

            span = Math.Max(span, merged.Last - merged.First);
            zones[kept++] = merged;
        }

        Array.Clear(zones, kept, _readZoneCount - kept);
        _readZoneCount = kept;
        _readZoneMaxSpan = span;
        _readZoneEpoch++;
        AwaitDiagnostics.Count("wal.read-zone.fold");
    }

    /// <inheritdoc />
    public ValueTask<WalShardPage> SkipUnownedAsync(
        long fromSequence,
        long toSequenceInclusive,
        WalKeyFilter filter,
        int? stampedShard,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        ArgumentOutOfRangeException.ThrowIfNegative(fromSequence);
        EnsureInitialized();

        if (filter.IsUnbounded && stampedShard is null)
        {
            return ValueTask.FromResult(WalShardPage.Empty(fromSequence));
        }

        var limit = Math.Min(toSequenceInclusive, DurableContiguousTailOffset() - 1);
        long through;
        long readThrough;
        string keptBy;
        WalRecord marker;
        lock (_stateGate)
        {
            through = SkippableThroughLocked(fromSequence, limit, in filter, stampedShard, out marker, out readThrough, out keptBy);
        }

        if (through < fromSequence)
        {
            // Nothing to pass: the page reports how far the zone that may hold a kept
            // record reaches, so the caller reads that far before it asks again.
            if (AwaitDiagnostics.Enabled)
            {
                AwaitDiagnostics.Count(readThrough >= fromSequence ? "wal.read-zone.skip.read-first" : "wal.read-zone.skip.unknown");
                AwaitDiagnostics.Count(keptBy);
                if (readThrough >= fromSequence)
                {
                    AwaitDiagnostics.Add("wal.read-zone.skip.read-first.offsets", readThrough - fromSequence + 1);
                }
            }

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

    private const string KeptByNone = "wal.read-zone.kept.none";
    private const string KeptByUnscoped = "wal.read-zone.kept.unscoped";
    private const string KeptByRange = "wal.read-zone.kept.range-only";
    private const string KeptByBucketRange = "wal.read-zone.kept.bucket-and-range";
    private const string KeptByStamped = "wal.read-zone.kept.stamped-and-range";
    private const string KeptByNoZone = "wal.read-zone.kept.no-zone";

    /// <summary>
    /// The highest zone end <c>through</c> in <c>[<paramref name="fromSequence"/>,
    /// <paramref name="limit"/>]</c> such that every zone with an offset in
    /// <c>[fromSequence, through]</c> holds no record <paramref name="filter"/> keeps
    /// (Z2, Z3), with its record routing-only; <c>-1</c> when there is none. Then
    /// <paramref name="readThrough"/> is the end, at most <paramref name="limit"/>, of the
    /// earliest zone reaching <paramref name="fromSequence"/> that may hold a kept record,
    /// or <c>-1</c>, and <paramref name="keptBy"/> names why it may. Called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private long SkippableThroughLocked(
        long fromSequence, long limit, in WalKeyFilter filter, int? stampedShard, out WalRecord marker, out long readThrough, out string keptBy)
    {
        marker = default!;
        readThrough = -1;
        keptBy = KeptByNoZone;
        var zones = _readZones;
        var count = _readZoneCount;
        if (zones is null || count == 0 || fromSequence > limit || zones[0].First > fromSequence)
        {
            return -1;
        }

        // Zones are ordered by First, and none reaching fromSequence starts more than the
        // widest span below it.
        var start = FirstZoneAtOrAbove(zones, count, fromSequence - _readZoneMaxSpan);
        var buckets = OwnedBuckets(in filter);
        var stamped = stampedShard is int shard ? 1UL << (shard & 63) : ulong.MaxValue;

        // The first offset of the earliest zone that may hold a kept record and reaches fromSequence.
        var keptFirst = long.MaxValue;
        for (var i = start; i < count; i++)
        {
            ref readonly var zone = ref zones[i];
            if (zone.First > limit || zone.First >= keptFirst)
            {
                break;
            }

            if (zone.Last >= fromSequence && MayHoldKept(in zone, in filter, buckets, stamped))
            {
                keptFirst = zone.First;
                readThrough = Math.Min(zone.Last, limit);
                keptBy = zone.Unscoped ? KeptByUnscoped
                    : stamped != ulong.MaxValue ? KeptByStamped
                    : buckets == ulong.MaxValue ? KeptByRange
                    : KeptByBucketRange;
            }
        }

        var bound = Math.Min(limit, keptFirst - 1);
        var through = -1L;
        var found = -1;
        for (var i = start; i < count; i++)
        {
            ref readonly var zone = ref zones[i];
            if (zone.First > bound)
            {
                break;
            }

            if (zone.Last >= fromSequence && zone.Last <= bound && zone.Last > through)
            {
                through = zone.Last;
                found = i;
            }
        }

        if (found >= 0)
        {
            ref readonly var last = ref zones[found];
            // The stamped shard rides with the marker: a reader that judges by it rejects
            // the marker as it would the record, where a defaulted index could match its own.
            marker = new WalRecord { TreeId = last.LastTreeId, Op = last.LastOp, Key = last.LastKey, ShardIndex = last.LastShardIndex };
            keptBy = KeptByNone;
        }

        return through;
    }

    private static int FirstZoneAtOrAbove(ReadZone[] zones, int count, long offset)
    {
        int lo = 0, hi = count;
        while (lo < hi)
        {
            var mid = (lo + hi) >>> 1;
            if (zones[mid].First < offset)
            {
                lo = mid + 1;
            }
            else
            {
                hi = mid;
            }
        }

        return lo;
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

    private static bool MayHoldKept(in ReadZone zone, in WalKeyFilter filter, ulong ownedBuckets, ulong stampedShards) =>
        zone.Unscoped
        || ((zone.Buckets & ownedBuckets) != 0
            && (zone.StampedShards & stampedShards) != 0
            && (filter.HighKeyExclusive is null || string.CompareOrdinal(zone.MinKey, filter.HighKeyExclusive) < 0)
            && (filter.LowKeyInclusive is null || string.CompareOrdinal(zone.MaxKey, filter.LowKeyInclusive) >= 0));

    /// <summary>Notes a batch entry as the allocation step would; test seam.</summary>
    internal void NoteReadZoneForTesting(WalRecord entry, long offset, ref ReadZoneCursor cursor)
    {
        lock (_stateGate)
        {
            NoteReadZoneLocked(in entry, offset, ref cursor, single: false);
        }
    }

    /// <summary>Answers a skip query over the zones alone, without the durable-tail clamp; test seam.</summary>
    internal (long Through, long ReadThrough) SkippableThroughForTesting(long fromSequence, long limit, WalKeyFilter filter, int? stampedShard = null)
    {
        lock (_stateGate)
        {
            var through = SkippableThroughLocked(fromSequence, limit, in filter, stampedShard, out _, out var readThrough, out _);
            return (through, readThrough);
        }
    }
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
