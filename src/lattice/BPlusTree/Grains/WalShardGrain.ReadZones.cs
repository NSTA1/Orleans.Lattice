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
/// Z1: every offset this activation assigns belongs to exactly one zone, and a zone is a
/// contiguous run of offsets one batch was assigned: it is noted in the append's
/// allocation step under <see cref="_stateGate"/>, the only place an offset is assigned.
/// A batch that waits mid-way (at the pending-flush cap) lets other batches assign the
/// offsets after its last, so it resumes in a new zone (<see cref="ReadZoneCursor"/>)
/// rather than spanning theirs. Zones therefore never overlap and, from the first,
/// cover every offset in order.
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
/// from the first zone on, and passes only zones none of which may hold a kept record.
/// It ends at a zone's last offset and carries that record routing-only, as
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
/// Memory: one slot of about 88 bytes per zone, the array grown by doubling to
/// <see cref="MaxReadZones"/>, after which adjacent zones merge into runs of about equal
/// span, which keeps every offset covered, only widens what a zone may hold, and keeps old
/// history as fine as new. A zone pins up to three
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
        _readZoneEpoch++;
    }

    /// <summary>
    /// Records <paramref name="entry"/> at <paramref name="offset"/> (Z1) in the zone of the
    /// batch <paramref name="cursor"/> tracks while it runs on from that zone's last offset,
    /// opening one otherwise. A <paramref name="single"/>-entry append extends the previous
    /// zone when that one was opened by a single-entry append too and ends just below.
    /// Called under <see cref="_stateGate"/>.
    /// </summary>
    private void NoteReadZoneLocked(in WalRecord entry, long offset, ref ReadZoneCursor cursor, bool single)
    {
        var zones = _readZones ??= new ReadZone[InitialReadZones];
        if (cursor.Slot > 0 && cursor.Epoch == _readZoneEpoch && zones[cursor.Slot - 1].Last == offset - 1)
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

    private static void Extend(ref ReadZone zone, in WalRecord entry, long offset)
    {
        zone.Last = offset;
        zone.LastTreeId = entry.TreeId;
        zone.LastKey = entry.Key;
        zone.LastOp = entry.Op;
        zone.LastShardIndex = entry.ShardIndex;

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
    /// Merges adjacent zones into runs of about equal span (#6166), so every offset stays
    /// covered (Z1), a merged zone may hold whatever its parts did, and old history stays as
    /// fine as new: a zone spans at most a quarter-table's share of the covered offsets, or
    /// one original zone where that alone is wider. Merging every adjacent pair instead
    /// doubled the oldest zones on every fold, so after a long seed a reader owing its
    /// start read thousands of offsets of every shard per zone it could not pass. Leaves
    /// at most about half the table, so folds stay amortised. Advances the epoch, so a
    /// batch still appending opens a fresh zone for its remaining entries. Called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private void FoldReadZonesLocked()
    {
        var zones = _readZones!;
        var count = _readZoneCount;
        var covered = zones[count - 1].Last - zones[0].First + 1;
        var target = Math.Max(1, covered / Math.Max(1, MaxReadZones / 4));
        var kept = 0;
        for (var i = 0; i < count; i++)
        {
            ref var into = ref zones[kept];
            if (i == 0)
            {
                into = zones[0];
                continue;
            }

            ref readonly var next = ref zones[i];
            if ((next.Last - into.First + 1) <= target)
            {
                Merge(ref into, in next);
            }
            else
            {
                zones[++kept] = next;
            }
        }

        kept++;

        // A table of zones each already wider than the target cannot merge by span: halve it.
        if (kept > (MaxReadZones / 4) * 3)
        {
            var halved = 0;
            for (var i = 0; i < kept; i += 2)
            {
                zones[halved] = zones[i];
                if (i + 1 < kept)
                {
                    Merge(ref zones[halved], in zones[i + 1]);
                }

                halved++;
            }

            kept = halved;
        }

        Array.Clear(zones, kept, count - kept);
        _readZoneCount = kept;
        _readZoneEpoch++;
        AwaitDiagnostics.Count("wal.read-zone.fold");
    }

    private static void Merge(ref ReadZone into, in ReadZone next)
    {
        into.Unscoped |= next.Unscoped;
        if (next.MinKey is not null && (into.MinKey is null || string.CompareOrdinal(next.MinKey, into.MinKey) < 0))
        {
            into.MinKey = next.MinKey;
        }

        if (next.MaxKey is not null && (into.MaxKey is null || string.CompareOrdinal(next.MaxKey, into.MaxKey) > 0))
        {
            into.MaxKey = next.MaxKey;
        }

        into.Buckets |= next.Buckets;
        into.StampedShards |= next.StampedShards;
        into.Last = next.Last;
        into.LastTreeId = next.LastTreeId;
        into.LastKey = next.LastKey;
        into.LastOp = next.LastOp;
        into.LastShardIndex = next.LastShardIndex;
        into.Single = false;
    }
    /// <inheritdoc />
    public ValueTask<WalSkipStep[]> SkipUnownedAsync(
        long fromSequence,
        long toSequenceInclusive,
        WalKeyFilter filter,
        int? stampedShard,
        int maxSteps,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        ArgumentOutOfRangeException.ThrowIfNegative(fromSequence);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxSteps, 1);
        EnsureInitialized();

        if (filter.IsUnbounded && stampedShard is null)
        {
            return ValueTask.FromResult(Array.Empty<WalSkipStep>());
        }

        var limit = Math.Min(toSequenceInclusive, DurableContiguousTailOffset() - 1);
        var steps = System.Buffers.ArrayPool<WalSkipStep>.Shared.Rent(Math.Min(maxSteps, MaxSkipPlanSteps));
        var count = 0;
        long passed = 0, readFirst = 0;
        var keptBy = KeptByNoZone;
        try
        {
            // The plan alternates passed spans and spans to read (Z3), so the caller needs
            // one round trip per plan rather than one per span.
            lock (_stateGate)
            {
                var position = fromSequence;
                while (position <= limit && count < Math.Min(maxSteps, MaxSkipPlanSteps))
                {
                    var through = SkippableThroughLocked(position, limit, in filter, stampedShard, out var marker, out var readThrough, out keptBy);
                    if (through >= position)
                    {
                        steps[count++] = new WalSkipStep { First = position, Last = through, Marker = marker };
                        passed += through - position + 1;
                        position = through + 1;
                    }
                    else if (readThrough >= position)
                    {
                        steps[count++] = new WalSkipStep { First = position, Last = readThrough };
                        readFirst += readThrough - position + 1;
                        position = readThrough + 1;
                    }
                    else
                    {
                        break;
                    }
                }
            }

            if (AwaitDiagnostics.Enabled)
            {
                AwaitDiagnostics.Count(count == 0 ? "wal.read-zone.plan.unknown" : "wal.read-zone.plan");
                AwaitDiagnostics.Add("wal.read-zone.plan.steps", count);
                AwaitDiagnostics.Add("wal.read-zone.skip.offsets", passed);
                AwaitDiagnostics.Add("wal.read-zone.skip.read-first.offsets", readFirst);
                if (count == 0 || readFirst > 0)
                {
                    AwaitDiagnostics.Count(keptBy);
                }
            }

            return ValueTask.FromResult(count == 0 ? Array.Empty<WalSkipStep>() : steps.AsSpan(0, count).ToArray());
        }
        finally
        {
            steps.AsSpan(0, count).Clear();
            System.Buffers.ArrayPool<WalSkipStep>.Shared.Return(steps);
        }
    }

    /// <summary>The most steps one skip plan carries (issue #6166).</summary>
    internal const int MaxSkipPlanSteps = 32;
    private const string KeptByNone = "wal.read-zone.kept.none";
    private const string KeptByUnscoped = "wal.read-zone.kept.unscoped";
    private const string KeptByRange = "wal.read-zone.kept.range-only";
    private const string KeptByBucketRange = "wal.read-zone.kept.bucket-and-range";
    private const string KeptByStamped = "wal.read-zone.kept.stamped-and-range";
    private const string KeptByNoZone = "wal.read-zone.kept.no-zone";

    /// <summary>
    /// The last offset of the longest run of zones from the one holding
    /// <paramref name="fromSequence"/> that ends at or below <paramref name="limit"/> and
    /// holds no record <paramref name="filter"/> keeps (Z2, Z3), with its record
    /// routing-only; <c>-1</c> when there is none. Then <paramref name="readThrough"/> is
    /// the end, at most <paramref name="limit"/>, of the zone holding
    /// <paramref name="fromSequence"/> when that zone may hold a kept record, or <c>-1</c>,
    /// and <paramref name="keptBy"/> names why it may. Called under <see cref="_stateGate"/>.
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

        // Zones are disjoint runs in offset order (Z1): the one holding fromSequence is the
        // first whose Last reaches it.
        int lo = 0, hi = count;
        while (lo < hi)
        {
            var mid = (lo + hi) >>> 1;
            if (zones[mid].Last < fromSequence)
            {
                lo = mid + 1;
            }
            else
            {
                hi = mid;
            }
        }

        if (lo == count)
        {
            return -1;
        }

        var buckets = OwnedBuckets(in filter);
        var stamped = stampedShard is int shard ? 1UL << (shard & 63) : ulong.MaxValue;
        var through = -1L;
        var found = -1;
        for (var i = lo; i < count; i++)
        {
            ref readonly var zone = ref zones[i];
            if (zone.Last > limit)
            {
                break;
            }

            if (MayHoldKept(in zone, in filter, buckets, stamped))
            {
                if (found < 0)
                {
                    readThrough = zone.Last;
                    keptBy = zone.Unscoped ? KeptByUnscoped
                        : stamped != ulong.MaxValue ? KeptByStamped
                        : buckets == ulong.MaxValue ? KeptByRange
                        : KeptByBucketRange;
                }

                break;
            }

            through = zone.Last;
            found = i;
        }

        if (found < 0 && readThrough < 0 && zones[lo].First <= limit)
        {
            // The zone holding fromSequence runs past the limit: read to the limit.
            ref readonly var zone = ref zones[lo];
            if (MayHoldKept(in zone, in filter, buckets, stamped))
            {
                readThrough = limit;
                keptBy = zone.Unscoped ? KeptByUnscoped
                    : stamped != ulong.MaxValue ? KeptByStamped
                    : buckets == ulong.MaxValue ? KeptByRange
                    : KeptByBucketRange;
            }
        }

        if (found >= 0)
        {
            // The stamped shard rides with the marker: a reader that judges by it rejects
            // the marker as it would the record, where a defaulted index could match its own.
            ref readonly var last = ref zones[found];
            marker = new WalRecord { TreeId = last.LastTreeId, Op = last.LastOp, Key = last.LastKey ?? throw new InvalidOperationException("A read zone that kept a record has no last key."), ShardIndex = last.LastShardIndex };
            keptBy = KeptByNone;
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
