using System.Buffers;
using System.Buffers.Binary;
using System.Numerics;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The WAL shard's per-leaf author attribution (#5833, revision 2, B1): for each leaf,
/// the two distinct activations with the highest offsets this shard activation
/// allocated to that leaf's records, stamped or pre-arm alike. An arm reads from it the
/// highest offset any other activation of the leaf allocated
/// (<see cref="ForeignHighLocked"/>), which the arming activation must have replayed
/// past before it may advance live.
/// </summary>
/// <remarks>
/// <para>
/// It is held in memory only and lost with the activation: everything below the head
/// recovered at activation is unattributed, so the floor starts there, exactly as the
/// unstamped watermark's does (<c>ReadPositionHonestRestartForgetsUnstamped</c>).
/// </para>
/// <para>
/// The table is bounded by <see cref="MaxLeafAuthors"/>. When an insertion would exceed
/// it, the half of the entries whose highest offsets are lowest is evicted (review S2),
/// and each evicted leaf's highest offset is kept exactly, per leaf (#5851, O2b; #6166):
/// a leaf's foreign high is read against its own evicted high, so it covers every record of
/// the leaf an eviction dropped (<c>EvictionDropsForeignHigh</c>) and holds back no other
/// leaf. A floor shared by many leaves - one for the shard, then 1,024 hashed buckets -
/// was raised by every fold of a large tree, so every leaf's cut owed a catch-up read to
/// near the fold point. The evicted highs are one sorted array of 24-byte entries behind a
/// one-byte-a-leaf negative bit filter, allocated at a fold, never on an append, reset with
/// the activation and never persisted. <see cref="_leafAuthorsFloor"/> stays the highest
/// floor of all, for a reader that names no leaf.
/// </para>
/// <para>
/// Updating it on an append is a lookup and a value-type store under
/// <see cref="_stateGate"/>, in the step that assigns the offset; only a leaf's first
/// record in this activation inserts an entry.
/// </para>
/// </remarks>
internal sealed partial class WalShardGrain
{
    /// <inheritdoc />
    public Task<WalSplitCut> GetSplitCutAsync(WalAppendStamp reader, string? lowInclusive, string? highExclusive, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();
        lock (_stateGate)
        {
            var bound = reader.LeafId == Guid.Empty
                ? _leafAuthorsFloor
                : ForeignHighLocked(reader.LeafId, reader.Activation, reader.ReaderTag);
            if (reader.Close1.IsSet)
            {
                bound = Math.Max(bound, StaleHighLocked(reader.Close1, reader.LeafId));
            }

            if (reader.Close2.IsSet)
            {
                bound = Math.Max(bound, StaleHighLocked(reader.Close2, reader.LeafId));
            }

            var watermark = UnstampedHighForRangeLocked(lowInclusive, highExclusive);
            if (AwaitDiagnostics.Enabled)
            {
                CountCutForeignSource(reader, bound);
                // #6166: whether the range's bound is the shared floor - left at a restart's
                // recovered head, or raised since - a tabled record, or nothing at all.
                AwaitDiagnostics.Count(watermark < 0 ? "wal.cut.watermark.none"
                    : watermark > _unstampedKeyFloor ? "wal.cut.watermark.tabled"
                    : _unstampedKeyFloor == _unstampedKeyRestartFloor ? "wal.cut.watermark.restart-floor"
                    : "wal.cut.watermark.floor");
            }

            var head = DurableContiguousTailOffset();
            if (AwaitDiagnostics.Enabled)
            {
                CountCutHeadLag(head);
            }

            return Task.FromResult(new WalSplitCut(head, bound, watermark, _highestStored));
        }
    }

    /// <summary>
    /// Counts, on the benchmark census (#6166), how far a cut's head - the durable contiguous
    /// tail - lies below the allocated head, and what holds it there: a flush in flight, the
    /// highest stored offset, or an abandoned flush window not yet settled (#4621, #6146). A
    /// leaf's cut reaches only that head, so its replay owes the rest. Called under
    /// <see cref="_stateGate"/>, only when the diagnostic is enabled.
    /// </summary>
    private void CountCutHeadLag(long head)
    {
        var lag = _nextOffset - head;
        if (lag <= 0)
        {
            AwaitDiagnostics.Count("wal.cut.head.at-allocated");
            return;
        }

        var reason = AbandonedWindows()?.LowestUnsettledStart() is { } abandoned && abandoned <= head ? "abandoned-unsettled"
            : _inFlight.Count != 0 && _inFlight.First!.Value.StartOffset <= head ? "in-flight"
            : _highestStored + 1 <= head ? "stored-clamp"
            : "other";
        AwaitDiagnostics.Count(string.Concat("wal.cut.head.lag.", reason));
        AwaitDiagnostics.Add("wal.cut.head.lag-offsets", lag);
        AwaitDiagnostics.Count(string.Concat("wal.cut.head.lag.log2-", (64 - System.Numerics.BitOperations.LeadingZeroCount((ulong)lag)).ToString(System.Globalization.CultureInfo.InvariantCulture)));
    }

    /// <summary>
    /// Counts, on the benchmark census (#6166), what set a cut's foreign high: nothing, the
    /// restart floor (everything below the recovered head is unattributed, K5), the reader's
    /// eviction bucket floor (a fold dropped some leaf of its bucket, O2b), the reader's own
    /// table entry, or a donor close. Called under <see cref="_stateGate"/>, only when the
    /// diagnostic is enabled.
    /// </summary>
    private void CountCutForeignSource(in WalAppendStamp reader, long bound)
    {
        if (bound < 0)
        {
            AwaitDiagnostics.Count("wal.cut.foreign.none");
            return;
        }

        if (reader.LeafId == Guid.Empty)
        {
            AwaitDiagnostics.Count("wal.cut.foreign.no-leaf");
            return;
        }

        var tableHigh = _leafAuthors is not null && _leafAuthors.TryGetValue(reader.LeafId, out var authors)
            ? authors.ForeignHigh(reader.Activation, reader.ReaderTag)
            : -1;
        var evictedFloor = EvictedHighLocked(reader.LeafId);
        AwaitDiagnostics.Count(
            tableHigh >= bound ? "wal.cut.foreign.table"
            : evictedFloor >= bound && evictedFloor > _leafAuthorsRestartFloor ? "wal.cut.foreign.evicted-floor"
            : _leafAuthorsRestartFloor >= bound ? (_leafAuthorsRestartFloor > 0 ? "wal.cut.foreign.restart-floor" : "wal.cut.foreign.fresh-floor")
            : "wal.cut.foreign.close");
    }

    /// <summary>The most leaves whose authors one shard activation tracks before it folds them into the floor.</summary>
    internal const int MaxLeafAuthors = 16_384;

    /// <summary>
    /// The filter bits kept per evicted leaf (#6166): one byte a leaf, so a lookup for a leaf
    /// no fold evicted is answered by the filter alone about 88% of the time - a bit test, no
    /// search - and the rest by a binary search of <see cref="_evicted"/> that finds nothing.
    /// </summary>
    internal const int EvictedFilterBitsPerLeaf = 8;

    private Dictionary<Guid, LeafAuthors>? _leafAuthors;

    // Everything at or below it is unattributed: the head recovered at activation, minus
    // one. A fold never raises it; it records the evicted leaf's own high instead.
    private long _leafAuthorsRestartFloor = -1;

    // Every leaf a fold evicted, with the highest offset of its dropped entry, sorted by id
    // and sized exactly to _evictedCount (#6166): 24 bytes a leaf, one array, no per-leaf
    // object. Allocated at a fold, never on an append; null until the first fold.
    private EvictedLeaf[]? _evicted;

    private int _evictedCount;

    // A negative filter over _evicted: bit LeafAuthorBucket(id) is set for every evicted
    // id, so a clear bit proves a leaf was never evicted without a search. Rebuilt at a fold
    // only when it grows; null until the first fold.
    private ulong[]? _evictedFilter;

    // The highest floor of all: the restart floor raised by every fold. Only a reader that
    // names no leaf reads it.
    private long _leafAuthorsFloor = -1;

    private bool _leafAuthorsReset;

    /// <summary>One evicted leaf and the highest offset of the entry a fold dropped for it.</summary>
    private readonly record struct EvictedLeaf(Guid Id, long High);

    /// <summary>Orders <see cref="EvictedLeaf"/> by id, allocation-free.</summary>
    private readonly struct EvictedLeafById : IComparer<EvictedLeaf>
    {
        public int Compare(EvictedLeaf x, EvictedLeaf y) => x.Id.CompareTo(y.Id);
    }

    /// <summary>Starts attribution afresh at activation, below the recovered head. Called before any append is admitted.</summary>
    private void ResetLeafAuthors(long recoveredNextOffset)
    {
        _leafAuthors = null;
        _evicted = null;
        _evictedCount = 0;
        _evictedFilter = null;
        _leafAuthorsRestartFloor = recoveredNextOffset - 1;
        _leafAuthorsFloor = _leafAuthorsRestartFloor;
        _leafAuthorsReset = true;
    }

    /// <summary>
    /// The filter bit <paramref name="leafId"/> maps to, of <paramref name="bucketCount"/>
    /// (a power of two): a stable mix of the id's bytes.
    /// </summary>
    internal static int LeafAuthorBucket(Guid leafId, int bucketCount)
    {
        Span<byte> bytes = stackalloc byte[16];
        leafId.TryWriteBytes(bytes);
        var h = BinaryPrimitives.ReadUInt64LittleEndian(bytes) ^ BinaryPrimitives.ReadUInt64LittleEndian(bytes[8..]);
        h ^= h >> 33;
        h *= 0xff51afd7ed558ccdUL;
        h ^= h >> 33;
        return (int)(h & (ulong)(bucketCount - 1));
    }

    /// <summary>
    /// The highest offset of <paramref name="leafId"/>'s entry a fold dropped, or -1 when no
    /// fold evicted it (#6166): the filter first, then a binary search. Allocation-free.
    /// Called under <see cref="_stateGate"/>.
    /// </summary>
    private long EvictedHighLocked(Guid leafId)
    {
        if (_evictedFilter is not { } filter)
        {
            return -1;
        }

        var bit = LeafAuthorBucket(leafId, filter.Length << 6);
        if ((filter[bit >> 6] & (1UL << (bit & 63))) == 0)
        {
            return -1;
        }

        var evicted = _evicted!;
        int lo = 0, hi = _evictedCount - 1;
        while (lo <= hi)
        {
            var mid = lo + ((hi - lo) >> 1);
            var order = evicted[mid].Id.CompareTo(leafId);
            if (order == 0)
            {
                return evicted[mid].High;
            }

            if (order < 0)
            {
                lo = mid + 1;
            }
            else
            {
                hi = mid - 1;
            }
        }

        return -1;
    }

    /// <summary>
    /// The floor <paramref name="leafId"/>'s foreign high is read against: the high of its own
    /// evicted entry, exactly, never below the restart floor (#5851, O2b; #6166). Called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private long LeafAuthorFloorLocked(Guid leafId)
        => _leafAuthorsReset
            ? Math.Max(_leafAuthorsRestartFloor, EvictedHighLocked(leafId))
            : _leafAuthorsFloor;

    /// <summary>
    /// Attributes the record allocated at <paramref name="offset"/> under
    /// <paramref name="stamp"/> to its leaf and activation, and returns the leaf's
    /// foreign high for that activation, which the append's response reports to it with
    /// the shared watermark: a duplicate or stale activation's record is then read past
    /// before the leaf advances over its own (#5833, revision 2). A stamp that names no
    /// leaf (a coordinator terminal, a bulk seed), or no activation (an earlier bucket
    /// build), is not reported; the first is not attributed either. Called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private long NoteLeafAuthorLocked(in WalAppendStamp stamp, long offset)
    {
        if (stamp.LeafId == Guid.Empty)
        {
            return -1;
        }

        _leafAuthors ??= new Dictionary<Guid, LeafAuthors>();
        if (!_leafAuthors.TryGetValue(stamp.LeafId, out var authors))
        {
            if (_leafAuthors.Count >= MaxLeafAuthors)
            {
                FoldLeafAuthorsLocked();
            }

            authors = LeafAuthors.Empty;
        }

        authors = authors.With(stamp.Activation, offset);
        _leafAuthors[stamp.LeafId] = authors;
        if (stamp.Forwarder != Guid.Empty)
        {
            // F2': every forwarder on the chain. Only the first hop is tagged; a chain hop
            // is never excluded from any reader's foreign high (S-b).
            NoteForwardLocked(stamp.LeafId, stamp.Forwarder, 1, stamp.ForwarderTag, offset);
            NoteForwardLocked(stamp.LeafId, stamp.Forwarder2, 2, stamp.ForwarderTag2, offset);
            NoteForwardLocked(stamp.LeafId, stamp.Forwarder3, 3, stamp.ForwarderTag3, offset);
        }

        var reported = stamp.Activation == Guid.Empty ? -1 : LeafReportLocked(in stamp);
        return reported;
    }

    /// <summary>
    /// The bound a stamped append's response reports to its leaf, but for the shared
    /// watermark the caller folds in (#5837; #5851, R1): the foreign high of the stamp's
    /// leaf for its activation and reader tag, never below that leaf's eviction floor, and
    /// the stale high of every donor close the stamp carries. The append path and
    /// <see cref="ReadLeafReportAsync"/> both read it here, so a fetched report is the
    /// report an append in the same turn would carry. Called under <see cref="_stateGate"/>.
    /// </summary>
    private long LeafReportLocked(in WalAppendStamp stamp)
    {
        var reported = ForeignHighLocked(stamp.LeafId, stamp.Activation, stamp.ReaderTag);
        if (stamp.Close1.IsSet)
        {
            reported = Math.Max(reported, StaleHighLocked(stamp.Close1, stamp.LeafId));
        }

        if (stamp.Close2.IsSet)
        {
            reported = Math.Max(reported, StaleHighLocked(stamp.Close2, stamp.LeafId));
        }

        return reported;
    }

    /// <inheritdoc />
    public Task<long> ReadLeafReportAsync(WalAppendStamp reader, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();
        if (reader.LeafId == Guid.Empty || reader.Activation == Guid.Empty)
        {
            return Task.FromResult(-1L);
        }

        lock (_stateGate)
        {
            return Task.FromResult(Math.Max(_unstampedWatermark, LeafReportLocked(in reader)));
        }
    }

    /// <summary>
    /// The donor's stale high for a receiver whose marker holds <paramref name="close"/>
    /// pending (#5837): the highest offset of a record of the donor allocated here by an
    /// activation other than the closing one under a generation no later than the
    /// close's, epoch-only records counting as generation 0, and of every record the
    /// donor forwarded but those tagged with the split that created
    /// <paramref name="receiver"/>; never below the donor's own eviction floor (#5851, O2b),
    /// which covers every record of the donor a fold dropped. A displaced
    /// generation or activation is always counted. Called under <see cref="_stateGate"/>.
    /// </summary>
    private long StaleHighLocked(in WalPendingClose close, Guid receiver)
    {
        var high = LeafAuthorFloorLocked(close.Donor);
        if (_leafAuthors is not null && _leafAuthors.TryGetValue(close.Donor, out var authors))
        {
            high = Math.Max(high, authors.StaleHigh(close.Token, receiver));
        }

        return high;
    }

    /// <summary>
    /// Attributes a forwarded record to its forwarder as well (#5837, condition 4): under
    /// no activation token, by the narrow that moved its key (X2). Called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private void NoteForwardLocked(Guid author, Guid forwarder, int hop, Guid tag, long offset)
    {
        if (forwarder == Guid.Empty || forwarder == author)
        {
            return;
        }

        if (!_leafAuthors!.TryGetValue(forwarder, out var authors))
        {
            if (_leafAuthors.Count >= MaxLeafAuthors)
            {
                FoldLeafAuthorsLocked();
            }

            authors = LeafAuthors.Empty;
        }

        _leafAuthors[forwarder] = authors.WithForwardHop(hop, tag, offset);
    }

    /// <summary>
    /// The highest offset of a record of <paramref name="leafId"/> that an activation
    /// other than <paramref name="activation"/> may have allocated here: the attributed
    /// high of every other activation, never below the unattributed floor. Called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private long ForeignHighLocked(Guid leafId, Guid activation, Guid readerTag = default)
    {
        var high = LeafAuthorFloorLocked(leafId);
        if (_leafAuthors is not null && _leafAuthors.TryGetValue(leafId, out var authors))
        {
            high = Math.Max(high, authors.ForeignHigh(activation, readerTag));
        }

        return high;
    }

    /// <summary>How many folds this activation has made; test seam (review S2).</summary>
    internal int LeafAuthorFoldsForTesting { get; private set; }

    /// <summary>
    /// Evicts the entries whose highest offsets are lowest - at least half the table, and
    /// every entry of a table of one (review S2) - recording each evicted leaf's highest
    /// offset exactly (#5851, O2b; #6166), and raising the floor of all with them.
    /// </summary>
    private void FoldLeafAuthorsLocked()
    {
        var authors = _leafAuthors!;
        var count = authors.Count;
        if (count == 0)
        {
            return;
        }

        LeafAuthorFoldsForTesting++;
        AwaitDiagnostics.Count("wal.leaf-authors.fold");
        var highs = ArrayPool<long>.Shared.Rent(count);
        EvictedLeaf[]? scratch = null;
        try
        {
            var i = 0;
            foreach (var entry in authors.Values)
            {
                highs[i++] = entry.AllHigh;
            }

            Array.Sort(highs, 0, count);

            // Ties at the cut are evicted with it, so a fold always frees at least half.
            var cut = highs[count - (count / 2) - 1];
            scratch = ArrayPool<EvictedLeaf>.Shared.Rent(count);
            var evicting = 0;
            foreach (var (leaf, entry) in authors)
            {
                // The entry's overall high, forwards included (#5837, EvictionDropsForwardHigh).
                if (entry.AllHigh <= cut)
                {
                    scratch[evicting++] = new EvictedLeaf(leaf, entry.AllHigh);
                    _leafAuthorsFloor = Math.Max(_leafAuthorsFloor, entry.AllHigh);
                    authors.Remove(leaf);
                }
            }

            AwaitDiagnostics.Add("wal.leaf-authors.evicted", evicting);
            MergeEvictedLocked(scratch.AsSpan(0, evicting));
        }
        finally
        {
            ArrayPool<long>.Shared.Return(highs);
            if (scratch is not null)
            {
                ArrayPool<EvictedLeaf>.Shared.Return(scratch);
            }
        }
    }

    /// <summary>
    /// Merges a fold's evictions into <see cref="_evicted"/>, keeping it sorted, one entry a
    /// leaf at its highest high, and sized exactly (#6166): one array allocation per fold,
    /// and a filter rebuild only when the filter must grow to keep
    /// <see cref="EvictedFilterBitsPerLeaf"/> bits a leaf. Called under <see cref="_stateGate"/>.
    /// </summary>
    private void MergeEvictedLocked(Span<EvictedLeaf> added)
    {
        if (added.IsEmpty)
        {
            return;
        }

        added.Sort(default(EvictedLeafById));
        var old = _evicted.AsSpan(0, _evictedCount);

        // A leaf may be evicted again after re-entering the table: one entry, the higher high.
        var duplicates = 0;
        for (int a = 0, o = 0; a < added.Length && o < old.Length;)
        {
            var order = added[a].Id.CompareTo(old[o].Id);
            if (order == 0)
            {
                duplicates++;
                a++;
                o++;
            }
            else if (order < 0)
            {
                a++;
            }
            else
            {
                o++;
            }
        }

        var merged = new EvictedLeaf[old.Length + added.Length - duplicates];
        int x = 0, y = 0, n = 0;
        while (x < old.Length || y < added.Length)
        {
            if (y == added.Length || (x < old.Length && old[x].Id.CompareTo(added[y].Id) < 0))
            {
                merged[n++] = old[x++];
            }
            else if (x == old.Length || added[y].Id.CompareTo(old[x].Id) < 0)
            {
                merged[n++] = added[y++];
            }
            else
            {
                merged[n++] = new EvictedLeaf(old[x].Id, Math.Max(old[x].High, added[y].High));
                x++;
                y++;
            }
        }

        _evicted = merged;
        _evictedCount = n;

        var bits = (int)Math.Min(1 << 30, BitOperations.RoundUpToPowerOf2((uint)Math.Max(64, (long)n * EvictedFilterBitsPerLeaf)));
        if (_evictedFilter is { } filter && filter.Length << 6 >= bits)
        {
            foreach (var leaf in added)
            {
                SetEvictedFilterBit(filter, leaf.Id);
            }

            return;
        }

        filter = new ulong[bits >> 6];
        foreach (var leaf in merged)
        {
            SetEvictedFilterBit(filter, leaf.Id);
        }

        _evictedFilter = filter;
        AwaitDiagnostics.Count("wal.leaf-authors.filter-grown");
    }

    private static void SetEvictedFilterBit(ulong[] filter, Guid leafId)
    {
        var bit = LeafAuthorBucket(leafId, filter.Length << 6);
        filter[bit >> 6] |= 1UL << (bit & 63);
    }

    /// <summary>The number of evicted leaves recorded; test seam.</summary>
    internal int EvictedLeafCountForTesting
    {
        get
        {
            lock (_stateGate)
            {
                return _evictedCount;
            }
        }
    }
    /// <summary>The leaf-author table's size; test seam.</summary>
    internal int LeafAuthorCountForTesting
    {
        get
        {
            lock (_stateGate)
            {
                return _leafAuthors?.Count ?? 0;
            }
        }
    }

    /// <summary>Reads <see cref="ForeignHighLocked"/> under the lock; test seam.</summary>
    internal long ForeignHighForTesting(Guid leafId, Guid activation, Guid readerTag = default)
    {
        lock (_stateGate)
        {
            return ForeignHighLocked(leafId, activation, readerTag);
        }
    }

    /// <summary>Reads <see cref="StaleHighLocked"/> under the lock; test seam.</summary>
    internal long StaleHighForTesting(WalPendingClose close, Guid receiver)
    {
        lock (_stateGate)
        {
            return StaleHighLocked(in close, receiver);
        }
    }

    /// <summary>Folds the table as an overflowing insertion would; test seam (<c>EvictionDropsForeignHigh</c>).</summary>
    internal void FoldLeafAuthorsForTesting()
    {
        lock (_stateGate)
        {
            if (_leafAuthors is not null)
            {
                FoldLeafAuthorsLocked();
            }
        }
    }

    /// <summary>
    /// One leaf's top two distinct authoring activations by highest allocated offset:
    /// <c>High1 &gt;= High2</c>, and <c>Token1 != Token2</c> whenever both are set; and the
    /// records it forwarded to an unlinked sibling (#5837, condition 4), as the highs of
    /// its two highest narrow tags (<c>ForwardTag1</c>, <c>ForwardTag2</c>) and a
    /// <c>ForwardFolded</c> high for every tag displaced from them (X6), which is never
    /// excluded. For the per-donor stale high, <c>StaleFolded</c> holds every displaced
    /// activation's high, which is always counted.
    /// </summary>
    internal readonly record struct LeafAuthors(
        Guid Token1,
        long High1,
        Guid Token2,
        long High2,
        Guid ForwardTag1 = default,
        long ForwardHigh1 = -1,
        Guid ForwardTag2 = default,
        long ForwardHigh2 = -1,
        long ForwardFolded = -1,
        long StaleFolded = -1)
    {
        public static LeafAuthors Empty => new(Guid.Empty, -1, Guid.Empty, -1);

        /// <summary>The highest offset of any record attributed to the leaf, forwards included.</summary>
        public long AllHigh => Math.Max(
            Math.Max(Math.Max(High1, StaleFolded), ForwardFolded),
            Math.Max(ForwardHigh1, ForwardHigh2));

        /// <summary>
        /// The stale high for a close written by <paramref name="closingToken"/>, seen by the
        /// receiver <paramref name="receiver"/>; see <c>StaleHighLocked</c>. While the close
        /// is pending, every record of every other activation counts, whatever routing
        /// generation admitted it (a5e2e2ef's B1): a link elsewhere in the shard raises the
        /// generation, and a stale duplicate's moved-key write admitted under the raised one
        /// still sits above the close head.
        /// </summary>
        public long StaleHigh(Guid closingToken, Guid receiver)
        {
            var high = Math.Max(StaleFolded, ForwardFolded);
            if (High1 >= 0 && (Token1 != closingToken || closingToken == Guid.Empty))
            {
                high = Math.Max(high, High1);
            }

            if (High2 >= 0 && (Token2 != closingToken || closingToken == Guid.Empty))
            {
                high = Math.Max(high, High2);
            }

            // Only the receiver's own creating split moved those keys to it (#5837, F2').
            if (ForwardHigh1 >= 0 && (receiver == Guid.Empty || ForwardTag1 != receiver))
            {
                high = Math.Max(high, ForwardHigh1);
            }

            if (ForwardHigh2 >= 0 && (receiver == Guid.Empty || ForwardTag2 != receiver))
            {
                high = Math.Max(high, ForwardHigh2);
            }

            return high;
        }

        /// <summary>The highest offset by any activation other than <paramref name="activation"/>.</summary>
        public long ForeignHigh(Guid activation) =>
            High1 >= 0 && Token1 == activation && activation != Guid.Empty ? High2 : High1;

        /// <summary>
        /// The highest offset by any activation other than <paramref name="activation"/>,
        /// or forwarded by the leaf under any narrow tag but <paramref name="readerTag"/>
        /// (#5837, X1-X4). A forward has no activation token, so it is foreign to every
        /// activation; the reader's own narrow moved its keys away, so those forwards are
        /// excluded. A displaced tag's forwards are never excluded (X6).
        /// </summary>
        public long ForeignHigh(Guid activation, Guid readerTag)
        {
            var high = Math.Max(ForeignHigh(activation), ForwardFolded);
            if (ForwardHigh1 >= 0 && (readerTag == Guid.Empty || ForwardTag1 != readerTag))
            {
                high = Math.Max(high, ForwardHigh1);
            }

            if (ForwardHigh2 >= 0 && (readerTag == Guid.Empty || ForwardTag2 != readerTag))
            {
                high = Math.Max(high, ForwardHigh2);
            }

            return high;
        }

        /// <summary>
        /// This table with a record the leaf forwarded at <paramref name="offset"/> noted, as
        /// hop <paramref name="hop"/> (1-based) of the write's forward chain (#5837, F2' and
        /// a5e2e2ef's S-b): the first hop under its narrow <paramref name="tag"/>, which only
        /// that narrow's reader may exclude; a chain hop (2 or later) folds into the high no
        /// reader excludes.
        /// </summary>
        public LeafAuthors WithForwardHop(int hop, Guid tag, long offset) =>
            hop <= 1 ? WithForward(tag, offset) : this with { ForwardFolded = Math.Max(ForwardFolded, offset) };

        /// <summary>This table with a record the leaf forwarded under <paramref name="tag"/> at <paramref name="offset"/> noted.</summary>
        public LeafAuthors WithForward(Guid tag, long offset)
        {
            if (ForwardHigh1 >= 0 && tag == ForwardTag1)
            {
                return offset > ForwardHigh1 ? this with { ForwardHigh1 = offset } : this;
            }

            if (ForwardHigh2 >= 0 && tag == ForwardTag2)
            {
                return offset > ForwardHigh2 ? this with { ForwardHigh2 = offset } : this;
            }

            if (ForwardHigh1 < 0)
            {
                return this with { ForwardTag1 = tag, ForwardHigh1 = offset };
            }

            if (ForwardHigh2 < 0)
            {
                return this with { ForwardTag2 = tag, ForwardHigh2 = offset };
            }

            // A third tag displaces the lower, whose high folds into the never-excluded high (X6).
            return ForwardHigh1 <= ForwardHigh2
                ? this with { ForwardFolded = Math.Max(ForwardFolded, ForwardHigh1), ForwardTag1 = tag, ForwardHigh1 = offset }
                : this with { ForwardFolded = Math.Max(ForwardFolded, ForwardHigh2), ForwardTag2 = tag, ForwardHigh2 = offset };
        }

        /// <summary>
        /// This table with <paramref name="activation"/>'s record at <paramref name="offset"/>
        /// noted. A third activation displaces the lower of the two tracked, whose high folds
        /// into the always-counted <c>StaleFolded</c>.
        /// </summary>
        public LeafAuthors With(Guid activation, long offset)
        {
            // 'with' keeps the forward fields (#5837).
            if (High1 < 0)
            {
                return this with { Token1 = activation, High1 = offset, Token2 = Guid.Empty, High2 = -1 };
            }

            if (activation == Token1)
            {
                return offset > High1 ? this with { High1 = offset } : this;
            }

            if (High2 >= 0 && activation == Token2)
            {
                return offset > High1
                    ? this with { Token1 = activation, High1 = offset, Token2 = Token1, High2 = High1 }
                    : offset > High2 ? this with { High2 = offset } : this;
            }

            if (offset > High1)
            {
                return this with
                {
                    Token1 = activation,
                    High1 = offset,
                    Token2 = Token1,
                    High2 = High1,
                    StaleFolded = Math.Max(StaleFolded, High2),
                };
            }

            return offset > High2
                ? this with { Token2 = activation, High2 = offset, StaleFolded = Math.Max(StaleFolded, High2) }
                : this with { StaleFolded = Math.Max(StaleFolded, offset) };
        }
    }
}
