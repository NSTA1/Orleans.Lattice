namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The process-wide account of every <see cref="ReplayPageRing"/>'s cached pages
/// (issue #5877), charged to the same <see cref="LeafResidentWorkingSet"/> that
/// bounds resident leaves, and the one place a page is chosen for eviction.
/// </summary>
/// <remarks>
/// <para>
/// <b>Why one ledger and not a budget per ring.</b> A cold restart replays every
/// partition at once behind the replay permit gate, in waves. With a private
/// budget per ring and a separate process tally, a full process tally refused
/// every further page, so whichever partitions filled first kept their pages
/// and the rest were read from storage once per wave. The ledger evicts across
/// rings instead, so no partition is frozen out.
/// </para>
/// <para>
/// <b>Pages before leaves (condition AC1).</b> Pages and leaves share the
/// working set's byte budget, and pages always give way first: a dropped page
/// costs one storage read, while a shed leaf costs a reactivation and possibly a
/// cold replay through the permit queue being drained. Reclaim is local, runs
/// under the working set's lock, and makes no grain call and no await.
/// </para>
/// <para>
/// <b>Victim order (issue #5877).</b> Every ring keeps an advisory demand table:
/// the next offset of each leaf queued for, or reading, its partition.
/// <list type="number">
/// <item>Pages no declared reader still needs, oldest first.</item>
/// <item>Pages of a ring with no declared demand, farthest from that ring's own
/// head first, since the head of the log is what the next admission wave reads
/// first; ranking by distance from each ring's head, not by absolute offset, keeps
/// every partition's head whatever its log position.</item>
/// <item>Pages a reader still needs, the one whose nearest reader below it is
/// farthest away first (an approximation of evicting the page needed latest;
/// offset distances are not comparable across partitions, so ties and
/// near-ties across partitions fall back to the larger page).</item>
/// </list>
/// An auto-sized cache also keeps no more than
/// <see cref="SpeculativePageBytes"/> of the first two kinds (issue #6150): they
/// serve only a reader that has not yet declared itself, so holding them up to the
/// working set's budget only grows the heap. Within that bound, rings unused for
/// <see cref="SpeculativeRingGraceTicks"/> give up their pages before a ring still
/// in use, which keeps its head for the wave that follows, and a ring still in use
/// may keep up to half the bound again beyond it, so a busy partition's next wave
/// still reads from memory.
/// Demand only orders eviction: a page is served or not by the projection and
/// the incarnation check alone, so a stale or missing declaration costs storage
/// reads, never correctness (condition DT2).
/// </para>
/// </remarks>
internal sealed class ReplayPageLedger
{
    private readonly LeafResidentWorkingSet _owner;
    private readonly List<ReplayPageRing> _rings = [];
    private long _bytes;
    private long _cap = long.MaxValue;
    private long _sequence;

    /// <summary>
    /// When an admission must make room, it frees this fraction of the room
    /// beyond what it needs, so the eviction pass is amortised over the
    /// admissions that follow.
    /// </summary>
    internal const int EvictionHeadroomDivisor = 16;

    /// <summary>
    /// The most bulk headroom one eviction frees (4 MiB), so a large cache does
    /// not drop demanded pages wholesale to amortise its ranking pass.
    /// </summary>
    internal const long MaxEvictionHeadroomBytes = 4L * 1024 * 1024;

    /// <summary>The cached page count from which eviction frees headroom in bulk.</summary>
    internal const int BulkEvictionMinimumPages = 64;

    private int _pageCount;

    /// <summary>
    /// The cap heap pressure has lowered page bytes to (issue #6166), or
    /// <see cref="long.MaxValue"/> when none. Written under the lock; read without it
    /// only to skip the lock when no pressure cap is set.
    /// </summary>
    private long _pressureCap = long.MaxValue;

    /// <summary>When the pressure cap last moved, in stopwatch ticks; 0 before it first does.</summary>
    private long _pressureStepAt;

    /// <summary>The pressure cap never goes below this, so the ring still serves a cold wave.</summary>
    internal const long MinPressureCapBytes = 64L * 1024 * 1024;

    /// <summary>The pressure cap moves at most once per this interval, in either direction.</summary>
    internal static readonly long PressureStepTicks = 2 * System.Diagnostics.Stopwatch.Frequency;

    /// <summary>
    /// The most bytes an auto-sized cache keeps of pages no live reader still needs
    /// (16 MiB, issue #6150): pages every declared reader has passed, and the pages of
    /// rings with no declared reader, those of rings unused for
    /// <see cref="SpeculativeRingGraceTicks"/> first. Pages of rings used within that grace may take
    /// up to half the bound again beyond it. Pages a reader still needs stay governed by the
    /// working set alone, so a wave still shares its reads.
    /// </summary>
    internal const long SpeculativePageBytes = 16L * 1024 * 1024;

    /// <summary>
    /// How long a ring with no declared reader goes unused before its pages are
    /// trimmed ahead of those of rings still in use (5 s): until then the next
    /// admission wave of a busy partition still reads its head, and trimming it
    /// first would turn every wave into storage reads.
    /// </summary>
    internal static readonly long SpeculativeRingGraceTicks = 5 * System.Diagnostics.Stopwatch.Frequency;

    /// <summary>
    /// Added to the class-1 rank key of a ring past its grace, so its pages go before
    /// any page of a ring still in use; far above any distance within one partition.
    /// </summary>
    private const long IdleRingBias = 1L << 62;

    /// <summary>The speculative bound in force, or <see cref="long.MaxValue"/> when none.</summary>
    private long _speculativeCap = long.MaxValue;

    /// <summary>
    /// The page bytes at which an admission next trims speculative pages, so the ranking
    /// pass runs once per growth of a quarter of the bound rather than per admission.
    /// </summary>
    private long _speculativeTrimAt = long.MaxValue;

    internal ReplayPageLedger(LeafResidentWorkingSet owner) => _owner = owner;

    /// <summary>The configured cap and the pressure cap, whichever is lower; under the lock.</summary>
    private long CapLocked => Math.Min(_cap, _pressureCap);

    /// <summary>The cap heap pressure has lowered page bytes to, or <see cref="long.MaxValue"/>.</summary>
    internal long PressureCap => Volatile.Read(ref _pressureCap);

    /// <summary>
    /// Gives page bytes back under heap pressure (issue #6166): halves what pages may
    /// occupy, never below <see cref="MinPressureCapBytes"/>, and evicts to it. Pages are a
    /// cache, so this costs storage reads, never correctness; withholding replay permits
    /// alone cannot free memory the replays do not hold. At most once per
    /// <see cref="PressureStepTicks"/>.
    /// </summary>
    /// <param name="now">The current stopwatch timestamp.</param>
    internal void YieldToHeapPressure(long now)
    {
        lock (Gate)
        {
            if (_pressureStepAt != 0 && now - _pressureStepAt < PressureStepTicks)
                return;

            var target = Math.Max(MinPressureCapBytes, Math.Min(_bytes, _pressureCap) / 2);
            if (target >= _pressureCap)
                return;

            _pressureStepAt = now;
            Volatile.Write(ref _pressureCap, target);
            EvictLocked(long.MaxValue, now);
        }
    }

    /// <summary>
    /// Doubles a pressure cap back once the heap is no longer pressured (issue #6166),
    /// lifting it altogether once it reaches half the working set's budget. At most once per
    /// <see cref="PressureStepTicks"/>; takes no lock when no pressure cap is set.
    /// </summary>
    /// <param name="now">The current stopwatch timestamp.</param>
    internal void RecoverFromHeapPressure(long now)
    {
        if (Volatile.Read(ref _pressureCap) == long.MaxValue)
            return;

        lock (Gate)
        {
            if (_pressureCap == long.MaxValue || now - _pressureStepAt < PressureStepTicks)
                return;

            _pressureStepAt = now;
            Volatile.Write(ref _pressureCap, _pressureCap >= _owner.BudgetBytes / 4 ? long.MaxValue : _pressureCap * 2);
        }
    }

    /// <summary>Lifts any pressure cap at once; test-only.</summary>
    internal void ClearHeapPressureForTest()
    {
        lock (Gate)
        {
            Volatile.Write(ref _pressureCap, long.MaxValue);
            _pressureStepAt = 0;
        }
    }

    /// <summary>The lock every page and demand mutation takes: the working set's own.</summary>
    internal object Gate => _owner.Gate;

    /// <summary>Estimated bytes of every cached page in the process.</summary>
    internal long Bytes
    {
        get { lock (Gate) { return _bytes; } }
    }

    /// <summary>The extra cap on page bytes, or <see cref="long.MaxValue"/> when the working set alone governs.</summary>
    internal long Cap
    {
        get { lock (Gate) { return _cap; } }
    }

    /// <summary>Bytes held under the lock, for the working set's own sweep.</summary>
    internal long BytesLocked => _bytes;

    /// <summary>
    /// Applies <see cref="LatticeOptions.WalReplayPageRingBytes"/>: a positive
    /// value caps page bytes; <see cref="LatticeOptions.AutoWalReplayPageRingBytes"/>
    /// leaves the working set to govern, falling back to
    /// <see cref="LatticeOptions.UnboundedHeapWalReplayPageRingBytes"/> when the
    /// working set knows no heap limit (condition AC4).
    /// </summary>
    internal void Configure(long configuredBytes)
    {
        lock (Gate)
        {
            _cap = configuredBytes > 0
                ? configuredBytes
                : _owner.HasKnownLimit ? long.MaxValue : LatticeOptions.UnboundedHeapWalReplayPageRingBytes;
            _speculativeCap = configuredBytes > 0 ? long.MaxValue : SpeculativePageBytes;
            _speculativeTrimAt = _speculativeCap;
            var now = System.Diagnostics.Stopwatch.GetTimestamp();
            EvictLocked(long.MaxValue, now);
            TrimSpeculativeLocked(now);
        }
    }

    /// <summary>
    /// Evicts pages no live reader still needs beyond <see cref="SpeculativePageBytes"/>
    /// (issue #6150), for the coordinators' periodic check: a reader that finishes or
    /// passes a page turns it speculative without any admission to trim it.
    /// </summary>
    /// <returns>The bytes freed.</returns>
    internal long TrimSpeculative(long now)
    {
        lock (Gate)
        {
            var before = _bytes;
            TrimSpeculativeLocked(now);
            return before - _bytes;
        }
    }

    private void TrimSpeculativeLocked(long now)
    {
        if (_speculativeCap == long.MaxValue || _bytes <= _speculativeCap)
        {
            _speculativeTrimAt = _speculativeCap;
            return;
        }

        var count = 0;
        foreach (var ring in _rings)
            count += ring.SlotsLocked.Length;
        if (count > 0)
        {
            var candidates = System.Buffers.ArrayPool<Candidate>.Shared.Rent(count);
            try
            {
                EvictRankedLocked(
                    candidates,
                    now,
                    0,
                    maxClass: 1,
                    keepBytes: _speculativeCap,
                    classOneIdleBy: now - SpeculativeRingGraceTicks,
                    inUseAllowance: _speculativeCap / 2);
            }
            finally
            {
                System.Buffers.ArrayPool<Candidate>.Shared.Return(candidates, clearArray: true);
            }
        }

        // What remains above the bound is demanded; trim again once it grows by a
        // quarter of the bound.
        _speculativeTrimAt = Math.Max(_speculativeCap, _bytes + _speculativeCap / 4);
    }

    internal void Attach(ReplayPageRing ring)
    {
        lock (Gate)
        {
            if (!_rings.Contains(ring))
                _rings.Add(ring);
        }
    }

    internal void Detach(ReplayPageRing ring)
    {
        lock (Gate)
        {
            _pageCount -= ring.SlotsLocked.Length;
            _bytes -= ring.DropAllLocked();
            ring.MarkDetachedLocked();
            _rings.Remove(ring);
        }
    }

    /// <summary>The rings attached, for tests and diagnostics.</summary>
    internal int RingCount
    {
        get { lock (Gate) { return _rings.Count; } }
    }

    /// <summary>
    /// The bytes one reader may read ahead of the others without displacing
    /// what they will need (issue #6166): its even share of the room pages may
    /// occupy, split across the attached rings and then across the
    /// <paramref name="readers"/> declared on its own, so the readers of a
    /// small cache never read ahead into one another's windows.
    /// </summary>
    internal long ReadAheadBytes(int readers)
    {
        lock (Gate)
        {
            var room = Math.Min(CapLocked, _owner.BudgetBytes - _owner.LeafBytesLocked);
            return room <= 0 ? 0 : room / Math.Max(1, _rings.Count) / Math.Max(1, readers);
        }
    }

    /// <summary>
    /// Admits <paramref name="page"/> into <paramref name="ring"/>, evicting
    /// other pages by the victim order until it fits. Never sheds a leaf and
    /// never evicts the page being inserted (condition AC3).
    /// </summary>
    /// <returns>Whether the page is now cached.</returns>
    internal bool TryAdmit(ReplayPageRing ring, ReplayPage page, long size, long now)
    {
        lock (Gate)
        {
            // A ring cleared on deactivation is gone from the ledger, so a
            // page admitted to it could never be evicted and its bytes would
            // be charged to the working set for good (issue #5877, B1).
            if (ring.IsDetachedLocked)
                return false;

            var room = Math.Min(CapLocked, _owner.BudgetBytes - _owner.LeafBytesLocked);
            if (size > room)
                return false;

            // Evict in bulk: when room must be made in a large cache, make a
            // sixteenth of the budget more than this page needs, so the ranking
            // pass is paid about once per that many admissions rather than on
            // each one. A small cache evicts exactly, since a sixteenth of it
            // can be most of a page.
            if (_bytes + size > room)
            {
                var headroom = _pageCount >= BulkEvictionMinimumPages
                    ? Math.Min(room / EvictionHeadroomDivisor, MaxEvictionHeadroomBytes)
                    : 0;
                EvictLocked(room - size - headroom, now);
            }
            if (_bytes + size > room)
                return false;

            // Releases and evictions lower the trigger rather than leaving it where
            // the last trim set it.
            _speculativeTrimAt = Math.Min(_speculativeTrimAt, Math.Max(_speculativeCap, _bytes + _speculativeCap / 4));
            if (_bytes + size > _speculativeTrimAt)
                TrimSpeculativeLocked(now);

            ring.AddLocked(page, size, ++_sequence);
            _bytes += size;
            _pageCount++;
            return true;
        }
    }

    /// <summary>
    /// Evicts pages until no more than <paramref name="needed"/> bytes have been
    /// freed or none are left, for the working set's sweep. Runs under the lock.
    /// </summary>
    /// <returns>The bytes freed.</returns>
    internal long ReclaimLocked(long needed)
    {
        var before = _bytes;
        EvictLocked(Math.Max(0, _bytes - needed), System.Diagnostics.Stopwatch.GetTimestamp());
        return before - _bytes;
    }

    /// <summary>
    /// Drops the pages of an idle <paramref name="ring"/> that no live reader still
    /// needs (issue #6150): every page when none is declared or
    /// <paramref name="ignoreDemand"/> is set, otherwise those every declared
    /// reader has passed.
    /// </summary>
    /// <returns>The bytes freed.</returns>
    internal long ReleaseIdle(ReplayPageRing ring, long now, bool ignoreDemand)
    {
        var demand = ignoreDemand ? Array.Empty<long>() : ring.LiveDemand(now);
        lock (Gate)
        {
            if (ring.IsDetachedLocked)
                return 0;

            long freed;
            int dropped;
            if (demand.Length == 0)
            {
                dropped = ring.SlotsLocked.Length;
                freed = ring.DropAllLocked();
            }
            else
            {
                (freed, dropped) = ring.DropThroughLocked(demand[0]);
            }

            ReleaseLocked(freed, dropped);
            return freed;
        }
    }

    /// <summary>Releases the bytes and pages a ring dropped on its own (a reset).</summary>
    internal void ReleaseLocked(long bytes, int pages)
    {
        _bytes -= bytes;
        _pageCount -= pages;
    }

    /// <summary>
    /// Evicts down to <paramref name="target"/> (and the cap) in one pass: every
    /// cached page is ranked once, the ranks are sorted, and each ring rebuilds
    /// its page array once, so the lock is held for one scan and one sort
    /// rather than a scan per victim.
    /// </summary>
    private void EvictLocked(long target, long now)
    {
        var limit = Math.Min(target, CapLocked);
        if (_bytes <= limit)
            return;

        var count = 0;
        foreach (var ring in _rings)
            count += ring.SlotsLocked.Length;
        if (count == 0)
            return;

        var candidates = System.Buffers.ArrayPool<Candidate>.Shared.Rent(count);
        try
        {
            EvictRankedLocked(candidates, now, Math.Max(0, _bytes - Math.Max(0, limit)));
        }
        finally
        {
            System.Buffers.ArrayPool<Candidate>.Shared.Return(candidates, clearArray: true);
        }
    }

    private void EvictRankedLocked(
        Candidate[] candidates,
        long now,
        long excess,
        int maxClass = int.MaxValue,
        long keepBytes = 0,
        long classOneIdleBy = long.MinValue,
        long inUseAllowance = 0)
    {
        var n = 0;
        var eligible = 0L;
        var inUse = 0L;
        foreach (var ring in _rings)
        {
            var demand = ring.LiveDemand(now);
            var slots = ring.SlotsLocked;
            var head = slots.Length > 0 ? slots[0].Page.FromExclusive : 0;
            var idle = ring.LastUsedAt <= classOneIdleBy ? IdleRingBias : 0;
            foreach (var slot in slots)
            {
                var rank = Rank(slot, demand);
                if (rank.Class > maxClass)
                    continue;
                if (rank.Class == 1)
                {
                    // Every ring keeps its own head, whatever its log position, and a
                    // ring still replaying keeps its pages longer than an idle one.
                    rank = (1, rank.Key - head + idle, rank.Bytes);
                    if (idle == 0)
                        inUse += slot.Bytes;
                }
                candidates[n] = new Candidate(ring, slot, rank, n++);
                eligible += slot.Bytes;
            }
        }

        // Evicting within a class bound (issue #6150) frees only what that class holds
        // beyond the bytes it may keep.
        if (maxClass != int.MaxValue)
            excess = eligible - keepBytes - Math.Min(inUseAllowance, inUse);
        if (n == 0 || excess <= 0)
            return;

        Array.Sort(candidates, 0, n, EvictFirst.Instance);

        var chosen = 0;
        while (chosen < n && excess > 0)
            excess -= candidates[chosen++].Slot.Bytes;

        Array.Sort(candidates, 0, chosen, RingOrder.Instance);
        var start = 0;
        while (start < chosen)
        {
            var end = start + 1;
            while (end < chosen && ReferenceEquals(candidates[end].Ring, candidates[start].Ring))
                end++;
            _bytes -= candidates[start].Ring.RemoveManyLocked(candidates, start, end);
            _pageCount -= end - start;
            start = end;
        }
    }

    /// <summary>One page considered for eviction, with its rank.</summary>
    internal readonly record struct Candidate(ReplayPageRing Ring, ReplayPageRing.Slot Slot, (int Class, long Key, long Bytes) Rank, int Index);

    /// <summary>
    /// Orders candidates so the page to evict first comes first. Equal ranks
    /// keep scan order (ring, then ascending offset), so the order is
    /// deterministic although the sort is not stable.
    /// </summary>
    private sealed class EvictFirst : IComparer<Candidate>
    {
        public static readonly EvictFirst Instance = new();

        public int Compare(Candidate x, Candidate y)
        {
            var byRank = ReplayPageLedger.Compare(y.Rank, x.Rank);
            return byRank != 0 ? byRank : x.Index.CompareTo(y.Index);
        }
    }

    /// <summary>
    /// Groups candidates by ring so each ring's array is rebuilt once. Two rings
    /// whose identity hashes collide may interleave, which only splits one
    /// ring's removals into more than one rebuild; every chosen page is still
    /// removed exactly once.
    /// </summary>
    private sealed class RingOrder : IComparer<Candidate>
    {
        public static readonly RingOrder Instance = new();

        public int Compare(Candidate x, Candidate y) =>
            System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(x.Ring)
                .CompareTo(System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(y.Ring));
    }

    /// <summary>
    /// Orders two ranks: the one to evict first compares greater. A lower class
    /// goes first; within a class, the larger key, then the larger page.
    /// </summary>
    internal static int Compare((int Class, long Key, long Bytes) a, (int Class, long Key, long Bytes) b) =>
        a.Class != b.Class
            ? b.Class.CompareTo(a.Class)
            : a.Key != b.Key ? a.Key.CompareTo(b.Key) : a.Bytes.CompareTo(b.Bytes);

    /// <summary>
    /// The eviction rank of one page against its ring's live demand, the
    /// distinct next offsets of its readers in ascending order.
    /// </summary>
    internal static (int Class, long Key, long Bytes) Rank(ReplayPageRing.Slot slot, long[] demand)
    {
        var page = slot.Page;
        if (demand.Length == 0)
        {
            // No declared readers: the head is what the next wave reads first,
            // so the highest pages go first.
            return (1, page.FromExclusive, slot.Bytes);
        }

        if (demand[0] >= page.CoveredThroughInclusive)
            return (0, -slot.Sequence, slot.Bytes);

        // The first reader at or above the page's lower bound: one inside the
        // page needs it now.
        var at = LowerBound(demand, page.FromExclusive);
        if (at < demand.Length && demand[at] < page.CoveredThroughInclusive)
            return (2, 0, slot.Bytes);

        // Otherwise the nearest reader below it, which exists because the page
        // is demanded and no reader is inside it.
        return (2, page.FromExclusive - demand[at - 1], slot.Bytes);
    }

    private static int LowerBound(long[] sorted, long value)
    {
        int lo = 0, hi = sorted.Length;
        while (lo < hi)
        {
            var mid = (lo + hi) >>> 1;
            if (sorted[mid] < value)
                lo = mid + 1;
            else
                hi = mid;
        }

        return lo;
    }
}