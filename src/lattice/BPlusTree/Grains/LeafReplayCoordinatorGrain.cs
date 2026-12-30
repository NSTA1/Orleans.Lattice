using System;
using System.Buffers;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Default <see cref="ILeafReplayCoordinatorGrain"/>. Activated per
/// <c>{treeId}/{shardIndex}</c>. Forwards to the
/// <see cref="ICommitLogReader"/> resolved from DI, which is registered
/// unconditionally by <c>AddLattice</c> via <see cref="WalCommitLogReader"/>.
/// <para>
/// V1 amortisation: the most recently served slice is cached in memory for
/// a short window so two leaves on the same shard activating back-to-back
/// share one underlying commit-log read. The cache is invalidated as soon
/// as the requested range deviates from the cached slice.
/// </para>
/// <para>
/// Since issue #5896 that cache is replaced, whenever
/// <see cref="LatticeOptions.WalReplayPageRingBytes"/> is not <c>0</c>, by a
/// <see cref="ReplayPageRing"/> of unfiltered pages from which every leaf's
/// filtered slice is projected (<see cref="ReplaySliceProjection"/>), so each
/// page of the partition is read from storage once however many leaves replay
/// it. Pages are served only at the partition's current durable incarnation,
/// checked on every serve (<see cref="VerifyRingIncarnationAsync"/>).
/// </para>
/// </summary>
internal sealed class LeafReplayCoordinatorGrain(
    IGrainContext context,
    ILogger<LeafReplayCoordinatorGrain> logger)
    : ILeafReplayCoordinatorGrain, IGrainBase
{
    private static readonly IReadOnlyList<CommitLogSliceEntry> EmptySlice = Array.Empty<CommitLogSliceEntry>();
    private static readonly TimeSpan SliceCacheTtl = TimeSpan.FromSeconds(5);

    IGrainContext IGrainBase.GrainContext => context;

    private string? _treeId;
    private int _shardIndex = -1;
    private ICommitLogReader? _reader;

    // Last-served slice cache - V1 amortisation surface. The filter is part of
    // the key (issue #3565): a slice read for one leaf's ownership omits the
    // records excluded from it, so serving it to a leaf that owns something
    // else would hand that leaf a window with its own records missing.
    private long _cachedFromExclusive = -1;
    private long _cachedToInclusive = -1;
    private WalKeyFilter _cachedFilter;
    private DateTime _cachedAtUtc = DateTime.MinValue;
    private IReadOnlyList<CommitLogSliceEntry>? _cachedEntries;

    private void EnsureBindingsParsed()
    {
        if (_treeId is not null)
        {
            return;
        }

        var key = context.GrainId.Key.ToString() ?? string.Empty;
        var sep = key.LastIndexOf('/');
        if (sep <= 0 || sep == key.Length - 1)
        {
            throw new InvalidOperationException(
                $"LeafReplayCoordinatorGrain key '{key}' is not in the expected '{{treeId}}/{{shardIndex}}' shape.");
        }

        var treeId = key[..sep];
        var shardSegment = key[(sep + 1)..];
        if (!int.TryParse(shardSegment, out var shardIndex) || shardIndex < 0)
        {
            throw new InvalidOperationException(
                $"LeafReplayCoordinatorGrain key '{key}' has a non-integer or negative shard segment '{shardSegment}'.");
        }

        _treeId = treeId;
        _shardIndex = shardIndex;
        _reader = context.ActivationServices.GetRequiredService<ICommitLogReader>();
    }

    public Task<IReadOnlyList<CommitLogSliceEntry>> ReadSliceAsync(
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int budget,
        CancellationToken cancellationToken = default) =>
        ReadSliceThroughRingAsync(fromOffsetExclusive, toOffsetInclusive, budget, default, cancellationToken);

    public Task<IReadOnlyList<CommitLogSliceEntry>> ReadSliceAsync(
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int budget,
        WalKeyFilter filter,
        CancellationToken cancellationToken = default) =>
        AwaitDiagnostics.Enabled
            ? TimedServeAsync(ReadSliceThroughRingAsync(fromOffsetExclusive, toOffsetInclusive, budget, filter, cancellationToken), Stopwatch.GetTimestamp())
            : ReadSliceThroughRingAsync(fromOffsetExclusive, toOffsetInclusive, budget, filter, cancellationToken);

    /// <summary>Times one filtered serve for the benchmark census (#6166); only when the diagnostic is on.</summary>
    private static async Task<IReadOnlyList<CommitLogSliceEntry>> TimedServeAsync(Task<IReadOnlyList<CommitLogSliceEntry>> serve, long started)
    {
        try
        {
            return await serve;
        }
        finally
        {
            AwaitDiagnostics.Elapsed("leaf.replay.coordinator.serve", "leaf.replay.coordinator.serve.us", started, "leaf.replay.coordinator.serve.over-1s");
        }
    }

    /// <summary>How long a request joins a fill already reading its next page before issuing its own (condition A-e).</summary>
    internal static readonly TimeSpan ReplayPageFillAgingBound = TimeSpan.FromSeconds(30);

    /// <summary><see cref="ReplayPageFillAgingBound"/>, settable for tests.</summary>
    internal TimeSpan PageFillAgingBound { get; set; } = ReplayPageFillAgingBound;

    private long PageFillAgingTicks => (long)(PageFillAgingBound.TotalSeconds * Stopwatch.Frequency);

    private ReplayPageRing? _ring;

    /// <summary>The ring, or <see langword="null"/> when the page cache is disabled.</summary>
    internal ReplayPageRing? RingForTest => _ring;

    /// <summary>
    /// How long a declared or observed reader keeps protecting the pages it
    /// will read without reading or declaring again (issue #5877). Long enough
    /// to outlast a wait in the replay permit queue; a reader that reaches the
    /// head or abandons its replay withdraws sooner.
    /// </summary>
    internal static readonly TimeSpan ReplayDemandLease = TimeSpan.FromMinutes(10);

    private static readonly long ReplayDemandLeaseTicks =
        (long)(ReplayDemandLease.TotalSeconds * Stopwatch.Frequency);

    private ReplayPageRing? Ring()
    {
        if (_ring is null)
        {
            var budget = context.ActivationServices.GetService<IOptionsMonitor<LatticeOptions>>()?.CurrentValue.WalReplayPageRingBytes
                ?? LatticeOptions.DefaultWalReplayPageRingBytes;
            if (budget == 0)
                return null;

            // The pages are charged to the same working set as resident
            // leaves (issue #5877); a test supplies its own.
            var ledger = (context.ActivationServices.GetService<LeafResidentWorkingSet>() ?? LeafResidentWorkingSet.Shared).Pages;
            ledger.Configure(budget);
            _ring = new ReplayPageRing(ledger);
            StartIdleReleaseTimer();
        }

        return _ring;
    }

    /// <summary>How long a ring goes unused before the pages no reader needs are released (issue #6150).</summary>
    internal static readonly TimeSpan ReplayPageIdleRelease = TimeSpan.FromSeconds(30);

    /// <summary>How long a ring goes unused before every page is released, declared readers or not (issue #6150).</summary>
    internal static readonly TimeSpan ReplayPageIdleAbandon = TimeSpan.FromMinutes(2);

    private static readonly TimeSpan ReplayPageIdleCheckPeriod = TimeSpan.FromSeconds(10);

    private IGrainTimer? _idleReleaseTimer;

    private void StartIdleReleaseTimer()
    {
        try
        {
            _idleReleaseTimer = this.RegisterGrainTimer(
                ReleaseIdlePagesAsync,
                new GrainTimerCreationOptions(ReplayPageIdleCheckPeriod, ReplayPageIdleCheckPeriod) { Interleave = true });
        }
        catch
        {
            // No grain runtime (unit-test harness); the ring is then released only
            // by eviction and deactivation, as before.
            _idleReleaseTimer = null;
        }
    }

    private Task ReleaseIdlePagesAsync(CancellationToken cancellationToken)
    {
        ReleaseIdlePages(Stopwatch.GetTimestamp());
        return Task.CompletedTask;
    }

    /// <summary>
    /// Releases the ring's pages if it has gone idle, and trims the silo's speculative
    /// pages to their bound (issue #6150); the timer's body, exposed for tests.
    /// </summary>
    internal long ReleaseIdlePages(long now)
    {
        if (_ring is null)
            return 0;

        var freed = _ring.ReleaseIfIdle(
            now,
            (long)(ReplayPageIdleRelease.TotalSeconds * Stopwatch.Frequency),
            (long)(ReplayPageIdleAbandon.TotalSeconds * Stopwatch.Frequency));
        return freed + _ring.Ledger.TrimSpeculative(now);
    }

    /// <inheritdoc />
    public Task DeclareReplayDemandAsync(string reader, long nextExclusive)
    {
        ArgumentNullException.ThrowIfNull(reader);
        EnsureBindingsParsed();
        Ring()?.NoteDemand(reader, nextExclusive, ReplayDemandLeaseTicks);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task ClearReplayDemandAsync(string reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        _ring?.ClearDemand(reader);
        return Task.CompletedTask;
    }

    /// <summary>
    /// Serves a slice from the ring, filling the pages it lacks from storage
    /// (issue #5896). Equal to what a direct filtered read of the window would
    /// return (condition A-a), and never treats an offset above what a fill
    /// actually returned as empty (condition A-b).
    /// </summary>
    internal async Task<IReadOnlyList<CommitLogSliceEntry>> ReadSliceThroughRingAsync(
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int budget,
        WalKeyFilter filter,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (budget <= 0)
            throw new ArgumentOutOfRangeException(nameof(budget), "Budget must be positive.");
        if (fromOffsetExclusive < -1)
            throw new ArgumentOutOfRangeException(nameof(fromOffsetExclusive), "Offset must be >= -1.");
        if (toOffsetInclusive < fromOffsetExclusive)
            return EmptySlice;

        EnsureBindingsParsed();
        var ring = Ring();
        if (ring is null)
            return await ReadSliceCoreAsync(fromOffsetExclusive, toOffsetInclusive, budget, filter, cancellationToken);

        // The reader's position orders eviction only (issue #5877): it is
        // recorded before the read and advanced past what it was served.
        var reader = LeafReplayReaderContext.Current;
        var stampedShard = LeafReplayReaderContext.StampedShard;
        var plan = filter.IsUnbounded && stampedShard is null ? null : new SkipPlan(stampedShard);
        if (string.IsNullOrEmpty(reader))
            return await ServeFromRingAsync(ring, fromOffsetExclusive, toOffsetInclusive, budget, filter, null, plan, cancellationToken);

        ring.NoteDemand(reader, fromOffsetExclusive, ReplayDemandLeaseTicks);
        IReadOnlyList<CommitLogSliceEntry> served = await ServeFromRingAsync(ring, fromOffsetExclusive, toOffsetInclusive, budget, filter, reader, plan, cancellationToken);

        // Issue #6166: a serve that kept little for this reader - a skipped span, a page of
        // other shards' records, or a kept zone holding a handful of its own - would send the
        // leaf back, holding its replay permit, only to ask again from where it ended. Serve
        // on instead while the slice is under half a budget: the result is the slices
        // concatenated with intermediate markers elided (condition A-a), cut to the budget.
        // Bounded, so a call stays short.
        if (plan is not null && served.Count > 0 && served.Count < (budget + 1) / 2 && served[^1].Offset < toOffsetInclusive)
            served = await CoalesceServesAsync(ring, served, toOffsetInclusive, budget, filter, reader, plan, cancellationToken);

        if (served.Count == 0 || served[^1].Offset >= toOffsetInclusive)
            ring.ClearDemand(reader);
        else
            ring.NoteDemand(reader, served[^1].Offset, ReplayDemandLeaseTicks);
        return served;
    }

    /// <summary>
    /// Serves on from <paramref name="first"/> while the slice is under half a budget
    /// (issue #6166), joining each serve with the previous slice's trailing position marker
    /// elided, and cuts the result to the budget. The buffer is pooled; only the result is
    /// allocated.
    /// </summary>
    private async Task<IReadOnlyList<CommitLogSliceEntry>> CoalesceServesAsync(
        ReplayPageRing ring,
        IReadOnlyList<CommitLogSliceEntry> first,
        long toOffsetInclusive,
        int budget,
        WalKeyFilter filter,
        string reader,
        SkipPlan plan,
        CancellationToken cancellationToken)
    {
        var buffer = System.Buffers.ArrayPool<CommitLogSliceEntry>.Shared.Rent((2 * budget) + 2);
        var count = 0;
        try
        {
            for (var i = 0; i < first.Count; i++)
                buffer[count++] = first[i];

            var started = Stopwatch.GetTimestamp();
            for (var serves = 1;
                serves < MaxCoalescedServes
                && count < (budget + 1) / 2
                && buffer[count - 1].Offset < toOffsetInclusive
                && Stopwatch.GetElapsedTime(started) < MaxCoalescedServeTime;
                serves++)
            {
                var from = buffer[count - 1].Offset;
                ring.NoteDemand(reader, from, ReplayDemandLeaseTicks);
                var next = await ServeFromRingAsync(ring, from, toOffsetInclusive, budget, filter, reader, plan, cancellationToken);
                if (next.Count == 0)
                    break;

                if (IsPositionMarker(buffer[count - 1], filter, plan.StampedShard))
                    count--;
                var take = Math.Min(next.Count, buffer.Length - count);
                for (var i = 0; i < take; i++)
                    buffer[count++] = next[i];
                AwaitDiagnostics.Count("leaf.replay.coordinator.coalesced-serve");
                if (take < next.Count)
                    break;
            }

            // A prefix of the concatenation is a slice in its own right: the leaf advances by
            // the last offset it receives.
            return buffer.AsSpan(0, Math.Min(count, budget)).ToArray();
        }
        finally
        {
            buffer.AsSpan(0, count).Clear();
            System.Buffers.ArrayPool<CommitLogSliceEntry>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// One slice read's skip plan (issue #6166): the steps the partition last planned for this
    /// reader, consumed in order as coverage passes them, and dropped when the ring's epoch
    /// moves. Allocated once per filtered slice read; refilled when exhausted.
    /// </summary>
    private sealed class SkipPlan(int? stampedShard)
    {
        public int? StampedShard { get; } = stampedShard;

        private CommitLogSkip[] _steps = [];
        private int _next;
        private long _epoch;

        public void Set(CommitLogSkip[] steps, long epoch)
        {
            _steps = steps ?? [];
            _next = 0;
            _epoch = epoch;
        }

        /// <summary>
        /// The step holding offset <paramref name="covered"/> + 1, at <paramref name="epoch"/>;
        /// <see langword="null"/> when the plan does not reach it. A passed step taken part-way
        /// is still passable from there: its marker ends it.
        /// </summary>
        public CommitLogSkip? Take(long covered, long epoch)
        {
            if (epoch != _epoch)
            {
                _steps = [];
                return null;
            }

            while (_next < _steps.Length && _steps[_next].Last <= covered)
                _next++;
            if (_next == _steps.Length || _steps[_next].First > covered + 1)
                return null;
            return _steps[_next++];
        }
    }

    private async Task<IReadOnlyList<CommitLogSliceEntry>> ServeFromRingAsync(
        ReplayPageRing ring,
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int budget,
        WalKeyFilter filter,
        string? reader,
        SkipPlan? plan,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            await VerifyRingIncarnationAsync(cancellationToken);
            var epoch = ring.Epoch;
            var run = ring.RunFrom(fromOffsetExclusive);

            // Issue #5997: serve a wide slice from what the ring already holds
            // at the verified incarnation. It is served when it reached a bound,
            // or examined at least a narrow slice's worth before the ring's
            // coverage ended; otherwise the narrow path below reads the gap.
            if (ring.Incarnation is { } incarnation && run.Count > 0)
            {
                var wide = ReplaySliceProjection.ProjectWide(
                    run, fromOffsetExclusive, toOffsetInclusive, budget, filter, incarnation);
                if (wide.Complete || wide.Examined >= budget)
                    return wide.Slice;
            }

            var restart = false;
            Task<(ReplayPage? Page, bool Stale)>[]? ahead = null;
            var pageBytes = 0L;
            var allowance = 0L;
            var runAhead = 0L;
            var crossing = false;
            var askAt = plan is null ? long.MaxValue : fromOffsetExclusive;
            try
            {
                while (true)
                {
                    var (slice, complete, covered, examined) = crossing && ring.Incarnation is { } served
                        ? ReplaySliceProjection.ProjectWide(run, fromOffsetExclusive, toOffsetInclusive, budget, filter, served)
                        : ToIndexed(ReplaySliceProjection.Project(run, fromOffsetExclusive, toOffsetInclusive, budget, filter));

                    // Issue #6166: a miss is served narrow, one page per call, so readers that
                    // own data in the window move in step and share each read. A reader that owns
                    // at most one entry of a full page - a bulk-born leaf catching up through
                    // every other shard's seed - keeps going, as wide as a hit, rather than
                    // returning for one call per page; but it runs ahead of the readers that
                    // return each page only as far as the cache can hold for them, so they do not
                    // re-read what it passed. With a cache of a few pages it returns as they do.
                    var widening = false;
                    if (!crossing)
                    {
                        if (complete)
                        {
                            if (slice.Length > 1 || covered >= toOffsetInclusive || ring.Incarnation is null || run.Count == 0)
                                return slice;
                            if (pageBytes == 0)
                                pageBytes = ReplayPageRing.EstimateBytes(run[run.Count - 1]);
                            allowance = ring.Ledger.ReadAheadBytes(ring.LiveDemand(Stopwatch.GetTimestamp()).Length) / Math.Max(1, pageBytes);
                            if (allowance == 0)
                                return slice;
                            crossing = true;
                            continue;
                        }
                    }
                    else if (complete)
                    {
                        return slice;
                    }
                    else if (examined >= budget)
                    {
                        if (slice.Length > 1 || runAhead >= allowance)
                            return slice;
                        widening = true;

                        // Its position orders eviction while it crosses the span (issue #5877).
                        if (reader is not null)
                            ring.NoteDemand(reader, covered, ReplayDemandLeaseTicks);
                    }

                    // Issue #6166: before reading, ask the partition whether it can prove the span
                    // holds nothing this reader keeps - a bulk-born leaf owes every shard's seed
                    // to its birth close and keeps almost none of it. A span it cannot pass is
                    // read as far as the partition says it must be, and asked about again there.
                    // The partition plans many steps per call, so the plan is asked again only
                    // once coverage has passed what it reached.
                    if (covered >= askAt)
                    {
                        var step = plan!.Take(covered, epoch);
                        if (step is null)
                        {
                            var planStarted = AwaitDiagnostics.StartedAt();
                            var steps = await _reader!.SkipUnownedAsync(
                                _treeId!, _shardIndex, covered, toOffsetInclusive, filter, plan.StampedShard, SkipPlanSteps, cancellationToken);
                            AwaitDiagnostics.Elapsed("leaf.replay.coordinator.plan", "leaf.replay.coordinator.plan.us", planStarted);
                            if (ring.Epoch != epoch)
                            {
                                restart = true;
                                break;
                            }

                            plan.Set(steps, epoch);
                            step = plan.Take(covered, epoch);
                        }

                        if (step is { Skipped: true } passed)
                            return WithSkippedTail(slice, filter, passed.Last, passed.Marker);
                        askAt = step is { } read ? read.Last : long.MaxValue;
                    }

                    // Once a page has shown the reader owns none of it, the pages ahead are read
                    // together, each from its own low bound: a page covers only through what its
                    // fill returned, so one that overlaps or leaves a gap is stitched only where
                    // it is contiguous (condition A-b).
                    var examineLeft = (long)budget * ReplaySliceProjection.RingExamineFactor - examined;
                    var span = Math.Min(Math.Max(examineLeft, budget), toOffsetInclusive - covered);
                    var count = widening
                        ? (int)Math.Clamp(Math.Min((span + budget - 1) / budget, allowance - runAhead), 1, RingFillAhead)
                        : 1;
                    if (askAt != long.MaxValue)
                        count = (int)Math.Clamp((askAt - covered + budget - 1) / budget, 1, count);
                    if (widening)
                        runAhead += count;
                    ahead ??= System.Buffers.ArrayPool<Task<(ReplayPage? Page, bool Stale)>>.Shared.Rent(RingFillAhead);
                    for (var i = 0; i < count; i++)
                        ahead[i] = FillOrJoinAsync(ring, covered + ((long)i * budget), toOffsetInclusive, budget, cancellationToken);

                    (ReplayPage? Page, bool Stale) first;
                    try
                    {
                        first = await ahead[0];
                    }
                    catch
                    {
                        await DrainAheadAsync(ahead, 1, count);
                        throw;
                    }

                    if (first.Stale || ring.Epoch != epoch)
                    {
                        restart = true;
                        await DrainAheadAsync(ahead, 1, count);
                        break;
                    }

                    // Storage holds nothing more in the window: a direct read would
                    // return exactly what is projected.
                    if (first.Page is null)
                    {
                        await DrainAheadAsync(ahead, 1, count);
                        return slice;
                    }

                    run.Add(first.Page);
                    pageBytes = ReplayPageRing.EstimateBytes(first.Page);
                    for (var i = 1; i < count; i++)
                    {
                        // A read-ahead page is optional: a fault, a stale fill or a hole
                        // leaves the run where the first page left it, and the next round
                        // fills from there.
                        try
                        {
                            var (page, stale) = await ahead[i];
                            if (!stale && page is not null && ring.Epoch == epoch)
                                run.Add(page);
                        }
                        catch when (!cancellationToken.IsCancellationRequested)
                        {
                        }
                    }
                }
            }
            finally
            {
                if (ahead is not null)
                    System.Buffers.ArrayPool<Task<(ReplayPage? Page, bool Stale)>>.Shared.Return(ahead, clearArray: true);
            }

            if (!restart)
                return EmptySlice;
        }
    }

    /// <summary>The most serves one slice read coalesces while its slice is under half a budget (issue #6166).</summary>
    internal const int MaxCoalescedServes = 64;

    /// <summary>The steps a ring serve asks the partition to plan at once (issue #6166).</summary>
    internal const int SkipPlanSteps = WalShardGrain.MaxSkipPlanSteps;

    /// <summary>How long one slice read keeps coalescing serves past lone position markers (issue #6166).</summary>
    internal static readonly TimeSpan MaxCoalescedServeTime = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Whether <paramref name="entry"/> is a keyed record the reader's replay judge rejects
    /// - excluded by <paramref name="filter"/>, or stamped for a shard other than
    /// <paramref name="stampedShard"/> - so it carries nothing but a position.
    /// </summary>
    private static bool IsPositionMarker(in CommitLogSliceEntry entry, WalKeyFilter filter, int? stampedShard)
    {
        var mutation = entry.Mutation;
        return WalKeyFilter.IsKeyScoped(mutation.Kind)
            && mutation.Key is not null
            && (filter.Excludes(mutation.Kind, mutation.Key) || (stampedShard is int shard && mutation.ShardIndex != shard));
    }

    /// <summary>
    /// The most pages a ring miss reads at once (issue #6166): the fills are
    /// independent reads of the partition from consecutive low bounds, joinable by
    /// any other reader, so a filtered reader crossing a wide window waits for one
    /// round of reads per this many pages instead of one per page. Each is bounded
    /// by the slice budget, so a serve holds at most this many in flight.
    /// </summary>
    internal const int RingFillAhead = 8;

    /// <summary>
    /// <paramref name="slice"/> continued by a skipped span whose last entry is
    /// <paramref name="markerOffset"/> (issue #6166): the slice's own trailing marker, if
    /// any, is elided as an intermediate marker and the span's marker ends the slice, as a
    /// filtered read of both windows concatenated returns (condition A-a).
    /// </summary>
    private static CommitLogSliceEntry[] WithSkippedTail(CommitLogSliceEntry[] slice, WalKeyFilter filter, long markerOffset, in LatticeMutation marker)
    {
        var kept = slice.Length > 0 && filter.Excludes(slice[^1].Mutation.Kind, slice[^1].Mutation.Key)
            ? slice.Length - 1
            : slice.Length;
        var result = new CommitLogSliceEntry[kept + 1];
        Array.Copy(slice, result, kept);
        result[kept] = new CommitLogSliceEntry(markerOffset, marker);
        return result;
    }

    private static ReplaySliceProjection.IndexedProjection ToIndexed(
        (CommitLogSliceEntry[] Slice, bool Complete, long CoveredThroughInclusive) narrow) =>
        new(narrow.Slice, narrow.Complete, narrow.CoveredThroughInclusive, 0);

    /// <summary>Observes the fills read ahead that a serve no longer needs; their pages stay cached.</summary>
    private static async Task DrainAheadAsync(Task<(ReplayPage? Page, bool Stale)>[] ahead, int from, int count)
    {
        for (var i = from; i < count; i++)
        {
            try
            {
                await ahead[i];
            }
            catch
            {
                // A read-ahead page is optional; its fill already logged the fault.
            }
        }
    }

    /// <summary>
    /// Checks the ring against the partition's current durable incarnation and
    /// drops every page on a mismatch (issue #5896, condition I3). An in-memory
    /// call on the WAL shard grain; no storage is read.
    /// </summary>
    internal async Task VerifyRingIncarnationAsync(CancellationToken cancellationToken)
    {
        var ring = _ring;
        if (ring is null)
            return;

        cancellationToken.ThrowIfCancellationRequested();
        var started = AwaitDiagnostics.StartedAt();
        var incarnation = await ReadIncarnationAsync();
        AwaitDiagnostics.Elapsed("leaf.replay.coordinator.incarnation", "leaf.replay.coordinator.incarnation.us", started);
        if (ring.Incarnation != incarnation)
            ring.Reset(incarnation);
    }

    private Task<long>? _incarnationInFlight;
    private Task<long>? _incarnationNext;
    private Func<ValueTask<long>>? _readIncarnation;

    /// <summary>Partition incarnation reads issued, for tests (issue #6166).</summary>
    internal long IncarnationReadsForTest { get; private set; }

    /// <summary>
    /// Reads the partition incarnation, sharing one read among the requests that ask
    /// while another read is in flight (issue #6166). A read issued before a request
    /// arrived could predate an advance that request must observe, so a request never
    /// joins the read in flight: it joins the next one, which is issued once that read
    /// completes and so after every request that joined it. Every serve and fill therefore
    /// still observes an incarnation read issued after it asked (conditions I2 and I3),
    /// while a burst of concurrent serves costs two reads rather than one each. Runs in
    /// the grain's turns, so the two fields need no synchronisation.
    /// </summary>
    internal ValueTask<long> ReadIncarnationAsync()
    {
        var inFlight = _incarnationInFlight;
        if (inFlight is null || inFlight.IsCompleted)
            return IssueIncarnationRead();
        return new ValueTask<long>(_incarnationNext ??= ReadIncarnationAfterAsync(inFlight));
    }

    private ValueTask<long> IssueIncarnationRead()
    {
        IncarnationReadsForTest++;
        if (AwaitDiagnostics.Enabled)
            AwaitDiagnostics.Count("leaf.replay.coordinator.incarnation.read");
        var read = _reader!.GetIncarnationAsync(_treeId!, _shardIndex, CancellationToken.None);
        if (read.IsCompleted)
            return read;
        var task = read.AsTask();
        _incarnationInFlight = task;
        return new ValueTask<long>(task);
    }

    private async Task<long> ReadIncarnationAfterAsync(Task<long> inFlight)
    {
        try
        {
            await inFlight;
        }
        catch
        {
            // Its own requests observe its fault; this read is issued regardless.
        }

        _incarnationNext = null;
        return await IssueIncarnationRead();
    }

    private async Task<(ReplayPage? Page, bool Stale)> FillOrJoinAsync(
        ReplayPageRing ring, long fromExclusive, long toInclusive, int budget, CancellationToken cancellationToken)
    {
        var now = Stopwatch.GetTimestamp();
        var agingTicks = PageFillAgingTicks;
        var epoch = ring.Epoch;

        // Issue #6806: after a failover many cold leaves replay one partition from
        // nearby but distinct offsets. One whose offset lies inside another's fill
        // window waits on that read and takes the suffix past its own offset, rather
        // than issuing an overlapping range read of its own.
        var fill = ring.JoinFill(fromExclusive, now, agingTicks);
        if (fill is null && ring.JoinCoveringFill(fromExclusive, now, agingTicks) is { } covering)
        {
            ReplayPage? shared;
            try
            {
                shared = await AwaitFillAsync(ring, covering, cancellationToken);
            }
            catch (Exception) when (covering.WasLeft && !cancellationToken.IsCancellationRequested)
            {
                return ring.Epoch != epoch ? (null, true) : await FillOrJoinAsync(ring, fromExclusive, toInclusive, budget, cancellationToken);
            }

            if (ring.Epoch != epoch)
                return (null, true);

            // The shared read reached past this request's offset: the suffix above it
            // is a contiguous page of its own. Otherwise the shared window either held
            // nothing (and so neither does this one, when the shared ceiling is no
            // lower), or its budget ran out short of this offset and it must read for itself.
            if (shared is not null && shared.Entries[^1].Offset > fromExclusive)
                return (Reroot(shared, fromExclusive, toInclusive, budget), false);
            if (shared is null && covering.ToInclusive >= toInclusive)
                return (null, false);

            now = Stopwatch.GetTimestamp();
            fill = ring.JoinFill(fromExclusive, now, agingTicks);
        }

        var joined = fill is not null;
        fill ??= ring.StartFill(fromExclusive, token => FillAsync(ring, fromExclusive, toInclusive, budget, token), now, toInclusive, budget);

        ReplayPage? page;
        try
        {
            page = await AwaitFillAsync(ring, fill, cancellationToken);
        }
        catch (Exception) when (joined && fill.WasLeft && !cancellationToken.IsCancellationRequested)
        {
            // Issue #7131: a read others had given up on was joined and did not end well, or
            // was cancelled at its bound. Its fault is not this request's: it reads for itself.
            return ring.Epoch != epoch ? (null, true) : await FillOrJoinAsync(ring, fromExclusive, toInclusive, budget, cancellationToken);
        }

        if (ring.Epoch != epoch)
            return (null, true);

        // A joined fill may have read a shorter window than this request
        // needs; it is still a contiguous page from the same offset.
        if (page is not null && page.Entries[^1].Offset > toInclusive)
        {
            var within = Array.FindAll(page.Entries, e => e.Offset <= toInclusive);
            page = within.Length == 0 ? null : new ReplayPage(fromExclusive, within, page.Incarnation);
        }

        return (page, false);
    }

    /// <summary>
    /// Waits on <paramref name="fill"/> and leaves it under its own key; a wait the
    /// caller abandons, with nobody else waiting, lets the fill run only to its aging
    /// bound (issues #6695 and #7131).
    /// </summary>
    private async Task<ReplayPage?> AwaitFillAsync(ReplayPageRing ring, ReplayPageRing.Fill fill, CancellationToken cancellationToken)
    {
        var abandoned = false;
        try
        {
            return await fill.Task.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            abandoned = true;
            throw;
        }
        finally
        {
            ring.LeaveFill(fill.FromExclusive, fill, abandoned, Stopwatch.GetTimestamp(), PageFillAgingTicks);
        }
    }

    /// <summary>
    /// Projects the part of <paramref name="shared"/> above <paramref name="fromExclusive"/>,
    /// through <paramref name="toInclusive"/> and at most <paramref name="budget"/> entries,
    /// as a page of its own: the shared page is contiguous, so is any suffix of it.
    /// </summary>
    private static ReplayPage? Reroot(ReplayPage shared, long fromExclusive, long toInclusive, int budget)
    {
        var entries = shared.Entries;
        var start = 0;
        while (entries[start].Offset <= fromExclusive)
            start++;
        var end = start;
        while (end < entries.Length && end - start < budget && entries[end].Offset <= toInclusive)
            end++;
        return end == start ? null : new ReplayPage(fromExclusive, entries[start..end], shared.Incarnation);
    }

    /// <summary>Reads one page through <see cref="ReplayPageRing.FillAsync"/>, logging a failed read.</summary>
    private async Task<ReplayPage?> FillAsync(ReplayPageRing ring, long fromExclusive, long toInclusive, int budget, CancellationToken cancellationToken)
    {
        try
        {
            return await ring.FillAsync(_reader!, _treeId!, _shardIndex, fromExclusive, toInclusive, budget, _readIncarnation ??= ReadIncarnationAsync, cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger.LogWarning(
                ex,
                "Replay page fill failed for tree={TreeId} shard={ShardIndex} from={From} to={To}.",
                _treeId, _shardIndex, fromExclusive, toInclusive);
            throw;
        }
    }

    Task IGrainBase.OnDeactivateAsync(DeactivationReason reason, CancellationToken token)
    {
        _idleReleaseTimer?.Dispose();
        _idleReleaseTimer = null;
        _ring?.Clear();
        return Task.CompletedTask;
    }

    private async Task<IReadOnlyList<CommitLogSliceEntry>> ReadSliceCoreAsync(
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int budget,
        WalKeyFilter filter,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (budget <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(budget), "Budget must be positive.");
        }
        if (fromOffsetExclusive < -1)
        {
            throw new ArgumentOutOfRangeException(nameof(fromOffsetExclusive), "Offset must be >= -1.");
        }
        if (toOffsetInclusive < fromOffsetExclusive)
        {
            return EmptySlice;
        }

        EnsureBindingsParsed();

        // V1 cache - serve from cache when the new range matches the
        // cached window byte-for-byte and the entry has not aged past
        // the TTL. Conservative on purpose: any deviation falls
        // through to a fresh read.
        if (_cachedEntries is not null
            && _cachedFromExclusive == fromOffsetExclusive
            && _cachedToInclusive == toOffsetInclusive
            && _cachedFilter == filter
            && DateTime.UtcNow - _cachedAtUtc < SliceCacheTtl)
        {
            // Issue #2899. The key is the range, and narrowing spends WIDTH,
            // not span - a narrowed retry re-presents the identical range with
            // a smaller budget, so it matches this entry exactly. Handing back
            // the wider cached slice would ignore the budget and give a replay
            // that had just narrowed under memory pressure the very allocation
            // it narrowed to avoid, with no narrower read ever reaching
            // storage. Truncating keeps the ascending prefix, which is what the
            // replay loops need since they advance by the last offset they see.
            // The instance is returned verbatim when it already fits, so the
            // shared-read amortisation this cache exists for is unaffected.
            return _cachedEntries.Count <= budget
                ? _cachedEntries
                : _cachedEntries.Take(budget).ToList();
        }

        // Single flight (issue #5877). Reads interleave, so an identical
        // request arriving while one is in storage would otherwise read storage
        // again, where under serial calls it queued and then hit the cache. It
        // joins the read in flight instead. The lookup and the insertion are one
        // synchronous segment, so two arrivals cannot both start a read.
        var key = new SliceKey(fromOffsetExclusive, toOffsetInclusive, filter);
        _inFlightSlices ??= [];
        if (!_inFlightSlices.TryGetValue(key, out var shared))
        {
            shared = ReadAndCacheSliceAsync(key, budget);

            // A read that completed synchronously has already run its finally,
            // so registering it would leave a completed entry no one removes.
            if (!shared.IsCompleted)
                _inFlightSlices[key] = shared;
        }

        // Each joiner waits on its own token: one caller's cancellation ends
        // only that caller's wait, never the shared read the others are on.
        //
        // The budget is deliberately NOT part of the key. The shared read ran
        // with the first caller's budget, so a joiner gets at most that many
        // entries - a prefix of its window, cut to its own budget below. A
        // shorter slice than asked for is correct, because replay advances by
        // the last offset it receives; it is exactly what a cache hit already
        // returns. Keying on the budget would only split identical windows
        // into separate storage reads.
        var entries = await shared.WaitAsync(cancellationToken);
        return entries.Count <= budget ? entries : entries.Take(budget).ToList();
    }

    /// <summary>
    /// The storage read behind one in-flight slice. It runs on no caller's
    /// cancellation token, because several callers may be waiting on it; each
    /// abandons its own wait instead (see <see cref="ReadSliceCoreAsync"/>).
    /// </summary>
    private async Task<IReadOnlyList<CommitLogSliceEntry>> ReadAndCacheSliceAsync(SliceKey key, int budget)
    {
        var (fromOffsetExclusive, toOffsetInclusive, filter) = key;
        var cancellationToken = CancellationToken.None;
        IReadOnlyList<CommitLogSliceEntry> result;
        try
        {
            if (filter.IsUnbounded)
            {
                // An unbounded filter excludes nothing, so it takes the
                // unfiltered read and leaves that path exactly as it was.
                var collected = new List<CommitLogSliceEntry>();
                await foreach (var (offset, mutation) in _reader!.ReadAsync(
                    _treeId!, _shardIndex, fromOffsetExclusive, cancellationToken))
                {
                    if (offset > toOffsetInclusive)
                    {
                        break;
                    }
                    collected.Add(new CommitLogSliceEntry(offset, mutation));
                    if (collected.Count >= budget)
                    {
                        break;
                    }
                }

                result = collected;
            }
            else
            {
                result = await ReadFilteredSliceAsync(
                    fromOffsetExclusive, toOffsetInclusive, budget, filter, cancellationToken);
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Commit-log read failed for tree={TreeId} shard={ShardIndex} from={From} to={To}.",
                _treeId, _shardIndex, fromOffsetExclusive, toOffsetInclusive);
            throw;
        }
        finally
        {
            _inFlightSlices?.Remove(key);
        }

        _cachedFromExclusive = fromOffsetExclusive;
        _cachedToInclusive = toOffsetInclusive;
        _cachedFilter = filter;
        _cachedAtUtc = DateTime.UtcNow;
        _cachedEntries = result;
        return result;
    }

    /// <summary>
    /// Slice reads in storage right now, by window, so an identical request
    /// joins one instead of starting another (issue #5877). Created on first
    /// use; an entry is removed when its read ends, however it ends.
    /// </summary>
    private Dictionary<SliceKey, Task<IReadOnlyList<CommitLogSliceEntry>>>? _inFlightSlices;

    /// <summary>The window a slice read is for, as the single-flight key.</summary>
    private readonly record struct SliceKey(long FromOffsetExclusive, long ToOffsetInclusive, WalKeyFilter Filter);

    /// <summary>
    /// Reads one filtered slice. The budget bounds the entries the read
    /// examines, and what it keeps is gathered in a pooled buffer, because on a
    /// partition shared by many leaves a slice keeps little of its window and
    /// only the exact-length result needs to be allocated.
    /// </summary>
    private async Task<IReadOnlyList<CommitLogSliceEntry>> ReadFilteredSliceAsync(
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int budget,
        WalKeyFilter filter,
        CancellationToken cancellationToken)
    {
        var buffer = ArrayPool<CommitLogSliceEntry>.Shared.Rent(Math.Min(budget, 64));
        var count = 0;
        try
        {
            await foreach (var (offset, mutation) in _reader!.ReadFilteredAsync(
                _treeId!, _shardIndex, fromOffsetExclusive, toOffsetInclusive, budget, filter, cancellationToken))
            {
                if (offset > toOffsetInclusive)
                {
                    break;
                }

                if (count == buffer.Length)
                {
                    var larger = ArrayPool<CommitLogSliceEntry>.Shared.Rent(buffer.Length * 2);
                    buffer.AsSpan(0, count).CopyTo(larger);
                    ArrayPool<CommitLogSliceEntry>.Shared.Return(buffer, clearArray: true);
                    buffer = larger;
                }

                buffer[count++] = new CommitLogSliceEntry(offset, mutation);

                // Defensive only: a reader that honours the examined bound can
                // never deliver more entries than it was allowed to examine.
                if (count >= budget)
                {
                    break;
                }
            }

            return count == 0 ? EmptySlice : buffer.AsSpan(0, count).ToArray();
        }
        finally
        {
            // Only the written prefix holds references. The grow path above
            // still clears wholesale, because there the write filled the
            // entire array and the prefix is the array.
            buffer.AsSpan(0, count).Clear();
            ArrayPool<CommitLogSliceEntry>.Shared.Return(buffer);
        }
    }

    public async Task<long> GetHeadOffsetAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureBindingsParsed();
        return await _reader!.GetHeadOffsetAsync(_treeId!, _shardIndex, cancellationToken);
    }

    /// <inheritdoc />
    public Task<WalSplitCut> GetReplayCutAsync(
        WalAppendStamp reader,
        string? lowInclusive,
        string? highExclusive,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureBindingsParsed();
        return _reader!.GetReplayCutAsync(_treeId!, _shardIndex, reader, lowInclusive, highExclusive, cancellationToken);
    }

    public async Task<long> GetTailOffsetAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureBindingsParsed();
        return await _reader!.GetTailOffsetAsync(_treeId!, _shardIndex, cancellationToken);
    }
}
