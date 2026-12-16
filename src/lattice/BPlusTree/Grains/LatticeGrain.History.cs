using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Per-key change-history read path. The primary read is a prefix scan over the
/// tree's durable history view (the append-only revision rows the history view
/// stores at <c>{key}/{encodedHlc}</c> in the <c>view-{name}</c> tree), reusing the
/// ordinary entry range-scan machinery rather than a bespoke reader. When no history
/// view is enabled it falls back, best-effort, to the retained source
/// write-ahead-log window and honestly reports truncation at the garbage-collection
/// trim point.
/// </summary>
internal sealed partial class LatticeGrain
{
    /// <summary>
    /// How long this activation remembers that the durable view registry holds no
    /// history view for its tree, so a tree without one does not pay a registry call
    /// per history read. A history view created meanwhile is found once it lapses, or
    /// at once on a silo whose catalog already holds it.
    /// </summary>
    internal static readonly TimeSpan DurableHistoryViewMissTtl = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long the first page of a history-view read waits for the view to apply
    /// every source write committed before the read (#6705). Best effort: when it
    /// elapses the read serves what the view already holds.
    /// </summary>
    internal static readonly TimeSpan HistoryViewCatchUpTimeout = TimeSpan.FromSeconds(2);

    private long _durableHistoryViewMissUntil;

    // The durable record last resolved to this tree's history view, and what it
    // resolved to: a read whose lookup returns the same record reuses it rather
    // than re-hydrating the projection.
    private RuntimeViewRegistration? _durableHistoryRecord;
    private ViewRegistration? _durableHistoryRegistration;

    /// <inheritdoc />
    public Task<EntryHistoryPage> ScanEntryHistoryAsync(
        string key,
        HybridLogicalClock? fromHlc,
        HybridLogicalClock? toHlc,
        int limit,
        string? continuation,
        CancellationToken cancellationToken = default) =>
        ScanEntryHistoryAsync(key, fromHlc, toHlc, limit, continuation, reverse: false, cancellationToken);

    /// <inheritdoc />
    public async Task<EntryHistoryPage> ScanEntryHistoryAsync(
        string key,
        HybridLogicalClock? fromHlc,
        HybridLogicalClock? toHlc,
        int limit,
        string? continuation,
        bool reverse,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ThrowIfSystemTree();
        if (limit <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(limit), limit, "The page limit must be greater than zero.");
        }

        var effectiveLimit = Math.Min(limit, EntryHistoryReader.MaxPageSize);

        // Fail-closed read enforcement: a caller may only observe a key's change
        // history if the access gate admits a point read of that key. A denied
        // key reports an empty timeline (not-found semantics), never throwing,
        // matching the point-read surfaces. Inherits the null-gate / gate-bypass
        // zero-cost short-circuit, so the default host pays nothing here.
        if (!await IsPointReadAllowedAsync(key, cancellationToken))
        {
            return new EntryHistoryPage
            {
                Revisions = Array.Empty<EntryRevision>(),
                Continuation = null,
                Truncated = false,
                EarliestAvailable = HybridLogicalClock.Zero,
                Source = EntryHistorySource.None,
            };
        }

        var registration = TryFindHistoryView() ?? await TryResolveDurableHistoryViewAsync(cancellationToken);
        if (registration is not null)
        {
            return await ScanHistoryViewAsync(registration, key, fromHlc, toHlc, effectiveLimit, continuation, reverse, cancellationToken);
        }

        return reverse
            ? await ScanWalWindowReverseAsync(key, fromHlc, toHlc, effectiveLimit, continuation, cancellationToken)
            : await ScanWalWindowAsync(key, fromHlc, toHlc, effectiveLimit, continuation, cancellationToken);
    }

    /// <summary>
    /// Finds this tree's history view in the cluster-wide durable runtime-view
    /// registry when this silo's in-memory catalog has no entry for it: a runtime
    /// view is registered in the catalog of the silo that created it (or one where
    /// its maintainer re-hydrated), so a history read served on any other silo
    /// would otherwise fall back to the write-ahead-log window. The resolved
    /// registration serves this read only and is not added to the catalog.
    /// Returns <see langword="null"/> when views are not registered, no durable
    /// history view sources this tree, or the registry cannot be read.
    /// </summary>
    private async Task<ViewRegistration?> TryResolveDurableHistoryViewAsync(CancellationToken cancellationToken)
    {
        if (services.GetService<IViewCatalog>() is null
            || services.GetService<RuntimeViewProjectionProviderCatalog>() is not { } providers)
        {
            return null;
        }

        // Most trees have no history view: remember a miss for a while, so their history
        // reads do not each pay a registry call.
        if (Environment.TickCount64 < _durableHistoryViewMissUntil)
        {
            return null;
        }

        RuntimeViewRegistration[] records;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();

            // The registry filters to this tree's candidates, so the read transfers
            // and allocates only those, not every runtime view in the cluster.
            records = await grainFactory.GetGrain<IViewRegistryGrain>(IViewRegistryGrain.SingletonKey)
                .ListAccumulativeBySourceAsync(TreeId);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "Tree '{TreeId}' could not read the durable view registry for its history view; reading the write-ahead-log window instead.", TreeId);
            return null;
        }

        foreach (var record in records)
        {
            // The registry already filters; re-check, since the answer crossed the wire.
            if (!record.Accumulative
                || record.IsAggregation
                || !string.Equals(record.SourceTreeId, TreeId, StringComparison.Ordinal))
            {
                continue;
            }

            if (_durableHistoryRegistration is { } cached && record.Equals(_durableHistoryRecord))
            {
                return cached;
            }

            if (RuntimeViewRehydrator.Resolve(record, services, providers, logger) is { Projection: HistoryLatticeViewProjection } registration)
            {
                _durableHistoryRecord = record;
                _durableHistoryRegistration = registration;
                return registration;
            }
        }

        _durableHistoryRecord = null;
        _durableHistoryRegistration = null;
        _durableHistoryViewMissUntil = Environment.TickCount64 + (long)DurableHistoryViewMissTtl.TotalMilliseconds;
        return null;
    }

    /// <summary>
    /// Finds this tree's durable history-view registration (an accumulative view
    /// driven by the built-in history projection whose source is this tree), or
    /// <see langword="null"/> when none is enabled or the views feature is not
    /// registered.
    /// </summary>
    private ViewRegistration? TryFindHistoryView()
    {
        var catalog = services.GetService<IViewCatalog>();
        if (catalog is null)
        {
            return null;
        }

        foreach (var registration in catalog.All())
        {
            if (registration.Accumulative
                && registration.Projection is HistoryLatticeViewProjection
                && string.Equals(registration.SourceTreeId, TreeId, StringComparison.Ordinal))
            {
                return registration;
            }
        }

        return null;
    }

    /// <summary>
    /// Prefix-scans the history view's active-generation tree for a key's revision
    /// rows, decoding and mapping each into an <see cref="EntryRevision"/>. A reverse
    /// read scans the same window descending, so the newest rows come first and the
    /// continuation (the last, oldest, row returned) bounds the next page above. The scan
    /// is read-only and runs under an authorised view-read scope; it never perturbs
    /// the maintainer or its write-ahead-log pins.
    /// </summary>
    private async Task<EntryHistoryPage> ScanHistoryViewAsync(
        ViewRegistration registration,
        string key,
        HybridLogicalClock? fromHlc,
        HybridLogicalClock? toHlc,
        int effectiveLimit,
        string? continuation,
        bool reverse,
        CancellationToken cancellationToken)
    {
        var codec = services.GetRequiredService<HistoryRowCodec>();
        var maintainer = grainFactory.GetGrain<IViewMaintainerGrain>(registration.ViewName);

        var catchingUp = continuation is null
            && !await CatchUpHistoryViewAsync(maintainer, registration.ViewName, cancellationToken);

        var (startInclusive, endExclusive) = reverse
            ? EntryHistoryReader.ResolveReverseViewScanWindow(key, fromHlc, toHlc, continuation)
            : EntryHistoryReader.ResolveViewScanWindow(key, fromHlc, continuation);

        var revisions = new List<EntryRevision>(Math.Min(effectiveLimit, 16));
        string? continuationOut = null;

        using (ViewReadContext.BeginScope())
        {
            var activeTreeId = await maintainer.GetActiveTreeIdAsync(cancellationToken);
            var viewTree = grainFactory.GetGrain<ILattice>(activeTreeId);

            // ScanEntriesAsync, not EntriesAsync: the history view is read from a
            // [StatelessWorker] LatticeGrain, so a MoveNext can land on a worker
            // that has no record of the enumerator and abort the timeline scan.
            await foreach (var entry in viewTree
                .ScanEntriesAsync(startInclusive, endExclusive, reverse, cancellationToken: cancellationToken))
            {
                var row = codec.Decode(entry.Value);

                // The prefix {key}/ can also catch a nested key ({key}/child/...);
                // the decoded SourceKey is the exact filter.
                if (!string.Equals(row.SourceKey, key, StringComparison.Ordinal))
                {
                    continue;
                }

                if (toHlc is { } to && row.Timestamp.CompareTo(to) > 0)
                {
                    if (reverse)
                    {
                        continue;
                    }

                    // Rows for a single key arrive in ascending HLC order, so the
                    // first one past the upper bound ends the in-range timeline.
                    continuationOut = null;
                    break;
                }

                if (fromHlc is { } from && row.Timestamp.CompareTo(from) < 0)
                {
                    if (reverse)
                    {
                        // Descending order: every later row is older still.
                        continuationOut = null;
                        break;
                    }

                    continue;
                }

                revisions.Add(EntryHistoryReader.MapViewRow(row, EntryHistoryReader.DefaultValuePreviewBudget));
                if (revisions.Count >= effectiveLimit)
                {
                    continuationOut = entry.Key;
                    break;
                }
            }
        }

        return new EntryHistoryPage
        {
            Revisions = revisions,
            Continuation = continuationOut,
            Truncated = false,
            EarliestAvailable = HybridLogicalClock.Zero,
            Source = EntryHistorySource.View,
            ViewCatchingUp = catchingUp,
        };
    }

    /// <summary>
    /// Drives the history view's maintainer to apply every source write committed
    /// before this read, bounded by <see cref="HistoryViewCatchUpTimeout"/> (#6705).
    /// </summary>
    /// <remarks>
    /// The maintainer's own timer drain runs in the <see cref="LatticeReplayAdmissionClass.Bulk"/>
    /// replay admission class (#6596), which yields to foreground replays and can be
    /// refused outright while they hold the gate. A reader relying on that drain alone
    /// could then see an empty timeline for writes it had just made, for as long as the
    /// foreground load lasted. The barrier drains under the caller's admission class,
    /// so a foreground read is admitted as foreground work. Only the first page waits:
    /// a continuation page resumes a timeline the first page already caught up.
    /// A barrier that times out, is refused (<see cref="LatticeSaturatedException"/> is an
    /// <see cref="InvalidOperationException"/>), or does not apply (a ShipView consumer,
    /// which never drains locally) leaves the read to serve what the view holds.
    /// The barrier is a non-interleaved maintainer turn, so concurrent readers each
    /// issuing their own would queue behind one another (#6714); where the silo
    /// registers a <see cref="HistoryViewCatchUpCoalescer"/> they share barriers
    /// issued after they arrived instead, partitioned by admission class, each still
    /// bounded by <see cref="HistoryViewCatchUpTimeout"/>.
    /// </remarks>
    /// <returns>
    /// <see langword="true"/> when the view applied the source head; <see langword="false"/>
    /// when the read serves the view's current rows without that confirmation, which the
    /// page reports as <see cref="EntryHistoryPage.ViewCatchingUp"/> (#5740).
    /// </returns>
    private async Task<bool> CatchUpHistoryViewAsync(
        IViewMaintainerGrain maintainer,
        string viewName,
        CancellationToken cancellationToken)
    {
        try
        {
            if (HistoryViewCatchUpCoalescer is { } coalescer)
            {
                await coalescer.WaitForSourceHeadAsync(viewName, HistoryViewCatchUpTimeout, cancellationToken);
            }
            else
            {
                await maintainer.WaitForSourceHeadAsync(HistoryViewCatchUpTimeout, cancellationToken);
            }

            return true;
        }
        catch (Exception ex) when (
            ex is TimeoutException or InvalidOperationException
            && !cancellationToken.IsCancellationRequested)
        {
            logger.LogDebug(ex, "History view '{ViewName}' did not catch up before the read; serving its current rows.", viewName);
                        return false;
        }
    }

    /// <summary>
    /// Resolves the hybrid full-value window the retention policy consults under
    /// <see cref="HistoryRetentionMode.Hybrid"/>. The views feature owns the option,
    /// but the write-ahead-log history fallback runs on trees that have no view at
    /// all and on hosts that never called <c>AddLatticeViews</c>, so the options
    /// monitor is resolved optionally and falls back to the documented default.
    /// </summary>
    private TimeSpan ResolveHybridFullValueWindow() =>
        services.GetService<IOptionsMonitor<LatticeViewOptions>>()?.CurrentValue.HistoryHybridFullValueWindow
            ?? LatticeViewOptions.DefaultHistoryHybridFullValueWindow;

    /// <summary>
    /// Best-effort fallback for a tree with no history view: reads the retained
    /// write-ahead-log window for the key's partition above the current trim point,
    /// in offset order, and reports truncation when garbage collection has trimmed
    /// older entries. Returns an empty <see cref="EntryHistorySource.None"/> page
    /// when the replication read seam is not registered.
    /// </summary>
    /// <remarks>
    /// The log holds more than one record per revision. Every merge-channel write
    /// (a resize or snapshot copy, a reshard migration, a sibling redistribution on
    /// a leaf split, a replication apply) appends the entry it copies again, under
    /// the hybrid logical clock its author stamped, and a tombstone reap appends
    /// one more under the clock of the entry it reaps. None of them is a change to
    /// the key, so a revision is identified by its clock, exactly as the history
    /// view keys its rows (<c>{key}/{encodedHlc}</c>), and only its first record is
    /// reported. No record's own classification is trusted for this: a write at a
    /// clock of its own is always reported. The collapse has to span pages, so
    /// every page reads from the trim point and uses the records below its
    /// continuation offset only to learn which revisions an earlier page reported.
    /// </remarks>
    private async Task<EntryHistoryPage> ScanWalWindowAsync(
        string key,
        HybridLogicalClock? fromHlc,
        HybridLogicalClock? toHlc,
        int effectiveLimit,
        string? continuation,
        CancellationToken cancellationToken)
    {
        var reader = services.GetService<ICommitLogReader>();
        if (reader is null)
        {
            return new EntryHistoryPage
            {
                Revisions = Array.Empty<EntryRevision>(),
                Continuation = null,
                Truncated = false,
                EarliestAvailable = HybridLogicalClock.Zero,
                Source = EntryHistorySource.None,
            };
        }

        // Resolve the WAL the same way the writer did: against the physical tree
        // id (routing can alias the logical id after a restore or resize) and the
        // registry-pinned partition count (tree-immutable from first register, not
        // the silo's live LatticeOptions.WalPartitions). Forced: this read routes no
        // key through a shard, so it never meets the StaleTreeRoutingException that
        // heals a routed call, and an activation that cached the alias before a
        // resize, snapshot or restore would otherwise keep reading the retired
        // physical tree's log (issue #4176). One registry read per history page.
        var (physicalTreeId, _) = await GetRoutingAsync(forceRefresh: true, cancellationToken);
        var partitions = await optionsResolver.GetWalPartitionsAsync(physicalTreeId);
        var partition = WalPartitionHash.Compute(key, partitions);
        var tail = await reader.GetTailOffsetAsync(physicalTreeId, partition, cancellationToken);
        var truncated = tail > 0;

        // Resolve the tree's durable-history retention policy once for the page and
        // shape every revision by it. Without this the fallback served the full
        // plaintext value regardless of the configured mode, which made the default
        // MetadataOnly retention inert for every tree with no history view - that
        // is, for every tree created at runtime.
        var retention = await optionsResolver
            .GetHistoryRetentionAsync(TreeId, ResolveHybridFullValueWindow());
        var nowTicks = DateTime.UtcNow.Ticks;

        var fromOffsetExclusive = -1L;
        if (continuation is not null && long.TryParse(continuation, out var parsed))
        {
            fromOffsetExclusive = parsed;
        }

        var revisions = new List<EntryRevision>(Math.Min(effectiveLimit, 16));
        string? continuationOut = null;
        var earliest = truncated
            ? await ReadEarliestRetainedAsync(reader, physicalTreeId, partition, cancellationToken)
            : HybridLogicalClock.Zero;
        var reported = new HashSet<HybridLogicalClock>();

        // Every page reads the key's records from the trim point, so the records
        // an earlier page covered are seen again to collapse their replays (see
        // remarks).
        await foreach (var (offset, mutation) in ReadKeyRecordsAsync(
            reader, physicalTreeId, partition, key, long.MaxValue, cancellationToken))
        {
            if (!EntryHistoryReader.WalMutationMatchesKey(mutation, key))
            {
                continue;
            }

            if (!reported.Add(mutation.Timestamp) || offset <= fromOffsetExclusive)
            {
                // A replay of a revision already met, or a revision an earlier
                // page reported.
                continue;
            }

            if (!EntryHistoryReader.WithinBounds(mutation.Timestamp, fromHlc, toHlc))
            {
                continue;
            }

            revisions.Add(EntryHistoryReader.MapWalMutation(
                mutation, EntryHistoryReader.DefaultValuePreviewBudget, retention, nowTicks));
            if (revisions.Count >= effectiveLimit)
            {
                continuationOut = offset.ToString(System.Globalization.CultureInfo.InvariantCulture);
                break;
            }
        }

        return new EntryHistoryPage
        {
            Revisions = revisions,
            Continuation = continuationOut,
            Truncated = truncated,
            EarliestAvailable = truncated ? earliest : HybridLogicalClock.Zero,
            Source = EntryHistorySource.WalWindow,
        };
    }

    /// <summary>
    /// Reads the records of the retained window up to
    /// <paramref name="toOffsetInclusive"/> that can be revisions of
    /// <paramref name="key"/>, from the trim point. The exact-key filter is pushed
    /// down to storage, so the point writes of every other key on the partition are
    /// neither decoded nor shipped to this activation; range deletes and other
    /// records whose ownership is not a single key still arrive, as does one
    /// routing-only marker for a trailing excluded record, and the caller's
    /// <see cref="EntryHistoryReader.WalMutationMatchesKey"/> check rejects the
    /// ones that are not revisions of the key. An unfiltered read here cost the
    /// whole retained partition on every page, which on a partition shared with a
    /// high-rate writer outgrew the grain call timeout (issue #6623).
    /// </summary>
    private static IAsyncEnumerable<(long Offset, LatticeMutation Mutation)> ReadKeyRecordsAsync(
        ICommitLogReader reader,
        string physicalTreeId,
        int partition,
        string key,
        long toOffsetInclusive,
        CancellationToken cancellationToken) =>
        reader.ReadFilteredAsync(
            physicalTreeId,
            partition,
            -1,
            toOffsetInclusive,
            int.MaxValue,
            new WalKeyFilter(key, key + "\0"),
            cancellationToken);

    /// <summary>
    /// The clock of the oldest still-readable record on the partition, whatever its
    /// key: the point history was trimmed at. Examines a single record.
    /// </summary>
    private static async Task<HybridLogicalClock> ReadEarliestRetainedAsync(
        ICommitLogReader reader,
        string physicalTreeId,
        int partition,
        CancellationToken cancellationToken)
    {
        await foreach (var (_, mutation) in reader.ReadFilteredAsync(
            physicalTreeId, partition, -1, long.MaxValue, 1, default, cancellationToken))
        {
            return mutation.Timestamp;
        }

        return HybridLogicalClock.Zero;
    }

    /// <summary>First backward window a reverse history page reads, in WAL offsets.</summary>
    internal const int ReverseHistoryInitialWindow = 256;

    /// <summary>Largest backward window a reverse history page reads in one step.</summary>
    internal const int ReverseHistoryMaxWindow = 65_536;

    /// <summary>
    /// Newest-first counterpart of <see cref="ScanWalWindowAsync"/>. The continuation
    /// is the exclusive upper offset bound: the oldest offset an earlier reverse page
    /// returned. The page reads bounded windows backwards from the head (or the
    /// bound), doubling each window, and stops as soon as it holds one eligible
    /// revision more than <paramref name="effectiveLimit"/> or reaches the trim
    /// point. It applies the same clock collapse as the forward scan, placing each
    /// revision at the lowest offset read. Reading every page from the trim point
    /// cost the whole retained partition per page, which outgrew the grain call
    /// timeout while trimming lagged under load (issue #6681).
    /// </summary>
    /// <remarks>
    /// A revision is placed at its first record among the windows read, so a page
    /// that stops early places a revision whose only read record is a replay at
    /// that replay. This is the price of not reading the whole retained window; the
    /// forward scan remains exact.
    /// </remarks>
    private async Task<EntryHistoryPage> ScanWalWindowReverseAsync(
        string key,
        HybridLogicalClock? fromHlc,
        HybridLogicalClock? toHlc,
        int effectiveLimit,
        string? continuation,
        CancellationToken cancellationToken)
    {
        var reader = services.GetService<ICommitLogReader>();
        if (reader is null)
        {
            return new EntryHistoryPage
            {
                Revisions = Array.Empty<EntryRevision>(),
                Continuation = null,
                Truncated = false,
                EarliestAvailable = HybridLogicalClock.Zero,
                Source = EntryHistorySource.None,
            };
        }

        // Same physical-tree and pinned-partition resolution as the forward read.
        var (physicalTreeId, _) = await GetRoutingAsync(forceRefresh: true, cancellationToken);
        var partitions = await optionsResolver.GetWalPartitionsAsync(physicalTreeId);
        var partition = WalPartitionHash.Compute(key, partitions);
        var tail = await reader.GetTailOffsetAsync(physicalTreeId, partition, cancellationToken);
        var truncated = tail > 0;

        var retention = await optionsResolver
            .GetHistoryRetentionAsync(TreeId, ResolveHybridFullValueWindow());
        var nowTicks = DateTime.UtcNow.Ticks;

        var toOffsetExclusive = long.MaxValue;
        if (continuation is not null && long.TryParse(continuation, out var parsed))
        {
            toOffsetExclusive = parsed;
        }

        var earliest = truncated
            ? await ReadEarliestRetainedAsync(reader, physicalTreeId, partition, cancellationToken)
            : HybridLogicalClock.Zero;

        // Each revision's lowest-offset record seen so far, keyed by its clock.
        // Windows are read newest first, so a later (older) window can only lower
        // a revision's offset, never raise it.
        var firstRecords = new Dictionary<HybridLogicalClock, (long Offset, LatticeMutation Mutation)>();
        var head = await reader.GetHeadOffsetAsync(physicalTreeId, partition, cancellationToken);
        var hi = Math.Min(head, toOffsetExclusive) - 1;
        var window = (long)ReverseHistoryInitialWindow;
        var filter = new WalKeyFilter(key, key + "\0");

        while (hi >= tail)
        {
            var lo = Math.Max(tail, hi - window + 1);
            await foreach (var (offset, mutation) in reader.ReadFilteredAsync(
                physicalTreeId, partition, lo - 1, hi, int.MaxValue, filter, cancellationToken))
            {
                if (offset < lo || offset > hi
                    || !EntryHistoryReader.WalMutationMatchesKey(mutation, key)
                    || !EntryHistoryReader.WithinBounds(mutation.Timestamp, fromHlc, toHlc))
                {
                    continue;
                }

                if (!firstRecords.TryGetValue(mutation.Timestamp, out var seen) || offset < seen.Offset)
                {
                    firstRecords[mutation.Timestamp] = (offset, mutation);
                }
            }

            // One revision beyond the page proves a continuation is owed, so the
            // rest of the retained window down to the trim point is not read.
            if (lo <= tail || firstRecords.Count > effectiveLimit)
            {
                break;
            }

            hi = lo - 1;
            window = Math.Min(window * 2, ReverseHistoryMaxWindow);
        }

        var ordered = new (long Offset, LatticeMutation Mutation)[firstRecords.Count];
        firstRecords.Values.CopyTo(ordered, 0);
        Array.Sort(ordered, static (x, y) => y.Offset.CompareTo(x.Offset));

        var revisions = new EntryRevision[Math.Min(effectiveLimit, ordered.Length)];
        var oldestOffset = 0L;
        for (var i = 0; i < revisions.Length; i++)
        {
            oldestOffset = ordered[i].Offset;
            revisions[i] = EntryHistoryReader.MapWalMutation(
                ordered[i].Mutation, EntryHistoryReader.DefaultValuePreviewBudget, retention, nowTicks);
        }

        return new EntryHistoryPage
        {
            Revisions = revisions,
            Continuation = ordered.Length > revisions.Length
                ? oldestOffset.ToString(System.Globalization.CultureInfo.InvariantCulture)
                : null,
            Truncated = truncated,
            EarliestAvailable = truncated ? earliest : HybridLogicalClock.Zero,
            Source = EntryHistorySource.WalWindow,
        };
    }
}
