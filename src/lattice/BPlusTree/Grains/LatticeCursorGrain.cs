using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Implementation of <see cref="ILatticeCursorGrain"/> - a stateful cursor
/// grain that checkpoints scan progress server-side. Each
/// <c>NextAsync</c> / <c>DeleteRangeStepAsync</c> call runs a bounded
/// sub-scan through the tree's public <see cref="ILattice"/> API using the
/// persisted <see cref="LatticeCursorState.LastYieldedKey"/> as a
/// continuation, then persists the advanced position atomically before
/// returning the page.
/// <para>
/// Because each step goes through the normal <see cref="ILattice.KeysAsync"/>
/// / <see cref="ILattice.EntriesAsync"/> path, topology-change reconciliation
/// is automatic within each step. Global ordering is preserved
/// across steps because the continuation bounds strictly exclude every
/// previously-yielded key.
/// </para>
/// <para>
/// <b>Self-cleanup.</b> The grain registers an idle-TTL reminder
/// (<c>cursor-ttl</c>) on every successful call. If the reminder fires
/// without any intervening activity, the grain clears its persisted state,
/// unregisters the reminder, and deactivates - protecting against cursor
/// leaks from clients that forget to call
/// <see cref="ILattice.CloseCursorAsync"/>. The interval is configured by
/// <see cref="LatticeOptions.CursorIdleTtl"/> (default 48h); set to
/// <see cref="Timeout.InfiniteTimeSpan"/> to disable.
/// </para>
/// </summary>
internal sealed partial class LatticeCursorGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    IServiceProvider services,
    ILogger<LatticeCursorGrain> logger,
    [PersistentState("lattice-cursor", LatticeOptions.StorageProviderName)]
    IPersistentState<LatticeCursorState> state)
    : TtlGrain<LatticeCursorGrain>(context, reminderRegistry, logger), ILatticeCursorGrain
{
    private const string IdleReminderName = "cursor-ttl";

    /// <summary>
    /// Upper bound on the capacity reserved up-front for a single page's
    /// result buffer. A page is filled by a streaming scan that stops after
    /// <c>pageSize</c> items, so the realised result is always bounded by the
    /// data actually present in the range; this cap governs only the
    /// <i>pre-allocation</i>. It prevents a caller-supplied <c>pageSize</c>
    /// (for example <see cref="int.MaxValue"/>) from reserving gigabytes of
    /// list capacity against a small or empty range - an amplification
    /// denial-of-service that could throw <see cref="OutOfMemoryException"/>
    /// and fault the silo before a single entry is read. Paging semantics are
    /// unchanged: a legitimately large page still grows the buffer on demand
    /// as items are appended, and the returned page is still "up to pageSize".
    /// </summary>
    private const int MaxPageBufferPreallocation = 65_536;

    /// <summary>
    /// Safe initial capacity for a page result buffer: the caller's requested
    /// <paramref name="pageSize"/> clamped to <see cref="MaxPageBufferPreallocation"/>.
    /// </summary>
    private static int PageBufferCapacity(int pageSize) =>
        Math.Min(pageSize, MaxPageBufferPreallocation);

    /// <summary>
    /// Stable consumer-id prefix for snapshot cursor registry entries. Pairs with the
    /// per-cursor id so a snapshot consumer is uniquely identifiable in
    /// <see cref="IWalCursorRegistry"/> snapshots and so a tree-wide
    /// unregister can target only this cursor's pin.
    /// </summary>
    internal const string SnapshotConsumerIdPrefix = "_lattice_snapshot_cursor_";

    /// <summary>Composite cursor grain key (<c>{treeId}/{cursorId}</c>).</summary>
    private string CursorKey => GrainContext.GrainId.Key.ToString()!;

    /// <summary>
    /// Optional WAL cursor registry. <see langword="null"/> when the host
    /// did not opt into <c>AddWalCursorRegistry(...)</c>; snapshot cursors
    /// then skip their registry entry. Either way the registry entry (at
    /// <see cref="HybridLogicalClock.Zero"/>, with no blocked floor) holds back
    /// no trimming: a snapshot cursor serves the frozen per-shard baselines
    /// captured at open, and only a legacy coordinate that predates the
    /// frozen-baseline store replays the WAL, unprotected by the entry.
    /// </summary>
    private IWalCursorRegistry? WalCursorRegistry => services.GetService<IWalCursorRegistry>();

    /// <summary>
    /// Stable consumer id this cursor reports under. Includes the
    /// cursor key so concurrent snapshot cursors on the same tree
    /// register distinct pins.
    /// </summary>
    private string SnapshotConsumerId => SnapshotConsumerIdPrefix + CursorKey;

    /// <summary>
    /// Sticky per-activation memo that the cursor's source tree carries a
    /// catalogue registration, so a multi-step delete-range drain pays the
    /// catalogue read once rather than on every step. Only the positive answer is
    /// memoised: a tree that exists cannot become unregistered underneath a drain
    /// that is actively retracting from it.
    /// </summary>
    private bool _sourceTreeRegistered;

    /// <inheritdoc />
    protected override string TtlReminderName => IdleReminderName;

    /// <inheritdoc />
    protected override TimeSpan ResolveTtl()
    {
        var treeId = state.State.TreeId;
        var options = string.IsNullOrEmpty(treeId)
            ? optionsMonitor.CurrentValue
            : optionsMonitor.Get(treeId);
        return options.CursorIdleTtl;
    }

    /// <inheritdoc />
    protected override async Task OnTtlExpiredAsync()
    {
        Logger.LogInformation(
            "Cursor {CursorKey}: idle TTL expired; clearing persisted state.",
            CursorKey);

        // Best-effort pin release on idle eviction so the registry
        // does not retain a snapshot for a cursor that has gone
        // silent. A failure here only delays pin release until its
        // own TTL elapses on the registry side.
        await ReleasePointInTimePinAsync();
        await TryUnregisterSnapshotPinAsync();

        // Delete the per-shard frozen baselines captured for this cursor so
        // they do not outlive it. Best-effort; mirrors the WAL-pin release.
        await TryDeleteSnapshotBaselinesAsync();

        await state.ClearStateAsync();
    }

    /// <inheritdoc />
    public async Task OpenAsync(string treeId, LatticeCursorSpec spec)
    {
        ArgumentNullException.ThrowIfNull(treeId);

        if (spec.Kind == LatticeCursorKind.DeleteRange)
        {
            if (spec.StartInclusive is null || spec.EndExclusive is null)
            {
                throw new ArgumentException(
                    "DeleteRange cursors require both StartInclusive and EndExclusive bounds.",
                    nameof(spec));
            }
            if (spec.Reverse)
            {
                throw new ArgumentException(
                    "DeleteRange cursors cannot be reverse.", nameof(spec));
            }
            if (spec.PointInTime)
            {
                throw new ArgumentException(
                    "DeleteRange cursors cannot run in point-in-time mode: range " +
                    "deletes are themselves mutations, not snapshot reads.",
                    nameof(spec));
            }
        }

        if (state.State.Phase == LatticeCursorPhase.NotStarted)
        {
            var prevTreeId = state.State.TreeId;
            var prevSpec = state.State.Spec;
            var prevPhase = state.State.Phase;
            var prevSnapshot = state.State.PointInTimeSnapshot;
            var prevPinId = state.State.SnapshotPinId;

            Dictionary<Guid, TxStatus>? snapshot = null;
            Guid pinId = Guid.Empty;
            if (spec.PointInTime)
            {
                // The decision registry is sharded (issue #3501); the stable
                // snapshot unions every shard plus the legacy registry and
                // brackets the union with a revision re-read so it is a
                // consistent cut whenever one can be established. The shards it
                // covers come from the tree's durable high-water mark, not from
                // this silo's configured shard count.
                snapshot = await TxRegistryFanOut.StableSnapshotAsync(grainFactory, treeId);
                if (snapshot is { Count: > 0 })
                {
                    // Pin every txid whose decision the snapshot
                    // captured. InFlight entries are excluded because
                    // they don't yet have a tombstone to protect - if
                    // they later commit or abort, the cursor falls
                    // back to the snapshot's InFlight reading anyway,
                    // which masks the post-snapshot transition.
                    //
                    // Indeterminate entries ARE pinned, and deliberately so:
                    // an indeterminate reading means an aged-out tombstone whose
                    // decision row is still stored, which is exactly the row a
                    // pin exists to keep from being pruned out from under a
                    // cursor mid-walk. Pinning it also restores the recorded
                    // outcome to this cursor, because the retention mask is
                    // pin-aware.
                    var pinned = new List<Guid>(snapshot.Count);
                    foreach (var (txid, status) in snapshot)
                    {
                        if (status != TxStatus.InFlight) pinned.Add(txid);
                    }
                    if (pinned.Count > 0)
                    {
                        pinId = Guid.NewGuid();
                        var ttl = optionsMonitor.Get(treeId).MaxCursorSnapshotPinTtl;
                        await TxRegistryFanOut.PinSnapshotAsync(grainFactory, treeId, pinId, pinned, ttl);
                    }
                }
            }

            state.State.TreeId = treeId;
            state.State.Spec = spec;
            state.State.Phase = LatticeCursorPhase.Open;
            state.State.PointInTimeSnapshot = snapshot;
            state.State.SnapshotPinId = pinId;
            try
            {
                await state.WriteStateAsync();
            }
            catch
            {
                // Restore in-memory state so the Phase == NotStarted guard
                // above remains entered on retry and the spec-mismatch check
                // below does not reject a valid second OpenAsync.
                state.State.TreeId = prevTreeId;
                state.State.Spec = prevSpec;
                state.State.Phase = prevPhase;
                state.State.PointInTimeSnapshot = prevSnapshot;
                state.State.SnapshotPinId = prevPinId;

                // Also drop the pin we just installed - persisting
                // the cursor failed, so the pin would leak retention
                // for a cursor that does not exist.
                if (pinId != Guid.Empty)
                {
                    try
                    {
                        await TxRegistryFanOut.UnpinSnapshotAsync(
                            grainFactory, treeId, pinId);
                    }
                    catch (Exception unpinEx)
                    {
                        Logger.LogWarning(unpinEx,
                            "Cursor {CursorKey}: failed to unpin snapshot {PinId} after open " +
                            "persist failure; pin will expire via TTL.",
                            CursorKey, pinId);
                    }
                }
                throw;
            }
            await SlideTtlAsync();
            return;
        }

        // Idempotent re-open: only tolerate the same spec/tree. Differences
        // would silently corrupt an in-flight scan.
        if (state.State.TreeId != treeId || !state.State.Spec.Equals(spec))
        {
            throw new InvalidOperationException(
                $"Cursor '{CursorKey}' is already open with a different specification.");
        }

        // Refresh the pin on re-open of a still-open point-in-time
        // cursor. A re-open is one of the natural touchpoints (the
        // client decided to keep paging after a pause), so it should
        // slide the registry-side TTL alongside the local idle TTL.
        await RefreshPointInTimePinAsync();

        await SlideTtlAsync();
    }

    /// <inheritdoc />
    public async Task<LatticeCursorKeysPage> NextKeysAsync(int pageSize)
    {
        if (await AwaitPendingOpenAsync())
        {
            return new LatticeCursorKeysPage { Keys = Array.Empty<string>(), HasMore = true };
        }

        EnsureOpenFor(LatticeCursorKind.Keys);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pageSize);

        if (state.State.Phase == LatticeCursorPhase.Exhausted)
            return new LatticeCursorKeysPage { Keys = Array.Empty<string>(), HasMore = false };

        // Snapshot cursors (ZeroObservableWrites) route through the
        // snapshot-leaf fan-out partial; they do not touch the live
        // shard projection at all.
        if (state.State.Spec.ZeroObservableWrites)
        {
            return await NextSnapshotKeysAsync(pageSize);
        }

        await RefreshPointInTimePinAsync();

        var lattice = grainFactory.GetGrain<ILattice>(state.State.TreeId);
        var (effStart, effEnd) = ComputeEffectiveRange();

        var collected = new List<string>(PageBufferCapacity(pageSize));
        var predicate = state.State.Spec.Predicate;
        using (BeginPointInTimeScopeIfNeeded())
        {
            var keys = predicate is { } pred
                ? lattice.ScanKeysWhereAsync(pred, effStart, effEnd, state.State.Spec.Reverse)
                : lattice.ScanKeysAsync(effStart, effEnd, state.State.Spec.Reverse);
            await foreach (var key in keys)
            {
                collected.Add(key);
                if (collected.Count >= pageSize) break;
            }
        }

        var hasMore = collected.Count >= pageSize;
        var prevLastYieldedKey = state.State.LastYieldedKey;
        var prevPhase = state.State.Phase;
        if (collected.Count > 0)
        {
            state.State.LastYieldedKey = collected[^1];
        }
        if (!hasMore)
        {
            state.State.Phase = LatticeCursorPhase.Exhausted;
        }
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            // Restore so the Phase == Exhausted short-circuit at the top of
            // NextKeysAsync does not return empty pages forever after a
            // single failed persist, and so the next retry resumes from the
            // same continuation key.
            state.State.LastYieldedKey = prevLastYieldedKey;
            state.State.Phase = prevPhase;
            throw;
        }
        await SlideTtlAsync();

        return new LatticeCursorKeysPage { Keys = collected, HasMore = hasMore };
    }

    /// <inheritdoc />
    public async Task<LatticeCursorEntriesPage> NextEntriesAsync(int pageSize)
    {
        if (await AwaitPendingOpenAsync())
        {
            return new LatticeCursorEntriesPage
            {
                Entries = Array.Empty<KeyValuePair<string, byte[]>>(),
                HasMore = true,
            };
        }

        EnsureOpenFor(LatticeCursorKind.Entries);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pageSize);

        if (state.State.Phase == LatticeCursorPhase.Exhausted)
        {
            return new LatticeCursorEntriesPage
            {
                Entries = Array.Empty<KeyValuePair<string, byte[]>>(),
                HasMore = false,
            };
        }

        // Snapshot cursors (ZeroObservableWrites) route through the
        // snapshot-leaf fan-out partial; they do not touch the live
        // shard projection at all.
        if (state.State.Spec.ZeroObservableWrites)
        {
            return await NextSnapshotEntriesAsync(pageSize);
        }

        await RefreshPointInTimePinAsync();

        var lattice = grainFactory.GetGrain<ILattice>(state.State.TreeId);
        var (effStart, effEnd) = ComputeEffectiveRange();

        var collected = new List<KeyValuePair<string, byte[]>>(PageBufferCapacity(pageSize));
        var predicate = state.State.Spec.Predicate;
        using (BeginPointInTimeScopeIfNeeded())
        {
            var entries = predicate is { } pred
                ? lattice.ScanEntriesWhereAsync(pred, effStart, effEnd, state.State.Spec.Reverse)
                : lattice.ScanEntriesAsync(effStart, effEnd, state.State.Spec.Reverse);
            await foreach (var entry in entries)
            {
                collected.Add(entry);
                if (collected.Count >= pageSize) break;
            }
        }

        var hasMore = collected.Count >= pageSize;
        var prevEntriesLastYieldedKey = state.State.LastYieldedKey;
        var prevEntriesPhase = state.State.Phase;
        if (collected.Count > 0)
        {
            state.State.LastYieldedKey = collected[^1].Key;
        }
        if (!hasMore)
        {
            state.State.Phase = LatticeCursorPhase.Exhausted;
        }
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            // Restore so the Phase == Exhausted short-circuit at the top of
            // NextEntriesAsync does not return empty entry pages forever
            // after a single failed persist.
            state.State.LastYieldedKey = prevEntriesLastYieldedKey;
            state.State.Phase = prevEntriesPhase;
            throw;
        }
        await SlideTtlAsync();

        return new LatticeCursorEntriesPage { Entries = collected, HasMore = hasMore };
    }

    /// <inheritdoc />
    public async Task<LatticeCursorRawEntriesPage> NextRawEntriesAsync(int pageSize)
    {
        if (await AwaitPendingOpenAsync())
        {
            return new LatticeCursorRawEntriesPage
            {
                Entries = Array.Empty<LwwEntry>(),
                HasMore = true,
            };
        }

        EnsureOpenFor(LatticeCursorKind.Entries);
        EnsureRawEntriesDrainable(pageSize);

        if (state.State.Phase == LatticeCursorPhase.Exhausted)
        {
            return new LatticeCursorRawEntriesPage
            {
                Entries = Array.Empty<LwwEntry>(),
                HasMore = false,
            };
        }

        return await NextSnapshotRawEntriesAsync(pageSize);
    }

    /// <inheritdoc />
    public async Task<LatticeCursorRawEntriesPage> NextRawEntriesAfterAsync(string? resumeAfterKey, int pageSize)
    {
        if (await AwaitPendingOpenAsync())
        {
            return new LatticeCursorRawEntriesPage
            {
                Entries = Array.Empty<LwwEntry>(),
                HasMore = true,
            };
        }

        EnsureOpenFor(LatticeCursorKind.Entries);
        EnsureRawEntriesDrainable(pageSize);

        // The caller's acknowledged position is authoritative: a page whose response
        // was lost advanced (or exhausted) the persisted cursor without the caller
        // ever seeing it, so rewind to what the caller actually received.
        state.State.LastYieldedKey = resumeAfterKey;
        if (state.State.Phase == LatticeCursorPhase.Exhausted)
        {
            state.State.Phase = LatticeCursorPhase.Open;
        }

        return await NextSnapshotRawEntriesAsync(pageSize);
    }

    private void EnsureRawEntriesDrainable(int pageSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pageSize);

        // Raw metadata is only well-defined against a pinned point-in-time cut.
        if (!state.State.Spec.ZeroObservableWrites)
        {
            throw new InvalidOperationException(
                $"Cursor '{CursorKey}' is not a snapshot cursor; raw-entry drain requires "
                + "a zero-observable-writes point-in-time cursor.");
        }
    }

    /// <inheritdoc />
    public async Task<LatticeSnapshotCoordinate> GetSnapshotCoordinateAsync()
    {
        if (await AwaitPendingOpenAsync())
        {
            throw new InvalidOperationException(
                $"Cursor '{CursorKey}' is still capturing its snapshot coordinate.");
        }

        return ReadSnapshotCoordinate();
    }

    /// <inheritdoc />
    public async Task<LatticeSnapshotCoordinate?> TryGetSnapshotCoordinateAsync()
    {
        if (await AwaitPendingOpenAsync())
        {
            return null;
        }

        return ReadSnapshotCoordinate();
    }

    private LatticeSnapshotCoordinate ReadSnapshotCoordinate()
    {
        if (state.State.Phase is LatticeCursorPhase.NotStarted or LatticeCursorPhase.Closed)
        {
            throw new InvalidOperationException(
                $"Cursor '{CursorKey}' is not open.");
        }
        if (state.State.SnapshotCoordinate is not { } coord)
        {
            throw new InvalidOperationException(
                $"Cursor '{CursorKey}' is not a snapshot cursor; no coordinate is available.");
        }
        return coord;
    }

    /// <inheritdoc />
    public async Task EvictSnapshotLeavesAsync(bool persist)
    {
        var coord = await GetSnapshotCoordinateAsync();
        if (coord.SnapshotBaselineToken == Guid.Empty)
        {
            return;
        }

        if (persist && !state.State.SnapshotBaselinePersisted)
        {
            // Durable before it is recorded, and recorded before any leaf lets go
            // of its in-memory seed: a leaf released ahead of its row would leave
            // the cursor nothing to reload, and an unrecorded row would outlive
            // the cursor's close.
            await EnsureSnapshotBaselinesPersistedAsync(coord);
            state.State.SnapshotBaselinePersisted = true;
            try
            {
                await state.WriteStateAsync();
            }
            catch
            {
                state.State.SnapshotBaselinePersisted = false;
                throw;
            }
        }

        var shards = ResolvePerShardPerPartitionOffsets(coord);
        var tasks = new List<Task>(shards.Count);
        foreach (var (shardIdx, _) in shards)
        {
            var leaf = grainFactory.GetGrain<ISnapshotLeafGrain>(BuildSnapshotLeafKey(coord, shardIdx));
            tasks.Add(leaf.EvictAsync(persist, default));
        }

        await Task.WhenAll(tasks);
        if (persist)
        {
            await SlideTtlAsync();
        }
    }

    /// <inheritdoc />
    public async Task<int> PersistSnapshotBaselineSliceAsync(int start, int maxShards)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxShards);

        var coord = await GetSnapshotCoordinateAsync();
        if (coord.SnapshotBaselineToken == Guid.Empty)
        {
            return 0;
        }

        var shards = ResolvePerShardPerPartitionOffsets(coord);
        var ordered = new int[shards.Count];
        var n = 0;
        foreach (var shard in shards.Keys)
        {
            ordered[n++] = shard;
        }

        Array.Sort(ordered);

        var end = (int)Math.Min((long)start + maxShards, ordered.Length);
        if (start < end)
        {
            var tasks = new Task[end - start];
            for (var i = start; i < end; i++)
            {
                var leaf = grainFactory.GetGrain<ISnapshotLeafGrain>(BuildSnapshotLeafKey(coord, ordered[i]));
                tasks[i - start] = leaf.EnsurePersistedAsync(default);
            }

            await Task.WhenAll(tasks);
        }

        return ordered.Length;
    }

    /// <inheritdoc />
    public async Task TouchSnapshotAsync()
    {
        var coord = await GetSnapshotCoordinateAsync();
        if (coord.SnapshotBaselineToken != Guid.Empty && state.State.SnapshotBaselinePersisted)
        {
            var treeId = SnapshotLeafTreeId(coord);
            var tasks = new List<Task>(coord.PerShardWalOffsets.Count);
            foreach (var shardIndex in coord.PerShardWalOffsets.Keys)
            {
                var baseline = grainFactory.GetGrain<ISnapshotBaselineStorageGrain>(
                    SnapshotLeafGrain.BuildBaselineKey(treeId, shardIndex, coord.SnapshotBaselineToken));
                tasks.Add(baseline.TouchAsync(default));
            }

            await Task.WhenAll(tasks);
        }

        await SlideTtlAsync();
    }

    /// <inheritdoc />
    public async Task<LatticeCursorDeleteProgress> DeleteRangeStepAsync(int maxToDelete)
    {
        EnsureOpenFor(LatticeCursorKind.DeleteRange);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxToDelete);

        if (state.State.Phase == LatticeCursorPhase.Exhausted)
        {
            return new LatticeCursorDeleteProgress
            {
                DeletedThisStep = 0,
                DeletedTotal = state.State.DeletedTotal,
                IsComplete = true,
            };
        }

        var lattice = grainFactory.GetGrain<ILattice>(state.State.TreeId);
        var (effStart, effEnd) = ComputeEffectiveRange();
        var predicate = state.State.Spec.Predicate;

        // Fail-closed RangeDelete hard-deny over the cursor's FULL effective
        // range, up front and every step: a delete-range cursor is all-or-nothing
        // across its whole span, so a plain deny or a partial-coverage allow
        // throws and tombstones nothing on any step. The per-step public
        // DeleteRangeAsync calls below re-assert this over each sub-range, but
        // checking the full range here prevents even the probe read from
        // observing a partially authorized range.
        await EnforceCursorRangeDeleteAsync(effStart, effEnd);

        // Retracting a range from a tree that was never created is a documented
        // no-op, and the probe read below would provision the tree as a
        // side-effect of discovering that there is nothing to retract. Answer from
        // the catalogue instead, behind the range-delete gate asserted just above
        // so a caller who may not delete is still denied rather than quietly told
        // the range was already empty. Only the positive answer is memoised, so a
        // multi-step drain pays the catalogue read once per activation.
        if (!_sourceTreeRegistered)
        {
            var catalogue = grainFactory.GetLatticeRegistry();
            if (!await catalogue.ExistsAsync(state.State.TreeId))
            {
                state.State.Phase = LatticeCursorPhase.Exhausted;
                await state.WriteStateAsync();
                return new LatticeCursorDeleteProgress
                {
                    DeletedThisStep = 0,
                    DeletedTotal = state.State.DeletedTotal,
                    IsComplete = true,
                };
            }

            _sourceTreeRegistered = true;
        }

        // Probe the range: collect up to maxToDelete+1 keys so we can tell
        // whether this step exhausts the range. One-past-budget lets us pick
        // a correct sub-range end without an extra round-trip.
        // Forward-only: OpenAsync rejects reverse DeleteRange specs, so the
        // default KeysAsync direction is correct here.
        //
        // When the cursor carries a predicate the probe filters to matching
        // keys only (re-applied from the persisted spec on every step, so a
        // post-failover resume sees the identical filter), so the step budget
        // counts and bounds the keys actually tombstoned.
        var probe = new List<string>(PageBufferCapacity(maxToDelete) + 1);
        var probeKeys = predicate is { } pred
            ? lattice.ScanKeysWhereAsync(pred, effStart, effEnd)
            : lattice.ScanKeysAsync(effStart, effEnd);
        await foreach (var key in probeKeys)
        {
            probe.Add(key);
            if (probe.Count > maxToDelete) break;
        }

        if (probe.Count == 0)
        {
            var prevEmptyPhase = state.State.Phase;
            state.State.Phase = LatticeCursorPhase.Exhausted;
            try
            {
                await state.WriteStateAsync();
            }
            catch
            {
                // Restore so the Phase == Exhausted short-circuit at the top
                // of DeleteRangeStepAsync does not report IsComplete=true for
                // every retry without ever persisting the completion.
                state.State.Phase = prevEmptyPhase;
                throw;
            }
            await SlideTtlAsync();
            return new LatticeCursorDeleteProgress
            {
                DeletedThisStep = 0,
                DeletedTotal = state.State.DeletedTotal,
                IsComplete = true,
            };
        }

        int deletedThisStep;
        bool isComplete;
        var prevDeleteLastYieldedKey = state.State.LastYieldedKey;
        var prevDeletePhase = state.State.Phase;
        var prevDeletedTotal = state.State.DeletedTotal;
        if (probe.Count <= maxToDelete)
        {
            // Final step: delete everything remaining in one call.
            deletedThisStep = predicate is { } finalPred
                ? await lattice.DeleteRangeWherePredicateAsync(finalPred, effStart!, effEnd!)
                : await lattice.DeleteRangeAsync(effStart!, effEnd!);
            state.State.LastYieldedKey = probe[^1];
            state.State.Phase = LatticeCursorPhase.Exhausted;
            isComplete = true;
        }
        else
        {
            // Partial step: delete [effStart, stopKey + "\0") so stopKey is
            // included. The next step resumes from stopKey + "\0".
            var stopKey = probe[maxToDelete - 1];
            var subEnd = stopKey + "\0";
            deletedThisStep = predicate is { } partialPred
                ? await lattice.DeleteRangeWherePredicateAsync(partialPred, effStart!, subEnd)
                : await lattice.DeleteRangeAsync(effStart!, subEnd);
            state.State.LastYieldedKey = stopKey;
            isComplete = false;
        }

        state.State.DeletedTotal += deletedThisStep;
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            // Restore the cursor's in-memory checkpoint so a retry resumes
            // from the same continuation key and the Exhausted short-circuit
            // does not lock the activation into reporting IsComplete=true
            // with a stale DeletedTotal. The keys deleted by the cross-grain
            // DeleteRangeAsync above remain deleted on the target tree;
            // their count is forfeited from DeletedTotal because reverting
            // here is preferable to double-counting on retry (the probe on
            // retry will skip the already-deleted prefix anyway).
            state.State.LastYieldedKey = prevDeleteLastYieldedKey;
            state.State.Phase = prevDeletePhase;
            state.State.DeletedTotal = prevDeletedTotal;
            throw;
        }
        await SlideTtlAsync();

        return new LatticeCursorDeleteProgress
        {
            DeletedThisStep = deletedThisStep,
            DeletedTotal = state.State.DeletedTotal,
            IsComplete = isComplete,
        };
    }

    /// <inheritdoc />
    public async Task CloseAsync()
    {
        // A capture still in flight is abandoned: its coordinate, if it
        // lands later, is discarded rather than opening a closed cursor.
        AbandonPendingOpen();

        // Always attempt to drop the idle-TTL reminder so a closed cursor
        // never fires a redundant cleanup tick.
        await UnregisterTtlAsync();

        // Release the registry-side snapshot pin (if any) ahead of the
        // state clear, so a CloseAsync that races with a registry
        // outage at least drops the local cursor cleanly. A failed
        // unpin only leaks until the pin's TTL elapses on the
        // registry side; it does not block close.
        await ReleasePointInTimePinAsync();

        // Release a snapshot cursor's WAL cursor-registry entry (if any)
        // so it does not outlive the cursor. The entry sits at HLC Zero
        // with no blocked floor, so it never held back WAL trimming;
        // releasing it keeps the snapshot-pin census accurate.
        await TryUnregisterSnapshotPinAsync();

        // Delete the per-shard frozen baselines captured for this cursor so
        // they do not outlive it. Best-effort; mirrors the WAL-pin release.
        await TryDeleteSnapshotBaselinesAsync();

        if (state.State.Phase == LatticeCursorPhase.NotStarted
            || state.State.Phase == LatticeCursorPhase.Closed)
        {
            // No persisted state to clear, or already closed; deactivate so
            // we don't accumulate idle closed cursors.
            this.DeactivateOnIdle();
            return;
        }

        try
        {
            await state.ClearStateAsync();
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Cursor {CursorKey}: failed to clear state on close; marking closed in-memory only.",
                CursorKey);
            state.State.Phase = LatticeCursorPhase.Closed;
        }
        this.DeactivateOnIdle();
    }

    /// <inheritdoc />
    public Task<bool> IsOpenAsync() =>
        Task.FromResult(state.State.Phase == LatticeCursorPhase.Open);

    /// <summary>
    /// Verifies the cursor is open and was opened for the expected kind.
    /// Throws <see cref="InvalidOperationException"/> otherwise so callers see
    /// a clean error rather than silently reading stale state.
    /// </summary>
    private void EnsureOpenFor(LatticeCursorKind expectedKind)
    {
        if (state.State.Phase == LatticeCursorPhase.NotStarted)
        {
            throw new InvalidOperationException(
                $"Cursor '{CursorKey}' has not been opened. Call OpenAsync first.");
        }
        if (state.State.Phase == LatticeCursorPhase.Closed)
        {
            throw new InvalidOperationException(
                $"Cursor '{CursorKey}' has been closed.");
        }
        if (state.State.Spec.Kind != expectedKind)
        {
            throw new InvalidOperationException(
                $"Cursor '{CursorKey}' was opened for {state.State.Spec.Kind}, not {expectedKind}.");
        }
    }

    /// <summary>
    /// Computes the effective scan range for the next step by clamping the
    /// persisted spec with the last-yielded key. Forward scans advance the
    /// lower bound to <c>LastYieldedKey + "\0"</c>; reverse scans pull the
    /// upper bound down to <c>LastYieldedKey</c>.
    /// </summary>
    private (string? start, string? end) ComputeEffectiveRange()
    {
        var spec = state.State.Spec;
        var last = state.State.LastYieldedKey;
        if (last is null) return (spec.StartInclusive, spec.EndExclusive);

        if (spec.Reverse)
        {
            // endExclusive <- last (never widen past the original end).
            var newEnd = spec.EndExclusive is null
                ? last
                : (string.Compare(last, spec.EndExclusive, StringComparison.Ordinal) < 0
                    ? last : spec.EndExclusive);
            return (spec.StartInclusive, newEnd);
        }

        // Forward: startInclusive <- last + "\0" (never retreat past original start).
        var afterLast = last + "\0";
        var newStart = spec.StartInclusive is null
            ? afterLast
            : (string.Compare(afterLast, spec.StartInclusive, StringComparison.Ordinal) > 0
                ? afterLast : spec.StartInclusive);
        return (newStart, spec.EndExclusive);
    }

    /// <summary>
    /// Wraps the current step's tree-read fan-out in a
    /// <see cref="LatticeRegistrySnapshotContext"/> scope when the
    /// cursor was opened with
    /// <see cref="LatticeCursorSpec.PointInTime"/> set; returns a
    /// no-op disposable otherwise. Centralising the conditional keeps
    /// the page-fetch loops branch-free.
    /// </summary>
    private IDisposable BeginPointInTimeScopeIfNeeded()
    {
        if (!state.State.Spec.PointInTime) return NoOpDisposable.Instance;
        return LatticeRegistrySnapshotContext.BeginScope(state.State.PointInTimeSnapshot);
    }

    /// <summary>
    /// Slides the registry-side pin's <c>ExpiresAt</c> forward when
    /// the cursor was opened in point-in-time mode and actually pinned
    /// at least one decision. A <see langword="false"/> result from
    /// <see cref="Orleans.Lattice.BPlusTree.ITxRegistryGrain.RefreshPinAsync"/> means the pin
    /// has been evicted (either by an out-of-band
    /// <c>UnpinSnapshotAsync</c> or by expiry past
    /// <see cref="LatticeOptions.MaxCursorSnapshotPinTtl"/>) - the
    /// cursor surfaces this as
    /// <see cref="LatticeCursorSnapshotExpiredException"/> on the
    /// current step and self-closes so the local activation does not
    /// keep serving a snapshot whose retention has lapsed.
    /// </summary>
    private async Task RefreshPointInTimePinAsync()
    {
        if (!state.State.Spec.PointInTime) return;
        if (state.State.SnapshotPinId == Guid.Empty) return; // nothing to refresh

        var ttl = optionsMonitor.Get(state.State.TreeId).MaxCursorSnapshotPinTtl;
        // The pin lives only on the registry shards owning the pinned txids
        // (issue #3501). The cursor persists the snapshot rather than the pin
        // set, so the pinned txids are recomputed from it: exactly the
        // non-InFlight entries OpenAsync pinned.
        var pinned = new List<Guid>(state.State.PointInTimeSnapshot?.Count ?? 0);
        if (state.State.PointInTimeSnapshot is { } pitSnapshot)
        {
            foreach (var (txid, status) in pitSnapshot)
            {
                if (status != TxStatus.InFlight) pinned.Add(txid);
            }
        }

        var refreshed = await TxRegistryFanOut.RefreshPinAsync(
            grainFactory, state.State.TreeId, state.State.SnapshotPinId, pinned, ttl);
        if (refreshed) return;

        // Pin has been evicted. Mark the cursor closed so a follow-up
        // call sees a deterministic Closed phase rather than a state
        // mismatch, and forward a typed exception to the caller. The
        // captured snapshot is also cleared because it no longer has
        // retention behind it.
        state.State.Phase = LatticeCursorPhase.Closed;
        state.State.PointInTimeSnapshot = null;
        state.State.SnapshotPinId = Guid.Empty;
        try
        {
            await state.WriteStateAsync();
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Cursor {CursorKey}: failed to persist Closed phase after snapshot pin expiry; " +
                "in-memory state still reflects closure.",
                CursorKey);
        }

        throw new LatticeCursorSnapshotExpiredException(
            $"Cursor '{CursorKey}': point-in-time snapshot pin has been evicted from the " +
            "TxRegistry (TTL elapsed or out-of-band unpin). Open a fresh point-in-time " +
            "cursor to resume the scan against a new snapshot.");
    }

    /// <summary>
    /// Best-effort release of the registry-side pin held by this
    /// cursor (if any). Called from <see cref="CloseAsync"/> and
    /// <see cref="OnTtlExpiredAsync"/> so a cursor never leaks
    /// tombstone-retention beyond its own lifetime. A failure on the
    /// registry side is always logged and swallowed, never propagated,
    /// so neither caller's remaining cleanup is skipped - the pin will
    /// fall out on its own TTL. An evicted pin needs no release:
    /// <see cref="RefreshPointInTimePinAsync"/> clears
    /// <c>SnapshotPinId</c> itself before it throws.
    /// </summary>
    private async Task ReleasePointInTimePinAsync()
    {
        var pinId = state.State.SnapshotPinId;
        if (pinId == Guid.Empty) return;

        try
        {
            await TxRegistryFanOut.UnpinSnapshotAsync(
                grainFactory, state.State.TreeId, pinId);
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Cursor {CursorKey}: failed to release point-in-time snapshot pin {PinId}; " +
                "pin will expire via its own TTL.",
                CursorKey, pinId);
        }
    }
}
