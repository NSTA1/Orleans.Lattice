using Microsoft.Extensions.Logging;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Leaf-side digest <i>publication</i> wiring (distinct from the
/// digest <i>computation</i> in <c>BPlusLeafGrain.Digest.cs</c>):
/// records this leaf's parent internal node id via
/// <see cref="SetParentAsync"/> and publishes a fresh
/// <see cref="ChildDigestSnapshot"/> to that parent whenever the
/// leaf's projection digest changes. Together with the matching
/// internal-node aggregator (<c>BPlusInternalGrain.Digest.cs</c>),
/// this maintains an O(1)-per-shard root-side fold so a whole-tree
/// digest poll no longer fans out into per-leaf grain calls.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Per-activation flag that is flipped <see langword="true"/> by
    /// <c>StoreEntry</c> / <c>RemoveEntry</c> whenever the running
    /// projection hash changes, and consulted by
    /// <see cref="PublishDigestUpwardAsync"/> so a mutation funnel that
    /// makes no observable change (e.g. a re-application of an
    /// already-applied LWW value at or below the persisted Timestamp)
    /// pays zero cross-grain publication cost. Reset on every
    /// successful publish.
    /// </summary>
    private bool _digestDirty;

    /// <summary>
    /// Changes whenever the digest becomes dirty, so an asynchronous publish
    /// cannot clear a newer mutation's dirty mark when it completes.
    /// </summary>
    private long _digestDirtyVersion;

    /// <summary>
    /// c2-xxviii: handle of the one-shot grain timer scheduled by
    /// <see cref="PublishDigestUpwardAsync"/> when digest coalescing
    /// is enabled (<c>DigestCoalescingWindowMs &gt; 0</c>). Non-null
    /// when a coalesced publish is pending; the
    /// <see cref="OnDigestCoalesceTimerTickAsync"/> handler clears the
    /// reference after firing the cross-grain publish. Subsequent
    /// dirtying calls observe the non-null reference and skip
    /// rescheduling, so N mutations within the window share one
    /// cross-grain hop. Cleared on graceful deactivation after a
    /// synchronous drain.
    /// </summary>
    private IDisposable? _digestPublishTimer;

    /// <summary>
    /// c2-xxviii: cached coalescing window (ms) sourced from
    /// <see cref="LatticeOptions.DigestCoalescingWindowMs"/> via the
    /// activation-resolved options. <c>0</c> means coalescing is
    /// disabled (the pre-c2-xxviii synchronous publish shape).
    /// Initialised to <c>0</c> for unit-test activations that bypass
    /// <c>ResolveOptionsSlowAsync</c>; production activations
    /// overwrite this from the resolver before the first mutation.
    /// </summary>
    private int _digestCoalescingWindowMs;

    /// <summary>
    /// Per-activation guard preventing repeated one-way latch stamping
    /// on every trimmed-path mutation. Set on the first observed
    /// disabled-digest mutation after activation; the latch itself is
    /// idempotent on the registry side, but skipping the cross-grain
    /// hop after the first stamp avoids unnecessary registry churn for
    /// every subsequent write on the same activation.
    /// </summary>
    private bool _latchAttempted;

    /// <summary>
    /// Whether this activation was born with its donor's parent (#6944) and that parent
    /// has not yet linked it. The parent does not own the leaf until then and drops its
    /// publishes, so none is sent, exactly as for a leaf with no parent; the link's
    /// <see cref="SetParentAsync"/> ends it. In memory only: a reactivated leaf
    /// publishes, and a publish that still precedes the link is dropped and then
    /// covered by the link's own digest pull.
    /// </summary>
    private bool _birthParentAwaitsLink;

    /// <summary>
    /// The parent this leaf publishes its digest to, or <see langword="null"/> for none. An activation that a rebuild
    /// has emptied publishes nothing: the leaf still owns its rows, and the next one reads them again (issue #7039).
    /// </summary>
    private GrainId? DigestPublishParent => _birthParentAwaitsLink || _projectionDiscarded ? null : state.State.ParentId;

    /// <summary>
    /// Call when an activation begins. A rebuild leaves a row that says nothing was read, and forgets whether a digest was
    /// still owed. The opening may find every row in the snapshot and change none, so it has to know that one is due.
    /// </summary>
    private void OweDigestAfterRebuild()
    {
        if (state.State is { ParentId: not null, ProjectionHash: null, ProjectionCheckpointOffset: < 0, ProjectionCheckpointOffsetsByPartition: null })
            MarkDigestDirty();
    }

    /// <summary>
    /// Marks the running projection hash as dirty. Called from the
    /// digest funnels (<c>StoreEntry</c>, <c>RemoveEntry</c>) so the
    /// per-mutation publication path can elide no-op publishes.
    /// </summary>
    internal void MarkDigestDirty()
    {
        _digestDirty = true;
        _digestDirtyVersion++;
    }

    private void ClearDigestDirtyIfUnchanged(long publishedVersion)
    {
        if (_digestDirtyVersion == publishedVersion)
        {
            _digestDirty = false;
        }
    }

    /// <summary>
    /// Lazily-seeded, strictly-increasing stamp applied to every
    /// <see cref="ChildDigestSnapshot"/> this leaf hands to its parent (push) or
    /// returns on a pull. The parent's <c>ApplyChildSnapshotAsync</c> drops any
    /// snapshot whose <see cref="ChildDigestSnapshot.PublishSequence"/> is strictly
    /// lower than the one already folded for this child, so a late coalesced
    /// pre-split (pre-trim) publish that races the split's post-trim inline
    /// publish - the <c>[AlwaysInterleave]</c> mutation surface lets the two
    /// interleave and arrive out of order - can never overwrite the fresher count
    /// for a child the parent still owns. The high-water mark is persisted in
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.DigestPublishSequence"/> and the counter is seeded
    /// from the larger of that persisted value and the current wall clock, so the
    /// sequence stays monotonic across reactivations and silo relocation even when
    /// wall clocks differ - a fresh activation can never seed below a stamp this
    /// leaf already emitted, so the parent cannot permanently drop its publishes.
    /// </summary>
    private long _digestPublishSeq;

    /// <summary>
    /// Returns the next strictly-increasing publish sequence for this leaf, seeding
    /// the counter on first use from the persisted high-water mark (or the wall
    /// clock, whichever is greater) and staging the advanced value back into state
    /// so the surrounding mutation's write persists the new high-water mark.
    /// </summary>
    private long NextDigestPublishSequence()
    {
        if (_digestPublishSeq == 0)
        {
            _digestPublishSeq = Math.Max(state.State.DigestPublishSequence, DateTime.UtcNow.Ticks);
        }

        var next = ++_digestPublishSeq;
        state.State.DigestPublishSequence = next;
        return next;
    }

    /// <inheritdoc />
    public async Task SetParentAsync(GrainId? parentId)
    {
        await AwaitReplayBarrierAsync();

        // U9p step c2-iv-redux: serialise the public state-write
        // surface through the per-activation _splitGate. The internal
        // grain's seeding path calls this RPC concurrently with the
        // donor leaf's split flow (which already holds the gate via
        // SplitIfNeededUnderGateAsync) and with other topology RPCs
        // (SetNextSiblingAsync / SetPrevSiblingAsync / ...); without
        // the gate, two pending state.WriteStateAsync calls race the
        // underlying grain-storage etag CAS and the loser throws
        // InconsistentStateException. Mirrors c2-vi-followup's fix on
        // BPlusInternalGrain.SetParentAsync. The gate is non-reentrant
        // and SetParentAsync is only ever called as a cross-grain RPC
        // (targeting a different activation than the caller's), so no
        // self-recursive acquisition is possible.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            if (state.State.ParentId == parentId)
            {
                // Idempotent re-call with the same parent: no persist, no
                // callback. The internal-node seeding path consults the
                // child via GetChildDigestSnapshotAsync directly after a
                // SetParentAsync call so we never callback into a parent
                // that may still be inside its own AcceptSplitAsync /
                // InitializeAsync mutation frame (which would deadlock the
                // non-reentrant internal grain).
                if (_birthParentAwaitsLink)
                {
                    // Born under this parent and linked by it now (#6944): from here the
                    // leaf publishes, starting as a re-parent does.
                    _birthParentAwaitsLink = false;
                    MarkDigestDirty();
                }

                return;
            }

            var prev = state.State.ParentId;
            state.State.ParentId = parentId;
            try
            {
                await PersistAsync();
            }
            catch
            {
                state.State.ParentId = prev;
                throw;
            }

            // Mark the digest dirty so the next mutation triggers an upward
            // publish to the new parent. The parent itself is expected to
            // pull our current snapshot via GetChildDigestSnapshotAsync
            // immediately after this call (driven by the internal-grain
            // seeding path), which keeps the parent's ChildDigests table
            // consistent without a reentrant callback.
            _birthParentAwaitsLink = false;
            if (parentId is not null) MarkDigestDirty();
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <inheritdoc />
    public async Task<ChildDigestSnapshot> SetParentAndGetChildDigestSnapshotAsync(GrainId? parentId)
    {
        await SetParentAsync(parentId);
        return await GetChildDigestSnapshotAsync();
    }

    /// <inheritdoc />
    public async Task<ChildDigestSnapshot> GetChildDigestSnapshotAsync()
    {
        await AwaitReplayBarrierAsync();
        return BuildOwnChildDigestSnapshot();
    }

    /// <summary>
    /// Builds the snapshot this leaf publishes to its parent's per-child
    /// table. The <see cref="ChildDigestSnapshot.Hash"/>,
    /// <see cref="ChildDigestSnapshot.EntryCount"/> and
    /// <see cref="ChildDigestSnapshot.CheckpointOffset"/> fields drive the
    /// parent's XOR fold exactly as before; the appended structural fields
    /// (key bounds, live/tombstone split, depth, fanout) ride along so the
    /// parent can answer topology queries without calling back into the
    /// leaf. Structural fields are never folded into the digest arithmetic.
    /// </summary>
    private ChildDigestSnapshot BuildOwnChildDigestSnapshot()
    {
        // The pre-slot backfill only: a snapshot reports the fold and never
        // folds into it, and adoption must not cost the whole leaf. A mutation
        // that publishes has already recomputed a stale-version fold.
        EnsureProjectionHashPresent();
        var (live, tombstones) = ComputeStructuralLeafCounts();
        return new ChildDigestSnapshot
        {
            // Clone so an in-place XOR on state.State.ProjectionHash
            // cannot retroactively mutate the bytes the caller has
            // captured.
            Hash = (byte[])state.State.ProjectionHash!.Clone(),
            EntryCount = Cache.Count,
            CheckpointOffset = state.State.ProjectionCheckpointOffset,
            PublishSequence = NextDigestPublishSequence(),
            LowKeyInclusive = state.State.LowKeyInclusive,
            HighKeyExclusive = state.State.HighKeyExclusive,
            LiveCount = live,
            TombstoneCount = tombstones,
            SubtreeDepth = 1,
            ChildFanout = 0,
        };
    }

    /// <summary>
    /// Counts live versus tombstoned rows in the leaf cache. Defined so the
    /// split sums to <c>Cache.Count</c> (the value already published as
    /// <see cref="ChildDigestSnapshot.EntryCount"/>): tombstoned rows are
    /// counted as tombstones and every other resident row as live.
    /// <para>
    /// Both figures are read from the cache's O(1) counters rather than
    /// streamed out of the whole-cache row view. The substitution is exact,
    /// not approximate: <c>LiveCount</c> derives liveness from the stored
    /// row's tombstone flag, the identical predicate the enumeration
    /// applied, and both counters carry residual terms for rows a lazily
    /// hydrated snapshot still owns, so a partially hydrated leaf reports
    /// the same split a fully hydrated one does.
    /// </para>
    /// <para>
    /// What the enumeration cost was not the walk but the hydration: it
    /// routed through <c>HydrateAll</c>, which ends in <c>DetachSnapshot</c>
    /// and is irreversible - every row resident for the life of the
    /// activation, and no later eviction able to recover the footprint.
    /// This method sits on the digest path of <em>every</em> mutation
    /// (<see cref="PublishDigestUpwardAsync"/>) and on the adoption path an
    /// internal node drives at child seeding
    /// (<see cref="SetParentAsync"/> followed immediately by
    /// <see cref="GetChildDigestSnapshotAsync"/>), so it forfeited the
    /// leaf's cheap division before the leaf had taken a single write
    /// (issue #2852).
    /// </para>
    /// </summary>
    private (long Live, long Tombstones) ComputeStructuralLeafCounts()
    {
        var total = (long)Cache.Count;
        var tombstones = total - Cache.LiveCount;

        // Clamped rather than trusted. The counters are maintained
        // incrementally where the enumeration recomputed from the rows on
        // every call, so a drifted counter must not invert the split or
        // report more tombstones than the leaf holds. The clamp also keeps
        // the documented invariant that the two sum to Cache.Count.
        if (tombstones < 0) tombstones = 0;
        if (tombstones > total) tombstones = total;
        return (total - tombstones, tombstones);
    }

    /// <inheritdoc />
    public async Task<ShardTopologyNode> GetTopologyNodeAsync()
    {
        await AwaitReplayBarrierAsync();

        var (live, tombstones) = ComputeStructuralLeafCounts();
        return new ShardTopologyNode
        {
            NodeId = context.GrainId.ToString(),
            IsLeaf = true,
            ShardIndex = state.State.ShardIndex,
            SubtreeDepth = 1,
            LowKeyInclusive = state.State.LowKeyInclusive,
            HighKeyExclusive = state.State.HighKeyExclusive,
            EntryCount = Cache.Count,
            LiveCount = live,
            TombstoneCount = tombstones,
            ChildFanout = 0,
        };
    }

    /// <summary>
    /// Publishes this leaf's current <see cref="ChildDigestSnapshot"/>
    /// to its parent internal node, if a parent is registered and the
    /// running projection hash has been marked dirty since the previous
    /// publish. Called from every mutation funnel after the digest
    /// funnels (<c>StoreEntry</c> / <c>RemoveEntry</c>) have flipped
    /// <see cref="_digestDirty"/>. A <see langword="null"/> parent
    /// (flat-tree case where the root is itself a leaf) makes this a
    /// no-op; the shard-root digest read path falls back to reading
    /// the leaf directly in that shape.
    /// <para>
    /// c2-xxviii coalescing: when
    /// <see cref="LatticeOptions.DigestCoalescingWindowMs"/> is &gt;0,
    /// this method does <em>not</em> perform the cross-grain publish
    /// inline. Instead it registers a one-shot grain timer that fires
    /// after the configured window; mutations arriving within the
    /// window observe <see cref="_digestPublishTimer"/> already
    /// non-null and skip rescheduling. The handler
    /// (<see cref="OnDigestCoalesceTimerTickAsync"/>) does the actual
    /// cross-grain hop, collapsing N per-call publishes into one. The
    /// hot path returns <see cref="Task.CompletedTask"/> and allocates
    /// nothing once the timer is scheduled. Setting the window to 0
    /// restores the pre-c2-xxviii synchronous-publish shape.
    /// </para>
    /// </summary>
    private Task PublishDigestUpwardAsync()
    {
        if (!_maintainProjectionDigest)
        {
            // Disabled-mode mutation: we have just landed a write while
            // the resolved opt-out is false, which means the persisted
            // projection-hash aggregate is now permanently stale (the
            // running XOR fold has skipped contributions). Stamp the
            // one-way registry latch so any later configuration flip
            // back to MaintainProjectionDigest = true cannot silently
            // re-expose the digest API on top of a hash that no longer
            // describes the leaf contents. The stamp is best-effort
            // (a registry failure during the trimmed path must not fail
            // the user-visible mutation), idempotent (LatchProjection...
            // is a no-op once already true), and gated by an activation
            // guard so we pay at most one registry hop per activation.
            //
            // Disabled-digest mutations still need to publish the byte
            // footprint so the shard root's running totals stay current
            // even when projection-hash maintenance is off.
            var latchTask = _latchAttempted ? Task.CompletedTask : TryStampDigestLatchAsync();
            if (!_latchAttempted) _latchAttempted = true;
            return AwaitBoth(latchTask, TryPublishByteFootprintAsync());
        }
        if (!_digestDirty)
        {
            // No digest delta this turn, but a structural / topology
            // mutation may still have changed the byte footprint (e.g.
            // a tombstone-compaction reap that shrinks the cache
            // without altering the projection hash). Publish the byte
            // footprint anyway; the helper coalesces no-op publishes.
            return TryPublishByteFootprintAsync();
        }
        if (DigestPublishParent is not { } parentId)
        {
            // Clear the dirty flag even without a parent so we do not
            // accumulate dirt across mutations on a flat-tree leaf. A
            // future re-parent re-publishes via SetParentAsync. Still
            // publish the byte footprint so the shard root's running
            // totals reflect this leaf even in the flat-tree case.
            _digestDirty = false;
            return TryPublishByteFootprintAsync();
        }

        // c2-xxviii: coalescing path. When the window is positive and
        // no publish is already scheduled, register the one-shot timer
        // and let it drive the cross-grain hop. Subsequent dirtying
        // mutations within the window see _digestPublishTimer non-null
        // and skip rescheduling, so we pay one Orleans grain hop per
        // window rather than one per write. _digestDirty stays set
        // until the handler completes the publish.
        //
        // Structural callers (leaf split, rebuild, snapshot capture,
        // saga terminal apply, tombstone-reap compaction, cross-shard
        // merge) opt out of coalescing by calling
        // <see cref="PublishDigestUpwardInlineAsync"/> instead - those
        // paths need the parent's chained-fold to observe the new
        // aggregate before the caller returns so operator-tooling
        // oracles (e.g. RebuildLeafProjectionAsync's post-rebuild
        // digest read) see the post-publish state synchronously.
        if (_digestCoalescingWindowMs > 0)
        {
            if (_digestPublishTimer is null)
            {
                try
                {
                    var window = TimeSpan.FromMilliseconds(_digestCoalescingWindowMs);
                    _digestPublishTimer = this.RegisterGrainTimer(
                        OnDigestCoalesceTimerTickAsync,
                        new GrainTimerCreationOptions(dueTime: window, period: Timeout.InfiniteTimeSpan));
                    LatticeMetrics.LeafDigestPublishes.Add(1, LeafTreeTag(), LatticeMetrics.PathCoalescedScheduledTag, LeafTenantTag());
                }
                catch
                {
                    // Test harnesses without a grain runtime can throw
                    // here. Fall back to synchronous publish so the
                    // digest still reaches the parent on the same call.
                    LatticeMetrics.LeafDigestPublishes.Add(1, LeafTreeTag(), LatticeMetrics.PathInlineTag, LeafTenantTag());
                    return PublishCurrentDigestAndClearDirtyAsync(parentId);
                }
            }
            else
            {
                // A coalesced publish is already pending; this dirty
                // mutation rides on the existing window. This is the
                // "publish saved" surface the coalescing default exists
                // for.
                LatticeMetrics.LeafDigestPublishes.Add(1, LeafTreeTag(), LatticeMetrics.PathCoalescedSkippedTag, LeafTenantTag());
            }
            return Task.CompletedTask;
        }

        // Coalescing disabled - pre-c2-xxviii synchronous publish.
        LatticeMetrics.LeafDigestPublishes.Add(1, LeafTreeTag(), LatticeMetrics.PathInlineTag, LeafTenantTag());
        return PublishCurrentDigestAndClearDirtyAsync(parentId);
    }

    /// <summary>
    /// Synchronous variant of <see cref="PublishDigestUpwardAsync"/>
    /// that bypasses the c2-xxviii coalescing window and publishes
    /// the current digest snapshot to the parent before returning.
    /// <para>
    /// Use from structural callers (leaf split, rebuild, snapshot
    /// capture, saga terminal apply, tombstone-reap compaction,
    /// cross-shard merge) whose contract requires the parent's
    /// chained-fold to observe the new aggregate by the time the
    /// caller returns - per the c2-xxviii memo, coalescing is
    /// deliberately scoped to the per-write hot path and structural
    /// events are excluded so operator-tooling oracles
    /// (e.g. <c>RebuildLeafProjectionAsync</c> followed by
    /// <c>GetLeafProjectionDigestAsync</c>) see post-publish state
    /// without a settle delay.
    /// </para>
    /// <para>
    /// Cancels any pending coalesced publish timer before issuing the
    /// inline publish so we do not double-publish the same delta.
    /// </para>
    /// </summary>
    private Task PublishDigestUpwardInlineAsync()
    {
        if (!_maintainProjectionDigest)
        {
            if (!_latchAttempted)
            {
                _latchAttempted = true;
                return TryStampDigestLatchAsync();
            }
            return Task.CompletedTask;
        }
        if (!_digestDirty) return Task.CompletedTask;
        if (DigestPublishParent is not { } parentId)
        {
            _digestDirty = false;
            return Task.CompletedTask;
        }

        // Cancel any pending coalesced publish so the inline call is
        // the authoritative one. The timer handler is idempotent on
        // _digestDirty so leaving a fired tick in flight would be
        // harmless, but cancelling avoids a redundant cross-grain hop.
        var pending = System.Threading.Interlocked.Exchange(ref _digestPublishTimer, null);
        pending?.Dispose();

        LatticeMetrics.LeafDigestPublishes.Add(1, LeafTreeTag(), LatticeMetrics.PathInlineTag, LeafTenantTag());
        return PublishCurrentDigestAndClearDirtyAsync(parentId);
    }

    /// <summary>
    /// Tells the parent what the leaf holds after it has read its log, if that is still owed (issues
    /// #7039 and #7063). The positions a read stores send the digest as well, but it can change rows
    /// after the last of them: range deletes that were held back come at the very end. Without this
    /// call a quiet leaf's parent kept the older digest until the leaf's next write.
    /// </summary>
    /// <remarks>
    /// It goes through the coalescing window, so a position that is stored right after the read sends
    /// both with one call. A failure does not fail the read: the digest stays owed.
    /// </remarks>
    private async Task ReportDigestAfterLogReadAsync()
    {
        if (!_digestDirty || !_maintainProjectionDigest)
            return;

        try
        {
            await PublishDigestUpwardAsync();
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId} could not tell its parent the digest of the rows it read from its log. Its next write or stored position sends it.",
                context.GrainId);
        }
    }

    /// <summary>
    /// Async-state-machine helper that awaits one cross-grain digest
    /// publish and clears <see cref="_digestDirty"/> on success. Split
    /// out of <see cref="PublishDigestUpwardAsync"/> so the hot path
    /// remains a non-async <c>Task</c>-returning method whose
    /// "nothing to do" branches return <see cref="Task.CompletedTask"/>
    /// without allocating an async state machine.
    /// </summary>
    private async Task PublishCurrentDigestAndClearDirtyAsync(GrainId parentId)
    {
        var publishedVersion = _digestDirtyVersion;
        await PublishCurrentDigestAsync(parentId);
        ClearDigestDirtyIfUnchanged(publishedVersion);
    }

    /// <summary>
    /// c2-xxviii: one-shot timer handler that fires the coalesced
    /// digest publish after the configured window elapses. Disposes
    /// the timer reference before awaiting the cross-grain hop so a
    /// concurrent mutation arriving during the publish can schedule a
    /// fresh window for the next round. Any exception is logged and
    /// swallowed - the next mutation reschedules; the running digest
    /// state on the parent is staleness-tolerant by design (consumers
    /// re-poll).
    /// </summary>
    private async Task OnDigestCoalesceTimerTickAsync(CancellationToken cancellationToken)
    {
        var timer = System.Threading.Interlocked.Exchange(ref _digestPublishTimer, null);
        timer?.Dispose();

        if (!_maintainProjectionDigest) return;
        if (!_digestDirty) return;
        if (DigestPublishParent is not { } parentId) return;

        try
        {
            using (AwaitDiagnostics.Begin("leaf.timer.digest", context.GrainId, AwaitDiagnostics.Enabled ? "parent=" + parentId : null))
            {
                await PublishCurrentDigestAndClearDirtyAsync(parentId);
            }

            LatticeMetrics.LeafDigestPublishes.Add(1, LeafTreeTag(), LatticeMetrics.PathCoalescedFiredTag, LeafTenantTag());
        }
        catch
        {
            // Swallow: digest is staleness-tolerant; the next mutation
            // reschedules. A logger is not in scope on this partial,
            // and an unobserved exception here would otherwise crash
            // the timer continuation.
        }
    }

    /// <summary>
    /// c2-xxviii: synchronously drain any pending coalesced digest
    /// publish. Called from the leaf's graceful
    /// <c>OnDeactivateAsync</c> so a clean shutdown does not leave the
    /// parent's digest table observing a stale snapshot. Crash
    /// deactivations bypass this hook by design - the digest is
    /// staleness-tolerant and the next mutation on reactivation will
    /// republish.
    /// </summary>
    /// <param name="cancellationToken">
    /// Deadline for the publish. Runs on the deactivation path, where Orleans
    /// awaits <c>OnDeactivateAsync</c> under a deactivation deadline; a publish
    /// that ignores the token keeps running against storage after the deadline
    /// fires, so the grain never returns in time and Orleans reports a
    /// <c>TaskCanceledException</c> from its own frame (issue 1965). Abandoning
    /// is safe: the digest is staleness-tolerant and the next mutation after
    /// reactivation republishes it.
    /// </param>
    internal async Task FlushPendingDigestPublishAsync(CancellationToken cancellationToken = default)
    {
        if (!TryBeginPendingDigestDrain(cancellationToken, out var parentId)) return;

        try
        {
            await PublishDrainedDigestAsync(parentId, cancellationToken);
        }
        catch
        {
            // Match OnDeactivateAsync's swallow-on-shutdown contract. This also
            // absorbs the deadline cancellation, which is the point: the grain
            // returns promptly instead of overrunning the deactivation budget,
            // and the digest is republished on the next mutation.
        }
    }

    /// <summary>
    /// Whether a graceful deactivation has a pending coalesced digest publish
    /// to drain: the coalescing window is active and the digest is dirty. This
    /// is the gate the <c>digest_publish</c> barrier and
    /// <see cref="FlushPendingDigestPublishAsync"/> apply, read from fields only
    /// so it is safe on an activation that is being torn down.
    /// </summary>
    private bool HasPendingCoalescedDigestPublish =>
        _digestCoalescingWindowMs > 0 && _maintainProjectionDigest && _digestDirty;

    /// <summary>
    /// Retires the pending coalesced publish timer and reports whether a dirty
    /// digest remains to drain to a parent before the deadline.
    /// </summary>
    private bool TryBeginPendingDigestDrain(CancellationToken cancellationToken, out GrainId parentId)
    {
        var timer = System.Threading.Interlocked.Exchange(ref _digestPublishTimer, null);
        timer?.Dispose();

        parentId = default;
        if (!_maintainProjectionDigest) return false;
        if (!_digestDirty) return false;
        if (DigestPublishParent is not { } parent) return false;
        if (cancellationToken.IsCancellationRequested) return false;

        parentId = parent;
        return true;
    }

    /// <summary>
    /// Publishes a drained digest and records <c>deactivation_flush</c> on
    /// <see cref="LatticeMetrics.LeafDigestPublishes"/>. Faults propagate; the
    /// callers decide whether to swallow or count them.
    /// </summary>
    private async Task PublishDrainedDigestAsync(GrainId parentId, CancellationToken cancellationToken)
    {
        var publishedVersion = _digestDirtyVersion;
        await PublishCurrentDigestAsync(parentId).WaitAsync(cancellationToken);
        ClearDigestDirtyIfUnchanged(publishedVersion);
        LatticeMetrics.LeafDigestPublishes.Add(1, LeafTreeTag(), LatticeMetrics.PathDeactivationFlushTag, LeafTenantTag());
    }

    /// <summary>
    /// Best-effort stamp of the one-way registry latch that records
    /// "this tree has accepted writes while digest maintenance was
    /// disabled". Skipped for system trees because they bypass the
    /// registry entirely (and never participate in digest maintenance
    /// by design); failures are swallowed because the mutation has
    /// already succeeded and re-attempting the stamp on the next
    /// mutation is acceptable.
    /// </summary>
    private async Task TryStampDigestLatchAsync()
    {
        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId)) return;
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            // System trees bypass the registry; the resolver already
            // forces MaintainProjectionDigest = false for them and the
            // latch is meaningless because there is no per-tree row to
            // stamp.
            return;
        }
        try
        {
            var registry = grainFactory.GetLatticeRegistry();
            await registry.LatchProjectionDigestPermanentlyDisabledAsync(treeId);
        }
        catch
        {
            // Latch stamping is best-effort. A registry failure must
            // not propagate into the user-visible mutation. The guard
            // flag is reset so a subsequent mutation gets another
            // chance to stamp.
            _latchAttempted = false;
        }
    }

    /// <summary>
    /// Publishes this leaf's current child-digest snapshot to its parent
    /// internal node, then piggybacks the best-effort byte-footprint
    /// publish.
    /// <para>
    /// The upward publish is a cross-grain RPC that recurses toward the
    /// shard root; a parent that is itself mid-mutation can leave the
    /// await neither completing nor faulting until Orleans' fixed response
    /// timeout, consuming this leaf's turn or activation budget. That is
    /// the issue #2220 mechanism when the publish runs inline from a
    /// checkpoint flush during cold replay. The await is therefore bounded
    /// by <see cref="LatticeOptions.DigestPublishTimeout"/>, mirroring
    /// <c>BPlusInternalGrain.PublishUpwardAsync</c>: on the deadline the
    /// publish is abandoned (its eventual completion harmlessly
    /// unobserved) and a <see cref="TimeoutException"/> is thrown for the
    /// caller to record and re-drive. The digest is staleness-tolerant -
    /// callers keep <c>_digestDirty</c> set on failure so the next
    /// mutation republishes. <see cref="Timeout.InfiniteTimeSpan"/>
    /// restores the historical unbounded await.
    /// </para>
    /// </summary>
    private async Task PublishCurrentDigestAsync(GrainId parentId)
    {
        var snapshot = BuildOwnChildDigestSnapshot();
        var parent = grainFactory.GetGrain<IBPlusInternalGrain>(parentId);

        var timeout = (await GetOptionsAsync()).DigestPublishTimeout;
        if (timeout == Timeout.InfiniteTimeSpan)
        {
            await parent.OnChildDigestPublishedAsync(context.GrainId, snapshot);
        }
        else
        {
            // A fresh one-shot source per publish (rather than the internal
            // node's recycled deadline) keeps this reentrancy-trivial: the
            // leaf's turns are serialised, so there is never a second publish
            // in flight to bound, no pooled source to disarm, and no
            // fired-in-the-race-window hazard to reason about.
            using var deadline = new CancellationTokenSource(timeout);
            try
            {
                await parent.OnChildDigestPublishedAsync(context.GrainId, snapshot)
                    .WaitAsync(deadline.Token);
            }
            catch (OperationCanceledException oce) when (deadline.IsCancellationRequested)
            {
                throw new TimeoutException(
                    $"Leaf digest publish from '{context.GrainId}' of tree "
                    + $"'{state.State.TreeId ?? "<unknown>"}' to parent '{parentId}' exceeded the "
                    + $"{timeout} publish deadline ({nameof(LatticeOptions.DigestPublishTimeout)}); the "
                    + "parent is likely mid-mutation. The publish is abandoned; the digest stays dirty "
                    + "and the next mutation re-drives convergence.", oce);
            }
        }

        // Piggyback the per-leaf byte-footprint publish on the digest
        // commit boundary. Skipped when the values are unchanged since
        // the last publish (see TryPublishByteFootprintAsync). Every
        // failure is contained inside that helper - both the shard-root
        // hop and, since #2264, the state/cache reads that precede it -
        // so nothing thrown here can abort this method after the digest
        // publish above has already landed on the parent. The shard
        // root's running totals are best-effort and re-anchored by the
        // operator-driven ILatticeAdmin.RefreshStorageUsageAsync seam.
        await TryPublishByteFootprintAsync();
    }

    private static async Task AwaitBoth(Task a, Task b)
    {
        await a;
        await b;
    }
}
