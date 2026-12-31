using System.Buffers.Binary;
using System.IO.Hashing;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Internal-node digest aggregation. Maintains a running XOR-fold over every
/// descendant leaf's <c>ProjectionHash</c> in
/// <c>state.State.SubtreeProjectionHash</c>, updated incrementally on every
/// <see cref="OnChildDigestPublishedAsync"/> call. The fold is bitwise-identical
/// across silos at the same applied-prefix because the XOR operation is
/// commutative and self-inverse; descendants need not arrive in any particular
/// order. The aggregated entry count and max-reduced checkpoint offset are
/// chained into the final published <see cref="LeafProjectionDigest"/> shape
/// via XxHash128, preserving bit-identical output relative to the legacy
/// per-leaf walk implementation.
/// </summary>
internal sealed partial class BPlusInternalGrain
{
    private const int SubtreeHashSize = 16;

    /// <summary>
    /// Lazily-seeded, strictly-increasing stamp applied to every
    /// <see cref="ChildDigestSnapshot"/> this internal node forwards to its own
    /// parent (push) or returns on a pull, mirroring the leaf's
    /// <c>NextDigestPublishSequence</c>. Lets the grandparent's fold drop a stale
    /// out-of-order publish for a still-owned child the same way the
    /// leaf-to-parent path does. The high-water mark is persisted in
    /// <see cref="Orleans.Lattice.BPlusTree.State.InternalNodeState.DigestPublishSequence"/> and the counter is
    /// seeded from the larger of that value and the current wall clock, so the
    /// sequence stays monotonic across reactivations and silo relocation even
    /// under wall-clock skew - a fresh activation can never seed below a stamp this
    /// node already emitted.
    /// </summary>
    private long _digestPublishSeq;

    /// <summary>
    /// Returns the next strictly-increasing publish sequence for this node, seeding
    /// the counter on first use from the persisted high-water mark (or the wall
    /// clock, whichever is greater) and staging the advanced value back into state
    /// so the surrounding write persists the new high-water mark.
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

    /// <summary>
    /// Reusable deadline source for <see cref="PublishUpwardAsync"/>. Upward
    /// publishes only run through <see cref="FlushUpwardPublishAsync"/>, which
    /// admits one flush at a time per activation, so this single source is
    /// never armed concurrently. Recycling it
    /// (arm with <see cref="CancellationTokenSource.CancelAfter(System.TimeSpan)"/>,
    /// disarm with <see cref="CancellationTokenSource.TryReset"/> after a
    /// non-fired publish) reuses the underlying timer object across the hot path
    /// instead of allocating a fresh <c>CancellationTokenSource(timeout)</c> -
    /// and the one-shot timer it arms - on every publish, every internal level,
    /// every mutation. At rest the source is always disarmed (no scheduled
    /// timer), so it needs no deactivation disposal beyond GC, matching the
    /// activation-lifetime convention of <c>_splitGate</c>.
    /// </summary>
    private CancellationTokenSource? _publishDeadline;

    /// <summary>
    /// Child publishes that arrived while <c>_splitGate</c> was held, keyed by
    /// child and keeping only the freshest snapshot per child. Folded by the
    /// holder in <see cref="ReleaseSplitGateAsync"/>. Allocated on first
    /// contention only.
    /// </summary>
    private Dictionary<GrainId, ChildDigestSnapshot>? _deferredChildSnapshots;

    /// <summary>Set by <see cref="MarkUpwardPublishPending"/>; cleared by a flush.</summary>
    private bool _upwardPublishPending;

    /// <summary>True while a <see cref="FlushUpwardPublishAsync"/> is running.</summary>
    private bool _upwardPublishInFlight;

    /// <summary>
    /// The parent the last upward publish reached without fault, or <see langword="null"/>
    /// when there is none to compare against (issue #5851, O3c-1). Set only after the
    /// parent's apply call returned; cleared before every attempt, so a faulted, timed-out
    /// or cancelled publish leaves nothing cached, and cleared by every
    /// <see cref="SetParentAsync"/>. In memory only, so a reactivation starts empty.
    /// </summary>
    private GrainId? _lastUpwardPublishParent;

    /// <summary>
    /// The content, without its <see cref="ChildDigestSnapshot.PublishSequence"/>, of the
    /// publish <see cref="_lastUpwardPublishParent"/> accepted.
    /// </summary>
    private ChildDigestSnapshot _lastUpwardPublishContent;

    /// <summary>The <see cref="System.Diagnostics.Stopwatch.GetTimestamp"/> of that publish.</summary>
    private long _lastUpwardPublishTimestamp;

    /// <inheritdoc />
    public async Task SetParentAsync(GrainId? parentId)
    {
        // U9p c2-vi-followup: serialise against AcceptSplitCoreAsync's
        // state writes through the same per-activation _splitGate. The
        // hazard is that c2-vi's [AlwaysInterleave] on AcceptSplitAsync
        // lets it run on the activation while other public methods are
        // also live; this method writes state.State.ParentId and races
        // a concurrent AcceptSplitCoreAsync's writes on Children /
        // SplitState. The gate is non-reentrant; callers of
        // SetParentAsync are cross-grain RPCs that target a child grain
        // (different activation, different SemaphoreSlim), so this is
        // not a self-recursive acquisition.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            // Issue #5851 (O3c-1): any re-parent, re-link or merge forgets what the
            // parent was last sent, even a re-link to the same parent, which may have
            // dropped this node's row in between; the next publish is never suppressed.
            _lastUpwardPublishParent = null;

            if (state.State.ParentId == parentId) return;

            var prev = state.State.ParentId;
            state.State.ParentId = parentId;
            try
            {
                await TopologySeedPersist.WriteRecoveringLandedConflictAsync(state, ResolveLogger(), context);
            }
            catch
            {
                state.State.ParentId = prev;
                throw;
            }

            // No reentrant callback into the new parent. The internal-node
            // seeding path that owns this re-parent operation already
            // dispatches a pull of GetChildDigestSnapshotAsync against this
            // node (or the next OnChildDigestPublishedAsync drives the
            // refresh), so a republish here would deadlock against the
            // parent's still-running mutation frame.
        }
        finally
        {
            await ReleaseSplitGateAsync();
        }

        // Parked child publishes folded on release leave an upward publish
        // pending. It is deliberately not sent from here: the re-parenting
        // caller pulls GetChildDigestSnapshotAsync next, which reads the
        // post-fold aggregate, and the next mutation's flush sends the rest.
    }

    /// <inheritdoc />
    public async Task OnChildDigestPublishedAsync(GrainId childId, ChildDigestSnapshot newSnapshot)
    {
        // U9p c2-vi-followup: serialise against every other state-write
        // path on this activation. ApplyChildSnapshotAsync mutates
        // state.State.ChildDigests / SubtreeProjectionHash /
        // SubtreeEntryCount / SubtreeHighestCheckpointOffset and then
        // awaits state.WriteStateAsync(); without the gate, an
        // interleaved AcceptSplitCoreAsync (marked [AlwaysInterleave])
        // can have a pending WriteStateAsync against the same row in
        // flight, and whichever returns second gets a stale-etag error.
        // The same internal helper ApplyChildSnapshotAsync is also
        // invoked from SeedChildParentAsync inside AcceptSplitCoreAsync
        // (which already holds the gate), so we do NOT push the gate
        // down into the helper - we acquire it here at the public entry
        // point only.
        //
        // Never WAITS for the gate, though (issue #3523). A holder of the gate
        // can be blocked on this very publisher: AcceptSplitAsync and the
        // InitializeAsync seeding call SetParentAsync on a child, which queues
        // behind the child's current turn, and that turn can be the one
        // publishing here. Waiting closed the cycle until the publish deadline
        // faulted, stalling every write routed through the child. A contended
        // publish is instead parked for the holder, which folds it before it
        // releases the gate - see ReleaseSplitGateAsync.
        if (!_splitGate.Wait(0))
        {
            DeferChildSnapshot(childId, newSnapshot);
            return;
        }
        try
        {
            // This node has been cleared, by a purge or after a load that broke off, and a leaf of it reports
            // late. Storing that would bring back a row that nothing clears any more (issue #7139). A node that
            // is being made holds the gate until it has its children.
            if (IsCleared)
                return;

            await ApplyChildSnapshotAsync(childId, newSnapshot);
        }
        finally
        {
            await ReleaseSplitGateAsync();
        }

        // Onward publish outside the gate (issue #3523). Faults propagate:
        // the caller is a child's own flush, which keeps its flag set.
        await FlushUpwardPublishAsync();
    }

    /// <summary>
    /// Folds <paramref name="newSnapshot"/> into the persisted subtree
    /// aggregates by XOR-ing out any prior contribution from
    /// <paramref name="childId"/> and XOR-ing the new contribution in.
    /// Recomputes the max-reduced checkpoint offset, persists state, and
    /// republishes upward if a parent is registered. Used both as the
    /// cross-grain hook target (<see cref="OnChildDigestPublishedAsync"/>)
    /// and from the local seeding path that pulls child snapshots after
    /// a topology rotation, so the seeding path can fold without a
    /// reentrant self-call into the non-reentrant internal grain.
    /// </summary>
    internal Task ApplyChildSnapshotAsync(GrainId childId, ChildDigestSnapshot newSnapshot) =>
        FoldChildSnapshot(childId, newSnapshot) ? StoreFoldedChildSnapshotsAsync() : Task.CompletedTask;

    /// <summary>
    /// The in-memory half of <see cref="ApplyChildSnapshotAsync"/>: takes <paramref name="newSnapshot"/> into the
    /// per-child table and returns whether the table has to be stored. The aggregates are derived again by
    /// <see cref="StoreFoldedChildSnapshotsAsync"/>, which the caller runs with no await in between, so several
    /// children cost one derivation and one store.
    /// </summary>
    private bool FoldChildSnapshot(GrainId childId, ChildDigestSnapshot newSnapshot)
    {
        EnsureSubtreeHashInitialized();

        // Ownership guard. Only fold a snapshot for a child this node
        // currently owns in its Children list. A child that has been
        // re-parented away - for example a child handed to a new sibling
        // during an internal-node split - can still have an in-flight (or
        // coalesced) publish targeting this, its former parent. Folding
        // that stale snapshot would re-add the moved child's entry count
        // and hash contribution here while the new sibling also counts it,
        // permanently double-counting the moved subtree across the chained
        // fold (the proactive PruneMovedChildDigests on split is otherwise
        // undone by the next stale publish). When the publish is for a
        // child we no longer own, drop any lingering row, recompute, and
        // republish the corrected aggregate upward rather than folding.
        // The guard is skipped while Children is empty: a node that has
        // not yet recorded any children cannot make an ownership decision
        // (the seeding race and the isolated-fold unit tests both rely on
        // this), and in production a child is always present in Children
        // before its snapshot is folded here.
        if (state.State.Children.Count > 0 && !OwnsChild(childId))
        {
            return state.State.ChildDigests.Remove(childId) || _childDigestWriteOwed;
        }

        // Monotonic-sequence staleness guard. Under the [AlwaysInterleave]
        // leaf mutation surface a coalesced per-write publish can read a
        // child's PRE-split (pre-trim) entry count and race the split's
        // post-trim inline publish; the two cross-grain publishes can then
        // apply here out of order, leaving a stale higher count folded for a
        // child this node STILL owns (the ownership guard above only rejects
        // children that have been re-parented away). Each publisher stamps a
        // per-activation-monotonic PublishSequence; drop any snapshot
        // strictly older than the one already folded for this child so a
        // late stale publish cannot overwrite a fresher one. A default
        // sequence of 0 (direct unit-test pushes, range/partial digest
        // computations) is treated as unsequenced and always accepted, so
        // last-write-wins semantics are preserved for callers that do not
        // stamp a sequence.
        if (state.State.ChildDigests.TryGetValue(childId, out var existing)
            && newSnapshot.PublishSequence < existing.PublishSequence)
        {
            // The fresher one may be in the table only: its store failed.
            return _childDigestWriteOwed;
        }

        // #6944: the table already holds this content - typically the digest a link
        // folded before its write - so only the sequence is newer. Kept in memory, where
        // the guard above reads it, and carried by the next write. The upward publish is
        // still owed: it may repair one the parent lost, and it suppresses itself when
        // the parent holds the same content (#5851).
        if (!_childDigestWriteOwed
            && state.State.ChildDigests.TryGetValue(childId, out var stored)
            && stored.Equals(newSnapshot with { PublishSequence = stored.PublishSequence }))
        {
            state.State.ChildDigests[childId] = newSnapshot;
            MarkUpwardPublishPending();
            return false;
        }

        // The table is the single source of truth for every aggregate.
        state.State.ChildDigests[childId] = newSnapshot;
        return true;
    }

    /// <summary>
    /// Derives the aggregates from the per-child table, stores the node once and leaves an upward publish pending.
    /// Every aggregate comes from the whole table on every store: an incremental one drifted when a prior row had
    /// no well-formed hash, by exactly that row's entries at each publish. The fanout is bounded by
    /// <see cref="LatticeOptions.MaxInternalChildren"/>, so this is cheap.
    /// </summary>
    private async Task StoreFoldedChildSnapshotsAsync()
    {
        RecomputeSubtreeAggregatesFromChildDigests();
        _childDigestWriteOwed = true;
        await TopologySeedPersist.WriteRecoveringLandedConflictAsync(state, ResolveLogger(), context);
        _childDigestWriteOwed = false;

        // Propagate upward when we have a parent. The published snapshot
        // is our own current subtree state, irrespective of whether the
        // delta from this child happened to cancel out at the XOR level -
        // a future-proof shape that gracefully handles tree rewrites
        // (the parent's stored snapshot for us simply gets refreshed).
        // Deferred, not sent here: this helper runs under _splitGate, and the
        // public entry point flushes after releasing it (issue #3523).
        MarkUpwardPublishPending();
    }

    /// <summary>
    /// Records that this node's subtree aggregate changed and its parent must be
    /// sent a fresh snapshot. Every state-write path runs under <c>_splitGate</c>,
    /// and the publish itself is a cross-grain call up the tree, so it is never
    /// made while the gate is held: the public entry point that took the gate
    /// calls <see cref="FlushUpwardPublishAsync"/> after releasing it.
    /// </summary>
    /// <remarks>
    /// Publishing under the gate formed a cycle with a parent mid-split (issue
    /// #3523). The parent holds its own gate across <c>AcceptSplitAsync</c> and
    /// calls <see cref="SetParentAsync"/> on a moved child, which needs the
    /// child's gate; a child holding that gate while it published to the parent
    /// needed the parent's. Neither could proceed until
    /// <see cref="LatticeOptions.DigestPublishTimeout"/> faulted the publish,
    /// and the fault propagated out of the child's <c>AcceptSplitAsync</c>,
    /// discarding the <see cref="SplitResult"/> it would have returned - so the
    /// split sibling it had just created was never linked, and every key routed
    /// to it became unreachable. With the publish outside the gate, a gate is
    /// only ever held across calls made downward, which cannot cycle.
    /// </remarks>
    private void MarkUpwardPublishPending() => _upwardPublishPending = true;

    /// <summary>Whether this node has no children and no stored row, so that a report must not make one.</summary>
    private bool IsCleared => state.State.Children.Count == 0 && !state.RecordExists;

    /// <summary>
    /// Parks a child publish that found <c>_splitGate</c> held, or one whose fold
    /// could not be stored, keeping only the freshest snapshot per child. The current holder folds it before
    /// releasing the gate (<see cref="ReleaseSplitGateAsync"/>).
    /// </summary>
    private void DeferChildSnapshot(GrainId childId, ChildDigestSnapshot snapshot)
    {
        var deferred = _deferredChildSnapshots ??= [];
        if (deferred.TryGetValue(childId, out var parked)
            && snapshot.PublishSequence < parked.PublishSequence)
        {
            return;
        }

        deferred[childId] = snapshot;
    }

    /// <summary>
    /// Releases <c>_splitGate</c>, first folding every child publish parked by
    /// <see cref="OnChildDigestPublishedAsync"/> while the gate was held. Every
    /// holder releases through here, so a parked publish is never stranded.
    /// </summary>
    /// <remarks>
    /// Grain turns are single-threaded, so the emptiness check and the release
    /// run with no await between them: a publish either parks before the check,
    /// and is folded here, or arrives after the release and takes the gate
    /// itself. All that are parked are folded together and stored once: a hundred
    /// leaves that a bulk load has made, or that close with the silo, report within
    /// one store's time, and with a store for each the last one waited for a hundred
    /// (epic #7131). A fold that faults is re-parked as a whole and logged rather than thrown,
    /// because the caller's own mutation is already durable and the digest is
    /// staleness-tolerant - the next holder folds it again.
    /// </remarks>
    private async Task ReleaseSplitGateAsync()
    {
        try
        {
            while (_deferredChildSnapshots is { Count: > 0 } parked)
            {
                // As in OnChildDigestPublishedAsync: these waited while the node was cleared.
                if (IsCleared)
                {
                    _deferredChildSnapshots = null;
                    break;
                }

                // Those that arrive during the store are parked anew.
                _deferredChildSnapshots = null;
                try
                {
                    var isStoreOwed = false;
                    foreach (var (childId, snapshot) in parked)
                        isStoreOwed |= FoldChildSnapshot(childId, snapshot);
                    if (isStoreOwed)
                        await StoreFoldedChildSnapshotsAsync();
                }
                catch (Exception ex)
                {
                    // Not over one that came since, unless that is an older one.
                    foreach (var (childId, snapshot) in parked)
                    {
                        if (_deferredChildSnapshots is not { } since
                            || !since.TryGetValue(childId, out var newer)
                            || newer.PublishSequence < snapshot.PublishSequence)
                        {
                            DeferChildSnapshot(childId, snapshot);
                        }
                    }

                    ResolveLogger()?.LogWarning(
                        ex,
                        "Internal node {GrainId} of tree {TreeId}: folding {Count} parked child digest publishes failed; "
                        + "they stay parked and the next gate holder re-drives them.",
                        context.GrainId, state.State.TreeId ?? "<unknown>", parked.Count);
                    break;
                }
            }
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <summary>
    /// Sends the pending upward publish recorded by
    /// <see cref="MarkUpwardPublishPending"/>, if any, to the current parent.
    /// Must be called with <c>_splitGate</c> released.
    /// </summary>
    /// <remarks>
    /// At most one flush is in flight per activation, which keeps the recycled
    /// <see cref="_publishDeadline"/> single-armed. A flush that finds another
    /// already running returns at once and leaves the flag set; the running flush
    /// loops until the flag stays clear, so the latest aggregate is always the one
    /// sent last. On a fault the flag is restored before rethrowing, so the next
    /// entry point re-drives the publish rather than losing it.
    /// </remarks>
    private async Task FlushUpwardPublishAsync()
    {
        if (!_upwardPublishPending || _upwardPublishInFlight) return;

        _upwardPublishInFlight = true;
        try
        {
            while (_upwardPublishPending)
            {
                _upwardPublishPending = false;
                if (state.State.ParentId is not { } parentId) return;
                try
                {
                    await PublishUpwardAsync(parentId);
                }
                catch
                {
                    _upwardPublishPending = true;
                    throw;
                }
            }
        }
        finally
        {
            _upwardPublishInFlight = false;
        }
    }

    /// <summary>
    /// <see cref="FlushUpwardPublishAsync"/> for an entry point whose own
    /// mutation has already been persisted and must be reported to its caller
    /// regardless of the publish. The digest is staleness-tolerant and the flag
    /// survives the fault, so the next mutation re-drives it; failing the caller
    /// instead would discard a durable result - for <c>AcceptSplitAsync</c>, a
    /// <see cref="SplitResult"/> whose sibling then goes unlinked (issue #3523).
    /// </summary>
    private async Task FlushUpwardPublishContainedAsync(string operation)
    {
        try
        {
            await FlushUpwardPublishAsync();
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogWarning(
                ex,
                "Internal node {GrainId} of tree {TreeId}: deferred upward digest publish after {Operation} failed; "
                + "it stays pending and the next mutation re-drives it.",
                context.GrainId, state.State.TreeId ?? "<unknown>", operation);
        }
    }

    /// <summary>
    /// Whether a fold reached the in-memory table but its write failed, so a repeat of
    /// the same content must still be written (#6944).
    /// </summary>
    private bool _childDigestWriteOwed;

    /// <summary>Puts back the digest row a failed link displaced, or removes the one it added (#6944).</summary>
    private void RestoreChildDigest(GrainId childId, ChildDigestSnapshot? displaced)
    {
        if (displaced is { } row)
        {
            state.State.ChildDigests[childId] = row;
        }
        else
        {
            state.State.ChildDigests.Remove(childId);
        }

        RecomputeSubtreeAggregatesFromChildDigests();
    }

    /// <summary>
    /// Re-derives <c>SubtreeProjectionHash</c>, <c>SubtreeEntryCount</c>,
    /// and <c>SubtreeHighestCheckpointOffset</c> from the current
    /// <c>ChildDigests</c> table. The XOR fold is the single source of
    /// truth, so this is safe to call after any structural mutation that
    /// adds or removes rows from the table (e.g. pruning the children
    /// moved to a new sibling during an internal-node split). Does not
    /// persist or publish - the caller owns those side effects so the
    /// recompute can be batched into a single write.
    /// </summary>
    private void RecomputeSubtreeAggregatesFromChildDigests()
    {
        EnsureSubtreeHashInitialized();
        var hash = state.State.SubtreeProjectionHash!;
        Array.Clear(hash, 0, SubtreeHashSize);
        long entryCount = 0;
        long maxCheckpoint = 0;
        foreach (var kvp in state.State.ChildDigests)
        {
            entryCount += kvp.Value.EntryCount;
            if (kvp.Value.CheckpointOffset > maxCheckpoint)
                maxCheckpoint = kvp.Value.CheckpointOffset;
            if (kvp.Value.Hash is { Length: SubtreeHashSize } childHash)
            {
                for (var i = 0; i < SubtreeHashSize; i++) hash[i] ^= childHash[i];
            }
        }
        state.State.SubtreeEntryCount = entryCount;
        state.State.SubtreeHighestCheckpointOffset = maxCheckpoint;
    }

    /// <summary>
    /// Drops the per-child digest snapshot rows for
    /// <paramref name="movedChildIds"/> from this node's
    /// <c>ChildDigests</c> table and re-derives the subtree aggregates
    /// from what remains. Called from the internal-node split path so a
    /// donor that hands half its children to a new sibling stops summing
    /// the moved children's entry counts and hash contributions into its
    /// own subtree digest. Without this prune the donor permanently
    /// double-counts those children (the new sibling counts them too),
    /// inflating the chained-fold aggregate by the moved subtree's entry
    /// total. Returns <see langword="true"/> if any row was removed so
    /// the caller can decide whether a persist is warranted.
    /// </summary>
    internal bool PruneMovedChildDigests(IEnumerable<GrainId> movedChildIds)
    {
        ArgumentNullException.ThrowIfNull(movedChildIds);
        var removedAny = false;
        foreach (var childId in movedChildIds)
        {
            if (state.State.ChildDigests.Remove(childId))
            {
                removedAny = true;
            }
        }
        if (removedAny)
        {
            RecomputeSubtreeAggregatesFromChildDigests();
        }
        return removedAny;
    }

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="childId"/> is
    /// one of this node's currently-owned children. Used by
    /// <see cref="ApplyChildSnapshotAsync"/> as an ownership guard so a
    /// stale digest publish from a child that has since been re-parented
    /// away (e.g. moved to a new sibling during an internal-node split)
    /// is rejected rather than folded back into this node's aggregate.
    /// </summary>
    private bool OwnsChild(GrainId childId)
    {
        var children = state.State.Children;
        for (var i = 0; i < children.Count; i++)
        {
            if (children[i].ChildId == childId)
            {
                return true;
            }
        }
        return false;
    }

    /// <inheritdoc />
    public async Task<LeafProjectionDigest> GetSubtreeProjectionDigestAsync()
    {
        var options = await GetOptionsAsync();
        if (!options.MaintainProjectionDigest)
        {
            throw new InvalidOperationException(
                $"Projection-digest maintenance is disabled for this tree " +
                $"({nameof(LatticeOptions)}.{nameof(LatticeOptions.MaintainProjectionDigest)} = false), " +
                "so the persisted subtree aggregate is not the source of truth and the " +
                "digest API is unavailable. Set the option to true to resume maintenance.");
        }
        EnsureSubtreeHashInitialized();
        return ComputePublishedDigest();
    }

    /// <inheritdoc />
    public async Task<(LeafProjectionDigest Digest, RoutingTableSnapshot Routing)> GetSubtreeDigestAndRoutingAsync()
    {
        var digest = await GetSubtreeProjectionDigestAsync();
        return (digest, await GetRoutingTableAsync());
    }

    /// <inheritdoc />
    public async Task<ChildDigestSnapshot> SetParentAndGetChildDigestSnapshotAsync(GrainId? parentId)
    {
        await SetParentAsync(parentId);
        return await GetChildDigestSnapshotAsync();
    }

    /// <inheritdoc />
    public Task<ChildDigestSnapshot> GetChildDigestSnapshotAsync()
    {
        EnsureSubtreeHashInitialized();
        return Task.FromResult(BuildOwnSubtreeSnapshot());
    }

    /// <summary>
    /// Builds the snapshot this internal node publishes to its parent's
    /// per-child table. The hash, entry count and checkpoint offset drive
    /// the parent's XOR fold exactly as before; the appended structural
    /// fields (key bounds, live/tombstone split, subtree depth, immediate
    /// fanout) are derived from this node's own per-child snapshot table so
    /// they ride upward for free and are never folded into the digest
    /// arithmetic.
    /// </summary>
    private ChildDigestSnapshot BuildOwnSubtreeSnapshot() =>
        BuildOwnSubtreeContent() with { PublishSequence = NextDigestPublishSequence() };

    /// <summary>
    /// <see cref="BuildOwnSubtreeSnapshot"/>'s content without a publish sequence, so an
    /// upward publish can be compared with the last one before a sequence is minted.
    /// </summary>
    private ChildDigestSnapshot BuildOwnSubtreeContent()
    {
        var (depth, live, tombstones, low, high) = ComputeStructuralAggregates();
        return new ChildDigestSnapshot
        {
            Hash = (byte[])state.State.SubtreeProjectionHash!.Clone(),
            EntryCount = state.State.SubtreeEntryCount,
            CheckpointOffset = state.State.SubtreeHighestCheckpointOffset,
            LowKeyInclusive = low,
            HighKeyExclusive = high,
            LiveCount = live,
            TombstoneCount = tombstones,
            SubtreeDepth = depth,
            ChildFanout = state.State.Children.Count,
        };
    }

    /// <summary>
    /// Reduces this node's per-child snapshot table into subtree-level
    /// structural aggregates: height (<c>1 + max(child depth)</c>), live and
    /// tombstone totals, and the spanned key range. The high bound collapses
    /// to <see langword="null"/> (unbounded) when any child is unbounded
    /// above. Bounded by the node's fanout and reads only in-memory state.
    /// </summary>
    private (int Depth, long Live, long Tombstones, string? Low, string? High) ComputeStructuralAggregates()
    {
        var maxChildDepth = 0;
        long live = 0;
        long tombstones = 0;
        string? low = null;
        string? high = null;
        var highUnbounded = false;
        foreach (var snap in state.State.ChildDigests.Values)
        {
            if (snap.SubtreeDepth > maxChildDepth) maxChildDepth = snap.SubtreeDepth;
            live += snap.LiveCount;
            tombstones += snap.TombstoneCount;
            if (snap.LowKeyInclusive is not null &&
                (low is null || string.CompareOrdinal(snap.LowKeyInclusive, low) < 0))
            {
                low = snap.LowKeyInclusive;
            }
            if (snap.HighKeyExclusive is null)
            {
                highUnbounded = true;
            }
            else if (high is null || string.CompareOrdinal(snap.HighKeyExclusive, high) > 0)
            {
                high = snap.HighKeyExclusive;
            }
        }
        if (highUnbounded) high = null;
        return (maxChildDepth + 1, live, tombstones, low, high);
    }

    /// <inheritdoc />
    public async Task<ShardTopologyNode?> GetTopologyForTreeAsync(string expectedTreeId, int depthLimit)
    {
        ArgumentNullException.ThrowIfNull(expectedTreeId);
        return string.Equals(state.State.TreeId, expectedTreeId, StringComparison.Ordinal)
            ? await GetTopologyAsync(depthLimit)
            : null;
    }

    /// <inheritdoc />
    public async Task<ShardTopologyNode> GetTopologyAsync(int depthLimit)
    {
        EnsureSubtreeHashInitialized();
        var (depth, live, tombstones, low, high) = ComputeStructuralAggregates();

        var childEntries = state.State.Children;
        var childFanout = childEntries.Count;
        var entryCount = state.State.SubtreeEntryCount;
        var children = new List<ShardTopologyNode>(childEntries.Count);
        if (!state.State.ChildrenAreLeaves && depthLimit > 0)
        {
            var snapshot = childEntries.ToArray();
            // Read-only subtrees are independent; retain ordinal child order
            // and settle every launched read before propagating a failure.
            children.AddRange(await BoundedFanOut.RunAsync(
                snapshot.Length, BoundedFanOut.DefaultWidth,
                async i => await grainFactory.GetGrain<IBPlusInternalGrain>(snapshot[i].ChildId)
                    .GetTopologyAsync(depthLimit - 1)));
        }
        else
        {
            foreach (var childEntry in childEntries)
            {
                var childId = childEntry.ChildId;
                state.State.ChildDigests.TryGetValue(childId, out var snap);
                children.Add(state.State.ChildrenAreLeaves
                    ? LeafSummaryNode(childId, snap)
                    : InternalSummaryNode(childId, snap));
            }
        }

        return new ShardTopologyNode
        {
            NodeId = context.GrainId.ToString(),
            IsLeaf = false,
            SubtreeDepth = depth,
            LowKeyInclusive = low,
            HighKeyExclusive = high,
            EntryCount = entryCount,
            LiveCount = live,
            TombstoneCount = tombstones,
            ChildFanout = childFanout,
            Children = children,
        };
    }

    private static ShardTopologyNode LeafSummaryNode(GrainId childId, ChildDigestSnapshot snap)
        => new()
        {
            NodeId = childId.ToString(),
            IsLeaf = true,
            SubtreeDepth = snap.SubtreeDepth == 0 ? 1 : snap.SubtreeDepth,
            LowKeyInclusive = snap.LowKeyInclusive,
            HighKeyExclusive = snap.HighKeyExclusive,
            EntryCount = snap.EntryCount,
            LiveCount = snap.LiveCount,
            TombstoneCount = snap.TombstoneCount,
            ChildFanout = 0,
        };

    private static ShardTopologyNode InternalSummaryNode(GrainId childId, ChildDigestSnapshot snap)
        => new()
        {
            NodeId = childId.ToString(),
            IsLeaf = false,
            SubtreeDepth = snap.SubtreeDepth,
            LowKeyInclusive = snap.LowKeyInclusive,
            HighKeyExclusive = snap.HighKeyExclusive,
            EntryCount = snap.EntryCount,
            LiveCount = snap.LiveCount,
            TombstoneCount = snap.TombstoneCount,
            ChildFanout = snap.ChildFanout,
            ChildrenTruncated = snap.ChildFanout > 0,
        };

    /// <summary>
    /// Snapshots this node's current subtree aggregates and forwards them
    /// to <paramref name="parentId"/>'s <see cref="OnChildDigestPublishedAsync"/>
    /// hook. The published <see cref="ChildDigestSnapshot.Hash"/> is a
    /// fresh copy of <c>SubtreeProjectionHash</c> so subsequent XOR
    /// updates on this activation do not retroactively mutate the bytes
    /// the parent's table has captured.
    /// <para>
    /// The upward publish is a cross-grain RPC that recurses up the
    /// internal-node chain toward the shard root. It runs only from
    /// <see cref="FlushUpwardPublishAsync"/>, never while this activation holds
    /// its <c>_splitGate</c> (issue #3523). A parent that is itself
    /// mid-mutation can still leave the await neither completing nor faulting,
    /// so the await is bounded by <see cref="LatticeOptions.DigestPublishTimeout"/>:
    /// on a park the publish is abandoned (its eventual completion is harmlessly
    /// unobserved) and the flush faults with a <see cref="TimeoutException"/>. The digest is
    /// staleness-tolerant - the pending flag survives the fault and the next
    /// mutation re-drives convergence - and the abandoned publish never partially
    /// applied at the parent, so the exact-count invariant is preserved.
    /// When the timeout is <see cref="Timeout.InfiniteTimeSpan"/> the call
    /// is awaited unbounded, restoring the historical behaviour.
    /// </para>
    /// </summary>
    private async Task PublishUpwardAsync(GrainId parentId)
    {
        EnsureSubtreeHashInitialized();
        var parent = grainFactory.GetGrain<IBPlusInternalGrain>(parentId);
        var options = await GetOptionsAsync();
        var content = BuildOwnSubtreeContent();

        // Issue #5851 (O3c-1). A fold that left this node's own content unchanged - every
        // field but the sequence - owes the parent nothing it does not already hold: the
        // parent folded exactly this content from the last publish it accepted. During a
        // catch-up replay most child publishes are checkpoint advances below this node's
        // maximum, so without this each one cascaded to the root. Suppression is bounded
        // by MaterialiserCheckpointInterval, the interval that already bounds how stale a
        // leaf's persisted checkpoint may be: an unchanged publish is re-sent once per
        // interval, which repairs one the parent parked and then lost. A zero interval
        // never suppresses. Pulls (GetChildDigestSnapshotAsync) always read current state.
        if (_lastUpwardPublishParent == parentId
            && content.Equals(_lastUpwardPublishContent)
            && options.MaterialiserCheckpointInterval > TimeSpan.Zero
            && System.Diagnostics.Stopwatch.GetElapsedTime(_lastUpwardPublishTimestamp) < options.MaterialiserCheckpointInterval)
        {
            return;
        }

        _lastUpwardPublishParent = null;
        var snapshot = content with { PublishSequence = NextDigestPublishSequence() };
        await SendUpwardPublishAsync(parent, parentId, snapshot, options.DigestPublishTimeout);

        // A re-link to this same parent can clear the cache while this send is in flight,
        // and the parent may drop this node's row in between; this then re-caches content
        // the parent no longer holds. Benign: the digest is observability only, and the
        // next unchanged publish is re-sent once the interval elapses (review N2).
        _lastUpwardPublishParent = parentId;
        _lastUpwardPublishContent = content;
        _lastUpwardPublishTimestamp = System.Diagnostics.Stopwatch.GetTimestamp();
    }

    /// <summary>
    /// The cross-grain half of <see cref="PublishUpwardAsync"/>: sends
    /// <paramref name="snapshot"/>, bounded by <paramref name="timeout"/>.
    /// </summary>
    private async Task SendUpwardPublishAsync(
        IBPlusInternalGrain parent, GrainId parentId, ChildDigestSnapshot snapshot, TimeSpan timeout)
    {
        if (timeout == Timeout.InfiniteTimeSpan)
        {
            await parent.OnChildDigestPublishedAsync(context.GrainId, snapshot);
            return;
        }

        // Recycle a single per-activation deadline source rather than allocating
        // a CancellationTokenSource(timeout) - and arming a fresh one-shot timer -
        // on every publish. Safe because FlushUpwardPublishAsync admits one
        // flush in flight per activation. On the non-fired path TryReset() unschedules
        // the timer and returns the source to the pool; on the fired (timeout)
        // path the source can no longer be reset, so it is dropped and a fresh
        // one is created next publish.
        var deadline = _publishDeadline ??= new CancellationTokenSource();
        deadline.CancelAfter(timeout);
        try
        {
            await parent.OnChildDigestPublishedAsync(context.GrainId, snapshot)
                .WaitAsync(deadline.Token);
        }
        catch (OperationCanceledException oce) when (deadline.IsCancellationRequested)
        {
            deadline.Dispose();
            _publishDeadline = null;
            LatticeMetrics.DigestPublishTimeouts.Add(
                1, new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                LatticeTenantLabel.ForTree(state.State.TreeId ?? string.Empty));
            throw new TimeoutException(
                $"Internal-node digest publish from '{context.GrainId}' of tree "
                + $"'{state.State.TreeId ?? "<unknown>"}' to parent '{parentId}' exceeded the "
                + $"{timeout} publish deadline ({nameof(LatticeOptions.DigestPublishTimeout)}); the "
                + "parent is likely mid-mutation. The publish is abandoned and the split gate "
                + "released; the next mutation's digest publish re-drives convergence.", oce);
        }

        // Non-fired publish: disarm the timer and recycle the source. If the
        // timer fired in the race window after the await resumed successfully,
        // TryReset() fails and we drop the source (the publish still landed, so
        // no false timeout is reported).
        if (!deadline.TryReset())
        {
            deadline.Dispose();
            _publishDeadline = null;
        }
    }

    /// <summary>
    /// Computes the public-shape digest from the persisted subtree
    /// aggregates. The shape mirrors <see cref="BPlusLeafGrain.GetProjectionDigestAsync"/>:
    /// XxHash128 of <c>(SubtreeProjectionHash || EntryCount || CheckpointOffset)</c>.
    /// Two silos at the same applied-prefix observe byte-identical output.
    /// </summary>
    private LeafProjectionDigest ComputePublishedDigest()
    {
        var hasher = new XxHash128();
        Span<byte> scratch = stackalloc byte[8];

        hasher.Append(state.State.SubtreeProjectionHash!);
        BinaryPrimitives.WriteInt64LittleEndian(scratch, state.State.SubtreeEntryCount);
        hasher.Append(scratch[..8]);
        BinaryPrimitives.WriteInt64LittleEndian(scratch, state.State.SubtreeHighestCheckpointOffset);
        hasher.Append(scratch[..8]);

        return new LeafProjectionDigest
        {
            Hash = hasher.GetHashAndReset(),
            EntryCount = state.State.SubtreeEntryCount,
            CheckpointOffset = state.State.SubtreeHighestCheckpointOffset,
            Version = LeafProjectionDigest.CurrentVersion,
        };
    }

    /// <summary>
    /// Lazily initialises <c>SubtreeProjectionHash</c> to a 16-byte zero
    /// buffer on first use (or backfills if persisted state pre-dates
    /// this slot). Treats a missing buffer as zeros so the XOR algebra
    /// applies uniformly across legacy and fresh state shapes.
    /// </summary>
    private void EnsureSubtreeHashInitialized()
    {
        if (state.State.SubtreeProjectionHash is null
            || state.State.SubtreeProjectionHash.Length != SubtreeHashSize)
        {
            state.State.SubtreeProjectionHash = new byte[SubtreeHashSize];
        }
    }
}
