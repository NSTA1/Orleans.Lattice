using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Producer-side typed CRDT delta-apply path for the leaf grain. The
/// public lattice surface routes per-key delta applies through this
/// seam so accessors (OrSet, PnCounter, etc.) can collapse the
/// historical read-merge-write round trip into a single grain call.
/// <para>
/// The apply folds the typed delta into the post-merge state and keeps
/// the observable read seam (<see cref="BPlusLeafGrain.GetAsync"/>)
/// returning the canonical post-merge bytes. It picks one of two paths
/// per apply:
/// </para>
/// <para>
/// <b>Eager path</b> (no streaming serialiser exists for the shape, or
/// an existing row's stamp dominates): serialise the post-merge state
/// once and re-use that array for the byte[] row and the
/// projection-digest fold, exactly as the historical path did. The
/// durable WAL record itself never carries the post-merge bytes - it is
/// delta-only (the encoder strips <see cref="WalRecord.Value"/> for this
/// record shape) - so the eager serialisation is load-bearing only for
/// the in-memory row and digest, not for the log.
/// </para>
/// <para>
/// <b>Deferred path</b> (a streaming serialiser is available and the new
/// stamp wins): the post-merge byte[] row is <b>not</b> materialised,
/// <i>even when a commit-log writer is present</i>. The typed shadow
/// (<see cref="LeafEntryCache.StoreTyped"/>) is authoritative for the
/// key; the projection-digest fold is fed from a reused streaming buffer
/// so the per-apply allocation is O(delta) instead of O(state); the
/// delta-only WAL record is still appended (it never needed the
/// post-merge bytes); and the canonical row bytes are produced lazily by
/// serialising the shadow at the first consumer (a GetAsync read,
/// snapshot/persist capture, split/projection, replication ship, observer
/// publish, or any row enumeration), all of which funnel through
/// <see cref="LeafEntryCache.TryGetRow"/> /
/// <see cref="LeafEntryCache.EnumerateRows"/> /
/// <see cref="LeafEntryCache.UnderlyingRows"/>. The streaming serialiser
/// and the lazy array serialiser are byte-identical, so a materialised
/// read matches the digest contribution already folded in. Because the
/// WAL record is delta-only, a cold-rebuild replay reconstructs the
/// post-fold state by folding the WAL delta into the prior visible state
/// (see <c>ApplySet</c>), so the deferred producer path leaves no state
/// row that replay needs to read back.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Process-wide fallback registry used when the grain activation
    /// has no DI-registered <see cref="CrdtShapeRegistry"/> (unit tests
    /// that construct the grain directly via the
    /// <see cref="IGrainContext"/> substitute). Hosts always resolve
    /// the DI-registered instance because
    /// <see cref="LatticeServiceCollectionExtensions.AddLattice"/>
    /// registers it unconditionally; this fallback only covers the
    /// global closed-shape modes because OR-Map requires per-tree generic
    /// registration that has no sensible default.
    /// </summary>
    private static readonly CrdtShapeRegistry FallbackCrdtShapeRegistry = new();

    private CrdtShapeRegistry? _resolvedCrdtShapeRegistry;

    /// <summary>
    /// Per-activation reusable buffer that the deferred CRDT-apply path streams
    /// the post-merge (and, on the steady-state hot path, the pre-merge) state
    /// serialisation into so the projection-digest fold consumes the bytes
    /// without allocating an O(state) <c>byte[]</c> row every apply. Reset via
    /// <see cref="System.Buffers.ArrayBufferWriter{T}.ResetWrittenCount"/>
    /// (which retains the backing array) between uses, so after warm-up the
    /// per-apply allocation stays flat in the post-merge state size.
    /// </summary>
    private System.Buffers.ArrayBufferWriter<byte>? _crdtSerializeBuffer;

    private CrdtShapeRegistry ResolveCrdtShapeRegistry() =>
        _resolvedCrdtShapeRegistry ??=
            context.ActivationServices.GetService<CrdtShapeRegistry>()
            ?? FallbackCrdtShapeRegistry;

    /// <summary>
    /// The tree id this leaf resolves its tree-declared CRDT configuration under:
    /// the logical tree a derived physical copy backs - a resize's copy, a
    /// bootstrap hold's held copy, a shadow-cutover restore's copy or a schema
    /// remediation's destination - read from the copy's registry entry
    /// (<c>DerivedFrom</c>) when the leaf's tree id was bound, else the bound id
    /// itself. A host registers an OR-Map shape (issue #5300) and declares a
    /// replicated merge mode (issue #5306) under the logical tree name, so
    /// resolving either under a copy's physical id found nothing: a shape lookup
    /// faulted, and a merge-mode lookup silently read last-writer-wins.
    /// </summary>
    /// <param name="boundTreeId">The tree id the leaf is bound to.</param>
    private string LogicalTreeId(string boundTreeId) =>
        _metricTreeId is { Length: > 0 } logicalTreeId ? logicalTreeId : boundTreeId;

    /// <summary>
    /// Joins a CRDT row a cross-shard migration imports into the row this leaf
    /// already holds for <paramref name="key"/> (issue #4613), or returns
    /// <see langword="false"/> when the key is not a live CRDT key on both sides,
    /// so the caller keeps its last-writer-wins handling. A split's destination
    /// takes the saga terminal's fold, a backstop or a direct apply at its own
    /// stamp, while the source keeps taking writes the destination does not
    /// mirror; the import that follows must keep both, which only a join does.
    /// <para>
    /// The key's mode is the one recorded when this leaf last folded or applied a
    /// CRDT write to it, else what the copy says (<paramref name="told"/>), else the tree's
    /// declared mode. The joined row is newer than both. If the copy says what had been deleted under
    /// it (<paramref name="knowsDeletes"/>), or says nothing at all, as from v10.6.0 (then that is set too, unless the tree declares its kind: <see cref="StandsForWhatIsOlder"/>), or if a batch is open that replaces both, it is as new as its newest part (<see cref="JoinedStamp"/>). It
    /// keeps the stored row's migration flag, origin and vector clock, and the
    /// later of the two expiries, as the CRDT apply path's expiry join does.
    /// </para>
    /// </summary>
    private bool TryJoinMigratedCrdtRow(
        string key,
        LwwValue<byte[]> existing,
        LwwValue<byte[]> incoming,
        LatticeMergeMode? told,
        bool knowsDeletes,
        out LwwValue<byte[]> joined,
        out LatticeMergeMode mode)
    {
        joined = default;
        mode = LatticeMergeMode.LwwRegister;
        if (existing.IsTombstone || incoming.IsTombstone || incoming.Value is not { Length: > 0 } incomingBytes)
            return false;

        var isKnownHere = IsCrdtRow(key);
        mode = Cache.GetMergeMode(key) is { } recorded && recorded != LatticeMergeMode.LwwRegister
            ? recorded
            : isKnownHere ? ResolveMergeMode() : told ?? LatticeMergeMode.LwwRegister;
        if (mode == LatticeMergeMode.LwwRegister)
            return false;

        byte[] both;
        if (isKnownHere)
            both = JoinCrdtStateIntoRow(key, mode, incomingBytes);
        else if (!TryJoinCrdtStateIntoRow(key, mode, incomingBytes, out both))
            return false;

        // An open change that was made on an expired row goes by that row's stamp: under a new one it would seem to be written after the change (HadExpired).
        var expiresAt = Math.Max(existing.ExpiresAtTicks, incoming.ExpiresAtTicks);
        var hasExpired = !MayBeReplicated && expiresAt != 0 && expiresAt <= state.State.Clock.WallClockTicks;
        HybridLogicalClock stamp;
        if (knowsDeletes || hasExpired || IsOlderThanOpenReplacement(key, existing.Timestamp > incoming.Timestamp ? existing.Timestamp : incoming.Timestamp))
        {
            stamp = JoinedStamp(existing, incoming, both);
        }
        else
        {
            stamp = state.State.Clock;
            if (existing.Timestamp > stamp) stamp = existing.Timestamp;
            if (incoming.Timestamp > stamp) stamp = incoming.Timestamp;
            stamp = HybridLogicalClock.Tick(stamp);
        }

        joined = LwwValue<byte[]>.Create(both, stamp) with
        {
            IsMigrated = existing.IsMigrated,
            ExpiresAtTicks = expiresAt,
            OriginClusterId = existing.OriginClusterId,
            VectorClock = existing.VectorClock,
        };
        return true;
    }

    /// <summary>
    /// Whether a batch is open that deletes the key or writes it as a plain value, and was prepared after <paramref name="stamp"/>. A row with a new time would
    /// lie above it, and keep all that it holds when the batch ends. Not in a tree that declares its kind (<see cref="MayBeReplicated"/>).
    /// </summary>
    private bool IsOlderThanOpenReplacement(string key, HybridLogicalClock stamp) =>
        !MayBeReplicated && OpenReplacementsOf(key)?.Exists(open => open.Prepared.Timestamp > stamp) == true;

    /// <summary>
    /// The stamp of two rows joined: that of the newer one if it holds everything, otherwise one step above it. Not a
    /// new time: a delete that is newer than both, and on its way here, would be older than the joined row (issue #7053).
    /// </summary>
    private static HybridLogicalClock JoinedStamp(in LwwValue<byte[]> held, in LwwValue<byte[]> copy, byte[] both)
    {
        var newer = copy.Timestamp > held.Timestamp ? copy : held;
        return both.AsSpan().SequenceEqual(newer.Value) ? newer.Timestamp : TreeShardConsolidationGrain.JustAbove(newer.Timestamp);
    }

    /// <summary>
    /// Resolves the tree id this leaf activation is bound to for a CRDT shape
    /// lookup, faulting with the typed
    /// <see cref="LatticeCrdtShapeNotRegisteredException"/> when the activation
    /// was never seeded with one.
    /// <para>
    /// <see cref="CrdtShapeRegistry.TryGet"/> rejects a null or empty tree id
    /// with <see cref="ArgumentException"/>, so coalescing an unset id to
    /// <see cref="string.Empty"/> and letting the registry decide raises an
    /// opaque "The value cannot be an empty string. (Parameter 'treeId')" that
    /// names neither the tree, the key, nor the grain - and makes the
    /// informative not-registered throw at the call site unreachable. Faulting
    /// here keeps the diagnostic actionable and keeps the failure on the same
    /// typed exception the API bindings already map to a client-side
    /// precondition error rather than an opaque server fault.
    /// </para>
    /// <para>
    /// The owning shard root attaches every leaf (<c>SetTreeIdAsync</c>) before
    /// routing writes to it, so an unseeded leaf on a CRDT path means the write
    /// raced or outlived that attach - for example a tree deleted and recovered
    /// underneath in-flight writes.
    /// </para>
    /// </summary>
    /// <param name="key">The key the CRDT write targets, echoed into the fault.</param>
    /// <param name="mode">The CRDT merge mode being resolved, echoed into the fault.</param>
    /// <param name="operation">Short description of the calling path, echoed into the fault.</param>
    private string RequireBoundTreeId(string key, LatticeMergeMode mode, string operation)
    {
        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId))
        {
            throw new LatticeCrdtShapeNotRegisteredException(
                "Leaf grain '"
                + context.GrainId
                + "' has no tree id bound, so no CrdtShape can be resolved for "
                + operation
                + " (key '"
                + key
                + "', mode '"
                + mode
                + "'). The leaf received a CRDT write before the owning shard root seeded it "
                + "with a tree id via SetTreeIdAsync; retry once the tree has finished attaching "
                + "(for example after a delete/recover cycle).",
                string.Empty);
        }
        return treeId;
    }

    private ILatticeMergeModeResolver? _resolvedMergeModeResolver;
    private bool _mergeModeResolverResolved;

    /// <summary>
    /// Resolves the declared <see cref="LatticeMergeMode"/> for this leaf's
    /// tree via the DI-registered <see cref="ILatticeMergeModeResolver"/>,
    /// falling back to <see cref="LatticeMergeMode.LwwRegister"/> when no
    /// resolver is registered (single-cluster hosts) or the tree is not
    /// replicated. Used by the prepared-commit path to record a CRDT-mode
    /// prepared write's merge mode in the pending-tx delta side-map so the
    /// terminal drain can fold its typed delta. The same resolver instance
    /// stamps <see cref="WalRecord.Mode"/> at WAL-write time, so the
    /// foreground commit and the activation-time replay derive an identical
    /// mode and reconstruct the side-map deterministically. Both resolve under
    /// the logical tree (issue #5306), so a derived physical copy of a
    /// replicated CRDT tree merges in the tree's declared mode.
    /// </summary>
    private LatticeMergeMode ResolveMergeMode() => DeclaredMergeMode() ?? LatticeMergeMode.LwwRegister;

    /// <summary>The same, and <see langword="null"/> if the tree declares none.</summary>
    private LatticeMergeMode? DeclaredMergeMode()
    {
        if (!_mergeModeResolverResolved)
        {
            _resolvedMergeModeResolver =
                context.ActivationServices.GetService<ILatticeMergeModeResolver>();
            _mergeModeResolverResolved = true;
        }
        return _resolvedMergeModeResolver?.Resolve(LogicalTreeId(state.State.TreeId ?? string.Empty));
    }

    /// <inheritdoc />
    public async Task<CrdtApplyResult> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes)
    {
        await AwaitReplayBarrierForWriteAsync();
        return await ApplyCrdtDeltaAsync(key, mode, deltaBytes, expiresAtTicks: 0);
    }

    /// <inheritdoc />
    public Task<CrdtApplyResult> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks) =>
        ApplyCrdtDeltaRoutedAsync(key, mode, deltaBytes, expiresAtTicks, WalRoutingStamp.Unstamped);

    /// <inheritdoc />
    public Task<CrdtApplyResult> ApplyCrdtDeltaStampedAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks, WalRoutingStamp routing) =>
        ApplyCrdtDeltaRoutedAsync(key, mode, deltaBytes, expiresAtTicks, StampedRouting(routing));

    private async Task<CrdtApplyResult> ApplyCrdtDeltaRoutedAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierForWriteAsync();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(deltaBytes);
        await ApplyDecidedDeletesBeforeAsync(key);
        SplitResult? recovered = null;
        while (true)
        {
            if (DeleteBeingLoggedOver(key) is { } delete)
            {
                await delete;
                continue;
            }

            if (!MayBeDecidedElsewhere(key))
                break;

            // The delta must be folded into the key's full state, so it goes to the leaf
            // that holds it (issue #6965). Folded here, once a division has moved the row,
            // it would start an empty state.
            EnsureInternalOrigin(LatticeOperation.CrdtApply);
            var (finished, decider) = await ResolveConditionalWriteLeafAsync(key);
            recovered = SplitResult.Combine(recovered, finished);
            if (decider is { } target)
            {
                var forwarded = await ForwardCrdtDeltaAsync(target, key, mode, deltaBytes, expiresAtTicks, routing);
                return forwarded with { Split = SplitResult.Combine(recovered, forwarded.Split) };
            }

            // A delete that began meanwhile is waited for; the key's leaf is then asked for again.
            if (DeleteBeingLoggedOver(key) is null)
                break;
        }

        try
        {
            var applied = await ApplyCrdtDeltaCoreAsync(key, mode, deltaBytes, expiresAtTicks, batch: null, routing);
            return recovered is null ? applied : applied with { Split = WithRecovered(recovered, applied.Split) };
        }
        catch (WalStampBelowFloorException refusal) when (AbsorbClockFloorRefusalAndRethrow(refusal))
        {
            // Issue #4586: unreachable - the filter merges the leaf clock past
            // the floor and lets the refusal propagate. The typed fold has
            // already touched the cached shadow, so the commit is not re-run here.
            throw;
        }
    }

    /// <summary>
    /// Applies one typed CRDT delta. Shared by the single-key entry point and
    /// the batched <see cref="ApplyCrdtDeltaManyAsync"/> path.
    /// <para>
    /// <paramref name="batch"/> selects which of them is running and is the
    /// only behavioural difference between the two. When it is
    /// <see langword="null"/> this is a single-key apply: the WAL record is
    /// appended immediately, the split predicate is evaluated, and the
    /// projection digest is published upward - exactly as before. When it is
    /// non-null the caller is batching, so the record is accumulated for one
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.ICommitLogWriter.AppendManyAsync"/>
    /// dispatch and the split check and digest publish are deferred to the end
    /// of the batch. Every other step - shape resolution, the typed fold, the
    /// HLC stamp, the eager/deferred row path, the expiry join, and both
    /// observer publications - is identical on both paths, so a batched apply
    /// is per-key indistinguishable from N single-key applies.
    /// </para>
    /// </summary>
    private async Task<CrdtApplyResult> ApplyCrdtDeltaCoreAsync(
        string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks, List<WalRecord>? batch, WalRoutingStamp routing)
    {
        EnsureInternalOrigin(LatticeOperation.CrdtApply);
        using var _mutationScope = EnterMutationScope();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(deltaBytes);
        if (mode == LatticeMergeMode.LwwRegister)
        {
            throw new ArgumentException(
                "ApplyCrdtDeltaAsync does not accept LatticeMergeMode.LwwRegister; "
                + "use SetAsync or SetIfVersionAsync for LWW writes.",
                nameof(mode));
        }

        var boundTreeId = RequireBoundTreeId(key, mode, "the typed CRDT delta apply");
        var treeId = LogicalTreeId(boundTreeId);
        WalRecord? crdtRecord = null;
        long crdtOffset = -1;
        var registry = ResolveCrdtShapeRegistry();
        var shape = registry.TryGet(treeId, mode);
        if (shape is null)
        {
            throw new LatticeCrdtShapeNotRegisteredException(
                "No CrdtShape is registered for tree '"
                + treeId
                + "' at mode '"
                + mode
                + "'. Register a shape via ISiloBuilder.AddOrMapShape<TKey, TValue>(treeName) "
                + "for OR-Map trees; closed-shape modes resolve through the global registry "
                + "fallback automatically.",
                treeId);
        }

        // step 1 (merge) - resolve the current typed state (shadow, cold
        // decode, or empty), then fold the typed delta. The typed shadow
        // short-circuits the existing-state decode on the consecutive-
        // mutations-to-the-same-key hot path: when a post-merge typed
        // instance is already in the cache (stored by the previous
        // ApplyCrdtDeltaAsync commit under the matching shape's state
        // type), re-use it instead of paying the DeserializeState pass.
        // The actual MergeDelta fold happens inside the path branch below
        // because the deferred path must first re-stream the pre-merge
        // state to fold the prior digest contribution out.
        //
        // Determinism: the durable delta may carry a self-describing version
        // envelope (the ingest/apply boundary stamps and, in strict-ingest,
        // upcasts it once). We strip that envelope here with a version-agnostic
        // strip to recover the raw typed-CRDT body the shape deserialises, but we
        // persist the *enveloped* deltaBytes verbatim in the WAL below. Every later
        // fold - a fresh apply, a cold WAL replay, or a snapshot-restore projection
        // fold - strips the same durable bytes to the same body, so the fold is
        // byte-identical across apply time and replay time and never upcasts at
        // fold time. Identity (deltaBytes itself) when no versioning is active.
        var foldDelta = StripDeltaForFold(deltaBytes);
        var typedDelta = shape.DeserializeDelta(foldDelta);
        var hasRow = Cache.TryPeekRow(key, out var existing, out var existingDeferred);
        if (hasRow && existing.ExpiresAtTicks != 0 && DropExpiredBelowOpenChange(key, existing, expiresAtTicks))
            hasRow = Cache.TryPeekRow(key, out existing, out existingDeferred);
        var hasExistingRow = hasRow
            && !existing.IsTombstone
            && (existingDeferred || existing.Value is { Length: > 0 });
        if (IsRemovedBeforeItCame(key, existing))
            return new CrdtApplyResult { Version = existing.Timestamp };

        // Per-entry (whole-key) expiry convergence: resolve the surviving
        // absolute expiry as a max-absolute-ticks join with 0 (durable) as
        // the semilattice bottom. This is a commutative / associative /
        // idempotent join (refresh-extends-life), so replicas converge on the
        // same expiry regardless of the order two TTL'd deltas arrive and
        // regardless of which write wins the row-level HLC merge below. It
        // deliberately differs from the LWW-TTL path, which resolves the whole
        // value (expiry included) last-writer-by-HLC via LwwValue.Merge: a
        // CRDT has no single winning write to carry the expiry (both deltas
        // fold into the state), so expiry needs its own independent join.
        // expiresAtTicks == 0 (a no-TTL CRDT write) leaves any existing expiry
        // unchanged (v1: refresh-only; reverting a TTL'd entry to durable is
        // out of scope).
        var existingExpiry = hasExistingRow ? existing.ExpiresAtTicks : 0L;
        using var changeOfExpiringRow = batch is null ? BeginChangeOfExpiringRow(key, existing) : default;
        var resolvedExpiry = Math.Max(existingExpiry, expiresAtTicks);
        object typedState;
        if (Cache.TryGetTyped<object>(key, out var shadowed))
        {
            // A live typed shadow is authoritative whenever present (and it is
            // always present for a deferred row, whose canonical bytes are
            // reproduced from it). Re-use it without touching the byte row.
            typedState = shadowed;
        }
        else if (hasExistingRow && !existingDeferred)
        {
            typedState = shape.DeserializeState(StripStateForFold(existing.Value!));
        }
        else if (hasExistingRow)
        {
            // Defensive: a deferred row with no live shadow should not occur
            // (defer always re-stores the shadow, and every shadow eviction
            // also clears the deferred marker), but if it does, materialise
            // the row and decode it so correctness never depends on the
            // invariant holding.
            Cache.TryGetRow(key, out existing);
            typedState = shape.DeserializeState(StripStateForFold(existing.Value!));
        }
        else
        {
            typedState = shape.CreateEmpty();
        }

        // step 2 (stamp) - advance the leaf HLC and publish the
        // Version[ReplicaId] advance for the cache filter, same shape
        // as CommitSetAsync.
        var stamp = AboveDeletes(key, AdvanceClockOrOverride());
        if (hasRow && existing.Timestamp >= stamp)
        {
            // The stamp is a peer's, an idempotency key's, or this leaf's clock runs behind
            // the one that wrote the row. The folded state holds the row's content and the
            // change, so it must win over the row, here and when the record is replayed. At
            // its own stamp it would lose and the change with it.
            // Another cluster's goes just above the row and not to now: a batch may have prepared a delete since, and when
            // it ends it has to be above what was there before it (issue #7131).
            stamp = IsMadeElsewhere(out _)
                ? TreeShardConsolidationGrain.JustAbove(existing.Timestamp)
                : HybridLogicalClock.Tick(HybridLogicalClock.Merge(state.State.Clock, existing.Timestamp));
            if (stamp > state.State.Clock)
                state.State.Clock = stamp;
        }

        PublishVersionAdvance(stamp);
        using var changeBeingLogged = batch is null ? BeginLoggingChange(key, stamp) : default;
        NotePlainValueUnder(key, existing);
        var buildsOnDelete = DeleteUnder(key, existing, stamp);

        // step 3 (path select) - the post-merge full-state re-serialisation is
        // only load-bearing for code that consumes the canonical byte[] row:
        // a GetAsync read, snapshot/persist capture, split/projection,
        // replication digest, and shadow eviction. The durable commit-log
        // record is delta-only (the encoder strips Value for this record
        // shape), so it never needs the post-merge bytes. When a streaming
        // serialiser is available and the new stamp dominates any existing row
        // (so the row-level LWW keeps the new value), defer the O(state) row
        // materialisation even when a commit-log writer is wired: feed the
        // digest fold from a reused streaming buffer, append the delta-only WAL
        // record, and store a placeholder row whose canonical bytes are
        // produced lazily at the first read / enumerate / snapshot seam. The
        // typed shadow is authoritative for the key until then; a cold-rebuild
        // replay reconstructs the post-fold state by folding the WAL delta
        // (see ApplySet), so the deferred path leaves no state row replay needs.
        // Otherwise take the eager path, which serialises once and re-uses that
        // array for the in-memory row and the digest (the WAL stays delta-only
        // on both paths).
        var writer = ResolveCommitLogWriter();
        var canDefer = shape.SerializeStateInto is not null
            && (!hasExistingRow || existing.Timestamp.CompareTo(stamp) < 0);

        LwwValue<byte[]> postMergeEntry;
        var deletedMeanwhile = false;
        if (!canDefer)
        {
            shape.MergeDelta(typedState, typedDelta);
            var postMergeBytes = shape.SerializeState(typedState);
            postMergeEntry = LwwValue<byte[]>.Create(postMergeBytes, stamp) with
            {
                OriginClusterId = LatticeOriginContext.Current,
                VectorClock = LatticeVectorClockContext.Current,
                ExpiresAtTicks = resolvedExpiry,
            };

            // step 4a (wal) - append a CRDT-flavoured Set whose Delta slot
            // carries the producer's typed delta bytes verbatim. The record is
            // delta-only: WalRecordBuilder.ForCrdtDelta leaves Value null and
            // the canonical encoder strips it on encode for CRDT modes, so the
            // wire and the in-memory record both stay delta-only. The eager
            // post-merge serialisation below feeds only the in-grain byte[] row
            // and the projection digest, not the log.
            if (writer is not null)
            {
                var record = WalRecordBuilder.ForCrdtDelta(
                    boundTreeId,
                    state.State.ShardIndex ?? 0,
                    key,
                    mode,
                    postMergeEntry,
                    deltaBytes) with { BuildsOnDelete = buildsOnDelete, KnowsDeletes = true };
                if (batch is null)
                {
                    crdtOffset = await AppendRoutedAsync(writer, record, routing);
                    NoteDeleteNamed(key, buildsOnDelete);
                    crdtRecord = record;
                }
                else
                {
                    batch.Add(record);
                }
            }

            if (batch is null && HasMovedRight(key, out var movedTo))
            {
                return await ForwardAppendedCrdtDeltaAsync(movedTo, key, mode, deltaBytes, expiresAtTicks, routing, crdtRecord, crdtOffset);
            }

            // step 5a (apply) - merge the post-merge state into the leaf
            // projection through the standard StoreEntry funnel so the
            // projection-digest XOR and per-key delivery sequence advance
            // exactly as they would for an LWW Set. StoreEntry's byte write
            // evicts any prior typed shadow for the key, so we re-store the
            // freshly merged typed instance immediately afterwards to keep
            // the shadow consistent with the row.
            NoteCopyUnder(key);
            if (batch is null && IsDeletedWhileLogged(key, postMergeEntry))
            {
                deletedMeanwhile = true;
            }
            else
            {
                if (batch is null && TakeWhatLandedMeanwhile(
                    key, shape, ref existing, ref existingDeferred, ref hasExistingRow, ref typedState, ref postMergeEntry))
                {
                    shape.MergeDelta(typedState, typedDelta);
                    postMergeEntry = postMergeEntry with { Value = shape.SerializeState(typedState) };
                }

                var over = OpenBatchesOver(key, postMergeEntry.Timestamp);
                StoreEntry(key, postMergeEntry);

                // StoreEntry LWW-merges by HLC, and the stamp above is always newer than
                // the row's, so the merged row is this one with its resolved expiry. This
                // only guards that the max-absolute-ticks join stays intact.
                ForceEntryExpiry(key, postMergeEntry.ExpiresAtTicks);
                Cache.StoreTyped(key, typedState);
                NoteChangeBeside(over, key, deltaBytes, mode, expiresAtTicks);
            }
        }
        else
        {
            // Deferred path. postMergeEntry carries the canonical metadata with
            // a null Value placeholder; the bytes are reproduced on demand from
            // the typed shadow.
            postMergeEntry = new LwwValue<byte[]>
            {
                Value = null,
                Timestamp = stamp,
                IsTombstone = false,
                OriginClusterId = LatticeOriginContext.Current,
                VectorClock = LatticeVectorClockContext.Current,
                ExpiresAtTicks = resolvedExpiry,
            };

            // step 4b (wal) - append the same delta-only CRDT Set the eager
            // path appends. The post-merge state is never serialised for this
            // record: WalRecordBuilder.ForCrdtDelta leaves Value null and the
            // canonical encoder strips it regardless, so the record carries the
            // typed delta bytes verbatim. A cold-rebuild replay folds those
            // bytes back into the prior visible state (see ApplySet), so the
            // null row placeholder this path stores is never read by replay.
            if (writer is not null)
            {
                var record = WalRecordBuilder.ForCrdtDelta(
                    boundTreeId,
                    state.State.ShardIndex ?? 0,
                    key,
                    mode,
                    postMergeEntry,
                    deltaBytes) with { BuildsOnDelete = buildsOnDelete, KnowsDeletes = true };
                if (batch is null)
                {
                    crdtOffset = await AppendRoutedAsync(writer, record, routing);
                    NoteDeleteNamed(key, buildsOnDelete);
                    crdtRecord = record;
                }
                else
                {
                    batch.Add(record);
                }
            }

            if (batch is null && HasMovedRight(key, out var movedTo))
            {
                return await ForwardAppendedCrdtDeltaAsync(movedTo, key, mode, deltaBytes, expiresAtTicks, routing, crdtRecord, crdtOffset);
            }

            NoteCopyUnder(key);
            var isDeleted = batch is null && IsDeletedWhileLogged(key, postMergeEntry);
            if (batch is null && !isDeleted)
            {
                TakeWhatLandedMeanwhile(
                    key, shape, ref existing, ref existingDeferred, ref hasExistingRow, ref typedState, ref postMergeEntry);
            }

            if (isDeleted)
            {
                deletedMeanwhile = true;
            }
            else
            {
                var buffer = _crdtSerializeBuffer ??= new System.Buffers.ArrayBufferWriter<byte>();
                var serializeInto = shape.SerializeStateInto!;
                var over = OpenBatchesOver(key, postMergeEntry.Timestamp);

                if (_maintainProjectionDigest)
                {
                    // Fold out what the row holds now, before the change is added to the shadow.
                    // A row that a division took while the change was being logged is not here:
                    // the change went to the row's new leaf above.
                    EnsureProjectionHashInitialized();
                    Span<byte> oldContribution = stackalloc byte[ProjectionHashSize];
                    var hasOld = Cache.TryPeekRow(key, out var replaced, out var replacedDeferred);
                    if (hasOld && replacedDeferred)
                    {
                        // The shadow is the row's content; stream it.
                        buffer.ResetWrittenCount();
                        serializeInto(typedState, buffer);
                        ComputeEntryContribution(key, in replaced, buffer.WrittenSpan, hasValue: true, oldContribution);
                    }
                    else if (hasOld)
                    {
                        ComputeEntryContribution(key, in replaced, oldContribution);
                    }

                    shape.MergeDelta(typedState, typedDelta);

                    buffer.ResetWrittenCount();
                    serializeInto(typedState, buffer);
                    var serializedLength = buffer.WrittenSpan.Length;
                    Span<byte> newContribution = stackalloc byte[ProjectionHashSize];
                    ComputeEntryContribution(key, in postMergeEntry, buffer.WrittenSpan, hasValue: true, newContribution);
                    XorFoldContributionDelta(oldContribution, hasOld, newContribution, hasNew: true);

                    StoreDeferredCrdtRow(key, in postMergeEntry, shape, typedState, serializedLength);
                }
                else
                {
                    // Digest maintenance disabled: no fold, but still record the
                    // serialised length for byte-accurate StateBytes accounting.
                    shape.MergeDelta(typedState, typedDelta);
                    buffer.ResetWrittenCount();
                    serializeInto(typedState, buffer);
                    StoreDeferredCrdtRow(key, in postMergeEntry, shape, typedState, buffer.WrittenSpan.Length);
                }

                // Mirror StoreEntry's per-key delivery-sequence advance so the
                // delivery cursor and replication ship path observe the apply.
                BumpDeliverySequenceFor(key);
                Cache.StoreTyped(key, typedState);
                NoteChangeBeside(over, key, deltaBytes, mode, expiresAtTicks);
            }
        }

        // The single-key append is applied on both paths (issue #5572).
        if (crdtRecord is { } appliedRecord)
        {
            MarkLiveAppendApplied(appliedRecord, crdtOffset);
        }

        // Record the per-key merge mode so a snapshot capture of this leaf's
        // committed cache labels the key with its true CRDT mode rather than the
        // coarse declared tree mode. Set after both StoreEntry/StoreTyped paths
        // because StoreEntry's byte-row write evicts any prior recorded mode.
        if (!deletedMeanwhile)
            Cache.SetMergeMode(key, mode);

        // step 4c (post-merge observer) - consult the registered merge observer
        // with the decoded inputs / result and the record's declared CRDT mode.
        // For a CRDT record AcceptTransformed is rejected (throws): mutating
        // canonical merged bytes would break WAL-replay determinism, since a
        // cold rebuild folds the durable delta into the prior visible state and
        // must reconstruct identical bytes. Accept / AcceptWithEvent are
        // non-mutating, so the return value is not stored here. Zero-cost when
        // inactive (cached flag): no observer call, and the deferred row is not
        // materialised on the default null-observer path. Cache.TryGetRow
        // materialises a deferred row on demand so the observer sees canonical
        // merged bytes.
        if (MergeObserverActive && !deletedMeanwhile)
        {
            var mergedBytes = Cache.TryGetRow(key, out var mergedRow) && mergedRow.Value is not null
                ? mergedRow.Value
                : postMergeEntry.Value ?? Array.Empty<byte>();
            byte[]? localInput = hasExistingRow && !existingDeferred ? existing.Value : null;
            await ApplyMergeObserverAsync(
                key, mode, localInput, null, mergedBytes, CancellationToken.None,
                incomingDeltaForVersion: deltaBytes);
        }

        var options = await GetOptionsAsync();
        SplitResult? splitResult = null;
        if (batch is null && IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes))
        {
            // Behind the gate every other division takes (issue #6965). Beside a division
            // another call was running, this used to resume that one or start a second.
            splitResult = await SplitIfNeededUnderGateAsync(options.MaxLeafKeys, options.MaxLeafBytes, ownMutationScopes: 1);
        }

        // step 5 (observer) - publish under a commit-log scope so a
        // replication-aware observer detects the source and avoids
        // re-appending its own input back into the WAL. Also wraps the
        // observer publish in a LatticeDeltaContext.With(deltaBytes)
        // scope so mutation observers see LatticeMutation.Delta
        // populated with the typed delta payload (same contract the
        // legacy accessor's CAS-loop path provided via its outer
        // LatticeDeltaContext scope). Cache.TryGetRow materialises a
        // deferred row on demand so observers always see canonical bytes.
        if (mutationObservers.HasObservers)
        {
            var published = Cache.TryGetRow(key, out var committed) ? committed : postMergeEntry;
            using (LatticeCommitLogContext.BeginScope())
            using (LatticeDeltaContext.With(deltaBytes))
            {
                await PublishSetAsync(key, published);
            }
        }

        // step 6 (digest) - propagate the projection-hash delta upward
        // so the chained subtree fold stays current. Deferred to the end of a
        // batch: the fold is cumulative, so one publish after every per-key
        // apply has landed carries the same result as N publishes.
        if (batch is null)
        {
            await PublishDigestUpwardAfterWriteAsync(splitResult);
        }

        return new CrdtApplyResult { Version = postMergeEntry.Timestamp, Split = splitResult };
    }

    /// <summary>
    /// Applies a batch of typed CRDT deltas in one grain call, collapsing the
    /// per-key WAL round-trip into a single
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.ICommitLogWriter.AppendManyAsync"/>
    /// dispatch, so an N-key batch pays one commit-log RPC instead of N.
    /// <para>
    /// Every key is applied through the same core the single-key path uses, so
    /// the typed fold, HLC stamp, expiry join, digest fold, and both observer
    /// publications are per-key identical. Only three things are hoisted out of
    /// the loop: the WAL append (one batched dispatch), the split predicate
    /// (evaluated once after every apply has landed, exactly as
    /// <c>CommitSetManyAsync</c> does), and the upward digest publish (the fold
    /// is cumulative, so one publish carries the same result as N).
    /// </para>
    /// <para>
    /// <b>Not atomic.</b> A partial failure leaves the batch half-applied, the
    /// same contract as <see cref="SetManyAsync"/>. Because every entry folds a
    /// CRDT delta, a re-applied batch converges rather than clobbering, so a
    /// caller retry is safe in a way the LWW batch's is not.
    /// </para>
    /// </summary>
    /// <param name="deltas">The key / typed-delta-bytes pairs to apply.</param>
    /// <param name="mode">
    /// The CRDT merge mode for the whole batch. A tree resolves exactly one CRDT
    /// shape (see <c>ILatticeMergeModeResolver.Resolve(treeId)</c>), so a batch
    /// carries one mode rather than one per entry - mixing shapes in a single
    /// tree converges locally but diverges at replication, so the API does not
    /// offer the footgun.
    /// </param>
    public Task<SplitResult?> ApplyCrdtDeltaManyAsync(
        List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode) =>
        ApplyCrdtDeltaManyCoreAsync(deltas, mode, WalRoutingStamp.Unstamped);

    /// <inheritdoc />
    public Task<SplitResult?> ApplyCrdtDeltaManyStampedAsync(
        List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode, WalRoutingStamp routing) =>
        ApplyCrdtDeltaManyCoreAsync(deltas, mode, StampedRouting(routing));

    private async Task<SplitResult?> ApplyCrdtDeltaManyCoreAsync(
        List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierAsync(refuseOnceWaitSpent: true);

        EnsureInternalOrigin(LatticeOperation.CrdtApply);
        ArgumentNullException.ThrowIfNull(deltas);
        if (MayHaveToActBeforeChange)
        {
            foreach (var (key, _) in deltas)
                await ApplyDecidedDeletesBeforeAsync(key);
        }

        SplitResult? splits = null;
        var pending = deltas;
        while (pending.Count > 0)
        {
            if (AnyMayBeDecidedElsewhere(pending))
            {
                var (recovered, local, forwarded) = await ForwardMovedCrdtDeltasAsync(pending, mode, routing);
                splits = SplitResult.Combine(splits, SplitResult.Combine(recovered, forwarded));
                pending = local;
                if (pending.Count == 0)
                {
                    break;
                }
            }

            await AwaitDeletesUnderAsync(pending);

            // A division or a delete can begin while the batch is being applied. The deltas of
            // the keys it reaches are handed back and go round again.
            var (split, deferred) = await ApplyCrdtDeltaManyLocalAsync(pending, mode, routing);
            splits = WithRecovered(splits, split);
            if (deferred is null)
            {
                break;
            }

            pending = deferred;
        }

        return splits;
    }

    private bool AnyMayBeDecidedElsewhere(List<KeyValuePair<string, byte[]>> deltas)
    {
        foreach (var (key, _) in deltas)
        {
            if (MayBeDecidedElsewhere(key))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Finishes any division in flight, sends each delta whose key this leaf no longer
    /// covers to the leaf that does, grouped by leaf, and returns the rest with every split
    /// to link.
    /// </summary>
    private async Task<(SplitResult? Recovered, List<KeyValuePair<string, byte[]>> Local, SplitResult? Forwarded)> ForwardMovedCrdtDeltasAsync(
        List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode, WalRoutingStamp routing)
    {
        var (recovered, _) = await ResolveConditionalWriteLeafAsync(deltas[0].Key);
        var local = new List<KeyValuePair<string, byte[]>>(deltas.Count);
        Dictionary<GrainId, List<KeyValuePair<string, byte[]>>>? moved = null;
        foreach (var delta in deltas)
        {
            if (!HasMovedRight(delta.Key, out var target))
            {
                local.Add(delta);
                continue;
            }

            moved ??= [];
            if (!moved.TryGetValue(target, out var bucket))
            {
                moved[target] = bucket = [];
            }

            bucket.Add(delta);
        }

        SplitResult? forwarded = null;
        if (moved is not null)
        {
            foreach (var (target, bucket) in moved)
            {
                var sibling = grainFactory.GetGrain<IBPlusLeafGrain>(target);
                forwarded = SplitResult.Combine(forwarded, SplitResult.Forward(await WalFenceSeamRetry.RunAsync(
                    () => ForwardedStampedOrPlainAsync(
                        target,
                        routing,
                        () => sibling.ApplyCrdtDeltaManyStampedAsync(bucket, mode, routing),
                        () => sibling.ApplyCrdtDeltaManyAsync(bucket, mode)),
                    WalFenceSeamRetry.CallerLeaf,
                    state.State.TreeId)));
            }
        }

        return (recovered, local, forwarded);
    }

    /// <summary>
    /// Whether <paramref name="key"/> now lies past this leaf's range or has gone with a division
    /// that is still running, and the leaf that has it. Asked again after an append, because a
    /// write admitted while a division was waiting for earlier ones is not waited for itself.
    /// </summary>
    private bool HasMovedRight(string key, out GrainId target)
    {
        target = default;
        return IsPastRange(key)
            ? TryResolveSpanForwardTarget(key, out target, out _)
            : HasLeftDuringDivision(key, out target);
    }

    /// <summary>
    /// Sends one typed delta to the leaf that holds the key's full state. The call can be
    /// repeated: every CRDT type absorbs a delta it already holds, so a retry here or by the
    /// caller changes nothing.
    /// </summary>
    private async Task<CrdtApplyResult> ForwardCrdtDeltaAsync(
        GrainId target, string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks, WalRoutingStamp routing)
    {
        var sibling = grainFactory.GetGrain<IBPlusLeafGrain>(target);
        var applied = await WalFenceSeamRetry.RunAsync(
            () => ForwardedStampedOrPlainAsync(
                target,
                routing,
                () => sibling.ApplyCrdtDeltaStampedAsync(key, mode, deltaBytes, expiresAtTicks, routing),
                () => sibling.ApplyCrdtDeltaAsync(key, mode, deltaBytes, expiresAtTicks)),
            WalFenceSeamRetry.CallerLeaf,
            state.State.TreeId);
        return applied with { Split = SplitResult.Forward(applied.Split) };
    }

    /// <summary>
    /// Forwards a delta that is already in this leaf's log, whose key left the leaf's range
    /// while it was being appended. The leaf that covers the key folds it and logs it as its
    /// own.
    /// </summary>
    private async Task<CrdtApplyResult> ForwardAppendedCrdtDeltaAsync(
        GrainId target,
        string key,
        LatticeMergeMode mode,
        byte[] deltaBytes,
        long expiresAtTicks,
        WalRoutingStamp routing,
        WalRecord? appended,
        long offset)
    {
        CrdtApplyResult forwarded;
        try
        {
            forwarded = await ForwardCrdtDeltaAsync(target, key, mode, deltaBytes, expiresAtTicks, routing);
        }
        catch (LatticeSaturatedException refused) when (refused.NothingApplied)
        {
            // Of the change itself that is no longer true: this leaf has logged it (issue #7015).
            throw refused.AfterPartOfTheWrite();
        }

        if (appended is { } record)
        {
            MarkLiveAppendApplied(record, offset);
        }

        return forwarded;
    }

    /// <summary>
    /// Applies the deltas this leaf covers. Returns the split it made, and the deltas it did
    /// not apply because a division or a delete began meanwhile, or <see langword="null"/>.
    /// </summary>
    private async Task<(SplitResult? Split, List<KeyValuePair<string, byte[]>>? Deferred)> ApplyCrdtDeltaManyLocalAsync(
        List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode, WalRoutingStamp routing)
    {
        using var _mutationScope = EnterMutationScope();
        List<KeyValuePair<string, byte[]>>? deferred = null;

        using var commitScope = EnterCommitScope();

        // Sized to the batch: one record per entry, appended once below. The
        // per-key core adds to this instead of dispatching its own append.
        //
        // Epic #5605 review N1: each delta is applied in memory before the batch's
        // one append. A refused append (a self-fence, or a stale routing generation)
        // keeps this activation serving, and its caller retries the same deltas on
        // the same leaf, so they are applied a second time before being appended.
        // That is safe only because a CRDT join is idempotent (docs/crdt): re-joining
        // a delta already in the state changes nothing, and the retry's append
        // carries the same joined value. A non-idempotent apply-before-append path
        // must not rely on these retries.
        var walEntries = new List<WalRecord>(deltas.Count);
        foreach (var delta in deltas)
        {
            // No await separates this check from the row lookup it protects.
            if (HasInterruptedSplit || HasMovedRight(delta.Key, out _) || DeleteBeingLoggedOver(delta.Key) is not null)
            {
                (deferred ??= []).Add(delta);
                continue;
            }

            await ApplyCrdtDeltaCoreAsync(delta.Key, mode, delta.Value, expiresAtTicks: 0, walEntries, routing);
        }

        if (walEntries.Count > 0)
        {
            var writer = ResolveCommitLogWriter();
            if (writer is not null)
            {
                // Passed straight through as IReadOnlyList<WalRecord>, which
                // is what AppendManyAsync actually takes and which
                // List<WalRecord> already implements. The previous shape
                // wrapped walEntries.ToArray() in an ArraySegment on the
                // stated grounds that "AppendManyAsync takes an ArraySegment"
                // - it does not, so that full-size copy of a ~160-byte struct
                // (tens of kilobytes on a wide batch) bought nothing. The
                // accompanying argument against a reusable WalRecord[] field
                // on the grain remains correct and unaffected: this grain
                // carries [AlwaysInterleave] methods, so a second turn can
                // interleave at any await inside the fill loop above and
                // would share such a field. The list is per-call state, so it
                // is safe; it is only the copy that was unnecessary.
                try
                {
                    // Every per-key apply landed before the batched append.
                    var crdtOffsets = await AppendManyRoutedAsync(writer, walEntries, routing);
                    MarkLiveAppendApplied(walEntries, crdtOffsets);
                    foreach (var record in walEntries)
                        NoteDeleteNamed(record.Key, record.BuildsOnDelete);
                }
                catch (WalStampBelowFloorException refusal) when (AbsorbClockFloorRefusalAndRethrow(refusal))
                {
                    // Issue #4586: unreachable - the filter merges the leaf clock
                    // past the floor so the caller's retry is admitted.
                    throw;
                }
            }
        }

        // One split check for the whole batch, after every per-key apply has
        // landed - the same shape CommitSetManyAsync uses, and it produces the
        // SplitResult the per-key loop would have produced for whichever entry
        // pushed the leaf over the bound.
        var options = await GetOptionsAsync();
        SplitResult? splitResult = null;
        if (IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes))
        {
            // Behind the gate every other division takes (issue #6965). Beside a division
            // another call was running, this used to resume that one or start a second.
            splitResult = await SplitIfNeededUnderGateAsync(options.MaxLeafKeys, options.MaxLeafBytes, ownMutationScopes: 1);
        }

        await PublishDigestUpwardAfterWriteAsync(splitResult);
        return (splitResult, deferred);
    }

    /// <summary>
    /// Another change of the key may have landed while this one was being logged (issue #7036). Two
    /// that overlap share one state only if it was in memory before, so this one is added to what
    /// the row holds now. Call once it is logged, with no await before it is stored.
    /// </summary>
    /// <returns>Whether the row had changed.</returns>
    private bool TakeWhatLandedMeanwhile(
        string key, CrdtShape shape, ref LwwValue<byte[]> existing, ref bool existingDeferred, ref bool hasExistingRow,
        ref object typedState, ref LwwValue<byte[]> change)
    {
        // Without a live row the key was deleted or a division took it: the state read before stands.
        if (Cache.TryPeekRow(key, out var row, out var deferred) && row.IsTombstone)
            NoteDeleteUnder(key, row.Timestamp);
        if (row.IsTombstone || row.Timestamp == default
            || !(deferred || row.Value is { Length: > 0 })
            || (hasExistingRow && row.Timestamp == existing.Timestamp))
            return false;

        if (!Cache.TryGetTyped<object>(key, out var current))
        {
            Cache.TryGetRow(key, out row);
            deferred = false;
            current = shape.DeserializeState(StripStateForFold(row.Value!));
        }

        (existing, existingDeferred, hasExistingRow, typedState) = (row, deferred, true, current);
        var stamp = change.Timestamp;
        if (row.Timestamp >= stamp)
        {
            // A cache that holds the row asks for newer ones only. A delete still being logged
            // has to stay above it, though, and then removes both changes.
            stamp = row.Timestamp;
            if (DeleteBeingLoggedOver(key) is null)
            {
                stamp = state.State.Clock = HybridLogicalClock.Tick(HybridLogicalClock.Merge(state.State.Clock, stamp));
                PublishVersionAdvance(stamp);
            }
        }

        change = change with { Timestamp = stamp, ExpiresAtTicks = Math.Max(change.ExpiresAtTicks, row.ExpiresAtTicks) };
        return true;
    }

    /// <summary>
    /// Stores a deferred CRDT post-merge row whose canonical bytes are
    /// reproduced lazily by serialising the captured typed shadow. The
    /// materialiser uses <see cref="CrdtShape.SerializeState"/> (the array
    /// serialiser), which is byte-identical to the streaming
    /// <see cref="CrdtShape.SerializeStateInto"/> used to feed the digest fold,
    /// so a later materialised read yields bytes whose digest contribution
    /// matches the one already folded in.
    /// </summary>
    private void StoreDeferredCrdtRow(
        string key,
        in LwwValue<byte[]> metadataRow,
        CrdtShape shape,
        object typedState,
        long serializedLength)
    {
        ForgetLateChange(key, isDeleted: false);
        _rowsBelowOpenDeletes?.Remove(key);
        NoteOlderMayBeUnderValues(key, metadataRow.Timestamp, metadataRow.OriginClusterId);
        Cache.StoreDeferredRow(
            key,
            in metadataRow,
            () => shape.SerializeState(typedState),
            serializedLength);
    }
}
