using System.Globalization;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

// Saga prepare/commit-broadcast terminal-mark primitive.
//
// AppendTxTerminalAsync is the single linearization point for an
// atomic-write saga on a given shard. The saga coordinator (the
// AtomicWriteGrain) calls this exactly once per touched shard after
// every prepare-phase per-key write has routed through the leaf.
//
// Two delivery channels carry the terminal mark, in this order:
//
//   1. WAL append via ICommitLogWriter - the terminal mutation is
//      stamped with Kind=TxCommit/TxAbort and Key=ShardIndex.ToString()
//      and dispatched to the writer adapter, which maps the stamped
//      shard index to a WAL partition (typically by modulo against the
//      configured partition count). When the shard count exceeds the
//      partition count multiple shards collapse to the same partition;
//      receivers dedupe by transaction id, so the apply path is
//      idempotent under repeated terminals from different shards.
//      This is the durability boundary: crash recovery on any leaf in
//      this shard replays the prepare writes and the terminal mark
//      from the same WAL, and the leaf's ILeafProjection.Apply switch
//      flips the per-leaf pending-tx bucket exactly as it would have
//      flipped on the foreground RPC.
//   2. Foreground RPC fan-out to the saga's affected leaves -
//      best-effort immediate visibility for live leaves so a continuous
//      reader observes the post-saga state without waiting for a
//      replay-coordinator pull. The fan-out targets the precise subset
//      of leaves that received a prepare-phase write under this saga
//      on this shard (see ShardRootGrain.TxAffectedLeaves), avoiding
//      the activation-pressure spike that would result from waking
//      every leaf in the chain. Each leaf's ApplyTxTerminalAsync is
//      idempotent: leaves that hold a bucket either flip it into the
//      visible projection (committed=true) or drop it (committed=false);
//      the per-leaf _recentlyTerminal HashSet dedups a terminal that
//      arrives via both channels (RPC then WAL replay, or vice versa).
//      When the per-saga affected-leaves map is missing - the
//      shard-root deactivated between prepare and terminal, or the
//      call arrived via a path that bypasses the routing layer - the
//      code falls back to walking the full chain so correctness is
//      preserved at the cost of the broader fan-out.
//
// Shadow-forwarding integration: when this shard is in Draining /
// Drained the terminal-mark call is mirrored in parallel to the
// destination shard via ForwardShadowAsync. The destination's
// AppendTxTerminalAsync runs its own WAL append + RPC fan-out on
// the destination shard's WAL partition.
//
// Replication interaction: the WAL append flows through the standard
// replogship path so receiver clusters observe the terminal mutation
// on their local WAL too. Cross-cluster atomic visibility relies on
// the terminal-HLC ordering invariant established below: the terminal
// is stamped with an HLC strictly greater than every prepare's stamp
// on this shard's chain (Tick over the affected-leaf clock maximum,
// sampled separately or during a stable fallback chain walk).
// Untouched leaves contribute no prepare for this saga, so their
// clocks are irrelevant to the invariant. Consumers that merge WAL
// partitions by HLC rely on it to sort a terminal after the prepares it
// resolves - without which a Zero-stamped terminal would always
// sort ahead of non-Zero prepares and flush an empty pending bucket.
// It is not by itself an ordering guarantee across partitions: leaf
// clocks are independent, so an unrelated higher-HLC entry can sit ahead
// of a prepare in its partition. The replication shipper therefore holds
// each terminal until every prepare of its saga is acknowledged by the
// peer (ReplicationShipperGrain.TerminalHold.cs, issue #4480).
internal sealed partial class ShardRootGrain
{
    private bool _commitLogWriterResolved;
    private ICommitLogWriter? _commitLogWriter;

    /// <summary>
    /// Lazily resolves the commit-log writer from the activation's
    /// service provider. Returns <see langword="null"/> when no adapter
    /// has been registered (the single-node / unit-test path) - in
    /// that case the saga relies entirely on the foreground RPC
    /// fan-out for terminal delivery and there is no replay-coordinator
    /// recovery path to seed.
    /// </summary>
    private ICommitLogWriter? ResolveCommitLogWriter()
    {
        if (_commitLogWriterResolved)
            return _commitLogWriter;

        _commitLogWriterResolved = true;
        _commitLogWriter = context.ActivationServices?.GetService<ICommitLogWriter>();
        return _commitLogWriter;
    }

    private bool _terminalAppendFenceResolved;
    private CoordinatorTerminalAppendFence? _terminalAppendFence;

    /// <summary>
    /// This activation's coordinator-terminal append fence (epic #5605, member 2), or
    /// <see langword="null"/> when the silo provides no fence gate.
    /// </summary>
    private CoordinatorTerminalAppendFence? ResolveTerminalAppendFence()
    {
        if (!_terminalAppendFenceResolved)
        {
            _terminalAppendFence = CoordinatorTerminalAppendFence.Resolve(context.ActivationServices);
            _terminalAppendFenceResolved = true;
        }

        return _terminalAppendFence;
    }

    /// <inheritdoc />
    public async Task<WalRecord?> AppendTxTerminalAsync(
        Guid transactionId,
        bool committed,
        IReadOnlyDictionary<string, byte[]>? committedValues = null,
        CancellationToken cancellationToken = default,
        bool inlineWalAppend = true)
    {
        // Pre-flight: refuse a routed terminal if this shard is rejecting (mid
        // Rejecting phase of a tree-rewrite) so the caller can catch
        // StaleTreeRoutingException and retry against the destination tree's
        // shard; a saga terminal addressed to this copy directly is taken and
        // mirrored (see PrepareForTerminalAsync). PrepareForOperationAsync
        // additionally runs EnsureRootAsync, which is load-bearing for the
        // cross-migration backstop path: when the retroactive prepared-mutation
        // sweep migrates a saga's prepared mutations to a freshly-activated
        // destination shard whose RootNodeId is still null, a terminal arriving
        // with committedValues must initialize the destination's tree before
        // BroadcastTerminalToLeavesAsync runs, or the per-leaf RootNodeId-is-null
        // guard there silently drops every backstop write and the sweep's
        // prepared entries become orphans in _pendingTx - which surface as
        // pre-saga reads once the saga's decision is forgotten by
        // ITxRegistryGrain.
        //
        // A shard an online consolidation retired holds no leaves, so it has no
        // prepared state to resolve, and the survivor that absorbed its slots is
        // already in the terminal's shard closure through the moved-away
        // targets. Answer before PrepareForOperationAsync, whose retired gate
        // would otherwise refuse the terminal on every retry and fail the whole
        // broadcast - including the survivor's terminal it was batched with.
        if (state.State.IsRetired)
            return null;

        await PrepareForTerminalAsync();

        if (transactionId == Guid.Empty)
            return null;

        cancellationToken.ThrowIfCancellationRequested();

        // c2-xx instrumentation (next-step routing per the c2-xix
        // memo): record the per-shard wall-clock contribution to the
        // saga's broadcast phase. The c2-xvi/xvii saga-side
        // saga.broadcast.duration captures the saga's wall-clock
        // wait on the Task.WhenAll across ~32 shards; this histogram
        // surfaces the per-shard cost so the gap between per-shard
        // and per-leaf timing attributes the non-leaf overhead on
        // the shard (affected-leaves resolution, HLC compute, optional
        // WAL append, scheduler dispatch).
        var shardBroadcastStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        // c2-xxiii: hoisted out of the outer try so it can be returned
        // after the SagaBroadcastShardDuration finally records.
        WalRecord? pendingTerminal = null;
        try
        {
#if LATTICE_DIAG
        var diagTrackedCount = (_affectedLeavesByTx is not null && _affectedLeavesByTx.TryGetValue(transactionId, out var diagAff)) ? diagAff.Count : -1;
        DiagSink.Write($"[DIAG terminal-recv] gid={context.GrainId} shardIdx={ShardIndex} tx={transactionId} committed={committed} trackedAffectedCount={diagTrackedCount} committedValuesCount={committedValues?.Count ?? 0} committedKeys=[{(committedValues is null ? "<null>" : string.Join(",", committedValues.Keys))}]");
#endif

        // Step 1 (target resolution) - prefer the per-saga
        // affected-leaves set recorded during prepare-routed writes
        // (see ShardRootGrain.TxAffectedLeaves). When present, the
        // fan-out targets only the leaves that genuinely hold a
        // pending bucket for this saga, avoiding the activation
        // spike that would result from waking every leaf in the
        // chain. When absent (shard-root deactivated mid-saga, or
        // the routing layer was bypassed), fall back to the full
        // chain walk so correctness is preserved.
        //
        // The cross-migration LWW backstop (committedValues) is
        // applied in step 4 to a UNION of trackedAffected and the
        // set of leaves that own a saga key NOW - leaves outside
        // trackedAffected but holding a saga key are exactly the
        // Bug B exposure surface that the backstop is designed to
        // cover, so the fan-out must reach them too.
        // c2-xxi follow-up: per-stage sub-attribution. Each of the
        // four sub-spans (resolve, hlc, wal, fanout) is recorded on
        // SagaBroadcastShardStageDuration so the c2-xx-measured
        // ~143ms per-shard envelope can be split into its
        // constituents. Tags are constructed once per call (the
        // tree/shard pair is invariant for the activation's lifetime
        // but we still need fresh KeyValuePair instances per Record
        // call to avoid mutating shared structs).
        var stageTagTree = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId);
        var stageTagTenant = LatticeTenantLabel.ForTree(TreeId);
        var stageTagShard = new KeyValuePair<string, object?>(LatticeMetrics.TagShard, ShardIndex);

        var unnamed = committed ? await KeysOfMirroredBatchWithoutValuesAsync(transactionId, committedValues) : null;
        var resolveStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        var writer = ResolveCommitLogWriter();
        // Production dispatch brackets this terminal itself as one routing mutation.
        var sampleChainClocks = writer is not null
            && LatticeHlcOverrideContext.Current is null
            && _routingMutationsInFlight <= 1;
        HybridLogicalClock? chainMaxClock = null;
        long? chainEpoch = null;
        HashSet<GrainId>? trackedAffected;
        IReadOnlyList<IBPlusLeafGrain> hlcLeaves;
        try
        {
            trackedAffected = TryConsumeAffectedLeaves(transactionId);
            if (trackedAffected is { Count: > 0 })
            {
                var resolved = new List<IBPlusLeafGrain>(trackedAffected.Count);
                foreach (var id in trackedAffected)
                    resolved.Add(ResolveLeafGrain(id));
                hlcLeaves = resolved;
            }
            else
            {
                // Fallback path. The chain walk itself is sequential
                // (each step needs the previous leaf's next-sibling
                // pointer). A stable walk also samples the clocks, removing
                // the later per-leaf clock fan-out.
                var epoch = _routingEpoch;
                var chain = await CollectChainLeavesAsync(cancellationToken, sampleChainClocks);
                hlcLeaves = chain.Leaves;
                // Writes and other sagas' terminals can interleave with this one
                // (only split, fold and resize serial turns exclude it), so reuse
                // observations only from a stable routing epoch with no other
                // routing mutation in flight. A point write that splits a leaf
                // bumps the epoch through LinkSplitAsync.
                if (_routingEpoch == epoch && _routingMutationsInFlight <= 1)
                {
                    chainEpoch = epoch;
                    if (sampleChainClocks) chainMaxClock = chain.MaxClock;
                }
            }
        }
        finally
        {
            LatticeMetrics.SagaBroadcastShardStageDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(resolveStartTicks).TotalMilliseconds,
                new System.Diagnostics.TagList
                {
                    stageTagTree,
                    stageTagShard,
                    LatticeMetrics.StageResolveTag,
                    stageTagTenant,
                });
        }

        // Step 2 (terminal HLC) - reuse the stable walk's clocks, or fan out
        // GetClockAsync across the target subset, and Tick over the max so the resulting
        // terminal HLC is strictly greater than every prepare's HLC
        // stamped on this shard during this saga. Querying only the
        // affected leaves is sufficient because untouched leaves do
        // not stamp prepares for this saga and therefore cannot
        // contribute to the per-saga max. Load-bearing for
        // cross-cluster atomic visibility: receivers merge inbound
        // WAL records by HLC across partitions, so a Zero-stamped
        // terminal would always sort ahead of non-Zero prepares and
        // flush an empty pending bucket on too-early arrival.
        // Honours LatticeHlcOverrideContext.Current - when set (e.g.
        // a receiver-side relay stamping a source-cluster terminal
        // verbatim) the override wins so the receiver's local record
        // matches the authoring cluster's HLC bit-identically. Without a WAL
        // writer no terminal record consumes this stamp, so skip sampling.
        var hlcStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        HybridLogicalClock terminalHlc;
        try
        {
            terminalHlc = writer is null
                ? HybridLogicalClock.Zero
                : await ComputeTerminalHlcAsync(hlcLeaves, chainMaxClock);
        }
        finally
        {
            LatticeMetrics.SagaBroadcastShardStageDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(hlcStartTicks).TotalMilliseconds,
                new System.Diagnostics.TagList
                {
                    stageTagTree,
                    stageTagShard,
                    LatticeMetrics.StageHlcTag,
                    stageTagTenant,
                });
        }

        // Step 3 (durability) - append the terminal mark to this
        // shard's WAL partition before any in-memory delivery. The
        // adapter bypasses the FNV key-hash for TxCommit/TxAbort kinds
        // and routes by Key=ShardIndex.ToString(). When no replication
        // adapter is registered (single-node / unit-test path), the
        // writer resolves to null and the WAL append is skipped - the
        // RPC fan-out below remains the only delivery channel for
        // such configurations, which is sufficient because there is
        // no replay-coordinator recovery seam to seed.
        //
        // c2-xxiii lift: when inlineWalAppend is false the shard
        // builds the record but does NOT write it - the caller (the
        // saga coordinator) collects every touched-shard record and
        // dispatches them as one batched ICommitLogWriter.AppendManyAsync
        // call, collapsing N serialised single-entry partition
        // transactions into one per-partition batched transaction.
        // Durability is still saga-awaited; only the dispatcher
        // changes. The pre-stage timer still wraps the work even when
        // the actual AppendAsync is skipped, so the per-shard `wal`
        // histogram drops to ~0 on the saga path and rises only on
        // direct callers (cross-cluster replay, shadow-forward,
        // retroactive sweep) - exactly the attribution surface
        // c2-xxii established.
        if (writer is not null)
        {
            // A terminal stamped from an override (a replicated relay, a
            // shadow-forward, the retroactive sweep) can sit below the frontier a
            // touched leaf published by an empty release on the terminal's
            // partition. Hold those leaves' consumers durably BEFORE the record
            // can reach the WAL, inline or batched (issue #4641). A fresh
            // terminal is ticked past every touched leaf's clock, so needs none.
            if (LatticeHlcOverrideContext.Current is not null)
            {
                await RaiseTerminalOverrideHoldsAsync(hlcLeaves, cancellationToken);
            }

            var walStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                var terminal = new WalRecord
                {
                TreeId = TreeId,
                Op = committed ? MutationKind.TxCommit : MutationKind.TxAbort,
                Key = ShardIndex.ToString(CultureInfo.InvariantCulture),
                Timestamp = terminalHlc,
                OriginClusterId = LatticeOriginContext.Current,
                VectorClock = LatticeVectorClockContext.Current,
                TransactionId = transactionId,
                Category = LatticeMaintenanceContext.Current,
                // IsPrepared is false on terminals - the terminal IS
                // the resolution, not the prepare phase.
                IsPrepared = false,
                // Stamp the authoritative chain-shard index slot in
                // addition to the legacy mutation.Key encoding. The
                // writer continues to route by parsing mutation.Key
                // for back-compat with pre-Option A WAL records, but
                // every other consumer (the activation-time replay
                // filter on the receiving leaf, operator tooling, and
                // cross-cluster receivers) reads the typed slot.
                ShardIndex = ShardIndex,
                // Saga touched-shard count for receiver-side
                // cross-cluster all-or-nothing visibility gating.
                // Stamped from the ambient set by the saga
                // coordinator's MarkOneShardAsync. Defaults to 0 when
                // the ambient is unset - e.g. a unit-test driving
                // AppendTxTerminalAsync directly without going through
                // the saga, or a legacy in-flight path that pre-dates
                // this gate. A 0 falls back to the legacy "mark on
                // first terminal" semantics on the receiver, matching
                // pre-gate behaviour.
                AtomicShardCount = LatticeAtomicShardCountContext.Current ?? 0,
                // Cross-tree visibility-barrier metadata, stamped from the
                // ambient set by the cross-tree sub-saga's
                // BroadcastTerminalsAsync. Null on single-tree saga
                // terminals and every non-saga write, which the receiver
                // routes through the legacy single-tree per-shard gate.
                CrossTreeOperationId = LatticeCrossTreeTerminalContext.Current?.OperationId,
                CrossTreeParticipants = LatticeCrossTreeTerminalContext.Current?.Participants,
                TakesWholeValues = committed && DeclaredMergeMode() == LatticeMergeMode.LwwRegister,
                EndsAllKeys = committed && BPlusLeafGrain.SaysNoKeys(committedValues is { Count: 0 } ? null : committedValues),
            };

                if (inlineWalAppend)
                {
                    // Epic #5605, member 2: the coordinator-terminal class keeps the
                    // terminal out of the partition's unstamped watermark.
                    await CoordinatorTerminalAppendFence.AppendAsync(writer, terminal, ResolveTerminalAppendFence(), cancellationToken);
                }
                else
                {
                    pendingTerminal = terminal;
                }
            }
            finally
            {
                LatticeMetrics.SagaBroadcastShardStageDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(walStartTicks).TotalMilliseconds,
                    new System.Diagnostics.TagList
                    {
                        stageTagTree,
                        stageTagShard,
                        LatticeMetrics.StageWalTag,
                        stageTagTenant,
                    });
            }
        }

        // Step 4 (immediate visibility) - fan out the terminal mark
        // to the resolved target subset in parallel. Each leaf is
        // idempotent (the per-leaf _recentlyTerminal HashSet dedups
        // a terminal that arrives via both channels). The
        // shadow-forward call mirrors the entire AppendTxTerminalAsync
        // shape onto the destination shard, which independently
        // appends its own WAL terminal + fans out on its own chain.
        //
        // ForwardShadowAsync targets state.State.ShadowForward, i.e.
        // the resize / online-merge destination tree (a different
        // physical tree id, same shard index). Active only when this
        // shard is participating in a tree-wide rewrite. The
        // SAME-physical-tree split-forward channel is NOT driven from
        // here - the saga (AtomicWriteGrain.BroadcastTerminalsAsync)
        // and the cross-cluster replication apply path
        // (LatticeGrain.ApplyTxTerminalAsync) pre-resolve the
        // transitive closure of split destinations via
        // TerminalFanOutResolver.ResolveTransitiveAsync and fan the
        // terminal out flat (in parallel) across every shard in the
        // closure. That replaces the previous recursive
        // ForwardSplitTerminalAsync hop on the receiving shard, which
        // unbounded the RPC chain depth under cascading mid-saga
        // splits and tripped Orleans' default response timeout on
        // deep multi-hop reshard chains. The saga walks each shard's
        // GetSplitForwardTargetsAsync, BFS-expanding the seed set
        // until no new destinations are discovered, then fans every
        // shard in the closure in parallel - so cascading splits
        // collapse to a single-hop parallel fan-out at the saga
        // layer.
        var fanOutStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        var written = committed ? WrittenByMirroredBatch(committedValues) : null;
        var (forwarded, replaced) = committed ? await WithoutReplacedBeforeSwapAsync(transactionId, committedValues) : (committedValues, null);
        try
        {
            var leafFanOut = BroadcastTerminalToLeavesAsync(
                trackedAffected,
                chainEpoch == _routingEpoch && _routingMutationsInFlight <= 1 ? hlcLeaves : null,
                transactionId,
                committed,
                committedValues,
                cancellationToken);

            // The saga's original prepare stamps travel with the mirrored
            // terminal (issue #4522): the resize mirror ships every write to the
            // destination copy at this copy's own stamps and every prepare
            // carrying its own, so the destination is on this copy's clock
            // lineage and its backstop applies each key at its prepare stamp.
            // The end can have come with keys left out already: this shard has given a slot away before the swap, and the new owner's end goes on to the new tree as well.
            using var leftOut = LatticeTerminalReplacedContext.With(replaced is null ? LatticeTerminalReplacedContext.Current : [.. (LatticeTerminalReplacedContext.Current ?? []).Union(replaced)]);
            var shadowForward = ForwardShadowAsync(
                (transactionId, committed, forwarded, cancellationToken),
                static (target, state) => (Task)target.AppendTxTerminalAsync(
                    state.transactionId, state.committed, state.forwarded, state.cancellationToken),
                // Once the resize has swapped, the terminal also reaches every
                // shard of the resized copy a split of it has moved this shard's
                // slots to, so a bucket mirrored there is resolved; those shards
                // get no committed-values backstop (issue #4478).
                closureState: static state => (state.transactionId, state.committed, null, state.cancellationToken));

            await Task.WhenAll(leafFanOut, shadowForward);
            if (written is not null)
                await MirrorRowsNewerThanTheirBatchAsync(written);
            if (unnamed is not null)
            {
                await MirrorAppliedRowsAsync(unnamed, missing: MissingRow.Omit);
                _rowsOwedToCopy?.Remove(transactionId);
            }
        }
        finally
        {
            LatticeMetrics.SagaBroadcastShardStageDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(fanOutStartTicks).TotalMilliseconds,
                new System.Diagnostics.TagList
                {
                    stageTagTree,
                    stageTagShard,
                    LatticeMetrics.StageFanOutTag,
                    stageTagTenant,
                });
        }
        }
        finally
        {
            LatticeMetrics.SagaBroadcastShardDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(shardBroadcastStartTicks).TotalMilliseconds,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                new KeyValuePair<string, object?>(LatticeMetrics.TagShard, ShardIndex),
                LatticeTenantLabel.ForTree(TreeId));
        }

        return pendingTerminal;
    }

    /// <inheritdoc />
    public async Task<TxTerminalAnswer> AppendTxTerminalAsync(
        Guid transactionId,
        IReadOnlyDictionary<string, byte[]> committedValues,
        int virtualShardCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(committedValues);

        var isStored = !state.State.IsRetired;
        // Asked before the end is applied, since the row can stand on this batch's own value after it.
        var replacedBefore = isStored && (state.State.SplitInProgress is not null || state.State.MovedAwaySlots.Count > 0)
            && await GetSplitForwardSlotsAsync(SlotsOf(committedValues.Keys, virtualShardCount), virtualShardCount) is { SlotTargets: { } moving }
                ? await FindReplacedValuesAsync(committedValues, moving, virtualShardCount)
                : null;
        var terminal = await AppendTxTerminalAsync(
            transactionId, committed: true, committedValues, cancellationToken, inlineWalAppend: false);

        Dictionary<int, int>? slotTargets = null;
        if (state.State.SplitInProgress is not null || state.State.MovedAwaySlots.Count > 0)
        {
            var report = await GetSplitForwardSlotsAsync(SlotsOf(committedValues.Keys, virtualShardCount), virtualShardCount)
                ?? throw new InvalidOperationException(
                    $"Shard {MyShardIndex} of tree '{TreeId}' cannot say where the slots of a batch's keys went: its records do not count {virtualShardCount} virtual shards.");
            slotTargets = report.SlotTargets;
        }

        return new TxTerminalAnswer
        {
            Terminal = terminal,
            IsStored = isStored,
            SlotTargets = slotTargets,
            ReplacedKeys = slotTargets is null || state.State.IsRetired
                ? null
                : await FindReplacedKeysAsync(committedValues.Keys, slotTargets, virtualShardCount) is not { } replaced ? replacedBefore
                : [.. replaced.Union(replacedBefore ?? [])],
        };
    }

    private static int[] SlotsOf(IEnumerable<string> keys, int virtualShardCount) =>
        [.. keys.Select(key => ShardMap.GetVirtualSlot(key, virtualShardCount)).Distinct()];

    /// <summary>
    /// What a tree that is resized passes on of a batch that was prepared here, before the swap or after it: not the values that were written over or deleted here since. The new tree cannot tell, as a resize copies no
    /// deleted keys. It can have no more of the key than a later batch's change, and would put the older value under that. In a slot that has moved on there a value that comes back would be read from the log. It is told
    /// which keys are left out. Nor a change of a counter, set or map that a later batch's value or delete has removed here: the row is that value or delete, and does not name the change as open any more.
    /// </summary>
    private async Task<(IReadOnlyDictionary<string, byte[]>? Values, HashSet<string>? Replaced)> WithoutReplacedBeforeSwapAsync(Guid transactionId, IReadOnlyDictionary<string, byte[]>? values)
    {
        if (values is not { Count: > 0 } || !HasShadowTarget())
            return (values, null);
        HashSet<string> replaced = new(await FindReplacedValuesAsync(values, slotTargets: null, 0) ?? [], StringComparer.Ordinal);
        if (LatticeTerminalChangeContext.Current is { Count: > 0 } changes)
            replaced.UnionWith(await FindReplacedKeysAsync(values.Keys.Where(changes.ContainsKey), slotTargets: null, 0, row => row.OpenChanges is not { } open || open.Contains(transactionId)) ?? []);
        if (replaced.Count == 0)
            return (values, null);
        return (values.Where(value => !replaced.Contains(value.Key)).ToDictionary(StringComparer.Ordinal), replaced);
    }

    /// <summary>
    /// The keys that the batch deletes or writes as plain values, and that have been deleted or written here since it prepared them, also if a later change of a counter, set or map lies on that. Its end does nothing here
    /// then. Call before it is applied.
    /// </summary>
    private Task<List<string>?> FindReplacedValuesAsync(IReadOnlyDictionary<string, byte[]> values, Dictionary<int, int>? slotTargets, int virtualShardCount)
    {
        var changes = LatticeTerminalChangeContext.Current;
        // An end that is sent again finds the batch's own value here, which can have a newer stamp than its prepare.
        return FindReplacedKeysAsync(values.Keys.Where(key => changes?.ContainsKey(key) != true), slotTargets, virtualShardCount,
            row => row.Value is { } held && held.AsSpan().SequenceEqual(values[row.Key]), alsoUnderRows: true);
    }

    /// <summary>
    /// The keys in the slots of <paramref name="slotTargets"/>, or all if there are none, whose row here is newer than the batch's prepare.
    /// <para>
    /// Such a row is from before the freeze, so the receiver has it before it owns the key. That holds for the batch's
    /// own change as well only if the row replaced it. A live row of a CRDT key can have taken the change in after
    /// the rows were copied, and keeps its stamp then, so it is not reported, unless <paramref name="alsoUnderRows"/> asks what it stands on.
    /// </para>
    /// </summary>
    private async Task<List<string>?> FindReplacedKeysAsync(
        IEnumerable<string> keys, Dictionary<int, int>? slotTargets, int virtualShardCount, Predicate<LwwEntry>? isOwn = null, bool alsoUnderRows = false)
    {
        Dictionary<GrainId, List<string>>? byLeaf = null;
        foreach (var key in keys)
        {
            if (slotTargets?.ContainsKey(ShardMap.GetVirtualSlot(key, virtualShardCount)) == false
                || !LatticeOriginalPrepareStampContext.TryGetStamp(key, out _)
                || state.State.RootNodeId is not { } root)
            {
                continue;
            }

            var leaf = RootIsLeafTyped ? root : await TraverseToLeafAsync(key);
            byLeaf ??= [];
            if (!byLeaf.TryGetValue(leaf, out var own))
                byLeaf[leaf] = own = [];
            own.Add(key);
        }

        if (byLeaf is null)
            return null;

        List<string>? replaced = null;
        var declared = DeclaredMergeMode() ?? LatticeMergeMode.LwwRegister;
        foreach (var rows in await Task.WhenAll(byLeaf.Select(leaf => ResolveLeafGrain(leaf.Key).GetRawEntriesAsync(leaf.Value))))
        {
            foreach (var row in rows)
            {
                if (row is not { } found || !LatticeOriginalPrepareStampContext.TryGetStamp(found.Key, out var prepared))
                    continue;
                var isPlain = found.IsTombstone || (found.MergeMode ?? declared) == LatticeMergeMode.LwwRegister;
                if (isPlain ? found.Timestamp > prepared && isOwn?.Invoke(found) != true : alsoUnderRows && found.DeletedUpTo > prepared)
                    (replaced ??= []).Add(found.Key);
            }
        }

        return replaced;
    }

    /// <summary>
    /// Walks this shard's leaf chain and collects every leaf grain
    /// reference into a list. The chain walk itself is sequential
    /// (each step needs the previous leaf's next-sibling pointer), so
    /// the wall-clock cost is <c>chain-length x next-sibling RPC</c>.
    /// Optionally samples clocks through the existing combined clock/link
    /// call. Returns an empty list and Zero clock when no root or leftmost
    /// leaf exists.
    /// </summary>
    private async Task<(List<IBPlusLeafGrain> Leaves, HybridLogicalClock MaxClock)> CollectChainLeavesAsync(
        CancellationToken cancellationToken, bool sampleClocks = false)
    {
        var leaves = new List<IBPlusLeafGrain>();
        var maxClock = HybridLogicalClock.Zero;
        if (state.State.RootNodeId is null)
            return (leaves, maxClock);

        var leftmostId = await GetLeftmostLeafIdAsync();
        if (leftmostId is null)
            return (leaves, maxClock);

        // DELIBERATELY NOT WORK-BOUNDED (issues 1955, 1972). Do not apply
        // LeafWalkBudget here; the whole-chain result is load-bearing at both
        // call sites and a prefix is not a smaller correct answer, it is a
        // wrong one:
        //
        // 1. ComputeTerminalHlcAsync takes the MAX clock across the collected
        //    leaves and ticks once, which is what guarantees the terminal HLC
        //    sorts strictly above every prepare this shard stamped during the
        //    saga. A max over a prefix can sort BELOW a prepare on a leaf the
        //    walk never reached, and a too-early terminal flushes an empty
        //    pending bucket - the cross-cluster atomic-visibility failure the
        //    notes above ApplyTxTerminalAsync describe.
        // 2. The terminal broadcast fans ApplyTxTerminalAsync across the
        //    collected chain. Splitting that across turns, with the shard
        //    released in between, makes a saga terminally applied on some
        //    leaves and still pending on others - a torn saga becomes
        //    observable, which is exactly the atomicity the terminal exists
        //    to deliver.
        //
        // Terminal delivery uses this as a fallback when tracking is empty;
        // original-prepare stamp queries also need the exhaustive chain.
        // Bounded by observability instead.
        var walk = new AtomicLeafWalk(nameof(CollectChainLeavesAsync));
        var currentId = leftmostId.Value;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var leaf = ResolveLeafGrain(currentId);
            leaves.Add(leaf);
            walk.RecordLeafVisited();

            GrainId? next;
            if (sampleClocks)
            {
                // The combined call retains GetClockAsync's replay barrier.
                // Its caller discards the sample if a routing mutation overlaps.
                var page = await leaf.GetClockAndNextSiblingAsync();
                if (page.Clock > maxClock) maxClock = page.Clock;
                next = page.NextSibling;
            }
            else
            {
                next = await leaf.GetNextSiblingAsync();
            }
            if (next is null) break;
            currentId = next.Value;
        }

        walk.ReportIfSlow(logger, context.GrainId);
        return (leaves, maxClock);
    }

    /// <summary>
    /// The consumers this activation has already held for a carried-stamp
    /// terminal (issue #4641). A raise that landed protects its consumer for
    /// good - the hold stands until the store drops it for a real offset, which
    /// never goes back - so each is raised at most once per activation.
    /// </summary>
    private HashSet<string>? _terminalOverrideHolds;

    /// <summary>
    /// Durably raises an override hold for every leaf in <paramref name="leaves"/>
    /// on this shard's terminal partition (issue #4641), the partition the
    /// commit-log writer routes a terminal to (<c>ShardIndex % partitions</c>).
    /// Throws when a hold could not be made durable, so the terminal is not
    /// appended and the broadcast retries.
    /// </summary>
    private async Task RaiseTerminalOverrideHoldsAsync(
        IReadOnlyList<IBPlusLeafGrain> leaves,
        CancellationToken cancellationToken)
    {
        if (leaves.Count == 0
            || context.ActivationServices?.GetService<ILeafCursorReporter>() is not { } reporter)
        {
            return;
        }

        var options = await GetOptionsAsync();
        var partitionCount = Math.Max(1, options.WalPartitions);
        var partition = ShardIndex % partitionCount;
        var held = _terminalOverrideHolds ??= new HashSet<string>(StringComparer.Ordinal);
        List<string>? needed = null;
        for (var i = 0; i < leaves.Count; i++)
        {
            var consumerId = BPlusLeafGrain.MaterialiserConsumerIdFor(
                TreeId, leaves[i].GetGrainId(), partition, partitionCount);
            if (!held.Contains(consumerId))
            {
                (needed ??= new List<string>()).Add(consumerId);
            }
        }

        if (needed is null)
        {
            return;
        }

        await reporter.RaiseOverrideHoldsAsync(TreeId, needed, cancellationToken);
        held.UnionWith(needed);
    }

    /// <summary>
    /// Computes the terminal-mark HLC for this shard. When
    /// <see cref="LatticeHlcOverrideContext.Current"/> is set (the
    /// receiver-side relay path), the override is returned verbatim so
    /// the receiver's local WAL record matches the authoring cluster's
    /// HLC bit-identically. Otherwise ticks the supplied stable chain maximum,
    /// or fans out
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.GetClockAsync"/> across the chain in
    /// parallel, takes the max, and ticks once - guaranteeing the
    /// returned HLC is strictly greater than every prepare's stamp on
    /// this shard during the saga. Empty chains return
    /// <c>Tick(Zero)</c> so a non-Zero HLC always lands on the WAL even
    /// when the saga touches no leaves on this shard (e.g. a degenerate
    /// abort path on an empty tree).
    /// </summary>
    private static async Task<HybridLogicalClock> ComputeTerminalHlcAsync(
        IReadOnlyList<IBPlusLeafGrain> leaves, HybridLogicalClock? chainMaxClock = null)
    {
        var ovr = LatticeHlcOverrideContext.Current;
        if (ovr is { } sourceHlc)
            return sourceHlc;

        if (chainMaxClock is { } sampled)
            return HybridLogicalClock.Tick(sampled);

        if (leaves.Count == 0)
            return HybridLogicalClock.Tick(HybridLogicalClock.Zero);

        var clockTasks = new Task<HybridLogicalClock>[leaves.Count];
        for (var i = 0; i < leaves.Count; i++)
            clockTasks[i] = AwaitDiagnostics.Time(
                leaves[i].GetClockAsync(),
                "tx.terminal-hlc-leaf",
                AwaitDiagnostics.Enabled ? leaves[i].GetGrainId() : default,
                AwaitDiagnostics.Enabled ? $"leaves={leaves.Count}" : null);
        var clocks = await Task.WhenAll(clockTasks);

        var max = HybridLogicalClock.Zero;
        foreach (var c in clocks)
        {
            if (c > max)
                max = c;
        }

        return HybridLogicalClock.Tick(max);
    }

    /// <summary>
    /// Fans out the saga terminal mark to the union of (a) every leaf in
    /// <paramref name="trackedAffected"/> (the leaves that received a
    /// prepare-phase write under this saga on this shard) and (b) every
    /// leaf that currently owns a key in <paramref name="committedValues"/>
    /// (the set of saga keys this shard routes to NOW). Each targeted
    /// leaf receives ONLY its own per-key subset of the backstop dict -
    /// the shard root performs the per-key-to-leaf grouping via
    /// <see cref="TraverseToLeafAsync"/> so the leaf does not have to
    /// perform a range-ownership check. Each leaf invocation is
    /// idempotent (the per-leaf <c>_recentlyTerminal</c> HashSet dedups
    /// a terminal arriving via both the foreground RPC and the WAL
    /// replay channels). When both sources are empty, falls back to a
    /// chain walk so a saga that touched no keys on this shard (e.g. an
    /// abort whose prepare never reached us) still propagates the
    /// terminal - historic pre-backstop behaviour.
    /// </summary>
    private async Task BroadcastTerminalToLeavesAsync(
        HashSet<GrainId>? trackedAffected,
        IReadOnlyList<IBPlusLeafGrain>? fallbackChain,
        Guid transactionId,
        bool committed,
        IReadOnlyDictionary<string, byte[]>? committedValues,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        // Per-leaf target map. Key = leaf grain id. Value = the subset
        // of committedValues that routes to this leaf, or null when the
        // leaf is reached only via trackedAffected (the pre-backstop
        // pending-flip path).
        Dictionary<GrainId, Dictionary<string, byte[]>?>? leafTargets = null;

        // Each leaf is told of its own deletes only (issue #6990).
        var deletes = committed ? LatticeTerminalDeleteContext.Current : null;
        // A leaf that has none of the keys is told so: without any values it would take this for the whole end, and another part can still come. If the shard itself
        // gets none, it is the whole end.
        var nothing = BPlusLeafGrain.SaysNoKeys(committedValues is { Count: 0 } ? null : committedValues) ? null : BPlusLeafGrain.NoValues;
        Dictionary<GrainId, Dictionary<string, bool>>? leafDeletes = null;
        var changes = committed ? LatticeTerminalChangeContext.Current : null;

        if (trackedAffected is { Count: > 0 })
        {
            leafTargets = new Dictionary<GrainId, Dictionary<string, byte[]>?>(trackedAffected.Count);
            foreach (var id in trackedAffected)
                leafTargets[id] = null;
        }

        // Group committedValues by destination leaf via per-key
        // traversal. This is the same routing helper used by SetAsync,
        // so the resolved leaf is the authoritative current owner of
        // the key on this shard.
        if (committed && committedValues is { Count: > 0 })
        {
            leafTargets ??= new Dictionary<GrainId, Dictionary<string, byte[]>?>();

            // Per-leaf subset width. A single-leaf root routes the whole
            // payload to one bucket, which is an exact width. Otherwise the
            // leaves that took a prepare-phase write are the fan-out's own
            // measure of its width, and the shared floor/cap keeps a wide saga
            // from pre-allocating the whole payload per leaf. With neither
            // signal the width is genuinely unknown, so the subsets stay
            // unhinted rather than take a guess that over-allocates every one
            // of them.
            var subsetCapacity = RootIsLeafTyped
                ? committedValues.Count
                : trackedAffected is { Count: > 0 }
                    ? ShardFanout.BucketCapacity(committedValues.Count, trackedAffected.Count)
                    : 0;

            foreach (var kvp in committedValues)
            {
                if (state.State.RootNodeId is null)
                    continue;
                // Decided by node TYPE so a corrupt RootIsLeaf flag over an
                // internal root (issue 899) descends instead of blind-casting.
                var leafId = RootIsLeafTyped
                    ? state.State.RootNodeId!.Value
                    : await TraverseToLeafAsync(kvp.Key);
                // Deliberately a read probe plus a store on the miss rather
                // than a single ref-returning probe: in the steady state every
                // leaf is already present, and the add-capable probe measured
                // consistently slower there for no byte saving at all.
                if (!leafTargets.TryGetValue(leafId, out var bucket) || bucket is null)
                {
                    bucket = new Dictionary<string, byte[]>(subsetCapacity, StringComparer.Ordinal);
                    leafTargets[leafId] = bucket;
                }

                bucket[kvp.Key] = kvp.Value;
                if (deletes?.ContainsKey(kvp.Key) == true)
                    AddLeafDelete(ref leafDeletes, leafId, kvp.Key, hasPlaceholder: true);
            }
        }

        if (deletes is not null && state.State.RootNodeId is { } rootNodeId)
        {
            foreach (var (key, hasPlaceholder) in deletes)
            {
                if (hasPlaceholder || committedValues?.ContainsKey(key) == true)
                    continue;
                var leafId = RootIsLeafTyped ? rootNodeId : await TraverseToLeafAsync(key);
                (leafTargets ??= []).TryAdd(leafId, null);
                AddLeafDelete(ref leafDeletes, leafId, key, hasPlaceholder: false);
            }
        }

        // Also if they are all that the end speaks of: since the prepare a division may have taken such a key to a leaf that is not among these.
        if ((nothing is not null || leafTargets is not null) && state.State.RootNodeId is { } root)
        {
            foreach (var key in LatticeTerminalReplacedContext.Current ?? [])
                (leafTargets ??= []).TryAdd(RootIsLeafTyped ? root : await TraverseToLeafAsync(key), null);
        }

        if (leafTargets is null || leafTargets.Count == 0)
        {
            // Fallback path. Historic pre-backstop behaviour: walk the
            // chain so every leaf sees the terminal even when neither
            // the routing layer (trackedAffected) nor a backstop
            // payload (committedValues) was supplied. Empty chains are
            // a no-op.
            // Reuse only while routing stayed stable since the HLC/hold walk.
            // An interleaved write may split a leaf; that needs a fresh walk.
            var chain = fallbackChain ?? (await CollectChainLeavesAsync(cancellationToken)).Leaves;
            if (chain.Count == 0) return;
            var chainTasks = new Task[chain.Count];
            for (var i = 0; i < chain.Count; i++)
                chainTasks[i] = TimedApplyTxTerminalAsync(chain[i], transactionId, committed, nothing);
            await Task.WhenAll(chainTasks);
            return;
        }

        var pending = new Task[leafTargets.Count];
        var idx = 0;
        foreach (var kvp in leafTargets)
        {
            var leaf = ResolveLeafGrain(kvp.Key);
            IReadOnlyDictionary<string, byte[]>? subset = kvp.Value ?? nothing;
            using var deleteScope = deletes is null
                ? null
                : LatticeTerminalDeleteContext.With(leafDeletes?.GetValueOrDefault(kvp.Key));
            using var changeScope = changes is null
                ? null
                : LatticeTerminalChangeContext.With(subset?.Keys.Where(changes.ContainsKey)
                    .ToDictionary(static key => key, key => (changes[key], LatticeTerminalChangeContext.KindOf(key)), StringComparer.Ordinal));
            pending[idx++] = TimedApplyTxTerminalAsync(leaf, transactionId, committed, subset);
        }
        await Task.WhenAll(pending);

        // Issue #7143. Not when the delete is staged: a clean-up that comes by before the end finds nothing to remove yet, and
        // takes the mark away.
        foreach (var leafId in leafDeletes?.Keys ?? Enumerable.Empty<GrainId>())
            await MarkLeafDirtyAsync(leafId);
    }

    private static void AddLeafDelete(
        ref Dictionary<GrainId, Dictionary<string, bool>>? leafDeletes, GrainId leafId, string key, bool hasPlaceholder)
    {
        leafDeletes ??= [];
        if (!leafDeletes.TryGetValue(leafId, out var own))
            leafDeletes[leafId] = own = new Dictionary<string, bool>(StringComparer.Ordinal);
        own[key] = hasPlaceholder;
    }

    /// <summary>
    /// Wraps a single per-leaf <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.ApplyTxTerminalAsync"/>
    /// call with timing instrumentation: records the wall-clock
    /// duration on <see cref="LatticeMetrics.SagaBroadcastLeafDuration"/>
    /// tagged with the shard's tree and shard index. The
    /// <c>try/finally</c> ensures the observation fires even on the
    /// failure path; the caller's <see cref="Task.WhenAll(Task[])"/>
    /// still observes the original exception unchanged.
    /// </summary>
    private async Task TimedApplyTxTerminalAsync(
        IBPlusLeafGrain leaf,
        Guid transactionId,
        bool committed,
        IReadOnlyDictionary<string, byte[]>? subset)
    {
        var startTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            await WalFenceSeamRetry.RunAsync(
                () => leaf.ApplyTxTerminalAsync(transactionId, committed, subset),
                WalFenceSeamRetry.CallerShardRoot,
                TreeId);
        }
        finally
        {
            LatticeMetrics.SagaBroadcastLeafDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                new KeyValuePair<string, object?>(LatticeMetrics.TagShard, ShardIndex),
                LatticeTenantLabel.ForTree(TreeId));
        }
    }

    /// <inheritdoc />
    /// <remarks>
    /// Synchronous read of the persisted split state - no WAL append,
    /// no fan-out, no clock-tick. The shard root computes the union of
    /// (a) <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.SplitInProgress"/>.ShadowTargetShardIndex
    /// (when a split is in progress) and (b) every distinct value in
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/>, excluding this
    /// shard's own index. Used by
    /// <see cref="TerminalFanOutResolver.ResolveTransitiveAsync"/> as
    /// the per-shard BFS expansion step.
    /// <para>
    /// <b>Why both windows are required.</b> A saga whose prepare runs
    /// during <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.BeginShadowWrite"/> /
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Drain"/> / <see cref="ShardSplitPhase.Swap"/>
    /// shadow-forwards every prepared write to the destination shard,
    /// where the destination's leaf buckets the value into its own
    /// <c>_pendingTx[txid]</c>. If the saga's terminal broadcast then
    /// lands on this source shard *after* the split has progressed to
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Reject"/> - or after the split has
    /// fully completed and <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.SplitInProgress"/>
    /// has been cleared - the destination's pending bucket would be
    /// orphaned without an explicit terminal mark. Reporting every
    /// destination this shard has ever migrated slots to via
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/> lets the saga's
    /// flat fan-out reach all of them: each destination either
    /// flushes a real pending bucket into its visible projection
    /// (committed=true) or drops it (committed=false), and destinations
    /// that hold no pending bucket for this saga simply no-op via
    /// their per-leaf <c>_recentlyTerminal</c> dedup.
    /// </para>
    /// </remarks>
    public Task<List<int>> GetSplitForwardTargetsAsync() => Task.FromResult(SplitForwardTargets());

    /// <inheritdoc />
    public Task<SplitForwardReport?> GetSplitForwardSlotsAsync(int[] slots, int virtualShardCount)
    {
        ArgumentNullException.ThrowIfNull(slots);

        var sip = state.State.SplitInProgress;
        var moved = state.State.MovedAwaySlots;
        if ((sip is not null && sip.VirtualShardCount != virtualShardCount)
            || (moved.Count > 0 && state.State.MovedAwayVirtualShardCount != virtualShardCount))
        {
            return Task.FromResult<SplitForwardReport?>(null);
        }

        // The precedence of TryResolveSplitShadowTarget: the running migration first.
        Dictionary<int, int>? slotTargets = null;
        foreach (var slot in slots)
        {
            var target = sip is not null && sip.IsMovedSlot(slot)
                ? sip.ShadowTargetShardIndex
                : moved.TryGetValue(slot, out var newOwner) ? newOwner : MyShardIndex;
            if (target != MyShardIndex)
                (slotTargets ??= [])[slot] = target;
        }

        return Task.FromResult<SplitForwardReport?>(new SplitForwardReport
        {
            Targets = SplitForwardTargets(),
            SlotTargets = slotTargets,
        });
    }

    private List<int> SplitForwardTargets()
    {
        HashSet<int>? targets = null;

        var sip = state.State.SplitInProgress;
        if (sip is not null && sip.ShadowTargetShardIndex != MyShardIndex)
        {
            targets = new HashSet<int> { sip.ShadowTargetShardIndex };
        }

        var moved = state.State.MovedAwaySlots;
        if (moved.Count > 0)
        {
            foreach (var target in moved.Values)
            {
                if (target == MyShardIndex) continue;
                targets ??= new HashSet<int>();
                targets.Add(target);
            }
        }

        if (targets is null || targets.Count == 0)
            return [];

        var list = new List<int>(targets);
        list.Sort();
        return list;
    }

    /// <summary>The kind the logical tree declares, as its leaves have it, or <see langword="null"/>.</summary>
    private LatticeMergeMode? DeclaredMergeMode() => context.ActivationServices?.GetService<ILatticeMergeModeResolver>()?
        .Resolve(TreeDeletionGrain.ResizeLogicalTreeId(TreeId) ?? TreeId);
}
