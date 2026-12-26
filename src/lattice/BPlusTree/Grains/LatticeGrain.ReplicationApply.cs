using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Apply-side seam used by <c>Orleans.Lattice.Replication</c>. Routes a
/// remote mutation to the owning shard with the source HLC and origin
/// cluster id preserved verbatim, so the persisted
/// <see cref="Orleans.Lattice.Primitives.LwwValue{T}"/> matches the authoring cluster's metadata
/// exactly.
/// </summary>
internal sealed partial class LatticeGrain
{
    private void StampReplicationObserverIdentity(string physicalTreeId)
    {
        // Replication fan-out bypasses the ordinary routing helpers. Stamp once
        // per batch, and leave the observer-free path's RequestContext untouched.
        if (HasMutationObservers)
        {
            StampRoutedIdentity(physicalTreeId);
        }
    }

    /// <summary>
    /// Issue #4593: refuses a replication apply that routed to a physical copy a
    /// coordinated restore has fenced against it - a restored copy still closed,
    /// or an open restored copy the apply was admitted before the restore's pause
    /// (its stamped <see cref="ReplicationAdmissionEpoch"/> is below the copy's
    /// minimum admission epoch, or it carries no stamp). Called on every routing
    /// resolution made under <see cref="ReplicationApplyScope"/>, including the
    /// cached fast path. An open copy's status is cached, because a copy only moves
    /// from closed to open and its epoch is fixed once open; a closed one is
    /// always re-read.
    /// <para>
    /// The check runs on every resolution, not once per apply, because a write
    /// whose first resolution reached the replaced copy is redirected by that
    /// copy's retained redirect and re-resolves onto the restored copy. That
    /// re-resolution is the check that refuses it.
    /// </para>
    /// </summary>
    private ValueTask<RoutingInfo> CheckCopyReceive(RoutingInfo routing)
    {
        if (_receiveOpenCopies is { } open && open.TryGetValue(routing.PhysicalTreeId, out var floor))
        {
            return AdmittedBelow(floor)
                ? ValueTask.FromException<RoutingInfo>(RefuseCopyReceive(routing.PhysicalTreeId, admittedBeforeRestore: true))
                : new ValueTask<RoutingInfo>(routing);
        }

        return ReadCopyReceiveAsync(routing);
    }

    private async ValueTask<RoutingInfo> ReadCopyReceiveAsync(RoutingInfo routing)
    {
        var physicalTreeId = routing.PhysicalTreeId;
        var status = await grainFactory.GetGrain<ICopyReceiveFenceGrain>(physicalTreeId).GetStatusAsync();
        if (status.Closed)
        {
            throw RefuseCopyReceive(physicalTreeId, admittedBeforeRestore: false);
        }

        (_receiveOpenCopies ??= new Dictionary<string, long>(StringComparer.Ordinal))[physicalTreeId] = status.MinAdmissionEpoch;
        if (AdmittedBelow(status.MinAdmissionEpoch))
        {
            throw RefuseCopyReceive(physicalTreeId, admittedBeforeRestore: true);
        }

        return routing;
    }

    /// <summary>
    /// Whether the current apply was admitted below <paramref name="floor"/>: by this
    /// tree's receive fence under an older epoch, or with no stamp at all (fail
    /// closed). A copy no restore closed has a floor of zero and admits every apply.
    /// An apply another tree's fence admitted - a cross-tree saga's sibling
    /// finalize - carries no epoch of this tree's fence, so only the closed check
    /// applies to it: a terminal by itself writes no data, and a restored copy holds
    /// no pending bucket for a saga whose prepares predate its restore, so a
    /// pre-cutover terminal finds nothing to flip there.
    /// </summary>
    private bool AdmittedBelow(long floor)
    {
        if (floor <= 0)
        {
            return false;
        }

        if (!ReplicationAdmissionEpoch.TryGet(out var admittingTree, out var epoch))
        {
            return true;
        }

        return string.Equals(admittingTree, TreeId, StringComparison.Ordinal) && epoch < floor;
    }

    private CopyReceiveFencedException RefuseCopyReceive(string physicalTreeId, bool admittedBeforeRestore)
    {
        LatticeMetrics.CopyReceiveFencedApplies.Add(
            1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, TreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagReason, admittedBeforeRestore ? "pre_cutover" : "closed"),
            LatticeTenantLabel.ForTree(TreeId));
        return new CopyReceiveFencedException(TreeId, physicalTreeId, admittedBeforeRestore);
    }

    /// <summary>
    /// Whether this apply runs inside a receiver bootstrap drain (issue #5551).
    /// The replication package marks the drain on the request context under
    /// <see cref="LatticeEventConstants.BootstrapApplyRequestContextKey"/>. The
    /// mark only adds a write-interceptor judgement, so a forged or missing one
    /// can never exempt a write that is judged without it.
    /// </summary>
    private static bool IsBootstrapDrainApply() =>
        Orleans.Runtime.RequestContext.Get(LatticeEventConstants.BootstrapApplyRequestContextKey) is true;

    /// <inheritdoc />
    public async Task ApplySetAsync(
        string key,
        byte[] value,
        HybridLogicalClock sourceHlc,
        string originClusterId,
        VersionVector? sourceVectorClock,
        long expiresAtTicks)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentException.ThrowIfNullOrEmpty(originClusterId);
        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        // Issue #5694: a committed apply targets the original tree during a
        // bootstrap hold, which mirrors it to the held copy.
        ReplicationApplyScope.EnterCommitted();
        await GetRoutingAsync();

        // Issue #5551: a row a receiver bootstrap drains from the source's export
        // is judged at the write choke point. The export carries committed state
        // only, so it no longer records whether a row was written by a replicated
        // atomic batch (which strict ingest judges) or by a plain write: it can be
        // the only delivery of a saga the source withheld. Judging every drained
        // row keeps the export from being a path past strict ingest. A steady-state
        // plain write is judged by the branch below under the logical tree's
        // strict policy (issue #5684).
        if (WriteInterceptionActive && IsBootstrapDrainApply())
        {
            var ttl = expiresAtTicks > 0
                ? TimeSpan.FromTicks(expiresAtTicks - DateTimeOffset.UtcNow.UtcTicks)
                : (TimeSpan?)null;
            if (ttl is null || ttl > TimeSpan.Zero)
            {
                var outcome = await InterceptWriteAsync(LatticeOperation.Write, key, value, ttl, CancellationToken.None);
                if (!outcome.Proceed)
                {
                    return;
                }

                value = outcome.Value;
            }
        }
        else if (WriteInterceptionActive
            && await ReplicatedWriteJudgement.AppliesAsync(WriteInterceptor, TreeId, CancellationToken.None))
        {
            // Issue #5684: a plain replicated write is judged under the logical
            // tree's strict policy too, and stored verbatim when admitted.
            var ttl = ReplicatedWriteJudgement.RemainingTtl(expiresAtTicks, DateTimeOffset.UtcNow.UtcTicks);
            if ((ttl is null || ttl > TimeSpan.Zero)
                && !await ReplicatedWriteJudgement.AdmitsAsync(
                    WriteInterceptor, TreeId, key, value, ttl, originClusterId, sourceHlc, CancellationToken.None))
            {
                return;
            }
        }

        var lww = LwwValue<byte[]>.CreateWithExpiry(value, sourceHlc, expiresAtTicks)
            with
            {
                OriginClusterId = originClusterId,
                VectorClock = sourceVectorClock,
            };

        await ApplyMergeOneAsync(key, lww);
    }

    /// <inheritdoc />
    public async Task ApplyDeleteAsync(
        string key,
        HybridLogicalClock sourceHlc,
        string originClusterId,
        VersionVector? sourceVectorClock)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentException.ThrowIfNullOrEmpty(originClusterId);
        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        // Issue #5694: a committed apply targets the original tree during a
        // bootstrap hold, which mirrors it to the held copy.
        ReplicationApplyScope.EnterCommitted();
        await GetRoutingAsync();

        var tombstone = LwwValue<byte[]>.Tombstone(sourceHlc)
            with
            {
                OriginClusterId = originClusterId,
                VectorClock = sourceVectorClock,
            };

        await ApplyMergeOneAsync(key, tombstone);
    }

    /// <inheritdoc />
    public Task<VersionedValue> ReadStoredWithVersionAsync(string key)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(key);

        // decode: false is the whole point of this seam - the applier folds
        // the stored form and writes the fold back, so running the read-path
        // value decoder here would strip the per-value envelope off the row
        // on the next merge (issue #2813).
        return GetWithVersionCoreAsync(key, decode: false, CancellationToken.None);
    }

    /// <inheritdoc />
    public async Task<VersionedValue> ReadStoredForApplyAsync(string key)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(key);

        // Issue #5294: the read half of the full-state fold resolves routing as a
        // replication apply and checks the copy receive fence (#4593) on every
        // resolution, exactly as its write half, ApplySetIfVersionAsync, does.
        // Both halves then resolve the same copy: the original tree during a
        // bootstrap hold, as for every committed apply (#5694), or the held copy
        // inside a bootstrap drain's route scope. Stored form, as
        // ReadStoredWithVersionAsync (issue #2813).
        ReplicationApplyScope.EnterCommitted();
        return await GetWithVersionCoreAsync(key, decode: false, CancellationToken.None);
    }

    /// <inheritdoc />
    public async Task<ReplicationConditionalSetOutcome> ApplySetIfVersionAsync(
        string key,
        byte[] value,
        HybridLogicalClock expectedVersion)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);

        // The same gated body as the public SetIfVersionAsync: the write
        // interceptor judges the value exactly as it judges any write through the
        // choke point, and the richer result tells a diverted value from a version
        // miss (issue #5265). Issue #5294: routed as a replication apply, so the
        // copy receive fence and the bootstrap-hold routing apply to the fold's
        // write as to every other replicated write. Its read half,
        // ReadStoredForApplyAsync, routes under the same scope, so both resolve
        // the same copy (the original tree during a bootstrap hold, #5694).
        ReplicationApplyScope.EnterCommitted();
        return await SetIfVersionGatedAsync(key, value, expectedVersion, CancellationToken.None);
    }

    /// <inheritdoc />
    public async Task ApplyDeleteRangeAsync(
        string startInclusive,
        string endExclusive,
        HybridLogicalClock sourceHlc,
        string originClusterId,
        VersionVector? sourceVectorClock,
        IReadOnlyList<string>? explicitMatchedKeys = null)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(startInclusive);
        ArgumentNullException.ThrowIfNull(endExclusive);
        ArgumentException.ThrowIfNullOrEmpty(originClusterId);

        if (string.CompareOrdinal(startInclusive, endExclusive) >= 0)
        {
            return;
        }

        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        // Issue #5694: a committed apply targets the original tree during a
        // bootstrap hold, which mirrors it to the held copy.
        ReplicationApplyScope.EnterCommitted();
        await GetRoutingAsync();

        // A range delete ships the keys the authoring leaf removed (issue #7055).
        // The receiver must tombstone exactly that set - never re-deriving
        // membership from the range bounds: a key the delete did not find there
        // may have arrived here before it. Route those keys through the batched merge-apply path as
        // tombstone items so each lands on its owning shard with the producer's
        // origin / frontier / HLC preserved bit-identically.
        if (explicitMatchedKeys is not null)
        {
            if (explicitMatchedKeys.Count == 0)
            {
                return;
            }

            var items = new ApplyMergeItem[explicitMatchedKeys.Count];
            for (var i = 0; i < explicitMatchedKeys.Count; i++)
            {
                items[i] = new ApplyMergeItem
                {
                    Key = explicitMatchedKeys[i],
                    Value = null,
                    SourceHlc = sourceHlc,
                    OriginClusterId = originClusterId,
                    SourceVectorClock = sourceVectorClock,
                    ExpiresAtTicks = 0,
                    IsTombstone = true,
                };
            }

            await ApplyMergeManyAsync(items);
            return;
        }

        // Wrap the range walk in LatticeOriginContext + LatticeVectorClockContext
        // scopes so the per-leaf tombstones produced by the local walk are
        // stamped with the remote origin and the remote frontier. The
        // shard-root range-delete observer then publishes a single
        // per-shard mutation that carries both pieces of metadata, and the
        // outbound ship loop filters the resulting WAL entries back out -
        // preventing the range from looping back to the authoring cluster.
        //
        // Additionally pin every per-leaf tombstone to the producer's
        // issue HLC via LatticeHlcOverrideContext so the cross-origin LWW
        // invariant is preserved: a DeleteRange authored at frontier T
        // must not overwrite a foreign-origin write whose HLC is strictly
        // greater than T. The override is suppressed when sourceHlc is
        // HybridLogicalClock.Zero - that wire-default is produced by
        // legacy peers that pre-date the parameter and the receiver falls
        // back to the historical fresh-local-HLC stamping path so
        // single-cluster and same-version multi-cluster topologies are
        // unaffected by the wire-shape change.
        using var originScope = LatticeOriginContext.With(originClusterId);
        using var vcScope = LatticeVectorClockContext.With(sourceVectorClock);
        // Pin every per-leaf tombstone to the producer's issue HLC via
        // LatticeHlcOverrideContext so the cross-origin LWW invariant is
        // preserved: a DeleteRange authored at frontier T must not
        // overwrite a foreign-origin write whose HLC is strictly greater
        // than T. Passing Zero (the wire-default produced by legacy
        // peers that pre-date the sourceHlc parameter) yields a
        // null-override scope - the leaf falls back to the historical
        // fresh-local-HLC stamping path so single-cluster and
        // same-version multi-cluster topologies are unaffected by the
        // wire-shape change.
        using var hlcScope = LatticeHlcOverrideContext.With(
            sourceHlc == HybridLogicalClock.Zero ? null : sourceHlc);

        await RetryOnStaleRoutingAsync(
            (self: this, startInclusive, endExclusive),
            static args => args.self.ApplyDeleteRangeCoreAsync(args.startInclusive, args.endExclusive),
            CancellationToken.None);
    }

    /// <summary>
    /// Routes a single LWW entry through <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.MergeManyAsync"/>
    /// - the only entry point that preserves the source HLC end-to-end -
    /// retrying once for each of the three transient routing-staleness
    /// classes the public write paths handle (stale shard map, stale tree
    /// alias, and the <see cref="InvalidOperationException"/> the registry
    /// raises when a virtual tree id maps to an evicted physical tree).
    /// </summary>
    private async Task ApplyMergeOneAsync(string key, LwwValue<byte[]> lww)
    {
        var batch = new Dictionary<string, LwwValue<byte[]>>(capacity: 1) { [key] = lww };
        await RetryOnStaleRoutingAsync(
            (self: this, key, batch),
            static async args =>
            {
                var shard = args.self.GetShardGrain(args.key, await args.self.GetRoutingAsync());
                await shard.MergeManyAsync(args.batch);
            },
            CancellationToken.None);
    }

    /// <summary>
    /// Walks a replicated range delete over every shard that owns part of its range, and again
    /// over the owners of every slot that moved meanwhile (#6962; see
    /// <see cref="DeleteRangeAsyncCore"/>). The stamp is the source's, so every pass carries it.
    /// </summary>
    private async Task ApplyDeleteRangeCoreAsync(string startInclusive, string endExclusive)
    {
        var routing = await GetRoutingAsync();
        var shards = routing.Map.GetPhysicalShardIndices();
        long? firstWalksEnded = null;
        while (true)
        {
            StampReplicationObserverIdentity(routing.PhysicalTreeId);
            var tasks = new Task<ShardRangeDeleteWalk>[shards.Count];
            for (var i = 0; i < shards.Count; i++)
            {
                var shard = grainFactory.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{shards[i]}");
                tasks[i] = DrainShardRangeDeleteAsync(
                    shard, startInclusive, endExclusive, predicate: null, ticket: null, newerKeys: null, CancellationToken.None);
            }

            try
            {
                await Task.WhenAll(tasks);
            }
            catch (RangeDeleteRefusedException refused)
            {
                // The refusal is the caller's to see, as the shard raised it.
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(refused.Refusal);
            }

            List<FrozenSlotReport>? frozen = null;
            for (var i = 0; i < tasks.Length; i++)
            {
                AddFrozen(shards[i], (await tasks[i]).Frozen, ref frozen);
            }

            firstWalksEnded ??= System.Diagnostics.Stopwatch.GetTimestamp();
            var current = await ConfirmRoutingAsync(routing, CancellationToken.None);
            current = await AwaitFrozenSlotsMovedAsync(routing, current, frozen, firstWalksEnded.Value, CancellationToken.None);
            shards = ChangedSlotOwners(routing, current);
            if (shards.Count == 0)
            {
                return;
            }

            ThrowIfRangeDeleteCannotSettle(firstWalksEnded.Value);
            routing = current;
        }
    }

    /// <inheritdoc />
    public async Task ApplyMergeManyAsync(IReadOnlyList<ApplyMergeItem> items)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(items);

        if (items.Count == 0)
        {
            return;
        }

        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        // Issue #5694: a committed apply targets the original tree during a
        // bootstrap hold, which mirrors it to the held copy.
        ReplicationApplyScope.EnterCommitted();
        await GetRoutingAsync();

        // Issue #5684: judge each plain replicated row under the logical tree's
        // strict policy, asked once per batch; a tree that is not strict skips
        // the rows entirely. Admitted rows are stored verbatim.
        if (WriteInterceptionActive
            && await ReplicatedWriteJudgement.AppliesAsync(WriteInterceptor, TreeId, CancellationToken.None))
        {
            items = await ReplicatedWriteJudgement.FilterAsync(
                WriteInterceptor, TreeId, items, DateTimeOffset.UtcNow.UtcTicks, CancellationToken.None);
            if (items.Count == 0)
            {
                return;
            }
        }

        if (items.Count == 1)
        {
            // Single-item fast path: no win from grouping, reuse the
            // existing single-item helper which already carries the
            // retry-on-stale-routing chain.
            var only = items[0];
            ArgumentNullException.ThrowIfNull(only.Key);
            ArgumentException.ThrowIfNullOrEmpty(only.OriginClusterId);
            await ApplyMergeOneAsync(only.Key, BuildApplyMergeLww(only));
            return;
        }

        await RetryOnStaleRoutingAsync(
            (self: this, items),
            static args => args.self.ApplyMergeManyCoreAsync(args.items),
            CancellationToken.None);
    }

    private async Task ApplyMergeManyCoreAsync(IReadOnlyList<ApplyMergeItem> items)
    {
        var (physicalTreeId, shardMap) = await GetRoutingAsync();
        StampReplicationObserverIdentity(physicalTreeId);

        // Group items by shard. Most batches in steady-state replication
        // come from a single producer's ship phase and will land on a
        // small number of shards, so we lazily promote from a single-shard
        // dictionary to a per-shard map only when a second shard appears.
        //
        // The promoted map is keyed by a PHYSICAL shard index - a tiny dense
        // non-negative domain - so it uses the shared dense slot map rather
        // than hashing that index once per item, and each promoted bucket is
        // given the shard-fair fraction of the batch instead of growing from
        // empty through the whole 3/7/17/37/71... rehash chain. Both are the
        // same recipe every sibling fan-out on this grain already uses.
        var physicalShards = shardMap.GetPhysicalShardIndices();
        var bucketCapacity = ShardFanout.BucketCapacity(items.Count, physicalShards.Count);

        ShardSlots<Dictionary<string, LwwValue<byte[]>>>? byShard = null;
        var firstShard = -1;
        Dictionary<string, LwwValue<byte[]>>? firstBatch = null;

        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            ArgumentNullException.ThrowIfNull(item.Key);
            ArgumentException.ThrowIfNullOrEmpty(item.OriginClusterId);

            var lww = BuildApplyMergeLww(item);
            var shardIndex = shardMap.Resolve(item.Key);

            if (firstBatch is null)
            {
                firstShard = shardIndex;
                firstBatch = new Dictionary<string, LwwValue<byte[]>>(capacity: items.Count)
                {
                    [item.Key] = lww,
                };
                continue;
            }

            if (byShard is null && shardIndex == firstShard)
            {
                firstBatch[item.Key] = lww;
                continue;
            }

            if (byShard is null)
            {
                byShard = new ShardSlots<Dictionary<string, LwwValue<byte[]>>>(physicalShards);
                byShard.Set(firstShard, firstBatch);
            }

            var batch = byShard.Get(shardIndex);
            if (batch is null)
            {
                batch = new Dictionary<string, LwwValue<byte[]>>(capacity: bucketCapacity);
                byShard.Set(shardIndex, batch);
            }

            batch[item.Key] = lww;
        }

        if (byShard is null)
        {
            // All items targeted a single shard.
            var shardKey = $"{physicalTreeId}/{firstShard}";
            var shard = grainFactory.GetGrain<IShardRootGrain>(shardKey);
            await shard.MergeManyAsync(firstBatch!);
            return;
        }

        var tasks = new Task[byShard.Count];
        var idx = 0;
        foreach (var (shardIndex, batch) in byShard)
        {
            var shardKey = $"{physicalTreeId}/{shardIndex}";
            var shard = grainFactory.GetGrain<IShardRootGrain>(shardKey);
            tasks[idx++] = shard.MergeManyAsync(batch);
        }

        await Task.WhenAll(tasks);
    }

    /// <summary>
    /// Reconstructs the persisted <see cref="Orleans.Lattice.Primitives.LwwValue{T}"/> for an
    /// <see cref="ApplyMergeItem"/>. Mirrors the per-entry shape used by
    /// <see cref="ApplySetAsync"/> (Set) and <see cref="ApplyDeleteAsync"/>
    /// (tombstone) so the batched path is bit-identical to the per-entry
    /// path on the wire, only with one shard RPC per shard instead of one
    /// per item.
    /// </summary>
    private static LwwValue<byte[]> BuildApplyMergeLww(ApplyMergeItem item)
    {
        if (item.IsTombstone)
        {
            return LwwValue<byte[]>.Tombstone(item.SourceHlc) with
            {
                OriginClusterId = item.OriginClusterId,
                VectorClock = item.SourceVectorClock,
            };
        }

        return LwwValue<byte[]>.CreateWithExpiry(item.Value!, item.SourceHlc, item.ExpiresAtTicks) with
        {
            OriginClusterId = item.OriginClusterId,
            VectorClock = item.SourceVectorClock,
        };
    }

    /// <inheritdoc />
    public async Task ApplyCrdtDeltaManyAsync(IReadOnlyList<ApplyCrdtDeltaItem> items)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(items);

        if (items.Count == 0)
        {
            return;
        }

        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        // Issue #5694: a committed apply targets the original tree during a
        // bootstrap hold, which mirrors it to the held copy.
        ReplicationApplyScope.EnterCommitted();
        await GetRoutingAsync();

        // Fold every delta inside this single grain turn. The grain is
        // non-reentrant, so no other apply or local write to this tree
        // interleaves between the per-item folds - that is what lets the
        // batch avoid the per-entry optimistic-concurrency retry loop the
        // applier-side read-merge-write path required. Each item routes
        // through the same producer-side ApplyCrdtDeltaAsync seam (which
        // resolves the registered CrdtShape, folds the typed delta into the
        // current visible state, and appends the delta-only WAL record),
        // wrapped in the source-cluster ambient scopes so the receiver
        // stamps the origin id, vector-clock frontier, and HLC verbatim
        // (LatticeHlcOverrideContext makes AdvanceClockOrOverride re-stamp
        // the source HLC instead of advancing the local clock), except on a
        // row that is not older, where the leaf raises the stamp above the
        // row so that the folded state is kept. Items are
        // folded in arrival order; CRDT commutativity makes the converged
        // state independent of that order, and same-key deltas compose
        // because each fold reads the prior post-fold state back out.
        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            ArgumentNullException.ThrowIfNull(item.Key);
            ArgumentNullException.ThrowIfNull(item.Delta);
            ArgumentException.ThrowIfNullOrEmpty(item.OriginClusterId);
            if (item.Mode == LatticeMergeMode.LwwRegister)
            {
                throw new ArgumentException(
                    "ApplyCrdtDeltaManyAsync does not accept LatticeMergeMode.LwwRegister items; "
                    + "LWW Set/Delete writes ride ApplyMergeManyAsync instead.",
                    nameof(items));
            }

            using (CrdtReceiverAmbientScope.Enter(item.OriginClusterId, item.SourceVectorClock, item.SourceHlc))
            {
                // Route through the guarded flow (not the public no-TTL
                // overload) so the item's absolute expiry rides the fold. The
                // ambient HLC override makes the leaf re-stamp the source HLC;
                // the absolute expiry is applied verbatim (never re-resolved
                // from a relative TTL) so it stays strictly convergent.
                await ApplyCrdtDeltaGuardedAsync(item.Key, item.Mode, item.Delta, item.ExpiresAtTicks, judgement: null, CancellationToken.None);
            }
        }
    }

    /// <summary>
    /// Allocation-free replacement for the three nested
    /// <see cref="LatticeOriginContext.With(string?)"/> /
    /// <see cref="LatticeVectorClockContext.With(VersionVector?)"/> /
    /// <see cref="LatticeHlcOverrideContext.With(HybridLogicalClock?)"/>
    /// scopes the batched CRDT receiver fold wraps around every item. Each
    /// public <c>With</c> allocates a heap <c>IDisposable</c> scope object;
    /// this <see langword="readonly"/> <see langword="struct"/> captures and
    /// restores all three ambient <see cref="Orleans.Runtime.RequestContext"/>
    /// slots on the stack, so a batch of N items pays no per-item scope
    /// allocation instead of 3N. Behaviour is identical: it sets the same
    /// three ambient slots (via the public <c>Current</c> setters) and
    /// restores their prior values on <see cref="Dispose"/>.
    /// </summary>
    private readonly struct CrdtReceiverAmbientScope : IDisposable
    {
        private readonly string? _previousOrigin;
        private readonly VersionVector? _previousVectorClock;
        private readonly HybridLogicalClock? _previousHlc;

        private CrdtReceiverAmbientScope(
            string? previousOrigin, VersionVector? previousVectorClock, HybridLogicalClock? previousHlc)
        {
            _previousOrigin = previousOrigin;
            _previousVectorClock = previousVectorClock;
            _previousHlc = previousHlc;
        }

        public static CrdtReceiverAmbientScope Enter(
            string originClusterId, VersionVector? sourceVectorClock, HybridLogicalClock? sourceHlc)
        {
            var previousOrigin = LatticeOriginContext.Current;
            var previousVectorClock = LatticeVectorClockContext.Current;
            var previousHlc = LatticeHlcOverrideContext.Current;
            LatticeOriginContext.Current = originClusterId;
            LatticeVectorClockContext.Current = sourceVectorClock;
            LatticeHlcOverrideContext.Current = sourceHlc;
            return new CrdtReceiverAmbientScope(previousOrigin, previousVectorClock, previousHlc);
        }

        public void Dispose()
        {
            LatticeOriginContext.Current = _previousOrigin;
            LatticeVectorClockContext.Current = _previousVectorClock;
            LatticeHlcOverrideContext.Current = _previousHlc;
        }
    }

    /// <inheritdoc />
    public async Task ApplyCrdtDeltaWithExpiryAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(deltaBytes);
        // Same guarded flow the public no-TTL per-entry apply takes (the caller
        // sets only the ambient origin scope, so the receiver advances its own
        // clock), with the absolute expiry threaded through the fold.
        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        // Issue #5694: a committed apply targets the original tree during a
        // bootstrap hold, which mirrors it to the held copy.
        ReplicationApplyScope.EnterCommitted();
        await GetRoutingAsync();
        await ApplyCrdtDeltaGuardedAsync(key, mode, deltaBytes, expiresAtTicks, judgement: null, CancellationToken.None);
    }

    /// <inheritdoc />
    public async Task ApplyPreparedSetAsync(
        string key,
        byte[] value,
        HybridLogicalClock sourceHlc,
        string originClusterId,
        VersionVector? sourceVectorClock,
        long expiresAtTicks,
        Guid transactionId,
        int atomicBatchSize,
        int atomicBatchIndex,
        byte[]? delta = null,
        LatticeMergeMode mode = LatticeMergeMode.LwwRegister)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentException.ThrowIfNullOrEmpty(originClusterId);
        if (transactionId == Guid.Empty)
        {
            throw new ArgumentException(
                "ApplyPreparedSetAsync requires a non-empty transactionId so the receiver leaf can route the entry into its per-tx pending bucket.",
                nameof(transactionId));
        }

        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        ReplicationApplyScope.Enter();
        await GetRoutingAsync();

#if LATTICE_DIAG
        Orleans.Lattice.BPlusTree.Grains.DiagSink.Write(
            $"[DIAG xc-apply-prepared-set] tree={TreeId} key={key} tx={transactionId} hlc={sourceHlc} " +
            $"origin={originClusterId} batchSize={atomicBatchSize} batchIndex={atomicBatchIndex} " +
            $"mode={mode} deltaLen={(delta?.Length ?? -1)}");
#endif

        // Re-establish the same ambient-context stack the source-side
        // saga's prepare step produced so the receiver leaf:
        //   - routes this mutation into its _pendingTx[transactionId]
        //     bucket (LatticePreparedContext);
        //   - re-stamps the source's HLC bit-identically
        //     (LatticeHlcOverrideContext);
        //   - persists OriginClusterId, VectorClock, AtomicBatchSize,
        //     AtomicBatchIndex, and TransactionId on the resulting
        //     LatticeMutation verbatim;
        //   - records the typed CRDT delta + merge mode in the leaf's
        //     pending-tx delta side-map (LatticeDeltaContext) so the
        //     saga's terminal commit folds the per-replica delta into
        //     the receiver's current visible state instead of installing
        //     the source's merged LWW value verbatim. A null delta (plain
        //     LWW prepared write) leaves the side-map untouched and keeps
        //     the byte-for-byte unchanged LWW terminal-drain path.
        // The terminal mark that arrives subsequently via
        // ApplyTxTerminalAsync flips the pending bucket into the
        // visible projection.
        // A receiver whose registry already holds this saga's decision
        // settles the prepare against it instead of staging it (#4482).
        //
        // One delivery is judged at the write choke point once. A bootstrap
        // hold (#4791) runs the stage or settle below twice - on the held copy
        // and mirrored onto the original tree - and both passes reuse the first
        // pass's verdict, so a refused entry is dead-lettered once and a
        // transformed value is written identically to both trees (#5285).
        var judgement = WriteInterceptionActive ? new WriteJudgement() : null;
        if (await TrySettleReplicatedPrepareAsync(
                transactionId,
                async () => await (mode != LatticeMergeMode.LwwRegister && delta is not null && await CanAddStagedChangeAsync(key, mode)
                    ? ApplyCrdtDeltaPreparedCommittedAsync(key, mode, delta, expiresAtTicks, originClusterId, judgement)
                    : ApplyLwwPreparedCommittedAsync())))
        {
            return;
        }

        LatticeTransactionContext.Set(transactionId);
        using (LatticeAtomicBatchContext.With(
            atomicBatchSize > 0 ? (atomicBatchSize, atomicBatchIndex) : null))
        using (LatticePreparedContext.BeginScope())
        using (LatticeOriginContext.With(originClusterId))
        using (LatticeVectorClockContext.With(sourceVectorClock))
        using (LatticeHlcOverrideContext.With(sourceHlc))
        using (mode != LatticeMergeMode.LwwRegister && delta is not null
            ? LatticeDeltaContext.With(delta)
            : null)
        using (LatticeStagedKindContext.With(key, delta is null ? LatticeMergeMode.LwwRegister : mode))
        {
            await StagePreparedWithBootstrapMirrorAsync(StageAsync);
        }

        async Task StageAsync()
        {
            if (expiresAtTicks > 0)
            {
                var remainingTicks = expiresAtTicks - DateTimeOffset.UtcNow.UtcTicks;
                if (remainingTicks <= 0)
                {
                    // Absolute expiry already elapsed - treat as absent
                    // by routing as a tombstone, matching the
                    // public-read semantics for expired entries.
                    await DeleteAsync(key);
                }
                else
                {
                    await SetJudgedOnceAsync(key, value, TimeSpan.FromTicks(remainingTicks), judgement, CancellationToken.None);
                }
            }
            else
            {
                await SetJudgedOnceAsync(key, value, judgement, CancellationToken.None);
            }
        }

        // A settled-committed LWW prepare is applied at its source clock through
        // the LWW merge seam, below the write choke point, so it is judged here
        // first, exactly as StageAsync's SetAsync judges a prepare that arrives
        // before the decision (#5266): a dead-lettered value is diverted and not
        // applied, a transformed value is applied transformed, and a rejection
        // throws. The verdict is shared with the hold's mirror pass through
        // judgement. An already-expired value is not judged, as StageAsync
        // tombstones it without a judged write.
        async Task ApplyLwwPreparedCommittedAsync()
        {
            var lwwValue = value;
            var ttl = expiresAtTicks > 0
                ? TimeSpan.FromTicks(expiresAtTicks - DateTimeOffset.UtcNow.UtcTicks)
                : (TimeSpan?)null;
            if (WriteInterceptionActive && (ttl is null || ttl > TimeSpan.Zero))
            {
                var outcome = await InterceptWriteOnceAsync(judgement, LatticeOperation.Write, key, value, ttl, CancellationToken.None);
                if (!outcome.Proceed)
                {
                    return;
                }

                lwwValue = outcome.Value;
            }

            await ApplySetAsync(key, lwwValue, sourceHlc, originClusterId, sourceVectorClock, expiresAtTicks);
        }
    }

    /// <summary>
    /// Stages a replicated prepare and, while a bootstrap hold routes applies
    /// to a held shadow copy, stages it on the original physical tree as well
    /// (issue #4791).
    /// <para>
    /// During the hold, readers and an abort both use the original tree, while
    /// prepared applies land on the shadow (a committed apply targets the
    /// original, which mirrors it to the shadow, #5694). A saga whose prepares straddle the hold's
    /// start would otherwise hold some keys only on the original tree and the
    /// rest only on the shadow: a reader resolving the committed decision sees
    /// a partial batch, and an abort that discards the shadow leaves the
    /// original tree torn. Mirroring every hold-time prepare keeps each tree
    /// holding the saga's whole batch, so both cutover and abort keep it
    /// all-or-nothing. The mirror carries the same transaction, clock and
    /// batch stamps, so the copy the original tree's shadow forward delivers
    /// to the shadow is the same idempotent prepare.
    /// </para>
    /// <para>
    /// The hold is checked after the primary write, so a hold that begins
    /// while that write is in flight is still mirrored. A failed mirror
    /// fails the apply, and the sender re-ships it; re-staging is idempotent.
    /// </para>
    /// </summary>
    private async Task StagePreparedWithBootstrapMirrorAsync(Func<Task> stage)
    {
        await stage();

        var shadowTreeId = await grainFactory.GetGrain<ITreeResizeGrain>(TreeId)
            .GetBootstrapCopyTreeIdAsync();
        if (shadowTreeId is null)
        {
            return;
        }

#if LATTICE_DIAG
        Orleans.Lattice.BPlusTree.Grains.DiagSink.Write(
            $"[DIAG xc-apply-prepared-mirror] tree={TreeId} shadow={shadowTreeId} tx={LatticeTransactionContext.Current}");
#endif

        ReplicationApplyScope.EnterBootstrapShadowBypass();
        await stage();
    }

    /// <inheritdoc />
    public async Task ApplyPreparedDeleteAsync(
        string key,
        HybridLogicalClock sourceHlc,
        string originClusterId,
        VersionVector? sourceVectorClock,
        Guid transactionId,
        int atomicBatchSize,
        int atomicBatchIndex)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentException.ThrowIfNullOrEmpty(originClusterId);
        if (transactionId == Guid.Empty)
        {
            throw new ArgumentException(
                "ApplyPreparedDeleteAsync requires a non-empty transactionId so the receiver leaf can route the tombstone into its per-tx pending bucket.",
                nameof(transactionId));
        }

        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        ReplicationApplyScope.Enter();
        await GetRoutingAsync();

        if (await TrySettleReplicatedPrepareAsync(
                transactionId,
                () => ApplyDeleteAsync(key, sourceHlc, originClusterId, sourceVectorClock)))
        {
            return;
        }

        LatticeTransactionContext.Set(transactionId);
        using (LatticeAtomicBatchContext.With(
            atomicBatchSize > 0 ? (atomicBatchSize, atomicBatchIndex) : null))
        using (LatticePreparedContext.BeginScope())
        using (LatticeOriginContext.With(originClusterId))
        using (LatticeVectorClockContext.With(sourceVectorClock))
        using (LatticeHlcOverrideContext.With(sourceHlc))
        {
            await StagePreparedWithBootstrapMirrorAsync(() => DeleteAsync(key));
        }
    }

    /// <summary>
    /// Settles a replicated prepare against a decision this receiver's
    /// transaction registry already holds, instead of staging it in a pending
    /// bucket (#4482). A saga record the source's write-ahead log retained from
    /// before a snapshot bootstrap's cut can be re-shipped after the bootstrap,
    /// and its terminal may already be trimmed; the bootstrap recorded the
    /// snapshot's settled sagas in this registry, so a prepare for one of them
    /// would otherwise be staged where no terminal will ever drain it.
    /// <list type="bullet">
    ///   <item><description><see cref="TxStatus.Committed"/>: the prepare is
    ///   applied as a committed write at its source clock. Last-writer-wins at
    ///   that clock keeps it below any newer write the key already holds, and
    ///   makes it a no-op over the snapshot row the bootstrap installed. It
    ///   also heals a prepare that arrives after its saga's terminal. The
    ///   value is judged at the write choke point first, as a staged prepare
    ///   is, so a dead-lettered value is diverted rather than applied
    ///   (#5266).</description></item>
    ///   <item><description><see cref="TxStatus.Aborted"/>: the prepare is dropped.</description></item>
    ///   <item><description>Otherwise the prepare is staged as before.</description></item>
    /// </list>
    /// A registry row whose tombstone aged out reads as
    /// <see cref="TxStatus.Indeterminate"/>; the recorded verdict behind it is
    /// used, as the leaf's own sweep does, because this finishes work the
    /// receiver owns rather than answering a reader.
    /// <para>
    /// Settling applies a terminal, so the decision is read the way every
    /// terminal-applying path reads it, through
    /// <see cref="ITxRegistryGrain.GetStatusForTerminalAsync"/>, never the
    /// reader's <see cref="ITxRegistryGrain.GetStatusAsync"/> (issue #4590).
    /// While a snapshot capture holds the registry's decision gate (#4485), a
    /// reader is still served a delegated saga's coordinator verdict, uncached
    /// and outside the gate's decision snapshot; settling on it would land the
    /// saga's committed value on this key while a sibling key's bucket resolves
    /// against that snapshot as pre-saga, so the capture would hold the batch
    /// torn. The terminal-intent read answers such a saga
    /// <see cref="TxStatus.InFlight"/> under the gate, so the prepare is staged
    /// instead - failing closed - and settles after the gate is released, when
    /// the verdict is cached and the leaf's sweep or the saga's terminal drains
    /// the bucket. The recorded-status fallback reads local decisions only, which
    /// a gate admits no new ones of, so it cannot step outside the snapshot either.
    /// </para>
    /// </summary>
    /// <returns><see langword="true"/> when the prepare was settled and must not be staged.</returns>
    private async Task<bool> TrySettleReplicatedPrepareAsync(Guid transactionId, Func<Task> applyCommitted)
    {
        var registry = TxRegistryRouting.GetRegistry(grainFactory, TreeId, transactionId);
        var status = await registry.GetStatusForSettlementAsync(transactionId);

        switch (status)
        {
            case TxStatus.Committed:
                // A sibling prepare of this saga staged during a bootstrap
                // hold was mirrored onto the original tree, so the committed
                // write is mirrored too, or an original-tree reader would
                // resolve that sibling as committed without this key (#4791).
                await StagePreparedWithBootstrapMirrorAsync(applyCommitted);
                return true;
            case TxStatus.Aborted:
                return true;
            default:
                return false;
        }
    }

    /// <summary>
    /// Folds a typed CRDT delta a settled-committed saga's prepare carried into
    /// the key's current state, under the origin's identity, with the
    /// absolute expiry the prepare carried.
    /// </summary>
    private async Task ApplyCrdtDeltaPreparedCommittedAsync(
        string key, LatticeMergeMode mode, byte[] delta, long expiresAtTicks, string originClusterId, WriteJudgement? judgement)
    {
        using (LatticeOriginContext.With(originClusterId))
        {
            await ApplyCrdtDeltaGuardedAsync(key, mode, delta, expiresAtTicks, judgement, CancellationToken.None);
        }
    }

    /// <inheritdoc />
    public async Task ApplyTxTerminalAsync(
        Guid transactionId,
        bool committed,
        int shardIndex,
        HybridLogicalClock terminalHlc,
        string originClusterId,
        int atomicShardCount = 0,
        string? crossTreeOperationId = null,
        IReadOnlyList<string>? crossTreeWaitSet = null,
        CancellationToken cancellationToken = default)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();

        // Trust boundary on originClusterId, stated because two things that
        // look like validation are not:
        //
        //  - EnsureInternalOrigin gates WHO may call this seam. It never
        //    constrains WHAT origin the caller claims, and it is itself a no-op
        //    unless LatticeInternalOriginEnforcementMarker is registered - i.e.
        //    unless the host called AddLatticeAuth.
        //  - ThrowIfNullOrEmpty checks the argument is present. It is compared
        //    against nothing; the core holds no local cluster identity to
        //    compare it against (ILatticeOriginClusterIdResolver's core default
        //    resolves to string.Empty, so a comparison built on it would pass
        //    vacuously in exactly the deployment with no replication package).
        //
        // So this method trusts its caller's originClusterId. The bundled
        // transport binding (ReplicationApplier) rejects a local-origin entry
        // before it ever reaches here, which is what makes a foreign origin the
        // only one that arrives in practice - but that is one binding, and this
        // seam is public. A caller supplying a local origin is the sole
        // remaining route by which a txid could end up delegated through both
        // registry authority maps at once; the registry rejects that at its own
        // registration sites rather than relying on this seam to prevent it.
        ArgumentException.ThrowIfNullOrEmpty(originClusterId);
        if (transactionId == Guid.Empty)
        {
            throw new ArgumentException(
                "ApplyTxTerminalAsync requires a non-empty transactionId.",
                nameof(transactionId));
        }
        cancellationToken.ThrowIfCancellationRequested();
        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        ReplicationApplyScope.Enter();
        await GetRoutingAsync();

        // Step 1 (cross-cluster all-or-nothing visibility gate) -
        // Record this per-source-shard terminal arrival against the
        // per-tree TxRegistry's tally. While the tally is pending we
        // do NOT mark the registry and do NOT fan the terminal out to
        // the receiver's leaves: a receiver reader finding a pending
        // entry on a leaf dials back through the registry, gets
        // InFlight, and falls through to the pre-saga value. The
        // per-leaf pending buckets stay in place so the dial-back has
        // something to resolve against.
        //
        // Only when the tally is final (every per-source-shard
        // terminal observed, or the producer did not stamp a gate /
        // atomicShardCount == 0) do we (a) flip the per-tree
        // linearization mark to the saga's outcome and (b) fan the
        // terminal out to every observed source-shard's transitive
        // closure on the receiver. This delivers strict cross-cluster
        // atomic visibility: a reader concurrent with a multi-shard
        // SetManyAtomicAsync's replication observes either the
        // pre-saga value on every key or the post-saga value on every
        // key, never a partial subset.
        //
        // The gate handles producer/receiver shard-count divergence
        // naturally: the tally key is the source-side shard index
        // stamped on the incoming terminal, not the receiver's own
        // shard layout. A receiver whose adaptive splits or operator
        // resize have produced a different shard count than the
        // source still sees exactly atomicShardCount distinct source
        // terminals (one per source shard the saga touched). The
        // receiver's transitive split-forward closure runs per
        // observed source-shard so per-saga keys that have been
        // resharded locally still reach every destination.
        // Route by the replicated txid: the shard is stamped in the id, so the
        // receiver's registry shard is derived from it exactly as the local
        // leaves derive it when they resolve the saga (issue #3501).
        var registry = TxRegistryRouting.GetRegistry(
            grainFactory, TreeId, transactionId);
        var tally = await registry.RecordTerminalArrivalAsync(
            transactionId, shardIndex, committed, atomicShardCount);

#if LATTICE_DIAG
        Orleans.Lattice.BPlusTree.Grains.DiagSink.Write(
            $"[DIAG xc-tx-terminal-arrival] tree={TreeId} tx={transactionId} committed={committed} " +
            $"shardIndex={shardIndex} atomicShardCount={atomicShardCount} terminalHlc={terminalHlc} " +
            $"origin={originClusterId} tallyFinal={tally.IsFinal} observedShards=[{string.Join(",", tally.ObservedSourceShards)}]");
#endif

        if (!tally.IsFinal)
        {
            // Saga's per-source-shard tally is incomplete - leave the
            // registry mark unset and the receiver leaves' pending
            // buckets undrained so reads remain all-or-nothing. The
            // next arrival will re-evaluate.
            return;
        }

        if (string.IsNullOrEmpty(crossTreeOperationId))
        {
            // Legacy single-tree path: the per-shard gate is the only
            // barrier, so mark the per-tree linearization point and fan
            // the terminal out as soon as the gate completes.
            //
            // Issue #4485: while a snapshot capture holds this tree's decision
            // gate the mark is refused rather than waited out, and the refusal
            // propagates so the replication applier defers the entry (the
            // sender re-ships it). The tally above is idempotent per source
            // shard, so the re-delivery reaches this point again.
            await TxRegistryWriteRetry.MarkDecisionAsync(registry, transactionId, committed, waitOutDecisionGate: false);

            await ApplyTerminalPostGateAsync(
                transactionId, committed, tally.ObservedSourceShards,
                terminalHlc, originClusterId, cancellationToken);
            return;
        }

        // Cross-tree receiver barrier. Each participating tree's terminals
        // replicate independently, so a per-tree mark + fan-out here would let a
        // remote reader observe one tree committed while a sibling tree is still
        // pre-saga - a partial cross-tree view the authoring cluster never
        // exposes. Defer the mark and fan-out to a receiver coordinator that
        // flips every replicated participating tree visible together.
        //
        // Strict ordering (never reversed): (a) durably register this tree's
        // registry to delegate the sub-saga's status to the receiver
        // coordinator, THEN (b) durably notify the coordinator of this tree's
        // terminal. (a)-before-(b) guarantees no reader can resolve this tree
        // committed (local mark) while a sibling is still legacy-local: until
        // the coordinator decides, the delegated read returns InFlight.
        var receiverKey = LatticeCrossTreeReceiverGrain.ComputeKey(originClusterId, crossTreeOperationId);
        await registry.RegisterReceiverDecisionAuthorityAsync(transactionId, receiverKey);

        var waitSet = crossTreeWaitSet is { Count: > 0 } ? crossTreeWaitSet : new[] { TreeId };
        var coordinator = grainFactory.GetGrain<ILatticeCrossTreeReceiverGrain>(receiverKey);
        var decision = await coordinator.NotifyTerminalAsync(new CrossTreeReceiverTerminal
        {
            OriginClusterId = originClusterId,
            OperationId = crossTreeOperationId,
            TreeId = TreeId,
            TransactionId = transactionId,
            Committed = committed,
            WaitSet = waitSet,
            ObservedSourceShards = tally.ObservedSourceShards,
            TerminalHlc = terminalHlc,
        });

        if (!decision.Decided)
        {
            // Barrier still pending other replicated participants. Leave every
            // tree's mark unset; delegated reads return InFlight everywhere.
            return;
        }

        // Barrier complete: materialize every tree's slice. The coordinator only
        // RETURNS data (never calls back), so finalizing here is deadlock-free.
        // Self-tree finalize is inline (no reentrancy); sibling trees are
        // finalized via their own apply grains. The full set is returned on
        // every decided notify, so a redelivered terminal re-heals
        // materialization idempotently.
        foreach (var finalize in decision.TreesToFinalize)
        {
            if (string.Equals(finalize.TreeId, TreeId, StringComparison.Ordinal))
            {
                await FinalizeCrossTreeTerminalCoreAsync(
                    finalize.TransactionId, decision.Committed, finalize.ObservedSourceShards,
                    finalize.TerminalHlc, finalize.OriginClusterId, cancellationToken);
            }
            else
            {
                var sibling = grainFactory.GetGrain<IReplicationApplyGrain>(finalize.TreeId);
                await sibling.FinalizeCrossTreeTerminalAsync(
                    finalize.TransactionId, decision.Committed, finalize.ObservedSourceShards,
                    finalize.TerminalHlc, finalize.OriginClusterId, cancellationToken);
            }
        }
    }

    /// <inheritdoc />
    public async Task FinalizeCrossTreeTerminalAsync(
        Guid transactionId,
        bool committed,
        IReadOnlyList<int> observedSourceShards,
        HybridLogicalClock terminalHlc,
        string originClusterId,
        CancellationToken cancellationToken = default)
    {
        EnsureInternalOrigin(LatticeOperation.Replication);
        ThrowIfSystemTree();
        ArgumentException.ThrowIfNullOrEmpty(originClusterId);
        ArgumentNullException.ThrowIfNull(observedSourceShards);
        if (transactionId == Guid.Empty)
        {
            throw new ArgumentException(
                "FinalizeCrossTreeTerminalAsync requires a non-empty transactionId.",
                nameof(transactionId));
        }
        cancellationToken.ThrowIfCancellationRequested();
        // Issue #4593: mark this flow as a replication apply, so every routing
        // resolution it makes checks the copy's receive fence, and check it now.
        ReplicationApplyScope.Enter();
        await GetRoutingAsync();

        await FinalizeCrossTreeTerminalCoreAsync(
            transactionId, committed, observedSourceShards, terminalHlc, originClusterId, cancellationToken);
    }

    /// <summary>
    /// Marks this tree's per-tree registry with the (global) verdict and fans
    /// the terminal out to the tree's leaves. Shared by the legacy single-tree
    /// path's sibling-less finalize and the cross-tree barrier's per-tree
    /// materialization.
    /// </summary>
    private async Task FinalizeCrossTreeTerminalCoreAsync(
        Guid transactionId,
        bool committed,
        IReadOnlyList<int> observedSourceShards,
        HybridLogicalClock terminalHlc,
        string originClusterId,
        CancellationToken cancellationToken)
    {
        var registry = TxRegistryRouting.GetRegistry(
            grainFactory, TreeId, transactionId);
        await TxRegistryWriteRetry.MarkDecisionAsync(registry, transactionId, committed, waitOutDecisionGate: false);

        await ApplyTerminalPostGateAsync(
            transactionId, committed, observedSourceShards,
            terminalHlc, originClusterId, cancellationToken);
    }

    /// <summary>
    /// Drives the per-shard terminal-mark fan-out for a saga whose
    /// linearization mark has already been recorded. Pre-resolves the
    /// transitive split-forward closure of every observed source-shard index
    /// via <see cref="TerminalFanOutResolver"/> (under cascading mid-saga
    /// splits on the receiver cluster, the inbound records' authoring-cluster
    /// shard indices may have further split locally), then drives the per-shard
    /// terminal-mark primitive under the source's HLC + origin so the receiver's
    /// local WAL append re-stamps the source cluster's terminal HLC and origin
    /// verbatim. The shard root's <c>ComputeTerminalHlcAsync</c> honours
    /// <see cref="LatticeHlcOverrideContext.Current"/> and returns the override
    /// unchanged - preserving the cross-cluster ordering invariant on receiver
    /// replays.
    /// </summary>
    private async Task ApplyTerminalPostGateAsync(
        Guid transactionId,
        bool committed,
        IReadOnlyList<int> observedSourceShards,
        HybridLogicalClock terminalHlc,
        string originClusterId,
        CancellationToken cancellationToken)
    {
        using (LatticeOriginContext.With(originClusterId))
        using (LatticeHlcOverrideContext.With(terminalHlc))
        {
            var (physicalTreeId, _) = await GetRoutingAsync();
            var targets = await TerminalFanOutResolver.ResolveTransitiveAsync(
                grainFactory,
                physicalTreeId,
                observedSourceShards,
                cancellationToken);

            var tasks = new List<Task>(targets.Count);
            foreach (var target in targets)
            {
                tasks.Add(ApplyTerminalToShardAsync(
                    physicalTreeId, target, transactionId, committed, cancellationToken));
            }
            await Task.WhenAll(tasks);
        }
    }

    /// <summary>
    /// Per-shard terminal apply with a single stale-routing /
    /// stale-tree-alias retry, preserving the bounded retry semantics
    /// the cross-cluster replication apply path has always used for
    /// terminal marks. The resolver in
    /// <see cref="ApplyTxTerminalAsync"/> pre-fans the closure across
    /// every transitively-discovered destination, so each call here
    /// targets exactly one shard.
    /// </summary>
    private Task ApplyTerminalToShardAsync(
        string physicalTreeId,
        int shardIndex,
        Guid transactionId,
        bool committed,
        CancellationToken cancellationToken)
    {
        // Resolve the physical tree id on every retry attempt so that
        // after a stale-alias / stale-shard-map invalidation the loop
        // targets the freshly resolved physical tree, not the snapshot
        // captured at fan-out time. GetRoutingAsync hits the per-activation
        // cache on the steady-state path so this adds no per-call cost.
        return RetryOnStaleRoutingAsync(
            (self: this, grainFactory, transactionId, shardIndex, committed, cancellationToken),
            static async args =>
            {
                var (resolvedPhysicalTreeId, _) = await args.self.GetRoutingAsync();
                var shard = args.grainFactory.GetGrain<IShardRootGrain>($"{resolvedPhysicalTreeId}/{args.shardIndex}");
                await shard.AppendTxTerminalAsync(args.transactionId, args.committed, committedValues: null, args.cancellationToken);
            },
            cancellationToken);
    }
}
