using System.Runtime.InteropServices;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Operator-tooling partial for <see cref="Orleans.Lattice.BPlusTree.Grains.ShardRootGrain"/>. Fans the
/// leaf-projection rebuild and materialiser-lag queries across this
/// shard's leaf chain, mirroring the existing chain-walk used by
/// <see cref="ShardRootGrain.GetDiagnosticsAsync"/>.
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <inheritdoc />
    public async Task RebuildShardProjectionAsync(CancellationToken cancellationToken)
    {
        // Retained for wire compatibility with a caller from an older build
        // that has not adopted the bounded protocol. Drives the bounded walk to
        // completion inside this one call.
        string? cursor = null;
        while (true)
        {
            var page = await RebuildShardProjectionBoundedAsync(cursor, cancellationToken);
            if (page.ResumeFromInclusive is not { } next) return;
            cursor = next;
        }
    }

    /// <inheritdoc />
    // The stall ceiling can abandon this walk mid-chain, which is safe because
    // RebuildProjectionFromWalAsync is idempotent - it deactivates the leaf so
    // the projection is rebuilt lazily on its next activation, and rebuilding an
    // already-rebuilt leaf is a no-op. An abandoned continuation therefore
    // completes harmlessly unobserved, and an operator retries from the cursor
    // of the last page that returned. The pre-rebuild ordering below is what
    // keeps the walk resumable at all (issue 1972) and is unaffected by the
    // ceiling, which never interposes inside the loop.
    public Task<ShardProjectionRebuildPage> RebuildShardProjectionBoundedAsync(
        string? resumeFromInclusive,
        CancellationToken cancellationToken)
    {
        var scan = BeginScanPage(nameof(RebuildShardProjectionBoundedAsync));
        return GuardScanPageAsync(
            scan,
            RebuildShardProjectionBoundedCoreAsync(resumeFromInclusive, cancellationToken, scan));
    }

    private async Task<ShardProjectionRebuildPage> RebuildShardProjectionBoundedCoreAsync(
        string? resumeFromInclusive,
        CancellationToken cancellationToken,
        ScanPageWalk scan)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var pending = await PrepareForRebuildAsync();
        cancellationToken.ThrowIfCancellationRequested();

        scan.Phase = ScanPagePhase.Descent;
        var startLeafId = await ResolveWalkStartLeafAsync(resumeFromInclusive);
        if (startLeafId is null)
        {
            // Empty shard - no leaves to rebuild. Returning here matches
            // the diagnostics-walk semantics for a shard whose root has
            // never been assigned.
            return default;
        }

        // Hand-rolled rather than routed through BoundedLeafWalk, which is the
        // shared implementation every other bounded chain walk uses. The reason
        // is ordering: BoundedLeafWalk reads the sibling pointer, and the key
        // range it resumes from, AFTER the caller's per-leaf work. That is
        // right for a read walk and wrong here, because
        // RebuildProjectionFromWalAsync deactivates the leaf - so both reads
        // would land on a deactivated grain and force an immediate WAL replay
        // purely to obtain a cursor, turning the deliberately lazy rebuild into
        // an inline one. The combined call captures both BEFORE the rebuild
        // and returns them afterward without reactivation. The rules are
        // otherwise the shared ones: the same LeafWalkBudget, a key
        // cursor rather than a leaf id, and no stopping anywhere the walk
        // cannot name a resume position (issues 1955, 1972, 1973).
        scan.Phase = ScanPagePhase.LeafWalk;
        var leafId = startLeafId.Value;
        var rebuilt = 0;

        while (true)
        {
            StandDownIfCeilingFired(scan, leafId);
            cancellationToken.ThrowIfCancellationRequested();

            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId.GetGuidKey());

            // The leaf captures its link BEFORE retiring replay and resetting
            // the projection, then returns it from the same call.
            var link = await leaf.RebuildProjectionAndNextSiblingAsync();
            rebuilt++;
            var next = link.NextSibling;
            if (pending is not null && pending.NewLeaves.Exists(entry => entry.LeafId == next))
                next = null;
            var bounds = link.KeyRange;

            scan.Budget.RecordLeafVisited();

            // The duration budget now includes this leaf's reset. The captured
            // bounds still bank a key cursor without reactivating that leaf.
            // A dividing leaf still declares its old bound, behind its new sibling (#7102).
            var boundary = next is null || link.NextBeginsBelowHigh
                ? null
                : ResumeKeyFrom(bounds, resumeFromInclusive, null);

            if (next is null)
            {
                // Chain complete: no resume position, because there is nothing
                // left to resume.
                if (pending is not null)
                    rebuilt += await RebuildNewLeavesThatCannotOpenAsync(pending, cancellationToken);
                return new ShardProjectionRebuildPage { LeavesRebuilt = rebuilt };
            }

            if (boundary is not null && scan.Budget.ShouldYield())
            {
                // An older leaf does not say that it is dividing. This asks the next leaf, which is
                // not rebuilt yet, never the one that has just been deactivated.
                if (await BoundedLeafWalk.CanStopBeforeAsync(grainFactory, next.Value, boundary))
                {
                    return new ShardProjectionRebuildPage
                    {
                        LeavesRebuilt = rebuilt,
                        ResumeFromInclusive = boundary,
                    };
                }

                boundary = null;
            }

            // Bankable checkpoint (issue 2807). Safe to resume from precisely
            // because a projection rebuild is idempotent: a leaf rebuilt twice
            // replays the same WAL to the same projection state, so the worst
            // a re-read boundary costs is repeated work, never a wrong answer.
            if (boundary is not null)
            {
                PublishScanPagePartial(scan, new ShardProjectionRebuildPage
                {
                    LeavesRebuilt = rebuilt,
                    ResumeFromInclusive = boundary,
                });
            }

            // Either the budget is unspent, or it is spent at a leaf that
            // declares no usable high bound - in which case the walk keeps
            // going rather than stop somewhere it cannot resume from, which
            // would silently leave the rest of the shard unrebuilt.
            leafId = next.Value;
        }
    }

    /// <inheritdoc />
    public async Task<long> GetShardMaterialiserLagAsync(CancellationToken cancellationToken)
    {
        // Retained for wire compatibility with a caller from an older build
        // that has not adopted the bounded protocol. Drives the bounded walk to
        // completion inside this one call.
        var page = await GetShardMaterialiserLagBoundedAsync(null, cancellationToken);
        var heads = page.WalHeadOffsets;
        var minCheckpoint = page.MinCheckpointOffset;

        var cursor = page.ResumeFromInclusive;
        while (cursor is not null)
        {
            page = await GetShardMaterialiserLagBoundedAsync(cursor, cancellationToken);
            if (page.MinCheckpointOffset < minCheckpoint)
                minCheckpoint = page.MinCheckpointOffset;
            cursor = page.ResumeFromInclusive;
        }

        return ReduceMaterialiserLag(heads, minCheckpoint);
    }

    /// <summary>
    /// Reduces captured per-partition WAL heads and the chain-wide minimum
    /// projection checkpoint to a single shard lag figure.
    /// <para>
    /// A <paramref name="minCheckpoint"/> still at <see cref="long.MaxValue"/>
    /// means the walk visited no leaf at all, so no projection state exists and
    /// the heads themselves are the lag - the empty-shard answer.
    /// </para>
    /// </summary>
    internal static long ReduceMaterialiserLag(long[] walHeadOffsets, long minCheckpoint)
    {
        if (walHeadOffsets is null || walHeadOffsets.Length == 0) return 0;

        long total = 0;
        if (minCheckpoint == long.MaxValue)
        {
            foreach (var head in walHeadOffsets) total += head;
            return total;
        }

        foreach (var head in walHeadOffsets)
        {
            var lag = head - minCheckpoint;
            if (lag > 0) total += lag;
        }
        return total;
    }

    /// <inheritdoc />
    public Task<ShardMaterialiserLagPage> GetShardMaterialiserLagBoundedAsync(
        string? resumeFromInclusive,
        CancellationToken cancellationToken)
    {
        var scan = BeginScanPage(nameof(GetShardMaterialiserLagBoundedAsync));
        return GuardScanPageAsync(
            scan,
            GetShardMaterialiserLagBoundedCoreAsync(resumeFromInclusive, cancellationToken, scan));
    }

    private async Task<ShardMaterialiserLagPage> GetShardMaterialiserLagBoundedCoreAsync(
        string? resumeFromInclusive,
        CancellationToken cancellationToken,
        ScanPageWalk scan)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await PrepareForOperationAsync();
        cancellationToken.ThrowIfCancellationRequested();

        // WAL head is shared across every leaf in this shard's chain
        // but - under multi-partition WAL - is partitioned across
        // multiple ILeafReplayCoordinatorGrain activations. We capture
        // the head per partition and compute the per-shard lag as the
        // SUM of per-partition lags: each leaf's projection checkpoint
        // is also per-partition, and the operator-facing "how far
        // behind is this shard" number must reflect total replay work
        // outstanding across every partition (not just the deepest
        // one). Under the default single-partition shape the sum
        // collapses to the legacy scalar lag.
        //
        // Captured on the first batch only. Lag is head - checkpoint, so
        // re-reading a fresher head on a later batch would measure it against
        // checkpoints gathered earlier and inflate the figure by whatever the
        // tree committed mid-walk (issue 1972).
        long[] perPartitionHeads = [];
        if (resumeFromInclusive is null)
        {
            var resolved = await GetOptionsAsync();
            var partitionCount = Math.Max(1, resolved.WalPartitions);
            perPartitionHeads = await CapturePartitionHeadsAsync(partitionCount, cancellationToken);
        }

        scan.Phase = ScanPagePhase.Descent;
        var startLeafId = await ResolveWalkStartLeafAsync(resumeFromInclusive);
        if (startLeafId is null)
        {
            // Empty shard - no projection state exists, so the sum of
            // WAL heads IS the lag. Reported by leaving the minimum at
            // long.MaxValue, which the reducer reads as "no leaves".
            return new ShardMaterialiserLagPage
            {
                WalHeadOffsets = perPartitionHeads,
                MinCheckpointOffset = long.MaxValue,
            };
        }

        // Find the chain-walk minimum checkpoint across this batch's leaves;
        // the driver reduces the per-batch minima and subtracts from the heads.
        var minCheckpoint = long.MaxValue;

        scan.Phase = ScanPagePhase.LeafWalk;
        var walk = BoundedLeafWalk.FromResolvedStart(
            grainFactory,
            startLeafId,
            resumeFromInclusive,
            scan.Budget);

        while (walk.HasLeaf)
        {
            StandDownIfCeilingFired(scan, walk.CurrentLeafId!.Value);
            cancellationToken.ThrowIfCancellationRequested();

            // GetProjectionCheckpointOffsetAsync returns the legacy
            // scalar (partition 0) projection checkpoint; under multi-
            // partition the per-partition state lives on
            // ProjectionCheckpointOffsetsByPartition. For per-partition
            // accuracy we'd need a per-partition accessor on the leaf
            // grain - which isn't ship today and would be a separate
            // public-API expansion. As a conservative approximation the
            // legacy scalar (a lower bound on partition 0's actual
            // checkpoint) is treated as the floor across every
            // partition's min, yielding a slightly-overcounted lag
            // figure - which is the right direction for an operator
            // alarm signal (better to over-report lag than miss it).
            var page = await walk.CurrentLeaf.GetProjectionCheckpointAndNextSiblingAsync();
            var legacyCheckpoint = page.CheckpointOffset;
            if (legacyCheckpoint < minCheckpoint)
                minCheckpoint = legacyCheckpoint;

            if (!await walk.MoveNextAsync(page.Link)) break;

            // Bankable checkpoint (issue 2807). perPartitionHeads has to ride
            // along or a banked first batch loses the heads entirely and the
            // driver measures every checkpoint against nothing.
            if (walk.BankableResumeKey is { } boundary)
            {
                PublishScanPagePartial(scan, new ShardMaterialiserLagPage
                {
                    WalHeadOffsets = perPartitionHeads,
                    MinCheckpointOffset = minCheckpoint,
                    ResumeFromInclusive = boundary,
                });
            }
        }

        return new ShardMaterialiserLagPage
        {
            WalHeadOffsets = perPartitionHeads,
            MinCheckpointOffset = minCheckpoint,
            ResumeFromInclusive = walk.ResumeFromInclusive,
        };
    }

    /// <inheritdoc />
    public async Task<long[]> SnapshotWalHeadAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await PrepareForOperationAsync();
        cancellationToken.ThrowIfCancellationRequested();

        // Per-partition WAL-head capture: each partition's coordinator
        // returns its next-to-be-assigned offset. The snapshot leaf's
        // ReplayWalAsync drives a per-partition slice walk against the
        // same coordinator set, so the returned array is the canonical
        // "open snapshot at this moment" capture point for the
        // multi-partition zero-observable-writes cursor design. Under
        // the default single-partition shape this collapses to a
        // single-element array matching the pre-multi-partition
        // scalar shape exactly.
        var resolved = await GetOptionsAsync();
        var partitionCount = Math.Max(1, resolved.WalPartitions);
        return await CapturePartitionHeadsAsync(partitionCount, cancellationToken);
    }

    private Task<long[]> CapturePartitionHeadsAsync(int partitionCount, CancellationToken cancellationToken)
    {
        // Preserve the single-partition fast path; wider captures are independent
        // reads, issued only after the caller's prepare (and baseline freezes).
        if (partitionCount == 1)
            return CaptureSinglePartitionAsync();

        return BoundedFanOut.RunAsync(
            partitionCount, BoundedFanOut.DefaultWidth,
            async partition =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                return await grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{TreeId}/{partition}")
                    .GetHeadOffsetAsync(cancellationToken);
            },
            cancellationToken);

        async Task<long[]> CaptureSinglePartitionAsync()
        {
            cancellationToken.ThrowIfCancellationRequested();
            var head = await grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{TreeId}/0")
                .GetHeadOffsetAsync(cancellationToken);
            return [head];
        }
    }

    /// <inheritdoc />
    // Deliberately NOT work-bounded, and a resume budget is not a drop-in fix
    // (issue 1956). Issue 1961 settled on two mitigations that do not require
    // making the walk resumable, and both are applied here: the hard
    // end-to-end stall ceiling armed by the wrapper bounds the *hold*, and the
    // fold pass below is fanned out to cut the dominant cost.
    //
    // Do NOT "fix" this by capturing capturedHead first and freezing each leaf
    // AT it. That inversion is unsafe, not merely insufficient.
    // FreezeProjectionAsync always freezes at the leaf's OWN frontier - there
    // is no seam to freeze at a caller-supplied head - and
    // FoldTailOntoFrozenAsync folds only FORWARD over (frontier, capturedHead],
    // skipping any partition whose frontier already exceeds it. A leaf whose
    // head advanced past capturedHead before it was frozen would therefore have
    // post-capture writes baked into its frozen cache, the forward fold would
    // skip that partition, and those writes would be materialised into the
    // baseline: the exact zero-observable-writes violation this design exists to
    // prevent, failing silently rather than erroring. CRDT and LWW folds are not
    // invertible, so there is no rewind. See the class doc on LeafBaselineFreeze
    // (which names the same "overshooting re-freeze past capturedHead" hazard)
    // and issue 1961.
    public Task<SnapshotBaselineCaptureResult> CaptureSnapshotBaselineAsync(
        Guid token,
        CancellationToken cancellationToken) =>
        CaptureSnapshotBaselineEntryAsync(token, decisionGate: null, cancellationToken);

    /// <inheritdoc />
    public Task<SnapshotBaselineCaptureResult> CaptureGatedSnapshotBaselineAsync(
        Guid token,
        SnapshotDecisionGate decisionGate,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(decisionGate);
        return CaptureSnapshotBaselineEntryAsync(token, decisionGate, cancellationToken);
    }

    private Task<SnapshotBaselineCaptureResult> CaptureSnapshotBaselineEntryAsync(
        Guid token,
        SnapshotDecisionGate? decisionGate,
        CancellationToken cancellationToken)
    {
        if (token == Guid.Empty)
            throw new ArgumentException("Snapshot baseline token must not be empty.", nameof(token));

        // Armed before the first await, like every other bounded entry point on
        // this grain, so the ceiling covers the whole hold rather than starting
        // after the prologue. Only the HARD ceiling is in force here: the core
        // never samples the cooperative per-page budget, because this walk has
        // nowhere it can stop and resume from. Abandoning it is nonetheless safe
        // - the capture is read-only right up to the closing SeedAsync, so
        // nothing is half-applied, and the failed open is simply retried with a
        // fresh baseline token.
        var scan = BeginScanPage(nameof(CaptureSnapshotBaselineAsync));
        return GuardScanPageAsync(
            scan,
            CaptureSnapshotBaselineCoreAsync(token, decisionGate, cancellationToken, scan));
    }

    private async Task<SnapshotBaselineCaptureResult> CaptureSnapshotBaselineCoreAsync(
        Guid token,
        SnapshotDecisionGate? decisionGate,
        CancellationToken cancellationToken,
        ScanPageWalk scan)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await PrepareForOperationAsync();
        cancellationToken.ThrowIfCancellationRequested();

        // Resolved synchronously and up front, so the fan-out costs no registry
        // round trip inside the window the stall ceiling bounds.
        var foldConcurrency = optionsResolver.GetSnapshotBaselineFoldConcurrency(TreeId);

        // Pass 1 (freeze): walk this shard's leaf chain and freeze each leaf's
        // committed cache, per-partition projection frontier, and in-flight
        // prepared sagas. Reading the next-sibling pointer before the freeze is
        // unnecessary here (the freeze is read-only and does not deactivate the
        // leaf), but we keep the leaf handle alongside its freeze so the fold
        // pass can target the exact same leaf with the uniform capturedHead.
        scan.Phase = ScanPagePhase.Descent;
        var leftmostId = await GetLeftmostLeafIdAsync();
        var frozen = new List<(IBPlusLeafGrain Leaf, LeafBaselineFreeze Freeze)>();
        var walk = new AtomicLeafWalk(nameof(CaptureSnapshotBaselineAsync));
        if (leftmostId is not null)
        {
            scan.Phase = ScanPagePhase.LeafWalk;
            var leafId = leftmostId.Value;
            while (true)
            {
                StandDownIfCeilingFired(scan, leafId);
                cancellationToken.ThrowIfCancellationRequested();
                var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId.GetGuidKey());
                // Freeze and sibling pointer in one turn; the freeze is read-only,
                // so the pointer is the one a separate call would have read.
                var page = await leaf.FreezeProjectionAndNextSiblingAsync(cancellationToken);
                frozen.Add((leaf, page.Freeze));
                walk.RecordLeafVisited();
                scan.Budget.RecordLeafVisited();

                var next = page.NextSibling;
                if (next is null)
                    break;
                leafId = next.Value;
            }
        }

        // Capture capturedHead AFTER every freeze has returned. Because each
        // freeze happened earlier in wall-clock than this head read,
        // head_now >= head_at_freeze >= frontier_at_freeze for every leaf and
        // partition, so frontier_p <= capturedHead_p uniformly with no
        // overshoot. That domination, not the exclusive hold, is what makes the
        // baseline a single consistent point: a leaf frozen early still receives
        // every write in [frontier, capturedHead] back from its tail fold, so
        // the materialised baseline equals the shard's state at capturedHead
        // however long the walk took and however many writes landed during it.
        // The uniform head also keeps a cross-leaf saga atomic WITHIN this
        // shard: a terminal beyond capturedHead leaves its saga pending on every
        // leaf of this shard the saga touched. Across shards that is not enough
        // (each shard captures at its own moment, and a saga's terminal
        // broadcast is one append per shard), so a gated capture resolves every
        // still-pending bucket against the capture's single decision snapshot
        // in the fold (issue #4485).
        var capturedHead = await SnapshotWalHeadAsync(cancellationToken);

        // Pass 2 (fold + union): fold each leaf's own (frontier, capturedHead]
        // tail on top of its frozen cache and union the results. Leaves own
        // disjoint key ranges, so a collision here can only be a donor-orphan
        // duplicate left behind by an adaptive split, or what a batch that was
        // open at a division prepared on the donor: FoldRowsIntoUnion says which
        // row counts (the snapshot leaf's read-time IsKeyOwned filter then drops
        // the orphan for the non-owning shard).
        //
        // The folds are fanned out because, unlike the chain walk above, this
        // pass is order-independent: every fold targets an already-captured head
        // and is a self-contained per-leaf call. Results are nonetheless
        // CONSUMED in strict leaf-chain order, so the union - including the
        // tie-breaking of the merge-mode adoption rule below, which is written
        // against a single accumulating pass - is byte-for-byte identical to a
        // serial fold. Only the dispatch schedule changes.
        //
        // The window is a ring buffer rather than a semaphore so that completed
        // -but-unconsumed results are bounded too: a plain gate would let folds
        // run arbitrarily far ahead of a slow leaf at the head of the chain and
        // pile every folded row set up in memory alongside the union.
        //
        // The union itself is a flat hash map carrying the per-key merge mode
        // alongside the value, and the ordinal ordering the baseline is
        // materialised in is imposed by one final key sort. A SortedDictionary
        // would instead allocate a red-black node per key and walk the tree
        // twice per row (once to probe, once to store), on top of a second hash
        // store into a parallel mode map and a third hash read to recover the
        // mode at materialise time. Folding the three keyed operations into one
        // single-probe write and sorting once at the end is output-identical:
        // both orders are ascending under StringComparer.Ordinal over a
        // distinct key set.
        //
        // Leaves own disjoint key ranges, so the union's final size is very
        // close to (leaf count x rows per leaf). Sizing it from the first
        // consumed leaf's row count therefore lands the backing store in one
        // shot instead of walking a grow-and-rehash chain - which matters more
        // here than for a typical map, because the value is a wide value tuple,
        // so every rehash copies it again. A red-black tree pays no grow chain
        // (each node is allocated once), so without this hint the flat map
        // trades bytes for the time it saves; with it, it wins on both.
        scan.Phase = ScanPagePhase.BaselineFold;
        var union = new Dictionary<string, (LwwValue<byte[]> Value, LatticeMergeMode? Mode)>(
            StringComparer.Ordinal);
        if (frozen.Count > 0)
        {
            var kinds = new SnapshotProjectionFolder(TreeId, context.ActivationServices?.GetService<CrdtShapeRegistry>() ?? new(), context.ActivationServices?.GetService<ILatticeEnvelopeCodec>(), MetricTreeId) { DeclaredKind = DeclaredMergeMode() };
            var window = Math.Min(foldConcurrency, frozen.Count);
            var inFlight = new Task<IReadOnlyList<LeafSnapshotRow>>[window];
            for (var i = 0; i < window; i++)
                inFlight[i] = FoldLeafTailAsync(i);

            try
            {
                var sized = false;
                for (var i = 0; i < frozen.Count; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    // The non-recording overload on purpose (issue 2365): this
                    // pass is fanned out, so no single leaf is "the read in
                    // flight", and the ordinal freshness test cannot work here
                    // because the fold pass never advances LeavesVisited.
                    StandDownIfCeilingFired(scan);
                    var slot = i % window;
                    var rows = await inFlight[slot];

                    var dispatch = i + window;
                    inFlight[slot] = dispatch < frozen.Count
                        ? FoldLeafTailAsync(dispatch)
                        : CompletedNoRows;

                    if (!sized)
                    {
                        sized = true;
                        // Bounded so a single oversized first leaf cannot
                        // reserve an unreasonable amount on behalf of leaves
                        // that turn out small.
                        var estimate = Math.Min((long)rows.Count * frozen.Count, SnapshotUnionCapacityHintLimit);
                        if (estimate > 0)
                            union.EnsureCapacity((int)estimate);
                    }

                    FoldRowsIntoUnion(rows, union, kinds);
                }
            }
            catch
            {
                // One fold faulting (or a cancellation) abandons the rest of the
                // window. They are read-only calls, so abandoning them is safe,
                // but their faults must still be observed or they surface later
                // as TaskScheduler.UnobservedTaskException on a finalizer thread,
                // attributed to nothing.
                ObserveOutstandingFolds(inFlight);
                throw;
            }
        }

        // Reported once for the WHOLE hold, both passes included. The fold pass
        // dominates, so timing only the chain walk would under-report the hold
        // this diagnostic exists to surface.
        walk.ReportIfSlow(logger, context.GrainId);

        var orderedKeys = new string[union.Count];
        union.Keys.CopyTo(orderedKeys, 0);
        Array.Sort(orderedKeys, OrdinalStringOrder.Comparison);

        var materialised = new List<LeafSnapshotRow>(orderedKeys.Length);
        long rowBytes = 0;
        foreach (var key in orderedKeys)
        {
            var (value, mergeMode) = union[key];
            materialised.Add(new LeafSnapshotRow(key, value, mergeMode));
            rowBytes += LeafEntryCache.EntryBytes(key, value.IsTombstone ? null : value.Value);
        }

        var baseline = new SnapshotShardBaseline
        {
            Rows = materialised,
            CapturedHeadPerPartition = capturedHead,
            CapturedAtTicks = DateTime.UtcNow.Ticks,
            RowBytes = rowBytes,
        };

        // Issue #916: seed the materialised baseline directly into the transient
        // per-shard snapshot leaf the cursor will reach, in memory, instead of
        // writing it to durable storage here. A snapshot that drains in a single
        // page never touches the durable store at all (no capture-time write, no
        // close-time delete). The leaf flushes the baseline to
        // ISnapshotBaselineStorageGrain lazily, only once the owning cursor's
        // first page returns HasMore = true (EnsurePersistedAsync), so any cursor
        // that survives past page 1 still has a durable baseline before the
        // client ever sees a continuation token.
        var snapshotLeaf = grainFactory.GetGrain<ISnapshotLeafGrain>(
            SnapshotLeafGrain.BuildBaselineKey(TreeId, ShardIndex, token));
        await snapshotLeaf.SeedAsync(TreeId, ShardIndex, baseline, token, cancellationToken);

        return new SnapshotBaselineCaptureResult(capturedHead, materialised.Count);

        Task<IReadOnlyList<LeafSnapshotRow>> FoldLeafTailAsync(int index)
        {
            var (leaf, freeze) = frozen[index];
            return decisionGate is null
                ? leaf.FoldTailOntoFrozenAsync(freeze, capturedHead, cancellationToken)
                : leaf.FoldTailOntoFrozenGatedAsync(freeze, capturedHead, decisionGate, cancellationToken);
        }
    }

    /// <summary>
    /// A shared already-completed empty fold result, so draining the tail of the
    /// fan-out window allocates nothing.
    /// </summary>
    private static readonly Task<IReadOnlyList<LeafSnapshotRow>> CompletedNoRows =
        Task.FromResult<IReadOnlyList<LeafSnapshotRow>>([]);

    /// <summary>
    /// Marks every still-outstanding fold in an abandoned fan-out window as
    /// observed. The folds are read-only, so leaving them running is harmless,
    /// but an unobserved faulted <see cref="Task"/> is not: it is re-raised on a
    /// finalizer thread as <see cref="TaskScheduler.UnobservedTaskException"/>,
    /// long after the call it belonged to, with no context attached.
    /// </summary>
    private static void ObserveOutstandingFolds(Task<IReadOnlyList<LeafSnapshotRow>>[] folds)
    {
        foreach (var fold in folds)
        {
            if (fold.IsCompleted)
            {
                _ = fold.Exception;
                continue;
            }

            _ = fold.ContinueWith(
                static completed => _ = completed.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
    }

    /// <summary>
    /// Ceiling on the snapshot union's capacity hint, so an atypically large
    /// first leaf cannot reserve an unreasonable backing store on behalf of the
    /// rest. Above this the union simply grows as before.
    /// </summary>
    private const int SnapshotUnionCapacityHintLimit = 1 << 20;

    /// <summary>
    /// Folds one leaf's rows into the cross-leaf snapshot union with a single
    /// hash probe per row.
    /// </summary>
    /// <param name="rows">The leaf's rows. The leaves come in the order of the chain.</param>
    /// <param name="union">What the leaves before it have.</param>
    /// <param name="kinds">Adds a change to a counter, set or map. Without it the newer row counts alone.</param>
    /// <remarks>
    /// Synchronous by necessity: <c>ref</c> locals - and therefore
    /// <see cref="CollectionsMarshal.GetValueRefOrAddDefault{TKey,TValue}"/> -
    /// are not permitted inside an <c>async</c> method, so the row loop is
    /// lifted out of <see cref="CaptureSnapshotBaselineAsync"/>. Nothing here
    /// mutates <paramref name="union"/> other than through the returned slot,
    /// so the reference stays valid for the whole of each iteration.
    /// <para>
    /// Internal rather than private so the microbenchmark suite can measure the
    /// real production fold rather than a transcription of it.
    /// </para>
    /// </remarks>
    internal static void FoldRowsIntoUnion(
        IReadOnlyList<LeafSnapshotRow> rows,
        Dictionary<string, (LwwValue<byte[]> Value, LatticeMergeMode? Mode)> union,
        SnapshotProjectionFolder? kinds = null)
    {
        for (var i = 0; i < rows.Count; i++)
        {
            var row = rows[i];
            ref var slot = ref CollectionsMarshal.GetValueRefOrAddDefault(union, row.Key, out var existed);
            if (!existed)
            {
                slot = (row.Value, row.MergeMode);
                continue;
            }

            // A division moves keys to a later leaf of the chain. The earlier one can still hold what an open batch prepared for them, and adds it to nothing.
            if (slot.Value.Timestamp == row.Value.Timestamp)
            {
                // The later leaf has added the same change to the key's value.
                slot = (row.Value, row.MergeMode);
                continue;
            }

            if (slot.Value.Timestamp > row.Value.Timestamp && slot.Mode is { } kind && kind != LatticeMergeMode.LwwRegister
                && kinds?.AddedTo(row.Value, slot.Value, kind) is { } sum)
            {
                // The later leaf lacks the change.
                slot.Value = sum;
                continue;
            }

            var merged = LwwValue<byte[]>.Merge(slot.Value, row.Value);
            // On a donor-orphan collision the per-key merge mode must follow
            // whichever value the LWW merge kept. If the incoming row won (its
            // timestamp is the survivor), adopt its mode - including a null
            // mode, which clears the stored one; otherwise leave the existing
            // mode untouched.
            var mode = ReferenceEquals(merged.Value, row.Value.Value)
                || merged.Timestamp.Equals(row.Value.Timestamp)
                ? row.MergeMode
                : slot.Mode;
            slot = (merged, mode);
        }
    }
}
