using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// adaptive split surface for the shard root.
/// <para>
/// During an adaptive split, the source shard <c>S</c> participates in three
/// hot-path behaviours driven by the persisted
/// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.SplitInProgress"/>:
/// </para>
/// <list type="number">
/// <item><description>
/// In <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.BeginShadowWrite"/>, <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Drain"/>,
/// or <see cref="ShardSplitPhase.Swap"/>, every successful write to a key in a
/// moved virtual slot is mirrored to the target shard <c>T</c> via
/// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.MergeManyAsync"/> with the original HLC, so that
/// CRDT LWW guarantees convergence regardless of interleaving with the
/// background drain.
/// </description></item>
/// <item><description>
/// In <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Reject"/>, every operation on a moved-slot
/// key throws <see cref="StaleShardRoutingException"/>, signalling the
/// caller's <c>LatticeGrain</c> to refresh its cached <see cref="ShardMap"/>
/// and retry against the new owner.
/// </description></item>
/// <item><description>
/// The target shard <c>T</c> never holds a <see cref="ShardSplitInProgress"/>
/// record, so neither hook fires there - this naturally prevents recursive
/// shadow-forwarding when <c>T</c> receives the mirrored
/// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.MergeManyAsync"/> call. A defensive check in
/// <see cref="TryResolveSplitShadowTarget"/> still guards against pathological
/// configurations where <c>T == S</c>.
/// </description></item>
/// </list>
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>Lazily-parsed physical shard index from this grain's key (<c>{treeId}/{shardIndex}</c>).</summary>
    private int? _myShardIndex;

    /// <summary>Returns this shard root's physical shard index parsed from its grain key.</summary>
    private int MyShardIndex
    {
        get
        {
            if (_myShardIndex is { } cached) return cached;
            var key = context.GrainId.Key.ToString()!;
            _myShardIndex = ParseShardGrainKey(key).shardIndex;
            return _myShardIndex.Value;
        }
    }

    /// <inheritdoc />
    public async Task BeginSplitAsync(int targetShardIndex, int[] movedSlots, int virtualShardCount)
    {
        ArgumentNullException.ThrowIfNull(movedSlots);
        if (virtualShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");
        if (targetShardIndex == MyShardIndex)
            throw new ArgumentException("Target shard index must differ from this shard.", nameof(targetShardIndex));
        if (movedSlots.Length == 0)
            throw new ArgumentException("At least one virtual slot must be moved.", nameof(movedSlots));

        // A retired shard is a routing tombstone and can never be a migration
        // source again. Refuse it as a refusal, not a stale-routing fault, so
        // the split and consolidation coordinators unwind the intent they
        // persisted instead of retrying a call that can never succeed.
        if (state.State.IsRetired)
            throw new InvalidOperationException(
                $"Shard {MyShardIndex} has been retired by an online consolidation and cannot be a migration source.");

        // A receiver snapshot bootstrap is draining into the tree (issue #4526).
        // Its read fence covers exactly the shards that existed when it was armed,
        // so a migration opened now would move keys onto a shard the fence never
        // reached. The bootstrap reads every shard's migration record only after
        // arming, and this check runs on the same activation as the fence write,
        // so whichever of the two comes second sees the other. A coordinator
        // re-asserting a window it already opened is let through: that window
        // predates the fence, and the bootstrap waits for it to finish.
        if (state.State.BootstrapReadFenced
            && !(state.State.SplitInProgress is { } opened
                && HasSameAim(opened, targetShardIndex, movedSlots, virtualShardCount)))
            throw new InvalidOperationException(
                $"Shard {MyShardIndex} cannot be a migration source while a snapshot bootstrap is draining into the tree.");

        // The name is for this shard's record, not for the calls it makes below.
        var foldOperationId = LatticeFoldOperationContext.Current;
        using var unnamed = LatticeFoldOperationContext.With(null);

        await PrepareForOperationAsync();
        await EnsureNoRowIsOnReplacedRootAsync(forAsLongAsItTakes: true);

        var existing = state.State.SplitInProgress;
        if (existing is not null && HasSameAim(existing, targetShardIndex, movedSlots, virtualShardCount))
        {
            // Idempotent re-entry: a coordinator re-asserting the window it
            // already owns after a crash between persisting intent and
            // reaching this shard.
            if (existing.Phase == ShardSplitPhase.BeginShadowWrite || existing.Phase == ShardSplitPhase.Drain)
            {
                // The record may have lost the fold's name on an earlier version (issue #6987).
                if (foldOperationId is not null && existing.OperationId != foldOperationId)
                {
                    var renamed = existing with { OperationId = foldOperationId };
                    NoteStructuralRoutingChange(); // #5876
                    state.State.SplitInProgress = renamed;
                    try
                    {
                        await WriteShardStateAsync();
                    }
                    catch
                    {
                        NoteStructuralRoutingChange(); // #5876
                        state.State.SplitInProgress = existing;
                        throw;
                    }

                    existing = renamed;
                }

                // Epic #5605, member 2: a re-asserted window re-opens its marker,
                // which also opens one a migration begun with the gate closed lacks.
                await OpenMigrationHandOffAsync(existing);
                return;
            }
        }
        else if (existing is not null)
        {
            // A shard carries exactly one migration record, and both an
            // adaptive split and an online consolidation open their
            // shadow-write window through this method. Silently re-aiming the
            // record at a second target loses acknowledged writes: the
            // in-flight migration's slots stop being shadow-forwarded to its
            // target, its reject-phase freeze then fences the *other*
            // migration's slots instead of its own, and CompleteSplitAsync
            // promotes the wrong slot set into MovedAwaySlots - so the shard
            // keeps accepting and serving writes on slots the routing map has
            // already handed to someone else, orphaning them.
            //
            // Refusing is the contract both coordinators already document and
            // both callers already handle. It is enforced here rather than in
            // the callers because this grain is non-reentrant, so the check
            // and the write happen in one turn and no caller-side
            // check-then-act window can slip between them.
            throw new InvalidOperationException(
                $"Shard {MyShardIndex} of tree '{TreeId}' already has a migration in progress to shard {existing.ShadowTargetShardIndex} (phase {existing.Phase}); it cannot be re-aimed at shard {targetShardIndex} until that migration completes or is aborted.");
        }

        // Defensive: validate every slot is in [0, virtualShardCount).
        for (int i = 0; i < movedSlots.Length; i++)
        {
            if (movedSlots[i] < 0 || movedSlots[i] >= virtualShardCount)
                throw new ArgumentOutOfRangeException(nameof(movedSlots),
                    $"Slot {movedSlots[i]} is outside [0, {virtualShardCount}).");
        }

        var sorted = (int[])movedSlots.Clone();
        Array.Sort(sorted);

        NoteStructuralRoutingChange(); // #5876
        state.State.SplitInProgress = new ShardSplitInProgress
        {
            Phase = ShardSplitPhase.BeginShadowWrite,
            ShadowTargetShardIndex = targetShardIndex,
            MovedSlots = sorted,
            VirtualShardCount = virtualShardCount,
            OperationId = foldOperationId,
        };
        await WriteShardStateAsync();

        // Epic #5605, member 2: the migration's hand-off marker opens on the target
        // before the coordinator's drain or any shadow-forward reaches it.
        await OpenMigrationHandOffAsync(state.State.SplitInProgress);
    }

    /// <inheritdoc />
    public async Task SealMovedSlotsAndEnterRejectAsync(int[] sortedMovedSlots, int virtualShardCount)
    {
        await MarkLeavesMovedAwayAsync(sortedMovedSlots, virtualShardCount);
        await EnterRejectPhaseAsync();
    }

    /// <inheritdoc />
    public async Task EnterRejectPhaseAsync()
    {
        var sip = state.State.SplitInProgress;
        if (sip is null)
            return;
        // Epic #5605, member 2: every resume path opens the marker before its next
        // admission (rule 1); idempotent, and a recorded close is never reopened.
        await OpenMigrationHandOffAsync(sip);
        if (sip.Phase == ShardSplitPhase.Reject || sip.Phase == ShardSplitPhase.Complete)
            return;

        NoteStructuralRoutingChange(); // #5876
        state.State.SplitInProgress = sip with { Phase = ShardSplitPhase.Reject };
        await WriteShardStateAsync();
    }

    /// <inheritdoc />
    public async Task CompleteSplitAsync()
    {
        if (state.State.SplitInProgress is null)
            return;

        // Promote the just-completed split's moved slots to the permanent
        // MovedAwaySlots set so that future reads/writes from stale
        // LatticeGrain activations continue to throw StaleShardRoutingException
        // and refresh their cached ShardMap. Without this, after Complete
        // clears SplitInProgress, a stale [StatelessWorker] activation that
        // never observed the reject phase would route reads to this shard
        // indefinitely and return orphaned old values for moved slots.
        var sip = state.State.SplitInProgress;

        // Epic #5605, member 2: admission for the moved slots stopped at the reject
        // phase and the drain has finished, so the close re-claims this shard's
        // routing generation and records the heads on the target's marker. A failure
        // propagates with the migration record intact, so the completion is re-driven.
        await OpenMigrationHandOffAsync(sip);
        await CloseMigrationHandOffAsync(sip);

        var moved = state.State.MovedAwaySlots;
        foreach (var slot in sip.MovedSlots)
        {
            moved[slot] = sip.ShadowTargetShardIndex;
        }
        state.State.MovedAwayVirtualShardCount = sip.VirtualShardCount;
        NoteStructuralRoutingChange(); // #5876
        state.State.SplitInProgress = null;
        await WriteShardStateAsync();
    }

    /// <inheritdoc />
    public Task<bool> IsSplittingAsync() => Task.FromResult(state.State.SplitInProgress is not null);

    /// <inheritdoc />
    public Task<int?> GetMigrationTargetShardIndexAsync()
        => Task.FromResult(state.State.SplitInProgress?.ShadowTargetShardIndex);

    /// <summary>
    /// Hot-path write gate. Throws <see cref="StaleShardRoutingException"/>
    /// when (a) the shard is in <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Reject"/> and
    /// <paramref name="key"/> hashes to a moved virtual slot of the active
    /// split, or (b) <paramref name="key"/> hashes to a slot in
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/> from a previously-completed
    /// split. No-op otherwise.
    /// <para>
    /// Writes at <see cref="ShardSplitPhase.Swap"/> are intentionally
    /// admitted: the source's local write is mirrored to the new owner via
    /// the shadow-forward pipeline, keeping both sides consistent through
    /// the swap -> reject transition. Only the
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Reject"/> phase actively rejects writes
    /// on moved slots (because at that point the source has stopped
    /// accepting new mirrored work).
    /// </para>
    /// <para>
    /// (b) lets the prepares of an admitted shard fold through (issue #6987).
    /// </para>
    /// </summary>
    private void ThrowIfRejectedForKey(string key)
    {
        ThrowIfWriteFenced();
        ThrowIfMovedForKey(key);
    }

    private void ThrowIfMovedForKey(string key)
    {
        var sip = state.State.SplitInProgress;
        if (sip is not null && sip.Phase == ShardSplitPhase.Reject)
        {
            var slot = ShardMap.GetVirtualSlot(key, sip.VirtualShardCount);
            if (sip.IsMovedSlot(slot))
                throw new StaleShardRoutingException(MyShardIndex, sip.ShadowTargetShardIndex, slot);
        }

        var moved = state.State.MovedAwaySlots;
        if (moved.Count > 0 && state.State.MovedAwayVirtualShardCount is { } vsc)
        {
            var slot = ShardMap.GetVirtualSlot(key, vsc);
            if (moved.TryGetValue(slot, out var target) && !IsAdmittedFoldPrepare(key, slot, vsc))
                throw new StaleShardRoutingException(MyShardIndex, target, slot);
        }
    }

    /// <summary>
    /// Hot-path batch-write gate for the common
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.SetManyAsync"/> /
    /// <c>SetManyWherePredicateAsync</c> entry shape. Throws on the first
    /// entry key that maps to a moved virtual slot during the reject phase
    /// or to a slot already in
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/>,
    /// and is a no-op when neither condition holds. Iterates the entry keys
    /// directly rather than through a <c>Select(e =&gt; e.Key)</c>
    /// projection, so the steady-state (no split, no moved slots) call
    /// allocates no <c>SelectListIterator</c>. See
    /// <see cref="ThrowIfRejectedForKey"/> for the rationale on excluding
    /// <see cref="ShardSplitPhase.Swap"/>.
    /// </summary>
    private void ThrowIfRejectedForAnyKey(List<KeyValuePair<string, byte[]>> entries)
    {
        ThrowIfWriteFenced();

        var sip = state.State.SplitInProgress;
        var rejectActive = sip is not null && sip.Phase == ShardSplitPhase.Reject;
        var moved = state.State.MovedAwaySlots;
        var movedActive = moved.Count > 0 && state.State.MovedAwayVirtualShardCount is not null;
        if (!rejectActive && !movedActive) return;

        var movedVsc = state.State.MovedAwayVirtualShardCount ?? 0;
        for (int i = 0; i < entries.Count; i++)
        {
            var key = entries[i].Key;
            if (rejectActive)
            {
                var slot = ShardMap.GetVirtualSlot(key, sip!.VirtualShardCount);
                if (sip.IsMovedSlot(slot))
                    throw new StaleShardRoutingException(MyShardIndex, sip.ShadowTargetShardIndex, slot);
            }
            if (movedActive)
            {
                var slot = ShardMap.GetVirtualSlot(key, movedVsc);
                if (moved.TryGetValue(slot, out var target))
                    throw new StaleShardRoutingException(MyShardIndex, target, slot);
            }
        }
    }

    /// <summary>
    /// The write-path reject gate for a merge batch: applies
    /// <see cref="ThrowIfRejectedForKey"/> to each key, after the same cheap
    /// no-split, no-moved-slots short-circuit as the batch gate.
    /// </summary>
    private void ThrowIfRejectedForAnyMergeKey(Dictionary<string, LwwValue<byte[]>> entries)
    {
        ThrowIfWriteFenced();
        if (state.State.SplitInProgress is null && state.State.MovedAwaySlots.Count == 0)
            return;

        foreach (var key in entries.Keys)
            ThrowIfRejectedForKey(key);
    }

    /// <summary>
    /// Passes on the tombstones another shard's finalise drain brought for slots this shard has
    /// itself given away since, or is giving away (#6963). That drain can carry a range delete
    /// the source took after its last drain before the flip, and nothing else would take it
    /// further. Awaited, so the drain is not finished before the slot's owner has it.
    /// </summary>
    /// <remarks>
    /// <b>Tombstones only.</b> The drain sends every live row again too, and by then the slot's
    /// owner may have deleted and compacted it, so a live row passed on could come back; a
    /// tombstone cannot bring anything back. A live row needs no forwarding: it reached this
    /// shard before the flip, so this shard's own migration took it along.
    /// <para>
    /// <b>Only for a finalise drain, so it cannot loop or deadlock.</b> The source's migration
    /// record names this shard until the drain ends, and no fold starts on a shard so named.
    /// The slots this shard gives away therefore go to shards that have not given them back.
    /// An import of a fold's earlier drains, which may come from the very shard the slot was
    /// given to, never gets here: a fold's survivor reclaims the slots before it finalises.
    /// </para>
    /// <para>
    /// <b>Only one this shard has taken itself (#7067).</b> A row this shard wrote is newer than
    /// anything the source sends, whatever the stamps say, and keeps its place here. The slot's
    /// owner has that row as a copy and goes by the stamps, so the tombstone would replace it
    /// there. One that was taken has also moved this shard's clock, so no later write is below it.
    /// </para>
    /// </remarks>
    private async Task ForwardLateTombstonesAsync(Dictionary<string, LwwValue<byte[]>> entries)
    {
        if (state.State.SplitInProgress is null && state.State.MovedAwaySlots.Count == 0)
            return;

        List<string>? late = null;
        foreach (var (key, row) in entries)
        {
            if (row.IsTombstone && TryResolveSplitShadowTarget(key) is not null)
                (late ??= []).Add(key);
        }

        if (late is null)
            return;

        var held = new Dictionary<string, LwwEntry>(late.Count);
        await ReadAppliedRowsAsync(late, held);
        Dictionary<IShardRootGrain, List<LwwEntry>> byOwner = [];
        foreach (var (key, row) in held)
        {
            if (!row.IsTombstone || row.Timestamp != entries[key].Timestamp
                || TryResolveSplitShadowTarget(key) is not { } owner)
                continue;

            if (!byOwner.TryGetValue(owner, out var batch))
                byOwner[owner] = batch = [];
            batch.Add(row);
        }

        foreach (var (owner, batch) in byOwner)
        {
            await ForwardWithDeadlineAsync(() => CopyBatch.SendAsync(batch, batch.Count, rows => owner.MergeManyAsync(rows, isCrossShardMigration: true)));
        }
    }

    /// <summary>
    /// Forwards the rows a merge just stored for keys in a split's moved
    /// slots to the split destination, at their own stamps, as the write paths
    /// do (<see cref="ForwardLocalWriteToShadowIfNeededAsync"/>). Awaited
    /// before the merge returns, so a row this shard accepted reaches the
    /// destination before the shard starts refusing the slot and the final
    /// drain can no longer be the only copy (issue #4522).
    /// </summary>
    private async Task ForwardMergedRowsToSplitShadowIfNeededAsync(IEnumerable<string> keys)
    {
        if (state.State.SplitInProgress is null && state.State.MovedAwaySlots.Count == 0)
            return;

        foreach (var key in keys)
        {
            var target = TryResolveSplitShadowTarget(key);
            if (target is null) continue;

            var leafId = RootIsLeafTyped
                ? state.State.RootNodeId!.Value
                : await TraverseToLeafAsync(key);
            var raw = await grainFactory.GetGrain<IBPlusLeafGrain>(leafId).GetRawEntryAsync(key);
            if (raw is null) continue;

            await ForwardWithDeadlineAsync(() =>
                CopyBatch.SendAsync(raw.Value, rows => target.MergeManyAsync(rows, isCrossShardMigration: true)));
        }
    }

    /// <summary>
    /// Read-path gate. Throws <see cref="StaleShardRoutingException"/> as
    /// soon as a split has advanced to <see cref="ShardSplitPhase.Swap"/>
    /// (the registry's <see cref="ShardMap"/> has been swapped to the new
    /// owner) or later, and <paramref name="key"/> hashes to a moved slot.
    /// Also fires for slots in <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/>
    /// from a previously-completed split.
    /// <para>
    /// The gate is wider than the write-side
    /// <see cref="ThrowIfRejectedForKey"/> because reads carry a real
    /// orphan-visibility hazard the write path does not: a stale-routed
    /// read against the source returns the source's <c>Entries[K]</c>
    /// snapshot from the moment of last mirrored write, and the
    /// <c>LeafCacheGrain</c> happily warms with and serves that snapshot
    /// indefinitely. By rejecting at Swap, the read forces
    /// <c>LatticeGrain.GetAsyncCore</c> to invalidate its cached shard
    /// map and retry against the new owner T, which holds the
    /// authoritative copy.
    /// </para>
    /// <para>
    /// Matches the scan-side gate <see cref="IsSlotMovedAway"/> /
    /// <see cref="TryGetMovedAwaySlot"/>, which already filters
    /// moved-away slots from <see cref="ShardSplitPhase.Swap"/> onward.
    /// </para>
    /// </summary>
    private void ThrowIfMovedAwayForReadKey(string key)
    {
        var sip = state.State.SplitInProgress;
        if (sip is not null
            && (sip.Phase == ShardSplitPhase.Swap
                || sip.Phase == ShardSplitPhase.Reject))
        {
            var slot = ShardMap.GetVirtualSlot(key, sip.VirtualShardCount);
            if (sip.IsMovedSlot(slot))
            {
#if LATTICE_DIAG
                // [DIAG] trace read-gate throw via SplitInProgress.
                DiagSink.Write($"[DIAG shard-read-gate-throw-sip] shardIdx={MyShardIndex} key={key} slot={slot} target={sip.ShadowTargetShardIndex} phase={sip.Phase}");
#endif
                throw new StaleShardRoutingException(MyShardIndex, sip.ShadowTargetShardIndex, slot);
            }
        }

        var moved = state.State.MovedAwaySlots;
        if (moved.Count > 0 && state.State.MovedAwayVirtualShardCount is { } vsc)
        {
            var slot = ShardMap.GetVirtualSlot(key, vsc);
            if (moved.TryGetValue(slot, out var target))
            {
#if LATTICE_DIAG
                // [DIAG] trace read-gate throw via MovedAwaySlots (post-Complete).
                DiagSink.Write($"[DIAG shard-read-gate-throw-moved] shardIdx={MyShardIndex} key={key} slot={slot} target={target} vsc={vsc}");
#endif
                throw new StaleShardRoutingException(MyShardIndex, target, slot);
            }
        }
    }

    /// <summary>
    /// Resolves the split-shadow-forward target shard for
    /// <paramref name="key"/>, or <c>null</c> when no active or
    /// post-complete split routes the key off this shard. Two windows are
    /// covered (shared verbatim by the write and delete shadow-forward
    /// paths):
    /// <list type="bullet">
    /// <item><description><b>(A) Active split</b> - <c>SplitInProgress</c>
    /// is non-null and the slot is moved. Phases admitted: BeginShadowWrite,
    /// Drain, Swap, AND Reject (closes the Swap -> Reject race where an
    /// in-flight mutation that passed <c>ThrowIfRejectedForKey</c> at phase
    /// Swap or earlier reaches this helper after the coordinator advanced to
    /// Reject).</description></item>
    /// <item><description><b>(B) Post-complete</b> - <c>SplitInProgress</c>
    /// is null but <c>MovedAwaySlots</c> records the slot's post-split owner
    /// (closes the Reject -> Complete race where the split state is cleared
    /// and <c>MovedAwaySlots</c> populated between the local mutation and
    /// this helper). A prepare of a shard fold this shard has admitted stays
    /// here instead: the owner is the donor that sent it (issue #6987).</description></item>
    /// </list>
    /// </summary>
    private IShardRootGrain? TryResolveSplitShadowTarget(string key)
    {
        int? targetShardIndex = null;

        var sip = state.State.SplitInProgress;
        if (sip is not null
            && sip.ShadowTargetShardIndex != MyShardIndex
            && (sip.Phase == ShardSplitPhase.BeginShadowWrite
                || sip.Phase == ShardSplitPhase.Drain
                || sip.Phase == ShardSplitPhase.Swap
                || sip.Phase == ShardSplitPhase.Reject))
        {
            var slot = ShardMap.GetVirtualSlot(key, sip.VirtualShardCount);
            if (sip.IsMovedSlot(slot))
                targetShardIndex = sip.ShadowTargetShardIndex;
        }

        if (targetShardIndex is null
            && state.State.MovedAwaySlots.Count > 0
            && state.State.MovedAwayVirtualShardCount is { } movedVsc)
        {
            var movedSlot = ShardMap.GetVirtualSlot(key, movedVsc);
            if (state.State.MovedAwaySlots.TryGetValue(movedSlot, out var newOwner)
                && newOwner != MyShardIndex
                && !IsAdmittedFoldPrepare(key, movedSlot, movedVsc))
            {
                targetShardIndex = newOwner;
            }
        }

        if (targetShardIndex is null) return null;

        return grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/{targetShardIndex.Value}");
    }

    /// <summary>
    /// After a successful local write, forward the post-write LWW value to the
    /// shadow target if a split is active and the key falls in a moved virtual
    /// slot. For non-prepared writes the post-write value is captured by reading
    /// back the leaf's persisted <see cref="Orleans.Lattice.Primitives.LwwValue{T}"/> so TTL metadata
    /// (<c>ExpiresAtTicks</c>) is preserved verbatim. For prepared writes the
    /// caller-supplied <paramref name="value"/> is forwarded directly via
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.SetAsync(string, byte[])"/> - the leaf read-back
    /// is skipped because during a prepare the leaf's <c>Entries</c> still holds
    /// the pre-saga value (the prepare routed into the per-leaf pending-tx
    /// map, not the visible projection), and forwarding that stale value would
    /// bucket the wrong value into the destination's <c>_pendingTx[txid][key]</c>
    /// - which the saga's terminal mark would then flip into the destination's
    /// <c>Entries</c>, leaving a reader routed to the destination after the
    /// shard-map swap surfacing the pre-saga value indefinitely (a saga
    /// atomic-visibility violation across the migrating slot).
    /// <para>
    /// <b>Coverage</b>: <c>DeleteAsync</c> mirrors its tombstone through
    /// <see cref="ForwardLocalDeleteToShadowIfNeededAsync"/> and
    /// <c>DeleteRangeAsync</c> mirrors its own through
    /// <see cref="MirrorRangeDeleteToFoldSurvivorAsync"/>, both only in a fold.
    /// A split's target is outside the shard map until the swap and gets the
    /// tombstones from the coordinator's drains.
    /// </para>
    /// <para>
    /// <b>Race</b>: a concurrent write between this read-back and the forward
    /// is benign - both writes' forwards will eventually arrive and CRDT LWW
    /// (highest HLC wins) will converge to the correct value on the target.
    /// </para>
    /// <para>
    /// <b>Phase coverage - Reject admission.</b> The active-split branch admits
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.BeginShadowWrite"/>, <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Drain"/>,
    /// <see cref="ShardSplitPhase.Swap"/>, AND <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Reject"/>. Reject is included because
    /// <c>ThrowIfRejectedForKey</c> only gates writes whose <c>SetAsync</c>
    /// has not yet entered the leaf traversal - an in-flight write that
    /// already passed the gate (when the phase was Swap) can land its
    /// prepared value into the destination's <c>_pendingTx[txid][key]</c>
    /// - which the saga's terminal mark would then flip into the destination's
    /// <c>Entries</c>, leaving a reader routed to the destination after the
    /// shard-map swap surfacing the pre-saga value indefinitely (a saga
    /// atomic-visibility violation across the migrating slot).
    /// </para>
    /// <para>
    /// <b>Post-complete fallback.</b> A symmetric race exists at
    /// the Reject -> Complete boundary: the coordinator clears
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.SplitInProgress"/> and populates
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/> +
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwayVirtualShardCount"/> in the
    /// same write. If a write's <c>SetAsync</c> entered before the clear
    /// but reaches this helper after, <c>sip</c> reads as <c>null</c>.
    /// The fallback consults <c>MovedAwaySlots</c> under the recorded
    /// virtual shard count and forwards to the post-split owner. This
    /// mirrors <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetSplitForwardTargetsAsync"/>
    /// which already enumerates the post-Complete destinations for the
    /// saga's terminal fan-out, closing the prepare-side gap symmetrically.
    /// </para>
    /// </summary>
    private async Task ForwardLocalWriteToShadowIfNeededAsync(string key, byte[] value, long expiresAtTicks = 0L)
    {
        var target = TryResolveSplitShadowTarget(key);
        if (target is null) return;

        // Saga prepare-phase shadow-forward branch. When the local write is
        // a saga prepare (LatticePreparedContext active and a non-empty
        // transaction id is set), MergeManyAsync would land the value
        // directly in the destination leaf's visible Entries - bypassing
        // the prepared / pending-tx semantics that BPlusLeafGrain.CommitSetAsync
        // applies on the foreground SetAsync path. The destination leaf
        // would then surface the prepared value to readers immediately
        // (post-saga visibility before commit) and never receive the
        // saga's terminal mark via the per-shard fan-out, leaving its
        // Entries stuck on the prepared value and breaking strict atomic
        // reader isolation across the migrating slot. Routing through
        // SetAsync instead lets the destination's BPlusLeafGrain see
        // the propagated LatticePreparedContext + LatticeTransactionContext
        // (via Orleans RequestContext) and bucket the value into its own
        // _pendingTx[txid][key], where it is correctly hidden from
        // readers until the saga's terminal mark - forwarded by
        // AppendTxTerminalAsync via the symmetric split-shadow forward -
        // flips it into Entries.
        //
        // Important: forward the caller-supplied value (the prepared
        // value), NOT a read-back of the leaf's Entries. During a prepare
        // the leaf's Entries still holds the pre-saga value (the prepare
        // wrote into _pendingTx, not Entries), so a leaf read-back here
        // would forward the stale pre-saga value and the destination's
        // _pendingTx[txid][key] would carry the wrong value - which the
        // saga's terminal would then commit into Entries, producing the
        // mid-saga atomic-visibility violation described in the method's
        // XML doc.
        if (LatticePreparedContext.Current && LatticeTransactionContext.Current != Guid.Empty)
        {
            var shadowTxId = LatticeTransactionContext.Current;
            // Issue #4522: carry the local prepare's original stamp, so the
            // destination buckets it AT that stamp and marks it.
            // Issue #7129: and its CRDT change. A batch names its changes per key, which a
            // write of a single key does not look at.
            var (originalStamps, markerStamps, delta, kind, order) = await ResolveOriginalPrepareStampAsync(key, shadowTxId);
            using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
            using (LatticeOriginalPrepareStampContext.With(originalStamps))
            using (delta is null ? null : LatticeDeltaContext.With(delta))
            using (LatticeStagedKindContext.With(key, kind))
            using (LatticeValueOrderContext.With(key, order))
            {
                if (expiresAtTicks > 0L)
                    await ForwardPrepareAsync(() => target.SetAsync(key, value, expiresAtTicks));
                else
                    await ForwardPrepareAsync(() => target.SetAsync(key, value));
            }

            // Install the destination-side shadow marker for this in-flight
            // saga, mirroring TreeShardSplitGrain.RetroactiveSweepPreparedMutationsAsync.
            // The retroactive sweep installs this marker for sagas that were
            // in flight when the split began; a saga that prepares LATER -
            // during Drain / Swap, after the sweep has already walked past
            // this leaf - reaches the destination only through this live
            // shadow-forward, so the marker must be installed here too.
            //
            // Why it is required: the coordinator's drain migrates the
            // source's pre-saga value into the destination's Entries with
            // IsMigrated=true. Without a marker naming this saga as the owner
            // of the key, a reader that routes to the destination after the
            // shard-map swap - observing the saga as Committed (post
            // MarkCommittedAsync) but BEFORE the saga's backstop terminal
            // reaches the destination - surfaces that migrated pre-saga value
            // for this key while every sibling key already shows the post-saga
            // value. That is the non-atomic mixed-round batch the reshard
            // chaos fixture catches (round=N: split (pre=k, post=m)). The
            // marker makes the destination read gate raise
            // StaleShardRoutingException for the window in which the saga is
            // not known to be undecided and its backstop terminal has not yet
            // landed - the Committed case above, and equally the case where the
            // decision has aged out of the registry's retention window and the
            // registry can only answer Indeterminate
            // (see BPlusLeafGrain.IsShadowedReadSafeAsync), forcing the
            // LatticeGrain deadline-bounded retry loop to re-fan once the
            // backstop lands.
            //
            // Ordering matches the sweep: target.SetAsync above registers the
            // destination as a saga participant (RecordAffectedLeafIfPreparedAsync)
            // BEFORE the marker lands, and the read gate keys its safety
            // decision off the per-leaf _recentlyTerminal set rather than
            // marker presence, so a terminal that races ahead of the marker
            // cannot strand an un-clearable guard - the marker degenerates to
            // a harmless no-op once the terminal has been applied.
            //
            // The marker carries the prepare's marked original stamp P when it
            // has one (issue #4545), so the destination's read gate releases it
            // once the row it guards is stamped at or above P - a marker the
            // destination never sees a terminal for, because a leaf split moved
            // the key or a reactivation forgot the terminal, no longer gates the
            // key until the decision ages out.
            using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
            using (LatticeOriginalPrepareStampContext.With(markerStamps))
            {
                await ForwardWithDeadlineAsync(() => target.MarkSagaShadowAsync(shadowTxId, new[] { key }));
            }
            return;
        }

        await ForwardCommittedEntryToSplitTargetAsync(target, key);
    }

    /// <summary>
    /// After a successful non-atomic CRDT delta apply, forwards the key's
    /// post-fold row to the split target when a split is moving the key's slot
    /// (issue #4613), as <see cref="ForwardLocalWriteToShadowIfNeededAsync"/>
    /// does for a plain write. Without it a CRDT write the source takes in the
    /// split window reaches the destination only through the final drain, after
    /// the destination may have folded a saga's contribution of its own. The
    /// destination joins the forwarded state into its row, so the forward and
    /// the drain both converge on every contribution either copy took.
    /// </summary>
    private async Task ForwardLocalCrdtWriteToShadowIfNeededAsync(string key)
    {
        var target = TryResolveSplitShadowTarget(key);
        if (target is null) return;
        await ForwardCommittedEntryToSplitTargetAsync(target, key);
    }

    /// <summary>
    /// Forwards the key's committed row to the split target as a cross-shard
    /// migration import. Reads the raw <see cref="LwwValue{T}"/> (not the
    /// filtered VersionedValue) so the entry's ExpiresAtTicks is forwarded
    /// verbatim; the filtered path would drop TTL metadata, leaving the target
    /// shard with a non-expiring copy after the split commits. Decided by node
    /// TYPE so a corrupt RootIsLeaf flag over an internal root (issue 899)
    /// descends instead of blind-casting the internal root to IBPlusLeafGrain.
    /// A deleted key's tombstone is forwarded like any row (#6981). A missing
    /// key is left to the cleanup phase.
    /// </summary>
    private async Task ForwardCommittedEntryToSplitTargetAsync(IShardRootGrain target, string key)
    {
        var leafId = RootIsLeafTyped
            ? state.State.RootNodeId!.Value
            : await TraverseToLeafAsync(key);
        var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
        var raw = await leaf.GetRawEntryAsync(key);
        // Missing: the split's final drain, which runs once the source refuses the slot,
        // carries what this forward did not. Unlike a resize mirror, it is not the only
        // carrier, so a missing row does not fail the write.
        if (raw is null) return;

        await ForwardWithDeadlineAsync(() =>
            CopyBatch.SendAsync(raw.Value, rows => target.MergeManyAsync(rows, isCrossShardMigration: true)));
    }

    /// <summary>
    /// Delete analogue of <see cref="ForwardLocalWriteToShadowIfNeededAsync"/>'s
    /// prepared-context branch. A saga prepare-phase DELETE to a moved slot
    /// during an active split must forward the prepared tombstone to the
    /// destination shard AND install the destination-side shadow marker,
    /// exactly as the write path does for a prepared set.
    /// <para>
    /// Why it is required: the coordinator's drain migrates the source's
    /// pre-saga LIVE value into the destination's <c>Entries</c> with
    /// <c>IsMigrated=true</c>. Without a marker naming this saga as the owner
    /// of the key, a reader that routes to the destination after the
    /// shard-map swap - observing the saga as Committed (post
    /// <c>MarkCommittedAsync</c>) but BEFORE the saga's backstop terminal
    /// (the tombstone) reaches the destination - surfaces that migrated
    /// pre-saga live value for this key while every sibling key in the same
    /// atomic batch already shows the post-saga (deleted) state. That is the
    /// delete flavour of the non-atomic mixed-round batch the reshard chaos
    /// fixture catches (<c>ReshardTopologyTests</c> round=N: split
    /// (pre=k, post=m)), violating the <c>SetManyAtomicAsync</c>
    /// all-or-nothing visibility contract (issue 1117).
    /// </para>
    /// <para>
    /// Forwarding the tombstone as a <c>DeleteAsync</c> buckets it into the
    /// destination leaf's <c>_pendingTx[txid][key]</c> and registers the
    /// destination as a saga participant
    /// (<c>RecordAffectedLeafIfPreparedAsync</c>), so the saga's backstop
    /// terminal flips it into a tombstone in the destination's
    /// <c>Entries</c> - the delete-side mirror of the write path's
    /// <c>target.SetAsync</c> forward. Ordering matches the sweep and the
    /// write path: the value-forward registers participation BEFORE the
    /// marker lands, and the read gate keys its safety decision off the
    /// per-leaf <c>_recentlyTerminal</c> set (not marker presence), so a
    /// terminal that races ahead of the marker cannot strand an un-clearable
    /// guard - the marker degenerates to a harmless no-op once the terminal
    /// has been applied.
    /// </para>
    /// <para>
    /// A plain delete forwards the tombstone it left in a fold (#6981). A fold's survivor
    /// is in the shard map while the fold runs, and a scan merges the rows of
    /// every shard by stamp, so the copy the fold has already made there would
    /// show the deleted key until the last drain. Forwarded also when the
    /// delete found nothing: it may repeat one whose forward failed. Only a
    /// saga prepare can produce the cross-key atomic-visibility violation, so
    /// only the saga prepare path needs the marker.
    /// </para>
    /// </summary>
    private async Task ForwardLocalDeleteToShadowIfNeededAsync(string key)
    {
        var target = TryResolveSplitShadowTarget(key);
        if (target is null) return;

        if (!LatticePreparedContext.Current || LatticeTransactionContext.Current == Guid.Empty)
        {
            if (state.State.SplitInProgress is not { } migration || await IsFoldAsync(migration))
                await ForwardCommittedEntryToSplitTargetAsync(target, key);
            return;
        }

        var shadowTxId = LatticeTransactionContext.Current;
        var (originalStamps, markerStamps, _, _, _) = await ResolveOriginalPrepareStampAsync(key, shadowTxId);

        // Forward the prepared tombstone (registers the destination as a
        // participant and buckets the tombstone into _pendingTx[txid][key]),
        // then install the destination-side shadow marker. Each hop is
        // ForwardWithDeadlineAsync-bounded so a forward parked against a
        // shard whose ownership is changing during the swap cannot pin the
        // foreground turn. The tombstone carries the local prepare's original
        // stamp (issue #4522), as the write path does.
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        using (LatticeOriginalPrepareStampContext.With(originalStamps))
        {
            await ForwardPrepareAsync(() => target.DeleteAsync(key));
        }
        // The marker carries the marked P as on the write path (issue #4545).
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        using (LatticeOriginalPrepareStampContext.With(markerStamps))
        {
            await ForwardWithDeadlineAsync(() => target.MarkSagaShadowAsync(shadowTxId, new[] { key }));
        }
    }

    /// <summary>
    /// Forwards a saga's prepare to the migration target. While the migration runs it marks the
    /// target's refusal, so that the router pauses before it retries: a fresh shard map still
    /// names this shard, and each retry logs a prepare here again (#6981).
    /// </summary>
    private async Task ForwardPrepareAsync(Func<Task> forward)
    {
        // The survivor of a fold takes the prepare into a sealed slot only for the fold it
        // names (issue #6987).
        var foldOperationId = state.State.SplitInProgress?.OperationId;
        try
        {
            await ForwardWithDeadlineAsync(async () =>
            {
                using var fold = LatticeFoldOperationContext.With(foldOperationId);
                await forward();
            });
        }
        catch (StaleShardRoutingException refusal)
        {
            refusal.IsForwardRefusal = state.State.SplitInProgress is not null;
            throw;
        }
    }

    /// <summary>
    /// The last migration <see cref="IsFoldAsync"/> resolved, known by its slot array, which
    /// stays the same object while the migration changes phase.
    /// </summary>
    private (int[] MovedSlots, bool IsFold)? _resolvedMigrationKind;

    /// <summary>
    /// Whether <paramref name="migration"/> moves its slots to a shard that is in the shard map
    /// already, so that scans read the copies it makes there. The record does not say, so the
    /// map is read once per migration and activation. A map that cannot be read answers
    /// <see langword="true"/>: a mirrored tombstone is never wrong, only unnecessary. So does a
    /// system tree, whose own shards may be serving the map.
    /// </summary>
    private async ValueTask<bool> IsFoldAsync(ShardSplitInProgress migration)
    {
        if (_resolvedMigrationKind is { } resolved && ReferenceEquals(resolved.MovedSlots, migration.MovedSlots))
            return resolved.IsFold;
        if (TreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
            return true;

        ShardMap? map;
        try
        {
            map = await grainFactory.GetLatticeRegistry().GetShardMapAsync(TreeId);
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex,
                "Shard {ShardIndex} of tree {TreeId} could not read the shard map; it mirrors its deletes to shard {Target}.",
                MyShardIndex, TreeId, migration.ShadowTargetShardIndex);
            return true;
        }

        if (map is null)
            return true;

        var isFold = ShardConsolidationPlanner.CountOwnedSlots(map, migration.ShadowTargetShardIndex) > 0;
        _resolvedMigrationKind = (migration.MovedSlots, isFold);
        return isFold;
    }

    /// <summary>
    /// Mirrors the tombstones a range delete has left on <paramref name="leaf"/> to a fold's
    /// survivor, in batches of <see cref="LatticeOptions.ConsolidationDrainBatchSize"/> (#6981). The delete walks the survivor itself, but the fold can
    /// copy a live row there after that walk and before this shard's, and scans would show the
    /// key until the last drain.
    /// <para>
    /// Sends every tombstone of the range in the folding slots, not only those of this call: a
    /// retried page finds nothing left to delete on a leaf whose first mirror failed. Slots the
    /// leaf reported as sealed are left out; the caller walks their new owner (#6963).
    /// </para>
    /// </summary>
    private async Task MirrorRangeDeleteToFoldSurvivorAsync(
        IBPlusLeafGrain leaf, string startInclusive, string endExclusive, SealedSlotDeletes? sealedSlots)
    {
        if (state.State.SplitInProgress is not { } migration
            || migration.ShadowTargetShardIndex == MyShardIndex
            || !await IsFoldAsync(migration))
        {
            return;
        }

        var slots = migration.MovedSlots;
        if (sealedSlots is not null && sealedSlots.VirtualShardCount == migration.VirtualShardCount)
        {
            slots = [.. slots.Except(sealedSlots.Slots)];
        }

        var page = await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), slots, migration.VirtualShardCount);
        var tombstones = page.Delta.Entries.Where(entry => entry.Value.IsTombstone
            && string.CompareOrdinal(entry.Key, startInclusive) >= 0
            && string.CompareOrdinal(entry.Key, endExclusive) < 0);
        var survivor = grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/{migration.ShadowTargetShardIndex}");
        var batchSize = (await GetOptionsAsync()).ConsolidationDrainBatchSize;
        if (batchSize <= 0) batchSize = LatticeOptions.DefaultConsolidationDrainBatchSize;
        foreach (var rows in tombstones.Chunk(batchSize))
        {
            // With the batches that are open on each key: the survivor can have ended one already, and keeps its change then.
            var open = page.Delta.OpenChanges;
            LwwEntry[] batch = [.. rows.Select(row => new LwwEntry(row.Key, row.Value) { OpenChanges = open is null ? null : open.TryGetValue(row.Key, out var named) ? named : [], OpenChangesPreparedAt = page.Delta.OpenChangesPreparedAt?.GetValueOrDefault(row.Key), OpenReplacements = page.Delta.OpenReplacements?.GetValueOrDefault(row.Key) })];
            await ForwardWithDeadlineAsync(() => CopyBatch.SendAsync(batch, batch.Length, sent => survivor.MergeManyAsync(sent, isCrossShardMigration: true)));
        }
    }

    /// <summary>
    /// The original prepare stamp of this shard's local prepare of
    /// <paramref name="key"/> under <paramref name="transactionId"/>, as a
    /// one-entry map for <see cref="LatticeOriginalPrepareStampContext.With"/>,
    /// or <see langword="null"/> when the prepare is not marked or is no longer
    /// pending (issue #4522). Read back from the leaf after the local write, so
    /// the shadow-forward carries exactly the stamp the local leaf minted. A
    /// <see langword="null"/> result forwards the prepare unmarked, which keeps
    /// the destination on the pre-#4522 drain - never a wrong stamp.
    /// <para>
    /// The second map is the stamp the destination's shadow marker may carry
    /// (issue #4545): the same P, but only for a last-writer-wins prepare. A
    /// CRDT-delta prepare folds at its terminal's stamp, so a row stamped at or
    /// above its P does not show that the delta was folded in, and its marker
    /// keeps the pre-#4545 gate.
    /// </para>
    /// <para>
    /// The third value is that CRDT delta (issue #7129), or <see langword="null"/>. Without it the
    /// destination would store the prepare's whole value as a plain one: under a later change of
    /// another replica it is dropped, and over an earlier one it hides that.
    /// </para>
    /// </summary>
    private async Task<(Dictionary<string, HybridLogicalClock>? Forward, Dictionary<string, HybridLogicalClock>? Marker, byte[]? Delta, LatticeMergeMode Kind, BatchValueOrder? Order)> ResolveOriginalPrepareStampAsync(string key, Guid transactionId)
    {
        var vsc = state.State.SplitInProgress?.VirtualShardCount ?? state.State.MovedAwayVirtualShardCount;
        if (vsc is not > 0)
            return (null, null, null, LatticeMergeMode.LwwRegister, null);

        var leafId = RootIsLeafTyped
            ? state.State.RootNodeId!.Value
            : await TraverseToLeafAsync(key);
        var slot = ShardMap.GetVirtualSlot(key, vsc.Value);
        var pending = await grainFactory.GetGrain<IBPlusLeafGrain>(leafId)
            .GetPendingMutationsForSlotsAsync(new[] { slot }, vsc.Value);

        if (pending is { Count: > 0 })
        {
            foreach (var snapshot in pending)
            {
                if (snapshot.TransactionId != transactionId
                    || !string.Equals(snapshot.Key, key, StringComparison.Ordinal))
                {
                    continue;
                }

                var delta = snapshot.Mode != LatticeMergeMode.LwwRegister ? snapshot.Delta : null;
                if (!snapshot.StampIsOriginal)
                    return (null, null, delta, snapshot.Mode, snapshot.ValueOrder);

                var stamps = new Dictionary<string, HybridLogicalClock>(1, StringComparer.Ordinal)
                {
                    [key] = snapshot.Timestamp,
                };
                return (stamps, PreparedBucketSweep.IsLastWriterWins(snapshot) ? stamps : null, delta, snapshot.Mode, snapshot.ValueOrder);
            }
        }

        // The local prepare this forward follows is not on the leaf the key now
        // routes to: a leaf split moved the key after the prepare landed, and the
        // bucket stays on the donor. Its marking is unknown here, and forwarding
        // the prepare and its shadow marker unstamped could pair an unstamped
        // marker with a marked bucket the split sweep delivers for the same key -
        // a marker the destination could then never release once the terminal
        // has come and gone (issue #4545). Fail the forward instead; the caller
        // re-routes and prepares again on the leaf that holds the key.
        throw new StaleShardRoutingException(-1, -1, -1);
    }

    private static bool SlotsEqual(int[] sortedExisting, int[] candidate)
    {
        if (sortedExisting.Length != candidate.Length) return false;
        var copy = (int[])candidate.Clone();
        Array.Sort(copy);
        for (int i = 0; i < copy.Length; i++)
            if (copy[i] != sortedExisting[i]) return false;
        return true;
    }

    /// <summary>
    /// Whether <paramref name="existing"/> describes the same migration as the
    /// incoming target, slot set and virtual shard count - that is, whether an
    /// incoming <see cref="BeginSplitAsync"/> is a re-assertion of the window
    /// already open rather than an attempt to re-aim it somewhere else.
    /// </summary>
    private static bool HasSameAim(
        ShardSplitInProgress existing, int targetShardIndex, int[] movedSlots, int virtualShardCount)
        => existing.ShadowTargetShardIndex == targetShardIndex
            && existing.VirtualShardCount == virtualShardCount
            && existing.MovedSlots.Length == movedSlots.Length
            && SlotsEqual(existing.MovedSlots, movedSlots);

    /// <summary>
    /// Records that ownership of <paramref name="sortedMovedSlots"/> (sorted,
    /// distinct virtual-slot indices) has migrated away from this shard: walks
    /// the leaf chain and calls
    /// <see cref="IBPlusLeafGrain.MarkSlotsMovedAwayAsync"/> on every leaf, so
    /// the leaf-side read gate and the cache-coherence prune both observe the
    /// moved-slot set. Returns the count of leaves that recorded at least one new
    /// moved slot. The core of <see cref="SealMovedSlotsAndEnterRejectAsync"/>
    /// and the shard's lifecycle paths; not a grain call.
    /// </summary>
    internal async Task<int> MarkLeavesMovedAwayAsync(int[] sortedMovedSlots, int virtualShardCount)
    {
        ArgumentNullException.ThrowIfNull(sortedMovedSlots);
        if (virtualShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");

        if (sortedMovedSlots.Length == 0 || state.State.RootNodeId is null)
            return 0;

        await PrepareForOperationAsync();

        // Walk the leaf chain from leftmost and mark every leaf with
        // the moved-slot set. Idempotent on identical inputs - leaves
        // that have already recorded the same set are no-ops. Decided by
        // node TYPE so a corrupt RootIsLeaf flag over an internal root
        // (issue 899) descends to the leftmost leaf rather than blind-casting.
        var leafId = RootIsLeafTyped
            ? state.State.RootNodeId!.Value
            : (await GetLeftmostLeafIdAsync())!.Value;

        return await FanOutOverLeafChainAsync(
            leafId,
            nameof(MarkLeavesMovedAwayAsync),
            leaf => leaf.MarkSlotsMovedAwayAsync(sortedMovedSlots, virtualShardCount));
    }

    /// <summary>
    /// Applies <paramref name="apply"/> to every leaf in this shard's chain,
    /// inside this single grain turn, and returns the number of leaves visited.
    /// <para>
    /// The walk deliberately stays within one turn: for the moved-away seal and
    /// its consolidation inverse, whole-walk atomicity is the mechanism that
    /// delivers the Swap-boundary invariant ("no read crosses the Swap boundary
    /// observing an unmarked leaf"). A half-installed seal is wrong in the
    /// dangerous direction, because an already-sealed leaf returns null for a
    /// key whose slot the source shard still owns - the U9h-C "key missing
    /// mid-chaos" failure. Every read path reaches a leaf through this grain
    /// (<c>ILeafCacheGrain</c> included, resolved only in
    /// <c>ShardRootGrain.Traversal</c>), so holding the turn is exactly what
    /// makes the installation unobservable. Splitting it across turns - whether
    /// by a work budget or by driving it from the split coordinator - would
    /// expose that window. See issue 1960.
    /// </para>
    /// <para>
    /// What the walk does <em>not</em> need is to be sequential. Chain
    /// discovery is a cheap in-memory sibling read per leaf, but the per-leaf
    /// apply persists state, so a sequential walk paid that cost serially and
    /// held the shard for the sum of it. Discovery stays sequential (it has to
    /// - each leaf names the next) while the applies fan out with bounded
    /// concurrency, so the turn now costs roughly the chain walk plus the
    /// slowest batch rather than the sum of every write.
    /// </para>
    /// <para>
    /// A leaf can divide between the discovery and its apply, and its new leaf is
    /// born with a copy of the seal the apply then changes (issue #7101). The apply
    /// waits for a running division, so the leaf names that new leaf afterwards:
    /// each leaf is asked for its successor again, and one that is not on the list
    /// is applied to as well. A leaf born later copies the changed seal.
    /// </para>
    /// </summary>
    private async Task<int> FanOutOverLeafChainAsync(
        GrainId firstLeafId,
        string operation,
        Func<IBPlusLeafGrain, Task> apply)
    {
        var walk = new AtomicLeafWalk(operation);

        // Phase 1: discover the chain. Sequential by necessity - a leaf's
        // successor is only known once that leaf has been read - but each hop
        // is a cheap sibling-pointer read rather than a persisting write.
        var leafIds = new List<GrainId>();
        var known = new HashSet<GrainId>();
        var cursor = firstLeafId;
        while (true)
        {
            leafIds.Add(cursor);
            known.Add(cursor);
            walk.RecordLeafVisited();
            var next = await grainFactory.GetGrain<IBPlusLeafGrain>(cursor).GetNextSiblingAsync();
            if (next is null)
                break;
            cursor = next.Value;
        }

        // Phase 2: apply to every leaf with bounded concurrency. Still inside
        // this turn, so the whole installation remains unobservable; only its
        // duration changes. The list grows by the leaves born since phase 1.
        for (var offset = 0; offset < leafIds.Count;)
        {
            var batch = Math.Min(LeafFanOutConcurrency, leafIds.Count - offset);
            var pending = new Task<GrainId?>[batch];
            for (var i = 0; i < batch; i++)
                pending[i] = ApplyAndGetNextSiblingAsync(grainFactory.GetGrain<IBPlusLeafGrain>(leafIds[offset + i]), apply);
            offset += batch;

            foreach (var next in await Task.WhenAll(pending))
            {
                if (next is { } nextId && known.Add(nextId))
                {
                    leafIds.Add(nextId);
                    walk.RecordLeafVisited();
                }
            }
        }

        walk.ReportIfSlow(logger, context.GrainId);
        return leafIds.Count;
    }

    private static async Task<GrainId?> ApplyAndGetNextSiblingAsync(IBPlusLeafGrain leaf, Func<IBPlusLeafGrain, Task> apply)
    {
        await apply(leaf);
        return await leaf.GetNextSiblingAsync();
    }

    /// <summary>
    /// How many per-leaf seal writes a shard-wide fan-out issues concurrently.
    /// High enough to hide per-call latency across a long leaf chain, low
    /// enough not to swamp the scheduler or the storage provider with a burst
    /// proportional to the whole shard.
    /// </summary>
    private const int LeafFanOutConcurrency = 32;

    /// <inheritdoc />
    public async Task MarkSagaShadowAsync(Guid transactionId, IReadOnlyList<string> keys)
    {
        ArgumentNullException.ThrowIfNull(keys);
        if (transactionId == Guid.Empty)
            throw new ArgumentException("Transaction id must be non-empty.", nameof(transactionId));

        if (keys.Count == 0 || state.State.RootNodeId is null)
            return;

        await PrepareForOperationAsync();

        // Group keys by owning leaf so each leaf receives a single
        // batched MarkSagaShadowAsync call rather than N per-key RPCs.
        // The leaf-side marker is keyed per-key, so the per-leaf
        // batch matches the contract on the other end.
        //
        // Root-is-leaf shards collapse to a single-leaf bucket; the
        // traversal path would otherwise try to read a routing table
        // from a leaf grain and throw InvalidCastException. Decided by node
        // TYPE so a corrupt RootIsLeaf flag over an internal root (issue 899)
        // takes the per-key routing path below instead of blind-casting.
        if (RootIsLeafTyped)
        {
            var rootLeafId = state.State.RootNodeId!.Value;
            var rootLeaf = grainFactory.GetGrain<IBPlusLeafGrain>(rootLeafId);
            await rootLeaf.MarkSagaShadowAsync(transactionId, keys);
            return;
        }

        var byLeaf = new Dictionary<GrainId, List<string>>();
        foreach (var key in keys)
        {
            if (string.IsNullOrEmpty(key)) continue;
            var leafId = await TraverseToLeafAsync(key);
            if (!byLeaf.TryGetValue(leafId, out var list))
            {
                list = new List<string>();
                byLeaf[leafId] = list;
            }
            list.Add(key);
        }

        foreach (var (leafId, leafKeys) in byLeaf)
        {
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
            await leaf.MarkSagaShadowAsync(transactionId, leafKeys);
        }
    }

    /// <summary>
    /// Returns <c>true</c> when <paramref name="key"/> hashes to a virtual slot
    /// that this shard no longer authoritively owns - either because it has
    /// been permanently split away (<see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/>),
    /// or because an active split has reached <see cref="ShardSplitPhase.Swap"/>
    /// or later (the registry's shard map already routes the slot to <c>T</c>
    /// and <c>T</c> holds the authoritative copy via the drain + shadow-write
    /// pipeline). Used by scan APIs to suppress orphan entries that would
    /// otherwise duplicate authoritative data on the new owner shard.
    /// </summary>
    internal bool IsSlotMovedAway(string key)
    {
        // Active in-progress split: once swap has happened, S's copy is no
        // longer authoritative for moved slots - scans must not yield it.
        var sip = state.State.SplitInProgress;
        if (sip is not null
            && (sip.Phase == ShardSplitPhase.Swap
                || sip.Phase == ShardSplitPhase.Reject
                || sip.Phase == ShardSplitPhase.Complete))
        {
            var sipSlot = ShardMap.GetVirtualSlot(key, sip.VirtualShardCount);
            if (sip.IsMovedSlot(sipSlot)) return true;
        }

        var moved = state.State.MovedAwaySlots;
        if (moved.Count == 0 || state.State.MovedAwayVirtualShardCount is not { } vsc)
            return false;
        var slot = ShardMap.GetVirtualSlot(key, vsc);
        return moved.ContainsKey(slot);
    }

    /// <summary>
    /// Slot-reporting variant of <see cref="IsSlotMovedAway"/>. When the key's
    /// virtual slot is in the active-split moved set or the permanent
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/> map, returns <c>true</c>
    /// and outputs the slot index; otherwise returns <c>false</c> and
    /// <paramref name="slot"/> is <c>-1</c>. Used by strongly-consistent scan
    /// APIs to both filter the entry and report the affected slot to
    /// the orchestrator so it can re-fetch from the new owner.
    /// </summary>
    internal bool TryGetMovedAwaySlot(string key, out int slot)
    {
        var sip = state.State.SplitInProgress;
        if (sip is not null
            && (sip.Phase == ShardSplitPhase.Swap
                || sip.Phase == ShardSplitPhase.Reject
                || sip.Phase == ShardSplitPhase.Complete))
        {
            var s = ShardMap.GetVirtualSlot(key, sip.VirtualShardCount);
            if (sip.IsMovedSlot(s))
            {
                slot = s;
                return true;
            }
        }

        var moved = state.State.MovedAwaySlots;
        if (moved.Count > 0 && state.State.MovedAwayVirtualShardCount is { } vsc)
        {
            var s = ShardMap.GetVirtualSlot(key, vsc);
            if (moved.ContainsKey(s))
            {
                slot = s;
                return true;
            }
        }

        slot = -1;
        return false;
    }

    /// <summary>
    /// Read-path gate for batched operations. Throws on the first key in
    /// <paramref name="keys"/> that maps to a moved virtual slot from the
    /// swap phase onward or to a slot already in
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/>. See
    /// <see cref="ThrowIfMovedAwayForReadKey"/> for the rationale on
    /// including <see cref="ShardSplitPhase.Swap"/>.
    /// </summary>
    private void ThrowIfMovedAwayForReadAnyKey(IEnumerable<string> keys)
    {
        var sip = state.State.SplitInProgress;
        var readGateActive = sip is not null
            && (sip.Phase == ShardSplitPhase.Swap || sip.Phase == ShardSplitPhase.Reject);
        var moved = state.State.MovedAwaySlots;
        var movedActive = moved.Count > 0 && state.State.MovedAwayVirtualShardCount is not null;
        if (!readGateActive && !movedActive) return;

        var movedVsc = state.State.MovedAwayVirtualShardCount ?? 0;
        foreach (var key in keys)
        {
            if (readGateActive)
            {
                var slot = ShardMap.GetVirtualSlot(key, sip!.VirtualShardCount);
                if (sip.IsMovedSlot(slot))
                {
#if LATTICE_DIAG
                    // [DIAG] trace batch read-gate throw via SIP.
                    DiagSink.Write($"[DIAG shard-read-gate-throw-sip-any] shardIdx={MyShardIndex} key={key} slot={slot} target={sip.ShadowTargetShardIndex} phase={sip.Phase}");
#endif
                    throw new StaleShardRoutingException(MyShardIndex, sip.ShadowTargetShardIndex, slot);
                }
            }
            if (movedActive)
            {
                var slot = ShardMap.GetVirtualSlot(key, movedVsc);
                if (moved.TryGetValue(slot, out var target))
                {
#if LATTICE_DIAG
                    // [DIAG] trace batch read-gate throw via MovedAwaySlots.
                    DiagSink.Write($"[DIAG shard-read-gate-throw-moved-any] shardIdx={MyShardIndex} key={key} slot={slot} target={target} vsc={movedVsc}");
#endif
                    throw new StaleShardRoutingException(MyShardIndex, target, slot);
                }
            }
        }
    }
}
