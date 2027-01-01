using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// <see cref="ILeafProjection"/> implementation for <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/>.
/// Replays a single durably-committed mutation against the leaf's
/// in-memory state using LWW semantics; persists the projection
/// checkpoint offset alongside the leaf's existing storage row.
/// <para>
/// This seam is live in production: the activation-time cold-rebuild
/// path (<c>OnActivateAsync</c> -&gt; <c>ReplayWalSinceCheckpointAsync</c>
/// -&gt; <c>ReplayPartitionAsync</c>) drives
/// <see cref="ILeafProjection.Apply"/> over every WAL entry after the
/// persisted checkpoint. Because CRDT-mode Set records are delta-only on
/// the WAL (the encoder strips the post-merge <c>Value</c>), a
/// non-prepared CRDT replay must fold the typed delta into the prior
/// visible state rather than install <c>Value</c> verbatim - see
/// <see cref="ApplySet"/>.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Pending in-memory checkpoint offset that has been requested via
    /// <see cref="ILeafProjection.SetCheckpointOffsetAsync"/> but not
    /// yet durably persisted. <c>null</c> when no advance is pending
    /// (the persisted offset on <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState"/> is the
    /// source of truth).
    /// <para>
    /// Under <see cref="LatticeOptions.WalPartitions"/> greater than 1
    /// this map is keyed by partition; partition <c>0</c>'s entry is
    /// also mirrored into the scalar <c>ProjectionCheckpointOffset</c>
    /// on flush so a legacy silo beside this one still reads a valid
    /// single-partition shape.
    /// </para>
    /// </summary>
    private Dictionary<int, long>? _pendingCheckpointOffsetsByPartition;

    /// <summary>
    /// The exact pre-commit projection-checkpoint state, captured by
    /// <see cref="CaptureCheckpointCommitUndo"/> so a checkpoint commit whose
    /// persist throws can be rolled back verbatim (issue #4017).
    /// </summary>
    /// <remarks>
    /// The raw fields are captured rather than the values
    /// <c>GetPersistedCheckpointForPartition</c> resolves, because that accessor
    /// folds the issue #2703 born-zero ambiguity: restoring through the setter
    /// would write an explicit <c>-1</c> and mark the scalar assigned, turning a
    /// never-assigned partition 0 into an assigned one. A rollback must leave no
    /// trace at all.
    /// </remarks>
    private readonly record struct CheckpointCommitUndo(
        long ScalarOffset,
        bool? ScalarAssigned,
        long[]? OffsetsByPartition,
        bool[]? HeldNothing);

    /// <summary>
    /// Captures the projection-checkpoint state a checkpoint commit is about to
    /// overwrite, so <see cref="RollbackCheckpointCommit"/> can restore it if the
    /// durable write fails.
    /// </summary>
    /// <remarks>
    /// The per-partition copy is the one allocation this adds, and it is taken
    /// once per <em>durable</em> checkpoint persist - a coalesced event bounded
    /// by <c>MaterialiserCheckpointInterval</c> / <c>MaterialiserCheckpointEntries</c>,
    /// not per applied entry - immediately before an awaited storage write that
    /// dominates it by orders of magnitude. The array is one <c>long</c> per WAL
    /// partition.
    /// </remarks>
    private CheckpointCommitUndo CaptureCheckpointCommitUndo() => new(
        state.State.ProjectionCheckpointOffset,
        state.State.ProjectionCheckpointOffsetAssigned,
        // The setter mutates this array in place as well as replacing it, so the
        // undo needs a copy rather than the live reference.
        state.State.ProjectionCheckpointOffsetsByPartition?.ToArray(),
        state.State.HeldNothingAtPosition);

    /// <summary>
    /// Commits <paramref name="pending"/> into the leaf's persisted-checkpoint
    /// state and returns the undo token the caller must hand to
    /// <see cref="RollbackCheckpointCommit"/> if its <c>PersistAsync</c> throws.
    /// <para>
    /// This is the whole synchronous prologue both checkpoint-commit sites share
    /// - the ordinary flush and the graceful-deactivation teardown persist. They
    /// are split here at the <c>await</c> boundary rather than merged outright:
    /// each caller keeps its own <c>PersistAsync</c> and its own post-persist
    /// tail (<c>CompleteCheckpointFlushTailAsync</c> versus the deactivation
    /// shape, which takes a deadline and publishes the pin ahead of its snapshot
    /// recheck for issue #3393). So no flag selects a tail, no branch is added to
    /// the persist path, and nothing here starts a state machine or allocates a
    /// <c>Task</c> - the constraints the deactivation method's own remarks set
    /// out when it restated this sequence.
    /// </para>
    /// <para>
    /// Issue #4017. Before this extraction the sequence was duplicated verbatim
    /// with only a "keep the two commit sequences in step" comment holding them
    /// together, and that comment demonstrably failed: both copies carried the
    /// identical durability defect. Single-sourcing the commit and its rollback
    /// is what makes the invariant structural rather than advisory, and it
    /// matters more after the fix than before it, because the fragment that
    /// would otherwise be duplicated is now a rollback on the least-exercised
    /// path.
    /// </para>
    /// </summary>
    /// <param name="pending">The pending per-partition advance to commit.</param>
    /// <param name="partitionCount">How many partitions the log has, from <see cref="PartitionsToNoteAsync"/>.</param>
    private CheckpointCommitUndo ApplyPendingCheckpointAdvance(Dictionary<int, long> pending, int partitionCount)
    {
        var undo = CaptureCheckpointCommitUndo();
        List<int>? mayHoldNothing = null;
        foreach (var (partition, offset) in pending)
        {
            if (MayHoldNothing(partition))
                (mayHoldNothing ??= []).Add(partition);
            SetPersistedCheckpointForPartition(partition, offset);
        }

        NoteHeldNothing(mayHoldNothing, pending.Keys, partitionCount);

        _pendingCheckpointOffsetsByPartition = null;
        // Latch this activation's forward checkpoint commit attempt, not merely
        // a checkpoint restored from state. Since #2270, replay advances over
        // SCANNED entries, including other leaves' work; this does not prove
        // every scanned entry was applied to this cache. The #1535 capture gate
        // in TryCaptureSnapshotOnDeactivateCoreAsync explains the consumer-min
        // pin and unresolved-work clamps that make that distinction safe.
        // This prologue runs before PersistAsync, and rollback retains the latch.
        _checkpointAdvancedThisActivation = true;
        // The checkpoint offset is a field of the published ChildDigestSnapshot,
        // so an advance must propagate upward even when the projection hash
        // itself is unchanged - the parent's SubtreeHighestCheckpointOffset
        // aggregate depends on it.
        MarkDigestDirty();
        return undo;
    }

    /// <summary>
    /// Undoes a checkpoint commit whose <c>PersistAsync</c> threw: restores the
    /// persisted-checkpoint fields to <paramref name="undo"/> and returns
    /// <paramref name="pending"/> to <see cref="_pendingCheckpointOffsetsByPartition"/>
    /// so the advance is retried rather than lost (issue #4017).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why this is a durability fix and not hygiene.</b> The commit wrote the
    /// advance into <c>state.State</c> before awaiting the persist, so a failed
    /// write left the activation's in-memory checkpoint ahead of the durable one.
    /// <c>GetPersistedCheckpointForPartition</c> reads <c>state.State</c> and is
    /// the single accessor every durability decision goes through - including
    /// <c>ResolveDurablePinForPartition</c>, whose issue #3476 clamp bounds the
    /// published materialiser pin by it. The WAL GC's offset floor is a minimum
    /// over those pins, and the pin store merges by monotonic max and can never
    /// take one back, so a single dropped checkpoint write authorised the GC to
    /// trim past a prefix that was never durably checkpointed. The next
    /// activation replays from the checkpoint that actually reached storage,
    /// finds the WAL trimmed past it, and latches
    /// <c>LeafProjectionStaleException</c>.
    /// </para>
    /// <para>
    /// Restoring the pending map is the liveness half. Rewinding the checkpoint
    /// alone would be safe but would discard the advance: the leaf would never
    /// re-persist that range, its pin would sit at the pre-commit offset for the
    /// rest of the activation, and the tree's WAL floor would be held there with
    /// nothing able to lift it. Retaining it makes a failed write cost bounded
    /// retention until the next flush, which is the correct price.
    /// </para>
    /// <para>
    /// The digest is deliberately left dirty. It is a republish hint, not
    /// durable state, and clearing it here could suppress a publish an earlier
    /// mutation still owes.
    /// </para>
    /// <para>
    /// <c>_checkpointAdvancedThisActivation</c> is deliberately NOT rolled back.
    /// It records a forward checkpoint commit attempt, not a successful persist
    /// or proof that every scanned entry was applied here (#2270). Rollback does
    /// not undo this activation's cache applies or replay progress. Retaining the
    /// latch lets the graceful-deactivation snapshot capture bank that progress;
    /// the capture's coverage calculation and the pin's persisted-checkpoint
    /// bound still limit what may be trimmed. Rolling it back would suppress
    /// that recovery mechanism after a failed write; see
    /// <c>A_faulting_checkpoint_flush_no_longer_cancels_the_snapshot_capture_barrier</c>.
    /// </para>
    /// </remarks>
    private void RollbackCheckpointCommit(in CheckpointCommitUndo undo, Dictionary<int, long> pending)
    {
        state.State.ProjectionCheckpointOffset = undo.ScalarOffset;
        state.State.ProjectionCheckpointOffsetAssigned = undo.ScalarAssigned;
        state.State.ProjectionCheckpointOffsetsByPartition = undo.OffsetsByPartition;
        state.State.HeldNothingAtPosition = undo.HeldNothing;

        // Merge rather than overwrite: an advance queued while the persist was
        // in flight is newer than the one being restored, and the seam is
        // monotonic, so the higher offset wins per partition.
        if (_pendingCheckpointOffsetsByPartition is not { } queued)
        {
            _pendingCheckpointOffsetsByPartition = pending;
            return;
        }

        foreach (var (partition, offset) in pending)
        {
            if (!queued.TryGetValue(partition, out var newer) || offset > newer)
            {
                queued[partition] = offset;
            }
        }
    }

    /// <summary>
    /// <see cref="Stopwatch.GetTimestamp"/> reading at the last durable
    /// checkpoint persist. Compared against
    /// <c>MaterialiserCheckpointInterval</c> on each advance, and on each
    /// coverage-lag tick (issue #3608), to decide whether the time-driven
    /// flush should fire.
    /// </summary>
    private long _lastCheckpointPersistTimestamp = Stopwatch.GetTimestamp();

    void ILeafProjection.Apply(in LatticeMutation mutation)
    {
        if (RowsLoggedByOlderSilos.Is(mutation) && !HoldsWholeValueOf(mutation.TransactionId, mutation.Key))
        {
            var isOthers = IsOtherShards(mutation);
            // While a delete is open, what came after it has to stay known: the row that was logged cannot tell.
            if (!isOthers && Cache.TryPeekRow(mutation.Key, out var older, out _) && !older.IsTombstone && older.Timestamp < mutation.Timestamp && !OpenDeletesOf(mutation.Key).Any())
                RemoveEntry(mutation.Key);
            // Also below a newer row: that silo's clock can have been behind, and then the row lacks the change. What was deleted or replaced since stays gone, as with a row that this version logs.
            ((ILeafProjection)this).Apply(RowsLoggedByOlderSilos.AsLoggedNow(mutation));
            // The change is in it, so the prepare is over (NoteBackstopRead).
            if (!isOthers)
            {
                DropSettledChange(mutation.TransactionId, mutation.Key);
                _batchesInDoubt?.GetValueOrDefault(mutation.Key)?.Remove(mutation.TransactionId);
            }

            return;
        }

        NoteWhoseRecord(mutation);
        try
        {
            ApplyRecord(mutation);
        }
        finally
        {
            _appliesOtherShardsRecord = false;
            _wasACopy = false;
        }
    }

    /// <summary>Whether the batch has staged a whole value of the key here, and no change. What a silo of v10.6.0 logs at its end is that value then, which has replaced the row.</summary>
    private bool HoldsWholeValueOf(Guid batch, string key) =>
        _pendingTx?.GetValueOrDefault(batch)?.TryGetValue(key, out var staged) == true && !staged.IsTombstone && !IsCrdtChange(batch, key) && !WasChangeCancelled(batch, key);

    private void ApplyRecord(in LatticeMutation mutation)
    {
        if (mutation is { ReplacedAt: { } at })
            NoteReplacedAt(mutation.Key, mutation.IsTombstone ? mutation.Timestamp : mutation.BuildsOnDelete.GetValueOrDefault(), at);
        switch (mutation.Kind)
        {
            case MutationKind.Set:
                if (mutation.IsPrepared)
                    ApplyPreparedSet(mutation);
                else
                    ApplySet(mutation);
                break;
            case MutationKind.Delete:
                if (mutation.IsPrepared)
                    ApplyPreparedDelete(mutation);
                else
                    ApplyDelete(mutation);
                break;
            case MutationKind.DeleteRange:
                ApplyDeleteRange(mutation);
                break;
            case MutationKind.TxCommit:
                NoteEndOfWholeValues(mutation);
                ApplyTxCommit(mutation.TransactionId);
                AdvanceProjectionClock(mutation.Timestamp);
                break;
            case MutationKind.TxAbort:
                ApplyTxAbort(mutation.TransactionId, isAborted: true);
                AdvanceProjectionClock(mutation.Timestamp);
                break;
            case MutationKind.Tombstone:
                ApplyTombstoneReap(mutation);
                break;
            default:
                throw new ArgumentOutOfRangeException(
                    nameof(mutation),
                    mutation.Kind,
                    $"Unknown {nameof(MutationKind)} '{mutation.Kind}'.");
        }
    }

    Task<long> ILeafProjection.GetCheckpointOffsetAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        // Return the most recent offset the caller has communicated
        // (pending or persisted, whichever is higher) for the partition
        // the caller is currently scoped under. The "durably committed"
        // notion is preserved via FlushCheckpointAsync; this accessor
        // reports the materialiser's current view so a read-modify-
        // write caller observes its own most-recent advance.
        var partition = LatticeApplyOffsetContext.CurrentPartition ?? 0;
        return Task.FromResult(GetCurrentCheckpointForPartition(partition));
    }

    /// <summary>
    /// Returns the materialiser's current per-partition view of the
    /// projection checkpoint (max of pending and persisted) for
    /// <paramref name="partition"/>. Partition <c>0</c> always reflects
    /// the scalar <c>ProjectionCheckpointOffset</c> slot for wire-compat
    /// with legacy single-partition state.
    /// </summary>
    internal long GetCurrentCheckpointForPartition(int partition)
    {
        var persisted = GetPersistedCheckpointForPartition(partition);
        if (_pendingCheckpointOffsetsByPartition is not null
            && _pendingCheckpointOffsetsByPartition.TryGetValue(partition, out var pending))
        {
            return Math.Max(persisted, pending);
        }
        return persisted;
    }

    /// <summary>
    /// The single seam through which a <em>hinted</em> projection checkpoint is
    /// stamped: advances partition <paramref name="partition"/> to
    /// <paramref name="offset"/> only when that would move the checkpoint
    /// forward, and does nothing otherwise.
    /// <para>
    /// A hint is a WAL head captured at some earlier moment, so by the time it
    /// is stamped the target may already have applied past it - a split retry
    /// replays the heads captured at the original split, and both the donor and
    /// the sibling keep applying while the split is in flight.
    /// <c>ILeafProjection.SetCheckpointOffsetAsync</c> <em>rejects</em> a
    /// backward move by throwing <see cref="ArgumentOutOfRangeException"/>
    /// (which is load-bearing for its non-hint callers), so a stale hint that
    /// reached the seam would fault the enclosing batch. Every hint is
    /// therefore filtered here rather than at each call site: guarding one of
    /// two call sites and leaving the other is exactly how issue 905's fix left
    /// issue #3360 behind.
    /// </para>
    /// <para>
    /// The scope is opened inside this method, so a caller cannot stamp a hint
    /// against the wrong offset space, and the skip path opens no scope and
    /// starts no state machine - the split path is hot.
    /// </para>
    /// <para>
    /// A hint is also refused outright on a partition a starvation drive has
    /// latched as stale (issue #3477). That partition's WAL was trimmed past an
    /// offset its persisted checkpoint still needs, so the range between the
    /// checkpoint and the hinted head was never applied here. Stamping the hint
    /// would persist a checkpoint past rows the leaf does not hold - silent loss
    /// - and, because the latch is keyed on the persisted checkpoints, would
    /// clear the latch with nothing repaired. Only an apply or an operator reset
    /// may move a latched partition.
    /// </para>
    /// </summary>
    /// <param name="partition">The WAL partition ordinal the hint targets.</param>
    /// <param name="offset">
    /// The hinted read position, an inclusive checkpoint (one below a WAL head, issue
    /// #5760). Negative offsets - nothing applied - are ignored; 0 is "applied through
    /// offset 0" and is stamped.
    /// </param>
    private ValueTask ApplyCheckpointHintAsync(int partition, long offset)
    {
        if (offset < 0 || GetCurrentCheckpointForPartition(partition) >= offset)
        {
            return ValueTask.CompletedTask;
        }

        if (IsPartitionStaleLatched(partition))
        {
            LogCheckpointHintRefused(partition, offset);
            return ValueTask.CompletedTask;
        }

        return new ValueTask(StampCheckpointHintAsync(partition, offset));
    }

    /// <summary>
    /// Logs, once per latch, that a checkpoint hint was refused on a stale
    /// partition (issue #3477).
    /// </summary>
    private void LogCheckpointHintRefused(int partition, long offset)
    {
        var latch = _projectionStaleDriveLatch;
        if (ReferenceEquals(_checkpointHintRefusalLoggedFor, latch))
        {
            return;
        }

        _checkpointHintRefusalLoggedFor = latch;
        ResolveLogger()?.LogWarning(
            "Leaf {Leaf} on tree {Tree} refused a checkpoint hint to offset {Offset} on WAL partition {Partition}: a starvation drive found this partition stale, so the range between its persisted checkpoint ({Checkpoint}) and the hint was trimmed before this leaf applied it. Stamping the hint would persist a checkpoint past rows the leaf does not hold. The persisted checkpoint is left where it is; see docs/lattice/projection-rebuild.md.",
            context.GrainId,
            state.State.TreeId,
            offset,
            partition,
            GetPersistedCheckpointForPartition(partition));
    }

    /// <summary>
    /// The slow half of <see cref="ApplyCheckpointHintAsync"/>: opens the
    /// partition's apply-offset scope and drives the projection seam.
    /// </summary>
    private async Task StampCheckpointHintAsync(int partition, long offset)
    {
        using (LatticeApplyOffsetContext.BeginScope(partition, offset))
        {
            await ((ILeafProjection)this).SetCheckpointOffsetAsync(offset, CancellationToken.None);
        }
    }

    /// <summary>
    /// The partitions a checkpoint hint was stamped at while no durable snapshot covered them
    /// (#5877): a split sibling's birth hint, or a live advance. Activation memory. A partition
    /// leaves the set once a capture covers it.
    /// </summary>
    private HashSet<int>? _hintedUncoveredPartitions;

    /// <summary>
    /// How long a leaf born in this activation waits for the birth hint its creator applies
    /// after the birth (#6166) before its coverage-lag tick drives it as starved: a split's
    /// sibling, or a bulk append's leaf, whose hint follows the graft's narrow.
    /// </summary>
    internal static readonly TimeSpan BirthHintGrace = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The <see cref="Stopwatch"/> timestamp until which this activation awaits its birth hint
    /// (<see cref="BirthHintGrace"/>); 0 when it awaits none.
    /// </summary>
    private long _birthHintAwaitedUntil;

    /// <summary>
    /// Whether this leaf, born in this activation, still awaits the birth hint its creator
    /// applies after the birth (#6166). Its rows came with the birth, so a starvation drive
    /// before the hint lands replays every partition from its start for nothing: under load
    /// the hint follows the birth by the shard root's whole serial turn, and a born leaf's
    /// first coverage tick, jittered across the coverage-lag period, can land in between.
    /// </summary>
    private bool IsAwaitingBirthHint() =>
        _birthHintAwaitedUntil != 0 && Stopwatch.GetTimestamp() < _birthHintAwaitedUntil;

    /// <summary>
    /// Marks <paramref name="partition"/> when a hint delivered to this leaf - a split
    /// sibling's birth hint from its donor, or a bulk switch's - would give it its first
    /// checkpoint while no durable snapshot covers it (#5877). The leaf's own split
    /// self-advance and its live advance are not hints delivered to it, and keep their path.
    /// </summary>
    private void NoteHintAtUncoveredPartition(int partition, long offset)
    {
        if (offset >= 0
            && GetPersistedCheckpointForPartition(partition) < 0
            && DurableSnapshotCoverageForPartition(partition) < 0)
        {
            (_hintedUncoveredPartitions ??= new HashSet<int>()).Add(partition);
        }
    }

    /// <summary>
    /// Set when a hint capture failed (#5877, H2): no further hint capture is attempted until
    /// the next coverage-lag tick or the graceful-deactivation flush, so a failing store is
    /// asked once per tick, never once per flush. Never charged to the zero-coverage repair
    /// budget.
    /// </summary>
    private bool _hintCaptureDeferred;

    /// <summary>Re-allows a hint capture deferred by a failure; the coverage-lag tick calls it.</summary>
    private void RearmHintCapture() => _hintCaptureDeferred = false;

    /// <summary>
    /// Whether <paramref name="partition"/>'s advance is a hint held back from persistence until a
    /// capture covers it (#5877, H2): stamped uncovered, still uncovered, and never persisted
    /// above <c>-1</c>. The hint path owns its capture, so the zero-coverage repair neither fires
    /// for it nor charges its budget.
    /// </summary>
    private bool IsHeldUncoveredHint(int partition) =>
        _hintedUncoveredPartitions is { } marked
        && marked.Contains(partition)
        && GetPersistedCheckpointForPartition(partition) < 0
        && DurableSnapshotCoverageForPartition(partition) < 0;

    /// <summary>
    /// Captures this leaf's cache before a flush persists a hinted checkpoint at a partition no
    /// durable snapshot covers (a5e2e2ef's H1-H5 on #5877). The capture claims each partition's
    /// current checkpoint, the pending hint included: a split sibling's cache was filled from its
    /// donor's at a frontier at or above the hint (H1), and a live advance's target is a position
    /// the leaf has applied through. Runs on a flush only - the coalescing due-flush, the tick's
    /// bank step, an explicit flush, the graceful-deactivation flush - never on the write path
    /// (H4). A capture that fails, or one already in flight, leaves the hint held (H2).
    /// </summary>
    private async Task CaptureUncoveredHintsBeforePersistAsync(CancellationToken cancellationToken, bool deactivating = false)
    {
        if (_hintedUncoveredPartitions is not { Count: > 0 } marked
            || _pendingCheckpointOffsetsByPartition is not { Count: > 0 } pending
            || _snapshotCaptureInFlight
            || (_hintCaptureDeferred && !deactivating))
        {
            return;
        }

        var due = false;
        foreach (var partition in marked)
        {
            if (pending.ContainsKey(partition) && DurableSnapshotCoverageForPartition(partition) < 0)
            {
                due = true;
                break;
            }
        }

        if (!due)
        {
            return;
        }

        await TryCaptureSnapshotForAdvisoryAsync(cancellationToken);
        foreach (var partition in marked)
        {
            if (pending.ContainsKey(partition) && DurableSnapshotCoverageForPartition(partition) < 0)
            {
                _hintCaptureDeferred = true;
                return;
            }
        }
    }

    /// <summary>
    /// Removes from <paramref name="pending"/> every hinted advance at a partition still
    /// uncovered and returns them, or <see langword="null"/> when there are none; partitions now
    /// covered leave the hinted set. The caller persists the rest and restores the held advances
    /// as pending (<see cref="RestoreHeldHints"/>), so a hint is never persisted above coverage
    /// (H2, H3). An advance below the log's oldest record is held in the same way, and so is one
    /// over reads the log has not confirmed (#7009).
    /// </summary>
    private Dictionary<int, long>? HoldBackUncoveredHints(Dictionary<int, long> pending)
    {
        Dictionary<int, long>? held = null;
        for (var partition = 0; partition < _belowOldestRecord?.Length; partition++)
        {
            if (_belowOldestRecord[partition] && pending.Remove(partition, out var low))
            {
                (held ??= new Dictionary<int, long>())[partition] = low;
            }
        }

        for (var partition = 0; partition < _replayStarts?.Length; partition++)
        {
            if (pending.TryGetValue(partition, out var unproven) && unproven > KnownWholeUpTo(partition))
            {
                pending.Remove(partition);
                (held ??= new Dictionary<int, long>())[partition] = unproven;
            }
        }

        if (_hintedUncoveredPartitions is not { Count: > 0 } marked)
        {
            return held;
        }

        marked.RemoveWhere(partition => DurableSnapshotCoverageForPartition(partition) >= 0);
        foreach (var partition in marked)
        {
            if (pending.Remove(partition, out var offset))
            {
                (held ??= new Dictionary<int, long>())[partition] = offset;
            }
        }

        return held;
    }

    /// <summary>Returns advances <see cref="HoldBackUncoveredHints"/> held to the pending set, keeping the higher per partition.</summary>
    private void RestoreHeldHints(Dictionary<int, long>? held)
    {
        if (held is null)
        {
            return;
        }

        var pending = _pendingCheckpointOffsetsByPartition ??= new Dictionary<int, long>();
        foreach (var (partition, offset) in held)
        {
            if (!pending.TryGetValue(partition, out var newer) || offset > newer)
            {
                pending[partition] = offset;
            }
        }
    }

    /// <summary>
    /// The partitions whose latest checkpoint advance came from the live advance (#5572), not
    /// from a replay or a hint. Activation memory. A resident leaf applies its own writes
    /// synchronously, so the live advance's checkpoint is no claim about undrained work: the
    /// cursor report for such a partition carries the HLC only and withdraws its advisory
    /// offset (#5981). A later replay or hint advance claims an offset again.
    /// </summary>
    private HashSet<int>? _liveAdvancedPartitions;

    /// <summary>
    /// The one stamp the live advance is about to make, set immediately before its call into
    /// <see cref="ILeafProjection.SetCheckpointOffsetAsync"/> and consumed there before any await.
    /// The origin travels with that call alone: <c>_liveAdvanceInFlight</c> stays set across the
    /// live advance's awaits, so a replay or hint advance interleaving on this
    /// <c>[AlwaysInterleave]</c> activation must not read it (#5981, S1).
    /// </summary>
    private (int Partition, long Offset)? _liveAdvanceStamp;

    /// <summary>Records whether <paramref name="partition"/>'s latest advance was the live advance's.</summary>
    private void NoteCheckpointAdvanceOrigin(int partition, bool live)
    {
        if (live)
        {
            (_liveAdvancedPartitions ??= new HashSet<int>()).Add(partition);
        }
        else
        {
            _liveAdvancedPartitions?.Remove(partition);
        }
    }

    /// <summary>Whether <paramref name="partition"/>'s latest advance was the live advance's.</summary>
    private bool IsLiveAdvancedPartition(int partition) =>
        _liveAdvancedPartitions is { } live && live.Contains(partition);

    private long GetPersistedCheckpointForPartition(int partition)
    {
        if (partition == 0)
        {
            // Partition 0 lives in the scalar slot, which has no initializer and
            // is therefore born 0 rather than at the -1 "nothing applied"
            // sentinel every other partition uses (issue #2703). An unassigned 0
            // is genuinely ambiguous - it means either "checkpointed at offset
            // 0" or "never checkpointed" - so resolve it the conservative way
            // and report the sentinel. Under-reporting progress costs at most a
            // re-read of WAL offset 0, whose apply is idempotent; over-reporting
            // it skips the replay advance that would have recorded the
            // checkpoint, which is the defect itself. The first assignment sets
            // ProjectionCheckpointOffsetAssigned, after which a persisted 0 is
            // read at face value and the deferral disappears for good.
            //
            // This is the ONLY place the ambiguity is resolved. Every consumer
            // of a per-partition checkpoint reads through this accessor, so all
            // of them are honest by construction rather than by each carrying
            // its own guard.
            if (state.State.ProjectionCheckpointOffset == 0
                && state.State.ProjectionCheckpointOffsetAssigned != true)
            {
                return -1L;
            }
            return state.State.ProjectionCheckpointOffset;
        }
        var arr = state.State.ProjectionCheckpointOffsetsByPartition;
        if (arr is null || partition >= arr.Length)
            return -1L; // "nothing applied" sentinel - legacy state has no per-partition value.
        return arr[partition];
    }

    private void SetPersistedCheckpointForPartition(int partition, long value)
    {
        if (partition == 0)
        {
            state.State.ProjectionCheckpointOffset = value;
            // Records that the scalar now holds an assigned value, so a
            // persisted 0 stops reading as the ambiguous type default
            // (issue #2703).
            state.State.ProjectionCheckpointOffsetAssigned = true;
        }
        // Mirror partition 0 into the array slot (when present) so a
        // host that later reads ProjectionCheckpointOffsetsByPartition
        // observes a consistent picture; mirror non-zero partitions
        // into the array slot, growing it on first write. We never
        // shrink: the array's length is the maximum partition count
        // ever observed on this leaf.
        var arr = state.State.ProjectionCheckpointOffsetsByPartition;
        if (arr is null)
        {
            if (partition == 0)
                return; // legacy single-partition state, scalar slot suffices.
            arr = new long[partition + 1];
            // Seed every slot to the -1 "nothing applied" sentinel
            // except partition 0, which mirrors the scalar slot.
            for (var i = 0; i < arr.Length; i++)
                arr[i] = -1L;
            arr[0] = GetPersistedCheckpointForPartition(0);
            arr[partition] = value;
            state.State.ProjectionCheckpointOffsetsByPartition = arr;
            return;
        }
        if (partition >= arr.Length)
        {
            var grown = new long[partition + 1];
            arr.CopyTo(grown, 0);
            for (var i = arr.Length; i < grown.Length; i++)
                grown[i] = -1L;
            grown[partition] = value;
            state.State.ProjectionCheckpointOffsetsByPartition = grown;
            return;
        }
        arr[partition] = value;
    }

    async Task ILeafProjection.SetCheckpointOffsetAsync(long offset, CancellationToken cancellationToken)
    {
        // Consumed before the first await, so no interleaved caller can inherit the live
        // advance's origin (#5981, S1).
        var liveStamp = _liveAdvanceStamp;
        _liveAdvanceStamp = null;
        cancellationToken.ThrowIfCancellationRequested();
        var partition = LatticeApplyOffsetContext.CurrentPartition ?? 0;
        var persisted = GetPersistedCheckpointForPartition(partition);
        long current = persisted;
        if (_pendingCheckpointOffsetsByPartition is not null
            && _pendingCheckpointOffsetsByPartition.TryGetValue(partition, out var p))
        {
            current = Math.Max(persisted, p);
        }

        if (offset < current)
        {
            throw new ArgumentOutOfRangeException(
                nameof(offset),
                offset,
                $"Projection checkpoint must be monotonically non-decreasing; current offset for partition {partition} is {current}.");
        }

        // Clamp the requested advance back behind any unresolved saga
        // prepare for this partition. See the multi-partition note in
        // RemovePendingTxOffsetsForTransaction: the clamp is partition-
        // scoped because cross-partition offsets are disjoint, and it skips
        // durably recorded prepares (issue #2165). Never substitute a
        // whole-leaf minimum here (issue #2469).
        if (MinUnresolvedPrepareOffsetForPartition(partition) is long minPrepare)
        {
            var clampFloor = minPrepare - 1;
            if (offset > clampFloor)
            {
                offset = clampFloor;
            }
        }

        if (offset < current)
        {
            // Clamp drove the requested offset back behind the current
            // materialised position. Silent no-op.
            return;
        }

        if (offset == current)
        {
            // Idempotent re-assert is a force-flush signal.
            await FlushPendingCheckpointAsync(persistEvenWithoutPendingAdvance: true);
            return;
        }

        (_pendingCheckpointOffsetsByPartition ??= new Dictionary<int, long>())[partition] = offset;
        var live = liveStamp == (partition, offset);
        NoteCheckpointAdvanceOrigin(partition, live: live);
        if (!live && CappedCatchUpRead.Value)
        {
            // #5941: a catch-up read capped below the head moves the checkpoint without
            // being stall progress, as a live advance does not count (#5851 B, BH1).
            _checkpointLiveAdvancedSinceStallCheck += offset - current;
        }

        // Coalescing predicate: persist if either threshold has been
        // exceeded. Zero interval means every-entry mode.
        var options = await GetOptionsAsync();
        if (IsCheckpointPersistDue(options, offset - persisted))
        {
            await FlushPendingCheckpointAsync(persistEvenWithoutPendingAdvance: false);
        }
    }

    /// <summary>
    /// The checkpoint-coalescing predicate: <c>true</c> when a pending advance
    /// of <paramref name="pendingEntries"/> entries past the persisted
    /// checkpoint must be persisted now rather than held pending. Persists in
    /// every-entry mode (a zero <c>MaterialiserCheckpointInterval</c>), once the
    /// advance reaches <c>MaterialiserCheckpointEntries</c>, or once the
    /// interval has elapsed since the last durable persist.
    /// <para>
    /// Shared by <see cref="ILeafProjection.SetCheckpointOffsetAsync"/>, which
    /// evaluates it as each advance is recorded, and by
    /// <see cref="IsResidualPendingCheckpointPersistDue"/>, which re-evaluates it
    /// on the coverage-lag tick against an advance no later call will revisit
    /// (issue #3608). One predicate at both sites is what keeps the tick from
    /// flushing anything the coalescing window would still hold pending.
    /// </para>
    /// </summary>
    private bool IsCheckpointPersistDue(LatticeOptions options, long pendingEntries) =>
        !WaitsAfterRefusedRow
        && (options.MaterialiserCheckpointInterval == TimeSpan.Zero
        || (!_deferringCutStampPersists
            && ((!_bankingIncrementalReplayProgress && !_deferringActivationPersists && pendingEntries >= options.MaterialiserCheckpointEntries)
                || HasIntervalElapsed(options.MaterialiserCheckpointInterval))));

    /// <summary>
    /// Set while a consistent cut stamps its partitions (#6166), so each stamp records its
    /// advance pending and the cut persists them in one flush after its last stamp, where
    /// <see cref="IsResidualPendingCheckpointPersistDue"/> judges them as each stamp would
    /// have. Deferral only: every reader follows the persisted checkpoint, which lags the
    /// pending one exactly as it does inside the coalescing window.
    /// </summary>
    private bool _deferringCutStampPersists;

    /// <summary>
    /// Set while a catch-up replay records an incremental bank (issue #5851, O3a), so
    /// <see cref="IsCheckpointPersistDue"/> persists it on the interval alone, not on the
    /// entry count. Spans the one <see cref="ILeafProjection.SetCheckpointOffsetAsync"/>
    /// call the bank makes, including its awaits, so another persist interleaved on this
    /// activation in that window is judged without the entry trigger too (review N3).
    /// That is cost only: such a persist is deferred to the interval, the coverage-lag
    /// tick or the catch-up's end bank, never made early, and every reader still follows
    /// the persisted checkpoint.
    /// </summary>
    private bool _bankingIncrementalReplayProgress;

    /// <summary>
    /// Set while a warm activation replays (#6166), so the advances its cut stamps and its
    /// replay banks persist on the interval alone, not on the entry count. On a 6M-key
    /// tree the cut's persist was half the cost of an activation that the cut carried to
    /// the head, paid while the activation held a replay permit and before the leaf served
    /// its first read. The coverage-lag timer's first tick persists the residual instead
    /// (<see cref="IsResidualPendingCheckpointPersistDue"/>), on a turn that holds no
    /// permit, and an activation with no timer persists it once the replay has returned.
    /// Deferral only: every reader follows the persisted checkpoint, which lags the
    /// pending one exactly as it does inside the coalescing window, and a lost activation
    /// re-derives the advance from the cut on its next one.
    /// </summary>
    private bool _deferringActivationPersists;

    /// <summary>Sets <see cref="_deferringActivationPersists"/> as a warm activation replay does, for tests.</summary>
    internal bool DeferringActivationPersistsForTest
    {
        set => _deferringActivationPersists = value;
    }

    /// <summary>
    /// <c>true</c> when this activation holds a pending checkpoint advance that
    /// <see cref="IsCheckpointPersistDue"/> now says must be persisted, judged
    /// on the largest per-partition advance past the persisted checkpoint.
    /// <para>
    /// Issue #3608. The predicate is otherwise evaluated only inside
    /// <see cref="ILeafProjection.SetCheckpointOffsetAsync"/>, so a residual
    /// advance below <c>MaterialiserCheckpointEntries</c> that arrived inside the
    /// interval - typically the last partition an activation replay reconciled -
    /// stayed pending for as long as the leaf stayed resident and write-idle:
    /// no later advance arrived to re-ask the question, and the leaf's durable
    /// checkpoint, and so its durable pin and the tree's WAL trim floor, froze
    /// below its in-memory position. The coverage-lag tick asks it instead.
    /// </para>
    /// <para>
    /// Allocation-free: the dictionary's struct enumerator and the persisted
    /// checkpoint reads allocate nothing, so a tick that finds nothing due costs
    /// only the walk.
    /// </para>
    /// </summary>
    private bool IsResidualPendingCheckpointPersistDue(LatticeOptions options)
    {
        if (_pendingCheckpointOffsetsByPartition is not { Count: > 0 } pending)
        {
            return false;
        }

        long largestPendingEntries = 0;
        foreach (var (partition, offset) in pending)
        {
            var pendingEntries = offset - GetPersistedCheckpointForPartition(partition);
            if (pendingEntries > largestPendingEntries)
            {
                largestPendingEntries = pendingEntries;
            }
        }

        return IsCheckpointPersistDue(options, largestPendingEntries);
    }

    async Task ILeafProjection.FlushCheckpointAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await FlushPendingCheckpointAsync(persistEvenWithoutPendingAdvance: false);
    }

    /// <summary>
    /// The <c>checkpoint_flush</c> graceful-deactivation barrier: the
    /// teardown persist. Commits the pending advance exactly as
    /// <see cref="FlushPendingCheckpointAsync"/> does (with
    /// <c>persistEvenWithoutPendingAdvance: false</c>, which is what
    /// <see cref="ILeafProjection.FlushCheckpointAsync"/> passes), and then runs
    /// the deactivation shape of the post-persist tail,
    /// <see cref="CompleteDeactivationCheckpointFlushTailAsync"/>, which publishes
    /// the final advance's durable pin once its snapshot recheck has run
    /// (issues #3393, #3599).
    /// </summary>
    /// <remarks>
    /// The commit prologue is shared with <see cref="FlushPendingCheckpointAsync"/>
    /// through <see cref="ApplyPendingCheckpointAdvance"/>, and its rollback
    /// through <see cref="RollbackCheckpointCommit"/>. Only the persist and the
    /// tail are restated, so the persist path shared with every other caller -
    /// the coalescing fast path, the idempotent re-assert, the interface flush -
    /// and its tail <see cref="CompleteCheckpointFlushTailAsync"/> stay
    /// byte-identical: no new argument, no new branch, no change to the
    /// steady-state allocation profile.
    /// <para>
    /// This previously duplicated the four-line commit with a "keep the two
    /// commit sequences in step" comment as the only thing holding them
    /// together. Issue #4017 is the demonstration that this did not work: both
    /// copies committed into <c>state.State</c> before awaiting the persist, so
    /// both advertised a durable materialiser pin over an advance that a failed
    /// write had never recorded. The deactivation fixtures still pin this
    /// method's observable effects (persisted checkpoint, digest dirtied and
    /// published, the cache-backed-coverage latch), and
    /// <c>Failed_deactivation_checkpoint_persist_publishes_no_durable_pin_past_the_last_durably_written_checkpoint</c>
    /// now pins the failure path here specifically, so a fix or a regression
    /// reaching only one site is caught.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">The deactivation deadline.</param>
    private async Task FlushPendingCheckpointOnDeactivateAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!await MayStoreReplayProgressAsync())
            return;

        // #5877, H2: capture a hinted partition no snapshot covers before persisting it.
        await CaptureUncoveredHintsBeforePersistAsync(cancellationToken, deactivating: true);
        var partitionCount = await PartitionsToNoteAsync();

        if (_pendingCheckpointOffsetsByPartition is not { Count: > 0 } pending)
        {
            return;
        }

        var held = HoldBackUncoveredHints(pending);
        if (held is not null)
        {
            // #6166: this activation ends with a checkpoint no capture covered, so its next
            // activation replays that partition from its persisted start.
            AwaitDiagnostics.Count("leaf.deactivate.hint-left-unpersisted");
        }

        if (pending.Count == 0)
        {
            _pendingCheckpointOffsetsByPartition = held;
            return;
        }

        var undo = ApplyPendingCheckpointAdvance(pending, partitionCount);
        var discardedSagaPrepareUndo = CloneDiscardedSagaPrepares(state.State.DiscardedSagaPrepares);
        PruneDiscardedSagaPreparesCoveredByCheckpoints();
        try
        {
            await PersistAsync();
        }
        catch
        {
            // Issue #4017: the durable write failed, so the advance is NOT
            // durable and must not be readable as though it were.
            RollbackCheckpointCommit(in undo, pending);
            RestoreDiscardedSagaPrepares(discardedSagaPrepareUndo);
            RestoreHeldHints(held);
            throw;
        }

        RestoreHeldHints(held);

        // Durable write committed; the tail is contained exactly as the
        // ordinary tail is (#2220).
        _lastCheckpointPersistTimestamp = Stopwatch.GetTimestamp();
        await CompleteDeactivationCheckpointFlushTailAsync(cancellationToken);
    }

    /// <summary>
    /// Synchronously flushes any pending checkpoint advance to durable
    /// storage. Called from <see cref="ILeafProjection.FlushCheckpointAsync"/>,
    /// from idempotent re-assert in <see cref="ILeafProjection.SetCheckpointOffsetAsync"/>, 
    /// from the coalescing fast-path when a threshold is met, and from
    /// the grain's graceful-deactivation hook so an unflushed advance
    /// is not lost on a clean shutdown.
    /// </summary>
    /// <param name="persistEvenWithoutPendingAdvance">
    /// When <c>true</c>, persist the leaf state even if no checkpoint
    /// advance is pending. Used by idempotent re-assert to commit
    /// in-memory Apply work that has accumulated since the previous
    /// persist.
    /// </param>
    private async Task FlushPendingCheckpointAsync(bool persistEvenWithoutPendingAdvance)
    {
        if (!await MayStoreReplayProgressAsync())
            return;

        // Retire applied-terminal witnesses the registry has forgotten (issue
        // #4545) ahead of the write that persists the witness. Throttled and
        // best-effort: it never fails the flush.
        await PruneTerminalWitnessAsync();

        // #5877, H2: capture a hinted partition no snapshot covers before persisting it.
        await CaptureUncoveredHintsBeforePersistAsync(CancellationToken.None);
        var partitionCount = await PartitionsToNoteAsync();

        Dictionary<int, long>? held = null;
        if (_pendingCheckpointOffsetsByPartition is { Count: > 0 } toCommit)
        {
            held = HoldBackUncoveredHints(toCommit);
            if (toCommit.Count == 0)
            {
                // Every pending advance is an uncovered hint: no checkpoint is persisted
                // and the advance stays pending; a re-assert still persists the leaf below.
                _pendingCheckpointOffsetsByPartition = held;
                held = null;
                toCommit = null;
            }
        }
        else
        {
            toCommit = null;
        }

        if (toCommit is { } pending)
        {
            var undo = ApplyPendingCheckpointAdvance(pending, partitionCount);
            var discardedSagaPrepareUndo = CloneDiscardedSagaPrepares(state.State.DiscardedSagaPrepares);
            PruneDiscardedSagaPreparesCoveredByCheckpoints();
            try
            {
                await PersistAsync();
            }
            catch (Exception ex)
            {
                // Issue #4017: the durable write failed, so the advance is NOT
                // durable and must not be readable as though it were.
                RollbackCheckpointCommit(in undo, pending);
                RestoreDiscardedSagaPrepares(discardedSagaPrepareUndo);
                RestoreHeldHints(held);
                _rowWriteFault = ex;
                throw;
            }

            RestoreHeldHints(held);
            // The durable advance has now committed. Per the #2220
            // invariant, no failure in the post-persist notification tail
            // (cursor report, inline upward digest publish, snapshot
            // recheck) may propagate out of this flush and destroy the
            // activation once the durable write has landed.
            await CompleteCheckpointFlushTailAsync();
            return;
        }

        if (persistEvenWithoutPendingAdvance)
        {
            var discardedSagaPrepareUndo = CloneDiscardedSagaPrepares(state.State.DiscardedSagaPrepares);
            PruneDiscardedSagaPreparesCoveredByCheckpoints();
            try
            {
                await PersistAsync();
            }
            catch (Exception ex)
            {
                RestoreDiscardedSagaPrepares(discardedSagaPrepareUndo);
                _rowWriteFault = ex;
                throw;
            }
            // Durable write committed; contain the post-persist tail so a
            // notification failure cannot destroy the activation (#2220).
            await CompleteCheckpointFlushTailAsync();
        }
    }

    /// <summary>
    /// Runs the post-persist notification tail of a checkpoint flush -
    /// the cursor report, the inline upward digest publish, and the
    /// periodic snapshot recheck - with each step contained so a failure
    /// cannot propagate out of <see cref="FlushPendingCheckpointAsync"/>
    /// once the durable write has already committed.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The invariant (issue #2220): after <c>PersistAsync</c> commits the
    /// advanced checkpoint, this activation is durably correct. The
    /// remaining steps are notifications, not part of the durability
    /// contract <c>PersistAsync</c> has already satisfied, so none of them
    /// may tear the activation down. The field mechanism was the inline
    /// upward digest publish: a synchronous parent-chain publish whose
    /// latency consumed the activation budget during cold replay, so the
    /// flush faulted, the activation was destroyed, and the reactivation
    /// re-drove the same replay - a loop. Containing the tail breaks that
    /// loop.
    /// </para>
    /// <para>
    /// Each failure is recorded at warning with its exception, never
    /// swallowed silently, so a genuine upward cascade (for example an
    /// issue #2218-class fault) stays observable. Each is ALSO counted on
    /// <see cref="LatticeMetrics.LeafCheckpointFlushTailFailures"/>, tagged
    /// with the step, because a log line was the only signal these steps
    /// produced: the enclosing <c>checkpoint_flush</c> deactivation barrier
    /// reports success when the durable write lands and only the tail
    /// faults, so the barrier counter read zero while every leaf in a silo
    /// faulted here (issue #3393). The digest stays dirty
    /// on a failed publish (<c>PublishCurrentDigestAndClearDirtyAsync</c>
    /// clears the flag only on success) so the coalescing timer or the
    /// next mutation re-drives it; the cursor report and snapshot recheck
    /// are idempotent and re-run on the next flush. Steps are contained
    /// independently so a failure in one does not skip the others.
    /// </para>
    /// </remarks>
    private async Task CompleteCheckpointFlushTailAsync()
    {
        _lastCheckpointPersistTimestamp = Stopwatch.GetTimestamp();
        _refusedRow = null;

        try
        {
            await ReportCursorIfActiveAsync();
        }
        catch (Exception ex)
        {
            RecordCheckpointFlushTailFailure(LatticeMetrics.CheckpointFlushTailCursorReport);
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId}: cursor report failed after a durable checkpoint flush; the checkpoint is "
                + "persisted and the report re-drives on the next flush. The activation is retained (#2220).",
                context.GrainId);
        }

        try
        {
            // Structural callers bypass the c2-xxviii coalescing window so
            // the parent's chained-fold observes the new checkpoint offset
            // before this method returns. A publish fault or its bounded
            // latency (see PublishCurrentDigestAsync) must not propagate:
            // the durable write has committed and the digest stays dirty
            // for out-of-band re-drive.
            await PublishDigestUpwardInlineAsync();
        }
        catch (Exception ex)
        {
            RecordCheckpointFlushTailFailure(LatticeMetrics.CheckpointFlushTailInlineDigestPublish);
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId}: inline upward digest publish failed after a durable checkpoint flush; the "
                + "checkpoint is persisted, the digest stays dirty and the publish re-drives out of band. "
                + "The activation is retained (#2220).",
                context.GrainId);
        }

        var keptRevisionBeforeRecheck = _snapshotKeptRevision;
        try
        {
            // Arm the coverage-lag bound here as well as at activation. A leaf
            // BORN in this activation has no tree id when the replay samples it
            // (the birth seam seeds it afterwards), so the activation site
            // declines - correctly, since arming there would resolve options for
            // an empty id and can deadlock the silo. This site runs on a leaf
            // that has provably been seeded and has provably persisted a
            // checkpoint, which is exactly the population the bound is for, and
            // the call is idempotent so it costs one field read thereafter.
            await EnsureCoverageLagTimerAsync();
            await MaybeRunPeriodicSnapshotRecheckAsync(fromCheckpointPersist: true);
        }
        catch (Exception ex)
        {
            RecordCheckpointFlushTailFailure(LatticeMetrics.CheckpointFlushTailSnapshotRecheck);
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId}: periodic snapshot recheck failed after a durable checkpoint flush; the "
                + "checkpoint is persisted and the recheck re-runs on the next flush. The activation is "
                + "retained (#2220).",
                context.GrainId);
        }

        // A starvation drive or warm rescue persists through this tail and then
        // publishes after its own recheck, so publishing here too would only
        // send the same pin twice.
        if (_snapshotKeptRevision == keptRevisionBeforeRecheck
            || _starvationDriveInFlight
            || _warmRescueInFlight)
        {
            return;
        }

        try
        {
            // Issue #3599. The cursor report above published the pin BEFORE the
            // recheck, so it was clamped at the pre-capture coverage, and a
            // capture the store just kept restamped coverage. Without this
            // publish nothing banks the higher pin until the next checkpoint
            // persist, which a write-idle leaf never produces. Published only
            // when a capture actually landed, so the steady-state tail keeps its
            // single debounced mirror and no extra round trip.
            await FlushDurableMaterialiserFrontierAsync();
            _durableFrontierBarriered = true;
        }
        catch (Exception ex)
        {
            RecordCheckpointFlushTailFailure(LatticeMetrics.CheckpointFlushTailCursorReport);
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId}: publishing the durable pin after a snapshot capture failed; the checkpoint "
                + "and coverage are persisted and the pin republishes on the next flush or coverage-lag "
                + "tick. The activation is retained (#2220, #3599).",
                context.GrainId);
        }
    }

    /// <summary>
    /// The deactivation shape of <see cref="CompleteCheckpointFlushTailAsync"/>,
    /// run for the teardown persist only (issue #3393).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>The final advance's pin is published here, and awaited.</b> On the
    /// ordinary tail the pin rides the cursor report as a debounced
    /// fire-and-forget mirror, which is right for the steady state and wrong
    /// for the last persist of an activation: nothing guarantees a debounced
    /// write lands before the activation is gone, and the dedicated
    /// <c>frontier_pin</c> barrier that was meant to cover it runs after the
    /// snapshot capture, by which point the recorded drain had already torn
    /// every activation down. So the durable write of the advance this persist
    /// just committed happens in this tail, through the batched, awaited
    /// <see cref="FlushDurableMaterialiserFrontierAsync"/>, ahead of every later
    /// barrier the teardown runs. The pin it publishes is unchanged in shape:
    /// resolved per partition by <c>ResolveDurablePinForPartition</c> from the
    /// PERSISTED checkpoint (never the pending one, issue #3476) and capped by
    /// durable snapshot coverage. This is not a write-through: it runs once per
    /// deactivation, and the pin grain's own batching is untouched.
    /// </para>
    /// <para>
    /// <b>The pin is published before the snapshot recheck and again after it
    /// when a capture landed</b> (issue #3599). The first publish is #3393's:
    /// it precedes the recheck so a recheck that overruns the drain deadline or
    /// throws can never cost the teardown its pin. Because the pin is clamped
    /// by durable coverage and coverage is restamped only by a capture the store
    /// kept, that first publish carries the pre-capture coverage; when the
    /// recheck's capture is kept (the kept revision moved, the same gate the
    /// ordinary tail uses) the pin is republished at the post-capture coverage
    /// rather than left to the <c>frontier_pin</c> barrier, which a drain
    /// deadline most often skips. The clamp itself is unchanged: each publish
    /// carries <c>min(persisted, coverage at publish time)</c> and never more.
    /// </para>
    /// <para>
    /// <b>The inline upward digest publish is deferred</b>, not dropped: it is
    /// flagged and published by <c>OnDeactivateAsync</c> after the durability
    /// barriers, still attributed to this tail's inline-digest step. It is the
    /// slow step - a synchronous parent-chain hop - and running it here put
    /// its latency in front of the snapshot capture and the pin, which is the
    /// mechanism #3393 records.
    /// </para>
    /// <para>
    /// The coverage-lag timer is NOT re-armed here, unlike the ordinary tail:
    /// <c>OnDeactivateAsync</c> disposed it before the first barrier precisely so
    /// no tick races the final capture.
    /// </para>
    /// <para>
    /// Each step is contained and counted on
    /// <see cref="LatticeMetrics.LeafCheckpointFlushTailFailures"/> exactly as on
    /// the ordinary tail, the pin publish under the cursor-report step it
    /// previously rode on, so the durable write that has already committed is
    /// never undone by a notification failure (#2220).
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">The deactivation deadline.</param>
    private async Task CompleteDeactivationCheckpointFlushTailAsync(CancellationToken cancellationToken)
    {
        _deactivationInlineDigestDeferred = true;

        // Issue #3393: the final advance's pin is published FIRST, ahead of the
        // recheck, so a recheck that overruns the drain deadline or throws can
        // never cost the teardown its pin. It resolves per partition to
        // min(persisted, existing coverage).
        await PublishDeactivationDurablePinAsync(afterRecheck: false, cancellationToken);


        var keptRevisionBeforeRecheck = _snapshotKeptRevision;
        try
        {
            await MaybeRunPeriodicSnapshotRecheckAsync(fromCheckpointPersist: true);
        }
        catch (Exception ex)
        {
            RecordCheckpointFlushTailFailure(LatticeMetrics.CheckpointFlushTailSnapshotRecheck);
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId}: periodic snapshot recheck failed after the final checkpoint flush of a "
                + "graceful deactivation; the checkpoint is persisted, its durable pin was already published at "
                + "the existing coverage, and the deactivation snapshot capture still runs (#2220, #3599).",
                context.GrainId);
        }

        // Issue #3599: a capture the store kept during the recheck restamped
        // coverage, so the pin published above is clamped at the PRE-capture
        // coverage. Republish now rather than leave the post-capture value to
        // the frontier_pin barrier, the step a drain deadline most often skips.
        // Gated on the kept revision exactly as the ordinary tail is, so a
        // recheck that captured nothing, failed, or had its save declined costs
        // no second round trip, and the clamp is never loosened.
        if (_snapshotKeptRevision != keptRevisionBeforeRecheck)
        {
            await PublishDeactivationDurablePinAsync(afterRecheck: true, cancellationToken);

        }

        try
        {
            await ReportCursorIfActiveAsync(publishDurablePin: false);
        }
        catch (Exception ex)
        {
            RecordCheckpointFlushTailFailure(LatticeMetrics.CheckpointFlushTailCursorReport);
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId}: cursor report failed after the final checkpoint flush of a graceful "
                + "deactivation; the checkpoint is persisted and its durable pin was already published (#3393).",
                context.GrainId);
        }
    }

    /// <summary>
    /// Publishes the durable pin from <see cref="CompleteDeactivationCheckpointFlushTailAsync"/>
    /// through the batched, awaited durable-pin flush, and never throws. A pin the
    /// store acknowledges here is recorded as this deactivation's acknowledgement,
    /// which lets the <c>frontier_pin</c> barrier that follows elide a republish it
    /// dominates (#3643).
    /// </summary>
    /// <param name="afterRecheck">
    /// <see langword="false"/> for the #3393 publish that precedes the recheck;
    /// <see langword="true"/> for the #3599 republish after a capture the store kept.
    /// </param>
    /// <param name="cancellationToken">The deactivation deadline.</param>
    private async Task PublishDeactivationDurablePinAsync(bool afterRecheck, CancellationToken cancellationToken)
    {
        try
        {
            await FlushDurableMaterialiserFrontierCoreAsync(DurablePinFlushPurpose.DeactivationTail, cancellationToken);

            // The first-real-frontier batched flush the cursor report would
            // otherwise perform has just happened.
            _durableFrontierBarriered = true;
        }
        catch (Exception ex)
        {
            RecordCheckpointFlushTailFailure(LatticeMetrics.CheckpointFlushTailCursorReport);
            if (afterRecheck)
            {
                ResolveLogger()?.LogWarning(
                    ex,
                    "Leaf {GrainId}: republishing the durable pin after the final snapshot recheck of a "
                    + "graceful deactivation failed; the pre-capture pin is already published and the "
                    + "frontier-pin barrier retries the publish (#3599).",
                    context.GrainId);
            }
            else
            {
                ResolveLogger()?.LogWarning(
                    ex,
                    "Leaf {GrainId}: publishing the durable pin for the final checkpoint of a graceful "
                    + "deactivation failed; the checkpoint is persisted and the frontier-pin barrier retries the "
                    + "publish (#3393).",
                    context.GrainId);
            }
        }
    }

    /// <summary>
    /// Publishes the teardown persist's inline upward digest, deferred by
    /// <see cref="CompleteDeactivationCheckpointFlushTailAsync"/> behind the
    /// durability barriers (issue #3393), and never throws.
    /// </summary>
    /// <remarks>
    /// The publish is the one the tail used to run inline - the same
    /// <see cref="PublishDigestUpwardInlineAsync"/>, which also retires any
    /// pending coalesced publish - and its failure is counted on the tail's
    /// existing inline-digest step, so moving it changes when it runs and
    /// nothing about what it publishes or how its failure is reported. A
    /// failed publish leaves the digest dirty; it is staleness-tolerant and the
    /// next mutation after reactivation republishes it.
    /// </remarks>
    /// <param name="drainsPendingCoalescedPublish">
    /// Whether a coalesced digest publish was pending when the hook started.
    /// Before the reorder the leading <c>digest_publish</c> barrier drained it
    /// and recorded <c>deactivation_flush</c>, after which the tail's inline
    /// publish had nothing left to send; this one publish now carries both, so
    /// it is recorded as that drain to keep the outcome's meaning.
    /// </param>
    /// <param name="cancellationToken">
    /// The deactivation deadline. The publish is not started once it has
    /// expired: the activation is torn down by then and the hop could only
    /// fault, so it is counted as a failed inline-digest step instead.
    /// </param>
    private async Task PublishDeferredDeactivationDigestAsync(
        bool drainsPendingCoalescedPublish,
        CancellationToken cancellationToken)
    {
        _deactivationInlineDigestDeferred = false;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (drainsPendingCoalescedPublish && TryBeginPendingDigestDrain(cancellationToken, out var parentId))
            {
                await PublishDrainedDigestAsync(parentId, cancellationToken);
            }
            else
            {
                await PublishDigestUpwardInlineAsync();
            }
        }
        catch (Exception ex)
        {
            RecordCheckpointFlushTailFailure(LatticeMetrics.CheckpointFlushTailInlineDigestPublish);
            try
            {
                ResolveLogger()?.LogWarning(
                    ex,
                    "Leaf {GrainId}: the inline upward digest publish of a graceful deactivation's final "
                    + "checkpoint, deferred behind the durability barriers (#3393), failed; the digest stays "
                    + "dirty and is republished on the next mutation after reactivation.",
                    context.GrainId);
            }
            catch (Exception)
            {
                // Observability must never fail a deactivation.
            }
        }
    }

    /// <summary>
    /// Records one checkpoint-flush TAIL failure against
    /// <see cref="LatticeMetrics.LeafCheckpointFlushTailFailures"/> (issue
    /// #3393), and never throws.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The tail's containment is deliberate (#2220) and unchanged by this
    /// method: the durable write has already committed and a failed
    /// notification must not tear the activation down. What was missing was any
    /// signal other than a log line - the enclosing <c>checkpoint_flush</c>
    /// deactivation barrier reports SUCCESS when only the tail faults, so
    /// <see cref="LatticeMetrics.LeafDeactivationBarrierFailures"/> stayed at
    /// zero while a production drain took 1,699 inline-digest-publish faults.
    /// </para>
    /// <para>
    /// Tags are resolved defensively and INDIVIDUALLY, exactly as the barrier
    /// path does. Both helpers read grain state, which throws "Attempt to
    /// access an invalid activation" once the activation has been invalidated -
    /// and this tail is reachable from the deactivation hook, where that is not
    /// merely possible but the observed norm. Resolving them as arguments to
    /// <c>Add</c> would let a throwing tag lookup suppress the measurement
    /// entirely, so the fault this method exists to report would itself report
    /// as nothing. Telemetry must never decide whether a fault is observable
    /// (the #2312 rule).
    /// </para>
    /// </remarks>
    private void RecordCheckpointFlushTailFailure(KeyValuePair<string, object?> step)
    {
        try
        {
            var treeTag = TryResolveTailTag(LeafTreeTag, LatticeMetrics.TagTree);
            var tenantTag = TryResolveTailTag(
                LeafTenantTag, LatticeTenantLabel.ForTree(null).Key);

            LatticeMetrics.LeafCheckpointFlushTailFailures.Add(1, treeTag, step, tenantTag);
        }
        catch (Exception)
        {
            // Observability must never fail a checkpoint flush.
        }

        // Resolves one tag without letting the lookup itself suppress the
        // measurement it is meant to label. The empty value is what these
        // instruments already record for a leaf whose tree is unregistered, so
        // it adds no new tag value and no new cardinality.
        static KeyValuePair<string, object?> TryResolveTailTag(
            Func<KeyValuePair<string, object?>> resolve,
            string fallbackKey)
        {
            try
            {
                return resolve();
            }
            catch (InvalidOperationException)
            {
                return new KeyValuePair<string, object?>(fallbackKey, string.Empty);
            }
        }
    }

    private bool HasIntervalElapsed(TimeSpan interval)
    {
        if (interval == Timeout.InfiniteTimeSpan)
            return false;
        var elapsedTicks = Stopwatch.GetTimestamp() - _lastCheckpointPersistTimestamp;
        var elapsedMs = elapsedTicks * 1000.0 / Stopwatch.Frequency;
        return elapsedMs >= interval.TotalMilliseconds;
    }

    /// <summary>
    /// Test seam (issue #3608): moves the last durable checkpoint persist
    /// <paramref name="age"/> into the past, so a fixture can close the
    /// <c>MaterialiserCheckpointInterval</c> coalescing window deterministically
    /// instead of sleeping through it.
    /// </summary>
    internal void AgeLastCheckpointPersistForTest(TimeSpan age) =>
        _lastCheckpointPersistTimestamp -= (long)(age.TotalSeconds * Stopwatch.Frequency);

    private void ApplySet(in LatticeMutation mutation)
    {
        if (IsOwnChangeToldByAnotherShard(mutation))
        {
            (_preparesOfOtherShards ??= []).Add((mutation.TransactionId, mutation.Key));
            (_ownPreparesToldByOthers ??= []).Add((mutation.TransactionId, mutation.Key));
            AdvanceProjectionClock(mutation.Timestamp);
            return;
        }

        NoteMovedRowRead(mutation);
        NoteRecordUnderValues(mutation);
        // Non-prepared CRDT-mode Set records are delta-only on the WAL:
        // the producer never materialises the post-merge state into
        // WalRecord.Value and the canonical encoder strips the slot on
        // encode, so a durable replay observes Value == null with the
        // typed delta carried in mutation.Delta and the convergence rule
        // in mutation.Mode. Fold the delta into this leaf's current
        // visible state instead of installing the (null) Value verbatim.
        // Folds compose incrementally across multiple replayed deltas for
        // the same key because each fold reads the prior post-fold state
        // back out of the cache and the WAL replays entries in offset
        // order. LWW Sets (Mode == LwwRegister, Delta == null) skip the
        // fold and replay byte-for-byte as before.
        if (mutation.Mode != LatticeMergeMode.LwwRegister
            && mutation.Delta is not null
            && !mutation.IsPrepared)
        {
            // FoldPreparedCrdtDelta resolves the registered CrdtShape,
            // deserialises the typed delta, loads the prior visible state
            // (or an empty primitive when the key is absent / tombstoned),
            // applies MergeDelta, and re-serialises the post-fold bytes -
            // exactly the reconstruction this replay path needs.
            if (WasDeletedSince(mutation))
            {
                AdvanceProjectionClock(mutation.Timestamp);
                return;
            }

            if (SettledAgainstDeletes(mutation.Key, new() { Timestamp = mutation.Timestamp }) is { IsTombstone: true } deleted)
            {
                MergeIntoProjection(mutation.Key, deleted);
                AdvanceProjectionClock(mutation.Timestamp);
                return;
            }

            DropWhatWasDeletedUnder(mutation);
            var foldedBytes = FoldPreparedCrdtDelta(mutation.Key, mutation.Delta, mutation.Mode, mutation.Timestamp);
            NoteDeleteNamed(mutation.Key, mutation.BuildsOnDelete);
            // Capture the prior row's expiry before the merge so the expiry
            // can be re-forced to the running max afterwards (see below).
            // Not from a delete: an older build can have stored one with the expiry of what it deleted.
            var priorExpiry = Cache.TryGetRow(mutation.Key, out var priorRow) && !priorRow.IsTombstone
                ? priorRow.ExpiresAtTicks
                : 0L;
            var priorKind = Cache.GetMergeMode(mutation.Key);
            var earlier = RowBeforeLateChange(mutation.Key);
            // Two changes logged at the same time can stand in the log in the other order (issue
            // #7036). The older one is new to the row all the same, and must not lose to it.
            var foldedStamp = priorRow is { IsTombstone: false, Value: { } priorBytes }
                && priorRow.Timestamp >= mutation.Timestamp && !foldedBytes.AsSpan().SequenceEqual(priorBytes)
                    ? priorRow.Timestamp with { Counter = priorRow.Timestamp.Counter + 1 }
                    : mutation.Timestamp;
            var folded = new LwwValue<byte[]>
            {
                Value = foldedBytes,
                Timestamp = foldedStamp,
                IsTombstone = false,
                ExpiresAtTicks = mutation.ExpiresAtTicks,
                OriginClusterId = RowOrigin(mutation.OriginClusterId),
                VectorClock = mutation.VectorClock,
            };
            var over = OpenBatchesOver(mutation.Key, mutation.Timestamp, standsOn: mutation.BuildsOnDelete);
            MergeIntoProjection(mutation.Key, folded);
            // Re-force the per-entry expiry to the max-absolute-ticks join of
            // the prior row's expiry and this record's expiry. MergeIntoProjection
            // resolves the row by HLC (StoreEntry), so when the prior row's HLC
            // dominates this record's it keeps the prior (possibly smaller)
            // expiry, discarding the join result. Each WAL record carries the
            // running max expiry stamped at foreground apply time and replay is
            // offset-ordered, so folding max(priorExpiry, record.expiry) here
            // reconstructs exactly the foreground cumulative-max result,
            // independent of the HLC ordering of the interleaved records.
            ForceEntryExpiry(mutation.Key, Math.Max(priorExpiry, mutation.ExpiresAtTicks));
            // Record the per-key CRDT merge mode so a snapshot capture built
            // from this replayed projection labels the key faithfully. Set
            // after MergeIntoProjection because its StoreRow write evicts any
            // prior recorded mode.
            Cache.SetMergeMode(mutation.Key, mutation.Mode);
            // The record has the later one of the row's expiry and its own.
            NoteChangeBeside(over, mutation.Key, mutation.Delta, mutation.Mode, mutation.ExpiresAtTicks > priorExpiry ? mutation.ExpiresAtTicks : 0);
            NoteLateChange(mutation, priorRow, priorKind, earlier);
            AdvanceProjectionClock(foldedStamp);
            return;
        }

        // Defensive guard for a delta-only CRDT record whose authored
        // merge mode could not be recovered (mutation.Mode == LwwRegister
        // yet a typed Delta is present and the record is neither prepared
        // nor a tombstone). This is the signature of a legacy WAL record
        // authored before the mode was made durable (wire id 26) on a
        // tree the resolver does not know - its mode is unrecoverable
        // from every durable source, so the fold above could not run.
        // Installing the stripped null Value verbatim would empty the key
        // via LWW (a non-tombstone null at the record's recent timestamp
        // beats the prior folded value) - the exact data-loss symptom of
        // issue #926. Skip the record instead so the last folded value
        // (loaded from the leaf checkpoint) is preserved; the lost
        // increment is unrecoverable here, but the key is not destroyed.
        if (mutation.Delta is not null
            && !mutation.IsPrepared
            && !mutation.IsTombstone
            && mutation.Value is null)
        {
            return;
        }

        // A record that was logged as joined says itself that the key is a counter. The row may not know it
        // yet: a copy does not tell, and the amounts it lacks were deleted where it comes from.
        if (mutation.JoinedAs is { } loggedAs && (loggedAs != LatticeMergeMode.LwwRegister || IsCrdtRow(mutation.Key))
            && (IsOlderThanCopyUnder(mutation) || WasDeletedSince(mutation) || WasLoggedForRemovedChange(mutation)))
        {
            AdvanceProjectionClock(mutation.Timestamp);
            if (!IsOwnChangeMissing(mutation))
                NoteBackstopRead(mutation);
            return;
        }

        if (IsOverOwnRow(mutation) || IsUnderNewerDelete(mutation))
        {
            AdvanceProjectionClock(mutation.Timestamp);
            NoteBackstopRead(mutation);
            return;
        }

        NoteCopyReplacedBy(mutation);

        if (IsPlainWrite(mutation))
        {
            // It had an older stamp than the counter's row and changed nothing.
            if (mutation.DeleteScope?.Covers(mutation, mutation.Key) == false)
            {
                AdvanceProjectionClock(mutation.Timestamp);
                return;
            }

            CancelChangesReplacedBy(mutation);
        }

        var incoming = new LwwValue<byte[]>
        {
            Value = mutation.IsTombstone ? null : mutation.Value,
            Timestamp = mutation.Timestamp,
            IsTombstone = mutation.IsTombstone,
            ExpiresAtTicks = mutation.ExpiresAtTicks,
            OriginClusterId = RowOrigin(mutation.OriginClusterId),
            VectorClock = mutation.VectorClock,
            IsMigrated = LeavesACopy(mutation),
        };
        if (mutation is { JoinedAs: not null, Delta: null } && Cache.TryPeekRow(mutation.Key, out var older, out _) && AddsNothingTo(incoming, older))
            DropExpired(mutation.Key, older);
        DropWhatWasDeletedUnder(mutation);
        if (IsRowWithoutWhatWasAdded(mutation))
            RemoveEntry(mutation.Key);
        // A copy that found no row to join does not know the kind of value; the row does.
        var copiedAs = mutation.JoinedAs is LatticeMergeMode.LwwRegister && IsCrdtRow(mutation.Key)
            ? Cache.GetMergeMode(mutation.Key) ?? ResolveMergeMode()
            : mutation.JoinedAs;
        var meetsValue = Cache.TryPeekRow(mutation.Key, out var met, out _) && !met.IsTombstone;
        if (copiedAs is { } joinedAs and not LatticeMergeMode.LwwRegister
            && Cache.TryGetRow(mutation.Key, out var joinedWith) && joinedWith is { IsTombstone: false, Value: { } heldBytes }
            && TryJoinCrdtStateIntoRow(mutation.Key, joinedAs, mutation.Value!, out var joined))
        {
            // A copy the leaf had joined with its row, which may have held less then (issue #7038).
            if (mutation is { JoinedAs: LatticeMergeMode.LwwRegister, KnowsDeletes: false })
                NoteCopyUnder(mutation.Key, mutation.Timestamp);
            incoming = incoming with
            {
                Value = joined,
                Timestamp = joinedWith.Timestamp >= mutation.Timestamp && !joined.AsSpan().SequenceEqual(heldBytes)
                    ? joinedWith.Timestamp with { Counter = joinedWith.Timestamp.Counter + 1 }
                    : mutation.Timestamp,
                // A batch's change that brought an expired row back says so with no expiry.
                ExpiresAtTicks = mutation is { IsBackstop: true, ExpiresAtTicks: 0 } && BringsExpiredBack(joinedWith, mutation.Timestamp, MayBeReplicated) ? 0 : Math.Max(incoming.ExpiresAtTicks, joinedWith.ExpiresAtTicks),
            };
            // A copy of v10.6.0 in a tree that declares its kind goes by its stamp alone, as when it came: what adds nothing can have been changed after the delete there.
            var goesByStamp = IsCrdtTree && mutation is { IsMerge: true, KnowsDeletes: false };
            var below = OpenDeleteAboveLogged(mutation) ?? NoteThatOutlives(mutation.Key, mutation.Timestamp, addsNothing: !goesByStamp && joined.AsSpan().SequenceEqual(heldBytes));
            var over = OpenBatchesOverRowOf(mutation, out var added);
            MergeIntoProjection(mutation.Key, incoming);
            if (!SaysWhatWasDeleted(mutation))
                NoteUnplacedChange(mutation.Key, mutation.Timestamp);
            Cache.SetMergeMode(mutation.Key, joinedAs);
            NoteChangeBeside(over, mutation.Key, added.Delta, added.Mode, expiresAtTicks: 0);
            AdoptWhatStays(mutation);
            NoteRowBelowOpenDelete(mutation.Key, below);
            if (mutation.IsMigrated || mutation.KnowsDeletes)
                NoteWhatTheCopySaid(mutation.Key, mutation.KnowsDeletes, mutation.Timestamp);
            AdvanceProjectionClock(incoming.Timestamp);
            NoteBackstopRead(mutation);
            return;
        }

        var note = mutation is { IsTombstone: false, JoinedAs: { } and not LatticeMergeMode.LwwRegister } ? OpenDeleteAboveLogged(mutation) : null;
        var onDelete = OpenBatchesOverRowOf(mutation, out var begun);
        // Another shard raises its row by the same steps, so what its records have brought into the row can have this very stamp. It was replaced all the same, and a merge would go by expiry and bytes (issue #7131).
        if (IsPlainRowLeftByCommit(mutation) && !IsOtherShards(mutation) && !MayBeReplicated && Cache.TryPeekRow(mutation.Key, out var tied, out _) && !tied.IsTombstone && tied.Timestamp == mutation.Timestamp)
            RemoveEntry(mutation.Key);
        var isPeersWholeState = IsPeersWholeState(mutation);
        if (isPeersWholeState)
            NoteDeleteUnderWholeState(mutation.Key);
        MergeIntoProjection(mutation.Key, mutation.IsMerge ? incoming : SettledInRow(mutation.Key, incoming));
        if (isPeersWholeState)
            NoteKindOfWholeState(mutation.Key, mutation.Timestamp);
        if (mutation is { IsBackstop: true, IsTombstone: false, JoinedAs: null } && GoesByPrepares(mutation.TransactionId, mutation.Key))
            CancelOlderChanges(mutation.Key, incoming, IsOtherShards(mutation), mutation.DeleteScope?.OpenBatches);
        NoteChangeBeside(onDelete, mutation.Key, begun.Delta, begun.Mode, expiresAtTicks: 0);
        AdoptWhatStays(mutation);
        NoteRaisedByEnd(mutation);
        NoteRowBelowOpenDelete(mutation.Key, note);
        // Without the kind, the next copy of the row would be joined with it as with a plain value, and deleted.
        if (!meetsValue && mutation is { JoinedAs: { } told and not LatticeMergeMode.LwwRegister }
            && Cache.TryPeekRow(mutation.Key, out var stored, out _) && !stored.IsTombstone)
            Cache.SetMergeMode(mutation.Key, told);
        if (mutation.IsMigrated || mutation.KnowsDeletes)
            NoteWhatTheCopySaid(mutation.Key, mutation.KnowsDeletes, mutation.Timestamp);
        AdvanceProjectionClock(mutation.Timestamp);
        // A replayed terminal backstop settled its key here (issue #4545). The
        // record does not say whether it carried a prepare stamp, so it is
        // recorded either way: a superset of the witness is still exact about
        // what the terminal settled.
        NoteBackstopRead(mutation);
    }

    /// <summary>Whether the record is the row that the end of a batch left here with a plain value, which replaced all that the row held.</summary>
    internal static bool IsPlainRowLeftByCommit(in LatticeMutation record) => record is { IsRowLeftByCommit: true, IsTombstone: false, JoinedAs: null or LatticeMergeMode.LwwRegister };

    /// <summary>
    /// Whether the record is a plain write, which replaces what the key held as a counter, set or map. One of another cluster is logged as a copy
    /// is, and says which batches were open. Without that the leaf does not know what a copy stands for.
    /// </summary>
    internal static bool IsPlainWrite(in LatticeMutation mutation) =>
        mutation is { IsTombstone: false, JoinedAs: null } && (!mutation.IsMerge || mutation.DeleteScope is not null)
        || mutation is { IsTombstone: false, IsMerge: true, JoinedAs: not null, DeleteScope: not null };

    private void NoteBackstopRead(in LatticeMutation mutation)
    {
        if (!mutation.IsBackstop)
            return;
        RecordTerminalWitness(mutation.TransactionId, mutation.Key);
        if (mutation.JoinedAs is not { } or LatticeMergeMode.LwwRegister)
            return;
        NoteBroughtChangeSettled(mutation.TransactionId, mutation.Key, LatticeApplyOffsetContext.Current ?? -1);
        // It was logged ahead of the batch's end. A later opening can begin behind this record, and still find the prepare unfinished.
        if (mutation.KnowsDeletes)
            DropSettledChange(mutation.TransactionId, mutation.Key);
    }

    /// <summary>
    /// Replay path for a prepared-phase Set mutation. Routes the entry
    /// into the per-leaf pending-tx map rather than the visible
    /// projection so concurrent readers see pre-saga state until the
    /// saga's terminal mark surfaces.
    /// </summary>
    private void ApplyPreparedSet(in LatticeMutation mutation)
    {
        NoteHeldChangeRead(mutation);
        if (IsSettledChange(mutation, LatticeApplyOffsetContext.Current))
        {
            NoteSettledChangeRead(mutation);
            NoteCarriedPrepareRead(mutation);
            AdvanceProjectionClock(mutation.Timestamp);
            return;
        }

        var incoming = new LwwValue<byte[]>
        {
            Value = mutation.IsTombstone ? null : mutation.Value,
            Timestamp = mutation.Timestamp,
            IsTombstone = mutation.IsTombstone,
            ExpiresAtTicks = mutation.ExpiresAtTicks,
            OriginClusterId = RowOrigin(mutation.OriginClusterId),
            VectorClock = mutation.VectorClock,
            IsMigrated = mutation.IsMigrated,
        };
        // Carry the WAL-stamped typed CRDT delta and merge mode into the
        // pending-tx delta side-map so the activation-time replay
        // reconstructs the same fold state the foreground commit recorded.
        // The prepared WAL record carries both Delta and Mode (see
        // WalRecordConverter), and WalRecordConverter.FromWalRecord copies
        // them onto the mutation, so an LWW prepared write (Mode ==
        // LwwRegister, Delta == null) reconstructs no side-map entry and
        // replays byte-for-byte as before.
        AddPreparedMutation(
            mutation.TransactionId,
            mutation.Key,
            incoming,
            delta: mutation.Delta,
            mode: mutation.ChangeKind,
            batch: (mutation.AtomicBatchSize, mutation.AtomicBatchIndex),
            stampOriginal: mutation.PrepareStampOriginal,
            replayedFromShard: mutation.ShardIndex,
            deleteUnder: mutation.BuildsOnDelete,
            valueOrder: mutation.ValueOrder);
        NoteWhatReplayedValueReplaces(mutation, incoming);
        NoteCarriedPrepareRead(mutation);
        AdvanceProjectionClock(mutation.Timestamp);
    }

    private void ApplyDelete(in LatticeMutation mutation)
    {
        var tombstone = new LwwValue<byte[]>
        {
            Value = null,
            Timestamp = mutation.Timestamp,
            IsTombstone = true,
            ExpiresAtTicks = 0,
            OriginClusterId = RowOrigin(mutation.OriginClusterId),
            VectorClock = mutation.VectorClock,
            IsMigrated = LeavesACopy(mutation),
        };
        if (mutation.DeleteScope?.Covers(mutation, mutation.Key) != false && !IsOverOwnRow(mutation))
        {
            NoteCopyReplacedBy(mutation);
            StoreReplayedDelete(mutation, mutation.Key, tombstone);
        }

        AdoptWhatStays(mutation);
        NoteRaisedByEnd(mutation);
        // The leaf that handed the row over had deleted a counter (issue #7169).
        if (mutation is { IsMerge: true, BuildsOnDelete: not null })
            (_deletedCounters ??= []).Add(mutation.Key);
        CancelPreparesSettledBefore(mutation, tombstone);
        AdvanceProjectionClock(mutation.Timestamp);
        // As for a replayed set: the terminal settled this key here (issue #6990).
        if (mutation.IsBackstop)
        {
            RecordTerminalWitness(mutation.TransactionId, mutation.Key);
            DeleteWhatCameBefore(mutation.Key, tombstone, IsOtherShards(mutation), spared: mutation.DeleteScope?.OpenBatches);
        }
    }

    /// <summary>
    /// Replay path for a prepared-phase Delete mutation. Routes the
    /// tombstone into the per-leaf pending-tx map rather than the
    /// visible projection.
    /// </summary>
    private void ApplyPreparedDelete(in LatticeMutation mutation)
    {
        var tombstone = new LwwValue<byte[]>
        {
            Value = null,
            Timestamp = mutation.Timestamp,
            IsTombstone = true,
            ExpiresAtTicks = 0,
            OriginClusterId = RowOrigin(mutation.OriginClusterId),
            VectorClock = mutation.VectorClock,
            IsMigrated = mutation.IsMigrated,
        };
        AddPreparedMutation(mutation.TransactionId, mutation.Key, tombstone, batch: (mutation.AtomicBatchSize, mutation.AtomicBatchIndex), stampOriginal: mutation.PrepareStampOriginal, replayedFromShard: mutation.ShardIndex);
        NoteCarriedPrepareRead(mutation);
        AdvanceProjectionClock(mutation.Timestamp);
    }

    private void ApplyDeleteRange(in LatticeMutation mutation)
    {
        var endExclusive = mutation.EndExclusiveKey;
        if (endExclusive is null)
            return;

        var startInclusive = mutation.Key;
        if (string.CompareOrdinal(startInclusive, endExclusive) >= 0)
            return;

        // A range delete is the single deletes of the keys its record lists (issue #7057).
        // Such a key gets the tombstone also if it has no row yet: its value may be read
        // later, from a batch's commit, or arrive again. Not if the tombstone may have been
        // cleaned up since. A key the record does not list was
        // not deleted, whatever its stamp says.
        //
        // The record is another shard's when it speaks of keys that have come here since.
        // It then removes only what is known from that shard.
        //
        // Only v10.6.0 logs a range delete without a predicate and lists no keys. It then
        // stands for every row in the range that is older.
        List<string>? toRewrite = null;
        if (mutation.MatchedKeys is { } matchedKeys)
        {
            var isOwn = !IsOtherShards(mutation);
            foreach (var key in matchedKeys)
            {
                if (string.CompareOrdinal(key, startInclusive) < 0
                    || string.CompareOrdinal(key, endExclusive) >= 0)
                    continue;
                if (Cache.TryGetRow(key, out _) || (isOwn && DeclaresKey(key) && !MayHaveBeenCleanedUp(mutation.Timestamp)))
                    (toRewrite ??= []).Add(key);
            }
        }
        else
        {
            // Walked in bounded key windows clipped to the delete range, rather
            // than over the whole-cache view. Only keys are retained here, so
            // nothing on this path needs the rows to stay resident - and the
            // whole-cache view calls HydrateAll, which ends in DetachSnapshot
            // and leaves every row resident for the life of the activation,
            // forfeiting the leaf's cheap division (issue #2771). A replayed
            // unpredicated range delete is a routine mutation, so before this
            // change any leaf replaying one lost its lazily hydrated frame.
            //
            // Clipping matters as much as windowing. An unpredicated range
            // delete may span the whole leaf, so a single EnumerateRange over
            // [startInclusive, endExclusive) would materialise all of it at
            // once and peak exactly where HydrateAll did - bounded only in the
            // sense that it could be evicted afterwards, which is not the
            // property this needs.
            //
            // The windows are disjoint, exhaustive and ascending, so
            // intersecting each with the delete range visits every key in the
            // range exactly once and in the same order the whole-cache walk
            // produced. The explicit lower/upper guards the one-pass walk
            // needed are now carried by the range bounds themselves.
            foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
            {
                var from = windowStart is null
                    || string.CompareOrdinal(windowStart, startInclusive) < 0
                        ? startInclusive
                        : windowStart;
                var to = windowEnd is null
                    || string.CompareOrdinal(windowEnd, endExclusive) > 0
                        ? endExclusive
                        : windowEnd;
                if (string.CompareOrdinal(from, to) >= 0)
                    continue;

                foreach (var (key, _) in Cache.EnumerateRange(from, to))
                {
                    (toRewrite ??= []).Add(key);
                }
            }
        }

        var delete = mutation;
        toRewrite?.RemoveAll(key => IsOutOfReach(delete, key));
        if (toRewrite is null && mutation.DeleteScope is null)
            return;

        var tombstone = new LwwValue<byte[]>
        {
            Value = null,
            Timestamp = mutation.Timestamp,
            IsTombstone = true,
            ExpiresAtTicks = 0,
            OriginClusterId = RowOrigin(mutation.OriginClusterId),
            VectorClock = mutation.VectorClock,
        };

        foreach (var key in toRewrite ?? [])
        {
            StoreReplayedDelete(mutation, key, MarkedAsItsRow(key, mutation, tombstone));
        }

        CancelPreparesSettledBefore(mutation, tombstone);
        // Only this shard's: another's stamp is from a clock that this leaf's writes do not follow. So is
        // that of a delete that was merged in, and the running leaf did not remember it either.
        if (mutation.DeleteScope is not null && !mutation.IsMerge && !IsOtherShards(mutation))
            RememberDelete(mutation, tombstone);

        AdvanceProjectionClock(mutation.Timestamp);
    }

    /// <summary>
    /// The tombstone a replayed range delete leaves in the row of <paramref name="key"/>. One that
    /// another shard logged removes only that shard's row (see <see cref="IsOutOfReach"/>), so the
    /// tombstone is marked as copied, as it is on a leaf that was open and had it copied in. Without the mark the row
    /// counts as this shard's own newer write, and every later copy of the key was refused: a write
    /// acknowledged on the old shard was gone once a split had changed the map (issue #7032).
    /// <para>
    /// A prepare without its original stamp is stored over any row marked as copied, so over a
    /// marked tombstone it would bring back what the delete removed. Silos since v10.0.0 send the
    /// stamp along; while a prepare without it is open on the key, the tombstone stays unmarked.
    /// </para>
    /// </summary>
    private LwwValue<byte[]> MarkedAsItsRow(string key, in LatticeMutation rangeDelete, in LwwValue<byte[]> tombstone)
    {
        if (!IsOtherShards(rangeDelete)
            || !(Cache.TryGetRow(key, out var row) ? row.IsMigrated || _rowsOfOtherShards?.Contains(key) == true : _appliesOtherShardsRecord)
            || _unmarkedPrepares?.Values.Any(keys => keys.Contains(key)) == true)
            return tombstone;
        if (rangeDelete.EndExclusiveKey is not null)
            (_rangeDeletesOfOthers ??= new(StringComparer.Ordinal))[key] = tombstone.Timestamp;
        return tombstone with { IsMigrated = true };
    }

    private void MergeIntoProjection(string key, LwwValue<byte[]> incoming)
    {
        // Rows a merge or a migration brought come back here too: the leaf logs each of them again
        // as its own (WalRecord.IsMerge, and IsMigrated where they came from another shard). The
        // record carries the migration marker, so the row ends up as the foreground stored it.
        StoreEntry(key, incoming);
        // Rebuild the delta watermark with the committed row, not a fresh HLC
        // tick. Prepared rows never enter this seam before their terminal.
        PublishVersionAdvance(incoming.Timestamp);
        // A clean-up before this opening may have found nothing left to do up to here.
        if (incoming.IsTombstone && !state.State.LastCompactionVersion.IsBottom)
            state.State.LastCompactionVersion = new();
    }

    /// <summary>
    /// Replay path for a <see cref="MutationKind.Tombstone"/> reap
    /// envelope authored by <c>CompactTombstonesAsync</c>. Physically
    /// removes the stamped key from the visible projection if the
    /// existing entry is a tombstone (or an already-expired live
    /// entry) whose timestamp does not dominate the reap envelope's
    /// timestamp. The HLC guard preserves LWW convergence under
    /// replay reordering - a reap envelope from an earlier compaction
    /// pass cannot resurrect-and-then-remove a freshly-written live
    /// entry that the same WAL slice already replayed.
    /// </summary>
    private void ApplyTombstoneReap(in LatticeMutation mutation)
    {
        var isOthers = IsOtherShards(mutation);
        if (!isOthers)
            NoteRemoved(mutation.Timestamp);
        if (!Cache.TryGetRow(mutation.Key, out var existing) || (isOthers && _rowsOfOtherShards?.Contains(mutation.Key) != true))
            return;
        if (existing.Timestamp > mutation.Timestamp)
            return;
        // Reap is well-formed only against tombstones or expired live
        // entries - any other shape indicates a stale envelope whose
        // counterpart Set replay landed later, and the live entry must
        // stay. The compactor only emits Tombstone envelopes for entries
        // that already met the tombstone-or-expired predicate at
        // compaction time, so this guard is a defence-in-depth check.
        // A CRDT row that is older than the reaped one is what a range delete, applied only later,
        // had removed: a change made after the reaping starts from nothing (issue #7021). A copied row can be
        // one without the leaf knowing it (issue #7078).
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        if (!existing.IsTombstone && !existing.IsExpired(nowTicks)
            && (existing.Timestamp == mutation.Timestamp || !(existing.IsMigrated || IsCrdtRow(mutation.Key))))
            return;

        // An opening applies a batch's commit after this record, also if the batch ended before the key was deleted or
        // expired. Its value has to meet a tombstone, or it comes back. Compaction takes the tombstone away later.
        if (HoldsPrepareOf(mutation.Key, onlyOfOtherShards: isOthers))
        {
            _appliesOtherShardsRecord = isOthers;
            ReplaceWithDelete(mutation.Key, mutation.Timestamp);
            var removedAt = mutation.Timestamp;
            CancelChanges(mutation.Key, onlyOfOtherShards: isOthers, (_, change) => change.Timestamp < removedAt);
        }
        else
        {
            RemoveEntry(mutation.Key);
        }

        // The key may start anew without a word of what was deleted, and a range delete from before this is applied later.
        if (!isOthers)
            NoteUnplacedChange(mutation.Key, mutation.Timestamp);
        AdvanceProjectionClock(mutation.Timestamp);
    }

    /// <summary>
    /// Whether the tombstones of a delete stamped <paramref name="stamp"/> are old enough to have been cleaned up.
    /// The record of that is in the key's own log partition, and an opening that has read further there does not see it.
    /// A tombstone that came back would be taken for a newer delete of this shard's, and a copy that a shard move
    /// brings would be refused.
    /// </summary>
    private bool MayHaveBeenCleanedUp(HybridLogicalClock stamp) =>
        _options?.TombstoneGracePeriod is { } grace && grace != Timeout.InfiniteTimeSpan
        && DateTimeOffset.UtcNow.UtcTicks - stamp.WallClockTicks >= grace.Ticks;

    private void AdvanceProjectionClock(HybridLogicalClock incoming)
    {
        if (incoming > state.State.Clock)
            state.State.Clock = incoming;
    }
}
