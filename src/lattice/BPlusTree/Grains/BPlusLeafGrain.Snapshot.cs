using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Snapshot-capture partial for <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/>. Adds the
/// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.CaptureSnapshotAsync"/> seam that copies
/// the per-activation entry cache into a canonical byte-row
/// <see cref="LeafSnapshotBlob"/> and persists it through the dedicated
/// <see cref="ILeafSnapshotStorageGrain"/> keyed by this leaf's grain
/// id. The capture is read-only on the leaf side - it stamps the blob
/// with the already-persisted <c>ProjectionCheckpointOffset</c> and
/// does not mutate any leaf state.
/// <para>
/// Capture is driven by the leaf itself (not by the maintenance
/// grain): when the fall-off-log detector raises the
/// <see cref="Orleans.Lattice.BPlusTree.Grains.FallOffLogDecision.SnapshotPending"/> advisory at
/// activation time, the leaf latches <see cref="_activationSnapshotPending"/>
/// and captures once the tail replay has completed. While the leaf
/// stays active, every
/// <see cref="LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints"/>
/// successful checkpoint persist re-classifies and (on advisory) drives
/// another capture. A single-flight guard
/// (<see cref="_snapshotCaptureInFlight"/>) suppresses overlapping
/// captures so a slow <c>SaveAsync</c> cannot pin a follow-on capture
/// behind it - the follow-on is dropped and the next cadence tick
/// re-evaluates.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Latched at activation when the fall-off-log detector returns
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.FallOffLogDecision.SnapshotPending"/>. The activation
    /// hook reads-and-clears the flag after the tail replay so a
    /// proactive capture fires exactly once per advisory-firing
    /// activation.
    /// </summary>
    private bool _activationSnapshotPending;

    /// <summary>
    /// Single-flight guard for the snapshot-capture seam. Set on
    /// entry to <see cref="CaptureSnapshotAsync"/> and the periodic
    /// recheck path, cleared on completion. Concurrent capture
    /// invocations observe a <c>true</c> value and return immediately;
    /// the next cadence tick re-evaluates.
    /// </summary>
    private bool _snapshotCaptureInFlight;

    /// <summary>
    /// Completed when the capture holding <see cref="_snapshotCaptureInFlight"/>
    /// finishes, so <see cref="ClearGrainStateAsync"/> can wait for a capture
    /// already under way to land before it deletes the snapshot storage that
    /// capture is writing (issue #4383). Without the wait, a capture suspended on
    /// its store write when the leaf is removed lands after the clear and strands
    /// a fresh snapshot for a leaf that no longer exists. <see langword="null"/>
    /// while no capture is in flight.
    /// </summary>
    private TaskCompletionSource? _snapshotCaptureDrained;

    /// <summary>
    /// Set by <see cref="ClearGrainStateAsync"/> before it deletes the snapshot
    /// storage. A capture that reaches the single-flight check afterwards
    /// declines, so nothing can write a new snapshot for a leaf being removed.
    /// Never reset: the activation deactivates once the clear completes.
    /// </summary>
    private bool _snapshotStorageRetired;

    /// <summary>
    /// How long <see cref="ClearGrainStateAsync"/> waits for an in-flight
    /// capture to land before failing so the caller retries. Bounded because the
    /// caller is often the shard root, mid-purge, and a capture that called back
    /// into it would otherwise wait on a caller that is waiting on it. Kept
    /// below the default Orleans response timeout so the failure is this
    /// grain's, with its reason, rather than an anonymous timeout.
    /// </summary>
    internal TimeSpan SnapshotCaptureDrainTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Number of successful checkpoint persists since this
    /// activation last ran the periodic snapshot recheck.
    /// <see cref="FlushPendingCheckpointAsync"/> increments this on
    /// every successful persist; when it reaches
    /// <see cref="LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints"/>
    /// the leaf re-runs the fall-off-log detector and, on advisory,
    /// drives a capture.
    /// </summary>
    private int _checkpointPersistCountSinceRecheck;

    /// <summary>
    /// Test accessor for <see cref="_checkpointPersistCountSinceRecheck"/>.
    /// Exists so a fixture can assert that a coverage-lag timer tick does not
    /// advance the checkpoint-persist cadence, which is otherwise unobservable
    /// on a leaf that has no cadence deficit to capture.
    /// </summary>
    internal int CheckpointPersistCountSinceRecheckForTest => _checkpointPersistCountSinceRecheck;

    /// <summary>
    /// Set when this activation attempts a forward per-partition projection
    /// checkpoint commit in <c>ApplyPendingCheckpointAdvance</c>. It is set
    /// before the durable write and retained if that write fails, so it does
    /// not guarantee a successful persist. Since #2270, replay checkpoints
    /// record SCANNED-through progress, including entries owned by other leaves,
    /// not only cache-resident applies. This activation-local progress signal
    /// participates in the graceful-deactivation capture gate
    /// (<see cref="TryCaptureSnapshotOnDeactivateAsync"/>); its safety also
    /// depends on the consumer-min retention pin and unresolved-work clamps
    /// described at that gate, not on every scanned entry residing in this cache.
    /// Merely restoring a checkpoint from state, or lowering uncovered partitions
    /// to <c>-1</c> during rehydrate, does not set it. Reset to <c>false</c>
    /// on every fresh activation because it is a plain instance field, never
    /// persisted.
    /// </summary>
    private bool _checkpointAdvancedThisActivation;

    /// <summary>
    /// Set once this activation cold-rebuilt the in-memory cache from the start
    /// of the readable WAL over a <b>pre-existing durable checkpoint</b> - the
    /// residual-liveness path in <c>ReplayWalSinceCheckpointAsync</c>, latched only
    /// for a partition whose persisted <c>ProjectionCheckpointOffset</c> was
    /// already greater than zero, whose cold-cache override (<c>-1</c>) drove the
    /// replay from the absolute WAL start, and whose durable-frontier fall-off
    /// guard (#945) passed - so the checkpointed prefix provably still survives in
    /// the readable WAL and the rebuild reconstructs the entire readable window.
    /// Like <see cref="_checkpointAdvancedThisActivation"/> this is a safety
    /// precondition for the graceful-deactivation snapshot capture
    /// (<see cref="TryCaptureSnapshotOnDeactivateAsync"/>): a faithful full rebuild
    /// leaves the cache holding a superset of every checkpointed prefix, so
    /// capturing that cache and stamping each partition's checkpoint truthfully
    /// records coverage. It closes the residual liveness gap #1537 leaves open -
    /// an already-converged leaf (its checkpoint already at head) cold-reactivates,
    /// rebuilds its full cache, but advances no checkpoint, so
    /// <see cref="_checkpointAdvancedThisActivation"/> alone stays <c>false</c> and
    /// the block pin would never lift. A brand-new leaf has no pre-existing
    /// checkpoint (persisted offset <c>0</c>), never satisfies the guard condition,
    /// and so its foreground writes are never auto-covered - preserving the #1535
    /// no-loss invariant and leaving an uncovered checkpoint pinned at the Zero
    /// block. Reset to <c>false</c> on every fresh activation because it is a plain
    /// instance field, never persisted.
    /// </summary>
    private bool _cacheRebuiltFromWalStartThisActivation;

    /// <summary>
    /// Set once this activation's snapshot rehydrate <b>lowered</b> a
    /// per-partition projection checkpoint below the durable value it held on
    /// entry - i.e. the leaf activated with a durable checkpoint the loaded
    /// snapshot does not cover (<c>durable[p] &gt; snapshotOffsets[p]</c>). This
    /// is the frozen-leaf signature (#2220): a leaf whose replay gap exceeded
    /// <c>MaxLeafReplayEntries</c> was torn down before it could capture a fresh
    /// snapshot, so its durable snapshot froze two days behind the advancing
    /// checkpoint. Every reactivation then reloads that stale snapshot, the
    /// per-partition rehydrate loop rolls the advanced partition back to the
    /// snapshot offset (lowering is REQUIRED for cache coherence after the
    /// whole-cache <c>Cache.Clear()</c>, so the tail replay rebuilds the
    /// dropped rows), and the leaf re-replays the same window forever while its
    /// WAL pin stays frozen at the stale covered offset and its WAL grows
    /// unbounded. The livelock only breaks if the leaf banks a fresh snapshot
    /// covering the re-advanced checkpoint DURING an activation, off the
    /// deactivation deadline; the periodic recheck cannot do it because its
    /// per-activation persist counter resets every activation and a short
    /// over-budget activation never reaches
    /// <see cref="LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints"/>.
    /// This latch drives the off-cadence coverage-deficit capture in
    /// <see cref="MaybeRunPeriodicSnapshotRecheckAsync"/> exactly once, after
    /// the tail replay re-advances the partition's scanned-through checkpoint
    /// (the same <see cref="_checkpointAdvancedThisActivation"/> /
    /// <see cref="_cacheRebuiltFromWalStartThisActivation"/> no-loss precondition
    /// the graceful-deactivation capture already trusts). Reset to <c>false</c>
    /// on every fresh activation because it is a plain instance field, never
    /// persisted.
    /// </summary>
    private bool _snapshotCoverageDeficitAtActivation;

    /// <summary>
    /// Per-activation budget for the zero-coverage repair path (issue #2692).
    /// A capture stamps coverage for every partition checkpointed at the time,
    /// and coverage is monotone-max, so a covered partition leaves the trigger
    /// predicate permanently. A partition that checkpoints later re-arms it,
    /// which is why an attempt that covered at least one partition is refunded
    /// (issue #3576): the budget is consumed only by captures that made no
    /// progress, which in practice means captures that FAIL. Eight attempts
    /// absorbs a transient snapshot-store fault without letting a persistently
    /// failing store turn every checkpoint persist into a capture attempt.
    /// </summary>
    private const int MaxZeroCoverageRepairAttempts = 8;

    /// <summary>
    /// Number of zero-coverage repair captures attempted since the budget was
    /// last armed. Reset on every activation because it is a plain instance
    /// field, never persisted - and, since issue #3194, also re-armed in place
    /// after the re-arm backoff (<see cref="NextZeroCoverageRepairRearmBackoff"/>) so that an activation
    /// which is never replaced still recovers the repair.
    /// <para>
    /// That second reset is load-bearing, not a refinement. Reset-on-activation
    /// alone reads as a per-activation ceiling only while activations turn
    /// over; on a leaf held continuously active by read traffic - the exact
    /// population the coverage-lag bound exists to serve - "per activation"
    /// and "per process" are the same bound, so eight failed captures would
    /// retire the repair for the life of the silo on precisely the leaves that
    /// need it. The recurring timer added in #3194 would otherwise have spent
    /// the budget within eight ticks and then driven a dead branch for ever.
    /// </para>
    /// </summary>
    private int _zeroCoverageRepairAttempts;

    /// <summary>
    /// When the spent repair budget becomes eligible to be re-armed, or
    /// <c>null</c> when the budget is not currently spent.
    /// <para>
    /// The delay is the rate limiter for the whole repair path, which is why
    /// the budget is re-armed rather than removed. A capture against a failing
    /// snapshot store has been measured on the live estate at tens of seconds
    /// per attempt, so an unbudgeted retry would re-enter continuously; a
    /// budget that never re-arms instead retires the repair permanently. The
    /// re-arm keeps both bounds: at most
    /// <see cref="MaxZeroCoverageRepairAttempts"/> attempts per
    /// re-arm backoff period (<see cref="NextZeroCoverageRepairRearmBackoff"/>), for ever.
    /// </para>
    /// </summary>
    private DateTimeOffset? _zeroCoverageRepairRearmAtUtc;

    /// <summary>
    /// How long a spent zero-coverage repair budget stays abandoned before it
    /// is re-armed, DOUBLING on each successive abandonment to
    /// <see cref="ZeroCoverageRepairRearmMaxBackoff"/>.
    /// <para>
    /// The decay is the point, and it is taken from the same #2783 precedent
    /// the abandoned/rearmed pairing comes from. A flat delay is right only
    /// where the fault being paused for is transient. It is not, on the
    /// population this serves: the captures measured failing on the live estate
    /// are TIMEOUTS, tens of seconds each, and this change does not fix them.
    /// With a flat delay such a leaf settles into a permanent cycle - spend
    /// eight attempts, pause, spend eight more - paying a timing-out capture
    /// on every one of them, for ever, at constant cost. Doubling keeps a
    /// transient fault recovering quickly, in a single short pause, while a
    /// hopeless leaf backs off to the ceiling and stops paying.
    /// </para>
    /// <para>
    /// The first delay is deliberately far longer than the coverage-lag bound's
    /// default period so that even the shortest re-arm cannot turn into a retry
    /// loop driven by the timer.
    /// </para>
    /// </summary>
    private static readonly TimeSpan ZeroCoverageRepairRearmMinBackoff = TimeSpan.FromMinutes(30);

    /// <summary>
    /// Ceiling for the doubling re-arm backoff. A leaf that reaches it is still
    /// retrying - the repair is never retired permanently, which is the whole
    /// defect this replaces - but at a cost per day that no longer scales with
    /// how long the underlying capture fault persists.
    /// </summary>
    private static readonly TimeSpan ZeroCoverageRepairRearmMaxBackoff = TimeSpan.FromHours(8);

    /// <summary>
    /// How many times this activation's repair budget has been abandoned. Drives
    /// the doubling in <see cref="NextZeroCoverageRepairRearmBackoff"/>, and is
    /// never reset by a re-arm: a leaf whose captures keep failing must keep
    /// backing off rather than restarting the decay each cycle.
    /// </summary>
    private int _zeroCoverageRepairAbandonments;

    /// <summary>
    /// The backoff to serve for the next abandonment, doubling from
    /// <see cref="ZeroCoverageRepairRearmMinBackoff"/> and clamped to
    /// <see cref="ZeroCoverageRepairRearmMaxBackoff"/>. The shift is capped
    /// before it is applied, so a long-lived activation cannot overflow it into
    /// a negative or wrapped delay.
    /// </summary>
    private TimeSpan NextZeroCoverageRepairRearmBackoff()
    {
        var doublings = Math.Min(_zeroCoverageRepairAbandonments, 16);
        var ticks = ZeroCoverageRepairRearmMinBackoff.Ticks * (1L << doublings);
        return ticks >= ZeroCoverageRepairRearmMaxBackoff.Ticks || ticks <= 0
            ? ZeroCoverageRepairRearmMaxBackoff
            : TimeSpan.FromTicks(ticks);
    }

    /// <summary>
    /// Test hook that brings a pending zero-coverage repair re-arm forward to
    /// now, so a fixture can prove the budget recovers without waiting out
    /// the re-arm backoff (<see cref="NextZeroCoverageRepairRearmBackoff"/>).
    /// <para>
    /// Deliberately only brings the existing deadline forward and does nothing
    /// when no budget is spent, so it cannot be used to manufacture a re-arm
    /// that the production path would not have performed. The equivalent hook
    /// for the replay gate is <c>ResetReplayConcurrencyGateForTest</c>.
    /// </para>
    /// </summary>
    internal void ExpireZeroCoverageRepairRearmForTest()
    {
        if (_zeroCoverageRepairRearmAtUtc is not null)
        {
            _zeroCoverageRepairRearmAtUtc = DateTimeOffset.UtcNow - TimeSpan.FromSeconds(1);
        }
    }

    /// <summary>
    /// Whether this activation has already reported budget exhaustion on
    /// <see cref="LatticeMetrics.LeafSnapshotCoverageRepairs"/>. Keeps the
    /// exhaustion series a count of stuck ACTIVATIONS rather than of persists,
    /// which would otherwise scale with write rate and say nothing about how
    /// many leaves are stuck.
    /// </summary>
    private bool _zeroCoverageRepairExhaustionReported;

    /// <summary>
    /// Byte-accurate footprint of the most recently persisted snapshot
    /// for this leaf, or <c>0</c> when no snapshot has been captured this
    /// activation. Mirrors the value written into
    /// <see cref="LeafSnapshotBlob.SnapshotBytes"/> at capture time and
    /// is consumed by the per-persist byte-footprint publish path in
    /// <c>BPlusLeafGrain.Metrics.PersistAsync</c> so the shard root's
    /// running snapshot-bytes total stays current without a snapshot
    /// storage read on the persist hot path.
    /// </summary>
    private long _lastCapturedSnapshotBytes;

    /// <summary>
    /// Per-partition WAL offset that a durable leaf snapshot is known to
    /// cover for this activation, or <see langword="null"/> when no snapshot
    /// coverage is known. Slot <c>p</c> holds the highest offset a durable
    /// snapshot covers for partition <c>p</c>; <c>-1</c> (or an absent slot)
    /// means "no durable snapshot covers this partition", so the WAL prefix
    /// is the only durable copy and must not be trimmed.
    /// <para>
    /// Set from a loaded <see cref="LeafSnapshotBlob"/> at activation
    /// (rehydrate, both accept and decline paths - a loaded blob is durable
    /// regardless of whether it repopulates the cache) and advanced after a
    /// successful <see cref="CaptureSnapshotAsync"/>. Read by
    /// <c>ResolveDurablePinForPartition</c> to gate the durable materialiser
    /// pin at <c>min(checkpoint, coveredOffset)</c> so the WAL GC never
    /// authorises trimming a checkpointed prefix that no snapshot covers.
    /// </para>
    /// </summary>
    private long[]? _durableSnapshotOffsetsByPartition;

    /// <summary>
    /// Per-partition RE-READ frontier of the cold rebuild in progress on this
    /// activation: the highest offset this activation has actually re-read from
    /// the WAL start and applied into the cache, or <c>-1</c> for a partition it
    /// has not reached. <see langword="null"/> when no cold rebuild is running.
    /// <para>
    /// This is a DIFFERENT quantity from the projection checkpoint, and the
    /// distinction is the whole of issue #2280. The checkpoint is the APPLIED
    /// frontier - what the projection has durably absorbed - and it is strictly
    /// monotonic because #1492 requires it to be. A cold rebuild re-reads from
    /// offset 0 while that checkpoint still sits at its persisted value
    /// <c>C_p</c>, so every offset it re-reads below <c>C_p</c> is real progress
    /// that no monotonic scalar can express. Collapsing the two onto one number
    /// is what makes a cancelled cold replay bank nothing: see the short-circuit
    /// in <c>TryFlushRecoveredCeilingAsync</c>, which correctly refuses to lower
    /// the checkpoint and thereby also refuses to record the re-read.
    /// </para>
    /// <para>
    /// Recorded from the CLAMPED ceiling that
    /// <c>TryFlushRecoveredCeilingAsync</c> already computes - the scanned-through
    /// <c>maxScanned</c> bounded below the lowest unresolved deferred terminal
    /// and below any unresolved saga prepare - and never from raw
    /// <c>maxScanned</c>. That
    /// choice is load-bearing TWICE over, and a later reader must not
    /// "simplify" it away:
    /// </para>
    /// <para>
    /// (1) It makes over-claiming unrepresentable. The claim is the same
    /// quantity already trusted to advance the durable checkpoint, so it
    /// inherits a tested property instead of adding a new one.
    /// </para>
    /// <para>
    /// (2) It keeps the un-restored pending-transaction set safe. Rehydrate
    /// loads cache rows only and never repopulates <c>_pendingTx</c>, so a
    /// banked frontier ABOVE an unresolved prepare would resume past a prepare
    /// the next activation cannot reconstruct. Because the ceiling is clamped
    /// below the earliest unresolved prepare THAT IS NOT RECORDED, every unresolved
    /// record below a banked frontier stands in the row's
    /// <c>UnresolvedReplayWork</c> (issue #2165), and the snapshot names it as missing.
    /// </para>
    /// <para>
    /// It outlives an attempt to open the leaf, as does the checkpoint in memory, while the next
    /// attempt reads from the WAL start again. So that attempt keeps the recorded entries up to
    /// here (<see cref="UnanchoredCoverageFor"/>, issue #7019): dropped as "read again anyway",
    /// they were missing from a snapshot taken before that reading had come so far, and lost.
    /// </para>
    /// </summary>
    private long[]? _coldReplayFrontierByPartition;

    /// <summary>
    /// Records that the cold rebuild on this activation has re-read and applied
    /// <paramref name="ceiling"/> for <paramref name="partition"/>. Monotonic
    /// per partition within the activation; discarded when the activation ends.
    /// </summary>
    private void RecordColdReplayFrontier(int partition, long ceiling, int partitionCount)
    {
        if (partition < 0 || ceiling < 0)
            return;

        var slots = Math.Max(partitionCount, partition + 1);
        var arr = _coldReplayFrontierByPartition;
        if (arr is null || arr.Length < slots)
        {
            var grown = new long[slots];
            for (var i = 0; i < grown.Length; i++)
                grown[i] = arr is not null && i < arr.Length ? arr[i] : -1L;
            _coldReplayFrontierByPartition = arr = grown;
        }

        if (ceiling > arr[partition])
            arr[partition] = ceiling;
    }

    /// <summary>
    /// Returns the cold-rebuild re-read frontier for <paramref name="partition"/>,
    /// or <c>-1</c> when this activation has not re-read it.
    /// </summary>
    internal long ColdReplayFrontierForPartition(int partition)
    {
        var arr = _coldReplayFrontierByPartition;
        if (arr is null || partition < 0 || partition >= arr.Length)
            return -1L;
        return arr[partition];
    }

    /// <summary>
    /// Builds the ordinary per-partition coverage claim for a capture: each
    /// partition's current checkpoint, with slot 0 mirroring the scalar.
    /// <para>
    /// The array is sized by <see cref="ResolveCoveragePartitionCount"/>, not by
    /// the caller's configured count, so the stamp covers every partition the
    /// detector walks (issue #3157). See that method for why the two ranges have
    /// to be the same one.
    /// </para>
    /// </summary>
    private long[] BuildCheckpointCoverage(int partitionCount, long checkpoint)
    {
        var offsets = new long[ResolveCoveragePartitionCount(partitionCount)];
        offsets[0] = checkpoint;
        for (var p = 1; p < offsets.Length; p++)
            offsets[p] = GetCurrentCheckpointForPartition(p);
        return offsets;
    }

    /// <summary>
    /// Builds the coverage claim for an un-overridden capture taken while this
    /// activation's cache is unanchored (issue #4451): per partition, the highest
    /// offset the cache provably holds, never a checkpoint the cache has not been
    /// rebuilt to hold.
    /// <para>
    /// The partition's current checkpoint (<c>max(persisted, pending)</c>) is
    /// honest when the checkpoint the cold rebuild started over - recorded at the
    /// replay's start decision, or the persisted one before any decision - claims
    /// nothing (<c>&lt; 0</c>), or when the checkpoint has since passed it: only
    /// this activation's replay advances it, and a cold rebuild re-reads from the
    /// WAL start, so a checkpoint above the starting one has been re-read through.
    /// Otherwise the claim falls back to the cold rebuild's re-read frontier, or
    /// <c>-1</c> when it has re-read nothing. This is the WAL durability model's
    /// intended claim - the read position - from below.
    /// </para>
    /// </summary>
    private long[] BuildUnanchoredCoverage(int partitionCount)
    {
        var offsets = new long[ResolveCoveragePartitionCount(partitionCount)];
        for (var p = 0; p < offsets.Length; p++)
            offsets[p] = UnanchoredCoverageFor(p);

        return offsets;
    }

    /// <summary>What <see cref="BuildUnanchoredCoverage"/> claims for <paramref name="partition"/>.</summary>
    private long UnanchoredCoverageFor(int partition)
    {
        var current = GetCurrentCheckpointForPartition(partition);
        var held = _coldRebuildEntryCheckpoints is not { } entry
            ? GetPersistedCheckpointForPartition(partition)
            : partition < entry.Length ? entry[partition] : -1L;
        return held < 0 || current > held
            ? current
            : ColdReplayFrontierForPartition(partition);
    }

    /// <summary>
    /// Copies every partition's persisted checkpoint, for
    /// <see cref="_coldRebuildEntryCheckpoints"/>. Partitions beyond the copy have
    /// no persisted checkpoint and read as <c>-1</c>.
    /// </summary>
    private long[] SnapshotPersistedCheckpoints()
    {
        var checkpoints = new long[ResolveCoveragePartitionCount(1)];
        for (var p = 0; p < checkpoints.Length; p++)
            checkpoints[p] = GetPersistedCheckpointForPartition(p);
        return checkpoints;
    }

    /// <summary>
    /// Whether an unanchored coverage claim is worth writing: it claims at least
    /// one partition, and claims no partition below coverage a durable snapshot
    /// already holds. A regressing claim would push the store off its monotone
    /// fast path and be declined there, discarding the capture anyway.
    /// </summary>
    private bool UnanchoredCoverageIsCapturable(long[] claim)
    {
        var claimsAny = false;
        for (var p = 0; p < claim.Length; p++)
        {
            if (claim[p] < DurableSnapshotCoverageForPartition(p))
                return false;
            if (claim[p] >= 0)
                claimsAny = true;
        }

        return claimsAny;
    }

    /// <summary>
    /// Banks the progress of an IN-FLIGHT cold rebuild as a durable snapshot
    /// whose coverage claim is the re-read frontier rather than the checkpoint,
    /// so that a cold activation torn down before it converges leaves an anchor
    /// the next activation can resume from (issue #2280). Returns whether a blob
    /// was written.
    /// <para>
    /// Banking is INLINE during replay and never on the way out. Orleans does
    /// not run <c>OnDeactivateAsync</c> when <c>OnActivateAsync</c> throws, and
    /// a cancelled cold replay leaves activation BY throwing, so a deactivation
    /// hook is unreachable on exactly the path that needs it.
    /// </para>
    /// <para>
    /// The claim is per-partition and is refused outright - fail closed - if ANY
    /// partition would be claimed below coverage a durable snapshot already
    /// holds. Declining a partial capture is always safe, because a partial
    /// capture is a bonus and never a correctness requirement, whereas a
    /// regressing claim would drive <c>LeafSnapshotStorageGrain.MergeMonotone</c>
    /// off its fast path onto the element-wise merge. That merge now declines
    /// rather than retaining a key the incoming capture does not carry (issue
    /// #2436), so a regressing claim would no longer resurrect a compacted
    /// delete - but it would silently discard the banked progress it exists to
    /// record, which is the whole point of the call. Refusing here keeps the
    /// decision where the claim is formed rather than deferring it to a store
    /// that can only answer by throwing the capture away.
    /// </para>
    /// <para>
    /// This is NOT the durable-offset design ruled unsound in the #2089
    /// follow-up. That design extended a frontier ABOVE the clamped ceiling,
    /// which would have authorised trimming past unapplied holes. This one
    /// records a frontier strictly BELOW it - the opposite direction, and
    /// strictly safer: the pin is <c>min(checkpoint, covered)</c>, so a claim
    /// below the checkpoint can only ever LOWER the trim floor.
    /// </para>
    /// </summary>
    private async Task<bool> TryBankColdReplayProgressAsync(CancellationToken cancellationToken)
    {
        if (!_cacheRebuiltFromWalStartThisActivation || state.State.TreeId is null)
            return false;

        var frontier = _coldReplayFrontierByPartition;
        if (frontier is null)
            return false;

        var resolved = await GetOptionsAsync();
        var partitionCount = Math.Max(1, resolved.WalPartitions);

        var claim = new long[partitionCount];
        var anyProgress = false;
        for (var p = 0; p < partitionCount; p++)
        {
            var reRead = p < frontier.Length ? frontier[p] : -1L;
            if (reRead < DurableSnapshotCoverageForPartition(p))
                return false;

            claim[p] = reRead;
            if (reRead >= 0)
                anyProgress = true;
        }

        if (!anyProgress)
            return false;

        await CaptureSnapshotCoreAsync(cancellationToken, claim);
        return true;
    }

    /// <summary>
    /// Returns the highest WAL offset a durable snapshot is known to cover
    /// for <paramref name="partition"/>, or <c>-1</c> when no
    /// durable snapshot covers it. Consumed by the coverage-gated durable-pin
    /// resolution.
    /// </summary>
    internal long DurableSnapshotCoverageForPartition(int partition)
    {
        var arr = _durableSnapshotOffsetsByPartition;
        if (arr is null || partition < 0 || partition >= arr.Length)
            return -1L;
        return arr[partition];
    }

    /// <summary>
    /// Widens a configured partition count to cover every partition this leaf
    /// holds durable evidence for (issue #3157).
    /// <para>
    /// <b>The asymmetry this closes.</b> The WAL GC's blocking-pin classifier
    /// does not bound itself by <see cref="LatticeOptions.WalPartitions"/>: it
    /// parses the partition ordinal out of the durable pin's consumer id and
    /// reads <c>LeafNodeState.ProjectionCheckpointOffsetsByPartition</c>
    /// directly, so any slot the persisted array carries is classifiable. The
    /// repairer bounded itself by the CONFIGURED count. Because
    /// <c>SetPersistedCheckpointForPartition</c> only ever grows that array and
    /// never shrinks it, its length is the widest partition count this leaf has
    /// ever observed - so after the configured width is narrowed, the tail slots
    /// keep their durable checkpoints, the classifier keeps reporting them
    /// <c>checkpointed_uncovered</c>, and the repairer walked a range that
    /// structurally excluded them. That is a pin the repairer cannot SEE: the
    /// condition is real, correctly detected on the GC side, and invisible on
    /// the remedy side, so the leaf declines with
    /// <c>no_checkpointed_uncovered_partition</c> and the tree-wide offset floor
    /// never lifts.
    /// </para>
    /// <para>
    /// <b>Why the coverage array is folded in too.</b> Coverage is monotone-max
    /// and grows from whatever blob was loaded, so it can also be wider than the
    /// configured count. Including it keeps the walked range a superset of both
    /// durable sources, which is the property that makes "classifiable implies
    /// visible" hold rather than merely usually hold.
    /// </para>
    /// <para>
    /// <b>This widening must be applied to detection and stamping ALIKE.</b>
    /// <see cref="HasCheckpointedPartitionWithoutCoverage"/> uses it to decide
    /// whether to capture, and <see cref="BuildCheckpointCoverage"/> uses it to
    /// decide how many slots the capture claims. Widening only the first would
    /// make the repair non-terminating: it would fire on a tail partition whose
    /// coverage the resulting capture never stamps, and re-fire on every
    /// subsequent persist for ever. They are two halves of one range and a later
    /// reader must not narrow either alone.
    /// </para>
    /// <para>
    /// Widening can never fabricate a claim. Both the predicate and the stamp
    /// still read each partition through
    /// <c>GetCurrentCheckpointForPartition</c>, so a tail slot that never
    /// checkpointed reads <c>-1</c>, fails <see cref="IsPartitionProvenCheckpointed"/>,
    /// is stamped <c>-1</c>, and keeps its Zero block pin exactly as before.
    /// </para>
    /// </summary>
    private int ResolveCoveragePartitionCount(int partitionCount)
    {
        var width = Math.Max(1, partitionCount);

        var checkpoints = state.State.ProjectionCheckpointOffsetsByPartition;
        if (checkpoints is not null && checkpoints.Length > width)
            width = checkpoints.Length;

        var covered = _durableSnapshotOffsetsByPartition;
        if (covered is not null && covered.Length > width)
            width = covered.Length;

        return width;
    }

    /// <summary>
    /// Reports whether any partition holds a durable projection checkpoint that
    /// no durable snapshot covers - the leaf-local form of the tree-wide WAL
    /// retention stall of issue #2692.
    /// <para>
    /// <b>Why this state is not merely suboptimal.</b>
    /// <c>ResolveDurablePinForPartition</c> computes
    /// <c>min(checkpoint, covered)</c> and returns the Zero block pin whenever
    /// that is negative. A partition matching this predicate therefore reports
    /// the block value on every pin flush for the life of the activation, and
    /// <c>ApplyDurableMaterialiserFloorAsync</c> abandons the cursor branch for
    /// the WHOLE TREE on the first Zero pin it folds. One leaf in this state
    /// retains every other leaf's WAL, without bound, for as long as it stays
    /// in it.
    /// </para>
    /// <para>
    /// <b>Both conjuncts are load-bearing; neither may be dropped.</b>
    /// Requiring <c>covered &lt; 0</c> rather than <c>checkpoint &gt; covered</c>
    /// is what separates this from the ordinary cadence debounce further down
    /// <see cref="MaybeRunPeriodicSnapshotRecheckAsync"/>: coverage that merely
    /// LAGS an advancing checkpoint still yields a usable (non-blocking) pin, so
    /// it is a cadence concern and not an outage, and triggering on it would
    /// capture on essentially every persist. Requiring <c>checkpoint &gt;= 0</c>
    /// is what makes the repair TERMINATE: capture stamps coverage from
    /// <see cref="BuildCheckpointCoverage"/>, which derives each partition's
    /// coverage FROM its checkpoint, so a checkpointed partition necessarily
    /// lands at a non-negative covered offset and (coverage being monotone-max)
    /// can never return to -1. Drop that conjunct and a never-checkpointed
    /// partition would be stamped -1 by its own capture, leaving the predicate
    /// true and re-firing on every subsequent persist forever.
    /// </para>
    /// <para>
    /// A partition holding live data but no checkpoint is deliberately NOT
    /// matched here. That is the population Half A (#2692) already routes to
    /// capture through <see cref="CaptureSnapshotCoreAsync"/>'s live-data
    /// fall-through, and its coverage correctly stays at -1 so its Zero block
    /// pin is RETAINED - there is no WAL offset it could honestly claim. This
    /// predicate governs when to capture and never what to claim.
    /// </para>
    /// </summary>
    internal bool HasCheckpointedPartitionWithoutCoverage(int partitionCount)
        => CountCheckpointedPartitionsWithoutCoverage(partitionCount, stopAtFirst: true) > 0;

    /// <summary>
    /// Counts the partitions that are proven checkpointed yet carry no durable
    /// snapshot coverage, the population
    /// <see cref="HasCheckpointedPartitionWithoutCoverage"/> tests for. The
    /// zero-coverage repair compares the count before and after a capture to
    /// tell a capture that made progress from one that did not (issue #3576).
    /// </summary>
    /// <param name="partitionCount">The configured WAL partition count.</param>
    /// <param name="stopAtFirst">Return 1 at the first match instead of counting.</param>
    internal int CountCheckpointedPartitionsWithoutCoverage(int partitionCount, bool stopAtFirst = false)
    {
        var width = ResolveCoveragePartitionCount(partitionCount);
        var count = 0;
        for (var p = 0; p < width; p++)
        {
            if (IsPartitionProvenCheckpointed(p)
                && DurableSnapshotCoverageForPartition(p) < 0
                && !IsHeldUncoveredHint(p))
            {
                count++;
                if (stopAtFirst)
                {
                    return count;
                }
            }
        }

        return count;
    }

    /// <summary>
    /// Whether a partition carries POSITIVE evidence that it was actually
    /// checkpointed, as opposed to merely reporting a non-negative offset.
    /// <para>
    /// Every partition reports the <c>-1</c> "nothing applied" sentinel until it
    /// is genuinely checkpointed, so a non-negative offset IS the positive
    /// evidence and this predicate is a thin, intention-revealing alias. That
    /// holds for partition 0 only because
    /// <c>GetPersistedCheckpointForPartition</c> resolves the born-<c>0</c>
    /// scalar ambiguity described in issue #2703 at source; before that fix
    /// partition 0 reported <c>0</c> for a leaf that had never checkpointed it,
    /// and this predicate carried a compensating <c>&gt; 0</c> clamp of its own.
    /// </para>
    /// <para>
    /// The clamp was deliberately removed rather than kept as defence in depth.
    /// Two independent mechanisms enforcing one invariant means neither can be
    /// shown to be load-bearing: mutating either leaves the tests green, so the
    /// suite silently stops covering the property it was written for. One
    /// mechanism, mutation-testable, is the stronger arrangement - and a second
    /// clamp here would additionally be WRONG once the marker exists, rejecting
    /// a leaf legitimately assigned offset 0.
    /// </para>
    /// <para>
    /// What this predicate is for is unchanged, and is the reason it has a name
    /// at all. Reading an unproven partition as checkpointed would let the
    /// repair stamp a durable coverage offset for a partition that never
    /// applied anything, turning the Zero block pin - correct, and deliberately
    /// retained by <c>CaptureSnapshotAsync</c>'s live-data fall-through - into a
    /// published trim entitlement. That is the silent-data-loss-on-upgrade shape
    /// this fix must not introduce, arriving through a type default rather than
    /// through advancing a pin.
    /// </para>
    /// </summary>
    private bool IsPartitionProvenCheckpointed(int partition)
        => GetCurrentCheckpointForPartition(partition) >= 0;

    /// <summary>
    /// Whether this leaf holds rows yet has no durable checkpoint on ANY
    /// partition - the starved state in which every recurring capture driver is
    /// gated on a precondition the leaf cannot satisfy (issue #3300, "S2").
    /// <para>
    /// The three drivers are individually correct and jointly leave a hole.
    /// With <c>checkpoint(p) &lt; 0</c> for every <c>p</c>:
    /// </para>
    /// <list type="bullet">
    /// <item><description>
    /// the #2692 zero-coverage repair declines, because its predicate is
    /// "checkpointed WITHOUT coverage" and nothing is checkpointed;
    /// </description></item>
    /// <item><description>
    /// the per-partition capture debounce declines, because
    /// <c>checkpoint(p) &gt; covered(p)</c> is <c>-1 &gt; -1</c>, which is false
    /// forever - and it reports that as <c>recheck_coverage_current</c>, a
    /// HEALTHY-looking arm meaning "everything is already covered" when the
    /// truth is "there is no coverage and no route to any";
    /// </description></item>
    /// <item><description>
    /// <c>DriveStarvedCheckpointCoreAsync</c> - the one driver that CAN break
    /// the loop, because it replays the WAL and so supplies the missing
    /// checkpoint - is reached only from the WAL GC's blocked-leaf sweep, which
    /// requires a blocking pin the collector has found. A leaf that is never
    /// collected is never swept.
    /// </description></item>
    /// </list>
    /// <para>
    /// So a leaf that stays permanently activated and has never replayed
    /// produces no durable checkpoint by any path for the whole process
    /// lifetime, and every counter reports the state as healthy. That was
    /// measured on a live deployment: thousands of
    /// <c>recheck_coverage_current</c> and
    /// <c>no_checkpointed_uncovered_partition</c> declines, no
    /// <c>leaf.snapshot.capture</c> series at all, and a durable materialiser
    /// pin that never advanced off its birth value.
    /// </para>
    /// <para>
    /// This predicate exists to separate that population from the healthy one
    /// so the coverage-lag timer can route it to the drive that already knows
    /// how to repair it. It deliberately requires live data: a genuinely empty
    /// leaf has nothing to lose and must not be charged a WAL replay on every
    /// tick.
    /// </para>
    /// </summary>
    private bool IsStarvedOfDurableCheckpoint(int partitionCount)
    {
        for (var p = 0; p < partitionCount; p++)
        {
            if (IsPartitionProvenCheckpointed(p))
            {
                return false;
            }
        }

        var liveData = ComputePartitionsWithLiveData(partitionCount);
        for (var p = 0; p < liveData.Length; p++)
        {
            if (liveData[p])
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Consecutive stall-check ticks a leaf must show an unchanged durable
    /// checkpoint before <see cref="IsCheckpointStalledBehindLiveDataAsync"/>
    /// routes it to the starvation drive (issues #3389, #6145).
    /// <para>
    /// Greater than one to debounce transient stalls. An unchanged checkpoint
    /// alone does not distinguish a quiet leaf from a frozen one: the drive
    /// additionally requires unscanned WAL work on a probed partition. The
    /// ticks are those of the coverage-lag timer, whose period is the lesser
    /// of <see cref="LatticeOptions.LeafSnapshotMaxCoverageLagSeconds"/> and
    /// <see cref="LatticeOptions.LeafCheckpointStallCheckIntervalSeconds"/>.
    /// </para>
    /// </summary>
    private const int CheckpointStallTicksBeforeDrive = 3;

    /// <summary>
    /// Running signature of the per-partition durable checkpoints as of the
    /// last coverage-lag tick, or <see cref="long.MinValue"/> before the first
    /// tick has established a baseline.
    /// </summary>
    private long _lastCheckpointProgressSignature = long.MinValue;

    /// <summary>
    /// Consecutive stall-check ticks on which the checkpoint signature was
    /// unchanged.
    /// </summary>
    private int _consecutiveCheckpointStallTicks;

    /// <summary>
    /// The fast stall check's own count of unchanged ticks (issue #6145), kept
    /// apart from <see cref="_consecutiveCheckpointStallTicks"/> so the fast
    /// cadence never changes how often the full pass probes the coordinators.
    /// Progress resets both.
    /// </summary>
    private int _fastCheckpointStallTicks;

    /// <summary>
    /// How far live-advance steps, and catch-up reads capped below the head (#5941), raised
    /// the checkpoint signature since the last stall check (#5851 B, BH1): movement the stall
    /// check does not count as progress.
    /// </summary>
    private long _checkpointLiveAdvancedSinceStallCheck;

    private uint _checkpointStallRearms;
    private bool[]? _checkpointStallLiveData;
    private ILeafReplayCoordinatorGrain?[]? _checkpointStallCoordinators;
    private string? _checkpointStallCoordinatorTreeId;

    /// <summary>
    /// Whether this leaf's durable checkpoint, though present, has STOPPED
    /// ADVANCING across <see cref="CheckpointStallTicksBeforeDrive"/>
    /// consecutive stall-check ticks while the WAL holds unscanned entries
    /// beyond it (issues #3389, #6145).
    /// <para>
    /// <b>Rows are not required (issue #6145).</b> This predicate once declined
    /// any leaf holding no rows, on the reading that an empty leaf has nothing
    /// to lose. It has nothing to lose, but it still owns a materialiser
    /// consumer per partition, and that consumer's frozen checkpoint is
    /// reported in full as drain lag and holds the WAL floor. In an
    /// aggregation view whose sibling leaves keep appending, a leaf with no
    /// rows in a partition can never move its checkpoint by a live advance,
    /// which stops at the leaf's own high, so it stalled for as long as the
    /// source kept writing. Every checkpointed partition is therefore probed;
    /// a never-checkpointed one is probed only when it holds rows, as before.
    /// </para>
    /// <para>
    /// This is the population <see cref="IsStarvedOfDurableCheckpoint"/>
    /// excludes by construction. That predicate returns <c>false</c> the moment
    /// ANY partition reports <c>checkpoint(p) &gt;= 0</c>, because it was
    /// written for a leaf frozen at the <c>-1</c> birth sentinel. The condition
    /// that actually costs data is not "has never checkpointed" but "the
    /// checkpoint is not advancing", and a leaf frozen at a stale NON-NEGATIVE
    /// offset is in at least as much trouble: it passes every eligibility gate,
    /// hydrates successfully on restart, and therefore looks healthy to every
    /// existing detector.
    /// </para>
    /// <para>
    /// <b>Why the loop is stable without this.</b> Writes after the freeze land
    /// in the WAL and are acknowledged. Compaction classifies them dead and
    /// reclaims them, taking retained WAL to zero. An empty WAL means the GC
    /// finds no blocking pin; no blocking pin means the blocked-leaf sweep never
    /// runs; and that sweep is the only other route to the starvation drive. So
    /// compaction, by operating correctly, erases the very signal that would
    /// trigger the repair - the better it works, the more completely the repair
    /// path is starved of its trigger. Measured on a live deployment: the
    /// durable pin did not advance across 512 opportunities, the floor was
    /// stalled for 26 minutes, every blocked-leaf reactivation arm read zero,
    /// and a raw scan of the durable store found NONE of the entries written
    /// after the freeze.
    /// </para>
    /// <para>
    /// <b>Detection starts with a temporal debounce.</b>
    /// The highest applied WAL offset is a replay-time local, not persisted
    /// state, so "checkpoint is behind live data" cannot be read directly from
    /// a field. What CAN be read is whether the checkpoint moved between ticks.
    /// The signature is a plain sum of the per-partition checkpoints, which is
    /// sound precisely because checkpoints are monotonic non-decreasing: an
    /// unchanged sum therefore means no partition advanced, with no collision
    /// to worry about, and a changed sum means at least one did.
    /// Once the threshold is reached, a probed partition's exclusive WAL head
    /// must be beyond <c>checkpoint + 1</c>. Otherwise the leaf is caught up
    /// and must not ask for a replay permit (issue #3612). The probe repeats
    /// on a later opportunity, so a new append cannot be latched out.
    /// </para>
    /// <para>
    /// <b>It cannot latch into hammering.</b> The stall counter is reset when
    /// the drive is considered, so a leaf that stays frozen is re-driven at most
    /// once per <see cref="CheckpointStallTicksBeforeDrive"/> ticks rather than
    /// on every tick, and the drive owns its own permit, budget, timeout and
    /// single-flight latch. A drive refused admission to the replay gate is
    /// backed off for further thresholds on top of that (issue #3575). It
    /// re-arms with zero to two additional ticks of per-leaf jitter, even on
    /// a refused or deferred opportunity, so activation cohorts disperse.
    /// It relaxes no no-loss precondition: the drive advances the checkpoint only
    /// from offsets it actually read out of the WAL, so this adds no route to
    /// stamping coverage the leaf has not earned.
    /// </para>
    /// <para>
    /// The distinct
    /// <see cref="LatticeMetrics.DriverDeclineRecheckCheckpointStalled"/> arm is
    /// deliberate rather than reuse of the existing one. Folding this into
    /// <see cref="LatticeMetrics.DriverDeclineRecheckNoDurableCheckpoint"/>
    /// would make a frozen leaf indistinguishable from a never-checkpointed
    /// one, and those have different causes and different remedies.
    /// </para>
    /// </summary>
    /// <param name="partitionCount">The tree's WAL partition count.</param>
    /// <param name="cancellationToken">Cancels the coordinator head probes.</param>
    /// <param name="localEvidenceOnly">
    /// The fast stall check (issue #6145): replace the coordinator head probe with
    /// this process's acknowledged-append timeline, so the check makes no grain
    /// call. See <see cref="HasLocalUnscannedAppendEvidence"/>.
    /// </param>
    internal async ValueTask<bool> IsCheckpointStalledBehindLiveDataAsync(
        int partitionCount, CancellationToken cancellationToken, bool localEvidenceOnly = false)
    {
        long signature = 0;
        var anyCheckpointed = false;
        for (var p = 0; p < partitionCount; p++)
        {
            var checkpoint = GetCurrentCheckpointForPartition(p);
            if (checkpoint >= 0)
            {
                anyCheckpointed = true;
            }

            signature += checkpoint;
        }

        if (!anyCheckpointed)
        {
            // Never-checkpointed leaf. IsStarvedOfDurableCheckpoint owns that
            // population; claiming it here too would double-drive it.
            _lastCheckpointProgressSignature = signature;
            _consecutiveCheckpointStallTicks = 0;
            _fastCheckpointStallTicks = 0;
            ForgetCoverageLagDriveDeferralIfNotOwed();
            return false;
        }

        // #5851 B (a5e2e2ef's BH1): progress is a replay, or a catch-up to the head, which
        // the head probe below finds. A live-advance step moves the checkpoint only to the
        // leaf's own high and never past another author's records, so it does not reset the
        // count, and nor does a catch-up read capped at its targets (#5941), which leaves the
        // other partitions to this check; when anything else moved the checkpoint in the same
        // tick, that wins. A rollback lowers the signature, and a negative delta is never
        // progress either.
        var liveAdvanced = _checkpointLiveAdvancedSinceStallCheck;
        _checkpointLiveAdvancedSinceStallCheck = 0;
        if (signature != _lastCheckpointProgressSignature)
        {
            var movedByOther = _lastCheckpointProgressSignature == long.MinValue
                || signature - _lastCheckpointProgressSignature > liveAdvanced;
            _lastCheckpointProgressSignature = signature;
            if (movedByOther)
            {
                _consecutiveCheckpointStallTicks = 0;
                _fastCheckpointStallTicks = 0;
                _fastStallEvidenceSpent = false;
                ForgetCoverageLagDriveDeferralIfNotOwed();
                return false;
            }
        }

        if (localEvidenceOnly)
        {
            if (++_fastCheckpointStallTicks < CheckpointStallTicksBeforeDrive)
            {
                return false;
            }

            if (_fastStallEvidenceSpent)
            {
                // A fast drive already acted on this evidence and nothing has
                // moved since: the local timeline may be stale (a purged and
                // recreated tree, say), so the full pass's coordinator probe
                // decides from here.
                _fastCheckpointStallTicks = CheckpointStallTicksBeforeDrive - 1;
                return false;
            }

            _fastCheckpointStallTicks = NextCheckpointStallRearm();
            return HasLocalUnscannedAppendEvidence(partitionCount);
        }

        // Unchanged. Issue #6145: this is a fault whether or not the leaf holds
        // rows. A leaf with no rows in a partition still owns a materialiser
        // consumer there, and its frozen checkpoint is reported as drain lag
        // and holds the WAL floor while sibling leaves append. A live advance
        // cannot move it past those foreign records, so only the drive's
        // replay can. A caught-up leaf (head - 1 == checkpoint on every probed
        // partition) is still never driven, so a quiet empty leaf costs a head
        // probe per threshold, not a replay.
        if (++_consecutiveCheckpointStallTicks < CheckpointStallTicksBeforeDrive)
        {
            return false;
        }

        // Live data matters only for a partition this leaf has never
        // checkpointed: that partition is probed when it holds rows, exactly
        // as before, while every checkpointed partition is probed regardless.
        var liveData = _checkpointStallLiveData = ComputePartitionsWithLiveData(
            partitionCount, _checkpointStallLiveData);

        _consecutiveCheckpointStallTicks = NextCheckpointStallRearm();
        if (_checkpointStallCoordinators is null
            || _checkpointStallCoordinators.Length != partitionCount
            || !string.Equals(_checkpointStallCoordinatorTreeId, state.State.TreeId, StringComparison.Ordinal))
        {
            _checkpointStallCoordinators = new ILeafReplayCoordinatorGrain?[partitionCount];
            _checkpointStallCoordinatorTreeId = state.State.TreeId;
        }
        for (var p = 0; p < liveData.Length; p++)
        {
            if (!liveData[p] && GetCurrentCheckpointForPartition(p) < 0)
                continue;

            var coordinator = _checkpointStallCoordinators[p] ??=
                grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{state.State.TreeId}/{p}");

            // Declining a drive is always safe; a doomed probe during a cluster
            // stop is an Error-level placement log line (issue #5100).
            if (IsReplayCoordinatorWithdrawn())
                return false;

            long head;
            try
            {
                head = await coordinator.GetHeadOffsetAsync(cancellationToken);
            }
            catch (Exception ex)
            {
                ObserveReplayCoordinatorFault(ex);
                throw;
            }
            // WAL heads are exclusive; checkpoints are inclusive. Subtract
            // from the head rather than add to the checkpoint to avoid overflow.
            if (head - 1 > GetCurrentCheckpointForPartition(p))
                return true;
        }

        return false;
    }

    /// <summary>
    /// The stall count to re-arm with on every drive opportunity, including a
    /// refused or deferred drive: zero to two ticks of per-leaf jitter below
    /// zero. Mixing the opportunity with the leaf id also breaks repeated cohorts.
    /// </summary>
    private int NextCheckpointStallRearm()
    {
        var mixed = ((ulong)(uint)context.GrainId.GetHashCode() + ++_checkpointStallRearms)
            * 0x9E3779B97F4A7C15UL;
        return -(int)((mixed >> 32) % 3);
    }

    /// <summary>
    /// Whether this process acknowledged an append beyond the checkpoint of a
    /// partition whose checkpoint is reported as a drain claim (issue #6145).
    /// <para>
    /// The evidence is <see cref="WalCommitLogWriter._walAppendTimes"/>, the
    /// acknowledged-append timeline the drain-age sampler already keeps, so
    /// reading it makes no grain call and allocates nothing. It cannot report a
    /// false positive about an append: every offset in it was acknowledged by the
    /// WAL. It can miss one acknowledged on another silo, which the full pass's
    /// coordinator head probe still finds. Only partitions with a checkpoint whose
    /// latest advance was not the live advance are considered: those are the ones
    /// a materialiser consumer reports as drain lag, since a live-advanced
    /// partition withdraws its claim (#5981).
    /// </para>
    /// </summary>
    /// <param name="partitionCount">The tree's WAL partition count.</param>
    private bool HasLocalUnscannedAppendEvidence(int partitionCount)
    {
        if (state.State.TreeId is not { Length: > 0 } treeId
            || !WalCommitLogWriter._walAppendTimes.TryGetValue(treeId, out var timelines))
        {
            return false;
        }

        for (var p = 0; p < partitionCount; p++)
        {
            var checkpoint = GetCurrentCheckpointForPartition(p);
            if (checkpoint < 0
                || IsLiveAdvancedPartition(p)
                || !timelines.TryGetValue(p, out var timeline))
            {
                continue;
            }

            // Beyond this leaf's own highest append too: appends that may all be
            // its own are the live advance's to cover, on the full pass, without
            // a replay.
            var ownHigh = _liveOwnHigh is { } own && p < own.Length ? own[p] : -1L;
            var head = timeline.Head;
            if (head > checkpoint && head > ownHigh)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Set when a fast stall check dispatched a drive on local evidence, and
    /// cleared when the checkpoint next moves by anything but a live advance
    /// (issue #6145). While set, fast checks decline and the full pass's
    /// coordinator probe decides, so stale local evidence cannot repeat a drive.
    /// </summary>
    private bool _fastStallEvidenceSpent;

    /// <summary>
    /// Whether a caller-supplied per-partition coverage claim asserts coverage
    /// for at least one partition, and so would produce a blob
    /// <c>LeafSnapshotStorageGrain.HasCapturedPrefix</c> accepts.
    /// <para>
    /// A <see langword="null"/> argument reports <see langword="false"/>, and
    /// that reading is correct ONLY at the one call site this helper has: the
    /// never-checkpointed branch of <see cref="CaptureSnapshotCoreAsync"/>,
    /// where a null override means the claim is derived by
    /// <see cref="BuildCheckpointCoverage"/> from checkpoints the branch
    /// condition has already proven are all negative. Do not reuse it anywhere
    /// a null override could still yield a covering claim - outside that branch
    /// a null override means "derive from the checkpoints", not "claim
    /// nothing".
    /// </para>
    /// </summary>
    private static bool SuppliedCoverageClaimsAnyPartition(long[]? coverageOverride)
    {
        if (coverageOverride is null)
        {
            return false;
        }

        foreach (var offset in coverageOverride)
        {
            if (offset >= 0)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Runs the zero-coverage repair capture (issue #2692) when this leaf holds
    /// a checkpointed partition with no durable snapshot coverage, and reports
    /// the outcome on
    /// <see cref="LatticeMetrics.LeafSnapshotCoverageRepairs"/>. Returns whether
    /// a capture was attempted.
    /// <para>
    /// <b>Every path through this method records an outcome</b> (issue #2940).
    /// It did not always: the entry guard and the attempted-but-unsatisfied exit
    /// both returned in silence, so "the guard rejected, the repair never ran"
    /// and "the repair ran and coverage is still missing" were the same
    /// non-event - and they have opposite remedies, the first at the pin/guard
    /// seam and the second at the capture seam. The one deliberate exception is a
    /// repeat exhaustion within a single activation, which
    /// <see cref="ReportZeroCoverageRepairExhaustion"/> deduplicates so the
    /// <c>exhausted</c> arm counts stuck activations rather than retries.
    /// </para>
    /// <para>
    /// Shared by the two drivers that must both be able to reach it: the
    /// activation-time hook, which covers a leaf that entered the activation
    /// already uncovered (including a tree that has stopped taking writes
    /// entirely, and so will never reach the persist-driven hook again), and the
    /// post-persist hook, which covers a leaf that becomes uncovered DURING an
    /// activation - a newly split sibling being the case that matters, since it
    /// is created mid-activation and would otherwise wait for a deactivation
    /// that may never come. Between them a leaf cannot occupy this state
    /// unobserved: it either holds it at activation, or acquires it by
    /// persisting a checkpoint, and those are precisely the two call sites.
    /// </para>
    /// <para>
    /// <b>Bound on concurrent uncancellable persists.</b> The post-persist
    /// driver passes no cancellation token, because none exists anywhere on
    /// that path - <c>CompleteCheckpointFlushTailAsync</c> takes none and
    /// neither do its callers in <c>FlushPendingCheckpointAsync</c>. Since
    /// issue #1965 is precisely about an uncancellable capture outrunning a
    /// deactivation deadline, the exposure this adds is bounded as follows.
    /// </para>
    /// <para>
    /// Per leaf the bound is ONE concurrent capture, and it holds even though
    /// the leaf mutation surface is <c>[AlwaysInterleave]</c> so several write
    /// turns run on one activation. <c>CaptureSnapshotCoreAsync</c> tests and
    /// sets <c>_snapshotCaptureInFlight</c> in adjacent statements with no
    /// await between them, and an Orleans activation yields only at an await,
    /// so the check-and-set cannot be torn by an interleaved turn. The
    /// per-activation ceiling is <see cref="MaxZeroCoverageRepairAttempts"/>
    /// captures; the counter is likewise incremented before the first await, so
    /// two interleaved turns cannot consume the same attempt.
    /// </para>
    /// <para>
    /// Across leaves, the untokened population is only those completing a
    /// checkpoint persist while still uncovered - bounded by write concurrency,
    /// not by corpus size. It does NOT reproduce #1965's burst, whose shape is
    /// the deactivation stampede at end of replay ("thousands of leaves go idle
    /// together"): this repair never runs on the deactivation path. The one
    /// mass-concurrency path it does run on is activation, and that driver
    /// passes the activation token.
    /// </para>
    /// <para>
    /// The population is also self-extinguishing, which is what keeps the cost
    /// one-off rather than per-write: the predicate requires coverage &lt; 0,
    /// the first successful capture moves every then-checkpointed partition's
    /// coverage to 0 or above, and coverage is monotone, so each partition
    /// leaves the eligible set permanently. A partition that checkpoints later
    /// brings the leaf back once, for that partition only, so a leaf re-enters
    /// at most once per partition (issue #3576).
    /// </para>
    /// <para>
    /// Two residuals, stated rather than papered over. First, the cross-leaf
    /// bound is application write concurrency, which is not a Lattice-configured
    /// ceiling, so no constant in this repository names it. Second, a turn that
    /// passes the guard below and then loses the race to set the in-flight flag
    /// (the window is the <c>GetOptionsAsync</c> await inside the capture) burns
    /// an attempt without doing work, so contention alone could exhaust the
    /// budget. That is survivable precisely because exhaustion is a reported
    /// state rather than silence - see
    /// <see cref="ReportZeroCoverageRepairExhaustion"/>.
    /// </para>
    /// </summary>
    private async Task<bool> TryRepairZeroCoverageAsync(
        int partitionCount,
        CancellationToken cancellationToken = default)
    {
        // The guard's two conjuncts are recorded SEPARATELY and the
        // short-circuit order is preserved exactly (issue #2940). Before this,
        // one combined `if` returned false in silence, so "a capture was already
        // running" and "there is nothing to repair" were the same non-event as
        // "the repair ran and failed" further down. Those three have different
        // remedies, and the middle one - no checkpointed partition lacking
        // coverage - is the only POSITIVE observation that this repair is
        // structurally unable to address a leaf that is blocking its tree.
        //
        // The in-flight test stays FIRST and still short-circuits, so the
        // predicate is not evaluated when a capture is running. That is not a
        // style choice: HasCheckpointedPartitionWithoutCoverage walks every
        // partition, and this method runs on every checkpoint persist.
        if (_snapshotCaptureInFlight)
        {
            RecordCoverageRepairOutcome(LatticeMetrics.CoverageRepairCaptureInFlight);
            return false;
        }

        if (!HasCheckpointedPartitionWithoutCoverage(partitionCount))
        {
            RecordCoverageRepairOutcome(LatticeMetrics.CoverageRepairNoUncoveredPartition);
            return false;
        }

        if (_zeroCoverageRepairAttempts >= MaxZeroCoverageRepairAttempts)
        {
            // Abandon on budget, re-arm on a slow cadence (issue #3194). The
            // branch this replaces returned false unconditionally, and because
            // nothing anywhere in src/ ever reset the counter, that was a
            // permanent retirement on any activation that is not replaced.
            //
            // Do not shorten this to "the field is per-activation so it
            // recovers": that is true only where activations turn over, and the
            // leaves this repair matters most for are the ones held active
            // indefinitely by read traffic. The recurring coverage-lag timer
            // makes that population reachable on a cadence, so without the
            // re-arm the timer would simply spend the budget eight times and
            // then drive a branch that can no longer do anything.
            var now = DateTimeOffset.UtcNow;
            if (_zeroCoverageRepairRearmAtUtc is not { } rearmAt)
            {
                _zeroCoverageRepairRearmAtUtc = now + NextZeroCoverageRepairRearmBackoff();
                _zeroCoverageRepairAbandonments++;
                ReportZeroCoverageRepairExhaustion();
                return false;
            }

            if (now < rearmAt)
            {
                // Suppressed by an outstanding backoff (issue #3194 follow-up).
                //
                // This exit used to return in silence, and it sits BELOW both
                // entry guards, so it was a repairable-population invocation
                // that no arm covered - which made the documented five-arm
                // partition false. The volume is the reason it mattered rather
                // than being cosmetic: against one `exhausted` and one
                // `rearmed` per cycle, a 300-second recheck cadence puts about
                // six of these inside a 30-minute backoff and about ninety-six
                // inside the eight-hour ceiling, so the arms understated real
                // invocations by one to two orders of magnitude on exactly the
                // leaves this repair exists to serve.
                //
                // Recording it is deliberately preferred over narrowing the
                // prose to exclude it. This branch is genuinely terminal and
                // mutually exclusive with the other five - it returns here,
                // reaching no capture and no second recording site - so arming
                // it restores a real partition instead of documenting a hole in
                // one, and its rate is the only measure of what the coverage-lag
                // timer costs while spinning against an abandoned leaf.
                RecordCoverageRepairOutcome(LatticeMetrics.CoverageRepairBackingOff);
                return false;
            }

            // Backoff elapsed. Re-arm the budget and clear the report latch so
            // a second exhaustion is reported as its own event rather than
            // being swallowed by the first one's deduplication.
            _zeroCoverageRepairAttempts = 0;
            _zeroCoverageRepairRearmAtUtc = null;
            _zeroCoverageRepairExhaustionReported = false;
            RecordCoverageRepairOutcome(LatticeMetrics.CoverageRepairRearmed);
        }

        _zeroCoverageRepairAttempts++;
        var uncoveredBefore = CountCheckpointedPartitionsWithoutCoverage(partitionCount);

        // The byte-overflow pre-split that used to run here now runs inside
        // CaptureSnapshotCoreAsync, which this method reaches through
        // TryCaptureSnapshotForAdvisoryAsync below. Behaviour is unchanged for
        // this path and is now extended to the other six capture routes, which
        // had no size guard at all (issue #2733).
        //
        // Keeping a second call here would be worse than redundant. Two
        // mechanisms enforcing one invariant means neither is mutation-testable:
        // perturbing either leaves the suite green, so the fixtures silently
        // stop covering the property they were written for. That is the same
        // reasoning that removed the compensating clamp from
        // IsPartitionProvenCheckpointed, and it applies here for the same
        // reason.

        // Honour a caller deadline wherever one exists. The activation driver
        // passes the activation token, so a repair capture cannot outlive the
        // activation that started it. The post-persist driver has no ambient
        // caller token and passes none, exactly as the pre-existing cadence and
        // coverage-deficit captures on that same path do.
        await TryCaptureSnapshotForAdvisoryAsync(cancellationToken);

        // Refund an attempt that made progress (issue #3576). The budget exists
        // to bound captures that FAIL, but it used to be charged for every
        // capture, successful or not. A leaf whose partitions checkpoint one
        // after another - every bulk-loaded leaf, which spans up to
        // WalPartitions partitions that each checkpoint on their own schedule -
        // re-enters this repair once per newly checkpointed partition, each time
        // successfully, and so spent its eight attempts on successes and
        // abandoned the repair for the re-arm backoff with partitions still
        // uncovered. Their block pins then held the tree's WAL trim floor for
        // thirty minutes. A refund is only granted when the capture removed at
        // least one partition from the uncovered set, and coverage is
        // monotone-max, so refunds are bounded by the partition count: the
        // budget still bounds a store that keeps failing, and a capture that
        // ran but covered nothing (a lost in-flight race, a failed write) is
        // still charged.
        if (_zeroCoverageRepairAttempts > 0
            && CountCheckpointedPartitionsWithoutCoverage(partitionCount) < uncoveredBefore)
        {
            _zeroCoverageRepairAttempts--;
        }

        if (!HasCheckpointedPartitionWithoutCoverage(partitionCount))
        {
            RecordCoverageRepairOutcome(LatticeMetrics.CoverageRepairRepaired);
        }
        else
        {
            // The attempted-but-unsatisfied exit (issue #2940). This used to
            // fall straight through to `return true` recording nothing, which
            // made a repair that RAN and failed indistinguishable from one that
            // was never attempted - and those point at opposite seams. The
            // budget is not yet spent here, so this is not `exhausted`: a later
            // driver on this activation will try again.
            RecordCoverageRepairOutcome(LatticeMetrics.CoverageRepairUnsatisfied);
        }

        return true;
    }

    /// <summary>
    /// Emits the budget-exhaustion observation at most once per activation, on
    /// both the counter and a warning carrying the leaf identity the counter
    /// deliberately does not tag.
    /// <para>
    /// <b>The latch is now defensive rather than load-bearing, and the docs
    /// depend on that being stated precisely.</b> It has exactly one call site,
    /// guarded by <c>_zeroCoverageRepairRearmAtUtc is null</c>, and that branch
    /// sets the deadline non-null before calling here. The only code that
    /// returns the deadline to null is the re-arm, which clears this latch in
    /// the same step. So the early return below is unreachable in the current
    /// flow: every invocation that reaches this method records.
    /// </para>
    /// <para>
    /// That matters because the instrument's documented under-count was
    /// attributed to this deduplication. It was true before issue #3194 added
    /// the re-arm, when a spent budget sent every later invocation back through
    /// here to be swallowed. It is not true now - those invocations take the
    /// backoff-suppression branch instead, which is why that branch, and not
    /// this latch, is the one that needed an arm. Do not re-describe this latch
    /// as a live source of under-count; it is kept because the reachability
    /// argument above is a property of two call-site guards rather than of this
    /// method, and a third caller would silently reinstate the hazard.
    /// </para>
    /// </summary>
    private void ReportZeroCoverageRepairExhaustion()
    {
        if (_zeroCoverageRepairExhaustionReported)
        {
            return;
        }

        _zeroCoverageRepairExhaustionReported = true;
        RecordCoverageRepairOutcome(LatticeMetrics.CoverageRepairExhausted);

        ResolveLogger()?.LogWarning(
            "Leaf {GrainId} on tree {TreeId} exhausted its zero-coverage snapshot repair budget ({Attempts} "
            + "attempts) with a checkpointed partition still uncovered. Its durable materialiser pin stays at "
            + "the block value, which disables cursor-based WAL trimming for the whole tree, so retained WAL "
            + "will grow until the leaf reactivates or the snapshot store recovers (issue #2692).",
            context.GrainId,
            state.State.TreeId,
            MaxZeroCoverageRepairAttempts);
    }

    // Trees whose zero-coverage repair series has been primed in this process.
    // Process-wide rather than per-activation: the property being bought is that
    // the series EXISTS for a tree, and a per-activation flag would re-emit five
    // zeros on every activation of every leaf for no additional information.
    private static readonly ConcurrentDictionary<string, byte> PrimedCoverageRepairTrees = new(StringComparer.Ordinal);

    /// <summary>
    /// Records one zero-coverage repair evaluation on
    /// <see cref="LatticeMetrics.LeafSnapshotCoverageRepairs"/>, zero-priming
    /// every arm for this tree the first time the tree is seen in this process.
    /// <para>
    /// <b>Why the prime is here and not at a driver.</b> This method is the sole
    /// funnel for the instrument - every arm goes through it - so priming here
    /// makes the primed tag shape identical to a real emission BY CONSTRUCTION
    /// rather than by two sites agreeing. A prime on a divergent tag set would
    /// mint a second series that no real emission ever writes to, which is the
    /// false absence the prime exists to remove, reintroduced one level down.
    /// </para>
    /// <para>
    /// <b>Why priming here is a reachability proof.</b> Since issue #2940 split
    /// the entry guard, <c>TryRepairZeroCoverageAsync</c> records an arm on every
    /// path it can take, so the first evaluation for a tree primes it. The
    /// instrument's HELP text previously promised that a zero on
    /// <c>exhausted</c> is a measured zero; that held only for a tree which had
    /// already emitted <c>repaired</c>, which is exactly the trees NOT under
    /// diagnosis. It now holds for any tree whose leaves evaluate the repair path
    /// at all - which is every leaf activation carrying a tree id, and every
    /// checkpoint persist.
    /// </para>
    /// </summary>
    private void RecordCoverageRepairOutcome(KeyValuePair<string, object?> outcome)
    {
        var treeId = state.State.TreeId;
        if (treeId is not { Length: > 0 })
        {
            return;
        }

        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId);
        var tenantTag = LatticeTenantLabel.ForTree(treeId);

        if (PrimedCoverageRepairTrees.TryAdd(treeId, 0))
        {
            // Walks the single declared arm set rather than a hand-written run
            // of Add(0, ...) calls, so an arm cannot ship unarmed and be read as
            // "the path never ran" on the tree under diagnosis. A reflection
            // test pins the array to the declared arms (issue #3194).
            foreach (var arm in LatticeMetrics.CoverageRepairArms)
            {
                LatticeMetrics.LeafSnapshotCoverageRepairs.Add(0, treeTag, arm, tenantTag);
            }
        }

        LatticeMetrics.LeafSnapshotCoverageRepairs.Add(1, treeTag, outcome, tenantTag);
    }

    /// <summary>
    /// Records that a durable snapshot covers each partition through the
    /// offsets in <paramref name="blob"/>. A blob predating the
    /// per-partition field (legacy) is treated as covering partition 0 only,
    /// through its scalar <see cref="LeafSnapshotBlob.SnapshotOffset"/>.
    /// Coverage only ever advances (per-partition max) so an out-of-order or
    /// stale load can never lower a known covered offset.
    /// </summary>
    private void RecordDurableSnapshotCoverage(LeafSnapshotBlob blob)
    {
        var perPartition = blob.SnapshotOffsetsByPartition;
        if (perPartition is null || perPartition.Length == 0)
        {
            // Legacy blob: only partition 0 coverage is known.
            perPartition = new[] { blob.ScalarOffsetOrSentinel() };
        }

        var current = _durableSnapshotOffsetsByPartition;
        RaiseKeptSnapshotCoverageMarker(perPartition);
        if (current is null || current.Length < perPartition.Length)
        {
            var grown = new long[perPartition.Length];
            for (var i = 0; i < grown.Length; i++)
            {
                var existing = current is not null && i < current.Length ? current[i] : -1L;
                grown[i] = Math.Max(existing, perPartition[i]);
            }
            _durableSnapshotOffsetsByPartition = grown;
            return;
        }

        for (var i = 0; i < perPartition.Length; i++)
            current[i] = Math.Max(current[i], perPartition[i]);
    }

    /// <inheritdoc />
    /// <remarks>
    /// <b>Deliberately does NOT await the replay barrier (issue #2871).</b> Capture
    /// persists whatever the projection currently holds and claims coverage only
    /// for offsets actually applied, so it is correct at any point during a replay
    /// - and running during one is the point. That claim is enforced rather than
    /// assumed (issue #4451): until the replay anchors the cache, the checkpoint
    /// says nothing about what the cache holds, so the capture is routed through
    /// cold-progress banking and stamps the re-read frontier instead, or declines.
    /// Banking partial progress mid-replay
    /// is the whole remedy of issue #2280: a replay cancelled before it reaches the
    /// WAL head must leave its prefix durable, or the next activation re-reads the
    /// same window and reproduces the cancellation. Waiting for the replay to
    /// finish would make that unreachable, because the case it exists for is the
    /// replay that never finishes.
    /// <para>
    /// It also deadlocks. The replay banks through
    /// <see cref="CaptureSnapshotCoreAsync"/> and that path holds the single-flight
    /// capture slot while its store write is outstanding; a caller that had to wait
    /// for the replay first could never be the contending second capture the guard
    /// is written to decline.
    /// </para>
    /// </remarks>
    public async Task CaptureSnapshotAsync()
    {
        await CaptureSnapshotCoreAsync(CancellationToken.None);
    }

    /// <summary>
    /// Cancellable core of the snapshot-capture seam. The grain-interface
    /// entrypoint keeps its parameterless wire signature and delegates here
    /// with <see cref="CancellationToken.None"/>; the graceful-deactivation
    /// path (issue #1965) supplies Orleans' deactivation token instead, so a
    /// leaf that overruns the deactivation deadline abandons its blob write
    /// rather than being cancelled inside the runtime's own frame.
    /// <para>
    /// <paramref name="coverageOverride"/> supplies the per-partition coverage
    /// claim instead of the current checkpoints. Cold replay banking supplies
    /// its re-read frontier; warm stale-cache rescue supplies its fixed,
    /// independently proven cache frontier.
    /// </para>
    /// </summary>
    private async Task CaptureSnapshotCoreAsync(
        CancellationToken cancellationToken,
        long[]? coverageOverride = null)
    {
        if (_warmRescueInFlight && coverageOverride is null)
        {
            ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineAlreadyInFlight);
            return;
        }
        // No-op for an uninitialised leaf. TreeId is assigned during
        // SetTreeIdAsync (called by the shard root on first attach);
        // without it the snapshot grain key would be meaningless and
        // there is no cache content worth persisting anyway.
        if (state.State.TreeId is null)
        {
            ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNoTreeId);
            return;
        }
        if (IsInDoubt() || !await MayStoreReplayProgressAsync(forSnapshot: true))
        {
            ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNoCoverageClaim);
            return;
        }

        // The "nothing applied" sentinel (-1) means the leaf has not
        // yet absorbed any WAL entry into its projection; capturing
        // an empty cache would create a snapshot the activation path
        // is required to ignore, so the work is pure overhead. But the
        // check MUST be per-partition: gating on partition 0's scalar
        // checkpoint alone (the historical behaviour) starves every
        // leaf whose live keys hash only to non-zero partitions -
        // partition 0 stays at -1 forever while a non-zero partition
        // holds committed, block-pinned, un-trimmable WAL, so coverage
        // never advances and that partition's WAL grows unbounded
        // (reopening the #1489/#1490 growth class). Proceed when ANY
        // partition has absorbed at least one entry.
        var resolved = await GetOptionsAsync();
        var partitionCount = Math.Max(1, resolved.WalPartitions);

        // An un-overridden capture claims the checkpoint, which is honest only
        // for a partition whose cache provably holds every row through it
        // (issue #4451). Until the activation's replay anchors the cache - before
        // its start decision, throughout a cold rebuild, after one faults - a
        // partition whose PERSISTED checkpoint the rebuild has not yet re-read
        // past can claim only what the rebuild has actually re-read (see
        // BuildUnanchoredCoverage). A claim that covers nothing, or that would
        // regress coverage a durable snapshot already holds, is the
        // no_coverage_claim decline. Overridden captures carry a caller-proven
        // claim and are unaffected.
        if (coverageOverride is null && _cacheUnanchored
            && !UnanchoredCoverageIsCapturable(BuildUnanchoredCoverage(partitionCount)))
        {
            ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNoCoverageClaim);
            return;
        }

        // Partition 0's coverage claim is read through the per-partition
        // accessor rather than from the raw scalar, because BuildCheckpointCoverage
        // stamps offsets[0] straight from this value. The scalar is born 0 rather
        // than at the -1 sentinel (issue #2703), so reading it directly would
        // publish an offset-0 coverage claim for a partition that never applied
        // anything; the accessor resolves that ambiguity to the sentinel. Keeping
        // the claim honest is what lets ResolveDurablePinForPartition go on
        // computing min(checkpoint, covered) < 0 and retain the Zero block pin.
        var checkpoint = GetCurrentCheckpointForPartition(0);

        // The loop starts at partition 0 and reads it through the same predicate
        // as every other partition. It previously started at 1, seeding the flag
        // from a bare `checkpoint >= 0` on the raw scalar - which was ALWAYS true
        // in production, because partition 0's only negative writer is the admin
        // projection-rebuild path and the scalar is otherwise born 0 and positive
        // thereafter (issue #2703). The short-circuit therefore fired on the
        // first evaluation and the entire widening below was unreachable outside
        // that one operator-driven path, while its own comment described
        // partition 0 "staying at -1 forever" - a state the encoding cannot
        // produce. With the born-0 ambiguity resolved in
        // GetPersistedCheckpointForPartition, partition 0 now reports the
        // sentinel exactly when it has nothing applied, and the widening becomes
        // reachable for the population it was written for.
        // The range is ResolveCoveragePartitionCount, not the configured count,
        // so a partition the detector can see is one this guard can see too
        // (issue #3157).
        var anyPartitionCheckpointed = false;
        var coverageWidth = ResolveCoveragePartitionCount(partitionCount);
        for (var p = 0; p < coverageWidth && !anyPartitionCheckpointed; p++)
        {
            if (IsPartitionProvenCheckpointed(p))
                anyPartitionCheckpointed = true;
        }
        if (!anyPartitionCheckpointed)
        {
            // ...but a checkpoint of -1 means "no WAL entry has been REPLAYED
            // into this projection", which is NOT the same proposition as "the
            // cache is empty". A leaf whose rows arrived as foreground writes,
            // or via a split sibling's in-memory handoff, holds live committed
            // data while every per-partition checkpoint sits at the sentinel.
            // Reading the sentinel as emptiness starved exactly those leaves of
            // capture forever: their Zero block pins never gained durable
            // coverage, so the shared-shard WAL GC early-returned idle and the
            // whole tree's retained WAL grew without bound (issue #2692). The
            // retention invariant assumes "a block pin always has a bounded
            // path to coverage", but that cadence is denominated in checkpoints
            // this leaf never takes, so the path did not merely take a long
            // time - it did not exist. Decide emptiness from the same signal
            // the durable-pin half already uses, so both halves of the machine
            // read the same quantity.
            //
            // This widens WHEN a blob is written and nothing else. A partition
            // holding rows but no checkpoint still makes no offset claim:
            // BuildCheckpointCoverage derives the coverage stamp FROM the
            // checkpoint, so it records -1, ResolveDurablePinForPartition still
            // computes min(checkpoint, covered) < 0 and retains the Zero block
            // pin, and no WAL becomes trimmable. Crucially the two retention
            // planes are coupled by a documented handoff -
            // ComputeMaterialiserOffsetFloorAsync SKIPS a -1 pin precisely
            // because "WAL retention is already enforced by the HLC block-pin
            // branch" - so lifting the block on an un-replayed partition would
            // drop BOTH protections at once and authorise trimming a prefix no
            // consumer has read. Do not "complete" this fix by advancing the
            // pin here.
            var liveData = ComputePartitionsWithLiveData(partitionCount);
            var anyPartitionHasLiveData = false;
            for (var p = 0; p < liveData.Length; p++)
            {
                if (liveData[p])
                {
                    anyPartitionHasLiveData = true;
                    break;
                }
            }
            if (!anyPartitionHasLiveData)
            {
                ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNotEligible);
                return;
            }

            // ...and the leaf holds rows, but a capture taken from here can
            // make no coverage claim at all, so the blob it would write can
            // never be read back. That is why this is a DECLINE and not a
            // capture (issue #2725).
            //
            // The equivalence is exact rather than approximate, which is what
            // makes declining safe to state as a rule. Control only reaches
            // here when IsPartitionProvenCheckpointed is false for EVERY
            // partition, i.e. GetCurrentCheckpointForPartition(p) < 0 for all
            // p. BuildCheckpointCoverage builds its array from precisely those
            // accessor reads (slot 0 from `checkpoint`, slot p from the
            // accessor), so on this branch every slot it can produce is
            // negative and NormalizeScalarOffset maps the scalar to null.
            // LeafSnapshotStorageGrain.HasCapturedPrefix returns false for
            // exactly that shape, so LoadAsync reports the blob absent on every
            // subsequent read. The branch condition and the load gate's refusal
            // condition are the same condition.
            //
            // An earlier revision of this comment claimed "durability of this
            // leaf's rows is earned by writing the blob". That was false as
            // written, and it is the reason this went unnoticed: a blob no
            // reader will accept confers no durability. The write was not
            // merely redundant, it was three separate costs -
            // GetSnapshotByteSizeAsync also gates on HasUsableSnapshot and so
            // reports the persisted bytes as 0, understating real storage
            // consumption, and ClearAsync gates on HasCapturedPrefix and so
            // short-circuits, leaving the row in the provider permanently
            // unreclaimable even under an explicit clear.
            //
            // Nor is the remedy to widen the load gate. A blob whose coverage
            // is negative on every partition authorises skipping no WAL, so a
            // leaf rehydrating from it must still replay each partition from
            // offset 0: it would buy a cold-path blob read - the very read that
            // exhausts the heap on a large leaf in issue #2364 - for zero saved
            // replay, while weakening the fail-closed gate the no-loss
            // invariant of issue #1535 rests on. WAL replay already covers this
            // leaf completely and remains the correct recovery path until it
            // checkpoints something.
            //
            // What survives the decline is the SIGNAL, which is what issue
            // #2692 actually needed: this population is now counted under its
            // own reason instead of being buried in a successful-looking
            // capture, so "leaf holds rows it cannot yet claim coverage for" is
            // legible to an operator reading snapshot coverage.
            //
            // The override is the one exception, and it is DEFENSIVE rather
            // than live - stated precisely, because the comment this fix
            // replaced overstated exactly this kind of claim, and repeating
            // that here would be the same defect in a new place.
            //
            // The cold-replay banking path (issue #2280) supplies its own
            // claim, the re-read frontier, and it cannot in fact reach this
            // branch. TryBankColdReplayProgressAsync returns early unless
            // _cacheRebuiltFromWalStartThisActivation is set, and the replay
            // sets that flag only for a partition whose PERSISTED checkpoint is
            // already greater than zero. A partition with a persisted
            // checkpoint above zero is proven checkpointed, and checkpoints are
            // monotonic within an activation, so whenever an override is
            // supplied at least one partition reports checkpointed and the
            // enclosing branch is not entered. A leaf that starts at the
            // sentinel is not on that arm at all: its replay advances the
            // checkpoint through TryFlushRecoveredCeilingAsync before anything
            // captures, so it too arrives here checkpointed.
            //
            // Gate on the claim regardless. The property that decides whether
            // the blob can ever be read back is the claim it carries, not the
            // branch that produced it, and those coincide today only because of
            // the reachability argument above - which is one refactor away from
            // being false. Written as the branch, a future override-supplying
            // caller would lose its capture silently. The perturbation study for
            // this change measures the clause by forcing the branch to be
            // entered unconditionally: with the clause the banking captures
            // survive, without it they are declined.
            if (!SuppliedCoverageClaimsAnyPartition(coverageOverride))
            {
                ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNoCoverageClaim);
                return;
            }
        }

        // Single-flight guard. A second capture invocation that arrives
        // while a previous SaveAsync is still in flight is dropped on
        // the floor: the in-flight capture will land soon and any
        // subsequent advisory (activation re-entry or the periodic
        // recheck) will re-evaluate. This prevents an unbounded queue
        // of capture awaits when the snapshot storage provider is
        // slow. Recheck rescue ownership after the options await too, so a
        // normal capture cannot supply the acknowledgement for a rescue.
        if (_snapshotCaptureInFlight || (_warmRescueInFlight && coverageOverride is null))
        {
            ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineAlreadyInFlight);
            return;
        }

        // The leaf is being removed and its snapshot storage deleted (issue
        // #4383). Checked in the same synchronous step that claims the slot, so a
        // capture cannot slip in between the check and ClearGrainStateAsync's
        // wait for in-flight captures. Counted as the no-tree decline: the tree
        // id is cleared in the same operation, and a capture arriving later
        // reaches that gate instead.
        if (_snapshotStorageRetired)
        {
            ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNoTreeId);
            return;
        }

        _snapshotCaptureInFlight = true;
        _snapshotCaptureDrained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // Attempt boundary. Everything above this line is a DECLINE (no tree,
        // nothing checkpointed and no live data, or a capture already in
        // flight); everything below is a genuine attempt that will either land
        // a blob or throw. Counting and timing from here - rather than from
        // method entry - is what makes both instruments readable: the gates
        // return in microseconds and are taken far more often than a capture
        // runs, so timing them would let near-zero no-ops dominate the sample
        // count and report "captures are fast" precisely when none happen.
        var captureStartedAt = Stopwatch.GetTimestamp();
        var captureSucceeded = false;
        // Cross-leaf capture depth (issue #2696). The single-flight bool above
        // is per activation, so it is blind to how many OTHER leaves on this
        // silo are capturing against the one shared snapshot storage provider at
        // the same instant - which is the fan-out the issue is about. Entered
        // here rather than at method entry for the same reason the timer is: a
        // decline is not a capture and must not contribute depth.
        //
        // Nothing may be placed between this call and the `try`. The matching
        // release lives in the finally below, so a throw in between would leak
        // depth permanently and ratchet the peak on a capture that is no longer
        // running.
        var captureConcurrency = SnapshotCaptureConcurrency.Enter(out var capturesAlreadyInFlight);
        try
        {
            ObserveSnapshotCaptureConcurrency(capturesAlreadyInFlight);

            // Divide an oversized leaf BEFORE materialising its payload, on
            // EVERY route into capture rather than on one of them.
            //
            // This used to live in TryRepairZeroCoverageAsync, which is one of
            // seven callers of this method and is BEHIND a predicate
            // (HasCheckpointedPartitionWithoutCoverage) that a tree with no
            // proven-checkpointed partition never satisfies. On such a tree no
            // leaf was ever divided on the byte bound at all, and the remaining
            // six routes - the grain seam, the activation advisory, the
            // coverage-deficit escape, the cadence recheck, the deactivation
            // hook, and cold-replay banking - each reached the capture below
            // with no size guard whatsoever and threw OutOfMemoryException
            // trying to allocate the payload contiguously (issue #2733).
            //
            // Ordering made it worse than the predicate alone: the activation
            // advisory runs at Step 1.5 and the coverage-deficit escape above
            // the repair call in MaybeRunPeriodicSnapshotRecheckAsync, so even
            // on a tree where the predicate DOES hold, an earlier driver
            // reached the unguarded capture first. Guarding any single driver
            // would leave the other six open; this method is the one seam they
            // all pass through, so the guard belongs here and only here.
            //
            // Placed INSIDE the single-flight window deliberately, and this is
            // stricter than the call site it replaces, which split before the
            // flag was set. With _snapshotCaptureInFlight already true, every
            // route that could re-enter capture during the split's PersistAsync
            // declines on its own guard: this method's single-flight check,
            // TryRepairZeroCoverageAsync's first conjunct, and the
            // coverage-deficit escape's !_snapshotCaptureInFlight.
            //
            // It is inside the try so that a throwing split still clears the
            // in-flight flag through the finally; captureStartedAt is re-stamped
            // afterwards so the duration histogram keeps measuring the capture
            // proper, while a split that throws is still timed.
            //
            // Two routes are deliberately EXCLUDED, and neither exclusion
            // weakens the self-healing property this guard exists for.
            //
            // A non-null coverageOverride fixes a caller-proven claim.
            // TryBankColdReplayProgressAsync runs from the OperationCanceledException handler of
            // ReplayWalSinceCheckpointAsync - inside a FAILING activation, on
            // its way to rethrowing. Its claim is a per-partition cold re-read
            // frontier for rows a split would divide across two leaves, and the
            // sibling would inherit the rows without inheriting the claim. That
            // path exists to bank what a cancelled replay already absorbed, so
            // doing structural work there is against its whole intent. Warm
            // stale-cache rescue likewise cannot divide its proven rows, and
            // already owns the topology gate through persistence.
            //
            // An already-cancelled token means a deactivating leaf (issue
            // #1965). Starting a multi-persist division that cannot finish
            // before the deadline would leave a half-migrated split behind; the
            // next activation re-enters this seam and divides then.
            // It also has a broken-off division go on, and that can throw.
            if (_rowsMayBeAway)
            {
                _snapshotOwed = true;
                HaveDivisionGoOn();
            }

            var hasDivided = false;
            if (coverageOverride is null && !_comparesItsEnd && !cancellationToken.IsCancellationRequested)
            {
                hasDivided = await TrySplitForByteOverflowAsync(resolved.MaxLeafKeys, resolved.MaxLeafBytes);
            }

            await StoreReplayWorkBeforeCaptureAsync();
            if (HasManyUnstoredWitnesses)
                await FlushTerminalWitnessAsync();

            captureStartedAt = Stopwatch.GetTimestamp();

            // A projection rebuild or a clear discards this activation's rows, so what is
            // left in the cache proves nothing about the log (issue #6961). A starvation
            // drive that overlaps a rebuild replays only the records a trimmed log still
            // serves and reaches its head, so a capture here would claim full coverage and
            // replace the stored snapshot that held the rest. Tested after the last await
            // before the rows are copied; the next activation captures as usual.
            // Nor while a division has rows away (issue #7047). The timer makes up for that one.
            _snapshotOwed |= _rowsMayBeAway;
            if (_replayBarrierRetired || _openingGivenUp || _rowsMayBeAway)
            {
                ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNoCoverageClaim);
                return;
            }

            // Nor, for a while, what was changed beside an open batch (issue #7182). A division does not wait for that.
            var keepsChanges = KeepsChangesBesideOpenBatch();
            if (keepsChanges && !hasDivided && MayWaitWithSnapshot())
            {
                ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNoCoverageClaim);
                return;
            }

            if (_warmRescueInFlight && CheckWarmRescue(partitionCount, captureOwned: true) is { } rescueDecline)
            {
                DeclineWarmRescue(rescueDecline);
                return;
            }

            // Single-threaded copy of the cache rows under the grain
            // turn. EnumerateRows yields the SortedDictionary's
            // key-ordered KeyValuePair sequence; the resulting buffer is
            // a self-contained value snapshot that survives subsequent
            // foreground mutations on this activation.
            //
            // The buffer is rented rather than allocated: it exists only to
            // hand an ordered span to the encoder, so it must not outlive the
            // capture. Draining the cache before reading Count keeps the two
            // consistent (EnumerateRows materialises any deferred rows first).
            // The coverage claim is formed in the SAME turn as the row copy below,
            // with no await between them, so it can never claim an offset applied
            // after the rows were copied (issue #4451): the replay runs
            // concurrently with capture since #2871, and the staged-segment
            // writes further down await.
            var perPartitionOffsets = coverageOverride
                ?? (_cacheUnanchored
                    ? BuildUnanchoredCoverage(partitionCount)
                    : BuildCheckpointCoverage(partitionCount, checkpoint));
            if (!WithdrawClaimsBelowOldestRecord(perPartitionOffsets))
            {
                ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNoCoverageClaim);
                return;
            }

            // The recorded replay work these rows do and do not hold, read in this same
            // turn for the same reason (issue #6964).
            HoldClaimBelowUnstoredReplayWork(perPartitionOffsets);
            var unappliedRecords = CollectUnappliedReplayRecords(perPartitionOffsets);
            var deletesUnderRows = CaptureDeletesForSnapshot();
            var rowsOfOtherShards = CaptureRowsOfOtherShards();
            var copiesUnderRows = CaptureCopiesUnderRows();
            var unplacedChanges = CaptureUnplacedChanges();
            var rowsBelowOpenDeletes = CaptureRowsBelowOpenDeletes();
            var carriedPreparesUpTo = CaptureCarriedPreparesUpTo();
            var batchesOpenElsewhere = CaptureBatchesOpenElsewhere();
            var settledAtBirth = _settledAtBirth;
            var stampsOfBatches = StampsOf(batchesOpenElsewhere);
            var settledChanges = CaptureSettledChanges(perPartitionOffsets);
            var settledInRows = CaptureSettledChangesInRows(perPartitionOffsets);
            var witnesses = CaptureUnstoredWitnesses();
            var witnessesHeldBack = _witnessesHeldBack?.Keys.ToArray();
            var leafClock = state.State.Clock;
            var deletesUnknownUpTo = _deletesUnknownUpTo;
            var replayWorkHeld = _replayWorkAwaitingSnapshot?.ToArray();
            var handOnsHeld = _handOns;
            var offeredBefore = OfferSnapshotCoverage(perPartitionOffsets);
            var cacheRows = Cache.EnumerateRows();
            var rowCount = Cache.Count;
            var rowsPastTheEnd = RowsPastTheEndToStore();
            var buffer = ArrayPool<LeafSnapshotRow>.Shared.Rent(rowCount + rowsPastTheEnd.Count);
            IReadOnlyList<LeafSnapshotRow> legacyRows = Array.Empty<LeafSnapshotRow>();
            byte[]? encodedRows = null;
            var snapshotGrain = grainFactory.GetGrain<ILeafSnapshotStorageGrain>(
                context.GrainId.GetGuidKey());
            var stagedSegmentCount = 0;
            long largestStagedFrameBytes = 0;
            // Hoisted so the finally below can clear exactly the rows written.
            var written = 0;
            try
            {
                foreach (var kv in cacheRows)
                {
                    if (written == rowCount)
                    {
                        break;
                    }

                    buffer[written++] = new LeafSnapshotRow(kv.Key, kv.Value, Cache.GetMergeMode(kv.Key));
                    if (kv.Value.Timestamp > leafClock)
                        leafClock = kv.Value.Timestamp;
                }

                foreach (var row in rowsPastTheEnd)
                    buffer[written++] = row;

                if (resolved.LeafSnapshotBinaryEncodingEnabled)
                {
                    // Plan BEFORE encoding. Capture used to encode every row
                    // into one contiguous frame and hand that to the storage
                    // grain, which only then split it - so the segmentation
                    // that bounds the row write and the hydration read left the
                    // capture peak exactly where it was, at the full size of
                    // the leaf. A leaf large enough to need segmenting is
                    // precisely the leaf whose whole-frame allocation fails, so
                    // the bound has to be applied here, before any encoding.
                    //
                    // The trigger costs nothing. Cache.StateBytes is the
                    // incrementally-maintained SUM(utf8(key) + value.Length)
                    // the cache already keeps for the storage-usage aggregator,
                    // and that is exactly the quantity LeafSnapshotSegmentPlan
                    // charges per row, so adding the same per-row overhead
                    // allowance reproduces the planner's own total in O(1) with
                    // no second walk and no per-row re-measure. The common
                    // small-leaf capture therefore pays one comparison.
                    var window = LeafSnapshotSegmentPlan.Window(resolved.LeafSnapshotSegmentBytes);
                    var plannedCost = Cache.StateBytes + _bytesPastTheEnd + ((long)written * LeafSnapshotSegmentPlan.PerRowOverheadBytes);

                    if (written > 0 && plannedCost > window)
                    {
                        // Open the run explicitly. The staging cursor lives on
                        // the storage grain's activation and is only cleared by
                        // a commit, so a capture that failed part-way (the
                        // storage fault or timeout counted as outcome="failed")
                        // leaves it mid-run. Staging straight into that would
                        // append this snapshot to the abandoned one and commit a
                        // manifest whose leading segments are stale rows.
                        await snapshotGrain.BeginStagedSnapshotAsync(cancellationToken);

                        var budget = LeafSnapshotSegmentPlan.Budget(window);
                        var start = 0;
                        var runLength = 0;
                        long runCost = 0;

                        for (var i = 0; i < written; i++)
                        {
                            var rowCost = LeafSnapshotSegmentPlan.RowCost(in buffer[i]);
                            if (LeafSnapshotSegmentPlan.MustCloseRun(runLength, runCost, rowCost, budget))
                            {
                                // Deliberately not a local function: capturing
                                // buffer and the running counters would allocate
                                // a display class per capture and an async state
                                // machine box per segment, on a path whose whole
                                // purpose is to hold allocation down. The span is
                                // consumed by the synchronous encode before the
                                // await, so it never lives across a suspension.
                                var frame = LeafSnapshotCodec.Encode(
                                    new ReadOnlySpan<LeafSnapshotRow>(buffer, start, runLength));
                                stagedSegmentCount++;
                                largestStagedFrameBytes = Math.Max(largestStagedFrameBytes, frame.LongLength);
                                ThrowIfStagedRunRestarted(
                                    await snapshotGrain.StageSnapshotSegmentAsync(frame, runLength, cancellationToken), stagedSegmentCount - 1);

                                start = i;
                                runLength = 0;
                                runCost = 0;
                            }

                            runLength++;
                            runCost += rowCost;
                        }

                        var tail = LeafSnapshotCodec.Encode(
                            new ReadOnlySpan<LeafSnapshotRow>(buffer, start, runLength));
                        stagedSegmentCount++;
                        largestStagedFrameBytes = Math.Max(largestStagedFrameBytes, tail.LongLength);
                        ThrowIfStagedRunRestarted(
                            await snapshotGrain.StageSnapshotSegmentAsync(tail, runLength, cancellationToken), stagedSegmentCount - 1);
                    }
                    else
                    {
                        // Compact binary frame: one allocation, raw value bytes, no
                        // per-row serializer envelope. A blob captured this way
                        // leaves the legacy Rows slot empty, which is how the lazy
                        // rewrite happens - the next natural capture of a leaf
                        // whose durable blob is still legacy simply persists the
                        // frame instead, with no migration pass anywhere.
                        //
                        // Reached only when the whole leaf fits inside one
                        // segment window, so "one allocation" is now a bounded
                        // claim rather than an unbounded one.
                        encodedRows = LeafSnapshotCodec.Encode(
                            new ReadOnlySpan<LeafSnapshotRow>(buffer, 0, written));
                    }
                }
                else
                {
                    var copy = new LeafSnapshotRow[written];
                    new ReadOnlySpan<LeafSnapshotRow>(buffer, 0, written).CopyTo(copy);
                    legacyRows = copy;
                }
            }
            finally
            {
                // Rows hold references (key strings, value arrays); clear on
                // return so a pooled buffer cannot pin a released snapshot.
                // Only the rows this capture wrote are cleared - clearArray:
                // true would memset the whole rental, which Rent rounds up to a
                // power of two above the leaf's entry count.
                buffer.AsSpan(0, written).Clear();
                ArrayPool<LeafSnapshotRow>.Shared.Return(buffer);
            }

            // Per-partition coverage. Under the default WalPartitions = 8
            // the scalar SnapshotOffset only describes partition 0, but the
            // snapshot rows are the full entry cache and therefore cover the
            // checkpointed prefix of EVERY partition. Stamp each partition's
            // current checkpoint so the coverage-gated trim floor can
            // authorise trimming each partition's prefix independently. Slot
            // 0 mirrors the scalar SnapshotOffset for wire-compat.
            //
            // The claim is about ROWS, not about the checkpoint scalar: it
            // asserts "the rows in this blob cover [0, offset] for partition
            // p". Stamping the checkpoint is an honest way to say that on a
            // WARM capture, where the cache holds every checkpointed apply. It
            // is NOT honest mid-COLD-rebuild, where the checkpoint still sits
            // at its persisted value while the cache holds only what has been
            // re-read so far - which is why the cold-progress banking path
            // supplies the re-read frontier here instead (issue #2280), and why
            // an un-overridden capture taken while the cache is unanchored stamps
            // BuildUnanchoredCoverage rather than the checkpoint (issue #4451).
            var scalarOffset = perPartitionOffsets.Length > 0 ? perPartitionOffsets[0] : checkpoint;

            var blob = new LeafSnapshotBlob
            {
                SnapshotOffset = LeafSnapshotBlob.NormalizeScalarOffset(scalarOffset),
                Rows = legacyRows,
                EncodedRows = encodedRows,
                CapturedAtTicks = DateTime.UtcNow.Ticks,
                // Snapshot row footprint matches the leaf-state byte formula
                // by construction (the snapshot is a copy of the cache), so
                // use the cache's incrementally-maintained running total
                // rather than re-walking every row at capture time.
                SnapshotBytes = Cache.StateBytes + _bytesPastTheEnd,
                SnapshotOffsetsByPartition = perPartitionOffsets,
                UnappliedReplayRecords = unappliedRecords,
                DeletesUnderRows = deletesUnderRows,
                DeletesUnknownUpTo = deletesUnknownUpTo,
                RowsOfOtherShards = rowsOfOtherShards,
                CopiesUnderRows = copiesUnderRows,
                UnplacedChanges = unplacedChanges,
                CarriedPreparesUpTo = carriedPreparesUpTo,
                BatchesOpenElsewhere = batchesOpenElsewhere,
                SettledAtBirth = settledAtBirth,
                StampsOfBatchesOpenElsewhere = stampsOfBatches,
                SettledChangesOfDeletedKeys = settledChanges,
                SettledChangesInRows = settledInRows,
                UnstoredWitnesses = witnesses,
                RowsBelowOpenDeletes = rowsBelowOpenDeletes,
                LeafClock = leafClock,
            };

            // Record what the store KEPT, never what this capture offered it
            // (issue #3421). The store keeps coverage monotone and so declines
            // an offer it cannot merge safely - a segmented stored snapshot, a
            // stored key this capture omits, a regressing staged manifest, or an
            // unreadable payload - and keeps its existing snapshot verbatim.
            // Treating that as a save advanced the in-memory durable coverage
            // past anything durable, and the next pin flush licensed the WAL GC
            // to trim the only copy of the prefix in between.
            bool kept;
            if (stagedSegmentCount > 0)
            {
                kept = await snapshotGrain.CommitStagedSnapshotAsync(blob, cancellationToken);
            }
            else
            {
                var saveStarted = AwaitDiagnostics.Enabled ? Stopwatch.GetTimestamp() : 0L;
                kept = await snapshotGrain.SaveAsync(blob, cancellationToken)
                    == LeafSnapshotSaveOutcome.Kept;
                if (saveStarted != 0L)
                {
                    // #6166: snapshot saves, against the drives and seeds that make them.
                    AwaitDiagnostics.Count("leaf.snapshot.save");
                    AwaitDiagnostics.Add("leaf.snapshot.save.ms", (long)Stopwatch.GetElapsedTime(saveStarted).TotalMilliseconds);
                    AwaitDiagnostics.Add("leaf.snapshot.save.rows", Cache.Count);
                }
            }

            if (!kept)
            {
                // The durable snapshot did not change, so neither may anything
                // derived from it: the byte footprint and the load hint still
                // describe the stored snapshot, and the durable coverage stays
                // where it was. The attempt itself completed - the store
                // answered - so it is still reported as a completed capture;
                // what it did not do is advance durability, which surfaces as
                // the pin not moving rather than as a storage failure.
                LogSnapshotCaptureDeclinedByStore(stagedSegmentCount > 0);
                WithdrawSnapshotOffer(offeredBefore);
                captureSucceeded = true;
                return;
            }

            _lastCapturedSnapshotBytes = blob.SnapshotBytes;

            // Bank the wire size this leaf will have to read back (issue #2765),
            // so the next activation's admission claim is sized from what was
            // actually written rather than from a generic bound. This is the
            // cheapest possible place to learn it: the capture path is already
            // about to persist state, so the hint rides a write that was
            // happening anyway.
            // For a staged capture the largest contiguous read a hydration will
            // demand is the largest segment frame, not the whole snapshot -
            // banking the latter would size the admission claim from a
            // allocation that segmentation guarantees never happens.
            var capturedLoadBytes = stagedSegmentCount > 0
                ? largestStagedFrameBytes
                : MeasureSnapshotLoadBytes(blob);
            if (capturedLoadBytes > 0)
            {
                state.State.SnapshotLoadHintBytes = capturedLoadBytes;
            }
            // The store kept this blob, so the checkpointed prefix it covers
            // is recoverable independently of the WAL. Advance the coverage
            // view; the NEXT durable-pin flush will then authorise trimming
            // up to min(checkpoint, coveredOffset) per partition. Advancing
            // coverage only AFTER the store confirms it KEPT the blob keeps the
            // pin conservative: it can never license a trim ahead of durable
            // coverage. The revision bump below is what the checkpoint-persist
            // tail reads to republish the pin after a capture landed, since its
            // cursor report ran before this capture (issue #3599).
            RecordDurableSnapshotCoverage(blob);
            ReleaseReplayWorkHeldBySnapshot(replayWorkHeld);
            LetWitnessesBeStored(witnessesHeldBack);
            _handOnsStored = Math.Max(_handOnsStored, handOnsHeld);
            _snapshotKeptRevision++;
            state.State.SettledChangesAtBirth = null;
            _snapshotOwed = false;
            EndSnapshotWait(hadReason: keepsChanges);
            captureSucceeded = true;
            if (_storeKeepsUnappliedReplayRecords != true
                && (unappliedRecords.Length > 0 || HasReplayWorkAwaitingSnapshot))
            {
                await LearnWhetherStoreKeepsUnappliedReplayRecordsAsync(snapshotGrain, cancellationToken);
            }
        }
        finally
        {
            _snapshotCaptureInFlight = false;
            Interlocked.Exchange(ref _snapshotCaptureDrained, null)?.TrySetResult();
            // Released unconditionally, including on the throwing paths. The
            // peak is a high-water mark and is never lowered by this; only the
            // live depth falls.
            captureConcurrency.Dispose();
            // Recorded in the finally so that the swallowed-exception paths are
            // counted too. That is the whole point of issue #2696: the advisory
            // handler catches every exception and only logs, so before this a
            // deployment in which every capture failed exported nothing at all
            // - not a spike, not a zero - and was indistinguishable from one
            // that had never attempted a capture.
            ObserveSnapshotCaptureAttempt(captureSucceeded, cancellationToken, captureStartedAt);
        }
    }

    /// <summary>
    /// Gives a staged capture up when the store stored a segment at another index than the one
    /// this leaf sent (issue #7000). The store counts a run in memory only, so an activation that
    /// replaced it part-way starts again at zero. A commit would then publish the rest of the
    /// rows as the whole snapshot, under the full coverage, and retire the previous one.
    /// </summary>
    private void ThrowIfStagedRunRestarted(int storedAt, int sent)
    {
        if (storedAt != sent)
        {
            throw new InvalidOperationException(
                $"The snapshot store of leaf '{context.GrainId}' stored segment {sent} of a capture at index {storedAt}: "
                + "its activation was replaced part-way and no longer has the segments before it. The capture is given up; the next one starts again.");
        }
    }

    // Set once the first store-declined capture of this activation has been
    // logged, so a leaf whose every capture is declined reports it once rather
    // than on every checkpoint flush.
    private bool _storeDeclinedCaptureReported;

    /// <summary>
    /// Reports that the snapshot store declined this capture and kept its
    /// existing snapshot, so durable coverage did not advance (issue #3421).
    /// Logged once per activation: a leaf in this state keeps being declined
    /// until its offer becomes mergeable, and the durable pin not moving is the
    /// persistent signal, not a per-capture event.
    /// </summary>
    private void LogSnapshotCaptureDeclinedByStore(bool staged)
    {
        if (_storeDeclinedCaptureReported)
        {
            return;
        }

        _storeDeclinedCaptureReported = true;
        ResolveLogger()?.LogWarning(
            "Leaf {GrainId} on tree {TreeId}: the snapshot store declined a {CaptureKind} capture and kept its "
            + "existing snapshot, so durable snapshot coverage was not advanced and the durable pin stays put "
            + "(issue #3421). Further declines in this activation are not logged.",
            context.GrainId,
            state.State.TreeId,
            staged ? "staged" : "inline");
    }

    /// <summary>
    /// Records one leaf-snapshot capture attempt on
    /// <see cref="LatticeMetrics.LeafSnapshotCaptures"/> and its wall-clock
    /// duration on <see cref="LatticeMetrics.LeafSnapshotCaptureDuration"/>,
    /// tagged by tree and outcome (issue #2696). Observation only: the caller's
    /// control flow, and the exception it is propagating if any, are unchanged.
    /// <para>
    /// Called from the <c>finally</c> of the capture's single-flight block, so
    /// it runs on the success path and on every throwing path alike. It must
    /// therefore not throw: a metrics write that faulted here would replace the
    /// capture's real exception with an observation defect. Both instrument
    /// writes are allocation-light tag writes against a bounded tag set and
    /// neither allocates per-leaf series - the tree is the finest label, which
    /// keeps this family at trees x outcomes rather than at leaf cardinality.
    /// </para>
    /// <para>
    /// A cancelled token is reported as <c>abandoned</c> rather than
    /// <c>failed</c>, mirroring the predicate the advisory handler already uses
    /// to swallow deactivation cancellations silently, so a fleet-wide
    /// shutdown does not read as a storage-provider outage.
    /// </para>
    /// </summary>
    private void ObserveSnapshotCaptureAttempt(
        bool succeeded,
        CancellationToken cancellationToken,
        long startedAtTimestamp)
    {
        var treeId = state.State.TreeId;
        if (treeId is not { Length: > 0 })
        {
            return;
        }

        var outcome = succeeded
            ? LatticeMetrics.SnapshotCaptureSucceeded
            : cancellationToken.IsCancellationRequested
                ? LatticeMetrics.SnapshotCaptureAbandoned
                : LatticeMetrics.SnapshotCaptureFailed;

        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId);
        var tenantTag = LatticeTenantLabel.ForTree(treeId);

        LatticeMetrics.LeafSnapshotCaptures.Add(1, treeTag, outcome, tenantTag);
        LatticeMetrics.LeafSnapshotCaptureDuration.Record(
            Stopwatch.GetElapsedTime(startedAtTimestamp).TotalMilliseconds,
            treeTag,
            outcome,
            tenantTag);
    }

    /// <summary>
    /// Records whether this capture crossed the attempt boundary alone or into
    /// company, given the number of captures <paramref name="alreadyInFlight"/>
    /// elsewhere on this silo at the moment it entered.
    /// <para>
    /// The counter is added to on <b>every</b> attempt - by one when the capture
    /// entered into company and by zero when it entered alone. The zero-add is
    /// the point, not an inefficiency: it creates the series for every tree that
    /// has ever captured, so a tree reporting zero has been measured and found
    /// not to contend, rather than merely never having been reached. Dropping
    /// the zero-add would make those two states identical at the scrape, which
    /// is the ambiguity this whole family of instruments exists to remove.
    /// </para>
    /// </summary>
    private void ObserveSnapshotCaptureConcurrency(int alreadyInFlight)
    {
        var treeId = state.State.TreeId;
        if (treeId is not { Length: > 0 })
        {
            return;
        }

        LatticeMetrics.LeafSnapshotCaptureConcurrentEntries.Add(
            alreadyInFlight > 0 ? 1 : 0,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            LatticeTenantLabel.ForTree(treeId));
    }

    /// <summary>
    /// Records a capture invocation that declined before the attempt boundary.
    /// <para>
    /// Declines are counted on their own instrument rather than as a fourth
    /// value of the attempt counter's outcome tag, so that the attempt counter
    /// and the duration histogram keep sharing a population exactly. A decline
    /// is never timed, so folding it into the attempt counter would make the
    /// two families silently differ.
    /// </para>
    /// <para>
    /// A <c>no_tree_id</c> decline carries no <c>tree</c> tag - there is no tree
    /// identity to report - but it still carries the derived <c>tenant</c>
    /// dimension, which <see cref="LatticeTenantLabel.ForTree(string?)"/>
    /// resolves to the platform sentinel for a null id. Emitting it with no
    /// tenant dimension at all would make it invisible to every tenant-scoped
    /// query, so an operator could not tell an unattributable measurement from
    /// a missed one - which is the same ambiguity this instrument exists to
    /// remove, reintroduced one dimension over. The uniform dimension also
    /// keeps every site on this instrument under one attribution rule, so its
    /// series never splits across two.
    /// </para>
    /// </summary>
    private void ObserveSnapshotCaptureDecline(KeyValuePair<string, object?> reason)
    {
        // Normalise an empty id to null so it resolves to the platform sentinel
        // rather than being adopted by the default tenant, matching the guard below.
        var treeId = state.State.TreeId is { Length: > 0 } id ? id : null;
        var tenantTag = LatticeTenantLabel.ForTree(treeId);

        if (treeId is null)
        {
            LatticeMetrics.LeafSnapshotCaptureDeclines.Add(1, reason, tenantTag);
            return;
        }

        LatticeMetrics.LeafSnapshotCaptureDeclines.Add(
            1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            reason,
            tenantTag);
    }

    /// <summary>
    /// Records a capture DRIVER declining to drive a capture, on
    /// <see cref="LatticeMetrics.LeafSnapshotDriverDeclines"/> (issue #3185).
    /// Mirrors <see cref="ObserveSnapshotCaptureDecline"/>, including its
    /// null-tree normalisation, but writes to the driver instrument so the
    /// capture-decline counter stays exactly co-populated with the capture
    /// attempt and duration instruments.
    /// </summary>
    private void ObserveDriverDecline(KeyValuePair<string, object?> reason)
    {
        var treeId = state.State.TreeId is { Length: > 0 } id ? id : null;
        var tenantTag = LatticeTenantLabel.ForTree(treeId);

        if (treeId is null)
        {
            LatticeMetrics.LeafSnapshotDriverDeclines.Add(1, reason, tenantTag);
            return;
        }

        LatticeMetrics.LeafSnapshotDriverDeclines.Add(
            1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            reason,
            tenantTag);
    }

    /// <summary>
    /// Classifies a graceful-deactivation capture declined by the #1535 no-loss
    /// gate, splitting the harmless case from the one that mints a frozen
    /// floor-holding pin (issue #3185).
    /// <para>
    /// The three arms partition every decline exhaustively:
    /// <see cref="LatticeMetrics.DriverDeclineDeactivateCoverageStale"/> when
    /// some partition's checkpoint has outrun its durable coverage (the pin this
    /// leaf leaves behind is frozen below that checkpoint),
    /// <see cref="LatticeMetrics.DriverDeclineDeactivateCoverageCurrent"/> when
    /// coverage is already current everywhere and the decline costs nothing, and
    /// <see cref="LatticeMetrics.DriverDeclineDeactivateUnclassified"/> when the
    /// classification itself failed. The third arm is why a zero on the stale arm
    /// is readable as "nothing was minted" rather than "nothing was looked at".
    /// </para>
    /// <para>
    /// The coverage width is <see cref="ResolveCoveragePartitionCount"/> rather
    /// than the configured partition count, matching
    /// <see cref="CaptureSnapshotCoreAsync"/>, so a partition the WAL GC's pin
    /// detector can see is one this classification can see too (issue #3157).
    /// Measuring over a narrower range than the detector would under-report
    /// exactly the partitions most likely to hold a floor.
    /// </para>
    /// <para>
    /// Never throws. The decline path previously did no work at all, so any fault
    /// introduced here would be a NEW way for deactivation to fail; an instrument
    /// must not buy a measurement with a liveness risk it did not previously
    /// carry.
    /// </para>
    /// </summary>
    private async Task ObserveDeactivateCaptureDeclineAsync()
    {
        try
        {
            var resolved = await GetOptionsAsync();
            var coverageWidth = ResolveCoveragePartitionCount(Math.Max(1, resolved.WalPartitions));
            for (var p = 0; p < coverageWidth; p++)
            {
                if (GetCurrentCheckpointForPartition(p) > DurableSnapshotCoverageForPartition(p))
                {
                    ObserveDriverDecline(LatticeMetrics.DriverDeclineDeactivateCoverageStale);
                    return;
                }
            }

            ObserveDriverDecline(LatticeMetrics.DriverDeclineDeactivateCoverageCurrent);
        }
        catch (Exception)
        {
            try
            {
                ObserveDriverDecline(LatticeMetrics.DriverDeclineDeactivateUnclassified);
            }
            catch (Exception)
            {
                // Observability must never fail a deactivation.
            }
        }
    }

    /// <summary>
    /// Activation-side advisory handler. Wraps
    /// <see cref="CaptureSnapshotAsync"/> in a best-effort try/catch so
    /// a transient snapshot-storage failure does not block the leaf
    /// coming online. The next periodic recheck (or the next
    /// reactivation's advisory) re-attempts the capture.
    /// <para>
    /// A cancellation raised by the caller's token is <b>not</b> a failure
    /// and is swallowed without logging: the graceful-deactivation caller
    /// (issue #1965) passes Orleans' deactivation token, and thousands of
    /// leaves going idle together would otherwise turn one log flood into
    /// another. Coverage is only ever advanced after a confirmed save, so an
    /// abandoned capture leaves the pin conservative and the WAL retained.
    /// </para>
    /// </summary>
    private async Task TryCaptureSnapshotForAdvisoryAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            await CaptureSnapshotCoreAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Deliberate abandonment on a deactivation deadline; see above.
        }
        catch (Exception ex)
        {
            var logger = context.ActivationServices?
                .GetService<ILoggerFactory>()?
                .CreateLogger<BPlusLeafGrain>();
            logger?.LogWarning(
                ex,
                "Proactive snapshot capture for leaf {GrainId} failed; will retry on next periodic recheck or reactivation.",
                context.GrainId);
        }
    }

    /// <summary>
    /// Periodic snapshot-recheck hook, called by
    /// <see cref="FlushPendingCheckpointAsync"/> after every successful
    /// checkpoint persist. Increments the per-activation persist
    /// counter; when the counter reaches
    /// <see cref="LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints"/>
    /// it resets, re-classifies the leaf's WAL gap, and (on
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.FallOffLogDecision.SnapshotPending"/>) drives a
    /// capture. Returns synchronously when the option is <c>0</c>
    /// (disabled) or the threshold has not yet been reached.
    /// <para>
    /// The coverage-deficit escape (#2220) runs BEFORE that option is read,
    /// because it is activation-scoped rather than periodic and the option is
    /// documented to govern periodic capture only.
    /// </para>
    /// </summary>
    /// <param name="fromCheckpointPersist">Whether a checkpoint persist, which advances the cadence, is the caller.</param>
    /// <param name="cancellationToken">Bounds the capture.</param>
    /// <param name="allowCoverageCapture">
    /// Whether the ordinary capture of a checkpoint ahead of coverage may run;
    /// <see langword="false"/> only for a stall drive inside its pin-publish interval
    /// (#6166). The coverage-deficit escape and the zero-coverage repair run either way.
    /// </param>
    private async Task MaybeRunPeriodicSnapshotRecheckAsync(
        bool fromCheckpointPersist,
        CancellationToken cancellationToken = default,
        bool allowCoverageCapture = true)
    {
        if (state.State.TreeId is null)
        {
            return;
        }

        var resolved = await GetOptionsAsync();

        // Coverage-deficit fast path (frozen-leaf livelock escape, #2220).
        // A leaf that rehydrated a snapshot sitting BEHIND its durable
        // checkpoint (the rehydrate lowered a partition - see
        // _snapshotCoverageDeficitAtActivation) must bank a fresh snapshot
        // covering the re-advanced checkpoint DURING this activation. The
        // cadence gate below cannot do it: it fires only after `threshold`
        // persists WITHIN ONE ACTIVATION, but _checkpointPersistCountSinceRecheck
        // resets every activation, and a leaf whose replay gap exceeds
        // MaxLeafReplayEntries is torn down after only a handful of persists -
        // so it never reaches the cadence, never captures, reloads the same
        // stale snapshot next activation and rolls the same partition back
        // forever while its WAL pin stays frozen and its WAL grows unbounded.
        // Capture once per activation, off the cadence, as soon as the tail
        // replay has re-advanced a partition past the coverage the stale
        // snapshot recorded - gated by the SAME no-loss precondition the
        // graceful-deactivation capture trusts (an activation-local forward
        // checkpoint commit attempt, or a full cold rebuild). That gate explains
        // why scanned-through progress does not require other leaves' entries
        // in this cache and how unresolved own work remains protected.
        // Coverage advances strictly (current
        // > the inherited snapshot offset), so even if teardown interrupts a
        // full replay each activation banks a STRICTLY higher snapshot: a
        // monotone escape that needs no single activation to finish the
        // 30k-entry replay (#2220 point 3).
        //
        // This escape deliberately sits ABOVE the cadence gate below.
        // LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints is documented
        // to govern the PERIODIC re-classification only: "Set to 0 to disable
        // the periodic re-classification entirely; only the once-per-activation
        // capture ... will fire. The activation-time capture itself is not
        // affected by this option." That is a contract, and this escape is
        // activation-scoped by construction - latched during rehydrate, gated on
        // THIS activation's no-loss precondition, one-shot per activation, and
        // explicitly off the cadence - so placing it behind the cadence gate
        // would make that documented sentence untrue. The consequence would also
        // be out of all proportion to a tuning knob: with the cadence set to 0 a
        // frozen leaf could NEVER escape, so its WAL pin would never lift and its
        // WAL would grow without bound - a disk-exhaustion failure mode reachable
        // by setting a cadence value.
        if (_snapshotCoverageDeficitAtActivation
            && !_snapshotCaptureInFlight
            && (_checkpointAdvancedThisActivation || _cacheRebuiltFromWalStartThisActivation))
        {
            var deficitPartitionCount = Math.Max(1, resolved.WalPartitions);
            var stillDeficit = false;
            for (var p = 0; p < deficitPartitionCount; p++)
            {
                if (GetCurrentCheckpointForPartition(p) > DurableSnapshotCoverageForPartition(p))
                {
                    stillDeficit = true;
                    break;
                }
            }

            if (stillDeficit)
            {
                // One-shot per activation. Clear BEFORE the capture so a
                // capture that itself fails cannot re-fire on every subsequent
                // persist this activation; the ordinary cadence path below, the
                // graceful-deactivation hook and the next reactivation remain
                // backstops, and monotone progress guarantees convergence.
                //
                // The caller's deadline is honoured here for the same reason
                // TryRepairZeroCoverageAsync honours it: this escape is now
                // reachable from the WAL GC reactivation drive, which passes
                // the activation token and holds a bounded starvation budget,
                // so a capture taken on this path must not outlive the drive
                // that started it. This is a no-op for the checkpoint-persist
                // caller, which passes no token, and it aligns the escape with
                // the two other captures this method can reach - previously it
                // was the only one that ignored a deadline.
                _snapshotCoverageDeficitAtActivation = false;
                await TryCaptureSnapshotForAdvisoryAsync(cancellationToken);
                return;
            }

            // Precondition met but coverage already caught up (the ordinary
            // cadence or another capture beat us): retire the latch and fall
            // through to normal cadence handling.
            _snapshotCoverageDeficitAtActivation = false;
        }

        // Zero-coverage repair (issue #2692), deliberately ABOVE the cadence
        // gate below and above the option read, for the same reason the
        // coverage-deficit escape above is: this is a retention OUTAGE and not a
        // tuning concern, and it must not be disableable by a tuning knob.
        //
        // A partition that is checkpointed but holds no durable snapshot
        // coverage resolves its durable pin to the Zero block value, and the WAL
        // GC abandons the cursor branch for the entire tree on the first such
        // pin - so ONE leaf in this state retains every other leaf's WAL without
        // bound. The cadence path below cannot be relied on to clear it. Its
        // counter (_checkpointPersistCountSinceRecheck) resets every activation,
        // so a leaf that persists fewer than `threshold` checkpoints per
        // activation never reaches it however long it lives; and with the option
        // set to 0 the path does not exist at all, which would make an
        // unbounded-disk failure mode reachable by a tuning value. Neither is an
        // acceptable dependency for the only thing standing between a tree and
        // unbounded WAL growth.
        //
        // This widens WHEN a blob is written and nothing else - it advances no
        // pin and lifts no block. The coverage stamp still comes from
        // BuildCheckpointCoverage, so a partition with no checkpoint still
        // records -1 and still retains its Zero block pin; see
        // HasCheckpointedPartitionWithoutCoverage for why both conjuncts of the
        // predicate are load-bearing, and CaptureSnapshotCoreAsync's live-data
        // fall-through for the population this one deliberately excludes.
        //
        // Termination is structural rather than scheduled: a capture stamps
        // coverage for every checkpointed partition, coverage is monotone-max,
        // so the predicate is false from then on and this path never fires again
        // for this leaf. The attempt budget therefore bounds only repeated
        // FAILURE, and its exhaustion is reported as its own state rather than
        // being absorbed silently.
        if (await TryRepairZeroCoverageAsync(Math.Max(1, resolved.WalPartitions), cancellationToken))
        {
            return;
        }

        if (!allowCoverageCapture)
        {
            // #6166: a stall drive inside its pin-publish interval. The capture would only
            // make bankable a pin the drive does not publish; the drive that next publishes
            // it, the coverage-lag full pass and deactivation each capture first.
            AwaitDiagnostics.Count("leaf.drive.capture-deferred");
            return;
        }

        var threshold = resolved.LeafSnapshotReClassifyEveryNCheckpoints;

        // The cadence gate is the PERSIST-DRIVEN driver, and only a persist may
        // advance it. A coverage-lag tick reaching this point is its own
        // cadence, so it neither reads the threshold nor touches the counter and
        // falls through to the debounce below.
        //
        // Gating the increment is not tidiness. _checkpointPersistCountSinceRecheck
        // is what gives LeafSnapshotReClassifyEveryNCheckpoints its documented
        // meaning - "every N checkpoint persists". Letting a timer tick feed it
        // would silently redefine the option as "every N persists OR ticks", so a
        // deployment that changed nothing would see its re-classification cadence
        // move. Same reasoning as the escapes above: a liveness bound must not
        // quietly rewrite a documented tuning contract.
        if (fromCheckpointPersist)
        {
            if (threshold <= 0)
            {
                // Periodic recheck disabled. The activation-scoped drivers - the
                // activation-time advisory and the coverage-deficit escape above -
                // plus the coverage-lag bound remain the proactive-capture drivers.
                return;
            }

            _checkpointPersistCountSinceRecheck++;
            if (_checkpointPersistCountSinceRecheck < threshold)
            {
                ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckCadenceNotReached);
                return;
            }
            _checkpointPersistCountSinceRecheck = 0;
        }

        if (_snapshotCaptureInFlight)
        {
            // A previous capture has not yet completed; skip this
            // recheck. The next post-threshold persist will retry.
            ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckCaptureInFlight);
            return;
        }

        // Per-partition "already covered" debounce. A capture is worth
        // running only when SOME partition's current checkpoint has advanced
        // beyond the offset a durable snapshot already covers for it. Gating
        // on partition 0's scalar checkpoint alone (the historical behaviour)
        // froze coverage whenever partition 0 idled while other partitions
        // took writes past the threshold: the busy partition's durable pin
        // stayed pinned at its stale covered offset (min(checkpoint, covered)
        // == covered) and its retained WAL grew unbounded. Compare each
        // partition's current checkpoint against its recorded durable coverage
        // so no partition can be starved of capture, and so a projection that
        // is already fully covered still short-circuits without a redundant
        // byte-identical blob write. Applied replay work the stored snapshot
        // lacks needs one too (issue #6964).
        var recheckPartitionCount = Math.Max(1, resolved.WalPartitions);
        var anyPartitionNeedsCapture = HasReplayWorkAwaitingSnapshot || HasHandOnToStore;
        for (var p = 0; p < recheckPartitionCount; p++)
        {
            if (GetCurrentCheckpointForPartition(p) > DurableSnapshotCoverageForPartition(p))
            {
                anyPartitionNeedsCapture = true;
                break;
            }
        }
        if (!anyPartitionNeedsCapture)
        {
            ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckCoverageCurrent);
            return;
        }

        // Unconditional cadence capture (issue: cold-restart residual
        // prefix loss). Historically this path re-ran the fall-off-log
        // classifier and captured ONLY when it raised the SnapshotPending
        // advisory. That gate is unsafe under the coverage-gated trim floor:
        // the durable pin now BLOCKS trimming a checkpointed prefix that no
        // snapshot covers, so the WAL tail stays low and the classifier's
        // proximity heuristic (tail near checkpoint) never fires - the block
        // would then be held forever and the WAL would grow unbounded,
        // reintroducing the #1489/#1490 growth class. Capturing on the fixed
        // checkpoint cadence instead guarantees every blocked prefix is
        // covered by a durable snapshot within at most
        // LeafSnapshotReClassifyEveryNCheckpoints checkpoints, after which
        // the pin advances to min(checkpoint, coveredOffset) and the WAL GC
        // trims the now-covered prefix. This is what keeps retention bounded
        // (invariant b) while the coverage gate keeps it lossless
        // (invariant a). The single-flight guard above and the SaveAsync
        // best-effort try/catch bound the cost of a slow snapshot store.
        //
        // The caller's token is threaded rather than dropped (issue #3185).
        // Both cancellable callers already intend it to reach here and neither
        // did: OnCoverageLagTimerTickAsync passes Orleans' deactivation token
        // and documents the capture it reaches as "strictly better contained"
        // than the post-persist one, and the starvation drive passes a budget
        // token whose whole purpose is to bound work done while the leaf holds
        // a replay permit. Dropping it left the capture unbounded on both, so
        // the drive could overrun StarvationDriveBudget inside a capture and be
        // graded abandoned for work that was in fact progressing. Abandoning is
        // safe because coverage advances only after a confirmed save, so a
        // cancelled capture leaves coverage where it was and the pin
        // conservative. The post-persist caller passes no token, so its
        // behaviour is unchanged.
        await TryCaptureSnapshotForAdvisoryAsync(cancellationToken);
    }

    /// <summary>
    /// Graceful-deactivation snapshot-capture hook (issue #1537), invoked
    /// from <c>OnDeactivateAsync</c> after the final checkpoint flush and
    /// immediately before the durable materialiser-pin flush.
    /// <para>
    /// The two standing proactive-capture drivers - the activation-time
    /// advisory (<see cref="_activationSnapshotPending"/>) and the periodic
    /// recheck (<see cref="MaybeRunPeriodicSnapshotRecheckAsync"/>) - both
    /// require the leaf to stay activated long enough to either cross the
    /// activation-time WAL-tail margin or accumulate
    /// <see cref="LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints"/>
    /// checkpoint persists. A short-lived bursty activation (activate, take a
    /// few writes and checkpoints, then deactivate before the cadence
    /// threshold) fires neither, so a data-bearing leaf can checkpoint, go
    /// dormant, and leave its <see cref="HybridLogicalClock.Zero"/> block pin
    /// held forever - the shared-shard WAL is then retained without bound.
    /// This is the liveness gap on the safe side of the #1535 coverage gate:
    /// the block pin never loses data, but nothing lifts it.
    /// </para>
    /// <para>
    /// Capturing here closes the gap. Any checkpointed-but-uncovered partition
    /// gets a durable snapshot before the leaf goes dormant, so the durable
    /// pin flush that follows resolves the pin to
    /// <c>min(checkpoint, coveredOffset) == checkpoint</c>
    /// (<see cref="ResolveDurablePinForPartition"/>) and the WAL GC can trim
    /// the now-covered prefix. The capture is best-effort by construction
    /// (<see cref="TryCaptureSnapshotForAdvisoryAsync"/> swallows storage
    /// faults, and <see cref="CaptureSnapshotAsync"/> advances coverage only
    /// after a confirmed <c>SaveAsync</c>): if it fails, coverage does not
    /// advance, the pin stays a Zero block pin, and the WAL is retained rather
    /// than trimmed ahead of durable coverage - so the #1535 no-loss
    /// invariant is preserved. Crash deactivations bypass
    /// <c>OnDeactivateAsync</c> (and thus this hook) by design; the persisted
    /// checkpoint still bounds the next activation's replay cost.
    /// </para>
    /// <para>
    /// SKIPS, rather than faults, once the deactivation deadline has torn the
    /// activation down (issue #3393): the token is checked before the first
    /// state read, and an invalid-activation fault raised while the token is
    /// cancelled is caught. Both are counted on the existing
    /// <c>snapshot_capture</c> reason of
    /// <see cref="LatticeMetrics.LeafDeactivationBarrierFailures"/>. The catch
    /// is narrow - an <see cref="InvalidOperationException"/> that is not an
    /// <see cref="ILatticeDomainFault"/>, only while the token is cancelled - so
    /// the same exception with a live token still propagates into the barrier's
    /// fault containment. A caller passing <see cref="CancellationToken.None"/>
    /// can never reach either arm and sees the previous behaviour exactly.
    /// </para>
    /// </summary>
    internal async Task TryCaptureSnapshotOnDeactivateAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            RecordDeactivationBarrierSkip(LatticeMetrics.DeactivationBarrierSnapshotCapture, fault: null);
            return;
        }

        try
        {
            await TryCaptureSnapshotOnDeactivateCoreAsync(cancellationToken);
        }
        catch (InvalidOperationException ex)
            when (cancellationToken.IsCancellationRequested && ex is not ILatticeDomainFault)
        {
            RecordDeactivationBarrierSkip(LatticeMetrics.DeactivationBarrierSnapshotCapture, ex);
        }
    }

    /// <summary>
    /// The body of <see cref="TryCaptureSnapshotOnDeactivateAsync"/>, without
    /// its teardown skip.
    /// </summary>
    private async Task TryCaptureSnapshotOnDeactivateCoreAsync(CancellationToken cancellationToken)
    {
        if (state.State.TreeId is null)
        {
            // Instrument the early return (issue #3366). This was previously a
            // bare `return` with no signal of any kind, which made it
            // indistinguishable from the two other ways a graceful teardown
            // produces total silence - an earlier deactivation barrier throwing,
            // and the hook never running at all - despite the three having
            // materially different remedies. The reason is already declared in
            // this instrument's own reason set and documented as "capture was
            // invoked on a leaf that was never attached to a tree", so this
            // fills a gap the instrument already claimed to cover rather than
            // widening its contract.
            //
            // Routed through ObserveSnapshotCaptureDecline rather than emitted
            // directly, so it carries the derived tenant dimension the rest of
            // this instrument's sites carry. A bare Add here would emit with no
            // tenant at all, splitting the instrument's series across two
            // attribution rules and making this measurement invisible to every
            // tenant-scoped query - the same "cannot tell unattributable from
            // missed" ambiguity the instrument exists to remove.
            ObserveSnapshotCaptureDecline(LatticeMetrics.SnapshotDeclineNoTreeId);
            return;
        }

        // Safety gate (the #1535 no-loss invariant). Capture only when the
        // cache can cover this leaf's own data in the prefix being stamped.
        // Two independent activation-local progress signals admit capture:
        //   (a) this activation attempted a forward checkpoint commit -
        //       _checkpointAdvancedThisActivation; or
        //   (b) this activation cold-rebuilt the cache from the WAL start over a
        //       pre-existing durable checkpoint (persisted offset > 0) whose
        //       prefix provably survives in the readable WAL (the #945 fall-off
        //       guard passed), rebuilding this leaf's data in that window -
        //       _cacheRebuiltFromWalStartThisActivation.
        // Signal (a) is NOT proof that every checkpointed entry was applied
        // here: since #2270, replay checkpoints advance over SCANNED entries,
        // including other leaves' work. Each leaf covers only its own data.
        // ResolveDurablePinForPartition bounds this leaf's pin by its persisted
        // checkpoint and durable snapshot coverage; LatticeWalGc takes the
        // minimum across consumers (and honours uncovered Zero block pins),
        // so our scan past another leaf's entry cannot release that leaf's pin.
        // Our own unapplied replay work is protected separately:
        // TryFlushRecoveredCeilingAsync clamps below deferredOffsets' unresolved
        // terminals and unrecorded unresolved prepares; durably recorded replay
        // work is recoverable from leaf state rather than needing a WAL re-read.
        // The latch is set before PersistAsync and survives rollback (#4017);
        // it signals progress, not durable coverage on its own.
        // Signal (b) is what closes the residual #1537 gap: an already-converged
        // leaf (checkpoint already at head) cold-reactivates and rebuilds its
        // full cache but advances no checkpoint, so (a) alone stays false and the
        // Zero block pin would never lift. A brand-new leaf (no pre-existing
        // checkpoint) never satisfies (b), and a leaf that merely reactivated cold
        // WITHOUT a full rebuild (its persisted checkpoint restored from state
        // with a non-empty cache, or a rehydrate that reset uncovered partitions
        // to -1 with no forward checkpoint commit attempt) satisfies neither
        // and does not capture, so
        // it can never write a snapshot claiming coverage of data the cache never
        // held. The one shape that could make a -1 rebuild unfaithful - a trimmed
        // WAL prefix with no covering snapshot - throws at activation (the #945
        // fall-off guard) before signal (b) is ever latched.
        // Rows handed on need a new snapshot although neither has happened (issue #7085). The leaf had read its
        // log when it handed them on, and stores the coverage it opened with.
        if (!_checkpointAdvancedThisActivation && !_cacheRebuiltFromWalStartThisActivation && !HasHandOnToStore)
        {
            // Instrument the decline (issue #3185). This gate is the minting site
            // of the frozen floor-holder population: a leaf declining here while
            // its coverage is stale leaves a pin frozen below its own checkpoint,
            // dischargeable only by the WAL GC reactivation drive. The decline
            // itself is CORRECT - such a leaf cannot honestly stamp coverage - so
            // what needs measuring is the RATE, against the rate the drive can
            // discharge. Until this arm existed the minting was entirely silent,
            // which is why the frozen population reads as a static population
            // rather than as the flow it is.
            await ObserveDeactivateCaptureDeclineAsync();
            return;
        }

        // "Already covered" debounce, mirroring the periodic recheck's
        // per-partition check: only pay for a cache copy plus blob write when
        // some partition's checkpoint has actually advanced beyond the offset
        // a durable snapshot already covers for it. A leaf that already reached
        // full coverage on the periodic cadence (the long-lived case that does
        // not hit this gap) short-circuits here with no allocation.
        var resolved = await GetOptionsAsync();
        var partitionCount = Math.Max(1, resolved.WalPartitions);
        var anyPartitionNeedsCapture = HasReplayWorkAwaitingSnapshot || HasHandOnToStore;
        for (var p = 0; p < partitionCount; p++)
        {
            if (GetCurrentCheckpointForPartition(p) > DurableSnapshotCoverageForPartition(p))
            {
                anyPartitionNeedsCapture = true;
                break;
            }
        }
        if (!anyPartitionNeedsCapture)
        {
            return;
        }

        await TryCaptureSnapshotForAdvisoryAsync(cancellationToken);
    }

    /// <summary>
    /// Bounds how long this activation may leave durable snapshot coverage
    /// lagging its projection checkpoint, by driving a capture on a fixed
    /// cadence while the leaf is active. Disposed on deactivation.
    /// <para>
    /// This closes the last gap in the capture-driver set. Every other driver
    /// is activation-scoped (the activation-time advisory, the #2220 deficit
    /// escape, the #2692 zero-coverage repair) or write-driven
    /// (<see cref="MaybeRunPeriodicSnapshotRecheckAsync"/>, whose cadence is
    /// counted in successful checkpoint PERSISTS and so requires writes). A
    /// leaf serving only READS therefore has no driver at all: reads keep
    /// resetting Orleans' idle timer so it never collects and the
    /// graceful-deactivation capture never runs, while producing no persist so
    /// the cadence never ticks. Coverage then lags without bound, and because
    /// the materialiser's offset floor is a minimum over every partition of
    /// every leaf, one such leaf holds the floor for its whole tree.
    /// </para>
    /// <para>
    /// The same hazard is recorded independently at
    /// <c>ShardRootGrain.cs</c>: "a shard root held active by inbound traffic
    /// would stay stuck until it was collected". Step 1.5b of the activation
    /// replay states the write-driven half of it directly - "a leaf that never
    /// persists another checkpoint never reaches it" - and repairs it only at
    /// activation, which is exactly the case a permanently active leaf never
    /// reaches.
    /// </para>
    /// <para>
    /// A grain timer cannot extend an activation
    /// (<c>GrainTimerCreationOptions.KeepAlive</c> defaults to
    /// <see langword="false"/>), so this never keeps a leaf alive and never
    /// resets the idle timer. It fires only while the grain is already active,
    /// which is precisely the case the deactivation hook cannot reach; the two
    /// are complementary, and together they bound coverage lag by the lesser of
    /// the configured interval and the collection age.
    /// </para>
    /// </summary>
    private IDisposable? _coverageLagTimer;

    /// <summary>
    /// Registers <see cref="_coverageLagTimer"/> for this activation when
    /// <see cref="LatticeOptions.LeafSnapshotMaxCoverageLagSeconds"/> is
    /// positive. Idempotent, and silently declines in a test harness with no
    /// grain runtime (where <c>RegisterGrainTimer</c> throws), because the
    /// bound is a liveness improvement and must never fail an activation.
    /// <para>
    /// THE FIRST TICK IS JITTERED ACROSS THE WHOLE PERIOD, PER LEAF, and that
    /// is load-bearing rather than tidy. Leaves activate in bursts - a silo
    /// start, a rebalance, a reactivation storm - so a fixed due time would
    /// leave every leaf in the burst ticking together, for ever, turning a
    /// per-leaf repair into a synchronised blob-write stampede against the
    /// storage account every interval on a tree with thousands of leaves. The
    /// jitter is derived from the grain id rather than drawn at random so a
    /// given leaf's phase is stable for as long as the process lives and is
    /// reproducible in a test. Whether it is also stable across processes
    /// depends on how Orleans seeds its id hash, which this does not rely on:
    /// the jitter's purpose is to spread a burst, and any stable per-leaf
    /// phase achieves that.
    /// </para>
    /// </summary>
    private async Task EnsureCoverageLagTimerAsync()
    {
        if (_coverageLagTimer is not null
            || _physicalTreeDiscarded
            || state.State.TreeId is not { Length: > 0 })
        {
            return;
        }

        var resolved = await GetOptionsAsync();
        var lagSeconds = resolved.LeafSnapshotMaxCoverageLagSeconds;
        if (lagSeconds <= 0)
        {
            return;
        }

        var period = ComputeCoverageLagTimerPeriod(lagSeconds, resolved.LeafCheckpointStallCheckIntervalSeconds);
        _coverageLagFullPassEvery = ComputeCoverageLagFullPassEvery(lagSeconds, period);
        _coverageLagFiresSinceFullPass = 0;
        var dueTime = ComputeCoverageLagJitter(context.GrainId.GetHashCode(), period);

        try
        {
            _coverageLagTimer = this.RegisterGrainTimer(
                OnCoverageLagTimerFireAsync,
                CreateCoverageLagTimerOptions(dueTime, period));
        }
        catch
        {
            // No grain runtime (unit-test harness). The activation-scoped and
            // deactivation drivers remain, exactly as before this bound existed.
            _coverageLagTimer = null;
        }
    }

    /// <summary>
    /// The coverage-lag timer's registration options (issue #6745). The timer
    /// INTERLEAVES: a tick's arms await grain calls (the live-advance hand-off
    /// and report fetch, the coordinator stall probe, the pin publish) and
    /// storage writes, and under a silo failover each of those can take most of
    /// the 30-second response timeout. On a non-interleaving turn every read
    /// queued behind that wait - a membership edge scan, a shard root's serial
    /// fan-out - timed out, so one stuck tick made the leaf unreadable.
    /// Interleaving adds no new overlap: the leaf's writes and the starvation
    /// drive are already <c>[AlwaysInterleave]</c> and run the same advance,
    /// recheck and bank tail; the live advance keeps its own single-flight
    /// latch, the bank step declines under an in-flight drive or rescue, and
    /// every storage write is serialised by the persist write gate. Orleans
    /// never overlaps a timer's own callbacks, so ticks still run one at a time.
    /// </summary>
    /// <param name="dueTime">The jittered first-tick delay.</param>
    /// <param name="period">The timer period.</param>
    internal static GrainTimerCreationOptions CreateCoverageLagTimerOptions(TimeSpan dueTime, TimeSpan period)
        => new(dueTime: dueTime, period: period) { Interleave = true };

    /// <summary>
    /// Deterministic per-leaf first-tick phase in <c>[0, period)</c>, derived
    /// from <paramref name="grainIdHash"/>. Non-negative regardless of the
    /// hash's sign, which a plain modulus of a hash code is not.
    /// <para>
    /// BOTH OPERANDS ARE WIDENED TO 64 BITS BEFORE THE MODULUS, and that is the
    /// substance of this helper rather than defensive typing. A tick is 100ns,
    /// so one second is 10^7 ticks and <see cref="uint.MaxValue"/> is reached at
    /// 429.5 seconds: a 32-bit denominator wraps at any configured lag of 430
    /// seconds or more, collapsing the spread to a fraction of a second and
    /// reinstating in silence exactly the synchronised stampede the jitter
    /// exists to prevent. Widening the denominator ALONE is not enough either,
    /// because a raw 32-bit hash caps the numerator at that same 429.5 seconds,
    /// so the modulus becomes a no-op beyond it and the spread stays capped
    /// however long the period is. The multiply by the 64-bit golden-ratio
    /// constant diffuses the 32-bit hash across the full 64-bit range first, so
    /// the phase spans the whole period at every supported lag.
    /// </para>
    /// <para>
    /// The denominator is clamped in <see cref="long"/> BEFORE any narrowing,
    /// so it can never be zero and this can never throw on the activation path.
    /// The earlier form clamped the same way but then narrowed to
    /// <see cref="uint"/>, which let a period whose tick count is an exact
    /// multiple of 2^32 narrow back to zero - the clamp was not doing the job
    /// its placement implied.
    /// </para>
    /// </summary>
    internal static TimeSpan ComputeCoverageLagJitter(int grainIdHash, TimeSpan period)
    {
        var mixed = (ulong)(uint)grainIdHash * 0x9E3779B97F4A7C15UL;
        var phase = (long)(mixed % (ulong)Math.Max(1L, period.Ticks));
        return TimeSpan.FromTicks(phase);
    }

    /// <summary>
    /// How many coverage-lag timer fires make one full pass; every other fire is
    /// a fast stall check (issue #6145). One when the timer runs on the
    /// coverage-lag cadence itself.
    /// </summary>
    private int _coverageLagFullPassEvery = 1;

    /// <summary>
    /// Timer fires since the last full pass, or <c>0</c> before the first fire,
    /// which is always a full pass.
    /// </summary>
    private int _coverageLagFiresSinceFullPass;

    /// <summary>
    /// Test-only: sets how many timer fires make one full pass, as
    /// <c>EnsureCoverageLagTimerAsync</c> would, without registering a timer.
    /// </summary>
    /// <param name="every">Fires per full pass; at least one.</param>
    internal void SetCoverageLagFullPassEveryForTest(int every)
    {
        _coverageLagFullPassEvery = Math.Max(1, every);
        _coverageLagFiresSinceFullPass = 0;
    }

    /// <summary>
    /// The coverage-lag timer's period: the stall-check interval when it is
    /// positive and shorter than the coverage lag, else the coverage lag
    /// (issue #6145). One timer serves both, so the fast check costs no timer.
    /// </summary>
    /// <param name="lagSeconds">The positive coverage-lag bound, in seconds.</param>
    /// <param name="stallCheckSeconds">The stall-check interval, in seconds.</param>
    internal static TimeSpan ComputeCoverageLagTimerPeriod(int lagSeconds, int stallCheckSeconds)
        => TimeSpan.FromSeconds(stallCheckSeconds > 0 && stallCheckSeconds < lagSeconds
            ? stallCheckSeconds
            : lagSeconds);

    /// <summary>
    /// The number of fires of a timer of <paramref name="period"/> that keeps
    /// full passes no further apart than <paramref name="lagSeconds"/>: the
    /// ceiling of their ratio, at least one.
    /// </summary>
    /// <param name="lagSeconds">The positive coverage-lag bound, in seconds.</param>
    /// <param name="period">The timer's period.</param>
    internal static int ComputeCoverageLagFullPassEvery(int lagSeconds, TimeSpan period)
    {
        var periodSeconds = Math.Max(1L, (long)period.TotalSeconds);
        return (int)Math.Max(1L, (lagSeconds + periodSeconds - 1) / periodSeconds);
    }

    /// <summary>
    /// The coverage-lag timer's callback. The first fire and every
    /// <see cref="_coverageLagFullPassEvery"/>-th one after it run the full
    /// <see cref="OnCoverageLagTimerTickAsync"/>, so the coverage-lag bound is
    /// unchanged; the fires between run the grain-call-free
    /// <see cref="OnCheckpointStallFastTickAsync"/> (issue #6145).
    /// </summary>
    /// <param name="cancellationToken">Cancelled on deactivation.</param>
    internal async Task OnCoverageLagTimerFireAsync(CancellationToken cancellationToken)
    {
        if (OwesReadAboveGap() && await TryDriveReadOwedAboveGapAsync(cancellationToken))
        {
            return;
        }

        if (_coverageLagFiresSinceFullPass == 0 || _coverageLagFiresSinceFullPass >= _coverageLagFullPassEvery)
        {
            _coverageLagFiresSinceFullPass = 1;
            await OnCoverageLagTimerTickAsync(cancellationToken);
            return;
        }

        _coverageLagFiresSinceFullPass++;
        await OnCheckpointStallFastTickAsync(cancellationToken);
    }

    /// <summary>
    /// The fast stall check (issue #6145). A materialiser consumer over a quiet
    /// source sits on a frozen replay checkpoint while sibling leaves append,
    /// and the full pass alone takes three coverage-lag periods (fifteen minutes
    /// by default) to notice. This counts the same stall ticks on
    /// <see cref="LatticeOptions.LeafCheckpointStallCheckIntervalSeconds"/>
    /// instead, and makes no grain call to do it: the evidence is this
    /// process's acknowledged-append timeline (see
    /// <see cref="HasLocalUnscannedAppendEvidence"/>). When it finds a frozen
    /// checkpoint with an append beyond it, it dispatches the same starvation
    /// drive the full pass would, with the same single-flight, admission,
    /// refusal backoff, stale-projection skip, and yield to queued replays.
    /// <para>
    /// Everything else stays on the full pass: the never-checkpointed drive, the
    /// live advance and the close backstop (both make grain calls), the bank
    /// step, and the recheck. A stall whose appends were all acknowledged on
    /// another silo is invisible here and is found by the full pass's coordinator
    /// probe, as before.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancelled on deactivation.</param>
    internal async ValueTask OnCheckpointStallFastTickAsync(CancellationToken cancellationToken)
    {
        if (state.State.TreeId is not { Length: > 0 })
        {
            return;
        }

        var resolved = await GetOptionsAsync();
        if (resolved.LeafSnapshotMaxCoverageLagSeconds <= 0)
        {
            var disabled = System.Threading.Interlocked.Exchange(ref _coverageLagTimer, null);
            disabled?.Dispose();
            return;
        }

        var partitionCount = Math.Max(1, resolved.WalPartitions);
        if (IsStarvedOfDurableCheckpoint(partitionCount)
            || !await IsCheckpointStalledBehindLiveDataAsync(partitionCount, cancellationToken, localEvidenceOnly: true))
        {
            return;
        }

        ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckCheckpointStalled);
        if (QueuedReplayPermitWaiters > 0)
        {
            ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckDriveYielded);
            NoteOwedCatchUpDriveDenied();
            _fastCheckpointStallTicks = CheckpointStallTicksBeforeDrive - 1;
            return;
        }

        _fastStallEvidenceSpent = true;
        await DispatchTimerDriveAsync(partitionCount, FastStalledDriveArm, cutFirst: true);
    }

    /// <summary>
    /// Drives the full proactive-capture recheck on the coverage-lag cadence.
    /// <para>
    /// This deliberately calls <see cref="MaybeRunPeriodicSnapshotRecheckAsync"/>
    /// rather than re-deriving a deficit check of its own, and that choice is
    /// the substance of the fix rather than a convenience. That method holds
    /// THREE drivers - the #2220 coverage-deficit escape, the #2692
    /// zero-coverage repair, and the ordinary per-partition capture. Both
    /// escapes were deliberately placed ABOVE the cadence gate so that no
    /// tuning knob could disable them, but before this timer existed the
    /// method was reached only from the checkpoint-persist tails, so on a leaf
    /// with no write traffic neither escape was reachable at all. Re-deriving
    /// only the deficit check here would have repaired the stale-coverage case
    /// and left the zero-coverage case - the one #2692 exists for, and the one
    /// the stuck partitions were actually in - as unreachable as it was then.
    /// That is the argument for routing every new driver through that one
    /// method instead of re-deriving a check.
    /// </para>
    /// <para>
    /// The call sites are named here by symbol and never counted, because a
    /// count goes stale the moment a driver is added and a stale count was read
    /// as a live invariant on #3185. <see cref="MaybeRunPeriodicSnapshotRecheckAsync"/>
    /// is invoked directly from
    /// <see cref="CompleteCheckpointFlushTailAsync"/> and
    /// <see cref="CompleteDeactivationCheckpointFlushTailAsync"/> (the
    /// checkpoint-persist tails, as a checkpoint persist), and from
    /// <see cref="DriveStarvedCheckpointCoreAsync"/> (the starvation drive,
    /// issue #3185) and <see cref="BankDurablePinCoreAsync"/> (the bank step,
    /// issue #3599), neither as a checkpoint persist. This timer does not call
    /// it directly: it reaches it through <see cref="BankDurablePinCoreAsync"/>
    /// below, or through the starvation drive on the two starvation branches.
    /// The drive covers the GC-driven dormant leaf, a population this timer
    /// cannot reach, because a timer only ticks on a live activation and the
    /// collector recycles such a leaf long before its first jittered tick is
    /// due. <c>BPlusLeafGrainRecheckCallSiteTests</c> pins this list against
    /// the source.
    /// </para>
    /// <para>
    /// The cadence counter is NOT advanced from here: the recheck is told this
    /// call is not a checkpoint persist (<c>fromCheckpointPersist: false</c>),
    /// so <see cref="LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints"/>
    /// keeps meaning exactly what it is documented to mean. The same flag also
    /// skips the cadence gate itself, so a tick reaches not only both escapes
    /// but the ordinary per-partition capture as well: any partition whose
    /// checkpoint is ahead of its durable coverage is captured on this tick,
    /// with no wait for N checkpoint persists that a write-idle leaf would never
    /// make.
    /// </para>
    /// <para>
    /// Every no-loss precondition is therefore the existing one, evaluated by
    /// the existing code. This adds no relaxation of the #1535 gate and no new
    /// path to stamping coverage; it only makes paths that already exist
    /// reachable on a leaf that is never collected.
    /// </para>
    /// <para>
    /// Since issue #3599 the recheck runs inside <see cref="BankDurablePinCoreAsync"/>,
    /// which publishes the durable pin after it when <c>min(persisted, coverage)</c>
    /// is above what an awaited flush has published. The tick commits a pending
    /// checkpoint advance only when the coalescing predicate
    /// <see cref="ILeafProjection.SetCheckpointOffsetAsync"/> applies says it
    /// is due (issue #3608), so a tick inside the coalescing window flushes
    /// nothing; otherwise it banks only what is already persisted. That step
    /// acquires no replay permit; only the two starvation branches above reach
    /// one.
    /// </para>
    /// </summary>
    internal async Task OnCoverageLagTimerTickAsync(CancellationToken cancellationToken)
    {
        if (state.State.TreeId is not { Length: > 0 })
        {
            return;
        }

        var resolved = await GetOptionsAsync();
        if (resolved.LeafSnapshotMaxCoverageLagSeconds <= 0)
        {
            // Reconfigured to off under a live activation. Stop rather than
            // keep ticking against a bound the operator has withdrawn.
            var disabled = System.Threading.Interlocked.Exchange(ref _coverageLagTimer, null);
            disabled?.Dispose();
            return;
        }

        // Issue #6226: a resident leaf of a discarded resize copy must not bank
        // or re-publish below.
        if (await StandDownIfDiscardedResizeCopyAsync())
        {
            return;
        }

        // Issue #3300 ("S2"). A leaf holding rows with no durable checkpoint on
        // any partition cannot be repaired by the recheck below, and - worse -
        // the recheck reports it as healthy. Every arm it would reach is gated
        // on a checkpoint this leaf has never had: the #2692 zero-coverage
        // repair needs "checkpointed without coverage", and the per-partition
        // debounce needs checkpoint > covered, which is -1 > -1. It therefore
        // declines on recheck_coverage_current, the arm documented as the
        // healthy majority, and the leaf produces no durable checkpoint by any
        // path for the entire process lifetime while nothing reports a problem.
        //
        // The remedy already exists and is already proven: the starvation drive
        // replays the WAL since the checkpoint, which SUPPLIES the missing
        // checkpoint, then runs this very recheck - whose zero-coverage repair
        // can now fire - and finally republishes the durable pin. Its only
        // caller is the WAL GC's blocked-leaf sweep, which reaches a leaf the
        // collector has recycled. That is the exact complement of the
        // population this timer reaches, and between the two sits a leaf that
        // is permanently activated and has never replayed: the GC never sweeps
        // it because it is never dormant, and the timer never repairs it
        // because the recheck alone cannot. Routing that leaf here closes the
        // gap with the existing remedy instead of adding a second one.
        //
        // Nothing is relaxed. The drive advances the checkpoint only from
        // offsets it actually read out of the WAL, so this adds no route to
        // stamping coverage the leaf has not earned - the hazard the capture
        // path's live-data fall-through is careful to decline. The drive owns
        // its own permit, budget, timeout, memory-refusal handling and
        // single-flight latch, so a tick cannot stack drives or outlive its
        // bound, and it short-circuits to NotDriven on a leaf with no tree id.
        // It is admitted as a timer drive, which never takes the last free
        // replay-gate slot, kept for the WAL GC sweep; a refusal is counted and
        // backed off rather than thrown out of this callback (issue #3575).
        var starvationPartitionCount = Math.Max(1, resolved.WalPartitions);
        if (_snapshotOwed && !_rowsMayBeAway)
            await TryCaptureSnapshotForAdvisoryAsync();

        RearmHintCapture();

        // #6166: renew, or release, the residency an owed catch-up holds.
        HoldResidentWhileOwingCatchUp();

        // #6913: renew the residency a shed coverage-lag drive holds, until its bound.
        RenewShedDriveResidency();

        // Issue #5572. A leaf's own live writes advance its checkpoint here,
        // without a replay, whenever that is safe (BPlusLeafGrain.LiveCheckpoint.cs).
        // Running first is what keeps a live-written leaf off the starved arm
        // below: once a partition is checkpointed the leaf is no longer starved,
        // and the bank step persists the advance, captures over it and publishes
        // a usable pin.
        var liveAdvanced = await TryAdvanceLiveCheckpointAsync(fetchReports: true);

        // a5e2e2ef's G4 (A4, and #5851 comment 6668840949): a witnessed donor close still
        // carried at a partition is resolved by an arm there at the first tick after the
        // witness - before any arm below returns early - once per (partition, witness).
        await TryBackstopCarriedClosesAsync();

        if (IsStarvedOfDurableCheckpoint(starvationPartitionCount))
        {
            if (IsAwaitingBirthHint())
            {
                // #6166: the hint its creator is about to apply supplies the checkpoint.
                return;
            }

            ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckNoDurableCheckpoint);

            // The drive runs MaybeRunPeriodicSnapshotRecheckAsync itself, after
            // the replay that makes the recheck's arms satisfiable. Returning
            // here rather than falling through is what keeps that a single
            // evaluation on the post-replay state instead of two, the second of
            // which would re-decline on the pre-replay reading.
            // Dispatched onto an interleaving turn rather than awaited here:
            // see DispatchTimerDriveAsync.
            // #6166: the cut first, as the stalled arm takes it. A leaf born or caught up
            // while every partition was still empty holds -1 everywhere, and its replay
            // read the whole log; the cut passes what it cannot own, or caps the replay at
            // what it can, and a Reached bank still runs the recheck this drive exists for.
            await DispatchTimerDriveAsync(starvationPartitionCount, "arm=starved-drive", cutFirst: true);
            return;
        }

        // Issue #3389. The predicate above returns false the moment ANY
        // partition holds a non-negative checkpoint, so it covers only a leaf
        // that has NEVER checkpointed. A leaf that checkpointed successfully
        // and then STOPPED is excluded by construction, and is the more
        // dangerous of the two: it hydrates cleanly, satisfies every gate, and
        // reports recheck_coverage_current forever because coverage and
        // checkpoint are frozen EQUAL, so checkpoint > covered is false. Writes
        // taken after the freeze are acknowledged, served correctly from the
        // live activation, and lost on the next restart.
        //
        // The remedy is the same drive, for the same reason: it replays the WAL
        // from the checkpoint, which is precisely what advances a checkpoint
        // that has stopped advancing. Nothing is relaxed - the drive banks only
        // offsets it actually read - and the stall counter re-arms rather than
        // latches, so a leaf that stays frozen is re-driven once per threshold
        // rather than on every tick, and a drive refused admission backs off
        // for further thresholds (issue #3575). The one exception is a drive
        // that found the projection stale: that verdict cannot clear by replay,
        // so the drive is skipped until a persisted checkpoint moves (issue
        // #3450).
        bool stalled;
        using (AwaitDiagnostics.Begin("leaf.timer.coverage-lag", context.GrainId, "arm=stall-check"))
        {
            stalled = await IsCheckpointStalledBehindLiveDataAsync(starvationPartitionCount, cancellationToken);
        }

        if (stalled)
        {
            ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckCheckpointStalled);
            if (QueuedReplayPermitWaiters > 0)
            {
                // #5851 B (BH3): replays wait on the gate - an activation, or a cold-restart
                // storm - so this background drive yields to them, and stays owed: the next
                // tick that finds the gate free drives it.
                ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckDriveYielded);
                NoteOwedCatchUpDriveDenied();
                _consecutiveCheckpointStallTicks = CheckpointStallTicksBeforeDrive - 1;
                return;
            }

            await DispatchTimerDriveAsync(starvationPartitionCount, StalledDriveArm, cutFirst: true);
            return;
        }

        // Thread the timer's token. Orleans cancels it on deactivation, so this
        // driver is cancellable where the post-persist driver is not: that path
        // has no token anywhere on it, which is the residual issue #1965 names.
        // The capture this reaches is therefore strictly better contained than
        // the one the existing driver reaches, not an additional uncancellable
        // capture.
        //
        // Issue #3599. The recheck runs inside the permit-free bank step, which
        // afterwards publishes the pin the recheck made bankable - and the one a
        // write-idle leaf was already owed. The tick banks what is already
        // persisted, and commits a pending advance only once the coalescing
        // window has closed (issue #3608, below). The pin is clamped per partition by min(persisted
        // checkpoint, durable coverage); on a leaf with no write traffic nothing
        // else republished it after a capture restamped coverage, or after a
        // debounced mirror that never landed, so the WAL floor froze below the
        // checkpoint indefinitely. The step acquires no replay permit and
        // replays nothing, and never loosens the clamp: a capture that declined,
        // threw or never ran leaves coverage, and so the pin, where it was.
        //
        // Issue #3608. The step DOES commit a residual pending advance once the
        // coalescing predicate SetCheckpointOffsetAsync applies says it is due -
        // in practice once MaterialiserCheckpointInterval has elapsed since the
        // last persist. That predicate was evaluated only as each advance was
        // recorded, so an advance below MaterialiserCheckpointEntries that
        // arrived inside the interval (the last partition an activation replay
        // reconciled, say) stayed pending on a resident, write-idle leaf for as
        // long as it stayed resident: nothing re-asked the question, so the
        // durable checkpoint, the pin and the WAL trim floor froze below the
        // leaf's in-memory position until a teardown persist. The same predicate
        // is re-evaluated here, so a tick inside the window still flushes
        // nothing and coalescing is intact. The commit persists only an advance
        // an apply already banked - no replay, no permit - and the pin it makes
        // bankable stays clamped by coverage exactly as above.
        //
        // A live advance this tick made is persisted regardless of the window,
        // as the starvation drive persists its replay's advance (issue #3476):
        // the pin is bounded by the persisted checkpoint, so an advance left
        // pending would move nothing until the window closed - an hour, under a
        // long MaterialiserCheckpointInterval. It costs at most one persist per
        // tick, in place of the drive this advance replaces (issue #5572).
        var flushPending = liveAdvanced || IsResidualPendingCheckpointPersistDue(resolved);
        if (!liveAdvanced && IsActivationBankDeferred(resolved.LeafSnapshotMaxCoverageLagSeconds))
        {
            // #6166: see IsActivationBankDeferred.
            if (AwaitDiagnostics.Enabled)
                AwaitDiagnostics.Count("leaf.bank.activation-deferred");
        }
        else
        {
            _activationBankDeferredFrom = 0;
            using (AwaitDiagnostics.Begin(
                "leaf.timer.coverage-lag", context.GrainId, AwaitDiagnostics.Enabled ? "arm=bank-pin flush=" + flushPending : null))
            {
                await BankDurablePinCoreAsync(
                    starvationPartitionCount,
                    flushPendingCheckpoint: flushPending,
                    cancellationToken);
            }
        }

        // #5851 (a5e2e2ef's ruling 2). A pre-arm leaf whose claimless advance or split
        // hint was held only by a reported bound - a foreign or unstamped record above its
        // checkpoint - is never starved and need not stall, so nothing above reads past
        // that record, and one raise would hold it, and every sibling born capped from it,
        // for good. The same drive reads the gap: C's Replay, permit, apply and advance,
        // once per (partition, bound value), dispatched here and never on a write. Last,
        // after the bank step, so this tick's live advance is still persisted and banked
        // (N2); the starved and stalled arms above return before it, and their drives
        // replay past the bound as well. A drive that never ran re-arms it (N1).
        // a5e2e2ef's W1-W5 widen the hold to concrete close heads alone, with the target
        // their head minus one: still one drive per tick, keyed by the target, and the
        // drive's replay sets the checkpoint only to what it contiguously read (W1). #5941:
        // whatever its cut finds, it reads only to those targets, never to the head, so a
        // hand-off that keeps the cut declined no longer turns every raised bound into a read
        // of every partition's tail.
        if (TakeReportedBoundCatchUp())
        {
            await DispatchTimerDriveAsync(starvationPartitionCount, ReportedBoundCatchUpArm, cutFirst: true);
        }
    }

    /// <summary>
    /// True when <paramref name="error"/> is, or was caused by, an
    /// <see cref="OutOfMemoryException"/> - walking <see cref="Exception.InnerException"/>
    /// and every branch of an <see cref="AggregateException"/>.
    /// <para>
    /// The walk recognises wrapped failures when the original exception reaches
    /// this caller. A snapshot-grain activation failure can hide that original
    /// cause; returning false then means unclassified, not that memory pressure
    /// was ruled out. Never infer a cause from exception-message text.
    /// </para>
    /// <para>
    /// Cycle-safe by bounded depth: a hand-constructed exception graph can be
    /// cyclic, and this runs on the activation path, where a hang is a worse
    /// outcome than a missed classification.
    /// </para>
    /// </summary>
    internal static bool IsResourceExhaustion(Exception? error)
    {
        return Walk(error, 0);

        static bool Walk(Exception? candidate, int depth)
        {
            const int MaxDepth = 16;

            if (candidate is null || depth >= MaxDepth)
            {
                return false;
            }

            if (candidate is OutOfMemoryException)
            {
                return true;
            }

            if (candidate is AggregateException aggregate)
            {
                foreach (var inner in aggregate.InnerExceptions)
                {
                    if (Walk(inner, depth + 1))
                    {
                        return true;
                    }
                }

                return false;
            }

            return Walk(candidate.InnerException, depth + 1);
        }
    }

    /// <summary>
    /// Records a swallowed activation-time snapshot-load failure on
    /// <see cref="LatticeMetrics.LeafSnapshotLoadFailures"/> and logs it
    /// (issue #2364). Observation only: the caller's decline is unchanged, so
    /// availability behaviour is exactly as it was.
    /// <para>
    /// Memory exhaustion is logged at <see cref="LogLevel.Error"/> and names
    /// the real cause in the message, because the operator-visible evidence
    /// otherwise names only the storage provider. The GC's own view of the heap
    /// hard limit is included: under a container limit that ceiling is derived
    /// from the cgroup, so it is the number that turns "a leaf failed to load"
    /// into "this host is provisioned below its working set", and it is not
    /// otherwise recoverable from the logs.
    /// </para>
    /// <para>
    /// That last inference is only valid when the claim actually exhausted the
    /// budget, which is why <paramref name="lease"/> is consulted (issue #2844).
    /// A load that ran out of memory while its claim sat comfortably inside the
    /// budget did not run out of total memory; it failed to find one unbroken
    /// run of it. Reporting that case as a provisioning shortfall would be
    /// precisely wrong, because every byte-denominated limit here is derived
    /// from the memory grant and admits more concurrent work as it grows, so
    /// acting on the advice makes the failure more frequent.
    /// </para>
    /// </summary>
    /// <param name="error">The fault the load raised.</param>
    /// <param name="lease">
    /// The hydration lease the failed load held, when it had one. Supplies the
    /// reservation and contiguous figures that distinguish an aggregate
    /// shortfall from a contiguity failure.
    /// </param>
    private void ObserveSnapshotLoadFailure(
        Exception error,
        LeafSnapshotHydrationLease? lease = null)
    {
        var resourceExhaustion = IsResourceExhaustion(error);

        // Sole occupancy is the signal, NOT "the claim fitted the budget".
        //
        // The first draft of this used lease.HeldBytes <= BudgetBytes, which is
        // true of very nearly every claim - the budget is a fraction of the heap
        // and an ordinary leaf reserves a fraction of the budget. That captured
        // the whole ordinary out-of-memory population and left resource_exhausted
        // reachable only through the over-budget sole-claimant escape, inverting
        // which arm is the special case. It was caught by
        // Snapshot_load_that_runs_out_of_memory_is_counted_as_resource_exhausted.
        //
        // Exclusive is the honest predicate because it is what the gate actually
        // DID, not merely what was true of the numbers: this claim's contiguous
        // requirement exceeded the ceiling, so it was serialised and ran with the
        // gate otherwise empty. An out-of-memory failure under those conditions
        // cannot be attributed to concurrent aggregate demand, because by
        // construction there was none. It is also what makes the message below
        // truthful, since that message states the hydration was already
        // serialised.
        //
        // Known boundary: a claim admitted concurrently on an underestimate and
        // reconciled upward past the ceiling is reported as resource_exhausted,
        // even though its true contiguous requirement was over the ceiling. That
        // is deliberate. The gate admitted it on aggregate terms and never
        // serialised it, so concurrent demand is a live explanation and the
        // narrower claim would not be supportable.
        var contiguityExhaustion = resourceExhaustion && lease is { Exclusive: true };

        var treeId = state.State.TreeId;

        if (treeId is { Length: > 0 })
        {
            LatticeMetrics.LeafSnapshotLoadFailures.Add(
                1,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                resourceExhaustion
                    ? contiguityExhaustion
                        ? LatticeMetrics.SnapshotLoadFailureContiguityExhausted
                        : LatticeMetrics.SnapshotLoadFailureResourceExhausted
                    : LatticeMetrics.SnapshotLoadFailureFaulted,
                LatticeTenantLabel.ForTree(treeId));
        }

        var logger = context.ActivationServices?
            .GetService<ILoggerFactory>()?
            .CreateLogger<BPlusLeafGrain>();

        if (logger is null)
        {
            return;
        }

        if (resourceExhaustion)
        {
            var memoryInfo = GC.GetGCMemoryInfo();

            if (contiguityExhaustion)
            {
                // Deliberately a different message rather than a variant of the
                // one below, because the one below ends in advice that is wrong
                // here and the failures are otherwise indistinguishable in a log.
                logger.LogError(
                    error,
                    "Leaf {GrainId} (tree '{TreeId}') could not load its snapshot: it ran out of memory while "
                    + "materialising a single contiguous {ContiguousBytes} byte buffer, even though its "
                    + "hydration claim of {ReservedBytes} bytes FITTED the gate's {BudgetBytes} byte budget "
                    + "with {HeadroomBytes} bytes unused (issue #2844). What ran out is one unbroken run of "
                    + "memory, NOT this process's total: the managed heap is using {HeapBytes} bytes against a "
                    + "hard limit of {HeapHardLimitBytes} bytes (0 means unlimited). Do NOT respond by raising "
                    + "this process's memory limit. Every byte-denominated bound here - this hydration budget, "
                    + "the resident working-set budget and the replay gate - is derived from that limit and "
                    + "admits MORE concurrent work as it rises, while the ability to find one unbroken run of "
                    + "memory does not improve at all, so a larger limit yields the same failure at a higher "
                    + "footprint. The hydration was already serialised against other hydrations where its "
                    + "contiguous requirement warranted it, which is the only lever this process has and is "
                    + "not a guarantee. The durable remedy is to make the snapshot smaller: divide this leaf, "
                    + "or lower MaxLeafBytes for this tree.",
                    context.GrainId,
                    treeId,
                    lease?.ContiguousBytes ?? 0L,
                    lease?.HeldBytes ?? 0L,
                    SnapshotHydrationAdmission.BudgetBytes,
                    SnapshotHydrationAdmission.BudgetBytes - (lease?.HeldBytes ?? 0L),
                    GC.GetTotalMemory(forceFullCollection: false),
                    memoryInfo.TotalAvailableMemoryBytes);

                return;
            }

            logger.LogError(
                error,
                "Leaf {GrainId} (tree '{TreeId}') could not load its snapshot because memory was exhausted, so "
                + "this activation is DECLINED and will be retried once the cold-start storm has drained. It is "
                + "deliberately not allowed to fall through to the whole-window WAL replay, which allocates more "
                + "than the load that just failed and so drives the process into a restart loop (issue #2765). "
                + "This is a MEMORY fault, not a storage-provider fault: the underlying exception is raised inside "
                + "the provider's deserialise of the snapshot blob and is reported by the provider as a failure to "
                + "read grain state, which names no memory anywhere. The managed heap is using {HeapBytes} bytes "
                + "against a hard limit of {HeapHardLimitBytes} bytes (0 means unlimited); under a container memory "
                + "limit that ceiling is sized from the cgroup. No operator action is required: hydration is "
                + "admission-gated against that same ceiling and recovers on its own. A sustained rate here means "
                + "the host is provisioned below this deployment's working set.",
                context.GrainId,
                treeId,
                GC.GetTotalMemory(forceFullCollection: false),
                memoryInfo.TotalAvailableMemoryBytes);
        }
        else
        {
            logger.LogWarning(
                error,
                "Leaf {GrainId} (tree '{TreeId}') could not load its snapshot; it will activate without "
                + "rehydrating, which means a cold replay of its whole readable WAL window when the entry cache is "
                + "empty. The activation itself is unaffected - the WAL can still recover the projection provided "
                + "it has not trimmed past the checkpoint.",
                context.GrainId,
                treeId);
        }
    }

    /// <summary>
    /// The admission gate this leaf reserves hydration budget from. Resolved
    /// from the activation's services when one is registered - which is the seam
    /// a test uses to drive a small, deterministic budget - and otherwise the
    /// process-wide gate sized from the runtime's heap hard limit.
    /// <para>
    /// Resolution is per-activation rather than through a settable static
    /// precisely because fixtures in this project run concurrently and share the
    /// process: a static override would make one fixture's budget visible to
    /// another's leaf, which is the kind of order-dependent coupling that
    /// presents as a flake rather than as a failure.
    /// </para>
    /// </summary>
    private LeafSnapshotHydrationAdmission SnapshotHydrationAdmission
        => context.ActivationServices?.GetService<LeafSnapshotHydrationAdmission>()
            ?? LeafSnapshotHydrationAdmission.Shared;

    /// <summary>
    /// The silo-wide capture-concurrency census this activation contributes to.
    /// <para>
    /// A process-wide static rather than a DI resolution, unlike the hydration
    /// budget above. The reasoning is opposite in the two cases: a hydration
    /// budget is per-host configuration that fixtures must be able to vary
    /// independently, whereas this census reports a maximum across every leaf on
    /// the silo. Splitting it per host would give each instance only a partial
    /// maximum, and a high-water mark that under-reports licenses exactly the
    /// wrong conclusion.
    /// </para>
    /// </summary>
    private static LeafSnapshotCaptureConcurrencyCensus SnapshotCaptureConcurrency
        => LeafSnapshotCaptureConcurrencyCensus.Shared;

    // Trees whose admission series has been primed to zero in this process.
    private static readonly ConcurrentDictionary<string, byte> PrimedAdmissionTrees = new();

    // Trees whose segment series have been primed to zero in this process.
    // Deliberately separate from PrimedAdmissionTrees: a tree that admitted
    // hydrations but never segmented one must still publish a zero segment
    // series, because an uninstrumented branch and a never-taken branch are
    // otherwise byte-identical to a scrape.
    private static readonly ConcurrentDictionary<string, byte> PrimedSegmentTrees = new();

    /// <summary>
    /// Bytes a loaded blob costs to materialise. The binary frame is the figure
    /// that matters: it is the array the provider read, the serializer copied,
    /// and the cache may go on holding, whereas the logical row footprint
    /// describes the decoded rows only and understates a frame the leaf is
    /// carrying whole.
    /// </summary>
    private static long MeasureSnapshotLoadBytes(LeafSnapshotBlob blob)
        => blob.EncodedRows is { Length: > 0 } frame
            ? frame.Length
            : Math.Max(blob.SnapshotBytes, 0L);

    /// <summary>
    /// The stored-byte estimate this activation's hydration claim is sized
    /// from: the durable hint when one has been banked, and the leaf's own
    /// configured size bound otherwise.
    /// </summary>
    /// <remarks>
    /// Shared by the claim and by the failure-path escalation so the two cannot
    /// drift. They must agree: the escalation's whole job is to raise the value
    /// the claim will read next time, and if it escalated a different quantity
    /// it would raise something nothing consults.
    /// </remarks>
    private async Task<long> ResolveSnapshotLoadEstimateBytesAsync()
    {
        // The durable hint is the whole point of persisting it: the first claim
        // a restarted process makes is already sized from what the previous run
        // measured. Without one, fall back to the leaf's own configured size
        // bound, which is the largest a leaf is ever meant to be and therefore
        // the right conservative guess - not a new knob, just the existing one
        // read for a second purpose.
        //
        // That fallback is conditional on the leaf having a tree, and the
        // condition is load-bearing rather than defensive. Resolving options
        // consults the registry, and an UNSEEDED leaf is required to reach its
        // registry not at all during activation - a guarantee this repository
        // asserts directly, so widening it here would be caught as a behaviour
        // change rather than as a performance one. It is also the correct
        // estimate on its own terms: a leaf with no tree has never captured a
        // snapshot, so there is nothing for this activation to hydrate and a
        // zero claim is the true cost, not a shortcut.
        var estimatedBytes = state.State.SnapshotLoadHintBytes;
        if (estimatedBytes <= 0 && state.State.TreeId is { Length: > 0 })
        {
            var options = await GetOptionsAsync();
            estimatedBytes = options.MaxLeafBytes;
        }

        return estimatedBytes;
    }

    /// <summary>
    /// Banks a strictly larger durable hydration estimate after a load failed
    /// for want of memory, so the next activation sizes its claim from what
    /// this failure cost rather than repeating the estimate that just failed.
    /// </summary>
    private async Task BankUnaffordableLoadHintAsync()
    {
        // Every statement here is bookkeeping for a FUTURE activation, and the
        // caller is on its way to rethrowing the fault that brought us here.
        // An observation must never replace the fault it observes - the same
        // rule the cold-replay cancellation escalation follows - so the whole
        // body is swallowed. Losing the hint costs one more failed activation;
        // losing the LeafSnapshotUnaffordableException would rewrite a
        // diagnosed memory fault as whatever the bookkeeping happened to throw.
        //
        // That is not a hypothetical here. We are on the resource-exhaustion
        // path, so the most likely thing to throw is another
        // OutOfMemoryException, raised by the very write that is trying to
        // record why the last one happened.
        try
        {
            // STORED bytes, never the lease's HeldBytes.
            //
            // HeldBytes is a heap-cost figure - the gate multiplies every claim
            // by its amplification on the way in - whereas
            // SnapshotLoadHintBytes is a stored size, which is what the success
            // path banks and what the next claim converts. Banking the held
            // figure would read perfectly (both are bytes, it compiles) and be
            // wrong by the amplification, compounding on every round because
            // the inflated value is amplified again when it is next read. That
            // is the second conversion site ToHeapCostBytes's placement exists
            // to prevent, and this comment is here because the first draft of
            // this method did exactly that and the arms caught it.
            var basis = await ResolveSnapshotLoadEstimateBytesAsync();
            if (basis <= 0)
            {
                return;
            }

            // Doubling, and NOT a configurable factor. The correct estimate is
            // unknown by construction - the load failed, so nothing measured it
            // - and the only fact in hand is that `basis` was too small. A knob
            // here would have to be tuned per host, which is exactly the
            // property this fix may not have; doubling reaches any true size in
            // a logarithmic number of activations without naming one.
            var ceiling = SnapshotHydrationAdmission.MaxClaimableStoredBytes;
            var escalated = basis >= ceiling / 2 ? ceiling : basis * 2;

            // Suppresses a redundant durable write once the guess has
            // saturated the ceiling, which is the only way this condition can
            // now hold: `basis` is derived from the hint itself, so `escalated`
            // strictly exceeds it in every case except the clamped one, where
            // the two are both `ceiling`.
            //
            // Without this, every subsequent failed activation of a saturated
            // leaf would persist a value identical to the one already stored -
            // an unbounded series of writes that change nothing, falling on
            // precisely the leaves that are failing repeatedly, which is the
            // population already under memory pressure. The arm that pins it
            // asserts the WRITE COUNT rather than the value, because the value
            // is correct either way and only the write is wasted.
            //
            // An earlier draft justified this clause as stopping two
            // interleaved activations from talking each other back down to a
            // failing estimate. That was true when the basis was the lease's
            // held bytes, an externally-supplied quantity that could arrive
            // smaller than the stored hint. It has not been true since the
            // basis became the hint itself, and the comment outlived the
            // mechanism it described - the clause is still needed, for a
            // different reason than the one originally written down.
            //
            // None of this makes the escalation a one-way ratchet: the success
            // path assigns the MEASURED size unconditionally, so the first load
            // that completes replaces an inflated guess with the truth,
            // downward if need be.
            if (escalated <= state.State.SnapshotLoadHintBytes)
            {
                return;
            }

            state.State.SnapshotLoadHintBytes = escalated;

            // Persisted here rather than stamped in memory, which is the one
            // place this path must differ from the success path above.
            //
            // That path can stamp and leave the flush to whichever ordinary
            // write comes next, because the activation continues and some write
            // always does come. This one is about to throw, and the activation
            // dies with it - so an in-memory stamp is discarded before anything
            // can read it, and the hint would be lost precisely on the path
            // whose entire purpose is to remember. The write is bounded by the
            // number of FAILING leaves, not by the cold-start storm.
            await PersistAsync();
        }
        catch
        {
            // Intentionally swallowed. See above: the fault in flight is worth
            // more than this record of it.
        }
    }

    /// <summary>
    /// Reserves hydration budget for this activation, returning
    /// <see langword="null"/> when the caller's deadline elapsed while queued.
    /// </summary>
    private async Task<LeafSnapshotHydrationLease?> AcquireSnapshotHydrationLeaseAsync(
        CancellationToken cancellationToken)
    {
        var estimatedBytes = await ResolveSnapshotLoadEstimateBytesAsync();

        var admission = SnapshotHydrationAdmission;
        LeafSnapshotHydrationLease lease;
        try
        {
            // The gate converts stored bytes to the peak heap a hydration of
            // them actually costs; the claim is expressed in stored bytes so
            // there is only one place that conversion can be got wrong.
            lease = await admission.AcquireAsync(estimatedBytes, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return null;
        }

        if (lease.Exclusive)
        {
            ObserveSnapshotHydrationSoleOccupancy();
        }
        else
        {
            ObserveSnapshotHydrationAdmission(lease.Queued);
        }

        return lease;
    }

    /// <summary>
    /// Records that a hydration passed the gate, and on which arm.
    /// <para>
    /// Both arms are primed to zero the first time a tree is seen in this
    /// process. A counter that is only ever incremented reads as an absent
    /// series in three completely different situations - the gate never had to
    /// queue, the build does not carry the gate at all, or nothing has activated
    /// yet - and those call for opposite responses. Priming makes the healthy
    /// steady state an explicit zero instead of a silence.
    /// </para>
    /// </summary>
    private void ObserveSnapshotHydrationAdmission(bool queued)
    {
        var treeId = state.State.TreeId;
        if (treeId is not { Length: > 0 })
        {
            return;
        }

        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId);
        var tenantTag = LatticeTenantLabel.ForTree(treeId);

        if (PrimedAdmissionTrees.TryAdd(treeId, 0))
        {
            LatticeMetrics.LeafSnapshotHydrationAdmissions.Add(
                0, treeTag, LatticeMetrics.SnapshotHydrationAdmittedImmediately, tenantTag);
            LatticeMetrics.LeafSnapshotHydrationAdmissions.Add(
                0, treeTag, LatticeMetrics.SnapshotHydrationQueued, tenantTag);
            LatticeMetrics.LeafSnapshotHydrationAdmissions.Add(
                0, treeTag, LatticeMetrics.SnapshotHydrationSoleOccupancy, tenantTag);
        }

        LatticeMetrics.LeafSnapshotHydrationAdmissions.Add(
            1,
            treeTag,
            queued
                ? LatticeMetrics.SnapshotHydrationQueued
                : LatticeMetrics.SnapshotHydrationAdmittedImmediately,
            tenantTag);
    }

    /// <summary>
    /// Records a hydration that the contiguity rule serialised (issue #2844).
    /// <para>
    /// Reported on its own arm rather than as <c>queued</c>, and deliberately
    /// instead of the queued/immediate pair rather than in addition to it, so
    /// the three outcomes partition the admitted population and can be summed.
    /// Whether such a claim also had to wait is the less useful fact: it was
    /// serialised on a predicate that a larger memory grant does not relax, so
    /// what an operator needs to see is the count of hydrations too large to
    /// run alongside anything else.
    /// </para>
    /// </summary>
    private void ObserveSnapshotHydrationSoleOccupancy()
    {
        var treeId = state.State.TreeId;
        if (treeId is not { Length: > 0 })
        {
            return;
        }

        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId);
        var tenantTag = LatticeTenantLabel.ForTree(treeId);

        if (PrimedAdmissionTrees.TryAdd(treeId, 0))
        {
            LatticeMetrics.LeafSnapshotHydrationAdmissions.Add(
                0, treeTag, LatticeMetrics.SnapshotHydrationAdmittedImmediately, tenantTag);
            LatticeMetrics.LeafSnapshotHydrationAdmissions.Add(
                0, treeTag, LatticeMetrics.SnapshotHydrationQueued, tenantTag);
            LatticeMetrics.LeafSnapshotHydrationAdmissions.Add(
                0, treeTag, LatticeMetrics.SnapshotHydrationSoleOccupancy, tenantTag);
        }

        LatticeMetrics.LeafSnapshotHydrationAdmissions.Add(
            1, treeTag, LatticeMetrics.SnapshotHydrationSoleOccupancy, tenantTag);
    }

    /// <summary>
    /// Resolves the metric tags for the segment series and primes every one of
    /// them to zero the first time this process sees the tree. Priming is not
    /// cosmetic: metadata presence proves registration only, so an
    /// uninstrumented branch and a never-taken branch scrape identically
    /// unless the zero series exists.
    /// </summary>
    private bool TryResolveSegmentTreeTags(
        out KeyValuePair<string, object?> treeTag,
        out KeyValuePair<string, object?> tenantTag,
        out string treeId)
    {
        treeId = state.State.TreeId ?? string.Empty;
        if (treeId.Length == 0)
        {
            treeTag = default;
            tenantTag = default;
            return false;
        }

        treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId);
        tenantTag = LatticeTenantLabel.ForTree(treeId);

        if (PrimedSegmentTrees.TryAdd(treeId, 0))
        {
            LatticeMetrics.LeafSnapshotSegmentReads.Add(0, treeTag, LatticeMetrics.SnapshotSegmentLoaded, tenantTag);
            LatticeMetrics.LeafSnapshotSegmentReads.Add(0, treeTag, LatticeMetrics.SnapshotSegmentMissing, tenantTag);
            LatticeMetrics.LeafSnapshotSegmentReads.Add(0, treeTag, LatticeMetrics.SnapshotSegmentFailed, tenantTag);
            LatticeMetrics.LeafSnapshotSegmentedHydrations.Add(0, treeTag, tenantTag);
            LatticeMetrics.RecordSegmentPeakBytes(treeId, 0);
        }

        return true;
    }

    /// <summary>Records a segment that read back and validated.</summary>
    private void ObserveSnapshotSegmentLoaded(long frameBytes)
    {
        if (TryResolveSegmentTreeTags(out var treeTag, out var tenantTag, out var treeId))
        {
            LatticeMetrics.LeafSnapshotSegmentReads.Add(1, treeTag, LatticeMetrics.SnapshotSegmentLoaded, tenantTag);
            LatticeMetrics.RecordSegmentPeakBytes(treeId, frameBytes);
        }
    }

    /// <summary>
    /// Records a segment that was absent or did not validate. The hydration
    /// that observes this has already failed closed and emptied the cache.
    /// </summary>
    private void ObserveSnapshotSegmentMissing()
    {
        if (TryResolveSegmentTreeTags(out var treeTag, out var tenantTag, out _))
        {
            LatticeMetrics.LeafSnapshotSegmentReads.Add(1, treeTag, LatticeMetrics.SnapshotSegmentMissing, tenantTag);
        }
    }

    /// <summary>
    /// Records a segment read that threw. Counted separately from a missing
    /// segment because a transient storage fault and a torn durable snapshot
    /// call for different responses.
    /// </summary>
    private void ObserveSnapshotSegmentLoadFailure(Exception error)
    {
        _ = error;
        if (TryResolveSegmentTreeTags(out var treeTag, out var tenantTag, out _))
        {
            LatticeMetrics.LeafSnapshotSegmentReads.Add(1, treeTag, LatticeMetrics.SnapshotSegmentFailed, tenantTag);
        }
    }

    /// <summary>
    /// Records a segmented hydration that folded every segment successfully.
    /// <paramref name="peakSegmentBytes"/> is the evidence the bound held: it
    /// is the largest single contiguous frame the hydration materialised, and
    /// must stay at or below the configured segment window however large the
    /// snapshot was.
    /// </summary>
    private void ObserveSegmentedHydrationCompleted(int segmentCount, long foldedRows, long peakSegmentBytes)
    {
        _ = segmentCount;
        _ = foldedRows;
        if (TryResolveSegmentTreeTags(out var treeTag, out var tenantTag, out var treeId))
        {
            LatticeMetrics.LeafSnapshotSegmentedHydrations.Add(1, treeTag, tenantTag);
            LatticeMetrics.RecordSegmentPeakBytes(treeId, peakSegmentBytes);
        }
    }

    /// <summary>
    /// Activation-time rehydration seam. Consults the dedicated
    /// snapshot storage grain for a persisted blob and, when the blob
    /// is newer than the leaf's persisted
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.ProjectionCheckpointOffset"/>,
    /// repopulates the in-memory entry cache from the canonical byte
    /// rows and advances the persisted checkpoint to the snapshot's
    /// offset. The projection digest is invalidated (set to <c>null</c>)
    /// so the next read or fold lazily rebuilds it via the existing
    /// <c>EnsureProjectionHashInitialized</c> path; this preserves the
    /// canonical-full-walk hash invariant the chained internal-node
    /// fold depends on.
    /// <para>
    /// No-op preconditions: tree id unset (uninitialised leaf); no
    /// snapshot present; snapshot offset not strictly greater than the
    /// persisted checkpoint (a stale snapshot whose offset the leaf
    /// has already run past). After a successful rehydrate the caller
    /// (the activation hook) drives the WAL tail-replay from the new
    /// checkpoint forward, so a snapshot that covers a prefix of the
    /// WAL plus tail-replayed suffix produces a projection identical
    /// to a from-zero replay.
    /// </para>
    /// </summary>
    internal async Task<bool> TryRehydrateFromSnapshotAsync(CancellationToken cancellationToken)
    {
        if (_warmRescueInFlight)
            throw new InvalidOperationException("Cannot replace a leaf cache while its warm stale-cache rescue is persisting.");
        _snapshotLoadFailedThisAttempt = false;
        _snapshotLoadFaultThisAttempt = null;
        _loadedSnapshotOvertaken = false;
        _warmCacheHydrations++;
        if (state.State.TreeId is null)
        {
            return false;
        }

        cancellationToken.ThrowIfCancellationRequested();

        // Resolve the leaf's own identity BEFORE the observed try block, and
        // without throwing. A leaf that is not Guid-keyed has no snapshot grain
        // to address at all, so declining here is the SAME arm as "this leaf has
        // no snapshot" - it is a precondition, not a failed load.
        //
        // Keeping this inside the try below would be a new conflation of exactly
        // the kind issue #2364 exists to remove: GetGuidKey throws
        // ArgumentException on a non-Guid key, which would be caught by the
        // observing catch and counted and logged as a snapshot LOAD failure. The
        // counter would then answer "did the snapshot store fail?" with evidence
        // about grain naming, which is a worse lie than the silence it replaced,
        // because it is a confident one.
        if (!context.GrainId.TryGetGuidKey(out var leafKey, out _))
        {
            return false;
        }

        // Admission gate (issue #2765). Everything from here to the end of the
        // method materialises bytes - the provider's blob read, the serializer's
        // copy of it, the payload validation, and the attach or full decode - and
        // on a cold start every leaf Orleans activates is doing it at the same
        // time. Reserving the estimated cost up front is what turns the aggregate
        // transient allocation from a function of the activation storm into a
        // function of this process's heap.
        //
        // `using var` scopes the reservation to the whole remainder of the
        // method deliberately: every `return false` below is a path that has
        // already spent some of those bytes, so releasing on each one
        // individually would be one more place to forget.
        using var lease = await AcquireSnapshotHydrationLeaseAsync(cancellationToken);
        if (lease is null)
        {
            // Cancelled while queued. Identical to the cancellation arm around
            // the load below, and swallowed for the same reason. Whether a
            // snapshot exists is unknown, so it is a failed load, not an absent
            // one (issue #4450).
            _snapshotLoadFailedThisAttempt = true;
            return false;
        }

        LeafSnapshotBlob? blob;
        var keptWhenRead = _snapshotKeptRevision;
        try
        {
            var snapshotGrain = grainFactory.GetGrain<ILeafSnapshotStorageGrain>(leafKey);
            blob = await snapshotGrain.LoadAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Deliberate abandonment on the caller's deadline, not a failure of
            // the load. Swallowed without observation for the same reason the
            // capture path swallows it: thousands of leaves standing down
            // together would turn one signal into a flood.
            _snapshotLoadFailedThisAttempt = true;
            return false;
        }
        catch (Exception ex)
        {
            // A failed load is NOT "no snapshot" (issue #4450). This arm used to
            // fall through to the cold WAL replay on the reasoning that the
            // replay "can still recover the projection as long as the WAL has
            // not trimmed past the checkpoint". Under coverage-gated trim the
            // WAL GC removes a checkpointed prefix precisely BECAUSE a snapshot
            // covers it, so the snapshot that just failed to load may be the
            // only durable copy of that prefix - and the leaf's durable pin,
            // resolved against that snapshot's coverage and unlowerable, keeps
            // the GC entitled to trim for as long as a cold rebuild runs. So the
            // failure is recorded here, and the activation replay fails closed
            // and retries through the barrier re-arm (LeafReplayStartPolicy).
            //
            // History, kept because it explains the observation below: before
            // #4450 the decision was silent as well as unsafe (issue #2364).
            // Returning false here was indistinguishable
            // at every call site from "this leaf has no snapshot": both decline
            // the rehydrate, and OnActivateAsync then sees
            // (!rehydratedFromSnapshot && Cache.Count == 0), takes the -1
            // replay-start override, and replays the WHOLE readable WAL window.
            // So a leaf whose snapshot exists and failed to load reported
            // exactly what a leaf with no snapshot reports, and the cold-replay
            // log line said "no snapshot rehydrate" - true, and read by every
            // operator as "there was no snapshot". An absence rendering as a
            // measured negative.
            //
            // That cost the deployment in issue #2364 an undiagnosed multi-hour
            // window, because the failure was memory exhaustion wearing a
            // storage fault's clothes: under a container memory limit the GC
            // heap hard limit is sized from the cgroup limit, so the process is
            // never OOM-killed (no restart, no exit code, no resource event) -
            // it throws OutOfMemoryException inside the provider's deserialise
            // of the blob, and the provider logs "Error reading grain state".
            // Nothing in that names memory. Worse, it compounds: the forced
            // cold replay allocates more than the load that just failed, so the
            // same few leaves go cold repeatedly and pressure rises.
            ObserveSnapshotLoadFailure(ex, lease);

            // ... and THAT is the loop this arm now breaks (issue #2765). The
            // compounding described above is not a side effect of the fall-
            // through, it IS the fall-through: a leaf that has just failed for
            // want of heap responds by asking for strictly more heap, because
            // the whole-window replay allocates more than the load did. Under a
            // container memory limit that is positive feedback, and it ran the
            // deployed process into a restart loop that banked no progress at
            // all - the leaves stayed oversized, so nothing ever divided, so the
            // next activation faced the same corpus.
            //
            // Declining ONE leaf is strictly less harm than losing EVERY leaf,
            // which is what an OutOfMemoryException in the silo actually costs.
            // So a resource verdict is fatal to this activation and Orleans
            // retries it later, by which time the admission gate above will have
            // let the storm drain. Nothing durable is lost: no coverage has been
            // recorded and no state written at this point, so the retry sees
            // exactly what this attempt saw.
            //
            // The two arms must stay distinct. An ordinary storage fault also
            // fails the activation replay (issue #4450), but it is declined by
            // the replay-start decision after this returns, as a retryable
            // LeafSnapshotUnavailableException. The MEMORY arm throws here,
            // because there the remedy and the fault are the same resource and
            // the retry must be made under a tightened admission estimate.
            if (IsResourceExhaustion(ex))
            {
                // ... but breaking the loop is not the same as escaping it, and
                // until now this arm did neither (issue #2769 section 3).
                //
                // The claim this activation made was sized from
                // SnapshotLoadHintBytes, and that field is written at exactly
                // one place: after a load SUCCEEDS. A leaf whose load fails for
                // want of heap therefore banks nothing, so the next activation
                // sizes its claim from the same hint the last one did, gets
                // admitted on the same terms, and fails the same way. The
                // estimate is MEMORYLESS with respect to failure - every
                // attempt is the first attempt - so a leaf too large to load
                // under contention is not slow to converge, it does not
                // converge at all.
                //
                // The remedy is to make the failure inform the next estimate.
                // Banking a strictly larger hint TIGHTENS admission rather than
                // relaxing it: the gate's claim is what it reserves on this
                // leaf's behalf, so a bigger claim means fewer concurrent
                // hydrations alongside it and, at the ceiling, sole occupancy
                // and the whole budget. That is the opposite of admitting the
                // leaf anyway - the #2766 decision is untouched, and the leaf
                // still fails THIS activation. What changes is that the retry
                // is made under conditions the previous failure paid to learn.
                await BankUnaffordableLoadHintAsync();

                throw new LeafSnapshotUnaffordableException(
                    state.State.TreeId ?? string.Empty,
                    lease.HeldBytes,
                    SnapshotHydrationAdmission.BudgetBytes,
                    lease.ContiguousBytes,
                    lease.Exclusive,
                    ex);
            }

            _snapshotLoadFailedThisAttempt = true;
            _snapshotLoadFaultThisAttempt = ex;
            return false;
        }

        if (blob is null)
        {
            // An absent snapshot is not proof that this leaf never had one (issue
            // #4634). If its store once kept a snapshot whose coverage licensed the
            // WAL GC to trim, a cold rebuild from the surviving suffix would come
            // up without that prefix and report its keys absent. That is a lost
            // snapshot, and it fails the replay closed exactly as a failed load
            // does (issue #4450), whatever the WAL tail reads.
            if (DetectLostKeptSnapshot() is { } lost)
            {
                _snapshotLoadFailedThisAttempt = true;
                _snapshotLoadFaultThisAttempt = lost;
            }

            return false;
        }

        // The estimate got us admitted; the measurement is what keeps the gate
        // honest. Correcting the reservation here tightens admission for every
        // claim still queued in THIS cold start, rather than only informing the
        // next one, which matters because an underestimate that is never
        // reconciled lets the gate admit far past its budget and bound nothing.
        var observedBytes = MeasureSnapshotLoadBytes(blob);
        lease.Reconcile(observedBytes);

        // Bank the measurement durably (issue #2765). Stamped in memory only and
        // carried by whichever ordinary WriteStateAsync comes next: forcing a
        // write per leaf during a cold-start storm would add exactly the kind of
        // unbounded concurrent work this gate exists to remove. What it buys is
        // that a restart begins from an observed size rather than a generic
        // guess, so progress survives the activation instead of being re-learned
        // by overshoot on every restart.
        if (observedBytes > 0)
        {
            state.State.SnapshotLoadHintBytes = observedBytes;
        }

        // Reject a blob whose row payload cannot be read in full - a truncated
        // or corrupt binary frame, or a legacy row list with a null key -
        // BEFORE anything treats it as durable. This must happen ahead of
        // RecordDurableSnapshotCoverage: reporting coverage for a prefix the
        // blob cannot actually reproduce is precisely what would authorise the
        // coverage-gated WAL GC to trim the last durable copy of that prefix.
        // An unreadable blob is NOT "no snapshot", though: a blob exists, and
        // it may be the only durable copy of a prefix the WAL GC has already
        // trimmed under its coverage. It is recorded as a failed load, and
        // the activation replay fails closed rather than cold-replaying
        // (issue #4450).
        if (!blob.ValidateRowPayload())
        {
            _snapshotLoadFailedThisAttempt = true;
            return false;
        }

        // A loaded blob is durable regardless of whether it repopulates the
        // cache below. Record its coverage NOW - on both the accept and the
        // decline path - so the coverage-gated durable pin
        // (ResolveDurablePinForPartition) knows which checkpointed prefixes a
        // snapshot already protects and can authorise the WAL GC to trim
        // them. Missing this on the decline path is exactly what would keep a
        // block pin from ever lifting (unbounded WAL).
        if (_claimCeilings is { } ceilings)
            blob = blob.WithClaimsUpTo(ceilings);
        RecordDurableSnapshotCoverage(blob);

        // Read deliberately from the raw scalar, not through
        // GetPersistedCheckpointForPartition. This is a like-for-like comparison
        // against the blob's OWN scalar offset - both sides come from the same
        // legacy partition-0 wire slot - and it decides rehydration, not a
        // retention claim, so the born-0 disambiguation of issue #2703 does not
        // apply to it. Routing it through the accessor would turn an ambiguous 0
        // into -1 and flip "decline, already absorbed" into "accept" for a blob
        // at offset 0, changing snapshot-load semantics that issues #919 and
        // #2278 pin, for no retention benefit.
        var checkpoint = state.State.ProjectionCheckpointOffset;
        if (blob.ScalarOffsetOrSentinel() <= checkpoint)
        {
            // The snapshot is at or behind the persisted partition-0
            // checkpoint. Historically this always declined ("we already
            // absorbed everything the snapshot contains via the WAL"). That
            // is only true when the WAL prefix the snapshot covers is still
            // readable. Under the coverage-gated trim floor the WAL GC trims a
            // checkpointed prefix precisely BECAUSE a snapshot covers it, so
            // in the cold-restart steady state the snapshot can be the ONLY
            // durable copy of [0, checkpoint]. Probe the WAL tail per
            // partition: if any partition's oldest readable offset has
            // advanced past 0 the covered prefix has been trimmed and this
            // snapshot MUST rehydrate it; if every tail is still 0 the WAL is
            // intact and the snapshot is redundant, so decline to avoid a
            // pointless cache replace (preserving issue #919's
            // Activation_ignores_snapshot_at_equal_offset intent for the
            // WAL-intact case). See the residual cold-restart prefix-loss
            // finding.
            //
            // The decline is gated on a NON-EMPTY cache (issue #2278). "The
            // snapshot is redundant against an intact WAL" is a statement about
            // DURABILITY, and it is true: the WAL still holds the prefix. It was
            // being applied as though it were a statement about COST, and there
            // it is exactly inverted. The only thing the decline saves is a cache
            // replace, so it is a saving only when there is a live cache to
            // preserve. On a fresh activation the cache is empty by construction,
            // and declining then does not avoid work - it forces the most
            // expensive path available: step 0.5 of OnActivateAsync sees
            // (!rehydratedFromSnapshot && Cache.Count == 0), sets the -1
            // replay-start override, and the leaf replays the WHOLE readable WAL
            // window instead of bulk-loading a blob that already covers the
            // checkpointed prefix.
            //
            // That is self-perpetuating rather than one-off. The converged
            // steady state is precisely offset == checkpoint (a capture stamps
            // the checkpoint it covers), so a leaf that reactivates, replays from
            // zero and re-captures lands back on an at-or-behind snapshot and
            // goes cold again on its NEXT activation, forever. The deployed
            // signature is the cold total sitting far above the distinct-cold-leaf
            // count - repo-context-vector-metadata measured 98 cold across 48
            // distinct leaves (2.04 per leaf), against vector-membership's 13
            // across 13 (1.00 per leaf, the benign one-time first activation) on
            // three times the traffic.
            //
            // Accepting here is not a new trust assumption and not a new code
            // path. RecordDurableSnapshotCoverage above already treats this same
            // blob as durable coverage of [0, offset] - that is what authorises
            // the coverage-gated WAL GC to TRIM that prefix. Refusing to let it
            // fill an empty cache trusts the blob with the destructive decision
            // and distrusts it for the cheap one. The accept path below is the
            // one that already runs whenever a prefix HAS been trimmed; it
            // handles an at-or-behind blob correctly by lowering each partition's
            // checkpoint to exactly what the reloaded cache holds and letting the
            // tail replay cover (offset, head]. Final state is identical to the
            // from-zero rebuild; the window read is a subset of it.
            //
            // Short-circuit order matters: with an empty cache the probe is not
            // consulted at all, which also removes a per-activation grain call
            // INTO the tree being replayed - the call the #2082 note describes as
            // most likely to fault on exactly the saturated tree where declining
            // costs the most.
            //
            // Nor is it a cache to preserve unless it was complete once, or is a cold rebuild's
            // partial remains, which replay from the start again (issue #6985).
            if (Cache.Count > 0
                && (_cacheAnchored || _coldRebuildPending)
                && !await AnyPartitionWalPrefixTrimmedAsync(cancellationToken))
            {
                return false;
            }
        }

        // Bulk-load the canonical byte rows. We bypass StoreEntry
        // (the per-mutation LWW funnel) because the snapshot rows
        // are themselves a point-in-time projection; running them
        // through LWW would be a no-op against an empty cache but
        // would also re-fold the digest incrementally on every row.
        // We instead invalidate the digest below and let the lazy
        // full-walk recompute it.
        //
        // Bounded hydration (issue #1839). When the blob carries a binary
        // frame and partial hydration is enabled, attach the frame as the
        // cache's lazily hydrated backing instead of decoding it: the cache
        // then reports the whole snapshot's row count, footprint and live
        // count immediately, and materialises entry ranges out of the frame
        // only as reads require them. Activation cost stops being a function
        // of blob size. The attach can decline (a legacy row list, or a frame
        // whose rows are not strictly ascending and therefore not safely
        // seekable), and declining simply falls through to the full decode
        // below - the pre-#1839 behaviour, byte for byte.
        //
        // This changes nothing about coverage. RecordDurableSnapshotCoverage
        // ran above off the blob's own offsets, and a capture materialises
        // every row before it writes, so a partially hydrated leaf can never
        // stamp coverage for rows it does not hold.
        var hydrationOptions = await GetOptionsAsync();
        if (_snapshotKeptRevision != keptWhenRead)
        {
            _loadedSnapshotOvertaken = true;
            return false;
        }

        // From here the rows go. No caller can store a snapshot while they are being replaced:
        // without the advances forgotten here its claim falls below what is stored. One already
        // on its way may still be kept, but it strikes only records noted as applied, and none is.
        ForgetWhatTheRowsHeld();
        var attached = false;
        var newestStamp = HybridLogicalClock.Zero;
        if (hydrationOptions.LeafPartialHydrationEnabled
            && blob.HasBinaryRowPayload()
            && blob.EncodedRows is { Length: > 0 } frame)
        {
            attached = Cache.TryAttachSnapshot(frame, hydrationOptions.LeafHydrationResidentBytes);
            if (attached && blob.LeafClock is null)
                newestStamp = LeafSnapshotCodec.NewestStamp(frame);
        }

        // Segmented snapshots (issue #2914). A snapshot whose encoded frame
        // exceeded the segment window was written as N row-aligned segments,
        // each a standalone LeafSnapshotCodec frame in its own grain-state row,
        // and the manifest carries no inline rows at all. Fold them one at a
        // time: the peak contiguous allocation this path ever requires is the
        // largest single segment frame, not the whole snapshot, which is the
        // entire point - the provider's column read is where the contiguous
        // byte[] is materialised, so bounding it requires bounding the column,
        // and the only way to bound a column is to split across rows.
        //
        // Do not "optimise" this by concatenating the segments and decoding
        // once. That moves the peak from the provider into this method and
        // leaves it exactly where it was: a fake fix that passes every
        // black-box assertion while restoring the defect.
        //
        // Lazy attach (#1839) and segmentation are mutually exclusive by
        // construction - attaching needs one seekable frame - so this runs only
        // when the attach above did not, and only snapshots above the window
        // are segmented. An ordinary leaf's path is unchanged byte for byte.
        if (!attached && blob.IsSegmented())
        {
            _cacheAnchored = false;
            Cache.Clear();
            var segmentGrain = grainFactory.GetGrain<ILeafSnapshotStorageGrain>(leafKey);
            long foldedRows = 0;
            long peakSegmentBytes = 0;

            for (var segmentIndex = 0; segmentIndex < blob.SegmentCount; segmentIndex++)
            {
                byte[]? segmentFrame;
                try
                {
                    segmentFrame = await segmentGrain.LoadSegmentFrameAsync(segmentIndex, cancellationToken);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    Cache.Clear();
                    _snapshotLoadFailedThisAttempt = true;
                    return false;
                }
                catch (Exception error)
                {
                    ObserveSnapshotSegmentLoadFailure(error);
                    Cache.Clear();
                    _snapshotLoadFailedThisAttempt = true;
                    _snapshotLoadFaultThisAttempt = error;
                    return false;
                }

                // Fail closed on a missing or invalid segment. Returning true
                // with a partially folded cache would present as a snapshot
                // that simply had fewer rows, and the coverage stamped above
                // would then outrun the rows actually held - which is the one
                // shape that lets coverage-gated WAL GC trim the last durable
                // copy of a prefix. Declining instead leaves OnActivateAsync
                // with !rehydrated and an empty cache, recorded as a failed
                // load, so the replay fails closed and retries rather than
                // rebuilding from a WAL the snapshot's coverage may already
                // have let the GC trim (issue #4450).
                if (segmentFrame is not { Length: > 0 })
                {
                    ObserveSnapshotSegmentMissing();
                    Cache.Clear();
                    _snapshotLoadFailedThisAttempt = true;
                    return false;
                }

                if (segmentFrame.LongLength > peakSegmentBytes)
                {
                    peakSegmentBytes = segmentFrame.LongLength;
                }

                var segmentRows = new LeafSnapshotBlob { EncodedRows = segmentFrame };
                foreach (var row in segmentRows.EnumerateRows())
                {
                    Cache.StoreRow(row.Key, row.Value);
                    if (row.Value.Timestamp > newestStamp)
                        newestStamp = row.Value.Timestamp;
                    if (row.MergeMode is { } segmentMode)
                    {
                        Cache.SetMergeMode(row.Key, segmentMode);
                    }

                    foldedRows++;
                }

                ObserveSnapshotSegmentLoaded(segmentFrame.LongLength);
            }

            ObserveSegmentedHydrationCompleted(blob.SegmentCount, foldedRows, peakSegmentBytes);
            attached = true;
        }

        if (!attached)
        {
            Cache.Clear();
            // Encoding-agnostic streaming decode. A binary blob decodes each row
            // straight into the cache with no intermediate row collection; a
            // legacy blob walks its row list exactly as before. The payload was
            // validated above, so a mid-stream parse failure is impossible here
            // and would throw rather than silently truncate the snapshot.
            foreach (var row in blob.EnumerateRows())
            {
                Cache.StoreRow(row.Key, row.Value);
                if (row.Value.Timestamp > newestStamp)
                    newestStamp = row.Value.Timestamp;
                if (row.MergeMode is { } mode)
                {
                    // Recover the durable per-key merge-mode discriminator from
                    // the checkpoint so a freeze/capture after a rehydrate-from-
                    // checkpoint (without a full WAL replay) stays mode-faithful.
                    Cache.SetMergeMode(row.Key, mode);
                }
            }
        }

        await DropRowsTransferredByACompletedSplitAsync();

        // Advance the persisted checkpoint per partition to match the
        // snapshot EXACTLY - including resetting a partition to -1 when the
        // snapshot predates that partition's checkpoint. After Cache.Clear()
        // above the in-memory cache holds ONLY the snapshot's rows, so every
        // partition's checkpoint must equal what the reloaded cache actually
        // contains for it. The old `if (perPartition[p] >= 0)` skip left an
        // uncovered partition's checkpoint AHEAD of the reloaded cache: the
        // tail replay then resumed at (checkpoint_p, head] and silently
        // skipped [0, checkpoint_p], dropping every entry the snapshot did not
        // carry. Resetting to -1 is loss-free precisely because the coverage
        // gate never trims an uncovered partition: perPartition[p] == -1 on
        // the latest blob means partition p was never snapshot-covered, so
        // ResolveDurablePinForPartition held its block pin and its full WAL
        // [0, checkpoint_p] survives - the from-zero replay rebuilds it
        // intact. (Coverage is monotonic and we always load the latest blob,
        // so an ever-covered partition would carry perPartition[p] >= 0.)
        //
        // The reset must span the leaf's WHOLE partition space, not only the
        // slots the blob happens to carry (#2404). LeafSnapshotStorageGrain's
        // HasUsableSnapshot gate is sound and deliberately NOT tightened: it
        // answers "can this blob be rehydrated at all", and must not also demand
        // full coverage, because rejecting an under-covering blob would discard
        // the sole durable copy of a prefix the coverage gate has already let
        // the WAL GC trim. Usable therefore does not mean complete, and it is
        // this consumer's job to honour that. A loop bounded by the blob's array
        // left a partition the blob carries NO SLOT for holding its old, higher
        // checkpoint over the cleared cache - the same silent skip of
        // [0, checkpoint_p] the -1 sentinel reset above exists to prevent, just
        // reached by an absent slot rather than a present one. Two shapes reach
        // it: a legacy blob with a null array (multi-partition WALs predate the
        // per-partition field, whose own doc notes the scalar describes
        // partition 0 only), and a blob captured before WalPartitions was raised
        // (the leaf's own checkpoint array never shrinks, so it is strictly
        // longer). An absent slot is exactly as uncovered as a -1 one, so the
        // same loss-free argument applies unchanged:
        // DurableSnapshotCoverageForPartition reports -1 outside the recorded
        // coverage array, so the partition held a Zero block pin and its full
        // WAL survives for the from-zero replay.
        var perPartition = blob.SnapshotOffsetsByPartition;
        var blobSlots = perPartition is { Length: > 0 } ? perPartition.Length : 0;
        var resetSlots = Math.Max(
            Math.Max(blobSlots, state.State.ProjectionCheckpointOffsetsByPartition?.Length ?? 0),
            Math.Max(1, hydrationOptions.WalPartitions));
        for (var p = 0; p < resetSlots; p++)
        {
            // A slot the blob carries is authoritative. Beyond its array the
            // blob claims nothing, so partition 0 falls back to the legacy
            // scalar (which describes partition 0 alone) and every other
            // partition is uncovered, hence -1.
            var covered = p < blobSlots
                ? perPartition![p]
                : (p == 0 ? blob.ScalarOffsetOrSentinel() : -1L);
            // Frozen-leaf livelock detector (#2220). When this partition's
            // durable checkpoint sits AHEAD of the snapshot offset we are
            // about to write, the leaf is activating with a durable
            // checkpoint the snapshot does not cover - the snapshot froze
            // behind the checkpoint (an over-budget leaf that never captured
            // a fresh one). The rollback below is still REQUIRED for cache
            // coherence (the Cache.Clear above dropped the (snapshot,
            // checkpoint] rows, so the tail replay MUST resume from the
            // snapshot offset to rebuild them; keeping the higher checkpoint
            // over the cleared cache would silently skip them). But without
            // banking fresh coverage this activation, the leaf reloads the
            // same stale snapshot next activation and rolls this partition
            // back forever - a livelock whose WAL pin never lifts. Latch the
            // deficit so the first post-replay checkpoint flush captures a
            // snapshot covering the re-advanced checkpoint off the periodic
            // cadence (which a short over-budget activation never reaches)
            // and off the deactivation deadline. Only a genuine lowering of
            // a real (>= 0) prior checkpoint counts: resetting an uncovered
            // partition to -1 is the loss-free reset the coverage gate
            // already guarantees, not a deficit, and the ordinary cadence
            // handles a busy partition that merely advanced past its
            // coverage.
            if (covered >= 0 && covered < GetPersistedCheckpointForPartition(p))
            {
                _snapshotCoverageDeficitAtActivation = true;
            }
            SetPersistedCheckpointForPartition(p, covered);
        }

        // Invalidate the digest so EnsureProjectionHashInitialized's
        // lazy backfill path recomputes the canonical full-walk hash
        // over the rehydrated cache. The chained internal-node fold
        // depends on this hash matching the canonical full-walk hash
        // bit-for-bit; recomputing from scratch is the only way to
        // guarantee equivalence with a from-zero replay.
        state.State.ProjectionHash = null;
        AdoptUnappliedReplayRecords(blob);
        AdoptDeletesUnderRows(blob);
        AdoptClock(blob, newestStamp);
        _copiesUnderRows = blob.CopiesUnderRows is { Count: > 0 } copies ? new(copies) : null;
        _unplacedChanges = blob.UnplacedChanges is { Count: > 0 } unplaced ? new(unplaced, StringComparer.Ordinal) : null;
        _rowsOfOtherShards = blob.RowsOfOtherShards is { } others ? [.. others] : null;
        for (var p = 0; p < (blob.CarriedPreparesUpTo?.Length ?? 0); p++)
            RaiseCarriedPreparesUpTo(p, blob.CarriedPreparesUpTo![p]);
        AdoptBatchesOpenElsewhere(blob.BatchesOpenElsewhere, blob.StampsOfBatchesOpenElsewhere);
        AdoptSettledAtBirth(blob.SettledAtBirth, Named(blob.BatchesOpenElsewhere));
        AdoptSettledChanges(blob.SettledChangesOfDeletedKeys, blob.SettledChangesInRows);
        AdoptWitnesses(blob.UnstoredWitnesses);
        _rowsBelowOpenDeletes = blob.RowsBelowOpenDeletes is { Count: > 0 } below ? new(below, StringComparer.Ordinal) : null;

        // Drop the cached XxHash128 hasher so the next contribution
        // allocates a fresh instance. Mirrors the rebuild seam in
        // BPlusLeafGrain.ProjectionAdmin.cs - keeps the rehydrated
        // activation indistinguishable from a fresh activation.
        DisposeProjectionHasher();

        // Carry the snapshot's persisted byte total forward so the next
        // per-persist byte-footprint publish reflects the rehydrated
        // snapshot footprint without re-reading the snapshot grain.
        _lastCapturedSnapshotBytes = blob.SnapshotBytes;

        if (_warmCacheHydrations == 1)
        {
            _warmCacheOriginOffsets = blob.SnapshotOffsetsByPartition;
            _warmCacheOriginScalar = blob.ScalarOffsetOrSentinel();
        }
        return true;
    }

    /// <summary>
    /// Removes from a just-rehydrated cache the rows a completed split moved to its
    /// sibling (issue #5756). A snapshot captured before the split still holds them,
    /// and nothing else removes them: replay never re-applies a key outside the
    /// declared span, so they would sit out of span, counted on two leaves. Only rows
    /// at or above the completed split's key are dropped, and only while the leaf no
    /// longer declares that key - the sibling holds every one of them, because the
    /// split completes only after it has transferred them. The steady state -
    /// no completed split, or no row at or above its key - costs one check and
    /// hydrates nothing.
    /// <para>
    /// An unfinished bulk append can still have to hand over some of these rows, and only the shard root knows of it
    /// (issue #7048). While it does, or does not answer, all of them stay: <see cref="DropRowsAboveRangeAsync"/>
    /// removes them later, before the leaf is counted or scanned.
    /// </para>
    /// </summary>
    private async Task DropRowsTransferredByACompletedSplitAsync()
    {
        if (state.State.SplitKey is not { } splitKey
            || HasInterruptedSplit
            || state.State.HighKeyExclusive is not { } high
            || string.CompareOrdinal(high, splitKey) > 0
            || !Cache.HasKeyAtOrAboveWithoutHydrating(splitKey)
            || await MayOweRowsToABulkAppendAsync())
        {
            return;
        }

        // Rows that are set aside stay (issue #7087).
        var keptFrom = state.State.NextLeafBegan is { Length: > 0 } began ? began : null;
        if (keptFrom is not null && string.CompareOrdinal(splitKey, keptFrom) >= 0)
            return;
        List<string>? transferred = null;
        foreach (var (key, _) in Cache.EnumerateRange(splitKey, keptFrom))
        {
            (transferred ??= []).Add(key);
        }

        if (transferred is null)
        {
            return;
        }

        foreach (var key in transferred)
        {
            Cache.Remove(key);
        }
    }

    /// <summary>
    /// Set by the most recent <see cref="TryRehydrateFromSnapshotAsync"/> when it
    /// declined because a snapshot could not be loaded - a storage fault, a
    /// cancelled load, an unreadable payload, or a missing or unreadable segment -
    /// as opposed to there being no snapshot at all (issue #4450). Read by the
    /// activation replay's start decision (<see cref="LeafReplayStartPolicy"/>),
    /// which fails the replay closed rather than cold-replaying, because the WAL
    /// prefix the snapshot covered may survive only in the snapshot that failed.
    /// </summary>
    private bool _snapshotLoadFailedThisAttempt;

    /// <summary>
    /// The fault behind <see cref="_snapshotLoadFailedThisAttempt"/>, when there
    /// was one, carried as the inner exception of a fail-closed replay.
    /// </summary>
    private Exception? _snapshotLoadFaultThisAttempt;

    /// <summary>
    /// Best-effort probe: has any WAL partition's oldest still-readable
    /// offset advanced past <c>0</c> (i.e. has the WAL GC trimmed a prefix)?
    /// Used by <see cref="TryRehydrateFromSnapshotAsync"/> to decide whether
    /// a snapshot at or behind the persisted checkpoint is the sole durable
    /// copy of a trimmed prefix (rehydrate) or redundant against an intact
    /// WAL (decline). Mirrors the #945 fall-off guard's coordinator
    /// resolution (<c>{treeId}/{partition}</c>, <c>GetTailOffsetAsync</c>).
    /// A coordinator failure is swallowed and treated as "not trimmed" for
    /// that partition: the caller then declines the at/behind snapshot and
    /// the normal WAL replay (plus the #945 guard) still protects against
    /// loss.
    /// <para>
    /// Each partition is probed independently (issue #2082). A single
    /// faulting coordinator previously aborted the whole probe, so one slow
    /// partition reported the entire tree as untrimmed even when later
    /// partitions had advanced tails - and because this probe is itself a
    /// grain call into the tree being replayed, it is most likely to fault
    /// on exactly the saturated tree where declining costs a full replay
    /// from offset zero. That made the decline self-reinforcing. Faults are
    /// now confined to the partition that raised them.
    /// </para>
    /// <para>
    /// The decline itself is deliberately unchanged: "could not probe" and
    /// "probed everything, all genuinely zero" both return
    /// <see langword="false"/>, because a probe that could not prove a
    /// prefix was trimmed must never be read as proof that it was. The
    /// distinction is surfaced in the log rather than in the return value,
    /// so durability semantics are identical and only the diagnosis
    /// improves.
    /// </para>
    /// </summary>
    private async Task<bool> AnyPartitionWalPrefixTrimmedAsync(CancellationToken cancellationToken)
    {
        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId))
            return false;

        int partitionCount;
        try
        {
            var resolved = await GetOptionsAsync();
            partitionCount = Math.Max(1, resolved.WalPartitions);
        }
        catch (Exception ex)
        {
            // Without the partition count there is nothing to probe, so this
            // one genuinely ends the probe rather than a single partition.
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId}: could not resolve the WAL partition count for tree '{TreeId}', so the "
                + "prefix-trimmed probe could not run and the snapshot rehydrate declines. If this repeats, "
                + "the leaf is replaying its whole WAL window on every activation.",
                context.GrainId,
                treeId);
            return false;
        }

        var unprobed = 0;
        Exception? firstFault = null;
        for (var partition = 0; partition < partitionCount; partition++)
        {
            try
            {
                var coordinator = grainFactory.GetGrain<ILeafReplayCoordinatorGrain>(
                    $"{treeId}/{partition}");
                var tail = await coordinator.GetTailOffsetAsync(cancellationToken);
                if (tail > 0)
                    return true;
            }
            catch (OperationCanceledException)
            {
                // The activation is going away; further probes cannot help.
                return false;
            }
            catch (Exception ex)
            {
                // Confine the fault to this partition and keep probing: a
                // later partition may well have a trimmed prefix, and missing
                // it costs a full replay.
                unprobed++;
                firstFault ??= ex;
            }
        }

        if (unprobed > 0)
        {
            ResolveLogger()?.LogWarning(
                firstFault,
                "Leaf {GrainId}: {Unprobed} of {Partitions} WAL partition(s) of tree '{TreeId}' could not be "
                + "probed for a trimmed prefix, and no probed partition reported one, so the snapshot "
                + "rehydrate declines and this activation replays from the oldest readable offset. This is a "
                + "safe outcome but an expensive one, and it is NOT evidence that no prefix was trimmed - the "
                + "unprobed partitions are simply unknown. Repeats on a saturated tree are self-reinforcing, "
                + "because the probe is itself a call into the tree being replayed.",
                context.GrainId,
                unprobed,
                partitionCount,
                treeId);
        }

        return false;
    }

    /// <inheritdoc />
    public Task ForceDeactivateAsync()
    {
        // Test-only deactivation seam. Wraps the protected
        // Grain.DeactivateOnIdle() extension so integration tests can
        // drive activation-time rehydration end-to-end without relying
        // on the silo's idle-collection scheduler. The runtime
        // schedules the deactivation after the current grain turn
        // completes; the caller must briefly wait (e.g. a short delay
        // or a poll loop on a fresh activation) before observing the
        // post-rehydrate activation. We cannot block here without
        // deadlocking: OnDeactivateAsync can only run once this turn
        // ends.
        this.DeactivateOnIdle();
        return Task.CompletedTask;
    }
}
