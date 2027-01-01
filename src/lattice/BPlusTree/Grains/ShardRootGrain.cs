using System.Diagnostics;
using System.IO;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.ObjectPool;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Storage;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The root grain for a single shard. Lazily creates the first leaf and
/// handles root splits by creating a new internal root above the old one.
/// Key format: <c>{treeId}/{shardIndex}</c>.
/// </summary>
/// <remarks>
/// Pinned to random placement rather than the Orleans default
/// (resource-optimised placement). A tree's shard roots are activated in one
/// burst from whichever silo hosts the caller's <c>[StatelessWorker]</c>
/// <see cref="LatticeGrain"/>, faster than silo load statistics refresh, so
/// every silo scores alike and the default's local-silo preference places the
/// whole burst on that one silo. Nothing migrates the activations afterwards,
/// so the shard roots stay concentrated there for the tree's life. Random
/// placement spreads them regardless of how stale the statistics are
/// (#3348). <see cref="WalShardGrain"/> is pinned for the same reason.
/// </remarks>
[Orleans.Placement.RandomPlacement]
internal sealed partial class ShardRootGrain(
    IGrainContext context,
    [PersistentState(TopologySeedPersist.ShardRootStateName, LatticeOptions.StorageProviderName)] IPersistentState<ShardRootState> state,
    IGrainFactory grainFactory,
    LatticeOptionsResolver optionsResolver,
    ILogger<ShardRootGrain> logger,
    MutationObserverDispatcher mutationObservers) : IShardRootGrain, IGrainBase
{
    IGrainContext IGrainBase.GrainContext => context;

    /// <summary>
    /// Resolves metric provenance, publishes the scan-page leaf-read outcome
    /// arms at zero, then runs the
    /// one-time activation repair for a persisted <c>RootIsLeaf</c> flag baked
    /// <c>true</c> over an internal root (issue 899 / issue 1883). Returns a
    /// completed task when both provenance and repair complete synchronously. See
    /// <c>ShardRootGrain.RootFlagHeal.cs</c> for why activation is the seam.
    /// <para>
    /// <b>The primes precede every repair branch</b> (issue
    /// #2809, extended to the stall phase arms by issue #2952). Priming from
    /// activation rather than from the read path is what makes the series
    /// workload-independent: it exists for every <c>(tree, shard)</c>
    /// that has activated, whether or not a scan has ever run against it, so an
    /// absent series means the build does not carry the instrument and nothing
    /// else. Priming from a traffic-gated site cannot say that - see
    /// <see cref="PrimeScanPageLeafReadOutcomes"/> for the full argument and for
    /// why the read path still primes as well.
    /// </para>
    /// <para>
    /// They sit above <see cref="HealBakedRootIsLeafFlagAsync"/> rather than inside
    /// it because that method returns early on three separate branches, and a prime
    /// below any of them would be exactly the defect this moved away from. It does
    /// not disturb the allocation pin that
    /// <c>ShardRootGrainRootFlagHealTests.Activation_allocates_no_task_when_there_is_nothing_to_repair</c>
    /// holds: that pin is a reference-identity check on the returned task, and
    /// priming is synchronous and returns nothing.
    /// </para>
    /// </summary>
    async Task IGrainBase.OnActivateAsync(CancellationToken cancellationToken)
    {
        _metricTreeId = await optionsResolver.ResolveMetricTreeIdAsync(TreeId);
        PrimeScanPageLeafReadOutcomes();
        PrimeScanPageStallPhases();
        PrimeScanPageZeroProgressOutcomes();
        PrimeScanChainRegressions();
        PrimeOptimisticReadOutcomes();
        ArmBulkIdleCloseOnActivation();
        ResumeRetiredStorageReleaseOnActivation();
        await HealBakedRootIsLeafFlagAsync();
    }

    async Task IGrainBase.OnDeactivateAsync(DeactivationReason reason, CancellationToken cancellationToken)
    {
        // Coalesced dirty-leaf flush on clean shutdown: ensure any pending
        // in-memory marks reach storage so the next activation observes
        // the same dirty-set the compaction coordinator already expects.
        // Best-effort - a failure here is logged inside the helper and
        // the next routed Delete will re-mark the leaf.
        await FlushPendingDirtyMarksOnDeactivateAsync(cancellationToken);

        // Persist the leaf-access Markov chain so the next activation - which,
        // after a silo restart, is exactly when leaf caches are coldest - has a
        // ranking to pre-warm from. Best-effort; failures are logged inside.
        await FlushLeafAccessModelOnDeactivateAsync(cancellationToken);
    }

    private string? _treeId;
    private string TreeId => _treeId ??= ComputeTreeId();
    private string? _metricTreeId;
    private string MetricTreeId => _metricTreeId ?? optionsResolver.GetMetricTreeId(TreeId);

    private bool? _internalOriginEnforced;

    /// <summary>
    /// Defense-in-depth internal-origin assertion (issue #1103): refuses a direct
    /// external grain call to this internal shard grain that would bypass the
    /// <c>ILattice</c> facade's access gate. A no-op unless the authorization
    /// layer's capability-stripping filter is registered (signalled by the
    /// <see cref="LatticeInternalOriginEnforcementMarker"/> sentinel); a no-auth
    /// cluster, or one with a custom gate but no filter, pays nothing. When active,
    /// every legitimate caller (the facade, replication-apply, structural
    /// maintenance, the atomic-write saga, and bulk-load) is silo-sourced and
    /// carries the re-derived internal-origin marker, so only a direct external
    /// client call is rejected.
    /// </summary>
    private void EnsureInternalOrigin(LatticeOperation operation)
    {
        _internalOriginEnforced ??=
            context.ActivationServices.GetService<LatticeInternalOriginEnforcementMarker>() is not null;
        if (_internalOriginEnforced is true)
        {
            LatticeInternalOriginContext.EnsureInternalGrainOrigin(TreeId, operation);
        }
    }
    private string ComputeTreeId()
    {
        var key = context.GrainId.Key.ToString()!;
        var (slash, _) = ParseShardGrainKey(key);
        return key[..slash];
    }

    /// <summary>
    /// Validates the activation key and returns the separator position and
    /// parsed shard index. Throws <see cref="InvalidOperationException"/> for
    /// any malformed shape (empty key, missing separator, leading slash,
    /// trailing slash, non-integer suffix, negative shard index) so callers
    /// see a typed validation failure rather than a low-level
    /// <see cref="ArgumentOutOfRangeException"/> /
    /// <see cref="FormatException"/> or a silently misparsed value that
    /// mis-tags metrics and corrupts routing. Mirrors the contract already
    /// enforced by <c>WalShardGrain</c> and
    /// <c>LeafReplayCoordinatorGrain</c>.
    /// </summary>
    /// <remarks>
    /// Returns the slash position rather than allocating the
    /// <c>{treeId}</c> substring so callers that only need the shard index
    /// (<c>ShardIndex</c>, <c>MyShardIndex</c>) pay zero string allocations.
    /// <c>ComputeTreeId</c> slices once and caches the result.
    /// </remarks>
    private static (int slash, int shardIndex) ParseShardGrainKey(string key)
    {
        if (string.IsNullOrEmpty(key))
            throw new InvalidOperationException(
                $"{nameof(ShardRootGrain)} activation key is empty; expected '{{treeId}}/{{shardIndex}}'.");
        var slash = key.LastIndexOf('/');
        if (slash <= 0 || slash >= key.Length - 1)
            throw new InvalidOperationException(
                $"{nameof(ShardRootGrain)} activation key '{key}' is not in the expected '{{treeId}}/{{shardIndex}}' format.");
        if (!int.TryParse(
                key.AsSpan(slash + 1),
                System.Globalization.NumberStyles.Integer,
                System.Globalization.CultureInfo.InvariantCulture,
                out var shardIndex)
            || shardIndex < 0)
        {
            throw new InvalidOperationException(
                $"{nameof(ShardRootGrain)} activation key '{key}' has a non-integer or negative shard index suffix.");
        }
        return (slash, shardIndex);
    }

    private ResolvedLatticeOptions? _cachedOptions;

    /// <summary>
    /// Consecutive failures a coalescing flush loop tolerates before suspending
    /// itself for the remainder of the activation.
    /// <para>
    /// Both flush loops re-arm on failure and would otherwise retry for the life of
    /// the activation. That is correct for a transient fault and useless for a
    /// permanent one: a shard root whose in-memory ETag no longer matches its stored
    /// row fails identically on every tick, and no number of retries repairs it.
    /// Issue 2419 measured that shape in production - thirteen shard roots retrying
    /// on a 30 s cadence with a byte-identical ETag for over twenty-five minutes.
    /// </para>
    /// <para>
    /// Five is deliberately generous relative to the cause it bounds. At the 30 s
    /// leaf-access cadence it spends about two and a half minutes before giving up,
    /// which rides out a storage blip comfortably, while at the 50 ms dirty-leaf
    /// cadence it costs a quarter of a second. Suspension never discards pending
    /// work: the in-memory state is retained, the deactivation flush still attempts
    /// a final best-effort write, and both subsystems document their own recovery
    /// (dirty marks are re-discovered by the chain-walk fallback, and the
    /// leaf-access model rebuilds from live traffic).
    /// </para>
    /// <para>
    /// Suspension bounds wasted writes and makes the condition visible. On its own it
    /// is not a repair: a grain timer does not extend an activation's lifetime
    /// (<c>GrainTimerCreationOptions.KeepAlive</c> defaults to <see langword="false"/>),
    /// so stopping the loop does not by itself hasten collection, and a shard root
    /// held active by inbound traffic would stay stuck until it was collected and a
    /// later activation re-read its state. <see cref="ReportFlushRetriesSuspended"/>
    /// therefore requests that deactivation itself when - and only when - the
    /// terminating failure is a version conflict, which is the one class that a fresh
    /// activation is guaranteed to clear.
    /// </para>
    /// </summary>
    internal const int MaxConsecutiveFlushFailures = 5;

    /// <summary>
    /// Reports a coalescing flush loop suspending itself after
    /// <see cref="MaxConsecutiveFlushFailures"/> consecutive failures. Emits the
    /// operator-visible warning and the metric, and - when the terminating failure is
    /// a version conflict - requests deactivation so a later activation re-reads the
    /// stored row and its current ETag. The caller disposes its own timer and latches
    /// its own suspension flag.
    /// </summary>
    /// <param name="kind">The loop that gave up, used as the metric's kind tag.</param>
    /// <param name="ex">The failure observed on the final attempt.</param>
    /// <remarks>
    /// <para>
    /// The tenant dimension is named inline via
    /// <see cref="LatticeTenantLabel.ForTree(string)"/> rather than taken from the
    /// activation-cached tag set, matching <c>LeafAccessMetricTags()</c>: the site
    /// fires at most twice per activation, so the allocation is immaterial, and
    /// naming it here keeps it directly verifiable by the tenant-dimension hygiene
    /// gate instead of needing an allow-list entry.
    /// </para>
    /// <para>
    /// <b>Why suspension alone was not enough.</b> Issue 2419 bounded the wasted
    /// writes and made the condition visible, and stopped there - deliberately, and
    /// it said so: stopping a grain timer does not extend or shorten an activation's
    /// lifetime, so a shard root held active by inbound traffic stayed stuck
    /// indefinitely, with every write from it failing and its own warning saying
    /// "pending state will not reach storage until it is re-read" while nothing
    /// re-read it. A live container showed both halves of that: two vector-membership
    /// shard roots suspended their leaf-access loops within six minutes of each
    /// other, each after six identical version conflicts against a byte-identical
    /// ETag, and neither ever logged a recovery.
    /// </para>
    /// <para>
    /// <b>Deactivating is the repair, and it discards nothing.</b> A version conflict
    /// means this activation's ETag no longer matches the stored row, so nothing it
    /// writes can ever be accepted again - the pending state is already unreachable,
    /// and the deactivation flush that follows would fail on the same conflict. What
    /// deactivation adds is the re-read: the next activation loads the stored row and
    /// its current ETag, and writes succeed again. Both subsystems already document
    /// their own recovery from a lost window (dirty marks are re-discovered by the
    /// chain-walk fallback; the leaf-access model rebuilds from live traffic), so the
    /// cost is a colder shard, never a wrong answer.
    /// </para>
    /// <para>
    /// <b>Only a version conflict deactivates.</b> A transient storage fault is not
    /// repaired by a fresh activation - it would re-fail on the same storage - so
    /// tearing down an otherwise-serving shard root for one would trade a bounded
    /// write stall for an availability cost, and could recycle every shard root on a
    /// tree at once while the fault lasted. Those keep the pre-existing behaviour:
    /// suspend, report, and stay up.
    /// </para>
    /// <para>
    /// <b>The exception type is the whole discriminator. Never gate this on the
    /// etag properties.</b> <see cref="InconsistentStateException.StoredEtag"/> and
    /// <see cref="InconsistentStateException.CurrentEtag"/> look like a way to
    /// confirm a real mismatch, and they are not: <c>AdoNetGrainStorage</c> - the
    /// provider this repository's own deployments register - raises every conflict
    /// through the message-only constructor and never populates either property.
    /// Measured on a real deployment, <b>0 of 134</b> version conflicts carried a
    /// non-empty etag, including conflicts on rows that plainly existed
    /// (<c>ETag=245</c>, <c>ETag=164</c>, <c>ETag=7718</c>); see
    /// <see cref="TopologySeedPersist"/>, which documents the same measurement for
    /// the same reason. Adding <c>&amp;&amp; !string.IsNullOrEmpty(ex.StoredEtag)</c>
    /// here therefore reads as a tightening and acts as a disabling: the condition
    /// is false for every conflict AdoNet can raise, so no shard root would ever be
    /// deactivated and this repair would silently become dead code. The
    /// <c>ETag=NNN</c> that does appear is part of the provider's message text - the
    /// version the rejected write carried - not a property, and must not be parsed.
    /// </para>
    /// <para>
    /// For the same reason this condition is <em>not</em> named for a damaged or
    /// absent etag. What it detects is a conflict that repeated to the ceiling, which
    /// on an established row means another writer advanced it and this activation's
    /// cached version can no longer be accepted by any retry. That is an ordinary
    /// stale-state conflict - the #1560 fail-loud contract working - and the repair
    /// is to re-read, not to repair anything.
    /// </para>
    /// </remarks>
    private void ReportFlushRetriesSuspended(string kind, Exception ex)
    {
        var permanentConflict = ex is InconsistentStateException;

        logger.LogWarning(ex,
            "Shard {ShardKey} suspended its {FlushKind} flush loop after {FailureCount} consecutive failures; retries are stopped for this activation and pending state will not reach storage until it is re-read. A repeating version conflict here means another writer advanced this grain's stored row, so this activation's cached version can no longer be accepted by any retry. Deactivation requested to force that re-read: {DeactivationRequested}.",
            context.GrainId.Key.ToString(), kind, MaxConsecutiveFlushFailures, permanentConflict);

        LatticeMetrics.ShardRootFlushRetriesSuspended.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagShard, ShardIndex),
            new KeyValuePair<string, object?>(LatticeMetrics.TagKind, kind),
            LatticeTenantLabel.ForTree(TreeId));

        if (!permanentConflict)
        {
            return;
        }

        try
        {
            // Scheduled for after the current turn, so this neither blocks nor
            // re-enters. Wrapped because a unit test with a substituted
            // IGrainContext has no runtime to schedule against, and the suspension
            // path must stay exercisable there - matching how both flush timers are
            // armed. Fence immediately, but keep callbacks runnable until all
            // admitted point and batch writes have drained (#3546).
            RequestDeactivationFencingPointWrites();
        }
        catch (Exception deactivateFailure)
        {
            logger.LogDebug(deactivateFailure,
                "Could not request deactivation of shard {ShardKey} after a permanent version-conflict flush suspension (likely a test harness without a grain runtime); the activation stays up and its writes keep failing until it is collected.",
                context.GrainId.Key.ToString());
        }
    }

    /// <summary>
    /// Returns the effective options for this tree. Cached for the grain's
    /// lifetime. Structural sizing is sourced from the tree registry pin;
    /// non-structural fields flow through from <see cref="LatticeOptions"/>.
    /// </summary>
    private ValueTask<ResolvedLatticeOptions> GetOptionsAsync() =>
        _cachedOptions is not null
            ? new ValueTask<ResolvedLatticeOptions>(_cachedOptions)
            : ResolveOptionsSlowAsync();

    private async ValueTask<ResolvedLatticeOptions> ResolveOptionsSlowAsync() =>
        _cachedOptions = await optionsResolver.ResolveAsync(TreeId);

    private static readonly ObjectPool<Stack<GrainId>> StackPool =
        new DefaultObjectPoolProvider().Create(new StackPoolPolicy());

    private sealed class StackPoolPolicy : PooledObjectPolicy<Stack<GrainId>>
    {
        public override Stack<GrainId> Create() => new();
        public override bool Return(Stack<GrainId> obj) { obj.Clear(); return true; }
    }

    private const int MaxRetries = 2;

    /// <summary>
    /// The first delay before retrying a write that was refused by a leaf
    /// mid-retirement, and the floor of the exponential ramp.
    /// <para>
    /// Every other exception on the retry path is a genuine transient fault
    /// whose recovery is driven by Orleans, so retrying immediately is right.
    /// <see cref="LeafRetiredException"/> is different in kind: it is thrown by
    /// a leaf the reclaim pass has latched closed, and it clears only when that
    /// pass moves the leaf's routing entry. Retrying with no delay issues every
    /// attempt inside that window, against the same latched leaf, because
    /// routing does not move until the pass moves it - so a bounded, transient
    /// condition would surface to the caller as a hard failure almost every
    /// time it was hit.
    /// </para>
    /// <para>
    /// Sizing the wait needs the true width of that window, which is wider than
    /// a single hop. The latch is taken in <c>TryBeginRetirementAsync</c>,
    /// which returns <em>before</em> the sibling-chain CAS, so the window opens
    /// there and closes only when routing moves. It spans
    /// <c>TryUnlinkSuccessorAsync</c> (one grain call to the predecessor) and
    /// then <c>RetireRoutingAsync</c>, whose <c>RemoveChildAsync</c> call to the
    /// parent is itself retried up to <see cref="MaxRetries"/> times. The floor
    /// is therefore two grain calls, and the ceiling includes a whole nested
    /// retry loop - not the one hop an earlier revision of this comment
    /// claimed.
    /// </para>
    /// <para>
    /// The write side must be allowed to outlast that worst case, and a count
    /// of short attempts cannot be sized against it without silently coupling
    /// two budgets that know nothing about each other. So this path is bounded
    /// by a deadline (<see cref="LatticeOptions.LeafRetirementRetryDeadline"/>)
    /// rather than by <see cref="MaxRetries"/>, and that deadline carries the
    /// full derivation.
    /// </para>
    /// <para>
    /// <b>The ramp is what keeps the deadline affordable.</b> A fixed short
    /// delay across a deadline measured in seconds is a retry storm: every
    /// attempt is certain to be rejected, and the storm contends the very
    /// grain calls the fold needs to make progress, so waiting longer makes
    /// the latch last longer - positive feedback, and the backoff chosen to
    /// survive a slow fold becomes a mechanism for causing one. Doubling from
    /// this floor to <see cref="LeafRetirementBackoffCeiling"/> keeps the
    /// common short latch responsive while cutting the call volume of a long
    /// one by nearly an order of magnitude.
    /// </para>
    /// <para>
    /// <b>The jitter is not decoration.</b> Concurrent writers that all take
    /// an identical delay synchronise into lockstep waves and arrive together,
    /// which is the worst possible arrival pattern for the thing they are
    /// waiting on. Spreading each delay decorrelates them.
    /// </para>
    /// <para>
    /// That is not a self-block, and the reason is worth stating because it is
    /// the obvious objection. This wait is only ever taken on
    /// <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> dispatch
    /// paths - <c>SetManyAsync</c> and its predicated variant - whose turns do
    /// not hold the shard-root activation exclusively. The reclaim fold
    /// therefore continues to make progress during the delay and clears the
    /// latch, which is what makes waiting the right response. A
    /// non-interleaved write path cannot observe this exception at all,
    /// because it cannot overlap <c>ReclaimEmptyLeavesAsync</c> in the first
    /// place; the clause is kept uniformly at every retry site so it stays
    /// correct if another method is marked interleaving later.
    /// </para>
    /// </summary>
    private static readonly TimeSpan LeafRetirementBackoffFloor = TimeSpan.FromMilliseconds(5);

    /// <summary>
    /// The ceiling of the leaf-retirement backoff ramp. Bounds how coarse the
    /// polling of a long-held latch becomes, so a write never waits much
    /// beyond this past the moment the latch actually clears.
    /// </summary>
    private static readonly TimeSpan LeafRetirementBackoffCeiling = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// The leaf-retirement retry deadline in force for this shard's tree.
    /// <para>
    /// Read from the activation's cached options so the retry path stays
    /// synchronous; before the first resolution completes it falls back to the
    /// default, which is the correct value for every tree that does not
    /// override it. See <see cref="LatticeOptions.LeafRetirementRetryDeadline"/>
    /// for the derivation of that default and the inequality it satisfies.
    /// </para>
    /// </summary>
    private TimeSpan LeafRetirementRetryDeadline =>
        _cachedOptions?.LeafRetirementRetryDeadline ?? LatticeOptions.DefaultLeafRetirementRetryDeadline;

    /// <summary>
    /// Decides whether a failed leaf dispatch should be retried. Ordinary
    /// transient faults stay bounded by <see cref="MaxRetries"/> attempts,
    /// because each one is an independent failure and retrying forever would
    /// hide a real outage. <see cref="LeafRetiredException"/> is bounded by
    /// <see cref="LatticeOptions.LeafRetirementRetryDeadline"/> instead, so the
    /// write side is sized against the reclaim fold's worst case rather than
    /// against an unrelated attempt budget.
    /// </summary>
    private static bool ShouldRetryLeafDispatch(Exception ex, int attempt, DateTime deadlineUtc) =>
        ex is LeafRetiredException
            ? DateTime.UtcNow < deadlineUtc
            : (ex is OrleansException or TimeoutException or IOException || IsRetriedStorageFault(ex)) && attempt < MaxRetries;

    /// <summary>
    /// Whether <paramref name="ex"/> is a WAL storage-fault refusal (issue #6863) or a
    /// refused-before-work WAL shard refusal (issue #6865) whose cause this retry already
    /// covered before the WAL shard began translating it: a
    /// <see cref="TimeoutException"/>, such as the issue #5810 phase-2 refusal, the flush,
    /// drain or preflight deadline, a leaf's replay-barrier wait budget
    /// (<see cref="LatticeSaturationSource.ReplayPermitAdmission"/> with the deadline inside), or an <see cref="IOException"/>. Translating the fault for
    /// callers changes what they see, not how often the shard root retries it. A host
    /// shutdown is reported as <see cref="LatticeShuttingDownException"/> instead and is not
    /// retried here, because the caller should abandon the silo.
    /// </summary>
    internal static bool IsRetriedStorageFault(Exception ex) =>
        ex is LatticeSaturatedException
        {
            SaturationSource: LatticeSaturationSource.WalStorageFault
                or LatticeSaturationSource.WalShardRefusal
                or LatticeSaturationSource.WalAdmission
                or LatticeSaturationSource.ReplayPermitAdmission,
            InnerException: TimeoutException or IOException,
        };

    /// <summary>
    /// Waits out a leaf retirement window before a retry, and returns
    /// immediately for every other retryable fault. Returns <c>true</c> when
    /// the caller should retry without consuming its ordinary attempt budget,
    /// which keeps the <see cref="LeafRetiredException"/> deadline independent
    /// of <see cref="MaxRetries"/>.
    /// </summary>
    private async Task<bool> BackOffIfLeafRetiredAsync(Exception ex, int retiredAttempts, DateTime deadlineUtc)
    {
        if (ex is not LeafRetiredException) return false;

        using var routingMutation = EnterRoutingMutation();
        var remaining = deadlineUtc - DateTime.UtcNow;
        if (remaining <= TimeSpan.Zero) return false;

        var delay = NextLeafRetirementDelay(retiredAttempts, remaining);

        logger.LogDebug(
            "Shard {ShardIndex} of tree '{TreeId}' had a write refused by a leaf mid-retirement; waiting {BackoffMs}ms for the reclaim fold to clear the latch before retrying.",
            MyShardIndex,
            TreeId,
            delay.TotalMilliseconds);

        await Task.Delay(delay);
        return true;
    }

    /// <summary>
    /// Computes the next leaf-retirement backoff: an exponential ramp from
    /// <see cref="LeafRetirementBackoffFloor"/> to
    /// <see cref="LeafRetirementBackoffCeiling"/>, spread by up to half its own
    /// width to decorrelate concurrent writers, and never longer than the
    /// deadline has left to run.
    /// </summary>
    private static TimeSpan NextLeafRetirementDelay(int attempt, TimeSpan remaining)
    {
        // Cap the shift before it is applied: attempt is unbounded on this
        // path (the deadline bounds it, not a count), and shifting past the
        // width of the operand is undefined rather than saturating.
        var doublings = Math.Min(attempt, 8);
        var scaled = LeafRetirementBackoffFloor.TotalMilliseconds * (1 << doublings);
        var capped = Math.Min(scaled, LeafRetirementBackoffCeiling.TotalMilliseconds);

        // Full jitter over the lower half keeps the ramp's shape while
        // ensuring two writers that entered together do not leave together.
        var jittered = capped * (0.5 + (Random.Shared.NextDouble() * 0.5));

        var delay = TimeSpan.FromMilliseconds(jittered);
        return delay < remaining ? delay : remaining;
    }

    /// <summary>
    /// Per-activation gate that serialises every shard-root
    /// <c>state.WriteStateAsync()</c> call. <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.SetManyAsync"/>
    /// is annotated <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for throughput, which
    /// allows two concurrent <c>SetManyAsync</c> turns on the same activation to
    /// race the underlying <c>WriteStateAsync</c>
    /// call. The second writer observes a stale etag and the storage provider
    /// throws <see cref="Orleans.Storage.InconsistentStateException"/> -
    /// the exact "Etag mismatch during Update" signal the U9g real-Azure
    /// ladder captured against the shard-root state. The gate guards
    /// storage only, not compute: callers continue to do their sort /
    /// route / lookup work in parallel, only the single storage write
    /// is serialised. Every shard-root persistence site routes through
    /// <see cref="WriteShardStateAsync"/> so admin paths (split,
    /// shadow-forward, bulk-load, lifecycle, dirty-leaves) cannot
    /// collide with a concurrent <c>SetManyAsync</c> turn either.
    /// </summary>
    private readonly SemaphoreSlim _stateWriteGate = new(1, 1);

    /// <summary>
    /// Per-activation gate that serialises the full root-promotion
    /// sequence (Phase 1 persist of <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.PendingPromotion"/>
    /// + cross-grain <c>InitializeAsync</c> on the new root + Phase 2
    /// persist that clears the pending intent). Two interleaved
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.SetManyAsync"/> turns can both invoke
    /// the promotion path on the same activation; without this gate,
    /// turn B's assignment to <c>state.State.PendingPromotion</c> can
    /// overwrite turn A's still-in-flight intent before A's
    /// <c>CompletePromotionAsync</c> observes it, silently dropping
    /// A's promotion and leaving a dangling sibling grain. The
    /// existing <see cref="_stateWriteGate"/> only serialises
    /// individual storage writes; promotion is a multi-await
    /// sequence with cross-grain calls between two persistence
    /// sites and so needs its own gate.
    /// </summary>
    private readonly SemaphoreSlim _promotionGate = new(1, 1);

    /// <summary>
    /// Per-activation gate that serialises every split link: the fresh
    /// ancestor descent, each <c>AcceptSplitAsync</c> up the chain, and any
    /// root promotion the link bubbles into (issue #3523).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The write paths are <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/>,
    /// so before this gate two turns could link concurrently against ancestor
    /// paths each had captured before the other mutated the tree. A separator
    /// delivered to an internal node that had since split was inserted into the
    /// donor half, whose range no longer covers it, and the new leaf became
    /// reachable by chain but by no descent - every acknowledged key on it lost
    /// to reads.
    /// </para>
    /// <para>
    /// Taken only on the split-propagation path, never on the per-key write
    /// path, so an ordinary write that does not split never waits on it. Lock
    /// order is this gate, then <see cref="_promotionGate"/>; nothing that holds
    /// the promotion gate may wait on this one.
    /// </para>
    /// </remarks>
    private readonly SemaphoreSlim _splitLinkGate = new(1, 1);

    /// <summary>
    /// The <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.PendingChildLinks"/>
    /// entries recorded by the link currently holding
    /// <see cref="_splitLinkGate"/>, by reference. Lets the pre-operation fast
    /// path tell an in-flight link (nothing owed) from an interrupted one (a
    /// resume owed), so a concurrent write does not queue behind a link that is
    /// merely running. Emptied whenever the gate is released: anything still
    /// recorded then is stranded, and owed a resume.
    /// </summary>
    private readonly HashSet<PendingChildLink> _inFlightChildLinks = new(ReferenceEqualityComparer.Instance);

    /// <summary>
    /// Per-activation gate that serialises the lazy single-leaf root
    /// seed in <see cref="EnsureRootAsync"/>. Public operations are
    /// annotated <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/>, so two turns
    /// can both observe a null in-memory <c>RootNodeId</c> on a
    /// freshly-activated shard and race into the seed path. Without this
    /// gate, both would re-read storage, both would find it empty, and
    /// both would create-and-persist a single-leaf root - the second
    /// write overwriting the first turn's already-published leaf id and
    /// orphaning its leaf. The gate guarantees only one turn performs the
    /// storage re-read + seed sequence; the loser re-checks the (now
    /// non-null) <c>RootNodeId</c> under the gate and returns without
    /// seeding. This is the activation-local complement to the
    /// cross-cluster defence: the re-read closes the "reactivated against
    /// stale empty state" window, and the gate closes the "two
    /// interleaved turns both seed" window.
    /// </summary>
    private readonly SemaphoreSlim _ensureRootGate = new(1, 1);

    /// <summary>
    /// Serialised replacement for <c>state.WriteStateAsync()</c>. All
    /// shard-root <c>WriteStateAsync</c>
    /// call sites must route through this helper so the per-activation
    /// <see cref="_stateWriteGate"/> serialises storage writes across
    /// interleaved turns.
    /// </summary>
    private async Task WriteShardStateAsync()
    {
        await _stateWriteGate.WaitAsync().ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
        var storesShownRoot = _shownRootIsUnstored;
        try
        {
            // #1566: converge a benign cold-start first-create write race
            // (both etags empty on the brand-new shard-root row) by adopting
            // the concurrently-committed seed. The guard self-selects only the
            // genuine insert-vs-insert case; every later write (RecordExists ==
            // true) and every stale-state conflict on an existing row still
            // surfaces unchanged, so each call site's snapshot/revert catch is
            // unaffected. The shard-root seed's root leaf uses a deterministic
            // id (see EnsureRootSlowAsync), so adopting the winner's row
            // reuses the same leaf identity - no orphan.
            // A stale-state conflict is not retired here: the flush loop retries it
            // up to MaxConsecutiveFlushFailures and then deactivates through the
            // write-drain fence (#2432), which an immediate deactivation would bypass.
            await TopologySeedPersist.WriteAdoptingBenignFirstCreateRaceAsync(
                state, logger, context, retireOnUnadoptedConflict: false);
            if (storesShownRoot)
                _shownRootIsUnstored = false;
        }
        finally
        {
            _stateWriteGate.Release();
        }
    }

    private IHostApplicationLifetime? _lifetime;
    private bool _lifetimeResolved;

    /// <summary>
    /// Resolves the optional <see cref="IHostApplicationLifetime"/> from the
    /// activation's service provider. Cached after first lookup; returns
    /// <see langword="null"/> on non-hosted test activations. Mirrors the
    /// lazy-resolve pattern the atomic-write saga coordinator established.
    /// </summary>
    private IHostApplicationLifetime? ResolveLifetime()
    {
        if (_lifetimeResolved) return _lifetime;
        _lifetimeResolved = true;
        _lifetime = context.ActivationServices?.GetService<IHostApplicationLifetime>();
        return _lifetime;
    }

    /// <summary>
    /// Fast-fails a shard-root write entry point with
    /// <see cref="LatticeShuttingDownException"/> when the host has begun
    /// shutting down, before the write touches the leaf grains or the
    /// write-ahead-log writer. A no-op on a healthy host or a non-hosted
    /// test activation. The steady-state healthy path is a cached field read
    /// plus a struct token check - no allocation.
    /// </summary>
    private void ThrowIfShuttingDown()
    {
        if (ResolveLifetime() is { } lifetime && lifetime.ApplicationStopping.IsCancellationRequested)
            throw new LatticeShuttingDownException(
                $"Write to shard '{context.GrainId.Key}' refused: the silo is shutting down (ApplicationStopping is signalled); "
                + "the write was not dispatched to the write-ahead-log writer.");
    }


    public async Task<byte[]?> GetAsync(string key)
    {
        EnsureInternalOrigin(LatticeOperation.Read);
        if (!await PrepareForReadAsync()) return null;
        ThrowIfMovedAwayForReadKey(key);
        RecordRead();
        return await TraverseForReadAsync(key);
    }

    public async Task<VersionedValue> GetWithVersionAsync(string key)
    {
        EnsureInternalOrigin(LatticeOperation.Read);
        if (!await PrepareForReadAsync()) return new VersionedValue();
        ThrowIfMovedAwayForReadKey(key);
        RecordRead();
        return await TraverseForReadWithVersionAsync(key);
    }

    /// <inheritdoc />
    public async Task<LwwEntry?> GetRawEntryAsync(string key)
    {
        EnsureInternalOrigin(LatticeOperation.Read);
        if (!await PrepareForReadAsync()) return null;
        ThrowIfMovedAwayForReadKey(key);
        RecordRead();

        if (state.State.RootNodeId is null) return null;

        // Decide leaf-vs-internal by node TYPE so a corrupt RootIsLeaf flag
        // over an internal root (issue 899) descends to the real leaf rather
        // than blind-casting the internal root to IBPlusLeafGrain.
        var leafId = RootIsLeafTyped
            ? state.State.RootNodeId!.Value
            : await TraverseToLeafAsync(key);
        var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
        var raw = await leaf.GetRawEntryAsync(key);
        if (await FindLeafBehindAsync(leafId, key) is { } behind)
            raw = await ResolveLeafGrain(behind).GetRawEntryAsync(key);
        if (raw is null) return null;
        if (raw.Value.IsTombstone) return null;
        return raw;
    }

    /// <inheritdoc />
    public Task<List<LwwEntry?>> GetRawEntriesAsync(List<string> keys)
        => GetRawEntriesCoreAsync(keys, includeTombstones: false);

    /// <inheritdoc />
    public Task<List<LwwEntry?>> GetRawEntriesIncludingTombstonesAsync(List<string> keys)
        => GetRawEntriesCoreAsync(keys, includeTombstones: true);

    /// <inheritdoc />
    public Task<List<LwwEntry?>> GetVisibleRawEntriesAsync(List<string> keys)
        => GetRawEntriesCoreAsync(keys, includeTombstones: true, resolvePending: true);

    /// <inheritdoc />
    public async Task<List<HybridLogicalClock>> GetRawVersionsAsync(List<string> keys)
    {
        var raws = await GetRawEntriesCoreAsync(keys, includeTombstones: true, resolvePending: true);
        var versions = new List<HybridLogicalClock>(raws.Count);
        foreach (var raw in raws)
        {
            versions.Add(raw?.Timestamp ?? HybridLogicalClock.Zero);
        }

        return versions;
    }

    private async Task<List<LwwEntry?>> GetRawEntriesCoreAsync(
        List<string> keys, bool includeTombstones, bool resolvePending = false)
    {
        ArgumentNullException.ThrowIfNull(keys);
        EnsureInternalOrigin(LatticeOperation.Read);
        var ready = await PrepareForReadAsync();
        var result = new List<LwwEntry?>(keys.Count);
        for (int i = 0; i < keys.Count; i++) result.Add(null);
        if (!ready) return result;
        await EnsureNoRowIsOnReplacedRootAsync();

        ThrowIfMovedAwayForReadAnyKey(keys);
        RecordRead();

        if (state.State.RootNodeId is null) return result;

        // Group keys by their target leaf. Mirrors TraverseForBatchReadAsync
        // but addresses the raw leaf grain directly (bypassing LeafCacheGrain)
        // so TTL metadata and, when requested, tombstones survive.
        //
        // The overwhelmingly common shape here is single-leaf: this is the
        // saga capture path, whose affected keys were resolved from one leaf
        // set. So the bucketing structures are built LAZILY and only once a
        // SECOND distinct leaf is actually observed. Until then the routing
        // pass records nothing but the sole leaf id and a running count, and
        // the sole-leaf call below hands the caller's own `keys` list straight
        // to the leaf - no bucket dictionary, no per-key (key, index) tuple
        // list, and no per-leaf key-copy list at all.
        //
        // When a second leaf does appear, the already-routed prefix is known to
        // belong entirely to the first leaf and sits at input indices
        // 0..soleCount-1, so the buckets are materialised from `keys` without
        // re-traversing anything.
        GrainId soleLeafId = default;
        var soleLeafCount = 0;
        Dictionary<GrainId, LeafKeyBucket>? leafBuckets = null;

        // Type-correcting flat-tree fast path: a corrupt RootIsLeaf flag left
        // true over an internal root (issue 899) falls through to per-key
        // routing rather than bucketing the whole batch onto the internal root.
        if (RootIsLeafTyped)
        {
            soleLeafId = state.State.RootNodeId!.Value;
            soleLeafCount = keys.Count;
        }
        else
        {
            for (int i = 0; i < keys.Count; i++)
            {
                var leafId = await TraverseToLeafAsync(keys[i]);
                if (leafBuckets is null)
                {
                    if (i == 0)
                    {
                        soleLeafId = leafId;
                        soleLeafCount = 1;
                        continue;
                    }

                    if (leafId == soleLeafId)
                    {
                        soleLeafCount++;
                        continue;
                    }

                    // Second distinct leaf: materialise the buckets, seeding the
                    // first one with the prefix already routed to soleLeafId.
                    leafBuckets = new Dictionary<GrainId, LeafKeyBucket>(2);
                    var first = new LeafKeyBucket(soleLeafCount);
                    for (var j = 0; j < soleLeafCount; j++)
                    {
                        first.Add(keys[j], j);
                    }

                    leafBuckets[soleLeafId] = first;
                }

                if (!leafBuckets.TryGetValue(leafId, out var bucket))
                {
                    bucket = new LeafKeyBucket(4);
                    leafBuckets[leafId] = bucket;
                }

                bucket.Add(keys[i], i);
            }
        }

        if (leafBuckets is null)
        {
            if (soleLeafCount == 0)
            {
                return result;
            }

            // Sole leaf: the caller's key list is already exactly the batch, in
            // input order, so it is handed over as-is and the response scatters
            // back by position.
            var soleLeaf = grainFactory.GetGrain<IBPlusLeafGrain>(soleLeafId);
            var soleResult = resolvePending
                ? await soleLeaf.GetVisibleRawEntriesAsync(keys)
                : await soleLeaf.GetRawEntriesAsync(keys);
            await ReadRawAgainBehindAsync(soleLeafId, keys, soleResult, resolvePending);
            for (int i = 0; i < keys.Count; i++)
            {
                var raw = soleResult[i];
                if (raw is null || (raw.Value.IsTombstone && !includeTombstones))
                {
                    continue;
                }
                result[i] = raw;
            }

            return result;
        }

        // One batched RPC per distinct leaf, walked sequentially. Unlike the
        // point-read batch path (TraverseForBatchReadAsync), which fans out
        // because a scattered probe buckets into many leaves and the summed
        // latency then breaches the response deadline, this saga path's
        // workload is single-leaf: the transaction's affected keys were
        // resolved from one leaf set, so this multi-leaf walk is the rare
        // shape and the fan-out machinery would buy nothing but a
        // Task.WhenAll allocation per call. Should a genuinely wide,
        // many-leaf batch ever reach here it would inherit the same
        // sum-of-round-trips latency, so mirror the read path's fan-out at
        // that point rather than widening the batch under this shape.
        foreach (var (leafId, bucket) in leafBuckets)
        {
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);

            // The bucket already holds its keys as the List<string> the grain
            // call takes, so it is passed through directly rather than copied
            // out of a (key, index) tuple list into a second list per leaf.
            var leafResult = resolvePending
                ? await leaf.GetVisibleRawEntriesAsync(bucket.Keys)
                : await leaf.GetRawEntriesAsync(bucket.Keys);
            await ReadRawAgainBehindAsync(leafId, bucket.Keys, leafResult, resolvePending);

            for (int i = 0; i < bucket.Keys.Count; i++)
            {
                var raw = leafResult[i];
                // The live-only variant surfaces tombstones as null to match
                // GetRawEntryAsync semantics. Already-expired entries are
                // returned (callers filter via LwwValue.IsExpired) for
                // parity with the single-key variant.
                if (raw is null || (raw.Value.IsTombstone && !includeTombstones))
                {
                    // result slot already initialised to null above.
                    continue;
                }
                result[bucket.Indices[i]] = raw;
            }
        }
        return result;
    }

    /// <summary>
    /// One leaf's slice of a raw batch read: the keys routed to that leaf, in
    /// input order, alongside each key's index in the caller's request list.
    /// </summary>
    /// <remarks>
    /// The two are kept as parallel lists rather than one list of
    /// <c>(string Key, int Index)</c> pairs so the key list can be handed
    /// straight to <see cref="IBPlusLeafGrain.GetRawEntriesAsync(List{string})"/>.
    /// The tuple shape forced a second, whole-bucket-width <c>List&lt;string&gt;</c>
    /// to be copied out of it before every per-leaf call.
    /// </remarks>
    private sealed class LeafKeyBucket(int capacity)
    {
        internal List<string> Keys { get; } = new(capacity);

        internal List<int> Indices { get; } = new(capacity);

        internal void Add(string key, int index)
        {
            Keys.Add(key);
            Indices.Add(index);
        }
    }

    public async Task<bool> ExistsAsync(string key)
    {
        EnsureInternalOrigin(LatticeOperation.Read);
        if (!await PrepareForReadAsync()) return false;
        ThrowIfMovedAwayForReadKey(key);
        RecordRead();
        return await TraverseForExistsAsync(key);
    }

    public async Task<Dictionary<string, byte[]>> GetManyAsync(List<string> keys)
    {
        EnsureInternalOrigin(LatticeOperation.Read);
        if (!await PrepareForReadAsync()) return new Dictionary<string, byte[]>();
        ThrowIfMovedAwayForReadAnyKey(keys);
        RecordRead();
        return await TraverseForBatchReadAsync(keys);
    }

    public async Task SetAsync(string key, byte[] value)
    {
        EnsureInternalOrigin(LatticeOperation.Write);
        if (LatticeAtomicBatchContext.Deletes(key))
        {
            // A shard of v10.6.0 that is moving the key passes the delete on like this.
            await DeleteAsync(key);
            return;
        }

        ThrowIfShuttingDown();
        await PrepareForWriteAsync();
        await EnsureRoutingGenerationAsync();
        ThrowIfRejectedForKey(key);
        var routing = AdmissionRoutingStamp();
        RecordWrite();

        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;
        WalFenceSeamRetry? fenceRetry = null;
        var progress = new WriteProgress();
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                var splitResult = await TraverseForWriteAsync(key, value, routing);
                progress.Applied();

                // If the root node split, we need to create a new internal root.
                while (splitResult is not null)
                {
                    splitResult = await PromoteRootAsync(splitResult);
                }

                // shadow-forward the write to the split target if applicable.
                await ForwardLocalWriteToShadowIfNeededAsync(key, value);
                // Online-resize mirror, at this copy's own stamps (issue #4522).
                await MirrorAppliedWritesAsync(MirroredKey(key), (key, value), static (t, s) => t.SetAsync(s.key, s.value));
                return;
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                progress.Failed(routingStale);
                // Epic #5605, member 2: a hand-off close re-claimed the routing generation
                // this write was admitted under. Re-run the phase check, which re-routes a
                // moved slot, and re-admit under the current generation (section 5).
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                ThrowIfRejectedForKey(key);
                routing = AdmissionRoutingStamp();
                attempt--;
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                progress.Failed(fenceStale);
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (LatticeSaturatedException refused) when (progress.HasBegun && !ShouldRetryLeafDispatch(refused, attempt, retryDeadline))
            {
                throw progress.Tell(refused);
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                progress.Failed(ex);
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

                // The failed grain will be deactivated by Orleans. On retry, a fresh
                // activation loads clean state and the recovery guards resume any
                // interrupted split.
            }
        }
    }

    /// <inheritdoc />
    public async Task SetAsync(string key, byte[] value, long expiresAtTicks)
    {
        EnsureInternalOrigin(LatticeOperation.Write);
        ThrowIfShuttingDown();
        await PrepareForWriteAsync();
        await EnsureRoutingGenerationAsync();
        ThrowIfRejectedForKey(key);
        var routing = AdmissionRoutingStamp();
        RecordWrite();

        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;
        WalFenceSeamRetry? fenceRetry = null;
        var progress = new WriteProgress();
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                var splitResult = await TraverseForWriteWithExpiryAsync(key, value, expiresAtTicks, routing);
                progress.Applied();

                while (splitResult is not null)
                {
                    splitResult = await PromoteRootAsync(splitResult);
                }

                // shadow-forward the write to the split target if applicable.
                // The target fetches the authoritative entry via the normal merge
                // path so expiry is preserved end-to-end.
                await ForwardLocalWriteToShadowIfNeededAsync(key, value, expiresAtTicks);
                // Online-resize mirror, at this copy's own stamps (issue #4522).
                await MirrorAppliedWritesAsync(MirroredKey(key), (key, value, expiresAtTicks), static (t, s) => t.SetAsync(s.key, s.value, s.expiresAtTicks));
                return;
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                progress.Failed(routingStale);
                // Epic #5605, member 2: a hand-off close re-claimed the routing generation
                // this write was admitted under. Re-run the phase check, which re-routes a
                // moved slot, and re-admit under the current generation (section 5).
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                ThrowIfRejectedForKey(key);
                routing = AdmissionRoutingStamp();
                attempt--;
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                progress.Failed(fenceStale);
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (LatticeSaturatedException refused) when (progress.HasBegun && !ShouldRetryLeafDispatch(refused, attempt, retryDeadline))
            {
                throw progress.Tell(refused);
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                progress.Failed(ex);
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

            }
        }
    }

    public async Task<byte[]?> GetOrSetAsync(string key, byte[] value)
    {
        EnsureInternalOrigin(LatticeOperation.Write);
        ThrowIfShuttingDown();
        await PrepareForWriteAsync();
        await EnsureNoRowIsOnReplacedRootAsync();
        await EnsureRoutingGenerationAsync();
        ThrowIfRejectedForKey(key);
        var routing = AdmissionRoutingStamp();
        RecordWrite();

        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;
        WalFenceSeamRetry? fenceRetry = null;
        var progress = new WriteProgress();
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                // The resize mirror forwards only a write that occurred here, as the
                // row it stored (issue #4522). Re-running GetOrSet on the
                // destination could write the caller's value there while this
                // copy kept its existing one.
                var result = await TraverseForGetOrSetAsync(key, value, routing);
                progress.Applied();

                // Propagate any split, whether or not a write occurred.
                var splitResult = result.Split;
                while (splitResult is not null)
                {
                    splitResult = await PromoteRootAsync(splitResult);
                }

                // If the key was already live, no write occurred - return existing value.
                if (result.ExistingValue is not null)
                {
                    return result.ExistingValue;
                }

                // shadow-forward the write to the split target if applicable.
                await ForwardLocalWriteToShadowIfNeededAsync(key, value);
                // Online-resize mirror, at this copy's own stamps (issue #4522).
                await MirrorAppliedWritesAsync(MirroredKey(key), (key, value), static (t, s) => t.SetAsync(s.key, s.value));
                return null;
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                progress.Failed(routingStale);
                // Epic #5605, member 2: a hand-off close re-claimed the routing generation
                // this write was admitted under. Re-run the phase check, which re-routes a
                // moved slot, and re-admit under the current generation (section 5).
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                ThrowIfRejectedForKey(key);
                routing = AdmissionRoutingStamp();
                attempt--;
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                progress.Failed(fenceStale);
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (LatticeSaturatedException refused) when (progress.HasBegun && !ShouldRetryLeafDispatch(refused, attempt, retryDeadline))
            {
                throw progress.Tell(refused);
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                progress.Failed(ex);
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

                // The failed grain will be deactivated by Orleans. On retry, a fresh
                // activation loads clean state and the recovery guards resume any
                // interrupted split.
            }
        }
    }

    public async Task<bool> SetIfVersionAsync(string key, byte[] value, HybridLogicalClock expectedVersion)
    {
        EnsureInternalOrigin(LatticeOperation.Write);
        ThrowIfShuttingDown();
        await PrepareForWriteAsync();
        await EnsureNoRowIsOnReplacedRootAsync();
        await EnsureRoutingGenerationAsync();
        ThrowIfRejectedForKey(key);
        var routing = AdmissionRoutingStamp();
        RecordWrite();

        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;
        WalFenceSeamRetry? fenceRetry = null;
        var progress = new WriteProgress();
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                // Forward the unconditional Set on success. Rationale: SetIfVersion's
                // precondition is on the source's HLC; the destination holds its own
                // drained copy plus any preceding forwards. Issuing an unconditional
                // Set on the destination ensures the same post-condition value
                // lands there regardless of the destination's own version state,
                // with LWW resolving ordering against concurrent forwards. We only
                // forward once the local CAS has succeeded so a rejected CAS does
                // not leak a phantom value onto the destination.
                var result = await TraverseForSetIfVersionAsync(key, value, expectedVersion, routing);
                progress.Applied();

                // Propagate any split, whether or not a write occurred.
                var splitResult = result.Split;
                while (splitResult is not null)
                {
                    splitResult = await PromoteRootAsync(splitResult);
                }

                if (!result.Success)
                {
                    return false;
                }

                // shadow-forward the write to the split target if applicable.
                await ForwardLocalWriteToShadowIfNeededAsync(key, value);
                // Online-resize mirror, at this copy's own stamps (issue #4522).
                await MirrorAppliedWritesAsync(MirroredKey(key), (key, value), static (t, s) => t.SetAsync(s.key, s.value));
                return true;
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                progress.Failed(routingStale);
                // Epic #5605, member 2: a hand-off close re-claimed the routing generation
                // this write was admitted under. Re-run the phase check, which re-routes a
                // moved slot, and re-admit under the current generation (section 5).
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                ThrowIfRejectedForKey(key);
                routing = AdmissionRoutingStamp();
                attempt--;
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                progress.Failed(fenceStale);
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (LatticeSaturatedException refused) when (progress.HasBegun && !ShouldRetryLeafDispatch(refused, attempt, retryDeadline))
            {
                throw progress.Tell(refused);
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                progress.Failed(ex);
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

            }
        }
    }

    public Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes) =>
        ApplyCrdtDeltaAsync(key, mode, deltaBytes, expiresAtTicks: 0);

    public async Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks)
    {
        EnsureInternalOrigin(LatticeOperation.CrdtApply);
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(deltaBytes);
        ThrowIfShuttingDown();
        await PrepareForWriteAsync();
        await EnsureRoutingGenerationAsync();
        ThrowIfRejectedForKey(key);
        var routing = AdmissionRoutingStamp();
        RecordWrite();

        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;
        WalFenceSeamRetry? fenceRetry = null;
        var progress = new WriteProgress();
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                var result = await TraverseForCrdtApplyAsync(key, mode, deltaBytes, expiresAtTicks, routing);
                progress.Applied();

                var splitResult = result.Split;
                while (splitResult is not null)
                {
                    splitResult = await PromoteRootAsync(splitResult);
                }

                // Issue #4613: mirror the post-fold row to the split target, as
                // SetAsync does for a plain write.
                await ForwardLocalCrdtWriteToShadowIfNeededAsync(key);
                // Issue #4618: and to an online resize's destination, at this
                // copy's own stamp, joined there with the destination's row.
                await MirrorAppliedRowsAsync([key]);
                return result.Version;
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                progress.Failed(routingStale);
                // Epic #5605, member 2: a hand-off close re-claimed the routing generation
                // this write was admitted under. Re-run the phase check, which re-routes a
                // moved slot, and re-admit under the current generation (section 5).
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                ThrowIfRejectedForKey(key);
                routing = AdmissionRoutingStamp();
                attempt--;
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                progress.Failed(fenceStale);
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (LatticeSaturatedException refused) when (progress.HasBegun && !ShouldRetryLeafDispatch(refused, attempt, retryDeadline))
            {
                throw progress.Tell(refused);
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                progress.Failed(ex);
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

            }
        }
    }

    public Task SetManyAsync(List<KeyValuePair<string, byte[]>> entries) => SetManyCoreAsync(entries, collector: null);

    /// <inheritdoc />
    public async Task<Dictionary<string, HybridLogicalClock?>?> SetManyPreparedAsync(List<KeyValuePair<string, byte[]>> entries)
    {
        var collector = new PreparedStampCollector();
        await SetManyCoreAsync(entries, collector);
        return collector.Stamps;
    }

    /// <summary>
    /// <see cref="SetManyAsync"/>, and when <paramref name="collector"/> is set, the
    /// saga's prepared batch of <see cref="SetManyPreparedAsync"/>: each leaf reports
    /// the stamps it bucketed into it (issue #6900).
    /// </summary>
    private async Task SetManyCoreAsync(List<KeyValuePair<string, byte[]>> entries, PreparedStampCollector? collector)
    {
        EnsureInternalOrigin(LatticeOperation.Write);
        ThrowIfShuttingDown();
        ThrowIfBatchWriteLimitReached();
        var batchSlot = BeginBatchWrite();
        try
        {
            await PrepareForWriteAsync();
            await EnsureRoutingGenerationAsync();
            // Reject-check up-front so the batch fails fast rather than partially applying.
            ThrowIfRejectedForAnyKey(entries);
            var routing = AdmissionRoutingStamp();
            RecordWrite(entries.Count);

            if (entries.Count == 0) return;

            // Preserve the local exception as the primary diagnostic. The
            // older shape (try { local } finally { await forwardTask; }) would
            // replace a local failure with a forward-path failure if both
            // happened to fail on the same call. The tracker's fault-logger
            // continuation already observes any forward fault asynchronously,
            // so when the local loop throws we rethrow its exception and let
            // the continuation log the forward side separately.
            System.Runtime.ExceptionServices.ExceptionDispatchInfo? localFailure = null;
            var localApplyTs = Stopwatch.GetTimestamp();
            try
            {
                await SetManyLocalOnlyAsync(entries, routing, collector);
            }
            catch (Exception ex)
            {
                localFailure = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex);
            }
            LatticeMetrics.ShardRootSetManyLocalApplyDuration.Record(
                Stopwatch.GetElapsedTime(localApplyTs).TotalMilliseconds,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                LatticeMetrics.OperationSetManyTag,
                LatticeTenantLabel.ForTree(TreeId));

            if (localFailure is null)
            {
                // Local succeeded - mirror the batch to the online-resize
                // destination once, at this copy's own stamps (issue #4522), and
                // surface any forward failure to the caller.
                var forwardTs = Stopwatch.GetTimestamp();
                try
                {
                    var changes = await MirroredChangesForDeletesAsync(entries);
                    var mirrored = changes is null ? entries : entries.ConvertAll(entry => changes.TryGetValue(entry.Key, out var change) ? new(entry.Key, change.Value) : entry);
                    using (changes is null ? null : TakenAsChange.InPlaceOfDeletes(changes))
                    {
                        await MirrorAppliedWritesAsync(
                            MirroredKeys(mirrored),
                            mirrored,
                            static (t, s) => t.SetManyAsync(s),
                            static s => ShadowForwardRefusal.PerEntry(s));
                    }
                }
                finally
                {
                    LatticeMetrics.ShardRootSetManyShadowForwardDuration.Record(
                        Stopwatch.GetElapsedTime(forwardTs).TotalMilliseconds,
                        new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                        LatticeTenantLabel.ForTree(TreeId));
                }
                return;
            }

            // Local failed - the continuation will observe / log any forward fault.
            localFailure.Throw();
        }
        finally
        {
            EndBatchWrite(batchSlot);
        }
    }

    /// <summary>
    /// Local apply path for <see cref="SetManyAsync"/>. Routes each input
    /// entry to its target leaf, groups the input into per-leaf slices,
    /// and dispatches one <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetManyAsync"/> call
    /// per leaf so the batched commit-log seam
    /// (<see cref="Orleans.Lattice.BPlusTree.Grains.ICommitLogWriter.AppendManyAsync"/>) collapses the
    /// per-key WAL grain hops into a single batched dispatch per leaf.
    /// The pre-batched shape called <c>leaf.SetAsync(key, value)</c> once
    /// per entry, which routed through the per-key WAL append path and
    /// paid one WAL round-trip per key - the exact regression that
    /// suppressed the batched-WAL-append throughput win on the
    /// foreground bulk-write path.
    /// <c>TraverseForWriteAsync</c> shape: the parent path captured on
    /// the first key of each leaf bucket is walked back up if the leaf
    /// returns a non-null <see cref="SplitResult"/>, and any residual
    /// split at the top of the path is promoted to a new root via
    /// <see cref="PromoteRootAsync"/>.
    /// <para>
    /// Per-leaf dispatch runs in parallel via <see cref="Task.WhenAll{TResult}(Task{TResult}[])"/>
    /// (mirroring the per-shard fan-out <c>LatticeGrain.SetManyAsyncCore</c>
    /// already does across shards). The shard-root grain is
    /// single-activation so the parallel awaits all resume on the same
    /// grain turn; the leaf-grain and routing caches are only mutated
    /// in the sequential resolve and split-promotion passes bracketing
    /// the <c>Task.WhenAll</c>. Split promotion is walked sequentially
    /// per leaf because <see cref="IBPlusInternalGrain.AcceptSplitAsync"/>
    /// and <see cref="PromoteRootAsync"/> mutate shared routing tables
    /// and this shard's root respectively.
    /// </para>
    /// <para>
    /// After the batched leaf apply completes, every input key is fed
    /// through <see cref="ForwardLocalWriteToShadowIfNeededAsync"/>. This
    /// is the per-key adaptive-split shadow-forward path (distinct from
    /// the online-resize <c>TrackShadowForward</c> the caller dispatches
    /// in <see cref="SetManyAsync"/>) and is required so writes for slots
    /// that have already moved to a sibling shard reach the destination.
    /// The single-key <c>SetAsync</c> path runs the same per-key forward
    /// inside its retry envelope; the batched path mirrors it once per
    /// input key, post-apply, so semantics are unchanged.
    /// </para>
    /// </summary>
    private async Task SetManyLocalOnlyAsync(List<KeyValuePair<string, byte[]>> entries, WalRoutingStamp routing, PreparedStampCollector? collector)
    {
        // Flat-tree shortcut: every entry routes to the root leaf, so
        // the whole batch lands in one leaf.SetManyAsync call. Guarded by
        // node type so a corrupt RootIsLeaf flag over an internal root
        // (issue 899) falls through to the routed non-flat path instead of
        // blind-casting the internal root to a leaf.
        if (state.State.RootIsLeaf && IsLeafGrainId(state.State.RootNodeId!.Value))
        {
            var rootLeafId = state.State.RootNodeId!.Value;
            var leaf = ResolveLeafGrain(rootLeafId);
            await RecordAffectedLeafIfPreparedAsync(rootLeafId);
            var split = await DispatchLeafBatchWithRetryAsync(leaf, entries, routing, collector);
            while (split is not null)
            {
                split = await PromoteRootAsync(split);
            }
            await ForwardLocalWritesToShadowIfNeededAsync(entries);
            return;
        }

        // Non-flat tree: group entries by routed leaf. Capture the
        // root-to-immediate-parent path the first time each leaf is
        // seen so split promotion has the same shape as the
        // single-key TraverseForWriteAsync path-pop loop.
        var buckets = new Dictionary<GrainId, LeafBucket>(capacity: 4);
        foreach (var entry in entries)
        {
            var leafId = await TraverseToLeafAsync(entry.Key);
            if (!IsLeafGrainId(leafId))
            {
                leafId = await DescendToLeafForKeyAsync(leafId, entry.Key);
            }
            if (!buckets.TryGetValue(leafId, out var bucket))
            {
                var parents = await CaptureLeafParentPathAsync(entry.Key);
                bucket = new LeafBucket(new List<KeyValuePair<string, byte[]>>(), parents);
                buckets[leafId] = bucket;
            }
            bucket.Slice.Add(entry);
        }

        // Resolve each leaf grain reference and (when the saga's prepared
        // context is active) register the affected leaf with the per-tree
        // tx registry. Done in one sequential pass so the per-tx dedup
        // gate inside RecordAffectedLeafIfPreparedAsync is observed in
        // deterministic order before any concurrent leaf dispatch begins.
        // The bucket order is also frozen here so the parallel-dispatch
        // index and the split-promotion index agree on which parent path
        // belongs to which leaf result.
        var orderedBuckets = new List<(GrainId LeafId, LeafBucket Bucket)>(buckets.Count);
        foreach (var (leafId, bucket) in buckets)
        {
            bucket.Leaf = ResolveLeafGrain(leafId);
            await RecordAffectedLeafIfPreparedAsync(leafId);
            orderedBuckets.Add((leafId, bucket));
        }

        // Dispatch the per-leaf batched RPCs in parallel. SetManyAsync is
        // marked [AlwaysInterleave], so this shard-root activation can
        // have multiple in-flight turns concurrently; the per-activation
        // grain-reference caches are ConcurrentDictionary instances so
        // those interleaved turns cannot corrupt them. Within a single
        // turn, the cache is only written by the sequential resolve loop
        // above and consulted (read-only) by the split-promotion loop
        // below.
        // The original shape awaited each leaf sequentially, which
        // collapsed N leaves of useful concurrency per shard turn into
        // one. Provider commit p50 ~16 ms means that with B buckets
        // per shard, the wall-clock cost drops from B x commit_p50 to
        // ~commit_p50, multiplying effective shard-root throughput by
        // B on the bulk-write path.
        var leafDispatchTasks = new Task<SplitResult?>[orderedBuckets.Count];
        for (int i = 0; i < orderedBuckets.Count; i++)
        {
            var bucket = orderedBuckets[i].Bucket;
            leafDispatchTasks[i] = DispatchLeafBatchWithRetryAsync(bucket.Leaf!, bucket.Slice, routing, collector);
        }

        SplitResult?[] splitResults;
        try
        {
            splitResults = await Task.WhenAll(leafDispatchTasks);
        }
        catch
        {
            // Issue #5970: only the failure path pays for attribution. When every
            // faulted leaf was refused for saturation, report the refused slices
            // so the caller can retry those keys alone; otherwise rethrow as before.
            var attributed = await AttributeLeafBatchRefusalAsync(orderedBuckets, leafDispatchTasks, entries.Count);
            if (attributed is null)
                throw;
            throw attributed;
        }

        // Walk split promotion sequentially per leaf. Parent
        // AcceptSplitAsync calls mutate shared internal-node routing
        // tables (and PromoteRootAsync rewrites this shard's root),
        // both of which must be serialised. Each leaf's parent path
        // was captured before dispatch, so the order is well-defined.
        for (int i = 0; i < orderedBuckets.Count; i++)
        {
            var split = splitResults[i];
            if (split is null) continue;

            // Issue #3265: routed through the durable-intent helper so an
            // interrupted promotion cannot strand a spliced, pinned sibling
            // that no descent reaches.
            split = await PropagateSplitAsync(split, orderedBuckets[i].Bucket.Parents);

            // Any residual split at the root must be promoted into a
            // new root grain - matches the single-key path's
            // post-loop PromoteRootAsync.
            while (split is not null)
            {
                split = await PromoteRootAsync(split);
            }
        }

        await ForwardLocalWritesToShadowIfNeededAsync(entries);
    }

    /// <summary>
    /// Mutable per-leaf record used by <see cref="SetManyLocalOnlyAsync"/>
    /// to group routed entries, the captured parent path for split
    /// promotion, and the resolved leaf grain reference. Reference type
    /// (not <c>struct</c>) because <see cref="Leaf"/> is filled in by a
    /// second pass after the dictionary is populated, and a value-type
    /// dictionary value would require a get-modify-set update per entry.
    /// </summary>
    private sealed class LeafBucket(List<KeyValuePair<string, byte[]>> slice, List<GrainId> parents)
    {
        public List<KeyValuePair<string, byte[]>> Slice { get; } = slice;
        public List<GrainId> Parents { get; } = parents;
        public IBPlusLeafGrain? Leaf { get; set; }
    }

    /// <summary>
    /// Batched typed CRDT delta apply. The CRDT counterpart of
    /// <see cref="SetManyAsync"/>, routed with the same bucket-by-leaf,
    /// dispatch-in-parallel, promote-splits-sequentially shape.
    /// <para>
    /// Mirrors exactly as N single-key applies would: the post-fold rows to an
    /// adaptive split's target (issue #4613) and to an online resize's
    /// destination (issue #4618).
    /// </para>
    /// </summary>
    /// <param name="deltas">The key / typed-delta-bytes pairs to apply.</param>
    /// <param name="mode">The CRDT merge mode for the whole batch.</param>
    public async Task ApplyCrdtDeltaManyAsync(List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode)
    {
        EnsureInternalOrigin(LatticeOperation.CrdtApply);
        ArgumentNullException.ThrowIfNull(deltas);
        ThrowIfShuttingDown();
        await PrepareForWriteAsync();
        await EnsureRoutingGenerationAsync();
        // Reject-check up-front so the batch fails fast rather than partially applying.
        ThrowIfRejectedForAnyKey(deltas);
        var routing = AdmissionRoutingStamp();
        RecordWrite(deltas.Count);

        if (deltas.Count == 0)
        {
            return;
        }

        // Flat tree: every key routes to the one root leaf, so the whole batch
        // is a single leaf RPC and there is no parent path to walk.
        if (RootIsLeafTyped)
        {
            var rootLeafId = state.State.RootNodeId!.Value;
            var rootLeaf = ResolveLeafGrain(rootLeafId);
            await RecordAffectedLeafIfPreparedAsync(rootLeafId);
            var flatSplit = await DispatchLeafCrdtBatchAsync(rootLeaf, rootLeafId, deltas, mode, routing);
            while (flatSplit is not null)
            {
                flatSplit = await PromoteRootAsync(flatSplit);
            }

            await SendChangesBehindAsync(rootLeafId, deltas, mode, routing);
            await ForwardCrdtBatchToShadowIfNeededAsync(deltas);
            await MirrorAppliedRowsAsync(MirroredKeys(deltas));
            return;
        }

        // Non-flat tree: group by routed leaf, capturing each leaf's
        // root-to-immediate-parent path the first time it is seen so split
        // promotion has the same shape as the single-key path's pop loop.
        var buckets = new Dictionary<GrainId, LeafBucket>(capacity: 4);
        foreach (var entry in deltas)
        {
            var leafId = await TraverseToLeafAsync(entry.Key);
            if (!IsLeafGrainId(leafId))
            {
                leafId = await DescendToLeafForKeyAsync(leafId, entry.Key);
            }

            if (!buckets.TryGetValue(leafId, out var bucket))
            {
                var parents = await CaptureLeafParentPathAsync(entry.Key);
                bucket = new LeafBucket(new List<KeyValuePair<string, byte[]>>(), parents);
                buckets[leafId] = bucket;
            }

            bucket.Slice.Add(entry);
        }

        // Sequential resolve pass, for the same reason SetManyLocalOnlyAsync
        // has one: the per-tx dedup gate inside RecordAffectedLeafIfPreparedAsync
        // must be observed in deterministic order before any concurrent
        // dispatch, and freezing the bucket order here keeps the dispatch index
        // and the split-promotion index agreed on which parent path belongs to
        // which leaf result.
        var orderedBuckets = new List<(GrainId LeafId, LeafBucket Bucket)>(buckets.Count);
        foreach (var (leafId, bucket) in buckets)
        {
            bucket.Leaf = ResolveLeafGrain(leafId);
            await RecordAffectedLeafIfPreparedAsync(leafId);
            orderedBuckets.Add((leafId, bucket));
        }

        var leafDispatchTasks = new Task<SplitResult?>[orderedBuckets.Count];
        for (int i = 0; i < orderedBuckets.Count; i++)
        {
            var (leafId, bucket) = orderedBuckets[i];
            leafDispatchTasks[i] = DispatchLeafCrdtBatchAsync(bucket.Leaf!, leafId, bucket.Slice, mode, routing);
        }

        var splitResults = await Task.WhenAll(leafDispatchTasks);

        // Split promotion is walked sequentially per leaf: AcceptSplitAsync
        // mutates shared internal-node routing tables and PromoteRootAsync
        // rewrites this shard's root, both of which must be serialised.
        for (int i = 0; i < orderedBuckets.Count; i++)
        {
            var split = splitResults[i];
            if (split is null)
            {
                continue;
            }

            // Issue #3265: routed through the durable-intent helper so an
            // interrupted promotion cannot strand a spliced, pinned sibling
            // that no descent reaches.
            split = await PropagateSplitAsync(split, orderedBuckets[i].Bucket.Parents);

            while (split is not null)
            {
                split = await PromoteRootAsync(split);
            }
        }

        foreach (var (leafId, bucket) in orderedBuckets)
            await SendChangesBehindAsync(leafId, bucket.Slice, mode, routing);

        await ForwardCrdtBatchToShadowIfNeededAsync(deltas);
        await MirrorAppliedRowsAsync(MirroredKeys(deltas));
    }

    /// <summary>
    /// The batched form of the single-key CRDT apply's split forward (issue
    /// #4613): each key whose slot a split is moving has its post-fold row
    /// mirrored to the split target. A no-op outside a split window.
    /// </summary>
    private async Task ForwardCrdtBatchToShadowIfNeededAsync(List<KeyValuePair<string, byte[]>> deltas)
    {
        if (state.State.SplitInProgress is null && state.State.MovedAwaySlots.Count == 0)
            return;

        foreach (var (key, _) in deltas)
            await ForwardLocalCrdtWriteToShadowIfNeededAsync(key);
    }

    /// <summary>
    /// Dispatches one leaf's slice of a CRDT batch, re-binding the leaf and
    /// retrying once if it turns out to be routable but unseeded - the batched
    /// mirror of <c>ApplyCrdtDeltaRebindingUnboundLeafAsync</c>, so a node left
    /// unbound by an interrupted purge or inherited from an unbound split donor
    /// repairs itself here exactly as it does on the single-key path.
    /// </summary>
    private async Task<SplitResult?> DispatchLeafCrdtBatchAsync(
        IBPlusLeafGrain leaf,
        GrainId leafId,
        List<KeyValuePair<string, byte[]>> slice,
        LatticeMergeMode mode,
        WalRoutingStamp routing)
    {
        WalFenceSeamRetry? fenceRetry = null;
        while (true)
        {
            try
            {
                return await DispatchLeafCrdtBatchOnceAsync(leaf, leafId, slice, mode, routing);
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                // Epic #5605, member 2: a hand-off close re-claimed the routing generation
                // this write was admitted under. Re-run the phase check, which re-routes a
                // moved slot, and re-admit under the current generation (section 5).
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                ThrowIfRejectedForAnyKey(slice);
                routing = AdmissionRoutingStamp();
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                // Epic #5605: the leaf activation was superseded; retry against the
                // live one until the operation's deadline.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
            }
        }
    }

    private async Task<SplitResult?> DispatchLeafCrdtBatchOnceAsync(
        IBPlusLeafGrain leaf,
        GrainId leafId,
        List<KeyValuePair<string, byte[]>> slice,
        LatticeMergeMode mode,
        WalRoutingStamp routing)
    {
        try
        {
            return await LeafApplyCrdtDeltaManyAsync(leaf, slice, mode, routing);
        }
        catch (LatticeCrdtShapeNotRegisteredException ex) when (ex.TreeId.Length == 0)
        {
            logger.LogWarning(
                ex,
                "Leaf {LeafId} of shard {ShardIndex} of tree {TreeId} is routable but has no tree id bound, so the "
                + "batched typed CRDT write of {Count} key(s) could not resolve a CrdtShape. Re-asserting the "
                + "binding and retrying once.",
                leafId,
                MyShardIndex,
                TreeId,
                slice.Count);

            await leaf.SetBindingAsync(TreeId, MyShardIndex);

            // Single-shot, matching the single-key path: a second failure is a
            // genuine fault and must stay fail-closed.
            return await LeafApplyCrdtDeltaManyAsync(leaf, slice, mode, routing);
        }
    }

    /// <summary>
    /// Per-key adaptive-split shadow forward applied to every entry after
    /// the batched local leaf apply succeeds. Each call is a cheap no-op
    /// when no adaptive split is in progress or when the key's virtual
    /// slot has not moved, so the steady-state cost is dictionary lookups
    /// only. During an active split the call forwards the per-key write
    /// to the post-split owner shard, preserving the same per-entry
    /// semantics the single-key <c>SetAsync</c> path provides.
    /// </summary>
    private Task ForwardLocalWritesToShadowIfNeededAsync(List<KeyValuePair<string, byte[]>> entries)
    {
        // Steady-state fast path: a per-entry forward only ever has work to do
        // when an adaptive split is in progress (SplitInProgress non-null) or
        // when this shard has already moved slots away (MovedAwaySlots
        // populated). When neither holds - the dominant single-silo,
        // no-resize case - every per-entry ForwardLocalWriteToShadowIfNeededAsync
        // resolves to a null target and returns synchronously, so the whole
        // batch loop is dead work. Skip it entirely (and its async state
        // machine) by returning a completed task. The steady-state caller
        // already resumed synchronously here, so this preserves the existing
        // yield behaviour while eliminating the per-batch async machinery.
        if (state.State.SplitInProgress is null && state.State.MovedAwaySlots.Count == 0)
        {
            return Task.CompletedTask;
        }

        return ForwardLocalWritesToShadowSlowAsync(entries);
    }

    private async Task ForwardLocalWritesToShadowSlowAsync(List<KeyValuePair<string, byte[]>> entries)
    {
        foreach (var entry in entries)
        {
            if (LatticeAtomicBatchContext.Deletes(entry.Key))
                await ForwardStagedDeleteAsync(entry.Key);
            else
                await ForwardLocalWriteToShadowIfNeededAsync(entry.Key, entry.Value);
        }
    }

    /// <summary>
    /// Dispatches a single per-leaf batched <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetManyAsync"/>
    /// call with the same transient-exception retry envelope the per-key
    /// <c>SetAsync</c> path uses. The retry is idempotent under LWW: each
    /// retry advances the leaf's HLC, but the dominant per-key value the
    /// leaf would have committed on a successful first try is the same
    /// value the retry commits, so a partial-leaf-failure recovery
    /// converges to the same projection state.
    /// <para>
    /// With a <paramref name="collector"/> (a saga's prepared batch, issue #6900) the
    /// leaf reports the stamps it bucketed. A retried call gives the collection up:
    /// the attempt before it may have bucketed some keys at stamps the retry does not
    /// report.
    /// </para>
    /// </summary>
    private async Task<SplitResult?> DispatchLeafBatchWithRetryAsync(
        IBPlusLeafGrain leaf,
        List<KeyValuePair<string, byte[]>> slice,
        WalRoutingStamp routing,
        PreparedStampCollector? collector)
    {
        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;
        WalFenceSeamRetry? fenceRetry = null;
        for (int attempt = 0; ; attempt++)
        {
            var rpcTs = Stopwatch.GetTimestamp();
            try
            {
                var result = collector is null
                    ? await LeafSetManyAsync(leaf, slice, routing)
                    : await LeafSetManyPreparedAsync(leaf, slice, routing, collector);
                LatticeMetrics.ShardRootSetManyLeafRpcDuration.Record(
                    Stopwatch.GetElapsedTime(rpcTs).TotalMilliseconds,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                    LatticeMetrics.OperationSetManyTag,
                    LatticeTenantLabel.ForTree(TreeId));
                return result;
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                collector?.MarkIncomplete();
                // Epic #5605, member 2: a hand-off close re-claimed the routing generation
                // this write was admitted under. Re-run the phase check, which re-routes a
                // moved slot, and re-admit under the current generation (section 5).
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                ThrowIfRejectedForAnyKey(slice);
                routing = AdmissionRoutingStamp();
                attempt--;
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                collector?.MarkIncomplete();
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                collector?.MarkIncomplete();
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

                LatticeMetrics.ShardRootSetManyLeafRpcDuration.Record(
                    Stopwatch.GetElapsedTime(rpcTs).TotalMilliseconds,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                    LatticeMetrics.OperationSetManyTag,
                    LatticeTenantLabel.ForTree(TreeId));
            }
        }
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<string>> SetManyWherePredicateAsync(
        List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate)
    {
        EnsureInternalOrigin(LatticeOperation.Write);
        ArgumentNullException.ThrowIfNull(entries);
        ThrowIfShuttingDown();
        var batchSlot = await BeginDecidingBatchWriteAsync();
        try
        {
            ThrowIfRejectedForAnyKey(entries);
            var routing = AdmissionRoutingStamp();
            // The affected-record count is the guard-passing subset, known only once
            // the local apply completes, so the operation is counted here and the
            // record count published on the success path below.
            RecordWrite(records: 0);

            if (entries.Count == 0) return Array.Empty<string>();

            System.Runtime.ExceptionServices.ExceptionDispatchInfo? localFailure = null;
            IReadOnlyList<string> written = Array.Empty<string>();
            var localApplyTs = Stopwatch.GetTimestamp();
            try
            {
                written = await SetManyWhereLocalOnlyAsync(entries, predicate, routing);
            }
            catch (Exception ex)
            {
                localFailure = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex);
            }
            LatticeMetrics.ShardRootSetManyLocalApplyDuration.Record(
                Stopwatch.GetElapsedTime(localApplyTs).TotalMilliseconds,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                LatticeMetrics.OperationSetManyWherePredicateTag,
                LatticeTenantLabel.ForTree(TreeId));

            if (localFailure is null)
            {
                // Mirror only the entries the guard admitted, as written here and
                // at this copy's own stamps (issue #4522): re-evaluating the guard
                // on the destination's copy could admit a different set.
                var forwardTs = Stopwatch.GetTimestamp();
                try
                {
                    if (HasShadowTarget())
                    {
                        var writtenKeys = new HashSet<string>(written, StringComparer.Ordinal);
                        var writtenEntries = entries.FindAll(e => writtenKeys.Contains(e.Key));
                        await MirrorAppliedWritesAsync(
                            writtenKeys,
                            writtenEntries,
                            static (t, s) => t.SetManyAsync(s),
                            static s => ShadowForwardRefusal.PerEntry(s));
                    }
                }
                finally
                {
                    LatticeMetrics.ShardRootSetManyShadowForwardDuration.Record(
                        Stopwatch.GetElapsedTime(forwardTs).TotalMilliseconds,
                        new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                        LatticeTenantLabel.ForTree(TreeId));
                }
                RecordRecordsWritten(written.Count);
                return written;
            }

            localFailure.Throw();
            return written; // unreachable - Throw() always throws.
        }
        finally
        {
            EndBatchWrite(batchSlot);
        }
    }

    /// <summary>
    /// Conditional sibling of <see cref="SetManyLocalOnlyAsync"/>: routes each
    /// entry to its owning leaf, dispatches one
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetManyWherePredicateAsync"/> per leaf, walks
    /// the resulting split promotions, and forwards only the actually-written
    /// entries (those that passed the guard) through the per-key adaptive-split
    /// shadow path. Returns the aggregated written-key set across this shard's
    /// leaves.
    /// </summary>
    private async Task<IReadOnlyList<string>> SetManyWhereLocalOnlyAsync(
        List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate, WalRoutingStamp routing)
    {
        // Flat-tree shortcut: every entry routes to the root leaf. Guarded by
        // node type so a corrupt RootIsLeaf flag over an internal root
        // (issue 899) falls through to the routed non-flat path instead of
        // blind-casting the internal root to a leaf.
        if (state.State.RootIsLeaf && IsLeafGrainId(state.State.RootNodeId!.Value))
        {
            var rootLeafId = state.State.RootNodeId!.Value;
            var leaf = ResolveLeafGrain(rootLeafId);
            await RecordAffectedLeafIfPreparedAsync(rootLeafId);
            var result = await DispatchConditionalLeafBatchWithRetryAsync(leaf, entries, predicate, routing);
            var split = result.Split;
            while (split is not null)
            {
                split = await PromoteRootAsync(split);
            }
            await ForwardWrittenEntriesToShadowIfNeededAsync(entries, result.WrittenKeys);
            return result.WrittenKeys;
        }

        // Non-flat tree: group entries by routed leaf, capturing each leaf's
        // parent path for split promotion (mirrors SetManyLocalOnlyAsync).
        var buckets = new Dictionary<GrainId, LeafBucket>(capacity: 4);
        foreach (var entry in entries)
        {
            var leafId = await TraverseToLeafAsync(entry.Key);
            if (!IsLeafGrainId(leafId))
            {
                leafId = await DescendToLeafForKeyAsync(leafId, entry.Key);
            }
            if (!buckets.TryGetValue(leafId, out var bucket))
            {
                var parents = await CaptureLeafParentPathAsync(entry.Key);
                bucket = new LeafBucket(new List<KeyValuePair<string, byte[]>>(), parents);
                buckets[leafId] = bucket;
            }
            bucket.Slice.Add(entry);
        }

        var orderedBuckets = new List<(GrainId LeafId, LeafBucket Bucket)>(buckets.Count);
        foreach (var (leafId, bucket) in buckets)
        {
            bucket.Leaf = ResolveLeafGrain(leafId);
            await RecordAffectedLeafIfPreparedAsync(leafId);
            orderedBuckets.Add((leafId, bucket));
        }

        var leafDispatchTasks = new Task<ConditionalSetManyResult>[orderedBuckets.Count];
        for (int i = 0; i < orderedBuckets.Count; i++)
        {
            var bucket = orderedBuckets[i].Bucket;
            leafDispatchTasks[i] = DispatchConditionalLeafBatchWithRetryAsync(bucket.Leaf!, bucket.Slice, predicate, routing);
        }
        var leafResults = await Task.WhenAll(leafDispatchTasks);

        // Walk split promotion sequentially per leaf (parent routing tables
        // and the shard root must be mutated serially).
        for (int i = 0; i < orderedBuckets.Count; i++)
        {
            var split = leafResults[i].Split;
            if (split is null) continue;

            // Issue #3265: routed through the durable-intent helper so an
            // interrupted promotion cannot strand a spliced, pinned sibling
            // that no descent reaches.
            split = await PropagateSplitAsync(split, orderedBuckets[i].Bucket.Parents);

            while (split is not null)
            {
                split = await PromoteRootAsync(split);
            }
        }

        // Forward only the written entries per leaf, and aggregate the written
        // set. Each leaf's WrittenKeys is an in-order subsequence of its slice,
        // so the forward uses an alloc-free two-pointer walk.
        var totalWritten = 0;
        for (int i = 0; i < leafResults.Length; i++)
            totalWritten += leafResults[i].WrittenKeys.Count;

        if (totalWritten == 0)
            return Array.Empty<string>();

        var aggregated = new List<string>(totalWritten);
        for (int i = 0; i < orderedBuckets.Count; i++)
        {
            var slice = orderedBuckets[i].Bucket.Slice;
            var writtenKeys = leafResults[i].WrittenKeys;
            await ForwardWrittenEntriesToShadowIfNeededAsync(slice, writtenKeys);
            for (int k = 0; k < writtenKeys.Count; k++)
                aggregated.Add(writtenKeys[k]);
        }
        return aggregated;
    }

    /// <summary>
    /// Forwards only the written entries of <paramref name="slice"/> through
    /// the per-key adaptive-split shadow path. <paramref name="writtenKeys"/>
    /// is an in-order subsequence of <paramref name="slice"/>'s keys (the leaf
    /// appends matches while iterating the slice in order), so a two-pointer
    /// walk pairs each written key with its value without an intermediate set.
    /// </summary>
    private async Task ForwardWrittenEntriesToShadowIfNeededAsync(
        List<KeyValuePair<string, byte[]>> slice, IReadOnlyList<string> writtenKeys)
    {
        if (writtenKeys.Count == 0) return;
        var w = 0;
        for (int i = 0; i < slice.Count && w < writtenKeys.Count; i++)
        {
            if (string.Equals(slice[i].Key, writtenKeys[w], StringComparison.Ordinal))
            {
                await ForwardLocalWriteToShadowIfNeededAsync(slice[i].Key, slice[i].Value);
                w++;
            }
        }
    }

    /// <summary>
    /// Conditional sibling of <see cref="DispatchLeafBatchWithRetryAsync"/>:
    /// dispatches a single per-leaf
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetManyWherePredicateAsync"/> call under the
    /// same transient-exception retry envelope. Idempotent under LWW: a retry
    /// re-evaluates the guard against the same committed values and converges
    /// to the same projection state.
    /// </summary>
    private async Task<ConditionalSetManyResult> DispatchConditionalLeafBatchWithRetryAsync(
        IBPlusLeafGrain leaf,
        List<KeyValuePair<string, byte[]>> slice,
        LatticePredicateNode predicate,
        WalRoutingStamp routing)
    {
        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;
        WalFenceSeamRetry? fenceRetry = null;
        for (int attempt = 0; ; attempt++)
        {
            var rpcTs = Stopwatch.GetTimestamp();
            try
            {
                var result = await LeafSetManyWherePredicateAsync(leaf, slice, predicate, routing);
                LatticeMetrics.ShardRootSetManyLeafRpcDuration.Record(
                    Stopwatch.GetElapsedTime(rpcTs).TotalMilliseconds,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                    LatticeMetrics.OperationSetManyWherePredicateTag,
                    LatticeTenantLabel.ForTree(TreeId));
                return result;
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                // Epic #5605, member 2: a hand-off close re-claimed the routing generation
                // this write was admitted under. Re-run the phase check, which re-routes a
                // moved slot, and re-admit under the current generation (section 5).
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                ThrowIfRejectedForAnyKey(slice);
                routing = AdmissionRoutingStamp();
                attempt--;
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

                LatticeMetrics.ShardRootSetManyLeafRpcDuration.Record(
                    Stopwatch.GetElapsedTime(rpcTs).TotalMilliseconds,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                    LatticeMetrics.OperationSetManyWherePredicateTag,
                    LatticeTenantLabel.ForTree(TreeId));
            }
        }
    }

    /// <summary>
    /// Walks root -> ... -> immediate-parent for <paramref name="key"/>,
    /// returning the list of internal ancestors in root-to-immediate-parent
    /// order. Excludes the leaf itself. Reuses the same cached routing
    /// snapshots <c>TraverseToLeafAsync</c> does, so steady-state cost is
    /// dominated by dictionary lookups - no additional grain RPCs in the
    /// hot path.
    /// </summary>
    private async Task<List<GrainId>> CaptureLeafParentPathAsync(string key)
    {
        var parents = new List<GrainId>(capacity: 4);
        var currentId = state.State.RootNodeId!.Value;

        // Flag-trusting walk that records each ancestor. Skipped for a
        // single-leaf tree; the type-extension below corrects a corrupt
        // RootIsLeaf / ChildrenAreLeaves flag that stopped the walk on an
        // internal node (issue 899) so the captured path still reaches the
        // real leaf's parent. For a healthy tree (or a non-runtime test
        // factory where IsLeafGrainId is always true) the extension loop never
        // runs and the captured path is identical to the pre-guard walk.
        if (!state.State.RootIsLeaf)
        {
            while (true)
            {
                var snapshot = await GetRoutingTableSnapshotAsync(currentId);
                var (childId, childrenAreLeaves) = snapshot.Route(key);
                parents.Add(currentId);
                currentId = childId;
                if (childrenAreLeaves)
                {
                    break;
                }
            }
        }

        while (!IsLeafGrainId(currentId))
        {
            parents.Add(currentId);
            var snapshot = await GetRoutingTableSnapshotAsync(currentId);
            var (childId, _) = snapshot.Route(key);
            currentId = childId;
        }

        return parents;
    }

    public async Task<bool> DeleteAsync(string key)
    {
        EnsureInternalOrigin(LatticeOperation.Delete);
        ThrowIfShuttingDown();
        if (!await PrepareForReadAsync()) return false;
        await EnsureNoRowIsOnReplacedRootAsync();
        await EnsureRoutingGenerationAsync();
        ThrowIfRejectedForKey(key);
        var routing = AdmissionRoutingStamp();
        RecordWrite();

        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;
        WalFenceSeamRetry? fenceRetry = null;
        var progress = new WriteProgress();
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                bool result;
                GrainId leafId;
                if (state.State.RootIsLeaf && IsLeafGrainId(state.State.RootNodeId!.Value))
                {
                    leafId = state.State.RootNodeId!.Value;
                }
                else
                {
                    // Traverse to the leaf.
                    leafId = await TraverseToLeafAsync(key);
                    // Guard: route to a real leaf even if a corrupt RootIsLeaf /
                    // ChildrenAreLeaves flag resolved an internal node (issue 899).
                    if (!IsLeafGrainId(leafId))
                    {
                        leafId = await DescendToLeafForKeyAsync(leafId, key);
                    }
                }

                var leafGrain = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
                await RecordAffectedLeafIfPreparedAsync(leafId);
                await MarkLeafDirtyAsync(leafId);
                var deleted = await DeleteOnLeafAsync(leafGrain, key, routing);
                progress.Applied();
                result = deleted.Deleted;

                // Link any leaf split the delete caused (issue #3523). A split
                // that interleaved with the leaf's WAL append can leave the
                // tombstone outside the leaf's span; the leaf then relocates it
                // to the sibling that declares the key, and that merge can
                // divide the sibling. Only this grain can link the new leaf.
                if (deleted.Split is { } deleteSplit)
                {
                    await LinkSplitAsync(deleteSplit);
                }

                // Shadow-forward the prepared tombstone to the split
                // destination and install the destination-side shadow marker
                // (issue 1117 - the delete flavour of the PR 1115 write fix).
                // A plain delete forwards its tombstone, without a marker (#6981).
                await ForwardStagedDeleteAsync(key);
                // For online resize, tombstones MUST be forwarded - the
                // destination tree becomes authoritative at swap, so a tombstone
                // that never reached it would leave the key alive post-swap. The
                // mirror ships the tombstone row at this copy's own stamp (issue
                // #4522). This differs from the adaptive-split path, where
                // post-swap cleanup restores convergence within one tree.
                // A delete that found nothing to delete stored no tombstone.
                if (HasShadowTarget() && await TakenAsChangesAsync([key]) is { Count: > 0 } changes)
                {
                    using (TakenAsChange.InPlaceOfDeletes(changes))
                        await MirrorAppliedWritesAsync(MirroredKey(key), new KeyValuePair<string, byte[]>(key, changes[key].Value), static (t, s) => t.SetAsync(s.Key, s.Value));
                    return result;
                }

                await MirrorAppliedWritesAsync(MirroredKey(key), key, static (t, s) => t.DeleteAsync(s), rowsWritten: result);
                return result;
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                progress.Failed(routingStale);
                // Epic #5605, member 2: a hand-off close re-claimed the routing generation
                // this write was admitted under. Re-run the phase check, which re-routes a
                // moved slot, and re-admit under the current generation (section 5).
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                ThrowIfRejectedForKey(key);
                routing = AdmissionRoutingStamp();
                attempt--;
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                progress.Failed(fenceStale);
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (LatticeSaturatedException refused) when (progress.HasBegun && !ShouldRetryLeafDispatch(refused, attempt, retryDeadline))
            {
                throw progress.Tell(refused);
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                progress.Failed(ex);
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

                // Retry - same rationale as SetAsync.
            }
        }
    }

    /// <summary>
    /// Deletes <paramref name="key"/> on <paramref name="leaf"/> through
    /// <see cref="IBPlusLeafGrain.DeleteTrackedAsync"/>, so any split the delete
    /// caused comes back to be linked, falling back to
    /// <see cref="IBPlusLeafGrain.DeleteAsync"/> when the leaf is hosted on a
    /// silo that predates the tracked method.
    /// <para>
    /// The fallback exists only for a rolling upgrade. An older silo cannot
    /// resolve the new method's request type, so it rejects the message before
    /// the leaf runs any of it and the caller receives the type-resolution
    /// fault; see <see cref="IsLeafMethodUnavailableFault"/>. Because nothing
    /// ran, re-issuing the delete through the older method is safe. Any other
    /// fault propagates unchanged, so a delete that did run is never
    /// re-issued. The fallback cannot report a split, which leaves an
    /// upgrading cluster exposed to the pre-fix orphan window only on the
    /// older leaves, never worse than before.
    /// </para>
    /// </summary>
    private static async Task<LeafDeleteResult> DeleteOnLeafAsync(IBPlusLeafGrain leaf, string key, WalRoutingStamp routing)
    {
        // Epic #5605, member 2: the stamped method carries the routing generation the
        // delete was admitted under; an older leaf answers it "method unknown".
        if (!routing.ForcesUnstamped)
        {
            try
            {
                return await leaf.DeleteTrackedStampedAsync(key, routing);
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
            }
        }

        try
        {
            return await leaf.DeleteTrackedAsync(key);
        }
        catch (Exception ex) when (IsLeafMethodUnavailableFault(ex))
        {
            return new LeafDeleteResult { Deleted = await leaf.DeleteAsync(key) };
        }
    }

    /// <summary>
    /// Whether <paramref name="exception"/> is the fault a silo raises when it
    /// cannot decode a request because the request type is unknown to it:
    /// a <see cref="TypeLoadException"/> (an unresolved type alias), an Orleans
    /// <see cref="Orleans.Serialization.SerializerException"/>, or either of
    /// those carried back as an
    /// <see cref="Orleans.Serialization.UnavailableExceptionFallbackException"/>.
    /// Searches the inner-exception chain, since the fault can arrive wrapped.
    /// Such a fault is raised before the target grain runs, which is what makes
    /// retrying through an older method safe (see <see cref="DeleteOnLeafAsync"/>).
    /// </summary>
    internal static bool IsLeafMethodUnavailableFault(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            switch (current)
            {
                case TypeLoadException:
                case Orleans.Serialization.SerializerException:
                    return true;
                case Orleans.Serialization.UnavailableExceptionFallbackException fallback
                    when fallback.ExceptionType is { } type
                        && (type.Contains(nameof(TypeLoadException), StringComparison.Ordinal)
                            || type.StartsWith("Orleans.Serialization.", StringComparison.Ordinal)):
                    return true;
            }
        }

        return false;
    }

    // Mutating, and therefore the one site where the stall ceiling abandons work
    // in flight rather than merely an idle read. That is safe: a range delete is
    // idempotent (it writes tombstones under last-writer-wins), the shadow
    // forward it awaits is itself independently bounded by ShardForwardTimeout,
    // and convergence is separately guaranteed by the split coordinator's drain.
    // An abandoned continuation therefore completes harmlessly unobserved on the
    // activation's own scheduler, and the caller safely retries from the last
    // continuation token it was given.
    public Task<ShardRangeDeletePage> DeleteRangeBoundedAsync(string startInclusive, string endExclusive, LatticePredicateNode? predicate = null)
    {
        var scan = BeginScanPage(nameof(DeleteRangeBoundedAsync));
        return GuardScanPageAsync(
            scan,
            DeleteRangeBoundedCoreAsync(startInclusive, endExclusive, predicate, scan, ticket: null));
    }

    /// <inheritdoc />
    public Task<ShardRangeDeletePage> DeleteRangeBoundedStampedAsync(
        string startInclusive,
        string endExclusive,
        LatticePredicateNode? predicate,
        RangeDeleteFenceTicket ticket)
    {
        var scan = BeginScanPage(nameof(DeleteRangeBoundedStampedAsync));
        return GuardScanPageAsync(
            scan,
            DeleteRangeBoundedCoreAsync(startInclusive, endExclusive, predicate, scan, ticket.Generation > 0 ? ticket : null));
    }

    /// <summary>How many counters a batch of a range delete reports before it stops at the next leaf (#7033).</summary>
    internal const int MaxNewerCrdtKeysPerPage = 256;

    private async Task<ShardRangeDeletePage> DeleteRangeBoundedCoreAsync(
        string startInclusive,
        string endExclusive,
        LatticePredicateNode? predicate,
        ScanPageWalk scan,
        RangeDeleteFenceTicket? ticket)
    {
        var fencedWalk = ticket is not null;
        EnsureInternalOrigin(LatticeOperation.RangeDelete);
        ThrowIfShuttingDown();
        if (!await PrepareForReadAsync()) return new ShardRangeDeletePage();
        await EnsureNoRowIsOnReplacedRootAsync();
        // The tombstones are mirrored to a fold's survivor and to a resize's or online
        // snapshot's copy leaf by leaf below; a split's target gets them from the
        // coordinator's drains. No explicit reject check is
        // performed here because the LatticeGrain has already routed the range delete
        // to the correct shard via the current ShardMap.
        // The affected-record count is the number of entries actually tombstoned,
        // known only once the leaf-chain walk completes, so the operation is
        // counted here and the record count published just before returning.
        RecordWrite(records: 0);

        // Find the starting leaf for the range.
        scan.Phase = ScanPagePhase.Descent;
        GrainId leafId;
        if (state.State.RootIsLeaf)
        {
            leafId = state.State.RootNodeId!.Value;
        }
        else
        {
            leafId = await TraverseToLeafAsync(startInclusive);
        }

        // Guard: route to a real leaf even if a corrupt RootIsLeaf /
        // ChildrenAreLeaves flag resolved an internal node (issue 899).
        if (!IsLeafGrainId(leafId))
        {
            leafId = await DescendToLeafForKeyAsync(leafId, startInclusive);
        }

        // Walk the leaf chain, tombstoning matching entries in each leaf.
        // Terminate on the first leaf that reports PastRange=true:
        // deleting zero is NOT a valid termination signal on multi-shard trees,
        // where early leaves can be sparse yet later leaves contain range-matching
        // entries.
        //
        // For a predicate-filtered delete, accumulate every leaf's matched
        // key set so the single per-shard DeleteRange notification carries the
        // exact tombstone closure - replication apply then reproduces it
        // without re-evaluating the predicate.
        var totalDeleted = 0;
        var totalWritten = 0;
        SortedDictionary<int, int>? frozenSlots = null;
        List<string>? matchedKeys = predicate is null ? null : [];
        List<string>? newerCrdtKeys = null;
        // Work bound (issue 1956). Releasing this non-reentrant shard between
        // batches does NOT weaken any documented guarantee: LatticeGrain
        // already fans this out to every physical shard in parallel with no
        // cross-shard atomicity, and the documented visibility is per-key only
        // ("a concurrent saga may be observed as committed for some keys and
        // pending for others"). The whole-shard atomicity of the old unbounded
        // walk was an implementation artifact, not a contract.
        scan.Phase = ScanPagePhase.LeafWalk;
        string? resumeFrom = null;
        ExceptionDispatchInfo? mirrorFault = null;
        // The lowest key the walk has not yet covered: where a re-route off a
        // reclaim-retired leaf descends again (issue #5182).
        var seekKey = startInclusive;
        var retiredLeafReroutes = 0;
        while (true)
        {
            StandDownIfCeilingFired(scan, leafId);
            var leafGrain = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
            // Result, sibling pointer and bounds in one turn: the walk needs the
            // pointer on every leaf it does not stop at and the bounds on every
            // hop where the budget asks it to yield, all plain state reads taken
            // after the delete (and any split it caused) completed.
            LeafRangeDeletePage page;
            WalFenceSeamRetry? fenceRetry = null;
            while (true)
            {
                try
                {
                    // Epic #5605, member 2: a fenced walk stamps the leaf's record with
                    // the tree's range-delete generation its intent handed out, trusted
                    // as given; an unfenced walk goes through the existing method and is
                    // appended unstamped (B2).
                    page = ticket is { } fenced
                        ? await leafGrain.DeleteRangeAndNextSiblingStampedAsync(
                            startInclusive, endExclusive, predicate, WalRoutingStamp.ForTreeRangeDelete(fenced.Generation))
                        : await leafGrain.DeleteRangeAndNextSiblingAsync(startInclusive, endExclusive, predicate);
                    if (ticket is null && (page.Result.Deleted > 0 || page.Result.SealedSlots is { TotalDeleted: > 0 }))
                    {
                        RecordUnfencedRangeDeleteAppend(fencedWalk
                            ? LatticeMetrics.UnstampedSourceRangeDeletePastIntent
                            : LatticeMetrics.UnstampedSourceRangeDeleteUnfenced);
                    }

                    break;
                }
                catch (WalRoutingGenerationStaleException) when (ticket is { } rejected)
                {
                    // The intent's generation was re-claimed by a close. Re-stamp only
                    // under this walk's own intent (rule 3); once it has closed, go on
                    // unstamped, as 10.2.0 would. Nothing was applied by the rejected call.
                    var current = await grainFactory
                        .GetGrain<ITreeRangeDeleteFenceGrain>(TreeId)
                        .GetOpenIntentGenerationAsync(rejected.IntentId);
                    ticket = current is { } generation ? rejected with { Generation = generation } : null;
                }
                catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
                {
                    // Epic #5605: the leaf activation was superseded; the walk step
                    // retries against the live one until the operation's deadline.
                    fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                }
                catch (LeafRetiredException) when (retiredLeafReroutes < MaxRangeDeleteRetiredLeafReroutes)
                {
                    // Issue #5182: empty-leaf reclaim retired this leaf, so the walk
                    // reached it on a stale route. It refused before applying
                    // anything; re-resolve the owner of the uncovered range and go on.
                    retiredLeafReroutes++;
                    leafId = await RerouteRangeDeleteOffRetiredLeafAsync(leafId, seekKey);
                    leafGrain = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
                }
            }

            retiredLeafReroutes = 0;
            if (page.KeyRange.HighKeyExclusive is { } covered && string.CompareOrdinal(covered, seekKey) > 0)
                seekKey = covered;

            var result = page.Result;
            totalDeleted += result.Deleted;
            var written = result.Deleted + (result.SealedSlots?.TotalDeleted ?? 0);
            totalWritten += written;
            AddFrozenSlots(result.SealedSlots, ref frozenSlots);
            scan.Budget.RecordLeafVisited();
            if (written > 0)
                await MarkLeafDirtyAsync(leafId);
            if (matchedKeys is not null && result.MatchedKeys is { Count: > 0 })
                matchedKeys.AddRange(result.MatchedKeys);
            if (predicate is null && result.NewerCrdtKeys is { Count: > 0 } newer)
                (newerCrdtKeys ??= []).AddRange(newer);

            // Link any leaf split the range delete caused (issue #3523); see
            // DeleteAsync. An older leaf never sets Split, so this is inert
            // across a rolling upgrade.
            if (result.Split is { } rangeSplit)
                await LinkSplitAsync(rangeSplit);

            if (mirrorFault is null && (state.State.SplitInProgress is not null || HasShadowTarget()))
            {
                try
                {
                    await MirrorRangeDeleteToFoldSurvivorAsync(leafGrain, startInclusive, endExclusive, result.SealedSlots);
                    await MirrorRangeDeleteToCopyAsync(leafGrain, startInclusive, endExclusive, result.PastRange);
                }
                catch (Exception ex)
                {
                    // Raised once the notification below is out: a repeated predicate delete
                    // no longer matches these keys, so it would never publish them.
                    mirrorFault = ExceptionDispatchInfo.Capture(ex);
                }
            }

            if (result.PastRange)
                break;

            // Resume by KEY, never by leaf grain id: grains are virtual, so a
            // leaf reclaimed between two batches would activate empty with no
            // siblings and silently end the walk, leaving part of the range
            // undeleted. The current leaf's exclusive high bound is exactly
            // where the next leaf begins. When a leaf declares no high bound
            // there is no safe key to resume from, so the walk continues rather
            // than risk truncating - the same "only stop where you can resume"
            // rule the read-path bound follows. A leaf that is dividing is not a
            // stopping point either: its high bound still covers rows that have
            // moved to the sibling it links (#6968).
            var nextSibling = page.NextSibling;
            if (nextSibling is null)
                break;

            if ((scan.Budget.ShouldYield() || newerCrdtKeys?.Count >= MaxNewerCrdtKeysPerPage)
                && page.KeyRange.HighKeyExclusive is { } high
                && string.CompareOrdinal(high, startInclusive) > 0
                && string.CompareOrdinal(high, endExclusive) < 0
                && await BoundedLeafWalk.CanStopBeforeAsync(grainFactory, nextSibling.Value, high))
            {
                resumeFrom = high;
                break;
            }

            leafId = nextSibling.Value;
        }

        // Published per batch: the union across batches is the same tombstone
        // closure the single unbounded notification carried, so replication
        // apply still reproduces it without re-evaluating the predicate.
        //
        // This post-loop publish is also why this walk deliberately publishes
        // NO bankable partial for the page-fill ceiling (issue 2807), unlike
        // every other bounded walk on this grain. Banking one would hand the
        // caller a resume key past a prefix whose tombstones were applied
        // locally but whose notification never reached here, so the caller
        // would resume beyond it and the replication closure for that prefix
        // would be orphaned permanently. Today's ceiling fault is instead
        // self-healing: the caller sees ScanPageStalledException, retries from
        // startInclusive, and re-publishes the whole closure - a repeated
        // tombstone being idempotent. A cheaper walk is not worth trading a
        // loud retry for a silent divergence.
        await PublishDeleteRangeAsync(startInclusive, endExclusive, matchedKeys);
        RecordRecordsWritten(totalWritten);
        mirrorFault?.Throw();
        return new ShardRangeDeletePage
        {
            Deleted = totalDeleted,
            ResumeFromInclusive = resumeFrom,
            FrozenSlots = SealedSlotDeletes.From(state.State.SplitInProgress?.VirtualShardCount ?? 0, frozenSlots),
            NewerCrdtKeys = newerCrdtKeys,
        };
    }

    /// <summary>
    /// Adds the slots of <paramref name="reported"/> that the migration in progress has frozen
    /// on this shard (#6963). A slot of an earlier migration is not one: the shard map changed
    /// before that migration completed, so a caller that checks the map sees it moved.
    /// </summary>
    private void AddFrozenSlots(SealedSlotDeletes? reported, ref SortedDictionary<int, int>? frozenSlots)
    {
        if (reported is null
            || state.State.SplitInProgress is not { Phase: ShardSplitPhase.Reject } migration
            || migration.VirtualShardCount != reported.VirtualShardCount)
        {
            return;
        }

        for (var i = 0; i < reported.Slots.Length; i++)
        {
            var slot = reported.Slots[i];
            if (migration.IsMovedSlot(slot))
            {
                frozenSlots ??= [];
                frozenSlots[slot] = frozenSlots.GetValueOrDefault(slot) + reported.Deleted[i];
            }
        }
    }

    /// <inheritdoc />
    public Task<ShardRangeClockPage> GetRangeClockBoundedAsync(string startInclusive, string endExclusive)
    {
        var scan = BeginScanPage(nameof(GetRangeClockBoundedAsync));
        return GuardScanPageAsync(scan, GetRangeClockBoundedCoreAsync(startInclusive, endExclusive, scan));
    }

    private async Task<ShardRangeClockPage> GetRangeClockBoundedCoreAsync(
        string startInclusive,
        string endExclusive,
        ScanPageWalk scan)
    {
        EnsureInternalOrigin(LatticeOperation.RangeDelete);
        if (!await PrepareForReadAsync()) return new ShardRangeClockPage();

        // The same descent and chain walk as DeleteRangeBoundedCoreAsync, so the
        // probe covers every leaf the delete can tombstone (issue #4530). It may
        // visit one leaf more - a leaf that declares no high bound is followed to
        // its sibling - which only raises the maximum.
        scan.Phase = ScanPagePhase.Descent;
        GrainId leafId = state.State.RootIsLeaf
            ? state.State.RootNodeId!.Value
            : await TraverseToLeafAsync(startInclusive);
        if (!IsLeafGrainId(leafId))
        {
            leafId = await DescendToLeafForKeyAsync(leafId, startInclusive);
        }

        scan.Phase = ScanPagePhase.LeafWalk;
        var max = HybridLogicalClock.Zero;
        string? resumeFrom = null;
        while (true)
        {
            StandDownIfCeilingFired(scan, leafId);
            var leafGrain = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
            // Clock, bounds and sibling pointer in one turn: the walk needs all
            // three on every leaf it does not stop at, and all are plain state
            // reads.
            var link = await leafGrain.GetClockAndNextSiblingAsync();
            var clock = link.Clock;
            if (clock > max) max = clock;
            scan.Budget.RecordLeafVisited();

            var bounds = link.KeyRange;
            if (bounds.HighKeyExclusive is { } high)
            {
                if (string.CompareOrdinal(high, endExclusive) >= 0)
                    break;
                if (scan.Budget.ShouldYield() && string.CompareOrdinal(high, startInclusive) > 0)
                {
                    resumeFrom = high;
                    break;
                }
            }

            var nextSibling = link.NextSibling;
            if (nextSibling is null)
                break;

            leafId = nextSibling.Value;
        }

        return new ShardRangeClockPage { MaxClock = max, ResumeFromInclusive = resumeFrom };
    }

    /// <inheritdoc />
    public async Task<int> DeleteRangeAsync(string startInclusive, string endExclusive, LatticePredicateNode? predicate = null)
    {
        // Retained for wire compatibility with a caller from an older build
        // that has not adopted the bounded protocol. Drives the bounded walk to
        // completion inside this one call, so such a caller sees exactly the
        // behaviour it always did, including the whole-shard atomicity.
        var total = 0;
        var from = startInclusive;
        while (true)
        {
            var page = await DeleteRangeBoundedAsync(from, endExclusive, predicate);
            total += page.Deleted;
            if (page.ResumeFromInclusive is not { } next)
                return total;
            from = next;
        }
    }

    public Task<int> CountAsync() => CountAsync(null, null);

    public async Task<int> CountAsync(string? startInclusive, string? endExclusive)
    {
        // Retained for wire compatibility with a caller from an older build
        // that has not adopted the bounded protocol. Drives the bounded walk to
        // completion inside this one call, so such a caller sees exactly the
        // behaviour it always did.
        var total = 0;
        var from = startInclusive;
        while (true)
        {
            var page = await CountBoundedAsync(from, endExclusive);
            total += page.Count;
            if (page.ResumeFromInclusive is not { } next)
                return total;
            from = next;
        }
    }

    /// <inheritdoc />
    public Task<ShardCountPage> CountBoundedAsync(string? startInclusive, string? endExclusive)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new ShardCountPage { Count = 0 });
        var scan = BeginScanPage(nameof(CountBoundedAsync));
        return GuardScanPageAsync(scan, CountBoundedCoreAsync(startInclusive, endExclusive, scan));
    }

    private async Task<ShardCountPage> CountBoundedCoreAsync(
        string? startInclusive,
        string? endExclusive,
        ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        if (!await PrepareForReadAsync()) return new ShardCountPage { Count = 0 };
        RecordRead();

        if (state.State.RootNodeId is null)
            return new ShardCountPage { Count = 0 };

        // Descend to the leaf owning the resume key rather than restarting at
        // the leftmost leaf, so a resumed walk does not re-count what earlier
        // batches already counted. Resuming by key (never by leaf grain id) is
        // what makes this safe across a structural change between batches.
        scan.Phase = ScanPagePhase.Descent;
        GrainId? leafId = await ResolveWalkStartLeafAsync(startInclusive);
        if (leafId is null) return new ShardCountPage { Count = 0 };

        // if any virtual slots have been split away, we cannot trust
        // the leaf-level count (it includes orphan moved-slot entries). Walk
        // the keys and filter. The fast path (no splits) is preserved when
        // MovedAwaySlots is empty. The [startInclusive, endExclusive) bounds
        // are pushed all the way to the leaf so counting stays server-side:
        // a fully-covered leaf returns its full count and a boundary leaf
        // returns only the in-range subset, never materialising keys across
        // the lattice->caller wire.
        var hasMovedAway = state.State.MovedAwaySlots.Count > 0
            && state.State.MovedAwayVirtualShardCount is not null;

        scan.Phase = ScanPagePhase.LeafWalk;
        var total = 0;
        string? resumeFrom = null;
        var currentId = leafId.Value;
        // A chain threading an orphan (issue 3271) reaches the orphan's shadow
        // copy of a live leaf's rows; counting every leaf reached over-counted
        // by exactly those rows (issue 6199). The keys path judges rows through
        // the same watermark the scans use; the count fast path has no keys, so
        // it judges each leaf by its declared bounds.
        var chain = ScanChainCursor.Forward();
        var countChain = default(CountChainBounds);
        var afterDividing = false;
        while (true)
        {
            StandDownIfCeilingFired(scan, currentId);
            var leaf = LeafGrainForScan(currentId);
            var leafCount = 0;
            LeafChainLink link;
            bool trusted;
            string? watermark;
            if (hasMovedAway)
            {
                var page = await leaf.GetKeysAndNextSiblingAsync(startInclusive, await EndWithinLeafAsync(leaf, endExclusive));
                var keys = page.Keys;
                chain.BeginLeaf();
                watermark = chain.Watermark;
                for (int i = 0; i < keys.Count; i++)
                {
                    if (!chain.Admit(keys[i])) continue;
                    if (!IsSlotMovedAway(keys[i])) leafCount++;
                }
                link = page.Link;
                trusted = chain.TrustsBounds(link.KeyRange);
                if (chain.TryClaimWarning() && !afterDividing)
                    WarnScanChainRegression(scan, currentId, watermark);
            }
            else
            {
                var page = await leaf.CountAndNextSiblingAsync(startInclusive, await EndWithinLeafAsync(leaf, endExclusive));
                link = page.Link;
                watermark = countChain.PreviousHigh;
                trusted = countChain.Admit(link.KeyRange);
                if (trusted)
                    leafCount = page.Count;
                else if (!afterDividing)
                    WarnScanChainRegression(scan, currentId, watermark);
            }
            total += leafCount;
            scan.Budget.RecordLeafVisited();

            // Bounds and successor accompany both the count and moved-slot
            // keys. A regressed leaf's bounds are not its own to claim, so they
            // steer neither termination nor resume.
            LeafKeyRange? bounds = trusted ? link.KeyRange : null;

            // Past-range early exit (issue 1971). Without this a narrow range
            // still costs a walk to the end of the shard's chain.
            if (leafCount == 0
                && endExclusive is not null
                && bounds?.LowKeyInclusive is { } low
                && string.CompareOrdinal(low, endExclusive) >= 0)
            {
                break;
            }

            // Resume by KEY, never by leaf grain id: grains are virtual, so a
            // leaf reclaimed between two batches would activate empty with no
            // siblings and silently end the walk, under-counting. The current
            // leaf's exclusive high bound is exactly where the next leaf
            // begins. When a leaf declares no usable high bound there is no
            // safe key to resume from, so the walk continues rather than risk
            // truncating - the same "only stop where you can resume" rule the
            // range-delete and page-fill bounds follow.
            //
            // The next sibling is read FIRST so a resume key is only ever
            // returned when there is genuinely more chain to walk. Yielding one
            // from the last leaf would make the caller re-descend to a leaf it
            // has already counted, which - unlike a range delete, where a
            // repeated tombstone is idempotent - would double-count and never
            // terminate.
            // A dividing leaf has answered for its new sibling too (#6966).
            var next = link.NextSibling;
            if (next is null || link.AnsweredToTheEnd) break;
            afterDividing = link.Dividing;

            var boundary = bounds is { } trustedBounds
                ? ResumeKeyFrom(trustedBounds, startInclusive, endExclusive)
                : null;
            if (boundary is not null)
            {
                // Bankable checkpoint (issue 2807). `total` covers exactly the
                // leaves up to this boundary and the next batch resumes at it,
                // so a ceiling fire from here costs the caller a batch boundary
                // rather than the whole attempt. Published against the leaf
                // just completed, never the one whose read is in flight, or the
                // resumed batch would re-count it.
                PublishScanPagePartial(
                    scan,
                    new ShardCountPage { Count = total, ResumeFromInclusive = boundary });

                if (scan.Budget.ShouldYield())
                {
                    resumeFrom = boundary;
                    break;
                }
            }

            currentId = next.Value;
        }

        return new ShardCountPage { Count = total, ResumeFromInclusive = resumeFrom };
    }

    /// <summary>
    /// Resolves the leaf a bounded chain walk should start at, honouring an
    /// optional resume key.
    /// <para>
    /// A resume position is always a <b>key</b>, never a leaf grain id: Orleans
    /// grains are virtual, so a leaf reclaimed between two turns would activate
    /// empty with null siblings and the walk would conclude it had reached the
    /// end of the chain, silently truncating. Re-descending by key lands on
    /// whichever leaf now owns it, at the cost of one traversal (issue 1955).
    /// </para>
    /// <para>
    /// A leaf root holds the shard's only leaf, so there is nothing to descend
    /// through and no resume position to honour.
    /// </para>
    /// </summary>
    private async Task<GrainId?> ResolveWalkStartLeafAsync(string? resumeFromInclusive)
    {
        // Decided by node TYPE, as the walks that call this are (issue 899): a
        // RootIsLeaf flag left true over an internal root would otherwise restart
        // a resumed walk at the leftmost leaf, re-walking - and, for an aggregate,
        // re-counting - every leaf before the resume key (issue #5460).
        if (resumeFromInclusive is null || RootIsLeafTyped)
        {
            return await GetLeftmostLeafIdAsync();
        }

        var resolved = await TraverseToLeafAsync(resumeFromInclusive);
        // Guard: route to a real leaf even if a corrupt RootIsLeaf /
        // ChildrenAreLeaves flag resolved an internal node (issue 899).
        if (!IsLeafGrainId(resolved))
            resolved = await DescendToLeafForKeyAsync(resolved, resumeFromInclusive);
        return resolved;
    }

    /// <inheritdoc />
    public async Task<bool> AnyAsync()
    {
        // Retained for wire compatibility with a caller from an older build
        // that has not adopted the bounded protocol. Drives the bounded walk to
        // completion inside this one call.
        string? cursor = null;
        while (true)
        {
            var page = await AnyBoundedAsync(cursor);
            if (page.Found) return true;
            if (page.ResumeFromInclusive is not { } next) return false;
            cursor = next;
        }
    }

    /// <inheritdoc />
    public Task<ShardAnyPage> AnyBoundedAsync(string? resumeFromInclusive)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new ShardAnyPage { Found = false });
        var scan = BeginScanPage(nameof(AnyBoundedAsync));
        return GuardScanPageAsync(scan, AnyBoundedCoreAsync(resumeFromInclusive, scan));
    }

    private async Task<ShardAnyPage> AnyBoundedCoreAsync(string? resumeFromInclusive, ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        if (!await PrepareForReadAsync()) return new ShardAnyPage { Found = false };
        RecordRead();

        if (state.State.RootNodeId is null)
            return new ShardAnyPage { Found = false };

        scan.Phase = ScanPagePhase.Descent;
        var leafId = await ResolveWalkStartLeafAsync(resumeFromInclusive);
        if (leafId is null) return new ShardAnyPage { Found = false };

        // Short-circuit at the first non-empty leaf. A non-empty shard - the
        // overwhelmingly common case - costs a single leaf call, so the work
        // bound only ever engages on the empty or fully-tombstoned shard that
        // was the unbounded case here.
        scan.Phase = ScanPagePhase.LeafWalk;
        var currentId = leafId.Value;
        while (true)
        {
            StandDownIfCeilingFired(scan, currentId);
            var leaf = LeafGrainForScan(currentId);
            var page = await leaf.CountAndNextSiblingAsync(null, await EndWithinLeafAsync(leaf, null));
            if (page.Count > 0)
                return new ShardAnyPage { Found = true };
            scan.Budget.RecordLeafVisited();

            var link = page.Link;
            var bounds = link.KeyRange;
            var next = link.NextSibling;
            if (next is null) return new ShardAnyPage { Found = false };

            // resultsCollected is 1 because the meaningful unit of progress
            // here is a leaf ruled out, not a row returned: the walk has no
            // output to strand a caller with, so the forward-progress rule the
            // page fills need does not apply. A resume key is still only
            // emitted when a next leaf exists, so the walk cannot stall.
            var boundary = ResumeKeyFrom(bounds, resumeFromInclusive, null);
            if (boundary is not null)
            {
                // Bankable checkpoint (issue 2807): every leaf up to this
                // boundary has been read and none held a live key, which is
                // exactly what this page says. Banking it is what stops the
                // ceiling turning an emptiness probe over a long tombstoned
                // chain into a walk that can never finish.
                PublishScanPagePartial(
                    scan,
                    new ShardAnyPage { Found = false, ResumeFromInclusive = boundary });

                // Not on a leaf that is dividing (#6968): the resumed probe would skip
                // its new sibling, and could call a shard that holds keys empty.
                if (scan.Budget.ShouldYield()
                    && await BoundedLeafWalk.CanStopBeforeAsync(grainFactory, next.Value, boundary))
                {
                    return new ShardAnyPage { Found = false, ResumeFromInclusive = boundary };
                }
            }

            currentId = next.Value;
        }
    }

    /// <inheritdoc />
    public async Task<ShardCountResult> CountWithMovedAwayAsync()
    {
        // Retained for wire compatibility with a caller from an older build
        // that has not adopted the bounded protocol. Drives the bounded walk to
        // completion, summing the counts and UNIONING the moved-away slot sets
        // so the result is identical to the old single-pass walk.
        var total = 0;
        HashSet<int>? movedSet = null;
        string? cursor = null;
        while (true)
        {
            var page = await CountWithMovedAwayBoundedAsync(cursor);
            total += page.Count;
            if (page.MovedAwaySlots is { Length: > 0 } slots)
            {
                movedSet ??= [];
                foreach (var slot in slots) movedSet.Add(slot);
            }

            if (page.ResumeFromInclusive is not { } next)
            {
                return new ShardCountResult
                {
                    Count = total,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                };
            }
            cursor = next;
        }
    }

    /// <inheritdoc />
    public Task<ShardCountWithMovedAwayPage> CountWithMovedAwayBoundedAsync(string? resumeFromInclusive)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new ShardCountWithMovedAwayPage { Count = 0 });
        var scan = BeginScanPage(nameof(CountWithMovedAwayBoundedAsync));
        return GuardScanPageAsync(scan, CountWithMovedAwayBoundedCoreAsync(resumeFromInclusive, scan));
    }

    private async Task<ShardCountWithMovedAwayPage> CountWithMovedAwayBoundedCoreAsync(
        string? resumeFromInclusive,
        ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        if (!await PrepareForReadAsync()) return new ShardCountWithMovedAwayPage { Count = 0 };
        RecordRead();

        if (state.State.RootNodeId is null)
            return new ShardCountWithMovedAwayPage { Count = 0 };

        scan.Phase = ScanPagePhase.Descent;
        var leafId = await ResolveWalkStartLeafAsync(resumeFromInclusive);
        if (leafId is null) return new ShardCountWithMovedAwayPage { Count = 0 };

        var hasActiveSplit = state.State.SplitInProgress is { } sip
            && (sip.Phase == ShardSplitPhase.Swap
                || sip.Phase == ShardSplitPhase.Reject
                || sip.Phase == ShardSplitPhase.Complete);
        var hasMovedAway = state.State.MovedAwaySlots.Count > 0
            && state.State.MovedAwayVirtualShardCount is not null;

        scan.Phase = ScanPagePhase.LeafWalk;
        var total = 0;
        HashSet<int>? movedSet = null;
        string? resumeFrom = null;
        var currentId = leafId.Value;
        // Orphan leaves must not contribute (issue 6199); see CountBoundedCoreAsync.
        var chain = ScanChainCursor.Forward();
        var countChain = default(CountChainBounds);
        var afterDividing = false;
        while (true)
        {
            StandDownIfCeilingFired(scan, currentId);
            var leaf = LeafGrainForScan(currentId);
            LeafChainLink link;
            bool trusted;
            if (hasActiveSplit || hasMovedAway)
            {
                var page = await leaf.GetKeysAndNextSiblingAsync(null, await EndWithinLeafAsync(leaf, null));
                var keys = page.Keys;
                chain.BeginLeaf();
                var watermark = chain.Watermark;
                for (int i = 0; i < keys.Count; i++)
                {
                    if (!chain.Admit(keys[i])) continue;
                    if (TryGetMovedAwaySlot(keys[i], out var movedSlot))
                    {
                        (movedSet ??= []).Add(movedSlot);
                        continue;
                    }
                    total++;
                }
                link = page.Link;
                trusted = chain.TrustsBounds(link.KeyRange);
                if (chain.TryClaimWarning() && !afterDividing)
                    WarnScanChainRegression(scan, currentId, watermark);
            }
            else
            {
                var page = await leaf.CountAndNextSiblingAsync(null, await EndWithinLeafAsync(leaf, null));
                link = page.Link;
                var watermark = countChain.PreviousHigh;
                trusted = countChain.Admit(link.KeyRange);
                if (trusted)
                    total += page.Count;
                else if (!afterDividing)
                    WarnScanChainRegression(scan, currentId, watermark);
            }
            scan.Budget.RecordLeafVisited();

            // A dividing leaf has answered for its new sibling too (#6966).
            var next = link.NextSibling;
            if (next is null || link.AnsweredToTheEnd) break;
            afterDividing = link.Dividing;

            var boundary = trusted ? ResumeKeyFrom(link.KeyRange, resumeFromInclusive, null) : null;
            if (boundary is not null)
            {
                // Bankable checkpoint (issue 2807). The moved-away slot set has
                // to ride along or a banked page loses rows silently: a
                // strongly consistent caller re-asks the split's new owner for
                // exactly the slots reported here, so a page that banks the
                // count and drops the slots reports success and omits them.
                PublishScanPagePartial(scan, new ShardCountWithMovedAwayPage
                {
                    Count = total,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                    ResumeFromInclusive = boundary,
                });

                if (scan.Budget.ShouldYield())
                {
                    resumeFrom = boundary;
                    break;
                }
            }

            currentId = next.Value;
        }

        return new ShardCountWithMovedAwayPage
        {
            Count = total,
            MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
            ResumeFromInclusive = resumeFrom,
        };
    }

    /// <inheritdoc />
    public Task<int> CountForSlotsAsync(int[] sortedSlots, int virtualShardCount) =>
        CountForSlotsAsync(sortedSlots, virtualShardCount, null, null);

    /// <inheritdoc />
    public async Task<int> CountForSlotsAsync(int[] sortedSlots, int virtualShardCount, string? startInclusive, string? endExclusive)
    {
        // Retained for wire compatibility with a caller from an older build
        // that has not adopted the bounded protocol.
        var total = 0;
        var from = startInclusive;
        while (true)
        {
            var page = await CountForSlotsBoundedAsync(sortedSlots, virtualShardCount, from, endExclusive);
            total += page.Count;
            if (page.ResumeFromInclusive is not { } next)
                return total;
            from = next;
        }
    }

    /// <inheritdoc />
    public Task<ShardCountPage> CountForSlotsBoundedAsync(
        int[] sortedSlots, int virtualShardCount, string? startInclusive, string? endExclusive)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new ShardCountPage { Count = 0 });
        var scan = BeginScanPage(nameof(CountForSlotsBoundedAsync));
        return GuardScanPageAsync(
            scan,
            CountForSlotsBoundedCoreAsync(sortedSlots, virtualShardCount, startInclusive, endExclusive, scan));
    }

    private async Task<ShardCountPage> CountForSlotsBoundedCoreAsync(
        int[] sortedSlots,
        int virtualShardCount,
        string? startInclusive,
        string? endExclusive,
        ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        ArgumentNullException.ThrowIfNull(sortedSlots);
        if (virtualShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");

        if (!await PrepareForReadAsync()) return new ShardCountPage { Count = 0 };
        RecordRead();

        if (sortedSlots.Length == 0 || state.State.RootNodeId is null)
            return new ShardCountPage { Count = 0 };

        scan.Phase = ScanPagePhase.Descent;
        var leafId = await ResolveWalkStartLeafAsync(startInclusive);
        if (leafId is null) return new ShardCountPage { Count = 0 };

        scan.Phase = ScanPagePhase.LeafWalk;
        var total = 0;
        string? resumeFrom = null;
        var currentId = leafId.Value;
        // Orphan leaves must not contribute (issue 6199); see CountBoundedCoreAsync.
        var chain = ScanChainCursor.Forward();
        var afterDividing = false;
        while (true)
        {
            StandDownIfCeilingFired(scan, currentId);
            var leaf = LeafGrainForScan(currentId);
            // Push the [startInclusive, endExclusive) bound to the leaf so it
            // returns only the in-range keys; the per-slot ownership filter is
            // then applied to that already-bounded set. Both constraints must
            // hold for a key to count, keeping the post-split ranged count
            // exact against the authoritative ShardMap.
            var page = await leaf.GetKeysAndNextSiblingAsync(startInclusive, await EndWithinLeafAsync(leaf, endExclusive));
            var keys = page.Keys;
            chain.BeginLeaf();
            var watermark = chain.Watermark;
            for (int i = 0; i < keys.Count; i++)
            {
                if (!chain.Admit(keys[i])) continue;
                var slot = ShardMap.GetVirtualSlot(keys[i], virtualShardCount);
                if (Array.BinarySearch(sortedSlots, slot) >= 0)
                    total++;
            }
            scan.Budget.RecordLeafVisited();

            // Keep the per-slot filter; topology rides with the keys. A
            // regressed leaf's bounds steer neither termination nor resume.
            var link = page.Link;
            var trusted = chain.TrustsBounds(link.KeyRange);
            if (chain.TryClaimWarning() && !afterDividing)
                WarnScanChainRegression(scan, currentId, watermark);
            var bounds = link.KeyRange;

            // Past-range early exit (issue 1971): a bounded range must not cost
            // a walk to the end of the chain.
            if (trusted
                && keys.Count == 0
                && endExclusive is not null
                && bounds.LowKeyInclusive is { } low
                && string.CompareOrdinal(low, endExclusive) >= 0)
            {
                break;
            }

            // A dividing leaf has answered for its new sibling too (#6966).
            var next = link.NextSibling;
            if (next is null || link.AnsweredToTheEnd) break;
            afterDividing = link.Dividing;

            var boundary = trusted ? ResumeKeyFrom(bounds, startInclusive, endExclusive) : null;
            if (boundary is not null)
            {
                PublishScanPagePartial(
                    scan,
                    new ShardCountPage { Count = total, ResumeFromInclusive = boundary });

                if (scan.Budget.ShouldYield())
                {
                    resumeFrom = boundary;
                    break;
                }
            }

            currentId = next.Value;
        }

        return new ShardCountPage { Count = total, ResumeFromInclusive = resumeFrom };
    }

    private static int[] SortedSlotsArray(HashSet<int> set)
    {
        var arr = new int[set.Count];
        var i = 0;
        foreach (var v in set) arr[i++] = v;
        Array.Sort(arr);
        return arr;
    }

    private async Task<bool> EnsureRootAsync(bool forWrite = false, bool purgedAnswersEmpty = false, Guid? admittedLineage = null)
    {
        // Steady-state fast path: once a root exists, short-circuit with
        // zero storage I/O and no gate acquisition. This is the only path
        // every hot-path read/write pays after the shard is initialised.
        if (state.State.RootNodeId is not null) return true;

        // Slow path: this activation believes the shard is brand new.
        // Serialise the re-read + seed behind the init gate so two
        // interleaved turns cannot both seed a single-leaf root.
        await _ensureRootGate.WaitAsync().ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
        try
        {
            return await EnsureRootSlowWithDeadlineAsync(forWrite, purgedAnswersEmpty, admittedLineage);
        }
        finally
        {
            _ensureRootGate.Release();
        }
    }

    /// <summary>
    /// Bounds the one-time activation-readiness seed
    /// (<see cref="EnsureRootSlowAsync"/>) with the per-tree
    /// <see cref="LatticeOptions.ActivationReadyTimeout"/> deadline.
    /// <para>
    /// The seed runs a chain of cross-grain awaits the first time a
    /// brand-new or freshly-reactivated shard prepares for an operation:
    /// the defensive <c>state.ReadStateAsync</c> re-read, the tree-registry
    /// <c>RegisterAsync</c>, the deterministic root-leaf init pair, and the
    /// initial <c>WriteShardStateAsync</c>. During a startup reshard or a
    /// membership change Orleans can reject or park one of those messages
    /// (the target registry / leaf activation is not yet visible) and leave
    /// the caller-side <c>await</c> neither completing nor faulting. Because
    /// this seed runs while <c>_ensureRootGate</c> is held, a parked seed
    /// pins the gate, every interleaved read/write turn on the activation
    /// stalls behind it, the lattice grain's per-shard fan-out saturates at
    /// its in-flight limit, and the whole write pipeline wedges with no
    /// fault and no activation recycle until the caller-side Orleans
    /// response deadline (30 seconds by default) expires. The deadline abandons
    /// the parked seed (its eventual completion is harmlessly unobserved)
    /// and faults the turn with a <see cref="TimeoutException"/>, which the
    /// existing transient-exception retry envelope on every mutation path
    /// catches and re-runs against refreshed routing / registration once
    /// the startup reshard has settled.
    /// </para>
    /// <para>
    /// Abandoning a parked seed never loses data or double-registers: every
    /// cross-grain step in <see cref="EnsureRootSlowAsync"/> is idempotent
    /// on retry (the registry registration by contract; the leaf-init pair
    /// by its own cycle-1 guard; the shard-state write by the
    /// re-read-and-recheck at the top of the slow path), and a failed
    /// <c>WriteShardStateAsync</c> reverts the in-memory seed so a retry
    /// re-runs cleanly.
    /// </para>
    /// <para>
    /// When the configured timeout is <see cref="Timeout.InfiniteTimeSpan"/>
    /// the seed is awaited unbounded, restoring the historical behaviour.
    /// </para>
    /// </summary>
    /// <returns>
    /// <see langword="false"/> only when <paramref name="purgedAnswersEmpty"/> is
    /// set and the tree has been purged, so the shard has no root and none was
    /// seeded; <see langword="true"/> when the shard has a root.
    /// </returns>
    private async Task<bool> EnsureRootSlowWithDeadlineAsync(bool forWrite, bool purgedAnswersEmpty, Guid? admittedLineage)
    {
        // Read from configuration, not a registry resolve: the tree may not be
        // registered until the seed below runs, and a resolve of a purged id
        // refuses (issue #4219). The value is a non-structural option, so it is
        // the one the resolved options carry.
        var timeout = _cachedOptions?.ActivationReadyTimeout
            ?? optionsResolver.GetConfiguredOptions(TreeId).ActivationReadyTimeout;
        if (timeout == Timeout.InfiniteTimeSpan)
        {
            return await WarmOptionsIfRootedAsync(
                await EnsureRootSlowAsync(forWrite, purgedAnswersEmpty, admittedLineage).ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext));
        }

        using var deadline = new CancellationTokenSource(timeout);
        try
        {
            return await WarmOptionsIfRootedAsync(
                await EnsureRootSlowAsync(forWrite, purgedAnswersEmpty, admittedLineage).WaitAsync(deadline.Token)
                    .ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext));
        }
        catch (OperationCanceledException oce) when (deadline.IsCancellationRequested)
        {
            LatticeMetrics.ActivationReadyTimeouts.Add(
                1, new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                LatticeTenantLabel.ForTree(TreeId));
            throw new ShardActivationTimeoutException(
                $"Activation-readiness seed for shard {MyShardIndex} of tree '{TreeId}' "
                + $"exceeded the {timeout} seed deadline "
                + $"({nameof(LatticeOptions.ActivationReadyTimeout)}); a registry or "
                + "root-leaf RPC is likely parked because the target activation is not "
                + "yet visible during a startup reshard or membership change. The seed is "
                + "abandoned and the operation will be retried against refreshed routing.", oce)
            {
                TreeId = TreeId ?? string.Empty,
                ShardIndex = MyShardIndex,
                TimeoutSeconds = timeout.TotalSeconds,
            };
        }
    }

    /// <summary>
    /// Resolves and caches this tree's options once the shard has a root.
    /// The synchronous readers of the cache - the leaf-retirement retry
    /// deadline, optimistic point reads - fall back to defaults while it is
    /// empty, so a per-tree override would be silently ignored. The seed above no longer resolves before it runs,
    /// because a resolve of a purged id refuses (issue #4219); once the shard
    /// has a root the tree is registered, so the resolve here is safe.
    /// </summary>
    private async Task<bool> WarmOptionsIfRootedAsync(bool rooted)
    {
        if (rooted && _cachedOptions is null)
            await GetOptionsAsync();
        return rooted;
    }

    private async Task<bool> EnsureRootSlowAsync(bool forWrite, bool purgedAnswersEmpty, Guid? admittedLineage)
    {
        using var structuralRouting = EnterStructuralRouting(); // #5876
        // Re-check under the gate: a turn that lost the race to the gate
        // observes the winner's published RootNodeId and returns without
        // seeding.
        if (state.State.RootNodeId is not null) return true;

        // Defensive re-read before seeding a fresh single-leaf root.
        //
        // We only reach here when this activation believes the shard is
        // brand new (RootNodeId is null in memory). That belief can be
        // WRONG on a reactivation that raced a concurrent write or
        // activated against not-yet-visible state during a membership
        // change / silo restart: storage already holds a live topology
        // (a promoted internal root and a populated leaf chain) for this
        // shard while the freshly-activated grain's in-memory copy is
        // still empty. Seeding a single-leaf root in that window would
        // overwrite the persisted topology and silently drop every key
        // that lived under the rest of the tree. Re-read once from
        // storage and re-check; if storage already has a root we adopt it
        // and return without seeding. The re-read only ever ADDS
        // information here - a newer in-memory write would already have
        // set RootNodeId and tripped the fast-path guard above - so it
        // cannot clobber a pending in-memory mutation.
        await state.ReadStateAsync().ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
        if (state.State.RootNodeId is not null) return true;

        // Register the tree in the registry before creating the root node.
        // This ensures the tree is discoverable before any data is written.
        // System trees (e.g. the registry itself) skip self-registration.
        //
        // Probe the interleaved ExistsAsync before the non-interleaved
        // RegisterAsync (issue 4128). A registry mutator that holds the
        // singleton's turn while it awaits an in-process seam (SetAliasAsync
        // awaiting the ownership guard or the access gate) can read a tree
        // whose shard has never been seeded; that read lands here, and an
        // unconditional RegisterAsync queues behind the very turn waiting on
        // it until the seed deadline expires. RegisterAsync is a no-op for a
        // registered tree, so skipping it then is equivalent, and only a
        // genuinely unregistered tree still takes the mutating path.
        var prevIsRegistered = state.State.IsRegistered;

        // On a purged re-seed, the registration's lineage identifies the re-created
        // incarnation (#5716). It is read in place of the existence probe, and taken
        // from the registration's own reply when this activation registers the id, so
        // it costs no extra grain call. Any other seed reads the row once it is
        // registered, for the incarnation it may record (issue #6903).
        TreeRegistryEntry? seedEntry = null;
        var seedEntryRead = false;
        if (!state.State.IsRegistered &&
            !TreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            var registry = grainFactory.GetLatticeRegistry();
            var reseed = state.State.IsPurged;
            if (reseed)
            {
                seedEntry = await registry.GetEntryAsync(TreeId);
                seedEntryRead = true;

                // A bulk write admitted under a registration re-seeds only that
                // registration (issue #5813): if the registry no longer names it -
                // the orphan-shadow GC unregistered the shadow, or a re-issued
                // restore registered it again since the admission read - the write
                // is refused rather than registering the id without the provenance
                // its builder stamped.
                if (admittedLineage is not null && seedEntry?.Lineage != admittedLineage)
                {
                    throw new LatticeTreePurgedException(TreeId);
                }
            }

            if (reseed ? seedEntry is null : !await registry.ExistsAsync(TreeId))
            {
                // A write is the deliberate reuse of an id (issue #3940) and
                // registers it; a read must not recreate a purged tree
                // (issue #4219). A data read or delete answers it as the
                // empty tree the purge left, seeding nothing; any other
                // operation on it refuses.
                if (!forWrite)
                {
                    if (!purgedAnswersEmpty)
                        await PurgedTreeRegistrationGuard.ThrowIfPurgedAsync(grainFactory, TreeId);
                    else if (await PurgedTreeRegistrationGuard.IsPurgedAsync(grainFactory, TreeId))
                        return false;
                }
                if (reseed)
                {
                    seedEntry = (await registry.RegisterAndGetEntryAsync(TreeId)).Entry;
                }
                else
                {
                    await registry.RegisterAsync(TreeId);
                }
            }
            state.State.IsRegistered = true;
        }

        if (!seedEntryRead && !TreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            seedEntry = await grainFactory.GetLatticeRegistry().GetEntryAsync(TreeId);
            seedEntryRead = true;
        }

        var seedIncarnation = AdmitSeedIncarnation(seedEntry);

        // Use a deterministic GrainId derived from this shard's own identity
        // so that a crash-retry reuses the same leaf instead of creating an orphan.
        var shardKey = context.GrainId.Key.ToString()!;
        var deterministicId = DeterministicGuid(shardKey);
        var leafGrain = grainFactory.GetGrain<IBPlusLeafGrain>(deterministicId);

        // A re-created incarnation never adopts a hand-off marker that predates it
        // (#5703 review, S2), identified by its registration's lineage (#5716). Retired
        // before the tombstone is lifted, so a failure leaves it for the write's retry.
        if (state.State.IsPurged)
        {
            await RetirePredatingHandOffMarkerAsync(seedEntry?.Lineage);
        }

        // This shard is creating its root leaf, so the leaf's first row write
        // carries a create intent naming it (issue #4654).
        using (LatticeNewLeafIntentContext.BeginScope(leafGrain.GetGrainId()))
        {
            await leafGrain.SetBindingAsync(TreeId, MyShardIndex);
        }
        var prevRootNodeId = state.State.RootNodeId;
        var prevRootIsLeaf = state.State.RootIsLeaf;
        var prevIsPurged = state.State.IsPurged;
        var prevIncarnation = state.State.IncarnationLineage;
        state.State.RootNodeId = leafGrain.GetGrainId();
        state.State.RootIsLeaf = true;

        // Seeding a purged copy is the reuse PrepareForPurgedCopyAsync admitted
        // only once the registry named this copy live again (issue #4503), so
        // the tombstone is lifted in the same write. The incarnation a re-created
        // tree's seed records goes in the same write (issue #6903).
        state.State.IsPurged = false;
        state.State.IncarnationLineage = seedIncarnation;
        try
        {
            await WriteShardStateAsync();
        }
        catch
        {
            // Class B revert: a thrown WriteStateAsync leaves the
            // in-memory IsRegistered / RootNodeId / RootIsLeaf set
            // while storage stays at the pre-mutation values. The
            // `if (state.State.RootNodeId is not null) return;` guard
            // at the top of this method would then short-circuit every
            // retry on this activation, permanently routing against a
            // root id storage never accepted (or skipping the registry
            // registration even though the registry-side write succeeded
            // - which is itself idempotent, so re-running it on the
            // next retry is safe).
            //
            // The cross-grain calls above (registry.RegisterAsync,
            // leafGrain.SetBindingAsync)
            // are NOT reverted - each is idempotent on retry by its own
            // idempotency guard (cycle 1 for the leaf-init pair, by
            // contract for RegisterAsync), so leaving their side effects
            // in place across a failed WriteStateAsync is correct.
            state.State.IsRegistered = prevIsRegistered;
            state.State.RootNodeId = prevRootNodeId;
            state.State.RootIsLeaf = prevRootIsLeaf;
            state.State.IsPurged = prevIsPurged;
            state.State.IncarnationLineage = prevIncarnation;
            throw;
        }

        // A re-created incarnation re-reads its hand-off marker (#5668): this
        // activation may still cache the purged incarnation's, whose routing
        // generation the purge retired under the tree id's floor.
        if (prevIsPurged)
        {
            ForgetHandOffMarker();
        }

        return true;
    }

    /// <summary>
    /// If a previous root promotion was interrupted (Phase 1 persisted but
    /// Phase 2 did not complete), resume it now.
    /// </summary>
    private async Task ResumePendingPromotionAsync()
    {
        if (state.State.PendingPromotion is null) return;
        using var structuralRouting = EnterStructuralRouting(); // #5876

        // Re-check under the promotion gate. Two interleaved
        // PrepareForOperationSlowAsync turns could both observe a
        // non-null PendingPromotion on the unguarded peek above; the
        // first one through the gate clears it and the second one
        // would otherwise replay CompletePromotionAsync against a
        // null pending intent (NRE) or, worse, against a fresh
        // pending intent published by an unrelated mid-flight
        // PromoteRootAsync sequence. The gate guarantees only one
        // CompletePromotionAsync call observes any given pending
        // intent.
        await _promotionGate.WaitAsync().ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
        try
        {
            if (state.State.PendingPromotion is null) return;
            await CompletePromotionAsync();
        }
        finally
        {
            _promotionGate.Release();
        }
    }

    /// <summary>
    /// Produces a deterministic <see cref="Guid"/> from <paramref name="input"/>
    /// using a SHA-256 hash truncated to 16 bytes. This ensures crash-retries
    /// in <see cref="EnsureRootAsync"/> reuse the same grain identity.
    /// </summary>
    private static Guid DeterministicGuid(string input)
    {
        var hash = System.Security.Cryptography.SHA256.HashData(
            System.Text.Encoding.UTF8.GetBytes(input));
        return new Guid(hash.AsSpan(0, 16));
    }

    private void ThrowIfDeleted()
    {
        if (state.State.IsDeleted)
            throw new InvalidOperationException("This tree has been deleted and is no longer accessible.");
    }

    /// <summary>
    /// Refuses a routed operation on a shard an online consolidation has
    /// retired. The routing map no longer references this shard, so the only
    /// caller that can reach it holds an older map; the stale-routing signal
    /// makes that caller refresh its map and retry against the survivor, and it
    /// is raised before <see cref="EnsureRootAsync"/> so a retired shard never
    /// grows a new root.
    /// </summary>
    private void ThrowIfRetired()
    {
        if (state.State.IsRetired)
            throw new StaleShardRoutingException(MyShardIndex, -1, -1);
    }

    /// <summary>
    /// Whether this shard has been retired, for the range-read entry points
    /// that answer a retired shard with an empty page rather than a stale-routing
    /// fault. Those pages are consumed by scans that already reconcile against
    /// the current map's version, so an empty page from a shard the map no
    /// longer references is corrected by that reconciliation, whereas a fault
    /// would fail the whole scan.
    /// </summary>
    private bool IsRetiredForRangeRead => state.State.IsRetired && !state.State.IsDeleted;

    /// <summary>
    /// The slots a retired shard names with its empty scan page, so that the scan reads them from
    /// their new owner at once. Without them it finds the keys only when it has listed everything
    /// else, and a reader that continues from its last key never gets them (issue #7164).
    /// </summary>
    private int[] SlotsGivenAway() => [.. state.State.MovedAwaySlots.Keys.Order()];

    /// <summary>
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.ShardRootGrain.PrepareForOperationAsync()"/> for an entry point that writes
    /// data. A write is the deliberate reuse of an id that issue #3940 defines:
    /// when this shard seeds and the tree has no registry row - a tree never
    /// created, or one that was purged - the seed registers it without the
    /// read-side purge guard (issue #4219). Identical to
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.ShardRootGrain.PrepareForOperationAsync()"/> on a seeded shard.
    /// </summary>
    private Task<bool> PrepareForWriteAsync() => PrepareForOperationAsync(forWrite: true, purgedAnswersEmpty: false);

    /// <summary>
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.ShardRootGrain.PrepareForOperationAsync()"/> for an entry point that reads
    /// data, or deletes it. Answers <see langword="false"/> when the tree has
    /// been purged and this shard was never seeded again, and the caller then
    /// answers as the empty tree the purge left: a purged tree holds no data, so
    /// there is nothing to read or delete (issue #4219). Nothing is seeded or
    /// registered, so the read never recreates the tree, and a flow that purges
    /// a tree and reads it before writing - the repo-context re-derivation reset,
    /// or any reader after a soft-delete window's reminder-driven purge - keeps
    /// working. Identical to <see cref="Orleans.Lattice.BPlusTree.Grains.ShardRootGrain.PrepareForOperationAsync()"/> on a seeded
    /// shard.
    /// </summary>
    private Task<bool> PrepareForReadAsync() => PrepareForOperationAsync(forWrite: false, purgedAnswersEmpty: true);

    /// <summary>
    /// Readies the shard for an operation that neither writes nor reads data:
    /// maintenance, administration and transaction terminals. A purged tree
    /// refuses it with an <see cref="InvalidOperationException"/>.
    /// </summary>
    private Task<bool> PrepareForOperationAsync() => PrepareForOperationAsync(forWrite: false, purgedAnswersEmpty: false);

    /// <summary>
    /// <see cref="PrepareForOperationAsync()"/> for a saga terminal. A terminal the
    /// saga addresses to this physical copy directly - not routed through the
    /// logical alias - is admitted while an online resize fences the copy, and
    /// once it has soft-deleted it, so the copy holding the saga's prepares takes
    /// the decision on every shard and mirrors it to the resize's destination
    /// (issue #4369). A routed terminal is refused as before so the caller
    /// follows the alias.
    /// </summary>
    private Task<bool> PrepareForTerminalAsync() =>
        PrepareForOperationAsync(
            forWrite: false,
            purgedAnswersEmpty: false,
            admitBoundSaga: RequestContext.Get(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey) is null);

    /// <summary>
    /// Whether this shard admits the current call although an online resize
    /// has fenced its copy (<see cref="ShadowForwardPhase.Rejecting"/>), and
    /// possibly soft-deleted it once the copy was retired: a saga bound to this
    /// copy addressing it - its prepared batch carries the binding
    /// (<see cref="LatticeAtomicBindingContext"/>), its terminals are passed in as
    /// <paramref name="admitBoundSaga"/> - is still served and mirrored to the
    /// destination, so a batch in flight across the fence or the retirement lands
    /// whole on both copies instead of on some of this copy's shards only, which
    /// a resize undo would re-expose torn (issue #4369). A purge clears the
    /// mirror, and with it this admission. The rule is <see cref="ResizeFence.AdmitsBoundSaga"/>;
    /// it is asked only on the cold path where a shadow-forward is active, so its
    /// arguments are read eagerly.
    /// </summary>
    private bool AdmitsBoundSagaWhileFenced(bool admitBoundSaga) =>
        ResizeFence.AdmitsBoundSaga(
            rejecting: state.State.ShadowForward is { Phase: ShadowForwardPhase.Rejecting },
            directTerminal: admitBoundSaga,
            preparedScope: LatticePreparedContext.Current,
            boundPhysicalTreeId: LatticeAtomicBindingContext.Current,
            physicalTreeId: TreeId);

    private static readonly Task<bool> ShardReady = Task.FromResult(true);

    private Task<bool> PrepareForOperationAsync(bool forWrite, bool purgedAnswersEmpty, bool admitBoundSaga = false)
    {
        // Order matters: a shard that participated as the *source* of an
        // online resize transitions Reject -> Cleanup, which sets BOTH
        // ShadowForward.Phase = Rejecting AND IsDeleted = true on the old
        // physical tree's shards. A stale in-flight read iterator that was
        // routed against the old physical tree before the alias swap must
        // surface as the recoverable StaleTreeRoutingException so the
        // calling LatticeGrain refreshes its alias and retries against the
        // new physical tree -- not as the terminal "tree has been deleted"
        // InvalidOperationException. A user-initiated DeleteTreeAsync never
        // touches ShadowForward state, so for that case ThrowIfTreeRejecting
        // is a no-op and ThrowIfDeleted still fires correctly.
        if (state.State.ShadowForward is not null && AdmitsBoundSagaWhileFenced(admitBoundSaga))
        {
            // The retired copy's soft delete does not refuse its bound saga
            // either; see AdmitsBoundSagaWhileFenced.
            ThrowIfRetainedRedirect();
            ThrowIfRetired();
        }
        else
        {
            ThrowIfTreeRejecting();
            ThrowIfRetainedRedirect();
            ThrowIfDeleted();
            ThrowIfRetired();
        }

        // A purged copy keeps refusing whoever still addresses it (issue #4503).
        // A live shard never carries the tombstone, so this is one field read on
        // the hot path; the registry is consulted only on a purged shard.
        if (state.State.IsPurged)
        {
            return PrepareForPurgedCopyAsync(forWrite, purgedAnswersEmpty);
        }

        // A shard of a tree re-created after a purge admits a routed call only from a
        // router that resolved its incarnation (issue #6903). Every other shard
        // records none, so this is one field read on the hot path.
        if (state.State.IncarnationLineage is { } incarnation && !IsRoutedUnderIncarnation(incarnation))
        {
            return PrepareForOtherIncarnationAsync(forWrite, purgedAnswersEmpty, admitBoundSaga);
        }

        // Steady-state sync fast path: on the read hot path each `await`
        // below resolves synchronously - `EnsureRootAsync` short-circuits
        // when `RootNodeId is not null`, and the two `ResumePending*` helpers
        // short-circuit when their state pointers are null. The original
        // `async Task` wrapper still ran three nested `MoveNext` traversals
        // for every read; this peek lets the whole prepare chain compile to
        // a cached completed-task return when nothing is owed, deferring the
        // async machinery to `PrepareForOperationSlowAsync` only when at
        // least one helper actually has work. The cycle 36 lesson
        // (synchronous-completion async methods are zero-alloc) still
        // applies - this is a CPU optimisation, not an allocation one.
        if (state.State.RootNodeId is not null
            && state.State.PendingPromotion is null
            && state.State.PendingBulkGraft is null
            && state.State.PendingChildLinks.Count == _inFlightChildLinks.Count
            && !_shownRootIsUnstored
            && (forWrite || !AwaitsReplacedRoot))
        {
            return ShardReady;
        }

        return PrepareForOperationSlowAsync(forWrite, purgedAnswersEmpty);
    }

    private async Task<bool> PrepareForOperationSlowAsync(bool forWrite, bool purgedAnswersEmpty, Guid? admittedLineage = null)
    {
        // Bracketed as a routing mutation (issue #3474): the serial reads that
        // reach here are exempt from the call-filter bracket, yet this path can
        // reload state, create the root, and complete a pending promotion or
        // bulk graft, all of which change the routing an optimistic read uses.
        BeginRoutingMutation();
        try
        {
            if (!await EnsureRootAsync(forWrite, purgedAnswersEmpty, admittedLineage))
                return false;
            if (_shownRootIsUnstored)
                await StoreShownRootAsync();

            // A call that waited on the seed gate passed the hot-path check before
            // the seed recorded the incarnation (issue #6903).
            await EnsureRoutedUnderIncarnationAsync();
            await ResumePendingPromotionAsync();
            await ResumePendingBulkGraftAsync();
            await ResumePendingChildLinksAsync();

            // A plain write needs none of these rows, and a batch write may be what the move waits for.
            if (!forWrite)
                await TryMoveReplacedRootAsync();
            return true;
        }
        finally
        {
            EndRoutingMutation();
        }
    }

    /// <summary>
    /// <see cref="PrepareForOperationAsync(bool, bool, bool)"/> on a shard the
    /// purge has tombstoned (<see cref="ShardRootState.IsPurged"/>, issue #4503).
    /// The copy is live again only when the registry says so: for a routed call,
    /// when the router's logical tree resolves to this copy; for a call with no
    /// routed stamp, when this id is registered and not aliased elsewhere - and,
    /// in either case, when that id's deletion record no longer holds a deletion
    /// or a purge whose registry removal is owed (issue #5458). That
    /// is the deliberate reuse of the id (issue #3940), and the seed that follows
    /// lifts the tombstone. Otherwise a routed call is refused with the
    /// stale-routing signal the soft-delete window gave, so its router refreshes
    /// and retries on the live copy; an unrouted read answers as the empty tree
    /// the purge left; and any other unrouted call - a maintenance verb, a write
    /// addressed to the copy, an atomic-write saga's direct terminal - is refused
    /// with <see cref="LatticeTreePurgedException"/>. Nothing is seeded on a copy
    /// the registry does not name, so a purged copy cannot be re-opened by any
    /// caller.
    /// </summary>
    private async Task<bool> PrepareForPurgedCopyAsync(bool forWrite, bool purgedAnswersEmpty, Guid? admittedLineage = null)
    {
        var routedLogical = RequestContext.Get(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey) as string;
        var registry = grainFactory.GetLatticeRegistry();
        if (routedLogical is not null)
        {
            var resolved = await registry.ResolveAsync(routedLogical);
            if (!string.Equals(resolved, TreeId, StringComparison.Ordinal))
            {
                throw new StaleTreeRoutingException(
                    logicalTreeId: routedLogical,
                    stalePhysicalTreeId: TreeId,
                    destinationPhysicalTreeId: resolved);
            }

            if (admittedLineage is not null
                && (await registry.GetEntryAsync(TreeId))?.Lineage != admittedLineage)
            {
                throw new LatticeTreePurgedException(TreeId);
            }
        }
        else
        {
            var entry = await registry.GetEntryAsync(TreeId);
            var live = entry is not null
                && (entry.PhysicalTreeId is null
                    || string.Equals(entry.PhysicalTreeId, TreeId, StringComparison.Ordinal));
            if (!live)
            {
                if (!forWrite && purgedAnswersEmpty) return false;
                throw new LatticeTreePurgedException(TreeId);
            }

            // A bulk write issued under an earlier registration of this id - a load
            // whose caller gave up before the orphan-shadow GC purged the shadow -
            // must not land in the registration that re-created it (issue #5813).
            if (admittedLineage is not null && entry!.Lineage != admittedLineage)
            {
                throw new LatticeTreePurgedException(TreeId);
            }
        }

        // A registry entry naming the id live is not yet a reuse (issue #5458):
        // a purge keeps the purged tree's own entry until the last step of its
        // tail, so during the walk and while the entry's removal is owed it is
        // the deleted tree that the registry names. Admitting a write then
        // re-seeded the root leaf under the purged entry's lineage, and the
        // purge's tail unpinned and unregistered that live leaf. The id's
        // deletion record tells the cases apart: it holds the id until the
        // purge has completed and removed the registry row, after which a row
        // naming the id is a reuse. An id created again after the removal
        // landed but before its record did is refused here until a re-drive
        // records it - on the accepted purge's path within one deletion
        // keepalive period, since that reminder stays armed until the tail
        // settles - so the refusal names the purge, not a deletion.
        var heldId = routedLogical ?? TreeId;
        if (await grainFactory.GetGrain<ITreeDeletionGrain>(heldId).HoldsDeletionAsync())
        {
            if (!forWrite && purgedAnswersEmpty) return false;
            throw new LatticeTreePurgeSettlingException(
                $"Tree '{heldId}' is still held by a purge that has not yet released the id. "
                + "Writes to it are refused until the purge settles; retry after about a minute.",
                heldId);
        }

        return await PrepareForOperationSlowAsync(forWrite, purgedAnswersEmpty, admittedLineage);
    }

    public async Task MergeManyAsync(Dictionary<string, LwwValue<byte[]>> entries, bool isCrossShardMigration = false)
    {
        CopyBatch.HoldNotes();
        EnsureInternalOrigin(LatticeOperation.Write);
        await (isCrossShardMigration ? PrepareForOperationAsync() : PrepareForWriteAsync());
        // A merge that is not a split's own migration import is a write like
        // any other: it is refused for a slot this shard is handing off, so the
        // caller re-routes (the resize mirror's refusal chase, #4478; a
        // replication apply's stale-routing retry), and during a split's drain
        // it is forwarded to the split destination below (issue #4522).
        await EnsureRoutingGenerationAsync();
        if (!isCrossShardMigration)
            ThrowIfRejectedForAnyMergeKey(entries);
        var routing = AdmissionRoutingStamp();
        RecordWrite(entries.Count);

        if (entries.Count == 0)
        {
            return;
        }

        // Online-resize shadow-forward: forward the full merge batch to the
        // destination tree in parallel. LWW preserves the original HLCs end-to-end,
        // so the destination converges whether this forward wins, loses, or races
        // with the background drain reader.
        //
        // The shadow-forward target is a different physical tree (the online-resize
        // destination), not a different shard within the same tree. From the
        // destination tree's perspective the forwarded write is a normal merge,
        // NOT a cross-shard migration, so isCrossShardMigration is deliberately
        // not threaded through TrackShadowForward.
        var forwardTask = TrackShadowForward(entries, static (t, s) => t.MergeManyAsync(s), static s => ShadowForwardRefusal.PerEntry(s));

        await MergeRoutedAsync(entries, isCrossShardMigration, routing);

        if (!isCrossShardMigration)
            await ForwardMergedRowsToSplitShadowIfNeededAsync(entries.Keys);
        else if (LatticeFinaliseDrainContext.IsActive)
            await ForwardLateTombstonesAsync(entries);

        // Await forwardTask at the end - surfaces any forward failure to the
        // caller. Without this await, the forward would only be observed
        // asynchronously by the tracker continuation.
        await forwardTask;
    }

    /// <summary>
    /// Merges <paramref name="entries"/> last-writer-wins into the leaves the
    /// current routing names for their keys, one leaf call per target leaf,
    /// linking any split a merge produces. The routing half of
    /// <see cref="MergeManyAsync"/>, shared with a bulk append's below-edge
    /// entries (issue #5610). <paramref name="routing"/> is the routing stamp the
    /// entries were admitted under (epic #5605, member 2): the shard root's generation
    /// for a merge that passed the phase check, which a stale-generation rejection
    /// re-runs; <see cref="WalRoutingStamp.Unstamped"/> for a bulk path that makes no
    /// phase check, whose appends are therefore unstamped and reported.
    /// </summary>
    private async Task MergeRoutedAsync(Dictionary<string, LwwValue<byte[]>> entries, bool isCrossShardMigration, WalRoutingStamp routing)
    {
        // Root-is-leaf fast path: route the entire batch to the single leaf
        // in one grain call and one WriteStateAsync. Decided by node TYPE so a
        // corrupt RootIsLeaf flag over an internal root (issue 899) takes the
        // grouped internal-routing path below instead of blind-casting.
        if (RootIsLeafTyped)
        {
            await MergeGroupInLeafSizesAsync(entries, isCrossShardMigration, routing,
                Volatile.Read(ref _routingGeneration), state.State.RootNodeId);
            return;
        }

        // Captured BEFORE grouping so a routing change that lands while the
        // grouping traversal is suspended is also seen as a change (#2125).
        var groupedAtGeneration = Volatile.Read(ref _routingGeneration);
        var groupedAtRoot = state.State.RootNodeId;

        // Group entries by target leaf so each leaf is called exactly once.
        // Per-leaf WriteStateAsync collapses from O(entries) to O(leaves) -
        // the dominant storage-I/O win. Internal-node routing RPCs are still
        // paid during grouping and re-paid during apply (the apply phase
        // re-traverses so that a split produced by an earlier group is
        // observed by later groups) - that cost is O((N+L)·D) lightweight
        // in-memory reads against the persisted internal nodes, dominated
        // in practice by the O(L) storage writes.
        //
        // Distinct groups target distinct leaves, so a split produced by one
        // group cannot re-route another group's keys (internal splits create
        // sibling internals but preserve child GrainIds; leaf splits only
        // affect the one leaf being written to).
        var groups = new Dictionary<GrainId, Dictionary<string, LwwValue<byte[]>>>();
        foreach (var (key, lww) in entries)
        {
            var leafId = await TraverseToLeafWithRetryAsync(key);
            if (!groups.TryGetValue(leafId, out var group))
            {
                // Pre-size conservatively: if entries spread evenly across
                // leaves the per-group size is entries.Count / expected-leaves;
                // we cap at the incoming count to avoid over-allocating on
                // tiny batches.
                group = new Dictionary<string, LwwValue<byte[]>>(
                    capacity: Math.Min(entries.Count, 16));
                groups[leafId] = group;
            }
            group[key] = lww;
        }

        foreach (var group in groups.Values)
        {
            await MergeGroupInLeafSizesAsync(group, isCrossShardMigration, routing, groupedAtGeneration, groupedAtRoot);
        }
    }

    /// <summary>
    /// <see cref="MergeGroupAsync"/> for a group that may hold more than a leaf does. A merge divides the
    /// leaf it writes to once, which leaves both halves of a larger group over their limit (issue #6997).
    /// They divide on afterwards (<see cref="DivideFurtherAfterMergeAsync"/>), except with
    /// <see cref="LatticeOptions.AsyncLeafSplitCompletion"/> off, which asks for every division inside the
    /// call. The rows then go in the order of the keys and one leaf's worth at a time, so one division is
    /// always enough. After a division <see cref="MergeGroupAsync"/> routes the keys anew.
    /// </summary>
    private async Task MergeGroupInLeafSizesAsync(
        Dictionary<string, LwwValue<byte[]>> group, bool isCrossShardMigration, WalRoutingStamp routing, long groupedAtGeneration, GrainId? groupedAtRoot)
    {
        var options = await GetOptionsAsync();
        if (options.AsyncLeafSplitCompletion || !HoldsMoreThanALeaf(group, options))
        {
            await MergeGroupAsync(group, isCrossShardMigration, routing, groupedAtGeneration, groupedAtRoot);
            return;
        }

        var keys = group.Keys.ToArray();
        Array.Sort(keys, StringComparer.Ordinal);
        var part = new Dictionary<string, LwwValue<byte[]>>(Math.Min(group.Count, options.MaxLeafKeys));
        var bytes = 0L;
        foreach (var key in keys)
        {
            var row = group[key];
            var size = LeafEntryCache.EntryBytes(key, row.Value);
            if (part.Count > 0 && (part.Count >= options.MaxLeafKeys || (options.MaxLeafBytes > 0 && bytes + size > options.MaxLeafBytes)))
            {
                await MergeGroupAsync(part, isCrossShardMigration, routing, groupedAtGeneration, groupedAtRoot);
                part = new Dictionary<string, LwwValue<byte[]>>(part.Count);
                bytes = 0;
            }

            part[key] = row;
            bytes += size;
        }

        await MergeGroupAsync(part, isCrossShardMigration, routing, groupedAtGeneration, groupedAtRoot);
    }

    /// <summary>
    /// Traverses to the leaf owning <paramref name="key"/> with transient-exception retry.
    /// Mirrors the resilience the per-entry path had before leaf-grouped routing.
    /// </summary>
    private async Task<GrainId> TraverseToLeafWithRetryAsync(string key)
    {
        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;
        WalFenceSeamRetry? fenceRetry = null;
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                return await TraverseToLeafAsync(key);
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

            }
        }
    }

    /// <summary>
    /// Applies a pre-grouped batch of entries to a single leaf, re-traversing
    /// against the current topology and propagating any resulting split up to
    /// the root. Retries on transient Orleans / storage exceptions; the leaf's
    /// <c>MergeManyAsync</c> is LWW-idempotent, so replay is safe.
    /// <para>
    /// <b>Re-grouping (issue #2125).</b> The group was built by routing each
    /// key once, and the normal path re-routes only its first key and hands
    /// the whole group to that leaf. That is correct only while routing is
    /// unchanged: if a leaf split (or a reclaim, graft, or root promotion)
    /// moved a boundary through the group since it was built, every key past
    /// the new boundary reaches a leaf whose declared span excludes it, and
    /// its survival then rests on the leaf's span forward - or, with no
    /// resolvable neighbour, on a fail-open local commit. So on a retry, and
    /// whenever <see cref="_routingGeneration"/> or the root has moved since
    /// <paramref name="groupedAtGeneration"/> /
    /// <paramref name="groupedAtRoot"/> were captured, every key is re-routed
    /// and the group is split into per-leaf sub-groups before merging.
    /// </para>
    /// <para>
    /// The normal path - first attempt, unchanged routing - is exactly the
    /// pre-#2125 path: one volatile read and one <see cref="GrainId"/>
    /// comparison, no extra routing lookup, and no allocation.
    /// </para>
    /// </summary>
    private async Task MergeGroupAsync(
        Dictionary<string, LwwValue<byte[]>> group,
        bool isCrossShardMigration,
        WalRoutingStamp routing,
        long groupedAtGeneration,
        GrainId? groupedAtRoot)
    {
        // Any key in the group routes to the same leaf under the current
        // topology; pick one via foreach-break to avoid the LINQ enumerator
        // boxing allocation of entries.Keys.First().
        string? pivotKey = null;
        foreach (var k in group.Keys) { pivotKey = k; break; }
        // group is never empty here (callers only invoke with non-empty groups).

        var retryDeadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        var retiredAttempts = 0;

        // Tracked separately from attempt: the retired-leaf back-off rewinds
        // attempt so it does not consume the transient retry budget, and a
        // retry after that back-off must still re-group.
        var retried = false;
        WalFenceSeamRetry? fenceRetry = null;
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                if (retried
                    || Volatile.Read(ref _routingGeneration) != groupedAtGeneration
                    || !Nullable.Equals(state.State.RootNodeId, groupedAtRoot))
                {
                    await RegroupAndMergeAsync(group, isCrossShardMigration, routing);
                    return;
                }

                var splitResult = await TraverseForMergeAsync(pivotKey!, group, isCrossShardMigration, routing);

                while (splitResult is not null)
                {
                    splitResult = await PromoteRootAsync(splitResult);
                }

                return;
            }
            catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
            {
                // Epic #5605: the leaf activation was superseded. Retry the whole step,
                // re-resolving the route, until the operation's deadline; the ordinary
                // attempt budget is not consumed.
                fenceRetry = await WalFenceSeamRetry.NextAsync(fenceRetry, WalFenceSeamRetry.CallerShardRoot, TreeId);
                attempt--;
            }
            catch (Exception ex) when (ShouldRetryLeafDispatch(ex, attempt, retryDeadline))
            {
                retried = true;
                if (await BackOffIfLeafRetiredAsync(ex, retiredAttempts, retryDeadline)) { attempt--; retiredAttempts++; }

            }
        }
    }

    /// <summary>
    /// The re-grouping arm of <see cref="MergeGroupAsync"/>: re-routes every
    /// key of <paramref name="group"/> against the current topology and merges
    /// each resulting per-leaf sub-group through the ordinary
    /// <see cref="TraverseForMergeAsync"/> + <see cref="PromoteRootAsync"/>
    /// sequence.
    /// <para>
    /// It deliberately does not recurse into <see cref="MergeGroupAsync"/>. A
    /// fault here propagates to the caller's retry loop, which re-groups again
    /// from scratch under the same retry budget and deadline; recursing would
    /// give every nested level a fresh budget, so a persistently failing leaf
    /// could re-group without bound. Re-merging a sub-group that already
    /// landed before the fault is LWW-idempotent.
    /// </para>
    /// </summary>
    private async Task RegroupAndMergeAsync(Dictionary<string, LwwValue<byte[]>> group, bool isCrossShardMigration, WalRoutingStamp routing)
    {
        Interlocked.Increment(ref _mergeRegroupCount);

        // A root that is (again) a single leaf owns every key, so there is
        // nothing to split; TraverseForMergeAsync routes the whole group to it.
        if (RootIsLeafTyped)
        {
            string? onlyPivot = null;
            foreach (var k in group.Keys) { onlyPivot = k; break; }
            var rootSplit = await TraverseForMergeAsync(onlyPivot!, group, isCrossShardMigration, routing);
            while (rootSplit is not null)
            {
                rootSplit = await PromoteRootAsync(rootSplit);
            }

            return;
        }

        var subGroups = new Dictionary<GrainId, Dictionary<string, LwwValue<byte[]>>>();
        foreach (var (key, lww) in group)
        {
            var leafId = await TraverseToLeafWithRetryAsync(key);
            if (!subGroups.TryGetValue(leafId, out var subGroup))
            {
                subGroup = new Dictionary<string, LwwValue<byte[]>>(capacity: Math.Min(group.Count, 16));
                subGroups[leafId] = subGroup;
            }

            subGroup[key] = lww;
        }

        foreach (var subGroup in subGroups.Values)
        {
            string? subPivot = null;
            foreach (var k in subGroup.Keys) { subPivot = k; break; }

            var splitResult = await TraverseForMergeAsync(subPivot!, subGroup, isCrossShardMigration, routing);
            while (splitResult is not null)
            {
                splitResult = await PromoteRootAsync(splitResult);
            }
        }
    }

    /// <summary>
    /// Merges <paramref name="entries"/> into <paramref name="leaf"/> under
    /// <paramref name="routing"/>, re-admitting the batch under the current routing
    /// generation when a hand-off close re-claimed the one it was admitted under
    /// (epic #5605, member 2; section 5). A migration import has no phase check to
    /// re-run: it is this shard's own drain target. A leaf the batch leaves over its limit
    /// divides further afterwards (<see cref="DivideFurtherAfterMergeAsync"/>).
    /// </summary>
    private async Task<SplitResult?> MergeOnLeafAsync(
        GrainId leafId,
        IBPlusLeafGrain leaf,
        Dictionary<string, LwwValue<byte[]>> entries,
        bool isCrossShardMigration,
        WalRoutingStamp routing)
    {
        WalFenceSeamRetry? fenceRetry = null;
        while (true)
        {
            try
            {
                var split = await LeafMergeManyAsync(leaf, entries, isCrossShardMigration, routing);
                await DivideFurtherAfterMergeAsync(leafId, entries, split);
                return split;
            }
            catch (WalRoutingGenerationStaleException routingStale)
            {
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, routingStale);
                if (!isCrossShardMigration)
                {
                    ThrowIfRejectedForAnyMergeKey(entries);
                }

                routing = AdmissionRoutingStamp();
            }
        }
    }

    private async Task<SplitResult?> TraverseForMergeAsync(string key, Dictionary<string, LwwValue<byte[]>> entries, bool isCrossShardMigration, WalRoutingStamp routing)
    {
        if (RootIsLeafTyped)
        {
            var leafRoot = state.State.RootNodeId!.Value;
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafRoot);
            return await MergeOnLeafAsync(leafRoot, leaf, entries, isCrossShardMigration, routing);
        }

        var path = StackPool.Get();
        try
        {
            var currentId = state.State.RootNodeId!.Value;

            while (true)
            {
                var snapshot = await GetRoutingTableSnapshotAsync(currentId);
                var (childId, childrenAreLeaves) = snapshot.Route(key);

                if (childrenAreLeaves)
                {
                    path.Push(currentId);
                    path.Push(childId);
                    break;
                }

                path.Push(currentId);
                currentId = childId;
            }

            var leafId = path.Pop();
            var leafGrain = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
            var splitResult = await MergeOnLeafAsync(leafId, leafGrain, entries, isCrossShardMigration, routing);

            // Issue #3265: routed through the durable-intent helper so an
            // interrupted promotion cannot strand a spliced, pinned sibling
            // that no descent reaches.
            splitResult = await PropagateSplitAsync(splitResult, path);

            return splitResult;
        }
        finally
        {
            StackPool.Return(path);
        }
    }

    // Terminate a forward paged range-scan sibling walk as soon as it provably
    // leaves the [startInclusive, endExclusive) range. A leaf owns exactly
    // [LowKeyInclusive, HighKeyExclusive), and HighKeyExclusive equals the next
    // sibling's LowKeyInclusive, so once the current leaf's HighKeyExclusive is
    // at/after endExclusive every subsequent leaf is entirely out of range and
    // need not be read. Bounds are predicate-independent, so unlike an empty
    // result this is a safe stop signal even when a predicate filtered every
    // in-range row on a leaf (issue 1046). A null bound (outermost leaf, or
    // legacy state that pre-dates the slot) means "no constraint" so the walk
    // falls back to its prior end-of-tree behaviour.
    private static bool ForwardWalkLeftRange(in LeafKeyRange bounds, string? endExclusive)
        => endExclusive is not null
            && bounds.HighKeyExclusive is not null
            && string.CompareOrdinal(bounds.HighKeyExclusive, endExclusive) >= 0;

    // Reverse counterpart of <see cref="ForwardWalkLeftRange"/>: a backward
    // walk has left the range once the current leaf's LowKeyInclusive is
    // at/before startInclusive, since every previous sibling holds only keys
    // strictly below that bound (issue 1046).
    private static bool ReverseWalkLeftRange(in LeafKeyRange bounds, string? startInclusive)
        => startInclusive is not null
            && bounds.LowKeyInclusive is not null
            && string.CompareOrdinal(bounds.LowKeyInclusive, startInclusive) <= 0;

    // The position a work-bounded forward page fill hands back so the next call
    // resumes where this one stopped (issue 1992). It is the visited leaf's
    // exclusive high bound, which is exactly where the next sibling begins, so
    // resuming there is *inclusive* and skips nothing - unlike a continuation
    // token, which the leaf applies as afterExclusive and which therefore cannot
    // carry a boundary. Returns null when the leaf declares no high bound, or
    // when that bound is not strictly ahead of where this call started, which is
    // what keeps a resumed walk from re-issuing an identical request forever.
    private static string? ForwardResumeKey(
        in LeafKeyRange bounds, string? startInclusive, string? continuationToken, string? resumeFromKey)
    {
        if (bounds.HighKeyExclusive is not { } high)
            return null;
        var floor = OrdinalStrings.MaxBound(OrdinalStrings.MaxBound(startInclusive, resumeFromKey), continuationToken);
        return floor is null || string.CompareOrdinal(high, floor) > 0 ? high : null;
    }

    // Reverse counterpart of <see cref="ForwardResumeKey"/>: the visited leaf's
    // inclusive low bound, which the resumed walk applies as beforeExclusive so
    // it picks up strictly below the leaf just visited (issue 1992). The resumed
    // call re-reads that one leaf (it owns the boundary key) and gets nothing
    // from it, which is the same single wasted read a continuation token already
    // costs on this path.
    private static string? ReverseResumeKey(
        in LeafKeyRange bounds, string? endExclusive, string? continuationToken, string? resumeFromKey)
    {
        if (bounds.LowKeyInclusive is not { } low)
            return null;
        var ceiling = OrdinalStrings.MinBound(OrdinalStrings.MinBound(endExclusive, resumeFromKey), continuationToken);
        return ceiling is null || string.CompareOrdinal(low, ceiling) < 0 ? low : null;
    }

    public Task<KeysPage> GetSortedKeysBatchAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken = null,
        LatticePredicateNode? predicate = null,
        string? resumeFromKey = null)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new KeysPage { Keys = [], HasMore = false, MovedAwaySlots = SlotsGivenAway() });
        var scan = BeginScanPage(nameof(GetSortedKeysBatchAsync));
#if LATTICE_DIAG
        DiagSink.Write($"[DIAG scan-keys-page-enter] tree={TreeId} start={startInclusive ?? "-"} end={endExclusive ?? "-"} size={pageSize} cont={continuationToken ?? "-"} resume={resumeFromKey ?? "-"}");
        return DiagKeysPageExitAsync(
            GuardScanPageAsync(
                scan,
                GetSortedKeysBatchCoreAsync(
                    startInclusive, endExclusive, pageSize, continuationToken, predicate, resumeFromKey, scan)),
            "fwd", continuationToken, resumeFromKey);
#else
        return GuardScanPageAsync(
            scan,
            GetSortedKeysBatchCoreAsync(
                startInclusive, endExclusive, pageSize, continuationToken, predicate, resumeFromKey, scan));
#endif
    }

#if LATTICE_DIAG
    // Issue #5607: one line per page a shard root hands back, banked pages
    // included, so a cursor that advanced past rows it never received shows up
    // as a gap between consecutive page exits.
    private async Task<KeysPage> DiagKeysPageExitAsync(Task<KeysPage> page, string direction, string? continuationToken, string? resumeFromKey)
    {
        try
        {
            var result = await page;
            DiagSink.Write($"[DIAG scan-keys-page-exit] tree={TreeId} dir={direction} cont={continuationToken ?? "-"} resume={resumeFromKey ?? "-"} rows={result.Keys.Count} first={(result.Keys.Count > 0 ? result.Keys[0] : "-")} last={(result.Keys.Count > 0 ? result.Keys[^1] : "-")} hasMore={result.HasMore} nextResume={result.ResumeFromKey ?? "-"} moved={(result.MovedAwaySlots is { Length: > 0 } m ? string.Join(',', m) : "-")}");
            return result;
        }
        catch (Exception ex)
        {
            DiagSink.Write($"[DIAG scan-keys-page-fault] tree={TreeId} dir={direction} cont={continuationToken ?? "-"} resume={resumeFromKey ?? "-"} fault={ex.GetType().Name}");
            throw;
        }
    }

    private async Task<EntriesPage> DiagEntriesPageExitAsync(Task<EntriesPage> page, string direction, string? continuationToken, string? resumeFromKey)
    {
        try
        {
            var result = await page;
            DiagSink.Write($"[DIAG scan-entries-page-exit] tree={TreeId} dir={direction} cont={continuationToken ?? "-"} resume={resumeFromKey ?? "-"} rows={result.Entries.Count} first={(result.Entries.Count > 0 ? result.Entries[0].Key : "-")} last={(result.Entries.Count > 0 ? result.Entries[^1].Key : "-")} hasMore={result.HasMore} nextResume={result.ResumeFromKey ?? "-"} moved={(result.MovedAwaySlots is { Length: > 0 } m ? string.Join(',', m) : "-")}");
            return result;
        }
        catch (Exception ex)
        {
            DiagSink.Write($"[DIAG scan-entries-page-fault] tree={TreeId} dir={direction} cont={continuationToken ?? "-"} resume={resumeFromKey ?? "-"} fault={ex.GetType().Name}");
            throw;
        }
    }

    // Issue #5607: one line per leaf a forward page fill reads - what it asked
    // for, what the leaf declared and returned, and what the chain watermark
    // dropped - so a row lost between the leaf and the page is attributable.
    private void DiagScanLeaf(string kind, GrainId leafId, string? effectiveStart, string? afterExclusive, IReadOnlyList<string> rows, int dropped, string? watermarkBefore)
    {
        var sorted = true;
        for (var i = 1; i < rows.Count && sorted; i++)
        {
            sorted = string.CompareOrdinal(rows[i - 1], rows[i]) < 0;
        }

        DiagSink.Write($"[DIAG scan-{kind}-leaf] tree={TreeId} leaf={leafId} start={effectiveStart ?? "-"} after={afterExclusive ?? "-"} rows={rows.Count} first={(rows.Count > 0 ? rows[0] : "-")} last={(rows.Count > 0 ? rows[^1] : "-")} sorted={sorted} dropped={dropped} watermarkBefore={watermarkBefore ?? "-"}{(sorted ? string.Empty : " order=[" + string.Join(',', rows) + "]")}");
    }
#endif

    private async Task<KeysPage> GetSortedKeysBatchCoreAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        LatticePredicateNode? predicate,
        string? resumeFromKey,
        ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        if (!await PrepareForReadAsync()) return new KeysPage { Keys = [], HasMore = false };
        RecordRead();

        // Determine the starting leaf. A resume key is an inclusive lower
        // boundary handed back by a work-bounded page, so it composes with the
        // range start and the continuation token by taking the furthest of them.
        var effectiveStart = OrdinalStrings.MaxBound(startInclusive, resumeFromKey);
        var seekKey = OrdinalStrings.MaxBound(OrdinalStrings.MaxBound(continuationToken, resumeFromKey), startInclusive);
        scan.Phase = ScanPagePhase.Descent;
        GrainId leafId;
        if (state.State.RootIsLeaf)
        {
            leafId = state.State.RootNodeId!.Value;
        }
        else if (seekKey is not null)
        {
            leafId = await TraverseToLeafAsync(seekKey);
        }
        else
        {
            leafId = await TraverseToLeftmostLeafAsync();
        }

        // Walk the sibling chain, collecting keys until the page is full.
        // Guard: the start node must be a leaf. A corrupt ChildrenAreLeaves
        // flag could have steered the traversal onto an internal node; if so
        // re-descend to the leftmost leaf rather than blind-casting it.
        leafId = await DescendToLeafAsync(leafId, rightmost: false);
        if (!state.State.RootIsLeaf && seekKey is not null)
            leafId = await AlignScanLandingLeafAsync(leafId, seekKey, forward: true);
        var keys = BeginScanPageRows<string>(scan);
#if LATTICE_DIAG
        DiagSink.Write($"[DIAG scan-keys-seek] tree={TreeId} seek={seekKey ?? "-"} effectiveStart={effectiveStart ?? "-"} leaf={leafId}");
#endif
        HashSet<int>? movedSet = null;
        var chain = ScanChainCursor.Forward();
        scan.Phase = ScanPagePhase.LeafWalk;
        (GrainId Leaf, long ReadStarted)? previous = null;
        while (keys.Count < pageSize)
        {
            StandDownIfCeilingFired(scan, leafId);
            var readStarted = Stopwatch.GetTimestamp();
            var leafGrain = LeafGrainForScan(leafId);
            // Pass continuationToken as afterExclusive so the leaf filters
            // at the source - avoids transferring keys that would be
            // discarded here. The optional predicate is evaluated inside the
            // leaf so non-matching values never cross the wire.
            var leafKeys = await ReadLeafKeysAsync(scan, leafId, leafGrain, effectiveStart, endExclusive, afterExclusive: continuationToken, beforeExclusive: null, predicate: predicate);
            ReserveScanPageRows(keys, leafKeys.Count, pageSize);
            scan.Budget.RecordLeafVisited();
            chain.BeginLeaf();
#if LATTICE_DIAG
            var diagWatermark = chain.Watermark;
            var diagDropped = 0;
#endif

            foreach (var key in leafKeys)
            {
                // A key at or behind the watermark proves this leaf is not
                // reachable by descent for the range it claims, so nothing it
                // reports - rows or moved-away slots - is trustworthy (3271).
                if (!chain.Admit(key))
                {
#if LATTICE_DIAG
                    diagDropped++;
#endif
                    continue;
                }
                if (TryGetMovedAwaySlot(key, out var movedSlot))
                {
                    RecordMovedAwaySlot(scan, ref movedSet, movedSlot);
                    continue;
                }
                keys.Add(key);
                if (keys.Count >= pageSize)
                    break;
            }
#if LATTICE_DIAG
            DiagScanLeaf("keys", leafId, effectiveStart, continuationToken, leafKeys, diagDropped, diagWatermark);
#endif

            if (chain.TryClaimWarning())
                await ReportScanChainRegressionAsync(scan, previous, leafId, chain.Watermark);

            if (keys.Count >= pageSize)
                break;

            // Range termination and the work bound both read this leaf's
            // bounds, so read them once per leaf, and only when one of them
            // can actually use them.
            var spent = scan.Budget.ShouldYield();
            // The sibling pointer rides in the same turn as the bounds, so a leaf
            // whose bounds are needed pays one metadata call rather than two.
            LeafChainLink? link = endExclusive is not null || spent
                ? await leafGrain.GetKeyRangeAndNextSiblingAsync()
                : null;
            var bounds = link?.KeyRange;

            // A leaf shown not to be descent-reachable - by its rows regressing
            // the chain, or by its own declared range claiming keyspace the
            // walk has already consumed - is not evidence about where the walk
            // is. Withholding its bounds keeps an orphan whose range is wider
            // than the live leaf's from terminating the scan early or handing
            // back a resume key that skips live leaves (issue 3271).
            if (bounds is { } declared && !chain.TrustsBounds(declared))
            {
                bounds = null;
                if (chain.TryClaimWarning())
                    await ReportScanChainRegressionAsync(scan, previous, leafId, chain.Watermark);
            }

            if (bounds is { } outOfRange && ForwardWalkLeftRange(outOfRange, endExclusive))
                return new KeysPage
                {
                    Keys = keys,
                    HasMore = false,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                };

            // Work bound (issues 1955, 1992): stop holding this non-reentrant
            // shard once the leaf/time budget is spent. Prefer the leaf
            // boundary as the resume position even when keys were collected -
            // it is strictly further along than the last collected key, so the
            // sterile leaves this call already walked are not re-walked, and a
            // page that collected nothing at all is still resumable. Fall back
            // to stopping on a collected key only when the leaf declares no
            // usable bound; with neither, keep walking rather than emit a page
            // the caller could not advance past.
            if (spent)
            {
                var resume = bounds is { } resumable
                    ? ForwardResumeKey(resumable, startInclusive, continuationToken, resumeFromKey)
                    : null;
                if (resume is not null)
                    return new KeysPage
                    {
                        Keys = keys,
                        HasMore = true,
                        MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                        ResumeFromKey = resume,
                    };
                if (keys.Count > 0)
                    break;
            }

            var nextSibling = link is { } read ? read.NextSibling : await leafGrain.GetNextSiblingAsync();
            if (nextSibling is null)
                return new KeysPage
                {
                    Keys = keys,
                    HasMore = false,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                };

            // Guard: a next-sibling pointer must stay at leaf level. If it
            // crosses onto an internal node, re-descend to that subtree's
            // leftmost leaf rather than blind-casting it (issue 899).
            previous = (leafId, readStarted);
            leafId = await DescendToLeafAsync(nextSibling.Value, rightmost: false);
        }

        return new KeysPage
        {
            Keys = keys,
            HasMore = true,
            MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
        };
    }

    public Task<KeysPage> GetSortedKeysBatchReverseAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken = null,
        LatticePredicateNode? predicate = null,
        string? resumeFromKey = null)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new KeysPage { Keys = [], HasMore = false, MovedAwaySlots = SlotsGivenAway() });
        var scan = BeginScanPage(nameof(GetSortedKeysBatchReverseAsync));
        return GuardScanPageAsync(
            scan,
            GetSortedKeysBatchReverseCoreAsync(
                startInclusive, endExclusive, pageSize, continuationToken, predicate, resumeFromKey, scan));
    }

    private async Task<KeysPage> GetSortedKeysBatchReverseCoreAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        LatticePredicateNode? predicate,
        string? resumeFromKey,
        ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        if (!await PrepareForReadAsync()) return new KeysPage { Keys = [], HasMore = false };
        RecordRead();

        // Determine the starting leaf (rightmost, or the leaf for the seek key).
        // A reverse resume key is an exclusive upper boundary, so it composes
        // with the continuation token by taking the nearer of the two.
        var effectiveBefore = OrdinalStrings.MinBound(continuationToken, resumeFromKey);
        var seekKey = OrdinalStrings.MinBound(effectiveBefore, endExclusive);
        scan.Phase = ScanPagePhase.Descent;
        GrainId leafId;
        if (state.State.RootIsLeaf)
        {
            leafId = state.State.RootNodeId!.Value;
        }
        else if (seekKey is not null)
        {
            leafId = await TraverseToLeafAsync(seekKey);
        }
        else
        {
            leafId = await TraverseToRightmostLeafAsync();
        }

        // Walk the sibling chain backward, collecting keys in reverse until the page is full.
        // Guard: the start node must be a leaf. If a corrupt ChildrenAreLeaves
        // flag steered the traversal onto an internal node, re-descend to the
        // rightmost leaf rather than blind-casting it (issue 899).
        leafId = await DescendToLeafAsync(leafId, rightmost: true);
        if (!state.State.RootIsLeaf && seekKey is not null)
            leafId = await AlignScanLandingLeafAsync(leafId, seekKey, forward: false);
        else
            leafId = await FollowToChainEndAsync(leafId);
        var keys = BeginScanPageRows<string>(scan);
        HashSet<int>? movedSet = null;
        var chain = ScanChainCursor.Reverse();
        scan.Phase = ScanPagePhase.LeafWalk;
        ReverseStep? right = null;
        while (keys.Count < pageSize)
        {
            StandDownIfCeilingFired(scan, leafId);
            var step = new ReverseStep(leafId, keys.Count, chain, Stopwatch.GetTimestamp(), right);
            var leafGrain = LeafGrainForScan(leafId);

            // With nothing checked yet, a page cut off while this leaf is being read would
            // hand back no rows, and the next attempt would get no further. So check what
            // the page holds first; that happens once per page at most.
            if (right is not null && scan.ProvenRows is 0 && keys.Count > 0)
            {
                if (ReviseReverseWalk(keys, ref chain, ref step, await leafGrain.GetKeyRangeAndPrevSiblingAsync()) is { } early)
                {
                    (leafId, right) = early;
                    continue;
                }

                right = step.Right;
                scan.ProvenRows = keys.Count;
            }

            // Pass the effective upper boundary as beforeExclusive so the leaf
            // filters at the source - avoids transferring keys that would be
            // discarded here.
            var leafKeys = await ReadLeafKeysAsync(scan, leafId, leafGrain, startInclusive, endExclusive, afterExclusive: null, beforeExclusive: effectiveBefore, predicate: predicate);
            ReserveScanPageRows(keys, leafKeys.Count, pageSize);
            scan.Budget.RecordLeafVisited();

            // Reached by a back pointer: the leaf to the right may have been read while this
            // one was still moving rows to it (#6966).
            LeafPrevChainLink? prevLink = null;
            if (right is not null)
            {
                prevLink = await leafGrain.GetKeyRangeAndPrevSiblingAsync();
                if (ReviseReverseWalk(keys, ref chain, ref step, prevLink.Value) is { } revised)
                {
                    (leafId, right) = revised;
                    continue;
                }

                right = step.Right;
                scan.ProvenRows = keys.Count;
            }

            chain.BeginLeaf();

            // Walk the leaf's keys in reverse order.
            for (int i = leafKeys.Count - 1; i >= 0; i--)
            {
                var key = leafKeys[i];
                // A key at or ahead of the watermark proves this leaf is not
                // reachable by descent for the range it claims (issue 3271).
                if (!chain.Admit(key))
                    continue;
                if (TryGetMovedAwaySlot(key, out var movedSlot))
                {
                    RecordMovedAwaySlot(scan, ref movedSet, movedSlot);
                    continue;
                }
                keys.Add(key);
                if (keys.Count >= pageSize)
                    break;
            }

            if (chain.TryClaimWarning())
                WarnScanChainRegression(scan, leafId, chain.Watermark);

            var full = keys.Count >= pageSize;
            var spent = scan.Budget.ShouldYield();

            // Before the page ends here, the same question about this leaf and the one to
            // its left. A leaf the walk descended to needs none: a parent links a new leaf
            // only once it has all its rows.
            if (right is not null
                && (full || spent || ReverseWalkLeftRange(prevLink!.Value.KeyRange, startInclusive))
                && await FindIncompleteReverseEndAsync(step, prevLink!.Value.PrevSibling) is { } instead)
            {
                keys.RemoveRange(step.RowsBefore, keys.Count - step.RowsBefore);
                chain = step.ChainBefore;
                leafId = instead;
                continue;
            }

            if (full)
                break;
            // A bounded or spent walk reads the leaf's bounds and its left-sibling
            // pointer together in one leaf turn, so continuing past this leaf
            // costs no further call.
            if (startInclusive is not null || spent)
                prevLink ??= await leafGrain.GetKeyRangeAndPrevSiblingAsync();
            var bounds = prevLink is { } readLink ? readLink.KeyRange : (LeafKeyRange?)null;

            // See the forward variant: a chain-regressed leaf's bounds must not
            // steer termination or resume (issue 3271).
            if (bounds is { } declared && !chain.TrustsBounds(declared))
            {
                bounds = null;
                if (chain.TryClaimWarning())
                    WarnScanChainRegression(scan, leafId, chain.Watermark);
            }

            if (bounds is { } outOfRange && ReverseWalkLeftRange(outOfRange, startInclusive))
                return new KeysPage
                {
                    Keys = keys,
                    HasMore = false,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                };

            // Work bound (issues 1955, 1992): see the forward variant.
            if (spent)
            {
                var resume = bounds is { } resumable
                    ? ReverseResumeKey(resumable, endExclusive, continuationToken, resumeFromKey)
                    : null;
                if (resume is not null)
                    return new KeysPage
                    {
                        Keys = keys,
                        HasMore = true,
                        MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                        ResumeFromKey = resume,
                    };
                if (keys.Count > 0)
                    break;
            }

            var prevSibling = prevLink is { } heldLink
                ? heldLink.PrevSibling
                : await leafGrain.GetPrevSiblingAsync();
            if (prevSibling is null)
                return new KeysPage
                {
                    Keys = keys,
                    HasMore = false,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                };

            // Guard: a prev-sibling pointer must stay at leaf level. If it
            // crosses onto an internal node, re-descend to that subtree's
            // rightmost leaf rather than blind-casting it (issue 899).
            right = step;
            leafId = await DescendToLeafAsync(prevSibling.Value, rightmost: true);
        }

        return new KeysPage
        {
            Keys = keys,
            HasMore = true,
            MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
        };
    }

    public Task<EntriesPage> GetSortedEntriesBatchAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken = null,
        LatticePredicateNode? predicate = null,
        string? resumeFromKey = null)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new EntriesPage { Entries = [], HasMore = false, MovedAwaySlots = SlotsGivenAway() });
        var scan = BeginScanPage(nameof(GetSortedEntriesBatchAsync));
#if LATTICE_DIAG
        DiagSink.Write($"[DIAG scan-entries-page-enter] tree={TreeId} start={startInclusive ?? "-"} end={endExclusive ?? "-"} size={pageSize} cont={continuationToken ?? "-"} resume={resumeFromKey ?? "-"}");
        return DiagEntriesPageExitAsync(
            GuardScanPageAsync(
                scan,
                GetSortedEntriesBatchCoreAsync(
                    startInclusive, endExclusive, pageSize, continuationToken, predicate, resumeFromKey, scan)),
            "fwd", continuationToken, resumeFromKey);
#else
        return GuardScanPageAsync(
            scan,
            GetSortedEntriesBatchCoreAsync(
                startInclusive, endExclusive, pageSize, continuationToken, predicate, resumeFromKey, scan));
#endif
    }

    private async Task<EntriesPage> GetSortedEntriesBatchCoreAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        LatticePredicateNode? predicate,
        string? resumeFromKey,
        ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        if (!await PrepareForReadAsync()) return new EntriesPage { Entries = [], HasMore = false };
        RecordRead();

        var effectiveStart = OrdinalStrings.MaxBound(startInclusive, resumeFromKey);
        var seekKey = OrdinalStrings.MaxBound(OrdinalStrings.MaxBound(continuationToken, resumeFromKey), startInclusive);
        scan.Phase = ScanPagePhase.Descent;
        GrainId leafId;
        if (state.State.RootIsLeaf)
        {
            leafId = state.State.RootNodeId!.Value;
        }
        else if (seekKey is not null)
        {
            leafId = await TraverseToLeafAsync(seekKey);
        }
        else
        {
            leafId = await TraverseToLeftmostLeafAsync();
        }

        var entries = BeginScanPageRows<KeyValuePair<string, byte[]>>(scan);
        HashSet<int>? movedSet = null;
        var chain = ScanChainCursor.Forward();
        // Guard: the start node must be a leaf; re-descend to the leftmost
        // leaf if a corrupt ChildrenAreLeaves flag returned an internal node
        // rather than blind-casting it (issue 899).
        leafId = await DescendToLeafAsync(leafId, rightmost: false);
        if (!state.State.RootIsLeaf && seekKey is not null)
            leafId = await AlignScanLandingLeafAsync(leafId, seekKey, forward: true);
        scan.Phase = ScanPagePhase.LeafWalk;
#if LATTICE_DIAG
        DiagSink.Write($"[DIAG scan-entries-seek] tree={TreeId} seek={seekKey ?? "-"} effectiveStart={effectiveStart ?? "-"} leaf={leafId}");
#endif
        (GrainId Leaf, long ReadStarted)? previous = null;
        while (entries.Count < pageSize)
        {
            StandDownIfCeilingFired(scan, leafId);
            var readStarted = Stopwatch.GetTimestamp();
            var leafGrain = LeafGrainForScan(leafId);
            // Pass continuationToken as afterExclusive so the leaf filters
            // at the source - avoids serializing byte[] values that would be
            // discarded here.
            var leafEntries = await ReadLeafEntriesAsync(scan, leafId, leafGrain, effectiveStart, endExclusive, afterExclusive: continuationToken, beforeExclusive: null, predicate: predicate);
            ReserveScanPageRows(entries, leafEntries.Count, pageSize);
            scan.Budget.RecordLeafVisited();
            chain.BeginLeaf();
#if LATTICE_DIAG
            var diagWatermark = chain.Watermark;
            var diagDropped = 0;
#endif

            foreach (var entry in leafEntries)
            {
                // A key at or behind the watermark proves this leaf is not
                // reachable by descent for the range it claims (issue 3271).
                // Suppressing here also sidesteps the question an accumulator
                // de-duplicator could not answer: which of two values for one
                // key wins. The untrusted leaf simply never contributes.
                if (!chain.Admit(entry.Key))
                {
#if LATTICE_DIAG
                    diagDropped++;
#endif
                    continue;
                }
                if (TryGetMovedAwaySlot(entry.Key, out var movedSlot))
                {
                    RecordMovedAwaySlot(scan, ref movedSet, movedSlot);
                    continue;
                }
                entries.Add(entry);
                if (entries.Count >= pageSize)
                    break;
            }
#if LATTICE_DIAG
            DiagScanLeaf("entries", leafId, effectiveStart, continuationToken, leafEntries.Select(e => e.Key).ToList(), diagDropped, diagWatermark);
#endif

            if (chain.TryClaimWarning())
                await ReportScanChainRegressionAsync(scan, previous, leafId, chain.Watermark);

            if (entries.Count >= pageSize)
                break;

            // Range termination and the work bound both read this leaf's
            // bounds, so read them once per leaf, and only when one of them
            // can actually use them.
            var spent = scan.Budget.ShouldYield();
            // The sibling pointer rides in the same turn as the bounds, so a leaf
            // whose bounds are needed pays one metadata call rather than two.
            LeafChainLink? link = endExclusive is not null || spent
                ? await leafGrain.GetKeyRangeAndNextSiblingAsync()
                : null;
            var bounds = link?.KeyRange;

            // See GetSortedKeysBatchCoreAsync: a chain-regressed leaf's bounds
            // must not steer termination or resume (issue 3271).
            if (bounds is { } declared && !chain.TrustsBounds(declared))
            {
                bounds = null;
                if (chain.TryClaimWarning())
                    await ReportScanChainRegressionAsync(scan, previous, leafId, chain.Watermark);
            }

            if (bounds is { } outOfRange && ForwardWalkLeftRange(outOfRange, endExclusive))
                return new EntriesPage
                {
                    Entries = entries,
                    HasMore = false,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                };

            // Work bound (issues 1955, 1992): stop holding this non-reentrant
            // shard once the leaf/time budget is spent, handing back the leaf
            // boundary to resume from. See GetSortedKeysBatchAsync.
            if (spent)
            {
                var resume = bounds is { } resumable
                    ? ForwardResumeKey(resumable, startInclusive, continuationToken, resumeFromKey)
                    : null;
                if (resume is not null)
                    return new EntriesPage
                    {
                        Entries = entries,
                        HasMore = true,
                        MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                        ResumeFromKey = resume,
                    };
                if (entries.Count > 0)
                    break;
            }

            var nextSibling = link is { } read ? read.NextSibling : await leafGrain.GetNextSiblingAsync();
            if (nextSibling is null)
                return new EntriesPage
                {
                    Entries = entries,
                    HasMore = false,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                };

            // Guard: keep the forward walk at leaf level across internal
            // boundaries (issue 899).
            previous = (leafId, readStarted);
            leafId = await DescendToLeafAsync(nextSibling.Value, rightmost: false);
        }

        return new EntriesPage
        {
            Entries = entries,
            HasMore = true,
            MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
        };
    }

    public Task<EntriesPage> GetSortedEntriesBatchReverseAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken = null,
        LatticePredicateNode? predicate = null,
        string? resumeFromKey = null)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new EntriesPage { Entries = [], HasMore = false, MovedAwaySlots = SlotsGivenAway() });
        var scan = BeginScanPage(nameof(GetSortedEntriesBatchReverseAsync));
        return GuardScanPageAsync(
            scan,
            GetSortedEntriesBatchReverseCoreAsync(
                startInclusive, endExclusive, pageSize, continuationToken, predicate, resumeFromKey, scan));
    }

    private async Task<EntriesPage> GetSortedEntriesBatchReverseCoreAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        LatticePredicateNode? predicate,
        string? resumeFromKey,
        ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        if (!await PrepareForReadAsync()) return new EntriesPage { Entries = [], HasMore = false };
        RecordRead();

        var effectiveBefore = OrdinalStrings.MinBound(continuationToken, resumeFromKey);
        var seekKey = OrdinalStrings.MinBound(effectiveBefore, endExclusive);
        scan.Phase = ScanPagePhase.Descent;
        GrainId leafId;
        if (state.State.RootIsLeaf)
        {
            leafId = state.State.RootNodeId!.Value;
        }
        else if (seekKey is not null)
        {
            leafId = await TraverseToLeafAsync(seekKey);
        }
        else
        {
            leafId = await TraverseToRightmostLeafAsync();
        }

        var entries = BeginScanPageRows<KeyValuePair<string, byte[]>>(scan);
        HashSet<int>? movedSet = null;
        var chain = ScanChainCursor.Reverse();
        // Guard: the start node must be a leaf; re-descend to the rightmost
        // leaf if a corrupt ChildrenAreLeaves flag returned an internal node
        // rather than blind-casting it (issue 899).
        leafId = await DescendToLeafAsync(leafId, rightmost: true);
        if (!state.State.RootIsLeaf && seekKey is not null)
            leafId = await AlignScanLandingLeafAsync(leafId, seekKey, forward: false);
        else
            leafId = await FollowToChainEndAsync(leafId);
        scan.Phase = ScanPagePhase.LeafWalk;
        ReverseStep? right = null;
        while (entries.Count < pageSize)
        {
            StandDownIfCeilingFired(scan, leafId);
            var step = new ReverseStep(leafId, entries.Count, chain, Stopwatch.GetTimestamp(), right);
            var leafGrain = LeafGrainForScan(leafId);

            // With nothing checked yet, a page cut off while this leaf is being read would
            // hand back no rows, and the next attempt would get no further. So check what
            // the page holds first; that happens once per page at most.
            if (right is not null && scan.ProvenRows is 0 && entries.Count > 0)
            {
                if (ReviseReverseWalk(entries, ref chain, ref step, await leafGrain.GetKeyRangeAndPrevSiblingAsync()) is { } early)
                {
                    (leafId, right) = early;
                    continue;
                }

                right = step.Right;
                scan.ProvenRows = entries.Count;
            }

            // Pass continuationToken as beforeExclusive so the leaf filters
            // at the source - avoids serializing byte[] values that would be
            // discarded here.
            var leafEntries = await ReadLeafEntriesAsync(scan, leafId, leafGrain, startInclusive, endExclusive, afterExclusive: null, beforeExclusive: effectiveBefore, predicate: predicate);
            ReserveScanPageRows(entries, leafEntries.Count, pageSize);
            scan.Budget.RecordLeafVisited();

            // Reached by a back pointer: the leaf to the right may have been read while this
            // one was still moving rows to it (#6966).
            LeafPrevChainLink? prevLink = null;
            if (right is not null)
            {
                prevLink = await leafGrain.GetKeyRangeAndPrevSiblingAsync();
                if (ReviseReverseWalk(entries, ref chain, ref step, prevLink.Value) is { } revised)
                {
                    (leafId, right) = revised;
                    continue;
                }

                right = step.Right;
                scan.ProvenRows = entries.Count;
            }

            chain.BeginLeaf();

            for (int i = leafEntries.Count - 1; i >= 0; i--)
            {
                var entry = leafEntries[i];
                // A key at or ahead of the watermark proves this leaf is not
                // reachable by descent for the range it claims (issue 3271).
                if (!chain.Admit(entry.Key))
                    continue;
                if (TryGetMovedAwaySlot(entry.Key, out var movedSlot))
                {
                    RecordMovedAwaySlot(scan, ref movedSet, movedSlot);
                    continue;
                }
                entries.Add(entry);
                if (entries.Count >= pageSize)
                    break;
            }

            if (chain.TryClaimWarning())
                WarnScanChainRegression(scan, leafId, chain.Watermark);

            var full = entries.Count >= pageSize;
            var spent = scan.Budget.ShouldYield();

            // Before the page ends here, the same question about this leaf and the one to
            // its left. A leaf the walk descended to needs none: a parent links a new leaf
            // only once it has all its rows.
            if (right is not null
                && (full || spent || ReverseWalkLeftRange(prevLink!.Value.KeyRange, startInclusive))
                && await FindIncompleteReverseEndAsync(step, prevLink!.Value.PrevSibling) is { } instead)
            {
                entries.RemoveRange(step.RowsBefore, entries.Count - step.RowsBefore);
                chain = step.ChainBefore;
                leafId = instead;
                continue;
            }

            if (full)
                break;
            // A bounded or spent walk reads the leaf's bounds and its left-sibling
            // pointer together in one leaf turn, so continuing past this leaf
            // costs no further call.
            if (startInclusive is not null || spent)
                prevLink ??= await leafGrain.GetKeyRangeAndPrevSiblingAsync();
            var bounds = prevLink is { } readLink ? readLink.KeyRange : (LeafKeyRange?)null;

            // See GetSortedKeysBatchCoreAsync: a chain-regressed leaf's bounds
            // must not steer termination or resume (issue 3271).
            if (bounds is { } declared && !chain.TrustsBounds(declared))
            {
                bounds = null;
                if (chain.TryClaimWarning())
                    WarnScanChainRegression(scan, leafId, chain.Watermark);
            }

            if (bounds is { } outOfRange && ReverseWalkLeftRange(outOfRange, startInclusive))
                return new EntriesPage
                {
                    Entries = entries,
                    HasMore = false,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                };

            // Work bound (issues 1955, 1992): see the forward variant.
            if (spent)
            {
                var resume = bounds is { } resumable
                    ? ReverseResumeKey(resumable, endExclusive, continuationToken, resumeFromKey)
                    : null;
                if (resume is not null)
                    return new EntriesPage
                    {
                        Entries = entries,
                        HasMore = true,
                        MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                        ResumeFromKey = resume,
                    };
                if (entries.Count > 0)
                    break;
            }

            var prevSibling = prevLink is { } heldLink
                ? heldLink.PrevSibling
                : await leafGrain.GetPrevSiblingAsync();
            if (prevSibling is null)
                return new EntriesPage
                {
                    Entries = entries,
                    HasMore = false,
                    MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
                };

            // Guard: keep the reverse walk at leaf level across internal
            // boundaries (issue 899).
            right = step;
            leafId = await DescendToLeafAsync(prevSibling.Value, rightmost: true);
        }

        return new EntriesPage
        {
            Entries = entries,
            HasMore = true,
            MovedAwaySlots = movedSet is null ? null : SortedSlotsArray(movedSet),
        };
    }

    /// <inheritdoc />
    public Task<KeysPage> GetSortedKeysBatchForSlotsAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        int[] sortedSlots,
        int virtualShardCount,
        LatticePredicateNode? predicate = null,
        string? resumeFromKey = null)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new KeysPage { Keys = [], HasMore = false, MovedAwaySlots = SlotsGivenAway() });
        var scan = BeginScanPage(nameof(GetSortedKeysBatchForSlotsAsync));
        return GuardScanPageAsync(
            scan,
            GetSortedKeysBatchForSlotsCoreAsync(
                startInclusive, endExclusive, pageSize, continuationToken, sortedSlots,
                virtualShardCount, predicate, resumeFromKey, scan));
    }

    private async Task<KeysPage> GetSortedKeysBatchForSlotsCoreAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        int[] sortedSlots,
        int virtualShardCount,
        LatticePredicateNode? predicate,
        string? resumeFromKey,
        ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        ArgumentNullException.ThrowIfNull(sortedSlots);
        if (virtualShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");

        if (!await PrepareForReadAsync()) return new KeysPage { Keys = [], HasMore = false };
        RecordRead();

        if (sortedSlots.Length == 0 || state.State.RootNodeId is null)
            return new KeysPage { Keys = [], HasMore = false };

        var effectiveStart = OrdinalStrings.MaxBound(startInclusive, resumeFromKey);
        var seekKey = OrdinalStrings.MaxBound(OrdinalStrings.MaxBound(continuationToken, resumeFromKey), startInclusive);
        scan.Phase = ScanPagePhase.Descent;
        GrainId leafId;
        if (state.State.RootIsLeaf)
        {
            leafId = state.State.RootNodeId!.Value;
        }
        else if (seekKey is not null)
        {
            leafId = await TraverseToLeafAsync(seekKey);
        }
        else
        {
            leafId = await TraverseToLeftmostLeafAsync();
        }

        var keys = BeginScanPageRows<string>(scan);
        var chain = ScanChainCursor.Forward();
        // Guard: re-descend to a real leaf if the start node is internal
        // (issue 899).
        leafId = await DescendToLeafAsync(leafId, rightmost: false);
        if (!state.State.RootIsLeaf && seekKey is not null)
            leafId = await AlignScanLandingLeafAsync(leafId, seekKey, forward: true);
        scan.Phase = ScanPagePhase.LeafWalk;
        (GrainId Leaf, long ReadStarted)? previous = null;
        while (keys.Count < pageSize)
        {
            StandDownIfCeilingFired(scan, leafId);
            var readStarted = Stopwatch.GetTimestamp();
            var leafGrain = LeafGrainForScan(leafId);
            var leafKeys = await ReadLeafKeysAsync(scan, leafId, leafGrain, effectiveStart, endExclusive, afterExclusive: continuationToken, beforeExclusive: null, predicate: predicate);
            ReserveScanPageRows(keys, leafKeys.Count, pageSize);
            scan.Budget.RecordLeafVisited();
            chain.BeginLeaf();

            foreach (var key in leafKeys)
            {
                // Judged before the slot filter, not after: the slot filter
                // rejects most keys on a post-split shard, so admitting only
                // the survivors would leave the watermark far behind what the
                // walk has actually consumed and blind the check across most
                // of the keyspace (issue 3271).
                if (!chain.Admit(key))
                    continue;
                var slot = ShardMap.GetVirtualSlot(key, virtualShardCount);
                if (Array.BinarySearch(sortedSlots, slot) < 0) continue;
                keys.Add(key);
                if (keys.Count >= pageSize) break;
            }

            if (chain.TryClaimWarning())
                await ReportScanChainRegressionAsync(scan, previous, leafId, chain.Watermark);

            if (keys.Count >= pageSize) break;

            var spent = scan.Budget.ShouldYield();
            // The sibling pointer rides in the same turn as the bounds, so a leaf
            // whose bounds are needed pays one metadata call rather than two.
            LeafChainLink? link = endExclusive is not null || spent
                ? await leafGrain.GetKeyRangeAndNextSiblingAsync()
                : null;
            var bounds = link?.KeyRange;

            // See GetSortedKeysBatchCoreAsync: a chain-regressed leaf's bounds
            // must not steer termination or resume (issue 3271).
            if (bounds is { } declared && !chain.TrustsBounds(declared))
            {
                bounds = null;
                if (chain.TryClaimWarning())
                    await ReportScanChainRegressionAsync(scan, previous, leafId, chain.Watermark);
            }

            if (bounds is { } outOfRange && ForwardWalkLeftRange(outOfRange, endExclusive))
                return new KeysPage { Keys = keys, HasMore = false };

            // Work bound (issues 1955, 1992): a slot filter rejects most keys
            // in a post-split shard, so this walk is especially prone to
            // visiting many leaves per page - and to collecting nothing at all
            // while doing it, which is exactly why it resumes from a leaf
            // boundary rather than from a collected key.
            if (spent)
            {
                var resume = bounds is { } resumable
                    ? ForwardResumeKey(resumable, startInclusive, continuationToken, resumeFromKey)
                    : null;
                if (resume is not null)
                    return new KeysPage { Keys = keys, HasMore = true, ResumeFromKey = resume };
                if (keys.Count > 0)
                    break;
            }

            var nextSibling = link is { } read ? read.NextSibling : await leafGrain.GetNextSiblingAsync();
            if (nextSibling is null)
                return new KeysPage { Keys = keys, HasMore = false };

            // Guard: keep the walk at leaf level across internal boundaries
            // (issue 899).
            previous = (leafId, readStarted);
            leafId = await DescendToLeafAsync(nextSibling.Value, rightmost: false);
        }

        return new KeysPage { Keys = keys, HasMore = true };
    }

    /// <inheritdoc />
    public Task<EntriesPage> GetSortedEntriesBatchForSlotsAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        int[] sortedSlots,
        int virtualShardCount,
        LatticePredicateNode? predicate = null,
        string? resumeFromKey = null)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (IsRetiredForRangeRead) return Task.FromResult(new EntriesPage { Entries = [], HasMore = false, MovedAwaySlots = SlotsGivenAway() });
        var scan = BeginScanPage(nameof(GetSortedEntriesBatchForSlotsAsync));
        return GuardScanPageAsync(
            scan,
            GetSortedEntriesBatchForSlotsCoreAsync(
                startInclusive, endExclusive, pageSize, continuationToken, sortedSlots,
                virtualShardCount, predicate, resumeFromKey, scan));
    }

    private async Task<EntriesPage> GetSortedEntriesBatchForSlotsCoreAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        int[] sortedSlots,
        int virtualShardCount,
        LatticePredicateNode? predicate,
        string? resumeFromKey,
        ScanPageWalk scan)
    {
        LatticeDividingReadContext.Mark();
        ArgumentNullException.ThrowIfNull(sortedSlots);
        if (virtualShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");

        if (!await PrepareForReadAsync()) return new EntriesPage { Entries = [], HasMore = false };
        RecordRead();

        if (sortedSlots.Length == 0 || state.State.RootNodeId is null)
            return new EntriesPage { Entries = [], HasMore = false };

        var effectiveStart = OrdinalStrings.MaxBound(startInclusive, resumeFromKey);
        var seekKey = OrdinalStrings.MaxBound(OrdinalStrings.MaxBound(continuationToken, resumeFromKey), startInclusive);
        scan.Phase = ScanPagePhase.Descent;
        GrainId leafId;
        if (state.State.RootIsLeaf)
        {
            leafId = state.State.RootNodeId!.Value;
        }
        else if (seekKey is not null)
        {
            leafId = await TraverseToLeafAsync(seekKey);
        }
        else
        {
            leafId = await TraverseToLeftmostLeafAsync();
        }

        var entries = BeginScanPageRows<KeyValuePair<string, byte[]>>(scan);
        var chain = ScanChainCursor.Forward();
        // Guard: re-descend to a real leaf if the start node is internal
        // (issue 899).
        leafId = await DescendToLeafAsync(leafId, rightmost: false);
        if (!state.State.RootIsLeaf && seekKey is not null)
            leafId = await AlignScanLandingLeafAsync(leafId, seekKey, forward: true);
        scan.Phase = ScanPagePhase.LeafWalk;
        (GrainId Leaf, long ReadStarted)? previous = null;
        while (entries.Count < pageSize)
        {
            StandDownIfCeilingFired(scan, leafId);
            var readStarted = Stopwatch.GetTimestamp();
            var leafGrain = LeafGrainForScan(leafId);
            var leafEntries = await ReadLeafEntriesAsync(scan, leafId, leafGrain, effectiveStart, endExclusive, afterExclusive: continuationToken, beforeExclusive: null, predicate: predicate);
            ReserveScanPageRows(entries, leafEntries.Count, pageSize);
            scan.Budget.RecordLeafVisited();
            chain.BeginLeaf();

            foreach (var entry in leafEntries)
            {
                // Judged before the slot filter; see the keys variant for why
                // (issue 3271).
                if (!chain.Admit(entry.Key))
                    continue;
                var slot = ShardMap.GetVirtualSlot(entry.Key, virtualShardCount);
                if (Array.BinarySearch(sortedSlots, slot) < 0) continue;
                entries.Add(entry);
                if (entries.Count >= pageSize) break;
            }

            if (chain.TryClaimWarning())
                await ReportScanChainRegressionAsync(scan, previous, leafId, chain.Watermark);

            if (entries.Count >= pageSize) break;

            var spent = scan.Budget.ShouldYield();
            // The sibling pointer rides in the same turn as the bounds, so a leaf
            // whose bounds are needed pays one metadata call rather than two.
            LeafChainLink? link = endExclusive is not null || spent
                ? await leafGrain.GetKeyRangeAndNextSiblingAsync()
                : null;
            var bounds = link?.KeyRange;

            // See GetSortedKeysBatchCoreAsync: a chain-regressed leaf's bounds
            // must not steer termination or resume (issue 3271).
            if (bounds is { } declared && !chain.TrustsBounds(declared))
            {
                bounds = null;
                if (chain.TryClaimWarning())
                    await ReportScanChainRegressionAsync(scan, previous, leafId, chain.Watermark);
            }

            if (bounds is { } outOfRange && ForwardWalkLeftRange(outOfRange, endExclusive))
                return new EntriesPage { Entries = entries, HasMore = false };

            // Work bound (issues 1955, 1992): see
            // GetSortedKeysBatchForSlotsAsync - the slot filter makes a page
            // that collects nothing at all the common case here.
            if (spent)
            {
                var resume = bounds is { } resumable
                    ? ForwardResumeKey(resumable, startInclusive, continuationToken, resumeFromKey)
                    : null;
                if (resume is not null)
                    return new EntriesPage { Entries = entries, HasMore = true, ResumeFromKey = resume };
                if (entries.Count > 0)
                    break;
            }

            var nextSibling = link is { } read ? read.NextSibling : await leafGrain.GetNextSiblingAsync();
            if (nextSibling is null)
                return new EntriesPage { Entries = entries, HasMore = false };

            // Guard: keep the walk at leaf level across internal boundaries
            // (issue 899).
            previous = (leafId, readStarted);
            leafId = await DescendToLeafAsync(nextSibling.Value, rightmost: false);
        }

        return new EntriesPage { Entries = entries, HasMore = true };
    }

    public async Task<GrainId?> GetLeftmostLeafIdAsync()
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);

        // Resolve the leftmost leaf by node TYPE rather than trusting the
        // persisted RootIsLeaf flag: a baked-inconsistent flag left true over an
        // internal root (issue 899) would otherwise return the internal root id
        // to a caller that casts it to IBPlusLeafGrain (the replication snapshot
        // producer, compaction / merge / split leaf-chain walkers). The guarded
        // traversal returns a real leaf id or null for an empty shard. A retired
        // shard has no leaves left to walk, and its half-cleared chain must not
        // be handed to a walker while RetireAsync is completing.
        return state.State.RootNodeId is null || state.State.IsRetired
            ? null
            : await TraverseToLeftmostLeafAsync();
    }

    /// <inheritdoc />
    public async Task<GrainId?> GetLeafIdForKeyAsync(string? resumeFromInclusive)
    {
        EnsureInternalOrigin(LatticeOperation.RangeRead);

        // Same node-TYPE guard as GetLeftmostLeafIdAsync: ResolveWalkStartLeafAsync
        // re-descends when a baked-inconsistent RootIsLeaf flag resolves an
        // internal node (issue 899), so the caller always receives a real leaf id.
        return state.State.RootNodeId is null || state.State.IsRetired
            ? null
            : await ResolveWalkStartLeafAsync(resumeFromInclusive);
    }
}
