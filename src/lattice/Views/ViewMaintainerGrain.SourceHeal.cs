using Microsoft.Extensions.Logging;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Views;

/// <summary>
/// The sliced source-identity heal (#5546). When the view's source is swapped
/// underneath its alias, the maintainer rebuilds the next generation from the new
/// physical source before rebinding. Rather than run that whole rebuild in one
/// grain turn, which made the activation unresponsive for the duration of the
/// reprojection, the heal projects at most <see cref="HealSliceKeyBudget"/> keys
/// per drain. The first drain also begins the build (captures floors and clears
/// the shadow) and scans the source key set; the drain that projects the last
/// key swaps. A source within the budget therefore heals in one drain, as
/// before. Progress lives in
/// memory; a deactivation mid-heal restarts it, and the restart re-clears the
/// partial shadow generation.
/// </summary>
internal sealed partial class ViewMaintainerGrain
{
    /// <summary>
    /// Maximum number of source keys one drain re-projects while a sliced
    /// source-identity heal is in progress. Settable so a unit test can force a
    /// multi-slice heal over a small source.
    /// </summary>
    internal int HealSliceKeyBudget { get; set; } = 1024;

    // In-progress sliced heal, or null when none is running. Invalidated by an
    // epoch bump (explicit rebuild / reconcile / decommission or its cancel), a
    // generation change, or a further source swap.
    private ShadowBuildProgress? _shadowHeal;

    // The source-identity transition last warned about (#6580), so the warning is
    // logged once per transition rather than on every drain until the heal swaps.
    private string? _warnedIdentityChangeFrom;
    private string? _warnedIdentityChangeTo;

    /// <summary>First retry delay after a transient heal-step failure.</summary>
    internal static readonly TimeSpan HealTransientBackoffInitial = TimeSpan.FromSeconds(2);

    /// <summary>Ceiling on the doubling retry delay after repeated transient heal-step failures.</summary>
    internal static readonly TimeSpan HealTransientBackoffMax = TimeSpan.FromSeconds(60);

    // Transient-failure backoff for the heal (#6478): consecutive transient
    // failures, the heal epoch they were counted under, and the earliest instant
    // the next step may run.
    private int _healTransientFailures;
    private long _healBackoffEpoch;
    private DateTime _healRetryNotBeforeUtc;

    /// <summary>
    /// Runs one <see cref="AdvanceSourceHealAsync"/> step unless a transient failure
    /// put the heal into backoff, in which case the step is skipped and
    /// <see langword="false"/> (heal still pending) is returned.
    /// </summary>
    /// <remarks>
    /// Without the backoff a heal whose step timed out under WAL replay saturation
    /// retried on the very next drain, re-issuing the same full-window replay reads
    /// that had just timed out. Each attempt held replay permits for the whole 30 s
    /// call timeout, so the heal kept the estate-wide replay gate saturated and
    /// unrelated writers (an app uninstall's policy writes) were refused for as long
    /// as the heal kept failing (#6478). An epoch bump (explicit rebuild, reconcile,
    /// decommission) clears the backoff, as does any step that completes.
    /// </remarks>
    private async Task<bool> AdvanceSourceHealWithBackoffAsync(
        ViewRegistration registration,
        string physical,
        CancellationToken cancellationToken)
    {
        if (_healTransientFailures > 0)
        {
            if (_healBackoffEpoch != _healEpoch)
            {
                _healTransientFailures = 0;
            }
            else if (_sourceIdentityClock.GetUtcNow().UtcDateTime < _healRetryNotBeforeUtc)
            {
                return false;
            }
        }

        var maintenanceToken = MaintenanceToken;
        try
        {
            var completed = await AdvanceSourceHealAsync(registration, physical, cancellationToken);
            _healTransientFailures = 0;
            return completed;
        }
        catch (Exception ex) when (IsTransientHealFailure(ex, cancellationToken, maintenanceToken))
        {
            _healTransientFailures = Math.Min(_healTransientFailures + 1, 16);
            _healBackoffEpoch = _healEpoch;
            var delay = HealTransientBackoffDelay(_healTransientFailures);
            _healRetryNotBeforeUtc = _sourceIdentityClock.GetUtcNow().UtcDateTime + delay;
            logger.LogWarning(
                ex,
                "View '{ViewName}' source heal step failed transiently ({Failures} consecutive); retrying in {Delay}.",
                ViewName, _healTransientFailures, delay);
            throw;
        }
    }

    /// <summary>The backoff before the next heal step after <paramref name="failures"/> consecutive transient failures.</summary>
    internal static TimeSpan HealTransientBackoffDelay(int failures)
    {
        var ticks = HealTransientBackoffInitial.Ticks << Math.Clamp(failures - 1, 0, 16);
        return ticks <= 0 || ticks > HealTransientBackoffMax.Ticks
            ? HealTransientBackoffMax
            : TimeSpan.FromTicks(ticks);
    }

    /// <summary>
    /// Advances the source-identity heal by one bounded step. Returns
    /// <see langword="true"/> once the rebuilt generation has been swapped in and
    /// the new physical identity published; <see langword="false"/> while the
    /// heal still has steps to run on later drains.
    /// </summary>
    /// <remarks>
    /// Only the derive-locally shadow build is sliced. A ShipView in-place rebuild,
    /// or a suppressed consumer, has no shadow to stage, so it falls back to the
    /// single-call <see cref="RebuildAsync"/> exactly as before.
    /// </remarks>
    private async Task<bool> AdvanceSourceHealAsync(
        ViewRegistration registration,
        string physical,
        CancellationToken cancellationToken)
    {
        var options = Options;
        if (options.ReplicationMode == LatticeViewReplicationMode.ShipView)
        {
            _shadowHeal = null;
            await RebuildAsync(cancellationToken);
            return true;
        }

        var maintenanceRole = ViewReplicationTopology.Resolve(
            ViewName,
            registration.SourceTreeId,
            options,
            replicationContext,
            GenerationTreeId(state.State.ActiveGeneration + 1));
        if (maintenanceRole == ViewReplicationTopology.MaintenanceRole.Suppress
            || (maintenanceRole == ViewReplicationTopology.MaintenanceRole.InferFromSource
                && !await IsSourceLocallyReadableAsync(registration, cancellationToken)))
        {
            _shadowHeal = null;
            await RebuildAsync(cancellationToken);
            return true;
        }

        await GuardJointMaintenanceAdmissionAsync(cancellationToken);

        var callerToken = cancellationToken;
        var maintenanceToken = MaintenanceToken;

        // A heal step is maintenance work an imminent decommission cancels (#5729).
        using var maintenanceLink = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, MaintenanceToken);
        cancellationToken = maintenanceLink.Token;

        using var viewWriteScope = ViewWriteContext.BeginScope();
        await ReleaseUncommittedJointOwnershipAsync();
        if (HasJointOwnership)
        {
            _shadowHeal = null;
            throw new InvalidOperationException($"View '{ViewName}' cannot rebuild before its submitted joint repair checkpoint retires.");
        }

        ViewReplicationTopology.ThrowIfNonStableShipViewGeneration(
            ViewName,
            options,
            state.State.ActiveGeneration);

        var projecting = false;
        try
        {
            var heal = _shadowHeal;
            if (heal is not null && !IsShadowHealCurrent(heal, registration, physical))
            {
                heal = null;
                _shadowHeal = null;
            }

            if (heal is null)
            {
                heal = await BeginShadowBuildAsync(registration, cancellationToken);
                _shadowHeal = heal;
            }

            // Retained before the clear (#6580): a clear of a large partial shadow
            // that times out under load resumes here on the next step instead of
            // re-capturing the floors and re-running the replay scan.
            if (!heal.ShadowCleared)
            {
                await ClearShadowAsync(heal, cancellationToken);
            }

            if (heal.Keys is null)
            {
                await ScanShadowKeysAsync(heal, cancellationToken);
            }

            projecting = true;
            if (!await ProjectShadowSliceAsync(heal, HealSliceKeyBudget, cancellationToken))
            {
                return false;
            }

            projecting = false;
            _shadowHeal = null;
            await ReportMaintenanceProgressAsync(Operations.LatticeMaintenanceProgress.Swapping);
            await SwapToShadowAsync(registration, heal.ToResult(), cancellationToken);
            return true;
        }
        catch (Exception ex) when (
            _shadowHeal is { } retained
            && IsTransientHealFailure(ex, callerToken, maintenanceToken)
            && !(projecting && retained.AggregationApplier is not null))
        {
            // A transient fault (a WAL read or grain-call timeout, a saturated
            // admission gate) leaves the begun build valid: its captured floors,
            // cleared shadow and scanned key set still describe the same source,
            // generation and epoch, which IsShadowHealCurrent re-checks on the next
            // step. Restarting it re-ran the full-window replay scan under the very
            // saturation that failed it, so the heal never completed and kept the
            // replay permits busy (#6478). Projection resumes at NextIndex, which
            // only ever advances past fully-applied keys, and re-projecting a
            // partly-written key is an idempotent upsert. An aggregation build is
            // the exception: re-applying a partly-applied key's contributions
            // would double-count, so a fault mid-projection still restarts it.
            throw;
        }
        catch
        {
            // Any other failed step restarts the heal from the beginning on the next drain.
            _shadowHeal = null;
            throw;
        }
    }

    /// <summary>
    /// Whether a heal-step fault is transient load (a timeout or saturation) rather
    /// than a cancellation the caller or a decommission asked for, or a real fault.
    /// </summary>
    internal static bool IsTransientHealFailure(
        Exception exception,
        CancellationToken callerToken,
        CancellationToken maintenanceToken) =>
        exception switch
        {
            TimeoutException => true,
            LatticeSaturatedException => true,
            OperationCanceledException => !callerToken.IsCancellationRequested
                && !maintenanceToken.IsCancellationRequested,
            _ => false,
        };

    /// <summary>
    /// Whether an in-progress heal still targets the current source, generation
    /// and maintenance epoch; a stale heal is abandoned and restarted.
    /// </summary>
    private bool IsShadowHealCurrent(ShadowBuildProgress heal, ViewRegistration registration, string physical) =>
        heal.Epoch == _healEpoch
        && heal.BaseGeneration == state.State.ActiveGeneration
        && string.Equals(heal.WalTreeId, physical, StringComparison.Ordinal)
        && string.Equals(heal.Registration.SourceTreeId, registration.SourceTreeId, StringComparison.Ordinal);

    /// <summary>
    /// The resumable state of one shadow build: what <c>BeginShadowBuildAsync</c>
    /// captured, the scanned key set, and how far the projection has advanced.
    /// </summary>
    private sealed class ShadowBuildProgress(
        ViewRegistration registration,
        string walTreeId,
        Dictionary<int, long> capturedOffsets,
        long baseGeneration,
        long epoch,
        ILattice shadowTree,
        AggregationApplier? aggregationApplier,
        HistoryRetentionPolicy historyPolicy,
        long historyNowTicks)
    {
        public ViewRegistration Registration { get; } = registration;

        public string WalTreeId { get; } = walTreeId;

        public Dictionary<int, long> CapturedOffsets { get; } = capturedOffsets;

        public long BaseGeneration { get; } = baseGeneration;

        public long Epoch { get; } = epoch;

        public ILattice ShadowTree { get; } = shadowTree;

        public AggregationApplier? AggregationApplier { get; } = aggregationApplier;

        public HistoryRetentionPolicy HistoryPolicy { get; } = historyPolicy;

        public long HistoryNowTicks { get; } = historyNowTicks;

        /// <summary>Whether the shadow generation tree has been cleared for this build.</summary>
        public bool ShadowCleared { get; set; }

        /// <summary>The scanned source keys; <see langword="null"/> until the scan step has run.</summary>
        public string[]? Keys { get; set; }

        /// <summary>Index of the next key to project.</summary>
        public int NextIndex { get; set; }

        /// <summary>The highest source version projected so far.</summary>
        public HybridLogicalClock Highest { get; set; } = HybridLogicalClock.Zero;

        public ShadowBuildResult ToResult() => new(WalTreeId, CapturedOffsets, Highest);
    }
}
