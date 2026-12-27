using Microsoft.Extensions.Options;

namespace Orleans.Lattice;

internal sealed class LatticeOptionsValidator : IValidateOptions<LatticeOptions>
{
    public ValidateOptionsResult Validate(string? name, LatticeOptions options)
    {
        if (options.KeysPageSize <= 0)
            return ValidateOptionsResult.Fail($"{nameof(LatticeOptions.KeysPageSize)} must be greater than 0.");
        if (options.QueueCapacity is { } queueCapacity && queueCapacity < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.QueueCapacity)} must be greater than or equal to 1 when set "
                + "(null leaves the cluster-internal queue unbounded; a positive value caps it with FIFO eviction).");
        }
        if (options.MaxKeyLength is { } maxKeyLength && maxKeyLength < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxKeyLength)} must be greater than or equal to 1 when set "
                + "(null leaves key length unbounded; a positive value caps the number of characters in a key).");
        }
        if (options.MaxValueSizeBytes is { } maxValueSizeBytes && maxValueSizeBytes < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxValueSizeBytes)} must be greater than or equal to 1 when set "
                + "(null leaves value size unbounded; a positive value caps the byte length of a value or CRDT delta).");
        }
        if (options.MaxCacheValueBytes is { } maxCacheValueBytes && maxCacheValueBytes < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxCacheValueBytes)} must be greater than or equal to 1 when set "
                + "(null leaves the read-through cache mirror unbounded; a positive value caps the resident value-payload bytes per cache activation with LRU payload eviction).");
        }
        if (options.LeafCachePreWarmCount < 0
            || options.LeafCachePreWarmCount > LatticeOptions.MaxLeafCachePreWarmCount)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.LeafCachePreWarmCount)} must be between 0 and "
                + $"{LatticeOptions.MaxLeafCachePreWarmCount} inclusive "
                + "(0 disables leaf-access tracking and post-restart leaf-cache pre-warm; the upper bound matches the "
                + "number of leaves the shard root persists, so a larger request could not be satisfied).");
        }
        if (options.LeafAccessModelFlushIntervalMs < 0)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.LeafAccessModelFlushIntervalMs)} must be greater than or equal to 0 "
                + "(0 persists the leaf-access model only on clean deactivation; a positive value is the coalescing "
                + "window in milliseconds for the shard-root flush timer).");
        }
        if (options.LeafHydrationResidentBytes < 0)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.LeafHydrationResidentBytes)} must be greater than or equal to 0 "
                + "(0 leaves a partially hydrated leaf's resident snapshot footprint unbounded so nothing is ever "
                + "evicted; a positive value caps it and evicts the least recently used clean hydrated ranges).");
        }
        if (options.MaxClusterConcurrentAutoSplits is { } maxClusterConcurrentAutoSplits && maxClusterConcurrentAutoSplits < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxClusterConcurrentAutoSplits)} must be greater than or equal to 1 when set "
                + "(null disables the cluster-wide split gate so each tree enforces only its own MaxConcurrentAutoSplits; "
                + "a positive value caps the aggregate number of concurrently in-flight autonomic splits across all trees).");
        }
        if (double.IsNaN(options.HotShardMinSkewRatio) || options.HotShardMinSkewRatio < 0)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.HotShardMinSkewRatio)} must be a non-negative number "
                + "(it is the ratio of the hottest shard's rate to the tree's median shard rate at which an "
                + "autonomic split is admitted; a value at or below 1.0 disables the skew gate).");
        }
        if (double.IsNaN(options.HotShardConsolidationSkewRatio) || options.HotShardConsolidationSkewRatio < 0)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.HotShardConsolidationSkewRatio)} must be a non-negative number "
                + "(it is the load-skew ratio at or below which a tree counts as uniformly loaded and therefore "
                + "eligible for shard consolidation).");
        }
        if (options.HotShardMinSkewRatio > 1d
            && options.HotShardConsolidationSkewRatio >= options.HotShardMinSkewRatio)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.HotShardConsolidationSkewRatio)} must be strictly less than "
                + $"{nameof(LatticeOptions.HotShardMinSkewRatio)} "
                + "(the interval between them is the hysteresis dead band separating the split trigger from the "
                + "consolidation trigger; overlapping trigger regions let the two control loops oscillate, "
                + "splitting a tree and immediately consolidating it again).");
        }
        if (options.HotShardMinShardEntries < 0)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.HotShardMinShardEntries)} must be greater than or equal to 0 "
                + "(0 disables the occupancy floor and its per-candidate probe; a positive value is the minimum "
                + "number of live entries a shard must hold before an autonomic split can relieve anything).");
        }
        if (options.ConsolidationDrainBatchSize < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.ConsolidationDrainBatchSize)} must be greater than or equal to 1 "
                + "(it is the number of donor entries the online shard-consolidation coordinator accumulates per "
                + "MergeManyAsync flush to the survivor; there is no meaningful 'disabled' value, because a fold that "
                + "flushes no entries could never drain the donor).");
        }
        if (options.ConsolidationDrainLeavesPerPass < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.ConsolidationDrainLeavesPerPass)} must be greater than or equal to 1 "
                + "(it is the number of donor leaves the online shard-consolidation coordinator visits per background "
                + "pass; 0 would visit no leaf per pass, so a fold would never make progress and would sit in its "
                + "drain phase indefinitely rather than being disabled).");
        }
        if (options.MaxConcurrentShardConsolidations < 0)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxConcurrentShardConsolidations)} must be greater than or equal to 0 "
                + "(0 admits no online shard consolidation at all, which is the supported way to switch automated "
                + "shard healing off; a positive value caps how many folds a driver may run concurrently against "
                + "one tree).");
        }
        if (options.ShardHealingInterval <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.ShardHealingInterval)} must be greater than zero "
                + "(it is the cadence at which the healing orchestrator observes a tree's shape and admits at most "
                + "one consolidation; a non-positive interval could never schedule an observation, so it is rejected "
                + $"rather than treated as disabled - set {nameof(LatticeOptions.ShardHealingEnabled)} to false to "
                + "switch automatic over-split healing off).");
        }
        if (options.RangeDeleteWindowIdleTimeout < TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.RangeDeleteWindowIdleTimeout)} must be greater than or equal to zero "
                + "(zero opens no range-delete window, so each range delete writes markers of its own; a positive "
                + "value is how long a window outlives the last range delete that used it).");
        }
        if (options.ShardHealingCooldown < TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.ShardHealingCooldown)} must be greater than or equal to zero "
                + "(zero disables the post-split stand-off window, leaving only the skew dead band between the split "
                + "and consolidation triggers; a positive value is how long healing waits after observing a split "
                + "before consolidating the same tree).");
        }
        if (double.IsNaN(options.ShardHealingBackpressureOpsPerSecond)
            || options.ShardHealingBackpressureOpsPerSecond < 0)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.ShardHealingBackpressureOpsPerSecond)} must be a non-negative number "
                + "(0 disables backpressure so healing proceeds regardless of load; a positive value is the tree's "
                + "median shard rate in operations per second at or above which healing yields to foreground "
                + "traffic).");
        }
        if (options.MaxLeafBytes < 0)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxLeafBytes)} must be non-negative "
                + "(0 disables the byte bound so leaves split on key count alone; a positive value is the aggregate "
                + "live state size at which a leaf splits, keeping its snapshot small enough to capture in one "
                + "contiguous buffer).");
        }
        if (options.MaxLiveKeys is { } maxLiveKeys && maxLiveKeys < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxLiveKeys)} must be greater than or equal to 1 when set "
                + "(null leaves the live-key count unbounded; a positive value caps the number of live keys per tree, rejecting further writes with LatticeQuotaExceededException).");
        }
        if (options.MaxEstimatedBytes is { } maxEstimatedBytes && maxEstimatedBytes < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxEstimatedBytes)} must be greater than or equal to 1 when set "
                + "(null leaves estimated storage unbounded; a positive value caps the estimated retained bytes per tree, rejecting further writes with LatticeQuotaExceededException).");
        }
        if (options.MaxConcurrentBatchWritesPerShard is { } maxBatchWrites && maxBatchWrites < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxConcurrentBatchWritesPerShard)} must be greater than or equal to 1 when set "
                + "(null disables the limit; a positive value caps the batch writes one shard has open at a time, refusing further ones with LatticeSaturatedException).");
        }
        if (options.TxRegistryAdmissionBudgetBytes is { } txRegistryBudget && txRegistryBudget < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.TxRegistryAdmissionBudgetBytes)} must be greater than or equal to 1 when set "
                + "(null disables the transaction-registry row-size admission bound; a positive value refuses new atomic-write sagas with LatticeSaturatedException once the registry's estimated row size reaches it).");
        }
        if (options.TxRegistryShardCount < 1 || options.TxRegistryShardCount > LatticeOptions.MaxTxRegistryShardCount)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.TxRegistryShardCount)} must be between 1 and {LatticeOptions.MaxTxRegistryShardCount} "
                + "(1 keeps the single pre-sharding saga decision registry per tree; a larger value spreads saga decisions across that many registry shards).");
        }
        if (options.AdmissionAdvisoryLiveKeys is { } advisoryLiveKeys && advisoryLiveKeys < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.AdmissionAdvisoryLiveKeys)} must be greater than or equal to 1 when set "
                + "(null disables the live-key advisory dry-run signal; a positive value drives the over-advisory and would-reject metrics without rejecting any write).");
        }
        if (options.AdmissionAdvisoryBytes is { } advisoryBytes && advisoryBytes < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.AdmissionAdvisoryBytes)} must be greater than or equal to 1 when set "
                + "(null disables the byte advisory dry-run signal; a positive value drives the over-advisory and would-reject metrics without rejecting any write).");
        }
        if (options.MaxConcurrentWalUsageScansPerSilo < 1)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaxConcurrentWalUsageScansPerSilo)} must be greater than or equal to 1 "
                + "(it bounds how many retained-byte WAL usage scans one silo runs at once; a scan past the bound is refused, not queued).");
        }
        if (options.EstateStorageStallThreshold <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.EstateStorageStallThreshold)} must be positive "
                + "(a storage call at least this long counts as a stall on its storage target; "
                + $"set {nameof(LatticeOptions.EstateLoadSheddingEnabled)} to false to turn estate load shedding off).");
        }
        if (options.EstateLoadSheddingRecoveryWindow <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.EstateLoadSheddingRecoveryWindow)} must be positive "
                + "(a shedding storage target resumes only after this long with no tripped input; "
                + $"set {nameof(LatticeOptions.EstateLoadSheddingEnabled)} to false to turn estate load shedding off).");
        }
        if (options.EstateLoadSheddingMaxDeferral <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.EstateLoadSheddingMaxDeferral)} must be positive "
                + "(background estate work deferred this long runs anyway on its target's trickle token; "
                + $"set {nameof(LatticeOptions.EstateLoadSheddingEnabled)} to false to turn estate load shedding off).");
        }
        if (options.MaxLeafReplayEntries < 1)
            return ValidateOptionsResult.Fail($"{nameof(LatticeOptions.MaxLeafReplayEntries)} must be greater than or equal to 1.");
        if (options.MaterialiserCheckpointEntries < 1)
            return ValidateOptionsResult.Fail($"{nameof(LatticeOptions.MaterialiserCheckpointEntries)} must be greater than or equal to 1.");
        if (options.MaterialiserCheckpointInterval < TimeSpan.Zero
            && options.MaterialiserCheckpointInterval != Timeout.InfiniteTimeSpan)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.MaterialiserCheckpointInterval)} must be non-negative or {nameof(Timeout.InfiniteTimeSpan)}.");
        }
        if (options.LeafProjectionRetention <= TimeSpan.Zero
            && options.LeafProjectionRetention != Timeout.InfiniteTimeSpan)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.LeafProjectionRetention)} must be positive or {nameof(Timeout.InfiniteTimeSpan)}.");
        }
        // Null is the disarmed state and is the library default, so only a set
        // value is checked. A non-positive value is REJECTED rather than
        // quietly read as disarmed: TimeSpan.Zero would make every shed run
        // instantly older than its ceiling and force every report through,
        // disabling the issue #2014 back-pressure outright and re-saturating
        // the pin queue. Silently substituting "disarmed" for that would hide
        // the typo instead; failing names it.
        if (options.WalMaterialiserPinShedCeiling is { } pinShedCeiling
            && pinShedCeiling <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.WalMaterialiserPinShedCeiling)} must be positive, or null to disarm it "
                + "(a non-positive ceiling would force every pin report through and re-saturate the very queue the shedding protects).");
        }
        // Only an explicitly configured ceiling is validated. Left null the
        // option derives from the silo's response timeout, and the resolver
        // clamps that derivation itself, so there is nothing here to reject.
        if (options.MaxScanPageStallDuration is { } stallCeiling)
        {
            if (stallCeiling <= TimeSpan.Zero && stallCeiling != Timeout.InfiniteTimeSpan)
            {
                return ValidateOptionsResult.Fail(
                    $"{nameof(LatticeOptions.MaxScanPageStallDuration)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
                    + "(a non-positive ceiling would stall-fault every range scan before it read a single leaf).");
            }
            if (stallCeiling != Timeout.InfiniteTimeSpan
                && options.MaxScanPageDuration > TimeSpan.Zero
                && stallCeiling <= options.MaxScanPageDuration)
            {
                return ValidateOptionsResult.Fail(
                    $"{nameof(LatticeOptions.MaxScanPageStallDuration)} must be greater than {nameof(LatticeOptions.MaxScanPageDuration)} "
                    + "so a page fill can always return a partial page before the hard stall ceiling faults it.");
            }
        }
        if (!Enum.IsDefined(options.ProjectionRebuildPolicy))
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.ProjectionRebuildPolicy)} must be a defined {nameof(ProjectionRebuildPolicy)} value.");
        }
        if (options.LeafSnapshotMargin < 0.0 || options.LeafSnapshotMargin > 1.0
            || double.IsNaN(options.LeafSnapshotMargin))
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.LeafSnapshotMargin)} must be in the inclusive range [0.0, 1.0].");
        }
        if (options.LeafSnapshotReClassifyEveryNCheckpoints < 0)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints)} must be greater than or equal to 0 (0 disables the periodic re-classification).");
        }
        if (options.LeafSnapshotMaxCoverageLagSeconds < 0
            || options.LeafSnapshotMaxCoverageLagSeconds > LatticeOptions.MaxLeafSnapshotCoverageLagSeconds)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.LeafSnapshotMaxCoverageLagSeconds)} must be between 0 and {LatticeOptions.MaxLeafSnapshotCoverageLagSeconds} "
                + "(0 disables the coverage-lag bound). The bound exists to keep a read-held leaf's durable snapshot "
                + "coverage advancing so it cannot hold its tree's WAL trim floor; a lag longer than a day is not a "
                + "bound in any useful sense, and the ceiling also keeps the per-leaf first-tick jitter well inside "
                + "the range its arithmetic is defined over.");
        }
        if (options.LeafCheckpointStallCheckIntervalSeconds < 0
            || options.LeafCheckpointStallCheckIntervalSeconds > LatticeOptions.MaxLeafCheckpointStallCheckIntervalSeconds)
        {
            return ValidateOptionsResult.Fail(
                $"{nameof(LatticeOptions.LeafCheckpointStallCheckIntervalSeconds)} must be between 0 and {LatticeOptions.MaxLeafCheckpointStallCheckIntervalSeconds} "
                + "(0 checks for a frozen replay checkpoint only on the coverage-lag cadence).");
        }
if (options.WalMaxPendingBatches < 1)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalMaxPendingBatches)} must be greater than or equal to 1. "
        + "The in-memory backlog cap must permit at least one in-flight flush.");
}
if (options.WalAppendCoalescingInFlightThreshold < 0)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalAppendCoalescingInFlightThreshold)} must be greater than or equal to 0. "
        + "Use 0 to disable append coalescing; a positive value is the in-flight depth at which "
        + "the final-entry flush kick is suppressed so arrivals coalesce into the pending batch.");
}
if (options.MaxSnapshotReplayEntries < 1)
    return ValidateOptionsResult.Fail($"{nameof(LatticeOptions.MaxSnapshotReplayEntries)} must be greater than or equal to 1.");
if (options.WalPartitions < 1)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalPartitions)} must be greater than or equal to 1. "
        + "Set to 1 to retain the single-partition WAL shape (the default is 8); raise it to fan out WAL throughput across independent grains.");
}
if (options.SnapshotLeafIdleTtl <= TimeSpan.Zero
    && options.SnapshotLeafIdleTtl != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.SnapshotLeafIdleTtl)} must be positive or {nameof(Timeout.InfiniteTimeSpan)}.");
}
if (options.SnapshotBaselineTtl <= TimeSpan.Zero
    && options.SnapshotBaselineTtl != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.SnapshotBaselineTtl)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the leak-guard retention window for durably-persisted frozen snapshot baselines; infinite disables the backstop reminder).");
}
if (options.WalFlushTimeout <= TimeSpan.Zero
    && options.WalFlushTimeout != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalFlushTimeout)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the in-flight flush deadline that prevents a hung provider call from wedging the in-flight chain).");
}
if (options.ShardForwardTimeout <= TimeSpan.Zero
    && options.ShardForwardTimeout != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.ShardForwardTimeout)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the outbound shard-forward deadline that prevents a parked forward during reshard swap from wedging the write pipeline).");
}
if (options.BulkAppendCatchUpBudget <= TimeSpan.Zero
    && options.BulkAppendCatchUpBudget != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.BulkAppendCatchUpBudget)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the bound on a bulk append's rightmost-leaf catch-up drive that keeps the shard root responsive).");
}
if (options.ActivationReadyTimeout <= TimeSpan.Zero
    && options.ActivationReadyTimeout != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.ActivationReadyTimeout)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the shard-root activation-readiness seed deadline that prevents a parked first-activation RPC from wedging the write pipeline).");
}
if (options.EmptyTreeProbeBudget <= TimeSpan.Zero
    && options.EmptyTreeProbeBudget != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.EmptyTreeProbeBudget)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the reshard-initiation emptiness-probe ceiling that stops a strongly-consistent count from timing the reshard out under concurrent split churn).");
}
if (options.DigestPublishTimeout <= TimeSpan.Zero
    && options.DigestPublishTimeout != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.DigestPublishTimeout)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the internal-node digest publish deadline that prevents a parked upward publish from pinning the split gate).");
}
if (options.WalAppendDispatchTimeout <= TimeSpan.Zero
    && options.WalAppendDispatchTimeout != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalAppendDispatchTimeout)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the writer-side cross-grain dispatch deadline that prevents a wedged WAL shard from holding every caller's dispatch parked until the Orleans response timeout).");
}
if (options.WalFlushPreflightTimeout <= TimeSpan.Zero
    && options.WalFlushPreflightTimeout != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalFlushPreflightTimeout)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the per-shard flush preflight deadline that prevents a parked scheduler yield from pinning an in-flight slot with no deadline armed).");
}
if (options.WalDrainBudget <= TimeSpan.Zero
    && options.WalDrainBudget != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalDrainBudget)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the per-shard deactivation drain budget that prevents a wedged provider call from holding host shutdown indefinitely).");
}
if (options.WalSaturationSampleInterval <= TimeSpan.Zero
    && options.WalSaturationSampleInterval != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationSampleInterval)} must be positive or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the saturation sampler cadence; infinite disables the sampler entirely and pins every tree's signal to Healthy).");
}
// Note the missing InfiniteTimeSpan escape hatch, which every sibling branch
// above carries. It is absent deliberately (issue #3065): for those options the
// infinite value restores an earlier behaviour that was merely unbounded, while
// here it would restore the defect this budget exists to close - a starvation
// drive holding a replay permit for the life of the process. There is no
// supported way to switch the ceiling off, so infinite falls through to the
// non-positive rejection below along with zero and every negative.
if (options.StarvationDriveBudget <= TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.StarvationDriveBudget)} must be positive, and unlike the sibling WAL budgets it does not accept "
        + $"{nameof(Timeout.InfiniteTimeSpan)} "
        + "(the ceiling on how long one WAL GC starvation drive may hold a replay permit; an infinite or non-positive value either "
        + "restores the unbounded drive that wedges the per-silo replay gate or abandons every drive instantly).");
}
// Issue #6447: an unbounded wait restores the per-leaf replay-barrier wedge,
// so infinite is rejected along with zero and every negative.
if (options.LeafReplayBarrierWaitBudget <= TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.LeafReplayBarrierWaitBudget)} must be positive and does not accept "
        + $"{nameof(Timeout.InfiniteTimeSpan)} "
        + "(the ceiling on how long one leaf data operation waits for its WAL replay; an unbounded wait lets a parked replay "
        + "wedge every request to the leaf for the life of its activation).");
}
if (options.WalSaturationThrottledRatio < 0.0 || options.WalSaturationThrottledRatio > 1.0
    || double.IsNaN(options.WalSaturationThrottledRatio))
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationThrottledRatio)} must be in the inclusive range [0.0, 1.0].");
}
if (options.WalSaturationDispatchTimeoutThreshold < 1)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationDispatchTimeoutThreshold)} must be greater than or equal to 1.");
}
if (options.WalSaturationProviderFailureRateThreshold < 0)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationProviderFailureRateThreshold)} must be greater than or equal to 0 "
        + "(zero disables the provider-failure-rate trigger entirely; a positive value sets the per-sample-window failure count that raises a tree to Saturated regardless of admission depth).");
}
if (options.WalSaturationRecoveryWindow < TimeSpan.Zero
    && options.WalSaturationRecoveryWindow != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationRecoveryWindow)} must be non-negative or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the recovery window holds a tree at Throttled after the most-recent Saturated observation; zero disables the window entirely, infinite holds Throttled forever after the first Saturated observation).");
}
if (options.WalSaturationRecoveryReleaseBatch < 0)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationRecoveryReleaseBatch)} must be greater than or equal to 0 "
        + "(the maximum number of parked WAL admission-gate callers one sampler tick releases when a partition reads Healthy; zero releases every parked caller at once, which lets a recovered partition be immediately re-saturated by the herd it just admitted).");
}
if (options.WalSaturationFlushLatencyThreshold is { } flushLatencyThreshold
    && flushLatencyThreshold <= TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationFlushLatencyThreshold)} must be positive when set "
        + "(null disables the flush-latency classifier input entirely; a positive value sets the per-flush "
        + "wal.append.provider.duration above which the per-(tree, shard) trip counter is incremented).");
}
if (options.WalSaturationFlushLatencySampleWindows < 1)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationFlushLatencySampleWindows)} must be greater than or equal to 1 "
        + "(the number of consecutive sampler ticks the per-tree flush-latency trip delta must be non-zero "
        + "before the classifier escalates to Saturated via the flush-latency branch).");
}
if (options.WalSaturationMaterialiserLagThreshold is { } materialiserLagThreshold
    && materialiserLagThreshold <= TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationMaterialiserLagThreshold)} must be positive when set "
        + "(null disables the materialiser drain-lag classifier input entirely; a positive value sets the "
        + "materialiser drain lag - WAL head wall-clock minus the slowest fresh consumer cursor in the in-memory "
        + "WAL cursor registry, across leaf materialisers and tree-wide tailers - above "
        + "which the per-tree standing lag level counts as over-threshold for the consecutive-window classifier).");
}
if (options.WalSaturationMaterialiserLagSampleWindows < 1)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationMaterialiserLagSampleWindows)} must be greater than or equal to 1 "
        + "(the number of consecutive saturation-sampler windows the tree's drain-lag level must exceed the threshold "
        + "before the classifier holds the tree at Throttled via the drain-lag branch).");
}
if (options.WalDrainLagHolderLogInterval is { } holderLogInterval
    && holderLogInterval <= TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalDrainLagHolderLogInterval)} must be positive when set "
        + "(null keeps edge-only drain-lag holder warnings).");
}
if (options.WalDrainLagConsumerFreshness < TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalDrainLagConsumerFreshness)} must be non-negative "
        + "(zero disables the lag-plane freshness exclusion; a positive value excludes cold consumer reports from "
        + "the saturation classifier without changing the WAL GC trim floor).");
}
if (options.WalSaturationMaterialiserPinLatencyThreshold is { } materialiserPinLatencyThreshold
    && materialiserPinLatencyThreshold <= TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationMaterialiserPinLatencyThreshold)} must be positive when set "
        + "(null disables the durable materialiser-pin latency classifier input entirely; a positive value sets the "
        + "caller-observed durable pin write duration above which the per-(tree, shard) trip counter is incremented).");
}
if (options.WalSaturationMaterialiserPinLatencySampleWindows < 1)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalSaturationMaterialiserPinLatencySampleWindows)} must be greater than or equal to 1 "
        + "(the number of consecutive saturation-sampler windows the tree's durable pin latency trip delta must be "
        + "non-zero before the classifier holds the tree at Throttled via the pin-latency branch).");
}
if (options.WalMaterialiserPinBuckets < 1)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalMaterialiserPinBuckets)} must be greater than or equal to 1 "
        + "(one persists the whole shard to the single legacy wal-materialiser-pins slot; a higher value splits it "
        + "across that many independently-written durable slots so a pin advance rewrites only its own bucket).");
}
if (options.WalReplayPageRingBytes < LatticeOptions.AutoWalReplayPageRingBytes)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalReplayPageRingBytes)} must be greater than or equal to -1 "
        + "(-1, the default, charges the shared replay page cache to the resident working-set budget; "
        + "zero disables it; a positive value caps it).");
}
if (options.WalMaterialiserMaxConcurrentReplays < LatticeOptions.AutoWalMaterialiserMaxConcurrentReplays)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalMaterialiserMaxConcurrentReplays)} must be greater than or equal to -1 "
        + "(-1, the default, resolves the per-silo concurrent-leaf-replay ceiling to 32 when the registered "
        + "WAL storage provider is remote and otherwise like zero; zero resolves it to the lesser of "
        + "Environment.ProcessorCount and the enforced container CPU grant; a positive "
        + "value pins it explicitly).");
}
if (options.WalReplayPermitQueueDepthPerPermit < 0)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalReplayPermitQueueDepthPerPermit)} must be greater than or equal to 0 "
        + "(zero admits an unbounded replay-permit queue, the historical shape; a positive value bounds "
        + "the admitted waiters at that many per resolved permit).");
}
if (options.WalReplayPermitMaxQueueWait < TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalReplayPermitMaxQueueWait)} must be greater than or equal to "
        + "TimeSpan.Zero (zero disables the demand-side half of replay-permit admission, restoring the "
        + "pure depth bound; a positive value refuses admission only once the queue is both over depth "
        + "and failing to drain within that wait).");
}
if (options.WalReplayMaxRecordsPerTurn < 0)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalReplayMaxRecordsPerTurn)} must be greater than or equal to 0 "
        + "(zero disables the cooperative activation-replay yield; a positive value bounds the number of WAL "
        + "records applied per scheduler turn before the replay yields).");
}
if (options.WalReplaySliceBudget < 1)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalReplaySliceBudget)} must be greater than or equal to 1 "
        + "(the number of WAL entries one activation-time replay requests per commit-log slice read, and the "
        + "width it widens back towards after a memory-pressure narrowing; a single entry is the narrowest "
        + "legal read, so zero would request nothing and the replay could never advance).");
}
if (options.WalAdmissionSaturationWaitBudget < TimeSpan.Zero
    && options.WalAdmissionSaturationWaitBudget != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalAdmissionSaturationWaitBudget)} must be non-negative or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the admission-gate budget the WAL writer waits on WaitForHealthyAsync under Saturated before refusing the dispatch with LatticeSaturatedException; zero disables the gate, infinite waits forever for recovery).");
}
if (options.WalAdmissionSaturationCallBudget < TimeSpan.Zero
    && options.WalAdmissionSaturationCallBudget != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalAdmissionSaturationCallBudget)} must be non-negative or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(the total time one top-level call may spend waiting at the WAL admission saturation gate across every append and retry layer; "
        + "15 seconds is the default and infinite leaves only the per-append WalAdmissionSaturationWaitBudget in force, while zero refuses at the gate without waiting).");
}
if (options.SetManyFanOutBudget <= TimeSpan.Zero
    && options.SetManyFanOutBudget != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.SetManyFanOutBudget)} must be greater than zero or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(how long a batch write's per-shard fan-out may run before it is refused with LatticeSaturatedException; "
        + "30 seconds is the default and infinite awaits the slowest branch however long it takes, while zero would refuse every "
        + "fan-out immediately and is never a useful configuration).");
}
if (options.SetManyEnvelopeBudget <= TimeSpan.Zero
    && options.SetManyEnvelopeBudget != Timeout.InfiniteTimeSpan)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.SetManyEnvelopeBudget)} must be greater than zero or {nameof(Timeout.InfiniteTimeSpan)} "
        + "(how long a whole batch write may run - gate, route, bucket and fan-out together - before it is refused with "
        + "LatticeSaturatedException; infinite is the default and leaves the envelope unbounded, while zero would refuse "
        + "every batch write immediately and is never a useful configuration).");
}

if (options.ReplicationClockFloorLag < TimeSpan.FromSeconds(1)
    || options.ReplicationClockFloorLag > TimeSpan.FromDays(1))
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.ReplicationClockFloorLag)} must be between one second and one day "
        + "(how far a replicated tree's WAL clock floor trails the wall clock; it bounds how long an idempotency key stays usable).");
}
if (options.WalThrottledAdmissionPace < TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.WalThrottledAdmissionPace)} must be non-negative "
        + "(the per-append local-path pacing delay the WAL writer applies while the tree is Throttled; zero disables local pacing).");
}
if (options.DefaultLockLeaseDuration <= TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.DefaultLockLeaseDuration)} must be greater than zero "
        + "(it is the lease a distributed-lock acquire falls back to when the caller names no duration; a non-positive "
        + "default is granted verbatim as a lease that has already expired at the instant it is issued, so the holder is "
        + "reclaimed immediately and a second caller can be granted the same lock while the first still believes it holds it).");
}
if (options.MaxLockLeaseDuration <= TimeSpan.Zero)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.MaxLockLeaseDuration)} must be greater than zero "
        + "(it is the ceiling every requested lock lease is capped at; a non-positive ceiling silently disables the cap "
        + "altogether rather than disabling leasing, so a caller-supplied lease is honoured unbounded and can overflow the "
        + "absolute expiry tick into the past - which reads as an instantly-expired lease and breaks mutual exclusion).");
}
if (options.MaxLockLeaseDuration < options.DefaultLockLeaseDuration)
{
    return ValidateOptionsResult.Fail(
        $"{nameof(LatticeOptions.MaxLockLeaseDuration)} must be greater than or equal to "
        + $"{nameof(LatticeOptions.DefaultLockLeaseDuration)} "
        + "(the ceiling is applied to the fallback lease as well, so a smaller ceiling would silently shorten every "
        + "default-duration lease below the configured default).");
}
foreach (var (field, value) in TimerArmedDurations(options))
{
    if (value != Timeout.InfiniteTimeSpan && value > MaxTimerDuration)
    {
        return ValidateOptionsResult.Fail(
            $"{field} must be at most {MaxTimerDuration} (the longest wait a timer accepts; a longer finite value "
            + "passes every other check and then throws ArgumentOutOfRangeException each time it is armed).");
    }
}
return ValidateOptionsResult.Success;
    }

    /// <summary>
    /// The longest wait a timer-backed primitive accepts: <c>0xFFFFFFFE</c>
    /// milliseconds, about 49.7 days. <see cref="CancellationTokenSource(TimeSpan)"/>,
    /// <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/>,
    /// <see cref="Task.Delay(TimeSpan)"/> and <see cref="Task.WaitAsync(TimeSpan)"/>
    /// throw <see cref="ArgumentOutOfRangeException"/> above it, and
    /// <see cref="SemaphoreSlim.WaitAsync(TimeSpan, CancellationToken)"/> faults once
    /// it has to wait.
    /// </summary>
    internal static readonly TimeSpan MaxTimerDuration = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    /// <summary>
    /// Every duration option the runtime arms as a timer-backed wait or as a
    /// grain-timer period. The checks above admit any positive value (or
    /// <see cref="Timeout.InfiniteTimeSpan"/>), so without this a value such as
    /// <see cref="TimeSpan.MaxValue"/> - the common spelling of "no timeout" -
    /// passed validation and then failed every WAL flush, append, forward or
    /// publish that armed it. A grain timer rejects the same range, so an
    /// over-long hot-shard sampling or shard-healing interval threw each time the
    /// monitor armed its timer, and the tree was never sampled or healed; an
    /// over-long compaction tick threw each time a compaction pass armed its timer,
    /// so tombstones were never reclaimed; and an over-long storage-usage roll-up
    /// budget threw from <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/>
    /// on every cluster-wide storage-usage read.
    /// <see cref="Timeout.InfiniteTimeSpan"/> is skipped by the caller; the options
    /// that accept it bypass the timer for it.
    /// </summary>
    private static (string Field, TimeSpan Value)[] TimerArmedDurations(LatticeOptions options) =>
    [
        (nameof(LatticeOptions.WalFlushTimeout), options.WalFlushTimeout),
        (nameof(LatticeOptions.WalFlushPreflightTimeout), options.WalFlushPreflightTimeout),
        (nameof(LatticeOptions.WalDrainBudget), options.WalDrainBudget),
        (nameof(LatticeOptions.WalAppendDispatchTimeout), options.WalAppendDispatchTimeout),
        (nameof(LatticeOptions.ShardForwardTimeout), options.ShardForwardTimeout),
        (nameof(LatticeOptions.BulkAppendCatchUpBudget), options.BulkAppendCatchUpBudget),
        (nameof(LatticeOptions.ActivationReadyTimeout), options.ActivationReadyTimeout),
        (nameof(LatticeOptions.DigestPublishTimeout), options.DigestPublishTimeout),
        (nameof(LatticeOptions.EmptyTreeProbeBudget), options.EmptyTreeProbeBudget),
        (nameof(LatticeOptions.StarvationDriveBudget), options.StarvationDriveBudget),
        (nameof(LatticeOptions.LeafReplayBarrierWaitBudget), options.LeafReplayBarrierWaitBudget),
        (nameof(LatticeOptions.SetManyFanOutBudget), options.SetManyFanOutBudget),
        (nameof(LatticeOptions.SetManyEnvelopeBudget), options.SetManyEnvelopeBudget),
        (nameof(LatticeOptions.WalSaturationSampleInterval), options.WalSaturationSampleInterval),
        (nameof(LatticeOptions.WalAdmissionSaturationWaitBudget), options.WalAdmissionSaturationWaitBudget),
        (nameof(LatticeOptions.WalAdmissionSaturationCallBudget), options.WalAdmissionSaturationCallBudget),
        (nameof(LatticeOptions.WalThrottledAdmissionPace), options.WalThrottledAdmissionPace),
        (nameof(LatticeOptions.MaxScanPageStallDuration), options.MaxScanPageStallDuration ?? Timeout.InfiniteTimeSpan),
        (nameof(LatticeOptions.HotShardSampleInterval), options.HotShardSampleInterval),
        (nameof(LatticeOptions.ShardHealingInterval), options.ShardHealingInterval),
        (nameof(LatticeOptions.CompactionShardTickInterval), options.CompactionShardTickInterval),
        (nameof(LatticeOptions.StorageUsageRollupBudget), options.StorageUsageRollupBudget),
    ];
}
