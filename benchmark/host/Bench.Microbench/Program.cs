using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Filters;
using BenchmarkDotNet.Running;
using Orleans.Lattice.Benchmark.Microbench;

// CLI:  --results <path>   write the harness-shaped results.json here
//       --filter  <glob>   pass-through to BDN's --filter (multiple comma-separated globs)
//       --baseline <path>  optional baseline results.json for regression-gate comparison
//                          (defaults to baseline-v3.4.0.json next to the assembly when
//                          BENCH_REGRESSION_GATE_ENABLED=true)
//       --tolerance <pct>  regression tolerance band in percent (default: 10)
//
// Env-var fallbacks (so benchmark.ps1 doesn't have to assemble a CLI):
//   BENCH_RESULTS_PATH         → --results
//   BENCH_MICROBENCH_WORKLOADS → --filter (comma list of method names; '*' wildcards apply)
//   BENCH_BASELINE_PATH        → --baseline
//   BENCH_REGRESSION_TOLERANCE → --tolerance
//   BENCH_REGRESSION_GATE_ENABLED=true enables the gate even when no --baseline is set
//                                       (resolves to the bundled baseline-v3.4.0.json)

string? resultsPath = null;
string? filterRaw = null;
string? baselinePath = null;
string? toleranceRaw = null;

for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--results":
        case "-r":
            resultsPath = args[++i];
            break;
        case "--filter":
        case "-f":
            filterRaw = args[++i];
            break;
        case "--baseline":
            baselinePath = args[++i];
            break;
        case "--tolerance":
            toleranceRaw = args[++i];
            break;
        default:
            // Unknown args are ignored by this harness; add explicit parsing here
            // before using a new option.
            break;
    }
}

resultsPath ??= Environment.GetEnvironmentVariable("BENCH_RESULTS_PATH");
if (string.IsNullOrWhiteSpace(resultsPath))
{
    var runId = DateTime.UtcNow.ToString("yyyy-MM-ddTHH-mm-ssZ");
    // Default fallback: write into the canonical benchmark/.run/microbench
    // tree that benchmark.ps1 (and .gitignore) both target. Resolved
    // relative to the benchmark project root (walking up from the
    // executing assembly) rather than the current working directory, so
    // ad-hoc `dotnet run --project ...` invocations from the repo root
    // don't drop a sibling `.run/` directory outside the gitignored area.
    var projectRoot = LocateBenchmarkRoot()
        ?? Path.GetFullPath("benchmark");
    resultsPath = Path.Combine(projectRoot, ".run", "microbench", runId, "results.json");
}
resultsPath = Path.GetFullPath(resultsPath);

filterRaw ??= Environment.GetEnvironmentVariable("BENCH_MICROBENCH_WORKLOADS");

Console.WriteLine($"[microbench] results -> {resultsPath}");
if (!string.IsNullOrWhiteSpace(filterRaw))
{
    Console.WriteLine($"[microbench] filter  -> {filterRaw}");
}

var config = (IConfig)new HarnessConfig(resultsPath);

// The readfusion suite models WAL activation, resume and structure read dispatch.
// The terminalcalls suite isolates chain reuse, clock fusion and no-writer clock elision.
// The settlementcalls suite models conditional registry fallback dispatch at three callers.
// The settlementfusion suite models activation, cleanup batches and local prepare probes.
// The adminstatus suite models the tree-admin resize, reshard and view status elisions.
// Also recognised: adminsampling models view sample fusion, scalar lookup and tree-stat overlap.
// The catalogsampling suite models fresh page lookup batches, settled sample waves and participant existence.
// The bootstrapcalls suite models capture, foreign scan and per-leaf saga discard fusion.
// The maintenanceelisions suite selects the reshard, consolidation and options
// lanes of autonomicprobes.
// The coordinatorcleanup suite selects shadow cleanup, bootstrap registration
// and source-confirmation head sampling from reseedsampling.
// Opt-in alternate suite: the producer-side commit-observer microbench
// (ReplicationCommitObserverBenchmarks) runs only when explicitly selected
// via BENCH_MICROBENCH_SUITE=observer (or --suite observer). The default
// path is unchanged so CI / the trend dashboard keep running the main
// LatticeMicroBenchmarks suite.
//
// Recognised suites: observer, leafgetmany, leafrangeread, leafrangedelete, authdecision, hotpath, hashalloc, identitydigestalloc, repocontexthashstaging, pooledreturntrims, rowcodec, ordedup, replayadmission, replayownership, mergefold, catalog, fanout, crosstree, alloctrims, viewdrain, aggiter, viewmaint, queryproj, readpathtrims, readpathpresize, draintrims, fusiontrims, slotfolds, reshardfolds, batchfolds, slotgroupfolds, fanoutslots, replicationtrims, replicationapplytrims, authcompiletrims, tenancycompiletrims, ingestapplytrims, crdtcoalescetrims, crdtrunfolds, coalescedefertrims, grainindexquerytrims, grainindexplanfolds, applymergefanout, terminalpendingtrim, statetrims, stateorder, applygatetrims, alloctrio, crdtreadtrio, dataapicrdtreads, crdtprovenancedecode, historyreadtrims, ormapfilterhoisttrims, crdtcoveragecollapse, crdtdotscantrims, leafdigestscantrims, leafboundhoistdotspan, ormapdotspantranscode, tagrowtrims, tagindexbatching, decisionstamp, viewrebuildfanout, bulkloadfanout, fanoutcollapse, roundtripwaves, partitionwaves, batchhoisttrims, condsetmanyadmission, detachedtransfer, blockedcensus, partitionfloorsampling, sharetouch, orphanedsurvey, rowtranscodecopytrims, ormapkeyorderfoldbox, leafsnapshotframetrims, aggfold, aggsplice, aggfused, aggblock, aggshardgather, tenantgatesnapshot, aggkey, aggfoldwrite, vvpresize, digestappendfolds, sortcomparertrims, walbatchbuffertrims, setkeytrims, crdtapplyprobetrims, crdtapplywalktrims, crdtdeltauniontrims, crdtdecodewalktrims, scratchkeywindowtrims, gsetdecodetrims, tagwritetrims, crdtmergelivenesstrims, crdtlivenessgatetrims, walclockfloor, replayscanloop, registryprojection, registryoptions, registrymaintenance, registrypairs, registryhops, leafchainwalk, cursorseedfanout, autonomicprobes, walpolling, viewdrainheads, internalnodefusion, adminstatus, viewreadwaves, digestprobewaves, tagindexflagbatching, catalogsampling, adminsampling, bootstrapcalls, settlementcalls, settlementfusion, terminalcalls, readfusion, pointtopology, leafcount, ownershipbarriers, decommissionmerkle, maintenancecalls, replaymaintenance, reseedsampling, coordinatorcleanup, leafbinding, parentstructure, internalnodebinding, frontierprobes, frontierwaves, leafmaintenance, leafsummary, snapshotcontrol, maintenanceoptions, coveragestall, domainfaultcatch, reportrouting, migrationcontrol, shardcontrol, coordinatorreads, diagnosticregistry, maintenanceelisions, provisioningheads, tagindexcallelision, viewwritebatching, controlpathelisions, reservationelisions, recordedstatusbatching, preparedstatusbatching, zstdpool
var suite = Environment.GetEnvironmentVariable("BENCH_MICROBENCH_SUITE");
for (var i = 0; i < args.Length - 1; i++)
{
    if (args[i] == "--suite") { suite = args[i + 1]; break; }
}

// Page/participant paths remain opt-in, keeping the existing adminsampling suite unchanged.
if (string.Equals(suite, "catalogsampling", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is AdminSamplingBenchmarks.Site.PageLookup
            or AdminSamplingBenchmarks.Site.SampleWave
            or AdminSamplingBenchmarks.Site.ParticipantPresence));
    var catalogSamplingSummary = BenchmarkRunner.Run<AdminSamplingBenchmarks>(config);
    return catalogSamplingSummary.HasCriticalValidationErrors || catalogSamplingSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "adminsampling", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is AdminSamplingBenchmarks.Site.ViewSample
            or AdminSamplingBenchmarks.Site.RuntimeLookup
            or AdminSamplingBenchmarks.Site.TreeStats));
    var samplingSummary = BenchmarkRunner.Run<AdminSamplingBenchmarks>(config);
    return samplingSummary.HasCriticalValidationErrors || samplingSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "adminstatus", StringComparison.OrdinalIgnoreCase))
{
    var adminStatusSummary = BenchmarkRunner.Run<AdminStatusElisionBenchmarks>(config);
    return adminStatusSummary.HasCriticalValidationErrors || adminStatusSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "bootstrapcalls", StringComparison.OrdinalIgnoreCase))
{
    var bootstrapSummary = BenchmarkRunner.Run<BootstrapCallReductionBenchmarks>(config);
    return bootstrapSummary.HasCriticalValidationErrors || bootstrapSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "settlementcalls", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is SettlementCallBenchmarks.Site.ReplicatedPrepare
            or SettlementCallBenchmarks.Site.MigrationPrecheck
            or SettlementCallBenchmarks.Site.ForwardedPrepare));
    var settlementSummary = BenchmarkRunner.Run<SettlementCallBenchmarks>(config);
    return settlementSummary.HasCriticalValidationErrors || settlementSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "settlementfusion", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is SettlementCallBenchmarks.Site.SelfTerminalise
            or SettlementCallBenchmarks.Site.MigrationCleanup
            or SettlementCallBenchmarks.Site.ForwardedForgetting));
    var settlementSummary = BenchmarkRunner.Run<SettlementCallBenchmarks>(config);
    return settlementSummary.HasCriticalValidationErrors || settlementSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "terminalcalls", StringComparison.OrdinalIgnoreCase))
{
    var terminalSummary = BenchmarkRunner.Run<TerminalCallReductionBenchmarks>(config);
    return terminalSummary.HasCriticalValidationErrors || terminalSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "readfusion", StringComparison.OrdinalIgnoreCase))
{
    var readSummary = BenchmarkRunner.Run<ReadFusionCallBenchmarks>(config);
    return readSummary.HasCriticalValidationErrors || readSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "pointtopology", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is ReadFusionCallBenchmarks.Site.PointWarmup
            or ReadFusionCallBenchmarks.Site.SubtreeFanOut));
    var pointTopologySummary = BenchmarkRunner.Run<ReadFusionCallBenchmarks>(config);
    return pointTopologySummary.HasCriticalValidationErrors || pointTopologySummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "leafcount", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Descriptor.WorkloadMethod.Name is nameof(LeafRangeReadBenchmarks.GetKeyCountAsync)
            or nameof(LeafRangeReadBenchmarks.CountAsync)));
    var leafCountSummary = BenchmarkRunner.Run<LeafRangeReadBenchmarks>(config);
    return leafCountSummary.HasCriticalValidationErrors || leafCountSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "ownershipbarriers", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is ReadFusionCallBenchmarks.Site.AppOwnership
            or ReadFusionCallBenchmarks.Site.BarrierIndex
            or ReadFusionCallBenchmarks.Site.BarrierAbandon));
    var ownershipSummary = BenchmarkRunner.Run<ReadFusionCallBenchmarks>(config);
    return ownershipSummary.HasCriticalValidationErrors || ownershipSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "decommissionmerkle", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is ReadFusionCallBenchmarks.Site.PeerDecommission
            or ReadFusionCallBenchmarks.Site.MerkleNode
            or ReadFusionCallBenchmarks.Site.DecommissionVerdicts));
    if (!string.IsNullOrWhiteSpace(filterRaw))
    {
        config = config.AddFilter(new GlobFilter(filterRaw
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(name => $"*{name}*").ToArray()));
    }
    var decommissionSummary = BenchmarkRunner.Run<ReadFusionCallBenchmarks>(config);
    return decommissionSummary.HasCriticalValidationErrors || decommissionSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "maintenancecalls", StringComparison.OrdinalIgnoreCase))
{
    var maintenanceCalls = BenchmarkRunner.Run<MaintenanceCallReductionBenchmarks>(config);
    return maintenanceCalls.HasCriticalValidationErrors || maintenanceCalls.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "replaymaintenance", StringComparison.OrdinalIgnoreCase))
{
    var replaySummary = BenchmarkRunner.Run<ReplayMaintenanceBenchmarks>(config);
    return replaySummary.HasCriticalValidationErrors || replaySummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "reseedsampling", StringComparison.OrdinalIgnoreCase))
{
    var samplingSummary = BenchmarkRunner.Run<ReseedSamplingBenchmarks>(config);
    return samplingSummary.HasCriticalValidationErrors || samplingSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "coordinatorcleanup", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is ReseedSamplingBenchmarks.Site.ShadowCleanup
            or ReseedSamplingBenchmarks.Site.BootstrapRegistration
            or ReseedSamplingBenchmarks.Site.ConfirmationHeads));
    var cleanupSummary = BenchmarkRunner.Run<ReseedSamplingBenchmarks>(config);
    return cleanupSummary.HasCriticalValidationErrors || cleanupSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "leafbinding", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is LeafMaintenanceCallBenchmarks.Site.RootBinding
            or LeafMaintenanceCallBenchmarks.Site.SingleCrdtRepair
            or LeafMaintenanceCallBenchmarks.Site.BatchCrdtRepair));
    var bindingSummary = BenchmarkRunner.Run<LeafMaintenanceCallBenchmarks>(config);
    return bindingSummary.HasCriticalValidationErrors || bindingSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "parentstructure", StringComparison.OrdinalIgnoreCase))
{
    if (!string.IsNullOrWhiteSpace(filterRaw))
        config = config.AddFilter(new GlobFilter(filterRaw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)));
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is InternalNodeCallFusionBenchmarks.Site.LeafParentSeed
            or InternalNodeCallFusionBenchmarks.Site.InternalParentSeed
            or InternalNodeCallFusionBenchmarks.Site.OwnedTopology));
    var parentSummary = BenchmarkRunner.Run<InternalNodeCallFusionBenchmarks>(config);
    return parentSummary.HasCriticalValidationErrors || parentSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "internalnodebinding", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is InternalNodeCallFusionBenchmarks.Site.RootConstruction
            or InternalNodeCallFusionBenchmarks.Site.BulkConstruction
            or InternalNodeCallFusionBenchmarks.Site.SiblingConstruction));
    var bindingSummary = BenchmarkRunner.Run<InternalNodeCallFusionBenchmarks>(config);
    return bindingSummary.HasCriticalValidationErrors || bindingSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "internalnodefusion", StringComparison.OrdinalIgnoreCase))
{
    var fusionSummary = BenchmarkRunner.Run<InternalNodeCallFusionBenchmarks>(config);
    return fusionSummary.HasCriticalValidationErrors || fusionSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "walpolling", StringComparison.OrdinalIgnoreCase))
{
    var pollingSummary = BenchmarkRunner.Run<WalPollingCallBenchmarks>(config);
    return pollingSummary.HasCriticalValidationErrors || pollingSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "viewwritebatching", StringComparison.OrdinalIgnoreCase))
{
    var viewWriteBatchingSummary = BenchmarkRunner.Run<ViewWriteBatchingBenchmarks>(config);
    return viewWriteBatchingSummary.HasCriticalValidationErrors || viewWriteBatchingSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "viewdrainheads", StringComparison.OrdinalIgnoreCase))
{
    var drainHeadSummary = BenchmarkRunner.Run<ViewDrainHeadProbeBenchmarks>(config);
    return drainHeadSummary.HasCriticalValidationErrors || drainHeadSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "frontierprobes", StringComparison.OrdinalIgnoreCase))
{
    var probeSummary = BenchmarkRunner.Run<CausalFrontierProbeBenchmarks>(config);
    return probeSummary.HasCriticalValidationErrors || probeSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "frontierwaves", StringComparison.OrdinalIgnoreCase))
{
    var frontierSummary = BenchmarkRunner.Run<FrontierOriginWaveBenchmarks>(config);
    return frontierSummary.HasCriticalValidationErrors || frontierSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "leafmaintenance", StringComparison.OrdinalIgnoreCase))
{
    var maintenanceSummary = BenchmarkRunner.Run<LeafMaintenanceCallBenchmarks>(config);
    return maintenanceSummary.HasCriticalValidationErrors || maintenanceSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "leafsummary", StringComparison.OrdinalIgnoreCase))
{
    var leafSummary = BenchmarkRunner.Run<LeafSummaryWalkBenchmarks>(config);
    return leafSummary.HasCriticalValidationErrors || leafSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "snapshotcontrol", StringComparison.OrdinalIgnoreCase))
{
    var snapshotSummary = BenchmarkRunner.Run<SnapshotControlPlaneBenchmarks>(config);
    return snapshotSummary.HasCriticalValidationErrors || snapshotSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "maintenanceoptions", StringComparison.OrdinalIgnoreCase))
{
    var maintenanceSummary = BenchmarkRunner.Run<MaintenanceOptionsElisionBenchmarks>(config);
    return maintenanceSummary.HasCriticalValidationErrors || maintenanceSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "coveragestall", StringComparison.OrdinalIgnoreCase))
{
    var stallSummary = BenchmarkRunner.Run<CoverageStallTimerBenchmarks>(config);
    return stallSummary.HasCriticalValidationErrors || stallSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "domainfaultcatch", StringComparison.OrdinalIgnoreCase))
{
    var catchSummary = BenchmarkRunner.Run<DomainFaultCatchBenchmarks>(config);
    return catchSummary.HasCriticalValidationErrors || catchSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "walclockfloor", StringComparison.OrdinalIgnoreCase))
{
    var floorSummary = BenchmarkRunner.Run<WalClockFloorHotPathBenchmarks>(config);
    return floorSummary.HasCriticalValidationErrors || floorSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "leafgetmany", StringComparison.OrdinalIgnoreCase))
{
    var leafSummary = BenchmarkRunner.Run<LeafGetManyBenchmarks>(config);
    return leafSummary.HasCriticalValidationErrors || leafSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "leafrangeread", StringComparison.OrdinalIgnoreCase))
{
    var rangeSummary = BenchmarkRunner.Run<LeafRangeReadBenchmarks>(config);
    return rangeSummary.HasCriticalValidationErrors || rangeSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "leafrangedelete", StringComparison.OrdinalIgnoreCase))
{
    var rangeSummary = BenchmarkRunner.Run<LeafRangeDeleteBenchmarks>(config);
    return rangeSummary.HasCriticalValidationErrors || rangeSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "detachedtransfer", StringComparison.OrdinalIgnoreCase))
{
    var transferSummary = BenchmarkRunner.Run<DetachedLeafTransferBenchmarks>(config);
    return transferSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "blockedcensus", StringComparison.OrdinalIgnoreCase))
{
    var censusSummary = BenchmarkRunner.Run<WalGcBlockedCensusBenchmarks>(config);
    return censusSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "reportrouting", StringComparison.OrdinalIgnoreCase))
{
    var reportSummary = BenchmarkRunner.Run<ReportRoutingElisionBenchmarks>(config);
    return reportSummary.HasCriticalValidationErrors || reportSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "migrationcontrol", StringComparison.OrdinalIgnoreCase))
{
    var calls = BenchmarkRunner.Run<ShardControlCallBenchmarks>(config);
    return calls.HasCriticalValidationErrors || calls.Reports.Any(report => !report.Success) ? 1 : 0;
}

// Issue #6890: the Zstandard context pool, ConcurrentBag against the bounded lock-free pool.
if (string.Equals(suite, "zstdpool", StringComparison.OrdinalIgnoreCase))
{
    var pool = BenchmarkRunner.Run<ZstdCompressorPoolBenchmarks>(config);
    return pool.HasCriticalValidationErrors || pool.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "shardcontrol", StringComparison.OrdinalIgnoreCase))
{
    var calls = BenchmarkRunner.Run<ShardControlCallBenchmarks>(config);
    var membership = BenchmarkRunner.Run<MergeShardMembershipBenchmarks>(config);
    return calls.HasCriticalValidationErrors || membership.HasCriticalValidationErrors
        || calls.Reports.Any(report => !report.Success) || membership.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "partitionfloorsampling", StringComparison.OrdinalIgnoreCase))
{
    var samplingSummary = BenchmarkRunner.Run<WalGcPartitionFloorSamplingBenchmarks>(config);
    return samplingSummary.HasCriticalValidationErrors || samplingSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "sharetouch", StringComparison.OrdinalIgnoreCase))
{
    var touchSummary = BenchmarkRunner.Run<ShareBoundedTouchFanOutBenchmarks>(config);
    return touchSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "orphanedsurvey", StringComparison.OrdinalIgnoreCase))
{
    var surveySummary = BenchmarkRunner.Run<OrphanedLeafSurveyBenchmarks>(config);
    return surveySummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "condsetmanyadmission", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> condsetmanyadmission (ConditionalSetManyAdmissionBenchmarks)");
    var condSetManySummary = BenchmarkRunner.Run<ConditionalSetManyAdmissionBenchmarks>(config);
    return condSetManySummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "batchhoisttrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> batchhoisttrims (BatchHoistTrimBenchmarks)");
    var batchHoistSummary = BenchmarkRunner.Run<BatchHoistTrimBenchmarks>(config);
    return batchHoistSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "observer", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> observer (ReplicationCommitObserverBenchmarks)");
    var observerSummary = BenchmarkRunner.Run<ReplicationCommitObserverBenchmarks>(config);
    return observerSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (!string.IsNullOrWhiteSpace(filterRaw))
{
    // Map a comma-separated list of method names to a BDN GlobFilter so we can
    // run a subset (e.g. "PointRead,Mixed_70R_30W").
    var globs = filterRaw
        .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
        .Select(name => $"*{name}*")
        .ToArray();
    config = config.AddFilter(new GlobFilter(globs));
}

if (string.Equals(suite, "authdecision", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> authdecision (AuthDecisionBenchmarks)");
    var authSummary = BenchmarkRunner.Run<AuthDecisionBenchmarks>(config);
    return authSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "hotpath", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> hotpath (HotPathAllocationBenchmarks)");
    var hotpathSummary = BenchmarkRunner.Run<HotPathAllocationBenchmarks>(config);
    return hotpathSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "hashalloc", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> hashalloc (HashingAllocationBenchmarks)");
    var hashAllocSummary = BenchmarkRunner.Run<HashingAllocationBenchmarks>(config);
    return hashAllocSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "identitydigestalloc", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> identitydigestalloc (IdentityDigestAllocationBenchmarks)");
    var identityDigestSummary = BenchmarkRunner.Run<IdentityDigestAllocationBenchmarks>(config);
    return identityDigestSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "repocontexthashstaging", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> repocontexthashstaging (RepoContextHashStagingBenchmarks)");
    var repoContextHashSummary = BenchmarkRunner.Run<RepoContextHashStagingBenchmarks>(config);
    return repoContextHashSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "pooledreturntrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> pooledreturntrims (PooledReturnTrimBenchmarks)");
    var pooledReturnSummary = BenchmarkRunner.Run<PooledReturnTrimBenchmarks>(config);
    return pooledReturnSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "walbatchbuffertrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> walbatchbuffertrims (WalBatchBufferTrimBenchmarks)");
    var walBatchBufferTrimSummary = BenchmarkRunner.Run<WalBatchBufferTrimBenchmarks>(config);
    return walBatchBufferTrimSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "setkeytrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> setkeytrims (SetKeyTrimBenchmarks)");
    var setKeyTrimSummary = BenchmarkRunner.Run<SetKeyTrimBenchmarks>(config);
    return setKeyTrimSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "digestappendfolds", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> digestappendfolds (DigestAppendFoldBenchmarks)");
    var digestAppendFoldSummary = BenchmarkRunner.Run<DigestAppendFoldBenchmarks>(config);
    return digestAppendFoldSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "rowcodec", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> rowcodec (RowCodecBenchmarks)");
    var rowCodecSummary = BenchmarkRunner.Run<RowCodecBenchmarks>(config);
    return rowCodecSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "ordedup", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> ordedup (OrCrdtReconcileBenchmarks)");
    var orDedupSummary = BenchmarkRunner.Run<OrCrdtReconcileBenchmarks>(config);
    return orDedupSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "replayadmission", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> replayadmission (ReplayPermitAdmissionBenchmarks)");
    var replayAdmissionSummary = BenchmarkRunner.Run<ReplayPermitAdmissionBenchmarks>(config);
    return replayAdmissionSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "replayownership", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> replayownership (LeafReplayOwnershipBenchmarks)");
    var replayOwnershipSummary = BenchmarkRunner.Run<LeafReplayOwnershipBenchmarks>(config);
    return replayOwnershipSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "replayscanloop", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> replayscanloop (LeafReplayScanLoopBenchmarks)");
    var replayScanLoopSummary = BenchmarkRunner.Run<LeafReplayScanLoopBenchmarks>(config);
    return replayScanLoopSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "mergefold", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> mergefold (CrdtMergeFoldBenchmarks)");
    var mergeFoldSummary = BenchmarkRunner.Run<CrdtMergeFoldBenchmarks>(config);
    return mergeFoldSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "fanout", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> fanout (FanOutReductionBenchmarks)");

    // The round-trip census runs first and unconditionally: it is exact and
    // deterministic (no host, core-count, or scheduler dependence), so it needs
    // no BenchmarkDotNet job, and it is the figure the batching change actually
    // targets. Set BENCH_FANOUT_ROUNDTRIPS_ONLY=true to stop after it when only
    // the hop counts are wanted.
    var fanoutCensus = FanOutRoundTripReport.MeasureAsync().GetAwaiter().GetResult();
    Console.Write(FanOutRoundTripReport.Render(fanoutCensus));
    FanOutRoundTripReport.Write(fanoutCensus, resultsPath);

    if (string.Equals(
            Environment.GetEnvironmentVariable("BENCH_FANOUT_ROUNDTRIPS_ONLY"),
            "true",
            StringComparison.OrdinalIgnoreCase))
    {
        Console.WriteLine("[fanout] BENCH_FANOUT_ROUNDTRIPS_ONLY=true - skipping the latency suite.");
        return 0;
    }

    var fanoutSummary = BenchmarkRunner.Run<FanOutReductionBenchmarks>(config);
    return fanoutSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "catalog", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> catalog (CatalogEnumerationBenchmarks)");

    // The round-trip census runs first and unconditionally: it is exact and
    // deterministic (no host, core-count, or scheduler dependence), so it needs
    // no BenchmarkDotNet job, and it is the figure the batching change actually
    // targets. Set BENCH_CATALOG_ROUNDTRIPS_ONLY=true to stop after it when only
    // the hop counts are wanted.
    var census = CatalogRoundTripReport.MeasureAsync().GetAwaiter().GetResult();
    Console.Write(CatalogRoundTripReport.Render(census));
    CatalogRoundTripReport.Write(census, resultsPath);

    if (string.Equals(
            Environment.GetEnvironmentVariable("BENCH_CATALOG_ROUNDTRIPS_ONLY"),
            "true",
            StringComparison.OrdinalIgnoreCase))
    {
        Console.WriteLine("[catalog] BENCH_CATALOG_ROUNDTRIPS_ONLY=true - skipping the latency suite.");
        return 0;
    }

    var catalogSummary = BenchmarkRunner.Run<CatalogEnumerationBenchmarks>(config);
    return catalogSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "statetrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> statetrims (StateApiAllocationTrimBenchmarks)");
    var stateTrimsSummary = BenchmarkRunner.Run<StateApiAllocationTrimBenchmarks>(config);
    return stateTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "stateorder", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> stateorder (CatalogSelectionTrimBenchmarks, ShardSummaryOrderingBenchmarks)");
    var catalogSelectionSummary = BenchmarkRunner.Run<CatalogSelectionTrimBenchmarks>(config);
    var shardOrderingSummary = BenchmarkRunner.Run<ShardSummaryOrderingBenchmarks>(config);
    return catalogSelectionSummary.HasCriticalValidationErrors || shardOrderingSummary.HasCriticalValidationErrors
        ? 1
        : 0;
}

if (string.Equals(suite, "crosstree", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crosstree (CrossTreeCanonicalSetBenchmarks)");
    var crossTreeSummary = BenchmarkRunner.Run<CrossTreeCanonicalSetBenchmarks>(config);
    return crossTreeSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "alloctrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> alloctrims (DictionaryAllocationTrimBenchmarks)");
    var allocTrimsSummary = BenchmarkRunner.Run<DictionaryAllocationTrimBenchmarks>(config);
    return allocTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "viewdrain", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> viewdrain (ViewDrainClassificationBenchmarks)");
    var viewDrainSummary = BenchmarkRunner.Run<ViewDrainClassificationBenchmarks>(config);
    return viewDrainSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "aggiter", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> aggiter (AggregationDictIterationBenchmarks)");
    var aggIterSummary = BenchmarkRunner.Run<AggregationDictIterationBenchmarks>(config);
    return aggIterSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "aggfold", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> aggfold (AggregationMaterialiseBenchmarks)");
    var aggFoldSummary = BenchmarkRunner.Run<AggregationMaterialiseBenchmarks>(config);
    return aggFoldSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "aggsplice", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> aggsplice (AggregationSpliceTrimBenchmarks)");
    var aggSpliceSummary = BenchmarkRunner.Run<AggregationSpliceTrimBenchmarks>(config);
    return aggSpliceSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "aggblock", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> aggblock (AggregationBlockSpliceBenchmarks)");
    var aggBlockSummary = BenchmarkRunner.Run<AggregationBlockSpliceBenchmarks>(config);
    return aggBlockSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "aggkey", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> aggkey (AggregationSpliceKeyBenchmarks)");
    var aggKeySummary = BenchmarkRunner.Run<AggregationSpliceKeyBenchmarks>(config);
    return aggKeySummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "aggfoldwrite", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> aggfoldwrite (AggregationFoldMembershipWriteBenchmarks)");
    var aggFoldWriteSummary = BenchmarkRunner.Run<AggregationFoldMembershipWriteBenchmarks>(config);
    return aggFoldWriteSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "vvpresize", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> vvpresize (VersionVectorPresizeBenchmarks)");
    var vvPresizeSummary = BenchmarkRunner.Run<VersionVectorPresizeBenchmarks>(config);
    return vvPresizeSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "aggshardgather", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> aggshardgather (AggregationShardGatherBenchmarks)");
    var aggGatherSummary = BenchmarkRunner.Run<AggregationShardGatherBenchmarks>(config);
    return aggGatherSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "aggfused", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> aggfused (AggregationFusedContributionBenchmarks)");
    var aggFusedSummary = BenchmarkRunner.Run<AggregationFusedContributionBenchmarks>(config);
    return aggFusedSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "viewmaint", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> viewmaint (ViewMaintainerAllocationBenchmarks)");
    var viewMaintSummary = BenchmarkRunner.Run<ViewMaintainerAllocationBenchmarks>(config);
    return viewMaintSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "queryproj", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> queryproj (QueryProjectionAllocationBenchmarks)");
    var queryProjSummary = BenchmarkRunner.Run<QueryProjectionAllocationBenchmarks>(config);
    return queryProjSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "readpathtrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> readpathtrims (ReadPathAllocationBenchmarks)");
    var readPathSummary = BenchmarkRunner.Run<ReadPathAllocationBenchmarks>(config);
    return readPathSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "terminalpendingtrim", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> terminalpendingtrim (TerminalFanOutAndPendingReadTrimBenchmarks)");
    var terminalPendingSummary = BenchmarkRunner.Run<TerminalFanOutAndPendingReadTrimBenchmarks>(config);
    return terminalPendingSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "readpathpresize", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> readpathpresize (ReadPathPresizeBenchmarks)");
    var readPathPresizeSummary = BenchmarkRunner.Run<ReadPathPresizeBenchmarks>(config);
    return readPathPresizeSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "draintrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> draintrims (DrainAllocationTrimBenchmarks)");
    var drainTrimsSummary = BenchmarkRunner.Run<DrainAllocationTrimBenchmarks>(config);
    return drainTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "fusiontrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> fusiontrims (ViewFoldAndMetricsTrimBenchmarks)");
    var fusionTrimsSummary = BenchmarkRunner.Run<ViewFoldAndMetricsTrimBenchmarks>(config);
    return fusionTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "slotfolds", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> slotfolds (SlotPartitionAndProbeFoldBenchmarks)");
    var slotFoldsSummary = BenchmarkRunner.Run<SlotPartitionAndProbeFoldBenchmarks>(config);
    return slotFoldsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "reshardfolds", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> reshardfolds (ReshardMergeAndPinFoldBenchmarks)");
    var reshardFoldsSummary = BenchmarkRunner.Run<ReshardMergeAndPinFoldBenchmarks>(config);
    return reshardFoldsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "batchfolds", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> batchfolds (FanoutSnapshotAndWalBatchBenchmarks)");
    var batchFoldsSummary = BenchmarkRunner.Run<FanoutSnapshotAndWalBatchBenchmarks>(config);
    return batchFoldsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "slotgroupfolds", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> slotgroupfolds (SlotGroupingAndBulkFanoutBenchmarks)");
    var slotGroupFoldsSummary = BenchmarkRunner.Run<SlotGroupingAndBulkFanoutBenchmarks>(config);
    return slotGroupFoldsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "fanoutslots", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> fanoutslots (SagaPrepareAndRestoreFanoutBenchmarks)");
    var fanoutSlotsSummary = BenchmarkRunner.Run<SagaPrepareAndRestoreFanoutBenchmarks>(config);
    return fanoutSlotsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "replicationtrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> replicationtrims (ReplicationShipApplyTrimBenchmarks)");
    var replicationTrimsSummary = BenchmarkRunner.Run<ReplicationShipApplyTrimBenchmarks>(config);
    return replicationTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "replicationapplytrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> replicationapplytrims (ReplicationApplyBatchTrimBenchmarks)");
    var replicationApplyTrimsSummary = BenchmarkRunner.Run<ReplicationApplyBatchTrimBenchmarks>(config);
    return replicationApplyTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "authcompiletrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> authcompiletrims (AuthPolicyCompileTrimBenchmarks)");
    var authCompileTrimsSummary = BenchmarkRunner.Run<AuthPolicyCompileTrimBenchmarks>(config);
    return authCompileTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "ingestapplytrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> ingestapplytrims (IngestPlanAndSequentialApplyBenchmarks)");
    var ingestApplyTrimsSummary = BenchmarkRunner.Run<IngestPlanAndSequentialApplyBenchmarks>(config);
    return ingestApplyTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "tenantgatesnapshot", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> tenantgatesnapshot (TenantGateSnapshotBenchmarks)");
    var tenantGateSnapshotSummary = BenchmarkRunner.Run<TenantGateSnapshotBenchmarks>(config);
    return tenantGateSnapshotSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "tenancycompiletrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> tenancycompiletrims (TenancyCompileTrimBenchmarks)");
    var tenancyCompileTrimsSummary = BenchmarkRunner.Run<TenancyCompileTrimBenchmarks>(config);
    return tenancyCompileTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtcoalescetrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtcoalescetrims (CrdtDeltaCoalesceTrimBenchmarks)");
    var crdtCoalesceTrimsSummary = BenchmarkRunner.Run<CrdtDeltaCoalesceTrimBenchmarks>(config);
    return crdtCoalesceTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "grainindexquerytrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> grainindexquerytrims (GrainIndexQueryTrimBenchmarks)");
    var grainIndexQueryTrimsSummary = BenchmarkRunner.Run<GrainIndexQueryTrimBenchmarks>(config);
    return grainIndexQueryTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "grainindexplanfolds", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> grainindexplanfolds (GrainIndexPlanFoldBenchmarks)");
    var grainIndexPlanFoldsSummary = BenchmarkRunner.Run<GrainIndexPlanFoldBenchmarks>(config);
    return grainIndexPlanFoldsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtrunfolds", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtrunfolds (CrdtDeltaRunFoldBenchmarks)");
    var crdtRunFoldsSummary = BenchmarkRunner.Run<CrdtDeltaRunFoldBenchmarks>(config);
    return crdtRunFoldsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "coalescedefertrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> coalescedefertrims (CoalesceDeferAndDnfTrimBenchmarks)");
    var coalesceDeferTrimsSummary = BenchmarkRunner.Run<CoalesceDeferAndDnfTrimBenchmarks>(config);
    return coalesceDeferTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "applymergefanout", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> applymergefanout (ReplicationApplyAndMergeFanoutBenchmarks)");
    var applyMergeFanoutSummary = BenchmarkRunner.Run<ReplicationApplyAndMergeFanoutBenchmarks>(config);
    return applyMergeFanoutSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "applygatetrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> applygatetrims (ApplyGatePinTagTrimBenchmarks)");
    var applyGateSummary = BenchmarkRunner.Run<ApplyGatePinTagTrimBenchmarks>(config);
    return applyGateSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "alloctrio", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> alloctrio (HotPathAllocationTrioBenchmarks)");
    var allocTrioSummary = BenchmarkRunner.Run<HotPathAllocationTrioBenchmarks>(config);
    return allocTrioSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtreadtrio", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtreadtrio (CrdtReadPathAllocationTrioBenchmarks)");
    var crdtReadTrioSummary = BenchmarkRunner.Run<CrdtReadPathAllocationTrioBenchmarks>(config);
    return crdtReadTrioSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "dataapicrdtreads", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> dataapicrdtreads (DataApiCrdtReadTrimBenchmarks)");
    var dataApiCrdtReadsSummary = BenchmarkRunner.Run<DataApiCrdtReadTrimBenchmarks>(config);
    return dataApiCrdtReadsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtprovenancedecode", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtprovenancedecode (CrdtProvenanceDecodeTrimBenchmarks)");
    var crdtProvenanceDecodeSummary = BenchmarkRunner.Run<CrdtProvenanceDecodeTrimBenchmarks>(config);
    return crdtProvenanceDecodeSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "historyreadtrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> historyreadtrims (HistoryReadOrderingTrimBenchmarks)");
    var historyReadTrimsSummary = BenchmarkRunner.Run<HistoryReadOrderingTrimBenchmarks>(config);
    return historyReadTrimsSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "ormapfilterhoisttrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> ormapfilterhoisttrims (OrMapDecodeAndFilterHoistTrimBenchmarks)");
    var orMapFilterHoistSummary = BenchmarkRunner.Run<OrMapDecodeAndFilterHoistTrimBenchmarks>(config);
    return orMapFilterHoistSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtapplyprobetrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtapplyprobetrims (CrdtDeltaApplyProbeTrimBenchmarks)");
    var crdtApplyProbeSummary = BenchmarkRunner.Run<CrdtDeltaApplyProbeTrimBenchmarks>(config);
    return crdtApplyProbeSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtapplywalktrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtapplywalktrims (CrdtDeltaApplyWalkTrimBenchmarks)");
    var crdtApplyWalkSummary = BenchmarkRunner.Run<CrdtDeltaApplyWalkTrimBenchmarks>(config);
    return crdtApplyWalkSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtdeltauniontrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtdeltauniontrims (CrdtDeltaUnionTrimBenchmarks)");
    var crdtDeltaUnionSummary = BenchmarkRunner.Run<CrdtDeltaUnionTrimBenchmarks>(config);
    return crdtDeltaUnionSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtdecodewalktrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtdecodewalktrims (CrdtProvenanceDecodeWalkTrimBenchmarks)");
    var crdtDecodeWalkSummary = BenchmarkRunner.Run<CrdtProvenanceDecodeWalkTrimBenchmarks>(config);
    return crdtDecodeWalkSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "scratchkeywindowtrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> scratchkeywindowtrims (ScratchKeyWindowTrimBenchmarks)");
    var scratchKeyWindowSummary = BenchmarkRunner.Run<ScratchKeyWindowTrimBenchmarks>(config);
    return scratchKeyWindowSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "gsetdecodetrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> gsetdecodetrims (GSetDecodeProjectionTrimBenchmarks)");
    var gsetDecodeSummary = BenchmarkRunner.Run<GSetDecodeProjectionTrimBenchmarks>(config);
    return gsetDecodeSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtmergelivenesstrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtmergelivenesstrims (CrdtMergeAndLivenessTrimBenchmarks)");
    var crdtMergeLivenessSummary = BenchmarkRunner.Run<CrdtMergeAndLivenessTrimBenchmarks>(config);
    return crdtMergeLivenessSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtlivenessgatetrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtlivenessgatetrims (CrdtLivenessAndDedupGateTrimBenchmarks)");
    var crdtLivenessGateSummary = string.IsNullOrWhiteSpace(filterRaw)
        ? BenchmarkRunner.Run<CrdtLivenessAndDedupGateTrimBenchmarks>(config)
        : BenchmarkRunner.Run<CrdtLivenessAndDedupGateTrimBenchmarks>(config, ["--filter", filterRaw]);
    return crdtLivenessGateSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtdotscantrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtdotscantrims (CrdtDotScanTrimsBenchmarks)");
    var crdtDotScanSummary = BenchmarkRunner.Run<CrdtDotScanTrimsBenchmarks>(config);
    return crdtDotScanSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "sortcomparertrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> sortcomparertrims (SortComparerTrimBenchmarks)");
    var sortComparerSummary = BenchmarkRunner.Run<SortComparerTrimBenchmarks>(config);
    return sortComparerSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "leafdigestscantrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> leafdigestscantrims (LeafDigestScanTrimBenchmarks)");
    var leafDigestScanSummary = BenchmarkRunner.Run<LeafDigestScanTrimBenchmarks>(config);
    return leafDigestScanSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "leafboundhoistdotspan", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> leafboundhoistdotspan (LeafBoundHoistAndDotSpanBenchmarks)");
    var leafBoundHoistSummary = BenchmarkRunner.Run<LeafBoundHoistAndDotSpanBenchmarks>(config);
    return leafBoundHoistSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "ormapdotspantranscode", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> ormapdotspantranscode (OrMapDotSpanAndTranscodeTrimBenchmarks)");
    var orMapDotSpanSummary = BenchmarkRunner.Run<OrMapDotSpanAndTranscodeTrimBenchmarks>(config);
    return orMapDotSpanSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "leafsnapshotframetrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> leafsnapshotframetrims (LeafSnapshotFrameTrimBenchmarks)");
    var leafSnapshotFrameSummary = BenchmarkRunner.Run<LeafSnapshotFrameTrimBenchmarks>(config);
    return leafSnapshotFrameSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "ormapkeyorderfoldbox", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> ormapkeyorderfoldbox (OrMapKeyOrderAndDeltaFoldBoxBenchmarks)");
    var orMapKeyOrderSummary = BenchmarkRunner.Run<OrMapKeyOrderAndDeltaFoldBoxBenchmarks>(config);
    return orMapKeyOrderSummary.HasCriticalValidationErrors ? 1 : 0;
}
if (string.Equals(suite, "rowtranscodecopytrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> rowtranscodecopytrims (RowTranscodeAndCopyTrimBenchmarks)");
    var rowTranscodeCopySummary = BenchmarkRunner.Run<RowTranscodeAndCopyTrimBenchmarks>(config);
    return rowTranscodeCopySummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "crdtcoveragecollapse", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> crdtcoveragecollapse (CrdtDotCoverageCollapseBenchmarks)");
    var crdtCoverageSummary = BenchmarkRunner.Run<CrdtDotCoverageCollapseBenchmarks>(config);
    return crdtCoverageSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "tagrowtrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> tagrowtrims (TagRowParseAndShardGatherBenchmarks)");
    var tagRowSummary = BenchmarkRunner.Run<TagRowParseAndShardGatherBenchmarks>(config);
    return tagRowSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "tagwritetrims", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> tagwritetrims (TagIndexWritePathTrimBenchmarks)");
    var tagWriteSummary = BenchmarkRunner.Run<TagIndexWritePathTrimBenchmarks>(config);
    return tagWriteSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "tagindexbatching", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> tagindexbatching (TagIndexBatchedRoundTripBenchmarks)");
    var tagIndexBatchingSummary = BenchmarkRunner.Run<TagIndexBatchedRoundTripBenchmarks>(config);
    return tagIndexBatchingSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "decisionstamp", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> decisionstamp (CrossTreeDecisionStampBenchmarks)");
    var decisionStampSummary = BenchmarkRunner.Run<CrossTreeDecisionStampBenchmarks>(config);
    return decisionStampSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "coordinatorreads", StringComparison.OrdinalIgnoreCase))
{
    var registrySummary = BenchmarkRunner.Run<RegistryProjectionElisionBenchmarks>(
        new HarnessConfig(Path.ChangeExtension(resultsPath, "registry.json")).AddFilter(new SimpleFilter(benchmark =>
            benchmark.Parameters["Path"] is RegistryProjectionElisionBenchmarks.Site.MergeFrontDoor
                or RegistryProjectionElisionBenchmarks.Site.ResizeUndoFence)));
    var leafSummary = BenchmarkRunner.Run<LeafChainWalkElisionBenchmarks>(
        new HarnessConfig(Path.ChangeExtension(resultsPath, "leaf.json")).AddFilter(new SimpleFilter(benchmark =>
            benchmark.Parameters["Path"] is LeafChainWalkElisionBenchmarks.Site.CheckpointWalk)));
    return registrySummary.HasCriticalValidationErrors || leafSummary.HasCriticalValidationErrors
        || registrySummary.Reports.Any(report => !report.Success)
        || leafSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "diagnosticregistry", StringComparison.OrdinalIgnoreCase))
{
    config = config.AddFilter(new SimpleFilter(benchmark =>
        benchmark.Parameters["Path"] is RegistryProjectionElisionBenchmarks.Site.StatsCacheHit
            or RegistryProjectionElisionBenchmarks.Site.WalByteSizes
            or RegistryProjectionElisionBenchmarks.Site.WalUsageMiss));
    var diagnosticSummary = BenchmarkRunner.Run<RegistryProjectionElisionBenchmarks>(config);
    return diagnosticSummary.HasCriticalValidationErrors || diagnosticSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "registryprojection", StringComparison.OrdinalIgnoreCase)
    || string.Equals(suite, "registryoptions", StringComparison.OrdinalIgnoreCase)
    || string.Equals(suite, "registrymaintenance", StringComparison.OrdinalIgnoreCase)
    || string.Equals(suite, "registrypairs", StringComparison.OrdinalIgnoreCase)
    || string.Equals(suite, "registryhops", StringComparison.OrdinalIgnoreCase))
{
    if (string.Equals(suite, "registrypairs", StringComparison.OrdinalIgnoreCase))
    {
        config = config.AddFilter(new SimpleFilter(benchmark =>
            benchmark.Parameters["Path"] is RegistryProjectionElisionBenchmarks.Site.CutoverPreparePair
                or RegistryProjectionElisionBenchmarks.Site.AliasCarryAcrossPair
                or RegistryProjectionElisionBenchmarks.Site.ResizeAliasSwapPair));
    }
    if (string.Equals(suite, "registryhops", StringComparison.OrdinalIgnoreCase))
    {
        config = config.AddFilter(new SimpleFilter(benchmark =>
            benchmark.Parameters["Path"] is RegistryProjectionElisionBenchmarks.Site.MergeInitiatePair
                or RegistryProjectionElisionBenchmarks.Site.AliasMoveRestamp
                or RegistryProjectionElisionBenchmarks.Site.AdminAliasSet));
    }
    if (string.Equals(suite, "registrymaintenance", StringComparison.OrdinalIgnoreCase))
    {
        config = config.AddFilter(new SimpleFilter(benchmark =>
            benchmark.Parameters["Path"] is RegistryProjectionElisionBenchmarks.Site.HotShardTick
                or RegistryProjectionElisionBenchmarks.Site.HealingSweep
                or RegistryProjectionElisionBenchmarks.Site.AbsentParticipantDiscard));
    }
    if (string.Equals(suite, "registryoptions", StringComparison.OrdinalIgnoreCase))
    {
        config = config.AddFilter(new SimpleFilter(benchmark =>
            benchmark.Parameters["Path"] is RegistryProjectionElisionBenchmarks.Site.ResizeEmptyProbe
                or RegistryProjectionElisionBenchmarks.Site.ResizeIntentOptions
                or RegistryProjectionElisionBenchmarks.Site.DeletionShardCensus));
    }
    Console.WriteLine("[microbench] suite   -> registryprojection (RegistryProjectionElisionBenchmarks)");
    var registryProjectionSummary = BenchmarkRunner.Run<RegistryProjectionElisionBenchmarks>(config);
    return registryProjectionSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "leafchainwalk", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> leafchainwalk (LeafChainWalkElisionBenchmarks)");
    var leafChainWalkSummary = BenchmarkRunner.Run<LeafChainWalkElisionBenchmarks>(config);
    return leafChainWalkSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "autonomicprobes", StringComparison.OrdinalIgnoreCase)
    || string.Equals(suite, "maintenanceelisions", StringComparison.OrdinalIgnoreCase)
    || string.Equals(suite, "provisioningheads", StringComparison.OrdinalIgnoreCase))
{
    if (string.Equals(suite, "provisioningheads", StringComparison.OrdinalIgnoreCase))
    {
        config = config.AddFilter(new SimpleFilter(benchmark =>
            benchmark.Parameters["Path"] is AutonomicProbeElisionBenchmarks.Site.AppTreeProvision
                or AutonomicProbeElisionBenchmarks.Site.ReplayHorizon
                or AutonomicProbeElisionBenchmarks.Site.LineageBoundary));
    }
    if (string.Equals(suite, "maintenanceelisions", StringComparison.OrdinalIgnoreCase))
    {
        config = config.AddFilter(new SimpleFilter(benchmark =>
            benchmark.Parameters["Path"] is AutonomicProbeElisionBenchmarks.Site.ReshardStandOff
                or AutonomicProbeElisionBenchmarks.Site.ConsolidationFinalise
                or AutonomicProbeElisionBenchmarks.Site.OptionsSeeding));
    }
    Console.WriteLine("[microbench] suite   -> autonomicprobes (AutonomicProbeElisionBenchmarks)");
    var autonomicProbesSummary = BenchmarkRunner.Run<AutonomicProbeElisionBenchmarks>(config);
    return autonomicProbesSummary.HasCriticalValidationErrors || autonomicProbesSummary.Reports.Any(report => !report.Success) ? 1 : 0;
}

if (string.Equals(suite, "cursorseedfanout", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> cursorseedfanout (StateCursorSeedFanOutBenchmarks)");
    var cursorSeedFanOutSummary = BenchmarkRunner.Run<StateCursorSeedFanOutBenchmarks>(config);
    return cursorSeedFanOutSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "viewrebuildfanout", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> viewrebuildfanout (ViewRebuildFanOutBenchmarks)");
    var viewRebuildFanOutSummary = BenchmarkRunner.Run<ViewRebuildFanOutBenchmarks>(config);
    return viewRebuildFanOutSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "bulkloadfanout", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> bulkloadfanout (BulkLoadAndFenceFanOutBenchmarks)");
    var bulkLoadFanOutSummary = BenchmarkRunner.Run<BulkLoadAndFenceFanOutBenchmarks>(config);
    return bulkLoadFanOutSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "fanoutcollapse", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> fanoutcollapse (FanOutCollapseBenchmarks)");
    var fanOutCollapseSummary = BenchmarkRunner.Run<FanOutCollapseBenchmarks>(config);
    return fanOutCollapseSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "roundtripwaves", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> roundtripwaves (RoundTripWaveBenchmarks)");
    var roundTripWaveSummary = BenchmarkRunner.Run<RoundTripWaveBenchmarks>(config);
    return roundTripWaveSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "viewreadwaves", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> viewreadwaves (ViewApplierReadWaveBenchmarks)");
    var viewReadWaveSummary = BenchmarkRunner.Run<ViewApplierReadWaveBenchmarks>(config);
    return viewReadWaveSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "digestprobewaves", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> digestprobewaves (DigestProbeInverseWaveBenchmarks)");
    var digestProbeWaveSummary = BenchmarkRunner.Run<DigestProbeInverseWaveBenchmarks>(config);
    return digestProbeWaveSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "tagindexcallelision", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> tagindexcallelision (TagIndexCallElisionBenchmarks)");
    var tagIndexCallElisionSummary = BenchmarkRunner.Run<TagIndexCallElisionBenchmarks>(config);
    return tagIndexCallElisionSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "controlpathelisions", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> controlpathelisions (ControlPathElisionBenchmarks)");
    var controlPathElisionSummary = BenchmarkRunner.Run<ControlPathElisionBenchmarks>(config);
    return controlPathElisionSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "reservationelisions", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> reservationelisions (ReservationElisionBenchmarks)");
    var reservationElisionSummary = BenchmarkRunner.Run<ReservationElisionBenchmarks>(config);
    return reservationElisionSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "recordedstatusbatching", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> recordedstatusbatching (RecordedStatusBatchingBenchmarks)");
    var recordedStatusBatchingSummary = BenchmarkRunner.Run<RecordedStatusBatchingBenchmarks>(config);
    return recordedStatusBatchingSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "preparedstatusbatching", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> preparedstatusbatching (PreparedStatusBatchingBenchmarks)");
    var preparedStatusBatchingSummary = BenchmarkRunner.Run<PreparedStatusBatchingBenchmarks>(config);
    return preparedStatusBatchingSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "tagindexflagbatching", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> tagindexflagbatching (TagIndexFlagBatchingBenchmarks)");
    var tagIndexFlagBatchingSummary = BenchmarkRunner.Run<TagIndexFlagBatchingBenchmarks>(config);
    return tagIndexFlagBatchingSummary.HasCriticalValidationErrors ? 1 : 0;
}

if (string.Equals(suite, "partitionwaves", StringComparison.OrdinalIgnoreCase))
{
    Console.WriteLine("[microbench] suite   -> partitionwaves (PartitionWaveBenchmarks)");
    var partitionWaveSummary = BenchmarkRunner.Run<PartitionWaveBenchmarks>(config);
    return partitionWaveSummary.HasCriticalValidationErrors ? 1 : 0;
}

var summary = BenchmarkRunner.Run<LatticeMicroBenchmarks>(config);
var bdnExitCode = summary.HasCriticalValidationErrors ? 1 : 0;

// Regression-gate pass: if a baseline is configured (explicitly via --baseline /
// BENCH_BASELINE_PATH, or implicitly via BENCH_REGRESSION_GATE_ENABLED=true which
// resolves to the bundled baseline-v3.4.0.json next to the assembly), compare the
// freshly-written results.json against it and OR-combine the violation count
// into the process exit code.
baselinePath ??= Environment.GetEnvironmentVariable("BENCH_BASELINE_PATH");
toleranceRaw ??= Environment.GetEnvironmentVariable("BENCH_REGRESSION_TOLERANCE");
var gateRequested = !string.IsNullOrWhiteSpace(baselinePath)
    || string.Equals(Environment.GetEnvironmentVariable("BENCH_REGRESSION_GATE_ENABLED"), "true", StringComparison.OrdinalIgnoreCase);
if (gateRequested && !summary.HasCriticalValidationErrors)
{
    if (string.IsNullOrWhiteSpace(baselinePath))
    {
        baselinePath = Path.Combine(AppContext.BaseDirectory, "baseline-v3.4.0.json");
    }
    var tolerance = 10d;
    if (!string.IsNullOrWhiteSpace(toleranceRaw)
        && double.TryParse(toleranceRaw, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var t))
    {
        tolerance = t;
    }

    if (!File.Exists(baselinePath))
    {
        Console.WriteLine($"[regression-gate] baseline file not found: {baselinePath} - skipping gate.");
    }
    else if (!File.Exists(resultsPath))
    {
        Console.WriteLine($"[regression-gate] current results not found: {resultsPath} - skipping gate.");
    }
    else
    {
        var report = RegressionGate.Compare(baselinePath, resultsPath, tolerance);
        Console.Write(RegressionGate.Render(report));
        if (report.Violations.Count > 0)
        {
            // OR-combine with BDN's own exit code so a regression is fail-fast in CI
            // even when the BDN run itself reports clean.
            bdnExitCode |= 2;
        }
    }
}

return bdnExitCode;

// Local-function helper for the top-level fallback path resolution above.
// Walks upward from AppContext.BaseDirectory looking for the canonical
// `benchmark/` folder shipped at the repo root. Returns its full path,
// or null if not found (which only happens when the assembly has been
// published or moved out of the source tree, in which case the caller
// falls back to a CWD-relative path). Keeps ad-hoc `dotnet run --project
// benchmark/host/Bench.Microbench` invocations writing into the same
// gitignored `benchmark/.run/microbench/` location that benchmark.ps1
// uses, instead of dropping a sibling `.run/` at the repo root.
static string? LocateBenchmarkRoot()
{
    // BaseDirectory points at .../benchmark/host/Bench.Microbench/bin/<config>/<tfm>/.
    // Walk up looking for a directory whose name is exactly "benchmark"
    // and whose parent contains a sibling "src" folder (the repo
    // structure). The walk has a small upper bound so a misplaced
    // assembly cannot loop indefinitely.
    var dir = new DirectoryInfo(AppContext.BaseDirectory);
    for (var i = 0; i < 16 && dir is not null; i++, dir = dir.Parent)
    {
        if (string.Equals(dir.Name, "benchmark", StringComparison.OrdinalIgnoreCase)
            && dir.Parent is { } parent
            && Directory.Exists(Path.Combine(parent.FullName, "src")))
        {
            return dir.FullName;
        }
    }
    return null;
}
