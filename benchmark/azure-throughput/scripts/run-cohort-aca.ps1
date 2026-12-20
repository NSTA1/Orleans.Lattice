<#
.SYNOPSIS
	Run one Layer 3 cohort: N silos, one Orleans-client producer, one log.

.DESCRIPTION
	A cohort is a single measurement cell. It scales the silo app to exactly
	N replicas, waits for the cluster to actually form, runs the producer job
	to completion against it, harvests the log the measurement is read from,
	and then scales the silos back to zero.

	The scale-to-zero is in a `finally`, so it happens on a failed or
	interrupted cohort as well as a clean one. A sweep abandoned at 3am with
	eight 4-vCPU replicas left running is the expensive failure mode here, and
	it is not one the operator would notice until the bill.

	Log harvest goes through Log Analytics rather than a live stream. The
	measurement lives in lines the engine prints during the run, so losing the
	log loses the cell; a workspace query can be retried until the terminal
	marker appears, whereas a dropped stream cannot be replayed.

.PARAMETER NamePrefix
	Run prefix identifying the provisioned rig (see deploy-aca.ps1).

.PARAMETER SiloCount
	Number of silos for this cohort. This is the independent variable.

.PARAMETER WorkloadMode
	BENCH_WORKLOAD_MODE value, e.g. set-many.

.PARAMETER DurationSec
	Producer run duration.

.PARAMETER TreeId
	Tree name. Each cohort gets a fresh tree so cells cannot contaminate one
	another through residual tree state.

.PARAMETER ShardCount
	Shard count the producer pins the tree to before load starts.

.PARAMETER WalAccounts
	Storage accounts the cohort's WAL partitions are spread across (1-8,
	default 1): the rig's primary account plus WalAccounts-1 of the extra
	accounts deploy-aca.ps1 -WalAccountCount provisioned. The producer
	performs the spread after its warm-up and logs '[producer] wal-placement';
	a multi-account cohort whose log lacks that line grades WEDGE.

.PARAMETER KeyGrowth
	Sets BENCH_KEY_GROWTH=1 on the producer job (0 otherwise; the job keeps env
	between executions): write modes write a fresh key per vehicle per tick, so
	the tree grows for the whole run and its leaves keep dividing.
.PARAMETER DeferHarvest
	Return as soon as the producer job has finished and the silos are parked,
	leaving the Log Analytics harvest, storage metrics and grading to
	complete-cohort-aca.ps1 -PendingHarvestPath <the returned path>. The
	harvest is mostly waiting for log ingestion, so a caller can run the next
	cohort meanwhile; the deferred harvest is pinned to this cohort's
	execution name and silo revision, so overlapping it changes nothing about
	what is measured. Without it the harvest runs inline, as before.

.PARAMETER RawSiloDiagnostics
	Harvest the silo's await-diag stream unreduced. By default the harvest
	drops '[await-diag] state=pending' and 'state=suppressed' lines and keeps
	only the latest 'state=census' line per replica, region and minute (no
	grader reads them); this switch keeps every line.
#>
[CmdletBinding()]
param(
	[Parameter(Mandatory)][string] $NamePrefix,
	[Parameter(Mandatory)][ValidateRange(1, 30)][int] $SiloCount,
	[string] $WorkloadMode = 'set-many',
	[int] $DurationSec = 45,
	# Per-SILO offered load, not per-cohort. The cohort multiplies by
	# SiloCount, so every cell offers the same load per silo and the curve
	# answers "does adding a silo add proportional capacity?". A fixed
	# cohort-wide rung would be absorbed by N=1 and every larger N would
	# look identical - a flat line, measuring the producer, not the cluster.
	#
	# 1200 vehicles x 5 Hz = 6,000 keys/s is the rung the Layer 2 `set-many`
	# row actually publishes ("1200:5:45" in $Layer2Rows), so the N=1 cell is
	# directly comparable with the single-silo baseline.
	#
	# Do NOT raise this to the script-wide '4000:5:45' default. That default
	# is the sweep-wide fallback, not the set-many rung, and Layer 2
	# deliberately overrides it downward because a batched flush decomposes
	# into many ~100-entity Azure Table transactions and the account tail-
	# spikes near its ceiling. Offering 20,000 keys/s per silo was measured
	# here and wedged the cluster completely: every flush slot stayed
	# occupied for the whole window, ops=0, ops/sec=0, failed=0. Because
	# nothing completes AND nothing fails, the cell reads as a silent zero
	# rather than as an error.
	[int] $VehiclesPerSilo = 1200,
	[int] $TickHz = 5,
	[int] $BatchSize = 4096,
	[int] $FlushMs = 50,
	# Also per-silo: one producer holding 8 flushes in flight cannot keep
	# N silos busy, so the in-flight budget scales with the cluster.
	[int] $FlushConcurrencyPerSilo = 8,
	# FIXED across the sweep - deliberately NOT per-silo. The tree's physical
	# shard count is a property of the tree, not of the cluster serving it,
	# and holding it constant is what makes the curve interpretable: at every
	# N the same `SetManyAsync` call fans out to the same 64 shard roots, so
	# the only variable across cells is how many hosts those roots are spread
	# over. 64 is the library default (see Silo/Program.cs, BENCH_SHARD_COUNT
	# docs) and therefore exactly what the Layer 2 single-silo row measures,
	# so the N=1 cell is directly comparable with the published baseline.
	#
	# This was measured the wrong way round first. With a per-silo count of
	# 32, N=1 ran 32 shards entirely in-process on one silo and sustained
	# ~6,000 ops/s cleanly, while N=2 ran 64 shards across two silos and
	# wedged completely: every `SetManyAsync` sat in its `fanout` stage until
	# it hit the 180s response timeout (measured p50 = 180,416 ms), ops=0 for
	# all 374 windows. Two things had changed at once - twice the offered
	# load AND twice the fan-out width with half of it now crossing the
	# network - so the collapse was 33x worse than the 2x the load alone
	# predicted, and the cell taught us nothing about scaling. Pinning the
	# shard count leaves offered load as the single moving part.
	[int] $ShardCount = 64,
	[int] $WalPartitions = 16,
	# Orleans clients the producer builds. One client pins to one gateway
	# (see BenchIngestEngine.DrainAsync), so reaching N silos needs several.
	# Over-provisioning is deliberate: gateway choice is a randomly-offset
	# round-robin per client, so 4x N makes full coverage overwhelmingly
	# likely rather than merely possible.
	[int] $ClientsPerSilo = 4,
	# 0 lets the producer use its own Environment.ProcessorCount.
	[ValidateRange(0, 1024)][int] $GeneratorParallelism = 0,
	# The silo default of 30s turns a transient queue depth into a flood of
	# grain-rpc-deadline failures and reports collapse where Layer 2 would
	# have reported latency, so this tier raises it as Layer 2 does.
	#
	# It is raised *further* than Layer 2's 180s because this tier pays two
	# cold cluster-wide structural calls per cohort that Layer 2 does not:
	# ReshardAsync to 64 shards, and WarmUpAsync across all 64 roots, both
	# against a cold tree on a freshly-started replica. Both were observed
	# to exceed 180s while the grain was demonstrably still executing
	# (NumRunning=1, work items still retiring) - a slow call, not a wedged
	# one. Reshard aborts after a single attempt, so one timeout there
	# destroys the cohort outright; roughly a third of cohorts were lost
	# this way before the limit was raised.
	#
	# Raising it cannot distort the published numbers, because no
	# measurement-phase failure on this tier is timeout-driven: saturation
	# arrives as an explicit server-side rejection and the dominant failure
	# is an Azure Tables transaction conflict, both of which are reported
	# immediately regardless of this value. It only buys patience for the
	# setup calls that precede the measurement window.
	[int] $ResponseTimeoutSec = 420,
	# How long the engine may spend draining its in-flight flushes before
	# emitting FINAL. The engine default is 12s, sized to fit inside the
	# systemd TimeoutStopSec=30 window Layer 2's VM units run under; the
	# Layer 3 producer is a Container Apps job with no such window, so the
	# tail is allowed to actually finish.
	#
	# This is not cosmetic. The budget decides whether trailing work is
	# counted in `ops` or in `failed`, and the in-flight budget it has to
	# drain is FlushConcurrency x BatchSize, which scales with silo count.
	# At N=2 the default truncated the drain and reported failed=65,536 -
	# exactly 16 x 4096, the entire in-flight budget abandoned at the
	# deadline rather than any sustained error. Left unfixed, that artefact
	# grows with N and would show up on the published curve as "scaling
	# becomes less reliable", which is the one conclusion this benchmark
	# must not fabricate.
	[int] $InFlightTailBudgetSec = 120,
	# Replay admission queue depth per permit, handed to the silos. See the
	# BENCH_WAL_REPLAY_QUEUE_DEPTH entry in $siloEnv below for why the
	# library default refuses a cold 64-shard warm-up on a 4-vCPU host.
	# 64 admits one shard root per shard against a 4-permit ceiling, which
	# is the smallest value that cannot refuse this topology's cold start.
	[int] $WalReplayQueueDepth = 64,
	# Wall-clock ceiling on the producer's warm-up retry loop, in seconds.
	# Bounds the pathological case where every warm-up attempt burns the full
	# client response timeout; the attempt cap alone permits a half-hour hang
	# per cohort, which an unattended silo-count sweep multiplies by every
	# cell. A healthy warm-up on this topology completes in about a second.
	#
	# Sized to admit exactly one full-length attempt at the response timeout
	# above, and deliberately NOT two.
	#
	# The earlier 900s sizing was reasoned from "a budget that admits fewer
	# than two attempts is not a retry budget". That is sound when a retry
	# can plausibly succeed, and it is wrong here, because the two failure
	# modes a warm-up retry faces are not alike:
	#
	#   * A FAST transient (activation cancellation, placement not yet
	#     converged) fails in seconds. This budget still admits its retries -
	#     the loop only checks the budget before starting an attempt, so an
	#     attempt that failed at t=5s is followed immediately by another.
	#     Nothing about the fast path is lost here.
	#
	#   * A HUNG warm-up burns the entire response timeout and has never
	#     been observed to recover. Measured directly on set-many N=4:
	#     attempts at 0s, 421s and 842s each timed out at 7:00, with grain
	#     diagnostics showing Total Enqueued == Total processed,
	#     QueuedWorkItems=0 and NumRunning=1 - drained, then awaiting a
	#     fan-out that never returns. Worse, LatticeGrain is
	#     StatelessWorkerPlacement, so each retry spawns a NEW activation
	#     rather than replacing the stuck one, piling concurrent 64-root
	#     fan-outs onto an already struggling cluster.
	#
	# So on the only mode where a long budget changes the outcome, retrying
	# cannot help and actively makes it worse. The budget's real job is to
	# decide how long a doomed cohort bills N silos before being abandoned:
	# 900s spends about 21 minutes per wedge, this spends about 7.
	[int] $WarmUpBudgetSec = 400,
	[string] $TreeId,
	# Disambiguates the cohort log when the same (silos, workload) cell is
	# repeated N times. Without it every repeat overwrites the previous
	# cohort's log, which both destroys the per-cohort evidence the report
	# links to and makes the aggregation depend on parsing each log before
	# the next run clobbers it.
	[string] $CohortTag,
	# Per-cohort WAL table. Successive cohorts on one deployment otherwise
	# share the single default table and accumulate every prior cohort's
	# rows. Measured effect (#3348, 8-silo set-many): with the shared table,
	# arms produced bursts of 409 EntityAlreadyExists transaction failures
	# (0 / 95 / 153 / 0 across four successive cohorts) that correlated with
	# nothing under test and swamped the comparison; with a distinct table
	# per cohort the same four-arm sweep produced zero. Rotating BENCH_TREE_ID
	# keeps cohorts logically isolated but does not stop the table growing,
	# so set this per cohort whenever arms are to be compared.
	#
	# That paragraph predates -ResetStorage (below, on by default), which also
	# gives every cohort a fresh WAL table. An earlier deployment showed an
	# unexplained decay in absolute throughput across successive cohorts
	# (first cohort ~329 ops/s, ninth ~17-45 regardless of table); on the
	# 91-cohort Layer 3 sweep with -ResetStorage on, repeat cohorts of most
	# cells agreed to within a few percent however late in the sweep they ran
	# (e.g. get-many at 1 silo 19,995 / 19,878 keys/s, set-many at 1 silo
	# 5,928 / 5,925); the one 2x disagreement was a #3458 stall, not decay.
	# Only if -ResetStorage is turned off should the first
	# cohort after a deployment be treated as the only trustworthy absolute
	# number.
	[string] $WalTable = "OrleansLatticeWal",
	# Grain-state table for leaf/internal/atomic/registry state
	# (BENCH_LEAF_STORAGE_TABLE). Rotated per cohort alongside $WalTable when
	# -ResetStorage is on; see below.
	[string] $GrainStateTable = "OrleansLatticeGrainState",
	# (#3458) Start every cohort against EMPTY storage. While the silos are
	# parked, delete every table in the rig's storage account except the
	# clustering table, then point this cohort at freshly-named WAL and
	# grain-state tables. Rotating the tree id alone isolates cohorts
	# logically, but every earlier tree's registry entry and grain state stays
	# in the shared tables. Each new cluster enumerates those trees and runs
	# background work against them (WAL GC floor retries, the storage-usage
	# fan-out) inside the measured window. On rg-p3411, 17-19 accumulated
	# trees correlated with 5-25 s zero-throughput stalls. The fresh names
	# sidestep Azure Tables' TableBeingDeleted refusal to recreate a
	# just-deleted name. An explicitly supplied -WalTable / -GrainStateTable
	# is honoured unchanged. Pass -ResetStorage:$false to keep the old
	# accumulate-across-cohorts behaviour, e.g. to reproduce #3458.
	[bool] $ResetStorage = $true,
	# (#3348) The two saturation budgets the rig deliberately sets rather than
	# inheriting. Both default to Timeout.InfiniteTimeSpan in the library so
	# the bounds are opt-in on the released 9.x line (#3386, #3390), and both
	# are inert-to-harmful at that default for what this rig measures: an
	# unbounded fan-out IS the #3348 collapse, and an unbounded per-call gate
	# allowance is the retry multiplication behind it.
	#
	# They are parameters, not silo-binary defaults, because the rig now has
	# to run two arms that differ only in these values: an arm at the SHIPPED
	# defaults (pass 0 for both), which is the arm that says whether a
	# deployment setting nothing is fixed by the default-on per-partition gate
	# change, and an arm at the RECOMMENDED values, which says what an
	# operator following the docs gets. Passing them explicitly also puts the
	# values in the cohort's own env, so a log states the configuration that
	# ran instead of leaving it implicit in whichever image was built.
	#
	# 0 means infinite (inherit the library default).
	[int] $SetManyFanOutBudgetSec = 30,
	[int] $WalAdmissionCallBudgetSec = 15,
	# (#3501) Saga decision registry shards per tree (1..256). The library
	# default is 1 (unsharded, rolling-upgrade safe); the rig opts in to 8 so
	# atomic cohorts measure the sharded ceiling. Pass 1 for the legacy layout.
	[ValidateRange(1, 256)] [int] $TxRegistryShards = 8,
	# (#3396) WAL append coalescing threshold. Unlike the two budgets above,
	# 0 here is a MEANINGFUL value (coalescing disabled, the historical
	# unconditional final-entry flush kick) rather than "infinite", so it
	# cannot double as the inherit sentinel. -1 means "do not set the env
	# var at all", leaving the silo on the shipping library default.
	#
	# This is the knob the #3396 arms differ in: -1/4 is the shipped
	# behaviour, 0 is the control arm that reproduces pre-#3396 main.
	[int] $WalAppendCoalescingInFlightThreshold = -1,

	# Routes a one-entry bulk WAL append through the interleaving batched grain
	# method instead of the exclusive-turn singular overload (#3408). -1 leaves
	# the silo on its shipping default (on - the batched path,
	# LatticeOptions.DefaultWalBatchedSingleEntryAppends); 0 and 1 pin the
	# control and fix arms explicitly so a cohort's arm is never implicit.
	[int] $WalBatchedSingleEntryAppends = -1,
	# Shares an admission slot and one grain call among a silo's concurrent batch
	# dispatches to one WAL partition once every slot is in use
	# (LatticeOptions.WalMergeConcurrentDispatches). -1 leaves the silo on its
	# shipping default (on); 0 is the control arm in which every per-leaf,
	# per-partition dispatch holds a slot of its own, and 1 pins the fix arm.
	[int] $WalMergeConcurrentDispatches = -1,
	# Floor on the durable WAL materialiser pin buckets per pin shard (#3576).
	# -1 leaves the silo on the library default, which is what published
	# numbers must reflect; the store splits itself above that floor anyway, so
	# this only pins a wider layout from the first write for an A/B.
	[int] $WalMaterialiserPinBuckets = -1,
	# (#3402) Paced release of parked WAL-admission waiters on partition
	# recovery. 0 is MEANINGFUL here too - it is the pre-#3402 "release the
	# whole parked herd in one pass" behaviour, which is the control arm -
	# so -1 is the inherit sentinel meaning "do not set the env var".
	[int] $WalSaturationRecoveryReleaseBatch = -1,
	# (#3348) 1/0 forces LatticeOptions.WalSaturationAcuteOnly on/off; -1 keeps
	# the rig default (on - see BENCH_WAL_SATURATION_ACUTE_ONLY in Silo/Program.cs).
	[int] $WalSaturationAcuteOnly = -1,
	# Extra silo env vars as "NAME=value" strings, appended last so they win.
	# For one-off diagnostic arms that do not warrant a dedicated parameter.
	[string[]] $ExtraSiloEnv = @(),
	[int] $SettleSec = 30,
	# Longest tolerated mid-run freeze (cumulative ops not advancing while
	# inFlight > 0) before the cell is graded WEDGE rather than HEALTHY. A
	# saturated cell keeps advancing; a frozen one does not. 0 disables.
	[int] $FreezeWedgeSec = 60,
	[ValidateRange(1, 8)][int] $WalAccounts = 1,
	# Tree-size ladder (read modes only). The keys the producer seeds, decoupled
	# from the fleet (0 = the fleet, VehiclesPerSilo x SiloCount). The ladder
	# grows one pinned tree segment by segment across cohorts: pass the same
	# -TreeId, -WalTable and -GrainStateTable with -ResetStorage:$false, and
	# -PreseedStartOffset at the size the tree already holds.
	[ValidateRange(0, 2000000000)][int] $PreseedKeyCount = 0,
	[ValidateRange(0, 2000000000)][int] $PreseedStartOffset = 0,
	# Reuse the tree as already seeded to -PreseedKeyCount (no seed at all).
	[switch] $PreseedSkip,
	# Reads range over this many seeded keys rather than the fleet's own
	# (BENCH_READ_KEY_SPACE); 0 = the fleet. Set to the tree size so the read
	# set is not a fleet-sized hot set.
	[ValidateRange(0, 2000000000)][int] $ReadKeySpace = 0,
	# In-producer tree-size ladder (BENCH_TREE_SIZE_LADDER): a comma-separated,
	# strictly ascending list of tree sizes. The producer grows one tree to
	# each size in turn and runs a -DurationSec read measurement after each,
	# all in one execution, so the silos stay warm between rungs. Supersedes
	# -PreseedKeyCount, -PreseedStartOffset, -PreseedSkip and -ReadKeySpace.
	[string] $TreeSizeLadder = '',
	# Fail a preseed only when no chunk lands for this long (BENCH_PRESEED_STALL_SEC);
	# 0 keeps the scaled wall-clock budget. With it set, the execution ceiling
	# assumes the seed sustains at least -PreseedKeysPerSecFloor keys/s.
	[ValidateRange(0, 86400)][int] $PreseedStallSec = 0,
	[ValidateRange(10, 100000)][int] $PreseedKeysPerSecFloor = 1000,
	[switch] $DeferHarvest,
	[switch] $KeyGrowth,
	[switch] $RawSiloDiagnostics
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

. (Join-Path $PSScriptRoot 'aca-common.ps1')

# Validate the ladder before anything bills; the producer re-validates it.
$ladderRungs = @()
if ($TreeSizeLadder) {
	if ($WorkloadMode -notin @('get-point', 'get-many')) { throw "-TreeSizeLadder needs a read workload (get-point or get-many), not $WorkloadMode." }
	$ladderRungs = @($TreeSizeLadder -split ',' | ForEach-Object { $_.Trim() } | Where-Object { $_ } | ForEach-Object {
		$n = 0
		if (-not [int]::TryParse($_, [ref]$n) -or $n -le 0) { throw "-TreeSizeLadder entry '$_' is not a positive integer." }
		$n
	})
	for ($i = 1; $i -lt $ladderRungs.Count; $i++) {
		if ($ladderRungs[$i] -le $ladderRungs[$i - 1]) { throw '-TreeSizeLadder must be strictly ascending.' }
	}
}
$ladderEnv = $ladderRungs -join ','

$ctx = Read-AcaContext -NamePrefix $NamePrefix
if (-not $TreeId) { $TreeId = "l3-$WorkloadMode-n$SiloCount-$(Get-Date -Format 'yyyyMMdd-HHmmss')" }

# Fail before anything bills if the rig cannot back the requested account
# count: the silos and producer would otherwise clamp it silently and the cell
# would run on fewer accounts than it is labelled with.
$walExtraAccounts = @(Get-AcaContextWalExtraAccounts -Context $ctx)
if ($WalAccounts - 1 -gt $walExtraAccounts.Count) {
	throw "-WalAccounts $WalAccounts needs $($WalAccounts - 1) extra WAL account(s), but rig $NamePrefix has $($walExtraAccounts.Count). Re-run deploy-aca.ps1 -NamePrefix $NamePrefix -ReuseRg -SkipImageBuild -WalAccountCount $WalAccounts."
}

# One ClusterId per cohort. Azure Table membership partitions by ClusterId and
# Orleans only reaps defunct rows after DefunctSiloExpiration (7 days by default),
# so a shared id accumulates every prior cohort's silo rows in one partition - and
# worse, a cohort that starts while the previous ACA revision is still retiring
# reads those already-killed silos as Active and must probe each to timeout before
# membership settles. That is what stalls warm-up past its budget and wedges a
# cohort. A fresh id hands each cohort an empty partition, so a retiring revision
# is simply invisible to it. Derived from TreeId so the cluster stays greppable
# back to its tree; both silo and producer must be given the same value.
$ClusterId = "azure-throughput-$TreeId"
# A reused tree (-ResetStorage:$false, the tree-size ladder) keeps its TreeId
# across cohorts, so the ClusterId also needs a per-cohort stamp to stay fresh.
if (-not $ResetStorage) { $ClusterId += "-$((Get-Date).ToUniversalTime().ToString('MMddHHmmss'))" }

$runRoot = Get-AcaRunRoot
$logStem = if ($CohortTag) { "$NamePrefix.n$SiloCount.$WorkloadMode.$CohortTag" } else { "$NamePrefix.n$SiloCount.$WorkloadMode" }
$logPath = Join-Path $runRoot "$logStem.log"

# Derive the per-cohort values from the per-silo rung.
$VehicleCount = $VehiclesPerSilo * $SiloCount
$FlushConcurrency = $FlushConcurrencyPerSilo * $SiloCount
# The point modes fan each flush slot out into this many concurrent calls. It
# is deliberately the PER-SILO bound, not the cohort bound: slots already
# scale with N, so a cohort-sized fan-out would make the in-flight call count
# (FlushConcurrencyPerSilo x N)^2 and per-silo demand would grow with N.
$PointFanOut = $FlushConcurrencyPerSilo
$ClientCount = [Math]::Min(64, $ClientsPerSilo * $SiloCount)

Write-Host "[cohort] n=$SiloCount workload=$WorkloadMode duration=${DurationSec}s tree=$TreeId" -ForegroundColor Cyan
Write-Host "[cohort] offered vehicles=$VehicleCount tickHz=$TickHz (=$($VehicleCount * $TickHz) keys/s) shards=$ShardCount flushConcurrency=$FlushConcurrency pointFanOut=$PointFanOut clients=$ClientCount" -ForegroundColor DarkGray

if ($ResetStorage) {
	# Parking first is what makes the delete safe: no live silo may hold a
	# table open. Idempotent when the previous cohort's finally already
	# parked the app.
	Set-AcaSiloCount -Context $ctx -Count 0 -TimeoutSec 300 | Out-Null
	Reset-AcaBenchTables -Context $ctx -Keep @('OrleansSiloInstances') | Out-Null
	# Every extra account, not only the ones this cohort uses: an earlier
	# cohort with more accounts may have left tables on the others.
	foreach ($extra in $walExtraAccounts) {
		Reset-AcaBenchTables -Context $ctx -StorageAccount ([string]$extra.name) -Keep @() | Out-Null
	}
	$tableStamp = (Get-Date).ToUniversalTime().ToString('yyyyMMddHHmmss')
	if (-not $PSBoundParameters.ContainsKey('WalTable')) { $WalTable = "Wal$tableStamp" }
	if (-not $PSBoundParameters.ContainsKey('GrainStateTable')) { $GrainStateTable = "Gs$tableStamp" }
}
Write-Host "[cohort] walTable=$WalTable grainStateTable=$GrainStateTable resetStorage=$ResetStorage" -ForegroundColor DarkGray

# Per-cell silo configuration. BENCH_SHARD_COUNT stays 0 on every silo: in a
# multi-replica cluster all N would race the same reshard and each would hold
# its listener until the migration finished. The producer performs the single
# reshard instead.
$siloEnv = @(
	"BENCH_TREE_ID=$TreeId",
	"BENCH_WAL_TABLE=$WalTable",
	"BENCH_LEAF_STORAGE_TABLE=$GrainStateTable",
	"BENCH_WORKLOAD_MODE=$WorkloadMode",
	"BENCH_BATCH_SIZE=$BatchSize",
	"BENCH_FLUSH_MS=$FlushMs",
	"BENCH_FLUSH_CONCURRENCY=$FlushConcurrency",
	"BENCH_POINT_FANOUT=$PointFanOut",
	"BENCH_WAL_PARTITIONS=$WalPartitions",
	"BENCH_WAL_ACCOUNTS=$WalAccounts",
	"BENCH_VEHICLE_COUNT=$VehicleCount",
	# Silo-side too: the inner hops (LatticeGrain -> shard -> leaf -> WAL)
	# are silo-to-silo in a multi-silo cluster, so leaving these at the 30s
	# default would time out the fan-out even when the client is patient.
	"BENCH_RESPONSE_TIMEOUT_SEC=$ResponseTimeoutSec",
	# The replay admission gate's bound is (depth x ceiling), and the ceiling
	# is derived from this silo's own CPU grant: 4 vCPU on ACA Consumption
	# gives 4 permits, so the default depth of 4 admits 16 concurrently
	# replaying activations. A cohort opens against a cold 64-shard tree and
	# the warm-up needs every shard root live at once, which exceeds that
	# bound on any N we measure and refuses the warm-up outright. The gate
	# reserves capacity for foreground readers queueing behind a background
	# walk; the bench has no foreground reader, so there is nothing to
	# protect. Raising it is the remediation the exception itself names.
	"BENCH_WAL_REPLAY_QUEUE_DEPTH=$WalReplayQueueDepth",
	# (#3348) Stated explicitly so the cohort's configuration is in its own
	# env rather than implicit in the silo binary's defaults. 0 = infinite.
	"BENCH_SET_MANY_FANOUT_BUDGET_SEC=$SetManyFanOutBudgetSec",
	"BENCH_WAL_ADMISSION_CALL_BUDGET_SEC=$WalAdmissionCallBudgetSec",
	"BENCH_TX_REGISTRY_SHARDS=$TxRegistryShards",
	"BENCH_CLUSTER_ID=$ClusterId",
	# (#3348) Every silo holds its warm-up until its cluster manifest lists
	# all $SiloCount silos. Ungated, the first silo to warm up did so while
	# the cluster was still forming and pinned every shard root and WAL
	# partition onto the first two silos to join, so an N=8 cell measured N=2.
	"BENCH_EXPECTED_SILOS=$SiloCount",
	'BENCH_SHARD_COUNT=0',
	'BENCH_CLUSTERING=azuretable',
	'BENCH_INGEST_MODE=cluster',
	'BENCH_TOTAL_DURATION_SEC=0'
)

# (#3396) Only pinned when explicitly requested, so an ordinary sweep measures
# the shipping default rather than a value this script chose. The control arm
# passes 0 to reproduce pre-#3396 behaviour.
if ($WalAppendCoalescingInFlightThreshold -ge 0) {
	$siloEnv += "BENCH_WAL_APPEND_COALESCING_IN_FLIGHT_THRESHOLD=$WalAppendCoalescingInFlightThreshold"
}

if ($WalBatchedSingleEntryAppends -ge 0) {
	$siloEnv += "BENCH_WAL_BATCHED_SINGLE_ENTRY_APPENDS=$WalBatchedSingleEntryAppends"
}

if ($WalMergeConcurrentDispatches -ge 0) {
	$siloEnv += "BENCH_WAL_MERGE_CONCURRENT_DISPATCHES=$WalMergeConcurrentDispatches"
}

# (#3576) Only pinned when explicitly requested, so the pin store runs its
# shipping layout on an ordinary sweep.
if ($WalMaterialiserPinBuckets -ge 1) {
	$siloEnv += "BENCH_WAL_MATERIALISER_PIN_BUCKETS=$WalMaterialiserPinBuckets"
}

# (#3402) Same treatment: only pinned when explicitly requested. 0 selects the
# pre-#3402 release-everything control arm.
if ($WalSaturationAcuteOnly -ge 0) {
	$siloEnv += "BENCH_WAL_SATURATION_ACUTE_ONLY=$WalSaturationAcuteOnly"
}
if ($WalSaturationRecoveryReleaseBatch -ge 0) {
	$siloEnv += "BENCH_WAL_SATURATION_RECOVERY_RELEASE_BATCH=$WalSaturationRecoveryReleaseBatch"
}

foreach ($kv in $ExtraSiloEnv) {
	if ($kv -notmatch '^[A-Z0-9_]+=') { throw "ExtraSiloEnv entry '$kv' is not NAME=value." }
	$siloEnv += $kv
}

$startedUtc = (Get-Date).ToUniversalTime()
$execName = $null

try {
	Write-Host '[cohort] applying silo configuration' -ForegroundColor DarkGray
	# Env vars and replica count go in ONE update, so each cohort mints exactly
	# one revision. See Set-AcaSiloCount.
	Set-AcaSiloCount -Context $ctx -Count $SiloCount -EnvVars $siloEnv | Out-Null

	# Capture the revision this cohort's silos run under. Superseded
	# revisions from earlier cohorts linger in Log Analytics forever and
	# emit identical line shapes, so pinning the silo harvest to this
	# revision is the only filter that positively identifies this cohort's
	# replica set. See Get-AcaActiveSiloRevision.
	$siloRevision = Get-AcaActiveSiloRevision -Context $ctx
	if (-not $siloRevision) {
		# Get-AcaSiloLog refuses an unpinned diagnostic harvest, so a missing
		# revision used to surface only after the whole cohort had run and
		# billed N replicas. Fail before the producer starts instead.
		throw "[cohort] could not resolve the active silo revision of $($ctx.siloApp) after scaling to $SiloCount; the silo harvest cannot be pinned to this cohort."
	}
	Write-Host "[cohort] silo revision=$siloRevision" -ForegroundColor DarkGray

	# Replicas reporting Running is necessary but not sufficient: a silo is
	# only useful once it has written itself into the clustering table and
	# joined. Starting the producer against a half-formed cluster would
	# measure fewer silos than the cell claims, which corrupts the very
	# relationship the sweep exists to plot.
	Write-Host "[cohort] settling ${SettleSec}s for cluster membership" -ForegroundColor DarkGray
	Start-Sleep -Seconds $SettleSec

	$prodEnv = @(
		'BENCH_PRODUCER_MODE=orleans-client',
		"BENCH_TREE_ID=$TreeId",
		"BENCH_WORKLOAD_MODE=$WorkloadMode",
		"BENCH_DURATION_SEC=$DurationSec",
		"BENCH_VEHICLE_COUNT=$VehicleCount",
		"BENCH_TICK_HZ=$TickHz",
		"BENCH_BATCH_SIZE=$BatchSize",
		"BENCH_FLUSH_MS=$FlushMs",
		"BENCH_FLUSH_CONCURRENCY=$FlushConcurrency",
		"BENCH_POINT_FANOUT=$PointFanOut",
		"BENCH_WAL_PARTITIONS=$WalPartitions",
		# The producer spreads the warmed tree's WAL partitions across this
		# many accounts (BenchWalPlacement); the URI list only bounds the count.
		"BENCH_WAL_ACCOUNTS=$WalAccounts",
		"BENCH_SHARD_COUNT=$ShardCount",
		"BENCH_CLIENT_COUNT=$ClientCount",
		"BENCH_GENERATOR_PARALLELISM=$GeneratorParallelism",
		"BENCH_INFLIGHT_TAIL_BUDGET_SEC=$InFlightTailBudgetSec",
		"BENCH_RESPONSE_TIMEOUT_SEC=$ResponseTimeoutSec",
		# Wall-clock ceiling on the producer's warm-up retry loop. The attempt
		# cap alone cannot bound it: a warm-up that keeps hitting the client
		# response timeout costs attempts x ResponseTimeoutSec, which is over
		# half an hour at the defaults, with billable replicas up the whole
		# time and nothing in the job status to distinguish it from progress.
		# A healthy warm-up here takes about a second, so this only ever fires
		# on the pathological case.
		"BENCH_WARMUP_BUDGET_SEC=$WarmUpBudgetSec",
		# Must match the silo's value exactly, or the client joins an empty
		# membership partition and finds no gateway.
		"BENCH_CLUSTER_ID=$ClusterId"
	)
	# Always set (0 when unused): the job keeps env between executions, so an
	# unset variable would inherit the previous cohort's value.
	$prodEnv += @(
		"BENCH_PRESEED_KEY_COUNT=$PreseedKeyCount",
		"BENCH_PRESEED_START_OFFSET=$PreseedStartOffset",
		"BENCH_PRESEED_SKIP=$(if ($PreseedSkip) { '1' } else { '0' })",
		"BENCH_READ_KEY_SPACE=$ReadKeySpace",
		"BENCH_TREE_SIZE_LADDER=$ladderEnv",
		"BENCH_PRESEED_STALL_SEC=$PreseedStallSec",
		"BENCH_KEY_GROWTH=$(if ($KeyGrowth) { '1' } else { '0' })"
	)
	if ($walExtraAccounts.Count -gt 0) {
		$prodEnv += "BENCH_WAL_EXTRA_ACCOUNT_URIS=$(@($walExtraAccounts | ForEach-Object { [string]$_.tableUri }) -join ';')"
	}

	# Derive the ceiling from the budgets the producer actually runs under
	# rather than a flat constant. A cohort legitimately spends, in series:
	# a reshard (up to one response timeout), a warm-up retry loop (up to
	# its wall-clock budget), the measurement window, and the in-flight
	# drain. A constant smaller than that sum stops a *healthy* job partway
	# and reports it as a failure, which is the worst possible outcome -
	# the cell is lost and the log says the producer died rather than that
	# the harness killed it. The slack absorbs container start and the
	# preseed pass; a read cohort's preseed budget grows with its key count
	# (BenchPreseed.BudgetFor: max(300 s, 1 s per 1,000 keys)), so the slack
	# grows by the same excess over 300 s.
	$preseedExtraSec = 0
	if ($WorkloadMode -in @('get-point', 'get-many') -and -not $PreseedSkip) {
		$seedKeys = if ($PreseedKeyCount -gt 0) { [math]::Max(0, $PreseedKeyCount - $PreseedStartOffset) } else { $VehicleCount }
		$preseedExtraSec = [math]::Max(0, [math]::Ceiling($seedKeys / [double]$PreseedKeysPerSecFloor) - 300)
	}
	$executionCeilingSec = $DurationSec + $WarmUpBudgetSec + $ResponseTimeoutSec + $InFlightTailBudgetSec + 300 + $preseedExtraSec
	if ($ladderRungs.Count -gt 0) {
		# Every rung runs a segment seed under its own scaled budget, then a
		# full measurement window and its drain tail.
		$ladderSec = 0
		$prev = 0
		foreach ($rung in $ladderRungs) {
			$ladderSec += [math]::Max(300, [math]::Ceiling(($rung - $prev) / [double]$PreseedKeysPerSecFloor)) + $DurationSec + $InFlightTailBudgetSec + 120
			$prev = $rung
		}
		$executionCeilingSec = $WarmUpBudgetSec + $ResponseTimeoutSec + 300 + $ladderSec
	}
	Invoke-Az (@(
		'containerapp', 'job', 'update',
		'--name', $ctx.producerJob, '--resource-group', $ctx.resourceGroup,
		# The job's replica timeout must cover the ceiling, or a long tree-size
		# seed is killed by the platform before the harness gives up on it.
		'--replica-timeout', [string][math]::Min(86400, [math]::Max(3600, $executionCeilingSec)),
		'--set-env-vars') + $prodEnv + @('-o', 'none')) -TransientRetries 3 | Out-Null

	Write-Host '[cohort] starting producer job' -ForegroundColor Cyan
	# Not Invoke-Az -TransientRetries: a start is not idempotent. A transient
	# CLI fault is reconciled against the execution list instead (see
	# Start-AcaJobExecution in aca-common.ps1).
	$execName = Start-AcaJobExecution -Context $ctx
	Write-Host "[cohort] execution=$execName" -ForegroundColor DarkGray

	$state = Wait-AcaJobExecution -Context $ctx -ExecutionName $execName -TimeoutSec $executionCeilingSec
	Write-Host "[cohort] execution finished: $state" -ForegroundColor DarkGray
	$producerEndUtc = (Get-Date).ToUniversalTime()

	# Park the silos BEFORE harvesting. The producer has exited, so nothing
	# the silos do from here on is measured, while the harvest below waits on
	# Log Analytics ingestion for up to seven minutes. Waiting with N replicas
	# still up made that ingestion lag the single largest line in a sweep's
	# compute bill. The lines already written to stdout are shipped by the
	# platform's log agent whether or not the replica is still alive, and the
	# harvest is pinned to $siloRevision, so parking early loses nothing. The
	# finally below still parks unconditionally for the failure paths.
	try { Set-AcaSiloCount -Context $ctx -Count 0 -TimeoutSec 300 | Out-Null }
	catch { Write-Warning "[cohort] early park failed ($_); the finally block will retry" }

	# Everything from here on - the Log Analytics harvest, storage metrics,
	# grading and the cohort log - reads only what this descriptor pins (the
	# execution name, the silo revision, the window), so it can run now or,
	# with -DeferHarvest, while the caller's next cohort runs.
	$pending = [ordered]@{
		namePrefix      = $NamePrefix
		siloCount       = $SiloCount
		workloadMode    = $WorkloadMode
		durationSec     = $DurationSec
		treeId          = $TreeId
		executionName   = $execName
		executionState  = $state
		startedUtc      = $startedUtc.ToString('o')
		producerEndUtc  = $producerEndUtc.ToString('o')
		siloRevision    = $siloRevision
		logPath         = $logPath
		freezeWedgeSec  = $FreezeWedgeSec
		walAccounts     = $WalAccounts
		rawDiagnostics  = [bool]$RawSiloDiagnostics
		storageAccounts = @(Get-AcaCohortStorageAccounts -Context $ctx -WalAccounts $WalAccounts | ForEach-Object { [ordered]@{ name = $_.Name; role = $_.Role } })
	}
	$pendingPath = "$logPath.pending.json"
	$pending | ConvertTo-Json -Depth 5 | Set-Content -Path $pendingPath -Encoding utf8

	if ($DeferHarvest) {
		Write-Host "[cohort] harvest deferred: complete-cohort-aca.ps1 -PendingHarvestPath $pendingPath" -ForegroundColor DarkGray
		[pscustomobject]@{
			NamePrefix         = $NamePrefix
			SiloCount          = $SiloCount
			WorkloadMode       = $WorkloadMode
			TreeId             = $TreeId
			DurationSec        = $DurationSec
			ExecutionName      = $execName
			ExecutionState     = $state
			LogPath            = $logPath
			PendingHarvestPath = $pendingPath
		}
	} else {
		& (Join-Path $PSScriptRoot 'complete-cohort-aca.ps1') -PendingHarvestPath $pendingPath
	}
}
finally {
	# Unconditional. A cohort that threw still leaves N billed replicas up,
	# and the operator is asleep.
	try { Set-AcaSiloCount -Context $ctx -Count 0 -TimeoutSec 300 | Out-Null }
	catch { Write-Warning "[cohort] scale-to-zero FAILED: $_ - check: az containerapp show -n $($ctx.siloApp) -g $($ctx.resourceGroup)" }
}
