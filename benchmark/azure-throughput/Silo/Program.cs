// Azure throughput benchmark harness - single-silo lattice host.
//
// Listens on a TCP port for newline-delimited JSON `VehicleTelemetryEvent` records, batches
// them, and writes each batch into a single lattice tree backed by the Azure Table WAL
// storage provider (managed identity to the configured storage account).
//
// Reports "ops/sec" to stdout once per second so the systemd-journald
// log is the canonical result surface.
//
// Environment variables:
//   BENCH_STORAGE_URI       https://{account}.table.core.windows.net  (required for managed identity)
//   BENCH_STORAGE_CONN      connection string fallback (optional, overrides BENCH_STORAGE_URI when set)
//   BENCH_WAL_TABLE         WAL table name (default OrleansLatticeWal)
//   BENCH_TREE_ID           lattice tree id. Default is "azure-throughput-{utc-yyyyMMdd-HHmmss}"
//                           which rotates per silo restart - the Azure Tables WAL keeps
//                           every run's rows under their own partition-key namespace
//                           (`_m_|{treeId}|{shardIndex}`), so a previous run's offsets
//                           never bias the next run's WalShardGrain activation cost.
//                           Set explicitly to pin a stable id (e.g. for cross-run replay
//                           testing) - that re-uses the existing rows.
//   BENCH_TCP_PORT          TCP listen port (default 7000)
//   BENCH_BATCH_SIZE        SetManyAsync batch size (default 4096 - sized so the 64-way
//                           shard/leaf/WAL fan-out still leaves ~64 entries per WAL
//                           partition transaction, giving phase-2 coalescing real
//                           work to do)
//   BENCH_FLUSH_MS          max flush latency in ms (default 50)
//   BENCH_FLUSH_CONCURRENCY max in-flight SetManyAsync calls (default 8 - matches the
//                           WalPartitions/WalMaxPendingBatches window so the pipelined
//                           phase-2 path always has a batch N+1 in flight to overlap
//                           with batch N's phase 2. Drop to 1 for diagnostic A/B runs
//                           that isolate leaf-mailbox queueing from per-leaf-turn
//                           Azure Tables RTT cost.)
//   BENCH_WAL_PARTITIONS    WAL partitions per tree (defaults to LatticeOptions
//                           .DefaultWalPartitions so the bench harness tracks the
//                           shipping default automatically). Matches flush concurrency
//                           so parallel SetManyAsync flushes fan out across distinct
//                           WAL grains and therefore distinct Azure Tables manifest
//                           partitions.
//   BENCH_SET_MANY_FANOUT_BUDGET_SEC
//                           Seconds LatticeGrain.SetManyAsync may spend awaiting its
//                           per-shard fan-out before refusing the call with
//                           LatticeSaturatedException (SetManyFanOut). Defaults to the
//                           library default (30 s). Set 0 for infinite, to reproduce
//                           the pre-10.0 unbounded shape.
//   BENCH_WAL_ADMISSION_CALL_BUDGET_SEC
//                           Seconds one top-level call may spend waiting at the WAL
//                           admission saturation gate, summed across every append and
//                           every retry layer (WalAdmissionSaturationCallBudget).
//                           Defaults to the library default (15 s). Set 0 for
//                           infinite, to reproduce the pre-10.0 shape in which the
//                           three nested retry layers each open a fresh per-append
//                           budget (the #3348 multiplication).
//   BENCH_WAL_APPEND_COALESCING_IN_FLIGHT_THRESHOLD
//                           In-flight flush depth at or above which an arriving
//                           batch's final entry stops kicking its own flush, so
//                           small fanned-out slices accumulate into the next
//                           flush window instead of each paying a round trip
//                           (defaults to
//                           LatticeOptions.DefaultWalAppendCoalescingInFlightThreshold
//                           so the harness tracks the shipping default). 0
//                           disables coalescing and restores the historical
//                           unconditional kick - use it as the control arm of a
//                           sweep. The shipping default was chosen on the
//                           fan-out arithmetic (#3396) and needs measuring.
//   BENCH_ASYNC_LEAF_SPLIT_COMPLETION
//                           Whether a point write that leaves a leaf over capacity
//                           under concurrent load is acknowledged before the leaf
//                           divides (LatticeOptions.AsyncLeafSplitCompletion,
//                           defaulting to the library default, true). 0 divides
//                           inside every write, the control arm of the #5847 A/B
//                           on one build.
//   BENCH_WAL_BATCHED_SINGLE_ENTRY_APPENDS
//                           Routes a bulk WAL append carrying exactly one entry
//                           through the interleaving batched grain method rather
//                           than the exclusive-turn singular overload (defaults
//                           to LatticeOptions.DefaultWalBatchedSingleEntryAppends,
//                           i.e. true / the batched path). Under a wide
//                           fan-out the per-leaf slice is one entry, so the
//                           exclusive turn holds the partition for a whole
//                           provider round trip and pins batch occupancy at 1,
//                           which also makes the coalescing threshold above
//                           unreachable. Set to 0 for the control arm of the
//                           #3408 A/B; leave unset for the fix arm.
//   BENCH_WAL_MERGE_CONCURRENT_DISPATCHES
//                           Whether a silo's concurrent batch dispatches to one
//                           WAL partition share an admission slot and a grain
//                           call once every slot is in use (defaults to
//                           LatticeOptions.DefaultWalMergeConcurrentDispatches,
//                           i.e. true). Set to 0 for the control arm, in which
//                           every per-leaf, per-partition dispatch holds a slot
//                           of its own.
//   BENCH_WAL_MATERIALISER_PIN_BUCKETS
//                           Floor on the durable WAL materialiser pin buckets
//                           per pin shard (defaults to
//                           LatticeOptions.DefaultWalMaterialiserPinBuckets, i.e.
//                           1). The store splits itself above the floor once a
//                           slot outgrows its byte budget (#3576), so the default
//                           is safe for a large preseed; raise it only to start
//                           from a wider layout for an A/B.
//   BENCH_WAL_MAX_PENDING_BATCHES
//                           Per-WalShardGrain pipeline depth (defaults to
//                           LatticeOptions.DefaultWalMaxPendingBatches so the bench
//                           harness tracks the shipping default automatically). Drop
//                           to 1 for the historical single-in-flight-per-partition
//                           shape (strict ordering against the provider; no pipeline
//                           depth). Raising in combination with a matching
//                           BENCH_FLUSH_CONCURRENCY lift can saturate a single Azure
//                           Tables Standard storage account (~2,500 ops/sec/account)
//                           and surface as 429 throttling - see
//                           docs/lattice/wal-tuning.md.
//   BENCH_SHARD_COUNT       Override the tree's physical shard count at startup via
//                           ILattice.ReshardAsync. 0 = keep the library default (64).
//                           Notes: (a) against a populated tree a larger target grows
//                           it and a smaller one starts an online shrink; (b) against a
//                           freshly-registered/empty tree any target works via the
//                           empty-tree fast-path and returns synchronously; (c) the
//                           harness polls IsReshardCompleteAsync before opening the TCP
//                           listener so writes never race a still-running migration.
//   BENCH_PIPELINE_PHASE2   Set to 1 to enable AzureTableWalStorageOptions.
//                           PipelinePhaseTwoCommits, which overlaps phase 2 of batch N
//                           with phase 0+1 of batch N+1 on the same shard. Halves the
//                           steady-state request-path latency under WalMaxPendingBatches=1
//                           and lets the PhaseTwoWorker's coalescing window actually
//                           collapse multiple commits into one Azure Tables transaction.
//                           Default inherits AzureTableWalStorageOptions
//                           .DefaultPipelinePhaseTwoCommits (off): on can lose
//                           acknowledged writes (issue #7016).
//   BENCH_WAL_PHASE2_COALESCING_WINDOW_MS
//                           AzureTableWalStorageOptions.PhaseTwoCoalescingWindow in ms.
//                           Default inherits AzureTableWalStorageOptions
//                           .DefaultPhaseTwoCoalescingWindow (5 ms). Set to 0 for
//                           drain-on-first-signal, or another small positive value
//                           (below the observed phase-2 commit duration p50) to let the
//                           per-shard PhaseTwoWorker wait briefly after the first arrival
//                           so additional commits coalesce into the same Azure Tables
//                           transaction.
//   BENCH_REPORT_SEC        stdout report interval in seconds (default 1)
//   BENCH_METRICS_DUMP_SEC  opt-in cadence (seconds; default 0, off) for
//                           [silo:metrics] lines: the cumulative total of
//                           every orleans.lattice counter (a histogram's
//                           call count) per low-cardinality tag set, printed
//                           when it changed and once more at shutdown
//                           (issue #6902).
//   BENCH_STORAGE_CENSUS_SEC
//                           opt-in cadence (seconds; default 0, off) for
//                           [silo:storage] lines: every WAL and grain-state
//                           storage call timed as its caller sees it, by
//                           account, table, operation and source (#6917;
//                           see StorageCallCensus.cs).
//   BENCH_ESTATE_MAINTENANCE, BENCH_WAL_GC_INTERVAL_SEC, BENCH_WAL_GC_MIN_INTERVAL_SEC,
//   BENCH_WAL_GC_STARTUP_DELAY_SEC, BENCH_STORAGE_USAGE_POLL_SEC,
//   BENCH_LEAF_COVERAGE_LAG_SEC, BENCH_LEAF_CHECKPOINT_STALL_CHECK_SEC,
//   BENCH_TOMBSTONE_GRACE_SEC
//                           background maintenance cadences (#6917); unset
//                           keeps each library default, 0 disables one, and
//                           BENCH_ESTATE_MAINTENANCE=off disables them all.
//   BENCH_ESTATE_LOAD_SHEDDING
//                           1/0 sets LatticeOptions.EstateLoadSheddingEnabled
//                           (epic #6907); unset keeps the library default (on).
//   BENCH_PHASEA_REPORT_SEC stdout cadence for the Phase A diagnostic
//                           reporter (default 10). Set to 0 to disable
//                           the reporter entirely. Emits one
//                           [phaseA] line per (instrument, tree, shard,
//                           phase, status) tuple per cadence tick,
//                           carrying p50/p90/p99/count/min/max over the
//                           preceding window. performance-report.ps1
//                           (Read-SiloLogStats) reads these lines for its
//                           per-call quantile cells, attributing
//                           caller-visible append latency to grain-side
//                           queueing vs storage-provider commit time.
//   BENCH_EXPECTED_SILOS    Silo count each silo waits for in its cluster manifest
//                           before warming the tree up (default 0 = no gate). The
//                           multi-silo rig sets it to the cohort's replica count so
//                           warm-up cannot place the hot grains on a partial cluster
//                           (#3348). BENCH_WARMUP_GATE_TIMEOUT_SEC (default 300)
//                           bounds the wait; BENCH_WARMUP_GATE_SETTLE_SEC (default 5)
//                           is the extra delay after the count is reached.
//   BENCH_TOTAL_DURATION_SEC
//                           Server-side watchdog. After this many seconds the silo
//                           triggers a graceful host shutdown so the systemd unit
//                           transitions to inactive even if the local cohort runner
//                           that orchestrated the run has died. 0 disables the
//                           watchdog. Default 600 (10 minutes) - well above the
//                           harness's nominal 120s run so a normal client-driven stop
//                           still wins the race, while a runaway run cannot burn paid
//                           Azure compute indefinitely.
//   BENCH_RESPONSE_TIMEOUT_SEC
//                           Orleans Silo+Client ResponseTimeout in seconds (default 30,
//                           matches the Orleans default). U9p step 8c-b-i probe lever:
//                           lifts the caller-side timeout on ILattice.SetManyAsync so a
//                           slow worst-partition flush no longer triggers Orleans's
//                           TimeoutException and the producer's reconnect/retransmit
//                           storm. Disambiguates whether the post-timeout retry storm
//                           is itself a throughput multiplier on top of provider-tail
//                           latency. Applied to both SiloMessagingOptions and
//                           ClientMessagingOptions so in-silo TcpIngestService callers
//                           see the same lift.
//   BENCH_LEAF_STORAGE_KIND IGrainStorage implementation used for the lattice
//                           leaf/internal/atomic grain checkpoints. Allowed values:
//                             "azure" (default) - production-shape Azure Table grain
//                                                 storage (Microsoft.Orleans.Persistence
//                                                 .AzureStorage). Reuses BENCH_STORAGE_URI
//                                                 / BENCH_STORAGE_CONN; writes to the
//                                                 table named by BENCH_LEAF_STORAGE_TABLE
//                                                 (default "OrleansLatticeGrainState").
//                                                 This is what a real production host
//                                                 would wire; the benchmark uses it as
//                                                 the baseline so durable-storage cost
//                                                 stays on the critical path.
//                             "memory"          - Orleans.Persistence.Memory. Kept as a
//                                                 diagnostic-only lever; ships with
//                                                 NumStorageGrains=10 by default, which
//                                                 became the chokepoint in step 8c-c-i
//                                                 (2074 "Unable to create local
//                                                 activation" rejections). Useful for
//                                                 isolating in-process latency from
//                                                 durable-IO latency in a controlled A/B.
//                             "null"            - benchmark-only NullGrainStorage that
//                                                 no-ops every WriteStateAsync /
//                                                 ReadStateAsync. Diagnostic lever from
//                                                 step 8c-c-ii Run B; removes persistence
//                                                 entirely so the WAL's true ceiling
//                                                 becomes visible. NOT production-shape.
//   BENCH_LEAF_STORAGE_TABLE Azure Table name for the leaf/internal/atomic grain
//                           checkpoints (default "OrleansLatticeGrainState"). Only
//                           consulted when BENCH_LEAF_STORAGE_KIND=azure.
//   BENCH_GRAIN_STATE_CONN  Optional connection string for the grain-state table
//                           (BENCH_LEAF_STORAGE_KIND=azure only). Unset keeps grain
//                           state on BENCH_STORAGE_CONN / BENCH_STORAGE_URI. The local
//                           multi-silo rig (benchmark/multi-silo-local) sets it so a
//                           single-threaded Azurite never carries grain state and a
//                           WAL account at once.
//   BENCH_GRAIN_STATE_ACCOUNTS
//                           Number of accounts grain state is spread across (default
//                           1). Above 1, BENCH_GRAIN_STATE_CONN is account 0 and
//                           BENCH_GRAIN_STATE_CONN_<i> names account i; each grain is
//                           routed by its id to one account (ShardedGrainStorage).
//                           The local rig uses it to give grain state several
//                           single-threaded Azurite instances.
//   BENCH_LEAF_STORAGE_NUM_GRAINS
//                           Memory storage NumStorageGrains override (default 0 = keep
//                           the Orleans library default of 10). Only consulted when
//                           BENCH_LEAF_STORAGE_KIND=memory.
//   BENCH_SATURATION_SAMPLE_MS
//                           F-085 WAL saturation sampler tick interval in ms.
//                           Defaults to LatticeOptions.DefaultWalSaturationSampleInterval
//                           (200 ms). Lower values reduce the worst-case
//                           transition latency the bench TCP reader sees
//                           when the silo crosses Saturated, at the cost
//                           of slightly more timer-driven sampler work.
//                           0 explicitly disables the sampler (signal pins
//                           to Healthy and the TCP-read gating in
//                           HandleConnectionAsync becomes a no-op).
//   BENCH_WAL_SATURATION_ACUTE_ONLY
//                           #3348: 1 (rig and library default) sets
//                           LatticeOptions.WalSaturationAcuteOnly so an
//                           admission semaphore at its cap classifies
//                           Throttled rather than Saturated. 0 measures the
//                           historical classification.
//   BENCH_SATURATION_THROTTLED_RATIO
//                           F-085 admission-depth ratio at-or-above which
//                           the saturation signal raises the tree to
//                           Throttled. Defaults to
//                           LatticeOptions.DefaultWalSaturationThrottledRatio
//                           (0.75). Lower the ratio for an earlier-engaging
//                           throttled regime; raise to keep the bench
//                           dispatching at full rate until later in the
//                           saturation episode. Range [0.0, 1.0].
//   BENCH_SATURATION_DISPATCH_TIMEOUT_THRESHOLD
//                           F-085 minimum WalAppendDispatchTimeout trips
//                           per sample window that raise the tree to
//                           Saturated regardless of admission depth.
//                           Defaults to
//                           LatticeOptions.DefaultWalSaturationDispatchTimeoutThreshold
//                           (1). Raise for less aggressive failure-tail
//                           classification (e.g. a noisy storage account
//                           where occasional single trips are expected
//                           without operator concern).

using System.Diagnostics;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Channels;
using Azure.Core.Pipeline;
using Azure.Data.Tables;
using Azure.Identity;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Configuration;
using Orleans.Hosting;
using Orleans.Lattice;
using Orleans.Lattice.Storage.AzureTable;
using Orleans.Serialization;
using VehicleFleetSimulator.Abstractions;
using VehicleFleetSimulator.AzureThroughput.Silo;
using VehicleFleetSimulator.AzureThroughput.Engine;
using static VehicleFleetSimulator.AzureThroughput.Engine.BenchExceptionHelpers;

// Force autoflush on stdout/stderr. When the process is running under
// systemd (or any other process supervisor that redirects stdout to a
// pipe/journal, including Docker), .NET's default `Console.Out` is a
// buffered StreamWriter that does NOT flush on every WriteLine. The
// buffer is ~4 KiB, so periodic single-line progress output (one
// line/sec from the throughput drainer) sits in the buffer for tens of
// seconds before the journal sees it - which looks exactly like a hung
// silo. Wrapping the existing stream in a new StreamWriter with
// AutoFlush=true is the canonical fix and is harmless on Windows/dev runs.
Console.SetOut(new StreamWriter(Console.OpenStandardOutput()) { AutoFlush = true });
Console.SetError(new StreamWriter(Console.OpenStandardError()) { AutoFlush = true });

var storageUri  = Environment.GetEnvironmentVariable("BENCH_STORAGE_URI");
var storageConn = Environment.GetEnvironmentVariable("BENCH_STORAGE_CONN");
var walTable    = Environment.GetEnvironmentVariable("BENCH_WAL_TABLE") ?? "OrleansLatticeWal";
// Auto-rotate the tree id per silo restart so each run gets a fresh
// manifest-key namespace in the persisted WAL table. Lattice grain state
// is memory-backed and resets on restart anyway, but the WAL table is
// Azure-Tables-backed and keeps every previous run's offsets - cross-run
// activation cost would otherwise bias the first ~10s of each new
// benchmark. Operator can pin BENCH_TREE_ID explicitly to opt out.
var treeId      = Environment.GetEnvironmentVariable("BENCH_TREE_ID")
                  ?? $"azure-throughput-{DateTime.UtcNow:yyyyMMdd-HHmmss}";
var tcpPort     = ReadInt("BENCH_TCP_PORT", 7000);
var batchSize   = ReadInt("BENCH_BATCH_SIZE", 4096);
var flushMs     = ReadInt("BENCH_FLUSH_MS", 50);
var flushConcurrency = ReadInt("BENCH_FLUSH_CONCURRENCY", 8);
// BENCH_POINT_FANOUT: per-slot fan-out for the point modes; unset falls back to
// BENCH_FLUSH_CONCURRENCY (in-flight = that bound squared). See IngestSettings.
var pointFanOut = ReadIntAllowZero("BENCH_POINT_FANOUT", 0);
var walPartitions = ReadInt("BENCH_WAL_PARTITIONS", LatticeOptions.DefaultWalPartitions);
var walMaxPending = ReadInt("BENCH_WAL_MAX_PENDING_BATCHES", LatticeOptions.DefaultWalMaxPendingBatches);
var walAppendCoalescing = ReadIntAllowZero("BENCH_WAL_APPEND_COALESCING_IN_FLIGHT_THRESHOLD", LatticeOptions.DefaultWalAppendCoalescingInFlightThreshold);
var walBatchedSingleEntryAppends = ReadBool("BENCH_WAL_BATCHED_SINGLE_ENTRY_APPENDS", LatticeOptions.DefaultWalBatchedSingleEntryAppends);
var asyncLeafSplitCompletion = ReadBool("BENCH_ASYNC_LEAF_SPLIT_COMPLETION", LatticeOptions.DefaultAsyncLeafSplitCompletion);
var walMergeConcurrentDispatches = ReadBool("BENCH_WAL_MERGE_CONCURRENT_DISPATCHES", LatticeOptions.DefaultWalMergeConcurrentDispatches);
var walMaterialiserPinBuckets = ReadInt("BENCH_WAL_MATERIALISER_PIN_BUCKETS", LatticeOptions.DefaultWalMaterialiserPinBuckets);
// BENCH_WAL_REPLAY_QUEUE_DEPTH: the multi-silo (Layer 3) cold start is exactly
// the shape the replay admission gate is sized to refuse, and refusing it here
// is a measurement artefact rather than a finding.
//
// The gate's bound is queueDepthPerPermit x ceiling, where the ceiling is a
// process-wide static derived from this silo's own CPU grant. An ACA silo gets
// 4 vCPU, so the ceiling is 4 permits and the default depth of 4 admits 16
// concurrent replaying activations (12 for a Bulk caller, since the last
// ceiling's worth of slots is reserved for Interactive work). A Layer 3 cohort
// opens against a cold 64-shard tree, so the warm-up needs every shard root
// live at once: 64 activations on one silo, or 32 each across two. Both exceed
// the bound, the warm-up is refused with LatticeSaturatedException, and the
// cohort dies before the measurement window opens.
//
// The reservation the gate is protecting exists to keep a foreground read from
// queueing behind an O(corpus) background walk. The bench has no foreground
// reader - the cold fan-out IS the work - so there is nothing to protect and
// the refusal buys nothing. The exception's own remediation text names this
// option, so raising it is the sanctioned response rather than a workaround.
//
// Default is the library default, so the Layer 1/2 single-silo path, which
// never sets this, reproduces out-of-the-box behaviour exactly. Only Layer 3
// raises it, and the multi-silo document records that it does.
var walReplayQueueDepth = ReadIntAllowZero(
    "BENCH_WAL_REPLAY_QUEUE_DEPTH", LatticeOptions.DefaultWalReplayPermitQueueDepthPerPermit);
// BENCH_SET_MANY_FANOUT_BUDGET_SEC: inherits the library default
// (LatticeOptions.DefaultSetManyFanOutBudget, finite since 10.0, #3386), so the
// rig measures out-of-the-box behaviour. Set the env-var to 0 to select
// Timeout.InfiniteTimeSpan and reproduce the pre-10.0 / pre-#3348 unbounded
// shape.
var setManyFanOutBudgetSec = ReadIntAllowZero(
    "BENCH_SET_MANY_FANOUT_BUDGET_SEC", (int)LatticeOptions.DefaultSetManyFanOutBudget.TotalSeconds);
var setManyFanOutBudget = setManyFanOutBudgetSec <= 0
    ? Timeout.InfiniteTimeSpan
    : TimeSpan.FromSeconds(setManyFanOutBudgetSec);
// BENCH_WAL_ADMISSION_CALL_BUDGET_SEC: inherits the library default
// (LatticeOptions.DefaultWalAdmissionSaturationCallBudget, finite since 10.0,
// #3390). Set the env-var to 0 to select Timeout.InfiniteTimeSpan, where only
// the per-append WalAdmissionSaturationWaitBudget applies and the three nested
// retry layers each buy a fresh one - the multiplication #3348's remedy 3
// names ("10488ms of that was saturation back-off" against a 5s budget).
var walAdmissionCallBudgetSec = ReadIntAllowZero(
    "BENCH_WAL_ADMISSION_CALL_BUDGET_SEC", (int)LatticeOptions.DefaultWalAdmissionSaturationCallBudget.TotalSeconds);
var walAdmissionCallBudget = walAdmissionCallBudgetSec <= 0
    ? Timeout.InfiniteTimeSpan
    : TimeSpan.FromSeconds(walAdmissionCallBudgetSec);
// BENCH_TX_REGISTRY_SHARDS (#3501): saga decision registry shards per tree.
// The library default of 1 keeps the unsharded, rolling-upgrade-safe layout;
// the rig sets it from run-cohort-aca.ps1 -TxRegistryShards (default 8) so the
// sharded ceiling is what an atomic cohort measures. Read from the global
// options, so it is applied in the unnamed ConfigureLattice block below.
var txRegistryShards = Math.Clamp(
    ReadInt("BENCH_TX_REGISTRY_SHARDS", LatticeOptions.DefaultTxRegistryShardCount),
    1,
    LatticeOptions.MaxTxRegistryShardCount);
// Multi-account WAL fan-out (experiment knobs). BENCH_WAL_EXTRA_ACCOUNT_URIS is
// a ';'-delimited list of additional storage-account table endpoints wired in
// by update.ps1 (accounts 1..N-1; account 0 is BENCH_STORAGE_URI). Each becomes
// a keyed WAL provider acct1, acct2, ... BENCH_WAL_ACCOUNTS selects how many
// accounts (including the default at index 0) the tree's WAL partitions are
// spread across before load. Clamped to the number actually provisioned, so an
// over-specified arm degrades to "use all available" rather than failing.
var walExtraAccountUris = (Environment.GetEnvironmentVariable("BENCH_WAL_EXTRA_ACCOUNT_URIS") ?? string.Empty)
    .Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
var walAccountsRequested = ReadInt("BENCH_WAL_ACCOUNTS", 1);
var walAccounts = Math.Clamp(walAccountsRequested, 1, 1 + walExtraAccountUris.Length);
// Connection-REUSE transport (cloud-NAT socket hygiene; originally
// attributed to ACI but the same long-lived-connection failure mode applies
// to any cloud-side SNAT including a VM behind an Azure load balancer or
// outbound NAT gateway). NOTE: the original SNAT-socket-hang narrative for
// the 25k wedge was falsified by three post-mortems
// (wal-wedge-root-cause-2025-11-25-revised, wal-wedge-watchdog-tcpdump-2025-11-25,
// and wal-wedge-watchdog-confirmation), which attributed the wedge to an
// unbounded cross-grain await held under _ensureRootGate in
// ShardRootGrain.EnsureRootSlowAsync rather than to a hung Azure Tables
// socket. That await was bounded by PR #568 via
// LatticeOptions.ActivationReadyTimeout (15 s default), which closed the
// activation back-pressure deadlock tracked as the 25k wedge.
// This knob and the per-attempt timeout below are kept as correct
// long-lived-connection hygiene (reuse pooled connections with a FINITE
// pooled-connection lifetime + idle timeout so cloud-NAT-killed sockets are
// torn down rather than reused into a hang, paired with a bounded
// per-attempt timeout) - they are not the wedge fix. A residual wedge with
// the same inFlight=8 pinned signature surfaced at the 4k-vehicle
// saturation rung after PR #568 (investigated in
// benchmark/azure-throughput/wedge-plan.md; throughput.md section 24 records
// it no longer reproducing on the deterministic VM); attribution of that
// residual is independent of this knob.
var walConnectionReuse = ReadBool("BENCH_WAL_CONNECTION_REUSE", false);
// Per-attempt network timeout for the WAL Azure Tables client. Default 0
// leaves the SDK default (100s, effectively unbounded). A finite value
// bounds every individual HTTP attempt so a hung request fails and
// releases its pending-batch slot - kept as long-lived-connection hygiene
// against any cloud SNAT path, not as the wedge fix (see the
// connection-reuse note above).
var walNetworkTimeoutSec = ReadIntAllowZero("BENCH_WAL_NETWORK_TIMEOUT_SEC", 0);
// Finite per-commit deadline (seconds) for the per-shard PhaseTwoWorker's
// manifest commit, mapped to AzureTableWalStorageOptions.PhaseTwoCommitTimeout.
// When the env var is ABSENT the option is left at the library default
// (AzureTableWalStorageOptions.DefaultPhaseTwoCommitTimeout, 12 s) - the deploy
// script only emits this var when the operator overrides it. When SUPPLIED the
// value is honoured verbatim: 0 explicitly disables the deadline (null - the
// historical unbounded behaviour), > 0 sets that finite deadline. A finite
// deadline converts a hung commit into a bounded TimeoutException the
// sticky-failure resync path recovers, and increments the
// orleans.lattice.provider.phase2.commit.timeouts counter once per abandoned
// commit so the wedge fix is directly observable pre/post.
int? walPhaseTwoCommitTimeoutSec =
    Environment.GetEnvironmentVariable("BENCH_WAL_PHASE2_COMMIT_TIMEOUT_SEC") is { } rawPhase2Timeout
    && int.TryParse(rawPhase2Timeout, out var parsedPhase2Timeout) && parsedPhase2Timeout >= 0
        ? parsedPhase2Timeout
        : null;
// Finite pooled-connection lifetime (seconds) for the reuse transport so
// cloud-NAT-killed sockets are recycled instead of reused into a hang.
var walConnLifetimeSec = ReadInt("BENCH_WAL_CONN_LIFETIME_SEC", 90);
var shardCountOverride = ReadIntAllowZero("BENCH_SHARD_COUNT", 0);
var pipelinePhase2 = ReadBool("BENCH_PIPELINE_PHASE2", AzureTableWalStorageOptions.DefaultPipelinePhaseTwoCommits);
var eliminateCandidateRow = ReadBool("BENCH_WAL_ELIMINATE_CANDIDATE_ROW", AzureTableWalStorageOptions.DefaultEliminateCandidateRowOnHotPath);
var phaseTwoCoalescingMs = ReadIntAllowZero("BENCH_WAL_PHASE2_COALESCING_WINDOW_MS", (int)AzureTableWalStorageOptions.DefaultPhaseTwoCoalescingWindow.TotalMilliseconds);
var digestCoalescingMs = ReadIntAllowZero("BENCH_DIGEST_COALESCING_WINDOW_MS", 5);
// F-086: BENCH_* knobs pinning the F-085 saturation sampler cadence
// and thresholds. Defaults match the library shipping defaults so
// removing the env-vars reproduces the out-of-the-box behaviour
// exactly; the bench can pin them for per-cohort A/B sweeps without
// re-deploying. ReadDouble allows zero so a bench operator can set
// WalSaturationThrottledRatio=0 (every depth at-or-above 0 raises
// Throttled - exercises the always-throttled regime) without the
// option being silently rejected by ReadInt's >0 guard. The library
// validator already rejects out-of-range / NaN values on first
// IOptionsMonitor resolution, so an invalid env-var crashes the silo
// at startup rather than producing a wrong-but-running configuration.
var saturationSampleMs = ReadIntAllowZero(
    "BENCH_SATURATION_SAMPLE_MS",
    (int)LatticeOptions.DefaultWalSaturationSampleInterval.TotalMilliseconds);
var saturationThrottledRatio = ReadDouble(
    "BENCH_SATURATION_THROTTLED_RATIO",
    LatticeOptions.DefaultWalSaturationThrottledRatio);
var saturationDispatchTimeoutThreshold = ReadInt(
    "BENCH_SATURATION_DISPATCH_TIMEOUT_THRESHOLD",
    LatticeOptions.DefaultWalSaturationDispatchTimeoutThreshold);
// BENCH_WAL_SATURATION_RECOVERY_RELEASE_BATCH: how many parked WAL-admission
// waiters a recovered partition admits per sampler tick (#3402). Zero is the
// documented "release every parked waiter at once" sentinel - the pre-#3402
// behaviour - so this must read through ReadIntAllowZero rather than ReadInt.
var saturationReleaseBatch = ReadIntAllowZero(
    "BENCH_WAL_SATURATION_RECOVERY_RELEASE_BATCH",
    LatticeOptions.DefaultWalSaturationRecoveryReleaseBatch);
// BENCH_WAL_SATURATION_ACUTE_ONLY (#3348): only acute causes classify a WAL
// partition Saturated, so an admission semaphore at its cap reads Throttled and
// a gate-parked append resumes once its partition leaves Saturated. Matches the
// library default; set 0 to measure the historical at-cap-as-Saturated
// classification, which closes the admission gate on healthy pipelined traffic
// at multi-silo scale.
var saturationAcuteOnly = ReadBool("BENCH_WAL_SATURATION_ACUTE_ONLY", true);
var reportSec   = ReadInt("BENCH_REPORT_SEC", 1);
var totalDurationSec = ReadIntAllowZero("BENCH_TOTAL_DURATION_SEC", 600);
var responseTimeoutSec = ReadInt("BENCH_RESPONSE_TIMEOUT_SEC", 30);
var clusteringMode = (Environment.GetEnvironmentVariable("BENCH_CLUSTERING") ?? "localhost").Trim().ToLowerInvariant();
if (clusteringMode is not ("localhost" or "azuretable"))
{
    Console.Error.WriteLine($"[silo] FATAL: BENCH_CLUSTERING='{clusteringMode}' is invalid; expected 'localhost' or 'azuretable'.");
    Environment.Exit(2);
    return;
}
var ingestMode = (Environment.GetEnvironmentVariable("BENCH_INGEST_MODE") ?? "tcp").Trim().ToLowerInvariant();
if (ingestMode is not ("tcp" or "cluster"))
{
    Console.Error.WriteLine($"[silo] FATAL: BENCH_INGEST_MODE='{ingestMode}' is invalid; expected 'tcp' or 'cluster'.");
    Environment.Exit(2);
    return;
}
var clusteringConn = Environment.GetEnvironmentVariable("BENCH_CLUSTERING_CONNECTION_STRING");
var clusteringTableServiceUri = Environment.GetEnvironmentVariable("BENCH_CLUSTERING_TABLE_SERVICE_URI");
var clusteringTable = Environment.GetEnvironmentVariable("BENCH_CLUSTERING_TABLE") ?? "OrleansSiloInstances";
// Azure Table membership partitions by ClusterId, and Orleans only reaps defunct
// rows after ClusterMembershipOptions.DefunctSiloExpiration (7 days by default).
// A rig that reuses one ClusterId therefore carries every prior cohort's dead silo
// rows into the next cluster, which must probe them before membership settles; that
// is what stalls warm-up when a cohort starts while the previous ACA revision is
// still retiring. Rotating ClusterId per cohort hands each one an empty partition.
// ServiceId stays fixed: it keys persistence, not membership.
var clusterId = Environment.GetEnvironmentVariable("BENCH_CLUSTER_ID") ?? "azure-throughput";
var siloClusterPort = ReadInt("BENCH_SILO_CLUSTER_PORT", 11111);
var gatewayPort = ReadInt("BENCH_GATEWAY_PORT", 30000);
var leafStorageKind = (Environment.GetEnvironmentVariable("BENCH_LEAF_STORAGE_KIND") ?? "azure").Trim().ToLowerInvariant();
if (leafStorageKind is not ("azure" or "memory" or "null"))
{
    Console.Error.WriteLine($"[silo] FATAL: BENCH_LEAF_STORAGE_KIND='{leafStorageKind}' is invalid; expected 'azure', 'memory', or 'null'.");
    Environment.Exit(2);
    return;
}
var leafStorageTable = Environment.GetEnvironmentVariable("BENCH_LEAF_STORAGE_TABLE") ?? "OrleansLatticeGrainState";
var leafStorageNumGrains = ReadIntAllowZero("BENCH_LEAF_STORAGE_NUM_GRAINS", 0);
// Throughput-capture (throughput-capture-plan.md step 2): selects which
// ILattice operation the silo dispatches per producer batch. Default is
// `set-many` which preserves the existing harness behaviour. The other
// modes drive `ILattice.SetManyAtomicAsync`, `ILattice.SetAsync`
// (fan-out point write), `ILattice.GetAsync` (fan-out point read), and
// `ILattice.GetManyAsync` so a single rung can produce headline numbers
// for every public ILattice op against the c2-iii operating point. The
// `get-*` modes pre-seed the keyspace via `ILattice.SetManyAsync` at
// silo startup before the TCP listener opens.
// The fixed-shape atomic modes (`set-many-atomic-2`, `cross-tree-atomic-2`,
// `cross-tree-atomic-64`) let one rung compare single-tree against
// multi-tree (cross-tree) atomic-write throughput at matched batch sizes;
// the cross-tree modes commit across a sibling `{treeId}-b` tree via
// `IGrainFactory.BeginAtomicWrite(...).CommitAsync()`.
var workloadMode = BenchWorkloadMetadata.ParseWorkloadMode(Environment.GetEnvironmentVariable("BENCH_WORKLOAD_MODE"));
// Per-saga batch size used only when `workloadMode == SetManyAtomic`.
// A 4096-key atomic saga is not a realistic shape; 64 reflects audience-
// relevant atomic-write usage. Defaults to 64 when the env-var is unset;
// set BENCH_ATOMIC_BATCH_SIZE explicitly to test a larger saga shape.
var atomicBatchSize = ReadInt("BENCH_ATOMIC_BATCH_SIZE", 64);
// Read-mode pre-seed size. The producer's BENCH_VEHICLE_COUNT env-var
// determines the keyspace the producer's events touch; the silo
// mirrors that same env-var so `workloadMode in { GetPoint, GetMany }`
// can pre-seed the exact set of keys the producer will subsequently
// drive. Default 0 means "no pre-seed" (the read modes will then read
// keys that may not exist - useful only when paired with a
// previously-populated tree, e.g. against a pinned BENCH_TREE_ID).
var preseedKeyCount = ReadIntAllowZero("BENCH_VEHICLE_COUNT", 0);

if (string.IsNullOrWhiteSpace(storageUri) && string.IsNullOrWhiteSpace(storageConn))
{
    Console.Error.WriteLine("[silo] FATAL: set BENCH_STORAGE_URI (managed identity) or BENCH_STORAGE_CONN (connection string).");
    Environment.Exit(2);
    return;
}
if (clusteringMode == "azuretable"
    && string.IsNullOrWhiteSpace(clusteringConn)
    && string.IsNullOrWhiteSpace(clusteringTableServiceUri))
{
    Console.Error.WriteLine("[silo] FATAL: BENCH_CLUSTERING=azuretable requires BENCH_CLUSTERING_CONNECTION_STRING or BENCH_CLUSTERING_TABLE_SERVICE_URI.");
    Environment.Exit(2);
    return;
}

// c2-xxix: a misleading prior header reported `preseedKeyCount=` as the
// raw env-var value even when the gate inside the IngestService skipped
// the seed (e.g. set-point inherits BENCH_VEHICLE_COUNT as
// preseedKeyCount but the gate only fires on read modes - write modes
// deliberately do not pre-seed because seeding the target keys would
// convert the bench from "write keys" to "update existing keys"). Report
// both the configured value and the effective fire-or-not state so a
// glance at the silo log line answers "did the seed actually run?"
// unambiguously.
// In cluster ingest mode the silo never seeds: the Layer 3 producer does
// (see Producer/Program.cs), so the silo banner reports false there.
var preseedWillFire = BenchPreseed.IsRequired(workloadMode, preseedKeyCount)
    && ingestMode != "cluster";
// Banner descriptor for the phase-2 commit deadline: "default(Ns)" when the
// operator left it unset (N is the library DefaultPhaseTwoCommitTimeout,
// 12 s), "off" when explicitly disabled (supplied 0), or the supplied
// second-count.
var walPhase2CommitTimeoutBanner = walPhaseTwoCommitTimeoutSec switch
{
    null => $"default({AzureTableWalStorageOptions.DefaultPhaseTwoCommitTimeout.TotalSeconds:0.##}s)",
    0 => "off",
    var s => $"{s}s",
};
// Deployment-verification tokens: the residual phase-1/activation WAL
// wedge diagnostic pack added two new bounded-deadline options on
// LatticeOptions whose default values are emitted verbatim in the banner.
// Their PRESENCE in the banner is the cheapest proof that the deployed
// silo binary contains the diagnostic-pack code path - the symbols
// referenced here do not exist on earlier binaries, so a stale image
// would fail to compile / start. The values themselves are the library
// defaults; the bench harness does not currently override them, but if
// it later does the override path must update these tokens too.
var walAppendDispatchTimeoutBanner = $"default({LatticeOptions.DefaultWalAppendDispatchTimeout.TotalSeconds:0.##}s)";
var walFlushPreflightTimeoutBanner = $"default({LatticeOptions.DefaultWalFlushPreflightTimeout.TotalSeconds:0.##}s)";
Console.WriteLine($"[silo] treeId={treeId} walTable={walTable} tcpPort={tcpPort} batch={batchSize} flushMs={flushMs} flushConcurrency={flushConcurrency} walPartitions={walPartitions} walMaxPending={walMaxPending} walAppendCoalescing={walAppendCoalescing} walReplayQueueDepth={walReplayQueueDepth} shardCountOverride={shardCountOverride} pipelinePhase2={pipelinePhase2} eliminateCandidateRow={eliminateCandidateRow} phase2CoalescingMs={phaseTwoCoalescingMs} walNetworkTimeoutSec={walNetworkTimeoutSec} walPhase2CommitTimeout={walPhase2CommitTimeoutBanner} walAppendDispatchTimeout={walAppendDispatchTimeoutBanner} walFlushPreflightTimeout={walFlushPreflightTimeoutBanner} totalDurationSec={totalDurationSec} responseTimeoutSec={responseTimeoutSec} clustering={clusteringMode} ingestMode={ingestMode} siloClusterPort={siloClusterPort} gatewayPort={gatewayPort} leafStorageKind={leafStorageKind} leafStorageTable={leafStorageTable} leafStorageNumGrains={leafStorageNumGrains} workloadMode={BenchWorkloadMetadata.FormatWorkloadMode(workloadMode)} atomicBatchSize={atomicBatchSize} preseedKeyCount={preseedKeyCount} preseedWillFire={preseedWillFire} walAccounts={walAccounts} walAccountsRequested={walAccountsRequested} walExtraAccounts={walExtraAccountUris.Length} walMergeConcurrentDispatches={walMergeConcurrentDispatches}");
Console.WriteLine($"[silo] auth={(string.IsNullOrEmpty(storageConn) ? $"managed-identity {storageUri}" : "connection-string")}");
Console.WriteLine($"[silo] asyncLeafSplitCompletion={asyncLeafSplitCompletion}");
Console.WriteLine(BenchHostIdentity.Describe("silo"));
// F-086: echo the saturation knobs so the cohort log shows the exact
// values the TCP-read gating + the silo's sampler use. A "default"
// suffix on the sample interval is implicit when the env-var was not
// supplied; the actual value the silo will use is shown for clarity.
Console.WriteLine($"[silo] saturationSampleMs={saturationSampleMs} saturationThrottledRatio={saturationThrottledRatio:0.###} saturationDispatchTimeoutThreshold={saturationDispatchTimeoutThreshold} saturationReleaseBatch={(saturationReleaseBatch == 0 ? "all" : $"{saturationReleaseBatch}")} setManyFanOutBudget={(setManyFanOutBudget == Timeout.InfiniteTimeSpan ? "infinite" : $"{setManyFanOutBudget.TotalSeconds:0.##}s")} walAdmissionCallBudget={(walAdmissionCallBudget == Timeout.InfiniteTimeSpan ? "infinite" : $"{walAdmissionCallBudget.TotalSeconds:0.##}s")} walBatchedSingleEntryAppends={walBatchedSingleEntryAppends} txRegistryShards={txRegistryShards} walMaterialiserPinBuckets={walMaterialiserPinBuckets}");

var builder = Host.CreateApplicationBuilder(args);

// #6917: opt-in storage-call census (BENCH_STORAGE_CENSUS_SEC). Initialised
// before any Azure Table client is built, because each client picks up the
// census policy at construction.
StorageCallCensus.Initialise(treeId);
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss "; });
builder.Logging.SetMinimumLevel(LogLevel.Warning);
// Diagnostic verbosity for the surfaces most likely to reveal a WAL
// replay / activation fault. The bench's normal output is one progress
// line per second, so a handful of additional Information-level lines
// from these categories costs nothing and is the only way to capture
// an OnActivateAsync exception stack from inside the silo (Orleans
// wraps the original exception in "Unable to create local activation"
// at the rejection seam, and the underlying cause only appears as an
// Information / Warning line from the runtime's activation directory).
builder.Logging.AddFilter("Orleans.Lattice.Storage.AzureTable", LogLevel.Information);
builder.Logging.AddFilter("Orleans.Runtime.Catalog", LogLevel.Information);
builder.Logging.AddFilter("Orleans.Runtime.ActivationData", LogLevel.Information);
// #6917: the estate load governor logs entry to shedding at Warning but its
// release and end-of-episode lines (with each episode's deferred, overdue and
// resumed counts) at Information.
builder.Logging.AddFilter("Orleans.Lattice.EstateLoadGovernor", LogLevel.Information);
// Suppress two categories that emit a Warning per in-flight grain call
// during the post-FINAL drain window (the host is stopping, activations
// are being destroyed, the placement directory has been torn down). The
// underlying behaviour is expected shutdown back-pressure; suppressing
// these makes the bench log readable without hiding a real fault - any
// pre-shutdown forwarding/placement issue would still surface elsewhere
// in the log (e.g. as an exception from TcpIngestService's own handler).
builder.Logging.AddFilter("Orleans.Messaging", LogLevel.Error);
builder.Logging.AddFilter("Orleans.Runtime.Placement.PlacementService", LogLevel.Error);

builder.Services.AddHostedService<TcpIngestService>();
builder.Services.AddHostedService<VehicleFleetSimulator.AzureThroughput.Silo.PhaseADiagnosticReporter>();
// Issue #6902: opt-in cumulative dump of every lattice counter (BENCH_METRICS_DUMP_SEC).
builder.Services.AddHostedService<VehicleFleetSimulator.AzureThroughput.Silo.LatticeCounterDumpReporter>();
// #6917: storage-call census reporter; a no-op unless BENCH_STORAGE_CENSUS_SEC is set.
builder.Services.AddHostedService<StorageCallCensusReporter>();
// #6947: timed-region latency reporter; a no-op unless BENCH_REGION_LATENCY_SEC is set.
builder.Services.AddHostedService<RegionLatencyReporter>();
// F-086: register the per-silo saturation-transition logger so each
// transition lands a [silo:saturation] line on stdout. Pure
// observability: the TCP-read loop in TcpIngestService consumes the
// same F-085 signal via the polling getter on its hot path; this
// observer surfaces the transitions as log events so the cohort
// post-mortem can correlate the producer's slipMaxMs spike with the
// silo's recorded transition windows without scraping the meter.
//
// FX-029: the same logger also tracks per-tree "most-recently
// Saturated" wall-clock so TcpIngestService.DrainAsync can detect a
// recent saturation episode at the producer-stop boundary and
// abandon the residual ingest-channel batch (rather than dispatching
// it against a residually back-pressured storage account where it
// would trip WalAppendDispatchTimeout 30 s later and surface as
// failed=N on FINAL). Register the concrete type as a singleton, then
// forward the IWalSaturationObserver interface registration to the
// same instance so the saturation sampler's dispatcher and the bench's
// drain loop see consistent state.
builder.Services.AddSingleton<VehicleFleetSimulator.AzureThroughput.Silo.BenchSaturationLogger>();
builder.Services.AddSingleton<Orleans.Lattice.IWalSaturationObserver>(sp =>
    sp.GetRequiredService<VehicleFleetSimulator.AzureThroughput.Silo.BenchSaturationLogger>());
builder.Services.AddSingleton(new IngestSettings(treeId, tcpPort, batchSize, TimeSpan.FromMilliseconds(flushMs), TimeSpan.FromSeconds(reportSec), flushConcurrency, shardCountOverride, workloadMode, atomicBatchSize, preseedKeyCount, walMaxPending, responseTimeoutSec, walPartitions, walAccounts, ingestMode) { PointFanOut = pointFanOut });
// (#3348) Hold warm-up until this silo's cluster manifest lists the cohort's
// full silo count, so the hot grains it activates are placed across the whole
// cluster rather than the first silos to join. 0 (the default) disables it.
var expectedSilos = ReadInt("BENCH_EXPECTED_SILOS", 0);
var warmUpGateTimeoutSec = ReadInt("BENCH_WARMUP_GATE_TIMEOUT_SEC", 300);
var warmUpGateSettleSec = ReadIntAllowZero("BENCH_WARMUP_GATE_SETTLE_SEC", 5);
builder.Services.AddSingleton(sp => new VehicleFleetSimulator.AzureThroughput.Silo.WarmUpMembershipGate(
    sp.GetRequiredService<Orleans.Runtime.IClusterManifestProvider>(),
    expectedSilos,
    TimeSpan.FromSeconds(warmUpGateTimeoutSec),
    TimeSpan.FromSeconds(warmUpGateSettleSec)));

builder.UseOrleans(silo =>
{
    silo.Configure<ClusterOptions>(o =>
    {
        o.ClusterId = clusterId;
        o.ServiceId = "azure-throughput";
    });

    // U9p step 8c-b-i probe lever. The Orleans default ResponseTimeout is 30 s,
    // which is the immediate cause of the step-8b/8c-a-i caller-side TimeoutExceptions
    // on ILattice.SetManyAsync when a worst-partition WAL flush stalls behind Azure
    // Tables tail latency. Lifting it converts caller-side *timeouts* (which trigger
    // a producer reconnect/retransmit storm) into caller-side *wall-clock slowdown*
    // with no retry cost, isolating provider tail from retry-storm amplification.
    // Both Silo and Client (StatelessWorker grains can call inward) get the same value.
    silo.Configure<SiloMessagingOptions>(o =>
    {
        o.ResponseTimeout = TimeSpan.FromSeconds(responseTimeoutSec);
    });
    silo.Configure<ClientMessagingOptions>(o =>
    {
        o.ResponseTimeout = TimeSpan.FromSeconds(responseTimeoutSec);
    });

    // Tree-size seed lever (BENCH_GRAIN_COLLECTION_AGE_SEC). A bulk-append seed
    // touches each packed leaf once and never again, but the leaf stays active
    // for the Orleans collection age (15 min by default) and runs its periodic
    // coverage-lag timer, so silo CPU and memory grow with the seeded key count.
    // A short age lets idle seeded leaves deactivate. 0 (the default) keeps the
    // Orleans default.
    var grainCollectionAgeSec = ReadIntAllowZero("BENCH_GRAIN_COLLECTION_AGE_SEC", 0);
    if (grainCollectionAgeSec > 0)
    {
        silo.Configure<GrainCollectionOptions>(o =>
        {
            o.CollectionAge = TimeSpan.FromSeconds(grainCollectionAgeSec);
            o.CollectionQuantum = TimeSpan.FromSeconds(Math.Max(5, Math.Min(60, grainCollectionAgeSec / 4)));
        });
        Console.WriteLine($"[silo] grain-collection ageSec={grainCollectionAgeSec}");
    }

    // Diagnostic-only grain-turn occupancy filter (BENCH_GRAIN_TURN_DIAG_MS).
    var grainTurnDiagMs = VehicleFleetSimulator.AzureThroughput.Silo.GrainTurnDiagnosticsFilter.ParseThresholdMs(
        Environment.GetEnvironmentVariable("BENCH_GRAIN_TURN_DIAG_MS"));
    if (grainTurnDiagMs > 0)
    {
        silo.AddIncomingGrainCallFilter(new VehicleFleetSimulator.AzureThroughput.Silo.GrainTurnDiagnosticsFilter(grainTurnDiagMs));
        Console.WriteLine($"[silo] turn-diag thresholdMs={grainTurnDiagMs}");
    }

    if (clusteringMode == "azuretable")
    {
        silo.UseAzureStorageClustering(o =>
        {
            o.TableName = clusteringTable;
            o.TableServiceClient = !string.IsNullOrWhiteSpace(clusteringConn)
                ? new TableServiceClient(clusteringConn)
                : new TableServiceClient(new Uri(clusteringTableServiceUri!), new DefaultAzureCredential());
        });
        var advertisedAddress = ResolveContainerIPv4Address();
        silo.ConfigureEndpoints(advertisedAddress, siloClusterPort, gatewayPort, listenOnAnyHostAddress: true);
        Console.WriteLine($"[silo] clustering=azuretable table={clusteringTable} advertisedAddress={advertisedAddress} siloPort={siloClusterPort} gatewayPort={gatewayPort}");
    }
    else
    {
        // In-memory single-silo clustering: no Azure Storage clustering table, no peer discovery.
        silo.UseLocalhostClustering();
    }

    // Reminders: LatticeGrain.EnsureCompactionReminderAsync() registers a reminder on the
    // first write, so a reminder service must be wired even on a single-silo benchmark.
    // The in-memory reminder table is fine here - the harness is short-lived and the
    // compaction reminder is purely opportunistic.
    silo.UseInMemoryReminderService();

    // Leaf/internal/atomic grain checkpoint storage. The benchmark defaults to
    // a production-shape Azure Table provider (Microsoft.Orleans.Persistence
    // .AzureStorage) so the measured throughput keeps durable-IO latency on
    // the critical path; "memory" and "null" remain as diagnostic-only A/B
    // levers (see the BENCH_LEAF_STORAGE_KIND comment block at the top of
    // this file for the rationale).
    switch (leafStorageKind)
    {
        case "null":
            silo.AddNullGrainStorageAsDefault();
            silo.AddLattice((s, name) => s.AddNullGrainStorage(name));
            // The null provider discards every write, so it cannot enforce
            // ETags; the silo-start fencing check would otherwise fail start.
            // Diagnostic-only: never a production configuration.
            silo.ConfigureLatticeGrainStorageFencing(o => o.Mode = LatticeGrainStorageFencingMode.Disabled);
            break;

        case "memory":
            if (leafStorageNumGrains > 0)
            {
                silo.AddMemoryGrainStorageAsDefault(o => o.NumStorageGrains = leafStorageNumGrains);
                silo.AddLattice((s, name) => s.AddMemoryGrainStorage(name, o => o.NumStorageGrains = leafStorageNumGrains));
            }
            else
            {
                silo.AddMemoryGrainStorageAsDefault();
                silo.AddLattice((s, name) => s.AddMemoryGrainStorage(name));
            }
            break;

        case "azure":
        default:
            // Reuse the same storage account and credential that the WAL
            // provider uses below so a single VM managed-identity grant
            // covers both the WAL table and the grain-state table.
            // BENCH_GRAIN_STATE_CONN (optional) moves the grain-state table onto
            // its own account. The local multi-silo rig sets it so that no
            // single-threaded Azurite carries both grain state and a WAL account.
            var grainStateConn = Environment.GetEnvironmentVariable("BENCH_GRAIN_STATE_CONN");
            void ConfigureAzure(Orleans.Configuration.AzureTableStorageOptions o)
            {
                if (!string.IsNullOrWhiteSpace(grainStateConn))
                {
                    o.TableServiceClient = new TableServiceClient(grainStateConn, StorageCallCensus.ClientOptionsFor("state"));
                }
                else if (!string.IsNullOrWhiteSpace(storageConn))
                {
                    o.TableServiceClient = new TableServiceClient(storageConn, StorageCallCensus.ClientOptionsFor("state"));
                }
                else
                {
                    o.TableServiceClient = new TableServiceClient(new Uri(storageUri!), new DefaultAzureCredential(), StorageCallCensus.ClientOptionsFor("state"));
                }
                o.TableName = leafStorageTable;
            }
            var grainStateAccounts = Math.Max(1, ReadInt("BENCH_GRAIN_STATE_ACCOUNTS", 1));
            if (grainStateAccounts > 1)
            {
                if (string.IsNullOrWhiteSpace(grainStateConn))
                {
                    throw new InvalidOperationException("BENCH_GRAIN_STATE_ACCOUNTS above 1 requires BENCH_GRAIN_STATE_CONN for account 0.");
                }

                var grainStateConns = new List<string>(grainStateAccounts) { grainStateConn };
                for (var i = 1; i < grainStateAccounts; i++)
                {
                    var conn = Environment.GetEnvironmentVariable($"BENCH_GRAIN_STATE_CONN_{i}");
                    if (string.IsNullOrWhiteSpace(conn))
                    {
                        throw new InvalidOperationException($"BENCH_GRAIN_STATE_ACCOUNTS={grainStateAccounts} requires BENCH_GRAIN_STATE_CONN_{i}.");
                    }

                    grainStateConns.Add(conn);
                }

                silo.AddLattice((s, name) => s.AddShardedAzureTableGrainStorage(
                    grainStateConns, leafStorageTable, Orleans.Providers.ProviderConstants.DEFAULT_STORAGE_PROVIDER_NAME, name));
                Console.WriteLine($"[silo] grainStateAccounts={grainStateAccounts}");
                break;
            }

            silo.AddAzureTableGrainStorageAsDefault(ConfigureAzure);
            silo.AddLattice((s, name) => s.AddAzureTableGrainStorage(name, ConfigureAzure));
            break;
    }

    // Fan WAL throughput across N independent per-shard WalShardGrain
    // activations - each one hits its own Azure Tables manifest
    // partition (`_m_|{treeId}|{shardIndex}`) and gets its own
    // PhaseTwoWorker, so the foreground SetManyAsync fan-out's flush
    // concurrency actually maps to N parallel Azure-side commits
    // instead of serialising behind a single WAL grain's turn.
    //
    // WalMaxPendingBatches also raises the per-WalShardGrain pipeline
    // depth from the library's wire-compat default of 1 so each
    // partition can have multiple appends in flight against Azure
    // Tables (offset assignment is still serialised under the grain
    // turn; only the AppendBatchAsync RPCs overlap).
    // F-086: the saturation sampler cadence and thresholds. These MUST be
    // global: WalSaturationSampler reads every one of them from the unnamed
    // options (Get(string.Empty)), so a per-tree assignment is silently
    // ignored. Before this moved here every BENCH_SATURATION_* and
    // BENCH_WAL_SATURATION_RECOVERY_RELEASE_BATCH override ran on library
    // defaults (#3348). 0 means "sampler disabled"; the library spells that
    // InfiniteTimeSpan and rejects TimeSpan.Zero at options validation.
    silo.ConfigureLattice(o =>
    {
        o.WalSaturationSampleInterval = saturationSampleMs == 0
            ? Timeout.InfiniteTimeSpan
            : TimeSpan.FromMilliseconds(saturationSampleMs);
        o.WalSaturationThrottledRatio = saturationThrottledRatio;
        o.WalSaturationDispatchTimeoutThreshold = saturationDispatchTimeoutThreshold;
        o.WalSaturationRecoveryReleaseBatch = saturationReleaseBatch;
        o.WalSaturationAcuteOnly = saturationAcuteOnly;
        o.TxRegistryShardCount = txRegistryShards;
    });

    // Every tree the cohort writes to gets the same per-tree options: a
    // cross-tree mode's sibling tree previously ran on library defaults (8 WAL
    // partitions rather than BENCH_WAL_PARTITIONS, default coalescing, merge
    // and budgets), so half of each cross-tree saga measured another
    // configuration.
    Action<LatticeOptions> configureBenchTree = o =>
    {
        o.WalPartitions = walPartitions;
        o.WalMaxPendingBatches = walMaxPending;
        // #3396: in-flight depth at or above which an arriving batch's
        // final entry stops kicking its own flush. Exposed as a bench
        // knob (defaulting to the library value) so a cohort sweep can
        // vary it without a redeploy; the #6896 sweep is what moved the
        // default from 4 to 1.
        o.WalAppendCoalescingInFlightThreshold = walAppendCoalescing;
        // Routes a one-entry bulk append onto the interleaving batched
        // grain method instead of the exclusive-turn singular one, so
        // a wide fan-out of single-entry leaf slices stops serialising
        // the partition behind one provider round trip (#3408).
        o.WalBatchedSingleEntryAppends = walBatchedSingleEntryAppends;
        // #5847: a point write's leaf division off its latency under
        // concurrent load; 0 is the inline control arm.
        o.AsyncLeafSplitCompletion = asyncLeafSplitCompletion;
        // Shares an admission slot and a grain call among a silo's concurrent
        // dispatches to one partition once every slot is in use, so per-leaf
        // slices stop holding a slot each (set-many multi-silo scaling).
        o.WalMergeConcurrentDispatches = walMergeConcurrentDispatches;
        // A floor, not the layout: the pin store widens itself past it once a
        // slot outgrows its byte budget (#3576). Assigned unconditionally
        // because the default IS the library default.
        o.WalMaterialiserPinBuckets = walMaterialiserPinBuckets;
        // c2-xxviii: opt the bench into the leaf-side digest coalescing
        // window so the bulk-write hot path collapses N per-call
        // OnChildDigestPublishedAsync hops into one per window. Library
        // default is 5 ms; the bench assigns the knob unconditionally so
        // a cohort can vary the window without a redeploy, and it has no
        // consumer that requires immediate digest publication.
        o.DigestCoalescingWindowMs = digestCoalescingMs;
        // See the BENCH_WAL_REPLAY_QUEUE_DEPTH block above. Assigned
        // unconditionally because the default IS the library default, so
        // the single-silo path is byte-for-byte unchanged.
        o.WalReplayPermitQueueDepthPerPermit = walReplayQueueDepth;
        // See the BENCH_SET_MANY_FANOUT_BUDGET_SEC block above.
        o.SetManyFanOutBudget = setManyFanOutBudget;
        // See the BENCH_WAL_ADMISSION_CALL_BUDGET_SEC block above.
        o.WalAdmissionSaturationCallBudget = walAdmissionCallBudget;
    };
    foreach (var configuredTreeId in BenchWalPlacement.PlacedTreeIds(treeId, workloadMode))
    {
        silo.ConfigureLattice(configuredTreeId, configureBenchTree);
    }

    // Storage-usage poller cadence is left at the library default (15s).
    // The previous override pinned it to TimeSpan.Zero to dodge the
    // leaf-walk-on-every-tick path that activated every shard's whole
    // leaf chain on each poll, monopolising the ShardRootGrain turn under
    // load. That path was rewritten: the poller now drives the leaf-free
    // ILatticeAdmin.PollWalUsageAsync (touches only WAL partition grains)
    // and the deep leaf/snapshot bytes are served in O(1) per shard from
    // an incrementally-maintained running total. The poll path no longer
    // competes with foreground ingest, so the override is not needed.
    //
    // BENCH_DISABLE_STORAGE_USAGE_POLLER (default empty) is a per-cohort
    // escape hatch: setting it to "1"/"true" reverts to the pre-cold-tree-fix
    // behaviour so a like-for-like A/B against the historic baseline can
    // be run without recompiling the silo image.
    var disablePoller = (Environment.GetEnvironmentVariable("BENCH_DISABLE_STORAGE_USAGE_POLLER") ?? string.Empty).Trim();
    if (disablePoller == "1" || string.Equals(disablePoller, "true", StringComparison.OrdinalIgnoreCase))
    {
        silo.ConfigureLattice(o =>
        {
            o.StorageUsagePollInterval = TimeSpan.Zero;
        });
        Console.WriteLine("[silo] BENCH_DISABLE_STORAGE_USAGE_POLLER=1 -> StorageUsagePollInterval=Zero (poller disabled)");
    }

    // #6917 estate scenario: the cadence of the background maintenance that
    // works on an estate - WAL GC passes and their reactivation drives, the
    // storage-usage poller, leaf coverage-lag drives and tombstone compaction.
    // Each knob left unset keeps the library default. BENCH_ESTATE_MAINTENANCE=off
    // turns every one of them off, the control arm of a competition A/B: the
    // same estate and foreground with no background maintenance at all.
    // BENCH_ESTATE_LOAD_SHEDDING=0|1 sets LatticeOptions.EstateLoadSheddingEnabled
    // (epic #6907; unset keeps the library default, on), the A/B variable of E1.
    var estateLoadSheddingRaw = (Environment.GetEnvironmentVariable("BENCH_ESTATE_LOAD_SHEDDING") ?? string.Empty).Trim();
    bool? estateLoadShedding = estateLoadSheddingRaw switch
    {
        "1" => true,
        "0" => false,
        _ when bool.TryParse(estateLoadSheddingRaw, out var parsed) => parsed,
        _ => null,
    };
    if (estateLoadShedding is { } shedding)
    {
        silo.ConfigureLattice(o => o.EstateLoadSheddingEnabled = shedding);
    }
    Console.WriteLine($"[silo] estateLoadShedding={estateLoadShedding ?? LatticeOptions.DefaultEstateLoadSheddingEnabled} ({(estateLoadShedding is null ? "default" : "BENCH_ESTATE_LOAD_SHEDDING")})");
    var maintenanceOff = string.Equals(
        (Environment.GetEnvironmentVariable("BENCH_ESTATE_MAINTENANCE") ?? string.Empty).Trim(), "off", StringComparison.OrdinalIgnoreCase);
    static int? ReadOptionalSec(string name) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), out var value) && value >= 0 ? value : null;
    var walGcIntervalSec = maintenanceOff ? 0 : ReadOptionalSec("BENCH_WAL_GC_INTERVAL_SEC");
    var walGcMinIntervalSec = ReadOptionalSec("BENCH_WAL_GC_MIN_INTERVAL_SEC");
    var walGcStartupDelaySec = ReadOptionalSec("BENCH_WAL_GC_STARTUP_DELAY_SEC");
    var storageUsagePollSec = maintenanceOff ? 0 : ReadOptionalSec("BENCH_STORAGE_USAGE_POLL_SEC");
    var leafCoverageLagSec = maintenanceOff ? 0 : ReadOptionalSec("BENCH_LEAF_COVERAGE_LAG_SEC");
    var leafStallCheckSec = maintenanceOff ? 0 : ReadOptionalSec("BENCH_LEAF_CHECKPOINT_STALL_CHECK_SEC");
    var tombstoneGraceSec = maintenanceOff ? 0 : ReadOptionalSec("BENCH_TOMBSTONE_GRACE_SEC");
    silo.ConfigureLattice(o =>
    {
        // 0 disables the WAL GC scheduler (and with it its reactivation drives).
        if (walGcIntervalSec is { } gc) o.WalGcInterval = TimeSpan.FromSeconds(gc);
        if (walGcMinIntervalSec is { } gcMin) o.WalGcMinInterval = TimeSpan.FromSeconds(gcMin);
        if (walGcStartupDelaySec is { } gcDelay) o.WalGcStartupDelay = TimeSpan.FromSeconds(gcDelay);
        // 0 disables the WAL-usage poll.
        if (storageUsagePollSec is { } poll) o.StorageUsagePollInterval = TimeSpan.FromSeconds(poll);
        // 0 disables the coverage-lag bound and the checkpoint-stall check.
        if (leafCoverageLagSec is { } lag) o.LeafSnapshotMaxCoverageLagSeconds = lag;
        if (leafStallCheckSec is { } stall) o.LeafCheckpointStallCheckIntervalSeconds = stall;
        // 0 disables tombstone compaction.
        if (tombstoneGraceSec is { } grace) o.TombstoneGracePeriod = grace == 0 ? Timeout.InfiniteTimeSpan : TimeSpan.FromSeconds(grace);
    });
    static string Knob(int? sec) => sec is { } s ? $"{s}s" : "default";
    Console.WriteLine($"[silo] maintenance mode={(maintenanceOff ? "off" : "on")} walGcInterval={Knob(walGcIntervalSec)} walGcMinInterval={Knob(walGcMinIntervalSec)} walGcStartupDelay={Knob(walGcStartupDelaySec)} storageUsagePoll={Knob(storageUsagePollSec)} leafCoverageLag={Knob(leafCoverageLagSec)} leafCheckpointStallCheck={Knob(leafStallCheckSec)} tombstoneGrace={Knob(tombstoneGraceSec)}");

    // Shared per-provider WAL tuning, applied identically to the default
    // account and to every keyed multi-account provider below, so a
    // multi-account experiment arm differs from the single-account baseline
    // only in the number of backing storage accounts - never in provider
    // config.
    void ApplyCommonWalTuning(AzureTableWalStorageOptions walOptions)
    {
        walOptions.TableName = walTable;
        walOptions.PipelinePhaseTwoCommits = pipelinePhase2;
        walOptions.EliminateCandidateRowOnHotPath = eliminateCandidateRow;
        walOptions.PhaseTwoCoalescingWindow = TimeSpan.FromMilliseconds(phaseTwoCoalescingMs);
        if (walNetworkTimeoutSec > 0)
        {
            walOptions.RetryNetworkTimeout = TimeSpan.FromSeconds(walNetworkTimeoutSec);
        }
        if (walPhaseTwoCommitTimeoutSec is { } phase2TimeoutSec)
        {
            walOptions.PhaseTwoCommitTimeout = phase2TimeoutSec > 0
                ? TimeSpan.FromSeconds(phase2TimeoutSec)
                : null;
        }
        if (walConnectionReuse || StorageCallCensus.Instance is not null)
        {
            var census = StorageCallCensus.Instance;
            walOptions.ConfigureClientOptions = clientOptions =>
            {
                // #6917: time every WAL storage call as its caller sees it.
                census?.AttachTo(clientOptions, "wal");
                if (!walConnectionReuse)
                {
                    return;
                }

                var handler = new SocketsHttpHandler
                {
                    PooledConnectionLifetime = TimeSpan.FromSeconds(walConnLifetimeSec),
                    PooledConnectionIdleTimeout = TimeSpan.FromSeconds(walConnLifetimeSec),
                    ConnectTimeout = TimeSpan.FromSeconds(15),
                    EnableMultipleHttp2Connections = false,
                };
                clientOptions.Transport = new HttpClientTransport(new HttpClient(handler));
            };
        }
    }

    silo.AddAzureTableWalStorage(o =>
    {
        if (!string.IsNullOrWhiteSpace(storageConn))
        {
            o.ConnectionString = storageConn;
        }
        else
        {
            o.ServiceUri = new Uri(storageUri!);
            o.TokenCredential = new DefaultAzureCredential();
        }
        ApplyCommonWalTuning(o);
    });

    // Multi-account WAL fan-out. Register each additional storage account
    // (BENCH_WAL_EXTRA_ACCOUNT_URIS, semicolon-delimited) as a keyed WAL
    // provider 'acct1', 'acct2', ... so the placement-spread step in
    // TcpIngestService can route WAL partitions to them when
    // BENCH_WAL_ACCOUNTS > 1. Every account uses managed-identity auth and the
    // exact same per-provider tuning as the default account, so the only
    // variable across the multi-account experiment arms is how many backing
    // accounts the partitions are spread over. Registration is lazy - the
    // catalog only constructs a provider the first time a partition pinned to
    // its key activates - so registering every available account is free for
    // arms that use fewer.
    for (var accountIndex = 0; accountIndex < walExtraAccountUris.Length; accountIndex++)
    {
        var accountUri = walExtraAccountUris[accountIndex];
        var providerKey = $"acct{accountIndex + 1}";
        // Layer 3's public topology authenticates with account keys rather than
        // a managed identity, so deploy-aca.ps1 supplies one connection string
        // per extra account. They cannot share BENCH_WAL_EXTRA_ACCOUNT_URIS's
        // ';' delimiter (a connection string contains ';'), hence one indexed
        // variable each: BENCH_WAL_EXTRA_ACCOUNT_CONN_1 for acct1, and so on.
        var accountConn = Environment.GetEnvironmentVariable($"BENCH_WAL_EXTRA_ACCOUNT_CONN_{accountIndex + 1}");
        silo.AddLatticeWalStorageProvider(providerKey, sp =>
        {
            var keyedOptions = new AzureTableWalStorageOptions();
            if (!string.IsNullOrWhiteSpace(accountConn))
            {
                keyedOptions.ConnectionString = accountConn;
            }
            else
            {
                keyedOptions.ServiceUri = new Uri(accountUri);
                keyedOptions.TokenCredential = new DefaultAzureCredential();
            }
            ApplyCommonWalTuning(keyedOptions);
            return new AzureTableWalStorageProvider(
                Options.Create(keyedOptions),
                sp.GetRequiredService<Serializer<WalRecord>>(),
                sp.GetService<IWalSaturationSignal>(),
                sp.GetServices<ILatticeCompressor>());
        });
    }


    // set-point-mv cohort only: attach an asynchronous materialised view to the
    // target tree. The view is a key-preserving passthrough (no filter, no
    // re-key) so it mirrors the source 1:1 and the maintainer performs real,
    // representative WAL-tailing work for every committed write - but entirely
    // off the foreground SetAsync hot path. This is the A/B partner of the
    // plain set-point cohort: if the materialised view is truly asynchronous,
    // the primary tree's point-write throughput/latency must be statistically
    // indistinguishable between the two cohorts. AddLatticeViews folds in the
    // WAL consumer-cursor registry; the commit-log reader the maintainer tails
    // comes from AddLattice above, so no replication package is involved (the
    // view is local-derive only).
    if (workloadMode == BenchWorkloadMode.SetPointMv)
    {
        silo.AddLatticeViews(views =>
            views.AddView(BenchWorkloadMetadata.ViewNameFor(treeId), treeId, new PredicateLatticeViewProjection()));
    }
});

if (workloadMode == BenchWorkloadMode.SetPointMv)
{
    // The maintainer's lag instruments live on the silo hosting it; on Layer 3
    // the producer process cannot see them, so report the lag from here.
    var mvViewName = BenchWorkloadMetadata.ViewNameFor(treeId);
    builder.Services.AddHostedService(_ => new VehicleFleetSimulator.AzureThroughput.Silo.MvLagSiloReporter(mvViewName));
}

var host = builder.Build();

// Server-side watchdog: if BENCH_TOTAL_DURATION_SEC > 0, schedule a graceful
// IHostApplicationLifetime.StopApplication() once that wall-clock window
// elapses. This is the only stop signal that survives a local cohort-runner
// crash; the lattice-silo systemd unit is configured to not auto-restart
// (cohort-driven lifecycle), so a clean host exit leaves the unit inactive
// and the VM-level DevTestLab auto-shutdown schedule (see
// benchmark/azure-throughput/README.md's Auto-shutdown safety net) puts the
// VM into deallocated state on a fixed daily window to bound paid compute.
if (totalDurationSec > 0)
{
    var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
    _ = Task.Run(async () =>
    {
        try
        {
            await Task.Delay(TimeSpan.FromSeconds(totalDurationSec), lifetime.ApplicationStopping);
            Console.WriteLine($"[silo] watchdog: BENCH_TOTAL_DURATION_SEC={totalDurationSec}s elapsed; requesting graceful shutdown.");
            lifetime.StopApplication();
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown raced the watchdog - nothing to do.
        }
    });
}

await host.RunAsync();

static int ReadInt(string name, int @default)
{
    var raw = Environment.GetEnvironmentVariable(name);
    return int.TryParse(raw, out var v) && v > 0 ? v : @default;
}

static int ReadIntAllowZero(string name, int @default)
{
    var raw = Environment.GetEnvironmentVariable(name);
    return int.TryParse(raw, out var v) && v >= 0 ? v : @default;
}

static double ReadDouble(string name, double @default)
{
    var raw = Environment.GetEnvironmentVariable(name);
    return double.TryParse(raw, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var v)
        && !double.IsNaN(v) && v >= 0
        ? v
        : @default;
}

static bool ReadBool(string name, bool @default)
{
    var raw = Environment.GetEnvironmentVariable(name);
    if (string.IsNullOrWhiteSpace(raw)) return @default;
    if (bool.TryParse(raw, out var b)) return b;
    // Accept 1/0 / yes/no shorthand for convenience in deployment scripts.
    return raw.Trim() switch
    {
        "1" => true,
        "0" => false,
        "yes" or "YES" or "Yes" or "y" or "Y" => true,
        "no" or "NO" or "No" or "n" or "N" => false,
        _ => @default,
    };
}

static IPAddress ResolveContainerIPv4Address()
{
    foreach (var nic in NetworkInterface.GetAllNetworkInterfaces())
    {
        if (nic.OperationalStatus != OperationalStatus.Up)
        {
            continue;
        }

        var properties = nic.GetIPProperties();
        foreach (var address in properties.UnicastAddresses)
        {
            var ip = address.Address;
            if (ip.AddressFamily == AddressFamily.InterNetwork && !IPAddress.IsLoopback(ip))
            {
                return ip;
            }
        }
    }

    throw new InvalidOperationException("No non-loopback IPv4 address is available for Orleans endpoint advertisement.");
}

// Throughput-capture (step 2): parse the BENCH_WORKLOAD_MODE env-var.
// Accepts case-insensitive kebab-case (set-many, set-many-atomic,
// set-point, get-point, get-many). Null/empty/unknown falls back to
// SetMany so a missing env-var preserves the legacy bench shape.
// Throughput-capture (step 2): the BENCH_WORKLOAD_MODE parser lives on
// BenchWorkloadMetadata.ParseWorkloadMode alongside its formatter, so the
// silo and the Orleans-client producer cannot drift apart on what a given
// env-var value means.

// Throughput-capture (step 2): kebab-case rendering for the startup
// echo line and any future diagnostic surfaces lives on
// BenchWorkloadMetadata.FormatWorkloadMode (a static class) so it is
// reachable from both the top-level startup section AND from the
// TcpIngestService class methods. Top-level local functions cannot
// be referenced from non-top-level types per CS8801.

internal sealed class TcpIngestService(
    IGrainFactory grainFactory,
    IngestSettings settings,
    VehicleFleetSimulator.AzureThroughput.Silo.WarmUpMembershipGate warmUpGate,
    IHostApplicationLifetime lifetime,
    IWalSaturationSignal saturationSignal,
    BenchSaturationLogger saturationLogger,
    ILogger<TcpIngestService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Diagnostic: print what the HOSTED SERVICE actually received,
        // not just what Program.cs parsed at boot. If lat01 is running a
        // stale binary this line will surface it - the values here are
        // the ones that govern every flush dispatch, so they must match
        // the Program.cs "[silo]" startup line. The build stamp is the
        // assembly's BuiltAt UTC so we can prove which binary is running
        // even if the env-var defaults haven't changed across builds.
        var asm = typeof(TcpIngestService).Assembly;
        var asmLoc = asm.Location;
        var builtAtUtc = string.IsNullOrEmpty(asmLoc) ? "unknown" : File.GetLastWriteTimeUtc(asmLoc).ToString("yyyy-MM-ddTHH:mm:ssZ");
        Console.WriteLine($"[silo:ingest] settings.BatchSize={settings.BatchSize} settings.FlushConcurrency={settings.FlushConcurrency} settings.EffectivePointFanOut={settings.EffectivePointFanOut} settings.FlushInterval={settings.FlushInterval.TotalMilliseconds:F0}ms settings.ShardCountOverride={settings.ShardCountOverride} treeId={settings.TreeId} asm={Path.GetFileName(asmLoc)} builtAtUtc={builtAtUtc}");

        var lattice = grainFactory.GetGrain<ILattice>(settings.TreeId);

        // Optional one-shot reshard at silo startup.
        //
        // ShardCount is not a LatticeOptions field - it's pinned in the tree
        // registry at first-use - so the only way to push the bench above
        // the library default (64) is to call ReshardAsync once. A 0
        // override means "keep whatever is pinned".
        //
        // Important: ReshardAsync returns as soon as the coordinator has
        // accepted the request. For a non-empty tree the actual slot
        // migration then runs in the background driven by reminders. We
        // MUST poll IsReshardCompleteAsync before opening the TCP listener -
        // otherwise the benchmark's first writes race the migration and
        // get swallowed by StaleTreeRoutingException retries, masking the
        // very throughput number we're trying to measure.
        //
        // For a freshly-registered/empty tree (the typical bench start
        // state) ReshardAsync takes the empty-tree fast-path and returns
        // synchronously already complete, so the poll is a no-op.
        if (settings.ShardCountOverride > 0)
        {
            // Layer 3 silos must run with BENCH_SHARD_COUNT=0. In a
            // multi-replica cluster, racing this block from every silo
            // makes every replica submit the same reshard concurrently and
            // each wait out the migration before it listens. The
            // Orleans-client producer owns the one-shot reshard in that
            // topology.
            // The very first call into a freshly-activated LatticeGrain
            // races the Orleans client directory cache and routinely fails
            // with OrleansMessageRejectionException ("Unable to create
            // local activation" / "to invalid activation. Rejecting
            // now."). The directory recovers on its own within a few
            // hundred milliseconds, but a single un-retried call here
            // silently leaves the tree pinned at the library default
            // shard count (64) instead of the configured override - the
            // bench then measures the wrong configuration. Retry the
            // submit a few times on rejection and emit a loud, greppable
            // ERROR line if every attempt fails. The bench then throws so
            // the silo container exits non-zero and the harness marks the
            // run as misconfigured rather than silently measuring the wrong
            // shard count.
            const int MaxReshardAttempts = 12;
            const int MaxReshardBackoffMs = 6000;
            var attempt = 0;
            var reshardSubmitted = false;
            Exception? lastReshardException = null;
            while (attempt < MaxReshardAttempts && !reshardSubmitted && !stoppingToken.IsCancellationRequested)
            {
                attempt++;
                try
                {
                    Console.WriteLine($"[silo] reshard treeId={settings.TreeId} -> shardCount={settings.ShardCountOverride} (submit attempt={attempt}/{MaxReshardAttempts})");
                    await lattice.ReshardAsync(settings.ShardCountOverride, stoppingToken).ConfigureAwait(false);
                    reshardSubmitted = true;
                }
                catch (ArgumentOutOfRangeException ex)
                {
                    // Target below 2 or above the virtual-shard-space ceiling.
                    // Not retriable - and not silently survivable either:
                    // the bench would otherwise measure the previously-pinned
                    // shard count, which is exactly the misconfiguration the
                    // operator is trying to avoid by requesting the override.
                    Console.WriteLine($"[silo] reshard treeId={settings.TreeId} rejected: {ex.Message}");
                    lastReshardException = ex;
                    break;
                }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex) when (IsOrleansMessageRejection(ex)
                    || WarmUpRetryClassifier.IsTransientPlacementConvergence(ex))
                {
                    lastReshardException = ex;
                    // Exponential backoff capped at MaxReshardBackoffMs:
                    // 100, 200, 400, 800, 1600, 3200, 6000, 6000, 6000,
                    // 6000, 6000, 6000 ms. Cumulative wait across 12
                    // attempts is ~48 s - well within the harness deploy
                    // timeout and long enough to absorb the cold-start
                    // Orleans client directory convergence observed in
                    // production runs (the prior 8-attempt / 25 s budget
                    // was empirically too tight: the 25000:5 c2-xxix
                    // probe saw 7+ consecutive rejections across two
                    // restarts before the directory cleared).
                    var backoffMs = Math.Min(100 * (1 << (attempt - 1)), MaxReshardBackoffMs);
                    var kind = IsOrleansMessageRejection(ex) ? "REJECTED" : "PLACEMENT-CONVERGING";
                    Console.WriteLine($"[silo] reshard treeId={settings.TreeId} attempt={attempt} {kind} ({ex.GetType().Name}: {Truncate(ex.Message, 160)}); backing off {backoffMs}ms before retry");
                    try
                    {
                        await Task.Delay(TimeSpan.FromMilliseconds(backoffMs), stoppingToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) { throw; }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[silo] reshard treeId={settings.TreeId} FAILED: {ex.GetType().Name}: {ex.Message}");
                    lastReshardException = ex;
                    break;
                }
            }

            if (!reshardSubmitted)
            {
                // Loud, greppable failure line - and a hard throw so the
                // silo container exits non-zero rather than silently
                // measuring the wrong shard count. Previously this only
                // warned and continued, but the operator's
                // ShardCountOverride is the entire reason the bench needs
                // a reshard in the first place; silently falling back to
                // the registry-pinned default invalidates the entire run
                // and pollutes any throughput cell that depended on it.
                var detail = lastReshardException is null
                    ? "no exception captured"
                    : $"{lastReshardException.GetType().Name}: {Truncate(lastReshardException.Message, 240)}";
                var msg = $"[silo] ERROR reshard treeId={settings.TreeId} ABORTED after {attempt} attempt(s): {detail}. Tree remains at its previously-pinned shard count (likely the library default, NOT shardCount={settings.ShardCountOverride}).";
                Console.WriteLine(msg);
                throw new InvalidOperationException(msg, lastReshardException);
            }
            else
            {
                // Bound the wait so a stuck reshard logs and continues
                // rather than wedging the silo permanently. 5 min is
                // generous for the bench's tree sizes; production callers
                // would size this against their data volume.
                var deadline = DateTime.UtcNow.AddMinutes(5);
                while (true)
                {
                    bool complete;
                    try
                    {
                        complete = await lattice.IsReshardCompleteAsync(stoppingToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) { throw; }
                    catch (Exception ex) when (IsOrleansMessageRejection(ex))
                    {
                        // Same directory-cache race can hit the very first
                        // IsReshardCompleteAsync. Treat as "not yet
                        // complete", wait, and try again on the next loop.
                        Console.WriteLine($"[silo] reshard treeId={settings.TreeId} IsReshardCompleteAsync rejected ({ex.GetType().Name}); retrying");
                        complete = false;
                    }
                    if (complete)
                    {
                        Console.WriteLine($"[silo] reshard treeId={settings.TreeId} complete");
                        break;
                    }
                    if (DateTime.UtcNow >= deadline)
                    {
                        Console.WriteLine($"[silo] reshard treeId={settings.TreeId} TIMEOUT - migration still in progress, continuing anyway");
                        break;
                    }
                    Console.WriteLine($"[silo] reshard treeId={settings.TreeId} in progress, waiting...");
                    await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken).ConfigureAwait(false);
                }
            }
        }

        // Proactive warm-up. Pre-activate every physical shard root before
        // we open the TCP listener so producers never see the placement-
        // directory + grain-storage first-touch storm under traffic. The
        // very first warm-up attempt can still race the Orleans client
        // directory cache the same way ReshardAsync above does, so we
        // wrap it in the same bounded retry loop and emit a single loud
        // ERROR line if every attempt fails (degraded mode: traffic
        // still starts, but the warm-start kink will be visible in the
        // per-second timeline).
        //
        // We retry two transient classes here: Orleans message rejections
        // (directory-cache race) and transient activation cancellations -
        // a shard warm-up probe that activates a grain whose state read
        // times out against a transiently-throttled storage account
        // surfaces as a bare TaskCanceledException. A response timeout
        // (TimeoutException) is retried too: against a tree whose leaves
        // replay a long WAL on first activation, the first warm-up call
        // can outlive the response timeout while the next one succeeds.
        // Without this, that
        // cancellation escaped the loop and (because the silo runs with
        // BackgroundServiceExceptionBehavior=StopHost) killed the host,
        // producing a spurious WEDGE on pinned re-runs (issue #821). The
        // genuine host-shutdown cancellation is still honoured immediately
        // via the stopping-token guard below.
        //
        // Retry budget is intentionally wider than the reshard submit
        // loop's: reshard ran INSIDE a subsequent 5-min
        // IsReshardCompleteAsync poll loop (2 s ticks) that effectively
        // gave the directory cache extra time to settle before warm-up
        // ran. Warm-up has no such follow-up loop, so we need to absorb
        // that slack here. 8 attempts with exponential backoff capped
        // at 4 s totals ~25 s worst-case - comfortably under the rung
        // duration and matches the empirically-observed time for a
        // fresh silo's local client directory to converge.
        // (#3348) Placement can only choose among the silos this silo's
        // cluster manifest lists, and warm-up is what activates the hot
        // grains. See WarmUpMembershipGate.
        await warmUpGate.WaitAsync(stoppingToken).ConfigureAwait(false);

        const int MaxWarmUpAttempts = 12;
        const int MaxWarmUpBackoffMs = 6000;
        var warmUpAttempt = 0;
        var warmUpCompleted = false;
        Exception? lastWarmUpException = null;
        var warmUpSw = System.Diagnostics.Stopwatch.StartNew();
        while (warmUpAttempt < MaxWarmUpAttempts && !warmUpCompleted && !stoppingToken.IsCancellationRequested)
        {
            warmUpAttempt++;
            try
            {
                Console.WriteLine($"[silo] warmup treeId={settings.TreeId} (attempt={warmUpAttempt}/{MaxWarmUpAttempts})");
                await lattice.WarmUpAsync(stoppingToken).ConfigureAwait(false);
                warmUpCompleted = true;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { throw; }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested
                && (IsOrleansMessageRejection(ex)
                    || WarmUpRetryClassifier.IsTransientActivationCancellation(ex)
                    || WarmUpRetryClassifier.IsTransientPlacementConvergence(ex)
                    || WarmUpRetryClassifier.IsTransientRequestTimeout(ex)))
            {
                lastWarmUpException = ex;
                var backoffMs = Math.Min(100 * (1 << (warmUpAttempt - 1)), MaxWarmUpBackoffMs);
                var kind = IsOrleansMessageRejection(ex) ? "REJECTED"
                    : WarmUpRetryClassifier.IsTransientPlacementConvergence(ex) ? "PLACEMENT-CONVERGING"
                    : WarmUpRetryClassifier.IsTransientRequestTimeout(ex) ? "TIMEOUT"
                    : "TRANSIENT-CANCEL";
                Console.WriteLine($"[silo] warmup treeId={settings.TreeId} attempt={warmUpAttempt} {kind} ({ex.GetType().Name}: {Truncate(ex.Message, 160)}); backing off {backoffMs}ms before retry");
                try
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(backoffMs), stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) { throw; }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[silo] warmup treeId={settings.TreeId} FAILED: {ex.GetType().Name}: {ex.Message}");
                lastWarmUpException = ex;
                break;
            }
        }
        warmUpSw.Stop();
        if (warmUpCompleted)
        {
            Console.WriteLine($"[silo] warmup treeId={settings.TreeId} complete elapsedMs={warmUpSw.Elapsed.TotalMilliseconds:F0}");
        }
        else
        {
            // Loud, greppable failure line - and a hard throw so the silo
            // container exits non-zero rather than measuring a cold tree.
            // Previously this only warned and continued ("degraded mode -
            // first writes may stall on cold-shard activation"), but a
            // cold start materially distorts the first ~30 s of per-call
            // latency by paying the placement-directory + grain-storage
            // first-touch storm against the measurement window. The
            // throughput.md cells are quoted as steady-state numbers; a
            // silently-degraded warm-up invalidates them just as surely
            // as a silently-degraded reshard does.
            var detail = lastWarmUpException is null
                ? "no exception captured"
                : $"{lastWarmUpException.GetType().Name}: {Truncate(lastWarmUpException.Message, 240)}";
            var msg = $"[silo] ERROR warmup treeId={settings.TreeId} ABORTED after {warmUpAttempt} attempt(s) elapsedMs={warmUpSw.Elapsed.TotalMilliseconds:F0}: {detail}.";
            Console.WriteLine(msg);
            throw new InvalidOperationException(msg, lastWarmUpException);
        }

        if (settings.IngestMode == "cluster")
        {
            Console.WriteLine("[silo] ingest mode=cluster; TCP listener disabled, producer drives the cluster as an Orleans client");
            return;
        }

        // Multi-account WAL placement spread (experiment independent variable).
        // When BENCH_WAL_ACCOUNTS > 1, redistribute the tree's WAL partitions
        // across the keyed providers acct1..acct{N-1} before the TCP listener
        // opens. Shared with the Layer 3 producer (BenchWalPlacement), which
        // performs the same spread after its warm-up because a cluster-mode
        // silo returns above.
        await BenchWalPlacement.SpreadAsync(
            grainFactory, settings.TreeId, settings.WalPartitions, settings.WalAccounts, "[silo]", stoppingToken).ConfigureAwait(false);

        // Cross-tree warm-up: the cross-tree atomic-write modes commit across
        // a sibling "{treeId}-b" tree as well as the primary tree. Warm that
        // second tree's shard roots before the listener opens so the first
        // cross-tree saga does not pay the second tree's placement-directory +
        // grain-storage first-touch storm against the measurement window
        // (same rationale as the primary-tree warm-up above). Best-effort: a
        // warm-up blip on the sibling tree logs but does not abort the run, so
        // a transient directory race cannot wedge the bench at startup.
        if (settings.WorkloadMode is BenchWorkloadMode.CrossTreeAtomic2 or BenchWorkloadMode.CrossTreeAtomic64)
        {
            var secondTreeId = BenchWalPlacement.CrossTreeSiblingId(settings.TreeId);
            try
            {
                var secondTree = grainFactory.GetGrain<ILattice>(secondTreeId);
                await secondTree.WarmUpAsync(stoppingToken).ConfigureAwait(false);
                Console.WriteLine($"[silo] warmup treeId={secondTreeId} (cross-tree sibling) complete");
            }
            catch (OperationCanceledException) { throw; }
            catch (Exception ex)
            {
                Console.WriteLine($"[silo] warmup treeId={secondTreeId} (cross-tree sibling) degraded: {ex.GetType().Name}: {Truncate(ex.Message, 160)} (continuing; first cross-tree saga may stall on cold-shard activation)");
            }

            // The sibling takes half of every saga's keys, so its WAL is spread
            // like the primary tree's rather than left on the default account.
            await BenchWalPlacement.SpreadAsync(
                grainFactory, secondTreeId, settings.WalPartitions, settings.WalAccounts, "[silo]", stoppingToken).ConfigureAwait(false);
        }

        // Throughput-capture (step 5): read-mode pre-seed. When the silo
        // is configured to drive ILattice.GetAsync or GetManyAsync per
        // batch, populate the keyspace with PreseedKeyCount entries
        // BEFORE the TCP listener opens so the read modes hit existing
        // rows. Keys mirror the producer's vehicle-id derivation
        // (`new Guid(i, 0xC0FFEE, 0xDEADBEEF, 0xCAFEBABE).ToString("N")`)
        // so the producer's later "write" events touch exactly the same
        // 32-char hex keys the pre-seed populated. Payload is 245 bytes
        // -- matches the producer's measured JSON payload p50 in c2-vii
        // silo logs -- so per-key read latency compares apples-to-apples
        // against per-key write latency in the SetMany mode. Skipped
        // when PreseedKeyCount == 0 or the workload mode does not need
        // pre-seeded reads.
        //
        // Write modes (SetPoint, SetMany, SetManyAtomic) deliberately do
        // NOT pre-seed: seeding the very keys the writes target would
        // convert the benchmark from "write keys to a tree" into "update
        // existing keys", which is a different latency profile. Tree
        // warm-up (proactive shard-root activation, library-level grain
        // cache population) happens for every mode via the
        // `lattice.WarmUpAsync` call earlier in startup; only the
        // tree-content pre-seed is gated on the read modes.
        var preseedEnabled = BenchPreseed.IsRequired(settings.WorkloadMode, settings.PreseedKeyCount);
        if (preseedEnabled)
        {
            var preseedSw = System.Diagnostics.Stopwatch.StartNew();
            const int PreseedPayloadBytes = BenchPreseed.PayloadBytes;
            // Keys mirror the producer's vehicle-id construction; the payload
            // is deterministic so re-runs write bit-identical rows. Shared
            // with the Layer 3 producer's cluster-mode pre-seed.
            var seedEntries = BenchPreseed.BuildEntries(settings.PreseedKeyCount);
            try
            {
                // Use SetManyAsync (not BulkLoadAsync) for the pre-seed:
                // BulkLoadAsync requires an empty shard, but the silo's
                // warm-up step already materialises the root leaf, and
                // any prior probe run against the same Azure Tables
                // grain-state table leaves rows behind. SetManyAsync
                // handles a populated tree fine - that's what every
                // foreground commit path runs - and produces the
                // identical end-state (every key -> 245-byte payload)
                // for the subsequent read modes.
                await lattice.SetManyAsync(seedEntries, stoppingToken).ConfigureAwait(false);
                preseedSw.Stop();
                Console.WriteLine($"[silo] preseed treeId={settings.TreeId} entries={settings.PreseedKeyCount} payloadBytes={PreseedPayloadBytes} elapsedMs={preseedSw.Elapsed.TotalMilliseconds:F0}");
            }
            catch (OperationCanceledException) { throw; }
            catch (Exception ex)
            {
                preseedSw.Stop();
                // Fail loud: the read modes report meaningless numbers
                // against an empty keyspace, so an aborted pre-seed must
                // surface as an obvious bench-harness fault, not silently
                // proceed.
                Console.Error.WriteLine($"[silo] ERROR preseed treeId={settings.TreeId} entries={settings.PreseedKeyCount} elapsedMs={preseedSw.Elapsed.TotalMilliseconds:F0} FAILED: {ex.GetType().Name}: {Truncate(ex.Message, 240)}");
                throw;
            }
        }

        // Drain channel: each connection writes into the same shared channel; a single drain
        // task batches and pushes into ILattice.SetManyAsync. One reader keeps the rate
        // reporter and the flush cadence trivially monotonic.
        var channel = Channel.CreateBounded<KeyValuePair<string, byte[]>>(new BoundedChannelOptions(capacity: 1 << 16)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false,
        });

        // The drain, flush, dispatch and reporting engine lives in the
        // shared Engine assembly so the multi-silo rig's Orleans-client
        // producer runs the identical code against IClusterClient. Here
        // the silo supplies its own in-process saturation observations;
        // a client host supplies NoOpBenchSaturationGate instead.
        var engine = new BenchIngestEngine(
            grainFactory,
            settings,
            lifetime,
            new SiloBenchSaturationGate(saturationSignal, saturationLogger),
            logger);

        var drainTask = Task.Run(() => engine.DrainAsync(lattice, channel.Reader, stoppingToken), CancellationToken.None);

        var listener = new TcpListener(IPAddress.Any, settings.TcpPort);
        listener.Start();
        logger.LogInformation("[silo] tcp listener on :{Port}", settings.TcpPort);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                TcpClient client;
                try
                {
                    client = await listener.AcceptTcpClientAsync(stoppingToken);
                }
                catch (OperationCanceledException) { break; }

                _ = Task.Run(() => HandleConnectionAsync(client, channel.Writer, stoppingToken), CancellationToken.None);
            }
        }
        finally
        {
            listener.Stop();
            channel.Writer.TryComplete();
            try { await drainTask; } catch { /* swallow on shutdown */ }
        }
    }

    private async Task HandleConnectionAsync(TcpClient client, ChannelWriter<KeyValuePair<string, byte[]>> writer, CancellationToken ct)
    {
        var remote = client.Client.RemoteEndPoint?.ToString() ?? "?";
        Console.WriteLine($"[silo] accepted {remote}");
        var treeTag = new KeyValuePair<string, object?>("tree", settings.TreeId);
        // Per-line back-pressure response uses the canonical library
        // helper IWalSaturationSignal.ApplyBackPressureAsync (no-op
        // on Healthy, honest per-line delay on Throttled, full
        // park-on-Saturated). The Throttled per-line delay is
        // tunable via BENCH_THROTTLED_LINE_DELAY_MICROS so operators
        // can dial back-pressure strength without recompiling; the
        // default (1 ms, matching the library helper's default)
        // slows a 10 k events/sec offered stream to ~1 k events/sec
        // during Throttled, the TCP receive buffer fills, the
        // producer's socket.SendAsync blocks, and the writer's
        // admission gate drains before the regime escalates to
        // Saturated. The original F-086 design (one Task.Yield per
        // line) was too soft - the reader still drained the socket
        // at near-full speed during Throttled, and operationally
        // surfaced as the 409-Conflict burst when the in-flight
        // saga count crossed the Azure-Tables single-account
        // ceiling because the bench kept reading at producer-rate
        // during the brief Throttled windows between Saturated
        // transitions.
        var throttledLineDelayMicrosRaw = Environment.GetEnvironmentVariable("BENCH_THROTTLED_LINE_DELAY_MICROS");
        var throttledLineDelayMicros = int.TryParse(throttledLineDelayMicrosRaw, out var v) && v >= 0
            ? v
            : (int)WalSaturationSignalExtensions.DefaultThrottledDelay.TotalMicroseconds;
        var throttledLineDelay = throttledLineDelayMicros > 0
            ? TimeSpan.FromMicroseconds(throttledLineDelayMicros)
            : TimeSpan.Zero;
        try
        {
            using (client)
            await using (var stream = client.GetStream())
            using (var reader = new StreamReader(stream, Encoding.UTF8, detectEncodingFromByteOrderMarks: false, bufferSize: 64 * 1024))
            {
                string? line;
                while (true)
                {
                    // F-086 adoption: gate the TCP-read loop on the
                    // per-tree saturation signal from F-085 using the
                    // canonical IWalSaturationSignal.ApplyBackPressureAsync
                    // helper. The helper translates the three-state
                    // signal into the right per-call action:
                    //
                    // - Healthy: no-op (synchronous fast path, one
                    //   ConcurrentDictionary lookup).
                    // - Throttled: per-call delay so the producer
                    //   observes a measurable slowdown that gives
                    //   the silo's writer admission gate time to
                    //   drain before the regime escalates to
                    //   Saturated.
                    // - Saturated: park the reader by awaiting
                    //   WaitForHealthyAsync - the kernel's per-
                    //   connection receive buffer fills, the TCP
                    //   window shrinks to zero, the producer's
                    //   socket.SendAsync blocks, and slipMaxMs rises
                    //   in the producer reporter window that overlaps.
                    //   No application-protocol back-pressure: the
                    //   kernel TCP window does all the work, so this
                    //   same pattern applies unchanged to any
                    //   TCP-fronted ingest path.
                    await saturationSignal.ApplyBackPressureAsync(settings.TreeId, throttledLineDelay, ct).ConfigureAwait(false);

                    line = await reader.ReadLineAsync(ct);
                    if (line is null) break;
                    if (line.Length == 0) continue;

                    VehicleTelemetryEvent ev;
                    try
                    {
                        ev = JsonSerializer.Deserialize<VehicleTelemetryEvent>(line);
                    }
                    catch (JsonException)
                    {
                        continue;
                    }

                    var key = ev.VehicleId.ToString("N");
                    var value = Encoding.UTF8.GetBytes(line);

                    BenchMetrics.TcpReadLineBytes.Record(value.Length, treeTag);

                    // FX-033 Gap 3: flow-control-fence the channel.
                    // The per-line ApplyBackPressureAsync above gates
                    // the READ side of the loop, but a Healthy -> Saturated
                    // transition between sample ticks (default 200 ms)
                    // lets the reader queue thousands of lines into the
                    // bounded channel before the next sample tick
                    // observes Saturated and the reader parks. Pre-FX-033
                    // those queued lines drained into SetManyAsync
                    // against a still-saturated storage account and
                    // surfaced as failed=N on FINAL despite the producer
                    // having stopped. Re-applying back-pressure
                    // immediately before the WriteAsync call turns the
                    // channel into a flow-control fence rather than a
                    // burst-absorber: the second call observes Saturated
                    // synchronously after the next tick and parks the
                    // reader on WaitForHealthyAsync before the line
                    // crosses into the drain pipeline. Both calls share
                    // the same per-tree dictionary lookup so the per-
                    // line overhead under Healthy is two concurrent-
                    // dictionary reads (sub-microsecond).
                    await saturationSignal.ApplyBackPressureAsync(settings.TreeId, throttledLineDelay, ct).ConfigureAwait(false);

                    // Time the ChannelWriter.WriteAsync separately so we
                    // can distinguish "TCP read loop is the bottleneck"
                    // (write completes immediately) from "drain is the
                    // bottleneck" (write blocks because the bounded
                    // channel is full). This is the U9o step-2 probe:
                    // it sits exactly between the TCP socket and the
                    // lattice flush dispatcher.
                    var startTs = Stopwatch.GetTimestamp();
                    await writer.WriteAsync(new KeyValuePair<string, byte[]>(key, value), ct);
                    var waitMs = Stopwatch.GetElapsedTime(startTs).TotalMilliseconds;
                    BenchMetrics.TcpReadChannelWriteWaitMs.Record(waitMs, treeTag);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (ChannelClosedException) { /* drain completed the channel at shutdown */ }
        catch (IOException ex)
        {
            logger.LogWarning(ex, "[silo] connection {Remote} dropped", remote);
        }
        catch (Exception ex)
        {
            // The handler runs as a discarded Task.Run; without this arm any
            // other fault was an unobserved task exception and the producer's
            // lines silently stopped arriving with nothing in the log.
            logger.LogError(ex, "[silo] connection {Remote} handler faulted", remote);
        }
        Console.WriteLine($"[silo] closed {remote}");
    }

}
