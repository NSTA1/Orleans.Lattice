# Azure throughput benchmark (real Azure Storage)

A two-process Linux VM deployment that measures **operations per second** (entries
written per second on the default `set-many` workload) when
a single-silo Orleans.Lattice host backed by a real Azure Storage account is fed a
sustained stream of synthetic vehicle telemetry. The tree is configured with
`AzureTableWalStorageProvider` so every commit produces real WAL traffic against
Azure Tables.

This is the only benchmark in the suite that runs against **real Azure Storage**
rather than Azurite or in-memory storage. The local docker-compose scenarios
(`benchmark.ps1 <scenario>`) are reproducible but Azurite collapses network RTT and
does not model Azure Tables partition-server behaviour or throttling. Use this
harness when a throughput claim needs to be backed by real-Azure numbers.

## Topology

The rig has two shapes. Layers 1 and 2 run on one Linux VM:

```mermaid
flowchart LR
	subgraph VM["Linux VM: Layers 1 and 2"]
		direction LR
		B["Layer 1: BenchmarkDotNet<br/>in-process, in-memory storage"]
		P["lattice-producer.service<br/>synthetic fleet emitter"]
		S["lattice-silo.service<br/>one silo, BENCH_WORKLOAD_MODE operation"]
		P -- "loopback TCP 127.0.0.1:7000" --> S
	end
	ST[("Storage account<br/>Azure Tables: WAL and grain state")]
	WX[("Extra WAL-only accounts<br/>when -WalAccountCount is above 1")]
	S -- "managed identity" --> ST
	S -.-> WX
```

Both processes run as systemd units on the same Linux VM and share a loopback hop
to `127.0.0.1:7000`. The silo authenticates to Azure Tables via the VM's
system-assigned managed identity (no keys, no connection strings). Layer 1 runs
BenchmarkDotNet on the same VM and touches no Azure storage. `performance-report.ps1`
reaches the VM over ssh: through its public IP, or through a Bastion tunnel when it
was deployed with `-PrivateNetwork`.

Layer 3 runs on Azure Container Apps, one rig per resource group
(`deploy-aca.ps1`; `-Layer3Rigs K` runs K of them in parallel):

```mermaid
flowchart LR
	OP["Operator workstation<br/>performance-report.ps1 -Layer 3"]
	subgraph ENV["Container Apps environment: Layer 3"]
		direction LR
		J["Producer job<br/>Orleans client, one execution per cohort"]
		A["Silo app<br/>N replicas, 4 vCPU and 8 GiB each"]
		J -- "Orleans gateway calls" --> A
	end
	ST[("Storage account<br/>Azure Tables: WAL, grain state, clustering")]
	WX[("Extra WAL-only accounts<br/>when -Layer3WalAccounts is above 1")]
	LA[("Log Analytics<br/>producer and silo logs")]
	OP -- "scale silos, start the job" --> ENV
	A -- "managed identity or connection string" --> ST
	J -- "clustering table" --> ST
	A -.-> WX
	ENV -- "stdout" --> LA
	OP -- "harvest logs; Azure Monitor storage metrics" --> LA
```

The producer joins the cluster as an Orleans client through the same clustering
table and calls the silo gateways directly. With `-PrivateNetwork` the
environment is internal-only on a VNet, storage is reachable only through a
private endpoint, and the silo and producer authenticate with a user-assigned
identity; without it they use a connection string.

## Why a single VM (not ACI)

The harness previously ran as two ACI containers. That topology produced a series
of investigation artefacts that turned out to be ACI-induced rather than Lattice
bugs (60s `az container logs` tail truncation, multi-pipe stdout scraping
duplication, cold-start variance, no live attach for `dotnet-dump` /
`dotnet-counters`). See `throughput.md` section 0 in this folder for the
full rationale. The single-VM topology gives deterministic CPU, deterministic
NIC (accelerated networking), the full `dotnet-*` diagnostic surface, and
journald-backed log capture with no scraper indirection.

## Files

| Path | Purpose |
|------|---------|
| `Producer/Program.cs` | Generates `VehicleTelemetryEvent` records and writes JSON lines over TCP, or (Layer 3, `BENCH_PRODUCER_MODE=orleans-client`) drives `ILattice` directly as an Orleans client. |
| `Silo/Program.cs` | Lattice silo host; TCP listener (or, on Layer 3, cluster ingest) -> the `BENCH_WORKLOAD_MODE` operation (default `ILattice.SetManyAsync`). |
| `Engine/` | Shared ingest engine both the silo and the Orleans-client producer run: batching, workload dispatch, the read-mode pre-seed, the stall watchdog, and the per-second and `FINAL` report lines. |
| `Engine/BenchEstate.cs`, `Engine/BenchEstateProbe.cs`, `Engine/BenchEstateSettings.cs`, `Engine/BenchEstateBuildResult.cs` | The estate scenario (#6917, `BENCH_ESTATE_*`): extra trees built with a WAL backlog before the measured window, and a foreground probe of point reads and writes against them during it, timed per call with failures classified (activation timeout, saturation source, client deadline). |
| `Producer/ChannelGenerator.cs`, `Producer/GeneratorChannelReader.cs`, `Producer/GeneratorProgress.cs` | The Orleans-client producer's generator (also what `--dry-run` drains): per-worker vehicle slices, the chunked bounded channel and the reader that hands the engine single entries, and the `genBlockedFrac` / `slipMaxMs` accounting (see [Parallel Layer 3 producer](#parallel-layer-3-producer)). |
| `Silo/BenchSaturationLogger.cs`, `Silo/SiloBenchSaturationGate.cs`, `Silo/WarmUpMembershipGate.cs`, `Silo/PhaseADiagnosticReporter.cs`, `Silo/NullGrainStorage.cs`, `Silo/ShardedGrainStorage.cs`, `Silo/GrainTurnDiagnosticsFilter.cs`, `Silo/MvLagSiloReporter.cs`, `Silo/LatticeCounterDumpReporter.cs` | Silo-side helpers: the `[silo:saturation]` transition logger and the saturation gate the silo hands the ingest engine, the `BENCH_EXPECTED_SILOS` warm-up gate, the `[phaseA]` percentile reporter (`BENCH_PHASEA_REPORT_SEC`), the no-op grain storage behind `BENCH_LEAF_STORAGE_KIND=null`, the grain storage spread by grain id across accounts behind `BENCH_GRAIN_STATE_ACCOUNTS`, the `[turn-diag]` grain-turn occupancy filter (`BENCH_GRAIN_TURN_DIAG_MS`), the `[silo:mv-lag]` materialised-view apply-lag reporter registered for `set-point-mv`, and the opt-in `[silo:metrics]` cumulative lattice counter dump (`BENCH_METRICS_DUMP_SEC`, default off). |
| `Engine/BenchStructuralSettings.cs`, `Engine/BenchStructuralScenario.cs`, `Engine/BenchLeafWalk.cs` | The opt-in structural scenario (`BENCH_STRUCTURAL_SCENARIO` on the producer, default off, #6947): closed-loop writers whose batches split leaves or whose rounds are range-deleted, beside background reads, writes, scans and atomic batches, and the leaf-size walk that ends it. See [multi-silo-local](../multi-silo-local/README.md#structural-scenario-6947). |
| `Silo/RegionLatencyReporter.cs` | The opt-in latency report of the timed regions `shard.serial-turn`, `shard.serial-drain-wait` and `leaf.split` (`BENCH_REGION_LATENCY_SEC`, default off; needs `LATTICE_BENCH_AWAIT_DIAG_MS`), as `[silo:region]` windows. |
| `Silo/StorageCallCensus.cs`, `Silo/StorageCallCensusReporter.cs` | The opt-in storage-call census (`BENCH_STORAGE_CENSUS_SEC`, default off, #6917): a per-call pipeline policy on every WAL and grain-state Azure Table client that times each call as its caller sees it and books it by account, table, operation and source, reported as `[silo:storage]` windows. |
| `Producer/Dockerfile`, `Silo/Dockerfile` | Container images for the Layer 3 (Azure Container Apps) rig. |
| `infra/main.bicep` | VM + VNet + public IP + NIC (accelerated networking) + NSG + one storage account per `-WalAccountCount` + managed-identity role assignments (Table, Blob and Queue Data Contributor) + the auto-shutdown schedule. |
| `infra/cloud-init.yaml` | First-boot bootstrap (`.NET 10 SDK`, dotnet diagnostic tools, `/opt/lattice` tree). |
| `infra/bootstrap.sh` | Manual / fallback bootstrap path; idempotent. |
| `infra/lattice-silo.service` | systemd unit template for the silo (placeholders filled in by `update.ps1`). |
| `infra/lattice-producer.service` | systemd unit template for the co-located producer. |
| `scripts/parameters.ps1` | Default parameters (subscription, region, prefix, VM size). |
| `scripts/parameters.local.ps1` | **Gitignored** operator overrides; create it by copying `parameters.ps1` (no script creates it). The VM-path scripts prefer it over `parameters.ps1` when present; the Layer 3 scripts take no parameters file. |
| `scripts/deploy.ps1` | End-to-end provision: key gen, `~/.ssh/config`, Bicep deploy, cloud-init wait, bootstrap fallback, chained `update.ps1`. |
| `scripts/update.ps1` | Inner loop: `git ls-files \| tar` -> `scp` -> extract and delete files git no longer tracks -> `dotnet publish` silo+producer on the VM -> `systemctl restart`, failing unless the silo is then `active`. |
| `scripts/run-cohort.ps1` | Single cohort: applies env drop-ins, restarts silo, starts producer, waits for FINAL, extracts journals, prints summary, and returns it as a `LatticeBench.CohortResult` object. |
| `scripts/ladder.ps1` | Thin loop over `run-cohort.ps1` for rung sweeps; writes `.ladder-results.csv`. |
| `scripts/vm.ps1` | Day-to-day helper: `start` / `stop` / `status` / `ssh` / `logs` / `refresh-ip` / `tunnel` / `tunnel-stop`. |
| `scripts/_vm-access.ps1` | SSH target resolution shared by the VM-path scripts: direct to the public FQDN, or through an Azure Bastion tunnel on a `-PrivateNetwork` rig. |
| `scripts/_run-cohort-helpers.ps1` | Verdict-computation and progress-line helpers `run-cohort.ps1` dot-sources (`run-cohort-aca.ps1` reuses its verdict-block writer and its mid-run freeze detector, and `performance-report.ps1` its steady-state mean). |
| `scripts/Test-CohortVerdict.ps1` | Regression tests for those helpers against literal log fixtures (pure pwsh, no Azure). |
| `scripts/Test-PerformanceReportHarness.ps1`, `scripts/Test-Layer3PreseedReport.ps1`, `scripts/Test-Layer3UnseededRetry.ps1`, `scripts/Test-ProducerBoundReport.ps1`, `scripts/Test-Layer3StorageMetrics.ps1`, `scripts/Test-Layer3OverlapHarvest.ps1`, `scripts/Test-Layer3Chart.ps1`, `scripts/Test-AcaDeployReuse.ps1` | Offline regressions for report grading and replay, VM seed wiring, revision-scoped diagnostic paging, the read-mode preseed gates, the re-run of an `UNSEEDED` read cohort, producer-bound parsing and rendering, and the Layer 3 charts, which drop a workload missing a cell rather than truncating every curve. They load only the report's function definitions, so they need no Azure. |
| `scripts/deploy-aca.ps1` | Layer 3: provisions the multi-silo Azure Container Apps rig and builds its images remotely with `az acr build`. |
| `scripts/run-cohort-aca.ps1` | Layer 3: one cohort - by default empties the rig's storage first (`-ResetStorage`), pins the silos to exactly N, runs the producer job, parks the silos at zero, then harvests the producer and silo logs from Log Analytics into one cohort log. |
| `scripts/complete-cohort-aca.ps1` | Layer 3: the second half of a cohort - harvests its producer and silo logs, appends its storage-side metrics, grades it and writes the cohort log from the pending-harvest descriptor `run-cohort-aca.ps1` leaves; run inline, or later with `run-cohort-aca.ps1 -DeferHarvest`. |
| `scripts/_storage-metrics.ps1` | Parsing and reduction of Azure Monitor storage metrics into the `[storage-metrics]` cohort-log lines and per-cohort summaries (pure; no Azure calls). |
| `scripts/aca-common.ps1` | Shared Layer 3 helpers, also dot-sourced by `performance-report.ps1`: resource naming, the Azure CLI convention, the run-context file, silo scaling, the per-cohort storage reset, job waits and log harvest, and teardown with its ownership guard. |

## One-time setup

1. Sign in to Azure (`az login`).
2. Copy the parameters template. No script does this for you: without
   `parameters.local.ps1` the VM-path scripts read the committed `parameters.ps1`, whose
   blank `SubscriptionId` makes `deploy.ps1` stop.
   ```powershell
   Copy-Item benchmark/azure-throughput/scripts/parameters.ps1 `
			 benchmark/azure-throughput/scripts/parameters.local.ps1
   # edit: SubscriptionId, Location (match your Tables-account region),
   # SshPublicKeyPath (deploy.ps1 will generate the key if missing).
   ```
3. Deploy:
   ```powershell
   ./benchmark/azure-throughput/scripts/deploy.ps1
   ```
   `deploy.ps1` provisions infra, waits for cloud-init, then chains to
   `update.ps1` which publishes the silo + producer and starts the silo.

To spin up a second environment side-by-side (e.g. an experimental SKU):

```powershell
./benchmark/azure-throughput/scripts/deploy.ps1 -NamePrefix lat-exp -VmSize Standard_F8as_v6
```

The resource group becomes `rg-lat-exp` and the `~/.ssh/config` host alias becomes
`lat-exp` so the day-to-day scripts all accept `-NamePrefix lat-exp`.

`deploy.ps1` flags:
- `-NamePrefix <name>` -- names the resource group (`rg-<name>`), the VM resources and
  the `~/.ssh/config` host alias.
- `-VmSize <sku>` -- VM SKU override (`parameters.ps1` defaults to `Standard_D2as_v5`).
- `-ParametersFile <path>` -- explicit parameters file instead of auto-discovery.
- `-WalAccountCount <1..8>` -- WAL storage accounts to provision (default 1).
  `update.ps1` passes the extra accounts' table endpoints to the silo, which
  registers them as keyed WAL providers (`acct1`, `acct2`, ...), and
  `BENCH_WAL_ACCOUNTS` (through `-ExtraSiloEnv`) spreads
  the tree's WAL partitions across that many accounts, clamped to the number
  provisioned; the silo then logs a `[silo] wal-placement ...` line.
- `-PrivateNetwork` -- for subscriptions whose policy disables storage public network
  access and blocks VM public IPs. The VM gets no public IP; SSH goes through an Azure
  Bastion (Standard, tunnelling enabled) tunnel to `127.0.0.1` on a per-prefix port,
  outbound traffic through a NAT gateway, and storage through private endpoints with
  privatelink DNS. The resource group is tagged `latticeBenchNetwork=private`, and
  `update.ps1`, `run-cohort.ps1` and `vm.ps1` detect the tag and open the tunnel
  themselves. `deploy-aca.ps1 -PrivateNetwork` is the Layer 3 equivalent, and
  `performance-report.ps1 -PrivateNetwork` forwards the switch to both.

## Daily workflow

```powershell
./benchmark/azure-throughput/scripts/vm.ps1 start                # ~30s
./benchmark/azure-throughput/scripts/update.ps1                  # sync source, publish, restart silo
./benchmark/azure-throughput/scripts/run-cohort.ps1 -Vehicles 4000 -TickHz 5 -DurationSec 30
./benchmark/azure-throughput/scripts/ladder.ps1 -Rungs '4000:5','6000:5','8000:5'
./benchmark/azure-throughput/scripts/vm.ps1 logs                 # journalctl -fu lattice-silo
./benchmark/azure-throughput/scripts/vm.ps1 stop                 # deallocate; no compute charges
```

`update.ps1` flags:
- `-NoBuild` -- skip the source sync and publish and just bounce the silo; the systemd
  units are still re-rendered unless `-SkipUnitSync` is also passed.
- `-NoRestart` -- sync + publish, leave the service alone (inspect first).
- `-Clean` -- wipe `/opt/lattice/publish` and `/opt/lattice/publish-producer` before
  publishing. The build output under `/opt/lattice/src` is kept, so this forces a fresh
  publish, not a clean rebuild; it has no effect with `-NoBuild`.
- `-SkipUnitSync` -- skip re-rendering the systemd units when only source changed.
- `-NamePrefix <name>`, `-ParametersFile <path>` -- as for `run-cohort.ps1` below.

`run-cohort.ps1` flags:
- `-Vehicles <N>` -- synthetic fleet size (default 4000).
- `-TickHz <N>` -- per-vehicle samples per second (default 5).
- `-DurationSec <N>` -- producer run time (default 45).
- `-ExtraSiloEnv @{ NAME='value' }` -- arbitrary env overrides for the silo unit.
- `-NamePrefix lat-exp` -- target a non-default environment.
- `-ParametersFile <path>` -- explicit parameters file instead of auto-discovery.
- `-QuiesceTimeoutSec <N>` -- max seconds to wait for the silo's in-flight gauge to
  drain after the producer stops, before the silo is stopped (default 60; `0` skips).
- `-KeyGrowth` -- `BENCH_KEY_GROWTH=1` on the producer: a fresh key per vehicle per tick,
  so the tree grows and its leaves keep dividing (insert-heavy, split-heavy cohorts).
- `-CaptureCounters` -- attach `dotnet-counters` to the silo for the cohort.

Every cohort writes artefacts under `benchmark/.run/azure-throughput/`:
- `silo-<cohort>.log` -- silo journal (between cohort start and silo stop), with the
  runner's verdict block appended
- `producer-<cohort>.log` -- producer journal
- `sampler-<cohort>.csv` -- per-second CPU% / RSS samples from the VM

plus `counters-<cohort>.csv` when `-CaptureCounters` is set.

`ladder.ps1` flags:
- `-Rungs '<vehicles>:<tickHz>',...` -- rungs to sweep (default `1000:5`, `5000:5`,
  `10000:5`, `20000:5`, `50000:5`).
- `-DurationSec <N>` -- producer seconds per rung (default 30).
- `-CooldownSec <N>` -- pause between rungs (default 5).
- `-ResponseTimeoutSec <N>` -- `BENCH_RESPONSE_TIMEOUT_SEC` for every rung (default
  180; 30 reproduces the grain-RPC-deadline failure mode).
- `-ExtraSiloEnv @{...}` -- extra silo env merged into every cohort.
- `-DegradeThresholdPct <N>` -- stop the sweep once a rung's steady mean falls below
  `(1 - N/100)` of the best rung so far, or once a rung yields no usable throughput
  after one that did (default 0: never stop early).
- `-ResultsCsv <path>` -- output CSV (default `scripts/.ladder-results.csv`).
- `-NamePrefix <name>`, `-ParametersFile <path>` -- as for `run-cohort.ps1`.

## Workloads

`BENCH_WORKLOAD_MODE` (pass it through `-ExtraSiloEnv`) selects the `ILattice`
operation the silo dispatches per producer batch; unset or unknown means `set-many`.

| Mode | Operation |
|------|-----------|
| `set-many` | One `SetManyAsync` per producer batch (`BENCH_BATCH_SIZE` entries). |
| `set-many-atomic` | `SetManyAtomicAsync` sagas of `BENCH_ATOMIC_BATCH_SIZE` keys (default 64). |
| `set-many-atomic-2` | Single-tree `SetManyAtomicAsync` sagas of 2 keys. |
| `cross-tree-atomic-2` | `BeginAtomicWrite(...).CommitAsync()` across `{treeId}` and `{treeId}-b`, 1 key per tree. |
| `cross-tree-atomic-64` | The same cross-tree saga with 64 keys (32 per tree). |
| `set-point` | One `SetAsync` per key. |
| `set-point-mv` | `set-point` with an asynchronous materialised view attached to the tree - the A/B partner that shows whether maintaining a view perturbs the source write path. |
| `get-point` | One `GetAsync` per key, over a keyspace the silo pre-seeds at startup with one `SetManyAsync` of `BENCH_VEHICLE_COUNT` keys - on the VM (TCP ingest) path only. The silo-side default of 0 skips the pre-seed, but `run-cohort.ps1 -Vehicles` sets the same fleet size on both processes (including when `ExtraSiloEnv` contains a conflicting count). Layer 2 aggregation requires retained `[silo] preseed ... entries=N` evidence covering the offered fleet; legacy miss-path cohorts and missing logs are excluded. In cluster ingest mode (Layer 3) the silo skips this step and the producer bulk-loads the same keys into the cohort's empty tree after warm-up instead (`ILattice.BulkAppendChunkAsync`, ascending chunks of 16,384, packed leaves), logging `[producer] preseed ... entries=N method=bulk-append`. |
| `get-many` | `GetManyAsync` over the same keyspace, with the same pre-seed caveats. |

Layer 3 preseed retries are bounded to eight attempts per unlanded chunk (re-driven under the
same operation id, so a retry is idempotent) and a wall-clock
budget for the entire seed, including outstanding RPCs: 300 seconds, or one second per
1,000 keys when that is longer (`BenchPreseed.BudgetFor`; `BENCH_PRESEED_BUDGET_SEC`
overrides it). The keyspace is vehicles per silo x silos, so a flat budget failed the
larger read cells. `run-cohort-aca.ps1` widens its execution ceiling by the same excess. Successful chunks reset the attempt
counter, not the deadline; failures retain offset, exception and budget diagnostics.
The `set-point-mv` view name is `bench-{treeId}`, shared by registration and lag reporting,
so a fresh cohort cannot resume an earlier source tree's view checkpoints.

Layer 2 tables show the usable throughput cohort count per row. A partial healthy
population remains publishable; excluded or failed attempted rows become `_pending_`
instead of inheriting old measurements, while unattempted rows remain intact.
Layer 3 logs retain silo diagnostics with time and replica identity, scoped to the
cohort revision. Non-phaseA silo lines are prefixed to keep them out of the producer
throughput series. Harvest pins one ingestion snapshot, plans slices per replica and time from a
per-minute row and byte count, fetches them in parallel (each well under Log
Analytics' response limits) and merges them by time, replica and line; malformed
responses fail explicitly. Await-diag `state=pending` and `state=suppressed` lines
are dropped server-side and census lines kept at the latest per replica, census
name and minute, unless the cohort ran with `run-cohort-aca.ps1 -RawSiloDiagnostics`.
The verdict is printed (`[cohort] early verdict=`) and a `<cohort log>.fast.log`
written before the full silo harvest.

In atomic modes each saga is its own flush unit: it takes its own
`BENCH_FLUSH_CONCURRENCY` slot, is retried on its own, and is counted in `ops` or
`failed` on its own, so up to `BENCH_FLUSH_CONCURRENCY` sagas are in flight and
`inFlight` on the progress line counts sagas. A producer batch used to be one unit
whose sagas ran in sequence, which reported `ops=0` for minutes at N=4 (#3581).

## Parallel Layer 3 producer

The Orleans-client producer uses `BENCH_GENERATOR_PARALLELISM` workers (default
`Environment.ProcessorCount`; `0` also means automatic), capped at the vehicle
count. `run-cohort-aca.ps1 -GeneratorParallelism K` pins it for a cohort; omission
resets any previous pin to automatic. Workers own disjoint vehicle slices and
retain the per-vehicle tick pacing: total offered load is still vehicles x Hz,
not K times that rate. An in-progress tick finishes at the duration boundary.

Keys are formatted once before measurement. `get-point` and `get-many` pass
empty values directly to the ingest engine, which reads only their keys; write
modes still serialize the same telemetry JSON with a fresh tick timestamp.
The TCP producer and its JSON wire protocol are unchanged. The client generator
transfers up to 1,024 entries per channel item (64 bounded items), avoiding a
shared channel lock per key. The engine still receives individual entries and
retains its own batching, flush concurrency, and single pre-seed pass. In
addition to the channel, each worker and the reader can hold one chunk.

Periodic and `DONE` lines carry `genBlockedFrac` and `slipMaxMs`:

- `genBlockedFrac` is generator-seconds spent waiting for channel capacity,
  divided by elapsed seconds x worker count. It excludes CPU/scheduling lateness:
  a high value is consumer/cluster back-pressure, not a slow generator. Periodic
  values cover the reporting interval; `DONE` covers the full run. Live blocked
  writes remain observable.
- `slipMaxMs` is the run-wide maximum schedule slip across workers, including
  overrun of an unfinished tick, not just the last completed tick.

`performance-report.ps1` grades a cohort producer-bound (a warning, and its cell
rendered as a `>= X` lower bound) only when the same `DONE` line reports slip
above 1,000 ms AND `genBlockedFrac` below 0.2, the cluster kept pace with what was
generated (the cohort completed at least 90% of the `DONE avg` rate), AND the
generator fell behind its offer (`DONE avg` below 90% of the offered rate). High
slip with high channel-wait time is consistent with a saturated cluster and is NOT
marked producer-bound, even when achieved throughput is below offered load. Slip still
includes lateness accumulated during channel waits; the wait fraction is what
distinguishes that case from generation falling behind without back-pressure.
The rule uses paired full-run totals, never maxima from different windows.
Legacy logs without both fields, and logs without `DONE`, cannot establish a
producer bottleneck and are not flagged. Re-run known producer-limited legacy
cells with the new producer before making a cluster-ceiling claim.

Scaling ratios are omitted when the cell or its 1-silo anchor is producer-bound,
and charts omit affected workload curves rather than plot a misleading plateau.
An omission note appears only when a curve was actually excluded. Resume and
dry-run aggregation (both `-Layer3 -DryRun` and `-Layer 3 -DryRun`) re-read retained
logs; replay selects the latest state containing measurements for the requested layer,
and a Layer 1 or Layer 2 replay leaves the other document block unchanged. The evidence is retained in cohort
state as `producerSlipMaxMs`, `producerGenBlockedFrac`, `producerGeneratedPerSec`
and the resulting `producerBound` verdict.

For a local generator-only measurement, build the Producer project in Release,
then run its DLL with `--dry-run`. This bypasses TCP, Orleans, Azure credentials,
and pre-seeding, but drains the same channel adapter into a no-op sink:

```powershell
$env:BENCH_WORKLOAD_MODE = 'get-many'
$env:BENCH_VEHICLE_COUNT = '1000000'
$env:BENCH_TICK_HZ = '10'
$env:BENCH_DURATION_SEC = '10'
$env:BENCH_GENERATOR_PARALLELISM = '4' # Repeat with 1, keeping load unchanged.
dotnet benchmark\azure-throughput\Producer\bin\Release\net10.0\VehicleFleetSimulator.AzureThroughput.Producer.dll --dry-run
```

Compare `DONE avg` and verify `dry-run drained` equals `DONE total`. This measures
local generation/queue capacity, not cluster throughput or a guaranteed parallel
speedup. No producer replicas or sliced pre-seeding are required by this path.

## Auto-shutdown safety net

The Bicep deploys a DevTestLab `shutdown-computevm-<vm>` schedule that fires at
**19:00 UTC daily** (configurable via `AutoShutdownTime` / `AutoShutdownTimeZone`
in `parameters.local.ps1`). If you forget `vm.ps1 stop`, the VM deallocates
automatically.

## Reading the results

`run-cohort.ps1` prints a self-contained summary block (values are placeholders):

```
=== Cohort complete ===
Host         : <vCPU> vCPU / <MiB> MiB / <kernel>
Cohort       : v<vehicles>-h<tickHz>-<durationSec>s-<utc>
Producer     : <systemd state of lattice-producer>
  [producer] DONE total=<n> elapsed=<s>s avg=<n> msg/s
Silo FINAL   : [silo] FINAL ops=<n> failed=<n> discarded=<n> elapsed=<s>s active=<s>s ...
Steady mean  : <n> e/s (n=<samples> samples[ incl. <k> stalled (rate=0)], t=<a>..<b>s: first non-zero at t>=15s to last non-zero) inFlight med/max=<n>/<n>
FINAL active : <n> entries in <s>s active = <n>/s
Drain tail   : <n> trailing rate=0 sample(s) post-producer
Silo CPU     : avg <pct>% / peak <pct>% (of one vCPU)
System CPU   : avg <pct>% / peak <pct>%
Silo RSS peak: <GiB> GiB (of <GiB> GiB)
Diagnostics  : stall-watchdog=<n>  wal-slot=<n>  wal-append=<n>  exceptions=<n>  failed-samples=<n>
Verdict      : HEALTHY | DEGRADED | WEDGE | FAILED
Logs         : <silo log>
             : <producer log>
             : <sampler csv>
```

`Steady mean` is the **primary** throughput number: the mean of the silo's
per-second rate samples from the first non-zero sample at `t >= 15s` to the last
non-zero sample, which trims both the warm-up ramp and the post-producer drain.
Zero-rate seconds inside that window are stalls and are counted (the earlier
`rate>0` form dropped them, overstating a cohort that stalled mid-run). `FINAL active`
-- entries / active window, from the first accepted batch to the last settled flush --
is a secondary diagnostic; the drain tail inflates its denominator when the silo
wedges, so it is flagged `(drain-inflated; ignore)` on a `WEDGE` verdict. A `FINAL`
line reporting `unresolved > 0` (work still in flight when the engine's tail budget
expired) grades the cohort `WEDGE`. The CPU figures are per-second deltas.

`Diagnostics` counts `[stall-watchdog] WEDGE DETECTED` bursts, the `[wal-slot*`
and `[wal-append*` lifecycle token families, exceptions attributable to the cohort,
and per-second samples that reported failures. A non-zero watchdog, wal-slot, or
wal-append count indicates a real wedge-shape. Re-opening `wedge-plan.md` takes the
evidence triad its section 23.4 sets out: a `[stall-watchdog]` firing, a non-trivial
dominant `[wal-slot]` / `[wal-append]` lifecycle stage, and no `[silo] grain-rpc-deadline`
line (failures that come with that line are the harness's own RPC deadline, not a wedge).

`ladder.ps1` produces a CSV with one row per rung: vehicles, tickHz, duration,
written, failed, active seconds, steady mean, active-avg, drain-tail samples, total
elapsed, silo CPU peak and average, system CPU peak, silo RSS, verdict, and a UTC
timestamp. Default location:
`scripts/.ladder-results.csv` (gitignored). Each row comes from the
`LatticeBench.CohortResult` object `run-cohort.ps1` returns; a rung whose cohort threw
is recorded with verdict `ERROR`.

## Saturation knobs

`wedge-plan.md` section 23.3 (in this folder) catalogues what each knob bounds and
when to turn it, as of 2026-06-04; its defaults are a snapshot from that date. The
current short version, in the order an investigator reaches for them:

| Knob | Default | What it does |
|------|---------|--------------|
| `BENCH_VEHICLE_COUNT`, `BENCH_TICK_HZ` | 4000, 5 (`run-cohort.ps1` defaults) | Offered rate. The producer's own fallbacks, when nothing sets them, are 1000 and 5. |
| `BENCH_RESPONSE_TIMEOUT_SEC` | 30 | Silo grain-RPC deadline. **Raise to 180 when saturating** or you'll see `[silo] grain-rpc-deadline` failures that look like wedges but aren't. The `ladder.ps1` script pins this to 180 by default for exactly this reason. That label is used only for an Orleans messaging-layer response timeout (`Response did not arrive on time ...`); every other flush failure - including any other `TimeoutException` and a transient storage fault, which reaches the client as `LatticeSaturatedException` with source `WalStorageFault` (issue #6863) - is logged as `[silo] flush of N failed (mode=...) <exception type>: <message>`, and raising this timeout does nothing for it. |
| `BENCH_BATCH_SIZE` | 4096 | Entries per `SetManyAsync`. |
| `BENCH_FLUSH_CONCURRENCY` | 8 | Parallel in-flight flush units the ingest engine dispatches (one saga per unit in the atomic modes; see [Workloads](#workloads)). |
| `BENCH_POINT_FANOUT` | `BENCH_FLUSH_CONCURRENCY` | Concurrent calls per flush slot in the point modes (`set-point`, `set-point-mv`, `get-point`). The ACA cohort script sets it to the per-silo flush bound so point-mode in-flight scales linearly with silo count. |
| `BENCH_WAL_PARTITIONS` | `LatticeOptions.DefaultWalPartitions` (currently 8) | WAL grain count per tree. Pairs with `BENCH_FLUSH_CONCURRENCY`. Inherited from the shipping default so the bench tracks the library; override explicitly to A/B against a non-default fan-out. |
| `BENCH_WAL_MAX_PENDING_BATCHES` | `LatticeOptions.DefaultWalMaxPendingBatches` (currently 16) | Per-partition WAL pipeline depth. Inherited from the shipping default so the bench tracks the library; see [WAL Tuning](../../docs/lattice/wal-tuning.md) for the storage-account-throughput envelope above which raising this further stops helping. |
| `BENCH_SET_MANY_FANOUT_BUDGET_SEC` | `LatticeOptions.DefaultSetManyFanOutBudget` (currently 30) | Seconds `ILattice.SetManyAsync` may spend awaiting its per-shard fan-out before refusing the call with `LatticeSaturatedException` (`SetManyFanOut`). Inherited from the library default, which is finite from 10.0 ([#3386](https://github.com/NSTA1/Orleans.Lattice/issues/3386)), so the rig measures out-of-the-box behaviour. Set `0` for `Timeout.InfiniteTimeSpan` to reproduce the pre-10.0 unbounded fan-out, which is the [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348) collapse itself. |
| `BENCH_WAL_ADMISSION_CALL_BUDGET_SEC` | `LatticeOptions.DefaultWalAdmissionSaturationCallBudget` (currently 15) | Seconds **one top-level call** may spend waiting at the WAL admission saturation gate, summed across every append and every retry layer (`LatticeOptions.WalAdmissionSaturationCallBudget`). Inherited from the library default, which is finite from 10.0 ([#3390](https://github.com/NSTA1/Orleans.Lattice/issues/3390)). Set `0` for `Timeout.InfiniteTimeSpan`, the pre-10.0 default: only the per-append `WalAdmissionSaturationWaitBudget` then applies and the three nested retry layers each open a fresh one - the multiplication [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348) names as remedy 3, recorded in its cohort logs as `10488ms of that was saturation back-off` against a 5 s per-append budget. |
| `BENCH_TX_REGISTRY_SHARDS` | `1` (silo), `8` (via `-TxRegistryShards`) | Saga decision registry shards per tree (`LatticeOptions.TxRegistryShardCount`, [#3501](https://github.com/NSTA1/Orleans.Lattice/issues/3501)). The library default of `1` is the unsharded layout; `run-cohort-aca.ps1` opts in to `8` so atomic cohorts measure the sharded ceiling of about 100 sagas/s per shard. Clamped to `1..256`. |
| `BENCH_TREE_ID` | rotates per cohort | Pin to re-use an existing WAL partition; otherwise every cohort starts on an empty manifest. |

All of these can be passed via `-ExtraSiloEnv @{ NAME = 'value' }` to `run-cohort.ps1`,
except that the offered rate comes from `-Vehicles` / `-TickHz`: on the silo,
`BENCH_VEHICLE_COUNT` only sizes the read-mode pre-seed and `BENCH_TICK_HZ` is not read.

The silo and producer read many more `BENCH_*` variables (WAL pipeline and coalescing
toggles, saturation-sampler thresholds, the leaf-storage kind, multi-account WAL
fan-out, the Layer 3 clustering knobs). The
[`azure-throughput-rig` skill](../../.github/skills/azure-throughput-rig/SKILL.md)
catalogues them; the rig's `Silo/`, `Producer/` and `Engine/` sources are the authority.

## A/B-ing a WAL optimisation

```powershell
# Baseline arm.
./scripts/run-cohort.ps1 -Vehicles 4000 -TickHz 5 -DurationSec 60 `
	-ExtraSiloEnv @{ BENCH_WAL_ELIMINATE_CANDIDATE_ROW = 'false'; BENCH_TREE_ID = 'ab-baseline' }

# Candidate arm.
./scripts/run-cohort.ps1 -Vehicles 4000 -TickHz 5 -DurationSec 60 `
	-ExtraSiloEnv @{ BENCH_WAL_ELIMINATE_CANDIDATE_ROW = 'true'; BENCH_TREE_ID = 'ab-candidate' }
```

Keep `Vehicles`, `TickHz`, `DurationSec` identical between arms so the only
changed variable is the option under test. Pinning `BENCH_TREE_ID` per arm
tags the WAL partition keys but is not required for cohort correctness; the
default per-cohort rotation keeps each measurement starting from an empty
manifest.

## Tearing down

```powershell
# Stops billing for compute (storage + PIP still bill at ~$14/month idle).
./benchmark/azure-throughput/scripts/vm.ps1 stop

# Full teardown.
az group delete --name rg-lat --yes --no-wait
```

## Caveats

- The VM harness measures **end-to-end throughput of the `BENCH_WORKLOAD_MODE`
  operation** with a single silo and a single lattice tree (the cross-tree modes
  also write a sibling `{treeId}-b` tree, and `set-point-mv` also maintains a
  materialised view of the tree). It is not a proxy for the partitioned-WAL benchmark
  (`benchmark/host/Bench.WalAzureTable`), which is a structural correctness probe.
- Managed identity role propagation can take up to 60s after `deploy.ps1`
  completes. `deploy.ps1` waits for cloud-init to finish before chaining to
  `update.ps1`, which is usually enough; if the silo's first WAL write fails
  with a 403, wait a minute and run `update.ps1` again to bounce the silo.
- Each vehicle has one key, the `Guid.ToString("N")` form of a GUID derived from
  its index, so every write overwrites that vehicle's key; the tree hashes keys to
  shards, so load spreads evenly across them. To skew the distribution, change the
  vehicle-id derivation in `Producer/Program.cs` (TCP producer) and
  `Producer/ChannelGenerator.cs` (Orleans-client producer), and in
  `Engine/BenchPreseed.cs`, which mirrors it for the read-mode pre-seed.

## Historical context

- `wedge-plan.md` -- residual WAL wedge investigation, closed after section 23
  (the F8-on-VM re-verification cohorts).
- `throughput.md` -- performance follow-up. Section 25 is the 2026-06-04
  `Standard_F8as_v6` sweep; the later `Standard_D4as_v5` baselines are in sections
  27, 30 and 34.5 (section 31 is the `Standard_D8as_v5` ceiling and section 32 a D4
  wedge observation). The saturation-knobs catalogue is in `wedge-plan.md`
  section 23.3.

## Layer 3 (multi-silo, Azure Container Apps)

`performance-report.ps1 -Layer 3` (or `-Layer3`) measures the same engine and workload set
against N silos. It provisions a rig with `scripts/deploy-aca.ps1` (or reuses
one with `-ReuseAca <prefix>`), runs at least `-N` cohorts (default 3) of every workload
at each count in `-SiloCounts` (default `1, 2, 4, 6, 8`) through `scripts/run-cohort-aca.ps1`,
and deletes the resource group afterwards unless `-KeepAca` is set or the rig was
reused. `-Resume` continues an interrupted sweep from the state saved under its prefix, so
repeat that prefix with `-NamePrefix` (or `-ReuseAca` for a rig that was kept). Both scripts can
also be run by hand.

`-Layer3Rigs K` runs the sweep on K identical rigs in parallel: the report splits the
workloads between them itself (every silo count of a workload on one rig, deterministically),
provisions them concurrently or uses a comma-separated `-ReuseAca a,b,c`, runs one sweep per
rig as a child process (log: `benchmark/.run/performance-report/<prefix>/sweep.log`), merges
the rigs' cells and renders the document once. `-Layer3OverlapHarvest` runs a cohort's Log
Analytics harvest in the background while the next cohort runs, for every cohort whose result
cannot change what the sweep does next. `-Layer3WalAccounts N` spreads every cohort's WAL
across N storage accounts. Every cohort also records each storage account's own Azure Monitor
metrics (transactions, throttling, server and end-to-end latency), which the multi-silo
document renders per cell beside the grid, so a knee can be attributed to the account or to
Lattice.

Between cohorts the silo-count change (`Set-AcaSiloCount` in `scripts/aca-common.ps1`) does
not return until every superseded silo revision has drained: it polls the app's full revision
list and the replicas of the newest retired revisions, and fails closed with the lingering
revision names if they have not retired within the timeout. A deactivated revision keeps
serving for 30-60 s, so this adds roughly that much per silo-count transition, but it stops an
old revision's replicas from overlapping the next cohort's warm-up (#3588).

A provisioning run names its rig from `-NamePrefix <prefix>` when given, otherwise from
a fresh prefix. To sweep a rig you provisioned yourself, run
`scripts/deploy-aca.ps1 -NamePrefix <prefix>` first, pass `-ReuseAca <prefix>`, and
delete the rig yourself afterwards (a reused rig is kept). `performance-report.ps1`
lower-cases the prefix it is given, strips its hyphens and refuses one still longer
than nine characters, and `-ReuseAca` looks the rig's run context up under that cleaned
name, so deploy a rig you mean to reuse under a prefix already in that form.

Layer 3 publishes completed-work throughput, not offered load. A cell whose first
cohort is graded `HEALTHY`, is not producer-bound and completes at least
`-SaturationRatio` (default 0.9) of the load it offered is re-run at double the
per-silo rung, at most `-MaxRungEscalations` (default 3) times,
and a cell still keeping up with its offer after that is published as a `>= X` lower
bound; `-SaturationRatio 0` turns escalation off. A read cohort whose log has no
`[producer] preseed ... entries=N` line read an empty keyspace: it is graded
`UNSEEDED`, re-run at the same rung up to twice, and left out of the aggregate.
`-Layer3ClientsPerSilo` (default 4) sets the producer's Orleans clients per silo. The
sweep also forwards `-SetManyFanOutBudgetSec` and `-WalAdmissionCallBudgetSec`
(defaults `30` and `15`), and `-WalAppendCoalescingInFlightThreshold` and
`-WalSaturationRecoveryReleaseBatch` (default `-1`), to every cohort, with the meanings
of the matching `run-cohort-aca.ps1` parameters below; the `run-cohort-aca.ps1`
parameters it does not set, `-ResponseTimeoutSec`, `-TxRegistryShards` and
`-ResetStorage` among them, run at their defaults.

`scripts/deploy-aca.ps1` provisions resource group `rg-<prefix>`, tagged with the prefix
so teardown can prove it owns the group: a container registry (images built remotely
with `az acr build`, so no local Docker; both build in parallel in the background while the
rest provisions, from a staged copy of just the two projects' closure rather than the repo root), one storage account for the WAL, Orleans
clustering and grain state, Log Analytics, a Container Apps environment, the silo app,
and the producer as a manually triggered ACA Job in Orleans-client mode. It does not size
the silo app for a measurement: each cohort pins its own replica count.

| Parameter | Default | Meaning |
|-----------|---------|---------|
| `-NamePrefix` | (required) | Run prefix every resource name derives from. |
| `-Location` | `westus3` | Azure region. |
| `-SiloCpu`, `-SiloMemoryGi` | `4`, `8` | vCPU and GiB per silo replica, also used for the producer job (ranges 1-4 and 1-8). |
| `-SiloCount` | `2` | Recorded in the run context only; `run-cohort-aca.ps1 -SiloCount` sets the real replica count. |
| `-ReuseRg` | off | Provision into an existing `rg-<prefix>` from an earlier run (it must carry the rig's tag). Without it, an existing group is refused. Existence checks come from one inventory of the group, and the extra-WAL silo update and park are skipped when the app is already wired to the same accounts. |
| `-SkipImageBuild` | off | Reuse the images already in the registry, for a `-ReuseRg` redeploy. |
| `-PrivateNetwork` | off | The policy-compliant private topology: an internal-only environment on a VNet, storage behind a private endpoint with public access and shared keys disabled, a user-assigned identity for the silos, the producer and image pulls, and NAT-gateway egress. Reusing a group provisioned with it (`-ReuseRg`) requires passing it again. |
| `-WalAccountCount` | `1` | Storage accounts the WAL can be spread across (1-8). Values above 1 add WAL-only accounts `st<prefix>w1..` wired into the silos as keyed WAL providers; `run-cohort-aca.ps1 -WalAccounts` selects how many a cohort uses. A `-ReuseRg` run adds accounts to an existing rig and never removes one. |

It writes the run context to `benchmark/.run/aca/<prefix>.context.json`, which is
gitignored. The file holds the registry and storage credentials, so do not share it.

`scripts/run-cohort-aca.ps1 -NamePrefix <prefix> -SiloCount <N>` runs one cohort. With
`-ResetStorage` on (the default, #3458) it first parks the silos and deletes every table
in the rig's storage account except the clustering table (`OrleansSiloInstances`), then
points the cohort at freshly named WAL and grain-state tables; pass
`-ResetStorage:$false` to keep the older accumulate-across-cohorts behaviour. It then
pins the silo app to exactly N replicas under a per-cohort tree id (and an Orleans
cluster id derived from it), runs the producer job, and parks the silos at zero again -
in a `finally` as well, so a failed cohort does not leave replicas billing. Last,
`scripts/complete-cohort-aca.ps1` harvests the producer and silo logs from Log Analytics into
`benchmark/.run/aca/<prefix>.n<N>.<workload>[.<CohortTag>].log`, appends one
`[storage-metrics]` line per storage account the cohort used, and appends the same
verdict block Layer 2 writes: `HEALTHY`, or `WEDGE` when the producer printed no DONE
marker, no window was productive, the cumulative `ops` count stopped advancing for
`-FreezeWedgeSec` seconds while work was in flight, or a multi-account cohort's WAL
placement was not confirmed. A saturated cohort that kept completing work stays
`HEALTHY`, with its failures and any `FINAL` unresolved entries (its backlog when the
in-flight-tail budget expired) carried as data; Layer 2 grades unresolved entries `WEDGE`.
A read cohort whose `[producer] read-verify-final` lines report any `mismatch` or
`missing` reads is graded `INCONSISTENT`, overriding `HEALTHY` and `WEDGE`: a wrong
answer is a correctness failure, whatever the throughput. `-DeferHarvest` returns
before that step and leaves it to `complete-cohort-aca.ps1 -PendingHarvestPath <path>`.

| Parameter | Default | Meaning |
|-----------|---------|---------|
| `-NamePrefix`, `-SiloCount` | (required) | The rig (read from its run context) and the silo count, 1-30. |
| `-WorkloadMode` | `set-many` | `BENCH_WORKLOAD_MODE` (see [Workloads](#workloads)). |
| `-DurationSec` | `45` | Producer run time. |
| `-VehiclesPerSilo`, `-TickHz` | `1200`, `5` | Offered load **per silo**: the cohort offers `VehiclesPerSilo x SiloCount` vehicles, so every cell offers the same load per silo. |
| `-BatchSize`, `-FlushMs`, `-FlushConcurrencyPerSilo` | `4096`, `50`, `8` | Ingest batch size, flush interval, and per-silo in-flight flushes (the cohort runs `FlushConcurrencyPerSilo x SiloCount`). |
| `-ShardCount`, `-WalPartitions` | `64`, `16` | Tree shape, not scaled by the silo count; the producer reshards the tree to `-ShardCount` before load starts. |
| `-ClientsPerSilo` | `4` | Orleans clients the producer opens per silo (64 at most in total). |
| `-GeneratorParallelism` | `0` | `BENCH_GENERATOR_PARALLELISM` for the producer job (0-1024); `0` lets the producer use its own `Environment.ProcessorCount` (see [Parallel Layer 3 producer](#parallel-layer-3-producer)). |
| `-ResponseTimeoutSec`, `-WarmUpBudgetSec`, `-InFlightTailBudgetSec` | `420`, `400`, `120` | Grain-call deadline, wall-clock ceiling on the producer's warm-up retries, and the drain allowed before `FINAL`. |
| `-WalReplayQueueDepth` | `64` | `BENCH_WAL_REPLAY_QUEUE_DEPTH` for the silos. |
| `-SetManyFanOutBudgetSec`, `-WalAdmissionCallBudgetSec` | `30`, `15` | The two saturation budgets from [Saturation knobs](#saturation-knobs); `0` means infinite, the library default. |
| `-TxRegistryShards` | `8` | Saga decision registry shards per tree, passed as `BENCH_TX_REGISTRY_SHARDS`. Pass `1` for the unsharded library default. |
| `-WalAppendCoalescingInFlightThreshold`, `-WalBatchedSingleEntryAppends`, `-WalMergeConcurrentDispatches`, `-WalSaturationRecoveryReleaseBatch`, `-WalSaturationAcuteOnly` | `-1` | A/B arms for WAL behaviours. `-1` sets nothing, so the silo keeps its own default (see below). The coalescing threshold and recovery-release batch pass any value from `0` up (`0` turns coalescing off, or releases every parked waiter); the three boolean arms should be pinned as `0` or `1`. |
| `-WalMaterialiserPinBuckets` | `-1` | Floor on the durable pin buckets per pin shard (#3576). `-1` sets nothing, so the silo keeps the library default; any value from `1` up is passed as `BENCH_WAL_MATERIALISER_PIN_BUCKETS`. |
| `-ResetStorage` | `$true` | Empty the rig's storage before the cohort (above). |
| `-WalTable`, `-GrainStateTable` | `OrleansLatticeWal`, `OrleansLatticeGrainState` | Table names. Under `-ResetStorage` they are replaced by fresh `Wal<stamp>` / `Gs<stamp>` names unless passed explicitly. |
| `-TreeId`, `-CohortTag` | generated, none | Tree name (default `l3-<workload>-n<N>-<stamp>`), and a tag that keeps repeated cohorts' logs apart. |
| `-ExtraSiloEnv` | none | Extra `NAME=value` silo environment variables, applied last; a later cohort that does not name them removes them (see below). |
| `-SettleSec` | `30` | Wait for cluster membership before starting the producer. |
| `-FreezeWedgeSec` | `60` | Longest tolerated mid-run freeze - the cumulative `ops` count not advancing while `inFlight` stays above zero - before the cohort is graded `WEDGE`; `0` disables the check. |
| `-WalAccounts` | `1` | Storage accounts the cohort's WAL partitions are spread across (1-8); the producer performs the spread after warm-up. Refused up front if the rig has fewer. |
| `-DeferHarvest` | off | Return once the producer has finished and the silos are parked; the harvest, storage metrics and grading run later through `complete-cohort-aca.ps1`. |
| `-KeyGrowth` | off | `BENCH_KEY_GROWTH=1` on the producer job: write modes write a fresh key per vehicle per tick, so the tree grows and its leaves keep dividing. Without it a rung rewrites the same keys every tick and never splits a leaf. |
| `-PreseedKeyCount`, `-PreseedStartOffset` | `0`, `0` | Read modes only (`BENCH_PRESEED_KEY_COUNT` / `BENCH_PRESEED_START_OFFSET`). The tree size the producer seeds, decoupled from the fleet (`0` = the fleet), and the key index the seed starts at, so a cohort can extend a tree an earlier cohort seeded. See [Tree-size sweep](#tree-size-sweep). |
| `-PreseedSkip` | off | Read modes only (`BENCH_PRESEED_SKIP=1`): reuse the tree as already seeded to `-PreseedKeyCount`; the producer logs `method=reuse`. |
| `-PreseedStallSec`, `-PreseedKeysPerSecFloor` | `0`, `1000` | Read modes only. `-PreseedStallSec` (`BENCH_PRESEED_STALL_SEC`) fails the seed only when no chunk has landed for that many seconds, and without `BENCH_PRESEED_BUDGET_SEC` lifts the wall-clock budget, so a multi-hour seed is bounded by progress rather than a rate guess (`0` = off). `-PreseedKeysPerSecFloor` is the seed rate the execution ceiling and the job's `--replica-timeout` (capped at 86,400 s) are sized for. |
| `-ReadKeySpace` | `0` | `BENCH_READ_KEY_SPACE`: reads stride over this many seeded keys instead of the fleet's own (`0` = the fleet), so a large tree is read across its whole keyspace rather than a fleet-sized hot set. |
| `-TreeSizeLadder` | none | Read modes only (`BENCH_TREE_SIZE_LADDER`): a comma-separated, strictly ascending list of tree sizes. In one producer execution the producer grows one tree to each size in turn (bulk-appending only the new keys) and runs a `-DurationSec` read measurement over every seeded key after each, so the silos stay warm between rungs. Supersedes the four options above. The execution ceiling and `--replica-timeout` widen to cover the largest rung's seed plus every measurement. See [Tree-size sweep](#tree-size-sweep). |

Silo environment variables do not persist across cohorts on one rig. Each cohort applies
its variables with one `az containerapp update --set-env-vars`, which merges into the app's
environment, so the same update also passes `--remove-env-vars` for every variable an
earlier cohort set that this cohort does not name (#3514). Secret-backed variables and the
`deploy-aca.ps1` baseline are kept. A `-1` arm therefore runs the silo's own default, and
the removal rides the same update, so each cohort still mints exactly one revision.

Neither script deletes the rig. `performance-report.ps1` tears down a rig it provisioned
itself unless `-KeepAca` is set, and keeps a rig it reused. For a rig you deployed by
hand, or kept, delete `rg-<prefix>` yourself, or dot-source `scripts/aca-common.ps1` and
run `Invoke-AcaTeardown -NamePrefix <prefix>`, which checks the ownership tag before
deleting.

## Tree-size sweep

`benchmark/tree-size-report.ps1` answers a different question from the
throughput sweeps: how point-read latency changes as **one tree grows**. It drives
`run-cohort-aca.ps1` on a Layer 3 rig (`-NamePrefix`, provisioned with
`deploy-aca.ps1`) and publishes
[`docs/lattice/performance-tree-size.md`](../../docs/lattice/performance-tree-size.md).

- **One cohort per silo count.** Each runs `run-cohort-aca.ps1 -TreeSizeLadder` on
  fresh storage: one producer execution grows one tree rung by rung, bulk-appending only
  the keys between the previous size and this one, and after each rung reads uniformly
  over every seeded key for `-DurationSec` on the same, already warm cluster. The
  producer brackets each rung with
  `[producer] tree-size-rung index=.. rung=.. phase=seed|measure|end` markers, and the
  driver splits the cohort log on them. A run ends with
  `[producer] tree-size-ladder complete rungs=.. seeded=..`.
- **Ladder** (`-Sizes`, default 1 M, 3 M, 6 M, 10 M keys) at 1 silo.
- **Silo axis** (`-SiloAxisSizes`, default 1 M and 10 M, at `-SiloCounts` 2 and 4,
  plus the 1-silo ladder), with the offered load per silo held constant.
- **Seed timing.** Every rung's seed line records its `elapsedMs`, so each cohort also
  yields the cumulative time to seed every size at its silo count.

Why warm: an earlier design re-read a tree seeded by an earlier cohort on freshly
started silos. A bulk-loaded tree opened by a cold cluster replays its WAL leaf by
leaf, serialised per partition, so those cohorts measured recovery rather than reads
and graded `WEDGE`. Cold-start latency over a large tree is a separate measurement.

Each rung publishes the producer's client-side read latency from its
`[producer] read-latency-final window=steady ...` line (t >= 15 s of the rung's
measurement), and the page marks the knee: the first size whose p95 degrades against
that silo count's small-tree baseline (see the noise band below). The seed success line adds
`elapsedMs=.. segmentStart=.. segmentEntries=..`, and a long seed logs a
`[producer] preseed-progress` line every 1,048,576 keys. A silo count whose cohort
leaves rungs unusable is retried once; the better attempt is kept. A multi-hour seed
is bounded by progress, not by a rate guess: `-PreseedStallSec` (default 900) fails it
only when no chunk lands for that long, and `-PreseedKeysPerSecFloor` (default 250)
sizes the execution ceiling. `-GrainCollectionAgeSec` (default 0, the Orleans default)
sets the silos' `BENCH_GRAIN_COLLECTION_AGE_SEC`. A short age speeds a large seed, because
leaves the seed has passed deactivate instead of running their periodic timers, but leave
it unset for published numbers: a bulk-loaded leaf's checkpoint is the WAL position at which it was loaded, so
each reactivation replays its partition from there, and at 60 s the 3 M-key read p95 rose to
10-24 s.

**Consistency, not just latency.** Every read is also checked for correctness, and
repeats bound the run-to-run variance:

- **Read verifier.** The preseed writes `BenchPreseed.PayloadFor(index)` under each key,
  so the producer can check every read against its expected value with no extra
  storage round trip. `BENCH_READ_VERIFY_SAMPLE` sets the stride: unset checks every
  read, `N` checks one in `N`, and `0` turns it off. Each rung logs
  `[producer] read-verify-final verified=.. mismatch=.. missing=.. unverifiable=.. sample=..`.
  A wrong value (`mismatch`) or a seeded key read back absent (`missing`) is a
  correctness failure. The rung is graded `INCONSISTENT`, it is never usable and the knee
  skips it, and `complete-cohort-aca.ps1` grades the whole cohort `Verdict : INCONSISTENT`,
  which `performance-report.ps1` does not count as HEALTHY. An inconsistent attempt is
  never retried away: it is kept, and `-Resume` does not re-run it.
- **Full re-read probe.** To find which keys a `missing` count lost, run the producer with
  `BENCH_PROBE=verify-all` against the kept tree: it re-reads every seeded key read-only,
  point-reads each miss, and logs every absent key with its seed offset and chunk, the
  tree's entry count and the orphaned-leaf survey (`[probe] ...` lines, then
  `[producer] probe DONE`). `BENCH_PROBE_PARALLELISM` (default 4) bounds the chunks read
  at once.
  `BENCH_PROBE_STEPS` (default `verify,count,orphans`) selects and orders the steps -
  `orphans` alone runs just the survey - and `BENCH_PROBE_RANGE=start:end` narrows the
  verify step to those key indexes.
- **Repeats.** `-Repeats N` (default 1) runs each silo count's ladder `N` times on fresh
  storage (cohort keys `ladder-n<S>`, `ladder-n<S>-r2`, ...). A rung publishes the median
  p50/p95/p99 and seed time with the p95 range and `n`. When the p95 spread
  ((max - min) / median) exceeds `-SpreadGatePct` (default 30) and the absolute range
  (max - min) also exceeds `-SpreadFloorMs` (default 3 ms), the rung is flagged `(wide)`.
  The flag is advisory and never fails a rung: at single-digit milliseconds one slow
  repeat moves the spread past 30%. Any inconsistent repeat makes the merged rung
  `INCONSISTENT`, which remains the only hard failure.
- **Noise band.** Each silo count's baseline is its smallest usable, consistent rung. A
  larger rung is degraded when its median p95 is at least `-KneeFactor` (default 1.5)
  times the baseline's median **and** its fastest repeat is slower than the baseline's
  slowest (`p95Min` above the baseline's `p95Max`), so the two bands do not overlap. The
  knee is the first degraded rung, and the table's last column reads `baseline`, `yes`,
  `no` or `INCONSISTENT`. `-DryRun` accepts `-KneeFactor`, `-SpreadGatePct` and
  `-SpreadFloorMs` and regrades the saved results without re-running anything.
  `-DegradeP95Ms` and `-DegradeFactor` are retired: still accepted, ignored by grading.

Iterate on consistency at small sizes first, for example
`-Sizes 100000,300000 -SiloAxisSizes 100000 -SiloCounts 2 -Repeats 3`, and widen the
ladder only once those show no mismatches (`missing=0`, `mismatch=0`).

```powershell
./scripts/deploy-aca.ps1 -NamePrefix latsz1
../tree-size-report.ps1 -NamePrefix latsz1          # full sweep, rewrites the page
../tree-size-report.ps1 -NamePrefix latsz1 -Resume  # continue an interrupted sweep
../tree-size-report.ps1 -DryRun                     # re-render the page from state.json
az group delete --name rg-latsz1 --yes --no-wait
```

State lives in `benchmark/.run/tree-size-report/<prefix>/state.json`; `-Resume` skips
every silo count whose ladder is already fully usable. `-SkipDocUpdate` measures without touching the page.
`scripts/Test-TreeSizeReport.ps1` is the parameterless self-test of the parser and
renderers.