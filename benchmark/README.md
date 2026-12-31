# Orleans.Lattice - Benchmark Stack

> **Why this exists.** The benchmark suite is the regression alarm for
> `Orleans.Lattice`. Every scenario is a fixed, reproducible workload that
> produces a small set of summary scalars - commit p99, commits/s, sink
> publish/drop rates, replication ship/apply latency, cache hit ratio, GC
> pressure, microbench timings. Those scalars are pushed into the
> [history stack](./history/README.md) and rendered as run-over-run trend
> lines in Grafana, so a performance regression caused by a refactor, a
> dependency bump, or a tuning change shows up as a visible step in the line
> and the offending commit (`git_sha` is part of every sample's labels) is one
> click away. Treat the suite as a CI-grade tripwire: run the relevant
> scenarios before merging anything that touches the hot path.

End-to-end benchmark suite driven by the scenario files under `benchmark/scenarios/` and catalogued in [`benchmark-scenarios.md`](./benchmark-scenarios.md).

The stack is brought up via `docker compose` and driven through the Vehicle Fleet
Simulator's HTTP API (`samples/VehicleFleetSimulator/`). A single PowerShell script
selects the scenario and runs end-to-end:

```powershell
./benchmark.ps1 current-state-no-replication
```

## Layout

```
benchmark/
|-- benchmark.ps1                    # Single-parameter runner (scenario slug). Captures
|                                    # results.json + opportunistically pushes to history.
|-- benchmark-all.ps1                # Sweep runner: invokes benchmark.ps1 for every scenario.
|-- benchmark-attribution.ps1        # Diagnostic attribution matrix: sweeps the WAL, Azure
|                                    # Table WAL and atomic-saga scenarios across a grid of
|                                    # WAL knobs.
|-- initialise.ps1                   # One-time per-host fleet-size calibration (see below).
|-- performance-report.ps1           # End-to-end perf-report orchestrator: provisions an
|                                    # Azure VM via azure-throughput/scripts/, runs Layer 1
|                                    # (BDN microbench) + Layer 2 (silo + producer cohorts),
|                                    # aggregates results, rewrites the marker blocks in
|                                    # docs/lattice/performance-single-silo.md, and tears
|                                    # the VM down. See the dedicated section below.
|-- start-history.ps1                # Bring up the long-lived history stack only (and open its
|                                    # Grafana); stop it with `./benchmark.ps1 -CloseHistory`.
|-- benchmark-scenarios.md           # Authoritative scenario plan.
|-- Directory.Build.props            # Excludes the harness assemblies from code coverage.
|-- docker-compose.yml               # Base topology (single cluster).
|-- docker-compose.replication.yml   # Replication overlay (every scenario that sets
|                                    # BENCH_REPLICATION_OVERLAY=true).
|-- host/
|   |-- Bench.LeafCacheGrowth/       # Leaf read-through cache footprint probe (own README).
|   |-- Bench.Microbench/            # BenchmarkDotNet harness for the `microbench` scenario
|   |                                # (in-process; bypasses the Orleans cluster entirely).
|   |-- Bench.Sink/                  # LatticeSink (bounded-channel ITelemetrySink) plus the
|   |                                # read, write and atomic-saga driver hosted services.
|   |-- Bench.Silo/                  # Benchmark silo: env-driven sink switch + Lattice /
|   |                                # Replication wiring.
|   `-- Bench.WalAzureTable/         # Azurite-backed Azure Table WAL partitioning probe
|                                    # (own README).
|-- scenarios/                       # Per-scenario knobs - one .env per scenario slug.
|-- prometheus/
|   |-- prometheus.yml               # Scrape config (single cluster).
|   `-- prometheus-replication.yml   # Scrape config (both clusters under the overlay).
|-- grafana/
|   |-- provisioning/                # Datasource + dashboards provider yaml.
|   `-- dashboards/                  # Every embedded Orleans.Lattice dashboard, synced at
|                                    # run time from src/lattice.dashboards/Grafana/.
|-- history/                         # Long-lived run-over-run history stack.
|   |-- docker-compose.history.yml   # VictoriaMetrics + Grafana on :8428 / :3001.
|   |-- Generate-Dashboards.ps1      # Regenerates the overview + persona-trend
|   |                                # dashboards.
|   |-- README.md                    # Data model, label schema, ad-hoc query path.
|   `-- grafana/                     # Provisioning + BenchmarkHistory.*.json (generated,
|                                    # plus the hand-maintained atomic-writes dashboard).
|-- azure-throughput/                # Out-of-band benchmark targeting real Azure Storage:
|                                    # a single Linux VM (Standard_D2as_v5 by default +
|                                    # accelerated networking) runs the producer and silo as
|                                    # co-located systemd units, with the silo authenticating
|                                    # to a real Azure Tables account via system-assigned
|                                    # managed identity; a multi-silo Layer 3 variant runs the
|                                    # same engine on Azure Container Apps. Used for WAL
|                                    # throughput numbers that need to be backed by a real
|                                    # Azure Tables account. See its own README.md for usage.
|-- coldstart-rig/                   # Isolated RepoContext cold-start and scale rig (own
|                                    # README).
|-- multi-silo-local/                # Docker-only counterpart of the Layer 3 multi-silo
|                                    # rig: N silos, sharded Azurite with injected latency,
|                                    # the same producer; for scaling A/Bs (own README).
|-- registry-fanin/                  # Registry cold-start fan-in measurement rig (own
|                                    # README).
|-- split-write-budget/              # In-process harness for the grain-state writes behind
|                                    # leaf splits and range deletes (own README).
|-- upgrade-on-tables/               # Rolling upgrade from v10.6.0 on real Azure tables, with a
|                                    # check of every confirmed write (own README).
|-- diagnostic-reports/              # Dated diagnostic write-ups (retrospective).
`-- .run/                            # Per-run output: <scenario>/<run_id>/results.json
                                     # plus comparison.{md,csv} when `-Compare` is used.
```

The benchmark stack does **not** modify the simulator. `host/Bench.Silo/` is a separate
silo project that references `samples/VehicleFleetSimulator/src/VehicleFleetSimulator.Grains`
and `.Abstractions` unmodified, plus the new `host/Bench.Sink/` (the LatticeSink) and the
core lattice projects under `src/`. The simulator's existing API project is reused
verbatim - the benchmark `docker-compose.yml` invokes its unmodified Dockerfile from the
simulator-local context.

## Topology

```mermaid
flowchart TB
    subgraph Bench["Benchmark cluster (always)"]
        api["vfs-api<br/>:8080 (host)<br/>simulator HTTP API"]
        silo["vfs-silo<br/>:9090 (in-network metrics)<br/>Bench.Silo + LatticeSink"]
        azurite["vfs-azurite<br/>Orleans clustering<br/>+ reminders"]
    end
    subgraph Replica["Replication overlay (replication scenarios only)"]
        siloReplica["vfs-silo-replica<br/>:9090 (in-network metrics)<br/>Bench.Silo (peer cluster)"]
        azuriteReplica["vfs-azurite-replica<br/>peer Orleans clustering"]
    end
    subgraph Obs["Observability"]
        prom["vfs-prometheus<br/>:9090 (host)<br/>scrapes silos"]
        graf["vfs-grafana<br/>:3000 (host)<br/>Orleans.Lattice dashboards"]
    end

    api -->|drives fleet| silo
    silo -->|clusters via| azurite
    siloReplica -->|clusters via| azuriteReplica
    silo <-. cross-cluster<br/>replication .-> siloReplica
    prom -->|scrape /metrics| silo
    prom -.->|scrape /metrics<br/>overlay only| siloReplica
    graf --> prom
```

The replication overlay (`docker-compose.replication.yml`) is layered on top of the
base `docker-compose.yml` for scenarios that need a second cluster
(every `.env` that sets `BENCH_REPLICATION_OVERLAY=true`):
`current-state-single-peer`, `replication-backpressure`, `receiver-crash`,
`bidirectional-replication`, `bidirectional-replication-azuretable`,
`replication-key-filter`, and `atomic-write-replication`. Every other scenario
runs against the base topology only.

## Scenarios

Scenarios live under `scenarios/<slug>.env`. They span the
lattice-usage profiles below plus a micro-benchmark control.

| Profile             | Scenario id                       | Description                                              | Replication | Chaos |
|---------------------|-----------------------------------|----------------------------------------------------------|-------------|-------|
| micro               | `microbench`                      | `ILattice` micro-benchmark (BenchmarkDotNet, no cluster) | n/a         | n/a   |
| write-heavy random  | `current-state-no-replication`    | Per-vehicle current-state overwrites, replication off    | off         | none  |
| write-heavy random  | `skewed-key-shard-splits`         | Skewed-key variant exercising adaptive shard splits      | off         | none  |
| write-heavy ordered | `event-log-with-ttl`              | Append-only event-log keyspace with TTL-driven eviction  | off         | none  |
| read-heavy          | `read-heavy-random`               | 95:5 read:write, random key distribution                 | off         | none  |
| read-heavy          | `read-heavy-ordered`              | 95:5 read:write, sequential keyspace walk                | off         | none  |
| read-write mix      | `read-write-mix-random`           | 50:50 mix, random keys (YCSB-A shape)                    | off         | none  |
| read-write mix      | `read-write-mix-ordered`          | 50:50 mix, sequential walks                              | off         | none  |
| replication         | `current-state-single-peer`       | Current-state tree, single-peer replication              | on          | none  |
| replication         | `bidirectional-replication`       | Two-cluster bidirectional replication                    | on (both)   | none  |
| replication         | `replication-key-filter`          | Per-key replication filter cost                          | on          | none  |
| replication         | `replication-backpressure`        | Receiver pause under replication load; designed for backpressure / catch-up, but a run captures only the pause | on          | pause |
| replication         | `receiver-crash`                  | Receiver crash mid-stream; designed for recovery cost, but a run captures only the outage | on          | kill  |
| replication control | `observer-no-peer`                | Replication on with no peer: commit-observer cost without shipping (pairs with `current-state-single-peer`) | on (no peer) | none |
| write-heavy random  | `current-state-no-replication-azuretable` | `current-state-no-replication` with the WAL on Azure Tables (Azurite) | off | none |
| write-heavy random  | `current-state-no-replication-azuretable-no-crow` | Azure Table WAL variant with the hot-path candidate row eliminated | off | none |
| write-heavy random  | `current-state-no-replication-azuretable-pipelined` | Azure Table WAL variant with pipelined phase-2 commits | off | none |
| replication         | `bidirectional-replication-azuretable` | `bidirectional-replication` with the WAL on Azure Tables on both silos | on (both) | none |
| atomic              | `atomic-write`                    | `SetManyAtomicAsync` saga driver, single cluster         | off         | none  |
| atomic              | `atomic-write-replication`        | Saga drivers on both clusters, bidirectional replication | on (both)   | none  |

The read:write ratios in the read-heavy and read/write-mix rows are the design
intent: each scenario pins the read driver's rate while writes follow the fleet
(one sample per vehicle per 200 ms simulator tick), so the offered ratio moves
with the calibrated fleet size - see
[`benchmark-scenarios.md`](./benchmark-scenarios.md).

The chaos rows likewise describe what the scenarios were designed to
measure. As shipped, a run starts the pause or kill after its measurement
window has closed and stops the chaos step before its `unpause` or restart, so
the receiver stays paused or down until teardown and the captured scalars cover
the disruption, not catch-up or recovery - see step 7 of
[Running a scenario](#running-a-scenario) and
[`benchmark-scenarios.md`](./benchmark-scenarios.md).

Per-scenario knobs live in `scenarios/<slug>.env`. The files set these keys (a file omits the ones its scenario does not use):

| Variable                       | Purpose                                                  |
|--------------------------------|----------------------------------------------------------|
| `BENCH_TELEMETRY_SINK`         | `null` \| `fanout` \| `lattice` (silo's `Telemetry:Sink`) |
| `BENCH_KEY_SHAPE`              | `CurrentStateByVehicleId` \| `RegionPrefixedVehicleId` \| `EventLogTimestamped` |
| `BENCH_EVENT_LOG_TTL`          | TTL applied via `SetAsync(ttl)` for the event-log shape  |
| `BENCH_REPLICATION_ENABLED`    | `true` to call `AddLatticeReplication` on the silo       |
| `BENCH_REPLICATION_OVERLAY`    | `true` to bring up the replica cluster                    |
| `BENCH_REPLICATION_KEY_PREFIXES`| Comma-separated prefix filter (`replication-key-filter`) |
| `BENCH_FLEET_SIZE`             | Number of vehicles to seed                                |
| `BENCH_WARMUP_SECONDS`         | Settle time before measurement                            |
| `BENCH_DURATION_SECONDS`       | Measurement window                                        |
| `BENCH_CHAOS`                  | `none` \| `pause` \| `kill` (`replication-backpressure`, `receiver-crash`) |
| `BENCH_CHAOS_TARGET`           | Compose service name to apply chaos to                    |
| `BENCH_CHAOS_AFTER_SECONDS`    | Delay before the chaos action, counted from the start of the measurement window |
| `BENCH_CHAOS_DURATION_SECONDS` | Intended disruption length: how long the chaos step waits before its `unpause` / restart (`up -d`). The run stops the step at most 60 s after the window closes; in both shipped chaos scenarios that stop comes first, so the disruption lasts until teardown (see step 7) |
| `BENCH_DESCRIPTION`            | One-line scenario description (documentary; the runner only records it in `results.json`'s `config` block) |
| `BENCH_KIND`                   | `microbench` routes the scenario to the BenchmarkDotNet harness instead of the docker stack |
| `BENCH_MICROBENCH_*`           | Microbench fidelity, workload filter, key / value / batch sizes, and profiling knobs (`microbench` only) |
| `BENCH_READ_DRIVER_ENABLED`, `BENCH_READ_RATE_PER_SECOND`, `BENCH_READ_PATTERN`, `BENCH_READ_CONCURRENCY`, `BENCH_READ_WARMUP` | Read-driver switch, offered read rate, `Random` \| `Sequential` pattern, concurrency, and warm-up delay (read-heavy and read/write-mix scenarios) |
| `BENCH_REGIONS`, `BENCH_HOT_SHARE` | Region list and hot-region share for the `RegionPrefixedVehicleId` key shape |
| `BENCH_REPLICA_TELEMETRY_SINK`, `BENCH_REPLICA_REPLICATION_ENABLED` | Sink and replication switch for the replica silo (overlay scenarios) |
| `BENCH_ORIGIN_PEER_ENDPOINT`, `BENCH_REPLICA_PEER_ENDPOINT` | gRPC push endpoint each silo ships to |
| `BENCH_REPLICA_WRITE_DRIVER_*` | Write driver on the replica silo (bidirectional scenarios) |
| `BENCH_ATOMIC_SAGA_DRIVER_*`, `BENCH_REPLICA_ATOMIC_SAGA_DRIVER_*` | `SetManyAtomicAsync` saga driver on the origin / replica silo (atomic-write scenarios) |
| `BENCH_WAL_PROVIDER`, `BENCH_WAL_TABLE_NAME` | `memory` (default) \| `azuretable` WAL provider, and its table name |
| `BENCH_WAL_ELIMINATE_CANDIDATE_ROW`, `BENCH_WAL_PIPELINE_PHASE_TWO` | Azure Table WAL optimisation toggles (the `-azuretable-no-crow` / `-azuretable-pipelined` variants). The benchmark silo turns each on only for the value `true`, so every other azuretable scenario runs with both off, although the provider defaults both to on |

No shipped `.env` sets every knob the stack reads. `docker-compose.yml` and
`docker-compose.replication.yml` also interpolate `BENCH_*` overrides that only
the environment supplies - the Orleans and replication identities
(`BENCH_CLUSTER_ID`, `BENCH_SERVICE_ID`, `BENCH_REPLICATION_CLUSTER_ID` and the
replica's `BENCH_REPLICA_CLUSTER_ID`), `BENCH_TREE_ID` (the tree the sink and every
driver use), the sink's `BENCH_BATCH_SIZE`, `BENCH_FLUSH_INTERVAL`,
`BENCH_CHANNEL_CAPACITY` and `BENCH_DROP_ON_FULL`, the read driver's keyspace
sample (`BENCH_READ_KEYSPACE_REFRESH`, `BENCH_READ_KEYSPACE_SAMPLE`),
`BENCH_SHIP_PHASE_TIMER_MS`, the `BENCH_LATTICE_WAL_*` knobs that
`benchmark-attribution.ps1` stamps, and the `BENCH_WAL_RETRY_*` Azure Table WAL
retry budget - each falling back to the compose file's default, where an empty
default leaves the library or Azure SDK default in place. `benchmark.ps1` itself
reads `BENCH_API_URL`, `BENCH_PROMETHEUS_URL`, `BENCH_HISTORY_VM_URL` and
`BENCH_HISTORY_GRAFANA_URL` to override its endpoints (defaults
`http://localhost:8080`, `http://localhost:9090`, `http://localhost:8428` and
`http://localhost:3001`).

## Calibrating fleet size for this host

Before any scenario can be run, the benchmark suite needs to know the fleet
size that stresses _this_ host without saturating it. That number depends on
your CPU, memory, and storage and has to be measured per host - running every
scenario at a fixed `BENCH_FLEET_SIZE` (the old default of `2000`) would mean
slow hosts overflow the simulator's bounded sink channel and fast hosts have
so much spare capacity that real performance regressions hide in the noise.

```powershell
./initialise.ps1
```

The initialisation script:

1. Verifies the history VictoriaMetrics holds no `bench_*` series (or `-Force`).
   This is a guard against silently re-calibrating on top of a populated
   history dataset; calibration runs themselves are passed `-NoHistoryPush`
   and never write to VM.
2. Sweeps a geometric ladder of fleet sizes against `current-state-no-replication`
   (the cheapest write-heavy scenario; replication and chaos add noise that
   would distort the saturation signal). Default ladder: `500, 1000, 2000,
   4000, 8000, 16000`.
3. After each rung, classifies it against the saturation signals:
   - **Sink drops** - `sink_dropped_combined_increase > 0` marks the rung as
     past the producer-side knee. With the sink's default `DropOnFull=true`,
     though, a full channel evicts its oldest sample and the write still
     succeeds, so an overflow is never counted as a drop and this signal does
     not fire on it; the knee then has to surface in the two signals below.
   - **Throughput plateau** - if `lattice_commits_per_second` grew less than 10 %
     between the previous rung and this one despite the fleet roughly doubling,
     the silo is past the commit-path knee (adding load no longer adds work).
   - **Commit p99 growth** - if the leaf-commit tail jumped > 2x relative to
     the smallest rung, the silo is past the latency knee.
4. Stops climbing the ladder once the first knee rung is observed (provided at
   least one healthy rung was found below it), then **bisects** between the
   highest healthy rung and the first knee rung until the window narrows to
   at most 250 vehicles (`-BisectMinWindow`) or `-BisectIterations` rungs have
   run. A bisection rung keeps the drop and p99 tests but swaps the plateau test
   for a flatness test: it is a knee when its throughput is less than 5 % above
   the highest healthy rung's. Without bisection, the geometric ladder's 2x step
   leaves the actual saturation point loose to within a factor of two; bisection
   closes that down to one operating-fleet bucket of resolution.
5. Picks **65 %** of the saturation knee as the operating fleet size, rounded
   down to the nearest 250 to keep the value tidy. The 65 % safety margin is
   deliberate: at the knee itself, p99 noise is wild and a real regression
   gets absorbed; at 65 %, the same regression manifests as a measurable shift
   in p99 toward the knee, which is what the regression tripwire wants.
6. Writes the result to **`benchmark/.fleet-size.config`**, which is gitignored
   so each host has its own value. The format is env-style so `benchmark.ps1`'s
   existing `Read-EnvFile` parses it directly:

   ```env
   # Generated by benchmark/initialise.ps1 -- DO NOT EDIT BY HAND.
   # Re-run ./initialise.ps1 to regenerate after a host or hardware change.
   # Calibrated:        2026-05-15T08:30:12.0000000Z
   # Git sha:           abc1234
   # Scenario:          current-state-no-replication
   # Ladder probed:     500, 1000, 2000, 4000, 8000, 16000
   # Saturation knee:   1250
   # Safety margin:     65%
   BENCH_FLEET_SIZE=750
   ```

The total wall-clock cost is roughly _(rungs + bisection iterations) x
(warmup + duration + 60 s docker overhead)_ - the default 6-rung ladder plus
up to 4 bisection rungs typically completes in 10-15 minutes on commodity
hardware (often less, because the ladder short-circuits as soon as the first
knee is observed).

Re-run `./initialise.ps1` whenever the host changes (different machine, OS
upgrade, Docker upgrade, large CPU-share change). The script accepts:

| Parameter            | Default                                | Purpose                                                                       |
|----------------------|----------------------------------------|-------------------------------------------------------------------------------|
| `-Ladder`            | `500,1000,2000,4000,8000,16000`        | Geometric fleet-size ladder.                                                  |
| `-Scenario`          | `current-state-no-replication`         | Scenario id used for the sweep.                                               |
| `-Force`             | _off_                                  | Skip the "VM holds bench_* series" guard and the overwrite warning.           |
| `-WarmupSeconds`     | `15`                                   | Per-rung warm-up, used only in the time estimate; the actual warm-up comes from the scenario `.env`. |
| `-DurationSeconds`   | `30`                                   | Per-rung measurement window, used only in the time estimate; the actual window comes from the scenario `.env`. |
| `-SafetyMargin`      | `0.65`                                 | Fraction of knee used as the operating point. Range 0.4..0.95.                |
| `-BisectIterations`  | `4`                                    | Maximum bisection rungs after the geometric ladder finds a knee. `0` to skip. |
| `-BisectMinWindow`   | `250`                                  | Stop bisecting once the gap between healthy and knee shrinks to this many vehicles. |

### Precedence of `BENCH_FLEET_SIZE`

Three layers can supply the fleet size, with the rightmost winning:

```
scenarios/<slug>.env  <  benchmark/.fleet-size.config  <  benchmark.ps1 -FleetSizeOverride
```

The values in `scenarios/<slug>.env` are kept as documentary defaults but are
overridden by the calibrated config at run time. `-FleetSizeOverride` is used
internally by `initialise.ps1` to walk the ladder and is also available for
ad-hoc one-off probes. A positive `-FleetSizeOverride` skips the config-existence
check on its own; `-SkipFleetSizeCheck` skips it for a run that keeps the `.env`
value.

If the config file is missing, `benchmark.ps1` exits early with a friendly
message pointing at `./initialise.ps1`. The microbench scenario does not drive
a fleet, so the check is skipped for it.

## Running a scenario

Prerequisites: Docker Desktop (or any Compose v2-compatible daemon) and
PowerShell 7+, plus a successful run of `./initialise.ps1` (see
[Calibrating fleet size for this host](#calibrating-fleet-size-for-this-host)).

```powershell
# Default - bring stack up, run, tear down.
./benchmark.ps1 current-state-no-replication

# Keep the stack running so Grafana stays accessible afterwards.
./benchmark.ps1 -Scenario current-state-single-peer -KeepRunning

# One-off run at a non-calibrated fleet size (e.g. for a quick probe).
./benchmark.ps1 -Scenario current-state-no-replication -FleetSizeOverride 4000 -SkipFleetSizeCheck

# Tear down a -KeepRunning stack manually.
docker compose -f docker-compose.yml -f docker-compose.replication.yml down -v
```

The script:

1. Reads `scenarios/<slug>.env`, exporting every key as a process env var.
2. Picks the right compose-file overlay (replication or single-cluster).
3. Syncs the Orleans.Lattice dashboards from `src/lattice.dashboards/Grafana/`
   into `benchmark/grafana/dashboards/` (substituting `${DS_PROMETHEUS}` -> `prometheus`).
4. `docker compose up --build -d` (`-NoBuild` drops `--build` to reuse images already built).
5. Polls `/api/ping/health` until the silo + api are reachable.
6. Seeds the configured fleet size via `/api/vehicles/batch` and starts every vehicle.
7. Waits `BENCH_WARMUP_SECONDS`, then runs the `BENCH_DURATION_SECONDS` measurement
   window, applying any chaos (`pause` / `kill`) in parallel,
   `BENCH_CHAOS_AFTER_SECONDS` after the window opens. When the window closes it
   waits up to 60 s more for a chaos action still running and then stops it, and
   the capture in step 8 queries the last `BENCH_DURATION_SECONDS` seconds before
   it runs. Both shipped chaos scenarios start a 30 s disruption 60 s after a 30 s
   window opens: it begins after the window has closed, the 60 s wait expires
   before its unpause or restart step runs (the delay and the disruption alone
   fill it), so the receiver stays paused or down until teardown, and the captured
   range covers the disruption rather than the steady state before it.
8. **Captures an auto-discovered panel of summary scalars** while the stack is
   still up, by listing every
   instrument under the configured name prefixes (`orleans.lattice` - covers both the
   core meter and `orleans.lattice.replication` - and `vehicle_fleet_simulator`
   - covers the sink, read-driver, write-driver, and atomic-saga-driver
   meters - plus a curated `dotnet.*`
   allow-list) and synthesising p50/p95/p99 / per-second / max+avg keys per
   instrument type. A short `$ScalarPanelExtra` block in `benchmark.ps1`
   overlays a handful of hand-curated headline metrics that win on key
   collisions, and `$ScalarAliases` copies a few auto-discovered keys to short
   KPI names.
9. `stop-all`s the fleet and prints fleet stats.
10. Writes the scalars to `.run/<scenario>/<run_id>/results.json` and
    **opportunistically pushes** them into the long-lived
    [history stack](./history/README.md) if it's reachable on `:8428`
    (`-NoHistoryPush` skips the push). If the history stack is down, the run
    completes normally and the local JSON is the durable record.
11. Unless `-KeepRunning` was passed, tears the stack down (`docker compose ... down -v`).

## Cross-run comparison

Each run produces a `.run/<scenario>/<run_id>/results.json` like the one below.
`run_id` is the UTC time (`yyyy-MM-ddTHH-mm-ssZ`) at which `benchmark.ps1` starts the
run, taken before the stack comes up; `started` is stamped once `docker compose up`
returns, so it never precedes `run_id`:

```json
{
  "scenario": "current-state-no-replication",
  "run_id":   "2026-04-30T14-08-41Z",
  "git_sha":  "abc1234",
  "started":  "2026-04-30T14:10:07.4213381Z",
  "ended":    "2026-04-30T14:15:37.9036412Z",
  "duration_s": 330,
  "config":  { "BENCH_TELEMETRY_SINK": "lattice", "BENCH_FLEET_SIZE": "2000", "...": "..." },
  "metrics": {
    "lattice_commit_p99_ms":                                   12.3,
    "lattice_commits_per_second":                          19847,
    "sink_published_per_second":                            2034,
    "sink_dropped_combined_increase":                          0,
    "lattice_cache_hit_ratio":                              0.94,
    "replication_ship_p95_ms":                                 4.7,
    "replication_apply_lag_p95_ms":                            6.1,
    "dotnet_gc_gen2_collections_increase":                     0,
    "orleans_lattice_replication_apply_duration_milliseconds_p99": null,
    "...": "the auto-discovered keys + the curated extras"
  },
  "fleetStats": { "total": 2000, "driving": 2000, "...": "..." }
}
```

Aggregate across runs:

```powershell
# Latest run per scenario, side-by-side, with delta vs. a reference scenario.
./benchmark.ps1 -Compare -CompareAgainst current-state-no-replication

# Without the delta column.
./benchmark.ps1 -Compare
```

Outputs:

| File                       | Contents                                            |
|----------------------------|-----------------------------------------------------|
| `.run/comparison.md`       | Markdown table per metric, ready to paste into a PR |
| `.run/comparison.csv`      | Same data flat for spreadsheet use                  |

## Auto-discovery of metrics

The scalar panel that ends up in `results.json` is **derived from Prometheus's
`/api/v1/metadata` endpoint at capture time**, not hard-coded in the script.
Five configuration blocks at the top of `benchmark.ps1` drive it:

| Variable                    | Purpose                                                                                                |
|-----------------------------|--------------------------------------------------------------------------------------------------------|
| `$AutoDiscoverPrefixes`     | Instrument-name prefixes to walk, matched against the metric names `/api/v1/metadata` lists (default: `orleans_lattice_` - covers core + replication - and `vehicle_fleet_simulator_` - covers the sink and the read, write, and atomic-saga drivers). |
| `$AutoDiscoverDotnetAllow`  | Allow-list of `dotnet.*` instruments to include (the runtime meter is noisy, so we curate).            |
| `$ScalarPanelExclude`       | Names to drop after discovery (e.g. duplicates of curated extras).                                     |
| `$ScalarPanelExtra`         | Hand-curated headline metrics. Keys here **win on collision** with auto-discovered ones.               |
| `$ScalarAliases`            | Short, stable KPI names (e.g. `replication_ship_p95_ms`) copied in memory from auto-discovered keys after capture - no extra PromQL. An alias whose source key was not emitted is `null`. |

Per instrument type, the script synthesises this fixed shape:

| Prometheus type                 | Synthesised keys                                              |
|---------------------------------|---------------------------------------------------------------|
| `counter`                       | `<name>_per_second`, `<name>_increase`                        |
| `gauge` (incl. UpDownCounter)   | `<name>_max`, `<name>_avg`                                    |
| `histogram`                     | `<name>_p50`, `<name>_p95`, `<name>_p99`, `<name>_per_second` |
| `summary`                       | `<name>_p99`                                                  |

The upshot: **adding a new instrument to the lattice source automatically
flows into the next benchmark run** without touching `benchmark.ps1`. The
console preview prints `panel: N keys (M extra overrides)` so you can see how
many keys came from auto-discovery vs. the curated overlay.

## Trend dashboard (history stack)

For run-over-run trend visualisation (e.g. *"how has `current-state-no-replication`'s
p99 evolved across commits?"*) bring up the long-lived **history stack**. It runs in
parallel with the per-run flow and accumulates summary scalars across every scenario
invocation.

```powershell
./benchmark.ps1 -OpenHistory     # one-shot; stays up across many scenario runs
# ... run scenarios as normal, they auto-push when this is up ...
./benchmark.ps1 -ImportHistory   # backfill any prior runs the VM hasn't seen
./benchmark.ps1 -CloseHistory    # stop (named volumes preserved)
```

Then visit <http://localhost:3001>; the dashboards are provisioned into its
`Orleans.Lattice` folder. The history Grafana hosts an
**Overview dashboard** plus **generated persona dashboards** - one per
lattice-usage profile - and a hand-maintained atomic-writes dashboard, so each
dashboard answers a single regression
question without templating-var juggling:

| Persona dashboard         | Aggregates                                                          | Asks                                                           |
|---------------------------|---------------------------------------------------------------------|----------------------------------------------------------------|
| `lat-hist-overview`       | every persona below, one row each                                   | Is anything red right now? (single-page roll-up of all KPIs.)  |
| `lat-hist-replication`    | `current-state-single-peer`, `bidirectional-replication`, `observer-no-peer`, `replication-key-filter`, `replication-backpressure`, `receiver-crash` | Has ship/apply latency or commit-overhead-under-replication regressed? |
| `lat-hist-write-heavy-random`  | `current-state-no-replication`, `skewed-key-shard-splits`      | Has the steady-state write hot path regressed?                |
| `lat-hist-write-heavy-ordered` | `event-log-with-ttl`                                           | Has the append-only + TTL-eviction path regressed?            |
| `lat-hist-read-heavy`     | `read-heavy-random`, `read-heavy-ordered`                           | Has GetAsync-dominant load (cache/prefetch) regressed?        |
| `lat-hist-read-write-mix` | `read-write-mix-random`, `read-write-mix-ordered`                   | Has the YCSB-A-shaped balanced workload regressed?            |
| `lat-hist-microbench`     | `microbench`                                                        | Has the `ILattice` algorithm cost (no Orleans dispatch) regressed? |
| `lat-hist-wal-performance` | `current-state-single-peer`, `replication-backpressure`, `receiver-crash`, `bidirectional-replication`, `replication-key-filter` | Has WAL-append or in-memory Apply latency regressed? The legacy shadow-write tile is retained for backwards comparison; the commit step it reads no longer exists, so it shows no value for any recent run. |
| `lat-hist-atomic-writes`  | `microbench` (the `SetManyAtomic` benchmarks) plus cluster-side saga-health panels | Has the `SetManyAtomicAsync` saga cost regressed? Hand-maintained, not generated (see below). Its saga-health panels query a raw `orleans_lattice_*` series that the history push never writes, so they render empty; see [`history/README.md`](./history/README.md#dashboards). |

No persona covers the `-azuretable` scenarios, `atomic-write` or
`atomic-write-replication` (the atomic-writes dashboard reads only the `microbench`
rows), so their runs reach the history store but no history dashboard plots them.

The Overview dashboard is the recommended landing page: it shows every
persona's headline KPIs in a single view (one row per persona, scoped to
that persona's scenarios) so a regression in any workload class is visible
without flipping dashboards. Its tiles carry no drill-down links, so open the
matching persona dashboard for trend strips and per-run barcharts.

Each persona dashboard has the same layout, top-to-bottom:

1. **Headline KPIs** - stat tiles with threshold-coloured
   backgrounds, most binding to short, stable aliases (e.g. `bench_lattice_commit_p99_ms`,
   `bench_replication_ship_p95_ms`) and the read-driver, leaf-write and microbench
   tiles to auto-discovered or harness keys. The stable-alias layer is curated in
   `benchmark.ps1`'s `$ScalarPanelExtra` and `$ScalarAliases`. KPI metric names are
   validated at dashboard-generation time against the `$ScalarPanelExtra` keys and
   the auto-discovery and microbench key shapes (not the `$ScalarAliases` keys), so
   a name that fits none of them fails fast, while a misspelt name that still fits a
   key shape passes. As committed, the Replication and WAL Performance dashboards
   show this band as bar charts instead, as do the Overview's Replication, WAL
   Performance and Atomic Writes rows: those files were edited by hand after
   generation, and regenerating restores the stat tiles.
2. **Trends across runs** - one timeseries per metric family (commit, cache,
   sink, replication, read, wal, process, microbench), points-mode, with one series
   per metric per run (every pushed sample carries `scenario`, `run_id` and `git_sha`
   labels) and the legend `{{__name__}} | {{scenario}} | {{git_sha}}`, so a
   regression appears as a visible step between commits.
3. **Per-run history** - barchart per KPI, one bar per run, hover shows
   `{{scenario}} {{run_id}} @ {{git_sha}}` so the offending commit is one
   click away.

Dashboards regenerate from `benchmark/history/Generate-Dashboards.ps1`. Adding
a scenario or moving it between personas is a one-line edit to its `$Personas`
table, and Grafana's file provider picks the regenerated JSON up within ~30 s.
As committed, though, the script aborts at its KPI validation before writing
anything: the Replication persona's two headline KPIs
(`bench_replication_ship_p95_ms`, `bench_replication_apply_lag_p95_ms`) are
`$ScalarAliases` keys, which that check does not read. When it does run, it
rewrites every `BenchmarkHistory*.json`: it deletes the hand-maintained
atomic-writes dashboard, regenerates the Overview without its hand-added
Atomic Writes row, and points the Microbench persona's and the Overview's
mixed-workload panels at `bench_microbench_mixed_70r_30w_p99_ns`, a series no run
pushes (the harness writes that key as `microbench_mixed_70_r_30_w_p99_ns`), so
restore those files from git afterwards.

See [`history/README.md`](./history/README.md) for the full data model, label
schema, and ad-hoc query path.

## Dashboards

Grafana provisions every embedded **Orleans.Lattice** dashboard, which
`benchmark.ps1` syncs from `src/lattice.dashboards/Grafana/` before each run. Browse to
<http://localhost:3000> - anonymous viewer access is enabled, admin
credentials are `admin/admin`.

Besides the .NET runtime instrumentation (the `dotnet_*` series), the benchmark
silo exports these meters to Prometheus (`host/Bench.Silo/Program.cs`):

| Meter                                  | Source                                              |
|----------------------------------------|-----------------------------------------------------|
| `orleans.lattice`                      | core library (shard reads/writes, splits)          |
| `orleans.lattice.replication`          | replication package (WAL, ship-loop, apply)        |
| `vehicle_fleet_simulator.sink`         | `LatticeSink` (publish/drop/queue depth)           |
| `vehicle_fleet_simulator.read_driver`  | `LatticeReadDriver` (read-heavy / mix scenarios)   |
| `vehicle_fleet_simulator.write_driver` | `LatticeWriteDriver` (replica-side writes in bidirectional scenarios) |
| `vehicle_fleet_simulator.atomic_saga_driver` | `LatticeAtomicSagaDriver` (atomic-write scenarios) |

None of the embedded dashboards reads a `vehicle_fleet_simulator.*` series: those
meters feed the `results.json` capture and can be queried in Prometheus
directly. The synced dashboards for Identity & Authorization, Backup &
Restore, Replication Transport (gRPC), Autoscaling Signal and Per-Tenant
Observability - bind only to meters the benchmark silo does not export, so they
render empty on this stack. The Grain Index and Materialised Views dashboards read
the exported core meter but stay empty too, because the benchmark silo registers no
grain index and declares no view.

Prometheus is at <http://localhost:9090> for raw query access.

## `microbench` - micro-benchmark path

The opt-in `--suite ownershipbarriers` subset of `ReadFusionCallBenchmarks`
checks the 3-to-1 fresh structural ownership registry read, 2-to-1 re-add barrier
index read, and 2-to-1 matching-origin barrier abandonment dispatch shapes.
It uses the existing `Yield` and `Delay1Ms` hop models, not a live Orleans silo.
The latter is subject to OS timer floors. Unchanged alias surveys, index
withdrawals and storage writes are excluded from both lanes; reported allocation
savings describe the dispatch model, not production serialization. Set
`BENCH_MICROBENCH_FIDELITY=quick-oop` and
`BENCH_MICROBENCH_INVOCATIONS=128` for a short isolated run.

The `--suite decommissionmerkle` subset uses the same hop models and settings
for peer marker presence-plus-mark (2-to-1), internal-node Merkle digest-plus-
routing (2-to-1), and 32 pending verdicts on one registry (32-to-1). Production
verdict requests are bounded at 128 and routed by encoded owner, including the
legacy registry. Setup asserts equivalent results and exact modeled call counts.
Marker persistence, registry durability/delegation/retention, topology walks and
serialization are deliberately excluded; these are dispatch-cost measurements,
not end-to-end throughput claims. Run directly from the repository root:

```powershell
$env:BENCH_MICROBENCH_FIDELITY = 'quick-oop'
$env:BENCH_MICROBENCH_INVOCATIONS = '128'
dotnet run --project benchmark\host\Bench.Microbench -c Release -- --suite decommissionmerkle
```

For longer scheduler-only iterations, set `BENCH_MICROBENCH_INVOCATIONS=65536`
and append `--filter Yield`; this subset honors the standard harness filter.

`microbench` does not stand up the docker stack and does not boot an Orleans silo. It
targets `ILattice` directly through a [BenchmarkDotNet](https://benchmarkdotnet.org/)
harness that hand-instantiates the tree routing and leaf-storage path behind the
public API, with a hand-rolled `IGrainFactory` for the supporting routes. The
measurement isolates the lattice algorithm cost from Orleans dispatch, serialization,
and the simulator pipeline; the Orleans-native end-to-end cost is captured by
`current-state-no-replication` onwards.

```powershell
./benchmark.ps1 microbench
```

The runner builds and invokes `benchmark/host/Bench.Microbench/`, whose default
`LatticeMicroBenchmarks` suite exposes `[Benchmark]` methods across the primitive
operations (`PointRead`, `PointWrite`, `PointGetMany`, `BulkLoad`,
`SetManyAtomic`, etc.) plus their parameterised / deeper-tree / atomic-tree
variants. Well over a hundred narrower suites (allocation trims, fan-out collapses,
replication apply, tag index, tenancy, ...) are opt-in via
`BENCH_MICROBENCH_SUITE=<name>` (`--suite <name>` when the harness is run
directly); the suite dispatch in `host/Bench.Microbench/Program.cs` is the
authoritative list of recognised names, and the
[opt-in suites table](../docs/lattice/benchmarks.md#opt-in-suites) in the
benchmarks guide describes what each one covers. Scope a run via the `-Workloads` CLI
override (comma-separated BDN globs, e.g. `-Workloads '*.PointWrite,*.PointRead'`;
a few opt-in suites that `Program.cs` dispatches before it builds the filter, such
as `observer`, ignore it), pick the fidelity via `-Fidelity` (`dry` / `quick` /
`full`), and opt into per-method EventPipe profiling via `-Profile` (`off` /
`alloc` / `cpu` / `both`; profiling perturbs the measurement, so a profiled run is
not a cohort baseline, and it needs the in-process toolchain, so the harness
refuses it at `full` fidelity). The
fidelity comment in `scenarios/microbench.env` carries the cost / rigour trade-off.

`scenarios/microbench.env` does not set every knob the harness reads; the
per-workload sizing knobs are documented where `LatticeMicroBenchmarks.cs` reads
them, and a few others change how a run behaves. `BENCH_MICROBENCH_AUTH=enforcing`
measures every operation through a real authorization gate instead of the
disabled baseline. `BENCH_MICROBENCH_FIDELITY` also accepts `quick-oop`
(`Job.ShortRun` on the forking toolchain, for the gate-enabled configuration),
which `-Fidelity` does not offer, so set it in the `.env` or run the harness
directly. `BENCH_MICROBENCH_INVOCATIONS` fixes the invocation count per
iteration and skips BenchmarkDotNet's pilot stage. For the default suite only,
`BENCH_REGRESSION_GATE_ENABLED=true` (or a baseline named by
`BENCH_BASELINE_PATH` / `--baseline`) compares the fresh `results.json` against
the bundled `baseline-v3.4.0.json` (or the named file) within
`BENCH_REGRESSION_TOLERANCE` / `--tolerance` percent (default 10), and any
violation makes the run exit non-zero.


## `azure-throughput` - real-Azure WAL throughput harness

`azure-throughput` is an out-of-band benchmark that runs against a real Azure Storage
account rather than the in-repo Azurite emulator. The local `docker-compose` scenarios
are reproducible and cheap to run, but Azurite collapses network RTT and does not model
Azure Tables partition-server behaviour or throttling, so it is not a faithful proxy for
throughput numbers that need to back a public performance claim. This harness fills that
gap: a single Linux VM (Standard_D2as_v5 by default, accelerated networking) runs the
producer and silo as co-located systemd units, the silo authenticates to a real Azure
Tables account via system-assigned managed identity, and the cohort runner reports
the steady-state ops/sec from the silo's journald-captured per-second samples.

Use it when:

- you need a before/after measurement for a WAL hot-path optimisation against real Azure
  Tables latency (the silo accepts `BENCH_*` env overrides for every WAL-side knob so
  the same harness can drive both arms of an A/B);
- you want to validate a configuration choice (batch size, flush concurrency, WAL
  partitions, pipeline depth) under realistic Azure-side RTT rather than the local
  loopback hop that Azurite exposes.

It is not driven through `./benchmark.ps1` and does not push to the local history
VictoriaMetrics stack - results land in `benchmark/.run/azure-throughput/` as a silo
journal, producer journal, and per-second sampler CSV per cohort, with a summary block
printed by `run-cohort.ps1`. See [`azure-throughput/README.md`](./azure-throughput/README.md)
for the deployment walkthrough, the saturation-knobs catalogue, and the A/B procedure.

## `performance-report.ps1` - regenerate the published single-silo perf doc

`performance-report.ps1` is the end-to-end orchestrator behind
[`docs/lattice/performance-single-silo.md`](../docs/lattice/performance-single-silo.md).
A single invocation:

1. Provisions a fresh Azure VM (default `Standard_D4as_v5` in the operator's
   configured region) using the `azure-throughput/scripts/deploy.ps1` plumbing,
   under a per-run prefix that does not collide with any long-lived environment.
2. Runs **Layer 1** - `Bench.Microbench` cohorts on the VM (in-process BDN; no
   Orleans dispatch, no I/O) - to produce the per-call algorithmic ceilings.
3. Runs **Layer 2** - silo + producer cohorts via `azure-throughput/scripts/run-cohort.ps1`,
   `-N` per workload mode (`get-point`, `set-point`, `set-point-mv`, `get-many`,
   `set-many`, `set-many-atomic`, `set-many-atomic-2`, `cross-tree-atomic-2`,
   `cross-tree-atomic-64`) - to produce the sustained-throughput numbers under
   real Azure Tables latency. `run-cohort.ps1` hands its `-Vehicles` fleet size to
   the silo as `BENCH_VEHICLE_COUNT`, so the silo pre-seeds that many keys before a
   `get-point` or `get-many` cohort, and the report keeps a read cohort only when its
   retained silo log carries a `[silo] preseed ... entries=N` line covering the
   offered fleet; a read cohort without that evidence is graded `UNSEEDED` and left
   out of the aggregate.
4. Aggregates each cohort (median across N runs, default `N=3`) and rewrites the
   `perf-table:layer1` / `perf-table:layer2` marker blocks in
   `docs/lattice/performance-single-silo.md`, plus the `> Measured ...` provenance
   note that immediately follows each table.
5. Tears the VM down (`az group delete --no-wait`) unless `-KeepVm` was passed;
   a VM reused through `-ReuseVm` is never torn down, because the run did not
   provision it.

**Layer 3** (multi-silo) is opt-in (`-Layer 3` or `-Layer3`) and runs on its own:
it provisions an Azure Container Apps rig through
`azure-throughput/scripts/deploy-aca.ps1` (or reuses one with `-ReuseAca <prefix>`),
sweeps the same nine workloads across the silo counts in `-SiloCounts` (default
`1, 2, 4, 6, 8`) with `run-cohort-aca.ps1`, running at least `-N` cohorts (default 3)
per workload and silo count (on Layer 3 the producer, not the silo, seeds the read
cohorts' keys), and rewrites the `perf-table:layer3` and
`perf-chart:layer3` blocks (plus the `> Measured ...` note after the table) of
[`docs/lattice/performance-multi-silo.md`](../docs/lattice/performance-multi-silo.md)
rather than the single-silo doc. When the sweep ends it parks the silos at zero and
tears the rig down, unless `-KeepAca` keeps it or `-ReuseAca` supplied it; `-Resume`
continues an interrupted sweep from the rig's `state.json`, keeping every cell that
already holds its cohorts and topping up any that do not. Replay the multi-silo doc
with the `-Layer3` switch and `-DryRun`: `-Layer 3 -DryRun` falls through to the
single-silo replay. The rig scripts and their parameters are described in
[`azure-throughput/README.md`](azure-throughput/README.md#layer-3-multi-silo-azure-container-apps).

A companion driver, `tree-size-report.ps1`, uses the same Layer 3 rig to measure how
point-read latency changes as one tree grows (1 M to 10 M keys by default, at 1, 2 and 4
silos, plus seed timing) and rewrites
[`docs/lattice/performance-tree-size.md`](../docs/lattice/performance-tree-size.md); see
[`azure-throughput/README.md`](azure-throughput/README.md#tree-size-sweep).

The script is the **only** way the published single-silo doc should be refreshed:
the marker blocks are mechanically managed, and a CI hygiene test
(`PerformanceReportMarkerHygieneTests`) fails the build if the marker contract
drifts. Prose around the markers stays hand-editable.

`-NamePrefix <prefix>` forces the run prefix every resource name derives from (at most
nine characters once lower-cased and stripped of hyphens), except that on Layer 3 a
`-ReuseAca` prefix takes precedence over it; without it the script reuses
`-ReuseVm`'s (or, for Layer 3, `-ReuseAca`'s) prefix or mints a fresh one. A Layer 3
sweep can also run against a rig provisioned first with
`azure-throughput/scripts/deploy-aca.ps1 -NamePrefix <prefix>`, as
`-Layer 3 -ReuseAca <prefix>` (see
[`azure-throughput/README.md`](azure-throughput/README.md#layer-3-multi-silo-azure-container-apps)).
`-ReuseVm` and `-ReuseAca` are cleaned the same way, and the script looks the reused
environment up under the cleaned name, while `azure-throughput/scripts/deploy.ps1` and
`deploy-aca.ps1` name the resource group, and what a reuse looks up (the VM's public IP,
the rig's run-context file), from the prefix exactly as given. Deploy an environment you
mean to reuse under a prefix that cleaning leaves unchanged: `lat-exp` is looked up as
`latexp` and not found, and a prefix still longer than nine characters once cleaned is
refused.

```powershell
./benchmark/performance-report.ps1                                  # full sweep (~80-95 min, ~$0.50)
./benchmark/performance-report.ps1 -Layer1                          # Layer 1 only (~15-20 min)
./benchmark/performance-report.ps1 -Layer2                          # Layer 2 only (~50-60 min)
./benchmark/performance-report.ps1 -Layer 2 -Workloads 'set-many'   # one row
./benchmark/performance-report.ps1 -DryRun                          # re-render doc from latest state.json
./benchmark/performance-report.ps1 -DryRun -Diff                    # show planned doc, do not write
./benchmark/performance-report.ps1 -KeepVm -ReuseVm prdeadbee       # debug session against an existing VM
./benchmark/performance-report.ps1 -PrivateNetwork                  # no public IPs / storage public access (policy-restricted subscriptions)
./benchmark/performance-report.ps1 -Layer 2 -Workloads 'set-point,set-point-mv' -CaptureCounters  # + per-cohort dotnet-counters trace
```

Like `azure-throughput`, this script is **not** driven through `./benchmark.ps1`
and does **not** push to the local history VictoriaMetrics stack: results land
under `benchmark/.run/performance-report/<prefix>/` as a per-prefix `state.json`
sidecar plus the underlying microbench `results.json` files and silo journals.
See the script's `Get-Help -Full` output for the complete parameter reference
(including `-Fidelity`, `-N`, `-VmSize`, `-Rung`, `-BatchSize`, `-SkipDocUpdate`,
and the diagnostic `-CaptureCounters`, which records a per-cohort
`dotnet-counters` trace - `System.Runtime` + `System.Net.Http` at 1 s cadence -
from the silo into `counters-<cohort>.csv` for thread-pool / lock-contention /
HTTP-pool investigation).

