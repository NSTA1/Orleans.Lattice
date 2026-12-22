# Local multi-silo rig

A Docker-only counterpart of the Layer 3 (Azure Container Apps) rig in
[`../azure-throughput`](../azure-throughput/README.md#layer-3-multi-silo-azure-container-apps).
It runs the same silo and producer binaries with the same Layer 3 shape - the
producer as an Orleans client driving the cluster, per-silo offered load and
flush concurrency, 4,096-key batches, 64 shards, 16 WAL partitions - so the
shape of a multi-silo scaling curve can be reproduced, attributed and A/B-tested
on one machine, without Azure.

It is not a substitute for Layer 3's absolute figures. Every container shares
one host, and Azurite is far slower than an Azure Storage account, so absolute
throughput is much lower and queueing effects are amplified. Use it to compare
arms of the same build on the same host, interleaved, and read the
`[phaseA]` instrument breakdown for the mechanism.

## Topology

| Container | Role |
|-----------|------|
| `<run>-azurite-gs` | Clustering table and grain-state account 0 (`BENCH_GRAIN_STATE_CONN`). |
| `<run>-azurite-g1` .. `g{G-1}` | Further grain-state accounts (`BENCH_GRAIN_STATE_CONN_<i>`). The silo's benchmark-only `ShardedGrainStorage` routes each grain by its id to one account, under both the default and the Lattice provider name. |
| `<run>-azurite-w0` .. `w{K-1}` | One per WAL account. The producer spreads the tree's WAL partitions round-robin across them (`BENCH_WAL_ACCOUNTS`), and the sibling `{treeId}-b` tree's too in the cross-tree modes; `w0` is the default provider and `w1..` are keyed providers (`BENCH_WAL_EXTRA_ACCOUNT_CONN_<i>`). |
| `<run>-silo-<i>` | `N` silos, CPU- and memory-capped, Azure Table clustering, `BENCH_INGEST_MODE=cluster`. |
| `<run>-producer` | The Layer 3 producer in Orleans-client mode. |

Azurite is a single Node.js process, so one instance saturates long before the
cluster does; the WAL is split across up to 16 instances (one per partition by
default) and grain state across `-GrainStateAccounts` more (4 by default). Lattice
persists every grain through one provider name, so the silo spreads that one name
itself; with grain state on a single instance, the saga workloads' checkpoint,
registry and shard-root writes saturated it at about one core and bounded their
throughput. Every Azurite gets a netem egress delay
(`-StorageLatencyMs`, default 7 ms, about the server latency an Azure Storage
account reports) so a storage round trip is not a sub-millisecond loopback.

Every cohort starts on fresh in-memory storage and a fresh cluster id, and
removes only the containers and network it labelled itself
(`lattice.msl.run=<run>`). Local estates from other sessions share the Docker
daemon, so nothing here filters by name prefix or prunes.

## Use

```powershell
# Build images from this checkout (publishes on the host, so NuGet restore uses
# the host's configuration). One tag per code arm.
./build-images.ps1 -Tag cand

# One cohort; results in benchmark/.run/msl/<run>/.
./run-cohort.ps1 -SiloCount 2 -ImageTag cand -CohortTag r1

# A control arm of the same binary, through any BENCH_* silo knob.
./run-cohort.ps1 -SiloCount 2 -ImageTag cand -CohortTag r1off -ExtraSiloEnv BENCH_WAL_MERGE_CONCURRENT_DISPATCHES=0
```

| Parameter | Default | Meaning |
|-----------|---------|---------|
| `-SiloCount` | (required) | Silos, 1-8. |
| `-ImageTag` | `base` | Image tag from `build-images.ps1`. |
| `-WorkloadMode` | `set-many` | `BENCH_WORKLOAD_MODE`: `set-many`, `set-point`, `get-point`, `get-many`, or one of the saga shapes `set-many-atomic`, `set-many-atomic-2`, `cross-tree-atomic-2`, `cross-tree-atomic-64`. |
| `-WalAccounts` | `16` | WAL Azurite instances (1-16). |
| `-GrainStateAccounts` | `4` | Grain-state Azurite instances (1-16), including the one that also holds the clustering table. Cohorts measured before this option existed used one. |
| `-StorageLatencyMs` | `7` | netem egress delay on every Azurite; `0` for none. |
| `-VehiclesPerSilo`, `-TickHz` | `4800`, `5` | Offered load per silo (24,000 keys/s per silo by default, above what a local silo completes, so every cell measures its limit). |
| `-DurationSec` | `45` | Producer run time. |
| `-BatchSize`, `-FlushMs`, `-FlushConcurrencyPerSilo` | `4096`, `50`, `8` | As Layer 3. |
| `-ShardCount`, `-WalPartitions`, `-ClientsPerSilo` | `64`, `16`, `4` | As Layer 3. |
| `-SiloCpus`, `-SiloMemory`, `-ProducerCpus` | `2`, `3g`, `3` | Container limits. |
| `-ExtraSiloEnv` | none | Extra `NAME=value` silo variables, for A/B arms. |
| `-KeyGrowth` | off | `BENCH_KEY_GROWTH=1` on the producer: every tick writes a fresh key per vehicle, so the tree grows for the whole run and its leaves keep dividing (the insert-heavy shape for leaf-split changes). |
| `-EstateTrees`, `-EstateKeysPerTree`, `-EstateRounds` | `0` (off), `2048`, `4` | The estate scenario (below): extra trees, each key written `-EstateRounds` times, built before the measured window. |
| `-EstateShardCount`, `-EstateWalAccounts`, `-EstateBuildParallelism` | `0` (64 shards), `1` (`w0` only), `4` | Shape of each estate tree and how many are built at once. `-EstateWalAccounts` spreads an estate tree's WAL as `-WalAccounts` spreads the cohort's tree. |
| `-EstateBuildLatencyMs` | `-1` (as `-StorageLatencyMs`) | netem delay while the estate is built; every Azurite switches to `-StorageLatencyMs` when the producer reports the build done. |
| `-EstateIdleSec` | `0` | Idle seconds between the build and the measured window, so estate grains deactivate. |
| `-EstateProbeRate`, `-EstateProbeConcurrency`, `-EstateProbeWritePercent`, `-EstateProbeTimeoutSec` | `0` (off), `32`, `50`, `30` | Foreground point reads and writes per second against random estate trees during the measured window, with a client deadline per call. |
| `-GrainCollectionAgeSec` | `0` (Orleans default, 15 min) | Silo `BENCH_GRAIN_COLLECTION_AGE_SEC`; a short age makes estate grains cold between probes. |
| `-StructuralScenario`, `-StructuralWriters` | `off`, `1` | The structural scenario (below): `split-batch` or `range-delete`, and its closed-loop writers. |
| `-StructuralBatchKeys`, `-StructuralValueBytes`, `-StructuralRoundBatches` | `32`, `8192`, `8` | Keys per batch, bytes per value, and batches per range-deleted round. |
| `-StructuralSettleSec`, `-StructuralNoBackground` | `20`, off | Quiet seconds before the window opens and after the writers stop; and no background operations. |
| `-ExtraProducerEnv` | none | Extra `NAME=value` producer variables. |
| `-TraceSilo` | off | Writes an EventPipe CPU-sampling trace per silo, finalised at the graceful stop (`dotnet-trace report <file> topN`). |
| `-KeepContainers` | off | Leave the containers running for inspection. |

## Estate scenario (#6917)

Reproduces storage saturation from background estate maintenance competing with
foreground work. `-EstateTrees` builds a set of extra trees with a WAL backlog
before the measured window (WAL GC passes, storage-usage polls, leaf coverage-lag
drives and compaction then work on them). `-EstateProbeRate` adds cold point reads
and writes against those trees while the normal workload runs. With
`BENCH_ESTATE_MAINTENANCE=off` on the silos the same estate runs with no background
maintenance, which is the control arm, and `BENCH_ESTATE_LOAD_SHEDDING=0` / `1` sets the estate load-shedding A/B variable (epic #6907). `BENCH_STORAGE_CENSUS_SEC`,
`BENCH_METRICS_DUMP_SEC` and `LATTICE_BENCH_AWAIT_DIAG_MS` attribute the storage
traffic by account, operation and source. The metrics dump also samples the resident
leaf working set and the shedding state each interval (`[silo:gauge]` lines), and the
summary reports them as `gauges` (window mean and maximum, summed over silos) beside
each container's CPU and memory. Keep the foreground below what the rig
completes without an estate (the `base` arm should complete its whole offer), so
the arms do the same foreground work and their latency and failures compare.

```powershell
$diag = @('BENCH_METRICS_DUMP_SEC=15', 'BENCH_STORAGE_CENSUS_SEC=15', 'LATTICE_BENCH_AWAIT_DIAG_MS=5000')
$estate = @{
	SiloCount = 2; WorkloadMode = 'set-point'; VehiclesPerSilo = 25; TickHz = 2; DurationSec = 180
	WalAccounts = 4; GrainStateAccounts = 1; StorageLatencyMs = 20; EstateBuildLatencyMs = 0
	EstateTrees = 24; EstateKeysPerTree = 1024; EstateRounds = 4; EstateWalAccounts = 4
	EstateIdleSec = 60; EstateProbeRate = 5; GrainCollectionAgeSec = 60
}
./run-cohort.ps1 @estate -ImageTag cand -CohortTag on -ExtraSiloEnv $diag
./run-cohort.ps1 @estate -ImageTag cand -CohortTag off -ExtraSiloEnv ($diag + 'BENCH_ESTATE_MAINTENANCE=off')
# No estate: idle as long as the estate's build and idle, so the foreground tree is as cold.
$base = $estate.Clone(); 'EstateTrees', 'EstateKeysPerTree', 'EstateRounds', 'EstateWalAccounts', 'EstateBuildLatencyMs', 'EstateIdleSec', 'EstateProbeRate' | ForEach-Object { $base.Remove($_) }
./run-cohort.ps1 @base -ImageTag cand -CohortTag base -ExtraSiloEnv $diag -ExtraProducerEnv 'BENCH_POSTSEED_SETTLE_SEC=280'
```

A single WAL Azurite (`-WalAccounts 1 -EstateWalAccounts 1`) saturates while the
estate is still being built, even at 0 ms injected latency, so use several WAL
accounts. To show one saturated account next to clean ones, keep
`-EstateWalAccounts 1` with `-WalAccounts` above 1: the estate's WAL then lands on
`w0` only, while the cohort's tree is spread over every account.

## Structural scenario (#6947)

Measures what leaf splits and range deletes cost, and what they do to other work
on the same tree. It replaces the cohort's normal workload:

- `split-batch`: each writer sends batches of new keys, one after another, so
  leaves keep splitting.
- `range-delete`: each writer writes a round of batches, then range-deletes the
  round before.

Beside the writers, background point reads (20/s), point writes (10/s), scans
(1/s) and four-key atomic batches (2/s) run on their own keys of the same tree.
They are issued when due whatever the cluster is doing, so a stall shows in their
latency. `BENCH_STRUCTURAL_READ_RATE`, `_WRITE_RATE`, `_SCAN_RATE` and
`_SAGA_RATE` (`-ExtraProducerEnv`) change the rates.

`split-batch` also reads back keys of the writers' last 64 acknowledged batches
(20/s, `BENCH_STRUCTURAL_READBACK_RATE`) and counts those that come back `absent`.
Nothing deletes these keys, so every one is a wrong answer.
`BENCH_STRUCTURAL_GETORSET_RATE` (default `0`) sends `GetOrSetAsync` to such keys
in the same way: one counted `absent` has overwritten an acknowledged value. It
adds writes to the leaves being measured, so give it a cohort of its own.

```powershell
$split = @{ SiloCount = 2; StructuralScenario = 'split-batch'; DurationSec = 120; WalAccounts = 4 }
./run-cohort.ps1 @split -ImageTag cand -CohortTag lone
./run-cohort.ps1 @split -ImageTag cand -CohortTag conc -StructuralWriters 8

$delete = @{ SiloCount = 2; StructuralScenario = 'range-delete'; DurationSec = 120; WalAccounts = 4 }
./run-cohort.ps1 @delete -ImageTag cand -CohortTag d64
./run-cohort.ps1 @delete -ImageTag cand -CohortTag d2 -ShardCount 2
```

The summary's `structural` section holds:

- `operations`: latency per operation from 10 s into the run (p50, p90, p99, max),
  completed and failed calls over the whole run, and background calls `shed`
  because 64 of their kind were still in flight, and calls that found an
  acknowledged key `absent`. `failures` breaks the failed
  ones down; a saga that aborts counts as failed.
- `summary`: the settings, and the writers' throughput.
- `stateCalls`: grain-state storage calls inside the measured window by grain type
  and operation, divided by the batches and by the range deletes. The count
  includes the background's calls, so take writes per operation from a run with
  `-StructuralNoBackground`. In `range-delete` the batches' writes are in the
  per-delete figure too.
- `regions`: how long the shard root's serial turn ran (`shard.serial-turn`), how
  long it waited for the turns before it (`shard.serial-drain-wait`), and how long
  leaf splits took (`leaf.split`).
- `leaves`: live keys and bytes per leaf at the end, from a walk of every shard's
  leaf chain made after the window has closed.

The window stays open for `-StructuralSettleSec` after the writers stop, so writes
that an operation defers are counted. Keep it longer than any such delay.

## Outputs

`benchmark/.run/msl/<run>/` (gitignored) holds `meta.json`, `producer.log`,
`silo-<i>.log`, `stats.csv` (2-second `docker stats` samples) and `summary.json`,
which `Get-CohortSummary.ps1` writes:

- `throughput`: completed keys divided by active seconds, from the producer's
  `FINAL` line - the Layer 3 completed-work definition, never a per-second mean.
- `instruments`: every `[phaseA]` instrument the summary selects, merged across
  silos over the steady window (`t >= 15 s`): count, mean, count-weighted p50,
  worst p99, and `busy` - summed duration over observed wall-clock, the average
  number in progress at once (Little's law), cluster-wide.
- `cpu`: mean and peak CPU per container role while the producer ran, so a cell
  limited by a silo's CPU quota or by an Azurite instance is visible as such.
- `latency`: the producer's per-call `read-latency-final` / `write-latency-final`
  lines (read modes and `set-point`).
- `structural`: the structural scenario's results (above).
- `estate`, `storage`, `counters`, `census`, `siloFaults`: the estate scenario's
  build and probe results (quantiles per operation and outcome, failures by
  class), the storage-call census merged across silos, `[silo:metrics]` counters
  (final totals and their growth inside the measured window), `[await-diag]`
  census counts, and silo log lines naming an activation timeout, a WAL flush
  timeout or a saturation refusal. Storage windows and counter growth are cut to
  the measured window the producer brackets.
