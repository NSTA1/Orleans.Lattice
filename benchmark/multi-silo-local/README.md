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
| `-TraceSilo` | off | Writes an EventPipe CPU-sampling trace per silo, finalised at the graceful stop (`dotnet-trace report <file> topN`). |
| `-KeepContainers` | off | Leave the containers running for inspection. |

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
