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
`BENCH_STRUCTURAL_READBACKMANY_RATE` (default `0`) does the same with a
`GetManyAsync` of 16 keys, and counts keys rather than calls. Each missed key is
read again at once, then every 50 ms for up to 10 s: a `structural-miss` line in
`producer.log` says when it came back.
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

## Rolling upgrade (#6949)

`run-rolling-upgrade.ps1` replaces the silos of a running cluster one at a time
with another build, while a workload runs, and then checks that nothing an
operation was acknowledged for is lost. The image tags are parameters, so it
serves any pair of versions.

```powershell
./build-upgrade-images.ps1 -Oracle
./build-upgrade-images.ps1 -Tag v10.6.0 -LatticeRef lattice-v10.6.0
./build-upgrade-images.ps1 -Tag cand

$expect = @{ 'v10.6.0' = '10.6.0' }
# Upgrade; upgrade half-way and back; upgrade and back; the same, and forward again.
./run-rolling-upgrade.ps1 -ExpectVersion $expect -Sequence v10.6.0, cand
./run-rolling-upgrade.ps1 -ExpectVersion $expect -Sequence v10.6.0, cand:2, v10.6.0
./run-rolling-upgrade.ps1 -ExpectVersion $expect -Sequence v10.6.0, cand, v10.6.0
./run-rolling-upgrade.ps1 -ExpectVersion $expect -Sequence v10.6.0, cand, v10.6.0, cand
```

`-Kill` kills each silo instead of stopping it, and `-KillFromStep 3` only from the third step after the start on. `-WarmUpSec`, `-SoakSec` and
`-HoldSec` set how long the workload runs before the first replacement, after each
one, and after each step. `-ValueBytes` sets the size of a value (2,048), and
`-ExtraSiloEnv` passes variables to every silo. `-WalAccounts` (4) is the number of Azurites
for the WAL, because one uses a single core and a saturated one stalls every replay. The eight
WAL partitions of every tree are spread over them, through `LatticeOptions.WalStorageProvider`.

`-FirstPace` holds the writes at so many a second until one soak after the first replacement, so
that this replacement can be compared with another run's at the same rate; the full load follows.
With `-PaceUntilTrimmed` it follows only once a WAL was trimmed while two versions are up, or after
`-TrimWaitSec`. At the full load the log can grow faster than the leaves read it here, and then it is
not trimmed at all (#7058).
`-MinRefills` delays the second replacement until the second tree was refilled that often. A long
log makes leaves replay for longer, and only then are replays cut off and started again.

Every key of an atomic batch is read right before each silo is stopped and again after it, so that a lost
batch can be told from one that the stopped silo no longer served either.

`-MinLog` waits for a log length of the first tree as well. A tag with a count, such as `cand:2`,
replaces only so many silos. `-ReadPatienceSec` (240) is how long every key is read after a
replacement; `tookSec` then says when all of them were answered. Every key is
read once in the same time after each restart of the whole cluster, before the checks go on. `-OpenParallel` (64) is how many groups of
keys are then asked for at once: a shard answers its calls one after another, so with a long log 8 is faster.
`-SettleSec` (720) is how long wrong keys are read again after the first comparison. `-StructuralWaitSec` (600) ends
the wait for a reshard that a leaf holds up, so that the checks run all the same.

### Both arms run one host

[`upgrade/Silo`](upgrade/Silo/Program.cs) is the host of every silo.
`build-upgrade-images.ps1` builds it against the library of `-LatticeRef`, so
versions differ in the library and in nothing else. It uses only API that every
tested version has. Its settings are the defaults, except:

| Option | Value | Why |
|--------|-------|-----|
| `WalGcInterval` | 20 s (default 1 h) | The WAL must be trimmed during the run. A record that a leaf wrongly counted as applied is only lost once it is trimmed. |
| `WalGcMinInterval` | 10 s (default 30 s) | Lets passes follow that interval. |
| `WalGcStartupDelay` | 5 s (default 30 s) | A silo that has just been replaced starts trimming within its soak. |
| `LeafSnapshotMaxCoverageLagSeconds` | 20 s (default 300 s) | A leaf holds back trimming until a snapshot covers its writes. |

`-ProductDefaults` leaves all of these at their defaults, except `WalGcInterval`, which becomes the
default of `WalGcMinInterval` (30 s). The settings in use are printed at the start of every run.
`-ExtraSiloEnv UPGRADE_TOMBSTONE_GRACE_SEC=<n>` also shortens `TombstoneGracePeriod` (24 h).
Only then are tombstones compacted while a shard split or merge is still finishing, which
is what #6974 needs. Keep it to a run of its own.

`-ExtraSiloEnv UPGRADE_SNAPSHOT_SEGMENT_BYTES=<n>` sets `LeafSnapshotSegmentBytes`, so that a leaf
snapshot too large for one table row is stored in several (#6999).

The silos log warnings and errors. Three more variables, each a comma-separated list, add to
that: `UPGRADE_LOG_INFORMATION` and `UPGRADE_LOG_DEBUG` name log categories to keep at that level, and
`UPGRADE_LOG_COUNTERS` names instruments whose values by tag are printed every
`UPGRADE_LOG_COUNTERS_SEC` seconds (60). For the
WAL collector's drives they are `Orleans.Lattice.LatticeWalGcScheduler` and
`orleans.lattice.wal.gc.blocked_leaf_reactivations`.

Reminders are in Azure Table storage, because a killed silo's atomic batches are
resumed by one.

### Workload and checks

[`upgrade/Oracle`](upgrade/Oracle) is a client. Every key has one writer, which
makes one operation on it at a time, so the oracle knows each key's exact value. A
call that fails has an unknown outcome: its keys may then have either value, and are
not used again. It runs batches that split leaves, point writes and deletes,
disjoint and overlapping range deletes, stepped cursor deletes, reads, `GetOrSetAsync`,
counts, scans, and atomic batches on one and two trees, some of which must abort. An
adaptive split is requested just before the second silo is stopped, so that it is under way
meanwhile, and an online resize follows it. Before that, two versions serve the original tree for
`-StructuralDelaySec` (90), then until a WAL was trimmed or `-TrimWaitSec` (600) is over, and one soak. A small tree of its own, `upgrade-divide`, has its leaves
divided for as long as two versions are up. Sixteen new counters lie between the keys of each batch there; each is
increased at least twice before the leaf divides and twice while it does, and half of them are deleted in between.
Orleans would place every new leaf on the silo that was just started, so the calls carry a placement hint for a
silo of the other version, and divisions go both ways. `-BatchWriters` (2) writers send nothing but batches of new keys, so
that leaves go on dividing while the others wait for leaves on the silo just replaced.
From the same moment the second tree is resharded to 2 shards and back to 4, over and over,
while `-RefillWriters` (2) writers range-delete windows of its keys and write them again. A
silo is then always replaced while keys are moving between shards.

`-StructuralAfterUpgrade` starts all of these, and the library's own shard splits and merges, only after
the last replacement. A v10.6.0 silo repeats a write that meets a shard being closed without a pause
(#7018); once that took another silo all its memory. Operators are told to upgrade this way, so use it
where the sequence starts with v10.6.0. `split-during-replacement` is then not asked for.
`-NoStructural` leaves all of them out, for a sequence that ends on v10.6.0.
`-SplitWhileMixed` splits one shard of the first tree all the same, after the first replacement and trim,
and waits up to three minutes for its end before the next silo is replaced. Use it with
`-PaceUntilTrimmed`: the writes are then still slow, and few of them meet the closed shard.

`-RacingWriters` (1) adds writes that meet a range delete, on both trees. One writer increases
counters, deletes them by range or one by one, and increases them again, some while a range delete
still runs. Another
writes keys with a batch or an atomic batch, also one across both trees, while a range delete runs
over them. Of a write and a delete at the same time either may win; the first read says which, and
that must not change any more. v10.6.0 can go wrong there for good (#7006, #7021, #7022).

They are few, so that the steady load stays comparable to that of runs without them: about 1 % of the
keys written and 6 % of the write calls in a trial of four minutes.

Which run has these writes:

| Sequence | Setting | From when |
| --- | --- | --- |
| Every build has the fixes | the default | the start |
| Starts with v10.6.0 | `-RacesAfterUpgrade` | when the last silo runs the last build. The keys are new, so no v10.6.0 silo ever wrote them, and every wrong answer counts |
| Compared with a run from before these writes | `-RacingWriters 0` | never |

`-KillDuringDivision` kills every silo once, before the first step, while a leaf is in its second
division and its stored snapshot is older than its first. The leaf then opens with rows it gave away
long ago. The silo holds the write that would end such a division until it is killed, so that the
moment is not missed. With `-ProductDefaults` a leaf often reaches it, because it then stores a
snapshot every five minutes; with the rig's 20 s it is rare. It waits `-DivisionWaitMin` (10) for that. After the checks, `rows-outside-their-leaf` must be 0, and no deleted key may
be back.

`-DivisionKills 1` kills a silo right after a leaf was born on it by a division from the other version, once for
each version, while two versions are up (#7080). The host then refuses the first snapshot of every leaf, so that
the new leaf has nothing but the log to open from. The same follows once more with first snapshots stored as
usual. The runner prints what the leaf's counters held once it was open again. The refusal is in the host, not
in the library, and only while the runner asks for it.

`-BulkAppends` appends in bulk to eight small trees while two versions are up (#7090): one for each pairing of
the versions that hold the shard root and the last leaf, with values of 1 KB, and one with small values. The
host gives these trees a limit of 8 KB per leaf, so the large values take the last leaf over it.

`-DivideOnly` leaves out all other load and all other checks, for a run of a few minutes on `upgrade-divide`.

`-KillDuringSwitch` resizes the first tree once more after the last step, and kills the silo that
runs the resize while it switches from the old copy to the new one. That takes about two seconds, so
a silo stopped at some other moment hardly ever meets it (#7018). The runner prints `HIT` if the
next silo took the resize up in the switch, with the time until it ended and the number of calls that
got no answer in between. Otherwise it prints `MISSED` and tries again, up to four times in all, then
`NOT TESTED`. The run fails if the resize does not finish.

After the last step the workload stops, and each of these prints
`check=<name> result=pass|FAIL`:

| Check | Fails when |
|-------|------------|
| `trimmed-while-mixed` | No WAL floor moved during a period with two versions up. |
| `splits-across-versions` | No split was seen with its new leaf on a newer silo and its donor, or its shard root, on the oldest version. `seen` counts those of the workload; `skippedSamples` are the times the cluster did not answer, when one may have been missed. `probeSeen` counts those of `upgrade-divide`, and only when the same silos were up before and after. |
| `split-during-replacement` | The adaptive split never answered that it was in progress while a silo was being stopped. |
| `contents-divided` | An acknowledged key of `upgrade-divide` is missing, after everything below and after each restart. |
| `divided-counters` | A counter there that was never deleted misses an acknowledged amount or holds one it was never given. `movedAcross` counts those that a division moved to a leaf on the other version. |
| `divided-counters-deleted` | The same for counters that were deleted and increased again. v10.6.0 has known faults there, so it does not fail the run; explain each by hand. |
| `bulk-appends` | With `-BulkAppends`: an appended key is wrong when read alone, or a scan or the count differs. Not for large values with the shard root on the oldest version, which loses keys there itself (#7090); that is printed as `expected=#7090`. |
| `bulk-pairings` | A shard root or a last leaf was not on the wanted version, or an append failed. |
| `divided-both-ways` | Only with `-DivideOnly`: no division was seen from the oldest version to a newer one, or none the other way. |
| `fence-takeover` | The sequence rolls back, and the oldest version never took over the range-delete fence from a newer silo that had a range open. |
| `wrong-answers` | A call returned a wrong value, count or scan while the workload ran. v10.6.0 is known to answer some wrongly for a while: an acknowledged key as absent (#6951, #6975), a count or scan beside a leaf division (#6966), what a leaf answers after its silo stopped (#6979), and what a write that met a range delete left behind (not with `-RacesAfterUpgrade`). Those are counted beside it as `tolerated`, and fail it only with `-StrictReads`, which is for sequences whose every build has the fixes. |
| `first-look` | A key read as soon as the workload stops has a wrong value. Keys that could not be read within four minutes are counted as `unread`, and do not fail it. A group of 16 keys that gets no answer is asked for again key by key, so `unread` keys are on a shard with a leaf that does not open. |
| `first-look-atomic` | An atomic batch whose keys were all read by then shows more than one version. `readInFull` counts these batches. |
| `contents-scan`, `contents-get` | A full scan, or a batch read of every key, differs from what the oracle expects in presence or in value. |
| `contents-get-alone` | A key read alone differs from the same key read in a batch. A batch is answered by the leaf caches, a single read by the leaves. |
| `contents-atomic` | The keys of one atomic batch have different versions. |
| `digests` | A shard's digest differs from one folded from its leaves, after the load or after a restart. |
| `orphaned-leaves` | The orphaned-leaf audit finds one, or could not decide. |
| `leaf-ranges`, `leaf-ranges-divided` | A leaf covers no key, or two leaves of a shard begin at the same key. Reads can then go to a leaf without the rows (#7085). |
| `durable` | A live key is in neither its leaf's snapshot nor the WAL that is left, so the next rebuild of the leaf would lose it. |
| `contents-after-rebuild-*` | The contents differ after every leaf was rebuilt from its snapshot and the WAL. |
| `open-hand-offs` | A shard still has a hand-off open nine minutes into the check. A range-delete window closes within seven and a half. |
| `wal-floors` | A WAL partition has not been trimmed past its old head within `-FloorBudgetSec` (600 s). |

The first three make a run fail when it never reached the states it exists to test.

A wrong answer also prints evidence at once, because it may be gone a second later:

- `live-wrong` names the key, what was found, what it may be, and the key's history.
- `after-stop` follows the keys acknowledged while a silo was stopping and in the 20 s
  before. Each is read as soon as it has stopped and then every second for a minute, or
  until a writer touches it again. It names every key that did not hold its acknowledged
  version, for how long, and where its leaf was.
- `after-start` reads every key whose contents are known once a replacement is up, and follows
  up to 256 wrong ones (`followed`) for a minute. `stillWrong` counts those that were answered
  wrongly to the end: a row a leaf lost while it opened (#6985). `rightLater` keys came back.
  `noAnswer` and `touchedLater` keys, the second written again meanwhile, say nothing about a
  loss. `unread` keys were not answered within four minutes.
- `probe` follows the first contents check that fails. It asks every silo for each wrong
  key of the first tree: the map it routes by, the value it reads and what its leaf cache
  holds, and prints what the WAL has for the key. It asks again every 30 s for up to 12
  minutes. `contents-settled` then lists the keys that are still wrong, so a key that is
  lost is told apart from one that was only answered wrongly for a while. Both are faults.
- `writes` says, for each silo stopped, how many write operations per second were acknowledged in
  the minute before, after how many seconds half of that was reached again, and how long the rate
  was below half until the next stop. `writes.tsv` has the count for every second. Compare only
  the replacements of one run: other work on the host moves these figures.
- `wal.tsv` has the header of every WAL record of the first tree, and of the copy a
  resize fills, because the WAL itself is trimmed within a minute. The oracle prints
  `recorder missed` for any it was too late to read.
- `writes/<silo>/` exists with `-RecordWrites`: every write this silo sent to the grain state table
  (`state-*.gz`) and to the WAL (`wal-*.gz`), with its body and its answer. So it has every version
  of each leaf's row, snapshot and pins and the whole WAL, whatever was trimmed or replaced later.
  It costs the storage nothing. The oracle then leaves the WAL alone, which it otherwise reads in
  full and cannot keep up with under load.
- `leaves.tsv` has a line for each time a leaf opened: when it was first seen, within about
  two seconds, and on which silo. v10.6.0 can lose a row while a leaf opens as well, so in an
  upgrade a lost key counts against a version only if its leaf opened there. A line without a
  leaf is a silo that did not answer, where an opening can have been missed.

The content and `durable` checks run up to three times before anything forces a
rebuild, so a key that a restart loses is told apart from one that a rebuild loses:

1. On the running cluster (`contents-*`, `durable`).
2. Before and after every silo was stopped gracefully and started again, `-Restarts`
   times (2) with a quiet minute between (`-before-restart-<n>`, `-after-restart-<n>`).
   A single restart can look clean and still leave behind what the next one loses.
3. On a copy of the storage taken while every silo was frozen, which is what a crash
   of the whole cluster leaves, with new silos (`-of-copy`). `verify-upgrade-copy.ps1`
   runs this one, last.

`-Restarts 0` leaves out the second and third. Each content check also prints `*-unchanged`:
the keys whose version changed since the check before, while nothing was writing. `-KeepContainers` keeps the cluster and
both copies of its storage (`crash`, and `stopped`, taken after the graceful stop), and
`verify-upgrade-copy.ps1` can then check either again, with any image. With `-ReadPatienceSec` it first waits until every key can be read, and `-LogSuffix` keeps the logs of two images apart. It works on a
copy of the copy. Every Azurite is in memory, so removing the containers removes them.

One WAL Azurite serves the whole cluster and is the first thing to saturate: leaf replays
then wait for it and the workload stalls after each replacement. If its CPU stays near one
core, use smaller values (`-ValueBytes 256`) or fewer writers.

A silo that dies by itself ends the run within seconds: `steps.csv` then says `FAILED`, with its name,
exit code and first fatal line.

Results are in `benchmark/.run/msl/<run>/`: `oracle.log`, a log per silo,
`steps.csv`, `memory.tsv` (memory and CPU of every silo, about every eight seconds),
`oracle-model.json` (what the trees must hold, with every key's history)
and `meta.json`, which records the commit of every image.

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
