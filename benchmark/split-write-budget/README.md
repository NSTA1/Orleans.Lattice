# split-write-budget

An in-process harness that measures the durable grain-state writes behind leaf splits and
range deletes. It is the measurement base for epic #6938, which bounds those writes.

One silo runs with memory grain storage behind a counting decorator, and with the File WAL.
One caller writes 16 rounds of 256 keys (8 batches of 32 values of 8 KiB), and range-deletes
each round once the next is written. It then deletes 2048 small keys one at a time from a
second tree. No Docker or cloud account is needed.

The test fixture `WriteBudgetTests` in `test/lattice` holds the same operations to fixed
budgets. Use this harness to see what a change does to latency and throughput.

## Run it

```powershell
dotnet run -c Release --project benchmark/split-write-budget -- <mode> [walPartitions] [pinShards] [shardCounts] [dirtyLeafStreamFlushMs]
```

| Argument | Default | Meaning |
| --- | --- | --- |
| `mode` | `count` | How writes are priced; see below |
| `walPartitions` | `8` | `LatticeOptions.WalPartitions` |
| `pinShards` | `8` | `LatticeOptions.WalMaterialiserPinShards` |
| `shardCounts` | `2,64` | Shards of the measured tree; each value is a separate run on a fresh silo |
| `dirtyLeafStreamFlushMs` | `5000` | `LatticeOptions.DirtyLeafStreamFlushIntervalMs`; `0` writes the dirty-leaf hint every 50 ms, as before #6945 |

| Mode | Price of a write | What it shows |
| --- | --- | --- |
| `count` | Free | How many writes each operation makes |
| `lock:<ms>` | Holds one process-wide writer for `<ms>` | Latency on a single-writer store |
| `delay:<ms>` | Takes `<ms>`, without excluding any other write | Depth: the median's increase over `count`, divided by `<ms>`, is about the number of dependent rounds of writes on the caller's path |
| `trace` | Free | The order of the writes in one split-bearing batch and one range delete |

Compare two builds on a quiet machine, with the same arguments, and alternate them. Writes
per operation hold under load; latency does not.

## Read the output

```text
SetManyAsync, split a leaf: n=52 median=... ms p90=... ms max=... ms, grain-state writes per operation=...
   by row type: walmaterialiserpin 10.8, bplusleaf 7.8, ...
Closed loop, one caller: 143 operations, 4096 keys written in ... ms (... keys/s); store quiet at ... ms (... keys/s); ...
```

- **Per operation:** latency, and every write that began while the operation ran. Background
  writes that overlap it are included, so the figure varies a little between runs. A clear is
  counted under the row type's name followed by `(clear)`.
- **Closed loop:** the whole stream. Work moved off a caller's path still competes for the
  store, so read this figure beside the per-operation medians. Its total of writes per
  operation counts deferred work too, so a change that only defers writes does not lower it.
  "Store quiet" is when the last write landed; at 2 shards most of that tail is leaf
  timers, which wait several seconds whatever the operations cost.
- **Point-delete loop:** every write from its first delete until the store is quiet, reported apart from
  the closed loop. Its `shardroot` writes are the dirty-leaf hint.
- **Keys per shard:** a run writes 4096 keys, which is 2048 per shard at 2 shards and 64 at 64
  shards. At most 512 are live at once (256 and 8 per shard). At 64 shards that rarely fills a
  leaf, so no batch splits one and few shards gain an internal root. A seed large enough to
  give every shard one adds internal-node writes to each range delete.

`trace` writes `trace-<shards>shards.txt` beside the executable. It interleaves the writes with
the leaf's timed regions (`>>` begins one, `<<` ends it), so each write can be attributed to a
protocol step. A stack captured inside the storage provider cannot do that, because Orleans
queues the write first. The regions come from `AwaitDiagnostics.RegionObserver`, a bench-only
hook that is never read unless `LATTICE_BENCH_AWAIT_DIAG_MS` enables the diagnostic; this mode
sets that variable itself.

## Baseline

Production code of `main` at 3b64b419f, 22 December 2026, with `count` and every other argument at its default:

| Shards (keys written per shard) | Operation | Writes per operation | Median | p90 |
| --- | --- | --- | --- | --- |
| 2 (2048) | Batch that splits a leaf | 34.9 | 52.7 ms | 65.3 ms |
| 2 (2048) | Plain batch | 2.1 | 12.0 ms | 19.2 ms |
| 2 (2048) | Range delete of 256 keys | 24.1 | 26.3 ms | 33.9 ms |
| 64 (64) | Plain batch | 12.4 | 48.7 ms | 65.4 ms |
| 64 (64) | Range delete of 256 keys | 224.4 | 84.9 ms | 117.0 ms |

| Shards | Closed loop | Writes, whole stream | Writes per operation |
| --- | --- | --- | --- |
| 2 | 852 keys/s | 3559 | 24.9 |
| 64 | 488 keys/s | 5322 | 37.2 |

Other work was running on the machine, so treat the latencies and throughput as indicative.
Of the 224.4 writes at 64 shards, 128 are `_lattice_shard-handoff`: one marker open and one
close for each shard.