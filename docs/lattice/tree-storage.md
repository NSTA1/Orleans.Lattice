---
agent_spec: "docs/agents/deployment.yaml"
---

# Tree Storage

This document explains how Lattice grain state is persisted and how the three sizing surfaces that actually grow with data interact with storage-provider per-row limits.

For the *mechanics* of changing structural sizing on an existing tree, see [Tree Sizing](tree-sizing.md). For the registry entry that pins these values per tree, see [Tree Registry](tree-registry.md). For the WAL provider contract and per-mutation row sizing, see [WAL Storage Providers](wal-storage-providers.md).

## WAL-first storage model

Every foreground commit (set / delete / range-delete / saga prepare / saga terminal / cross-migration backstop / merge / tombstone reap) is durably written to the tree's write-ahead log **before** it touches in-memory state. The WAL append is the durability boundary; the leaf's persisted state row carries topology, lifecycle, checkpoint and recovery metadata, but **not** the per-key projection. It is normally small, not fixed-size: unresolved prepares and durable discard records can enlarge it.

There are therefore three distinct storage surfaces with three distinct sizing models:

| Surface | Stored where | Grows with | Sized against |
|---|---|---|---|
| **Leaf grain state row** | Lattice storage provider (`LatticeOptions.StorageProviderName`) | Nothing structural: topology (sibling pointers, key range, split lifecycle), the leaf's own version-vector entry, the projection digest and checkpoint offsets, plus a ledger of unresolved replay work that is empty in the steady state. **Does not grow with `MaxLeafKeys`.** | Storage provider per-row limit |
| **WAL row** (one encoded `WalRecord` per mutation) | WAL provider (registered through `AddWalStorage` or a storage package's helper; see [Registering a provider](wal-storage-providers.md#registering-a-provider)) | The single largest mutation: key bytes + value bytes + optional vector clock + optional dependency summary + framing | WAL provider per-row limit (`LatticeOptions.WalMaxBatchBytes`, default 4 MiB, bounds a flush's batch, not a single record, which is flushed alone when it exceeds the budget) |
| **Leaf snapshot blob** | Lattice storage provider - the same one as the leaf state row, under the separate `leaf-snapshot` grain state name | One row per key in the source leaf, captured whenever the leaf's durable snapshot coverage lags its checkpoint and when its checkpoint nears the WAL retention horizon; a payload above `LeafSnapshotSegmentBytes` is split across segment rows | Storage provider per-row limit |

Every leaf has one state row and every mutation produces one WAL row. The third surface is written for most data-bearing leaves too, because the WAL GC trims only a prefix that a durable snapshot covers: a leaf captures a snapshot whenever its coverage lags its checkpoint - on graceful deactivation, from a coverage-lag timer while it stays active (`LeafSnapshotMaxCoverageLagSeconds`, default 300 s), and at activation when a checkpointed partition has none - as well as when its checkpoint nears the WAL retention horizon (the fall-off-log safety net; see [Snapshot-on-fall-off safety net](projection-rebuild.md#snapshot-on-fall-off-safety-net)).

Shard-root state is small. Beyond its fixed-size fields it carries only bookkeeping that is bounded or normally empty: the dirty-leaf map tombstone compaction consumes (at most one entry per leaf of the shard), the moved-away slot table an adaptive split records (at most one entry per virtual slot), the record of an in-flight split or shard consolidation (whose moved-slot list is likewise at most one entry per virtual slot), a leaf-access histogram capped at 64 leaves that leaf-cache pre-warming reads, the intent record of a bulk-load graft still being linked in (one entry per grafted leaf, cleared once the graft completes), any child links or leaf clears still owed after a fault, the stale-routing redirects kept on a copy that a shadow-cutover restore or an alias move superseded (one per logical alias that left it), and the leaves a completed purge marked cleared whose records are still to be deleted. Internal-node state grows with `MaxInternalChildren` - one child entry and one child-digest record per child - but carries no per-key data, so it never approaches a storage-provider ceiling at default fan-out.

Two per-tree grain-state rows grow with the tree rather than with any one leaf, and each bounds itself. The WAL materialiser pin store records every leaf's durable checkpoint frontier (an HLC and a WAL offset per leaf consumer) under the `wal-materialiser-pins` state name, so the WAL GC's trim floor survives a restart; it is spread across [`WalMaterialiserPinShards`](configuration.md#walmaterialiserpinshards) activations (8 by default), and each shard splits its map across at least [`WalMaterialiserPinBuckets`](configuration.md#walmaterialiserpinbuckets) independently persisted slots (1 by default), widening itself by powers of two up to 1,024 slots whenever a slot's estimated size would exceed 64 KiB, so a large tree's pins stay under a provider's per-row limit. The saga decision registry persists one row per registry shard that carries a tombstone for every saga completed within `TxDecisionRetention`, so it grows with the sustained atomic-saga rate; [`TxRegistryAdmissionBudgetBytes`](configuration.md#txregistryadmissionbudgetbytes) (768 KiB by default) refuses new sagas with a retryable `LatticeSaturatedException` before a shard's row reaches the entity limit.

## Sizing surface 1 - Leaf grain state row

The leaf state row carries topology, lifecycle, checkpoint and recovery metadata. The historical per-key dictionary slot (`Id(0)`) was removed when the leaf state was collapsed onto a per-activation in-memory cache rebuilt from the leaf's snapshot and the WAL; the slot is permanently reserved and the per-key projection no longer lives in this row.

| Field | Type | Approximate size |
|---|---|---|
| Hybrid logical clock | `HybridLogicalClock` | 12 bytes |
| Version vector (a single entry, keyed by the leaf's own grain identity) | `VersionVector` | ~60-120 bytes |
| Last-compaction version (a copy of the version vector) | `VersionVector` | ~60-120 bytes |
| Next, previous and pre-split sibling references | `GrainId?` | ~80 bytes each when present |
| Parent reference | `GrainId?` | ~80 bytes when present |
| Split metadata (lifecycle state, split key, new sibling's id, and the in-flight marker) | mixed | ~80 bytes total when a split is in flight |
| Owning tree id | `string?` | 4 bytes + UTF-8 bytes |
| Partition-0 projection checkpoint | `long` | 8 bytes |
| Projection hash | `byte[]?` (16-byte XOR fold) | ~20 bytes when present |
| Physical shard index | `int?` | ~5 bytes |
| Inclusive low key and exclusive high key | `string?` | 4 bytes + UTF-8 bytes each when present |
| Moved-away virtual slots | `int[]?` | 0 bytes on a leaf that holds no moved-away seal; 4 bytes per sealed slot otherwise |
| Virtual slot count for the moved-away seal | `int?` | ~5 bytes when set |
| Per-partition projection checkpoints | `long[]?` | 0 bytes on a single-partition tree (`null`); 8 bytes per WAL partition otherwise |
| Partition-0 checkpoint-assigned flag | `bool?` | ~2 bytes |
| Digest publication sequence | `long` | 8 bytes |
| Unresolved replay-work ledger | an optional list of unresolved replay records | 0 bytes in the steady state (`null` or empty); per outstanding entry, ~20 bytes plus the recorded mutation itself (roughly the size of its WAL row) - see the caveat below |
| Receiver-side prepare discard records | List of transaction ids with pruning offsets | Variable; retained until the recorded partition checkpoints make pruning safe |
| Per-partition kept-snapshot flags | `bool[]?` | 0 bytes when absent; one flag per recorded WAL partition otherwise |
| Separate row-record durability flag | `bool` | 1 byte |
| Snapshot load hint (the byte size the leaf's last persisted snapshot occupied) | `long` | 8 bytes |
| Unlinked split sibling and its separator key (a completed division whose link the shard root has not yet acknowledged) | `GrainId?`, `string?` | 0 bytes when absent; ~80 bytes plus the key's UTF-8 bytes while the link is owed |
| Leaf-reclaim retirement flag and the owed reclaim successor references | `bool`, `GrainId?` | 1 byte; ~80 bytes per reference while a reclaim completion is owed |
| Projection-hash contribution version (the digest function version that produced the projection hash) | `int` | ~5 bytes |
| Orleans state envelope | - | ~100-200 bytes |

**Steady-state leaf state row size: roughly 0.6 to 1.2 KB**, dominated by the grain-identity fields (sibling, parent, and split pointers). The row does **not** scale with `MaxLeafKeys`, `MaxInternalChildren`, or live-entry count, so the leaf state row is comfortably within every supported storage provider's per-row limit (including DynamoDB at 400 KB) regardless of structural sizing.

A backlog of unresolved saga work in the leaf's replay-work ledger can grow this row past a provider limit; receiver-side discard records also occupy variable space until they can be pruned. (The version vectors hold only the leaf's own entry - a replicated write's per-origin causal frontier travels on the entry itself, in the WAL and snapshot rows - so writes from many clusters do not grow this row.) Entries are struck off as each saga resolves, or once a snapshot holds the result when one already claims past them, so the list is empty in the steady state, and `LatticeOptions.MaxDurableUnresolvedReplayWork` (default 1 024) bounds the deferred terminals it holds. It does **not** bound resident unresolved prepares: dropping one would pin the leaf's flush ceiling permanently, so past the bound a prepare is still recorded and the row is allowed to grow, with the crossing reported through the `orleans.lattice.leaf.unresolved_prepare_ledger_beyond_cap` counter instead. The row holds one prepare per batch and key: a retry replaces the one before it. A saga whose terminal never lands therefore leaves its prepare in this row indefinitely, so a leak of such sagas can grow it without limit. Persist risk: Azure Table Storage rejects oversized writes at its ~960 KB grain-state limit (see [Storage provider per-row limits](#storage-provider-per-row-limits)), bounding persisted row growth while leaving the previous row intact. A refused row does not keep a leaf from opening, but until a row is accepted again, each activation reads the log from the last stored position. Read risk: the larger SQLite limit on the default `local` profile permits growth that can exhaust memory or the read budget during activation, before grain-level repair can run. Orleans reads this ledger as part of the persistent leaf state before grain code runs; compaction, splitting and other grain-level repair cannot rescue a leaf that cannot activate. A larger storage limit is therefore not a safe read-size bound, and write amplification is not the only cost. Alert on that counter on every profile. See [`MaxDurableUnresolvedReplayWork`](configuration.md#maxdurableunresolvedreplaywork).

## Sizing surface 2 - WAL row

Every mutation appends exactly one encoded `WalRecord` to the tree's WAL - to one of its `WalPartitions` partitions, which every shard of the tree shares. Each row carries:

- The key bytes (string, 4-byte length prefix + UTF-8).
- The value bytes (`byte[]?`, 4-byte length prefix + raw bytes; 0 bytes for tombstones).
- The HLC timestamp (12 bytes).
- A tombstone flag (1 byte).
- An optional TTL expiry (`long`, 8 bytes when set).
- An optional origin cluster id (`string?`).
- An optional dependency summary (`VersionVector?`), stamped from the same frontier as the vector clock below whenever a write carries one.
- The mutation kind and the declared merge mode (omitted from the bytes for the default last-writer-wins mode). The tree id is not stored: it is stripped on encode and recovered from the row's storage context.
- An optional vector-clock frontier (`VersionVector?`), stamped on causal-plus and replicated writes.
- For a range delete, the exclusive end key and the keys it removed, in several records if they are longer than 32 KiB; for a CRDT merge-mode key, the typed delta bytes, carried instead of a full value.
- The authoring shard index and merge, backstop, category, migrated, and carried-stamp markers, plus atomic-write and cross-tree transaction metadata (transaction id, batch position, participants) on saga records.
- Orleans framing (~30-40 bytes).

The per-row total is therefore **roughly 60-100 bytes overhead + key bytes + value bytes**, plus the vector-clock frontier and dependency summary when a write carries one.

The WAL provider batches mutations and flushes them as a single storage operation. The batch is bounded by `LatticeOptions.WalMaxBatchBytes` (default 4 MiB) and `LatticeOptions.WalMaxBatchEntries` (default 100), except that a single record larger than the whole byte budget is flushed alone rather than refused. The batch is split only by those two bounds, never by a provider's per-row limit; for provider-specific row limits, see the [WAL Storage Providers catalogue](wal-storage-providers.md#provider-catalogue). On Azure Table Storage in particular, the WAL row limit is far below the ~960 KB grain-state limit the leaf state row gets: the `Orleans.Lattice.Storage.AzureTable` provider stores each entry's encoded record - after optional compression - in a single binary property, and Azure Table Storage allows 64 KiB per binary property. The provider neither splits a record across properties or rows nor checks its size, so a mutation whose stored record exceeds 64 KiB fails the WAL append with the table service's error - and because a flush's entries commit in one table transaction, so does every other append in that flush and every append in flight or queued behind it on the same WAL partition (see [`AzureTableWalStorageProvider`](wal-storage-providers.md#azuretablewalstorageprovider)). Compression, on by default, lets a compressible value go somewhat past 64 KiB; an incompressible one cannot. To refuse such values at the write surface instead, set `LatticeOptions.MaxValueSizeBytes` below that bound.

The single-mutation worst case is the real sizing constraint for value bytes: pick a WAL provider whose per-row limit comfortably exceeds the largest value any caller will write.

## Sizing surface 3 - Leaf snapshot blob

The snapshot blob is written exactly once per snapshot capture and stored as a separate `leaf-snapshot` grain state - an Orleans state name, not a storage provider name - in the same lattice storage provider as the leaf state row (a distinct grain row), persisted through the Orleans binary serializer. Current captures carry their rows as one compact binary frame (while `LeafSnapshotBinaryEncodingEnabled` is on) rather than the legacy row list, and a frame larger than `LeafSnapshotSegmentBytes` (default 4 MiB, clamped to at least 64 KiB) is split into row-aligned segments persisted in separate `leaf-snapshot-segment` grain rows - the blob row then becomes a manifest recording the segment count, the segments' total frame bytes, and a segment generation, but none of the rows. The table below describes the legacy row-list shape, which is still read. It carries:

| Field | Approximate size |
|---|---|
| Partition-0 snapshot offset (`long?`) | 8 bytes |
| Capture time in ticks (`long`) | 8 bytes |
| Byte footprint of the rows, recorded at capture (`long`) | 8 bytes |
| Per-partition covered WAL offsets (`long[]?`) | 0 bytes on a single-partition tree; 8 bytes per WAL partition otherwise |
| Legacy snapshot entry list | one key, LWW payload and merge-mode row per key the leaf holds, tombstones included |
| Orleans state envelope | ~100-200 bytes |

Each snapshot entry row carries the same per-key surface a pre-collapse leaf row would have carried, minus the version-vector slot:

| Component | Approximate size |
|---|---|
| Key | 4 bytes length prefix + UTF-8 bytes |
| Value payload | 4 bytes length prefix + raw bytes (0 for tombstones) |
| HLC | 12 bytes |
| Tombstone flag | 1 byte |
| TTL expiry | 8 bytes when set |
| Origin cluster id | 4 bytes + UTF-8 when set |
| Migrated marker | 1 byte |
| Vector-clock frontier | 0 when absent; per origin cluster, the id's UTF-8 bytes + a 12-byte HLC when set |
| Merge-mode discriminator | ~1 byte, set only for a key written under a CRDT merge mode |
| Orleans framing | ~15-25 bytes per row |

**Per-row total:** roughly 45-100 bytes overhead + key bytes + value bytes.

**Snapshot blob size formula:**

```
SnapshotBlobSize ~= 200 + Entries * (45 + avgKeySize + avgValueSize)
```

`Entries` counts every key the leaf holds - live keys plus tombstones not yet compacted. The snapshot blob is the only surface whose size scales with that entry count, and it is the surface to validate against the storage-provider per-row limit when adaptive splits are disabled or `MaxLeafKeys` is large. A snapshot capture against a leaf with 10,000 keys and 4 KB values produces a roughly 40 MB payload, which is well outside the ~960 KB Azure Table Storage and 2 MB Cosmos DB limits and inside the practical Blob Storage limit - although segmentation (below) keeps any single row it writes within `LeafSnapshotSegmentBytes`.

Two operational levers guide the snapshot blob's size, without imposing a strict worst-case bound:

- **`MaxLeafKeys`** triggers a structural split when the entry count - live keys and not-yet-compacted tombstones alike - exceeds the threshold. Writes are already durable when overflow is checked, and a write does not wait for a contended split gate, so a leaf can temporarily exceed the threshold. `MaxLeafKeys * average row size` is a planning estimate, not a hard snapshot-size limit.
- **`LatticeOptions.MaxLeafBytes`** (default 64 MiB) triggers splitting when aggregate key and value bytes exceed it; snapshot capture also attempts overflow repair. A single oversized entry cannot be split and remains intact, so this is not a hard limit on individual values or snapshot payloads.

The storage provider is not a third lever. Snapshot rows are written through the same grain storage provider as the leaf state rows and every other Lattice grain that persists grain state - the one `AddLattice` registers under `LatticeOptions.StorageProviderName` (`"lattice"`) - so the provider cannot be chosen separately for snapshots. Choose that provider with the snapshot surface in mind (see the per-provider limits below).

Independently of the payload size, a payload larger than `LeafSnapshotSegmentBytes` (default 4 MiB, clamped to at least 64 KiB) is persisted as row-aligned segments of at most that size, so the largest single row a snapshot writes is bounded by that setting - only an indivisible entry larger than it can exceed it. Setting it comfortably below a provider's per-row limit therefore keeps every snapshot row within that limit whatever `MaxLeafKeys` is. Set it on the silo-wide options: a leaf plans its own capture's segments against its tree's resolved value, but the snapshot storage it persists through is addressed by leaf identity alone and re-segments against the silo-wide value, so a per-tree override is not honoured on every path.

Setting `LeafSnapshotMargin` to `0.0` disables only the proactive WAL-tail advisory (the hard fall-off triggers continue to apply). It does not stop snapshot capture: the coverage drivers - graceful deactivation, the `LeafSnapshotMaxCoverageLagSeconds` timer, and the activation-time repair - still capture, because the WAL GC trims only prefixes a snapshot covers. `ProjectionRebuildPolicy` does not switch capture off either: it applies only when the WAL has genuinely been trimmed past a checkpoint that no snapshot covers (`SnapshotThenWal`, `FullRebuildFromWal`, or `Fail`), and under every value that activation currently fails with `LeafProjectionStaleException`. See [Projection rebuild](projection-rebuild.md) for the rebuild contract.

### Leaf snapshot cleanup

A leaf's snapshot rows are deleted with the leaf. Every path that permanently removes a leaf - tree purge, retirement of a shard by consolidation or resize, empty-leaf reclaim and orphan repair - clears the leaf's own row first and then its `leaf-snapshot` manifest and `leaf-snapshot-segment` rows. The leaf's row goes first because a leaf that still has state may still be activated and rehydrated from its snapshot, while a cleared leaf never reads it again. A snapshot capture already in flight on the leaf is allowed to land before the snapshot is deleted, and no new capture starts once the removal has begun, so a late capture cannot write a snapshot for a leaf that no longer exists. Nor can the leaf's own row come back: once it is cleared, a checkpoint advance still pending on the activation is discarded rather than flushed by the deactivation that follows, and any other write on that activation fails (issue [#4419](https://github.com/NSTA1/Orleans.Lattice/issues/4419)).

The delete is retried until it completes. The manifest first stops claiming any coverage while still recording every segment row left to delete, the segment rows go next - highest index first, so a failure leaves a contiguous run - and the manifest row goes last. If any row cannot be deleted the leaf clear fails, and the caller's existing retry finishes it: the shard root's record of leaves still owed a clear for reclaim and orphan repair, and the purge or retirement retry otherwise. The delete also finds segment rows no manifest records, such as the frames of a staged capture that never committed.

A capture that replaces a segmented snapshot records the superseded segment rows on the new manifest in the same write, then deletes them. A deletion that fails is retried by the next capture or by the leaf's clear, instead of leaving rows nothing references. Rows stranded before these fixes (issues [#4383](https://github.com/NSTA1/Orleans.Lattice/issues/4383) and [#4419](https://github.com/NSTA1/Orleans.Lattice/issues/4419)) belong to leaves that no longer exist - or to the row-only stubs such a leaf's deactivation used to write back, which carry no tree id and are referenced by nothing - and are not reached by any of these paths. Only a sweep over the storage rows themselves can find them; the repocontext host ships one for its SQLite grain store (see [Sweeping stranded snapshot storage](../lattice.api.mcp.repocontext/container.md#sweeping-stranded-snapshot-storage)).

## Storage provider per-row limits

The table below lists the per-grain state row limit for each Orleans storage provider. These limits apply to the **leaf state row**, the **internal state row**, **shard-root state**, and the **leaf snapshot blob** - the rows the lattice grain storage provider persists. They are not WAL row limits, even where the WAL provider uses the same backing store: a WAL provider lays out its own rows, and the Azure Table WAL provider stores each entry in a single binary property capped at 64 KiB (see [Sizing the WAL row for a provider](#sizing-the-wal-row-for-a-provider)).

| Storage Provider | Max state size per grain | Limiting factor |
|---|---|---|
| **Azure Table Storage** | ~960 KB | Single-entity limit is 1 MiB including all property overhead, and a single binary property is limited to 64 KiB. Orleans' Azure Table grain storage splits serialized state across up to 15 binary properties of 64 KiB each, so ~960 KB is available for the serialized state, leaving the rest of the entity for the partition key, row key, and timestamp. Budget for 900 KB usable. |
| **Azure Blob Storage** | ~190.7 TiB (block blob) | Block blob max is approximately 190.7 TiB (50,000 blocks * 4,000 MiB). In practice, serialisation and deserialisation memory pressure on `ReadStateAsync` / `WriteStateAsync` makes states above ~50-100 MB impractical. |
| **Azure Cosmos DB** | 2 MB | Maximum document size. Budget ~1.9 MB usable after Cosmos system properties (`_rid`, `_ts`, `_etag`) and the Orleans envelope. |
| **ADO.NET (SQL Server)** | ~2 GB | `VARBINARY(MAX)`. Practical limit is much lower due to memory and query performance - stay well under 10 MB. |
| **ADO.NET (PostgreSQL)** | ~1 GB | `BYTEA`. Same practical caveat. |
| **ADO.NET (MySQL)** | ~4 GB | `LONGBLOB`. Same practical caveat. |
| **Amazon DynamoDB** | 400 KB | Maximum item size. |
| **Redis** | 512 MB | Max value size. Practical limit is much lower; treat as ~5 MB for responsive single-threaded operations. |
| **Memory (dev/test only)** | Unlimited | Bounded by available RAM. Not durable. |

The leaf state row, internal state row, and shard root state row all fit comfortably within every provider at default sizing (`MaxLeafKeys = 128`, `MaxInternalChildren = 128`, structural-only growth). The constrained surfaces are the **WAL row** (per-mutation worst case) and the **snapshot blob** (per-leaf entry total, tombstones included).

## Sizing the WAL row for a provider

The WAL row's worst case is one large mutation: a single `SetAsync` with the largest value any caller will write, plus optional vector clock and dependency summary.

**Formula to check fit (WAL provider per-row limit):**

```
WalRowSize ~= 60 + keySize + valueSize + vectorClockSize + dependencySummarySize
```

| Provider | Max value bytes a single mutation can carry (rough budget) |
|---|---|
| Azure Table Storage (`Orleans.Lattice.Storage.AzureTable`) | ~64 KiB minus key bytes, vector clock, framing: each entry's encoded record, after optional compression, is stored in one binary property, which Azure Table Storage caps at 64 KiB, and the provider neither splits nor size-checks it |
| Local disk (`Orleans.Lattice.Storage.File`) | no per-record limit of its own: each record is appended to the partition's log file, and a read decodes an oversized record from pooled chunks rather than one contiguous buffer |
| Azure Blob Storage (custom provider) | the blob limit of the provider's layout |
| Cosmos DB (custom provider) | ~1.8 MB minus framing |
| ADO.NET (custom provider) | the column limit of the provider's layout (for example `VARBINARY(MAX)`) |
| DynamoDB (custom provider) | ~380 KB minus framing |
| Redis (custom provider) | the 512 MB value limit, far above what stays responsive |

The Azure Table and local-disk providers are the durable WAL providers that ship; the other rows are the budgets a custom provider on that backend would face. `LatticeOptions.WalMaxBatchBytes` (default 4 MiB) does not cap a single record on any of them: it bounds the batch a flush accumulates, and a record larger than the whole budget is flushed alone rather than refused.

If the application writes values larger than the WAL provider's per-row budget, either pick a higher-capacity WAL provider (the local-disk provider, or a custom provider on a backend such as Azure Blob or ADO.NET) or store the large value out-of-band and write only a reference to the tree.

## Sizing the snapshot blob for a provider

The planning estimate for a snapshot blob is `MaxLeafKeys * average row size`, not a strict bound during overflow. These figures size a snapshot's whole payload; the largest single row it writes is additionally bounded by `LeafSnapshotSegmentBytes` (see above), which on a provider with a per-row limit below 4 MiB is an alternative to shrinking `MaxLeafKeys`. With the default `MaxLeafKeys = 128`:

| Avg key | Avg value | `MaxLeafKeys` | Estimated snapshot blob size |
|---|---|---|---|
| 36 B | 8 B | 128 | ~12 KB |
| 50 B | 500 B | 128 | ~76 KB |
| 50 B | 2 KB | 128 | ~268 KB |
| 50 B | 4 KB | 128 | ~530 KB |
| 50 B | 16 KB | 128 | ~2.1 MB |
| 50 B | 64 KB | 128 | ~8.3 MB |

With a larger `MaxLeafKeys`:

| Avg key | Avg value | `MaxLeafKeys` | Estimated snapshot blob size |
|---|---|---|---|
| 50 B | 500 B | 512 | ~302 KB |
| 50 B | 2 KB | 512 | ~1.1 MB |
| 50 B | 500 B | 1,024 | ~603 KB |
| 50 B | 2 KB | 1,024 | ~2.1 MB |

**Sizing recommendation per provider for the snapshot blob:**

- **Azure Table Storage:** keep `MaxLeafKeys * (45 + avgKey + avgValue) < 900 KB`. With 2 KB values, that caps `MaxLeafKeys` near 440; the default 128 is safe up to ~6 KB values.
- **Azure Blob Storage:** effectively unconstrained for typical values. `MaxLeafKeys = 1,024` is comfortable for values up to ~10 KB.
- **Azure Cosmos DB:** keep the blob below ~1.8 MB. With 2 KB values, `MaxLeafKeys = 512` is safe.
- **DynamoDB:** the most constrained provider. With the default `MaxLeafKeys = 128` and 2 KB values, the blob lands at ~268 KB; reduce `MaxLeafKeys` to 64 or 32 for larger values, or lower `LeafSnapshotSegmentBytes` below the item limit (see below).
- **ADO.NET / Redis:** practical 5-10 MB ceiling is far above default workloads.

If the snapshot blob would exceed the provider's per-row limit, the simplest remedy is to lower `LeafSnapshotSegmentBytes` below that limit so each snapshot row fits, or to reduce `MaxLeafKeys`. The snapshot cannot be moved to a higher-capacity provider on its own: its `leaf-snapshot` state is stored through the same grain storage provider (`LatticeOptions.StorageProviderName`) as the leaf state rows, so a different provider means moving all of the lattice grain state to it. Setting `LeafSnapshotMargin = 0.0` is not a remedy: it disables only the WAL-tail advisory, and the coverage drivers still capture.

## Picking `MaxLeafKeys`

`MaxLeafKeys` is the registry-pinned cap on entries (live keys plus tombstones not yet compacted) per leaf. It controls:

- The **snapshot blob size** (directly proportional, see above).
- The **fan-out** of the tree (higher `MaxLeafKeys` = fewer grains, shallower tree, fewer splits).
- The **per-activation in-memory cache size** (one cache per leaf grain, rebuilt from the leaf's snapshot and the WAL on activation).

It does **not** control the leaf state row size and does **not** control the WAL row size.

**Recommended starting points:**

| Workload | Lattice storage provider | Suggested `MaxLeafKeys` | Rationale |
|---|---|---|---|
| Small values (UUIDs, flags) | any | 128 to 1,024 | Snapshot blob is small at any fan-out |
| Medium values (~500 B JSON / DTOs) | Table Storage, Cosmos DB | 128 to 512 | Snapshot blob stays under 1 MB |
| Medium values | Blob Storage, ADO.NET | 512 to 1,024 | Fan-out wins; snapshot blob easily accommodated |
| Large values (>2 KB) | Table Storage, DynamoDB | 32 to 128 | Snapshot blob cap dominates |
| Large values | Blob Storage | 256 to 1,024 | Snapshot blob stays under 10 MB |

> **Applying a new `MaxLeafKeys` / `MaxInternalChildren`:** call [`ResizeAsync`](api.md#resize-and-reshard) on the live tree (online, LWW-safe, undoable via [`UndoResizeAsync`](api.md#resize-and-reshard)), or pre-seed the pin on a new tree via [`ILatticeTreeAdmin.CreateTreeAsync`](../lattice.api.treeadmin/README.md) (the sizing is honoured only on first creation). See [Tree Sizing - Resizing an Existing Tree](tree-sizing.md#resizing-an-existing-tree). To grow or shrink the physical shard count, call [`ReshardAsync`](api.md#resize-and-reshard) (online).

## Internal node sizing

Internal-node state carries `MaxInternalChildren` child routing entry records plus per-subtree digest aggregates:

| Field | Approximate size |
|---|---|
| Ordered child routing entries | `MaxInternalChildren * (60-80 bytes GrainId + 4 bytes + separator key UTF-8 + ~10-15 bytes framing)` |
| Leaf-child discriminator | 1 byte |
| Hybrid logical clock | 12 bytes |
| Parent reference | ~80 bytes when present |
| Split metadata (lifecycle, promoted key, new sibling id and right-hand children) | ~80 bytes idle; up to `MaxInternalChildren * 90 bytes` during a split |
| Subtree projection hash | ~20 bytes when present |
| Subtree entry count and highest checkpoint offset | 16 bytes |
| Per-child digest snapshot table | per child, ~130-170 bytes plus the child's two key bounds (`GrainId` + 16-byte hash + entry, live and tombstone counts + checkpoint offset + publish sequence + subtree depth and fan-out + the child's low and high key bounds + framing) |
| Digest publication sequence | 8 bytes |
| Owning tree id | 4 bytes + UTF-8 bytes |
| Orleans state envelope | ~100-200 bytes |

**Internal state row formula:**

```
InternalStateSize ~= 200 + MaxInternalChildren * (240 + 3 * avgKeySize)
```

The `3 * avgKeySize` term is the separator plus the two key bounds each child's digest record carries. With the default `MaxInternalChildren = 128` and 50-byte keys, the internal state row is roughly 50 KB, comfortably under DynamoDB's 400 KB limit; at the default fan-out, keys would need to average around 1 KB before the row approached it. In practice, **`MaxInternalChildren` is tuned for tree depth and fan-out, not storage limits.**

> **Note on `MaintainProjectionDigest`.** `MaintainProjectionDigest = false` zeroes the per-child digest cost (the per-child digest table is left untouched and the upward publish is skipped); see [Configuration - `MaintainProjectionDigest`](configuration.md#maintainprojectiondigest).

## Default-configuration assessment

The defaults `MaxLeafKeys = 128`, `MaxInternalChildren = 128` are conservative across every supported storage provider:

| Provider | Leaf state row | Internal state row | Snapshot blob at default `MaxLeafKeys` |
|---|---|---|---|
| Azure Table Storage | safe (~1 KB) | safe (~50 KB) | safe up to ~6 KB average value |
| Azure Blob Storage | safe | safe | effectively unlimited |
| Azure Cosmos DB | safe | safe | safe up to ~14 KB average value |
| Amazon DynamoDB | safe | safe | safe up to ~2.7 KB average value |
| ADO.NET (any) | safe | safe | effectively unlimited |
| Redis | safe | safe | safe up to ~30 KB average value |
| Memory | bounded by RAM | bounded by RAM | bounded by RAM |

The defaults cover most workloads (JSON documents, serialised DTOs, small binary payloads up to a few KB).

## Calculating limits for a custom workload

To pick `MaxLeafKeys` against the snapshot blob ceiling for a given storage provider:

```
MaxLeafKeys = floor((ProviderLimit - 200) / (45 + avgKeySize + avgValueSize))
SafeMaxLeafKeys = floor(MaxLeafKeys * 0.75)
```

Where:

- `ProviderLimit` is the usable per-row limit in bytes (e.g., 921,600 for Azure Table Storage; 389,120 for DynamoDB; 1,900,000 for Cosmos DB; 10,000,000 for Blob Storage).
- `avgKeySize` is the average key length in bytes (UTF-8 encoded).
- `avgValueSize` is the average value length in bytes.
- `200` accounts for the snapshot blob's fixed overhead (offset, capture stamp, envelope).
- `45` accounts for per-row serialisation overhead.

**Example:** Azure Table Storage, 100-byte keys, 1 KB values:

```
MaxLeafKeys = floor((921,600 - 200) / (45 + 100 + 1,024)) = floor(921,400 / 1,169) = 788
SafeMaxLeafKeys = floor(788 * 0.75) = 591
```

> **Applying the result:** to change `MaxLeafKeys` / `MaxInternalChildren` on a live tree, call [`ResizeAsync`](api.md#resize-and-reshard) (online, LWW-safe, undoable via [`UndoResizeAsync`](api.md#resize-and-reshard)). To grow or shrink the physical shard count, call [`ReshardAsync`](api.md#resize-and-reshard) (online). For a brand-new tree, either call these on the empty tree (fast path - no coordinator) or pre-register the pin via [`ILatticeTreeAdmin.CreateTreeAsync`](../lattice.api.treeadmin/README.md) (the sizing is honoured only on first creation). See [Tree Sizing - Resizing an Existing Tree](tree-sizing.md#resizing-an-existing-tree) and [Online Reshard](online-reshard.md).

## Measuring retained storage at runtime

The three sizing surfaces above are *design-time* models. To read the **WAL physical occupancy and snapshot/leaf payload bytes** a tree is costing right now - not an entry-count estimate - call [`ILattice.GetStorageUsageAsync`](api.md#storage-usage). It fans out across the tree's shards and WAL partitions and returns a `TreeStorageUsageReport` with `WalRetainedBytes` (the live WAL payload), `WalPhysicalBytes` (every byte the WAL backend holds for the tree, framing and trimmed-but-not-yet-reclaimed bytes included; the retained figure when the provider reports no physical size), `SnapshotBytes`, `LeafStateBytes`, and a `TotalBytes` that sums `WalPhysicalBytes`, `SnapshotBytes` and `LeafStateBytes` - the physical WAL figure, not the retained one. It also carries the tree's `LiveKeys` total and the `WalMaxRetainedBytes` ceiling in effect for it. A cluster-wide roll-up across every registered tree is available via [`ILatticeAdmin.GetTotalStorageUsageAsync`](api.md#ilatticeadmin).

Reports are coalesced behind a short TTL cache (`LatticeOptions.StorageUsageCacheTtl`, default 10 s) so repeated dashboard scrapes stay cheap. `Partial = true` marks a report as a **lower bound** rather than an exact figure, for either of two reasons: a WAL provider that does not implement byte accounting (`IWalStorageProvider.GetRetainedByteSizeAsync` returns the `-1` "unsupported" sentinel), or a shard root / WAL partition that failed or timed out during the fan-out. A surface that did not answer contributes **nothing** - not a zero - because summing its zeroes would understate the tree while still presenting the total as complete. Consumers should render a partial figure as "n/a" rather than a misleading number. One failing surface never aborts the report, and the next sample after the surface recovers is exact again.

The fan-out is bounded at both levels so a large cluster's roll-up degrades in *latency* rather than collapsing into response-deadline failures. `MaxConcurrentStorageUsageSurfaces` (default 16) caps the shard-root and WAL-partition reads in flight for one tree; `MaxConcurrentStorageUsageTrees` (default 8) caps how many trees a cluster-wide roll-up samples at once. The two multiply, so the cluster-wide peak is 128 concurrent grain calls regardless of tree count or shard width. Concurrency bounds cap the burst but not the total work, so a cluster-wide roll-up is additionally bounded in time by `StorageUsageRollupBudget` (default 20 s): when it expires the roll-up stops dispatching and returns what it has, marking the report `Partial` rather than failing the whole call on the response deadline. See [Configuration](configuration.md#maxconcurrentstorageusagetrees).

The retained-byte read behind a WAL partition's figure is a full manifest scan on the Azure Table provider, so it carries three further bounds ([#6017](https://github.com/NSTA1/Orleans.Lattice/issues/6017)). Concurrent `ILatticeAdmin.PollWalUsageAsync` calls - one per silo's poller - share one cluster-wide poll instead of running side by side. Each silo runs at most `MaxConcurrentWalUsageScansPerSilo` (default 4) of those scans at once; a scan with no free slot within one second is refused rather than queued. And the WAL-only aggregator's fan-out runs on its own budget, the lesser of `StorageUsageRollupBudget` and two thirds of the Orleans response timeout, which cancels the scans it abandons instead of leaving them running. A WAL partition whose scan was refused or failed then reports its **last measured figure**, if that is no more than five minutes old and was measured on the same WAL - a purge and recreate, or a placement move, discards it - and the report is flagged `Stale` (with `OldestMeasuredAtUtc`) rather than `Partial`. Only past five minutes does the partition contribute nothing and flag the report `Partial`. The Explorer shows "stale" beside "partial" where it shows either. See [Configuration](configuration.md#maxconcurrentwalusagescanspersilo).

The same figures are published as observable gauges on the `orleans.lattice` meter (`storage.wal_bytes` for retained payload, `storage.wal_physical_bytes` for physical occupancy, `storage.snapshot_bytes`, `storage.leaf_state_bytes`, `storage.total_bytes`), alongside a companion `storage.usage_deep_published` 0/1 gauge that reports whether the three deep surfaces were actually measured for the tree, and surfaced on the bundled **Overview** Grafana dashboard. See [Metrics](metrics.md) for the full instrument list.

### Self-populating gauges in a multi-silo cluster

The storage gauges are driven by a per-silo background poller (`StorageUsagePollInterval`, default 15 s), so they populate automatically as soon as a silo starts - no caller has to invoke `GetStorageUsageAsync` to make a dashboard light up. On each tick the poller calls `ILatticeAdmin.PollWalUsageAsync`, which fans out to every registered tree's WAL-only aggregator. **The poll path is leaf-free**: it touches only WAL partition grains, never a leaf, internal node, snapshot storage grain, or shard-root grain, so an idle "cold" tree is never activated by polling and the activation-on-demand model the library is built around stays intact.

Each WAL-only aggregator is a single cluster-wide activation, so its publish lands on **its own host silo's** metrics sink however many silos run the poller. It is not the only publisher of the tree's storage series, though: the deep aggregator described below publishes the same WAL-bytes series on *its* host silo, and the two are placed independently, so on a multi-silo cluster more than one silo can export a series for the same tree. Aggregate each storage gauge across silos with `max by (tree)`, not `sum by (tree)`; a cluster total first takes that per-tree maximum and then sums the per-tree results (`sum(max by (tree) (...))`) - see [The `tree` dimension across aliasing](metrics.md#the-tree-dimension-across-aliasing). Running the poller on every silo is intentional and needs no leader election: redundant polls from sibling silos re-publish the same WAL sample cheaply, and if the silo that would "own" a poll dies the survivors keep the gauge fresh.

Snapshot, leaf-state, and total-bytes gauges populate on a different cadence. Each shard root maintains a running per-leaf byte-footprint total (incrementally updated by every leaf commit, with zero shard-root persistence cost), so `ILattice.GetStorageUsageAsync` reads those totals in O(1) per shard - no leaf-chain walk, no snapshot-storage activation. The gauges update whenever a caller invokes the public API. To keep them live on a dashboard without an explicit API call, set the optional `StorageUsageDeepPollInterval` (default `TimeSpan.Zero`, disabled) to a positive value - typically a small multiple of `StorageUsagePollInterval`: the poller then also calls the non-force `ILatticeAdmin.GetTotalStorageUsageAsync` on that slower cadence, which reads the same O(1) shard-root totals (activating shard roots but never leaves). For an authoritative re-anchored sample (for example after a manual storage migration), call `ILatticeAdmin.RefreshStorageUsageAsync`, which performs a deep leaf-walk and rewrites every shard's running totals; the poller never invokes that force path.

**Until one of those deep paths has run for a tree, the three deep gauges report no data at all - they are never synthesised to `0`.** This matters because the WAL-only poll path above cannot measure them, and it is the only path enabled by default: a tree whose gauges were seeded to zero by a WAL-only publish looks exactly like a tree measured and found empty. That confusion is not hypothetical. A reader consulting `/metrics` on a running deployment found `storage_leaf_state_bytes` and `storage_snapshot_bytes` flat at zero, took the zero as a measurement, and filed a root-cause diagnosis that leaf state and snapshots were never being written; 137 MB of leaf-snapshot state was on disk the whole time and the diagnosis had to be publicly retracted (issues #2692, #2693). The same reasoning already governed `Partial` reports above - a surface that did not answer contributes nothing rather than a zero - and this extends it to a surface that was never asked. Read the companion `storage.usage_deep_published` gauge to tell the three states apart: **no series at all** means the tree has not been observed on this silo, **`0`** means only the cheap WAL poll has reported so the deep surfaces are not measured, and **`1`** means a deep publish ran and any zero on those surfaces is a real zero.

Migration is handled by a staleness horizon. When a tree's aggregator moves to another silo, the old silo stops refreshing that tree's series; after the horizon (four poll intervals, sized off the slower of the WAL and deep cadences and floored at 60 s) the stale series stops being observed on the old silo, so a migration does not leave a duplicate series behind for good. It does not keep the tree off two scrape targets at once: both silos export it until the horizon passes, and so do the hosts of a tree's WAL-only and deep aggregators whenever those sit on different silos. Set `StorageUsagePollInterval` to `TimeSpan.Zero` (or a negative value) to disable the WAL poll; with `StorageUsageDeepPollInterval` also left disabled, the gauges then populate only when the public storage-usage API is called.

### Advisory byte-pressure WAL retention

WAL retention is normally bounded by consumer cursors and an optional wall-clock TTL (`LatticeOptions.WalRetention`). For a size-based safety valve, set `LatticeOptions.WalMaxRetainedBytes` - an **advisory** per-tree ceiling on the WAL's on-disk occupancy. The option name, and the repocontext container host's `LATTICE_WAL_MAX_RETAINED_BYTES` environment variable that sets it, are legacy compatibility names: neither switches the comparison to retained payload. Read `storage.wal_physical_bytes`, not `storage.wal_bytes`, to compare the magnitude with this ceiling. When set, each `ILatticeWalGc.RunOnceAsync` pass samples that occupancy - physical bytes, dead bytes not yet compacted included, or the retained payload for a provider that cannot report a physical size - before and after its safe trim:

- If the pre-trim total exceeds the ceiling, the policy schedules a byte-pressure trim and increments `orleans.lattice.storage.policy.trim_triggered` (tagged `reason=byte_pressure`). The bytes actually freed are reported on `orleans.lattice.storage.policy.bytes_reclaimed` and on the report's `RetainedBytesBefore` / `RetainedBytesAfter` fields.
- The trim **never crosses the safe frontier** (the minimum consumer cursor, overruled where available by the durable materialiser offset floor, intersected with the causal-stable frontier and held below the blocked floor). If the trim cannot bring occupancy back under the ceiling, the data is preserved, `orleans.lattice.storage.policy.over_threshold` reports `1`, and the write path is unaffected. The breach is advisory; the durability invariant wins. The flag compares occupancy with the ceiling and asserts no cause: a lagging consumer or pin holding bytes sets it, and so does a tree that reclaimed everything it was entitled to and is only waiting for compaction to return its dead bytes.

`WalBytePressureReclaimTarget` (default `0.8`) is the low-water fraction of the ceiling that disarms the policy, providing hysteresis so a tree hovering near the ceiling does not thrash: byte pressure arms when the sampled occupancy crosses the full ceiling and keeps re-triggering until a trim drives it at or below `WalBytePressureReclaimTarget * WalMaxRetainedBytes`, after which growth inside the band does not re-trigger until the ceiling is crossed again. Leaving `WalMaxRetainedBytes` at its default `null` disables the policy entirely with zero hot-path cost.

> **Production caution - set at least one absolute cap.** With every retention knob at its default (`WalRetention = null`, `WalMaxRetainedBytes = null`), the only active bound on WAL size is the consumer cursor frontier. The log shrinks as consumers catch up, but a **permanently lagging or dead consumer pins it and grows it without limit** - and `WalMaxRetainedBytes` will *not* rescue you, because it is advisory and never trims past a live cursor. Only `WalRetention` (a wall-clock floor on consumer lag) trims past a stuck consumer. Any deployment where unbounded growth is unacceptable should set `WalRetention`, and where a hard size budget matters, `WalMaxRetainedBytes` as well. See [How the retention bounds interact](wal.md#how-the-retention-bounds-interact) in the WAL reference for the full bound-by-bound breakdown.

### Verifying bounded physical WAL occupancy

For a disk-growth exit check, use a steady-state window that includes real GC
passes and enough traffic/elapsed time to observe a compaction cycle. Measure
each tree with `storage.wal_physical_bytes` (`max by (tree)` across silos), or
independent physical directory measurements. Require present, fresh samples;
missing samples are not a zero. Retained `storage.wal_bytes` falling is not
evidence that disk space was returned. Physical occupancy must not show sustained
growth across equivalent steady-state windows, but that condition alone is
necessary, not sufficient: an idle tree can be flat while retaining dead space.

Pair occupancy with `wal.compactions` deltas by trigger and
`wal.compaction.reclaimed_bytes` deltas. Advancing compactions with positive
reclamation demonstrate the sawtooth returning space. Flat compaction arms are
benign only when no shard is due for compaction; all arms flat while a shard's
actual payload dead ratio reaches `CompactionThreshold`, or its dead payload
reaches an enabled `CompactionMaximumDeadBytes`, require investigation. Evaluate
these thresholds per shard, not against the tree-wide sum. Do not treat
`physical - retained` as exact dead payload: it includes record framing, so its
ratio can overestimate the payload-only ratio the file provider tests.

Do not require `storage.policy.over_threshold == 0` as a universal exit condition.
The ceiling is advisory, and normal independently-phased shard sawteeth can
cross it when live payload exceeds half the ceiling under the default 0.5
compaction ratio. A breach announces occupancy, not a failed trim or a pin.
The policy reclaim counter alone is also insufficient: it emits only for
positive physical reclamation on trees with an advisory ceiling configured.
Size that ceiling against the working set and check compaction evidence rather
than treating lifetime reclamation or flat retained bytes as proof of recovery.
See [file WAL compaction](../lattice.storage.file/README.md) and
[metrics](metrics.md) for the accounting and instruments.

## Key trade-offs

| Direction | Effect |
|---|---|
| **Increase `MaxLeafKeys`** | Fewer grains, shallower tree, fewer splits, larger per-activation cache, **larger snapshot blob** |
| **Decrease `MaxLeafKeys`** | More grains, deeper tree, more splits, smaller per-activation cache, smaller snapshot blob |
| **Increase `MaxInternalChildren`** | Shallower tree, fewer routing hops, slightly larger internal state row |
| **Decrease `MaxInternalChildren`** | Deeper tree, more routing hops, smaller internal state row |
| **Larger individual values** | WAL row grows directly; snapshot blob grows directly; leaf state row unaffected |
| **More distinct origin clusters writing to the same leaf** | Each entry's per-origin vector-clock frontier grows in the WAL and snapshot rows; the leaf state row is unaffected, because its version vectors hold only the leaf's own entry |

## Summary

1. **The leaf state row no longer scales with `MaxLeafKeys`** - the per-key projection lives in a per-activation in-memory cache rebuilt from the leaf's snapshot and the WAL.
2. **Two surfaces have non-trivial growth: the WAL row (per-mutation) and the snapshot blob (per leaf entry, tombstones included).** The leaf state row grows only with an unresolved saga backlog.
3. **Size the WAL row against the largest single mutation any caller will write.** Pick a WAL provider whose per-row limit exceeds that worst case, and remember `LatticeOptions.WalMaxBatchBytes` (default 4 MiB) caps the batch, not the row.
4. **Size the snapshot blob against `MaxLeafKeys * average row size`.** This is the surface most workloads need to verify against the storage-provider per-row limit.
5. **Defaults (`MaxLeafKeys = 128`, `MaxInternalChildren = 128`) are safe on every supported provider** for values up to a few KB.
6. **Internal nodes rarely need tuning** for storage limits - only for tree depth versus fan-out trade-offs.
7. **Apply sizing changes online** via [`ResizeAsync`](api.md#resize-and-reshard) (fan-out) or [`ReshardAsync`](api.md#resize-and-reshard) (shard count). Both run without taking the tree offline and update the registry pin atomically.

To change sizing on an existing tree, see [Tree Sizing - Resizing an Existing Tree](tree-sizing.md#resizing-an-existing-tree).