---
agent_spec: "docs/agents/concepts.yaml"
---

# Write-Ahead Log

This document describes how Orleans.Lattice uses a **write-ahead log (WAL)** as the
sole foreground-commit durability boundary for every leaf grain mutation. The WAL
is the primary on-disk truth: in-memory projections, secondary indexes, and
replication consumers are all rebuilt from it on activation or recovery.

If you're looking for a different angle on the WAL:

- For the pluggable storage backend (in-memory, local file, or Azure Table) see
  [`wal-storage-providers.md`](wal-storage-providers.md).
- For how the in-memory projection is rebuilt from the WAL on activation see
  [`projection-rebuild.md`](projection-rebuild.md).
- For the replication-side overlay (partitioned sink, producer-side
  filters, and the `MutationCategory.Maintenance` skip) see
  [`../lattice.replication/wal.md`](../lattice.replication/wal.md).
- For the causal+ entry-schema extension (vector clock + dependency
  summary slots on `WalRecord`) see [`wal-causal-plus.md`](wal-causal-plus.md).

## What the WAL is

The WAL is an **append-only log of `LatticeMutation` envelopes**, split into WAL
partitions. Each partition owns a monotonically increasing offset space starting
at zero, and an acknowledged offset is never reused or reordered. Offsets are
dense in normal operation. A flush that fails leaves its window unacknowledged
and the partition resumes from the provider's durable tail, so that window is
either reassigned (when nothing above it landed) or left as a permanent gap
(when a later concurrent window had already committed), which readers observe
honestly - see [Append-failure semantics](#append-failure-semantics).

```text
partition 0:  [0]Set k1   [1]Set k2     [2]Delete k1   [3]Set k3      ...
partition 1:  [0]Set a    [1]DelRange   [2]Set b       [3]Set c       ...
partition 2:  [0]Set x    [1]Set y      [2]Set z       [3]Delete y    ...
```

A `LatticeMutation` carries everything a replay or replication consumer needs to
reconstruct the effect of one foreground operation: the tree id, the operation
kind (`Set` / `Delete` / `DeleteRange`, plus the `TxCommit` / `TxAbort` saga
terminals and the `Tombstone` compaction reap), the key (and optional
end-exclusive key for ranges), the LWW timestamp (an `HybridLogicalClock`), the
value bytes (or tombstone marker), the optional TTL expiry, the origin cluster
id, the vector clock, the optional transaction id, the maintenance category, the
optional delta payload and the merge mode, together with the atomic-batch
metadata (batch size, index and shard count, and the prepared flag), the merge
and backstop flags, the authoring shard index, the keys a range delete
removed, the cross-tree operation id and participants, and
whether a prepared write's stamp is its prepare's original stamp (see
[A commit applies each value at its prepare stamp](atomic-writes.md#a-commit-applies-each-value-at-its-prepare-stamp);
the field is additive, so a record written before it existed reads as not
original), and whether the stored value is migrated (see
[A later write the split imports is not dropped over the saga's value](atomic-writes.md#a-later-write-the-split-imports-is-not-dropped-over-the-sagas-value);
also additive, read as not migrated on an older record). The WAL
stores each envelope as its durable twin, `WalRecord` - the shape that is
encoded onto storage and shipped to replication peers, which also carries the
causal+ dependency summary - and a storage provider or `IMutationObserver` sees
it projected back to a `LatticeMutation`.

## Why WAL-as-sole-commit-point

Every foreground commit (set / delete / range-delete) appends exactly one WAL
record **before** the in-memory projection sees the write.
The WAL append is the moment the operation is durable; everything after that is
materialisation.

This is a deliberate trade. The wins:

- **Single durability boundary.** There is exactly one write-ahead step per
  commit. The in-memory projection has no independent durability guarantee;
  it is reconstructed from the WAL on activation.
- **Replay-driven recovery.** Activation rebuilds the in-memory projection from
  the leaf's latest durable snapshot plus a replay of the WAL past the offsets
  that snapshot covers - or of the whole readable WAL when the leaf has no
  usable snapshot. The WAL entry is the only thing a foreground commit
  must make durable before it returns; nothing else holds a second copy of the
  value that has to be kept in step with it.
- **Replication coupling.** A peer's change feed and the local commit log are
  the same byte stream. Cross-cluster replication is an additional consumer of
  the same WAL, not a parallel pipeline.

The cost:

- **Cold-activation replay cost is bounded by snapshot coverage and
  retention.** A cold activation replays the WAL past the offsets the leaf's
  latest snapshot covers, or the whole readable window when it has no
  snapshot, so the size of a replay depends on how recently the leaf captured
  a snapshot (its checkpoint persists drive those captures; see
  [`projection-rebuild.md`](projection-rebuild.md#snapshot-on-fall-off-safety-net))
  and on how much WAL is retained.
- **The WAL provider must be durable.** The default `InMemoryWalStorageProvider`
  is fine for tests and single-process samples but is not crash-safe; production
  deployments register a durable provider through its package's registration
  helper - `AddAzureTableWalStorage` from `Orleans.Lattice.Storage.AzureTable`
  or `AddFileWalStorage` from `Orleans.Lattice.Storage.File`, each of which also
  wires the cursor registry and WAL garbage collector a durable log needs. See
  [`wal-storage-providers.md`](wal-storage-providers.md#implementing-a-custom-provider)
  for what a custom provider registered through `AddWalStorage(...)` must add.

## Commit pipeline

Every leaf grain commit follows the same four-step pipeline. The order is
load-bearing - the WAL append must happen before any in-memory state mutates,
and the observer publish must happen after both, inside a commit-log scope.

```text
   build  -->  wal  -->  apply  -->  observer
   (HLC,       (append   (merge       (publish under
    entry,      the WAL   into         the commit-log
    WAL         record)   projection)  scope)
    record)
   in-mem      durable   in-mem       in-mem
```

1. **build** - Tick the local hybrid-logical clock and the version vector,
   construct the new entry's last-writer-wins value (or the tombstone), and
   build its `WalRecord`. The record captures the ambient `LatticeOriginContext`,
   `LatticeVectorClockContext` and `LatticeDeltaContext`, plus the ambient
   transaction id, maintenance category and atomic-batch stamps.

2. **wal** - Resolve the silo's commit-log writer and append the mutation.
   `AddLattice` always registers the writer, with the in-memory WAL provider as
   its baseline, so on a silo wired through `AddLattice` this step always runs;
   it is skipped only for a leaf that has no tree id yet (one created outside
   `ILattice`, for example by a test harness). Failures here propagate to the
   caller before any in-memory state has been touched. The writer fills an
   empty origin with the tree's resolved origin (the local cluster id on a
   replicated tree, an empty string on a single-cluster host), which the
   shipper and receivers rely on. The leaf row of an own write keeps a null
   origin, and a row rebuilt from the record later - by the projection, a
   replay or a snapshot's fold - turns that stamp back into null, so an own
   row has one representation however it was produced; a peer's origin is
   kept.

3. **apply** - LWW-merge the value into the in-memory entry cache. If
   the leaf's entry count crosses `MaxLeafKeys`, or its live state bytes cross
   [`MaxLeafBytes`](configuration.md#maxleafbytes), trigger a split. This step
   is the only place that mutates the per-leaf in-memory state on the
   foreground path.

4. **observer** - If any `IMutationObserver` is registered, publish the
   post-commit mutation inside an ambient commit-log context scope. The scope
   marker lets a replication-aware observer detect that the source of this
   mutation was the local commit log and short-circuit its loop-prevention
   logic so it doesn't re-append its own input back into the WAL.

The pipeline is implemented in
[the leaf point-write commit path](../../src/lattice/BPlusTree/Grains/BPlusLeafGrain.cs)
and the mirror paths for single-key and range deletes, the leaf's entry
merges (single and batched), and tombstone compaction. The `wal`, `apply` and
`observer` steps - plus `digest`, which hands the write's projection-digest
change to the parent internal node - record their elapsed wall-clock duration
to the `orleans.lattice.leaf.commit.duration` histogram tagged by `step`;
`build` is not timed separately. With the default
[`DigestCoalescingWindowMs`](configuration.md#digestcoalescingwindowms)
(5 ms) a write that changes the digest schedules, or joins, a publish the
leaf sends when the window elapses, outside the commit, so the `digest` step
includes the cross-grain publish itself only when the window is `0`. The
`orleans.lattice.leaf.write.duration` histogram times the leaf's grain-state
persists with no `kind` tag, and additionally carries
`kind`-tagged samples that time the WAL appends of merge traffic
(`kind=merge`), tombstone compaction (`kind=compact`) and the cross-migration
LWW backstop (`kind=backstop`). Ordinary set and delete commits carry no `kind`
tag; size them with the per-step commit histogram.

The leaf's merge paths (single and batched) emit one envelope
per accepted entry with `Kind = Set | Delete` and `IsMerge = true`;
tombstone compaction emits one envelope per reaped entry with
`Kind = Tombstone` and `IsMerge = true`. The `IsMerge` flag is a ship-side
metric tag - receivers apply the envelope as an ordinary write regardless of
its value.

## Durability boundary

The WAL append in step 2 is the foreground durability boundary. Three invariants
follow:

- **A successful commit implies a durable WAL append.** If `SetAsync` returns
  successfully, the mutation is in the WAL and visible to any replay. If the
  WAL append throws, the in-memory projection is untouched, and the caller sees
  the exception.
- **In-memory projection is reconstructable from the WAL and the leaf's
  snapshot.** The
  projection has no independent durability guarantee. The leaf still persists
  its grain-state row for the projection-checkpoint flush (below) and for
  tree-metadata paths (sibling pointer updates, tree-id stamping, split
  lifecycle, last-compaction-version snapshotting), but those persist
  *metadata*, not a fallback copy of the entry values. The grain-state row never
  stores committed entry values as a backup: apart from the replay ledger
  that records unresolved saga prepares and undrained deferred terminals
  verbatim (see
  [Resumable cold replay](projection-rebuild.md#resumable-cold-replay)), entry
  values live in the WAL until they reach a durable snapshot, after which the
  WAL GC may trim the snapshot-covered prefix. The ledger is empty in the
  steady state, but a backlog of sagas whose terminals never land grows it
  without limit (see
  [Tree Storage](tree-storage.md#sizing-surface-1---leaf-grain-state-row)).
- **Replication consumers see exactly the foreground commit ordering.** A peer
  replicating from this WAL partition sees the same `LatticeMutation` envelopes in the
  same order that the local projection saw them. The WAL is the linearization
  point.

## WAL grain API

Each WAL partition is owned by an internal grain keyed
`{treeId}/{partition}` where `partition` is a stable FNV-1a hash of the key
reduced modulo the tree's pinned `LatticeOptions.WalPartitions` (default `8`). The grain is internal to the core and is the single producer-side
entry point for foreground commits and the read-back source for the
replication change feed. Its operations, described by behaviour:

| Operation | Behaviour |
|---|---|
| Single append | Appends one captured `WalRecord` and returns the dense per-partition offset assigned to it. |
| Batch append | Appends a contiguous batch of captured records under a single grain hop and returns the dense per-input offsets in input order (the offset at position `i` is the one assigned to the record at position `i`). An empty batch returns an empty list and performs no provider work. The whole batch coalesces into one provider flush when under `WalMaxBatchEntries` / `WalMaxBatchBytes`; an over-budget batch cuts over across multiple flushes using the same in-flight cap as the single append. |
| Page read | Reads a contiguous page from a starting offset, clamped to the durable gap-free prefix: no offset above a lower offset whose flush is still in flight, or whose abandoned flush may still land, is returned, so a cursor-advancing reader never skips a prefix hole a write can still fill. Returns the entries and the offset to resume from. A negative starting offset or a page size below one is refused with `ArgumentOutOfRangeException`; a read at or beyond the durable prefix returns an empty page that resumes from the requested offset. |
| Filtered replay read | The leaf replay read (issue #3565). Examines at most the requested number of entries of an inclusive offset window, clamped like the page read to the durable gap-free prefix, and returns those the reader's `WalKeyFilter` does not exclude, plus the last examined entry routing-only (key and kind, no payload) when it is excluded. The resume offset therefore still moves past everything examined, and an empty page still means an empty window. The grain re-applies the rule to whatever the storage provider yields, so no excluded payload crosses the grain boundary. Validates its arguments like the page read. |
| Settled read | For an opening leaf ([#6979](https://github.com/NSTA1/Orleans.Lattice/issues/6979)), and for one that opened behind an open append until it has read past it ([#7097](https://github.com/NSTA1/Orleans.Lattice/issues/7097)). Returns the stored records at or above a starting offset, filtered like the replay read, and leaves out every record of an append that is still in flight or whose abandoned flush may still land. It can therefore return records above a lower offset that is still open, so nothing it returns may move a read position. |
| Next offset | Returns the offset the next append will use. |
| Readable head | Returns the head a reader may resume from: one past the highest offset a read would expose. Lower than the next offset while a flush is in flight, while an abandoned flush may still land, or while a trailing hole sits above every stored entry (issue #4621). |
| Trim watermark | Returns the partition's trim watermark when a reader may trust it, otherwise `null`. See [Abandoned flushes, holes and the trim watermark](#abandoned-flushes-holes-and-the-trim-watermark). |
| Trim-watermark refresh | Returns the trim watermark under the same trust rule, re-derived from storage through `IWalStorageProvider.RefreshTrimWatermarkAsync`, so a value the provider cached above the stored trim point stops hiding entries from reads (issue #6036). |
| Resume floor | Returns the lowest offset the storage provider still persists or, when it persists none, one past its highest persisted offset (zero for a partition that has never stored an entry). It is derived from persisted offsets only, never from the in-memory offset allocator, so an append whose offset is reserved but not yet stored cannot make a still-valid cursor look trimmed ([#5205](https://github.com/NSTA1/Orleans.Lattice/issues/5205)). Rises to the first still-stored offset once `IWalStorageProvider.TrimAsync` runs (driven by `ILatticeWalGc`), so it reflects the persisted footprint; the state API's change observation reads it to refuse a resume point the GC has already trimmed. |
| Entry count | **Obsolete** trim-unaware diagnostic retained for one minor version. Returns the next offset to be assigned. Use the resume floor for the trim-aware footprint. |

The grain also serves the replication shipper's bytes-shaped page read (the
same durable gap-free window, each entry carried as the payload bytes the
encoder wrote at append time, read through `IWalStorageProvider.ReadEncodedAsync`),
reports the provider's retained-payload and physical byte sizes for the WAL partition
(`-1` when the provider does not support byte accounting; the retained size is
also `-1` when its scan cannot take a slot under the silo's
[`MaxConcurrentWalUsageScansPerSilo`](configuration.md#maxconcurrentwalusagescanspersilo)
bound), and fences itself
against appends and retires its activation during a placement move (see
[Moving a partition to another account](wal-storage-providers.md#moving-a-partition-to-another-account)).

Saga terminal mutations (`MutationKind.TxCommit` / `TxAbort`) carry their
shard index in `mutation.Key` as a base-10 invariant-culture string; the
commit-log writer maps that shard index to a WAL partition by taking
`shardIndex % WalPartitions`. When the shard count exceeds the partition
count, multiple shards collapse onto the same WAL partition; receivers
dedupe by `TransactionId`, so multiple terminal appends with the same id
are idempotent on the apply side.

### Per-tree `WalPartitions` pin resolution on the hot path

`LatticeOptions.WalPartitions` is **pinned per tree** in the tree
registry at the tree's first registration and is tree-immutable thereafter, so
the writer-side routing and the activation-time materialiser can never
disagree on the partition fan-out shape. The pinned value is exposed
through the cached per-tree WAL partition lookup, a
hot-path-optimised entry point that returns an already-completed
`ValueTask<int>` on a cache hit and falls back to a one-shot
tree-registry lookup only on the first call per
tree per silo. The foreground commit-log writer uses this fast path on
every single and batched append, so the WAL commit-log writer never
serialises through the cluster-singleton registry activation on the
write path. The full resolved per-tree options lookup (used by
admin grains and the activation-time materialiser) also populates the
fast-path cache as a side effect, so any tree touched by any caller
becomes cache-warm for subsequent writer calls.

### Activation-time replay under `WalPartitions > 1`

**Formal model.**
[`ReplayPermits`](../../spec/scheduling/ReplayPermitsRefinement.md) treats replay
admission as a process-wide resource, not a new permit pool per partition.
Its ownership and banking checks do not equate a caller deadline with the
lifetime of the shared cold-replay owner; see [Recovery and rebuild](#recovery-and-rebuild).

The leaf grain's activation-time materialiser is partition-aware. When
`LatticeOptions.WalPartitions > 1` the activation hook iterates
`[0, WalPartitions)` and, for each partition, runs an independent
fall-off-log classification, slice read loop, and projection-checkpoint
advance. Per-partition state lives in an additive per-partition
checkpoint slot (`long[]?`) of the leaf's persisted row;
partition 0 is mirrored into the legacy scalar checkpoint slot for
downgrade safety. The per-leaf
saga pending-tx clamp is also partition-scoped: each prepared mutation
records the `(transactionId, partition)` pair it arrived under, and the
projection-checkpoint advance for partition `P` is clamped behind
`(min unresolved prepare offset for P) - 1` so cross-partition offsets
are never compared. A prepare already recorded verbatim in the leaf's
durable replay ledger no longer clamps, because a resumed replay rebuilds
it from the ledger (see
[Resumable cold replay](projection-rebuild.md#resumable-cold-replay)).

Each leaf reports one cursor per partition to the WAL cursor registry
under consumer ids of the form
`_lattice_materialiser_{treeId}_{leafGrainId}_{partition}`, so the
WAL GC trims each partition independently against its own
slowest consumer. With `WalPartitions = 1` the unsuffixed
`_lattice_materialiser_{treeId}_{leafGrainId}` shape is preserved, so a
tree pinned to a single partition stays wire-compatible with its existing
cursor registrations.

### Surviving a full restart

The WAL GC trims each partition through the minimum cursor across the
consumers currently registered in the WAL cursor registry. The default
registry is process-local and is wiped when a silo restarts, so on a
cold start a forward consumer that persists its own cursor (the
replication shipper re-reports its durably-advanced cursor eagerly on
activation) could momentarily be the only registered consumer for a
tree, while a dormant leaf - which re-registers its pin only lazily, on
its next activation and checkpoint flush - is absent. Without a
backstop the GC would compute its trim floor over the forward consumer
alone and trim the WAL past the leaf's durable checkpoint, discarding
the committed-but-not-yet-checkpointed tail the leaf still needs to
replay.

In-memory cursor reporting is always on (the lightweight
in-memory leaf cursor reporter wired by `AddLattice`), but the durable
backstop below is the opt-in layer: it engages only when the host adds
the durable-pin-aware reporter through `AddWalCursorRegistry` (directly,
or transitively via durable WAL storage / views / replication). To close
that window each leaf then also mirrors its checkpoint frontier
into a sharded cluster-wide durable pin store (`WalMaterialiserPinShards`
grain activations per tree, each persisted through the configured grain
storage; the GC reads every shard under the current count plus the legacy
unsuffixed key, so raising the shard count loses no trim floor - lowering
it is covered under
[`WalMaterialiserPinShards`](configuration.md#walmaterialiserpinshards)). The
mirror is fire-and-forget and coalesced off the checkpoint path - a
debounce keeps a busy every-write-checkpoint leaf from issuing a durable
write per write - and because a too-low durable pin only ever retains
*more* WAL, a coalesced or slightly stale pin is always safe. On each
pass the GC consults the durable pins and lowers its HLC trim floor for any
materialiser consumer that is **missing** from the in-memory registry
(a consumer that is present has a fresher in-memory cursor already
folded into that floor, except in a partition where its pin says that it holds
nothing durable, see [below](#an-open-leaf-with-unsaved-writes); one
registered only with a `Zero` block-pin-only cursor contributed nothing
to it, so it is treated as missing). The checkpoint offsets the pins
record are used for every leaf, present or not: they form the durable
materialiser offset floor, which stops each trim scan and can overrule
the in-memory cursor (see [Predicate](#predicate)). A leaf seeds a
durable `Zero` "block" pin when it is created - before its data becomes
reachable in the WAL - and that pin holds the WAL head for the leaf until it
produces its first checkpoint; the TTL ceiling (`LatticeOptions.WalRetention`) still bounds
growth in that state. Because durable WAL storage is the deployment
shape most exposed to this hazard, `AddAzureTableWalStorage` and
`AddFileWalStorage` automatically wire the cursor registry and WAL GC
seams (both idempotent) so durable storage never ships without the
durable floor.

#### An open leaf with unsaved writes

A leaf reports its clock before it saves the snapshot that holds its latest writes.
If it held nothing in a partition until then, its pin there has a frontier and the
offset `-1`, and the records of its first writes in that partition are their only
durable copy until the save succeeds. The GC therefore trims the partition no further
than that frontier, however far the leaf's in-memory cursor is (issue #7051). The
frontier is below the stamp of every write that was still under way when the leaf
published it, because the leaf does not hold that write's row yet. It is also no higher
than the clock in the leaf's stored row (issue #7059): a write whose append failed has
moved the leaf's clock, and nothing stored would tell the leaf after a crash. A leaf
that still holds nothing there moves its frontier on with every report that follows a
write of its row, so it does not keep the log. While the snapshot saves of a leaf that
does hold something fail, the partition's log grows.

#### The clock of a leaf that opens again

Every new write needs a stamp above everything the leaf had confirmed. Otherwise it
loses against an older value, or lies below the leaf's own pin. A leaf therefore opens
with the highest of three clocks: the one in its stored row, the one its snapshot names,
and the newest one among the records it reads from the log (issue #7060). This holds
when the silo's clock is behind, and when the leaf has taken over a value from another
region whose clock is ahead. A snapshot that v10.6.0 saved names no clock. The leaf then
reads the stamps of its rows instead, until its next snapshot is saved.

Two cold-path **retention barriers** turn the durable pin from a
best-effort mirror into an authoritative trim floor, so a write-once
leaf that goes dormant can never have the shared WAL trimmed past its
checkpoint (the "fall off the log" wedge). Neither adds a synchronous
durable write to the steady-state checkpoint path:

- **First real frontier.** The first time a leaf crosses from its `Zero`
  block pin to a real checkpoint frontier it *awaits* a batched report to
  the pin store (once per activation) instead of the fire-and-forget mirror,
  so the floor leaves `Zero` promptly rather than after a debounce window.
  The pin store merges the report at once but coalesces its own durable
  write, so a crash before that write lands leaves the durable pin at its
  last persisted value - at worst the block pin seeded at the leaf's birth -
  which only retains more WAL. Every subsequent advance uses the debounced
  fire-and-forget mirror.
- **Graceful deactivation.** On deactivation, after its final checkpoint
  flush (which publishes the pin it persists) and a snapshot capture for any
  checkpointed partition no snapshot covers yet, the leaf *awaits* the same
  batched pin-store report of its current frontier. It skips that pin-store call, counting
  the skip on `orleans.lattice.leaf.deactivation.barrier.elided`, only when
  a pin this same deactivation already had acknowledged covers every
  partition. So a
  leaf can never go dormant on a clean shutdown (and then have the WAL
  trimmed past its checkpoint across a restart) without leaving a correct
  durable floor behind.

Both writes go through the pin store's monotonic-max merge, so they are
idempotent and never roll a pin backwards, and both swallow transient
failures so neither deactivation nor the checkpoint path is ever blocked.
A write that faults is not recorded as written, so the next report for
those pins retries it rather than being coalesced away.

## Origin cluster id stamping

Every WAL record carries `OriginClusterId` so multi-site receivers can
attribute the origin and break replication cycles. The stamp comes from
two sources, applied in priority order when the silo's commit-log
writer routes the record to its WAL partition:

1. **`mutation.OriginClusterId` wins when present.** A remote replay path
   stamps the upstream cluster id onto the mutation before it reaches the
   WAL writer; the writer preserves that value verbatim.
2. **Fallback to the resolver-supplied local cluster id.** When the
   mutation arrives with no `OriginClusterId` (null or empty) - the foreground commit
   path on a host where the replication observer has not yet stamped - the
   writer asks `ILatticeOriginClusterIdResolver.Resolve(treeId)` for the
   local id.

`ILatticeOriginClusterIdResolver` is a public seam in the `Orleans.Lattice`
namespace. The core ships a
default resolver that returns `string.Empty`, so a
single-cluster host gets an empty stamp and downstream consumers ignore
it. Hosts that register `Orleans.Lattice.Replication` get a
configured resolver swapped in via the same
remove-then-`TryAdd` pattern that the replication package uses for
`ILatticeMergeModeResolver`. The configured resolver reads
`LatticeReplicationOptions.ClusterId` and caches the per-tree result with
`IOptionsMonitor<T>.OnChange` invalidation, so the commit-time hot path is
a single dictionary lookup. The writer asks for the id of the logical tree,
so a physical copy the tree has been moved onto (by a resize, a restore, a
bootstrap hold or a schema remediation or migration) stamps its writes with the logical tree's per-tree
`ClusterId`, the id the tree's shipper selects on.

The same resolver is consulted on the read-back path
(the WAL partition page read) so the change feed projects the same origin
the producer recorded - required for the replication-side loop-prevention
filter that drops batches whose `OriginClusterId` matches the local
cluster.

A user who needs to source the local cluster id from somewhere other
than `LatticeReplicationOptions` (e.g. a control plane, environment
variable, or per-tree feature flag) registers a custom
`ILatticeOriginClusterIdResolver` before calling `AddLattice` /
`AddLatticeReplication`; the package registrations use `TryAddSingleton`
and the swap loop only removes the *default* registration, so a
user-supplied resolver is preserved.

## Turn-safe batching protocol

The WAL grain's append path implements a turn-safe batching protocol:
the exclusive-turn single append and the interleaving batch append that
every single-entry append takes by default (`WalBatchedSingleEntryAppends`,
see [Batched leaf write path](#batched-leaf-write-path)) run the same
cutover protocol. Each call accumulates into an in-memory pending batch held
on the grain instance; up to `WalMaxPendingBatches` flushes can be in
motion against `IWalStorageProvider.AppendEncodedBatchAsync` simultaneously,
each independently completing per-caller `TaskCompletionSource<long>`
instances when the provider acknowledges durability. Offset assignment is
serialised under the WAL partition's internal state gate, so each in-flight flush
owns a strictly-increasing, non-overlapping offset window by construction
even while batch appends interleave.

```text
append(entry)
    |  encodes the record once into a pooled buffer
    |  while adding it would overflow the pending batch:
    |      in-flight flushes <  cap -> start a flush of the pending batch
    |      in-flight flushes >= cap -> await the oldest in-flight flush
    |  assigns offset = next offset, then advances the counter
    |  appends the encoded entry to the pending batch and parks an ack
    |  in-flight flushes < cap -> start a flush
    v
returns the ack          <-- completes once the provider acks the batch
```

The batching limits and flush bounds:

| Option | Default | Trigger |
|---|---|---|
| `WalMaxBatchEntries` | `100` | Adding the new entry would push the pending count above the cap; the current batch is flushed first, then the new entry starts the next batch. |
| `WalMaxBatchBytes` | `4 MB` | Adding the new entry's exact serialised size would exceed the byte budget; same cutover. The grain encodes every captured `WalRecord` once through the registered `IWalRecordEncoder` (default: `OrleansBinaryWalRecordEncoder`, the canonical Orleans-binary codec) into a pooled buffer; the encoded length feeds the byte budget, and the same bytes are handed to the provider's `AppendEncodedBatchAsync` on flush without a second encode. The budget is an exact ceiling for any batch of more than one entry (a single entry larger than the whole budget is flushed alone rather than refused), suitable for sizing against backends with hard transactional limits (e.g. the Azure Table Storage 4 MB batch cap). It bounds the batch, not each entry: on the Azure Table provider the Table service also limits each entry's stored payload to 64 KiB (see [WAL storage providers](wal-storage-providers.md#azuretablewalstorageprovider)). |
| `WalMaxPendingBatches` | `16` | Maximum number of in-flight + just-started flushes the grain holds against the provider concurrently. The pre-6.1.0 default was `1`, which reproduced the original single-in-flight protocol bit-for-bit; the v6.1.0-v6.2.x default of `8` raised pipeline depth so writer-side bursts coalesced against higher-latency durable providers (e.g. Azure Tables). The post-v6.2 default of `16` was measured on Standard_D4as_v5 + Azure Tables Standard at 4,000 keys/s offered load to give a +57% increase in steady-state silo throughput at the 4k:5 rung with no reliability regression; see [WAL tuning](wal-tuning.md) for the storage-account-throughput envelope above which the dual-knob fan-out collapses to `429` throttling. The cap is the only synchronisation point new appends see, so cap values above the steady-state burst depth do not buy further throughput. Set explicitly to `1` to opt back into the legacy strict-serial-per-partition shape. |
| `WalFlushTimeout` | `15 s` | Upper bound on how long a single flush may take before the grain abandons the wait, faults the flush, resynchronises the dense-offset tail from the provider, and drains the chain so callers retry. Set to `Timeout.InfiniteTimeSpan` to restore the historical unbounded await. See [Flush deadline](#flush-deadline). |
| `WalFlushPreflightTimeout` | `5 s` | Upper bound on a flush's preflight - the setup and initial scheduler yield before the provider call is issued - so a flush whose continuation never resumes faults as a `TimeoutException` and its slot drains. See [Flush deadline](#flush-deadline). |
| `WalAppendCoalescingInFlightThreshold` | `4` | How many flushes that are not full may be in flight at once. Below that, they start at least one eighth of a storage call apart, so slices that arrive together share a flush; at it, an append joins the pending batch, which leaves when a flush in flight settles. A partition with nothing in flight flushes at once, and full batches still pipeline; `0` gathers nothing. See [configuration](configuration.md#walappendcoalescinginflightthreshold) and [WAL tuning](wal-tuning.md). |

Cutovers below the in-flight cap start a fresh flush immediately;
cutovers at the cap await the oldest in-flight flush before starting
another, which provides natural back-pressure under sustained burst
load.

### Flush deadline

The number of in-flight flushes is bounded by `WalMaxPendingBatches`; the
cap is the only synchronisation point new appends see. If one flush never settles,
its slot never leaves the in-flight chain, the chain saturates at the
cap, and every subsequent append back-pressures behind a flush that can
never complete - a steady-state stall with no fault and no activation
recycle. A provider call can fail to settle for reasons outside the
grain's control: a partition left half-activated by a placement/reshard
race, an SDK retry loop that never gives up, or a backend that simply
stops responding.

`WalFlushTimeout` (default 15 s) bounds the flush so that hang becomes a
recoverable `TimeoutException` routed through the normal
[append-failure path](#append-failure-semantics): the tail is
resynchronised from the provider and the chain drains, so callers that
retry observe a healthy grain.

The bound is enforced in two places, deliberately:

1. The deadline's cancellation token is passed to the provider call, so a
   co-operative provider stops its own work promptly when the deadline
   trips.
2. The grain **also** bounds its own `await` on the provider task with
   `Task.WaitAsync(deadline)`. A provider whose hang does not observe the
   token - a non-cancellable SDK wait, a retry loop that swallows
   cancellation, or a genuinely wedged half-activated partition - would
   otherwise leave the grain awaiting forever even though the deadline has
   fired. Bounding the grain's own wait abandons the un-cancellable
   provider task (its slot is removed and its eventual completion is
   harmlessly unobserved) so the chain drains regardless of whether the
   provider honours cancellation.

Bounding only the *call* (passing the token) is not sufficient on its own;
bounding the *wait* is what makes the deadline wedge-proof against
uncooperative providers.

`WalFlushTimeout` arms only once the provider call is issued. The flush's
preflight - the setup and initial scheduler yield that precede the call - has
its own bound, `WalFlushPreflightTimeout` (default 5 s): a flush whose
post-yield continuation never resumes (an activation parked by a reshard or
membership change, a scheduler hogged by non-cooperative work, or a teardown
mid-flush) faults as a `TimeoutException` through the same failure path, so its
slot drains instead of saturating the chain, and the
`orleans.lattice.wal.flush.preflight.timeouts` counter attributes each trip to
the `(tree, shard)`.

### Abandoned flushes, holes and the trim watermark

A flush abandoned at its deadline is still in motion and may land later (issue
#4621). Until its provider call settles, nothing at or above its window is
exposed to a reader - by a page read, a shipping read, or the readable head
that readers resume from - so a late landing is never
below a reader's position. The record of such windows is process-wide, keyed by
provider and shard, so a reactivation of the shard in the same process is held
too, and a WAL move's quiesce does not report the shard's tail stable while any
window in it is unsettled (issue #4699). Exposure is also never past the highest offset the shard knows is stored,
plus one: a recovering allocator resumes there, so a trailing hole stays
unexposed until something lands above it, and a reissued offset can never land
below a reader. The post-failure resync normally rewinds the allocator to that
point itself; the bound matters when the resync fails and the activation keeps
serving reads until it is deactivated. Once the call settles, its window is final: the entries landed,
and are read in order, or the slot is a permanent hole, because the allocator is
already past it. Offsets are therefore not dense.

A provider call that *fails* before the deadline is not proof that nothing
landed either (issue #6116): a request the storage client abandoned on a
per-attempt network timeout, or one answered by a transient fault, can still
commit on the service afterwards. A provider can mark such a fault as an
unknown outcome, with a settle signal of its own, and the shard then fences the
window exactly like a flush abandoned at its deadline. The Azure Table provider
does this for a phase-1 fault after any attempt that may still commit; its
signal completes once the batch's first entry row is present, or 60 seconds
after the fault with the row absent, and the batch's rows, which have no
manifest row, are reclaimed at the next reconciliation.

A hole directly above a trim point looks exactly like a trim to a reader that
judges by the lowest stored offset. Every provider therefore keeps a **trim
watermark** (`IWalStorageProvider.GetTrimWatermarkAsync`): the highest offset any
trim has trimmed through, persisted before the trim deletes anything, never
returned by a read. An offset at or below it was trimmed; a missing offset above
it is a hole. The in-memory provider raises it under the same lock as the delete,
the file provider records it as its trim marker, and the Azure Table provider in a
per-shard row of the manifest partition. The tail every reader judges fall-off
by - the leaf's prefix-loss check, the WAL subscriber, the fall-off detector, and
the replication shipper's forced-gap check - is one past the watermark.

A reader trusts the watermark only when every silo in the cluster manifest hosts
the build that maintains it: a silo that predates it trims without moving it, and
its trims would read as holes. Until then, and for a third-party provider that
keeps no watermark, readers treat every jump in offsets as a trim, which can
trigger a needless rebuild or re-seed during a rolling upgrade but never skips a
trim.

Every leaf that reads the log asks for the watermark at every partition, and the
Azure Table provider needs three requests to answer. The partition therefore keeps
the last answer in memory ([#7058](https://github.com/NSTA1/Orleans.Lattice/issues/7058)).
The log trimmer announces each trim to the partition before it makes it. From then
on the partition asks storage again, until storage has answered with that trim. The
answer is kept only once every silo runs a release later than v10.6.0, because
v10.5.0 and earlier trim without an announcement.

A watermark is only ever inferred from what was committed. Up to 10.2.0 the Azure
Table provider inferred an empty shard's watermark from its highest offset, which
counts batches accepted but not yet committed; a probe during a shard's first
batch, or its first after a full trim, cached that batch as trimmed and every
later read on the silo skipped it: a view stalled on it, and once a later entry
landed the shipper, the views and leaf replay could read past the skipped range
and lose it (issue #6036). The provider now
infers from the committed tail, and `IWalStorageProvider.RefreshTrimWatermarkAsync` re-derives the
watermark from storage, replacing a cached value. Two backstops use it:

- A dense reader that sees a jump which is not a trim - the WAL subscriber and
  the replication shipper - refreshes the partition's watermark and re-reads once
  from the same position. What reappears is surfaced or shipped, and only what is
  still missing, a genuine hole, is read past. Both outcomes are metered
  (`orleans.lattice.wal.subscriber.holes_skipped` and
  `orleans.lattice.replication.ship.holes_skipped`, tagged `outcome` =
  `recovered` or `hole`) and logged at Warning.
- The WAL subscriber meters a partition that keeps reading empty while its
  readable head says entries are waiting
  (`orleans.lattice.wal.subscriber.empty_backlog_reads`) and, once that has lasted
  30 seconds across at least three drains, logs at Warning and refreshes the
  watermark. The 30 seconds sit above twice the Azure Table provider's default
  12-second phase-2 commit timeout; with a longer configured timeout the backstop
  can refresh during legitimate lag, which is harmless because a refresh only
  re-reads the stored watermark.

Leaf replay has no such backstop. Its filtered reads skip excluded entries by
design, so a range a stale watermark clamped away is indistinguishable from
entries the filter dropped, and detecting it would cost a storage read per replay
slice on the cold-restart path. Leaf replay therefore relies on the provider's
watermark being exact. See
[Hidden committed entries](../lattice.storage.azuretable/architecture.md#hidden-committed-entries-issue-6036)
for the releases affected and the remediation after upgrading.

### Batched leaf write path

Bulk-write entry points on the leaf collapse their per-key WAL grain
hops into a single batched dispatch through
the batched commit-log append, which the default
WAL commit-log writer implementation groups by WAL partition and forwards
to the WAL partition batch append. The leaf entry points that flow
through this path are:

| Entry point | Caller |
|---|---|
| the leaf batch-write path | Foreground `ILattice.SetManyAsync` / `TypedLatticeExtensions.SetManyAsync`. |
| The leaf's conditional batch write | Foreground `ILattice.SetManyWherePredicateAsync`, and the predicate overloads of `TypedLatticeExtensions.SetManyAsync` that call it. |
| The leaf's batched CRDT delta apply | Foreground `ILattice.ApplyCrdtDeltaManyAsync`, and helpers built on it such as `CrdtLatticeExtensions.EnableManyAsync`. |
| the leaf entry merge path | Leaf split completion (the right half moving into the new sibling), and the bulk-load topology assembly behind `ILattice.BulkLoadAsync` and `ILattice.BulkAppendChunkAsync`, and the raw shard bulk load that tree snapshots and backup restore use. |
| the leaf batch merge path | Every shard-level merge: replication apply, snapshot copy and restore, backup restore, tree merge, and cross-shard migration on shard split, online reshard and shard consolidation (including writes shadow-forwarded during a split). |

For an N-key batch routed to a single WAL partition the grain-hop count
drops from O(N) to one. Multi-partition batches fan out one
batch append per touched partition and the writer reassembles
the dense per-input offsets in input order. The whole batch coalesces
into a single provider flush when it fits inside the
`WalMaxBatchEntries` / `WalMaxBatchBytes` window; larger batches cut
over across multiple flushes using the same in-flight cap as
single-entry append. A partition group of exactly one entry still
takes the WAL grain's interleaving batch append rather than its
exclusive-turn single append (`WalBatchedSingleEntryAppends`, default
`true`), so a wide fan-out of one-entry slices does not serialise on the
partition. The same option routes every point append - the leaf's point
sets and deletes and their conditional forms, CRDT merge apply,
pending-transaction staging and inline saga terminal records - through the
batch append as a one-entry batch, so `WalMaxPendingBatches` pipelining and
`WalAppendCoalescingInFlightThreshold` coalescing engage for them too
instead of each point append holding the partition for a whole provider
round trip. Setting it to `false` restores the exclusive-turn dispatch for
both shapes.

The writer caps each silo's in-flight batch appends to one partition at
`WalMaxPendingBatches`. A wide fan-out sends one such append per leaf per
partition, each carrying only that leaf's share - two to four entries once a
batch spreads over enough leaves - so every slot can be held by a small
append while the partition has pipeline to spare. A batch append that finds
every slot in use therefore boards the partition's next waiting append
instead of waiting for a slot of its own (`WalMergeConcurrentDispatches`,
default `true`). Once that append is admitted, everything aboard leaves in
one `IWalShardGrain.AppendMergedAsync` call - an append slow to arrive leaves
in the next - and the partition appends each
part exactly as the separate call it replaces, under the part's own fence
stamp and with its own result or failure. A shared slot carries one call at
a time, so the cap still bounds the calls in flight; what changes is how
many entries each call brings the partition to flush. See
[`WalMergeConcurrentDispatches`](configuration.md#walmergeconcurrentdispatches).

The `orleans.lattice.leaf.write.duration` histogram records one sample per batched
dispatch on the merge channel (`kind=merge`) rather than one sample per
entry, so percentile reads of the merge channel are not biased by batch
size.

### Activation recovery

On activation the WAL grain calls `IWalStorageProvider.ReconcileAsync`,
then `IWalStorageProvider.GetHighestOffsetAsync`, and resumes assigning
offsets at `highest + 1` - or, when a flush this silo abandoned is still in
motion, past the end of that flush's window, so a reissued offset can never
collide with a late landing (issue #5799; the post-failure resync below
applies the same rule). The persisted log is the single source of truth for the
next-offset counter - the grain's only grain state is its `wal-floor` row,
which holds the [clock floor](#clock-floor-replicated-trees) and the
partition's incarnation, not an offset.

### Deactivation drain

On deactivation the grain awaits every in-flight flush in chronological order
and then triggers (and awaits) a final flush of any remaining pending
entries, so a graceful deactivation never leaves a caller observing a
hung TCS regardless of the configured `WalMaxPendingBatches`.

The drain is bounded by `WalDrainBudget` (default 75 seconds = `5 *
WalFlushTimeout`). At drain entry the per-activation drain
`CancellationTokenSource` is signalled - every in-flight flush has
already linked its per-flush deadline into this source at construction
time, so a co-operative provider's `AppendEncodedBatchAsync` cancellation
token cancels in one shot and the flush surfaces a `TimeoutException`
routed through the normal failure handler. The chain is then awaited
to settle naturally for up to the budget; any slot that has not
unlinked when the budget expires is force-faulted with a typed
`TimeoutException` faulted onto every parked ack TCS so callers are
released rather than parking through the rest of host shutdown. The
`orleans.lattice.wal.shard.drain.budget.expirations` counter and
`orleans.lattice.wal.shard.drain.budget.force_faulted_slots` histogram
(both tagged `tree` and `shard`, where `shard` carries the WAL partition index) attribute every budget-driven
force-fault per partition.

This bound defends against the saturating-storage-account wedge: when
the provider call's await is parked behind an SDK retry loop in
pre-attempt back-off, the per-flush `WalFlushTimeout` may not fire
promptly (the SDK observes cancellation only between attempts, not
during back-off), so without the drain budget a chain with N in-flight
slots could hold the deactivation indefinitely. With the budget the
chain settles within bounded time of the SIGTERM regardless of whether
the underlying provider is healthy. Set `WalDrainBudget` to
`InfiniteTimeSpan` to disable the ceiling and restore the historical
unbounded-drain behaviour.

### Writer-side drain at host shutdown

The shard-grain deactivation drain above bounds the **shard-side**
shutdown surface: it releases callers parked inside
the WAL partition flush waiting on a provider call. A symmetric
**writer-side** drain surface exists for callers parked one layer up,
inside the writer partition admission wait waiting
on the per-(tree, partition) admission semaphore.

The library handles this automatically: the WAL commit-log writer exposes
a per-silo drain entry that the host's `StopAsync` lifecycle stage
invokes via a registered `IHostedService`. The drain signals every
caller parked on that admission wait on the owning silo's writer; each
parked caller surfaces a typed `LatticeShuttingDownException` (a
sealed `InvalidOperationException` subclass whose message names
`WalDrainBudget` for grep-attribution and whose `InnerException`
preserves the legacy `TimeoutException(WalDrainBudget)` shape so
existing diagnostic tooling continues to work), and a counter
sample lands on `orleans.lattice.wal.writer.append.drain.releases`
tagged with `(tree, partition)`. Post-drain single and batched
appends on the draining silo fail fast with the
same `LatticeShuttingDownException` rather than blocking on a
drained admission gate. See
[API Reference - Shutdown back-pressure](api.md#shutdown-back-pressure---latticeshuttingdownexception)
for the caller contract.

The drain is **per-silo, local-only**. Each silo process in a
multi-silo cluster has its own WAL commit-log writer singleton with
its own drain state; a drain on silo A does not touch silo B's
admission semaphore and does not interrupt any in-flight
WAL partition seam activation that silo B is dispatching to. Rolling
restarts settle cleanly because each silo drains its own writer
independently when its turn arrives. The writer-side drain
complements the shard-side `WalDrainBudget` force-fault path:
together they bound the silo shutdown end-to-end so a saturated
silo terminates inside its bounded deactivation drain instead of
needing `SIGKILL` (the wedge phenotype documented in
`benchmark/azure-throughput/throughput.md` section 32.6).

### Append-failure semantics

A flush failure is fail-fast for every affected caller:

1. A *sticky-failure* latch is set the moment any flush in the chain
   throws. New appends (and the cutover loop's in-progress
   waiters) short-circuit with that exception until the post-failure
   resync clears the latch, so a fault that already faulted later
   windows is never masked by a fresh successful append. The fault that
   sets the latch is logged once, at Warning, with the failed window,
   whether its outcome is unknown and the shard's abandoned windows still
   in motion; the appends it refuses while latched are not.
2. Every TCS in the failed window is faulted with the underlying storage
   exception.
3. Every TCS in *every later in-flight window* is faulted with the same
   exception. Their provider calls may still be in motion - the chain
   waits for them to settle - but their result-setting is short-circuited
   so they never produce a success that contradicts the failure latch.
4. Every TCS in the *currently-accumulating* pending batch is faulted -
   those entries had been assigned offsets above the failed window, so
   their offsets are logically orphaned.
5. Once the chain drains, the grain calls
   `IWalStorageProvider.ReconcileAsync` and then re-reads
   `IWalStorageProvider.GetHighestOffsetAsync` to recover the provider's
   real tail. Concurrent later flushes may have already committed
   against now-orphaned offset windows; the resync restores the dense-
   offset invariant against the provider rather than against the failed
   window's start. The sticky-failure latch is then cleared and new
   appends resume.
6. If the resync itself fails (or exceeds `WalFlushTimeout`), the latch
   stays set and the grain requests its own deactivation, so the next
   activation re-runs the activation-time reconcile instead of the shard
   refusing every append until the silo restarts.

The faults of steps 2-4 are delivered only after the resync of step 5
has run, so a caller that retries immediately observes a resynchronised
grain.

This contract makes WAL-append failures observable inline at the
originating writer rather than being silently coalesced into a later
batch.

> **Contributor note - synchronously-completing providers.** The flush body
> starts by yielding to the scheduler, so the task it returns is observably
> incomplete by the time the flush is stored on its in-flight slot.
> Without that yield, an `IWalStorageProvider` whose `AppendEncodedBatchAsync`
> returns a synchronously-completed task (the in-memory provider's does,
> through the default implementation that delegates to its synchronous
> `AppendBatchAsync`) would run the entire flush body inline before the slot
> is fully initialised, including the slot's removal from the in-flight chain
> on exit - and the chain invariant ("every in-flight slot carries a task that
> completes when its provider call settles") would be violated. Any
> future refactor of the flush loop must preserve this yield, which
> `WalFlushPreflightTimeout` bounds.

## Recovery and rebuild

**Formal model.**
[`ReplayPermits`](../../spec/scheduling/ReplayPermitsRefinement.md) checks permit
conservation, observed admission decisions, memory withholding and retained replay
prefixes. Admission observes depth before incrementing the waiter count; this is
not a hard queue-cardinality cap. Draining fan-out may exceed that observed bound,
while fresh excessive mean wait can refuse even below it.
`StarvationDriveBudget` bounds a starvation-drive owner's residency under runtime opportunities,
not elapsed time or a cold-replay owner's lifetime: caller deadlines do not cancel
shared cold replay. Cold ownership ends on completion or actual activation-lifetime
cancellation, with continuation, prefix-banking and teardown completion
premises; a permanently hung uncancelled owner has no residency guarantee.


**Records above an open append.** The log acknowledges each flush on its own, but a
reader is shown only the offsets below the oldest flush that is still in flight or that
was abandoned and may still land. A leaf that restarts behind a slow append may own
acknowledged records above it. After reading a partition to its readable head, an opening
leaf therefore also reads the settled records above that head, through the same filters,
before it answers. It waits for nothing, so an append whose outcome never becomes known
cannot keep a leaf shut. Its checkpoint, its trim pin and the position a division hands on
all stay below the open append, because that append can still land there; the leaf reads the
same records again later, as it does its own live writes. If the open append may hold a
record of this leaf, the coverage-lag timer reads it once it has landed. A partition counts
as never written only when its *next* offset is 0: a readable head of 0 can hide records
behind a first append that is still open. Up to and including v10.6.0 a leaf opened at the readable head,
so it could miss its own acknowledged writes and deletes while an earlier append was slow.
During a rolling upgrade a leaf does so still when its log partition runs on an older silo
([#6979](https://github.com/NSTA1/Orleans.Lattice/issues/6979)).

The open append can be the end of an atomic batch that changed a counter, set or map, and a later
batch may have replaced the same key with a plain value. The leaf cannot tell yet which of the two
ended last, so a read can show the older batch's change on top of that value. If the open append is
the end of the plain value instead, a read can miss a change that ended after it. Once the leaf has
read the append, normally within seconds, it opens once more and the value is right
([#7199](https://github.com/NSTA1/Orleans.Lattice/issues/7199)). One limit stays: if the key moves
to another leaf before that, or the append's outcome is unknown for more than two minutes, the value
stays as it was read. The same can happen if the leaf stops and opens a second time while the append
is still open: the plain value, or a change that was committed beside it, can then be missing for
good. Write it once more if you see that.

**Some snapshots wait for a moment.** While a leaf may have to open once more for that reason, it
stores no snapshot. Nor does it while a batch is open that deletes a counter, set or map or writes it
as a plain value, and somebody has changed the key since the batch's prepare: the snapshot would hold
the row with the change in it, and an opening from it could not put the batch's value under the change
([#7182](https://github.com/NSTA1/Orleans.Lattice/issues/7182)). The log of the leaf's partitions is kept
meanwhile, and the leaf stores the snapshot as soon as the batch has ended. A leaf waits for two minutes at most, whatever the reasons, and then stores its snapshots as
usual until one had nothing to wait for. A leaf that has to divide does not wait for a batch. A leaf that
is closed in that time stores nothing either, and reads as much more of its log when it opens.

**Deletes and conditional writes read first.** A silo that was wrongly taken for dead can still
finish an append, and tell its caller so, after the leaf has opened on another silo. A read of
that key can miss the value until the coverage-lag timer has read it. A delete, a range delete,
`GetOrSetAsync`, `SetIfVersionAsync`, `SetManyWherePredicateAsync` and the condition of
`SetManyAtomicWhereAsync` must not decide without it: the delete would be undone, and the write
would replace the value. While a leaf still owes
such a read, these calls read the log first. A call waits up to 2 seconds and is then refused
with a retryable `LatticeSaturatedException`; nothing was applied. Until that read has ended,
the next of these calls are refused at once, because some of them hold the leaf's turn. They are
also refused while a shard merge makes its last copy into the leaf's shard. A leaf
that owes nothing makes no extra call. Up to and including v10.6.0 these calls did not wait
([#7097](https://github.com/NSTA1/Orleans.Lattice/issues/7097)).

When a leaf grain activates, it rebuilds its in-memory projection by
replaying the WAL through a per-partition replay coordinator, seeding the
cache first from its own latest durable snapshot - when that snapshot is
newer than its partition-0 checkpoint, and also when it is at or behind it
but the cache starts empty or a WAL prefix has been trimmed (see
[Snapshot-on-fall-off safety net](projection-rebuild.md#snapshot-on-fall-off-safety-net)).
Three cases:

- **Tail replay.** The leaf's latest snapshot covers the WAL through offset
  *N* - the checkpoint the capture stamped, to which activation resets the
  leaf's checkpoint - and the newest WAL entry is at offset *M* (the WAL head,
  the next offset to be assigned, is `M + 1`). The leaf reloads the snapshot,
  reads entries `(N, M]` in bounded slices and applies each to its
  projection, so `M - N` grows with the time since the last snapshot
  capture rather than with the checkpoint interval. Replay is in-process and
  typically completes in a few milliseconds.
- **Fresh-leaf tail replay.** A leaf created mid-run by a split (or by the
  first write to a virgin shard) has no checkpoint yet: a never-assigned
  checkpoint reads as the -1 "nothing applied" sentinel on every partition
  (issue #2703). The fall-off-log detector exempts the
  sentinel from the replay-budget and trim triggers: the leaf has no
  projection state to lose, and the per-leaf range filter inside the
  materialiser drops every WAL entry that falls
  outside this leaf's `[LowKeyInclusive, HighKeyExclusive)` ownership range,
  so the leaf applies only its own records - and a provider that classifies
  records before decoding them decodes only those (see below). The read
  itself still walks the whole retained window, in `WalReplaySliceBudget`-sized
  slices. A leaf that has checkpointed but never kept a covering snapshot
  replays the same whole window, because its cache starts empty. An unreadable
  snapshot, or an absent one recorded as previously kept, instead fails the
  projection closed without replay (see [A vanished leaf snapshot](projection-rebuild.md#a-vanished-leaf-snapshot)).
  For a permitted cold rebuild, a separate guard
  compares the oldest readable offset with its durable checkpoint and refuses
  the leaf when an offset it still needs has been trimmed (the genuine-loss
  case below).
- **Genuine loss.** The persisted checkpoint is older than the WAL trim
  watermark - the entries it would replay are no longer available - and no
  snapshot covers the gap. Activation refuses the leaf with
  `LeafProjectionStaleException` under every `ProjectionRebuildPolicy`:
  neither the snapshot-then-WAL recovery beyond the snapshot rehydrate nor the
  full-rebuild path is integrated yet, and replaying only the surviving suffix
  would rebuild the leaf over the lost prefix. See
  [`projection-rebuild.md`](projection-rebuild.md) for the policies and the
  operator remedies. The grain-state row holds only tree metadata (sibling
  and parent pointers, tree id, shard index, key range, moved-away slots,
  split lifecycle, last-compaction-version), the leaf's hybrid-logical clock
  and version vector, the projection checkpoints, the running projection
  hash and its publish sequence, a snapshot-size hint, the replay
  ledger and the discarded-prepare records, the kept-snapshot and
  row-record flags, and the leaf-reclaim retirement record - it is never
  the source of truth for committed entry values.

With correctly stamped records, the projection that a reader observes after activation is
byte-equivalent to the projection at the moment the leaf last deactivated (for
a freshly-created leaf, the records the WAL holds for its own range).

Committed row replay also rebuilds the leaf's delta version watermark from the
original row HLC, without minting a newer timestamp. This keeps recovered live
rows and retained tombstones visible to delta readers, including the committed
tombstone pass used by replication re-seed. Unresolved prepared rows do not
advance this watermark before their terminal decision.

### Single-key delete ownership and older WAL records

Single-key `DeleteAsync` and its tracked leaf path persist the leaf's owning
shard index on the tombstone, just as single-key sets do. Replay uses the
current authoritative shard map when available; otherwise it compares that
persisted stamp with the leaf's shard index. Both paths retain the leaf's
key-range check, so sharing a WAL partition never grants another shard's delete
ownership.

Older producers omitted the shard index on single-key delete WAL records,
leaving it at `0` even for nonzero shards (issue #4928). A retained tombstone
with that shape can be recovered when an authoritative map assigns its key to
the leaf **before that replay**. With no map, the record is indistinguishable
from a legitimate shard-0 delete; upgrading the producer does not repair those
already-written records, and replay must not apply them to every shard. A
registered tree can legitimately have no explicit map, so a successful registry
lookup alone does not remove this limitation.

For a suspected historical resurrection, preserve a pristine copy of grain
storage, snapshots and the retained WAL before attempting recovery. Verify the
key's ownership and the set/delete HLCs against that copy; do not rewrite shard
stamps, reset checkpoints, or discard snapshots on the live deployment. There
is no automatic historical repair in this fix. If replay has already consumed
the malformed record, publishing a map and restarting alone is not a repair:
the checkpoint or a newly captured snapshot can already cover that offset.
Recovery of such data needs a separately reviewed rebuild or restore from
verified evidence, not relaxed cross-shard filtering.

For evidence-preserving assessment and recovery of historical records, see
[Acknowledged deletes reappear after cold replay](troubleshooting.md#acknowledged-deletes-reappear-after-cold-replay)
in the troubleshooting guide.

### Replay reads are filtered at the source

A WAL partition is shared by every leaf whose keys hash to it, so a leaf
replaying a partition would otherwise read its neighbours' records as well as
its own. The leaf therefore passes its ownership - its key range and, when the
tree's shard map is known, the slots of its shard - down the read path as a
`WalKeyFilter`: the slice reader hands it to the leaf replay coordination seam,
which reads through the WAL partition filtered read and, beneath that,
`IWalStorageProvider.ReadFilteredAsync`. A provider that can classify a record
before decoding it skips every record the leaf does not own, so a replay
allocates in proportion to the leaf's own records rather than to the partition
(issue #3565). See
[`wal-storage-providers.md`](wal-storage-providers.md#filtered-replay-read-readfilteredasync)
for the read's exact contract.

The filter and the leaf's own per-entry apply check are
built from one capture of the leaf's state, so the filter never drops a record
the leaf would have applied, and the leaf still runs that check on everything
it receives. Each read bounds the entries it examines rather than the entries
it returns, and delivers the last examined entry routing-only when it is
excluded, so the projection checkpoint still advances past a window that held
only other leaves' records. A leaf whose ownership excludes nothing - an
unbounded key range with no shard constraint - reads unfiltered, exactly as
before.

The coordinator's five-second slice cache is keyed by the filter as well as
the window, because a filtered slice is missing every other owner's records.
Leaves with different ownership therefore no longer share one slice read when
they replay the same window back to back. Each makes its own storage read
instead and, with a provider that classifies records before decoding them,
decodes only its own records in it.

## Projection checkpoint

To keep tail-replay bounded, the leaf flushes a **projection checkpoint**
durably whenever the elapsed wall-clock time since the last flush reaches
`MaterialiserCheckpointInterval` (default: 5 seconds) **or** the count of
unflushed advances reaches `MaterialiserCheckpointEntries` (default: 5 000),
whichever happens first. The checkpoint is a single grain-state write of the
leaf's persisted row, which records for each WAL partition the highest offset
the leaf has worked through - replay advances it past other leaves' records as
well as its own - together with the leaf's hybrid-logical clock and
version vector. It does **not** capture entry values: the persisted leaf row
has carried no per-key entries since the leaf-state collapse, and its former
entries slot is reserved; the only mutations it can carry are the unresolved
saga prepares and deferred terminals of the replay ledger (see
[Resumable cold replay](projection-rebuild.md#resumable-cold-replay)). On the
next activation the leaf rehydrates its entries from its latest durable
snapshot and replays the WAL only past the offsets that snapshot covers - the
checkpoint a capture stamps - rather than from zero; a partition no snapshot
covers is replayed from the start of its readable window.

Both triggers are evaluated as each advance is recorded. An advance that
arrives inside the interval and below the entry count - typically the last
partition an activation replay reconciled - would otherwise stay pending on
a resident, write-idle leaf, because no later advance re-asks the question.
The leaf's periodic coverage-lag check (every
[`LeafSnapshotMaxCoverageLagSeconds`](configuration.md#leafsnapshotmaxcoveragelagseconds),
300 seconds by default) re-evaluates the same triggers and commits such an
advance once the interval has elapsed, so a pending advance becomes durable
within the later of the interval and the next check (issue #3608).

The checkpoint is **not** an additional durability boundary - it's a replay-cost
optimization. If a checkpoint flush fails, the leaf rolls the advance back and
keeps it pending for its next flush, and the durable pin it publishes for the
WAL GC never runs ahead of the checkpoint that actually reached storage, so
the GC cannot trim the range the failed write would have covered and the next
activation simply replays more WAL entries; correctness is unaffected. The
checkpoint is also flushed
opportunistically at deactivation so a graceful shutdown doesn't lose an
already-pending advance.

## Trim and GC

The WAL grows monotonically and must be trimmed. Trim is driven by
`ILatticeWalGc`, a per-tree single-pass collector that advances the
per-partition trim watermark to the largest contiguous prefix that **every**
registered consumer has already acknowledged.

The collector ships in `Orleans.Lattice` so single-cluster deployments
that never call `AddLatticeReplication(...)` still get durable WAL
maintenance. The predicate is expressed against `min(cursor across
registered consumers)` - not `min(cursor across remote peers)` - so the
local in-memory projection (the materialiser that rebuilds the leaf
state from the WAL on activation) is just another consumer. A lagging
materialiser pins the log exactly the same way a lagging remote peer
does.

### Predicate

A WAL entry is trim-eligible only when four independent clauses all accept
it: the **entitlement clause**, the **offset-reader clause**, the
**causal-stable clause**, and the **blocked-floor clause**.

The entitlement clause has two axes. On the HLC axis it is satisfied when
**either** of the following holds:

| Condition | Meaning |
|---|---|
| `entry.Timestamp <= minCursor` | Every registered consumer has reported a cursor at or beyond this entry's HLC. |
| `entry.Timestamp <= ttlCeiling` | The entry's wall-clock component is older than `now - WalRetention` (when configured). |

On the offset axis, when a durable materialiser offset floor is available, the
floor admits every entry at or below it that no consumer outside the floor's
population still needs, so an entry the HLC axis refuses can still be entitled
on durable offset evidence alone. The floor can also refuse an entry that only
the in-memory consumer cursor would admit, because that cursor tracks what a
leaf folded into its cache rather than what it made durable. It never
overrules the TTL ceiling, and a tree with no durable floor evaluates the HLC
axis alone. A pass that cannot read the durable pin or offset census at all
is not a tree with no durable floor: the floor is unknown, so the pass fails
closed, trims nothing on any partition - TTL included - and retries on the
next pass (issue #3576).

The causal-stable clause is satisfied when **either** of the following holds:

| Condition | Meaning |
|---|---|
| `causalStable is null` | No consumer has reported a per-origin `VersionVector` through the causal+ overload of `ReportCursorAsync`. The clause degrades to a no-op so the GC behaves identically to the legacy HLC-only predicate. |
| `causalStable.DominatesOrEquals(entry.VectorClock)` | Every consumer that reported a vector has fully observed the entry's causal predecessors. Entries with a `null` `VectorClock` (legacy peers, range deletes, pre-causal+ entries) are treated as the empty frontier and pass automatically. |

The blocked-floor clause holds back every entry whose HLC is at or after the
lowest buffer pin any consumer reports (see
[Consumer registration](#consumer-registration)), so a buffering receiver
can recover from its staging state; it is inert while no consumer reports a
pin.

A fourth clause bounds the trim by the **read position of every
offset-reading consumer** (issues #4579, #4584). The replication shipper and
every materialised-view maintainer read each partition by offset, so the HLC
cursor they report cannot hold the entries they have not read: a WAL partition
is not HLC-ordered in offset (a silo whose clock trails, a merge that keeps its
source stamp), so an unread entry can carry an HLC at or below a cursor already
reported. That cursor is also visible only to the GC pass on the silo the
consumer runs on, while every silo runs a pass. Each offset-reading consumer
registers with the tree's durable consumer set before it reads the log. On every pass the GC asks each registered consumer for the
lowest offset per partition it has not durably consumed, and refuses any entry
at or above it. The consumer's own persisted position is the answer, so the
bound holds on every silo and across a restart. This clause overrules the
cursor arm and the materialiser offset admission, but not the TTL ceiling,
which stays a bound: a consumer that falls behind it detects the trimmed gap on
its next read. A registered consumer that has read nothing holds the whole
log, and a member whose position cannot be read counts as position 0. Before
the TTL ceiling trims an entry at or past a consumer's position, the pass
durably records that consumer's saga decision-purge hold in the tree's
WAL purge-hold coordination seam (issue #4534), so the transaction registry keeps every
decision the consumer's peer may need to be re-seeded with; a failed hold
write skips the trim, and so does a pass that cannot read the set of
registered consumers at all. See
[Decision-purge holds](../lattice.replication/replication-drivers.md#decision-purge-holds).

An incremental backup capture is deliberately not an offset-reading consumer:
the GC may trim past it, and the capture then falls back to a full backup. Its
gap detection, like a view's, is exact by offset and made against what was
actually read. The shared WAL subscriber probes the tail again whenever a read
jumps an offset, so a trim that lands after its pre-read check is reported as a
fall-off rather than read across. A jump the tail has not passed is a hole - a
slot whose flush failed and was never acknowledged - and is read past. The tail
is one past the shard's trim watermark, so a hole directly above a trim point is
not mistaken for the trim (see [Abandoned flushes, holes and the trim
watermark](#abandoned-flushes-holes-and-the-trim-watermark)).

The clauses are AND-ed: the cursor / TTL clause is kept for safety so a
stale or mis-configured causal-stable computation cannot cause the GC to
over-trim past a consumer that is still pinning the HLC half.

`minCursor` is the minimum HLC across all `(treeName, consumerId)` entries
published to the `IWalCursorRegistry`. The cursor branch is
gated on `minCursor > HybridLogicalClock.Zero` so range-delete entries (which
carry `HybridLogicalClock.Zero` by design) are never trimmed under an unset /
zero cursor.

`ttlCeiling` is the hard ceiling configured by
`LatticeOptions.WalRetention` (mirrored from
`LatticeReplicationOptions.WalRetention` on replicated trees). When set,
a lagging consumer that pins the log past the ceiling is intentionally
allowed to "fall off the log" so disk usage stays bounded; that consumer
detects the gap on its next read and re-bootstraps via the fall-off-log
path described in [`projection-rebuild.md`](projection-rebuild.md).

The ceiling never overtakes a leaf materialiser. The scan stops at the durable
materialiser offset floor before any arm is consulted, so the ceiling cannot trim
past what a leaf has durably checkpointed or snapshotted. A partition named by a
standing durable block pin admits nothing at all, from the ceiling or from any
consumer cursor, whether or not the leaf is live (issue #4622). A block pin is a
`Zero` frontier that the offset floor does not cover: a data-bearing leaf that has
never checkpointed. Such a leaf replays from the "nothing applied" sentinel on a
cold activation and could not detect a trimmed prefix. Any other leaf pin the offset
floor does not cover caps the partition's ceiling at its frontier: that frontier was
published by an empty release, when the leaf held no row there and had applied
nothing, so every entry the leaf has since ticked for the partition is stamped above
it, even though the pin store's monotone merge keeps the frontier after that write.
A leaf publishes an empty release for a partition only after its activation's
replay has latched (issue #4669). Until then every partition counts as data-bearing
when the leaf resolves its pins, even one it holds no row in yet, so a checkpoint
flush that runs part-way through the replay (pass 1 flushes incrementally, sweeping
partitions in ascending backlog order) keeps the block on a partition it has not yet
read, unless that partition's WAL is proven empty.
A held or capped partition grows for as long as the hold stands; watch
`orleans.lattice.wal.gc.leaf_pin_hold_age` (see [Metrics](metrics.md)).

Not every write a leaf appends is ticked by the leaf. A replicated apply, a
replicated or idempotency-keyed range delete, a carried copy from a split, resize or
reshard, and a compaction reap keep a stamp from elsewhere, and that stamp can sit
below the frontier the leaf published for the partition. The merge can never lower
the frontier, so the leaf raises an **override hold** instead (issue #4641). Before
it appends a record stamped below its own clock, it durably records a hold for that
partition's pin in the pin store, once per partition per activation. A shard root
does the same for the leaves it touches before it appends a saga terminal stamped
from an override. The GC reads a held pin whose offset is still the `-1` sentinel
exactly as a block pin, whether or not the leaf is live: the partition admits
nothing, and the leaf is named to the blocked-leaf remedy, which drives it to a
checkpoint and capture. The pin store drops the hold in the same write that lands the
pin's first real offset, because from then on the offset floor stops the scan below
every entry the leaf has not durably covered. A hold that cannot be made durable fails
the write before it is appended.

Each pass reads every partition's head before it reads the holds, and it reads the
holds before the offset floor, and it trims nothing past the head it read. A write
appended after the holds were read was appended after its hold was raised, so it lies
past that head; a hold the store dropped before the read was dropped for a real offset
the floor then sees.

The scan is conservative: the first non-eligible entry per WAL partition stops the
walk for that partition, as does the first entry above the partition's durable
materialiser offset floor or at an offset-reading consumer's read position. WAL offsets are dense and append-only but HLC
`WallClockTicks` is mostly-monotonic-with-skew, so a stop-at-first-miss walk
preserves correctness while a more aggressive scan would risk trimming an
entry younger than a still-pinned later entry.

### Consumer registration

Every consumer of the change feed - the outbound replication ship loop,
in-process bridges, custom transports, and the local in-memory materialiser -
must publish its acked HLC to the registry so its progress contributes to
`minCursor`. A consumer that never registers does not pin the log; the GC
will trim under it and the consumer must detect the gap on the next read.
A consumer that buffers entries it cannot apply yet also reports its lowest
buffered HLC through the `blockedAtHlc` overloads of `ReportCursorAsync`; the
lowest such pin across consumers is the blocked floor the predicate holds
back.

```text
// After successfully applying a batch acknowledged through `appliedHlc`,
// the consumer reports its progress. Subsequent reports must be
// monotonically non-decreasing per (treeName, consumerId).
await registry.ReportCursorAsync(
    treeName: "orders",
    consumerId: "peer:site-b",
    cursor: appliedHlc,
    cancellationToken: cancellationToken);

// On graceful shutdown the consumer unregisters so its stale cursor
// stops pinning the log.
await registry.UnregisterAsync("orders", "peer:site-b", cancellationToken);
```

`AddLattice` always registers both the default `InMemoryWalCursorRegistry`
and a lightweight in-memory leaf cursor reporter, so the registry the GC and
the saturation sampler read is never absent *and* every leaf publishes its
applied frontier into it - the materialiser drain-lag back-pressure is live
for every write workload out of the box, not only on materialiser /
replication hosts. The registry is process-local and loses its state on silo
restart. A host that needs cross-restart durability supplies its own
`IWalCursorRegistry` implementation by passing a factory to
`AddWalCursorRegistry(factory)`, which replaces that in-memory
default regardless of registration order. `AddLatticeReplication(...)` and
the durable storage helpers call it without a factory instead, which keeps
the in-memory registry and adds the durable-pin-aware leaf reporter described
under [Surviving a full restart](#surviving-a-full-restart).

### Causal-stable frontier

A consumer that has stamped vector clocks on the entries it applies can also
report its full per-origin frontier through the causal+ overload of
`ReportCursorAsync`. The GC then computes `causalStable` as the **pointwise
minimum** of every reported `VersionVector`: an origin is retained in the meet
only when every reporting consumer has named it, and the value at that origin
is the smallest HLC across the reports.

Consumers that only report HLC (the legacy overload) continue to pin the
cursor half of the predicate but are excluded from the meet. When **no**
consumer has reported a vector, `causalStable` is `null` and the GC behaves
identically to the legacy HLC-only predicate.

The frontier is cached in the registry behind a per-tree generation counter
that bumps on every accepted report or unregister, so a high-frequency GC
pass that observes a stable registry reads the frontier in O(1).

A consumer registers a vector by passing the additional `VersionVector`
argument:

```text
await registry.ReportCursorAsync(
    treeName: "orders",
    consumerId: "peer:site-b",
    cursor: appliedHlc,
    vector: appliedFrontier,
    cancellationToken: cancellationToken);
```

The registry takes a defensive clone of the supplied vector, so callers may
continue to mutate their local frontier after the report returns.

### How the retention bounds interact

WAL retention is governed by **three layered bounds**. The GC only ever
removes entries that all applicable bounds agree are safe to drop, so the
effective trim frontier is whichever bound binds first.

| Bound | Knob | Default | What it caps | Can it trim past a live consumer? |
|---|---|---|---|---|
| Consumer frontier | *(none - always on)* | always on | The hard floor: `min(cursor)` across every registered consumer (overruled, where available, by the durable materialiser offset floor), intersected with the causal-stable frontier and held below the blocked floor. | **No.** This is the durability invariant. |
| Wall-clock TTL | `WalRetention` | `null` (disabled) | Entries older than `now - WalRetention` fall off the log even if a consumer still pins them. | **Yes** - this is the only bound that does. |
| Advisory byte ceiling | `WalMaxRetainedBytes` | `null` (disabled) | Schedules byte-pressure trim work when the WAL's on-disk occupancy - physical bytes, dead bytes not yet compacted included, or the retained payload for a provider that cannot report physical size - exceeds the ceiling, but only *within* the consumer frontier. | **No** - it surfaces an over-threshold signal instead. |

`WalBytePressureReclaimTarget` (default `0.8`) is not itself a bound: it is the
low-water hysteresis fraction of `WalMaxRetainedBytes` that disarms the
byte-pressure policy once a trim has reclaimed enough, so a tree hovering near
the ceiling is not trimmed on every pass. It is inert unless
`WalMaxRetainedBytes` is set.

`WalMaxRetainedBytes` also accepts a **per-tree override set at runtime**
(issue #3333). The silo-wide option is the default for every tree; a single
tree can pin its own ceiling through `lattice_treeadmin_tree_set_config`
(`applyWalMaxRetainedBytes`), which is persisted on the tree's registry entry
and re-read on every GC pass, so it takes effect on that tree's next pass with
no silo restart. Passing `null` clears the override. Because the ceiling is
advisory in both forms, an override can never trim past the consumer frontier
and so cannot lose data - it only moves where byte-pressure trimming and the
cadence floor engage. See
[Configuration](configuration.md#walmaxretainedbytes).

> **Production caution - set at least one absolute cap.** With every knob at
> its default (`WalRetention = null`, `WalMaxRetainedBytes = null`), the *only*
> active bound is the consumer frontier. The WAL shrinks as consumers catch up,
> but a **permanently lagging or dead consumer pins the log and grows it without
> limit** - the advisory byte ceiling deliberately will not rescue you, because
> it never trims past a live cursor. `WalRetention` is the only knob that trims
> past a stuck consumer, so any deployment where unbounded growth is
> unacceptable should set `WalRetention` (a wall-clock floor on consumer lag)
> and, where a hard size budget matters, `WalMaxRetainedBytes` as well. A
> consumer that falls off the log re-bootstraps via the fall-off-log path in
> [`projection-rebuild.md`](projection-rebuild.md).

### Scheduling

**Formal model.**
[`WalGcStarvationDrive`](../../spec/scheduling/WalGcStarvationDriveRefinement.md)
models the shared drive budget, frozen per-pass order, timer reservation,
refusal accounting, re-arm and turn occupancy. Admission progress assumes
returned physical capacity, a stable undeleted tree and recurring GC/runtime
opportunities. Floor advancement additionally requires timely durable progress
within the drive budget: replay must earn and bank checkpoint/coverage/pin
progress before expiry; eventual storage completion alone is insufficient.
Returning the outer drive permit does not itself lift the floor or end shared
cold replay. The finite instance assumes finite timer competition and finite WAL
append, not arbitrary ongoing load. Timer dispatch returns the grain turn
independently of drive completion. These runtime opportunities and storage
premises do not establish a wall-clock latency bound or fairness from jitter.

`ILatticeWalGc.RunOnceAsync(treeName)` is a single-pass GC invocation.

The core library ships a per-silo background scheduler that drives this
pass for **every** registered tree. It is registered by `AddLatticeWalGc`,
which the shipped durable WAL storage packages and `AddLatticeReplication`
call for you, so a durable-WAL host gets bounded WAL retention out of the box -
including for non-replicated trees - and `WalRetention` is effective with no
extra wiring.

The cadence is adaptive and per tree. Each tree's interval moves inside the
band `[WalGcMinInterval, WalGcInterval]` (30 seconds to 1 hour by default). A
pass that trims at least one entry snaps that tree back to the floor, so a
growing log keeps being collected; a pass that reclaims nothing doubles the
tree's interval towards the ceiling, so a quiet tree relaxes and costs little.
A tree whose pass reports `blocked` or `over_ceiling` is held at the floor, and
one that reclaims nothing while its scan still stops on WAL it must retain
relaxes no further than five minutes (clamped into the band); see
[`WalGcMinInterval`](configuration.md#walgcmininterval) for the full rule. A
pass is retention housekeeping, not a latency-sensitive operation - its cost
scales with `trees x WalPartitions` storage reads and runs on every silo -
which is why the quiet-path ceiling is deliberately coarse. A host that needs a
tighter disk bound - a high write rate paired with a small `WalRetention` - can
lower it; set `WalGcInterval` to `TimeSpan.Zero` (or any non-positive value)
to **disable** the built-in scheduler and let the host own the cadence (an
admin trigger, an Orleans reminder, or - for replicated trees - the
replication package's per-tree maintenance grain).

The first pass is **not** run at silo start; it is staggered by a random
offset in `[WalGcStartupDelay / 2, WalGcStartupDelay)` - 15 to 30 seconds by
default, capped at `WalGcInterval`. That lets the silo finish activating
before the scheduler adds scan/trim I/O, and de-correlates the first pass
across silos so a rolling cluster restart does not align every silo's
full-tree fan-out into a correlated I/O storm.

```csharp verify
// Tighten the built-in scheduler on a high-write host, or disable it.
siloBuilder.ConfigureLattice(o => o.WalGcInterval = TimeSpan.FromMinutes(5));
siloBuilder.ConfigureLattice(o => o.WalGcInterval = TimeSpan.Zero); // disable
```

A pass whose cursor floor is held by dormant leaves also drives those leaves
forward: when an unusable durable pin blocks the floor, or a dormant pin the
scheduler can repair holds it, the scheduler touches the leaves behind those
pins in a bounded reactivation sweep so their checkpoints, and with them the
floor, can advance. If the storage does not answer a leaf's read of one partition,
the leaf stores what it has read of the others and releases those
([#6971](https://github.com/NSTA1/Orleans.Lattice/issues/6971)). The sweep's drives share the per-silo WAL replay permits
with leaf activations; see
[Starvation-drive admission](projection-rebuild.md#starvation-drive-admission)
for how a pass sizes its fan-out to that share and what a refused drive costs.

Each pass wakes 4 leaves of a tree, one more for every 512 pins that hold its log, and at
most 32. A leaf that nobody uses any more holds the log of its whole tree until it is
woken, and again after later writes. So a tree with many such leaves is trimmed late
([#7092](https://github.com/NSTA1/Orleans.Lattice/issues/7092)). Measured with the default
options and simulated time, from a burst of writes until all of it was trimmed:

| Unused leaves | First time | Later |
| --- | --- | --- |
| none | 7 min | 13 min |
| 1 | 20 min | 13 min |
| 63 | 2.6 to 5.4 h | 2.1 to 2.8 h |

The two reasons to wake a leaf log differently
([#3613](https://github.com/NSTA1/Orleans.Lattice/issues/3613)). A blocked
floor's warnings say the cursor floor is blocked and the WAL stays retained. A
repair of a dormant pin holding a usable floor logs once per episode, naming the
holding consumer, its partition and offset; its give-up warning states that the
floor reports usable, so the tree is not retaining without bound, and its
episode-end message counts the holders it drove instead of reporting a block
that cleared.
A deleted tree is the exception: before a pass touches leaves to heal its
floor, the scheduler reads the tree's deletion state, and it never reactivates
a deleted tree's leaves. It retires any pin still held against a discarded
copy - an undone resize's destination, whose discard trims the copy's log
itself - and leaves any other deleted tree's floor where its pins hold it;
see
[Discarding an undone resize's copy](tree-deletion.md#discarding-an-undone-resizes-copy).

The scheduler composes with the replication maintenance grain:
`RunOnceAsync` and the underlying `IWalStorageProvider.TrimAsync` are
idempotent, and the pass never trims past the minimum consumer cursor or
the leaf-materialiser checkpoint floor, so a tree collected by both
drivers is trimmed safely and it never over-trims. To drive a
single pass manually instead (or in addition), call `RunOnceAsync`
directly:

```text
LatticeWalGcReport report = await gc.RunOnceAsync(
    treeName: "orders",
    cancellationToken: cancellationToken);

// The report exposes the inputs and the outcome:
//   - report.TreeName        - the tree the pass targeted
//   - report.MinCursor       - minimum cursor across registered consumers, or null
//   - report.TtlCeilingHlc   - TTL ceiling synthesised from WalRetention, or null
//   - report.CausalStable    - pointwise-min VersionVector across consumers, or null
//   - report.BlockedFloor    - lowest buffer pin across consumers, or null
//   - report.ShardsScanned   - WAL partitions whose provider resolved and were
//                              visited; zero means none could be, not an empty WAL
//   - report.EntriesTrimmed  - total entries the pass found eligible and asked the
//                              provider to trim, across all partitions
//   - report.ByteCeiling, RetainedBytesBefore, RetainedBytesAfter,
//     LogicalRetainedBytes, BytePressureTriggered, BytePressureOverThreshold,
//     CeilingUnsatisfiable - the advisory byte-pressure inputs and verdicts
//   - report.CursorFloorState, BlockingConsumerId, BlockingConsumerIds - whether
//     the cursor floor was usable, and which consumers blocked it
//   - report.RetainedBacklog - whether a partition's scan stopped on WAL it had to retain
```

### Reclamation floor-holder read

`ILatticeWalReclamation.GetWalReclamationAsync(treeId)` is the public read for a
tree whose WAL usage is flat and whose reclamation might be idle or wedged. The
MCP tool is `lattice_treeadmin_wal_reclamation`. The report echoes the tree id as
the caller named it, but the probe reads the physical tree that alias resolution
currently targets, because materialiser pins are published under the physical
copy a leaf belongs to.

`PinStoreReadable = false` means the durable pin store did not answer; the other
fields are not measurements, and `IsWedged = false` means "not established", not
"healthy". When the store answers, `PinCount` counts the materialiser pins and
`PinsWithoutOffset` counts the pins still at the `-1` no-offset sentinel. The
`FloorHolder`, when present, is the pin with the lowest usable offset; if no pin
has a usable offset it is one of the `-1` pins, and if the tree has no pins it is
`null`. The holder carries its consumer id, parsed leaf id when available, WAL
partition, pin offset, persisted checkpoint, and state. The state is one of
`CheckpointedUncovered`, `NeverCheckpointed`, `NoDurableState`, `Unreadable`,
`Orphaned`, or `CheckpointedCoverageUnknown`.

`IsWedged` is keyed on that holder, not on WAL growth: it is true exactly when
the holder has a usable offset (`PinOffset >= 0`) and its persisted checkpoint is
still `-1` (`NeverCheckpointed`). That shape will not clear on its own because
the durable pin store merges pins upward and the GC will not drive a leaf with no
proven checkpoint. The same `NeverCheckpointed` state on a holder at offset `-1`
is the benign sentinel that clears when the leaf checkpoints.

### Metrics

The GC and its scheduler publish a family of instruments on the
`orleans.lattice` meter, all catalogued in [Metrics](metrics.md). The ones to
start from:

| Instrument | Tags | Description |
|---|---|---|
| `orleans.lattice.wal.entries_trimmed` | `tree`, `shard` | Counter. WAL entries removed by a GC pass, reported once per WAL partition the pass scanned. The tag is named `shard` for compatibility but its value is a WAL partition index. A partition that was scanned but reclaimed nothing records a zero, so an absent series means the partition was not scanned on this silo. |
| `orleans.lattice.wal.gc.passes` | `tree`, `outcome` | Counter. One count per scheduled pass, by outcome: `reclaimed`, `blocked`, `no_consumer`, `no_partitions`, `idle`, `over_ceiling`, `stranded`, `unclassified` or `failed`. Only `reclaimed` states that WAL came back; every other arm says why nothing was trimmed. `no_partitions` means no pinned WAL provider resolved on this silo (issue #2465), not an empty WAL. It outranks the other non-reclaiming arms and is zero-primed per tree. Inspect WAL placement and provider registration. `ShardsScanned` counts only resolved partitions visited for trimming or compaction; partial resolution keeps the existing outcome and does not imply every partition was examined. With no cursor and no TTL, `no_consumer` names the no-predicate return; `blocked` names an unusable durable pin, while `stranded` can describe a legitimate lagging consumer holding retained WAL. |
| `orleans.lattice.wal.gc.interval` | `tree` | Histogram (seconds). The adaptive interval the scheduler chose for the tree after its latest pass. A series pinned at `WalGcMinInterval` is a tree the scheduler is holding at the floor - reclaiming, blocked, or over its byte ceiling. |
| `orleans.lattice.wal.gc.trim_stop` | `tree`, `shard`, `reason` | Counter. Why each WAL partition's trim scan stopped: `exhausted`, `empty`, `offset_floor`, `cursor_floor`, `causal_frontier`, `block_pin`, `durability_unverified`, `durability_hold` or `durable_offset_refusal`. The `shard` tag carries the WAL partition index. |

The floor-holder diagnostics explain why a retained floor did or did not enter a
repair drive. `orleans.lattice.wal.gc.floor_holder_admission` is tagged by
`tree`, tenant and `status`; `admitted` means the floor-defining candidate
entered the blocked-leaf drive, `blocked` means the floor's own holder could not
be admitted, and `unreached` means the pass exited through the floor-blocked heal
arm before the floor-holder classifier ran. `orleans.lattice.wal.gc.never_checkpointed_pin_offset`
splits `NeverCheckpointed` holders into `offset_absent` (the benign `-1` pin
sentinel) and `offset_usable` (the wedging shape that can hold the offset floor),
tagged by tree, WAL partition, status and tenant; both arms are zero-primed for
evaluated trees.

Offset-floor repair admission is partition-local: offsets from different WAL
partitions are not comparable. The scheduler keeps a bounded ascending candidate
sample for each resolved partition and compares candidates with that partition's
own floor. A partition retains enough candidates to fill one distinct-leaf drive
pass; measured populations share any larger tree budget proportionally. Before
the first population measurement, the initial per-partition cap uses the
registry-pinned partition count. The aggregate offset sample is bounded by the
larger of the tree candidate budget and the active partition count times the
per-pass touch budget. An above-floor candidate is prefetched only after its own
partition's floor holder was admitted.

Orphan-pin removal has its own decision counters. `orleans.lattice.wal.gc.orphan_pin_sweep`
partitions each examined durable pin into `retired`, `retire_failed`, `deferred`,
`refused_malformed_id`, `refused_ambiguous_partition`, `live`, `unresolved` or
`unreadable`; the decision arms also carry a `cause` of `orphaned` or
`no_durable_state`. `orleans.lattice.wal.gc.drive_orphan_pin_retirement` records
the same removal/refusal outcomes when the blocked-leaf drive reports that it
could not drive a leaf, with `cause="not_driven"`. Both routes remove only through the pin grain's
fence (issue #5358): each key's retirement token is taken before its pins are read,
and a removal is refused when the consumer was merged since - as a leaf re-created
under the same grain id does when it seeds its block pin. A refused removal counts as
`retire_failed`, and the next sweep re-examines the pin against a fresh read.

Two further GC signals separate a tree that is catching up from one that is
stuck (issue #3149). `orleans.lattice.wal.gc.floor_head_distance` records,
for each WAL partition a pass scanned, how many offsets lie from the first entry the
scan had to retain through the partition's newest entry - zero when the scan
released everything it was offered - and
`orleans.lattice.wal.gc.terminal_breach` counts each pass of a tree that has
been over its byte ceiling, with a usable cursor floor, reclaiming nothing,
for ten consecutive passes, the point at which `over_ceiling` has stopped
being a transient.

## Clock floor (replicated trees)

Each WAL partition of a replicated tree keeps a durable **clock floor** ([#4586](https://github.com/NSTA1/Orleans.Lattice/issues/4586)).

**How it moves.** A replication shipper reads the partition through the partition's bytes-shaped shipping read. Each time it reads, the partition checks its floor against `now - ReplicationClockFloorLag`. Once the floor has fallen half a lag behind that target:

1. The partition raises the floor to the target.
2. It persists the new floor in its own grain state (`wal-floor`).
3. Only then does it return the floor to the shipper, paired with its next offset.

That keeps the floor between one and one and a half lags behind the wall clock, at the cost of at most two storage writes per lag per partition while it is being shipped.

**What it refuses.** From then on, the partition refuses any freshly authored local write stamped below the floor, with a below-floor WAL stamp fault (counted on `orleans.lattice.wal.append.floor_refusals`). The check runs under the same state gate that assigns the offset, so a refused write is never assigned one.

**Why.** The floor-and-offset pair is a promise: every fresh local write at or above that offset carries a stamp at or above the floor. So once a peer has acknowledged everything below the offset, it holds every write of this cluster, in that partition, that is stamped below the floor. That is a low watermark that is downward-closed, which the max-HLC high-water mark is not ([#1060](https://github.com/NSTA1/Orleans.Lattice/issues/1060)). The replication package's causal low watermark is built on this promise.

### Which writes the floor governs

The floor governs a stamp minted on this cluster for the write being appended. A **carried** stamp is exempt, because the identity it names was first appended fresh, at a lower offset. The carried stamps are:

- a replicated write of another origin;
- a merge or backstop copy;
- a migrated row, including a saga prepare carried at its original stamp from another shard;
- a record stamped under an HLC override, such as a shadow-forward or a prepared-bucket sweep (`WalRecord.IsCarriedStamp`);
- a tombstone-reap envelope;
- a record with a zero stamp.

Two overrides are minted for the operation itself, so the floor governs them: a range delete's issue stamp, and a caller-supplied idempotency key.

### What a writer sees when its stamp is refused

| Write | On a refusal |
|---|---|
| Single-key `SetAsync` or `DeleteAsync` | The leaf merges its clock past the floor and re-stamps, then commits once in the same grain turn. The caller sees nothing. |
| Typed CRDT delta, or a multi-key batch | Not re-run in the turn, because the fold or another partition may already hold part of it. The leaf merges its clock past the floor, and the caller sees a transient error whose retry is admitted. |
| `DeleteRangeAsync` | The call re-issues a fresh dominating stamp for the remainder of the range. The keys already tombstoned keep theirs, so the delete lands as one HLC per uninterrupted run. A nested range delete keeps its owner's stamp and the refusal propagates to the owner. |
| A write under a `LatticeIdempotencyKey` | Fails with `LatticeIdempotencyKeyExpiredException`. The key's stamp cannot be renewed without breaking its contract (see [Retry Policy](retry-policy.md#key-lifetime-on-replicated-trees)). |

### Rolling upgrades and trees that are not replicated

A partition advances its floor only while every active silo's grain manifest advertises provider clock-floor capability. That marker is the capability of a build that both enforces the floor and re-stamps a refused write. So during a rolling upgrade, no floor moves until the last older silo has left; the gate opens by itself, and there is no option to forget to enable.

A floor already published stays enforced, because it is durable. If the gate closes again, the floor only stops moving. Downgrading to a build without the marker after a floor was published is unsupported.

A tree that is not replicated is never read by a shipper. Its floor stays zero, and it never refuses a write.

## Append epoch fencing

Orleans promises one activation per grain, but during a membership change a
leaf can briefly run twice. A WAL partition therefore fences appends by **leaf
activation epoch** ([epic #5605](https://github.com/NSTA1/Orleans.Lattice/issues/5605)),
so a stale duplicate activation can never append after a newer one has claimed.
The design note is `spec/wal/design/LiveAdvanceDesign.md`. The fence is what lets
a leaf advance its checkpoint over its own writes without a replay; see
[Live checkpoint advance](#live-checkpoint-advance).

**The claim.** Before an activation's first append to a partition, it claims an epoch:

1. **Epoch row.** The activation writes the epoch its leaf's epoch row held, plus
   one, as a strict conditional write. Only claims write that row, so any
   conflict means another activation claimed; this one is stale and deactivates.
2. **Entry write.** At the partition, the claim is written to the partition's
   durable entry for the leaf as a conditional max-merge, so the entry never
   moves down. A claim at or below the entry, or at or below the partition's
   **retired floor**, is refused.
3. **Raise.** Under the lock that assigns offsets, the partition raises its
   in-memory entry and returns its next offset as the **claim head**: everything
   allocated before the claim lies below it.

On any refusal the activation persists an epoch above the refused value and claims
again, conditionally on the epoch row it last wrote: if that row moved, another
activation claimed and this one was superseded. After eight refused rounds, or a
claim that fails for any other reason (a storage fault, a timeout), the append goes
unstamped and the activation keeps appending unstamped for 30 seconds before it
tries again, so a faulting store costs one claim attempt per window, not one per
write.

**Stamped appends.** Every append then carries the leaf's id and epoch as a call
argument, never in the stored record. The partition checks it in the same locked
step that assigns the offset: an epoch below the leaf's entry is rejected and
allocated nothing. An entry the partition has not loaded since it activated (after
a restart, or a WAL move's cutover) rejects the append until the leaf re-presents
its claim, which reloads the entry. The retired floor is checked at the claim, not
at the append: it is one value per partition while epochs are per leaf, so checking
it at every append would let one leaf's retirement supersede every live leaf below
it ([#5635](https://github.com/NSTA1/Orleans.Lattice/issues/5635)). A retired leaf's
own appends meet its deleted entry instead. A multi-entry stamped batch holds its
leaf's claims back until every entry has an offset, so it is admitted whole or
rejected at its first entry, never split by a claim.

**Rejections never reach a caller.** A rejected activation deactivates, and the
caller of the leaf write - the shard root's leaf-call step for every `ILattice`
write, saga prepare, replication apply, view and restore, and the leaf-to-leaf,
bulk and compaction seams - retries against the live activation until the
operation's existing deadline: its cancellation token, or else the silo's
configured Orleans response timeout. A rejection is not a provider failure, so it
never feeds the WAL saturation signal. When that deadline expires the caller sees exactly
what it sees today: a `TimeoutException` or an `OperationCanceledException`.
The refusal itself is the leaf's existing retired-leaf refusal, marked as a
superseded activation in two trailing fields. A shard root on an older build, which
can reach a newer leaf while the gate races a rolling upgrade or rollback, does not
read those fields: it sees the retired-leaf refusal it already retries until its
deadline, and never a type it cannot resolve. A re-presented claim that is rejected
as unloaded eight times in a row is not a supersession: the append goes unstamped
and the activation stays.

**Durable rows.** The epoch row, each partition's entries, its retired floor and
its routing-generation table are rows of their own under reserved grain types
(`_lattice_leaf-append-epoch`, `_lattice_wal-append-epoch`,
`_lattice_wal-append-epoch-floor`, `_lattice_wal-routing-generations`), written
through the tree's grain storage provider. No existing state type gains a field.
A partition's routing generations are one row with a slot per shard-level initiator
(each shard root, and the tree's range-delete fence)
([#5987](https://github.com/NSTA1/Orleans.Lattice/issues/5987)). Every write to it is a
conditional read-modify-write that raises one slot and leaves the others as read, so
two initiators raising their slots at once both survive, and the partition loads every
slot with one read. That read is refreshed by every claim's read of the row and re-read
once it is five seconds old, so a raise by a duplicate activation of the partition
reaches it within a bounded time. Every raise rewrites the whole row; raises are rare (an arm or a
close), and at the largest tree a slot per shard (4,096 shards) still fits one Azure
Table entity.
The rows are keyed by tree and partition, not by WAL provider, so a WAL move
carries them unchanged. When a leaf is cleared (purge, reclaim, orphan repair) or
the WAL GC retires an orphaned leaf's materialiser pin, each partition raises its
retired floor to at least the higher of the leaf's entry and its epoch row before
deleting the entry ([#5641](https://github.com/NSTA1/Orleans.Lattice/issues/5641)).
The clear deletes the epoch row, so a leaf re-created under the same id starts its
epochs again from one; covering the row as well as the entry means neither a
surviving duplicate nor one that has written its row but not yet its entry can share
an epoch with it. An activation that keeps serving after its own clear claims afresh
as the re-created leaf. For the GC, the partition reads the leaf's epoch row itself,
and does nothing more for a leaf with no row - one that never claimed, or whose
clear already retired it.

**The orphaned-row sweep** ([#5634](https://github.com/NSTA1/Orleans.Lattice/issues/5634)).
A clear on a silo running an older build, during a rollback or a rejoin after the
gate opened, deletes none of these rows and removes the leaf's materialiser pins, so
the GC never finds the leaf again. The rows are inert, since only that leaf's claims
read them, but storage cannot enumerate them. Each partition therefore keeps an
**append-epoch directory** (`_lattice_wal-append-epoch-dir`): 64 hash buckets, each a
chain of pages of at most 384 leaves, small enough for any provider's row limits in
binary or JSON. A partition lists a leaf before it first writes the leaf's entry and
delists it after retiring the entry. A background sweep, registered with the WAL GC,
walks every tree's directories once every 6 hours across the cluster; a silo claims a
tree's sweep through a conditional write to its row (`_lattice_wal-append-fence-sweep`).
For each leaf listed for more than 24 hours whose row is absent or has no tree id, the
test the GC uses for an orphaned pin, the sweep runs the leaf's clear sequence above:
retire at every partition with the epoch row's value, then delete the row
conditionally. It examines at most 1,024 leaves per tree per sweep, resuming where the
previous sweep stopped, so live leaves never hold an orphan back. A silo's first sweep
comes 5 to 15 minutes after it starts, so frequent restarts cannot starve it. The fence's safety
does not rest on that test: retiring a leaf that is still live only costs its
activation a deactivation and a re-claim above the raised floor, and its writes are
retried at their seams.

**Unstamped appends are always admitted.** An append through the existing,
unstamped methods - an append from a silo running an older build, one from a silo
whose view of the gate is closed, or a write that is unstamped by design (see
[Hand-off fences](#hand-off-fences)) - is never rejected. The partition records the
highest such offset and reports it in every stamped response, so a later checkpoint
advance can never skip it; an activation reports its own unstamped appends to
itself. A saga coordinator's `TxCommit` or `TxAbort` record carries the
**coordinator-terminal** stamp class instead: it is admitted with no entry check and
does not raise the reported offset, because such a record carries no row data and a
leaf holds its advance while the prepare it resolves is pending. A record of any
other kind sent with the class is admitted unstamped and reported, so the class
cannot bypass a fence.

**Rolling upgrades.** Leaves claim and stamp only while every active silo's grain
manifest advertises the append-fence capability. The gate is not ratcheted: if a
silo running an older build joins, or rejoins in a rollback, it closes again by
itself and leaves appends unstamped. If a newer silo reaches an older one before its
gate has observed the join, the older silo refuses the unknown method while
deserialising the request; only that definite failure is re-issued unstamped.
Any other failure keeps today's retry semantics.

**Cost.** Per stamped append: one dictionary lookup and two comparisons, under the
lock the append already holds. Per leaf append, stamped or not, the leaf reads the
silo's cached gate verdict without a lock, comparing two versions. Per activation:
one epoch-row read and write, then one claim call, one entry-row read and one
entry-row write per partition it writes. The first write after each leaf activation
therefore waits for about four sequential storage round trips before its append, a
latency change for cold leaves. Per leaf clear: one epoch-row read, then for a leaf
that has claimed, one retirement call per WAL partition (a floor and an entry read,
a floor write and an entry delete) and the epoch row's delete. A tree purge pays
that per leaf. Per orphaned pin the WAL GC retires: one retirement call, which
reads the leaf's epoch row at the partition and stops there when it has none.
The directory adds a read of the leaf's bucket chain (normally one page) and a page
write each time a partition first writes a leaf's entry, and each time it retires
one, so a clear also reads the chain at each partition the leaf never wrote. Per tree
every 6 hours, the sweep reads every directory page of every partition (at least 64
reads per partition), then one leaf row per leaf it examines, up to 1,024.

The fence's counters are `orleans.lattice.wal.append_fence.claims`,
`.rejections`, `.seam_retries`, `.unstamped_reports` and `.sweeps`; see
[Metrics](metrics.md).

### Deferred claims: the pre-arm class

Claiming at every partition a leaf writes is paid at every leaf birth and every
activation, but the claim is needed only by a leaf that advances its checkpoint
live. While every active silo also advertises the pre-arm capability, a leaf
therefore defers its claim until it **arms** a partition
([#5833](https://github.com/NSTA1/Orleans.Lattice/issues/5833)). If a silo without
that capability joins, the gate closes again and leaves claim eagerly as above.

- **Pre-arm appends.** Until it arms a partition, an activation appends there under
  the pre-arm class: the stamp names the leaf and a random token per activation,
  and no epoch. The partition checks no entry and writes no row, so a new or
  reactivated leaf pays no claim, epoch row or directory write. The routing
  generation is still checked, as for any stamped append. A write that carries no
  routing generation is never pre-arm: it goes unstamped and raises the shared
  watermark.
- **Attribution.** For each leaf, the partition keeps in memory the two activations
  with the highest offsets it allocated to that leaf's records, stamped or pre-arm.
  A pre-arm record never raises the partition's shared unstamped watermark, so
  unarmed leaves do not hold armed ones back. Instead each stamped append's
  response reports the highest offset any *other* activation of the same leaf
  allocated, so a duplicate activation's record is read before the leaf advances
  over its own. After a restart everything below the recovered head counts as
  foreign. Past 16,384 leaves the older half of the table, by highest offset, is
  evicted, and each evicted leaf raises the floor of its own hash bucket, one of
  1,024 per WAL shard activation (8 KB, reset with the activation, never persisted).
  A leaf's foreign high is read against its own bucket's floor only, so an eviction
  holds back only the leaves that share an evicted leaf's bucket, and only to that
  bucket's newest evicted record ([#5851](https://github.com/NSTA1/Orleans.Lattice/issues/5851)).
- **The arm.** A leaf arms only when its pin holds the partition's WAL floor: inside a
  starvation drive (the WAL GC found it holding the floor), or on its snapshot recheck
  tick when it has live data and no proven checkpoint on any partition. It never arms
  on a write or a routine checkpoint. A split sibling inherits its donor's checkpoints,
  so it is not in that state and does not arm. They are capped at the donor's
  frontier unless the split's consistent cut shows that frontier is past every other
  author's record (see "The claimless advance" below). The
  leaf writes its epoch row once, then claims at every partition it is arming in one
  parallel round, only while no hand-off is open on it. Each claim also returns the
  leaf's foreign high, which the leaf must have replayed past before it advances live;
  its own pre-arm records it applied itself.
- **Deferred hand-off closes.** A split or a consolidation no longer claims at every
  partition when it closes. A split's donor closes its sibling's window itself (see
  "The claimless advance" below), and the shard root only raises its routing
  generation as it links the split. For a consolidation, the shard root, in its own
  turn as it folds the leaf, raises its routing generation without claiming it at
  any partition, and records the close on the receiving leaf's marker with every
  head deferred. A deferred head holds that leaf. Its arm then re-claims the generation
  at the partition, so any write admitted before the raise is either below the
  re-claim's head or refused, and records that head. Resizes, bulk switches and
  range deletes still close eagerly.

**Cost with the pre-arm class.** Per leaf birth or activation: nothing until it
arms. Per stamped or pre-arm append: one further dictionary lookup under the same
lock. Per split or consolidation: one shard-marker write and the receiver's marker
read and write. Per arm: the epoch row read and write, one claim per armed
partition, and one generation-row write per partition only for the first arm there
after a deferred close.

The pre-arm class adds two counters to the fence's set:
`orleans.lattice.wal.append_fence.arm_failures` counts leaf arms that failed at a
WAL partition (the partition stays pre-arm and advances by replay until a later arm
lands), and `orleans.lattice.wal.append_fence.reclaim_allowance` counts a pre-arm
split donor's one extra fresh claim per close (see
[Hand-off fences](#hand-off-fences)), tagged `outcome` = `spent_stale_epoch`,
`spent_row_conflict` or `superseded_after_close`; see [Metrics](metrics.md).

### The claimless advance

Under the pre-arm class a leaf can also advance its checkpoint live **without
arming** ([#5837](https://github.com/NSTA1/Orleans.Lattice/issues/5837)). Every
response to a stamped append reports a bound that covers every record below the
leaf's own append that it did not write: another activation's, an unstamped one, or
a donor's it has not yet been released from. Once the leaf has read past that bound
and every close head on its markers, it may advance there with no claim. A partition
whose latest report did not cover every donor close pending on the leaf has no
claimless view, and the leaf advances there by replay instead.

- **Splits close their own window.** The donor closes its sibling's birth window
  itself once its narrowed span is durable. It first waits for every append it
  started before the narrow and fences its duplicate activations. Then, in one
  marker write, it records a head one above its own highest moved-key record since
  the split's heads (or the heads, when it wrote none), and a deferred bound: the
  donor leaf, its own activation token, and the routing generation its writes were
  admitted under. If an append touching the moved range failed without reporting
  its offset, the head is the allocator head read after the wait instead. A resumed
  close (a recovered split, or the re-drive when the shard root acknowledges the
  link) has no such record. It closes at one above the highest offset any activation
  of the donor allocated, never below the partition's restart or eviction floor. Its
  bound names the shard's current routing generation. A close that fails keeps the
  donor's link obligation, so the split re-surfaces and the link re-drives it; the
  shard root never reads or closes the sibling's marker.
- **The donor's stale high.** The donor's bound stays pending until the sibling's
  own link is witnessed. The shard root records the witness on the sibling's marker
  only after that link's raise of the routing generation is durable. A raise for any
  other link never resolves the bound, and if the raise or the witness write fails,
  the bound stays pending and the division re-surfaces. The witness is kept on the
  sibling's marker as well as on the close, so a donor close written after the link
  (a re-driven or recovered close) has its bound resolved at once.
- **Carrying the close.** The witness ends only the bound. The sibling's stamps
  keep carrying the close at each WAL partition until the sibling arms there,
  re-claiming the close's shard at a generation at or above the witness. One marker
  write then raises the close's head at that partition to the head the re-claim
  returned and marks the partition resolved; a failed write leaves it carried. A
  re-claim below the witness, or a witness from another shard root, resolves
  nothing. From the first coverage-lag tick after the witness, the tick arms a
  carried partition only while the carry **binds** there
  ([#5851](https://github.com/NSTA1/Orleans.Lattice/issues/5851)): the leaf has an
  own applied append above its checkpoint that the tick's advance could not pass,
  and the bound its latest stamped response reported, which covers every close
  carried there, lies above that checkpoint. A partition an arm has already claimed,
  whose resolve write failed, binds too while it holds such an append, whatever its
  bound. The tick checks this in memory first, so a
  sibling with nothing binding reads nothing, and again on its own fresh marker
  read, which alone triggers the re-claim. A carry that binds nothing is left in
  place, so every stamp keeps the close. Each partition is armed once for each
  witness, and again after a failed attempt; it never re-reads the marker for a
  close it cannot resolve. While the close is carried, each WAL partition reports
  the donor's **stale high** for it. That is
  the highest offset of a donor record from any activation other than the closing
  one, whatever routing generation admitted it: a link elsewhere in the shard can
  raise the generation while the close is pending, and a stale duplicate's write
  admitted under the raised one still sits above the close head. Its own forwards are excluded only when they moved keys to this
  sibling. A stamp carries at most two pending closes; while more are pending, the
  leaf does not advance claimlessly.
- **Forwards.** A write a leaf forwards to another leaf before that leaf is linked
  is attributed to every forwarder on its chain as well, up to three hops. A write
  forwarded further is appended unstamped. The first forwarder's own forwards are
  left out of the bound reported to it once its narrow is durable; a write that
  reached a leaf through a later hop of a chain is never left out. That stops on any
  ETag conflict on its state, and a new activation never assumes it.
- **Transfers.** The rows a split donor moves into its sibling are appended under
  the routing generation the sibling's span was established under, attributed to
  the sibling, so they never raise the shared watermark. A transfer that is not
  wholly inside the sibling's span is appended unstamped as before. One refused
  because its generation was re-claimed re-reads the shard's current generation, as
  an admission would: from the shard's marker, read fresh, with no hand-off open
  over the span, and with descent routing both its lowest and its highest key to
  the sibling or, before its link, both to its donor. It then retries routed once,
  and only a failed refresh appends it unstamped.
- **Reachability.** A sibling born by a split is proven reachable at its birth.
  While its donor's bound is pending, a sibling that descent does not yet reach is
  neither proven nor latched unstamped; its decision is deferred until the link.
  Meanwhile it stamps its routed writes pre-arm, so it never raises the shared
  watermark; it never claims or arms, and it proves again after a backoff. That
  holds even for a sibling proven at its birth: it is deferred, and proven again
  once its own link is witnessed and it is reachable. Reachable alone (linked, with
  the witness not yet durable) is not enough. A leaf proven without reading its
  marker proves again before its first claim under the eager gate, and no leaf
  claims or arms while a donor close is pending on it. Once its link is witnessed, a leaf that
  descent does not reach has had its keys moved, and it latches. Orphan repair
  always latches.
- **The split's read position.** Each partition returns its readable head with the
  bounds the donor must have read past, all read in one turn. If the donor's
  frontier is at or above every bound, its sibling starts at the head rather than
  at the donor's frontier. The unstamped bound in that read is filtered by key
  ([#5851](https://github.com/NSTA1/Orleans.Lattice/issues/5851)). The donor
  passes the range it owns, read in the same turn: the whole pre-split range, and
  after a fold the widened one. The partition keeps its 256 most recent
  single-key unstamped records (a set, delete or tombstone) by key, in memory
  only. It returns the highest of those keyed inside the range, or its floor if
  that is higher. The floor is the restart head, raised by every record that
  may touch other keys (a range delete, a transaction terminal, or a record
  naming matched keys) and by every record pushed out of the table. So an
  unstamped write elsewhere in the partition no longer holds the split back. The
  shared watermark every stamped response reports is unchanged. An activation that
  has not yet read its markers reads them once before it takes its first cut, so
  the cut's view of the donor carries every close pending on it; a close recorded
  after that read still caps the cut.
- **Catching up.** Only a replay reads past a foreign or unstamped record, and a
  pre-arm leaf that is neither starved nor stalled does not replay. So when the
  claimless advance, or a split's read position, is held only by a reported bound,
  the leaf's next coverage-lag tick runs the existing replay drive, which reads
  past it. A leaf owing such a read stays resident until it has read past the bound,
  released once it has read nothing further for 30 minutes of drives the replay gate let in (a refused, deferred or yielded drive does not count), because the debt is held only in memory and the drive yields
  while the replay gate is contended; a leaf that idled out owing it left the read that
  next activated it to pay it ([#6166](https://github.com/NSTA1/Orleans.Lattice/issues/6166)). A leaf whose coverage-lag drive of any arm estate load shedding defers is held the same way, until the drive runs or is no longer owed and for at most [`EstateLoadSheddingMaxDeferral`](configuration.md#estateloadsheddingmaxdeferral) plus ten minutes; the two holds share the activation's keep-alive, so ending one never ends the other ([#6913](https://github.com/NSTA1/Orleans.Lattice/issues/6913)).
  A hold by concrete close heads is caught up the same way
  ([#5851](https://github.com/NSTA1/Orleans.Lattice/issues/5851)): the claimless
  advance reads to the close head minus one once its reported bound is passed, and
  a split's read position to the higher of that and the cut's foreign high, which
  includes the stale highs of the closes the donor carries, once the shared
  unstamped watermark is passed. A close head is a target only when no close
  bearing on the leaf is deferred at any partition and no donor bound is pending: a
  deferred head is the arm's to resolve, never a replay's. The replay leaves the
  checkpoint at its own contiguous read position, never at the target, and reads each
  owed partition only to its target, never to the head, even when the drive's
  consistent cut is not taken. It probes, classifies and reads nothing at a partition
  that owes no catch-up: that partition is the stall drive's, and a read stopped at its
  target is not stall progress, so the stall check still reaches it
  ([#5941](https://github.com/NSTA1/Orleans.Lattice/issues/5941)). A drive runs
  once for each partition and target, again only when the target rises, and never
  on a write. A drive that is refused or deferred, or that otherwise does not run
  its replay, leaves the target owed for the next tick.
- **Fetching a missing report.** A leaf's claimless view at a partition is the
  report its latest stamped append returned. An idle leaf whose latest report
  predates a close it now carries has no covering report, and writes nothing that
  would bring one. So on the coverage-lag tick, when that missing report is the only
  hold (no hand-off open, the partition not latched stale, and the checkpoint at or
  past every close head minus one and below the leaf's own high), the leaf fetches,
  read-only, the report a pre-arm append at that partition would carry, records it as
  that append's response, and advances to its own high when the fetched bound allows
  it, never past it
  ([#5851](https://github.com/NSTA1/Orleans.Lattice/issues/5851)). The fetch never
  runs on a write, inside a starvation drive, or at a partition the activation has
  claimed. A WAL shard on an older build that does not know the call turns the fetch
  off for the rest of the activation; any other failure is retried on the next tick.

**Cost of the claimless advance.** Per stamped or pre-arm append: one comparison
for the reader's narrow, a request-context read for a forward chain, and a counter
increment and decrement for the split's wait, with no allocation and no grain call.
A pending close adds one stale-high lookup per close carried. Per forward: one
small array per hop. Per split: one marker write closes the window, and the read of
the heads also returns the bounds; filtering the unstamped bound by key
scans the 256-entry table once per partition. A transfer refused stale costs one view read and
up to four descents (two keys, against the sibling and then its donor) before it retries. A report fetch is one
read-only, interleaving WAL shard call per held partition per tick, answered from memory. The carried-close re-claim
reads nothing on a tick where no carried close binds. Each reported bound or close head that
holds a leaf costs one replay drive on a tick, through the replay permit. A leaf
allocates its two per-partition bound arrays once, on the first such hold.

## Hand-off fences

The epoch fence above stops a stale duplicate of a leaf. The **hand-off fences**
stop a different author: one that appends a record a leaf will own, while handing
keys to it ([epic #5605](https://github.com/NSTA1/Orleans.Lattice/issues/5605), the
design note's section 2). A leaf reads the markers before it advances its checkpoint
over its own writes ([Live checkpoint advance](#live-checkpoint-advance)); a hand-off
in flight holds that advance, and the leaf's checkpoint advances by replay meanwhile.

Every hand-off follows one protocol:

1. **Open.** The initiator records an open marker on the owner before it admits a
   write the owner will own.
2. **Close by fence.** Once the initiator has stopped admitting writes for the
   range, it re-claims its own epoch (a leaf initiator) or its routing generation (a
   shard-level initiator) at every WAL partition, and records the claim heads in the
   owner's marker. Every write admitted before the close was either allocated below
   those heads, or carries the old epoch or generation and is rejected when it
   arrives. A wait cannot replace this: a call can time out while its append is
   still delivered later.
3. **Re-arm by replay.** An owner holds while any marker overlapping it is open, and
   may re-arm only after replaying to a close's heads.

A marker is a row of its own under a reserved grain type: `_lattice_leaf-handoff`
for a leaf, `_lattice_shard-handoff` for a shard root. A missing marker, or one whose
state is not yet initialised, never reads as closed: it holds the owner. A marker is
recorded only while the append-fence gate is open, and every resume path of an
in-flight hand-off opens its marker before its next admission, so a hand-off begun
by an older build, or while the gate was closed, opens one when it resumes.

| Hand-off | Initiator | Marker | Fence at close |
|----------|-----------|--------|----------------|
| Leaf split | The donor leaf | The sibling's, opened at its birth | Once the donor's narrowed span is durable, the leaf's epoch row is raised above every epoch issued and the raised epoch is claimed at every partition; in pre-arm mode the donor does this in its own close, which records its deferred bound, and the shard root's link only raises its routing generation |
| Leaf reclaim | The absorbed neighbour | The survivor's, opened before its range widens | The neighbour's entries are retired at every partition, and the allocator heads are read after the retirement |
| Adaptive split, consolidation fold | The donor shard root | The target shard root's, opened when the migration begins | The donor raises its routing generation, after the reject phase and the drain, and re-claims it at every partition |
| Range delete | The tree's range-delete fence | Every shard root's, range-scoped | The fence raises the tree's range-delete generation and re-claims it at every partition |
| Bulk load, bulk append | The shard root | Its own, `bulk:{operationId}`, opened before the first leaf is created: over the whole shard for a load, from the first appended separator for an append | Once the new leaves are routable, the shard root raises its routing generation and re-claims it at every partition |

**Writes are stamped at admission.** A shard root captures its routing generation
in the same step as its phase check and passes it to the leaf through a new,
stamped leaf write method; the leaf appends under its own epoch and that generation.
A write that reaches a leaf through an existing leaf method carries no generation -
an older shard root admitted it - so it is appended **unstamped** and reported,
never under the leaf's epoch alone. A write rejected because a close re-claimed its
generation is retried from the shard root: the phase check runs again, which
re-routes a key whose slot moved to another shard, and the write is re-admitted under
the current generation. If the partition refused the write at a generation above the
one the shard root holds - its marker row was lost or restored from an older copy -
the shard root raises its generation above that refusal before re-admitting, so a
marker behind the WAL's rows never refuses every write until the deadline. Whoever
calls the WAL append stamps with its own epoch, so a
split's transfers and a relocation, which the receiving leaf appends and applies
itself, are that leaf's own appends.

A WAL partition that receives a stamped write under a generation it has not loaded
(a fresh tree, or the partition restarted or moved) claims that generation itself,
exactly as the writer's re-presented claim would, and then checks the write again
from the start; a close that re-claimed a higher generation in between still rejects
it. Claims of one initiator at a partition run one at a time, so a fresh tree's
concurrent first writes create each generation slot once, and a claim of a generation
the partition already holds needs no storage operation (#5831). A new tree's first
touch reads each partition's generation table and floors once, and each shard root's
routing floor and hand-off marker once, so its fence cost grows with shard roots plus
partitions, not their product (#5987).

**A split close does not supersede the donor.** The donor's epoch raise rejects its
own appends stamped before it. Those are **self-fenced**: refused for the caller to
re-admit under the current epoch, where the narrowed span forwards a moved key to
the sibling, without the donor deactivating. The refusal has the same wire shape as
a superseded activation's, which every caller and an older shard root already retry.
The close's epoch raise and a raise after a floor refusal are one write: whichever
starts second joins the first, so the two never conflict on the activation's own row.

The close's heads bound every append the donor makes under its old epoch
([#5664](https://github.com/NSTA1/Orleans.Lattice/issues/5664)):

- **Admission decides the stamp.** A write is admitted against the donor's hand-off
  closes, before its span check. If a close happens before the write reaches the WAL,
  the write is self-fenced and re-admitted, rather than stamped with the raised epoch.
- **Every partition is claimed.** The close claims the raised epoch at every
  partition, including one whose claim a WAL shard restart reset and one the
  activation never wrote, so a duplicate is refused there too. The raise is held in
  the leaf's own entry at each partition, never in the partition's shared retired
  floor, which every other leaf's claims are checked against.
- **No fence, no close.** If the activation's view of the gate is closed after it has
  stamped, the close cannot raise its epoch. The marker stays open until a later
  close can.

**A duplicate of the donor is fenced too**
([#5841](https://github.com/NSTA1/Orleans.Lattice/issues/5841)). Another activation of
the donor that loaded its state before the split still holds the old span. It could
claim, or arm, after the split, then append an epoch-only write of a moved key that
nothing routes to the sibling. Two ordered pairs prevent it:

- **The split writes, then reads.** Only once its narrowed state is durable does the
  split read the leaf's epoch row. If any activation has ever claimed, the split
  raises the row conditionally on what it read and claims the raised epoch at every
  partition. A duplicate that claimed before that read is refused at its next append,
  whether or not the splitting activation itself ever claimed.
- **A claim writes, then reads.** A claim writes the epoch row first, then reads the
  leaf's own state row fresh. If that row's ETag is not the one the activation holds,
  the activation is stale: it claims nowhere, and every append waiting on the claim
  is refused. The read is serialised with the activation's own persists, so its own
  write in flight never reads as another's.

Between them, either the split sees the duplicate's claim, or the duplicate sees the
narrowing. That needs the storage provider to give strong read-after-write across
clients for both rows: a write that has completed is visible to any later read. The
Azure Table and in-memory providers give it; a provider with session or eventual
consistency does not.

In pre-arm mode the live donor drops its epoch at the split's counted close, locally and
with no I/O, just before its own close raises the row (#5837, rule S). If it had
claimed, it adopts the raised epoch and its claims from that fence; otherwise its next
appends go pre-arm, which the routing generation fences, and its next arm claims afresh,
through the same write-then-read claim. A stamped append it had in flight at the dropped
epoch is refused and retried, not treated as a supersession. If the donor re-arms before
the link, a refusal at its new epoch, or a conflict on its next row write, gets one more
such fresh claim per close. Without one, the live donor would deactivate on every split.
The same rule stops a leaf from deactivating itself after it raises its epoch above
a retired floor ([#5643](https://github.com/NSTA1/Orleans.Lattice/issues/5643)).

**Range deletes are fenced at the tree.** A range-delete record is replayed by every
overlapping leaf of every shard, so the fence belongs to the tree. Before any shard
appends, the range delete opens an **intent** at the tree's range-delete fence grain,
which records the range and a deadline (the silo's response timeout less a margin),
opens a range-scoped marker on every shard root, and hands out the tree's current
range-delete generation. Every shard's walk is stamped with it, so the close's one
re-claim per partition fences every walk at once. The delete returns once every
walk has, and reports that to the fence without waiting for the close, which only lets
leaves re-arm. The fence closes the intents of deletes that have ended **together**,
with one generation raise and one re-claim per partition: once no delete has ended for
250 ms and none is still walking, or at most 2 s after the first of them ended (or as
soon as 16 have). A per-tree reminder closes an intent whose deadline passed, so a
fan-out whose caller died, or an intent whose fence was lost before it closed it, is
closed all the same. Two limits follow. A range delete that starts while a close is
running waits for that close. And in an unbroken stream of deletes over one range some
marker is always open, so the leaves in that range keep advancing by replay until the
stream pauses.

**A burst of range deletes writes each shard's marker once.** Rather than a marker per
delete, the first delete of a burst opens one token over the whole key range on every
shard, and each delete then records its own range, and later its close, in the fence's row
only: a **range-delete window** ([`RangeDeleteWindowIdleTimeout`](configuration.md#rangedeletewindowidletimeout)).
When a leaf asks to advance, its shard root reads its own marker and then the fence's row,
and holds the leaf only if a delete still open overlaps it. If the row is missing, cannot be
read or does not name the token, the token stands and every leaf holds, so a shard root or
a fence on a build without the window is slower and never unsafe. A delete is handed the
generation only once the token is open on every shard it fans out to, including one a split
or a reshard added during the burst. When no delete has used the window for the idle
timeout, each shard takes its closes, each over its own range, in one write.

A walk rejected after a close re-stamps
only while its **own** intent is still open, and otherwise goes on unstamped. The
intent is marked closing, durably, before the close's first re-claim, and the open
check is answered by the same non-reentrant grain, so it can never hand out the
post-close generation to a walk the close has already fenced. A range-delete walk
that reaches a shard root through the existing method - replication apply, a resize
or reshard shadow forward, a fan-out begun while the gate was closed, an older
caller - is appended unstamped, by design. The record, its result and its feed are
unchanged; range-delete records are fenced, never clipped.

**The bulk birth hint.** A bulk load or bulk append records a **birth hint** - one below
a head of every WAL partition read before its first leaf is born - in the shard's marker row,
in the same write that opens its marker and before it creates its first leaf; a resume
of the same operation reuses the stored hint. Each chunk of a streaming import - a
**run** - reads the heads afresh, or takes the heads of the fence it folds (below): a
lower hint is never above a record the leaf has not applied, but it lengthens the
replay, and a hint reused across a run would make each later chunk's leaves replay
everything the run had appended before it
([#6160](https://github.com/NSTA1/Orleans.Lattice/issues/6160)). Once the switch has moved into its new leaves every row the shard held
in their range before it - the old rightmost leaf's rows for an append, the rows a
batch write stored on the replaced root for a load (see
[Bulk Loading](bulk-loading.md#rows-the-append-meets)) - each new leaf's projection
checkpoint is set to the hint, so a cold activation replays the log from there rather
than from its start. Every row such a leaf owns was then appended after the hint. When
that cannot be shown - the old rightmost leaf is hosted by an older build or the gate
was closed, so its rows were not moved, or a load crashed after publishing its root -
the hint is not applied and the new leaves replay from the log's start, as before. A
bulk load's leaves take the hint as they are born, capped as described below, rather
than once the switch completes, so no leaf holding loaded rows meets a checkpoint tick
with no checkpoint (#6160); an append's leaves take it only after the narrow has moved
the old leaf's rows, since a narrow that fails moves none. A
load into a never-written shard opens no switch and stores no hint, but it reads the
same heads before its first leaf is born and sets each leaf's checkpoint to them once
its root is published
([#6152](https://github.com/NSTA1/Orleans.Lattice/issues/6152)): a write reaches a
leaf only after the shard has a root, so no row of that shard lies below them. A
bulk load then closes its switch by fence, removing the hint in the same write. A bulk
append leaves its switch open for the run, which only holds its leaves on the
replay-based advance longer: a close per chunk would cost a claim per partition and
two marker writes, and reject every concurrent stamped write of the shard once, per
chunk. The completed switches of a shard are closed together, by one fence and one
marker write, when eight have accumulated (folded into the next chunk's open write,
whose hint then becomes the fence's heads), when no chunk has reached the shard for
five seconds, or by the next bulk load; a fresh activation folds them into its first
chunk. A switch that an append opened and then abandoned before it recorded its graft
is closed the same way, without its hint. A bulk load also waits, before it reads the
root it replaced, for the batch writes admitted before it published its own; a run's
fence waits likewise, which only lowers the number of writes it rejects.

**Writes in flight at a read position.** A leaf write checks its span, appends its WAL
record and only then stores its row, so a head read while such a write is between its
append and its store lies above a record the leaf has not applied. Were the activation
to die there, a new leaf born at that head and the narrowed donor, whose span no longer
covers the key, would both skip it. So the old rightmost leaf, before it narrows to a
bulk append's low bound, and a dividing leaf, after it reads the heads that become its
sibling's read position and before its intent is persisted, both wait for the writes
they admitted earlier to finish ([#5706](https://github.com/NSTA1/Orleans.Lattice/issues/5706)).
The wait is bounded, so a slow write never fails a bulk chunk. A narrow that times out
still narrows and hands over its rows, but its new leaves get no read position and read
their range from the log's start; a write that ends later is stored on the new leaf before
it is answered ([#7149](https://github.com/NSTA1/Orleans.Lattice/issues/7149)). A leaf an
earlier attempt already narrowed forwards its later out-of-span writes and does not wait. A
division that times out is declined (split_attempts outcome commits_in_flight)
and tried again: the leaf asks for it with a pause that grows from 1 to 30 seconds, and
so does its next write. A division resumed from its persisted intent cannot
wait - a write blocked on the gate it holds would be among those it waits for - so it
gives neither leaf a read position and the sibling replays its range from the log's
start. The marker's close heads do not cover this: they gate the live advance's arming,
not the read position a new leaf replays from.

**Records another author appended.** The drain covers the old leaf's own writes only.
A record of the moved range that another author appended - another shard's
range-delete walk, a duplicate activation of the old leaf, a 10.2.0 silo during an
upgrade - and that the old leaf has not replayed lies above how far it has replayed,
and below the heads. So a new leaf never starts reading higher than that: per WAL
partition, an appended leaf applies the lower of the birth hint and the old rightmost
leaf's checkpoint, read in the same step that narrows it, and a split sibling the lower
of the heads and its donor's checkpoint, read before the division's intent is persisted
([#5752](https://github.com/NSTA1/Orleans.Lattice/issues/5752)), where a donor that was
born just before and has not read a partition yet counts the position its own birth gave it
([#7042](https://github.com/NSTA1/Orleans.Lattice/issues/7042)), and a bulk load's leaves
the lower of the birth hint and the lowest checkpoint of the leaves of the root the load
replaced, each read in the same call that copies that leaf's rows into the loaded tree
([#5766](https://github.com/NSTA1/Orleans.Lattice/issues/5766)); a load that replaced no
root, or whose replaced leaf is hosted by an older build, applies no hint. Because that
cap holds a new leaf at wherever the old leaf last replayed, which for a leaf serving
only live writes can be far behind the head, the old rightmost leaf of an append is
driven to the head before the append reads its tail, and each replaced leaf of a load
before it reports its checkpoint (#6160). The drive is best effort: a leaf that cannot
be driven keeps its lower checkpoint, which is only a longer replay. The checkpoint is
inclusive - a leaf replays every record above it - so it is taken as it is: one above
it is exactly the first record the old leaf had not applied. Before the narrow the old
leaf still declares the whole range, so its replay applies such records rather than
stepping past them; after it, a replay steps past them, which is why a graft resumed
on a leaf an earlier attempt already narrowed applies no hint. A lower read position
only lengthens the new leaf's first replay.

The old leaf's frontier is its in-memory projection checkpoint. Its replay moves it -
to the end of its activation replay, then by any later replay - and the live advance
moves it over the leaf's own writes only while armed, behind the append fences; a write
applied in memory never moves it on its own. A checkpoint hint also moves it: a split
sibling's or bulk-born leaf's read position, and a split donor's own advance, each
capped as described here - the donor advances to the same capped heads its sibling
starts from, which is a no-op wherever it has a frontier
([#5756](https://github.com/NSTA1/Orleans.Lattice/issues/5756)). So the frontier is
contiguous: every record at or below it has been applied. A partition on which the old
leaf has scanned nothing (it activated on an empty partition and has not replayed
since, or was born from such a leaf) has no frontier, reported as -1. There an appended
leaf applies no hint, as in 10.2.0. A split sibling with no read position would replay
the whole log and seed its birth pin on the sentinel that blocks the tree's WAL trim.
So a split gives it one below the head only with a proof that the donor holds everything
there: the partition's cut reports no record of another author that the donor has not
read, and none of the donor's own writes failed with an unknown outcome
([#7042](https://github.com/NSTA1/Orleans.Lattice/issues/7042),
[#7075](https://github.com/NSTA1/Orleans.Lattice/issues/7075)). In a new tree that takes
ordinary writes the proof is there. Without it the division is declined, the donor reads
the log at once, and it divides afterwards in the same way, also without a further write;
from then on it has a frontier. A donor
that holds a range delete back, because it is still reading the log, is declined the same
way. While a cluster still runs a silo of an earlier build there is no such proof, and a
donor without a frontier reads its log once before it divides.

A donor that no longer advances to the heads may reactivate onto a snapshot captured
before it split, which still holds the rows the split moved to its sibling. Replay
never removes a key outside the declared span, so rehydration drops every row at or
above a completed split's key that the leaf no longer declares; the sibling holds all of
them. A row below that key - one a later bulk narrow stranded, owed to the graft's
relocation - is kept.

**A hinted leaf captures before it persists**
([#5877](https://github.com/NSTA1/Orleans.Lattice/issues/5877)). A split sibling's birth
hint, or a bulk switch's, can give a leaf its first checkpoint at a partition that no
durable snapshot covers. Persisted as it is, that checkpoint would sit above the leaf's
coverage, and a kill or a failed capture before the next capture would leave the next
activation to repair at activation or replay cold. So every flush of such a checkpoint -
the coalescing flush, the coverage-lag tick's bank step, an explicit flush and the
graceful-deactivation flush - first captures the leaf's cache, claiming the hinted
checkpoint. A partition still uncovered after that capture is held back from the write
and stays pending, so its persisted checkpoint stays at -1. A failed capture is retried
once per coverage-lag tick or at deactivation, never once per flush, and is not charged
to the zero-coverage repair budget. A partition a snapshot already covers pays nothing
new, and a leaf's own split advance and its live advance keep their existing path.

**A head is one past a checkpoint.** A WAL head is exclusive - the next offset the log
will assign - while a leaf's checkpoint is inclusive - the last offset it has applied, and
it replays every record above it. So every head a split or a bulk operation reads becomes
a read position one below it, for the split sibling, the split donor's own advance, the
sibling's birth pin and the bulk birth hint alike
([#5760](https://github.com/NSTA1/Orleans.Lattice/issues/5760)). Taken as it is, a head
would skip the record first allocated at it, which, written by another author, no leaf
would then apply; one below re-applies at most one record, which last-writer-wins makes
idempotent. A read position of 0 therefore means offset 0 is applied and is stamped and
pinned as a real offset; only a negative one means nothing applied.

**Coordinator terminals** carry the coordinator-terminal stamp class described in
[Append epoch fencing](#append-epoch-fencing), so a saga does not raise the reported
unstamped offset of every partition it touched.

**Rolling upgrades.** Every new call - a stamped leaf or shard-root method, a marker
call, the range-delete fence - is made only while the gate is open. A callee on an
older build that answers with the definite "method unknown" failure is re-issued
through the existing, unstamped method; any other failure keeps today's semantics.

**Cost.** No allocation or grain call is added to a write: the routing stamp is a
call argument, and the leaf's dispatch helpers are pooled. Per shard root: one
marker-row write the first time it admits a write with the gate open. Per split:
one marker write at the sibling's birth, one epoch-row write and one claim call per
partition the donor had claimed, and one marker write at the close. Per reclaim: a
marker write, a retirement call per partition and a marker write. Per slot
migration: a marker call to the target at each phase, one generation re-claim per
partition at the close. Per range delete: one fence-grain call to open and one to
close, one marker write per shard to open and one to close, one generation re-claim
per partition, and the reminder only while an intent is open. Every overlapping
leaf of the tree is held for the delete's duration. Per purge: a read and a
conditional delete per fence row, and a floor write per step. Per WAL partition
activation: one floor-row read at its first routing-generation claim. Per shard root
of a re-created tree: one floor-row read before its marker first reads initialised,
and, when the floor is above 0, one fence-grain call and one claim per partition.
Per bulk load: one read of each partition's head and one marker write to open, one
checkpoint-hint call per new leaf, and one generation raise, one generation re-claim
per partition and one marker write to close. Per bulk-append chunk that creates leaves:
one marker write to open and one checkpoint-hint call per new leaf; the heads are read
once per run, and the close - one generation raise, one re-claim per partition and one
marker write - is paid once per eight chunks and once at the run's end. The old
leaf's replay frontier rides the narrow's existing reply, and the read gates of
relocated rows cost one marker call per saga per appended leaf, only when those rows
carry saga state. The in-flight
drain adds two counter updates to each leaf write, on fields the activation already
owns, and no allocation or call.

**Purging a tree's fence rows.** The per-tree rows - each shard root's
`_lattice_shard-handoff` marker, each partition's `_lattice_wal-routing-generations`
table with its slots for the shard roots and the range-delete fence, and the range-delete fence
grain's own state - are retired when the tree is purged
([#5668](https://github.com/NSTA1/Orleans.Lattice/issues/5668)), before the purge
removes the tree's registry entry, which is what frees the id for re-use. A soft
delete retires nothing, so a recovered tree keeps every row.

The purge first reads every row. It then raises every initiator's routing floor
(`_lattice_tree-routing-floor`, one floor per shard root and one for the range-delete
fence) to the highest generation any row holds, in one write, before it deletes
anything. It then retires the fence's state, the markers, and each partition's
entries, in that order. A row that moved since the read is covered again before its
delete. A failed step keeps the registry removal owed, and the purge's re-drive runs
the retirement again. A partition hosted by a 10.2.0 silo answers the retirement
call with the definite "method unknown" failure, and its rows are deleted straight
from storage.

The floors keep a purged incarnation's generations from recurring:

- A WAL partition refuses a routing-generation claim at or below its initiator's
  floor. This check is load-bearing, not an optimisation: it is the one seam every
  generation passes before a stamped append under it is admitted.
- A write a shard root admitted under a generation at or below that initiator's
  floor is never re-stamped
  ([#5705](https://github.com/NSTA1/Orleans.Lattice/issues/5705)). Its seam retry
  surfaces the deleted-tree outcome rather than raising the generation above the
  floor or re-admitting under the re-created tree's. A shard root that saw its marker
  and then finds it gone under a floor covering it never re-creates it.
- A re-created tree seeds every first generation, its shard roots' and its
  range-delete fence's, at its initiator's floor plus one.
- A re-created shard root's first initialisation is a fence. Before its marker reads
  initialised, it has the range-delete fence claim its seeded generation at every
  partition, claims its own, and records the heads as a close. So a write the purged
  incarnation appended between the purge's log trim and the retirement lies below
  heads the new leaves must replay past before the live advance re-arms them. A tree
  id never purged has floor 0 and claims nothing extra.

**A purge that finished on a 10.2.0 silo** retires nothing, so its markers survive.
A shard root that re-seeds the purged root catches up before it lifts the purge
tombstone. A marker that holds a generation or reads initialised was left by the
earlier incarnation, since only that shard root sets either, and only after it has
seeded. The shard root raises its own floor over that generation and resets the
marker, so it seeds above the floor through the first-initialisation fence. It
raises only its own floor: shards of the re-created tree re-seed one at a time while
the tree is live, and raising any other initiator's floor could cover a generation
that initiator already holds.

Three residues remain, all bounded:

- **One floor row per purged tree id.** It must outlive every row it covers.
- **Rows a purge never retires.** That is a purge that finishes on a 10.2.0 silo, a
  system tree's purge, or the purge of a retired physical copy whose id stays
  registered as a live logical tree. Neither of the last two ids is freed for a
  re-created tree. Each is bounded by the tree's shards times its partitions. The
  fence's per-leaf rows are swept separately
  ([#5634](https://github.com/NSTA1/Orleans.Lattice/issues/5634)).
- **Mixed-version re-creation.** After a purge that finished on a 10.2.0 silo, two
  cases are not caught up: a shard root whose re-seed itself ran on a 10.2.0 silo,
  and the range-delete fence's state the earlier incarnation left. A re-created
  incarnation can then reuse a generation that a straddling write or range-delete
  walk of the purged incarnation still holds. To do harm, that straddler's seam
  retry must outlast its operation's deadline across:
  1. the gate closing for the 10.2.0 silo;
  2. the purge settling on that silo;
  3. the id's re-creation;
  4. the gate reopening once the upgrade completes.
  Do not purge trees while a rolling upgrade from 10.2.0 is in progress.
The hand-off counters are `orleans.lattice.wal.append_fence.handoff_markers`,
`.unstamped_appends` and `.self_fenced`; see [Metrics](metrics.md).

## Live checkpoint advance

A leaf whose WAL partition holds no record it has not read, other than its own
writes, may advance its projection checkpoint over those writes without replaying
them ([#5570](https://github.com/NSTA1/Orleans.Lattice/issues/5570),
[#5572](https://github.com/NSTA1/Orleans.Lattice/issues/5572),
[#5593](https://github.com/NSTA1/Orleans.Lattice/issues/5593); design note section 1).
Before it, a leaf written only through the live path banked no usable durable pin
until its coverage-lag timer had spent a replay permit reading its own writes back,
so a fresh tree held its WAL floor for up to
[`LeafSnapshotMaxCoverageLagSeconds`](configuration.md#leafsnapshotmaxcoveragelagseconds).

**When a leaf may advance.** Per partition, the activation advances its checkpoint to
the highest offset its own applied appends returned, and only when every one of these
holds; otherwise the checkpoint advances by replay, as before. These are the rules for
a partition the activation has claimed. Under the pre-arm class a partition it has not
claimed can also advance, by the rules in [The claimless advance](#the-claimless-advance):

1. **Claimed.** The activation holds a claim at the partition under its current epoch,
   and its view of the append-fence gate is open.
2. **Read to the claim head.** Its checkpoint has reached the claim head minus one:
   it has read everything allocated before it claimed, including an acknowledged write
   of a stale duplicate activation (#5593). A new tree's first leaf claims at head `0`
   and needs no replay; an existing leaf replays to its claim head once.
3. **No hand-off open.** Its marker is initialised, no token is open on it, and no
   token on its shard root's marker overlaps its key range. An existing leaf adopts its
   shard root's initialised flag once it has no split in flight.
4. **Read to every close.** Its checkpoint has reached the heads every closed hand-off
   overlapping it recorded.
5. **Read past every reported unstamped append.** Its checkpoint is at or past the
   highest unstamped offset the partition reported to it. A write through an unstamped
   leaf method reports itself, so it too falls back to replay.
6. **Quiescent.** Every own append the activation issued has been applied, none failed,
   no saga prepare is pending, and no replay is running. An append refused before
   anything was allocated - the self-fence of a write admitted before a hand-off close, a
   stale routing generation, or a single-record clock-floor refusal - is released, since
   it left nothing to apply and its write is retried (#5708). Any other failure, such as
   a timeout, may have landed a record, so it holds the advance for the activation.

The advance also holds for the whole leaf when the leaf has no shard slot, when it
covers no key range but has siblings, when the grain storage provider's ETag check
did not report the provider fenced at silo start
([The grain storage provider must enforce ETags](configuration.md#the-grain-storage-provider-must-enforce-etags)),
or when it is suspected to be an orphan: the shard root's descent for its low key does
not reach it, or orphan repair is running. The markers and the shard root's view are
read fresh on every attempt; the shard root answers on an interleaving, read-only call,
so a serial shard-root turn that calls the leaf cannot deadlock against it.

**An unreachable leaf never appends stamped (#5709).** An orphan - a leaf in the
sibling chain that descent no longer reaches, often sharing a live leaf's bounds - can
still be handed a write by a span forward from its neighbour. If it stamped that write,
the live leaf owning the same keys could advance past it unread. So before an
activation's first epoch claim, the leaf asks its shard root, once, whether descent for
its low key reaches it. If it does not, and no hand-off marker is open on it, the
activation claims nothing and appends unstamped: every append is reported to the leaves
sharing the partition, whose replay applies it by key range before they can arm. One
such answer leaves the leaf undecided rather than latched (#5872), because descent can
transiently miss a leaf it reaches: for a backoff the leaf appends unstamped, never
pre-arm and never claiming, then asks again. A reachable answer proves it; a second
unreachable answer after the backoff latches it unstamped for the rest of its life. It
latches on the first answer when its orphan status is structural: orphan repair is
running on its range, a reclaim has absorbed it, or a newer activation has superseded
this one. A split sibling the parent has not yet learned of is exempt: it is born under
its donor's open marker and admits only keys the donor has narrowed away. The advance
tick and a split's cut repeat the check under the same rule; an unconfirmed answer at
the cut means the split takes no birth hint from it. If the shard root cannot be asked,
or its descent could have taken a stale route (#5876) - through an internal node that
has divided while its parent does not yet route to the new half (every internal node
reports the key it divided at, and the descent checks it), or across a change to the
shard's root, a bulk graft or a shard split - the answer is no verdict: the leaf appends unstamped and asks again after a backoff, a
split transfer's routing is not refreshed on it, and the orphaned-leaf audit reports the
leaf as `RoutingInMotion` rather than judging it.

**Rolling upgrade.** A shard root on a build without the three-valued descent - 10.2.0, or
any earlier build of this branch - cannot answer a leaf's reachability question: the call
fails, and the leaf treats the failure as no verdict, appending unstamped and asking again
after a backoff. It never proves, latches or claims on such a root, so the only cost of a
mixed cluster is the unstamped appends until the shard root is upgraded. Orphaned-leaf repair never folds an orphan's
rows; it clears an orphan only after proving every row it holds is readable from the
reachable owner.

**Where it runs.** On the coverage-lag tick and at the start of a starvation drive, so
the tick banks a snapshot and a usable pin for a live-written leaf without taking a
replay permit.

**Bulk-loaded leaves** are held while their shard's `bulk:` switch is open over their
range, and arm once it has closed and they have read to its heads and their claim head.
Their checkpoint starts at the [bulk birth hint](#hand-off-fences) where one was
applied, which shortens their activation replay; where none was, they replay from the
log's start, as before. Arming needs no bulk-specific rule.

A bulk operation seeds its leaves before it publishes them, and **the seed claims no
append epoch** ([#5812](https://github.com/NSTA1/Orleans.Lattice/issues/5812)). Under
the open switch the seed carries the shard root's routing generation, read after the
switch's marker opened. The WAL partition admits it only when that generation matches
the one it has loaded, never on an absent entry, and does not report it as unstamped:
every leaf that can own a seeded row is held on the switch until it reads to the close
heads, and every close re-claims the generation, which refuses a seed still in flight
from an abandoned attempt. A bulk-born leaf's first claim at a partition is made by its
first live write, once it is reachable, exactly as a normally born leaf's is. A shard
with **no root** when a bulk load begins, such as a restore shadow or a snapshot
destination, has no leaf for a switch to protect: the load opens no marker, stores no
hint and runs no fence, and seeds unstamped, which every partition admits and reports.
The load checks, in the same step that publishes its root, that no batch write seeded a
root meanwhile; if one did, it opens its switch then, relocates that root's rows and
closes by fence, as on any other shard.

**Rolling upgrades.** Nothing arms while the gate is closed, and the leaf issues no
marker read and no shard-root call while no partition is claimed and the pre-arm gate
is closed, so a shard root on an
older build is never asked for its view.

**Cost.** Nothing is added to a write: the tracker is a counter and one offset per
partition, updated as an append completes, and a refused append adds one interlocked
increment. Only a leaf with own writes above its checkpoint does anything on a
coverage-lag tick, and then:

- the leaf reads its own marker row and makes one shard-root call;
- the shard root reads its marker row and descends for the leaf's low key, the same
  traversal it routes a write by, and returns only the marker's projection onto the leaf's
  range (an immutable value, so a same-silo call copies nothing);
- the leaf decides on a per-activation copy of its offsets and computes close heads per
  partition, allocating no array.

A leaf with nothing to advance, or with no partition claimed while the pre-arm gate is
closed, reads nothing and makes no
call. Once per leaf, a marker write adopts its shard root's flag. Once per activation,
before its first claim, one shard-root call proves the leaf is reachable; a leaf that is
not also reads its own marker row.

## Relationship to replication

Cross-cluster replication is an **additional consumer** of the same WAL - not
a parallel pipeline. The replication change feed reads `LatticeMutation`
envelopes from the WAL, applies them on the peer cluster through
`IReplicationApplier`, which writes them into the peer tree through its
per-tree apply path, and acknowledges its progress through the same cursor
registry that GC consults.

The single-cluster and multi-cluster code paths are identical up to the point
where replication transports an envelope across a network boundary. There is
no "replication mode" that changes how a foreground commit durabilizes - the
commit always appends to the local WAL, and replication is purely additive.

See [`../lattice.replication/replication-drivers.md`](../lattice.replication/replication-drivers.md)
for the driver-grain scheduling model that consumes the WAL on each peer.

## Configuration

The knobs below shape WAL retention and replay; defaults suit most workloads.
They are a subset: the full WAL option set - batching and pipeline depth,
admission and saturation, GC cadence, and the materialiser pin store - is in
the [Options Reference](configuration.md#options-reference).

| Option | Default | Purpose |
|---|---|---|
| `MaterialiserCheckpointInterval` | 5 seconds | Time-driven flush of any pending projection-checkpoint advance. Set to `Timeout.InfiniteTimeSpan` to disable the time trigger and rely solely on the entry-count trigger. |
| `MaterialiserCheckpointEntries` | `5_000` | Entry-count trigger: forces a checkpoint flush once this many advances are pending, regardless of `MaterialiserCheckpointInterval`. Bounds the worst-case replay cost when the steady-state apply rate is high. |
| `MaxLeafReplayEntries` | `10_000` | Per-leaf replay size above which a cold activation logs a warning and increments `orleans.lattice.leaf.activation_replays_over_budget`. It counts the entries the leaf actually applies after its ownership filter, and it is a cost signal only: the leaf still tail-replays in full, and exceeding it never routes to `ProjectionRebuildPolicy` (issue #1738). |
| `LeafProjectionRetention` | 7 days | Age beyond which a persisted checkpoint is flagged as a cost signal only - the leaf still tail-replays and never falls off-log on age alone. The activation path currently supplies a zero age, so the trigger does not fire from activation today. Set to `Timeout.InfiniteTimeSpan` to disable the age-based trigger. |
| `ProjectionRebuildPolicy` | `SnapshotThenWal` | Recovery strategy consulted only on genuine loss (the WAL trimmed past the checkpoint with no covering snapshot); today every policy refuses the leaf with `LeafProjectionStaleException`. See [`projection-rebuild.md`](projection-rebuild.md). |
| `WalRetention` | `null` (disabled) | Wall-clock hard ceiling on retention: entries older than `now - WalRetention` fall off the log even if a consumer still pins them. The only knob that trims past a stuck consumer - set it where unbounded growth is unacceptable. See [How the retention bounds interact](#how-the-retention-bounds-interact). |
| `WalMaxRetainedBytes` | `null` (disabled) | Advisory per-tree byte ceiling that schedules byte-pressure trim work, but only within the safe consumer frontier. See [Tree Storage](tree-storage.md#advisory-byte-pressure-wal-retention). |
| `WalBytePressureReclaimTarget` | `0.8` | Low-water hysteresis fraction of `WalMaxRetainedBytes` that disarms the byte-pressure policy after a trim. Inert unless `WalMaxRetainedBytes` is set. |
| `ReplicationClockFloorLag` | 60 seconds | How far a replicated tree's [clock floor](#clock-floor-replicated-trees) trails the wall clock. It is also the shortest time an idempotency key stays usable on a replicated tree. Must be between one second and one day. |

The WAL provider itself is registered separately - through a storage package's
helper such as `AddAzureTableWalStorage` or `AddFileWalStorage`, or `siloBuilder.AddWalStorage(...)`
for a custom provider (a replicated host can also supply a per-tree resolver
through `LatticeReplicationOptions.WalStorageProvider`). See
[`wal-storage-providers.md`](wal-storage-providers.md) for the provider seam
and the in-memory, file, and Azure Table providers.

## Observability

The commit pipeline's primary instrument is the per-step latency histogram
below. The leaf write-duration histogram described under
[Commit pipeline](#commit-pipeline), and the WAL writer and shard instruments
catalogued in [Metrics](metrics.md), complete the picture.

| Instrument | Type | Tags | Meaning |
|---|---|---|---|
| `orleans.lattice.wal.append.floor_refusals` | counter (`{entry}`) | `tree`, `shard`, `tenant` | Fresh local writes a replicated tree's partition refused below its [clock floor](#clock-floor-replicated-trees). A sustained rate points at silo clock skew or a write pipeline stalled for longer than `ReplicationClockFloorLag`. |
| `orleans.lattice.leaf.commit.duration` | histogram (ms) | `tree`, `step` (one of `wal`, `apply`, `digest`, `observer`) | Per-step latency of the foreground commit pipeline. The `wal` step is the durability cost; `apply` is the in-memory merge plus any relocation or split it triggers; `digest` hands the write's projection-digest change to the parent internal node - with the default `DigestCoalescingWindowMs` it schedules, or joins, a publish sent when the window elapses, so it includes the cross-grain publish itself only when the window is `0`; `observer` is the publish under the commit-log scope. |

The bundled Grafana dashboards consume these instruments directly; see
[`../lattice.dashboards/README.md`](../lattice.dashboards/README.md).

## Related surfaces

- [`wal-storage-providers.md`](wal-storage-providers.md) - pluggable backend
  contract and the in-memory, file, and Azure Table providers.
- [`projection-rebuild.md`](projection-rebuild.md) - drift detection and the
  fall-off-log rebuild path.
- [`tombstone-compaction.md`](tombstone-compaction.md) - how reaped tombstones
  interact with WAL retention.
- [`configuration.md`](configuration.md) - the full `LatticeOptions` surface.
- [`wal-causal-plus.md`](wal-causal-plus.md) - causal+ entry-schema
  extension (vector clock + dependency summary slots on `WalRecord`).
- [`../lattice.replication/wal.md`](../lattice.replication/wal.md) - the
  replication-side overlay: partitioned sink, producer-side filters,
  and the `MutationCategory.Maintenance` skip.
