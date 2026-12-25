---
agent_spec: "docs/agents/api/lattice.json"
---

# Snapshots

Orleans.Lattice supports copying a tree into a new destination tree: an offline
snapshot is a point-in-time copy, and an online snapshot keeps mirroring the
source's writes until it completes. Snapshots are useful for backups, creating read-only copies for
analytics, or forking a dataset for experimentation.

## Snapshot Modes

For the consistency contract of each mode, see
[Consistency](consistency.md#maintenance-operations).

### Offline (`SnapshotMode.Offline`)

The source tree is **locked** (its shards marked as deleted) at the start of the
snapshot. Each shard is unlocked individually after its entries have been copied,
so earlier shards become readable again while later shards are still being
processed.

Each shard follows this phased pattern:

1. **Lock** (once) - mark every source shard in the copied range (see
   [Requirements](#requirements)) as deleted. The intent is persisted
   before marking so that a crash mid-lock can be recovered.
   A shard counts as locked once the batch writes it had let in before have ended. If one has not after
   5 seconds, the step fails and is repeated, like any failing step (see [Crash Safety](#crash-safety)).
   Once every shard is locked, the snapshot waits up to 5 seconds for open atomic
   batches to be decided, asks which are committed, and stores the answer. All shards are copied by it, so a batch that
   commits later, while the shards are copied one after the other, is on none of them.
2. **Copy** - drain live entries from the source shard's leaf chain, sort them,
   and bulk-load into the corresponding destination shard. An atomic batch that is
   committed but not yet carried out on the shard is copied with its new values and
   deletes; one that is not decided is left out.
3. **Unmark** - restore the source shard to normal operation.

Shards are processed sequentially. Earlier shards become readable again before
later shards are copied.

The snapshot's coordinator drives these steps from a grain timer that ticks
every two seconds, and each tick takes as many steps as fit in a bounded slice
(`LatticeOptions.BackgroundDrainMaxDuration`, capped at five seconds) rather
than one step per tick, so how long the source stays locked is set by the copy
work, not by the timer. A tick ends early when a step fails, so the step's one
retry waits for the next tick
([#5455](https://github.com/NSTA1/Orleans.Lattice/issues/5455)).

### Online (`SnapshotMode.Online`)

The source tree **remains available** for reads and writes during the snapshot.
Each shard's live entries are drained, keeping their source HLCs, while the
shadow-forward primitive mirrors the source's live mutations to the destination
shard with the same index; a last-writer-wins merge on the destination
reconciles a mirrored write with the drain's copy of the same key. Typed CRDT
deltas (`ApplyCrdtDeltaAsync`, `ApplyCrdtDeltaManyAsync` and the typed accessors
built on them) and bulk appends (`BulkAppendChunkAsync` and the streaming
`BulkLoadAsync` extension) are mirrored as the rows they left on the source.
When a mirrored or drained CRDT row meets a CRDT row the destination holds of
its own - one it folded from a mirrored saga terminal - the destination joins
the two states rather than keeping only the last-writer-wins winner
([#4618](https://github.com/NSTA1/Orleans.Lattice/issues/4618)).

Atomic-write sagas are carried over whole. Once every source shard is
mirroring, and before any entry is drained, the snapshot also copies the
prepared batches the source shards already held onto the destination: a saga
that has already decided has its commit or abort applied there directly, and
one still in flight has its prepare replayed under the same saga, so its later
commit or abort - mirrored like any other write - settles it on both trees. A
batch prepared partly before the mirroring began therefore never reaches the
destination with only its later keys ([#4455](https://github.com/NSTA1/Orleans.Lattice/issues/4455)).

When the snapshot completes, it releases the shadow-forward on every source
shard before it reports itself complete, so writes to the source after that
point no longer reach the destination, the destination can be written to or
deleted independently, and the source can be snapshotted online (or resized)
again. The shadow-forward that ResizeAsync runs its internal online snapshot
under is not released here - the resize coordinator carries it on and moves the
source shards into their rejecting phase immediately before its swap; it clears the
shadow-forward itself only when the resize is undone, and on a completed resize
the old physical tree is soft-deleted and later purged instead.

## Usage

```csharp verify
var tree = grainFactory.GetGrain<ILattice>("my-tree");

// Offline snapshot - source tree locked during copy
await tree.SnapshotAsync("my-tree-backup", SnapshotMode.Offline);

// Online snapshot - source tree remains available
await tree.SnapshotAsync("my-tree-fork", SnapshotMode.Online);

// Snapshot with custom sizing for the destination tree
await tree.SnapshotAsync("my-tree-compact", SnapshotMode.Offline,
    maxLeafKeys: 256, maxInternalChildren: 128);
```

## Requirements

- **Same shard count (automatic)**: the snapshot registers the destination
  tree itself, pinned to the source tree's shard count, so the two always
  match - there is no destination shard count to configure or mismatch.
  The destination is also registered with the source's shard map and split
  allocation mark, so every virtual slot routes to the same physical shard
  index on both trees. The copy covers source shard indices `0` to
  `ShardCount - 1` and every index the shard map routes to - including a shard
  an adaptive split allocated above the pinned count (a split gives its target
  shard an index above every index allocated so far and leaves the pinned
  shard count unchanged) - each into the destination shard with the same
  index. An entry is copied only when the shard map routes its key to the
  shard it was read from: a split leaves the keys it moved in place on the
  shard that gave them up - hidden there from reads - and those stale copies
  are left behind, so every key reaches the destination at its current value.
  The shard map is captured before anything is copied, once no shard split or
  consolidation is running (see
  [Splits, consolidations and reshards](#splits-consolidations-and-reshards)).
- **Destination must not exist**: the destination tree ID must not already be
  registered in the tree registry (`InvalidOperationException` otherwise).
  Choose a new tree ID for each snapshot.
- **Destination must differ from the source**: a destination equal to the
  source tree ID is rejected with `ArgumentException`.
- **No reserved namespace**: the destination tree ID must not start with the
  reserved `_lattice_` prefix - the umbrella namespace covering the registry
  tree itself and the `_lattice_replog_` prefix reserved for the
  `Orleans.Lattice.Replication` package's internal dead-letter queue trees - or
  the `sys-` system-data prefix, and must not name another tenant's
  `t/{tenant}/` namespace. `SnapshotAsync` rejects any of them with
  `LatticeReservedTreeNamespaceException` (an `InvalidOperationException`).
- **One snapshot per source at a time**: while a snapshot of the source is in
  flight, a request with different parameters throws
  `InvalidOperationException`; repeating the same request is a no-op.
- **An ordinary source tree**: the call is authorised as a whole-tree admin
  operation on the source. A reserved `_lattice_` system tree cannot be
  snapshotted (`LatticeReservedTreeNamespaceException`), nor can a
  materialised-view tree (`InvalidOperationException`).
- **Valid sizing overrides**: `maxLeafKeys`, when supplied, must be greater
  than 1 and `maxInternalChildren` greater than 2
  (`ArgumentOutOfRangeException` otherwise).

## Splits, consolidations and reshards

A snapshot copies by one shard map from start to end. A split or a consolidation
that changed the map halfway would send later writes to a shard the copy does not
see, so the two are kept apart ([#6995](https://github.com/NSTA1/Orleans.Lattice/issues/6995)):

- **A snapshot waits for one that is already running.** `SnapshotAsync` returns at
  once, as always; the snapshot then waits before it locks, mirrors or copies
  anything. A split that copies a large shard can take many minutes. The snapshot
  gives up after one hour, and `FailureReason` names the shard it waited for.
- **None starts while a snapshot runs.** Automatic splits and consolidations pause.
  A reshard is accepted, starts no split or consolidation of its own, and goes on
  when the snapshot has ended. There is no limit on how long a snapshot that makes
  progress may take, so take one of a very large tree when no reshard is urgent.
- **Before it reports success, a snapshot checks that the map is still the one it
  copied by.** It fails with a `FailureReason` if not. That can happen only while
  some silos still run v10.6.0 or earlier: a split or consolidation that such a
  silo starts does not look for a snapshot.

If the snapshot's own coordinator runs on a v10.6.0 silo, it neither waits nor
checks, and an online copy that met a split, a consolidation or a reshard can lack
writes although it reported success. During a rolling upgrade, take snapshots only
while none of them runs, or wait until every silo is upgraded.

**After a failure**, the destination tree is still registered, empty or partly
copied. Delete and purge it (`DeleteTreeAsync`, then `PurgeTreeAsync`), or choose
another name, before you take the snapshot again: `SnapshotAsync` refuses a
destination that already exists.

## Crash Safety

Snapshot progress is persisted in the snapshot coordinator's state after each phase
completion. For offline mode, the snapshot intent is persisted with a **Lock**
phase *before* any source shards are marked as deleted. This ensures that a
crash between intent and shard-marking can be recovered: on restart, the
keepalive reminder re-drives the Lock phase, which idempotently marks shards.

A silo restart mid-snapshot will resume from the last completed
phase via a keepalive reminder. The grain uses the same
reminder + keepalive + grain-timer pattern as tree resize and tombstone
compaction.

Bulk-load operations into the destination shards use a deterministic operation
ID derived from the snapshot's unique operation ID, making retries idempotent.
A retry after an offline copy's bulk load outran the response timeout first asks
the destination shard for that load's status rather than re-reading the source and
re-issuing it: a completed load completes the copy, and a load still running is
waited for, about once a second, without spending the shard's retry
([#5812](https://github.com/NSTA1/Orleans.Lattice/issues/5812)). A load reads as
complete only once its bulk switch has closed. A load whose switch failed to close
after it published reads as not running, so it is re-issued, which closes the switch;
the shard root also closes it on its own a few seconds later, including after a
restart. A status read that fails transiently
is treated as still running. The wait is bounded at 30 minutes, after which the copy
step fails with a timeout that spends the retry. A destination on lattice 10.2.0,
which cannot report a load's status, is re-issued to, as before.

`ILattice.IsSnapshotCompleteAsync` returns `true` once no snapshot of the tree is
in flight. The tree-admin snapshot status (`ILatticeTreeAdmin.GetSnapshotStatusAsync`,
the `lattice_treeadmin_tree_snapshot_status` tool) also reports the step a running snapshot has
reached - `LockSource` (offline) or `BeginForwarding` (online) before the copy,
then `Copy`, and `UnlockSource` while an offline copy returns a shard to
service - and how many of the shards it covers have been copied.

A snapshot does not retry forever. A standalone snapshot whose step keeps failing
is failed after 10 consecutive failed attempts: it unlocks the source (an offline
snapshot returns every source shard to service, an online one stops forwarding
writes), best effort, and stops. A snapshot whose source tree is purged while it
runs ends the same way, as there is nothing left to copy. The destination tree
stays registered with whatever was copied so far; it is incomplete, and is yours
to delete. The snapshot status then reports why in `FailureReason`, which is
`null` when the last snapshot completed or is still running, and is cleared when
the next snapshot starts. A snapshot driven by a resize is not failed this way:
the resize owns it.

## Sizing Overrides

Only the shard count - with the shard map and split allocation mark that
[Requirements](#requirements) describes - is taken from the source tree. The destination's leaf and
internal node sizes are **not** inherited: unless you pass the `maxLeafKeys` and
`maxInternalChildren` parameters, the destination is registered with the library
defaults (128 keys per leaf, 128 children per internal node), even when the
source tree's own sizing differs. Whichever values apply
are pinned in the destination tree's registry entry when the snapshot registers
it. The registry entry is a tree's only source of structural sizing - there is no
`LatticeOptions` sizing setting for it to take priority over - and the sizing can
later be changed only with `ResizeAsync`.

## Tombstoned Keys

Snapshots only copy **live** entries. Keys that have been deleted (tombstoned)
or have expired in the source tree are excluded from the destination. Each copied entry keeps
its source HLC and any remaining time-to-live: an entry with a TTL reappears on
the destination with the same absolute expiry, not a fresh one. The destination tree gets
its own tombstone compaction reminder registered upon snapshot completion.

## Grain Interface

The snapshot is orchestrated by an internal per-source-tree coordinator grain,
keyed by the source tree
ID. That coordinator is **declared `internal`** - external callers
cannot reference or invoke it. The `ILattice` interface delegates to it via
`SnapshotAsync`:

```csharp verify
// Public API - use this
await lattice.SnapshotAsync("my-snapshot", SnapshotMode.Offline);
```

Internally, the coordinator can process all remaining shards synchronously in a
single call - a synchronous entry point used by
integration tests that drive snapshot passes deterministically.

## Relationship to Resize

`ResizeAsync` uses an online snapshot internally to create a new physical tree
with the desired sizing, so the tree keeps serving reads and writes while the
copy runs (live writes are shadow-forwarded to the new tree). After the snapshot
completes, a tree alias is set to redirect reads and writes to the new tree. This
reuses the entire snapshot infrastructure (crash safety, per-shard drain,
idempotent operation IDs) and avoids duplicating drain/rebuild logic. See
[Tree Sizing - Resizing an Existing Tree](tree-sizing.md#resizing-an-existing-tree)
for details.

A snapshot of a tree that has been resized copies the tree's live data. The
coordinator resolves the source tree's alias when the snapshot starts and reads
the physical tree it points at for the whole run, rather than the shards under
the logical tree ID, which after a resize hold the retired copy.
