---
agent_spec: "docs/agents/invariants.yaml"
---

# Consistency Guarantees

This document is the **contract** for what a caller of `ILattice` is
guaranteed to observe. It states each guarantee in caller-visible terms
only and does not describe how Lattice delivers them.

For the implementation of any guarantee, follow the cross-references in
each section:

- Topology changes - [Shard Splitting](shard-splitting.md), [Online Reshard](online-reshard.md)
- Atomic batches - [Atomic Writes](atomic-writes.md)
- Multi-page enumerations - [Durable Cursors](durable-cursors.md), [Snapshot Cursors](snapshot-cursors.md)
- Durable copies - [Snapshots](snapshots.md), [Tree Sizing](tree-sizing.md), [Tree Storage](tree-storage.md)
- Read path - [Read Caching](caching.md)
- State merge - [State Primitives](state-primitives.md)
- TTL expiry - [TTL](ttl.md)

---

## Consistency levels

The tables below state a guarantee for each operation they list, mostly in
terms of the following levels. They do not cover every `ILattice`
method: a method that no table lists is not classified here.

| Level | What the caller observes |
|-------|--------------------------|
| **Linearizable** | The call takes effect at a single point between its invocation and its return. After the call returns, any subsequent read on any client at any silo observes the new value (subject to the cache-staleness note below). |
| **Strongly consistent** | The call observes a result consistent with some real-time point during its execution - no entry is missed, double-counted, or misattributed even when the underlying topology is changing concurrently. For scans this means no phantom or missing keys; for counts it means the exact live key count. |
| **Snapshot (online)** | The call observes a best-effort point-in-time view that is correct per-key but is not guaranteed to be a single global instant. Equivalent to a *non-repeatable read* isolation level. |
| **Eventually consistent** | The call may reflect a bounded staleness window (read-cache staleness, replication lag), but converges to the authoritative state within a configurable interval. |

An additional property - **atomicity** - is called out for batch
operations and means *all-or-nothing commit*. Atomicity is orthogonal to
the visibility model of concurrent readers, and both are stated where
they apply.

A separate property - **atomic visibility** - is called out for atomic
batches and snapshot reads, and means a concurrent reader observes
either the full effect of a saga or none of it, never a partial view.

---

## Single-key operations

| Operation | Guarantee | Notes |
|-----------|-----------|-------|
| `GetAsync` | **Linearizable** under default `CacheTtl = TimeSpan.Zero`; **eventually consistent** when `CacheTtl > 0` | The default cache configuration refreshes on every read, so the call observes the latest committed value. Raising `CacheTtl` trades freshness for fewer round-trips; staleness is then bounded by `CacheTtl + one cache refresh`. |
| `GetWithVersionAsync` | **Linearizable** | Returns the value along with its authoritative HLC version for use in CAS loops. Bypasses the read cache. |
| `ExistsAsync` | **Linearizable** under default `CacheTtl = TimeSpan.Zero`; **eventually consistent** when `CacheTtl > 0` | Same dual classification as `GetAsync`. |
| `SetAsync` (with or without TTL) | **Linearizable** | The write is durably persisted before the call returns. Continues to hold across shard splits, resize, and reshard - topology changes are retried transparently (see below). |
| `SetIfVersionAsync` | **Linearizable CAS** | Atomic compare-and-set against the HLC version returned by `GetWithVersionAsync`. |
| `GetOrSetAsync` | **Linearizable** | No read-then-write race. |
| `DeleteAsync` | **Linearizable** | The deletion is visible to subsequent reads under the same guarantee as any other write. |

Single-key operations transparently retry on any topology-change
exception, within a wall-clock budget per call: 60 seconds for a write,
and for a read five sixths of the silo's response timeout (25 seconds at
the default 30), so a read's fault arrives before the caller's request
times out. A caller sees a topology-change fault only when the topology
keeps changing for that whole budget, in which case the library's
internal stale-routing exception surfaces rather than a silently wrong
result.

---

## Batch operations

| Operation | Guarantee | Notes |
|-----------|-----------|-------|
| `GetManyAsync` | **Per-key linearizable** (default `CacheTtl`); **per-key eventually consistent** (`CacheTtl > 0`) | **Atomic visibility tree-wide**: a concurrent `SetManyAtomicAsync` is observed either entirely or not at all across the requested key set. The batch is *not* a global snapshot across non-saga keys - two unrelated keys may reflect different real-time points. When the transaction registry is unreachable and a requested key carries a prepared saga mutation, the call throws the retryable `LatticeTransactionOutcomeUnavailableException` rather than risk a torn result. |
| `SetManyAsync` | **Per-key linearizable, batch non-atomic** | Each key is written under its own linearization point. A partial failure leaves the batch half-applied with no rollback, and because the fan-out fails fast without cancelling its siblings, writes for other keys may still be in flight when the exception is thrown - the half-applied state is settled only once those branches finish, so re-read rather than assume. The same holds when `LatticeOptions.SetManyFanOutBudget` (30 seconds by default; `Timeout.InfiniteTimeSpan` disables it) expires: the call is refused with `LatticeSaturatedException` while the outstanding branches run to completion. An opt-in finite `LatticeOptions.SetManyEnvelopeBudget` (unbounded by default) behaves the same way and additionally covers a single-shard batch, which the fan-out budget does not bound. A batch that is acknowledged after the call sent it again, because a shard had moved, has no such branch left: the call waits for the refused attempt to end first. |
| `SetManyAtomicAsync` | **Per-key linearizable, batch atomic, atomic-visible tree-wide, atomic-visible across clusters** | All-or-nothing: on success every key holds its new value; on failure every key holds its pre-saga value. **A concurrent reader observes the saga atomically** - the post-decision visibility flip is a single tree-wide point. The atomic-visibility guarantee extends across every cluster the tree replicates to. See [Atomic Writes](atomic-writes.md). |
| `DeleteRangeAsync` | **Strongly consistent** | Every key in the range is tombstoned. Robust against sparse multi-shard distributions. The call's single stamp is ticked past the highest clock of every leaf the range covers, so the delete sorts above every row and every prepared saga write already on those leaves - including a saga decided before the delete was issued - wherever a leaf's clock stands against the routing silo's wall time ([#4530](https://github.com/NSTA1/Orleans.Lattice/issues/4530)). A key an adaptive split moves before or during the call is deleted too: the call checks its shard map against the registry before it stamps and after it has walked, and walks whatever moved again under the same stamp, so a write made after the delete took effect survives. While a split or fold is handing over slots the range has keys in, the call waits for the new map and walks the new owner before it returns ([#6963](https://github.com/NSTA1/Orleans.Lattice/issues/6963)). If the map is still changing when its budget for that runs out, the call throws `TimeoutException`; part of the range may then be deleted, and repeating the call is safe ([#6962](https://github.com/NSTA1/Orleans.Lattice/issues/6962)). A counter or other CRDT value that is increased while the call runs is deleted as well, with a delete of its own, so no part of what was there before stays ([#7033](https://github.com/NSTA1/Orleans.Lattice/issues/7033)). While a silo of v10.6.0 takes part, or with a predicate or an idempotency key, the old part can stay. It can also stay if a leaf opens again while two shards are being merged and the call has visited the surviving one already. For resumable or crash-safe range deletes use `OpenDeleteRangeCursorAsync` instead. |
| `CountAsync` | **Strongly consistent, atomic-visible tree-wide** | Exact live key count under the topology snapshot the call observes. A concurrent `SetManyAtomicAsync` is observed atomically (included entirely or excluded entirely). Throws `InvalidOperationException` if topology changes outrun the retry budget (`LatticeOptions.MaxScanRetries`, default 3), or `LatticeTransactionOutcomeUnavailableException` if the transaction registry stays unreachable while a counted key carries a prepared saga mutation (see [When the registry cannot be reached](atomic-writes.md#when-the-registry-cannot-be-reached-latticetransactionoutcomeunavailableexception)). |
| `CountPerShardAsync` | **Strongly consistent, atomic-visible tree-wide** | Per-shard counts are topology-consistent with the observed shard layout. Same atomic-visibility guarantee as `CountAsync`. |

---

## Enumeration

| Operation | Guarantee | Notes |
|-----------|-----------|-------|
| `ScanKeysAsync` | **Strongly consistent for each key, strictly ordered; not one view of the tree** | Keys are yielded in lexicographic order with no duplicates and no gaps, even when shard splits or rebalances run concurrently. A `SetManyAtomicAsync` that commits while the scan runs can be shown in part (see [Scans beside an atomic batch](#scans-beside-an-atomic-batch)). Bounded by `LatticeOptions.MaxScanRetries` (default 3); throws `InvalidOperationException` if the retry budget is exhausted. Transparently recovers from server-side enumeration aborts up to the wrapper's `maxAttempts` parameter (default 8 consecutive aborts, replenished whenever the walk yields a key), and from stalled page fills on a smaller budget (see [Retry exhaustion](#retry-exhaustion)). |
| `ScanEntriesAsync` | **Strongly consistent for each key, strictly ordered; not one view of the tree** | Same key ordering as `ScanKeysAsync`, and the same limit beside an atomic batch. Values reflect the authoritative state at the moment each key is yielded. |
| Durable cursor steps - **live mode** (`NextKeysAsync`, `NextEntriesAsync`, `DeleteRangeStepAsync`) | **Per-step strongly consistent for each key** | Each key or entry step is a scan, with the same limit beside an atomic batch. A `DeleteRangeStepAsync` step deletes through `DeleteRangeAsync` and so carries its per-key-only visibility. Across steps, a key updated between two pages is observed at its newest value when it is next visited, but once yielded by a cursor it is never re-yielded. A saga that commits between page *i* and page *i+1* may have its keys split across the two pages - use a snapshot cursor (below) if a batch must be seen whole or not at all. See [Durable Cursors](durable-cursors.md). |
| Durable cursor steps - **point-in-time mode** (opened with `pointInTime: true`) | **Strongly consistent for each key, strictly ordered; not one view of the tree** | Every page reads with the saga decisions captured when the cursor was opened. They hide a batch only until its values are ordinary rows, so a `SetManyAtomicAsync` that commits between two pages can be shown in part (see [Scans beside an atomic batch](#scans-beside-an-atomic-batch)). Use a snapshot cursor if that matters. A stalled cursor whose pin lifetime is exceeded surfaces `LatticeCursorSnapshotExpiredException` on its next call and must be reopened. Not available for `DeleteRangeStepAsync`. See [Durable Cursors - Point-in-time cursors](durable-cursors.md#point-in-time-cursors). |
| Snapshot cursor steps - **zero-observable-writes mode** (`OpenSnapshotKeyCursorAsync`, `OpenSnapshotEntryCursorAsync`) | **Snapshot-isolated, strictly ordered, atomic-visible for the cursor's lifetime** | Every page reflects the tree state captured at open time. No write committed after open - foreground `SetAsync` / `DeleteAsync`, saga `SetManyAtomicAsync`, `DeleteRangeAsync`, or replication apply - is ever visible to the cursor on any page. The captured `LatticeSnapshotCoordinate` is deterministic across silo failover. Open-time capture cost (the materialised per-shard baseline row count) is bounded by `LatticeOptions.MaxSnapshotReplayEntries`; exceeding the budget throws `LatticeSnapshotReplayBudgetExceededException`, from the open or the next page. The capture runs in the background on the cursor grain, so the open itself is bounded; pages read before the capture completes are empty with `HasMore = true`. Pages are served from a per-cursor frozen baseline captured at open - held in memory, and persisted durably before the first page that reports more results - so a later WAL GC that trims the committed prefix cannot empty or partial-fill the snapshot. Across an adaptive shard split the snapshot pins the `ShardMap` at open and resolves each key's owning shard by virtual slot under that pinned map, so every key is surfaced exactly once at its last-writer-wins value as of the pinned point in time - a donor shard's retained orphan copies of moved keys are not re-surfaced, and post-split writes shadow-forwarded through the donor are still observed. A `SetManyAtomicAsync` batch is never split across the snapshot: the open holds a saga decision gate on the tree while it captures each shard (writes are never blocked; only a saga decision reached during the capture waits for it), and every saga prepare still pending at a shard's captured head is resolved against the decisions recorded at the gate, so a batch is on the same side of the snapshot on every shard it touched. A cross-tree atomic write not yet finalized on the tree at the gate reads pre-saga; cross-tree consistency across several trees is provided by a cross-tree-consistent backup set. See [Snapshot Cursors](snapshot-cursors.md). |

### Scans beside an atomic batch

A scan reads its rows page by page, and the pages of different shards at
different moments. A `SetManyAtomicAsync` that commits in between can be shown in
part: the keys on pages read before carry their old values, the keys on pages
read after carry the new ones. This is so for `ScanKeysAsync`,
`ScanEntriesAsync`, `KeysAsync`, `EntriesAsync` and durable cursors, also in
point-in-time mode ([#7120](https://github.com/NSTA1/Orleans.Lattice/issues/7120)).

The reason is that a leaf keeps one value for each key. While a batch is open,
its values lie beside the old ones and the recorded decision hides them. Once
the batch has committed, they replace the old ones, and no later page can read
the old value.

Each key is still shown with a value that was committed. To see a batch whole or
not at all, use one of these:

| You need | Use |
|----------|-----|
| Known keys | `GetManyAsync` |
| The number of keys | `CountAsync`, `CountPerShardAsync` |
| All keys or entries of a range | `OpenSnapshotKeyCursorAsync`, `OpenSnapshotEntryCursorAsync` |

### Scans take a key's value from the shard that owns it

`ScanEntriesAsync` opens a cursor on every physical shard. A shard can hold a row
for a key whose slot it does not own: an atomic write that overlaps an online reshard
writes its committed values into every split shard that is about to receive them.
When several shards return a row for the same key, the scan takes the value from the
shard its map routes the key to, the same shard a point read asks, rather than
whichever copy it merged first. Which keys a scan returns, and their order, do not
depend on this choice.

There is one known limit. An atomic write of v10.6.0 or earlier could leave a row on a
shard that never owned its key. If that key is deleted later, reads by key are correct,
but a scan can still return the key with the old value until a shard merge removes the
row. This version no longer leaves such rows behind
([#6991](https://github.com/NSTA1/Orleans.Lattice/issues/6991)).

### Reads and increments while v10.6.0 silos run

When a leaf divides, it tells its shard root which leaf has the upper keys from then on.
If that message is lost, a leaf of v10.6.0 goes on answering for keys it has handed on:
a read says "not there", and a change of a counter or set is added to nothing. While a
silo of v10.6.0 may run, a shard root of this version therefore asks a leaf where it
ends when the leaf did not vouch for the key, and goes on to the next leaf if the key
lies past that end. This costs one more call for each such read, `GetOrSetAsync`,
`SetIfVersionAsync` and change of a counter or set, and ends with the upgrade. A scan or
count asks each leaf as well, and reads it only up to its end: what such a leaf holds
past it is an old value, or a change that went astray. A shard root that itself still
runs on v10.6.0 does not do this.

### Retry exhaustion

`GetManyAsync` uses its optimistic retry budget first, then makes one bounded
local-decision-gated fallback instead of failing solely because saga commits
keep racing its fan-out. The fallback preserves zero-or-all visibility, has a
30-second deadline and nonrenewed per-registry leases, and accepts only after
certifying live holds, registry coverage and a stable shard map. Loss of that
certification raises `LatticeTransactionOutcomeUnavailableException`. Ordinary
writes and prepares remain admitted; new saga decisions briefly wait on the
existing writer retry path. Read holds do not overlap, and each registry leaves
a one-second writer-open interval after release or expiry so continuous fallback
readers cannot keep healthy local decision writers permanently gated. Reader
admission and certification remain bounded, not guaranteed under contention or
unavailable dependencies. See [Atomic writes](atomic-writes.md) for the gate,
writer-latency impact and cleanup protocol.

`CountAsync`, `CountPerShardAsync`, `ScanKeysAsync`, and
`ScanEntriesAsync` use a bounded retry budget
(`LatticeOptions.MaxScanRetries`, default 3) to reconcile against
concurrent topology changes. If the topology continues to mutate beyond
the budget the call throws `InvalidOperationException` rather than
returning a silently incomplete result. This is not a realistic concern
under default settings; see
[API Reference - Scan reliability](api.md#scan-reliability) for tuning
guidance.

Independently of topology, a multi-key read (`GetManyAsync`, the counts,
and the key and entry scans) that reaches a key carrying a prepared saga
mutation while the transaction registry cannot be reached throws the
retryable `LatticeTransactionOutcomeUnavailableException` instead of
guessing that key's value. A read whose keys carry no prepared mutation
completes normally while the registry is unreachable.

The streaming scan wrappers (`ScanKeysAsync`, `ScanEntriesAsync`)
additionally recover from mid-scan enumeration aborts (silo failover,
idle expiry, cold start, scale-down, and - in proportion to concurrent load
rather than to any incident - a page request that reaches a stateless-worker
activation other than the one holding the enumerator) up to the wrapper's
`maxAttempts` parameter (default 8) consecutive reopens with no key or entry
yielded in between, and at most 1024 reopens (or `maxAttempts`, if larger)
over the whole scan. On reconnect the stream resumes with no
duplicates, no gaps, and ordering preserved.

They also resume a scan whose shard page fill stalled past its hard ceiling
(`ScanPageStalledException`), on a separate, smaller budget: at most
`min(maxAttempts, 2)` consecutive stalls with no key or entry yielded in
between, and at most 64 stall resumes over the whole scan. A stall resume
reopens the scan the same way.
Once either budget is spent the `ScanPageStalledException` is rethrown, so a
scan that could not finish never ends as if it had.

---

## Maintenance operations

| Operation | Guarantee | Notes |
|-----------|-----------|-------|
| `BulkLoadAsync` | **Linearizable on an empty tree** | Throws if any shard already has data. After return, all entries are visible under the guarantees above. |
| `SnapshotAsync(Offline)` | **Linearizable point-in-time copy, within the limits noted** | The source's physical shards - `0` to `ShardCount - 1` of its pinned shard count and every shard its shard map routes to, split-added shards included - are locked (reads and writes throw `InvalidOperationException`) when the copy starts, and each is unlocked as soon as its own copy completes, so the source becomes available again shard by shard. The destination holds the live entries those shards held when they were locked, and routes them through the source's shard map (explained below the table); tombstones and expired entries are not copied. An atomic batch is copied whole or not at all: whether it is committed is asked once for the whole snapshot, when all shards are locked and the batch writes they had let in before have ended ([#7111](https://github.com/NSTA1/Orleans.Lattice/issues/7111)). The snapshot waits up to 5 seconds for open batches to be decided. If one is still open then, commits while the shards are copied, and a leaf that holds a part of it is loaded again before its shard is copied, the copy can have only that part. |
| `SnapshotAsync(Online)` | **Strongly consistent, within the limits noted** | The source tree remains available for linearizable point traffic and strongly-consistent scans throughout. The source's shards - the same set `Offline` locks - mirror their writes to the destination shard of the same index while the drain copies their live entries, and the destination resolves each key last-writer-wins between a mirrored write and the drained copy. Every mirrored write carries the source's timestamp - a key-routed write as the rows the source stored, a saga prepare with its prepare stamp, a range delete as the tombstones it left on the source ([#7062](https://github.com/NSTA1/Orleans.Lattice/issues/7062)), a merge with its rows' own stamps - and a drained copy keeps its source timestamp too, so the destination orders a mirrored write and a drained copy of the same key exactly as the source does, whichever arrives first ([#4522](https://github.com/NSTA1/Orleans.Lattice/issues/4522)). Typed CRDT deltas (`ApplyCrdtDeltaAsync`, `ApplyCrdtDeltaManyAsync`, and every typed CRDT accessor, all of which write through them) and bulk-load appends (`BulkAppendChunkAsync` and the streaming `BulkLoadAsync` extension) are mirrored as the rows they left on the source; a saga's prepared CRDT delta is mirrored as a prepare. Where the mirror or the drain brings a CRDT row to a destination that holds its own CRDT row of the key - one it folded from a mirrored saga terminal at its own stamp - the destination joins the two states instead of keeping the last-writer-wins winner, so neither side's contributions are lost ([#4618](https://github.com/NSTA1/Orleans.Lattice/issues/4618)). Tombstones and expired entries are not copied: a key deleted before the snapshot began, or already expired when the drain reached it, has no entry on the destination, so a mirrored merge with an older timestamp - a replicated write, for example - is applied there, whereas the source, still holding the delete or the expired entry, discards it. |
| `ResizeAsync` / `UndoResizeAsync` | **Linearizable (online), within the limits noted** | Point operations and strongly-consistent scans continue throughout. Callers observe only transparent retries at the alias swap: the old copy stops serving just before the alias moves, so no read returns it after the resized copy has taken a write. The rebuild is an `Online` snapshot into the resized copy, and after the swap the tree routes by the shard map that snapshot followed, so the `Online` limits carry into the tree itself: a write made while the copy runs can lose to an older drained copy of its key, as for `Online`; and deletes made before the resize, like entries already expired when the drain reached them, are not carried, so a merge with an older timestamp - a replicated write, for example - that arrives during or after the resize is applied instead of discarded. `UndoResizeAsync` after the swap restores the old physical tree and deletes the resized copy, so every write the resized tree accepted after the swap is discarded. |
| `ReshardAsync` | **Linearizable (online)** | Reads and writes remain linearizable across every concurrent shard split. |
| `MergeAsync(sourceTreeId)` | **Eventually convergent (LWW)** | For each key present in both trees, the entry with the higher HLC wins. On completion the destination is strongly consistent with the LWW merge of both inputs. The source tree is unmodified. |
| `DeleteTreeAsync` | **Linearizable (takes tree offline)** | After return, every subsequent read or write throws `InvalidOperationException` until `RecoverTreeAsync`. Data is retained for `SoftDeleteDuration` before purge. The delete acts on the logical tree, so on a tree a resize, shadow-cutover restore or schema remediation has aliased to a physical copy it takes that copy offline, and `RecoverTreeAsync` and `PurgeTreeAsync` act on the same copy; a resize's retirement of its old copy is not a delete and leaves the tree readable. On such an aliased tree, lifecycle walks include shards allocated by adaptive splits after the alias was set, so delete, recover, and purge reach every shard that can route a key or hold the copy's state. |
| `RecoverTreeAsync` | **Linearizable** | Restores full availability once the background recovery walk completes; a call that returns while the tree is still `RecoverInProgress` leaves it reading as deleted until then (see [Recovering a deleted tree](tree-deletion.md#recovering-a-deleted-tree)). |
| `PurgeTreeAsync` | **Destructive, accept-then-poll** | Permanently removes all data. The shard walk runs in the background: the call waits a bounded time (15 seconds, or half the silo response timeout when that is shorter) and can return with the purge still running, so follow it through the tree-admin deletion status until it reports the purge complete. |
| `TreeExistsAsync`, `GetAllTreeIdsAsync` | **Eventually consistent (registry read)** | May briefly lag a concurrent registration or deletion observed by another client. |
| `IsMergeCompleteAsync`, `IsSnapshotCompleteAsync`, `IsResizeCompleteAsync`, `IsReshardCompleteAsync` | **Monotonic** | Once `true` for a given operation, never returns `false` again. Vacuously `true` when no operation of that kind has ever been initiated. |
| `DiagnoseAsync` | **Point-in-time snapshot (non-linearizable)** | A best-effort per-shard health sample for dashboards and post-mortems. Repeat calls within `LatticeOptions.DiagnosticsCacheTtl` return the same cached result. **Not for hot-path or correctness-critical decisions** - use the operation-specific APIs instead. See [Diagnostics](diagnostics.md). |

How a copy places keys: `SnapshotAsync` registers the destination with the
source's `ShardMap` (or none, for a source still on its default routing) and
split allocation mark, then locks (in `Offline` mode), mirrors (in `Online`
mode) and copies every physical shard in the union of `0` to
`ShardCount - 1` and the indices that map routes to, each into the
destination shard of the same index; `ResizeAsync` rebuilds a tree through the
same copy and carries that map onto the tree at the swap. Every slot therefore
routes to the same physical index on both trees, whether the source's map was
reshaped by an adaptive split (which moves slots to a shard numbered from
`ShardCount` upward without changing the pinned count), an online reshard, a
shard consolidation, or an installed app's `virtualShardCount`. A shard that
gives up a slot keeps its own, now out-of-date, copy of that slot's keys, so
the copy keeps an entry only when the map routes its key to the shard it was
read from. The map is captured before anything is copied, and does not change
until the copy ends: a snapshot first waits for a shard split or consolidation
that is already running, and none starts while a snapshot or resize is in flight,
whether the split monitor, shard healing or a reshard asks for it. A snapshot
whose map changed all the same fails instead of reporting success; only a silo on
v10.6.0 or earlier can cause that. A snapshot that such a silo runs itself has no
such check, and an online one can then lack writes
([#6995](https://github.com/NSTA1/Orleans.Lattice/issues/6995); see
[Snapshots](snapshots.md#splits-consolidations-and-reshards)).

---

## Atomic visibility

`SetManyAtomicAsync` delivers **strict atomic visibility tree-wide and
across clusters**: no read of a single key, no multi-key read and no
snapshot cursor, on any silo, in any cluster, ever observes a partial
view of a saga. Scans and the other cursors read page by page and can
show a part of a saga that commits while they run (see
[Scans beside an atomic batch](#scans-beside-an-atomic-batch)).
Concretely, once
`SetManyAtomicAsync` returns without throwing, every key in the batch
holds its target value across every silo in the local cluster with no
intermediate partial-visibility window observable to these reads. As
the saga's writes propagate to each peer cluster, the same
all-or-nothing window holds on every remote tree.

The read paths differ:

| Read path | Atomic visibility |
|-----------|-------------------|
| `GetAsync`, `ExistsAsync`, `GetWithVersionAsync`, `GetOrSetAsync`, `SetIfVersionAsync` | Per-key linearizable; an in-flight saga's writes stay invisible until the saga commits, at which point all of its keys flip atomically. Until then a read sees each key's pre-saga value, and `GetOrSetAsync` and `SetIfVersionAsync` decide on that value too. When the transaction registry reports a saga's outcome as indeterminate (for example a decision that aged out of `TxDecisionRetention`), `GetAsync`, `ExistsAsync` and `GetWithVersionAsync` read the key as absent rather than at either value; when the registry cannot be reached they throw the retryable `LatticeTransactionOutcomeUnavailableException`. `GetOrSetAsync` and `SetIfVersionAsync` throw it in both cases, because taking the key for absent could replace a stored value. |
| `GetManyAsync`, `CountAsync`, `CountPerShardAsync` | Tree-wide for the call. |
| `ScanKeysAsync`, `ScanEntriesAsync` | Per key only; a saga that commits while the scan runs can be shown in part. |
| Durable key/entry cursor (point-in-time mode) | Per key only; a saga that commits after the cursor was opened can be shown in part. |
| Snapshot key/entry cursor (zero-observable-writes mode) | Tree-wide for the lifetime of the cursor. Hides every concurrent write, not only sagas. |
| Durable key/entry cursor (live mode) | Per key only, like a scan. A delete-range cursor step deletes with the per-key-only visibility of a one-shot `DeleteRangeAsync` (next row). |
| `DeleteRangeAsync` (one-shot) | Per-key only; a concurrent saga may be observed as committed for some keys and pending for others. Use `SetManyAtomicAsync` to layer atomic deletion semantics on top. |

These guarantees hold across silo restarts. A restart can park a saga
mid-flight (its caller sees `LatticeShuttingDownException`) and leave its
prepared writes undecided beside every later batch over the same keys;
readers stay atomic throughout, without waiting for the parked saga to
resume. See [Atomic Writes - Silo restarts](atomic-writes.md#silo-restarts).
A batch whose call failed never becomes visible after writes its caller
issued next: a saga that cannot record its commit while its caller can
still be waiting is rolled back. See
[Atomic Writes - Batches whose caller was answered](atomic-writes.md#batches-whose-caller-was-answered).

See [Atomic Writes](atomic-writes.md) for the saga primitive and
[Durable Cursors](durable-cursors.md#point-in-time-cursors) for the
point-in-time cursor mode.

### Cross-tree (multi-tree) atomic visibility

`IGrainFactory.SetManyAtomicAsync` (and the `BeginAtomicWrite`
builder) extend the single-tree atomic-visibility contract to a batch
spanning two or more distinct `ILattice` trees: either every targeted
key across every participating tree becomes visible, or none of them do.
A two-level saga drives this - a coordinator grain keyed by the
`operationId` writes a **single** global commit/abort decision, and each
participating tree's saga decision registry *delegates* the status of its
prepared txid to that coordinator until the decision lands. Before the
decision, every tree reports the saga as still in flight (prepared keys are
invisible, indistinguishable from pre-saga); after it, every tree
returns the same global verdict. A tree that cannot reach the
coordinator at all reports the outcome as indeterminate instead: a read by key
then fails with a retryable error, and a scan leaves the prepared keys out, so
neither asserts that the saga did not commit.
The coordinator's single decision write
is the cross-tree linearization point.

This is **atomicity**, not cross-tree read isolation, and the two are easy
to conflate. The atomic guarantee is anchored to the coordinator's single
decision write as one global linearization point: at any single instant the
saga is either undecided (no participating tree reports a verdict - in flight
when the coordinator answers that it is still preparing, indeterminate when
the coordinator cannot be reached - and every
prepared key invisible) or decided (every
tree returns the same global verdict). There is no instant at which the commit
is durably half-applied, so an observer that could sample every participating
tree *at one instant* always sees all-pre or all-post. What the design does
**not** add is a cross-tree read snapshot (serializable isolation across
trees): Lattice has no single read operation spanning multiple trees, so a
reader that issues *separate* per-tree reads at *different* instants which
straddle the linearization point can compose a mixed view - tree A's pre-saga
value read before the flip alongside tree B's post-saga value read after it -
exactly as two independent `SELECT`s under read-committed isolation can in a
relational store. That is a property of the reader taking several
point-in-time samples, not a hole in the write's atomicity: within any
*single* read, every saga key on that tree resolves against one global
verdict, so a tree is never seen showing a partial slice of one cross-tree
saga. See
[Atomic Writes: Cross-tree atomic writes](atomic-writes.md#cross-tree-multi-tree-atomic-writes).

The same all-or-nothing visibility holds **across clusters**. Each
participating tree's terminals replicate on their own per-tree WAL feed,
so a receiver can apply one tree's terminal before a sibling tree's. A
receiver-side coordinator, keyed by `(originClusterId, operationId)`,
holds every participating tree
invisible until a terminal has arrived for each tree it expects, then
flips them together - mirroring the authoring cluster's single-write
flip. The set of trees it waits for is scoped to the trees actually
replicated on that receiver (the batch's participant set intersected with
`LatticeReplicationOptions.ReplicatedTrees`), so a cross-tree batch
spanning a mix of replicated and non-replicated trees remains valid: the
receiver preserves cross-tree atomic visibility across exactly the subset
of trees it hosts. See
[Atomic Writes: Cross-cluster cross-tree visibility](atomic-writes.md#cross-cluster-cross-tree-visibility-receiver-barrier).

---

## Topology and durability notes

### Shard splits and reshards

Every guarantee in this document holds **during an active shard split
or reshard**. Callers do not normally observe topology-change
exceptions: point operations transparently retry within their
wall-clock budget, and scans use bounded reconciliation. In the rare
case of retry exhaustion, a point operation surfaces the original
stale-routing exception and a scan or count throws
`InvalidOperationException`, rather than returning a silently
incomplete result. See [Shard Splitting](shard-splitting.md).

Linearizability of point reads is also preserved across a leaf
reactivation that happens *after* a split. A post-split write routed to
the donor for an already-moved slot is shadow-forwarded into the target
shard's WAL but keeps the donor's source stamp; when the target's live
leaf reactivates cold and replays the WAL past a checkpoint that
pre-dates that forward, it resolves each replayed mutation's ownership
by the key's virtual slot under the current `ShardMap` rather than by
the stamped `ShardIndex`, so the forwarded record (for example a
post-split delete) is applied rather than dropped - the moved key reads
at its true last-writer-wins value and is never resurrected with a
drained pre-forward copy. See [Shard Splitting - Live leaf
reactivation](shard-splitting.md).

### Read-cache staleness

`GetAsync`, `ExistsAsync`, and `GetManyAsync` are the only methods on
`ILattice` that may be served from the per-silo read cache. Staleness
is bounded by `LatticeOptions.CacheTtl` (default `TimeSpan.Zero` -
refresh on every read). Raising `CacheTtl` trades freshness for fewer
round-trips. `GetWithVersionAsync` bypasses the cache for CAS safety.
With `LatticeOptions.OptimisticShardRootPointReads` on (the default), a
`GetAsync` whose optimistic read validates is answered by the owning
leaf itself, not the cache; only a read that falls back to the serial
path can be served from the cache, so `CacheTtl` still bounds the
staleness a `GetAsync` can observe.
**Cache staleness never weakens atomic visibility**: keys covered by
an in-flight saga always observe the registry-coordinated outcome
regardless of `CacheTtl`.

### Operations that hold a shard for their whole duration

A shard's serial calls - its non-optimistic reads, scan pages and
maintenance walks - are deliberately non-reentrant, so while one runs on
a shard every other serial request to that shard queues behind it, and
point writes are held back until it finishes (a serial call also waits
for the point writes already in flight before it starts). Only
always-interleaved calls overlap it: batch writes, a few diagnostic
probes, and optimistic point reads, which fall back to the queued
serial path whenever the running call could change the shard's
routing. Most leaf-chain
walks are bounded by
[`MaxLeavesPerScanPage`](configuration.md#maxleavesperscanpage) and return a
partial page rather than holding the shard indefinitely.

A small set of operations is **deliberately exempt**, because whole-walk
atomicity is the mechanism delivering a guarantee rather than an accident of
implementation. Releasing the shard part-way through would open exactly the
window each one exists to close:

| Operation | Why it stays atomic |
|---|---|
| Marking moved-away slots during a shard split | Runs immediately before the source enters Reject phase so no read crosses the Swap boundary observing an unmarked leaf. A partially-marked shard would serve a stale orphan value for a moved key. |
| Unmarking them during a consolidation | The mirror image: the survivor's leaves are unsealed only after the donor has been frozen and drained onto it, so no read crosses the freeze observing an unsealed leaf. |
| Capturing a snapshot-cursor baseline | A baseline covering only part of the leaf chain is not a baseline, so there is no partial result to bank and resume from. The captured WAL head is read only after every leaf has frozen, which is what makes the baseline a single instant: a write that lands mid-walk precedes that head and is folded into the baseline, and every later write is excluded. The hold is bounded instead by the hard stall ceiling ([`MaxScanPageStallDuration`](configuration.md#maxscanpagestallduration)); abandoning the capture is safe because nothing is observable until the baseline is seeded. |
| Purging a shard on tree deletion | The tree is already offline, so nothing is waiting on it; the walk is also destructive and cannot be resumed once a leaf's sibling pointer is cleared. |
| Applying an atomic-write terminal when the shard has no record of the leaves the saga touched | This rare fallback walks the shard's whole leaf chain inside the terminal's turn. The terminal's timestamp must sort above every prepare the shard stamped, which a maximum taken over part of the chain cannot guarantee, and releasing the shard between leaves would let a reader see the saga applied on some leaves and still pending on others. |

`DeleteRangeAsync` used to be on this list and is not any more: its per-shard
walk is now work-bounded, driven to completion by the tree-level call. That
weakens nothing, because the fan-out across physical shards was already
parallel with no cross-shard atomicity and the documented visibility is per-key
only, so the whole-shard atomicity of the old walk was an implementation
artifact rather than a guarantee.

The cost of the ones that remain is that a shard holding one of them for a long
time is unavailable to every other caller meanwhile. Each logs a warning naming
the operation and the number of leaves visited when it exceeds a short internal
threshold, so a burst of Orleans long-request warnings on a shard can be
attributed to the walk causing it rather than only to the requests it blocked.
Several of them have had their hold shortened rather than removed. Marking and
unmarking moved-away slots discover the leaf chain sequentially but fan the
per-leaf writes out with bounded concurrency, so the hold costs roughly the
chain walk plus the slowest batch rather than the sum of every write. The
snapshot-baseline capture fans its per-leaf fold pass out
([`MaxConcurrentSnapshotBaselineFolds`](configuration.md#maxconcurrentsnapshotbaselinefolds))
and is bounded end to end by the hard stall ceiling. Reading the baseline's WAL
head before freezing is not a safe way to shorten it further: a leaf whose own
head had already moved past that point when it froze would bake later writes
into the baseline, and the folds cannot be rewound.

A range delete that **fails or times out** may have deleted part of its range,
and may delete more of it later: what it had already logged is applied to the
rest of the range when a leaf next recovers. Repeat the call to finish it. A
write newer than the failed call is never removed.

A key **written again after a range delete** keeps that write, also when a
reshard to fewer shards is folding the key's shard into another one at the time
([#6976](https://github.com/NSTA1/Orleans.Lattice/issues/6976)), and also when the
silo that takes the write has a clock behind the one that stamped the range delete
([#7052](https://github.com/NSTA1/Orleans.Lattice/issues/7052)). The same holds for
an atomic write that commits after the range delete has passed. Two narrow cases
remain. In one, during such a fold, a single-key delete is still on its way to the
other shard when the range delete walks it, and the silo that takes the later write
has a clock behind the one that stamped the range delete. The later write can then
sort below the range delete, and the key stays deleted. In the other, a silo whose
clock is behind takes the later write, and a shard split or merge then copies the
key to a shard that the range delete has already visited. The value can be read
there, but is gone once its leaf opens again, unless the key is written once more
([#7057](https://github.com/NSTA1/Orleans.Lattice/issues/7057)).

While a shard split or merge is moving keys, the **number a range delete
returns** can be wrong for the keys it moves: some may be counted twice or not at
all. The keys are deleted correctly
([#6984](https://github.com/NSTA1/Orleans.Lattice/issues/6984)).

For a range delete that must be **resumable or crash-safe across a process
restart**, use `OpenDeleteRangeCursorAsync`; see
[Durable Cursors](durable-cursors.md).

### TTL expiry

Expired entries are filtered on every user-facing read path. See [TTL](ttl.md).

### Clock skew

The guarantees in this document assume reasonably synchronised **silo**
clocks (not client clocks). Two concurrent writes resolve by HLC: the
write with the later wall-clock tick wins. In pathological drift
scenarios the tombstone-grace window
(`LatticeOptions.TombstoneGracePeriod`, default 24 h) gives a lagging
replica time to converge before physical reclamation. On a replicated
tree that window is not trusted on its own: a tombstone is reaped only
once replication has delivered every write it beats (see
[Tombstone reap gate](../lattice.replication/replication-drivers.md#tombstone-reap-gate)).

### Cancellation

Every `ILattice` method accepts a `CancellationToken`. Cancellation
before a mutation has committed leaves the operation as if it had never
been attempted. Cancellation after a long-running coordinator (saga,
resize, snapshot, reshard, merge) has accepted the request does **not**
roll back: the coordinator drives itself to a terminal state on its
own, and the matching `Is*CompleteAsync` eventually returns `true`.

---

## What Lattice does **not** guarantee

- **Global transaction ordering.** Two concurrent `SetManyAtomicAsync`
  calls touching overlapping keys resolve pairwise by LWW; there is no
  serializable global order across sagas.
- **Reader isolation during one-shot range deletes.** `DeleteRangeAsync`
  is per-key linearizable but is not registry-coordinated, so a reader
  concurrent with a long-running range delete may observe some keys
  tombstoned and others still live. For an isolated range delete,
  stage it via `SetManyAtomicAsync` or gate visibility with an
  application-level marker key. (`SetManyAtomicAsync` itself does
  guarantee reader isolation tree-wide.)
- **Cross-tree atomicity of incidental multi-tree operations.** A single
  `ILattice` tree's per-operation atomic visibility does not automatically
  extend to operations that touch more than one tree as a side effect (e.g.
  `MergeAsync`, `SnapshotAsync`): those are LWW-convergent on the
  destination but not atomic-visible, so readers of both trees may observe the
  in-flight state. For an explicit all-or-nothing write spanning multiple
  trees, use the cross-tree saga primitive (`SetManyAtomicAsync` /
  the `BeginAtomicWrite` builder), which extends atomic visibility across
  every participating tree - see
  [Cross-tree (multi-tree) atomic visibility](#cross-tree-multi-tree-atomic-visibility) above.
- **Cross-tree causality.** The causal+ guarantees shipped in the
  replication package are scoped to single-tree writes; a multi-tree
  operation does not establish a causal edge between those trees on
  remote peers. Each tree converges independently under its own
  per-tree vector clock.
