---
agent_spec: "docs/agents/api/lattice.json"
---

# Durable Cursors

Durable cursors are server-side, checkpointed iterators for long-running key
scans and resumable range deletes. Unlike the stateless
[`ScanKeysAsync` / `ScanEntriesAsync`](api.md#enumeration) scans - which are
bounded by `LatticeOptions.MaxScanRetries` and die with the client process -
and a one-shot `DeleteRangeAsync`, which reports no progress until it returns,
a cursor grain persists its position to Orleans storage
after every page. A new activation reads that checkpoint and continues exactly
where the previous one stopped, making export jobs, ETL pipelines, and
range-delete sweeps transparent to silo failovers, client restarts, and
topology changes (shard splits).

See [API Reference - Stateful Cursors](api.md#stateful-cursors)
for the full method signatures, return types, error surface, and code examples.
This document covers the design, grain lifecycle, and performance
characteristics.

## When to use a durable cursor

| Scenario | Recommendation |
|----------|----------------|
| Short-lived scan, client stays up, few thousand keys | Stateless `ScanKeysAsync` / `ScanEntriesAsync` - lower overhead, no grain state |
| Export or migration that may span minutes | Durable cursor - survives failover, no client retry code needed |
| Range delete that must survive interruption | `OpenDeleteRangeCursorAsync` - tracks tombstoning progress across steps |
| Topology under aggressive splitting, `MaxScanRetries` exhaustion | Durable cursor - each step has its own retry budget; topology churn only affects one step at a time |
| Cursor ID must be handed off between processes or services | Durable cursor - any client that knows the opaque ID can resume |
| Multi-page scan that must observe the same saga-decision view across every page | Durable key/entry cursor opened with `pointInTime: true` - see [Point-in-time cursors](#point-in-time-cursors) |
| Multi-page scan that must observe no write committed after it opened | Snapshot cursor (`OpenSnapshotKeyCursorAsync` / `OpenSnapshotEntryCursorAsync` and their `WherePredicate` variants) - see [Snapshot cursors](snapshot-cursors.md); its open is shed with `LatticeSaturatedException` while the tree's WAL is saturated, unless `LatticeOptions.ShedSnapshotOpensWhenSaturated` is turned off |

## Architecture

### Grain model

Each cursor is backed by a single internal grain activation keyed
`{treeId}/{cursorId}`, where `cursorId` is a server-assigned opaque GUID
returned by the `Open*Async` call. The grain is an internal implementation
detail, so application code cannot reference it. Callers interact
exclusively through the `ILattice` facade.

```mermaid
sequenceDiagram
    participant C as Client
    participant L as ILattice
    participant G as Cursor grain
    participant P as Persistent State
    participant S as Shards

    rect rgb(235,245,255)
        Note over C,P: Open
        C->>L: Open*Async(spec)
        L->>G: open(treeId, spec)
        G->>P: WriteStateAsync() - phase=Open, spec frozen
        L-->>C: cursorId (opaque GUID)
    end

    rect rgb(235,255,240)
        Note over C,S: Next (repeated per page)
        C->>L: Next*Async(cursorId, pageSize)
        L->>G: next page(pageSize)
        G->>S: ScanKeysAsync(effStart, effEnd)
        S-->>G: keys (split-ordering preserved)
        G->>P: WriteStateAsync() - advance LastYieldedKey
        G->>G: slide the idle-TTL reminder
        L-->>C: LatticeCursorKeysPage
    end

    rect rgb(255,245,235)
        Note over C,P: Close
        C->>L: CloseCursorAsync(cursorId)
        L->>G: close
        G->>G: unregister the idle-TTL reminder
        G->>G: release pins and snapshot baselines
        G->>P: ClearStateAsync()
        G->>G: DeactivateOnIdle()
        L-->>C: ok
    end
```

### Cursor phase state machine

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Cursor grain

    Note over G: NotStarted

    C->>G: Open*Async(...) via ILattice
    Note over G: Open - spec and treeId persisted

    loop Until HasMore = false
        C->>G: Next*Async(pageSize)
        G-->>C: LatticeCursorKeysPage / LatticeCursorEntriesPage (HasMore = true / false)
    end

    Note over G: Exhausted

    opt Further Next*Async calls are idempotent
        C->>G: Next*Async(pageSize)
        G-->>C: empty page (HasMore = false)
    end

    C->>G: CloseCursorAsync(cursorId) via ILattice
    Note over G: Closed - state cleared, grain deactivates
```
### Persisted state

The persisted cursor state is intentionally minimal - a silo restart only
needs to replay one page of work, and the checkpoint must be cheap to write
on every step.

| Field | Type | Purpose |
|-------|------|---------|
| `TreeId` | `string` | Target tree grain key |
| `Spec` | `LatticeCursorSpec` | Kind, start/end bounds, direction, `PointInTime`, `ZeroObservableWrites` (snapshot cursors), and the optional server-side `Predicate` of a `*WherePredicateAsync` cursor - frozen when the cursor opens |
| `Phase` | cursor phase | `NotStarted` / `Open` / `Exhausted` / `Closed` |
| `LastYieldedKey` | `string?` | Last key returned or tombstoned. `null` before the first step. |
| `DeletedTotal` | `int` | Cumulative tombstone count (delete-range cursors only) |
| `PointInTimeSnapshot` | map of saga id (`Guid`) to decision status, or `null` | The per-tree transaction-registry snapshot captured when the cursor opens. Persisted only for point-in-time cursors; `null` for live-mode and snapshot cursors. |
| `SnapshotPinId` | `Guid` | The pin id the cursor mints at open and registers with the tree's transaction registry so the decisions it captured are retained. Empty for live-mode cursors and for point-in-time cursors whose snapshot captured no decided saga (in-flight entries are never pinned). A snapshot cursor carries a minted id that is never registered, because it pins no registry decisions. |
| `SnapshotCoordinate` | `LatticeSnapshotCoordinate?` | Tree-wide coordinate captured when a zero-observable-writes snapshot cursor opens: the pinned shard-map version (and, for a multi-shard tree, the map itself), the physical tree id the capture ran against, the per-shard, per-partition WAL heads the frozen baselines were captured at, and the per-open baseline token that keys those baselines, so a reactivated cursor keeps serving the view it opened with. A snapshot cursor persists no `PointInTimeSnapshot`: its frozen baselines already fix saga visibility at the captured heads. `null` for non-snapshot cursors. |
| `SnapshotBaselinePersisted` | `bool` | `true` once a snapshot cursor has durably flushed its per-shard frozen baselines. The baselines seed the transient snapshot leaves in memory at open and are flushed lazily only the first time a page reports more results (the cursor must now survive past page 1 across failover or eviction); a cursor that drains in a single page never sets it and can skip the durable baseline delete on close. `false` for non-snapshot cursors. |

### Step sequence

Every `Next*Async` / `DeleteRangeStepAsync` call follows the same pattern:

```mermaid
sequenceDiagram
    participant C as Client
    participant L as ILattice
    participant G as Cursor grain
    participant S as Shards

    C->>L: NextKeysAsync(cursorId, pageSize)
    L->>G: next keys page(pageSize)
    G->>G: check the cursor is open for Keys
    G->>G: compute the effective range - advance bounds past LastYieldedKey
    G->>S: ScanKeysAsync(effStart, effEnd, reverse)
    S-->>G: streamed keys (up to pageSize, split-ordering preserved)
    G->>G: WriteStateAsync() - checkpoint LastYieldedKey
    G->>G: slide the idle-TTL reminder
    G-->>L: LatticeCursorKeysPage{Keys, HasMore}
    L-->>C: LatticeCursorKeysPage
```

### Effective range computation and resumption

Resumption after a silo failover requires no replay of prior pages - the grain
recomputes `effStart` / `effEnd` from the persisted `LastYieldedKey` and
issues the next bounded `ScanKeysAsync` / `ScanEntriesAsync` call:

- **Forward scan:** `effStart = LastYieldedKey + "\0"` - the lexicographically
  first key strictly after the last yielded one. `effEnd` is unchanged.
- **Reverse scan:** `effEnd = LastYieldedKey` - the last yielded key becomes
  the exclusive upper bound, so it is not re-yielded. `effStart` is unchanged.

A key yielded by step *i* is therefore never re-yielded by step *i+1* or
later, regardless of any shard splits that occur between steps.

### Ordering under concurrent shard splits

Because each step delegates to the normal `ScanKeysAsync` /
`ScanEntriesAsync` / `DeleteRangeAsync` path, **ordering preservation under
concurrent shard splits applies within each step**: concurrent shard splits are reconciled via
in-line cursor injection into the k-way merge priority queue, bounded by
`LatticeOptions.MaxScanRetries`. See [Shard Splitting](shard-splitting.md)
for the full reconciliation design.

Across steps, global ordering is preserved by the effective-range logic: the
continuation bound strictly excludes every previously-yielded key, so a split
that moves keys between steps is naturally handled by the next step's sharded
range query.

## Point-in-time cursors

A durable key or entry cursor opened with `pointInTime: true` keeps the
tree's saga decisions of the moment it was opened, and every page reads with
them.

This does not give one view of a batch. The kept decisions hide the values of a
`SetManyAtomicAsync` saga that commits later only until the leaf has made them
ordinary rows, which is usually a moment after the commit. If the saga commits
between two pages, the later page shows its new value although an earlier page
has shown an old one. To see a batch whole or not at all across pages, open a
[snapshot cursor](snapshot-cursors.md) instead. See
[Scans beside an atomic batch](consistency.md#scans-beside-an-atomic-batch).

```csharp verify
var cursorId = await tree.OpenEntryCursorAsync(
    startInclusive: null,
    endExclusive: null,
    reverse: false,
    pointInTime: true);
try
{
    while (true)
    {
        var page = await tree.NextEntriesAsync(cursorId, pageSize: 500);
        foreach (var (k, v) in page.Entries)
        {
            // Every page reads with the saga decisions captured at
            // OpenEntryCursorAsync time. A saga that commits between two
            // pages can still be shown in part.
        }
        if (!page.HasMore) break;
    }
}
finally
{
    await tree.CloseCursorAsync(cursorId);
}
```

### How it works

1. **Capture at open.** The open takes one snapshot of the tree's
   saga-decision registry and persists the resulting map of saga id to
   decision status as the cursor's `PointInTimeSnapshot` (see
   [Persisted state](#persisted-state)).
   Once the tree's registry is sharded (sagas minted while
   `LatticeOptions.TxRegistryShardCount` is above `1`), the snapshot unions every
   registry shard the tree has written to plus the legacy registry, and
   re-reads the shards' revisions to confirm the union is a consistent cut,
   settling after a bounded number of attempts for the latest union - which is
   still exact for every individual saga.
2. **Pin retention.** If the snapshot recorded a decision for any txid
   (entries the snapshot read as still in flight are excluded - they have no
   tombstone to protect yet), the cursor mints a pin id and pins those
   txids on each registry shard that owns at least one of them, so the
   registry retains every observed decision (including one it has already
   tombstoned) for the cursor's lifetime. The pin is requested for
   `LatticeOptions.MaxCursorSnapshotPinTtl` (default 7 days), which is also
   the registry's cap on the pin's lifetime (a positive value shorter than
   `LatticeOptions.TxDecisionRetention` is raised to it); a non-positive value
   disables the cap, so the pin does not expire and is released only when the
   cursor closes or its idle-TTL reminder fires. The pin id is persisted as the cursor's
   `SnapshotPinId`. Entries the snapshot read as
   indeterminate are pinned too: an indeterminate reading is an
   aged-out tombstone whose decision row is still stored, which is
   exactly the row a pin exists to protect, and because the retention
   mask is pin-aware the pin also restores the recorded outcome to this
   cursor.
3. **Per-step replay.** Every `NextKeysAsync` / `NextEntriesAsync`
   re-enters the captured registry snapshot through an ambient scope
   before fanning out
   to leaves. Every leaf RPC for the step reads the same registry view
   - identical to the steady-state behaviour of
   `GetManyAsync` / `CountAsync` / `CountPerShardAsync`, just held
   across multiple pages. Note what carries the per-step guarantee
   here, because it is easy to credit to the wrong mechanism: inside
   the scope, the leaf read path answers from
   the captured snapshot and **returns without contacting the
   registry**, so a step's per-key readings were fixed at open and no
   amount of registry-side pruning can move them. The pin in step 2 is
   not what makes that true and could not be - there is no registry
   lookup on this path for it to affect. The pin matters for the reads
   that *do* reach the registry: an unscoped read of the same keys
   while the cursor is open, and (per step 2) an entry the snapshot
   captured as indeterminate.
4. **Pin refresh.** Each step also refreshes the pin on every registry
   shard that holds it, sliding the registry-side TTL; the refresh succeeds
   only while every one of those shards still holds the pin. A cursor that
   pages actively never runs out the pin TTL; a stalled cursor that misses
   the slide will eventually be reaped by the registry, and its next step
   throws `LatticeCursorSnapshotExpiredException` and closes the cursor.
5. **Release on close / TTL expiry.** `CloseCursorAsync` and the
   cursor's own idle-TTL reminder both release the pin from every registry
   shard, freeing the retained decisions so registry tombstone-prune can
   resume.

### Caps and failure modes

Independent caps bound the registry footprint a forgotten or
stalled point-in-time cursor can occupy:

| Cap | Default | Effect |
|-----|---------|--------|
| `LatticeOptions.CursorIdleTtl` | 48 h | Cursor-grain idle reminder releases the pin on inactivity. |
| `LatticeOptions.MaxCursorSnapshotPinTtl` | 7 d | Registry-side hard cap on a single pin's lifetime, never shorter than `TxDecisionRetention` (a shorter positive value is raised to it). A live cursor slides this on every `Next*Async`; a stalled cursor that misses the slide surfaces `LatticeCursorSnapshotExpiredException` on its next call and the cursor must be reopened. A non-positive value (for example `Timeout.InfiniteTimeSpan`) disables the cap: the pin never expires and is released only by close or the idle-TTL reminder. |
| `LatticeOptions.MaxPinnedSagaDecisions` | 100 000 | Cap on the union of saga decisions pinned by every live point-in-time cursor on a tree's saga-decision registry; once the registry is sharded, each registry shard enforces it over the decisions it owns. Opening a point-in-time cursor (`OpenKeyCursorAsync` / `OpenEntryCursorAsync` with `pointInTime: true`) throws `LatticeCursorRegistryPinExhaustedException` when accepting the new snapshot would breach the cap; existing pinned cursors continue paging. |

| Condition | Exception |
|-----------|-----------|
| Opening a point-in-time cursor would push the tree's pinned-decision count past `MaxPinnedSagaDecisions` | `LatticeCursorRegistryPinExhaustedException` |
| `NextKeysAsync` / `NextEntriesAsync` on a point-in-time cursor whose pin has been evicted (TTL elapsed or registry reaper ran) | `LatticeCursorSnapshotExpiredException` |

A delete-range cursor cannot be opened in point-in-time mode:
`OpenDeleteRangeCursorAsync` exposes no `pointInTime` option at all, because
range deletes are mutations rather than snapshot reads. Point-in-time pinning
applies only to key and entry cursors (`OpenKeyCursorAsync` /
`OpenEntryCursorAsync` and their `WherePredicate` variants).

### Cost vs. live mode

Live-mode and point-in-time cursors share the same per-step
checkpoint and shard fan-out cost. Point-in-time mode adds:

- One saga-decision registry snapshot read and one pin registration at open
  (the registration is skipped when the snapshot captured no decided saga).
  On a sharded registry the read fans out across the tree's registry shards
  and the registration goes to each shard that owns a pinned decision.
- One pin refresh per step, issued before the step's scan, on each shard
  holding the pin.
- One pin release at close or idle-TTL expiry, on every registry shard.

The persisted `PointInTimeSnapshot` adds one dictionary entry per
in-flight or recently-completed saga at open time to the cursor's
storage row; it does not grow as the cursor pages.

## Self-cleanup (idle-TTL reminder)

To prevent cursor state leaking when a client forgets `CloseCursorAsync`,
every cursor grain registers a sliding idle-TTL reminder (`cursor-ttl`) after
every successful call. If the reminder fires with no intervening activity, the
grain releases any registry pin and snapshot baselines the cursor holds,
clears its persisted state and deactivates.

```mermaid
sequenceDiagram
    participant R as Orleans Reminders
    participant G as Cursor grain

    Note over G: After every Open / Next / Step
    G->>R: RegisterOrUpdateReminder("cursor-ttl", dueTime=CursorIdleTtl, period=CursorIdleTtl)

    Note over R: CursorIdleTtl elapses with no calls
    R->>G: ReceiveReminder("cursor-ttl")
    G->>G: release pins and snapshot baselines, then state.ClearStateAsync()
    G->>R: UnregisterReminder("cursor-ttl")
    G->>G: DeactivateOnIdle()
```

The cursor implementation inherits this machinery from an internal TTL
base that is also used by atomic-write coordinators. Each user of that
base resolves its own reminder name, TTL value and expiry action -
`CursorIdleTtl` and `AtomicWriteRetention` are separate options and do not
share a value.

**Configuration:**

```csharp verify
// Per-tree
siloBuilder.ConfigureLattice("my-tree", o =>
    o.CursorIdleTtl = TimeSpan.FromHours(6));

// Global default
siloBuilder.ConfigureLattice(o =>
    o.CursorIdleTtl = TimeSpan.FromHours(6));
```

Set `CursorIdleTtl = Timeout.InfiniteTimeSpan` to disable automatic cleanup.
The minimum effective interval is **1 minute** (Orleans reminder granularity);
smaller values are clamped to that floor.

## Performance characteristics

### Per-step overhead

Every `Next*Async` / `DeleteRangeStepAsync` call incurs two additional I/O
round-trips above a direct stateless scan call:

| Cost component | Magnitude | Notes |
|----------------|-----------|-------|
| `WriteStateAsync` - checkpoint | 1 x storage write per step | Serialises the cursor state (< 10 KB for a live-mode cursor; see [Grain state size](#grain-state-size)). On memory provider: negligible. On Azure Table / SQL: ~1-5 ms. |
| `RegisterOrUpdateReminder` - TTL slide | 1 x reminder-table write per step | ~1-5 ms round-trip. See [debounce](#reducing-reminder-write-frequency) below. |
| Extra grain round-trip | +1 Orleans call per step | The cursor grain sits between `ILattice` and the shard fan-out. Typically < 1 ms on a local cluster. |
| Shard fan-out | Same as `ScanKeysAsync` / `ScanEntriesAsync` | Each step is a normal sharded scan - no additional shard calls. |

**Total per-step overhead: ~2-10 ms**, dominated by the storage provider
round-trip.

### Large-export scenario

For a 10 million key export with `pageSize = 500` (20 000 steps):

| Metric | Value |
|--------|-------|
| Steps | 20 000 |
| Checkpoint writes | 20 000 |
| Reminder slides | 20 000 |
| Extra wall-clock time at 2 ms/step | ~= 40 s |
| Extra wall-clock time at 5 ms/step | ~= 100 s |

This overhead is typically small relative to the actual I/O cost of streaming
10 M keys across the network, but it is not zero.

### Reducing reminder write frequency

An internal TTL debounce hook defaults to `TimeSpan.Zero`, meaning the
reminder slides on every call. Internal callers can throttle
`RegisterOrUpdateReminder` calls to at most one per interval, accepting a
slightly stale TTL window in exchange for lower reminder-table pressure.
This is not surfaced on `LatticeOptions`.

The simpler alternative is to **increase `pageSize`**: halving the step
count halves the reminder and checkpoint write count proportionally.

### Grain state size

The persisted cursor state is intentionally minimal. For a live-mode cursor,
even with a 4 KB `LastYieldedKey` and a 1 KB spec, the checkpoint is < 10 KB. A
point-in-time cursor adds its captured decision map (one entry per in-flight
or recently completed saga at open), and a snapshot cursor adds its
coordinate - including, on a multi-shard tree, the pinned routing map.
Aggregate reminder-table storage for a typical fleet of concurrent cursors
is negligible.

### Concurrent cursors

Each cursor grain is a single-threaded Orleans activation. Concurrent pages
from *different* cursors run in parallel with no cross-cursor coordination -
*N* concurrent cursors are equivalent in throughput to *N* independent
stateless scans, plus the per-step overhead per cursor.

## Stateless vs. durable - decision guide

| Dimension | Stateless (`ScanKeysAsync` / `ScanEntriesAsync`) | Durable cursor (live mode) | Durable cursor (point-in-time) |
|-----------|------------------------------------------|----------------|----------------|
| Survives silo failover | No - stream terminates | Yes - resumes from checkpoint | Yes - resumes from checkpoint *and* retained registry pin |
| Survives client restart | No | Yes - cursor ID is the resume token | Yes |
| Caller retry code needed | Required for robustness under splits | None needed | None needed |
| Per-page overhead | Zero | ~2-10 ms (checkpoint + reminder slide) | ~2-10 ms (adds one registry refresh RPC) |
| Ordering under splits | Per-call reconciliation (see [Shard Splitting](shard-splitting.md)) | Per-step reconciliation | Per-step reconciliation |
| Atomic visibility | Per key; a saga can be shown in part | Per key; a saga can be shown in part | Per key; a saga can be shown in part - use a [snapshot cursor](snapshot-cursors.md) |
| Max scan duration | Bounded by `MaxScanRetries` | Unbounded - each step has its own budget | Unbounded while it pages - each step slides the registry pin; see [Caps and failure modes](#caps-and-failure-modes) for what ends an idle one |
| Idle cleanup | No state to clean up | Automatic via idle-TTL reminder | Idle-TTL reminder + registry-pin TTL |
| Cursor ID transferable across processes | No | Yes | Yes |
| Available for range delete | No | Yes via `OpenDeleteRangeCursorAsync` | No - range deletes are mutations, not snapshot reads |
| Best for | Interactive queries, short scans | Long exports, ETL, background sweeps | Long exports that resolve open sagas alike on every page; for a batch whole or not at all use a snapshot cursor |

## See also

- [API Reference - Stateful Cursors](api.md#stateful-cursors) -
  full method signatures, return types, error surface, and code examples.
- [Snapshot cursors](snapshot-cursors.md) - the zero-observable-writes
  cursor family (`OpenSnapshot*CursorAsync`) that shares this cursor
  lifecycle, and its admission shedding under WAL saturation.
- [Consistency - Enumeration](consistency.md#enumeration) - the formal
  consistency classification of live-mode and point-in-time cursor steps.
- [Atomic Writes](atomic-writes.md) - the saga primitive whose
  visibility flip point-in-time cursors freeze for the cursor's lifetime.
- [Shard Splitting](shard-splitting.md) - ordering preservation under
  concurrent topology changes (applied within each cursor step).
- [Configuration](configuration.md) - `CursorIdleTtl`,
  `MaxCursorSnapshotPinTtl`, `MaxPinnedSagaDecisions`, `MaxScanRetries`,
  and other tunables.
