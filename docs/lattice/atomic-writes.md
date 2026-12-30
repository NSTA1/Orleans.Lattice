---
agent_spec: "docs/agents/invariants.yaml"
---

# Atomic Multi-Key Writes

`ILattice.SetManyAtomicAsync(entries)` commits a batch of key-value pairs with
all-or-nothing semantics: either every entry in the batch is durably written,
or - on any failure - none of them is, and every key keeps its pre-saga value.
The feature is implemented as a saga coordinator that stages the whole batch
through the tree's batched write path as prepared writes readers cannot see,
then makes it visible - or discards it - with a single commit or abort
decision recorded in the tree's transaction registry. An abort issues no
per-key rollback writes.

The non-atomic `SetManyAsync` remains available for throughput-oriented use
cases where partial application on failure is acceptable.

If you need to commit a tree write all-or-nothing *together with* a non-tree
effect - a payment, an email, a call to another grain - reach for the
[Atomic Action](atomic-action.md) coordinator instead. It generalizes this
key-only atomic write to an ordered plan of arbitrary caller-defined
forward/compensate steps, and ships a built-in tree-write step that delegates
back to this machinery, so a `SetManyAtomicAsync`-equivalent mutation can be one
step of a larger saga without giving up the atomicity guarantees described here.

## Atomicity Guarantees

This section describes the **atomicity** contract of the saga. For the
reader-visibility model - the per-tree transaction registry's linearization
point and how each read path consults it - see
[Consistency: Atomic visibility](consistency.md#atomic-visibility).
The atomicity guarantee is **universal**: it holds within a single
tree on the local cluster *and* across every cluster the tree
replicates to. Receiver-side replication routes prepared writes and
the per-shard terminal mark through the same transaction-registry
linearization point used locally, so a remote reader concurrent with
replication of a `SetManyAtomicAsync` observes either zero or all of
the saga's keys - never a partial view (see Consistency for details).

> **Limit:** this does not hold across the pages of a scan or of a cursor that
> is not a snapshot cursor. If a batch commits while one runs, it can be shown in
> part; see [Scans beside an atomic batch](consistency.md#scans-beside-an-atomic-batch).

Given a batch `[(k0, v0), (k1, v1), ..., (kN-1, vN-1)]`, a successful
`SetManyAtomicAsync` call guarantees:

1. **All-or-nothing commit.** On successful return every `ki` holds `vi` as
   its last-writer-wins (LWW) value, or - if the saga failed - every `ki`
   holds the value it had before the saga started (its pre-saga value; a
   key that did not exist before the saga stays absent).
2. **Sequential per-key ordering.** Each key is written at most once by the
   saga, with a monotonically-increasing [Hybrid Logical Clock](state-primitives.md)
   timestamp. An abort issues no rollback writes - the saga's prepared writes
   were never visible - so a write an external writer raced in during the
   saga is never overwritten by a rollback.
3. **Crash recovery.** If the silo hosting the saga grain crashes mid-flight,
   a keepalive reminder resumes the saga on reactivation and drives it to a
   terminal state (either Completed or Compensated + Completed). A saga that
   had already recorded its commit is completed; one that had not is
   compensated, because by then its caller has been answered (see
   [Batches whose caller was answered](#batches-whose-caller-was-answered)).
4. **Input validation.** Duplicate keys and null keys fail fast with
   `ArgumentException` before any write is attempted. A null value fails fast
   for an upsert entry, but is permitted for a delete entry in a mixed
   set+delete batch (a delete carries no value). An empty batch returns
   immediately without contacting any leaf grain. The tree's write bounds are
   applied up front as well, before the saga starts, so a batch they refuse
   stages and persists nothing: with
   [`MaxKeyLength`](configuration.md#maxkeylength) or
   [`MaxValueSizeBytes`](configuration.md#maxvaluesizebytes) set, an upsert
   with a longer key or a larger value fails with `ArgumentException`, and
   while the tree is at an enforcing
   [`MaxLiveKeys`](configuration.md#maxlivekeys) or
   [`MaxEstimatedBytes`](configuration.md#maxestimatedbytes) cap (a
   best-effort check against a cached footprint) the call fails with
   `LatticeQuotaExceededException`. A delete-only batch skips the caps,
   because it can only shrink the tree. Delete keys are not length-checked up
   front: a delete key longer than `MaxKeyLength` is refused only when the
   saga writes the batch, so the saga aborts and the call throws
   `InvalidOperationException`. A registered `ILatticeWriteInterceptor`
   (schema enforcement and schema versioning) also runs over the upserts up
   front: a transformed value is the one staged, and a value it rejects or
   dead-letters fails the whole call with `LatticeWriteRejectedException`
   before the saga starts. Deletes are not intercepted.
5. **Idempotent client retry.** A re-invocation of the same saga grain (same
   `treeId` + `operationId`) after successful completion returns success
   without re-executing. A re-invocation after a compensated-failure replays
   the original `InvalidOperationException` with the preserved failure
   message. A re-invocation passes the same up-front checks as a first call,
   though, so they can refuse it before it reaches the saga - while the tree
   is at an enforcing cap, for example, the retry throws
   `LatticeQuotaExceededException` instead of returning the original outcome.

### What `SetManyAtomicAsync` does **not** guarantee

- **Cross-tree atomicity (this call).** A `SetManyAtomicAsync` call is
  bound to a single tree (`ILattice`) and the per-tree transaction
  registry is its unit of atomic visibility. To commit a batch
  spanning two or more distinct trees all-or-nothing, use
  `IGrainFactory.SetManyAtomicAsync` (or the
  `BeginAtomicWrite` fluent builder) - a two-level saga that layers a
  single global decision over each tree's per-tree saga. See
  [Cross-tree (multi-tree) atomic writes](#cross-tree-multi-tree-atomic-writes)
  below.
- **Ordering across distinct sagas.** Two concurrent `SetManyAtomicAsync`
  calls touching overlapping keys are resolved pairwise by LWW - the later
  HLC tick wins per key. There is no global transaction order.
- **Abort durability in every failure mode.** If recording the abort
  decision or broadcasting the abort terminals fails, the saga stays in its
  compensate phase and the keepalive reminder keeps re-driving it until it
  completes; operators can inspect the failure message the saga records in
  its persisted state. This is rare in practice and limited to
  total-storage-outage scenarios.

## Usage

```csharp verify
var tree = grainFactory.GetGrain<ILattice>("orders");

// Byte-array surface
var batch = new List<KeyValuePair<string, byte[]>>
{
    new("order:42/status", Encoding.UTF8.GetBytes("shipped")),
    new("order:42/tracking", Encoding.UTF8.GetBytes("1Z999")),
    new("customer:alice/last-order", Encoding.UTF8.GetBytes("42")),
};
await tree.SetManyAtomicAsync(batch);

// Typed extension (System.Text.Json by default)
var typedBatch = new List<KeyValuePair<string, Order>>
{
    new("order:42", new Order("42", 99.95m)),
    new("order:43", new Order("43", 12.50m)),
};
await tree.SetManyAtomicAsync(typedBatch);
```

## Mixed upsert + delete batches

`SetManyAtomicAsync(upserts, deletes, operationId)` commits a batch that mixes
**upserts and deletes** in a single all-or-nothing visibility flip. Every key
in `upserts` is written and every key in `deletes` is tombstoned as one atomic
unit: a reader observes either the whole batch applied or none of it, never a
partial state where some upserts are visible but the deletes are not (or vice
versa). Each delete becomes visible on commit and is dropped on abort, riding
the **same saga terminal** as the upserts.

If a batch deletes a counter, set or map, or writes it as a plain value, and
another change of the same key is confirmed between the batch's prepare and its
commit, that change counts on top of the batch's result (issue #7182).

There are rare exceptions. What was there before the batch then stays, or the batch's plain
value is lost. Delete the key or write the value once more if you see that:

- The key moves to another leaf after that change, and the values of all such keys that move
  with it are larger than 16 KB together, or a silo of an older version holds the new leaf.
  The result is right again when that leaf opens the next time, unless the key moves once
  more, the leaf stores a snapshot before that, or what was there came from a batch that was
  open when this one was prepared.
- More than 64 changes come in between.
- The batch's prepare has to be repeated, and the change comes while the repeated one is
  being written.
- The key's leaf stops in between, and the batch has been open, with the change beside it,
  for more than two minutes. For that long the leaf waits with its next snapshot
  ([Write-ahead log](wal.md)), unless it has to divide.
- Two batches both delete or overwrite the key, and a third one changes it beside both. The
  two need not be open at the same time: it is enough that the third batch is open before
  the first of them ends and after the second is prepared. If the leaf stops after one of
  the two has ended, and opens before the other does, that other one has no effect.

**In a replicated tree this does not hold,** that is, in one that is listed in
`LatticeReplicationOptions.ReplicatedTrees` or enabled in the
[runtime configuration](../lattice.replication/runtime-config.md). Each cluster would have to
decide for itself, and the clusters could then hold different values for good. So if a
counter, set or map is changed there while a batch deletes it or writes it as a plain value:

- The key keeps what it had before, with the other change, and a plain value of the batch is
  lost, although the batch is confirmed. If another batch had prepared its change first and
  ends first, the plain value replaces that change. In a cluster that still runs an older
  version the value is lost, as it was before, and the two clusters differ until the key is
  written again.
- If the leaf hears of the commit twice, for example after a lost answer, it can add such a
  lost value after all. It does so only if the value had nothing to replace. Otherwise the
  value stays lost, because the old amount would count with it.

A tree that is enabled in the runtime configuration only counts as not replicated from the
start of a silo until the silo has read that configuration, and while its clusters disagree
about its merge mode. A batch that ends in that time can leave the clusters with different
values for good.

In a tree that declares its merge mode, a plain value of a batch is also added to what the
key held if the key moves to another leaf while the batch is open, even if nobody else
changes the key: 2 written over 1 can show 3 then. A cluster in which the key has not moved
shows 2. A value that had been lost can also come back after the key was deleted or
replaced, if the key's leaf has divided or opened again since and then hears of the commit
a second time. So do not write counters, sets or maps as plain values in a batch there (see
[Replication modes](../lattice.replication/replication-modes.md#single-shape-per-tree)).

Three batches on one key can also leave a change that should be gone. One adds to a
counter, a second one, prepared after it, deletes the counter, and a third writes a
plain value. If the third ends first, then the one that adds, and the key moves to another
leaf before the delete ends, under the same condition of 16 KB or an older silo, the counter
holds the plain value with the change on top: with 2 added and 8 written it shows 10, not 8.
Write the value once more.

A call that changes the key beside the batch can fail without an answer, for example with
a timeout, and be stored all the same. If the leaf opens before it has read that record,
the batch's delete or value has no effect either: what was deleted is back, or the plain
value that the batch wrote is missing, although the batch was confirmed. Repeat such a
call only after the batch has ended: that also puts a deleted key right. A missing plain
value has to be written again.

Two more limits concern a leaf that opens again. If a silo stops between the commit of a
batch that adds to a counter and the record that follows that commit, a range delete of
the counter made at the same time can remove the batch's change too, or bring the deleted
amount back. That also needs more than 64 other batches on the leaf before the delete is
in the log. And a leaf remembers at most 20,000 changes of ended batches that it could
meet once more in its log. If it settles more than that while it cannot move its position
in the log, a change that was deleted since can come back when the leaf opens.

The other way round, if a batch changes a counter, set or map and the key moves to
another leaf before the commit, and is written as a plain value there, reads and
conditional writes show that value until the end of the batch arrives, normally a
moment later. The batch's change then counts on top of it, but only until the new leaf
opens again: after that the change is gone and the plain value stands alone. With 1
added and 4 written, the counter shows 5 and later 4. Make the change once more if you
see that.

With counters there is one case more, and it is not rare. An increment is stored
as the new total of its `replicaId`. If the same `replicaId` had added to the
counter before the batch, an increment that comes between the prepare and the
commit brings that older amount back with it: 5 added, a delete prepared, 1
added, committed, and the counter shows 6. The same goes for version vectors. Sets
and maps do not have this: an added element or entry brings only itself.

A mixed batch is the primitive behind atomic re-key retraction: when a logical row moves
from key `A` to key `B`, the upsert at `B` and the delete at `A` flip together,
so a read of both keys (`GetManyAsync`) never sees both at once or neither. A
scan that runs meanwhile can (see the limit above). The materialised-view
maintainer uses it to flush a completed atomic batch's upserts and retraction
deletes inside one mixed op (see [Materialised views](materialised-views.md)).

A stable `operationId` is required for this overload so a client retry
re-attaches to the original saga. The delete-key channel is optional on the
wire: a batch with no deletes is byte-identical to the value-only overload.

```csharp verify
var tree = grainFactory.GetGrain<ILattice>("orders");

// Move order:42's row from the "pending" index key to the "shipped" index key
// atomically: the new key appears and the old key disappears in one flip.
var upserts = new List<KeyValuePair<string, byte[]>>
{
    new("index/shipped/order:42", Encoding.UTF8.GetBytes("42")),
};
var deletes = new List<string> { "index/pending/order:42" };

await tree.SetManyAtomicAsync(upserts, deletes, "rekey:order-42");
```

On the cross-tree fluent builder, stage a retraction with `.Delete(key)`
alongside `.Set(...)` calls under the same `ForTree(...)`; the deletes ride the
cross-tree saga and flip jointly with the upserts (see
[Cross-tree atomic writes](#cross-tree-multi-tree-atomic-writes)). Do not delete a
counter, set or map in this way if the tree is replicated: the other cluster can
keep it for good (see
[Replication modes](../lattice.replication/replication-modes.md#single-shape-per-tree)).

## Guarded atomic writes

`SetManyAtomicAsync<T>(entries, predicate)` adds an all-or-nothing
precondition: the batch commits only if **every** targeted key's pre-saga
value satisfies the predicate. The predicate is compiled to the serializable
predicate IR and evaluated once, server-side, against each key's captured
pre-saga document during the saga's prepare phase - a key with no live
pre-saga value counts as a non-match. When any key fails the saga aborts
before any write and the call returns `AtomicWriteOutcome.PreconditionFailed`
with nothing committed; when all match it returns
`AtomicWriteOutcome.Committed`. A precondition miss is reported as a value,
not an exception, so a guarded conflict is ordinary control flow. Genuine
write failures still throw and compensate exactly as the unguarded overload.

The idempotency-key overload re-attaches to the original saga and returns its
memoized outcome without re-evaluating the (pure) predicate against
possibly-moved data.

```csharp verify
var tree = grainFactory.GetGrain<ILattice>("orders");
var guardedBatch = new List<KeyValuePair<string, Order>>
{
    new("order:42", new Order("42", 99.95m)),
    new("order:43", new Order("43", 12.50m)),
};

// Only commit the whole batch if every order's current Total is below 1000.
AtomicWriteOutcome outcome =
    await tree.SetManyAtomicAsync<Order>(guardedBatch, o => o.Total < 1000m);

if (outcome == AtomicWriteOutcome.PreconditionFailed)
{
    // At least one order's pre-saga value failed the guard; nothing was written.
}
```

## How It Works

### Saga Coordinator Grain

Each call to `SetManyAtomicAsync` is routed by the tree to a saga
coordinator grain keyed by `{treeId}/{operationId}`, where `operationId` is
a GUID generated per call (or the caller-supplied idempotency key - see
[Caller-supplied idempotency keys](#caller-supplied-idempotency-keys)). The
grain persists a single saga state record whose phase transitions drive the
saga lifecycle:

```
NotStarted --> Prepare --> Execute --> registry.MarkCommitted --> fan-out --> Completed   (success)
                              |
                              +--> Compensate --> registry.MarkAborted --> fan-out --> Completed   (failure)
```

The saga's persisted phase advances through the states shown above - not
started, prepare, execute, compensate, and completed - plus two further
states that the happy-path diagram omits. The first is a terminal
**precondition-failed** state: a guard predicate evaluated against the
pre-saga snapshot failed for at least one key, so the saga aborted before any
write and committed nothing; it is memoized distinctly from ordinary
completion so a guarded caller re-reads the precondition-miss outcome on
re-attach. The second is a **prepared / paused** state used by cross-tree
sagas: every write has been staged into the leaf pending buckets (hidden from
readers) and the per-tree registry has delegated this saga's txid to the
cross-tree coordinator, and the saga waits there until the coordinator
finalizes it into commit (execute-tail) or abort (compensate). The
registry decision and the terminal fan-out run synchronously in the saga's
drive loop, between the execute / compensate phase exit and the final
completed-phase write. **The registry write is the single tree-wide
visibility flip** (see [Consistency: Atomic
visibility](consistency.md#atomic-visibility)); the terminal fan-out that
follows drains each touched leaf's pending-tx bucket - it is not the
visibility primitive, but it is re-driven until it completes (see
[Tree-wide visibility flip](#tree-wide-visibility-flip)).

### Phase 1 - Prepare

A fresh saga first asks its decision registry shard for admission. It mints
its transaction id, which fixes the shard (see
[Sharded decision registry](#sharded-decision-registry)), and the shard
refuses the saga with a `LatticeSaturatedException` whose `SaturationSource`
is `LatticeSaturationSource.TxRegistryCapacity` when its estimated row size
is still at or above `LatticeOptions.TxRegistryAdmissionBudgetBytes`
(default 768 KiB; `null` disables the bound) after it has purged expired
tombstones, counting the refusal on `orleans.lattice.saturation.refusals`
with `source=tx_registry_capacity`. The refusal comes before the saga
registers a reminder, persists anything or touches a tree shard, so
nothing is written. Only a
new saga is checked (each sub-saga of a cross-tree write included); a
resumed or re-attached saga is never refused. A refused saga discards the
transaction id it drew, so a retry - under the same `operationId` or a new
one - mints a fresh id and with it a freshly drawn shard. When
`TxRegistryShardCount` is above 1 an immediate retry is therefore worth
making, because it may land on a shard with room. A single shard's
capacity returns only as its tombstones age out of `TxDecisionRetention`,
so on an unsharded tree, or once retries keep being refused, back off for
seconds rather than milliseconds. See
[Configuration](configuration.md#txregistryadmissionbudgetbytes) and
[API Reference - Saturation back-pressure](api.md#saturation-back-pressure---latticesaturatedexception).

Once admitted, the coordinator registers a **keepalive reminder** (1-minute period) so that a
silo crash during any subsequent phase triggers reactivation and resumption
on the next reminder tick. It then resolves the tree's routing once (forcing
a refresh), groups the batch's keys by the shard that owns them, and records
the sorted set of touched shards that later drives the terminal broadcast. A
guarded batch also reads every key's pre-saga value with one batched raw-entry
read per touched shard, issued in parallel, and records each (including
absence - a tombstoned or already-expired entry counts as absent) in the saga's
persisted state. The captured pre-saga values feed guard evaluation only - no
compensation path reads them, because an abort never writes - so an unguarded
batch skips the read. A guarded batch evaluates its predicate against this
snapshot once, a key with no live pre-saga value fails the guard, and the
verdict is persisted with the phase, so a resumed saga never re-evaluates it
against data that has moved on. The
phase ends with a single state write that flips the persisted phase to
execute (or to the terminal precondition-failed state when the guard
rejected the batch), followed by a best-effort bulk registration of the
touched shards as the transaction's participants in the tree's transaction
registry.

### Phase 2 - Execute

The coordinator dispatches the saga's unwritten remainder in a single
`ILattice.SetManyAsync` call inside an ambient prepared-write scope. The
tree's shard-bucketing fan-out runs the per-shard calls in parallel,
giving the saga concurrent per-shard dispatch, and each leaf's commit
pipeline sees the prepared flag and stages every per-key write into an
in-memory per-transaction pending bucket instead of its visible entries -
so prepared writes are **invisible to concurrent readers** for the
duration of the prepare window. The saga checkpoints once, after the
whole batch has been staged; a crash mid-batch leaves that checkpoint
unwritten, and the resumed saga re-dispatches the whole remainder. That
is safe because re-staging a write the leaf already holds for the same
transaction merges into the existing pending entry rather than
duplicating it, and nothing is visible until the commit decision. Retry
semantics are **per-batch**: a failed dispatch is retried once, the whole
unwritten remainder being re-attempted, and on budget exhaustion the saga
pivots to compensate without re-throwing. Two refusal shapes bypass the
retry budget entirely: the shutdown-refused fast-path (writer-side drain
refusal or post-deactivation leaf rejection) and the saturation
fast-path - see [Shutdown back-pressure](#shutdown-back-pressure) below.

The batch is bound to one physical copy of the tree: the copy the tree
resolved to when the saga prepared. An alias swap - a resize or its undo, an
explicit alias, a shadow-cutover restore or its revert, or a schema
remediation cutover - can move the tree to another copy while the saga is in
flight, and the routing activations behind `ILattice` each cache the copy they
last resolved, so one that has not yet seen the swap still addresses the old
copy. The dispatch therefore carries the bound copy, and the routing tier
places the batch only there: a router whose cached routing names another copy
re-reads the registry, and if the tree really has moved it refuses the batch
rather than write it to a copy the saga will not commit on. The saga then
re-binds to the copy the tree resolves to now and re-dispatches the whole
batch there, without spending its retry budget. Before it records the commit
decision the saga checks the binding once more and re-binds the same way if
the tree moved after the dispatch - except when the bound copy is the source of
an online resize, which mirrors everything it takes into the copy the tree
moved to: the saga then stays bound, and the fenced source still takes the
saga's batch and its terminals and mirrors them, so the batch lands whole on
both copies and a resize undo never restores a copy holding part of it
([#4369](https://github.com/NSTA1/Orleans.Lattice/issues/4369)). A swap that
lands after the decision is recorded leaves the batch on its bound copy, where the terminal broadcast
delivers it whole. When that copy is a resized copy whose resize is then undone,
the undo discards it with every write it took, so a terminal the discarded copy
refuses counts as delivered: it is neither re-sent to the copy the undo restored,
which would land part of the batch there, nor retried until the saga stalls, and
the saga completes
([#4474](https://github.com/NSTA1/Orleans.Lattice/issues/4474)). When the bound copy is instead a
completed resize's old copy and its broadcast outlives `SoftDeleteDuration`, the
purge leaves that copy refusing every terminal; each refused terminal is
redelivered to the resized copy - to its shard at the same index, which the old
copy mirrored every prepared bucket into, to the shard that now owns each key, and
to their split-forward targets - so the saga completes. The redelivered terminal
carries no committed-values backstop: the buckets it resolves were all mirrored
there ([#4475](https://github.com/NSTA1/Orleans.Lattice/issues/4475)). A batch therefore commits wholly on one copy - kept or
discarded with it - and never in part on each
([#4358](https://github.com/NSTA1/Orleans.Lattice/issues/4358)).

### Phase 3 - Compensate (failure path only)

No per-key compensation writes are issued. The prepare-phase writes were
bucketed into each leaf's pending-tx map, so they were never visible to
readers - and a non-prepared rollback write would itself land as a fresh
visible entry that overlays the pre-saga state once the abort terminal drops
the pending bucket. Compensation therefore records the abort decision on the
per-tree transaction registry and then broadcasts `MutationKind.TxAbort`
terminal marks (see [Tree-wide visibility flip](#tree-wide-visibility-flip)),
which discard each leaf's pending bucket. Readers resolve against the
recorded abort in between, so they never observe a partial rollback.

The compensate path consults no retry counter: the per-batch retry count
is zeroed when the saga pivots to compensate, and recording the abort and
broadcasting the abort terminals are both idempotent, so a reminder-driven
re-entry simply re-drives them until they complete.

### Tree-wide visibility flip

After Execute completes (success path) or after Compensate completes
(failure path), the saga records its terminal outcome - committed or aborted - on its
decision registry shard (see [Sharded decision registry](#sharded-decision-registry)). **This single registry write is the moment
of tree-wide visibility flip.** It is the only point in the saga's
lifecycle at which any reader, anywhere in the tree, can observe the
saga's effect: every read path that finds a key in a leaf's pending-tx
bucket dials back through the registry and resolves the read against
the recorded outcome. There is no inter-leaf coordination beyond the
registry write - the post-decision / pre-fan-out window is invisible
to readers because the registry is the single tree-wide linearization
point.

After the registry write the saga broadcasts `MutationKind.TxCommit`
(success) or `MutationKind.TxAbort` (failure) terminal marks to every
shard root the saga touched - widened to any shard a concurrent split
forwarded its prepared writes to, and to any late participant the
registry reports after the first pass - which fans each mark out to the
affected leaves. The terminals drain each leaf's pending-tx bucket into
visible entries (commit) or drop the prepared values (abort). This is
**not the visibility primitive**, but it is not optional either: a
broadcast that fails leaves the saga short of completion, and the
keepalive reminder - or, for a cross-tree participant, the cross-tree
coordinator - re-drives it (the registry write and every terminal are
idempotent) until every touched shard has received its terminal.
Readers that race the fan-out continue to observe the registry-recorded
outcome via dial-back until their pending entries are drained.

### A commit applies each value at its prepare stamp

A committed saga's value is installed under last-writer-wins at the stamp
its prepare was given (`P`), not at a stamp minted when the terminal
arrives. The leaf installs the value only when the key has no row, or a row
stamped below `P`, and it stores the value AT `P`. A write acknowledged
after the prepare is stamped above `P` on the leaf that holds the key, so
it survives the terminal whether it is a local write or a write a split
shadow-forwarded in as a migration, and whichever lands first. Earlier, the
drain re-stamped the value above every row the leaf held, so a later write
imported as a migration was overwritten and lost (issue #4522).

The read path agrees with the drain. Before the terminal lands, a reader
that resolves a committed prepare treats any row stamped at or above `P` as
superseding it, so the saga's older value never surfaces between a later
write and the drain.

`P` has to travel with every copy of a prepare:

- The routing tier names the shard it dispatches each prepared write to, and
  a leaf of that shard knows the stamp it mints is the original.
- A split's or a shard fold's live shadow-forward and its retroactive sweep
  carry `P` to the destination, which buckets the prepare at `P`.
- A committed-values backstop the sweep applies carries `P` too.
- The saga coordinator's own committed-values backstop carries `P`. Before
  its execute phase ends, the coordinator learns every key's `P` from the
  bucket that holds it and persists the stamps with the execute-phase
  checkpoint, so a coordinator that reactivates after the decision still
  has them. Each terminal it sends to a shard carries the stamps of that
  shard's backstop keys, so a leaf that holds no bucket for a key - the
  sibling a leaf split moved the key's range to, say - applies the saga's
  value at `P` and never over a write acknowledged after the prepare.
- An online resize's mirror forwards each prepare to the resized copy
  carrying `P`, and every other write as the row it stored, at that row's
  own stamp, so the resized copy never re-stamps a write on its own clock.
  Its prepared-bucket sweep and the terminals it mirrors carry `P` too, so
  the resized copy orders every write exactly as the source does.
- A leaf split hands its new sibling the donor's clock, so the sibling
  stamps later writes above every prepare the donor minted.
- The write-ahead log records whether a prepare's stamp is original, so
  replay rebuilds the same decision.

The leaves report each key's `P` in their answer to the prepare itself, and
the shard roots and the routing tier pass the stamps back to the
coordinator, so on the common path it learns them with no separate round
([#6900](https://github.com/NSTA1/Orleans.Lattice/issues/6900)). `P` is fixed
the moment a leaf buckets the prepare: a split, a fold or a reactivation
carries or replays the bucket at its own stamp. The report is used only when
it is exact: on the first dispatch after the saga prepared in this
activation, when every shard and leaf reported every key it was sent, on the
copy the saga is bound to. A retried or re-routed dispatch, a saga resumed by
another activation, a prepare a leaf forwarded to a sibling, and a silo that
predates the report can each leave a bucket where the report does not reach,
so the coordinator then reads the stamps back.

The coordinator's read-back has no fallback. It reads every shard a prepare
can have reached: the touched shards and every shard a split of them leads
to. Each shard first reads the leaves it recorded the prepares reaching. If
that misses a key - the shard root reactivated since the prepares, or a
split moved the bucket - the coordinator asks again exhaustively, and each
shard reads its whole leaf chain. The buckets and their marks are replayed
from the write-ahead log, so a bucket is never lost to a reactivation. Every
entry must be accounted for, marked with its stamp or unmarked, before the
checkpoint is written. A read that faults or still misses a key fails the
batch, which the execute loop retries and, once its retries are spent,
aborts, so a saga never commits without its stamps. The
`orleans.lattice.atomic_write.prepare_stamp_read_back.slow_path` counter
records each saga whose prepares did not report its stamps (`unreported`)
and each read-back that leaves its own fast path (see
[Metrics](metrics.md)).

`P` is carried only to a shard of the copy whose clocks minted it, or to a
resized copy its mirror keeps on the same clock lineage. A terminal the
coordinator re-resolves to another copy, or redelivers to a resized copy
after the old one was purged, carries none, and carries no committed-values
backstop either.

A prepare without that evidence is applied as before, at a fresh dominating
stamp, with the migrated-row exception that lets a saga beat a pre-saga
value a split migrates in above the destination's clock. That covers:

- a prepare written by a silo that predates this change, which keeps a
  rolling upgrade safe;
- a CRDT-delta prepare, which folds into the key's current value at the
  terminal stamp rather than replacing it.

Before [#4522](https://github.com/NSTA1/Orleans.Lattice/issues/4522) the
resize mirror forwarded each write as the operation itself, so the resized
copy stamped it on its own clock, which does not order it against `P`.

### A later write the split imports is not dropped over the saga's value

A split destination drops a migration import - a write the source shadow-forwards
in, or the final drain of the moved slots - over a row the destination wrote itself.
Such a row is logically newer than any import, even one stamped higher on the
source's clock. A saga value the destination stored at a `P` carried from the
source is not such a row: `P` was minted on the source, so the value is on the
source's clock lineage, and it is stored migrated. A write acknowledged on the
source after the prepare is stamped above `P`, so its import replaces the saga's
value by last-writer-wins, and a stale import below `P` loses to it. Earlier the
destination dropped every import over the saga's value, so once the map moved the
key read the saga's older value and the acknowledged write was lost
([#4564](https://github.com/NSTA1/Orleans.Lattice/issues/4564)). A saga value at a
stamp minted on the destination, and any write the destination accepts itself,
still drop an import.

The provenance is durable: the write-ahead log records whether each stored value is
migrated - an import, a sibling hand-off, a prepare carrying a `P` from the
source, and the drain or backstop that stores it - and replay restores it, so a
destination that reactivates mid-split admits the same imports it would have.

### Sharded decision registry

A tree's decision registry can be split into
`LatticeOptions.TxRegistryShardCount` shards (default 1, which keeps the
unsharded layout), each a separate registry grain activation keyed
`_lattice_txshard_{n}_{treeId}` with its own persisted row, its own admission budget, and
its own decisions revision. The shard leads the key inside the reserved
`_lattice_` namespace, so no tree id - including one that itself contains
digits, underscores, or a `~s3` suffix - can collide with a shard key. Every
completed saga leaves a tombstone in its shard's row for
`TxDecisionRetention`, so a single row caps the saga rate a tree can
retain. Splitting the registry lifts that ceiling linearly with the shard
count without shortening retention or evicting any decision early.

The shard is chosen once, when the saga mints its transaction id at
admission, and the shard index is stamped into the id itself (a version-8
UUID). The id the admission check ran against is the one Prepare persists,
so the admission check, every participant registration, the decision, and
the cleanup that forgets it all land on the same shard. Every other caller
that holds the txid - a leaf resolving a pending intent, a shard root
registering as a participant, a split sweep, a point-in-time cursor
pinning the decisions it captured, a replication receiver - routes to that
shard from the id alone. For any one saga the owning shard is therefore still the
single linearization point described above. Routing reads the stamped index
directly and never consults the configured shard count, so silos with
different values still route every txid identically.

Reads that need the whole tree's decisions (multi-key reads, scans,
cursors, the snapshot a point-in-time cursor pins, backups and replication
snapshots) fan out to every shard up to the tree's **shard high-water
mark** and union the results. The mark is one durable value per tree, held
in a per-tree high-water record keyed by the tree id, and a shard raises it
to its own index plus one before its first write in each activation; a
failed raise fails that write. So no decision can be persisted on a shard
the tree-wide reads do not cover. The fan-out reads the mark alongside the
shards and widens and re-runs if it grew. The per-shard revisions are summed into
one tree-wide equality token, and a stable snapshot re-reads the revisions
after the fan-out and retries if any shard moved. A per-silo coalescer
shares one fan-out between the concurrent reads of a tree: a snapshot
caller joins the round already in flight, while a caller that needs a
revision at least as fresh as its own arrival waits for the next round
rather than joining one that started before it.

**Write failures.** A registry shard commits its mutations as one group
per state write, and a failed write fails every caller in the group, and
every caller queued behind it, with an internal registry-write fault that
names the registry key and the provider's fault type. Their mutations are
rolled back in memory and nothing the write carried is durable, so the
caller may retry. The raw provider exception is never propagated,
because a storage-specific exception type (an Azure Table ETag conflict,
say) need not be loadable on the calling silo. When the fault is an
optimistic-concurrency conflict, which means storage holds a row this
activation never read, the shard deactivates itself so that the
next call reloads the current row rather than failing forever against a
stale ETag. The same applies to the high-water grain. The saga
coordinator, the shard root's participant registration and the
replication receiver make up to four attempts at a failed registry
write, the first included, with a doubling backoff from 25 ms, before
surfacing it.

**Saga state-write conflicts.** The saga grain, the cross-tree coordinator
and the leaf-materialiser pin grain each persist their own state with the
provider's optimistic-concurrency check. A storage SDK can retry a write whose
first attempt actually landed, and the retry then reports a conflict against the
ETag the landed attempt produced. The activation's cached ETag is stale from that
point, so every later write would fail the same way. On such a conflict the grain
marks the activation conflicted, requests deactivation, and fails every further
call on it fast rather than writing again with the stale ETag. The next call
lands on a fresh activation, which reloads the row and resumes from the durable
phase, exactly as crash recovery does. Resuming is idempotent whether or not the
conflicted write landed: a persist failure never triggers compensation and the
decision registry entry is write-once, so a resumed saga never applies a batch
twice. A fresh coordinator that resumes from a durable Preparing phase may
re-decide, and its verdict need not match the one the conflicted activation held
in memory, because a participant that voted Failed on a transient fault can vote
Prepared on re-dispatch. That is safe because no verdict leaves an activation
before it is durable: while a decision write is outstanding the coordinator
reports the transaction as still in flight, a conflicted coordinator refuses to
answer decision reads (a participant's registry treats the failed read as
indeterminate and caches nothing), and no participant is finalized against an
unpersisted decision. A decision that did land is re-read and never flipped.
A terminal write (the saga's Completed or PreconditionFailed phase, or the
coordinator's Completed phase) that reports a conflict is confirmed in place by
re-reading the row; when it had landed, the terminal cleanup (keepalive removal,
the retention reminder, completion metrics and events, forgetting the decision)
runs once as normal. If the re-read also fails, the activation deactivates, and
the next call, or the keepalive reminder, that finds the durable terminal phase
re-arms retention, removes the keepalive and forgets the decision idempotently,
so the row is still cleared. Completion metrics and the completed event are not
re-emitted on that path, since a duplicate is worse than the rare loss.
`SetManyAtomicAsync` absorbs
the conflict by retrying on the fresh activation: the single-tree retry
envelope and the cross-tree write's re-attach by operation id each make up
to three attempts in all, 1 s and then 2 s apart. A conflict that outlives
that budget, or any other provider fault on a
saga state write, surfaces to the caller as a public, serializable
`LatticeStateWriteFailedException` that names the grain type, the grain key and
the provider's fault type, and says whether it was a conflict. The provider
exception itself never crosses the grain boundary, because its type need not be
loadable on the client. Faults of types the client can load, such as a
`TimeoutException`, propagate unchanged.

**Upgrade compatibility.** Transaction ids minted before sharding, or
while `TxRegistryShardCount` is `1`, are ordinary version-4 UUIDs and
route to the legacy registry keyed by the bare tree id. Tree-wide reads
always include that legacy registry, so a saga in flight across an
upgrade, or a leaf asking for the status of a txid recorded before it,
resolves exactly as before. The legacy row drains within one retention
window. Sharding is opt-in because a silo running an older version
resolves every txid against the legacy registry: raise the shard count
only once every silo, and every replication peer that applies this
cluster's sagas, runs a version that understands sharded ids. See
[Configuration](configuration.md#txregistryshardcount).

### Phase 4 - Complete

Whether the saga commits or aborts, it ends by persisting the completed
phase, unregistering the keepalive reminder, arming the retention
reminder (`atomic-write-retention`, default 48 h via
`LatticeOptions.AtomicWriteRetention`) for delayed state cleanup,
asking the registry to forget the decision - which moves it into its
tombstone retention window - and requesting deactivation. A failed saga
preserves its failure message, so a client that retries with the same
`operationId` receives the original failure via
`InvalidOperationException`.

The terminal write also **releases the staged batch payload** from the
persisted state. A completed saga is retained only so an idempotent
re-entry (or a reminder-driven reactivation) can re-derive its
lightweight outcome - its phase, any preserved failure message, the
key-set fingerprint, and the transaction id - none of which need the
value-bearing staged batch. The byte-bearing fields - the staged entries,
the captured pre-saga values, the saga-wide author delta, and the
per-entry delta and delete carries - are emptied in the same checkpoint
that marks the saga completed, so a completed saga's persisted row is
bounded to its outcome fields rather than pinning the full batch value
payload for the whole retention window. The small scalar and metadata
fields (the touched-shard set, the guard, the captured vector clock, and
any cross-tree participant list) carry no value bytes and are kept. The
release is crash-safe: if the terminal persist fails, the released fields
are restored verbatim so the same activation can retry and a reactivation
re-reads the intact pre-terminal record from disk.

Forgetting the decision does **not** evict the decision record immediately - it
stamps a tombstone in the saga's decision registry shard with a forgotten-at
timestamp and retains the committed/aborted verdict for
`LatticeOptions.TxDecisionRetention` (default 60 s). During this window
the registry's single-txid, multi-txid, and snapshot status reads continue to
surface the saga's outcome, so any process that races the saga's
terminal fan-out and installs a *new* pending bucket on the saga's txid
can still resolve the verdict and apply the terminal directly. The
primary race this guards is the retroactive shadow-forward sweep at
the start of an adaptive shard split: the split coordinator walks the
source shard's leaves when shadow writing begins, replays every
in-flight prepared mutation into the destination shard's pending-tx
buckets, and then runs a post-sweep cleanup pass that
resolves any saga whose terminal already completed via the retained
verdict. Without the retention window, a saga that completed
microseconds before the sweep installed its pending bucket on the
destination would leave an orphan bucket whose verdict the registry
had already forgotten. Tombstones expire and are physically purged by
the registry's next forget call, by an admission check that finds the
shard over its admission budget (see [Phase 1 - Prepare](#phase-1---prepare)),
or by a later commit or abort decision carrying a *conflicting* outcome
(a repeat of the same outcome is recognised as idempotent and leaves the
tombstone in place, so it can never resurrect a decision the tree already
retired).
A prepare forwarded shard to shard (a split's hot-path shadow-forward, an
online resize's mirror, or a split sweep's replay) can still be delivered
after its saga has completed, been forgotten and had its decision pruned: a
forward abandoned at `ShardForwardTimeout` keeps running. The registry then
holds no row for the saga and can only answer in flight, and a destination
leaf that no longer remembers the terminal would bucket a prepare that
nothing ever settles, which every later split or resize carries and which
pins the leaf's write-ahead log prefix. The saga's participant row tells the
two cases apart
([#4632](https://github.com/NSTA1/Orleans.Lattice/issues/4632)). The saga
holds the row in its tree's registry from before its first prepare dispatch
(the execute phase re-asserts it, and a registry fault fails the step) until
it forgets its decision, and a forwarded prepare's participant registration only joins
an existing row, never recreating it. So a destination leaf refuses a
forwarded prepare whose saga the registry reports undecided and holds no row
for, before it writes anything. A prepare applied by replication carries its
author cluster's origin and belongs to a saga this cluster never forgets, so
it is bucketed as before.
On a host with replication enabled, every tree's expired tombstone is
also held until the write-ahead log can no longer retain a prepare of its
saga ([#4508](https://github.com/NSTA1/Orleans.Lattice/issues/4508)) -
every tree, not only those replicated today, because a tree added to the
replicated set later still has its earlier prepares in its log. WAL
partitions trim independently, so a prepare can outlive its saga's
terminal in the log and be re-shipped to a peer that bootstraps from the
tree, and only a decision the registry still stores reaches that peer in
the snapshot export. After a forget, the registry samples every
partition's next sequence (at most once per half retention, up to 30 s)
and purges the tombstone once every partition's oldest retained entry is
at or past that sample. It fails closed: a failed read or a changed
partition layout keeps the tombstone. A replication shipper can also hold
every purge on the tree through a per-tree purge hold: while any hold is
outstanding no decision on the tree is purged. A shipper takes one before
it takes its peer off the log for a re-seed, and keeps it until the
replay that follows has passed its horizon, so a saga in flight at the
re-seed's export keeps its decision while the replay may still read it
([#4533](https://github.com/NSTA1/Orleans.Lattice/issues/4533)). The WAL
GC takes one too, for a shipper, before a `WalRetention` trim passes that
shipper's unshipped read position, and the shipper releases it once its
durable position covers the trim or its peer is re-seeded
([#4534](https://github.com/NSTA1/Orleans.Lattice/issues/4534)). A failed
read of the holds holds too. A tree's part of a cross-tree atomic write is
held longer still: until every peer of every participating tree has
acknowledged past that participant's part, because a receiver that imports
one participant settles the cross-tree barrier from the decision row
([#4684](https://github.com/NSTA1/Orleans.Lattice/issues/4684); see
[Cross-tree decision purge hold](../lattice.replication/replication-drivers.md#cross-tree-decision-purge-hold)). On such a host
`TxDecisionRetention = TimeSpan.Zero` still tombstones the decision
(masked at once) rather than dropping it.

**Capacity on a replication host.** A tombstone there lives for the longer
of `TxDecisionRetention` and the tree's WAL trim lag, and a held
tombstone stays masked from reads exactly as below but still counts
against `TxRegistryAdmissionBudgetBytes`. Where the WAL trims more slowly
than the retention, the sustained saga rate one registry shard admits
falls in proportion, and a tree whose log stops trimming (a lagging
consumer with no `WalRetention`, for example) eventually refuses new
sagas with `TxRegistryCapacity` until it trims again. Each cross-tree
sub-saga there also keeps its cross-tree membership (operation id,
participant trees, decision stamps and sequences; about 1.1 KiB of JSON,
weighted at 1,280 bytes) in its tree's registry for as long as its
tombstone, so one shard retains only about 530 cross-tree decisions: about
9 sustained cross-tree sagas/s at the default budget and retention. Raise
`TxRegistryShardCount` to restore headroom. A host without replication is
unaffected: it records no cross-tree membership, because only replication
reads one
([#5073](https://github.com/NSTA1/Orleans.Lattice/issues/5073)).
A tombstone held by a live point-in-time cursor pin is skipped by both
the purge and the read-side mask. Setting
`TxDecisionRetention = TimeSpan.Zero` restores the
pre-tombstone immediate-evict behaviour and reintroduces the orphan
risk - reserved for unit tests or environments that disable adaptive
splitting.

A prepared write that reaches a leaf after that leaf has already applied
the saga's terminal is refused rather than bucketed, and so is a forwarded
prepare (a split's shadow-forward or sweep replay) that arrives after its
saga has decided, even when the leaf has not applied the terminal or no
longer remembers it. A split's hot-path
shadow-forward sends each prepared key as its own call, so one can trail
the terminal by milliseconds. The terminal has already settled every key it
carried to that leaf (a commit's committed-values backstop wrote the value,
and an abort needs nothing), and a saga issues one terminal, so nothing would
ever drain the bucket. Left in place, it surfaced once the leaf no longer
remembered the terminal - after a reactivation, or after a split stranded
the key outside the leaf's span - as a stale value or as a key counted twice
by `CountAsync`. The refusal happens before the write-ahead-log append, so
the orphan cannot reappear on replay. A leaf whose current activation does
not know the terminal asks the registry instead: a forwarded prepare it does
not recognise is checked against the saga's decision and refused once the
saga has decided (a decision the retention window above has masked still
counts), while a registry fault buckets it as before, because refusing a
prepare the saga may still need would lose a write. The sweep
reads each saga's verdict under the logical tree, where the saga records it,
so the check also holds for a resized tree whose shards live under a
physical copy.

A leaf asks the registry under the logical tree too, for every read and when it
opens. The leaves of a tree that was resized, restored with a cutover or
remediated belong to a copy with an id of its own, and the registry of that id
knows no saga ([#7168](https://github.com/NSTA1/Orleans.Lattice/issues/7168)).
Up to v10.6.0 a leaf asked there. On such a tree a read by key then missed a
committed batch until its terminal reached the leaf, although a scan showed it.
During an upgrade that still holds for leaves on silos of v10.6.0. A leaf that
does not know its tree's name treats that as a registry that does not answer.

A leaf of v10.6.0 does not pass on what a batch deleted if a division has handed
the key over meanwhile ([#6990](https://github.com/NSTA1/Orleans.Lattice/issues/6990)).
The key's new leaf then waits for a value that never comes. It refuses reads of
the key, and `GetManyAsync` fails if the key is among its keys. After a minute it
logs a warning that names the leaf, the key and the batch. Write the key again to
end that. Deleting it again helps too, but only until the clean-up removes the
deleted key. Scans and counts give up by themselves after ten seconds.

If a leaf stops while a batch is open on it, and its shard then grows by more than 64
leaves to the right of it, a leaf of v10.6.0 cannot open any more: it hands the batch on
from leaf to leaf, and gives up after 64. Its keys then cannot be read or written, and
scans and counts of the tree fail. The data is still stored. A leaf of this version opens
([#7177](https://github.com/NSTA1/Orleans.Lattice/issues/7177)), so upgrading the silos
ends that.

A copy that a restore or a remediation made before v10 does not name its tree, so
its leaves still ask under their own id. Resize such a tree online once: the new
copy has the name.
Atomic writes sent to a copy by the copy's own id are not covered either. They are
on record under that id, which is not meant for callers.

### After the retention window: `Indeterminate`, not `InFlight`

Once a tombstone outlives `TxDecisionRetention`, the registry stops
*reporting* the verdict but the decision row itself is still stored
until a purge removes it. The registry's status reads (single-txid,
multi-txid, and snapshot) report that masked row as `Indeterminate` -
"a decision exists and I am no longer entitled to report it" - and
**not** as `InFlight`. The distinction is exact: a txid the registry
has genuinely never recorded still reports `InFlight`.

The two are kept apart because readers act on them differently.
`InFlight` is an affirmative claim that the saga did not commit, so
the read gate falls through to the pre-saga value. Making that claim
for a saga that may well have committed would serve superseded data
as current, with no error and no metric. `Indeterminate` instead
*hides* the prepared key: absence asserts nothing, is never wrong
about a value, and resolves correctly the moment the outcome becomes
determinable again. Every read path applies this one rule - point
reads, `GetManyAsync`, the key and entry scans, the counts, and the
leaf statistics behind the diagnostics and storage-usage reports - so a
key a point read hides is hidden from a multi-key read too (issue
#3665). The same reading is produced when a cross-tree
saga's coordinator cannot be dialled at all (see
[Cross-tree atomic writes](#cross-tree-multi-tree-atomic-writes)), and,
on a multi-key read, when a leaf has no tree id bound yet and so has no
registry to consult; a single-key read on such a leaf instead resolves
the saga as in flight and serves the pre-saga value.

The one exception is a leaf that has already applied the saga's
terminal. Its row already holds what the saga left there, so a
prepared bucket that survives beside it - an orphan a replayed
shadow-forward re-installed - can never change the key, and every read
path serves the row whatever the registry reports, `Indeterminate`
included. Hiding the key there would keep a committed, materialised
value unreadable for as long as the row stays masked, and nothing
guarantees the lazy purge that ends the mask ever runs on an idle
registry shard (issue #4428).

There is a second exception. If the registry answers `Indeterminate`, the
leaf also asks for the recorded decision. A recorded abort brings no value,
so the leaf treats the saga as aborted and serves the row. For any other
answer, or none, the key stays hidden
(issues [#7114](https://github.com/NSTA1/Orleans.Lattice/issues/7114) and
[#7118](https://github.com/NSTA1/Orleans.Lattice/issues/7118)).

A key that a shard split or a leaf split moved while a saga had it prepared
is guarded at its new place, even if it has no row there yet, until the
saga's outcome is known there. Once the saga has committed, a read, a scan or
a count that reaches the key there is refused until the value has arrived,
and the library asks again. So it returns the committed value a little later
(issue [#7117](https://github.com/NSTA1/Orleans.Lattice/issues/7117)).

The value normally arrives within milliseconds. If the saga's coordinator is
lost, its reminder resumes it only after about one to two minutes. So a leaf
that has refused reads for a second asks the leaf that holds the prepare to
carry the committed saga out, and the waiting reads then return
(issue [#7128](https://github.com/NSTA1/Orleans.Lattice/issues/7128)). That needs
the leaf with the prepare on a silo of this version. An older one does not know
the question, and the key waits for the coordinator.

A scan or a count waits for such values for ten seconds in all. If one does not
come by then, it answers without it and logs a warning. The key then shows its
value from before the saga, or is left out if it had none. All other keys are
right. This can happen while a cluster is being upgraded, because a leaf of an
older build does not pass on a delete whose key has moved. A read of the key
itself does not give up like that; it fails with `StaleShardRoutingException`.

The same holds for the typed writes that read the key first, such as
`GCounter(key).IncrementAsync` and `OrSet(key).RemoveAsync`. They build their
change on what they read. Without the saga's change, a second increment of the
same replica would carry the count of the first, and the join would keep only one
of them; a remove would not see the element. So they wait as well, normally for
milliseconds, and for a second or two if the saga's coordinator is lost. If the
change still does not come, such a write fails with
`StaleShardRoutingException` after about 25 seconds. It has changed nothing then
and can be repeated. A delta sent with `ApplyCrdtDeltaAsync` does not read first
and does not wait.

Up to v10.6.0 a leaf went on naming a key that a leaf split had taken from it, for
as long as it held the saga's value for it. A scan or a count that met such a key
left out the keys between it and the next leaves, or counted the key twice. During
an upgrade that can still happen, for the moment after a commit, at leaves on silos
of v10.6.0.

A saga that commits while a scan runs is another matter: later pages can show it
although earlier ones did not
(issue [#7120](https://github.com/NSTA1/Orleans.Lattice/issues/7120)).

Snapshots carry the masked row explicitly rather than dropping it, so
absence from a snapshot means only "no decision recorded". That
matters most for the cross-cluster bootstrap export built from that
snapshot - see
[Snapshot Bootstrap](../lattice.replication/snapshot-bootstrap.md).

The masked row remains readable to the callers that finish a prepare
rather than disclose an outcome to a reader, through a deliberately
narrow registry bypass: the leaf's activation-time self-terminalisation
sweep, a split's or a resize copy's prepared-bucket sweep, and a
snapshot capture. A capture resolves a still-pending bucket against the
decision the registry records, masked or not, because a capture is
permanent: hiding the key would leave it absent from every restore while
another key of the same committed batch, whose terminal already landed,
is held post-saga ([#4619](https://github.com/NSTA1/Orleans.Lattice/issues/4619)).
Read paths never read past the mask.

The `Indeterminate` status is additive by value, so a mixed-version
cluster stays wire-compatible: a node that predates the case takes the
same conservative branch it already took for `InFlight`.

### When the registry cannot be reached: `LatticeTransactionOutcomeUnavailableException`

`Indeterminate` is the registry *answering* that it no longer knows.
A registry that does not answer at all - the call times out, its silo
is unavailable, the message is rejected - is a different condition,
and a transient one. A read of a key under a prepared mutation then
throws `LatticeTransactionOutcomeUnavailableException` instead of the
raw transport exception. The rule, in one line:

- registry says unknown (`Indeterminate`): the key is **hidden**, unless the
  registry still has an abort on record;
- registry unreachable: **typed, retryable error**;
- never a guessed value - neither the prepared nor the pre-saga value
  is served on the strength of a registry that did not answer.

Mapping "unreachable" to hidden was rejected deliberately: it would
turn a network blip into a silent `Get` of `null` or `Exists` of
`false`, indistinguishable from the key really being absent.

The exception carries `TreeId`, the `Key` (single-key reads) or
`KeyCount` (multi-key reads), and the unresolved `TransactionIds`. It derives
from `TimeoutException`, so an existing `catch (TimeoutException)`
keeps working, and implements `ILatticeDomainFault`. It is raised on
the first transport failure with no retry inside the leaf - a grain
call has already spent up to its response timeout by then, so retry
policy belongs to the caller. Only a transport failure is translated:
a genuine registry fault propagates as itself, and cancellation is
never swallowed. A read of a key with no prepared mutation never
consults the registry, so it is unaffected.

A plain write or a delete asks too, but only if an open batch has prepared
a change of its key that it has to replace. If the registry does not answer,
it fails with the same exception, and the leaf that refuses it has stored
nothing of it. A `SetManyAsync` can have stored keys on other leaves by then,
as with any other failure, so repeat the whole call.

Multi-key reads (`GetManyAsync`, `CountAsync` and `CountPerShardAsync`)
resolve every key against one registry snapshot and then verify, after
the fan-out, that no saga committed while it ran. When the registry
cannot be reached for either step, the read cannot vouch for that single
view, so it **fails closed only when its result depends on the registry**:

- if no key the read reached carried a prepared mutation, no value
  depended on a saga decision and the result is returned;
- otherwise the attempt is retried under a fresh snapshot, within
  `LatticeOptions.MaxScanRetries`, then uses the bounded fallback below.
  A fallback that cannot certify its cut throws
  `LatticeTransactionOutcomeUnavailableException` rather than return a
  result that could be torn (some keys post-saga, some pre-saga).

When saga commits repeatedly invalidate the optimistic `GetManyAsync` attempts,
the read acquires a read-specific hold on the local decision gate across
the legacy registry and every registry shard in the durable high-water mark. It
reads under the gate's immutable D0 decisions, then validates the shard map and
releases every hold before accepting the result. A copied registry snapshot
alone is insufficient: committed prepares drain irreversibly into ordinary leaf
entries. The gate prevents new local decisions and delegated-verdict caching;
terminals and late-prepare settlement follow durable local decisions, so existing
committed sagas may drain without crossing D0.

The fallback has a 30-second deadline including acquisition and certification,
and never renews its 30-second per-registry leases. Prepares and ordinary writes
remain admitted; saga decisions are temporarily refused and retried by their
existing writer retry policy. Cleanup releases holds on success, failure and
cancellation; partial acquisition releases every attempted registry. If a caller
abandons a stalled grain call, cleanup follows its completion and the leases
lapse independently. A lost, expired or reactivated hold, an uncovered registry
shard, or a topology change fails closed rather than certifying a torn read.
Read holds do not overlap on a registry. Acquisition is sequential, legacy
first and then ascending shard number, including high-water widening; this
prevents readers from each holding a different half of the registries. After
release or expiry each registry leaves a one-second writer-open interval before
admitting another read hold. That interval references twice the writer retry
ceiling constant; a focused guard checks that it exceeds the actual maximum
backoff (currently 640 ms). Existing backup capture admission is unchanged.

The obstruction is tree-wide, not limited to the requested keys or transaction
ids: new local commit/abort decisions, delegation registration and delegated
verdict caching wait or defer. Ordinary writes, prepares, and draining a decision
already in D0 continue. With healthy RPC scheduling and storage, the normal added
writer delay is the remaining read acquisition/fan-out/certification time plus
one writer retry (at most 640 ms); a crashed reader's obstruction ends after its
nonrenewed 30-second lease, plus that retry. The open interval lets a writer that
arrived during a hold land before back-to-back readers can reacquire. It is not
a bound on unavailable storage, unrelated backup holds or replication deferral
scheduling.

Sustained saga commits alone no longer invalidate every attempt once the read
obtains its gate. Acquisition can still lose under reader contention; a read
that cannot acquire and certify within 30 seconds fails closed. Repeated lease
expiry, unavailable storage/transport, unbounded RPC latency, reactivation, and
continued topology/registry-coverage churn are not unconditional progress cases.
The counts retain their existing retry policy. An Information-level structured
log names the tree and optimistic attempt count whenever the fallback is entered.
A fallback read occupies a tree-router stateless-worker activation for up to
the 30-second gate lease, so the per-silo cap on those activations (256)
leaves less headroom under sustained
fallback traffic.

The streaming `KeysAsync` / `EntriesAsync` scans instead pin the one
snapshot they capture at scan start for every page, and are not re-run
under a fresh one. That is not enough for one view of a batch: its values
replace the old ones once it has committed, so a later page can show them
although the scan does not know the batch (see
[Scans beside an atomic batch](consistency.md#scans-beside-an-atomic-batch)). A streaming scan whose starting snapshot
cannot be fetched keeps going until a page reaches a prepared key, which then
throws at once. A `CountAsync` narrowed by an
access-gate key filter is computed by enumerating the keys, so it
behaves like these scans rather than like the multi-key reads above.
Previously each of these
failures was treated as "stable",
which let a registry blip certify exactly the torn read the check
exists to prevent.

## Crash-Recovery Timeline

| Crash point | State on reactivation | Recovery path |
|---|---|---|
| Before the prepare checkpoint persists | Not started - nothing persisted | Reminder tick unregisters itself and deactivates. Client's pending call returns a transport error; the client retries (the same caller-supplied `operationId` starts the saga afresh; the auto-generated overload mints a new one). |
| During execute, before the whole batch is staged | Execute phase, staging checkpoint not yet written | A re-issue of the same `operationId` resumes the saga forwards: it re-dispatches the whole unwritten remainder (re-staging a write already staged for the transaction is idempotent) and drives to completion. A keepalive-driven resume normally runs past the caller's decide-by deadline (the reminder first fires a minute after the saga started), so it instead records an abort, broadcasts the abort terminals, and completes (see [Batches whose caller was answered](#batches-whose-caller-was-answered)). |
| After the whole batch is staged, before completion persists | Execute phase, every entry staged | If the commit decision was already recorded, the resumed saga re-records it (a same-outcome repeat is a no-op), re-broadcasts the commit terminals (idempotent at the leaf), then completes. If it was not, a keepalive-driven resume rolls the saga back exactly as in the previous row. |
| During compensate | Compensate phase | Reminder tick re-drives the abort decision and the abort-terminal broadcast (both idempotent), then completes. |
| Parked as a cross-tree participant | Prepared (paused) | The keepalive tick is a deliberate no-op; the cross-tree coordinator's own reminder re-drives its finalize call, which records this tree's decision, broadcasts the terminals, and completes. |
| After completion persists | Completed (or precondition-failed) | Reminder tick re-runs the terminal cleanup idempotently - it unregisters itself, arms the retention reminder and, for a completed saga, forgets the registry decision - then deactivates. Completion metrics and the completed event are not re-emitted. |

## Performance Notes

- A saga's Orleans traffic scales with the shards it touches rather than
  with its size *N*: a guarded batch's prepare phase reads every key's
  pre-saga value with one batched read per touched shard (issued in
  parallel; an unguarded batch reads nothing), and the execute phase dispatches the whole unwritten remainder as one
  `SetManyAsync` fan-out whose per-leaf slices collapse into batched WAL
  dispatches. Around that sit the saga's own state writes, a handful of
  registry calls (an admission check before prepare, a best-effort bulk
  participant registration after prepare, the single decision write, a
  post-broadcast participant
  re-fetch that catches a shard a concurrent split added, and one cleanup
  call that tombstones the decision), a routing refresh, a split-forward
  probe per touched shard, and one terminal RPC per touched shard, whose
  terminal WAL records are then appended as one batched write per WAL
  partition. The prepares report each key's original prepare stamp in their
  own answers, so the saga makes no separate round to learn them; only when
  they cannot (a retried or re-routed dispatch, a resumed saga, or a silo
  that predates the report) does it read them back from each touched shard
  and every shard a split of them leads to. The broadcast's probe does not
  add to the saga's latency: it runs alongside the decision write, which it
  does not depend on. The probe, the read-back and the terminal interleave on the
  shard root with other sagas' and with writes, so sagas sharing a shard do
  not queue behind one another's; only a split, fold or resize transition on
  that shard excludes them. For large batches where atomicity is not required, prefer the
  parallel `SetManyAsync`.
- The saga's persisted state is stored under the Lattice storage provider
  (`LatticeOptions.StorageProviderName`, `"lattice"`) with the
  `atomic-write` state name. The saga grain deactivates on completion, so the
  storage row is typically read exactly once (on activation) and written
  three times on the happy path: the prepare checkpoint (which records a
  guarded batch's pre-saga snapshot and flips the phase to execute), the post-staging
  checkpoint, and the terminal completed write. A retried dispatch and a
  pivot to compensate each add one write, and the terminal broadcast adds
  one only when it has to grow the persisted touched-shard set (a routing
  change, a concurrent split, or a late participant). The final (completed)
  write also releases the staged batch payload, so a completed saga's
  persisted footprint is bounded to its lightweight outcome fields for the
  retention window rather than the full batch value payload - which matters
  most for high-cardinality bulk workloads that produce one saga per
  touched key.
- Reads pay for visibility in registry calls, never in locks. A direct
  single-key read that finds a pending key resolves it with one call to
  the saga's registry shard, and a leaf resolving several pending keys
  without an ambient snapshot batches them into one call per owning
  shard. Multi-key reads, scans and cursors instead capture one tree-wide
  registry snapshot at entry on every call, whether or not a saga is in
  flight, and stamp it onto an ambient context so every leaf in the read
  reuses it; a multi-key read or count also re-reads the registry
  revision after its fan-out to confirm the snapshot held. On an
  unsharded tree the snapshot is one registry call; once sagas are minted
  across shards it is one call per registry shard up to the tree's shard
  high-water mark plus the legacy registry. Either way it reads the mark
  alongside, and a silo's concurrent reads of a tree share one round (see
  [Sharded decision registry](#sharded-decision-registry)). The
  coordinator does not block, lock, or serialise reads - these registry
  calls are the entire visibility cost.
- Multi-page enumerations (streaming `ScanKeysAsync` /
  `ScanEntriesAsync` and point-in-time durable cursors opened with
  `pointInTime: true`) take the same tree-wide registry snapshot once and
  reuse it across every page, so the per-page registry cost is zero
  after the initial capture. This does not make them show a batch whole or
  not at all; see [Scans beside an atomic batch](consistency.md#scans-beside-an-atomic-batch).
  Point-in-time durable cursors additionally
  pin the captured decision set on the registry so a saga that
  completes mid-enumeration still has its verdict resolvable for the
  cursor's lifetime; see [Durable Cursors - Point-in-time cursors](durable-cursors.md#point-in-time-cursors).

## Shutdown back-pressure

A saga that is dispatched while the silo is shutting down (the host
has received SIGTERM and the WAL writer is draining) cannot reach the
storage layer - the writer-side drain refuses new appends with the
typed `LatticeShuttingDownException`. The saga coordinator detects
this regime (and the related Orleans grain-rejection shape that fires
when a leaf grain has been deactivated as part of the same shutdown)
and **fast-fails without consuming retry budget**: the next retry
would route through the same drained writer and fail identically, so
the saga skips the retry loop and the whole compensate pivot - it
records no abort, broadcasts no terminals, persists nothing, and
leaves its keepalive reminder registered - and surfaces the failure
to the caller as `LatticeShuttingDownException`.

Because nothing is persisted on this path the saga is not terminal,
so it records no outcome on the `orleans.lattice.atomic_write.completed`
counter: the operational signal is the `LatticeShuttingDownException`
at the caller's catch site. (The counter's `outcome=shutdown_refused`
arm is never produced, because the fast path never reaches the
terminal write that records an outcome.)

Caller contract: treat the `LatticeShuttingDownException` as back-
pressure. The entries the saga carried were never made visible - at
most they were staged as prepared writes that readers cannot see - and
the silo refused them because the host is going away rather than
because the storage layer rejected them. Long-lived clients should
either fail over to a peer silo (if the cluster is multi-node) or
surface the back-pressure to upstream callers (drop the request, queue
it to a side outbox, or rate-limit). Recovery does not start from
scratch: the saga's persisted state still sits in the execute phase
with its staging progress, so re-issuing the same `operationId`
re-attaches to that in-flight saga and resumes it rather than starting a
new one. Left alone, the saga is resumed by its keepalive reminder, which
rolls it back rather than committing it (see
[Batches whose caller was answered](#batches-whose-caller-was-answered)). See [API
Reference - Shutdown back-
pressure](api.md#shutdown-back-pressure---latticeshuttingdownexception)
for the cross-feature contract.

The saga captures the physical tree, shard-map version, touched shard set
and distinct WAL partitions for its entries together during prepare. Before
each batched dispatch it uses the per-partition WAL saturation signal to quiesce
only those captured WAL partitions; a saturated unrelated partition does
not stall the batch. The wait is capped at the smaller of a 30-second saga
ceiling and the tree's `LatticeOptions.WalAppendDispatchTimeout`, so the
saga's quiesce always wins over the writer-side admission deadline; it
returns early once the host starts stopping. When the partition-scoped
interface is available and the snapshot contains partitions, it is used
independently; no tree-wide signal is required. If the partition interface
or a usable partition snapshot is unavailable, a registered tree-wide
signal remains the fail-closed fallback. If neither usable signal is
registered, the optional quiesce remains skipped.
The signal is queried under the captured physical tree id, matching the WAL
writer's key. If the shard-map epoch changes before the commit decision,
the saga refreshes and persists its route snapshot, includes both the old
and new shard participants, and re-dispatches the prepared batch against the
new map. A physical-copy change uses the existing rebind path; repeated
routing changes fail before the commit decision rather than committing a
batch against a stale snapshot. If the budget elapses with a captured WAL
partition still `Saturated` - or the batched dispatch itself is refused as
saturated, by the writer-side admission gate or by the batch write's
[`SetManyFanOutBudget`](configuration.md#setmanyfanoutbudget) (finite, 30 s by
default) or, when one is configured,
[`SetManyEnvelopeBudget`](configuration.md#setmanyenvelopebudget), or failed by a transient
storage fault or deadline on a WAL append (`WalStorageFault`, issues #6863
and #6865, whose staged writes may or may not have landed), or refused by the
WAL shard before dispatch (`WalShardRefusal`, not written) - the saga takes a
saturation
fast-path that mirrors the shutdown one: it skips the retry and the
compensate pivot (either would re-enter the same throttled storage
account), keeps its persisted progress in the execute phase, and throws
`LatticeSaturatedException` with source
`LatticeSaturationSource.AtomicWriteSaga`, counted on
`orleans.lattice.saturation.refusals` with `source=atomic_write_saga`. An
inner refusal it wraps was already counted by its own seam (the
writer-side gate under `wal_admission`, the batch-write budgets under
`set_many_fan_out` and `set_many_envelope`, a storage fault under
`wal_storage_fault`, a pre-dispatch refusal under `wal_shard_refusal`), and a refusal because the quiesce
budget elapsed is counted twice under `atomic_write_saga`. Back off and
retry with the
same `operationId` once the signal returns to healthy; the saga continues
from its persisted progress, and re-staging a write it already staged is
idempotent. A saga nobody re-issues is rolled back by its keepalive
reminder (see [Batches whose caller was answered](#batches-whose-caller-was-answered)).

## Silo restarts

A silo restart is where the shutdown fast path above meets live readers.
The saga in flight on the departing silo is parked with its prepared
writes staged, and the leaves that held them reactivate elsewhere and
rebuild their pending saga state from the write-ahead log, so the parked
saga's prepares come back still undecided. They stay undecided until the
saga resumes, which may be long after the restart, and every later batch
over the same keys prepares beside them.

Atomic visibility does not wait for that resumption: it holds at every
instant, with any number of parked sagas.

- **A key covered by several sagas' prepares** resolves against the one
  saga whose outcome actually decides it, on every read path alike: a
  committed saga whose commit has not yet reached the leaf (the newest
  one, if several have committed) surfaces its value; a saga whose
  outcome is indeterminate hides the key, unless an abort is on record for
  it; in-flight and aborted sagas
  are invisible whatever their age; and a prepare a newer row has
  already superseded never decides, because its commit would not
  overwrite that row. A parked saga therefore never shadows a later
  batch that has committed, and a later in-flight batch never shadows an
  older one that has.
- **A key covered by one saga's prepare that a newer row supersedes**
  resolves to the row, whatever that saga's outcome. A restart can
  record a saga's commit and lose its commit on the way to one leaf (an
  online resize's copy, whose shard could not log it while its silo shut
  down), leaving that saga's older value pending there while every later
  batch commits beside it; the leaf serves the later batches, as its
  siblings do.
- **A leaf rebuilt by activation replay** drains each replayed commit
  with a stamp derived from the rows it writes and that saga's own
  prepares, never from a clock that has already absorbed a later saga's
  prepares. A batch that commits after the reactivation therefore lands
  on that leaf like on every other.

Neither depends on the parked saga's keepalive reminder firing: the
reminder resumes the saga, but readers are atomic before it does.

## Batches whose caller was answered

A caller can be answered with a failure while its saga is still working.
Its call times out; or the routing tier behind `ILattice` re-issues the
saga after a transient fault - a silo leaving the cluster, say - by which
time the caller has timed out and may already have written the same keys
again. A saga that then committed would make its batch visible after
those newer writes, so a later batch would read back at this one's older
values.

- **A saga commits only while its caller can still be waiting.** Every
  `SetManyAtomicAsync` and `SetManyAtomicWhereAsync` call carries a
  decide-by deadline: the silo's `SiloMessagingOptions.ResponseTimeout`,
  less a tenth of it (at least one second, at most half) for the time the
  request spent reaching the silo. The saga persists the deadline and
  checks it before it starts work and again immediately before its commit
  decision. A saga past the deadline that has not recorded its commit
  records an abort instead and rolls the batch back - its prepared writes
  were never visible - and fails with `InvalidOperationException`
  ("... failed and was rolled back"). A saga that already recorded its
  commit is unaffected: the decision made the batch visible, and the saga
  only finishes delivering it.
- **A late resume rolls back.** The keepalive reminder first fires a
  minute after the saga started, past any deadline, so a reminder-driven
  resume of a saga that never recorded its commit rolls it back. A caller
  that re-issues its `operationId` waits afresh: the re-issue carries its
  own deadline and resumes the saga forwards.
- **A terminal delivered again does not overwrite newer writes.** A
  committed saga's terminal can reach a leaf more than once - a saga
  resumed after its decision re-runs its broadcast. A repeat no longer
  re-applies the batch over a key written on that leaf after the
  terminal first landed there.

The deadline is derived from the silo's response timeout because the
caller's own is not observable. A client configured with a shorter
`ClientMessagingOptions.ResponseTimeout` than the silo's can still time out
before the deadline; configure the two alike.

## Caller-supplied idempotency keys

The default `SetManyAtomicAsync(entries)` overload generates a fresh
`Guid` per call as the saga's `operationId`. On a transport-level failure
(silo restart mid-call, client-side timeout, transient network error) the
client has no way to re-attach to the in-flight saga and must treat the
call as failed - the original saga may still commit server-side.

The `SetManyAtomicAsync(entries, operationId)` overload takes a stable
caller-supplied idempotency key, which maps directly to the saga grain
identity (`{treeId}/{operationId}`). Re-submitting the same
`operationId` re-attaches to the original saga:

- If it has already reached a terminal state, the second call returns
  immediately (or rethrows the original terminal failure) - the client
  observes the original outcome.
- If it is still in flight, the second call awaits the saga's terminal
  state.

The re-submission is checked on entry exactly like a first call (see
[Atomicity Guarantees](#atomicity-guarantees)), so a check that refuses it -
an enforcing cap the tree has reached since, for example - surfaces before
the call can re-attach.

This turns a transport-level failure into a recoverable client-side retry
- the caller simply calls again with the same `operationId`.

```csharp verify
string orderId = "42";
string customerId = "7";

// Stable per-business-operation idempotency key.
var operationId = $"order-{orderId}";
var entries = new List<KeyValuePair<string, byte[]>>
{
    new($"order:{orderId}:state",    Encoding.UTF8.GetBytes("paid")),
    new($"customer:{customerId}:last-order", Encoding.UTF8.GetBytes(orderId)),
};

// Safe to retry on timeout: the saga is bound to operationId, not to
// this RPC attempt.
await tree.SetManyAtomicAsync(entries, operationId, cancellationToken);
```

### Key-set stability

An `operationId` is bound to the exact **set of keys** submitted on its
first call. The saga persists a SHA-256 fingerprint of the sorted key
set during the prepare phase; a subsequent call reusing the same `operationId`
with a different key set (added, removed, or renamed keys) throws
`LatticeIdempotencyKeyMismatchException` (a subclass of
`InvalidOperationException`). Reordering keys or changing their values
is allowed - the fingerprint hashes the sorted key list only, so the
same logical retry with a slightly-different serialized payload is
accepted as idempotent.

### Validation

- `operationId` must be non-null, non-empty, and non-whitespace.
- `operationId` must not contain `'/'` - reserved as the grain-key
  separator between tree ID and operation ID.

Both constraints throw `ArgumentException` at submission time.

### Retention window

Completed saga state is retained for
`LatticeOptions.AtomicWriteRetention` (default 48 hours) so delayed
retries within the window still observe the original outcome. Only the
lightweight outcome fields are retained; the staged batch payload is
released on the terminal checkpoint (see [Phase 4 - Complete](#phase-4---complete)),
so the retained footprint per completed saga is bounded to its outcome and
does not scale with the batch's value size. After
the window, the saga grain's state is cleared and its activation
deactivates - the same `operationId` then becomes eligible for a fresh
saga. Set the option to `Timeout.InfiniteTimeSpan` to disable
retention cleanup (completed saga state then lives forever, at the
cost of unbounded growth in the number of retained outcome rows).

## Ambient context capture-once

A caller that wraps `SetManyAtomicAsync` in
`LatticeVectorClockContext.With(...)` has the ambient frontier captured
**once**, on the saga's first prepare, and re-established before every
dispatch the saga issues, so every prepared write in the batch carries the
**identical** `VectorClock` - closing per-key drift a remote replication
consumer would otherwise see as a partial-set state where the writer's
frontier said all N keys should be visible together.

The captured frontier is durable: a silo crash mid-saga resumes from
persisted state and re-stamps the persisted frontier on the resumed
dispatch, so observers see the same VC across the original emits and the
post-recovery emits. The origin-cluster stamp is not captured the same
way: a `LatticeOriginContext.With(...)` scope around the call rides only
the originating request, so it reaches the writes the first attempt
dispatches but is absent from a reminder-driven resume.

```csharp verify
var vc = new Orleans.Lattice.VersionVector();
vc.Tick("origin-peer");

using (LatticeVectorClockContext.With(vc))
{
    await tree.SetManyAtomicAsync(new List<KeyValuePair<string, byte[]>>
    {
        new("k1", Encoding.UTF8.GetBytes("v1")),
        new("k2", Encoding.UTF8.GetBytes("v2")),
        new("k3", Encoding.UTF8.GetBytes("v3")),
    });
}
// Every per-key mutation observed downstream carries the identical
// VectorClock, regardless of how the saga's writes were interleaved.
```

## Atomic-batch metadata on emitted mutations

In addition to the saga-wide `VectorClock`, every per-key
`LatticeMutation` the saga emits also carries `AtomicBatchSize` (the total
entry count of the enclosing transaction) and `AtomicBatchIndex` (the
zero-based position of the key within the batch). The size is captured
once, on the first prepare, from the submitted entry count and persisted
with the saga; the saga then re-stamps it onto the ambient
`LatticeAtomicBatchContext` around its batched dispatch, together with a
key-to-index map, so every staged write carries its batch-global index no
matter which shard or leaf it routes to. Single-key writes outside a saga
emit `0` / `0` (the "not-in-a-saga" sentinel).

These two slots are **metadata about the saga's shape** - they let a
downstream observer (a change-feed consumer, a mutation-observer
pipeline, an audit log) recognise that several mutations belong to the
same enclosing batch and reason about batch-level invariants without
coordinating with the producer. They are *not* the atomicity primitive:
tree-wide atomic visibility is delivered by the per-tree transaction
registry plus the per-leaf pending-tx mechanism described above. They are
consumed, though: a replication receiver lets a prepared write with a
non-zero batch size bypass its snapshot-floor dedup (the pending-bucket
merge and the terminal mark deduplicate it instead) and its
causal-dependency park (which could otherwise deadlock sibling prepares
behind one another), and rejects a range delete that carries batch
metadata; the replication anti-entropy leaf re-replay ships an atomic
batch as one whole unit; and the materialised-view maintainer flushes a
staged batch only once its prepares satisfy the declared size. See
[Consistency: Atomic visibility](consistency.md#atomic-visibility).

## Cross-cluster atomic visibility

**Cross-cluster atomic visibility ships universally** through the
same per-tree transaction-registry linearization point used locally.
Prepared writes ride the standard per-key WAL and replication transport
carrying an additive `IsPrepared` slot and the saga's
`TransactionId`; every per-shard `TxCommit` / `TxAbort` terminal mark
ships as a single record exempt from the producer-side per-key
filter. On the receiver, prepared records install each entry into the
destination leaf's per-tx pending bucket. Terminal records gate the
per-tree linearization flip
on a per-source-shard arrival tally before fanning the terminal out
to the receiver's leaves.

### Multi-shard receiver gate

A saga that touched **N** source shards emits **N** independent
`TxCommit` (or `TxAbort`) WAL records, one per source shard. Each one
ships through the change feed under its own backpressure / batching
cadence, so the receiver can observe them in any order and arbitrarily
spaced in wall-clock time. The receiver must therefore hold back the
per-tree visibility flip until it has seen every per-source-shard
terminal; otherwise a remote reader concurrent with replication can
observe post-saga values on the drained-shard keys and pre-saga
values on the still-pending-shard keys - a partial-batch visibility
split the atomicity contract makes impossible.

The producer stamps the saga's authoritative touched-shard count on
each terminal record via the additive
`LatticeMutation.AtomicShardCount` slot. The saga publishes the count
through an ambient scope around each per-shard terminal mark, and the
shard root reads it at the moment the terminal mutation is assembled - so a producer-side mid-saga shadow-forward
split that grows the touched-shard set between successive per-shard
terminals stamps the post-growth count on the later terminals and the
receiver adopts the larger value (`max(seen, incoming)`) without ever
under-counting.

On the receiver, the tree's transaction registry records each terminal
arrival, deduplicated per (transaction, source shard), in a persistent
per-transaction set of source-shard indices, and tracks each
transaction's expected total alongside it. The expected total only ever
grows: each arrival raises it to the larger of the recorded and the
incoming count. Each arrival returns a verdict carrying:

| Part of the verdict | Meaning |
|---|---|
| Final | `true` once the distinct source-shard arrivals for the transaction reach the expected total - or at once, with no tally kept, when the record carries no count (a legacy producer). |
| Outcome | The commit-or-abort outcome of the arrival being recorded; every per-source-shard terminal of a saga carries the same outcome. An arrival whose outcome conflicts with a decision the registry has already recorded is rejected with `InvalidOperationException` rather than absorbed. |
| Observed source shards | The sorted set of source-shard indices seen, returned only on the final arrival (a legacy arrival returns just its own index); empty otherwise, so the non-final path allocates no array. |

The receiver's terminal-apply path consults the tally first. A
non-final tally leaves the per-tree linearization mark unset and the
receiver leaves' pending buckets undrained - readers dialling back
through the transaction registry observe `InFlight` for the
whole saga and fall through to the pre-saga value. Only on the final
arrival does the receiver (for a cross-tree write, only once the
[receiver barrier](#cross-cluster-cross-tree-visibility-receiver-barrier)
has also decided):

1. Mark the registry's decision (committed or aborted) - the single
   per-tree visibility flip.
2. Resolve the transitive split-forward closure of every observed
   source-shard and dispatch the
   per-shard terminal mark to each destination in a single parallel
   hop, under the saga's source HLC and origin-cluster id.

The gate handles producer/receiver shard-count divergence naturally
because the tally key is the **producer**-stamped source-side shard
index, not the receiver's shard layout. A receiver whose adaptive
splits or operator resize have produced a different shard count than
the source still observes exactly `atomicShardCount` distinct source
terminals (one per source shard the saga touched).

The tally is forward- and backward-compatible across mixed-version
deployments. A legacy persisted registry row that predates the tally
decodes its arrival and expected-total maps as empty (the correct "no
terminals tallied yet" default). A receiver consuming records from a
legacy producer that never stamps `AtomicShardCount` sees a count of
`0` on every arrival, which the gate treats as "no expected-total
information" and falls back to first-terminal-wins semantics -
equivalent to the pre-gate behaviour. The registry's cleanup call for a
finished saga clears both maps when it tombstones the decision entry,
so the persisted footprint stays bounded by the in-flight +
recently-completed saga set.

### Prepared writes never enter the receiver's batched merge path

The receiver's batched apply path classifies inbound `WalRecord`
entries into a fast-path batched last-writer-wins merge and a
per-entry fallback. The classifier explicitly excludes any entry with
`IsPrepared == true`: prepared `Set` / `Delete` records are forced
onto the per-entry path, where they are staged into the destination
leaf's per-transaction pending bucket rather than merged into its
visible entries. Unprepared writes continue to consume the batched
merge path. Without this exclusion, prepared writes would commit
directly into the receiver leaf's visible entries and the saga's
terminal mark would find no matching pending entries to flip - so the
cross-cluster reader would observe the
prepared write as visible *before* the registry gate ever flipped,
purely as a function of whether the inbound run happened to be
batched (steady-state load) or single-entry (cold start). The
exclusion makes the strict-isolation invariant independent of the
receiver's batching cadence.

### Read cache: cursor-based delivery, not HLC-based

A cross-cluster apply on the receiver preserves the **source**
cluster's HLC verbatim on every committed entry - the destination
leaf does not bump the source HLC into its local clock, because LWW
convergence across clusters with skewed wall clocks requires the
authoring cluster's HLC to remain the comparator. Whenever the
source HLC is below the destination leaf's already-published
version-vector entry for its own replica, an HLC-based delta filter on the read cache
silently drops the entry from the per-key delta and continues
serving the stale local value indefinitely.

To decouple cache delivery from LWW HLC ordering,
a leaf lookup cache's refresh pulls from the primary leaf through an
internal delivery-cursor delta call rather than the legacy HLC-keyed
delta. The cursor is an
activation-scoped `(Epoch, Sequence)` pair: `Sequence` is bumped
once per entry stored or removed on the leaf - regardless of the
write's LWW HLC - so the cache pulls every write strictly newer than
its last delivered sequence even when the underlying HLC has rewound.
`Epoch` is bumped on every leaf activation, so a cache holding a
stale cursor across a leaf re-activation falls back to a full-
snapshot delivery on its next refresh. The cursor is intentionally
non-persistent: the WAL replay path remains the sole projection
source-of-truth, and the cursor adds zero per-write durable I/O. The
cache also delegates reads back to the primary leaf for any cached
row carrying `IsMigrated = true`, so the leaf-side shadow guard
protecting an in-flight cross-shard migration is never bypassed by
the cache fast path.

## Cross-tree (multi-tree) atomic writes

`SetManyAtomicAsync` is bound to a single tree. To commit a batch through
the cross-tree coordinator - typically because it spans distinct `ILattice`
trees all-or-nothing - use the `IGrainFactory.SetManyAtomicAsync` extension
(or the `BeginAtomicWrite` fluent builder). The cross-tree primitive extends the
same atomic-visibility guarantee the single-tree saga gives *within* a
tree to a set of trees: either every targeted key across every
participating tree becomes visible, or none of them do - observed
atomically by readers on the local cluster and on every cluster the
trees replicate to.

### Public surface

| Member | Purpose |
|---|---|
| `IGrainFactory.SetManyAtomicAsync(IReadOnlyList<LatticeTreeBatch>, operationId, ct)` | Commit per-tree slices atomically; returns a `CrossTreeAtomicWriteOutcome`. |
| `IGrainFactory.BeginAtomicWrite(operationId)` | Open a `LatticeAtomicWriteBuilder` for fluent, per-tree staging. |
| `LatticeAtomicWriteBuilder.ForTree(treeId)` | Select (creating if needed) the tree that subsequent staging calls target; re-selecting a tree continues its slice. |
| `LatticeAtomicWriteBuilder.Set(key, value)` / `Set<T>(key, value[, serializer])` | Stage a raw, or serialized (System.Text.Json by default), value write under the current tree. |
| `LatticeAtomicWriteBuilder.SetWhere<T>(key, value, predicate[, serializer])` | Stage a value write under the current tree's guard predicate, evaluated once server-side against the pre-saga value of every key in that tree's slice; a tree carries at most one predicate. |
| `LatticeAtomicWriteBuilder.Set(LatticeStagedCrdtWrite)` / `SetMany(IEnumerable<LatticeStagedCrdtWrite>)` | Couple one or more staged CRDT mutations into the write (see [Coupling a CRDT mutation into an atomic write](#coupling-a-crdt-mutation-into-an-atomic-write)). |
| `LatticeAtomicWriteBuilder.Delete(key)` | Stage a retraction (tombstone) for `key` under the current `ForTree(...)`; rides the saga and flips jointly with sibling `Set` calls. |
| `LatticeAtomicWriteBuilder.CommitAsync(ct)` | Commit every staged slice through `IGrainFactory.SetManyAtomicAsync`; returns a `CrossTreeAtomicWriteOutcome`. |
| `LatticeTreeBatch(TreeId, Entries, Predicate = null, EntryDeltas = null, EntryDeletes = null)` | One tree's slice: tree id, key/value entries, optional server-side guard predicate, optional per-entry CRDT deltas, and an optional parallel per-entry is-delete channel (a `true` slot tombstones its key). |
| `CrossTreeAtomicWriteOutcome` | `Committed` (all trees committed) or `PreconditionFailed` (a guard failed; nothing committed anywhere). |

A stable `operationId` is **required** (there is no auto-generated
overload): a cross-tree saga touches multiple registries, so a stable
idempotency key is mandatory for safe retry. The `operationId` must not
contain `/` (reserved as the grain-key separator). Tree ids in the batch
must be distinct and non-empty, and each tree's slice must not repeat a
key - staging a `Set` and a `Delete` for the same key counts as a repeat.
A batch that breaks either rule throws `ArgumentException` before any
write is staged or any saga state is persisted, so the `operationId`
stays free for a corrected retry. Each participating tree's write bounds
are applied up front as well, against that tree's own options, before
anything is staged or persisted: a key longer than its tree's
[`MaxKeyLength`](configuration.md#maxkeylength) - a delete key included -
or an upsert value larger than its
[`MaxValueSizeBytes`](configuration.md#maxvaluesizebytes) fails with
`ArgumentException`, and a tree whose slice carries an upsert while that
tree is at an enforcing [`MaxLiveKeys`](configuration.md#maxlivekeys) or
[`MaxEstimatedBytes`](configuration.md#maxestimatedbytes) cap fails the
whole write with `LatticeQuotaExceededException`. The caps are a
best-effort check against the tree's cached footprint that lets the write
through when the footprint cannot be read, and a slice that only deletes
skips them. The checks run on a fresh submission only: a re-submission
that re-attaches to a cross-tree write already under way is not checked
again.

The cross-tree coordinator also runs any registered write interceptor
(schema enforcement and schema versioning) before the saga is dispatched.
It applies the interceptor to each tree's plain whole-value upserts with
`atomic: true`, so a rejected or dead-lettered value aborts the whole
cross-tree commit before any participating tree is mutated, and an
accepted transformed value is substituted into that tree's slice. Tombstone
deletes and staged CRDT-delta entries do not carry a whole value for this
pass, so they are not schema-checked by the coordinator.

### Usage

```csharp verify
// Fluent builder: atomically move an order between two trees, only if
// the source order's total still clears a threshold.
var outcome = await grainFactory
    .BeginAtomicWrite("xfer:txn-1001")
    .ForTree("orders-east")
        .SetWhere("order:42", new Order("42", 0m), o => o.Total >= 100m)
    .ForTree("orders-west")
        .Set("order:42", new Order("42", 250m))
    .CommitAsync(cancellationToken);

if (outcome == CrossTreeAtomicWriteOutcome.PreconditionFailed)
{
    // The guard failed; nothing was committed on either tree.
}
```

```csharp verify
// Mixed set + delete across trees: move a row from one tree's key to
// another's, retracting the old key inside the same cross-tree saga.
await grainFactory
    .BeginAtomicWrite("rekey:order-42")
    .ForTree("orders-east")
        .Delete("order:42")
    .ForTree("orders-west")
        .Set("order:42", new Order("42", 250m))
    .CommitAsync(cancellationToken);
```

```csharp verify
// Explicit batch list form.
var batches = new List<LatticeTreeBatch>
{
    new("orders", new List<KeyValuePair<string, byte[]>>
    {
        new("order:42/status", Encoding.UTF8.GetBytes("shipped")),
    }),
    new("inventory", new List<KeyValuePair<string, byte[]>>
    {
        new("sku:99/reserved", Encoding.UTF8.GetBytes("0")),
    }),
};

CrossTreeAtomicWriteOutcome result =
    await grainFactory.SetManyAtomicAsync(batches, "fulfil:order-42", cancellationToken);
```

### Coupling a CRDT mutation into an atomic write

A staged CRDT write lets a typed CRDT mutation ride a cross-tree atomic
write so it commits all-or-nothing alongside sibling last-writer-wins
(LWW) writes on other trees.

The `GCounter`, `GSet`, `PnCounter`, `OrSet`, `OrFlag`, `RwFlag`,
`MvRegister`, `Rga`, and `VersionVector` accessors expose a `Stage*`
counterpart for each of their live mutators other than `MergeAsync` (for
example `StageIncrementAsync`, `StageAddAsync`, `StageTickAsync`); the
`OrMap`, `RwSet`, `MaxRegister`, and `MinRegister` accessors expose none.
A `Stage*` call:

1. reads the key's current snapshot once,
2. mints the typed CRDT delta **once** (the same dot-minting logic the
   live mutator uses),
3. folds the delta into the snapshot to produce the merged state, and
4. returns a `LatticeStagedCrdtWrite` carrying the key, the serialized
   merged state (the **value**), and the serialized typed delta.

It performs **no** durable write - the saga owns the commit. Hand the
token to the builder's `Set(LatticeStagedCrdtWrite)` overload under the
`ForTree(...)` of the tree the accessor was obtained from. If that tree is
configured with a merge mode, it must match the accessor's primitive. A tree
without one takes the change by the kind the token carries (`Mode`).

If one batch changes such a key and another batch deletes it, the one that was
prepared first comes first, whichever of the two is confirmed first. So a change
that was prepared before the delete is deleted with the key. A change that starts
after the deleting batch was confirmed counts. If somebody else writes a plain value to
the key while both batches are open, that value stays and the first batch's change goes.
In a replicated tree the change can stay on it.

```csharp verify
// Stage a PnCounter increment from the tree's accessor. Staging
// mints the typed delta once and folds it into a merged snapshot; it does
// not write durably - the saga owns the commit.
var metrics = grainFactory.GetGrain<ILattice>("metrics");
LatticeStagedCrdtWrite staged =
    await metrics.PnCounter("orders:placed")
                 .StageIncrementAsync("replica-east", 1, cancellationToken);

// Couple the staged CRDT mutation with a sibling LWW Set on another tree.
// Either both land or neither does.
var outcome = await grainFactory
    .BeginAtomicWrite("place-order:1001")
    .ForTree("metrics").Set(staged)
    .ForTree("orders").Set("order:1001", new Order("1001", 250m))
    .CommitAsync(cancellationToken);

if (outcome == CrossTreeAtomicWriteOutcome.Committed)
{
    // The merged counter value is readable locally right away.
}
```

**Convergence and consistency contract.** The merged value is computed from
a stage-time snapshot. The commit does not store it: it adds the staged delta
to what the key holds by then, so changes that came in between stay. This
holds on every cluster, and also in a tree that is configured with no merge
mode, since the token says what kind of value it changes. If such a key holds
a plain value or one of another kind by the time of the commit, the merged
value counts as a plain value too, and the newer of the two stays.

A silo of v10.6.0 does not know the kind a token names. In a tree without a
merge mode it stores the merged value last-writer-wins, as it always has, and
a change that came between staging and commit can be lost. This lasts until
the last silo is upgraded, and until each region is.

If the key was deleted between staging and commit, the leaf writes one more
record to its log at the commit, with the whole value that the key then holds.
It needs that to open again with the right amount. The record stays inside
the cluster: views, incremental backups, the entry history, the change feed
and other regions do not get it. While silos of v10.6.0 are still in the
cluster, one of them can show it in the history of an entry.

Two concurrent staged CRDT writes to the **same key** - whether in the
same cluster or on different clusters - converge by the **per-replica
typed-delta union**, identical to the live (non-atomic) accessor path.
The cross-tree atomic write ships the staged typed delta and merge mode
alongside the merged-state value on the two-phase prepared / terminal
replication path, and the receiver **folds the typed delta into its
current visible state** (the primitive's `MergeDelta`) on the saga's
terminal commit rather than installing the prepared value
last-writer-wins. So a counter written `+5` on one cluster and `+3` on
another converges to `8` on **both** clusters, exactly as the live
`IncrementAsync` accessor would. The same holds for the internal
tag-index flag-membership rows, which use the same per-entry carry: an
active-active membership add on each cluster converges to the union
through the atomic (prepared) path, not only the eventual accessor path.

A key whose committed value reaches a leaf as a cross-migration backstop
(a leaf split moved the key away between the prepare and the terminal, or
the saga's coordinator re-delivers committed values to a leaf that holds no
prepared bucket for it) brings the staged delta along. The leaf folds it as
well and stores the result at a stamp above the row, durably. It does so once
for each batch: if it has settled the batch before, from its log or ahead of a
delete, it ignores the change, so what was deleted since stays deleted (issue
[#7141](https://github.com/NSTA1/Orleans.Lattice/issues/7141)). A coordinator
of v10.6.0 sends the merged state without the delta. On a tree whose merge
mode resolves to a CRDT, the leaf then **joins** that state into the key's
current state. This keeps what was written since the change was staged (issue
[#4611](https://github.com/NSTA1/Orleans.Lattice/issues/4611)), but it can
bring back what was deleted in that time.

Value-only sagas - a plain `Set(key, bytes)` slice with no staged CRDT
delta - stay on the last-writer-wins prepared path unchanged: the highest
HLC wins, because there is no typed delta to fold.

**Compensation.** An aborting saga drops the staged value **and** the
staged delta on every cluster (the prepare-phase write never became
visible), so there is no byte-inverse compensation: abort means the
mutation never happened.

### How it works - two-level saga

A single **coordinator grain** keyed by `operationId` is the global
decision authority. The flow is:

1. **Prepare-and-pause.** Each participating tree runs the existing
   single-tree saga in a new prepare-and-pause mode: it stages the
   prepared writes into the per-leaf pending-tx buckets, registers a
   *delegation* mapping its local txid to the coordinator, then pauses
   without broadcasting any terminal. Each tree votes prepared,
   precondition-failed (its guard missed), or failed. A failed vote
   normally means its staging failed and it aborted itself, but a tree
   whose batched dispatch is refused for saturation or shutdown, or whose
   saga state write fails with a fault other than a conflict, also votes
   failed and keeps its prepared writes staged rather than aborting. A
   tree that throws instead of voting - a transient routing or storage
   fault before its writes are staged, an admission refusal, a
   state-write conflict, or a retryable failure of the park step itself,
   with its prepared writes still staged - casts no vote: the coordinator stays in its preparing
   phase and the call surfaces the fault. The coordinator's keepalive
   reminder, or a re-submission under the same `operationId`, then
   re-dispatches prepare to every tree, and a tree that already staged
   its writes re-parks and votes prepared.
2. **Single global decision.** Once every tree has voted, the
   coordinator writes **one** decision - commit only if every tree voted
   prepared, otherwise abort - to its own persistent state. This single
   write is the cross-tree linearization point.
3. **Finalize.** The coordinator fans out a finalize call to every
   tree whose saga voted prepared (a tree whose guard missed, or whose
   staging failed and it aborted itself, has already terminated; a tree
   that voted failed with its writes still staged is not finalized
   either), which marks its
   per-tree registry and broadcasts the per-shard terminals exactly as
   the single-tree saga does.

Between prepare and the coordinator's decision, every participating
tree's registry *delegates* the status of its prepared txid to the
coordinator. A reader dialling a per-tree registry (a single-txid,
multi-txid, or snapshot status read) for a
delegated txid resolves it against the coordinator and caches the
terminal verdict locally. Before the coordinator decides, every
delegated read returns `InFlight`, so the prepared keys are invisible
(indistinguishable from pre-saga); after it decides, every tree returns
the **same** global verdict. The global visibility flip is therefore the
coordinator's single decision write, applied uniformly across all trees.

If the dial to the coordinator itself fails, the per-tree registry
answers `Indeterminate` rather than `InFlight`: it has no evidence
about the verdict, so it declines to answer instead of asserting
"not committed". The prepared keys are then *hidden* rather than
resolved to their pre-saga values, and resolve normally as soon as the
coordinator is reachable again. See
[After the retention window](#after-the-retention-window-indeterminate-not-inflight).

### Cross-cluster cross-tree visibility (receiver barrier)

The authoring-cluster flip above is a *single* write, but each
participating tree's terminals replicate to remote clusters on their
**own** per-tree WAL feed. A receiver can therefore apply tree A's
terminal long before tree B's terminal arrives. Without a receiver-side
barrier a remote reader could observe tree A committed while tree B is
still pre-saga - a partial cross-tree view the authoring cluster never
exposes.

The receiver closes this gap with an internal **receiver coordinator
grain**, distinct from the
authoring-side coordinator and keyed by the compound
`(originClusterId, operationId)`. Each tree's cross-tree terminal carries
the operation id and the participant tree-set (`WalRecord`'s
`CrossTreeOperationId` / `CrossTreeParticipants`). When a tree's per-shard
gate completes on the receiver, instead of flipping that tree's registry
immediately the receiver:

1. durably registers the tree's local txid as **delegated to the receiver
   coordinator** in the per-tree registry, then
2. notifies the receiver coordinator that this tree's terminal has
   arrived (with its commit/abort vote).

The receiver coordinator holds a frozen **wait set** of the trees it must
hear from and decides only once a terminal has arrived for every tree in
the set; the global verdict is `Committed` iff every arrived terminal
voted commit. Before the coordinator decides, a delegated read on any
participating tree's registry dials the receiver coordinator and resolves
`InFlight` - so every tree stays invisible (an unreachable receiver
coordinator resolves `Indeterminate`, which also keeps the keys hidden).
After it decides, every tree
resolves the same verdict and the receiver flips them **together**,
mirroring the authoring cluster's single-write flip. The coordinator only
ever *returns* the decision (it never calls back into a tree grain), so
the calling tree router performs the per-tree finalizes - itself inline
and siblings via their apply grains - without any circular wait.

**Partial replication is valid.** The wait set is scoped to the trees
actually replicated on the receiver: it is the intersection of the
batch's participant set with the receiver's configured replicated trees
(`LatticeReplicationOptions.ReplicatedTrees`). The tree that received the
terminal is always in the set. A participating tree that is **not**
replicated on this receiver is simply excluded, so a cross-tree batch
spanning a mix of replicated and non-replicated trees completes its
barrier on the present subset rather than blocking forever on a tree that
will never arrive. The set is fixed when the first terminal freezes it: a
later terminal computed under a changed replication configuration does not
change it, and a tree whose terminal arrives after it became replicated
joins it (issue #4692). A participant that stops being replicated here
before its terminal arrives is removed from an undecided barrier, which then
decides on the trees that remain - or, when none remain, clears to unopened
rather than deciding over no arrivals (issue #4741). The receiver thus preserves cross-tree atomic
visibility across exactly the trees it hosts, whatever subset of the
batch that is.

### Guarantees and non-guarantees

- **All-or-nothing commit across trees.** On a `Committed` outcome every
  key on every participating tree holds its target value; on
  `PreconditionFailed` nothing is committed on any tree. A mid-flight
  write failure compensates every tree and throws
  `InvalidOperationException`.
- **Refused while a cross-tree-consistent backup set is captured.** A
  cross-tree-consistent backup set fences the saga decision registry of
  every member tree while it captures (see
  [Backup architecture](../lattice.backup/architecture.md#backup-set-and-the-cross-tree-fence)).
  A cross-tree write that tries to start on a fenced tree is refused, not
  retried or queued: it is compensated on every tree and throws
  `InvalidOperationException`, and the caller retries it once the capture
  completes. This applies to every tree of the write that had not yet
  registered when the fence went up; a write that had already registered on
  every tree finishes normally, and the capture waits for it. Single-tree writes and atomic batches are never
  refused by a capture: a batch whose commit or abort decision falls
  inside any snapshot capture of its tree waits for the capture to
  release the tree's saga decision gate (issue #4485).
- **Crash recovery.** The coordinator grain drives the saga to a
  terminal state via a keepalive reminder if its silo crashes mid-flight,
  exactly as the single-tree saga does.
- **Participating trees must agree on cluster identity.** The protocol
  repeatedly carries a guard verdict reached on one participating tree
  across the tree boundary to another, and that step is sound only when
  the two trees resolve the same origin cluster id. Because
  `LatticeReplicationOptions.ClusterId` is a *per-tree* named option, no
  options validator can check the relation - it is handed one tree's
  options at a time. The check therefore runs where a participant set
  first exists: at the coordinator's admission of a cross-tree write, and
  at the replicated cross-tree barrier's wait-set freeze on the receiver.
  A disagreement throws `InvalidOperationException` naming both trees and
  their resolved ids. At the coordinator this happens before anything is
  staged, persisted, or dispatched, so the rejected write leaves no state
  behind. On a receiver it happens only after the tree's registry has
  recorded the terminal's arrival and persisted a delegation of the saga
  to the barrier, which records nothing; the delegation remains, so reads
  on that tree resolve to in flight and see pre-saga values, the
  replicated prepared writes stay pending, and each redelivery of the
  terminal fails the same check. The check is on *agreement*,
  not on any particular value, so a host that never configured replication
  (uniform empty cluster id) always passes; a tree whose slice of the batch
  is empty is dropped from the participant set before the check. It is not
  re-run on a resumed saga, whose participants already have writes staged
  and must still be driven to a terminal decision. Configure `ClusterId`
  cluster-wide (`AddLatticeReplication` does) and avoid per-tree overrides
  on trees you span in one cross-tree write.
- **Idempotent retry.** Re-submitting the same `operationId` with the
  same tree-set and key-set re-attaches to the in-flight (or completed)
  saga and returns its memoized outcome. Re-submitting the same
  `operationId` with a *different* tree-set or key-set throws
  `LatticeIdempotencyKeyMismatchException`.
- **Atomicity, not cross-tree read isolation.** The guarantee is
  all-or-nothing *commit* of the write, anchored to the coordinator's single
  decision write as one global linearization point: at any single instant the
  saga is either undecided (no tree reports a verdict - `InFlight`, or
  `Indeterminate` if a tree cannot reach the coordinator) or decided (every
  tree returns the same verdict), never durably half-applied. It is **not** a
  cross-tree read snapshot: Lattice has no read operation spanning trees, so a
  reader issuing *separate* per-tree reads at *different* instants that
  straddle the linearization point may legitimately compose a mixed view (one
  tree's pre-saga value, another tree's post-saga value), exactly as two
  independent `SELECT`s under read-committed isolation can. What it can never
  observe is a single tree showing a *partial* slice of one cross-tree saga:
  within any one read, every saga key on that tree resolves against one global
  verdict.

The cross-tree workload is exercised under concurrent shard splits in
the chaos suite - see
[Chaos Tests: Test 11](chaos-tests.md#test-11---cross-tree-atomic-write-under-shard-churn-chaoscrosstreeatomicwriteintegrationtests).

## Related

- [API Reference](api.md) - full `SetManyAtomicAsync` signature and typed
  extensions.
- [State Primitives](state-primitives.md) - HLC and LWW semantics the saga's
  per-key writes resolve under.
- [Chaos Tests](chaos-tests.md) - atomic-write workload exercised under
  concurrent splits and fault injection.
- [Atomic Action](atomic-action.md) - the generic saga / TCC coordinator that
  layers arbitrary forward/compensate steps over this atomic-write machinery.
