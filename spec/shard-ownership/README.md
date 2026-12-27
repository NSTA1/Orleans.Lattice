# TLA+ specification of shard ownership

This directory holds the formal coverage of key ownership in Orleans.Lattice
across an adaptive shard split, an online shard fold, an online reshard that
grows or shrinks, and an online resize with its fence, alias flip, undo and
purge. Routing caches can be stale, an atomic-write
saga is bound to one physical copy, ordinary writes and reads run alongside,
and the transaction registry retires what it knows. It is the deliverable of
#4434 under epic #4430.

It is one area indexed in [`spec/README.md`](../README.md), which describes the
layout every module follows, how to run TLC and why TLC runs in CI. This README
covers only what is particular to shard ownership. The area is specified by
several modules. Its core is **two modules**, and the seam between them is part of
what this README documents. A third, `ShardOwnershipCrdt`, checks the same
ownership moves for a CRDT-mode key, whose copies must be joined rather than
overwritten (see
[`RefinementCrdt.md`](RefinementCrdt.md)). A fourth, `ShardOwnershipCutover`,
checks a saga bound to the previous copy across a local shadow-cutover restore
and its revert, the alias move the other modules do not make (see
[`RefinementCutover.md`](RefinementCutover.md)). A fifth, `ShardOwnershipFold`,
checks a slot that a shard fold returns to the shard an earlier split took it
from, and that the fold of an aliased tree commits onto the logical tree's row
(see [`RefinementFold.md`](RefinementFold.md)). A sixth, `ShardOwnershipReuse`,
checks the reuse of a purged tree's id against routers that still hold the
purged tree's map, or the default map they resolved while the id had no row
(see [`RefinementReuse.md`](RefinementReuse.md)). A seventh,
`ShardOwnershipRangeDelete`, checks a range delete, which no shard ever refuses,
and what clients write after it while the slot moves twice
(see [`RefinementRangeDelete.md`](RefinementRangeDelete.md)). An eighth,
`ShardOwnershipAdmission`, checks an atomic batch whose key a fold moves back onto a
shard that has the slot sealed, and that a commit still delivers its values when their
slot has moved on (see [`RefinementAdmission.md`](RefinementAdmission.md)). A ninth,
`ShardOwnershipCounter`, checks a counter that is increased and deleted while it moves:
no copy and no opening may bring a deleted amount back (see
[`RefinementCounter.md`](RefinementCounter.md)). A tenth, `FoldComparison`,
checks the clean-up at the end of a fold while a leaf of the retiring shard divides (see
[`RefinementFoldComparison.md`](RefinementFoldComparison.md)). An eleventh, `OfflineSnapshot`,
checks that an offline snapshot copies an atomic batch whole or not at all, while the batch
ends and a leaf divides or is loaded again (see
[`RefinementOfflineSnapshot.md`](RefinementOfflineSnapshot.md)). A twelfth,
`ShardOwnershipCounterBase`, is the ninth with one more thing that travels with a counter: the newest
delete under it (see [`RefinementCounterBase.md`](RefinementCounterBase.md)). A thirteenth, `CounterRangeDelete`,
checks a counter that is increased while a range delete is on its way to it, and moves meanwhile (see
[`RefinementCounterRangeDelete.md`](RefinementCounterRangeDelete.md)).

## Files

| File | What it is |
|------|-----------|
| [`ShardOwnership.tla`](ShardOwnership.tla) | Ownership: who serves a key across split, fold, reshard, resize and undo, with stale routers and the saga's binding and re-binding. |
| [`ShardOwnership.cfg`](ShardOwnership.cfg) | Its TLC model: the bounded instance and the invariants and properties it checks. |
| [`ShardOwnership.manifest.json`](ShardOwnership.manifest.json) | Its manifest (see [Counts](#counts)). |
| [`mutations/`](mutations/) | Its mutation catalogue. See [`mutations/README.md`](mutations/README.md), which covers both catalogues. |
| [`Refinement.md`](Refinement.md) | Its refinement note. |
| [`ShardOwnershipRetention.tla`](ShardOwnershipRetention.tla) | Retention: what the registry's mask and retirement, a late forwarded prepare and a leaf reactivation do to a saga bound across a split and a resize. |
| [`ShardOwnershipRetention.cfg`](ShardOwnershipRetention.cfg) | Its TLC model. |
| [`ShardOwnershipRetention.manifest.json`](ShardOwnershipRetention.manifest.json) | Its manifest. |
| [`mutations-retention/`](mutations-retention/) | Its mutation catalogue. |
| [`RefinementRetention.md`](RefinementRetention.md) | Its refinement note. |
| [`ShardOwnershipCrdt.tla`](ShardOwnershipCrdt.tla) | CRDT ownership: that a leaf split, a shard split and an online resize join a CRDT-mode key's copies, so no acknowledged contribution is lost. |
| [`ShardOwnershipCrdt.cfg`](ShardOwnershipCrdt.cfg) | Its TLC model. |
| [`ShardOwnershipCrdt.manifest.json`](ShardOwnershipCrdt.manifest.json) | Its manifest. |
| [`mutations-crdt/`](mutations-crdt/) | Its mutation catalogue. |
| [`RefinementCrdt.md`](RefinementCrdt.md) | Its refinement note. |
| [`ShardOwnershipCutover.tla`](ShardOwnershipCutover.tla) | Cutover: an atomic-write saga bound to the previous copy across a shadow-cutover restore and its revert, with stale routers, a straggling prepare, and the retained redirects. |
| [`ShardOwnershipCutover.cfg`](ShardOwnershipCutover.cfg) | Its TLC model. |
| [`ShardOwnershipCutover.manifest.json`](ShardOwnershipCutover.manifest.json) | Its manifest. |
| [`mutations-cutover/`](mutations-cutover/) | Its mutation catalogue. |
| [`RefinementCutover.md`](RefinementCutover.md) | Its refinement note. |
| [`ShardOwnershipFold.tla`](ShardOwnershipFold.tla) | Fold: a slot a split moved away and a shard fold moves back, onto a survivor that still holds the slot sealed and still holds its old rows, with the fold's sweep, reclaim, cancel and retirement, the registry row its coordinator is keyed by, a saga that sets or deletes, a later write or delete, and tombstone compaction. Also a fold the other way, and the rows a batch leaves on a shard that owns none of its keys, across one fold or the second of two. |
| [`ShardOwnershipFold.cfg`](ShardOwnershipFold.cfg) | Its TLC model. |
| [`ShardOwnershipFold.manifest.json`](ShardOwnershipFold.manifest.json) | Its manifest. |
| [`mutations-fold/`](mutations-fold/) | Its mutation catalogue. |
| [`RefinementFold.md`](RefinementFold.md) | Its refinement note. |
| [`ShardOwnershipReuse.tla`](ShardOwnershipReuse.tla) | Reuse: a purged tree's id registered again under another map, the re-created tree's shards recording its incarnation, and routers holding any pair the registry ever published, the purged tree's and the no-row default included. |
| [`ShardOwnershipReuse.cfg`](ShardOwnershipReuse.cfg) | Its TLC model. |
| [`ShardOwnershipReuse.manifest.json`](ShardOwnershipReuse.manifest.json) | Its manifest. |
| [`mutations-reuse/`](mutations-reuse/) | Its mutation catalogue. |
| [`RefinementReuse.md`](RefinementReuse.md) | Its refinement note. |
| [`ShardOwnershipRangeDelete.tla`](ShardOwnershipRangeDelete.tla) | Range delete: one key whose slot a split or a fold moves and a split then moves on, with one range delete, client writes and deletes, compaction, a restart of the fold's survivor, leaves that read another shard's records, a write whose stamp sorts below a delete that came before it, an atomic batch of another cluster, and a fold that is given up. |
| [`ShardOwnershipRangeDelete.cfg`](ShardOwnershipRangeDelete.cfg) | Its TLC model. |
| [`ShardOwnershipRangeDelete.Batch.cfg`](ShardOwnershipRangeDelete.Batch.cfg) | A variant: one of the writes is an atomic batch that another cluster has sent. |
| [`ShardOwnershipRangeDelete.manifest.json`](ShardOwnershipRangeDelete.manifest.json) | Its manifest. |
| [`mutations-range-delete/`](mutations-range-delete/) | Its mutation catalogue. |
| [`RefinementRangeDelete.md`](RefinementRangeDelete.md) | Its refinement note. |
| [`ShardOwnershipCounter.tla`](ShardOwnershipCounter.tla) | Counter: one counter that a split or a merge moves, and a merge may bring back, with increases, deletes of the key and range deletes, repeated copies, and what a leaf holds after an opening from any snapshot or from the whole log. |
| [`ShardOwnershipCounter.cfg`](ShardOwnershipCounter.cfg) | Its TLC model. |
| [`ShardOwnershipCounter.Overlap.cfg`](ShardOwnershipCounter.Overlap.cfg) | A variant: other steps run while an increase is being logged. |
| [`ShardOwnershipCounter.GivenUp.cfg`](ShardOwnershipCounter.GivenUp.cfg) | A variant: four calls, and a copy pass that is given up, so that its copy arrives at any time. |
| [`ShardOwnershipCounter.Snapshot.cfg`](ShardOwnershipCounter.Snapshot.cfg) | A variant: four calls, and a stored snapshot that gets old. |
| [`ShardOwnershipCounter.Range.cfg`](ShardOwnershipCounter.Range.cfg), [`ShardOwnershipCounter.RangeLagging.cfg`](ShardOwnershipCounter.RangeLagging.cfg) | Variants: with a range delete, and with clocks that lag as well. |
| [`ShardOwnershipCounter.WayBack.cfg`](ShardOwnershipCounter.WayBack.cfg) | A variant: a merge brings the counter back. |
| [`ShardOwnershipCounter.ThereAgain.cfg`](ShardOwnershipCounter.ThereAgain.cfg) | A variant: it then leaves once more, as a plain copy. |
| [`ShardOwnershipCounter.GivenBack.cfg`](ShardOwnershipCounter.GivenBack.cfg) | A variant: a merge gives back a row that a range delete had removed, beside an old snapshot. |
| [`ShardOwnershipCounter.Divided.cfg`](ShardOwnershipCounter.Divided.cfg), [`ShardOwnershipCounter.DividedOpens.cfg`](ShardOwnershipCounter.DividedOpens.cfg), [`ShardOwnershipCounter.DividedBack.cfg`](ShardOwnershipCounter.DividedBack.cfg) | Variants: the counter's leaf divides, beside a copy pass that is given up, with an opening after it, and with the way back. |
| [`ShardOwnershipCounter.manifest.json`](ShardOwnershipCounter.manifest.json) | Its manifest. |
| [`mutations-counter/`](mutations-counter/) | Its mutation catalogue. |
| [`RefinementCounter.md`](RefinementCounter.md) | Its refinement note. |
| [`ShardOwnershipCounterBase.tla`](ShardOwnershipCounterBase.tla) | The same counter where every change and copy names its base, the newest delete under it, and where deleted rows are cleaned up. |
| [`ShardOwnershipCounterBase.cfg`](ShardOwnershipCounterBase.cfg) | Its TLC model. |
| [`ShardOwnershipCounterBase.Overlap.cfg`](ShardOwnershipCounterBase.Overlap.cfg), [`ShardOwnershipCounterBase.GivenUp.cfg`](ShardOwnershipCounterBase.GivenUp.cfg), [`ShardOwnershipCounterBase.Snapshot.cfg`](ShardOwnershipCounterBase.Snapshot.cfg), [`ShardOwnershipCounterBase.Range.cfg`](ShardOwnershipCounterBase.Range.cfg), [`ShardOwnershipCounterBase.RangeLagging.cfg`](ShardOwnershipCounterBase.RangeLagging.cfg), [`ShardOwnershipCounterBase.WayBack.cfg`](ShardOwnershipCounterBase.WayBack.cfg), [`ShardOwnershipCounterBase.ThereAgain.cfg`](ShardOwnershipCounterBase.ThereAgain.cfg), [`ShardOwnershipCounterBase.GivenBack.cfg`](ShardOwnershipCounterBase.GivenBack.cfg), [`ShardOwnershipCounterBase.Divided.cfg`](ShardOwnershipCounterBase.Divided.cfg), [`ShardOwnershipCounterBase.DividedOpens.cfg`](ShardOwnershipCounterBase.DividedOpens.cfg), [`ShardOwnershipCounterBase.DividedBack.cfg`](ShardOwnershipCounterBase.DividedBack.cfg) | The same variants as above. |
| [`ShardOwnershipCounterBase.Removed.cfg`](ShardOwnershipCounterBase.Removed.cfg), [`ShardOwnershipCounterBase.RemovedBack.cfg`](ShardOwnershipCounterBase.RemovedBack.cfg) | Variants: a deleted row is cleaned up, with a range delete, and with the way back. |
| [`ShardOwnershipCounterBase.manifest.json`](ShardOwnershipCounterBase.manifest.json) | Its manifest. |
| [`mutations-counter-base/`](mutations-counter-base/) | Its mutation catalogue. |
| [`RefinementCounterBase.md`](RefinementCounterBase.md) | Its refinement note, and which code belongs to which of the two modules. |
| [`ShardOwnershipAdmission.tla`](ShardOwnershipAdmission.tla) | Admission: one key and three shards. A fold's survivor has the key's slot sealed and takes the prepares that this fold's donor forwards by name, with late forwards, a fold that is given up, silos that go back to an older build, lost prepares, compaction, and a commit whose values follow their slot. |
| [`ShardOwnershipAdmission.cfg`](ShardOwnershipAdmission.cfg) | Its TLC model. |
| [`ShardOwnershipAdmission.ThreeMoves.cfg`](ShardOwnershipAdmission.ThreeMoves.cfg) | Three migrations, also starting with a key that was deleted long ago. Safety only. |
| [`ShardOwnershipAdmission.WithoutStamps.cfg`](ShardOwnershipAdmission.WithoutStamps.cfg) | A batch whose prepares do not carry their original stamp, also on a key that was deleted long ago. Safety only. |
| [`ShardOwnershipAdmission.manifest.json`](ShardOwnershipAdmission.manifest.json) | Its manifest. |
| [`mutations-admission/`](mutations-admission/) | Its mutation catalogue. |
| [`RefinementAdmission.md`](RefinementAdmission.md) | Its refinement note. |
| [`FoldComparison.tla`](FoldComparison.tla) | The clean-up at the end of a fold while a leaf of the donor divides: how far the two shards are compared, and which leaf is asked before a key is deleted. |
| [`FoldComparison.cfg`](FoldComparison.cfg) | Its TLC model. |
| [`FoldComparison.Gap.cfg`](FoldComparison.Gap.cfg) | A variant: the donor's chain does not name the new leaf, as v10.6.0 can have left it. |
| [`FoldComparison.manifest.json`](FoldComparison.manifest.json) | Its manifest. |
| [`mutations-fold-comparison/`](mutations-fold-comparison/) | Its mutation catalogue. |
| [`RefinementFoldComparison.md`](RefinementFoldComparison.md) | Its refinement note. |
| [`CounterRangeDelete.tla`](CounterRangeDelete.tla) | A counter, increased beside a range delete and moved to another shard: what a leaf reports, and who deletes it. |
| [`CounterRangeDelete.cfg`](CounterRangeDelete.cfg) | Its TLC model: a split or a resize. |
| [`CounterRangeDelete.Merge.cfg`](CounterRangeDelete.Merge.cfg) | A merge of two shards, whose range deletes visit both. |
| [`CounterRangeDelete.manifest.json`](CounterRangeDelete.manifest.json) | Its manifest. |
| [`mutations-counter-range-delete/`](mutations-counter-range-delete/) | Its mutation catalogue. |
| [`RefinementCounterRangeDelete.md`](RefinementCounterRangeDelete.md) | Its refinement note. |
| [`OfflineSnapshot.tla`](OfflineSnapshot.tla) | An offline snapshot of two shards beside an atomic batch: what it asks after the lock, and how it reads leaves that divide or are loaded again meanwhile. |
| [`OfflineSnapshot.cfg`](OfflineSnapshot.cfg) | Its TLC model. |
| [`OfflineSnapshot.manifest.json`](OfflineSnapshot.manifest.json) | Its manifest. |
| [`mutations-offline-snapshot/`](mutations-offline-snapshot/) | Its mutation catalogue. |
| [`RefinementOfflineSnapshot.md`](RefinementOfflineSnapshot.md) | Its refinement note. |
| `README.md` | This file. |

## Two modules and the seam between them

### Why two

The area was first written as one module. Once the registry's retention, the
saga's abort path and leaf reactivation were added to it, it reached 693,228
distinct states, and checking its liveness properties took over eight minutes on
two TLC workers. `TlcModelCheckTests` then gave each TLC run five minutes (a
per-run limit since removed; see [CI budget](../README.md#ci-budget)) and runs a
control arm per mutation, so one module of that size would have cost CI the
better part of an hour and still breached that limit. It was split along
the line where its concerns stop interacting, not shrunk.

### What each owns

| | `ShardOwnership` | `ShardOwnershipRetention` |
|---|---|---|
| Adaptive split (sweep, freeze, commit) | yes | yes |
| Online shard fold (through the split's sweep, freeze and commit) | yes | no |
| Online reshard | yes | no |
| Resize: snapshot, fence, flip, retire, purge | yes | yes |
| A refused flip | yes | no |
| Undo before the flip | yes | no |
| Undo after the flip | yes | yes |
| Stale routers that write | yes | no (writes use the current pair) |
| Stale routers that read | yes | yes |
| Saga bind, prepare, decide, abort, broadcast, complete | yes | yes |
| Saga re-binds | yes | no (a saga that cannot commit aborts, fairly) |
| Registry declines to report the decision (Indeterminate) | no | yes |
| Registry retires the saga's row | no | yes |
| A delayed shadow-forwarded prepare | no | yes |
| A leaf reactivation (terminal memory and shadow markers lost) | no | yes |
| Write stamps that disagree with real time, and migrated rows (#4522, #4564) | yes | no (values are stamps in commit order) |
| The applied-terminal witness, carried by a leaf split of the split destination (#4545) | no | yes |
| The saga's participant row and the forgotten-saga refusal (#4632) | no | yes |
| `UniqueOwner`, `SagaBatchOnOneCopy`, `ReshardCompletes`, `RoutingConverges` | yes | no |
| `NoKeyLost`, `NoResurrection`, `AtomicOnOwner`, `OwnerMonotonic` | yes | yes |
| `SplitCompletes`, `ResizeCompletes`, `SagaCompletes` | yes | yes |
| `NoStrandedBucket`, `ReadableOnceComplete`, `NoLiveBucketAfterForget` | no | yes |

The retention module keeps the ownership machinery its concerns act through, a
saga bound across one split and one resize with its undo, so every
counterexample found when they were one module is still reachable in a single
module. The mutation catalogues show it: each mutation was re-proved red, with
a clean control, in the module it now lives in.

### What composing them costs, and what it shows

The behaviours the split puts in neither module on its own are a retention
event **together with** something only `ShardOwnership` has: a stale router
writing, a saga re-binding, a reshard-driven split, a refused flip, an undo
before the flip, a write stamp that disagrees with real time, or a migrated row.
They are checked by composing the modules, rather than argued.
The review (#4435, finding F7) first built the compositions from
`ShardOwnershipRetention.tla`. Its confirmation pass re-measured them
after #4574, #4609 and #4670 had changed both modules and before #7114 changed this one, with tla2tools
v1.7.4 on two TLC workers, liveness checked at the end:

| Composition | Added to the retention module | Result |
|---|---|---|
| (a) | stale writers: `SagaPrepare(k, p)` and `LaterWrite(p)` over every published pair | clean, 142,980 distinct states, depth 24, 1 min 55 s: **identical to the module alone**, so stale writers add no reachable behaviour in this instance |
| (b) | (a), plus `SagaRebindOnRefusal` and `SagaRebindBeforeDecision` (weakly fair) and `UndoBeforeFlip` | clean, 205,504 distinct states, depth 25, 3 min 59 s |
| (c) | (b), plus the reshard (`rs`; `ReshardStart`, `ReshardFinish` fair, the split's `rs = "migrating"` arm, weakly fair, and the resize's reshard interlock) and `ResizeFlipRefused` (`refusals`) | clean, 680,740 distinct states, depth 29, 12 min 53 s |
| (d) | (c), plus `ShardOwnership`'s write stamps and migrated-row flag: its versions, `Rank`, `Stamp` and `LWW` (every row merge last-writer-wins on stamps, every read judged by rank), `BVal`, and `KnowsP` and `WVal` stamping the later write, and `mig` with its updates in the sweep, the final drain, the purge, the terminal and the later write. The leaf read gate consults a shadow marker only for a migrated row and verifies it against the row's stamp, as production does | clean, 813,771 distinct states, depth 29, 19 min 08 s |

(a) and (b) were run under the retention cfg: `TypeOK`, `NoKeyLost`,
`NoResurrection`, `AtomicOnOwner`, `OwnerMonotonic`, `ReadableOnceComplete`,
`NoLiveBucketAfterForget`, `SplitCompletes`, `ResizeCompletes`, `SagaCompletes`
and `NoStrandedBucket`. (c) was also checked against the four properties only
`ShardOwnership` states, all fifteen in one run: `UniqueOwner`,
`SagaBatchOnOneCopy` (read over buckets, since the module then also had a shadow
marker in `pend`), `ReshardCompletes` and `RoutingConverges`. (d) was checked
under (c)'s configuration, all fifteen properties in one run.

(c) adds every **action** `ShardOwnership` has that the retention module lacks.
(d) adds the rest of its state: the write stamps that disagree with real time
and the migrated-row flag (#4522, #4564), which the retention module lacks
because its values are stamps in commit order. So a stamp or import defect
**together with** a retention event is checked too. (d) ports
`ShardOwnership`'s definitions verbatim rather than restating them. It changes
one retention definition to match production: `LeafGated`, the read gate on
the split destination, requires a migrated row (for a plain value that has a row,
production consults a shadow marker only if the row is an `IsMigrated` one:
`BPlusLeafGrain.TryGetMarkersAgainst`. Since #7117 it also does so for a key without a
row and for every CRDT value). It also compares the row's stamp, not
its rank, with the saga's prepare stamp
(`ShadowedMigrationReadGuard.RowIncorporatesMarkedPrepare`). The retention
module alone gates every row there. That hides more reads, and a hidden read
excuses the safety properties. (d) shows this loses nothing in this instance,
in both directions: every safety property holds under the narrower
gate, and a probe that restores the wider gate in (d) still satisfies
`ReadableOnceComplete` (814,034 distinct states).

(d) is not vacuous. Fourteen mutations were applied to it, each checked
against its own target alone, and thirteen went red:

- The seven stamp and import defects: `NoKeyLostLaterWriteBelowP`,
  `NoKeyLostMigrationImportDropped`, `NoKeyLostFreshStampDrainOverMigratedRow`,
  `NoKeyLostFreshStampBackstop`, `NoKeyLostRetainedFreshStampBackstop`,
  `NoKeyLostResizeMirrorUnmarkedPrepare` and `NoKeyLostSnapshotResolvesAtFreshStamp`.
- The five retention mutations on the marker gate: the four
  `ReadableOnceComplete` ones and `OwnerMonotonicSweepIndeterminateLeavesMarker`.
  So requiring a migrated row did not disarm the gate.
- One defect only the composition can state: a sweep that resolves an
  Indeterminate answer by installing the backstop at a fresh dominating stamp.
  Under the registry's mask, it overwrites a later write mirrored to the
  destination.

The fourteenth is the wider-gate probe above, which is meant to stay clean.

So in this instance nothing else is lost by the split. The composition is not a
CI gate because (d) takes over nineteen minutes on two workers, and every
mutation would pay it twice. It is the measured cost of
composing the two modules, and the reason they are separate; anyone changing
either module's shared machinery should re-run (d). The compositions are
mechanical, and each is built from the previous one:

- **(a)**: in `Next`, replace `\E k \in Keys : SagaPrepare(k, CurrentPair)` with
  `\E k \in Keys, p \in published : SagaPrepare(k, p)`, and `LaterWrite(CurrentPair)`
  with `\E p \in published : LaterWrite(p)`.
- **(b)**: add `SagaRebindOnRefusal`, `SagaRebindBeforeDecision` and
  `UndoBeforeFlip` from `ShardOwnership.tla`, each with the retention variables
  it leaves alone in its `UNCHANGED` tuple, to `Next`, and add `WF_svars` of
  each re-bind to `Spec`.
- **(c)**: add variables `rs` (`"idle"`) and `refusals` (`1`) to `vars`, `svars`,
  `Init`, `TypeOK` and every existing `UNCHANGED` tuple. Add `rs = "migrating" \/`
  to `SplitBegin`'s resize guard and `rs # "migrating"` to `ResizeBegin`, and add
  `ReshardStart`, `ReshardFinish` and `ResizeFlipRefused` from
  `ShardOwnership.tla` with `WF_svars(rs = "migrating" /\ SplitBegin)` and
  `WF_svars(ReshardFinish)`. Then add the four `ShardOwnership`-only
  properties to the module and the cfg.
- **(d)**: from `ShardOwnership.tla`, copy the version definitions (`Vals`
  with `LaterLowV`, `SagaUV` and `FreshV`, `Rank`, `Stamp` and `LWW`) over the
  retention module's, and `BVal`, `KnowsP` and `WVal` ahead of the read gate.
  Add variable `mig` (all `FALSE`) to `vars`, `svars`, `Init`, `TypeOK` and
  every `UNCHANGED` tuple. Then give the sweep's committed arm, the final drain,
  `ResizePurge`, `SagaTerminal` and `LaterWrite` `ShardOwnership`'s `mig'`
  update, taking `mig` out of their `UNCHANGED` tuples. Replace `Max` with `LWW`
  in every row merge (`ackOn` and `vis` keep `Max`: they hold ranks). Take
  `TermRow`'s arms, the final drain's `LET` and `LaterWrite`'s `WVal` stamp from
  `ShardOwnership.tla`, and wrap `ReadVia` and `OwnerValue` in `Rank`. In
  `LeafGated`, replace `row[c][s][k] < SagaV` with
  `mig[c][s][k] /\ Stamp(row[c][s][k]) < Stamp(SagaV)`.

### Budget

Each module's full configuration, liveness included, runs well within the TLC
budget; the figures are under
[Last checked](#last-checked). Three choices in the retention module are
budget-driven and argued where they are made: `Reactivate` is offered on the
split destination only, `NoStrandedBucket` is one leads-to rather than one per
bucket, and `RegistryMask` is enabled only once there is a decision to mask.
Each loses no behaviour the instance can distinguish.

## What is modelled

- **The split** (`SplitBegin`, `SplitSweep`, `SplitFreeze`, `SplitCommit`,
  `SplitAbandon`): an adaptive split of `k2`'s slot from `s1` to `s2` on the
  copy the tree resolves to, with its shadow-write window, retroactive sweep,
  Reject freeze and final drain before the map moves. It may run on the resized
  copy once the resize completed, while the old copy still mirrors into it: the
  mirror chases a refusal to the slot's current owner, a mirrored terminal
  reaches the split closure, and an undo abandons the split (#4478).
- **The fold** (`FoldBegin`; ownership module only): an online shard fold of
  `k2`'s slot from donor `s1` onto survivor `s2`, from over-split healing or a
  shrinking reshard. It opens the donor's window through the split's primitive,
  under the resize's migration hold, and then takes the split's own sweep,
  freeze and commit (#5125).
- **The reshard** (`ReshardStart`, `ReshardFinish`; ownership module only): a
  reshard that drives the split or the fold, interlocked with resize in both
  directions.
- **The resize** (`ResizeBegin`, `SnapCopy`, `ResizeFence`, `ResizeFlip`,
  `ResizeFlipRefused`, `ResizeRetire`, `ResizePurge`): an online resize from the
  old copy `T` to the resized copy `R`, index-for-index, fenced before a
  single-write flip, soft-deleted, then purged.
- **The undo** (`UndoBeforeFlip`, `UndoArm`, `UndoSwap`, `UndoClear`): before
  the flip it discards `R`; after it, it arms `R` to redirect, swaps back, and
  lifts `T`'s fence, in that order (#4453).
- **Routing** (`published`): any pair the registry ever published may be held by
  some router at any time.
- **The saga** (`SagaStart` through `SagaComplete`, `SagaAbort`): an atomic
  write of `k1` and `k2` bound to one physical copy, with its prepares, its
  re-binds, its decision and its terminal broadcast.
- **Retention** (retention module only): `RegistryMask`, `RegistryForget`,
  `DeliverLate` and `Reactivate`, and a leaf split of the split destination's
  leaf (`LeafSplit`) that moves a shadow marker to a fresh sibling (#4545).
- **A later write** (`LaterWrite`) of `k2`, which gives `NoResurrection` a newer
  value to protect.
- **Stamps and migrated rows** (ownership module only): a row holds a version of
  a write, whose real-time rank and HLC stamp are kept apart, and a flag for a
  row last written by a cross-shard migration. The base stamps every version in
  real-time order; mutations use the separation to reproduce the stamp and
  import defects (#4522, #4564).

- **CRDT keys** (CRDT module only): a staged CRDT mutation in a saga, a
  non-atomic CRDT write, a leaf split that strands the saga's bucket, and one
  shard split or online resize whose forward, drains and terminal must join the
  key's copies.
- **A shadow-cutover restore and its revert** (cutover module only): the swap,
  the retained redirect, the swap back and the redirect fix-up, as the
  environment of a saga bound to the previous copy that re-binds, records the
  copy it leaves, and discards its prepares there before it decides (#4689). A
  routed prepare can straggle and land late.
- **A fold back** (fold module only): a shard fold (`FoldBegin`, `MigSweep`,
  `MigFreeze`, `MigCommit`, `MigFinish`, `FoldCancel`) of the split's
  destination back onto its source, whose survivor still holds the slot sealed
  and still holds the rows it had when the split moved the slot away. The
  fold's drain resolves those rows by last-writer-wins, and a row whose key the
  donor no longer holds is tombstoned before the survivor reclaims the slot
  (#5130); tombstone compaction (`Compact`) and a later delete give it a key to
  lose. The split may instead leave both keys where they are, and the fold may run
  onto its new shard, which the batch's terminal has reached before (#6991).

Each module modelled the **intended** design while production had an open
defect, with a mutation that reproduced production. Every such defect is now
fixed, and each mutation stays as a regression check; the refinement notes list
them with their issues.

## Properties checked

| Property | Kind | Module | Meaning |
|----------|------|--------|---------|
| `TypeOK` | invariant | all | State stays well-typed. |
| `UniqueOwner` | invariant | ownership, fold, reuse | Every routing pair any router may hold is refused for a key or reaches that key's one owner. |
| `NoKeyLost` | invariant | both, fold, reuse | The owner holds every value acknowledged to a writer (or, under retention, the gate declines to answer). |
| `NoResurrection` | invariant | both, fold | No read through any pair returns a value older than one already acknowledged. |
| `SagaBatchOnOneCopy` | invariant | ownership | A committed saga holds buckets only on its bound copy and the copy that copy mirrors into. |
| `AtomicOnOwner` | invariant | both, fold | Until the later write, a fresh reader sees the batch on both keys or on neither. |
| `OwnerMonotonic` | invariant over a ghost history | both, fold | A fresh reader's value never moves backwards, except across the undo's swap, which discards the resized copy's writes by contract. |
| `SplitCompletes` | liveness | both | A split that opened its window finishes. |
| `ReshardCompletes` | liveness | ownership | A reshard that started reaches its target. |
| `ResizeCompletes` | liveness | both | A resize that started is purged or undone. |
| `SagaCompletes` | liveness | both, fold | A saga that started completes. |
| `RoutingConverges` | liveness | ownership, fold | Eventually the registry's own pair serves every key. |
| `ReadableOnceComplete` | invariant | retention | Once a saga has completed, no read at the owner is gated, whether the registry reports its decision, masks it or has dropped it (#4545, #7114). |
| `NoLiveBucketAfterForget` | invariant | retention | No copy that can still become the tree keeps a bucket of a saga whose registry row is retired (#4619). |
| `NoLostContribution` | invariant | crdt | The owner's copy of a CRDT key holds every contribution acknowledged to a writer. |
| `NoStrandedBucket` | liveness | retention | A decided saga's bucket on a copy that can still become the tree is eventually consumed, unless the registry retired the row first. |
| `AtomicAcrossCutover` | invariant | cutover | No reader, fresh or stale, is served a copy holding a saga's batch on one key and not the other, across a shadow-cutover restore and its revert (#4689). |
| `CommittedBatchOnBoundCopy` | invariant | cutover | Once committed, a saga holds prepared buckets only on its bound copy: every copy it re-bound away from was discarded. |
| `SagaSettles` | liveness | cutover | A saga settles however a restore and its revert interleave with it. |
| `NoStrayRows` | invariant | fold | No shard keeps a live row in view of a key it neither owns nor is being given. |
| `MigrationCompletes` | liveness | fold | A split or a fold that opened its window finishes. |
| `SeededInMap` | invariant | reuse | No shard outside the registration's map holds a root: a routed call a re-created tree's shard refuses seeds nothing (#6903). |
| `NoOldValue` | invariant | range delete | What the owner shows is the newest client write, never an older value. |
| `ScanShowsNoOldValue` | invariant | fold, range delete | A scan never shows an older value of a key, nor a deleted key. The fold module allows one exception, for a deleted key: a row that an older build left on a shard that does not own it. The range-delete module leaves out a key that a batch is just deleting while a fold runs. |
| `WriteKept` | invariant | range delete | An acknowledged write is there, unless the range delete may have come after it. |
| `SlotStaysMoved` | invariant | range delete | A slot that has moved never goes back to a shard that has given it away. |
| `DeletedKeyGone` | invariant | range delete | Once the range delete is acknowledged, a key written before it is gone for good, by key and from every scan, but for a key that a batch is just deleting while a fold runs. |
| `CountedOnce` | invariant | range delete | A key nobody else touched is counted once, if no migration but an unfinished split touches its slot meanwhile (#6984). |
| `DeleteSettles` | liveness | range delete | The range delete ends, however the slot moves. |
| `RunningFoldAccepts` | invariant | admission | A running fold never refuses a prepare that its donor forwards by name, or that its first copy brings. |
| `CommittedBatchSeen` | invariant | admission | From its decision on, a committed batch is seen on the key, unless a leaf has lost the prepare. |
| `AcknowledgedKept` | invariant | admission | The newest acknowledged version is what the owner shows, for good. |
| `NothingLeftInView` | invariant | admission | A shard that neither owns the slot nor is being given it shows nothing of the key. |
| `AdmissionEnds` | invariant | admission | No admission outlives its fold, but for one that a coordinator of an older build left. |
| `MoveEnds`, `BatchEnds` | liveness | admission | A split or a fold ends, and so does a batch, also while a fold moves its key. |
| `NoLiveKeyIsDeleted` | invariant | comparison | A fold deletes no key that the donor holds a row or a prepare for, also while the donor's leaf divides. |
| `EveryRowArrives` | invariant | comparison | When the donor retires, the survivor has each of its rows. |
| `ForgottenKeysGo` | invariant | comparison | The survivor's old copy of a key goes if the donor has deleted the key and forgotten the delete. |
| `MergeEnds` | liveness | comparison | The fold ends. |

Every liveness property can fail on a protocol defect under the fairness the
spec asserts, shown by a mutation that leaves that fairness intact. Many of
those mutations are a step that records nothing (`SplitCompletesSweepStalls`),
but some are real protocol defects: `SplitCompletesUndoWithoutAbandon` is a
split of the resized copy an undo retargets, never abandoned, with every
fairness condition kept; `SagaCompletesDiscardedCopyRefusesTerminal`,
`SagaCompletesPurgedCopyRefusesTerminal` and
`NoStrandedBucketTerminalNotMirrored` are a broadcast production did not
finish before its fix.

### Classification

Per #2321's taxonomy, every property above is **reachable**: each has a mutation
that perturbs an action the specification already has and makes it fire, and
none needs an action added. None is unreached, bounded-out or inexpressible in
that sense.

The gaps the refinement notes list are classified there. A second saga
contending for a key, a second split, and a split of the resized copy while the
resize is still in flight are **bounded out** by the instance. The abandon of a
split an alias move retargets (`AbandonRetargetedSplitAsync`) is modelled for
the move an undo of a resize makes (`SplitAbandon`, #4478). A shadow-cutover
restore and its revert are modelled against a bound saga by the cutover module;
an explicit `SetTreeAliasAsync` and schema remediation, which move the alias the
same way with no shadow to revert to, are not modelled.

## The bounded instance

Both configurations fix two physical copies (`T`, the original; `R`, the resize
destination), two shards per copy, and two keys: `k1`, whose slot never moves,
and `k2`, whose slot an adaptive split moves from `s1` to `s2`. One split, one
resize, one saga writing `k1` and `k2`, and one later write of `k2`; the
ownership module adds one reshard and one refused flip, the retention module one
delayed forward, one mask toggle at a time, one retirement and one reactivation.
The fold module fixes one copy, the same two shards and keys, one split, one
fold with one cancel, one saga, one later write or delete of a key, and
tombstone compaction; `UniqueOwner`, `NoKeyLost`, `NoResurrection`,
`AtomicOnOwner`, `OwnerMonotonic`, `SagaCompletes` and `RoutingConverges` are
checked there across the round trip, with `ScanShowsNoOldValue` and `NoStrayRows`. The reuse module fixes one tree id, the
same two shards and keys, every routing map over them, and three registrations
or lineage moves: enough for a purge and a re-creation followed by a second one
or a lineage move. The range-delete module fixes one key, three shards, two
migrations, one range delete and four client writes or deletes, the first of
which made the key, with room for one more whose stamp sorts just below the delete's. With a batch
among them it has three. The counter module fixes one
counter, two shards, three calls, one opening that goes on and three copies, or four for
the way there and back. With a range delete, a pass that is given up or a snapshot that gets
old, it has four calls, two copy passes and no opening that goes on. A run with both a given-up
pass and an old snapshot was made once, in CI: 1,179,003 distinct states, clean. A larger one, with
a range delete as well, reached the time limit without a violation and proves nothing. Where other
steps run while an increase is being logged (`Overlap`), it has three calls and two copy passes.
Where the counter leaves once more after it has come back (`ThereAgain`), it has four calls, five
copies and no opening that goes on. What a merge gives back after a range delete (`GivenBack`) has
four calls, one copy pass and an old snapshot. Where the counter's leaf divides (`Divided`,
`DividedOpens`, `DividedBack`), it has three calls, and three, two or four copies. The module with the
base has the same bounds, and where a deleted row is cleaned up (`Removed`, `RemovedBack`) four calls, and
one or four copies.

## Defects this area found

Each was found by TLC against the intended design, filed, and kept as a
standing mutation. The refinement notes record which are fixed.

| Issue | Defect | Mutation |
|-------|--------|----------|
| #4452 | A split in flight across a resize: the resize neither captures nor fences the split target, and an undo restores a pre-split map (fixed, #4466; relaxed for a split by #4478, which made the mirror and the terminal follow it) | `UniqueOwnerSplitDuringResize`, `NoKeyLostResizeDuringSplit`, `NoKeyLostRetainedSplitDuringResize`, `NoKeyLostSplitInSoftDeleteWindow` |
| #4453 | The undo cleared the old copy's fence before the swap and armed the resized copy after it (fixed, #4457) | `UniqueOwnerUndoClearsBeforeSwap` |
| #4454 | The mid-dispatch re-bind ignores the bound copy's mirror (fixed, #4521) | `SagaBatchOnOneCopyRebindIgnoresMirror` |
| #4455 | The online snapshot does not copy prepared buckets (fixed, #4506) | `OwnerMonotonicSnapshotSkipsBuckets`, `OwnerMonotonicRetainedSnapshotDropsBuckets` |
| #4473 | The split's sweep treats Indeterminate as InFlight (fixed, #4561) | `OwnerMonotonicSweepIndeterminateLeavesMarker` |
| #5125 | A shard fold opens the split's window without the split's retroactive sweep, so a batch prepared on the donor before the fold reads torn once it commits (found by `ReshardTopologyTests` in CI, outside this area, which did not then model a fold; fixed, #5126) | `AtomicOnOwnerFoldSkipsSweep`, `AtomicOnOwnerFoldBeginSkipsSweep` |
| #4474 | A saga bound to the copy an undo discarded never completes: the discarded copy refuses its terminals and the broadcast does not follow the refusal. Following it to the old copy, the naive fix, lands part of the batch there (fixed, #4516) | `SagaCompletesDiscardedCopyRefusesTerminal`, `AtomicOnOwnerDiscardedCopyTerminalRedirects` |
| #4475 | A saga bound to a purged old copy never completes (fixed, #4531 and #4581) | `SagaCompletesPurgedCopyRefusesTerminal` |
| #4522 | A saga value installed at a stamp other than its own prepare stamp overwrites a later acknowledged write: the backstop's and the drain's fresh stamps, the resize mirror's re-minted prepare, and the snapshot's fresh-stamp resolution (found while confirming #4475's design; fixed, #4566, #4610 and #4629) | `NoKeyLostFreshStampBackstop`, `NoKeyLostRetainedFreshStampBackstop`, `NoKeyLostFreshStampDrainOverMigratedRow`, `NoKeyLostResizeMirrorUnmarkedPrepare`, `NoKeyLostSnapshotResolvesAtFreshStamp` |
| #4564 | A cross-shard migration import is dropped over a non-migrated destination row, so a later write the split carries is lost (found while confirming #4522's design; fixed, #4600) | `NoKeyLostMigrationImportDropped` |
| #4545 | A shadow marker installed after its terminal is copied by a leaf split to a sibling that never sees the terminal, gating the key after the saga completed (found by 10238ade's CI triage; fixed, #4608 and #4644) | `ReadableOnceCompleteDeadMarkerTransferred`, `ReadableOnceCompleteMarkerWithoutSelfCheck`, `ReadableOnceCompleteWitnessNotCarried`, `ReadableOnceCompleteWitnessNotDurable` |
| #4503 | A router that cached the old copy reads empty and loses writes once that copy is purged (found by review #4435, which showed the purge's timing assumption false; fixed, #4528) | `NoResurrectionPurgedCopyServesEmpty`, `NoKeyLostPurgedCopyAcceptsWrites`, `NoResurrectionRetainedPurgedCopyServesEmpty` |
| #4611 | A CRDT prepare applied by the terminal's backstop is installed last-writer-wins, losing contributions the row gained after staging (found while extending this area to CRDT keys; fixed, #4617) | `NoLostContributionBackstopInstallsLastWriterWins` |
| #4613 | A split's import of a CRDT row is dropped over the destination's own fold, and CRDT writes were not forwarded during the split (fixed, #4626) | `NoLostContributionSplitImportDropsOverOwnRow` |
| #4618 | A resize neither mirrors a CRDT write nor joins the rows it merges into the resized copy (fixed, #4665) | `NoLostContributionResizeWriteNotMirrored`, `NoLostContributionResizeDrainLastWriterWins` |
| #4689 | A saga re-bound across a shadow-cutover restore leaves its prepares on the previous copy, which a stale reader before the redirect, or any reader after a revert, is served torn (found by the cutover module; fixed) | `AtomicAcrossCutoverDecideSkipsDiscard`, `AtomicAcrossCutoverRebindForgetsLeftCopy`, `CommittedBatchOnBoundCopyRebindBeforeDecisionForgets` |
| #4619 | A late forward of a saga whose registry row was retired is bucketed on a leaf that lost its memory of the terminal, stranded for good (found while answering #4619's question; fixed, #4638) | `NoLiveBucketAfterForgetLateForwardBucketed`, `NoLiveBucketAfterForgetForwardRecreatesRow`, `AtomicOnOwnerParticipantRowBestEffort` |
| #5130 | A fold back onto the shard a split took the slot from dropped its drain over the rows the survivor kept behind its seal, reverting every write and delete made since the split, and revived a key whose delete compaction had reaped (found while extending this area to the fold; fixed, #5131) | `NoKeyLostFoldImportDroppedOverSealedRow`, `NoKeyLostFoldSkipsReapReconciliation` |
| #6083 | Automatic healing keyed its folds by the physical copy an aliased tree resolves to, so each fold committed onto the copy's own registry row and the logical map kept routing the folded slots to the retired donor (found in a deployment after a shadow-cutover restore, outside this area, which did not then model which row a fold commits onto; fixed) | `UniqueOwnerFoldKeyedByAliasTarget` |
| #6089 | The #6083 fix committed every fold onto the logical row only, so a router addressed by the alias target's own id - a view maintainer bound to the physical copy - kept routing the folded slots to the retired donor (found in the same deployment; fixed) | `RoutingConvergesFoldSkipsCopyMirror` |
| #6903 | A router still holding a purged tree's map, or the default map it resolved while the id had no row, had writes acknowledged on shards the re-created tree's map never reads, because reusing the id lifts the purged shards' tombstones (found by an intermittent integration test, outside this area, which did not then model the reuse of a purged id; fixed) | `UniqueOwnerReuseNoIncarnationCheck`, `NoKeyLostReuseShardAdmitsStaleRouter` |
| #6974 | The new owner compacted a tombstone before the source's finish sent its old row again, and the deleted key came back (found while designing the range-delete module; fixed) | `CompactionBeforeTheFinish` |
| #6976 | In a fold, a range delete's tombstone on the survivor refused every later import, so a key written again was lost (found while designing the range-delete module; fixed) | `SurvivorKeepsItsTombstone`, `DeletedCopyIsNotRepaired` |
| #6978 | A fold's survivor that restarted before the map moved dropped the rows it had been given (found while designing the range-delete module; fixed) | `RestartDropsTheCopies` |
| #7032 | A leaf of a split's new shard that opened again applied the source's range delete as its own, and refused every later copy of a key written again (found by the upgrade test; the module had no such opening; fixed) | `AnotherShardsDeleteRemovesOwnRows` |
| #7052 | A leaf applied another shard's range delete to rows its own shard had logged, and so removed a write acknowledged after the delete whose stamp was lower (found by a test run; the module had one clock; fixed) | `AnotherShardsDeleteRemovesOwnRows` |
| #7036 | A deleted amount of a counter came back when a leaf that a shard split or merge had moved it to read its log again. Two ways in were found by the counter module, a copy between two visits of one range delete and a copy that a newer one overtakes; the others by tests, before the module (fixed) | `DeleteUnderTheRowIsForgotten`, `OtherShardsChangeIsJoined`, `OldCopyIsReadAsNew`, `CopyBetweenTwoVisitsCounts`, `OvertakenCopyIsJoined`, `CopyKeepsItsBaseBack` |
| #7061 | A deleted amount came back when an old copy arrived late, after the counter had been increased on its new shard (found by the counter module; fixed) | `ArrivedCopyIsNotChecked`, `CopyKeepsItsBaseBack` |
| #7065 | A key came back after a range delete: a batch of another cluster, passed on during a split, counted as the new shard's own write and refused the delete's tombstone (found by reading; fixed) | `PassedOnBatchCountsAsOwn` |
| #7067 | A late tombstone passed on across two overlapping splits removed a write that came after the range delete with a lower stamp (fixed before any release) | `TombstonePassedOnOverAnOwnRow`, `LateTombstoneReplacesARowGivenAway` |
| #7067 | A split or fold that stopped after its map change and before it noted that started its swap over. It took the slot back from the shard that had it by then, and brought old tombstones (found by this module, shown by a test, also on v10.6.0; fixed) | `SecondSwapTakesTheSlotBack`, `SecondSwapCopiesAgain` |
| #7069 | A key deleted during a merge came back for good if a batch on it committed after the merge: the survivor had refused the delete over the range delete's own tombstone, and the repair gave back only values. If the batch committed earlier, scans showed the key until the repair (found by the range-delete module; fixed) | `NewerDeleteIsNotGivenBack`, `NewerDeleteIsRefused` |
| #7071 | After a merge's map change a key showed an older value than the one acknowledged last, until the merge copied once more: a batch had put its value over the survivor's tombstone before the repair looked for it (found by the range-delete module; fixed) | `BatchHidesTheTombstone` |
| #7038 | A deleted amount came back when a copy of it was still being logged (found by the counter module in the first fix of #7038; fixed) | `LateCopyIsJoined` |
| #7049 | A counter that was deleted after a split comes back when a merge returns it to the shard that still holds its old row (found by a test run; fixed) | `SealedRowIsJoined`, `CopyKeepsItsBaseBack` |
| #7050 | A counter that was deleted on its new shard before the last copy arrived came back (found by a test run; fixed) | `OldCopyIsJoined` |
| #7077 | A deleted amount came back on a leaf that had the counter only as a plain copy and read an older record that had been logged as joined (found by a rig; the counter module had the check only as part of the assumed fix of #7049; fixed) | `JoinedCopyOfTheOldShardIsNotChecked`, `JoinedCopyOfItsOwnIsNotChecked`, `CopyKeepsItsBaseBack` |
| #7079 | A deleted amount came back after a split and a merge back, if the leaf had opened in between and had to read its log again later (found by the counter module; fixed) | `PassedOverIsNotNoted`, `PassingTakesNoStamp` |
| #7080 | A merge gives the new shard a row back that a range delete had removed there. A leaf that had read the last increase from the log kept the row with the larger bytes of the two, and the other amounts were gone until the merge's last copy (found by the counter module; the fault in a leaf division is in [`spec/bplustree/`](../bplustree/README.md#defects-this-specification-found); fixed) | `GivenBackRowIsNotJoined` |
| #7088 | A leaf that a division bore did not know that a row was a counter, nor which copy from the other shard it contained, and refused newer copies (found by a leaf test; no order is known in which an amount is lost; fixed) | `DivisionKeepsKindAndCopyBack`, `DivisionKeepsTheCopyBack`, `CopyInTheRowIsNotLogged`, `DivisionForgetsTheCopy` |
| #7098 | A fold deleted acknowledged keys while a leaf of the donor was dividing: it took the range the leaf declares for the one its answer covers, and asked only the leaf that the parent names. A first repair missed a prepare that stays on the old leaf (found by a test and in a review; the module shows what each rule of the repair is for; never released; fixed) | `DividingLeafIsNotNoticed`, `ComparesToTheDeclaredEnd`, `PreparesAreAskedForLater`, `FirstHalfAnswers` |
| #7104 | The copy of a shard merge, a shard split, a resize or a snapshot sent the older row of a key and left out the newer one, if a leaf was dividing and both halves held the key (found by reading, with unit tests; the module shows it for a merge; fixed) | `LaterRowReplacesTheFirst` |
| #7114 | A key could not be read after an atomic batch on it had aborted while the key moved to another shard or leaf: the abort left the marker behind, and the read gate took it for one of a commit as soon as the registry no longer reported the decision (found by an upgrade test; the module left that time out and gave every terminal a witness; fixed) | `ReadableOnceCompleteMaskedAbortStaysGated`, `ReadableOnceCompleteRepeatedAbortClearsTheMarker` |
| #7118 | A key's leaf divided while an atomic batch on it was open, and the new leaf lost its silo, opened again and read the prepare from its log. The batch aborted, and the abort went to the old leaf only. Once the registry no longer reported the decision, reads took the key for absent although its value was stored (found by the module, then shown by a test with a lost silo; fixed) | `ReadableOnceCompleteMaskedAbortHidesItsPrepare` |
| #7010 | A key's leaf divided while an atomic batch on it was open, and the new leaf opened again without finding the prepare in its log. It had lost the marker as well, so once the batch had committed it served the old value beside the batch's others until its own arrived (found by a test; the module let every such leaf find the prepare; fixed) | `AtomicOnOwnerRestartForgetsTheMarker` |
| #7108 | An offline snapshot copied the old row of a key whose leaf had divided while a batch on it was open, beside the batch's other new values: the prepare stays on the old leaf, and the copy did not look for it (found in a review, shown by a test). The module came after the fix and found a gap in it: a key that was deleted after the prepare could come back, if the delete moved between two calls to the old leaf (then shown by a test; fixed) | `PreparesAreNotRead`, `OnlyTheBoundIsCompared`, `OutdatedPrepareIsForgotten` |
| #7111 | An offline snapshot copied each shard by the outcome a batch had at that moment, so one that committed in between was in half of the copy (found in a review, shown by a test). The module came after the fix and found a gap in it: the lock did not wait for batch writes that a shard had let in, so the snapshot could miss a batch (then shown by a test; fixed) | `EachShardAsksForItself`, `AnswerWithoutWaiting`, `LockDoesNotWaitForPrepares` |
| #7053 | A range delete is undone by a copy that is joined shortly before the delete arrives (found by the counter module; fixed, except for copies of v10.6.0) | `RangeDeleteUnderAJoinedCopy`, `JoinTakesANewTime` |
| #7033 | A counter that was increased while a range delete was on its way kept the deleted amount (found by reading; fixed, except for range deletes with a predicate, an idempotency key or a leaf that opens in the middle of a merge) | `NobodyIsToldOfTheCounter`, `CounterIsForgottenOnTheWay`, `CopyStandsOnADeleteItMissed` |
| #7064 | A counter that another cluster had deleted came back in a tree that declares its kind of value, because a copy did not say what had been deleted under it (found by a leaf test; fixed) | `CopyKeepsItsBaseBack` |
| #7078 | A deleted amount came back when a leaf opened after the deleted row had been cleaned up (found by reading; fixed) | `RemovalLeavesALiveRow`, `OthersRemovalDoesNotCount`, `RemovalForgetsItsStamp` |
| #6981 | During a fold, or after one that was given up, a scan showed a deleted key, because the delete had not reached the survivor's copy (found by the range-delete module; fixed) | `DeleteNotMirrored`, `RangeDeleteNotMirrored`, `RepeatedWalkNotMirrored`, `GivenUpCopiesStayOpen` |
| #6984 | A range delete can count a key on both shards of a fold, on neither shard at the end of a split, and twice if its slot moves twice meanwhile (found by the range-delete module; documented, not fixed) | none: `CountedOnce` does not claim it |
| #6990 | A key that an atomic batch deleted came back as an empty row when its leaf had lost the prepare (found by reading, outside this area, whose batches then only set keys; fixed) | `NoKeyLostFoldFallbackForgetsDelete`, `AtomicOnOwnerFoldSweepForgetsDeletes` |
| #6991 | An atomic batch left rows on a shard that owned none of its keys. Scans showed them, and a later fold onto that shard made them the keys' values (found by reading, outside this area, which then assumed that a shard stores only what it owns; fixed, but a scan can show a row an older build left until a fold removes it) | `NoStrayRowsFoldWholeBatchToNonOwner`, `ScanShowsNoOldValueFoldBatchLeavesStrays`, `NoKeyLostFoldCleansOnlySealedRows`, `NoKeyLostFoldSecondMergeKeepsNewerRow`, `NoKeyLostFoldAnyPrepareProtectsTheOldRow` |
| #6987 | An atomic batch on a key failed for as long as a fold moved the key back onto a shard that has its slot sealed (found by the fold module; fixed) | `SealRefusesEveryPrepare` |
| #7002 | A key that was deleted just before a fold opened showed in scans with an atomic batch's value, until the fold had copied the delete (found by the fold module; fixed) | `ScanShowsNoOldValueFoldReplacedValueSentOn` |
| #6991 | A commit that reached a shard after its slot had moved on did not deliver its value to the new owner (found by the admission module; fixed) | `RetiredShardNamesNoTarget`, `FrozenShardNamesNoTarget` |
| #6991 | A prepare on the donor protected an old row of the survivor, and a deleted key came back if the batch aborted (found by the fold module; fixed) | `AnyPrepareProtectsTheOldRow`, `NoKeyLostFoldAnyPrepareProtectsTheOldRow` |
| #7001 | The clean-up of a fold judges a row by its age and mark, and errs for a batch's row in three rare cases (found while the admission module was written; fixed for batches that are open for less than an hour, and since #7023 for those that end while the fold waits for them) | `SealedRowGoesAtAnyAge`, `PrepareWithoutItsStampProtectsEveryRow` |

#4445 (a late forwarded orphan read past the terminal) was fixed elsewhere
(#4461); its mutation is `NoResurrectionLatePrepareActivationMemory`, and the
module showed the stale read needs no reactivation at all.

## How to run TLC

From this directory, with the toolchain described in
[how to run TLC](../README.md#how-to-run-tlc):

```bash
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -lncheck final -config ShardOwnership.cfg ShardOwnership.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -lncheck final -config ShardOwnershipRetention.cfg ShardOwnershipRetention.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCrdt.cfg ShardOwnershipCrdt.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -lncheck final -config ShardOwnershipCutover.cfg ShardOwnershipCutover.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -lncheck final -config ShardOwnershipFold.cfg ShardOwnershipFold.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipReuse.cfg ShardOwnershipReuse.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -lncheck final -config ShardOwnershipRangeDelete.cfg ShardOwnershipRangeDelete.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -lncheck final -config ShardOwnershipRangeDelete.Batch.cfg ShardOwnershipRangeDelete.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -lncheck final -config ShardOwnershipAdmission.cfg ShardOwnershipAdmission.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipAdmission.ThreeMoves.cfg ShardOwnershipAdmission.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipAdmission.WithoutStamps.cfg ShardOwnershipAdmission.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.Overlap.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.GivenUp.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.Snapshot.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.Range.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.RangeLagging.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.WayBack.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.ThereAgain.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.GivenBack.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.Divided.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.DividedOpens.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounter.DividedBack.cfg ShardOwnershipCounter.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.Overlap.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.GivenUp.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.Snapshot.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.Range.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.RangeLagging.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.WayBack.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.ThereAgain.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.GivenBack.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.Divided.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.DividedOpens.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.DividedBack.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.Removed.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config ShardOwnershipCounterBase.RemovedBack.cfg ShardOwnershipCounterBase.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config FoldComparison.cfg FoldComparison.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config FoldComparison.Gap.cfg FoldComparison.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config OfflineSnapshot.cfg OfflineSnapshot.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config CounterRangeDelete.cfg CounterRangeDelete.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 -config CounterRangeDelete.Merge.cfg CounterRangeDelete.tla
```

`-lncheck final` defers the liveness check to the end of the search, which is
how the CI gate runs it. A clean run ends with
`Model checking completed. No error has been found.` and reports the
distinct-state count in [Counts](#counts).

## Last checked

The modules were checked with tla2tools v1.7.4 on a Temurin 17 JDK, liveness
checked at the end, deadlock checking on, on a 16-core workstation, with two
TLC workers for `ShardOwnership` and four for the other five (wall clock
includes JVM start-up):

```
ShardOwnership:          100,666 distinct states, depth 26, clean, 1 min 32 s
ShardOwnershipRetention: 501,574 distinct states, clean (in CI)
ShardOwnershipCrdt:        1,573 distinct states, depth 11, clean, 2 s
ShardOwnershipCutover:     2,088 distinct states, depth 15, clean, 1 s
ShardOwnershipFold:    1,283,849 distinct states, clean (in CI)
ShardOwnershipReuse:         151 distinct states, depth 7, clean, 1 s
ShardOwnershipAdmission: 2,000,815 distinct states, clean, 10 min 42 s (in CI)
  ThreeMoves:         19,852,479 distinct states, clean, 9 min 19 s (in CI)
  WithoutStamps:       2,114,106 distinct states, clean, 51 s (in CI)
```

The current specifications are model-checked in CI by
`TlcModelCheckTests.The_base_specification_holds`.

## Counts

The modules' current totals. `SpecModuleDiscoveryTests` checks this table
against the manifests, and the other Formal gates check the manifests against
the specifications, the cfgs, the mutation catalogues, the refinement notes and
TLC's own state counts.

| Module | Invariants | Properties | Actions | Mutations | Behaviour rows | Distinct states |
|--------|------------|------------|---------|-----------|----------------|-----------------|
| `ShardOwnership` | 7 | 5 | 29 | 45 | 39 | 100,666 |
| `ShardOwnershipRetention` | 7 | 4 | 28 | 43 | 37 | 501,574 |
| `ShardOwnershipCrdt` | 2 | 0 | 10 | 10 | 10 | 1,573 |
| `ShardOwnershipCutover` | 3 | 1 | 14 | 15 | 16 | 2,088 |
| `ShardOwnershipFold` | 8 | 3 | 19 | 35 | 28 | 1,283,849 |
| `ShardOwnershipReuse` | 4 | 0 | 6 | 9 | 8 | 151 |
| `ShardOwnershipRangeDelete` | 7 | 1 | 22 | 39 | 28 | 1,327,368 |
| `ShardOwnershipCounter` | 7 | 1 | 21 | 42 | 27 | 116,183 |
| `ShardOwnershipCounterBase` | 9 | 0 | 22 | 38 | 29 | 54,415 |
| `ShardOwnershipAdmission` | 6 | 2 | 26 | 38 | 32 | 2,000,815 |
| `FoldComparison` | 4 | 1 | 14 | 29 | 17 | 19,264 |
| `OfflineSnapshot` | 5 | 1 | 30 | 34 | 34 | 814,752 |
| `CounterRangeDelete` | 5 | 0 | 12 | 20 | 15 | 8,879 |
