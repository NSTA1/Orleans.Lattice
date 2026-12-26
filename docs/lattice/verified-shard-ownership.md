---
agent_spec: "docs/agents/invariants.yaml"
---

# Verified Shard Ownership

Every read and write in Orleans.Lattice is routed to the one shard that owns its
key, and that owner moves: an adaptive [shard split](shard-splitting.md) moves a
slot to a new shard, a shard fold moves one back onto a neighbour, an
[online reshard](online-reshard.md) drives splits or folds until the tree has
the shards it needs, and an online resize copies the tree to a new
physical copy and moves the logical tree's alias onto it
([tree sizing](tree-sizing.md)), with an undo that moves it back. Routing
activations cache where keys live, and an [atomic write](atomic-writes.md)'s saga
stays bound to the physical copy it prepared on. Ownership is what keeps all of
that consistent: at every moment each key has exactly one place that answers for
it, and no move loses or resurrects a value.

This document describes the formal coverage of that ownership protocol: TLA+
modules checked by TLC, the pure cores production is routed through, and the
Coyote models that check those cores. It is an assurance document; the runtime
behaviour it protects is documented in the pages linked above.

## Scope

The coverage is of the **single-cluster** ownership protocol over a bounded
instance: two physical copies, two shards per copy, two keys, one split, one
reshard, one resize with its undo, one saga, one later write. What it covers,
and what it does not, is stated in the modules' refinement notes; the points a
reader is most likely to over-read are these.

- **Two modules, not one.** `ShardOwnership` checks who serves a key across
  split, fold, reshard, resize and undo, with stale routers and the saga's binding,
  under a transaction registry that always reports the saga's decision.
  `ShardOwnershipRetention` checks what the registry's retention (declining to
  report a decision, retiring its row), a late forwarded prepare and a leaf
  reactivation do to a saga bound across a split and a resize. A behaviour that
  needs a retention event together with a stale writer, a saga re-bind, a
  reshard, a refused flip, an undo before a flip, a write
  stamp that disagrees with real time or a migrated row is checked by **neither**
  module's CI gate. Their composition is clean in this instance: every action
  of both, `ShardOwnership`'s write stamps and migrated rows, and all their
  properties. It costs about nineteen minutes of TLC, which is why it is not
  a gate
  ([the seam](../../spec/shard-ownership/README.md#two-modules-and-the-seam-between-them)).
  A third module, `ShardOwnershipCrdt`, checks that the same moves join a
  CRDT-mode key's copies rather than overwrite them.
- **A shadow-cutover restore has its own module.** `ShardOwnershipCutover`
  checks an atomic write bound to the previous copy across a shadow-cutover
  restore and its revert. That move is not a resize, so the copy the write leaves
  mirrors nowhere. The write re-binds, and it discards the prepares it left on
  the previous copy before it decides (#4689, fixed).
- **Other alias moves are not modelled.** An explicit alias change and schema
  remediation move the alias too, and neither is covered here.
- **The reuse of a purged tree's id has its own module.** A router can still hold
  the purged tree's map when a new tree is created under the same id.
  `ShardOwnershipReuse` checks that every shard of the new tree refuses such a
  router before it writes anything (#6903, fixed). It assumes that every silo
  has that fix: while an older one is in the cluster, such a router is still served.
- **A shard fold is modelled twice.** In `ShardOwnership`, a fold, from
  over-split healing or a shrinking reshard, opens the split's shadow-write
  window and takes the split's own sweep, freeze and commit. Until #5125 the
  fold was left out because it shares that window, which is how a fold that
  skipped the sweep escaped the model; a standing mutation now reproduces it.
  `ShardOwnershipFold` checks the round trip: a slot a split moved away and a
  fold moves back onto the split's source, which still holds the slot in its
  seal and still holds the rows it had when the split moved it. Its drain
  resolves the survivor's old rows by last-writer-wins, and a row whose key the
  donor no longer holds is tombstoned before the survivor reclaims the slot
  (#5130, fixed). It also models the registry row a fold commits onto: the
  copy is an aliased tree's target, and a fold keyed by the copy's own id,
  which committed onto a row no router reads, is refused (#6083, fixed), and
  every fold committed onto the logical row is mirrored onto the copy's own
  row, which a router addressed by the copy reads (#6089, fixed). And it models what
  an atomic batch leaves on a shard that owns none of its keys, and what a scan and a
  later fold onto that shard make of it (#6990, #6991, fixed).
  `ShardOwnershipRetention` still models only the split.
- **Range deletes have a module of their own.** No shard refuses a range delete, so
  the rules that keep every other call right do not cover it.
  `ShardOwnershipRangeDelete` checks one beside two moves of a slot, together with
  what clients write after it and with tombstone compaction (#6962, #6963, #6974,
  #6976, #6978, #6981, #7067, all fixed). One of the writes can be an atomic batch that another cluster
  sent (#7065, fixed). It assumes that clocks agree; [consistency](consistency.md)
  names the one case where that matters.
- **An atomic batch beside a fold onto a sealed slot has a module of its own.**
  A survivor that gave a slot away refuses it until the fold ends, and used to refuse the
  batches on its keys too (#6987, fixed). `ShardOwnershipAdmission` checks that it can take
  the prepares of the fold it has admitted, and no others, and that a commit delivers its
  values to the shard their slot has moved to (#6991, fixed). It also checks that the
  clean-up of a fold spares a value that an open batch has just stored (#7001, fixed). It takes
  a batch to be over within an hour; [#7023](https://github.com/NSTA1/Orleans.Lattice/issues/7023)
  has the cases in which that does not hold.
- **A leaf that divides while its shard is folded has a module of its own.** The shard of
  `ShardOwnershipFold` has no leaves. `FoldComparison` checks that the clean-up at the end of a
  fold deletes no key that has just moved to a new leaf (#7098, fixed before any release).
- **An offline snapshot has a module of its own.** It locks its source, but a batch can still commit, and a leaf can
  divide or be loaded again. `OfflineSnapshot` checks that the copy has an atomic batch whole or not at all
  (#7108, #7111, fixed). It leaves out a batch that stays open for more than five seconds after the lock.
- **A counter that is deleted while it moves has a module of its own.** A copy that
  lacks an amount can be too old to have it, or the amount can have been deleted.
  `ShardOwnershipCounter` checks that no copy, no second reading of the log and no
  opening of a leaf brings a deleted amount back or loses an acknowledged one (#7036,
  #7050, #7061, #7077, #7079, #7080, all fixed). It follows one counter between two shards.
  Its copies do not say what had been deleted under them, as those of v10.6.0. Since
  #7049 a copy says so, and `ShardOwnershipCounterBase` checks the same promises for that, with
  the clean-up of deleted rows (#7049, #7053, #7064, #7078, all fixed). No module has copies of both kinds.
- **Cross-cluster replication is not modelled.** Unlike the
  [atomic-commit protocol](verified-atomic-commit.md#the-replicated-half), whose
  replicated half has its own module, shard ownership's has no formal artefact.
- **Where production has an open defect, the modules model the intended
  design.** Each such place has an issue and a standing mutation that
  reproduces production. A clean model run is a statement about the design once
  those fixes land, not about every released build.

## What is checked

| Property | Plain-language guarantee | Module |
|----------|--------------------------|--------|
| `UniqueOwner` | Any routing pair any router may hold, however stale, is either refused for a key or reaches that key's one owner. | `ShardOwnership` |
| `NoKeyLost` | The current owner holds every value acknowledged to a writer. | both |
| `NoResurrection` | No read returns a value older than one already acknowledged, through any routing pair. | both |
| `SagaBatchOnOneCopy` | A committed atomic write's prepared batch sits only on the copy it is bound to and the copy that copy mirrors into. | `ShardOwnership` |
| `AtomicOnOwner` | A fresh reader sees an atomic write's batch on every key or on none. | both |
| `OwnerMonotonic` | The value a fresh reader gets never moves backwards, except across an undo, which discards the resized copy's writes by contract ([consistency](consistency.md)). | both |
| `SplitCompletes`, `ReshardCompletes`, `ResizeCompletes`, `SagaCompletes` | Each operation that started finishes, under fair scheduling of the steps its coordinator takes on its own. | both, `ReshardCompletes` in `ShardOwnership` |
| `RoutingConverges` | Eventually the registry's own routing pair serves every key: no fence or redirect outlives the operation that set it. | `ShardOwnership` |
| `NoStrandedBucket` | A decided atomic write's prepared bucket on a copy that can still become the tree is eventually consumed. | `ShardOwnershipRetention` |
| `ReadableOnceComplete` | Once an atomic write has completed, no read of its keys is held back by a leftover shadow marker, also when it aborted and the registry no longer reports that (#7114, fixed). | `ShardOwnershipRetention` |
| `NoLiveBucketAfterForget` | No copy that can still become the tree keeps a prepared bucket of an atomic write the registry has forgotten. | `ShardOwnershipRetention` |
| `NoLostContribution` | A CRDT-mode key keeps every acknowledged contribution across a leaf split, a shard split and an online resize. | `ShardOwnershipCrdt` |
| `AtomicAcrossCutover` | No reader, fresh or stale, is served an atomic write's batch on one key and not the other across a shadow-cutover restore or its revert. | `ShardOwnershipCutover` |
| `CommittedBatchOnBoundCopy` | A committed atomic write holds prepared buckets only on the copy it is bound to: every copy it re-bound away from was discarded. | `ShardOwnershipCutover` |
| `SagaSettles` | An atomic write settles however a restore and its revert interleave with it. | `ShardOwnershipCutover` |
| `MigrationCompletes` | A split or a shard fold that opened its window finishes, across a fold back onto the split's source. | `ShardOwnershipFold`, which also checks `UniqueOwner`, `NoKeyLost`, `NoResurrection`, `AtomicOnOwner`, `OwnerMonotonic`, `SagaCompletes` and `RoutingConverges` across the round trip |
| `NoStrayRows` | A batch, a split and a fold leave no live row in view on a shard that neither owns its key nor is being given it. | `ShardOwnershipFold` |
| `DeletedKeyGone`, `NoOldValue`, `ScanShowsNoOldValue` | A key a range delete removed stays gone, and no older value comes back, by key or in a scan, however its slot moves. While two shards are being merged, a scan can still show the value of an atomic batch (#7069). | `ShardOwnershipRangeDelete`; `ShardOwnershipFold` checks the scan beside atomic batches |
| `WriteKept` | A write made after a range delete took effect is kept. | `ShardOwnershipRangeDelete` |
| `SlotStaysMoved` | A slot that has moved never goes back to a shard that has given it away, also if the coordinator of a split or merge stops and starts over (#7067). | `ShardOwnershipRangeDelete` |
| `DeleteSettles`, `CountedOnce` | A range delete ends, and counts a key once. The count can be wrong for a key whose slot moves meanwhile. | `ShardOwnershipRangeDelete` |
| `RunningFoldAccepts`, `AdmissionEnds` | A fold does not refuse the atomic writes on the keys it moves, and the permission for that ends with the fold. | `ShardOwnershipAdmission` |
| `CommittedBatchSeen`, `AcknowledgedKept`, `NothingLeftInView` | A committed batch is seen whole and is kept, and no other shard shows the key, whatever moves its slot meanwhile. | `ShardOwnershipAdmission` |
| `MoveEnds`, `BatchEnds` | A split or a fold ends, and so does an atomic write on a key it moves. | `ShardOwnershipAdmission` |
| `NoLiveKeyIsDeleted`, `EveryRowArrives`, `ForgottenKeysGo`, `MergeEnds` | A fold brings every key over and deletes only what the retiring shard has deleted, also while a leaf of that shard divides, and it ends. | `FoldComparison` |
| `WholeBatch`, `NewestIsCopied`, `OnlyTheCommitted`, `CommittedIsCopied`, `SnapshotEnds` | An offline snapshot has an atomic batch on all its keys or on none, has what was written or deleted before it, and ends. | `OfflineSnapshot` |
| `SeededInMap` | A call that a re-created tree refuses creates nothing on a shard outside the new tree's map. | `ShardOwnershipReuse`, which also checks `UniqueOwner` and `NoKeyLost` for the re-created tree |
| `DeletedStaysDeleted`, `OpeningBringsNothingBack`, `LogBringsNothingBack` | A deleted amount of a counter is not shown again, neither on the open leaf nor after it opens from a snapshot or from the whole log. | `ShardOwnershipCounter`, `ShardOwnershipCounterBase` |
| `IncreasesCount`, `OpeningLosesNothing`, `LogLosesNothing` | An acknowledged increase counts in the same three cases, unless a delete may have come after it. | `ShardOwnershipCounter`, `ShardOwnershipCounterBase` |
| `DivisionHandsOnTheCopy` | A new leaf knows of a counter what the leaf that divided knew. | `ShardOwnershipCounter` |
| `KindIsKnown`, `ClockIsNotBehind` | A leaf knows that a row it was given is a counter, and what it writes next is newer than the row. | `ShardOwnershipCounterBase` |

Every property has a mutation that breaks it: the full-bound clean control
holds and the targeted mutant fails. If the mutant cfg differs, the clean source
must also hold under that exact cfg and the same options. The controls check
TypeOK plus the named target; separate base/variant runs check their full cfgs.
A declared deadlock override adds a deadlock-on mutant control. See the
[controlled-experiment format](../../spec/atomic-commit/mutations/README.md#each-mutation-is-a-controlled-experiment-not-a-red-run).
Every action in
each module is perturbed by at least one mutation. All of them run in CI through
`TlcModelCheckTests`.

## Defects the coverage found

Writing the modules against production found defects that tests had not, each
filed and kept as a standing mutation: a split in flight across a resize
(#4452, fixed), an undo that let both copies serve (#4453, fixed), a mid-dispatch
re-bind that ignores the bound copy's mirror (#4454, fixed), an online snapshot that
drops prepared buckets (#4455, fixed), a split sweep that treats an undeterminable
registry answer as in flight (#4473, fixed), a saga that never completes once the
copy it is bound to is discarded by an undo (#4474, fixed) or, as an old copy,
purged (#4475, fixed), saga values installed at a stamp that overwrites a later
write (#4522, fixed), a
migration import dropped over a destination row the saga already resolved
(#4564, fixed), a shadow marker a leaf split strands on a sibling that never sees the
terminal (#4545, fixed), a late forward of an atomic write the registry has forgotten
left stranded (#4619, fixed), CRDT copies overwritten rather than joined by the
terminal's backstop, a split or a resize (#4611, #4613, #4618, all fixed), and,
found by the review of this coverage, a router that cached the old copy reading
empty and losing writes once that copy is purged (#4503, fixed). The cutover
module found one more: an atomic write that re-binds across a shadow-cutover
restore left its prepares on the previous copy, and a revert served them torn
(#4689, fixed). Extending the coverage to the shard fold found another: a fold
back onto the shard a split took the slot from discarded every write and delete
made since the split, and revived a key whose delete compaction had reaped
(#5130, fixed); the fold's missing retroactive sweep (#5125, fixed), found by a
chaos test, is a standing mutation there too. The modules' [README](../../spec/shard-ownership/README.md#defects-this-area-found)
maps each to its mutation.

## The cores production is routed through

Three ownership decisions that were inline in grains are extracted into pure,
dependency-free cores in the product assembly, and the grains call them, so the
artefact the models check is the artefact that runs:

| Core | Decision | Called from |
|------|----------|-------------|
| `ResizeFence` | Whether a fenced old copy admits a saga bound to it, and whether a failed alias flip lifts the fence | The shard root's write path, the resize coordinator |
| `SagaCopyBinding` | Whether the routing tier dispatches a bound saga's prepare, and whether the saga stays bound, re-binds or commits across an alias move | The routing tier behind `ILattice`, the atomic-write saga coordinator |
| `RoutingPairPublishGate` | Whether a routing lookup may publish the pair it read, given invalidations since it began | The routing tier behind `ILattice` |

Each core has unit tests, and each has a Coyote model (`ResizeFenceModel`,
`SagaCopyBindingModel`, `RoutingPairPublishModel`) with a fixed-design test and
companion guard tests that remove one rule and must find the violation it
prevents.

## Related

- [Verified Atomic-Commit](verified-atomic-commit.md) - the protocol whose
  sagas these modules bind to physical copies.
- [`spec/shard-ownership/`](../../spec/shard-ownership/README.md) - the modules,
  their refinement notes and mutation catalogues.
