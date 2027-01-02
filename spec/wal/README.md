# TLA+ specification of the WAL durability lifecycle

This directory holds the formal specification of the Orleans.Lattice
write-ahead log (WAL) under crash-anywhere recovery. It is part of epic #4430, the
deliverable of issue #4432 and its review remediation, issue #4433. It follows the
pattern the atomic-commit module set: a TLA+ design checked by TLC in CI, every
property and every action paired with a mutation that makes a property fire, a
refinement note mapping each construct to production and to detector tests, pure
cores in the product assembly, and a Coyote model that executes those cores.

## Modules

| Module | What it specifies |
|--------|-------------------|
| [`WalDurability.tla`](WalDurability.tla) | The leaf side, end to end: append, out-of-order flush and acknowledgement, a shared stream read through per-leaf READ positions, checkpoint persists that can fail, snapshot captures that can fail, durable materialiser pins, the GC trim floor and its block pins, and leaf and shard crashes at any step with recovery from a snapshot or cold; on the WAL side, abandoned flushes still in motion, a lost grain activation whose calls keep running, and the allocator's re-seed past them (#5799). |
| [`WalMove.tla`](WalMove.tla) | A shard move: a durable fence under a lease and the source activation's fence, quiesce, copy and switch, concurrent with appends, out-of-order flushes, a consumer, the GC, a shard crash and the loss of the move's coordinator. |
| [`WalPinRetirement.tla`](WalPinRetirement.tla) | The GC retiring orphaned materialiser pins - the bulk orphan sweep and the starvation drive, each taking a token per pin-store key, reading the leaf's durable row and removing through a fence as separate steps, two sweepers racing - against the leaf's fold, purge, discard and re-creation under the same grain id. See [below](#walpinretirement). |
| [`WalAppendEpoch.tla`](WalAppendEpoch.tla) | The append-epoch fence of the fenced live checkpoint advance (epic #5605): one leaf's activations claiming an epoch at a WAL partition in three steps - the epoch row's conditional write, the durable entry's max-merge and the in-memory raise that returns the claim head - the bump on a refusal, and the shard refusing a superseded or retired activation's append, against a WAL shard restart, another leaf's retirement and the leaf's three-step clear. The first module promoted from the design draft below. See [below](#walappendepoch). |
| [`WalHandOffFence.tla`](WalHandOffFence.tla) | The hand-off fence of the fenced live checkpoint advance (epic #5605): a foreign author's writes to a range the owner leaf owns - opened under the owner's durable marker, stamped at admission, and closed by a fence that re-claims the initiator's generation and records the allocator head - with point and batch writes, another shard's range-delete walk and rule 3's re-stamp, a WAL shard restart, and a hand-off in flight across the fence gate's opening. The second module promoted from the design draft. See [below](#walhandofffence). |
| [`WalRangeDeleteWindow.tla`](WalRangeDeleteWindow.tla) | One range-delete token for a burst of deletes (#6941): the shard's marker and the fence's own row read together, a shard that joins while the window is open, coalesced closes, a take-over of the fence by an older build that does not know the window, and `WalHandOffFence`'s bound over the view of both rows. See [below](#walrangedeletewindow). |
| [`WalReopenPastGap.tla`](WalReopenPastGap.tla) | A leaf that opens while an earlier append of its log partition is still open or was given up (#6979): the readable end and the highest stored offset, the replay to the one, the read past the gap to the other, an append that lands late, the checkpoint, the snapshot and a division that all stay below the gap, and a delete or a conditional write that first reads what the leaf owes (#7097). See [below](#walreopenpastgap). |
| [`WalDeleteOrder.tla`](WalDeleteOrder.tla) | Counter changes, plain writes, single and range deletes and a batch that overlap on one leaf (#7006, #7021, #7022, #7027, #7031, #7036, #7044, #7046, #7057, #7082), which is stopped at any moment and opens from its log. See [below](#waldeleteorder). |
| [`WalCarriedPrepares.tla`](WalCarriedPrepares.tla) | Batches whose prepares bring their stamp from another leaf, shard or cluster, and range deletes over their keys (#7006, #7043): what a leaf records of them, so that an opening from its log neither brings a deleted value back nor loses a later one. See [below](#walcarriedprepares). |
| [`WalBirthPosition.tla`](WalBirthPosition.tla) | When a leaf may open, and where it reads the log from (#7003, #7009): its birth position, where the log ended when its shard was born, half-saved snapshots, trims up to its pin, past it and while it reads, lost snapshots, operator rebuilds, and silos of an older build. See [below](#walbirthposition). |
| [`WalDivisionPosition.tla`](WalDivisionPosition.tla) | From where in the log the two halves of a divided leaf read on: a leaf names the end of the log only with a proof that it holds everything, also of its own failed writes (#7042, #7075, #5752). See [below](#waldivisionposition). |
| [`WalEmptyPin.tla`](WalEmptyPin.tla) | What the trim may take where a leaf holds nothing durable (#7051): the clock in the leaf's empty pin, writes with a new or an old stamp that are under way when it reports, snapshot saves that fail, hard stops, and the clock the leaf opens with after one (#7059, #7060). See [below](#walemptypin). |
| [`WalBatchAtBirth.tla`](WalBatchAtBirth.tla) | A leaf that a division bears while an atomic batch on one of its keys is undecided (#7091): the batch's prepare below its birth, which no pin of the leaf keeps, trims, half-saved openings, the end of the batch, and a silo of v10.6.0. See [below](#walbatchatbirth). |
| [`WalWaitingValue.tla`](WalWaitingValue.tla) | A batch's plain value or delete that is open while its key moves on from leaf to leaf (#7131): which of the changes that are over the new leaf passes over in the log, and which it takes in again because the value needs them. See [below](#walwaitingvalue). |
| [`WalBatchDeletes.tla`](WalBatchDeletes.tla) | Atomic batches that delete a counter, set or map which other batches change (#7162): their ends in any order, writes and ordinary deletes between them, snapshots, openings, a leaf that reads its log again, and a key that moves to another leaf. See [below](#walbatchdeletes). |
| [`WalCopiedRow.tla`](WalCopiedRow.tla) | A key that a resize or a shard move copies while atomic batches are open on it (#7131): what is passed on, the sweep of the older batches, a page that is late, the ends on both sides, and openings of the copy. See [below](#walcopiedrow). |
| [`WalPositionBeyondEnd.tla`](WalPositionBeyondEnd.tla) | A leaf whose stored position lies beyond the end of its log (#7037), as an online resize of v10.6.0 could leave it (#7034): how it finds out, the correction of its pin, snapshot and row in three steps, stops between them, trims, and values that only the snapshot has. See [below](#walpositionbeyondend). |
| [`WalRoutingFloor.tla`](WalRoutingFloor.tla) | The routing floor of the fenced live checkpoint advance (epic #5605): a tree's purge and re-creation keeping every write the purged incarnation admitted below the close the re-created incarnation's first initialisation records, and every live shard root's routing generation above its own floor - the per-initiator floors in the row and at the WAL, the claim where a floor is checked, the seam retry that never re-stamps (#5705), and the re-seed catch-up after a purge that finished on 10.2.0 (#5716). The third module promoted from the design draft. See [below](#walroutingfloor). |
| [`WalBulkSwitch.tla`](WalBulkSwitch.tla) | The bulk switch of the fenced live checkpoint advance: a bulk append's leaf born from the old rightmost leaf's range - the birth hint stored with the switch's open token, the heads each chunk reads and the fence that folds its completed switches, the drain before the narrow, and the relocation of the rows the range held (copy, deliver, drop) - against a crash of the shard root, a drain past its deadline and a foreign record of the range the old leaf replays, with the hint capped at its read frontier. See [below](#walbulkswitch). |
| [`WalLiveAdvanceCore.tla`](WalLiveAdvanceCore.tla) | The core of the same live advance: when a leaf's activation is armed to advance its read position over its own applied appends without reading the WAL - its raised claim, its replay to the claim head and to the last close's heads, no open or uninitialised marker, every reported unstamped append read, every own append applied - and the shared snapshot and GC trim that follow, with the other promoted modules' guarantees as environment constraints. The sink of their assume-guarantee graph. See [below](#walliveadvancecore). |
| [`DeferredReplayWork.tla`](DeferredReplayWork.tla) | What a leaf's replay may defer and who holds it until it is applied (#6964): two partitions, a commit and a range delete that wait until both are read, the leaf's row that records them, a snapshot that claims past them, failed row writes, lost replies, a crash at any step, a replay that is interrupted and runs again in the same activation, an opening that skips its shard's commits (#7005), and a projection rebuild beside a drive. See [below](#deferredreplaywork). |
| [`WalLiveAdvanceComposite.tla`](WalLiveAdvanceComposite.tla) | The interface check of the five promoted modules: every producer guarantee, copied from its module, as a step constraint, and every assumption the hand-off, routing-floor and core modules make of it as an edge invariant, over the contract's vocabulary at minimal constants. A step the guarantees allow and an assumption forbids is an interface mismatch. See [below](#walliveadvancecomposite). |

They are separate modules because a move touches none of the leaf state, pin
retirement only the leaf's lifecycle, not its replay, and the append-epoch fence
only which activation may append, not what it reads, the hand-off fence only
which foreign records the owner's marker bounds, and the routing floor only the purge's
rows and generations, not a leaf's epochs, and the live-advance core only the advance
over a leaf's own appends, taking the fences as given, and the deferred work only
what a replay of several partitions cannot apply yet, which `WalDurability`, with its
one partition, does not have. Keeping each out of
`WalDurability` keeps that module small enough to check its liveness properties
exhaustively within the TLC budget.

## Design drafts

`design/` holds a draft that is not a module: `design/WalLiveAdvance.tla`, its
variant configurations and its `design/mutations/` model the fenced redesign of the
live checkpoint advance (issues #5572, #5593, epic #5605), described in
[`design/LiveAdvanceDesign.md`](design/LiveAdvanceDesign.md). Module discovery reads
only top-level `.tla` files, so no TLC case runs the draft. It has been promoted as five
focused modules with an acyclic assume-guarantee graph,
[`LiveAdvanceInterface.md`](LiveAdvanceInterface.md): [`WalAppendEpoch`](#walappendepoch),
[`WalHandOffFence`](#walhandofffence), [`WalRoutingFloor`](#walroutingfloor),
[`WalBulkSwitch`](#walbulkswitch) and [`WalLiveAdvanceCore`](#walliveadvancecore). Those
modules, with the composite interface check that composes them (#5774), are the CI
authority for the live advance. The draft and its configurations stay as local evidence,
and its mutations as the record each module took its own from.

## Counts

| Module | Invariants | Properties | Actions | Mutations | Behaviour rows | Distinct states |
|--------|------------|------------|---------|-----------|----------------|-----------------|
| `WalDurability` | 15 | 6 | 33 | 59 | 51 | 420,733 |
| `WalMove` | 5 | 2 | 13 | 18 | 18 | 1,617 |
| `WalPinRetirement` | 3 | 3 | 25 | 31 | 30 | 284,019 |
| `WalAppendEpoch` | 5 | 0 | 17 | 23 | 20 | 150,706 |
| `WalHandOffFence` | 6 | 1 | 37 | 48 | 42 | 8,826 |
| `WalRangeDeleteWindow` | 5 | 0 | 25 | 29 | 28 | 53,317 |
| `WalReopenPastGap` | 7 | 3 | 20 | 25 | 28 | 2,629,509 |
| `WalDeleteOrder` | 4 | 0 | 23 | 50 | 25 | 207,807 |
| `WalCarriedPrepares` | 5 | 0 | 12 | 19 | 15 | 2,724,664 |
| `WalBirthPosition` | 7 | 0 | 20 | 44 | 25 | 9,830,984 |
| `WalDivisionPosition` | 3 | 2 | 10 | 19 | 13 | 1,097,664 |
| `WalEmptyPin` | 4 | 0 | 11 | 15 | 13 | 18,599,402 |
| `WalBatchAtBirth` | 5 | 0 | 17 | 26 | 20 | 19,509 |
| `WalWaitingValue` | 3 | 0 | 9 | 14 | 10 | 106,383 |
| `WalBatchDeletes` | 3 | 0 | 12 | 23 | 13 | 56,511 |
| `WalCopiedRow` | 4 | 0 | 11 | 15 | 13 | 745,194 |
| `WalPositionBeyondEnd` | 5 | 0 | 16 | 20 | 19 | 350,122 |
| `WalRoutingFloor` | 3 | 1 | 14 | 21 | 16 | 28,956 |
| `WalBulkSwitch` | 9 | 1 | 23 | 34 | 31 | 6,925,482 |
| `WalLiveAdvanceCore` | 18 | 2 | 59 | 138 | 77 | 2,021,047 |
| `WalLiveAdvanceComposite` | 16 | 0 | 19 | 36 | 18 | 402,394 |
| `DeferredReplayWork` | 6 | 1 | 21 | 31 | 26 | 4,136,230 |

`Actions` counts the disjuncts of `Next`, including the non-behavioural `Stutter`
of `WalMove`, `WalAppendEpoch`, `WalHandOffFence`, `WalRoutingFloor`, `WalBulkSwitch` and `WalLiveAdvanceCore`. `Behaviour rows` counts the action rows of the
module's refinement note, excluding non-behavioural actions, plus its property rows. `Distinct states` is
TLC's count for the module's own cfg. `WalDurability` searches to depth 35 and
`WalMove` to depth 16, with tla2tools v1.7.4. `WalAppendEpoch` searches to depth
25, and its `WideEpochs` variant finds 495,810 distinct states to depth 26.
`WalHandOffFence` searches to depth 19, and its `WideWindows` variant finds 47,000
distinct states to depth 23; its `StaleDonor`, `StaleDonorPreArm` and `StaleDonorRearmRace`
variants (#5841, #5840 S4) find 574,540, 2,651,431 and 64,825, its `StaleDonorDonorFence`
variant (#5839) 2,294,406 and its `DeferredClose` variant (#5839) 3,836. `WalRoutingFloor` searches to depth 15, and its
`WideGenerations` variant finds 65,151 distinct states.
`WalLiveAdvanceCore` searches to depth 25; its variants find 3,052,664 (`Restart`,
depth 26), 3,373,761 (`GateFlip`, depth 25), 3,693,715 (`Recreate`, depth 26),
4,638,713 (`RecreateSurvivor`, depth 26), 1,622,161 (`RecreateSurvivorMixed`, depth 25)
and 1,114,185 (`Bulk`, depth 25) distinct states, and its lazy-arm variants 1,021,427
(`KeyMove`), 2,262,022 (`PreArmRestart`), 2,511,745 (`PreArmBulk`), 2,631,557
(`PreArmRecreate`) and 490,073 (`PreArmGateFlip`). Its claimless-advance variants (#5837)
find 4,680,662 (`Free`), 2,386,428 (`FreeKeyMove`), 3,562,343 (`FreeSplitHint`),
2,146,154 (`FreeSplitBirth`), 428,890 (`FreeSplitLink`), 892,259 (`FreeLatch`), 707,726
(`FreeOrphan`), 3,855,129 (`FreeRestart`), 477,300 (`FreeRestartKeyMove`), 1,715,417
(`FreeRecreate`), 4,908,025 (`FreeRecreateSurvivor`), 3,309,965 (`FreeBulk`), 1,904,304
(`FreeGateFlip`), 4,217,142 (`FreeFwdExclusion`), 821,800 (`FreeTagEvict`), 1,795,034
(`FreeReforward`), 1,993,821 (`FreeChainEvict`), 3,045,174 (`FreeOrphanEvict`), 1,032,584
(`FreeForwardIn`), 712,124 (`FreeEpochOnly`), 1,159,405 (`FreeSplitView`), 1,056,232
(`FreeOtherLinkRaise`), 8,791 (`FreeKeyFilter`) and 24,397 (`FreeReportFetch`).
`WalDeleteOrder`'s variants find 1,610,766 (`BatchSnapshot`), 1,276,521 (`Batches`), 70,480 (`Copies`), 1,223,411
(`EarlyCommits`), 1,148,847 (`Elsewhere`), 57,479 (`LateEnds`), 2,609,706 (`LateRecord`), 954,899 (`LateSnapshot`), 93,368 (`OldRecord`), 330,914 (`OldSnapshot`), 628,010
(`OnTheWay`) and 1,695,141 (`RouterStamp`) distinct states.
`WalCarriedPrepares`'s `Two` variant finds 1,756,108. `WalBatchDeletes`'s variants find 367,155 (`EarlyEnd`), 25,806
(`EarlyEndMovedRow`), 120,884 (`FourCalls`), 1,193,507 (`FourCallsSnapshot`), 424,462 (`LaggingSnapshot`) and 394,161 (`MovedRow`).
`WalCopiedRow`'s variants find 665,840 (`Resize`) and 45,809 (`TwoDirectCalls`).
`WalBulkSwitch` searches to depth 31, and its `Skip` variant finds 650,328 distinct
states to depth 32.
`WalLiveAdvanceComposite`'s actions are non-behavioural interface steps, which the five
modules map to production, except the three WAL shard checks its edges rest on.

`WalDurability` has a two-fault variant configuration, `WalDurability.TwoFaults.cfg`
(see "Variant configurations" in [`../README.md`](../README.md)). It checks every
invariant and all four action properties with a budget of two faults instead of one:
3,240,231 distinct states to depth 42. The liveness properties stay at one fault,
because at two the full configuration is far past the TLC budget.

Its second variant, `WalDurability.SnapshotLoss.cfg`, lets the environment destroy a
leaf's durable snapshot (`SnapshotVanish`, issue #4634) or its state row
(`LeafRowVanish`, issue #4654), and the operator purge the tree (`PurgeClear`), at two
faults so a snapshot and a row can both vanish. It turns abandoned flushes and
activation loss off to stay within the TLC budget (see the refinement note's
classification). Destroyed data is outside the durability
properties by construction, so it checks the properties that say the loss is never
silent - `ReadPositionHonest` above all, carved out only for the writes a purge
deleted (issue #4700) - with the other safety invariants that still apply: 5,070,839
distinct states to depth 42. A purge marks a leaf before clearing it, and recovery re-creates only
a marked leaf (`MarkPurge`, `PurgeClear`, `Recover`); the lifecycle resumes once
recovery has reset every marker.

Its `WalDurability.CrossSilo.cfg` variant lets a lost activation's successor be on
another silo, which cannot see its predecessor's abandoned calls still in motion
(issue #5799), and whose predecessor's late batches land through that silo's own
provider instance, held off the successor's batches by the TAIL commit fence (issue
#5810) and by the successor's re-stamp of `TAIL` on recovery (issue #5825): every
invariant and all four action properties, 1,954,533 distinct states to depth 35. The base keeps such moves off, because with them its liveness check would
pass the TLC budget.

Its `WalDurability.Rebuild.cfg` variant lets an operator rebuild a leaf's projection
at any step (`Rebuild`, `RebuildPersisted`, `RebuildEnded`, issue #6961), without
faults. Between emptying the projection and its end, the activation still takes
writes, is driven over the log and publishes pins, and it must neither capture a
snapshot nor release a pin. The variant turns abandoned flushes and activation loss
off to stay within the TLC budget, and checks every invariant and all four action
properties: 2,031,060 distinct states.

The `WalDurability.WarmLeaf.cfg` variant checks every property without faults:
17,041 distinct states to depth 28. Replay requires a scheduled request, consumed
by each bounded read slice; foreground writes cannot arm it. Weak fairness belongs
to the timer/GC scheduling trigger and then the requested read, assuming eventual
admission and responsive storage. The #3314 mutation
`ReclamationEventuallyAdvancesWarmLeafNeedsCheckpoint` reproduces the circular
birth-time registration gate: a warm foreground-only leaf needs a checkpoint
before its timer can schedule the read that earns that checkpoint. The production
regression uses the actual timer, loads accepted snapshot coverage and performs
real GC without deactivation or checkpoint hints.

`WalMove` has one too, `WalMove.TwoMoves.cfg`: two moves of the same stream, each
with its own coordinator, so one can take over the other's lapsed fence while the
other is still copying. It checks every property, safety and liveness: 16,225
distinct states to depth 21, about fifteen seconds on two workers.

## Files

| File | What it is |
|------|-----------|
| `WalDurability.tla` / `.cfg` / `.manifest.json` | The leaf-lifecycle module, its TLC model and its manifest. |
| `WalDurability.WarmLeaf.cfg` | Permanently active leaves, with no faults and all safety and liveness properties. |
| `WalDurability.TwoFaults.cfg` | The same module checked against its safety properties at two faults. |
| `WalDurability.SnapshotLoss.cfg` | Snapshot and state-row loss and an operator purge, at two faults, checked against the safety properties that still apply. |
| `WalDurability.CrossSilo.cfg` | A lost WAL shard activation whose successor is on another silo, checked against every invariant and the action properties. |
| `WalDurability.Rebuild.cfg` | An operator's projection rebuild at any step, checked against every invariant and the action properties. |
| [`mutations/`](mutations/) | One or more deliberate defects per property and per action of `WalDurability`. |
| [`Refinement.md`](Refinement.md) | `WalDurability` mapped to production: variables, actions, properties, detectors, classification and gaps. |
| `WalMove.tla` / `.cfg` / `.manifest.json` | The move module, its TLC model and its manifest. |
| `WalMove.TwoMoves.cfg` | The move module with two moves contending for the stream, checked with every property. |
| [`move-mutations/`](move-mutations/) | One or more deliberate defects per property and per action of `WalMove`. |
| [`MoveRefinement.md`](MoveRefinement.md) | `WalMove` mapped to production. |
| `WalPinRetirement.tla` / `.cfg` / `.manifest.json` | The pin-retirement module, its TLC model and its manifest. |
| `WalPinRetirement.OneFault.cfg` | The pin-retirement module with one environment fault, checked against every safety property. |
| `WalPinRetirement.TwoSweepers.cfg` | The pin-retirement module with a second orphan sweeper racing the first and the drive, checked against every safety property. |
| [`pin-retirement-mutations/`](pin-retirement-mutations/) | One or more deliberate defects per property and per action of `WalPinRetirement`. |
| [`PinRetirementRefinement.md`](PinRetirementRefinement.md) | `WalPinRetirement` mapped to production. |
| [`perturbations/`](perturbations/README.md) | Production perturbations for `WalPinRetirement`'s detectors. |
| `DeferredReplayWork.tla` / `.cfg` / `.manifest.json` | The deferred-work module, its TLC model and its manifest. |
| `DeferredReplayWork.OlderStore.cfg` | The deferred-work module with a snapshot store on an older silo, which drops the names of the missing records, checked with every property. |
| [`deferred-replay-mutations/`](deferred-replay-mutations/) | One or more deliberate defects per property and per action of `DeferredReplayWork`. |
| [`DeferredReplayWorkRefinement.md`](DeferredReplayWorkRefinement.md) | `DeferredReplayWork` mapped to production. |
| `WalAppendEpoch.tla` / `.cfg` / `.manifest.json` | The append-epoch fence module, its TLC model and its manifest. |
| `WalAppendEpoch.WideEpochs.cfg` | The append-epoch fence module with epochs up to 4, checked against every invariant. |
| `LiveAdvanceInterface.md` | The assume-guarantee contract between the five live-advance modules (`WalAppendEpoch` and the four that follow): the graph, the shared vocabulary, each guarantee and what the core assumes. |
| [`append-epoch-mutations/`](append-epoch-mutations/) | One or more deliberate defects per property and per action of `WalAppendEpoch`. |
| [`AppendEpochRefinement.md`](AppendEpochRefinement.md) | `WalAppendEpoch` mapped to production, and the interface the other promoted modules assume. |
| `WalHandOffFence.tla` / `.cfg` / `.manifest.json` | The hand-off fence module, its TLC model and its manifest. |
| `WalHandOffFence.WideWindows.cfg` | The hand-off fence module with four offsets, generations up to 4 and three windows, checked against every invariant and the action property. |
| `WalHandOffFence.StaleDonor.cfg`, `.StaleDonorPreArm.cfg`, `.StaleDonorRearmRace.cfg`, `.StaleDonorDonorFence.cfg` | The stale duplicate donor of #5841 under today's eager arm, under #5833's pre-arm, with the live donor's re-arm race, and under #5837's rule S donor fence (#5839), each checked against every invariant and the action property. |
| `WalHandOffFence.DeferredClose.cfg` | The lazy key-moving close under pre-arm (#5839), checked against every invariant and the action property. |
| `WalBulkSwitch.Skip.cfg` | The bulk switch module on a never-written shard (#5812, B2): no root when the load begins, an unstamped seed, and a batch write that may seed a root mid-load, checked against every invariant. |
| [`handoff-fence-mutations/`](handoff-fence-mutations/) | One or more deliberate defects per property and per action of `WalHandOffFence`. |
| `WalRangeDeleteWindow.tla` / `.cfg` / `.manifest.json` | The range-delete window module, its TLC model and its manifest. |
| `WalRangeDeleteWindow.OldFence.cfg`, `.OldFenceAndBack.cfg` | The window module with one take-over of the fence by either build, and with two, checked against every invariant. |
| [`range-delete-window-mutations/`](range-delete-window-mutations/) | One or more deliberate defects per property and per action of `WalRangeDeleteWindow`. |
| [`RangeDeleteWindowRefinement.md`](RangeDeleteWindowRefinement.md) | `WalRangeDeleteWindow` mapped to production. |
| `WalReopenPastGap.tla` / `.cfg` / `.manifest.json` | The reopening module, its TLC model and its manifest. |
| [`reopen-past-gap-mutations/`](reopen-past-gap-mutations/) | One or more deliberate defects per property and per action of `WalReopenPastGap`. |
| [`ReopenPastGapRefinement.md`](ReopenPastGapRefinement.md) | `WalReopenPastGap` mapped to production. |
| `WalDeleteOrder.tla` / `.cfg` / `.manifest.json` | The delete order module, its TLC model and its manifest. |
| `WalDeleteOrder.BatchSnapshot.cfg` / `.Batches.cfg` / `.Copies.cfg` / `.EarlyCommits.cfg` / `.Elsewhere.cfg` / `.LateEnds.cfg` / `.LateRecord.cfg` / `.LateSnapshot.cfg` / `.OldRecord.cfg` / `.OldSnapshot.cfg` / `.OnTheWay.cfg` / `.RouterStamp.cfg` | The same with batches and a snapshot, with batches alone, with a prepare that a shard split logs a second time, with commits that an opening applies before it has read every delete, with values and range deletes from another shard or region, with batches that reads show before their end arrives, with a change that lands in the log late, the same with a snapshot, with a range delete that v10.6.0 has logged, with a snapshot of an older build, with a range delete that is on its way while the counter changes, and with deletes that bring an older stamp along. |
| [`delete-order-mutations/`](delete-order-mutations/) | One or more deliberate defects per property and per action of `WalDeleteOrder`. |
| [`DeleteOrderRefinement.md`](DeleteOrderRefinement.md) | `WalDeleteOrder` mapped to production. |
| `WalCarriedPrepares.tla` / `.cfg` / `.manifest.json` | The carried prepares module, its TLC model and its manifest. |
| `WalCarriedPrepares.Two.cfg` | The same with two range deletes, over plain values only. |
| [`carried-prepare-mutations/`](carried-prepare-mutations/) | One or more deliberate defects per property and per action of `WalCarriedPrepares`. |
| [`CarriedPreparesRefinement.md`](CarriedPreparesRefinement.md) | `WalCarriedPrepares` mapped to production. |
| `WalBirthPosition.tla` / `.cfg` / `.manifest.json` | The birth position module, its TLC model and its manifest. |
| [`birth-position-mutations/`](birth-position-mutations/) | One or more deliberate defects per property and per action of `WalBirthPosition`. |
| [`BirthPositionRefinement.md`](BirthPositionRefinement.md) | `WalBirthPosition` mapped to production. |
| `WalDivisionPosition.tla` / `.cfg` / `.manifest.json` | The division position module, its TLC model and its manifest. |
| [`division-position-mutations/`](division-position-mutations/) | One or more deliberate defects per property and per action of `WalDivisionPosition`. |
| [`DivisionPositionRefinement.md`](DivisionPositionRefinement.md) | `WalDivisionPosition` mapped to production. |
| `WalEmptyPin.tla` / `.cfg` / `.manifest.json` | The empty-pin module, its TLC model and its manifest. |
| [`mutations-empty-pin/`](mutations-empty-pin/) | One or more deliberate defects per property and per action of `WalEmptyPin`. |
| [`EmptyPinRefinement.md`](EmptyPinRefinement.md) | `WalEmptyPin` mapped to production. |
| `WalBatchAtBirth.tla` / `.cfg` / `.manifest.json` | The module of a leaf born beside an undecided batch, its TLC model and its manifest. |
| [`batch-at-birth-mutations/`](batch-at-birth-mutations/) | One or more deliberate defects per property and per action of `WalBatchAtBirth`. |
| [`BatchAtBirthRefinement.md`](BatchAtBirthRefinement.md) | `WalBatchAtBirth` mapped to production. |
| `WalWaitingValue.tla` / `.cfg` / `.manifest.json` | The module of a value that waits while its key moves, its TLC model and its manifest. |
| [`waiting-value-mutations/`](waiting-value-mutations/) | One or more deliberate defects per property and per action of `WalWaitingValue`. |
| [`WaitingValueRefinement.md`](WaitingValueRefinement.md) | `WalWaitingValue` mapped to production. |
| `WalBatchDeletes.tla` / `.cfg` / `.manifest.json` | The module of atomic batches that delete, its TLC model with six variant configurations, and its manifest. |
| [`batch-deletes-mutations/`](batch-deletes-mutations/) | One or more deliberate defects per property and per action of `WalBatchDeletes`. |
| [`BatchDeletesRefinement.md`](BatchDeletesRefinement.md) | `WalBatchDeletes` mapped to production. |
| `WalCopiedRow.tla` / `.cfg` / `.manifest.json` | The module of a key that is copied beside open batches, its TLC model with two variant configurations, and its manifest. |
| [`copied-row-mutations/`](copied-row-mutations/) | One or more deliberate defects per property and per action of `WalCopiedRow`. |
| [`CopiedRowRefinement.md`](CopiedRowRefinement.md) | `WalCopiedRow` mapped to production. |
| `WalPositionBeyondEnd.tla` / `.cfg` / `.manifest.json` | The module of positions beyond the end of the log, its TLC model and its manifest. |
| [`position-beyond-end-mutations/`](position-beyond-end-mutations/) | One or more deliberate defects per property and per action of `WalPositionBeyondEnd`. |
| [`PositionBeyondEndRefinement.md`](PositionBeyondEndRefinement.md) | `WalPositionBeyondEnd` mapped to production. |
| `WalRoutingFloor.tla` / `.cfg` / `.manifest.json` | The routing-floor module, its TLC model and its manifest. |
| `WalRoutingFloor.WideGenerations.cfg` | The routing-floor module with the purged incarnation's generations up to 3, checked against every invariant and the action property. |
| [`routing-floor-mutations/`](routing-floor-mutations/) | One or more deliberate defects per property and per action of `WalRoutingFloor`. |
| [`RoutingFloorRefinement.md`](RoutingFloorRefinement.md) | `WalRoutingFloor` mapped to production, and its interface. |
| `WalLiveAdvanceCore.tla` / `.cfg` / `.manifest.json` | The live-advance core module, its TLC model and its manifest. |
| `WalLiveAdvanceCore.Restart.cfg` | The live-advance core with a WAL shard restart, checked against `TypeOK` and the four safety guarantees. |
| `WalLiveAdvanceCore.GateFlip.cfg` | The live-advance core with own unstamped appends by any running activation, checked against `TypeOK` and the four safety guarantees. |
| `WalLiveAdvanceCore.Recreate.cfg` | The live-advance core with the tree purged and re-created, a straddler and the first initialisation, for purges that find the born activation claimed, checked against `TypeOK` and the four safety guarantees. |
| `WalLiveAdvanceCore.RecreateSurvivor.cfg` | The same purge for purges that find the born activation unclaimed, which may then claim as the re-created incarnation's, without the 10.2.0 silo, checked against `TypeOK` and the four safety guarantees. |
| `WalLiveAdvanceCore.RecreateSurvivorMixed.cfg` | The unclaimed-survivor purge with the 10.2.0 silo and no hand-off window, checked against `TypeOK` and the four safety guarantees. |
| `WalLiveAdvanceCore.Bulk.cfg` | The live-advance core with a bulk-born leaf, checked against `TypeOK`, the four safety guarantees and `NewbornPinEventuallyUsable`. |
| `WalLiveAdvanceCore.KeyMove.cfg`, `.PreArmRestart.cfg`, `.PreArmBulk.cfg`, `.PreArmRecreate.cfg`, `.PreArmGateFlip.cfg` | The lazy arm (#5833) with a key-moving close, a WAL shard restart, a bulk-born leaf, the purge, or own unstamped appends. `KeyMove` and `PreArmBulk` also check `NewbornPinEventuallyUsable`. |
| `WalLiveAdvanceCore.Free*.cfg` | The claimless advance (#5837), twenty-four variants; the refinement note's property classification tables what each adds. |
| [`live-advance-core-mutations/`](live-advance-core-mutations/) | One or more deliberate defects per property and per action of `WalLiveAdvanceCore`, and one weakening of each assumption it takes. |
| [`LiveAdvanceCoreRefinement.md`](LiveAdvanceCoreRefinement.md) | `WalLiveAdvanceCore` mapped to production, and its interface: each assumption with the guarantee and module that discharge it. |
| [`HandOffFenceRefinement.md`](HandOffFenceRefinement.md) | `WalHandOffFence` mapped to production, and its interface: E's entry check assumed, `HandOffBound`, `AbsentMarkerHolds`, `CloseHeadMonotone` and `DeferredHeadAtRaisedGeneration` guaranteed. |
| `WalBulkSwitch.tla` / `.cfg` / `.manifest.json` | The bulk switch module, its TLC model and its manifest. |
| [`bulk-switch-mutations/`](bulk-switch-mutations/) | One or more deliberate defects per property and per action of `WalBulkSwitch`. |
| [`BulkSwitchRefinement.md`](BulkSwitchRefinement.md) | `WalBulkSwitch` mapped to production, and its interface. |
| `WalLiveAdvanceComposite.tla` / `.cfg` / `.manifest.json` | The interface check of the five promoted modules, its TLC model and its manifest. |
| [`composite-mutations/`](composite-mutations/) | For each edge invariant, a witness that a step of its kind is reachable, and a weakening of each guarantee it relies on. |
| [`LiveAdvanceCompositeRefinement.md`](LiveAdvanceCompositeRefinement.md) | `WalLiveAdvanceComposite`'s edges, each copied guarantee and assumption with its source, its scope cuts and its open findings. |

## Properties checked

`WalDurability`:

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `AckedWriteDurable` | Invariant | Every acknowledged write is recoverable by its owner from its durable snapshot and the readable WAL. |
| `TrimCoveredBySnapshot` | Invariant | The GC never trims an acknowledged write its owner's durable snapshot does not hold. |
| `ReadPositionHonest` | Invariant | An active leaf's read position never passes an acknowledged write it owns and does not hold. |
| `LogPrefixApplied` | Invariant | No entry becomes readable below a reader's position: every readable entry a leaf owns at or below its read position is in its projection, acknowledged or not. |
| `ClearRecorded` | Invariant | Every leaf a purge cleared keeps its own purge marker until recovery re-creates it. |
| `ShippingNeverSkips` | Invariant | No reader passes an offset still in flight. |
| `OffsetContiguity` | Invariant | No acknowledged offset is reissued. |
| `AckedOccupies` | Invariant | An acknowledged write keeps its offset while it is stored: no late-landing abandoned call or reissue displaces it. |
| `AllocatorAboveOrphans` | Invariant | The allocator never hands out an offset at or below an abandoned call still in motion that the shard's activation can see. |
| `OffsetWrittenOnce` | Invariant | No offset is written twice: two batches with different start offsets never both hold one. |
| `GuardCoversFence` | Invariant | While an instance's view of `TAIL` is current and no re-seed is pending, its allocator is above `TAIL`. |
| `RecoveryNeverFallsOffLog` | Invariant | No leaf ever latches `LeafProjectionStaleException`. |
| `PersistedBeliefHonest` | Invariant | A leaf's belief about its persisted checkpoint is what storage holds, or the anchor it started from. |
| `ReleaseBackedBySnapshot` | Invariant | Every trim entitlement the pin store has published is backed by the leaf's durable snapshot coverage. |
| `SnapshotCoverageMonotonic` | Action | Durable snapshot coverage never regresses. |
| `PublishedPinWithinPersistedBelief` | Action | A newly published pin never exceeds the persisted checkpoint. |
| `TailMonotone` | Action | The store's `TAIL` row never regresses. |
| `RecoverNeverInsideCommitted` | Action | A re-seeded allocator never hands out an offset a committed batch holds. |
| `EveryAckedWriteMaterialised` | Liveness | Every acknowledged write is eventually held by its owner's projection. |
| `ReclamationEventuallyAdvances` | Liveness | Everything appended is eventually reclaimed from storage, and no append or abandoned call is left outstanding. |

`WalMove`:

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `MovedStreamKeepsAckedWrites` | Invariant | A move never loses an acknowledged write. |
| `CopyTakenQuiesced` | Invariant | While the move holds its fence, a copied stream has nothing in flight. |
| `ReaderNeverPassesHole` | Invariant | The consumer never passes an append still in flight. |
| `AllocatorNeverReissues` | Invariant | A recovered allocator never reissues an acknowledged offset. |
| `StreamEventuallyComplete` | Liveness | A move's fence is always eventually lowered. |
| `FenceEventuallyReleased` | Liveness | A durable fence is never held for ever, even once its coordinator is lost. |

## Defects this specification found

Building the model against production surfaced four durability defects. Each was
reproduced against the real `BPlusLeafGrain` before it was filed (except #4467,
found in source by the fix session and reproduced only by the model). The model
specifies the INTENDED design for each, and a mutation reproduced production's
behaviour so the property kept firing on it until the fix landed. All four are
fixed, and those mutations are ordinary regression checks:

| Issue | Defect | Mutation |
|-------|--------|----------|
| #4450 | A snapshot that fails to load falls through to a cold replay of a WAL trimmed under its coverage; the leaf comes up silently missing acknowledged writes. **Fixed by #4470**: the replay now fails closed. | `ReadPositionHonestLoadFailureColdReplays` |
| #4451 | A capture during a cold rebuild claims the persisted checkpoint as coverage for a partly rebuilt projection, licensing the GC to trim rows that exist nowhere else. **Fixed by #4489**: an unanchored capture claims only what has been re-read. | `TrimCoveredBySnapshotColdCaptureOverclaims` |
| #4456 | A never-written leaf releases its block pin at its persisted checkpoint above its snapshot's coverage, and its next activation latches stale. **Fixed by #4497**: the release is bounded by coverage. | `RecoveryNeverFallsOffLogNeverWrittenReleaseUnbounded` |
| #4467 | A cold rebuild that faults part-way re-arms warm from the persisted checkpoint over a partial projection. **Fixed by #4489**: the retry stays cold. | `ReadPositionHonestFaultedColdReplayResumesWarm` |

The independent review (#4433) found two more, both hidden by a bound or an
abstraction the first version had. Both are fixed, and their mutations are ordinary
regression checks:

| Issue | Defect | Mutation |
|-------|--------|-------------------|
| #4523 | A never-written leaf that holds no snapshot released at its persisted checkpoint; a later cold rebuild captures below that release, the GC trims past it, and the next activation latches stale. Needs two faults, which the one-fault configuration hid. **Fixed by #4535**: the release fires only under durable coverage. | `ReleaseBackedBySnapshotNoSnapshotReleasesCheckpoint` (no fault needed) and `RecoveryNeverFallsOffLogNoSnapshotReleaseTwoFaults` (the two-fault composition) |
| #4525 | A move's fence lives only in the source activation's memory and the flip re-checks nothing about the source, so a source re-activated after the copy acknowledges writes the flip discards. The first model reset the move on a shard crash and could not see it. **Fixed by #4557**: a durable fence every new activation re-derives, a flip that requires it still held, and a drain that waits out abandoned provider work. | `MovedStreamKeepsAckedWritesFenceInMemoryOnly` |

The model also showed that one proposed fix for #4450 - cold-starting whenever the
WAL prefix probes intact - is unsafe. The leaf's pin was resolved against the
snapshot that failed to load and cannot be lowered, so the GC may trim under it
while the cold rebuild runs. `ReadPositionHonestLoadFailureColdStartsOverIntactWal`
keeps that standing.

The models found six more while the review's follow-ups were closed out, each
reproduced before its fix and each fixed:

| Issue | Defect | Check |
|-------|--------|-------|
| #4621 | A flush abandoned at its deadline can land after readers have passed its offset, below their cursors. **Fixed by #4659**: the watermark is held below every abandoned call until it settles, and a provider trim watermark tells a hole from a trim. | `LogPrefixAppliedWatermarkIgnoresAbandoned`, `ShippingNeverSkipsTrailingHoleExposed` |
| #4634 | A cold start over a vanished snapshot replays a WAL trimmed under it. **Fixed by #4653**: the leaf row records held coverage and the activation fails closed. | `ReadPositionHonestVanishedSnapshotStartsCold`, `ReadPositionHonestVanishedSnapshotTailZeroShortcut` |
| #4654 | A leaf whose state row vanishes comes up empty. **Fixed by #4671**: a rowless leaf serves data only under a create intent. | `ReadPositionHonestRowlessActivationStartsCold`, `ReadPositionHonestSelfHealPassesIntent` |
| #4622 | A retention TTL yields only to a `Zero` pin, so it trims a write made after an empty release. **Fixed by #4646**: the TTL ceiling is capped at the lowest frontier of a partition's uncovered pins. | `WalPartitionReleaseCoyoteTests.A_ttl_that_yields_only_to_zero_pins_trims_a_write_made_after_an_empty_release` |
| #4669 | A cold leaf's checkpoint flush tail releases a partition its replay has not read. **Fixed by #4677**: no empty release before the replay barrier latches. | `WalPartitionReleaseCoyoteTests.An_empty_release_published_before_the_partition_is_replayed_trims_an_unread_write` |
| #4641 | A write stamped below an empty release's frontier is trimmed by every stamp-based GC arm. **Fixed by #4679**: a durable override hold the GC reads as a block until coverage lands. | `WalPartitionReleaseCoyoteTests.Skipping_the_override_hold_lets_the_gc_trim_an_override_stamped_write_issue_4641` |

The last three rows of that table depend on HLC stamps and on several partitions,
which `WalDurability.tla` abstracts away; `WalPartitionReleaseModel`, a Coyote
model over the production pin and trim cores, checks them (see the refinement note's
abstraction gaps).

Extending the model to the allocator's re-seed (#5803) and reviewing that extension
found two more, in the Azure Table provider across silos. The model reproduced each
before its fix, and both are fixed:

| Issue | Defect | Mutation |
|-------|--------|----------|
| #5841 | Found by the independent review of #5840 (#5833's pre-arm): a stale duplicate of a split's donor, still holding the span from before the split, claimed the donor's epoch after the split - its claim wrote the epoch row + 1 over the split's bump, and under pre-arm the split bumped only when its own activation had claimed - so its epoch-only writes of moved keys (the PendingTx backstop, the span-forward receive) were fenced by nothing the receiver reads, and an acknowledged write could be trimmed. Also present under today's eager arm for an idle duplicate. **Fixed** by a Dekker pair: a claim writes the row, then re-reads the leaf state and is stale if it changed; the split persists its narrow, then re-reads the row and bumps it whenever it exists. | `HandOffBoundStaleDonorArmsAfterSplit5841` |
| #5825 | The phase-2 worker commits in arrival order, so across a silo move a predecessor's lower batch can commit after its successor recovered and readers passed the offset as a settled hole: the entry appears below them. The #5811 fence does not refuse it, because the successor only read `TAIL`. **Fixed by #5827**: recovery re-stamps `TAIL` under the ETag it read before the activation serves a read, which puts the predecessor's view out of date. | `LogPrefixAppliedRecoveryLeavesTailUnstamped` |
| #5810 | A predecessor activation's late batch on another silo, starting at a different offset, lands over a successor's acknowledged batch, so every read yields the shared offsets twice; its blind `TAIL` upsert regresses `TAIL`, so the next recovery reissues committed offsets. **Fixed by #5811**: a phase-2 commit is conditional on the `TAIL` ETag its provider instance last observed, under a fence generation that refuses every claim made before a refused write. | `OffsetWrittenOnceStaleWriterUnfenced`, `TailMonotoneStaleWriterBlindUpsert`, `RecoverNeverInsideCommittedUnfencedBlindTailUnstamped` |

When a fix lands, its gap row is removed and its detectors are re-proven red against
the reproducing mutation.

## What the assurance covers, and what it does not

It covers the leaf lifecycle's durability logic on one partition shared by two
leaves - with two faults per behaviour for safety and one for liveness - and the
move protocol with one shard crash and one coordinator crash, for one move and, in the
`TwoMoves` variant, for two moves contending for the stream (a move may take over
another's lapsed fence). It does NOT
cover:

- multi-partition checkpoint arrays, HLC stamps and retention TTLs in TLC; these are
  checked by `WalPartitionReleaseModel` instead;
- splits, resharding and saga state;
- interleavings inside a grain turn's awaits;
- replication consumers, beyond their effect on the trim floor;
- liveness under two faults, or any property under three.

The full list is under the abstraction gaps of each refinement note. A property that
holds here is evidence about the modelled design, not about the gaps.

## The live advance's gap register

The five live-advance modules each keep a register of what they do not model, in their
refinement notes' `## Deliberate abstraction gaps`. This is every entry, by module, so a
reader can see the whole cut in one place; the note holds the reasoning and the
production symbols.

- **`WalAppendEpoch`** ([gaps](AppendEpochRefinement.md#deliberate-abstraction-gaps)):
  the fence gate and the unstamped fallback; one leaf, one partition, two activations;
  the leaf's gate at the partition; the clear's kept row has no detector; retirements
  other than the leaf's clear; stamped batches and the entry row's retries; self-fenced
  rejections.
- **`WalHandOffFence`** ([gaps](HandOffFenceRefinement.md#deliberate-abstraction-gaps)):
  one initiator, one owner, one partition; the owner's read and its replay; a close with
  the gate view closed; unstamped writes; rule 3's intent identity; stamped batches,
  seam retries and the deadline.
- **`WalRoutingFloor`** ([gaps](RoutingFloorRefinement.md#deliberate-abstraction-gaps)):
  the range-delete fence is not a separate initiator; the mixed-version residue is
  excluded; one partition, one write per shard root at a time; the purge is one step;
  the marker-write guard is not modelled; a refused write above its floor is not
  re-stamped there.
- **`WalBulkSwitch`** ([gaps](BulkSwitchRefinement.md#deliberate-abstraction-gaps)):
  one key, one appended leaf, one chunk; the bulk entry is held by every reader; the
  close's fence is the hand-off module's; the gate, older silos and bulk loads; shadow
  markers move with the relocation, outside the model (#5755); the persisted drop.
- **`WalLiveAdvanceCore`** ([gaps](LiveAdvanceCoreRefinement.md#deliberate-abstraction-gaps)):
  the liveness property excludes a current activation that has fallen off the log
  (`CurrentFellOffLog`, answered in production by the stale latch of #3477, whose
latch-disabled red proof ran in CI); production
  holds the advance in more cases than `Armed`; the marker read is atomic with the
  advance; refusals that allocate nothing; one partition, one leaf, two activations;
  re-claims; the duplicate's own snapshot and the purge's trim; the unreachable leaf's
  tick re-check.

The epic also recorded one gap in the WAL durability model it builds on:
`WalDurability` ([gaps](Refinement.md#deliberate-abstraction-gaps)) has no in-process
resync and no reactivation that keeps an abandoned call running, and cannot tell which
write occupies an offset, so an allocator re-seeded beneath a call still in motion
(#5799) was outside it until #5803 extended it.

Two cuts are budget bounds rather than abstractions, and the core's
[property classification](LiveAdvanceCoreRefinement.md#property-classification) names
them: the liveness property `NewbornPinEventuallyUsable` is checked on the base and on
the variants whose newborn it applies to (`Bulk`, `KeyMove`, `PreArmBulk` and five of the
claimless-advance variants), not on `Restart` (it holds there but takes over seven minutes)
or on `GateFlip` and `Recreate`, which are outside its premise; and
CI checks a purge's unclaimed survivor with a hand-off window and, separately, with a
10.2.0 silo. The combination of both was checked locally and is clean at 8,913,193 states
(232 seconds), but is kept out of CI only for the 5M-state case budget.

The composite interface check ([gaps and scope cuts](LiveAdvanceCompositeRefinement.md#scope-cuts))
has three scope cuts of its own: one WAL shard restart; no purge after a bulk birth (no
module combines the two either); and two offsets with one hand-off window, which its witness mutations
show reach every edge. The bulk switch's own close is a composite step (`BulkClose`, #5839),
checked by the `BulkCloseMeetsCoreClose` edge.

## How to run TLC

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalDurability.cfg WalDurability.tla
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalDurability.TwoFaults.cfg WalDurability.tla
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalMove.cfg WalMove.tla
```

Pass `-metadir` with a directory outside the repository, or delete the `states/`
directory TLC leaves beside the module. On two workers `WalDurability` takes about
twelve minutes, because it checks two liveness properties over the full state graph;
its `TwoFaults` variant takes about two and a half minutes, `SnapshotLoss` about five and `CrossSilo`
about two; `WalMove` takes seconds, and its
`TwoMoves` variant about fifteen.

## The Coyote companion

`WalDurabilityLifecycleModel` (`test/lattice/BPlusTree/Coyote/`) runs the same
lifecycle, with crash-anywhere interleavings, against the production cores:

- `WalOffsetAllocationCore`;
- `WalShippingWatermark`;
- `LeafDurablePinCore`;
- `LeafTrimFloorSeedCore` (the trim-floor seed of #6877, which this module does not
  yet model: no leaf here is created after a trim);
- `WalGcTrimCore` with `WalGcOffsetAdmission`;
- `WalFallOffCore`.

Its guard tests each remove one fix, and each must be caught by the assertion that
fix protects, identified by its tag in the bug report.

## WalPinRetirement

`WalPinRetirement` models the decision `spec/UNMODELLED.md` used to record as a gap:
when the GC may remove a leaf's durable materialiser pin. Removing a pin lets the
trim floor advance, so removing one a live - or re-creatable - leaf still relies on
licenses a trim over writes it has not checkpointed. The module takes
`WalDurability`'s floor, block pin and trim as given and models what sits beside
them: the leaf's own retirement at its terminal step (a fold's, before its row
clear; a purge's, after it, issue #4700), the deleted-tree hold's retirement of a
discarded copy, a leaf cleared by a purge or a fold populated again under the same grain id, and
the two GC repairs - the bulk orphan sweep, from each silo's loop or the tree's
`WalOrphanPinSweepGrain`, and the starvation drive's retirement after a NotDriven
verdict. Each repair takes a token from every pin-store key, reads the pins, reads
the leaf's durable row once and decides each pin as separate steps, so the leaf can
change under it. A completed purge's tree-level tail - the WAL trim, the pin-store
clear and the registry removal that frees the id - is modelled too, re-driven until
its record lands and acting only on the registry lineage it recorded.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `NoTrimPastLiveNeed` | Invariant | The WAL is never trimmed past a write a live, or recoverable, leaf still needs to replay. |
| `LivePublisherPinned` | Invariant | A seeded incarnation whose row is bound always holds a pin somewhere in the store. |
| `RetireOnlyHusk` | Action | A GC retirement removes a pin only if its publisher's row was cleared after publishing it and no later incarnation has merged into it. |
| `UnreadableNeverRetired` | Action | A leaf read that faulted never retires a pin. |
| `OrphanEventuallyRetired` | Liveness | A gone leaf's pins are eventually all retired, unless its grain id is populated again first. |

The base checks every property with one sweeper, the drive and no environment
fault (an interrupted self-retirement is not one; it is what leaves orphans). `WalPinRetirement.OneFault.cfg` adds one fault - a routing change that
duplicates the pin across keys, an unreadable leaf read or an abandoned run - and
`WalPinRetirement.TwoSweepers.cfg` races a second sweeper; both check every safety
property, and liveness stays on the base (with two sweepers it takes about eight
minutes). The variants' state counts are in the manifest.

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #5358 | The GC removed an orphaned pin by consumer id, unconditionally, after a husk read taken in a separate step. A purge-cleared leaf re-created in between - a recovery re-binding it, a reused tree id re-seeding a deterministic root leaf, a bulk load re-using a leaf id - seeds its block pin under the same consumer id, often into the surviving entry where the monotone merge changes nothing; the removal then erased it and the trim could pass the re-created leaf's un-checkpointed writes. Both the sweep and the drive's NotDriven retirement had the window. **Fixed in this change**: every key's token is taken before its pins are read, the pin grain stamps every merge, `RemoveIfUnmergedSinceAsync` refuses a removal the consumer was merged past, and the drive retires through the same fenced sequence with a fresh durable read. | `NoTrimPastLiveNeedUnfencedRemoval`, `RetireOnlyHuskUnfencedRemoval`, `NoTrimPastLiveNeedDriveRemovesOnProbe` |
| #5416 | Found by the independent review (#5351) rather than by the model: a completed tree purge removed the tree's registry entry - which frees the id for reuse - before it cleared the tree's whole pin store, so a write re-registering the id in between re-seeded the shard's deterministic root leaf under the purged leaf's consumer id, and the clear then erased that block pin, unfenced. **Fixed in the review's remediation**: the pin store is cleared before the registry entry is removed. The model's purge tail is one step, so this ordering is pinned by `TreeDeletionGrainTests` instead (see the refinement note's abstraction gaps). | None |
| #5417 | Found by the independent review (#5351): a completed purge's tail - WAL trim, pin-store clear, registry removal - was re-driven whenever its registry removal was still recorded as owed, and the record is cleared only by a write after the removal. A removal that landed with its record unwritten (the write, or the loop stop before it, threw) was re-driven against an id a write or a create had registered again: the new tree's acknowledged writes were trimmed, its pins cleared and its registration removed. **Fixed**: the purge records the lineage of the registry entry it removes with its completion, and a re-drive acts only while the entry still carries it; otherwise it only records the removal. | `NoTrimPastLiveNeedPurgeRedriveIgnoresLineage`, `NoTrimPastLiveNeedRedriveReReadsLineage` |
| #5458 | Found by the independent review's confirmation pass (#5351), with `Recreate` widened to keep the registry entry's lineage: a purged shard admitted a write whenever the registry named the id live, and while a purge's tail is owed that is the purged tree's own entry. The write re-seeded the root leaf under the purged lineage, so the tail's lineage check took the entry for the purge's own and unpinned and unregistered the live leaf; the acknowledged write was lost on a cold replay. **Fixed**: `ShardRootGrain.PrepareForPurgedCopyAsync` asks the deletion record (`HoldsDeletionAsync`), which holds the id until the purge has removed its registry row, and refuses the write until then. | `LivePublisherPinnedRecreateWhilePurgeHoldsId` |
| #5459 | Found by the same pass: a resized tree's logical purge re-drove its completion - the logical registry entry's removal - against a logical id a create had registered again, the #5417 class on the logical path. **Fixed**: the completion records the lineage of the entry it removes, in its own write before the first removal, and a re-drive that finds the entry gone or carrying another lineage removes nothing. The model has no data-less logical id, so `TreeDeletionGrainTests` pin it (see the refinement note's abstraction gaps). | None |

### What it covers, and what it does not

It covers the retirement decision - the husk read, the consumer-id gate (#4238), the
fence, fail-closed reads - and its interleaving with the leaf's fold, purge,
discard, recovery and re-creation, a routing change, and two sweepers. It does NOT
cover several leaves or partitions per leaf, the pin's HLC frontier and override
holds, the in-memory cursor registry, late delivery of a lost silo's removal
message or a duplicate activation's, the order of the steps inside a purge's
tree-level tail (the pin-store clear before the registry frees the id, issue #5416,
pinned by tests), a resized tree's logical purge completion (pinned by tests), how
long a write to an id created again waits while a purge's tail is owed, how long a
live leaf's pin stays at the block value before its first WAL replay, or
the sweep's floor-holder census and budgets; the refinement note's
abstraction gaps list them. Coverage of this module is not coverage of the trim
itself, which is `WalDurability`'s.

### Coyote companion

`WalPinRetirementModel` (`test/lattice/BPlusTree/Coyote/`) executes the production
core, `WalOrphanPinRetirementCore`, against a re-created leaf under every
interleaving. Its guard tests remove the fence, and take the token after the read;
Coyote re-finds the retired pin of a re-created leaf in each.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalPinRetirement.cfg WalPinRetirement.tla
```

On six workers the base took about a minute and a half, `OneFault` about a minute and
`TwoSweepers` about a minute and a half.

## DeferredReplayWork

A tree's log has several partitions, and a leaf's replay cannot apply an atomic write's
commit or a range delete until it has read all of them. It records each in the leaf's
row, so that the checkpoint can pass it. A snapshot taken then claims the checkpoint and
lacks the effect. `DeferredReplayWork` checks who holds the only other copy, and for how
long.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `AcknowledgedWorkRecoverable` | Invariant | At every moment the next activation can recover every acknowledged record: from the snapshot, the log or the leaf's row. |
| `SnapshotNamesWhatItLacks` | Invariant | A stored snapshot names exactly the records it claims past and does not hold. |
| `NoRecordAppliedTwice` | Invariant | A record is never applied to rows that already hold its effect. |
| `SiblingHonorsRangeDelete` | Invariant | A row a range delete covers is never live on a sibling that starts past the delete. |
| `ReplayedWorkHeld` | Invariant | Once its replay is complete, a leaf serves every record it has read, or still has to apply it. |
| `LedgerEventuallyDrains` | Liveness | Once its saga is decided, no record stays in the leaf's row for ever. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #6964 | A record left the leaf's row as soon as its effect was in memory, although a stored snapshot claimed past it: an ordinary restart lost an acknowledged atomic write or undid an acknowledged range delete. **Fixed**: it stays until a snapshot holds the effect. | `DrainStrikesClaimedRecord` |
| #6964 | Found by this module in the first repair, and in v10.6.0: a snapshot claimed past a record that only memory held, and a crash before the next row write lost it. **Fixed**: the row is written first, or the claim stops below the record. | `CaptureClaimsUnstoredWork`, `FailedWriteCountsAsStored` |
| #7004 | A replay that was interrupted ran again in the same activation, over the rows of an older snapshot, and skipped the records the first attempt had applied. Acknowledged atomic writes were lost and range-deleted rows came back. **Fixed**: what a leaf notes about its rows goes with the rows. | `SecondAttemptSkipsAppliedRecords`, `SecondAttemptServesOldRows` |
| #7004 | The second attempt could start while the first still ran, which then saved its own read position over the older rows. **Fixed**: it waits. | `SecondAttemptOverlapsOld` |
| #7005 | A leaf that opened with a long backlog skipped the partition with its shard's commits before it had read its prepares. Once the registry had forgotten the saga, an acknowledged batch stayed invisible. **Fixed**: it skips that partition only when it has nothing left to read elsewhere and holds no open prepare. | `CommitSkippedBeforePrepareIsRead`, `CommitSkippedDespiteStoredPrepare`, `CommitSkippedOnTheFirstAnswer` |

### What it covers, and what it does not

It covers one leaf, two partitions of two records each, and three environment faults
among crashes, failed row writes, lost snapshots and replies, interrupted replays and
overlapped rebuilds. It does
NOT cover the bound on the number of records, prepares that a division moves, aborted
sagas or a drive that arrives while the snapshot loads; the refinement note lists the tests
that do.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config DeferredReplayWork.cfg DeferredReplayWork.tla
```

## WalAppendEpoch

`WalAppendEpoch` models the epoch fence of the fenced live checkpoint advance (epic
#5605, [`design/LiveAdvanceDesign.md`](design/LiveAdvanceDesign.md) section 1): which
activation of a leaf may append at a WAL partition. Before its first append there an
activation claims an epoch in three steps - it persists the epoch it read plus one to
the leaf's epoch row as a strict conditional write, the WAL shard max-merges it into
the leaf's durable entry, and the shard raises its in-memory entry under the lock that
assigns offsets and returns the allocator head as the claim head. A refusal while the
row still holds the activation's own write bumps above the refusal and claims again; a
moved row stops it. The shard admits a stamped append only from a loaded entry and an
epoch not below it, and never checks the partition's retired floor there (#5635). The
environment restarts the WAL shard, retires another leaf of the partition, forces bumps
from a second partition and clears the leaf in production's three steps: read the
epoch row, retire the entry under a floor of at least the higher of the entry and the
row (#5641), then delete the row conditionally on the ETag read.

It is the first of five modules promoted from the design draft, and the root of their
assume-guarantee graph: it assumes nothing, its entry check is what the hand-off and
routing-floor modules assume, and its guarantees are what the core module assumes
([the interface](AppendEpochRefinement.md#interface)).

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `StaleEpochNeverAppends` | Invariant | No append is allocated from an epoch below the highest raised one, or at or below an epoch the leaf's clear retired, across a WAL shard restart and the purge straddle. |
| `ClaimHeadCoversPriorAppends` | Invariant | When a claim is raised, every offset already allocated lies below its claim head. |
| `RaisedEpochUnique` | Invariant | No two activations that can still append hold the same raised epoch, within an incarnation or across the leaf's clear. |
| `OnlySupersededRefused` | Invariant | Only a superseded activation is ever refused, at a claim or at an append. |

The base checks every property with every environment step on, at epochs up to 3 (a
few seconds on two workers); `WalAppendEpoch.WideEpochs.cfg` re-checks them at epochs
up to 4 (about ten seconds). Thirteen of the design draft's mutations moved here,
re-targeted at these properties; the refinement note lists them, and the two
redundancy checks this module keeps, which stay clean and so are not in its mutation
directory.

### What it covers, and what it does not

It covers the claim's three steps and its bump, stale and unloaded rejections and the
re-presented claim, a WAL shard restart, another leaf's retirement, bumps forced on a
second partition, and the leaf's clear with its conditional row delete. It does NOT
cover the fence gate and the unstamped fallback, markers, foreign authors, routing
generations, bulk loads, replay and read positions (the other promoted modules'),
more than one leaf or partition beyond those two environment steps, multi-entry
stamped batches, the WAL GC's and the sweep's retirement scheduling, or the leaf's gate
that serialises its own clear with its claims (the model is weaker there). The
refinement note's abstraction gaps list them; in particular, no test yet drives the
clear's conflicting row delete, which the model shows is load-bearing.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalAppendEpoch.cfg WalAppendEpoch.tla
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalAppendEpoch.WideEpochs.cfg WalAppendEpoch.tla
```

## WalHandOffFence

`WalHandOffFence` models the hand-off fence of the fenced live checkpoint advance
(epic #5605, [`design/LiveAdvanceDesign.md`](design/LiveAdvanceDesign.md) section 2):
how a foreign author - a split donor, a reclaim neighbour, a migrating or folding shard
root, the tree's range-delete fence or a bulk switch - is bounded by the owner leaf's
durable hand-off marker. The initiator opens the owner's marker before its first
admission, stamps each write with its generation in the same step that admits it, and
closes by fence: it stops admitting, bumps and re-claims its generation, which raises
its entry at the WAL shard and reads the allocator head in one step, and records that
head as the close, max-merged with the heads earlier closes recorded. Another shard's range-delete walk carries the same tree generation,
so one re-claim fences it; a rejected walk re-stamps only while its own intent holds
the owner (rule 3), and otherwise goes on unstamped. A hand-off begun before the fence
gate opened has no marker; it opens one when it resumes, and the owner's marker state
is initialised only once no such hand-off is in flight.

It is module H of the five promoted from the design draft. It assumes only
`WalAppendEpoch`'s entry check, as an environment constraint, and its guarantees
are what the core module assumes
([the interface](HandOffFenceRefinement.md#interface)).

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `HandOffBound` | Invariant | Whenever the owner's marker reads closed, every stamped foreign append lies below the heads its closes recorded. |
| `AbsentMarkerHolds` | Invariant | The owner's marker state is initialised only while no hand-off begun without a marker is in flight, so an absent marker holds the owner. |
| `DeferredHeadAtRaisedGeneration` | Invariant | The lazy key-moving close raises before it defers (#5839): a pending deferred head never names a generation above the shard root's durable raised one. |
| `LiveDonorProgress` | Invariant | In the stale-donor variants (#5840 S4), the live donor is never superseded or left self-fencing its own appends unless a stale duplicate's claim raised its row or it is itself stale. |
| `StaleDetectionHonoured` | Invariant | A probe that finds the live donor's state stale marks it stale, even when the relinquish discards the claim it ran in (#5840 S4). |
| `CloseHeadMonotone` | Action property | The heads the owner's marker requires never decrease: every close is max-merged with the heads earlier closes recorded. |

The base checks every property with the batch, the restart, the tree walk and the
legacy hand-off on (about a second on four
workers); `WalHandOffFence.WideWindows.cfg` re-checks them with four offsets,
generations up to 4 and three windows (a few seconds), and the stale-donor and
`DeferredClose` variants turn on the steps the base leaves off. Twelve of the design draft's
mutations moved here, re-targeted at these properties, eight more perturb the
actions the draft had none for, and one makes a close overwrite the recorded heads; the refinement note lists them, and the redundancy
check this module keeps.

### What it covers, and what it does not

It covers the marker's open and its fenced close, stamping at admission and the
admission mark, point and batch writes, the WAL shard's acceptance and rejection on the
loaded generation entry, its restart, another shard's range-delete walk with its
re-stamp and unstamped fallback and another intent's close, and a hand-off in flight
across the gate's opening with the marker initialisation that follows. It does NOT
cover the owner's own appends, its read of the marker or its replay to the heads (the
core module's), routing floors and purges, more than one initiator, owner or partition,
a close with the initiator's gate view closed, multi-entry batches, seam retries, or a
range delete's deadline reminder; the refinement note's abstraction gaps list them.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalHandOffFence.cfg WalHandOffFence.tla
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalHandOffFence.WideWindows.cfg WalHandOffFence.tla
```

## WalRangeDeleteWindow

A burst of range deletes shares one open token on each shard (#6941). The tree's
range-delete fence holds the deletes under it in its own row, each with its range, and a
shard root shows a leaf only those that overlap it. `WalRangeDeleteWindow` checks
`WalHandOffFence`'s bound over the two rows together.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `HandOffBound` | Invariant | When a leaf is told that nothing holds it, every range-delete record it must replay lies below the head it is given. |
| `MarkerVisibleBeforeForeignAppend` | Invariant | Every shard of a delete is held before a stamped record of it can be appended. |
| `OpenTokenIsRecorded` | Invariant | The fence's row names every open token and its shard, so a fence of either build closes it. |
| `ViewReadHonest` | Invariant | Two rows read one after the other never let a leaf past a record that was there when it asked. |

The base has two deletes over two ranges, a shard that may join, and the two-row read.
`WalRangeDeleteWindow.OldFence.cfg` lets a silo of either build take the fence over once,
and `WalRangeDeleteWindow.OldFenceAndBack.cfg` twice. An older fence sees the window's
token as an ordinary intent, and its next write drops the window.

### What it covers, and what it does not

It covers one log partition, two shards and two deletes, and it checks safety only. It
does NOT cover the timers that end a window, the compaction of its closes, bulk switches,
purges, or a shard's row restored from an older copy; the refinement note lists each.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalRangeDeleteWindow.cfg WalRangeDeleteWindow.tla
```

## WalDeleteOrder

A leaf stamps a call, waits for its log record, and changes the row afterwards; an opening applies
the same records in another order. `WalDeleteOrder` lets up to four calls of any kind overlap on a
counter and a plain key, and stops the leaf at any moment. It opens from its log or from a snapshot
that claims less than its rows hold, and a running leaf may read records again.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `OpeningAgrees` | Invariant | A leaf that opens again shows what it showed before it stopped. |
| `NothingComesBack` | Invariant | It shows nothing it had not shown, also from a snapshot of an older build. |
| `SomeOrderExplains` | Invariant | What a key shows is the result of some order of the calls in which no call comes before one that had ended when it began. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7006 | A delete and a batch over the same keys left another result after an opening. **Fixed**: the delete records what it left alone, and the undecided batches it met. | `SettledPrepareComesBack`, `DeleteNamesNoBatch`, `OutlivedCounterIsNotSpared` |
| #7006 | After that fix, a leaf that read a second prepare of the same batch, logged by a shard split, took it for its own, and the deleted value came back. **Fixed** before release: the record of the leaf's own shard decides. | `CopyReplacesTheOwnPrepare` |
| #7021 | A counter written again after a range delete got the deleted amount back at the next opening. **Fixed**: a change names the delete it is made on. | `ChangeDoesNotNameTheDelete`, `CommitLeavesNoWordOfTheDelete` |
| #7021 | Found by this module: the same through a change that was still being logged when the range delete passed over its key. **Fixed** before release, and since #7057 the range delete says nothing about such a key. | `RecordNamesTheWholeRange` |
| #7022 | A counter changed while its delete was being logged kept the deleted amount. **Fixed**: the change waits. | `ChangeDoesNotWaitForADelete`, `CommitDoesNotWaitForADelete` |
| #7027 | A new key written while a range delete was being logged was gone after an opening. **Fixed**: the record names the keys the delete found, and this is none of them. | `RecordNamesTheWholeRange` |
| #7046, #7057 | A value with an older stamp came after a range delete that had not found the key. The leaf showed it, and an opening or the next reading of the log removed it, or the other way round. **Fixed** by the same rule. | `RecordNamesTheWholeRange`, `NamedKeyNeedsARow` |
| #7031 | An opening holds back only its newest commits. One it applied earlier gave the counter a new stamp, and a delete it had come after no longer removed what lay under it. **Fixed**: a commit that lands above a delete its prepare did not name logs the row it leaves, and that record names the delete. | `CommitDoesNotLogItsRow`, `CommitLogsItsRowOnlyOverATombstone`, `RowOfACommitIsAlwaysJoined`, `EarlyCommitDoesNotWait`, `EarlyCommitHidesTheOldStamp` |
| #7044 | A snapshot claimed a delete, but not the prepare of a batch that had ended before it. An opening read the prepare again and added the change above the delete. **Fixed**: the snapshot says up to where it has taken prepares in, and which batches it does not hold yet. Production names the changes that a delete has removed instead. | `SnapshotDoesNotSayWhichPreparesItHolds`, `SnapshotNamesNoOpenBatch` |
| #7136 | A read showed the value of a batch before its end had reached the leaf, and a delete that came then left it. **Fixed**: a delete first applies the batches that are decided. A leaf that has the key from a division has no prepare to apply, so there the delete is logged also without a row, and settles the batch for the key (shown by tests; the model has one leaf). | `DeleteDoesNotAskHowABatchEnded` |
| #7033 | A counter that was changed while a range delete was on its way kept the deleted amount, and an opening could show another one than the leaf. **Fixed**: the leaf leaves such a counter alone and reports it, and the router deletes it. | `NewerCounterIsNotReported`, `ReportIsDropped`, `OlderRowGoesBesideANewerChange`, `CounterIsDeletedAfterTheCallerGaveUp` |
| #7082 | A change was still being logged when its leaf opened on another silo, and landed with a stamp from a clock that was ahead. A delete that came after it had the older stamp, and the next opening brought the deleted amount back. **Fixed**: a delete removes the row it finds in the log although it is newer, unless the row knows the delete. | `LateChangeHidesADelete`, `LateChangeHidesANamedDelete`, `LateChangeOutlivesAKnownDelete` |
| #7036 | Of two changes logged at the same time one was lost. **Fixed**: a change is added to what the row holds when it lands. | `ChangeIsAddedToWhatItRead`, `OlderChangeLosesInTheLog` |
| #7036 | After that fix, a change that had been deleted since came back when the leaf read it again. **Fixed** before release: the leaf keeps the newest delete under each row, also in its snapshot. | `DeletedChangeIsReadAgain`, `SnapshotDoesNotSayWhatWasDeleted`, `OldSnapshotIsTrusted` |

### What it covers, and what it does not

It covers one leaf and one log partition. If the leaf stops between a commit and the record of the row it
leaves, only an opening that holds the commit back is right (#7031). Of what comes from a split, a
merge or another cluster it covers plain values and range deletes; the refinement note says more.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalDeleteOrder.cfg WalDeleteOrder.tla
```

## WalCarriedPrepares

An opening applies range deletes before the commits of batches, so it has to know which batches had
been settled when a delete came. For a prepare the leaf stamped itself, the stamps say so. One from
another leaf, shard or cluster keeps its stamp, which can lie below the delete's although it came
later. `WalCarriedPrepares` checks what the delete records for those: how far the leaf had taken them
in, and which keys belong to batches that were still open.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `OpeningAgrees` | Invariant | A leaf that opens again shows what it showed before it stopped. |
| `DeletedStaysDeleted` | Invariant | What a range delete has removed does not come back. |
| `CommittedStays` | Invariant | A value acknowledged after a range delete has ended stays. |
| `NoneMissed` | Invariant | A range delete never comes while a batch is open of which the leaf knows nothing. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7006 | A value that a batch had handed on after a division came back after a range delete when the leaf opened again. **Fixed**: the delete records how far the leaf had taken such prepares in. | `CarriedPrepareIsNeverSettled`, `CarriedPrepareGoesByItsStamp`, `SnapshotLosesTheOffsets` |
| #7006 | Found while this module was written: a counter's change that was handed on did not wait for a range delete that was being logged, and the deleted amount stayed. **Fixed** before release. | `HandOverDoesNotWait`, `HandOverWaitsOnlyAtTheStart` |
| #7043 | A leaf that had opened from a snapshot knew nothing of a batch still open on its neighbour, and could lose its value. **Fixed**: the snapshot names the keys. | `SnapshotForgetsOpenBatches`, `NameSparesNoKey`, `DivisionForgetsTheNames` |

### What it covers, and what it does not

It covers two batches with one key each, two log partitions and one opening. A plain value that comes
after a range delete found its key deleted already, with a stamp from before it, is gone after an
opening, a known issue (#7057). The refinement note says more.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalCarriedPrepares.cfg WalCarriedPrepares.tla
```

## WalBirthPosition

A leaf's log can be trimmed past what the leaf holds. `WalBirthPosition` checks the rule that says
when it may then open and where it reads from: it never opens with rows missing, and never refuses
for good when nothing is missing or an operator has accepted the loss.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `OpenLeafIsWhole` | Invariant | An open leaf holds every record it has acknowledged, but for what a rebuild has accepted as lost. |
| `ClaimIsWhole` | Invariant | A stored snapshot holds every record it claims. |
| `BirthLeafOpens` | Invariant | A leaf born by a division refuses only when a stored snapshot is gone. |
| `OlderRecordsAreNotMissed` | Invariant | A leaf that knows where the log ended at the birth of its shard's first leaf does not refuse while only older records are gone. |
| `UntouchedLeafOpens` | Invariant | A leaf that has stored nothing since its birth opens, whatever was trimmed. |
| `RebuildRepairs` | Invariant | After an operator's rebuild a leaf opens, unless the log is trimmed again or the snapshot is lost. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7003 | A leaf born by a division whose first snapshot saves failed read the log from its start, saved a snapshot below its own pin, and refused every call once the log was trimmed to that pin. **Fixed**: it stores its birth position and starts there. | `ReadsFromTheStart` |
| #7003 | Found by this module's rule before it was built: a leaf with a checkpoint and no snapshot would still have read from the start. **Fixed** before release. | `ComparesWithTheCheckpoint` |
| #7009 | A log trimmed while a leaf reads it, or a snapshot that has lost its claim, was passed over in silence. **Fixed**: the leaf asks before it stores anything and after its last read. | `NoQuestionAfterTheLastRead`, `StoresWithoutAsking`, `LostClaimIsNotAsked` |
| #7009 | A leaf that a trim passed before its birth refused, although only records from before its shard were gone. **Fixed**: it knows where the log ended then. | `MarkIsIgnored` |
| #7009 | A leaf that holds nothing was given records that were trimmed already, stored a position among them, was interrupted, and refused. **Fixed** before release: it claims no first position below the oldest record. | `SnapshotTrustsTheCheckpoint` |
| #7009 | Found while this module was extended: a second rebuild did not open a leaf whose snapshot claimed nothing yet. **Fixed** before release. | `SecondRebuildSkipsAMarkedPosition` |
| #7029 | A leaf that holds nothing in a partition lets the log be trimmed there until its first snapshot, but refused once the trim had passed its stored position. **Fixed**: its row says that it held nothing, and no snapshot claims a position the log has passed. | `PositionOfAnEmptyLeafCounts`, `EmptyLeafLeavesNoWord`, `OnlyTheFirstPositionIsAsked` |
| #7029 | Found by this module while that was built: the word that the leaf held nothing still counted after a snapshot had covered the partition, and hid that the snapshot had lost its claim. **Fixed** before release. | `CoveredLeafHeldNothing` |

### What it covers, and what it does not

It covers one leaf, one partition of four offsets, and two faults, three for a second rebuild. It
does NOT cover several partitions, deferred records, or a gap that a silo of v10.6.0 passes over;
the refinement note says what happens there.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalBirthPosition.cfg WalBirthPosition.tla
```

## WalDivisionPosition

A leaf that divides hands its new leaf the upper rows, tells it from where to read the log, and raises its own
position to the same value. `WalBirthPosition` takes that position as true. `WalDivisionPosition` checks that it
is: whatever the leaf has not read, was never answered about, or holds back.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `NewHalfSkipsNothing` | Invariant | The owner of a key that has moved holds each of its records, or has still to read it. |
| `OldHalfSkipsNothing` | Invariant | The same for a key that the dividing leaf keeps. |
| `EveryRecordArrives` | Liveness | Leaves that read on hold every record in the end. |
| `ALeafCanDivideInTheEnd` | Liveness | Nothing keeps a leaf from dividing for good. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7042 | A leaf that knew no position in a partition named the end of the log there, for itself and for its new leaf, and records were read by neither. It happened to a leaf that divided while it opened (found by a search, shown by a forced test), to a new leaf that divided before it had set its positions, and to a leaf whose partition had been empty (shown by a test with two leaves). **Fixed**: a leaf that cannot prove that it holds everything names what it has read, and reads first if that is nothing. | `NoPositionNamesTheEnd`, `NoPositionNamesTheEndForItself` |
| #7042 | A leaf divided while it held a range delete back, and its new leaf never heard of the delete. **Fixed**: it waits until the delete is applied. | `DividesOverAHeldDelete` |
| #7075 | The leaf's own write was in the log although its answer was lost. A division moved the position of both halves over it, and the value never appeared. **Fixed**: a leaf with such a write does not name the end of the log. | `FailedWriteIsNotCounted` |

### What it covers, and what it does not

It covers three leaves, each the new half of the one before, two partitions, and two writes. It does NOT
cover trims, a new leaf that opens again, or what a new leaf answers before it has read on (#7096).

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalDivisionPosition.cfg WalDivisionPosition.tla
```

## WalEmptyPin

A leaf says of a log partition in which it holds nothing: "nothing here up to clock F". The trim may
take every record up to F. `WalEmptyPin` checks that no write the leaf acknowledges there later is
taken before a snapshot has it. It also checks the clock with which the leaf opens after a hard stop.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `AcknowledgedIsKept` | Invariant | An acknowledged write is in the log or in a stored snapshot. |
| `OpenLeafShowsIt` | Invariant | An open leaf shows every acknowledged write, also after a hard stop. |
| `ClockCoversRows` | Invariant | The leaf's clock is at or above the stamp of every row it holds, so a new write is newer and counts. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7059 | An empty pin named a clock that only a failed write had reached. After a hard stop the leaf opened with the older clock of its row, and its next write lay at or below the pin. **Fixed**: the pin goes no higher than the clock in the stored row. | `ReportAheadOfTheRow` |
| #7060 | A leaf opened from a snapshot that was ahead of its row, and kept the row's older clock. A new write to an existing key was older than the row and had no effect. **Fixed**: the snapshot's clock counts too. | `OpeningForgetsTheSnapshotsClock` |
| #7051 | The trim took from an open leaf's partition up to the clock the leaf had last reported, although no snapshot held those writes. A hard stop lost them. **Fixed**: it stops at the empty pin. | `OpenLeafByItsClock` |
| #7051 | A report while a write was being logged found no row, and named a clock above that write. **Fixed**: the clock stays below the writes under way. | `WritesInFlightIgnored` |
| #4641 | A record that brings an old stamp along was trimmed. **Fixed** earlier: the partition is held first. | `OldStampWithoutHold` |

### What it covers, and what it does not

It covers one leaf, one partition, three writes and one hard stop. A run with a longer clock and two
hard stops was made once, in CI, before the clock over a stop was in the model: 45,795,500 distinct
states, clean. It does NOT cover other leaves,
open batches or silos of an older build; the refinement note says more.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalEmptyPin.cfg WalEmptyPin.tla
```

## WalBatchAtBirth

A leaf divides while an atomic batch on a key that moves is undecided. The batch's prepare can lie below the new
leaf's birth, where the leaf's pin lets the log be trimmed. `WalBatchAtBirth` checks that the leaf opens all the
same, and that no confirmed value depends on that prepare (#7091). As it reads the log from before its birth, the leaf
also meets the prepares of batches that had ended by then. The module checks that it does not take them in again (#7044).

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `BatchLeafOpens` | Invariant | The leaf opens, whatever its pin lets be trimmed. |
| `ConfirmedValueStays` | Invariant | A value whose commit was confirmed is there after every opening. |
| `OldValueIsNotShown` | Invariant | From the commit on, a read gets the new value or waits for it. |
| `OldChangeStaysAway` | Invariant | What was settled before the birth is not taken in again, unless a silo of v10.6.0 has dropped what tells that. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7044 | A new leaf took in again what a batch had changed that had ended before its birth, on top of the value that had replaced it (unreleased). **Fixed**: the birth says up to where all but the named batches were settled. | `BirthDoesNotSayWhatWasSettled` |
| #7193 | The same, if the batch had ended above the position that the birth says: an older open batch holds that back, and so does a donor that was only just born (unreleased). **Fixed**: the birth also names those changes. A projection rebuild can still take one in. | `OpenLeafIsNotToldWhatWasSettled`, `LogReadAgainForgetsWhatWasSettled` |
| #7131 | A new leaf lost a confirmed change (unreleased): its row forgot the name of a batch that was over and kept the position, so the next opening passed the prepare over. That took a second fault, a leaf that had read the prepare and confirmed the commit without logging the value. **Fixed**: both. | `NameLeavesAndThePositionStays` |
| #7044 | Found by this module's rule before it was built: that position counts only with the names from the same place. Otherwise the prepare of a batch that is still open is passed over, and its value can be lost. | `NamesOfOpenBatchesAreIgnored`, `PositionWithoutItsNames` |
| #7091 | A leaf born beside an undecided batch stored no birth position, and refused for good once the log was trimmed to its birth pin after a half-saved opening. **Fixed**: its row says that nothing up to its birth is its own. | `BirthLeavesNoMark` |
| #7091 | Found by this module's rule before it was built: with that alone, a confirmed value could be in the prepare only, and be trimmed. **Fixed** before release: the leaf logs it again before it confirms. | `CommitFromTheLogIsNotLogged`, `CommitItReadCountsAsLogged` |
| #7091 | Found in review: if that append failed, the row forgot the batch all the same. And the witness, which says that the batch has settled the key, was stored with the next row in any case, so that a later opening could show the old value and drop a counter's change that was sent again (since #7141, unreleased). **Fixed** before release: both wait until the value is logged or in a kept snapshot. | `FailedAppendEndsTheBatch`, `WitnessOfAValueNotLogged`, `WitnessOfARefusedSnapshot`, `EndIsDroppedWithoutAWitness` |
| #7091 | Found in the same way as the first: a leaf that simply starts at its birth would not find what a silo of v10.6.0 has confirmed from the prepare. | `BatchLeafStartsAtItsBirth` |

### What it covers, and what it does not

It covers one key, one partition of six offsets, one batch that commits and one that had ended before. What a silo of v10.6.0 has confirmed
can still be lost once the prepare is trimmed, as on that release. The module sets that apart, and promises nothing for it.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalBatchAtBirth.cfg WalBatchAtBirth.tla
```

## WalWaitingValue

A leaf that divides tells its new leaf which changes of atomic batches are over, so that it does not take their old prepares in again. A
plain value or delete whose batch is still open needs some of these: when it ends, it replaces a row with a newer stamp only if the leaf knows
that all in there was prepared before it. `WalWaitingValue` checks that the new leaf passes over all but those.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `NothingIsLost` | Invariant | The new leaf shows every confirmed value and change that still counts, whenever it opens. |
| `NoOldChangeComesBack` | Invariant | It shows nothing that was replaced, unless too many names or a silo of v10.6.0 have taken from it what the birth said. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7131 | A leaf that was born by a division divided again beside an open value or delete, and passed one of the changes over that this needs. The confirmed value was lost for good (unreleased). The first repair said nothing at all of what was over then, or nothing of that partition of the log, and an old amount came back where v10.6.0 is right. **Fixed**: the birth names the needed changes. | `PositionPassesNeededChangesOver`, `NeededChangesAreNamedAsOver`, `NothingIsNamedAsNeeded` |
| #7131 | Found by this module before a test did: a change that a plain write has replaced must not count as needed, or it comes back if the open batch aborts. | `ReplacedChangeIsNeeded` |

### What it covers, and what it does not

It covers one key, two batches that change it, one that writes it, a plain write, and the last of the key's divisions. It does NOT cover changes that
are confirmed after the key has moved, ends that are still in the log, or how the changes made beside an open value are kept (#7182).

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalWaitingValue.cfg WalWaitingValue.tla
```

## WalBatchDeletes

One atomic batch deletes a counter, set or map while another changes it. Their ends reach the leaf in any order, and an
opening applies them in another. `WalBatchDeletes` checks that the prepares decide: a change that was prepared before a
confirmed delete is gone, and everything else is there (#7162).

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `LeafIsRight` | Invariant | An open leaf shows what it has to, in whatever order the ends still come. |
| `OpeningIsRight` | Invariant | So does a leaf that opens at any moment, from its snapshot and the log. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7162 | A change whose end came after a batch's delete was added to it, and a delete whose end came after a change did nothing. In v10.6.0 too. **Fixed**: the prepares decide. | `BatchDeleteKeepsOpenChanges`, `BatchDeleteGoesByTheEnds` |
| #7162 | Found by random orders of events in the first version of that repair: an ordinary delete and a write hid from an opening that the leaf had applied the batch's delete. **Fixed** before release: the opening asks. | `BatchDeleteOpeningDoesNotAsk` |
| #7162, #7044 | An open leaf that caught up on its log added a change again, on top of a delete that it had not read yet, if the change was in the row that another leaf had given it. After an ordinary delete too. **Fixed**: it goes by where the row's own record stands. | `BatchDeleteGivenRowIsNotPlaced` |
| #7162 | A leaf that read its log again gave all changes of a batch one stamp, above the latest row of any of its keys. A later write to one key so lifted another above its own delete, and it came back. After an ordinary delete too. **Fixed**: each key is stamped just above its own prepare and row. | `BatchDeleteEarlyEndGoesAboveTheClock` |
| #7162 | Found by this module: an opening that had applied a batch's delete early took in the row that an older change had left in the log. **Fixed** before release: that row is passed over. | `BatchDeleteRemovedChangeComesBack` |
| #7162 | Found by this module: an ordinary delete between a batch's delete and its decision made the row that a change's end leaves in the log look newer than the batch's delete. **Fixed** before release: the record names its batch. | `BatchDeleteLoggedRowSaysNothing` |

### What it covers, and what it does not

It covers one key, up to four calls, and one opening, one snapshot, one move to another leaf or one repeated read. An
opening can apply one end before it has read all. With one key, a stamp that another key has raised is a stamp above the clock. A change that begins
while a batch's delete is undecided has no certain place in the order and is left out. So is the move of a row that is older than an
open delete: one order is wrong there, see the refinement note.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalBatchDeletes.cfg WalBatchDeletes.tla
```

## WalCopiedRow

A resize and a shard move copy a key while callers go on, and atomic batches can be open on it. A row has one stamp for all that is in it. So the copy
cannot tell by the row why an older change is not in it: because something removed it, or because its batch is still open. `WalCopiedRow` checks
the three rules that answer this (#7131). A row goes with the names of the changes that are open at the source. The source applies the decided batches before it reads
the row for the page. And when an end leaves the row newer than the batch's prepare, the source sends the row after the end.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `SourceIsRight` | Invariant | When all decided batches have ended, the source shows the newest value and every change that nothing has removed, and nothing else. |
| `CopyIsRight` | Invariant | So does the copy once it has the page, on the open leaf and after an opening at any moment. |
| `WaitsForNothing` | Invariant | The copy waits for no batch by name whose end it has had. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7131 | A copied row did not say which changes were open, and the copy went by the stamps: a confirmed change was missing in the new shard, or one that had been removed came back. **Fixed**: the row names them. | `CopiedRowKeepsWhatIsSettled`, `CopiedRowNameOutlivesAValue`, `CopiedRowKeepsAnOldName` |
| #7131 | The copy worked out by itself what an end left of a row that was newer than the prepare. **Fixed**: the source sends the row after the end. | `CopiedRowSendsNoRowAfterAnEnd` |

### What it covers, and what it does not

It covers one key with two batches and one call without a batch, in a shard move and in a resize, or one batch and two such calls, with one opening of the copy. An end and the row
that follows it are one step, and that row puts right what a missing name would leave out. So the model checks what the copy does with names, and not that it needs them. The sweep, the prepares that are passed on and the decided batches that are applied before the
page is read are second safeties in it: without any one of them it still holds, because every end brings what the batch did to the key. It has no abort, no
division, no snapshot, and no call that reaches the new owner first. It goes by the prepares alone, which is the rule of trees that declare no kind.
See the refinement note.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalCopiedRow.cfg WalCopiedRow.tla
```

## WalPositionBeyondEnd

A leaf stores how far it has read its log. In trees that v10.3.0 to v10.6.0 resized online, that position
can come from another, longer log (#7034). The leaf then skips everything that is written below it, and
the log is trimmed up to it. `WalPositionBeyondEnd` checks what a leaf does about that when it opens (#7037).

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `OpenLeafIsWhole` | Invariant | An open leaf shows everything it has acknowledged and that is not lost already. |
| `TrimmedIsStored` | Invariant | A record that is trimmed is in the stored snapshot. |
| `ClaimIsWhole` | Invariant | A snapshot has everything it claims. |
| `PositionsAreTrue` | Invariant | No stored position of an open leaf lies at or beyond the end of its log. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #7037 | A leaf trusted a stored position beyond the end of its log. **Fixed**: it compares, and corrects its pin, snapshot and row before it reads. | `PositionIsNotCompared`, `PinStaysHigh`, `ClaimStaysHigh`, `RowStaysHigh` |

### What it covers, and what it does not

It covers one leaf, one partition, a log of up to five records, and one false position. Once the log has
grown past that position, nothing tells it from a true one. The module says so with `blind`, and promises
nothing for that leaf. Records that were trimmed for a false pin before the correction are lost.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config WalPositionBeyondEnd.cfg WalPositionBeyondEnd.tla
```

## WalReopenPastGap

A log partition shows a reader only the offsets below its first unsettled append. A leaf
that restarted behind one opened without its own acknowledged writes above it. Now it
reads past the gap, without the appends that are unsettled at that moment, and counts
nothing there as read. `WalReopenPastGap` checks that this loses nothing and never waits.
A replaced activation that is still alive can tell a client of a write after that. A delete or
a conditional write therefore reads again before it decides, as far as such a write may lie.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `OpenLeafServesPromised` | Invariant | An open leaf serves every write that a client was told is durable, unless a replaced activation told it after the leaf took its cut. |
| `DecisionKnowsPromised` | Invariant | A delete or a conditional write decides only if the leaf holds every write that a client was told is durable before the call came. |
| `PromisedRecoverable` | Invariant | Such a write is always in the stored snapshot, or in the log above what the snapshot claims. |
| `NothingSkipped` | Invariant | A leaf holds every record of its own at or below its read position, one that landed late included. |
| `OnlySettledServed` | Invariant | A leaf neither serves nor stores a record whose append has not settled. |
| `SiblingMissesNothing` | Invariant | A sibling holds what landed below the position it starts to read at. |
| `LeafOpens` | Liveness | A leaf opens even if an append below its records never settles. |
| `LandedRecordServed` | Liveness | A record that landed is served once nothing below it is open. |
| `CallEnds` | Liveness | Such a call ends, even if an append never settles. |

### Defects on this path

| Issue | Defect | Mutations |
|-------|--------|-----------|
| #6979 | A leaf that restarted behind an open append served its own acknowledged writes as absent. **Fixed**: it reads past the gap before it opens. | `OpensAtTheReadableEnd`, `HighestStoredNotAsked` |
| #7097 | A delete was undone, or a conditional write replaced an acknowledged value, when a replaced activation finished an append after the leaf had opened. **Fixed**: these calls first read what the leaf owes. | `DecidedWithoutTheOwedRead`, `OwedReadStopsAtTheGap`, `OpenAppendIsNotOwed` |

### What it covers, and what it does not

It covers one leaf, one partition of three offsets that other writers share, and two
faults among stops of the leaf and appends that are given up. It does NOT cover the order
in which a leaf reads several partitions, commits and range deletes beyond the gap, a log
shard that restarts, or an older silo; the refinement note lists the tests that do.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalReopenPastGap.cfg WalReopenPastGap.tla
```

## WalRoutingFloor

`WalRoutingFloor` models the routing floor of the fenced live checkpoint advance (epic
#5605, [`design/LiveAdvanceDesign.md`](design/LiveAdvanceDesign.md) section 2): how a
tree's purge and re-creation keep a write the purged incarnation admitted - a
straddler - out of the range a re-created leaf advances over without reading. Each
shard root has a routing generation, a durable entry at the leaf's WAL partition and
the shard's loaded copy, a floor in the tree's routing-floor row and the shard's
in-memory copy of that floor. The WAL admits a stamped append on the loaded entry
alone; an append that meets an unloaded entry re-presents a claim, and the claim is
where the floor is checked. The purge raises every initiator's floor before any
delete (#5668), the re-created incarnation's first initialisation seeds the floor
plus one, claims it and records a close, a refused write's seam retry never
re-stamps it (#5705), and after a purge that finished on 10.2.0 the re-seed's
catch-up retires only a marker of another incarnation and raises only its own
initiator's floor (#5716).

It is module R of the five promoted modules: it assumes only `WalAppendEpoch`'s
entry check, as an environment constraint, and the core module assumes its
`StraddlerBelowInit` and `InitHeadCoversPriorAllocations`
([the interface](RoutingFloorRefinement.md#interface)).

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `StraddlerBelowInit` | Invariant | Whenever the leaf's marker reads initialised after the re-creation, every offset allocated to a shard root of the purged incarnation lies below the close the re-created incarnation's first initialisation recorded. |
| `LiveGenerationAboveFloor` | Invariant | Every live shard root's routing generation is above its own routing floor. |
| `InitHeadCoversPriorAllocations` | Action property | The re-created incarnation's first initialisation records a head above every offset allocated before it, whoever allocated it. |

The base checks every property with both purge kinds, a second shard root and a WAL
shard restart on (about a second); `WalRoutingFloor.WideGenerations.cfg` re-checks
them with the purged incarnation's generations up to 3. Nine of the design draft's
mutations moved here, re-targeted at these properties; the refinement note lists
them and the seven the module adds.

### What it covers, and what it does not

It covers the purge's floors-first retirement, the claim's floor check, the seam
retry's deleted outcome, the first initialisations of L's shard root and of another
shard root, the 10.2.0 purge with the re-seed catch-up and a duplicate shard-root
activation, and a WAL shard restart. It does NOT cover the range-delete fence as a
separate initiator, the mixed-version residue (a cross-shard straddler spanning a
10.2.0 purge, which `StraddlerBelowInitLegacyPurgeCrossShard` shows is real),
leaf epochs, hand-off windows, replay and read positions (the other promoted
modules'), or the purge's steps as separate actions.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalRoutingFloor.cfg WalRoutingFloor.tla
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalRoutingFloor.WideGenerations.cfg WalRoutingFloor.tla
```

## WalBulkSwitch

`WalBulkSwitch` models the bulk switch of the fenced live checkpoint advance (epic
#5605, [`design/LiveAdvanceDesign.md`](design/LiveAdvanceDesign.md) section 3): how a
bulk append's leaf is born from the old rightmost leaf's range. The operation stores
its birth hint and opens its switch token in one write before its first appended leaf
is born, reusing a stored hint on a retry, the heads of a fence that folds the run's
completed switches, and reading the heads otherwise - a later chunk of a run never
reuses an earlier chunk's hint (#6160). The graft
narrows the old leaf, which first drains the commits it admitted, relocates the rows
the range held into the appended leaf and only then drops them, and the switch ends by
making the leaf's read position the hint capped at the old leaf's read frontier when it
narrowed (#5752), only when every row was relocated. After a drain
past its deadline the old leaf narrows and its rows move all the same, but no hint is
applied (#7149). Completed switches are
closed in batches by one fence that removes their hints.

The appended leaf's seed of its bulk entry is a WAL record that claims no append epoch
(#5812): under the open token it carries the bulk-seed stamp class, admitted only on a
positive match with the routing generation every close re-claims, and unreported; a
seed still in flight when the operation is abandoned is refused once its switch has
closed. On a never-written shard (`NeverWritten = 1`, the `Skip` variant) the load opens
no token and stores no hint, seeds unstamped and reported, and checks in its publish
that no batch write seeded a root meanwhile, falling back to the switched path if one
did.

It is module B of the promoted modules' assume-guarantee graph: it assumes nothing, and
its five guarantees are what the core module assumes of a bulk-born leaf and of a bulk
operation's seed ([the interface](BulkSwitchRefinement.md#interface)).

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `BulkHintBound` | Invariant | The appended leaf's read position is at or below every record of its range it does not hold, from its birth through its replay. |
| `ConfirmedRowsReachN` | Invariant | Once the switch is finished, the appended leaf holds every row of its range that the old leaf held, and every write that was answered (#7149). |
| `ContestedKeyAgrees` | Invariant | The appended leaf resolves a contested key to the value every WAL reader resolves it to: the later-stamped write wins. |
| `HintOnlyWhileOpen` | Invariant | A stored birth hint belongs to an open switch. |
| `SeedCovered` | Invariant | Every seed record is admitted under its switch's open token and below its close heads, or reported in the unstamped watermark. |
| `ReplacedRootRelocated` | Invariant | A load published over a root a batch write seeded while it ran has relocated that root, never overwritten it (#5819). |
| `SwitchCloseCoversPriorAllocations` | Action property | A switch's close records the allocator head at its re-claim, so its head is above every record allocated before the close (#5833). |

The base checks every property with every environment step on, in about fifteen
seconds at two workers; the `Skip` variant checks them on a never-written shard.
Three of the design draft's mutations moved here, re-targeted at these properties; the
refinement note lists them.

### What it covers, and what it does not

It covers the hint's sources (stored, folded fence, run, fresh), the drain before the
narrow and its deadline, the relocation's copy, delivery and drop, a crash of the shard
root before or during the graft, the batched close, an abandoned switch's close, and
the appended leaf's replay; the seed's admission, its refusal after a close, an
abandoned attempt and its retry, and a bulk load into a never-written shard with a
batch write seeding a root mid-load. It does NOT cover several keys or appended leaves,
the re-delivery skip, the gate closed or an older silo, the close's fence beyond the
generation's re-claim (the hand-off module's), or arming; the refinement note's
abstraction gaps list them.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalBulkSwitch.cfg WalBulkSwitch.tla
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalBulkSwitch.Skip.cfg WalBulkSwitch.tla
```

## WalLiveAdvanceCore

`WalLiveAdvanceCore` models the core of the fenced live checkpoint advance (epic #5605,
[`design/LiveAdvanceDesign.md`](design/LiveAdvanceDesign.md), section 1's "Arming" list
and section 4): when an activation of a leaf may advance its read position over the
appends it issued and applied itself, without reading the WAL, and what that does to the
shared per-leaf snapshot and the GC trim. An activation is armed only when its claim is
raised, the leaf's marker state is initialised, it has replayed to its claim head, no
marker is open and it has replayed to the heads the marker's closes recorded, it has read past every
unstamped offset reported to it, and every own append it issued is applied. Otherwise it
advances by replay.

It is the last of the five modules promoted from the design draft, and the sink of their
assume-guarantee graph ([`LiveAdvanceInterface.md`](LiveAdvanceInterface.md)). It assumes
every guarantee of the other four and models each only as an environment constraint in the
form stated there: only the current activation's stamped appends are allocated, at or above
its claim head, and a purge retires every raised epoch (`WalAppendEpoch`); foreign appends
only while the marker is open or not initialised, below the heads a close records once it
is, which the marker max-merges so they never decrease, and an absent marker holds the leaf
(`WalHandOffFence`); a straddler of a purged incarnation only before the re-created
incarnation's first initialisation, which records a head above every earlier allocation
(`WalRoutingFloor`); and a bulk-born leaf holds every record at or below its birth read
position (`WalBulkSwitch`). It models the unstamped watermark itself: a 10.2.0 silo's
append is always admitted and raises it, every stamped response reports it, a WAL shard
restart resets it to the recovered head minus one, and an own unstamped append reports
itself ([the interface](LiveAdvanceCoreRefinement.md#interface)).

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `ReadPositionHonest` | Invariant | No running activation's read position passes a durable entry it does not hold, acknowledged or not, whoever appended it. |
| `SnapshotHonest` | Invariant | The shared snapshot never claims coverage of a durable entry it lacks. |
| `NoTrimPastAcked` | Invariant | The GC never trims an acknowledged append the snapshot lacks. |
| `OldNeverRejected` | Invariant | An unstamped append is never rejected. |
| `PreArmCostWitness` | Invariant | The lazy arm's cost witness (#5833): a `PreArm` append never raises the partition's shared unstamped watermark. |
| `ReclaimCostBound` | Invariant | A key-moving close writes no WAL generation claim, and the deferred re-claim writes the generation row at most once per raise and partition. |
| `SiblingHintHonest` | Invariant | The split's sibling is handed every durable record at or below its hint (#5837). |
| `TransferCostWitness` | Invariant | A record appended under the per-leaf class never raises the partition's shared unstamped watermark (#5837). |
| `DeferredHeadCostWitness` | Invariant | A split-born receiver's resolved deferred head is the stale donor's bound plus one, never the partition's allocator head (#5837). |
| `SoleActivationNeverFallsOff` | Invariant | A sole running activation never falls off the log: the liveness excuse covers duplicates only. |
| `NarrowObligated` | Invariant | Once the donor's narrow is durable, so is its obligation to link L (#5837). |
| `UnlinkedNeverClaims` | Invariant | Under the reachability latch, an unlinked L never takes an epoch, except its proven birth activation (#5837). |
| `RepairLatches` | Invariant | Under the reachability latch, orphan repair always latches an unlinked L. |
| `PendingCloseNotLatched` | Invariant | An unlinked L whose donor's close is pending, under pre-arm and with no orphan repair, is never latched. |
| `ForwardHonest` | Invariant | No running activation passes a forward of a key L owns, or of a key its own span still holds, without holding it. |
| `SnapshotForwardHonest` | Invariant | The shared snapshot never covers a forward of a key its span holds, or of a key L owns, without holding it. |
| `StaleHighExcludesReceiverTag` | Invariant | The donor's forwards into L, tagged with the split that created L, never raise L's `staleHigh` (#5837). |
| `NewbornPinEventuallyUsable` | Liveness | Under fairness of the leaf's own steps, with replay fair only toward a bound the arming list names, the shared snapshot eventually covers every own append, so the newborn's pin becomes usable without a replay from -1. |
| `SplitEventuallyLinked` | Liveness | A split-born L is eventually linked (#5837). |

The base checks every property with the duplicate, one hand-off window, a 10.2.0 silo's
unstamped append and the lazy arm, the liveness properties under `LiveSpec`'s single
fairness condition. The first six variants add one environment each under today's eager arm:
`WalLiveAdvanceCore.Restart.cfg` a WAL shard restart, `WalLiveAdvanceCore.GateFlip.cfg` own
unstamped appends, the purge with a straddler and the first initialisation in three
slices (`WalLiveAdvanceCore.Recreate.cfg`, `.RecreateSurvivor.cfg` and
`.RecreateSurvivorMixed.cfg`, by whether the purge finds the born activation claimed), and
`WalLiveAdvanceCore.Bulk.cfg` a bulk-born leaf (each between a minute and three; `Bulk`
also re-checks `NewbornPinEventuallyUsable`). These check `TypeOK` and the four safety
guarantees; the `KeyMove`, `PreArm*` and `Free*` variants check the lazy arm and the
claimless advance, and the refinement note's property classification lists what each
re-checks. The design model's larger combined configurations stay as
local evidence in the design note. Seven of the design draft's mutations moved here; the
refinement note lists them, the assumption mutations that weaken each assumption in turn,
and the one redundancy check this module keeps, which stays clean and so is not in its
mutation directory. The refinement note's property classification gives the fairness,
the one exclusion (a current activation that has fallen off the log) and the measured
cost of the liveness check.

### What it covers, and what it does not

It covers the arming conditions, the live advance, replay, the snapshot capture and the GC
trim, the applied-prefix tracker, the unstamped watermark with its restart reset and the
self-report, a duplicate activation, and each other module's guarantee as the environment
it is stated to be. It does NOT cover the other modules' mechanisms (claims, markers,
routing generations, the bulk switch), the cases in which production holds the advance
beyond the design's arming list (a pending saga prepare, a replay in flight, a stale latch,
an overlap that cannot be excluded, an unfenced storage provider), the split between
reading the marker and stamping the target, refusals that allocate nothing, re-claims,
more than one partition or leaf, or combined environments. The refinement note's
abstraction gaps list them.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalLiveAdvanceCore.cfg WalLiveAdvanceCore.tla
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalLiveAdvanceCore.Recreate.cfg WalLiveAdvanceCore.tla
```

## WalLiveAdvanceComposite

`WalLiveAdvanceComposite` checks the interface of the five modules promoted from the design
draft (epic #5605): that every guarantee in
[`LiveAdvanceInterface.md`](LiveAdvanceInterface.md)'s graph meets the assumption that
relies on it.

Each module checks its own guarantees, and models the others only as an environment in the
form they guarantee. A guarantee weaker than the assumption that relies on it is therefore
invisible to every one of them. This module is where it shows.

Its state is the contract's vocabulary only:
- one partition's allocator and authors;
- the claims of L's activations, of a foreign author `F`, and of the purged incarnation's
  shard root `S`;
- L's marker;
- a purge of either kind, with the re-seed catch-up;
- the first initialisation;
- a bulk birth.

Each step is generated freely within the vocabulary, and kept only if every producer
guarantee still holds after it. The guarantees are copied from their modules, and so is each
consumer's environment guard. An edge invariant holds unless a kept step of its kind fails
that guard.

`LiveAdvanceCompositeTests` pins every copy to its source, after the identifier renames it
lists, so a module and its copy cannot drift apart.

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `EntryCheckMeetsHandOffAdmission` | Invariant | E -> H: a foreign stamped append E's entry check admits is one H's admission admits. |
| `ClaimHeadMeetsHandOffClose` | Invariant | E -> H: a close's re-claim head lies above every stamped foreign append. |
| `EntryCheckMeetsRoutingAdmission` | Invariant | E -> R: a straddler E's entry check admits is one R's admission admits. |
| `ClaimWriteMeetsRoutingClaim` | Invariant | E -> R: a re-presented claim E's claim write admits is one R's claim admits. |
| `ClaimHeadMeetsRoutingInit` | Invariant | E -> R: the first initialisation re-claims at the allocator head. |
| `EpochMeetsCoreClaim` | Invariant | E -> C: a claim E allows is one C's environment allows. |
| `EpochMeetsCoreOwnAlloc` | Invariant | E -> C: an own append E admits comes from C's current activation. |
| `HandOffMeetsCoreForeignAlloc` | Invariant | H -> C: a foreign append H allows is one C's environment allows. |
| `HandOffMeetsCoreClose` | Invariant | H -> C: a close H allows records heads C's environment allows. |
| `RoutingMeetsCoreStraddler` | Invariant | R -> C: a straddler R allows is one C's environment allows. |
| `RoutingMeetsCoreInit` | Invariant | R -> C: a first initialisation R allows records heads C's environment allows. |
| `BulkMeetsCoreCreate` | Invariant | B -> C: a birth B allows is one C's environment allows. |
| `ColdLoadMeetsCoreStraddler` | Invariant | R -> C: a straddler admitted through a read-only cold-loaded entry is one C allows; the cold load never lowers a re-claimed generation (#5839). |
| `BulkCloseMeetsCoreClose` | Invariant | B -> C: a bulk switch's close covers every prior allocation, as C's lazy-arm close assumes (#5839). |
| `DeferredCloseMeetsCoreResolve` | Invariant | H -> C: a lazy close H allows defers L's head at the raised generation, and its resolution records the allocator head, as C assumes (#5839). |

The base checks every edge in seconds. Each edge has a witness mutation, which
shows that a step of its kind is reachable. Each guarantee an edge relies on also has a
mutation that weakens it, which must turn the edge red.

[`LiveAdvanceCompositeRefinement.md`](LiveAdvanceCompositeRefinement.md) tables these
mutations. It also records:
- the redundancy check;
- the scope cuts: one restart, a purge never after a bulk birth, two offsets and one window;
- the module configurations that cover what the cuts drop.

### What it covers, and what it does not

It covers every assumption edge of the graph, at the vocabulary's level. It does NOT:
- re-check any module's own guarantees;
- model any module's mechanism beyond what its guarantees state;
- relate the vocabulary to production.

The five modules' notes do that.

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -workers 2 -config WalLiveAdvanceComposite.cfg WalLiveAdvanceComposite.tla
```
