# TLA+ specification of B+ tree topology

This directory holds the formal specification of how the Orleans.Lattice B+ tree
changes shape. It is the deliverable of issue #4795, "Tree Topology TLA
Exploration". It follows the pattern the other modules set: a TLA+ design checked
by TLC in CI, every property and every action paired with a mutation, and a
refinement note mapping each construct to production and to detector tests.

## Modules

| Module | What it specifies |
|--------|-------------------|
| [`SplitLink.tla`](SplitLink.tla) | A leaf split completing on the donor, the shard root recording and applying the child link, and a root crash between them. |
| [`BPlusTopology.tla`](BPlusTopology.tla) | Concurrent writes across split and fold transfers, sibling-chain publication, parent routing, and recovery of an unlinked sibling. |
| [`BPlusCascade.tla`](BPlusCascade.tla) | Rightmost leaf splits cascading through level-indexed internal nodes and repeated root promotions. |
| [`BPlusReclaimRecovery.tla`](BPlusReclaimRecovery.tla) | The durable retirement, unlink, route removal, successor back-link repair, clear, and recovery ordering for a reclaimed leaf. |
| [`SplitLinkTurns.tla`](SplitLinkTurns.tla) | The grain turns of a split linked from inside the donor's capture turn: the seeding callbacks a parent overflow sends back to the donor, the leaf's persist-write gate, and the clear latch. |
| [`SplitGateCycles.tla`](SplitGateCycles.tla) | The cross-grain wait-for graph of two adjacent leaves' split gates: foreground, capture and nested-capture splits, the sibling setter, consolidation, the root's link gate with its defer-and-drain path, a parent overflow and cascade, and deactivation. |
| [`DivisionReads.tla`](DivisionReads.tla) | What reads, writes and conditional writes see while a division moves their key, from the donor's intent to the parent link: the donor, the sibling, the leaf cache in front of the donor, a batch from its prepared write to its end, and a crash of the donor. |
| [`DivisionTurns.tla`](DivisionTurns.tla) | Leaf divisions the shard root drives, against its serial turns: offers and their cap, runs that yield, park and resume, the leaf's watchdog, and the batch-write drain of a topology turn. |
| [`SecondDivision.tla`](SecondDivision.tla) | A leaf that divides twice and opens from a snapshot older than both: which rows a division may move, when rows above the leaf's range go, an unfinished bulk append that still owns one, a leaf that takes over its neighbour, and what the parent makes of the new leaves when two calls or two activations divide the leaf. |
| [`OverlappingLeaves.tla`](OverlappingLeaves.tla) | A leaf that v10.6.0 divided twice at different keys, so that it claims keys of the next one: where it ends once it has asked that leaf, and what becomes of the rows past that. |
| [`RebuildDivision.tla`](RebuildDivision.tla) | An operator's projection rebuild beside a division of the same leaf: the lock both take, the activation the rebuild has emptied, a drive that puts rows back, and lost silos. |
| [`DivisionTransfer.tla`](DivisionTransfer.tla) | A counter that a division hands over: the whole row, logged once more with its old stamp, after the last increases a new leaf may have read already, beside deletes and an increase that is stored late. |
| [`ResumedDivision.tla`](ResumedDivision.tla) | A leaf division that stops while its rows are still moving and goes on later, beside writes, deletes, create-only writes and compaction: when the new leaf may divide itself, what is behind it then, and where a late row goes. |
| [`BulkAppendTail.tla`](BulkAppendTail.tla) | A bulk append whose last leaf divides at any moment: the walk to the real last leaf, the fill, the leaf's refusal, a graft that moves on to the new half or is given up, a write that completes the same graft beside the append, an append that breaks off and is made again, a division that stops before its end and goes on later, a leaf that opens again with rows it had handed over, an append that is never made again, and a new leaf that cannot open. |
| [`BulkLoadParts.tla`](BulkLoadParts.tla) | The leaves and parents that a bulk load makes before it publishes its tree: the note that names them, a load that breaks off and is made again or not, a crash between showing and storing the new root, a write confirmed in between, the clean-up and a purge. |

## Counts

| Module | Invariants | Properties | Actions | Mutations | Behaviour rows | Distinct states |
|--------|------------|------------|---------|-----------|----------------|-----------------|
| `SplitLink` | 8 | 2 | 15 | 15 | 22 | 520 |
| `BPlusTopology` | 8 | 0 | 14 | 14 | 21 | 232 |
| `BPlusCascade` | 10 | 1 | 9 | 13 | 19 | 1271 |
| `BPlusReclaimRecovery` | 6 | 1 | 9 | 9 | 15 | 24 |
| `SplitLinkTurns` | 7 | 1 | 14 | 15 | 21 | 33 |
| `SplitGateCycles` | 7 | 1 | 39 | 38 | 46 | 229031 |
| `DivisionReads` | 5 | 1 | 36 | 57 | 40 | 3322572 |
| `DivisionTurns` | 6 | 5 | 31 | 37 | 41 | 84450 |
| `SecondDivision` | 7 | 1 | 15 | 27 | 21 | 107,370 |
| `OverlappingLeaves` | 6 | 0 | 12 | 17 | 16 | 273 |
| `RebuildDivision` | 3 | 2 | 15 | 15 | 18 | 58369 |
| `DivisionTransfer` | 5 | 0 | 9 | 21 | 12 | 32487 |
| `ResumedDivision` | 8 | 1 | 11 | 20 | 18 | 3696 |
| `BulkAppendTail` | 6 | 2 | 29 | 43 | 35 | 4,786,238 |
| `BulkLoadParts` | 6 | 1 | 13 | 15 | 18 | 475 |

`Actions` counts the disjuncts of `Next`, including the non-behavioural `Stutter`.
`Behaviour rows` counts the action rows of the refinement note, excluding
non-behavioural actions, plus its property rows. `Distinct states` is TLC's count
for the module's cfg.

## Files

| File | What it is |
|------|-----------|
| `SplitLink.tla` / `.cfg` / `.manifest.json` | The module, its TLC model and its manifest. |
| [`mutations/`](mutations/) | One or more deliberate defects per property and per action. |
| [`SplitLinkRefinement.md`](SplitLinkRefinement.md) | `SplitLink` mapped to production: variables, actions, properties, detectors and gaps. |
| [`BPlusTopology.cfg`](BPlusTopology.cfg) / [`BPlusTopology.manifest.json`](BPlusTopology.manifest.json) | The topology model's bounds and gate counts. |
| [`topology-mutations/`](topology-mutations/) | Controlled defects for every behavioral action and invariant in `BPlusTopology`. |
| [`BPlusTopologyRefinement.md`](BPlusTopologyRefinement.md) | The topology model mapped to production and detector tests. |
| [`BPlusCascade.cfg`](BPlusCascade.cfg) / [`BPlusCascade.manifest.json`](BPlusCascade.manifest.json) | Fan-out-three cascade instance; fair progress reaches the configured six-level bound. |
| [`cascade-mutations/`](cascade-mutations/) | Controlled defects for every behavior in `BPlusCascade`. |
| [`BPlusCascadeRefinement.md`](BPlusCascadeRefinement.md) | The cascading split model mapped to production and detector tests. |
| [`BPlusReclaimRecovery.cfg`](BPlusReclaimRecovery.cfg) / [`BPlusReclaimRecovery.manifest.json`](BPlusReclaimRecovery.manifest.json) | The reclaim crash-boundary instance and its verified gate counts. |
| [`reclaim-recovery-mutations/`](reclaim-recovery-mutations/) | Controlled defects for every behavior in `BPlusReclaimRecovery`. |
| [`BPlusReclaimRecoveryRefinement.md`](BPlusReclaimRecoveryRefinement.md) | The reclaim recovery model mapped to production and detector tests. |
| [`SplitLinkTurns.cfg`](SplitLinkTurns.cfg) / [`SplitLinkTurns.manifest.json`](SplitLinkTurns.manifest.json) | The single capture-link instance and its verified gate counts. |
| [`split-link-turns-mutations/`](split-link-turns-mutations/) | Controlled defects for every behavior in `SplitLinkTurns`. |
| [`SplitLinkTurnsRefinement.md`](SplitLinkTurnsRefinement.md) | The split-link turn model mapped to production and detector tests. |
| [`SplitGateCycles.cfg`](SplitGateCycles.cfg) / [`SplitGateCycles.manifest.json`](SplitGateCycles.manifest.json) | The two-leaf split-gate instance and its verified gate counts. |
| [`split-gate-cycles-mutations/`](split-gate-cycles-mutations/) | Controlled defects for every behavior in `SplitGateCycles`. |
| [`SplitGateCyclesRefinement.md`](SplitGateCyclesRefinement.md) | The split-gate wait-for model mapped to production and detector tests. |
| [`DivisionReads.cfg`](DivisionReads.cfg) / [`DivisionReads.manifest.json`](DivisionReads.manifest.json) | The one-division instance, with three versions of the moved key and one donor crash, and its verified gate counts. |
| [`division-reads-mutations/`](division-reads-mutations/) | Controlled defects for every behavior in `DivisionReads`. |
| [`DivisionReadsRefinement.md`](DivisionReadsRefinement.md) | The division read and conditional-write model mapped to production and detector tests. |
| [`DivisionTurns.cfg`](DivisionTurns.cfg) / [`DivisionTurns.manifest.json`](DivisionTurns.manifest.json) | The one-leaf instance, checked for safety and liveness, and the gate counts. |
| [`DivisionTurns.TwoLeaves.cfg`](DivisionTurns.TwoLeaves.cfg) / [`DivisionTurns.TwoRuns.cfg`](DivisionTurns.TwoRuns.cfg) | Two leaves competing for one run, and two runs at once. Safety only. |
| [`division-turns-mutations/`](division-turns-mutations/) | Controlled defects for every behavior in `DivisionTurns`. |
| [`DivisionTurnsRefinement.md`](DivisionTurnsRefinement.md) | The root-driven division model mapped to production and detector tests. |
| [`SecondDivision.cfg`](SecondDivision.cfg) / [`SecondDivision.manifest.json`](SecondDivision.manifest.json) | The instance with one leaf, its parent, three keys and two divisions, and its verified gate counts. |
| [`second-division-mutations/`](second-division-mutations/) | Controlled defects for every behavior in `SecondDivision`. |
| [`SecondDivisionRefinement.md`](SecondDivisionRefinement.md) | The model of a second division mapped to production and detector tests. |
| [`OverlappingLeaves.cfg`](OverlappingLeaves.cfg) / [`OverlappingLeaves.manifest.json`](OverlappingLeaves.manifest.json) | The instance with two leaves and one key that both claim, and its verified gate counts. |
| [`overlapping-leaves-mutations/`](overlapping-leaves-mutations/) | Controlled defects for every behavior in `OverlappingLeaves`. |
| [`OverlappingLeavesRefinement.md`](OverlappingLeavesRefinement.md) | The model of overlapping leaves mapped to production and detector tests. |
| [`RebuildDivision.cfg`](RebuildDivision.cfg) / [`RebuildDivision.manifest.json`](RebuildDivision.manifest.json) | The instance with one leaf, one division and one rebuild, and its verified gate counts. |
| [`rebuild-division-mutations/`](rebuild-division-mutations/) | Controlled defects for every behavior in `RebuildDivision`. |
| [`RebuildDivisionRefinement.md`](RebuildDivisionRefinement.md) | The rebuild and division model mapped to production and detector tests. |
| [`DivisionTransfer.cfg`](DivisionTransfer.cfg) / [`DivisionTransfer.manifest.json`](DivisionTransfer.manifest.json) | The instance with one counter, one division and four calls, and its verified gate counts. |
| [`DivisionTransfer.FiveCalls.cfg`](DivisionTransfer.FiveCalls.cfg) | The same with five calls. |
| [`division-transfer-mutations/`](division-transfer-mutations/) | Controlled defects for every behavior in `DivisionTransfer`. |
| [`DivisionTransferRefinement.md`](DivisionTransferRefinement.md) | The model of a counter handed over mapped to production and detector tests. |
| [`ResumedDivision.cfg`](ResumedDivision.cfg) / [`ResumedDivision.manifest.json`](ResumedDivision.manifest.json) | The instance with four keys, two divisions and three calls, and its verified gate counts. |
| [`ResumedDivision.OldHalf.cfg`](ResumedDivision.OldHalf.cfg) / [`ResumedDivision.OldGap.cfg`](ResumedDivision.OldGap.cfg) | What v10.6.0 can have left: a new leaf that has divided early, and a gap in the chain. |
| [`resumed-division-mutations/`](resumed-division-mutations/) | Controlled defects for every behavior in `ResumedDivision`. |
| [`ResumedDivisionRefinement.md`](ResumedDivisionRefinement.md) | The model of a division that goes on later mapped to production and detector tests. |
| [`BulkAppendTail.cfg`](BulkAppendTail.cfg) / [`BulkAppendTail.manifest.json`](BulkAppendTail.manifest.json) | The instance with one append, one write that completes its graft too, two divisions, two attempts that break off and one leaf that opens again, and its verified gate counts. |
| [`bulk-append-tail-mutations/`](bulk-append-tail-mutations/) | Controlled defects for every behavior in `BulkAppendTail`. |
| [`BulkAppendTailRefinement.md`](BulkAppendTailRefinement.md) | The model of a bulk append mapped to production and detector tests. |
| [`BulkLoadParts.cfg`](BulkLoadParts.cfg) / [`BulkLoadParts.manifest.json`](BulkLoadParts.manifest.json) | The instance with one load that begins twice, two crashes and one write, and its verified gate counts. |
| [`bulk-load-parts-mutations/`](bulk-load-parts-mutations/) | Controlled defects for every behavior in `BulkLoadParts`. |
| [`BulkLoadPartsRefinement.md`](BulkLoadPartsRefinement.md) | The model of a broken off bulk load mapped to production and detector tests. |

## Properties checked

| Property | Kind | Meaning |
|----------|------|---------|
| `TypeOK` | Invariant | State stays well-typed. |
| `NoKeyLostOrDuplicated` | Invariant | Every acknowledged key is held by exactly one leaf. |
| `LinkObligationDurable` | Invariant | A completed, unlinked split is always recorded durably, at the root or on the donor. |
| `IntentOnlyForCompleteSplit` | Invariant | The root records a link intent only for a completed split. |
| `LinkedClearsIntent` | Invariant | A linked sibling carries no pending intent. |
| `ChainedImpliesBorn` | Invariant | The donor never chains to a sibling that does not exist. |
| `BornImpliesIntent` | Invariant | A sibling is born only for a recorded split. |
| `SplitOnlyOfNonEmptyLeaf` | Invariant | Only a leaf holding rows is split. |
| `SplitEventuallyLinked` | Liveness | A completed split is eventually linked into the parent. |
| `ReachMaxHeight` | Liveness | Under fair progress, the bounded cascade reaches its configured maximum height. |
| `SortedLeafChain` | Invariant | Cascading splits preserve one ordered, reciprocal leaf chain. |
| `ParentChildAccounting` | Invariant | Settled nodes have matching parent/child edges; pending links explain the transient gap. |
| `SeparatorRanges` | Invariant | Separators route every key into its owning child range. |
| `FanoutBound` | Invariant | Settled nodes stay within configured fan-out. |
| `RootHasOneRoot` | Invariant | Root promotion preserves the unique parentless root. |
| `HeightBound` | Invariant | The checked model instance does not exceed six levels. |
| `RecoverablePending` | Invariant | Every interrupted split retains durable evidence to resume. |
| `RoutedKeysOwned` | Invariant | Separator descent reaches the unique leaf owning each acknowledged key. |
| `RetirementGrantIsLatched` | Invariant | Retirement cannot proceed until mutation refusal is durable. |
| `UnlinkedVictimHasMarker` | Invariant | An unlinked victim retains durable recovery evidence. |
| `NoRouteToClearedVictim` | Invariant | A victim is not cleared while a parent route can still select it. |
| `ClearedVictimHasRepairedBackLink` | Invariant | A cleared victim is never still named by its successor's backward link. |
| `CompletedReclaimCleared` | Invariant | Reclaim completion cannot retire its marker before clear succeeds. |
| `PendingEventuallyCompletes` | Liveness | With retry opportunities and eventual dependency availability, reclaim completes. |
| `NoKeyLost` | Invariant | Every acknowledged key remains present on a live leaf. |
| `ParentSiblingConsistency` | Invariant | A published sibling has a complete chain and parent route. |
| `OrphanRecoverable` | Invariant | A born, unlinked sibling retains active or durable recovery evidence. |
| `PendingOnlyForCompleteSplit` | Invariant | A parent link obligation names only a completed split. |
| `SplitRequiresData` | Invariant | A split starts only when the donor holds rows. |
| `BornImpliesSplit` | Invariant | A sibling exists only as part of a split or settled topology. |
| `StableNoDuplicate` | Invariant | A settled split or fold has no duplicate keys across leaves. |
| `NoTurnWaitCycle` | Invariant | No seeding callback queues behind the capture turn that is waiting on it. |
| `NoAcknowledgedWriteLost` | Invariant | The call timeout never fails a capture whose write was acknowledged. |
| `NoConcurrentLeafWrites` | Invariant | At most one storage write is in flight on a leaf row. |
| `NoResurrectionAfterClear` | Invariant | No write lands on a leaf after it has been cleared. |
| `LinkGateMatchesLinking` | Invariant | The shard root holds its link gate exactly while a link is outstanding. |
| `LinkedOnlyAfterSeed` | Invariant | A link is reported only after the new parent has reparented and read the donor. |
| `CaptureEventuallyLinked` | Liveness | A capture that starts a split link eventually has it linked. |
| `GateOwnership` | Invariant | A leaf's split gate is held only by the turn that took it. |
| `SingleParentMutation` | Invariant | At most one link mutates the parents at a time. |
| `ClimbsOnlyAfterSeed` | Invariant | A division climbs a level only after the seeding it caused has finished. |
| `DeferredOnlyForCapture` | Invariant | Only a capture link is deferred, and a deferred link never holds the root's link gate. |
| `NoWaitCycle` | Invariant | Some in-flight turn can always step, so no set of turns waits only on each other. |
| `EveryLinkLands` | Liveness | Every split that reaches the root is eventually linked. |
| `AcknowledgedKeyNeverAbsent` | Invariant | A read that starts after a write is acknowledged never finds the key absent, unless a delete at least as new removed it. |
| `ReadNotOlderThanAcknowledged` | Invariant | Such a read returns the acknowledged version or a newer one. |
| `ConditionalDecidesOnCurrentRow` | Invariant | `GetOrSet` and a create-only `SetIfVersion` never replace an acknowledged value the deciding leaf did not see. |
| `SiblingNeverReadBeforeBirth` | Invariant | No read or write reaches the new sibling before its birth row exists. |
| `ReadCompletes` | Liveness | A read completes wherever it is sent, and waits for no division. |
| `OnlyReadsRunBesideRootDivision` | Invariant | No serial turn but a read runs beside a division the shard root drives. |
| `RunYieldsToEveryTurn` | Action | A run that has divided looks for a serial turn before it divides again. |
| `CompletedDivisionNeverParked` | Invariant | A run never parks between a division and its link. |
| `OverTwiceMeansDividing` | Action | A write that leaves its leaf at twice its capacity tries to divide it, unless the split gate is held. |
| `TopologyTurnSeesNoOldRouteDivision` | Invariant | A topology turn that has drained the earlier batch writes sees none of their divisions. |
| `TurnWaitsForOneDivisionPerRun` | Invariant | A waiting turn that is not a read waits for at most one division of each run. |
| `RunsCapped` | Invariant | The shard root holds a bounded number of runs. |
| `SerialTurnEventuallyRuns` | Liveness | Divisions never starve a serial turn. |
| `DivisionEventuallyCompletes` | Liveness | A division taken off a write is completed and linked with no further write. |
| `NoRowLost` | Invariant | A restart can read the newest acknowledged row of every key again, whatever a rebuild and a division of its leaf do. |
| `OpenLeafHoldsItsRows` | Invariant | A leaf that no rebuild has emptied holds the newest row of every key it declares. |
| `DivisionEnds` | Liveness | A division that has begun is finished. |
| `LeafReturns` | Liveness | A leaf that a rebuild has emptied comes back. |
| `QuietLeafComesBackUnder` | Liveness | Once writes stop, a leaf with a request outstanding comes back within its capacity. |
| `ParentLeadsToTheOwner` | Invariant | A call for any key gets to the leaf that owns it. |
| `NoTwoLeavesStartAtOneKey` | Invariant | No two leaves in use start at one key. |
| `OldNextLeafStays` | Invariant | The old next leaf of an open division stays until the division has linked it back. |
| `NothingIsLost` | Invariant | A new leaf that opens again shows every amount the counter had. |
| `NothingComesBack` | Invariant | It shows nothing that was deleted. |
| `LateIncreaseCounts` | Invariant | An increase that was still being logged when the old leaf opened again counts once it is read. |
| `ArrivalIsRight` | Invariant | With the row that arrives, an open new leaf shows what the old one had. |
| `AcknowledgedIsFound` | Invariant | A single read finds every acknowledged value, but for a row that has not moved yet beside a new leaf that v10.6.0 has divided. |
| `NothingIsReplaced` | Invariant | A create-only write replaces no acknowledged value. |
| `ScanFindsEveryKey` | Invariant | A scan along the leaf chain finds every acknowledged value. |
| `ChainIsInOrder` | Invariant | Each leaf ends where the next one begins. |
| `NoLeafDropsOut` | Invariant | Every leaf the parent names, and every new leaf it does not know yet, is in the chain. |
| `NoKeyBelowTheRange` | Invariant | No leaf holds a key below its range. |
| `EveryDivisionEnds` | Liveness | A division that has begun is finished. |
| `ReadFindsEveryKey` | Invariant | A single read finds every acknowledged key, unless a bulk append has still to hand it over. |
| `NoRowTwice` | Invariant | No leaf holds a row above its range once no bulk append is unfinished, so none is counted twice. |
| `AppendEnds` | Liveness | A bulk append that is made again until it succeeds ends. |

## Defects this specification found

| Issue | Defect | Mutation |
|-------|--------|----------|
| #4795 | A root crash after a leaf split completes but before the root records its link intent strands a populated, chained sibling no parent routes to, and its WAL pin freezes the trim floor. Fixed: the donor persists a marker that recovery re-surfaces until the root acknowledges. | `LinkObligationDurableNoMarker` |
| #4815 | A reclaimed leaf could be unlinked from its predecessor while still routed, then reactivate and accept a write before the parent route was retired. Fixed: persist a retirement latch before granting unlink and restore it on activation. | `RetirementGrantWithoutLatch` |
| #4818 | A failed successor back-link write during reclaim could be followed by victim clear and marker completion, stranding a stale backward pointer without durable repair intent. Fixed: retain the victim and marker until repair succeeds. | `ClearBeforeBackLinkRepair` |
| #4914 | A leaf linking its split from inside its capture turn could make the parent overflow, and the new internal sibling's `SetParentAsync` and `GetChildDigestSnapshotAsync` callbacks then queued behind that same turn. Only the call timeout broke the cycle, failing an acknowledged write. Fixed: both callbacks are `[AlwaysInterleave]`, and the leaf serialises its storage writes and clear behind a persist-write gate. | `SetParentQueuedBehindCapture` |
| #4918 | A capture nested inside a foreground split's checkpoint-hint loop linked its pending split by calling the shard root while the leaf's split gate was held; a parent overflow's `SetParentAsync` into that leaf then waited on the gate, and the root waited on the callback. Fixed: the nested capture defers the link while the gate is held, leaving the durable marker for the next capture. | `NestedCaptureLinksUnderGate` |
| #4919 | A leaf split holding its split gate called a neighbour's `SetNextSiblingAsync` / `SetPrevSiblingAsync` while that neighbour was running a non-interleaving capture turn that was itself waiting, through the shard root, on the first leaf's gate; the setters queued behind the turn and the cycle never broke. Fixed: both setters are `[AlwaysInterleave]`, so they wait only on the neighbour's gate holder. | `SiblingSetterQueuedBehindCapture` |
| #6994 | A projection rebuild emptied a leaf in the middle of its division. The division found no rows to move and narrowed the leaf, and they were in neither leaf (found by reading; the model came with the fix). Fixed: the rebuild waits for the division, and an emptied leaf does not divide. | `RebuildDoesNotWait`, `EmptiedLeafStartsDivision`, `EmptiedLeafResumesDivision` |
| #7040 | A leaf that was interrupted in its second division opened from a snapshot older than its first. It held rows it had given away and sent them on, and deleted keys came back (found by a rig; the model came after the fix). Fixed: a division moves only rows of the leaf's own range, and a leaf drops the rows above it. | `MovesRowsAboveTheRange`, `NothingIsDropped` |
| #7085 | In v10.6.0 a counter write divided a leaf without the leaf's gate. Beside another division it could divide the leaf a second time at the same key. The parent then sent every read of the first new leaf's keys to the second one, which was empty (found by a rig; the model came after the fix). Fixed with #6965: every division takes the gate. | `SecondCallTakesNoGate`, `SecondKeyAboveTheFirst` |
| #7100 | A leaf took over its empty next leaf while its own division was open or not known to the parent, or while that next leaf still owed the parent a new leaf. Writes or scans then failed for good, or the new leaf was never linked (found in a review, by reading, the third order while the first two were repaired; the model had the first two conditions, but no next leaf that owes anything). Fixed: neither leaf may have such a division. | `TakesOverDuringADivision`, `TakesOverBeforeTheParentKnows`, `TakesOverALeafThatOwes` |
| #7041 | A batch was settled while its leaf divided. The leaf had looked before its log write whether it declares the key, so the value stayed on the old leaf, where no read found it (shown by a cluster test; the model came after the fix). Fixed: the leaf looks again and sends the value on. | `SettledValueStaysAtTheDonor` |
| #7047 | A write or a batch's value reached the old leaf while a division was moving its keys, after a newer row of the same key had moved. The old leaf stored the older value, and reads returned it until the division ended (found by this model for a batch's value, and in a review for other writes; then shown by tests). Fixed: the value goes to the leaf that has the row. The first repair sent it as soon as the old leaf's chain pointer named the new one in memory. This model showed that a leaf lost before it had stored the pointer came back without the confirmed key if its snapshot claimed the record; now it waits for that. It also handed on what the old leaf read from the log while it opened, and the new leaf passed over a batch that it was told of at its birth: a counter or set that the batch had created was lost if the old leaf had stopped between that birth and the copy of the row (found by random stories, then added to this model). Now an opening leaf keeps such a value, and no snapshot is taken while rows may be away, so that it also reads back what is newer. | `OlderValueLandsBesideTheMovedRow`, `ValueLeavesBeforeTheChainIsStored`, `OpeningHandsTheBatchsValueOn`, `SnapshotTakenWhileRowsAreAway` |
| #7080 | A new leaf read the last increase of a counter from the log and then the whole row that the division had logged with the same stamp. The larger bytes won, and the other amounts could be lost (found by a search with failing snapshot saves). The model showed that joining equal stamps is not enough. Fixed: the record says that it is a counter and names the delete under it, the two are joined whatever their stamps, and every increase names the delete under its row. | `LargerBytesWin`, `OnlyEqualStampsAreJoined`, `OnlyTheFirstChangeNames` |
| #7084 | A division stopped while its rows were still moving, and the new leaf divided itself before it went on. A delete for a row that had not moved yet found nothing at the leaf the parent led to, and the row came later: a deleted key was back. A create-only write replaced an acknowledged value in the same way. And when the first division went on, it gave its new leaf once more the next leaf it was born with, so that a leaf dropped out of the chain (the last found by reading and by a search, the others in a review; the model came with the fix). Fixed: a new leaf does not divide until the division that made it has ended, a leaf gets its neighbours only at its birth, and a late row goes along the chain. | `HalfDividesBeforeTheEnd`, `HalfDividesAndAValueIsReplaced`, `EndForgetsWhatIsBehind`, `LateRowsStayOnTheNewHalf` |
| #7109 | A division was interrupted before it had handed over a delete, for longer than the grace period. Compaction removed the delete, and the new leaf kept an older row: a deleted key was back until that leaf opened again (found in a review; the model came after the fix). Fixed: compaction leaves alone what an open division still has to hand over. | `CompactionTakesWhatIsHandedOver` |
| #7115 | A conditional write beside an open batch took a key for absent because the batch held a prepared value of it, and replaced a value every read still returned (found by reading while another module was changed; the model came with the fix). Fixed: the write decides on what a read returns, and looks again after it has waited for the outcome. | `HeldKeyCountsAsAbsent` |
| #7117 | A batch created a key and its leaf divided before the commit. The new leaf was told of the batch only for keys that had a row. After the commit, and until the value came, it took the key for absent: a read showed the batch's other keys without it, and a conditional write replaced the value for good (found by this model, then shown by a test, which also found reads with a version, scans and counts that did not ask about a mark at all). Fixed: a division marks every prepared key that moves, and every read of a marked key asks. | `NewKeyNotMarked`, `MarkOfADeletedKeyIgnored`, `MarkedRowServed` |
| #7119 | A plain write came after a batch had prepared the key, and its row had moved to a new leaf. Once the batch had committed, a read at the old leaf returned the batch's older value until it was delivered: that leaf compared the prepared value with its own rows only (found by this model, then shown by a test). Fixed: it asks the leaf that has the row, and the newer value counts. | `OlderPreparedValueServed` |
| #7076, #7090 | A bulk append took the old half of a divided leaf for the shard's last leaf. It stored keys there, where no read looks, and attached its leaves behind it, so that the new half dropped out of the chain (found by tests; the model came with the fix). Fixed: the append follows the chain, goes past a leaf only once its division has ended, and a leaf that has divided refuses the new leaves and names its half. | `AttachesBehindTheOldHalf`, `FillIgnoresTheRange`, `OpenDivisionIsNotNamed`, `GraftPassesAnOpenDivision` |
| #7090 | The leaf that a bulk append had gone behind got rows back that it had handed over, when it opened again, and was counted with them (found by a search with a running cluster; the model came with the fix). Fixed: it drops them before its first count or scan, unless an append is unfinished. | `OpenedLeafKeepsItsOldRows`, `DropsRowsOfAnUnfinishedAppend` |
| #7095 | If a bulk append broke off before it had attached its new leaves, one of them could divide, and the parent took its half although the leaf was not in the tree (found by the model; that production got there is by reading). Fixed: a leaf without a parent divides only once the tree leads to it. | `DividesBeforeItIsAttached` |
| #7048 | A leaf divided while a bulk append still had to take a row from it. When it opened again it removed every row from its split key up, that one too (found by this model). Fixed: it asks the shard root first, and keeps the rows while an append is unfinished. | `OpeningForgetsABulkAppend` |
| #7121 | The new leaves of a bulk append that broke off and was never made again stayed outside the tree and held the log back (found by reading; the model came with the fix). Fixed: the shard root clears those the tree does not lead to. | `LeftOverLeafStays`, `LeftOverLeafIsInTheTree`, `LeftOverLeafIsStillNamed` |
| #7122 | A new leaf of a stored bulk append could not open, and a rebuild left it out. If it had to take a row, no call to the shard succeeded any more (found by reading; the model came with the fix). Fixed: the rebuild opens it, and the append writes its entries again. | `RebuildLeavesTheNewLeafOut`, `RebuiltLeafCountsAsWhole` |
| #7139 | The leaves and parents of a bulk load that broke off before it published its tree stayed in storage, and the leaves held the log back (found by reading). Fixed: the shard's row names the load before its first leaf, and the shard root clears what it left. | `LoadLeavesNoNote`, `BrokenLoadIsNeverCleared`, `PurgeMissesTheParts` |
| #7145 | A write was confirmed in the new tree of a bulk load before the shard's row named it, and was gone after a crash (found by a test for #7139). Fixed: a call that meets such a tree waits for the row, stores it, or fails. | `WriteEntersAnUnstoredTree` |
| #7090 | A write that completed the graft of an earlier append and came to its end late removed the graft of a later one from the store. If the shard root stopped then, rows were left where no read looks (found by reading while the model got its second caller). Fixed: it removes only its own. | `RemovesTheGraftOfALaterAppend` |

## What the assurance covers, and what it does not

`SplitLink` covers one split of one leaf with one root crash. `BPlusTopology`
covers one bounded split/fold with writes interleaved at transfer boundaries and
models marker-based recovery of a born, unlinked sibling. `BPlusCascade` starts
at three levels and reaches six in its checked instance; its transitions are
level-indexed, but the finite TLC run is not an unbounded-height proof.
`BPlusReclaimRecovery` checks that a routed victim remains durable and
write-protected until the route is retired, that unlink retains its recovery
marker until the successor back link is repaired and the victim is cleared, and
that crash recovery eventually completes the obligation. `SplitLinkTurns`
checks the wait-for graph of one capture-path link through a parent overflow,
and that admitting the seeding callbacks into the busy leaf neither overlaps
two writes on its row nor lets a write land after a clear. `SplitGateCycles` checks the wait-for graph across two leaves, the root's link gate and the parents, with every turn that holds or waits on a split gate, and that every link still lands. `DivisionReads`
checks that a read beside a division never loses an acknowledged key or returns an
older version, and that a conditional write is decided by the leaf that commits it and on what a read returns,
with a crash of the donor at any point and beside a batch that is open, has ended or is settled (#7041); the defect it reproduces (#6951) was found by
measurement, not by the model. `DivisionTurns`
checks how long serial turns wait for the divisions the shard root drives, and that
every division taken off a write completes. `RebuildDivision` checks that a projection
rebuild beside a division loses no row. `SecondDivision` checks that a leaf which
divides twice hands on no row it had given away before (#7040), and that its parent
still leads to the owner of every key when two calls or two activations divide it. `OverlappingLeaves`
checks that a tree in which v10.6.0 has done that at two different keys is read right (#7087). `DivisionTransfer`
checks that a counter keeps its amounts, and gets back none that was deleted, when a
division hands it over (#7080). `ResumedDivision` checks that no leaf drops out, no deleted key
comes back and no value is replaced when a division stops and goes on later (#7084, #7109). `BulkAppendTail`
checks that a bulk append loses no key when the last leaf divides beside it (#7076, #7090). `BulkLoadParts` checks that a bulk load
which breaks off leaves nothing behind, and that no confirmed write is lost with its tree (#7139). The models do not
cover the orphan audit/repair algorithm itself. The existing `ShardOwnership`
models cover range ownership through adaptive shard split, online reshard and
resize. See the refinement notes for bounded claims and abstraction gaps.

## How to run TLC

```powershell
java -cp C:\path\to\tla2tools.jar tlc2.TLC -config SplitLink.cfg SplitLink.tla
```

Pass `-metadir` with a directory outside the repository, or delete the `states/`
directory TLC leaves beside the module. It takes seconds.
