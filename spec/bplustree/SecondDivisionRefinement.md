# Refinement note: a leaf that divides twice, mapped to production

This note maps [`SecondDivision.tla`](SecondDivision.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A leaf that is interrupted in its second division can open from a snapshot older than its first.
It then holds rows it had given away, and the division sent them on (#7040). `DivisionReads` did not
show this: it has one division, and its leaf always comes back with its newest state.
`MovesRowsAboveTheRange` is production before the fix.

A leaf can also divide twice at the same key (#7085). In v10.6.0 a counter write called
`BPlusLeafGrain.SplitAsync` without the leaf's gate. It chose its key beside a division under way,
waited for that one to end, and stored the key without looking again. Its new leaf had an empty range,
the parent got a second entry at the key, and sent every read of the first new leaf's keys to the empty
one. A rig found it, and the model was extended after the fix, which came with #6965.
`SecondCallTakesNoGate` is that fault. `SecondKeyAboveTheFirst` is its other shape, in which the leaf
claims keys again that it has given away. A test hit that shape on v10.6.0: a row that arrives between
the two choices can move the middle key. The model had chosen the key and stored it in one step
before, so it assumed the gate.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `own` | The leaf whose range holds a key. | `LeafNodeState.LowKeyInclusive` and `LeafNodeState.HighKeyExclusive`. |
| `rows` | Each leaf's rows. | The row cache. |
| `ver`, `gone` | The newest version of each key, and whether it is a delete. | The leaf's log. |
| `snap` | The leaf's stored snapshot. | `LeafSnapshotBlob`. |
| `chosen` | The split keys that calls have chosen and not stored yet. | The local split key of `BPlusLeafGrain.SplitAsync`, from its choice to the write of the leaf's state. |
| `old` | A split key that an activation had chosen which has been replaced and still runs. | The same, in a second activation of the leaf. |
| `owing` | The divisions that have ended and that the parent does not know, with the leaf that has to tell. | `LeafNodeState.UnlinkedSplitKey` and `LeafNodeState.UnlinkedSplitSiblingId`, and the result on its way to the shard root. |
| `parent` | The parent's entries in their order. | `InternalNodeState.Children`. |
| `retired` | A leaf that has been taken over and still has its entry. | `LeafNodeState.PendingReclaimSuccessorId`. |
| `made`, `split`, `moved` | The divisions begun, the split key of the open one, and whether it has moved its rows. | `LeafNodeState.SplitKey` and the state of `BPlusLeafGrain.CompleteSplitAsync`. |
| `behind` | The leaf that was the next one when the open division began. | `LeafNodeState.OldNextSibling`. |
| `owed` | A bulk append has not handed its row over yet. | `HasPendingBulkOperation` of the shard root's sampling status. |
| `crashes` | Lost activations. | A bound of the instance. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(k, del)` | The owner of a key stores its second version, a value or a delete. | The leaf's write path. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `Snapshot` | The leaf stores a snapshot. | `BPlusLeafGrain.CaptureSnapshotCoreAsync`. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `Choose(s)` | A call takes the leaf's gate and chooses a split key inside the leaf's range, if no division is under way and the parent knows the last one. | `BPlusLeafGrain.SplitIfNeededUnderGateAsync` and the first part of `BPlusLeafGrain.SplitAsync`, with `BPlusLeafGrain.IsAdmissibleSplitPivot`. | Yes: `LeafDividedTwiceIntegrationTests.Counter_increase_and_batch_that_divide_one_leaf_at_once_lose_no_key` and `BPlusLeafGrainTests.Split_repairs_a_pivot_at_or_past_the_high_bound_rather_than_seeding_an_empty_sibling_range`. |
| `Begin` | The writes admitted before it have ended, and the division stores its split key. | The second part of `BPlusLeafGrain.SplitAsync`, after `BPlusLeafGrain.DrainMutationsAdmittedBeforeAsync`. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `OldBegins` | An activation that has been replaced stores its division, since nothing has been stored after the state it has. The leaf opens again and finishes it. | `BPlusLeafGrain.PersistAsync` in a second activation, then `BPlusLeafGrain.CompleteRecoverySplitHoldingGateAsync`. **Environment action.** | Yes: `BPlusLeafGrainBoundedSplitTransferTests.A_resumed_division_after_an_interruption_loses_and_duplicates_nothing`. |
| `Move` | It moves the rows of the leaf's range at or above the split key to the new leaf, which keeps the newer ones. | `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.Resumed_division_sends_no_row_above_the_range_it_had_before`. |
| `Narrow` | The leaf ends at the split key, and has to tell the parent. | The end of `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `Link(e)` | The parent takes the new leaf behind every entry that is not above it, and the leaf notes that. | `BPlusInternalGrain.AcceptSplitAsync` and `BPlusLeafGrain.AcknowledgeSplitLinkRecordedAsync`. | Yes: `BPlusInternalGrainTests.AcceptSplit_inserts_new_separator` and `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling`. |
| `NewLeafDivides(l, s)` | A new leaf divides as well, and has to tell the parent. | The whole of `BPlusLeafGrain.SplitAsync` on that leaf, as one step. | Yes: `LeafReclaimBesideDivisionIntegrationTests.An_empty_leaf_that_owes_the_link_of_its_own_new_leaf_stays`. |
| `Crash(stays)` | The activation is lost, or goes on beside the next one. That one opens from the snapshot and the log. | `BPlusLeafGrain.TryRehydrateFromSnapshotAsync` with `BPlusLeafGrain.DropRowsTransferredByACompletedSplitAsync`, which asks the shard root for an unfinished bulk append, and the replay. **Environment action.** | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one` and `BPlusLeafGrainTests.Rehydrating_a_completed_split_donor_keeps_the_rows_an_unfinished_bulk_append_may_need`. |
| `Drop` | The leaf drops the rows above its range. | `BPlusLeafGrain.DropRowsAboveRangeAsync`, which `BPlusLeafGrain.RequestDivisionOnceRead` has the leaf's timer call (#7152). | Yes: `BPlusLeafGrainTests.Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy` and `BPlusLeafGrainTests.Leaf_asks_again_on_its_own_whether_rows_above_its_range_may_go`. |
| `HandOver` | A bulk append hands its row to its new leaf. | The shard root's bulk append. | Yes: `BPlusLeafGrainTests.Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy`. |
| `TakeOver` | The leaf takes over the range of an empty neighbour, once it holds no old row there. It has no division of its own that is open or that the parent does not know, and the neighbour does not owe the parent a new leaf either (#7100). | The widening in `BPlusLeafGrain.TryUnlinkSuccessorAsync`, which declines while `BPlusLeafGrain.NeedsSplitRecovery` holds, and `BPlusLeafGrain.HasReclaimBlockingState` of the neighbour. | Yes: `BPlusLeafGrainTests.Leaf_that_takes_over_an_empty_neighbour_does_not_bring_back_what_was_deleted_there`, `LeafReclaimBesideDivisionIntegrationTests.The_old_next_leaf_stays_until_the_division_before_it_has_ended`, `LeafReclaimBesideDivisionIntegrationTests.A_new_leaf_stays_until_the_parent_has_linked_it` and `LeafReclaimBesideDivisionIntegrationTests.An_empty_leaf_that_owes_the_link_of_its_own_new_leaf_stays`. |
| `Forget` | The parent removes the entry of the leaf that was taken over. | `BPlusInternalGrain.RemoveChildAsync`. | Yes: `BPlusInternalGrainTests.RemoveChild_routes_the_departed_range_to_the_left_neighbour`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `OwnRowsAreCurrent` | A row that a leaf holds for a key of its own range is the newest one. | Yes: `BPlusLeafGrainTests.Leaf_that_takes_over_an_empty_neighbour_does_not_bring_back_what_was_deleted_there` and `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `NewLeavesHoldOnlyTheirs` | A new leaf holds no row outside its range. | Yes: `BPlusLeafGrainTests.Resumed_division_sends_no_row_above_the_range_it_had_before`. |
| `NoRowIsLost` | The newest row of every key that is not deleted is in some leaf. | Yes: `BPlusLeafGrainTests.Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy` and `BPlusLeafGrainTests.Rows_above_the_range_stay_when_the_shard_does_not_answer` and `BPlusLeafGrainTests.Rehydrating_a_completed_split_donor_keeps_the_rows_an_unfinished_bulk_append_may_need`. |
| `ParentLeadsToTheOwner` | A call for any key gets to the leaf that owns it: by the parent, by the leaf in front of a new one the parent does not know yet, or by asking again. | Yes: `LeafDividedTwiceIntegrationTests.Counter_increase_and_batch_that_divide_one_leaf_at_once_lose_no_key`, `LeafReclaimBesideDivisionIntegrationTests.An_empty_leaf_that_owes_the_link_of_its_own_new_leaf_stays` and `BPlusInternalGrainTests.Route_with_multiple_separators_picks_correct_child`. |
| `NoTwoLeavesStartAtOneKey` | No two leaves in use start at one key. | Yes: `LeafDividedTwiceIntegrationTests.Counter_increase_and_batch_that_divide_one_leaf_at_once_lose_no_key` and `BPlusLeafGrainTests.Split_repairs_a_pivot_at_or_past_the_high_bound_rather_than_seeding_an_empty_sibling_range`. |
| `OldNextLeafStays` | The leaf that was the next one when a division began stays until the division has linked it back to the new leaf. | Yes: `LeafReclaimBesideDivisionIntegrationTests.The_old_next_leaf_stays_until_the_division_before_it_has_ended`. |
| `RowsAboveTheRangeGo` | A row above a leaf's range does not stay. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one` and `BPlusLeafGrainTests.Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **Two activations of one leaf.** The gate belongs to one activation, so it does not keep a second one
  out. What does is the storage: it refuses a write of the leaf's state by an activation that has not
  seen the last one, and the leaf then gives that activation up. `OldActivationIsNotRefused` shows two
  leaves at one key without it. A storage provider that does not check this is not supported. An old
  activation that has already stored its division and goes on moving rows is not in the model.
  Production symbols: `BPlusLeafGrain.PersistAsync`, `TopologySeedPersist`.
- **A call for a key whose first row is not there yet.** `Write` waits for it. In production a leaf can take calls before
  it has all its rows. A delete then finds nothing and logs nothing, a create-only write stores its own value, and
  the row that comes later is live or lost, a known issue (#7097).
  Production symbols: `BPlusLeafGrain.CommitDeleteAsync`, `BPlusLeafGrain.GetOrSetCoreAsync`.
- **The tree is sound at the start.** Every leaf ends where the next one begins. v10.6.0 can have divided a leaf twice so that
  it claims keys the next leaf owns (#7087). [`OverlappingLeaves`](OverlappingLeavesRefinement.md) starts from such a tree.
  Production symbols: `BPlusLeafGrain.IsAdmissibleSplitPivot`.
- **Two conditions that nothing here needs.** `TakeOver` waits for the gate and for a bulk append that is not finished. No
  mutation removes them. A take-over is one step here, so without the gate it only comes before the other call's
  division instead of after it. In production it has several steps with waits between them, and needs the gate. An
  unfinished bulk append is covered by other conditions: if the next leaf is the append's own, by the rule that every key
  there is deleted, and otherwise by the rule that no row lies above the leaf's range.
  Production symbols: `BPlusLeafGrain.TryUnlinkSuccessorAsync`.
- **One parent.** It has one level and does not divide. `BPlusCascade` has the levels, and `SplitLink`
  a report that is lost on its way.
  No production symbol: the other modules' notes map them.
- **The log always gives the newest row.** An opening finds the newest row of every key in the leaf's
  range. [`WalBirthPosition`](../wal/BirthPositionRefinement.md) checks when that holds.
  No production symbol: the gap leaves this to another model.
- **A division moves its rows at once.** Production moves them in batches and sweeps again before it
  narrows the range. [`DivisionReads`](DivisionReadsRefinement.md) has the single steps, for one key.
  Production symbols: `BPlusLeafGrain.RemoveTransferredRows`.
- **The new leaves are never lost.** They keep what they were given, as their own log lets them.
  No production symbol: the gap bounds the checked instance.
- **The instance is small.** One leaf, three keys, two divisions and one of a new leaf, each key written once
  more, and two lost activations of the first leaf.
  No production symbol: the gap bounds the checked instance.
