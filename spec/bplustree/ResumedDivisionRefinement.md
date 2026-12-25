# Refinement note: a leaf division that goes on later, mapped to production

This note maps [`ResumedDivision.tla`](ResumedDivision.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A division can stop while its rows are still moving, and the leaf's next activation goes on with it. The new half is in
the chain by then. In v10.6.0 it could divide as well, and its own half was linked. Two things followed:

- **A leaf dropped out of the chain** (`EndForgetsWhatIsBehind`). The end of the first division gave the new half once
  more the next leaf it was born with. Scans, counts and range deletes then missed the keys of the leaf behind it, and a
  write for them could go back and forth at the gap for ever.
- **A deleted key came back** (`HalfDividesBeforeTheEnd`), and a create-only write replaced a value that was
  acknowledged (`HalfDividesAndAValueIsReplaced`). A row that had not moved yet was missing at the leaf the parent
  led to. A delete found nothing there and logged nothing, and the row came later.

A new half now waits: it does not divide until the division that made it has ended. That excludes both. A half that v10.6.0
has left can have divided already, so two older rules stay: a leaf gets its neighbours only at its birth, and a row
goes along the chain to the leaf that covers it (`LateRowsStayOnTheNewHalf`), but not past a gap (`RowGoesPastAGap`).

A delete can land on the old leaf after an older row of its key has moved. The division hands it over at its end. If the
division stops before that for longer than the grace period, compaction removed the delete, and the key was back
(#7109, `CompactionTakesWhatIsHandedOver`). Compaction now leaves alone what lies from the split key on until
the division has ended.

The first fault was found by reading and by a search with small leaves. The second was found in a review: the first
version of this model had no delete and no create-only write, and moved all rows at once. It could show a late
write only, and its note said that nothing is lost, which was wrong.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `start`, `end`, `next` | Each leaf's range and the leaf behind it. | `LeafNodeState.LowKeyInclusive`, `LeafNodeState.HighKeyExclusive` and `LeafNodeState.NextSibling`. |
| `rows` | The version each leaf holds of each key. | The row cache. |
| `parent` | The parent's entries. | `InternalNodeState.Children`. |
| `owing` | New halves that the parent does not know. | `LeafNodeState.UnlinkedSplitSiblingId` and `ShardRootState.PendingChildLinks`. |
| `open`, `made` | Divisions that have begun and not ended, and how many have begun. | `LeafNodeState.SplitInFlight`, `LeafNodeState.SplitKey`, `LeafNodeState.SplitSiblingId` and `LeafNodeState.OldNextSibling`. |
| `ver`, `tombs` | The newest version, and the versions that are deletes. | The rows' stamps, and their tombstone flag. |
| `truth`, `replaced` | What the clients were told last, and whether a create-only write went against it. | Modelling devices: what the callers know. |
| `cuts` | Gaps that v10.6.0 has made in the chain. | No counterpart: what an older build has left. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(k)` | A client writes a key. A leaf passes on what lies above its range, and a call that no leaf covers fails. | `BPlusLeafGrain.SetAsync` with `BPlusLeafGrain.HasMovedRight`. | Yes: `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions` and `DivisionResumedAfterItsNewLeafDividedIntegrationTests.A_write_for_a_leaf_missing_from_the_chain_fails_and_does_not_block_the_shard`. |
| `Delete(k)` | A client deletes a key. Where the leaf finds nothing, nothing is stored. | `BPlusLeafGrain.DeleteTrackedAsync`. | Yes: `LeafSplitPointReadWindowIntegrationTests.A_key_deleted_on_a_dividing_leaf_reads_as_absent`. |
| `Create(k)` | A client writes a key only if it is not there. | `BPlusLeafGrain.GetOrSetCoreAsync` and `BPlusLeafGrain.SetIfVersionCoreAsync`. | Yes: `LeafSplitPointReadWindowIntegrationTests.A_conditional_write_that_reaches_a_dividing_leaf_decides_on_the_moved_value`. |
| `Compact(l, k)` | Compaction removes a delete or an expired value, but not one that an open division still has to hand over. | `BPlusLeafGrain.CompactTombstonesCoreAsync`, which asks `BPlusLeafGrain.IsHandedOver`. | Yes: `BPlusLeafGrainTests.Compaction_leaves_what_an_interrupted_division_hands_over` and `CompactionDuringInterruptedDivisionIntegrationTests.What_compaction_would_remove_is_handed_over_first`. |
| `BeginDivision(l, s)` | A leaf stores that it divides, at a key inside its range. A new half waits until the division that made it has ended. | The first part of `BPlusLeafGrain.SplitAsync`, behind `BPlusLeafGrain.IsDonorStillDividingAsync`. | Yes: `SplitLeafBirthPublicationIntegrationTests.Split_birth_failure_keeps_the_chain_readable_and_reactivation_resumes_the_intent` and `DivisionResumedAfterItsNewLeafDividedIntegrationTests.New_leaf_divides_only_after_the_old_one_has_ended_and_a_key_deleted_meanwhile_stays_deleted`. |
| `BearHalf(l)` | The new half gets its range and its neighbours, and goes behind the leaf. | The first part of `BPlusLeafGrain.CompleteSplitAsync`, with `BPlusLeafGrain.InitializeSiblingAsync`. | Yes: `SplitLeafBirthPublicationIntegrationTests.Split_birth_failure_keeps_the_chain_readable_and_reactivation_resumes_the_intent` and `BPlusLeafGrainSiblingInitTests.InitializeSibling_again_keeps_the_new_half_of_a_leaf_that_has_divided`. |
| `MoveRow(l, k)` | A row moves to the new half, which passes on what lies above its range. | The transfer in `BPlusLeafGrain.CompleteSplitAsync`, with `BPlusLeafGrain.HandOnAsync` in the new half. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.A_resumed_division_after_an_interruption_loses_and_duplicates_nothing` and `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `EndDivision(l)` | With no row left the leaf ends at the split key, perhaps in its next activation. | The last part of `BPlusLeafGrain.CompleteSplitAsync`, also through `BPlusLeafGrain.CompleteRecoverySplitHoldingGateAsync`. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.A_resumed_division_after_an_interruption_loses_and_duplicates_nothing` and `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `Link(h)` | The parent takes a new half. | `ShardRootGrain.LinkSplitAsync` into `BPlusInternalGrain.AcceptSplitAsync`. | Yes: `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `OldBuildCuts(l)` | A silo of v10.6.0 goes on with a division and takes the leaf behind the new half out of the chain. | A row write by v10.6.0. **Environment action.** | Yes: `DivisionResumedAfterItsNewLeafDividedIntegrationTests.A_write_for_a_leaf_missing_from_the_chain_fails_and_does_not_block_the_shard`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `AcknowledgedIsFound` | A single read finds every acknowledged value, but for a row that has not moved yet from a leaf whose half v10.6.0 has divided. | Yes: `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `NothingComesBack` | A key that was deleted, or was said not to be there, stays away. | Yes: `DivisionResumedAfterItsNewLeafDividedIntegrationTests.New_leaf_divides_only_after_the_old_one_has_ended_and_a_key_deleted_meanwhile_stays_deleted`. |
| `NothingIsReplaced` | A create-only write replaces no acknowledged value. | Yes: `LeafSplitPointReadWindowIntegrationTests.A_conditional_write_that_reaches_a_dividing_leaf_decides_on_the_moved_value`. |
| `ScanFindsEveryKey` | A scan along the leaf chain finds every acknowledged value. | Yes: `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `ChainIsInOrder` | Each leaf ends where the next one begins, so no key belongs to two leaves and none to no leaf. | Yes: `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `NoLeafDropsOut` | Every leaf that the parent names, and every new half it does not know yet, is in the chain. | Yes: `BPlusLeafGrainSiblingInitTests.InitializeSibling_again_keeps_the_new_half_of_a_leaf_that_has_divided` and `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `NoKeyBelowTheRange` | No leaf holds a key below its range, where no read and no later division would find it. | Yes: `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `EveryDivisionEnds` | A division that has begun is finished, by a later activation if need be. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.A_resumed_division_after_an_interruption_loses_and_duplicates_nothing`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A half that v10.6.0 has divided early.** If the first division has not ended when the tree is upgraded, a row that has not
  moved yet is not found by a single read until it has (`UnmovedRowIsOutOfSight`). A delete of it stores nothing, so
  the key comes back, and a create-only write replaces the value. The configuration `OldHalf` has this state. It
  checks that every leaf and every row stay in the chain, and leaves out `NothingComesBack` and `NothingIsReplaced`,
  which do not hold there.
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`, `BPlusLeafGrain.HandOnAsync`.
- **No clear answer about the first division.** A new half waits for as long as the leaf before it says that it is dividing
  into it. If that leaf does not say clearly, the new half divides after ten minutes
  (`BPlusLeafGrain.DonorDivisionWaitLimit`): the leaf cannot be read, or it still declares the range on v10.6.0 or in a
  chain that is damaged. If the first division is in fact still open then, a deleted key can come back, as from a half
  that v10.6.0 has left. The ten minutes are counted in memory. A half that is opened again more often than that, and
  never gets a clear answer, never divides. The model's new half always gets an answer.
  Production symbols: `BPlusLeafGrain.IsDonorStillDividingAsync`, `BPlusLeafGrain.DonorDivisionWaitLimit`.
- **The end of a division is stored at once.** In production the leaf says that it has ended a moment before that is stored,
  and its silo can stop in between. The division is open again then, and the new half may divide. All rows
  had moved by that time, so by reading only older copies are sent again.
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`, `BPlusLeafGrain.GetKeyRangeAndPrevSiblingAsync`.
- **A chain that is damaged already.** A tree in which v10.6.0 has left a gap keeps it. A call for a key in the gap
  fails, and a row stays where it is. The configuration `OldGap` checks only that no row goes past it.
  Production symbols: `BPlusLeafGrain.HandOnAsync`.
- **Rows move one by one.** In production they move in batches. A read, a delete or a create-only write that comes through the
  dividing leaf asks the new half for a row that has moved; how it does is
  [`DivisionReads`](DivisionReadsRefinement.md)'s subject.
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`, `BPlusLeafGrain.ResolveConditionalWriteLeafAsync`.
- **When compaction may remove an entry.** The model removes a delete at any time, which is more than the grace period
  allows. An expired value is not a state of its own; for this order it is the same as a delete. An older row that comes
  from the log, a peer or another shard is not in the model.
  Production symbols: `BPlusLeafGrain.CompactTombstonesCoreAsync`.
- **The way back.** The links to the leaf before are not in the model. The end of a division leaves the old next
  leaf's link alone if the new half has divided.
  Production symbols: `BPlusLeafGrain.SetPrevSiblingAsync`.
- **A bulk append behind the new half.** An append can attach its leaf there while the division is open. Its order is
  not in the model.
  Production symbols: `ShardRootGrain.BulkAppendAsync`.
- **The log and an older stamp.** A leaf that opens again has all its rows, and every write gets the newest version when it
  lands. Which leaf exceeds its limit is not modelled: any leaf can divide.
  Production symbols: `BPlusLeafGrain.TrySplitForByteOverflowAsync`.
- **The instance is small.** Four keys, of which clients use two, two leaves at the start, two divisions and three calls,
  under one parent.
  No production symbol: the gap bounds the checked instance.
