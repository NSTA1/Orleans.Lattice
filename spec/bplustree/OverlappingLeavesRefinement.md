# Refinement note: a leaf that claims keys of the next one, mapped to production

This note maps [`OverlappingLeaves.tla`](OverlappingLeaves.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

[`SecondDivision`](SecondDivisionRefinement.md) shows how v10.6.0 could divide one leaf twice, and that this no longer
happens. This model starts from a tree in which it has happened, with a higher key the second time (#7087). The chain is
then the old leaf, the second new leaf, which has no keys, and the first new leaf. The old one ends above where the
first new one begins. The model checks how the leaf is read right from then on, and that nothing is lost or brought back.

The leaf corrects its own end and nothing else. Whether a row past it is an old copy or the only copy of a write, no
leaf can tell. So the row is neither handed on nor dropped.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `kind` | What v10.6.0 left: a leaf divided twice, one that divides now, or a sound one. | The start of the instance. |
| `first` | The old leaf's row of the key. | A row of the row cache from before the upgrade. |
| `twin` | The second new leaf, which has no keys. | A leaf for which `BPlusLeafGrain.RangeIsEmpty` holds. |
| `end` | Where the old leaf ends. | `LeafNodeState.HighKeyExclusive`. |
| `up` | The old leaf is open. | The activation, once it has read its log. |
| `asked` | It knows its end. | `LeafNodeState.NextLeafBegan` is not null. |
| `here` | The row, as reads see it. | The row cache. |
| `aside` | The row, set aside. | `_rowsPastTheEnd` of the activation. |
| `snap` | The row in the stored snapshot. | `LeafSnapshotBlob`. |
| `log` | The log still has the row's record. | The WAL. |
| `owned` | The next leaf's row. | That leaf's row cache. |
| `ver`, `gone` | The newest version of the key, and whether it is a delete. | The next leaf's log. |
| `moved` | A division has moved the row. | The state of `BPlusLeafGrain.CompleteSplitAsync`. |
| `taken` | The old leaf has taken over the next one's range. | The result of `BPlusLeafGrain.TryUnlinkSuccessorAsync`. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Crash` | The activation is lost. | None: the host goes. **Environment action.** | Yes: `BPlusLeafGrainTests.A_leaf_that_claims_keys_of_its_next_leaf_ends_where_that_begins_and_keeps_its_rows_of_them_unseen`. |
| `Open` | The leaf opens from its snapshot and its log. If it has corrected its end before, it sets the rows past it aside. | `BPlusLeafGrain.SetAsideRowsPastTheEnd`, after the replay. | Yes: `BPlusLeafGrainTests.A_leaf_that_claims_keys_of_its_next_leaf_ends_where_that_begins_and_keeps_its_rows_of_them_unseen`. |
| `Ask` | Before it answers a walk or a range delete, or takes over a range, the leaf asks its next leaf where that begins and ends there, once a snapshot has the rows past it. | `BPlusLeafGrain.CompareEndWithNextLeafAsync` and `BPlusLeafGrain.EndWhereTheNextLeafBeginsAsync`. | Yes: `BPlusLeafGrainTests.A_leaf_that_claims_keys_of_its_next_leaf_ends_where_that_begins_and_keeps_its_rows_of_them_unseen`, `BPlusLeafGrainTests.A_leaf_asks_where_its_next_one_begins_for_the_first_walk_only` and `BPlusLeafGrainTests.A_leaf_stays_as_it_is_while_it_cannot_ask_or_store`. |
| `Snapshot` | The leaf stores a snapshot, with the rows it has set aside. | `BPlusLeafGrain.CaptureSnapshotCoreAsync` with `BPlusLeafGrain.RowsPastTheEndToStore`. | Yes: `BPlusLeafGrainTests.A_leaf_that_claims_keys_of_its_next_leaf_ends_where_that_begins_and_keeps_its_rows_of_them_unseen`. |
| `Trim` | The log is trimmed. | The WAL's garbage collection. **Environment action.** | Yes: `LeafDividedTwiceIntegrationTests.Tree_whose_twin_leaf_begins_at_a_higher_key_keeps_every_key`. |
| `Write(del)` | A call writes or deletes the key. The parent sends it to the next leaf. | The write path. | Yes: `LeafDividedTwiceIntegrationTests.Tree_whose_twin_leaf_begins_at_a_higher_key_keeps_every_key`. |
| `CleanUp` | Compaction removes a deleted row. | `BPlusLeafGrain.CompactTombstonesCoreAsync`. | Yes: `LeafDividedTwiceIntegrationTests.Tree_whose_twin_leaf_begins_at_a_higher_key_keeps_every_key`. |
| `TakeEmpty` | The leaf without keys is taken out of the chain. | `BPlusLeafGrain.TryUnlinkSuccessorAsync`, which changes no end then. | Yes: `LeafDividedTwiceIntegrationTests.Tree_whose_twin_leaf_begins_at_a_higher_key_keeps_every_key`. |
| `TakeNext` | The old leaf takes over the range of the next one, which is empty, unless it has rows set aside. | `BPlusLeafGrain.TryUnlinkSuccessorAsync` with `BPlusLeafGrain.HasWidenBlockingState`. | Yes: `BPlusLeafGrainTests.A_leaf_with_rows_set_aside_takes_over_no_range_and_is_not_taken_over`. |
| `Move` | A division moves the row. | `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.Resumed_division_sends_no_row_above_the_range_it_had_before`. |
| `EndDivision` | The leaf ends at the split key. | The end of `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `ScansSayWhatReadsSay` | A walk that has passed the old leaf has read no key of the next one there, so it does not leave that one out. | Yes: `LeafDividedTwiceIntegrationTests.Tree_whose_twin_leaf_begins_at_a_higher_key_keeps_every_key` and `BPlusLeafGrainTests.A_leaf_that_claims_keys_of_its_next_leaf_ends_where_that_begins_and_keeps_its_rows_of_them_unseen`. |
| `NothingIsThrownAway` | The old leaf keeps every row past its end. | Yes: `BPlusLeafGrainTests.A_leaf_that_claims_keys_of_its_next_leaf_ends_where_that_begins_and_keeps_its_rows_of_them_unseen` and `BPlusLeafGrainTests.A_leaf_stays_as_it_is_while_it_cannot_ask_or_store`. |
| `TheOwnerIsCurrent` | The leaf that owns the key has its newest version, and an old copy never replaces it. | Yes: `LeafDividedTwiceIntegrationTests.Tree_whose_twin_leaf_begins_at_a_higher_key_keeps_every_key` and `BPlusLeafGrainTests.A_leaf_with_rows_set_aside_takes_over_no_range_and_is_not_taken_over`. |
| `SoundTreesAreLeftAlone` | A leaf that ends where the next one begins, or that divides, sets nothing aside. | Yes: `BPlusLeafGrainTests.A_leaf_asks_where_its_next_one_begins_for_the_first_walk_only` and `BPlusLeafGrainTests.A_leaf_stays_as_it_is_while_it_cannot_ask_or_store`. |
| `NoMovedRowIsLost` | The row of a division under way is on one of the two leaves. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **Until the leaf has asked, a walk can miss keys as before.** That is so while the next leaf does not answer within two
  seconds, a bulk append is not finished, or no snapshot can be stored. The leaf then answers the walk and asks again
  later. A range delete goes on to the next leaf then. A silo of v10.6.0 that opens the leaf reads it as it always did.
  Production symbols: `BPlusLeafGrain.EndWhereTheNextLeafBeginsAsync`.
- **A silo of v10.6.0 stores the leaf's row after the correction.** It keeps the lower end and loses
  `LeafNodeState.NextLeafBegan`. The next leaf begins where this one ends then, so an opening on this version takes the rows
  past the end for those of a finished division (#7040) and drops them. The model has no such silo.
  Production symbols: `BPlusLeafGrain.DropRowsAboveRangeAsync`, `LeafNodeState.NextLeafBegan`.
- **A read by key does not ask.** It never finds the wrong leaf. If the leaf asked when it opens, it would wake the next
  leaf, and that one the leaf behind it, so one read could wake a whole shard.
  Production symbols: `BPlusLeafGrain.CompareEndWithNextLeafAsync`.
- **Rows on the leaf without keys.** Of the second division's rows, the counter change that caused it can be there and nowhere
  else. That leaf hands its rows to the leaf that owns them (#7085), before it is taken out of the chain. The model has no
  row there.
  Production symbols: `BPlusLeafGrain.HandOnRowsOfAnEmptyRangeAsync`.
- **What becomes of the rows set aside.** They stay with the leaf for good, and a warning in the log names their number. A
  resize copies what walks read, so the new tree does not have them.
  Production symbols: `BPlusLeafGrain.WarnOfRowsPastTheEnd`.
- **The instance is small.** One key that both leaves claim, two versions, and one write or delete.
  No production symbol: the gap bounds the checked instance.
