# Refinement note: a leaf that divides twice, mapped to production

This note maps [`SecondDivision.tla`](SecondDivision.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A leaf that is interrupted in its second division can open from a snapshot older than its first.
It then holds rows it had given away, and the division sent them on (#7040). `DivisionReads` did not
show this: it has one division, and its leaf always comes back with its newest state.
`MovesRowsAboveTheRange` is production before the fix.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `own` | The leaf whose range holds a key. | `LeafNodeState.LowKeyInclusive` and `LeafNodeState.HighKeyExclusive`. |
| `rows` | Each leaf's rows. | The row cache. |
| `ver`, `gone` | The newest version of each key, and whether it is a delete. | The leaf's log. |
| `snap` | The leaf's stored snapshot. | `LeafSnapshotBlob`. |
| `made`, `split`, `moved` | The divisions begun, the split key of the open one, and whether it has moved its rows. | `LeafNodeState.SplitKey` and the state of `BPlusLeafGrain.CompleteSplitAsync`. |
| `owed` | A bulk append has not handed its row over yet. | `HasPendingBulkOperation` of the shard root's sampling status. |
| `crashes` | Lost activations. | A bound of the instance. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(k, del)` | The owner of a key stores its second version, a value or a delete. | The leaf's write path. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `Snapshot` | The leaf stores a snapshot. | `BPlusLeafGrain.CaptureSnapshotCoreAsync`. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `Begin(s)` | A division stores its split key. | `BPlusLeafGrain.SplitAsync`. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `Move` | It moves the rows of the leaf's range at or above the split key to the new leaf, which keeps the newer ones. | `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.Resumed_division_sends_no_row_above_the_range_it_had_before`. |
| `Narrow` | The leaf gives up that part of its range. | The end of `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `Crash` | The activation is lost. The next one opens from the snapshot and the log. | `BPlusLeafGrain.TryRehydrateFromSnapshotAsync` with `BPlusLeafGrain.DropRowsTransferredByACompletedSplit`, and the replay. **Environment action.** | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `Drop` | The leaf drops the rows above its range. | `BPlusLeafGrain.DropRowsAboveRangeAsync`. | Yes: `BPlusLeafGrainTests.Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy`. |
| `HandOver` | A bulk append hands its row to its new leaf. | The shard root's bulk append. | Yes: `BPlusLeafGrainTests.Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy`. |
| `TakeOver` | The leaf takes over the range of an empty neighbour, once it holds no old row there. | The widening in `BPlusLeafGrain.TryUnlinkSuccessorAsync`. | Yes: `BPlusLeafGrainTests.Leaf_that_takes_over_an_empty_neighbour_does_not_bring_back_what_was_deleted_there`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `OwnRowsAreCurrent` | A row that a leaf holds for a key of its own range is the newest one. | Yes: `BPlusLeafGrainTests.Leaf_that_takes_over_an_empty_neighbour_does_not_bring_back_what_was_deleted_there` and `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one`. |
| `NewLeavesHoldOnlyTheirs` | A new leaf holds no row outside its range. | Yes: `BPlusLeafGrainTests.Resumed_division_sends_no_row_above_the_range_it_had_before`. |
| `NoRowIsLost` | The newest row of every key that is not deleted is in some leaf. | Yes: `BPlusLeafGrainTests.Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy` and `BPlusLeafGrainTests.Rows_above_the_range_stay_when_the_shard_does_not_answer`. |
| `RowsAboveTheRangeGo` | A row above a leaf's range does not stay. | Yes: `RowsAboveRangeIntegrationTests.Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one` and `BPlusLeafGrainTests.Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A lost activation while a bulk append still has a row to take.** After a completed division the
  opening removes every row from the split key up, the one still owed included. That is a known issue
  (#7048) which this model has found. It loses no activation at that moment.
  Production symbols: `BPlusLeafGrain.DropRowsTransferredByACompletedSplit`.
- **The log always gives the newest row.** An opening finds the newest row of every key in the leaf's
  range. [`WalBirthPosition`](../wal/BirthPositionRefinement.md) checks when that holds.
  No production symbol: the gap leaves this to another model.
- **A division moves its rows at once.** Production moves them in batches and sweeps again before it
  narrows the range. [`DivisionReads`](DivisionReadsRefinement.md) has the single steps, for one key.
  Production symbols: `BPlusLeafGrain.RemoveTransferredRows`.
- **The new leaves are never lost.** They keep what they were given, as their own log lets them.
  No production symbol: the gap bounds the checked instance.
- **The instance is small.** One leaf, three keys, two divisions, each key written once more, and two
  lost activations.
  No production symbol: the gap bounds the checked instance.
