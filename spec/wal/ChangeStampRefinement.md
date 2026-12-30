# Refinement note: the stamp that a batch's change gives the row, mapped to production

This note maps [`WalChangeStamp.tla`](WalChangeStamp.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage, and none checks
its claims.

The order of atomic batches on a key is that of their prepares, whichever is confirmed first. A change of a counter, set
or map is added to the row when its batch ends, and the row has one stamp for all that is in it. A leaf that prepared, made or read
everything itself has notes of the order. One that was given the row, by a division or in a snapshot, has the
stamp alone (`BPlusLeafGrain.GoesAboveRow`). It takes the row for older than an open value or delete if the stamp is.

One rule therefore gives the stamp, on the running leaf, on a new leaf and in an opening (`BPlusLeafGrain.StampOfChange`): **just above the change's own prepare, the row,
and the newest delete or plain value known under it.**

- Above its prepare, or a delete that was prepared before it lies over it (`ChangeStampGoesByTheRowAlone`).
- Above the row and the delete under it, or a reader takes the change for deleted (`ChangeStampGoesByThePrepareAlone`,
  `ChangeStampForgetsTheDeleteUnder`).
- Never above the leaf's clock. That is past every prepare so far, and a value that was prepared later is lost on the next leaf
  (`ChangeStampNewLeafGoesByItsClock`).

**The room.** A leaf's clock can run ahead of the time, after a row from another silo or cluster for example. Its stamps are then one step
apart, and the end of an older change reaches the prepare that comes next (`ChangeStampPrepareTakesTheNextStep`). So a prepare
takes the next tick of the time, and all that is stamped just above something older stays below it. Room above the prepare
does not do: a direct change takes its stamp from the clock, just before the next prepare
(`ChangeStampRoomLiesAboveThePrepare`).

**The older changes.** The rule alone is not enough. The end of a value or delete also removes the open changes that were prepared
before it. Otherwise they are added on top when they end (`ChangeStampLeavesOlderChangesOpen`).

**The condition, `StampTellsAll`:** the key moves, and a snapshot is stored, only while nothing in the row was prepared or made after a
value or delete that is still open. No stamp can say of such a row that a part of it is older than the open batch and a part newer. The
mutations `ChangeStampMovesALaterPart` and `ChangeStampSavesALaterPart` lift the condition, and the confirmed value is lost. Production does not keep
it in every order. What is lost then is among the rare exceptions in [`atomic-writes.md`](../../docs/lattice/atomic-writes.md)
(#7182). A search over the same rules shows what would lift it: the new leaf and the snapshot have to name, with its
place, every change and every plain value that made the row newer than the open batch.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `call`, `turn` | The calls with their stamps, and in which order they ended. | `WalRecord` with `WalRecord.Timestamp`, and the batch's state in `ITxRegistryGrain`. |
| `clock` | The last stamp that the leaf gave. | `LeafNodeState.Clock`. |
| `leaf` | The row with its stamp and the delete under it, and the batches the leaf holds open. | `BPlusLeafGrain` with its row cache, its notes of deletes under rows and the batches it holds. |
| `stored` | What an opening starts from. | `LeafSnapshotBlob`, or the row and the names of the open batches that a new leaf was given. |
| `log` | The key's records since then. | The log partition that `IWalShardGrain` serves. |
| `moves`, `saves`, `opens` | How many moves, snapshots and openings there were. | Not applicable: bounds of the model. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Prepare(kind)` | A batch prepares a change, a plain value or a delete, at the next tick. | The prepared write in `BPlusLeafGrain.SetAsync`, `BPlusLeafGrain.ApplyCrdtDeltaAsync` or `BPlusLeafGrain.CommitDeleteAsync`, with its stamp from `BPlusLeafGrain.AdvanceClockOrOverride`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_keeps_its_place_in_the_order_when_the_leaf_divides_before_the_ends`. |
| `Abort(b)` | A batch is aborted, and the leaf drops its prepare. | `BPlusLeafGrain.ApplyTxAbort`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_on_a_new_leaf_is_not_hidden_by_an_aborted_one_before_it`. |
| `End(b)` | A batch is confirmed and its end reaches the leaf. | `BPlusLeafGrain.ApplyTxTerminalAsync` and `BPlusLeafGrain.ApplyTxCommit`, with `BPlusLeafGrain.StampOfChange`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_keeps_its_place_in_the_order_when_the_leaf_divides_before_the_ends` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `Add` | A change without a batch. | `BPlusLeafGrain.ApplyCrdtDeltaAsync`. | Yes: `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `Overwrite(kind)` | A plain write or a delete without a batch. Its record names the changes that are open. | `BPlusLeafGrain.SetAsync`, and `BPlusLeafGrain.ScopeOfDelete` for the names. | Yes: `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `CleanUp` | The row of a deleted key is removed, and the leaf keeps the stamp of the delete. | `BPlusLeafGrain.CompactTombstonesAndNextSiblingAsync` with `BPlusLeafGrain.NoteDeleteUnder`. | Yes: `BPlusLeafGrainTests.A_copied_row_that_was_cleaned_up_does_not_let_a_batchs_older_value_back`. |
| `Move` | The key moves to a new leaf, with its row and the names of the open batches. | `BPlusLeafGrain.CompleteSplitAsync` and `BPlusLeafGrain.MergeEntriesAsync`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_keeps_its_place_in_the_order_when_the_leaf_divides_before_the_ends` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_when_its_leaf_divides_at_any_point`. |
| `Save` | A snapshot is stored. | The capture of a `LeafSnapshotBlob`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_or_value_counts_although_the_leaf_opens_from_a_snapshot_of_the_time_between`. |
| `Reopen` | The leaf stops, reads its snapshot and the log, and applies the ends in any order. | `BPlusLeafGrain.SelfTerminaliseResolvedPreparesAsync` and `BPlusLeafGrain.ApplyTxCommit`, with `BPlusLeafGrain.StampOfChange`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_or_value_counts_although_the_leaf_opens_from_a_snapshot_of_the_time_between` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `NothingIsLost` | The newest confirmed value, and every confirmed change that comes after the newest value or delete, is there, on the open leaf and after an opening at any moment. | Yes: `BPlusLeafGrainTests.A_batchs_delete_keeps_its_place_in_the_order_when_the_leaf_divides_before_the_ends` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_when_its_leaf_divides_at_any_point`. |
| `NothingOldComesBack` | A change or value that was prepared before a confirmed value or delete is gone. | Yes: `BPlusLeafGrainTests.A_batchs_delete_keeps_its_place_in_the_order_when_the_leaf_divides_before_the_ends` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `RowIsAboveItsDelete` | A row that has a change is newer than the delete it stands on, so nobody reads it as deleted. | Yes: `BPlusLeafGrainTests.A_change_stays_above_the_delete_it_names_although_its_commit_is_read_first`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **What came after an open value or delete, when the key moves.** The model lets no key move and stores no snapshot then (`StampTellsAll`). The
  leaf knows such changes, and a new leaf or an opening gets some of them: a snapshot waits for a while, and a row that moves says what it can by
  its stamp. In the orders that are left a confirmed value or delete does nothing (#7182).
  Pinned by `BPlusLeafGrainTests.A_batchs_delete_or_value_counts_although_the_counter_is_changed_beside_it`.
  Production symbols: `BPlusLeafGrain.StoreAboveWhatCameBefore`, `BPlusLeafGrain.KeepsChangesBesideOpenBatch`,
  `BPlusLeafGrain.InItsPlace`.
- **Stamps of others.** Every stamp of the model is the leaf's own. A write from another cluster brings its stamp with it, and a batch that a leaf
  of v10.6.0 prepared has no room below it. Two such prepares can be one step apart, and the first change to end can then reach the later prepare.
  Production symbols: `BPlusLeafGrain.AdvanceClockOrOverride`, `HybridLogicalClock.Tick`.
- **The time between the decision and the end.** In the model a batch is confirmed as its end reaches the leaf.
  [`WalBatchDeletes`](BatchDeletesRefinement.md) has the time between, and an opening that asks the registry.
  Production symbols: `BPlusLeafGrain.ApplyDecidedBatchesAsync`.
- **A direct write or delete after a batch's value.** If an older change ends after both, the documentation allows it to be there and to be gone.
  So does the model (`May`).
  Production symbols: `BPlusLeafGrain.ScopeOfDelete`.
- **One read of the log.** An open leaf of the model does not read its log again, and an opening reads all of it before it applies an end.
  `WalBatchDeletes` has both.
  Production symbols: `BPlusLeafGrain.DriveStarvedCheckpointAsync`.
- **What the birth says of batches that are over.** The new leaf of the model does not read the log from before its birth.
  [`WalWaitingValue`](WaitingValueRefinement.md) has what it passes over and what it takes in again.
  Production symbols: `BPlusLeafGrain.SettledBefore`, `BPlusLeafGrain.ChangesStillNeeded`.
- **A given row that is replaced although it is newer.** The guard `IsUnknown` says that a leaf leaves such a row alone. Without it the model holds
  as well, since under the condition the stamp never is newer. That is what the rule is for, so the guard has no mutation.
  Production symbols: `BPlusLeafGrain.GoesAboveRow`.
