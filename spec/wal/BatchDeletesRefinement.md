# Refinement note: atomic batches that delete what other batches change

This note maps [`WalBatchDeletes.tla`](WalBatchDeletes.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage, and none checks
its claims.

One atomic batch deletes a counter, set or map while another changes it. The ends of the two reach the leaf in any order,
and an opening applies them in another. A change is added to what the row holds, with a newer stamp, so the result used to
depend on that order: a deleted value came back, or a confirmed delete did nothing (#7162, `BatchDeleteKeepsOpenChanges`,
`BatchDeleteGoesByTheEnds`). Now the prepares decide:

- The end of a batch's delete drops the older changes that are still open.
- If an older change ends first, the row notes the delete that all in it is older than, and that delete removes it whatever
  its stamp. A snapshot has the note (`BatchDeleteSnapshotForgetsTheNote`). A row that a change's end leaves in the
  log names the batch, so that an opening finds the note again (`BatchDeleteLoggedRowSaysNothing`).
- What begins once a batch is confirmed comes after it. So a write, a prepare and an ordinary delete first apply the
  confirmed batches (`BatchDeleteBeforeAWriteIsNotApplied`, `BatchDeleteBeforeAPrepareIsNotApplied`,
  `BatchDeleteOrdinaryDoesNotSettle`), and a write and a prepare name the delete they were made on
  (`BatchDeleteWriteNamesNothing`, `BatchDeletePrepareNamesNothing`).
- An opening finds out before it adds a change whether a later delete is confirmed (`BatchDeleteOpeningDoesNotAsk`). The leaf may
  have applied that delete before a write, and the log does not say so. If the end of the deleting batch is in the leaf's log it goes
  by that, and asks the registry only about the others: the registry forgets a batch in time.

- A running leaf reads its log again, and not always to the end. Its row can be ahead of that. A change that it has settled
  is not added again once a delete has removed it (#7044, `BatchDeleteCatchUpForgetsWhatIsSettled`). Nor is one that was in the
  row another leaf gave it: the row does not name its changes, but their prepares stand below its own record
  (`BatchDeleteGivenRowIsNotPlaced`).
- An opening applies the older ends before it has read all. The change then gets a stamp just above its own prepare, the row and a delete
  under that, not above the clock (`BatchDeleteEarlyEndGoesAboveTheClock`). A running leaf and a new one that is told of the end do the same. It waits if a delete that its prepare does not name lies over it
  (`BatchDeleteEarlyEndDoesNotWait`). The row that an older change left in the log is passed over once the batch that
  deletes it has been applied (`BatchDeleteRemovedChangeComesBack`).

The search for this module found that the logged row has to name its batch. That a given row does not name its changes was
found by a stress run of the whole cluster, since the first version of the module had no leaf that reads while it is open.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `n`, `call` | The calls, with the stamps of their prepares and the delete a prepare names. | `WalRecord` with `WalRecord.Timestamp` and `WalRecord.BuildsOnDelete`, and the batch's state in `ITxRegistryGrain`. |
| `clock` | The leaf's clock. | `LeafNodeState.Clock`. |
| `leaf` | The row, its note, the delete under it, the prepares the leaf holds, the changes it has settled, and where the record of the row it was given stands. | `BPlusLeafGrain` with its row cache, its notes of rows below open deletes and of deletes under rows, the batches it holds open, and its list of settled changes. |
| `log` | The key's records. | The log partition that `IWalShardGrain` serves. |
| `snap` | The stored snapshot, or what a new leaf was told at its birth. | `LeafSnapshotBlob`, with `LeafSnapshotBlob.RowsBelowOpenDeletes` for the note, or `SiblingInitialization`. |
| `truth`, `gone` | What the key has to show, and the changes that a confirmed delete has overtaken. | Not applicable: ghosts of the model. |
| `opens`, `saves`, `moves`, `reads` | How many openings, snapshots, moves and repeated reads there were. | Not applicable: bounds of the model. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Change` | A write adds to the counter. If a batch deletes the key, the confirmed batches are applied first. | `BPlusLeafGrain.ApplyDecidedDeletesBeforeAsync` and `BPlusLeafGrain.ApplyCrdtDeltaAsync`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_what_came_before_it_and_nothing_else` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `Stage` | A batch prepares to add to it, after the same step. | `BPlusLeafGrain.ApplyDecidedDeletesBeforeStagingAsync`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_what_came_before_it_and_nothing_else`. |
| `StageDelete` | A batch prepares to delete the key. | `BPlusLeafGrain.CommitDeleteAsync` for a prepared delete. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_what_came_before_it_and_nothing_else`. |
| `Delete` | An ordinary delete. It applies the confirmed batches and names the undecided changes. | `BPlusLeafGrain.ApplyDecidedBatchesAsync` and `BPlusLeafGrain.ScopeOfDelete`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_a_change_that_ended_over_an_ordinary_delete` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `Confirm(b)` | The registry decides that the batch is committed, and its caller is told. | `ITxRegistryGrain.GetStatusForSettlementAsync` reports it. **Environment action.** | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_what_came_before_it_and_nothing_else`. |
| `Abort(b)` | The batch is aborted, and the leaf drops its prepare. | `BPlusLeafGrain.ApplyTxAbort`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_what_came_before_it_and_nothing_else` and `BPlusLeafGrainTests.A_batchs_delete_on_a_new_leaf_is_not_hidden_by_an_aborted_one_before_it`. |
| `End(b)` | The end of a confirmed batch reaches the leaf. | `BPlusLeafGrain.ApplyTxTerminalAsync`, with `BPlusLeafGrain.OpenDeleteAbove` for the note, `BPlusLeafGrain.DeleteWhatCameBefore` for a delete and `BPlusLeafGrain.NoteRowLeftByCommit` for the logged row. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_what_came_before_it_and_nothing_else`, `BPlusLeafGrainTests.A_batchs_delete_removes_a_change_that_ended_over_an_ordinary_delete` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `Save` | A snapshot is stored, with the note. | `BPlusLeafGrain.CaptureRowsBelowOpenDeletes`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_a_change_that_ended_over_an_ordinary_delete`. |
| `Open` | The leaf stops and opens from its snapshot and the log. It applies the ends in any order, and one of them before it has read all. | `BPlusLeafGrain.CancelChangesBeforeDecidedDeletesAsync`, `BPlusLeafGrain.OpenDeleteAboveLogged`, `BPlusLeafGrain.WasLoggedForRemovedChange` and `BPlusLeafGrain.SelfTerminaliseResolvedPreparesAsync`. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_an_older_change_although_a_write_hides_it`, `BPlusLeafGrainTests.A_batchs_delete_that_is_applied_early_removes_the_row_that_an_older_change_left`, `BPlusLeafGrainTests.A_delete_removes_an_older_change_whose_batch_has_another_key_with_later_changes`, `BPlusLeafGrainTests.A_batchs_delete_removes_a_change_that_ended_over_an_ordinary_delete` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `Move` | The key moves to a new leaf, which logs the row it is given. It is told which batches are open, and reads the log from a position the old leaf had read to. | `BPlusLeafGrain.InitializeSiblingAsync` and `BPlusLeafGrain.MergeEntriesAsync`, with `BPlusLeafGrain.NoteCopyTakenIn`. | Yes: `BPlusLeafGrainTests.A_leaf_that_reads_its_log_again_adds_no_change_that_was_in_a_row_it_was_given_and_was_deleted_since` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_when_its_leaf_divides_at_any_point`. |
| `ReadOn` | An open leaf reads its log again as far as some position, and applies the ends it then knows. | `BPlusLeafGrain.DriveStarvedCheckpointAsync`, with `BPlusLeafGrain.IsSettledChange` and `BPlusLeafGrain.WasInRemovedCopy`. | Yes: `BPlusLeafGrainTests.A_leaf_that_reads_its_log_again_adds_no_change_that_was_in_a_row_it_was_given_and_was_deleted_since` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_when_its_leaf_divides_at_any_point`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `LeafIsRight` | An open leaf shows what it has to, in whatever order the ends still come. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_what_came_before_it_and_nothing_else` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |
| `OpeningIsRight` | So does a leaf that opens at any moment. | Yes: `BPlusLeafGrainTests.A_batchs_delete_removes_an_older_change_although_a_write_hides_it`, `BPlusLeafGrainTests.A_leaf_that_opens_from_before_a_change_in_a_row_it_was_given_does_not_add_it_to_the_delete` and `BPlusLeafGrainTests.A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **What begins beside an undecided delete.** A change that is made or prepared between a batch's delete and its decision, and lands
  first, is not older than the delete. The row then holds both. The leaf keeps such changes, puts the delete above the row and adds
  them again (#7182). If anything else has written the row, or another cluster may have a part in it, the delete leaves it alone.
  A snapshot, the birth of a new leaf and the logged row of a change say for each open batch what stays of the row when it ends. At a birth that is up to 16 KB.
  An older change that ends meanwhile can leave its row in the log. An opening takes that for the row it has and this one change.
  The model lets no such change begin (`NoDeleteUndecided`).
  Pinned by `BPlusLeafGrainTests.A_batchs_delete_or_value_counts_although_the_counter_is_changed_beside_it`,
  `BPlusLeafGrainTests.No_change_is_lost_beside_a_batch_that_replaces_the_counter_whatever_else_writes_the_row`,
  `BPlusLeafGrainTests.A_batchs_delete_or_value_counts_although_the_leaf_opens_from_a_snapshot_of_the_time_between`,
  `BPlusLeafGrainTests.A_batchs_delete_or_value_counts_although_the_log_has_the_row_that_an_older_change_has_left` and
  `BPlusLeafGrainTests.A_leaf_stores_its_snapshot_beside_an_open_batch_and_loses_nothing` and
  `BPlusLeafGrainTests.The_record_of_a_row_tells_what_an_open_batch_leaves_of_it_and_nothing_without_one`.
  Production symbols: `BPlusLeafGrain.DeleteWhatCameBefore`, `BPlusLeafGrain.OpenBatchesOver`, `BPlusLeafGrain.AddChangesAgain`,
  `BPlusLeafGrain.WhatStaysAfter`, `BPlusLeafGrain.TellWhatStays`, `BPlusLeafGrain.AdoptWhatStays`,
  `BPlusLeafGrain.OpenBatchesOverRowOf`.
- **A row with a note that moves.** The model leaves it out. The new leaf gets such a row under a stamp that says the
  same as the note. One order cannot be told so: an ordinary delete comes between a batch's delete and its
  decision, an older change ends, and then the key moves. The row's stamp has to be above the ordinary delete, and the batch's
  delete then leaves the row alone.
  Pinned by `BPlusLeafGrainTests.A_batchs_delete_keeps_its_place_in_the_order_when_the_leaf_divides_before_the_ends`.
  Production symbols: `BPlusLeafGrain.InItsPlace`, `BPlusLeafGrain.SettleElsewhere`.
- **More than one early end.** An opening leaf holds only the newest 64 commits back and applies the older ones before it has
  read all. The model applies one such end, at any place after the batch was confirmed. One that waits on a tombstone its prepare
  does not name is held to the end.
  Pinned by `BPlusLeafGrainTests.A_leaf_that_opens_from_before_a_change_in_a_row_it_was_given_does_not_add_it_to_the_delete`.
  Production symbols: `BPlusLeafGrain.WaitsForDeleteItDoesNotName`, `BPlusLeafGrain.OpenDeleteAbove`.
- **Batches of several keys.** The model has one key, whose stamp comes from its own prepare and row alone. That another key of the
  batch does not raise it is checked by test. The mutation `BatchDeleteEarlyEndGoesAboveTheClock` shows what a raised stamp does.
  Pinned by `BPlusLeafGrainTests.A_delete_removes_an_older_change_whose_batch_has_another_key_with_later_changes`.
  Production symbols: `BPlusLeafGrain.ApplyTxCommit`.
- **The stamp of a running leaf.** `End(b)` still puts a change above the leaf's clock, as v10.6.0 does. The row can then be newer than the prepare
  of a batch that came after the change, which is what the note is for. This build stamps a change just above its own prepare, the row and a delete
  under that, wherever it is applied, so its row stays below every later prepare by itself. That needs room below each prepare. While a leaf's clock is ahead of the wall clock, stamps would
  differ in the counter only, so a prepare begins the next tick of the wall clock then. A prepare of v10.6.0 or of another cluster has the stamp it came with, and no such
  room: there, and for a row that v10.6.0 has written, the note and the names of the ended batches decide as before.
  Pinned by `BPlusLeafGrainTests.A_plain_value_that_moves_replaces_what_the_new_leaf_reads` and
  `BPlusLeafGrainTests.A_leaf_that_cannot_name_all_that_an_open_batch_needs_says_nothing_of_that_partition`.
  Production symbols: `BPlusLeafGrain.StampOfChange`, `BPlusLeafGrain.AdvanceClockOrOverride`.
- **Snapshots of a shard.** An offline snapshot and the frozen baseline fold the log with the same rules in a second place, and
  look at the ends they have read instead of asking.
  Pinned by `BPlusLeafGrainTests.A_batchs_delete_removes_an_older_change_although_a_write_hides_it`.
  Production symbols: `SnapshotProjectionFolder.CancelChangesBeforeDeletesOf`, `SnapshotProjectionFolder.OpenDeleteAbove`.
- **A plain value that a division has moved, in a fold of the whole log.** All rows are folded before the first end, so the end of a batch that the
  value had replaced comes after the copy of it. The copy names its own stamp, and nothing older counts then. One that v10.6.0 has logged names
  nothing: there a batch that ended before the copy's stamp is in it, or was replaced by it. The model has no divisions.
  Pinned by `BPlusLeafGrainTests.A_plain_value_that_moves_replaces_what_the_new_leaf_reads`.
  Production symbols: `SnapshotProjectionFolder.DropWhatWasDeletedUnder`, `SnapshotProjectionFolder.CancelChangesReplacedAfterEnd`.
- **What overlaps while it is being logged.** Every call here is logged and applied in one step. Overlaps and range deletes
  are in [`WalDeleteOrder`](DeleteOrderRefinement.md), whose batch deletes nothing. A change that gets into the row after a batch's
  delete has its stamp, and before the leaf holds its prepare, is therefore in neither model. The leaf counts a prepare that is being
  logged as open (#7182).
  Pinned by `BPlusLeafGrainTests.A_batchs_delete_or_value_counts_although_the_counter_is_changed_while_its_prepare_is_logged` and
  `BPlusLeafGrainTests.A_change_beside_a_prepare_that_is_made_again_goes_with_what_was_there`.
  Production symbols: `BPlusLeafGrain.ReplacementsBeingLogged`, `BPlusLeafGrain.OpenDeleteAbove`.
- **A registry that has forgotten a batch, or does not answer.** The registry of the model always knows. In the code it reports an
  outcome for `TxDecisionRetention`, 60 seconds by default, and a leaf can open later than that.
  Pinned by `BPlusLeafGrainTests.An_older_change_stays_deleted_when_the_registry_does_not_know_the_batches_any_more`.
  Production symbols: `BPlusLeafGrain.CancelChangesBeforeDecidedDeletesAsync`.
- **Batches that write a plain value.** It replaces what came before it as a delete does, and the code treats it in the same way: a change with an older
  prepare goes, whenever it ends. A tree that declares a CRDT kind is the exception. There a change counts that ends after the value. The model has deletes only.
  Pinned by `BPlusLeafGrainTests.Three_batches_on_a_key_count_in_the_order_of_their_prepares_whatever_the_leaf_does_in_between`,
  `BPlusLeafGrainTests.An_increase_stays_replaced_by_a_batchs_plain_value_although_its_end_has_to_wait` and
  `BPlusLeafGrainTests.A_plain_value_stays_over_an_older_change_whose_batch_has_another_key_with_later_changes`.
  Production symbols: `BPlusLeafGrain.CancelWaitingChangesBelowValuesOf`, `BPlusLeafGrain.OrderOfValue`, `BPlusLeafGrain.OpenRemovalsOf`,
  `BPlusLeafGrain.CancelOlderChanges`, `SnapshotProjectionFolder.RemovesOlderChanges`.
- **Three batches on one key.** A value or delete that ends after a change which was made since its prepare goes above that row. It then has a newer stamp than
  the prepare of a third batch that came after it and is still open. The leaf notes that the row lies below that prepare, with the stamp of the value's
  own, and the record of the row says what the third leaves of it. So the leaf can open between the ends of two batches that both replace what was changed beside them.
  The model has two batches.
  Pinned by `BPlusLeafGrainTests.A_plain_value_that_moves_replaces_what_the_new_leaf_reads`.
  Production symbols: `BPlusLeafGrain.LaterOpenAbove`, `SnapshotProjectionFolder.LaterOpenAbove`.
- **An older change on a later value.** Of three batches the middle one can end last: a change, a value or delete, and a later value. The change has gone
  on top of the later one by then. The end of the middle one changes nothing else, but it takes the older change out, also if a direct delete lies over all of it. For that the leaf keeps what lay
  under the change, in the list of what was changed beside the open batch. A new leaf keeps such a list too, for the batches it was told of. If the key moves after the change's
  end, or the leaf opens again, it is told what stays, as above. Above the limit at a birth, and on a silo of v10.6.0, that is forgotten and the change stays. The model has no third batch.
  In a tree that declares a CRDT kind the logged row of a change names the open batches that replace the key, since there the order of the ends counts, and an opening
  can read the row before them.
  Pinned by `BPlusLeafGrainTests.A_plain_value_that_moves_replaces_what_the_new_leaf_reads`.
  Production symbols: `BPlusLeafGrain.TakeOlderChangesOut`, `BPlusLeafGrain.BeginAnewForEarlierBatches`, `BPlusLeafGrain.OpenBesideChange`, `BPlusLeafGrain.TellValue`,
  `BPlusLeafGrain.WhatStaysAfter`, `BatchOpenElsewhere.Under`, `SnapshotProjectionFolder.ReplacesPartOfRow`, `DeleteScope.WhatStays`, `SnapshotProjectionFolder.SeedWhatStays`.
- **Batches over several shards.** Each shard logs an end, in a partition of its own, and a leaf reads them all. The model has one
  end for a batch. The leaf goes by its own shard's, which alone stands where the leaf heard of it (#7190). If that is not in the log
  any more, the time of another shard's end tells whether a plain value came after it. That is so only for a change that was prepared before the
  value: one that was prepared later counts on top of it, whichever of the two ended first.
  Pinned by `BPlusLeafGrainTests.A_batch_over_two_shards_keeps_its_place_among_the_others_when_the_leaf_opens`,
  `BPlusLeafGrainTests.A_change_goes_by_the_time_of_its_end_if_only_another_shards_copy_of_that_is_left` and
  `BPlusLeafGrainTests.A_change_prepared_after_a_plain_value_counts_although_another_shard_logs_its_end_first`.
  Production symbols: `BPlusLeafGrain.IsOtherShardsCopyOfEnd`, `BPlusLeafGrain.CancelChangesReplacedAfterEnd`,
  `SnapshotProjectionFolder.IsOtherShardsCopyOfEnd`, `SnapshotProjectionFolder.CancelChangesReplacedAfterEnd`.
- **An opening that reads its log in two passes.** With a long log behind it a leaf first reads each partition as far as its cut asks, and
  then all of them to the end. The model opens in one step. The code applies no end, and does not ask the registry, before the last pass:
  each partition has its own cap, so the first can read an end without the prepare, or without the end of a batch before it (#7198).
  Pinned by `BPlusLeafGrainTests.A_batch_whose_end_the_first_pass_does_not_read_keeps_its_place`,
  `BPlusLeafGrainTests.A_batch_whose_prepare_only_the_second_pass_reads_counts` and
  `BPlusLeafGrainTests.An_opening_that_ends_between_its_passes_forgets_no_end`.
  Production symbols: `BPlusLeafGrain.ReplayWalSinceCheckpointCoreAsync`, `BPlusLeafGrain.SelfTerminaliseResolvedPreparesAsync`.
- **An end that is still being logged when the leaf opens.** The log of the model has no open append. In the code the leaf reads what stands
  above one, and the late end after that, so its place in the log no longer tells the order (#7199). That matters only in a tree that declares a CRDT kind; elsewhere
  the prepares tell it, and none of the following happens. There the leaf puts the change on top of a value that may have replaced it, notes the batch and stores no snapshot. When it reads that end, it closes, and the next opening finds
  both ends in the log, in their order. If the append is given up, the change was the last and stays.
  The late end can be the value's own, with the change decided and not told: the registry then settles both, the value last, and the next
  opening finds the change's end or settles it last. Until then the leaf logs no row of such a key.
  Not covered: a division meanwhile takes the change with it. Nor is a leaf that stops and opens a second time while the append is open: only
  changes are noted, not a value that the registry settles beside the open append, so the order of the two is lost. To note the value as well
  repairs those stories and loses a confirmed value in others, since a row in doubt is not logged and a later change names its stamp.
  Pinned by `BPlusLeafGrainTests.An_end_that_lands_after_the_opening_gets_its_place_in_every_order_of_three_batches`,
  `BPlusLeafGrainTests.A_leaf_opens_again_once_for_each_open_append`,
  `BPlusLeafGrainTests.A_change_that_was_decided_before_the_leaf_opened_beside_an_open_append_stays_removed` and
  `BPlusLeafGrainTests.A_row_is_not_logged_while_a_change_in_it_may_have_no_place_there`.
  Production symbols: `BPlusLeafGrain.NoteSettledBesideGap`, `BPlusLeafGrain.NoteDoubtsBesideGap`, `BPlusLeafGrain.OpenAgainIfEndWasRead`,
  `BPlusLeafGrain.IsRowInDoubt`, `BPlusLeafGrain.NoteRowLeftByCommit`, `BPlusLeafGrain.ApplyDecidedChangesBeforeStagingAsync`,
  `BPlusLeafGrain.SelfTerminaliseResolvedPreparesAsync`.
- **A batch that an opening settles.** `End(b)` puts a value or delete above the row and logs what it leaves. The leaf does the same when it opens
  and the registry says that the batch is committed, but logs nothing then and notes the row. Its stamp is in no record, and a later change
  names it, so the row is logged before the first change of the key. The model's opening finds every end in the log.
  Pinned by `BPlusLeafGrainTests.What_is_written_on_a_row_that_an_opening_has_raised_is_still_there_after_the_next`,
  `BPlusLeafGrainTests.A_raised_row_whose_append_fails_loses_nothing` and `BPlusLeafGrainTests.A_raised_row_is_logged_once_and_only_before_a_change`.
  Production symbols: `BPlusLeafGrain.LogRaisedRowAsync`, `BPlusLeafGrain.ApplyDecidedDeletesBeforeAsync`, `BPlusLeafGrain.StoreAboveWhatCameBefore`,
  `BPlusLeafGrain.DeleteWhatCameBefore`.
- **Batches of other shards.** Their stamps say nothing about this leaf's own deletes.
  Production symbols: `BPlusLeafGrain.IsBeforeBatchDelete`.
- **Batches of two clusters.** The stamps of the prepares decide for them too, but the clocks can differ. A change that names the
  delete came after it, whatever its stamp, and one of v10.6.0 that names nothing counts. The model has one clock.
  Pinned by `BPlusLeafGrainTests.Two_clusters_end_the_same_when_one_deletes_what_the_other_changes` and
  `BPlusLeafGrainTests.A_change_stays_above_the_delete_it_names_although_its_commit_is_read_first`.
  Production symbols: `BPlusLeafGrain.IsBeforeBatchDelete`.
