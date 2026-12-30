# Refinement note: writes and deletes that overlap, mapped to production

This note maps [`WalDeleteOrder.tla`](WalDeleteOrder.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A leaf stamps a call, waits for its log record, and changes the row afterwards. An opening applies
the same records in another order: range deletes after all changes, and commits last. A counter
then showed an amount that had been deleted, or lost one that had been added. The model lets up to
four calls of any kind overlap on one leaf, stops it at any moment, and states two promises: an
opening shows what the leaf showed, and what a key shows is the result of some order of the calls.

A leaf's rows can also be ahead of the log it reads: after an opening from a snapshot that claims
less than it holds, which is the rule, or when a running leaf reads its log again. It then meets
changes that it had applied and that were deleted since.

A range delete is the single deletes of the keys it found. Its record names them (#7057, #7046). Before,
it stood for the whole range, and each reader worked out from the stamps and from what it held at that
moment what the delete had removed. A write that was under way, a key without a row, a value that came
later with an older stamp, and a snapshot taken in between each needed a rule of its own (#7027). None of
them does now, since the record says nothing about these keys.

Each fix has a mutation that takes it away again: `SettledPrepareComesBack`, `DeleteNamesNoBatch`
and `CopyReplacesTheOwnPrepare` (#7006), `ChangeDoesNotNameTheDelete` (#7021),
`ChangeDoesNotWaitForADelete` (#7022), `ChangeIsAddedToWhatItRead` and
`DeletedChangeIsReadAgain` (#7036), `RecordNamesTheWholeRange` (#7027, #7046, #7057) and
`NamedKeyNeedsARow` (#7055). An earlier version of this model
had no snapshot, and so did not show `DeletedChangeIsReadAgain`, which a rig found.

Three variants came with that rule. In `Elsewhere`, plain values and range deletes also come from another
shard or region, with the stamp they had there. In `LateEnds`, reads show a batch before its end arrives
at the leaf, and a delete that begins in between has to remove its value
(`DeleteDoesNotAskHowABatchEnded`, #7136). In `OldRecord`, the log begins with a range delete of v10.6.0.

A leaf can meet three kinds of range delete records, also side by side in one log:

| Record | Written by | How it is read |
|--------|------------|----------------|
| With a list of keys | Range deletes with a predicate, in every version, and all since #7057 | As the single deletes of these keys. |
| Without a list, without a scope (`DeleteScope`) | v10.6.0 | It deletes every row in the range that has an older stamp, and says nothing else. |
| Without a list, with a scope | Only builds between #7006 and #7057, none of them released | Like one of v10.6.0. The scope is ignored. |

`OldRecord` checks the mixture: what this build adds after an old record is right after every opening.
What stays wrong until the log has been trimmed past an old record is a value that arrives after it with
an older stamp, and a batch that the delete overlapped (#7057, #7006).

## A change that lands late

A change can still be on its way to the log when its leaf opens on another silo (#7082). The leaf does not know of it, and
if the first silo's clock was ahead, the stamp is newer than that of a delete the leaf makes afterwards. The next opening
reads the change, then the delete, and the stamps say that the row is newer.

The stamp of a delete is above all that its leaf knew. If the leaf left a newer counter alone, the record says so. So an
opening takes a newer row that does not know the delete for one with a late change in it, and the delete removes it all. A
change that names the delete stays, also where it stands before a range delete in the opening's order.

The late change itself had begun before the delete. It is gone if it stands before the delete in the log, and counts if it
stands behind it. An opening from a snapshot that knows the delete reads the late change on top of it, and takes it away again
at the delete's record. For a range delete it cannot, because that stands in another partition: there the late
change can count although it had landed first. The amount that was deleted does not come back in any case.

If a delete leaves a newer row alone when it is read, the leaf notes it under the row, so that the next change names it. For
a row of an old snapshot it does so once it has read the whole log, since a newer delete can still follow.
Otherwise that change, which is confirmed, would look like a late one to the opening after.

A delete that finds no counter while such a change has already landed leaves no word of it in the log, and the next
opening shows the change, although its caller may have had the answer first (#7166). The property allows that. It takes
two activations of one leaf at the same time. If the leaf still had older amounts, the delete has a record, and takes the
change along.

`LateRecord` and `LateSnapshot` check this. In both the change is late, never a delete, a plain write or a batch.

## Commits before deletes

An opening reads the deletes before it applies a commit, or a commit of a batch that came after a delete
would be applied under it. It cannot hold back all commits, or an opening that is cut short again and
again would get nowhere. In the partition it reads last it holds the newest 64. One before these is applied
where it stands, and a delete that it had come after can follow (#7031). The sum of a counter then has a
newer stamp than the delete, which no longer removes what lay under it.

- **A prepare names the newest delete under its key,** as every change does.
- **A commit that lands above a delete its prepare did not name logs the row it leaves,** and that record
  names the delete. An opening puts it in the place of a row that does not know the delete, and joins it
  with one that does. This is rare: the delete has to come between the batch's prepare and its end.
- **An opening does not apply a commit early if its prepare is older than the newest delete known under the row and
  does not name it.** The delete itself may still come, and it says whether the batch had ended before it. A newer
  prepare came after the delete. One of v10.6.0 names none, and need not wait either.
- **An opening remembers the stamp the row had before an early commit.** A record that names a delete goes by it.

The record can be missing: the leaf stopped before it was stored, or an older build applied the commit. An
opening that holds the commit back is right all the same (`Batches`, `LateEnds`). One that applies it early
is not, and can still bring the deleted amount back. `EarlyCommits` therefore always has the record.

A snapshot says up to where the leaf has taken prepares in, and names the batches whose changes its rows do
not hold yet (#7044). An opening that reads such a prepare again passes it over, unless the batch is named.
Before, it asked how the batch had ended and added the change once more, above a delete that had removed it.

Production says the same the other way round. `LeafSnapshotBlob.SettledChangesOfDeletedKeys` names the changes
that a delete has removed and whose prepare is not claimed. Any other change is added again to the row that
has it. The model has no expiry, and so does not show why that matters: a change with an expiry that is read
again puts it on the row, and the batch's change takes it off. A name that is missing, as from an older build, brings
the deleted amount back as before. In the model's form it would lose a change. A division passes the names on
with the new leaf's birth.

The model's snapshot says which changes its rows have taken in, also those that nothing has removed. Production needs
that only if the leaf has read the partition of its shard's ends past the end of the batch and the key's partition not up to the prepare: then
the opening finds the prepare and never the end. `LeafSnapshotBlob.SettledChangesInRows` names these, each with the stamp
of the row that held it, at most 1,000. An opening can begin past the end itself and hear from the registry how the batch
ended, so its own snapshot names every change it has settled whose prepare may stand above the claim. The opening adds such a change again, unless a batch has written a plain
value over it since. A leaf that has no such snapshot (after a projection rebuild, or from an older build) can still add
it to that value. It cannot tell then whether the end is gone from the log or not logged yet.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `n`, `call` | The calls begun so far: kind, phase, stamp, and what each has noted. | The calls the leaf is working on; for a delete the entry that `BPlusLeafGrain.BeginLoggingDelete` makes. |
| `call[i].on` | The delete a change or a prepare was made on. | `WalRecord.BuildsOnDelete`. |
| `call[i].sum`, `call[i].full`, `call[i].over`, `call[i].end` | The row a commit has logged: its stamp, its content and the delete it names. And where the batch's end stands in the log. | A copy of the row with `WalRecord.BuildsOnDelete` and `WalRecord.KnowsDeletes`, and the batch's terminal record. |
| `call[i].at` | That a change is late: 1 from the moment the leaf has opened without it. For a range delete how many calls had begun when its caller gave up. | A ghost, with no production counterpart. |
| `call[i].targets`, `call[i].covers`, `call[i].open` | The keys a delete found, those its record names, and the undecided batches it names. | `WalRecord.MatchedKeys` for a range delete, and `DeleteScope`. |
| `clock` | The leaf's clock. | `LeafNodeState.Clock`. |
| `row` | The leaf's rows, named by the calls whose effect they show. | The row cache. |
| `recent` | The deletes the leaf remembers for writes that land late. | What `BPlusLeafGrain.RememberDelete` keeps. |
| `below` | The newest delete below the counter's live row. | What `BPlusLeafGrain.NoteDeleteUnder` keeps, also in `LeafSnapshotBlob.DeletesUnderRows`. |
| `under` | The same delete, while no change has named it. In the model only the next change names it. | `_unnamedDeletes` in `BPlusLeafGrain`, until `BPlusLeafGrain.NoteDeleteNamed`. |
| `unsure` | Up to this stamp the leaf does not know which rows had been deleted. | `LeafSnapshotBlob.DeletesUnknownUpTo`. |
| `snap` | The stored snapshot, with how far it claims to have read each kind of record. | `LeafSnapshotBlob`; `taken` and `open` as `LeafSnapshotBlob.SettledChangesOfDeletedKeys`, see above. |
| `wal`, `commits` | The log's records in their order, a prepare's second record included, and the commits of batches. | The WAL shard. |
| `ended`, `reopens`, `snapshots`, `rereads` | Which call had ended before which began, and how often the leaf has opened again, stored a snapshot and read a record again. | Ghosts, with no production counterpart. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `BeginChange` | A counter change waits for a delete of its key, gets its stamp, and notes the delete it is made on. | `BPlusLeafGrain.ApplyCrdtDeltaCoreAsync`, with `BPlusLeafGrain.DeleteBeingLoggedOver` and `BPlusLeafGrain.DeleteUnder`. | Yes: `BPlusLeafGrainTests.A_change_waits_only_for_a_delete_of_its_key_and_not_beyond_its_failure`, `BPlusLeafGrainTests.A_change_after_a_range_delete_leaves_out_an_older_one_that_lands_late` and `BPlusLeafGrainTests.A_write_beside_a_delete_is_before_it_or_after_it`. |
| `BeginPut` | A plain write gets its stamp. | `BPlusLeafGrain.CommitSetAsync`. | Yes: `BPlusLeafGrainTests.A_write_beside_a_delete_is_before_it_or_after_it`. |
| `BeginBatch` | A batch's prepare gets its stamp, and names the newest delete under its key. | `BPlusLeafGrain.BeginLoggingPrepare` and `BPlusLeafGrain.DeleteUnderPrepare`. | Yes: `BPlusLeafGrainTests.A_leaf_opens_again_with_exactly_what_a_delete_and_a_batch_left`. |
| `BeginDelete(kind, t)` | A delete applies the batches whose end is on its way, gets its stamp and names what it found. One that finds nothing ends. | `BPlusLeafGrain.ApplyDecidedBatchesAsync`, then `BPlusLeafGrain.DeleteRangeCoreAsync` with `BPlusLeafGrain.ScopeOfRangeDelete`, or `BPlusLeafGrain.CommitDeleteAsync` with `BPlusLeafGrain.ScopeOfDelete`. | Yes: `BPlusLeafGrainTests.A_leaf_opens_again_with_exactly_what_a_delete_and_a_batch_left`, `BPlusLeafGrainTests.A_row_that_was_deleted_or_expired_before_a_range_delete_is_the_same_after_an_opening` and `BPlusLeafGrainTests.A_delete_removes_what_a_batch_had_committed_before_its_end_arrived`. |
| `FromElsewhere(kind, t)` | A plain value, or a range delete with the keys it found, comes from another shard or region with its stamp. The leaf may have no row for it. | `BPlusLeafGrain.MergeManyAsync`. | Yes: `BPlusLeafGrainTests.What_arrives_after_a_range_delete_with_an_older_stamp_is_there_after_an_opening_too`. |
| `Pin` | The router stamps a range delete, and sends it. | `LatticeGrain.IssueRangeDeleteStampAsync`. | Yes: `CounterBesideARangeDeleteIntegrationTests.An_increase_beside_a_range_delete_is_counted_without_what_was_deleted`. |
| `Arrive(i)` | It arrives. A counter that is newer, or has a newer change that is being logged, stays, and is reported if it can hold what was there before. | `BPlusLeafGrain.DeleteRangeCoreAsync`, with `BPlusLeafGrain.OutlivesWithOlderAmounts` and `BPlusLeafGrain.IsNewerChangeBeingLogged`. | Yes: `BPlusLeafGrainTests.A_range_delete_reports_a_counter_that_was_increased_ahead_of_it`, `BPlusLeafGrainTests.A_range_delete_reports_a_counter_with_an_increase_that_is_being_logged` and `BPlusLeafGrainTests.A_range_delete_says_nothing_of_a_counter_that_began_anew_after_it`. |
| `Follow(i)` | The router deletes the reported counter with a delete of its own. | `LatticeGrain.DeleteNewerCrdtKeysAsync`. | Yes: `LatticeGrainTests.DeleteRangeAsync_deletes_each_reported_counter_with_a_stamp_of_its_own`. |
| `GiveUp(i)` | The caller has a timeout, and the router deletes no reported counter any more. | `LatticeGrain.RangeDeleteDeadline`. | Yes: `LatticeGrainTests.DeleteRangeAsync_deletes_no_reported_counter_for_a_caller_who_has_given_up`. |
| `StoreRecord(i)` | The call's record is stored. | The append to the WAL shard. | Yes: `BPlusLeafGrainTests.Two_changes_count_in_either_order_in_the_log`. |
| `LandChange(i)` | The change is added to what the row holds now, or is deleted if a newer delete has come between. | `BPlusLeafGrain.TakeWhatLandedMeanwhile` and `BPlusLeafGrain.IsDeletedWhileLogged`. | Yes: `BPlusLeafGrainTests.Two_changes_that_are_logged_at_the_same_time_both_count` and `BPlusLeafGrainTests.A_write_beside_a_delete_is_before_it_or_after_it`. |
| `LandPut(i)` | The write reaches its row, unless that is newer. | `BPlusLeafGrain.StoreAdmittedEntry`. | Yes: `BPlusLeafGrainTests.A_write_beside_a_delete_is_before_it_or_after_it`, `BPlusLeafGrainTests.A_write_after_a_range_delete_stays` and `BPlusLeafGrainTests.A_write_with_a_stamp_from_before_a_range_delete_reads_the_same_after_an_opening`. |
| `LandDelete(i)` | The delete puts its tombstone on what it found. | `BPlusLeafGrain.DeleteRangeCoreAsync` and `BPlusLeafGrain.CommitDeleteAsync`. | Yes: `BPlusLeafGrainTests.A_write_beside_a_delete_is_before_it_or_after_it`. |
| `LandPrepare(i)` | The prepare waits for its batch. | `BPlusLeafGrain.AddPreparedMutation`. | Yes: `BPlusLeafGrainTests.A_leaf_opens_again_with_exactly_what_a_delete_and_a_batch_left`. |
| `CopyPrepare(i)` | A shard split hands the undecided batch to the new shard, which logs its prepare a second time. The old shard's leaf reads both when it opens. | The new shard's record of the prepare, and `BPlusLeafGrain.AddPreparedMutation`. | Yes: `BPlusLeafGrainTests.What_a_delete_removed_stays_removed_when_the_log_also_holds_the_prepare_another_shard_got`. |
| `Decide(i)` | The batch is decided, and its end is on its way to the leaf. A read shows its value already. | The mark in the batch's registry, which a read asks (`BPlusLeafGrain.ApplyTxTerminalAsync` comes later). | Yes: `BPlusLeafGrainTests.A_delete_removes_what_a_batch_had_committed_before_its_end_arrived`. |
| `Commit(i)` | The batch's end arrives. Its change waits for a delete of its key and is added; its plain value keeps its stamp. Above a delete its prepare does not name, the row it leaves is logged. | `BPlusLeafGrain.AwaitDeletesUnderCommitAsync`, `BPlusLeafGrain.FoldPreparedCrdtDelta` and `BPlusLeafGrain.LogRowsLeftByCommitsAsync`. | Yes: `BPlusLeafGrainTests.A_leaf_opens_again_with_exactly_what_a_delete_and_a_batch_left`, `BPlusLeafGrainTests.A_commit_logs_its_row_only_above_a_delete_its_prepare_does_not_name` and `BPlusLeafGrainTests.A_change_that_lands_after_a_batch_of_changes_counts_beside_it`. |
| `Reopen` | The leaf stops at any moment, and opens from its log. | `BPlusLeafGrain.ReplayWalSinceCheckpointAsync`, with `BPlusLeafGrain.ApplySet`, `BPlusLeafGrain.ApplyDeleteRange`, `BPlusLeafGrain.DropWhatWasDeletedUnder` and `BPlusLeafGrain.CancelPreparesSettledBefore`. For late changes `BPlusLeafGrain.StoreReplayedDelete`, `BPlusLeafGrain.HidesLateChange` and `BPlusLeafGrain.NoteLateChange`, and `SnapshotProjectionFolder.StoreDelete` in an online snapshot. For commits applied early `BPlusLeafGrain.WaitsForDeleteItDoesNotName` and `BPlusLeafGrain.NoteStampsBeforeEarlyCommit`. | Yes: `BPlusLeafGrainTests.A_leaf_opens_again_with_exactly_what_a_delete_and_a_batch_left`, `BPlusLeafGrainTests.Two_changes_count_in_either_order_in_the_log` and `BPlusLeafGrainTests.A_batch_that_commits_while_a_range_delete_is_being_logged_opens_with_its_change_alone`. |
| `StoreLateRecord(i)` | A change that was still being logged when the leaf opened on another silo lands in the log, with a stamp the leaf does not know. | An append of the activation before, which the WAL shard takes until the new one has claimed the partition (`IWalShardGrain.ClaimAppendEpochAsync`). | Yes: `BPlusLeafGrainTests.A_deleted_amount_stays_deleted_beside_a_late_increase_of_a_silo_whose_clock_was_ahead`. |
| `Snapshot(keyed, ranged, settled)` | A snapshot is stored. Its claim may lag. | `BPlusLeafGrain.CaptureSnapshotCoreAsync`, with `BPlusLeafGrain.CaptureDeletesUnderRows`, `BPlusLeafGrain.CaptureSettledChanges` and `BPlusLeafGrain.CaptureSettledChangesInRows`. | Yes: `BPlusLeafGrainTests.A_deleted_change_stays_deleted_when_the_snapshot_claims_less_than_it_holds`, `BPlusLeafGrainTests.A_deleted_change_of_a_batch_stays_deleted_when_only_the_deletes_partition_was_passed`, `BPlusLeafGrainTests.A_batchs_change_that_was_replaced_does_not_come_back` and `BPlusLeafGrainTests.A_write_with_a_stamp_from_before_a_range_delete_reads_the_same_after_an_opening`. |
| `Reread(i)` | The running leaf reads a record again that its rows have absorbed. | `BPlusLeafGrain.DriveStarvedCheckpointAsync`, with `BPlusLeafGrain.WasDeletedSince`. | Yes: `BPlusLeafGrainTests.A_deleted_change_a_running_leaf_reads_again_stays_deleted`. |
| `Forget` | The leaf forgets a delete. | The end of the two minutes that `BPlusLeafGrain.RememberDelete` allows. | Yes: `BPlusLeafGrainTests.A_deleted_change_a_running_leaf_reads_again_stays_deleted`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `OpeningAgrees` | A leaf that opens again shows what it showed before it stopped. | Yes: `BPlusLeafGrainTests.A_leaf_opens_with_the_counter_it_held_after_any_mix_of_changes_batches_and_deletes`, `BPlusLeafGrainTests.A_leaf_opens_again_with_exactly_what_a_delete_and_a_batch_left`, `BPlusLeafGrainTests.Two_changes_count_in_either_order_in_the_log` and `BPlusLeafGrainTests.A_write_that_comes_after_a_range_delete_with_an_older_stamp_opens_as_it_was`. |
| `NothingComesBack` | A leaf that opens again shows nothing it had not shown, also from a snapshot of an older build, which does not say what had been deleted. | Yes: `BPlusLeafGrainTests.A_deleted_change_stays_deleted_when_the_snapshot_claims_less_than_it_holds`. |
| `SomeOrderExplains` | What a key shows is the result of some order of the calls in which no call comes before one that had ended when it began. | Yes: `BPlusLeafGrainTests.A_write_beside_a_delete_is_before_it_or_after_it` and `BPlusLeafGrainTests.Two_changes_that_are_logged_at_the_same_time_both_count`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A delete that brings an older stamp along.** A range delete gets its stamp at the router, and a counter can be
  changed before it arrives (#7033). The variant `OnTheWay` has one such delete, and the delete that follows it. The
  variant `RouterStamp` has several with any older stamp, as they come from another region or with an idempotency
  key, and checks only that an opening agrees: nobody follows those, and the old amount stays. How a counter
  moves to another shard meanwhile is the subject of
  [`CounterRangeDelete`](../shard-ownership/RefinementCounterRangeDelete.md).
  Production symbols: `BPlusLeafGrain.OutlivesWithOlderAmounts`.
- **Only a change is late.** A plain write that lands late can also have a newer stamp than a later delete or write of its
  key. That is not covered. Nor is a late delete, or a late prepare of a batch.
  Production symbols: `BPlusLeafGrain.ApplySet`.
- **Two conditions with no mutation.** An opening leaves a newer row alone if a commit was applied early on it, and if it comes
  from a snapshot that does not say what had been deleted. There it cannot tell a late change from one that came after the
  delete. The model has no late change together with batches or with such a snapshot.
  Production symbols: `BPlusLeafGrain.NoteStampsBeforeEarlyCommit`, `BPlusLeafGrain.AdoptDeletesUnderRows`.
- **One partition, read to its end.** Production reads several partitions and can be interrupted;
  [`DeferredReplayWork`](DeferredReplayWorkRefinement.md) has that. In the partition it reads last it
  applies range deletes where they stand, which is the easier order. It also applies a commit before
  the held range deletes when many commits wait, and settles those deletes for the batch first. Pinned
  by `BPlusLeafGrainTests.A_leaf_opens_with_what_it_held_when_many_batches_came_after` and
  `BPlusLeafGrainTests.A_leaf_opens_with_what_it_held_after_an_opening_that_was_cut_short`.
  Production symbols: `BPlusLeafGrain.SettleHeldRangeDeletesFor`.
- **An opening that is cut short after an early commit.** What it has read goes into the leaf's row, but not the stamp a
  counter had before the commit. The next opening then goes by the newer stamp. The commit's own record still
  puts the row right.
  Production symbols: `BPlusLeafGrain.ApplyOldestHeldCommitAsync`.
- **A change of a counter that brings an older stamp along.** `Elsewhere` has plain values only. A change
  of a CRDT value that comes after a delete of its key names the delete. Pinned by
  `BPlusLeafGrainTests.A_change_with_an_old_stamp_that_lands_after_the_delete_counts`. Copied counters are
  the subject of `ShardOwnershipCounter`.
  Production symbols: `BPlusLeafGrain.DeleteUnder`.
- **Range delete records without a list.** `OldRecord` has one, at the beginning of the log, after one
  write. It has no batches and nothing from elsewhere: there the known faults stay (see the table above).
  How v10.6.0's own leaf came to its rows is not modelled.
  Production symbols: `BPlusLeafGrain.ApplyDeleteRange`.
- **Several records for one range delete.** A long list is spread over records with the same stamp. The
  model has one. The delete is answered after the last, and one that stops between them is repeated.
  Production symbols: `WalRecord.MatchedKeys`.
- **More care than needed.** For a range delete production also remembers what a late write must be
  settled against. The rows hold the same tombstones, so the model's plain writes go by their row alone.
  Production symbols: `BPlusLeafGrain.SettledAgainstDeletes`.
- **Only the old shard's leaf.** The new shard's leaf reads the same two prepares. There its own
  record is the copy and stays one (#7032), and the old shard's record does not change that. Pinned by
  `BPlusLeafGrainTests.Value_of_a_copied_prepare_stays_a_copy_when_the_log_also_holds_the_old_shards_prepare`.
  Production symbols: `BPlusLeafGrain.AddPreparedMutation`, `BPlusLeafGrain.WasSettledBefore`.
- **A batch prepares a change once.** In production its sender can give a prepare up that lands all the same, and prepare the
  change again after the key was deleted. The delete removed only the first. An opening takes the second in although the first
  is among the settled changes, because it names the delete it was made on. That is covered by tests only:
  `BPlusLeafGrainTests.A_change_that_is_prepared_again_after_a_delete_counts_after_an_opening`,
  `BPlusLeafGrainTests.A_change_that_is_prepared_again_after_a_delete_counts_after_an_opening_from_a_snapshot_between` and
  `BPlusLeafGrainTests.A_copy_of_a_deleted_change_behind_the_delete_stays_out`.
  Production symbols: `BPlusLeafGrain.IsSettledChange`, `BPlusLeafGrain.WasPreparedAfterDelete`.
- **A tree that does not declare its merge mode.** The model's leaf always knows how to read a batch's change. In
  production it learns that from the tree's declared merge mode, and in a tree without one from the change itself
  (#7094). A change staged by v10.6.0 does not say it, and its value is then stored as a plain one.
  Production symbols: `BPlusLeafGrain.FoldPreparedCrdtDelta`, `WalRecord.StagedAs`.
- **Rows from elsewhere.** The model has no split, merge, shard copy or replication, whose rows and
  prepares bring stamps of another clock, and no batch that is aborted. Its leaf always knows that
  a key holds a counter. One that has it as a plain copy does not, which `ShardOwnershipCounter`
  models (#7077). A leaf born by a division gets
  the deletes below its rows along with them (#7080), which
  [`DivisionTransfer`](../bplustree/DivisionTransferRefinement.md) models. From an older build it gets
  none, and treats the rows like those of an old snapshot. Pinned by
  `BPlusLeafGrainTests.A_change_that_reaches_the_new_leaf_after_its_row_counts`. In a new shard, an
  older change that the old shard logged loses to a newer live row. Pinned by
  `BPlusLeafGrainTests.A_change_deleted_on_the_old_shard_stays_deleted_on_the_new_one`.
  Production symbols: `BPlusLeafGrain.WasSettledBefore`, `BPlusLeafGrain.AboveDeletes`.
- **Every change names the delete.** Here only the first change after a delete does. In production every
  later one names it as well (#7080), because an opening can start between two of them.
  [`DivisionTransfer`](../bplustree/DivisionTransferRefinement.md) has that rule, and its
  `OnlyTheFirstChangeNames` shows why.
  Production symbols: `BPlusLeafGrain.DeleteUnder`.
- **Changes that do not say what they know.** In the model every confirmed change names the delete it was made on, so one
  that does not is late (#7082). In production some confirmed changes do not: those of v10.6.0, those from another region
  or shard, one on a key whose tombstone was cleaned up, and a plain value that a counter goes on from. For a range delete,
  or one that a later change names, the
  order in the log does not tell on which side they were. The leaf notes them, and such a delete leaves the row alone, as
  before: the change counts, and a deleted amount can come back beside it. A snapshot takes the notes along
  (`LeafSnapshotBlob.UnplacedChanges`). It is the same with a range delete that the leaf reads only after the grace period for
  tombstones, and with a delete of v10.6.0 or from another region, neither of which tells what it left alone. A row that
  a division hands over goes by its stamp, too. In the test with the plain value the deleted amount can come back in any case (#7169). Pinned by
  `BPlusLeafGrainTests.An_increase_that_can_have_come_after_the_delete_is_not_taken_for_a_late_one`,
  `BPlusLeafGrainTests.A_plain_value_that_a_counter_goes_on_from_is_not_taken_for_a_late_increase`,
  `BPlusLeafGrainTests.A_snapshot_in_the_middle_of_an_opening_says_which_increases_can_have_come_after_a_delete` and
  `BPlusLeafGrainTests.What_this_shard_acknowledged_stays_beside_an_older_delete_of_another_shard`.
  Production symbols: `BPlusLeafGrain.NoteUnplacedChange`, `BPlusLeafGrain.CaptureUnplacedChanges`, `LeafSnapshotBlob.UnplacedChanges`, `WalRecord.KnowsDeletes`,
  `BPlusLeafGrain.MayHaveBeenCleanedUp`.
- **A plain value on a counter.** The model's two keys are apart: one has only changes, the other only plain values. In
  production a key can have both. There a plain value replaces what is older, like a delete, and the first change on it
  names its stamp (#7169). A change that names a batch's plain value shows that the batch had ended, so an opening puts the
  value in first (#7172). A plain write says which batches with a change of its key were open (`WalRecord.DeleteScope`), as
  a delete does (#7173). A batch's plain value goes above a row that holds only what was prepared before it, and that row is
  logged once more. Not in a replicated tree, since the other clusters could not do the same. There an older batch's change stays below the value by its stamp. A change asks first
  whether a batch that writes its key is confirmed, and applies its end then (#7175). A log written before does not name the
  values: there the fault of #7172 stays. An open leaf that reads its log again can hold the prepare of an ended batch as open
  while a plain value lands. It asks once more at that batch's end whether the row has gone past the change (#7044), the plain
  write does not name such a batch as open, and a snapshot taken meanwhile keeps the note that the change is settled. The prepare
  of a batch's plain value does not say what it replaces. So before it, the leaf applies the batches that are confirmed and whose end
  has not come, and logs the row with their changes under their names. An opening that reads this row takes their prepares out (#7094). Not
  in a replicated tree. Every record of a plain value names the batches whose change of the key is still open, also the one by which a new
  leaf logs a value that it had found prepared. Pinned by
  `BPlusLeafGrainTests.A_change_that_is_open_stays_so_although_the_new_leaf_reads_the_row_of_a_later_value_again`,
  `BPlusLeafGrainTests.A_batchs_plain_value_replaces_a_change_whose_batch_was_decided_before_it_was_prepared`,
  `BPlusLeafGrainTests.A_batchs_plain_value_replaces_a_change_that_was_applied_ahead_of_its_end_before_the_leaf_opened`,
  `BPlusLeafGrainTests.An_old_change_is_not_added_to_what_lands_while_the_leaf_reads_its_log_again`,
  `BPlusLeafGrainTests.A_plain_value_replaces_what_came_before_it_and_keeps_what_came_after`,
  `BPlusLeafGrainTests.A_batchs_change_that_is_being_logged_at_a_plain_write_counts`,
  `BPlusLeafGrainTests.An_increase_that_a_plain_write_overtakes_came_before_it`,
  `BPlusLeafGrainTests.Two_batches_on_a_counter_count_in_the_order_of_their_prepares` and
  `BPlusLeafGrainTests.A_change_after_a_confirmed_plain_value_is_added_to_it_although_the_batchs_end_comes_later`.
  Production symbols: `BPlusLeafGrain.HasReplacedWhatIsOlder`, `BPlusLeafGrain.NotePlainValueUnder`,
  `BPlusLeafGrain.TakeBatchValueItWasMadeOn`, `BPlusLeafGrain.ScopeOfPlainWrite`, `BPlusLeafGrain.ScopeOfPlainRow`,
  `BPlusLeafGrain.LogRowsOfOldPreparesAsync`, `BPlusLeafGrain.CancelChangesReplacedBy`,
  `BPlusLeafGrain.CancelChangesBelowLandedValues`, `BPlusLeafGrain.StoreAboveWhatCameBefore`, `BPlusLeafGrain.OpenValuesOf`,
  `BPlusLeafGrain.DropSettledChangesReplacedSince`, `BPlusLeafGrain.ApplyDecidedChangesBeforeStagingAsync`,
  `BPlusLeafGrain.ApplyAheadOfItsEndAsync`, `WalRecord.DeleteScope`.
- **A write ends within two minutes.** The model forgets a delete only when no older write is under
  way. Production forgets it after two minutes, well past the time an append may take.
  Production symbols: `BPlusLeafGrain.RememberDelete`.
- **A batch's delete is left out.** The model's batch changes both keys and deletes none. When a batch deletes a counter,
  set or map, the stamps of the prepares decide (#7162). [`WalBatchDeletes`](BatchDeletesRefinement.md) checks that.
  Production symbols: `BPlusLeafGrain.DeleteWhatCameBefore`.
- **The clean-up is left out.** Compaction removes a tombstone, or an expired row, and logs that. An opening reads
  this record before the end of a batch that came before it, and the batch's value then met no row and was back
  (#7159). So while a batch has a value of the key, the record leaves a tombstone, which compaction takes when it
  comes to the leaf again. Compaction leaves a key alone while a batch's change of a counter, set or map waits on it,
  and takes a plain value from before the delete out with the row. Pinned by
  `BPlusLeafGrainTests.A_cleaned_up_key_of_a_batch_stays_gone_when_its_leaf_reads_the_log_again` and
  `BPlusLeafGrainTests.A_deleted_key_is_cleaned_up_once_no_change_of_a_batch_waits_on_it`.
  Production symbols: `BPlusLeafGrain.ApplyTombstoneReap`, `SnapshotProjectionFolder.ApplyTombstoneReap`,
  `BPlusLeafGrain.CompactTombstonesCoreAsync`.
- **Caches, expiry and the digest are left out.** A caller that reads through a cache needs every
  change of a row to raise its stamp.
  No production symbol: the gap bounds what the model observes.
- **The raised stamp.** `LandChange` and `Commit` give a row they add a change to a newer stamp. In production the row with
  the change in it must win over the row it was added to, on the open leaf and when the record is read again. At
  its own, older stamp it would lose, and the change with it. The model adds a change to the row whatever the
  stamps are. Its properties hold without the raise, so no mutation removes it. Caches need it too.
  Production symbols: `BPlusLeafGrain.ApplyCrdtDeltaCoreAsync`.
- **The clock after an opening.** `Reopen` raises the clock to the newest stamp it has read. Only `TypeOK` notices when it
  does not, so no mutation removes it. The model's clock survives a stop, but for `LateRecords`, and its next stamp is a multiple of 8, which
  is above a raised stamp in any case. In production the stored clock can be older than the log.
  Production symbols: `LeafNodeState.Clock`.
- **The instance is small.** One counter key, one plain key, one restart, one snapshot and one record
  that is read again. The base configuration has three calls. It was also checked once with four, and
  held in 16,265,318 states.
  No production symbol: the gap bounds the checked instance.
