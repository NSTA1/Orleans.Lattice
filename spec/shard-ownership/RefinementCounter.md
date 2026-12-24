# Refinement note: a counter that moves between two shards

This note maps [`ShardOwnershipCounter.tla`](ShardOwnershipCounter.tla) to
Orleans.Lattice as it exists in code. It is a documented mapping, not a refinement proof:
the gates check its names, detectors and coverage, and none checks its claims.

The model follows one counter while a shard split or merge moves it, with increases, deletes
of the key and range deletes beside it. In some configurations a merge brings it back. A
counter's row says how much each client has added, and nothing in it says what had been
deleted before. That is why a copy is hard to read: if it lacks an amount, that amount may
have been deleted, or the copy may be too old to have it. `ShardOwnershipCrdt` checks that no
copy loses an amount. This module checks the opposite as well, that none brings a deleted one
back, and does so for the running leaf, for every opening from a snapshot, and for an opening
from the whole log.

Faults that this module covers, each as a mutation that fails:

- `DeleteUnderTheRowIsForgotten` and `OtherShardsChangeIsJoined` (#7036): a leaf that read its
  log again took a deleted amount for a new one. There were several ways into it, and each
  needed a rule of its own.
- `OldCopyIsReadAsNew`, `OvertakenCopyIsJoined` (#7036) and `ArrivedCopyIsNotChecked` (#7061): an
  old copy of the counter was joined with a row that already contained a newer one, when it was
  read, when it landed and when it arrived. A leaf now keeps the stamp of the newest copy that a
  counter's row contains, and leaves older copies out (`BPlusLeafGrain.IsOlderThanCopyUnder`).
  This module found the case in which a newer copy overtakes the older one.
- `CopyBetweenTwoVisitsCounts` (#7036): a range delete can visit the new shard twice under one
  stamp, before a copy arrives and after the map has changed. The copy was logged as made on
  that delete, so an opening counted it although the second visit had removed it. A copy
  older than a delete that found no row no longer notes or names it. This module found it.
- `LateCopyIsJoined` (#7038): the first fix joined a copy with a row that had changed while
  the copy was being logged, also if the change was a delete. This module found it.
- `OldCopyIsJoined` (#7050): the last copy of a move was joined with a row that had been
  deleted and increased on the new shard before it arrived. It is skipped now, before it is
  logged and again when it lands (`BPlusLeafGrain.IsBelowDeleteUnder`).
- `DeletedCopyIsNotRepaired` (#6976): without a merge's repair before the map changes, a range
  delete that has removed the copy on the new shard also costs what was added later.
- `RangeDeleteUnderAJoinedCopy` (#7053) and `SealedRowIsJoined` (#7049): not fixed. The model
  leaves the first out, and checks a fix for the second (see the gaps).

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `n`, `call` | The clients' calls, each with its step, its stamp and the delete it names | One turn of `BPlusLeafGrain.ApplyCrdtDeltaAsync`, `BPlusLeafGrain.DeleteAsync` or `LatticeGrain.DeleteRangeAsync`. The delete a change names is `WalRecord.BuildsOnDelete`. |
| `last` | Each shard's clock. It moves with the shard's own stamps and when a copy or a range delete lands | `LeafNodeState.Clock` of the leaf that has the key. |
| `leaf` | Each shard's row, the newest delete under it, whether a logged change has named that, the newest range delete the leaf remembers, and the newest copy the row contains | The leaf's `LwwValue`, and `_deletesUnderRows`, `_unnamedDeletes`, `_recentDeletes` and `_copiesUnderRows` in `BPlusLeafGrain`. `known` is `BPlusLeafGrain.IsCrdtRow`, and `own` is what `BPlusLeafGrain.NoteWhoseRow` keeps. |
| `wal` | The log | The log partition that the leaves of both shards write to. |
| `inPlace` | Whether a range delete's record lies in the same partition of the log as the key's, or in one that is read later | The partition of the range's first key. |
| `merge`, `phase`, `moves`, `owner` | Whether the first move is a merge, its step, and the map | `TreeShardConsolidationState.Phase` or `TreeShardSplitState.Phase`, and the tree's `ShardMap`. |
| `carry`, `copies`, `final` | The copy of a pass that is under way, one of an earlier pass that was given up, and whether one has been made since the last step of the move | One batch of a drain, handed to `BPlusLeafGrain.MergeManyAsync`. |
| `passed` | The row an increase passes on, while the other shard logs it | One call of `BPlusLeafGrain.MergeManyAsync` for a forwarded write. |
| `opens` | The openings so far | A modelling device that bounds them. |
| `kept` | A stored snapshot that gets old, and the first record it does not claim | `LeafSnapshotBlob`, with `LeafSnapshotBlob.DeletesUnderRows` and `LeafSnapshotBlob.CopiesUnderRows`. |
| `ended` | Which call had ended before which one began | A modelling device: what an observer of the acknowledged calls knows. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `BeginIncrease` | An increase gets its stamp at the owner, and the delete it has to name | `BPlusLeafGrain.ApplyCrdtDeltaAsync` with `BPlusLeafGrain.DeleteUnder`. | Yes: `BPlusLeafGrainTests.A_change_with_an_old_stamp_that_lands_after_the_delete_counts`. |
| `StoreIncrease(i)` | It is in the log | The same method's append. | Yes: `BPlusLeafGrainTests.A_deleted_change_a_running_leaf_reads_again_stays_deleted`. |
| `LandIncrease(i)` | It is joined with the row. If that is a copy, the leaf keeps the copy's stamp | The same method after the append, with `BPlusLeafGrain.NoteCopyUnder`. | Yes: `BPlusLeafGrainTests.A_change_that_reaches_the_new_leaf_after_its_row_counts`. |
| `Forward(i)` | During a move the shard passes the row on before it answers; it is logged on the other shard | `ShardRootGrain.ForwardLocalWriteToShadowIfNeededAsync`, which ends in `BPlusLeafGrain.MergeManyAsync`. | Yes: `ShardConsolidationIntegrationTests.Crdt_writes_that_race_a_fold_still_converge`. |
| `LandForward(i)` | It is stored there, beside a copy of a pass that may be under way | `BPlusLeafGrain.MergeManyAsync` after its append. | Yes: `BPlusLeafGrainTests.A_deleted_change_in_a_copy_that_a_newer_one_overtakes_stays_deleted`. |
| `Delete` | A delete of the key at the owner, during a merge also on the other shard | `BPlusLeafGrain.DeleteAsync`, and `ShardRootGrain.ForwardLocalDeleteToShadowIfNeededAsync`. | Yes: `BPlusLeafGrainTests.A_change_deleted_on_the_old_shard_stays_deleted_on_the_new_one`. |
| `BeginRange` | A range delete takes its stamp and the map | `LatticeGrain.IssueRangeDeleteStampAsync`. | Yes: `BPlusLeafGrainTests.Counter_copied_again_after_another_shards_range_delete_has_only_the_new_amount`. |
| `Visit(i, s)` | It deletes what one shard holds | `BPlusLeafGrain.DeleteRangeCoreAsync`. | Yes: `BPlusLeafGrainTests.A_change_copied_between_two_visits_of_a_range_delete_stays_deleted`. |
| `EndRange(i)` | It checks the map, visits a new owner, and ends | `LatticeGrain.ConfirmRoutingAsync` and `LatticeGrain.AwaitFrozenSlotsMovedAsync`. | Yes: `RangeDeleteDuringMigrationIntegrationTests.A_delete_between_a_splits_last_drain_and_the_flip_leaves_no_key_alive_once_acknowledged`. |
| `BeginMove` | The move starts, and copies are made | `ShardRootGrain.BeginSplitAsync`. | Yes: `SplitCrdtImportJoinIntegrationTests.A_G_counter_keeps_the_saga_and_the_non_atomic_increment_across_a_split`. |
| `Freeze` | The old shard refuses the key | `ShardRootGrain.SealMovedSlotsAndEnterRejectAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_freezes_the_donor_before_the_routing_map_flips`. |
| `ChangeMap` | The map gives the key to the new shard, after one more copy. A merge first gives the new shard back what was added after a range delete had removed its copy | `LatticeRegistryGrain.ReassignSlotsAsync`, after `TreeShardConsolidationGrain.RestoreRowsWrittenAfterARangeDeleteAsync`. | Yes: `TreeShardSplitGrainTests.Swap_runs_final_drain_after_reject_and_before_shard_map_flip`, `FoldRangeDeleteRewriteIntegrationTests.A_counter_deleted_inside_a_fold_holds_only_what_was_added_since` and `TreeShardConsolidationGrainTests.Swap_gives_the_survivor_back_only_rows_newer_than_its_own_tombstones`. |
| `EndMove` | The move is over, after the last copy | `TreeShardConsolidationGrain.FinaliseAsync` and `TreeShardSplitGrain.FinaliseAsync`. | Yes: `ShardConsolidationIntegrationTests.Crdt_values_converge_across_a_fold`. |
| `ReadRow` | A copy pass reads the row on the old shard | `TreeShardConsolidationGrain.DrainAsync` and the drains of `TreeShardSplitGrain`. | Yes: `ShardConsolidationIntegrationTests.Crdt_values_converge_across_a_fold`. |
| `LogCopy(c)` | The copy meets the row on the new shard and is refused, or logged to replace it or joined with it | `BPlusLeafGrain.MergeManyAsync` up to its append, with `BPlusLeafGrain.IsOlderThanCopyUnder` and `BPlusLeafGrain.TryJoinMigratedCrdtRow`. | Yes: `BPlusLeafGrainTests.A_counter_that_was_copied_twice_holds_what_the_last_copy_and_this_shard_gave_it` |
| `GiveUp` | A pass gets no answer in time and starts again; its first copy arrives and lands all the same, at any time | A retry of `TreeShardConsolidationGrain.DrainAsync` or of the drains of `TreeShardSplitGrain`. | Yes: `BPlusLeafGrainTests.An_older_copy_that_arrives_after_an_increase_adds_nothing`. |
| `LandCopy(c)` | It is stored, joined once more if the row has changed meanwhile, or left out if the row contains a newer copy | `BPlusLeafGrain.MergeManyAsync` after its append, with `BPlusLeafGrain.IsBelowDeleteUnder` and `BPlusLeafGrain.IsOlderThanCopyUnder`. | Yes: `BPlusLeafGrainTests.A_change_deleted_while_a_copy_of_it_is_being_logged_stays_deleted`. |
| `Open(s, i)` | A leaf opens, from a snapshot that claims the records before `i` or from the whole log, and goes on from there | `BPlusLeafGrain.WasDeletedSince`, `BPlusLeafGrain.DropWhatWasDeletedUnder` and `BPlusLeafGrain.ApplyDeleteRange`, with `BPlusLeafGrain.AdoptDeletesUnderRows` for what the snapshot knows of deletes. | Yes: `BPlusLeafGrainTests.A_deleted_change_stays_deleted_when_the_snapshot_claims_less_than_it_holds`. |
| `StoreSnapshot(s)` | A snapshot is stored. It claims the log up to the first record of the shard that has not landed | `BPlusLeafGrain.CaptureSnapshotCoreAsync`, with `BPlusLeafGrain.CaptureDeletesUnderRows` and `BPlusLeafGrain.CaptureCopiesUnderRows`. | Yes: `BPlusLeafGrainTests.An_increase_stamped_below_two_copies_under_way_counts`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock | Not applicable: a modelling device with no production step. | Not applicable |

The four properties about openings go further than `Open`: they compute, in every state, what the
leaf would hold if it opened now, from a snapshot that claims any part of the log and from the
whole log.

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `DeletedStaysDeleted` | An amount that was deleted is never shown again. | Yes: `BPlusLeafGrainTests.A_change_deleted_while_a_copy_of_it_is_being_logged_stays_deleted`. |
| `IncreasesCount` | An acknowledged increase counts, unless a delete may have come after it. | Yes: `ShardConsolidationIntegrationTests.Crdt_writes_that_race_a_fold_still_converge`. |
| `OpeningBringsNothingBack` | Nor is a deleted amount shown after an opening from a snapshot. | Yes: `BPlusLeafGrainTests.A_change_copied_between_two_visits_of_a_range_delete_stays_deleted`, `BPlusLeafGrainTests.A_copy_between_two_visits_of_a_range_delete_stays_deleted`, `BPlusLeafGrainTests.A_deleted_change_in_a_copy_that_a_newer_one_overtakes_stays_deleted` and `BPlusLeafGrainTests.A_counter_that_was_copied_twice_holds_what_the_last_copy_and_this_shard_gave_it`. |
| `OpeningLosesNothing` | Such an opening keeps every increase that counts. | Yes: `BPlusLeafGrainTests.A_change_that_lands_after_a_snapshot_with_a_newer_one_counts`, `BPlusLeafGrainTests.An_increase_stamped_below_two_copies_under_way_counts` and `BPlusLeafGrainTests.A_copy_just_above_the_copy_it_replaces_is_still_there_when_it_is_read_again`. |
| `LogBringsNothingBack` | Nor is one shown after an opening from the whole log. | Yes: `BPlusLeafGrainTests.A_change_deleted_on_the_old_shard_stays_deleted_on_the_new_one`. |
| `LogLosesNothing` | Such an opening keeps every increase that counts. | Yes: `BPlusLeafGrainTests.A_change_that_reaches_the_new_leaf_after_its_row_counts`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **An open fault.** The configurations with a way back take
  #7049 as fixed: a copy replaces a row that the shard still holds sealed, and that row is
  noted as deleted. Production joins the two today
  (`BPlusLeafGrain.TryJoinMigratedCrdtRow`), and `SealedRowIsJoined` shows what follows. To
  replace the row without the note is not enough: an opening then finds the shard's own old
  change in the log and adds it. An opening also has to check every copy that the other shard
  logged as joined against the newer row. `BPlusLeafGrain.WasDeletedSince` does that, also if the
  leaf has the counter only as a plain copy (#7077).
  Production symbols: `BPlusLeafGrain.TryJoinMigratedCrdtRow`,
  `BPlusLeafGrain.WasDeletedSince`.
- **Every change names the delete.** In production each change names the delete under its row (#7080).
  Here only the first one after the delete does. `DivisionTransfer` has the newer rule.
  Production symbols: `BPlusLeafGrain.DeleteUnder`.
- **Equal stamps.** Of two rows with one stamp and different amounts, production keeps the one with the
  larger bytes. Here the one that a move brought wins.
  Production symbols: `LwwValue.Merge`.
- **What a merge gives back.** It is an ordinary record here, which names no delete. Read behind an
  increase with the same stamp, such a record can lose the other amounts until the last copy of the
  merge (#7080). No configuration has both the older snapshot and the range delete that this takes, so
  no run of this module says anything about it.
  Production symbols: `TreeShardConsolidationGrain.RestoreRowsWrittenAfterARangeDeleteAsync`.
- **A stretch of the log read twice.** A leaf can read a stretch once while the key is another shard's
  and once after it has come back (#7079). Here an opening always reads its shard's own records.
  Production symbols: `BPlusLeafGrain.TryDriveReadOwedAboveGapAsync`.
- **A range delete on its way.** It takes its stamp first and reaches a shard later. What is
  written there in between has a newer stamp and is not removed. For an increase that is
  #7033. For a copy that is joined it is #7053: the joined row gets a new stamp in
  `BPlusLeafGrain.TryJoinMigratedCrdtRow`, so old amounts outlive the delete. The model lets
  neither happen while a range delete is on its way to that shard. `RangeDeleteUnderAJoinedCopy`
  shows #7053.
  Production symbols: `BPlusLeafGrain.TryJoinMigratedCrdtRow`.
- **A range delete that never ends.** While one is on its way, the properties do not judge what
  was deleted. A single delete can find nothing, because the leaf has read the range delete's
  record from another shard first, and an opening can then show the copied row until the range
  delete gets to this shard. If its caller stops in between, the row stays.
  No production symbol: the gap bounds the checked instance.
- **The clocks.** Each shard has its own, and it is never behind what has landed there. Two kinds
  are checked: one where a new stamp is well above the newest, and one that lags, where it can be
  exactly one step above. That only matters beside a range delete: without one, both give the same
  states. A change that arrives after a range delete and has a stamp from before
  it is not modelled. The leaf that has applied the delete gives its own changes a higher stamp
  (`BPlusLeafGrain.AboveDeletes`), but a copy from the old shard keeps its stamp. The open leaf
  shows it, and an opening applies the delete by stamp and removes it (#7057).
  `ShardOwnershipRangeDelete` has such a write for a plain value that is not copied.
  Production symbols: `BPlusLeafGrain.AboveDeletes`.
- **The exception of #7052.** Another shard's range delete leaves alone what this shard has
  logged, but not a counter that was copied here and not changed since
  (`BPlusLeafGrain.IsOutOfReach`). The model has the exception, and no run needs it: the last
  copy always brings the tombstone. Only a test covers it,
  `BPlusLeafGrainTests.A_copied_counter_is_deleted_by_the_other_shard_until_this_one_increases_it`.
  Production symbols: `BPlusLeafGrain.IsOutOfReach`.
- **Two shards.** A leaf cannot tell the shard a counter was copied from from any other, so a
  range delete that a third shard logged also removes a copied counter that has not been
  changed here since (`BPlusLeafGrain.IsOutOfReach`). The model has no third shard.
  Production symbols: `BPlusLeafGrain.IsOutOfReach`.
- **Increases that overlap.** One configuration (`Overlap`) lets other steps run while an increase
  is being logged, with three calls and two copy passes. In all others an increase ends before the
  next step of another call begins, so range deletes, snapshots and a pass that was given up are
  not checked beside such an increase.
  No production symbol: the gap bounds the checked instance.
- **Copies that change places in the log.** The model decides what to do with a copy and logs it
  in one step. In production two copies can be decided in one order and logged in the other. If
  the newer one was joined, its record has a new stamp and does not say which copy it was. An
  opening from the whole log then joins an older copy that stands behind it
  (`BPlusLeafGrain.IsOlderThanCopyUnder`). The open leaf and a snapshot are right. Found by
  reading.
  Production symbols: `BPlusLeafGrain.IsOlderThanCopyUnder`.
- **A batch that commits late.** An atomic batch prepared on the old shard before the freeze may
  commit there after the map has changed, and its row then goes along with the last pass. The
  model has no batch. That an increase of the new shard survives beside such copies is covered by
  a test, `BPlusLeafGrainTests.An_increase_stamped_below_two_copies_under_way_counts`.
  No production symbol: the gap bounds the checked instance.
- **A batch, and a leaf that divides.** A batch's commit changes a row that the leaf does not
  log, and a division hands a row to another leaf. The leaf notes both with
  `BPlusLeafGrain.NoteDeleteUnder`. `WalDeleteOrder` and `SecondDivision` model them, for one
  shard.
  Production symbols: `BPlusLeafGrain.NoteDeleteUnder`.
- **Older builds.** A snapshot or a record of an older build does not name the deletes, and an
  older change then loses to a newer row (`BPlusLeafGrain.WasDeletedSince`). Nor does it name the
  newest copy (`LeafSnapshotBlob.CopiesUnderRows`), and an older one is joined. The model assumes
  that every silo knows the rules.
  Production symbols: `BPlusLeafGrain.WasDeletedSince`, `LeafSnapshotBlob.CopiesUnderRows`.
