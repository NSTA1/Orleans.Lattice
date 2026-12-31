# Refinement note: a counter that moves between two shards and names its deletes

This note maps [`ShardOwnershipCounterBase.tla`](ShardOwnershipCounterBase.tla) to
Orleans.Lattice as it exists in code. It is a documented mapping, not a refinement proof:
the gates check its names, detectors and coverage, and none checks its claims.

The model follows one counter while a shard split or merge moves it, with increases, deletes
of the key and range deletes beside it. In some configurations a merge brings it back, and in
one it then leaves again. A counter's row says how much each client has added, and nothing in it
says what had been deleted before. That is why a copy is hard to read: if it lacks an amount,
that amount may have been deleted, or the copy may be too old to have it. `ShardOwnershipCrdt`
checks that no copy loses an amount. This module checks the opposite as well, that none brings a
deleted one back, and does so for the running leaf, for every opening from a snapshot, and for
an opening from the whole log.

A row therefore has a *base*, the stamp of the newest delete under it: what is older and not in the
row is gone. Every change, copy and division names it. Of two rows the newer base counts, a side that
is older than it is dropped, and the others are joined.

## Two modules for one counter

Since #7049 a copy says what had been deleted under its row (`CopyBatch`, `WalRecord.KnowsDeletes`). A silo of
v10.6.0 sends copies that do not, and what a log already holds stays as it is. So the leaf has both sets of rules, and
each has a module:

| | A copy that names its base | A copy that says nothing |
|---|---|---|
| Module | `ShardOwnershipCounterBase`, this one | [`ShardOwnershipCounter`](RefinementCounter.md) |
| Is it too old? | `BPlusLeafGrain.StandsOn` against the newer base of the two | `BPlusLeafGrain.IsOlderThanCopyUnder`, and `BPlusLeafGrain.IsBelowDeleteUnder` |
| Joined with | every live row that stands on the base; the copy says that it is a counter | a row that this leaf knows as a counter |
| Stamp when joined | `BPlusLeafGrain.JoinedStamp`: that of the newer part, or one step above | a new time of the leaf's clock |
| The first copy that comes back | nothing special | `BPlusLeafGrain.NoteWhatWasPassedOver` |
| Another shard's range delete | does not reach it | reaches it while the slot is on its way here (`BPlusLeafGrain.HoldsUntoldCopy`, #7052) |
| Read again, as old as the delete | gone (`BPlusLeafGrain.IsRemovedBy`) | stays |

**Copies of both kinds for one row are in neither module.** By reading, and by a test for each order:

- Silent, then one with a base: the base counts for both, and the leaf forgets that the first one was silent.
- With a base, then a silent one: the leaf goes by the older rules, with the base it has. A copy from before that
  delete is left out. One that is newer can still bring an amount back that was deleted on the other shard after the
  first copy, as in v10.6.0.
- A leaf that got a silent copy says nothing either when it passes the row on.

Pinned by `BPlusLeafGrainTests.What_was_deleted_between_two_copies_does_not_count_in_any_order` and
`BPlusLeafGrainTests.A_leaf_does_not_vouch_for_a_copy_that_said_nothing`.

## Faults

Faults that this module covers, each as a mutation that fails:

- `BaseDeleteUnderTheRowIsForgotten` and `BaseOtherShardsChangeIsJoined` (#7036): a leaf that read its
  log again took a deleted amount for a new one.
- `CopyKeepsItsBaseBack` (#7049, #7061, #7064, #7077, #7079): a copy did not say what had been deleted
  under its row. An old copy, an old record or an old row that the shard still held sealed was then
  joined with it. For each of these there was a rule of its own before, and there was none for a
  counter that came back to its first shard, nor for a tree that declares its kind of value.
- `OlderSideIsJoined`: the copy names its base, and the older row is joined all the same.
- `BaseLateCopyIsJoined` (#7038): the first fix joined a copy with a row that had changed while
  the copy was being logged, also if the change was a delete. This module found it.
- `BaseOldCopyIsJoined` (#7050): the last copy of a move was joined with a row that had been
  deleted and increased on the new shard before it arrived. It is skipped, before it is
  logged and again when it lands (`BPlusLeafGrain.StandsOn`).
- `JoinTakesANewTime` (#7053): a joined row got a new time from the leaf's clock, and a range delete
  that was on its way was older then and had no effect. The row is only as new as its newest part, or
  one step above the newer side. This module found the fault.
- `RemovalLeavesALiveRow`, `OthersRemovalDoesNotCount` (#7078) and `RemovalForgetsItsStamp`: once a
  deleted row was cleaned up, a leaf knew nothing of the delete, and an opening brought the amount back.
  It now remembers the newest stamp it has cleaned up, and what comes next names that. This module found
  the last of the three.
- `PassedOnWithoutItsBase`: an increase that is passed on during a move brings the whole row, so it has to name the base
  as a copy pass does. That it brings the amounts is not needed for any property here: the next copy is always joined,
  and brings them too.
- `OthersDeleteReachesACopy`: another shard's range delete removed a copied counter also if this shard
  knew all deletes. With clocks that lag, an acknowledged increase is lost by that. This module found it.
- `BaseDeletedCopyIsNotRepaired` (#6976): without a merge's repair before the map changes, a range
  delete that has removed the copy on the new shard also costs what was added later.
- `CopyDoesNotSayItsKind`, `DivisionDoesNotSayTheKind` (#7088) and `DivisionKeepsItsBaseBack`: a leaf
  that got a row did not know that it was a counter, or what had been deleted under it.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `n`, `call` | The clients' calls, each with its step, its stamp and the delete it names | One turn of `BPlusLeafGrain.ApplyCrdtDeltaAsync`, `BPlusLeafGrain.DeleteAsync` or `LatticeGrain.DeleteRangeAsync`. The delete a change names is `WalRecord.BuildsOnDelete`. |
| `last` | Each shard's clock. It moves with the shard's own stamps and when a copy or a range delete lands | `LeafNodeState.Clock` of the leaf that has the key. |
| `leaf` | Each shard's row, its base, the newest delete the leaf remembers, the newest one whose row it has cleaned up, and for a leaf that a division bore the record with which it got the row (`born`) | The leaf's `LwwValue`, and `_deletesUnderRows`, `_recentDeletes` and `_newestRemoved` in `BPlusLeafGrain`. `born` stands for where the new leaf starts to read, `LeafNodeState.BirthReadPositions`. `known` is `BPlusLeafGrain.IsCrdtRow`, and `own` is what `BPlusLeafGrain.NoteWhoseRow` keeps. |
| `wal` | The log | The log partition that the leaves of both shards write to. |
| `inPlace` | Whether a range delete's record lies in the same partition of the log as the key's, or in one that is read later | The partition of the range's first key. |
| `merge`, `phase`, `moves`, `owner` | Whether the first move is a merge, its step, and the map | `TreeShardConsolidationState.Phase` or `TreeShardSplitState.Phase`, and the tree's `ShardMap`. |
| `carry`, `copies`, `final` | The copy of a pass that is under way with the base it was sent with, one of an earlier pass that was given up, and whether one has been made since the last step of the move | One `CopyBatch` of a drain, handed to `BPlusLeafGrain.MergeManyAsync`. |
| `passed` | The row an increase passes on, while the other shard logs it | One call of `BPlusLeafGrain.MergeManyAsync` for a forwarded write. |
| `opens` | The openings so far | A modelling device that bounds them. |
| `kept` | A stored snapshot that gets old, and the first record it does not claim | `LeafSnapshotBlob`, with `LeafSnapshotBlob.DeletesUnderRows`. |
| `removals` | The deleted rows cleaned up so far | A modelling device that bounds them. |
| `ended` | Which call had ended before which one began | A modelling device: what an observer of the acknowledged calls knows. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `BeginIncrease` | An increase gets its stamp at the owner, and the delete it has to name | `BPlusLeafGrain.ApplyCrdtDeltaAsync` with `BPlusLeafGrain.DeleteUnder`. | Yes: `BPlusLeafGrainTests.A_change_with_an_old_stamp_that_lands_after_the_delete_counts`. |
| `StoreIncrease(i)` | It is in the log | The same method's append. | Yes: `BPlusLeafGrainTests.A_deleted_change_a_running_leaf_reads_again_stays_deleted`. |
| `LandIncrease(i)` | It is joined with the row | The same method after the append. | Yes: `BPlusLeafGrainTests.A_change_that_reaches_the_new_leaf_after_its_row_counts`. |
| `Forward(i)` | During a move the shard passes the row on before it answers; it is logged on the other shard | `ShardRootGrain.ForwardLocalWriteToShadowIfNeededAsync`, which ends in `BPlusLeafGrain.MergeManyAsync`. | Yes: `ShardConsolidationIntegrationTests.Crdt_writes_that_race_a_fold_still_converge`. |
| `LandForward(i)` | It is stored there, beside a copy of a pass that may be under way | `BPlusLeafGrain.MergeManyAsync` after its append. | Yes: `BPlusLeafGrainTests.A_deleted_change_in_a_copy_that_a_newer_one_overtakes_stays_deleted`. |
| `Delete` | A delete of the key at the owner, during a merge also on the other shard | `BPlusLeafGrain.DeleteAsync`, and `ShardRootGrain.ForwardLocalDeleteToShadowIfNeededAsync`. | Yes: `BPlusLeafGrainTests.A_change_deleted_on_the_old_shard_stays_deleted_on_the_new_one`. |
| `BeginRange` | A range delete takes its stamp and the map | `LatticeGrain.IssueRangeDeleteStampAsync`. | Yes: `BPlusLeafGrainTests.Counter_copied_again_after_another_shards_range_delete_has_only_the_new_amount`. |
| `Visit(i, s, silent)` | It deletes what one shard holds. A leaf that finds nothing to delete logs and remembers nothing | `BPlusLeafGrain.DeleteRangeCoreAsync`. | Yes: `BPlusLeafGrainTests.A_change_copied_between_two_visits_of_a_range_delete_stays_deleted`. |
| `EndRange(i)` | It checks the map, visits a new owner, and ends | `LatticeGrain.ConfirmRoutingAsync` and `LatticeGrain.AwaitFrozenSlotsMovedAsync`. | Yes: `RangeDeleteDuringMigrationIntegrationTests.A_delete_between_a_splits_last_drain_and_the_flip_leaves_no_key_alive_once_acknowledged`. |
| `BeginMove` | The move starts, and copies are made | `ShardRootGrain.BeginSplitAsync`. | Yes: `SplitCrdtImportJoinIntegrationTests.A_G_counter_keeps_the_saga_and_the_non_atomic_increment_across_a_split`. |
| `Freeze` | The old shard refuses the key | `ShardRootGrain.SealMovedSlotsAndEnterRejectAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_freezes_the_donor_before_the_routing_map_flips`. |
| `ChangeMap` | The map gives the key to the new shard, after one more copy. A merge first gives the new shard back what was written after a range delete had removed its copy, as a copy that names the delete | `LatticeRegistryGrain.ReassignSlotsAsync`, after `TreeShardConsolidationGrain.RestoreRowsWrittenAfterARangeDeleteAsync`. | Yes: `TreeShardSplitGrainTests.Swap_runs_final_drain_after_reject_and_before_shard_map_flip`, `FoldRangeDeleteRewriteIntegrationTests.A_counter_deleted_inside_a_fold_holds_only_what_was_added_since` and `TreeShardConsolidationGrainTests.Swap_gives_the_survivor_back_only_rows_newer_than_its_own_tombstones`. |
| `EndMove` | The move is over, after the last copy | `TreeShardConsolidationGrain.FinaliseAsync` and `TreeShardSplitGrain.FinaliseAsync`. | Yes: `ShardConsolidationIntegrationTests.Crdt_values_converge_across_a_fold`. |
| `ReadRow` | A copy pass reads the row on the old shard, and its base. If there is none, a merge deletes the row that the other shard still holds sealed | `TreeShardConsolidationGrain.DrainAsync` and the drains of `TreeShardSplitGrain`. The deletion is the subject of [`FoldComparison`](RefinementFoldComparison.md). | Yes: `ShardConsolidationIntegrationTests.Crdt_values_converge_across_a_fold`. |
| `LogCopy(c)` | The copy meets the row on the new shard and is refused, or logged to replace it or joined with it | `BPlusLeafGrain.MergeManyAsync` up to its append, with `BPlusLeafGrain.TryJoinMigratedCrdtRow` and `BPlusLeafGrain.JoinedStamp`. | Yes: `BPlusLeafGrainTests.What_was_deleted_between_two_copies_does_not_count_in_any_order` and `BPlusLeafGrainTests.A_copy_that_is_joined_ahead_of_a_range_delete_goes_with_it`. |
| `GiveUp` | A pass gets no answer in time and starts again; its first copy arrives and lands all the same, at any time | A retry of `TreeShardConsolidationGrain.DrainAsync` or of the drains of `TreeShardSplitGrain`. | Yes: `BPlusLeafGrainTests.An_older_copy_that_arrives_after_an_increase_adds_nothing`. |
| `LandCopy(c)` | It is stored, joined once more if the row has changed meanwhile, or left out if a newer delete lies under the row by then. The clock moves past it | `BPlusLeafGrain.MergeManyAsync` after its append, with `BPlusLeafGrain.StandsOn`. | Yes: `BPlusLeafGrainTests.A_change_deleted_while_a_copy_of_it_is_being_logged_stays_deleted`. |
| `Open(s, i)` | A leaf opens, from a snapshot that claims the records before `i`, from the whole log, or from the record with which a division gave it the row, and goes on from there | `BPlusLeafGrain.WasDeletedSince`, `BPlusLeafGrain.DropWhatWasDeletedUnder` and `BPlusLeafGrain.ApplyDeleteRange`, with `BPlusLeafGrain.AdoptDeletesUnderRows` for what the snapshot knows of deletes. | Yes: `BPlusLeafGrainTests.A_deleted_change_stays_deleted_when_the_snapshot_claims_less_than_it_holds`. |
| `StoreSnapshot(s)` | A snapshot is stored. It claims the log up to the first record of the shard that has not landed | `BPlusLeafGrain.CaptureSnapshotCoreAsync`, with `BPlusLeafGrain.CaptureDeletesUnderRows`. | Yes: `BPlusLeafGrainTests.An_increase_stamped_below_two_copies_under_way_counts`. |
| `Divide(s)` | The key's leaf divides, and the key goes to the new leaf. That leaf learns the row's kind and its base, and logs the row | `BPlusLeafGrain.HandOverAsync` into `BPlusLeafGrain.MergeEntriesAsync`. | Yes: `BPlusLeafGrainTests.Copy_that_arrives_after_a_division_is_told_apart`. |
| `Remove(s)` | A deleted row is cleaned up, long after its delete | `BPlusLeafGrain.CompactTombstonesAsync`, and `BPlusLeafGrain.ApplyTombstoneReap` for its record. What comes next names it: `BPlusLeafGrain.NoteRemovedUnder`. | Yes: `BPlusLeafGrainTests.A_copied_counter_that_was_cleaned_up_stays_deleted_when_the_log_is_read_from_the_start`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock | Not applicable: a modelling device with no production step. | Not applicable |

The four properties about openings go further than `Open`: they compute, in every state, what the
leaf would hold if it opened now, from a snapshot that claims any part of the log and from the
whole log.

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `DeletedStaysDeleted` | An amount that was deleted is never shown again. | Yes: `BPlusLeafGrainTests.A_change_deleted_while_a_copy_of_it_is_being_logged_stays_deleted` and `CounterMovesThereAndBackIntegrationTests.Counters_deleted_on_the_other_shard_come_back_with_only_what_was_added_since`. |
| `IncreasesCount` | An acknowledged increase counts, unless a delete may have come after it. | Yes: `ShardConsolidationIntegrationTests.Crdt_writes_that_race_a_fold_still_converge`. |
| `OpeningBringsNothingBack` | Nor is a deleted amount shown after an opening from a snapshot. | Yes: `BPlusLeafGrainTests.A_change_copied_between_two_visits_of_a_range_delete_stays_deleted`, `BPlusLeafGrainTests.A_copy_between_two_visits_of_a_range_delete_stays_deleted`, `BPlusLeafGrainTests.A_deleted_change_in_a_copy_that_a_newer_one_overtakes_stays_deleted`, `BPlusLeafGrainTests.A_counter_that_was_copied_twice_holds_what_the_last_copy_and_this_shard_gave_it`, `BPlusLeafGrainTests.What_was_deleted_where_a_copy_had_been_joined_stays_deleted_on_the_next_shard`, `BPlusLeafGrainTests.What_was_deleted_after_a_copy_was_joined_stays_deleted_when_a_plain_copy_follows` and `BPlusLeafGrainTests.A_counter_that_was_deleted_elsewhere_comes_back_with_only_what_was_added_since`. |
| `OpeningLosesNothing` | Such an opening keeps every increase that counts, also of a row that a merge gives back. | Yes: `BPlusLeafGrainTests.Counter_that_comes_whole_is_joined_with_what_the_leaf_read_before`, `BPlusLeafGrainTests.A_change_that_lands_after_a_snapshot_with_a_newer_one_counts`, `BPlusLeafGrainTests.An_increase_stamped_below_two_copies_under_way_counts` and `BPlusLeafGrainTests.A_copy_just_above_the_copy_it_replaces_is_still_there_when_it_is_read_again`. |
| `LogBringsNothingBack` | Nor is one shown after an opening from the whole log. | Yes: `BPlusLeafGrainTests.A_change_deleted_on_the_old_shard_stays_deleted_on_the_new_one`. |
| `LogLosesNothing` | Such an opening keeps every increase that counts. | Yes: `BPlusLeafGrainTests.A_change_that_reaches_the_new_leaf_after_its_row_counts`. |
| `KindIsKnown` | A leaf that holds a counter's row knows that it is one, however it got it. | Yes: `BPlusLeafGrainTests.Copy_that_arrives_after_a_division_is_told_apart`. |
| `ClockIsNotBehind` | A leaf's clock is at or above the stamps of its rows, so what it writes next is newer. | Yes: `BPlusLeafGrainTests.The_clock_is_at_or_above_a_joined_copy_before_it_is_logged`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A leaf that reads a stretch twice.** While the key is another shard's, an opening passes over
  the leaf's own old records of it, the deletes among them. The leaf can have to read them again
  later: behind an append that was still open (`BPlusLeafGrain.TryDriveReadOwedAboveGapAsync`), or
  behind a batch it may not record (`LatticeOptions.MaxDurableUnresolvedReplayWork`). If the key has
  come back by then, they count as its own once more, and the base of the row tells them apart. The model
  lets every opening leaf read again from any record; a leaf that reads on without opening is not in it.
  Production symbols: `BPlusLeafGrain.TryDriveReadOwedAboveGapAsync`,
  `LatticeOptions.MaxDurableUnresolvedReplayWork`.
- **What a merge gives back.** The configuration `GivenBack` has one merge, one range delete and one
  old snapshot, and no overlapping increases. That the row
  names the delete it is put on follows the code: without the name this configuration holds as well.
  Production symbols: `TreeShardConsolidationGrain.RestoreRowsWrittenAfterARangeDeleteAsync`.
- **A row as new as its base.** A delete removes a row of the same stamp: the tombstone wins, on the leaf, at an opening
  and in v10.6.0. A joined row can get exactly that stamp, because it is one step above its parts. So a side that is only
  as new as the base was put on it if it names that delete itself, and otherwise it is what the delete removed. No
  configuration gets to such a pair with more to join. A leaf test has it,
  `BPlusLeafGrainTests.A_copy_that_is_joined_ahead_of_a_range_delete_goes_with_it`.
  Production symbols: `BPlusLeafGrain.StandsOn`, `BPlusLeafGrain.IsRemovedBy`.
- **Which of two rows holds more.** The stamp does not say it. A leaf that opened again while increases were landing can
  show a fuller counter with the same stamp or an older one, and so can a silo whose clock is behind (#7081). The model
  always joins, so it loses nothing, but no configuration has such a pair. In production:
  - A copy says that it is a counter, so the new shard joins it whatever the stamps are. Pinned by
    `BPlusLeafGrainTests.The_fuller_of_two_copies_counts_whatever_their_stamps`.
  - Two snapshots of one leaf that would have to be merged are not, if a counter differs in them. The store keeps the one it
    has (`LeafSnapshotStorageGrain.MergeMonotone`). Pinned by
    `LeafSnapshotStorageGrainTests.SaveAsync_declines_a_regressing_capture_in_which_a_counter_differs`.
  - A copy that says nothing, as one of v10.6.0, is still decided by its stamp where the leaf does not know the counter.
  - Of two ordinary values with one stamp the larger bytes win, on every silo.
  Production symbols: `LwwValue.Merge`, `BPlusLeafGrain.StoreEntry`, `LeafSnapshotStorageGrain.MergeMonotone`.
- **Copies to another tree.** An online resize copies a tree into a new one and passes writes on to it. These copies name
  their base too (#7138). A copy that was joined there without it got a new time, and a delete that was on its way had no
  effect on it, as in #7053. The model does not have this copy as a step of its own: there is one source and no way back, and
  every delete arrives as a deleted row. A bulk load's rows name nothing, since they replace what is there. Undoing a resize
  copies no rows. Pinned by `CounterDeletedDuringOnlineResizeIntegrationTests.A_counter_deleted_during_an_online_resize_stays_deleted`
  and `BPlusLeafGrainTests.A_row_that_a_resize_copies_is_removed_by_a_delete_that_was_on_its_way`.
  Production symbols: `ShardRootGrain.MirrorRowsAsync`, `TreeSnapshotGrain.MergeCopiedRowsAsync`.
- **The clean-up of deleted rows.** Production removes a deleted row after
  `LatticeOptions.TombstoneGracePeriod`. The model lets that happen only while no copy is under way and
  no range delete on its way, and takes every clock to be past the delete then. So a shard move or a
  range delete that takes longer than the grace period is not in it. Nor is a leaf that opens after a
  clean-up and goes on: it learns the stamp again if it reads the clean-up's record, and if a snapshot
  claims that record, it claims everything older of the key as well, because both are in one partition, and a later
  snapshot never claims less of a partition than an earlier one. The model has one key, and the leaf keeps one stamp for
  all of its keys. That stamp can be another key's, so a change names it only if it is newer.
  Production symbols: `BPlusLeafGrain.CompactTombstonesAsync`, `BPlusLeafGrain.ApplyTombstoneReap`,
  `SnapshotProjectionFolder.ApplyTombstoneReap`, `LatticeOptions.TombstoneGracePeriod`.
- **A range delete on its way.** It takes its stamp first and reaches a shard later. An increase that is
  made there in between has a newer stamp, and the delete then leaves the older amounts as well (#7033).
  The router deletes such a counter with a call of its own, which [`CounterRangeDelete`](RefinementCounterRangeDelete.md) has.
  The model lets no increase happen on a shard while a range delete is on its way to it. A copy can land
  there: a joined row is only as new as its parts.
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
  shows it, and an opening applies the delete by stamp and removes it (#7057). One way there is a
  range delete that finds nothing at all on the old shard's leaf: it returns before it moves that
  leaf's clock (`BPlusLeafGrain.DeleteRangeCoreAsync`), and an increase after it can be stamped
  below it. In the model the clock moves all the same; `BaseDeleteOfNothingMovesNoClock` shows what
  follows without. `ShardOwnershipRangeDelete` has such a write for a plain value that is not copied.
  Production symbols: `BPlusLeafGrain.AboveDeletes`, `BPlusLeafGrain.DeleteRangeCoreAsync`.
- **The exception of #7052.** Another shard's range delete leaves alone what this shard has
  logged. In production there is an exception for a counter that was copied here and not changed since
  (`BPlusLeafGrain.IsOutOfReach`), for copies that do not name their base, until the map gives the slot to this shard. The model has no such copies
  and no exception, and `OthersDeleteReachesACopy` shows what it would cost: without the exception #7052 returns
  for silent copies, and with it for all copies an increase is lost (#7054).
  Production symbols: `BPlusLeafGrain.IsOutOfReach`, `BPlusLeafGrain.HoldsUntoldCopy`.
- **What a leaf knows of the kind.** In the model a copy always says that the key holds a counter. One
  from v10.6.0 does not. For it the row has to know, and otherwise the newer stamp wins.
  Production symbols: `BPlusLeafGrain.WasDeletedSince`, `SnapshotProjectionFolder`.
- **Three shards.** The rig that found #7077 had moved the key from one shard to a second and on to
  a third, and the third read the second's joined record. Here the counter goes there, back and
  there again between two shards, which meets the same rule. A leaf cannot tell the shard a counter
  was copied from from any other, so while the slot is on its way here a range delete that a third shard logged also removes a copied
  counter that has not been changed here since (`BPlusLeafGrain.IsOutOfReach`). The model has no
  third shard.
  Production symbols: `BPlusLeafGrain.IsOutOfReach`.
- **Increases that overlap.** One configuration (`Overlap`) lets other steps run while an increase
  is being logged, with three calls and two copy passes. In all others an increase ends before the
  next step of another call begins, so range deletes, snapshots and a pass that was given up are
  not checked beside such an increase.
  No production symbol: the gap bounds the checked instance.
- **Copies that change places in the log.** The model decides what to do with a copy and logs it
  in one step. In production two copies can be decided in one order and logged in the other. Each names
  its base, so an opening ends with the same. Found by reading.
  No production symbol: the gap bounds the checked instance.
- **A batch that commits late.** An atomic batch prepared on the old shard before the freeze may
  commit there after the map has changed, and its row then goes along with the last pass. The
  model has no batch. That an increase of the new shard survives beside such copies is covered by
  a test, `BPlusLeafGrainTests.An_increase_stamped_below_two_copies_under_way_counts`.
  No production symbol: the gap bounds the checked instance.
- **A batch.** In a tree that declares no kind of value a batch stores a plain value, also over a
  counter: the leaf takes the kind of its change from the tree (`BPlusLeafGrain.ResolveMergeMode`). The
  model has no such value. `WalDeleteOrder` has batches, for one shard.
  Production symbols: `BPlusLeafGrain.ResolveMergeMode`.
- **A leaf that divides.** One leaf divides, once, while no change and no copy is under way on it. In the
  configurations with one move it is a leaf of the shard the key goes to. They have no range delete and no
  old snapshot. What the new leaf reads beside a late increase is
  [`DivisionTransfer`](../bplustree/DivisionTransferRefinement.md)'s subject.
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`.
- **Older builds.** The model assumes that every silo knows the rules. A copy, a record or a snapshot of an
  older build does not name the base, and then the rules of the other module hold, see
  [Two modules for one counter](#two-modules-for-one-counter). An older change loses to a newer row
  (`BPlusLeafGrain.WasDeletedSince`). Pinned by
  `BPlusLeafGrainTests.Newer_copy_is_joined_on_a_leaf_that_an_older_build_divided`.
  Production symbols: `BPlusLeafGrain.WasDeletedSince`, `BPlusLeafGrain.IsOlderThanCopyUnder`,
  `BPlusLeafGrain.NoteWhatWasPassedOver`, `LeafSnapshotBlob.CopiesUnderRows`.
- **How the base is kept.** In the model it is part of the leaf. In production three things have to carry it, each held by a
  test: a snapshot (`BPlusLeafGrainTests.A_counter_that_was_deleted_elsewhere_comes_back_with_only_what_was_added_since`,
  "opens from a snapshot"), a division (`BPlusLeafGrainTests.Notes_of_a_division_count_against_the_slice` and
  `BPlusLeafGrainTests.Another_shards_range_delete_removes_only_a_copy_that_does_not_say_what_was_deleted`, "divided") and a
  rebuild from the log (the first of these, "opens from the log").
  Production symbols: `BPlusLeafGrain.CaptureDeletesUnderRows`, `BPlusLeafGrain.HandOverAsync`,
  `BPlusLeafGrain.DropWhatWasDeletedUnder`.
