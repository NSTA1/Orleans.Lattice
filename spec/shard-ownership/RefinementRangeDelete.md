# Refinement note: a range delete across slot migrations

This note maps [`ShardOwnershipRangeDelete.tla`](ShardOwnershipRangeDelete.tla) to
Orleans.Lattice as it exists in code. It is a documented mapping, not a refinement proof:
the gates check its names, detectors and coverage, and none checks its claims.

The model follows one key while its slot moves twice: by a split or a fold from shard 1 to
shard 2, and by a split from shard 2 to shard 3, which may begin before the first migration
has finished. Beside that run one range delete, client writes and deletes of the key, and
tombstone compaction. A range delete is unlike every other call here. No shard refuses it,
so a map that is out of date is never corrected for it, and it writes on shards that do not
own the key. Nor does a scan ask who owns a key: it merges the rows of every shard in the map
by stamp, and in a fold that includes the survivor. Thirteen faults came from that, all fixed.
Each is a mutation that fails, and so is one repair that must not be built:

- `MapNotCheckedAfterTheWalk` (#6962): a slot moved during the walk, and the delete was
  acknowledged with the key alive on the new owner.
- `FrozenSlotNotAwaited` (#6963): the frozen source took the delete after its last copy,
  so the new owner still held the key when the map moved.
- `SurvivorKeepsItsTombstone` (#6976): in a fold the delete also tombstones the copy on
  the survivor, which then refused every import, so a key written again was lost.
- `CompactionBeforeTheFinish` (#6974): the new owner compacted a tombstone, and the
  finish sent the source's old row again.
- `RestartDropsTheCopies` (#6978): a survivor's leaf restarted before the map moved, and
  its replay skipped the rows it had been given.
- `AnotherShardsDeleteRemovesOwnRows` (#7052): the shards log to the same partitions, so a
  leaf reads another shard's record of the range delete too. It applied that to rows its own
  shard had logged. A write acknowledged after the delete was removed if its stamp was the
  lower one, because its silo's clock was behind. The same rule had caused #7032: a leaf of a
  split's new shard opened again, removed the copy it held, and refused every later copy, so
  a key written again was lost once the map moved. A leaf now removes with such a record only
  what it knows from another shard's records alone.
- `AnotherShardsDeleteIsIgnored` is the simpler rule that must not be built: a leaf that has
  an old value only from another shard's record would keep it.
- `DeleteNotMirrored`, `RangeDeleteNotMirrored`, `RepeatedWalkNotMirrored` and
  `GivenUpCopiesStayOpen` (#6981): a delete reached only the donor, during a fold or after
  one that was given up, and a scan still showed the survivor's copy.
- `PassedOnBatchCountsAsOwn` (#7065): a batch from another cluster has the same stamp on every
  shard. The new shard took a prepare that the source had passed on for its own write, and so
  refused the tombstone of a range delete. The key came back once the map moved.
- `BatchHidesTheTombstone` (#7071) and `NewerDeleteIsNotGivenBack` (#7069): the repair of #6976 looked
  only at the survivor's own tombstones and gave back only values. If a batch had put its value over
  the tombstone first, a newer acknowledged write was hidden from the map change until the fold's
  copy after it (`Finish`). And if the donor held a newer delete, a batch that committed late brought
  the key back, for good if it committed after that copy.
- `SecondSwapTakesTheSlotBack` and `SecondSwapCopiesAgain` (#7067): a coordinator that stopped after the
  map change and before it noted that started its swap over. If the new owner had handed the slot on by
  then, the map gave it back, and what the next owner had acknowledged was gone. And the copy brought a
  range delete's tombstone, which replaced a newer write whose silo's clock was behind. Such a swap now
  only notes the change. `SecondSwapGivesBack` and `SecondSwapOverwrites` are other things it must not do.
- `LiveRowPassedOn` is the variant of #6963's fix that must not be built: the receiver
  passes on tombstones and never a live row.
- `TombstonePassedOnOverAnOwnRow` and `LateTombstoneReplacesARowGivenAway` (#7067) came with #6963's
  fix. Two splits of one slot overlap, and a range delete reaches only the first source. The key is
  written again on the shard between, by a silo whose clock is behind, and handed on. The finish of the
  first split then brought the delete's tombstone, and it won on the third shard, where the write is a
  copy. The shard between now keeps its own row and passes on only a tombstone it has taken.
- `EndTakesAStampEverywhere` (#7066): an online resize had switched the tree while a batch was open, so
  the batch's end came without the stamps of its prepares. During a split both shards then stored its
  value with stamps of their own. The new shard took the value for its own write and refused the
  tombstone of a range delete, and the key came back once the map moved. The slot's owner now stores
  the value first and answers with its stamp, and the others get the value with that stamp, as a copy.
  The variant `EndOnly` has such a batch.
- `OwnRowRefusesTheEnd` and `EndIsKnownFromAnotherShard` are two ways to get that repair wrong. A shard that
  keeps an older row of its own passes the value on all the same, so the next owner shows it. And a value that
  a leaf knows only from another shard's record is removed again with that shard's records.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `fold` | The first migration is a fold | `TreeShardConsolidationGrain` rather than `TreeShardSplitGrain` moves the slot, so shard 2 is in the map from the start. |
| `phase` | Each migration's step | `TreeShardSplitState.Phase` and `TreeShardConsolidationState.Phase`. `"copied"`, `"reclaimed"` and `"repaired"` are points inside their swap step. |
| `veil` | The survivor holds the slot sealed since a fold was given up | The survivor's `ShardRootState.MovedAwaySlots` and its leaves' seals. |
| `owner` | The shard the map gives the slot to | The tree's `ShardMap` in the registry. |
| `row` | Each shard's row of the key; `copy` marks one a migration brought | The leaf's `LwwValue`, and its `IsMigrated` flag. |
| `said` | The newest record of the key each shard has logged, the range delete left out | The `Set` and `Delete` records of the key in the log partition, by their `LatticeMutation.ShardIndex`. |
| `foreign` | The shards whose leaf knows its row from another shard's records alone | The keys that `BPlusLeafGrain.NoteWhoseRecord` and `BPlusLeafGrain.NoteWhoseRow` keep, and `LeafSnapshotBlob.RowsOfOtherShards` in a snapshot. |
| `logged` | The shards that have logged the range delete | The `DeleteRange` records in the log partition. |
| `batch` | One atomic batch from another cluster: its step, its stamp, and which shards have its prepare | The leaf's pending mutations of the batch; `"copy"` is a prepare for which `BPlusLeafGrain.IsReplicatedPreparePassedOn` holds, stored with `IsMigrated`. |
| `batch.open`, `batch.at` in `EndOnly` | Which shard gets the value of a batch's end next, and the stamp that the first one took | The saga's deliveries (`AtomicWriteGrain.SendMovedValuesAsync`), and the stamps in the owner's `TxTerminalAnswer`. |
| `last` | The newest stamp issued | The hybrid logical clocks, taken as one counter but for one late write (see the gaps). |
| `latest` | The newest client write, and whether it came before, during or after the delete | A modelling device: what an observer of the acknowledged calls knows. |
| `del`, `stamp`, `view`, `walk` | The range delete: its state, its one stamp, the map it walks by, and the shards left in this pass | The loop in `LatticeGrain` over `routing`, `stamp` and `shards`. |
| `began` | The migrations' state when the delete began, if none was running then | A modelling device, for `CountedOnce`. |
| `sealedBy` | The shards that found the key in a slot their own migration has frozen | `RangeDeleteResult.SealedSlots`, gathered as `FrozenSlotReport`. |
| `pass`, `apart`, `carried`, `total` | The count: this pass, the rows reported apart, those of the pass before, and the sum | `passDeleted`, `LatticeGrain.FrozenDeletes`, `carried` and `total` in the same loop. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Begin(m)` | The source starts sending the slot to its new owner | `ShardRootGrain.BeginSplitAsync`. The second migration is a split of the shard that owns the slot by then. | Yes: `RangeDeleteDuringMigrationIntegrationTests.A_tombstone_carried_across_late_follows_a_slot_its_new_owner_has_handed_on`. |
| `Copy(m)` | A background drain or a forwarded write copies the row, and the source keeps it | `TreeShardConsolidationGrain.DrainAsync` and `TreeShardSplitGrain.ForwardMovedSlotEntriesAsync`, over `BPlusLeafGrain.MergeIntoStateAsync`. | Yes: `FoldRangeDeleteRewriteIntegrationTests.A_key_written_again_after_a_range_delete_inside_a_fold_survives_the_fold`. |
| `GiveUp` | A fold backs out before its freeze, and seals the slot on the survivor, which keeps its copies | `TreeShardConsolidationGrain.SealLeftoversOnSurvivorAsync`, before the donor's record of the fold is cleared. | Yes: `CancelledFoldLeftoverIntegrationTests.A_key_deleted_after_a_fold_was_cancelled_stays_deleted` and `CancelledFoldLeftoverIntegrationTests.A_key_deleted_after_a_fold_backed_out_of_its_start_stays_deleted`. |
| `Freeze(m)` | The source refuses the slot to every call by key | `ShardRootGrain.SealMovedSlotsAndEnterRejectAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_freezes_the_donor_before_the_routing_map_flips`. |
| `LastCopy(m)` | The row is copied once more behind the freeze | The final drain of `TreeShardConsolidationGrain.SwapAsync` and `TreeShardSplitGrain.SwapAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_drains_after_the_freeze_so_the_survivor_copy_is_authoritative` and `TreeShardSplitGrainTests.Swap_runs_final_drain_after_reject_and_before_shard_map_flip`. |
| `Reclaim` | The survivor may serve the slot again. A live row it held behind the seal, whose key the donor no longer has, is deleted first | `TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync` and `ShardRootGrain.ReclaimSlotsAsync`. | Yes: `CancelledFoldLeftoverIntegrationTests.A_deleted_and_compacted_key_does_not_return_when_the_same_shards_are_folded_again` and `TreeShardConsolidationGrainTests.Swap_tombstones_a_sealed_survivor_row_the_donor_no_longer_holds_before_reclaiming`. |
| `Repair` | A fold gives the survivor back what was written after the range delete tombstoned its copy, also where a batch's commit has replaced that tombstone since (#7071), and what was deleted after it by key (#7069), and nothing once the map has moved | `TreeShardConsolidationGrain.RestoreRowsWrittenAfterARangeDeleteAsync`, `TreeShardConsolidationGrain.HasMapChangedAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_gives_the_survivor_back_only_rows_newer_than_its_own_tombstones`, `TreeShardConsolidationGrainTests.Swap_imports_again_only_rows_newer_than_a_copy_the_survivor_holds`, `TreeShardConsolidationGrainTests.Swap_gives_the_survivor_back_a_delete_newer_than_its_own_tombstone_or_copy`, `TreeShardConsolidationGrainTests.Swap_that_is_repeated_after_the_map_change_gives_nothing_back`, `FoldRangeDeleteRewriteIntegrationTests.A_key_deleted_after_a_batch_was_prepared_stays_deleted_when_the_batch_commits_late`, `FoldRangeDeleteRewriteIntegrationTests.A_batch_prepared_after_a_delete_keeps_its_value_when_it_commits_late`, `FoldRangeDeleteRewriteIntegrationTests.A_key_written_again_after_a_range_delete_survives_a_batch_that_commits_behind_the_last_copy` and `FoldRangeDeleteRewriteIntegrationTests.A_key_written_again_after_a_range_delete_inside_a_fold_survives_the_fold`. |
| `SwapAgain(m)` | The coordinator stops after the map change, and its swap starts over: it sees the change and only notes it | `TreeShardConsolidationGrain.SwapAsync` with `TreeShardConsolidationGrain.HasMapChangedAsync`, and `TreeShardSplitGrain.SwapAsync` with `TreeShardSplitGrain.HasMapChangedAsync`. | Yes: `RepeatedSwapIntegrationTests.Repeated_swap_leaves_the_slots_and_the_rows_where_they_are_by_now` and `TreeShardConsolidationGrainTests.Swap_that_is_repeated_after_the_map_change_gives_nothing_back`. |
| `Move(m)` | The map gives the slot to the new owner | `LatticeRegistryGrain.ReassignSlotsAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_reclaims_on_the_survivor_after_the_final_drain_and_before_the_flip`. |
| `Finish(m, whole)` | The source sends every row again; a receiver that has given the slot away passes a tombstone on if it has taken it; a fold's donor is cleared. Not `whole`: the tombstone does not get to the next shard, and the source sends every row again | `TreeShardConsolidationGrain.FinaliseAsync` and `TreeShardSplitGrain.FinaliseAsync` under `LatticeFinaliseDrainContext`, `ShardRootGrain.ForwardLateTombstonesAsync`, and `BPlusLeafGrain.MergeIntoStateAsync`. | Yes: `RangeDeleteDuringMigrationIntegrationTests.A_tombstone_carried_across_late_follows_a_slot_its_new_owner_has_handed_on`, `RangeDeleteDuringMigrationIntegrationTests.A_tombstone_carried_across_late_leaves_a_key_alone_that_its_new_owner_wrote_and_handed_on` and `BPlusLeafGrainTests.MergeMany_in_a_finalise_drain_leaves_the_shards_own_row_in_a_sealed_slot`. |
| `SurvivorRestarts` | A survivor's leaf restarts and keeps the copies once the fold has noted itself | `TreeShardConsolidationGrain.NoteFoldAsync`, read by `BPlusLeafGrain.ShouldApplyDuringReplay` through `ShardMap.IsFoldingInto`. | Yes: `MigrationTargetReactivationIntegrationTests.Acknowledged_keys_survive_a_reactivation_of_their_new_owner_before_the_flip`. |
| `ReadsOldRecords(s)` | A leaf that serves the slot and has no record of its own reads what the other shards logged for the key, the range delete included | `BPlusLeafGrain.ShouldApplyDuringReplay` lets the record through, and `BPlusLeafGrain.NoteWhoseRecord` keeps in mind that the row is not the shard's own. | Yes: `BPlusLeafGrainTests.What_the_old_shard_deleted_stays_deleted_when_the_leaf_reads_its_records`. |
| `ReadsTheDelete(s)` | A leaf, opening or running, reads another shard's record of the range delete. It removes only a row it knows from other shards alone, and what it leaves is still a copy if that was one | `BPlusLeafGrain.ApplyDeleteRange` with `BPlusLeafGrain.IsOutOfReach`, for a record whose `LatticeMutation.ShardIndex` names another shard. **Over-approximation:** the model reads the record whenever that shard has been walked, also if the delete logged nothing for this key. | Yes: `RangeDeleteOfAnotherShardIntegrationTests.A_write_acknowledged_after_a_range_delete_stays`, `BPlusLeafGrainTests.What_this_shard_acknowledged_stays_under_a_range_delete_that_another_shard_logged`, `BPlusLeafGrainTests.A_copy_that_is_read_after_another_shards_delete_is_there` and `SplitRangeDeleteRewriteIntegrationTests.A_key_written_again_after_a_range_delete_inside_a_split_survives_an_opening_of_the_new_leaf`. |
| `Write(v, sent, at)` | A client writes or deletes the key at its owner, and the row goes to the new shard as well while a migration copies. The stamp is the next one, or just below the range delete's if the leaf has seen nothing as new | `ShardRootGrain.SetAsync` and `ShardRootGrain.DeleteAsync`, refused for a frozen slot by `ShardRootGrain.ThrowIfRejectedForKey`, and mirrored by `ShardRootGrain.ForwardLocalWriteToShadowIfNeededAsync` and `ShardRootGrain.ForwardLocalDeleteToShadowIfNeededAsync`. | Yes: `CancelledFoldLeftoverIntegrationTests.A_key_deleted_while_a_fold_is_running_stays_deleted`, `ShardRootGrainSplitShadowForwardTests.DeleteAsync_outside_prepared_context_forwards_the_tombstone_with_its_own_stamp_and_origin` and `RangeDeleteStaleMapIntegrationTests.A_later_pass_keeps_a_write_made_after_the_delete_took_effect`. |
| `Prepare(v)` | A batch of another cluster, with a value or a delete, is prepared at the owner with the source's stamp, and passed on to the new shard while a migration copies | `BPlusLeafGrain.MintPreparedStamp` with `BPlusLeafGrain.IsReplicatedPreparePassedOn`. | Yes: `BPlusLeafGrainTests.What_the_old_shard_deletes_or_writes_after_a_batch_it_passed_on_counts_here` and `BPlusLeafGrainTests.What_was_routed_to_this_shard_stays_under_the_old_shards_delete`. |
| `Settle(s)` | The batch commits, and each shard with the prepare stores the value at that stamp unless its row is newer | `BPlusLeafGrain.ApplyTxTerminalAsync`. | Yes: `BPlusLeafGrainTests.A_batch_that_was_passed_on_and_the_old_shards_rows_are_ordered_by_their_stamps`. |
| `Compact` | A tombstone past its grace period is removed, on a shard that is not receiving | `TombstoneCompactionGrain`, held off by `MigrationCompactionHold.TakeAsync`. | Yes: `RangeDeleteDuringMigrationIntegrationTests.A_live_row_carried_across_again_never_returns_to_an_owner_that_deleted_and_compacted_it` and `TombstoneCompactionGrainTests.A_shard_that_receives_a_migration_is_skipped_until_its_source_migrates_elsewhere_or_not_at_all`. |
| `DeleteStarts` | The delete takes its one stamp above every row in its range | `LatticeGrain.IssueRangeDeleteStampAsync`. The map may be out of date by the first walk, because the slot can move in between. | Yes: `RangeDeleteStaleMapIntegrationTests.A_stale_router_deletes_an_older_row_dated_ahead_on_the_shard_it_did_not_know`. |
| `Walk(s, sent)` | One shard deletes what it holds, and reports a frozen slot apart. A fold's donor then sends its tombstones to the survivor, and the walk is repeated if that fails | `BPlusLeafGrain.DeleteRangeCoreAsync`, and `ShardRootGrain.MirrorRangeDeleteToFoldSurvivorAsync`. | Yes: `CancelledFoldLeftoverIntegrationTests.A_range_delete_that_walks_the_survivor_before_the_fold_copies_a_key_hides_it_from_scans`, `RangeDeleteStaleMapIntegrationTests.A_delete_through_a_router_that_missed_a_split_reaches_the_moved_keys` and `RangeDeleteDuringMigrationIntegrationTests.A_delete_after_a_split_counts_only_the_keys_that_were_live`. |
| `PassEnds` | The delete reads the map again, waits for a frozen slot to move, and walks the new owner or ends | `LatticeGrain.ConfirmRoutingAsync`, `LatticeGrain.AwaitFrozenSlotsMovedAsync` and `LatticeGrain.ChangedSlotOwners`. | Yes: `LatticeGrainTests.DeleteRangeAsync_waits_for_a_frozen_slot_to_move_and_then_walks_its_new_owner`, `LatticeGrainTests.DeleteRangeAsync_walks_the_owners_of_moved_slots_under_a_new_intent_and_the_same_stamp` and `RangeDeleteDuringMigrationIntegrationTests.A_delete_between_a_splits_last_drain_and_the_flip_leaves_no_key_alive_once_acknowledged`. |
| `DeleteFails` | The slots kept moving, and the delete fails | `LatticeGrain.ThrowIfRangeDeleteCannotSettle`. | Yes: `LatticeGrainTests.DeleteRangeAsync_fails_when_the_map_never_settles` and `LatticeGrainTests.DeleteRangeAsync_fails_when_a_frozen_slot_never_moves`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock | Not applicable: a modelling device with no production step. | Not applicable |
| `EndComes` | A batch is decided whose prepares have no stamp in this copy of the tree. Its end takes the value to the slot's owner | `AtomicWriteGrain.BroadcastTerminalsAsync`, where `AtomicWriteGrain.CarriedOriginalStamps` has none. | Yes: `AtomicWriteGrainTests.A_value_without_a_stamp_goes_to_its_owner_first`. |
| `EndStored(s, at)` | The owner stores the value with a stamp of its own and answers with it | `BPlusLeafGrain.ApplyTxTerminalAsync` and `ShardRootGrain.AppendTxTerminalAsync`. | Yes: `ShardRootGrainTxTerminalStampTests.A_shard_answers_with_the_stamp_it_stored_a_value_at`. |
| `EndPassedOn(s)` | The shard that the slot goes to gets the value with that stamp, as a copy. The stamps decide, also over a row it wrote itself, and it logs a value that it knows only from another shard's record | `AtomicWriteGrain.SendMovedValuesAsync`, with `LatticeOriginalPrepareStampContext`, and `BPlusLeafGrain.ApplyTxTerminalAsync`. | Yes: `AtomicWriteGrainTests.A_value_without_a_stamp_reaches_the_new_shard_with_its_owners_stamp` and `BPlusLeafGrainTests.Value_of_a_batchs_end_with_a_stamp_goes_by_that_stamp_alone`. |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `NoOldValue` | An older value of a key never comes back. | Yes: `RangeDeleteDuringMigrationIntegrationTests.A_live_row_carried_across_again_never_returns_to_an_owner_that_deleted_and_compacted_it` and `RangeDeleteDuringMigrationIntegrationTests.A_live_row_carried_across_again_never_returns_to_a_survivor_that_deleted_and_compacted_it`. |
| `ScanShowsNoOldValue` | A scan never shows an older value of a key, nor one that was deleted, but for a batch's during a fold (#7069). | Yes: `CancelledFoldLeftoverIntegrationTests.A_key_deleted_while_a_fold_is_running_stays_deleted` and `CancelledFoldLeftoverIntegrationTests.A_key_deleted_after_a_fold_was_cancelled_stays_deleted`. |
| `SlotStaysMoved` | A slot that has moved never goes back to a shard that has given it away. | Yes: `RepeatedSwapIntegrationTests.Repeated_swap_leaves_the_slots_and_the_rows_where_they_are_by_now`. |
| `WriteKept` | An acknowledged write is there, unless the range delete may have come after it. | Yes: `RepeatedSwapIntegrationTests.Repeated_swap_leaves_the_slots_and_the_rows_where_they_are_by_now`, `FoldRangeDeleteRewriteIntegrationTests.A_key_written_again_after_a_range_delete_inside_a_fold_survives_the_fold` and `MigrationTargetReactivationIntegrationTests.Acknowledged_keys_survive_a_reactivation_of_their_new_owner_before_the_flip`. |
| `DeletedKeyGone` | Once a range delete is acknowledged, a key written before it is gone for good, by key and from every scan, but for a scan during a fold (#7069). | Yes: `CancelledFoldLeftoverIntegrationTests.A_range_delete_that_walks_the_survivor_before_the_fold_copies_a_key_hides_it_from_scans`, `RangeDeleteDuringMigrationIntegrationTests.A_delete_between_a_splits_last_drain_and_the_flip_leaves_no_key_alive_once_acknowledged` and `RangeDeleteDuringMigrationIntegrationTests.A_delete_that_walks_a_folds_survivor_before_its_last_drain_and_the_donor_after_it_leaves_no_key_alive`. |
| `CountedOnce` | A key that nobody else touched is counted once, wherever the delete found it. The count may be wrong for a key whose slot moves meanwhile (#6984). | Yes: `RangeDeleteStaleMapIntegrationTests.A_stale_router_reports_the_same_count_as_one_with_a_current_map` and `RangeDeleteDuringMigrationIntegrationTests.A_delete_after_a_split_counts_only_the_keys_that_were_live`. |
| `DeleteSettles` | A range delete ends, however the slot moves. | Yes: `LatticeGrainTests.DeleteRangeAsync_waits_for_a_frozen_slot_to_move_and_then_walks_its_new_owner`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A coordinator on an earlier build starts its swap over as before.** Until every silo is upgraded, a split
  or fold that stops at that point can still take a slot back that has moved on (#7067). The model has only the new rule.
  Production symbols: `TreeShardSplitGrain.SwapAsync`, `TreeShardConsolidationGrain.SwapAsync`.
- **Clocks agree, but for one write.** Stamps come from one counter. The range delete probes
  the clock of every shard it covers before it takes its stamp
  (`LatticeGrain.IssueRangeDeleteStampAsync`), so it is always above what was written before
  it. The other way round, one write may come after the delete and get the stamp just below
  it, which stands for a silo whose clock is behind. More such writes are not modelled. A
  leaf that has the range delete itself, or a newer row, stamps above it. Not modelled is the
  narrow case that `consistency.md` documents, in which a leaf inside a fold has not seen
  the delete and a record of its own shard's range delete follows.
  Production symbols: `LatticeGrain.IssueRangeDeleteStampAsync`.
- **Compaction on a shard that gives the slot away.** The model keeps compaction off the
  source of a running migration as well. Production holds only the receiver
  (`MigrationCompactionHold`). A tombstone that ages out on the source during the
  migration is covered for a fold back onto a split's source by the `ShardOwnershipFold`
  module, and is otherwise bounded by `LatticeOptions.TombstoneGracePeriod`.
  Production symbols: `MigrationCompactionHold`, `LatticeOptions.TombstoneGracePeriod`.
- **The survivor never held the slot.** A fold back onto the shard an earlier split took
  the slot from finds its old rows sealed there. `ShardOwnershipFold` models that.
  No production symbol: the other module's note maps it.
- **The old shard's leaf opens again.** The module lets only a leaf that serves the slot open. A leaf
  of the shard that has given the slot away skips its own records of the key when it opens
  (`BPlusLeafGrain.ShouldApplyDuringReplay`), and then holds nothing of it. Nobody reads the key
  there any more. A run with such openings was made once, in CI: the base configuration was clean
  (7,361,843 states), and the one with batches reached the time limit and proves nothing.
  Production symbols: `BPlusLeafGrain.ShouldApplyDuringReplay`.
- **A copied counter.** One row that the shard has logged itself is still removed by another
  shard's range delete: a counter that was copied here by a silo of v10.6.0 and not changed here since
  (`BPlusLeafGrain.IsOutOfReach`). The key here is a plain value; `ShardOwnershipCounter`
  models the counter.
  Production symbols: `BPlusLeafGrain.IsOutOfReach`.
- **A snapshot of older builds.** A snapshot names the rows that the leaf knows from other
  shards alone (`LeafSnapshotBlob.RowsOfOtherShards`). One written by v10.6.0 or earlier does
  not, and all its rows count as the shard's own, so a value that only another shard's range
  delete removes can stay. The model's leaf never forgets.
  Production symbols: `LeafSnapshotBlob.RowsOfOtherShards`.
- **Atomic writes.** The model has one batch, from another cluster, which keeps its stamp on every
  shard. In `EndOnly` it has no prepare and no stamp here, and its value comes with its end; there both
  migrations are splits, and the batch only sets values. If a shard still runs v10.6.0, every shard
  stores such a value with a stamp of its own, as before (#7066). Not modelled is the tombstone that a committed atomic write
  leaves on the survivor of a fold, which is not repaired
  (`TreeShardConsolidationGrain.ForgetRowsOfACommittedSagaAsync`). #7052 was found with a
  batch whose prepares had stamps below a range delete that only another shard had logged. The rule
  for prepares is the same as for rows (`BPlusLeafGrain.WasSettledBefore`), and only tests cover it.
  Production symbols: `TreeShardConsolidationGrain.ForgetRowsOfACommittedSagaAsync`,
  `BPlusLeafGrain.WasSettledBefore`, `BPlusLeafGrain.MintPreparedStamp`.
- **When a batch commits.** It is decided while the shard it was prepared on, or the one that has
  taken over its prepare, serves the slot. A batch that began before the migration and is still open
  at the freeze does not commit here. And compaction waits for open prepares; in production the
  grace period of a tombstone, 24 hours unless configured, is far longer than a batch is open
  (`LatticeOptions.TombstoneGracePeriod`).
  Production symbols: `LatticeOptions.TombstoneGracePeriod`.

- **What a scan shows during a fold.** A scan reads both shards. The survivor can show the value of a
  batch although the donor holds a newer delete: it has refused that one over its own tombstone, or
  the fold has passed on the open prepare and not yet copied the delete. It can also still show a key
  that a batch has deleted on the donor and not yet there. All of it ends with the repair at the
  latest. The model found it, a known issue (#7069), and leaves scans out at such moments
  (`UnderABatch`).
  Production symbols: `ShardRootGrain.ForwardLocalDeleteToShadowIfNeededAsync`.
- **One leaf per shard, one page per walk.** A walk of a shard is one step. In production
  it takes one call for each page of leaves, and rows can move between leaves meanwhile.
  The B+ tree modules cover how rows move under it. One known limit follows: rows that a
  division moves off the donor's last leaf while the range delete is being logged there are
  deleted but not mirrored (`ShardRootGrain.MirrorRangeDeleteToFoldSurvivorAsync`), so a
  scan can show them until the fold's final drain. `RefinementFold.md` states it too.
  Production symbols: `ShardRootGrain.MirrorRangeDeleteToFoldSurvivorAsync`.
- **The count beside a migration.** #6984, not fixed; the deletes themselves are right.
  A range delete that walks both shards of a fold cannot tell the survivor's copy of a key
  from a row of its own (`BPlusLeafGrain.DeleteRangeCoreAsync`), so it can count the key on
  each. Beside a split whose map has already moved, the old owner reports the key apart and
  `LatticeGrain.FrozenDeletes` drops the report, because that shard no longer owns the slot.
  If the split's final drain brings the tombstone to the new owner first, the key is counted
  on neither. And if a slot moves twice under one delete, `LatticeGrain.DeleteRangeAsyncCore`
  adds the first owner's report in the second pass and the last owner's row in the third. A
  survivor still sealed from a fold that was given up deletes its copy and reports nothing.
  `CountedOnce` therefore claims the exact count only if no migration touched the slot while
  the delete ran, or only a split that has not finished; that case is what
  `LatticeGrain.FrozenDeletes` is for.
  Production symbols: `BPlusLeafGrain.DeleteRangeCoreAsync`, `LatticeGrain.FrozenDeletes`,
  `LatticeGrain.DeleteRangeAsyncCore`.
- **A scan beside a call that has not returned.** A delete writes on the donor and then on
  the survivor. A scan between the two still shows the survivor's copy, and if an earlier
  mirrored write failed, that copy can be older than the last value. The model makes a delete
  by key one step, and `ScanShowsNoOldValue` leaves out the time in which a range delete runs.
  `DeletedKeyGone` checks scans from the moment it returns.
  Production symbols: `ShardRootGrain.ForwardLocalDeleteToShadowIfNeededAsync`.
- **A fold given up by an older build.** v10.6.0 and earlier left no seal
  (`TreeShardConsolidationGrain.SealLeftoversOnSurvivorAsync`), so copies that such a fold
  left are still open. `online-reshard.md` tells operators.
  Production symbols: `TreeShardConsolidationGrain.SealLeftoversOnSurvivorAsync`.
- **Older builds.** Every rule here has a fallback for a silo that does not know it, and
  the model assumes that all silos do.
  No production symbol: the gap bounds the checked instance.
