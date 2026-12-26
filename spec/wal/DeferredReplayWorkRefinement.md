# Refinement note: a replay's deferred work to production

This note maps [`DeferredReplayWork.tla`](DeferredReplayWork.tla) to Orleans.Lattice as it
exists in code. It is a documented mapping, not a refinement proof: the gates check its
names, detectors and coverage, and none checks its claims.

A tree's log has several partitions, and a leaf's replay reads all of them. It cannot apply
an atomic write's commit or a range delete until every partition is read, because the rows
they act on may be in another one. It records each of them, and each undecided prepare, in
the leaf's row (the ledger), so that the checkpoint can pass them. A snapshot taken then
claims the checkpoint and lacks the effect, and the ledger's record is the only other copy.
Issue #6964 was two faults in who keeps that copy, #7004 two more, and #7005 lost the commit
itself. All are fixed, and each is a mutation that fails:

- `DrainStrikesClaimedRecord`: the record left the ledger as soon as its effect was in
  memory. Two ordinary restarts then lost an acknowledged atomic write or undid an
  acknowledged range delete.
- `CaptureClaimsUnstoredWork`: a snapshot claimed past a record that only this activation
  held. A crash before the next row write lost it. The first repair had left this open, and
  the model found it.
- `SecondAttemptSkipsAppliedRecords`: a replay was interrupted, and ran again in the same
  activation over the rows of an older snapshot. The leaf kept its note of what the first
  attempt had applied, so the second skipped those records and the next snapshot struck them.
  This model had not shown it, because it took the opening of a leaf for one step.
- `SecondAttemptOverlapsOld`: the second attempt started while the first still ran, and the
  first then saved its own read position over the second one's older rows.
- `CommitSkippedBeforePrepareIsRead`: a leaf that opened with a long backlog skipped the
  partition with its shard's commits before it had read its prepares (#7005). Once the registry
  had forgotten the saga, an acknowledged batch stayed invisible.

One leaf reads two partitions of two records each: a range delete and then a commit that may
arrive at any time in one, the commit's prepare and then a row the range delete covers in the
other. An effect is named after the record that caused it.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `up` | The leaf has a live activation. | A `BPlusLeafGrain` activation. |
| `rp` | Its read position per partition: the checkpoint it would persist, and the most a snapshot may claim. | `BPlusLeafGrain.GetCurrentCheckpointForPartition` and the coverage from `BPlusLeafGrain.BuildCheckpointCoverage`. |
| `rows` | The effects its rows hold. | The leaf's row cache. |
| `ledger` | The records in its row as this activation holds it. | `LeafNodeState.UnresolvedReplayWork` in memory. |
| `waiting` | The records of the ledger it has applied, kept until a snapshot holds them. | `BPlusLeafGrain._replayWorkAwaitingSnapshot`. |
| `held` | The records it knows its stored row to hold. | The complement of `BPlusLeafGrain._replayWorkNotInStoredRow` and `BPlusLeafGrain._replayWorkInRowWrite`. |
| `claimed` | The highest offset per partition a stored snapshot may claim. | `BPlusLeafGrain._offeredSnapshotCoverage` and `BPlusLeafGrain.DurableSnapshotCoverageForPartition`, read together by `BPlusLeafGrain.MayBeClaimedBySnapshot`. |
| `row` | The stored row: checkpoint and ledger. | The persisted `LeafNodeState`. |
| `snap` | The stored snapshot: its coverage, its rows, and the records it names as missing. | `LeafSnapshotBlob`, with `LeafSnapshotBlob.UnappliedReplayRecords` as the names. |
| `arrived`, `tail` | Whether the commit is in the log, and the oldest offset each partition still serves. | The log shards. |
| `forgotten` | The decision registry no longer knows the saga's outcome. | A decision older than `LatticeOptions.TxDecisionRetention`, read as `TxStatus.Indeterminate`. |
| `late` | A snapshot that was reported as not kept and may still land. | A write of `LeafSnapshotStorageGrain` whose outcome the leaf never learned. |
| `old` | A replay attempt its caller gave up on: whether it still runs, and the read position it holds beside a newer attempt. | `BPlusLeafGrain._openingAttempts`. |
| `sib` | A sibling born from a division that a capture made. | The new leaf of `BPlusLeafGrain.TrySplitForByteOverflowAsync`. |
| `repeated` | A record was restored although the snapshot held its effect. | A ghost, with no production counterpart. |
| `faults` | Environment faults spent. | A bound of the instance. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `CommitArrives` | The saga commits. Its record is durable before the leaf hears of it. | The terminal that `ShardRootGrain.AppendTxTerminalAsync` has logged. **Environment action.** | Yes: `BPlusLeafGrainTests.Saga_write_replayed_before_its_commit_arrives_survives_the_next_restart`. |
| `RegistryForgets` | The registry prunes the saga's outcome. No answer is not an abort. | `TxRegistryGrain` past `LatticeOptions.TxDecisionRetention`. **Environment action.** | Yes: `BPlusLeafGrainTests.Indeterminate_prepare_with_no_recorded_row_stays_resident`. |
| `Read(q)` | The replay reads the next record of a partition: a row lands, anything else is recorded, and the read position passes it. | `BPlusLeafGrain.ReplayPartitionAsync` through `BPlusLeafGrain.TryRecordUnresolvedReplayWork` and `BPlusLeafGrain.EnsureUnresolvedPrepareRecorded`. **Over-approximation:** production applies a terminal of the partition it reads last in place, which the model reaches as `Read` and then `Drain`. | Yes: `BPlusLeafGrainTests.Ledgered_cross_partition_delete_range_advances_the_ceiling_without_losing_the_delete` and `BPlusLeafGrainTests.Unresolved_replay_work_is_recorded_durably_and_reconstructs_the_saga_outcome`. |
| `SkipCommit` | An opening leaf skips the unread rest of its shard's commit partition: it has nothing of its own left to read in any partition, and holds no open prepare. | `BPlusLeafGrain.TryAdvanceCheckpointFromCutAsync` with `BPlusLeafGrain.CommitPartition` and `BPlusLeafGrain.ReplayOutOfScope`. | Yes: `OpeningCutPassesCommitIntegrationTests.A_committed_batch_survives_a_leaf_that_opens_with_a_long_backlog`, `OpeningCutPassesCommitIntegrationTests.A_batch_whose_prepares_the_row_already_holds_survives_a_leaf_that_opens_with_a_long_backlog` and `BPlusLeafGrainTests.Opening_leaf_holds_its_commit_partition_until_a_held_partition_is_read`. |
| `Drain(r)` | Every partition is read, and a deferred record is applied. It stays in the ledger if a stored snapshot may claim past it. | The replay's second pass, `BPlusLeafGrain.ResolveUnresolvedReplayWork` and `BPlusLeafGrain.KeepUntilSnapshotHoldsEffect`. | Yes: `BPlusLeafGrainTests.Committed_saga_write_survives_the_restart_after_a_replay_that_deferred_its_commit` and `BPlusLeafGrainTests.Range_delete_survives_the_restart_after_a_replay_that_deferred_it`. |
| `LiveCommit` | The commit reaches a leaf that holds the prepare undecided. | `BPlusLeafGrain.ApplyTxTerminalAsync`, which calls `BPlusLeafGrain.ResolveUnresolvedReplayWorkForTransaction`. | Yes: `BPlusLeafGrainTests.Saga_write_replayed_before_its_commit_arrives_survives_the_next_restart`. |
| `PersistRow` | A write of the leaf's row stores the checkpoint and the ledger together. | `BPlusLeafGrain.PersistAsync`, with `BPlusLeafGrain.BeginStoringReplayWork` and `BPlusLeafGrain.EndStoringReplayWork`, and before a capture `BPlusLeafGrain.StoreReplayWorkBeforeCaptureAsync`. | Yes: `BPlusLeafGrainTests.Orphaned_prepare_holds_an_idle_leafs_claim_back_only_until_its_row_is_written`. |
| `RowWriteFails` | A row write fails, and what it carried does not count as stored. | `BPlusLeafGrain.EndStoringReplayWork` without a confirmed write. **Environment action.** | Yes: `BPlusLeafGrainTests.Snapshot_does_not_claim_past_a_record_the_stored_row_does_not_hold`. |
| `Capture` | The leaf stores a snapshot. It never claims past an unapplied record that only this activation holds, names the other unapplied ones, and lets the applied ones go. | `BPlusLeafGrain.CaptureSnapshotCoreAsync` with `BPlusLeafGrain.HoldClaimBelowUnstoredReplayWork`, `BPlusLeafGrain.CollectUnappliedReplayRecords` and `BPlusLeafGrain.ReleaseReplayWorkHeldBySnapshot`. | Yes: `BPlusLeafGrainTests.Snapshot_does_not_claim_past_a_record_the_stored_row_does_not_hold` and `BPlusLeafGrainTests.Record_whose_effect_the_snapshot_holds_leaves_the_row_and_the_snapshot_names_nothing`. |
| `CaptureReplyLost` | The store keeps the snapshot and the leaf is told that it failed. | `BPlusLeafGrain.OfferSnapshotCoverage`, which remembers the claim before the call. **Environment action.** | Yes: `BPlusLeafGrainTests.Saga_write_survives_when_the_store_refuses_or_fails_capture`. |
| `CaptureNotKept` | The store does not keep the snapshot, or not yet, and the leaf cannot tell. Its claim stays noted. | `BPlusLeafGrain.OfferSnapshotCoverage` without `BPlusLeafGrain.ReleaseReplayWorkHeldBySnapshot`. **Environment action.** | Yes: `BPlusLeafGrainTests.Deferred_record_an_interrupted_replay_applied_survives_the_retry_that_reloads_the_snapshot`. |
| `LateSnapshotLands` | The write lands after all, before the next snapshot. | The same write in `LeafSnapshotStorageGrain`. **Environment action.** | Yes: `BPlusLeafGrainTests.Record_of_a_snapshot_whose_save_went_unanswered_stays_in_the_row`. |
| `Trim(q)` | The log is trimmed to what the stored checkpoint and the stored snapshot both cover. | The pin the leaf publishes; [`Refinement.md`](Refinement.md) maps it. | Yes: `BPlusLeafGrainTests.Projection_rebuild_keeps_the_records_the_stored_snapshot_lacks`. |
| `DivideAtCapture` | A capture divides an oversized leaf, unless a range delete is unapplied. | `BPlusLeafGrain.TrySplitForByteOverflowAsync` with `BPlusLeafGrain.HasUnappliedRangeDelete`. | Yes: `BPlusLeafGrainTests.Capture_does_not_divide_a_leaf_while_a_deferred_range_delete_is_unapplied`. |
| `Crash` | The activation ends and its memory is lost. | The end of the activation. **Environment action.** | Yes: `BPlusLeafGrainTests.Snapshot_does_not_claim_past_a_record_the_stored_row_does_not_hold`. |
| `Activate` | The leaf loads its snapshot, resumes past its coverage, and restores the records the snapshot lacks. | `BPlusLeafGrain.AdoptUnappliedReplayRecords` and `BPlusLeafGrain.RestoreUnresolvedReplayWork`. | Yes: `BPlusLeafGrainTests.Record_the_stored_snapshot_holds_is_not_applied_again`. |
| `GiveUp` | The caller of a slow replay stops waiting. The leaf is not open. | A cancelled wait on the attempt that `BPlusLeafGrain.RunReplayBarrierAsync` runs. **Environment action.** | Yes: `BPlusLeafGrainTests.Opening_a_caller_gave_up_on_does_not_open_the_leaf_over_the_rows_of_the_next`. |
| `OldAttemptEnds` | The replay it gave up on ends, and saves the read position it holds. | The end of `BPlusLeafGrain.ExecuteActivationReplayAsync`, for which the next attempt waits in `BPlusLeafGrain.AwaitEarlierOpeningAttemptsAsync`. | Yes: `BPlusLeafGrainTests.Opening_a_caller_gave_up_on_does_not_open_the_leaf_over_the_rows_of_the_next`. |
| `AttemptAgain` | The replay runs again in the same activation, once the attempt before it has ended. The rows and the read position are the stored snapshot's, every note about the rows that are gone is dropped, and what a snapshot may claim stays noted. **Over-approximation:** production does this only until the leaf is open. | `BPlusLeafGrain.TryRehydrateFromSnapshotAsync`, which drops the notes in `BPlusLeafGrain.ForgetWhatTheRowsHeld`, and `BPlusLeafGrain.RestoreUnresolvedReplayWork`, which keeps a record that `BPlusLeafGrain.MayBeClaimedBySnapshot` covers. | Yes: `BPlusLeafGrainTests.Deferred_record_an_interrupted_replay_applied_survives_the_retry_that_reloads_the_snapshot`, `BPlusLeafGrainTests.Committed_batches_survive_an_opening_that_is_cut_and_tried_again` and `BPlusLeafGrainTests.Record_of_a_snapshot_whose_save_went_unanswered_stays_in_the_row`. |
| `RebuildOverlapped` | An operator rebuilds the projection while a drive runs. The drive keeps each record the stored snapshot claims past. | `BPlusLeafGrain.RebuildProjectionFromWalAsync` beside `BPlusLeafGrain.RestoreUnresolvedReplayWork`. **Environment action.** | Yes: `BPlusLeafGrainTests.Drive_overlapping_a_rebuild_keeps_the_records_the_stored_snapshot_lacks` and `BPlusLeafGrainTests.Projection_rebuild_keeps_the_records_the_stored_snapshot_lacks`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `AcknowledgedWorkRecoverable` | At every moment the next activation can recover every acknowledged record: from the snapshot, the log or the row. | Yes: `BPlusLeafGrainTests.Committed_saga_write_survives_the_restart_after_a_replay_that_deferred_its_commit`, `BPlusLeafGrainTests.Range_delete_survives_the_restart_after_a_replay_that_deferred_it` and `BPlusLeafGrainTests.Snapshot_does_not_claim_past_a_record_the_stored_row_does_not_hold`. |
| `SnapshotNamesWhatItLacks` | A stored snapshot names exactly the records it claims past and does not hold. | Yes: `BPlusLeafGrainTests.Record_whose_effect_the_snapshot_holds_leaves_the_row_and_the_snapshot_names_nothing` and `LeafSnapshotStorageGrainTests.Advancing_capture_replaces_the_unapplied_records`. |
| `NoRecordAppliedTwice` | A record is never applied to rows that already hold its effect, and may hold newer ones. | Yes: `BPlusLeafGrainTests.Record_the_stored_snapshot_holds_is_not_applied_again`. |
| `SiblingHonorsRangeDelete` | A row that a range delete covers is never live on a sibling that starts past the delete. | Yes: `BPlusLeafGrainTests.Capture_does_not_divide_a_leaf_while_a_deferred_range_delete_is_unapplied`. |
| `ReplayedWorkHeld` | Once its replay is complete, a leaf serves every record it has read, or still has to apply it. A record it only believes to have applied does not count. | Yes: `BPlusLeafGrainTests.Deferred_record_an_interrupted_replay_applied_survives_the_retry_that_reloads_the_snapshot` and `BPlusLeafGrainTests.Unresolved_replay_work_is_recorded_durably_and_reconstructs_the_saga_outcome`. |
| `LedgerEventuallyDrains` | Once its saga is decided, no record stays in the leaf's row for ever. | Yes: `BPlusLeafGrainTests.Record_whose_effect_the_snapshot_holds_leaves_the_row_and_the_snapshot_names_nothing`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A snapshot store on an older silo.** The `OlderStore` variant drops the names, and a
  record can then be applied again over rows that are newer. `NoRecordAppliedTwice` claims
  nothing there. Production keeps only the records that are harmless to apply again
  (`BPlusLeafGrain.IsHarmlessToApplyAgain`) and strikes the others as v10.6.0 does. Pinned by
  `BPlusLeafGrainTests.Older_snapshot_store_keeps_no_record_that_could_undo_a_newer_row`.
  Production symbols: `BPlusLeafGrain.IsHarmlessToApplyAgain`.
- **The ledger's bound.** The model's ledger has no cap. In production a deferred terminal
  over `LatticeOptions.MaxDurableUnresolvedReplayWork` is not recorded, and the checkpoint
  waits below it instead. After an attempt that was cut short there, the next may record more
  (`BPlusLeafGrain.NoteReplayStoppedAtLimit`). Pinned by
  `BPlusLeafGrainTests.Deferred_terminal_at_cap_is_retained_and_drained_by_pass_two` and
  `BPlusLeafGrainTests.Applied_records_that_wait_for_a_snapshot_take_no_ledger_slot`.
  Production symbols: `LatticeOptions.MaxDurableUnresolvedReplayWork`, `BPlusLeafGrain.NoteReplayStoppedAtLimit`.
- **Prepares the leaf appended itself, and prepares whose key has moved.** The model's leaf
  learns of the prepare by replaying it, and its division moves no undecided prepare. A leaf
  that divides records the prepares it no longer declares whatever its checkpoint says
  (#6972), and they never wait for a snapshot of this leaf, because the new owner stores
  their effect (`BPlusLeafGrain.KeepUntilSnapshotHoldsEffect`). Pinned by
  `BPlusLeafGrainTests.Division_records_a_moved_prepare_in_the_donors_row_until_its_saga_ends`.
  Production symbols: `BPlusLeafGrain.KeepUntilSnapshotHoldsEffect`.
- **A retried batch.** The model's batch has one prepare. In production each attempt logs it
  again, and the ledger keeps the newest per key (#7020); a dropped one counts as recorded
  (`BPlusLeafGrain.IsUnresolvedReplayWorkRecorded`), because the kept one is in the row too or
  is read again from the log. Pinned by
  `BPlusLeafGrainTests.Leaf_opens_over_a_batch_that_was_retried_many_times` and
  `BPlusLeafGrainTests.Only_a_prepare_a_later_one_repeats_leaves_the_row`.
  Production symbols: `BPlusLeafGrain.ReplaceRepeatedPrepare`, `BPlusLeafGrain.DropRepeatedPrepares`,
  `BPlusLeafGrain.IsUnresolvedReplayWorkRecorded`.
- **An attempt loads its snapshot in one step.** In production a leaf loads its snapshot over several
  awaits, and log trimming can drive it meanwhile. #6985 was a fault in that window: the
  drive replayed into the still empty cache, the leaf kept those rows in place of the
  snapshot, and the rows only the snapshot held were lost. The model cannot show it. A drive
  now waits until the leaf is open (`BPlusLeafGrain.AwaitOpenBeforeDriveAsync`), and a cache
  that was never complete does not replace a snapshot (`BPlusLeafGrain._cacheAnchored`).
  Pinned by `BPlusLeafGrainTests.Drive_that_arrives_while_the_snapshot_loads_costs_no_row` and
  `BPlusLeafGrainTests.Leaf_reads_the_stretch_again_when_its_saved_checkpoint_is_past_its_snapshot`.
  Production symbols: `BPlusLeafGrain.AwaitOpenBeforeDriveAsync`, `BPlusLeafGrain._cacheAnchored`.
- **Attempts that keep their rows.** A second attempt that has no stored snapshot, or whose rows
  are complete already, keeps them and reads on (`LeafReplayStartPolicy.Decide`). It changes
  nothing the model tracks, so the model has no step for it. Pinned by
  `BPlusLeafGrainTests.A_cold_rebuild_that_faults_part_way_is_retried_cold_not_resumed_warm`.
  Production symbols: `LeafReplayStartPolicy.Decide`.
- **A snapshot is taken in one step.** In production a leaf copies its rows, and the store
  answers later. By reading, an attempt that starts between the two is safe: the answer
  strikes only records the leaf still notes as waiting
  (`BPlusLeafGrain.StrikeAwaitingReplayWork`), a second attempt waits for the first, and a
  snapshot stored while an older one is being loaded makes the leaf load again
  (`BPlusLeafGrain._loadedSnapshotOvertaken`). Pinned by
  `BPlusLeafGrainTests.Snapshot_stored_while_the_next_attempt_loads_is_not_replaced_by_the_older_one`.
  Production symbols: `BPlusLeafGrain.StrikeAwaitingReplayWork`, `BPlusLeafGrain._loadedSnapshotOvertaken`.
- **What an opening may skip.** The model's leaf skips the commit's partition and no other,
  because it always has something of its own to read in the other one. Production asks each log
  shard which records the leaf could own, first reads its own ones where there are any, and
  then asks again (`BPlusLeafGrain.TryAdvanceCheckpointFromCutAsync`). Pinned by
  `OpeningCutPassesCommitIntegrationTests.A_leaf_with_unread_writes_but_no_prepare_does_not_read_the_partition_of_its_commits`.
  Production symbols: `BPlusLeafGrain.TryAdvanceCheckpointFromCutAsync`.
- **An attempt that never ends.** The model's old attempt can always end. In production the
  leaf stops waiting after a while and ends its activation instead
  (`BPlusLeafGrain.AwaitEarlierOpeningAttemptsAsync`), which the model has as `Crash`. Pinned by
  `BPlusLeafGrainTests.Leaf_ends_its_activation_when_an_opening_a_caller_gave_up_on_never_ends`.
  Production symbols: `BPlusLeafGrain.AwaitEarlierOpeningAttemptsAsync`.
- **A write to the snapshot store lands before the next one, or not at all.** The store
  handles one call at a time, and storage refuses the older of two rival writes. A write that
  landed after a newer snapshot would bring back older rows, and the model does not have it.
  No production symbol: the order is that of the store grain's calls.
- **A decision that is forgotten while an older store runs.** An older store can bring back a
  prepare whose row the leaf already holds. If the registry has forgotten the saga by then,
  nothing settles the prepare and it stays in the ledger, a known limit of production
  (#2304). `LedgerEventuallyDrains` claims nothing in that case, and every safety property
  still holds. The `OlderStore` variant runs with two faults, the base with three.
  No production symbol: the gap is in the property, not in a step.
- **Aborted sagas.** The model's saga always commits. An aborted one changed no row, so its
  records are struck at once (`BPlusLeafGrain.ResolveUnresolvedReplayWorkForTransaction`).
  Production symbols: `BPlusLeafGrain.ResolveUnresolvedReplayWorkForTransaction`.
- **A declined snapshot.** The model's leaf captures only when the store would keep the
  result. A store that declines stored nothing, so the claim is withdrawn
  (`BPlusLeafGrain.WithdrawSnapshotOffer`). Pinned by
  `BPlusLeafGrainTests.Saga_write_survives_when_the_store_refuses_or_fails_capture`.
  Production symbols: `BPlusLeafGrain.WithdrawSnapshotOffer`.
- **What the sibling misses in the other partition.** `DivideAtCapture` can divide the leaf in the middle
  of its opening. Production no longer does (`BPlusLeafGrain.IsReadingToOpen`), so the model has more
  divisions than the code. It follows the sibling only in partition "a", and only for the range delete: a
  record of partition "b" that the leaf has not read is not looked at (#7042, #7096).
  [`WalDivisionPosition`](DivisionPositionRefinement.md) does that.
  Production symbols: `BPlusLeafGrain.TrySplitForByteOverflowAsync`, `BPlusLeafGrain.IsReadingToOpen`.
- **The instance is small.** Two partitions of two records, one saga and one range delete,
  and three environment faults.
  No production symbol: the gap bounds the checked instance.

## What the other models take for one step

#7004 was hidden because this model took the opening of a leaf for one step. These models still
do. The right column is by reading.

| Model | What it assumes | What it can therefore not show |
|-------|-----------------|--------------------------------|
| [`WalDurability`](WalDurability.tla) | An attempt that fails and runs again changes nothing; rows are loaded only by a new activation. | A note about applied records that outlives the rows. The model has no such note. |
| [`RebuildDivision`](../bplustree/RebuildDivision.tla) | A leaf that is up holds all its rows. | A leaf that divides with rows missing. It can be opened by an attempt that nobody waited for; the second attempt waits for the first, which `SecondAttemptOverlapsOld` checks here. Or it divided at a snapshot in the middle of its own opening, which `BPlusLeafGrain.IsReadingToOpen` now excludes (#7042, #7096). |
| [`WalReopenPastGap`](WalReopenPastGap.tla) | One opening, from start to end, and a division only once the leaf is open. | A leaf that divides at a snapshot in the middle of its opening. The new leaf then answered for keys whose records it had not read yet (#7096), and both leaves could start behind records that neither had read (#7042). `BPlusLeafGrain.IsReadingToOpen` now excludes such a division, and [`WalDivisionPosition`](WalDivisionPosition.tla) checks that rule. |
| [`DivisionReads`](../bplustree/DivisionReads.tla), [`SecondDivision`](../bplustree/SecondDivision.tla), [`ResumedDivision`](../bplustree/ResumedDivision.tla) | A leaf that comes back has every row at once. | A division that is resumed before the leaf has read on, and hands over only the rows of an older snapshot (#7096). The same guard excludes it, and every other caller waits for the opening, by reading. |
| [`WalSnapshotStore`](../snapshot-store/WalSnapshotStore.tla) | A leaf loads only after it has closed. | Nothing found, as long as the leaf believes in no more than the store holds, which that model checks. |
