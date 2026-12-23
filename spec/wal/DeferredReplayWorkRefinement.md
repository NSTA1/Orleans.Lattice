# Refinement note: a replay's deferred work to production

This note maps [`DeferredReplayWork.tla`](DeferredReplayWork.tla) to Orleans.Lattice as it
exists in code. It is a documented mapping, not a refinement proof: the gates check its
names, detectors and coverage, and none checks its claims.

A tree's log has several partitions, and a leaf's replay reads all of them. It cannot apply
an atomic write's commit or a range delete until every partition is read, because the rows
they act on may be in another one. It records each of them, and each undecided prepare, in
the leaf's row (the ledger), so that the checkpoint can pass them. A snapshot taken then
claims the checkpoint and lacks the effect, and the ledger's record is the only other copy.
Issue #6964 was two faults in who keeps that copy, both fixed and each a mutation that fails:

- `DrainStrikesClaimedRecord`: the record left the ledger as soon as its effect was in
  memory. Two ordinary restarts then lost an acknowledged atomic write or undid an
  acknowledged range delete.
- `CaptureClaimsUnstoredWork`: a snapshot claimed past a record that only this activation
  held. A crash before the next row write lost it. The first repair had left this open, and
  the model found it.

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
| `sib` | A sibling born from a division that a capture made. | The new leaf of `BPlusLeafGrain.TrySplitForByteOverflowAsync`. |
| `repeated` | A record was restored although the snapshot held its effect. | A ghost, with no production counterpart. |
| `faults` | Environment faults spent. | A bound of the instance. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `CommitArrives` | The saga commits. Its record is durable before the leaf hears of it. | The terminal that `ShardRootGrain.AppendTxTerminalAsync` has logged. **Environment action.** | Yes: `BPlusLeafGrainTests.Saga_write_replayed_before_its_commit_arrives_survives_the_next_restart`. |
| `Read(q)` | The replay reads the next record of a partition: a row lands, anything else is recorded, and the read position passes it. | `BPlusLeafGrain.ReplayPartitionAsync` through `BPlusLeafGrain.TryRecordUnresolvedReplayWork` and `BPlusLeafGrain.EnsureUnresolvedPrepareRecorded`. **Over-approximation:** production applies a terminal of the partition it reads last in place, which the model reaches as `Read` and then `Drain`. | Yes: `BPlusLeafGrainTests.Ledgered_cross_partition_delete_range_advances_the_ceiling_without_losing_the_delete` and `BPlusLeafGrainTests.Unresolved_replay_work_is_recorded_durably_and_reconstructs_the_saga_outcome`. |
| `Drain(r)` | Every partition is read, and a deferred record is applied. It stays in the ledger if a stored snapshot may claim past it. | The replay's second pass, `BPlusLeafGrain.ResolveUnresolvedReplayWork` and `BPlusLeafGrain.KeepUntilSnapshotHoldsEffect`. | Yes: `BPlusLeafGrainTests.Committed_saga_write_survives_the_restart_after_a_replay_that_deferred_its_commit` and `BPlusLeafGrainTests.Range_delete_survives_the_restart_after_a_replay_that_deferred_it`. |
| `LiveCommit` | The commit reaches a leaf that holds the prepare undecided. | `BPlusLeafGrain.ApplyTxTerminalAsync`, which calls `BPlusLeafGrain.ResolveUnresolvedReplayWorkForTransaction`. | Yes: `BPlusLeafGrainTests.Saga_write_replayed_before_its_commit_arrives_survives_the_next_restart`. |
| `PersistRow` | A write of the leaf's row stores the checkpoint and the ledger together. | `BPlusLeafGrain.PersistAsync`, with `BPlusLeafGrain.BeginStoringReplayWork` and `BPlusLeafGrain.EndStoringReplayWork`, and before a capture `BPlusLeafGrain.StoreReplayWorkBeforeCaptureAsync`. | Yes: `BPlusLeafGrainTests.Orphaned_prepare_holds_an_idle_leafs_claim_back_only_until_its_row_is_written`. |
| `RowWriteFails` | A row write fails, and what it carried does not count as stored. | `BPlusLeafGrain.EndStoringReplayWork` without a confirmed write. **Environment action.** | Yes: `BPlusLeafGrainTests.Snapshot_does_not_claim_past_a_record_the_stored_row_does_not_hold`. |
| `Capture` | The leaf stores a snapshot. It never claims past an unapplied record that only this activation holds, names the other unapplied ones, and lets the applied ones go. | `BPlusLeafGrain.CaptureSnapshotCoreAsync` with `BPlusLeafGrain.HoldClaimBelowUnstoredReplayWork`, `BPlusLeafGrain.CollectUnappliedReplayRecords` and `BPlusLeafGrain.ReleaseReplayWorkHeldBySnapshot`. | Yes: `BPlusLeafGrainTests.Snapshot_does_not_claim_past_a_record_the_stored_row_does_not_hold` and `BPlusLeafGrainTests.Record_whose_effect_the_snapshot_holds_leaves_the_row_and_the_snapshot_names_nothing`. |
| `CaptureReplyLost` | The store keeps the snapshot and the leaf is told that it failed. | `BPlusLeafGrain.OfferSnapshotCoverage`, which remembers the claim before the call. **Environment action.** | Yes: `BPlusLeafGrainTests.Saga_write_survives_when_the_store_refuses_or_fails_capture`. |
| `Trim(q)` | The log is trimmed to what the stored checkpoint and the stored snapshot both cover. | The pin the leaf publishes; [`Refinement.md`](Refinement.md) maps it. | Yes: `BPlusLeafGrainTests.Projection_rebuild_keeps_the_records_the_stored_snapshot_lacks`. |
| `DivideAtCapture` | A capture divides an oversized leaf, unless a range delete is unapplied. | `BPlusLeafGrain.TrySplitForByteOverflowAsync` with `BPlusLeafGrain.HasUnappliedRangeDelete`. | Yes: `BPlusLeafGrainTests.Capture_does_not_divide_a_leaf_while_a_deferred_range_delete_is_unapplied`. |
| `Crash` | The activation ends and its memory is lost. | The end of the activation. **Environment action.** | Yes: `BPlusLeafGrainTests.Snapshot_does_not_claim_past_a_record_the_stored_row_does_not_hold`. |
| `Activate` | The leaf loads its snapshot, resumes past its coverage, and restores the records the snapshot lacks. | `BPlusLeafGrain.AdoptUnappliedReplayRecords` and `BPlusLeafGrain.RestoreUnresolvedReplayWork`. | Yes: `BPlusLeafGrainTests.Record_the_stored_snapshot_holds_is_not_applied_again`. |
| `RebuildOverlapped` | An operator rebuilds the projection while a drive runs. The drive keeps each record the stored snapshot claims past. | `BPlusLeafGrain.RebuildProjectionFromWalAsync` beside `BPlusLeafGrain.RestoreUnresolvedReplayWork`. **Environment action.** | Yes: `BPlusLeafGrainTests.Drive_overlapping_a_rebuild_keeps_the_records_the_stored_snapshot_lacks` and `BPlusLeafGrainTests.Projection_rebuild_keeps_the_records_the_stored_snapshot_lacks`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `AcknowledgedWorkRecoverable` | At every moment the next activation can recover every acknowledged record: from the snapshot, the log or the row. | Yes: `BPlusLeafGrainTests.Committed_saga_write_survives_the_restart_after_a_replay_that_deferred_its_commit`, `BPlusLeafGrainTests.Range_delete_survives_the_restart_after_a_replay_that_deferred_it` and `BPlusLeafGrainTests.Snapshot_does_not_claim_past_a_record_the_stored_row_does_not_hold`. |
| `SnapshotNamesWhatItLacks` | A stored snapshot names exactly the records it claims past and does not hold. | Yes: `BPlusLeafGrainTests.Record_whose_effect_the_snapshot_holds_leaves_the_row_and_the_snapshot_names_nothing` and `LeafSnapshotStorageGrainTests.Advancing_capture_replaces_the_unapplied_records`. |
| `NoRecordAppliedTwice` | A record is never applied to rows that already hold its effect, and may hold newer ones. | Yes: `BPlusLeafGrainTests.Record_the_stored_snapshot_holds_is_not_applied_again`. |
| `SiblingHonorsRangeDelete` | A row that a range delete covers is never live on a sibling that starts past the delete. | Yes: `BPlusLeafGrainTests.Capture_does_not_divide_a_leaf_while_a_deferred_range_delete_is_unapplied`. |
| `ReplayedWorkHeld` | Once its replay is complete, a leaf serves every record it has read, or still owes it. | Yes: `BPlusLeafGrainTests.Unresolved_replay_work_is_recorded_durably_and_reconstructs_the_saga_outcome`. |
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
  waits below it instead. Pinned by
  `BPlusLeafGrainTests.Deferred_terminal_at_cap_is_retained_and_drained_by_pass_two` and
  `BPlusLeafGrainTests.Applied_records_that_wait_for_a_snapshot_take_no_ledger_slot`.
  Production symbols: `LatticeOptions.MaxDurableUnresolvedReplayWork`.
- **Prepares the leaf appended itself, and prepares whose key has moved.** The model's leaf
  learns of the prepare by replaying it, and its division moves no undecided prepare. A leaf
  that divides records the prepares it no longer declares whatever its checkpoint says
  (#6972), and they never wait for a snapshot of this leaf, because the new owner stores
  their effect (`BPlusLeafGrain.KeepUntilSnapshotHoldsEffect`). Pinned by
  `BPlusLeafGrainTests.Division_records_a_moved_prepare_in_the_donors_row_until_its_saga_ends`.
  Production symbols: `BPlusLeafGrain.KeepUntilSnapshotHoldsEffect`.
- **An activation opens in one step.** In production a leaf loads its snapshot over several
  awaits, and log trimming can drive it meanwhile. #6985 was a fault in that window: the
  drive replayed into the still empty cache, the leaf kept those rows in place of the
  snapshot, and the rows only the snapshot held were lost. The model cannot show it. A drive
  now waits until the leaf is open (`BPlusLeafGrain.AwaitOpenBeforeDriveAsync`), and a cache
  that was never complete does not replace a snapshot (`BPlusLeafGrain._cacheAnchored`).
  Pinned by `BPlusLeafGrainTests.Drive_that_arrives_while_the_snapshot_loads_costs_no_row` and
  `BPlusLeafGrainTests.Leaf_reads_the_stretch_again_when_its_saved_checkpoint_is_past_its_snapshot`.
  Production symbols: `BPlusLeafGrain.AwaitOpenBeforeDriveAsync`, `BPlusLeafGrain._cacheAnchored`.
- **Aborted sagas.** The model's saga always commits. An aborted one changed no row, so its
  records are struck at once (`BPlusLeafGrain.ResolveUnresolvedReplayWorkForTransaction`).
  Production symbols: `BPlusLeafGrain.ResolveUnresolvedReplayWorkForTransaction`.
- **A declined snapshot.** The model's leaf captures only when the store would keep the
  result. A store that declines stored nothing, so the claim is withdrawn
  (`BPlusLeafGrain.WithdrawSnapshotOffer`). Pinned by
  `BPlusLeafGrainTests.Saga_write_survives_when_the_store_refuses_or_fails_capture`.
  Production symbols: `BPlusLeafGrain.WithdrawSnapshotOffer`.
- **The instance is small.** Two partitions of two records, one saga and one range delete,
  and three environment faults.
  No production symbol: the gap bounds the checked instance.
