# Refinement note: ShardOwnershipAdmission to production

This note maps the TLA+ specification in
[`ShardOwnershipAdmission.tla`](ShardOwnershipAdmission.tla) to Orleans.Lattice as it
exists in code. It checks one case that `ShardOwnershipFold`
([`RefinementFold.md`](RefinementFold.md)) leaves refused: an atomic batch whose key a
shard fold moves back onto a shard that gave it away before (#6987).

The Detector column names the production test that goes red if the behaviour a row
abstracts regresses.

## What this module is for

A survivor that gave a slot away still holds it sealed, and its write gate refuses the
slot until the fold reclaims it. The fold's donor forwards every prepare of a batch to the
survivor, and the gate refused those too. So every batch on such a key failed until the
fold ended.

The design lets them through with an admission. Before the donor starts to mirror, the
survivor stores the fold's name. While it stands, the survivor accepts a prepare that this
fold's donor forwards into the sealed slot. The model shows what that needs in order to be
safe:

- **The prepare names the fold.** One of an earlier fold may still be on its way.
  `AnyAdmissionWillDo` accepts it, and the key is torn. A prepare without a name, from a
  donor on an older build, is refused as before; `UnnamedPrepareAccepted` accepts it.
- **The prepare carries its original stamp.** The value stored from it is then marked as an
  import. This was needed while the clean-up of the fold removed an unmarked row at any age,
  and a committed value with it. Since #7001 the clean-up spares every row that is young enough
  to be an open batch's value. A run of this model that admits any prepare finds no error, so
  the condition is not needed for safety any more. Production keeps it, and replicated batches
  wait during such a fold.
- **The survivor looks at the admission again once it has stored the prepare.** By then
  the fold may be over and the slot may have moved on, and the prepare must follow it.
  `StoredPrepareNeverForwarded` leaves that out.
- **The admission ends in the write that lifts the seal**, or, if the fold is given up,
  after the donor has stopped mirroring. `AdmissionOutlivesTheReclaim` and
  `GiveUpLeavesTheAdmission` leave it standing.

It is also the module that shows why a commit's values must be passed on when their slot
has moved (#6991): `RetiredShardNamesNoTarget` and `FrozenShardNamesNoTarget` lose an
acknowledged value.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `owner`, `used`, `retired` | The shard the map gives the slot to, the shards that exist, the donors of finished folds | `TreeRegistryEntry.ShardMap`, and `ShardRootGrain.RetireAsync` for a donor. |
| `sealed[s]` | The shard that `s` gave the slot to | `ShardRootState.MovedAwaySlots`. |
| `adm[s]`, `left` | The fold that `s` has admitted; the shards on which an older coordinator left an admission behind | `FoldAdmission`, saved in `ShardRootState`. `left` is not a production variable. |
| `phase`, `kind`, `src`, `dst`, `moves` | The open migration | The phase and record of a `TreeShardSplitGrain` or a `TreeShardConsolidationGrain`. `moves` numbers the migrations; production names a fold by its operation id. |
| `named` | The donor knows the fold's name | `ShardSplitInProgress.OperationId`. |
| `row[s]`, `pend[s]`, `term[s]` | A shard's row of the key, its prepare, and whether it has applied the outcome | The leaf's projection row, `BPlusLeafGrain.PendingTx`, and the guard in `MigrationTerminalCore.DecideBucketAction`. |
| `sg`, `bdel`, `prepped`, `told`, `plan` | The batch: its phase, whether it deletes the key, whether its prepare is acknowledged, the shards told, and the shards and values it sends | `AtomicWriteState.Phase`, `AtomicWriteState.EntryDeletes`, and what `AtomicWriteGrain.BroadcastTerminalsAsync` keeps. |
| `msg` | The forwarded prepare on its way, before and after the gate | The call that forwards it (`ShardRootGrain.ForwardPrepareAsync`). |
| `stamped` | The batch's prepares carry their original stamp | `LatticeOriginalPrepareStampContext`. |
| `lost` | A leaf has lost a prepare it had stored | Not a production variable. |
| `later`, `latest`, `faults` | The later write has happened; the newest version acknowledged; environment faults spent | Not production state. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `FoldAdmit(d)` | The coordinator has the survivor store the fold's name | `TreeShardConsolidationGrain.AdmitOnSurvivorAsync` into `ShardRootGrain.AdmitFoldAsync`, before the donor opens. A new admission replaces an old one. **Environment action:** a fold may start whenever no migration is open. | Yes: `TreeShardConsolidationGrainTests.A_fold_is_admitted_before_the_donor_opens_and_names_every_prepare_it_brings` and `ShardRootGrainConsolidationTests.AdmitFold_replaces_the_admission_of_another_fold`. |
| `FoldOpen` | The donor starts to mirror | `ShardRootGrain.BeginSplitAsync`, which also stores the fold's name on the donor. | Yes: `ShardRootGrainSplitShadowForwardTests.BeginSplitAsync_saves_the_folds_name_in_the_write_that_opens_the_record`. |
| `DonorBuildChanges` | The donor loses the fold's name, or is told it again | A silo that goes back to an older build writes the record without the field; `TreeShardConsolidationGrain.OpenDonorWindowAsync`, called before each pass of the copy, sends it again. **Environment action.** | Yes: `ShardRootGrainSplitShadowForwardTests.BeginSplitAsync_saves_the_folds_name_and_replaces_one_that_is_missing`. |
| `SurvivorBuildChanges` | The survivor loses the admission, or is given it again | A silo that goes back to an older build writes the state without the field; `TreeShardConsolidationGrain.AdmitOnSurvivorAsync` repeats it before each pass of the copy. **Environment action** for the loss. | Yes: `TreeShardConsolidationGrainTests.Each_copy_pass_repeats_the_admission_only_while_the_survivor_has_a_sealed_slot`. |
| `SplitOpen(d)` | The slot moves on to a new shard | `TreeShardSplitGrain.SplitAsync`. **Environment action.** | Yes: `TreeShardSplitGrainTests.ProcessNextPhase_drives_the_shadow_write_phase_through_the_full_split_pass`. |
| `Sweep` | The first copy, of prepares that were there before the donor mirrored | `TreeShardConsolidationGrain.RetroactiveSweepPreparedMutationsAsync` and `TreeShardSplitGrain.RetroactiveSweepPreparedMutationsAsync`. An undecided prepare meets the survivor's gate, named. A call of a pass that was given up may still arrive later. **Over-approximation:** production leaves out a prepare that a newer row of the donor supersedes. | Yes: `TreeShardConsolidationGrainTests.A_fold_is_admitted_before_the_donor_opens_and_names_every_prepare_it_brings` and `ShardConsolidationAtomicWriteIntegrationTests.A_prepare_older_than_the_fold_does_not_hold_up_a_fold_onto_a_shard_that_has_the_slot_sealed`. |
| `Freeze` | The source refuses the slot | `ShardRootGrain.SealMovedSlotsAndEnterRejectAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_freezes_the_donor_before_the_routing_map_flips`. |
| `Reclaim` | The last copy, then the survivor lifts its seal and ends the admission in one write | `TreeShardConsolidationGrain.DrainToEndAtomicallyAsync`, `TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync` with `TreeShardConsolidationGrain.MayBeValueOf`, then `ShardRootGrain.ReclaimSlotsAsync`. | Yes: `ShardRootGrainConsolidationTests.ReclaimSlots_ends_the_admission_in_its_own_write_and_repeats_both_after_a_failure`. |
| `Flip` | The map changes | `LatticeRegistryGrain.ReassignSlotsAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_repoints_every_donor_slot_onto_the_survivor`. |
| `Finish` | One more copy; the source records what it gave away; a fold's donor retires | `TreeShardConsolidationGrain.FinaliseAsync` and `TreeShardSplitGrain.FinaliseAsync`. | Yes: `TreeShardConsolidationGrainTests.Finalise_retires_the_donor_and_clears_the_coordinator`. |
| `GiveUp` | A fold is given up: the survivor seals what it was given | `TreeShardConsolidationGrain.CancelAsync` into `TreeShardConsolidationGrain.SealLeftoversOnSurvivorAsync`. **Environment action.** | Yes: `TreeShardConsolidationGrainTests.Cancel_during_drain_abandons_the_fold_and_restores_the_donor`. |
| `ClearDonor` | The donor stops mirroring | `ShardRootGrain.AbortSplitAsync`. | Yes: `TreeShardConsolidationGrainTests.Cancel_during_drain_abandons_the_fold_and_restores_the_donor`. |
| `ClearAdmission(older)` | The admission ends, last. A coordinator on an older build leaves it | `TreeShardConsolidationGrain.EndSurvivorAdmissionAsync` into `ShardRootGrain.EndFoldAdmissionAsync`. **Environment action** for the older build. | Yes: `TreeShardConsolidationGrainTests.A_fold_is_given_up_only_once_its_admission_has_ended_after_the_donors_record` and `ShardRootGrainConsolidationTests.EndFoldAdmission_ends_only_the_named_fold`. |
| `BatchStart` | The batch starts | `AtomicWriteGrain` entering its execute phase. | Yes: `AtomicWriteGrainTests.ExecuteAsync_binds_its_prepared_dispatch_to_the_copy_it_prepared_on`. |
| `Prepare(s)` | The prepare lands on a shard, through a fresh router or a stale one | `ShardRootGrain.SetAsync` behind `ShardRootGrain.ThrowIfRejectedForKey`; a source that mirrors forwards it and answers only then. | Yes: `ShardRootGrainSplitTests.SetAsync_throws_StaleShardRouting_for_key_in_MovedAwaySlots_after_complete`. |
| `MeetGate` | The forward meets the survivor's gate | `ShardRootGrain.ThrowIfRejectedForKey` with `ShardRootGrain.IsAdmittedFoldPrepare`, which asks for the name of the admitted fold, for the slot, and for the original stamp of the prepare. | Yes: `ShardRootGrainSplitShadowForwardTests.A_sealed_survivor_takes_and_keeps_a_prepare_of_the_fold_it_admitted` and `ShardRootGrainSplitShadowForwardTests.A_sealed_survivor_refuses_any_other_prepare_or_write`. |
| `Store` | The leaf stores it, and the survivor looks where the slot is by then | `ShardRootGrain.TryResolveSplitShadowTarget` asks `ShardRootGrain.IsAdmittedFoldPrepare` again after the store. If the admission has ended, the prepare goes on to the slot's owner. The end also raises the routing generation, so the log refuses most of these prepares before that; the model does without it. | Yes: `ShardRootGrainSplitShadowForwardTests.A_prepare_whose_admission_ended_while_it_was_stored_goes_on_to_the_owner_without_a_name`. |
| `LosePrepare(s)` | A leaf divides, or a receiving leaf restarts before the last copy, and the prepare is no longer there | `BPlusLeafGrain.IsForwardablePreparedValue`. **Environment action.** | Yes: `AtomicWriteBackstopOriginalStampIntegrationTests.An_atomic_delete_survives_a_division_of_its_leaf_before_the_commit`. |
| `Commit` | The batch is decided | `AtomicWriteGrain` recording its decision once every entry is prepared. | Yes: `CompensationContinuousReaderTests.Successful_saga_broadcasts_TxCommit_to_every_touched_shard`. |
| `Abort` | The batch is given up | The same with an abort. **Environment action.** | Yes: `CompensationContinuousReaderTests.Compensation_broadcasts_TxAbort_to_every_touched_shard`. |
| `Announce` | The batch works out once whom it tells and who gets the value | `AtomicWriteGrain.BroadcastTerminalsAsync` before it sends (`TerminalFanOutResolver`, `SplitForwardClosure.ReceiversOf`). | Yes: `AtomicWriteGrainTests.A_shard_that_owns_no_key_of_the_batch_is_sent_only_what_it_is_about_to_own`. |
| `Terminal(s)` | The outcome reaches a shard, which names where the slot has gone | `ShardRootGrain.AppendTxTerminalAsync` into `BPlusLeafGrain.ApplyTxTerminalAsync`; the shard answers with the shard that each moved slot goes to (`TxTerminalAnswer`), and `AtomicWriteGrain.SendMovedValuesAsync` sends the values there (#6991). | Yes: `AtomicWriteBackstopOriginalStampIntegrationTests.A_commit_that_reaches_a_shard_after_it_was_merged_away_still_delivers_its_values` and `ShardRootGrainSplitShadowForwardTests.A_commit_with_values_is_answered_with_the_receiver_of_each_slot_the_shard_does_not_keep`. |
| `Complete` | The outcome is everywhere, and the caller is answered | `AtomicWriteGrain.CompleteSagaAsync`. | Yes: `CompensationContinuousReaderTests.Successful_saga_broadcasts_TxCommit_to_every_touched_shard`. |
| `Later(del)` | A later write or delete of the key | `SetAsync` or `DeleteAsync`, mirrored in a window (`ShardRootGrain.ForwardLocalDeleteToShadowIfNeededAsync`). **Environment action.** | Yes: `ShardConsolidationIntegrationTests.A_concurrent_writer_loses_no_write_across_a_fold`. |
| `Compact(s)` | Compaction removes a tombstone | `BPlusLeafGrain.CompactTombstonesAsync`. **Environment action.** | Yes: `ShardConsolidationIntegrationTests.A_key_deleted_and_reaped_after_a_split_stays_deleted_when_the_slot_folds_back`. |
| `Stutter` | Nothing happens | Not a protocol step. | Not applicable: not a protocol step, so there is no production behaviour to detect. |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `RunningFoldAccepts` | A running fold never refuses a prepare that its donor forwards by name, or that its first copy brings. | Yes: `ShardRootGrainSplitShadowForwardTests.A_sealed_survivor_takes_and_keeps_a_prepare_of_the_fold_it_admitted` and `ShardRootGrainSplitShadowForwardTests.A_sealed_survivor_refuses_any_other_prepare_or_write`. |
| `CommittedBatchSeen` | From its decision on, a committed batch is seen on the key, so no reader sees half of it. | Yes: `ShardConsolidationIntegrationTests.A_saga_prepared_on_the_donor_after_a_fold_opens_stays_atomically_visible_after_the_swap`. |
| `AcknowledgedKept` | The newest acknowledged version is what the owner shows, for good. | Yes: `AtomicWriteBackstopOriginalStampIntegrationTests.A_commit_that_reaches_a_shard_after_it_was_merged_away_still_delivers_its_values` and `ShardRootGrainSplitShadowForwardTests.A_commit_with_values_is_answered_with_the_receiver_of_each_slot_the_shard_does_not_keep`. |
| `NothingLeftInView` | A shard that neither owns the slot nor is being given it shows nothing of the key. | Yes: `AtomicWriteBackstopOriginalStampIntegrationTests.An_atomic_batch_on_a_split_source_leaves_no_row_on_the_shard_it_split_off`. |
| `AdmissionEnds` | No admission outlives its fold, but for one that a coordinator on an older build left. | Yes: `TreeShardConsolidationGrainTests.A_fold_is_given_up_only_once_its_admission_has_ended_after_the_donors_record` and `ShardRootGrainConsolidationTests.EndFoldAdmission_ends_only_the_named_fold`. |
| `MoveEnds` | A split or a fold that started ends. | Yes: `TreeShardConsolidationGrainTests.RunConsolidationPass_drives_a_fold_from_start_to_completion`. |
| `BatchEnds` | A batch that started ends, also while a fold moves its key. | Yes: `ShardConsolidationAtomicWriteIntegrationTests.An_atomic_batch_commits_during_a_fold_onto_a_shard_that_has_the_slot_sealed`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A late prepare of a decided batch.** The module assumes that a leaf stores no prepare of
  a batch that is already decided: it asks for the outcome first, and again after the log append (#6996). Production can still
  miss that if the registry does not answer. Such a prepare does not protect an old row in the
  clean-up: not at all for a batch with original stamps, since the fix of #6991, and for other
  batches only a row that is less than an hour older. `LatePrepareOfADecidedBatch` shows that the assumption is
  needed.
  Production symbols: `BPlusLeafGrain.IsLatePrepareForTerminalTransactionAsync`,
  `TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync`.
- **One key.** The batch's other keys are not shown. `CommittedBatchSeen` stands for them:
  they are seen from the decision on, so a key that is not makes the batch torn.
  `ShardOwnershipFold` has two keys.
  No production symbol: the gap is the size of the model, not a production mechanism.
- **Values that merge.** A row is replaced by a newer one. Trees whose values merge are
  `ShardOwnershipCrdt`'s subject, without the admission.
  No production symbol: the gap is the size of the model, not a production mechanism.
- **When a tombstone goes.** The module removes one only between migrations and once the batch is
  over, for the reason that [`RefinementFold.md`](RefinementFold.md) gives: production keeps a
  tombstone for the grace period.
  Production symbols: `LatticeOptions.TombstoneGracePeriod`.
- **How often a value is passed on.** A commit's value is passed on until no shard names a
  new one. Production stops after five rounds and retries the delivery. If a shard on an
  older build cannot name a target, the whole batch is sent as before.
  Production symbols: `AtomicWriteGrain.SendMovedValuesAsync`.
- **How old a removed row is.** The module has no clock. A row that is marked as an import, or
  that lies in no sealed slot, goes only once the batch is over; production asks for its age,
  see the same gap in [`RefinementFold.md`](RefinementFold.md). `CleanUpTakesAYoungRow` and
  `CleanUpTakesAYoungSealedRow` leave the question out.
  Production symbols: `TreeShardConsolidationGrain.ReapCutoffTicks`.
- **A batch is over within an hour.** The clean-up spares the value of an open batch and removes
  what is older. The module knows which row is which. Production asks the batch registry once the
  donor is frozen, which says the same if it names no batch. Otherwise it goes by age: a row of an open
  batch is taken to be younger than one hour, and so is the gap between a row and a prepare that
  may have written it (#7001). A left-over row is older than its key's delete, and that is older
  than the grace period. With this, all three cases of #7001 are in the module: a value that a
  split's source stores from a prepare it took directly, a fallback value of a batch without
  original stamps (`SealedRowGoesAtAnyAge`), and an old row that the prepare of such a batch
  protects (`PrepareWithoutItsStampProtectsEveryRow`). **It is no proof for a batch that stays
  open longer** and does not end while the fold waits for it, or that came from another cluster: known limits
  of production (#7023).
  Production symbols: `TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync`,
  `TreeShardConsolidationGrain.LongestOpenBatch`, `TreeShardConsolidationGrain.OldestValueOf`,
  `TreeShardConsolidationGrain.OldRowCutoffTicks`.
- **Two folds in a row over a left-over row.** That case does not occur within this
  module's bounds; `ShardOwnershipFold` starts from it.
  Production symbols: `TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync`.
- **The larger configuration checks safety only.** `ThreeMoves` allows three migrations and
  no liveness, and only batches with original stamps. `MoveEnds` and `BatchEnds` are checked
  with two.
  No production symbol: the gap is the size of the model, not a production mechanism.
