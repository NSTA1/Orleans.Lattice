# Refinement note: ShardOwnershipFold to production

This note maps the TLA+ specification in
[`ShardOwnershipFold.tla`](ShardOwnershipFold.tla) to Orleans.Lattice as it
exists in code. The module is the fifth of this area's modules, beside
`ShardOwnership` ([`Refinement.md`](Refinement.md)),
`ShardOwnershipRetention` ([`RefinementRetention.md`](RefinementRetention.md)),
`ShardOwnershipCrdt` ([`RefinementCrdt.md`](RefinementCrdt.md)) and
`ShardOwnershipCutover` ([`RefinementCutover.md`](RefinementCutover.md)).

It is a **documented mapping, not a machine-checked refinement proof**. The
Detector column names the production test that goes red if the behaviour a row
abstracts regresses.

## What this module is for

The other modules move a slot onto a shard that has never held it: a split, and
in `ShardOwnership` a shard fold (`TreeShardConsolidationGrain`) onto a fresh
survivor (#5125). When a fold moves a slot back onto the shard an earlier split
took it from, the survivor is not a fresh destination:

- it still carries the slot in its permanent moved-away seal, so its write gate
  refuses the slot until the fold reclaims it (`ShardRootGrain.ReclaimSlotsAsync`);
- it still holds every row it had for the slot when the split moved it away,
  which the split leaves behind the seal by design;
- it can hold buckets of the same saga as the donor, so applying the saga's
  terminal there must drain them all.

This module models that round trip: a split of `k2`'s slot from `s1` to `s2`, a
fold back onto `s1` with its retroactive sweep, freeze, final drain, reclaim
and the donor's retirement, a cancel of the fold, an atomic-write saga over
`k1` and `k2`, stale routers, one later write or delete of a key, and tombstone
compaction.

It also models what an atomic batch leaves on a shard that owns none of its keys
(#6990, #6991). For that, the split may take only slots that hold neither key,
the fold may run either way, the batch sets or deletes each key, and a behaviour
may start with a row that an earlier build left on the split's new shard. It may
also start between two folds in a row: a slot went from `s1` to a third shard and
came back by way of `s2`, which had such a row.

## The clean-up's rules

What the reconciliation of a fold does with a live row of a moving slot on the
survivor:

| The owner holds | Kind of row on the survivor | Result |
|---|---|---|
| A live row | Any | Kept. The two are ordered by stamp. |
| A tombstone newer than the row | Any | The owner's tombstone is stored, at any age of the row. |
| A prepare, and the row can be its value | Any | Kept. The row can be that value unless a tombstone just above the row would still be older than the prepare's original stamp. For a prepare without that stamp, one hour is taken off the stamp it has. |
| Nothing, or a tombstone no newer than the row | In a sealed slot, marked as an import | Removed if older than the grace period. |
| The same | In a sealed slot, without the mark | Removed if older than the grace period, or than one hour if that is less. On a CRDT tree, only if older than the grace period. |
| The same | In no sealed slot | Removed if older than the grace period and than 30 minutes. |
| The same, and no batch that touches the two shards is open once the donor is frozen | Any | Removed at any age. |
| The same, and all batches that were open when the fold asked first have ended | Any | Removed by its age as above, but never if it is younger than that question. |

## The base module models the fixed design

Every defect this module covers was fixed before or with it, and its
reproduction stays as a standing regression check:

- **The fold's retroactive sweep** (#5125, fixed by #5126). The fold sweeps the
  donor's prepares onto the survivor before it drains, as a split does: the
  base's `MigSweep`. `AtomicOnOwnerFoldBeginSkipsSweep` reproduces production
  before the fix.
- **Writes made since the split** (#5130, fixed by #5131). A migration import
  onto a row the survivor still holds behind its seal is resolved by
  last-writer-wins, and a live sealed row whose key the frozen donor no longer
  holds, because compaction reaped the delete that superseded it, is
  tombstoned just above its own stamp before the survivor reclaims the slot:
  the base's `MigCommit`. `NoKeyLostFoldImportDroppedOverSealedRow` and
  `NoKeyLostFoldSkipsReapReconciliation` reproduce production before the fix,
  one half each.
- **The registry row a fold commits onto** (#6083, fixed with this module's
  `ck` and `cmap`). The module's copy is the alias target of a logical tree,
  and a coordinator commits its slot diff onto the row of the tree id it is
  keyed by. The healer keys every fold by the logical tree, and a fold keyed by
  the alias target's own id is refused before its window opens: the base's
  `FoldBegin`. `UniqueOwnerFoldKeyedByAliasTarget` reproduces production before
  the fix, when the fold committed onto the copy's row and the logical map kept
  routing the reclaimed slot to the donor it then retired.
- **The alias target's own row** (#6089, fixed). A fold committed onto the
  logical row is mirrored onto the copy's own row in the same registry turn,
  so a router addressed by the copy's id - a view maintainer bound to the
  physical copy - reads the same map: the base's `MigCommit`, and the second
  conjunct of `RoutingConverges`. `RoutingConvergesFoldSkipsCopyMirror`
  reproduces production between the #6083 and #6089 fixes.

- **The batch's fallback values** (#6990). The terminal carries the batch's
  values for a leaf that no longer holds a key's prepare. They say which keys the
  batch deletes, and the leaf stores a tombstone for those: the base's `Fallback`.
  `NoKeyLostFoldFallbackForgetsDelete` reproduces production before the fix.
- **Who gets them, and what is left behind** (#6991). A shard gets fallback
  values only for keys it owns, or whose slots their owner is passing on to it:
  `FallbackKeys`. A shard that is sent a value names the shard its slot goes to, and
  the saga sends the value there too: `Names`. It leaves out a key that the first shard has a
  newer row for, which the migration copies: `Newer` (#7002). A fold's reconciliation covers every live
  row of the moving slots on the survivor, not only sealed ones: `Drained`. The donor
  counts as having deleted a key if it does not hold it, or holds it as a tombstone no
  newer than the survivor's row: `DonorDeleted`. A prepare on the donor protects a row
  only if that row may be the prepare's own value. A swap that runs again covers only
  sealed rows, because clients may write to the survivor by then: `SwapAgain`.
  `NoStrayRowsFoldWholeBatchToNonOwner`, `NoKeyLostFoldCleansOnlySealedRows` and
  `ScanShowsNoOldValueFoldBatchLeavesStrays` reproduce production before the fix.
  `NoKeyLostFoldSecondMergeKeepsNewerRow` is a fix that looks only for keys the donor
  does not hold at all: two folds in a row then bring a deleted key back.
  `NoKeyLostFoldAnyPrepareProtectsTheOldRow` is production before the fix: a batch that
  aborts brings the deleted key back.
  `NoKeyLostFoldRepeatedSwapCleansEveryRow` is a fix without the limit on the
  repeated swap.

- **Which row a scan returns** (#4361). A scan visits every shard in the map, and a
  shard leaves out only the slots it has sealed or is frozen for: `ScanFinds`. If the
  key's owner has a live row, the scan takes that one: `ScanTakes`.
  `ScanShowsNoOldValueFoldScanTakesAnyRow` reproduces production before the fix.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `rmap` | The logical row's map: a shard for `k1`'s slot, for `k2`'s, and for `other`, which stands for every slot with neither key | The logical tree's `TreeRegistryEntry.ShardMap`, which `LatticeGrain` routing reads. |
| `cmap` | The alias target's own map | The copy's own `TreeRegistryEntry.ShardMap`, which a router addressed by the copy's id reads - `ViewMaintainerGrain` routes its source reads that way - and which `LatticeRegistryGrain.ReassignSlotsAsync` mirrors every logical-row commit onto (#6089). |
| `ck` | The registry row the migration's coordinator is keyed by | The tree part of a `TreeShardSplitGrain` or `TreeShardConsolidationGrain` key, which names the row `ILatticeRegistry.ReassignSlotsAsync` rewrites. |
| `published` | Every map the registry has published | The shard maps any router may still have cached; a stale router retries on `StaleShardRoutingException`. |
| `row[s][k]` | The committed projection value on a shard | The leaf projection row for the key on shard `s`, with its `LwwValue.Timestamp`. `Reaped` and `ReapedS` are tombstones `BPlusLeafGrain.CompactTombstonesAsync` removed, of the later delete and of the batch's; `StrayV` is a row an earlier build left on a shard that does not own its key (#6991); a value in `Recons` is the fold's reconciliation tombstone at `TreeShardConsolidationGrain.JustAbove` the row it covers. |
| `pend[s][k]` | The saga's prepared bucket on a shard | The leaf's pending bucket (`BPlusLeafGrain.PendingTx`). |
| `term[s]` | The leaf activation remembers applying the saga's terminal | The orphan guard `MigrationTerminalCore.DecideBucketAction` consults. |
| `sealed[s]` | The slots in a shard's permanent moved-away seal, each given to the other shard | The leaf's moved-away slots, set by `ShardRootGrain.MarkLeavesMovedAwayAsync` and lifted by `BPlusLeafGrain.UnmarkSlotsMovedAwayAsync`, checked by `BPlusLeafGrain.IsKeyMovedAway` and the shard's `ShardRootGrain.ThrowIfRejectedForKey`. |
| `retired[s]` | A shard a committed fold retired | `ShardRootGrain.RetireAsync`, driven by `TreeShardConsolidationGrain.RetireDonorAsync`. |
| `mp` | The migration's phase | `TreeShardSplitGrain`'s or `TreeShardConsolidationGrain`'s phase: shadow write, swept, frozen (Reject), flipped. |
| `mk` | Which migration | A split (`TreeShardSplitGrain`) or a fold (`TreeShardConsolidationGrain`). |
| `src`, `dst` | The migration's source and destination | A split's source and target shard; a fold's donor and survivor. |
| `mv` | The slots the open migration moves | The moved slots of a split's `TreeShardSplitGrain` record; for a fold, `ShardConsolidationPlan.DonorSlots`, every slot the donor owns. |
| `mdone` | The migrations that have committed | The coordinators' completed state. |
| `cancels` | The environment's budget for cancelling a fold | Calls to `TreeShardConsolidationGrain.CancelAsync`. |
| `sg`, `prepped`, `told`, `dec` | The saga's phase, dispatched keys, visited shards and decision | `AtomicWriteState.Phase`, its dispatched entries, the delivered-shard bookkeeping of `AtomicWriteGrain.BroadcastTerminalsAsync`, and the transaction registry's decision. |
| `plan` | The shards the terminal goes to, the keys whose values each of them gets, which of them are told last, and the keys a shard has reported a newer row for | The target set and the value lists that `AtomicWriteGrain.BroadcastTerminalsAsync` works out before it sends, and the shards' answers (`TxTerminalAnswer`). |
| `dels` | The keys the batch deletes; it sets the others | `AtomicWriteState.EntryDeletes`. |
| `opDone` | The later write or delete of a key has happened | A routed `SetAsync` or `DeleteAsync` of the key. |
| `young` | The delete landed while the saga was deciding and the saga has not completed | Not a production variable: the model's statement that the grace period outlasts a saga's broadcast (see the deliberate gaps). |
| `ackOn`, `vis` | Ghosts: the newest version acknowledged, and the highest a fresh reader was served | Not production state. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `SplitBegin` | An adaptive split opens its shadow-write window | `TreeShardSplitGrain.SplitAsync` into `TreeShardSplitGrain.InitiateSplitStateAsync` and `ShardRootGrain.BeginSplitAsync`. It takes `k2`'s slot with the others, or only slots with neither key. **Environment action:** a split may begin whenever no migration is in flight. | Yes: `TreeShardSplitGrainTests.ProcessNextPhase_drives_the_shadow_write_phase_through_the_full_split_pass`. |
| `FoldBegin` | A fold opens the donor's window: the split's destination back onto its source, or the source onto the destination | `TreeShardConsolidationGrain.StartAsync` into `TreeShardConsolidationGrain.InitiateConsolidationStateAsync`, which opens the donor's shadow-write window. The coordinator is keyed by the logical tree (`ShardHealingOrchestratorGrain.ConsolidationGrain`, as `TreeReshardGrain` keys its folds), and one keyed by an alias target's own id is refused before the window opens by `ShardMapCommitFence.IsAliasTargetAsync` (#6083). `ShardConsolidationPlanner.TryPlanNext` retires the shard with fewer slots, so either may be the donor. **Environment action:** the fold may begin once the split has committed. | Yes: `TreeShardConsolidationGrainTests.StartAsync_persists_intent_and_opens_the_donor_shadow_write_window`, `ShardConsolidationIntegrationTests.A_shard_split_away_and_then_folded_back_is_fully_readable_again`, `ShardHealingOrchestratorGrainTests.RunHealingPass_starts_an_aliased_tree_fold_on_the_coordinator_keyed_by_the_logical_tree` and `ShardHealingAliasedTreeIntegrationTests.A_fold_keyed_by_a_derived_alias_target_is_refused_before_it_starts`. |
| `MigSweep` | The retroactive sweep of the source's prepares that predate the window | `TreeShardSplitGrain.RetroactiveSweepPreparedMutationsAsync` for a split and `TreeShardConsolidationGrain.RetroactiveSweepPreparedMutationsAsync` for a fold (#5125): an undecided prepare is replayed through the destination's write gate, so a sealed survivor that has not admitted the fold refuses it and the sweep is re-run on the next pass; a decided one has its terminal applied at the destination through `ShardRootGrain.AppendTxTerminalAsync`, which drains every bucket the destination holds for the saga. The terminal carries the moving keys' values, and says which of them the batch deletes (`PreparedBucketSweep`). | Yes: `PreparedBucketSweepOriginalStampTests.A_committed_delete_is_named_at_its_stamp_and_a_committed_value_is_not`, `TreeShardConsolidationGrainTests.Initiate_replays_a_prepare_already_on_the_donor_onto_the_survivor_before_the_drain`, `TreeShardConsolidationGrainTests.Initiate_stays_in_BeginShadowWrite_when_the_prepared_sweep_fails`, `TreeShardSplitGrainTests.RetroactiveSweep_replays_prepare_when_saga_in_flight` and `ShardConsolidationIntegrationTests.A_saga_prepared_on_the_donor_before_a_fold_opens_stays_atomically_visible_after_the_swap`. |
| `MigFreeze` | The source refuses the moved slot | Both `TreeShardSplitGrain.SwapAsync` and `TreeShardConsolidationGrain.SwapAsync` call `ShardRootGrain.SealMovedSlotsAndEnterRejectAsync`: it awaits `ShardRootGrain.MarkLeavesMovedAwayAsync` before `ShardRootGrain.EnterRejectPhaseAsync`, with the same leaf seals and Reject write. The final drain still precedes map publication; only the inter-call scheduling gap is removed. | Yes: `TreeShardSplitGrainTests.Swap_enters_reject_phase_before_setting_shard_map` and `TreeShardConsolidationGrainTests.Swap_freezes_the_donor_before_the_routing_map_flips`. |
| `MigCommit` | The final drain, then for a fold the reconciliation and the reclaim, then the map moves | `TreeShardConsolidationGrain.SwapAsync`: `TreeShardConsolidationGrain.NoteFoldAsync`, before the freeze, so that a survivor's leaf which restarts before the map moves replays the rows it was given (#6978; the model has no leaf restarts); `TreeShardConsolidationGrain.DrainToEndAtomicallyAsync`, a migration import that `BPlusLeafGrain.MergeIntoStateAsync` resolves by last-writer-wins even over a row in a slot the survivor still holds sealed (#5130); with that drain `TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync`, which tombstones each live survivor row whose key the donor does not hold as a live row, nor as a prepare whose value the row can be (a tombstone newer than the row is brought over instead), at `TreeShardConsolidationGrain.JustAbove` its stamp: a sealed row (#5130), and a row in no sealed slot that a batch of an older build left there (#6991; the module's `StrayV`). Except a row that the survivor wrote itself before the seal, either goes only if it is old enough that the donor can have reaped the delete; then `ShardRootGrain.ReclaimSlotsAsync`, which lifts the seal leaf by leaf, where the model lifts it in one step: each leaf is asked for its next one again after its seal was lifted, so a leaf that was born meanwhile is reached, and a division that sends the birth data of its new leaf again leaves the seal out (#7101); then `TreeShardConsolidationGrain.RestoreRowsWrittenAfterARangeDeleteAsync`, which merges each donor row newer than a tombstone that a range delete left on the survivor inside the fold, because the import guard refuses it, or newer than the copy with which a batch's commit has replaced that tombstone since (#6976 and #7071; the model has no range deletes); then the registry's fenced slot diff, onto the row of the tree id the coordinator is keyed by, which `LatticeRegistryGrain.ReassignSlotsAsync` refuses for a copy its owner aliases (#6083), and which it mirrors onto the copy's own row in the same turn (#6089). A split's is `TreeShardSplitGrain.SwapAsync`'s final drain and slot reassignment. | Yes: `SealLiftBesideDivisionIntegrationTests.A_leaf_born_while_a_merge_lifts_the_seals_serves_the_slots_that_came_back`, `ShardConsolidationIntegrationTests.A_deleted_key_stays_deleted_when_the_second_of_two_merges_meets_a_newer_old_copy`, `TreeShardConsolidationGrainTests.Swap_tombstones_a_row_newer_than_the_donors_tombstone_unless_it_may_be_a_fresh_commit`, `TreeShardConsolidationGrainTests.Swap_tombstones_a_row_older_than_the_donors_prepare`, `ShardConsolidationIntegrationTests.A_deleted_key_stays_deleted_when_its_shard_merges_into_one_that_holds_a_stray_copy`, `TreeShardConsolidationGrainTests.Swap_drains_after_the_freeze_so_the_survivor_copy_is_authoritative`, `TreeShardConsolidationGrainTests.Swap_reclaims_on_the_survivor_after_the_final_drain_and_before_the_flip`, `TreeShardConsolidationGrainTests.Swap_tombstones_a_sealed_survivor_row_the_donor_no_longer_holds_before_reclaiming`, `TreeShardConsolidationGrainTests.Swap_leaves_a_sealed_survivor_row_alone_when_the_donor_holds_a_prepared_bucket_for_it`, `TreeShardConsolidationGrainTests.Swap_tombstones_an_unsealed_survivor_row_the_donor_does_not_hold`, `TreeShardConsolidationGrainTests.Swap_leaves_a_row_alone_that_is_too_young_for_its_delete_to_be_reaped`, `TreeShardConsolidationGrainTests.Swap_tombstones_a_row_newer_than_the_donors_tombstone_unless_it_may_be_a_fresh_commit`, `ShardConsolidationIntegrationTests.A_deleted_key_stays_deleted_when_the_second_of_two_merges_meets_a_newer_old_copy`, `TreeShardConsolidationGrainTests.Swap_gives_the_survivor_back_only_rows_newer_than_its_own_tombstones`, `FoldRangeDeleteRewriteIntegrationTests.A_key_written_again_after_a_range_delete_inside_a_fold_survives_the_fold`, `MigrationTargetReactivationIntegrationTests.Acknowledged_keys_survive_a_reactivation_of_their_new_owner_before_the_flip`, `BPlusLeafGrainTests.MergeMany_migration_import_supersedes_an_older_row_in_a_sealed_slot`, `BPlusLeafGrainTests.MergeMany_migration_import_does_not_regress_a_sealed_row_with_a_newer_stamp`, `ShardConsolidationIntegrationTests.A_key_updated_after_a_split_keeps_its_new_value_when_the_slot_folds_back`, `TreeShardSplitGrainTests.Swap_runs_final_drain_after_reject_and_before_shard_map_flip`, `LatticeRegistryGrainTests.ReassignSlotsAsync_fenced_refuses_a_derived_copy_its_owner_aliases`, `LatticeRegistryGrainTests.ReassignSlotsAsync_fenced_mirrors_the_diff_onto_the_derived_copy_the_logical_row_aliases`, `ShardHealingAliasedTreeIntegrationTests.Healing_an_aliased_tree_commits_each_fold_onto_the_logical_routing_map` and `ShardHealingAliasedTreeIntegrationTests.Healing_an_aliased_tree_keeps_the_copy_routing_map_in_line`. |
| `SwapAgain` | A fold's swap runs again after the map has changed, because the coordinator did not get the answer | `TreeShardConsolidationGrain.SwapAsync` from the start, on an earlier build. This build sees that the map has changed and only notes it (#7067). The comparison of unsealed rows is over by then: `TreeShardConsolidationState.CompareUnsealedRows` was cleared in the write that ended the last copy. **Environment action:** the answer may be lost. **Over-approximation:** the model copies again. | Yes: `TreeShardConsolidationGrainTests.A_repeated_swap_leaves_a_row_alone_that_a_client_may_have_written`. |
| `MigFinish` | The source records the slot in its permanent seal; a fold retires its donor | For a split, `TreeShardSplitGrain.FinaliseAsync` promoting the moved slots into the source's seal; for a fold, `TreeShardConsolidationGrain.FinaliseAsync`, which drains once more and retires the donor through `TreeShardConsolidationGrain.RetireDonorAsync`, keeping its storage while anything still needs it. | Yes: `ShardRootGrainSplitTests.CompleteSplitAsync_promotes_moved_slots_into_MovedAwaySlots`, `TreeShardConsolidationGrainTests.Finalise_retires_the_donor_and_clears_the_coordinator` and `ShardConsolidationIntegrationTests.A_fold_releases_the_donor_storage_only_after_the_survivor_has_absorbed_it`. |
| `FoldCancel` | A fold is cancelled before its freeze | `TreeShardConsolidationGrain.CancelAsync`, which abandons a fold that has not reached its swap and restores the donor, and leaves one past it to finish. It first seals the folding slots on the survivor, which keeps the rows already copied (`TreeShardConsolidationGrain.SealLeftoversOnSurvivorAsync`, #6981). **Environment action:** an operator's call, so neither fair nor bounded by the fold. | Yes: `TreeShardConsolidationGrainTests.Cancel_during_drain_abandons_the_fold_and_restores_the_donor` and `TreeShardConsolidationGrainTests.Cancel_past_the_swap_still_lets_the_fold_run_to_completion`. |
| `SagaStart` | The saga starts | `AtomicWriteGrain` entering its execute phase. | Yes: `AtomicWriteGrainTests.ExecuteAsync_binds_its_prepared_dispatch_to_the_copy_it_prepared_on`. |
| `SagaPrepare(k, m)` | One key's prepared write through a router holding map `m` | A routed prepare refused at a shard that froze or sealed the slot (`ShardRootGrain.ThrowIfRejectedForKey`), retried by the router; in a window, forwarded to the destination through its write gate, so a sealed survivor that has not admitted the fold refuses it too. **Over-approximation:** one key per step. | Yes: `ShardRootGrainSplitTests.SetAsync_throws_StaleShardRouting_for_key_in_MovedAwaySlots_after_complete` and `LatticeGrainTests.SetAsync_absorbs_repeated_StaleShardRoutingException_throws`. |
| `SagaDecide` | The commit decision is recorded | `AtomicWriteGrain` recording the decision in the transaction registry once every entry is prepared. | Yes: `AtomicWriteGrainTests.ExecuteAsync_stays_bound_across_a_move_only_when_its_bound_copy_mirrors_into_the_new_copy`. |
| `SagaAbort` | The abort decision is recorded | `AtomicWriteGrain.BroadcastTerminalsAsync` with an abort after a failed execute phase. **Environment action:** unguarded through the execute phase and not fair. | Yes: `CompensationContinuousReaderTests.Compensation_broadcasts_TxAbort_to_every_touched_shard`. |
| `SagaAnnounce` | The saga works out which shards it tells, and which values each gets | `AtomicWriteGrain.BroadcastTerminalsAsync` before it sends: the targets are the keys' owners, the shards that hold a bucket, and every shard one of those has given slots to or is giving them to (`TerminalFanOutResolver`, `ShardRootGrain.GetSplitForwardTargetsAsync`). A shard is sent values only for keys it owns, or whose slots their owner is passing on to it (`SplitForwardClosure.ReceiversOf`, #6991). The step runs again only for a shard that was given a prepare in the meantime. | Yes: `AtomicWriteGrainTests.A_shard_that_owns_no_key_of_the_batch_is_sent_only_what_it_is_about_to_own`. |
| `SagaTerminal(s)` | One shard of the terminal broadcast | `AtomicWriteGrain.MarkOneShardAsync` into `ShardRootGrain.AppendTxTerminalAsync`; the leaf applies it through `MigrationTerminalCore.DecideBucketAction`, and stores the fallback value of a key it holds no bucket for: a tombstone for a key the batch deletes (#6990). A retired shard stores no value. A shard that is sent values answers which of their slots it is moving or has moved, and for which of those keys it has a newer row. The saga sends the values of the others on (`AtomicWriteGrain.SendMovedValuesAsync`). A shard that is only about to own a key is told after the others, so that the owner has answered (#7002). **Over-approximation:** any bucket may be gone when the terminal arrives, because its leaf divided or restarted. | Yes: `AtomicWriteBackstopOriginalStampIntegrationTests.An_atomic_delete_survives_a_division_of_its_leaf_before_the_commit`, `AtomicWriteBackstopOriginalStampIntegrationTests.A_commit_that_reaches_a_shard_after_it_was_merged_away_still_delivers_its_values`, `AtomicWriteGrainTests.A_value_is_sent_on_once_to_the_shard_its_slot_went_to`, `AtomicWriteGrainTests.A_shard_that_is_about_to_own_a_key_is_told_after_its_owner`, `ShardRootGrainReplacedKeysTests.Shard_that_gives_a_key_away_reports_a_newer_row_of_it`, `ShardRootGrainShadowForwardTests.AppendTxTerminalAsync_addressed_to_the_fenced_copy_directly_is_applied_and_forwarded` and `CompensationContinuousReaderTests.Successful_saga_broadcasts_TxCommit_to_every_touched_shard`. |
| `TerminalAnswerLost(s)` | The terminal arrives and its answer does not, or the saga's coordinator is lost | The broadcast fails and the saga repeats all of it (`AtomicWriteGrain.BroadcastTerminalsAsync`), with a new look at the owners. **Environment action**, once in a behaviour. | Yes: `AtomicWriteGrainTests.A_batch_whose_slot_keeps_moving_is_retried_with_the_same_stamps`. |
| `SagaComplete` | The broadcast finished; the caller is acknowledged | `AtomicWriteGrain.CompleteSagaAsync` after the broadcast reached every target. | Yes: `CompensationContinuousReaderTests.Successful_saga_broadcasts_TxCommit_to_every_touched_shard`. |
| `LaterOp(m, k, v)` | A later write or delete of `k` through a router holding map `m` | A routed `SetAsync` or `DeleteAsync`, refused at a frozen or sealed shard. In a window a write is forwarded to the destination as a migration import, which no gate refuses; in a fold a plain delete forwards its tombstone the same way (`ShardRootGrain.ForwardLocalDeleteToShadowIfNeededAsync`), and so does a range delete (`ShardRootGrain.MirrorRangeDeleteToFoldSurvivorAsync`, #6981), which the module does not model: there only the final drain carries it. **Environment action:** any published map may carry it. | Yes: `ShardRootGrainSplitTests.SetAsync_throws_StaleShardRouting_for_key_in_MovedAwaySlots_after_complete`, `ShardConsolidationIntegrationTests.A_concurrent_writer_loses_no_write_across_a_fold` and `ShardConsolidationIntegrationTests.A_key_deleted_after_a_split_stays_deleted_when_the_slot_folds_back`. |
| `Compact(s, k)` | Tombstone compaction reaps a tombstone past its grace period | `TombstoneCompactionGrain` driving `BPlusLeafGrain.CompactTombstonesAsync` on every leaf of every shard. **Environment action:** compaction may run on any shard between migrations; see the deliberate gaps for its guards. | Yes: `TombstoneCompactionGrainTests.ProcessNextShard_passes_configured_grace_period_to_leaves` and `ShardConsolidationIntegrationTests.A_key_deleted_and_reaped_after_a_split_stays_deleted_when_the_slot_folds_back`. |
| `Stutter` | Quiescence | Not a protocol step: a stuttering successor once nothing is in flight. | Not applicable: not a protocol step, so there is no production behaviour to detect. |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `UniqueOwner` | Every map a router may hold is refused for a key or reaches that key's one owner, across a split and a fold back. | Yes: `TreeShardConsolidationGrainTests.Swap_never_leaves_a_virtual_slot_unrouted`, `TreeShardConsolidationGrainTests.Swap_repoints_every_donor_slot_onto_the_survivor` and `ShardRootGrainSplitTests.SetAsync_throws_StaleShardRouting_for_key_in_MovedAwaySlots_after_complete`. |
| `NoKeyLost` | The owner holds every write and delete acknowledged since the split, after the slot folds back. | Yes: `ShardConsolidationIntegrationTests.A_key_updated_after_a_split_keeps_its_new_value_when_the_slot_folds_back`, `ShardConsolidationIntegrationTests.A_key_deleted_and_reaped_after_a_split_stays_deleted_when_the_slot_folds_back` and `ShardConsolidationIntegrationTests.A_concurrent_writer_loses_no_write_across_a_fold`. |
| `NoResurrection` | No read through any map returns a version older than one acknowledged, including a deleted key. | Yes: `ShardConsolidationIntegrationTests.A_key_deleted_after_a_split_stays_deleted_when_the_slot_folds_back` and `ShardConsolidationIntegrationTests.Tombstones_and_expiring_entries_survive_a_fold`. |
| `AtomicOnOwner` | A fresh reader sees a saga's batch on both keys or on neither across a fold. | Yes: `ShardConsolidationIntegrationTests.A_saga_prepared_on_the_donor_before_a_fold_opens_stays_atomically_visible_after_the_swap` and `ShardConsolidationIntegrationTests.A_saga_prepared_on_the_donor_after_a_fold_opens_stays_atomically_visible_after_the_swap`. |
| `OwnerMonotonic` | A fresh reader's value for a key never moves backwards across a fold. | Yes: `ShardConsolidationIntegrationTests.A_concurrent_reader_observes_no_missing_key_at_any_instant_of_a_fold`. |
| `ScanShowsNoOldValue` | A scan shows no value older than one acknowledged, and no deleted key. One exception, for a key that is deleted on its owner: a row that an older build left on a shard that does not own the key, until a fold makes that shard the owner. | Yes: `AtomicWriteBackstopOriginalStampIntegrationTests.An_atomic_batch_on_a_split_source_leaves_no_row_on_the_shard_it_split_off` and `AtomicWriteBackstopOriginalStampIntegrationTests.A_scan_during_a_merge_does_not_show_a_batchs_value_that_was_replaced_before_it`. |
| `NoStrayRows` | A batch, a split and a fold leave no live row in view on a shard that neither owns its key nor is being given it. | Yes: `AtomicWriteBackstopOriginalStampIntegrationTests.An_atomic_batch_on_a_split_source_leaves_no_row_on_the_shard_it_split_off`. |
| `MigrationCompletes` | A split or fold that opened its window finishes. | Yes: `TreeShardConsolidationGrainTests.RunConsolidationPass_drives_a_fold_from_start_to_completion` and `ShardConsolidationIntegrationTests.Repeated_consolidation_folds_an_over_split_tree_back_down`. |
| `SagaCompletes` | A saga that started completes. | Yes: `CompensationContinuousReaderTests.Successful_saga_broadcasts_TxCommit_to_every_touched_shard`. |
| `RoutingConverges` | Eventually the registry's own map serves every key: the survivor reclaims a slot it once gave away, and a router addressed by an aliased tree's copy reads a map that serves it too. | Yes: `ShardConsolidationIntegrationTests.A_shard_split_away_and_then_folded_back_is_fully_readable_again`, `TreeShardConsolidationGrainTests.Swap_reclaims_on_the_survivor_after_the_final_drain_and_before_the_flip` and `ShardHealingAliasedTreeIntegrationTests.Healing_an_aliased_tree_keeps_the_copy_routing_map_in_line`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Over-approximation arguments

Each environment action is argued in its row. These deliberate
under-approximations are stated so that they are not mistaken for coverage:

- **One physical copy.** The resize, its undo and the registry's retention are
  the other modules'; a fold refuses while a resize holds migrations.
- **Two shards, one split, one fold.** A second fold in a row is covered by the
  starting state after the first of two, not by running both.
- **The drain imports the whole row.** Production's drains page through slots;
  for one key a page is the row, as long as the leaf is not dividing (see the gaps).
- **Stamps follow real time.** Every version's stamp is ordered as its write
  was, so the module cannot show a defect that needs an HLC inversion;
  `ShardOwnership` separates the two for the split's imports (#4564).

## Deliberate abstraction gaps

- **Compaction and prepared buckets.** Compaction does not check for a pending
  bucket. The module reaps a tombstone only when no undrained bucket for the
  key is on that shard and the saga that was deciding when it was written has
  completed (`young`): a bucket or a broadcast that outlives the grace period
  (a day by default) is a stranded saga, which `ShardOwnershipRetention`'s
  `NoStrandedBucket` rules out. `NoKeyLostCompactReapsYoungTombstone` shows the
  assumption is load-bearing.
  Production symbols: `BPlusLeafGrain.CompactTombstonesAsync`.
- **Compaction runs between migrations.** Reaping a tombstone that had aged out
  before a window opened is the same as reaping it just before; one that ages
  out inside a window needs a migration open for most of the grace period. The
  code does not rely on that: from its swap on, a migration keeps compaction off
  the shard it moves slots to until its source has finished (#6974).
  Production symbols: `TombstoneCompactionGrain`,
  `TombstoneCompactionGrain.HoldReceivingShardAsync`,
  `MigrationCompactionHold.TakeAsync`.
- **A lost bucket is lost when the terminal arrives.** A leaf that divides, or a
  receiving leaf that restarts, can lose a prepare earlier than that. A read that
  reaches the new leaf in between shows the key as it was before the batch. The
  module claims nothing about such a read (#6990).
  Production symbols: `BPlusLeafGrain.ApplyTxTerminalAsync`,
  `BPlusLeafGrain.IsForwardablePreparedValue`.
- **How often a value is passed on.** The saga passes a value on for at most five rounds.
  Then the broadcast fails, and the saga repeats it under the same transaction and stamps.
  The module has no limit. A shard of a build that predates #6991 does not name anyone, and
  the module has no such shard. With two migrations the loss of a value cannot be shown here:
  `ShardOwnershipAdmission` shows it, with a third shard. Pinned by
  `AtomicWriteGrainTests.A_batch_whose_slot_keeps_moving_is_retried_with_the_same_stamps`.
  Production symbols: `AtomicWriteGrain.BroadcastTerminalsAsync`,
  `AtomicWriteGrain.SendMovedValuesAsync`.
- **Rows are compared by stamp.** A migration's import onto a row the survivor
  wrote itself is refused whatever its stamp. A fallback value keeps the batch's
  own stamp and counts as imported, so the rule does not apply to it; one that a
  silo without those stamps stored can be refused an import. The range-delete
  module has the rule.
  Production symbols: `BPlusLeafGrain.MergeIntoStateAsync`,
  `BPlusLeafGrain.CollectBackstopOriginalStamps`.
- **A leaf that is dividing.** The module's shard has no leaves, so its clean-up knows what the donor
  holds. Production asks one leaf after the other. A dividing leaf declares its old range, but
  some of its rows are on its new leaf already, and the parent learns of that one only after the division.
  Taking the declared range for the answered one deleted acknowledged keys (#7098, never released).
  Now the comparison goes no further than to where the next leaf begins, and a key counts as absent
  only if no later leaf can have it. If both halves hold it, the newest row counts. If the chain
  does not tell, the key stays, also when its delete was forgotten: it can then read as alive again.
  A next leaf that does not say where it begins is no such doubt. No division made it, so it begins
  after the key. A prepare does not move with its key: it stays on the leaf that took it until its
  batch ends, so the last copy notes the prepares of every leaf it reads. The module [`FoldComparison`](RefinementFoldComparison.md)
  has these leaves. Pinned by
  `FoldOfADividingLeafIntegrationTests.Merge_of_a_shard_with_a_dividing_leaf_loses_no_key` and
  `TreeShardConsolidationGrainTests.Swap_keeps_a_key_when_the_donors_chain_does_not_say_where_it_is`.
  Production symbols: `TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync`,
  `TreeShardConsolidationGrain.DonorLookup`.
- **When the clean-up removes a row.** The module has no clock. Its clean-up spares a
  row only if it is the value of a batch that is still open: `OldRows`.
  Production has to ask, because a young row can be a value that a batch has just
  committed on the survivor first, after the owner lost its prepare in an earlier
  migration. The complete rules are in the table "The clean-up's rules" above.
  "Removed" there means a tombstone just above the row, so a batch that commits later wins
  over it. The row without the mark was written by the survivor itself before the
  seal, so it is older than the owner's delete. A batch's value behind the seal is
  marked if the commit carried it with its prepare's stamp, and so is the row of a
  forwarded prepare that kept its original stamp. A forwarded prepare without that
  stamp (of a replicated batch, or sent by an older routing tier) would leave an
  unmarked row, so a sealed survivor must not accept one. A batch can still
  leave an unmarked row there, and a prepare without its original stamp can meet an old row
  (#6996, #7001). Production tells them apart by time: a batch is taken to be open for one
  hour at most (`TreeShardConsolidationGrain.LongestOpenBatch`), unless the batch registry says that none is open once the donor
  is frozen (`TreeShardConsolidationGrain.OldRowCutoffTicks`, #7023). A fold waits up to 15 minutes, before the freeze, for the
  batches that were open when it began. The registry cannot tell on a tree that takes batches from another cluster, and once the
  donor is frozen the fold gives it three seconds to answer. Production takes a batch for ended when its coordinator has it
  forgotten (`TxRegistryGrain.ForgetAsync`), after the end has gone to each shard on record. A donor that is put on record after
  the last look gets no end from the coordinator; it still holds the prepare then, and that protects the row
  (`TreeShardConsolidationGrain.MayBeValueOf`). This module
  has none of those cases, because its clean-up knows a batch's value and its prepares carry
  their original stamp. `ShardOwnershipAdmission` has them.
  On a CRDT tree the mark does not tell a batch's row from the survivor's own. If the grace period is shorter than a batch takes to decide, the
  limit does not protect a value in a sealed slot. Pinned by
  `TreeShardConsolidationGrainTests.Swap_leaves_a_row_alone_that_is_too_young_for_its_delete_to_be_reaped`
  and `TreeShardConsolidationGrainTests.Swap_tombstones_a_row_older_than_the_donors_prepare`.
  Pinned as well by `TreeShardConsolidationGrainTests.Swap_tombstones_a_young_row_only_if_no_batch_is_open` and
  `ShardConsolidationIntegrationTests.A_value_of_a_batch_that_was_open_for_two_hours_survives_a_merge_between_its_two_ends`.
  Production symbols: `TreeShardConsolidationGrain.LongestOpenBatch`,
  `TreeShardConsolidationGrain.ReapCutoffTicks`,
  `TreeShardConsolidationGrain.OldRowCutoffTicks`,
  `TreeShardConsolidationGrain.HaveEarlierBatchesEndedAsync`,
  `TxRegistryGrain.GetOpenBatchesAsync`,
  `TxRegistryGrain.ForgetAsync`,
  `TreeShardConsolidationGrain.TreeMarksCommittedCopies`,
  `TreeShardConsolidationGrain.MayBeValueOf`.
- **A key replaced just before a fold opens, on an older build or in a CRDT tree.** A batch commits, one of its
  keys is deleted or written again, and a fold opens before the commit has reached the donor. The
  donor reports its newer row, so that the survivor is not sent the batch's value (#7002). A donor on
  a build that predates this does not report it. Nor does any donor for a change of a CRDT key, because
  the batch has no stamp for it to compare, and a live CRDT row can take the change in without a newer stamp.
  Then the survivor stores the value, and until the fold has copied the newer row a scan can show it, if the key
  was deleted; reads by key are right. The module has neither.
  `ScanShowsNoOldValueFoldReplacedValueSentOn` is that case.
  Production symbols: `ShardRootGrain.FindReplacedKeysAsync`,
  `TreeShardConsolidationGrain.DrainToEndAtomicallyAsync`.
- **Older builds.** A source shard on a build that predates #6991 does not report
  what it has given away, so the whole batch is sent as before and rows can be
  left behind. They are the module's `StrayV`, and the next fold removes them. Until
  then a scan can show such a row, with its old value, once its key is deleted on the
  owner; reads by key are right. `ScanShowsNoOldValue` allows exactly that. A check in
  the scan was tried and taken out again, because it slowed every scan (#6991).
  Production symbols: `ShardRootGrain.GetSplitForwardSlotsAsync`.
- **A sealed survivor refuses a prepare in the window.** In the module, a saga's
  prepare of a folding slot, forwarded to a survivor that still holds the slot
  sealed, or replayed there by the sweep, is refused until the survivor reclaims
  the slot, and the saga or the sweep retries. Production does that only for a
  prepare without its original stamp, as of a replicated batch, and while the
  donor, the survivor or the coordinator runs v10.6.0 or earlier. Otherwise the
  survivor takes the prepares of the one fold it has admitted
  (`ShardRootGrain.AdmitFoldAsync`, #6987), which `ShardOwnershipAdmission`
  models and this module does not. If the fold moves two of the saga's keys, each can wait for the other, until the
  saga gives its prepares up and rolls back: the module's `RollBack`. That is a loss of availability, not of safety (#6987), and
  `MigrationCompletes` and `SagaCompletes` hold under it.
  Production symbols: `ShardRootGrain.ThrowIfRejectedForKey`,
  `ShardRootGrain.IsAdmittedFoldPrepare`, `ShardRootGrain.AdmitFoldAsync`.
- **Repairing routing a pre-fix fold left behind.** A deployment that ran the
  healer before #6083 was fixed can hold a logical map that routes slots to a
  donor the fold retired on the alias target. The fixed protocol cannot reach
  that state, so the module does not start from it; the repair that adopts the
  alias target's map for those slots, run by the healing sweep and by a router
  whose refresh reads back the map a shard refused, is checked by
  `ShardHealingAliasedTreeIntegrationTests.Routing_a_pre_fix_fold_left_on_the_alias_target_is_repaired_by_the_next_read`
  and `ShardHealingAliasedTreeIntegrationTests.Routing_a_pre_fix_fold_left_on_the_alias_target_is_repaired_by_a_healing_sweep`.
  Production symbols: `AliasFoldRoutingRepair.RepairAsync`.
- **Repairing a copy's row a post-#6083 fold left behind.** Between the #6083
  and #6089 fixes a fold committed onto the logical row only, leaving the
  copy's own row behind. The fixed protocol mirrors every commit, so the module
  does not start from that state; the same repair brings the copy's row back
  into line from the logical row, from the healing sweep and from a forced
  refresh through the copy, and is checked by
  `ShardHealingAliasedTreeIntegrationTests.A_copy_routing_map_a_fold_left_behind_is_repaired_by_a_forced_refresh_through_the_copy`.
  Production symbols: `AliasFoldRoutingRepair.RepairAsync`, `LatticeGrain.GetRoutingAsync`.
- **An alias set and removed while a fold copies.** A fold notes itself on the shard map
  before its last copy (`LatticeRegistryGrain.NoteFoldAsync`, #6978), so that a survivor's
  leaf which restarts keeps the rows it was given. `LatticeRegistryGrain.SetAliasAsync` and
  `LatticeRegistryGrain.RemoveAliasAsync` build the map they publish from its slots and
  version, without the note. If an operator sets an alias on the tree and removes it again
  while one of its folds is in that copy, and a leaf of the survivor restarts before the
  fold changes the map, that leaf drops the copied rows. The module has no leaf restarts and
  no aliases. By reading, not reproduced.
  Production symbols: `LatticeRegistryGrain.NoteFoldAsync`,
  `LatticeRegistryGrain.SetAliasAsync`, `LatticeRegistryGrain.RemoveAliasAsync`.
- **A bare alias records no owner.** The refusal recognises an alias target by
  the `TreeRegistryEntry.DerivedFrom` owner that resize, shadow-cutover restore
  and schema remediation stamp. A bare `ILatticeRegistry.SetAliasAsync` onto an
  independent tree records none, so a coordinator keyed by that tree's own id
  is admitted; that tree is a live tree under its own name, not a copy.
  Production symbols: `ShardMapCommitFence.IsAliasTarget`, `TreeRegistryEntry.DerivedFrom`,
  `ILatticeRegistry.SetAliasAsync`.
- **A leaf that divides under a range delete.** The donor mirrors a range
  delete's tombstones from the leaf its walk has just left. If that leaf divided
  while the delete was being logged, and the walk ends there because the leaf
  had reported a key past the range before it divided, the rows that moved to
  the new leaf are tombstoned and not mirrored. A scan can show them until the
  final drain; the state after the fold is right. The module has no leaves. By
  reading, not reproduced (#6981).
  Production symbols: `ShardRootGrain.MirrorRangeDeleteToFoldSurvivorAsync`,
  `RangeDeleteResult.PastRange`.
- **Time.** No timers or deadlines beyond the compaction guards above.
  No production symbol: the gap is the model's absence of time, not a production
  mechanism.

## Territory owned by other open issues

No open issue currently owns a claim here. The section stays, empty of owners,
so a later census can see the question was asked; re-populate it when an open
issue next takes ownership of a claim made here.
