# Refinement note: leaf split link to production

This note maps [`SplitLink.tla`](SplitLink.tla) - a leaf split completing on the donor,
the shard root recording and applying the child link, and a root crash between them -
to the Orleans.Lattice code that plays each role. Like the other refinement notes it
is a documented mapping, not a refinement proof; the gates check its names, detectors
and coverage, and none checks its claims.

The model exists because of issue #4795. Before the fix, `BPlusLeafGrain.CompleteSplitAsync`
cleared `SplitInFlight` and handed the split result back in memory; only the shard
root persisted the link intent, afterwards. A root-only crash in that window left a
populated, chained sibling no parent routed to. The model specifies the fixed
ordering, with a durable marker on the donor.

Issue #5847 made the division asynchronous by default (`LatticeOptions.AsyncLeafSplitCompletion`,
the `AsyncCompletion` constant). A write that leaves a leaf over capacity only
requests the division (`BPlusLeafGrain.TryRequestSplitCompletion`) and is
acknowledged; the leaf divides on an interleaving turn of its own
(`BPlusLeafGrain.RunSplitCompletionAsync`) and hands the result to the shard root
itself (`BPlusLeafGrain.LinkDivisionFromDonorAsync`, calling
`ShardRootGrain.LinkLeafSplitFromDonorAsync`). No caller holds the result, so the
donor's re-drive from its marker is the link's only driver, and
`SplitCompletesWithoutWrite` states that a requested division completes and links
with no further write. The base configuration checks that design; the `Inline`
variant (`SplitLink.Inline.cfg`) checks the division run inside the triggering
write, which `AsyncLeafSplitCompletion = false` keeps.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `rowsD`, `rowsS` | Rows held by the donor and by the new sibling | The donor leaf's and the new sibling leaf's persisted entries. |
| `acked` | Acknowledged writes | Writes whose `BPlusLeafGrain.SetAsync` completed. |
| `phase` | The donor's split progress | `LeafNodeState.SplitInFlight` and the split fields: `"idle"`, `"intent"` (split recorded), `"moving"` (sibling chained, rows transferring) and `"done"` (`SplitInFlight` cleared). |
| `born`, `chained` | The sibling exists, and the donor's next-sibling link names it | The sibling leaf's first persist and the donor's `NextSibling` update inside `BPlusLeafGrain.CompleteSplitAsync`. |
| `held` | The shard root holds the split result in memory | The `SplitResult` a write returns up to `ShardRootGrain.LinkSplitLockedAsync` when the division runs inline; lost when the root activation is lost. An asynchronous division is never held by a caller, so `FinishSplit` leaves it false. |
| `pending` | A durable link intent at the root | The `PendingChildLink` the root persists in `ShardRootGrain.RecordPendingChildLinksAsync`. |
| `linked` | The parent routes to the sibling | The parent's child list after the link is applied. |
| `marker` | The donor's durable unacknowledged-split marker | `LeafNodeState.UnlinkedSplitSiblingId` and `UnlinkedSplitKey`. |
| `drive` | A division is requested of the donor and its own turn has not yet finished with it | The leaf's armed or running completion turn (`BPlusLeafGrain._splitCompletion`, the single-flight latch) and `BPlusLeafGrain._splitCompletionRequested`. Always false when `AsyncCompletion` is false. |
| `crashes` | Environment budget | A modelling device only. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(k)` | A write is acknowledged and lands on the donor, or on the sibling once linked | `BPlusLeafGrain.SetAsync` routed by the parent. | Yes: `BPlusLeafGrainTests.Recovery_applies_write_locally_when_key_below_split_key` and `BPlusLeafGrainTests.Recovery_forwards_write_to_sibling_when_key_at_or_above_split_key`. |
| `Request` | A write, a merge import or an activation asks the donor to divide (asynchronous completion only) | `BPlusLeafGrain.TryRequestSplitCompletion`, reached from the over-capacity tail of every write path (`BPlusLeafGrain.SplitOrRequestCompletionAsync`) and from `BPlusLeafGrain.RequestSplitCompletionOnActivation`; one turn is armed per activation and a request while it is armed only re-requests. | Yes: `BPlusLeafGrainTests.SetAsync_over_capacity_is_acknowledged_before_the_leaf_divides`, `BPlusLeafGrainTests.SetManyAsync_over_capacity_is_acknowledged_before_the_leaf_divides`, `BPlusLeafGrainTests.SetAsync_while_a_division_is_requested_re_requests_rather_than_scheduling_another` and `BPlusLeafGrainTests.OnActivateAsync_with_an_unlinked_division_links_it_with_no_write`. |
| `NothingToDo` | The donor's turn finds the leaf back under capacity and nothing to link, and ends | `BPlusLeafGrain.CompleteSplitPassAsync` returning nothing to do, which ends `BPlusLeafGrain.RunSplitCompletionAsync` without re-arming. | Yes: `BPlusLeafGrainTests.SetAsync_over_capacity_divides_and_links_on_the_leafs_own_turn_with_no_further_write` and `BPlusLeafGrainTests.SetAsync_while_a_division_is_requested_re_requests_rather_than_scheduling_another`. |
| `Decline` | The donor's turn declines to start the division (the #5706 drain, or a contended split gate) and keeps the request | `BPlusLeafGrain.CompleteSplitPassAsync` returning declined, which re-arms the turn after `BPlusLeafGrain.NextSplitCompletionBackoff`. | Yes: `BPlusLeafGrainTests.SetAsync_over_capacity_whose_division_declines_is_re_driven_after_a_back_off`. |
| `SplitIntent` | The donor records the split | `BPlusLeafGrain.SplitAsync` sets `SplitInFlight`. Asynchronously it is reached only from the donor's own turn (`BPlusLeafGrain.CompleteSplitPassAsync`), never from a write. | Yes: `BPlusLeafGrainTests.SetAsync_returns_split_result_when_state_has_in_progress_split` and `BPlusLeafGrainTests.SetAsync_over_capacity_divides_and_links_on_the_leafs_own_turn_with_no_further_write`. |
| `Birth` | The sibling is persisted | `BPlusLeafGrain.CompleteSplitAsync` creates the sibling. | Yes: `BPlusLeafGrainTests.Recovery_reuses_persisted_sibling_id` and `BPlusLeafGrainTests.Split_stamps_sibling_key_range_with_split_key_and_inherited_high`. |
| `Chain` | The donor's next-sibling link names the sibling | `BPlusLeafGrain.CompleteSplitAsync` narrows the donor. | Yes: `BPlusLeafGrainTests.Split_recovery_sets_new_sibling_PrevSibling_to_this_leaf` and `BPlusLeafGrainTests.Split_recovery_updates_old_next_PrevSibling_to_new_sibling`. |
| `MoveRow(k)` | Rows at or above the split key move to the sibling | `BPlusLeafGrain.CompleteSplitAsync` row transfer. | Yes: `BPlusLeafGrainTests.Recovery_trims_entries_from_original_leaf` and `BPlusLeafGrainTests.Recovery_preserves_tombstones_in_right_half`. |
| `FinishSplit` | The donor clears `SplitInFlight`, sets the marker and returns the result | `BPlusLeafGrain.CompleteSplitAsync` persists `UnlinkedSplitSiblingId` before returning, and names itself in `SplitResult.Donor`. Inline the result goes up the write to the root (`held`); asynchronously it goes to the donor's own turn, and the write that requested it has already returned. | Yes: `BPlusLeafGrainTests.Completed_split_result_names_its_donor_for_the_acknowledgement`, `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling` and `BPlusLeafGrainTests.SetAsync_over_capacity_is_acknowledged_before_the_leaf_divides`. |
| `RecordPending` | The root persists the link intent | `ShardRootGrain.RecordPendingChildLinksAsync`. | Yes: `ShardRootGrainSplitLinkTests.The_link_intent_is_persisted_before_the_parent_is_asked_to_accept`. |
| `Acknowledge` | The root retires the donor's marker once the intent is durable | `ShardRootGrain.AcknowledgeRecordedSplitsAsync` calls `IBPlusLeafGrain.AcknowledgeSplitLinkRecordedAsync`, best effort, after the intent is recorded. | Yes: `ShardRootGrainSplitLinkTests.A_recorded_leaf_split_acknowledges_the_link_to_its_donor`, `ShardRootGrainSplitLinkTests.A_failed_acknowledgement_does_not_fail_the_write` and `BPlusLeafGrainTests.Acknowledging_the_recorded_link_retires_the_marker_so_later_writes_do_not_resurface`. |
| `Resurface` | A donor recovery entry point hands a still-marked result back to the root | `BPlusLeafGrain.NeedsSplitRecovery` and `UnlinkedSplitResult`, used by the recovery guards. Asynchronously the donor's own turn is the driver: `BPlusLeafGrain.CompleteSplitPassAsync` hands a marked result to `BPlusLeafGrain.LinkDivisionFromDonorAsync`, and a write leaves a marked result alone while that turn is armed (`BPlusLeafGrain.RecoverSplitForWriteAsync`). | Yes: `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling`, `BPlusLeafGrainTests.Acknowledging_a_different_sibling_keeps_the_marker`, `BPlusLeafGrainTests.SetAsync_does_not_resurface_a_division_whose_refused_link_the_leaf_is_re_driving` and `BPlusLeafGrainTests.OnActivateAsync_with_an_unlinked_division_links_it_with_no_write`. |
| `Link` | The root applies the link to the parent | `ShardRootGrain.LinkSplitLockedAsync`; re-applying a result is idempotent (`AcceptSplitCoreAsync`). A donor-driven link reaches it through `ShardRootGrain.LinkLeafSplitFromDonorAsync`, which waits for the link gate rather than deferring to a later root operation. | Yes: `ShardRootGrainSplitLinkTests.A_leaf_split_is_linked_under_the_parent_a_fresh_descent_finds` and `LeafSplitPointReadWindowIntegrationTests.Point_reads_while_a_division_is_held_return_every_acknowledged_value`. |
| `Crash` | The root loses its in-memory result | Loss of the `ShardRootGrain` activation. | Yes: `ShardRootGrainSplitLinkTests.A_link_that_faults_stays_recorded_and_the_next_operation_redelivers_it` and `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `NoKeyLostOrDuplicated` | A split neither loses nor duplicates an acknowledged key. | Yes: `BPlusLeafGrainTests.Recovery_trims_entries_from_original_leaf` and `BPlusLeafGrainTests.Recovery_preserves_tombstones_in_right_half`. |
| `LinkObligationDurable` | A completed, unlinked split is always recorded durably, by the root's link intent or the donor's marker. | Yes: `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling`. |
| `IntentOnlyForCompleteSplit` | The root records a link intent only for a completed split. | Yes: `BPlusLeafGrainTests.Split_flushes_source_state_before_returning_SplitResult`. |
| `LinkedClearsIntent` | A linked sibling carries no pending intent. | Yes: `ShardRootGrainSplitLinkTests.A_recorded_leaf_split_acknowledges_the_link_to_its_donor`. |
| `ChainedImpliesBorn` | The donor never chains to a sibling that does not exist. | Yes: `BPlusLeafGrainTests.Split_recovery_sets_new_sibling_PrevSibling_to_this_leaf`. |
| `BornImpliesIntent` | A sibling is born only for a recorded split. | Yes: `BPlusLeafGrainTests.Recovery_reuses_persisted_sibling_id`. |
| `SplitEventuallyLinked` | A completed split is eventually linked into the parent, whatever the root loses. | Yes: `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling` and `ShardRootGrainSplitLinkTests.A_recorded_leaf_split_acknowledges_the_link_to_its_donor`. |
| `SplitCompletesWithoutWrite` | A division a write requested completes and is linked with no further write: the donor's turn starts it, re-drives a decline or a refused link after a back-off, and re-drives an unfinished division on activation. | Yes: `BPlusLeafGrainTests.SetAsync_over_capacity_divides_and_links_on_the_leafs_own_turn_with_no_further_write`, `BPlusLeafGrainTests.SetAsync_over_capacity_whose_division_declines_is_re_driven_after_a_back_off`, `BPlusLeafGrainTests.OnActivateAsync_with_an_unlinked_division_links_it_with_no_write` and `LeafSplitPointReadWindowIntegrationTests.Point_reads_while_a_division_is_held_return_every_acknowledged_value`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `SplitOnlyOfNonEmptyLeaf` | A guard that keeps the abstract split from being vacuous; production splits are triggered by a size threshold, which the model does not represent. |
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Defect mutations whose fixes have landed

| Mutation | Behaviour it reproduced | Issue | Detectors |
|----------|-------------------------|-------|-----------|
| `LinkObligationDurableNoMarker` | The donor completes a split with no durable record, so a root crash strands the sibling. | #4795 | `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling`, proven red with the marker disabled. |
| `SplitCompletesWithoutWriteLeftToNextWrite` | A requested division is started only by a later write, which may never come. | #5847 | `BPlusLeafGrainTests.SetAsync_over_capacity_divides_and_links_on_the_leafs_own_turn_with_no_further_write`, proven red with the request declined. |
| `SplitCompletesWithoutWriteDeclineDropped` | A division the donor's turn declines to start is dropped instead of re-driven. | #5847 | `BPlusLeafGrainTests.SetAsync_over_capacity_whose_division_declines_is_re_driven_after_a_back_off`, proven red with the re-arm removed. |
| `SplitCompletesWithoutWriteNothingToDoWithRows` | A pass treats a leaf that still holds rows to divide as having nothing to do and retires the request. | #5847 | `BPlusLeafGrainTests.SetAsync_over_capacity_whose_division_declines_is_re_driven_after_a_back_off`, proven red with a declined pass retiring its request. |
| `BornImpliesIntentRequestRestartsDivision` | Single-flight lost: a request made while a division is outstanding starts it afresh. | #5847 | `BPlusLeafGrainTests.SetAsync_while_a_division_is_requested_re_requests_rather_than_scheduling_another`, proven red with a request arming a second turn. |
| `SplitEventuallyLinkedAsyncWithoutRedrive` | An asynchronously completed division is handed to the root only by a later call's recovery, so with no further call it is never linked. | #5847 | `BPlusLeafGrainTests.OnActivateAsync_with_an_unlinked_division_links_it_with_no_write`, proven red with the activation request removed. |

## Deliberate abstraction gaps

- **One split, one sibling, one key boundary.** Multiple concurrent splits, cascading
  splits and the parent's own splits are not modelled.
  No production symbol: the gap bounds the checked instance; it is not a
  production mechanism.
- **Root-level splits.** A split of the root leaf is covered by `PendingPromotion`, and
  its marker re-surfaces later; the model does not distinguish it.
  No production symbol: the root split is distinguished only by the model's
  promotion marker, which the note's tables map.
- **Idempotent re-link.** The model lets `Link` run once; production tolerates a
  re-surfaced result being applied again.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **Reads and conditional writes on moved keys.** The model routes a key to the
  donor or the sibling by the link state alone and has no read action. In
  production the parent still routes a moved key to the donor until the link, and
  the donor no longer holds it; inline, the root turn carrying the division held
  reads off the moved range, and asynchronously the donor moves the operation right
  to the leaf that holds the key, and the shard's read-through cache delegates such
  a miss to the donor. Pinned by
  `LeafSplitPointReadWindowIntegrationTests.Point_reads_while_a_division_is_held_return_every_acknowledged_value`
  and
  `LeafSplitPointReadWindowIntegrationTests.Conditional_writes_while_a_division_is_held_decide_against_the_moved_value`.
  Production symbols: `BPlusLeafGrain.TryResolveMovedKeyTarget`, `LeafCacheGrain.MayHaveMovedFromPrimary`.
