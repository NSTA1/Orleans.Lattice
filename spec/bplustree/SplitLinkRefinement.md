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

Issues #5847 and #6942 take a division off the latency of the write that made it due
(`LatticeOptions.AsyncLeafSplitCompletion`, on by default; the
`AsyncCompletion` constant). A point write that leaves a leaf over capacity
offers the division to its shard root (`BPlusLeafGrain.TryRequestDivisionAsync`, calling
`ShardRootGrain.RequestLeafDivisionAsync`), and so does a batch write on a tree with
`LatticeOptions.AsyncBatchLeafSplitCompletion` on; by default a batch write divides
inline. The root takes a batch write's always, and a
point write's only while it has another write in flight
(`ShardRootGrain.ShouldDeferLeafDivision`), unless a serial operation is active or it
already holds `ShardRootGrain.MaxLeafDivisionRuns` divisions; the write is
then acknowledged and the root has the leaf divide and links the result
(`ShardRootGrain.RunLeafDivisionAsync`), holding it as it holds one a write
returns. A declined write divides inline, as before. So in the base configuration a division starts either inside a write,
which is not fair, or on the root's drive, which is, and `SplitCompletesWithoutWrite`
states that a division the root has taken completes and links with no further
write. The `Inline` variant (`SplitLink.Inline.cfg`) checks every division run
inside the triggering write, which `AsyncLeafSplitCompletion = false` keeps.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `rowsD`, `rowsS` | Rows held by the donor and by the new sibling | The donor leaf's and the new sibling leaf's persisted entries. |
| `acked` | Acknowledged writes | Writes whose `BPlusLeafGrain.SetAsync` completed. |
| `phase` | The donor's split progress | `LeafNodeState.SplitInFlight` and the split fields: `"idle"`, `"intent"` (split recorded), `"moving"` (sibling chained, rows transferring) and `"done"` (`SplitInFlight` cleared). |
| `born`, `chained` | The sibling exists, and the donor's next-sibling link names it | The sibling leaf's first persist and the donor's `NextSibling` update inside `BPlusLeafGrain.CompleteSplitAsync`. |
| `held` | The shard root holds the split result in memory | The `SplitResult` that reaches `ShardRootGrain.LinkSplitLockedAsync`: returned up the triggering write when the division runs inline, or returned to `ShardRootGrain.RunLeafDivisionAsync` when the root drives it. Lost when the root activation is lost. |
| `pending` | A durable link intent at the root | The `PendingChildLink` the root persists in `ShardRootGrain.RecordPendingChildLinksAsync`. |
| `linked` | The parent routes to the sibling | The parent's child list after the link is applied. |
| `marker` | The donor's durable unacknowledged-split marker | `LeafNodeState.UnlinkedSplitSiblingId` and `UnlinkedSplitKey`. |
| `drive` | The shard root has taken the division and has not yet finished with it | `BPlusLeafGrain._divisionRequested`, with the leaf's armed watchdog (`BPlusLeafGrain._divisionWatchdog`), and the root's registration (`ShardRootGrain._leafDivisions`). Always false when `AsyncCompletion` is false. |
| `crashes` | Environment budget | A modelling device only. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(k)` | A write is acknowledged and lands on the donor, or on the sibling once linked | `BPlusLeafGrain.SetAsync` routed by the parent. | Yes: `BPlusLeafGrainTests.Recovery_applies_write_locally_when_key_below_split_key` and `BPlusLeafGrainTests.Recovery_forwards_write_to_sibling_when_key_at_or_above_split_key`. |
| `Request` | The shard root takes a division (asynchronous completion only): from a batch write or a point write under concurrent load, the donor's re-request after a back-off, an activation that found durable split state, or a division whose report was lost with its write | `ShardRootGrain.RequestLeafDivisionAsync`, reached from the over-capacity tail of the point-write and batch-write paths (`BPlusLeafGrain.SplitOrRequestCompletionAsync` through `BPlusLeafGrain.TryRequestDivisionAsync`; a batch write reaches it only with `AsyncBatchLeafSplitCompletion` on, and merge writes divide inline), from `BPlusLeafGrain.RunDivisionWatchdogAsync`, which `BPlusLeafGrain.WatchUnreportedDivision` also arms when a batch write fails with a division it has yet to report (#7072), and from `BPlusLeafGrain.RequestDivisionOnActivation`. A write's offer is taken only under `ShardRootGrain.ShouldDeferLeafDivision`, and any offer only below the root's cap (`ShardRootGrain.MaxLeafDivisionRuns`); declined, the write divides inline and no request is outstanding, and a refused re-request stands and is retried after a back-off, without counting towards `BPlusLeafGrain.MaxDivisionWatchdogRequests`. One request is outstanding per leaf; a write that finds the leaf at twice its capacity divides it inline all the same (`BPlusLeafGrain.IsLeafAtTwiceCapacity`) unless the split gate is held, which the model's inline start covers. | Yes: `BPlusLeafGrainTests.SetAsync_over_capacity_registers_the_division_with_the_shard_root_and_does_not_divide`, `BPlusLeafGrainTests.SetManyAsync_over_capacity_offers_the_division_to_the_shard_root_and_does_not_divide`, `BPlusLeafGrainTests.SetManyAsync_without_batch_completion_divides_inline_and_a_point_write_still_offers`, `BPlusLeafGrainTests.SetAsync_while_a_division_is_requested_does_not_request_it_again`, `BPlusLeafGrainTests.SetAsync_divides_inline_when_the_shard_root_declines_the_division`, `BPlusLeafGrainTests.SetManyAsync_divides_inline_when_the_shard_root_declines_the_division`, `BPlusLeafGrainTests.A_write_that_finds_its_leaf_at_twice_its_capacity_divides_inline_with_a_request_outstanding`, `BPlusLeafGrainTests.A_write_that_finds_its_leaf_at_twice_its_capacity_does_not_wait_for_a_division_under_way`, `BPlusLeafGrainTests.An_unlinked_division_refused_at_the_cap_past_the_request_limit_is_linked_once_a_slot_frees`, `BPlusLeafGrainTests.OnActivateAsync_with_an_unlinked_division_requests_it_of_the_shard_root_with_no_write`, `BPlusLeafGrainTests.A_division_whose_report_is_lost_with_its_write_is_linked_with_no_further_write`, `BPlusLeafGrainTests.A_division_that_a_batch_reports_or_is_running_is_not_requested_of_the_shard_root` and `LeafSplitPointReadWindowIntegrationTests.A_lone_writer_divides_inline_with_asynchronous_completion_on`. |
| `NothingToDo` | The root's drive finds the leaf back under capacity and nothing to link, and the request is retired | `BPlusLeafGrain.CompleteRequestedDivisionAsync` returning nothing with no division work left, which clears the request (`BPlusLeafGrain.ClearDivisionRequest`) and ends `ShardRootGrain.RunLeafDivisionAsync`. | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_divides_the_leaf_and_returns_the_division_for_the_shard_root_to_link`. |
| `Decline` | The root's drive finds the donor declining to start the division (the #5706 drain, or a contended split gate) and the request is kept | `BPlusLeafGrain.CompleteRequestedDivisionAsync` returning nothing with division work left, which keeps the request; `BPlusLeafGrain.RunDivisionWatchdogAsync` re-requests it after a back-off. | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it`. |
| `SplitIntent` | The donor records the split | `BPlusLeafGrain.SplitAsync` sets `SplitInFlight`, reached inside a write (`BPlusLeafGrain.SplitIfNeededUnderGateAsync`) or on the root's drive (`BPlusLeafGrain.CompleteRequestedDivisionAsync`). | Yes: `BPlusLeafGrainTests.SetAsync_returns_split_result_when_state_has_in_progress_split` and `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_divides_the_leaf_and_returns_the_division_for_the_shard_root_to_link`. |
| `Birth` | The sibling is persisted | `BPlusLeafGrain.CompleteSplitAsync` creates the sibling. | Yes: `BPlusLeafGrainTests.Recovery_reuses_persisted_sibling_id` and `BPlusLeafGrainTests.Split_stamps_sibling_key_range_with_split_key_and_inherited_high`. |
| `Chain` | The donor's next-sibling link names the sibling | `BPlusLeafGrain.CompleteSplitAsync` narrows the donor. | Yes: `BPlusLeafGrainTests.Split_recovery_sets_new_sibling_PrevSibling_to_this_leaf` and `BPlusLeafGrainTests.Split_recovery_updates_old_next_PrevSibling_to_new_sibling`. |
| `MoveRow(k)` | Rows at or above the split key move to the sibling | `BPlusLeafGrain.CompleteSplitAsync` row transfer. | Yes: `BPlusLeafGrainTests.Recovery_trims_entries_from_original_leaf` and `BPlusLeafGrainTests.Recovery_preserves_tombstones_in_right_half`. |
| `FinishSplit` | The donor clears `SplitInFlight`, sets the marker and returns the result to the root that drove it | `BPlusLeafGrain.CompleteSplitAsync` persists `UnlinkedSplitSiblingId` before returning, and names itself in `SplitResult.Donor`. The result goes up the write to the root inline, or back to `ShardRootGrain.RunLeafDivisionAsync` when the root drives the division; either way the root holds it (`held`). | Yes: `BPlusLeafGrainTests.Completed_split_result_names_its_donor_for_the_acknowledgement`, `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling` and `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_divides_the_leaf_and_returns_the_division_for_the_shard_root_to_link`. |
| `RecordPending` | The root persists the link intent | `ShardRootGrain.RecordPendingChildLinksAsync`. | Yes: `ShardRootGrainSplitLinkTests.The_link_intent_is_persisted_before_the_parent_is_asked_to_accept`. |
| `Acknowledge` | The root retires the donor's marker once the intent is durable | `ShardRootGrain.AcknowledgeRecordedSplitsAsync` calls `IBPlusLeafGrain.AcknowledgeSplitLinkRecordedAsync`, best effort, after the intent is recorded. | Yes: `ShardRootGrainSplitLinkTests.A_recorded_leaf_split_acknowledges_the_link_to_its_donor`, `ShardRootGrainSplitLinkTests.A_failed_acknowledgement_does_not_fail_the_write` and `BPlusLeafGrainTests.Acknowledging_the_recorded_link_retires_the_marker_so_later_writes_do_not_resurface`. |
| `Resurface` | A still-marked result is handed back to the root | `BPlusLeafGrain.NeedsSplitRecovery` and `UnlinkedSplitResult`: a later call's recovery guard hands it back, or, while the root drives the division, its next pass does (`BPlusLeafGrain.CompleteRequestedDivisionAsync`), and a write leaves it to that pass (`BPlusLeafGrain.RecoverSplitForWriteAsync`) unless the root has refused the request for want of room. | Yes: `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling`, `BPlusLeafGrainTests.Acknowledging_a_different_sibling_keeps_the_marker`, `BPlusLeafGrainTests.SetAsync_leaves_an_unlinked_division_the_shard_root_is_driving_to_the_shard_root`, `BPlusLeafGrainTests.A_write_hands_back_an_unlinked_division_the_shard_root_has_refused`, `ShardRootGrainSplitLinkTests.A_division_linked_by_a_write_and_by_a_run_at_once_is_linked_once` and `BPlusLeafGrainTests.OnActivateAsync_with_an_unlinked_division_requests_it_of_the_shard_root_with_no_write`. |
| `Link` | The root applies the link to the parent | `ShardRootGrain.LinkSplitLockedAsync`; re-applying a result to a parent that has not divided since is idempotent (`BPlusInternalGrain.AcceptSplitCoreAsync`). The link never depends on the sibling's digest: the read that lets the parent persist both together is best effort (`BPlusInternalGrain.TryPullNewChildDigestAsync`), and the seed that follows a redelivered link is contained (`BPlusInternalGrain.ReseedRedeliveredChildAsync`). A root-driven division reaches it through `ShardRootGrain.PromoteRootAsync` from `ShardRootGrain.RunLeafDivisionAsync`. | Yes: `ShardRootGrainSplitLinkTests.A_leaf_split_is_linked_under_the_parent_a_fresh_descent_finds`, `ShardRootGrainSplitLinkTests.A_batch_writes_division_is_linked_and_its_donor_acknowledged`, `LeafSplitPointReadWindowIntegrationTests.Point_reads_while_a_division_is_held_return_every_acknowledged_value`, `BPlusInternalGrainTests.AcceptSplit_links_a_child_whose_digest_pull_faults_or_never_answers` and `BPlusInternalGrainTests.AcceptSplit_redelivery_succeeds_while_the_linked_child_is_unavailable`. |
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
| `SplitCompletesWithoutWrite` | A division the shard root has taken completes and is linked with no further write: the root's drive starts it, the leaf re-requests a decline or a lost division after a back-off, and an activation requests an unfinished division. | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it`, `BPlusLeafGrainTests.OnActivateAsync_with_an_unlinked_division_requests_it_of_the_shard_root_with_no_write` and `LeafSplitPointReadWindowIntegrationTests.Point_reads_while_a_division_is_held_return_every_acknowledged_value`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `SplitOnlyOfNonEmptyLeaf` | A guard that keeps the abstract split from being vacuous; production splits are triggered by a size threshold, which the model does not represent. |
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Defect mutations whose fixes have landed

| Mutation | Behaviour it reproduced | Issue | Detectors |
|----------|-------------------------|-------|-----------|
| `LinkObligationDurableNoMarker` | The donor completes a split with no durable record, so a root crash strands the sibling. | #4795 | `BPlusLeafGrainTests.Set_after_a_lost_split_result_resurfaces_the_unlinked_sibling`, proven red with the marker disabled. |
| `SplitCompletesWithoutWriteLeftToNextWrite` | A division the root has taken is started only by a later write, which may never come. | #5847 | `BPlusLeafGrainTests.SetAsync_over_capacity_registers_the_division_with_the_shard_root_and_does_not_divide`, proven red with the write never offering its division. |
| `SplitCompletesWithoutWriteDeclineDropped` | A division the donor declines to start is dropped instead of re-requested. | #5847 | `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it`, proven red with the watchdog's re-arm removed. |
| `SplitCompletesWithoutWriteNothingToDoWithRows` | A pass treats a leaf that still holds rows to divide as having nothing to do and retires the request. | #5847 | `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it`, proven red with the watchdog's re-arm removed. |
| `BornImpliesIntentRequestRestartsDivision` | Single-flight lost: a request made while a division is outstanding starts it afresh. | #5847 | `BPlusLeafGrainTests.SetAsync_while_a_division_is_requested_does_not_request_it_again`, proven red with the single-flight check removed. |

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
  re-surfaced result being applied again. If the parent has divided since, with the
  sibling as the first child of its new half, that half keeps the sibling without a
  key, and has to recognise it by more than its key (#7127). The model has no such
  parent.
  Production symbols: `BPlusInternalGrain.AcceptSplitCoreAsync`.
- **Why a division is deferred.** The model leaves the choice between an inline and
  a root-driven start nondeterministic. Production takes a batch write's
  division off the write only with `AsyncBatchLeafSplitCompletion` on, and a point
  write's only while the shard root has another write in flight. Either divides inline while a serial operation is active, while a
  deactivation is pending, while the shard root holds as many divisions as it will,
  or when the leaf is at twice its capacity. A merge write never offers its division:
  the shard root runs a merge as a serial operation, during which it takes none. Nor
  does a typed CRDT write, for the same reason.
  Pinned by
  `LeafSplitPointReadWindowIntegrationTests.A_lone_writer_divides_inline_with_asynchronous_completion_on`,
  `BPlusLeafGrainTests.SetAsync_divides_inline_when_the_shard_root_declines_the_division`,
  `ShardRootGrainSplitLinkTests.A_lone_batch_write_is_relieved_of_its_division_and_a_lone_point_write_is_not`,
  `ShardRootGrainSplitLinkTests.A_shard_root_at_its_cap_declines_a_division_until_a_run_finishes`
  and `BPlusLeafGrainTests.MergeManyAsync_over_capacity_divides_inline_without_offering_the_division`.
  Production symbols: `ShardRootGrain.ShouldDeferLeafDivision`, `ShardRootGrain.MaxLeafDivisionRuns`, `BPlusLeafGrain.TryRequestDivisionAsync`, `BPlusLeafGrain.SplitOrRequestCompletionAsync`.
- **Reads, scans and topology operations during a division.** The model routes a
  key to the donor or the sibling by the link state alone and has no read or
  topology action. In production the parent still routes a moved key to the donor
  until the link, and the donor no longer holds it. A division a point write carries,
  or one the shard root drives, holds every serial operation off until it finishes,
  so scans, counts, statistics, conditional writes and every topology change wait for
  it. By-key reads wait for a point write's division and not for one the shard root
  drives (#6958, `ShardRootGrain.RunsBesideLeafDivision`). A run
  of root-driven divisions yields to a waiting serial operation, but only once the
  division it completed is linked. A division a batch write carries itself, as
  it does by default, holds none of them off, so they run beside it.
  By-key calls are correct beside either because the leaf answers them (#6951). A read looks
  at the donor's own rows first, a tombstone being an answer, and a miss goes to the
  leaf the key moved to, once the chain names it
  (`BPlusLeafGrain.TryResolveMovedReadTarget`). `GetOrSet` and `SetIfVersion` finish
  the division and then go whole to the leaf that covers the key, so the leaf that
  commits is the one that decides (`BPlusLeafGrain.ResolveConditionalWriteLeafAsync`).
  A typed CRDT write does the same, so its delta is folded into the key's full state
  and never into an empty row (#6965). It asks again after its append, because a
  division does not wait for a write admitted while it is waiting for earlier ones
  (`BPlusLeafGrain.HasMovedRight`).
  The leaf cache passes on a miss at or above the published split key, or the leaf's
  upper bound: while a parent node's own division is being linked, a key can be routed
  to a leaf that ends below it (#6977). [`DivisionReads.tla`](DivisionReads.tla) models
  these reads and conditional writes. For a scan or
  a count, the donor answers for the whole range it still declares, its own rows first
  and then the sibling's (`BPlusLeafGrain.TryGetMovingHalf`), and a reverse scan checks
  a leaf it reached by a back pointer against the leaf to its left
  (`ShardRootGrain.ReviseReverseWalk`) (#6966). Pinned by
  `ShardRootGrainSplitLinkTests.A_run_yields_to_a_waiting_serial_turn_between_divisions_and_never_before_the_link`,
  `ShardRootGrainSplitLinkTests.Only_by_key_reads_run_beside_a_root_driven_division`,
  `ShardRootGrainSplitLinkTests.A_run_yields_to_a_read_running_beside_it_and_no_writes_division_is_taken_meanwhile`,
  `LeafSplitPointReadWindowIntegrationTests.Serial_reads_run_beside_a_root_driven_division_and_a_count_waits`,
  `LeafSplitPointReadWindowIntegrationTests.Point_reads_while_a_division_is_held_return_every_acknowledged_value`,
  `LeafSplitPointReadWindowIntegrationTests.Conditional_writes_while_a_division_is_held_decide_against_the_moved_value`,
  `LeafSplitPointReadWindowIntegrationTests.A_conditional_write_that_reaches_a_dividing_leaf_decides_on_the_moved_value`,
  `LeafSplitPointReadWindowIntegrationTests.Reads_at_a_dividing_leaf_and_its_cache_find_moved_rows`,
  `LeafSplitPointReadWindowIntegrationTests.A_key_deleted_on_a_dividing_leaf_reads_as_absent`,
  `LeafSplitPointReadWindowIntegrationTests.A_CRDT_write_beside_a_held_division_keeps_the_moved_state`,
  `LeafSplitPointReadWindowIntegrationTests.A_CRDT_write_still_being_appended_when_its_key_moves_is_not_stranded`,
  `LeafSplitPointReadWindowIntegrationTests.A_forwarded_CRDT_write_whose_reply_is_lost_counts_once`,
  `InternalNodeLinkReadWindowIntegrationTests.Reads_while_an_internal_division_is_being_linked_return_every_acknowledged_key`,
  `BoundedWalkDuringDivisionIntegrationTests.Counts_and_scans_beside_a_division_return_every_row_once`
  and
  `LeafDivisionSiloLossIntegrationTests.A_write_forwarded_before_the_narrowed_range_is_persisted_survives_the_donors_loss`.
  Production symbols: `ShardRootGrain.SerialExcludedCallsInFlight`, `ShardRootGrain.RunsBesideLeafDivision`,
  `ShardRootGrain.RunLeafDivisionAsync`, `BPlusLeafGrain.TryResolveMovedReadTarget`,
  `BPlusLeafGrain.ResolveConditionalWriteLeafAsync`, `BPlusLeafGrain.HasMovedRight`,
  `BPlusLeafGrain.TryGetMovingHalf`, `ShardRootGrain.ReviseReverseWalk`.
- **A write reads its own row back during a division.** The shard root reads back
  the rows it stored to mirror them to a resize's destination and to forward them to
  an adaptive split's target, and that read can reach the donor after the row has
  moved and before the link. Once a resize's snapshot has passed the key, the mirror
  is the only carrier, so a row skipped there is an acknowledged write lost at the
  swap. A donor therefore answers a raw read it holds no row for from the leaf the
  key moved to, a local tombstone being an answer and the sibling being asked only
  once the chain names it (`BPlusLeafGrain.TryResolveMovedReadTarget`). A mirror
  never skips a row the write stored: it looks it up again from the root, then fails
  the write (`ShardRootGrain.AppliedRowsAsync`), which also covers a donor from
  before this change. A split's forward may miss, because the drain after the source
  refuses the slot carries the row. Pinned by
  `LeafSplitPointReadWindowIntegrationTests.A_write_whose_row_a_division_moves_during_a_resize_survives_the_swap`,
  `LeafSplitPointReadWindowIntegrationTests.A_mirror_whose_leaf_reports_a_moved_row_absent_waits_for_the_link_or_fails_the_write`,
  `LeafSplitPointReadWindowIntegrationTests.A_split_drains_a_row_its_write_could_not_forward`
  and `BPlusLeafGrainTests.Raw_read_of_a_tombstone_in_the_moved_half_is_answered_here`.
  Production symbols: `BPlusLeafGrain.TryResolveMovedReadTarget`, `ShardRootGrain.AppliedRowsAsync`.