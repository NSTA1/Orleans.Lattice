# Refinement note: DivisionTurns to production

`DivisionTurns` models the leaf divisions the shard root drives for its leaves
(#5847, #6942) against the shard root's serial turns. A write that leaves its leaf
over capacity may offer the division to the root and return. The root registers a
run for the leaf, and the run asks the leaf to divide and links the result. The
model checks that this never makes a serial turn wait for more than one division
of each run, that only a read may run beside such a division, and that every
division taken off a write is still completed.

## Scope

A batch write offers its division only on a tree that has turned
`LatticeOptions.AsyncBatchLeafSplitCompletion` on. Otherwise it divides inline, even
while the root holds a request for the same leaf. A point write under concurrent load
offers either way. The model lets every write over capacity choose, so it covers both
settings, a change of setting under load, and both kinds of write on one leaf.

The properties about what a turn may run beside cover divisions the root drives.
They say nothing about a division a write carries inline, which no serial turn
waits for. What a read sees while a division moves its key, whoever drives it, is
a separate question.

"A read" in this note is a read by key: the methods `ShardRootGrain.RunsBesideLeafDivision`
lists (#6958). A scan, a count and a conditional write are turns like any other here, and
wait.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `size` | Rows on the leaf, in units, saturating just above twice the capacity. `Cap` and `High` are the two thresholds. | `BPlusLeafGrain.IsLeafOverCapacity` and `BPlusLeafGrain.IsLeafAtTwiceCapacity`, over the key count and the byte count. |
| `req` | The leaf has a request outstanding at the root. | `BPlusLeafGrain._divisionRequested`. |
| `refused` | The root had no room when the leaf last repeated the request. | `BPlusLeafGrain._divisionRefused`. |
| `run` | The root's run for the leaf: parked, or counted in one of its stages. | An entry of `ShardRootGrain._leafDivisions` and the point reached in `ShardRootGrain.RunLeafDivisionAsync`; a counted run is one of `ShardRootGrain._leafDivisionsInFlight`. |
| `mark` | A completed division not yet linked, and who is to link it. | `LeafNodeState.UnlinkedSplitSiblingId`. Who ran it is a ghost. |
| `wst`, `wleaf` | Each batch write's progress and its leaf. | A `BPlusLeafGrain.SetManyAsync` call and the shard-root turn that carries it. |
| `drain` | The writes the split gate's holder waits for. | The mutation drain of `BPlusLeafGrain.SplitIfNeededUnderGateAsync` (#5706). |
| `turn`, `kind` | The serial turn the runtime has admitted, and whether it is a read by key. | `ShardRootGrain._serialTurnsActive`, and `ShardRootGrain.RunsBesideLeafDivision` for the turn's method. |
| `oldW` | The batch writes a topology turn waits for. | `ShardRootGrain._batchWritesInFlightByEpoch`. |
| `oldD`, `owed` | Ghosts: the divisions in flight when that drain began, and the divisions of each run a waiting turn waits for. | None. |
| `declined`, `lost` | Budgets for one drain that expires and one run or link that is lost. | None. |
| `full` | Other leaves' runs hold every slot of the root. | `ShardRootGrain._leafDivisions` at `ShardRootGrain.MaxLeafDivisionRuns`. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Admit` | A batch write is admitted. A leaf that is moving rows holds it back. | `BPlusLeafGrain.RecoverSplitForWriteAsync` waiting on the split gate for an interrupted division. | Yes: `LeafSplitPointReadWindowIntegrationTests.Conditional_writes_while_a_division_is_held_decide_against_the_moved_value`. |
| `Apply` | Its rows are durable and land on the leaf. | `BPlusLeafGrain.CommitSetManyAsync`. | Yes: `BPlusLeafGrainTests.SetManyAsync_over_capacity_offers_the_division_to_the_shard_root_and_does_not_divide`. |
| `WriteReturns` | The write returns: nothing to divide, a request already outstanding, or the split gate held. | `BPlusLeafGrain.SplitOrRequestCompletionAsync`, and `BPlusLeafGrain.SplitIfNeededUnderGateAsync` finding the gate held. | Yes: `BPlusLeafGrainTests.SetAsync_while_a_division_is_requested_does_not_request_it_again` and `BPlusLeafGrainTests.A_write_that_finds_its_leaf_at_twice_its_capacity_does_not_wait_for_a_division_under_way`. |
| `Offer` | The root takes the division and the write returns. | `BPlusLeafGrain.TryRequestDivisionAsync` and `ShardRootGrain.RequestLeafDivisionAsync`. | Yes: `BPlusLeafGrainTests.SetManyWherePredicateAsync_over_capacity_offers_the_division_to_the_shard_root` and `ShardRootGrainSplitLinkTests.A_lone_batch_write_is_relieved_of_its_division_and_a_lone_point_write_is_not`. |
| `HandBack` | A write returns a completed division that no run will link. | `BPlusLeafGrain.RecoverSplitForWriteAsync` with no request outstanding, or with `BPlusLeafGrain._divisionRefused` set. | Yes: `BPlusLeafGrainTests.A_write_hands_back_an_unlinked_division_the_shard_root_has_refused`. |
| `DivideInline` | The write takes the free split gate to divide the leaf itself: because it must, or because it does not offer. | `BPlusLeafGrain.SplitIfNeededUnderGateAsync` from `BPlusLeafGrain.SplitOrRequestCompletionAsync` and `BPlusLeafGrain.SplitOrRequestBatchCompletionAsync`. | Yes: `BPlusLeafGrainTests.SetManyAsync_without_batch_completion_divides_inline_and_a_point_write_still_offers` and `BPlusLeafGrainTests.SetManyAsync_divides_inline_when_the_shard_root_declines_the_division`. |
| `WriteIntent` | The earlier writes have returned and the division records its intent. | `BPlusLeafGrain.SplitAsync`. | Yes: `BPlusLeafGrainTests.SetAsync_divides_inline_when_the_shard_root_declines_the_division`. |
| `WriteDivides` | The rows have moved. | `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.A_write_that_finds_its_leaf_at_twice_its_capacity_divides_inline_with_a_request_outstanding`. |
| `WriteLinks` | The write's shard-root turn links the division. A second link of the same division has no effect. | `ShardRootGrain.PromoteRootAsync` and `BPlusLeafGrain.AcknowledgeSplitLinkRecordedAsync`, which ignores any sibling but the recorded one. | Yes: `ShardRootGrainSplitLinkTests.A_division_linked_by_a_write_and_by_a_run_at_once_is_linked_once`. |
| `WriteLinkLost` | The link faults and the division stays unlinked on the leaf. | A fault out of `ShardRootGrain.PromoteRootAsync`, with `LeafNodeState.UnlinkedSplitSiblingId` still set. | Yes: `BPlusLeafGrainTests.OnActivateAsync_with_an_unlinked_division_requests_it_of_the_shard_root_with_no_write`. |
| `Resume` | No serial turn is active, so a parked run is counted. | `ShardRootGrain.RunLeafDivisionAsync` after `ShardRootGrain._serialTurnsReleased` completes. | Yes: `ShardRootGrainSplitLinkTests.A_run_parked_behind_a_serial_turn_starts_after_it`. |
| `RunBegins` | The leaf takes its split gate for the run, or hands back a completed division. | `BPlusLeafGrain.CompleteRequestedDivisionAsync`. | Yes: `ShardRootGrainSplitLinkTests.A_just_counted_run_divides_once_while_a_serial_turn_waits`. |
| `RunIntent` | The earlier writes have returned and the division records its intent. | `BPlusLeafGrain.SplitAsync` with no mutation scope of its own. | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_divides_the_leaf_and_returns_the_division_for_the_shard_root_to_link`. |
| `RunDivides` | The rows have moved. | `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_divides_the_leaf_and_returns_the_division_for_the_shard_root_to_link`. |
| `RunLinks` | The run links the division. | `ShardRootGrain.PromoteRootAsync` from `ShardRootGrain.RunLeafDivisionAsync`. | Yes: `ShardRootGrainSplitLinkTests.A_batch_writes_division_is_linked_and_its_donor_acknowledged`. |
| `Park` | A run that has divided yields to a serial turn. | `ShardRootGrain.EndCountedLeafDivision` between two divisions. | Yes: `ShardRootGrainSplitLinkTests.A_run_yields_to_a_waiting_serial_turn_between_divisions_and_never_before_the_link`. |
| `RunFindsNothing` | The leaf has nothing left to divide or link, and retires the request. | `BPlusLeafGrain.CompleteRequestedDivisionAsync` calling `BPlusLeafGrain.ClearDivisionRequest`. | Yes: `ShardRootGrainSplitLinkTests.A_batch_writes_division_is_linked_and_its_donor_acknowledged`. |
| `RunContended` | A write is dividing the leaf: the run ends and the request is kept. | `BPlusLeafGrain.CompleteRequestedDivisionAsync` returning no division while `BPlusLeafGrain.HasDivisionWork` holds. | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it`. |
| `RunReachesCeiling` | A run ends after a bounded number of divisions and the request is kept. So it does when the leaf returns the division the run has just linked, because the leaf could not settle it yet. | `ShardRootGrain.MaxLeafDivisionsPerRun`, and `ShardRootGrain.RunLeafDivisionAsync` comparing the new leaf with the last one it linked. | Yes: `ShardRootGrainSplitLinkTests.A_run_that_reaches_its_ceiling_ends_and_frees_its_slot` and `ShardRootGrainSplitLinkTests.A_run_that_gets_back_the_division_it_has_linked_ends_at_once`. |
| `WatchdogRequests` | The leaf repeats a request no run holds. | `BPlusLeafGrain.RunDivisionWatchdogAsync`. | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it`. |
| `WatchdogRefused` | The root has no room: the request stands, and the refusal does not count towards giving up. | `BPlusLeafGrain.RunDivisionWatchdogAsync` setting `BPlusLeafGrain._divisionRefused`. | Yes: `BPlusLeafGrainTests.An_unlinked_division_refused_at_the_cap_past_the_request_limit_is_linked_once_a_slot_frees`. |
| `WatchdogRetires` | The leaf retires a request with nothing left to divide. | `BPlusLeafGrain.RunDivisionWatchdogAsync` calling `BPlusLeafGrain.ClearDivisionRequest`. | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it`. |
| `RootOccupancyChanges` | Other leaves' runs take the root's last slot, or one of them ends. | `ShardRootGrain.RequestLeafDivisionAsync` at `ShardRootGrain.MaxLeafDivisionRuns`. **Environment action.** | Yes: `ShardRootGrainSplitLinkTests.A_shard_root_at_its_cap_declines_a_division_until_a_run_finishes`. |
| `TurnArrives` | The runtime admits a serial turn, one at a time. | `ShardRootGrain.InvokeSerialTurnAsync`. | Yes: `ShardRootGrainSplitLinkTests.A_serial_turn_runs_after_at_most_one_division_per_counted_run`. |
| `TurnRuns` | A read runs at once, every other turn once no run is counted. | `ShardRootGrain.InvokeSerialTurnAsync` lets a read start beside a run. `ShardRootGrain.InvokeSerialTurnAfterDrainAsync` holds every other turn back while `ShardRootGrain.SerialExcludedCallsInFlight` holds. | Yes: `ShardRootGrainSplitLinkTests.A_serial_turn_runs_after_at_most_one_division_per_counted_run` and `LeafSplitPointReadWindowIntegrationTests.Serial_reads_run_beside_a_root_driven_division_and_a_count_waits`. |
| `TurnDrains` | A topology turn has changed the routing and drains the batch writes admitted before. | `ShardRootGrain.DrainBatchWritesAdmittedBeforeAsync`. | Yes: `ShardRootGrainSplitLinkTests.Draining_batch_writes_from_a_serial_turn_leaves_no_division_on_the_old_routing`. |
| `TurnDrained` | They have all finished. | `ShardRootGrain.EndBatchWrite`. | Yes: `ShardRootGrainSplitLinkTests.Draining_batch_writes_from_a_serial_turn_leaves_no_division_on_the_old_routing`. |
| `TurnEnds` | The turn ends and releases the parked runs. | `ShardRootGrain.EndSerialTurn`. | Yes: `ShardRootGrainSplitLinkTests.A_parked_run_is_counted_again_before_the_next_serial_turn_can_start`. |
| `RunLost` | A run's call faults. The request is kept, and a division it had not linked stays on the leaf. | The fault path of `ShardRootGrain.RunLeafDivisionAsync`. | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it`. |
| `DrainExpires` | The drain's deadline passes and the division declines. | `BPlusLeafGrain.SplitIfNeededUnderGateAsync` returning no division (#5706). | Yes: `BPlusLeafGrainTests.CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it`. |
| `Stutter` | No protocol progress. | No production step. | Not applicable. |

## Property mapping

| Spec property | Production property | Detector |
|---------------|--------------------|----------|
| `TypeOK` | Every variable stays in its finite domain. | Yes: `ShardRootGrainSplitLinkTests.A_shard_root_at_its_cap_declines_a_division_until_a_run_finishes`. |
| `OnlyReadsRunBesideRootDivision` | No serial turn but a read runs between a root-driven division's start and its link. | Yes: `ShardRootGrainSplitLinkTests.Only_by_key_reads_run_beside_a_root_driven_division`. |
| `RunYieldsToEveryTurn` | A run that has divided looks for a serial turn, a read too, before it divides again. | Yes: `ShardRootGrainSplitLinkTests.A_run_yields_to_a_waiting_serial_turn_between_divisions_and_never_before_the_link` and `ShardRootGrainSplitLinkTests.A_run_yields_to_a_read_running_beside_it_and_no_writes_division_is_taken_meanwhile`. |
| `CompletedDivisionNeverParked` | A run never parks between a division and its link. | Yes: `ShardRootGrainSplitLinkTests.A_run_yields_to_a_waiting_serial_turn_between_divisions_and_never_before_the_link`. |
| `OverTwiceMeansDividing` | A write that leaves its leaf at twice its capacity tries to divide it whatever is outstanding, unless the split gate is held. | Yes: `BPlusLeafGrainTests.A_write_that_finds_its_leaf_at_twice_its_capacity_divides_inline_with_a_request_outstanding` and `BPlusLeafGrainTests.A_write_that_finds_its_leaf_at_twice_its_byte_bound_divides_inline_with_a_request_outstanding`. |
| `TopologyTurnSeesNoOldRouteDivision` | Once a topology turn has drained the earlier batch writes, no division that began before the drain is in flight. | Yes: `ShardRootGrainSplitLinkTests.Draining_batch_writes_from_a_serial_turn_leaves_no_division_on_the_old_routing`. |
| `TurnWaitsForOneDivisionPerRun` | A waiting turn that is not a read waits for at most one division of each run. | Yes: `ShardRootGrainSplitLinkTests.A_serial_turn_runs_after_at_most_one_division_per_counted_run`. |
| `RunsCapped` | The root holds a bounded number of runs, counted or parked. | Yes: `ShardRootGrainSplitLinkTests.A_shard_root_at_its_cap_declines_a_division_until_a_run_finishes`. |
| `SerialTurnEventuallyRuns` | A serial turn is never starved by divisions. | Yes: `ShardRootGrainSplitLinkTests.A_serial_turn_runs_after_at_most_one_division_per_counted_run`. |
| `DivisionEventuallyCompletes` | A division taken off a write is completed and linked with no further write. | Yes: `BPlusLeafGrainTests.An_unlinked_division_refused_at_the_cap_past_the_request_limit_is_linked_once_a_slot_frees`. |
| `QuietLeafComesBackUnder` | Once writes stop, a leaf with a request outstanding comes back within its capacity. | Yes: `ShardRootGrainSplitLinkTests.A_run_that_reaches_its_ceiling_ends_and_frees_its_slot`. |

## Fairness

An admitted write, a counted run, an admitted serial turn and the leaf's watchdog
keep taking steps, and other leaves' runs end. A parked run's resumption is
strongly fair because `ShardRootGrain.EndSerialTurn` completes
`_serialTurnsReleased` before the runtime admits the next turn, and the run is
counted with no await in between. Arriving writes and turns, a lost run or link
and an expired drain are not fair, so the liveness properties hold when reads
arrive without end.

## Deliberate abstraction gaps

- **A leaf's size is not bounded while a division prepares.** The gate's holder reads
  the log heads and drains the writes admitted before it, up to its deadline. Later
  writes land meanwhile and find the gate held. They must not wait for it: the drain
  waits for them (#5706). `size` saturates just above twice the capacity.
  Production symbols: `BPlusLeafGrain.SplitIfNeededUnderGateAsync`,
  `BPlusLeafGrain.IsLeafAtTwiceCapacity`.
- **A lost link with no request outstanding waits for the leaf.** A batch write that
  fails after it has divided the leaf loses its report, and the leaf's watchdog then makes
  a request for the link after a second (#7072). For any other lost link, the leaf's next
  write, snapshot capture or activation surfaces the division again. Until then turns
  that are not reads can run beside it. With a request outstanding the watchdog
  repeats the link, which is what `DivisionEventuallyCompletes` states. With
  asynchronous completion off the watchdog makes no request, except for a division
  that has moved rows once the leaf's log is wanted (#7047).
  Production symbols: `BPlusLeafGrain.WatchUnreportedDivision`,
  `BPlusLeafGrain.RecoverSplitForWriteAsync`,
  `BPlusLeafGrain.RequestDivisionOnActivation`.
- **Leaves that a large merge left over capacity.** The model has one leaf, and
  its division leaves both halves within capacity. A merge of more rows than a leaf holds
  divides once in its call, and the shard root then divides the halves further (#6997). It uses
  the same run, one at a time, beside those the cap counts, so a serial turn waits for one
  division more. The shard root knows of these leaves only in memory. So a leaf that such a
  merge left over its capacity, or the new half of one, also arms its watchdog. It notes in its
  row that it divides on (`LeafNodeState.DividesOnAfterMerge`), and arms the watchdog again when
  it opens with that note. It then first waits for a place among the leaves of its silo that
  opened so (`OpenedLeafDivisionQueue`): the model does not say when a watchdog runs. The note
  goes with the row that the merge's own division writes; if the merge could not divide at once
  and its silo fails before the next row write, the leaf waits for its next write. While the leaf waits its turn at the shard root, its request gets no run of its own.
  After a large batch write no leaf asks: a load of such batches would need thousands of
  divisions, and scans, counts and topology changes wait for those under way (#7133). Nor does a
  leaf that merely opens over its capacity: each division moves rows through the log that every
  leaf still to open has to read, and wakes both neighbours, so one read could set off a whole
  shard (#7131). `QuietLeafComesBackUnder` covers only a leaf with a request outstanding.
  Pinned by
  `ShardRootGrainSplitLinkTests.A_large_merge_divides_once_in_the_call_and_its_leaves_divide_on_afterwards`,
  `ShardRootGrainSplitLinkTests.A_leaf_that_waits_its_turn_after_a_merge_gets_no_second_run_when_it_asks`,
  `BPlusLeafGrainTests.A_leaf_that_a_merge_left_over_its_limit_asks_for_its_next_division`,
  `BPlusLeafGrainTests.A_leaf_that_opens_over_its_limit_after_a_large_merge_asks_for_its_division`,
  `BPlusLeafGrainTests.A_leaf_that_opens_with_divisions_owed_waits_until_others_of_its_silo_have_divided`,
  `BPlusLeafGrainTests.A_large_merge_is_noted_in_the_rows_that_its_division_writes`,
  `BPlusLeafGrainTests.A_leaf_stores_with_its_birth_that_it_divides_on`,
  `BPlusLeafGrainTests.Leaves_that_open_over_their_limit_neither_divide_nor_wake_a_neighbour_until_a_write`
  and `BPlusLeafGrainTests.A_batch_write_leaves_no_division_for_a_serial_turn_to_wait_for`.
  Production symbols: `ShardRootGrain.DivideFurtherAfterMergeAsync`,
  `ShardRootGrain.DivideLeavesOverLimitAsync`, `ShardRootGrain.RequestLeafDivisionAsync`,
  `BPlusLeafGrain.RequestNextDivision`, `BPlusLeafGrain.RequestDivisionOnceRead`,
  `BPlusLeafGrain.KeepDividingWhileOverLimit`, `LeafNodeState.DividesOnAfterMerge`,
  `OpenedLeafDivisionQueue`.
- **The watchdog gives up on a division that keeps failing.** The model's watchdog
  repeats for ever. Production stops after a fixed number of requests and leaves the
  leaf to its next write. A refusal for want of room does not count towards that
  number, so a busy shard root alone never reaches it. Nor does it stop while rows
  may have moved and the leaf's stored row does not say that the division is over.
  Production symbols: `BPlusLeafGrain.MaxDivisionWatchdogRequests`,
  `BPlusLeafGrain.RunDivisionWatchdogAsync`.
- **A division that waits for undecided prepares.** A leaf also declines to divide while
  the undecided prepares it would move hold more than
  `BPlusLeafGrain.MaxRecordedPrepareBytesToDivide` (#6972). The division records them in
  the leaf's row, because nothing else durable holds them, and more than that would not
  fit. `DrainExpires` covers a decline once in a behaviour. This one repeats until those
  atomic writes end or a drive records their prepares, so `DivisionEventuallyCompletes`
  and `QuietLeafComesBackUnder` hold only from then on. The leaf then makes the request
  itself (`WatchdogRequests`), also for a division no request was outstanding for, such as
  one a merge declined. An activation that ends first forgets the wait and leaves the leaf
  to its next write, as v10.6.0 does. So it is with a new leaf whose division waits for the
  leaf before it to end the division that made it (#7084). Pinned by
  `BPlusLeafGrainTests.Leaf_divides_only_once_the_prepares_it_would_record_fit_its_row`,
  `BPlusLeafGrainTests.Leaf_stops_asking_for_a_division_that_waited_once_it`,
  `BPlusLeafGrainTests.New_leaf_that_a_write_made_too_large_asks_until_the_old_one_has_ended_or_it_is_within_its_limit` and
  `BPlusLeafGrainTests.Division_that_waited_for_prepares_runs_without_another_write_once_the_wait_ends`.
  Production symbols: `BPlusLeafGrain.DivisionAwaitsPrepares`, `BPlusLeafGrain.IsDonorStillDividingAsync`,
  `BPlusLeafGrain.ResumeDivisionThatAwaitedPrepares`,
  `BPlusLeafGrain.MaxRecordedPrepareBytesToDivide`.
- **A write that hands a division back takes the gate in one step.** Production waits
  for the gate there, as every write that recovers a division does.
  Production symbols: `BPlusLeafGrain.CompleteRecoverySplitHoldingGateAsync`.
- **Every writer takes the split gate.** That is a rule of the code, and the model takes it for given. It
  holds since #6965: `BPlusLeafGrain.SplitAsync` has one caller, which holds the gate. In v10.6.0 a
  counter write divided the leaf without it. The model has no keys, so it cannot show what follows;
  [`SecondDivision`](SecondDivisionRefinement.md) does.
  Production symbols: `BPlusLeafGrain.SplitAsync`.
- **Point writes and transaction resolutions are not modelled.** Every serial turn, a
  read too, waits for them; `ShardRootTurnExclusion` covers that.
  Production symbols: `ShardRootGrain.SerialExcludedCallsInFlight`.
- **The shard root's deactivation is not modelled.** A run that is counted holds a requested deactivation
  back until it stops counting. One that is not counted yet ends without dividing when it sees the
  request. `ShardRootTurnExclusion` models the deactivation, but without divisions.
  Production symbols: `ShardRootGrain.RunLeafDivisionAsync`,
  `ShardRootGrain.IssueDeactivationIfWritesDrained`.
- **The order of waiting turns is not modelled.** The runtime admits serial turns one at
  a time; the model has a single turn and no queue behind it.
  No production symbol: the queue is the Orleans runtime's, not a type in this
  repository.
- **The instance is small.** One leaf with two writers and one run is checked for
  safety and liveness, and two leaves for safety only.
  No production symbol: the gap bounds the checked instance; it is not a
  production behaviour the model leaves out.
