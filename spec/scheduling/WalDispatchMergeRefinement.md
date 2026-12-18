# Refinement note: WAL writer dispatch merging

<a id="model-scope"></a>

## Model scope in one paragraph

A silo's batch dispatches to one WAL partition contend for the partition's writer
admission slots (`LatticeOptions.WalMaxPendingBatches`). A dispatch that finds a
slot free takes it alone, as before. With `LatticeOptions.WalMergeConcurrentDispatches`
on, a dispatch that finds every slot in use boards the partition's waiting
carrier instead of queueing for a slot of its own. The carrier waits for one
slot on behalf of everyone aboard, admits them all when it gets one, and carries
their grain calls in waves - the first when every member has settled or the
departure grace has elapsed, each later one when the previous call returns - so it
never has more than one call in flight. The slot comes back when the last member
finishes. Arrivals, admission deadlines, dispatch deadlines and each member's own
pace are environment steps; only the carrier's departure timer, its sends and the
grain's answers are fair.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `free` | Unheld admission slots of the partition. | `WalCommitLogWriter.PartitionTracker.AcquireAsync` and `ReleaseAdmission`. |
| `mstate`, `seat` | A dispatch's lifecycle and the carrier it boarded. | `WalDispatchSeat.WaitForAdmissionAsync` and `WalDispatchSeat.Finish`. |
| `part`, `direct` | The dispatch's grain call: queued on the carrier, in flight, answered, and whether the dispatch made it itself. | `WalDispatchCarrier.TrySubmit`. |
| `settled` | Whether the member has submitted a part or finished without one. | `WalDispatchSeat.Settled`. |
| `cstate` | The carrier: open for boarders, holding a slot, or done with it. | `WalDispatchCarrier.TryBoard` and `WalDispatchCarrier.Finish`. |
| `boarding` | The partition's carrier waiting for a slot. | `WalCommitLogWriter.PartitionTracker.TryBoard` and `CloseBoarding`. |
| `calls` | The carrier's merged calls in flight. | `WalDispatchCarrier.TrySubmit`. |
| `launched`, `grace` | Whether the first wave has left, and whether the departure grace has elapsed. | `WalDispatchCarrier.DepartureGrace`. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `ArriveLone` | No carrier is waiting and a slot is free, so the dispatch takes a slot of its own. | `WalCommitLogWriter.PartitionTracker.TryBoard`. | Yes: `WalCommitLogWriterMergedDispatchTests.An_uncontended_dispatch_goes_alone`. |
| `LoneAdmit` | The lone dispatch acquires its slot and calls the grain itself. | `WalCommitLogWriter.PartitionTracker.AcquireAsync`. | Yes: `WalCommitLogWriterMergedDispatchTests.An_uncontended_dispatch_goes_alone`. |
| `LoneFinish` | The lone call returns and the slot is released. | `WalCommitLogWriter.PartitionTracker.ReleaseAdmission`. | Yes: `WalCommitLogWriterMergedDispatchTests.Dispatches_that_find_every_slot_in_use_leave_in_one_merged_call`. |
| `ArriveJoin` | A carrier is waiting for a slot, so the dispatch boards it. | `WalDispatchCarrier.TryBoard`. | Yes: `WalCommitLogWriterMergedDispatchTests.Dispatches_that_find_every_slot_in_use_leave_in_one_merged_call`. |
| `ArriveOpen` | Every slot is in use and no carrier is waiting, so the dispatch starts one. | `WalCommitLogWriter.PartitionTracker.TryBoard` and `WalDispatchCarrier.Start`. | Yes: `WalCommitLogWriterMergedDispatchTests.Dispatches_that_find_every_slot_in_use_leave_in_one_merged_call`. |
| `CarrierAdmit` | The carrier gets a slot, closes boarding and admits every member aboard. | `WalDispatchCarrier.Start`. | Yes: `WalCommitLogWriterMergedDispatchTests.Dispatches_that_find_every_slot_in_use_leave_in_one_merged_call`. |
| `Expire` | A member's admission deadline passes first; the last to leave abandons the wait. | `WalDispatchSeat.WaitForAdmissionAsync` and `WalDispatchCarrier.Leave`. | Yes: `WalCommitLogWriterMergedDispatchTests.A_boarder_whose_admission_deadline_passes_is_refused_as_a_lone_waiter_would_be`. |
| `Submit` | A member sharing its carrier hands its grain call over as a part. | `WalDispatchSeat.AppendBatchAsync` and `WalDispatchCarrier.TrySubmit`. | Yes: `WalCommitLogWriterMergedDispatchTests.Dispatches_that_find_every_slot_in_use_leave_in_one_merged_call`. |
| `SoloCall` | A member alone on its carrier calls the grain itself. | `WalDispatchCarrier.TrySubmit`. | Yes: `WalCommitLogWriterMergedDispatchTests.A_dispatch_alone_aboard_its_carrier_calls_the_grain_itself`. |
| `Launch` | The queued parts leave as one merged call, once the first wave may. | `WalDispatchCarrier.TakeWaveLocked` and `IWalShardGrain.AppendMergedAsync`. | Yes: `WalCommitLogWriterMergedDispatchTests.A_straggler_does_not_hold_back_the_first_wave_past_the_departure_grace`. |
| `Grace` | The departure grace elapses after admission. | `WalDispatchCarrier.DepartureGrace`. | Yes: `WalCommitLogWriterMergedDispatchTests.A_straggler_does_not_hold_back_the_first_wave_past_the_departure_grace`. |
| `Answer` | The merged call returns each part its own outcome. | `WalShardGrain.AppendMergedAsync`. | Yes: `WalCommitLogWriterMergedDispatchTests.A_failed_part_fails_only_the_dispatch_it_belongs_to`. |
| `Finish` | A member's dispatch ends; the last member to finish releases the slot. | `WalDispatchCarrier.Finish`. | Yes: `WalCommitLogWriterMergedDispatchTests.A_straggler_does_not_hold_back_the_first_wave_past_the_departure_grace`. |
| `Abandon` | A member's dispatch deadline passes with its part queued or in flight; the last to give up releases the slot and drops what is queued. | `WalDispatchCarrier.Finish`. | Yes: `WalCommitLogWriterMergedDispatchTests.Members_whose_dispatch_deadline_passes_mid_call_release_the_slot_without_another_wave`. |
| `Stutter` | No progress. | No production step. | Not applicable. |

## Property mapping

| Spec property | Production property | Detector |
|---------------|--------------------|----------|
| `SlotAccounting` | Every slot is free or held by exactly one lone dispatch or admitted carrier, and comes back when its holder is done. | Yes: `WalCommitLogWriterMergedDispatchTests.Members_whose_dispatch_deadline_passes_mid_call_release_the_slot_without_another_wave`. |
| `CallsWithinCap` | The grain calls a silo has in flight to a partition for slot holders never exceed the cap. | Yes: `WalCommitLogWriterMergedDispatchTests.The_cap_still_bounds_the_grain_calls_in_flight`. |
| `OneCallPerCarrier` | A carrier makes one grain call at a time, and no member sharing it calls the grain itself. | Yes: `WalCommitLogWriterMergedDispatchTests.Dispatches_that_find_every_slot_in_use_leave_in_one_merged_call`. |
| `AdmittedOnlyUnderSlot` | No member dispatches before its carrier holds a slot. | Yes: `WalCommitLogWriterMergedDispatchTests.A_boarder_whose_admission_deadline_passes_is_refused_as_a_lone_waiter_would_be`. |
| `NoBoardClosed` | A dispatch waits for admission only aboard a carrier still waiting for a slot. | Yes: `WalCommitLogWriterMergedDispatchTests.A_boarder_whose_admission_deadline_passes_is_refused_as_a_lone_waiter_would_be`. |
| `QueuedOnlyWhileHeld` | Nothing is sent on a carrier that has returned its slot. | Yes: `WalCommitLogWriterMergedDispatchTests.Members_whose_dispatch_deadline_passes_mid_call_release_the_slot_without_another_wave`. |
| `FirstWaveWaits` | The first wave leaves when every member has settled or the departure grace has elapsed, so dispatches admitted together leave together. | Yes: `WalCommitLogWriterMergedDispatchTests.Dispatches_that_find_every_slot_in_use_leave_in_one_merged_call`. |
| `QueuedPartLeaves` | A submitted part is not held back indefinitely by a member that never settles. | Yes: `WalCommitLogWriterMergedDispatchTests.A_straggler_does_not_hold_back_the_first_wave_past_the_departure_grace`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Model-domain sanity, not the production representation; still paired with its own violating mutation. |

<a id="property-classification"></a>

## Property classification (issue #2321)

TypeOK, SlotAccounting, CallsWithinCap, OneCallPerCarrier, AdmittedOnlyUnderSlot,
NoBoardClosed and QueuedOnlyWhileHeld are state safety. FirstWaveWaits is action
safety over the first wave's departure. QueuedPartLeaves is temporal under weak
fairness of the carrier's own steps - its sends, its departure timer and the
grain's answers - and deliberately none of the members' steps, so a member that
never settles is a behaviour the check keeps.

### Mutation classification

Every mutation below is an **action perturbation**: an anchored edit of its
`PERTURBS` action in `Next`. None is a transition splice.

- `AdmittedOnlyUnderSlotFirstFinishReleases`
- `AdmittedOnlyUnderSlotJoinSkipsAdmission`
- `CallsWithinCapLoneAdmitIgnoresCap`
- `FirstWaveWaitsLaunchBeforeSettled`
- `NoBoardClosedAdmissionKeepsBoarding`
- `NoBoardClosedExpireAbandonsOccupiedCarrier`
- `OneCallPerCarrierLaunchDuringCall`
- `OneCallPerCarrierSoloCallWhileShared`
- `OneCallPerCarrierStragglerCallsDirectly`
- `QueuedOnlyWhileHeldReleaseKeepsQueue`
- `QueuedPartLeavesAnswerKeepsCall`
- `QueuedPartLeavesGraceNeverElapses`
- `SlotAccountingCarrierOpensAdmitted`
- `SlotAccountingLoneFinishLeaksSlot`
- `TypeOKArriveLoneOutsideDomain`

`OneCallPerCarrierStragglerCallsDirectly` is the defect an early draft of the
carrier had: a member that submitted after the first wave left called the grain
itself, so a carrier could have two calls in flight against one slot.

## Detectors

The writer fixture drives the real `WalCommitLogWriter`, its partition tracker and
real carriers against a substitute shard grain. It holds the only slot - with a
gated grain call or by acquiring it directly - so that dispatches board, then
releases it and observes which grain methods were called, with which parts, and
what each dispatch received. The straggler case withholds one member's fence stamp
so that only the departure grace can release the first wave; the deadline case
answers the merged call never, so every member gives up mid-call. The grain-side
merged append is covered separately by
`WalShardGrainTests.A_merged_call_appends_its_parts_in_order_as_separate_calls_would`.

## Relation to the other scheduling and fence modules

`WalAdmission` models the same slots as independent per-caller ownership. A
carrier is one owner there: the carrier's admission is that module's `Admit` and
its release is `Flush`, so the cap that module checks is the cap this one checks,
counting carriers rather than dispatches. The saturation signal's gate runs before
boarding and is unchanged.

`WalAppendEpoch` and `WalHandOffFence` are unchanged. Each part keeps its own
stamp, and the partition appends each part exactly as the separate call it
replaces, one after another inside one interleaving grain turn, which those
modules already admit as concurrent appends from separate dispatches.

## Deliberate abstraction gaps

- **Finite cohort, one partition, one slot.** Three dispatches, two carriers and
  a cap of one on a single partition; carriers are not reused once done. The
  departure grace is an untimed step, so the model checks that it bounds the
  first wave's wait, not how long that is.
  Production symbols: `WalDispatchCarrier.DepartureGrace`.
- **One grain call per dispatch.** A fenced dispatch can make a second call after
  a refusal, and the grain can split a part into several storage transactions.
  Neither is modelled: a later call from a member is a later part, which the
  straggler path already exercises, and storage batching is below the call.
  Production symbols: `WalFencedAppendDispatch.AppendBatchAsync`, `WalShardGrain.AppendMergedAsync`.
- **Merged-call fallback on an earlier build.** A partition hosted on a silo that
  does not know the merged method refuses it while deserialising it, so nothing
  was appended; the carrier then sends each part on its own, one at a time, and
  the partition stops merging for a while. The model's calls are all merged.
  Production symbols: `WalAppendFenceMethodProbe.IsDefiniteMethodUnknown`.
- **Writer drain and caller cancellation.** A drain fails the carrier's wait for
  everyone aboard, and a caller's cancellation removes one member as its admission
  deadline would. Both are refusals the model folds into Expire.
  Production symbols: `WalDispatchCarrier.Start`, `WalDispatchSeat.WaitForAdmissionAsync`.
- **Merging off.** With the option off every dispatch takes the lone path, which is
  what `WalAdmission` models.
  Production symbols: `LatticeOptions.WalMergeConcurrentDispatches`.
