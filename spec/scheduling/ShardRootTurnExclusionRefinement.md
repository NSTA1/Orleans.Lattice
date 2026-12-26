# Refinement note: shard root turn exclusion

<a id="model-scope"></a>

## Model scope in one paragraph

One shard root activation's quiesce guard over its incoming calls. Point writes
and a saga's per-shard resolution calls - its split-forward closure read, its
original-prepare-stamp read-back and its terminal - interleave with one another,
so sagas sharing a shard no longer queue behind each other's resolution. Serial
turns - split, fold and resize transitions and the forced deactivation - are
admitted by the runtime one at a time; each marks itself active, which holds back
new point writes and resolutions, and runs only once those already in flight have
drained. A requested deactivation refuses new point writes but never a
resolution, and is issued once the point writes and the resolutions admitted
before the request have drained; an issued activation serves no new call.
Arrivals, the deactivation request and the runtime's re-routing are environment
steps; admission, the drain and every call's completion are fair.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `st` | Each call's progress through the guard: not yet arrived, held back, draining, running, finished, refused, or re-routed by the runtime. | `ShardRootGrain.ClassifyIncomingTurn` and the guard's `Invoke*` paths. |
| `holds` | Whether a running resolution was admitted before the deactivation request, and so holds it. | The `holdsDeactivation` flag of `ShardRootGrain.InvokeAdmittedTransactionResolution`. |
| `requested` | The activation has requested its own deactivation and fences new point writes. | `ShardRootGrain._deactivationRequested`. |
| `issued` | The deferred runtime deactivation request has been issued. | `ShardRootGrain._deactivationIssued`. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `ArrivePoint` | A point write is refused once deactivation is requested, held back by an active serial turn, or admitted and counted. | `ShardRootGrain.InvokePointWriteAsync`. | Yes: `ShardRootGrainOptimisticReadTests.Point_write_waits_while_a_serial_turn_is_active` and `ShardRootGrainOptimisticReadTests.Point_write_arriving_after_deactivation_was_requested_is_refused`. |
| `ArriveResolution` | A resolution is held back by an active serial turn, or admitted and counted, holding the deactivation only if none is requested yet. | `ShardRootGrain.InvokeTransactionResolutionAsync` and `ShardRootGrain.InvokeAdmittedTransactionResolution`. | Yes: `ShardRootGrainOptimisticReadTests.Transaction_resolutions_overlap_each_other_and_point_writes` and `ShardRootGrainOptimisticReadTests.Transaction_resolution_waits_while_a_serial_turn_is_active`. |
| `ArriveSerial` | The runtime admits a non-reentrant request while no other runs; it marks itself active. | `ShardRootGrain.InvokeSerialTurnAsync`. | Yes: `ShardRootGrainOptimisticReadTests.Serial_turn_waits_for_in_flight_transaction_resolutions_to_drain`. |
| `AdmitPoint` | The serial turns are released: a held-back point write is refused if the deactivation was requested meanwhile, otherwise admitted. | `ShardRootGrain.InvokePointWriteAfterSerialTurnsAsync`. | Yes: `ShardRootGrainOptimisticReadTests.Point_write_queued_behind_a_draining_serial_turn_runs_after_it` and `ShardRootGrainOptimisticReadTests.Point_write_held_behind_ForceDeactivateAsync_is_refused_without_dispatching`. |
| `AdmitResolution` | The serial turns are released: a held-back resolution is admitted. | `ShardRootGrain.InvokeTransactionResolutionAfterSerialTurnsAsync`. | Yes: `ShardRootGrainOptimisticReadTests.Transaction_resolution_waits_while_a_serial_turn_is_active`. |
| `RunSerial` | The admitted point writes and resolutions have drained: the serial turn runs. | `ShardRootGrain.InvokeSerialTurnAfterDrainAsync` over `ShardRootGrain.SerialExcludedCallsInFlight`. | Yes: `ShardRootGrainOptimisticReadTests.Serial_turn_waits_for_in_flight_transaction_resolutions_to_drain` and `ShardRootGrainOptimisticReadTests.Resolution_admitted_after_deactivation_was_requested_still_excludes_serial_turns_but_not_the_deactivation`. |
| `FinishGuarded` | A point write or resolution finishes; the last one holding a requested deactivation issues it. | `ShardRootGrain.EndPointWrite` and `ShardRootGrain.EndTransactionResolution`. | Yes: `ShardRootGrainOptimisticReadTests.Deactivation_waits_for_an_in_flight_transaction_resolution_and_later_ones_still_run` and `ShardRootGrainOptimisticReadTests.Faulted_transaction_resolution_still_releases_a_waiting_serial_turn`. |
| `FinishSerial` | A serial turn finishes, releasing the calls it held back. | `ShardRootGrain.EndSerialTurn`. | Yes: `ShardRootGrainOptimisticReadTests.Transaction_resolution_waits_while_a_serial_turn_is_active`. |
| `RequestDeactivation` | The activation requests its own deactivation, issued at once if drained. | `ShardRootGrain.RequestDeactivationFencingPointWrites`. | Yes: `ShardRootGrainOptimisticReadTests.Deactivation_waits_for_an_in_flight_transaction_resolution_and_later_ones_still_run`. |
| `Forward` | An issued activation serves no new call; the runtime re-routes it. | No production step: the Orleans runtime. | Not applicable. |
| `Stutter` | No progress. | No production step. | Not applicable. |

## Property mapping

| Spec property | Production property | Detector |
|---------------|--------------------|----------|
| `SerialExclusive` | No split, fold or resize transition runs while a point write, a terminal or a read-back is in flight on the shard. | Yes: `ShardRootGrainOptimisticReadTests.Transaction_resolution_waits_while_a_serial_turn_is_active` and `ShardRootGrainOptimisticReadTests.Resolution_admitted_after_deactivation_was_requested_still_excludes_serial_turns_but_not_the_deactivation`. |
| `ResolutionNeverRefused` | A terminal, read-back or closure read is never refused for a pending deactivation; its callers do not retry one. | Yes: `ShardRootGrainOptimisticReadTests.Deactivation_waits_for_an_in_flight_transaction_resolution_and_later_ones_still_run`. |
| `IssuedOnlyWhenDrained` | The runtime deactivation is never requested while a point write, or a resolution admitted before the request, still needs the activation. | Yes: `ShardRootGrainOptimisticReadTests.Deactivation_waits_for_an_in_flight_transaction_resolution_and_later_ones_still_run`. |
| `DeactivationNotHeldLate` | A resolution admitted after the request does not hold the deactivation off. | Yes: `ShardRootGrainOptimisticReadTests.Resolution_admitted_after_deactivation_was_requested_still_excludes_serial_turns_but_not_the_deactivation`. |
| `NoPointAdmittedAfterRequest` | No point write is admitted once the activation has requested its own deactivation. | Yes: `ShardRootGrainOptimisticReadTests.Point_write_held_behind_ForceDeactivateAsync_is_refused_without_dispatching`. |
| `SerialEventuallyRuns` | A serial turn waits only for calls already in flight, never for the ones it holds back. | Yes: `ShardRootGrainOptimisticReadTests.Serial_turn_waits_for_in_flight_transaction_resolutions_to_drain`. |
| `WaitingEventuallyAdmitted` | A call held back by a serial turn is admitted, or refused, once the turn ends. | Yes: `ShardRootGrainOptimisticReadTests.Transaction_resolution_waits_while_a_serial_turn_is_active`. |
| `DeactivationEventuallyIssued` | The last call holding a requested deactivation issues it. | Yes: `ShardRootGrainOptimisticReadTests.Deactivation_waits_for_an_in_flight_transaction_resolution_and_later_ones_still_run`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Model-domain sanity, not the production representation; still paired with its own violating mutation. |

<a id="property-classification"></a>

## Property classification (issue #2321)

TypeOK, SerialExclusive, ResolutionNeverRefused, IssuedOnlyWhenDrained and
DeactivationNotHeldLate are state safety. NoPointAdmittedAfterRequest is action
safety over a point write's admission. SerialEventuallyRuns,
WaitingEventuallyAdmitted and DeactivationEventuallyIssued are temporal under weak
fairness of admission, the drain and every call's completion, and deliberately
none of the environment's steps, so a call that never arrives and a deactivation
that is never requested are behaviours the check keeps.

### Mutation classification

Every mutation below is an **action perturbation**: an anchored edit of its
`PERTURBS` action in `Next`. None is a transition splice.

- `DeactivationEventuallyIssuedFinishForgetsDeferred`
- `DeactivationNotHeldLateLateResolutionsHold`
- `IssuedOnlyWhenDrainedRequestIssuesAtOnce`
- `NoPointAdmittedAfterRequestHeldPointAdmitted`
- `ResolutionNeverRefusedFencedAsPoint`
- `SerialEventuallyRunsDrainWaitsForHeldBack`
- `SerialExclusiveResolutionIgnoresSerialTurn`
- `SerialExclusiveSerialSkipsDrain`
- `SerialExclusiveSerialSkipsLateResolutions`
- `TypeOKArrivePointOutsideDomain`
- `WaitingEventuallyAdmittedResolutionWaitsOutRequest`
- `WaitingEventuallyAdmittedSerialNeverReleases`

`SerialExclusiveResolutionIgnoresSerialTurn` is a bare `[AlwaysInterleave]` on
the resolution calls with no guard. `SerialExclusiveSerialSkipsLateResolutions` is
the defect an early draft of the guard had: a resolution admitted after the
deactivation request ran uncounted, so a serial turn admitted before the
deactivation was issued could run inside it.

## Detectors

The quiesce fixture drives the shard root's incoming-call filter directly with
gated call contexts for the real interface methods, so the guard decides from
the same classification Orleans' generated invokables produce. It holds a call
open, issues a second, observes whether the second's body ran, then releases the
first. The deactivation cases hold a batch write open, which defers the
deactivation without excluding serial turns, to reach the window in which a
deactivation is requested but not yet issued.
`ShardRootGrainOptimisticReadTests.Saga_resolution_calls_interleave_and_are_classified_exclusive_of_serial_turns`
pins `[AlwaysInterleave]` and the classification on all three methods, and
`ShardRootGrainOptimisticReadTests.ClassifyIncomingTurn_matches_the_orleans_generated_invokables`
classifies every invokable on the interface.

## Relation to the other modules

`ShardOwnership`, `ShardOwnershipRetention`, `ShardOwnershipFold`,
`ShardOwnershipCutover` and `AtomicCommit` take one shard's terminal
(`SagaTerminal(s)`, `BroadcastStep`) as a single step against the split, fold,
resize and cutover steps. That atomicity was the runtime's serial turn; it is now
`SerialExclusive`, which this module checks. Against writes and other sagas'
terminals the terminal was already not atomic - batch writes interleaved with it
- and those modules already reduce that interleaving to per-leaf steps, which
the leaf grain still serialises. `TurnOccupancy` models non-reentrant turns; the
serial turns here are those turns.

## Deliberate abstraction gaps

- **Finite cohort, one activation.** One point write, two resolutions and two
  serial turns, each arriving at most once. A steady stream is represented only
  by a resolution arriving after the deactivation request, which is the case in
  which a stream could have held the deactivation off.
  Production symbols: `ShardRootGrain.InvokeAdmittedTransactionResolution`.
- **Batch writes and other interleaved calls.** Batch writes are counted for
  deactivation but never for serial-turn exclusion, and every other
  always-interleave call passes straight through; neither is modelled.
  Production symbols: `ShardRootGrain.BeginBatchWrite`, `ShardRootGrain.EndBatchWrite`.
- **Divisions that the shard root drives.** `ShardRootGrain.SerialExcludedCallsInFlight` counts them as
  well, so a serial turn also waits for a running one. Reads by key do not: they run beside it (#6958).
  Such a division also holds a requested deactivation back until it has ended. None of this is
  modelled here. [`DivisionTurns`](../bplustree/DivisionTurnsRefinement.md) checks the waiting and
  the reads, but not the deactivation.
  Production symbols: `ShardRootGrain.SerialExcludedCallsInFlight`,
  `ShardRootGrain.RunsBesideLeafDivision`, `ShardRootGrain.IssueDeactivationIfWritesDrained`.
- **Refused runtime deactivation.** If the runtime refuses the deactivation
  request the fence is cleared and the activation stays up. The model issues it
  unconditionally.
  Production symbols: `ShardRootGrain.IssueDeactivationIfWritesDrained`.
- **Runtime-initiated deactivation.** Silo shutdown and rebalancing deactivate
  without the grain's hook, as for every always-interleave call here.
  Production symbols: `ShardRootGrain.RequestDeactivationFencingPointWrites`.
- **What each call does.** A resolution's leaf fan-out, its routing-mutation
  bracket and its WAL append are below this module, which models only admission.
  Production symbols: `ShardRootGrain.AppendTxTerminalAsync`, `ShardRootGrain.InvokeRoutingFiltered`.
