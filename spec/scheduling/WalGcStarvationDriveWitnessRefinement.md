# Refinement note: WAL GC starvation-drive scheduling (refinement witness)

<a id="model-scope"></a>

## Model scope in one paragraph

This module keeps the two mechanisms the CI core
[WalGcStarvationDrive](WalGcStarvationDrive.tla) abstracts: the per-leaf stall
clock that paces coverage timers, and the ordinary foreground call queue that
competes for the activation turn. It runs at a deliberately small bound so it
completes in seconds. It checks the original TurnNotHeldAcrossDrive obligation
directly, and checks that every behaviour projects to a behaviour of the core
by dropping the stall and call fields. See the core's
[refinement note](WalGcStarvationDriveRefinement.md) for the shared protocol,
including the estate load gate (#6907) that both modules share and that this
module's configuration lets flap.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `free`, `cold` | Circulating physical permits and ordinary holders. | `BPlusLeafGrain.CirculatingReplayPermits`, `BPlusLeafGrain.TryAcquireStarvationReplayPermit`. |
| `leaf.drive`, `leaf.left` | Starvation reservation and remaining budget/continuation opportunities. | `BPlusLeafGrain.TryAcquireStarvationReplayPermit`, `BPlusLeafGrain.DriveStarvedCheckpointAsync`. |
| `hold` | Conditional single-slot timer-yield window after sweep refusal. | `BPlusLeafGrain.TryAcquireStarvationReplayPermit`. |
| `leaf.pin`, `head`, `appended` | Inclusive consumer pin and finite exclusive-WAL-head growth, represented in one inclusive offset domain. | `LatticeWalGcScheduler.TryReactivateBlockedLeafAsync`, `BPlusLeafGrain.IsCheckpointStalledBehindLiveDataAsync`. |
| `leaf.attempts` | Settled per-consumer sweep attempt budget; admission refusals leave it unchanged. | `LatticeWalGcScheduler.ObserveAndHealBlockedTreeAsync`. |
| `leaf.touch`, `leaf.credit`, `leadDone` | Per-pass runner state, exact observed-sibling-completion predicate and first-touch barrier. | `ShareBoundedTouchRunner.RunAsync`. |
| `rank` | Frozen relative caller order; obsolete consumed slots are compacted. | `ShareBoundedTouchRunner.RunAsync`, `LatticeWalGcScheduler.ObserveAndHealBlockedTreeAsync`. |
| `leaf.retries` | Refused settlements in the finite retry witness, not the literal runtime ceiling. | `ShareBoundedTouchRunner.RunAsync`. |
| `leaf.stall`, `leaf.refreshed`, `leaf.round` | Bounded stall/rearm opportunity and per-opportunity refresh witness. | `BPlusLeafGrain.IsCheckpointStalledBehindLiveDataAsync`. |
| `leaf.timer`, `leaf.turn`, `leaf.call` | Timer dispatch boundary and foreground turn occupancy. | `BPlusLeafGrain.DispatchTimerDriveAsync`. |
| `deleted` | Registry deletion prevents a new sweep reactivation. | `LatticeWalGcScheduler.TryReactivateBlockedLeafAsync`. |
| `timely` | Explicit earned-prefix-and-banking premise, fixed for the execution. | `BPlusLeafGrain.DriveStarvedCheckpointAsync`. |
| `admitted` | Ghost admission history projected onto the initial floor holder. | `BPlusLeafGrain.TryAcquireStarvationReplayPermit`. |
| `shedding` | The estate load gate's verdict for the storage target of the pass's census, WAL partitions and drives, one target here; it may stay on forever or flap. | `IEstateLoadGate.TryAdmit`, `IEstateLoadGate.GetState`, `IEstateLoadGate.IsAnyTargetShedding`, `EstateLoadTargetMachine`. |
| `overdue` | The due pass has been deferred for `EstateLoadSheddingMaxDeferral`, so the gate answers `Overdue`. The gate stamps the first deferral, the scheduler passes the stamp back on every re-check, and only collecting the tree clears it. | `IEstateLoadGate.TryAdmit`, `EstateAdmission.DeferredSince`, `LatticeWalGcScheduler.TryAdmitPass`. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `GcPass` | Deliver the next eligible frozen-rank sweep attempt; policy may refuse. While the target sheds, fan-out and the GC share are one slot. | `ShareBoundedTouchRunner.RunAsync`, `BPlusLeafGrain.TryAcquireStarvationReplayPermit`, `BPlusLeafGrain.StarvationReplayShare`, `BPlusLeafGrain.SweepStarvationShare`, `LatticeWalGcScheduler.ObserveAndHealBlockedTreeAsync`. | Yes: `LatticeWalGcSchedulerCadenceTests.A_pass_with_one_free_replay_slot_spends_it_on_the_floor_holder_not_a_leaf_above_it`, `LatticeWalGcSchedulerCadenceTests.A_pass_re_drives_a_refused_floor_holder_once_a_sibling_frees_the_slot_instead_of_leaving_it_to_a_later_pass`, `LatticeWalGcSchedulerCadenceTests.Reactivation_fan_out_is_one_while_a_target_of_the_drives_sheds`. |
| `PassRearm` | Finish the drained pass and admit a later cadence/backoff episode; preserve non-exhausted budget debt. While the target sheds, the next pass waits until its deferral is overdue. | `LatticeWalGcScheduler.ObserveAndHealBlockedTreeAsync`, `LatticeWalGcScheduler.TryAdmitPass`. | Yes: `LatticeWalGcSchedulerCadenceTests.ExecuteAsync_refunds_admission_refusals_after_a_prior_completed_drive`, `LatticeWalGcSchedulerCadenceTests.A_shedding_census_target_defers_the_pass_and_an_overdue_one_runs`. |
| `TimerTick` | Check a live frozen checkpoint against the WAL head and invalidate the refresh witness at each threshold. | `BPlusLeafGrain.OnCoverageLagTimerTickAsync`, `BPlusLeafGrain.OnCheckpointStallFastTickAsync`, `BPlusLeafGrain.IsCheckpointStalledBehindLiveDataAsync`. | Yes: `BPlusLeafGrainTests.Coverage_stall_timer_caught_up_leaf_never_requests_a_replay_permit`, `BPlusLeafGrainTests.Coverage_stall_timer_refreshes_its_phase_on_every_refused_or_deferred_opportunity`, `BPlusLeafGrainTests.Fast_stall_check_never_drives_a_leaf_the_local_timeline_shows_caught_up`. |
| `TimerDispatchDrive` | Deliver the interleaving one-shot callback, not a drive awaited by the timer turn. While the target sheds, a drive that is not overdue yields as it does to queued replays, and an overdue one is still held to the one-slot GC share. | `BPlusLeafGrain.DispatchTimerDriveAsync`, `BPlusLeafGrain.TryAdmitCoverageLagDrive`, `BPlusLeafGrain.YieldCoverageLagDriveToShedding`. | Yes: `BPlusLeafGrainTests.Coverage_timer_dispatch_releases_the_turn_while_storage_is_pending`, `BPlusLeafGrainTests.A_shed_catch_up_drive_takes_no_permit_makes_no_storage_call_and_stays_owed_and_resident`, `BPlusLeafGrainTests.An_overdue_drive_runs_returns_its_trickle_tokens_and_ends_its_deferral`. |
| `DriveOpportunity` | Consume one budget opportunity, optionally bank one earned offset, and return capacity at the bound. | `BPlusLeafGrain.DriveStarvedCheckpointAsync`, `BPlusLeafGrain.ReleaseStarvationReplayPermit`. | Yes: `BPlusLeafGrainTests.DriveStarvedCheckpointAsync_releases_its_replay_permit_while_the_slice_read_is_still_parked`, `BPlusLeafGrainTests.DriveStarvedCheckpointAsync_advances_the_checkpoint_of_a_leaf_that_is_already_resident`. |
| `ReArm` | Refresh the phase for this opportunity, including refused/deferred work. | `BPlusLeafGrain.IsCheckpointStalledBehindLiveDataAsync`. | Yes: `BPlusLeafGrainTests.Coverage_stall_timer_refreshes_its_phase_on_every_refused_or_deferred_opportunity`. |
| `RefusalWindowTick` | An elapsed refusal window ends conditional timer yielding. | `BPlusLeafGrain.TryAcquireStarvationReplayPermit`. | Yes: `StarvationReplayAdmissionTests.A_single_slot_share_stops_yielding_once_the_sweep_refusal_is_older_than_the_window`. |
| `ColdReturn` | Ordinary holder returns physical capacity without changing GC reservations. | `BPlusLeafGrain.TryAcquireStarvationReplayPermit`. | Yes: `WalGcStarvationDriveCoyoteTests.Sweep_timer_and_cold_returns_preserve_reservations_and_conditional_headroom`. |
| `WalAppend` | Later WAL work makes a previously caught-up checkpoint eligible again. | `BPlusLeafGrain.IsCheckpointStalledBehindLiveDataAsync`. | Yes: `BPlusLeafGrainTests.Coverage_stall_timer_caught_up_leaf_never_requests_a_replay_permit`. |
| `DeleteTree` | Deletion invalidates future reactivation, without rewinding durable pins. | `LatticeWalGcScheduler.TryReactivateBlockedLeafAsync`. | Yes: `LatticeWalGcSchedulerCadenceTests.ExecuteAsync_does_not_reactivate_a_blocked_leaf_of_a_deleted_tree`. |
| `SheddingChange` | The load gate's verdict for the target changes: a tripped window enters shedding, and a clean recovery window followed by a paced release leaves it; a trip while resuming sheds again. | `IEstateLoadInput.ReportTrip`, `EstateLoadTargetMachine`, `EstateLoadGovernor`. | Yes: `EstateLoadTargetMachineTests.Trip_from_normal_enters_shedding_at_once_with_its_cause_and_evidence`, `EstateLoadTargetMachineTests.Shedding_stays_until_the_recovery_window_has_passed_clean_then_resumes`, `EstateLoadTargetMachineTests.A_window_in_which_every_caller_fit_releases_to_normal_with_the_episode_counts`, `EstateLoadTargetMachineTests.A_trip_while_resuming_returns_to_shedding_and_resets_the_release`. |
| `DeferralExpires` | A due pass the gate deferred reaches `EstateLoadSheddingMaxDeferral` and is answered `Overdue`; its age survives a recovery and a new episode, and the scheduler re-asks often enough to keep its oldest-first place. | `IEstateLoadGate.TryAdmit`, `LatticeWalGcScheduler.TryAdmitPass`. | Yes: `LatticeWalGcSchedulerCadenceTests.A_deferral_keeps_its_stamp_through_a_recovery_and_a_new_episode_and_runs_overdue_at_max_deferral`, `LatticeWalGcSchedulerCadenceTests.Overdue_passes_take_the_census_trickle_token_oldest_first_whatever_the_registry_order`, `EstateLoadGovernorTests.Work_deferred_for_the_maximum_runs_overdue_on_the_trickle_token`. |
| `CallArrive` | Queue a foreground call independently of parked background storage. | `BPlusLeafGrain.DispatchTimerDriveAsync`. | Yes: `BPlusLeafGrainTests.Coverage_timer_dispatch_releases_the_turn_while_storage_is_pending`. |
| `CallServe` | Service the queued call when the timer turn has returned. | `BPlusLeafGrain.DispatchTimerDriveAsync`. | Yes: `BPlusLeafGrainTests.Coverage_timer_dispatch_releases_the_turn_while_storage_is_pending`. |
| `Stutter` | No protocol step. | No production counterpart. | Not applicable. |

## Property mapping

| Spec property | Production property | Detector |
|---------------|--------------------|----------|
| `TurnNotHeldAcrossDrive` | Pending storage does not prevent a foreground turn from completing. | Yes: `BPlusLeafGrainTests.Coverage_timer_dispatch_releases_the_turn_while_storage_is_pending`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Finite-domain representation sanity, not a production representation. It retains its own paired experiments. |
| `CoreInitRefined` | Model-to-model refinement obligation onto WalGcStarvationDrive; no production counterpart. It retains its own paired experiments. |
| `CoreStepRefined` | Model-to-model refinement obligation onto WalGcStarvationDrive; no production counterpart. It retains its own paired experiments. |
| `CoreFairnessRefined` | Model-to-model refinement obligation onto WalGcStarvationDrive; no production counterpart. It retains its own paired experiments. |

<a id="property-classification"></a>

## Property classification (issue #2321)

TypeOK and CoreInitRefined are state safety. CoreInitRefined is the invariant
`fresh => Core!Init` over the explicit `fresh` marker, which `MarkedInit` sets
and every `MarkedStep` clears, so it constrains exactly the initial states and
does not depend on TLC's search depth. CoreStepRefined is action safety: every
step maps to a core step or a core stutter. CoreFairnessRefined checks the
core's fairness conditions on the projected behaviour, and
TurnNotHeldAcrossDrive is temporal liveness.

### Mutation classification

Every mutation is an **action perturbation**: an anchored edit of the action
named in its `PERTURBS` header, or of a definition for the domain check. None
is a transition splice. TurnNotHeldAcrossDriveCallNeverServed is the historical
experiment for the relocated obligation. The CoreStepRefined experiments each
break one action of this module so that it no longer projects to a core step;
CoreInitRefinedRefusalWindowOpen starts in a state the core does not admit;
CoreFairnessRefinedReArmUnfair removes a fairness condition the core requires.
CoreStepRefinedSheddingChangeExpiresDeferral and
CoreStepRefinedDeferralExpiryEndsShedding perturb the load gate's two
environment actions (#6916) so that one step changes both the verdict and the
deferral age, which no core step does.

## Detectors

TurnNotHeldAcrossDrive maps to the same timer detector as the core's
TurnReleased. The refinement properties are model-to-model obligations and have
no production detector.

## Defect mutations whose fixes have landed

The production turn-retention defect
[#4949](https://github.com/NSTA1/Orleans.Lattice/issues/4949) was repaired by
[PR #4950](https://github.com/NSTA1/Orleans.Lattice/pull/4950).
The shared real
`BPlusLeafGrainTests.Coverage_timer_dispatch_releases_the_turn_while_storage_is_pending`
rejects the production timer's non-interleaving registration. This witness
retains the original foreground-call obligation:
`TurnNotHeldAcrossDriveCallNeverServed` suppresses `CallServe` and checks
foreground progress explicitly. It is not the same edit as restoring timer
turn retention, and does not establish an independent historical production
fix. The core's historical section records the shared admission, refusal,
ordering and rearm lineage.

The `CoreInitRefined`, `CoreStepRefined` and `CoreFairnessRefined` mutations
test model-to-model projection, not historical production defects. They have
no production detector or fixing PR of their own; the checked bound and
parametric argument remain qualified below.

## Deliberate abstraction gaps

- **Checked only at a small bound.** TLC checks the refinement only at this
  module's small bound (`LeafCount = 1`, `Ceiling = 1`, `StallTicks = 1`, with a
  flapping load-gate verdict). That
  run does not range over two-leaf rank, running or credit states, or over the
  core's `Ceiling = 4`, and is supporting evidence only. A larger refinement
  instance was measured outside CI and did not finish within the twenty-minute
  cap; it carries no claim.
  No production symbol: the gap describes how the instance is checked, not a
  production mechanism.
- **The refinement at any constants is argued.** The refinement at any constants
  is argued, not checked: the parametric action, enabledness and fairness
  argument, including finite stall progress and the CallServe transfer, is in
  the core note's "Composition for any leaf count" section, together with a
  table of which claims are checked by TLC, by the composition test or by
  argument. The core's guarantees at its larger bounds transfer to this module,
  and so to the original model, through that argument.
  No production symbol: the gap is about a model-to-model refinement, not a
  production mechanism.
- **A second, local tick enables the same stall check (#6145).** Production
  also runs `BPlusLeafGrain.OnCheckpointStallFastTickAsync` on a short cadence.
  It reads only process-local WAL append evidence, makes no grain call, and
  when that evidence shows appends past the pin it dispatches the same
  single-flight `BPlusLeafGrain.DispatchTimerDriveAsync`. It is one more
  enabling schedule of `TimerTick`, and the drive it dispatches is unchanged, so
  it stays within the abstracted stall clock. The stall predicate no longer
  requires live rows, which also stays within it: the model never conditioned
  `TimerTick` on row count. The tick yields while replays queue, like the
  stalled drive above.
  Production symbols: `BPlusLeafGrain.OnCheckpointStallFastTickAsync`,
  `BPlusLeafGrain.DispatchTimerDriveAsync`,
  `BPlusLeafGrain.IsCheckpointStalledBehindLiveDataAsync`.
