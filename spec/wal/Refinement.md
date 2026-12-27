# Refinement note: WAL durability lifecycle to production

This note maps [`WalDurability.tla`](WalDurability.tla) - the leaf-side WAL
durability lifecycle with crash-anywhere recovery - to the Orleans.Lattice code
that plays each role, so the model and the runtime artefact are traceably the same
protocol and any divergence is visible. The shard-move half of the WAL lives in
[`WalMove.tla`](WalMove.tla) and has its own note,
[`MoveRefinement.md`](MoveRefinement.md).

What the model guarantees, in plain terms: an acknowledged write is never lost or
skipped by the leaf that owns it, outside a purge, which deletes a marked leaf's
writes by contract. It survives a crash of its owner; the GC never trims it before
the owner's durable snapshot holds it; no reader is shown an offset above one still
in flight; a recovering leaf never falls off the log and never resumes past a write
it does not hold; and, under the spec's fairness, every acknowledged write is
eventually applied and the log eventually reclaimed. The property mapping below
states each guarantee and names the production tests that detect its loss.

It is a **documented mapping, not a machine-checked refinement proof**. Three gates
keep it honest about what it names: the staleness gate resolves every backticked
`Type.Member` against `src/`; the detector gate resolves every test the Detector
column names against `test/` and requires every row whose Detector reports a gap
(`None` or `Partial`) to cite an issue; and
the coverage gates require a row for every action in `Next` and every property the
cfg checks. None of them checks that a row's claim is TRUE. That was done by reading
production and, for every Detector, by perturbing production and watching the named
test go red (the log is in the pull request that introduced this note).

## Model scope in one paragraph

One WAL partition of three offsets is shared by two leaves. Every write belongs to
`l1`; `l2` owns nothing in the partition, which is the common production case
(keys hash across every partition) and the reason a checkpoint must be a read
position. A budget of one fault - a shard crash, an abandoned flush, a leaf stop, a
failed persist or a failed capture - bounds the environment; the three fault-free intended-design stutters
(`ActivateLoadFail`, `ActivateRowless`, `ReplayFaultRearm`) cost nothing. The base model
checks 420,733 distinct states to depth 35 with every safety and liveness property.
The `TwoFaults` variant (`WalDurability.TwoFaults.cfg`) checks every safety invariant
and all four action properties with a budget of two faults: 3,240,231 distinct states to depth 42. The `SnapshotLoss`
variant lets the environment destroy a leaf's snapshot or its row, and the operator
purge a tree, at two faults: 5,070,839 distinct states to depth 42. The `WarmLeaf` variant has no
faults: 17,041 distinct states to depth 28, with every property checked.

## Polling dispatch refinements

`WalLogSubscriber.DrainAsync` may omit the page read for a partition whose
readable-head probe is at or below its next-needed offset. This is a stuttering
step: no read position, HLC or durable checkpoint advances for that partition.
The decision lives only within the drain; the next drain probes again, so a late
flush or a concurrent append is deferred, not lost. Backlogged partitions retain
both the pre-read tail probe and the post-jump fall-off probe. Existing cursor and
per-partition offset pins are still reported even on an entirely idle drain.

`WalCommitLogReader.GetTailOffsetAsync` delegates to the combined WAL-grain tail
read. Its watermark capability check, provider-read ordering, overflow clamp and
conservative no-watermark fallback are unchanged. No append, flush, trim or pin
protocol transition is elided. The trim-watermark and read-side fall-off detectors
below still exercise the production path. Idle dispatch and next-drain recovery
are covered by the `WalLogSubscriberTests` idle-read-elision cases.

The pre-read head probes for distinct partitions are issued as one bounded,
overlapped wave rather than serially. Each probe is a pure read of an independent
partition's readable head and no decision is taken until all have returned, so the
observed heads are those a serial interleaving could have returned. The drain
reports those heads, and a view maintainer whose drain read and applied nothing
folds its lag from them instead of probing each head again. That reuse is a
stuttering step: no offset advanced between the probe and the fold, and lag is a
reported gauge, never an input to a checkpoint. A drain that applied entries
still re-probes, so arrivals during the apply are counted.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `next` | The partition's offset allocator | The WAL shard's next sequence, advanced by `WalOffsetAllocationCore.Assign` under the shard's state gate inside `WalShardGrain.AppendAsync` and reported by `WalShardGrain.GetNextSequenceAsync`. |
| `inflight` | Appends assigned an offset whose flush has not landed | The shard's in-flight flush chain (`WalShardGrain.StartFlush`, `WalShardGrain.FlushAsync`); the oldest in-flight start is what `WalShardGrain.DurableContiguousTailOffset` feeds `WalShippingWatermark.DurableContiguousTail`. |
| `occ` (and `durable`, the occupied offsets) | The stored entries, each with its occupant: the write the shard acknowledged there, starting a batch (`acked`) or continuing the batch before it (`ackedMid`), or an abandoned call that landed late (`late`). After a cross-silo move the predecessor's rows are `ackedPrev` and `latePrev`; `dup` is an offset two batches with different starts both hold | Entries the partition's `IWalStorageProvider` has durably flushed and the GC has not trimmed. The in-memory and file providers refuse an occupied offset. The Azure Table provider inserts its phase-1 entry rows and phase-2 manifest rows with `Add`, but keys them by the batch's start offset (`AzureTableWalStorageProvider.BuildBatchPartitionKey`), so they are create-only per batch start, not per offset: a batch with another start can write an offset inside an existing batch, which `dup` records (issue #5810). Naming the occupant is enough to see a collision (issue #5799). |
| `tail` | Oldest readable offset | The provider's oldest retained offset, read by the fall-off checks through `ICommitLogReader.GetTailOffsetAsync` and `ILeafReplayCoordinatorGrain.GetTailOffsetAsync`. |
| `acked` | Writes acknowledged to their writer | Appends whose `WalShardGrain.AppendAsync` completed, which this module takes to happen only after their flush landed. For the Azure Table provider in its default mode that was false before #7016: see the gap "A confirmed write is a stored one". |
| `orphans` | Abandoned appends that may still land | Provider calls `WalAbandonedFlushRegistry` holds: flushes `WalShardGrain` stopped waiting for at their deadline or under an expired drain budget, and provider faults whose outcome is unknown until the provider's settle signal completes (issue #6116), never acknowledged (issue #4621). |
| `hidden` | Abandoned calls the shard's current activation cannot see | A predecessor activation's calls on another silo: `WalAbandonedFlushRegistry` is process-wide, so a reactivation on the same silo sees them and one on another silo sees none. Only the `CrossSilo` variant reaches it. |
| `ct` | The store's `TAIL` row | The Azure Table provider's per-shard `TAIL` row (`AzureTableWalStorageProvider.TailRowKey`), the committed tail recovery reads (`AzureTableWalStorageProvider.GetHighestOffsetAsync`) and the TAIL commit fence's condition (issue #5810). Tracked only with `WithCrossSiloMove`; with one silo it equals the highest stored offset. |
| `curFresh`, `prevFresh` | Whether the current activation's provider instance, and its predecessor's on another silo, hold a current view of `TAIL` | `WalShardCommitFence` on each `AzureTableWalStorageProvider` instance: a held `TAIL` ETag that still matches the row, under the instance's fence generation. **Abstraction:** the ETag, the generation and the known flag are one boolean per instance; a refused or failed conditional write (`WalShardCommitFence.Invalidate`) makes it false and the next `TAIL` read (`WalShardCommitFence.Fill`) true again. A held ETag is adopted from a phase-2 replay proof only when the row carries the instance's own commit nonce (`AzureTableWalEntity.CommitNonce`), so a same-value re-stamp by another instance never makes it true. |
| `resyncing` | The allocator's pending re-seed | The shard's sticky failure after a flush failure (`WalShardGrain.HandleFlushFailureAsync`), which refuses appends until its resync, and a new activation's recovery in `WalShardGrain.OnActivateAsync`, before which it allocates nothing. |
| `up[l]` | A leaf activation exists | A live `BPlusLeafGrain` activation whose activation replay has been armed (`BPlusLeafGrain.ExecuteActivationReplayAsync`). |
| `cache[l]` | The in-memory projection | `BPlusLeafGrain` entry cache (`LeafEntryCache`), rebuilt on every activation from a snapshot and the WAL. Modelled as the set of owned offsets it holds; values are abstracted away. |
| `replayRequested[l]` | A scheduled bounded replay slice | Activation arms replay; a populated resident leaf's timer or an empty floor-holder's GC drive schedules another slice. Foreground appends do not schedule replay. This abstracts successful timer registration after durable identity seeding, finite stall thresholds and eventual admission. |
| `rp[l]` | The leaf's read position (pending or persisted) | The pending checkpoint map in `BPlusLeafGrain.Projection` (`_pendingCheckpointOffsetsByPartition`) over the persisted slot; `max(rp, stCp)` is `BPlusLeafGrain.GetCurrentCheckpointForPartition`. It is a READ position: `BPlusLeafGrain.ReplayPartitionAsync` advances it over entries it skips as another leaf's work (#2270). |
| `stCp[l]` | The activation's belief about its persisted checkpoint | `LeafNodeState.ProjectionCheckpointOffset` / `LeafNodeState.ProjectionCheckpointOffsetsByPartition` in `state.State`, read through `BPlusLeafGrain.GetPersistedCheckpointForPartition`. |
| `durCp[l]` | What grain storage holds | The checkpoint carried by the last successful `WriteStateAsync` of the leaf's state. |
| `anchor[l]` | The checkpoint an activation started from | The value `BPlusLeafGrain.TryRehydrateFromSnapshotAsync` writes into `state.State` from the snapshot's coverage without persisting it, or the stored checkpoint on a cold start. Modelling device: it exists so `PersistedBeliefHonest` can admit that deliberate, unpersisted rehydrate belief and nothing else. Its value `Discarded` marks an activation a projection rebuild has emptied (`BPlusLeafGrain._projectionDiscarded`, issue #6961). |
| `clk[l]` | The leaf's persisted clock is past Zero | `LeafNodeState.Clock`; `BPlusLeafGrain.ReportCursorIfActiveAsync` publishes nothing while it is Zero. The model treats the clock as live when it is persisted past Zero or the projection holds a row. |
| `cov[l]` | Snapshot coverage the activation has recorded | `BPlusLeafGrain.DurableSnapshotCoverageForPartition`, raised only by `BPlusLeafGrain.RecordDurableSnapshotCoverage` from a load or a capture the store kept (#3440). Per activation: lost on stop. |
| `snapCov[l]`, `snapRows[l]` | The durable snapshot | The blob `ILeafSnapshotStorageGrain.SaveAsync` keeps: `LeafSnapshotBlob.SnapshotOffsetsByPartition` and its rows. |
| `stale[l]` | Leaf latched stale (fail closed) | `LeafProjectionStaleException` raised by the cold-replay guard in `BPlusLeafGrain.ReplayWalSinceCheckpointCoreAsync` or by a `LatticeFallOffLogDetector.ClassifyAsync` loss decision; operator rebuild required. |
| `hadSnap[l]` | The leaf's durable record that it has held snapshot coverage | `LeafNodeState.SnapshotCoveredPartitions` (issue #4634): one-way per-partition flags `BPlusLeafGrain.RecordDurableSnapshotCoverage` raises on a kept capture or a load, written by `FlushDurableMaterialiserFrontierCoreAsync` in the leaf row before the publish that may rely on them. Grouped with the pin variables because it is written in the same step. Tracked only under `SnapshotLoss`. |
| `pinOff[l]`, `pinHlc[l]` | The leaf's durable materialiser pin | The pin store's per-consumer offset and frontier, merged by monotone max in `WalMaterialiserPinGrain.Merge`. `pinHlc = "zero"` with no offset is the block pin seeded by `BPlusLeafGrain.SeedDurableMaterialiserBlockPinAsync`; `pinHlc = "gone"` is an entry the GC retired (`LatticeWalGcScheduler`, `PinRetire`). |
| `row[l]` | The leaf's state row exists | `LeafNodeState` in grain storage (issue #4654). A leaf without it serves data, and writes a first row, only when the call carries a create intent naming it (`LatticeNewLeafIntentContext.IsFor`); the separate row record (`ILeafRowRecordGrain`) is defence in depth the model does not need, since it closes no case the intent leaves open. Changes only under `SnapshotLoss`. |
| `purgeRec[l]` | The leaf's purge marker | `LeafRowRecordState.PurgeCleared` on the leaf's `ILeafRowRecordGrain` record (issue #4700, fixed by #4710): written by `ILeafRowRecordGrain.MarkPurgeClearedAsync` first when a purge reaches the leaf, kept through the clear, and reset by recovery only once the leaf's row is durable again; the shard deletes the marked records once it is purged. Changes only under `SnapshotLoss`. |
| `deleted` | The writes a purge deleted | A ghost: the acknowledged writes a leaf owned when the purge marked it. `ReadPositionHonest` is carved out for exactly these. |
| `purged` | One purge per behaviour | A ghost bounding the instance: a behaviour takes at most one purge, which may mark both leaves and is charged once to the fault budget. |
| `cleared[l]` | The purge cleared the leaf's row and recovery has not re-created it | A ghost: no production counterpart. It exists so `ClearRecorded` can state that the marker outlives the clear until the re-create. |
| `faults` | Environment fault budget | Modelling device only: the fairness ceiling (faults do not happen for ever). No production counterpart. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Append` | Offset allocation | `WalShardGrain.AppendAsync` assigns the next offset through `WalOffsetAllocationCore.Assign` under the shard's state gate. **Over-approximation:** the model appends whenever an offset remains; production appends only on a client write, a subset. | Yes: `WalShardGrainTests.AppendAsync_assigns_monotonically_increasing_sequence_numbers` and `WalOffsetContiguityCoyoteTests.Atomic_assign_keeps_every_offset_unique_and_dense`. |
| `FlushAck(o)` | Flush lands, write acknowledged, owner folds it in; or the store refuses an occupied offset | `WalShardGrain.FlushAsync` completes the append's acknowledgement when the provider's append returns. The model stores the write, moves `TAIL` and acknowledges it in this one step, which is an assumption about the provider (see the gap "A confirmed write is a stored one"). Flushes of different appends complete in any order. The owning leaf applies its own write to its cache on the foreground path without advancing its checkpoint. A flush finding its offset occupied is refused by the store's create-only rows and overlap guard, unacknowledged, and fails the shard into its resync; under the re-seed below it is unreachable (see the redundancy checks). Cross-silo, the commit is a conditional `TAIL` write on the instance's fence (`WalShardCommitFence.TryGetCondition`, `AzureTableWalStorageProvider.PhaseTwoWorker.CommitBatchAsync`): refused while the instance's view of `TAIL` is stale, and otherwise raising `TAIL` and making every other instance's view stale (`WalShardCommitFence.Advance`). A commit that landed but whose response was lost, proven by its replay (`AzureTableWalStorageProvider.ProvePhaseTwoReplayAsync`), is the same landed commit: the proof's `TAIL` read keeps the instance's view current only when the row is still the one it wrote, its value and its commit nonce (`AzureTableWalEntity.CommitNonce`), so no write of `TAIL` has intervened; any other row, a successor's same-value re-stamp (`AzureTableWalStorageProvider.RestampTailAsync`) included, leaves it stale (#5605 W7). A refusal reaches the caller as a retryable timeout, the batch's outcome decided by the resync. A write may continue the batch before it (`ackedMid`). **Abstraction:** a commit whose acknowledgement was lost and is later proven by replay is the model's one landed step. **Over-approximation:** the model also acknowledges a write whose owner is not active, without the apply; production routes a write through an active leaf, so the model's set of acknowledged-but-unapplied writes is a superset. | Yes: `WalShardGrainTests.AppendAsync_hung_provider_flush_faults_with_timeout_when_deadline_elapses` - an append whose flush never lands does not complete; the refusal by `WalShardGrainTests.Two_activations_issuing_the_same_offset_never_displace_the_acknowledged_write` and `AzureTableWalStorageProviderOverlapIntegrationTests.A_second_writer_reissuing_an_acknowledged_batchs_offsets_is_refused_and_changes_no_row` (red when phase-1 entry rows are upserted rather than inserted); the fence by `PhaseTwoWorkerTests.A_refused_tail_write_invalidates_the_fence_and_refuses_the_claims_made_under_it`, `AzureTableWalStorageProviderPhaseTwoReplayTests.A_batch_claimed_while_an_earlier_commit_is_resent_commits_once_that_commit_is_proven_durable`, `AzureTableWalStorageProviderPhaseTwoReplayTests.A_batch_claimed_during_a_resend_is_refused_when_a_successor_restamped_TAIL_at_the_same_value` and `AzureTableWalStorageProviderOverlapIntegrationTests.A_steady_run_of_appends_commits_under_the_fence_with_no_extra_round_trip`. |
| `ShardCrash` | WAL shard process lost | Unflushed appends are lost with the process; the next activation recovers the allocator from the provider's highest stored offset through `WalOffsetAllocationCore.RecoveredNextOffset`. An abandoned provider call does not survive to land below a reader: the in-memory and file providers' writes die with the process, and the Azure Table provider rolls a late phase-1 row forward in order or back (`ReconcileAsync`). A call a predecessor abandoned on another silo runs in a process this crash does not kill, so it stays in motion, still hidden. Cross-silo, recovery reads the `TAIL` row (`ct`), fills the new instance's fence from it, and re-stamps it through `AzureTableWalStorageProvider.ReconcileAsync`, as `ShardRecover` does. A grain activation lost on a silo that keeps running is `ActivationLoss`. **Over-approximation:** the crash may happen between any two actions. | Yes: `WalOffsetAllocationCoreTests.A_recovered_allocator_resumes_one_past_the_highest_stored_offset` and `WalShardGrainTests.AppendAsync_recovers_offset_counter_from_provider_on_initialization`, which drives the same core through the grain's test seam. |
| `ActivationLoss` | WAL shard grain activation lost on a running silo | A deactivation, or a reactivation elsewhere: the activation's provider calls keep running, so every in-flight flush loses its acknowledgement and stays in motion (`WalAbandonedFlushRegistry` records it), and the next activation recovers the allocator (`ShardRecover`) before it allocates. A successor on the same silo sees those calls; one on another silo cannot (`hidden`, the `CrossSilo` variant), and the predecessor's provider instance keeps the view of `TAIL` it had (`prevFresh`). Costs a fault. | Yes: `WalShardGrainTests.A_reactivated_shard_never_reissues_an_offset_beneath_its_predecessors_abandoned_flush` and `WalShardGrainTests.A_reactivated_shard_is_held_below_its_predecessors_abandoned_flush_until_it_settles`; for a successor on another silo, `AzureTableWalStorageProviderOverlapIntegrationTests.A_second_writer_reissuing_the_offsets_of_a_batch_still_in_motion_is_refused`. |
| `Resync` | The post-failure resync re-seeds the allocator | `WalShardGrain.HandleFlushFailureAsync` waits for the later slots' flushes, reconciles the store and re-seeds the next offset to `WalShardGrain.RecoveredNextOffsetPastAbandoned`: one past the highest stored offset, raised past the end of every abandoned window still in motion (`WalAbandonedFlushRegistry`), read both before and after the tail read, and raised past the end of every earlier flush of its own still in flight (`WalShardGrain.InFlightPredecessorEndLocked`, #6342). It does not wait for those calls; a call that never lands leaves a hole readers settle past (#4621). Cross-silo, the store's highest offset is the `TAIL` row, and the reconcile re-stamps it (`AzureTableWalStorageProvider.RestampTailAsync`), as `ShardRecover` does, and refills the instance's fence: a refused conditional write first invalidated it, moving its generation on, so nothing claimed under the old generation is committed (`WalShardCommitFence.Invalidate`, `WalShardCommitFence.Reset`). **Abstraction:** the model re-seeds atomically, so the window snapshot taken before the tail read is not expressed (see the gaps). Same-silo, `Resync` fires with flushes still in flight and re-seeds above them (`OffsetContiguityResyncBeneathPredecessorInMotion` is red on `OffsetContiguity` when it does not); in the `CrossSilo` variant the generation is abstracted by `Resync` waiting for the in-flight flushes, each refused while the view is stale. | Yes: `WalShardGrainTests.A_resync_never_reissues_an_offset_beneath_a_successor_flush_still_in_motion`, `WalShardGrainTests.The_resync_after_a_failed_flush_does_not_reissue_a_predecessor_window_still_in_motion` and `WalShardGrainTests.A_window_that_settles_during_the_tail_read_is_still_skipped`; the refilled fence by `PhaseTwoWorkerTests.A_commit_claimed_under_an_older_generation_is_refused_without_a_submit` and `WalShardCommitFenceTests.A_fill_raises_a_bounded_guard_to_the_observed_tail`. |
| `ShardRecover` | A new activation recovers the allocator | `WalShardGrain.OnActivateAsync` reconciles the store and re-seeds through the same `WalShardGrain.RecoveredNextOffsetPastAbandoned`, past every window its predecessor abandoned on this silo. Cross-silo, the reconcile (`AzureTableWalStorageProvider.ReconcileAsync`, through `AzureTableWalStorageProvider.ReconcileOnceAsync` and `AzureTableWalStorageProvider.RestampTailAsync`) re-stamps `TAIL` before the activation serves a read: a conditional write of the value it read, under the ETag it read, re-planned on a refusal. The new ETag puts every other instance's view of `TAIL` out of date, so a predecessor's late commit is refused by the fence (issue #5825). **Abstraction:** the re-stamp and its retries are one step; a roll-forward's own conditional `TAIL` writes, which change the ETag the same way, take its place in production. | Yes: `WalShardGrainTests.A_reactivated_shard_never_reissues_an_offset_beneath_its_predecessors_abandoned_flush`; the re-stamp by `AzureTableWalStorageProviderRecoveryRestampIntegrationTests.A_predecessors_late_lower_commit_is_refused_once_a_successor_has_recovered`, `AzureTableWalStorageProviderRecoveryRestampIntegrationTests.A_recovery_changes_tails_etag_and_keeps_its_value` and `AzureTableWalStorageProviderTrimReconcileTests.ReconcileAsync_restamps_tail_so_a_commit_under_the_etag_it_read_is_refused`. |
| `ScheduleReplay(l)` | Schedule bounded replay independently of a prior checkpoint | `BPlusLeafGrain.EnsureCoverageLagTimerAsync` registers the existing timer after durable identity seeding in `BPlusLeafGrain.SetTreeIdAsync` and `BPlusLeafGrain.InitializeSiblingAsync`, as well as on seeded activation and checkpoint persist. The callback `BPlusLeafGrain.OnCoverageLagTimerTickAsync` routes never-checkpointed leaves, and leaves whose checkpoint is stalled behind the WAL head whether or not they hold rows, through `BPlusLeafGrain.DriveStarvedCheckpointFromTimerAsync`; `BPlusLeafGrain.OnCheckpointStallFastTickAsync` dispatches the same drive sooner on process-local append evidence, and empty floor holders also use the GC starvation drive. No foreground append offset is treated as a processed prefix. | Yes: `WarmLeafCheckpointProgressIntegrationTests.Foreground_only_warm_leaf_banks_loadable_coverage_and_reclaims_its_wal` and `WarmLeafCheckpointProgressIntegrationTests.Sibling_birth_arms_progress_before_any_checkpoint` (actual runtime timer and accepted snapshot load, with real GC on the root-leaf arm; both red without their birth-time registration). |
| `ReadStep(l)` | Read the next entry of the shared stream | Activation replay and the starvation drive, both through `BPlusLeafGrain.ReplayPartitionAsync`: shown only offsets below the durable-contiguous watermark (`WalShippingWatermark.IsOffsetExposable`), which is also bounded by every unsettled abandoned call and by one past the highest stored offset (`WalShardGrain.GetReadableHeadAsync`, issue #4621), and served only once a new WAL shard activation has recovered (`WalShardGrain.OnActivateAsync` completes before the grain takes a call), folding owned entries and advancing the read position over every entry read (#2270). A read below the tail returns the surviving suffix. An opening leaf also applies the settled records above that watermark (`BPlusLeafGrain.ReplaySettledAboveGapAsync`, `WalShardGrain.ReadSettledAsync`, issue #6979) without moving the read position, so the position still advances only as modelled; that step itself is not modelled here. | Yes: `BPlusLeafGrainTests.ProjectionCheckpointOffset_advances_over_entries_the_leaf_skips`, for the step above the watermark `BPlusLeafGrainTests.Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read` and `LeafRestartBelowInFlightAppendIntegrationTests.Acknowledged_records_survive_what_a_leaf_does_while_an_earlier_append_is_in_flight`, `WalShippingWatermarkCoyoteTests.Watermark_never_ships_an_offset_above_a_prefix_hole` and `WalShippingWatermarkTests.The_first_in_flight_offset_is_never_exposable_and_the_one_below_it_is`; the head bound by `WalShardGrainTests.A_trailing_hole_is_not_exposed_when_the_post_failure_resync_fails` (red only when the `_highestStored` clamp is removed: the failure handler's resync rewinds the allocator before the call settles, so the clamp carries the bound only when that resync fails, and this test fails it), and the reader's use of that head by `WalShardGrainTests.A_head_a_reader_resumes_from_never_passes_an_offset_a_recovered_allocator_can_reissue`. |
| `Abandon(o)` | A flush misses its deadline, or the drain budget expires under it, or the provider surfaces a fault whose outcome is unknown | `WalShardGrain` faults the append's acknowledgement (an unknown outcome to its caller) and registers the still-running provider call in `WalAbandonedFlushRegistry`, process-wide and keyed by provider, tree and shard, so a reactivation in the same process sees it too. Until the call settles, `WalShardGrain.DurableContiguousTailOffset` exposes nothing at or above it (issue #4621). A provider fault is not proof that nothing landed: the Azure Table provider marks a phase-1 fault after any attempt that may still commit (a client-side timeout or cancellation, a transient status, a transport failure, or any in-place retry) through `WalAppendOutcomeUnknown`, with a settle signal that completes once the batch's first entry row is present or a bounded horizon has passed (`AzureTableWalStorageProvider.SettleUnknownPhaseOneOutcomeAsync`), and the shard registers that signal as the window's call (issue #6116). A call the flush deadline abandons is cancelled with it and can surface that cancellation, marked unknown, while its request may still commit, so the window is held until the call completes and any unknown outcome it carries settles, never on the call's completion alone; retiring it earlier is a `SettleHole` while the orphan can still `LateLand`, which the model forbids (issue #6146). **Abstraction:** a landing after the horizon is outside the model; it sits below every offset allocated since, so it collides with none, and the failed-batch record reclaims its rows. Costs a fault. | Yes: `WalShardGrainTests.ReadAsync_never_exposes_an_offset_above_an_abandoned_flush_that_can_still_land` and `WalShardGrainTests.A_reactivated_shard_is_held_below_its_predecessors_abandoned_flush_until_it_settles`, red when the watermark ignores an abandoned window or the registry is per activation; for an unknown-outcome fault, `WalShardGrainTests.A_fault_whose_outcome_is_unknown_is_fenced_until_its_late_landing_settles` (red when the shard treats the fault as a plain failure), `WalShardGrainTests.A_deadline_abandoned_call_is_fenced_until_its_unknown_outcome_settles_not_until_it_returns` (red when a deadline-abandoned window is retired on the call's completion), `AzureTableWalStorageProviderPhaseOneUnknownOutcomeTests.An_exhausted_timeout_is_an_unknown_outcome_that_settles_when_the_batch_lands` and `AzureTableWalStorageProviderUnknownOutcomeIntegrationTests.A_phase_one_attempt_that_lands_after_its_fault_is_fenced_and_then_reclaimed` (red when the provider reports it as failed). |
| `LateLand(o)` | An abandoned call lands | The provider writes the entry. Every provider refuses a write at an occupied offset and at or below its trim watermark (`InMemoryWalStorageProvider`, `FileWalShard`, the Azure Table provider's transactional `Add`), so it lands only in a gap no reader has passed. A call a predecessor abandoned on another silo (`hidden`) lands through its own provider instance: in any order, possibly below a row of its own (each instance commits phase 2 in arrival order, `AzureTableWalStorageProvider.PhaseTwoWorker`, issue #5825), at an empty offset or one another batch holds mid-batch (create-only per batch start), and only while its instance's view of `TAIL` is current (the TAIL commit fence, issue #5810). | Yes: `AzureTableWalStorageProviderOverlapIntegrationTests.A_stale_writers_later_batch_never_lands_over_a_successors_acknowledged_batch` (the fence refuses the predecessor's later batch), `WalShardGrainTests.ReadAsync_never_exposes_an_offset_above_an_abandoned_flush_that_can_still_land` (the entry is shown in order once it lands), `InMemoryWalStorageProviderTrimWatermarkTests.An_append_at_or_below_the_watermark_is_refused_and_allocation_stays_above_it` and `AzureTableWalStorageProviderOverlapIntegrationTests.A_late_manifest_row_from_an_abandoned_submit_never_displaces_an_acknowledged_batch`. |
| `SettleHole(o)` | An abandoned call settles without landing | The registry retires the window and the offset is a permanent hole; readers pass it, and the provider's trim watermark (`IWalStorageProvider.GetLowestOffsetAsync`, raised durably before any delete) tells it from a trim. A hole above every stored entry stays trailing until a later write lands above it: the watermark is bounded by `RecoveredNext`, so no reader passes an offset a recovered allocator could reissue. The partition may answer with the watermark it last read (#7058): the only trims of a live log are `GcTrim`'s, each announced to it first (`WalShardGrain.NoteTrimPendingAsync`), and an announced trim sends it back to storage. | Yes: `WalShardGrainTests.The_trim_watermark_is_read_from_storage_again_only_once_a_trim_is_announced` (the answer in memory is never behind a trim), `WalShardGrainTests.ReadAsync_releases_a_hole_once_the_abandoned_flush_settles_without_landing`, `WalShardGrainTests.A_hole_directly_above_the_trim_watermark_is_not_a_fall_off_for_the_leaf_or_the_subscriber` and `CrossClusterAtomicVisibilityTests.Shipper_tells_a_hole_above_the_trim_point_from_a_trim` (a hole is not a trim), `WalShardGrainTests.A_trim_past_a_readers_position_is_still_a_fall_off_with_the_trim_watermark` (a trim still is), and `WalShardGrainTests.Without_a_trusted_trim_watermark_a_reader_treats_the_hole_above_a_trim_point_as_trimmed` (until every silo writes the watermark). |
| `PersistCheckpoint(l)` | Persist the pending read position | `BPlusLeafGrain.FlushPendingCheckpointAsync` commits the pending advance through `BPlusLeafGrain.ApplyPendingCheckpointAdvance` and persists it. The coalescing thresholds only delay this step; the model persists any pending advance (the #3608 residual tick makes that eventual). | Yes: `BPlusLeafGrainTests.Failed_checkpoint_persist_retains_the_pending_advance_for_the_next_flush`. |
| `PersistFail(l)` | A checkpoint persist that fails | The persist throws and `BPlusLeafGrain.RollbackCheckpointCommit` restores `state.State` and keeps the advance pending (#4017). | Yes: `BPlusLeafGrainTests.Failed_checkpoint_persist_publishes_no_durable_pin_past_the_last_durably_written_checkpoint` and `BPlusLeafGrainTests.Failed_deactivation_checkpoint_persist_publishes_no_durable_pin_past_the_last_durably_written_checkpoint`. |
| `Capture(l)` | Capture a snapshot | `BPlusLeafGrain.CaptureSnapshotCoreAsync`: proceeds once any partition is proven checkpointed, declines a claim covering nothing (#2725), writes through `ILeafSnapshotStorageGrain.SaveAsync`, and records coverage only from a kept capture. The store's `LeafSnapshotStorageGrain.MergeMonotone` never lowers stored coverage; where production MERGES a regressing claim that carries every stored key, the model keeps the old snapshot outright - the same coverage over a subset of the rows - so every property that holds over the model's snapshot holds over production's. The claim refines the model's read position: while the cache is unanchored (a cold rebuild, or a rehydrate in flight) `BPlusLeafGrain.BuildUnanchoredCoverage` claims per partition only what the rebuild has provably re-read, and `BPlusLeafGrain.UnanchoredCoverageIsCapturable` declines a claim that covers nothing or regresses durable coverage (issue #4451, fixed); an anchored cache claims `BPlusLeafGrain.BuildCheckpointCoverage`. | Yes: `BPlusLeafGrainTests.Inline_capture_the_store_merges_still_advances_durable_coverage` (coverage recorded from a kept capture). For the #4451 claim, `BPlusLeafGrainTests.Capture_part_way_through_a_cold_rebuild_banks_only_the_re_read_frontier` pins the claim itself (`BuildUnanchoredCoverage`): it is the one detector red when only the claim reverts to the checkpoint. `BPlusLeafGrainTests.Capture_during_a_cold_rebuild_never_claims_coverage_its_rows_lack`, `BPlusLeafGrainTests.Deactivation_capture_during_a_cold_rebuild_never_claims_coverage_its_rows_lack` and `BPlusLeafGrainTests.Capture_while_the_snapshot_rehydrate_is_in_flight_never_claims_coverage_its_rows_lack` go red only when the claim AND the decline gate (`UnanchoredCoverageIsCapturable`) revert together. Removing only the gate is undetected by design: with the claim correct, the gate only skips a claim that covers nothing or regresses stored coverage, which the store's monotone merge would never record as a coverage regression anyway. With the claim reverted, the gate still declines the captures those three tests make, which is why only the frontier test reports a claim-only revert. |
| `CaptureFail(l)` | A capture that fails or is declined | The store declines or the write fails; the leaf records no coverage (#3440). | Yes: `BPlusLeafGrainTests.Inline_capture_declined_by_the_store_does_not_advance_durable_coverage` and `BPlusLeafGrainTests.Staged_capture_whose_commit_is_declined_does_not_advance_durable_coverage`. |
| `PublishPin(l)` | Publish the durable materialiser pin | `BPlusLeafGrain.ResolveDurablePinForPartition` resolves the pin through `LeafDurablePinCore.Resolve` and the pin store merges it (`WalMaterialiserPinGrain.Merge`). **Over-approximation:** the model may publish between any two steps; production publishes from the flush tail, the deactivation barrier, the starvation drive and the Zero-clock seed. Because the store merges by monotone max, a publication at any step yields an entitlement at least as high as any production schedule's. The never-written release is bounded by the snapshot coverage the leaf holds (issue #4456), and fires only when the leaf holds durable coverage at all: with no snapshot the block stands until a capture records coverage (issue #4523). The empty release of a leaf with a live clock (the `(clock, -1)` arm) is withheld for every partition until the replay barrier latches (`BPlusLeafGrain.WithUnreplayedPartitionsLive`, issue #4669); the model's single partition cannot reach that arm (see the gaps), and `WalPartitionReleaseModel` checks it. | Yes: `LeafEmptyReleaseBeforeReplayTests.A_cold_leaf_never_releases_a_partition_its_replay_has_not_read` (the replay barrier, real grains), `BPlusLeafGrainTests.FlushDurableFrontier_retains_block_pin_when_the_first_append_is_still_open` (a partition is empty only if no offset was ever assigned in it, issue #6979), `LeafDurablePinCoreTests.A_pending_checkpoint_never_reaches_the_pin_issue_3476` and `BPlusLeafGrainTests.Batched_pin_flush_over_an_unpersisted_advance_publishes_no_pin_past_the_persisted_checkpoint` (the covered arm), and `LeafDurablePinCoreTests.The_never_written_release_is_bounded_by_snapshot_coverage_issue_4456`, `LeafDurablePinCoreTests.The_never_written_release_needs_durable_snapshot_coverage_issue_4523`, `BPlusLeafGrainTests.Never_written_leaf_holding_a_snapshot_releases_no_further_than_its_coverage`, `BPlusLeafGrainTests.Never_written_leaf_without_a_snapshot_keeps_its_block_pin` and `BPlusLeafGrainTests.Never_written_leaf_releases_once_a_kept_capture_covers_its_persisted_checkpoint` (the never-written arm). |
| `GcTrim` | Trim the stream's prefix | `LatticeWalGc.ApplyDurableMaterialiserFloorAsync` computes the offset floor and marks the partition of a standing block pin blocked, which withholds both the cursor predicate and the offset admission there; `LatticeWalGc.TrimShardAsync` trims the prefix whose every entry `WalGcTrimCore.IsEntryEligible` admits under `WalGcOffsetAdmission.Admits`, and its scan stops at the durable offset floor itself. A block pin whose leaf reports no durable offset at all is held more widely still: it leaves the offset census incomplete, which holds the whole tree before any scan. A consumer holding an override hold whose offset is still `-1` is read as a block pin too (issue #4641): `LatticeWalGc` reads each partition's head bound, then the holds, then the offset census, and that order is what keeps a hold raised mid-pass from being missed by a trim that reaches its write. A partition may take as its head bound a head read on an earlier pass (issue #6790) when its last scan stopped on a still-refused first entry, or when two consecutive passes read the same head, so a partition being written always reads its head fresh: the read still precedes the holds and the census, and an older head is only a lower bound, so the trim can reach less, never more - a stutter step of `GcTrim`. A pin stored after the census is asked for before each delete (`LatticeWalGc.LowerToNewPinsAsync`, issue #7008): a real offset lowers the trim, and a block pin ends the partition for this pass. That trims less than this row allows, never more. A pin stored while one delete step runs can still be passed; the model takes the trim in one step and does not explore it. The deferral is bounded: the reused head is dropped once a scan meets an entry past it, and after five minutes in any case. A partition whose head two consecutive passes both read as empty (`-1`) is likewise taken as empty without a fresh read, but that verdict only exempts its block pin from the blocking report: the pin still holds the partition, so the trim is unchanged and a stale "empty" can never trim or reclaim an appended entry, only delay its report until the cached head is dropped (a scan meeting the entry, or the five-minute expiry when the pass returns before any scan). The model has no stamps, so it cannot express the hold; `WalPartitionReleaseModel` checks it. The model never trims past an append still in flight: implied while any pin holds the floor, and once a purge or a row loss has retired every pin, production's provider refuses such an append below its trim watermark (#4621), which is safe and not explored. **Over-approximation:** the model trims to the durable offset floor alone; production additionally bounds the trim by uncovered consumers' cursors, causal frontiers and buffer pins, and a configured retention TTL is a retention event the model does not take, whose overtaken consumers detect and recover (see "Retention TTL"). | Yes: `LatticeWalGcOffsetEntitlementTests.RunOnceAsync_offset_admission_still_stops_at_the_floor_and_attributes_it` (the scan stops at the durable offset floor), `LatticeWalGcOffsetEntitlementTests.RunOnceAsync_a_block_pin_holds_its_own_partition_while_the_pass_trims_the_others` (a block pin that abstains from the offset floor holds its own partition on a pass that does reach the scan) and `WalGcTrimFloorCoyoteTests.Min_cursor_floor_never_trims_past_the_slowest_consumer` (the trim core never passes the slowest consumer); the override hold by `WalOverrideHoldTests.A_trim_keeps_a_replicated_write_stamped_below_an_empty_release_frontier` (red when the GC ignores holds) and `WalMaterialiserPinGrainOverrideHoldTests.A_hold_stands_until_a_real_offset_lands`; the cached empty head by `LatticeWalGcEmptyWalZeroPinTests.RunOnceAsync_an_append_after_a_confirmed_empty_head_is_retained_and_reported_once_the_cache_expires`; a pin stored during the pass by `TrimDuringShardSplitIntegrationTests.No_trim_passes_a_pin_that_is_stored_while_it_runs` (red when the pass does not ask again). |
| `LeafStop(l)` | Leaf activation ends | A crash, a silo restart or a deactivation: the entry cache, the pending checkpoint map and the recorded coverage are per activation and lost; grain state and the snapshot survive. The next activation sees an empty cache and takes the `-1` cold override unless a snapshot rehydrates. | Yes: `LeafReplayStartPolicyTests.An_absent_snapshot_over_an_empty_cache_replays_cold` and `BPlusLeafGrainTests.Cold_rebuild_over_a_lost_prefix_throws_and_never_captures`. |
| `Rebuild(l)` | An operator rebuilds the leaf's projection | `BPlusLeafGrain.RebuildProjectionFromWalAsync`: retires the replay, empties the cache and resets every checkpoint in memory, and keeps a readable snapshot, the clock and the recorded coverage. Reached only under the `Rebuild` variant. From here until `RebuildEnded`, `Capture` is refused (`BPlusLeafGrain._replayBarrierRetired`, checked in `BPlusLeafGrain.CaptureSnapshotCoreAsync`) and `PublishPin` releases nothing (`BPlusLeafGrain._projectionDiscarded`). | Yes: `BPlusLeafGrainTests.Rebuild_keeps_the_stored_snapshot_when_a_drive_runs_while_its_persist_is_in_flight`, `BPlusLeafGrainTests.Rebuild_keeps_the_stored_snapshot_when_a_drive_was_already_reading_the_log` and `BPlusLeafGrainTests.Rebuild_does_not_release_the_block_pin_of_a_leaf_whose_rows_only_the_log_holds`. |
| `RebuildPersisted(l)` | The reset row reaches storage | The persist in `BPlusLeafGrain.RebuildProjectionFromWalAsync`. The leaf's row writes are serialised, so it lands before a checkpoint that a drive persists after it. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_takes_snapshots_again_after_it_reactivates` and `BPlusLeafGrainTests.Interleaved_SetParentAsync_persist_never_overlaps_an_ungated_persist`. |
| `RebuildEnded(l)` | The activation ends, whether the reset row was stored or not | `BPlusLeafGrain.RebuildProjectionFromWalAsync` deactivates the leaf after its persist, and also when that persist fails. | Yes: `BPlusLeafGrainTests.Rebuild_whose_persist_fails_deactivates_instead_of_serving_an_empty_leaf` and `BPlusLeafGrainTests.Rebuilt_leaf_takes_snapshots_again_after_it_reactivates`. |
| `Activate(l)` | Activation and its replay start | `BPlusLeafGrain.ExecuteActivationReplayAsync`: `BPlusLeafGrain.TryRehydrateFromSnapshotAsync` loads the snapshot, records its coverage and lowers the checkpoint to it; otherwise `LeafReplayStartPolicy.Decide` takes the cold override and replays the whole readable WAL, or fails closed when a snapshot that exists failed to load. A leaf with no state row activates only under a create intent its surviving evidence does not refuse (`ActivateRowless`, issue #4654). Both fall-off checks - `LatticeFallOffLogDetector.ClassifyAsync` on the warm path and the cold-replay guard - route through `WalFallOffCore.IsPrefixLost`. A warm activation replay does not ask the detector about a partition whose probed head is at or below its checkpoint (issue #6166): it reads nothing there, and `IsPrefixLost` would need the tail past a head it has just probed, which no trim below this leaf's pin reaches; the replay that next reads the partition classifies it. | Yes: `BPlusLeafGrainTests.Activation_rehydrates_cache_from_snapshot_when_offset_exceeds_checkpoint`, `BPlusLeafGrainTests.Activation_hydrates_empty_cache_from_snapshot_older_than_persisted_checkpoint`, `WalFallOffCoreTests.The_first_needed_offset_is_the_one_after_the_checkpoint`, and for a checkpoint of 0 (`FallsOff`'s `cp >= 0`, issue #4433) `WalFallOffCoreTests.A_zero_checkpoint_still_needs_offset_one_issue_4433`, `LatticeFallOffLogDetectorTests.ClassifyAsync_with_zero_checkpoint_and_offset_one_trimmed_triggers_WAL_trim` and `BPlusLeafGrainTests.Cold_rebuild_over_a_durable_zero_checkpoint_whose_next_offset_was_trimmed_throws`. |
| `ActivateLoadFail(l)` | A snapshot that exists fails to load, or one that existed has vanished | **A stutter:** the activation fails closed and is retried. Production has matched this since issue #4450 was fixed: `LeafReplayStartPolicy.Decide` answers `FailClosed` for a failed load over an empty cache, the activation throws `LeafSnapshotUnavailableException` rather than cold-replaying a WAL trimmed under that snapshot, and `ILattice.RebuildLeafProjectionAsync` is the operator's recovery path. A storage fault on a leaf with no snapshot also fails closed; nothing changes, which the spec admits as a stutter. Since issue #4634 an ABSENT snapshot on a leaf whose row records held snapshot coverage (`LeafNodeState.SnapshotCoveredPartitions`) fails closed the same way, whatever the WAL's tail reads: the pin store keeps the entitlement the vanished snapshot licensed, so a cold rebuild started while the tail still reads 0 can have its prefix trimmed under it. | Yes: `LeafReplayStartPolicyTests.A_failed_load_over_an_empty_cache_fails_closed`, `BPlusLeafGrainTests.Failed_snapshot_load_over_a_trimmed_wal_prefix_fails_the_replay_instead_of_coming_up_from_the_suffix` and `BPlusLeafGrainTests.Failed_snapshot_load_over_an_intact_wal_fails_the_replay_closed_too`; for a vanished snapshot `VanishedSnapshotColdStartIntegrationTests.A_cold_start_over_a_vanished_snapshot_does_not_silently_lose_the_prefix_it_covered` (real grains), `BPlusLeafGrainTests.Vanished_snapshot_over_a_wal_trimmed_under_it_fails_the_replay_instead_of_coming_up_from_the_suffix`, `BPlusLeafGrainTests.Vanished_snapshot_at_checkpoint_zero_over_a_trimmed_wal_fails_the_replay`, `BPlusLeafGrainTests.Vanished_snapshot_over_an_untrimmed_wal_still_fails_the_replay_closed` and `VanishedSnapshotColdStartIntegrationTests.A_cold_start_over_a_vanished_snapshot_fails_closed_even_when_the_tail_is_untrimmed_at_activation` (real grains: the tail reads 0 at activation and the GC trims under the would-be rebuild); the record reaching the leaf row before the pin by `BPlusLeafGrainTests.Kept_snapshot_record_is_durable_in_the_leaf_row_before_any_pin_is_published` and `BPlusLeafGrainTests.Failed_record_write_publishes_no_pin_and_the_next_flush_retries_it`; the operator rebuild accepting the loss by `BPlusLeafGrainTests.Rebuild_over_a_vanished_snapshot_drops_the_record_and_the_leaf_comes_back_accepting_the_loss`. |
| `SnapshotVanish(l)` | The environment destroys a leaf's snapshot | Storage loss or an operator deleting the blob `ILeafSnapshotStorageGrain` keeps (issue #4634). Enabled only under `SnapshotLoss`, the `SnapshotLoss` variant configuration. Nothing tells the leaf: its live coverage and its published pin, which may license a trim behind the snapshot, are untouched. **An environment fault, not a protocol step**: the leaf row survives it, and the row's own loss is `LeafRowVanish`, which composes with it at two faults. | Yes, for what the step means to the leaf: `VanishedSnapshotColdStartIntegrationTests.A_cold_start_over_a_vanished_snapshot_does_not_silently_lose_the_prefix_it_covered` destroys the blob of a real leaf and asserts its next activation fails closed rather than silently. |
| `ActivateRowless(l)` | A leaf whose row is gone activates with no create intent | **A stutter:** the activation fails closed (issue #4654). `BPlusLeafGrain` refuses every data operation of a rowless, unbound activation not admitted by a create intent (`LeafStateRowLostException`, an `ILatticeLeafUnavailable`) and writes no row. The intent comes only from a create path - shard bootstrap, a split's sibling, a bulk load or append. An existing leaf is re-created only if a purge marked it, by recovery or by a create path that re-uses its id, both of which are `Recover`. Otherwise an intent is refused while the leaf's snapshot or row record survives. The #1744 write-path re-bind passes none. | Yes: `VanishedLeafRowIntegrationTests.Vanished_leaf_row` (real grains: the row alone, the row with its snapshot, and the row with its record, all fail closed rather than reporting acknowledged keys absent), `VanishedLeafRowIntegrationTests.A_binding_without_a_create_intent_is_refused_on_a_leaf_whose_row_was_lost`, `VanishedLeafRowIntegrationTests.The_write_path_self_heal_does_not_re_create_a_leaf_whose_row_was_lost`, `UnboundLeafSelfHealIntegrationTests.CrdtWrite_to_a_routed_leaf_with_no_row_fails_closed` (a double guard: red only when both the rowless-activation gate and the intent's identity check are removed, since either alone refuses the write), `TreeDeletionIntegrationTests.RecoverTree_does_not_re_create_a_rowless_leaf_no_purge_cleared`, `BPlusLeafGrainTests.Rowless_activation_without_a_create_intent_fails_every_data_operation_closed`, `BPlusLeafGrainTests.Create_intent_for_a_leaf_whose_snapshot_survives_is_refused` and `BPlusLeafGrainTests.Create_intent_for_a_leaf_whose_row_record_survives_is_refused`, `BPlusLeafGrainTests.Recovery_refuses_a_rowless_leaf_no_purge_cleared` and `PurgeRecoveryIntegrationTests.A_leaf_the_purge_never_reached_is_not_re_created_empty_by_recovery`; the intended re-create by `TreeDeletionIntegrationTests.RecoverTree_rebinds_a_root_leaf_left_unseeded_by_an_interrupted_purge` and `TreeDeletionIntegrationTests.RecoverTree_rebinds_a_non_root_leaf_left_unseeded_by_an_interrupted_purge`. |
| `LeafRowVanish(l)` | The environment destroys a leaf's state row | Storage loss or a row deleted outside the lattice while routing and the pin store still name the leaf (issue #4654). The row's checkpoint, clock and snapshot record go with it; the snapshot does not. The step also ends the activation, since a live one would rewrite the row from memory on its next write. Enabled only under `SnapshotLoss`. **An environment fault, not a protocol step.** | Yes, for what the step means to the leaf: `VanishedLeafRowIntegrationTests.Vanished_leaf_row` deletes the row of a real leaf, with and without its snapshot and its record, and asserts its next activation fails closed. |
| `PinRetire(l)` | The GC retires a rowless leaf's pin | `LatticeWalGcScheduler` retires the pin of a blocking consumer whose leaf reports no tree id (#3101), and its orphan sweep does the same. Not a fault, and reachable only after a `LeafRowVanish`: it is why evidence from the pin store cannot stand in for a create intent, since a retired entry reads exactly like a leaf never created. | Yes: `LatticeWalGcSchedulerCadenceTests.ExecuteAsync_retires_the_pin_of_a_leaf_that_reports_no_tree_id` and `LatticeWalGcSchedulerCadenceTests.The_sweep_never_retires_a_pin_whose_leaf_is_still_live`. |
| `MarkPurge(l)` | A purge reaches a leaf and marks it | `IBPlusLeafGrain.ClearGrainStateForPurgeAsync` first makes `LeafRowRecordState.PurgeCleared` durable on the leaf's row record: the commit point after which the leaf's writes are deleted. Enabled only under `SnapshotLoss`; one purge per behaviour, charged once to the fault budget. | Yes: `BPlusLeafGrainTests.Purge_clear_marks_the_row_record_before_the_row_is_cleared_and_keeps_it`, `LeafRowRecordGrainTests.MarkPurgeClearedAsync_that_fails_to_write_leaves_the_record_unmarked`, and `PurgeRecoveryIntegrationTests.A_leaf_the_purge_never_reached_is_not_re_created_empty_by_recovery` (the mark is per leaf, so a leaf the purge never reached is not re-created: red when any rowless leaf is re-created, the depth-15 trace of `ReadPositionHonestShardWidePurgeMarker`). |
| `PurgeClear(l)` | The purge clears a marked leaf | `IBPlusLeafGrain.ClearGrainStateForPurgeAsync`, after the mark: it drains the replay barrier and any capture, clears the row, the snapshot and the witness, and retires the pin last, keeping the marker. Retiring the pin first would let the GC trim past a marked leaf whose row survives an interruption, which recovery keeps and which then latches stale (`RecoveryNeverFallsOffLogPurgeRetiresPinFirst`). A purge stopped between the row clear and the pin retirement leaves a rowless leaf's pin, which `PinRetire` covers. | Yes: `BPlusLeafGrainTests.ClearGrainStateForPurge_retires_the_pin_only_after_the_row_is_cleared` and `BPlusLeafGrainTests.ClearGrainStateForPurge_interrupted_at_the_row_clear_keeps_the_pin` (the detectors of the pin order: both red when the pins are retired first), `ShardRootGrainPurgeTests.PurgeAsync_purge_clears_routed_leaves_and_deletes_their_marked_records_once_purged` and `BPlusLeafGrainTests.Purge_clear_marks_the_row_record_before_the_row_is_cleared_and_keeps_it`. `PurgeRecoveryIntegrationTests.A_marked_leaf_whose_purge_was_interrupted_before_its_row_clear_recovers_without_latching_stale` (real grains, the GC trimming past the leaf's checkpoint) is supporting evidence only, not a detector of the order: it stays green when the pins are retired first, because in process the interrupted activation's deactivation flush and the leaf's covering snapshot close the window, which only a silo crash between the two steps reopens. |
| `Recover(l)` | Recovery after a purge visits a marked leaf | `IBPlusLeafGrain.RecoverBindingAsync`, from the reseed of `RecoverTreeAsync`, which is paged so every routed leaf is visited: a marked leaf whose row survived is re-bound and its marker reset; a marked rowless leaf has any remnant snapshot and witness deleted and its row re-created empty, and only then its marker reset; an unmarked rowless leaf is refused (`ActivateRowless`). A create path that re-uses a marked leaf's id (a shard re-seeding the deterministic root leaf of a purged copy, or a bulk load re-using a leaf id) takes the same step: `BPlusLeafGrain.AdmitCreateIntentAsync` admits it as purge-cleared, deleting any remnant snapshot and witness and resetting the marker only after its first row write. The re-create binds a leaf with no tree id through the leaf's SetTreeIdAsync, whose birth seam seeds a fresh Zero block pin, as the model's re-create does (`RecoveryNeverFallsOffLogRecreateSeedsNoBlockPin`). | Yes: `BPlusLeafGrainTests.Recovery_re_creates_a_purge_cleared_leaf_finishing_its_interrupted_clear` and `PurgeRecoveryIntegrationTests.A_leaf_whose_purge_clear_was_interrupted_part_way_is_re_created_by_recovery` (a remnant snapshot does not block the re-create), `BPlusLeafGrainTests.Recovery_of_a_leaf_that_kept_its_row_resets_a_stale_purge_mark`, `BPlusLeafGrainTests.Recovery_refuses_a_rowless_leaf_no_purge_cleared`, the create path's step by `BPlusLeafGrainTests.Create_intent_re_creates_a_purge_cleared_leaf` and `BPlusLeafGrainTests.Create_intent_re_creates_a_purge_cleared_leaf_finishing_its_interrupted_clear` (both red when that admission refuses a marked leaf; the second also red when it re-creates a marked leaf as a plain create, which leaves the remnant snapshot and resets the marker before the row write), `ShardRootGrainReseedNodeBindingsTests.ReseedNodeBindingsAsync_pages_the_leaf_work_and_reaches_every_leaf` and `PurgeRecoveryIntegrationTests.Every_leaf_a_purge_cleared_is_re_created_even_beyond_one_recovery_pass` (no leaf is skipped past the walk budget), `TreeDeletionIntegrationTests.RecoverTree_does_not_re_create_a_rowless_leaf_no_purge_cleared`, and the seeded block pin by `BPlusLeafGrainTests.SetTreeId_birth_seeds_block_pin_so_wal_gc_does_not_trim_past_root_leaf_frontier`. |
| `PurgeSettled` | A behaviour that took its one purge has nothing left to do | Not applicable: a modelling device. The one-purge bound can exhaust the instance after recovery, which is quiescence, not a protocol deadlock; the stutter keeps TLC's deadlock check meaningful elsewhere. |
| `OffsetsExhausted` | The bounded instance's offsets are spent with nothing in motion and nothing stored | Not applicable: a modelling device. With every offset a settled hole there is no write above them, so the watermark rightly never passes them; production's next write lifts it, and the bounded instance has none. The stutter keeps TLC's deadlock check meaningful elsewhere. |
| `ReplayFaultRearm(l)` | A cold rebuild faults and re-arms in one activation | **A stutter:** the re-armed replay stays cold from its re-read frontier. Production has matched this since issue #4467 was fixed: `LeafReplayStartPolicy.Decide` treats a cache whose cold rebuild is still pending as unanchored, so `BPlusLeafGrain.ExecuteActivationReplayAsync` retries a faulted cold rebuild cold rather than resuming warm from the persisted checkpoint. | Yes: `BPlusLeafGrainTests.A_cold_rebuild_that_faults_part_way_is_retried_cold_not_resumed_warm` (within one activation) and `BPlusLeafGrainTests.Cancelled_cold_replay_lets_the_next_activation_resume_above_the_banked_frontier` (across activations). |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `AckedWriteDurable` | An acknowledged write survives a crash of its owner: the owner's durable snapshot and the readable WAL rebuild it. | Yes: `WalDurabilityLifecycleCoyoteTests.The_lifecycle_loses_no_acknowledged_write_under_crash_anywhere_recovery`, which drives `LeafDurablePinCore`, `WalGcTrimCore`, `WalShippingWatermark`, `WalOffsetAllocationCore` and `WalFallOffCore` under crash-anywhere interleavings; its `[AckedWriteDurable]` assertion is what reports `WalDurabilityLifecycleCoyoteTests.Removing_one_fix_is_caught_by_the_assertion_it_protects` with an append acknowledged before its flush lands (`AckBeforeFlush`). |
| `TrimCoveredBySnapshot` | The GC never trims an acknowledged write its owner's durable snapshot does not hold (#4017's invariant). | Yes: `LeafDurablePinCoreTests.A_covered_partition_is_entitled_to_the_lower_of_its_persisted_checkpoint_and_coverage`, `BPlusLeafGrainTests.Capture_during_a_cold_rebuild_never_claims_coverage_its_rows_lack` and `WalDurabilityLifecycleCoyoteTests.The_lifecycle_loses_no_acknowledged_write_under_crash_anywhere_recovery`, whose model resolves the pin through `LeafDurablePinCore` and trims through `WalGcTrimCore`. |
| `ReadPositionHonest` | A leaf never serves a projection whose read position has passed an acknowledged write it owns and does not hold. Its one carve-out is a write a purge deleted (`deleted`): the leaf's own purge marker is the commit point, so recovery re-creating that leaf empty is the contract, not a loss, and a leaf the purge never reached keeps every write (issue #4700). An activation a projection rebuild has emptied is outside it, because a leaf's reads never interleave with a rebuild and the activation then ends (issue #6961). | Yes: `PurgeRecoveryIntegrationTests.A_leaf_the_purge_never_reached_is_not_re_created_empty_by_recovery` (a leaf the purge never reached keeps every write: red when the purge's mark is shard-wide), `VanishedLeafRowIntegrationTests.Vanished_leaf_row` and `TreeDeletionIntegrationTests.RecoverTree_does_not_re_create_a_rowless_leaf_no_purge_cleared` (a rowless leaf on a shard that has not begun a purge fails closed), `BPlusLeafGrainTests.ProjectionCheckpointOffset_advances_past_the_last_scanned_entry_not_the_last_applied_one`, `BPlusLeafGrainTests.Cold_rebuild_over_a_lost_prefix_throws_and_never_captures`, `BPlusLeafGrainTests.Failed_snapshot_load_over_a_trimmed_wal_prefix_fails_the_replay_instead_of_coming_up_from_the_suffix` and `BPlusLeafGrainTests.A_cold_rebuild_that_faults_part_way_is_retried_cold_not_resumed_warm`; at the model level `WalDurabilityLifecycleCoyoteTests.Removing_one_fix_is_caught_by_the_assertion_it_protects` with a cold start that resumes at the persisted checkpoint over an empty projection (`ColdStartResumesFromCheckpoint`), reported by `[ReadPositionHonest]`. |
| `ClearRecorded` | Every leaf a purge cleared keeps its own marker until recovery re-creates it, so recovery can always name it; a clear without the marker, or a marker dropped first, leaves a leaf failing closed for ever. | Yes: `BPlusLeafGrainTests.Purge_clear_marks_the_row_record_before_the_row_is_cleared_and_keeps_it` and `LeafRowRecordGrainTests.MarkPurgeClearedAsync_that_fails_to_write_leaves_the_record_unmarked` (no clear without the mark), `PurgeRecoveryIntegrationTests.Every_leaf_a_purge_cleared_is_re_created_even_beyond_one_recovery_pass` (a walk truncated at its node budget strands no leaf: red on the shard-wide flag), `PurgeRecoveryIntegrationTests.A_leaf_whose_purge_clear_was_interrupted_part_way_is_re_created_by_recovery` (a refused re-create strands no leaf) and `BPlusLeafGrainTests.Recovery_whose_first_row_write_fails_keeps_the_purge_mark_and_a_retry_re_creates_the_leaf` (the mark is reset only after the row is durable). |
| `ShippingNeverSkips` | No reader is shown an offset above a still-unfilled prefix hole. | Yes: `WalShippingWatermarkCoyoteTests.Watermark_never_ships_an_offset_above_a_prefix_hole` and `WalShippingWatermarkTests.The_first_in_flight_offset_is_never_exposable_and_the_one_below_it_is`. Also `WalDurabilityLifecycleCoyoteTests.The_lifecycle_loses_no_acknowledged_write_under_crash_anywhere_recovery`: its reader asks the watermark about exactly the first in-flight offset, so a watermark that exposes that offset (an off-by-one) is reported by `[ShippingNeverSkips]`. `WalShippingWatermarkCoyoteTests` lands a flush atomically and cannot see that boundary; the boundary unit test pins it directly. |
| `LogPrefixApplied` | No entry ever becomes readable below a reader's position: every readable entry a leaf owns at or below its read position is in its projection, acknowledged or not, so an abandoned append that lands late lands only above every reader (issue #4621). | Yes: `WalShardGrainTests.ReadAsync_never_exposes_an_offset_above_an_abandoned_flush_that_can_still_land`, `WalShardGrainTests.A_reactivated_shard_is_held_below_its_predecessors_abandoned_flush_until_it_settles` and `WalShardGrainTests.A_head_a_reader_resumes_from_never_passes_an_offset_a_recovered_allocator_can_reissue`. |
| `OffsetContiguity` | No acknowledged offset is reissued; every assigned offset is below the allocator. | Yes: `WalOffsetContiguityCoyoteTests.Atomic_assign_keeps_every_offset_unique_and_dense` and `WalOffsetAllocationCoreTests.A_recovered_allocator_resumes_one_past_the_highest_stored_offset`. |
| `AckedOccupies` | An acknowledged write keeps its offset while it is stored: no late-landing abandoned call or reissue displaces it (issue #5799). Two layers keep it: the allocator never re-seeds beneath a visible call in motion, and the store's rows are create-only; cross-silo, the TAIL commit fence. It goes red only when both fail (`AckedOccupiesRewindWithoutCreateOnly`); each alone keeps it (see the redundancy checks), which is #5799's damage assessment: the rewind alone overwrote no row. | Yes: `WalShardGrainTests.Two_activations_issuing_the_same_offset_never_displace_the_acknowledged_write`, `AzureTableWalStorageProviderOverlapIntegrationTests.A_late_manifest_row_from_an_abandoned_submit_never_displaces_an_acknowledged_batch` and `AzureTableWalStorageProviderOverlapIntegrationTests.A_second_writer_reissuing_an_acknowledged_batchs_offsets_is_refused_and_changes_no_row`. |
| `AllocatorAboveOrphans` | The allocator never hands out an offset at or below an abandoned call still in motion that the shard's activation can see (issue #5799). A predecessor's call on another silo is invisible to it; there `AckedOccupies` and `OffsetWrittenOnce` rest on the TAIL commit fence. | Yes: `WalShardGrainTests.A_resync_never_reissues_an_offset_beneath_a_successor_flush_still_in_motion`, `WalShardGrainTests.A_reactivated_shard_never_reissues_an_offset_beneath_its_predecessors_abandoned_flush` and `WalShardGrainTests.A_window_that_settles_during_the_tail_read_is_still_skipped`. |
| `OffsetWrittenOnce` | No offset is written twice: two batches with different start offsets never both hold one (issue #5810). Today's provider without the fence broke it (`OffsetWrittenOnceStaleWriterUnfenced`): a predecessor's late batch on another silo landed over a successor's acknowledged batch, and every read then yielded the shared offsets twice. | Yes: `AzureTableWalStorageProviderOverlapIntegrationTests.A_stale_writers_later_batch_never_lands_over_a_successors_acknowledged_batch`. |
| `GuardCoversFence` | While an instance's view of `TAIL` is current and no re-seed is pending, its allocator is above `TAIL`, so every offset it claims is above everything committed when it last read `TAIL`. The model's form of `WalShardCommitFence`'s invariant: a known fence with a bounded guard has `bound >= ftail` (`WalShardCommitFence.Fill`, `WalShardCommitFence.TryClaimAboveWritten`). | Yes: `WalShardCommitFenceTests.A_fill_raises_a_bounded_guard_to_the_observed_tail` and `WalShardCommitFenceTests.A_bound_read_older_than_the_held_etag_is_raised_to_the_fenced_tail`. |
| `RecoveryNeverFallsOffLog` | No leaf latches `LeafProjectionStaleException` under the protocol's own operation. | Yes: `WalFallOffCoreTests.The_first_needed_offset_is_the_one_after_the_checkpoint`, `LeafDurablePinCoreTests.The_never_written_release_is_bounded_by_snapshot_coverage_issue_4456`, `BPlusLeafGrainTests.Never_written_leaf_holding_a_snapshot_releases_no_further_than_its_coverage` and `BPlusLeafGrainTests.Never_written_leaf_is_not_latched_stale_by_a_cold_capture_below_its_published_release`, the end-to-end form of issue #4523's two-fault composition, which the `TwoFaults` variant checks in the model; and `WalDurabilityLifecycleCoyoteTests.A_never_written_leaf_is_never_latched_stale_under_crash_anywhere_recovery`, which drives `LeafDurablePinCore`, `WalGcTrimCore` and `WalFallOffCore` with one leaf owning nothing. |
| `PersistedBeliefHonest` | `state.State`'s checkpoint is what storage holds, or the anchor the activation deliberately started from; a failed persist is rolled back (#4017). | Yes: `BPlusLeafGrainTests.Failed_checkpoint_persist_publishes_no_durable_pin_past_the_last_durably_written_checkpoint` asserts the rolled-back checkpoint directly. |
| `ReleaseBackedBySnapshot` | Every trim entitlement the pin store has published is backed by the leaf's durable snapshot coverage, which only grows. The root-cause form of `RecoveryNeverFallsOffLog`'s two-fault violation, reachable with no fault. | Yes: `LeafDurablePinCoreTests.A_covered_partition_is_entitled_to_the_lower_of_its_persisted_checkpoint_and_coverage` (a data-bearing leaf), `LeafDurablePinCoreTests.The_never_written_release_is_bounded_by_snapshot_coverage_issue_4456` (a never-written leaf holding a snapshot) and `LeafDurablePinCoreTests.The_never_written_release_needs_durable_snapshot_coverage_issue_4523` (a never-written leaf holding none); end to end, `WalDurabilityLifecycleCoyoteTests.The_lifecycle_loses_no_acknowledged_write_under_crash_anywhere_recovery`, whose model asserts it after every step. |
| `SnapshotCoverageMonotonic` | Durable snapshot coverage never regresses (`LeafSnapshotStorageGrain.MergeMonotone`). | Yes: `LeafSnapshotStorageGrainTests.SaveAsync_still_merges_a_regressing_capture_that_carries_every_stored_key`. |
| `PublishedPinWithinPersistedBelief` | A newly published pin never exceeds the persisted checkpoint (#3476). | Yes: `LeafDurablePinCoreTests.A_pending_checkpoint_never_reaches_the_pin_issue_3476` and `BPlusLeafGrainTests.Batched_pin_flush_over_an_unpersisted_advance_publishes_no_pin_past_the_persisted_checkpoint`. |
| `TailMonotone` | The `TAIL` row never regresses (issue #5810). Without the fence, a stale writer's blind `UpsertReplace` of its own high-water mark regressed it (`TailMonotoneStaleWriterBlindUpsert`). | Yes: `AzureTableWalStorageProviderOverlapIntegrationTests.A_regressed_tail_never_lets_a_recovered_writer_reissue_committed_offsets`. |
| `RecoverNeverInsideCommitted` | A re-seeded allocator never hands out an offset a committed batch holds (issue #5810). Recovery reads `TAIL` alone, so a regressed `TAIL` escalated to a reissue inside committed data (`RecoverNeverInsideCommittedUnfencedBlindTailUnstamped`). Two layers keep it, like `AckedOccupies`: the TAIL commit fence with its monotone write, and the recovery re-stamp. Each alone keeps it (see the redundancy checks); the mutation removes both. | Yes: `AzureTableWalStorageProviderOverlapIntegrationTests.A_regressed_tail_never_lets_a_recovered_writer_reissue_committed_offsets`. |
| `EveryAckedWriteMaterialised` | Every acknowledged write is eventually held by its owner's projection. | Yes: `LeafReplayStartPolicyTests.An_absent_snapshot_over_an_empty_cache_replays_cold` and the bounded-progress assertion of `WalDurabilityLifecycleCoyoteTests.The_lifecycle_loses_no_acknowledged_write_under_crash_anywhere_recovery`, which reports `WalDurabilityLifecycleCoyoteTests.Removing_one_fix_is_caught_by_the_assertion_it_protects` with a replay that stops at the persisted checkpoint (`ReplayStopsAtPersistedCheckpoint`). |
| `ReclamationEventuallyAdvances` | Once every write is in and the pins can release, everything appended is reclaimed from storage and no append or abandoned call is left outstanding. Stated over storage rather than the tail: a settled hole at the end of the bounded instance holds the tail below the stream's end only because the model has no later write (issue #4621). | Yes: `BPlusLeafGrainTests.Failed_checkpoint_persist_retains_the_pending_advance_for_the_next_flush` (a failed persist does not strand the advance) and `BPlusLeafGrainTests.ProjectionCheckpointOffset_advances_over_entries_the_leaf_skips` (a leaf that owns nothing still advances); at the model level `WalDurabilityLifecycleCoyoteTests.Removing_the_read_position_over_foreign_entries_is_caught_by_the_reclamation_assertion` (issue #2270, reported by `[ReclamationEventuallyAdvances]`). |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Property classification (issue #2321)

Every property above is made to fire by a mutation. Classified by what the
mutation does:

- **Perturbs an existing action.** Every mutation but four. For these the
  property holds because a guard in the modelled protocol prevents its violation,
  and the mutation is the evidence that the guard is load-bearing.
- **Splices a transition into a stutter.** `ActivateLoadFail` and
  `ReplayFaultRearm` change no state: they are production failing closed (#4450)
  and a re-armed replay staying cold (#4467). `ReadPositionHonestLoadFailureColdReplays`,
  `ReadPositionHonestLoadFailureColdStartsOverIntactWal`,
  `ReadPositionHonestFaultedColdReplayResumesWarm` and the second edit of
  `SnapshotCoverageMonotonicStoreAcceptsRegression` replace a stutter with a new
  transition, so they ADD an action. Their limit: they show that taking that step
  would be unsafe - each is production's behaviour before its fix - not that a
  guard inside an existing step is load-bearing. The mutation-coverage gate is
  satisfied for those two rows by construction; the fixes are pinned by the
  production tests in the rows' Detector column.

Two properties are classified differently:

- **`SnapshotCoverageMonotonic` is unreached in the base, not guarded.** With
  only the store's monotone refusal dropped (`rp[l] >= snapCov[l]` removed from
  `Capture`), the property still holds over the whole base state space: a capture
  below durable coverage needs an activation that starts below its own snapshot,
  and the base has none (a rehydrate restarts at the snapshot's coverage, and a
  failed load fails closed). `SnapshotCoverageMonotonicStoreAcceptsRegression`
  reaches it only by splicing such an activation in, so it is NOT evidence that the
  refusal is load-bearing here. The evidence for the store is the row's detector,
  `LeafSnapshotStorageGrainTests`, red with the refusal perturbed.
- **`EveryAckedWriteMaterialised` is subsumed in this instance.** Its
  protocol-defect pairing, `EveryAckedWriteMaterialisedColdStartResumesFromCheckpoint`,
  also violates `ReadPositionHonest` (at depth 9), and no liveness-only protocol
  defect was found for it; `EveryAckedWriteMaterialisedLeafStopsUnbounded` perturbs
  the environment's fault assumption instead. The module's protocol-defect
  liveness evidence is `ReclamationEventuallyAdvances`; its scheduling, own-entry
  and residual-persist pairings violate no safety invariant.

What the finite instance can hide is **bounded-out** cells, and they are named
rather than assumed absent:

- **Two faults in one behaviour.** The main configuration's budget is one. The
  `TwoFaults` variant raises it to two for every invariant and both action
  properties; that is the check that reaches issue #4523, which the one-fault
  instance hid. **Bounded-out at two faults, by the TLC budget:** the liveness
  properties `EveryAckedWriteMaterialised` and `ReclamationEventuallyAdvances`. The
  full configuration at two faults takes about ten minutes, past the TLC budget,
  so they are checked at one fault only. A liveness defect that needs
  two faults would not be found here.
- **A lost activation moving to another silo.** The base keeps `WithCrossSiloMove`
  off: with it, the liveness check would be past the TLC budget (about 28 minutes on
  two workers before the TAIL commit fence was modelled, over a smaller state space).
  The `CrossSilo` variant turns it on and checks every invariant and all four action
  properties (1,954,533 states, about two minutes).
  **Bounded-out, by the TLC budget:** the liveness properties under a cross-silo move.
- **Abandoned flushes and lost activations with snapshot or row loss.** The
  `SnapshotLoss` variant turns `WithAbandonedFlush` and `WithActivationLoss` off.
  With abandonment it would be 8,338,736 states, past the budget; without both it is
  5,070,839, exactly the abandon-free core it always had (it was 6,402,166 with
  abandonment before the #5799 resync was modelled). The combination is bounded out;
  each half is checked: abandonment and activation loss in the base and `TwoFaults`,
  snapshot and row loss in `SnapshotLoss`.
- **Three faults in one behaviour.** Outside every configuration.
- **More than three offsets, two leaves or one partition.** Per-partition checkpoint
  arrays, coverage widening (#3157) and cross-partition clamps are not modelled.
- **A leaf that owns some writes and skips others.** `l1` owns every write and `l2`
  none. The mixed instance (owners `0 -> l1, 1 -> l2, 2 -> l1`) was checked with
  every property during development: clean, 153,455 distinct states to depth 27.
  It is not the checked instance, because it cannot reach the never-written latch
  of #4456 (now fixed) within one fault.

Three pairings perturb the environment rather than the protocol, and deserve a note.
`ReadPositionHonestLostRowReadsAsFresh` hides the loss of a leaf row, so the leaf
reads as one never written (issue #4654 before its fix), and
`ReadPositionHonestSnapshotRecordLostWithSnapshot` keeps the snapshot record with the
snapshot instead of in the row. And `EveryAckedWriteMaterialisedLeafStopsUnbounded`
perturbs the ENVIRONMENT assumption that faults do not recur for ever. It shows the
property needs that assumption. The protocol-defect liveness pairings, which keep
the spec's fairness intact, are `EveryAckedWriteMaterialisedColdStartResumesFromCheckpoint`
(subsumed, above), `ReclamationEventuallyAdvancesReadPositionTracksOwnEntries` (#2270)
`ReclamationEventuallyAdvancesResidualAdvanceNeverPersisted` (#3608), and
`ReclamationEventuallyAdvancesWarmLeafNeedsCheckpoint` (#3314). The last keeps the
leaf active with no faults: a populated cache cannot schedule replay before a
checkpoint exists. This reproduces birth-time timer registration being deferred
until the first checkpoint, not a read-watermark or capture-safety relaxation.

## Redundancy checks

The #5799 extension keeps two guards that each protect `AckedOccupies` on their own,
the #5810 fence makes the `TAIL` value it writes redundant, and the fence and the
#5825 recovery re-stamp each protect `RecoverNeverInsideCommitted` on their own
(`RecoverNeverInsideCommittedUnfencedBlindTailUnstamped` removes both and is red).
Each was run locally with the other kept; neither is a mutation, since each stays
clean, so neither is in the mutation directory. `AckedOccupiesRewindWithoutCreateOnly`
removes both together and is red.

| Check | Here | Result |
|-------|------|--------|
| Re-seed alone | Kept: the store's create-only refusal in `LateLand` (and in `FlushAck`). `Resync` re-seeds to `RecoveredNext`, ignoring the calls in motion. | Clean against `AckedOccupies` in the base (`AllocatorAboveOrphansResyncRewindsToStoreTail` is red on `AllocatorAboveOrphans`): the reissued write and the late call cannot both occupy the offset, so whichever lands first keeps it and the other is refused, unacknowledged. This is #5799's run. The `FlushAck` refusal alone is unreachable under the re-seed, which never reissues an occupied offset. |
| Create-only alone | Kept: the re-seed past every visible call in motion, and the TAIL commit fence. `LateLand` lands over an occupant, the predecessor's call included. | Clean against `AckedOccupies` in the base, and in `CrossSilo` at the variant's full 1,954,533 states: a predecessor's call can commit only while no other writer has moved `TAIL` since it last read it, so it never reaches an offset the successor has written. |
| Fence alone, blind `TAIL` | Kept: the TAIL commit fence. Each commit writes `TAIL` from its own instance's highest commit, as the provider's `UpsertReplace` did before #5811, rather than `Max(ct, o)`. | Clean against `TailMonotone` and `RecoverNeverInsideCommitted` in `CrossSilo` at the same 1,954,533 states: an instance whose view of `TAIL` is current is the last writer of `TAIL`, so its own highest commit is `TAIL` and the blind write cannot regress it. `TailMonotoneStaleWriterBlindUpsert` drops the fence as well and is red. |
| Re-stamp alone | Kept: the recovery re-stamp, with the predecessor's commit still conditional on its view of `TAIL`, which is how the re-stamp refuses it. The successor's own commit takes no fence and writes `TAIL` blind from its own highest commit. | Clean against `RecoverNeverInsideCommitted` in `CrossSilo` at 1,954,533 states, the same as with the fence: once the successor has recovered, no predecessor commit lands, so the successor's own blind write is the highest commit and cannot regress `TAIL`. |
| Fence alone | Kept: the TAIL commit fence and its monotone write. Recovery reads `TAIL` but does not re-stamp it. | Clean against `RecoverNeverInsideCommitted` in `CrossSilo` at 2,690,971 states: a predecessor's late commit can land after the successor recovered, but it raises `TAIL` monotonically and moves the successor's view out of date, so the successor's next commit is refused and its re-seed reads the raised `TAIL`. `LogPrefixAppliedRecoveryLeavesTailUnstamped` shows the re-stamp is still load-bearing for readers. `RecoverNeverInsideCommittedUnfencedBlindTailUnstamped` removes both layers and is red. |

## Detectors

The Detector column names tests over production code, never a TLA+ mutation: a
mutation perturbs the spec, so it cannot notice production regressing. Every
`Yes` and `Partial` detector was shown to go red by perturbing the production code
it names and restored afterwards; the log is in the pull request.

## Defect mutations whose fixes have landed

These mutations reproduced open defects until their fixes landed, and are now ordinary
regression mutations. Each fix's detectors were proven red with production perturbed back
to the old behaviour, and green on the fix:

| Mutation | Behaviour it reproduced | Issue | Detectors |
|----------|-------------------------|-------|-----------|
| `ReclamationEventuallyAdvancesWarmLeafNeedsCheckpoint` | A leaf born before identity seeding has no timer until a first checkpoint; foreground-only traffic earns neither checkpoint nor coverage. | #3314 | the `ScheduleReplay` row's |
| `ReadPositionHonestLoadFailureColdReplays` | A failed snapshot load cold-replays a WAL trimmed under that snapshot. | #4450 | the `ActivateLoadFail` row's |
| `TrimCoveredBySnapshotColdCaptureOverclaims` | A capture mid cold rebuild claims the persisted checkpoint over a partial projection. | #4451 | the `Capture` row's |
| `ReadPositionHonestFaultedColdReplayResumesWarm` | A faulted cold rebuild re-arms warm from the persisted checkpoint. | #4467 | the `ReplayFaultRearm` row's |
| `RecoveryNeverFallsOffLogNeverWrittenReleaseUnbounded` | A never-written leaf releases its persisted checkpoint above its snapshot's coverage. | #4456 | the `PublishPin` row's |
| `ReleaseBackedBySnapshotNoSnapshotReleasesCheckpoint` | A never-written leaf with no snapshot releases its block at its persisted checkpoint, with no durable coverage behind it. | #4523 | the `ReleaseBackedBySnapshot` row's |
| `RecoveryNeverFallsOffLogNoSnapshotReleaseTwoFaults` | The same release, composed over two faults into a stale latch; the mutation raises the fault budget to two. | #4523 | the `RecoveryNeverFallsOffLog` row's |
| `LogPrefixAppliedWatermarkIgnoresAbandoned` | An abandoned append leaves the watermark, a reader passes it, and the call then lands below the reader. | #4621 | the `Abandon` and `LogPrefixApplied` rows' |
| `ReadPositionHonestLostRowReadsAsFresh` | A lost leaf row reads back as a fresh one, so the leaf starts cold over a WAL trimmed under its lost snapshot. | #4654 | the `LeafRowVanish` and `ActivateRowless` rows' |
| `ReadPositionHonestRowlessActivationStartsCold` | A rowless leaf activates with no create intent at all. | #4654 | the `ActivateRowless` row's |
| `AckedWriteDurableRebuildCapturesDiscardedCache` | A capture on an activation a rebuild has emptied replaces the good snapshot, and rows older than the log are lost. | #6961 | the `Rebuild` row's first two |
| `AckedWriteDurableEmptyReleaseBelowInFlight` | A leaf that has read as far as it is shown publishes an empty release, although an append still in flight hides a write of its own. | #6979 | the `PublishPin` row's |
| `AckedWriteDurableRebuildClearsSnapshot` | A rebuild deletes a snapshot it can read. | #6961 | the `Rebuild` row's first two |
| `AckedWriteDurableRebuildReleasesBlockPin` | The deactivation that ends a rebuild lifts the block pin of a leaf whose rows only the log holds. | #6961 | the `Rebuild` row's last |
| `ReadPositionHonestRebuildKeepsActivation` | A rebuild whose own write failed leaves the emptied activation serving. | #6961 | the `RebuildEnded` row's first |
| `ShippingNeverSkipsTrailingHoleExposed` | A trailing hole is exposed; after a crash the recovered allocator reissues it below the reader that passed it. Two faults. | #4621 | the `ReadStep` row's head-bound detector |

## Retention TTL

An operator-configured `WalRetention` is a retention event, not a defect: the GC's
TTL arm admits an entry older than the window however the consumer clauses read
(`WalGcTrimCore.ClassifyEntry` keeps it independent of the cursor and
`consumerOffsetFloor` arms). The model takes no such step. What is verified instead
is what the trim can overtake, and that every consumer it overtakes detects the
trim and recovers.

| Consumer | What a TTL trim can overtake | Detection | Recovery | Detector |
|----------|------------------------------|-----------|----------|----------|
| Leaf materialiser with a durable checkpoint | Nothing. The scan stops at the partition's durable materialiser offset floor, the minimum of every leaf's `min(checkpoint, coverage)`, before eligibility is evaluated (`LatticeWalGc.TrimShardAsync`), so the TTL arm never reaches an entry a leaf has not durably applied or snapshotted. | Not needed. | Not needed. | `LatticeWalGcRetentionLeafFloorTests.RunOnceAsync_retention_ttl_never_trims_past_a_leafs_durable_offset_floor` (red when the floor stop is dropped). |
| Leaf materialiser with no durable checkpoint on the partition (a standing `Zero` block pin: a data-bearing leaf that has never checkpointed, present in the registry or not, including a tree none of whose leaves has checkpointed yet) | Nothing. Every durable pin at or below `Zero` that the offset floor does not cover holds the partition it names against every admitting arm, the TTL arm included (`DurableMaterialiserFloor.IsPartitionHeldByBlockPin`, issue #4622), because such a leaf replays from the `-1` sentinel on a cold activation and could not detect a trimmed prefix. Every other uncovered leaf pin caps the partition's TTL ceiling at its frontier (`DurableMaterialiserFloor.RetentionCeilingFor`): the frontier was published by an empty release, when the leaf held no row in the partition and had applied nothing there, so every entry the leaf has written there since is stamped above it, although the pin store's max merge keeps the frontier once that write turns the partition into a block. The cursor and offset arms are capped at that frontier too while the leaf is in the registry (`DurableMaterialiserFloor.CapAtOpenLeafPins`, issue #7051), because it reports its clock before the snapshot that holds those writes is stored. That precondition is the empty-release arm's, and three production rules keep it true. No partition releases empty before the leaf's replay has read it: until the replay barrier latches, `BPlusLeafGrain.WithUnreplayedPartitionsLive` counts every partition as data-bearing (issue #4669, fixed by #4677). And a write stamped below the leaf's clock - a replication apply, a range delete's issue stamp, a carried copy, a reap - is preceded by a durable override hold that the GC reads as a block until the consumer's first real offset lands (issue #4641, fixed by #4679; `BPlusLeafGrain.NeedsOverrideHold`, `WalMaterialiserPinState.OverrideHolds`). And a write still in flight, which has its stamp but no row yet, does not count as a row, so the frontier of an empty release is taken from before the oldest such write (issue #7051, `BPlusLeafGrain.ClockBelowWritesInFlight`). | Not needed. | Not needed. | `WalRetentionBlockPinTests.A_retention_trim_keeps_an_acknowledged_write_a_never_checkpointed_leaf_owns` (real grains, silo lost; red when the TTL arm passes a block pin), `WalRetentionBlockPinTests.A_retention_trim_keeps_a_write_a_leaf_applied_after_it_released_the_partition_empty` (real grains: an empty release by a graceful deactivation, then a write, then the silo is lost; red when only a `Zero` pin holds the TTL arm), `LatticeWalGcBlockPinHoldTests.A_retention_ceiling_does_not_trim_a_partition_a_standing_block_pin_holds` (red when the TTL arm passes a block pin), `LatticeWalGcBlockPinHoldTests.A_retention_ceiling_is_capped_at_an_uncovered_leaf_pins_frontier` (red when the cap is dropped), `LatticeWalGcBlockPinHoldTests.A_registered_leafs_cursor_does_not_trim_a_partition_its_standing_block_pin_holds` (red when only registry-absent pins hold) and `LeafDurablePinCoreTests.Live_never_checkpointed_rows_over_an_unproven_wal_keep_the_block` (the empty-release precondition: a partition holding a live row never releases empty). At the model level, `WalPartitionReleaseCoyoteTests` drives `LeafDurablePinCore` and `WalGcTrimCore` on a leaf spanning two partitions: `A_ttl_that_yields_only_to_zero_pins_trims_a_write_made_after_an_empty_release` is red without the cap, and `Empty_releases_lose_no_acknowledged_write_under_the_replay_barrier_and_the_frontier_capped_ttl` holds with it. The two rules that keep the cap's premise true are detected end to end on real grains, silo lost: `LeafEmptyReleaseBeforeReplayTests.A_cold_leaf_never_releases_a_partition_its_replay_has_not_read` (red on the code before #4677 and with the gate disabled), and `WalOverrideHoldTests.A_trim_keeps_a_replicated_write_stamped_below_an_empty_release_frontier` (cursor and retention arms), `WalOverrideHoldTests.A_trim_never_resurrects_keys_a_replicated_range_delete_removed`, `WalOverrideHoldTests.A_hold_survives_a_restart_between_the_write_and_its_coverage`, `WalOverrideHoldTests.A_block_report_after_the_write_does_not_release_the_hold` and `WalOverrideHoldTests.A_carried_stamp_saga_terminal_holds_the_touched_leaf_on_the_terminal_partition` (each red when the leaf never raises, when the GC ignores holds, when a report clears the hold, or when the shard root never raises, as the case applies); the trigger by `BPlusLeafGrainOverrideHoldTriggerTests.A_saturated_merge_that_leaves_the_stamp_at_the_clock_still_needs_a_hold`. For an open leaf: `LatticeWalGcBlockPinHoldTests.An_open_leafs_clock_does_not_trim_what_it_wrote_after_its_empty_pin` and `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_a_trim_and_a_crash_before_its_first_snapshot`. For a write in flight: `BPlusLeafGrainTests.An_empty_report_during_a_write_stays_below_the_writes_stamp` and `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. In the model, `WalPartitionReleaseCoyoteTests.An_empty_release_published_before_the_partition_is_replayed_trims_an_unread_write`, `WalPartitionReleaseCoyoteTests.Skipping_the_override_hold_lets_the_gc_trim_an_override_stamped_write_issue_4641`, `WalPartitionReleaseCoyoteTests.Dropping_the_override_hold_without_a_real_offset_lets_the_gc_trim_an_override_stamped_write_issue_4641`, `WalPartitionReleaseCoyoteTests.Clearing_the_override_hold_on_a_persisted_checkpoint_lets_the_gc_trim_an_override_stamped_write_issue_4641`, `WalPartitionReleaseCoyoteTests.Reading_the_holds_before_the_head_bound_lets_the_gc_trim_an_override_stamped_write_issue_4641` and `WalPartitionReleaseCoyoteTests.A_trigger_on_a_stamp_below_the_clock_alone_misses_a_saturated_merge_issue_4641` are each red with one rule removed, and the design run holds with override-stamped and saturated writes. |
| Replication shipper | Entries it has not durably acknowledged. | A shipping read whose first sequence is above the one requested, recorded by `ReplicationShipperGrain.MarkReseedRequiredAsync`. | The shipper withholds saga records and asks the peer to re-seed (`ReplicationBatch.ReseedAfterEpoch`); the receiver bootstraps from an export taken after the gap, and the shipper then rewinds every partition to its lowest retained entry (#4534, #4599). | `CrossClusterAtomicVisibilityTests.Saga_whose_prepare_was_trimmed_unshipped_is_never_delivered_torn`, `CrossClusterAtomicVisibilityTests.Shipper_asks_a_peer_it_took_off_the_log_to_reseed_and_resumes_once_it_has` and `SourceWalTrimFallOffIntegrationTests.Receiver_behind_a_source_wal_trim_is_re_seeded_and_converges`. |
| View maintainer | Entries past its durable read position. | `WalLogSubscriber` reports a fall-off when the tail has passed the next offset it needs, probed before the read and again whenever a read jumps an offset. | The maintainer logs the warning `View '{ViewName}' fell off the WAL on source '{SourceTree}'; rebuilding.` (`ViewMaintainerGrain.DrainAsync`; the aggregation drain logs its own), rebuilds from current source state and resumes tailing from the heads it captured. An accumulative (history) view's rebuild collapses its timeline to one revision per key: that is its contract, since a history view's timeline is bounded by WAL retention (`docs/lattice/history-views.md`), and the warning makes the collapse observable. | `WalGcViewOffsetFloorTests.A_view_a_retention_trim_overtakes_falls_off_and_rebuilds_from_source_state` (red when the maintainer ignores the fall-off), `HistoryViewWalFallOffTests.A_history_view_a_retention_trim_overtakes_logs_the_fall_off_and_collapses_to_current_state` (asserts the warning and the collapse; red likewise), `WalLogSubscriberTests.DrainAsync_reports_fell_off_log_when_a_trim_lands_between_the_tail_probe_and_the_read` and `ViewMaintainerAggregationDrainTests.Aggregation_drain_rebuilds_when_the_source_WAL_trimmed_past_the_checkpoint`. |
| Incremental backup capture | Its delta window (it is not a retention reader). | `LatticeBackupCaptureService.HasFallenOffAsync` before the drain, and `WalLogSubscriber` during it. | A full capture, whose cut is read from leaf state and is newer than the window it replaces. | `LatticeBackupIncrementalCaptureTests.CaptureIncrementalAsync_falls_back_to_a_full_when_the_base_resume_point_fell_off_the_wal` and `IncrementalDeltaCollectorTests.A_trim_landing_after_the_tail_probe_makes_the_capture_fall_back_rather_than_skip_entries`. |

## Deliberate abstraction gaps

These are modelled abstractly or not at all. **No conclusion about them may be drawn
from this specification.**

- **What else reaches a leaf during a rebuild.** The `Rebuild` variant has the writes,
  the drive, the pins and the snapshot. It has no keys, so it cannot show the two
  other faults of issue #6961: a delete that found no row in the emptied cache and
  was not recorded, and a conditional batch judged against missing rows. Production
  records the first and refuses the second (`BPlusLeafGrain._projectionDiscarded`).
  Pinned by `BPlusLeafGrainTests.Delete_during_a_rebuild_is_recorded_although_the_emptied_cache_has_no_row`
  and `BPlusLeafGrainTests.Conditional_write_during_a_rebuild_is_refused_and_can_be_retried`.
  A rebuild that discards an unreadable snapshot accepts that loss and is not
  modelled, and neither is the rebuild of a leaf that has latched stale. The variant
  checks no liveness property, because an operator could rebuild a leaf for ever.
  A second rebuild does not begin while the first is open. No mutation removes that:
  it would only empty again what is empty, and every property of the variant holds
  without the rule. Production runs one after the other, under the leaf's split gate.
  Production symbols: `BPlusLeafGrain._projectionDiscarded`, `BPlusLeafGrain.EnterRebuildAfterDivisionAsync`.
- **The re-seed reads the store and the calls in motion in one step.** `Resync` and
  `ShardRecover` take `RecoveredNext` and the orphans' ends atomically. Production
  reads the store's highest offset and the registry's unsettled window ends
  separately, so a window can settle, landing, between them; it snapshots the ends
  before the tail read and takes the maximum with those read after it. That ordering
  is pinned by `WalShardGrainTests.A_window_that_settles_during_the_tail_read_is_still_skipped`,
  not by this model.
  Production symbols: `WalShardGrain.RecoveredNextOffsetPastAbandoned`, `WalAbandonedFlushRegistry`.
- **The TAIL commit fence is one flag per provider instance, over two instances.**
  `curFresh` and `prevFresh` stand for `WalShardCommitFence`'s held `TAIL` ETag,
  generation and known flag together. A commit is admitted only while its
  instance's flag is set; a commit clears the other instance's flag, and a re-seed's
  reconcile, which reads `TAIL` and re-stamps it, sets its own and clears the other's. The generation, which refuses every claim made before a
  refused write, is abstracted in the `CrossSilo` variant by `Resync` waiting for the in-flight flushes, each
  of which is refused while the flag is clear. The guard bound (`bound`) is
  abstracted to the allocator (`next`), so `GuardCoversFence` states the fence's
  `bound >= ftail` as `ct < next`. The `TAIL` value written is `Max(ct, o)`;
  production writes the maximum of the batch's end, the instance's highest commit
  and its fenced `TAIL`, which is the same value while the fence is current. Only
  the current activation's instance and one predecessor's are modelled: a second
  cross-silo move needs a second fault, and the `CrossSilo` variant has one.
  Production symbols: `WalShardCommitFence`, `WalShardCommitFence.Fill`, `WalShardCommitFence.TryClaimAboveWritten`, `WalShardCommitFence.TryGetCondition`, `WalShardCommitFence.Advance`, `WalShardCommitFence.Invalidate`, `WalShardCommitFence.Reset`, `PhaseTwoWorker.CommitBatchAsync`, `AzureTableWalStorageProvider.ClaimOverlapFreeAsync`.
- **A confirmed write is a stored one.** `FlushAck` stores a write, moves `TAIL` and
  acknowledges it in one step. This is an assumption about the log provider, not a
  result, and it was wrong. The Azure Table provider writes a batch in two phases, and
  in its default mode it confirmed the batch after its own phase 1 and the phase 2 of
  the batch before it. A batch whose own phase 2 then failed was confirmed and could be
  deleted (#7016). This module could not find that, because the state does not exist
  here: every result about an acknowledged write held only for a provider that keeps
  what it confirms. `WalTwoPhaseCommit` ([its note](../log-store/Refinement.md)) takes
  the step apart, and its `ConfirmedIsVisible` is the assumption made here.
  Production symbols: `AzureTableWalStorageOptions.PipelinePhaseTwoCommits`, `AzureTableWalStorageProvider.AppendBatchAsync`.
- **Batches are shaped coarsely.** A successor's batch is a run of acknowledged
  offsets each continuing the one before it (`ackedMid`); a predecessor's late call
  is a one-offset batch. The predecessor's instance commits its late calls in any
  order, as production's phase-2 worker commits in arrival order rather than offset
  order, so a lower batch can land after a higher one (issue #5825); the successor's
  recovery re-stamps `TAIL` before it serves a read, which refuses every such late
  commit, and `LogPrefixAppliedRecoveryLeavesTailUnstamped` shows the re-stamp is
  load-bearing. Production pipelines phase-2 commits, and under pipelining a claim at
  or below the fenced `TAIL` is legitimate: the fence's guard, not the `TAIL` value,
  admits it. The in-memory and file providers are per process, so a cross-silo move
  never shares their store.
  Production symbols: `AzureTableWalStorageProvider.PhaseTwoWorker`, `WalAbandonedFlushRegistry`.
- **A roll-forward is one landing, and the successor's is not separate.**
  `ReconcileAsync` rolls a late phase-1 batch above `TAIL` forward, also above a gap
  (#7017), and `CommitRollForwardAsync` commits a long one in chunks, each a conditional `TAIL`
  write chained on the ETag the previous chunk produced. The model lands one offset
  per step, so the chaining is abstracted. A roll-forward of the reconciling
  instance's own call is `LateLand`, fenced like any other commit. A successor rolling
  forward its predecessor's batch is not a separate action: it commits the
  predecessor's rows above `TAIL`, under the successor's own fence, while
  its recovery runs. Every state it reaches but one is reached by the predecessor's
  `LateLand` while the predecessor's view of `TAIL` is current, between the move and
  `ShardRecover`. The exception is a predecessor whose view was already out of date,
  whose batch the successor still commits. That entry lands above `TAIL`
  before the re-seed, which reads it and re-seeds above it, with no read served in
  between, so no reader can have passed it. A gap below it stays a hole: whatever was
  under way there starts at or below the new `TAIL`, and its commit is refused. The same holds on the resync path. Phase 1
  is not fenced, so a predecessor's phase-1 rows at `TAIL + 1` collide with the
  successor's append there, which is refused and fails the successor into its
  resync; the resync's reconcile then rolls the predecessor's batch forward,
  above `TAIL` and before the re-seed, while reads stay clamped below
  every unsettled offset. **Bounded out, by the fault budget:** the model's stand-in
  for that roll-forward, a predecessor's landing during the successor's `Resync`
  after the successor recovered, needs a second fault, and the `CrossSilo` variant
  has one.
  Production symbols: `AzureTableWalStorageProvider.ReconcileAsync`, `AzureTableWalStorageProvider.CommitRollForwardAsync`.
- **A refused batch's rows are outside `occ`.** A batch whose phase-2 commit the
  fence or a collision refused leaves phase-1 entry rows with no manifest row. Reads
  walk the manifest, so no reader sees them, and the reconcile reclaims them
  (`ReclaimFailedBatchesAsync`). `occ` holds only committed entries, so those rows are
  not modelled. This note used to call that harmless. It is harmless only for a batch
  that nobody has confirmed: before #7016 and #7017 such rows could belong to a
  confirmed batch, and the deletion lost it. `WalTwoPhaseCommit` models them.
  Production symbols: `AzureTableWalStorageProvider.ReclaimFailedBatchesAsync`.
- **Which write's content a reader read is not tracked.** A leaf's projection is a
  set of offsets, so a reader that read an offset's late call and the reissue that
  later displaced it would look the same. `AckedOccupies` names the occupant, which
  covers acknowledged writes, and `OffsetWrittenOnce` a second occupant; the content
  a reader read is not modelled. Under the re-seed no offset is reissued while a
  visible call is in motion, the store's create-only rows keep a batch start's first
  occupant, and the TAIL commit fence keeps a second batch off every offset, so no
  displacement happens.
  No production symbol: a modelling abstraction of the projection's contents, with no single production owner.
- **The replay read may be served from a shared per-partition cache (#5877 A, #5896).**
  `ReadStep` reads the shared stream itself. Production may serve the same slice from a
  page ring on the partition's replay coordinator, filled only through the existing
  clamped unfiltered read (A-g), so a leaf's apply, checkpoints and trim are unchanged and
  the refinement holds by slice equivalence: a ring-served slice is the provider's filtered
  read of the same window - the budget counts examined entries, a last excluded entry is
  yielded routing-only, records with no single key reach every reader, and the slot index
  only accelerates (A-a). A ring-served slice may examine up to a fixed multiple of the
  budget (issue #5997), including a serve that misses and fills the pages it lacks when the
  reader owns at most one entry of a full page (issue #6166, which reads ahead only as many
  pages as the reader's share of the cache holds, each from its own low bound and stitched only
  where contiguous), while returning at most the budget plus one trailing routing-only
  marker. It equals the concatenation of consecutive budget-sized filtered reads with their
  intermediate markers elided, each examined entry being one `ReadStep`, and its trailing
  marker never passes the covered run, the clamped tail or its last examined offset; it widens
  only over pages at the incarnation the serve verified. A page covers only through the last entry its fill actually
  returned, never the planned high, and a request is served from the ring only within the
  covered run starting at its low bound; anything above is fetched, never assumed empty
  (A-b). A hole can therefore lie only above the covered offset, which is what a direct
  reader advancing by its last received offset already sees; a page claiming its planned
  high would serve a hole as empty and let a leaf's read position pass an unread record,
  which is `ReadStep`'s refinement obligation. Pages are served only at the partition's
  current durable incarnation, verified per serve (A-c): every reset, truncate or rewrite path bumps a durable
  per-partition incarnation in the WAL shard's state before new appends, each page carries
  the incarnation its fill read, unchanged across the fill, and every serve checks it, a
  mismatch dropping the ring. A same-id reset whose leaves restart low would otherwise hit
  pages inside the old coverage without a fill and be served stale entries at reused
  offsets, and a transient duplicate coordinator activation is beyond the reach of any
  invalidation call, so only the per-serve check closes both. Concurrent serves and fills
  may share one incarnation read, but only one issued after each of them asked (issue
  #6166), never the read already in flight when it asked, so every check still observes
  the incarnation at a point inside its own serve or fill. Shared pages are never mutated (A-d).
  Eviction, including the leaves' advisory demand declarations that order it (issue #5877),
  decides only which pages stay cached, never what a serve returns: a page that is not cached
  is fetched, so demand changes the number of storage reads and not the refinement. Heap
  pressure (issue #6166) only lowers the bytes pages may occupy, and relief raises them again,
  so it too changes reads and not what a serve returns.
  Before it fills a page for a filtered reader, the coordinator may ask the WAL shard to
  skip (issue #6166): the shard keeps, in memory and per activation, a summary of each
  contiguous run of offsets one append batch was assigned - a batch that waits mid-way
  resumes in a new run, so runs never overlap - with its keys' ordinal span, which slot
  buckets they hash to, and whether it holds a record no filter excludes, written in the same
  locked step that assigns each offset, dropped at activation, by a failure resync and by an
  incarnation advance. A skip passes only whole runs below the durable gap-free tail that
  cannot hold a record the filter keeps, ending at a run's last offset, and returns that record
  routing-only, so it is the filtered read of the span with its intermediate markers elided
  (A-a); a span it cannot pass is read, never assumed empty, and a reader below the first
  summary reads as before. A leaf with no shard map judges keyed records by their stamped
  shard index, so the summaries also record which stamped shards their keyed records carry,
  and such a leaf's skip may also pass records stamped for other shards: the slice then
  differs from the filtered read only by records the replay's judge rejects, so the leaf's
  apply, checkpoints and trim are unchanged. A skip that fails - a WAL shard hosted by a silo
  built before it existed, during a rolling upgrade - proves nothing, and the span is read.
  The shard answers with a plan of up to a bounded number of consecutive steps, each a run it
  passes or a span the reader reads, every step exactly what a single skip asked from the
  previous step's end answers; a plan is used only at the ring epoch it was fetched at. A
  serve under half the reader's budget may be served on from within the same call, a bounded
  number of times: the result is the consecutive slices concatenated with intermediate
  markers elided (A-a), cut to the budget, a prefix of which is itself a slice.
  Production pins it:
  `LeafReplayCoordinatorGrainTests.Ring_projection_equals_provider_filtered_read_for_random_windows_filters_budgets_holes_and_tails`,
  `LeafReplayCoordinatorGrainTests.A_page_filled_at_tail_t_never_serves_entries_appended_after_t_as_absent`,
  `LeafReplayCoordinatorGrainTests.A_page_that_closes_a_gap_is_used_whatever_its_position_in_the_run`,
  `LeafReplayCoordinatorGrainTests.A_reset_that_lands_while_a_page_is_read_never_inserts_that_page`,
  `LeafReplayCoordinatorGrainTests.A_same_id_reset_then_regrow_serves_requests_inside_the_old_coverage_from_storage`,
  `LeafReplayCoordinatorGrainTests.A_duplicate_coordinator_activation_never_serves_pre_reset_pages_after_a_reset`,
  `LeafReplayCoordinatorGrainTests.Concurrent_requests_share_one_incarnation_read_issued_after_they_asked`,
  `WalShardIncarnationSiteTests.Every_wal_reset_path_advances_the_partition_incarnation_before_new_appends`,
  `LeafReplayCoordinatorGrainTests.One_leafs_apply_leaves_another_leafs_slice_byte_identical`,
  `LeafReplayCoordinatorGrainTests.A_waiter_past_the_aging_bound_issues_its_own_fill`
  `LeafReplayCoordinatorGrainTests.The_ring_never_exceeds_its_byte_budget_under_random_fills`,
  `LeafReplayCoordinatorGrainTests.Indexed_projection_equals_the_linear_reference_byte_for_byte_for_random_runs_filters_budgets_and_cuts`,
  `LeafReplayCoordinatorGrainTests.Indexed_projection_matches_the_linear_reference_for_two_virtual_shard_counts_on_one_page`,
  `LeafReplayCoordinatorGrainTests.A_wide_ring_slice_equals_its_narrow_slices_concatenated_with_intermediate_markers_elided`,
  `LeafReplayCoordinatorGrainTests.Replaying_through_wide_ring_slices_leaves_a_leaf_in_the_state_narrow_slices_leave_it`,
  `LeafReplayCoordinatorGrainTests.A_wide_ring_slice_never_widens_across_a_page_read_at_another_incarnation`
  and `LeafReplayCoordinatorGrainTests.A_page_that_closes_a_gap_is_used_whatever_its_position_in_the_run_at_the_wide_budget`;
  the miss path by `LeafReplayCoordinatorGrainTests.A_filtered_reader_crosses_a_cold_window_it_barely_owns_in_one_call`;
  the skip by `WalShardGrainTests.A_skip_equals_the_filtered_read_of_its_span_for_random_batches_filters_and_folds`,
  `WalShardGrainTests.A_skip_never_passes_a_record_no_filter_excludes`,
  `WalShardGrainTests.A_skip_answers_only_below_the_durable_tail_and_proves_nothing_after_activation`
  `WalShardGrainTests.Interleaved_batches_keep_their_own_runs_so_an_owned_batch_is_read_only_at_its_own_offsets`
  `WalShardGrainTests.A_stamped_skip_never_passes_a_record_the_stamped_judge_keeps_for_random_batches`,
  `WalShardGrainTests.Folding_keeps_old_history_as_fine_as_new_so_a_seed_span_is_read_only_near_its_owned_records`,
  `WalShardGrainTests.A_multi_step_plan_is_the_single_skips_it_replaces_for_random_batches`,
  `LeafReplayCoordinatorGrainTests.A_reader_owning_scattered_records_crosses_the_window_with_few_skip_plans_in_one_call`,
  `ReplayPageRingColdRestartCensusTests.A_range_only_reader_passes_batches_stamped_for_other_shards_without_reading_them`,
  and `ReplayPageRingColdRestartCensusTests.A_reader_owning_one_sorted_batch_passes_the_others_without_reading_them`.
  Production symbols: `LeafReplayCoordinatorGrain.ReadSliceThroughRingAsync`, `LeafReplayCoordinatorGrain.VerifyRingIncarnationAsync`, `LeafReplayCoordinatorGrain.ReadIncarnationAsync`, `ReplayPageRing.FillAsync`, `ReplayPage`, `ReplayPage.Incarnation`, `ReplaySliceProjection.Project`, `ReplaySliceProjection.ProjectWide`, `ReplayPageIndex`, `ICommitLogReader.ReadAsync`, `WalShardFloorState.Incarnation`, `WalShardGrain.AdvanceIncarnationAsync`, `IWalShardGrain.SkipUnownedAsync`, `ICommitLogReader.SkipUnownedAsync`, `IWalShardGrain.GetIncarnationAsync`, `ICommitLogReader.GetIncarnationAsync`.
- **Scheduling and admission.** Weak fairness applies to `ScheduleReplay`, then
  to a requested `ReadStep`, not to an unsolicited WAL read. Each read consumes
  its request. The timer must be enabled and registered after durable identity
  seeding; finite stall thresholds, admission refusals and backoff are delay,
  not states. Eventual successful admission and responsive storage are assumptions:
  the model proves neither a wall-clock bound nor progress under permanent refusal.
  Its one-entry slices abstract the production drive's bounded replay budget.
  No production symbol: the gap states an environment premise of the model, not
  a production mechanism.
- **Values, keys, HLCs and CRDT merge.** A write is an offset and a projection is a
  set of offsets, so replay idempotence (applying an entry twice leaves the
  projection unchanged) is true by construction here and asserts nothing. It is the
  LWW and CRDT cores' property, not this model's; see the excluded candidate below.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **The checkpoint is NOT durably monotone.** The issue proposed
  `CheckpointMonotonicDurable`. It is false of production by design: rehydrating a
  snapshot older than the persisted checkpoint lowers the checkpoint to the
  snapshot's coverage (#2280, #2404), and the next persist writes the lower value.
  The durable quantities that ARE monotone are the pin store (by max merge) and
  snapshot coverage (`SnapshotCoverageMonotonic`); the model states those instead.
  No production symbol: the gap records a candidate property that is false of
  production by design, so it is not checked.
- **Saga state.** Prepared buckets, deferred terminals, the unresolved-replay-work
  ledger and the prepare clamp on checkpoint advance (`BPlusLeafGrain.PendingTx`)
  are not modelled; the atomic-commit module covers the saga.
  Production symbols: `BPlusLeafGrain.PendingTx`.
- **Splits, merges and resharding.** Split handoff, checkpoint hints
  (`BPlusLeafGrain.ApplyCheckpointHintAsync`), moved-away slots and the warm-cache
  rescue are not modelled; the shard ownership module (#4434) owns them.
  Production symbols: `BPlusLeafGrain.ApplyCheckpointHintAsync`.
- **Replication, view maintainers, log subscribers and backup capture.** They are
  WAL consumers the offset floor does not speak for. They are absent here, which
  only over-approximates the trim, so nothing here speaks for them. Production
  bounds the trim for each retention reader in offset space, on every silo, as
  `WalMove.tla`'s consumer states (`t - 1 <= cons`): the replication shipper and
  every view maintainer register with the log's durable
  `IWalOffsetConsumerRegistryGrain` before they read it, and each GC pass refuses
  any entry at or above the lowest per-partition read position they publish
  (`WalGcTrimCore.ClassifyEntry`, `consumerOffsetFloor`; issues #4579, #4584).
  Their HLC cursors, which are not an offset bound and which only the silo they
  run on can see, no longer carry that guarantee. An incremental backup capture is
  deliberately not a retention reader: the GC may trim past it, and its fall-off
  decision is exact by offset and made against what was actually read
  (`WalLogSubscriber` probes the tail again when a read jumps an offset), so a
  trim it misses makes the capture fall back to a full backup, whose cut is read
  from leaf state the durable pins protect and is newer than the window it replaces
  (`IncrementalDeltaCollectorTests.A_trim_landing_after_the_tail_probe_makes_the_capture_fall_back_rather_than_skip_entries`).
  A configured retention TTL may trim past a reader; see "Retention TTL" above.
  Production symbols: `IWalOffsetConsumerRegistryGrain`,
  `WalGcTrimCore.ClassifyEntry`, `WalLogSubscriber`.
- **HLC stamps, several partitions and the empty release: checked by a Coyote
  model.** Stamps and frontiers are abstracted away here and the instance has one
  partition, so the GC arms that admit by stamp (the cursor, the offset admission's
  uncovered cursor, the retention ceiling capped at an uncovered frontier), the
  `ReleaseEmpty` arm of `LeafDurablePinCore.Resolve` for a leaf whose clock is live
  but which holds no row in a partition (the abstaining `(clock, -1)` release,
  #1490's narrowest arm; issue #4433, finding F08), the `walProvenEmpty` arm (#3103),
  and writes stamped below the leaf's clock (issue #4641) are not expressible in
  TLC. `WalPartitionReleaseModel` checks them together on a leaf whose writes span
  two partitions, driving the production cores `LeafDurablePinCore.Resolve` and
  `WalGcTrimCore.IsEntryEligible` with the replay barrier of #4677 and the override
  hold of #4679 (trigger, store-side prune, and the GC's three reads as separate
  steps): `WalPartitionReleaseCoyoteTests.Empty_releases_lose_no_acknowledged_write_under_the_replay_barrier_and_the_frontier_capped_ttl`
  holds, from a normal start and from a WAL reset, and each of its guards is red with
  one rule removed (see the Retention TTL table). The production detectors are
  `LeafEmptyReleaseBeforeReplayTests`, `WalOverrideHoldTests`, and for the two
  arms `LeafDurablePinCoreTests.An_empty_partition_with_nothing_applied_releases_with_its_sentinel_checkpoint`
  and `LeafDurablePinCoreTests.Live_never_checkpointed_rows_over_a_proven_empty_wal_release_the_block_issue_3103`.
  Production symbols: `LeafDurablePinCore.Resolve`,
  `WalGcTrimCore.IsEntryEligible`.
- **A purge is a contract, not a loss (issues #4654, #4700).** A purge reaches a
  leaf by first making a marker durable on the leaf's own row record; from then on
  the writes that leaf owned are deleted, and a leaf recovery re-creates empty is
  the intended outcome. `ReadPositionHonest` is carved out for exactly those
  writes (`deleted`), and for nothing else: a leaf the purge never reached keeps
  every write, and `RecoveryNeverFallsOffLog` has no carve-out. Production records
  the marker per leaf (`LeafRowRecordState.PurgeCleared`) since #4710; before it, one
  shard-wide flag named leaves the purge never reached and was dropped after a reseed
  that might not have re-created every cleared leaf. The model's purge composes with one environment fault (it is charged once to
  the fault budget, and one purge is taken per behaviour) to keep the variant within
  CI's budget. While a marker is outstanding the tree is deleted, so the action
  constraint `PurgeFreezesProtocol` explores only the purge, the recovery, the GC,
  environment faults and leaf (de)activation; once recovery has reset every marker
  the whole lifecycle resumes, which is what found that a re-created leaf must seed a
  fresh block pin (`RecoveryNeverFallsOffLogRecreateSeedsNoBlockPin`).
  Production symbols: `LeafRowRecordState.PurgeCleared`.
- **The row record.** `ILeafRowRecordGrain` is not modelled. It is defence in
  depth: a lost row with a surviving record already fails closed on the intent rule
  alone, and the model shows the intent rule closes the double loss of the row and
  its record without it.
  Production symbols: `ILeafRowRecordGrain`.
- **Estate load shedding defers trims (#6907).** While a storage target sheds,
  the GC scheduler defers a pass whose census target sheds, and a pass skips the
  head reads, scans and trims of every partition whose WAL target sheds, keeping
  its trim floor as a failed head read does. A skipped or deferred `GcTrim` is a
  step not taken, and a deferred census is never read as an empty one, so no new
  trim appears and every safety property is unchanged. `GcTrim`'s weak fairness
  now also assumes bounded deferral, which the overdue rule supplies and
  WalGcStarvationDrive checks (see its
  [refinement](../scheduling/WalGcStarvationDriveRefinement.md#estate-load-shedding)).
  Production symbols: `IWalGcPartitionAdmission.MayCollect`, `LatticeWalGcScheduler.TryAdmitPass`.
- **Shard moves.** Specified in `WalMove.tla`, not here.
  No production symbol: the behaviour is `WalMove`'s, mapped in that module's
  own refinement note.
- **Atomicity of a grain turn: a modelling abstraction, covered at the
  implementation level.** Each action is one atomic step. Production interleaves
  grain turns at await points (`[AlwaysInterleave]` methods, timers, the background
  replay task of #2909); the model's actions are coarser, so an interleaving
  *inside* a persist, a capture or a rehydrate is not explored here. Those
  interleavings are covered where they live: a capture racing the replay or the
  rehydrate by `BPlusLeafGrainTests.Capture_during_a_cold_rebuild_never_claims_coverage_its_rows_lack`
  and `BPlusLeafGrainTests.Capture_while_the_snapshot_rehydrate_is_in_flight_never_claims_coverage_its_rows_lack`;
  `#4017`'s persist that failed across an await by
  `BPlusLeafGrainTests.Failed_checkpoint_persist_publishes_no_durable_pin_past_the_last_durably_written_checkpoint`
  and the lifecycle Coyote guard `NoRollbackOnFailedPersist`; and the WAL shard's own
  in-turn races by the Coyote models that explore them -
  `WalOffsetContiguityCoyoteTests.Split_read_advance_hands_two_appends_the_same_offset`
  (offset assignment), `WalMoveQuiesceCoyoteTests.Split_fence_check_strands_an_offset_past_the_fence`
  (the fence check and the assignment), `WalShippingWatermarkCoyoteTests.Raw_tail_without_watermark_strands_an_in_flight_offset`
  (flush completions against reader polls) and
  `WalCommitLogWriterDrainCoyoteTests.Checking_the_token_before_parking_loses_a_wakeup`
  (the drain against parked callers).
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **The replay barrier and data operations: a modelling abstraction.** Readers of
  the projection are not modelled; `ReadPositionHonest` is stated over the
  projection a reader WOULD be served once the barrier releases, which is stricter
  than production's barrier needs while a replay is still running. That no data
  operation is served before the barrier releases is pinned by
  `BPlusLeafGrainTests.Every_data_entry_point_waits_for_the_replay_barrier`.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.

- **A stored position beyond the end of the log.** The model has none: every checkpoint comes from
  this log. In production a tree with CRDT values that was
  resized online, or restored by a switch to a copy, can hold one (#7034). The leaf then skips what is written below
  it, and acknowledged writes are lost in a crash. An opening notices and corrects such a position while the log
  is still shorter (#7037, `WalPositionBeyondEnd`).
  Production symbols: `BPlusLeafGrain.ResolveDurablePinForPartition`, `LeafNodeState.ProjectionCheckpointOffsetsByPartition`.
- **The live checkpoint advance (epic #5605).** The model's checkpoint advances only
  by `ReadStep`. Production also advances an armed leaf's checkpoint over its own
  applied appends without a replay (`BPlusLeafGrain.TryAdvanceLiveCheckpointAsync`,
  `LeafLiveAdvanceCore.TargetFor`). This model cannot state when that is safe: its one
  owner activation is always the current epoch, so the stale duplicate, the hand-off
  initiator and the unstamped writer that the arming rules exclude are not
  expressible here, and adding an activation dimension to every leaf would push
  `SnapshotLoss` (already 5,070,839 states) well past CI's budget. The safety argument is
  the checked module `WalLiveAdvanceCore` ([`WalLiveAdvanceCore.tla`](WalLiveAdvanceCore.tla),
  mapped in [`LiveAdvanceCoreRefinement.md`](LiveAdvanceCoreRefinement.md)), promoted from
  the design model `WalLiveAdvance` (`spec/wal/design/WalLiveAdvance.tla`): production
  advances only when its `Armed(a)` holds, one conjunct per argument of `TargetFor` -
  the claim raised (`LeafAppendEpochFence.TryGetArmingView`), read to the claim head,
  no hand-off open and read to every close (`ShardRootGrain.GetLiveAdvanceViewAsync`),
  read past every reported unstamped offset, and every own append applied. #5578's
  `LiveAdvance` and `NewbornPinEventuallyUsable` are deliberately not re-landed here:
  `WalLiveAdvanceCore` checks `NewbornPinEventuallyUsable` on its base configuration,
  and the latency of an armed newborn is pinned in production by
  `LiveCheckpointAdvanceIntegrationTests.A_live_written_leaf_banks_its_snapshot_without_a_replay_drive`.
  The arming detectors are
  `LiveCheckpointAdvanceIntegrationTests.A_stale_duplicates_append_before_the_claim_is_read_before_the_leaf_advances_past_it`,
  `LiveCheckpointAdvanceIntegrationTests.A_foreign_unstamped_append_reported_after_arming_is_read_by_replay`,
  `BPlusLeafGrainTests.A_leaf_that_has_not_read_to_its_claim_head_advances_only_by_replay`,
  `BPlusLeafGrainTests.An_open_shard_marker_token_holds_only_the_leaves_it_overlaps`,
  `BPlusLeafGrainTests.A_close_head_above_the_checkpoint_holds_the_advance_until_a_replay_reaches_it`,
  `BPlusLeafGrainTests.A_reported_unstamped_append_holds_the_advance_until_a_replay_reads_past_it`,
  `BPlusLeafGrainTests.A_live_advance_waits_until_every_issued_append_is_applied` and
  `LeafLiveAdvanceCoreTests.The_advance_is_taken_exactly_when_the_leaf_is_armed`.
  An orphan sharing a live leaf's bounds is covered by the rule that an unreachable
  leaf never appends stamped (#5709): it proves it is reachable by descent before its
  first claim (`BPlusLeafGrain.ProveStampReachabilityAsync`,
  `ShardRootGrain.IsReachableByDescentAsync`), so its appends are the model's unstamped,
  reported `OldAlloc`, pinned by
  `LiveCheckpointAdvanceIntegrationTests.An_orphans_append_is_unstamped_so_the_reachable_owner_reads_it_before_it_advances`;
  a split sibling born under its donor's open marker keeps its claim
  (`BPlusLeafGrainTests.A_sibling_born_under_an_open_split_marker_still_claims_and_stamps`).
  Production symbols: `BPlusLeafGrain.TryAdvanceLiveCheckpointAsync`, `LeafLiveAdvanceCore.TargetFor`, `LeafAppendEpochFence.TryGetArmingView`, `ShardRootGrain.GetLiveAdvanceViewAsync`, `BPlusLeafGrain.ProveStampReachabilityAsync`, `ShardRootGrain.IsReachableByDescentAsync`.

## Excluded candidates from the issue

| Candidate | Why it is not a checked property |
|-----------|----------------------------------|
| `ReplayIdempotent` | Faithfully inexpressible in this abstraction: projections are sets, so re-applying an entry cannot change one. Idempotence of a real apply is a property of the LWW and CRDT cores (`LwwValue<T>` merge), outside this model. |
| `CheckpointMonotonicDurable` | False of production by design (see the gaps above); replaced by `SnapshotCoverageMonotonic` and the pin store's monotone merge, which are the monotone durable quantities. |
