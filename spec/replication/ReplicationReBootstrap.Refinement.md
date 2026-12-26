# Refinement note: the re-bootstrap module to code

This note maps [`ReplicationReBootstrap.tla`](ReplicationReBootstrap.tla), a
focused companion of [`Replication.tla`](Replication.tla), to the code. It
follows the conventions of [`Refinement.md`](Refinement.md), which maps the main
module and explains the Detector column.

The module answers the one question the main module bounds out by not
modelling tombstone garbage collection. A receiver falls off the source's log
past a delete, and the source then reaps that delete's tombstone. Can an
in-place re-bootstrap still bring the receiver to the source's value? The
export carries every tombstone the source still holds (#4504, fixed by #4544),
but not a reaped one. The receiver reconciles the rest in the drain:

- **A key the source wrote.** The receiver pre-captures its live source-origin
  entries at export open and, for one the export does not carry, applies a
  delete attributed to the source at the captured HLC. That is #4537, built by
  #4647, and the mutation `EventualConvergenceReapedDeleteNotReconciled`
  reproduces production before it.
- **A key another cluster wrote.** The receiver deletes a row the export does
  not carry when its HLC is below the low watermark the source holds for its
  origin. That is #4549, built by #4675, and
  `EventualConvergenceForeignRowNotReconciled` reproduces production before it.
- **A third cluster's write still on its way.** A full re-bootstrap installs a
  drop floor at the source's per-origin applied low watermark (#4549, built
  by #4675). A third origin's late write below it is reflected in the export,
  so it is dropped rather than let resurrect a key the source deleted and
  reaped. The floor is provisional - deferring, not dropping - until its
  import closes stable, and cleared if it closes unstable; it never covers
  the source's own origin; and installing it arms the receiver's shard roots,
  so a write admitted before it cannot land after the reconcile scan.
  `EventualConvergenceNoBootstrapFloor` reproduces production before it.

The base configuration has two clusters, s and r. The Floor variant
(`ReplicationReBootstrap.Floor.cfg`, `Third = TRUE`) adds a third cluster q,
whose writes reach s and r over their own edges, with two writes and one
detach (`Reattach = FALSE`) to stay inside the per-run budget. Each of the
floor's mechanisms - the floor itself, defer-not-drop, the clear on an
unstable close, the write gate, and the per-origin reconcile - has a mutation
that fires there.

The module also states three contracts the reconcile depends on, each with a
mutation reproducing production before its fix: a tombstone is reaped only
once no write it beats is on its way and every attached peer has it (#4615,
built by #4678), an aligned receiver refuses a batch read under a source
lineage it has left (#4673, built by #4681), and a receiver restore forces a
re-seed (#4586 part 2b, #4663).

### #5116: reattachment and owed completion are different obligations

**Classification: the original trace exposes a model-only detached-reattachment
omission; its repair exposes a coupled production completion defect.** The
matching-bound control for `EventualConvergenceReapIgnoresThirdOrigin` uses
`Third = TRUE, Reattach = FALSE, MaxHlc = 2`, with default `MaxWrites = 3`.
Those bounds, every original negative arm, the properties and fairness remain
unchanged. Neither defect is exempted from the clean control.

In the original trace q:h1 is admitted at r under the opening provisional
floor at 1, then reaches s. While r is detached, s reaps its h2 delete; neither
the export nor its foreign end scan sees the unlanded row, which lands after
close. #4549's opening floor and pre-install epoch gate do not cover a write
admitted under the current epoch, and #4615 deliberately releases detached
peers' reap holds. The incorrect model step was allowing that export to settle
the later reattachment request.

Production already protects that step: `ReplicationShipperGrain.ReattachToLogAsync`
takes the replay hold and calls `TakePeerOffLogStateAsync` before clearing
`DetachedFromLog`, re-marking `ReseedRequiredEpoch` at the current export
epoch. `MaybeClearReseedAsync` accepts only a strictly newer completed export
and refuses an echo while detached. `ReplicationReseedResponder` also compares
the completed epoch strictly against the marker. In the model `EndExport`
therefore leaves a successor whole-tree pass `owed` when it folds reattachment
into the close of a detached full export. Its fair `BeginExport("reconcile")`
abstracts this shipper-requested fresh export as well as a coordinator retry.
This does not require permanently detached peers to converge without rejoining.

That change alone left the clean control red on a second trace. A trim skips
the delete; the first full export changes topology and skips its row, then
closes with `booted = TRUE` and `owed = TRUE`. During the successor pass q:h1
reaches s and is admitted at r. D now permits reap, while the old P expression
mistakes the terminal but still-owed first pass for a completed re-seed. The
source reaps its h2 tombstone before the successor scans it. The foreign end
scan still misses the admitted row, which lands after close and resurrects it.

This second step was production-real. `LatticeBootstrapCoordinatorGrain`
published `CompletedExportEpochs` at incremental handoff even when
`ReconcileOwedBySource` remained true. An echo could then clear the shipper's
marker; `ComputeTreeLowWatermark` no longer returned zero for `ReseedRequired`,
so P released the retained tombstone before the owed retry carried it.
The minimal write-side correction withholds that publication until no
reconcile is owed. The model's corresponding P guard keeps a fallen-off
peer's reap protection while either `~booted` or `owed` holds.

The completion audit found one dictionary writer, at handoff, and three epoch
getters: the two `GetCompletedExportEpochAsync` overloads feed
`ReplicationReseedResponder`, while `GetDrainedExportEpochAsync` feeds
`PruneSiblingBoundariesAsync`. All withhold epochs for an owed source,
including the in-progress drain shortcut, so neither the re-seed echo nor
cross-tree boundary pruning can bypass the guard. `GetStatusAsync` likewise
withholds `CompletedSourceClusterId` from a still-owed source (the tenant
backfill consumer uses it as completion evidence). The old stable epoch and
its lineage remain persisted, never lowered or replaced by an owed epoch.
Once a successor settles, normal monotonic publication and lineage checking
resume. The coordinator can still reach `LiveIncremental` and start its owed
retry; an owed pass is not kept permanently in progress.

`LatticeBootstrapCoordinatorGrainTests.Handoff_with_an_owed_reconcile_withholds_its_epoch_until_a_successor_settles`
checks handoff, both completed getters, the in-progress drained shortcut,
source isolation, completion status, persistence and recovery.
`ReapedSourceDeleteReconcileIntegrationTests.An_unstable_export_withholds_completion_until_its_owed_reconcile_finishes`
changes the actual source generation during drain, observes withheld epochs,
then drives the owed retry and observes a newer completion and the reconciled
delete. Both failed against the original production handoff and pass with
the fix.

The original production detector was separately mutation-qualified:
preserving the old `ReseedRequiredEpoch` around `TakePeerOffLogStateAsync` on
reattachment, while retaining the replay hold and other effects, made
`WalGcShipperOffsetFloorTests.Detaching_a_removed_peers_shipper_releases_its_purge_hold_and_the_log`
fail specifically waiting for a re-seed past the detached export. Restoring
the exact source made it pass. That temporary mutation is not committed.

`EventualConvergenceDetachedExportSettlesReattach` removes only the detached
successor clause: it reproduces the model-only omission, not a historical
production defect. `EventualConvergenceOwedExportCompletesReseed` removes only
the owed P guard: it reproduces the production completion defect. Both use
the unchanged three-write bounds, have the same clean control, and must
violate `EventualConvergence`, as must the existing third-origin reap
mutation. No floor is advanced speculatively and absence alone implies no
new delete.

### The source-restore contract

A unilateral source restore (a restore or revert, a purge and recreate, or an
alias rebind, run on one cluster only) drops rows without deleting them. The
contract is:

- **The reconcile never turns that absence into a delete.**
  `ReconcileDeletesOnlyDeleted` holds on every behaviour, the restore
  included. Peers keep the source-origin rows the restore dropped, so the
  clusters may diverge.
- **A coordinated restore is the remedy.** It cuts every cluster to the same
  restore point, after which the replicas agree.
- **`EventualConvergence` holds on every behaviour with no unilateral source
  restore**, with no other carve-out; after one, the replicas agree once a
  coordinated restore has run, and until then the receiver keeps every write
  of another origin (`Kept`): nothing the restore did, the drop floor
  included, makes it lose one.

Every row below is Yes against that contract. Saga atomicity across a
bootstrap - a cross-tree sub-saga a per-tree import settles, purges or splits
(#4683, #4684, #4685) - is not this module's: it carries no sagas, and those
issues belong to the atomic-commit cross-cluster module and its cross-tree
bootstrap fix. No row here depends on them.

### #5689: concurrent mutual re-seeds

Production stages a re-seed's import on a shadow copy of the receiver's tree
and cuts over to it, replacing the tree. The model merged the export instead,
exported in one direction only, and had no aborted copy and no dedupe memory,
so it could not express #5689, which #5684's integration detector found under epic #5661:
west's drain applied a row of east's into copy 1; east cut over to its own
re-seed copy, so west's export failed and copy 1 was discarded; west
re-drove into copy 2, and the applier's per-tree dedupe memory acknowledged
the same (origin, hlc, key, op) row as already applied, so west cut over
without it and lost it for good. The Mutual variant adds both directions, the
replacing cutover, the abort and re-drive, and the receiver's dedupe memory
of applied identities scoped to the copy it applied into.
`EventualKeptDedupeOutlivesShadowCopy` reproduces the defect against
`EventualKept`: s plays west and r plays east. With the memory scoped to
(tree, bootstrap copy id), as #5689's fix scopes the drain's reservations,
the variant is clean.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `authored` | History of every write | Not a production variable: the set the properties quantify over. |
| `wal[x]` | A cluster's own writes | The per-tree WAL a shipper drains. |
| `cursor[e]` | A shipper's acknowledged position | `ReplicationShipperState.PartitionCursors`. |
| `reg[x]` | A replica's value of the key | The leaf's `LwwValue`. `Absent` is a key with no entry, which is what a reaped tombstone leaves. `fab` marks a tombstone the reconcile fabricated, for the safety property only. |
| `clk[x]` | A leaf's clock | The leaf HLC. A reap does not lower it. |
| `reaped` | Highest reaped tombstone HLC | Not a production variable: it states that a write authored after a reap stamps above it. The reap guard that makes that true is #4615's (`Reap`). |
| `fellOff` | A re-seed of the receiver is owed | `ReplicationShipperState.ReseedRequiredEpoch`, which the shipper persists when a shipping read finds the source trimmed past its cursor (since #4599, the fix for #4587), when the peer is detached from the log, and when the receiver's lineage changes (#4586). Every push carries it until a full bootstrap from a later export clears it. |
| `booted` | The requested re-bootstrap completed | The terminal phase of `LatticeBootstrapCoordinatorGrain`, not a vouched completion while `owed` remains true. A pass opened while detached cannot settle reattachment; an unstable pass cannot settle re-seed protection. |
| `scopedDone` | The one range-scoped export has run | Not a production variable: it bounds the anti-entropy bootstrap fallback to one export. |
| `topo` | The source's shard-map version | `ShardMap.Version`, which the export records at open and close (#4647). |
| `gen` | The source's lineage token | `TreeRegistryEntry.Lineage`, re-stamped by every operation that changes content without tombstones (a create after purge, a shadow-cutover restore and its revert, an alias rebind) and by none that preserves it (a resize, a reshard, a split). |
| `restored` | The source lost the key without a delete | Not a production variable: it scopes the liveness property to the source-restore contract. |
| `phys` | The source's physical tree | The physical tree id behind the alias, which a resize changes. Compared at export open and close only, never with the aligned token. |
| `deleted` | The source tree is soft-deleted | The tree-deletion state that `ILattice.DeleteTreeAsync` sets and `ILattice.RecoverTreeAsync` clears. |
| `delDone` | The source's soft-delete epoch | `TreeDeletionState.DeletionEpoch`, which every soft delete advances, so a delete and recovery inside one export is visible. |
| `owed` | A pass is owed | A required successor whole-tree pass: the bootstrap coordinator's durable owed retry (`ILatticeBootstrapCoordinatorGrain.RetryOwedReconcileAsync`), or the shipper's reattachment re-seed marker (`ReplicationShipperState.ReseedRequiredEpoch`). Both re-drain the source with a fresh floor. A single bit abstracts these two retry drivers, not one shared production field. |
| `aligned` | The source lineage the receiver's copy is aligned with | The aligned source lineage the bootstrap coordinator records on a stable pass that orphans no source key (#4647). |
| `restoredR` | A receiver restore removed the key | Not a production variable: it bounds the receiver restore to the one disruption. |
| `coordDone` | A coordinated restore has run | Not a production variable: it scopes the liveness property to the source-restore contract. |
| `lost[o]` | Origin o's writes the source lost to its restore | Not a production variable: it makes the source's low watermark for each origin per lineage, which the source's tree frontier provides by re-deriving its watermarks at every lineage change (`IReplicationTreeFrontierGrain.OnLineageChangingAsync`, #4586 part 2b). |
| `oldS` | The source's log entries written before its lineage was re-stamped | The per-partition boundary a shipper reads when its binding's lineage changes (`ReplicationShipperState.SourceLineageBoundary`, #4681); it consumes the records below it without shipping them. |
| `detached` | The receiver is detached as a peer of the source's tree | `ReplicationShipperGrain.DetachedFromLog`, set by `ReplicationShipperGrain.DetachFromLogAsync` when the peer is removed from the topology (#4534). |
| `fl[o]` | The receiver's bootstrap drop floor for third origin o | `ReplicationHighWaterMarkState.BootstrapFloor` (`ReplicationBootstrapFloor.LowWatermarks`), installed by `LatticeBootstrapCoordinatorGrain.InstallBootstrapFloorAsync` from the export's frontier for every origin but the source, and read per delivery as `ReplicationApplyAdmission.BootstrapFloor` (#4675). Zero is no floor. The held-write exemption (`ReplicationBootstrapFloor.Held`) is not exercised: the model's source holds back no write. |
| `prov` | The floor is provisional | `ReplicationBootstrapFloor.Provisional`, set by the install and cleared by `IReplicationHighWaterMarkGrain.FinalizeBootstrapFloorAsync` once the reconcile has closed against a stable source. |
| `adm[o]` | The admission at the receiver of o's next write | The floor epoch the applier stamps on a write it admits (`ReplicationFloorAdmission.Stamp`, from `ReplicationApplyAdmission.FloorEpoch`) while the write is on its way to a shard root: `fresh` under the epoch in force, `stale` under one a later install has since raised (`TreeRegistryEntry.ReplicationFloorEpoch`, armed by `ShardRootGrain.ArmReplicationFloorEpochAsync`). |
| `ex` | The export in progress | The coordinator's drain over `LatticeSnapshotProvider.ExportAsync`, with the reconcile's pre-capture, carried-key bookkeeping and gates (`BootstrapDeleteReconcile.Decide`, #4647). `lwm0` is the per-origin low watermark the export carries at open (`SnapshotSourceFrontier`), which the foreign reconcile reads (`BootstrapForeignDeleteReconcile`, #4675). |
| `cp[x]` | The shadow copy x's import drains into (Mutual variant) | The bootstrap's shadow copy: the physical tree `TreeResizeGrain` builds as a copy of the receiver's tree and holds in `ResizePhase.BootstrapHold` (`ITreeResizeGrain.GetBootstrapCopyTreeIdAsync`, recorded as `BootstrapCoordinatorState.ShadowCopyTreeId`). Replicated applies route to it while it is held, and the tree's shadow forward carries local writes into it. `Absent` when no copy is held, and always outside the Mutual variant. |
| `cid[x]` | The id of x's latest shadow copy (Mutual variant) | The copy's identity: the physical tree id of the copy, which every re-drive mints afresh (`BootstrapCoordinatorState.ShadowCopyTreeId`, under a new `BootstrapCoordinatorState.OperationId`). The model counts copies opened. |
| `phy[x]` | The physical copy x's tree last cut over to (Mutual variant) | The physical tree id behind x's alias (`ILatticeRegistry.ResolveAsync`), which a shadow cutover moves to the copy (`TreeResizeGrain.CompleteBootstrapCopyAsync`). 0 is the tree x started on. |
| `src0[x]` | The source's physical tree when x's drain opened (Mutual variant) | The physical tree the source's export enumerates (`LatticeSnapshotProvider.ExportAsync`). A cutover of the source under the export moves its alias, and the export's next read fails. |
| `ph[x]` | x's shadow import (Mutual variant) | `BootstrapCoordinatorState.Phase`: `open` for `LatticeBootstrapState.RequestingSnapshot` and `LatticeBootstrapState.ApplyingSnapshot`, `scanned` for `LatticeBootstrapState.IncrementalHandoff`, and `idle` otherwise. |
| `dd[x]` | x's exact-identity dedupe memory (Mutual variant) | The applier's `RecentApplyCache`, an exact (origin, hlc, key, op) identity per entry. Its drain reservations are keyed by tree and bootstrap copy id since #5689's fix (#5687); before it they were keyed by tree alone (`EventualKeptDedupeOutlivesShadowCopy`). Bounded and evicting in production; the model's memory forgets nothing, the shape in which a stale identity does the most harm. |
| `fellOffS` | s's re-seed from r is owed (Mutual variant) | `ReplicationShipperState.ReseedRequiredEpoch` on r's shipper toward s: `fellOff` the other way round. |
| `bootedS` | s's re-seed from r completed (Mutual variant) | The terminal phase of s's `LatticeBootstrapCoordinatorGrain`: `booted` the other way round. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(o, h, d)` | A cluster commits a write, or the source deletes the key | A leaf commit or `DeleteAsync`. The HLC is above the leaf clock, which the merge path advances past every merged timestamp, and above every reaped tombstone (`reaped`). In the Mutual variant, a write at a cluster holding a shadow copy lands on the tree and also reaches the copy, as the copy's online shadow forward carries it (`TreeSnapshotGrain`, `SnapshotMode.Online`), so the cutover keeps it (`EventualConvergenceHeldWriteNotForwarded`, #5684's T2). | Yes: `BPlusLeafGrainTests.MergeMany_advances_local_clock_past_incoming_max`; the shadow forward by `BootstrapReadFenceIntegrationTests.A_read_part_way_through_a_shadow_drain_keeps_the_original_view_readable` and `BootstrapShadowCopyLocalBatchIntegrationTests.A_local_atomic_batch_committed_while_the_shadow_copy_is_held_survives_the_cutover_and_is_exported`. |
| `Deliver(e)` | A shipper delivers its next entry | The ship and apply path, which `Replication.tla` checks in full. The receiver merges by `LwwValue.Merge`: the HLC, then a tombstone wins the tie, then the value. Delivery here is FIFO and exactly once. An entry the source logged before its lineage was re-stamped never applies at a receiver aligned with the new lineage (since #4681, the fix for #4673). The shipper stamps every push with the lineage its binding was read under (`ReplicationBatch.SourceLineage`) and, when that lineage changes, consumes the records below the boundary it reads without shipping them and re-seeds the peer; the receiver refuses a batch stamped with another lineage than the one its last whole-tree drain recorded (`ILatticeBootstrapCoordinatorGrain.GetDrainedLineageAsync`), or arriving after its own contents were replaced. The drain's own shadow-copy cutover re-mints the tree frontier epoch before the handoff records it, and the drained-lineage read interleaves with it, so a batch stamped with the drained lineage inside that window is refused transiently (`ReplicationDrainedLineage.CutoverPending`, #5534); refused for its lineage, it took the receiver off the log and forced another re-seed. The model takes the cutover and that record as one atomic step, so this window and its transient refusal are a deliberate abstraction gap, not something the model checks: a transient refusal only delays the delivery, which the sender re-sends, so it adds no behaviour the model would need to cover. The check runs at the applier's admission seam (`ReplicationSourceLineageGate.AdmitAsync`), which every apply entry passes through: a push, whether it applies per entry or as batched runs; an entry the causal-apply buffer drains; and a dead-letter replay. The stamp rides an asynchronous-flow scope (`ReplicationSourceLineageScope`) that each delivery, drained entry and replay enters for itself, so concurrent applies are each judged by their own stamp; a grain hop carries it explicitly. A parked or dead-lettered entry keeps the stamp it arrived under (`ParkedCausalEntry.SourceLineage`, `DeadLetterEntry.SourceLineage`); the drain discards it once refused, and a refused replay leaves it parked for the operator. The gRPC service only hands the sender's stamp to the applier and answers a refused result with a not-accepted, lineage-refused ack. Before #4681 the batch carried no lineage and applied, and a later pass reconciled it as a delete (`ReconcileDeletesOnlyDeletedStaleLineageApplied`). Until the fix for #4707 only the gRPC push checked the stamp, so an entry parked or dead-lettered before the realign applied when the drain or a replay reached it - the same stale delivery, delayed. A third origin's delivery to the receiver is `Admit` then `Land` instead. In the Mutual variant a delivery to a cluster holding a shadow copy is `DeliverHeld` instead. | Yes: `ReapedSourceDeleteReconcileIntegrationTests.A_batch_read_under_the_pre_restore_lineage_is_refused_once_the_receiver_drained_the_restored_lineage`, `ReapedSourceDeleteReconcileIntegrationTests.A_pre_restore_batch_arriving_after_a_coordinated_restore_cutover_is_refused`, `ReapedSourceDeleteReconcileIntegrationTests.A_multi_entry_batch_read_under_the_pre_restore_lineage_is_refused_whole`, `ReapedSourceDeleteReconcileIntegrationTests.An_entry_parked_under_the_pre_restore_lineage_is_discarded_when_the_drain_reaches_it_after_the_realign`, `ReapedSourceDeleteReconcileIntegrationTests.A_dead_letter_read_under_the_pre_restore_lineage_is_not_applied_by_a_replay_after_the_realign`, `ReapedSourceDeleteReconcileIntegrationTests.An_entry_dead_lettered_during_a_stamped_push_keeps_the_stamp_it_arrived_under`, `ReapedSourceDeleteReconcileIntegrationTests.Concurrent_pushes_stamped_with_different_lineages_are_each_judged_on_their_own`, `ReplicationSourceLineageScopeTests.Two_concurrent_flows_each_see_their_own_stamp_across_awaits`, `ReplicationSourceLineageScopeTests.A_scope_entered_inside_an_awaited_call_does_not_reach_the_caller_even_undisposed`, `LatticeReplicationGrpcServiceTests.Push_hands_the_sender_stamped_lineage_to_the_applier_seam`, `LatticeReplicationGrpcServiceTests.Push_answers_a_lineage_refused_apply_with_a_not_accepted_lineage_refused_ack`, `CrossClusterAtomicVisibilityTests.An_alias_move_to_a_new_lineage_stamps_the_new_lineage_and_never_ships_what_the_restored_log_held`, `CrossClusterAtomicVisibilityTests.A_purge_and_recreate_over_the_same_log_never_ships_its_old_lineage_records`, `CrossClusterAtomicVisibilityTests.A_refusal_for_the_source_lineage_on_a_current_binding_re_seeds_the_peer`, `LwwValueMergeConvergenceTests.Merge_still_prefers_the_tombstone_over_the_value_tie_break` and `LwwValueMergeCrossSiteConvergenceTests.Merge_converges_across_sites_when_only_one_side_authored_locally`. |
| `Admit(o)` | The receiver's applier admits a third origin's next write | `ReplicationApplier.ApplyAsync` and, on the batch path, `ApplyOriginRunAsync` read the origin's admission (`IReplicationHighWaterMarkGrain.GetAdmissionAsync`). Outside the bootstrap drain, a write below the bootstrap drop floor and not held (`ReplicationApplyAdmission.Drops`) is dropped, acknowledged without being merged (outcome `bootstrap-floor-dropped`), once the floor is final, and deferred, not acknowledged so the sender re-ships it, while it is provisional (`bootstrap-floor-deferred`); any other write is stamped with the floor epoch it was admitted under (#4675, the fix for #4549). A dropped write is never re-sent, so it must be one the export reflects: below the source's applied watermark (`EventualConvergenceFloorAtOriginClock`) and after a stable close (`EventualConvergenceFloorDropsWhileProvisional`). Without the floor a third origin's write still in flight resurrects a reaped delete (`EventualConvergenceNoBootstrapFloor`). | Yes: `ReplicationApplierTests.ApplyAsync_drops_a_write_below_the_bootstrap_floor_so_it_cannot_resurrect_a_deleted_key`, `ReplicationApplierTests.ApplyBatchAsync_drops_only_the_entries_below_the_floor`, `ReplicationApplierTests.ApplyAsync_defers_a_write_below_a_provisional_floor`, `ReplicationApplierTests.ApplyBatchAsync_defers_the_run_when_an_entry_is_below_a_provisional_floor`, `ReplicationApplierTests.ApplyAsync_applies_a_held_write_and_a_write_at_or_above_the_floor`, `ReplicationApplierTests.ApplyAsync_stamps_the_write_with_the_floor_epoch_it_was_admitted_under` and `ReapedSourceDeleteReconcileIntegrationTests.Bootstrap_drop_floor_stops_an_in_flight_third_origin_write_resurrecting_a_reaped_delete`. |
| `Land(o)` | The admitted write reaches a shard root | The shard root's floor gate (`ShardRootGrain.ReplicationFloorAdmission`): a write stamped with an older floor epoch than the one the shard root is armed with is refused (`ReplicationFloorAdmissionStaleException`), which the applier maps to a deferral, so the sender re-ships it and it is admitted against the new floor. `ArmReplicationFloorEpochAsync` also waits out every write already past the check, which the atomic step stands for, and a shard root activated later reads the epoch from the registry before its first stamped write. Without the gate a write admitted before the install lands after the reconcile scan and resurrects the key (`EventualConvergenceNoFloorWriteGate`). | Yes: `ShardRootGrainOptimisticReadTests.An_armed_shard_refuses_an_older_stamped_write_and_admits_current_and_unstamped_ones`, `ShardRootGrainOptimisticReadTests.Arming_waits_for_an_interleaved_write_admitted_under_an_older_epoch`, `ShardRootGrainOptimisticReadTests.A_point_write_that_waits_out_the_arming_turn_is_refused`, `ShardRootGrainOptimisticReadTests.A_shard_activated_after_the_epoch_was_raised_reads_it_from_the_registry`, `ReplicationApplierTests.ApplyAsync_defers_a_write_a_shard_refuses_as_admitted_before_a_later_floor`, `ReapedSourceDeleteReconcileIntegrationTests.A_write_the_applier_admitted_before_the_floor_is_deferred_when_its_shard_refuses_it_after_the_install` and `ReapedSourceDeleteReconcileIntegrationTests.A_write_admitted_before_the_floor_and_arriving_after_the_scan_is_refused_then_dropped`. The applier's halves - stamping the write with the epoch it was admitted under, and turning the shard root's refusal into a deferral - are pinned by the applier tests and by the applier-level straddler test, which holds the admitted write between the applier and its shard root while the install runs. The other straddler test stamps the epoch itself and calls the shard root directly, so it pins the shard root's refusal only. |
| `Trim` | The source trims its log past the receiver, and its shipper requests a re-seed | A `WalRetention` trim past the receiver's cursor. The shipper's next read finds the page starting above the requested sequence and `ReplicationShipperGrain.MarkReseedRequiredAsync` records the export epoch; `ReplicationReseedResponder` starts a full bootstrap from the sender unless one from an export opened after it has completed (since #4599, the fix for #4587). The sender repeats the request on every push until it sees that completion, so a repeat at or below the request the in-progress drain already consumed is not re-recorded (`BootstrapCoordinatorState.DrainServedReseedEpoch`, #5534): re-recording it withheld the completion and started another re-seed for ever. A repeat that reaches the coordinator only after the bootstrap completed (the responder reads interleave with the drain, `BootstrapForReseedAsync` does not) is dropped when the completion answers it under the predicate the echo uses: an export after the request, no reconcile owed, and installed under the tree's current frontier epoch. It only removes a redundant `BeginExport`/`EndExport` pair the model permits and never requires, so no module changes; any other repeat still re-bootstraps. | Yes: `LatticeBootstrapCoordinatorGrainTests.A_reseed_request_the_completed_bootstrap_answers_is_neither_recorded_nor_restarted` (with its detectors for a request at or past the completed epoch, a moved frontier epoch, an owed reconcile and an unreadable frontier), `SourceWalTrimFallOffIntegrationTests.Receiver_behind_a_source_wal_trim_is_re_seeded_and_converges`, `CrossClusterAtomicVisibilityTests.Shipper_asks_a_peer_it_took_off_the_log_to_reseed_and_resumes_once_it_has` and `ReplicationReseedResponderTests.Starts_a_bootstrap_when_none_has_completed_past_the_requested_epoch`. |
| `Detach` | The receiver is detached as a peer and later re-attached | `ReplicationShipperGrain.DetachFromLogAsync` (#4534): the shipper stops holding the log, so the trim and the reap no longer wait for it, and it takes the peer off the log, so its pushes ask for a re-seed once it is re-attached. A reaped delete it missed is then repaired by the reconcile. Reattachment is folded into `EndExport`: `ReplicationShipperGrain.ReattachToLogAsync` calls `TakePeerOffLogStateAsync` before clearing `DetachedFromLog`, re-marking the required export epoch after any export opened while detached. The full pass therefore leaves a successor owed (#5116). Without the re-seed the receiver keeps the value (`EventualConvergenceReattachWithoutReseed`). The Floor variant takes one detach (`Reattach = FALSE`): every re-attach installs a fresh floor, which refuses the write then in flight, so only an operator who never stopped re-attaching could starve it. | Yes: `WalGcShipperOffsetFloorTests.Detaching_a_removed_peers_shipper_releases_its_purge_hold_and_the_log` and `ReplicationDriverActivationServiceTests.ExecuteAsync_detaches_a_runtime_removed_peers_shippers_from_the_log_without_tearing_them_down`. |
| `Reap` | The source garbage-collects a tombstone | `BPlusLeafGrain.CompactTombstonesBelowAsync`: past `TombstoneGracePeriod` and strictly below the replication ceiling `ITombstoneReapGate` answers (since #4678, the fix for #4615). `ReplicationTombstoneReapGate` takes the minimum of D - the receiver frontier's applied low watermark of every origin, a third origin's included (`EventualConvergenceReapIgnoresThirdOrigin`), clamped below the writes it holds unapplied (`IReplicationOriginFrontierGrain.GetMinHeldForTreeAsync`) - and P - every attached peer's vouched watermark (`IReplicationShipperGrain.GetReapLowWatermarkAsync`), zero while the peer is off the log or its re-seed still owes a reconcile, so a settled re-seed carries the tombstone first (#5116; `EventualConvergenceOwedExportCompletesReseed`). A detached peer holds nothing back. Before #4678 the reap waited for the wall clock alone, and a write delayed past the grace period resurrected the key (`EventualConvergenceReapInsideGrace`). | Yes: `LatticeBootstrapCoordinatorGrainTests.Handoff_with_an_owed_reconcile_withholds_its_epoch_until_a_successor_settles`, `ReapedSourceDeleteReconcileIntegrationTests.An_unstable_export_withholds_completion_until_its_owed_reconcile_finishes`, `TombstoneReapGateIntegrationTests.A_late_write_older_than_a_delete_does_not_resurrect_the_key_while_its_origin_is_not_covered`, `TombstoneReapGateIntegrationTests.A_tombstone_is_reaped_once_every_origin_covers_it`, `CrossClusterAtomicVisibilityTests.The_reap_ceiling_is_zero_while_a_peer_is_off_the_log_and_resumes_after_its_re_seed`, `CrossClusterAtomicVisibilityTests.The_reap_ceiling_stays_below_a_parked_or_dead_lettered_write_and_ignores_a_lost_one` and `CrossClusterAtomicVisibilityTests.The_reap_gate_fails_closed_on_every_origin_it_cannot_vouch_for`. |
| `Restore` | A unilateral source restore | A restore or revert, a purge and recreate, or an alias rebind on the source alone. It re-stamps `TreeRegistryEntry.Lineage`, which the reconcile's generation gate needs (`ReconcileDeletesOnlyDeletedRestoreUnseen`), and its tree frontier hears the change through `IReplicationTreeFrontierGrain.OnLineageChangingAsync` and re-derives its low watermarks from the new contents (`ReconcileDeletesOnlyDeletedWatermarkKeptAcrossRestore`). Peers keep what the restore dropped, and synthesise no delete for it; a dependent of a write the restore destroyed is released, not parked for ever; and `ReplicationTreeLineageObserver` counts a replacement no coordinated restore fences (`orleans.lattice.replication.source_restore.uncoordinated`) and logs it (#4586 part 2b-2, #4674). | Yes: `ReapedSourceDeleteReconcileIntegrationTests.A_unilateral_source_restore_that_drops_source_rows_leaves_them_on_the_receiver_and_synthesises_no_delete`, `CrossClusterAtomicVisibilityTests.A_dependent_of_a_write_an_uncoordinated_source_restore_destroyed_is_released_not_parked_forever`, `ReplicationTreeLineageObserverTests.A_replacement_outside_a_coordinated_restore_is_counted`, `LatticeBackupRestoreIntegrationTests.A_shadow_cutover_restamps_the_lineage_and_its_revert_restamps_it_again`, `BootstrapDeleteReconcileTests.Decide_lineage_mismatch_with_an_orphaned_source_key_skips_without_owed_retry` and `ReapedSourceDeleteReconcileIntegrationTests.A_source_lineage_change_that_orphans_nothing_realigns_the_receiver`. |
| `CoordinatedRestore` | Every cluster cuts over to the same restore point | The coordinated-restore saga: every cluster's receive fence is held and every cluster cuts over to the same cut, after which the streams resume. The receiver aligns with the new lineage, and a batch read before the cut is refused because the cutover replaced the receiver's contents (#4681). A cut applied to one cluster only leaves them apart (`EventualConvergenceCoordinatedRestoreCutsOneCluster`). The cutover replaces the receiver's contents, which clears its drop floor. | Yes: `CoordinatedRestoreAfterDivergenceTests.A_coordinated_restore_after_an_uncoordinated_one_converges_every_cluster`, `ReplicationTreeLineageObserverTests.A_replacement_a_coordinated_restore_fences_is_not_counted`, `ReapedSourceDeleteReconcileIntegrationTests.A_pre_restore_batch_arriving_after_a_coordinated_restore_cutover_is_refused`, `CoordinatedRestoreConvergenceChaosTests.Randomized_vote_outcomes_always_converge_all_or_nothing` and `CoordinatedRestoreConvergenceChaosTests.Peer_dropping_between_prepare_and_commit_converges_to_a_full_commit`. Both Chaos tests run only in CI's Chaos lane. |
| `RestoreR` | A receiver restore | A restore on the receiver re-stamps its lineage. Its tree frontier re-mints its epoch and caps every origin, its next acknowledgement carries the new lineage, and every sender answers it with a forced re-seed and a rewind after the echo (#4586). Without the re-seed the receiver never regains what its restore removed (`EventualConvergenceNoReseedOnReceiverRestamp`). The replacement also clears the receiver's drop floor, which belongs to its lineage of the tree (`ReplicationHighWaterMarkGrain.ResetAppliedIdentitiesAsync`, #4675). A third origin's re-seed is modelled as a rewind of its edge to the receiver: with only the source's re-seed, a third origin's write the restore removed would never come back. | Yes: `CrossClusterAtomicVisibilityTests.A_new_receiver_lineage_after_acknowledgements_re_seeds_the_peer_and_vouches_again_only_after_the_replay`, `CrossClusterAtomicVisibilityTests.A_first_receiver_lineage_after_unvouched_acknowledgements_forces_a_re_seed_and_releases_nothing` and `ReplicationTreeFrontierGrainTests.A_replacement_re_mints_the_epoch_zeroes_and_caps_every_origin_and_forgets_identities`; the floor's clear by `ReplicationHighWaterMarkGrainTests.ResetAppliedIdentitiesAsync_clears_the_floor_durably` and `ReplicationApplierTests.A_lineage_reset_lifts_the_floor_at_the_applier`. |
| `Reshard` | The source's shard map changes | A split or reshard. A scan in progress may pass a key that was present throughout, so the export records the shard-map version at open and close and an unequal pass skips the reconcile and owes a retry. The lineage is unchanged (`ReconcileDeletesOnlyDeletedReshardUnseen`). | Yes: `BootstrapDeleteReconcileTests.Decide_open_close_mismatch_skips_and_owes_retry`, `ReapedSourceDeleteReconcileIntegrationTests.An_unstable_source_generation_owes_a_retry_that_re_drains_and_reconciles` and `TreeLineageIntegrationTests.A_reshard_keeps_the_lineage`. |
| `Resize` | The source moves to a new physical tree | `ILattice.ResizeAsync`: an online copy into a new physical tree and an alias swap. Content is preserved, so the lineage token does not change, but a scan in progress may pass a key, so the physical tree is compared at export open and close (`ReconcileDeletesOnlyDeletedResizeUnseen`). | Yes: `BootstrapDeleteReconcileTests.Decide_open_close_mismatch_skips_and_owes_retry` and `TreeLineageIntegrationTests.A_resize_keeps_the_lineage`. |
| `SoftDelete` | The source tree is soft-deleted | `ILattice.DeleteTreeAsync`, which advances `TreeDeletionState.DeletionEpoch`. Production fails a read of a soft-deleted tree; the model lets the export carry nothing instead, which is the more dangerous shape, so the gate is checked against it (`ReconcileDeletesOnlyDeletedDeleteEpochUnbumped`). | Yes: `TreeLineageIntegrationTests.Every_soft_delete_advances_the_deletion_epoch_and_a_recover_keeps_it`, `TreeLineageIntegrationTests.A_logical_delete_of_an_aliased_tree_advances_its_deletion_epoch`, `BootstrapDeleteReconcileTests.Decide_deleted_at_open_skips_and_owes_retry` and `BootstrapDeleteReconcileTests.Decide_deleted_at_close_skips_and_owes_retry`. |
| `Recover` | The soft-deleted tree is recovered | `ILattice.RecoverTreeAsync`, which brings back every key written before the delete. The reconcile relies on that: a recovery that lost a key without re-stamping the lineage token would leave an absence no gate sees (`ReconcileDeletesOnlyDeletedRecoverLosesKeys`). | Yes: `TreeDeletionIntegrationTests.RecoverTree_restores_access_to_data`. |
| `BeginExport(kind)` | An export opens and the receiver pre-captures | `LatticeBootstrapCoordinatorGrain` opening `LatticeSnapshotProvider.ExportAsync`: full for a re-seed, range-scoped for the anti-entropy bootstrap fallback, and a retry pass (`reconcile`) when one is owed, which drains the rows again. The receiver pre-captures its live source-origin entries only (`ReconcileDeletesOnlyDeletedAnyOrigin`), and the export records the shard-map version, physical tree, lineage, deletion state and epoch at open (#4647). It also carries the source's per-origin applied low watermark and held writes (`SnapshotSourceFrontier`, read after the generation opens), which the receiver installs only under the opening lineage (#4674, #4675). Two frontiers are checked separately: the one the export opens with drives the drop floor and the reconcile (`BootstrapForeignDeleteReconcile.FrontierMatchesOpen`), and the one its close trailer carries is pinned on the tree frontier at the drain's end (`BootstrapFrontierInstall.Decide`, called by the coordinator). A full or retry pass installs the drop floor from it, provisional, for every origin but the source's own, bumps the tree's floor epoch and arms every shard root with it (`InstallBootstrapFloorAsync`, #4675); a tree whose merge mode is not last-writer-wins installs none either (the model's tree is last-writer-wins), since the floor serves only the foreign-delete reconcile, which never applies to a merged tree (#5534); a range-scoped export installs none, because `BootstrapFallbackPlanner` re-ships its rows through the source's own write path rather than the receiver's drain. A retry's backoff (`OwedRetryInitialDelay`, doubling to `OwedRetryMaxDelay`) outlasts an admitted write's landing, so the model opens no retry pass while a third origin's write is admitted and in flight: one that always opened in that window would refuse it for ever. The source's own origin is never floored, at two seams: the export never carries a watermark for it (`LatticeSnapshotProvider.CaptureFrontierAtOpenAsync` skips the exporting cluster's own `ClusterId`), and the install skips the source's origin again if a frontier names it (`InstallBootstrapFloorAsync`). No HLC is downward-closed over the source's own writes - per-leaf clocks are unordered (#1060), and a restore can lose them without deleting them - so a floor for them would drop deliveries the export never reflected. This instance cannot express that: with one key the source's writes are monotonic, and a mutant that floors them at the source's clock stays clean under both the base and the Floor bounds, so the exclusion is pinned by its detectors alone. | Yes: `ReapedSourceDeleteReconcileIntegrationTests.A_completed_bootstrap_pins_the_exported_frontier_only_when_it_was_read_under_the_opening_lineage`, `ReapedSourceDeleteReconcileIntegrationTests.Re_bootstrap_keeps_a_third_origin_key_the_source_export_omits`, `ReapedSourceDeleteReconcileIntegrationTests.Re_bootstrap_over_an_aligned_receiver_deletes_a_key_whose_source_tombstone_was_reaped`, `ReapedSourceDeleteReconcileIntegrationTests.A_frontier_read_under_another_lineage_installs_no_floor_and_reconciles_nothing`, `SnapshotSourceFrontierPlumbingTests.A_stable_export_installs_its_frontier`, `SnapshotSourceFrontierPlumbingTests.A_frontier_read_under_another_lineage_or_missing_generations_install_nothing` and `LatticeBootstrapCoordinatorGrainTests.ProcessNextPhase_routes_snapshot_drain_through_IReplicationApplier`; the source-origin exclusion by `ReapedSourceDeleteReconcileIntegrationTests.The_export_carries_no_watermark_for_the_source_origin_even_when_its_frontier_holds_one` (the export's seam) and `ReapedSourceDeleteReconcileIntegrationTests.A_source_origin_write_below_the_floor_is_kept_because_the_source_origin_is_never_floored` (the install's); the install's floor epoch reaching the shard roots by `ReapedSourceDeleteReconcileIntegrationTests.A_write_admitted_before_the_floor_and_arriving_after_the_scan_is_refused_then_dropped`, `ReapedSourceDeleteReconcileIntegrationTests.A_shard_root_that_already_loaded_its_floor_epoch_refuses_a_straddler_because_the_install_arms_it` and `ReapedSourceDeleteReconcileIntegrationTests.A_shard_root_reactivated_after_the_install_refuses_a_straddler_because_the_install_raised_the_registry_epoch`. The install reaches them two ways, and each covers shard roots the other does not: the arm reaches every active shard root, including one that loaded its epoch before the install and never re-reads it, and the registry raise reaches a shard root that activates, or reactivates, after the install and reads its epoch from the registry. The first straddler test's shard root has not loaded an epoch before the install, so either way alone keeps it green, and it goes red only with both removed; the already-loaded test goes red with the arm alone removed, and the reactivated test with the registry raise alone removed. |
| `ExportRow` | The scan reaches the key | The export's committed-projection pass, which also carries a retained tombstone as a committed tombstone row (since #4544, the fix for #4504), and the drain applying it. A row the receiver's enrolment gate would refuse fails the import rather than being skipped: the drain refreshes the receiver's enrolment view once and, if the gate still refuses the tree before or at the end of the drain, the attempt fails and is not completed (#5731, `LatticeBootstrapCoordinatorGrain.ResolveAdmittedDrainModeAsync`). A retry pass applies its rows too (`EventualConvergenceRetryPassSkipsRows`). | Yes: `InPlaceReBootstrapDeleteIntegrationTests.Re_bootstrap_over_a_populated_receiver_deletes_a_key_the_source_deleted_while_the_receiver_was_behind`, `LatticeSnapshotProviderTests.ExportAsync_ships_a_tombstoned_entry_as_a_committed_tombstone_row`, `LeafSnapshotProviderTests.StreamAsync_projects_a_committed_tombstone_as_a_committed_delete` and `ReapedSourceDeleteReconcileIntegrationTests.An_unstable_source_generation_owes_a_retry_that_re_drains_and_reconciles`. The gate-refused import is pinned by `LatticeBootstrapCoordinatorGrainTests.A_drain_into_a_gate_that_refuses_the_tree_fails_rather_than_completing_empty` and `ReplicationConfigReseedEnrolmentIntegrationTests.An_enable_acknowledged_during_or_after_a_config_tree_re_seed_takes_effect_on_the_receiver`. |
| `EndExport` | The drain completes and reconciles | `BootstrapDeleteReconcile.Decide` (#4647): a pre-captured source-origin key the export did not carry is deleted at its captured HLC when the key is in scope, the source was stable across the export and the receiver is aligned with its lineage; an unstable pass owes a retry; a lineage mismatch with an orphaned source key is skipped for good; and a stable pass that orphans no source key, at open or at the end of the drain, realigns the receiver (`ReconcileDeletesOnlyDeletedRealignOnOpenCaptureOnly`). A live row of another origin the export did not carry, read at the end of the drain, is deleted when its HLC is below the source's watermark for that origin and not held, and owes a retry while it is not (`BootstrapForeignDeleteReconcile`, since #4675, the fix for #4549; `EventualConvergenceForeignRowNotReconciled`, `ReconcileDeletesOnlyDeletedForeignAboveWatermark`), each against its own origin's watermark (`ReconcileDeletesOnlyDeletedForeignRowReadsReceiversWatermark`). A full or retry pass's drop floor is then made final when the pass closed stable (`IReplicationHighWaterMarkGrain.FinalizeBootstrapFloorAsync`), and cleared when it did not, so the deliveries it deferred apply when re-shipped (`EventualConvergenceUnstableImportKeepsFloor`). A pass opened while detached leaves another full pass owed: the shipper re-marks its required export epoch on reattachment and `ReplicationShipperGrain.MaybeClearReseedAsync` refuses an echo at or below it, or while detached. This is the shipper-driven re-seed (`EventualConvergenceDetachedExportSettlesReattach`). An owed coordinator retry withholds completion epochs until it settles, preserving the sender's P hold (`EventualConvergenceOwedExportCompletesReseed`). | Yes: `WalGcShipperOffsetFloorTests.Detaching_a_removed_peers_shipper_releases_its_purge_hold_and_the_log` pins that re-mark; `LatticeBootstrapCoordinatorGrainTests.Handoff_with_an_owed_reconcile_withholds_its_epoch_until_a_successor_settles` and `ReapedSourceDeleteReconcileIntegrationTests.An_unstable_export_withholds_completion_until_its_owed_reconcile_finishes` pin withheld completion and successor recovery; `ReapedSourceDeleteReconcileIntegrationTests.Re_bootstrap_over_an_aligned_receiver_deletes_a_key_whose_source_tombstone_was_reaped`, `ReapedSourceDeleteReconcileIntegrationTests.Re_bootstrap_deletes_a_third_origin_key_the_source_applied_then_deleted_and_reaped`, `ReapedSourceDeleteReconcileIntegrationTests.A_third_origin_orphan_above_the_watermark_owes_a_retry_that_reconciles_it_once_the_watermark_passes`, `ReapedSourceDeleteReconcileIntegrationTests.A_third_origin_write_the_source_holds_is_neither_dropped_nor_reconciled`, `ReapedSourceDeleteReconcileIntegrationTests.A_source_row_taken_during_the_drain_that_the_export_lacks_blocks_alignment`, `ReapedSourceDeleteReconcileIntegrationTests.Re_bootstrap_over_a_never_aligned_receiver_skips_the_reconcile`, `ReapedSourceDeleteReconcileIntegrationTests.Re_bootstrap_keeps_a_newer_write_that_lands_on_a_captured_key_during_the_drain`, `BootstrapForeignDeleteReconcileTests.Classify_owes_a_retry_for_an_orphan_at_or_above_the_watermark_or_of_an_unknown_origin`, `BootstrapDeleteReconcileTests.Decide_never_aligns_over_a_source_row_taken_during_the_drain_that_the_export_lacks`, `BootstrapDeleteReconcileTests.Decide_all_gates_pass_reconciles` and `BootstrapDeleteReconcileTests.Decide_scoped_export_skips_reconcile`; the floor's close by `ReapedSourceDeleteReconcileIntegrationTests.An_unstable_export_clears_the_drop_floor_and_infers_no_third_origin_delete` and `ReplicationHighWaterMarkGrainTests.A_floor_is_provisional_until_finalized_and_finalizing_is_durable`. |
| `DeliverHeld(e)` | A shipper delivers its next entry to a receiver holding a shadow copy (Mutual variant) | A replicated apply while the copy is held is routed to the copy alone (`LatticeGrain.GetRoutingAsync` under `ReplicationApplyScope`, reading `ITreeResizeGrain.GetBootstrapCopyTreeIdAsync`), not the tree, and acknowledged. A committed apply is not mirrored onto the original tree, unlike a prepared one (#4791), so an aborted copy discards it; the re-driven import's export, which carries the sender's value or a later one, brings it back. An apply acknowledged without reaching the copy is lost at the cutover (`EventualKeptHeldDeliveryDropped`). | Yes: `BootstrapHoldStraddlingSagaTests.Control_non_straddling_saga_applied_in_hold_is_visible_after_cutover` and `BootstrapShadowCopyLocalBatchIntegrationTests.Concurrent_mutual_re_seeds_keep_each_sides_local_atomic_batch_on_both_sides`. |
| `ReverseTrim` | The receiver trims its log past the source, and its shipper requests that the source re-seed from it (Mutual variant) | `Trim` the other way round: the same `WalRetention` trim, `ReplicationShipperGrain.MarkReseedRequiredAsync` and `ReplicationReseedResponder`, on r's shipper toward s. Without the request, r's trimmed write reaches s by no path (`EventualKeptReverseFallOffUndetected`). | Yes: `SourceWalTrimFallOffIntegrationTests.Receiver_behind_a_source_wal_trim_is_re_seeded_and_converges` and `ReplicationReseedResponderTests.Starts_a_bootstrap_when_none_has_completed_past_the_requested_epoch`, which are direction-agnostic: either cluster's shipper requests the re-seed of the peer it trimmed past. |
| `OpenShadow(x)` | An owed re-seed opens on a shadow copy (Mutual variant) | `LatticeBootstrapCoordinatorGrain.TryInitiateBootstrapAsync` mints a fresh `BootstrapCoordinatorState.OperationId`; with `BootstrapCoordinatorState.UseShadowCopy`, `LatticeBootstrapCoordinatorGrain.EnsureShadowCopyReadyAsync` asks `ITreeResizeGrain.BeginBootstrapCopyAsync` for a copy of the receiver's own tree, `{tree}/resized/{operationId}`, held in `ResizePhase.BootstrapHold`; then `LatticeBootstrapCoordinatorGrain.DrainSnapshotOnceAsync` opens `LatticeSnapshotProvider.ExportAsync` on the source. The copy starts as the receiver's tree, so the cutover keeps the receiver's own committed writes (`EventualConvergenceShadowCopyOpensEmpty`). | Yes: `LatticeBootstrapCoordinatorGrainTests.Shadow_kickoff_reuses_registration_entry_but_checks_alias_target` and `BootstrapShadowCopyLocalBatchIntegrationTests.A_local_atomic_batch_committed_before_the_import_survives_the_shadow_cutover_and_is_exported`. |
| `ShadowRow(x)` | The drain applies the source's row to the copy (Mutual variant) | `LatticeBootstrapCoordinatorGrain.ApplyBootstrapRecordAsync` applies each export row through `ReplicationApplier` under `LatticeBootstrapApplyContext`, inside `LatticeBootstrapShadowRouteContext.BeginScope`, so it lands on the copy. The applier's exact-identity dedupe (`RecentApplyCache`, chosen per drain apply by `ReplicationApplier`) acknowledges a row it already holds as completed (`LatticeReplicationMetrics.OutcomeShadowForwardDedup`) and applies nothing. Since #5689's fix its drain reservations are keyed by tree and bootstrap copy id, so a row an aborted copy took with it is applied again into the re-drive's copy. A hit in the tree's live cache is only a candidate, trusted when the copy already holds the key at the row's version or newer, where a merge would change nothing, so the model's copy-scoped memory stands for both; keyed by tree alone, it was acknowledged and lost (`EventualKeptDedupeOutlivesShadowCopy`). | Yes: `ReplicationApplierDrainDedupeScopeIntegrationTests.A_drain_into_a_new_copy_applies_a_row_an_aborted_copy_already_applied`, `ReplicationApplierDrainDedupeScopeIntegrationTests.A_drain_row_the_live_path_applied_to_another_copy_is_applied_to_this_copy` and `BootstrapShadowCopyLocalBatchIntegrationTests.Concurrent_mutual_re_seeds_keep_each_sides_local_atomic_batch_on_both_sides`. |
| `Cutover(x)` | The drain completes and the copy replaces the tree (Mutual variant) | `LatticeBootstrapCoordinatorGrain.PinAndCompleteAsync` calls `TreeResizeGrain.CompleteBootstrapCopyAsync`: the alias moves to the copy, so the tree is replaced, not merged, and the coordinator reaches `LatticeBootstrapState.LiveIncremental`. A cutover that left the tree on its original copy would discard the import (`EventualConvergenceCutoverKeepsLiveTree`). The move is what fails a peer's drain still reading this tree (`AbortShadow`). | Yes: `BootstrapReadFenceIntegrationTests.A_read_part_way_through_a_shadow_drain_keeps_the_original_view_readable` and `BootstrapShadowCopyLocalBatchIntegrationTests.A_local_atomic_batch_committed_while_the_shadow_copy_is_held_survives_the_cutover_and_is_exported`. |
| `AbortShadow(x)` | The source moved under the drain, which fails and is re-driven (Mutual variant) | `LatticeSnapshotProvider` fails the export when it closes on a source that moved from the physical copy it exported; the error is not transient, and `LatticeBootstrapCoordinatorGrain.ProcessNextPhaseAsync` discards a copy that has not become authoritative (`TreeResizeGrain.AbortBootstrapCopyAsync`) and marks the bootstrap `LatticeBootstrapState.Failed`. The sender's re-seed request, which it repeats until it sees a completion, re-drives it through `LatticeBootstrapCoordinatorGrain.TryInitiateBootstrapAsync` under a new operation id, so into a fresh copy. Recording the failed re-seed as complete instead would never re-drive it (`EventualKeptAbortedReseedCompletes`). The same discard-and-re-drive route also serves a held copy superseded outside the model: when a remediation rebinds the receiver's own alias while the copy is held, `TreeResizeGrain` stops draining it and `TreeResizeGrain.IsBootstrapCopyReadyAsync` refuses the superseded copy, so `LatticeBootstrapCoordinatorGrain.EnsureShadowCopyReadyAsync` fails into the same abort (#5569). The model has no receiver-side rebind under a held copy, and the step changes only `ph[x]` and `cp[x]` as `AbortShadow` does, leaving `reg` and `owed` alone, so it preserves every invariant here. The abort bounds its wait on the copy's physical discard (`TreeResizeGrain.BeforeSwapDiscardWait`) and lets a slow WAL trim finish on the deletion grain, because the discard is durable and idempotent once started and `AbortShadow` asks only that the copy leave the coordinator's view; awaiting it in full outlasted the coordinator's response timeout and re-drove the abort forever (#5569). | Yes: `TreeResizeGrainTests.A_superseded_held_bootstrap_copy_stops_draining_and_is_refused_as_ready`, `TreeResizeGrainTests.Aborting_a_held_bootstrap_copy_does_not_wait_out_a_slow_discard`, `BootstrapReadFenceIntegrationTests.A_failed_shadow_drain_stays_readable_and_is_re_driven_until_it_completes` and `BootstrapDeferredEntryIntegrationTests.A_deferred_shadow_import_is_discarded_and_can_restart_after_the_receive_fence_lifts`. |
| `Stutter` | Natural termination | Not a protocol step; a stuttering successor at full quiescence so TLC does not report ordinary termination as a deadlock. | Not applicable: not a protocol step, so there is no production behaviour to detect. |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `ReconcileDeletesOnlyDeleted` | A tombstone the reconcile fabricates is dominated by a delete the source really authored, so absence from an export for any other reason - outside the scope, passed over during a reshard or resize, lost to a restore, purge or rebind, a write the source never applied, or a write the source applied under a lineage it has since left - is never turned into a delete. It holds on every behaviour, a unilateral source restore included. | Yes: `ReapedSourceDeleteReconcileIntegrationTests.A_unilateral_source_restore_that_drops_source_rows_leaves_them_on_the_receiver_and_synthesises_no_delete`, `ReapedSourceDeleteReconcileIntegrationTests.A_batch_read_under_the_pre_restore_lineage_is_refused_once_the_receiver_drained_the_restored_lineage`, `ReapedSourceDeleteReconcileIntegrationTests.A_third_origin_write_the_source_holds_is_neither_dropped_nor_reconciled`, `ReapedSourceDeleteReconcileIntegrationTests.A_frontier_read_under_another_lineage_installs_no_floor_and_reconciles_nothing`, `BootstrapDeleteReconcileTests.Decide_lineage_mismatch_with_an_orphaned_source_key_skips_without_owed_retry`, `BootstrapForeignDeleteReconcileTests.IsEligible_needs_a_stable_live_known_generation_and_a_last_writer_wins_tree` and `ReapedSourceDeleteReconcileIntegrationTests.Re_bootstrap_over_a_never_aligned_receiver_skips_the_reconcile`; its dominance argument rests on `LwwValueMergeConvergenceTests.Merge_still_prefers_the_tombstone_over_the_value_tie_break`. The reconcile arm of the other-lineage frontier test is doubly guarded on the foreign reconcile's call path: the coordinator skips that reconcile when no drop floor was installed, and the reconcile's eligibility check tests the frontier's lineage again. Bypassing either alone leaves the test green; it goes red with both bypassed, or with the lineage comparison they share (`FrontierMatchesOpen`) removed. The eligibility check's own lineage arm is pinned by the `IsEligible_*` unit test. |
| `EventualConvergence` | Once writing stops, both replicas hold the value of every write, the deletes included, on every behaviour with no unilateral source restore, even when the source reaped a delete the receiver missed; after a unilateral source restore, they agree once a coordinated restore has run, and until then the receiver keeps every write of another origin (`Kept`): it holds that write or a later one, or the source authored a delete that beats it. | Yes: `ReapedSourceDeleteReconcileIntegrationTests.Re_bootstrap_over_an_aligned_receiver_deletes_a_key_whose_source_tombstone_was_reaped`, `ReapedSourceDeleteReconcileIntegrationTests.Re_bootstrap_deletes_a_third_origin_key_the_source_applied_then_deleted_and_reaped`, `TombstoneReapGateIntegrationTests.A_late_write_older_than_a_delete_does_not_resurrect_the_key_while_its_origin_is_not_covered`, `CoordinatedRestoreAfterDivergenceTests.A_coordinated_restore_after_an_uncoordinated_one_converges_every_cluster` and `SourceWalTrimFallOffIntegrationTests.Receiver_behind_a_source_wal_trim_is_re_seeded_and_converges`; with a third origin's write in flight, `ReapedSourceDeleteReconcileIntegrationTests.Bootstrap_drop_floor_stops_an_in_flight_third_origin_write_resurrecting_a_reaped_delete`, `ReapedSourceDeleteReconcileIntegrationTests.A_write_admitted_before_the_floor_and_arriving_after_the_scan_is_refused_then_dropped` and `ReapedSourceDeleteReconcileIntegrationTests.An_unstable_export_clears_the_drop_floor_and_infers_no_third_origin_delete`, which also pins `Kept`: a third origin's write below the floor during an unstable drain is kept, not lost. |
| `EventualKept` | No write of another origin is lost for good: from some point on, the receiver holds every write of another origin, or a later one, or a delete the source authored that beats it, and in a mutual re-seed the source holds every write of the receiver's in the same sense, unless a coordinated restore's cut chose otherwise. A shadow import's cutover replaces the tree, so a row a re-driven drain acknowledges without applying is lost at that cluster, and nothing re-ships a row the export carried (#5689). | Yes: `BootstrapShadowCopyLocalBatchIntegrationTests.Concurrent_mutual_re_seeds_keep_each_sides_local_atomic_batch_on_both_sides`, which re-seeds two trees from each other's export with one side's cutover failing the other's drain, and `ReplicationApplierDrainDedupeScopeIntegrationTests.A_drain_into_a_new_copy_applies_a_row_an_aborted_copy_already_applied`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Defects found and fixed

| Issue | Former production shape | Fixed by | Reproducing mutation |
|-------|-------------------------|----------|----------------------|
| #4537 | The drain applied only the rows the export carried, so a delete behind the trim point whose tombstone the source had reaped reached the receiver by no path. | #4647 | `EventualConvergenceReapedDeleteNotReconciled` |
| #4549 | A reaped delete of a key the receiver held under another origin was not reconciled, and a third origin's write still in flight to the receiver could resurrect it. | #4675 | `EventualConvergenceForeignRowNotReconciled`, `EventualConvergenceNoBootstrapFloor` |
| #4615 | A tombstone was reaped on the wall clock alone, so a write it beats that arrived after the grace period resurrected the key. | #4678 | `EventualConvergenceReapInsideGrace` |
| #4673 | A batch the source read under a lineage it had left applied at a receiver already aligned with the new one, and a later pass reconciled it as a delete. | #4681 | `ReconcileDeletesOnlyDeletedStaleLineageApplied` |
| #4707 | The same stale batch, parked in the causal-apply buffer or dead-lettered before the receiver realigned, applied when the drain or an operator replay reached it: only the gRPC push checked the stamp. The model's `Deliver` abstracts every delayed delivery, so the same mutation reproduces it. | #4717 | `ReconcileDeletesOnlyDeletedStaleLineageApplied` |
| #5116 | An export still owing reconcile published a completed epoch, releasing the sender's re-seed and tombstone protection before a stable successor carried the delete. The separate detached-reattachment omission was model-only. | This change | `EventualConvergenceOwedExportCompletesReseed` |
| #5689 | In a concurrent mutual re-seed, a drain that applied a row into its shadow copy failed when the source cut over to its own re-seed copy; the re-drive's copy received the same row, which the applier's dedupe memory, keyed by tree alone, acknowledged as already applied, so the cutover dropped it for good. | #5687 | `EventualKeptDedupeOutlivesShadowCopy` |

#5116's owed-completion defect is addressed by this change and its new
mutation; the detached-reattachment omission was model-only. Earlier fixes' detectors were proven
red against the reproducing mutation's production shape, and green once the
fix landed, in the fix's pull request. The source-restore contract's pins
landed with #4674 (#4586 part 2b-2), which also carried the export's
per-origin watermark.

## Property classification

| Property | Why it holds on the base | Class | Firing mutations |
|----------|--------------------------|-------|------------------|
| TypeOK | Every action keeps its variables in domain. | Faithfully inexpressible | `TypeOkReBootstrapHlcRunaway` |
| ReconcileDeletesOnlyDeleted | Only a source-origin value is pre-captured; the source-origin reconcile is gated on scope, a stable source across the export (shard map, physical tree, soft-delete state and epoch, lineage) and the aligned lineage; the foreign reconcile on the end-scan row being below the source's per-lineage watermark at open for the row's own origin; realignment on no source key being orphaned at open or at the end of the drain; and an aligned receiver refuses a stale-lineage batch. | Faithfully inexpressible | `ReconcileDeletesOnlyDeletedOutOfScope`, `ReconcileDeletesOnlyDeletedGenerationAtExportOnly`, `ReconcileDeletesOnlyDeletedReshardUnseen`, `ReconcileDeletesOnlyDeletedResizeUnseen`, `ReconcileDeletesOnlyDeletedRestoreUnseen`, `ReconcileDeletesOnlyDeletedSoftDeleteUnseen`, `ReconcileDeletesOnlyDeletedDeleteEpochUnbumped`, `ReconcileDeletesOnlyDeletedRecoverLosesKeys`, `ReconcileDeletesOnlyDeletedAnyOrigin`, `ReconcileDeletesOnlyDeletedForeignAboveWatermark`, `ReconcileDeletesOnlyDeletedWatermarkKeptAcrossRestore`, `ReconcileDeletesOnlyDeletedRealignOnOpenCaptureOnly`, `ReconcileDeletesOnlyDeletedStaleLineageApplied`, `ReconcileDeletesOnlyDeletedForeignRowReadsReceiversWatermark` |
| EventualConvergence | Merges are confluent; a trim, a detach and a receiver restore each force a re-seed, and an export opened while detached cannot satisfy the epoch re-marked on reattachment; the export carries retained tombstones; the reconcile covers reaped ones of every origin; an unstable pass and a foreign row not yet below the watermark are retried in full; the aligned comparison survives a resize; a tombstone is reaped only behind D, over every origin, and P, which stays held until the re-seed's owed reconcile settles; a third origin's late write is dropped only below the source's applied watermark once its import has closed stable, deferred before that, admitted afresh after an unstable close, and refused by a shard root armed past the epoch it was admitted under; a coordinated restore cuts every cluster to the same point; and a shadow import copies the receiver's own tree, forwards its local writes, and cuts over to the drained copy. | Faithfully inexpressible | `EventualConvergenceReapedDeleteNotReconciled`, `EventualConvergenceForeignRowNotReconciled`, `EventualConvergenceReapInsideGrace`, `EventualConvergenceDeliverOverwrites`, `EventualConvergenceFallOffUndetected`, `EventualConvergenceReattachWithoutReseed`, `EventualConvergenceNoReseedOnReceiverRestamp`, `EventualConvergenceCoordinatedRestoreCutsOneCluster`, `EventualConvergenceReshardSkipNotRetried`, `EventualConvergenceSoftDeleteSkipNotRetried`, `EventualConvergenceRetryPassSkipsRows`, `EventualConvergenceAlignedComparesPhysicalTree`, `EventualConvergenceNoBootstrapFloor`, `EventualConvergenceFloorAtOriginClock`, `EventualConvergenceFloorDropsWhileProvisional`, `EventualConvergenceUnstableImportKeepsFloor`, `EventualConvergenceNoFloorWriteGate`, `EventualConvergenceReapIgnoresThirdOrigin`, `EventualConvergenceDetachedExportSettlesReattach`, `EventualConvergenceOwedExportCompletesReseed`, `EventualConvergenceShadowCopyOpensEmpty`, `EventualConvergenceCutoverKeepsLiveTree`, `EventualConvergenceHeldWriteNotForwarded` |
| EventualKept | Every way a write reaches another cluster is fair and is never undone: the stream delivers, a trim in either direction forces a re-seed, a delivery during a shadow hold reaches the copy, an aborted shadow import is re-driven rather than recorded as complete, and a re-driven drain applies every row into its own copy, because the drain's dedupe memory is scoped to the copy it applied into. On the base, EventualConvergence implies it. | Faithfully inexpressible | `EventualKeptDedupeOutlivesShadowCopy`, `EventualKeptReverseFallOffUndetected`, `EventualKeptAbortedReseedCompletes`, `EventualKeptHeldDeliveryDropped` |

No mutation adds an action, and every `EventualConvergence` mutation leaves the
fairness intact. The floor's mutations run in the Floor variant's instance
(their `BOUNDS`); `EventualConvergenceReapIgnoresThirdOrigin` needs a third
write and runs with `MaxHlc = 2` instead of the variant's write bound. The
seven shadow-import mutations run in the Mutual variant's instance
(`Mutual = TRUE`), the only one in which a shadow copy is held.

`EventualConvergenceReBootstrapSkipsTombstones`, an export that carries no
retained tombstone, was retired: with the any-origin reconcile in the model, a
missing tombstone is repaired by the reconcile, so the mutation no longer
reproduces a reachable failure here. The export's tombstone rows stay checked
by the main module's `EventualConvergenceSnapshotDropsDeletes` mutation and by the `ExportRow`
detectors.

### What writing the module changed in the design

#4537's first proposal:

- **The fabricated delete is at the captured HLC t, not `succ(t)`.** A
  tombstone wins the HLC tie, so it still removes the captured value, and it
  is never above the source's delete.
- **An unstable pass must be retried, and the retry must re-apply its rows**
  (`EventualConvergenceReshardSkipNotRetried`,
  `EventualConvergenceSoftDeleteSkipNotRetried`,
  `EventualConvergenceRetryPassSkipsRows`).
- **A soft delete needs an epoch, not only a flag**
  (`ReconcileDeletesOnlyDeletedDeleteEpochUnbumped`).
- **The aligned comparison uses the lineage token alone**
  (`EventualConvergenceAlignedComparesPhysicalTree`).
- **The generation gate compares with the aligned lineage, not only export
  open with close** (`ReconcileDeletesOnlyDeletedGenerationAtExportOnly`).

The extension to #4549, #4615, #4586 and the source-restore contract:

- **A foreign row is read at the end of the drain, not pre-captured.** A
  write another cluster made during the drain is otherwise missed; while its
  HLC is not yet below the watermark, a retry is owed.
- **The watermark is per lineage.** A source restore drops what it had
  applied, so a watermark carried across it vouches for writes the new
  contents lack (`ReconcileDeletesOnlyDeletedWatermarkKeptAcrossRestore`).
  With nothing undelivered it is one past the origin's clock, not unbounded.
- **Realignment checks the end of the drain too.** A source key taken during
  the drain and not carried is an orphan the open capture cannot see
  (`ReconcileDeletesOnlyDeletedRealignOnOpenCaptureOnly`).
- **An aligned receiver must refuse a stale-lineage batch** (#4673), or a
  realigned receiver applies a write the restore dropped and a later pass
  deletes it. The refusal must hold on every apply entry, the causal-buffer
  drain and a dead-letter replay included (#4707), since either can deliver
  the batch after the realign.
- **The reap waits for every attached peer (P), and a detach releases it.**
  Without the detach, P alone would keep every reaped delete from a peer and
  the reconcile would be dead code.
- **A coordinated restore merges the leaf clock and resets the watermark** at
  the cut, or a later write stamps below the cut's value.

Porting #4549's drop floor into the module (the Floor variant), for the
#4439 confirmation pass's finding C2:

- **`EventualConvergence` needed a clause for the unremedied restore.** With
  the source's watermark exact, a provisional floor that dropped instead of
  deferring, or an unstable import that kept its floor, lost nothing the
  property checked: a retry pass re-carries the row, and after a unilateral
  source restore the property claimed nothing. `Kept` - the receiver keeps
  every write of another origin until a coordinated restore - is what makes
  `EventualConvergenceFloorDropsWhileProvisional` and
  `EventualConvergenceUnstableImportKeepsFloor` fire.
- **A receiver restore is answered by every sender's re-seed.** With only the
  source's, a third origin's write the restore removed never comes back.
  Production already re-seeds from every sender (#4586); the model now
  rewinds the third origin's edge in `RestoreR`.
- **The write gate is live only because retries back off and re-attaches are
  finite.** Every install refuses the write then in flight. A retry pass, or
  a re-attach, that always landed in that window would refuse it for ever.
  The retry's backoff (a minute, doubling) and a bounded number of operator
  re-attaches rule that out; the model encodes the first as a guard on
  `BeginExport("reconcile")` and bounds the second in the Floor variant.
- **An owed export cannot complete a re-seed** (#5116). A terminal
  phase is not enough: completion publication, its epoch getters and P must
  retain protection until a successor settles the reconcile
  (`EventualConvergenceOwedExportCompletesReseed`). The detached reattachment
  separately requires a fresh epoch (`EventualConvergenceDetachedExportSettlesReattach`).
- **The reap's D covers every origin, a third one's included**
  (`EventualConvergenceReapIgnoresThirdOrigin`), as production's
  `ReplicationTombstoneReapGate` already did.

## Deliberate abstraction gaps

- **What the main module covers.** Everything [`Replication.tla`](Replication.tla) covers - loss, duplication
  and reordering, the cycle-break, the identity cache, the causal buffer,
  dead-lettering and restarts - is out of scope here; see
  [`Refinement.md`](Refinement.md#deliberate-abstraction-gaps).
  No production symbol: the behaviour is the main replication module's, mapped
  in that module's own refinement note.
- **One key, two clusters; three in the Floor variant.** In the base the
  receiver's own write stands for every non-source origin. The Floor variant
  adds a third cluster q that only writes: its replica, the reap's hold for
  it as a peer (P over q) and its own exports are not modelled, and its
  re-seed of the receiver is a rewind of its edge. The variant bounds writes
  at two and detaches at one to fit the per-run budget; the one floor
  mutation that needs three writes runs with fewer HLCs instead.
  No production symbol: the gap bounds the checked instance; it is not a
  production mechanism.
- **The floor's held-write exemption.** It is not exercised: the model's source
  applies every write it receives, so it holds none back. The exemption is
  pinned by `ReplicationApplierTests.ApplyAsync_applies_a_held_write_and_a_write_at_or_above_the_floor`,
  and held writes themselves are the low-watermark companion's
  ([`ReplicationLowWatermark.Refinement.md`](ReplicationLowWatermark.Refinement.md)).
  Production symbols: `ReplicationApplier`.
- **The floor is read under the export's opening lineage only.** The model
  reads the watermark atomically with the export's open, so a frontier read
  under another lineage never arises; production refuses one
  (`BootstrapForeignDeleteReconcile.FrontierMatchesOpen`).
  Production symbols: `BootstrapForeignDeleteReconcile.FrontierMatchesOpen`.
- **Source deliveries are not split.** The source's deliveries to the
  receiver are not split into admission and landing. A source write a shard root refuses as stale is re-shipped,
  which only delays it, and the source's origin is never floored.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **CRDT trees.** The reconcile is last-writer-wins only. The model has no
  CRDT delete, so it neither needs nor checks that gate.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **The reap guard's D and P.** They are stated over the model's single key and
  its edges into the source; their production form is #4615's ceiling over every origin and peer.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **At most one disruption.** At most one disruption of either tree per behaviour: a source restore,
  a reshard, a resize, a soft delete or a receiver restore. Each gate is
  checked against the disruption it exists for; combinations are bounded out.
  No production symbol: the gap bounds the checked instance; it is not a
  production mechanism.
- **A read of a soft-deleted tree.** It fails in production. The model lets the
  export carry nothing instead, the shape that would mislead the reconcile.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **A receiver restore.** It is taken only once the receiver's own writes have
  reached the source: one that destroys unshipped writes is a unilateral
  restore of their source, which the source-restore contract covers.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **The coordinated restore.** It is one atomic step; its saga's prepare, vote
  and commit are covered by the chaos suite, not this module.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **Receiver reaps.** They are not modelled, so a receiver tombstone is never
  garbage-collected.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
- **The shadow import only in the Mutual variant.** The base and Floor
  instances merge the export into the receiver's tree; production stages it on
  a shadow copy of the tree and cuts over to it. With every local write and
  delivery forwarded into the copy and no copy ever aborted, the two agree, so
  the reconcile and the drop floor are checked over the merge. The Mutual
  variant models the copy, the cutover and the abort in both directions, and
  takes no disruption, detach, third origin, scoped export or reconcile retry
  to stay inside the per-run budget.
  No production symbol: the gap bounds the checked instance; it is not a
  production mechanism.
- **An aborted import that nobody re-drives.** A committed replicated apply
  routed to a held copy (the DeliverHeld action) is discarded with an aborted copy, and
  its identity stays in the live dedupe cache, so a re-ship of it would be
  acknowledged without being applied; only the re-driven import's export
  recovers it. The model's re-seed stays owed after an abort, as the sender's
  repeated re-seed request keeps it, so it is always re-driven. An import that
  no repeated request re-drives - one an operator started - would lose such a
  write from the original tree; that case is outside this module and is not
  checked here. The model does not use the dedupe memory on the stream.
  Production symbols: `LatticeBootstrapCoordinatorGrain.ProcessNextPhaseAsync`, `RecentApplyCache`.
- **The dedupe memory with one key.** An export of one key carries one row,
  so the unmutated drain never meets its own dedupe memory: the model checks
  only its scope, that an identity recorded against one copy is not taken as
  applied into another. Duplicate emits within one drain (a split or merge's
  shadow forward) are the main module's identity cache.
  Production symbols: `RecentApplyCache`.
- **A new peer of a CRDT tree.** The model's values are plain ones, and `oldS` holds what was logged before
  a new lineage. Production uses the same boundary for a CRDT tree's new or returning peer, below which the
  log can hold deletes from before the tree was declared (#7026). That such a peer shows no deleted amount
  is pinned by `NewPeerOfAnOlderCrdtTreeIntegrationTests`, not by the model.
  Production symbols: `ReplicationShipperGrain.StartNewPeerAfterOlderDeletesAsync`,
  `ReplicationShipperGrain.ShipOnlyWhatComesNextAsync`.
- **A failed export.** The source's cutover is the only failure modelled; a
  transient export fault re-drives the same way and adds no behaviour.
  No production symbol: the gap is a modelling abstraction with no single
  production owner.
