# Refinement note: a projection rebuild beside a leaf division to production

This note maps [`RebuildDivision.tla`](RebuildDivision.tla) to Orleans.Lattice as it exists in
code. It is a documented mapping, not a refinement proof: the gates check its names,
detectors and coverage, and none checks its claims.

An operator can rebuild a leaf's projection: the leaf's memory is emptied, and the activation
ends, so that the next one starts from the stored snapshot and the log. A division of the leaf
saves its intent, sets its sibling up, and only then reads from memory the rows it moves. A
rebuild in between left it none. The division went on and narrowed the leaf, and the rows
were in neither leaf (#6994).

**The rule.** A rebuild waits for the lock that a division holds from start to end, and holds
it while it empties the leaf. An activation that a rebuild has emptied neither starts nor
resumes a division; the next activation does.

`RebuildDoesNotWait` is production before the fix. `EmptiedLeafStartsDivision` and
`EmptiedLeafResumesDivision` are the second form of the fault: a drive that was still running
puts back the rows the log holds, and the rows that only the snapshot holds are lost.

One leaf with one key that stays and two that move divides once. There is one rebuild, and
there are three writes and two lost silos.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `act` | The leaf's activation. | A `BPlusLeafGrain` activation; `"emptied"` is `BPlusLeafGrain._projectionDiscarded`. |
| `cache` | The rows in its memory. | The leaf's row cache. |
| `lock` | Who holds the division lock. | `BPlusLeafGrain._splitGate`. |
| `step`, `sent` | How far the running division is, and the keys whose rows it has moved. | The progress of `BPlusLeafGrain.CompleteSplitAsync`. |
| `intent` | A division has begun and is not finished. | `LeafNodeState.SplitInFlight` in the stored row. |
| `narrowed` | The leaf no longer declares the keys that moved. | `LeafNodeState.HighKeyExclusive` in the stored row. |
| `snap` | The stored snapshot's rows. | `LeafSnapshotBlob`. |
| `log`, `tail` | The writes in order, and the newest one that is trimmed. | The leaf's records in the write-ahead log. |
| `sib` | The sibling's rows, and the log position it starts to read after. | The new leaf, and the position `BPlusLeafGrain.SetCheckpointOffsetHintsAsync` gives it. |
| `rebuilds`, `faults` | The rebuilds left, and the silos lost. | Bounds of the instance. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(k)` | A write reaches the log and the leaf's memory, also on an activation a rebuild has emptied. | `BPlusLeafGrain.SetAsync`. **Environment action.** | Yes: `BPlusLeafGrainSplitTransferRaceTests.Split_carries_a_row_overwritten_during_its_transfer_to_the_sibling`. |
| `BeginDivision` | A division takes the lock and stores its intent. An emptied leaf starts none. | `BPlusLeafGrain.SplitAsync`. | Yes: `BPlusLeafGrainTests.Rebuilt_activation_neither_starts_nor_resumes_a_division`. |
| `ResumeDivision` | A later activation resumes a division that broke off. An emptied leaf resumes none. | `BPlusLeafGrain.RecoverSplitForWriteAsync` into `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.Rebuilt_activation_neither_starts_nor_resumes_a_division` and `BPlusLeafGrainBoundedSplitTransferTests.A_resumed_division_after_an_interruption_loses_and_duplicates_nothing`. |
| `SetUpSibling` | The sibling is set up without rows. | `BPlusLeafGrain.InitializeSiblingAsync`. | Yes: `BPlusLeafGrainSiblingInitTests.InitializeSibling_is_idempotent_on_write_once_slots`. |
| `MoveRows(k)` | The rows of a key are read from memory and stored at the sibling. | The transfer in `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.Every_row_at_or_above_the_pivot_is_transferred_exactly_once`. |
| `GivePosition` | The sibling is told where to start to read, after everything it was given. Production reads the end of the log earlier, before it stores the division, and hands that position on once the rows have moved; a resumed division gives none, and the sibling reads from the start of the log. The model takes the end of the log only here. That is the harder case, because the sibling then skips more. | `BPlusLeafGrain.CaptureSplitCutAsync`, handed on by `BPlusLeafGrain.SetCheckpointOffsetHintsAsync`. | Yes: `BPlusLeafGrainTests.A_hinted_siblings_capture_holds_every_row_its_donor_handed_it_at_coverage_of_at_least_the_hint`. |
| `Narrow` | The leaf stops declaring the keys that moved, and the lock goes. | The end of `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.Donor_whose_narrow_is_durable_replays_no_row_of_the_moved_range`. |
| `RebuildWaits` | A rebuild waits for the lock. | `BPlusLeafGrain.EnterRebuildAfterDivisionAsync`. **Environment action:** an operator starts it. | Yes: `BPlusLeafGrainTests.Rebuild_waits_for_a_division_and_reports_the_leafs_new_successor` and `ProjectionRebuildDuringDivisionIntegrationTests.Rebuild_during_a_division_loses_no_row`. |
| `RebuildResets` | Under the lock it empties the leaf's memory and asks for the activation to end. | `BPlusLeafGrain.ResetProjectionHoldingGateAsync`. | Yes: `BPlusLeafGrainTests.Rebuild_waits_for_a_division_and_reports_the_leafs_new_successor`. |
| `DrivePutsBack` | A drive that was running puts back the rows the log still holds. | `BPlusLeafGrain.ReplayPartitionAsync`. **Environment action.** | Yes: `BPlusLeafGrainTests.Rebuilt_activation_neither_starts_nor_resumes_a_division`. |
| `EmptiedEnds` | The emptied activation ends. | The deactivation that `BPlusLeafGrain.ResetProjectionHoldingGateAsync` asks for. | Yes: `BPlusLeafGrainTests.Rebuild_whose_persist_fails_deactivates_instead_of_serving_an_empty_leaf`. |
| `Crash` | A silo is lost. | The end of the activation at any step. **Environment action.** | Yes: `BPlusLeafGrainBoundedSplitTransferTests.An_interruption_mid_transfer_leaves_the_donors_durable_state_whole`. |
| `Activate` | The next activation starts from the snapshot and the log. | `BPlusLeafGrain.ExecuteActivationReplayAsync`. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_takes_snapshots_again_after_it_reactivates`. |
| `Capture` | The leaf stores a snapshot, and the log is trimmed to it. An emptied leaf stores none. | `BPlusLeafGrain.CaptureSnapshotCoreAsync`. | Yes: `BPlusLeafGrainTests.Rebuild_keeps_the_stored_snapshot_when_a_drive_runs_while_its_persist_is_in_flight`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `NoRowLost` | At every moment a restart can read the newest acknowledged row of every key again, from the leaf that declares it. | Yes: `ProjectionRebuildDuringDivisionIntegrationTests.Rebuild_during_a_division_loses_no_row` and `BPlusLeafGrainTests.Rebuilt_activation_neither_starts_nor_resumes_a_division`. |
| `OpenLeafHoldsItsRows` | A leaf that was not emptied holds the newest row of every key it declares. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_takes_snapshots_again_after_it_reactivates`. |
| `DivisionEnds` | A division that has begun is finished, by a later activation if need be. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.A_resumed_division_after_an_interruption_loses_and_duplicates_nothing`. |
| `LeafReturns` | A leaf that a rebuild has emptied comes back. | Yes: `BPlusLeafGrainTests.Rebuild_whose_persist_fails_deactivates_instead_of_serving_an_empty_leaf`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A wait that runs out.** Production waits at most
  `LatticeOptions.LeafReplayBarrierWaitBudget` and then refuses the rebuild, which has changed
  nothing by then. The model waits for as long as it takes. Pinned by
  `BPlusLeafGrainTests.Rebuild_waits_for_a_division_and_reports_the_leafs_new_successor`.
  Production symbols: `BPlusLeafGrain.EnterRebuildAfterDivisionAsync`,
  `LatticeOptions.LeafReplayBarrierWaitBudget`.
- **The rebuild of a whole shard.** It walks the leaves by the link each one returns. A leaf
  reads that link after the wait, so the walk does not pass over a sibling that has just been
  born. The model has one leaf and no walk. The same test pins it.
  Production symbols: `BPlusLeafGrain.RebuildProjectionAndNextSiblingAsync`.
- **Divisions that the shard root drives.** The integration test runs a rebuild beside one and
  fails in one of its cases without the fix: a division that the leaf runs itself, stopped at
  the sibling's setup. The cases with the shard root are not detectors, and the model does not
  tell the two kinds apart. [`DivisionTurns.tla`](DivisionTurns.tla) models when a root-driven
  division runs.
  No production symbol: the gap is which caller starts a division, not a mechanism.
- **An opening is one step.** `Activate` gives the leaf every row at once, and `GivePosition` therefore names
  the end of the log. Production names what the leaf has read, and the end of the log only where it has
  read nothing. A leaf that is still opening does not divide (#7042, #7096), so what is left is a record that
  another author has logged since. [`WalDivisionPosition`](../wal/DivisionPositionRefinement.md) has that.
  Production symbols: `BPlusLeafGrain.IsReadingToOpen`, `BPlusLeafGrain.CapAtOwnReadFrontier`.
- **A row is the set of its records.** Reading a record never takes another away here. In production a
  newer or equal stamp decides which row stays, and the record of a division that a new leaf reads
  has the stamp of the last change. For a counter that lost amounts (#7080), which this module
  cannot show; [`DivisionTransfer`](DivisionTransferRefinement.md) does.
  Production symbols: `LwwValue.Merge`.
- **Writes while rows are moved.** The model holds back a write to a key that moves. In
  production one that was admitted before may still land, and the division moves it in a last
  sweep. [`DivisionReads.tla`](DivisionReads.tla) models that.
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`.
- **What else meets a rebuild.** Snapshots, pins and the stored checkpoint are
  `WalDurability`'s `Rebuild` configuration.
  No production symbol: the behaviour is `WalDurability`'s, mapped in that module's own note.
