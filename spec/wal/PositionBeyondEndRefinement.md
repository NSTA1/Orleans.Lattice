# Refinement note: a stored position beyond the end of the log

This note maps [`WalPositionBeyondEnd.tla`](WalPositionBeyondEnd.tla) to Orleans.Lattice as it exists in
code. It is a documented mapping, not a refinement proof: the gates check its names, detectors and
coverage, and none checks its claims.

A leaf stores how far it has read its log, in its row, in its snapshot and in its pin. In v10.3.0 to v10.6.0
a leaf of a tree that was resized online could take a position in the old tree's longer log for its own
(#7034). Its next opening skipped every record below that position (#7037, `PositionIsNotCompared`), and the
log was trimmed up to it.

A leaf that opens now compares its positions with the end of the log. If one lies at or beyond the end, it
corrects all of them before it reads:

1. **The pin first.** It is removed and set again without a position, so nothing more is trimmed
   (`PinStaysHigh`).
2. **Then the snapshot.** Its claim goes down to just below the oldest record that is left
   (`ClaimStaysHigh`). Its rows stay: the log may no longer have them, or never had them
   (`CorrectionDropsTheSnapshot`). So a snapshot that claims nothing is loaded too
   (`SnapshotWithoutPositionIsIgnored`).
3. **Last the row** (`RowStaysHigh`). Then the leaf opens as usual, from the snapshot and the log above it.

A stop between the steps is safe: what is not corrected yet is found again, while the log is still shorter.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `head`, `tail` | The next offset of the log partition, and the oldest one it still has. | The readable head that `WalSplitCut` carries, and `ILeafReplayCoordinatorGrain.GetTailOffsetAsync`. |
| `pin` | The leaf's pin. | The entry of the leaf and partition in `WalMaterialiserPinState`. |
| `mine` | What the leaf has acknowledged. | Not applicable: a modelling device. |
| `row` | The position in the row. | `LeafNodeState.ProjectionCheckpointOffset` and `LeafNodeState.ProjectionCheckpointOffsetsByPartition`. |
| `snap` | The stored snapshot. | `LeafSnapshotBlob`, with `LeafSnapshotBlob.SnapshotOffsetsByPartition` for the claim. |
| `up` | The leaf, and the step of its correction. | The activation of `BPlusLeafGrain`, with `BPlusLeafGrain.CorrectPositionsBeyondTheLogAsync`. |
| `rp`, `cache` | How far it has read, and its rows. | The replay's position and the leaf's row cache. |
| `came`, `false`, `lost`, `blind` | What the older build did, and what follows from it. | Not applicable: ghosts of the model. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write` | The leaf logs a write and serves it. | The write methods of `BPlusLeafGrain`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `OtherLeafWrites` | Another leaf writes to the same partition. | The same methods on another leaf. | Yes: `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `ReadOn` | An open leaf reads on. | `BPlusLeafGrain.DriveStarvedCheckpointAsync`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `Save` | It saves a snapshot, never with a lower claim. | `BPlusLeafGrain.CaptureSnapshotAsync` and `LeafSnapshotStorageGrain.SaveAsync`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `StoreRow` | It stores its position. | `ILeafProjection.FlushCheckpointAsync`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `PublishPin` | Its pin follows the lower of row and snapshot. | `BPlusLeafGrain.ResolveDurablePinForPartition`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `Trim` | The log is trimmed up to the pin. | `LatticeWalGc.RunOnceAsync`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `Stop` | The leaf stops at any moment. | Not applicable: a fault, with no production step. | Yes: `PositionBeyondTheLogIntegrationTests.A_correction_that_breaks_off_is_made_again`. |
| `TakesAForeignPosition` | An older build stores a position of another log. | Not applicable: v10.3.0 to v10.6.0 did it, and this build no longer does (#7034). | Yes: `ResizedTreeCrdtLogIntegrationTests.Ordinary_values_written_after_a_counter_of_a_resized_tree_survive_a_crash`. |
| `Open` | The leaf compares its positions with the end of the log, and reads or corrects them. | `BPlusLeafGrain.ThrowIfPositionIsBeyondTheLog`, called where an opening has learned the end. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `LowerPin` | The pin is removed and set again without a position. | `BPlusLeafGrain.CorrectPositionsBeyondTheLogAsync`, with `ILeafCursorReporter.UnregisterAsync` and `ILeafCursorReporter.SeedDurableMaterialiserBlockManyAsync`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `LowerSnapshot` | The snapshot's claim goes down, and its rows stay. | `LeafSnapshotStorageGrain.LowerClaimsAsync`. | Yes: `PositionBeyondTheLogIntegrationTests.A_value_that_no_log_has_stays`. |
| `LowerRow` | The row's position goes down, and the opening begins again. | `BPlusLeafGrain.CorrectPositionsBeyondTheLogAsync`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `Read` | The leaf reads the next record of its log. | `BPlusLeafGrain.ReplayPartitionAsync`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `OpeningEnds` | It has read to the end, and serves calls. | `BPlusLeafGrain.RunReplayBarrierAsync`. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `OpenLeafIsWhole` | An open leaf shows every acknowledged write that its log or its snapshot still has. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `TrimmedIsStored` | After the correction nothing is trimmed that no snapshot has. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `ClaimIsWhole` | A snapshot has everything it claims. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |
| `PositionsAreTrue` | No stored position of an open leaf lies at or beyond the end of its log. | Yes: `PositionBeyondTheLogIntegrationTests.Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A log that has grown past the position.** Nothing tells such a position from a true one. The leaf skips
  what lies below it, as v10.6.0 does. A resize of the tree is the repair. The model promises nothing then
  (`blind`).
  No production symbol: the gap is a limit of the repair.
- **What was trimmed before the correction.** It is lost (`lost`). The leaf's log line names the oldest record left.
  No production symbol: the gap is a limit of the repair.
- **A trim that is under way.** While the pin is lowered it can end after the oldest record was asked for. The leaf
  then refuses to open instead of showing less (`BPlusLeafGrain.ThrowIfRecordsAreMissingAsync`).
  Production symbols: `BPlusLeafGrain.ThrowIfRecordsAreMissingAsync`.
- **Snapshots of a build before #2725.** They can claim nothing as well, and stayed in storage when their leaf was cleared.
  The model has none. In production a snapshot without a claim is loaded only if it is marked as lowered, so a leaf that gets
  such an id again sees none of the old rows.
  Production symbols: `LeafSnapshotBlob.ClaimsWereLowered`.
- **Several partitions.** The leaf corrects all partitions with a false position in one go.
  No production symbol: the gap bounds the checked instance.
- **Mixed versions.** A snapshot that is stored by a silo of v10.6.0 cannot be lowered. The leaf then opens
  with the lowered row and says so in the log; a later opening finds the claim again.
  Production symbols: `WalAppendFenceMethodProbe.IsDefiniteMethodUnknown`.
