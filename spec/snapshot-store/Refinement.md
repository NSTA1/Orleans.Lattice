# Refinement note: WalSnapshotStore to production

This note maps the TLA+ specification in [`WalSnapshotStore.tla`](WalSnapshotStore.tla) to
Orleans.Lattice as it exists in code. The Detector column names the production test that goes
red if the behaviour a row abstracts regresses.

## What this module is for

A leaf saves its rows as a snapshot, and the log below the snapshot is then trimmed. The
snapshot is kept by `LeafSnapshotStorageGrain`, a grain with a memory of its own that can fail
to write, and can go away and start again without the leaf. `WalDurability`
([its note](../wal/Refinement.md)) takes a save as one step that happens or does not, so it
could show neither of these:

- **An unsaved snapshot stays in memory** (#6999). After a failed write the store still
  answered with the new snapshot. A leaf that opened again took it for a stored one and gave
  the log up to it free. When the store went away too, the rows were gone.
  `UnsavedSnapshotStaysInMemory` reproduces it.
- **A replaced store counts from zero** (#7000). A large snapshot is sent in parts, and the
  store counts them in memory only. A store that takes over in the middle stored the next part
  as the first, and the commit published a snapshot without the parts before it.
  `LostStoreCountsFromZero` reproduces it.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `head`, `trim` | The writes in the log, and how far it is trimmed | The leaf's records in its WAL partition, and the partition's trim watermark. |
| `pin` | The log up to here may go. It never comes down | The leaf's materialiser pin in `WalMaterialiserPinGrain`. |
| `row` | The stored snapshot | The row of `LeafSnapshotStorageGrain`: a `LeafSnapshotBlob` with its rows, or a manifest that names segments. |
| `parts` | The stored parts, per run | The rows of `LeafSnapshotSegmentGrain`, by generation and index. |
| `late` | A failed write that may still land | A write of the row whose outcome its caller does not know. One that is not fresh fails on the ETag. |
| `up`, `known`, `man` | The store is active, knows what is stored, and what it takes for stored | The activation of `LeafSnapshotStorageGrain`, its field `storedRowUnknown` negated, and its state in memory. |
| `unsure` | The runs that a failed write names | The field `unconfirmedRuns` of `LeafSnapshotStorageGrain`. |
| `run`, `count` | The run it is taking parts for, and how many it has | Its fields `stagingGeneration` and `stagedSegmentCount`. |
| `leaf`, `cov` | The leaf is open, and what it takes for stored | The leaf's activation, and the coverage that `BPlusLeafGrain.RecordDurableSnapshotCoverage` keeps. |
| `phase`, `want`, `cut`, `next` | The snapshot it is sending in parts | The locals of `BPlusLeafGrain.CaptureSnapshotCoreAsync`. |
| `ends` | Times the store has gone away | Not a production variable: the bound of the model. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write` | A write is in the log | A write of the leaf, which is in the log before it is applied. **Environment action.** | Yes: `FailedSnapshotSaveIntegrationTests.Rows_written_after_the_last_good_save_survive_a_failed_one`. |
| `PublishPin` | The leaf gives the log free up to what it takes for stored | `BPlusLeafGrain.ResolveDurablePinForPartition`, merged by `WalMaterialiserPinGrain.Merge`. | Yes: `BPlusLeafGrainTests.Activation_seed_pin_never_publishes_an_offset_beyond_durable_snapshot_coverage`. |
| `Trim` | The log is trimmed up to the pin | `LatticeWalGc.TrimShardAsync`. **Environment action.** | Yes: `LatticeWalGcOffsetEntitlementTests.RunOnceAsync_offset_admission_still_stops_at_the_floor_and_attributes_it`. |
| `StoreStarts` | A store grain starts and reads the stored row | The activation of `LeafSnapshotStorageGrain`. | Yes: `BPlusLeafGrainTests.Capture_whose_store_is_replaced_part_way_keeps_the_previous_snapshot`. |
| `StoreEnds` | It goes away between two calls | A graceful stop of its silo, or an idle grain. **Environment action.** | Yes: `BPlusLeafGrainTests.Capture_whose_store_is_replaced_part_way_keeps_the_previous_snapshot`. |
| `StoreReadsAgain` | After a failed write it reads the row again before anything else | `LeafSnapshotStorageGrain.EnsureStoredRowKnownAsync`, at the start of every call. While the read fails, so does the call. | Yes: `LeafSnapshotStorageGrainTests.After_a_failed_save_the_store_answers_with_what_storage_holds` and `LeafSnapshotStorageGrainTests.While_the_row_cannot_be_read_again_the_store_answers_nothing`. |
| `LateWriteLands` | A write that was reported as failed is stored | The storage provider. Its ETag check refuses it once the row has changed. **Environment action.** | Yes: `LeafSnapshotStorageGrainTests.Segments_of_a_manifest_whose_write_failed_are_not_written_over`. |
| `LeafOpens` | The leaf loads the snapshot and reads the log from there | `BPlusLeafGrain.TryRehydrateFromSnapshotAsync`, then its replay. | Yes: `BPlusLeafGrainTests.Activation_rehydrates_cache_from_snapshot_when_offset_exceeds_checkpoint`. |
| `LeafCloses` | The leaf goes away, with what it takes for stored | A crash, a silo restart or a deactivation. **Environment action.** | Yes: `FailedSnapshotSaveIntegrationTests.Rows_written_after_the_last_good_save_survive_a_failed_one`. |
| `Save` | A snapshot in one piece | `LeafSnapshotStorageGrain.SaveAsync` into `LeafSnapshotStorageGrain.WriteManifestAsync`. After a failed write the previous snapshot is back in memory, and the leaf records no coverage. | Yes: `LeafSnapshotStorageGrainTests.After_a_failed_save_the_store_answers_with_what_storage_holds`. |
| `BeginSending` | A snapshot in parts begins. The store drops a run left open | `LeafSnapshotStorageGrain.BeginStagedSnapshotAsync`. | Yes: `BPlusLeafGrainTests.A_capture_that_follows_an_abandoned_staged_run_must_not_inherit_its_segments`. |
| `SendPart` | A part is stored, and the leaf compares its place | `LeafSnapshotStorageGrain.StageSnapshotSegmentAsync`, which returns the index, and `BPlusLeafGrain.ThrowIfStagedRunRestarted`. | Yes: `BPlusLeafGrainTests.Capture_whose_store_is_replaced_part_way_keeps_the_previous_snapshot`. |
| `Commit` | The store writes the snapshot over the parts it has | `LeafSnapshotStorageGrain.CommitStagedSnapshotAsync` into `LeafSnapshotStorageGrain.WriteManifestAsync`. | Yes: `LeafSnapshotStorageGrainTests.After_a_failed_save_the_store_answers_with_what_storage_holds`. |
| `SendingFails` | A call fails and the save is given up | `BPlusLeafGrain.CaptureSnapshotCoreAsync` ends with the fault. **Environment action.** | Yes: `BPlusLeafGrainTests.A_capture_that_follows_an_abandoned_staged_run_must_not_inherit_its_segments`. |
| `Stutter` | Nothing happens | Not a protocol step. | Not applicable: not a protocol step, so there is no production behaviour to detect. |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `StoredReachesTheLog` | The stored snapshot and the log together have every write. | Yes: `FailedSnapshotSaveIntegrationTests.Rows_written_after_the_last_good_save_survive_a_failed_one`. |
| `SnapshotIsWhole` | A snapshot has every row that it claims. | Yes: `BPlusLeafGrainTests.Capture_whose_store_is_replaced_part_way_keeps_the_previous_snapshot`. |
| `AnswerIsStored` | The store never answers with a snapshot that is not stored. | Yes: `LeafSnapshotStorageGrainTests.After_a_failed_save_the_store_answers_with_what_storage_holds`. |
| `LeafCanOpen` | A leaf that opens finds a snapshot that reaches the log. | Yes: `FailedSnapshotSaveIntegrationTests.Rows_written_after_the_last_good_save_survive_a_failed_one`. |
| `PinIsCovered` | The log is given free only up to the stored snapshot. | Yes: `BPlusLeafGrainTests.Activation_seed_pin_never_publishes_an_offset_beyond_durable_snapshot_coverage`. |
| `SendingEnds` | A snapshot in parts ends, stored or given up. | Yes: `BPlusLeafGrainTests.Capture_whose_store_is_replaced_part_way_keeps_the_previous_snapshot`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A failed write that lands after its store has gone.** The module lets such a write land
  only while the store that sent it is there, because `unconfirmedRuns`
  is in memory. If it landed later, a new store could be writing parts into the run it names.
  That takes a storage request that outlives its grain and lands between two calls of the next
  save. By reading, not reproduced.
  Production symbols: `LeafSnapshotStorageGrain.WriteManifestAsync`,
  `LeafSnapshotStorageGrain.StageSnapshotSegmentAsync`.
- **Calls arrive in the order they were sent.** A call of a save that was given up could
  otherwise add a part to the next one, after its last part. The commit uses the store's own
  count and would take it. By reading, not reproduced.
  Production symbols: `LeafSnapshotStorageGrain.CommitStagedSnapshotAsync`.
- **A save that the store cuts into parts itself.** `LeafSnapshotStorageGrain.PersistAsync`
  does that within one call, so nobody can take over in the middle. Its row is written as in
  `Commit`.
  Production symbols: `LeafSnapshotStorageGrain.PersistAsync`,
  `LeafSnapshotStorageGrain.WriteManifestAsync`.
- **Stores on an older build.** A store grain on v10.6.0 has the fault of #6999 until its silo
  is upgraded. It reports the index of each part, so a leaf on this build is protected against
  #7000 there too.
  Production symbols: `BPlusLeafGrain.ThrowIfStagedRunRestarted`.
- **Snapshots that are merged, refused or cleared.** Every save of the module covers more than
  the one before. Production also merges a save into a stored one, refuses one, and clears a
  snapshot when its leaf is deleted.
  Production symbols: `LeafSnapshotStorageGrain.MergeMonotone`,
  `LeafSnapshotStorageGrain.ClearAsync`.
- **Parts that nothing names.** A run that was never committed can leave parts behind. They
  take storage and are never read.
  Production symbols: `LeafSnapshotStorageGrain.RetirePendingAsync`.
- **One leaf, one partition, two parts.** A write is a new row. Checkpoints, replay and the
  other partitions are `WalDurability`'s.
  No production symbol: the gap is the size of the model, not a production mechanism.
