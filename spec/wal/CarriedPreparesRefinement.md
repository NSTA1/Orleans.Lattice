# Refinement note: prepares that bring their stamp along, mapped to production

This note maps [`WalCarriedPrepares.tla`](WalCarriedPrepares.tla) to Orleans.Lattice as it exists in code. It
is a documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A leaf that opens applies range deletes before the commits of batches. For each prepare it reads it
has to know whether the batch had been settled when a delete came: then the delete removed what the
batch had brought, and the commit must not bring it back. For a prepare that the leaf stamped itself
the stamps say so ([`WalDeleteOrder`](DeleteOrderRefinement.md)). A prepare from another leaf, shard
or cluster keeps its stamp, which may lie below the delete's although it came later. There the delete
says how far the leaf had taken such prepares in, as an offset per log partition.

Each rule has a mutation that takes it away:

- `CarriedPrepareIsNeverSettled` is the gap that was left of #7006: the deleted value came back.
- `CarriedPrepareGoesByItsStamp` is the simple rule that must not be built: a value that was
  acknowledged after the delete is lost.
- `MarkerIsNotNamed` and `PrepareBeingLoggedIsNotNamed`: the offset is one maximum for all batches
  of a partition, so a delete has to name every batch it knows to be open. A value that is handed on
  is named too while it is being logged. That has no mutation: here the marker or the name in the
  snapshot covers it as well.
- `HandOverDoesNotWait` and `HandOverWaitsOnlyAtTheStart`: a counter's change that was handed on was
  added while a range delete was being logged, and the deleted amount stayed. Found by reading for
  this model.
- `SnapshotLosesTheOffsets`: a snapshot has to hold the offsets as well.
- `SnapshotForgetsOpenBatches`, `NameSparesNoKey` and `DivisionForgetsTheNames` (#7043): a marker is not
  stored. The snapshot therefore names the batches open elsewhere, a delete spares their keys, and a
  leaf that divides again passes the names on.
- `StaleNameCountsAsOpen`: such a name can outlive its batch, so it only spares a key without a value.
  If the delete counted the batch as open, the deleted amount of a counter would come back.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `shape` | How each batch comes, its stamp, whether its key is a counter, its log partition, whether it is from another cluster, and whether the key had a value before. | The batch and its prepare; `CarriedPrepareRecord.Is` tells whether a record has a stamp from elsewhere. |
| `batch` | Where the prepare is: not sent, being logged, logged, held or settled. | `BPlusLeafGrain.BeginLoggingPrepare` until it is held, then the leaf's pending mutations. |
| `decided` | The committed batches. | The commit records of the batches. |
| `marker` | The batches of which the leaf has only a marker. | The markers that a division hands to the new leaf. |
| `names`, `divided` | The batches of which the leaf has only the name, from a snapshot, and whether it has divided again since. | `LeafSnapshotBlob.BatchesOpenElsewhere` and `SiblingInitialization.BatchesOpenElsewhere`. |
| `held` | Which record of the prepare the leaf holds: its neighbour's or its own shard's newest. | `CarriedPrepareRecord.Or`. |
| `row` | The rows, by what they show. | The row cache. |
| `clock` | The leaf's clock. | `LeafNodeState.Clock`. |
| `upTo` | Per partition, the offset of the last prepare from elsewhere the leaf has taken in. | What `BPlusLeafGrain.NoteCarriedPrepare` keeps, also in `LeafSnapshotBlob.CarriedPreparesUpTo`. A leaf born beside an open change starts with what its donor had taken in (`BPlusLeafGrain.TakeInPreparesBeforeBirth`). |
| `del` | The range deletes, with what they record. | `DeleteScope`, with `DeleteScope.CarriedPreparesUpTo`. |
| `wal` | The log, by partition. | The WAL shard. |
| `removed`, `owed`, `missed`, `reopens` | What a delete has removed for good, which batches came after the last delete, which were open unknown to the leaf when a delete came, and how often it has opened again. | Ghosts, with no production counterpart. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Decide(b)` | A batch whose prepare is on the leaf's neighbour commits there. | `BPlusLeafGrain.ApplyTxTerminalAsync` on the leaf that has divided. | Yes: `BPlusLeafGrainTests.What_a_batch_open_during_a_division_commits_stays_under_an_earlier_range_delete_of_the_new_leaf`. |
| `Send(b)` | A leaf that has given the key away hands the value on to its owner, however many leaves lie between, or another shard or cluster passes the prepare on. | `BPlusLeafGrain.FindOwnersAsync`, `BPlusLeafGrain.ApplyPreparedReplayCommitAsync`, and the write path under a carried stamp. | Yes: `BPlusLeafGrainTests.A_batch_reaches_its_owner_however_many_leaves_away`, `BPlusLeafGrainTests.What_a_batch_hands_on_after_a_division_is_deleted_only_by_a_delete_that_came_later` and `BPlusLeafGrainTests.What_a_batch_of_another_cluster_brought_is_deleted_only_by_a_range_delete_that_came_later`. |
| `Store(b)` | The leaf's record of the prepare is stored. | The append to the WAL shard. | Yes: `BPlusLeafGrainTests.What_a_batch_was_logging_when_a_range_delete_came_reads_the_same_after_an_opening`. |
| `Take(b)` | The leaf learns the offset, notes it, and holds the prepare. | `BPlusLeafGrain.NoteCarriedPrepare`. | Yes: `BPlusLeafGrainTests.What_a_batch_was_logging_when_a_range_delete_came_reads_the_same_after_an_opening`. |
| `Commit(b, forgets)` | The batch commits here, and its name goes, or is left behind. A counter's change waits for a delete of its key that is being logged, up to the moment it is added. | `BPlusLeafGrain.ApplyReplayTxCommitAsync` and `BPlusLeafGrain.ApplyTxTerminalAsync`, both with `BPlusLeafGrain.AwaitDeletesUnderCommitAsync`. | Yes: `BPlusLeafGrainTests.A_change_handed_on_while_a_range_delete_is_being_logged_is_added_after_it`. |
| `BeginDelete(d)` | A range delete that finds a value gets its stamp, and records the offsets and the open batches. | `BPlusLeafGrain.ScopeOfRangeDelete` with `BPlusLeafGrain.WithOpenBatches`. | Yes: `BPlusLeafGrainTests.What_a_batch_was_logging_when_a_range_delete_came_reads_the_same_after_an_opening` and `BPlusLeafGrainTests.What_a_batch_open_during_a_division_commits_stays_under_an_earlier_range_delete_of_the_new_leaf`. |
| `StoreDelete(d)` | Its record is stored. | The append to the WAL shard. | Yes: `BPlusLeafGrainTests.What_a_batch_hands_on_after_a_division_is_deleted_only_by_a_delete_that_came_later`. |
| `LandDelete(d)` | It removes what it found. | `BPlusLeafGrain.DeleteRangeCoreAsync`. | Yes: `BPlusLeafGrainTests.What_a_batch_hands_on_while_a_range_delete_runs_reads_the_same_after_an_opening`. |
| `Reopen(last)` | The leaf stops and opens from its log. The partition with the most to read comes last. | `BPlusLeafGrain.ReplayWalSinceCheckpointAsync`, with `BPlusLeafGrain.WasSettledBefore` and `DeleteScope.HadTakenIn`. | Yes: `BPlusLeafGrainTests.What_a_batch_hands_on_after_a_division_is_deleted_only_by_a_delete_that_came_later`. |
| `ReopenFromSnapshot` | The leaf opens from a snapshot that is gone later. | `LeafSnapshotBlob.CarriedPreparesUpTo` and `LeafSnapshotBlob.BatchesOpenElsewhere`. | Yes: `BPlusLeafGrainTests.A_snapshot_names_a_batch_as_open_elsewhere_until_it_ends_here` and `BPlusLeafGrainTests.A_delete_after_an_opening_from_a_snapshot_records_what_a_batch_had_handed_on_before`. |
| `DivideAgain` | The leaf divides again, and the new leaf gets the names as well. | `BPlusLeafGrain.BatchesOpenElsewhereFrom`. | Yes: `BPlusLeafGrainTests.A_division_passes_on_which_batches_are_open_elsewhere`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `OpeningAgrees` | A leaf that opens again shows what it showed before it stopped. | Yes: `BPlusLeafGrainTests.What_a_batch_hands_on_after_a_division_is_deleted_only_by_a_delete_that_came_later` and `BPlusLeafGrainTests.What_a_batch_hands_on_while_a_range_delete_runs_reads_the_same_after_an_opening`. |
| `DeletedStaysDeleted` | What a range delete has removed does not come back, on the open leaf or after an opening. | Yes: `BPlusLeafGrainTests.A_change_handed_on_while_a_range_delete_is_being_logged_is_added_after_it` and `BPlusLeafGrainTests.A_delete_after_an_opening_from_a_snapshot_records_what_a_batch_had_handed_on_before`. |
| `CommittedStays` | A value that was acknowledged after a range delete had ended stays. | Yes: `BPlusLeafGrainTests.What_a_batch_open_during_a_division_commits_stays_under_an_earlier_range_delete_of_the_new_leaf`. |
| `NoneMissed` | A range delete never comes while a batch is open of which the leaf knows nothing. | Yes: `BPlusLeafGrainTests.A_snapshot_names_a_batch_as_open_elsewhere_until_it_ends_here` and `BPlusLeafGrainTests.A_division_passes_on_which_batches_are_open_elsewhere`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A later delete over an older one.** If a range delete finds a key deleted already, the leaf leaves
  that tombstone as it is, and an opening puts the newer one there (`BPlusLeafGrain.ApplyDeleteRange`).
  A plain value that comes later with a stamp between the two is then gone after an opening. The model
  found it, a known issue (#7057), and leaves it out (`UnderATombstone`).
  Production symbols: `BPlusLeafGrain.ApplyDeleteRange`.
- **Batches an opening cannot judge.** A prepare without its original stamp and without the cluster it
  came from is not modelled, nor is a batch that is aborted.
  No production symbol: the gap bounds the checked instance.
- **Snapshots of older builds.** They name no batches. A leaf that opens from one, with a batch open
  elsewhere, can lose the batch's value as before (`LeafSnapshotBlob.BatchesOpenElsewhere`).
  Production symbols: `LeafSnapshotBlob.BatchesOpenElsewhere`.
- **A plain value below a tombstone.** If the key had a value before, the delete leaves a tombstone, and
  a batch that was prepared before it loses to it, also if it commits later. That is the rule for
  prepared values, on the open leaf and after an opening alike. `CommittedStays` counts only values
  that are above the row.
  No production symbol: the gap bounds what the property claims.
- **Single deletes.** They follow the same rule for the offsets (`BPlusLeafGrain.ScopeOfDelete`), but
  the module has range deletes only.
  Production symbols: `BPlusLeafGrain.ScopeOfDelete`.
- **Older builds.** A delete without the offsets cancels no prepare from elsewhere, so a deleted value
  can come back, and none is lost. Pinned by
  `CarriedPrepareRecordTests.A_delete_from_an_older_build_had_found_nothing_it_can_name`.
  Production symbols: `DeleteScope.HadTakenIn`.
- **The online snapshot.** `SnapshotProjectionFolder` applies the same rule to a copy made from the log.
  Pinned by `CarriedPrepareRecordTests.A_copy_removes_a_frozen_batchs_value_only_with_a_delete_that_had_found_it`.
  Production symbols: `SnapshotProjectionFolder`.
- **An opening that is cut short.** The module reads the log to its end in one step.
  [`DeferredReplayWork`](DeferredReplayWorkRefinement.md) has interrupted openings.
  No production symbol: the other module's note maps it.
- **The instance is small.** Two batches with one key each, two partitions, one opening, and one range
  delete, or two beside plain values.
  No production symbol: the gap bounds the checked instance.
