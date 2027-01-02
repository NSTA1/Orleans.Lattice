# Refinement note: a key that is copied while batches are open on it, mapped to production

This note maps [`WalCopiedRow.tla`](WalCopiedRow.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage, and none checks
its claims.

A resize and a shard move copy a key while callers go on. Atomic batches can be open on it that change it as a counter, set or map, write it as
a plain value or delete it. The order is that of their prepares, whichever is confirmed first. A row has one stamp for all that is in it. So a
leaf that is given a row, and holds or hears of an older change that is not in it, cannot tell by the stamp alone: was the change removed, or is its
batch still open at the source? Three rules answer that.

1. **A row goes with the names of the changes that are open at the source** (`BPlusLeafGrain.OpenChangesToName`). What is older than the row and not
   named is settled, and the copy drops it (`CopiedRowKeepsWhatIsSettled`), also a name that an earlier row brought (`CopiedRowKeepsAnOldName`). What is named counts once
   its batch ends, although the row is newer. A value or delete that was prepared after it still removes it (`CopiedRowNameOutlivesAValue`).
2. **The source applies the decided batches before it reads a row for the page** (`BPlusLeafGrain.ApplyDecidedBatchesAsync`). Otherwise the row names
   a batch whose end the copy may have had already. The copy remembers that end, so this is a second safety, and the model does not prove it necessary. A name of a batch
   that is settled would be waited for without end (`CopiedRowNamesASettledBatch`).
3. **If an end leaves the row newer than the batch's prepare, the source sends the row after it** (`ShardRootGrain.MirrorRowsNewerThanTheirBatchAsync`). The copy does not
   know what in its row is older than that batch, so what the source leaves has to win (`CopiedRowSendsNoRowAfterAnEnd`).

A batch that was open when the copy began is passed on by the sweep, and only if it still counts: an older change that the copy's row has settled
must not come back as an open one (`CopiedRowSweepBringsASettledChange`). One that the copy knows by name counts.

**Every end brings what the batch did to the key.** That holds in a tree that declares no kind, which is what this model is about: such a tree takes no batch from another
cluster (`ReplicationApplier.ClassifyInboundTree`), and the end of another cluster's batch is the one that says only that the batch is over. So passing a prepare on while the copy
is made, and the sweep of the older ones, are second safeties here: the model holds without either. The code still needs them where an own end comes without values, see the gaps below.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `call`, `turn` | The calls with their stamps, in which order they were decided, and which side has had the end. | `WalRecord` with `WalRecord.Timestamp`, and the batch's state in `ITxRegistryGrain`. |
| `clock` | The last stamp that the source gave. | `LeafNodeState.Clock`. |
| `source` | The row at the source, and the batches that its leaf holds open. | `BPlusLeafGrain` of the shard that is copied. |
| `copy` | The same at the new shard or tree, with the changes that are known by name only, and the batches that are over. | `BPlusLeafGrain` of the new owner, with its notes of named changes. |
| `log` | What the copy's leaf has logged of the key. | The log partition that `IWalShardGrain` serves. |
| `phase` | How far the copy is. | `TreeSnapshotGrain` for a resize, `TreeShardSplitGrain` for a shard move. |
| `page` | The row that was read and is on its way, with its names. | `CopyBatch`. |
| `opens` | How often the copy's leaf has opened again. | Not applicable: a bound of the model. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Prepare(kind)` | A batch prepares a change, a plain value or a delete. While a copy is made, the source passes it on. | The prepared write in `BPlusLeafGrain.SetAsync`, `BPlusLeafGrain.ApplyCrdtDeltaAsync` or `BPlusLeafGrain.CommitDeleteAsync`, and `ShardRootGrain.ForwardShadowAsync`. | Yes: `BPlusLeafGrainTests.A_copy_takes_the_row_that_the_source_leaves_when_a_batch_ends_on_a_passed_on_row`. |
| `Direct(kind)` | A change, write or delete without a batch. The source applies what is decided first, and passes the whole row on. | `BPlusLeafGrain.ApplyDecidedChangesBeforeAsync` and `ShardRootGrain.MirrorAppliedRowsAsync`. | Yes: `BPlusLeafGrainTests.A_copy_does_not_get_back_what_was_replaced_on_the_source_before_a_later_batchs_change` and `BPlusLeafGrainTests.A_batch_that_the_newest_row_no_longer_names_is_over_in_the_copy`. |
| `Decide(b)` | The batch is decided. No leaf has heard of it yet. | `ITxRegistryGrain.MarkCommittedAsync`. | Yes: `BPlusLeafGrainTests.A_row_that_is_copied_after_a_decided_batch_was_settled_reads_as_in_the_old_shard`. |
| `EndAtSource(b)` | The end reaches the source's leaf. | `BPlusLeafGrain.ApplyTxTerminalAsync` and `BPlusLeafGrain.ApplyTxCommit`. | Yes: `BPlusLeafGrainTests.What_a_batchs_value_or_delete_removes_from_a_newer_row_is_not_in_the_copy`. |
| `EndAtCopy(b)` | The end reaches the copy, and after it the row if the end has left that newer than the prepare. | `ShardRootGrain.AppendTxTerminalAsync` with `ShardRootGrain.MirrorRowsNewerThanTheirBatchAsync`. | Yes: `BPlusLeafGrainTests.A_copy_takes_the_row_that_the_source_leaves_when_a_batch_ends_on_a_passed_on_row`. |
| `Mirror` | The copy begins. From now on the source passes on what comes. | `ShardRootGrain.BeginShadowForwardAsync` and `ShardRootGrain.BeginSplitAsync`. | Yes: `BPlusLeafGrainTests.What_was_deleted_before_a_copy_began_does_not_come_back_with_a_batchs_end`. |
| `Sweep(applied)` | The batches that were prepared before are passed on: a decided one with its end, and the open ones. | `PreparedBucketSweep`. | Yes: `BPlusLeafGrainTests.A_sweep_passes_on_a_batchs_delete_under_a_newer_row_while_a_change_is_open` and `BPlusLeafGrainTests.An_older_change_that_is_passed_on_once_more_stays_removed`. |
| `ReadPage` | The source applies what is decided and reads the row with the names of what is open. | `BPlusLeafGrain.ApplyDecidedBatchesAsync` and `BPlusLeafGrain.OpenChangesToName`. | Yes: `BPlusLeafGrainTests.A_change_that_was_open_at_a_delete_and_is_decided_before_the_sweep_is_in_the_copy`. |
| `SendPage` | The page reaches the copy. A resize leaves a deleted row out. | `CopyBatch.SendAsync` and `BPlusLeafGrain.MergeManyAsync`. | Yes: `BPlusLeafGrainTests.A_copy_says_whether_a_batchs_change_was_there_before_what_it_brings`. |
| `Reopen` | The copy's leaf stops, reads its log and applies the ends in any order. | `BPlusLeafGrain.SelfTerminaliseResolvedPreparesAsync`. | Yes: `BPlusLeafGrainTests.An_opening_of_the_copy_changes_nothing` and `BPlusLeafGrainTests.A_change_that_a_copied_row_names_counts_although_the_leaf_opens_before_it_hears_of_the_end`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `SourceIsRight` | Once every decided batch has ended, the source shows the newest value and every change that nothing has removed, and nothing else. | Yes: `BPlusLeafGrainTests.A_row_that_is_copied_after_a_decided_batch_was_settled_reads_as_in_the_old_shard`. |
| `CopyIsRight` | So does the copy, on the open leaf and after an opening at any moment. | Yes: `BPlusLeafGrainTests.A_row_that_is_copied_after_a_decided_batch_was_settled_reads_as_in_the_old_shard` and `BPlusLeafGrainTests.An_opening_of_the_copy_changes_nothing`. |
| `WaitsForNothing` | The copy waits for no batch by name whose end it has had, or nothing would ever settle the key. | Yes: `BPlusLeafGrainTests.A_batch_that_has_ended_before_a_copied_row_names_it_is_not_waited_for`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **The end and the row after it.** In the model they reach the copy in one step, and that row puts right what a missing name would leave out. So the
  model holds also if the source names nothing. In production the row is a message of its own, and until it comes, or if the source stops before it sends it, the copy has the names alone.
  Production symbols: `ShardRootGrain.MirrorRowsNewerThanTheirBatchAsync`, `BPlusLeafGrain.OpenChangesToName`.
- **Ends without values.** Two own ends do not bring what the batch did: one that is told again because the copy it was sent to has been purged, and one that goes on, after a
  resize has swapped the trees, to the shards that a split of the new tree has moved keys to. The copy then has only the prepares that were passed on and swept. The sweep passes no
  value or delete on that is under a newer row, so such an end can leave the copy without it. v10.6.0 has both ends too. In a replicated tree the end of another cluster's batch
  comes without values as well. None of that is in the model.
  Production symbols: `AtomicWriteGrain.RedeliverTerminalFromPurgedCopyAsync`, `ShardRootGrain.AppendTxTerminalAsync`, `ReplicationApplier.ClassifyInboundTree`.
- **Trees that declare a counter, set or map.** There a change that is confirmed after a batch's value counts on top of it, whichever was prepared
  first. The model goes by the prepares alone.
  Production symbols: `BPlusLeafGrain.IsCrdtTree`, `BPlusLeafGrain.GoesByPrepares`.
- **Aborts.** Every batch of the model is confirmed or stays open.
  Production symbols: `BPlusLeafGrain.ApplyTxAbort`.
- **Callers at the copy.** In production callers write to the new owner once the routing has moved, and a former owner's end can follow. In the model
  all calls go to the source.
  Production symbols: `BPlusLeafGrain.IsNoMoreThanCopy`.
- **One leaf on each side, no snapshot.** No leaf divides, and an opening of the copy reads the whole log.
  [`WalBatchDeletes`](BatchDeletesRefinement.md) has snapshots.
  Production symbols: `LeafSnapshotBlob`, `BPlusLeafGrain.CompleteSplitAsync`.
- **Leaves of v10.6.0.** Such a source names nothing, and such a copy does not read names. The model has of v10.6.0 only a coordinator that lets the source
  apply the decided batches before the sweep.
  Production symbols: `BPlusLeafGrain.MayNameInRows`.
- **A row that can name no more.** A row names a limited number of changes. The model's always names all.
  Production symbols: `BPlusLeafGrain.MaxOpenChangesNamed`.
