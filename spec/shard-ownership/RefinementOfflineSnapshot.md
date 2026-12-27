# Refinement note: an offline snapshot beside an atomic batch, mapped to production

This note maps [`OfflineSnapshot.tla`](OfflineSnapshot.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

An offline snapshot locks all shards of its source and copies one after the other. The lock refuses later calls, and the
source counted as standing still. It does not: a batch gets its outcome from the registry, a leaf goes on
dividing, and a leaf that is loaded again settles its batches by itself. v10.6.0 could copy half of a batch
in two ways:

- **A leaf had divided while the batch was open** (#7108, `PreparesAreNotRead`). The prepare stays on the old leaf when its
  row moves. The copy took the old row from the new leaf, beside the batch's other new values.
- **The batch committed between the copies of two shards** (#7111, `EachShardAsksForItself`).

The repair has four rules, and each has reasons that were found one after the other:

- **One answer for all shards.** The snapshot asks once which open batches have committed. It waits until they are decided,
  because a leaf that is loaded again does not know that answer (`AnswerWithoutWaiting`, found in a review).
- **Prepares are read before rows,** and a committed one counts as a row or as a delete.
- **A page does not show deletes,** so the copy asks for them: the leaf before, while that one is dividing (#7104,
  `EarlierLeafIsNotAsked`), and the leaf that owns the key of a prepare found earlier (`OwnerIsNotAsked`).
- **A leaf is read again if it has begun to divide.** It names its new leaf before the rows move and narrows its range
  afterwards, so the range alone tells it too late (`OnlyTheBoundIsCompared`, found in a review).

This model has found two gaps that were left in the repair. Tests then showed both, on v10.6.0 as well, and they are
closed:

- **A prepared write that is still under way** (`LockDoesNotWaitForPrepares`). A shard lets batch writes in, and the lock did not
  wait for them. If one landed after the snapshot had asked, its batch was in no list and was not waited for. A leaf that
  was loaded again after the commit then showed the new value, and the other shard was copied with the old one.
  `ShardRootGrain.MarkDeletedAsync` now waits until no batch write is in flight.
- **A prepare that is outdated for a moment** (`OutdatedPrepareIsForgotten`). The key was deleted after the prepare, and the leaf still
  holds the delete when it is asked for its prepares. The copy forgot the prepare. Then the delete moved to the new leaf,
  and the old one showed the prepared value as live. Nobody asked the new leaf, and the deleted key was in the copy. An
  outdated prepare still brings no value, but the leaves behind are now asked for its key.

A call can also fail while its leaf still works, so that the prepare lands after the snapshot has asked. That is no harm. The
batch commits only when every shard has confirmed its write (`CommitsUnconfirmed`, `HungCallCountsAsConfirmed`), and a locked
shard refuses the repeat (`RepeatPassesTheLock`). It takes one again once it is copied, and then it is too late to
matter. So a batch that the snapshot did not see cannot commit before all its shards are copied.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `delB`, `delL` | Whether the batch deletes the second key, and whether the later write is a delete. | The kind of each write. |
| `dec` | The batch's outcome. | Its row in `TxRegistryGrain`. |
| `must`, `wrote` | Whether it committed before the lock, and whether the second key was written later. | Modelling devices: what the properties compare with. |
| `calls` | The call to each shard that brings them, until it is confirmed or has failed. | The answer that `AtomicWriteGrain` gets. |
| `plain`, `sent` | The prepared writes, from when a shard lets them in. | Calls of `ShardRootGrain.SetManyPreparedAsync` that have not ended, and the leaves' pending mutations. |
| `prow`, `rows` | The rows of the two keys, for the second one on each leaf. | The leaves' row caches. |
| `holds` | The leaves that hold the second key's prepare. | `BPlusLeafGrain._pendingTx`. |
| `phase` | The divisions of the second key's leaf and of its new leaf. | `LeafNodeState.SplitInFlight`, `LeafNodeState.NextSibling` and `LeafNodeState.HighKeyExclusive`. |
| `loads` | How often a leaf was loaded again. | A modelling device only. |
| `locked` | The snapshot has locked the shards. Each one refuses calls until it is copied. | `ShardRootState.IsDeleted` of the source shards. |
| `pc`, `seen`, `ans` | How far the snapshot is, whether it has seen the batch, and its answer. | `TreeSnapshotState.Phase` and `TreeSnapshotState.CommittedBatches`. |
| `todo`, `copyP`, `copyM` | The shard it copies, and what it has copied of the two keys. | `TreeSnapshotState.NextShardIndex` and the destination's rows. |
| `at`, `stage`, `earlier`, `early`, `known`, `found`, `dels`, `ents`, `pg` | Its walk over the leaves of the second shard. | The local variables of `TreeSnapshotGrain.CopyShardAsync`. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `SendPrepares` | Both shards let the batch's prepared writes in. A locked shard refuses them. | `ShardRootGrain.SetManyPreparedAsync`, behind `ShardRootGrain.PrepareForWriteAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_over_two_shards`. |
| `PrepareFirst` | The first prepared write lands, whatever the lock says by then. | `BPlusLeafGrain.CommitSetAsync` for a prepared write. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_nothing_of_a_batch_that_is_not_decided`. |
| `PrepareSecond` | The second one lands on the leaf that declares its key. | `BPlusLeafGrain.CommitSetAsync` for a prepared write. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_nothing_of_a_batch_that_is_not_decided`. |
| `CallTimesOut(s)` | The call to a shard fails while its leaf still works on the write. | The response timeout of `ShardRootGrain.SetManyPreparedAsync`. **Environment action.** | Yes: `ShardRootGrainLifecycleTests.MarkDeleted_fails_with_the_mark_in_place_when_a_batch_write_hangs_and_can_be_repeated`. |
| `RepeatFirst` | The batch repeats its write to the first shard, which confirms it unless it is locked. | `AtomicWriteGrain.ExecutePhaseAsync`, which repeats all writes in one call. | Yes: `AtomicWriteGrainTests.A_batch_retried_after_a_failed_dispatch_reads_its_stamps_back`. |
| `RepeatSecond` | It repeats the write to the second one. | The same call. | Yes: `AtomicWriteGrainTests.A_batch_retried_after_a_failed_dispatch_reads_its_stamps_back`. |
| `Commit` | The registry records the commit once every shard has confirmed. No lock holds that up. | `TxRegistryGrain.MarkCommittedAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_over_two_shards`. |
| `Abort` | The registry records the abort. | `TxRegistryGrain.MarkAbortedAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_nothing_of_a_batch_that_is_not_decided`. |
| `WriteLater` | The second key is written again, or deleted, after its prepare. | `ShardRootGrain.SetAsync` and `ShardRootGrain.DeleteAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.A_key_deleted_after_the_batch_was_prepared_stays_deleted_in_the_copy`. |
| `SettleFirst` | The first shard carries the committed batch out. | `BPlusLeafGrain.ApplyTxTerminalAsync`, through `ShardRootGrain.AppendTxTerminalAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_over_two_shards`. |
| `SettleSecond` | The second one does. The value goes to the leaf that declares the key, and then the prepare goes. | `BPlusLeafGrain.ApplyTxTerminalAsync`, through `ShardRootGrain.AppendTxTerminalAsync`. | Yes: `BPlusLeafGrainTests.ApplyTxTerminalAsync_backstop_whose_key_moves_during_its_append_goes_to_the_owner`. |
| `DropPrepares` | The abort is carried out. | `BPlusLeafGrain.ApplyTxAbort`. | Yes: `BPlusLeafGrainTests.Materialiser_terminal_abort_drops_pending_tx_without_visible_writes`. |
| `NameNext(l)` | A leaf begins to divide and names its new leaf, once the writes let in before have landed. | The first part of `BPlusLeafGrain.CompleteSplitAsync`, behind `BPlusLeafGrain.DrainMutationsAdmittedBeforeAsync`. | Yes: `SplitLeafBirthPublicationIntegrationTests.Scan_during_split_before_sibling_birth_returns_all_donor_rows`. |
| `CopyRow(l)` | The row is copied to the new leaf. The prepare stays. | The transfer in `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.Every_row_at_or_above_the_pivot_is_transferred_exactly_once`. |
| `RemoveRow(l)` | Then it is removed from the old one. | `BPlusLeafGrain.RemoveTransferredRows`. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.Every_row_at_or_above_the_pivot_is_transferred_exactly_once`. |
| `Narrow(l)` | With no row left the leaf narrows its range. | The last part of `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.Split_flushes_source_state_before_returning_SplitResult`. |
| `LoadFirst` | The first key's leaf is loaded again and settles a decided batch by itself. | `BPlusLeafGrain.SelfTerminaliseResolvedPreparesAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_of_a_batch_when_a_leaf_is_loaded_again_meanwhile`. |
| `LoadSecond(l)` | A leaf of the second key does the same. A value whose key has moved goes to the key's leaf. | `BPlusLeafGrain.SelfTerminaliseResolvedPreparesAsync`, with `BPlusLeafGrain.ApplyReplayTxCommitAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_of_a_batch_when_a_leaf_is_loaded_again_meanwhile`. |
| `Lock` | The snapshot locks all shards. | `TreeSnapshotGrain.LockSourceShardsAsync` with `ShardRootGrain.MarkDeletedAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_over_two_shards`. |
| `CollectOpen` | It reads the prepares of all shards, once every call that was let in has come to an end. | `TreeSnapshotGrain.ReadCommittedBatchesAsync`. The wait is in `ShardRootGrain.MarkDeletedAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_whose_prepares_were_on_their_way`, `ShardRootGrainLifecycleTests.MarkDeleted_waits_for_the_batch_writes_let_in_before` and `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_over_two_shards`. |
| `TakeAnswer` | It waits until those batches are decided, and stores which have committed. | `TreeSnapshotGrain.ReadCommittedBatchesAsync`, and `TreeSnapshotState.CommittedBatches`. | Yes: `TreeSnapshotGrainTests.Offline_copy_goes_by_the_decisions_that_the_snapshot_has_stored` and `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_of_a_batch_when_a_leaf_is_loaded_again_meanwhile`. |
| `CopyFirst` | It copies the first shard by that answer. | `TreeSnapshotGrain.CopyShardAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_over_two_shards` and `TreeSnapshotGrainTests.Offline_copy_goes_by_the_decisions_that_the_snapshot_has_stored`. |
| `ReadPrepares` | It reads the prepares of a leaf. One that is outdated does not count, but is remembered. | `BPlusLeafGrain.GetPendingMutationsForSlotsAsync`, called by `TreeSnapshotGrain.CopyShardAsync`. | Yes: `TreeSnapshotGrainTests.Offline_copy_finds_a_later_delete_that_moves_between_the_prepares_and_the_rows`, `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_a_committed_batch_whole_when_a_leaf_divided_meanwhile` and `TreeSnapshotGrainTests.Offline_copy_takes_a_committed_prepare_for_a_row_on_another_leaf`. |
| `ReadPage` | It reads the live rows of the leaf, the next leaf and the range. | `BPlusLeafGrain.GetLiveRawEntriesAndNextSiblingAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_a_committed_batch_whole_when_a_leaf_divided_meanwhile`. |
| `AskEarlierLeaf` | It asks the leaf before for its deletes if that one is dividing into this one. | `TreeSnapshotGrain.NoteDeletedRowsAsync`. | Yes: `TreeSnapshotGrainTests.Copy_leaves_out_a_row_of_the_new_leaf_that_the_dividing_leaf_holds_as_deleted`. |
| `ReadPageAgain` | It reads the leaf again after such a question, or if the leaf has begun to divide. | `BPlusLeafGrain.GetLiveRawEntriesAndNextSiblingAsync`. | Yes: `TreeSnapshotGrainTests.Copy_leaves_the_row_out_when_the_division_ends_while_it_is_read` and `TreeSnapshotGrainTests.Offline_copy_finds_a_later_delete_that_moves_while_its_leaf_is_asked`. |
| `AskOwner` | It asks the leaf that owns the key of an earlier prepare for its deletes, and notices if that leaf names another one by then. | `TreeSnapshotGrain.NoteDeletedRowsAsync`. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.A_key_deleted_after_the_batch_was_prepared_stays_deleted_in_the_copy` and `TreeSnapshotGrainTests.Offline_copy_finds_a_later_delete_that_moves_while_its_leaf_is_asked`. |
| `TakePage` | It takes the rows of the leaf's range that have no newer delete, and goes on. | `TreeSnapshotGrain.KeepRowsInRangeAsync`. | Yes: `TreeSnapshotGrainTests.Copy_keeps_a_row_of_the_new_leaf_that_is_newer_than_the_delete_on_the_dividing_leaf` and `TreeSnapshotGrainTests.Copy_leaves_out_rows_above_a_leafs_range`. |
| `EndCopy` | A committed prepare counts as a row or as a delete. The newest one is stored. | `TreeSnapshotGrain.ApplyCommittedPreparesAsync` and `TreeSnapshotGrain.TakeOlderRowsOfSameKey`. | Yes: `TreeSnapshotGrainTests.Offline_copy_takes_a_committed_prepare_for_a_row_on_another_leaf` and `OfflineSnapshotOfAnOpenBatchIntegrationTests.A_key_deleted_after_the_batch_was_prepared_stays_deleted_in_the_copy`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `WholeBatch` | The copy has a batch on all its keys or on none, whatever its leaves and the batch do meanwhile. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_whose_prepares_were_on_their_way`, `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_a_committed_batch_whole_when_a_leaf_divided_meanwhile`, `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_over_two_shards` and `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_of_a_batch_when_a_leaf_is_loaded_again_meanwhile`. |
| `NewestIsCopied` | What was written or deleted after the prepare is in the copy. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.A_key_deleted_after_the_batch_was_prepared_stays_deleted_when_its_leaf_divides_while_it_is_copied`, `OfflineSnapshotOfAnOpenBatchIntegrationTests.A_key_deleted_after_the_batch_was_prepared_stays_deleted_in_the_copy` and `TreeSnapshotGrainTests.Offline_copy_finds_a_later_delete_that_moves_while_its_leaf_is_asked`. |
| `OnlyTheCommitted` | A batch that has not committed is not in the copy. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_nothing_of_a_batch_that_is_not_decided`. |
| `CommittedIsCopied` | A batch that had committed before the lock is. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_or_nothing_of_a_batch_over_two_shards`. |
| `SnapshotEnds` | A snapshot that has locked its source ends. | Yes: `OfflineSnapshotOfAnOpenBatchIntegrationTests.The_copy_has_all_of_a_batch_when_a_leaf_is_loaded_again_meanwhile`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A batch that stays open for more than five seconds.** Production waits that long (`TreeSnapshotGrain.MaxOpenBatchWait`)
  and then takes the batch for undecided. If it commits while the shards are copied, and one of its leaves is loaded
  again before its shard is copied, the copy has half of it. The documentation says so. The model waits until the batch is
  decided.
  Production symbols: `TreeSnapshotGrain.MaxOpenBatchWait`.
- **An older value beside a newer row that has moved.** A committed value can reach the old leaf after a newer row or delete
  has gone to the new one. Production sends it on to the new leaf (`BPlusLeafGrain.HasLeftDuringDivision`, #7047), which
  keeps the newer one. The model lets no value land there at that moment. In a tree that v10.6.0 has divided twice at
  different keys, the old leaf does not know that the key has moved until a scan, a count or a copy has asked it (#7087).
  Production symbols: `BPlusLeafGrain.HasLeftDuringDivision`.
- **All shards are locked in one step, and asked in one.** In production the calls go to all shards at the same time. A batch that
  one shard lets in and another refuses has failed there, and has to repeat. A prepare cannot be missed because it moves: it
  stays on its leaf. A lock that has waited five seconds for a batch write fails and is repeated, and the snapshot does not
  ask before every lock has succeeded.
  Production symbols: `TreeSnapshotGrain.LockSourceShardsAsync`.
- **A snapshot that is interrupted.** The answer is stored with the snapshot, and a shard's copy starts from the beginning again.
  The model has no restart of the snapshot. A snapshot that an earlier version has locked has no stored answer and asks
  per shard.
  Production symbols: `TreeSnapshotState.CommittedBatches`.
- **Counters, sets and maps.** A committed change of one is joined into a row even if the key was deleted after the prepare. The
  model has plain values only.
  Production symbols: `TreeSnapshotGrain.ApplyCommittedPreparesAsync`.
- **Online copies.** A resize and an online snapshot get later writes sent on, and carry prepares over. The `ShardOwnership` modules
  cover them.
  Production symbols: `TreeSnapshotGrain.SweepPreparedBucketsAsync`.
- **The instance is small.** One batch with two keys, one later write, two divisions one after the other, and one leaf that is loaded
  again. The batch's first key has a leaf that does not divide.
  No production symbol: the gap bounds the checked instance.
