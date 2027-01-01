# Refinement note: WalTwoPhaseCommit to production

This note maps the TLA+ specification in [`WalTwoPhaseCommit.tla`](WalTwoPhaseCommit.tla) to Orleans.Lattice as it exists
in code. The Detector column names the production test that goes red if the behaviour a row
abstracts regresses.

## What this module is for

The Azure Table provider writes a batch in two transactions, because the rows and the manifest
are in different partitions. Phase 1 stores the rows. Phase 2 adds the batch to the manifest and
moves `TAIL`. Readers see a batch only through the manifest. After a failure, and when a silo
opens the shard, a resync decides about the batches that have rows and no manifest line.

A small batch is packed: its manifest line carries its rows, so it has no phase 1, and phase 2 stores
and commits it at once. Both forms lie in one log for good.

### A finding about the other models

`WalDurability` ([its note](../wal/Refinement.md)) stores a write, moves `TAIL` and confirms it
in one step. Its results about confirmed writes were proven for a provider that keeps what it
confirms. In its default mode the Azure Table provider did not: it confirmed a batch after its
own phase 1 and the phase 2 of the batch before it. The proof was sound and its assumption was
false, so it could not find the loss, and nothing in the note said that the assumption was made.
Here `ConfirmedIsVisible` states it, and TLC checks it.

These models make the same assumption. None of them changes, and each holds for a provider that
keeps what it confirms:

- `WalDurability`: `FlushAck` stores a write and confirms it in one step.
- `WalMove`: `FlushAck` does the same, on whichever store the log has at that time.
- `WalReopenPastGap`: `Settle` answers an append, and an answered one counts as stored.
- `WalLiveAdvanceCore`: `Land` takes an append for stored, and nothing takes it back.
- `WalBirthPosition`: `Write` puts a record into the log at once.
- `DeferredReplayWork`: the prepares are in the log from the start, and `CommitArrives` adds the commit at once.
- `WalAppendEpoch`, `WalHandOffFence`, `WalRoutingFloor`, `WalBulkSwitch` and `WalLiveAdvanceComposite`: an offset
  that is given out is a record in the log.
- `WalRangeDeleteWindow`: the same, for the records of a range delete.
- `WalPinRetirement`: the same, for the writes that a pin protects.

### The rules

- **A batch is confirmed after its own phase 2.** Before, five paths lost a confirmed batch.
- **A silo that finds the place of its batch taken deletes nothing.** Its batch fails, and the
  resync decides.
- **A resync adds every batch that it finds above `TAIL`, also above a gap.** It used to delete
  what lay above a gap. A gap is an offset that nobody was promised. What is still deleted starts
  at or below the new `TAIL`, and nobody writes or commits there again.
- **A resync looks for rows, in every mode.** One that looks for candidate rows only can miss a
  leftover, and then every new batch fails at that place (`ResyncMissesALeftover`).
- **Nothing of a packed batch is stored before its phase 2.** So nothing vouches for it earlier
  (`PackedBatchConfirmedBeforeItsCommit`), and a failed one leaves nothing for a resync to find. What
  keeps a late one out is that a resync writes `TAIL` again (`PackedStoredLateBelowTail`). An empty log
  has no `TAIL`, and there a late one can appear, above all that readers have passed.
- **The form of a batch is given once, and any silo may choose either.** The model lets each batch
  have either form. That covers a gate that closes while a packed batch waits, which is then stored
  packed or fails, and two silos that see the gate differently.
- **A packed batch is found stored by its rows, not by its length** (`PackedProofByTheLengthAlone`). They
  are at hand in the line.

### What was tried and does not hold

- **To confirm a batch when its rows and those of every lower offset are stored**
  (`ConfirmedWhenLowerRowsAreStored`). It saves the wait for phase 2, but a silo that has been
  replaced notices nothing and confirms a batch that the new owner has not seen. It would have to
  ask the store before every confirmation, which costs the round trip it was meant to save.
- **To mark rows with their writer, and to delete only one's own** (`CollisionClearsItsOwnRows`).
  Between the look at the manifest and the deletion, the other silo adds the batch.
- **To write `TAIL` before the deletion, also on a shard that has none**
  (`ResyncWritesTailBeforeItDeletes`). The other silo resyncs as well and writes at that place
  again, and then the deletion arrives.

### A write whose answer was lost

A phase 2 can be stored although its caller is told that it failed. The caller then writes again,
as a batch of its own. `VisibleStays` says that the first copy is never removed, and
`ConfirmedKept` covers the second. So each attempt is stored at most once, a confirmed one
exactly once, and the resync cannot take a copy that readers have seen. The caller has to allow
for both copies, as it did before.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `start`, `len`, `silo` | A batch: its first offset, its length and its writer | One call of `AzureTableWalStorageProvider.AppendBatchAsync` on one silo's provider instance. |
| `ph` | How far it is | The two phases of that call, and the end of either. |
| `before` | The batch that reached phase 2 before it | The slot that `AzureTableWalStorageProvider.AwaitPreviousPipelinedAsync` waits for. Only the old rule reads it. |
| `packed` | The batches whose manifest line carries their rows | The rows whose key `AzureTableWalStorageProvider.BuildPackedManifestRowKey` builds. `AzureTableWalStorageProvider.PackOrRefuse` gives a batch its form. |
| `fresh`, `known`, `current` | Whether a batch was started under the silo's present view of `TAIL`, whether it has one, and whether `TAIL` is still the same | The generation, the known flag and the ETag of `WalShardCommitFence`. |
| `conf`, `told` | What the callers have heard | The result of the append at `WalShardGrain.FlushAsync`. |
| `rows` | The stored rows, by first offset | The batch partitions (`AzureTableWalStorageProvider.BuildBatchPartitionKey`). |
| `mani`, `tail` | The manifest, and how far the log is committed | The manifest rows and the `TAIL` row. |
| `owns` | The silos that believe they own the shard | The activations of one `WalShardGrain`, two while the shard moves. |
| `passed` | How far readers can have come: `TAIL` as the last resync wrote it | Not a production variable: what the property compares with. |
| `nxt`, `sick` | The next offset, and that the silo has to resync first | The allocator of `WalShardGrain` and its latched failure. |
| `failed` | The batches that the silo knows to have failed | `WalShardFailedBatches`. |
| `doomed` | The rows that a resync is still to delete | The rest of the plan of `AzureTableWalStorageProvider.ReconcileOnceAsync`, and `AzureTableWalStorageProvider.ReclaimFailedBatchesAsync`. |
| `faults` | Faults spent | Not a production variable: the bound of the model. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Start` | A silo gives out offsets and starts a batch under its view of `TAIL` | `WalShardGrain.FlushAsync` into `AzureTableWalStorageProvider.ClaimOverlapFreeAsync`. | Yes: `PhaseTwoWorkerTests.A_commit_claimed_under_an_older_generation_is_refused_without_a_submit`. |
| `StartsTooLow` | A silo without a view finds `TAIL` at or past its next offset | `AzureTableWalStorageProvider.ClaimOverlapFreeAsync` refuses the batch if it overlaps a written one, and also at a free place (`WalShardCommitFence.StartsAtOrBelowFilledTail`). The shard resyncs. | Yes: `AzureTableWalStorageProviderOverlapIntegrationTests.A_second_writer_reissuing_an_acknowledged_batchs_offsets_is_refused_and_changes_no_row` and `AzureTableWalStorageProviderReplacedWriterTests.Replaced_activation_confirms_no_write_in_a_free_place_that_readers_have_passed`. |
| `RowsStored` | Phase 1 is stored, all rows or none | One transaction on the batch's own partition, of at most `AzureTableWalStorageProvider.MaxEntriesPerBatch` rows. | Yes: `AzureTableWalStorageProviderAppendPipelineTests.AppendBatchAsync_places_each_batch_in_its_own_partition`. |
| `RowsCollide` | The place is taken. The batch fails and nothing is deleted | The insert is refused, and the append fails. | Yes: `AzureTableWalTwoWriterCleanupTests.A_replaced_silo_that_collides_with_the_new_owners_rows_does_not_delete_them`. |
| `RowsFail` | Phase 1 fails, for certain or as far as the silo knows | A fault of the transaction. **Environment action.** | Yes: `AzureTableWalStorageProviderAppendPipelineTests.AppendBatchAsync_surfaces_a_phase_one_transaction_failure`. |
| `RowsStoredLate` | Rows that were reported as failed are stored after all | A request that the store finishes after its caller has given up. **Environment action.** | Yes: `AzureTableWalFailedAppendRecoveryTests.Rows_that_land_after_the_resync_cost_one_more_failed_append`. |
| `CommitStored` | Phase 2 is stored | `PhaseTwoWorker.CommitBatchAsync`: the manifest row and `TAIL` in one transaction, conditional on the ETag. The row of a packed batch carries its entries. | Yes: `AzureTableWalStorageProviderAppendPipelineTests.AppendBatchAsync_commits_a_manifest_row_and_moves_TAIL` and `AzureTableWalPackedBatchTests.A_small_batch_is_stored_and_committed_in_one_transaction`. |
| `CommitFails` | Phase 2 fails, and it may be stored nevertheless. The batches that wait fail with it | `PhaseTwoWorker.CommitBatchAsync` on a fault. **Environment action.** | Yes: `PhaseTwoWorkerTests.A_failed_commit_records_its_batches_and_the_pending_ones_for_reclaim` and `AzureTableWalConfirmedAppendTests.A_commit_that_fails_before_the_next_append_passes_it`. |
| `PackedStoredLate` | The phase 2 of a packed batch that its silo has given up is stored in a log that is still empty | A request that the store finishes after its caller has given up. `AzureTableWalStorageProvider.RestampTailAsync` keeps it out of a log that has a `TAIL`. **Environment action.** | Yes: `AzureTableWalPackedBatchTests.A_packed_batch_that_lands_after_the_resync_of_an_empty_log` and `AzureTableWalPackedBatchTests.A_packed_batch_that_commits_after_the_resync_is_refused`. |
| `CommitRefused` | `TAIL` has moved, and the store refuses. The silo looks whether its first try was stored | The ETag condition, then `AzureTableWalStorageProvider.ProvePhaseTwoReplayAsync`. | Yes: `PhaseTwoWorkerTests.A_refused_tail_write_invalidates_the_fence_and_refuses_the_claims_made_under_it` and `AzureTableWalPhaseTwoReplayProofTests.PhaseTwoWorker_settles_a_409_its_replay_proof_accepts`. |
| `CommitOutdated` | A batch of an older view is refused without asking, and alone | The generation check of `WalShardCommitFence.TryGetCondition`. | Yes: `PhaseTwoWorkerTests.A_locally_refused_stale_commit_leaves_the_fence_and_current_commits_intact`. |
| `Confirm` | The caller is told that the batch is stored | The append returns after its own phase 2. | Yes: `AzureTableWalConfirmedAppendTests.A_commit_that_fails_before_the_next_append_passes_it` and `AzureTableWalConfirmedAppendTests.A_batch_of_a_replaced_silo_that_its_successor_has_passed`. |
| `Tell` | The caller is told that it failed, and so are those of the later batches | `WalShardGrain.HandleFlushFailureAsync`. | Yes: `WalShardGrainTests.AppendAsync_multi_batch_failure_faults_failed_and_later_windows_and_pending`. |
| `Resync` | The silo reads what lies above `TAIL`, and writes `TAIL` and the manifest | `AzureTableWalStorageProvider.ReconcileAsync`, once the batches that started after the failed one have ended. The model waits for every batch of the silo; see the gap "Guards that no property needs". | Yes: `AzureTableWalTwoWriterCleanupTests.A_batch_whose_rows_the_new_owner_deleted_is_not_committed_on_a_shard_without_a_tail`. |
| `Deletes` | The rows that it could not add go, whatever they are by now | `AzureTableWalStorageProvider.RollBackOrphanAsync` and `AzureTableWalStorageProvider.ReclaimFailedBatchesAsync`. | Yes: `AzureTableWalTwoWriterCleanupTests.A_slow_delete_of_a_replaced_silo_does_not_take_the_rows_the_new_owner_stored_since` and `AzureTableWalTwoWriterCleanupTests.A_batch_the_old_silo_commits_while_the_new_owner_deletes_it_is_not_confirmed`. |
| `SiloStops` | A silo stops and the shard opens again, with a request that is still stored | A crash. **Environment action.** | Yes: `AzureTableWalConfirmedAppendTests.A_batch_above_an_unfinished_one_when_the_silo_stops`. |
| `SecondSiloOpens` | A second silo opens the shard while the first one runs | An activation on another silo while the old one still answers. **Environment action.** | Yes: `AzureTableWalConfirmedAppendTests.A_batch_of_a_replaced_silo_that_its_successor_has_passed`. |
| `Stutter` | Nothing happens | Not a protocol step. | Not applicable: not a protocol step, so there is no production behaviour to detect. |

## Property mapping

| Spec property | Production meaning | Detector |
|---------------|--------------------|----------|
| `ConfirmedKept` | No clean-up takes the rows of a confirmed append. | Yes: `AzureTableWalTwoWriterCleanupTests.A_replaced_silo_that_collides_with_the_new_owners_rows_does_not_delete_them`, `AzureTableWalTwoWriterCleanupTests.A_batch_whose_rows_the_new_owner_deleted_is_not_committed_on_a_shard_without_a_tail` and `AzureTableWalTwoWriterCleanupTests.A_slow_delete_of_a_replaced_silo_does_not_take_the_rows_the_new_owner_stored_since`. |
| `ConfirmedIsListed` | A silo never takes another silo's manifest row for its own. | Yes: `AzureTableWalTwoWriterCleanupTests.A_replaced_silo_that_collides_with_the_new_owners_rows_does_not_delete_them`. |
| `ConfirmedIsVisible` | An append returns only when its batch can be read. | Yes: `AzureTableWalConfirmedAppendTests.A_commit_that_fails_before_the_next_append_passes_it`, `AzureTableWalConfirmedAppendTests.A_batch_above_one_whose_rows_were_never_stored`, `AzureTableWalConfirmedAppendTests.A_batch_above_an_unfinished_one_when_the_silo_stops`, `AzureTableWalConfirmedAppendTests.A_batch_of_a_replaced_silo_that_its_successor_has_passed` and `AzureTableWalConfirmedAppendTests.A_batch_the_batch_above_it_has_already_passed`. |
| `ConfirmedVisibleAtRest` | After every failure and resync, each confirmed append can be read. | Yes: `AzureTableWalConfirmedAppendTests.A_commit_that_fails_before_the_next_append_passes_it`, `AzureTableWalConfirmedAppendTests.A_batch_above_one_whose_rows_were_never_stored`, `AzureTableWalConfirmedAppendTests.A_batch_above_an_unfinished_one_when_the_silo_stops`, `AzureTableWalConfirmedAppendTests.A_batch_of_a_replaced_silo_that_its_successor_has_passed` and `AzureTableWalConfirmedAppendTests.A_batch_the_batch_above_it_has_already_passed`. |
| `OffsetsOnce` | Two silos never commit the same offset. | Yes: `AzureTableWalStorageProviderOverlapIntegrationTests.A_stale_writers_later_batch_never_lands_over_a_successors_acknowledged_batch`. |
| `TailCoversVisible` | `TAIL` never goes back below a committed batch. | Yes: `PhaseTwoWorkerTests.A_fenced_commit_never_writes_tail_below_the_value_the_fence_observed`. |
| `OneAnswer` | A caller hears one result. | Yes: `WalShardGrainTests.AppendAsync_multi_batch_failure_faults_failed_and_later_windows_and_pending`. |
| `VisibleStays` | A batch that readers may have seen is not removed, also when its caller was told that it failed. | Yes: `AzureTableWalStorageProviderOverlapIntegrationTests.A_failed_commit_that_reconcile_rolls_forward_is_not_reclaimed`. |
| `ResyncFreesTheNextPlace` | A leftover costs one failed append and one resync, and does not stop the shard. | Yes: `AzureTableWalFailedAppendRecoveryTests.The_shard_writes_on_after_storage_failed_for_a_while` and `AzureTableWalFailedAppendRecoveryTests.An_abandoned_append_that_stores_its_rows_later_does_not_block_the_shard`. |
| `NoBatchAppearsBelowReaders` | Once an activation has resynced, no batch becomes visible below what its readers can have passed. | Yes: `AzureTableWalStorageProviderReplacedWriterTests.Replaced_activation_confirms_no_write_in_a_free_place_that_readers_have_passed` and `AzureTableWalStorageProviderReplacedWriterTests.Own_appends_of_one_activation_may_still_finish_out_of_order`. |
| `EveryWriteAnswered` | No caller waits for ever. | Yes: `PhaseTwoWorkerTests.EnqueueAsync_failure_faults_every_commit_in_the_coalesced_group`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------------|
| `TypeOK` | It bounds the model's variables and says nothing about production. |

## Deliberate abstraction gaps

These are modelled abstractly or not at all. **No conclusion about them may be drawn
from this specification.**

- **An old silo that deletes is a limit of a rolling upgrade.** In `OldFirst` and `NewFirst` the
  older silo confirms by the old rule, and nothing that a newer silo has confirmed is lost. The
  variants do not let it delete by the old rules. A silo of version 10.6.0 does, and then it can
  take the rows of a newer silo between that silo's two phases. A separate run with such a silo
  showed this in both orders, in a trace of twelve states. No rule of the newer silo prevents
  it. The risk ends when no silo of the older version runs, and it needs a shard that both
  believe to own. An older silo can also start a batch at a free place below `TAIL` (#7107). The variants do not let
  it, and leave out `NoBatchAppearsBelowReaders`.
  No production symbol: the code that deletes this way is in the older version only.
- **A resync reads and writes in one step.** It reads `TAIL` first and writes it conditionally, so
  it starts again if another silo has written meanwhile. Its deletions are a step of their own. A
  resync that commits in several transactions is one step here: each of them is conditional on the
  `TAIL` that the one before it has written.
  Production symbols: `AzureTableWalStorageProvider.ReconcileAsync`, `AzureTableWalStorageProvider.CommitRollForwardAsync`.
- **A batch that starts inside another one is left out.** The model refuses a place that is taken
  only by its first offset. Production also refuses a batch that overlaps one with another start,
  with a query that the model does not have. A leftover that starts at or below `TAIL` and reaches
  above it blocks nothing: after a resync the next batch is admitted without that query. Pinned by
  `AzureTableWalFailedAppendRecoveryTests.A_leftover_that_starts_below_the_tail_and_reaches_above_it_blocks_nothing`.
  Production symbols: `AzureTableWalStorageProvider.FindOverlappingWrittenBatchAsync`.
- **Only an append reads `TAIL`.** In the model a silo gets its view of `TAIL` when it starts a batch. In production another
  call can have filled the view before, and the append then does not read `TAIL` itself. So the view remembers the `TAIL` it
  was filled with, and the append is compared with that. A repeated append of a batch that is committed at the same
  start is accepted, and the model has none. Pinned by
  `AzureTableWalStorageProviderReplacedWriterTests.Replaced_activation_confirms_no_write_in_a_free_place_that_readers_have_passed`
  and `AzureTableWalStorageProviderReplacedWriterTests.Repeated_append_of_a_committed_batch_below_TAIL_still_succeeds`.
  Production symbols: `AzureTableWalStorageProvider.ClaimOverlapFreeAsync`, `WalShardCommitFence.StartsAtOrBelowFilledTail`.
- **Which form a batch gets is free.** Production packs a batch only if every silo of the cluster can read
  it, no commit is confirmed early (`AzureTableWalStorageOptions.PipelinePhaseTwoCommits`), and it fits one
  column. At a place where a batch is stored already it takes that batch's form. The model packs any batch
  unless a silo of an older build is there. That such a silo is never shown a packed batch is the task of
  the gate, which the module does not have. It looks in each silo for `PackedWalBatchSupportGrain`, which
  holds no state and is never called. A silo that is shutting down is out of the manifest, but still uses
  the log, so it counts until it has stopped. Pinned by
  `PackedWalBatchGateTests.It_closes_while_a_silo_of_an_older_build_is_there` and
  `PackedWalBatchGateTests.It_stays_closed_until_a_silo_of_an_older_build_has_stopped`.
  Production symbols: `PackedWalBatchGate.IsOpen`, `PackedWalBatchSupportGrain`, `AzureTableWalStorageProvider.PackOrRefuse`, `AzureTableWalStorageOptions.PipelinePhaseTwoCommits`.
- **Each activation has its own view of `TAIL`.** Two activations of one log shard on one silo share the provider,
  and with it the view: the commit of one renews it for the other, whose batch then is not refused. In the model a
  second line at one place is impossible after that, as every batch at a place has one name. In production the two
  forms have two names, and a packed batch shows nothing in storage before its commit. So a batch waits for any
  other at its place on the same provider, and a packed one holds its place until its commit is settled, also when its caller has gone.
  Pinned by `AzureTableWalPackedBatchTests.Two_batches_at_one_place_through_one_provider`.
  Production symbols: `WalShardOverlapGuard.Claim`, `WalShardOverlapGuard.Retain`, `AzureTableWalStorageProvider.AppendPackedAsync`.
- **Batches wait alone.** Production commits up to 49 batches in one transaction. Here each has a
  commit of its own, lowest first among those that wait, and a failure takes all that wait.
  Production symbols: `PhaseTwoWorker.CommitBatchAsync`.
- **A log move writes without a shard.** The copy of a move appends to the target store itself, one
  piece after the other, and no shard resyncs there. A gap on the target can then be a record that
  the source has, which the rule "a gap is an offset that nobody was promised" does not allow for.
  Production therefore resyncs the target first, and stops if a record of the source is missing
  there or differs. The rules hold for it after that, by reading: a piece starts only when the one
  before it is stored. Most of the comparison and of the copy runs while the source still takes
  writes, and only the rest with it fenced. The copy then goes only as far as the source has no
  append open below and all below can be read, so a gap it passes stays one. What was compared
  stays so, by reading: a record either log returns is committed, no write replaces it, and a gap
  below a record both hold was settled when that record was copied. The module has no such caller.
  Pinned by `WalMoveTargetLeftoverIntegrationTests.A_leftover_above_a_gap_stops_the_move`,
  `LatticeAdminGrainWalMoveTests.A_record_the_serving_source_has_not_stored_yet_does_not_stop_the_move`,
  `LatticeAdminGrainWalMoveTests.Nothing_is_copied_above_an_append_the_source_still_has_open` and
  `WalShardGrainTests.GetPublishedHeadAsync_returns_the_head_once_all_below_it_is_readable`.
  Production symbols: `LatticeAdminGrain.CopyMoveAheadAsync`, `LatticeAdminGrain.CompareMoveTargetAsync`,
  `WalShardGrain.GetPublishedHeadAsync`.
- **Trims are not modelled.** Nothing here removes a confirmed batch on purpose. The trim sweep
  deletes rows without a manifest line at or below `TAIL`. A slow batch of the same silo can still be committed there.
  What protects it is that a trim goes only as far as every reader has acknowledged. That a batch of a replaced silo
  does not come below the readers is `NoBatchAppearsBelowReaders`.
  Production symbols: `AzureTableWalStorageProvider.SweepEntryRowsAsync`.
- **What a failed write does to its caller is not modelled.** A batch that was reported as failed
  can become visible at the next resync. That was already so for one that followed `TAIL` without
  a gap. The model says only that it then stays. A prepare of a batch that was given up stays
  invisible, pinned by
  `AbandonedPrepareAboveGapIntegrationTests.A_prepare_the_resync_commits_above_a_gap_stays_invisible_when_its_batch_is_given_up`.
  Production symbols: `WalShardGrain.HandleFlushFailureAsync`.
- **A resync sees rows, not candidate rows.** In the mode with candidate rows, production adds a
  batch only if its rows are there. The module has no candidate rows. `ResyncMissesALeftover` shows
  what a missed leftover does. Pinned by
  `AzureTableWalFailedAppendRecoveryTests.A_candidate_row_without_entry_rows_is_deleted_and_commits_nothing`. Nor does it have a committed batch above `TAIL`, which an old version
  could leave: production keeps it and deletes an uncommitted one that overlaps it.
  Production symbols: `AzureTableWalStorageProvider.PlanReconciliation`.
- **Guards that no property needs.** Each of these was taken out alone, and every property held in all three
  configurations. So no mutation removes them, and this module does not show what they are for.
  - A resync waits until nothing of its silo is under way. Production waits only for the batches that started after
    the failed one, and gives out no offset of an earlier one that is still under way (#6342). The run without the
    wait covers that: such a batch belongs to an older view, and its own commit is refused.
  - A silo that has to resync takes no new batch. With new batches it could put the resync off, since that waits for
    them. No property says that a resync comes.
  - It takes none either while it still deletes leftovers. A batch that starts at such a place fails, and nothing
    else happens.
  - A failure is told to the callers of the later batches too. Without that each of them hears the outcome of its own
    batch, which is also true.
  - After a refused commit, a batch of another length does not count as the silo's own. In the model the manifest
    names at that place only the batch whose rows are there, so the length never decides.
  Production symbols: `WalShardGrain.HandleFlushFailureAsync`, `WalShardGrain.InFlightPredecessorEndLocked`, `AzureTableWalStorageProvider.ProvePhaseTwoReplayAsync`.
- **Small bounds.** Three batches of one or two offsets, two silos and two faults. A third silo,
  or a third fault in one history, is outside the model.
  No production symbol: a bound of the model.
