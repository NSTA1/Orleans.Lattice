# Refinement note: reads and conditional writes during a leaf division

This note maps [`DivisionReads.tla`](DivisionReads.tla) - what a read, a write and a
conditional write see while a leaf division moves their key - to the Orleans.Lattice
code that plays each role. Like the other refinement notes it is a documented mapping,
not a refinement proof; the gates check its names, detectors and coverage, and none
checks its claims.

The model exists because of issue #6951. A division moves the upper half of a leaf's
rows to a new sibling, and until the parent is linked it still routes those keys to the
donor. A division that a batch write carries does not hold the shard root's serial calls
off, so reads and conditional writes reached a donor that no longer held the row. Reads
reported acknowledged keys as absent, and `GetOrSet` and a create-only `SetIfVersion`
overwrote them. The model specifies the rules that fix it:

- A read looks at the leaf's own rows first, and a tombstone is an answer. A miss goes
  to the leaf the key moved to, and only once the donor's chain pointer names that leaf.
- The leaf that commits a conditional write is the leaf that decides it, so the whole
  call is forwarded once the donor has narrowed.
- The leaf cache passes on a miss for a key it dropped when the division started.

A batch that is settled hands the leaf its value, and no division waits for that. A division can end
while the value waits for its log record. The leaf then has to look again whether it still
declares the key, and sends the value to the key's new leaf (#7041). While the division is still running,
the leaf declares the key although its row may have moved. A late value that is older than that row must not be
stored here, or reads would find it first, so it goes to the new leaf too (#7047). It may do so only once the
leaf's stored row names the new leaf: a leaf that is lost before would come back without the value and without
knowing whom to ask.

The first repair of #7047 did the same while the leaf opened, and lost values. At its birth the new leaf is told which
batches have ended for the keys that move, before any row has come (#4545). It passes such a batch's value over, since the
row will bring it. If the old leaf stopped before it had copied the row, it read the batch from the log again, found no
row, and handed the value to a leaf that did not take it. So an opening leaf stores what it reads. If the log does not say
yet how the batch has ended, it asks the registry. Without an answer it does not open in the middle of a division, nor if it
has noted before that the batch had ended here: it would tell a new leaf so, without the value. To the model that is one step. `OpeningHandsTheBatchsValueOn` is what a leaf does that opens all the same. A newer row may have
moved, and must be read back as well. So no snapshot is taken while rows may be away: it would claim records whose rows it
does not have. That holds until the narrower range is stored, not only narrowed in memory. A snapshot that v10.6.0 takes, or
has taken before an upgrade, in the middle of a division can still hide the newer row until the division ends. And a
division that cannot go on keeps the leaf's part of the log for as long. So a leaf that is asked for a snapshot, or for its
part of the log, has the division go on. It does not read the log beside a division either, unless a delete waits for that:
the record of a moved row would bring the row back here, and it would hide what is written at the new leaf.

A batch that is not settled yet stays out of sight. Production took a key for absent while a batch
held a prepared value of it, so a `GetOrSet` or a create-only `SetIfVersion` beside an open batch
replaced a value that every read still returned. The rule now is that a conditional write decides on
what a read returns. The leaf asks how the batch has ended, and that is a wait. A division or
another write may come in between, so the leaf then looks again whether it is still the one to
decide, and at the row. If the outcome cannot be told, the call fails and writes nothing (#7115).

A division leaves a prepared value on the old leaf. The model showed two faults in that. The new
leaf was told of the batch only for keys that had a row, so a key the batch creates was absent there
between the commit and the arrival of the value: a read showed the batch's other keys without it,
and a conditional write replaced its value for good (#7117). And the old leaf served a committed prepared
value although a newer row had moved to the new leaf (#7119). The model has the rules that close both: a
division marks every prepared key that moves, and the old leaf asks for the newer row.

Issue #6977 found the same gap one level up. While a division of an inner node waits for
its link, a key of the node's upper half reaches the last leaf the node kept. That leaf
may never have divided, so its cache took the miss as final. The third rule therefore
also covers every key past the leaf's range.

It also settles what happens when the donor is lost after it has narrowed in memory and
forwarded a write, but before the narrowed range is persisted. The donor then declares
the moved key again, and it still finds the forwarded write, because the write-ahead log
is shared and replay looks at the key and never at who appended the record.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `phase` | The division as the donor's activation sees it: `"idle"`, `"intent"` or `"narrowed"` | `BPlusLeafGrain.HasInterruptedSplit`, over `LeafNodeState.SplitInFlight`, and the donor's `LeafNodeState.HighKeyExclusive`. |
| `durable` | The division as persisted | The same fields in the donor's stored `LeafNodeState` row. |
| `run` | A turn is running the division | The holder of `BPlusLeafGrain._splitGate` inside `BPlusLeafGrain.CompleteSplitAsync`. |
| `born` | The sibling's birth row exists | The write `BPlusLeafGrain.InitializeSiblingAsync` makes on the sibling. |
| `chained`, `chainDur` | The donor's chain pointer names the sibling, in memory and as persisted | `LeafNodeState.NextSibling`. |
| `linked` | The parent routes the moved key to the sibling | The parent's child list, after `BPlusInternalGrain.AcceptSplitAsync`. |
| `drow`, `srow` | The donor's and the sibling's row for the moved key | Each leaf's own rows. A version in `tombs` is a tombstone row. |
| `log` | The newest record of the moved key in the shared log | The tree's write-ahead log, which every leaf of the shard appends to and replays. |
| `copied` | What the transfer has copied and not yet removed | The batch between `MergeEntriesAsync` on the sibling and `BPlusLeafGrain.RemoveTransferredRows` on the donor. |
| `given` | Whether the key's only record is that of a batch the donor has settled, and whether the sibling was told of that batch at its birth | `SiblingInitialization.TerminalWitnesses`, from `BPlusLeafGrain.CollectTerminalWitnessesForSibling`. |
| `last`, `acked`, `tombs` | The newest version written, the newest acknowledged, and which versions are deletes | The row's timestamp, the completed call, and the tombstone flag. |
| `wst` | One writer | A set or delete between its admission and its reply. `"orphan"` is a forward whose donor was lost. |
| `rst`, `rkey`, `rfloor` | One reader: where it reads next, its key, and what was acknowledged when it started | A `GetAsync`, `ExistsAsync`, `GetManyAsync` or `GetWithVersionAsync` call, or one of the raw reads. |
| `cst`, `cseen`, `cfloor` | One conditional writer: its next step, the version it decided on, and what was acknowledged when it started | A `GetOrSet` call, or a create-only `SetIfVersion` call. |
| `bst`, `bver` | One batch: its next step, and the version the log has given its value | A prepared write, and the terminal in `BPlusLeafGrain.ApplyTxTerminalAsync`, for a key with or without a prepare here. |
| `dheld`, `sheld` | The donor or the sibling holds the prepared value. Both do after a lost donor has declared the key again | An entry in the leaf's `BPlusLeafGrain._pendingTx`. |
| `marked` | The sibling knows that the donor holds a prepared value of the key | The sibling's `BPlusLeafGrain._shadowedSagas`. |
| `dec`, `masked` | How the batch has ended, and whether its commit can no longer be told | The batch's row in `TxRegistryGrain`, and the answer `TxStatus.Indeterminate`. |
| `crashes` | Environment budget | A modelling device only. |
| `absent`, `older`, `blind`, `unborn` | Ghosts that latch a violation | Modelling devices only. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Begin` | The donor persists its intent, which names the sibling | `BPlusLeafGrain.SplitAsync` sets `LeafNodeState.SplitInFlight` and `LeafNodeState.SplitSiblingId` in one persist. | Yes: `BPlusLeafGrainTests.Recovery_reuses_persisted_sibling_id` and `BPlusLeafGrainBoundedSplitTransferTests.An_interruption_mid_transfer_leaves_the_donors_durable_state_whole`. |
| `Resume` | A division a crash interrupted is taken up again from its durable intent, and moves the rows again | `BPlusLeafGrain.RecoverSplitForWriteAsync` and `BPlusLeafGrain.SplitAsync`, both reaching `BPlusLeafGrain.CompleteSplitAsync` for the recorded sibling. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.A_resumed_division_after_an_interruption_loses_and_duplicates_nothing` and `LeafDivisionSiloLossIntegrationTests.A_silo_lost_while_its_shard_root_drives_a_division_loses_no_acknowledged_write`. |
| `Birth` | The sibling's birth row is written, and a repeated birth keeps its rows | `BPlusLeafGrain.CompleteSplitAsync` calls `BPlusLeafGrain.InitializeSiblingAsync`. | Yes: `SplitLeafBirthPublicationIntegrationTests.Split_birth_failure_keeps_the_chain_readable_and_reactivation_resumes_the_intent` and `BPlusLeafGrainSiblingInitTests.InitializeSibling_is_idempotent_on_write_once_slots`. |
| `Chain` | The chain pointer names the sibling, only after its birth | `BPlusLeafGrain.CompleteSplitAsync` sets `LeafNodeState.NextSibling` after the birth call returns. | Yes: `SplitLeafBirthPublicationIntegrationTests.Scan_during_split_before_sibling_birth_returns_all_donor_rows`. |
| `ChainPersisted` | The chain pointer is persisted before any row leaves the donor | The persist in `BPlusLeafGrain.CompleteSplitAsync` that follows, which restores the old pointer if it fails. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.An_interruption_mid_transfer_leaves_the_donors_durable_state_whole`. |
| `Copy` | The transfer, or the sweep after it, copies the row to the sibling, which keeps the newer one | The batch loop and the sweep in `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.Every_row_at_or_above_the_pivot_is_transferred_exactly_once` and `BPlusLeafGrainTests.Recovery_preserves_tombstones_in_right_half`. |
| `Remove` | The donor drops the row it copied, unless a newer one has landed | `BPlusLeafGrain.RemoveTransferredRows` compares timestamps. | Yes: `BPlusLeafGrainSplitTransferRaceTests.Split_carries_a_row_overwritten_during_its_transfer_to_the_sibling`. |
| `MarkPrepared` | Before it narrows, the donor marks the key at the sibling if it holds a prepared value of it, whether the key has a row or not | `BPlusLeafGrain.TransferShadowMarkersToSiblingAsync`, called by `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BatchBesideALeafDivisionIntegrationTests.Key_that_a_batch_creates_is_not_absent_on_the_new_leaf_once_the_batch_committed` and `BPlusLeafGrainTests.Split_transfers_locally_prepared_saga_buckets_for_migrated_keys`. |
| `Narrow` | The donor stops declaring the moved range once it holds no row of it | `BPlusLeafGrain.CompleteSplitAsync` finds the sweep empty and lowers `LeafNodeState.HighKeyExclusive` in one synchronous step. | Yes: `BPlusLeafGrainSplitTransferRaceTests.Split_carries_a_row_overwritten_during_its_transfer_to_the_sibling`. |
| `NarrowPersisted` | The narrowed range is persisted with the marker cleared | The final persist of `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.Split_flushes_source_state_before_returning_SplitResult` and `BPlusLeafGrainTests.Donor_whose_narrow_is_durable_replays_no_row_of_the_moved_range`. |
| `Link` | The parent routes the moved key to the sibling, only once the division is complete | `ShardRootGrain.LinkSplitLockedAsync`, given the result `BPlusLeafGrain.CompleteSplitAsync` returns last. | Yes: `BPlusLeafGrainBoundedSplitTransferTests.The_parent_is_not_told_the_sibling_exists_until_every_row_has_moved`. |
| `WriteArrives` | The donor admits a write for a key it declares, waits for a division in flight, and forwards a write for a key it no longer declares | `BPlusLeafGrain.RecoverSplitForWriteAsync`, then `BPlusLeafGrain.TryResolveSpanForwardTarget`. | Yes: `BPlusLeafGrainTests.Recovery_forwards_write_to_sibling_when_key_at_or_above_split_key`. |
| `WriteLands(del)` | An admitted write is logged, stored and acknowledged. A row whose key has left the donor by then goes to the sibling | The check after the append, in `BPlusLeafGrain.StoreAdmittedEntry`. | Yes: `BPlusLeafGrainTests.SetAsync_relocates_value_when_span_narrows_during_wal_append`, `BPlusLeafGrainTests.DeleteTrackedAsync_relocates_tombstone_when_span_narrows_during_wal_append` and `BPlusLeafGrainTests.SetAsync_keeps_value_local_when_span_still_covers_key_after_wal_append`. |
| `WriteForwarded(del)` | The sibling logs and stores a forwarded write, and the reply returns through the donor | `BPlusLeafGrain.ForwardedStampedOrPlainAsync`. | Yes: `BPlusLeafGrainTests.Recovery_forwards_write_to_sibling_when_key_at_or_above_split_key` and `LeafDivisionSiloLossIntegrationTests.A_write_forwarded_before_the_narrowed_range_is_persisted_survives_the_donors_loss`. |
| `ReadStarts(k)` | The parent routes the read: to the sibling once linked, and until then to the donor or its cache | `ShardRootGrain.TraverseForReadAsync`. | Yes: `LeafSplitPointReadWindowIntegrationTests.Point_reads_while_a_division_is_held_return_every_acknowledged_value`. |
| `ReadAtCache` | The cache answers from the donor's rows, and passes on a miss for a key the division took or one past the donor's range | `LeafCacheGrain.MayBeOnAnotherLeaf`, over the limit each refresh carries. | Yes: `LeafSplitPointReadWindowIntegrationTests.Reads_at_a_dividing_leaf_and_its_cache_find_moved_rows`, `LeafCacheGrainTests.Cache_prunes_entries_above_split_key`, `LeafCacheGrainTests.A_miss_is_passed_on_only_past_a_limit_the_leaf_published` and `InternalNodeLinkReadWindowIntegrationTests.Reads_while_an_internal_division_is_being_linked_return_every_acknowledged_key`. |
| `ReadAtDonor` | The donor answers from its own row, a tombstone included, and passes a miss to the sibling once the chain names it, and a key past its range to the leaf the chain names. A committed prepared value it holds is the answer, unless the row that has moved is newer | `BPlusLeafGrain.TryResolveMovedReadTarget` and `BPlusLeafGrain.GetWithPendingAsync`. | Yes: `BatchBesideALeafDivisionIntegrationTests.Newer_value_that_moved_is_not_hidden_by_an_older_committed_prepare_on_the_old_leaf`, `LeafSplitPointReadWindowIntegrationTests.Reads_at_a_dividing_leaf_and_its_cache_find_moved_rows`, `LeafSplitPointReadWindowIntegrationTests.A_key_deleted_on_a_dividing_leaf_reads_as_absent`, `BPlusLeafGrainTests.Raw_read_miss_while_dividing` and `BPlusLeafGrainTests.Raw_read_miss_before_the_chain_names_the_sibling_never_calls_it`. |
| `ReadAtSibling` | The sibling answers, although no parent may route to it yet, and passes on a key past its range. It refuses a marked key once the batch has committed | The same read, on the sibling, with `BPlusLeafGrain.IsShadowedReadSafeAsync` for a marked key. | Yes: `LeafSplitPointReadWindowIntegrationTests.Reads_at_a_dividing_leaf_and_its_cache_find_moved_rows`. |
| `ReadAtRight` | The leaf to the right answers for the key past the donor's range | The same read, on the leaf that holds the row. | Yes: `InternalNodeLinkReadWindowIntegrationTests.Reads_while_an_internal_division_is_being_linked_return_every_acknowledged_key`. |
| `ConditionalStarts` | The parent routes the conditional write as it routes a read, with no cache in front | `ShardRootGrain.TraverseForGetOrSetAsync` and `ShardRootGrain.TraverseForSetIfVersionAsync`. | Yes: `LeafSplitPointReadWindowIntegrationTests.Conditional_writes_while_a_division_is_held_decide_against_the_moved_value`. |
| `ConditionalAtDonor` | The donor answers from a live row it still holds. Otherwise it waits for the division, then decides or forwards the whole call. `SetIfVersion` always waits first, which the model allows too | `BPlusLeafGrain.GetOrSetCoreAsync` and `BPlusLeafGrain.SetIfVersionCoreAsync`, through `BPlusLeafGrain.DecideConditionalWriteAsync` and `BPlusLeafGrain.ResolveConditionalWriteLeafAsync`. If the donor holds a prepared value, it asks how the batch has ended. | Yes: `LeafSplitPointReadWindowIntegrationTests.A_conditional_write_that_reaches_a_dividing_leaf_decides_on_the_moved_value`. |
| `ConditionalAnswered` | The donor has heard how the batch has ended. It starts over if a division has started or the row has changed meanwhile, and otherwise decides on the row | `BPlusLeafGrain.DecideConditionalWriteAsync`, which looks again after every wait. | Yes: `BatchBesideALeafDivisionIntegrationTests.Conditional_write_is_decided_anew_when_the_key_moves_while_it_waits_for_the_registry` and `ConditionalWriteBesideABatchIntegrationTests.Conditional_write_sees_the_stored_value_beside_a_batch_that_commits_later`. |
| `ConditionalAnsweredAtSibling` | The same at the sibling, for a value it holds or a marked key | `BPlusLeafGrain.DecideConditionalWriteAsync` on the sibling. | Yes: `ConditionalWriteBesideABatchIntegrationTests.Conditional_write_sees_the_stored_value_beside_a_batch_that_aborts_later`. |
| `ConditionalCommits` | The donor stores the value it decided to write | `BPlusLeafGrain.GetOrSetWriteAsync` and `BPlusLeafGrain.SetIfVersionWriteAsync`. | Yes: `LeafSplitPointReadWindowIntegrationTests.A_conditional_write_that_reaches_a_dividing_leaf_decides_on_the_moved_value`. |
| `ConditionalAtSibling` | The sibling decides a forwarded call on its own row, and commits it | The same methods on the sibling, called as conditional writes and never as a plain set. | Yes: `LeafSplitPointReadWindowIntegrationTests.A_conditional_write_that_reaches_a_dividing_leaf_decides_on_the_moved_value`. |
| `Crash(replayed)` | The donor's activation is lost, and comes back with its persisted range, its persisted chain pointer, the newest logged row of every key it declares, and the prepared value of an undecided batch. What it reads of a batch that has ended it stores | Activation replay under `BPlusLeafGrain.ShouldApplyDuringReplay`, or a snapshot from `BPlusLeafGrain.CaptureSnapshotCoreAsync`, without one while `BPlusLeafGrain._rowsMayBeAway`; `BPlusLeafGrain.HandsOnDuringDivision`; `BPlusLeafGrain.MayLoseUnansweredValueAsync`. | Yes: `BPlusLeafGrainTests.A_batchs_value_survives_a_stop_anywhere_in_the_division_of_its_leaf`, `BPlusLeafGrainTests.A_batchs_value_survives_a_registry_that_is_silent_while_the_leaf_opens`, `BPlusLeafGrainTests.Donor_that_lost_its_narrow_replays_the_write_it_forwarded_to_the_sibling`, `BPlusLeafGrainTests.Donor_that_lost_its_narrow_replays_the_delete_it_forwarded_to_the_sibling` and `BPlusLeafGrainTests.Capture_during_a_cold_rebuild_never_claims_coverage_its_rows_lack`. |
| `PrepareLands` | The leaf that declares the key logs the batch's value and holds it aside | `BPlusLeafGrain.CommitSetAsync` for a prepared write, through `BPlusLeafGrain.AddPreparedMutation`. | Yes: `BPlusLeafGrainTests.GetAsync_with_in_flight_pending_uses_pre_saga_visibility`. |
| `BatchCommits` | The commit is recorded, and from then on the value shows at the leaf that holds it | `TxRegistryGrain.MarkCommittedAsync`. | Yes: `BPlusLeafGrainTests.Reads_still_surface_a_lone_committed_prepare_newer_than_the_row`. |
| `BatchAborts` | The abort is recorded | `TxRegistryGrain.MarkAbortedAsync`. | Yes: `ConditionalWriteBesideABatchIntegrationTests.Conditional_write_sees_the_stored_value_beside_a_batch_that_aborts_later`. |
| `DecisionMasked` | The commit is no longer reported | `TxRegistryGrain.GetStatusAsync` answers `TxStatus.Indeterminate`. | Yes: `BPlusLeafGrainTests.A_masked_prepare_whose_terminal_has_not_landed_here_refuses_a_read_by_key_and_stays_out_of_a_scan`. |
| `AbortSettles(reached)` | An abort drops the prepared value, or goes to the leaf that does not hold it | `BPlusLeafGrain.ApplyTxAbort`. | Yes: `BPlusLeafGrainTests.Materialiser_terminal_abort_drops_pending_tx_without_visible_writes`. |
| `SettleArrives` | A batch is settled, and its value goes to the leaf that declares the key. Its own end does that, or the new leaf asks for it after it has refused reads for a while (#7128) | `BPlusLeafGrain.ApplyTxTerminalAsync` and `BPlusLeafGrain.CarryOutCommittedBatchAsync`. | Yes: `BPlusLeafGrainTests.ApplyTxTerminalAsync_backstop_whose_key_moves_during_its_append_goes_to_the_owner` and `BatchBesideALeafDivisionIntegrationTests.Committed_value_comes_to_the_new_leaf_although_the_batchs_end_is_held_back`. |
| `SettleLogs` | The value is logged there | The append in `BPlusLeafGrain.ApplyTxTerminalAsync`. | Yes: `BPlusLeafGrainTests.ApplyTxTerminalAsync_backstop_whose_key_moves_during_its_append_goes_to_the_owner`. |
| `SettleLands` | The leaf looks again whether the key is still here, and stores the value or sets it aside | `BPlusLeafGrain.StoreAdmittedEntry`, through `BPlusLeafGrain.TryResolveStoreTarget`. | Yes: `BPlusLeafGrainTests.ApplyTxTerminalAsync_backstop_whose_key_moves_during_its_append_goes_to_the_owner`, `BPlusLeafGrainTests.Late_older_write_does_not_hide_the_newer_row_that_a_division_has_moved` and `BPlusLeafGrainTests.Late_write_is_still_read_when_its_leaf_is_lost_before_it_has_stored_the_new_leaf_in_its_chain`. |
| `SettleForwarded` | The new leaf stores the value, unless its row is newer | The same call on the new leaf. | Yes: `BPlusLeafGrainTests.ApplyTxTerminalAsync_backstop_whose_key_moves_during_its_append_is_taken_once`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `AcknowledgedKeyNeverAbsent` | A read that starts after a write is acknowledged finds the key, unless a delete at least as new removed it. | Yes: `LeafSplitPointReadWindowIntegrationTests.Reads_at_a_dividing_leaf_and_its_cache_find_moved_rows`. |
| `ReadNotOlderThanAcknowledged` | Such a read returns the acknowledged version or a newer one. | Yes: `LeafSplitPointReadWindowIntegrationTests.A_key_deleted_on_a_dividing_leaf_reads_as_absent` and `LeafDivisionSiloLossIntegrationTests.A_write_forwarded_before_the_narrowed_range_is_persisted_survives_the_donors_loss`. |
| `ConditionalDecidesOnCurrentRow` | `GetOrSet` and a create-only `SetIfVersion` decide on what a read returns. They never replace a value that a read returned before they started, or that was acknowledged by the time they decide, without having seen it. | Yes: `LeafSplitPointReadWindowIntegrationTests.A_conditional_write_that_reaches_a_dividing_leaf_decides_on_the_moved_value` and `ConditionalWriteBesideABatchIntegrationTests.Conditional_write_sees_the_stored_value_beside_a_batch_that_commits_later`. |
| `SiblingNeverReadBeforeBirth` | No read or write reaches the sibling before its birth row exists. | Yes: `BPlusLeafGrainTests.Raw_read_miss_before_the_chain_names_the_sibling_never_calls_it` and `SplitLeafBirthPublicationIntegrationTests.Scan_during_split_before_sibling_birth_returns_all_donor_rows`. |
| `ReadCompletes` | A read completes wherever it is sent, and waits for no division. | Yes: `LeafSplitPointReadWindowIntegrationTests.Reads_at_a_dividing_leaf_and_its_cache_find_moved_rows`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Defect mutations whose fixes have landed

| Mutation | Behaviour it reproduced | Issue | Detectors |
|----------|-------------------------|-------|-----------|
| `MissIsFinal` | The donor's miss is the answer, so a read beside a batch write's division finds acknowledged keys absent. | #6951 | `LeafSplitPointReadWindowIntegrationTests.Reads_at_a_dividing_leaf_and_its_cache_find_moved_rows`, red with the leaf's read forwarding switched off. |
| `CacheMissIsFinal` | The leaf cache answers a key it dropped itself. | #6951 | `LeafSplitPointReadWindowIntegrationTests.Reads_at_a_dividing_leaf_and_its_cache_find_moved_rows`, red with the cache's delegation switched off. |
| `CacheAnswersPastTheRange` | The leaf cache answers a key past its leaf's range, because the leaf itself never divided. | #6977 | `InternalNodeLinkReadWindowIntegrationTests.Reads_while_an_internal_division_is_being_linked_return_every_acknowledged_key`, red before the fix. |
| `ConditionalForwardedAsSet` | The donor decides on its own rows during the division and then forwards an unconditional set, which replaces an acknowledged value. | #6951 | `LeafSplitPointReadWindowIntegrationTests.A_conditional_write_that_reaches_a_dividing_leaf_decides_on_the_moved_value`, red with the whole-call forwarding switched off. |
| `NewKeyNotMarked` | A division marks only the keys that have a row, so the new leaf takes a key that a committed batch creates for absent. | #7117 | `BatchBesideALeafDivisionIntegrationTests.Key_that_a_batch_creates_is_not_absent_on_the_new_leaf_once_the_batch_committed`, red before the fix. |
| `OlderPreparedValueServed` | The old leaf serves a committed prepared value although a newer row has moved. | #7119 | `BatchBesideALeafDivisionIntegrationTests.Newer_value_that_moved_is_not_hidden_by_an_older_committed_prepare_on_the_old_leaf`, red before the fix. |
| `HeldKeyCountsAsAbsent` | A conditional write takes a key for absent while a batch holds a prepared value of it, and replaces the stored value. | #7115 | `ConditionalWriteBesideABatchIntegrationTests.Conditional_write_sees_the_stored_value_beside_a_batch_that_commits_later`, red before the fix. |

## Deliberate abstraction gaps

- **What marks a key at the new leaf.** The model marks the key in one step before the donor narrows,
  and lets a row move before its key is marked. Production marks a row's key before the row moves
  (`BPlusLeafGrain.TransferShadowMarkersToSiblingAsync`), which is stricter. The model has no step
  that removes a mark. A mark stops to count when the new leaf has a row as new as the prepared
  value, or when the batch has aborted. That holds for the plain values the model has. A CRDT value is
  joined with the batch's change, whichever is newer, so a newer row written at the new leaf does not
  let a read of it pass (`BPlusLeafGrain.TryGetMarkersAgainst`, #7117). The model does not check that.
  Production symbols: `BPlusLeafGrain.TransferShadowMarkersToSiblingAsync`, `BPlusLeafGrain.TryGetMarkersAgainst`.
- **Asking for a newer row.** The donor reads its own prepared value and the sibling's row in one
  step. Production needs a call for it. The sibling's row only gets newer meanwhile, so the answer
  can only be newer than the model's. The comparison itself is
  `BPlusLeafGrain.IsPrepareSupersededByRow`, which knows this leaf's rows only.
  Production symbols: `BPlusLeafGrain.IsPrepareSupersededByRow`.
- **An outcome that cannot be told.** If the registry does not report a decision, the leaf asks for
  the one on record (`BPlusLeafGrain.GetDecisionOnRecordAsync`), and that counts: an abort (#7114)
  and a commit (#7131). The model takes a commit that is no longer reported for one that cannot be
  told. Production answers there as it did while the commit was reported, which the model checks.
  Without a record a read by key refuses a prepared value (`BPlusLeafGrain.ThrowIfOutcomeIsUnknown`)
  and a marked one, and so does a conditional write. A scan leaves a prepared key out
  (`AtomicVisibilityGate.ResolveKey`), and so does the read that views and tree copies use. The model ends all of these without an answer, so it does not
  judge that a key left out looks absent. `ShardOwnershipRetention` checks how long a key stays hidden.
  Production symbols: `AtomicVisibilityGate.ResolveKey`, `BPlusLeafGrain.GetDecisionOnRecordAsync`, `BPlusLeafGrain.ThrowIfOutcomeIsUnknown`.
- **A prepared write that waits for its log record.** The model logs and holds the value in one step.
  That is enough: a division starts only after every write admitted before it has been applied
  (`BPlusLeafGrain.DrainMutationsAdmittedBeforeAsync`), and a later one waits for the division.
  Production symbols: `BPlusLeafGrain.DrainMutationsAdmittedBeforeAsync`.
- **Rightward forwarding only.** With one donor and one sibling the model cannot show two
  neighbours that forward to each other and wait. A leaf's reads and conditional writes
  do not interleave, so that would last until the call timeout. Production forwards a
  read or a whole conditional write only to the right
  (`BPlusLeafGrain.TryResolveMovedReadTarget`,
  `BPlusLeafGrain.ResolveConditionalWriteLeafAsync`), which is enough because a division
  moves keys only to the right. Pinned by `BPlusLeafGrainTests.Raw_read_miss_while_dividing`.
  Production symbols: `BPlusLeafGrain.TryResolveMovedReadTarget`, `BPlusLeafGrain.ResolveConditionalWriteLeafAsync`.
- **The shard root's read-back.** After a write the shard root reads the row back to
  mirror it to a resize's destination or to forward it to an adaptive split's target
  (`ShardRootGrain.AppliedRowsAsync`). The model has the leaf's answer and not what the
  shard root does with it. The `ShardOwnership` module and the last gap of the
  `SplitLink` note cover that.
  Production symbols: `ShardRootGrain.AppliedRowsAsync`.
- **What makes the shared log enough.** The model takes one log variable for four facts
  about production. Replay filters by shard and declared range and never by author
  (`BPlusLeafGrain.ShouldApplyDuringReplay`). The declared range and the replay
  checkpoints are in one row (`LeafNodeState`). A snapshot takes its rows and the
  coverage it claims in one turn (`BPlusLeafGrain.CaptureSnapshotCoreAsync`). A
  forwarded append is attributed to the donor as well until the narrow is persisted
  (`WalForwardChain`, `BPlusLeafGrain.NotePersistedNarrow`), so the donor's position in
  the log never passes a forwarded record it might need.
  Production symbols: `BPlusLeafGrain.ShouldApplyDuringReplay`, `LeafNodeState`, `BPlusLeafGrain.CaptureSnapshotCoreAsync`, `WalForwardChain`, `BPlusLeafGrain.NotePersistedNarrow`.
- **A lost donor never acknowledges.** A forward in flight when the donor is lost may
  still land, but the model never acknowledges it. The append epoch does not enforce
  this, because the sibling appends the write under its own epoch. The model relies on
  Orleans failing a call whose target activation is gone.
  No production symbol: the property belongs to the Orleans runtime.
- **How fresh the cache is.** The modelled cache always mirrors the donor and knows of
  a division as soon as it starts. On the donor's silo the real one refreshes when the
  donor's revision changes, and the donor changes it with every batch of rows it gives
  up, before anything can be written to the sibling (`BPlusLeafGrain.BumpLocalRevision`,
  `LeafCacheGrain`). Until then the donor still holds every row the cache answers with.
  This needs the revision to move where a row is stored or removed
  (`BPlusLeafGrain.BumpDeliverySequenceFor`). When it moved before the append, a cache
  refreshed in between stayed older than the model allows (#6975, fixed).
  On another silo a cache may answer from rows as old as the configured cache lifetime
  (`LatticeOptions.CacheTtl`), with or without a division. Pinned by
  `LeafCacheGrainTests.A_division_on_the_primary_forces_the_cache_to_refresh_even_under_a_long_CacheTtl`.
  Production symbols: `BPlusLeafGrain.BumpLocalRevision`, `LeafCacheGrain`, `BPlusLeafGrain.BumpDeliverySequenceFor`, `LatticeOptions.CacheTtl`.
- **The inner node's division itself.** The model lets a read of a key past the donor's
  range arrive at any time, which is what the window before the inner node's link allows
  (`BPlusInternalGrain.AcceptSplitAsync`). It has no inner node, no link, and no write or
  conditional write on this route: those do not pass the cache, and the donor forwards
  them by its range as it forwards a read. Only the leaf next to the right is reached; a
  key further along takes more steps of the same kind.
  Production symbols: `BPlusInternalGrain.AcceptSplitAsync`.
- **A conditional write racing another write.** The property counts what a read returned before
  the call started, and what was acknowledged by the time it decides. In the model another
  write to the same key can still land between the decision and the commit, and the model does
  not judge that. Production gives the write its stamp in the turn that decides: no wait
  comes between the last look and `BPlusLeafGrain.SetCoreAsync`. A batch that commits during
  the call is not judged either. A `SetIfVersion` that expects an existing version has no
  action of its own, because it takes the same path to the same leaf.
  Production symbols: `BPlusLeafGrain.SetCoreAsync`.
- **Typed CRDT writes.** A CRDT write is decided by the leaf that commits it, as a
  conditional write is, but it folds a delta into the row it finds rather than testing
  it, and it asks again after its append whether the key has moved
  (`BPlusLeafGrain.HasMovedRight`). `ShardOwnershipCrdt` models how copies of such a
  row are joined.
  Production symbols: `BPlusLeafGrain.HasMovedRight`.
- **Which late values are older than the row that has just moved.** The model has this for a batch's value only.
  It gives every other write the newest version when it lands, so it cannot show the
  same for two plain writes of one key whose log records come back in the other order, or for a
  replicated write or a merge that brings an older stamp. Production has one rule for all of them
  (`BPlusLeafGrain.TryResolveStoreTarget`). A value that an opening or a catch-up reads from the log as a plain record
  is stored without that rule. Pinned by
  `BPlusLeafGrainTests.Late_older_write_does_not_hide_the_newer_row_that_a_division_has_moved`.
  Production symbols: `BPlusLeafGrain.TryResolveStoreTarget`.
- **Reads of more than one key.** Scans, counts and reads under a predicate are not
  modelled. For one key a scan does at a leaf what a read does. The gap on reads, scans and topology
  operations in the `SplitLink` note says how they stay right beside a division. What the model says
  about a marked key holds for a scan or a count only within limits. The new leaf refuses the page while
  a committed value is missing, and so does the old one while it still holds such a value of a key it has
  given away. The caller asks for the page again (`BPlusLeafGrain.SnapshotForRangeReadAsync`). A caller on an older build is not
  refused (`LatticeMissingValueContext`), and gets the page without the value. And one scan
  waits ten seconds in all, as long as a leaf refuses scans for one batch: after that they answer without
  the value (`BPlusLeafGrain.ScansGiveUpOn`). Only the new leaf answers for the key then, and for a caller on an
  older build. If the old one named it too, a scan would leave out the keys between, because it takes rising keys
  only (`BPlusLeafGrain.LeaveOutMovedKeys`, #7117). Reads of one key have no such limit. Pinned by
  `BatchBesideALeafDivisionIntegrationTests.Scan_or_count_of_an_older_caller_is_not_refused_while_a_committed_value_is_on_its_way`,
  `BatchBesideALeafDivisionIntegrationTests.Scans_and_counts_answer_when_the_end_of_a_committed_batch_never_comes`,
  and `BatchBesideALeafDivisionIntegrationTests.Scans_and_counts_leave_out_no_other_key_when_they_give_up_on_one`.
  Production symbols: `LatticeMissingValueContext`, `BPlusLeafGrain.ScansGiveUpOn`, `BPlusLeafGrain.LeaveOutMovedKeys`, `BPlusLeafGrain.SnapshotForRangeReadAsync`.
- **A batch that deletes a key without a row.** Production does not mark such a key at the new leaf, because it is
  absent whether or not the batch commits, unless another batch holds the key as well
  (`BPlusLeafGrain.DeletesOfAbsentKeys`, `BPlusLeafGrain.CollectShadowMarkers`). The model has one batch, and that one writes a value, so it does
  not judge either. Pinned by
  `BatchBesideALeafDivisionIntegrationTests.Key_that_never_existed_is_absent_at_once_when_a_batch_deletes_it` and
  `BatchBesideALeafDivisionIntegrationTests.Key_that_one_batch_creates_and_a_later_one_deletes_is_absent_once_the_later_one_committed`.
  Production symbols: `BPlusLeafGrain.DeletesOfAbsentKeys`, `BPlusLeafGrain.CollectShadowMarkers`.
- **Keys in an unfinished transaction.** The model has one batch, which writes the key as a value
  and not as a delete. A key that several batches have prepared, and a key that is moving to another
  shard, keep the checks they have outside a division. The `AtomicCommit` and `ShardOwnership`
  modules cover them. A new leaf that opens again and reads a prepare from the log is in
  `ShardOwnershipRetention`.
  No production symbol: the other modules' notes map these markers.
- **One division, one sibling, one crash of the donor.** A crash of the sibling, a
  further division of the sibling while the first is unlinked, and row expiry are not
  modelled. [`SecondDivision`](SecondDivisionRefinement.md) has a leaf that divides twice. The sibling recovers its rows from the same log.
  No production symbol: the gap bounds the checked instance; it is not a production
  mechanism.
