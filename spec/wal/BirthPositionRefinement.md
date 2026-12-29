# Refinement note: when a leaf may open and where it reads from, mapped to production

This note maps [`WalBirthPosition.tla`](WalBirthPosition.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A leaf's log can be trimmed past what the leaf holds. The leaf then opened with rows missing and
said nothing (#7009), or it refused for good although nothing was missing (#7003, #7008). The
model has the rule that ends both: the leaf knows the position b it was born at and the mark,
where the log ended when the first leaf of its shard was born; it asks before, during and after
its reading whether records it needs are gone; and an operator's rebuild accepts what is gone.

A leaf that holds nothing in a partition does not hold the log back there before its first snapshot,
also after it has stored a position (#7029). It stores with the position that it held nothing, and
then opens from the oldest record left. Once a snapshot has covered the partition, this counts no longer.

An earlier version of the model compared this rule with the one before #7003. It now states the
promises themselves, for every leaf and whatever a silo of v10.6.0 has done to its pin. Rules
that were tried or shipped before are mutations that fail:

- `ReadsFromTheStart`, `NoQuestionAfterTheLastRead`, `LostClaimIsNotAsked` and `MarkIsIgnored`
  are production before #7003 and #7009.
- `SecondRebuildSkipsAMarkedPosition` is the first fix of #7009. Writing down this model's
  `Rebuild` step showed the fault: the leaf refused again after every further rebuild.
- `SnapshotTrustsTheCheckpoint` is the first fix of a fault that this model found to be incomplete: a leaf that
  holds nothing stored a position from records that were trimmed already, was interrupted, and refused.
- `PositionOfAnEmptyLeafCounts` is production before #7029.
- `StartsAtThePin` and `ComparesWithTheCheckpoint` were tried for #7003.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `head`, `tail` | The next offset of the log partition, and the oldest it still serves. | The WAL shard. |
| `pin` | The leaf's pin: the log may be trimmed up to it. | The materialiser pin that `BPlusLeafGrain.SeedDurableMaterialiserBlockPinAsync` seeds at birth. |
| `late` | A trim that read its pins before the division is under way. | A pass of the WAL garbage collector. |
| `mine`, `waived` | The leaf's acknowledged records, and those an operator has given up. | No counterpart: the promise to the callers. |
| `row` | The stored row: checkpoint, covered flag, b, whether a rebuild has set b, the mark, and whether the leaf held nothing up to the checkpoint. | `LeafNodeState`, with `LeafNodeState.SnapshotCoveredPartitions`, `LeafNodeState.BirthReadPositions`, `LeafNodeState.BirthReadPositionsRebuilt`, `LeafNodeState.LogEndsAtBirth` and `LeafNodeState.HeldNothingAtPosition`. |
| `snap` | The stored snapshot: its claim and its rows. | `LeafSnapshotBlob`. |
| `up`, `cache`, `rp`, `cp` | Whether the leaf is down, reading, open or refuses; its rows; its read position; the checkpoint in its memory. | The replay barrier, the row cache, `BPlusLeafGrain.GetCurrentCheckpointForPartition` and `BPlusLeafGrain.GetPersistedCheckpointForPartition`. |
| `cov` | The highest claim it believes to be stored. | `BPlusLeafGrain.DurableSnapshotCoverageForPartition`. |
| `from`, `cpFrom` | Where this opening started, and the checkpoint it started with. | What `BPlusLeafGrain.NoteReplayStart` records. |
| `spoiled`, `odd`, `rebuiltAt` | What has happened to the leaf. | Ghosts, with no production counterpart. |
| `faults` | Environment faults spent. | A bound of the instance. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write` | An open leaf appends a record and applies it. | The leaf's write path. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `OtherLeafWrites` | Another leaf appends to the same partition. | The same, in another leaf. **Environment action.** | Yes: `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `Trim` | The log is trimmed up to the pin. | The WAL garbage collector. **Environment action.** | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `TrimUnderAnEmptyLeaf` | Before the first snapshot of a leaf the log is trimmed freely up to its first own record, also past the position in its row. | The WAL garbage collector, for a pin that holds nothing. **Environment action.** | Yes: `BPlusLeafGrainTests.Leaf_that_holds_nothing_opens_when_the_log_is_trimmed_while_it_reads` and `BPlusLeafGrainTests.Leaf_that_holds_nothing_in_a_partition_opens_when_the_log_is_trimmed_past_its_position`. |
| `LateTrim(t)` | A trim that never saw the new pin passes it (#7008). Production asks for new pins before each delete, which leaves a small window. It stops at the head it had read. | The same, when it read the pins before the birth. **Environment action.** | Yes: `BPlusLeafGrainTests.Birth_position_the_log_is_trimmed_past_is_ignored_and_never_claimed` and `BPlusLeafGrainTests.Leaf_born_inside_a_trim_step_opens_and_says_so`. |
| `PersistCheckpoint` | The row stores the read position, once the leaf has asked whether anything it read is gone, and with it whether the leaf holds nothing up to there. | `BPlusLeafGrain.FlushPendingCheckpointAsync`, after `BPlusLeafGrain.MayStoreReplayProgressAsync`, with `BPlusLeafGrain.MayHoldNothing` and `BPlusLeafGrain.NoteHeldNothing`. | Yes: `BPlusLeafGrainTests.Leaf_whose_opening_was_interrupted_before_the_trim_was_noticed_still_refuses` and `BPlusLeafGrainTests.Leaf_that_holds_something_below_its_position_still_refuses`. |
| `Save(answered)` | A snapshot is stored, at any position, also half way through an opening. The leaf asks first, and claims nothing for a position below the oldest record if it is the first, or if the leaf holds nothing there. Nor does it when the log gives no answer (`answered`), but it keeps a claim that is stored already. | `BPlusLeafGrain.CaptureSnapshotCoreAsync`, after `BPlusLeafGrain.MayStoreReplayProgressAsync`, with `BPlusLeafGrain.WithdrawUnprovenClaims`. | Yes: `BPlusLeafGrainTests.Leaf_refuses_when_its_log_is_trimmed_past_it_while_it_opens`, `BPlusLeafGrainTests.Leaf_below_the_oldest_record_of_one_partition_still_stores_the_others`, `BPlusLeafGrainTests.Snapshot_claims_no_position_below_the_oldest_record_where_the_leaf_holds_nothing` and `BPlusLeafGrainTests.Leaf_shuts_down_and_stores_its_snapshot_when_the_log_does_not_name_its_oldest_record`. |
| `SaveForAnotherPartition` | A snapshot is stored for the progress of other partitions while this one waits to be read. It claims nothing here. | `BPlusLeafGrain.CaptureSnapshotCoreAsync`. | Yes: `BPlusLeafGrainTests.Second_rebuild_opens_a_leaf_whose_snapshot_claims_nothing_yet`. |
| `FalseSave` | A silo of v10.6.0 takes a failed save for a stored one (#6999). | `BPlusLeafGrain.RecordDurableSnapshotCoverage` after a save that was not stored. **Environment action.** | Yes: `LeafSnapshotStorageGrainTests.Advancing_capture_replaces_the_unapplied_records`. |
| `PublishPin` | The covered flag is stored, and then the pin rises. | `BPlusLeafGrain.PersistKeptSnapshotCoverageMarkerAsync` and `BPlusLeafGrain.ResolveDurablePinForPartition`. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed`. |
| `ReadOn` | An open leaf reads on to the head. | A drive through `BPlusLeafGrain.ReplayPartitionAsync`. | Yes: `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `Stop` | The activation ends. | The end of the activation. **Environment action.** | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `Open` | The leaf loads its snapshot and chooses its start: b if it lies above the snapshot's claim. It refuses if records it needs are gone, and starts at the oldest record if only older ones are. | `BPlusLeafGrain.StartAtBirthPositionAsync` and `BPlusLeafGrain.ThrowIfRecordsAreMissingAsync`, after `BPlusLeafGrain.TryRehydrateFromSnapshotAsync`. | Yes: `BPlusLeafGrainTests.Leaf_with_a_checkpoint_but_no_snapshot_starts_at_its_birth_position`, `BPlusLeafGrainTests.Leaf_refuses_when_a_snapshot_once_covered_what_the_stored_one_does_not_claim`, `BPlusLeafGrainTests.Leaf_refuses_when_its_row_names_a_position_that_no_snapshot_claims` and `BPlusLeafGrainTests.Leaf_that_a_trim_passed_before_its_first_snapshot_opens_again`. |
| `Read` | The replay reads the next record that is left. A trimmed stretch is passed over. | `BPlusLeafGrain.ReplayPartitionAsync`. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `ReadFromMemory` | The replay is given a record that is trimmed already. | A page that `LeafReplayCoordinatorGrain` still has in memory. **Environment action.** | Yes: `BPlusLeafGrainTests.Leaf_that_was_given_trimmed_records_opens_after_an_interrupted_read` and `BPlusLeafGrainTests.Leaf_with_a_position_stores_no_snapshot_that_claims_trimmed_records`. |
| `OpeningEnds` | The replay has reached the head. The leaf asks once more, and opens or refuses. | `BPlusLeafGrain.FinishReplayReadsAsync`. | Yes: `BPlusLeafGrainTests.Leaf_refuses_when_its_log_is_trimmed_past_it_while_it_opens` and `BPlusLeafGrainTests.Rebuilt_leaf_with_a_position_but_no_snapshot_refuses_when_the_log_is_trimmed_while_it_reads`. |
| `LoseSnapshot` | The stored snapshot is lost. | Lost storage. **Environment action.** | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed`. |
| `Rebuild` | An operator rebuilds the leaf. Without a snapshot the covered flag goes, and b becomes the position just below the oldest record, or says that the whole log is needed. With one, b rises the same way if the log no longer reaches down to it. The word that the leaf held nothing goes. | `BPlusLeafGrain.RebuildProjectionFromWalAsync` with `BPlusLeafGrain.RaiseBirthReadPositionsToTailAsync`, `BPlusLeafGrain.ForgetKeptSnapshotCoverage` and `BPlusLeafGrain.AcceptGapAboveSnapshotAsync`. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_that_had_a_snapshot_refuses_once_more_of_its_log_is_trimmed`, `BPlusLeafGrainTests.Leaf_rebuilt_from_an_untrimmed_log_refuses_once_it_is_trimmed`, `BPlusLeafGrainTests.Second_rebuild_opens_a_leaf_whose_snapshot_claims_nothing_yet`, `BPlusLeafGrainTests.Rebuild_leaves_an_unknown_birth_position_unknown` and `BPlusLeafGrainTests.Rebuild_and_a_failed_row_write_leave_no_word_that_the_leaf_held_nothing`. |
| `OlderSiloDropsB` | A silo of an older build rewrites the row and drops b, the mark, and that the leaf held nothing. | A row write by v10.6.0. **Environment action.** | Yes: `BPlusLeafGrainTests.Rebuild_leaves_an_unknown_birth_position_unknown`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `OpenLeafIsWhole` | An open leaf holds every record it has acknowledged, but for what a rebuild has accepted as lost. | Yes: `BPlusLeafGrainTests.Leaf_refuses_when_its_log_is_trimmed_past_it_while_it_opens`, `BPlusLeafGrainTests.Leaf_refuses_when_a_snapshot_once_covered_what_the_stored_one_does_not_claim` and `BPlusLeafGrainTests.First_leaf_of_a_shard_holds_every_row_after_a_trim_up_to_its_birth`. |
| `ClaimIsWhole` | A stored snapshot holds every record it claims. | Yes: `BPlusLeafGrainTests.Leaf_refuses_when_its_log_is_trimmed_past_it_while_it_opens` and `BPlusLeafGrainTests.Leaf_whose_opening_was_interrupted_before_the_trim_was_noticed_still_refuses`. |
| `BirthLeafOpens` | A leaf born by a division opens again, whatever snapshot saves failed or stopped half way. It refuses only when a stored snapshot is gone. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows` and `BPlusLeafGrainTests.Leaf_that_holds_nothing_in_a_partition_opens_when_the_log_is_trimmed_past_its_position`. |
| `OlderRecordsAreNotMissed` | A leaf that knows where the log ended at the birth of its shard's first leaf does not refuse while only older records are gone. | Yes: `BPlusLeafGrainTests.Leaf_born_inside_a_trim_step_opens_and_says_so`, `BPlusLeafGrainTests.Leaf_that_a_trim_passed_before_its_first_snapshot_opens_again` and `BPlusLeafGrainTests.Leaf_born_by_a_division_takes_over_what_its_donor_knows`. |
| `UntouchedLeafOpens` | A leaf that has stored nothing since its birth opens, whatever was trimmed. | Yes: `BPlusLeafGrainTests.Birth_position_the_log_is_trimmed_past_is_ignored_and_never_claimed` and `BPlusLeafGrainTests.New_leaf_on_a_trimmed_log_opens`. |
| `RebuildRepairs` | After an operator's rebuild a leaf opens, unless the log is trimmed again or the snapshot is lost. | Yes: `BPlusLeafGrainTests.Second_rebuild_opens_a_leaf_whose_snapshot_claims_nothing_yet` and `BPlusLeafGrainTests.Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A gap that a silo of v10.6.0 passes over.** Such a silo does not ask. If the log is trimmed
  while it opens a leaf, it can store a snapshot that claims the gap, and no later build can tell.
  In the model such a silo raises the pin for a snapshot it has not stored, but has read whole.
  No production symbol: the gap is a behaviour of an older release.
- **A silo of v10.6.0 after a rebuild.** If such a silo writes the row of a leaf that an operator has
  rebuilt, it drops the position the rebuild has set, and the leaf can pass over a later trim, as
  it always could on that release. The model's older silo writes only rows without such a position.
  No production symbol: the gap is a behaviour of an older release.
- **Asking and storing are one step.** In production they are two, with waits between. During an
  opening only the replay stores, and it waits for its own writes; the pin bank and the live
  advance stand down while a replay or a drive runs. This was checked by reading.
  Production symbols: `BPlusLeafGrain.MayStoreReplayProgressAsync`, `BPlusLeafGrain.BankDurablePinCoreAsync`, `BPlusLeafGrain.TryAdvanceLiveCheckpointAsync`.
- **A first position below the log.** The leaf stores none (`FirstBelowTheLog`). Since the row says when a leaf holds nothing
  (#7029), the model holds without this rule too, so no mutation removes it. Production needs it, because its word is weaker in
  two ways: a row above the position keeps the leaf from giving it, and a silo of v10.6.0 that writes the row drops it and
  keeps the position. In both cases the leaf would refuse for a position that it did not need. Pinned by
  `BPlusLeafGrainTests.First_position_below_the_oldest_record_is_not_stored_where_the_word_would_not_last`.
  Production symbols: `BPlusLeafGrain.NoteBelowOldestRecordAsync`, `BPlusLeafGrain.HoldBackUncoveredHints`.
- **What counts as holding something.** The model asks for records up to the position. Production sees rows and undecided
  batches, not where in the log they stand, so one above the position counts too. Such a leaf can still refuse although
  nothing is missing, unless the mark says that only older records are gone. Rows that a division has handed
  over count until it is complete (#7131): they were the leaf's own, and it may have to hand them over again. Pinned by
  `BPlusLeafGrainTests.Leaf_whose_division_was_interrupted_does_not_say_that_it_held_nothing`.
  Production symbols: `BPlusLeafGrain.NoteHeldNothing`, `BPlusLeafGrain.ComputePartitionsWithLiveData`.
- **A trim takes none of a leaf's own records before its first snapshot.** [`WalEmptyPin`](EmptyPinRefinement.md) checks that. So a
  leaf that says it holds nothing although it has records loses nothing here, and no mutation removes that condition of
  `HoldsNothing`. Production keeps it, because a trim by a silo of v10.6.0 can take such a record (#7051): a leaf that had stored
  a position with the record below it then refuses. One that had not opens without the record, as it always did if it had stored
  no position.
  Production symbols: `BPlusLeafGrain.NoteHeldNothing`.
- **A trim between the question and the write.** It can come after the leaf has asked for the oldest record and before its row or
  snapshot is stored. For a leaf that holds nothing the row then says so. A snapshot of it can claim the position, and
  the leaf still opens as long as its row says that it held nothing.
  Production symbols: `BPlusLeafGrain.NoteBelowOldestRecordAsync`, `BPlusLeafGrain.ThrowIfRecordsAreMissingAsync`.
- **A leaf whose snapshot is gone always refuses.** `SnapshotGone` is more careful than it has to be here. Without it a
  leaf still refuses when the log lacks a record it needs, and opens when the log has them all. So no mutation removes it.
  Production symbols: `BPlusLeafGrain.ThrowIfRecordsAreMissingAsync`.
- **One activation at a time.** The store keeps the snapshot that claims more. In the model a leaf starts from its
  snapshot and only reads on, so it never offers one that claims less, and no mutation removes that rule. In production
  an activation that was replaced can still store its own.
  Production symbols: `LeafSnapshotStorageGrain.MergeMonotone`.
- **A question that fails or gets no answer.** While a leaf opens, production then logs a warning and goes on, so that a
  storage fault does not close a leaf. The model's question is always answered there. Before a snapshot the model has both
  cases (`Save`), but it stores a snapshot only if nothing is missing from what was read. Production cannot know that without
  an answer, be it after a read that was cut off or after one that has read everything. It stores the snapshot all the same,
  and neither that nor the row nor the birth of a new leaf names a position above what the log has confirmed or what is
  stored. That holds until the log has answered, also when a later read begins above it. An answer that comes late confirms only
  what had been read when the log was asked. A record that is missing above it
  makes the next opening refuse. The model has one partition. Production asks all of them side by side, and one without an
  answer keeps back nothing of the others. Pinned by
  `BPlusLeafGrainTests.A_leaf_stores_what_it_has_read_in_the_partitions_that_answer`,
  `BPlusLeafGrainTests.A_leaf_does_not_hide_a_trim_in_a_partition_that_does_not_answer`,
  `BPlusLeafGrainTests.A_leaf_does_not_hide_a_trim_that_the_log_could_not_tell_it_of`,
  `BPlusLeafGrainTests.A_late_answer_of_the_log_does_not_confirm_what_was_read_after_the_question`,
  `BPlusLeafGrainTests.A_leaf_whose_log_fails_in_one_partition_goes_on_without_it` and
  `BPlusLeafGrainTests.A_new_leaf_is_not_told_of_reads_that_the_log_has_not_confirmed`.
  Production symbols: `BPlusLeafGrain.ThrowIfTrimmedDuringReplayAsync`, `BPlusLeafGrain.ConfirmReadsAsync`,
  `BPlusLeafGrain.FinishReplayReadsAsync`, `BPlusLeafGrain.NoteReplayStart`, `BPlusLeafGrain.KnownWholeUpTo`,
  `BPlusLeafGrain.WithdrawUnprovenClaims`, `BPlusLeafGrain.HoldBackUncoveredHints`, `BPlusLeafGrain.ProvenReadPositions`.
- **The mark is true.** The model gives the leaf a mark at or below where the log ended at its own
  birth. Production reads it after the first leaf's pin is stored, and leaves it unknown when the
  birth is repeated or the read fails. A batch's commit on the shard that a new shard was split from can lie
  below the mark. The new shard's leaf does not need that record: its shard logs a commit of its own after the
  leaf is born (`ShardRootGrain.AppendTxTerminalAsync`), and if the batch ends before the new shard takes part, its
  value comes with the row (#7035). Pinned by
  `BatchThatEndsDuringATakeoverIntegrationTests.Value_of_a_batch_that_ends_while_its_prepare_is_taken_over_is_read_on_the_new_shard`.
  Production symbols: `BPlusLeafGrain.NoteLogEndsAtBirthAsync`, `ShardRootGrain.AppendTxTerminalAsync`.
- **A division that stores no b.** The model's division always knows b, and
  [`WalDivisionPosition`](DivisionPositionRefinement.md) checks what it tells the new leaf. Production stores none
  for a division that is resumed, and stores -1 where the donor cannot prove the position
  (`BPlusLeafGrain.ProvenReadPositions`). The model has such a leaf as one with a b of -1. While the donor holds
  undecided work for a moved key (`BPlusLeafGrain.HoldsUndecidedWorkFrom`), it stores none either, but a mark at b (#7091):
  [`WalBatchAtBirth`](BatchAtBirthRefinement.md) has that case. Pinned by
  `BPlusLeafGrainTests.Division_stores_no_birth_position_while_a_moved_key_has_an_undecided_batch`
  and `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`.
  Production symbols: `BPlusLeafGrain.HoldsUndecidedWorkFrom`, `BPlusLeafGrain.ProvenReadPositions`, `BPlusLeafGrain.LogEndsBesideABatch`.
- **A row is the set of its records.** Reading a record never takes another away here. In production a
  newer or equal stamp decides which row stays, and the record of a division that a new leaf reads
  has the stamp of the last change. For a counter that lost amounts (#7080), which this module
  cannot show; [`DivisionTransfer`](../bplustree/DivisionTransferRefinement.md) does.
  Production symbols: `LwwValue.Merge`.
- **One partition, and no deferred work.** A leaf reads several partitions and keeps records it
  cannot apply yet; [`DeferredReplayWork`](DeferredReplayWorkRefinement.md) has both. b is kept
  for each partition on its own.
  No production symbol: the gap bounds the checked instance.
- **A stored position beyond the end of the log.** The model has none: every position comes from
  this log. In production a tree with CRDT values that was
  resized online, or restored by a switch to a copy, can hold one (#7034). The leaf then skips what is written below
  it, and acknowledged writes are lost in a crash. An opening notices and corrects such a position while the log
  is still shorter (#7037, `WalPositionBeyondEnd`).
  Production symbols: `BPlusLeafGrain.ResolveDurablePinForPartition`, `LeafNodeState.ProjectionCheckpointOffsetsByPartition`.
- **The instance is small.** One leaf born at offset -1, 0 or 1, four offsets, and two
  faults; three where a second rebuild is needed.
  No production symbol: the gap bounds the checked instance.
