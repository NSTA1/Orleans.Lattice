# Refinement note: where the two halves of a divided leaf read on, mapped to production

This note maps [`WalDivisionPosition.tla`](WalDivisionPosition.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A leaf that divides hands its new half the upper rows, and tells it from where to read each partition of the log. It
raises its own position to the same value. A record below that value which the leaf does not hold is skipped by both
halves, and no later opening finds it. There were five ways to such a record. In the first three the leaf had no
position in a partition, and v10.6.0 then named the end of the log (`NoPositionNamesTheEnd`,
`NoPositionNamesTheEndForItself`):

- **A leaf that opens** reads one partition after the other and stores snapshots in between, and a snapshot divides a
  leaf over its byte limit. Ordinary writes were enough (#7042).
- **A new half** is told its positions at its birth and sets them after the rows have moved. It could divide before
  (#7042).
- **A partition that was empty** when the leaf read it, or was born. Another author has logged a record there since
  (#7042).
- **The leaf's own write** is in the log, but its answer was lost (#7075, `FailedWriteIsNotCounted`). The position moved
  over it, because the leaf asked only for records of others.
- **A range delete** that the leaf has read and holds back until it has read everything. Its position is already above
  it (#7042, `DividesOverAHeldDelete`).

One rule covers all five. The leaf names the end of a partition only with a proof that it holds everything there: the
log has no record of another author in its range that it has not read, and none of its own writes failed with an
unknown outcome. Without the proof it names what it has read, or was told at its birth. If it knows neither, it does not
divide yet and reads the partition first. It does not divide either while it holds a range delete back.

[`WalBirthPosition`](BirthPositionRefinement.md) takes the position as true and asks when a leaf may open with it. This
module asks whether it is true.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `head` | The next offset of each log partition. | The WAL shards. |
| `recs` | The records in the log, each with its author and with the key that stays or the one that moves. | The WAL shards; the author is the leaf activation in the record's append stamp. |
| `left` | How many records can still be written. | No counterpart: it bounds the instance. |
| `owner` | The leaf that owns the key that moves. | The leaf whose range covers it. |
| `unread` | The partitions that the opening has still to read. | The progress of `BPlusLeafGrain.ReplayWalSinceCheckpointAsync`. |
| `reads` | How far each leaf has read each partition. | `BPlusLeafGrain.GetCurrentCheckpointForPartition`. |
| `told` | The position each leaf was told at its birth. | `SiblingInitialization.WalHeadsAtBirth`, which the leaf keeps until it opens again. |
| `rows` | The records that each leaf's rows hold. | The row cache. |
| `held` | The range deletes that a leaf has read and not applied yet. | `BPlusLeafGrain.HasUnappliedRangeDelete`. |
| `unsure` | The leaves with a write of their own that failed and may be in the log. | `LeafAppendEpochFence.MayHoldUnappliedAppend`, for one partition of the log. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(p, g)` | An open leaf appends a record and applies it. Its position can follow if nothing lies between. | The leaf's write path. | Yes: `BPlusLeafGrainTests.Every_row_a_division_moves_is_logged_again_above_the_stored_birth_position`. |
| `WriteLosesItsAnswer(p, g)` | A leaf appends a record, and hears only that something went wrong. It does not apply it. | `WalFencedAppendDispatch.AppendPointAsync` and `WalFencedAppendDispatch.AppendBatchAsync`, where they fail without a definite refusal, and `WalCommitLogWriter.NoteUnallocatedBatchRefusal` for the stored parts of a batch that failed elsewhere. | Yes: `LeafDivisionUnreadRecordsIntegrationTests.Write_whose_answer_was_lost_is_on_one_of_the_halves_after_a_division`. |
| `WriteFails(g)` | The same, and the record is not in the log, or gets there later. | The same. | Yes: `LeafDivisionUnreadRecordsIntegrationTests.Write_whose_answer_was_lost_is_on_one_of_the_halves_after_a_division`. |
| `OtherAuthorWrites(p, g)` | A second activation of the leaf, or the range delete of another shard, appends a record. The leaf does not know. | The same, in an activation that has been replaced. **Environment action.** | Yes: `LeafDivisionUnreadRecordsIntegrationTests.Record_of_another_author_in_a_part_the_leaf_never_read_is_on_one_of_the_halves` and `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `ReadOn(l, p)` | A leaf reads the next record of a partition. It can hold a range delete back. | `BPlusLeafGrain.ReplayPartitionAsync`. | Yes: `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record`. |
| `ApplyHeld(l)` | A leaf applies the range deletes it has held back. | The end of `BPlusLeafGrain.ReplayWalSinceCheckpointAsync`. | Yes: `BPlusLeafGrainTests.Leaf_that_holds_a_range_delete_back_divides_only_after_it_has_applied_it`. |
| `PartIsRead(p)` | The opening has read a partition to its end. After the last one the leaf is open. | `BPlusLeafGrain.ReplayWalSinceCheckpointAsync`, and then `BPlusLeafGrain.DividePutOffLeafAsync`. | Yes: `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record`. |
| `SetPosition(l, p)` | A new half sets a position it was told, once its rows are there. | `BPlusLeafGrain.SetCheckpointOffsetHintsAsync`. | Yes: `BPlusLeafGrainTests.Leaf_that_divides_while_it_hears_its_birth_positions_skips_no_record`. |
| `Divide` | A leaf divides if it can name a position in every partition and holds no range delete back. It tells the new half, and raises its own position to that. | `BPlusLeafGrain.SplitAsync` with `BPlusLeafGrain.CapAtOwnReadFrontier`, `BPlusLeafGrain.UpliftSplitHintsFromCut`, `BPlusLeafGrain.LacksReadPosition` and `BPlusLeafGrain.ReadFrontierOrBirthHint`; the leaf's own position at the end of `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `LeafDivisionUnreadRecordsIntegrationTests.Record_of_another_author_in_a_part_that_was_empty_at_the_birth_is_on_one_of_the_halves`, `BPlusLeafGrainTests.Leaf_that_holds_a_range_delete_back_divides_only_after_it_has_applied_it` and `BPlusLeafGrainTests.Leaf_that_divides_while_it_hears_its_birth_positions_skips_no_record`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `NewHalfSkipsNothing` | The leaf that owns a key that has moved holds each of its records, or has still to read it. | Yes: `LeafDivisionUnreadRecordsIntegrationTests.Record_of_another_author_in_a_part_the_leaf_never_read_is_on_one_of_the_halves`, `LeafDivisionUnreadRecordsIntegrationTests.Record_of_another_author_in_a_part_that_was_empty_at_the_birth_is_on_one_of_the_halves`, `LeafDivisionUnreadRecordsIntegrationTests.Write_whose_answer_was_lost_is_on_one_of_the_halves_after_a_division`, `BPlusLeafGrainTests.Leaf_that_holds_a_range_delete_back_divides_only_after_it_has_applied_it` and `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record`. |
| `OldHalfSkipsNothing` | The same for a key that the dividing leaf keeps. | Yes: `LeafDivisionUnreadRecordsIntegrationTests.Record_of_another_author_in_a_part_the_leaf_never_read_is_on_one_of_the_halves`, `LeafDivisionUnreadRecordsIntegrationTests.Record_of_another_author_in_a_part_that_was_empty_at_the_birth_is_on_one_of_the_halves`, `LeafDivisionUnreadRecordsIntegrationTests.Write_whose_answer_was_lost_is_on_one_of_the_halves_after_a_division` and `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record`. |
| `EveryRecordArrives` | Leaves that read on hold every record in the end. | Yes: `LeafDivisionUnreadRecordsIntegrationTests.Record_of_another_author_in_a_part_the_leaf_never_read_is_on_one_of_the_halves` and `LeafDivisionUnreadRecordsIntegrationTests.Write_whose_answer_was_lost_is_on_one_of_the_halves_after_a_division`. |
| `ALeafCanDivideInTheEnd` | Nothing that a leaf has not read, or holds back, keeps it from dividing for good. | Yes: `LeafDivisionUnreadRecordsIntegrationTests.Record_of_another_author_in_a_part_the_leaf_never_read_is_on_one_of_the_halves`, `LeafDivisionUnreadRecordsIntegrationTests.Write_whose_answer_was_lost_is_on_one_of_the_halves_after_a_division` and `BPlusLeafGrainTests.Leaf_that_holds_a_range_delete_back_divides_only_after_it_has_applied_it`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **The model lets a leaf divide while it opens.** The rule alone covers that here, because the model's positions are
  true from the start. Production also puts the division off until the opening has read everything
  (`BPlusLeafGrain.IsReadingToOpen`), since the position in a leaf's row can lie above what its rows hold until then.
  Production symbols: `BPlusLeafGrain.IsReadingToOpen`.
- **The proof can be missing.** Production has it only if every silo runs a build that stamps its appends. Without it no
  partition counts as proven, and a leaf without a position reads the partition once before it divides. The model
  always has the proof where it holds.
  Production symbols: `BPlusLeafGrain.IsCutUsable`.
- **An append that succeeded, and was not applied for another reason.** The model counts a write whose append
  failed. An error in the leaf between a successful append and its effect is not counted, and none is known.
  Production symbols: `BPlusLeafGrain.NoteLiveAppendIssued`.
- **What a new half answers before it has read on.** This module looks at what is skipped for good, not at what a
  read finds in the meantime (#7096).
  Production symbols: `BPlusLeafGrain.DividePutOffLeafAsync`.
- **A leaf that opens again.** The model's first leaf opens once. A new half that opens again forgets what it was told and
  starts at its stored birth position or reads the log from the start.
  [`WalBirthPosition`](BirthPositionRefinement.md) has that.
  Production symbols: `BPlusLeafGrain.StartAtBirthPositionAsync`.
- **Trims and pins.** The log is not trimmed here. A position that is too low costs reading, and holds the log back.
  Production symbols: `BPlusLeafGrain.SeedDurableMaterialiserBlockPinAsync`.
- **What is stored.** Positions are not stored here. In production a false one is, by the leaf's row and by the
  snapshot, which claims the leaf's positions.
  Production symbols: `BPlusLeafGrain.BuildCheckpointCoverage`.
- **The instance is small.** Three leaves, two partitions, two writes on a log that is empty or holds two records in
  each partition, and one key for each half. The keys that the
  second leaf keeps are not looked at.
  No production symbol: the gap bounds the checked instance.
