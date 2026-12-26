# Refinement note: where the two halves of a divided leaf read on, mapped to production

This note maps [`WalDivisionPosition.tla`](WalDivisionPosition.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A leaf that divides hands its new half the upper rows, and tells it from where to read each partition of the log. It
raises its own position to the same value. v10.6.0 named the end of the log for a partition in which the leaf had no
position. Records that it had not read were then skipped by both halves. There were two ways to such a leaf:

- **A leaf that opens** (`DividesWhileItOpens`, `DividesWhileItOpensAndKeepsLess`). It reads one partition after the
  other and stores snapshots in between, and a snapshot divides a leaf over its byte limit. Ordinary writes were
  enough. A leaf now divides only after its opening has read every partition.
- **A new half** (`OnlyItsOwnReadingCounts`). It is told its positions at its birth and sets them after the rows have
  moved, one partition after the other, and can divide after the first. It now counts what it was told.

Both were found by a search with small leaves, and by a test that forces the first (#7042). An earlier version of this
module had one partition and a leaf that is open from the start. It named the first way as a rare limit, which was
wrong. [`WalBirthPosition`](BirthPositionRefinement.md) takes the position as true and asks when a leaf may open with it.
This module asks whether it is true.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `head` | The next offset of each log partition. | The WAL shards. |
| `recs` | The acknowledged records, each of the key that stays or of the one that moves. | No counterpart: the promise to the callers. |
| `owner` | The leaf that owns the key that moves. | The leaf whose range covers it. |
| `unread` | The partitions that the opening has still to read. | The progress of `BPlusLeafGrain.ReplayWalSinceCheckpointAsync`. |
| `reads` | How far each leaf has read each partition. | `BPlusLeafGrain.GetCurrentCheckpointForPartition`. |
| `told` | The position each leaf was told at its birth. | `SiblingInitialization.WalHeadsAtBirth`, which the leaf keeps until it opens again. |
| `rows` | The records that each leaf's rows hold. | The row cache. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(p, g)` | An open leaf appends a record and applies it. Its position follows only if nothing lies between. | The leaf's write path. | Yes: `BPlusLeafGrainTests.Every_row_a_division_moves_is_logged_again_above_the_stored_birth_position`. |
| `OtherAuthorWrites(p, g)` | A second activation of the leaf, or the range delete of another shard, appends a record. The leaf does not know. | The same, in an activation that has been replaced. **Environment action.** | Yes: `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `ReadOn(l, p)` | A leaf reads the next record of a partition. | `BPlusLeafGrain.ReplayPartitionAsync`. | Yes: `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record`. |
| `PartIsRead(p)` | The opening has read a partition to its end. After the last one the leaf is open. | `BPlusLeafGrain.ReplayWalSinceCheckpointAsync`, and then `BPlusLeafGrain.DividePutOffLeafAsync`. | Yes: `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record`. |
| `SetPosition(l, p)` | A new half sets a position it was told, once its rows are there. | `BPlusLeafGrain.SetCheckpointOffsetHintsAsync`. | Yes: `BPlusLeafGrainTests.Leaf_that_divides_while_it_hears_its_birth_positions_skips_no_record`. |
| `Divide` | A leaf divides once its opening has read every partition. It tells the new half what it knows, and raises its own position to that. | `BPlusLeafGrain.SplitAsync` with `BPlusLeafGrain.CapAtOwnReadFrontier` and `BPlusLeafGrain.ReadFrontierOrBirthHint`, behind `BPlusLeafGrain.IsReadingToOpen`; the leaf's own position at the end of `BPlusLeafGrain.CompleteSplitAsync`. | Yes: `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record` and `BPlusLeafGrainTests.Leaf_that_divides_while_it_hears_its_birth_positions_skips_no_record`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `NewHalfSkipsNothing` | The leaf that owns a key that has moved holds each of its records, or has still to read it. | Yes: `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record`, `BPlusLeafGrainTests.Leaf_that_divides_while_it_hears_its_birth_positions_skips_no_record` and `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `OldHalfSkipsNothing` | The same for a key that the dividing leaf keeps. | Yes: `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record`. |
| `EveryRecordArrives` | Leaves that read on hold every record in the end. | Yes: `BPlusLeafGrainTests.Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A leaf that knows no position although it is open.** The partition was empty when the leaf read it, or when it was
  born, and another author has logged a record there since. The leaf then names the end of the log, for its new
  half and for itself, and no leaf reads that record (`LogIsEmptyAtTheOpening`,
  `LogIsEmptyAtTheOpeningOldHalf`). Known and not fixed (#7042): "from the start" is the normal case in a new
  tree and would hold the whole log back (#3094), so it needs a measurement first. A record of its own
  is in the leaf's rows and is not lost.
  Production symbols: `BPlusLeafGrain.CapAtOwnReadFrontier`, `BPlusLeafGrain.ReadFrontierOrBirthHint`.
- **Range deletes that are held back.** While a leaf reads the log it keeps some of them until the end, and its position
  can pass them. An ordinary division does not ask for them (#7042). The model has no such step.
  Production symbols: `BPlusLeafGrain.HasUnappliedRangeDelete`.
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
- **The instance is small.** Three leaves, two partitions of four offsets, and one key for each half. The keys that the
  second leaf keeps are not looked at.
  No production symbol: the gap bounds the checked instance.
