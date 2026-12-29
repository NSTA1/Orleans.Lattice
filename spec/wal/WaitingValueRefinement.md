# Refinement note: a value that waits while its key moves, mapped to production

This note maps [`WalWaitingValue.tla`](WalWaitingValue.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A leaf that divides tells its new leaf which changes of atomic batches are over: by a position up to which every prepare is, and by the names of
those above it (`BPlusLeafGrain.SettledBefore`, `BPlusLeafGrain.SettledChangesInRowsFrom`). The new leaf passes their prepares over when it reads
the log. What they had added is in the row it was given, or has been replaced.

A batch that writes or deletes the key and is still open needs some of these. When it ends, it replaces a row with a newer stamp
only if the leaf knows that all in there was prepared before it (`BPlusLeafGrain.GoesAboveRow`). The dividing leaf knows that from its own notes on
the row, and these stay behind. The new leaf has it from the prepares alone. If it passed one over (`PositionPassesNeededChangesOver`,
`NeededChangesAreNamedAsOver`), it took the row for newer, and the confirmed value was lost for good.

So a change that is over is **needed** while the row still has it and has a newer stamp than the waiting batch's prepare
(`BPlusLeafGrain.IsNeeded`). The birth names those apart, beside the open batches and marked as over (`BatchOpenElsewhere.HasEnded`), and
the new leaf takes their prepares in again. That adds nothing, as the row has them. A change that something has replaced is not needed: it
would come back if the waiting batch aborts (`ReplacedChangeIsNeeded`). A change with a stamp no newer than the waiting prepare could be named
either way. The comparison only keeps the list short.

The first leaf of a shard needs no such list, because a key moves away from it with the batches that are open named, and the row's notes
have served until then.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `clock`, `prepared` | The order of the prepares, in the log and by their stamps. | The leaf's clock and the stamp each prepare gets from it. |
| `outcome` | Whether and how each batch has ended. | `ITxRegistryGrain`, which a leaf asks when it has read a prepare and no end. |
| `heldAt` | How new the row was once it had the change. | The stamp in `BPlusLeafGrain.NoteChangeSettled`. |
| `writtenAt` | A plain write that replaced everything. | The stamp of the row it left. |
| `row`, `atBirth` | What the dividing leaf's row holds, now and when the key moved. | The row cache, and the row in `BPlusLeafGrain.MergeEntriesAsync`. |
| `known` | The changes that leaf knows to be over, and how new the row was then. | `BPlusLeafGrain.KeepSettledChange`. |
| `claimed` | The log up to where the snapshot claims that the leaf has opened from. | `LeafSnapshotBlob.SnapshotOffsetsByPartition`. |
| `right` | What the key has to hold. | Not applicable: a ghost of the model. |
| `born`, `waits` | The key has moved, and whether the value's batch was open then. | `LeafNodeState.LowKeyInclusive` of the new leaf, and its name in `LeafNodeState.BatchesOpenAtBirth`. |
| `position` | Up to where every prepare is over but for those named. | `LeafNodeState.SettledAtBirth`. |
| `named` | What is over above that. | `LeafNodeState.SettledChangesAtBirth`. |
| `needed` | What the new leaf takes in all the same: the open batches, and the changes that are over and needed. | `LeafNodeState.BatchesOpenAtBirth`. |
| `forgot` | The new leaf has none of the three. | A row without them. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Prepare(b)` | A batch prepares a change or a value. | `BPlusLeafGrain.SetAsync` within a batch. | Yes: `BPlusLeafGrainTests.A_leaf_that_a_second_division_makes_reads_what_an_open_batch_needs`. |
| `EndChange(c)` | A change is confirmed and added to the row. | `BPlusLeafGrain.ApplyTxTerminalAsync`. | Yes: `BPlusLeafGrainTests.A_leaf_that_a_second_division_makes_reads_what_an_open_batch_needs`. |
| `WritePlain` | A plain write replaces what the row holds. | `BPlusLeafGrain.SetAsync`. | Yes: `BPlusLeafGrainTests.A_replaced_change_does_not_come_back_for_a_batch_that_is_open`. |
| `OpenFromSnapshot(upTo)` | The leaf stores a snapshot and opens from it. It reads no prepare again that the snapshot claims, so it takes what is needed from the names in there. | `BPlusLeafGrain.CaptureSettledChangesInRows` and, once it has opened, `BPlusLeafGrain.KeepHeldChangesStillNeeded`. | Yes: `BPlusLeafGrainTests.A_later_plain_value_replaces_a_change_that_ended_first_on_the_new_leaf`. |
| `EndValue(commits)` | The waiting batch commits or aborts, before the key moves or after. | `BPlusLeafGrain.ApplyTxTerminalAsync`. | Yes: `BPlusLeafGrainTests.A_leaf_that_a_second_division_makes_reads_what_an_open_batch_needs`. |
| `Move(upTo)` | The leaf divides, and its birth message says what is over and what is needed. | `BPlusLeafGrain.CompleteSplitAsync` with `BPlusLeafGrain.ChangesStillNeeded`. | Yes: `BPlusLeafGrainTests.A_batch_open_on_one_key_takes_nothing_from_what_the_next_leaf_knows_of_another`. |
| `MoveWithTooMany(upTo)` | The needed changes do not fit into the new leaf's row. The birth names none and gives up the position in the key's log partition. | `BPlusLeafGrain.SettledBefore`, with the keys that have too many. | Yes: `BPlusLeafGrainTests.A_leaf_that_cannot_name_all_that_an_open_batch_needs_says_nothing_of_that_partition`. |
| `OlderSiloWritesRow` | A silo of v10.6.0 writes the new leaf's row and drops the members it does not know. | The state write of v10.6.0. **Environment action.** | Yes: `BPlusLeafGrainTests.A_leaf_that_cannot_name_all_that_an_open_batch_needs_says_nothing_of_that_partition`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `NothingIsLost` | A confirmed value, delete or change that still counts is there after every opening of the new leaf. | Yes: `BPlusLeafGrainTests.A_leaf_that_a_second_division_makes_reads_what_an_open_batch_needs`. |
| `NoOldChangeComesBack` | What was replaced before the key moved does not come back on the new leaf. | Yes: `BPlusLeafGrainTests.A_batch_open_on_one_key_takes_nothing_from_what_the_next_leaf_knows_of_another` and `BPlusLeafGrainTests.A_replaced_change_does_not_come_back_for_a_batch_that_is_open`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **How many names fit.** The model has room for all or for none. Production names up to `BPlusLeafGrain.MaxSettledChangeBytesAtBirth` of
  needed changes, about 350 with short keys and seven with keys of 1 KB. With one more it names none, and the new leaf takes in
  whatever it finds in the partitions of these keys, as on v10.6.0. The names of what is over have the same room again, and of those the newest
  are kept.
  Pinned by `BPlusLeafGrainTests.A_leaf_that_cannot_name_all_that_an_open_batch_needs_says_nothing_of_that_partition`.
  Production symbols: `BPlusLeafGrain.ChangesStillNeeded`, `BPlusLeafGrain.MaxSettledChangeBytesAtBirth`.
- **A leaf that has opened from a snapshot.** It has to know the needed changes too when it divides. So a snapshot names them for as long
  as a batch needs them, up to `BPlusLeafGrain.MaxSettledChangesInSnapshot`, about 60 KB. If there are more, it names none and has one entry
  for the key that says so. The same entry stands in for them if the leaf itself has settled more than it keeps in memory. At its next
  division such a leaf gives the partitions of these keys up, as `MoveWithTooMany` does. The model's snapshot has room for all.
  Pinned by `BPlusLeafGrainTests.A_leaf_that_a_second_division_makes_reads_what_an_open_batch_needs` and
  `BPlusLeafGrainTests.A_snapshot_that_cannot_name_all_that_an_open_batch_needs_says_so`.
  Production symbols: `BPlusLeafGrain.CaptureSettledChangesInRows`, `BPlusLeafGrain.OldestWaiting`, `BPlusLeafGrain.NotAllNamed`, `BPlusLeafGrain.MaxSettledChangesInSnapshot`.
- **A waiting batch that ends between two divisions.** Production treats it as still waiting while the leaf's row names it, because
  the next leaf reads its prepare again too. In the model it has ended and needs nothing.
  Pinned by `BPlusLeafGrainTests.A_leaf_that_a_second_division_makes_reads_what_an_open_batch_needs`.
  Production symbols: `BPlusLeafGrain.OldestWaiting`.
- **Changes beside an open value.** A change that was prepared after the value and is confirmed first stays on top of it. The leaf keeps the list of
  those only in memory, so an opening can lose the value's place among them (#7182). The model's row always knows it.
  Production symbols: `BPlusLeafGrain.StoreAboveWhatCameBefore`.
