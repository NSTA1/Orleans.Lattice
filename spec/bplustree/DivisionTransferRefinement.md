# Refinement note: a counter that a division hands over

This note maps [`DivisionTransfer.tla`](DivisionTransfer.tla) to Orleans.Lattice as it exists in
code. It is a documented mapping, not a refinement proof: the gates check its names, detectors and
coverage, and none checks its claims.

A division writes every row that moves to the log once more, for the new leaf, with the stamp the
row had. The new leaf starts to read at a position the old leaf could prove (#7003), which can lie
before the last increases of a counter. It then reads such an increase first, as a row with that one
amount, and after it the whole row with the same stamp. `LwwValue.Merge` decides between equal
stamps by the bytes of the value, so the amounts that only the whole row has could be lost (#7080).
A search with failing snapshot saves found it. `LargerBytesWin` is that fault. This module found that
equal stamps are not the only case (`OnlyEqualStampsAreJoined`), and that every increase has to name
the delete under its row, not only the first one after it (`OnlyTheFirstChangeNames`).

No earlier model could show it. In `WalBirthPosition` and `RebuildDivision` a leaf's rows are the set
of the records it has read, so reading a record never takes another away.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `n`, `call` | The calls begun so far: kind, phase, stamp, the delete a change names, and what it read. | The calls the leaf is working on. The delete is `WalRecord.BuildsOnDelete`. |
| `clock` | The clock of the leaf that has the key. | `LeafNodeState.Clock`; the new leaf starts from `SiblingInitialization.DonorClock`. |
| `row` | That leaf's row, named by the increases it shows. | The row cache. |
| `recent` | The newest delete it remembers. | What `BPlusLeafGrain.RememberDelete` keeps. |
| `under`, `below` | The delete under its row, until a change has named it, and after that. | What `BPlusLeafGrain.DeleteUnder` returns, and what `BPlusLeafGrain.NoteDeleteUnder` keeps. |
| `unsure` | Up to this stamp the leaf does not know whether the counter had been deleted. | `LeafSnapshotBlob.DeletesUnknownUpTo`, and the same field of the leaf after a division. |
| `wal` | The log's records in their order. | The WAL shard. |
| `sent`, `named` | The row the division has handed over, and the delete under it. | The record that `BPlusLeafGrain.MergeEntriesAsync` writes on the new leaf, with `WalRecord.JoinedAs` and `WalRecord.BuildsOnDelete`. |
| `divided`, `proven` | How many records the log had then, and how far the old leaf could prove that it had read. | `SiblingInitialization.ReadPositionsAtBirth` lies at or below the second. |
| `late`, `found` | The increase that was being logged when the old leaf opened again, and whether a leaf has read it since. | An append that settles after the opening (#6979). |
| `wrong` | With the row that arrived the new leaf did not show what it should. | A ghost, with no production counterpart. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `BeginChange` | An increase waits for a delete of its key, gets its stamp, and notes the delete it is made on. | `BPlusLeafGrain.ApplyCrdtDeltaCoreAsync`, with `BPlusLeafGrain.DeleteUnder`. | Yes: `BPlusLeafGrainTests.A_change_after_a_range_delete_leaves_out_an_older_one_that_lands_late`. |
| `BeginDelete(kind)` | A delete that finds the counter gets its stamp. | `BPlusLeafGrain.DeleteRangeCoreAsync` and `BPlusLeafGrain.CommitDeleteAsync`. | Yes: `BPlusLeafGrainTests.A_write_beside_a_delete_is_before_it_or_after_it`. |
| `StoreRecord(i)` | The call's record is stored. | The append to the WAL shard. | Yes: `BPlusLeafGrainTests.Two_changes_count_in_either_order_in_the_log`. |
| `LandChange(i)` | The increase is added to what the row holds now, or is deleted if a newer delete has come between. | `BPlusLeafGrain.TakeWhatLandedMeanwhile` and `BPlusLeafGrain.IsDeletedWhileLogged`. | Yes: `BPlusLeafGrainTests.Two_changes_that_are_logged_at_the_same_time_both_count`. |
| `LandDelete(i)` | The delete removes the row. | `BPlusLeafGrain.DeleteRangeCoreAsync` and `BPlusLeafGrain.CommitDeleteAsync`. | Yes: `BPlusLeafGrainTests.A_write_beside_a_delete_is_before_it_or_after_it`. |
| `Reopen(i)` | The old leaf stops while an increase is being logged and opens again without it. | The activation of `BPlusLeafGrain`, with `BPlusLeafGrain.ReplaySettledAboveGapAsync`. | Yes: `BPlusLeafGrainTests.Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read`. |
| `FindLate` | The leaf that has the key reads on and finds it. | `BPlusLeafGrain.TryDriveReadOwedAboveGapAsync`. | Yes: `BPlusLeafGrainTests.Counter_a_division_hands_over_keeps_its_amounts_when_the_new_leaf_reads_the_log`. |
| `Divide` | The leaf waits for the calls it has admitted and hands the row over, with the delete under it. It arrives on a new leaf that can have read some of the log. | `BPlusLeafGrain.CompleteSplitAsync` and `BPlusLeafGrain.HandOverAsync` into `BPlusLeafGrain.MergeEntriesAsync` and `BPlusLeafGrain.StoreHandedOver`. | Yes: `BPlusLeafGrainTests.Counter_a_division_hands_over_keeps_its_amounts_when_the_new_leaf_reads_the_log`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

The openings are no action: in every state the properties compute what the new leaf would show if it
opened now, from every position it can start at.

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `NothingIsLost` | A new leaf that opens again shows every amount the counter had. | Yes: `CounterInDividedLeafIntegrationTests.Counter_keeps_both_writers_amounts`. |
| `NothingComesBack` | It shows nothing that was deleted. | Yes: `BPlusLeafGrainTests.Change_that_a_delete_removed_stays_gone_when_only_later_changes_are_read`. |
| `LateIncreaseCounts` | An increase that was still being logged when the old leaf opened again counts once it is read. | Yes: `BPlusLeafGrainTests.Counter_a_division_hands_over_keeps_its_amounts_when_the_new_leaf_reads_the_log`. |
| `ArrivalIsRight` | With the row that arrives an open new leaf shows what the old one had, and the late increase if it has read it. | Yes: `BPlusLeafGrainTests.Counter_that_comes_whole_is_joined_with_what_the_leaf_read_before`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **The bytes.** The model does not know which of two rows has the larger bytes. That depends on the
  writers' names. The mutation takes the case in which the row that was read first wins.
  Production symbols: `LwwValue.Merge`.
- **What the open leaf shows.** That it is right beside overlapping calls is
  [`WalDeleteOrder`](../wal/DeleteOrderRefinement.md)'s subject. Here it is the measure for an opening.
  No production symbol: the other module's note maps it.
- **One hand-over.** The last sweep of a division can hand over the same key again, after a delete or an
  increase on the old leaf, and so can a division that was cut short. `BPlusLeafGrainTests` covers it
  with `Row_that_changed_while_the_division_ran_ends_as_the_old_leaf_had_it`.
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`.
- **One division.** A new leaf that divides in its turn passes on that a row is a counter, also if it
  never changed it. Pinned by
  `BPlusLeafGrainTests.Counter_that_was_handed_over_is_known_as_one_in_the_next_division`.
  Production symbols: `BPlusLeafGrain.HandOverAsync`.
- **One clock.** What was stamped before a delete is older than it here. A late increase stamped by a
  silo whose clock is ahead can lie above a delete that comes during the division. If the new leaf
  reads it between two hand-overs, a deleted amount can come back. Found by reading, a known limit
  (#7080). No acknowledged increase is lost. By reading, v10.6.0 can lose one in the same order.
  Production symbols: `BPlusLeafGrain.StoreHandedOver`.
- **A plain value over a counter.** Every row here is a counter. In a tree that declares no kind of
  value, an atomic batch can store a plain value over a counter that was increased and deleted. An open
  new leaf that read the old increase would add it to that value. So the leaf remembers that the value
  replaced a counter, also in its snapshot, and the value names its own stamp as the delete when it is
  handed over. A late increase that is older than the value is dropped with that. Found by a test, not by
  the model. Pinned by `BPlusLeafGrainTests.Plain_value_over_a_deleted_counter_names_its_own_stamp`,
  `BPlusLeafGrainTests.Plain_value_over_a_deleted_counter_stays_when_the_old_leaf_opened_again_before_it_divides`
  and `BPlusLeafGrainTests.Plain_value_that_replaced_no_counter_names_nothing`.
  Production symbols: `BPlusLeafGrain.HandOverAsync`, `LeafSnapshotBlob.DeletesUnderRows`.
- **Bytes that are no counter.** A tree can be declared for counters after a plain value was written.
  Such a row is not handed over as a counter, and if the bytes of the row or of the record are none, the
  newer of the two is kept. Pinned by
  `BPlusLeafGrainTests.Plain_value_in_a_tree_declared_later_is_handed_over_and_read`.
  Production symbols: `BPlusLeafGrain.HandOverAsync`, `BPlusLeafGrain.StoreHandedOver`.
- **A delete that finds no row.** `BeginDelete` needs a live row. In production a leaf can take calls before it has all
  its rows. A delete then finds nothing and logs nothing, and the row that comes later is live, a known issue (#7097).
  Production symbols: `BPlusLeafGrain.CommitDeleteAsync`, `BPlusLeafGrain.DeleteRangeCoreAsync`.
- **What the old leaf does not know.** Its limit is handed on, but not written to the record. A new
  leaf that opens without a snapshot does not learn it, and a delete the old leaf did not know can
  then be undone. That needs an old leaf that came from an older build or an older snapshot.
  Production symbols: `BPlusLeafGrain.HandOverAsync`.
- **Older builds.** An increase that an older build logged after a delete names nothing. Until those are
  trimmed, `OnlyTheFirstChangeNames` shows what can happen.
  Production symbols: `WalRecord.BuildsOnDelete`.
- **Batches.** One that commits while the rows are moved can leave a second record of the same key.
  [`DivisionReads`](DivisionReadsRefinement.md) has such a batch, for a plain value.
  Production symbols: `BPlusLeafGrain.RelocateStrandedAsync`.
- **What a shard merge gives back.** Its record is of the same kind. `ShardOwnershipCounter` has it.
  Production symbols: `TreeShardConsolidationGrain.RestoreRowsWrittenAfterARangeDeleteAsync`.
- **The log is not trimmed.** Whether what the leaf needs is still there is
  [`WalBirthPosition`](../wal/BirthPositionRefinement.md)'s subject.
  No production symbol: the other module's note maps it.
- **The instance is small.** One counter, one division and four calls, or five in `FiveCalls`.
  No production symbol: the gap bounds the checked instance.
