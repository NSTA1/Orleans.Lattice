# Refinement note: a leaf born beside an undecided batch

This note maps [`WalBatchAtBirth.tla`](WalBatchAtBirth.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage, and none checks
its claims.

A leaf divides while an atomic batch on a key that moves is undecided. The new leaf's birth pin lets the log be
trimmed up to its birth, and the batch's prepare can lie below that. So the new leaf stores no position to start
from and reads the log from the start, where it may find the prepare (#7010). If an opening stored a position on
the way and broke off, and the log was then trimmed to the pin, the leaf refused for good although nothing of its
own was gone (#7091, `BirthLeavesNoMark`).

Its row now says that nothing up to its birth is its own. That holds for all but the prepare, so the leaf must be
able to do without it:

- The end of the batch brings the value. A leaf that has the value from the prepare already logs it once more
  before the commit is confirmed (`CommitFromTheLogIsNotLogged`, `CommitItReadCountsAsLogged`).
- Its row names the batch until then (`RowForgetsTheBatchEarly`), so that a read waits for the value. That also holds
  if the append fails (`FailedAppendEndsTheBatch`): the commit is not confirmed, and its end comes again. The mutation also
  drops the rule that a row with a position keeps every name, or that would hide the mistake. A leaf without a position has only this.
- The witness says that the batch has settled the key here. A read passes a witnessed key, and a counter's change that
  is sent again is dropped (`EndIsDroppedWithoutAWitness`). So the witness is stored no sooner than the value is logged
  (`WitnessOfAValueNotLogged`) or in a snapshot that the store has kept (`WitnessOfARefusedSnapshot`).

This holds back nothing on other leaves. It applies to a key that the leaf still waits for the batch on, and only if
its row has named the batch since its birth, or the prepare stands at or below its mark
(`BPlusLeafGrain.KeysOfOldPrepares`). Any other prepare is above the leaf's pin, which keeps it.

Simply starting at the birth position is not enough (`BatchLeafStartsAtItsBirth`). A silo of v10.6.0 confirms
the commit without logging the value, and only the prepare in the log has it then.

## What was settled before the birth

A leaf that reads the log from before its birth also meets the prepares of batches that had ended by then, and not always
their ends. Such a change is in the row the leaf was given, or was replaced before that. It would be added once more
(`BirthDoesNotSayWhatWasSettled`). So the donor says up to where it has read each partition, with the names of the
batches that are open, and the leaf passes every other prepare over up to there (`BPlusLeafGrain.WasSettledBeforeBirth`).

The position counts only with the names that came with it (`NamesOfOpenBatchesAreIgnored`, `PositionWithoutItsNames`). So
both are stored together, in the row and in each snapshot, and the leaf takes both from the one it opens from. If either is
missing, as after a write by a silo of v10.6.0, every prepare is taken in, as on that release.

The row keeps every name for as long as it has the position, also when the batch is over. If the name went first, the next opening
without a snapshot would pass over a change that the leaf had taken in since, although it is confirmed
(`NameLeavesAndThePositionStays`). In the model that alone loses nothing: a value that is logged before it is confirmed keeps all
invariants, so there this rule is a second line of defence, and the mutation leaves the logging out too, as the code once did. The code needs the
rule all the same because of a second batch, which the model does not have. Its value can need the first batch's prepare to tell that a moved row is
older (`BPlusLeafGrainTests.A_new_leaf_reads_a_prepare_from_before_its_birth_again_for_the_batch_that_came_after_it`). A snapshot needs only the names of
the batches that are open when it is taken, as its rows have what the others did (`BPlusLeafGrain.KeepOpenAtBirth`).

The position can stand far below what the donor has settled: an older batch that is still open holds it back, and a
donor that was born a moment ago has not read the log since. So the donor also names the changes it has settled above it
(`BPlusLeafGrain.SettledChangesInRowsFrom`), with the stamp of the row that held each. It forgets a name only once its
stored position has passed the prepare. A batch that is named as open as well counts as open. A batch that writes or deletes
the key and is open needs some of the changes that are over; [`WalWaitingValue`](WaitingValueRefinement.md) has those. The donor does not call a batch open
whose change its row has, although it has read the prepare again and not the end. The new leaf stores the names in its row until its first
snapshot has them. In the model, one flag stands for the position and these names.

The new leaf knows both from its birth on, not only once it opens again (`OpenLeafIsNotToldWhatWasSettled`): an open leaf can
read its log again from before its birth (`LogReadAgainForgetsWhatWasSettled`).

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `head`, `tail` | The next offset of the log partition, and the oldest one it still has. | The readable head that `WalSplitCut` carries, and `ILeafReplayCoordinatorGrain.GetTailOffsetAsync`. |
| `pin` | The leaf's pin. | The entry of the leaf and partition in `WalMaterialiserPinState`. |
| `commit` | Where the shard has logged the batch's commit. | The record that `ShardRootGrain.AppendTxTerminalAsync` writes. |
| `values` | Where the leaf has logged the batch's value. | A backstop record, or the row that `BPlusLeafGrain.LogRowsOfOldPreparesAsync` logs. |
| `told` | The leaf's part of the commit was confirmed. | `BPlusLeafGrain.ApplyTxTerminalAsync` has returned. |
| `row` | The mark, the batch's name, the position, the stored witness, and what was settled before the birth. | `LeafNodeState.LogEndsAtBirth`, `LeafNodeState.BatchesOpenAtBirth`, `LeafNodeState.SettledAtBirth`, `LeafNodeState.SettledChangesAtBirth`, `LeafNodeState.ProjectionCheckpointOffsetsByPartition` and `ILeafTerminalWitnessGrain`. |
| `snap` | The stored snapshot. If it has the value, it has the witness too. | `LeafSnapshotBlob`, with `LeafSnapshotBlob.BatchesOpenElsewhere` for the name, `LeafSnapshotBlob.SettledAtBirth` for the position that goes with it, `LeafSnapshotBlob.SettledChangesInRows` and `LeafSnapshotBlob.SettledChangesOfDeletedKeys` for the changes above that, and `LeafSnapshotBlob.UnstoredWitnesses` for the witness. |
| `up`, `holds`, `rp`, `ended`, `safe` | The activation: whether it is open, what it has in memory, how far it has read, whether the end of the batch reached it, and whether the witness may be stored. | `BPlusLeafGrain` with its row cache and the batches it holds open. |
| `older`, `odd`, `bare`, `blind` | What a silo of v10.6.0 has done. | Not applicable: ghosts of the model. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Trim` | The log is trimmed up to the pin. | `LatticeWalGc.RunOnceAsync`. **Environment action.** | Yes: `BPlusLeafGrainTests.New_leaf_with_an_undecided_batch_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `Commit` | The batch is decided, and the shard logs that. | `ShardRootGrain.AppendTxTerminalAsync`. | Yes: `BPlusLeafGrainTests.New_leaf_that_restarted_holds_a_read_back_until_the_committed_value_has_come`. |
| `Deliver` | The end of the batch reaches the leaf. It logs the value, and confirms. | `BPlusLeafGrain.ApplyTxTerminalAsync`, with `BPlusLeafGrain.NoteValuesOfOldPrepares` and `BPlusLeafGrain.LogRowsOfOldPreparesAsync`. | Yes: `BPlusLeafGrainTests.New_leaf_that_found_the_prepare_in_the_log_keeps_the_committed_value_when_the_prepare_is_trimmed` and `BPlusLeafGrainTests.Counter_changed_by_a_prepare_older_than_the_leaf_is_logged_again_when_the_batch_ends`. |
| `DeliverFails` | The same, but the append fails. | `BPlusLeafGrain.LogRowsOfOldPreparesAsync`. | Yes: `BPlusLeafGrainTests.New_leaf_waits_for_a_committed_value_that_it_has_not_logged`. |
| `DeliverDropped` | The end is sent again to a leaf that has settled the key, and changes nothing. | `BPlusLeafGrain.IsChangeSettledHere`. | Yes: `BPlusLeafGrainTests.Counter_gets_a_change_from_an_old_prepare_once_when_the_end_is_sent_again`. |
| `StoreRow` | The row stores the read position, and forgets the batch once its end was here, unless it says what was settled. | `BPlusLeafGrain.FlushPendingCheckpointAsync`, with `BPlusLeafGrain.FlushTerminalWitnessAsync` before it. | Yes: `BPlusLeafGrainTests.New_leaf_that_restarted_after_the_batch_ended_holds_no_read_back`, `BPlusLeafGrainTests.A_new_leaf_keeps_the_change_of_a_batch_from_before_its_birth_when_it_opens_after_the_end` and `BPlusLeafGrainTests.A_new_leaf_reads_a_prepare_from_before_its_birth_again_for_the_batch_that_came_after_it`. |
| `Save` | A snapshot is stored, with the name of the batch while it is open. The name comes from the row as well: a division marks a key without a row last, and the new leaf may store a snapshot before that. From then on the witness may be stored. | `BPlusLeafGrain.CaptureSnapshotCoreAsync` with `BPlusLeafGrain.CaptureBatchesOpenElsewhere` and `BPlusLeafGrain.LetWitnessesBeStored`. | Yes: `BPlusLeafGrainTests.New_leaf_that_restarted_holds_a_read_back_until_the_committed_value_has_come` and `BPlusLeafGrainTests.A_new_leaf_that_opens_from_a_snapshot_knows_which_batches_are_open`. |
| `PublishPin` | The pin follows the snapshot. | `BPlusLeafGrain.ResolveDurablePinForPartition`. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `ReadOn` | An open leaf reads on. | `BPlusLeafGrain.DriveStarvedCheckpointAsync`. | Yes: `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `ReadAgain` | An open leaf whose stored position is behind reads the log from there once more. | `BPlusLeafGrain.DriveStarvedCheckpointAsync`. | Yes: `BPlusLeafGrainTests.An_open_new_leaf_does_not_add_what_its_donor_had_settled_to_a_value_that_lands_beside_its_reads`. |
| `Stop` | The activation ends at any moment. | The end of the activation. **Environment action.** | Yes: `BPlusLeafGrainTests.New_leaf_that_found_the_prepare_in_the_log_keeps_the_committed_value_when_the_prepare_is_trimmed`. |
| `Open` | The leaf reads its log, from its snapshot or from the start, and refuses only if records of its own are gone. | `BPlusLeafGrain.ThrowIfRecordsAreMissingAsync` and `BPlusLeafGrain.AdoptBatchesOpenAtBirth`. The mark is `BPlusLeafGrain.LogEndsBesideABatch` at the division. | Yes: `BPlusLeafGrainTests.New_leaf_with_an_undecided_batch_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows` and `BPlusLeafGrainTests.Division_stores_no_birth_position_while_a_moved_key_has_an_undecided_batch`. |
| `OpeningStopsHalfWay(to, saves)` | An opening stores a snapshot or its row on the way, and breaks off. | `BPlusLeafGrain.CaptureSnapshotCoreAsync` and `BPlusLeafGrain.FlushPendingCheckpointAsync` during a replay. | Yes: `BPlusLeafGrainTests.New_leaf_with_an_undecided_batch_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `OlderSiloDelivers` | A silo of v10.6.0 takes the value from the prepare it finds in the log, confirms, and stops. | The end of a batch on v10.6.0. **Environment action.** | Yes: `BPlusLeafGrainTests.New_leaf_reads_what_an_older_silo_committed_from_the_prepare_in_the_log`. |
| `OlderSiloWritesRow` | A silo of v10.6.0 rewrites the row, without the mark and the name. | A row write by v10.6.0. **Environment action.** | Yes: `BPlusLeafGrainTests.Rebuild_leaves_an_unknown_birth_position_unknown`. |
| `OlderSiloSaves` | A silo of v10.6.0 opens the leaf and stores a snapshot, without the name and the position. | A snapshot by v10.6.0. **Environment action.** | Yes: `BPlusLeafGrainTests.A_new_leaf_passes_over_what_was_settled_before_its_birth_and_nothing_else`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `BatchLeafOpens` | A leaf born beside an undecided batch opens, whatever its pin lets be trimmed. | Yes: `BPlusLeafGrainTests.New_leaf_with_an_undecided_batch_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `ConfirmedValueStays` | A value whose commit was confirmed is there after every opening. | Yes: `BPlusLeafGrainTests.New_leaf_that_found_the_prepare_in_the_log_keeps_the_committed_value_when_the_prepare_is_trimmed`. |
| `OldValueIsNotShown` | From the commit on, a read gets the new value or waits for it. | Yes: `BPlusLeafGrainTests.New_leaf_that_restarted_holds_a_read_back_until_the_committed_value_has_come`. |
| `OldChangeStaysAway` | The change of a batch that had ended before the leaf was born is not added again. | Yes: `BPlusLeafGrainTests.A_new_leaf_passes_over_what_was_settled_before_its_birth_and_nothing_else`, `BPlusLeafGrainTests.A_leaf_passes_over_only_what_its_birth_says_was_settled` and `BPlusLeafGrainTests.A_new_leaf_does_not_take_in_what_its_donor_had_settled_above_its_position`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A commit that a silo of v10.6.0 confirmed.** That silo does not log the value again. If the log is trimmed past the
  prepare before a snapshot is stored, the value is lost, as it can be on that release alone (`LostByOlderSilo`). The
  leaf then opens. Without the mark it refused, but only if an opening had stored a position.
  No production symbol: the gap is a behaviour of an older release.
- **What a silo of v10.6.0 stores before the end.** If that silo reads prepare and commit while it opens the leaf, it stores the
  witness with its next row, and the prepare can then be trimmed. A later silo of this release takes the key as settled.
  `OlderSiloWritesRow` leaves the witness out.
  Production symbols: `BPlusLeafGrain.EnsureTerminalWitnessHydratedAsync`.
- **A value that is deleted or moves on before it is logged.** A delete lets the witness be stored, as the change must
  not come back. A division hands the witness to the next leaf with the row, which that leaf logs. If it breaks off between the
  two and the log is trimmed, the next leaf shows the row as it was before the batch. The model has no delete and one leaf.
  Pinned by `BPlusLeafGrainTests.Counter_gets_a_change_from_an_old_prepare_once_when_the_end_is_sent_again`.
  Production symbols: `BPlusLeafGrain.LetWitnessesOfDeletedChangesBeStored`, `BPlusLeafGrain.CollectTerminalWitnessesForSibling`.
- **A division that is resumed.** It knows no read position, so the new leaf gets no mark beyond its old leaf's and can still
  refuse. Nor does it learn what was settled, and it can take in an old change again (#7193).
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`.
- **What the donor can vouch for.** It says up to where all but the named batches were settled only if it was told that at its own
  birth, or is the first leaf of its shard, and was not rebuilt over a gap in the log. The model's birth always says it.
  Pinned by `BPlusLeafGrainTests.A_new_leaf_passes_over_what_was_settled_before_its_birth_and_nothing_else`.
  Production symbols: `BPlusLeafGrain.SettledBefore`.
- **Names that do not fit.** The donor names the newest settled changes, and the row holds them, up to
  `BPlusLeafGrain.MaxSettledChangeBytesAtBirth`. With keys of 1 KB that is seven names. One
  beyond that is taken in again, as on v10.6.0, and costs an old amount and never a value. The model has one old batch.
  Pinned by `BPlusLeafGrainTests.A_new_leaf_stores_names_up_to_a_limit_and_until_it_has_a_snapshot`.
  Production symbols: `BPlusLeafGrain.MaxSettledChangeBytesAtBirth`, `BPlusLeafGrain.SettledChangesInRowsFrom`, `BPlusLeafGrain.NamesForRow`.
- **Names without the row.** The birth brings the names before the rows. A leaf that stops in between passes the prepare over, and the
  division that goes on brings the row, which has the change or what replaced it. If the batch's end comes again before that, it is confirmed
  by the name alone. The model's leaf has its row from the start.
  Pinned by `BPlusLeafGrainTests.A_named_change_is_there_once_when_the_division_breaks_off`.
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`.
- **A name that an activation once had.** It keeps the name of an open batch until it ends, also after the batch has. If it reads its log
  again then, it takes that batch's prepare in once more, and the witness keeps the change out. In the model it passes the prepare over.
  Production symbols: `BPlusLeafGrain.AdoptSettledAtBirth`.
- **A batch that aborts.** It changes no row, and its end only removes the batch's name. The model's batch commits.
  Production symbols: `BPlusLeafGrain.ApplyTxAbort`.
- **What the log brings twice.** The value can be in the log twice: from prepare and commit, and from the row that was logged
  again. For a plain value the stamps decide, and a counter's row is joined. The model only asks whether the value is there.
  Pinned by `BPlusLeafGrainTests.Counter_changed_by_a_prepare_older_than_the_leaf_is_logged_again_when_the_batch_ends`.
  Production symbols: `BPlusLeafGrain.RowLeftByCommit`.
- **One key and one partition.** The leaf's other rows are logged again above its birth
  (`BPlusLeafGrainTests.Every_row_a_division_moves_is_logged_again_above_the_stored_birth_position`), and
  [`WalBirthPosition`](BirthPositionRefinement.md) checks the opening for them.
  No production symbol: the gap bounds the checked instance.
- **A trim during an opening.** Here an opening reads in one step, or breaks off.
  [`WalBirthPosition`](BirthPositionRefinement.md) has trims between its reads.
  No production symbol: the gap bounds the checked instance.
