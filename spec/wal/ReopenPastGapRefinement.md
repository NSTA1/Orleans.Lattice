# Refinement note: a leaf that opens behind an open append to production

This note maps [`WalReopenPastGap.tla`](WalReopenPastGap.tla) to Orleans.Lattice as it exists
in code. It is a documented mapping, not a refinement proof: the gates check its names,
detectors and coverage, and none checks its claims.

A log partition is shared by many leaves, and its appends settle in any order. A reader is
shown only the offsets below the first append that is still open or given up: the readable
end. One slow append, of any leaf, so hides later records that have been acknowledged. A leaf
that restarted then replayed to the readable end and opened without its own acknowledged
writes (#6979): it served them as absent, let a conditional write overwrite them, and brought
acknowledged deletes back.

**The rule: read past the gap, never move past it, never wait.** The opening leaf takes the
readable end and the highest stored offset from the log shard in one step. It replays to the
readable end. Then it reads the settled records up to the highest stored offset, leaves out
every append that is unsettled at that moment, and opens. Its checkpoint, its snapshot's
claim, its log pin and a division's start all stay below the readable end, so the next drive
or restart reads the stretch again and finds what has landed there since.

**Before a delete or a conditional write it reads again.** A silo wrongly taken for dead can
finish an append, and tell its client so, after the leaf has opened elsewhere. A read may miss
that write until the next drive. A delete that finds nothing would log nothing and be undone,
and a conditional write, an atomic batch with a condition among them, would replace the value
(#7097). A delete reads also if the leaf holds the key: the late write can come from a silo
whose clock is ahead, and have a higher stamp than the delete. So the leaf remembers the highest
offset that such an append can have, and until its read position has passed it these calls read
what is stored there first. An append still open at that moment has told nobody, so the call
does not wait for it.

These ways to get it wrong are mutations that fail:

- `OpensAtTheReadableEnd` is production before the fix.
- `HighestStoredNotAsked` and `AnswerBeforeHighIsRaised` miss a record that was acknowledged
  before the leaf took its cut.
- `GapCountedAsRead`, `SnapshotClaimsPastTheGap` and `SiblingStartsPastTheGap` lose an append
  that lands in the gap later.
- `UnsettledRowsApplied` serves a row that the storage provider may still undo.
- `OpeningWaitsForTheGap` is safe, but an append that was given up may never settle, and the
  leaf then never opens.
- `DecidedWithoutTheOwedRead` is production before #7097. `CallTakenAsRead`,
  `EarlierReadIsEnough`, `OwedReadStopsAtTheGap` and `OpenAppendIsNotOwed` read too early or
  not far enough, and miss the write as well.
- `DecisionWaitsForTheGap` is safe, but such a call may then never end.

One leaf uses one partition of three offsets, which it shares with other writers. Two faults
may happen, each a stop of the leaf or an append that is given up.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `next` | The offset the log shard assigns next. | `WalShardGrain.GetNextSequenceAsync`. |
| `st` | The state of each append. | An entry of `WalShardGrain._inFlight` while it is open, an unsettled window of `WalAbandonedFlushRegistry` once it is given up, and a stored record, or a hole, after that. |
| `own` | The offsets the leaf wrote. | The records `BPlusLeafGrain.OwnsReplayedRecord` accepts. |
| `sent` | Its appends whose activation still waits for the answer. | The awaited append of a live `BPlusLeafGrain` activation. |
| `old` | The same for an activation that was replaced and is still alive. | A `BPlusLeafGrain` activation on a silo that the cluster has declared dead. |
| `late` | The writes such an activation told of after the leaf took its cut. | Not production state. |
| `promised` | Its appends that a client was told are durable. | Not production state. |
| `high` | The highest stored offset. | `WalShardGrain._highestStored`. |
| `tail` | The oldest offset the log still serves. | The trimmed end of the log partition. |
| `phase` | How far the leaf has opened. | The replay that `BPlusLeafGrain` runs before it takes calls. |
| `cache` | The records its rows hold. | The leaf's row cache. |
| `rp` | Its read position. | `BPlusLeafGrain.GetCurrentCheckpointForPartition`. |
| `cutEnd`, `cutHigh` | The readable end and the highest stored offset it took. | The readable head that `WalSplitCut` carries, and `WalSplitCut.HighestStored`. |
| `owed` | The highest offset at or above the readable end that may be its own, or -1. | `BPlusLeafGrain._readOwedAboveGap`, which `BPlusLeafGrain.NoteReadOwedAboveGap` sets. |
| `call` | How far a delete or a conditional write has come. | A call in `BPlusLeafGrain.ReadOwedBeforeDecidingAsync`. |
| `must` | The writes promised before that call that the leaf did not hold then. | Not production state. |
| `blind` | Whether a call has decided without one of them. | Not production state. |
| `cp`, `snap` | The stored checkpoint, and the stored snapshot's claim and rows. | The persisted `LeafNodeState` and `LeafSnapshotBlob`. |
| `sib` | A sibling born from a division: where it starts to read, and its rows. | The new leaf of a division. |
| `faults` | Environment faults spent. | A bound of the instance. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Append(mine)` | The log shard gives an append the next offset. Any writer may append at any time. | `WalShardGrain.FlushAsync` assigns the offsets. **Environment action** for the other writers. | Yes: `LeafRestartBelowInFlightAppendIntegrationTests.An_acknowledged_write_survives_a_leaf_restart_while_an_earlier_append_is_in_flight`. |
| `RowShows(o)` | The provider has written the row of an open append. It may still undo it. | A row that a storage read returns before its append has settled. **Environment action.** | Yes: `WalShardGrainTests.ReadSettledAsync_leaves_out_a_stored_record_whose_append_is_still_open`. |
| `Settle(o)` | In one step the shard removes the append from the open ones, raises the highest stored offset and answers. | `WalShardGrain.FlushAsync`, under the shard's state lock. | Yes: `WalShardGrainTests.Acknowledged_record_is_readable_as_soon_as_its_caller_is_answered`. |
| `GiveUp(o)` | The shard answers with a fault at its deadline. The call is still in motion. | `WalAbandonedFlushRegistry` keeps the window until the call ends. **Environment action.** | Yes: `WalShardGrainTests.ReadSettledAsync_returns_every_acknowledged_record_and_none_of_an_open_append`. |
| `LateLand(o)` | A given-up call lands after all. | The end of an abandoned call that stored its record. **Environment action.** | Yes: `WalShardGrainTests.ReadAsync_never_exposes_an_offset_above_an_abandoned_flush_that_can_still_land`. |
| `SettleHole(o)` | A given-up call ends without a record. | The end of an abandoned call that stored nothing. **Environment action.** | Yes: `WalShardGrainTests.ReadAsync_releases_a_hole_once_the_abandoned_flush_settles_without_landing`. |
| `Trim` | The log is trimmed to what the leaf's checkpoint and its snapshot both cover. | The pin the leaf publishes; [`Refinement.md`](Refinement.md) maps it. | Yes: `BPlusLeafGrainTests.Leaf_holds_the_log_of_a_partition_whose_open_append_may_be_its_own`. |
| `Load` | The leaf loads its snapshot. | `BPlusLeafGrain` restores `LeafSnapshotBlob` before it replays. | Yes: `LeafRestartBelowInFlightAppendIntegrationTests.Acknowledged_records_survive_what_a_leaf_does_while_an_earlier_append_is_in_flight`. |
| `TakeCut` | It takes the readable end and the highest stored offset in one step. | `BPlusLeafGrain.ProbeReplayHeadAsync`, answered by `WalShardGrain.GetSplitCutAsync`. | Yes: `BPlusLeafGrainTests.Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read`. |
| `ReplayBelowGap` | It replays to the readable end. | `BPlusLeafGrain.ReplayPartitionAsync`. | Yes: `BPlusLeafGrainTests.Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read`. |
| `ReadPastGap` | It applies its settled records up to the highest stored offset, without the appends that are unsettled now. Its read position stays. | `BPlusLeafGrain.ReplaySettledAboveGapAsync` over `WalShardGrain.ReadSettledAsync`. | Yes: `BPlusLeafGrainTests.Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read` and `WalShardGrainTests.ReadSettledAsync_returns_every_acknowledged_record_and_none_of_an_open_append`. |
| `Drive` | An open leaf reads on to the readable end, over a stretch it may have read already. | A drive through `BPlusLeafGrain.ReplayPartitionAsync`, started by `BPlusLeafGrain.TryDriveReadOwedAboveGapAsync` where nothing else would start one. | Yes: `BPlusLeafGrainTests.Timer_reads_an_append_that_landed_after_the_leaf_opened_where_the_leaf_has_no_row_and_no_checkpoint` and `BPlusLeafGrainTests.Timer_reads_an_append_that_landed_after_the_leaf_opened_also_while_the_storage_sheds_load`. |
| `PersistCheckpoint` | The leaf stores its read position. | The write of the leaf's row, `BPlusLeafGrain.PersistAsync`. | Yes: `BPlusLeafGrainTests.Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read`. |
| `Capture` | The leaf stores a snapshot that claims its read position. It may hold records above it. | `BPlusLeafGrain.CaptureSnapshotCoreAsync`. | Yes: `LeafRestartBelowInFlightAppendIntegrationTests.Acknowledged_records_survive_what_a_leaf_does_while_an_earlier_append_is_in_flight`. |
| `Divide` | The leaf divides. The sibling takes its rows and starts to read at its position. | `BPlusLeafGrain.SplitAsync`. | Yes: `LeafRestartBelowInFlightAppendIntegrationTests.Acknowledged_records_survive_what_a_leaf_does_while_an_earlier_append_is_in_flight`. |
| `Ask` | A delete or a conditional write arrives. | `BPlusLeafGrain.DeleteCoreAsync`, `BPlusLeafGrain.DeleteRangeCoreAsync`, `BPlusLeafGrain.GetOrSetCoreAsync`, `BPlusLeafGrain.SetIfVersionCoreAsync` and `BPlusLeafGrain.SetManyWherePredicateCoreAsync`, and `BPlusLeafGrain.GetRawEntriesAsync` for the condition of an atomic batch, which `AtomicWriteGrain.CaptureShardAsync` reads. | Yes: `BPlusLeafGrainTests.Call_that_decides_by_what_the_leaf_holds_sees_an_append_that_landed_after_it_opened`. |
| `ReadOwed` | It applies its settled records as far as it owes, without the appends that are unsettled now. Its read position stays. | `BPlusLeafGrain.ReadOwedAfterAsync`: a drive that also runs `BPlusLeafGrain.ReplaySettledAboveGapAsync`. No other drive reads above the gap. | Yes: `BPlusLeafGrainTests.Call_that_decides_by_what_the_leaf_holds_sees_an_append_that_landed_after_it_opened`. |
| `Decide` | The call decides by what the leaf holds. | The rest of each of those methods. | Yes: `BPlusLeafGrainTests.Call_that_decides_by_what_the_leaf_holds_sees_an_append_that_landed_after_it_opened`. |
| `Stop(alive)` | The activation ends at any step, and nobody waits for its appends any more, unless it was only taken for dead. | The end of the activation, or its replacement by another. **Environment action.** | Yes: `LeafRestartBelowInFlightAppendIntegrationTests.An_acknowledged_write_survives_a_leaf_restart_while_an_earlier_append_is_in_flight`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `OpenLeafServesPromised` | An open leaf serves every write that a client was told is durable, unless a replaced activation told it after the leaf took its cut. | Yes: `LeafRestartBelowInFlightAppendIntegrationTests.An_acknowledged_write_survives_a_leaf_restart_while_an_earlier_append_is_in_flight`. |
| `DecisionKnowsPromised` | A delete or a conditional write decides only if the leaf holds every write that a client was told is durable before the call came. | Yes: `BPlusLeafGrainTests.Call_that_decides_by_what_the_leaf_holds_sees_an_append_that_landed_after_it_opened`. |
| `PromisedRecoverable` | Such a write is always in the stored snapshot, or in the log above what the snapshot claims. | Yes: `LeafRestartBelowInFlightAppendIntegrationTests.Acknowledged_records_survive_what_a_leaf_does_while_an_earlier_append_is_in_flight`. |
| `NothingSkipped` | A leaf holds every record of its own at or below its read position, one that landed late included. | Yes: `BPlusLeafGrainTests.Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read`. |
| `OnlySettledServed` | A leaf neither serves nor stores a record whose append has not settled. | Yes: `WalShardGrainTests.ReadSettledAsync_leaves_out_a_stored_record_whose_append_is_still_open`. |
| `SiblingMissesNothing` | A sibling holds what landed below the position it starts to read at. | Yes: `LeafRestartBelowInFlightAppendIntegrationTests.Acknowledged_records_survive_what_a_leaf_does_while_an_earlier_append_is_in_flight`. |
| `LeafOpens` | A leaf opens even if an append below its records never settles. | Yes: `BPlusLeafGrainTests.Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read`. |
| `LandedRecordServed` | A record that landed is served once nothing below it is open. | Yes: `BPlusLeafGrainTests.Timer_reads_an_append_that_landed_after_the_leaf_opened_where_the_leaf_has_no_row_and_no_checkpoint`. |
| `CallEnds` | Such a call ends, even if an append below its records never settles. | Yes: `BPlusLeafGrainTests.Call_that_decides_by_what_the_leaf_holds_sees_an_append_that_landed_after_it_opened`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **One partition.** A leaf reads every partition of its tree. Production reads past the gap
  of one partition before it goes on to the next, so that a commit in the partition it reads
  last finds the prepares of all the others. The model has no commit and no second partition.
  Pinned by
  `LeafRestartBelowInFlightAppendIntegrationTests.Acknowledged_records_survive_what_a_leaf_does_while_an_earlier_append_is_in_flight`.
  Production symbols: `BPlusLeafGrain.ReplaySettledAboveGapAsync`.
- **Commits, aborts and range deletes.** Those it finds beyond the gap wait for the replay's
  second pass, as those below it do. [`DeferredReplayWork.tla`](DeferredReplayWork.tla)
  models that pass.
  Production symbols: `BPlusLeafGrain.ReplaySettledAboveGapAsync`.
- **A log shard that restarts, or one with a predecessor on another silo.** The model's shard
  always knows its open appends and its highest stored offset. In production a new activation
  reads both back before it takes a call, and appends a predecessor gave up are known on the
  same silo only. The `ReadStep` row of [`Refinement.md`](Refinement.md) says what a reader
  gets from such a shard.
  Production symbols: `WalShardGrain.OnActivateAsync`, `WalAbandonedFlushRegistry`.
- **One activation at a time.** The store keeps the snapshot that claims more. In the model a leaf starts from its
  snapshot and only reads on, so it never offers one that claims less, and no mutation removes that rule. In production
  an activation that was replaced can still store its own. In the model such an activation only finishes its appends.
  Production symbols: `LeafSnapshotStorageGrain.MergeMonotone`.
- **An empty partition.** A partition counts as empty only if no offset was ever assigned in
  it. A readable end of 0 is no proof, because the first append may be open.
  [`WalDurability.tla`](WalDurability.tla) models the pin of an empty partition.
  Production symbols: `BPlusLeafGrain.ComputeEmptyWalPartitionsAsync`.
- **What starts a drive.** The model's drive is fair. In production a timer starts it, and
  none runs if `LatticeOptions.LeafSnapshotMaxCoverageLagSeconds` is 0. A record that lands
  after the leaf has opened is then applied by the next drive or restart, whatever starts it.
  Load shedding defers the timer's other drives, not this one.
  Production symbols: `BPlusLeafGrain.TryDriveReadOwedAboveGapAsync`,
  `LatticeOptions.LeafSnapshotMaxCoverageLagSeconds`.
- **A read that takes long.** The model's read before a decision is one step. In production a call waits for it up to
  a limit and is then refused, and so are the next ones until it has ended. A refused call has changed nothing. Pinned by
  `BPlusLeafGrainTests.Call_is_refused_when_what_the_leaf_owes_cannot_be_read_in_time`.
  Production symbols: `BPlusLeafGrain.ReadOwedBeforeDecidingAsync`, `BPlusLeafGrain.OwedReadWait`.
- **A shard merge that brings a key back.** The model's leaf owns the same keys all the time. In production a merge can
  bring back a key that was deleted here before its slot moved away. If that old delete lies above the gap, the read
  before a decision would apply it, and the leaf would refuse the key's copy. So while a merge into the shard makes its last
  copy, which the shard map notes, the read is not made and the call is refused. Pinned by
  `BPlusLeafGrainTests.Call_is_refused_while_a_merge_into_the_shard_makes_its_last_copy`.
  Production symbols: `BPlusLeafGrain.IsMergedInto`, `BPlusLeafGrain.ReplaySettledAboveGapAsync`.
- **A leaf born while its old leaf still owes a read.** The new leaf starts to read at the old one's position, so it
  finds a write that lands later. Until it has read that far it does not know that it owes a read, and a delete or a
  conditional write there can still miss the write. That takes a division in the short time between the opening and that
  read. The model has no call at the sibling.
  Production symbols: `BPlusLeafGrain.OwesReadAboveGap`, `BPlusLeafGrain.CapAtOwnReadFrontier`.
- **An older silo.** A log shard or replay coordinator of an earlier build does not give the
  highest stored offset. The leaf then opens at the readable end, as before the fix. Pinned
  by `BPlusLeafGrainTests.Opening_leaf_reads_to_the_head_when_an_older_silo_answers`.
  Production symbols: `BPlusLeafGrain.ProbeReplayHeadAsync`.
- **A leaf that divides without a read position.** `Divide` gives the sibling the leaf's position, also -1. Production
  then names the readable end of the log (#7042). A leaf that is open has read up to that end, so
  only a record that another author has logged since makes a difference. A leaf does not divide
  before it has read every partition.
  Production symbols: `BPlusLeafGrain.CapAtOwnReadFrontier`, `BPlusLeafGrain.IsReadingToOpen`.
- **A stored position beyond the end of the log.** The model has none: every position comes from
  this log. In production a tree with CRDT values that was
  resized online, or restored by a switch to a copy, can hold one (#7034). The leaf then skips what is written below
  it, and acknowledged writes are lost in a crash. An opening notices and corrects such a position while the log
  is still shorter (#7037, `WalPositionBeyondEnd`).
  Production symbols: `BPlusLeafGrain.ResolveDurablePinForPartition`, `LeafNodeState.ProjectionCheckpointOffsetsByPartition`.
- **Clocks, keys and values.** An offset names its record.
  No production symbol: the gap is the model's naming, not a production mechanism.
