# Refinement note: a bulk append whose last leaf divides, mapped to production

This note maps [`BulkAppendTail.tla`](BulkAppendTail.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A bulk append looks up the last leaf of a shard, fills it, and attaches new leaves behind it. The leaf
can divide in between. In v10.6.0 the append did not notice: keys went into the old half, where no read
looks (`FillIgnoresTheRange`), and the new leaves went behind it, so that the new half dropped out of the
chain (`AttachesBehindTheOldHalf`). It could happen when a division had not been linked before the
append (#7076), and when large values or a write beside the append divided the leaf during it (#7090).
Both were found by tests. The model came with the fix.

One order is in it because the review of the fix asked for it. The leaf can divide after it has
linked the new leaf and before the parent knows that one: the new half then stands between them, and an
append that is made again moves the graft behind it.

**Two callers can complete one graft at once.** Writes interleave with the append, and every call to the shard
completes a stored graft first. So a write beside the append does what the append does, with its own view of where
the graft is. Three rules follow from it, and each was found by this model or while it was written:

- A graft is given up only for what cannot change: a leaf that begins inside its range. A division that does not
  end is no such reason. The other caller can still see it end and attach the leaf. The append then cleared a
  leaf of the tree (`GivenUpForAnOpenDivisionAndCleared`), or, without any clear, rows of a client were left where no
  read looks once the shard root stopped (`GivenUpForAnOpenDivision`). Neither was released.
- Only the append itself clears its leaves, and only once its entries are written. A clear by the write beside it
  can come when the leaf is in the tree (`ClearedByTheWriteBesideIt`).
- A caller that comes to its end late removes only its own graft from the store, not the one of a later append
  (`RemovesTheGraftOfALaterAppend`). v10.6.0 did not look.

A division can stop before its end and go on later, in another activation of the leaf. Two rules keep what is
behind the new half as it was until then (#7084). The new half does not divide before the division that made it has
ended (`NewHalfDoesNotWait`), and an append goes past a leaf only once its division has ended
(`GraftPassesAnOpenDivision`). [`ResumedDivision`](ResumedDivisionRefinement.md) has the first rule in more detail,
also with leaves that v10.6.0 divided too early.

A leaf that opens again can get rows back that it has handed over, from a snapshot that is older. It was then
counted with them (`OpenedLeafKeepsItsOldRows`). It drops them before its first count or scan, and asks the shard
root first: while an append is unfinished they can be the only ones (`DropsRowsOfAnUnfinishedAppend`). It asks
and drops while it holds its gate, so no append can narrow it in between. These faults were found by a search
with a running cluster, after the first version of this model had taken a division for one step.

The leaf's refusal is the rule that the others lean on. Without the walk to the last leaf the model stays
clean, and so it does without the shard root's look at the next leaf, as long as the leaf can refuse. So
neither has a mutation of its own. The look is there for a leaf on v10.6.0, which cannot refuse, and leaves
a small gap there (`OpenDivisionIsNotNamed`).

**The new leaf of an append that breaks off.** Two more rules, for faults that were found by reading.

- An append that broke off before its graft was stored, or whose graft another call gave up, may never be made again.
  Its new leaf then stayed outside the tree for good and held the log back (#7121, `LeftOverLeafStays`). The shard
  root now clears it later, in a turn of its own. It first looks whether the tree leads to the leaf
  (`LeftOverLeafIsInTheTree`), and leaves a stored graft alone (`LeftOverLeafIsStillNamed`). It also waits while any
  call still completes a graft (`ClearedWhileACallStillAttaches`): such a call goes by the layout it has read, and an
  append that is made again after the clear can give its leaf another one. The first version of the repair lacked this
  rule, and the model found it.
- The new leaf may not be able to open while its graft is stored. No call to the shard ended then, and a rebuild
  left the leaf out (#7122, `RebuildLeavesTheNewLeafOut`). It now opens the leaf. What the append had brought can be
  gone after that, so the append is not finished with its graft: made again, it writes its entries once more
  (`RebuiltLeafCountsAsWhole`).

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `start`, `end`, `next` | Each leaf's range and the leaf behind it. | `LeafNodeState.LowKeyInclusive`, `LeafNodeState.HighKeyExclusive` and `LeafNodeState.NextSibling`. |
| `rows` | The keys each leaf holds. | The row cache. |
| `parent` | The parent's entries. | `InternalNodeState.Children`. |
| `owing` | New halves that the parent does not know. | `LeafNodeState.UnlinkedSplitSiblingId` and `ShardRootState.PendingChildLinks`. |
| `open`, `made` | A division that has begun and not ended, and how many have begun. | `LeafNodeState.SplitKey`, `LeafNodeState.SplitSiblingId` and `LeafNodeState.OldNextSibling`. |
| `step`, `tail`, `sep` | The next step of the append and of the write beside it, the leaf each takes for the last one, and the first key of the new leaf. | The local state of `ShardRootGrain.BulkAppendAsync` and, for each caller, of `ShardRootGrain.CompleteBulkGraftAsync`. |
| `graft` | The leaf to attach behind, as it is stored. | `ShardRootState.PendingBulkGraft`. |
| `opened` | The leaf that has opened again and has not been counted since. | The flag beside `BPlusLeafGrain.TryDropRowsAboveRangeAsync` that says whether a count need not look any more. |
| `health` | Whether the new leaf can open, or has been rebuilt. | The state of its snapshot and log, and `PendingBulkGraft.EntriesMayBeMissing`. |
| `acked` | The acknowledged keys. | A modelling device: what the callers know. |
| `crashes` | Attempts that failed, and stops of the shard root. | A bound of the instance. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write` | A client writes a key above all others. A leaf passes on what lies above its range. | `BPlusLeafGrain.SetAsync` with `BPlusLeafGrain.HasMovedRight`. | Yes: `BulkAppendDividedTailIntegrationTests.An_append_whose_last_leaf_divides_beside_it_loses_no_key`. |
| `BeginDivision(l, s)` | A leaf divides at a key inside its range, and stores that it does. A new half waits until the division that made it has ended. | The first part of `BPlusLeafGrain.SplitAsync`, behind `BPlusLeafGrain.IsDonorStillDividingAsync`. | Yes: `DivisionResumedAfterItsNewLeafDividedIntegrationTests.New_leaf_divides_only_after_the_old_one_has_ended_and_a_key_deleted_meanwhile_stays_deleted` and `BPlusLeafGrainTests.Graft_narrow_of_a_leaf_that_has_divided_changes_nothing_and_names_the_new_half`. |
| `BearHalf(l)` | The new half gets its range and the upper rows, and goes behind the leaf. | The first part of `BPlusLeafGrain.CompleteSplitAsync`, with `BPlusLeafGrain.InitializeSiblingAsync`. | Yes: `SplitLeafBirthPublicationIntegrationTests.Split_birth_failure_keeps_the_chain_readable_and_reactivation_resumes_the_intent`. |
| `EndDivision(l)` | The leaf ends at the split key and hands over the rows that came late. | The last part of `BPlusLeafGrain.CompleteSplitAsync`, also when `BPlusLeafGrain.CompleteRequestedDivisionAsync` goes on with it. | Yes: `BulkAppendDividedTailIntegrationTests.Appends_of_large_values_that_divide_the_last_leaf_lose_no_key` and `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `Link(h)` | The parent takes a new half. | `ShardRootGrain.LinkSplitAsync` into `BPlusInternalGrain.AcceptSplitAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.An_append_carries_out_a_recorded_link_first_and_goes_behind_the_new_half`. |
| `OpenAgain(l)` | A leaf opens again and gets rows back that it does not cover any more. | The activation of `BPlusLeafGrain`, from an older snapshot. **Environment action.** | Yes: `RepeatedBulkAppendRowsAboveRangeIntegrationTests.Count_and_scan_are_right_after_the_old_last_leaf_opens_again`. |
| `FirstCount(l)` | Before its first count or scan the leaf drops those rows, unless an append is unfinished. | `BPlusLeafGrain.TryDropRowsAboveRangeAsync` with `ShardRootGrain.GetSamplingStatusAsync`. | Yes: `BPlusLeafGrainTests.Counts_and_scans_leave_out_rows_above_the_range` and `RepeatedBulkAppendRowsAboveRangeIntegrationTests.Count_and_scan_are_right_after_the_old_last_leaf_opens_again`. |
| `Begin` | The append begins or is made again. A stored graft is completed first. | `ShardRootGrain.BulkAppendAsync` with `ShardRootState.PendingBulkGraft`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_redelivered_append_for_the_pending_operation_completes_the_graft_and_stops` and `ShardRootGrainBulkLoadGraftTests.A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided`. |
| `Join` | A write finds the graft stored and completes it too, beside the append or after it. | `ShardRootGrain.ResumePendingBulkGraftAsync`, which every call to the shard makes first. | Yes: `BulkAppendDividedTailIntegrationTests.A_stored_append_waits_for_a_division_that_stays_open_and_loses_no_key_beside_a_write`. |
| `EndEarlier` | A slow write that has completed the graft of an earlier append comes to its end. The graft that is stored by then stays. | The end of `ShardRootGrain.CompleteBulkGraftAsync`, which compares the operation. | Yes: `ShardRootGrainBulkLoadGraftTests.A_slow_second_completion_does_not_remove_the_stored_graft_of_a_later_append`. |
| `Walk` | A leaf that the parent names last and that has a next one is not the last. The next one is linked and looked at. | The loop at the start of `ShardRootGrain.BulkAppendAsync` with `ShardRootGrain.LinkLeavesBehindAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.An_append_follows_the_chain_past_new_halves_that_no_parent_names` and `ShardRootGrainBulkLoadGraftTests.An_append_carries_out_a_recorded_link_first_and_goes_behind_the_new_half` and `ShardRootGrainBulkLoadGraftTests.An_append_goes_past_a_leaf_only_once_its_division_has_ended`. |
| `ReadTail` | The append reads what the last leaf holds and decides what goes where. A new leaf that exists keeps its range. | `ShardRootGrain.ReadAppendTailAsync`, `ShardRootGrain.CountBelowEdge` and `ShardRootGrain.PriorAttemptLayoutLowAsync`. | Yes: `BulkAppendDividedTailIntegrationTests.An_append_whose_last_leaf_divides_beside_it_loses_no_key`. |
| `Fill` | The last leaf takes a key, or passes it on. | `ShardRootGrain.FillRightmostLeafAsync` into `BPlusLeafGrain.MergeManyStampedAsync`. | Yes: `BulkAppendDividedTailIntegrationTests.Appends_of_large_values_that_divide_the_last_leaf_lose_no_key`. |
| `Make` | The new leaf gets its range and its rows, outside the chain. | `BPlusLeafGrain.InitializeSiblingAsync` and `BPlusLeafGrain.MergeBulkSeedAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_redelivered_append_for_the_pending_operation_completes_the_graft_and_stops`. |
| `Store` | The shard root stores the graft. | The write of `ShardRootState.PendingBulkGraft`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_redelivered_append_for_the_pending_operation_completes_the_graft_and_stops`. |
| `Look(c)` | The shard root looks at the leaf before it attaches. It gives the graft up if the leaf begins inside the range of the new one. | `ShardRootGrain.AttachBulkGraftAsync` and `ShardRootGrain.GiveUpBulkGraftAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_graft_that_a_new_leaf_begins_inside_of_is_given_up_and_its_entries_are_merged` and `ShardRootGrainBulkLoadGraftTests.A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided` and `ShardRootGrainBulkLoadGraftTests.A_stored_graft_is_given_up_only_for_what_does_not_change`. |
| `Narrow(c)` | The leaf ends where the new one begins and links it, or refuses and names its next leaf. | `BPlusLeafGrain.NarrowHighKeyAsync` with `BPlusLeafGrain.SuccessorOtherThan`. | Yes: `BPlusLeafGrainTests.Graft_narrow_of_a_leaf_that_has_divided_changes_nothing_and_names_the_new_half`. |
| `Deliver(c)` | The rows above the new end go to the new leaf, or to the half of it that covers them. | `ShardRootGrain.RelocateStrandedRowsAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.The_graft_relocates_the_rows_the_narrowed_leaf_hands_back_into_the_appended_leaf_declaring_each` and `ShardRootGrainBulkLoadGraftTests.Rows_moved_into_an_appended_leaf_that_has_divided_reach_the_half_that_declares_them`. |
| `Move(c)` | The leaf that was named takes the place of the old one in the graft. A division that is open is completed first, and rows that an earlier attempt left on the old leaf are handed over. If the leaf cannot do either, the graft stays where it is. | `ShardRootGrain.MoveGraftBehindNewHalfAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided`. |
| `Enter(c)` | The parent takes the new leaf, and the append is acknowledged. | The part of `ShardRootGrain.CompleteBulkGraftAsync` that links the new leaves to their parents. | Yes: `BulkAppendDividedTailIntegrationTests.Appends_of_large_values_that_divide_the_last_leaf_lose_no_key` and `ShardRootGrainBulkLoadGraftTests.A_redelivered_append_for_the_pending_operation_completes_the_graft_and_stops`. |
| `Merge` | Every entry is written like any other. The new leaf of a graft that was given up is cleared then. | `ShardRootGrain.AppendByMergingAsync` with `ShardRootState.PendingLeafClears`, and `ShardRootGrain.ResolveBelowEdgeAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_graft_that_a_new_leaf_begins_inside_of_is_given_up_and_its_entries_are_merged`. |
| `Fail` | A call of the append fails, for example because a recorded link cannot be carried out or a division does not end in time. What is stored stays, and nothing is acknowledged. | `ShardRootGrain.LinkLeavesBehindAsync` and `ShardRootGrain.AttachBulkGraftAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.An_append_whose_recorded_link_cannot_be_carried_out_fails_and_appends_nothing` and `ShardRootGrainBulkLoadGraftTests.A_stored_graft_that_is_already_linked_is_never_given_up`. |
| `Crash` | The shard root stops, and both callers with it. What it has stored is left. | The loss of the shard root. **Environment action.** | Yes: `ShardRootGrainBulkLoadGraftTests.A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided`. |
| `Abandon` | The caller of an append that has failed does not make it again. | The caller. **Environment action.** | Yes: `AbandonedBulkAppendIntegrationTests.Leaves_of_an_append_that_is_never_repeated_are_cleared`. |
| `ClearLeftOver` | The shard root clears a new leaf that is not in the tree and that no stored graft names. | `ShardRootGrain.ClearLeavesOfAbandonedAppendsAsync` with `ShardRootGrain.IsInTreeAsync`, in the turn of the idle close. | Yes: `AbandonedBulkAppendIntegrationTests.Leaves_of_an_append_that_is_never_repeated_are_cleared` and `AbandonedBulkAppendIntegrationTests.Leaves_of_an_attached_append_stay_when_the_shard_root_has_forgotten_it`; `ShardRootGrainBulkLoadGraftTests.Leaves_are_not_cleared_while_a_call_still_completes_their_append`. |
| `NewLeafBreaks` | The storage of the new leaf is damaged, and it cannot open. | The snapshot of the leaf. **Environment action.** | Yes: `AbandonedBulkAppendIntegrationTests.A_rebuild_opens_a_new_leaf_that_a_stored_append_waits_for`. |
| `FailsAtTheNewLeaf(c)` | A call that needs the leaf fails. | `ShardRootGrain.CompleteBulkGraftAsync`. | Yes: `AbandonedBulkAppendIntegrationTests.A_rebuild_opens_a_new_leaf_that_a_stored_append_waits_for`. |
| `Rebuild` | A rebuild of the shard opens the leaf, perhaps without what the append had brought, and notes that. | `ShardRootGrain.RebuildNewLeavesThatCannotOpenAsync`. | Yes: `AbandonedBulkAppendIntegrationTests.A_rebuild_opens_a_new_leaf_that_a_stored_append_waits_for` and `ShardRootGrainBulkLoadGraftTests.An_append_whose_new_leaf_was_rebuilt_writes_its_entries_again_when_it_is_repeated`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `ReadFindsEveryKey` | A single read finds every acknowledged key. | Yes: `BulkAppendDividedTailIntegrationTests.Appends_of_large_values_that_divide_the_last_leaf_lose_no_key` and `BulkAppendDividedTailIntegrationTests.An_append_whose_last_leaf_divides_beside_it_loses_no_key`. |
| `ScanFindsEveryKey` | So does a scan along the leaf chain. | Yes: `BulkAppendDividedTailIntegrationTests.Appends_of_large_values_that_divide_the_last_leaf_lose_no_key` and `BulkAppendDividedTailIntegrationTests.An_append_whose_last_leaf_divides_beside_it_loses_no_key`. |
| `ChainIsInOrder` | Each leaf ends where the next one begins, so no key belongs to two leaves. | Yes: `BulkAppendDividedTailIntegrationTests.An_append_whose_last_leaf_divides_beside_it_loses_no_key` and `ShardRootGrainBulkLoadGraftTests.A_graft_that_a_new_leaf_begins_inside_of_is_given_up_and_its_entries_are_merged`. |
| `NoLeafDropsOut` | Every leaf that the parent names, and every new half it does not know yet, is in the chain. | Yes: `BulkAppendDividedTailIntegrationTests.An_append_whose_last_leaf_divides_beside_it_loses_no_key` and `ShardRootGrainBulkLoadGraftTests.An_append_carries_out_a_recorded_link_first_and_goes_behind_the_new_half` and `DivisionResumedAfterItsNewLeafDividedIntegrationTests.Every_key_is_read_counted_and_scanned_in_both_directions`. |
| `NoRowTwice` | A count and a scan find no key twice once no append is unfinished. | Yes: `BPlusLeafGrainTests.Counts_and_scans_leave_out_rows_above_the_range` and `RepeatedBulkAppendRowsAboveRangeIntegrationTests.Count_and_scan_are_right_after_the_old_last_leaf_opens_again`. |
| `AppendEnds` | An append that is made again until it succeeds ends. | Yes: `BulkAppendDividedTailIntegrationTests.An_append_whose_last_leaf_divides_beside_it_loses_no_key` and `ShardRootGrainBulkLoadGraftTests.A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided`. |
| `NothingIsLeftOver` | The new leaf ends up in the tree, or nothing is left of it, unless a stored graft still names it. | Yes: `AbandonedBulkAppendIntegrationTests.Leaves_of_an_append_that_is_never_repeated_are_cleared`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **Keys that move.** The model has one shard, and it keeps its keys. In production a split, merge, reshard or
  resize can end between the caller's look at the shard map and its call (#7153). The shard then refuses the call before it
  stores anything, and the caller sends the keys to where they are now. No step of a move runs between the steps of
  an append, because both are serial turns of the shard. What is sent again to another copy of the tree is merged,
  not appended. Tests check this, no model:
  `BulkLoadBesideAMoveIntegrationTests`.
  Production symbols: `ShardRootGrain.ThrowIfBulkKeysMoved`, `BulkParts.SendAsync`.
- **A row on its way.** After the leaf has narrowed and before its rows are in the new leaf, a read of
  such a key finds nothing. If the append breaks off there, that lasts until the next operation of the
  shard completes the graft. The two properties about reads leave these rows out.
  Production symbols: `ShardRootGrain.RelocateStrandedRowsAsync`.
- **A new half that divides all the same.** A leaf that gets no clear answer from the one before it divides after
  ten minutes, and one on v10.6.0 does not ask. [`ResumedDivision`](ResumedDivisionRefinement.md) has what follows.
  Production symbols: `BPlusLeafGrain.IsDonorStillDividingAsync`, `BPlusLeafGrain.DonorDivisionWaitLimit`, `BPlusLeafGrain.HandOnAsync`.
- **A damaged chain.** One that turns back or runs in a circle is not in the model, nor are the limits of the walk
  along it. For a stored graft the walk stops only at a leaf it has reached before. In a circle every leaf has a
  next leaf and refuses the graft, so no caller can attach it, and it is given up. By reading. A leaf also keeps
  rows above its range if the next leaf does not begin where it ends; in a whole chain that does not happen.
  Production symbols: `ShardRootGrain.AttachBulkGraftAsync`, `BPlusLeafGrain.DropRowsAboveRangeAsync`.
- **A division that never ends.** A stored graft waits for it, and until then every call to the shard fails, but for
  a projection rebuild. `AppendEnds` takes for granted that a division can be completed.
  Production symbols: `ShardRootGrain.HoldGraft`, `ShardRootGrain.PrepareForRebuildAsync`.
- **The layout of an append that is made again.** The model takes for granted that it always finds the first key
  its new leaf was born with (`LayoutIsMadeAnew`). Production looks for it only if the last leaf already holds a
  key at or above the first entry. It normally does: it has read the new leaf's rows from the log. By reading, it does not if that
  catching up ran into its time limit, and the layout differs only if the leaf has lost rows since.
  Production symbols: `ShardRootGrain.PriorAttemptLayoutLowAsync`, `ShardRootGrain.CatchUpRightmostLeafAsync`.
- **A count while an append is unfinished.** The rows on their way are counted twice, and so is what a leaf got
  back when it opened. `NoRowTwice` speaks only of a shard without an unfinished append. If the shard
  root or the next leaf does not answer within two seconds, such rows are counted as well, and the leaf asks again
  half a minute later. The model has no such step.
  Production symbols: `BPlusLeafGrain.TryDropRowsAboveRangeAsync`.
- **What a leaf gets back.** One leaf opens again, once, and gets every row that it does not cover and another
  leaf holds. That is more than an old snapshot can hold.
  Production symbols: `BPlusLeafGrain.DropRowsAboveRangeAsync`.
- **A leaf on an older build.** One on v10.6.0 cannot refuse. The shard root looks at it right before it
  attaches, and a division between the two calls goes unseen. `OpenDivisionIsNotNamed` shows it.
  Production symbols: `ShardRootGrain.AttachBulkGraftAsync`.
- **A leaf that cannot drain in time.** It gives its rows to the new leaf all the same, and a write that ends
  later is stored there too (#7149). One on v10.6.0 links the new leaf without narrowing. The model has no such
  wait. [`WalBulkSwitch`](../wal/BulkSwitchRefinement.md) has it, for the log positions.
  Production symbols: `BPlusLeafGrain.NarrowHighKeyAsync`.
- **A new leaf waits until it is attached.** The model takes for granted that it does not divide before that, and
  `DividesBeforeItIsAttached` shows what follows if it does: the parent takes the half of a leaf that is not
  in the tree (#7095). In production a leaf without a parent divides only once the tree leads to it. One on v10.6.0
  does not ask.
  Production symbols: `BPlusLeafGrain.MayBeUnattachedAsync`, `BPlusLeafGrain.TrySplitForByteOverflowAsync`.
- **What a division does inside.** It begins, bears its new half and ends, each in one step. The rows move in
  two parts, at the birth and at the end, and a read finds a moved row in the new half. How it does is
  [`DivisionReads`](DivisionReadsRefinement.md)'s subject.
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`.
- **Values, bytes and the log.** Every key is written once, so an entry of the append that overwrites a
  newer value is not looked at. Which leaf exceeds its byte limit is not modelled either: any leaf can
  divide. The positions in the log are `WalBulkSwitch`'s subject.
  Production symbols: `ShardRootGrain.FillRightmostLeafAsync`.
- **One write at a time.** One write completes the graft beside the append. In production there can be several, and
  another append can complete it as well, before it goes on with entries of its own.
  Production symbols: `ShardRootGrain.ResumePendingBulkGraftAsync`, `ShardRootGrain.BulkAppendAsync`.
- **Which parent takes a new leaf.** The model has one new leaf and one parent. A large append links many leaves,
  one after the other. A parent can divide in between, and an append that is made again, or a write beside it, links
  the same leaves once more. A leaf then belongs under the parent that covers its keys, which need not be the last
  one (#7125). The model cannot show that.
  Production symbols: `ShardRootGrain.CompleteBulkGraftAsync`, `BPlusInternalGrain.AcceptSplitAsync`.
- **When the leaves of an append that broke off are cleared.** The model does it at any time. Production waits ten
  minutes, while the activation of the shard root lasts, and looks again if the tree gives no clear answer. A shard
  that no call wakes again does not look, and neither does one on a silo without storage for its marker. A purge of the tree
  clears them at once.
  Production symbols: `ShardRootGrain.ClearLeavesOfAbandonedAppendsAsync`, `ShardRootGrain.OweClearsOfUnattachedLeavesForPurgeAsync`.
- **What needs a new leaf that does not open.** In the model every later step does. By reading, in production it is only a row that
  the old last leaf has to hand over to it. Without one a later call completes the append, and the leaf is then an
  ordinary leaf of the tree that a rebuild opens.
  Production symbols: `ShardRootGrain.RelocateStrandedRowsAsync`.
- **What a rebuild loses.** Only entries of the append. In production everything whose log records are gone is
  lost, a client's row among it. The new leaves hold the log back until they have read it.
  Production symbols: `ShardRootGrain.RebuildNewLeavesThatCannotOpenAsync`.
- **The instance is small.** Five keys, one new leaf, one client write, two divisions and two attempts that
  fail or stop, under one parent.
  No production symbol: the gap bounds the checked instance.
