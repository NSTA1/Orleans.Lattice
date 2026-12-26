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

Two orders are in it because the review of the fix asked for them. The leaf can divide after it has
linked the new leaf and before the parent knows that one: the new half then stands between them, and an
append that is made again moves the graft behind it. And another append can complete the graft or
give it up: the caller of the first one then makes it again under the same id.

A division can stop before its end and go on later, in another activation of the leaf. Two rules keep what is
behind the new half as it was until then (#7084). The new half does not divide before the division that made it has
ended (`NewHalfDoesNotWait`), and an append goes past a leaf only once its division has ended
(`GraftPassesAnOpenDivision`). [`ResumedDivision`](ResumedDivisionRefinement.md) has the first rule in more detail,
also with leaves that v10.6.0 divided too early.

A division that cannot end must not block the shard. After some attempts the append gives its graft up, and its
entries are written like any others. **It may do that only while its new leaf is not in the chain.** An earlier
attempt can have attached the leaf and broken off: the old leaf then still holds rows above its range that only the
graft knows of, and an acknowledged key was lost (`AttachedGraftIsGivenUp`, found by this model before the rule was
released). Such a graft stays, and the call fails.

A leaf that opens again can get rows back that it has handed over, from a snapshot that is older. It was then
counted with them (`OpenedLeafKeepsItsOldRows`). It drops them before its first count or scan, and asks the shard
root first: while an append is unfinished they can be the only ones (`DropsRowsOfAnUnfinishedAppend`). It asks
and drops while it holds its gate, so no append can narrow it in between. These faults were found by a search
with a running cluster, after the first version of this model had taken a division for one step.

The leaf's refusal is the rule that the others lean on. Without the walk to the last leaf the model stays
clean, and so it does without the shard root's look at the next leaf, as long as the leaf can refuse. So
neither has a mutation of its own. The look is there for a leaf on v10.6.0, which cannot refuse, and leaves
a small gap there (`OldLeafCannotRefuse`).

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `start`, `end`, `next` | Each leaf's range and the leaf behind it. | `LeafNodeState.LowKeyInclusive`, `LeafNodeState.HighKeyExclusive` and `LeafNodeState.NextSibling`. |
| `rows` | The keys each leaf holds. | The row cache. |
| `parent` | The parent's entries. | `InternalNodeState.Children`. |
| `owing` | New halves that the parent does not know. | `LeafNodeState.UnlinkedSplitSiblingId` and `ShardRootState.PendingChildLinks`. |
| `open`, `made` | A division that has begun and not ended, and how many have begun. | `LeafNodeState.SplitKey`, `LeafNodeState.SplitSiblingId` and `LeafNodeState.OldNextSibling`. |
| `step`, `tail`, `sep` | The append's next step, the leaf it takes for the last one, and the first key of its new leaf. | The local state of `ShardRootGrain.BulkAppendAsync`. |
| `graft` | The leaf to attach behind, as it is stored. | `ShardRootState.PendingBulkGraft`. |
| `other` | Another append completes the graft. | A call of `ShardRootGrain.BulkAppendAsync` with another operation id. |
| `opened` | The leaf that has opened again and has not been counted since. | The flag beside `BPlusLeafGrain.TryDropRowsAboveRangeAsync` that says whether a count need not look any more. |
| `acked` | The acknowledged keys. | A modelling device: what the callers know. |
| `crashes` | Attempts that broke off. | A bound of the instance. |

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
| `Begin` | The append begins or is made again. A stored graft is completed first, also by another append. | `ShardRootGrain.BulkAppendAsync` with `ShardRootState.PendingBulkGraft`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_redelivered_append_for_the_pending_operation_completes_the_graft_and_stops` and `ShardRootGrainBulkLoadGraftTests.A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided`. |
| `Walk` | A leaf that the parent names last and that has a next one is not the last. The next one is linked and looked at. | The loop at the start of `ShardRootGrain.BulkAppendAsync` with `ShardRootGrain.LinkLeavesBehindAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.An_append_follows_the_chain_past_new_halves_that_no_parent_names` and `ShardRootGrainBulkLoadGraftTests.An_append_carries_out_a_recorded_link_first_and_goes_behind_the_new_half` and `ShardRootGrainBulkLoadGraftTests.An_append_goes_past_a_leaf_only_once_its_division_has_ended`. |
| `LinkRefused` | A recorded link cannot be carried out. The append fails and has added nothing. | `ShardRootGrain.LinkLeavesBehindAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.An_append_whose_recorded_link_cannot_be_carried_out_fails_and_appends_nothing`. |
| `ReadTail` | The append reads what the last leaf holds and decides what goes where. A new leaf that exists keeps its range. | `ShardRootGrain.ReadAppendTailAsync`, `ShardRootGrain.CountBelowEdge` and `ShardRootGrain.PriorAttemptLayoutLowAsync`. | Yes: `BulkAppendDividedTailIntegrationTests.An_append_whose_last_leaf_divides_beside_it_loses_no_key`. |
| `Fill` | The last leaf takes a key, or passes it on. | `ShardRootGrain.FillRightmostLeafAsync` into `BPlusLeafGrain.MergeManyStampedAsync`. | Yes: `BulkAppendDividedTailIntegrationTests.Appends_of_large_values_that_divide_the_last_leaf_lose_no_key`. |
| `Make` | The new leaf gets its range and its rows, outside the chain. | `BPlusLeafGrain.InitializeSiblingAsync` and `BPlusLeafGrain.MergeBulkSeedAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_redelivered_append_for_the_pending_operation_completes_the_graft_and_stops`. |
| `Store` | The shard root stores the graft. | The write of `ShardRootState.PendingBulkGraft`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_redelivered_append_for_the_pending_operation_completes_the_graft_and_stops`. |
| `Look` | The shard root looks at the leaf before it attaches. It gives the graft up if the leaf begins inside the range of the new one. | `ShardRootGrain.AttachBulkGraftAsync` and `ShardRootGrain.GiveUpBulkGraftAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_graft_that_a_new_leaf_begins_inside_of_is_given_up_and_its_entries_are_merged` and `ShardRootGrainBulkLoadGraftTests.A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided`. |
| `Narrow` | The leaf ends where the new one begins and links it, or refuses and names its next leaf. | `BPlusLeafGrain.NarrowHighKeyAsync` with `BPlusLeafGrain.SuccessorOtherThan`. | Yes: `BPlusLeafGrainTests.Graft_narrow_of_a_leaf_that_has_divided_changes_nothing_and_names_the_new_half`. |
| `Deliver` | The rows above the new end go to the new leaf, or to the half of it that covers them. | `ShardRootGrain.RelocateStrandedRowsAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.The_graft_relocates_the_rows_the_narrowed_leaf_hands_back_into_the_appended_leaf_declaring_each` and `ShardRootGrainBulkLoadGraftTests.Rows_moved_into_an_appended_leaf_that_has_divided_reach_the_half_that_declares_them`. |
| `Move` | The leaf that was named takes the place of the old one in the graft. A division that is open is completed first. | `ShardRootGrain.MoveGraftBehindNewHalfAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided`. |
| `Enter` | The parent takes the new leaf, and the append is acknowledged. | The descent in `ShardRootGrain.CompleteBulkGraftAsync`. | Yes: `BulkAppendDividedTailIntegrationTests.Appends_of_large_values_that_divide_the_last_leaf_lose_no_key` and `ShardRootGrainBulkLoadGraftTests.A_redelivered_append_for_the_pending_operation_completes_the_graft_and_stops`. |
| `GiveUp` | The leaf's division cannot end now, and the new leaf is not in the chain. The graft is given up. | `ShardRootGrain.AttachBulkGraftAsync` with `ShardRootGrain.GiveUpUnlinkedBulkGraftAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_stored_graft_is_given_up_when_its_leaf_keeps_the_keys_of_the_next_one` and `ShardRootGrainBulkLoadGraftTests.A_stored_graft_that_is_already_linked_is_never_given_up`. |
| `Merge` | Every entry is written like any other. The new leaf of a graft that was given up is cleared then. | `ShardRootGrain.AppendByMergingAsync` with `ShardRootState.PendingLeafClears`, and `ShardRootGrain.ResolveBelowEdgeAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_graft_that_a_new_leaf_begins_inside_of_is_given_up_and_its_entries_are_merged`. |
| `Crash` | The shard root stops. What it has stored is left. | The loss of the shard root. **Environment action.** | Yes: `ShardRootGrainBulkLoadGraftTests.A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided`. |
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

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A row on its way.** After the leaf has narrowed and before its rows are in the new leaf, a read of
  such a key finds nothing. If the append breaks off there, that lasts until the next operation of the
  shard completes the graft. The two properties about reads leave these rows out.
  Production symbols: `ShardRootGrain.RelocateStrandedRowsAsync`.
- **A new half that divides all the same.** A leaf that gets no clear answer from the one before it divides after
  ten minutes, and one on v10.6.0 does not ask. [`ResumedDivision`](ResumedDivisionRefinement.md) has what follows.
  Production symbols: `BPlusLeafGrain.IsDonorStillDividingAsync`, `BPlusLeafGrain.DonorDivisionWaitLimit`, `BPlusLeafGrain.HandOnAsync`.
- **A damaged chain.** One that turns back or runs in a circle is not in the model, nor are the limits of the walk
  along it. A leaf also keeps rows above its range if the next leaf does not begin where it ends; in a whole
  chain that does not happen, so the model has no such question.
  Production symbols: `BPlusLeafGrain.DropRowsAboveRangeAsync`.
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
  attaches, and a division between the two calls goes unseen. `OldLeafCannotRefuse` shows it.
  Production symbols: `ShardRootGrain.AttachBulkGraftAsync`.
- **A leaf that cannot drain in time.** It then links the new leaf without narrowing. The model has no such
  step. [`WalBulkSwitch`](../wal/BulkSwitchRefinement.md) has it, for the log positions.
  Production symbols: `BPlusLeafGrain.NarrowHighKeyAsync`.
- **A new leaf that divides before it is attached.** The model takes for granted that it does not, and
  `DividesBeforeItIsAttached` shows what follows if it does: the parent takes the half of a leaf that is not
  in the tree. By reading, production can get there if an append breaks off after it has made its leaves,
  one of them is over its byte limit, and nothing completes the append for about a minute. Not fixed (#7095).
  The rule that a new half waits for the leaf that made it does not help: the first new leaf is born without a
  leaf before it, and the leaf before each other one ends where that one begins, which counts as an ended division.
  If a new leaf waited until it is attached, the model would describe the repair as it is.
  Production symbols: `ShardRootGrain.LinkLeafSplitFromCaptureAsync`, `BPlusLeafGrain.TrySplitForByteOverflowAsync`, `BPlusLeafGrain.IsDonorStillDividingAsync`.
- **What a division does inside.** It begins, bears its new half and ends, each in one step. The rows move in
  two parts, at the birth and at the end, and a read finds a moved row in the new half. How it does is
  [`DivisionReads`](DivisionReadsRefinement.md)'s subject.
  Production symbols: `BPlusLeafGrain.CompleteSplitAsync`.
- **Values, bytes and the log.** Every key is written once, so an entry of the append that overwrites a
  newer value is not looked at. Which leaf exceeds its byte limit is not modelled either: any leaf can
  divide. The positions in the log are `WalBulkSwitch`'s subject.
  Production symbols: `ShardRootGrain.FillRightmostLeafAsync`.
- **The other append's entries.** Another append that completes the graft goes on with entries of its own.
  The model leaves those out.
  Production symbols: `ShardRootGrain.BulkAppendAsync`.
- **The instance is small.** Five keys, one new leaf, one client write, two divisions and two attempts that
  break off, under one parent.
  No production symbol: the gap bounds the checked instance.
