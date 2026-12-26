# Refinement note: a counter that is increased beside a range delete, mapped to production

This note maps [`CounterRangeDelete.tla`](CounterRangeDelete.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A range delete gets its stamp at the router. A counter that is increased before the delete arrives is newer than it, and
one row holds the new amount and the old one. In v10.6.0 the leaf left such a row alone, and the delete was
successful: the counter showed 9 where 7 or 0 was right (#7033, `NobodyIsToldOfTheCounter`).

Now the leaf says which counters it has left alone, and the router deletes each with an ordinary delete. What the model
settles:

- **Nobody but the router starts that delete, and it goes to the shard the counter is on.** If a copy chose a stamp of its
  own (`CopyChoosesAStampOfItsOwn`), an increase that the counter's shard takes in between would be gone after the move.
- **A counter that began anew after the delete is not reported.** Otherwise (`CounterDeletedSinceIsReported`) a client that
  has seen the counter empty, and then its own increase, loses that increase.
- **A caller who has given up gets no more deletes** (`GoesOnAfterTheCaller`, `GivingUpGoesUnnoticed`).
- **A copy that arrives after the delete is not taken for one that came after it** (`CopyStandsOnADeleteItMissed`). In a merge
  of two shards the range delete visits the surviving one before the counter is there. The first version of the plan had
  this fault, and this model found it.

The variant `Merge` has a merge, the other configuration a split or a resize. The rules and the properties are the same.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `n`, `ts`, `last` | The increases so far, their stamps, and the newest stamp issued. | `LeafNodeState.Clock`. The model has one clock for all shards. |
| `row` | The counter's row on both shards. | The leaves' row caches. |
| `row[p].on`, `row[p].all` | The delete noted under the row, and the one that everything in it came after. | What `BPlusLeafGrain.NoteDeleteUnder` keeps, and `BPlusLeafGrain.StandsOnlyOn` where the two differ. |
| `serving` | The shard the map names as the counter's owner. | `ShardMap.Slots`. |
| `phase`, `stamp`, `walked` | The range delete, its stamp, and whether it has visited the owner. | `LatticeGrain.DeleteRangeAsyncCore`. |
| `left` | The shard that has reported a counter which is not deleted yet. | `RangeDeleteResult.NewerCrdtKeys` and `ShardRangeDeletePage.NewerCrdtKeys`. |
| `quit` | The router knows that nobody waits any more. | `LatticeGrain.RangeDeleteDeadline`. |
| `opened` | The leaves have opened again. | Modelling device: it bounds the openings. |
| `before`, `over`, `possible` | What clients know: what was there when the delete began and ended, and what fits all they have seen. | Ghosts, with no production counterpart. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Change` | A client increases the counter. On a deleted row the change notes the delete. | `BPlusLeafGrain.ApplyCrdtDeltaCoreAsync`, with `BPlusLeafGrain.DeleteUnder`. | Yes: `BPlusLeafGrainTests.A_range_delete_reports_a_counter_that_was_increased_ahead_of_it` and `BPlusLeafGrainTests.A_range_delete_says_nothing_of_a_counter_that_began_anew_after_it`. |
| `Read` | A client reads the counter. | `BPlusLeafGrain.GetAsync`. | Yes: `BPlusLeafGrainTests.A_range_delete_says_nothing_of_a_counter_that_began_anew_after_it`. |
| `Copy` | The other shard gets the counter's row, with the delete it stands on. | `BPlusLeafGrain.MergeManyAsync`, with `BPlusLeafGrain.NoteWhatACopyStandsOn`. | Yes: `BPlusLeafGrainTests.A_range_delete_reports_a_copy_that_came_after_it_and_holds_what_was_there_before` and `BPlusLeafGrainTests.A_range_delete_says_nothing_of_a_copy_that_began_anew_after_it`. |
| `Switch` | The map gives the counter to the other shard, which has all of it. | `ILatticeRegistry.ReassignSlotsAsync`. | Yes: `CounterBesideARangeDeleteIntegrationTests.An_increase_beside_a_range_delete_is_counted_without_what_was_deleted`. |
| `Begin` | The router stamps the range delete. | `LatticeGrain.IssueRangeDeleteStampAsync`. | Yes: `CounterBesideARangeDeleteIntegrationTests.An_increase_beside_a_range_delete_is_counted_without_what_was_deleted`. |
| `Visit(p)` | The range delete arrives at a shard. An older row goes, and a newer one is reported if it can hold what was there before. | `BPlusLeafGrain.DeleteRangeCoreAsync`, with `BPlusLeafGrain.OutlivesWithOlderAmounts`. | Yes: `BPlusLeafGrainTests.A_range_delete_reports_a_counter_that_was_increased_ahead_of_it`, `BPlusLeafGrainTests.A_range_delete_says_nothing_of_a_counter_that_began_anew_after_it` and `BPlusLeafGrainTests.A_range_delete_reports_a_copy_that_came_after_it_and_holds_what_was_there_before`. |
| `DeleteIt` | The router deletes the reported counter where it was reported. | `LatticeGrain.DeleteNewerCrdtKeysAsync`. | Yes: `LatticeGrainTests.DeleteRangeAsync_deletes_each_reported_counter_with_a_stamp_of_its_own` and `LatticeGrainTests.DeleteRangeAsync_leaves_a_reported_copy_to_the_shard_the_counter_is_on`. |
| `Refused` | That shard has given the counter away. The range delete visits its new shard. | `StaleShardRoutingException` in `LatticeGrain.DeleteNewerCrdtKeysAsync`. | Yes: `LatticeGrainTests.DeleteRangeAsync_visits_the_new_shard_of_a_reported_counter_that_has_moved`. |
| `Answer` | The range delete is successful, once no reported counter is left. | The end of `LatticeGrain.DeleteRangeAsyncCore`. | Yes: `LatticeGrainTests.DeleteRangeAsync_fails_when_a_reported_counter_cannot_be_deleted` and `CounterBesideARangeDeleteIntegrationTests.An_increase_beside_a_range_delete_is_counted_without_what_was_deleted`. |
| `GiveUp` | The caller has a timeout. | `LatticeGrain.RangeDeleteDeadline`. | Yes: `LatticeGrainTests.DeleteRangeAsync_deletes_no_reported_counter_for_a_caller_who_has_given_up`. |
| `Open` | The leaves open again. They know what was noted, from the log and the snapshot. | `BPlusLeafGrain.ReplayWalSinceCheckpointAsync`. | Yes: `BPlusLeafGrainTests.A_range_delete_says_nothing_of_a_counter_that_began_anew_after_it`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `TakesEffectOnce` | The delete removes everything there is at one moment while it runs, and that fits all that clients have read. | Yes: `BPlusLeafGrainTests.A_range_delete_says_nothing_of_a_counter_that_began_anew_after_it` and `CounterBesideARangeDeleteIntegrationTests.An_increase_beside_a_range_delete_is_counted_without_what_was_deleted`. |
| `DeletedAmountIsGone` | After a successful range delete nothing is left from before it. | Yes: `CounterBesideARangeDeleteIntegrationTests.An_increase_beside_a_range_delete_is_counted_without_what_was_deleted` and `BPlusLeafGrainTests.A_range_delete_reports_a_copy_that_came_after_it_and_holds_what_was_there_before`. |
| `LaterChangesStay` | An increase that comes after the delete's answer, or after its caller had a timeout, stays. | Yes: `LatticeGrainTests.DeleteRangeAsync_deletes_no_reported_counter_for_a_caller_who_has_given_up` and `LatticeGrainTests.DeleteRangeAsync_leaves_a_reported_copy_to_the_shard_the_counter_is_on`. |
| `OnlyAMergeHasMarks` | Without a merge, no row holds more than its noted delete says, so an opening forgets nothing. | Yes: `BPlusLeafGrainTests.A_range_delete_says_nothing_of_a_copy_that_began_anew_after_it`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A leaf that opens in the middle of a merge.** That a copy holds older amounts than its row's note says is known in memory
  only. If the range delete has visited the surviving shard, a newer copy arrives there, the leaf opens again, and the
  range delete comes a second time, it does not report the counter. The old amount stays, as in v10.6.0.
  `LeafOpensDuringAMerge` shows that sequence. A leaf that divides hands the knowledge on.
  Production symbols: `BPlusLeafGrain.NoteWhatACopyStandsOn`, `BPlusLeafGrain.StandsOnlyOn`.
- **The last call of a caller who has given up.** The router looks at the time before it sends its deletes. One that is on its
  way then can still land, as a delete that a client gave up on can. The model's delete is one step.
  Production symbols: `LatticeGrain.DeleteNewerCrdtKeysAsync`.
- **Deletes that ignore the report.** A range delete with a predicate leaves newer counters alone as before: by then they need
  not match any more. One whose stamp comes from outside, as from another region or with an idempotency key, can be
  a repeat of one that ended long ago. The increases since then have to stay. Pinned by
  `LatticeGrainTests.DeleteRangeAsync_deletes_no_reported_counter_under_a_stamp_from_outside_or_with_a_predicate`.
  Production symbols: `LatticeGrain.DeleteRangeAsyncCore`, `LatticeGrain.ApplyDeleteRangeCoreAsync`.
- **Silos of v10.6.0.** Its leaf and its shard report nothing, and its router ignores what they say. Either way the old amount
  stays, as it did before. The model has one version.
  Production symbols: `RangeDeleteResult`, `ShardRangeDeletePage`.
- **An increase that is being logged.** It is reported like one that has landed.
  [`WalDeleteOrder`](../wal/DeleteOrderRefinement.md) has the order of the records. Pinned by
  `BPlusLeafGrainTests.A_range_delete_reports_a_counter_with_an_increase_that_is_being_logged`.
  Production symbols: `BPlusLeafGrain.IsNewerChangeBeingLogged`.
- **Copies.** How a copy is joined with its row, how deletes reach it, and copies that do not name their delete are subjects of
  [`ShardOwnershipCounterBase`](RefinementCounterBase.md). Here the counter moves once, and has one copy.
  Production symbols: `BPlusLeafGrain.MergeManyAsync`.
- **Clocks.** All shards share one. In production the surviving shard's clock can be ahead, which is why the router does not
  delete a copy there. Pinned by `LatticeGrainTests.DeleteRangeAsync_leaves_a_reported_copy_to_the_shard_the_counter_is_on`.
  Production symbols: `LatticeGrain.DeleteNewerCrdtKeysAsync`.
- **The instance is small.** One counter, four increases and one range delete.
  No production symbol: the gap bounds the checked instance.
