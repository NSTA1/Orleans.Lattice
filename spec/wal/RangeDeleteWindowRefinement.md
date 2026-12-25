# Refinement note: a range-delete window to production

This note maps [`WalRangeDeleteWindow.tla`](WalRangeDeleteWindow.tla) to Orleans.Lattice as it
exists in code. It is a documented mapping, not a refinement proof: the gates check its
names, detectors and coverage, and none checks its claims.

Before #6941 every range delete opened a token on every shard and closed it there: two marker
writes for each shard and delete. A burst of deletes now shares one token, the window's, over
the whole key range. The fence's own row holds each delete under it, with its range and its
close. A shard root that is asked by a leaf reads its own marker and then the fence's row, and
replaces the window's token by the deletes that overlap the leaf.

[`WalHandOffFence.tla`](WalHandOffFence.tla) checks the bound for one marker. This module
checks the same bound, `WalHandOffFence`'s own `HandOffBound`, over the view that the two rows
give together. It has two shards, the second of which may join while a window is open, two
range deletes, one log partition, and a fence that a silo of an older build may take over: such
a fence sees the window's token as an ordinary intent, and its next write drops the window.

Two variants cover the older build. `OldFence` has one take-over by either build.
`OldFenceAndBack` has two, so the new build can meet a row the old one has rewritten.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `next`, `author` | The offsets of one log partition, and the delete whose stamped record each holds. | The `WalShardGrain` allocator. |
| `entry` | The log shard's entry for the tree's range deletes. | The claimed generation that `WalShardGrain` checks a stamp against. |
| `map` | The tree's shards. | The tree's `ShardMap`. |
| `gen` | The range-delete generation. | `TreeRangeDeleteFenceState.Generation`. |
| `int`, `ishard` | Each intent's state, and the shards it names. | `TreeRangeDeleteFenceState.Intents` and `TreeRangeDeleteIntent.Shards`. |
| `win`, `wdel`, `wcl`, `whead`, `wend` | The window: its token, the deletes open under it, those being closed, the heads recorded, and whether it is closing. | `TreeRangeDeleteWindow.IntentId`, `TreeRangeDeleteWindow.Deletes`, `TreeRangeDeleteWindow.Closes`, `TreeRangeDeleteWindow.CompactedHeads` and `TreeRangeDeleteWindow.Closing`. |
| `ver`, `takes` | The build of the fence's activation, and the take-overs so far. | The silo that hosts `TreeRangeDeleteFenceGrain`. |
| `conf` | The shards on which this activation has itself opened the window's token. | `TreeRangeDeleteFenceGrain._windowShards`. |
| `ihead` | The head that an ordinary intent's close records. | The heads `TreeRangeDeleteFenceGrain.ClaimEverywhereAsync` returns. |
| `tok`, `shut`, `shead` | A shard's marker row: its open tokens, those recorded closed, and the heads by range. | `ShardHandOffState`, changed by `HandOffMarkerCore`. |
| `dst`, `list`, `wst`, `stamp` | Each delete: its state, its shards, its walk's append and the generation that carries. | A `LatticeGrain.DeleteRangeAsync` pass and the walk in `ShardRootGrain`. |
| `rst`, `rd`, `rbad` | A leaf's view read between its two rows, and whether a finished one let the leaf past a record. | `ShardRootGrain.GetLiveAdvanceViewAsync` in progress. The last is a ghost. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `MapGrows` | A shard joins the tree. | A split or a reshard publishes the map. **Environment action.** | Yes: `TreeRangeDeleteFenceGrainTests.A_delete_that_reaches_a_shard_added_during_the_burst_opens_the_token_there_and_records_the_shard`. |
| `RecordDelete` | One row write records the delete, its shards, and a new window with its token's intent if none is open. | `TreeRangeDeleteFenceGrain.OpenIntentAsync` and `TreeRangeDeleteFenceGrain.OpenUnderWindowAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.A_burst_writes_one_marker_per_shard_and_records_each_delete_in_the_fences_row_only` and `TreeRangeDeleteFenceGrainTests.An_interrupted_window_close_is_finished_before_a_delete_opens_a_new_window`. |
| `OpenWindowOn` | The fence opens the token on a shard that this activation has not confirmed. | `TreeRangeDeleteFenceGrain.ConfirmWindowTokenAsync` and `ShardRootGrain.OpenHandOffMarkerAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.A_new_activation_confirms_the_token_on_every_shard_before_it_hands_out_a_generation`. |
| `LateOpen` | An open that was sent again arrives after the token was closed, and changes nothing. | `HandOffMarkerCore.Open` through `ShardRootGrain.OpenHandOffMarkerAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.An_idle_window_hands_its_ranged_closes_to_every_shard_and_a_late_open_of_its_token_changes_nothing`. |
| `HandOut` | Only then is the delete given the generation. | The return of `TreeRangeDeleteFenceGrain.OpenIntentAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.No_generation_is_handed_out_before_the_token_is_open_on_every_shard_of_the_delete`. |
| `CloseDeletes` | A coalesced close marks deletes closing and raises the generation in one write. | `TreeRangeDeleteFenceGrain.CloseDueIntentsAsync` and `TreeRangeDeleteFenceGrain.MarkClosingAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.A_close_marks_its_intent_closing_durably_before_its_first_re_claim`. |
| `RecordCloses` | It claims the generation and records the heads by range in the window, without a call to a shard. | `TreeRangeDeleteFenceGrain.CloseCoreAsync` and `HandOffMarkerCore.Close`. | Yes: `TreeRangeDeleteFenceGrainTests.A_close_under_the_window_calls_no_shard_and_records_its_heads_over_its_own_range`. |
| `EndWindow` | An idle window is marked closing. | `TreeRangeDeleteFenceGrain.CloseIdleWindowAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.An_open_delete_keeps_its_window_and_the_tokens_deadline_is_later_than_the_deletes`. |
| `HandOver` | One write of a shard's marker removes the token, records it closed and takes the ranged closes. | `TreeRangeDeleteFenceGrain.CloseWindowOnShardAsync`, `ShardRootGrain.CloseRangeDeleteWindowAsync` and `HandOffMarkerCore.CloseWindow`. | Yes: `TreeRangeDeleteFenceGrainTests.An_idle_window_hands_its_ranged_closes_to_every_shard_and_a_late_open_of_its_token_changes_nothing`. |
| `ForgetWindow` | The row forgets the window once every shard has them. | `TreeRangeDeleteFenceGrain.CloseWindowAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.An_interrupted_window_close_is_finished_before_a_delete_opens_a_new_window` and `TreeRangeDeleteFenceGrainTests.A_delete_after_a_window_ended_opens_a_new_token_on_every_shard`. |
| `OldOpen` | A fence of an older build records a delete as an intent of its own and drops the window. | v10.6.0's `OpenIntentAsync`, which this build no longer has. This build does the same, without the drop, in `TreeRangeDeleteFenceGrain.OpenOnOwnMarkersAsync`. | Yes: `HandOffMarkerRowRoundTripTests.A_fence_row_rewritten_by_the_v10_6_0_type_keeps_the_token_and_drops_the_window_so_it_holds`. |
| `OldOpenOn` | It opens that delete's token on a shard. | As above, with `ShardRootGrain.OpenHandOffMarkerAsync`. | Yes: `TreeRangeDeleteFenceIntegrationTests.A_range_delete_is_fenced_at_the_tree_and_closes_every_shard_marker_with_its_heads`. |
| `OldHandOut` | It gives the delete the generation once the token is open everywhere. | As above. | Yes: `TreeRangeDeleteFenceGrainTests.The_first_intent_is_handed_a_generation_claimed_at_every_partition`. |
| `PlainClose` | An intent that no window names is marked closing. | `TreeRangeDeleteFenceGrain.ReceiveReminder` and `TreeRangeDeleteFenceGrain.CloseIntentAsync`, over `TreeRangeDeleteFenceGrain.Deletes`. | Yes: `TreeRangeDeleteFenceGrainTests.The_deadline_sweep_never_closes_the_token_its_own_window_names` and `TreeRangeDeleteFenceGrainTests.A_token_no_window_names_is_an_ordinary_intent_closed_at_its_deadline_over_the_whole_range`. |
| `PlainClaim` | Its raised generation is claimed at the log. | `TreeRangeDeleteFenceGrain.ClaimEverywhereAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.A_close_whose_closing_mark_is_not_durable_claims_nothing_and_leaves_the_intent_open`. |
| `PlainCloseOn` | Its token is closed on one shard with the claim's heads. | `TreeRangeDeleteFenceGrain.CloseMarkersAsync` and `ShardRootGrain.CloseHandOffMarkerAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.Every_ended_intents_markers_close_with_the_same_heads_by_one_raise_and_one_claim_per_partition`. |
| `PlainForget` | The row forgets it once every shard has closed it. | `TreeRangeDeleteFenceGrain.CloseCoreAsync`. | Yes: `TreeRangeDeleteFenceGrainTests.An_intent_whose_marker_close_fails_stays_closing_and_a_tick_closes_it_at_the_same_generation`. |
| `TakeOver` | Another activation of the fence takes over, and all it knew from memory is gone. | A new `TreeRangeDeleteFenceGrain` activation; `TreeRangeDeleteFenceGrain.WriteRowAsync` also forgets it on an ETag conflict. **Environment action.** | Yes: `TreeRangeDeleteFenceGrainTests.An_etag_conflict_forgets_every_shard_the_activation_confirmed` and `TreeRangeDeleteFenceGrainTests.A_new_activation_confirms_the_token_on_every_shard_before_it_hands_out_a_generation`. |
| `WalkAllocates` | A walk's stamped record is given an offset. | `BPlusLeafGrain.DeleteRangeAndNextSiblingStampedAsync` appending under `WalRoutingStamp.ForTreeRangeDelete`. | Yes: `TreeRangeDeleteFenceIntegrationTests.A_range_delete_is_fenced_at_the_tree_and_closes_every_shard_marker_with_its_heads`. |
| `WalkRejected` | The log refuses a stamp that a close has overtaken. | `WalRoutingGenerationStaleException`. | Yes: `TreeRangeDeleteFenceIntegrationTests.A_walk_rejected_while_its_own_intent_is_open_re_stamps_with_the_current_generation`. |
| `WalkRestamps` | The walk goes on under the current generation if its own delete is still open. | `TreeRangeDeleteFenceGrain.GetOpenIntentGenerationAsync`, which looks under the window as well. | Yes: `TreeRangeDeleteFenceIntegrationTests.A_walk_rejected_while_its_own_intent_is_open_re_stamps_with_the_current_generation`. |
| `WalkUnstamped` | Otherwise it goes on unstamped. | `BPlusLeafGrain.DeleteRangeAndNextSiblingAsync`. | Yes: `TreeRangeDeleteFenceIntegrationTests.A_walk_whose_own_intent_closed_goes_on_unstamped_even_while_another_intent_is_open`. |
| `ReadShardRow` | A shard root that a leaf asks reads its own marker. | `ShardRootGrain.GetLiveAdvanceViewAsync` and `ShardRootGrain.GetHandOffMarkerAsync`. | Yes: `ShardRootRangeDeleteWindowTests.A_leaf_an_open_delete_overlaps_is_held_and_a_disjoint_one_is_not`. |
| `ReadFenceRow` | It then reads the fence's row, in a read that started after the question, and refines the token by it. | `ShardRootGrain.RefineByRangeDeleteWindowAsync`, `ShardRootGrain.ReadRangeDeleteFenceAsync` and `HandOffMarkerCore.RefineByWindow`. | Yes: `ShardRootRangeDeleteWindowTests.A_request_never_joins_a_fence_read_that_has_started_and_later_ones_share_the_next` and `ShardRootRangeDeleteWindowTests.A_row_that_does_not_name_the_open_token_leaves_it_holding_every_leaf`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `HandOffBound` | When a leaf is told that nothing holds it, every range-delete record it must replay lies below the head it is given. | Yes: `ShardRootRangeDeleteWindowTests.The_heads_a_leaf_owes_are_the_maximum_of_both_rows_over_its_own_range` and `ShardRootRangeDeleteWindowTests.A_leaf_an_open_delete_overlaps_is_held_and_a_disjoint_one_is_not`. |
| `MarkerVisibleBeforeForeignAppend` | Every shard of a delete is held before a stamped record of that delete can be appended. | Yes: `TreeRangeDeleteFenceGrainTests.No_generation_is_handed_out_before_the_token_is_open_on_every_shard_of_the_delete`. |
| `OpenTokenIsRecorded` | The fence's row names every open token and the shard it is open on, so a fence of either build closes it and no leaf is held for ever. | Yes: `TreeRangeDeleteFenceGrainTests.A_delete_that_reaches_a_shard_added_during_the_burst_opens_the_token_there_and_records_the_shard` and `TreeRangeDeleteFenceGrainTests.A_token_no_window_names_is_an_ordinary_intent_closed_at_its_deadline_over_the_whole_range`. |
| `ViewReadHonest` | Two rows read one after the other never let a leaf past a record that was there when it asked. | Yes: `ShardRootRangeDeleteWindowTests.A_request_never_joins_a_fence_read_that_has_started_and_later_ones_share_the_next`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A delete's later passes.** A range delete whose slots move walks their new owners in a
  later pass (#6962, #6963). Each pass opens an intent of its own under the same stamp
  (`LatticeGrain.DeleteRangeAsyncCore`), so here it is one more delete.
  `ShardOwnershipRangeDelete` checks which shards the passes reach. Pinned by
  `RangeDeleteStaleMapWindowIntegrationTests.A_later_pass_is_fenced_on_a_shard_new_to_the_window_before_it_walks_it`.
  A tombstone that a migration carries is not a range-delete record and takes no generation.
  Production symbols: `LatticeGrain.DeleteRangeAsyncCore`.
- **A delete holds the shards it names and no others.** A shard that joins after a delete was
  recorded is not held by it, as before the window. The delete's walk does not reach that shard
  either; a later pass does, under its own intent.
  Production symbols: `TreeRangeDeleteIntent.Shards`.
- **One walk, one partition.** One append stands for a delete's walk of every shard, there is
  one log partition, and a head is the allocator's. Production claims every partition and keeps
  a head for each.
  Production symbols: `TreeRangeDeleteFenceGrain.ClaimEverywhereAsync`.
- **A shard's marker row that is lost.** A shard whose row is restored from an older copy while
  a window is open is not opened again by later deletes of the same activation, which has it
  as confirmed (`TreeRangeDeleteFenceGrain._windowShards`). Before the window, the next delete
  repaired it. A row that is absent holds every leaf until it is initialised again.
  Production symbols: `TreeRangeDeleteFenceGrain._windowShards`.
- **Compaction and other hand-offs.** The model's window keeps every close. Production folds
  the oldest into `TreeRangeDeleteWindow.CompactedHeads`, over the whole range, which holds
  more. Bulk switches and purges are not modelled. Pinned by
  `TreeRangeDeleteFenceGrainTests.A_close_the_window_no_longer_retains_still_binds_the_leaves_it_overlapped`,
  `ShardRootRangeDeleteWindowTests.A_bulk_switch_during_a_window_keeps_its_close_heads_apart_from_the_windows`
  and `TreeRangeDeleteFenceGrainTests.A_purge_during_a_window_drops_it_with_the_fences_row`.
  Production symbols: `TreeRangeDeleteWindow.CompactedHeads`.
- **One close at a time.** A close under the window does not begin while another has no heads yet. No mutation removes
  that: a delete that a second close leaves out stays recorded, and a later close takes it. This was checked in the base
  configuration only, since the variants then run out of generations.
  Production symbols: `TreeRangeDeleteFenceGrain.CloseDueIntentsAsync`.
- **An older shard root.** It knows no window and holds on any open token, which holds more
  than the refined view.
  Production symbols: `HandOffMarkerCore.IsHeldOpen`.
- **Safety only.** That a window's token outlives its deletes' deadlines, and that an idle
  window ends, are timers.
  Production symbols: `TreeRangeDeleteFenceGrain.WindowIdleTimeout`.
