# Refinement note: what a bulk load that breaks off leaves behind

This note maps [`BulkLoadParts.tla`](BulkLoadParts.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A bulk load makes its leaves and their parents, and then publishes them as the shard's tree. In v10.6.0
nothing named them before that. If the load broke off and was not made again, they stayed in storage, and
each leaf held the log of the whole tree back (#7139, `LoadLeavesNoNote`, `BrokenLoadIsNeverCleared`).

Now the load notes itself in the shard's row before it makes the first leaf. The write that publishes the
tree takes the note away. A note that stays names what has to be cleared: about ten minutes later, or by a
purge at once.

**A write goes into a shown tree only once the row names it** (#7145, `WriteEntersAnUnstoredTree`). A load shows its
new root in memory before the row is stored. In v10.6.0 a write could be confirmed in it at that moment. If the
silo then stopped, or the row was never stored, no later activation found that tree, and the write was gone.
Now a call that meets such a tree waits for the row, or stores it itself, or fails. The model found nothing
here; the cluster test did.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `root` | The root in the shard's row. | `ShardRootState.RootNodeId`, as stored. |
| `note` | The note of the load. | `ShardRootState.BulkLoadsBegun`, as stored. |
| `shown` | The root that calls see. | `ShardRootState.RootNodeId`, in memory. |
| `job` | What the shard's turn does. | Not applicable: a modelling device for the serial turns of `ShardRootGrain`. |
| `made` | The leaves and the parent that exist. | The rows of `BPlusLeafGrain` and `BPlusInternalGrain` with the ids of the load. |
| `inFirst`, `inLoaded` | Which tree has the write. | The rows of the leaves. |
| `purged` | The shard has been purged. | `ShardRootState.IsPurged`. |
| `wrote`, `attempts`, `crashes` | What was acknowledged, and the bounds. | Not applicable: a ghost and the bounds of the model. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Begin` | The load notes itself, before its first leaf. | `ShardRootGrain.NoteBulkLoadBegunAsync`. | Yes: `AbandonedBulkLoadIntegrationTests.Parts_of_a_load_that_is_never_repeated_are_cleared`. |
| `Make` | It makes a leaf, or the parent when all leaves are there. | `ShardRootGrain.SeedBulkLoadLeavesAsync` and `ShardRootGrain.BuildBulkLoadRootAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.BulkLoad_initializes_each_internal_node_and_its_tree_binding_in_one_call`. |
| `Publish` | It shows the new tree, which takes over the rows of the first leaf. | `ShardRootGrain.PublishBulkLoadRoot`, then `ShardRootGrain.RetireReplacedRootAsync`. | Yes: `ShardRootGrainBulkLoadGraftTests.A_bulk_load_merges_the_rows_a_batch_write_stored_on_the_replaced_root_then_clears_it`. |
| `Store` | The row gets the new root and loses the note, in one write. | `ShardRootGrain.WriteShardStateAsync` after `ShardRootGrain.ForgetPublishedBulkLoad`. | Yes: `AbandonedBulkLoadIntegrationTests.A_load_that_is_made_again_is_complete`. |
| `BreaksOff` | A step of the load fails. | Not applicable: a fault, with no production step. | Yes: `AbandonedBulkLoadIntegrationTests.Parts_of_a_load_that_is_never_repeated_are_cleared`. |
| `Crash` | The silo stops at any moment. | Not applicable: a fault, with no production step. | Yes: `AbandonedBulkLoadIntegrationTests.A_write_is_confirmed_in_a_shown_tree_only_once_the_row_names_it`. |
| `FirstLeaf` | The first call of a shard without a root makes its first leaf. | `ShardRootGrain.EnsureRootAsync`. | Yes: `AbandonedBulkLoadIntegrationTests.A_write_is_confirmed_in_a_shown_tree_only_once_the_row_names_it`. |
| `Write` | A write is confirmed in the tree that calls see, once the row names it. | `ShardRootGrain.PrepareForOperationAsync` with `ShardRootGrain.StoreShownRootAsync`. | Yes: `AbandonedBulkLoadIntegrationTests.A_write_is_confirmed_in_a_shown_tree_only_once_the_row_names_it`. |
| `ClearBegins` | The shard root turns to a load that broke off. | `ShardRootGrain.ClearPartsOfAbandonedLoadsAsync`. | Yes: `AbandonedBulkLoadIntegrationTests.Parts_of_a_load_that_is_never_repeated_are_cleared`. |
| `ClearPart` | It clears a leaf or a parent. | `ShardRootGrain.ClearLoadPartAsync`. | Yes: `AbandonedBulkLoadIntegrationTests.Parts_of_a_load_that_is_never_repeated_are_cleared`. |
| `ClearEnds` | When all are cleared, the note goes. | `ShardRootGrain.ClearPartsOfAbandonedLoadsAsync`. | Yes: `AbandonedBulkLoadIntegrationTests.Parts_of_a_load_that_is_never_repeated_are_cleared`. |
| `Purge` | A purge clears the tree and what the note names. | `ShardRootGrain.PurgeAsync`, with `ShardRootGrain.ClearPartsOfBulkLoadsForPurgeAsync`. | Yes: `AbandonedBulkLoadIntegrationTests.A_purge_clears_the_parts_of_a_load_that_broke_off`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `TreeIsWhole` | A published tree has all its leaves and parents. | Yes: `AbandonedBulkLoadIntegrationTests.A_load_that_is_made_again_is_complete`. |
| `EveryPartIsNamed` | The shard's row names every leaf and parent that a load has made. | Yes: `AbandonedBulkLoadIntegrationTests.A_purge_clears_the_parts_of_a_load_that_broke_off`. |
| `WriteStays` | A confirmed write is found by the next activation of the shard. | Yes: `AbandonedBulkLoadIntegrationTests.A_write_is_confirmed_in_a_shown_tree_only_once_the_row_names_it`. |
| `WriteIsShown` | The loaded tree shows what was written before and beside the load. | Yes: `ShardRootGrainBulkLoadGraftTests.A_bulk_load_merges_the_rows_a_batch_write_stored_on_the_replaced_root_then_clears_it`. |
| `PurgeLeavesNothing` | A purge leaves nothing of a load. | Yes: `AbandonedBulkLoadIntegrationTests.A_purge_clears_the_parts_of_a_load_that_broke_off`. |
| `NothingIsLeftOver` | What a load has made is the tree or goes. | Yes: `AbandonedBulkLoadIntegrationTests.Parts_of_a_load_that_is_never_repeated_are_cleared`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **Keys that move.** The model has one shard, and it keeps its keys. In production a split, merge, reshard or
  resize can end between the caller's look at the shard map and its call (#7153). The shard then refuses the call before it
  stores anything, and the caller sends the keys to where they are now. No step of a move runs between the steps of
  a load, because both are serial turns of the shard. A load also passes its rows on to the copy that an online
  resize makes, and is sent to a restored copy in full, where a newer row stays. Tests check this, no model:
  `BulkLoadBesideAMoveIntegrationTests`.
  Production symbols: `ShardRootGrain.ThrowIfBulkKeysMoved`, `BulkParts.SendAsync`.
- **A shard that nobody calls.** It is not active, so it clears nothing until the next call, or a purge.
  No production symbol: the gap is a limit of the repair.
- **Several loads.** The row can note more than one, and the shard clears one after the other.
  Production symbols: `ShardRootState.BulkLoadsBegun`.
- **A load with an id that was used before.** Its first leaf can be the shard's root then. The code asks the tree
  about every leaf before it clears it.
  Production symbols: `ShardRootGrain.IsInTreeAsync`.
- **The hand-off marker of a load.** A load into a shard that has a root opens one. It and the fence that
  closes it are in `WalBulkSwitch` and `HandOffFence`.
  No production symbol: the gap points to other modules.
- **Mixed versions.** A silo on v10.6.0 that writes the shard's row drops the note. The parts then stay, as
  on that version.
  Production symbols: `ShardRootState.BulkLoadsBegun`.
