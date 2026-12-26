# Refinement note: a fold beside a dividing leaf, mapped to production

This note maps [`FoldComparison.tla`](FoldComparison.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

The last step of a fold deletes what the survivor still holds and the donor has not: old copies of keys whose delete the
donor has removed already (#5130). [`ShardOwnershipFold`](RefinementFold.md) checks that for a shard without
leaves. This module gives the donor a leaf that can divide at any moment. Such a leaf declares its old
range, while some of its rows are on its new leaf, and the parent does not know that leaf yet. The fold took the
declared range for what the leaf's answer covers, and asked only the leaf that the parent named
(`DividingLeafIsNotNoticed`). It deleted acknowledged keys (#7098, found by a test; never released).

Each rule of the repair has a reason of its own:

- **The comparison goes no further than to where the next leaf begins.** Otherwise (`ComparesToTheDeclaredEnd`) a key is
  compared before it is copied. A range delete that is older than the donor's row, and lands on the survivor in
  between, refuses the copy, and nobody notes it. The donor's row is gone.
- **The last copy notes a leaf's prepares before it reads its rows.** The survivor can have the value of a batch while the
  donor still holds the prepare. A division leaves the prepare on the old leaf, so a question that begins at the new one
  finds nothing (`PreparesAreAskedForLater`). That was the first repair's fault, found in a review; the first version of
  this model moved the prepare with the rows and could not show it.
- **The question follows the chain to the leaf that covers the key.** Otherwise (`AsksOnlyTheLeafTheParentNames`) a key
  whose delete is forgotten stays, if the parent does not know the new leaf yet.
- **The newest row of both halves counts.** While a leaf divides, the new half can have a newer delete than the old one's
  row. If the survivor has a row that it wrote itself, that one refuses the delete, and the question brings it over
  (`FirstHalfAnswers`, `FirstCopyCounts`).
- **What is collected is sent before a key comes a second time** (#7104). While a leaf divides, a write can land on the old
  half after the key's older row has gone to the new one. Production collects the rows of several leaves in one
  batch. Otherwise (`LaterRowReplacesTheFirst`) the older row replaces the newer one there, and the acknowledged write is
  gone with the donor. v10.6.0 does that as well.
- **In doubt the key stays** (`DoubtMeansDeleted`, `OldTombstoneCountsInDoubt`). That is for a chain that is damaged.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `rows`, `gone` | The version that each of the donor's two leaves holds, and which are deletes. | The donor leaves' row caches. |
| `prep` | The keys with the prepare of an undecided batch, all on the old leaf. | The old leaf's pending mutations, `LeafPendingMutationsPage`. |
| `truth` | The newest version the donor has stored. | Modelling device: what the properties compare with. |
| `div` | The division of the donor's leaf. | `LeafNodeState.SplitInFlight` and `LeafNodeState.HighKeyExclusive`. |
| `surv` | The survivor's row. | The survivor leaves' row caches. |
| `cur`, `page` | Where the last copy is, and the last leaf it has read. | The walk of `TreeShardConsolidationGrain.DrainPassAsync`, and `LeafDeltaPage`. |
| `noted`, `held` | The prepares that the last copy has noted. | `TreeShardConsolidationGrain.SurvivorComparison.AddPreparesAsync`. |
| `batch` | The rows that are collected and not sent yet. | The `batch` of `TreeShardConsolidationGrain.DrainPassAsync`. |
| `copied` | For a row that the survivor wrote itself, the newest version that the copy has read. | The newest stamp per key that `TreeShardConsolidationGrain.SurvivorComparison` keeps. |
| `upTo`, `cand`, `refused` | How far the shards are compared, the keys to delete, and the tombstones noted. | `TreeShardConsolidationGrain.SurvivorComparison` with its `RefusedImports`. |
| `ask` | The question to the donor. | `TreeShardConsolidationGrain.DonorLookup`. |
| `late` | Range deletes that have landed late. | Modelling device: it bounds the environment. |
| `retired` | The donor has retired. | `TreeShardConsolidationGrain.RetireDonorAsync`. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Divide` | A leaf of the donor begins to divide. The new leaf is linked and says from its birth where it begins. | The first part of `BPlusLeafGrain.CompleteSplitAsync`, with `BPlusLeafGrain.InitializeSiblingAsync`. **Environment action.** | Yes: `TreeShardConsolidationGrainTests.Swap_keeps_the_keys_of_a_donor_leaf_that_starts_to_divide_during_the_last_copy`. |
| `MoveRow(k)` | A row goes to the new leaf, which keeps the newer version. | The transfer in `BPlusLeafGrain.CompleteSplitAsync`. **Environment action.** | Yes: `TreeShardConsolidationGrainTests.Swap_keeps_every_key_of_a_donor_leaf_that_is_dividing`. |
| `EndDivision` | The leaf ends at the split key. A prepare stays with it. | The last part of `BPlusLeafGrain.CompleteSplitAsync`. **Environment action.** | Yes: `TreeShardConsolidationGrainTests.Swap_keeps_the_keys_of_a_new_leaf_the_parent_does_not_know` and `TreeShardConsolidationGrainTests.Swap_sees_a_prepare_that_stayed_on_the_donor_leaf_its_key_has_left`. |
| `Commit(k)` | A batch commits. Its value is stored on the leaf that has the key now, and then the prepare goes. | `BPlusLeafGrain.ApplyTxTerminalAsync`. **Environment action.** | Yes: `TreeShardConsolidationGrainTests.Swap_sees_a_prepare_that_stayed_on_the_donor_leaf_its_key_has_left`. |
| `LateRangeDelete(k)` | A range delete that is older than the donor's row lands on the survivor. | `BPlusLeafGrain.DeleteRangeAsync` on a leaf of the survivor. **Environment action.** | Yes: `TreeShardConsolidationGrainTests.Swap_gives_a_newer_row_back_that_a_late_range_delete_refused_beside_a_dividing_donor_leaf` and `TreeShardConsolidationGrainTests.Swap_gives_the_survivor_back_only_rows_newer_than_its_own_tombstones`. |
| `NotePrepares` | The last copy notes the prepares of the old leaf. | `TreeShardConsolidationGrain.SurvivorComparison.AddPreparesAsync` in `TreeShardConsolidationGrain.DrainPassAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_sees_a_prepare_that_stayed_on_the_donor_leaf_its_key_has_left`. |
| `ReadLeaf` | The last copy reads a leaf of the donor and collects its rows. If a key is collected already, that batch is sent first. | `TreeShardConsolidationGrain.DrainPassAsync`. | Yes: `TreeShardConsolidationGrainTests.Drain_sends_both_rows_when_both_halves_of_a_dividing_donor_leaf_hold_the_key` and `TreeShardConsolidationGrainTests.Swap_keeps_every_key_of_a_donor_leaf_that_is_dividing`. |
| `SendBatch` | The collected rows are sent to the survivor: when the batch is full, before a comparison and at the end. | The calls of `ShardRootGrain.MergeManyAsync` in `TreeShardConsolidationGrain.DrainPassAsync`. | Yes: `TreeShardConsolidationGrainTests.Drain_sends_both_rows_when_both_halves_of_a_dividing_donor_leaf_hold_the_key`. |
| `CompareEarly` | With enough rows waiting, the survivor's rows are compared, up to where the next leaf begins. | `TreeShardConsolidationGrain.SurvivorComparison.CompareAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_gives_a_newer_row_back_that_a_late_range_delete_refused_beside_a_dividing_donor_leaf` and `TreeShardConsolidationGrainTests.Swap_keeps_the_keys_of_a_donor_leaf_that_starts_to_divide_during_the_last_copy`. |
| `CompareRest` | The rest is compared once the last leaf is copied. | `TreeShardConsolidationGrain.SurvivorComparison.CompleteAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_still_tombstones_a_reaped_key_in_the_range_of_a_dividing_donor_leaf`. |
| `AskParent(k, l)` | The donor is asked for a key that is to be deleted. The parent names a leaf: after the division the old one or the new one. | The first part of `TreeShardConsolidationGrain.DonorLookup.FindAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_keeps_the_keys_of_a_new_leaf_the_parent_does_not_know`. |
| `ReadForKey` | The leaf is read, and the next one if that begins at the key or before. The key is deleted if one of them covers it, none has a live row for it, and no prepare was noted. | The rest of `TreeShardConsolidationGrain.DonorLookup.FindAsync`, with `TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_takes_the_newest_row_when_both_halves_of_a_dividing_donor_leaf_hold_the_key`, `TreeShardConsolidationGrainTests.Swap_keeps_every_key_of_a_donor_leaf_that_is_dividing`, `TreeShardConsolidationGrainTests.Swap_sees_a_prepare_that_stayed_on_the_donor_leaf_its_key_has_left` and `TreeShardConsolidationGrainTests.Swap_still_tombstones_a_reaped_key_in_the_range_of_a_dividing_donor_leaf`. |
| `Retire` | The donor's rows that a noted tombstone refused are given back, and the donor retires. | `TreeShardConsolidationGrain.RestoreRowsWrittenAfterARangeDeleteAsync` and `TreeShardConsolidationGrain.RetireDonorAsync`. | Yes: `TreeShardConsolidationGrainTests.Swap_gives_a_newer_row_back_that_a_late_range_delete_refused_beside_a_dividing_donor_leaf` and `TreeShardConsolidationGrainTests.Swap_gives_the_survivor_back_only_rows_newer_than_its_own_tombstones`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `NoLiveKeyIsDeleted` | The fold deletes no key that the donor holds a row or a prepare for. | Yes: `TreeShardConsolidationGrainTests.Swap_keeps_every_key_of_a_donor_leaf_that_is_dividing`, `TreeShardConsolidationGrainTests.Swap_keeps_the_keys_of_a_new_leaf_the_parent_does_not_know`, `TreeShardConsolidationGrainTests.Swap_sees_a_prepare_that_stayed_on_the_donor_leaf_its_key_has_left` and `TreeShardConsolidationGrainTests.Swap_keeps_a_key_when_the_donors_chain_does_not_say_where_it_is`. |
| `EveryRowArrives` | When the donor retires, the survivor has each of its rows. | Yes: `TreeShardConsolidationGrainTests.Drain_sends_both_rows_when_both_halves_of_a_dividing_donor_leaf_hold_the_key`, `TreeShardConsolidationGrainTests.Swap_takes_the_newest_row_when_both_halves_of_a_dividing_donor_leaf_hold_the_key`, `TreeShardConsolidationGrainTests.Swap_gives_a_newer_row_back_that_a_late_range_delete_refused_beside_a_dividing_donor_leaf` and `FoldOfADividingLeafIntegrationTests.Merge_of_a_shard_with_a_dividing_leaf_loses_no_key`. |
| `ForgottenKeysGo` | The survivor's old copy of a key goes if the donor has deleted the key and forgotten the delete. | Yes: `TreeShardConsolidationGrainTests.Swap_still_tombstones_a_reaped_key_in_the_range_of_a_dividing_donor_leaf`. |
| `MergeEnds` | The fold ends. | Yes: `TreeShardConsolidationGrainTests.Swap_keeps_every_key_of_a_donor_leaf_that_is_dividing`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **A key kept in doubt stays for good.** If the donor's chain does not lead to the leaf that covers a key, the key is
  kept. Nobody asks again, and once the map has changed the survivor owns it. If the donor had in fact deleted it, a
  deleted key can be read again, as before #5130 was fixed. That takes a chain that v10.6.0 has damaged. The configuration `Gap` has such a chain. It checks that no live key is deleted, and leaves
  out `ForgottenKeysGo` and `EveryRowArrives`, which do not hold there: the copy does not find the leaf behind the
  gap either.
  Production symbols: `TreeShardConsolidationGrain.DonorLookup`, `TreeShardConsolidationGrain.DrainPassAsync`.
- **A leaf that does not say where it begins.** Bulk loads and appends of old releases have made such leaves. If the next
  leaf is one, production takes it to begin after the key, so the answer of the leaf before it counts. A comparison
  then goes to where that leaf ends, and waits for more rows if it does not say that either. In the model every leaf says where it begins, as one born by a division does. Pinned by
  `TreeShardConsolidationGrainTests.Swap_tombstones_only_a_reaped_key_when_the_donors_leaves_do_not_say_where_they_begin`.
  Production symbols: `TreeShardConsolidationGrain.DonorLookup`, `TreeShardConsolidationGrain.SurvivorComparison`.
- **The other copies.** The copy of a shard split, of a resize and of a snapshot collects rows in the same way, and follows the
  same rule: what is collected is sent before a key comes a second time. An offline resize loads the newer row and merges
  the other one afterwards. No model has these copies beside a dividing leaf (#7104). Pinned by
  `TreeShardSplitGrainBoundedDrainTests.Drain_sends_both_rows_when_two_leaves_hold_the_key` and
  `TreeSnapshotGrainTests.Copy_keeps_the_newer_row_when_both_halves_of_a_dividing_leaf_hold_the_key`.
  Production symbols: `TreeShardSplitGrain`, `TreeSnapshotGrain`.
- **A row is given back in one step.** Production reads the donor's leaves again for that, and collects the rows as the copy
  does. Pinned by
  `TreeShardConsolidationGrainTests.Swap_gives_back_both_rows_when_both_halves_of_a_dividing_donor_leaf_hold_the_key`.
  Production symbols: `TreeShardConsolidationGrain.RestoreRowsWrittenAfterARangeDeleteAsync`.
- **The survivor has no leaves.** Its leaves can divide as well. The comparison then reads a leaf together with its new leaf,
  because an old copy on the new one can have refused the donor's newer row.
  `TreeShardConsolidationGrainTests.Swap_gives_a_newer_row_back_that_the_new_leaf_of_a_dividing_survivor_leaf_refused` checks that.
  Production symbols: `TreeShardConsolidationGrain.SurvivorComparison`.
- **The comparison forgets nothing it has copied.** Production keeps the key, the stamp and whether it is a delete of each
  row it has copied, and drops them once their range is compared. The model's survivor knows what was copied.
  Production symbols: `TreeShardConsolidationGrain.SurvivorComparison`.
- **The new leaf has no prepare.** Production notes the prepares of every leaf, each before that leaf's rows. The donor is
  frozen and takes none any more, so here only the old leaf has one.
  Production symbols: `BPlusLeafGrain.GetPendingMutationsForSlotsAsync`.
- **A commit is one step.** In production the value is stored on the new leaf first, and then the prepare leaves the old
  one. A reader that takes the prepares before the rows sees one of the two.
  Production symbols: `BPlusLeafGrain.ApplyTxTerminalAsync`.
- **Which prepare protects which row.** The model's batch always has its value on the survivor. In production a prepare
  protects only a row that can be its value; an older one goes. That, an abort, and how a commit follows its slot are
  subjects of [`ShardOwnershipFold`](RefinementFold.md) and [`ShardOwnershipAdmission`](RefinementAdmission.md).
  Production symbols: `TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync`.
- **Every write has ended before the last copy.** Only batches commit while it runs. By reading, production does not wait for
  a write that had passed the donor's check before. Such a write is sent to the survivor as well, and its row there is
  too young to be deleted.
  Production symbols: `ShardRootGrain.EnterRejectPhaseAsync`, `TreeShardConsolidationGrain.ReapCutoffTicks`.
- **What the survivor wrote itself.** Such a stray row is in the model only for a key that the donor has deleted or does
  not have.
  Production symbols: `TreeShardConsolidationGrain.SurvivorComparison`.
- **Seals, the age of a row and the map.** Every row of the survivor is taken for old enough. The rest is in
  [`ShardOwnershipFold`](RefinementFold.md).
  Production symbols: `TreeShardConsolidationGrain.ReapCutoffTicks`.
- **A fold that starts over.** A last copy that is interrupted begins again from the donor's first leaf and forgets what it
  has noted. The model's copy runs through.
  Production symbols: `TreeShardConsolidationGrain.DrainToEndAtomicallyAsync`.
- **The instance is small.** Two keys, one leaf that divides once, and one late range delete.
  No production symbol: the gap bounds the checked instance.
