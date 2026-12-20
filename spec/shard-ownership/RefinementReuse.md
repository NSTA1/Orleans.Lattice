# Refinement note: ShardOwnershipReuse to production

This note maps the TLA+ specification in
[`ShardOwnershipReuse.tla`](ShardOwnershipReuse.tla) to Orleans.Lattice as it
exists in code. The module is a companion of `ShardOwnership`
([`Refinement.md`](Refinement.md)), which owns who serves a key across splits,
folds, reshards and resizes.

It is a **documented mapping, not a machine-checked refinement proof**. The
Detector column names the production test that goes red if the behaviour a row
abstracts regresses, and every named detector was shown red against a
production perturbation of the seam it covers; the log is in the pull request
that added the module.

## What this module is for

`ShardOwnership` purges only a resized tree's retired copy, and its tombstone
refuses a stale router for good (`Gone`). A purged tree's id can also be reused
(#3940): a write, or an explicit create, registers a new tree under the same
id, and because a reused id keeps its shards' grain ids, the first write of the
new tree lifts the purge tombstone of each shard it reaches. The routing tier
is a stateless worker whose activations each cache the routing pair they last
resolved, and nothing tells them about the purge, so a router can hold the
purged tree's map, or the default map it resolved while the id had no row, and
address the re-created tree's live shards by a map its registration does not
use (#6903). This module checks that every such router is refused by every
shard of the re-created tree:

- the registry marks a registration that re-creates a purged id, whichever path
  writes the row;
- every shard seeded under a marked row records its lineage, the re-created
  tree's incarnation;
- a router that resolved a marked row stamps its lineage on every routed call,
  and a shard that recorded an incarnation refuses a routed call stamped with
  another, or carrying none, before it seeds or writes anything - adopting the
  stamp instead when the registry now names it.

## The base module models the intended design where production has an open defect

No defect in this module's territory is open. It was fixed before the module
was added, and its reproductions stay as standing regression checks:

- **A router of the purged tree served by the re-created tree** (#6903, fixed
  by the pull request that added this module). The re-created tree's shards
  admitted every routed call, so a router still holding the purged tree's map
  had writes acknowledged on shards the new map never reads: the base's
  `Refused` and `Write`. `UniqueOwnerReuseNoIncarnationCheck` and
  `NoKeyLostReuseShardAdmitsStaleRouter` reproduce production before the fix.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `reg` | The registry row of the tree id: its lineage, routing map and re-creation mark, or none | The `TreeRegistryEntry` the registry grain (`LatticeRegistryGrain`) holds for the id: `TreeRegistryEntry.Lineage`, its `ShardMap` (or the default map its `ShardCount` pins), and `TreeRegistryEntry.RecreatedAfterPurge`. `NoRow` is an id with no entry. |
| `nextLin` | The lineage the next registration or lineage move takes | The fresh `Guid` a new registration (`LatticeRegistryGrain.RegisterAsync`) or an alias move mints for `TreeRegistryEntry.Lineage`, abstracted as a counter so the bound is finite. |
| `purgedRecord` | The id's deletion record holds a completed purge | `ITreeDeletionGrain.HoldsCompletedPurgeAsync`, which the purge leaves set until the id is registered again and a lifecycle verb clears it. |
| `seeded[s]` | Shard `s` has a root under the current registration | `ShardRootState.RootNodeId` non-null on shard root `{treeId}/{s}`; the purge's tombstone (`ShardRootState.IsPurged`) has none. |
| `inc[s]` | The incarnation shard `s` recorded at its seed | `ShardRootState.IncarnationLineage`; `0` is `null`. |
| `data[s][k]` | Shard `s` holds an acknowledged write of key `k` | The key's row in a leaf of shard root `{treeId}/{s}`. |
| `acked[k]` | Ghost: a write of `k` was acknowledged since the last purge | `ILattice.SetAsync` returning to its caller. |
| `published` | Every routing pair a router may hold | The routing pair every `LatticeGrain` activation caches (`RoutingInfo`, with the incarnation `LatticeGrain.StampRoutedIncarnation` stamps), resolved from a registry row, or from no row as the default map. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write(p, k)` | A routed write through pair `p`, admitted by the shard `p` names for `k` | `LatticeGrain` resolving the shard by its cached `RoutingInfo` and stamping the pair's incarnation (`LatticeGrain.StampRoutedIncarnation`); the shard root admitting it in `ShardRootGrain.PrepareForOperationAsync`: a shard with no root records the row's incarnation at its seed (`ShardRootGrain.AdmitSeedIncarnation` in `ShardRootGrain.EnsureRootSlowAsync`), a seeded one admits the incarnation it recorded, and on a mismatch re-reads the registry and adopts the row's incarnation or, for a row asking for none, stops checking (`ShardRootGrain.ReconcileRoutedIncarnationAsync`). | Yes: `PurgeReuseStaleRoutingIntegrationTests.Writes_taken_by_a_router_holding_the_purged_trees_map_are_served_by_every_router`, `PurgeReuseStaleRoutingIntegrationTests.An_atomic_write_to_the_re_created_tree_is_served_by_every_router`, `TreeFenceRowPurgeIntegrationTests.A_purge_retires_every_fence_row_and_the_re_created_tree_starts_above_the_floor`, `ShardRootGrainPurgeTests.A_seeded_shard_refuses_a_router_of_another_incarnation_and_admits_its_own`, `ShardRootGrainPurgeTests.A_seeded_shard_adopts_the_incarnation_the_registry_names_now` and `ShardRootGrainPurgeTests.A_seeded_shard_stops_checking_once_the_registry_no_longer_asks_for_a_stamp`. |
| `Refuse(p, k)` | A routed call through pair `p` refused by the shard it names: nothing is seeded or written, and the router refreshes its pair | The shard root throwing `StaleShardRoutingException` from `ShardRootGrain.AdmitSeedIncarnation` before the seed, or from `ShardRootGrain.ReconcileRoutedIncarnationAsync`; `LatticeGrain` invalidating its routing pair and retrying, as after a split. A missing stamp is refused only while every silo stamps (`IRoutedIncarnationGate`). | Yes: `ShardRootGrainPurgeTests.A_router_of_another_incarnation_is_refused_before_the_re_seed` and `ShardRootGrainPurgeTests.An_unstamped_router_is_refused_while_every_silo_stamps_and_admitted_while_one_does_not`. |
| `Create(m)` | A registration of the unregistered id with map `m`, marked when the id's deletion record holds a completed purge | `LatticeRegistryGrain.RegisterAsync` and `LatticeRegistryGrain.RegisterAndGetEntryAsync`, both through `LatticeRegistryGrain.WriteNewRegistrationAsync`, which sets `TreeRegistryEntry.RecreatedAfterPurge` from `LatticeRegistryGrain.IsRecreationOfPurgedIdAsync`; an alias assignment's first row takes it the same way. A write's seed registers the default map (`ShardRootGrain.EnsureRootSlowAsync`). **Environment action:** a create or a write may come at any time. | Yes: `PurgeReuseStaleRoutingIntegrationTests.A_router_that_resolved_the_unregistered_id_is_re_routed_once_it_is_registered_with_another_shape` and `PurgeReuseStaleRoutingIntegrationTests.Writes_taken_by_a_router_holding_the_purged_trees_map_are_served_by_every_router`. |
| `Purge` | The purge: every shard keeps only its tombstone, the row is removed and the deletion record holds the completed purge; routers keep their pairs | `TreeDeletionGrain`'s purge walk, `ShardRootGrain.PurgeAsync` replacing the shard root's state with its tombstone (clearing `ShardRootState.IncarnationLineage` with everything else), and the registry entry's removal. **Environment action:** a purge may be requested at any time. | Yes: `ShardRootGrainPurgeTests.PurgeAsync_leaves_only_a_purge_tombstone` and `PurgeReuseStaleRoutingIntegrationTests.Writes_taken_by_a_router_holding_the_purged_trees_map_are_served_by_every_router`. |
| `LineageMove` | The row's lineage moves without a purge, keeping its map and mark | An alias set on the tree and removed again: `LatticeRegistryGrain.SetAliasAsync` and `LatticeRegistryGrain.RemoveAliasAsync` mint a new lineage, and the move's publication (`LatticeRegistryGrain.ExecuteAliasMoveAsync`) rewrites only the live row's routing fields and lineage, which keeps `TreeRegistryEntry.RecreatedAfterPurge`. **Environment action:** an alias may move at any time. | Yes: `TreeFenceRowPurgeIntegrationTests.A_live_re_created_trees_shard_root_reactivated_after_its_lineage_moved_runs_no_catch_up` and `ShardRootGrainPurgeTests.A_seeded_shard_adopts_the_incarnation_the_registry_names_now`. |
| `Stutter` | Quiescence | Not a protocol step: a stuttering successor once the bounds are spent. | Not applicable: not a protocol step, so there is no production behaviour to detect. |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `UniqueOwner` | A routing pair any `LatticeGrain` activation may hold, the purged tree's or the no-row default included, is either refused by the shard it names or names the key's owner under the re-created tree's registration. | Yes: `PurgeReuseStaleRoutingIntegrationTests.Writes_taken_by_a_router_holding_the_purged_trees_map_are_served_by_every_router`, `PurgeReuseStaleRoutingIntegrationTests.A_router_that_resolved_the_unregistered_id_is_re_routed_once_it_is_registered_with_another_shape` and `ShardRootGrainPurgeTests.A_seeded_shard_refuses_a_router_of_another_incarnation_and_admits_its_own`. |
| `NoKeyLost` | Every write acknowledged to a caller of the re-created tree is read back by a router that resolved its registration. | Yes: `PurgeReuseStaleRoutingIntegrationTests.Writes_taken_by_a_router_holding_the_purged_trees_map_are_served_by_every_router` and `PurgeReuseStaleRoutingIntegrationTests.A_router_that_resolved_the_unregistered_id_is_re_routed_once_it_is_registered_with_another_shape`. |
| `SeededInMap` | A refused routed call seeds nothing: no shard outside the registration's map is given a root, a lifted tombstone or a routing generation by it. | Yes: `ShardRootGrainPurgeTests.A_router_of_another_incarnation_is_refused_before_the_re_seed`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Over-approximation arguments

Each environment action is argued in its row. These modelling choices are worth
stating because they are easy to misread:

- **Routers.** As in `ShardOwnership`, a routing activation is not a variable:
  any pair the registry ever published, and the no-row default once the id has
  no row, may be used by any call at any time. That subsumes any number of
  activations, on any silo, of any age, which is exactly what a purge cannot
  reach.
- **The purge is one step.** Production's purge walks the shards and owes the
  registry entry's removal until its tail settles; a write in that window is
  refused with `LatticeTreePurgeSettlingException` (#5458) and is the base
  module's concern. Here the purge completes at once, which only lets a reuse
  start sooner.
- **A registration and the write that caused it.** A write to an unregistered
  id registers the default map and then admits or refuses itself; the module
  splits that into `Create` followed by `Write` or `Refuse`, which is a
  superset of the orders production produces.
- **Maps.** A map is any function from the two keys to the two shards, so a
  re-created tree may use any shape, including the purged tree's own; a
  different map stands for a different shard count or split history.

## Deliberate abstraction gaps

What the module does **not** cover, stated so that coverage of one part is not
read as coverage of another:

- **A rolling upgrade.** The module checks the cluster in which every silo
  stamps. While a silo of an older build is active the gate is closed and a
  routed call with no stamp is admitted as before #6903, so a router that
  resolved the purged tree's unmarked row is served; the mutation
  `UniqueOwnerReuseUnstampedRouterAdmitted` is that cluster.
  Production symbols: `IRoutedIncarnationGate`, `ClusterManifestRoutedIncarnationGate`.
- **A row that loses its mark.** An older build rewriting the row drops the
  mark it does not know; the shard then stops checking, as the routers that read
  the row stop stamping, rather than refusing every router. The module never
  drops the mark.
  Production symbols: `ShardRootGrain.ReconcileRoutedIncarnationAsync`.
- **Unrouted callers and coordinators.** A call with no routed logical id - a
  maintenance verb, an atomic-write saga's terminal, a split's or fold's
  migration - is never checked, and neither is a coordinator that takes a
  `RoutingInfo` from the routing tier and addresses shard roots itself. A saga's
  prepared writes go through the routing tier, so they are stamped and checked
  as any write.
  Production symbols: `AtomicWriteGrain`, `RoutingInfo`.
- **Splits, folds, reshards and resizes of the re-created tree.** They keep the
  lineage, so they never meet the incarnation check: a split target is seeded
  under the same marked row and records the same incarnation, and an aliased
  tree is routed to another physical copy whose shards never compare a stamp
  with the logical id. Who serves a key across them is `ShardOwnership`'s, whose
  `UniqueOwner` this module restates for the reuse.
  Production symbols: `RoutedIncarnation.Of`.
- **A pair resolved before the id's first registration.** The module starts
  from a registered tree, so the only no-row pairs are those resolved after a
  purge. An id never registered has no deletion record, so a registration of it
  is never marked.
  No production symbol: the gap bounds where the checked instance starts.
- **More than one of anything.** One tree, two shards, two keys and three
  lineages, enough for a purge and re-creation followed by either a second one
  or a lineage move.
  No production symbol: the gap bounds the checked instance; it is not a
  production mechanism.
- **Time.** No timers, retention windows or deadlines.
  No production symbol: the gap is the model's absence of time, not a production
  mechanism.

## Territory owned by other open issues

No open issue currently owns a claim here. The section stays, empty of owners,
so a later census can see the question was asked; re-populate it when an open
issue next takes ownership of a claim made here.
