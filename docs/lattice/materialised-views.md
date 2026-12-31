---
agent_spec: "docs/agents/procedures/view-rebuild.yaml"
---

# Materialised views

A materialised view is an asynchronous, eventually-consistent projection of a
source tree, maintained by tailing that tree's write-ahead log (WAL). The supported view kinds are:

- **Filter / re-project** - a predicate selects the subset of source keys to
  keep, an optional value transform reshapes the stored bytes, and an optional
  injective key re-map relocates the view key.
- **Aggregation** - each source entry is mapped to a group key and the view
  materialises one reduced value per group (count, sum, min, max, set-union).

> **Use views over plain values only.** A view does not follow changes of
> counters, sets and maps. See
> [Counters, sets and maps](#counters-sets-and-maps).

A view lives in its own tree and is read through an `ILatticeView` handle. The
handle uses ordinary lattice read operations under an authorised view-read scope;
a raw `ILattice` bind to the backing `view-*` tree rejects public reads and
writes.

## What you need to register

Materialised views run on top of a WAL-backed lattice; they do **not** require
a replicated cluster. A single-silo deployment registers these pieces:

- `AddLattice(...)` - the lattice itself, which also registers the commit-log
  reader and an in-memory WAL baseline.
- `AddLatticeViews(...)` - the view catalog, factory, and maintainer. This also
  folds in `AddWalCursorRegistry()` (idempotent) so a view can pin the source WAL
  and entries are not trimmed before the view has consumed them.

```csharp verify
siloBuilder
    .AddLattice((silo, name) => silo.AddMemoryGrainStorage(name))
    .AddLatticeViews(views => views.AddView(
        viewName: "adults",
        sourceTreeId: "people",
        projection: new PredicateLatticeViewProjection(
            LatticePredicateTranslator.Translate<User>(u => u.Age >= 18))));
```

The view declared above keeps exactly the `people` keys whose JSON value
satisfies `Age >= 18`, under the same key, in its own view tree.

The maintainer also uses Orleans reminders for a keepalive - a one-minute
reminder that re-activates it after a silo restart - so register a reminder
provider (for example `UseInMemoryReminderService()` in development, or a durable
provider in production). Orleans initialises its reminder service asynchronously
after the silo starts, so a maintainer that comes online inside that window
retries the keepalive registration with a short bounded backoff (1, 2, 3 and 5
seconds - five attempts in all) instead of failing its start; any other reminder
fault, or a service that is still initialising when the budget runs out, surfaces
unchanged. For a durable commit log, register a WAL
provider such as the Azure Table package (`AddAzureTableWalStorage(...)`) - that
is a storage concern, independent of views.

> `AddLatticeViews` and the whole view maintenance implementation are part of the
> core `Orleans.Lattice` package, so a single-cluster host needs no reference to
> `Orleans.Lattice.Replication` at all. `AddLatticeReplication` is only needed when
> a view ships its tree across clusters (see [Replication modes](#replication-modes)).

## Create a view

A view is a `LatticeViewDefinition` - a view name paired with a projection. The
projection is either a `PredicateLatticeViewProjection` (filter / re-project, one
source key to at most one view key) or an `AggregationLatticeViewProjection` (a
grouped reduce; see [Aggregation views](#aggregation-views)). When a projection
needs selectors over the source value, build it with the typed `Create<T>`
factory so the selectors run against the deserialized value type instead of raw
`byte[]`.

Create a view either at startup or at runtime.

**At startup** - declare it on the silo builder so the maintainer comes online
with the host. `AddView` registers a filter / re-project view;
`AddAggregationView` registers an aggregation (and `AddFoldedView` a
[folded view](#folded-custom-reducer-views)). Each also has an overload that takes
a `Func<IServiceProvider, ...>` factory in place of the projection instance,
resolving the projection from the silo's service provider at startup so it can
take service dependencies. With a projection instance:

```csharp verify
siloBuilder.AddLatticeViews(views => views.AddView(
    viewName: "adults",
    sourceTreeId: "people",
    projection: new PredicateLatticeViewProjection(
        LatticePredicateTranslator.Translate<User>(u => u.Age >= 18))));
```

**At runtime** - resolve `ILatticeViewFactory` and call `CreateAsync` with the
source tree, the view name, and the definition. Prefer this when the view shape
is only known at runtime; it returns the same `ILatticeView` handle used for
reads after the runtime registration is durable. A
filter-only `PredicateLatticeViewProjection` is captured automatically so the
filter survives restart:

```csharp verify
var viewFactory = client.ServiceProvider.GetRequiredService<ILatticeViewFactory>();
var people = grainFactory.GetGrain<ILattice>("people");

ILatticeView adults = await viewFactory.CreateAsync(
    people,
    "adults",
    new LatticeViewDefinition("adults", new PredicateLatticeViewProjection(
        LatticePredicateTranslator.Translate<User>(u => u.Age >= 18))));
```

For application-defined state, register a stable provider key at host startup and
persist only the bounded data it needs. The provider runs locally and returns the
complete definition, so a remote caller cannot assert projection kind or version:

```csharp verify
var viewFactory = client.ServiceProvider.GetRequiredService<ILatticeViewFactory>();
var people = grainFactory.GetGrain<ILattice>("people");

siloBuilder.AddLatticeViews(views => views.AddRuntimeProjectionProvider(
    "app.adults.v1",
    (_, context) => new LatticeViewDefinition(
        context.ViewName,
        new PredicateLatticeViewProjection())));

var descriptor = new LatticeRuntimeViewProjectionDescriptor(
    "app.adults.v1",
    Array.Empty<byte>());
ILatticeView providerBacked = await viewFactory.CreateAsync(people, "provider-adults", descriptor);
```

Either way the view materialises under its own `view-{name}` tree and converges
toward the source as the maintainer applies projected writes. The synchronous
`Create` overload remains for compatibility, but it persists and activates in
the background and therefore cannot report a durable-registration failure to
the caller. Prefer `CreateAsync` for runtime creation.

### Runtime projection providers

A provider is what lets a view be created at runtime, through the
tree-administration facade's `CreateViewAsync` or the Explorer's **New view...**
dialog, rather than declared in code. Register it with a
`LatticeRuntimeViewProviderDescription` so a console can list it with what it
builds and the shape of its payload. A described provider receives its payload as
a UTF-8 JSON object: built from the described fields when there are any (text,
number or boolean, each optionally required), otherwise typed by the operator. The
provider parses that JSON and throws to refuse it:

```csharp verify
siloBuilder.AddLatticeViews(views => views.AddRuntimeProjectionProvider(
    "app.adults-over.v1",
    new LatticeRuntimeViewProviderDescription(
        "People at or over a minimum age",
        [new LatticeRuntimeViewProviderField("minAge", "Minimum age")
        {
            Required = true,
            Kind = LatticeRuntimeViewProviderFieldKind.Number,
        }]),
    (_, context) =>
    {
        using var payload = System.Text.Json.JsonDocument.Parse(context.Payload);
        var minAge = payload.RootElement.GetProperty("minAge").GetInt32();
        return new LatticeViewDefinition(
            context.ViewName,
            new PredicateLatticeViewProjection(
                LatticePredicateTranslator.Translate<User>(u => u.Age >= minAge)));
    }));
```

`ILatticeTreeAdmin.ListViewProvidersAsync(sourceTreeId)` lists the registered
providers, ordered by key, to a caller holding admin authority over the source -
the same authority creating a view needs. The library's built-in filter provider
is never listed, because its payload is a private codec; the built-in
change-history provider (`LatticeHistoryView.ProviderKey`, see
[history views](history-views.md#without-host-code-the-built-in-provider)) is
listed alongside the host's own. A provider registered
without a description is listed by key alone. `AddLatticeViews` may be called
more than once (the auth, membership, backup and tenancy packages call it
themselves); every call's providers and views accumulate.

### View names

A view name is not just a label. It is the view maintainer's grain key, and it is
interpolated into the view tree id, which is itself a grain key and is carried
into the shard-root grain's composite key - a *persistent* grain. Keyed storage
backends cannot hold some characters there: Azure Table grain storage puts a grain
key into the Partition/Row key columns and the request URL, where the Table
service rejects control characters (an HTTP 400 on the state read or write) and
Orleans rewrites `/`, `\`, `#` and `?` to `_`, so two names differing only in
those characters would share one stored row. A name is therefore validated at
creation and must not contain:

- the control characters `0x00-0x1F` and `0x7F-0x9F`;
- `/`, `\`, `#` or `?`;
- `~`, which separates a view tree id from its rebuild generation.

An existing view whose name predates this rule is not stranded: it is restored as
before and reported in the log, so it can be re-created under a legal name when
convenient.

### Rebuild generations

A shadow-swap rebuild materialises the new copy under a suffixed tree id,
`view-{name}~g{N}`, and swaps the active generation atomically when it completes.
The suffix separator is storage-safe, and because a view name may not contain it,
a `(name, generation)` pair always maps to exactly one tree id.

A view built by an earlier release used a different separator. Its existing
generations keep resolving through the old one - so upgrading strands no data and
forces no rebuild - and the next rebuild moves the view onto the current naming on
its own. The superseded generation is still reclaimed on the normal grace cadence.

A superseded generation is deleted through the ordinary tree-deletion path once
`OldGenerationReclaimGrace` has elapsed, which stops its shard healing, hot-shard
monitoring and tombstone compaction at once and purges its shards and log after
`SoftDeleteDuration`. Each silo paces these deletions across all of its views,
admitting at most one reclamation pass (at most one tree deletion) every two
seconds, and the same
sweep retires the generations earlier releases only emptied and left registered.

### Multi-tenancy

With the tenancy add-on enabled, a view created through the tree-administration
facade is scoped to the tenant that creates it: the facade resolves the caller's
view name (and source tree) to the active tenant, so the view materialises as
`t/{tenant}/view-{name}`. An in-silo `ILatticeViewFactory` call uses the view
name it is given as-is. Two tenants can therefore use the same unqualified
view name over their own same-named sources and each reads back only its own view.
Because the tenant segment is outermost, a tenant's view tree is owned, filtered
from enumerations, and deleted with the tenant exactly like its other trees.

Responses echo the name the caller supplied, so the composed name never leaks.
Adoption is non-destructive: a view that already exists belongs to the reserved
default tenant and keeps its existing name, maintainer, and tree id. With tenancy
off nothing is composed and every id is unchanged.

A view's source must be a directly-writable tree, **not another view**: chaining a
view onto another view's `view-*` tree is unsupported (it compounds apply lag at
every hop and stacks source-WAL cursor pins), so `Create` / `CreateAsync` and the
startup `AddView` / `AddAggregationView` / `AddFoldedView` builders reject a
`view-*` source with `InvalidOperationException`.

## Reading a view

Reading a view never needs the source tree or the projection - resolve a read
handle by name with `ILatticeViewFactory.GetAsync`. The factory looks the view up
in the catalog, the startup declarations, or the durable runtime registry and
returns an `ILatticeView` that follows the maintainer's active generation on every
read, so a rebuild that swaps the live view tree underneath you is handled for
you. `GetAsync` returns `null` when no view of that name is registered and never
creates anything; the maintainer comes online lazily on the first read:

```csharp verify
public sealed class AdultsByNameReader(ILatticeViewFactory views)
{
    public async Task<User?> ReadAsync(string key, CancellationToken cancellationToken)
    {
        // Open an already-registered view by name - no source tree or projection needed.
        ILatticeView? adults = await views.GetAsync("adults", cancellationToken);
        if (adults is null)
        {
            return null; // the view was never created, or was deleted
        }

        // Typed read: deserialize the view value to User (defaults to JsonLatticeSerializer<User>).
        return await adults.GetAsync<User>(key, cancellationToken);
    }
}
```

`ILatticeView` exposes the usual reads - `GetAsync`, `CountAsync`, `KeysAsync`,
`EntriesAsync` - over the materialised content. For long-running scans prefer the
`ScanKeysAsync` / `ScanEntriesAsync` extensions, which enumerate forward and
recover from `EnumerationAbortedException` without duplicates or gaps (the raw
`KeysAsync` / `EntriesAsync` primitives do not), and use the typed `GetAsync<T>`,
`EntriesAsync<T>` and `ScanEntriesAsync<T>` extensions to deserialize values
(with `JsonLatticeSerializer<T>` unless you pass an `ILatticeSerializer<T>`). If you are creating the view in
the same place you read it, the handle returned by `Create` (see
[Create a view](#create-a-view)) exposes the same reads, so reuse it rather than
re-resolving the view by name.

A view is **read-only**, and its backing tree is private to the maintainer. Its
contents are derived from the source tree and owned by the maintainer, so the
underlying `view-{name}` tree rejects **both direct writes and direct reads**
through the public `ILattice` surface: binding `GetGrain<ILattice>("view-adults")`
and calling a mutating method (`SetAsync` / `DeleteAsync` / `SetManyAtomicAsync`,
or any other write) **or** a content read (`GetAsync` / `GetWithVersionAsync` /
`ExistsAsync` / `GetManyAsync` / `CountAsync` / `CountPerShardAsync` / `KeysAsync`
/ `EntriesAsync`) throws `InvalidOperationException`. A rebuild can swap the active
view-tree generation underneath a raw bind, so a direct read could observe a stale
or empty generation - always read through the `ILatticeView` handle (resolved via
`ILatticeViewFactory.GetAsync` or `Create`), which follows the active generation.
To change a view's contents, write to its **source** tree and let the view
converge. (For this reason, `view-` is a reserved tree-name prefix: don't name a
directly-writable data tree `view-something`.)

## Observing lag and forcing a rebuild

**Formal model.**
[`MaterialiserDrain`](../../spec/scheduling/MaterialiserDrainRefinement.md)
checks positive pressure-adjusted view service and rebuild/reconcile routing
across a split under a stable source identity. Lag stays bounded only when
offered work per successful service interval does not exceed minimum service;
repair progress additionally needs finite topology interference and successful
source reads. The model distinguishes online-copy slots, leaf durability and
finite-budget WAL shutdown rather than claiming one shared drain deadline.

Inject `ILatticeViewFactory` to create a view handle, query its apply lag (the
count of committed-but-unapplied source entries), or force a rebuild:

```csharp verify
public sealed class AdultsViewService(ILatticeViewFactory views, IGrainFactory grains)
{
    public async Task<long> LagAsync(CancellationToken cancellationToken)
    {
        var source = grains.GetGrain<ILattice>("people");
        var projection = new PredicateLatticeViewProjection(
            LatticePredicateTranslator.Translate<User>(u => u.Age >= 18));

        ILatticeView view = views.Create(
            source,
            "adults",
            new LatticeViewDefinition("adults", projection));

        return await view.GetLagAsync(cancellationToken);
    }
}
```

`RebuildAsync` re-projects current source state. For a `DeriveLocally` view (the
default) it never exposes a half-built or empty view to readers - the rebuild
happens off to the side in a new generation and the live tree is swapped in
atomically when it is complete. A `ShipView` view is the exception: to keep its
replicated `view-{name}` tree id stable, the producer clears and re-derives that
tree in place, so a reader on the producer can briefly observe a partially
rebuilt view while consumers converge through replication anti-entropy.
`ReconcileAsync` repairs a drifted `ShipView` view the same way. On a source tree
with schema versioning, a rebuild projects exactly the input incremental
maintenance did (see
[Projection input on a versioned source](#projection-input-on-a-versioned-source)).

A rebuild runs inside the maintainer, which handles one maintenance call at a
time, so a long rebuild delays the next drain or rebuild until it finishes. A
delete does not wait for it: `DeleteAsync` first cancels any in-flight rebuild,
reconcile, source-identity heal or keepalive drain and holds off new background
drains for a short window, so the teardown is admitted promptly rather than
queued behind the maintenance work. A cancelled rebuild leaves only an unswapped
next generation, which the teardown deletes with the other backing trees; if the
teardown itself fails, the hold is lifted and the view resumes normal
maintenance. Status reads do not wait for it: `GetLagAsync`, the active-tree lookup
behind every view read, and the tree-administration view status are answered
while a drain or a rebuild is in progress, and report the state at the moment of
the read. Until a view has rebuilt from a swapped source, its lag counts every
entry of the new physical copy and is never zero. The maintainer's keepalive
reminder is also acknowledged at once, and its drain runs after the current one
finishes.

## Deleting a view

`ILatticeViewFactory.DeleteAsync` tears a runtime-created view down completely:
it stops the maintainer, unregisters the keepalive reminder, releases the source
WAL cursor pin, soft-deletes every backing view-tree generation, resets the
durable checkpoint, and removes the catalog entry and runtime registration. After
it returns the view name is free to be re-created from scratch. A deleted tree id
is never reused, so a view re-created under the same name materialises in a fresh
`view-{name}~g{N}` generation; read it through its `ILatticeView` handle as
usual.

```csharp verify
public sealed class AdultsViewAdmin(ILatticeViewFactory views)
{
    public Task RemoveAsync(CancellationToken cancellationToken) =>
        views.DeleteAsync("adults", cancellationToken);
}
```

Deletion is idempotent: deleting a view that was never created, or re-deleting an
already-deleted view, is a no-op. A view declared at startup via
`AddLatticeViews(...)` cannot be deleted this way - the declaration would
re-create it on the next start - so `DeleteAsync` rejects it with an
`InvalidOperationException`. The same rejection applies to a view that a Lattice
add-on declares over one of its reserved system trees, because the add-on
re-creates it on the next start as well.

## Deleting a source tree that has views

A materialised view derives its contents from its source tree's write-ahead log,
so the source must outlive every view built on it. A source tree that still has
one or more views therefore **cannot be deleted**: `ILattice.DeleteTreeAsync`
throws `InvalidOperationException` and names the dependent view(s). Tear the
view(s) down first with `ILatticeViewFactory.DeleteAsync` (which releases the
maintainer's source-WAL cursor pin), then delete the source:

```csharp verify
public sealed class SourceTeardownService(ILatticeViewFactory views, IGrainFactory grains)
{
    public async Task DropPeopleAndViewsAsync(CancellationToken cancellationToken)
    {
        // Delete every view derived from 'people' before the source itself.
        await views.DeleteAsync("adults", cancellationToken);

        await grains.GetGrain<ILattice>("people").DeleteTreeAsync(cancellationToken);
    }
}
```

The guard covers views declared at startup and views created at runtime, and is
authoritative across the whole cluster. A host that never calls `AddLatticeViews`
has no views and is unaffected.

## Durability across restarts

A view created at runtime through `ILatticeViewFactory.CreateAsync` records a durable
registration alongside its checkpoint. New stateful runtime views use a
`LatticeRuntimeViewProjectionDescriptor`: a stable host-registered provider key
plus an opaque payload of at most 64 KiB. On creation and every activation, the
server invokes only that configured provider and requires the reconstructed view
name, projection kind, accumulative flag, and `ProjectionVersion` to match the
persisted registration exactly. Missing providers, malformed state, empty or
mismatched versions, and provider failures leave the maintainer dormant rather
than rebuilding through different logic.

Each silo reconciles its runtime catalog entry with the durable registration on
activation. A durable delete or a recreation with a different source, projection
type, provider payload or version retires the stale cached entry, even if the
reconstructed projection has the same shape. Replacement compares the full
durable registration and is conditional on the exact cached
registration instance, so reconciliation cannot overwrite a concurrently created
registration. A factory registration awaiting persistence is protected until
that attempt settles; a failed attempt does not permanently mask a different
durable registration.

Filter-only `PredicateLatticeViewProjection` definitions receive the built-in
predicate descriptor automatically. Predicate value/key selectors, aggregation
delegates, folds, and other application state require an explicit provider. The
provider payload is copied defensively and is never returned by status, catalog,
State API, MCP, or Explorer surfaces.

Legacy records without a provider key retain the allow-listed type/DI resolution
path, but they now activate only when the reconstructed version exactly matches
the persisted version. Re-call `Create` with a descriptor to migrate a legacy
stateful registration. `Create` rejects a new runtime view before catalog or
durable mutation when restart-faithful reconstruction cannot be proven. Views
declared at startup with `AddLatticeViews(...)` are always re-registered from the
declaration and carry no runtime-provider constraint.

## Source-identity rebind

A view tails its source by the source's logical id, but the maintainer binds to
the source's current *physical* tree id - the effective id its registry alias
resolves to. A resize or its undo, a shadow-cutover restore or its revert, a schema
remediation or an administrative alias change can repoint that alias at a new physical tree
underneath a live view. When it does, the maintainer rebuilds the view from the
new physical source and rebinds its tail: a WAL tail alone can never retract a key
the new source never had, so a rebuild is required for correctness. A view
that first activates over a source whose alias already resolves to a different
physical tree likewise builds from that tree's current state rather than
replaying its log.

A rebuild captures one physical source with its resume floor, scans that source,
and publishes the generation, physical binding and offsets together. If a source
move is observed before publication validation, the rebuild rejects its stale
candidate. Validation is not a registry lock: a later alias move may still allow
the coherent captured generation to publish, after which a subsequent rebind
heals it. The maintainer never labels the captured scan with a newly resolved
physical identity. A failed checkpoint leaves recovery governed by the persisted
tuple; a committed checkpoint whose response is lost resumes that committed
physical tuple after reactivation.

During a rebuild, the maintainer publishes separate offset read holds for the
persisted bound WAL and the candidate WAL. The candidate is held before its
consumer registration becomes visible and at its captured floor before scanning.
Rejected candidates, failed checkpoint responses and retries of an already
registered physical source do not replace the original durable-bound hold.
Only successful durable publication retires that old hold. These offset holds
are visible to WAL GC on other silos; the process-local HLC cursor alone is not
that protection. Retention-TTL trimming may still overtake a view, which then
detects the missing suffix and rebuilds from source state.

The retained cursor, consumer registration and lag report follow that same
physical WAL binding, for both filter and aggregation views. A position from
the replacement WAL must not advance a pin on the former copy. Deleting the
view releases its bound physical consumer and any legacy logical registration.

The rebind is **event-driven**. The tree registry pushes the alias change to every
view maintainer sourcing that tree the moment the swap commits, and the next drain
re-resolves and heals. When the swap needs the view rebuilt from the new physical
source, the heal re-projects it into the next generation in bounded slices -
at most 1024 source keys per drain - rather than in one long maintainer turn,
so the maintainer stays responsive while a large view heals. Readers keep being
served the previous generation until the drain that projects the last key swaps
the rebuilt generation in and publishes the new physical binding; a source
within one slice still heals in a single drain. Heal progress is held in memory,
so a deactivation mid-heal restarts the heal from the beginning. A `ShipView`
producer, which rebuilds its tree in place, still heals in one call. A missed push is caught by a coarse backstop
(`SourceIdentityBackstopInterval`, default 30 s) that re-resolves the source
identity even with no notification. Because the steady-state binding is cached and
re-resolved only on a push or the backstop, an idle view maintainer does not read
the tree registry on every drain.

## Changing a projection

`PredicateLatticeViewProjection.ProjectionVersion` is a structural hash of the
filter plus the caller-declared selector version tags. When you change the
filter (or bump a selector version), the persisted version no longer matches and
the maintainer rebuilds the view from current source state the next time it
activates. Supply a stable version tag whenever you pass a value or key selector
so a logic change is detectable:

```csharp verify
var projection = new PredicateLatticeViewProjection(
    filter: LatticePredicateTranslator.Translate<User>(u => u.Age >= 18),
    keySelector: sourceKey => $"adult:{sourceKey}",
    keySelectorVersion: "adult-prefix-v1");
```

## Projection input on a versioned source

On a source tree with [schema versioning](../lattice.schema/schema-versioning.md),
a projection receives each value's body with the version envelope stripped, at the
version it was stamped with, never upcast to the tree's target. The input is
identical on every derivation path - incremental apply, atomic publication, repair,
rebuild and reconcile, whether or not the source is aliased - so a rebuild
reproduces an incrementally maintained view and a reconcile reports no drift.

Advancing the target version re-projects nothing. A projection must therefore
handle every version its source can hold, or the tree must be eagerly
[migrated](../lattice.schema/schema-versioning.md#eager-background-migration),
which upcasts and re-stamps every stored value at the target; its cutover rebuilds the view from the migrated values (see [Source-identity rebind](#source-identity-rebind)).

**Formal model.** [`SchemaViewComposition`](../../spec/schema-view/SchemaViewCompositionRefinement.md)
checks this contract composed with the schema write path, version family, strict
ingest and a rewrite: a caught-up view is the projection of every stored value at
its stamp on every derivation path, a target advance appends and re-projects
nothing, a refused or diverted write contributes nothing, and an eager migration
or remediation cutover leaves no duplicate or obsolete membership and rebinds the
view onto the rewritten copy. `WaitForSourceHeadAsync` returns only once the view
is bound to the copy the source names and has consumed its WAL through the head
captured at the call, and both barriers drop the handle's cached generation, so a
read on the same handle straight after a barrier sees what it waited for. The
[numeric companion](../../spec/view-numeric/RefinementNumeric.md) checks Count/Sum
maintenance without schema installed.

## Re-keyed views and deletes

The optional `keySelector` relocates the view key. It is a pure function of the
**source key** only (`Func<string, string>`), never the value. That rule is what
keeps a re-keyed view's deletes correct: a delete carries the source key but not
the value, so the maintainer recomputes the same view key the matching upsert
produced and removes it.

```csharp verify
var projection = new PredicateLatticeViewProjection(
    keySelector: sourceKey => $"adult:{sourceKey}",
    keySelectorVersion: "adult-prefix-v1");
```

The re-map must be **injective**: two distinct source keys mapping to one view
key is a configuration error (legitimate many-to-one is the
[aggregation view kind](#aggregation-views)). A collision is counted on
`orleans.lattice.view.key_collisions`, logged, and resolved last-writer-wins so
the view stays well-defined.

### Range deletes

A source `DeleteRange` is lowered to view writes by its matched-key set:

| Source range delete | Key-preserving view | Re-keyed view |
|---------------------|---------------------|---------------|
| Carries `MatchedKeys` (every one that this version logs does) | One exact per-key delete per matched key | Each matched source key re-keyed, then deleted |
| No `MatchedKeys` (an unfiltered delete that an older version logged) | One view-side range delete over `[start, end)` - exact, because the view key equals the source key | A full rebuild, because the deleted source keys' view keys cannot be recovered without a reverse index |

A range delete's record lists the keys it removed, so a view retracts exactly
these. A key written after the delete stays, in the view as in the source.

## Aggregation views

An **aggregation view** is a grouped reduce: each source entry is mapped to a
**group key** (a legitimate many-to-one mapping, unlike the injective filter /
re-project re-key), and the view materialises one reduced value per group. The
built-in reduces are exposed through `AggregationKind`:

| Kind | Materialised value | Selector required |
|------|--------------------|-------------------|
| `Count` | Number of live source keys in the group (`long`) | group key only |
| `Sum` | Sum of each member's numeric contribution (`double`) | value selector |
| `Min` | Smallest live contribution (`double`) | value selector |
| `Max` | Largest live contribution (`double`) | value selector |
| `SetUnion` | Distinct-member cardinality (`long`) | member selector |
| `Fold` | A user-defined fold's accumulator (opaque bytes) | group key + `Initial` / `Apply` fold |

`Count`, `Sum`, `Min`, `Max`, and `SetUnion` are built-in commutative reducers declared with
`AggregationLatticeViewProjection.Create<T>`; `Fold` is a custom, non-commutative
reduce declared with `LatticeFoldProjection` (see
[Folded (custom-reducer) views](#folded-custom-reducer-views) below).

Numeric `Count` and `Sum` flips atomically persist membership, accumulator slots,
and a bounded one/two-group rematerialisation intent. Ordinary public group
publication remains separate, not snapshot-atomic. The intent survives a lost
flip or group-write response; a subsequent numeric apply or retract (including
a rejected regroup) for that source key completes every affected group write
before retiring it. Losing the
intent-delete response is safe because deletion follows those writes. This
repairs future interruptions, not group identities already lost before the
intent format existed.

Group keys share the view tree with the maintainer's internal rows, which live
under a reserved NUL (`\u0000`) prefix. A group-key selector that returns an
empty key or one beginning with `\u0000` therefore has its contribution
**rejected** - dropped and counted on the
`orleans.lattice.view.aggregation_rejected` metric - rather than materialised
into the reserved region where it would be invisible to reads and could collide
with an internal row. A rejected contribution also retracts the source key's prior
membership, exactly as a filter exit does, so a key that regroups from a valid
group into a reserved one leaves its old group. The view stays a function of
current source state, so incremental maintenance agrees with a rebuild. The
rejection is deterministic on the key, so every cluster drops the same members and
the view stays convergent; a non-zero counter means a selector is emitting reserved
keys and should be corrected.

Declare one with `AggregationLatticeViewProjection.Create<T>`: a group-key
selector, a stable selector-version tag (the selectors are delegates and cannot
be structurally hashed, so the tag drives rebuild-on-change), and the value or
member selector the kind needs. The selectors run against the deserialized value
type `T` (using `JsonLatticeSerializer<T>` by default, or pass your own
`ILatticeSerializer<T>`), so you write `u => u.Name` rather than hand-rolling a
`byte[]` round-trip.

```csharp verify
siloBuilder.AddLatticeViews(views => views.AddAggregationView(
    viewName: "age-sum-by-name",
    sourceTreeId: "people",
    projection: AggregationLatticeViewProjection.Create<User>(
        AggregationKind.Sum,
        groupKeySelector: u => u.Name,
        selectorVersion: "sum-age-v1",
        valueSelector: u => u.Age)));
```

### Reading an aggregate

Each group's reduced value is materialised under its **bare group key**, so
readers are oblivious to the internal accumulator layout. Read it through the
view's `ILatticeView` handle - the backing `view-*` tree rejects direct reads
(see [Reading a view](#reading-a-view)) - and decode the bytes with
`LatticeAggregationValue` for the view's kind (a `null` read means the group has
no live members):

```csharp verify
ILatticeView? sums = await client.ServiceProvider
    .GetRequiredService<ILatticeViewFactory>()
    .GetAsync("age-sum-by-name", cancellationToken);
byte[]? raw = sums is null ? null : await sums.GetAsync("Alice", cancellationToken);
double total = raw is null ? 0 : LatticeAggregationValue.DecodeDouble(raw);
```

When you hold an `ILatticeView` handle, `GetAggregateDoubleAsync` /
`GetAggregateInt64Async` do the decode for you (returning `null` for an empty
group), so you never touch the bytes:

```csharp verify
ILatticeView ageByName = client.ServiceProvider
    .GetRequiredService<ILatticeViewFactory>()
    .Create(
        grainFactory.GetGrain<ILattice>("people"),
        "age-sum-by-name",
        new LatticeViewDefinition("age-sum-by-name", AggregationLatticeViewProjection.Create<User>(
            AggregationKind.Sum,
            groupKeySelector: u => u.Name,
            selectorVersion: "sum-age-v1",
            valueSelector: u => u.Age)));

double total = await ageByName.GetAggregateDoubleAsync("Alice", cancellationToken) ?? 0;
```

`Count` and `SetUnion` store a `long` (decode with `DecodeInt64`); `Sum`, `Min`,
and `Max` store a `double` (decode with `DecodeDouble`). Overwrites and deletes
retract a source key's prior contribution automatically, so a group's value
always reflects its current live members.

### Sharding a hot group

A group that funnels every member to one accumulator is a write hotspot.
`AggregationFanout` (default 1) shards each group into sub-accumulators hashed on
the source key and merges them at read time. A fanout of 1 is a single
accumulator and produces an identical result.

```csharp verify
siloBuilder.ConfigureLatticeView("age-sum-by-name", options =>
{
    options.AggregationFanout = 8;
});
```

### Approximate mode

`Min`, `Max`, and `SetUnion` keep exact per-group state whose size is the
group's cardinality. For unbounded-cardinality groups, set
`AggregationMaxGroupEntries` to bound each shard: `Min` / `Max` keep a top-K and
`SetUnion` keeps a bounded distinct sample. Leaving the option at its `0` default
keeps every group exact.

```csharp verify
siloBuilder.ConfigureLatticeView("age-sum-by-name", options =>
{
    options.AggregationMaxGroupEntries = 1024;
});
```

### Folded (custom-reducer) views

`Fold` maintains a **user-defined, non-commutative reduction** per group key
instead of one of the built-in commutative reducers. You supply a fold as a seed
(`Initial`) and a step (`Apply(accumulator, sourceKey, value, hlc)`); the
maintainer applies the surviving members of each group **in ascending source-HLC
order**, so the materialised value is a deterministic function of the group's
member set (a state-machine fold, an ordered log, a "latest wins with terminal
states" reduction, and so on).

Because a general fold is **not invertible**, the maintainer cannot un-apply a
single member on a delete or filter-exit. Instead it keeps each source key's
contributed value and **re-folds the whole group** over its surviving members
whenever a member is added, retracted, or re-grouped. The cost is bounded by the
group's member count, so folds are best suited to groups with a bounded number of
members each. The materialised value is the accumulator's opaque bytes, stored
under the bare group key, so `ReconcileAsync` anti-entropy, rebuilds, shadow-swap,
and both replication modes work exactly as for the built-in reducers.

Declare one with `LatticeFoldProjection.Create<TValue, TAccumulator>` (or the raw
`byte[]` constructor) and register it with `AddFoldedView`. As with the built-in
projections, the delegates cannot be structurally hashed, so a stable
`foldVersion` tag drives rebuild-on-change - bump it whenever the fold's logic
changes:

```csharp verify
siloBuilder.AddLatticeViews(views => views.AddFoldedView(
    viewName: "name-trail-by-age",
    sourceTreeId: "people",
    projection: LatticeFoldProjection.Create<User, string>(
        groupKeySelector: u => u.Age.ToString(),
        initial: () => string.Empty,
        apply: (trail, sourceKey, u, hlc) => trail.Length == 0 ? u.Name : trail + "," + u.Name,
        foldVersion: "name-trail-v1")));
```

The accumulator is stored under the bare group key, so read it with the typed
`GetAsync<T>` (or the raw `GetAsync`) - there is no dedicated aggregate decoder
because the accumulator shape is yours:

```csharp verify
ILatticeView trail = client.ServiceProvider
    .GetRequiredService<ILatticeViewFactory>()
    .Create(
        grainFactory.GetGrain<ILattice>("people"),
        "name-trail-by-age",
        new LatticeViewDefinition("name-trail-by-age", LatticeFoldProjection.Create<User, string>(
            groupKeySelector: u => u.Age.ToString(),
            initial: () => string.Empty,
            apply: (t, sourceKey, u, hlc) => t.Length == 0 ? u.Name : t + "," + u.Name,
            foldVersion: "name-trail-v1")));

string? names = await trail.GetAsync<string>("30", cancellationToken);
```

#### Worked example: a folded view plus a read-time join

A folded view can only carry state that is a deterministic function of one
source tree's member set. When a read model needs a field that is **not**
derivable from that tree - because it is maintained independently, in a
different order, or by a different backend - pair the folded view with a
per-key join at read time: the view supplies the fact-derived half, and the
caller joins the rest.

The MultiSiteManufacturing sample uses exactly this shape for its dashboard
summary. A folded view over the `mfg-facts` tree (`mfg-compliance`) folds each
part's facts in business-HLC order into an accumulator carrying the lattice
compliance state, the latest process stage, and the fact count. The dashboard
snapshot scans that view and then joins each part's baseline compliance state -
which the baseline backend folds in **arrival** order, deliberately diverging
from the HLC-ordered lattice fold - from the baseline grain. The divergence
between the two halves is the point of the demo, and because it cannot be
reproduced by any fold over `mfg-facts`, it is joined per part rather than
materialised. The sample owns no summary read model of its own; the library
maintains the folded half off the write-ahead log.

## Reconcile and drift detection

`ReconcileAsync` is the view's anti-entropy: it re-derives the expected view from
**current source state** and compares it against the live view through a content
digest. If they diverge it repairs the view and returns `true`; if they already
agree it returns `false`.

```csharp verify
public sealed class ViewRepairService(ILatticeViewFactory views, IGrainFactory grains)
{
    public async Task<bool> RepairAsync(CancellationToken cancellationToken)
    {
        var source = grains.GetGrain<ILattice>("people");
        ILatticeView adults = views.Create(
            source,
            "adults",
            new LatticeViewDefinition("adults", new PredicateLatticeViewProjection(
                LatticePredicateTranslator.Translate<User>(u => u.Age >= 18))));

        // Returns true if drift was detected and repaired, false if already in sync.
        return await adults.ReconcileAsync(cancellationToken);
    }
}
```

`ComputeDigestAsync` exposes the same content fingerprint reconcile uses, so
divergence is observable and testable:

```csharp verify
public sealed class ViewDigestService(ILatticeViewFactory views, IGrainFactory grains)
{
    public async Task<long> EntryCountAsync(CancellationToken cancellationToken)
    {
        var source = grains.GetGrain<ILattice>("people");
        ILatticeView adults = views.Create(
            source,
            "adults",
            new LatticeViewDefinition("adults", new PredicateLatticeViewProjection(
                LatticePredicateTranslator.Translate<User>(u => u.Age >= 18))));

        ViewDigest digest = await adults.ComputeDigestAsync(cancellationToken);
        return digest.EntryCount;
    }
}
```

The digest is an order-independent fingerprint over the materialised
`(key, value)` content - two trees that hold the same logical content compare
equal regardless of scan order. It deliberately excludes replication metadata and
TTL, so a digest over the live tree matches a digest over a fresh source
re-projection when, and only when, their materialised content agrees.

`ReconcileAsync` re-derives from the local source, so it is a no-op (returns
`false`) on a `ShipView` consumer that has no local source; consumer drift is
healed by replication anti-entropy instead.

## Reading your own writes

The default contract is best-effort lag. A caller that needs to observe its own
write can opt into a barrier: `WaitForSourceHeadAsync` returns once every
committed source write that existed at the call is reflected in the view. It
captures the head position of each of the source's write-ahead-log partitions,
through the source's current physical tree, and waits for the view to consume
through them, so it is exact regardless of shard count and holds for writes that
keep an older HLC, such as `ILattice.MergeAsync`. After a source cutover onto a
new physical tree (a schema migration or remediation, a restore, a resize or an
alias change) it also waits for the view to rebind to the new tree, so a read
after the barrier sees post-cutover membership.

```csharp verify
public sealed class WriteThenReadService(ILatticeViewFactory views, IGrainFactory grains)
{
    public async Task<byte[]?> WriteThenReadAsync(string key, byte[] value, CancellationToken cancellationToken)
    {
        var source = grains.GetGrain<ILattice>("people");
        ILatticeView view = views.Create(
            source,
            "adults",
            new LatticeViewDefinition("adults", new PredicateLatticeViewProjection(
                LatticePredicateTranslator.Translate<User>(u => u.Age >= 18))));

        await source.SetAsync(key, value, cancellationToken);

        // Block until the view has caught up to the source head, then read.
        await view.WaitForSourceHeadAsync(TimeSpan.FromSeconds(5), cancellationToken);
        return await view.GetAsync(key, cancellationToken);
    }
}
```

`WaitForSourceHlcAsync(target, timeout)` is the lower-level form, completing once
the view's highest applied source HLC reaches `target` (or throwing
`TimeoutException`). An HLC is not a log position: a lagging shard, a write that
keeps an older HLC, or a cutover can leave an entry unapplied below `target`, so
use `WaitForSourceHeadAsync` for write-then-read.

Both barriers drop the handle's cached active generation when they return, so a
read on the same handle straight after a barrier re-resolves the generation
(one maintainer round-trip) and observes what the barrier waited for, rather than
a generation `ReadHandleCacheTtl` still remembers.

## Atomic-write visibility

A source `ILattice.SetManyAtomicAsync` batch is all-or-nothing. The view
preserves that guarantee: a prepared-but-uncommitted batch never appears, a
committed batch appears atomically (no partial batch is ever observable), and an
aborted batch is never surfaced.

A view buffers in-flight atomic writes while it waits for them to commit. Two
caps bound that buffer; if either is exceeded the view falls back to a rebuild
from current committed source state. The same fallback fires when the source
tree sets `LatticeOptions.WalRetention` and the oldest prepared entry of a
still-unterminated batch is older than that window, because the batch could no
longer complete before the log trims under it. Each backstop trip increments
`orleans.lattice.view.atomic_staging_backstop`.

The read cursor advances independently of the applied checkpoint while a batch
is staged: the maintainer must continue reading to discover its terminal, while
the durable checkpoint and WAL pin remain behind the unresolved prepare. A
physical-WAL-bound replay fence preserves the drained window and newer ordinary
write clocks across reactivation. It suppresses ordinary survivors already
projected in that window while reconstructing the still-pending atomic staging;
a fence from a different physical source is never reused.

When a completed batch flushes to the view tree, the maintainer carries the
projection's upserts **and** its retraction deletes inside a single mixed atomic
op (`ILattice.SetManyAtomicAsync(upserts, deletes, operationId)`). This closes
the re-key window: when a source mutation moves a row from view key A to view key
B, the upsert at B and the delete at A flip in the same visibility change, so a
reader never observes both view keys (or neither) at once. The same mixed flush
is used on the cross-tree joint path below and on the per-tree degrade path.

```csharp verify
siloBuilder.ConfigureLatticeView("adults", options =>
{
    options.MaxStagedTransactions = 2048;
    options.MaxStagedBytes = 128L * 1024 * 1024;
});
```

### Cross-tree atomic visibility

A source-side **cross-tree** atomic write (`IGrainFactory.SetManyAtomicAsync` /
`BeginAtomicWrite`, see [atomic writes](atomic-writes.md)) commits across several
source trees all-or-nothing. The views derived from those trees preserve that
coupling: when the cross-tree batch commits, the participating views flip
**jointly**: one joint publication changes the participating slices, rather than
independent per-view commits. This is not a shared multi-view read snapshot.
Snapshot cursors are scoped to one tree, and independently opening or reading
two views can straddle the joint commit and observe different publication points.

Before the original joint publication is decided, an unavailable participant can
cause the present views to **degrade to per-tree atomicity** after a bounded wait
(`CrossTreeReadinessTimeout`, default 5 s). Each flips its own slice, increments
`orleans.lattice.view.cross_tree_joint_violation`, and schedules a reconcile. An
already-decided publication is retried with its frozen payload and physical
view targets instead of degrading after a lost response.

A current-protocol committed joint publication has a mandatory, once-only **joint repair round**.
Every original participant, including one whose projection emitted no rows,
contributes a fresh, locally admitted replacement-inclusive slice. This accounts
for source writes that superseded a previously registered slice. A participant's
first repair contribution freezes its bytes and physical target immediately;
reactivation and lost responses reattach to that exact capture. The original
publication stays immutable. Repair uses a separate idempotent operation identity
and publishes all participating repair slices jointly, never by independent
per-view reassertion.

Append-only history is different: repair reuses the original retention-shaped
slice instead of replacing recorded revisions with a current source winner.

Until repair commits, maintainers defer ordinary and local-batch publication,
keep their source WAL checkpoints pinned, and retain the submitted physical
source and view-generation identities. After repair, deferred ordinary work is
replayed before checkpoint retirement. Retirement and a pending acknowledgement
are recorded together durably; only then does the maintainer acknowledge the
repair. Coordinator retention starts only after every participant has acknowledged,
so a lost completion or acknowledgement response cannot recreate an old joint
publication after its state expires.

This repair round is **fail-closed**: unlike the original readiness timeout, it
never degrades to independent slices. Progress requires every participant to
recover and receive maintenance turns. During a prolonged peer outage, WAL
retention and view lag can therefore grow, and explicit rebuild or reconcile
cannot replace a submitted generation before its repair checkpoint retires.
Once local repair captures are frozen and only peers are missing, the maintainer
polls their coordinators without accumulating more source staging. If capture
closure itself exceeds the configured staging budget, maintenance fails visibly
without discarding the submitted identity; recovery can require a larger budget.

Each view still has one source; this is not a multi-source join or an arbitrary
dependency-graph contract. Ordinary unrelated database work is not a shared
global barrier. Rebuild, reconcile, physical-source rebind and decommission
respect these holds. Legacy operations keep their released completion contract,
as described below.

### Automatic upgrades of joint-view coordinators

Existing deployments require no migration command, approval, explicit reconcile,
or operator-issued completion certificate. The durable coordinator protocol
version separates already admitted legacy work from the new joint-repair
contract; absence of the version field in a released record means legacy
protocol 0, not successful repair under protocol 1.

A legacy committed decision resumes its shipped completion path and normal
retention cleanup, even when participants have already retired their original
source context. An interrupted legacy decision replays its frozen projected
slices against the original physical view targets with the original idempotency
key. It does not rebuild history from current source winners or invent missing
source keys. Legacy completion never sets the new repair-completion or
participant-acknowledgement fields. Previously degraded legacy work remains
per-tree work; upgrading does not retroactively certify joint publication.

Once a protocol-1 joint publication is decided, its retirement requires every
participant's durable repair ownership, joint repair publication and checkpoint
acknowledgement. A legacy readiness message cannot stand in for a protocol-1
participant. A retention timeout cannot discharge a decided protocol-1
publication or an open repair obligation; the pre-decision readiness timeout
remains a separate, explicitly degraded outcome.

New repair admission is paused automatically while any remaining cluster member
has an unavailable manifest or does not advertise joint-repair capability.
Joining and draining members count until they are dead, and an empty active
membership is not a successful upgrade. Manifest or membership changes cause
the admission decision to be re-evaluated; there is no hardcoded override or
persisted "migration finished" flag. New-protocol status and repair calls must
also wait for that capability boundary so they are not dispatched to an older
coordinator that lacks those methods. Pending view work remains staged and
resumes automatically when the cluster finishes upgrading.

The supported deployment paths are an automated homogeneous cluster restart
or a monotonic rolling replacement of old silos with the new build. The host's
deployment controller must not reintroduce old binaries after protocol-1 work
has been admitted; arbitrary binary downgrade or old-silo rejoin is not
supported. The admission gate reads Orleans membership and manifest snapshots,
not a consensus-locked deployment inventory, and cannot make old code enforce
new persistent-state obligations. An already admitted protocol-1 obligation is
never downgraded if admission subsequently closes.

While mixed-version joint protocol admission is closed, explicit rebuild,
reconcile, and decommission also reject maintenance of a view with pending
joint ownership or acknowledgements. They retain its checkpoint and generation
without sending coordinator RPCs or tearing down state. Maintenance can be
retried once admission reopens; ordinary automatic drain resumption is unchanged.

## Replication modes

A view declares, through `LatticeViewOptions.ReplicationMode`, how its tree is
made available across replicating clusters. Three topologies are supported:

| Topology | Source tree replicated? | View tree replicated? | Producer selection |
|----------|-------------------------|-----------------------|--------------------|
| `DeriveLocally` (default) | Yes | No | Every cluster maintains its own view. |
| `ShipView`, source-less consumers | No | Yes | Inferred from local source-WAL ownership. |
| `ShipView`, replicated source | Yes | Yes | Exactly one stable replication cluster id is explicit. |

A startup guard validates startup declarations, and runtime creation runs the
same checks before publishing a view. It rejects a replicated `DeriveLocally`
view tree, an unreplicated `ShipView` tree, an explicit producer on a
non-replicated source, and source-plus-view replication without an explicit
producer. Cluster ids are case-sensitive and must be globally unique.

Replication topology is fixed for the lifetime of a view name. Do not change an
existing view between `DeriveLocally` and `ShipView`, or change its designated
producer in place: the existing view-tree WAL may contain writes authored under
the old topology. Create a new view name, let it converge, and then retire the
old view. The maintainer enforces part of this rule: a view configured as
`ShipView` whose active generation is no longer its original tree (because a
`DeriveLocally` shadow-swap rebuild has already run) throws
`InvalidOperationException` whenever its maintainer activates or drains.

Source-relative `GetLagAsync` and read barriers are producer-only for
`ShipView`. Consumers receive view rows through replication, so their local
source WAL and maintainer checkpoint do not describe view progress; these APIs
throw `InvalidOperationException` on a consumer.

### Derive independently on every cluster

Use `DeriveLocally` when every cluster replicates the source and deploys the
same deterministic projection version. Replicate `people`, but never
`view-adults`; each cluster owns and maintains its local view tree.

```csharp verify
var deriveTrees = new Dictionary<string, LatticeMergeMode>(StringComparer.Ordinal)
{
    ["people"] = LatticeMergeMode.LwwRegister,
};

siloBuilder.AddLatticeReplication(options =>
{
    options.ClusterId = "site-a"; // Use this cluster's stable id.
    options.ReplicationPeers = new[] { "site-b" };
    options.ReplicatedTrees = deriveTrees;
});
siloBuilder.AddLatticeViews(views => views.AddView(
    "adults",
    "people",
    new PredicateLatticeViewProjection(
        LatticePredicateTranslator.Translate<User>(user => user.Age >= 18))));
siloBuilder.ConfigureLatticeView("adults", options =>
    options.ReplicationMode = LatticeViewReplicationMode.DeriveLocally);
```

### Ship a view to source-less consumers

Use inferred `ShipView` when only the producer holds `people`. Replicate
`view-adults`, but not `people`. A cluster with a locally readable source WAL
maintains the view; a source-less consumer suppresses its maintainer and receives
the view through replication. Deploy the same tree map to every participant,
using each cluster's own `ClusterId` and outbound peers.

```csharp verify
var thinConsumerTrees = new Dictionary<string, LatticeMergeMode>(StringComparer.Ordinal)
{
    ["view-adults"] = LatticeMergeMode.LwwRegister,
};

siloBuilder.AddLatticeReplication(options =>
{
    options.ClusterId = "site-a"; // Use "site-b" on the consumer.
    options.ReplicationPeers = new[] { "site-b" };
    options.ReplicatedTrees = thinConsumerTrees;
});
siloBuilder.AddLatticeViews(views => views.AddView(
    "adults",
    "people",
    new PredicateLatticeViewProjection(
        LatticePredicateTranslator.Translate<User>(user => user.Age >= 18))));
siloBuilder.ConfigureLatticeView("adults", options =>
    options.ReplicationMode = LatticeViewReplicationMode.ShipView);
```

### Ship a view while also replicating its source

When consumers need both `people` and `view-adults`, source-WAL readability can
no longer identify one writer. Replicate both trees and set
`ShipViewProducerClusterId` to the same producer id on every cluster. Only the
cluster whose local replication `ClusterId` matches that value maintains the
view; all others suppress their maintainers even though they can read the source.
A runtime-created view in this topology must have its named options configured
at host startup before it is created.

```csharp verify
var activeSourceTrees = new Dictionary<string, LatticeMergeMode>(StringComparer.Ordinal)
{
    ["people"] = LatticeMergeMode.LwwRegister,
    ["view-adults"] = LatticeMergeMode.LwwRegister,
};

siloBuilder.AddLatticeReplication(options =>
{
    options.ClusterId = "site-a"; // Use "site-b" on the consumer.
    options.ReplicationPeers = new[] { "site-b" };
    options.ReplicatedTrees = activeSourceTrees;
});
siloBuilder.AddLatticeViews(views => views.AddView(
    "adults",
    "people",
    new PredicateLatticeViewProjection(
        LatticePredicateTranslator.Translate<User>(user => user.Age >= 18))));
siloBuilder.ConfigureLatticeView("adults", options =>
{
    options.ReplicationMode = LatticeViewReplicationMode.ShipView;
    options.ShipViewProducerClusterId = "site-a";
});
```

### Lag budget and dead-view eviction

A view holds the source WAL from the first offset it has not durably consumed:
the maintainer registers with the source log's durable consumer set before it
reads it, and the WAL GC on every silo asks it for that position on each pass, so
a view never loses an entry to a pass on a silo it does not run on (issue #4584).
It holds the WAL only up to a per-view `MaxLagBudget` (default `0`
disables it). A view that exceeds the budget - chronically slow, or a crashed
maintainer - is force-evicted: the view is rebuilt from current source state,
and its hold moves to the source heads the rebuild captures. Eviction is emitted on
`orleans.lattice.view.lag_budget_eviction`, and a `LagEvictionCooldown`
(default 30 s) prevents repeated evictions from thrashing a view that is kept
chronically over budget. Size `LatticeOptions.WalRetention` at or above the
expected steady-state view lag so the budget is a backstop rather than a routine
trigger.

### Source back-pressure

The maintainer is asynchronous, but on a busy silo its drain still competes with
the foreground writer for client-side concurrency (storage connections, threads,
the grain scheduler). To keep the view from slowing the source it derives from,
the maintainer obeys the source tree's WAL saturation signal. While the source is
`Throttled` it drains a reduced batch (`ThrottledBatchRatio` of `BatchSize`) and
defers its next background tick by `ThrottledPauseMs`; while the source is
`Saturated` it drips a small `SaturatedBatchSize` batch and defers by
`SaturatedPauseMs`. The view therefore lags more while the source is hot and
catches up once it recovers - foreground write throughput is preserved over view
freshness. Only background drains are deferred; an explicit read-your-writes
barrier (`WaitForSourceHlcAsync` / `WaitForSourceHeadAsync`) still makes progress, just
with a smaller batch. Each self-throttled pass is emitted on
`orleans.lattice.view.source_backpressure` (tagged with the observed source
regime). Set `ObeySourceBackpressure` to `false` to opt out and always drain at
full rate. The throttle engages only while the source is actually saturated, so
leaving it on costs nothing on a healthy source. Both filter and aggregation
drains, and the background tick deferral, read the signal under the physical
WAL identity they are bound to. They therefore follow the replacement source's
saturation after a resize/undo, shadow restore/revert, schema remediation or
administrative alias change (see [Source-identity rebind](#source-identity-rebind));
a stale signal under the logical alias does not throttle a different copy.

Separately from this client-side self-throttle, the maintainer's catch-up reads
no longer contend with foreground writes at the WAL grain itself. Each
`(tree, partition)` is served by a single grain activation, and the maintainer
tails it by paging through the write-ahead log. Those read pages interleave with
concurrent foreground appends to the same activation rather than serialising
ahead of them, so a maintainer that is paging over a large backlog cannot
head-of-line-block the source's foreground write path while it reads. Append
ordering is unaffected - appends remain serialised among themselves; only the
read no longer holds the activation turn for the duration of its storage
round-trip.

### Relative cost by view shape

Runtime creation and provider-backed reconstruction do not add a separate
steady-state data-path cost: after activation, runtime-created and
startup-declared views use the same maintainer. Projection shape determines the
cost. A two-run, single-silo reference-architecture cohort using the Azure
Storage emulator observed the following relative costs after 256 seed writes and
256 rewrites (32 groups for aggregates):

| Shape | Source write rate vs no view | View bytes vs source bytes | Additional peak silo memory | Stored view rows |
|-------|------------------------------|----------------------------|-----------------------------|------------------|
| Pass-through | 0.23-0.43x | 1.00x | 6-12 MiB | 256 visible |
| Approximately 10% selective filter | 0.43-0.72x | 0.11x | 8-9 MiB | 20-23 visible |
| Count, 32 groups | 0.04-0.06x | 4.12x | 34-42 MiB | 32 visible + 288 internal |
| Sum, 32 groups | 0.05-0.07x | 4.12x | 33-41 MiB | 32 visible + 288 internal |
| Exact set-union, 32 groups | 0.11-0.16x | 3.59x | 11-16 MiB | 32 visible + 288 internal |

These are relative observations, not production capacity limits: local Docker,
the emulator, entry size, group cardinality, storage latency, and concurrent
work all affect the absolute rates. Measure the intended projection and data
shape in the target environment.

Selective filters reduce stored bytes in proportion to the surviving rows, but
the maintainer still reads and evaluates every source mutation. Aggregates retain
one membership row per source key plus accumulator or inverse rows and visible
group rows. Count and sum also perform crash-idempotent atomic
membership/accumulator updates for each contribution; in this cohort that
serial read-before-write path cost more than exact set-union despite set-union's
larger exact per-group state. `AggregationMaxGroupEntries` can bound set-union,
min, and max state by accepting approximate results. Increasing
`AggregationFanout` spreads hot-group writes but also makes each materialisation
read more accumulator shards, so treat it as a contention control rather than a
free throughput improvement.

Initial backfill uses the same path. A large aggregate backfill can therefore
hold a maintainer turn long enough for an immediate create/status request to hit
a transport timeout even though the durable registration succeeded and the
view continues converging. Treat creation as asynchronous: poll view status and
apply lag, and do not infer rollback from a create-time timeout.

## Configuration

`LatticeViewOptions` is resolved per view name via
`IOptionsMonitor<LatticeViewOptions>.Get(viewName)`. A registered validator
rejects an out-of-range value when a view's options are first resolved; each
row notes its rule:

| Option | Default | Meaning |
|--------|---------|---------|
| `BatchSize` | 256 | Maximum WAL entries read from each source partition per drain pass. Must be positive. |
| `CoalesceWindow` | 50 ms | Period of the background drain timer. Must be greater than zero and at most `0xFFFFFFFE` milliseconds (about 49.7 days), the longest period a grain timer accepts. |
| `SourceIdentityBackstopInterval` | 30 s | Safety-net interval after which the maintainer re-resolves its source tree's physical identity from the registry when no alias-change notification has arrived. In steady state the source binding is event-driven (rebound the moment an alias swap commits), so this backstop only covers a missed push. See [Source-identity rebind](#source-identity-rebind). Must be greater than zero. |
| `AggregationFanout` | 1 | Aggregation views only: shards each group's accumulator into this many sub-accumulators hashed on the source key, merged at read. 1 is a single accumulator. Must be at least 1. |
| `AggregationMaxGroupEntries` | 0 | Aggregation views only: when greater than zero, bounds each `Min` / `Max` / `SetUnion` group shard (approximate mode). 0 keeps every group exact. Must not be negative. |
| `MaxStagedTransactions` | 1024 | Maximum in-flight atomic-write transactions buffered before the backstop forces a rebuild. Must be at least 1. |
| `MaxStagedBytes` | 64 MiB | Maximum buffered prepared-entry payload (key + value) before the backstop forces a rebuild. Must be at least 1. |
| `ReadHandleCacheTtl` | 1 s | How long an `ILatticeView` handle caches the resolved live view tree id before re-resolving it. Bounds the post-swap read-staleness window. A handle that itself rebuilt, reconciled or waited on a read-your-writes barrier drops its cached id, so its next read re-resolves. Must be greater than zero. |
| `OldGenerationReclaimGrace` | 5 s | How long a swapped-out view tree is retained before it is deleted. Must exceed `ReadHandleCacheTtl` so a reader holding a stale cached id still resolves a live tree. |
| `CrossTreeReadinessTimeout` | 5 s | Cross-tree atomic visibility only: how long a completed cross-tree batch waits for every present participant view before degrading to per-tree atomicity. Must be greater than zero. |
| `ReplicationMode` | `DeriveLocally` | How the view tree is made available across clusters. See [Replication modes](#replication-modes). |
| `ShipViewProducerClusterId` | `null` | Required only when `ShipView` replicates both source and view trees. The stable, case-sensitive replication cluster id of the single producer. When set it must not be empty or whitespace, and `ReplicationMode` must be `ShipView`. |
| `MaxLagBudget` | 0 | Upper bound, in committed-but-unapplied source entries, on how far the view may fall behind before it is force-evicted (WAL unpinned and rebuilt). 0 disables eviction. Must not be negative. |
| `LagEvictionCooldown` | 30 s | Minimum interval between two lag-budget evictions of the same view. A non-positive value falls back to the default. Has no effect when `MaxLagBudget` is 0. |
| `ObeySourceBackpressure` | `true` | Whether the maintainer throttles its own drain when the source tree's WAL is under saturation back-pressure (smaller batch + deferred ticks). Set to `false` to always drain at full rate. Only engages while the source is actually saturated, and does not see the saturation of a source that resolves to a different physical copy (see [Source back-pressure](#source-back-pressure)). |
| `ThrottledBatchRatio` | 0.5 | Fraction of `BatchSize` drained per pass while the source is `Throttled`. Must be within `[0, 1]`; the effective batch (rounded up) is clamped to `[1, BatchSize]`. |
| `ThrottledPauseMs` | 50 | Milliseconds background drain ticks are skipped after a pass that saw a `Throttled` source. `<= 0` disables the deferral. |
| `SaturatedBatchSize` | 16 | Drip-feed batch drained per pass while the source is `Saturated`. Must be at least 1; the effective batch is capped at `BatchSize`. |
| `SaturatedPauseMs` | 500 | Milliseconds background drain ticks are skipped after a pass that saw a `Saturated` source. `<= 0` disables the deferral. |
| `HistoryHybridFullValueWindow` | 5 min | [Durable per-key history views](history-views.md) under `Hybrid` retention only: the maximum apply-time age of a revision that keeps its full value bytes; an older revision is stored as metadata only. A non-positive value degrades `Hybrid` to metadata-only. The unnamed (default) instance's value also shapes `Hybrid` reads from the write-ahead-log history fallback of a tree that has no history view. |

Configure a single view with `ConfigureLatticeView`:

```csharp verify
siloBuilder.ConfigureLatticeView("adults", options =>
{
    options.BatchSize = 512;
    options.CoalesceWindow = TimeSpan.FromMilliseconds(100);
});
```

## Metrics

The maintainer publishes the following instruments on the `orleans.lattice`
meter, each tagged `view` (the view name) plus the derived `tenant` label:

| Instrument | Kind (unit) | Meaning |
|------------|------|---------|
| `orleans.lattice.view.apply_lag` | Histogram (`{entry}`) | Apply lag (committed-but-unapplied source entries) sampled at the end of each drain pass. |
| `orleans.lattice.view.backlog_depth` | Histogram (`{entry}`) | WAL entries read in the drain pass. |
| `orleans.lattice.view.applied` | Counter (`{write}`) | View writes applied to the view tree. |
| `orleans.lattice.view.key_collisions` | Counter (`{collision}`) | View keys that two or more distinct source keys re-mapped to in a drain batch (injectivity violation), counted once per view key per batch. |
| `orleans.lattice.view.aggregation_applied` | Counter (`{contribution}`) | Aggregation contributions folded into the view. |
| `orleans.lattice.view.aggregation_rejected` | Counter (`{contribution}`) | Aggregation contributions dropped for producing a reserved (empty or NUL-prefixed) group key. |
| `orleans.lattice.view.atomic_staging_backstop` | Counter (`{rebuild}`) | Times the bounded-buffer / retention backstop abandoned atomic staging and forced a rebuild. |
| `orleans.lattice.view.cross_tree_joint_violation` | Counter (`{degradation}`) | Cross-tree view batches that degraded to per-tree atomicity because a participant view did not become ready in time, or because the atomic-staging backstop discarded the view's registered slice. |
| `orleans.lattice.view.lag_budget_eviction` | Counter (`{eviction}`) | Views force-evicted (WAL unpinned and rebuilt) for exceeding their `MaxLagBudget`. |
| `orleans.lattice.view.source_backpressure` | Counter (`{pass}`) | Drain passes of any trigger - read-your-writes barrier drains included, not only background ticks - that shrank their batch because the source tree was under WAL saturation back-pressure. Also tagged `state` with the observed source regime (`throttled` / `saturated`). |

## Durable per-key history

A history view is an opt-in, append-only variant maintained on this same
subsystem: an **accumulative** view whose projection re-keys every source mutation
into a durable revision row at `{sourceKey}/{encodedHlc}`, so a key's full
timeline survives independently of source WAL garbage collection. The accumulative
flag suppresses the automatic version-change and range-delete rebuilds that would
otherwise collapse the timeline, and per-tree retention modes bound the storage
cost. See [Durable per-key history views](history-views.md).

## Limitations

### Counters, sets and maps

A view over a tree that holds CRDT values (counters, sets, maps and the like) is
right only directly after a rebuild. The log holds a change of such a value alone,
without the value it leads to, and a view is made from the log:

- **A filter view drops the key** at the next ordinary change, for example one
  increment of a counter or one element added to a set. It takes a change without
  a value for a key that no longer belongs into the view.
- **An aggregation or folded view ignores the change.** A new counter is not
  counted, and a group keeps its old result.
- **A change in an atomic batch** reaches the view with the value as it was when
  the batch was prepared. If the key was changed beside the batch, the view lacks
  that other change. The [delete of such a key](../lattice.replication/replication-modes.md#single-shape-per-tree)
  in a replicated tree is a change too: the view keeps the key, with the empty value.

The source tree is right in all of these cases, and the view stays wrong until it is
rebuilt. Keep the values that a view reads in a tree of plain values, or call
`ILatticeView.RebuildAsync` after the changes. A projection of your own can
recognise such a change: `LatticeMutation.Value` is `null` and
`LatticeMutation.Delta` is set. [History views](history-views.md) are not affected,
as they record the change itself.

### Further limitations

- **WAL provider required.** Views tail the commit log, so a WAL-backed lattice
  must be registered (`AddLattice` supplies an in-memory baseline; a durable WAL
  provider such as the Azure Table package can replace it).
- **An older version's range delete rebuilds a re-keyed view.** An unfiltered
  range delete that v10.6.0 or earlier logged does not list its keys, and
  escalates to a full rebuild. Later ones retract exactly and do not rebuild.
- **Single-projection filter and aggregation views.** Each view is maintained by
  one filter / re-project or aggregation projection.
- **Atomic apply does not carry TTL.** A committed atomic batch's view entries
  are written without a TTL even when the source prepared entries had one.
- **An atomic batch and a concurrent non-atomic write to the same source key
  resolve by source HLC.** Within a drain pass a committed atomic batch is applied
  after the ordinary survivors, but a staged entry whose source key took a
  higher-HLC ordinary write while its batch was staged is skipped when the batch
  flushes, so the view keeps the source's last-writer-wins outcome. A skipped
  older filter entry must not retract the newer projected key, and an older
  aggregation entry must not remove the source key from its newer group.
- **Approximate set-union cardinality is a bounded sample, not HyperLogLog.**
  `AggregationMaxGroupEntries` bounds `SetUnion` with a distinct sample; a true
  HyperLogLog estimator is a later phase.
- **A runtime view must be restart-faithful.** Filter-only predicate state is
  persisted automatically. Other stateful or delegate-backed projections need a
  host-registered provider and a payload no larger than 64 KiB. Creation and
  activation fail closed unless the reconstructed shape and version match exactly.
  Startup-declared views are exempt - they are rebuilt from their declaration.
- **Startup-declared views cannot be deleted at runtime.** `DeleteAsync` rejects a
  view that was declared through `AddLatticeViews(...)`, because the declaration
  would re-create it on the next start. Remove the declaration instead.
