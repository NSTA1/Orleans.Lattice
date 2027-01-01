---
agent_spec: "docs/agents/api/lattice.json"
---

# Lattice Public API Reference

This document is the **contract** for what each public type and method
on `Orleans.Lattice` does. It states behaviour in caller-visible terms
only - signature, return value, exceptions, and observable effect. It
does not describe how the library delivers any of those guarantees.

For the consistency classification (linearizable / strongly consistent /
snapshot / eventually consistent) of every operation, see
[Consistency](consistency.md). For implementation details, follow the
topic cross-references in each section.

> **Compression** - `ILatticeCompressor`, `LatticeCompression`, `ZstdLatticeCompressor`, and `LatticeCompressionServiceCollectionExtensions.AddLatticeCompressor` are part of the public API surface, along with the shared-dictionary compression types `ILatticeCompressionDictionaryProvider` (with its optional companion interfaces `ILatticeCompressionDictionaryCatalog`, `ILatticeActiveCompressionDictionary`, `ILatticeCompressionDictionarySink`, and `ILatticeCompressionDictionarySampler`), `OperatorSuppliedCompressionDictionaryProvider`, `ILatticeDictionaryCompressor`, `ZstdDictionaryLatticeCompressor`, the auto-trained-dictionary types `CompressionDictionaryTrainingOptions` and `AutoTrainingCompressionDictionaryProvider`, and the `AddLatticeCompressionDictionaries` / `AddLatticeCompressionDictionaryProvider` / `AddLatticeZstdDictionaryCompressor` / `AddLatticeAutoTrainingCompressionDictionary` registration helpers. They are documented in [`compression.md`](compression.md), which is the source of truth for registration, the tag-space partitioning, the shared-dictionary opt-in, runtime auto-training, and the worked example for plugging in a custom algorithm.

> **Cluster-internal queues** - `ILatticeQueue<T>`, `LatticeQueueEntry<T>`, and the `IGrainFactory.GetLatticeQueue<T>` resolver (`LatticeQueueExtensions`) are part of the public API surface. They are documented in [`queues.md`](queues.md), which is the source of truth for resolving a named queue, the bounded-FIFO eviction knob (`LatticeOptions.QueueCapacity`), and the single-coordinator throughput model.

## Setup

Install the NuGet package:

```shell
dotnet add package Orleans.Lattice
```

Import the namespace:

```csharp verify
using Orleans.Lattice;
```

Register Lattice on the silo, providing a grain-storage provider. The
callback receives the silo builder and the provider name that Lattice
grains will resolve against; register any Orleans grain-storage
provider under that name.

In-memory (development / tests):

```csharp verify
siloBuilder.AddLattice((silo, storageName) =>
    silo.AddMemoryGrainStorage(storageName));
```

Azure Table Storage (production). Requires the
`Microsoft.Orleans.Persistence.AzureStorage` and
`Orleans.Lattice.Storage.AzureTable` NuGet packages. The first
configures the grain-storage provider for tree state; the second
replaces the default in-memory WAL with a durable Azure Table-backed
provider:

```csharp verify
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.Storage.AzureTable;

var connectionString = "UseDevelopmentStorage=true";

siloBuilder.AddLattice((services, storageName) =>
{
    services.AddAzureTableGrainStorage(storageName, options =>
    {
        options.TableServiceClient = new TableServiceClient(connectionString);
    });
});

siloBuilder.AddAzureTableWalStorage(o =>
{
    o.ConnectionString = connectionString;
});
```

Managed-identity deployments can either configure each extension
independently against the same storage account, or - for the canonical
"one credential, one client" shape - share a single pre-built
`TableServiceClient` between them: `AddAzureTableGrainStorage` accepts
a pre-built `TableServiceClient(serviceUri, credential)` via its
`options.TableServiceClient` slot, and `AddAzureTableWalStorage`
accepts the same instance via `options.ServiceClient`. Hosts that prefer
per-extension wiring can instead configure `AddAzureTableWalStorage`
with `ServiceUri` + `TokenCredential` (e.g.
`new DefaultAzureCredential()`) directly on its options object. See
[WAL Storage Providers](wal-storage-providers.md) for the full set of
WAL authentication modes.

> The `AddLattice` callback configures the **grain-storage** provider
> Lattice uses for its tree state. The silo also requires an
> `IWalStorageProvider` for the write-ahead log; `AddLattice`
> registers the in-memory provider by default (suitable for
> development and single-process tests), and hosts that need
> durability across silo restarts must replace it with a persistent
> provider before going to production. See
> [WAL Storage Providers](wal-storage-providers.md) for the
> `AddAzureTableWalStorage` extension shipped by the
> `Orleans.Lattice.Storage.AzureTable` package and the
> `AddWalStorage` seam for hosting custom providers.

Per-tree options are configured via `ConfigureLattice` (see
[Configuration](configuration.md) for the full options reference and
per-tree override semantics):

```csharp verify
siloBuilder.ConfigureLattice("my-tree", o =>
{
    o.CacheTtl = TimeSpan.FromMilliseconds(100);
    o.HotShardOpsPerSecondThreshold = 500;
});
```

> **Cross-cluster replication** is layered on top of the core library
> by the `Orleans.Lattice.Replication` package via
> `AddLatticeReplication`. Peer membership (who this silo ships its
> WAL to) is configured through `LatticeReplicationOptions.ReplicationPeers`
> or a custom `IReplicationTopology` registration - both are documented
> in [Replication drivers: Peer configuration](../lattice.replication/replication-drivers.md#peer-configuration-topology-vs-replicationpeers).
> The core `LatticeOptions` surface does not carry peer state.

> Structural sizing (`MaxLeafKeys`, `MaxInternalChildren`,
> `ShardCount`) is **not** configured here. Those values are pinned
> per-tree in the registry. See [Tree Sizing](tree-sizing.md) for how
> to set them on a new or existing tree.

> For a runnable end-to-end example, see [Samples](samples.md).

### Basic usage

Once Lattice is registered on the silo, resolve an `ILattice` grain
from `IGrainFactory` using the tree's logical name as the string key:

```csharp verify
// Resolve the tree (idempotent - the same name always routes to the same tree).
var tree = grainFactory.GetGrain<ILattice>("my-tree");

// Write a value.
await tree.SetAsync("user:1", "Alice"u8.ToArray());

// Read it back (returns null when absent or tombstoned).
byte[]? value = await tree.GetAsync("user:1");

// Conditional write - insert only if the key is not already present.
byte[]? existing = await tree.GetOrSetAsync("user:1", "Bob"u8.ToArray());

// Delete (tombstones the key; returns true if it was live).
bool deleted = await tree.DeleteAsync("user:1");

// Stream a key range in strict lexicographic order.
await foreach (var key in tree.ScanKeysAsync(startInclusive: "user:", endExclusive: "user;"))
{
    Console.WriteLine(key);
}
```

Keys are `string`; values are `byte[]`. For typed payloads (POCOs,
records, DTOs) use the serializer-aware overloads in
[`TypedLatticeExtensions`](#typedlatticeextensions); they accept any
`T` and default to `JsonLatticeSerializer<T>`:

```csharp verify
await tree.SetAsync("user:1", new User("Alice", 30));
var user = await tree.GetAsync<User>("user:1");
```

For the full set of runtime and maintenance operations, see
[`ILattice`](#ilattice) below.

## `ILattice`

Obtain an `ILattice` grain from the grain factory using the tree's
logical name as the string key:

```csharp verify
var tree = grainFactory.GetGrain<ILattice>("my-tree");
```

> The per-operation consistency contract - linearizable, strongly
> consistent, snapshot, or eventually consistent - is documented in
> [Consistency](consistency.md). Per-row notes here describe
> caller-visible behaviour and the exception surface only.

### Cancellation

Every method on `ILattice` - including scans (via the
`ScanKeysAsync` / `ScanEntriesAsync` extension wrappers), range
deletes, counts, fan-out batch operations, bulk load, stateful
cursors, and all tree-lifecycle orchestrators - accepts an optional
trailing `CancellationToken cancellationToken = default` parameter.
Most signatures in the tables below omit the parameter for readability.

- A pre-cancelled token fails fast before any shard is contacted.
- Scan iterators apply `[EnumeratorCancellation]`, so
  `await foreach (...).WithCancellation(ct)` propagates correctly.
- Once a long-running coordinator (saga, resize, snapshot, reshard,
  merge) has accepted a request it drives itself to a terminal state
  and is not cooperatively cancelled.

The typed extensions in `TypedLatticeExtensions` and the streaming
`BulkLoadAsync` extension in `LatticeExtensions` also thread the
token.

### Runtime operations

These methods are used during normal application flow to read, write,
and enumerate data. They are safe to call concurrently and do not
affect tree availability.

#### Single-key

| Method | Signature | Description |
|--------|-----------|-------------|
| `GetAsync` | `Task<byte[]?> GetAsync(string key)` | Returns the value for `key`, or `null` when absent or tombstoned. Staleness is bounded by `LatticeOptions.CacheTtl` (default zero - refresh on every read). |
| `GetWithVersionAsync` | `Task<VersionedValue> GetWithVersionAsync(string key)` | Returns the value paired with its `HybridLogicalClock` version; returns a default `VersionedValue` with `null` value and zero version when absent or tombstoned. Use the returned version with `SetIfVersionAsync` for optimistic concurrency. Bypasses the read cache. |
| `ExistsAsync` | `Task<bool> ExistsAsync(string key)` | Returns `true` when `key` is live (not absent and not tombstoned). |
| `SetAsync` | `Task SetAsync(string key, byte[] value)` | Inserts or updates the value for `key`. A transient storage fault on the WAL append throws `LatticeSaturatedException` with `SaturationSource` = `WalStorageFault` and the storage provider's exception as `InnerException`; the write's outcome is then unknown (see [Saturation back-pressure](#saturation-back-pressure---latticesaturatedexception)). Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode; author values through the matching accessor instead (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `SetAsync` (TTL) | `Task SetAsync(string key, byte[] value, TimeSpan ttl)` | Inserts or updates `key` with a time-to-live. The entry is treated as tombstoned on every read once `ttl` has elapsed from the server-side write instant; physical reclamation follows `LatticeOptions.TombstoneGracePeriod`. Throws `ArgumentOutOfRangeException` when `ttl` is zero or negative, or so large that the absolute expiry would overflow. A typed `SetAsync<T>(this ILattice, string, T, TimeSpan, ILatticeSerializer<T>)` overload exists in [`TypedLatticeExtensions`](#typedlatticeextensions). Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `SetIfVersionAsync` | `Task<bool> SetIfVersionAsync(string key, byte[] value, HybridLogicalClock expectedVersion)` | Atomic compare-and-set: writes only when the entry's current version equals `expectedVersion`. Returns `true` on success, `false` on version mismatch. Pass `HybridLogicalClock.Zero` for a key that must not exist. Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `GetOrSetAsync` | `Task<byte[]?> GetOrSetAsync(string key, byte[] value)` | Inserts `value` only when `key` is absent or tombstoned. Returns the existing value when live, or `null` when the new value was written. No read-then-write race. Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `DeleteAsync` | `Task<bool> DeleteAsync(string key)` | Tombstones `key`. Returns `true` if the key was live. See [Tombstone Compaction](tombstone-compaction.md) for retention. Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `ApplyCrdtDeltaAsync` | `Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes)` | Applies a producer-side typed CRDT delta to `key` under the declared `mode`. The owning leaf resolves the registered `CrdtShape`, folds the delta into the current state via the shape's `MergeDelta`, and appends a single WAL record carrying only the delta bytes. Returns the `HybridLogicalClock` stamped on the committed entry. CRDT merges are convergent, so this surface deliberately omits the optimistic-CAS guard `SetIfVersionAsync` carries. `LatticeMergeMode.OrMap` requires a per-tree shape registered via `ISiloBuilder.AddOrMapShape<TKey, TValue>(treeName)`; the closed-shape modes (`OrSet`, `PnCounter`, `VersionVector`, `MvRegister`, `Sequence`, `OrFlag`, `RwFlag`, `GCounter`, `GSet`, `RwSet`, `MaxRegister`, and `MinRegister`) resolve through the registry's global fallback without per-tree registration. An OR-Map verb against a tree with no registered shape throws `LatticeCrdtShapeNotRegisteredException` (a subclass of `InvalidOperationException`), a deterministic host-configuration precondition that the API bindings map to a client-error status rather than a server fault. `LatticeMergeMode.LwwRegister` is rejected with `ArgumentException` - use `SetAsync` for LWW. The typed accessors listed under [CRDT value-surface accessors](#crdt-value-surface-accessors) wrap this surface and are the recommended caller-facing seam. Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication under a mode other than `mode` (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). A delta that arrives while a delete of the same key is being written to the log waits for that write, normally some milliseconds and at most until it times out (`WalFlushTimeout`, `WalAppendDispatchTimeout`). |
| `ApplyCrdtDeltaAsync` (TTL) | `Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, TimeSpan ttl)` | Time-to-live overload of `ApplyCrdtDeltaAsync`: the entry expires `ttl` after the server-side write instant, resolved to an absolute UTC instant on the accepting silo. Unlike the last-writer-wins `SetAsync` TTL path, CRDT expiry converges by an order-independent max-absolute-ticks join, so a later or concurrent TTL'd write extends the entry's life and every replica agrees on the same expiry regardless of merge order; a durable (no-TTL) write leaves any existing expiry unchanged. Throws `ArgumentOutOfRangeException` when `ttl` is zero, negative, or overflows. Every typed accessor's primary write carries a matching `TimeSpan ttl` overload. See [TTL - Per-entry TTL on CRDT writes](ttl.md#per-entry-ttl-on-crdt-writes). |

Single-key operations transparently retry when a concurrent topology
change invalidates their routing - an adaptive split or reshard that
moved the key's virtual slot to another shard, or an online resize (or
other shadow-cutover swap) that redirected the tree to a new physical
tree. The retry refreshes routing and tries again: a write for up to a
60-second wall-clock budget, a read (`GetAsync`, `GetWithVersionAsync`,
`ExistsAsync`, and `GetManyAsync`) for five sixths of the silo's response
timeout (25 seconds at the default 30), so the fault reaches the caller
before its own request times out. After the first two retries a read
waits between attempts, doubling from 1 ms up to 50 ms. Only a topology
that is still changing when the budget runs out surfaces the last internal
stale-routing fault to the caller, as an exception of a non-public type.

#### Batch

| Method | Signature | Description |
|--------|-----------|-------------|
| `GetManyAsync` | `Task<Dictionary<string, byte[]>> GetManyAsync(List<string> keys)` | Fetches multiple keys in parallel. Missing or tombstoned keys are omitted from the result. A concurrent `SetManyAtomicAsync` is observed atomically tree-wide: the fan-out is re-run when a saga commits or the shard map moves while it is in flight, optimistically bounded by `LatticeOptions.MaxScanRetries` (default 3). Exhaustion triggers one decision-gated fallback with a 30-second deadline and nonrenewed leases, so sustained saga commits alone cannot starve the read. Gate loss, expiry, uncovered registry shards or a shard-map change in that fallback fail closed with `LatticeTransactionOutcomeUnavailableException`. |
| `GetManyWithGateAccountingAsync` | `Task<GatedMultiReadResult> GetManyWithGateAccountingAsync(List<string> keys)` | Returns exactly what `GetManyAsync` returns (`GatedMultiReadResult.Values`) plus `PrunedByAccessGate`, the number of requested keys the read-path access gate removed before fan-out. Use it instead of `GetManyAsync` when you draw a conclusion from a key's absence: absence is sound only when the count is `0`, which `GatedMultiReadResult.IsComplete` reports directly. The count never names the pruned keys. See [Reading an empty range read under a gate](#reading-an-empty-range-read-under-a-gate). |
| `GetRangeReadGateCoverageAsync` | `Task<LatticeRangeReadGateCoverage> GetRangeReadGateCoverageAsync(string? startInclusive = null, string? endExclusive = null)` | Reports whether the read-path access gate admits the whole half-open range, narrows it with a key filter, or denies it outright. Use it only after an empty range read when you are about to treat emptiness as absence: only `Unrestricted` makes that conclusion sound. The classification never names withheld keys. See [Reading an empty range read under a gate](#reading-an-empty-range-read-under-a-gate). |
| `SetManyAsync` | `Task SetManyAsync(List<KeyValuePair<string, byte[]>> entries)` | Writes multiple entries in parallel. **Not atomic** - partial failure leaves the batch half-applied with no rollback. Use `SetManyAtomicAsync` when all-or-nothing semantics are required. A refused batch lists the keys that may not have landed in `LatticeSaturatedException.UnappliedKeys`, so a caller can retry only those (see [Partial admission of a batch](#saturation-back-pressure---latticesaturatedexception)). **Fails fast**: the first branch to fault surfaces at once rather than after the slowest branch settles, and sibling branches are deliberately not cancelled, so they may still be in flight when the exception is observed - re-read the affected keys rather than assuming the batch has quiesced. When no branch faults every branch is still awaited, because the per-entry `Set` events publish only once all shard writes have committed. A fault the call answers by sending the batch again itself, such as a moved shard, is not a failure: the call first waits, within `SetManyFanOutBudget`, until every branch of the refused attempt has ended ([#7093](https://github.com/NSTA1/Orleans.Lattice/issues/7093)). When `LatticeOptions.SetManyFanOutBudget` (the multi-shard fan-out; 30 s by default) or `SetManyEnvelopeBudget` (the whole call; unbounded by default) runs out, the call is refused with `LatticeSaturatedException` (`SaturationSource` = `SetManyFanOut` or `SetManyEnvelope`) and nothing is rolled back (see [Saturation back-pressure](#saturation-back-pressure---latticesaturatedexception)). A transient storage fault on a WAL append is refused the same way with `SaturationSource` = `WalStorageFault`; its listed keys may or may not have landed. Per-leaf batches collapse their per-key WAL grain hops into a single batched dispatch (see [WAL - Batched leaf write path](wal.md#batched-leaf-write-path)). Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `ApplyCrdtDeltaManyAsync` | `Task ApplyCrdtDeltaManyAsync(List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode)` | Applies multiple typed CRDT deltas, fanning out to shards in parallel and collapsing each leaf's slice into a single batched WAL dispatch, so an N-key batch costs one commit-log round trip per leaf instead of N. The batched counterpart of `ApplyCrdtDeltaAsync` and the CRDT counterpart of `SetManyAsync`. The merge mode is declared once for the whole batch rather than per entry, because a tree resolves exactly one CRDT shape - mixing shapes within a tree converges locally but diverges at replication. **Not atomic** - a partial failure leaves the batch half-applied; because every entry folds a delta rather than overwriting a value, a caller retry converges instead of clobbering a concurrent writer. Use the staged cross-tree atomic path (`LatticeAtomicWriteBuilder.SetMany`) when all-or-nothing semantics are required. `LatticeMergeMode.LwwRegister` is rejected with `ArgumentException` - use `SetManyAsync` for LWW. Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication under a mode other than `mode` (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `SetManyAtomicAsync` | `Task SetManyAtomicAsync(List<KeyValuePair<string, byte[]>> entries)` | Atomically writes multiple entries: on success every key holds its new value, on any failure every key holds its pre-saga value. Concurrent readers observe the saga atomically tree-wide and across every cluster the tree replicates to. Throws `ArgumentException` on duplicate keys or null values; before the saga starts, an entry that violates `LatticeOptions.MaxKeyLength` or `MaxValueSizeBytes` throws `ArgumentException` and an enforcing `MaxLiveKeys` or `MaxEstimatedBytes` cap throws `LatticeQuotaExceededException`; throws `InvalidOperationException` when compensation completes for a failed write, `LatticeSaturatedException` (`SaturationSource` = `AtomicWriteSaga`) when the saga stops on saturation or on a transient storage fault, which is then the `InnerException` chain's `WalStorageFault` refusal - retry under the same `operationId` to resume, and `LatticeStateWriteFailedException` when a saga state write keeps losing an optimistic-concurrency check through the call's bounded re-attach attempts (see [Exception reference](#exception-reference)). After completion, saga state is retained for `LatticeOptions.AtomicWriteRetention` (default 48 h). See [Atomic Writes](atomic-writes.md). Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `SetManyAtomicAsync` (idempotency key) | `Task SetManyAtomicAsync(List<KeyValuePair<string, byte[]>> entries, string operationId)` | Caller-supplied idempotency-key overload. Re-submitting the same `operationId` re-attaches to the original saga and inherits its outcome, turning a transport-level failure - or a `LatticeStateWriteFailedException` whose `Conflict` is `true` - into a safe client retry. The write-size and quota checks run before the call re-attaches, so a retry can be refused by a bound in force at retry time before it observes the original outcome. The `operationId` is bound to the exact sorted key set of the first call; mismatched key sets throw `LatticeIdempotencyKeyMismatchException` (a subclass of `InvalidOperationException`). Reordering keys or changing values is allowed. `operationId` must not be null, empty, or whitespace and must not contain `'/'`; otherwise throws `ArgumentException`. See [Atomic Writes - Caller-supplied idempotency keys](atomic-writes.md#caller-supplied-idempotency-keys). Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `SetManyAtomicAsync` (mixed set + delete) | `Task SetManyAtomicAsync(List<KeyValuePair<string, byte[]>> upserts, IReadOnlyList<string> deletes, string operationId)` | Mixed atomic batch: applies the `upserts` and the `deletes` all-or-nothing in one visibility flip, so no reader observes a partial set/delete. Each delete is staged as a tombstone that becomes visible on commit and is dropped on abort, riding the same saga terminal as the upserts. The defining use is a re-key retraction (move a row from view key A to view key B by upserting B and deleting A atomically). The fingerprinted key set is the union of upsert and delete keys; a key may not appear in both, and either collection may be empty. Same idempotency and retention semantics as the keyed overload. See [Atomic Writes](atomic-writes.md). Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `DeleteRangeAsync` | `Task<int> DeleteRangeAsync(string startInclusive, string endExclusive)` | Tombstones every live key in [`startInclusive`, `endExclusive`), wherever an adaptive split has moved it. Returns how many live keys it deleted; copies that a split left on the old shard are not counted. While a shard split or merge is moving keys, the number can be wrong for the keys it moves: some may be counted twice or not at all ([#6984](https://github.com/NSTA1/Orleans.Lattice/issues/6984)); the keys are deleted correctly. Reads the tree registry twice per call, to confirm its shard map before and after the walks, and throws `TimeoutException` if the map does not settle: part of the range may then be deleted, and repeating the call is safe. For resumable or crash-safe range deletes, use [`OpenDeleteRangeCursorAsync`](#stateful-cursors). Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). A value written at the same time either stays or is deleted with the range. A counter or other CRDT value that is changed while the delete is on its way is deleted with the change, or holds only what came later. Two kinds of range delete leave such a value alone, with its old part: one with a predicate, and one with an [idempotency key](#idempotency-keys-and-retry-policy), whose stamp is the caller's. After a `TimeoutException` or a cancelled call some of the deletes can still take effect ([#7033](https://github.com/NSTA1/Orleans.Lattice/issues/7033)). |
| `CountAsync` | `Task<int> CountAsync()` | Returns the exact live key count across all shards under the topology snapshot observed during the call. A concurrent `SetManyAtomicAsync` is observed atomically (included or excluded as a unit). Bounded by `LatticeOptions.MaxScanRetries` (default 3); throws `InvalidOperationException` on retry exhaustion. While a resize, a split or a merge of the tree is switching over, all three count calls wait for it, for up to five sixths of the silo's response timeout (25 seconds by default, never more than a minute), and then throw `TimeoutException`; counting again later works. |
| `CountAsync` (ranged) | `Task<int> CountAsync(string? startInclusive, string? endExclusive)` | Advanced ranged variant (hidden from IntelliSense). Counts only live keys in the half-open range [`startInclusive`, `endExclusive`); a `null` bound is unbounded on that side, so `(null, null)` matches the unbounded `CountAsync()`. Reuses the whole-tree count machinery - fully-covered leaves contribute their full count and only boundary leaf(s) are partial-counted, so no keys are materialised across the wire - and carries the identical strong-consistency and concurrent-split guarantees. Used internally by aggregation `ILatticeView.CountAsync` to count materialised group values above the reserved-row floor. |
| `CountPerShardAsync` | `Task<IReadOnlyList<int>> CountPerShardAsync()` | Returns the per-shard live-key count, one entry per physical shard in ascending shard-index order. A position is a shard index only while the indices run contiguously from 0, which a shard consolidation that folds a shard away breaks, so read the indices from `GetRoutingAsync` to address a shard. Same consistency guarantees as `CountAsync`. Useful for diagnostics and load-balancing analysis. |

#### Enumeration

Long-running scans use the resilient extension wrappers on
`ILattice`. Each iterator survives mid-scan reconnects (silo
failover, idle expiry, cold start) and resumes deterministically -
no duplicates, no gaps, original ordering preserved.

| Method | Signature | Description |
|--------|-----------|-------------|
| `ScanKeysAsync` | `IAsyncEnumerable<string> ScanKeysAsync(this ILattice, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, int? maxAttempts = null)` | Streams live keys in strict lexicographic order. `prefetch=true` (or `null` with `LatticeOptions.PrefetchKeysScan = true`) overlaps the next page fetch with the current page consumption. `maxAttempts` overrides the wrapper's reconnect budget (default `LatticeExtensions.DefaultScanReconnectAttempts = 8`) and, capped at `LatticeExtensions.DefaultScanStallResumeAttempts = 2`, its budget for resuming a `ScanPageStalledException`; `maxAttempts: 0` disables both. The reconnect budget counts consecutive reopens and is replenished whenever the walk yields a record, and a single enumeration takes at most `LatticeExtensions.DefaultScanReconnectCeiling = 1024` reconnects in total (or `maxAttempts`, if larger), so a long walk that keeps making progress is not failed by aborts spread across its life. The stall budget likewise counts consecutive stalls and is replenished whenever the walk yields a record, and a single enumeration takes at most `LatticeExtensions.DefaultScanStallResumeCeiling = 64` stall resumptions in total. A stalled scan resumes from its last yielded key after a backoff derived from the stall's reported ceiling, and rethrows the stall once either bound is spent, so it either yields the full range or rethrows the stall - it never returns a short prefix as though the range were complete. A concurrent `SetManyAtomicAsync` is observed atomically across every page of each uninterrupted underlying enumeration; a transparent reconnect or stall resume reopens the scan under a freshly captured saga-decision view, so a saga that commits in between can be visible in only the part of the range yielded after the resume. Use a [point-in-time cursor](#point-in-time-cursors) when one view must cover the whole range. |
| `ScanEntriesAsync` | `IAsyncEnumerable<KeyValuePair<string, byte[]>> ScanEntriesAsync(this ILattice, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, int? maxAttempts = null)` | Streams live key-value entries in strict lexicographic key order. `prefetch` is gated by `LatticeOptions.PrefetchEntriesScan` (separate flag from keys because entry pages also carry `byte[]` values). Same atomic-visibility, reconnect, and stall-resume guarantees as `ScanKeysAsync`. |
| `DeleteRangeAsync` | `Task<int> DeleteRangeAsync(this ILattice, string startInclusive, string endExclusive, int stepSize, int? maxAttempts = null, CancellationToken cancellationToken = default)` | Resiliently drains a delete-range cursor over the half-open range `[startInclusive, endExclusive)` to completion, returning the total number of keys tombstoned. Deletes in batches of `stepSize` (required, and it must be positive - a call without it binds to the single-call `ILattice.DeleteRangeAsync` instead) and, if the durable enumerator is lost mid-drain (`EnumerationAbortedException`), transparently reopens a fresh cursor over the same range and continues; already-tombstoned keys are skipped on reopen, so a reopen counts no key twice. `maxAttempts` overrides the reconnect budget (default `LatticeExtensions.DefaultScanReconnectAttempts = 8`). A `ScanPageStalledException` is not retried: it propagates to the caller. Both bounds are required. Authorization is all-or-nothing across the span (`LatticeOperation.RangeDelete`): a caller who may not delete the whole range is denied and nothing is removed. Prefer this one-shot helper over hand-rolling an `OpenDeleteRangeCursorAsync` / `DeleteRangeStepAsync` loop when you simply need a range gone. |

Prefer the resilient `DeleteRangeAsync` drain helper over an
`OpenDeleteRangeCursorAsync` / `DeleteRangeStepAsync` loop when you
simply need a whole range removed; it reopens the cursor across a
transient enumerator loss so a large purge completes rather than
aborting part-way.

```csharp verify
int removed = await tree.DeleteRangeAsync("repo/r1/", "repo/r1/\uffff", stepSize: 256);
Console.WriteLine($"tombstoned {removed} keys");
```

#### Scan reliability

`CountAsync`, `CountPerShardAsync`, `ScanKeysAsync`, and
`ScanEntriesAsync` use a bounded retry budget
(`LatticeOptions.MaxScanRetries`, default 3) to reconcile against
concurrent topology changes. If the topology continues to mutate
beyond the budget, the call throws `InvalidOperationException` rather
than returning a silently incomplete result. Under default settings
(`MaxConcurrentAutoSplits = 2`, `HotShardSplitCooldown = 2 min`)
exhaustion is not a realistic operational concern.

Three options for multi-minute exports in aggressively split-prone
workloads:

1. Raise `LatticeOptions.MaxScanRetries`.
2. Wrap the scan in an application-level retry that resumes from the
   last successfully yielded key using `startInclusive`.
3. Use a **stateful cursor** (below). A cursor checkpoints
   server-side after every page and survives silo failover, client
   restart, and topology changes without caller retry code.

### Stateful cursors

`ILattice` exposes a stateful cursor API for long-running scans and
resumable range deletes that survive silo failovers, client restarts,
and topology changes. Each cursor is a server-side, checkpointed
iterator identified by an opaque GUID returned at open time. See
[Durable Cursors](durable-cursors.md) for the full design and cost
model.

#### Method reference

| Method | Signature | Description |
|--------|-----------|-------------|
| `OpenKeyCursorAsync` | `Task<string> OpenKeyCursorAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false)` | Opens a key-enumeration cursor and returns a server-assigned opaque cursor ID. `null` bounds are unbounded; `reverse=true` walks descending. `pointInTime=true` keeps the saga decisions of the open for every page; it is not one view of the tree (see [Point-in-time cursors](#point-in-time-cursors)). |
| `OpenKeyCursorWherePredicateAsync` | `Task<string> OpenKeyCursorWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false)` | Hidden raw-IR overload. Persists `predicate` on the cursor spec so every page yields only keys whose value matches server-side; composes with point-in-time mode. Prefer the typed predicate cursor extensions unless you already own a `LatticePredicateNode`. |
| `OpenEntryCursorAsync` | `Task<string> OpenEntryCursorAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false)` | Opens an entry-enumeration cursor (key + value pairs). Same bounds, direction, and point-in-time semantics as `OpenKeyCursorAsync`. |
| `OpenEntryCursorWherePredicateAsync` | `Task<string> OpenEntryCursorWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false)` | Hidden raw-IR overload. Persists `predicate` on the cursor spec so every page yields only entries whose value matches server-side. |
| `OpenSnapshotKeyCursorAsync` | `Task<string> OpenSnapshotKeyCursorAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false)` | Opens a **zero-observable-writes snapshot** key-enumeration cursor. At open time it captures a frozen baseline of every shard's projection, plus a tree-wide `LatticeSnapshotCoordinate` (tree map version, per-shard WAL heads, registry HLC, and the per-open baseline token), and serves every page from those frozen baselines rather than replaying the WAL, so a later WAL trim cannot perturb the view. Subsequent foreground writes, saga commits, range deletes, and replication applies are invisible to this cursor. Open-time cost is gated by `LatticeOptions.MaxSnapshotReplayEntries`, compared against the deepest shard's baseline row count; failure throws `LatticeSnapshotReplayBudgetExceededException`, from the open or from the next page. The capture runs in the background on the cursor grain, so the open returns within a bounded wait however wide or loaded the tree is; pages read before the capture completes are empty with `HasMore = true` (see [Deferred open](snapshot-cursors.md#deferred-open)). A tree whose saturation signal reads `Saturated` sheds the open with `LatticeSaturatedException` (see [Saturation back-pressure](#saturation-back-pressure---latticesaturatedexception)); the shed never fires on an aliased tree, because it looks the signal up under the logical tree id (see [Resolution and scope](wal-saturation-signal.md#resolution-and-scope)). The cursor registers with `IWalCursorRegistry` for its lifetime, but that registration does not hold back WAL trimming (see [WAL retention](snapshot-cursors.md#wal-retention)). See [Snapshot cursors](snapshot-cursors.md). |
| `OpenSnapshotKeyCursorWherePredicateAsync` | `Task<string> OpenSnapshotKeyCursorWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false)` | Hidden raw-IR overload. Persists `predicate` on the cursor spec so every frozen-baseline snapshot page yields only matching keys. |
| `OpenSnapshotEntryCursorAsync` | `Task<string> OpenSnapshotEntryCursorAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false)` | Opens a zero-observable-writes snapshot entry cursor. Same isolation guarantees and open-time cost gate as `OpenSnapshotKeyCursorAsync`. |
| `OpenSnapshotEntryCursorWherePredicateAsync` | `Task<string> OpenSnapshotEntryCursorWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false)` | Hidden raw-IR overload. Persists `predicate` on the cursor spec so every frozen-baseline snapshot page yields only matching entries. |
| `OpenDeleteRangeCursorAsync` | `Task<string> OpenDeleteRangeCursorAsync(string startInclusive, string endExclusive)` | Opens a resumable range-delete cursor. Both bounds are **required** (non-null). Reverse mode is not supported. Throws `ArgumentException` on null bounds or a reverse spec. |
| `OpenDeleteRangeCursorWherePredicateAsync` | `Task<string> OpenDeleteRangeCursorWherePredicateAsync(LatticePredicateNode predicate, string startInclusive, string endExclusive)` | Hidden raw-IR overload. Each `DeleteRangeStepAsync` tombstones only in-range keys whose value matches `predicate`; the cursor persists the IR across failover, and each step records the matched key set in the WAL so replay and replication do not re-evaluate it. Prefer the typed predicate range-delete extension. |
| `NextKeysAsync` | `Task<LatticeCursorKeysPage> NextKeysAsync(string cursorId, int pageSize)` | Returns up to `pageSize` keys and advances the cursor. `HasMore=false` signals exhaustion. Throws `ArgumentOutOfRangeException` for non-positive `pageSize`; throws `InvalidOperationException` if the cursor was opened for a different kind or has been closed. |
| `NextEntriesAsync` | `Task<LatticeCursorEntriesPage> NextEntriesAsync(string cursorId, int pageSize)` | Returns up to `pageSize` entries and advances the cursor. Same error surface as `NextKeysAsync` with expected kind `Entries`. |
| `DeleteRangeStepAsync` | `Task<LatticeCursorDeleteProgress> DeleteRangeStepAsync(string cursorId, int maxToDelete)` | Deletes up to `maxToDelete` keys in a single step. `IsComplete=true` when the full range has been drained; subsequent calls return `DeletedThisStep=0`. Throws `InvalidOperationException` if the cursor is not of kind `DeleteRange`. |
| `CloseCursorAsync` | `Task CloseCursorAsync(string cursorId)` | Closes the cursor, clears its state, and deactivates the grain. Idempotent. |

#### Return types

| Type | Members | Description |
|------|---------|-------------|
| `LatticeCursorKeysPage` | `IReadOnlyList<string> Keys`, `bool HasMore` | A page returned by `NextKeysAsync`. Keys are in the cursor's scan order. |
| `LatticeCursorEntriesPage` | `IReadOnlyList<KeyValuePair<string, byte[]>> Entries`, `bool HasMore` | A page returned by `NextEntriesAsync`. |
| `LatticeCursorDeleteProgress` | `int DeletedThisStep`, `int DeletedTotal`, `bool IsComplete` | Returned by `DeleteRangeStepAsync`. `DeletedTotal` accumulates across every step. |
| `LatticeCursorKind` | `Keys`, `Entries`, `DeleteRange` | The kind of scan a cursor performs. |
| `LatticeCursorSpec` | `Kind`, `StartInclusive`, `EndExclusive`, `Reverse`, `PointInTime`, `ZeroObservableWrites`, `Predicate` | Immutable cursor specification, frozen at open time. `ZeroObservableWrites=true` selects the frozen-baseline snapshot path; `PointInTime=true` selects the registry-snapshot path; both `false` is the live path. `Predicate` is the optional server-side predicate IR a predicate cursor applies to every page it yields (or, for a `DeleteRange` cursor, to every key it tombstones); `null` means unfiltered. |
| `LatticeSnapshotCoordinate` | `long TreeMapVersion`, `IReadOnlyDictionary<int, long> PerShardWalOffsets`, `HybridLogicalClock RegistrySnapshotHlc`, `IReadOnlyDictionary<int, IReadOnlyList<long>>? PerShardPerPartitionWalOffsets`, `ShardMap? PinnedShardMap`, `Guid SnapshotBaselineToken`, `string? PhysicalTreeId`, `IReadOnlyList<Guid>? UndecidedSagaIds` | Tree-wide snapshot coordinate captured at `OpenSnapshot*CursorAsync` time. Records the routing map (`PinnedShardMap`, at `TreeMapVersion`), every shard's WAL head (as a per-shard scalar and per WAL partition - diagnostic bounds that hold back no WAL trimming), the registry HLC (a diagnostic anchor the current build always records as `HybridLogicalClock.Zero`), the per-open token that identifies the frozen baselines the cursor reads, the physical tree id they were captured against, so paging is deterministic across silo failovers, and the atomic writes the snapshot found pending and undecided at its decision gate - and so holds pre-saga - which an incremental backup layered on it looks up again (`null` on a coordinate persisted before the slot existed). Two public constructors take the tree map version, either the per-shard scalar or the per-partition WAL heads, and the registry HLC. |
| `LatticeScopedCursor` | `LatticeScopedCursor(ILattice lattice, string cursorId)`, `string Id`, `ValueTask DisposeAsync()`, implicit conversion to `string` | `IAsyncDisposable` wrapper returned by the `LatticeExtensions.Open*CursorScopeAsync` family. Disposing the scope calls `CloseCursorAsync` exactly once; idempotent. The implicit `string` conversion lets a scope be passed directly to `NextKeysAsync` / `NextEntriesAsync` / `DeleteRangeStepAsync`. Does **not** change the durability contract of the underlying cursor; for cursors whose ID must survive a process boundary, keep using the raw `Open*CursorAsync` / `CloseCursorAsync` shape. |

#### Scoped cursor extensions

`LatticeExtensions` exposes an `IAsyncDisposable`-returning overload
for every `Open*CursorAsync` method. They are pure conveniences -
the underlying cursor grain semantics are unchanged - but they
let callers whose cursor lifetime fits in one stack frame avoid the
`try` / `finally` boilerplate.

| Method | Signature | Description |
|--------|-----------|-------------|
| `OpenKeyCursorScopeAsync` | `Task<LatticeScopedCursor> OpenKeyCursorScopeAsync(this ILattice, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false, CancellationToken cancellationToken = default)` | Scoped variant of `OpenKeyCursorAsync`. |
| `OpenEntryCursorScopeAsync` | `Task<LatticeScopedCursor> OpenEntryCursorScopeAsync(this ILattice, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false, CancellationToken cancellationToken = default)` | Scoped variant of `OpenEntryCursorAsync`. |
| `OpenSnapshotKeyCursorScopeAsync` | `Task<LatticeScopedCursor> OpenSnapshotKeyCursorScopeAsync(this ILattice, string? startInclusive = null, string? endExclusive = null, bool reverse = false, CancellationToken cancellationToken = default)` | Scoped variant of `OpenSnapshotKeyCursorAsync`. |
| `OpenSnapshotEntryCursorScopeAsync` | `Task<LatticeScopedCursor> OpenSnapshotEntryCursorScopeAsync(this ILattice, string? startInclusive = null, string? endExclusive = null, bool reverse = false, CancellationToken cancellationToken = default)` | Scoped variant of `OpenSnapshotEntryCursorAsync`. |
| `OpenDeleteRangeCursorScopeAsync` | `Task<LatticeScopedCursor> OpenDeleteRangeCursorScopeAsync(this ILattice, string startInclusive, string endExclusive, CancellationToken cancellationToken = default)` | Scoped variant of `OpenDeleteRangeCursorAsync`. |

```csharp verify
await using var scope = await tree.OpenEntryCursorScopeAsync();
while (true)
{
    var page = await tree.NextEntriesAsync(scope, pageSize: 500);
    foreach (var (k, v) in page.Entries)
        Console.WriteLine($"{k}={v.Length} bytes");
    if (!page.HasMore) break;
}
// scope.DisposeAsync() runs here.
```

#### Ordering and visibility

- Each step yields keys in strict lexicographic order. Once a key has
  been yielded by a cursor it is never re-yielded by the same cursor.
- In **live mode** (`pointInTime: false`, the default), values reflect
  the latest committed state at the moment each key is yielded. A
  saga that commits between two pages may have its keys split across
  the pre-commit and post-commit pages.
- In **point-in-time mode** (`pointInTime: true`), every page reads
  with the saga decisions captured when the cursor was opened. A saga that
  commits between two pages can still be shown in part, because its values
  replace the old ones once it has committed. Use a snapshot cursor to see a
  saga whole or not at all.

#### Idle TTL and self-cleanup

Cursors auto-clean if `CloseCursorAsync` is never called. Each
successful call slides an idle-TTL reminder
(`LatticeOptions.CursorIdleTtl`, default 48 h). When the reminder
fires without intervening activity the cursor grain clears its state
and deactivates.

```csharp verify
siloBuilder.ConfigureLattice(o => o.CursorIdleTtl = TimeSpan.FromHours(6));
```

Minimum effective interval is **1 minute** (Orleans reminder
granularity); smaller values are clamped. Set
`CursorIdleTtl = Timeout.InfiniteTimeSpan` to disable auto-cleanup.

#### Example - resumable export across a silo failover

```csharp verify
var cursorId = await tree.OpenEntryCursorAsync();
while (true)
{
    var page = await tree.NextEntriesAsync(cursorId, pageSize: 500);
    foreach (var (k, v) in page.Entries)
        Console.WriteLine($"{k}={v.Length} bytes");
    if (!page.HasMore) break;
}
await tree.CloseCursorAsync(cursorId);
```

If the client crashes mid-export it can persist the `cursorId` and
resume on restart - the cursor grain reactivates on demand.

#### Example - bounded, resumable range delete

```csharp verify
var cursorId = await tree.OpenDeleteRangeCursorAsync("2024/", "2025/");
int total = 0;
while (true)
{
    var progress = await tree.DeleteRangeStepAsync(cursorId, maxToDelete: 1000);
    total = progress.DeletedTotal;
    if (progress.IsComplete) break;
}
await tree.CloseCursorAsync(cursorId);
Console.WriteLine($"Deleted {total} keys.");
```

#### Error surface

| Call | Condition | Exception |
|------|-----------|-----------|
| `OpenDeleteRangeCursorAsync` | `startInclusive` or `endExclusive` is `null` | `ArgumentException` |
| `OpenDeleteRangeCursorAsync` | `reverse=true` passed through the internal spec | `ArgumentException` |
| `Open*` (point-in-time) | `pointInTime=true` passed for a `DeleteRange` cursor | `ArgumentException` |
| `Open*` (point-in-time) | A saga decision registry shard the snapshot touches would exceed `LatticeOptions.MaxPinnedSagaDecisions` | `LatticeCursorRegistryPinExhaustedException` |
| `OpenSnapshot*CursorAsync`, or the first page of a snapshot cursor | The deepest shard's frozen baseline would exceed `LatticeOptions.MaxSnapshotReplayEntries` rows | `LatticeSnapshotReplayBudgetExceededException` |
| `OpenSnapshot*CursorAsync` | The saturation signal of the WAL partition backing the cursor's starting position reads `Saturated` and `LatticeOptions.ShedSnapshotOpensWhenSaturated` is on (the default); never on an aliased tree (see [Resolution and scope](wal-saturation-signal.md#resolution-and-scope)) | `LatticeSaturatedException` (`SaturationSource` = `SnapshotCursorOpen`) |
| `Next*` (snapshot) | A shard's frozen baseline can no longer be loaded - it was lost before it became durable, or reclaimed after `LatticeOptions.SnapshotBaselineTtl` of inactivity; open a fresh snapshot cursor | `LatticeSnapshotExpiredException` |
| `DeleteRangeAsync` (extension) | `startInclusive` or `endExclusive` is `null` | `ArgumentNullException` |
| `DeleteRangeAsync` (extension) | `stepSize` <= 0 | `ArgumentOutOfRangeException` |
| `DeleteRangeAsync` (extension) | Enumerator lost more than `maxAttempts` times | `EnumerationAbortedException` (rethrown after the budget is exhausted) |
| Any `Open*` | Re-open with a different spec on the same cursor ID | `InvalidOperationException` |
| `Next*` / `DeleteRangeStep*` | Cursor kind mismatch | `InvalidOperationException` |
| `Next*` / `DeleteRangeStep*` | Cursor was closed | `InvalidOperationException` |
| `Next*` / `DeleteRangeStep*` | `pageSize` / `maxToDelete` <= 0 | `ArgumentOutOfRangeException` |
| `Next*` (point-in-time) | Pin lifetime exceeded `LatticeOptions.MaxCursorSnapshotPinTtl` | `LatticeCursorSnapshotExpiredException` |

#### Point-in-time cursors

`OpenKeyCursorAsync` and `OpenEntryCursorAsync` accept a
`pointInTime` flag. When set, every page issued by the cursor reads
with the saga decisions captured at open time. They hide a
`SetManyAtomicAsync` batch that commits later only until its values are
ordinary rows, which is usually a moment after the commit. A later page
then shows them, so a batch that commits between two pages can be shown in
part.

The same holds for `ScanKeysAsync` / `ScanEntriesAsync`. For a batch
whole or not at all, use a call that reads all its keys at once
(`GetManyAsync`, `CountAsync`, `CountPerShardAsync`) or a
[snapshot cursor](snapshot-cursors.md). See
[Scans beside an atomic batch](consistency.md#scans-beside-an-atomic-batch).

`DeleteRange` cursors cannot be opened in point-in-time mode (range
deletes are mutations, not snapshot reads).

Three independent caps bound the registry footprint of point-in-time
cursors:

| Cap | Default | Effect |
|-----|---------|--------|
| `LatticeOptions.CursorIdleTtl` | 48 h | Cursor idle-TTL reminder releases the pin on inactivity. |
| `LatticeOptions.MaxCursorSnapshotPinTtl` | 7 d | Hard cap on a single pin's lifetime. A live cursor slides this on every step; a stalled cursor surfaces `LatticeCursorSnapshotExpiredException` on its next call. |
| `LatticeOptions.MaxPinnedSagaDecisions` | 100 000 | Footprint cap on the saga decisions pinned across all live point-in-time cursors, enforced by each saga decision registry shard of the tree: one cap for the whole tree with the default single shard (`TxRegistryShardCount = 1`), and one for each shard and for the legacy registry with more. `OpenKeyCursorAsync` / `OpenEntryCursorAsync`, or their `WherePredicate` variants, opened with `pointInTime: true` throw `LatticeCursorRegistryPinExhaustedException` if accepting the snapshot would breach the cap on any shard it touches. With a single shard no pin is installed; when the snapshot spans several, a shard that accepted its part of the pin keeps it until the pin expires after `MaxCursorSnapshotPinTtl` - never, when that cap is disabled. |

```csharp verify
var cursorId = await tree.OpenEntryCursorAsync(
    startInclusive: null,
    endExclusive: null,
    reverse: false,
    pointInTime: true);
try
{
    while (true)
    {
        var page = await tree.NextEntriesAsync(cursorId, pageSize: 500);
        foreach (var (k, v) in page.Entries)
            Console.WriteLine($"{k}={v.Length} bytes");
        if (!page.HasMore) break;
    }
}
finally
{
    await tree.CloseCursorAsync(cursorId);
}
```

See [Durable Cursors - Point-in-time cursors](durable-cursors.md#point-in-time-cursors)
for the full design.

### Maintenance operations

These methods manage tree structure and lifecycle. Several of them
**take the tree offline** - reads and writes throw
`InvalidOperationException` while the operation is in progress. Plan
maintenance windows accordingly.

#### Bulk loading

| Method | Signature | Description |
|--------|-----------|-------------|
| `BulkLoadAsync` | `Task BulkLoadAsync(IReadOnlyList<KeyValuePair<string, byte[]>> entries)` | One-shot bottom-up bulk load into an **empty** tree. Entries are sorted internally. Throws `InvalidOperationException` on the second and subsequent calls (every shard must still be empty). Not safe to use as a streaming-append primitive - for continuous ingestion, use `SetAsync` or the streaming `BulkLoadAsync` extension on [`LatticeExtensions`](#latticeextensions). See [Bulk Loading](bulk-loading.md). Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). |
| `BulkAppendChunkAsync` | `Task<int> BulkAppendChunkAsync(string operationId, IReadOnlyList<KeyValuePair<string, byte[]>> sortedEntries)` | Appends one chunk of a bulk load and returns the number of entries appended after any write interception. The idempotent, resumable primitive underneath the streaming `BulkLoadAsync` extension: a per-shard operation id of the form `"{operationId}-{shardIndex}-{hash of the keys}"` is derived and each shard records its last completed id, so re-driving the **same** chunk is a no-op while its keys stay on their shards. Re-driving an older chunk that a later chunk has superseded on a shard is a no-op too: when a shard holds every entry at or below its highest live key with the identical value, it skips them as already grafted (issue #5460); a chunk that changes any of those values is applied. Keys should ascend within a chunk and across the stream; a chunk that does not is merged into the leaves that own its keys, last-writer-wins on each key's stamp, and never refused (issue #5610; see [Rows the append meets](bulk-loading.md#rows-the-append-meets)). Enforces the whole-tree `LatticeOperation.BulkLoad` gate. Throws `ArgumentException` when `operationId` is null or empty and `ArgumentNullException` when `sortedEntries` is null; an empty chunk returns `0`. Throws `LatticeReplicationModeMismatchException` when the tree is declared for cross-cluster replication as a typed CRDT mode (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)). See [Bulk Loading](bulk-loading.md#resumable-chunked-bulk-load-bulkappendchunkasync). |

#### Tree lifecycle

| Method | Signature | Description |
|--------|-----------|-------------|
| `TreeExistsAsync` | `Task<bool> TreeExistsAsync()` | Returns `true` if this tree is registered. A tree is registered on first use (its first options resolution or shard-root operation, reads included) and unregistered when its purge completes. Authorized as a whole-tree `Read`: a caller the access gate denies is told `false` rather than refused, so existence is never disclosed to an unauthorized caller. |
| `GetAllTreeIdsAsync` | `Task<IReadOnlyList<string>> GetAllTreeIdsAsync()` | Returns all registered tree IDs in sorted order. System trees (`_lattice_*`) are excluded. Physical trees created by `ResizeAsync` / `SnapshotAsync` are included. Authorized as a whole-tree `Read` of the tree the call is addressed to. When a tenancy add-on's enumeration filter is active and the caller has asserted an active tenant, the list is pruned to the trees that tenant may observe. |
| `DeleteTreeAsync` | `Task DeleteTreeAsync()` | Soft-deletes the tree. Data is retained for `LatticeOptions.SoftDeleteDuration` before purge. Idempotent: a call on an id already recorded as deleted is a no-op. A tree created again under the id of a purged one is a new, live tree, and deleting it deletes it (see [Reusing a purged tree ID](tree-deletion.md#reusing-a-purged-tree-id)). WARNING: **Takes the tree offline** - reads and writes throw `InvalidOperationException` until `RecoverTreeAsync`. Acts on the logical tree: on a tree a resize, a shadow-cutover restore or a schema remediation has aliased to a physical copy, it deletes the live copy the alias targets and pins that copy for the recovery and purge that follow (see [Deleting an aliased tree](tree-deletion.md#deleting-an-aliased-tree)). Throws `InvalidOperationException` when the alias targets a copy that was not created for this tree or that another tree also aliases, when another tree aliases this one, while a resize, restore or remediation holds the tree's alias, or when one or more materialised views derive from this tree; tear those views down first via `ILatticeViewFactory.DeleteAsync` (see [Materialised views](materialised-views.md#deleting-a-source-tree-that-has-views)). See [Tree Deletion](tree-deletion.md). |
| `RecoverTreeAsync` | `Task RecoverTreeAsync()` | Recovers a soft-deleted tree before purge completes. Accept-then-poll: the call waits a bounded time for the recovery walk and may return while the tree is still `RecoverInProgress` (still reading as deleted); that is not a failure - repeat the call, which joins the accepted recovery, or poll the tree's deletion status until `RecoverInProgress` clears (see [Recovering a deleted tree](tree-deletion.md#recovering-a-deleted-tree)). On an aliased tree it recovers the live copy the delete pinned. Throws `InvalidOperationException` when the tree has not been deleted (a live resized tree is not deleted, so recovering it throws), while a purge is in progress, or when its purge has already completed. On a tree created again under a purged tree's id it clears the stale deletion record and returns, since that tree is live (see [Reusing a purged tree ID](tree-deletion.md#reusing-a-purged-tree-id)). |
| `PurgeTreeAsync` | `Task PurgeTreeAsync()` | Immediately purges a soft-deleted tree without waiting for the retention window. WARNING: **Permanently destroys all data.** On an aliased tree it purges the live copy the delete pinned and unregisters both that copy and the logical tree. **Accept-then-poll:** the purge is recorded as in progress and its shard walk runs on the tree's deletion coordinator, where no response timeout can stop it part-way; the call waits at most 15 s (or half the silo response timeout, if shorter) and returns once the purge completes or with it still running - follow it through the tree-admin deletion status. A call while the purge runs, or after it completed while the id is still unregistered, returns without error. Throws `InvalidOperationException` when the tree has not been deleted - including a tree created again under a purged tree's id, which is live (see [Reusing a purged tree ID](tree-deletion.md#reusing-a-purged-tree-id)). See [Manual Purge](tree-deletion.md#manual-purge). |

#### Resize and reshard

| Method | Signature | Description |
|--------|-----------|-------------|
| `ResizeAsync` | `Task ResizeAsync(int newMaxLeafKeys, int newMaxInternalChildren)` | **Online** - changes the tree's node fan-out. `newMaxLeafKeys` must be greater than 1 and `newMaxInternalChildren` greater than 2, or `ArgumentOutOfRangeException` is thrown. Idempotent for the same parameters while running; throws `InvalidOperationException` when a resize with different parameters, or a reshard, is already in progress, while an undo of an earlier resize is still unwinding (`IsResizeUndoPendingAsync` reports `true`), while the tree is deleted, or while a shadow-cutover restore or schema remediation holds the tree's alias. Reads and writes remain available throughout, and every write that reaches a shard while it is copied is carried into the resized tree as well, typed CRDT delta applies, bulk loads and bulk appends included. The copy follows the tree's shard map, so a shard an adaptive split added is copied too, and the swap carries the map over to the resized tree. Undoable within `LatticeOptions.SoftDeleteDuration`. Returns once the intent is persisted; use `IsResizeCompleteAsync` to poll for completion. Crash-safe. See [Tree Sizing](tree-sizing.md#resizing-an-existing-tree). |
| `UndoResizeAsync` | `Task UndoResizeAsync()` | Undoes the most recent resize. Available at every phase - before the swap it aborts cleanly, and after the swap it restores the old tree, recovering it from soft-delete only if the resize had already retired it. Once the resize has completed, valid while the old tree is still within `LatticeOptions.SoftDeleteDuration`. **Accept-then-poll:** the undo is admitted even while a resize phase is in flight, the coordinator unwinds at its next phase or snapshot-slice boundary, and the call waits only a bounded time (inside the default response timeout) before returning; poll `IsResizeUndoPendingAsync` for an unwind that outlasts it. A retry while the undo is pending is acknowledged again. Throws `InvalidOperationException` when there is no resize to undo (naming the resize already undone, when there is one), when the unwind cannot be applied because the old tree has already been purged, while the tree is deleted, or while a shadow-cutover restore or schema remediation holds the tree's alias. See [Tree Sizing](tree-sizing.md#undo-resize). |
| `ReshardAsync` | `Task ReshardAsync(int newShardCount, CancellationToken cancellationToken = default)` | **Online** - grows or shrinks the tree's physical shard count to `newShardCount`: a larger count splits shards, a smaller one folds adjacent shards together and releases the retired shards' storage before the reshard reports complete. `newShardCount` must be at least 2 and `<=` the smaller of 4096 and the tree's virtual-slot count (the number of slots in its shard map: 4096 unless an installed app's manifest declared another `virtualShardCount`), or `ArgumentOutOfRangeException` is thrown. The current count is a no-op, while a tree observed to be empty is re-pinned to any count in that range without a migration, its shard map rebuilt as the identity map over the same slot count. Idempotent for the same target while running; throws `InvalidOperationException` when a different target, or a resize, is already in progress. Returns once the intent is persisted; use `IsReshardCompleteAsync` to poll. Crash-safe. Transparently absorbs up to two `ShardActivationTimeoutException`s from the coordinator's shard-root activation-readiness seed (a cold-start race during startup reshards); a third consecutive seed timeout surfaces the typed exception to the caller. See [Online Reshard](online-reshard.md). |

#### Merge

| Method | Signature | Description |
|--------|-----------|-------------|
| `MergeAsync` | `Task MergeAsync(string sourceTreeId)` | Merges every entry from `sourceTreeId` into this tree using last-writer-wins by `HybridLogicalClock` timestamp. Tombstones are preserved. The source tree is unmodified. Source and target trees may have different shard counts. Each key is taken from the source shard that owns it, so rows that an earlier split left behind on the source are not copied ([#6993](https://github.com/NSTA1/Orleans.Lattice/issues/6993)). If the source's shards split or fold while the merge runs, the merge goes on with the shards that now own what it has not read yet. During a rolling upgrade from v10.6.0, a merge that a v10.6.0 silo started or has worked on still copies the rows left behind, so start a merge of a tree that has split once every silo is upgraded. A write or delete that reaches the source behind the merge's position is not carried over. Throws `ArgumentException` when `sourceTreeId` equals this tree, and `InvalidOperationException` when a user-origin call names a source in a reserved namespace (`_lattice_`, `sys-`, or `t/`), when the source does not exist, or when a merge from a different source is already in progress (re-issuing the same source is idempotent). The caller must be authorized to read the whole source tree - a key-filtered grant is refused rather than narrowed - as well as to administer this one (`LatticeAuthorizationDeniedException` otherwise). See [Architecture](architecture.md). |

#### Snapshots

| Method | Signature | Description |
|--------|-----------|-------------|
| `SnapshotAsync` | `Task SnapshotAsync(string destinationTreeId, SnapshotMode mode, int? maxLeafKeys = null, int? maxInternalChildren = null)` | Copies the tree's live (not deleted, not expired) entries into `destinationTreeId`; each copied entry keeps its source HLC version and absolute TTL expiry. In `Offline` mode the source is locked during the copy, so the destination is a point-in-time image. In `Online` mode the source remains available throughout and the writes it accepts while the copy runs are shadow-forwarded, so the destination is a mirror maintained during the copy rather than a point-in-time image; typed CRDT delta applies, bulk loads and bulk appends are mirrored as the rows they stored, and a CRDT row is joined with the destination's own. Either mode registers the destination with the source's shard map and copies every physical shard that map routes to, a shard an adaptive split added included, keeping each entry only on the shard the map routes its key to, so the stale copies a split leaves behind are not carried over. The destination must not already exist: the snapshot creates it with the source tree's shard count, and the optional sizing overrides apply to it. A `null` sizing override takes the library default rather than the source tree's sizing. Authorized as a whole-tree `Admin` of both this tree and `destinationTreeId`, so a caller who may not administer the destination is refused with `LatticeAuthorizationDeniedException` before anything is registered or copied. Throws `ArgumentOutOfRangeException` when a supplied `maxLeafKeys` is not greater than 1 or `maxInternalChildren` not greater than 2, `ArgumentException` when `destinationTreeId` names this tree, `LatticeReservedTreeNamespaceException` when a user-origin call names a destination in the `_lattice_` or `sys-` namespace or in another tenant's `t/` namespace, and `InvalidOperationException` when the destination already exists or a snapshot with different parameters is already in progress (re-issuing identical parameters is idempotent). WARNING: **`Offline` mode takes the tree offline.** See [Snapshots](snapshots.md). |

#### Operation status

| Method | Signature | Description |
|--------|-----------|-------------|
| `IsMergeCompleteAsync` | `Task<bool> IsMergeCompleteAsync()` | `true` once no merge is in progress (vacuously `true` when none has ever been initiated). Monotonic: once `true` for a given operation, never returns `false` again. |
| `IsSnapshotCompleteAsync` | `Task<bool> IsSnapshotCompleteAsync()` | Same semantics for `SnapshotAsync`. |
| `IsResizeCompleteAsync` | `Task<bool> IsResizeCompleteAsync(CancellationToken cancellationToken = default)` | Same semantics for `ResizeAsync`. Answers without waiting for an in-flight resize phase. A completed resize reports `true` only once it has released the tree's alias reservation, so a `DeleteTreeAsync` or alias change issued as soon as it reports `true` is never refused as an alias operation in progress ([#4527](https://github.com/NSTA1/Orleans.Lattice/issues/4527)). |
| `IsResizeUndoPendingAsync` | `Task<bool> IsResizeUndoPendingAsync(CancellationToken cancellationToken = default)` | `true` while an undo accepted by `UndoResizeAsync` is still unwinding; `false` once it has finished or when none was requested. Takes precedence over `IsResizeCompleteAsync` when telling a running resize, an unwinding undo, and no resize apart (an undo of an already completed resize leaves `IsResizeCompleteAsync` `true`). Answers without waiting for an in-flight resize phase. |
| `IsReshardCompleteAsync` | `Task<bool> IsReshardCompleteAsync(CancellationToken cancellationToken = default)` | Same semantics for `ReshardAsync`. |

#### Diagnostics

| Method | Signature | Description |
|--------|-----------|-------------|
| `DiagnoseAsync` | `Task<TreeDiagnosticReport> DiagnoseAsync(bool deep = false, CancellationToken cancellationToken = default)` | Returns a per-shard health snapshot - depth, root-is-leaf, live-key count, tombstone count (deep only), hotness counters, ops/sec, split/bulk state - plus a bounded ring buffer of recent adaptive-split events. Repeated calls within `LatticeOptions.DiagnosticsCacheTtl` (default 5 s) are served from cache; shallow and deep reports are cached independently. **Not for hot-path or correctness-critical decisions** - use the operation-specific APIs (`CountAsync`, `IsResizeCompleteAsync`, etc.) instead. See [Diagnostics](diagnostics.md). |
| `RebuildLeafProjectionAsync` | `Task RebuildLeafProjectionAsync(int shardIndex, CancellationToken cancellationToken = default)` | Operator-driven recovery: clears the projection state of every leaf in the specified physical shard, so each leaf's next activation re-materialises its projection - from the leaf's snapshot where one exists, then the WAL after it. Topology-bearing state is preserved. See [Operator tooling](#operator-tooling-projection-rebuild-and-materialiser-lag) and [Projection Rebuild](projection-rebuild.md#operator-tooling-rebuild-and-lag). |
| `GetMaterialiserLagAsync` | `Task<long> GetMaterialiserLagAsync(CancellationToken cancellationToken = default)` | Returns the largest per-shard materialiser lag, in WAL entries: for each physical shard, how far its WAL partition heads run ahead of the lowest leaf-projection checkpoint across that shard's leaves (summed over the shard's partitions; a shard with no leaves reports its heads). Authorized as a whole-tree `Read`. The figure is an estimate: each head is the next offset its partition will assign and each checkpoint the last offset a leaf applied, and every partition's head is measured against the leaf's partition-0 checkpoint, so a caught-up shard with a non-empty WAL still reports a small positive value rather than `0`. Read a steady value as caught up and a growing one as the materialiser falling behind WAL ingestion. See [Operator tooling](#operator-tooling-projection-rebuild-and-materialiser-lag). |
| `CompactShardAsync` | `Task<bool> CompactShardAsync(int shardIndex, CancellationToken cancellationToken = default)` | Operator-tooling tombstone-compaction request: schedules an out-of-cycle compaction pass scoped to a single physical shard, bypassing the per-shard cooldown gate. Returns `false` when compaction is disabled (`TombstoneGracePeriod = Timeout.InfiniteTimeSpan`) or when a pass is already in flight. Throws `ArgumentOutOfRangeException` when `shardIndex` is not a physical shard of the tree. See [Tombstone Compaction](tombstone-compaction.md#operator-api). |

```csharp verify
var report = await tree.DiagnoseAsync(deep: true, cancellationToken);
Console.WriteLine($"Tree {report.TreeId}: {report.TotalLiveKeys} live, {report.TotalTombstones} tombstones across {report.ShardCount} shards.");
foreach (var shard in report.Shards)
{
    Console.WriteLine($"  shard {shard.ShardIndex}: depth={shard.Depth}, live={shard.LiveKeys}, ops/s={shard.OpsPerSecond:F1}");
}
```

#### Storage usage

| Method | Signature | Description |
|--------|-----------|-------------|
| `GetStorageUsageAsync` | `Task<TreeStorageUsageReport> GetStorageUsageAsync(CancellationToken cancellationToken = default)` | Returns a byte-accurate breakdown of the tree's on-disk footprint: retained WAL bytes, physical WAL bytes (what the WAL backend actually occupies, including framing and trimmed-but-unreclaimed space), captured leaf-snapshot bytes, and leaf-state bytes, plus the storage total (`TotalBytes` - the physical WAL, snapshot, and leaf-state figures summed). The aggregator fans out to every physical shard and WAL partition - bounded by `LatticeOptions.MaxConcurrentStorageUsageSurfaces` (default 16) so a wide tree queries its shard roots in waves - then caches the assembled report for `LatticeOptions.StorageUsageCacheTtl` (default 10 s). `Partial` is `true` when a surface could not be accounted: either the configured `IWalStorageProvider` does not support byte accounting (the in-memory and Azure Table providers both do), or a shard root / WAL partition failed or timed out. A surface that did not answer contributes nothing rather than a zero, so the total is a flagged lower bound rather than a silently understated figure. Diagnostic / capacity-planning use only - not a hot-path API. |

```csharp verify
var usage = await tree.GetStorageUsageAsync(cancellationToken);
Console.WriteLine($"Tree {usage.TreeId}: {usage.TotalBytes} bytes total " +
    $"(WAL={usage.WalPhysicalBytes}, snapshots={usage.SnapshotBytes}, leaf-state={usage.LeafStateBytes})");
```

The `TreeStorageUsageReport` fields are:

| Field | Type | Meaning |
|-------|------|---------|
| `TreeId` | `string` | The tree the report covers. |
| `WalRetainedBytes` | `long` | Retained (un-trimmed) WAL payload bytes summed across every partition. |
| `WalPhysicalBytes` | `long` | Physical WAL bytes summed across every partition: every byte the backend occupies for the tree, including per-record framing and dead (trimmed but not yet reclaimed) payload, so it can exceed `WalRetainedBytes`. Falls back to the retained figure for a provider without physical accounting. |
| `SnapshotBytes` | `long` | Captured leaf-snapshot key + value bytes summed across every leaf. |
| `LeafStateBytes` | `long` | Leaf-state key + value bytes - UTF-8 key length plus stored value length over every row a leaf holds, a tombstone counting its key only - summed across every leaf in every shard. |
| `TotalBytes` | `long` | `WalPhysicalBytes + SnapshotBytes + LeafStateBytes` - the WAL term is the physical figure, not `WalRetainedBytes`. |
| `Partial` | `bool` | `true` when a storage surface could not be accounted - a WAL provider without byte accounting, a shard root that failed or timed out, or a WAL partition that did not answer and has no figure measured in the last five minutes. The unaccounted surface contributes nothing rather than a zero, so the report is a flagged lower bound. |
| `SampledAt` | `DateTimeOffset` | When the underlying fan-out was sampled. |
| `LiveKeys` | `long` | Summed live (non-tombstone) key count across every shard - the figure per-tree admission control compares against `LatticeOptions.MaxLiveKeys`. Best-effort / eventually-consistent (see [Metrics - admission control](metrics.md#per-tree-admission-control)). A lower bound when `Partial` is `true` due to a shard that did not answer; a WAL-only cause of `Partial` leaves it exact. |
| `WalMaxRetainedBytes` | `long?` | The *effective* retained-WAL ceiling for this tree - the registry runtime override if one is set, else the named `LatticeOptions` for the tree, else the silo-wide default - or `null` when no ceiling applies. A diagnostic echo of the resolved value; it never changes trim behaviour. Always exact, so `Partial` says nothing about it. Consumed by `Orleans.Lattice.Scaling`, which has no options monitor of its own and would otherwise have to read the silo-wide default for every tree. |
| `Stale` | `bool` | `true` when a WAL partition did not answer this sample - its retained-byte scan was refused under `MaxConcurrentWalUsageScansPerSilo` or failed - and the report carries that partition's last measured figures, no more than five minutes old and measured on the same WAL, instead of leaving it out. A stale report is an estimate rather than a lower bound, so it does not set `Partial` on that account. |
| `OldestMeasuredAtUtc` | `DateTimeOffset?` | When `Stale` is `true`, when the oldest carried WAL partition figure was measured; otherwise `null`. |

For a cluster-wide roll-up across every registered tree, resolve the
`ILatticeAdmin` grain (see [`ILatticeAdmin`](#ilatticeadmin)).

#### Lifecycle


| Method | Signature | Description |
|--------|-----------|-------------|
| `WarmUpAsync` | `Task WarmUpAsync(CancellationToken cancellationToken = default)` | Pre-activates every physical shard root *and* each shard's current root-node grain (root leaf when the tree is flat, root internal node otherwise) for this tree using a bounded-concurrency fan-out. On a brand-new empty shard, warm-up runs the same root-materialisation path the first traffic write would take - it materializes the deterministic root leaf at startup instead of under hot-path load. Designed to be called once at host startup, *after* the lattice has been resolved and *before* the first hot-path write lands, so the Orleans placement-directory + grain-storage first-touch cost (and root-materialization persistence cost on an empty tree) is absorbed while the silo is idle rather than against producer-driven flush concurrency. The fan-out is capped at `min(physicalShardCount, 32)` simultaneous probes. Throws `LatticeReservedTreeNamespaceException` (an `InvalidOperationException` subclass) when invoked on an internal system tree. Requires whole-tree `Read` authorization - the same authority as `DiagnoseAsync` - so a denied caller receives `LatticeAuthorizationDeniedException`. Records the `orleans.lattice.warmup.invocations` counter and the `orleans.lattice.warmup.duration` histogram. |

```csharp verify
// Run once during host startup, after the lattice has been
// resolved but before any producer traffic is accepted.
await tree.WarmUpAsync(cancellationToken);
```

##### Optional leaf-cache pre-warm

Warm-up pre-activates shard roots and root nodes unconditionally. It can
*additionally* prime the read-through leaf caches that were hottest before the
silo went down, which is what removes the cold-start read-latency spike rather
than just the first-write spike. It is on by default:
[`LeafCachePreWarmCount`](configuration.md#leafcacheprewarmcount) defaults to `8`
leaves per shard, and `0` switches the whole feature off (no access tracking,
nothing persisted, nothing primed).

When enabled, each shard root maintains a bounded histogram of the leaves its
reads route to and persists a compact snapshot of it alongside its own durable
state (on a coalescing timer, `LeafAccessModelFlushIntervalMs`, and on
deactivation). A reactivated shard root restores that histogram, and when
`WarmUpAsync` next reaches it, ranks the histogram by observed read frequency
and primes the top N leaf caches. Ranking by frequency rather than
recency is what makes the selection useful: an LRU list ranks a leaf touched
once immediately before shutdown above a leaf that is read constantly, whereas
frequency ranks by how much of the shard's read traffic actually lands on each
leaf. Because the shard root is the only caller of the `[StatelessWorker]`
cache, the primed activations land on the silo that will serve the subsequent
reads.

Pre-warm is strictly best-effort: a leaf that has since been merged away, or a
transient storage fault, is swallowed and never fails `WarmUpAsync`. See
[`LeafCachePreWarmCount`](configuration.md#leafcacheprewarmcount) for the memory
and persistence bounds, and [Metrics](metrics.md) for the
`orleans.lattice.warmup.leaf_cache.*` instruments.

#### Events

| Method | Signature | Description |
|--------|-----------|-------------|
| `SetPublishEventsEnabledAsync` | `Task SetPublishEventsEnabledAsync(bool? enabled, CancellationToken cancellationToken = default)` | Sets or clears the per-tree override for event publication. `true` forces on, `false` forces off, `null` removes the override so the tree inherits `LatticeOptions.PublishEvents`. The override is persisted and survives silo restarts. Propagation is best-effort. See [Events - Per-tree override](events.md#per-tree-override). |

```csharp verify
// Force events on for this tree regardless of the silo default:
await tree.SetPublishEventsEnabledAsync(true, cancellationToken);

// Clear the override and inherit the silo default:
await tree.SetPublishEventsEnabledAsync(null, cancellationToken);
```

For subscribing to published events on the cluster client, see
`SubscribeToEventsAsync` under
[`LatticeExtensions`](#latticeextensions).

#### Change history

| Method | Signature | Description |
|--------|-----------|-------------|
| `ScanEntryHistoryAsync` | `Task<EntryHistoryPage> ScanEntryHistoryAsync(string key, HybridLogicalClock? fromHlc, HybridLogicalClock? toHlc, int limit, string? continuation)` | Reads one page of a key's revision timeline between optional inclusive HLC bounds. Served from the durable history view when one is enabled (`EntryHistoryPage.Source` is `View`); otherwise falls back, best-effort, to the retained WAL window, reporting truncation through `Truncated` / `EarliestAvailable` (`WalWindow`), or an empty `None` page when the commit-log read seam is not registered. The page carries its `Revisions` oldest-first and a `Continuation` token that is non-null while more remain. `limit` must be positive (`ArgumentOutOfRangeException`) and is capped at 1,024 revisions per page; a key the access gate does not let the caller read returns an empty `None` page rather than throwing. Non-mutating. See [Change history](change-history.md). |
| `SetHistoryRetentionAsync` | `Task SetHistoryRetentionAsync(HistoryRetentionMode? mode, TimeSpan? window)` | Sets this tree's durable-history retention: the `HistoryRetentionMode` applied to LWW value bytes in revision rows (`MetadataOnly`, `FullValue`, or `Hybrid`; `null` clears the override, falling back to `MetadataOnly`) and the age after which a row expires (`null` removes the age bound; a supplied window must be positive). Persisted on the registry entry; absorbed forward without a view rebuild. See [History views](history-views.md). |
| `GetHistoryRetentionAsync` | `Task<HistoryRetentionSettings> GetHistoryRetentionAsync()` | Returns the effective retention policy - the persisted override, or the defaults (`MetadataOnly`, no age bound). Authorized as a whole-tree `Read`. |

## `ILatticeAdmin`

`ILatticeAdmin` is the cluster-wide administrative surface. Resolve the
singleton with `grainFactory.GetGrain<ILatticeAdmin>("_lattice_admin")`
(the admin grain uses a fixed string key).

| Method | Signature | Description |
|--------|-----------|-------------|
| `GetTotalStorageUsageAsync` | `Task<ClusterStorageUsageReport> GetTotalStorageUsageAsync(CancellationToken cancellationToken = default)` | Enumerates every registered tree, fans out to each tree's `GetStorageUsageAsync` (cache-respecting), and aggregates the per-tree `TreeStorageUsageReport`s into a single cluster-wide roll-up, ordered by tree id. `Partial` is `true` when any tree's report was partial, including a tree whose report could not be fetched at all (which contributes a partial zero rather than aborting the roll-up). The fan-out is bounded by `LatticeOptions.MaxConcurrentStorageUsageTrees` (default 8), which multiplies against the per-tree `MaxConcurrentStorageUsageSurfaces` (default 16) for a peak of 128 concurrent grain calls regardless of cluster size. The roll-up is additionally bounded in *time* by `LatticeOptions.StorageUsageRollupBudget` (default 20 s): when the budget expires it stops dispatching and returns what it has, so trees never sampled report as not-answered and set `Partial` rather than the whole call failing on the response deadline. A non-positive budget disables the truncation. Activates each tree's shard roots and WAL partition grains but **not** its leaves: each shard root serves its byte totals in O(1) from incrementally-maintained counters rather than walking the leaf chain. This is the non-force deep path the per-silo poller can drive on its optional `StorageUsageDeepPollInterval` cadence to keep the snapshot / leaf-state / total-bytes gauges live. |
| `PollWalUsageAsync` | `Task PollWalUsageAsync(CancellationToken cancellationToken = default)` | Cluster-wide WAL-only refresh. Fans out across every registered tree's WAL-only aggregator, touching only the WAL partition activations - never a leaf, internal node, snapshot storage, or shard-root grain. Drives the `storage.wal_bytes` / `storage.policy.over_threshold` observable gauges plus the byte-pressure WAL retention policy. This is the cheap path the per-silo background poller uses on its default 15 s cadence, so an idle tree is never activated by polling. |
| `RefreshStorageUsageAsync` | `Task<ClusterStorageUsageReport> RefreshStorageUsageAsync(CancellationToken cancellationToken = default)` | Operator-driven deep refresh. Same return shape as `GetTotalStorageUsageAsync`, but **bypasses every tree's `StorageUsageCacheTtl` cache** and forces a fresh fan-out. Reserved for explicit operator action (post-migration validation, manual reconciliation); the background poller never invokes it. |
| `GetWalPlacementAsync` | `Task<WalPlacement> GetWalPlacementAsync(string treeId, CancellationToken cancellationToken = default)` | Returns the tree's durable WAL placement pin: the default catalogue key, any per-partition key overrides, and the pin's compare-and-swap `Version`. A tree that has never been moved reports the `default` key for every partition. |
| `GetSplitActivityAsync` | `Task<SplitActivityReport> GetSplitActivityAsync(CancellationToken cancellationToken = default)` | Returns a cluster-wide `SplitActivityReport`: how many shard migrations are in flight right now (`InFlight`) - every shard that is the source of an unfinished adaptive split or the donor of a consolidation fold, so an automatic healing fold counts too - across how many trees (`ReportingTrees`), plus the convenience `AnyInFlight` projection. This is the **readable** counterpart to the write-only `orleans.lattice.split.in_flight` histogram, which counts the same shards - metrics cannot be read back in-process, so anything that must *decide* from migration activity (the `Orleans.Lattice.Scaling` scale-in safety gate, an operator tool, a deployment guard that should not drain a silo mid-migration) queries this instead. Costs a single call to the cluster's split-admission singleton: it never fans out across trees or shards. The count comes from the per-tree footprints the hot-shard monitor publishes from its sampling passes, so it trails reality by about one `HotShardSampleInterval` and is not a strict lower bound: a pass counts the splits it is starting before their coordinators accept them, and a pass the monitor cuts short - while the tree is resized, resharded, merged into or snapshotted, has a bulk graft pending, or is younger than `AutoSplitMinTreeAge` - re-reports its last measured count without measuring, so migrations those operations start are not counted. Footprints expire, so a silo lost mid-migration cannot pin the count above zero indefinitely. Only the hot-shard monitor publishes, and it is not started on a tree whose autonomic splitting is disabled, so a deployment with autonomic splitting disabled reports zero even while an automatic healing fold runs. |
| `AuditWalPlacementAsync` | `Task<WalPlacementAudit> AuditWalPlacementAsync(string treeId, CancellationToken cancellationToken = default)` | Like `GetWalPlacementAsync` but additionally reports, **for the silo serving this call**, whether every pinned catalogue key is registered there (`AllResolvableOnThisSilo`) plus the silo's known key set. The cheapest way to catch a missing-key misconfiguration before it fails a partition closed. |
| `PlanWalMoveAsync` | `Task<WalMovePlan> PlanWalMoveAsync(string treeId, int partition, string targetProviderKey, CancellationToken cancellationToken = default)` | Read-only dry run. Reports what moving `partition` to `targetProviderKey` would copy (offset range, entry count), whether the partition is already at the target, and whether the target key resolves on the serving silo. Mutates nothing. |
| `PlanWalMoveAsync` (batch) | `Task<WalMoveBatchPlan> PlanWalMoveAsync(string treeId, IEnumerable<(int Partition, string TargetProviderKey)> moves, CancellationToken cancellationToken = default)` | Batch dry run: one `WalMovePlan` per requested `(partition, targetProviderKey)` pair, plus `AllTargetsResolvableOnThisSilo`. Rejects an empty batch or a repeated partition with `ArgumentException`. Mutates nothing. |
| `ExecuteWalMoveAsync` | `Task<WalMoveReceipt> ExecuteWalMoveAsync(string treeId, int partition, string targetProviderKey, WalMoveOptions? options = null, CancellationToken cancellationToken = default)` | Performs the quiesce-copy-cutover move saga: fences the partition's WAL grain, offset-preservingly copies the retained range to the target provider, re-converges on any appends that landed during the copy, flips the durable pin under compare-and-swap, then forces the WAL grain to deactivate so its next activation (any silo) binds the new provider. Non-destructive (`WalMoveReceipt.SourceRetained`); fails closed if the target key is unregistered on the serving silo, and throws `InvalidOperationException` without flipping the pin when the target cannot continue the partition's offsets (a reclaimed former source whose high-water mark covers retained offsets, or a fully-trimmed partition whose high-water mark the target does not record). Single partition per call; see the batch overload for multi-partition moves. |
| `ExecuteWalMoveAsync` (batch) | `Task<WalMoveBatchReceipt> ExecuteWalMoveAsync(string treeId, IEnumerable<(int Partition, string TargetProviderKey)> moves, WalMoveOptions? options = null, CancellationToken cancellationToken = default)` | Moves several partitions all-or-nothing: each runs the same quiesce-copy-verify phases (bounded by `WalMoveOptions.MaxConcurrentPartitionMoves`), then the pin flips **once** under a single compare-and-swap so every partition reaches the same new placement version. Any phase failure aborts the whole batch with the pin unflipped and partial copies retained for a resumable retry; fails closed (`LatticeWalProviderMissingException`) if any target key is unresolvable. `WalMoveBatchReceipt.Moves` carries one receipt per partition in request order. |
| `ReclaimMovedWalSourceAsync` | `Task<WalMoveReceipt> ReclaimMovedWalSourceAsync(string treeId, int partition, string sourceProviderKey, CancellationToken cancellationToken = default)` | Reclaims the now-redundant copy left on the **source** provider after a permanent move by trimming it. Refuses (throws) if the partition is still pinned to `sourceProviderKey` - you can only reclaim a placement the pin has already moved away from. Reports `NoOp` and trims nothing when the source already holds no live entries, so a re-run is idempotent. |

```csharp verify
var admin = grainFactory.GetGrain<ILatticeAdmin>("_lattice_admin");
var cluster = await admin.GetTotalStorageUsageAsync(cancellationToken);
Console.WriteLine($"{cluster.TreeCount} trees, {cluster.TotalBytes} bytes total " +
    $"(WAL={cluster.WalRetainedBytes}, snapshots={cluster.SnapshotBytes}, leaf-state={cluster.LeafStateBytes})");
foreach (var t in cluster.Trees)
{
    Console.WriteLine($"  {t.TreeId}: {t.TotalBytes} bytes");
}
```

The `ClusterStorageUsageReport` fields are:

| Field | Type | Meaning |
|-------|------|---------|
| `TreeCount` | `int` | Number of trees included in the roll-up. |
| `WalRetainedBytes` | `long` | Sum of every tree's `WalRetainedBytes`. |
| `SnapshotBytes` | `long` | Sum of every tree's `SnapshotBytes`. |
| `LeafStateBytes` | `long` | Sum of every tree's `LeafStateBytes`. |
| `TotalBytes` | `long` | Sum of every tree's `TotalBytes`. |
| `Partial` | `bool` | `true` when any tree's report was partial, or when a tree's report could not be fetched at all. |
| `Trees` | `ImmutableArray<TreeStorageUsageReport>` | The per-tree reports that were aggregated, ordered by tree id. |
| `SampledAt` | `DateTimeOffset` | When the roll-up was assembled. |
| `Stale` | `bool` | `true` when any tree's report was `Stale`: some WAL partition figures are the last measured ones rather than fresh readings. |

## Mutation observers


`IMutationObserver` is a grain-side extensibility hook invoked
synchronously after a mutation is durably committed, before the
grain method returns to the caller. It is the primary seam for
replication write-ahead logs, change-feed producers, and external
audit consumers. It does not see every commit: bulk loads, a leaf
split's key moves and the other paths listed under
[Emission points and shape](#emission-points-and-shape) commit
without publishing.

> **Mutation observers vs. [tree events](events.md).** Both surface
> "something changed" notifications.
>
> - **`IMutationObserver` is in-process, synchronous, and carries the
>   full value bytes.** It runs on the grain's scheduler before the
>   write returns, so the caller's latency includes the observer's
>   latency. Use it when a downstream component (replication WAL,
>   outbox) must see the value at commit time and must be on the
>   write path - typically another library, not application code.
> - **Tree events are out-of-process, asynchronous, and
>   metadata-only** (kind, tree, key, shard, operation id, and a wall-clock
>   `AtUtc` - *no* value bytes and no HLC). They ride
>   Orleans Streams. Use them for UI updates, cache invalidation,
>   dashboards, audit projections - anything that can tolerate
>   at-most-once delivery and is willing to call `GetAsync` itself
>   when it needs the value.
>
> A single write typically fires both: the observer first (inline,
> with value), then an event (post-commit, metadata-only).

Register one or more observers in the silo DI container. They are
resolved as `IEnumerable<IMutationObserver>`, so multiple can
coexist. When none is registered the hook is zero-cost.

`LatticeMutation.TreeId` is always the **logical** tree id the caller
addressed, and it stays stable across an alias swap: after a resize, a
shadow-cutover restore (and its revert) or a schema remediation routes a
tree's writes to a physical copy, observers keep receiving the logical id,
so an observer keyed by tree id keeps working without reacting to the swap.
The logical id is accepted only when it was routed to the exact physical
tree that commits the write; a write that reaches a physical tree directly,
without going through its logical tree, reports that physical tree's own
id. The routing tier overwrites the routed identity on every routed write,
and under `AddLatticeAuth` the capability-stripping call filter also strips
it from external clients, so a caller cannot choose the id observers see.
Aliasing changes no callback coverage: the paths that publish
callbacks, and the ones that deliberately do not (bulk load and bulk
append, and saga terminal records, which are WAL-only), are the same as on
an unaliased tree. The WAL records remain keyed by the physical tree; the
replication shipper decodes them back to the logical tree it ships.

Because the callback is on the write path, its cost is measured and
attributed: every invocation is timed onto the
[`orleans.lattice.observer.duration`](metrics.md#mutation-observers)
histogram, tagged `observer` (the observer's full CLR type name), `tree`, and `tenant`.
That turns "one of our observers is slow" into a named series on the same
OpenTelemetry pipeline as the traffic it slows down. The measurement is
taken on the faulting path too, so an observer that throws slowly is just
as visible as one that returns slowly, and spans only your callback - the
warning Lattice logs for a faulting observer is not billed to it. The instrument costs nothing when no
observer is registered, and nothing beyond a boolean read when no metrics
listener is attached.

```csharp verify
public sealed class MyReplicationObserver : IMutationObserver
{
    public Task OnMutationAsync(LatticeMutation mutation, CancellationToken ct)
    {
        // Inspect mutation.TreeId, mutation.Kind, mutation.Key, mutation.Value,
        // mutation.Timestamp, mutation.IsTombstone, mutation.ExpiresAtTicks,
        // mutation.OriginClusterId, mutation.VectorClock,
        // mutation.TransactionId, mutation.Category,
        // mutation.AtomicBatchSize, mutation.AtomicBatchIndex,
        // mutation.Delta, and for DeleteRange
        // also mutation.EndExclusiveKey.
        return Task.CompletedTask;
    }
}
```

```csharp verify
siloBuilder.ConfigureServices(services =>
    services.AddSingleton<IMutationObserver, MyReplicationObserver>());
```

### Emission points and shape

| Mutation | `Kind` | Shape |
|----------|--------|-------|
| `SetAsync` (all overloads), `SetIfVersionAsync` and `GetOrSetAsync` (when they write), `SetManyAsync`, `SetManyWherePredicateAsync` (the keys it writes), `SetManyAtomicAsync`, `SetManyAtomicWhereAsync` and each tree of a cross-tree atomic write (their prepare-phase writes, flagged `IsPrepared`), and every CRDT write (`ApplyCrdtDeltaAsync`, `ApplyCrdtDeltaManyAsync`, the typed accessors) | `Set` | One event per key. `Value` holds the committed bytes; `Timestamp` is the stamped HLC; `ExpiresAtTicks` carries the TTL deadline (or `0` for no-expiry). |
| `DeleteAsync`, and the staged deletes of a mixed set-and-delete `SetManyAtomicAsync` batch or a cross-tree atomic write (their prepare-phase writes, flagged `IsPrepared`) | `Delete` | One event per tombstoned key. The staged delete of a counter, set or map in a replicated tree is published as the change that empties it. `IsTombstone` is `true`, `Value` is `null`. A `DeleteAsync` of an absent key publishes nothing. |
| `DeleteRangeAsync` and `DeleteRangeWherePredicateAsync` (including each step of a delete-range cursor, which issues one over its sub-range) | `DeleteRange` | One event per bounded page of each shard's walk (not per key and not per user call), a shard walked again because a split moved slots to it included: a shard whose part of the range fits in one page - bounded by `LatticeOptions.MaxLeavesPerScanPage` and `MaxScanPageDuration` - emits exactly one, and a longer walk emits one per page. Emitted **even when the page matched zero live keys**; only a `DeleteRangeAsync` on a tree that was never created returns `0` without publishing. `Key` carries the page's start - `startInclusive` on a shard's first page, the resume key on each later one - and `EndExclusiveKey` carries `endExclusive`, so the key pair differs between pages: consumers that need exactly-once per user call group on `TransactionId`, which every emit of one call shares. `Timestamp` is the issue HLC the call stamped on every tombstone it wrote in one uninterrupted run, so every emit of one call carries the same value - unless a replicated tree's WAL clock floor refused that stamp mid-fan-out, when the call re-issued a fresh dominating stamp for the remainder and the later emits carry it ([#4586](https://github.com/NSTA1/Orleans.Lattice/issues/4586)). A locally authored call ticks it past the highest clock of every leaf the range covers, probed before the delete, so it sorts above every row and prepared write already there ([#4530](https://github.com/NSTA1/Orleans.Lattice/issues/4530)); a replicated or idempotency-keyed call keeps the stamp it was given. A predicate-filtered range delete also carries the page's exact matched keys in `MatchedKeys` (`null` for an unconditional range delete or a page that matched nothing). |
| Tree merge (`MergeAsync`), the copy an `Online` `SnapshotAsync` - or a resize, which runs one - drains into its destination, a backup restore that merges into its target, and replication apply of plain values | `Set` / `Delete` | Re-published so downstream consumers react exactly as they do to a foreground commit: every non-empty merged batch publishes one event per key in the batch, carrying the key's committed row (the pre-existing value where the incoming one lost last-writer-wins), whether or not the merge changed anything. A snapshot or resize copy is published under the destination's physical tree id, and while an online copy runs, each write the source forwards to the destination is published there again (a range delete as one `Delete` per key). Other replicated writes follow the rows above: a range delete as `DeleteRange` (one that carried matched keys arrives as per-key `Delete`s through this row), and CRDT deltas and prepared writes as `Set` / `Delete`. |

These paths commit without publishing anything: the bulk loads (`BulkLoadAsync`, `BulkAppendChunkAsync`, and the streaming extension), which seed leaves directly - except for entries an append merges among keys a shard already holds, which are published as `Set`, one event per key (that is every entry of the shard's part when a concurrent write divided the leaf the append was extending, so that its new leaves could not be attached); the copy of an `Offline` `SnapshotAsync` and a backup restore that bulk-loads a single full backup (into a shadow tree, or over the whole of a tree that did not exist), which use the same bulk seeding; a leaf split moving keys to its new sibling; a shard split's drain and forwarding and a shard consolidation, which move already-authored values between shards - except for rows and deletes a consolidation has to restore over the surviving shard's own after a delete, which are published with `Category` `Maintenance`; replaying the write-ahead log or loading a snapshot when a leaf activates; a prepared write becoming visible when its saga commits (it was published once, flagged `IsPrepared`); and the saga terminal and compaction records described below. A write that commits while its leaf is splitting is published by that leaf and again by the leaf that receives the key, so an observer can see it twice.

`MutationKind` also defines `TxCommit`, `TxAbort`, and `Tombstone`. Those
are write-ahead-log record kinds (`WalRecord.Op`) - an atomic-write saga's
per-shard commit and abort terminal marks, and a compaction pass's
tombstone reap marks - and are never delivered to an `IMutationObserver`.

### Transaction correlation (`TransactionId`)

Every emit carries a `Guid TransactionId` that lets observers detect
when several payloads belong to the same enclosing user call or saga:

- **Single-key writes** (`SetAsync`, `SetIfVersionAsync`,
  `GetOrSetAsync`, `DeleteAsync`) get a fresh `Guid` per public call.
- **Atomic batches** (`SetManyAtomicAsync`) share a single `Guid`
  across every per-key emit - including crash-recovery replays. An
  aborted batch issues no per-key rollback writes (its prepared writes
  never became visible; the abort is recorded once and broadcast to the
  affected shards), so it produces no compensating emits. Those per-key
  emits are the saga's prepare-phase writes, published with
  `IsPrepared = true` before the outcome is known; the commit or abort
  mark that resolves them is written to the write-ahead log only and is
  never delivered to an `IMutationObserver`, so an observer cannot tell
  from this seam alone whether a prepared emit committed.
- **Per-shard fan-out** (`DeleteRangeAsync`) shares a single `Guid`
  across every per-shard emit.
- **Multi-key writes** (`SetManyAsync`) share a single `Guid` across
  every per-key emit.
- **Convergence paths** that re-publish an already-authored value
  (tree merge, an online snapshot's copy) emit `Guid.Empty`;
  cross-shard migration traffic (split shadow-forward and drain, shard
  consolidation) is not published at all.

Observers that batch by transaction group on `TransactionId`;
observers that do not care simply ignore the field.

### Pre-merge author's delta (`Delta`)

Every emit may carry an optional `byte[]? Delta` slot that lets a
producer attach the author's pre-merge delta alongside the
post-merge committed value. Lattice never opens the payload itself;
consumers decode it based on `WalRecord.Mode` (the declared
`LatticeMergeMode` of the tree the entry belongs to). The delta lets
deterministic replay - and active-active CRDT receivers - reach the
same convergence the original writer reached, which the post-merge
`Value` bytes alone cannot guarantee for non-LWW CRDTs.

Stamp the slot via the `LatticeDeltaContext` ambient helper:

```csharp verify
using (LatticeDeltaContext.With(new byte[] { 1, 2, 3 }))
{
    await tree.SetAsync("k", new byte[] { 4, 5, 6 }, cancellationToken);
}
```

You rarely stamp it yourself: every CRDT write (`ApplyCrdtDeltaAsync`,
`ApplyCrdtDeltaManyAsync`, and the typed accessors built on them) stamps
its typed delta on the emit automatically, and the atomic-write saga
supplies each staged CRDT entry's delta per entry - the replication
package's typed-delta receiver dispatch reads the stamped slot and applies
via `MergeDelta` automatically.

### Atomic-batch metadata (`AtomicBatchSize` / `AtomicBatchIndex`)

Every emit produced by an in-flight `SetManyAtomicAsync` saga carries
`int AtomicBatchSize` (total entry count) and `int AtomicBatchIndex`
(zero-based position).
Single-key writes outside a saga emit `0` / `0`.

```csharp verify
using (LatticeAtomicBatchContext.With((5, 2)))
{
    // A forwarder for a remote saga can stamp the ambient directly;
    // the typical caller does not need to - the saga stamps it
    // on its own per-key writes.
}
```

The slots are independent of `OriginClusterId`, `VectorClock`, and
`Category`. Wire-compatible: missing slots on legacy persisted state
decode to `0`. `LatticeAtomicBatchContext` also exposes `CurrentIndexMap`,
`CurrentDeltaMap`, and `CurrentDeleteSet`, with `With` overloads that stamp
them, so a saga can give each entry its own batch index, typed CRDT delta,
and delete marker.

### Remaining `LatticeMutation` slots

`LatticeMutation` carries further wire-compatible slots, each decoding to
its default (`false`, `0`, `null`, `User`, or `LwwRegister`) on state
persisted before it existed. Most exist for the write-ahead log and
replication rather than for a local observer: a per-key emit populates
`Category`, `IsPrepared` and `ShardIndex`, a range-delete emit populates
`Category` and `MatchedKeys`, and a local observer sees the others at their
defaults.

| Slot | Type | Meaning |
|------|------|---------|
| `Category` | `MutationCategory` | `User` (the default) for a caller-driven write, or `Maintenance` for a library-internal structural write; replication-aware observers do not ship `Maintenance` emits across clusters. Independent of `OriginClusterId`. |
| `IsPrepared` | `bool` | `true` for an atomic-write saga's prepare-phase write, which becomes visible only when a later `TxCommit` terminal under the same `TransactionId` flips it (a `TxAbort` drops it). |
| `ShardIndex` | `int` | The logical chain-shard index that authored the mutation; activation-time replay uses it to ignore records a sibling shard sharing the same WAL partition wrote. |
| `IsBackstop` | `bool` | `true` for a cross-migration last-writer-wins backstop write, authored for a saga key whose prepare-phase shadow-forward was lost to a concurrent split or drain. |
| `AtomicShardCount` | `int` | On saga terminal marks, the number of shards the saga touched, so a cross-cluster receiver can hold visibility until every per-shard terminal has arrived; `0` on every other mutation. |
| `IsMerge` | `bool` | `true` for a merge write (replication apply, tree merge, snapshot restore, split redistribution, or migration import) or a compaction reap, so a consumer can tell it from a foreground write. |
| `MatchedKeys` | `IReadOnlyList<string>?` | The exact keys a `DeleteRange` removed, on every record a leaf writes to the WAL. Replay, replication and views delete exactly these. An observer gets them for a predicate-filtered delete only. `null` too on an unfiltered delete that v10.6.0 or earlier logged. |
| `CrossTreeOperationId` | `string?` | On a cross-tree atomic write's sub-saga terminal, the caller's `operationId`. |
| `CrossTreeParticipants` | `IReadOnlyList<string>?` | On the same terminals, the ordinal-sorted participant tree-id set. |
| `Mode` | `LatticeMergeMode` | The declared convergence rule, carried so WAL replay can re-fold a prepared CRDT mutation's typed delta. The observer publish does not populate it, so a local observer sees the `LwwRegister` default; a consumer that needs the mode reads the WAL record's `Mode`. |
| `IsMigrated` | `bool` | The migration provenance of the value the record stores: `true` for a cross-shard migration import or split hand-off, for a saga value stored at a prepare stamp carried from the split source, and for the value of a replicated batch that the split source passed on, so WAL replay restores the flag that decides whether a later migration import is admitted (issues #4564 and #7065). The observer publish does not populate it. |
| `Principal` | `string?` | The authenticated principal (subject id) that authored the write, when a trusted server-side writer recorded one - the authorization and membership administration surfaces do; ordinary data writes, replicated writes and merges carry `null`. It is resolved from the server-side identity, never from a caller-supplied value, and feeds `EntryRevision.Principal` (issue #6394). |

## Tree alias observers

`ITreeAliasObserver` is a control-plane extensibility hook invoked once
per logical-tree **physical-identity alias change**, fired from inside
the tree registry's single alias-mutation choke point (where an alias is
set or removed) after the new alias is durably persisted and **only**
when the effective physical id actually changed. It is the seam a consumer
that binds to a logical tree's physical WAL uses to rebind when a
shadow-cutover restore (or its revert), a resize (or its undo), a schema
remediation, or an administrative alias change swaps that binding
underneath it (a reshard changes the shard map, not the alias, so it
raises no notification) - most notably the cross-cluster replication shipper, which uses it to
rebind reactively instead of re-reading the registry on every pump tick
(see [Source-identity rebind](../lattice.replication/replication-drivers.md#source-identity-rebind)).

The hook receives a `TreeAliasChange` carrying the logical `TreeId` and
both the old and new **effective** physical ids (an unaliased tree resolves
to its own logical id, so a removed alias reports the logical id as the new
physical), so a consumer can rebind directly without re-reading the registry.

```csharp verify
public sealed class MyRebindObserver : ITreeAliasObserver
{
    public Task OnTreeAliasChangedAsync(TreeAliasChange change, CancellationToken ct)
    {
        // change.TreeId is the logical tree; change.OldPhysicalTreeId and
        // change.NewPhysicalTreeId are the effective physical ids before and
        // after the swap. Dispatch a rebind and return - do not block the
        // registry grain with slow synchronous I/O.
        return Task.CompletedTask;
    }
}
```

```csharp verify
siloBuilder.ConfigureServices(services =>
    services.AddSingleton<ITreeAliasObserver, MyRebindObserver>());
```

Observers are resolved as `IEnumerable<ITreeAliasObserver>`, so multiple can
coexist; the hook is zero-cost when none is registered. `OnTreeAliasChangedAsync`
runs on the registry grain's single-threaded scheduler and is awaited inline
before the alias-mutation grain method returns, so an implementation should
dispatch its work and return rather than issue slow synchronous I/O. Exceptions
thrown by one observer are logged as a warning and suppressed (the alias is
already persisted and cannot be rolled back), and do not short-circuit the
others; a consumer that misses a notification is expected to heal out-of-band
(the replication shipper's coarse backstop re-resolve covers exactly this case).
The registry raises the hook only on a genuine effective-physical-id change, so
a no-op re-set of the current alias never produces a spurious rebind.

## Caller-credential propagation (`LatticeCredentialContext`)

`LatticeCredentialContext` is a transport-only ambient seam that carries
an opaque caller credential from the client edge down to the silo on the
Orleans `RequestContext`, following the same marker idiom as
`LatticeOriginContext` and `LatticeIdempotencyContext`. It is the channel
the (separately registered) Membership layer resolves into a subject. The
core library never interprets it - its resilient scan and range-delete
helpers only re-assert the caller's credential around each reconnect - so
an unset credential adds no cost and changes no read/write semantics.

Stamp a credential ergonomically at the boundary of a logical operation:

```csharp verify
using (LatticeCredentialContext.Use("edge-token", scheme: "Bearer"))
{
    await tree.SetAsync("k", new byte[] { 1 }, cancellationToken);
}
```

`Use` accepts the opaque token plus three optional hints an authenticator
can consult without re-parsing the token: a `scheme` / issuer hint, a
pre-resolved `principalId`, and a small `metadata` bag. `With(LatticeCredential?)`
takes the full payload - a `LatticeCredential` (`Token`, `Scheme`, `PrincipalId`,
`Metadata`) - directly. When no scope is entered, `Current` is
`null` and `IsActive` is `false` (a single dictionary lookup, no
allocation).

The marker carries a *user* credential only. Library-internal system /
maintenance / replication-origin calls are authored by infrastructure and
carry no credential: they never open a credential scope. When
infrastructure fans a system-origin sub-operation out from within a turn
that did carry a user credential, it wraps that sub-operation in
`LatticeCredentialContext.Suppress()` so the ambient credential is stripped
for the duration and cannot leak onto a system-authored call.

### Access-gate operation flags

A host that registers an `ILatticeAccessGate` receives one `LatticeOperation` flag for the logical operation being authorized. Composite calls can carry the union of several flags. The core flags are:

| Flag | Value | Authorizes |
|---|---:|---|
| `Read` | 1 | Single-key reads. |
| `Write` | 2 | Single-key writes. |
| `Delete` | 4 | Single-key deletes. |
| `RangeRead` | 8 | Contiguous range reads and scans. |
| `RangeDelete` | 16 | Contiguous range deletes. |
| `CrdtApply` | 32 | Applying a CRDT delta or merge to a key. |
| `AtomicWrite` | 64 | Initiating a multi-key or cross-tree atomic write. Individual legs still require their own write/delete grant. |
| `BulkLoad` | 128 | Bulk-load or snapshot-restore writes that populate a tree in bulk. |
| `Admin` | 256 | Routine tree administration. On `ILattice`: `SnapshotAsync`, `MergeAsync`, the per-tree event and history-retention overrides, `RebuildLeafProjectionAsync`, `CompactShardAsync`, and `RepairOrphanedLeavesAsync`; on the tree-administration facade: tree creation, alias assignment, and per-tree configuration updates. Existence checks are `Read`. |
| `Backup` | 512 | Capturing a tree, prefix, or key for backup. |
| `Restore` | 1024 | Restoring a captured backup into a target tree, prefix, or key. |
| `SchemaAdmin` | 2048 | Schema-management changes. |
| `Telemetry` | 4096 | Cluster-wide telemetry reads. |
| `Replication` | 8192 | Runtime replication-management operations. |
| `TreeLifecycle` | 16384 | Destructive or structural whole-tree lifecycle operations: drop, recover, and purge (`DeleteTreeAsync`, `RecoverTreeAsync`, `PurgeTreeAsync`), resize and undo-resize, reshard, WAL-placement moves, or orphaned-leaf repair through the tree-administration facade. |
| `AppInstall` | 32768 | Changing the cluster's installed app set: installing, upgrading, enabling, disabling, and uninstalling an [installable app](../lattice.apps/README.md). Scopeless and cluster-wide, like `Telemetry`. |

`SchemaAdmin`, `Telemetry`, `Replication`, `TreeLifecycle`, and `AppInstall` are deliberately separate from `Admin`; granting one does not imply any other capability.

### Reading an empty range read under a gate

A denied read does not throw. A denied **point** read reports the key as absent,
and a denied **range** read resolves to a reject-all key filter and returns a
clean, successful, **empty** result. So
`KeysAsync`, `EntriesAsync`, their predicate overloads, both `CountAsync`
overloads, and the snapshot cursors all report "you may not look here" and "there
is nothing here" identically - no exception, no log, every instrument healthy.

That is deliberate. A denied scan stays cheap and non-fatal, and making it throw
would break every existing caller. The cost is that **emptiness alone is
uninterpretable under a gate**, so a caller that draws a conclusion from an empty
range read must confirm the range was actually readable:

```csharp verify
static async Task<bool> RangeIsGenuinelyEmptyAsync(
    ILattice tree, string startInclusive, string endExclusive, CancellationToken ct)
{
    await foreach (var key in tree.KeysAsync(startInclusive, endExclusive, cancellationToken: ct))
    {
        return false; // Not empty at all.
    }

    // Empty. Ask whether that is a fact about the store or about authorization.
    var coverage = await tree.GetRangeReadGateCoverageAsync(startInclusive, endExclusive, ct);
    return coverage == LatticeRangeReadGateCoverage.Unrestricted;
}
```

`GetRangeReadGateCoverageAsync` reports `Unrestricted`, `Filtered`, or `Denied`.
Only `Unrestricted` licenses reading emptiness as absence: under `Filtered` an
unknown subset of keys is withheld, and under `Denied` every key is. It is a
coverage classification and never names the withheld keys, for the same reason
`GatedMultiReadResult.PrunedByAccessGate` is a count - identities would make any
range read an authorization oracle.

Call it **only when a range read came back empty** and you are about to act on
that emptiness. The scan hot path pays nothing.

A background component is the classic victim, because its turn carries no caller
credential at all: under a fail-closed gate every one of its scans returns empty,
so it concludes the store is empty and does nothing, forever, with a healthy log
at every layer. If a component reads on a background turn, give it a credential
(see the trusted system-origin scope below) rather than relying on this check.
### Trusted system-origin scope

A co-hosted infrastructure extension that must run a trusted, gate-bypassing
sub-operation on a caller's behalf - for example the `Orleans.Lattice.Api.Mcp`
server resolving a caller's effective permissions before advertising tools -
enters that scope through the public `LatticeSystemOrigin` seam rather than
reaching into the library's internals:

```csharp verify
using (LatticeSystemOrigin.Enter())
{
    // Nested calls in this scope are treated as system-origin and admitted by
    // the access gate without a user identity. LatticeSystemOrigin.IsActive
    // reports whether such a scope is currently open.
    await tree.SetAsync("k", new byte[] { 1 }, cancellationToken);
}
```

Entering the scope bypasses the access gate for its lifetime, so it is reserved
for co-hosted code that already runs inside the silo's trust boundary. It is the
public counterpart of the internal marker the first-party add-ons use, and it
exists so an out-of-package extension need not take an internal-visibility grant
into the core assembly to perform the bypass.

## WAL saturation back-pressure

Lattice publishes a per-tree, three-state saturation signal so callers driving offered load into `ILattice` can throttle their own input *before* the saturation regime's failure tail surfaces to them as a `TimeoutException` from `SetAsync` / `SetManyAsync`. The surface has three shapes - polling, await, and push - all backed by a single silo-scoped sampler that ticks at `LatticeOptions.WalSaturationSampleInterval` (default 200 ms).

| Type | Shape | Description |
|------|-------|-------------|
| `WalSaturationState` | `enum` (`Healthy`, `Throttled`, `Saturated`) | The classification a tree is in. `Healthy` = admit without waiting; `Throttled` = a back-pressure input is up (admission depth near cap, or a sustained materialiser drain-lag or pin-latency run), callers should slow down; `Saturated` = an acute input is up (dispatch timeouts, provider failures, or sustained flush latency - plus, only when `WalSaturationAcuteOnly = false`, an admission semaphore at its cap with parked callers), callers should pause new appends. |
| `IWalSaturationSignal` | DI singleton (polling + await) | `GetCurrentState(treeId)` returns the cached per-tree state in one concurrent-dictionary lookup; `GetAggregateState()` returns the worst case across every observed tree; `WaitForHealthyAsync(treeId, ct)` returns a task that completes when the tree returns to `Healthy` (synchronous fast-path when already `Healthy`). Each lookup uses exactly the id it is passed, while the sampler records a verdict under the id the WAL is written under, which is the physical copy's id once the tree is [aliased](tree-registry.md#tree-aliasing), so on an aliased tree a lookup by the logical id reads `Healthy` (see [Resolution and scope](wal-saturation-signal.md#resolution-and-scope)). |
| `IWalSaturationObserver` | DI hook (push) | `OnStateChangedAsync(change, ct)` is invoked once per transition with a `WalSaturationStateChange` payload. Registered via `services.AddSingleton<IWalSaturationObserver, MyObserver>()`. Exceptions are caught and logged; the dispatcher continues to the next observer. |
| `WalSaturationStateChange` | `readonly record struct` | `TreeId`, `PreviousState`, `NewState`, `AttributedPartition?`, `AttributedShard?`, `ObservedAt`, `Cause`. `TreeId` is the id the WAL is written under, which is the physical copy's id on an aliased tree. The two attribution slots are best-effort and neither is filtered by `Cause`: `AttributedPartition` is the partition with the highest admission depth in the window (`null` when every partition was idle), and `AttributedShard` is a shard that recorded a dispatch-timeout, provider-failure, flush-latency or pin-latency trip in the window (`null` when none did). `Cause` is the `WalSaturationCause` the transition was attributed to. |
| `WalSaturationCause` | `enum` (`None`, `DispatchTimeouts`, `ProviderFailures`, `FlushLatency`, `AdmissionDepth`, `MaterialiserDrainLag`, `MaterialiserPinLatency`) | Which sampler input drove a transition, so an observer can route an alert at the subsystem actually under pressure. Best-effort and single-valued: when several inputs cross in the same window the first evaluated is reported. `None` on every transition back to `Healthy`, and on a `Throttled` reached only through the recovery-window hold. |

The signal is driven by six sampler inputs:

- **Admission-semaphore depth.** Per-partition `in_flight / WalMaxPendingBatches` ratio. `>= WalSaturationThrottledRatio` (default 0.75) raises a tree to `Throttled`. A semaphore at its cap with parked callers raises it to `Saturated` only when `WalSaturationAcuteOnly` is `false`; under the default (`true`) an at-cap partition reads `Throttled`, because the semaphore already applies that back-pressure itself.
- **Dispatch-timeout rate.** Trips of `WalAppendDispatchTimeout` observed within a single sample window. `>= WalSaturationDispatchTimeoutThreshold` (default 1) raises a tree to `Saturated` regardless of admission depth.
- **Provider-failure rate.** Exceptions surfaced from a downstream WAL partition append (single or batched) dispatch within a single sample window, other than a cancellation (any `OperationCanceledException`), a shutdown refusal (`LatticeShuttingDownException`), or the writer's own dispatch-deadline expiry, which counts on the dispatch-timeout input instead. `>= WalSaturationProviderFailureRateThreshold` (default 1; set to `0` to disable) raises a tree to `Saturated` regardless of admission depth and dispatch-timeout trips. Captures the regime where the provider's commit calls return quickly but terminally fail (e.g. the Azure Tables single-account 409-Conflict burst), so the silo surfaces the saturation regime instead of silently leaking entries.
- **Flush latency.** Opt-in through `WalSaturationFlushLatencyThreshold` (default `null`, disabled): provider flushes at or above the threshold in `WalSaturationFlushLatencySampleWindows` consecutive windows raise a tree to `Saturated`.
- **Materialiser drain lag.** Fresh offset-reporting consumers whose oldest unread append age exceeds `WalSaturationMaterialiserLagThreshold` for `WalSaturationMaterialiserLagSampleWindows` consecutive windows hold the tree at `Throttled`, never `Saturated`; old mutation HLCs do not manufacture lag. Missing local history supplies an explicitly logged lower bound, not an HLC fallback.
- **Materialiser pin latency.** Opt-in through `WalSaturationMaterialiserPinLatencyThreshold` (default `null`, disabled): durable leaf-materialiser pin writes that are slow or fault in `WalSaturationMaterialiserPinLatencySampleWindows` consecutive windows hold a tree at `Throttled` - never `Saturated`.

The tree's state is the worst case across these inputs across every partition / shard, and `WalSaturationRecoveryWindow` holds a tree at `Throttled` for a short window after its last `Saturated` observation.

### Polling (canonical TCP-read-loop pattern)

```csharp verify
var signal = client.ServiceProvider.GetRequiredService<IWalSaturationSignal>();
while (!cancellationToken.IsCancellationRequested)
{
    if (signal.GetCurrentState("my-tree") == WalSaturationState.Saturated)
    {
        await Task.Delay(TimeSpan.FromMilliseconds(50), cancellationToken);
        continue;
    }
    // Continue reading from the producer transport (TCP, gRPC, queue, ...)
    // and dispatching SetAsync / SetManyAsync calls.
}
```

The polling getter costs one concurrent-dictionary lookup returning an `enum` - it is safe to call inside any per-message check on the producer hot path. The `SetAsync` / `SetManyAsync` hot path on `ILattice` is unchanged: the sampler runs on its own timer and never adds per-call work.

### Canonical per-call back-pressure helper (`ApplyBackPressureAsync`)

For TCP listeners, saga coordinators, and other consumers that drive offered load through a per-call decision loop, the library packages the three-state response pattern in a single call:

```csharp verify
var signal = client.ServiceProvider.GetRequiredService<IWalSaturationSignal>();
while (!cancellationToken.IsCancellationRequested)
{
    // Per-call back-pressure: no-op on Healthy, brief delay on
    // Throttled (1 ms default - tunable via the overload), full
    // park-until-Healthy on Saturated.
    await signal.ApplyBackPressureAsync("my-tree", cancellationToken);

    // Continue reading from the producer transport and dispatching
    // SetAsync / SetManyAsync calls.
}
```

The helper centralises the canonical response pattern so consumers do not roll their own (a recurring source of "the signal fires but back-pressure is too soft" when the consumer's Throttled response is `Task.Yield()` instead of an honest delay). The default Throttled delay (1 ms) slows a 10 k events/sec offered stream to ~1 k events/sec - enough to give the writer's admission gate time to drain before the regime escalates to Saturated, without producing a perceptible per-call latency penalty when the regime is transient. Pass an explicit `TimeSpan` to the four-argument overload to tune the strength of the Throttled response. Both overloads are extension methods on `WalSaturationSignalExtensions`, whose `DefaultThrottledDelay` (1 ms) is the delay the three-argument overload applies. The helper reads the verdict through `GetCurrentState`, so when it is passed the logical id of an aliased tree it reads `Healthy` and applies no back-pressure (see [Resolution and scope](wal-saturation-signal.md#resolution-and-scope)).

### Await (single recovery wait)

```csharp verify
var signal = client.ServiceProvider.GetRequiredService<IWalSaturationSignal>();
// Block until the tree returns to Healthy, or until the caller's CT fires.
await signal.WaitForHealthyAsync("my-tree", cancellationToken);
```

`WaitForHealthyAsync` returns `Task.CompletedTask` synchronously when the tree is already `Healthy`, so the fast-path is allocation-free. When the tree is not `Healthy`, the awaiter completes on a sample tick that observes the tree at `Healthy` - at worst one `WalSaturationSampleInterval` beyond the underlying recovery, unless more than `WalSaturationRecoveryReleaseBatch` callers are parked on the tree, in which case the backlog is released oldest-first across consecutive ticks.

### Push (subscription model)

Implement the observer:

```csharp verify
public sealed class MyBackPressurePolicy : IWalSaturationObserver
{
    public ValueTask OnStateChangedAsync(WalSaturationStateChange change, CancellationToken cancellationToken)
    {
        // React to the transition. Keep this fast - long-running work
        // belongs on a channel drained by an IHostedService.
        return ValueTask.CompletedTask;
    }
}
```

Register it on the silo's DI container:

```csharp verify
public sealed class MyBackPressurePolicy : IWalSaturationObserver
{
    public ValueTask OnStateChangedAsync(WalSaturationStateChange change, CancellationToken cancellationToken)
    {
        // React to the transition. Keep this fast - long-running work
        // belongs on a channel drained by an IHostedService.
        return ValueTask.CompletedTask;
    }
}

public static void Register(ISiloBuilder siloBuilder)
{
    siloBuilder.Services.AddSingleton<IWalSaturationObserver, MyBackPressurePolicy>();
}
```

Multiple observers may coexist; they are invoked in registration order. Exceptions thrown by one observer are logged as a warning and suppressed - the others continue to run. Observers do not see the per-tick state; they see only the transitions, so a tree that holds `Throttled` for an hour produces one `Healthy -> Throttled` callback at the start and one `Throttled -> Healthy` callback at the end.

### Metrics

| Instrument | Type | Tags | Description |
|------------|------|------|-------------|
| `orleans.lattice.wal.saturation.state` | observable gauge (long) | `tree` | Current per-tree state as a step function, unit `{state}`. Values: `0` = Healthy, `1` = Throttled, `2` = Saturated. The regime is deliberately not also carried as a label: the value already encodes it, and a state label fragmented the per-tree series on every transition. A tree appears only once the sampler has observed a signal for it. |
| `orleans.lattice.wal.saturation.transitions` | counter (long) | `tree`, `state`, `previous_state`, `cause`, optional `partition`, optional `shard` | Incremented once per per-tree transition, unit `{transition}`. The state tag values are lowercased enum names (`healthy`, `throttled`, `saturated`); `cause` is the attributed `WalSaturationCause` in lowercase snake case (`none`, `dispatch_timeouts`, `provider_failures`, `flush_latency`, `admission_depth`, `materialiser_drain_lag`, `materialiser_pin_latency`). |

Both instruments also carry the derived `tenant` dimension that every Lattice instrument carries.

A flat-zero series on `transitions` is the healthy steady state. A rising rate of `state=throttled` transitions on a tree is the leading edge of the saturation regime; `state=saturated` is the regime itself. Pair with the `state` observable gauge for "what is the current regime" and with the `transitions` counter for "how often is the regime changing" - flapping between `Throttled` and `Saturated` is a different operational signal from a sustained `Saturated`.

### Options

The sampler reads every option below from the global (unnamed) options except the five budgets - `WalAdmissionSaturationWaitBudget`, `WalAdmissionSaturationCallBudget`, `WalThrottledAdmissionPace`, `SetManyFanOutBudget` and `SetManyEnvelopeBudget` - which resolve per tree, so a per-tree override of a classification input has no effect. Two options are read on both sides: `WalSaturationAcuteOnly` also decides, per tree, when a caller parked at the writer admission gate resumes, and a per-tree `WalSaturationFlushLatencyThreshold` counts slow flushes but feeds the classifier only while the global value is also set. [Configuration](configuration.md) marks each option's scope.

| Option | Default | Description |
|--------|---------|-------------|
| `WalSaturationSampleInterval` | `200 ms` | Sampler cadence. The worst-case observer / await transition latency is one interval beyond the underlying signal crossing the threshold. Set to `Timeout.InfiniteTimeSpan` to disable the sampler entirely (signal pins to `Healthy`). |
| `WalSaturationThrottledRatio` | `0.75` | Per-partition admission-depth ratio at or above which the signal raises a tree to `Throttled`. Range `[0.0, 1.0]`. |
| `WalSaturationDispatchTimeoutThreshold` | `1` | Minimum dispatch-timeout trips per sample window that raise a tree to `Saturated` regardless of admission depth. |
| `WalSaturationProviderFailureRateThreshold` | `1` | Minimum provider-side commit failures per sample window that raise a tree to `Saturated` regardless of admission depth and dispatch-timeout trips. Captures the regime where provider commit calls return quickly but terminally fail (e.g. Azure Tables 409-Conflict bursts) so the silo surfaces the saturation regime instead of silently leaking entries. Set to `0` to disable the trigger entirely. |
| `WalSaturationFlushLatencyThreshold` | `null` (disabled) | Per-provider-flush wall-clock latency at or above which the WAL writer increments a per-(tree, shard) flush-latency trip counter that feeds the saturation classifier. Closes the small-batch blind spot the other three inputs cannot see (slow-but-successful flushes against a saturating storage account never fill the admission semaphore, trip the dispatch deadline, or tally a provider-failure). Must be positive when set; leaving it `null` is a zero-cost no-op. Pair with `WalSaturationFlushLatencySampleWindows`. |
| `WalSaturationFlushLatencySampleWindows` | `3` | Number of consecutive sample windows that must each observe a non-zero flush-latency-threshold trip-counter delta before the classifier upgrades the tree to `Saturated`. Noise floor for the flush-latency input. Minimum 1; has no effect when `WalSaturationFlushLatencyThreshold` is left at its default `null`. |
| `WalSaturationMaterialiserLagThreshold` | `30 s` | Age threshold for the oldest unread offset measured from local append times, not mutation HLCs. Consecutive breaches hold `Throttled`, never `Saturated`; missing history supplies a warned lower bound. `null` disables the input; otherwise positive. |
| `WalSaturationMaterialiserLagSampleWindows` | `3` | Consecutive sample windows the drain lag must stay over `WalSaturationMaterialiserLagThreshold` before the tree is held at `Throttled`. Minimum 1; has no effect when the threshold is `null`. |
| `WalDrainLagConsumerFreshness` | `5 min` | Report-age window for offset-aware drain sampling; cold reports remain registered for GC. `TimeSpan.Zero` disables freshness exclusion. Legacy HLC-only lag queries retain their leaf position-age filter. |
| `WalDrainLagHolderLogInterval` | `10 min` | Minimum repeat interval for over-threshold holder observations, ranking up to three consumers by descending unread-append age. First crossing logs immediately, recovery resets it, `null` means edge-only. Global options only; positive when set. |
| `WalSaturationMaterialiserPinLatencyThreshold` | `null` (disabled) | Materialiser pin-latency input: durable leaf-materialiser pin writes that take at least this long, or fault, in `WalSaturationMaterialiserPinLatencySampleWindows` consecutive windows hold the tree at `Throttled` (never `Saturated`). The only input measured against durable storage rather than in-memory progress. Must be positive when set. |
| `WalSaturationMaterialiserPinLatencySampleWindows` | `3` | Consecutive sample windows that must each record a slow or faulted pin write before the pin-latency input holds the tree at `Throttled`. Minimum 1; has no effect when the threshold is `null`. |
| `WalSaturationRecoveryWindow` | `1 s` | Window after the most-recently observed `Saturated` transition during which the classifier holds a tree at or above `Throttled` even if the current sampler tick's depth observation classifies it as `Healthy`. Defends against bursty per-partition WAL drain where the per-tick `max(depth_ratio)` oscillates `~1.0 <-> ~0.0` and the classifier would otherwise flap `Healthy <-> Saturated` at the sampler cadence with `Throttled` never observed as a stable state. Set to `TimeSpan.Zero` to disable the upgrade (per-tick depth observation drives the regime directly); set to `Timeout.InfiniteTimeSpan` to hold `Throttled` forever after the first `Saturated` observation. |
| `WalSaturationAcuteOnly` | `true` | When `true`, only acute causes (dispatch timeouts, provider failures, sustained flush latency) classify a partition `Saturated`; an admission semaphore merely at its cap reads `Throttled`, and a caller parked at the writer admission gate resumes once its partition leaves `Saturated` rather than waiting for `Healthy`. Set `false` to restore the historical at-cap `Saturated` classification. |
| `WalSaturationRecoveryReleaseBatch` | `16` | Maximum number of parked WAL-admission waiters a recovered partition admits per sampler tick. Bounds the burst a recovery hands back to the admission pipeline so the released population cannot immediately re-saturate the partition it was waiting on, which would leave the gate flapping with no net progress. Waiters are released oldest-first, and the release is level-triggered so a paced release never strands its residue: under the default `WalSaturationAcuteOnly = true` a gate waiter only needs its partition to leave `Saturated`, so every non-`Saturated` tick (`Throttled` included) drains a further batch; with `WalSaturationAcuteOnly = false` every `Healthy` tick does. Set to `0` to release every parked waiter at once. |
| `WalAdmissionSaturationWaitBudget` | `5 s` | Wall-clock budget the WAL writer's admission gate spends waiting, when the target partition reads `Saturated`, for that partition to leave `Saturated` (to return to `Healthy` when `WalSaturationAcuteOnly = false`) before refusing the dispatch with [`LatticeSaturatedException`](#saturation-back-pressure---latticesaturatedexception). Sized shorter than `WalAppendDispatchTimeout` (so the saturation refusal wins over the dispatch timeout) and longer than one `WalSaturationSampleInterval` (so a transient classifier flap does not surface as a refusal). Set to `TimeSpan.Zero` to disable the gate entirely (the historical pre-admission-gate behaviour). Set to `Timeout.InfiniteTimeSpan` to wait forever on recovery. |
| `WalAdmissionSaturationCallBudget` | 15 s | Wall-clock budget **one top-level call** may spend waiting at the WAL admission saturation gate, summed across every append and every retry layer. `WalAdmissionSaturationWaitBudget` bounds one *wait*, not one *call*: the write path holds three nested retry layers and each re-dispatch opened a fresh budget, so a call could accumulate a multiple of it while every individual wait stayed correctly bounded ([#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348) remedy 3). The call is identified by a start instant its first public entry point stamps into `RequestContext`; nested entry points inherit it rather than re-stamping. The gate takes the smaller of the remaining allowance and the per-append budget, and refuses immediately once the allowance is spent. Writes with no ambient call (convergence-only, background) keep the per-append bound unchanged. `TimeSpan.Zero` means "never wait within a call". **Finite by default from Orleans.Lattice 10.0** (3x the per-append default); before that release it defaulted to `Timeout.InfiniteTimeSpan`, which you can set to retain the previous behaviour ([#3390](https://github.com/NSTA1/Orleans.Lattice/issues/3390)). |
| `WalThrottledAdmissionPace` | `25 ms` | Per-append pacing delay the WAL writer applies before admission while the target partition reads `Throttled`. It gives the `Throttled`-only inputs (such as drain lag) teeth on the local write path, where the `Saturated`-only admission gate never engages. A pure back-off: it never throws, and it is skipped on `Saturated` (the admission gate governs that case). `TimeSpan.Zero` disables it; negative values are rejected. |
| `SetManyFanOutBudget` | 30 s | Wall-clock budget `SetManyAsync` spends awaiting its shard fan-out before refusing the call with [`LatticeSaturatedException`](#saturation-back-pressure---latticesaturatedexception) (`SaturationSource` = `SetManyFanOut`). Bounds the *slowest branch*, which is what a batch actually pays: without it the call tracks the branch p99 and degrades as the shard count rises ([#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348)). Refusal sheds the caller and rolls nothing back - already-committed branches stay committed. Unlike `WalAdmissionSaturationWaitBudget`, `TimeSpan.Zero` is **rejected** rather than treated as a disable sentinel (it would refuse every batch); it is **finite by default from Orleans.Lattice 10.0**; before that release it defaulted to `Timeout.InfiniteTimeSpan` (unbounded), which you can set to retain the previous behaviour ([#3386](https://github.com/NSTA1/Orleans.Lattice/issues/3386)). |
| `SetManyEnvelopeBudget` | `Timeout.InfiniteTimeSpan` | Wall-clock budget for the **whole** `SetManyAsync` call - its `gate`, `route`, `bucket` and `fanout` stages together - before refusing it with [`LatticeSaturatedException`](#saturation-back-pressure---latticesaturatedexception) (`SaturationSource` = `SetManyEnvelope`). Bounds the *sum*, which `SetManyFanOutBudget` structurally cannot: [#2685](https://github.com/NSTA1/Orleans.Lattice/issues/2685) measured a `gate` of 4,108.96 ms plus a `fanout` of 26,709.17 ms totalling 30,818 ms against a 30,000 ms response timeout, with **neither stage breaching alone**, so a fan-out budget sized for the fan-out never fired and the caller saw an anonymous Orleans timeout. The two compose - the fan-out waits for the narrower of them - and unlike the fan-out budget this one also bounds single-shard batches, which have an envelope but no slowest branch. The refusal carries a per-stage breakdown so the stage that *moved* is named rather than the stage that is merely largest. `TimeSpan.Zero` is **rejected**; defaults to `Timeout.InfiniteTimeSpan`, so the bound is opt-in. Size it below the governing `ResponseTimeout` (25 s against the 30 s Orleans default) so the refusal reaches a caller that is still listening. |

See [WAL Saturation Signal](wal-saturation-signal.md) for the full design including the per-tree resolution contract, the multi-tree aggregate view, and the bench-side adoption pattern.

### Consumers

In addition to application callers, the `Orleans.Lattice.Replication` package consumes this signal automatically: a receiver's `WalSaturationReceiverFlowControlPolicy` (registered by `AddLatticeReplication` by default) reads `IWalSaturationSignal.GetCurrentState` under the push's logical tree name after each applied push and translates the regime into the backoff hints carried on the `ReplicationAck`, so a saturated receiver asks the sender to ship smaller batches and pause before its local admission gate faults the apply. On an aliased receiver tree that lookup reads `Healthy`, so the receiver sends no back-off hint (see [Resolution and scope](wal-saturation-signal.md#resolution-and-scope)). See [Receiver flow control](../lattice.replication/receiver-flow-control.md#built-in-wal-saturation-policy).

## WAL consumer cursors - `IWalCursorRegistry`

Every consumer of a tree's write-ahead log - a leaf materialiser, a
materialised-view maintainer, a WAL subscriber, the replication shipper, or a
custom bridge - reports the highest `HybridLogicalClock` it has fully consumed
to the silo's `IWalCursorRegistry`. The WAL garbage collector
(`ILatticeWalGc.RunOnceAsync`) never trims past the minimum cursor across the
registered consumers, so a consumer that stops reporting holds the log rather
than losing entries. `AddLattice` registers the default
`InMemoryWalCursorRegistry`, which is process-local and lost on silo restart:
each consumer re-reports its cursor after a restart. `AddWalCursorRegistry(Func<IServiceProvider, IWalCursorRegistry>? factory = null)`
replaces that default with a host-supplied registry when a factory is given,
and in every case opts in to durable leaf-materialiser cursor reporting (so the
collector also respects each leaf's durable checkpoint across a restart) and
the shared WAL tailing subscriber. The durable WAL storage providers
(`AddAzureTableWalStorage`, `AddFileWalStorage`), `AddLatticeViews`, and
`AddLatticeReplication` call it for you; the storage providers and the
replication package also register the collector itself
(`AddLatticeWalGc(Func<IServiceProvider, ILatticeWalGc>? factory = null)`) and
the per-silo scheduler that runs it every `LatticeOptions.WalGcInterval`. See
[WAL](wal.md) for the full trim predicate.

| Member | Signature | Description |
|--------|-----------|-------------|
| `ReportCursorAsync` | `Task ReportCursorAsync(string treeName, string consumerId, HybridLogicalClock cursor, CancellationToken cancellationToken = default)` | Reports the highest HLC the consumer has fully consumed. Monotonic per `(treeName, consumerId)`: a lower report is coalesced into the existing entry rather than moving the cursor back. The cursor must be greater than `HybridLogicalClock.Zero`. |
| `ReportCursorAsync` (blocked floor) | `Task ReportCursorAsync(string treeName, string consumerId, HybridLogicalClock cursor, HybridLogicalClock? blockedAtHlc, CancellationToken cancellationToken = default)` | Also reports the lowest HLC of any partially-buffered atomic batch the consumer holds; the collector never trims an entry at or above the lowest such pin. Accepts `HybridLogicalClock.Zero` as the cursor for a pin-only registration, which the cursor minimum ignores. Each report replaces the previous pin; `null` clears it. |
| `ReportCursorAsync` (vector) | `Task ReportCursorAsync(string treeName, string consumerId, HybridLogicalClock cursor, VersionVector vector, CancellationToken cancellationToken = default)` | Also reports the per-origin `VersionVector` frontier the consumer has fully applied, coalesced by pointwise maximum. |
| `ReportCursorAsync` (vector + blocked floor) | `Task ReportCursorAsync(string treeName, string consumerId, HybridLogicalClock cursor, VersionVector vector, HybridLogicalClock? blockedAtHlc, CancellationToken cancellationToken = default)` | Both of the above. |
| `UnregisterAsync` | `Task UnregisterAsync(string treeName, string consumerId, CancellationToken cancellationToken = default)` | Removes a consumer so it no longer pins the log. Idempotent. |
| `GetMinCursorAsync` | `Task<HybridLogicalClock?> GetMinCursorAsync(string treeName, CancellationToken cancellationToken = default)` | Minimum cursor across every registered consumer (pin-only registrations excluded), or `null` when none has reported. Includes cold consumers, because it feeds the trim floor. |
| `GetMinCursorForDrainLagAsync` | `Task<HybridLogicalClock?> GetMinCursorForDrainLagAsync(string treeName, long reportedAtOrAfterTicks, CancellationToken cancellationToken = default)` | Legacy HLC lag-plane query, never a GC trim floor. The saturation sampler instead reads inclusive partition checkpoints: from the default `InMemoryWalCursorRegistry` it copies out only the consumers that reported inside `WalDrainLagConsumerFreshness`, and from any other registry it reads `SnapshotAsync`. |
| `ReportCheckpointAsync` | `Task ReportCheckpointAsync(string treeName, string consumerId, HybridLogicalClock cursor, int walPartition, long checkpointOffset, CancellationToken cancellationToken = default)` | Reports an inclusive offset independently of HLC advancement; `-1` means unread. Preserves causal vectors and blocked-floor pins. The default interface implementation forwards only the HLC; custom registries must implement offset storage for drain-age sampling. |
| `ClearCheckpointAsync` | `Task ClearCheckpointAsync(string treeName, string consumerId, int walPartition, CancellationToken cancellationToken = default)` | Withdraws one partition's advisory offset claim, leaving the cursor and other partitions unchanged; the next `ReportCheckpointAsync` claims again. A resident leaf whose checkpoint the live advance moved calls it (issue #5981). The default interface implementation does nothing, so a custom registry's drain age stays as conservative as before. Never a retention floor. |
| `GetRegisteredTreeNamesAsync` | `Task<IReadOnlyList<string>?> GetRegisteredTreeNamesAsync(CancellationToken cancellationToken = default)` | Lists cursor-registered trees even before a post-start append. Null explicitly means unsupported discovery in a legacy registry, not an empty population; the sampler warns and can sample only observed WAL trees in that case. |
| `GetCausalStableAsync` | `Task<VersionVector?> GetCausalStableAsync(string treeName, CancellationToken cancellationToken = default)` | Pointwise-minimum `VersionVector` across the consumers that reported one (an origin is kept only when every reporter names it), or `null` when none has. |
| `GetBlockedFloorAsync` | `Task<HybridLogicalClock?> GetBlockedFloorAsync(string treeName, CancellationToken cancellationToken = default)` | Minimum blocked-floor pin across the consumers currently reporting one, or `null`. |
| `SnapshotAsync` | `Task<IReadOnlyList<WalCursorSnapshot>> SnapshotAsync(string treeName, CancellationToken cancellationToken = default)` | Point-in-time copy of every registered consumer's entry, for diagnostics. |

`WalCursorSnapshot` is the `readonly record struct` `SnapshotAsync` returns:

| Member | Type | Meaning |
|--------|------|---------|
| `ConsumerId` | `string` | The reporting consumer. |
| `Cursor` | `HybridLogicalClock` | Highest HLC fully consumed; `HybridLogicalClock.Zero` for a pin-only registration. |
| `LastReportedAtTicks` | `long` | UTC ticks of the most recent report, including a re-report of an unchanged position. |
| `Vector` | `VersionVector?` | The reported per-origin frontier, or `null` for a consumer that reports HLC only. |
| `BlockedAtHlc` | `HybridLogicalClock?` | The consumer's current blocked-floor pin, or `null`. |
| `CursorAdvancedAtTicks` | `long?` (`init`) | UTC ticks of the last strict HLC advance; `0` means no observed advance and `null` means unknown. Retained for diagnostics and legacy HLC lag-plane eligibility; offset-aware drain age uses checkpoint reports instead. |
| `CheckpointOffsets` | `IReadOnlyDictionary<int, long>?` (`init`) | Inclusive durable scanned offsets per partition, independently monotonic from the applied HLC. Null means unavailable. Registry snapshots expose immutable offsets; causal and blocked GC floors do not read them. |

## Domain faults - `ILatticeDomainFault`

Marker interface implemented by every public Lattice exception that derives from a BCL exception subclass (`InvalidOperationException`, `TimeoutException`, `UnauthorizedAccessException`, `KeyNotFoundException`) rather than directly from `Exception`. It declares no members and adds no state.

Those base types were chosen for backwards compatibility, but the inheritance is a hazard rather than a convenience: a broad `catch (InvalidOperationException)` written for some unrelated condition silently absorbs a Lattice domain fault and applies remediation calibrated for a different problem. `ILatticeDomainFault` gives such a handler a way to decline it:

```csharp verify
var entries = new List<KeyValuePair<string, byte[]>>
{
    new("k1", new byte[] { 0x01 }),
};

try
{
    await lattice.SetManyAsync(entries);
}
catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)
{
    // Genuine API misuse. A Lattice domain fault (saturation, quota,
    // shutdown, fencing, ...) is declined here and falls through to a
    // handler that understands it, instead of being absorbed.
    Console.WriteLine(ex.Message);
}
```

The marker does **not** mean "never handle this". Catching a domain fault *by its own type* remains the correct way to handle it and is unaffected - `catch (LatticeSaturatedException)` behaves exactly as documented below, and an internal retry loop that catches `ShardActivationTimeoutException` by name still absorbs and retries it. The marker constrains only a broad catch of the **base** type.

`ILatticeValueValidationFault` extends `ILatticeDomainFault` for one family: an expected refusal of a value before it is committed, raised by a package that validates values (the schema package's `LatticeSchemaViolationException` implements it). It carries `Code` (a stable machine-readable validation category), `TreeId`, `Key` and `Reason`, and never the submitted value, so a transport can recognise and report a validation refusal - by `catch (Exception ex) when (ex is ILatticeValueValidationFault)` - without referencing the package that performed the validation.

A reflection gate enumerates each enrolled package's assembly at run time and fails if a public exception with a foreign base does not implement the marker, so the set cannot drift as exceptions are added. The gate is the shared `DomainFaultMarkerContractTestsBase` in the testing library, enrolled per test project - today for the core library and the replication, backup, schema, auth, membership, API abstractions, API auth and repository-context MCP packages; it fails loudly if a scan examines no public exceptions, so a broken enumeration cannot pass as a clean one.

## Shutdown back-pressure - `LatticeShuttingDownException`

Public typed exception thrown by any `ILattice` operator (and by the internal saga coordinator on its caller-facing throw path) when the operation cannot complete because the owning silo's write-ahead-log writer is draining as part of host shutdown. The typed slot lets callers that care about the shutdown regime explicitly distinguish it from genuine `InvalidOperationException` failures (which are not back-pressure). It derives from `InvalidOperationException` for backwards compatibility, but that inheritance is a hazard rather than a convenience: a broad `catch (InvalidOperationException)` absorbs the refusal and typically retries, which cannot succeed because the writer drain is a one-way transition. The type implements [`ILatticeDomainFault`](#domain-faults---ilatticedomainfault), so a broad handler declines it with `catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)`; catching it by name remains correct.

Surfaces from four distinct shutdown failure shapes that share the same operational meaning ("this silo is going away; the operation was refused"):

- **Lifetime-aware pre-dispatch fast-fail.** The public write entry points on `ILattice` - `SetAsync` (both overloads), `SetIfVersionAsync`, `ApplyCrdtDeltaAsync` (both overloads), `ApplyCrdtDeltaManyAsync`, `GetOrSetAsync`, `SetManyAsync`, `SetManyWherePredicateAsync`, `SetManyAtomicAsync`, `SetManyAtomicWhereAsync`, `DeleteAsync`, `DeleteRangeAsync`, and `DeleteRangeWherePredicateAsync` (the bulk-load entry points do not take this pre-check) - check `IHostApplicationLifetime.ApplicationStopping` first and throws this exception *before* it touches the activation directory or dispatches to the WAL writer once the host has begun shutting down. The same pre-check guards the internal shard-root write path and the operator-driven tombstone-compaction pass, so a single `catch`/`is` check covers every write path rather than only the atomic-write saga. The check is null-tolerant: non-hosted test activations (which do not register `IHostApplicationLifetime`) are unaffected.
- **Writer-side drain refusal.** The WAL commit-log writer's drain path flips the per-instance drain flag; any new append (single or batched) dispatch after the flip throws this exception inline.
- **Admission-semaphore drain release.** A caller already parked on the per-partition admission semaphore when the drain fired sees the release-by-drain surface as this exception (rather than the legacy `TimeoutException(WalDrainBudget)` shape).
- **Saga-coordinator short-circuit.** When the atomic-write saga coordinator detects any of the above (or the Orleans `OrleansMessageRejectionException` "Unable to create local activation" / "invalid activation" shape that fires when a leaf grain has been deactivated as part of the same shutdown), the saga skips its retry loop and its whole compensation path - no abort is recorded or broadcast, and no further saga state is written - and wraps the cause in this exception so consumers can detect the regime via a single `is` check.

Caller contract: treat as back-pressure, not as a real failure. The entries the operation carried were never durably committed, but the silo refused to accept them because the host is going away rather than because the storage layer rejected them. A caller observing this exception should abandon the operation rather than retry it - every subsequent attempt against the same silo activation in this lifetime will fail with the same exception, because the writer drain is a one-way transition. Long-lived clients should either fail over to a peer silo (if the cluster is multi-node) or surface the back-pressure to upstream callers (drop the request, queue it to a side outbox, or rate-limit). Re-issuing the same operation after the host restarts is the normal recovery path; the previously failed entries are not durable, so the re-issue is a fresh attempt against a fresh silo activation.

```csharp verify
var entries = new List<KeyValuePair<string, byte[]>>
{
    new("k1", new byte[] { 0x01 }),
    new("k2", new byte[] { 0x02 }),
};

try
{
    await lattice.SetManyAsync(entries);
}
catch (LatticeShuttingDownException)
{
    // The host is shutting down. The entries did not commit.
    // Queue them to a side buffer / fail over to a peer silo /
    // surface back-pressure to the caller; do NOT retry against
    // this lattice activation.
}
```

On the `SetManyAtomicAsync` path, a shutdown refusal records no terminal outcome. The saga does not complete: it persists nothing further, records no abort, and leaves its persisted state at the execute phase with its keepalive reminder still registered, and it throws this exception to the caller. A later reminder-driven resume on a live activation re-runs the saga from its persisted position and drives it to a terminal outcome, and only then does the `orleans.lattice.atomic_write.completed` counter record it - as `committed`, `failed`, or `compensated`. Because that resume comes after the caller's decide-by deadline, a saga that had not recorded its commit is compensated rather than committed; re-issuing the same `operationId` instead resumes it forwards (see [Atomic Writes - Batches whose caller was answered](atomic-writes.md#batches-whose-caller-was-answered)). The counter's `shutdown_refused` outcome value is not produced by any code path, so a dashboard cannot use it to count shutdown refusals; count this exception at the caller instead.

### Quieter shutdown logs

During the host deactivation window the Orleans runtime emits a `Warning` per in-flight grain call from two transport tear-down categories (`Orleans.Messaging` - "the silo is blocking application messages" - and `Orleans.Runtime.Placement.PlacementService` - "Unable to create local activation"). That is expected shutdown back-pressure, not a fault, but at steady-state verbosity it floods the silo log on every clean stop. `AddLattice` installs an in-library logger filter that demotes **only** those two categories' `Warning` records, and **only** while `IHostApplicationLifetime.ApplicationStopping` is signalled; on a healthy host the categories keep their `Warning` floor, and `Error`/`Critical` always survive even during shutdown so a genuine transport fault is never hidden. The filter is a Microsoft.Extensions.Logging `LoggerFilterRule` (not an `IGrainCallFilter`) because the records originate inside the Orleans runtime's own logging rather than in the grain-call pipeline. No host configuration is required; the demotion is automatic with `AddLattice`.

## Saturation back-pressure - `LatticeSaturatedException`

Public typed exception thrown when an operation is refused because the tree's storage layer is back-pressured - most commonly by the WAL writer admission gate and the atomic-write saga coordinator, when the per-tree `IWalSaturationSignal` reported `WalSaturationState.Saturated` for longer than the caller's configured wait budget. Distinct from [`LatticeShuttingDownException`](#shutdown-back-pressure---latticeshuttingdownexception): saturation is a *recoverable* steady-state regime (offered load is exceeding the storage layer's sustained drain rate), not a one-way silo shutdown. Ten seams raise it - the WAL writer admission gate, the atomic-write saga coordinator, the snapshot-cursor open path, the per-silo replay-permit admission gate, the `SetManyAsync` shard fan-out, the `SetManyAsync` whole-call envelope, the transaction-registry row-size admission bound, the WAL path when a transient storage fault or a deadline fails an append whose outcome is unknown, the WAL shard when it refuses an append before handing it to storage, and a shard that already has too many batch writes open - and the `SaturationSource` property names which one, because their triggers and their safe recovery differ. The typed slot lets callers that care about the saturation regime explicitly distinguish it from genuine `InvalidOperationException` failures. It derives from `InvalidOperationException` for backwards compatibility, but that inheritance is a hazard rather than a convenience, and this exception is the worked example: a broad `catch (InvalidOperationException)` elsewhere in the routing layer once absorbed this back-pressure signal, discarded the whole routing cache and re-fanned-out every shard, amplifying load on a tree that was already saturated in proportion to the shard count. The type implements [`ILatticeDomainFault`](#domain-faults---ilatticedomainfault), so a broad handler declines it with `catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)`; catching it by name and backing off remains the correct handling.

Surfaces from ten distinct saturation failure shapes that share the same operational meaning ("this tree's storage layer is back-pressured; the operation was refused"):

- **Writer-side admission refusal.** The WAL commit-log writer consults the saturation verdict for the target partition before each per-partition admission acquire. On `Saturated`, the writer waits up to `LatticeOptions.WalAdmissionSaturationWaitBudget` (default 5 seconds) for that partition to leave `Saturated` (to return to `Healthy` when `WalSaturationAcuteOnly = false`) and, if the regime persists, throws this exception so callers observe the back-pressure in budget time instead of parking on the admission semaphore for up to `WalAppendDispatchTimeout` (default 30 seconds). Reported as `LatticeSaturationSource.WalAdmission`.

  The gate is additionally bounded **per top-level call** by `LatticeOptions.WalAdmissionSaturationCallBudget`. The per-append budget bounds one *wait*; it does not bound a *call*, because the write path holds three nested retry layers (the stale-routing retry, the shard-activation retry, and the per-leaf batch-dispatch retry) and each re-dispatch opened a fresh one, so a single call could accumulate a multiple of the configured budget while every individual wait stayed correctly bounded. The gate now takes the smaller of the call's remaining allowance and the per-append budget, and refuses without waiting once the allowance is spent. It defaults to 15 seconds from Orleans.Lattice 10.0 ([#3390](https://github.com/NSTA1/Orleans.Lattice/issues/3390)); set `Timeout.InfiniteTimeSpan` to leave only the per-append budget in force, in which case the multiplication measured in [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348) is unmitigated.
- **Saga-coordinator quiesce refusal.** The atomic-write saga's quiesce-on-saturated preflight runs before each batched dispatch and parks the saga on `WaitForHealthyAsync` up to the lesser of a fixed 30-second saga quiesce cap and the tree's `WalAppendDispatchTimeout`. On budget expiry with the tree still `Saturated`, the saga's fast-path refuses with this exception rather than re-dispatching the same RowKeys into a still-throttled storage account (the canonical 409-Conflict amplification regime); the saga's persisted state stays at `Execute` with the current `NextIndex` so the caller's next retry on the same `operationId` resumes from where the refusal stopped. The preflight looks the signal up under the tree id the saga addressed, so on an aliased tree it reads `Healthy` and does not engage (see [Resolution and scope](wal-saturation-signal.md#resolution-and-scope)). Reported as `LatticeSaturationSource.AtomicWriteSaga`.
- **Snapshot-cursor open shed.** Opening a snapshot cursor is expensive, so an open whose starting position routes to a WAL partition that already reads `Saturated` is shed immediately - before routing resolution and the capture fan-out - rather than amplifying its own collapse. Unlike the two gates above there is no wait budget: the shed is immediate. Only `Saturated` sheds, so a `Throttled` tree stays browsable, and a saturated sibling partition does not shed an open whose own partition is not saturated ([#3395](https://github.com/NSTA1/Orleans.Lattice/issues/3395)). Gated by the default-on `ShedSnapshotOpensWhenSaturated` option. Like the saga preflight, the shed looks the signal up under the tree id the open addressed, so it does not engage on an aliased tree (see [Resolution and scope](wal-saturation-signal.md#resolution-and-scope)). Reported as `LatticeSaturationSource.SnapshotCursorOpen`.
- **Replay-permit admission refusal.** The per-silo WAL replay-permit gate refuses an activation when a non-empty queue has a fresh smoothed wait at or above `LatticeOptions.WalReplayPermitMaxQueueWait`, independently of depth, or when the queue is at or above its circulating-permit depth bound and no queued activation has acquired a permit for that long (tagged `no_progress` when no permit holder has read a WAL slice in that time either, `holders_slow` when one has). Empty queues and stale means do not trigger the time-based arm. Setting either admission option to zero disables these refusals. A refused Interactive replay keeps its gate position while its callers are refused (issue #6006): the caller still receives this exception at once, and a retry while the replay is parked is refused at once too. This seam does **not** consult `IWalSaturationSignal`: it is driven by replay-permit wait and depth evidence, so it can fire on a tree whose signal reads `Healthy`. Reported as `LatticeSaturationSource.ReplayPermitAdmission`. Background starvation drives - the WAL GC sweep's blocked-leaf drives and a leaf's own coverage-lag timer drives - are refused under the same source when the gate's share for them has no free permit: they never queue, they share at most half the replay permits still in circulation (the resolved ceiling less every permit the memory, service-rate or storage-pressure back-pressure is withholding; at least one), and while that share holds more than one slot a timer drive never takes its last free slot, which is kept for WAL GC sweep drives (a single-slot share is shared, and the timer yields it while a refused sweep drive is outstanding). Those refusals stay inside the silo (the sweep records an `admission_refused` outcome and the refused leaf backs off) and never reach an `ILattice` caller. A range read is also refused under this source by the leaf itself rather than waiting on its replay barrier: while the leaf's replay is parked for a permit (#6523), once an admitted replay has been pending for one `LeafReplayBarrierWaitBudget`, while a re-armed replay is still running (#6691), and when a replay slice read stalls or a replay dependency fails transiently (see [`LeafReplayBarrierWaitBudget`](configuration.md#leafreplaybarrierwaitbudget)). A point read or write whose single bounded wait on the barrier expires is refused under this source too, with the budget's `TimeoutException` as `InnerException`; it applied nothing, because every leaf write awaits the barrier first ([#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)). After that, operations on given keys (`SetManyAsync` excepted) are refused at once, without a `TimeoutException`, until the leaf is open ([#7015](https://github.com/NSTA1/Orleans.Lattice/issues/7015)). For a read of given keys and a write or delete of one key the router waits and asks again, so its caller sees this only when the leaf stays closed for five sixths of the response timeout, or when 64 calls of the tree already wait on the silo. Waits declared `Bulk` through `LatticeReplayAdmissionContext` are excluded from the smoothed wait mean the time-based (`wait_exceeded`) arm reads, so a background backlog cannot refuse Interactive work (#6596).
- **Batch fan-out budget expiry.** `SetManyAsync` splits a batch across the shards its keys route to and awaits every branch. A batch therefore pays its *slowest* branch, so as the shard count rises the call tracks the branch p99 rather than the branch median - the collapse measured in [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348), where widening from four silos to eight *improved* the branch median 7.7x to 386 ms while the branch p99 degraded 11x to 94 s. The fan-out can now be bounded by `LatticeOptions.SetManyFanOutBudget`, which defaults to 30 seconds from Orleans.Lattice 10.0 (`Timeout.InfiniteTimeSpan` disables it): once the budget expires with branches still outstanding, the call is refused with this exception - whose message names the shard branches still outstanding - instead of blocking indefinitely, which is what makes the fan-out shed load rather than queue it. Like the other seams this reports back-pressure to the caller only - it is **not** a rollback. `SetManyAsync` is not atomic across shards, so branches that already committed stay committed and outstanding branches run to completion; only the moment the caller is told changes. Reported as `LatticeSaturationSource.SetManyFanOut`.
- **Batch envelope budget expiry.** The fan-out budget above bounds one stage. `SetManyAsync` runs four in sequence - `gate` (registering the tree's compaction reminder and arming its autonomic loops), `route`, `bucket`, `fanout` - and a call can breach the caller's deadline by *summing* them while no single stage breaches. [#2685](https://github.com/NSTA1/Orleans.Lattice/issues/2685) measured exactly that: a `gate` of 4,108.96 ms (12,085x its 0.34 ms healthy baseline, an uncached arming path running on every write) plus a `fanout` of 26,709.17 ms, totalling 30,818 ms against a 30,000 ms Orleans response timeout. A fan-out budget never fires at 26.7 s, so the caller received an anonymous `TimeoutException` naming no stage. `LatticeOptions.SetManyEnvelopeBudget` bounds the running total instead, defaults to `Timeout.InfiniteTimeSpan` so the bound is opt-in, composes with the fan-out budget (the fan-out waits for the narrower of the two), and also bounds single-shard batches, which the fan-out budget deliberately skips. The refusal carries a per-stage breakdown, so the next occurrence names the stage that moved rather than the stage that is largest. Like the other seams it is **not** a rollback: already-committed branches stay committed and outstanding ones run to completion. Reported as `LatticeSaturationSource.SetManyEnvelope`.
- **Transaction-registry capacity refusal.** Each shard of a tree's transaction registry (`TxRegistryShardCount`, default 1) persists its whole state as one grain-state row, and each completed saga leaves a tombstone in its shard's row for `TxDecisionRetention`. Before a new atomic-write saga does any work, its shard estimates its row size and refuses the saga when that estimate is at or above `LatticeOptions.TxRegistryAdmissionBudgetBytes` (default 768 KiB) even after purging expired tombstones. This keeps the row under the storage provider's per-row limit. In-flight sagas, status reads and recovery are never refused. A refused saga discards the transaction id it drew, so a retry mints a fresh id and, when `TxRegistryShardCount` is above 1, may land on a shard with room; a single shard's capacity returns only as its tombstones age out, so on an unsharded tree back off for seconds, not milliseconds. A single-tree write is never retried by the library. A cross-tree write has already recorded its preparing phase and armed its one-minute keepalive reminder before it dispatches the sub-sagas, so the caller still receives the refusal, but the keepalive re-dispatches the prepare phase about once a minute until the sub-sagas are admitted, and a retry with the same `operationId` re-attaches to that saga. Reported as `LatticeSaturationSource.TxRegistryCapacity` ([#3475](https://github.com/NSTA1/Orleans.Lattice/issues/3475)).
- **Transient storage fault on a WAL append ([#6863](https://github.com/NSTA1/Orleans.Lattice/issues/6863)).** When the WAL storage provider fails an append with a fault it classifies as transient through `IWalStorageProvider.IsTransientAppendFault` - on Azure Table storage a `500 OperationTimedOut` or `503 ServerBusy` on the entry-group transaction, a transport failure, or the provider's own retryable refusals such as the [#5810](https://github.com/NSTA1/Orleans.Lattice/issues/5810) phase-2 commit refusal - or when a flush outlives `LatticeOptions.WalFlushTimeout` while the provider call is still in flight (the inner exception is then the deadline's `TimeoutException`), the WAL shard fails every write that flush carried, and every append refused while its resync runs, with this exception, keeping the provider's exception as `InnerException`. The caller therefore never sees a raw provider type such as `Azure.Data.Tables.TableTransactionFailedException`, or a bare `System.TimeoutException` that it cannot tell from an Orleans response timeout, whatever the WAL backend. It reaches the caller of every data-plane write: `SetAsync`, `SetManyAsync` (with `UnappliedKeys` as above), atomic writes (inside the saga's own `AtomicWriteSaga` refusal; a cross-tree participant votes failed and the write aborts), and writes to a tree with materialised views. A fault the provider does not classify as transient - a malformed or oversized request, an authorization failure - reaches the caller unchanged, and a provider that does not override the method (the default answer is `false`) keeps surfacing its faults as before. **Unlike every other source, the outcome is unknown**: the provider was asked to write, and a request that timed out can still commit after the fault surfaced, so the write may have been applied in whole, in part, or not at all; a write that landed becomes visible once the shard's resync settles. Back off, then retry: re-issuing the same write is safe for an idempotent write (a set, a batch of sets, or an atomic write under the same `operationId`), and a write that is not idempotent, such as a read-modify-write increment, should re-read the key before retrying. Reported as `LatticeSaturationSource.WalStorageFault`, and `WriteOutcomeUnknown` is `true` on this refusal and on any refusal that wraps it (an atomic write's `AtomicWriteSaga` refusal, for example), so a handler can tell "may have been applied" from "refused" without walking the inner-exception chain. The gRPC facades keep their `ResourceExhausted` status for it, but their detail says the outcome is unknown rather than that the request was refused. The same source and contract cover every WAL deadline that gives up on an append whose provider or shard call was already in flight ([#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)): a flush the deactivation drain cancels, a slot the drain budget force-faults, and a WAL shard call that outlives the writer's `WalAppendDispatchTimeout`; each carries the deadline's `TimeoutException`.
- **WAL shard refusal before dispatch ([#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)).** An append the WAL shard never handed to storage - because its flush's preflight outlived `WalFlushPreflightTimeout` (the activation's scheduler did not resume it), or because the drain budget ran out before it was dispatched - was not written. It is refused with this exception and `SaturationSource` = `LatticeSaturationSource.WalShardRefusal`, `WriteOutcomeUnknown` = `false`, and the shard's own `TimeoutException` as `InnerException`; back off briefly and retry, which reaches a recovered shard or a fresh activation. When the shard is draining because its host is shutting down, the same appends are refused with `LatticeShuttingDownException` instead. The WAL writer's admission deadline - an append that waited `WalAppendDispatchTimeout` for a free slot in its partition's pending-append tracker - is refused before dispatch too, as `WalAdmission` with the deadline's `TimeoutException` inside. The shard root's leaf-dispatch retry re-attempts these, as it re-attempted the bare timeouts before. A write call that spans several appends can have landed the others, which `UnappliedKeys` accounts for on a batch.
- **Too many open batch writes on a shard ([#7068](https://github.com/NSTA1/Orleans.Lattice/issues/7068)).** A shard with `LatticeOptions.MaxConcurrentBatchWritesPerShard` (default 4,096) batch writes open refuses the next one before it logs or keeps anything of it. Reported as `LatticeSaturationSource.ShardBatchWrites`. Other shards can have written their part of the batch, and the call waits for them within `SetManyFanOutBudget` before it reports the refusal. Send the `UnappliedKeys` again after a short pause, or the whole batch when that is `null`. An atomic batch is never refused for this reason.

Carries the originating tree id in the `TreeId` property so caller-side diagnostics can attribute the back-pressure to the specific tree without parsing the exception message. When the writer-side admission gate refused, the property names the tree whose admission semaphore observed the saturation; when the saga refused, the property names the saga's tree (or, when an underlying writer-side `LatticeSaturatedException` was wrapped through `SetManyAsync`'s leaf fan-out, the extracted tree id of the writer-side refusal).

Also carries `SaturationSource`, a `LatticeSaturationSource` value naming which of the ten seams refused, or `Unspecified` when the refusal was not attributed - an exception built through a constructor that takes no source, or deserialised from a host that predates source attribution - which a handler should treat as not automatically retryable. Because the seams differ in what is safe to do next, a handler that retries must branch on this property rather than on the exception type alone.

Caller contract: treat as back-pressure and **retry after backing off**. Typical recovery is 1-10 seconds (until the underlying storage account or per-partition WAL admission gate drains). Long-lived consumers should also reduce offered load on the affected tree until the per-tree signal returns to `Healthy`. Unlike `LatticeShuttingDownException`, retries against the same silo activation can succeed once the regime clears.

Part of that contract is now honoured inside the library. The shard-dispatch envelope retries a `ReplayPermitAdmission` refusal on a jittered 2 s / 4 s ladder, so a refused leaf activation is shed and re-attempted instead of failing the caller ([#3294](https://github.com/NSTA1/Orleans.Lattice/issues/3294)). It retries **only** that member: re-attempting a `WalAdmission` refusal at that seam would re-issue the batch across every shard of an already-saturated tree, the amplification [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348) removed one layer above. That is why the discriminator is load-bearing rather than diagnostic decoration. Note the retry does not suppress `orleans.lattice.leaf.activation.failures{reason=refused_replay_admission}`: the activation still fails and is still counted, and the dispatch envelope recovers above it. The shard root's own leaf-dispatch retry (two re-attempts) also re-attempts a `WalStorageFault` refusal whose provider fault is a `TimeoutException` or `IOException`, exactly as it re-attempted those provider faults before they were translated; a `WalStorageFault` refusal that reaches the caller has therefore already outlasted that retry.

**Partial admission of a batch ([#5970](https://github.com/NSTA1/Orleans.Lattice/issues/5970)).** `SetManyAsync` is not atomic, so a refusal can leave part of a batch applied. A refused batch now says which part. `UnappliedKeys` on the refusal is a superset of the batch's keys that may not have landed, each listed once, so a caller can retry only those keys rather than the whole batch. The shard-dispatch retry above uses the list in the same way: within its attempts it re-sends only the keys the refused attempt listed, so leaves that already landed are not rewritten. Retrying the whole batch remains correct.

The list is a superset on every path:

- **At the shard.** A leaf that returned success applied its whole slice, and every key of a refused leaf is listed. So a key is left out only when its leaf returned success.
- **Across shards.** The list is taken when the first refusal surfaces, without waiting for any other branch. A shard that returned success is left out. A refused shard contributes the keys it listed, or its whole bucket if it listed none. A shard still in flight contributes its whole bucket, and so does every shard when the fan-out or envelope budget runs out.
- **Events.** The `Set` events of the keys left out are published before the refusal reaches the caller, since a caller retrying only the listed keys never re-sends them. They persisted, so a subscriber still only sees a `Set` for a key that persisted. A caller that retries the whole batch writes those keys again and publishes a second `Set` for each of them (see [Events](events.md)).
- **Branches still in flight.** As before, a branch still in flight when the refusal surfaced is not cancelled, so its writes can land after the caller's retry and win over it. If the order of two writes to a key matters, re-read the key after the retry rather than assuming the retry's value stands.

`UnappliedKeys` is `null`, meaning unknown and retry the whole batch, when the outcome cannot be attributed key by key:

- any branch faulted with anything other than a saturation refusal, or was cancelled;
- a shard had an adaptive split in progress, slots moved away, or an online-resize mirror, because a key that landed still owes its forward there;
- the batch was an atomic-write saga's prepared dispatch;
- a host in the path predates the property;
- the list would exceed `LatticeSaturatedException.MaxUnappliedKeys` (16,384) keys or `MaxUnappliedKeyChars` (1,048,576) characters.

A list is never truncated, because a truncated list would not be a superset. Keys never appear in the exception's message or string form, which give only the count. The gRPC, MCP and API facades do not yet map the list.

```csharp verify
static async Task SetAllAsync(ILattice tree, List<KeyValuePair<string, byte[]>> batch)
{
    var pending = batch;
    while (true)
    {
        try
        {
            await tree.SetManyAsync(pending);
            return;
        }
        catch (LatticeSaturatedException refused)
        {
            if (refused.UnappliedKeys is { } unapplied)
            {
                var retry = new HashSet<string>(unapplied, StringComparer.Ordinal);
                pending = pending.FindAll(entry => retry.Contains(entry.Key));
            }

            await Task.Delay(TimeSpan.FromSeconds(2));
        }
    }
}
```

```csharp verify
var entries = new List<KeyValuePair<string, byte[]>>
{
    new("k1", new byte[] { 0x01 }),
    new("k2", new byte[] { 0x02 }),
};

try
{
    await lattice.SetManyAsync(entries);
}
catch (LatticeSaturatedException ex)
{
    // The tree's storage layer is back-pressured. Back off (typical
    // 1-10s), then retry; re-sending a batch of sets is idempotent.
    // A WalStorageFault refusal's writes may have landed already.
    // The TreeId property attributes the back-pressure to the tree.
    Console.WriteLine($"tree {ex.TreeId} is saturated; backing off");
    await Task.Delay(TimeSpan.FromSeconds(2));
    // retry...
}
```

The writer-side admission refusal is also recorded on the `orleans.lattice.wal.writer.append.admission_saturation_refusals` counter (tagged `tree`, `partition`) so operators can dashboard the back-pressure rate separately from the dispatch-timeout counter (`orleans.lattice.wal.writer.append.admission_timeouts`) and the drain-release counter (`orleans.lattice.wal.writer.append.drain.releases`). Every refusal from any of the ten seams is also counted on `orleans.lattice.saturation.refusals`, tagged `tree`, `source` (the snake_case `SaturationSource`, for example `wal_admission` or `set_many_fan_out`) and `tenant`, together with a background starvation drive's refused replay permit, which the library absorbs rather than throws - so a refusal rate can be attributed to the seam that raised it. A `replay_permit_admission` refusal also carries an `arm` tag naming the predicate that refused (`wait_exceeded`, `no_progress`, `holders_slow`, or `gc_share`), and the `tree` value is the id held at the refusing seam, so on an aliased tree a `wal_admission` or `replay_permit_admission` refusal is counted under the physical copy's id. Each refusing seam records its own refusal, so the count is not one per caller-visible exception: a refusal raised by a write inside an atomic-write saga (a `wal_admission` refusal, for example) is counted under its own source and again under `atomic_write_saga`, and a saga refusal because its own quiesce budget elapsed is counted twice under `atomic_write_saga`. See [Metrics](metrics.md).

## Admission back-pressure - `LatticeQuotaExceededException`

Public typed exception thrown when a locally-authored write call is refused because the target tree has reached a configured per-tree admission-control cap - either [`LatticeOptions.MaxLiveKeys`](configuration.md#maxlivekeys) (the `Dimension` property is `keys`) or [`LatticeOptions.MaxEstimatedBytes`](configuration.md#maxestimatedbytes) (the `Dimension` is `bytes`). The per-tree caps are checked only by `SetAsync` (both overloads), `SetIfVersionAsync`, `GetOrSetAsync`, `SetManyAsync`, `SetManyWherePredicateAsync`, the single-tree atomic batches `SetManyAtomicAsync` and `SetManyAtomicWhereAsync` (every overload, except a delete-only `SetManyAtomicAsync` batch), `ApplyCrdtDeltaAsync` (both overloads, which the typed CRDT accessors call), `ApplyCrdtDeltaManyAsync` and the cross-tree `SetManyAtomicAsync` extension (for every participating tree whose slice carries an upsert), once per call and before an atomic batch's saga starts, so a batch is admitted or refused as a whole; the bulk-load calls (`BulkLoadAsync`, `BulkAppendChunkAsync`) and `MergeAsync` do not check them. Admission control is strictly **opt-in**: both caps default to `null` (unbounded), so a tree that has not configured a cap never sees this exception. Distinct from [`LatticeSaturatedException`](#saturation-back-pressure---latticesaturatedexception): saturation is a transient storage-drain regime, whereas a quota breach persists until the tree's live footprint drops back under its cap.

The typed slot carries `TreeId`, `Dimension`, `Current` (the observed value), `Limit` (the configured cap), and `TenantId` (the breached tenant when the tenancy add-on refused the call, the empty string for a per-tree cap) for caller-side attribution without parsing the message. It derives from `InvalidOperationException` for backwards compatibility, but that inheritance is a hazard rather than a convenience: a broad `catch (InvalidOperationException)` absorbs the refusal and retries, which cannot succeed until the tree falls back under its cap. The type implements [`ILatticeDomainFault`](#domain-faults---ilatticedomainfault), so a broad handler declines it with `catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)`; catching it by name remains correct. The core per-tree caps report `keys` or `bytes`. With the optional [`Orleans.Lattice.Tenancy`](../lattice.tenancy/README.md) add-on registered the same exception also surfaces for a per-tenant aggregate breach, adding the `memory`, `trees`, and `ops-per-second` dimensions, from every call that passes the tenant write admission - the calls above (a delete-only atomic batch included) plus the bulk-load calls and the key deletes (`DeleteAsync`, `DeleteRangeAsync`, `DeleteRangeWherePredicateAsync`); the cross-tree `SetManyAtomicAsync` extension does not pass it. `ops-per-second` alone surfaces from the read surface too: every read the access gate allows - point, range, and backup reads, and each snapshot-cursor page - is charged against the tenant's request-rate budget, while the footprint dimensions are never evaluated on a read, so an over-quota tenant can still read its data back; its key deletes, though, pass the same write admission and are refused while a footprint dimension is breached. `ops-per-second` is a **transient** back-off signal (the tenant's rate budget refills continuously, so retry after a short backoff) rather than a condition that persists until a footprint drops.

Caller contract: treat as back-pressure. For a per-tree cap, either reduce the tree's live footprint (delete keys, let TTLs expire and compaction reap tombstones) or, if the ceiling is genuinely too low, raise the cap. The cap is evaluated against a cached, eventually-consistent per-tree aggregate, so it is **best-effort / approximate**: every call admitted before a refreshed sample lands - including the whole of a batch admitted on one check - can carry the tree past the cap, and each new activation of the tree's grain **fails open** until its own first sample lands. Replication and atomic-write-saga apply paths bypass admission control, so an incoming replicated write is never refused. Every per-tree cap rejection also increments the `orleans.lattice.admission.rejected` counter (tagged `tree`, `dimension`); a tenancy breach does not. See [Metrics - admission control](metrics.md#per-tree-admission-control) for the advisory-first-then-enforce adoption workflow.

Over a remote transport the refusal is mapped to the canonical `ResourceExhausted` gRPC status - the same code the sibling saturation refusal uses - by the [data gRPC binding](../lattice.api.data.grpc/README.md#quota-refusals) and the [schema gRPC binding](../lattice.api.schema.grpc/architecture.md#quota-refusals), each attaching the breached `Dimension` (and, where the dimension carries one, `Current` and `Limit`) as response trailers so a remote client can branch on the outcome exactly as an in-process caller branches on the typed slot. No trailer carries a tenant id, but the status message is the exception's own text, which names the tenant for a per-tenant refusal, and a tenant-scoped tree's id carries it as its `t/{tenant}` segment.

```csharp verify
byte[] value = [1, 2, 3];
try
{
    await tree.SetAsync("k", value, cancellationToken);
}
catch (LatticeQuotaExceededException ex)
{
    // The tree reached its configured admission cap on the named
    // dimension. The write did not commit. Shed load or raise the cap.
    Console.WriteLine(
        $"tree {ex.TreeId} over {ex.Dimension} quota: {ex.Current} >= {ex.Limit}");
}
```

## Leaf-projection digest

`LeafProjectionDigest { byte[] Hash; long EntryCount; long CheckpointOffset; int Version; }` (alias `ol.lpd`). `LeafProjectionDigest.CurrentVersion` (`1`, which excludes the observer-relative origin cluster id that version `0` folded; issue #5539) is the contribution-function shape a current silo stamps; digests with different `Version` values must not be byte-compared.

```csharp verify
LeafProjectionDigest digest = await tree.GetLeafProjectionDigestAsync(
    shardIndex: 0,
    cancellationToken);
```

Throws `ArgumentOutOfRangeException` when `shardIndex` is not a
physical shard of the per-tree map, `InvalidOperationException` for
activations on reserved system-tree prefixes or when
`LatticeOptions.MaintainProjectionDigest = false` (the per-tree
opt-out makes the digest API unavailable),
`LatticeAuthorizationDeniedException` when the caller is not authorized
to read the whole shard (a key-filtered grant is refused rather than
narrowed, because a digest cannot be narrowed per key), and
`OperationCanceledException` if the token was already cancelled. See
[Projection Rebuild](projection-rebuild.md) for the determinism
contract, the cost model, and the related `ProjectionRebuildPolicy`
setting (every value currently fails closed on genuine loss).

`GetLeafProjectionDigestForRangeAsync(int shardIndex, string? startKeyInclusive, string? endKeyExclusive, CancellationToken cancellationToken = default)`
folds the same digest over only the half-open key range of one physical
shard; a `null` bound is unbounded on that side, so `(null, null)` is
byte-identical to the whole-shard digest. It is the primitive behind the
cross-cluster anti-entropy Merkle-walk localisation, which narrows a
divergent shard to a leaf or key range. It throws the same exceptions as
`GetLeafProjectionDigestAsync`.

## Operator tooling: projection rebuild and materialiser lag

Two `ILattice` methods expose operator-driven projection recovery
and steady-state materialiser-lag observation. Both surfaces are
narrow: they do not freeze the tree, take no consistency lock, and
are safe to call against a live shard under load.

| Method | Description |
|--------|-------------|
| `RebuildLeafProjectionAsync(int shardIndex, CancellationToken)` | Clears the projection state of every leaf in the specified physical shard - the per-activation in-memory entry cache (per-key data is not persisted on the leaf row; on activation it is rehydrated from the leaf's snapshot where one exists, then from the WAL after it), the persisted projection-digest fold, the persisted projection checkpoint (reset to "nothing scanned"), and the in-memory pending-saga and recently-terminal dedup buffers - then deactivates each leaf so its next activation re-materialises the projection through the standard activation-time path (which, under every `ProjectionRebuildPolicy` value, first rehydrates from the leaf's captured snapshot where one exists and then replays the WAL after it). Topology-bearing state (tree id, shard index, key-range bounds, sibling pointers, parent pointer, split state) is preserved. A leaf snapshot that is present but proven unreadable is cleared first, accepting the loss, so a leaf whose replay fails closed on it comes back; a snapshot load that throws fails the rebuild with `InvalidOperationException` instead (see [An unreadable leaf snapshot](projection-rebuild.md#an-unreadable-leaf-snapshot)). Requires whole-tree `Admin` authorization (`LatticeAuthorizationDeniedException` otherwise). Throws `ArgumentOutOfRangeException` when `shardIndex` is not a physical shard of the per-tree map, `LatticeReservedTreeNamespaceException` (an `InvalidOperationException`) for a reserved `_lattice_` system tree, and `OperationCanceledException` if the token is cancelled. |
| `GetMaterialiserLagAsync(CancellationToken)` | Returns the largest per-shard lag, in WAL entries: for each physical shard, how far its WAL partition heads run ahead of the lowest leaf-projection checkpoint across that shard's leaves, summed over its partitions (each partition's gap clamped at zero). The figure is an estimate: each WAL head is the next offset to be assigned while each checkpoint is the last offset a leaf applied, and every partition's head is measured against the leaf's partition-0 checkpoint, so a caught-up shard with a non-empty WAL still reports a small positive value rather than `0`; a steady value means caught up, and a steadily growing value indicates the materialiser is falling behind WAL ingestion. Requires whole-tree `Read` authorization (`LatticeAuthorizationDeniedException` otherwise). Throws `InvalidOperationException` for system-tree activations and `OperationCanceledException` if the token is cancelled. |

```csharp verify
// Operator-driven recovery: rebuild one shard's projection from
// the WAL after detecting drift via the digest surface.
await tree.RebuildLeafProjectionAsync(shardIndex: 0, cancellationToken);

// Steady-state lag observation: poll periodically and alert
// when lag crosses an SLO threshold.
long lag = await tree.GetMaterialiserLagAsync(cancellationToken);
// Emit (treeId, lag) to telemetry.
```

See [Projection Rebuild](projection-rebuild.md#operator-tooling-rebuild-and-lag)
for the rebuild semantics, the topology-preservation guarantees, and
the recommended monitoring shape for lag.

## Operator tooling: orphaned-leaf repair

`VerifiedKeyCount` always means the verified **prefix length** before the first
missing key or routing contradiction. The default audit and repair do not test
later keys. Do not subtract this prefix from `KeyCount` to estimate damage.
The opt-in `SurveyOrphanedLeavesAsync` preserves that field and the first failure
in `UnverifiedKey`, and adds `SurveyVerifiedKeyCount`, `SurveyMissingKeyCount`
and `SurveyRoutingContradictionKeyCount` on each finding. Together they account
for every enumerated key; null means the leaf was not surveyed (for example,
blocking state or the key limit), not zero. A missing routed copy is not proof
of data loss. This is a live observation, not a consistent tree snapshot.

Reports include `DryRun`, `Survey`, `LeavesWalked`, `OrphanedLeafCount`, `RepairableCount`,
`RepairedCount` and `RefusedCount`, with positions (shard, leaf id, `LowKeyInclusive` /
`HighKeyExclusive` bounds, key counts) and `OrphanedLeafDisposition` values in `Findings`. The nullable
report `SurveyMissingKeyCount` totals this batch only, and is unknown if any
reached region or orphan could not be surveyed. Collect every batch using the
same survey verb and inspect `Gaps`; `IsComplete` alone does not make a complete
census. Findings marked `Repairable` identify the repair's candidate scope;
repair independently rechecks safety and still refuses every unverified leaf.

The public `ILattice` and `ILatticeTreeAdmin` survey methods have default
implementations for compatibility with older external implementations. Their
default throws `NotSupportedException`: unsupported survey must not be mistaken
for a zero-damage census. Lattice's grain and tree-admin facade implement the
survey; older remote servers may not support it.

An **orphaned leaf** is a leaf that is present in a shard's doubly
linked sibling chain but is not reachable by descent from the shard
root - no routing entry points at it. Such a leaf can only arise from
an interrupted split that spliced a new sibling into the chain before
publishing its routing entry. The immediate cause of that window is
fixed, but a tree that already acquired an orphan before the fix has
no self-healing path: empty-leaf reclaim rejects a candidate on
`LiveRowCount != 0` before it ever evaluates descent reachability, and
an orphan is rarely empty - activation-time WAL replay admits records
by `(ShardIndex, LowKeyInclusive, HighKeyExclusive)` and never by leaf
identity, so an orphan sharing bounds with a live leaf materialises a
shadow copy of that range. The orphan's projection checkpoint then
pins the WAL trim floor indefinitely, and because compaction is
downstream of trim, the WAL grows without bound.

Three `ILattice` methods provide the operator path.

| Method | Description |
|--------|-------------|
| `InspectOrphanedLeavesAsync(string?, CancellationToken)` | Dry run. Walks the sibling chain of every physical shard, reports each leaf that is not reachable by descent, and evaluates the same safety verification the repair uses - so a leaf reported `Repairable` here is one `RepairOrphanedLeavesAsync` would unsplice. Mutates nothing. Requires `LatticeOperation.Read`. |
| `SurveyOrphanedLeavesAsync(string?, CancellationToken)` | Opt-in read-only census of all key outcomes per orphan, bounded at 100,000 keys per leaf. Costs O(KeyCount) descents/owner reads rather than O(first miss). Requires `LatticeOperation.Read`. |
| `RepairOrphanedLeavesAsync(string?, CancellationToken)` | Performs the repair. For each descent-unreachable leaf it verifies that every key the leaf holds is also held by the descent-reachable leaf that owns the key, and that a descent-reachable leaf covers its range; only then does it unsplice the leaf (relinking its neighbours) and retire its projection state, releasing the pin. Requires `LatticeOperation.Admin`. |

The leading `string?` on all three is the **resume token** from the previous
call's report. Pass `null` (the default) to start a new pass; pass
`report.ResumeFrom` back unaltered to continue one. See
[Driving a pass to completion](#driving-a-pass-to-completion) below -
it is not optional detail, because one call is one bounded batch and a
caller that ignores the token only ever sees the first one.

The verification in step two **fails closed**. If the orphan holds any
key that the routed live leaf does not hold, the leaf is left exactly
as it was and reported `RefusedUnverifiedKeys` with the offending key (a leaf the repair does unsplice is reported `Repaired`, and one the dry run would unsplice `Repairable`);
unsplicing it would lose data. Only the own rows of a leaf count as
proof: its range has to cover the key and it must not be dividing. A
leaf passes a read above its range on to the leaf behind it, and behind
the predecessor of an orphan that is the orphan itself. Key *values* are deliberately not
compared, because an orphan and a live leaf replay the same WAL
records on independent horizons and a benign version difference must
not produce a spurious refusal. Other refusal dispositions -
`RefusedKeyCountExceeded`, `RefusedBlockingState`, `RefusedChainRace`,
`RefusedRoutingContradiction` - are likewise no-ops on the tree.

**A leaf that is still in use is refused, also when it is empty.** After
a division, the link from the parent to the new leaf can be owed for a
while. Until it is made, no descent reaches the new leaf, but its
predecessor passes the reads and writes of its range on to it. Such a
leaf is reported `RefusedUnverifiedKeys` if it holds rows and
`RefusedBlockingState` if it is empty, and a warning in the silo log
names the leaf, its range and its predecessor. A leaf whose predecessor
has a division that has not ended is reported `RefusedBlockingState`
too. In all of these cases, write a key of that range again (for an
empty range, delete a key that does not exist), which finishes the
division or makes the link, and repeat the audit. If the leaf is still
reported, leave it in place.

The unsplice deliberately does **not** widen the surviving predecessor
to absorb the orphan's key range, which is where it diverges from
empty-leaf reclaim. A reclaimed leaf is routed, so its range must be
re-homed. An orphan is only unspliced once a routed leaf is shown to
cover its range, so widening a neighbour over the orphan's bounds would
create an overlap - and therefore a second materialisation of that
range.

### Driving a pass to completion

One call to either verb is **one bounded batch**. It returns when its
work budget is spent, leaving `ResumeFrom` non-null and `IsComplete`
false; pass that token back unaltered to continue from exactly where it
stopped. The bound is deliberate: an earlier revision drove the whole
fan-out inside a single call, and on an ordinary tree that had
accumulated 236 orphans it ran past the Orleans client response deadline
and surfaced a `TimeoutException` to the caller - after the grain had
already completed every repair. The operation reported failure having
entirely succeeded.

### Read `VerdictComplete` too, and read it before `Findings`

`IsComplete` and `VerdictComplete` answer different questions.
`IsComplete` says how far the pass got; `VerdictComplete` says whether
it could judge what it reached.

A report carries `Gaps`: every region of the tree the pass could not
establish a verdict over. A shard that declined because it was mid-split
(`ShardSplitInProgress`) or because another orphaned-leaf pass already
held it (`ShardPassAlreadyRunning`), a sibling chain severed part-way
across the keyspace (`ChainTruncated` when the walk re-entered past the
break, `ChainTruncatedUnrecoverable` when it could not), a leaf whose
declared bounds make reachability undecidable (`LeafBoundsUndecidable`),
an entry leaf - the chain head, a resume position, or a re-entry past a
break - that is itself unreachable by descent (`EntryLeafUnreachable`),
a leaf whose descent could have taken a stale route, so it gave no
verdict (`RoutingInMotion`): an internal node on the path had divided
and its parent did not yet route to the new half, or the shard's root
changed during the descent - created or rolled back, promoted, switched
by a bulk graft, retired, purged, revived, or moved by a shard split or slot
migration,
and a shard-level budget exhausted with no position to resume from
(`WalkBudgetExhaustedWithoutResumePosition`) are all reported here, each
as an `OrphanedLeafAuditGap` carrying its `OrphanedLeafAuditGapReason`,
rather than silently folded into an empty findings list.

This matters because the enumeration walks each shard's sibling chain
from its head, and the chain is the same structure an orphan damages.
Before issue 3301 a pointer severed mid-keyspace ended the walk, the
drive read the resulting null resume position as completion, and the
shard was reported examined and clean - while range scans, which enter
the chain by descending on their own lower bound, kept reaching the
segment past the break and reporting orphans in it. Both were telling
the truth about the same shard.

`VerdictComplete` is true only when `Gaps` is empty. **An empty
`Findings` list is a clean bill of health only when `IsComplete` and
`VerdictComplete` are both true.** When either is false the answer is
"this could not be established", not "there is nothing here", and it
does not rule an orphan out as the cause of an unbounded WAL.

```csharp verify
// Dry run first: see what would be repaired, and why anything is refused.
// One call is one bounded batch, so drive it until IsComplete.
var findings = new List<OrphanedLeafFinding>();
var gaps = new List<OrphanedLeafAuditGap>();
string? cursor = null;
int refused = 0;
do
{
    OrphanedLeafRepairReport batch =
        await tree.InspectOrphanedLeavesAsync(cursor, cancellationToken);
    findings.AddRange(batch.Findings);
    gaps.AddRange(batch.Gaps);
    refused += batch.RefusedCount;
    cursor = batch.ResumeFrom;
}
while (cursor is not null);

foreach (OrphanedLeafAuditGap gap in gaps)
{
    // Read this BEFORE the findings: a region that could not be judged
    // contributes no findings by construction.
    _ = (gap.ShardIndex, gap.Reason, gap.LeafId, gap.KeyHint);
}

foreach (OrphanedLeafFinding finding in findings)
{
    if (finding.IsRefusal)
    {
        // Investigate before escalating - a refusal means repair is unsafe.
        _ = (finding.ShardIndex, finding.LeafId, finding.Disposition, finding.UnverifiedKey);
    }
}

if (gaps.Count == 0 && findings.Count == 0)
{
    // The only reading that actually rules the defect out: the pass was
    // driven to completion AND it could judge everything it reached.
}

if (findings.Count > 0 && refused == 0)
{
    cursor = null;
    do
    {
        OrphanedLeafRepairReport batch =
            await tree.RepairOrphanedLeavesAsync(cursor, cancellationToken);
        _ = (batch.LeavesWalked, batch.RepairedCount);
        cursor = batch.ResumeFrom;
    }
    while (cursor is not null);

    // Then RE-AUDIT. The repair's own return is not the source of truth.
}
```

Both calls are safe to run against a live tree under load, and both are
idempotent: re-running cannot double-repair, because a leaf already
unspliced is gone from the chain and a refused one is refused again on
the same evidence. A pass restarted from `null` re-establishes the truth
from scratch rather than compounding anything.

These consequences are worth stating plainly, because each is a way to
misread or misuse a correct report.

- **An empty `Findings` on a partial batch is not a clean tree.** It
  says only that the part of the tree *this* batch reached was clean.
  The clean bill of health requires `IsComplete`.
- **An empty `Findings` with a non-empty `Gaps` is not a clean tree
  either.** A region the pass could not judge contributes zero findings
  by construction, so the clean bill of health requires
  `VerdictComplete` as well.
- **If you see a timeout or any transport error, the return value is
  not authoritative, and its absence is not evidence that nothing
  happened.** The reply may have been lost after the work landed.
  Do not guess and do not simply retry: run the audit - which mutates
  nothing - and let it establish the true state. The safe loop is
  **audit, repair to completion, then RE-AUDIT**.
- **A retry is not free even though it is safe.** A second repair pass
  started while the first is still running mutates the same leaf chains
  under compare-and-swap. It cannot corrupt the tree, but it wastes the
  budget re-verifying work the other pass is doing. Drive one pass to
  completion rather than starting a second.

The work budget is wall-clock, not a leaf count - a call stops starting
new shard batches once `LatticeOptions.BackgroundDrainMaxDuration` (10 s
by default) has elapsed, checked between batches, while each shard batch
runs under the same wall-clock net plus its own 4,096-leaf cap - because
the cost of this pass is dominated by per-key verification rather than
by leaves traversed: in the incident above the tree that blew the deadline had
walked *fewer* leaves (2121) than the tree that returned comfortably
(2443), but held roughly 83 keys per orphaned leaf, each verified by an
individual descent. Any leaf cap that admitted the second tree would
have admitted the first.

One residual bound is worth knowing: a single leaf's key verification is
atomic and cannot be split, since a partial verification proves nothing
about safety. A pathological leaf approaching the 100,000-key
verification ceiling can therefore still overrun on its own. The
guarantee is bounded work *per call*, not an absolute wall-clock cap.

## Metrics

Orleans.Lattice publishes `System.Diagnostics.Metrics` instruments on
the static meter `orleans.lattice`, exposed via
`Orleans.Lattice.LatticeMetrics` (meter name `LatticeMetrics.MeterName`).
The catalog groups instruments by the subsystem that records them - the
shard and leaf data paths, snapshot cursors, the WAL append pipeline and
garbage collector, admission control, the read cache, sagas and lifecycle
coordinators, events, materialised views, and more. Subscribe with `.AddMeter("orleans.lattice")` on your
OpenTelemetry `MeterProviderBuilder`. See [Metrics](metrics.md) for
the full catalog and tag conventions.

## `SnapshotMode`

Controls source-tree availability during a snapshot operation.

| Value | Description |
|-------|-------------|
| `Offline` | Every source shard the copy reads is locked before any is copied and stays locked until it has been copied; reads and writes to it throw `InvalidOperationException` meanwhile. The destination is a point-in-time image of the shards copied. |
| `Online` | Source tree remains available throughout. Writes it accepts while the copy runs are shadow-forwarded to the destination, so the destination is a mirror maintained during the copy rather than a point-in-time image; typed CRDT delta applies, bulk loads and bulk appends are mirrored as the rows they stored, and a CRDT row is joined with the destination's own. |

Both modes copy every physical shard the source's shard map routes to, a shard an adaptive split added included; see [`SnapshotAsync`](#snapshots).

## `LatticeExtensions`

The resilient scans (`ScanKeysAsync`, `ScanEntriesAsync`) and the resilient
`DeleteRangeAsync` drain are documented under [Enumeration](#enumeration), the
`Open*CursorScopeAsync` family under
[Scoped cursor extensions](#scoped-cursor-extensions), and the
`DefaultScanReconnectAttempts` / `DefaultScanReconnectCeiling` /
`DefaultScanStallResumeAttempts` /
`DefaultScanStallResumeCeiling` budget constants with the scans that use them.
The remaining members are:

| Method | Description |
|--------|-------------|
| `BulkLoadAsync(this ILattice, IAsyncEnumerable<KeyValuePair<string, byte[]>> sortedEntries, IGrainFactory grainFactory, int chunkSize = 10_000, CancellationToken cancellationToken = default)` | Streaming bulk load for large datasets. Input **must** be pre-sorted ascending by key. See [Bulk Loading](bulk-loading.md). |
| `SubscribeToEventsAsync(this ILattice, IClusterClient, Func<LatticeTreeEvent, Task>, string providerName = "Default", CancellationToken cancellationToken = default)` | Subscribes to the per-tree `LatticeTreeEvent` stream on the cluster client. Returns a `StreamSubscriptionHandle<LatticeTreeEvent>`; call `UnsubscribeAsync()` to stop. Throws `InvalidOperationException` when `providerName` is not registered on the client. See [Events](events.md). |

## `TypedLatticeExtensions`

Extension methods that serialize and deserialize via an
`ILatticeSerializer<T>`, eliminating per-caller `byte[]`
boilerplate. Each method has two overloads: one accepting an
explicit serializer and one that defaults to
`JsonLatticeSerializer<T>` (System.Text.Json with UTF-8 encoding).

```csharp verify
// Default (System.Text.Json):
await tree.SetAsync("user:1", new User("Alice", 30));
var user = await tree.GetAsync<User>("user:1");

// Custom serializer:
var serializer = new JsonLatticeSerializer<User>(new JsonSerializerOptions { WriteIndented = false });
await tree.SetAsync("user:1", new User("Alice", 30), serializer);

// Compare-and-swap (CAS):
var versioned = await tree.GetWithVersionAsync<User>("user:1");
var updated = versioned.Value! with { Age = 31 };
bool success = await tree.SetIfVersionAsync("user:1", updated, versioned.Version);
```

The serializer-less overload of every method uses
`JsonLatticeSerializer<T>.Default`. The members are `GetAsync<T>`,
`GetWithVersionAsync<T>`, `GetOrSetAsync<T>`, `SetAsync<T>` (plus a
`TimeSpan ttl` overload), `SetIfVersionAsync<T>`, `GetManyAsync<T>`,
`SetManyAsync<T>`, `SetManyAtomicAsync<T>` (plus an `operationId` overload),
`BulkLoadAsync<T>`, and the resilient `ScanEntriesAsync<T>`; the predicate
overloads are listed under [Predicate operations](#predicate-operations), and
the raw typed streams under [Public but not usable](#public-but-not-usable).

## Predicate operations

Typed overloads that take an `Expression<Func<T, bool>>` and evaluate it
**server-side** against a JSON document view of each value, so only matching
keys (or values) cross the wire. Each method has an explicit-serializer overload
and a `JsonLatticeSerializer<T>`-default overload (shown collapsed below). The
serializer must implement `ILatticePredicateSerializer` or the call throws
`NotSupportedException` before any RPC.

This table lists signatures only. For semantics, supported expressions, the
error surface, and runnable samples see
[Predicate Operations](predicated-operations.md).

| Method | Signature |
|--------|-----------|
| `GetManyAsync` | `Task<Dictionary<string, T>> GetManyAsync<T>(this ILattice, List<string> keys, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer, CancellationToken = default)` |
| `SetManyAsync` | `Task<IReadOnlyList<string>> SetManyAsync<T>(this ILattice, List<KeyValuePair<string, T>> entries, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer, CancellationToken = default)` |
| `SetManyAtomicAsync` | `Task<AtomicWriteOutcome> SetManyAtomicAsync<T>(this ILattice, List<KeyValuePair<string, T>> entries, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer, CancellationToken = default)` |
| `SetManyAtomicAsync` (idempotent) | `Task<AtomicWriteOutcome> SetManyAtomicAsync<T>(this ILattice, List<KeyValuePair<string, T>> entries, Expression<Func<T, bool>> predicate, string operationId, ILatticeSerializer<T> serializer, CancellationToken = default)` |
| `ScanKeysAsync` | `IAsyncEnumerable<string> ScanKeysAsync<T>(this ILattice, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, int? maxAttempts = null, CancellationToken = default)` |
| `ScanEntriesAsync` | `IAsyncEnumerable<KeyValuePair<string, T>> ScanEntriesAsync<T>(this ILattice, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, int? maxAttempts = null, CancellationToken = default)` |
| `ScanValuesAsync` | `IAsyncEnumerable<T> ScanValuesAsync<T>(this ILattice, ILatticeSerializer<T> serializer, Expression<Func<T, bool>>? predicate = null, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, int? maxAttempts = null, CancellationToken = default)` |
| `OpenKeyCursorAsync` | `Task<string> OpenKeyCursorAsync<T>(this ILattice, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false, CancellationToken = default)` |
| `OpenEntryCursorAsync` | `Task<string> OpenEntryCursorAsync<T>(this ILattice, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false, CancellationToken = default)` |
| `OpenSnapshotKeyCursorAsync` | `Task<string> OpenSnapshotKeyCursorAsync<T>(this ILattice, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer, string? startInclusive = null, string? endExclusive = null, bool reverse = false, CancellationToken = default)` |
| `OpenSnapshotEntryCursorAsync` | `Task<string> OpenSnapshotEntryCursorAsync<T>(this ILattice, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer, string? startInclusive = null, string? endExclusive = null, bool reverse = false, CancellationToken = default)` |
| `DeleteRangeAsync` | `Task<int> DeleteRangeAsync<T>(this ILattice, Expression<Func<T, bool>> predicate, string startInclusive, string endExclusive, ILatticeSerializer<T> serializer, CancellationToken = default)` |
| `OpenDeleteRangeCursorAsync` | `Task<string> OpenDeleteRangeCursorAsync<T>(this ILattice, Expression<Func<T, bool>> predicate, string startInclusive, string endExclusive, ILatticeSerializer<T> serializer, CancellationToken = default)` |

Supporting public types: `LatticePredicateTranslator`,
`LatticePredicateNode`, `LatticePredicateNodeKind`, `LatticeValueKind` (the kinds a
[structural `TypeOf` test](predicated-operations.md#structural-predicate-kinds)
checks for), `LatticeConstant`,
`LatticeConstantKind`, `LatticeComparisonOperator`, `LatticeBooleanOperator`,
`LatticeStringMethod`, `LatticePredicateContext`,
`ILatticePredicateSerializer`, the `AtomicWriteOutcome` enum
(`Committed`, `PreconditionFailed`), and `LatticePredicateEvaluation`,
whose `Matches(byte[]? value, in LatticePredicateNode predicate)` evaluates
the predicate IR against a value's UTF-8 JSON document with the same
semantics as server-side push-down (ordinal, case-insensitive property
matching; a `null`, empty, or non-JSON payload evaluates `false`), so an
enforcement add-on need not reimplement it.

## Cross-tree atomic writes

`IGrainFactory` / cluster-client extension methods
(`LatticeCrossTreeAtomicWriteExtensions`) that commit a batch spanning two or
more distinct `ILattice` trees all-or-nothing, with the same atomic-visibility
guarantee `SetManyAtomicAsync` gives within a single tree. A stable
`operationId` is **required** (no auto-generated overload) because a cross-tree
saga touches multiple registries and a stable idempotency key is mandatory for
safe retry; it must not be null, empty, or whitespace and must not contain `'/'`.

| Method | Signature |
|--------|-----------|
| `SetManyAtomicAsync` | `Task<CrossTreeAtomicWriteOutcome> SetManyAtomicAsync(this IGrainFactory factory, IReadOnlyList<LatticeTreeBatch> batches, string operationId, CancellationToken = default)` |
| `BeginAtomicWrite` | `LatticeAtomicWriteBuilder BeginAtomicWrite(this IGrainFactory factory, string operationId)` |

The fluent builder `LatticeAtomicWriteBuilder` accumulates per-tree slices and
commits them as one cross-tree saga:

| Method | Signature |
|--------|-----------|
| `ForTree` | `LatticeAtomicWriteBuilder ForTree(string treeId)` |
| `Set` | `LatticeAtomicWriteBuilder Set(string key, byte[] value)` |
| `Set<T>` | `LatticeAtomicWriteBuilder Set<T>(string key, T value, ILatticeSerializer<T> serializer)` |
| `Set<T>` (default serializer) | `LatticeAtomicWriteBuilder Set<T>(string key, T value)` |
| `Set` (staged CRDT) | `LatticeAtomicWriteBuilder Set(LatticeStagedCrdtWrite staged)` |
| `SetMany` (staged CRDT batch) | `LatticeAtomicWriteBuilder SetMany(IEnumerable<LatticeStagedCrdtWrite> staged)` |
| `SetWhere<T>` | `LatticeAtomicWriteBuilder SetWhere<T>(string key, T value, Expression<Func<T, bool>> predicate, ILatticeSerializer<T> serializer)` |
| `SetWhere<T>` (default serializer) | `LatticeAtomicWriteBuilder SetWhere<T>(string key, T value, Expression<Func<T, bool>> predicate)` |
| `Delete` | `LatticeAtomicWriteBuilder Delete(string key)` |
| `CommitAsync` | `Task<CrossTreeAtomicWriteOutcome> CommitAsync(CancellationToken = default)` |

`CommitAsync` (and `SetManyAtomicAsync`) returns
`CrossTreeAtomicWriteOutcome.Committed` when every tree's optional guard passed
and all writes committed, or `CrossTreeAtomicWriteOutcome.PreconditionFailed`
when a guard failed and nothing committed on any tree. Before anything is staged it throws `ArgumentException` when an entry exceeds its tree's `LatticeOptions.MaxKeyLength` or `MaxValueSizeBytes`, and `LatticeQuotaExceededException` when a tree whose slice carries an upsert has reached an enforcing `MaxLiveKeys` or `MaxEstimatedBytes` cap. It throws
`InvalidOperationException` if a write fails (after the saga compensates), or
`LatticeIdempotencyKeyMismatchException` (a subclass of `InvalidOperationException`) if
the same `operationId` is re-submitted with a different tree-set or key-set. A saga state write that loses an optimistic-concurrency (ETag) check makes the affected saga reload its durable state on a fresh activation; the call re-attaches by `operationId` up to three attempts (after 1 s and 2 s) and, if the conflict persists, throws `LatticeStateWriteFailedException` with `Conflict` set - re-submitting the same batch under the same `operationId` resumes the saga, and its durable decision is never lost or applied twice. When a slice targets a tree declared for cross-cluster replication, that slice must use the tree's declared shape - a plain `Set` for an `LwwRegister` tree, or a staged CRDT `Set(LatticeStagedCrdtWrite)` of the declared mode for a CRDT-mode tree - or `CommitAsync` throws `LatticeReplicationModeMismatchException` before anything is staged. `Delete` is allowed in both (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)).
Supporting public types: `LatticeTreeBatch` (per-tree slice: `TreeId`,
`Entries`, optional `Predicate`, optional `EntryDeltas`, optional
`EntryDeletes`), the `CrossTreeAtomicWriteOutcome` enum
(`Committed`, `PreconditionFailed`), and `LatticeStagedCrdtWrite` (the
client-side staging token a CRDT accessor's `Stage*` method returns; see
[CRDT value-surface accessors](#crdt-value-surface-accessors)). See
[Atomic Writes - Cross-tree atomic writes](atomic-writes.md#cross-tree-multi-tree-atomic-writes).

The `Delete(key)` builder method stages a retraction (tombstone) delete that
rides the all-or-nothing cross-tree batch alongside any sibling upserts, so a
re-key projection (a row moving from one view key to another) flips the upsert
at the new key and the delete at the old key as a single atomic visibility
change. On `LatticeTreeBatch` the optional `EntryDeletes` list (when non-null)
is aligned 1:1 with `Entries`: a `true` slot marks that entry a tombstone
delete; the whole list is `null` for an upsert-only slice.

The `Set(LatticeStagedCrdtWrite)` overload couples a typed CRDT mutation
(prepared by a CRDT accessor's `Stage*` method) into the cross-tree saga
so it commits all-or-nothing alongside sibling LWW writes. The
`ForTree(...)` it is added under must be the same tree the accessor was
obtained from. On the saga's terminal commit every cluster folds the staged
typed delta into what the key holds then, so concurrent writes of the same
key, in one cluster or in several, converge by the per-replica typed-delta
union (a `+5` and a `+3` reach `8`), identical to the live accessor path. See
[Atomic Writes - Coupling a CRDT mutation into an atomic write](atomic-writes.md#coupling-a-crdt-mutation-into-an-atomic-write).

## CRDT value-surface accessors

The CRDT value-surface methods on `ILattice` return lightweight,
allocation-free accessors that read and write a single key through the
primitive's natural mutation API instead of forcing callers to hand-roll
byte arrays or CRDT deltas. The underlying state types are CRDTs whose `Merge` is
commutative, associative, and idempotent, so concurrent updates from
multiple replicas converge without coordination. Each accessor writes
through `ApplyCrdtDeltaAsync`, so writing through an accessor whose mode
differs from a tree's declared cross-cluster replication mode throws
`LatticeReplicationModeMismatchException` (see [Replication modes - Single shape per tree](../lattice.replication/replication-modes.md#single-shape-per-tree)).

The `CrdtLatticeExtensions.Sequence<T>(key)` extension on `ILattice` adds a Replicated Growable Array (RGA)
sequence accessor for collaborative ordered lists and text;
concurrent inserts under the same parent converge on a deterministic
order via the standard RGA descending `(Counter, ReplicaId)`
tie-break, and removes tombstone the targeted node so a later
re-insert against the same parent still resolves correctly.

The `CrdtLatticeExtensions.OrFlag(key)` extension on `ILattice` adds an observed-remove (enable-wins) flag
accessor - the single-element specialisation of the OR-Set. It
tracks a single presence bit (enabled / disabled) that converges
enable-wins under concurrent active-active enable and disable, and
is the minimal observed-remove primitive for composite-key
membership rows such as a tag/key secondary index.

The `CrdtLatticeExtensions.RwFlag(key)` extension on `ILattice` adds the remove-wins (disable-wins) inverse
of the OR-Flag. It tracks the same single presence bit but converges
the *opposite* way under conflict: a concurrent disable that an
enable never observed suppresses the flag, so ties and unobserved
withdrawals resolve to disabled. Reach for it when the safe outcome
of a race is the withdrawn state - a revocation, kill-switch, or
opt-out bit.

> See [`state-primitives.md`](state-primitives.md) for the
> convergence semantics, merge rules, and example use cases of the
> CRDT primitives - including when to prefer one primitive over
> another and the recursive `ICrdt<TSelf>` contract that lets `OrMap`
> nest other CRDTs as values.

```csharp verify
using Orleans.Lattice;

// Observed-remove set: concurrent adds and removes converge.
await tree.OrSet("tags:42").AddAsync("urgent"u8.ToArray(), replicaId: "siloA");
await tree.OrSet("tags:42").AddAsync("review"u8.ToArray(), replicaId: "siloA");
bool isUrgent = await tree.OrSet("tags:42").ContainsAsync("urgent"u8.ToArray());

// Positive-negative counter: concurrent increments across replicas sum.
await tree.PnCounter("hits:home").IncrementAsync("siloA");
await tree.PnCounter("hits:home").IncrementAsync("siloA", amount: 3);
long hits = await tree.PnCounter("hits:home").ValueAsync();

// Version vector: track per-replica causal history.
await tree.VersionVector("vv:order:1").TickAsync("siloA");
var vv = await tree.VersionVector("vv:order:1").GetAsync();

// Multi-value register: concurrent writes survive as conflict candidates.
await tree.MvRegister<string>("cart:42").SetAsync("siloA", "Alice's cart");
IReadOnlyList<string> candidates = await tree.MvRegister<string>("cart:42").ValuesAsync();

// Observed-remove map of CRDT-typed values: per-key values fold via
// the value CRDT's MergeFrom, so concurrent writes under the same
// map key converge into a single recursively-merged value.
var tagsByUser = tree.OrMap<string, OrSet>("tags-by-user");
var localTags = new OrSet();
localTags.Add("urgent"u8.ToArray(), replicaId: "siloA", counter: 1);
await tagsByUser.SetAsync("alice", "siloA", localTags);
OrSet? aliceTags = await tagsByUser.GetValueAsync("alice");

// Replicated Growable Array (RGA) sequence: collaborative
// ordered list / text. Concurrent inserts under the same
// parent converge on a deterministic order, removes tombstone
// nodes to keep causal stability for re-inserts.
var transcript = tree.Sequence<string>("chat:42");
await transcript.InsertAtAsync(0, "siloA", "Hello");
await transcript.InsertAtAsync(1, "siloA", "World");
IReadOnlyList<string> lines = await transcript.ToListAsync();

// Observed-remove (enable-wins) flag: a single presence bit that
// converges enable-wins under concurrent enable / disable. Ideal
// for composite-key membership rows (a tag/key secondary index).
await tree.OrFlag("tag/urgent/order:42").EnableAsync(replicaId: "siloA");
bool tagged = await tree.OrFlag("tag/urgent/order:42").IsEnabledAsync();
await tree.OrFlag("tag/urgent/order:42").DisableAsync();

// Remove-wins (disable-wins) flag: the inverse of the OR-Flag. A
// concurrent disable beats a concurrent enable, so the flag fails
// closed under conflict. Ideal for revocation / kill-switch bits.
await tree.RwFlag("access/order:42").EnableAsync(replicaId: "siloA");
bool granted = await tree.RwFlag("access/order:42").IsEnabledAsync();
await tree.RwFlag("access/order:42").DisableAsync(replicaId: "siloB");
```

Each accessor is obtained from a `CrdtLatticeExtensions` entry point on
`ILattice`; every entry point rejects a null or empty key:

| Entry point | Returns |
|-------------|---------|
| `OrSet(string key)` | `OrSetAccessor` |
| `PnCounter(string key)` | `PnCounterAccessor` |
| `GCounter(string key)` | `GCounterAccessor` |
| `GSet(string key)` | `GSetAccessor` |
| `VersionVector(string key)` | `VersionVectorAccessor` |
| `MvRegister<T>(string key, ILatticeSerializer<T>? serializer = null)` | `MvRegisterAccessor<T>` |
| `OrMap<TKey, TValue>(string key)` (`TValue : ICrdt<TValue>, new()`) | `OrMapAccessor<TKey, TValue>` |
| `Sequence<T>(string key, ILatticeSerializer<T>? serializer = null)` | `RgaAccessor<T>` |
| `OrFlag(string key)` | `OrFlagAccessor` |
| `RwFlag(string key)` | `RwFlagAccessor` |
| `RwSet(string key)` | `RwSetAccessor` |
| `MaxRegister<T>(string key, Func<T, byte[]> orderKeySelector, ILatticeSerializer<T>? serializer = null)` | `MaxRegisterAccessor<T>` |
| `MinRegister<T>(string key, Func<T, byte[]> orderKeySelector, ILatticeSerializer<T>? serializer = null)` | `MinRegisterAccessor<T>` |

`CrdtLatticeExtensions` also carries two batched OR-Flag helpers.
`EnableManyAsync(IReadOnlyCollection<string> keys, string replicaId, CancellationToken cancellationToken = default)`
enables many flags with one batched read plus one `ApplyCrdtDeltaManyAsync`
call instead of two round trips per key; like the underlying batch it is not
atomic, and a retry converges. `StageEnableManyAsync` (same parameters) stages
the same enables as `LatticeStagedCrdtWrite` tokens for
`LatticeAtomicWriteBuilder.SetMany`, minting every delta from one batched read.
Both require a non-empty `replicaId`, exactly as the per-key `EnableAsync` does,
and throw `ArgumentException` for an empty one.
See [OR-Flag - Marking many flags at once](../crdt/orflag.md#marking-many-flags-at-once).

| Accessor | Method | Description |
|----------|--------|-------------|
| `OrSetAccessor` | `Task<OrSet> GetAsync()` | Reads the current set; returns an empty `OrSet` when absent or tombstoned. |
| `OrSetAccessor` | `Task AddAsync(byte[] element, string replicaId)` | Adds `element` with a fresh causal dot. Concurrent adds from other replicas survive a later remove that did not observe them. |
| `OrSetAccessor` | `Task RemoveAsync(byte[] element)` | Tombstones every dot currently observed for `element`. A no-op when the element is absent. |
| `OrSetAccessor` | `Task<bool> ContainsAsync(byte[] element)` | Returns `true` when `element` is a member of the set. |
| `OrSetAccessor` | `Task MergeAsync(OrSet other)` | Merges `other` into the stored state, applied as one typed delta. |
| `PnCounterAccessor` | `Task<PnCounter> GetAsync()` | Reads the current counter state. |
| `PnCounterAccessor` | `Task<long> ValueAsync()` | Reads the current scalar value. |
| `PnCounterAccessor` | `Task IncrementAsync(string replicaId, long amount = 1)` | Advances the positive component for `replicaId`. `amount` must be non-negative. Throws `OverflowException`, and writes nothing, when the advance would take the component past `long.MaxValue`. |
| `PnCounterAccessor` | `Task DecrementAsync(string replicaId, long amount = 1)` | Advances the negative component for `replicaId`. `amount` must be non-negative. Throws `OverflowException`, and writes nothing, when the advance would take the component past `long.MaxValue`. |
| `PnCounterAccessor` | `Task MergeAsync(PnCounter other)` | Merges `other` into the stored state, applied as one typed delta. |
| `GCounterAccessor` | `Task<GCounter> GetAsync()` | Reads the current grow-only counter state. |
| `GCounterAccessor` | `Task<long> ValueAsync()` | Reads the current scalar value: the sum of all replica components. |
| `GCounterAccessor` | `Task IncrementAsync(string replicaId, long amount = 1)` | Advances the grow-only component for `replicaId`. `amount` must be non-negative. Throws `OverflowException`, and writes nothing, when the advance would take the component past `long.MaxValue`. |
| `GCounterAccessor` | `Task MergeAsync(GCounter other)` | Merges `other` into the stored state by pointwise-max per replica. |
| `GSetAccessor` | `Task<GSet> GetAsync()` | Reads the current grow-only set state. |
| `GSetAccessor` | `Task AddAsync(byte[] element)` | Adds `element`; duplicate adds are idempotent. |
| `GSetAccessor` | `Task<bool> ContainsAsync(byte[] element)` | Returns `true` when `element` is in the set. |
| `GSetAccessor` | `Task<IReadOnlyList<byte[]>> ToListAsync()` | Reads members in deterministic order. |
| `GSetAccessor` | `Task MergeAsync(GSet other)` | Merges `other` into the stored state by set union. |
| `VersionVectorAccessor` | `Task<VersionVector> GetAsync()` | Reads the current vector state. |
| `VersionVectorAccessor` | `Task TickAsync(string replicaId)` | Advances the entry for `replicaId` and persists the result. |
| `VersionVectorAccessor` | `Task MergeAsync(VersionVector other)` | Merges `other` into the stored state, applied as one typed delta. |
| `MvRegisterAccessor<T>` | `Task<MvRegister> GetAsync()` | Reads the raw register state, including every dot-tagged entry. |
| `MvRegisterAccessor<T>` | `Task<IReadOnlyList<T>> ValuesAsync()` | Returns the live deserialised values. A single-valued register returns one element; a concurrently-written register returns every conflict candidate in deterministic order. |
| `MvRegisterAccessor<T>` | `Task SetAsync(string replicaId, T value)` | Writes `value` from `replicaId`. Drops every dot the writer observed and mints a fresh one - concurrent writes from other replicas survive the next merge. |
| `MvRegisterAccessor<T>` | `Task MergeAsync(MvRegister other)` | Merges `other` into the stored state, applied as one typed delta. Entries observed in only one side are preserved; pointwise-max is applied to the dot context. |
| `OrMapAccessor<TKey, TValue>` | `Task<OrMap<TKey, TValue>> GetAsync()` | Reads the current map state. |
| `OrMapAccessor<TKey, TValue>` | `Task<TValue?> GetValueAsync(TKey mapKey)` | Returns the lattice-merged value at `mapKey`, or `null` when the key is absent or every observed dot has been tombstoned. |
| `OrMapAccessor<TKey, TValue>` | `Task<bool> ContainsKeyAsync(TKey mapKey)` | Returns `true` when `mapKey` has at least one live (un-tombstoned) dot. |
| `OrMapAccessor<TKey, TValue>` | `Task SetAsync(TKey mapKey, string replicaId, TValue value)` | Writes `value` at `mapKey` from `replicaId`, minting a fresh causal dot. Concurrent writes survive the next merge and are folded into a single per-key value via `ICrdt<TValue>.MergeFrom`. |
| `OrMapAccessor<TKey, TValue>` | `Task RemoveAsync(TKey mapKey)` | Tombstones every dot currently observed for `mapKey`. Concurrent writes on other replicas survive the next merge (add-wins). |
| `OrMapAccessor<TKey, TValue>` | `Task MergeAsync(OrMap<TKey, TValue> other)` | Merges `other` into the stored state, applied as one typed delta. Per-key values are folded recursively through `TValue`'s `MergeFrom`. |
| `RgaAccessor<T>` | `Task<Rga> GetAsync()` | Reads the raw sequence state, including tombstoned nodes preserved for causal stability. |
| `RgaAccessor<T>` | `Task<IReadOnlyList<T>> ToListAsync()` | Returns the live values in resolved in-order projection (descending `(Counter, ReplicaId)` sibling tie-break). |
| `RgaAccessor<T>` | `Task<OrSetDot> InsertAtAsync(int index, string replicaId, T value)` | Inserts `value` at the visible position `index` in the materialised projection. Index `0` inserts at the head; an index equal to the count appends at the tail. Returns the new node's stable cursor dot. |
| `RgaAccessor<T>` | `Task<OrSetDot> InsertAfterAsync(OrSetDot parentDot, string replicaId, T value)` | Inserts as a child of `parentDot` (or `Rga.Root` for a top-level insert). Useful for tooling that captured a stable cursor identity from a previous read. |
| `RgaAccessor<T>` | `Task RemoveAtAsync(int index)` | Tombstones the live node at the visible position `index`. |
| `RgaAccessor<T>` | `Task RemoveAsync(OrSetDot dot)` | Tombstones the node identified by `dot`. A no-op when the dot is absent or already tombstoned. |
| `RgaAccessor<T>` | `Task MergeAsync(Rga other)` | Merges `other` into the stored state, applied as one typed delta. |
| `OrFlagAccessor` | `Task<OrFlag> GetAsync()` | Reads the current flag state; returns a disabled `OrFlag` when absent or tombstoned. |
| `OrFlagAccessor` | `Task<bool> IsEnabledAsync()` | Returns `true` when the flag is currently enabled. |
| `OrFlagAccessor` | `Task EnableAsync(string replicaId)` | Enables the flag with a fresh causal dot. A concurrent enable on another replica survives a disable that did not observe it (enable-wins). |
| `OrFlagAccessor` | `Task DisableAsync()` | Tombstones every enable dot currently observed. A no-op when the flag is not enabled. |
| `OrFlagAccessor` | `Task MergeAsync(OrFlag other)` | Merges `other` into the stored state, applied as one typed delta. |
| `RwFlagAccessor` | `Task<RwFlag> GetAsync()` | Reads the current flag state; returns a disabled `RwFlag` when absent or tombstoned. |
| `RwFlagAccessor` | `Task<bool> IsEnabledAsync()` | Returns `true` when at least one enable dot survives and no live disable suppresses it. |
| `RwFlagAccessor` | `Task EnableAsync(string replicaId)` | Mints a fresh enable dot and tombstones every disable dot currently observed. A concurrent disable the enabler never saw still suppresses the flag (remove-wins). |
| `RwFlagAccessor` | `Task DisableAsync(string replicaId)` | Mints a fresh disable dot. Additive - the disable survives until an enable observes and tombstones it. |
| `RwFlagAccessor` | `Task MergeAsync(RwFlag other)` | Merges `other` into the stored state, applied as one typed delta. |
| `RwSetAccessor` | `Task<RwSet> GetAsync()` | Reads the current remove-wins set state. |
| `RwSetAccessor` | `Task AddAsync(byte[] element, string replicaId)` | Adds `element` with a fresh causal dot and cancels observed removes. Concurrent unobserved removes still win. |
| `RwSetAccessor` | `Task RemoveAsync(byte[] element, string replicaId)` | Mints a fresh remove dot. A concurrent add that did not observe it is suppressed. |
| `RwSetAccessor` | `Task<bool> ContainsAsync(byte[] element)` | Returns `true` when `element` has an add dot and no live remove dot. |
| `RwSetAccessor` | `Task<IReadOnlyList<byte[]>> ToListAsync()` | Reads the current live members. |
| `RwSetAccessor` | `Task MergeAsync(RwSet other)` | Merges add, remove, and tombstone dots from `other`. |
| `MaxRegisterAccessor<T>` | `Task SetAsync(T value)` | Proposes `value`; the register advances only if its order key is greater than the current key. |
| `MaxRegisterAccessor<T>` | `Task<T?> GetAsync()` | Reads the greatest value seen, or `default` when never written. |
| `MaxRegisterAccessor<T>` | `Task<bool> HasValueAsync()` | Returns whether the register has been written at least once. |
| `MaxRegisterAccessor<T>` | `Task<BoundedRegister> GetRegisterAsync()` | Reads the raw bounded-register state. |
| `MaxRegisterAccessor<T>` | `Task MergeAsync(BoundedRegister other)` | Merges `other` under the max direction. |
| `MinRegisterAccessor<T>` | `Task SetAsync(T value)` | Proposes `value`; the register advances only if its order key is less than the current key. |
| `MinRegisterAccessor<T>` | `Task<T?> GetAsync()` | Reads the smallest value seen, or `default` when never written. |
| `MinRegisterAccessor<T>` | `Task<bool> HasValueAsync()` | Returns whether the register has been written at least once. |
| `MinRegisterAccessor<T>` | `Task<BoundedRegister> GetRegisterAsync()` | Reads the raw bounded-register state. |
| `MinRegisterAccessor<T>` | `Task MergeAsync(BoundedRegister other)` | Merges `other` under the min direction. |

Each accessor's primary write also has a per-entry time-to-live overload that
takes a `TimeSpan ttl` after the write's own arguments (ahead of the trailing
`CancellationToken` and `maxAttempts`): `OrSetAccessor.AddAsync`,
`PnCounterAccessor.IncrementAsync` and `GCounterAccessor.IncrementAsync` (where
`amount` is then required), `GSetAccessor.AddAsync`,
`VersionVectorAccessor.TickAsync`, `MvRegisterAccessor<T>.SetAsync`,
`OrMapAccessor<TKey, TValue>.SetAsync`, `RgaAccessor<T>.InsertAtAsync`,
`OrFlagAccessor.EnableAsync`, `RwFlagAccessor.EnableAsync`,
`RwSetAccessor.AddAsync`, and the bounded registers' `SetAsync`. The expiry
converges exactly as for the `ApplyCrdtDeltaAsync` TTL overload; see
[TTL - Per-entry TTL on CRDT writes](ttl.md#per-entry-ttl-on-crdt-writes).

Accessors that support cross-tree staged CRDT writes expose a `Stage*`
counterpart for their live mutators. A `Stage*` method reads the key's
current snapshot once, mints
the typed CRDT delta **once** (the same dot-minting logic the live
mutator uses), folds the delta into the snapshot to produce the merged
state, and returns a `LatticeStagedCrdtWrite` carrying the key, the
serialized merged state, and the serialized typed delta. It performs no
durable write - hand the token to
`LatticeAtomicWriteBuilder.Set(LatticeStagedCrdtWrite)` under the
tree it was staged from so the mutation rides a cross-tree atomic write.
See [Atomic Writes - Coupling a CRDT mutation into an atomic write](atomic-writes.md#coupling-a-crdt-mutation-into-an-atomic-write).

| Accessor | Staging method |
|----------|----------------|
| `OrSetAccessor` | `Task<LatticeStagedCrdtWrite> StageAddAsync(byte[] element, string replicaId, CancellationToken = default)` |
| `OrSetAccessor` | `Task<LatticeStagedCrdtWrite> StageRemoveAsync(byte[] element, CancellationToken = default)` |
| `PnCounterAccessor` | `Task<LatticeStagedCrdtWrite> StageIncrementAsync(string replicaId, long amount = 1, CancellationToken = default)` |
| `PnCounterAccessor` | `Task<LatticeStagedCrdtWrite> StageDecrementAsync(string replicaId, long amount = 1, CancellationToken = default)` |
| `GCounterAccessor` | `Task<LatticeStagedCrdtWrite> StageIncrementAsync(string replicaId, long amount = 1, CancellationToken = default)` |
| `GSetAccessor` | `Task<LatticeStagedCrdtWrite> StageAddAsync(byte[] element, CancellationToken = default)` |
| `VersionVectorAccessor` | `Task<LatticeStagedCrdtWrite> StageTickAsync(string replicaId, CancellationToken = default)` |
| `MvRegisterAccessor<T>` | `Task<LatticeStagedCrdtWrite> StageSetAsync(T value, string replicaId, CancellationToken = default)` |
| `RgaAccessor<T>` | `Task<LatticeStagedCrdtWrite> StageInsertAtAsync(int index, string replicaId, T value, CancellationToken = default)` |
| `RgaAccessor<T>` | `Task<LatticeStagedCrdtWrite> StageInsertAfterAsync(OrSetDot parentDot, string replicaId, T value, CancellationToken = default)` |
| `RgaAccessor<T>` | `Task<LatticeStagedCrdtWrite> StageRemoveAtAsync(int index, CancellationToken = default)` |
| `RgaAccessor<T>` | `Task<LatticeStagedCrdtWrite> StageRemoveAsync(OrSetDot dot, CancellationToken = default)` |
| `OrFlagAccessor` | `Task<LatticeStagedCrdtWrite> StageEnableAsync(string replicaId, CancellationToken = default)` |
| `OrFlagAccessor` | `Task<LatticeStagedCrdtWrite> StageDisableAsync(CancellationToken = default)` |
| `RwFlagAccessor` | `Task<LatticeStagedCrdtWrite> StageEnableAsync(string replicaId, CancellationToken = default)` |
| `RwFlagAccessor` | `Task<LatticeStagedCrdtWrite> StageDisableAsync(string replicaId, CancellationToken = default)` |

`LatticeStagedCrdtWrite` is a client-side staging token (`Key`,
`Value`, `Delta`, `Mode`) consumed synchronously by the atomic-write builder. It
never crosses the wire and is not an Orleans-serializable type.

No accessor runs a compare-and-swap retry loop. Every write - `MergeAsync`
included - reads the current state at most once to mint its typed delta and
then applies it with a single `ApplyCrdtDeltaAsync` call; the owning leaf is
the single writer for the key and folds the delta. The trailing
`int maxAttempts` parameter every mutator accepts (default
`DefaultMaxAttempts = 16`) is kept for binary compatibility: it is validated
(a value below 1 throws `ArgumentOutOfRangeException`) but no longer drives a
retry. Every accessor also exposes the `Lattice` and `Key` it is bound to,
plus `Serializer` on `MvRegisterAccessor<T>`, `RgaAccessor<T>`, and the
bounded registers, which also expose `OrderKeySelector`. Values are
JSON-serialized via `JsonLatticeSerializer<T>` unless a serializer is
supplied, so the bytes are inspectable through `ILattice.GetAsync`.

## `ILatticeSerializer<T>`

Implement this interface to provide a custom serialization strategy.
`JsonLatticeSerializer<T>` ships as the default.

| Member | Signature | Description |
|--------|-----------|-------------|
| `Serialize` | `byte[] Serialize(T value)` | Converts a value to bytes for storage. |
| `Deserialize` | `T Deserialize(byte[] bytes)` | Converts bytes back to a value. |

## `LatticeOptions`

See [Configuration](configuration.md) for detailed guidance, mutability
constraints, and per-tree overrides via the
[tree registry](tree-registry.md).

> **Structural sizing is pinned per-tree in the registry, not in
> `LatticeOptions`.** `MaxLeafKeys`, `MaxInternalChildren`, and
> `ShardCount` are seeded into the tree's registry entry on first tree
> use from the built-in defaults (128 / 128 / 64). After seeding they
> are mutable only through `ILattice.ResizeAsync` and
> `ILattice.ReshardAsync`. Callers who want non-default sizing should
> either call `ResizeAsync` / `ReshardAsync` on a freshly-created
> tree (empty-tree fast-path) or create the tree with explicit sizing
> through the tree-administration facade's
> `ILatticeTreeAdmin.CreateTreeAsync` (see
> [`Orleans.Lattice.Api.TreeAdmin`](../lattice.api.treeadmin/README.md)); a tree
> an installed app creates takes the sizing pins its manifest declares when the
> install first registers it (see
> [`Orleans.Lattice.Apps`](../lattice.apps/README.md)). `LatticeOptions`
> carries no sizing properties, so `ConfigureLattice("tree-name", ...)`
> cannot seed them; see [tree registry](tree-registry.md) for how the
> pin is resolved.

> **The virtual shard space is not a runtime option.** A tree routes over
> 4096 virtual slots, a compile-time default, unless its persisted
> `ShardMap` records a different slot count - which only a tree created by
> an installed app whose [`Orleans.Lattice.Apps`](../lattice.apps/README.md)
> manifest declares a `virtualShardCount` does. Routing always hashes over
> the slot count the tree's map holds, a map cannot route to more physical
> shards than it has slots, and the default identity map assigns virtual
> slot `i` to physical shard `i % ShardCount`.

The table below covers commonly tuned options; several option families
are documented next to the feature they tune (for example the
`WalSaturation*` knobs under [WAL saturation back-pressure](#options)), and
[Configuration](configuration.md) is the complete reference.

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `KeysPageSize` | `int` | 512 | Keys per page in enumeration pagination. |
| `MaxKeyLength` | `int?` | `null` (unbounded) | Optional upper bound on a key's length in characters (`string.Length`). When set, it is checked on entry by `SetAsync` (both overloads), `SetIfVersionAsync`, `GetOrSetAsync`, `SetManyAsync`, `SetManyWherePredicateAsync`, `ApplyCrdtDeltaAsync` (both overloads), `ApplyCrdtDeltaManyAsync`, every upsert of `SetManyAtomicAsync` (all three overloads) and every entry of `SetManyAtomicWhereAsync`, and a longer key is rejected with `ArgumentException` before any shard work - an atomic batch before its saga starts. The cross-tree `SetManyAtomicAsync` extension checks every entry of every participating tree against that tree's bound, delete keys included, before any tree is staged. The delete keys of a mixed set-and-delete `SetManyAtomicAsync` batch are checked only when the saga writes the batch, after it has started: a longer key then aborts the whole batch and the call throws `InvalidOperationException` rather than `ArgumentException`. `DeleteAsync`, the range deletes and the bulk-load calls never check it. Must be at least 1 when set. See [Configuration](configuration.md#maxkeylength). |
| `MaxValueSizeBytes` | `int?` | `null` (unbounded) | Optional upper bound, in bytes, on a written value or CRDT delta, checked by the same calls at the same points as `MaxKeyLength`: a larger value is rejected with `ArgumentException` on entry - an atomic batch before its saga starts, and a cross-tree `SetManyAtomicAsync` batch before any tree is staged. `ApplyCrdtDeltaAsync` and `ApplyCrdtDeltaManyAsync` (and the typed accessors built on them) measure the delta; the cross-tree batch measures each entry's stored value, which for a staged CRDT write is the merged state it stores, not its delta. Must be at least 1 when set. For the per-tree `MaxLiveKeys` / `MaxEstimatedBytes` caps see [Admission back-pressure](#admission-back-pressure---latticequotaexceededexception). See [Configuration](configuration.md#maxvaluesizebytes). |
| `TombstoneGracePeriod` | `TimeSpan` | 24 h | Minimum age before a tombstone is eligible for compaction. `InfiniteTimeSpan` disables compaction. |
| `CompactionShardTickInterval` | `TimeSpan` | 500 ms | Gap between consecutive per-shard ticks during a compaction pass. Floor 100 ms; values below are clamped with a one-shot warning. Finite values above the timer ceiling (about 49.7 days) fail options validation. Snapshotted at pass start. Scheduler-fairness knob, independent of leaf activation lifetime. See [Tombstone Compaction](tombstone-compaction.md#compactionshardtickinterval). |
| `CompactionLeafBatchSize` | `int` | 64 | Maximum number of leaves the coordinator visits within a single shard before yielding for one `CompactionShardTickInterval`. The leaf walk resumes on the next timer tick from a persisted in-shard **key** cursor, so peak concurrent leaf activations during a pass are capped regardless of tree size. Also sizes the empty-leaf reclaim walk, at sixteen probes per foldable leaf, which is separately bounded in wall clock by [`BackgroundDrainMaxDuration`](configuration.md#backgrounddrainmaxduration). Floor 1; values below are clamped with a one-shot warning. Snapshotted at pass start. See [Tombstone Compaction](tombstone-compaction.md#compactionleafbatchsize). |
| `SoftDeleteDuration` | `TimeSpan` | 72 h | Retention window after soft-delete before purge. Not a routing bound: a purged copy keeps refusing a router that still caches it (see [Tree Deletion](tree-deletion.md#routers-that-still-address-a-purged-copy)). |
| `CacheTtl` | `TimeSpan` | `TimeSpan.Zero` | Minimum time between read-cache refreshes. Zero means refresh on every read. |
| `PrefetchKeysScan` | `bool` | `false` | When `true`, `ScanKeysAsync` overlaps the next page fetch with consumption. Overridable per call via `prefetch`. |
| `PrefetchEntriesScan` | `bool` | `false` | When `true`, `ScanEntriesAsync` overlaps the next page fetch with consumption. Gated separately from `PrefetchKeysScan` because entry pages carry values. Overridable per call. |
| `AutoSplitEnabled` | `bool` | `true` | Master switch for autonomic shard splitting. |
| `HotShardOpsPerSecondThreshold` | `int` | 200 | Ops/sec on a single shard that triggers an adaptive split. |
| `HotShardSampleInterval` | `TimeSpan` | 30 s | How often the hot-shard monitor polls hotness counters. |
| `HotShardSplitCooldown` | `TimeSpan` | 2 min | Minimum time between consecutive splits of the same shard. |
| `MaxConcurrentAutoSplits` | `int` | 2 | Per-tree cap the hot-shard monitor fills with adaptive splits: a pass starts new splits only while the tree's in-flight shard migrations are below it, and every shard that is the source of an unfinished split or the donor of a consolidation fold counts, so an automatic healing fold in flight leaves one fewer slot for a new split. |
| `MaxConcurrentMigrations` | `int` | 4 | Maximum parallel shard splits (grow) or shard consolidations (shrink) an online reshard (`ReshardAsync`) drives concurrently. A grow counts every shard already migrating against it, including an adaptive split or an automatic healing fold that was running when the reshard began; a shrink counts only its own folds and starts none while a healing fold is still running. The hot-shard monitor and automatic shard healing start no new split or fold while a reshard runs. |
| `MaxConcurrentDrains` | `int` | 4 | Maximum parallel per-shard drains an online `SnapshotAsync` (`SnapshotMode.Online`) dispatches, while live writes keep mirroring to the destination by shadow forwarding. |
| `SplitDrainBatchSize` | `int` | 1024 | Entries per batch during the drain phase of a split. |
| `ShardForwardTimeout` | `TimeSpan` | 15 s | Hard ceiling on a single outbound shard-to-shard write forward (the online-resize shadow forward and the adaptive-split migration forward). A forward that exceeds it is cancelled and surfaced as a `TimeoutException`, which the normal stale-routing retry envelope re-runs against refreshed routing - preventing a forward parked against a shard whose ownership is changing during a reshard swap from pinning the foreground write turn and wedging the per-shard fan-out. `InfiniteTimeSpan` restores the historical unbounded await. |
| `BulkAppendCatchUpBudget` | `TimeSpan` | 10 s | How long a bulk append waits on the best-effort catch-up drive of the shard's rightmost leaf before reading the append tail. Keeps the non-reentrant shard root responsive while a large WAL backlog drains; the drive continues on the leaf after the budget. `InfiniteTimeSpan` waits unbounded. |
| `ActivationReadyTimeout` | `TimeSpan` | 15 s | Hard ceiling on a shard root's one-time activation-readiness seed (the first-touch cross-grain awaits a brand-new or freshly-reactivated shard runs while holding its non-reentrant activation gate: the defensive state re-read, the tree-registry registration, the deterministic root-leaf init, and the initial shard-state write). A seed that exceeds it is abandoned and surfaced as a `TimeoutException`, which the normal transient-exception retry envelope re-runs against refreshed routing once the dependency recovers - preventing a registry or leaf RPC parked against a not-yet-visible activation during a startup reshard or membership change from pinning the gate and wedging every interleaved read/write on the shard. Each seed step is idempotent on retry, so abandoning a parked seed never loses data or double-registers. `InfiniteTimeSpan` restores the historical unbounded await. |
| `DigestPublishTimeout` | `TimeSpan` | 15 s | Hard ceiling on a single internal-node upward digest publish (the child-digest propagation an internal node sends to its parent after folding a child's digest, recursing up toward the shard root). The publish is sent only after the node has released its non-reentrant split gate, and a parent whose gate is busy parks the incoming snapshot for the gate holder to fold rather than waiting on the gate, but the upward await can still be left neither completing nor faulting. A parked publish is abandoned and faulted as a `TimeoutException`; the digest is staleness-tolerant, so the next mutation's publish re-drives convergence with no count drift. `InfiniteTimeSpan` restores the historical unbounded await. |
| `AutoSplitMinTreeAge` | `TimeSpan` | 60 s | Minimum tree age before the hot-shard monitor begins sampling. |
| `MaxScanRetries` | `int` | 3 | Maximum bounded-retry passes for `CountAsync` / `CountPerShardAsync` / `GetManyAsync` / `ScanKeysAsync` / `ScanEntriesAsync` when topology changes (or, for `GetManyAsync`, a saga commits) mid-call; exhaustion throws `InvalidOperationException` except for `GetManyAsync`, which makes one bounded decision-gated fallback and fails closed with `LatticeTransactionOutcomeUnavailableException` if it cannot certify that read. See [Scan reliability](#scan-reliability). |
| `CursorIdleTtl` | `TimeSpan` | 48 h | Sliding idle timeout for stateful cursors. `InfiniteTimeSpan` disables auto-cleanup. |
| `MaxCursorSnapshotPinTtl` | `TimeSpan` | 7 d | Hard cap on the registry-side lifetime of a point-in-time cursor's snapshot pin, re-armed on every step and never shorter than `TxDecisionRetention`. A non-positive value (`Timeout.InfiniteTimeSpan`, for example) disables the cap: the pin then does not expire and is released when the cursor closes. |
| `MaxPinnedSagaDecisions` | `int` | 100 000 | Cap on the saga decisions pinned across all live point-in-time cursors, enforced by each saga decision registry shard of a tree (one cap for the whole tree with the default single shard). See [Point-in-time cursors](#point-in-time-cursors). |
| `AtomicWriteRetention` | `TimeSpan` | 48 h | Retention window for completed `SetManyAtomicAsync` saga state (idempotency window). `InfiniteTimeSpan` disables auto-cleanup. |
| `TxDecisionRetention` | `TimeSpan` | 60 s | Retention window for a completed saga's commit/abort decision in the per-tree registry after the saga forgets it once its terminal fan-out is done. `TimeSpan.Zero` restores legacy immediate-evict semantics. See [Configuration](configuration.md#txdecisionretention). |
| `TxRegistryAdmissionBudgetBytes` | `long?` | 768 KiB | Row-size budget, per registry shard, at or above which the transaction registry refuses new atomic-write sagas with a retryable `LatticeSaturatedException` (`TxRegistryCapacity`). `null` disables the bound. See [Configuration](configuration.md#txregistryadmissionbudgetbytes). |
| `TxRegistryShardCount` | `int` | 1 | Saga decision registry shards new sagas are minted across, per tree (1 to 256). Each shard has its own row and admission budget, so the per-tree saga ceiling scales with it. Opt-in: raise only once every silo and replication peer runs a sharding-aware version. Safe to change live in either direction. Global (unnamed options) only. See [Configuration](configuration.md#txregistryshardcount). |
| `VersionVectorRetention` | `TimeSpan` | `InfiniteTimeSpan` | Declared but currently has no effect: no code reads this option, so setting it prunes nothing. The pruning primitive it describes, `VersionVector.PruneOlderThan(long minRetainedUtcTicks)`, has no production caller but can be called directly. See [Configuration](configuration.md#versionvectorretention). |
| `DiagnosticsCacheTtl` | `TimeSpan` | 5 s | Cache lifetime for `DiagnoseAsync` reports. `TimeSpan.Zero` disables caching. |
| `MaterialiserCheckpointInterval` | `TimeSpan` | 5 s | Time-based threshold for flushing a leaf-projection checkpoint. |
| `MaterialiserCheckpointEntries` | `int` | 5 000 | Entry-count threshold for flushing a leaf-projection checkpoint. |
| `MaxLeafReplayEntries` | `int` | 10 000 | Advisory per-leaf budget on the WAL entries a cold leaf expects to replay at activation. Exceeding it is not an error: while the WAL still covers every offset the leaf needs it replays anyway and reports the overrun as a warning and the `orleans.lattice.leaf.activation_replays_over_budget` counter; `ProjectionRebuildPolicy` is not consulted. |
| `LeafProjectionRetention` | `TimeSpan` | 7 d | Advisory age beyond which a leaf's persisted projection checkpoint warrants a warning at activation; an old checkpoint still tail-replays and converges, and never routes to `ProjectionRebuildPolicy`. The activation path currently passes a zero age (the checkpoint carries no capture timestamp), so this trigger does not fire from activation today. `InfiniteTimeSpan` disables the age trigger. |
| `ProjectionRebuildPolicy` | enum | `SnapshotThenWal` | Consulted only on genuine loss at activation - the WAL has been trimmed past a leaf's persisted checkpoint and no snapshot covers the gap - and every value currently surfaces `LeafProjectionStaleException` there. See [Configuration](configuration.md#projectionrebuildpolicy). |
| `MaintainProjectionDigest` | `bool` | `true` | When `false`, `GetLeafProjectionDigestAsync` fast-fails with `InvalidOperationException`. Disabling is a **one-way operation per tree** - the first mutation under the disabled setting stamps an irreversible registry latch. System trees (`_lattice_*`) always resolve as `false`. |
| `PublishEvents` | `bool` | `false` | Opt-in publication of `LatticeTreeEvent` notifications onto an Orleans stream. See [Events](events.md). |
| `EventStreamProviderName` | `string` | `"Default"` | Stream provider Lattice publishes events onto. |
| `WalPartitions` | `int` | 8 | Number of independent WAL partitions per tree. Pinned per-tree in the tree registry when the tree is first registered (on first use, before any data is written), from the value this option resolves to for that tree at that moment; changing the option later does not affect an existing tree. |
| `WalMaxBatchEntries` | `int` | 100 | Maximum WAL entries coalesced into a single flush. |
| `WalMaxBatchBytes` | `long` | 4 MiB | Maximum byte budget coalesced into a single flush. |
| `WalFlushTimeout` | `TimeSpan` | 15 s | Hard ceiling on a single WAL partition flush (the provider append plus the post-failure tail resync). A flush that exceeds it is cancelled and surfaced to callers as a `LatticeSaturatedException` (`WalStorageFault`, outcome unknown) carrying the deadline's `TimeoutException`, routed through the normal failure handler, preventing a hung provider call from pinning its in-flight slot and wedging the in-flight chain. `InfiniteTimeSpan` restores the historical unbounded await. |
| `WalFlushPreflightTimeout` | `TimeSpan` | 5 s | Hard ceiling on a WAL partition flush's preflight region (the synchronous setup and initial scheduler yield that precede the bounded provider call). If the activation's grain scheduler never resumes the post-yield continuation within the deadline, the slot would stay registered as in flight with no provider-call deadline armed (`WalFlushTimeout` only covers the provider call, which has not been issued yet). The faulted preflight surfaces to callers as a `LatticeSaturatedException` (`WalShardRefusal`, nothing written; `LatticeShuttingDownException` during a host shutdown) carrying the deadline's `TimeoutException`, routed through the normal failure handler, the slot drains, and the `orleans.lattice.wal.flush.preflight.timeouts` counter attributes the trip per `(tree, shard)`. `InfiniteTimeSpan` restores the historical unbounded await. |
| `WalAppendDispatchTimeout` | `TimeSpan` | 30 s | Hard ceiling on a single writer-side outbound WAL partition append-batch / append dispatch. A dispatch that exceeds it is abandoned and surfaced as a `LatticeSaturatedException` carrying the deadline's `TimeoutException` - `WalStorageFault` (outcome unknown: the shard call may still complete), or `WalAdmission` when the append never got an admission slot (nothing dispatched) ([#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)) - so the request pipeline releases its slot rather than back-filling behind a wedged partition until the Orleans response timeout expires (`MessagingOptions.ResponseTimeout`, 30 s by default in Orleans - the same as this option's default - so the dispatch deadline shortens the wait only on hosts that raise the response timeout). Does **not** fix any wedge mechanism - the grain-side flush / activation deadlines already bound their own regions - it bounds the symptom on the writer side and makes every wedge it catches attributable to a specific `(tree, shard)` via the `orleans.lattice.wal.append_dispatch.timeouts` counter, which counts only this deadline's trips. `InfiniteTimeSpan` restores the historical unbounded await. |
| `WalDrainBudget` | `TimeSpan` | 75 s | Hard ceiling on how long a WAL partition's deactivation drain may run before the remaining in-flight slots are force-faulted and the chain is released so the activation can finish tearing down. Bounds the host-level SIGTERM drain so the silo's shutdown accounting always settles within bounded time of the SIGTERM, regardless of whether the storage provider is healthy. The drain signals every in-flight flush's linked cancellation token at drain entry (so a co-operative provider gives up promptly), waits for the chain to settle naturally for up to this budget, and then force-faults any slot that has not unlinked so callers parked on a WAL append are released: a slot whose provider call may still land with `LatticeSaturatedException` (`WalStorageFault`), an append never handed to the provider with `WalShardRefusal` (or `LatticeShuttingDownException` on host shutdown), each carrying the drain's `TimeoutException` ([#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)). A flush the drain cancels at entry while its provider call is in flight surfaces as `WalStorageFault` too. The matching `orleans.lattice.wal.shard.drain.budget.expirations` counter and `orleans.lattice.wal.shard.drain.budget.force_faulted_slots` histogram attribute the trip per `(tree, shard)`. `InfiniteTimeSpan` restores the historical unbounded-drain behaviour. |
| `StarvationDriveBudget` | `TimeSpan` | 5 min | Hard ceiling on how long a single WAL GC starved-leaf checkpoint drive may run while holding a permit on the per-silo WAL replay concurrency gate, before it abandons its replay and releases that permit (issue #3065). Before this budget existed every await inside the permit-guarded region was passed `CancellationToken.None`, so a drive whose commit-log read never returned held one of a small number of per-silo permits indefinitely and could not be cancelled; the gate drained and the silo presented as an activation outage. A caller-side timeout does not address this - the sweep's grain call already times out at the Orleans response-timeout default while the grain-side method keeps running and keeps holding its permit - so the budget is enforced inside the region, with a real `CancellationTokenSource` for work that honours cancellation and a bound on the drive's own wait for host-supplied storage that does not. The permit is acquired and released in the outer frame so abandonment cannot skip the release. Default is `4 * WalDrainBudget`, comfortably above a legitimately slow full replay. Unlike most timeout options here, **`InfiniteTimeSpan` is rejected** rather than honoured, because an infinite budget restores exactly the outage this option bounds; zero and negative values are rejected too. An abandoned drive increments `orleans.lattice.wal.replay.starvation_drive_abandonments` and records the `drove_timed_out` drive verdict on `orleans.lattice.wal.gc.blocked_leaf_reactivations`. |
| `LeafReplayBarrierWaitBudget` | `TimeSpan` | 15 s | The longest one leaf read or write waits for its activation's WAL replay barrier before it fails (issue #6447): a point operation with a retryable `LatticeSaturatedException` (`ReplayPermitAdmission`) carrying the budget's `TimeoutException` (nothing applied, [#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)), a range read with a retryable `LatticeSaturatedException` (`ReplayPermitAdmission`). Once one operation has waited that long, an operation on given keys (`SetManyAsync` excepted) is refused at once until the leaf is open ([#7015](https://github.com/NSTA1/Orleans.Lattice/issues/7015)); for a read, and for a write of one key, the router then asks again, see [`LeafReplayBarrierWaitBudget`](configuration.md#leafreplaybarrierwaitbudget). Leaf calls do not interleave, so a replay parked indefinitely - for example waiting for a per-silo replay permit - used to wedge every request queued on that leaf for the life of the activation. A replay that has stood still for four budgets is treated as parked: it is cancelled and the next request arms a fresh one. One that still moves is never cancelled for its age ([#7011](https://github.com/NSTA1/Orleans.Lattice/issues/7011)). The fresh one starts once the cancelled one has ended; if that takes four more budgets, the leaf ends its activation and opens in a new one ([#7004](https://github.com/NSTA1/Orleans.Lattice/issues/7004)). A range read is refused at once, without waiting, while the replay is parked for a permit (#6523), once an admitted replay has been pending for one budget, or while a re-armed replay is still running (#6691); an admitted replay that has refused a range read once is abandoned on the next one if it has stood still for one budget (#6695). Must be positive; `InfiniteTimeSpan`, zero and negative values are rejected. Keep it below `MaxScanPageStallDuration`. |
| `WalRetention` | `TimeSpan?` | `null` | Optional wall-clock hard ceiling for WAL retention. `null` means retention is bounded purely by consumer cursors. Trimmed by a WAL GC driver: the built-in scheduler that runs every `WalGcInterval` wherever the WAL collector is registered (`AddLatticeWalGc`, which the durable WAL providers and `AddLatticeReplication` call for you; `AddLattice` alone does not), or the replication maintenance grain for replicated trees. |
| `WalGcInterval` | `TimeSpan` | 1 hour (enabled) | Cadence at which the per-silo core WAL garbage-collection scheduler runs `ILatticeWalGc.RunOnceAsync` over every registered tree, so a durable-WAL host gets bounded WAL retention without the replication package and for non-replicated trees. The scheduler exists only where the WAL collector is registered (`AddLatticeWalGc` - the durable WAL providers and `AddLatticeReplication` call it; `AddLattice` alone does not); there, the hourly default makes `WalRetention` effective with no further configuration; a pass is retention housekeeping, so the coarse default keeps the storage cost low (cost scales with `trees x WalPartitions` per silo). Composes with the replication maintenance grain - `RunOnceAsync` and the underlying WAL `TrimAsync` are idempotent, and the pass honours the minimum consumer cursor and leaf-materialiser checkpoint floor, so it never over-trims. Global knob read from the default (unnamed) options; per-tree overrides do not apply. `TimeSpan.Zero` or a negative value disables the scheduler. |
| `WalMaxRetainedBytes` | `long?` | `null` | Optional advisory ceiling on retained WAL bytes per tree. When set, each `ILatticeWalGc.RunOnceAsync` pass samples retained bytes before and after its safe trim; if the pre-trim total exceeds the ceiling the policy schedules a byte-pressure trim (`BytePressureTriggered`), and `BytePressureOverThreshold` reports whether the tree is still over after the trim. Advisory only - the GC never trims past the safe frontier to honour it. `null` disables the policy. |
| `WalBytePressureReclaimTarget` | `double` | 0.8 | Fraction of `WalMaxRetainedBytes` a byte-pressure trim aims to reclaim toward. Ignored when `WalMaxRetainedBytes` is `null`. |
| `StorageUsageCacheTtl` | `TimeSpan` | 10 s | Cache lifetime for `ILattice.GetStorageUsageAsync` reports. `TimeSpan.Zero` disables caching. |
| `MaxConcurrentStorageUsageTrees` | `int` | 8 | Maximum trees a cluster-wide storage-usage roll-up (`GetTotalStorageUsageAsync`, `RefreshStorageUsageAsync`, `PollWalUsageAsync`) samples at once. The roll-up is a two-level fan-out and the levels multiply, so this times `MaxConcurrentStorageUsageSurfaces` is the peak in-flight grain-call count (128 by default). Unbounded, a 90-tree cluster at 64 shards and 8 WAL partitions dispatched roughly 6,500 concurrent calls that all raced one response deadline. Bounding makes the roll-up degrade in latency instead; the aggregated figures and the registry-sorted tree ordering are identical under any bound. Cluster-wide knob read from the default (unnamed) options; per-tree overrides do not apply. Values below 1 are clamped to 1. |
| `MaxConcurrentWalUsageScansPerSilo` | `int` | 4 | Maximum retained-byte WAL usage scans one silo runs at once, across every tree and WAL partition it hosts. Enforced in the WAL partition grain, so the WAL-usage poll, the deep roll-up and `GetStorageUsageAsync` are all bounded. Admission does not queue: a scan with no free slot within one second is refused, and the usage aggregators report that partition's last measured figure (flagging the report `Stale`) or, past five minutes, flag it `Partial`. Per-silo knob read from the default (unnamed) options at silo start. Values below 1 are rejected. |
| `EstateLoadSheddingEnabled` | `bool` | `true` | Whether this silo defers background estate work (WAL GC, leaf coverage-lag drives, usage polls, compaction, new folds and splits) touching a storage account that is saturated, so foreground work is not starved. Never defers foreground work, holds, deactivation durability, operator operations or replication shipping. Per-silo knob read from the default (unnamed) options at silo start. |
| `EstateStorageStallThreshold` | `TimeSpan` | 10 s | How long one storage call must take to count as a stall on its storage target, an input to estate load shedding. Must be positive. Per-silo, read at silo start. |
| `EstateLoadSheddingRecoveryWindow` | `TimeSpan` | 30 s | How long a shedding storage target must stay clean before it resumes; resuming releases deferred work in paced batches. Must be positive. Per-silo, read at silo start. |
| `EstateLoadSheddingMaxDeferral` | `TimeSpan` | 15 min | How long background estate work may be deferred before it runs anyway, one item at a time per target per silo, oldest first. Must be positive. Per-silo, read at silo start. |
| `MaxConcurrentStorageUsageSurfaces` | `int` | 16 | Maximum per-tree storage surfaces - shard roots plus WAL partitions, bounded jointly - that one tree's `ILattice.GetStorageUsageAsync` fan-out queries at once. The inner level of the two-level roll-up fan-out, and per-tree overridable like `MaxConcurrentSnapshotCaptures`. The report is byte-for-byte identical under any bound; only the dispatch schedule changes. Values below 1 are clamped to 1. |
| `StorageUsagePollInterval` | `TimeSpan` | 15 s | Cadence at which every silo's background poller calls `ILatticeAdmin.PollWalUsageAsync` so the `storage.wal_bytes` and `storage.policy.over_threshold` gauges populate without any caller invoking the public API. The poll path is leaf-free: it activates only WAL partition grains, so idle trees stay cold. Snapshot / leaf-state / total-bytes gauges populate on demand via `ILattice.GetStorageUsageAsync` and `ILatticeAdmin.RefreshStorageUsageAsync`, or on the optional `StorageUsageDeepPollInterval` cadence. Global knob read from the default (unnamed) options; per-tree overrides do not apply. `TimeSpan.Zero` or a negative value disables the poller. |
| `StorageUsageDeepPollInterval` | `TimeSpan` | `TimeSpan.Zero` (disabled) | Optional cadence at which the same poller also drives the deep `storage.snapshot_bytes` / `storage.leaf_state_bytes` / `storage.total_bytes` gauges by calling the non-force `ILatticeAdmin.GetTotalStorageUsageAsync`. The deep read is O(1) per shard root (it never walks the leaf chain or activates per-leaf snapshot grains), so it activates only shard roots and never pins idle leaves resident; it never invokes the force-refresh path. Defaults to `TimeSpan.Zero` (disabled), preserving the activation-light WAL-only poll. Global knob read from the default (unnamed) options; per-tree overrides do not apply. |
| `RetryPolicy` | `ILatticeRetryPolicy?` | `null` | Optional opt-in retry policy applied at the boundary of the single-key `ILattice` mutators (`SetAsync`, `SetIfVersionAsync`, `GetOrSetAsync`, `ApplyCrdtDeltaAsync`, `DeleteAsync`) and the range deletes (`DeleteRangeAsync`, `DeleteRangeWherePredicateAsync`); the batch, atomic, and bulk-load entry points do not route through it. Only consulted under an active `LatticeIdempotencyContext` scope. `null` preserves the throw-and-revert default. See [Retry Policy](retry-policy.md). |

## Idempotency keys and retry policy

Opt-in surface for retrying transient storage faults under a
caller-supplied identity. Default behaviour is throw-and-revert; the
library never installs a policy itself. See
[Retry Policy](retry-policy.md) for the full contract, operational
guidance, and code examples.

| Type | Member | Description |
|------|--------|-------------|
| `LatticeIdempotencyKey` | `HybridLogicalClock Timestamp { get; init; }` | Pins the logical write time. Re-stamped verbatim on every retry under the same key so LWW resolution treats retries as ties. |
| `LatticeIdempotencyKey` | `static LatticeIdempotencyKey Fresh()` | Convenience factory minting a fresh HLC tick. Consecutive calls produce distinct keys. |
| `LatticeIdempotencyKeyExpiredException` | `HybridLogicalClock KeyTimestamp { get; }`, `HybridLogicalClock Floor { get; }` | Thrown when a write under a key reaches a replicated tree after the key fell below the tree's WAL clock floor, which trails the wall clock by `LatticeOptions.ReplicationClockFloorLag` ([#4586](https://github.com/NSTA1/Orleans.Lattice/issues/4586)). The write was not applied; the error is deterministic for that key. See [Key lifetime on replicated trees](retry-policy.md#key-lifetime-on-replicated-trees). |
| `LatticeIdempotencyContext` | `static bool IsActive { get; }` | `true` when an ambient idempotency key is set on the current logical execution context. |
| `LatticeIdempotencyContext` | `static LatticeIdempotencyKey? Current { get; set; }` | Reads or sets the ambient key on the current logical execution context. Flows across `await` points. |
| `LatticeIdempotencyContext` | `static IDisposable With(LatticeIdempotencyKey? key)` | Opens a scope that restores the previous ambient value on dispose. Idempotent on repeated dispose. |
| `LatticeIdempotencyContext` | `static IDisposable NewScope()` | Shorthand for `With(LatticeIdempotencyKey.Fresh())`. |
| `ILatticeRetryPolicy` | `Task ExecuteAsync(Func<CancellationToken, Task> operation, CancellationToken cancellationToken)` | Re-invokes `operation` on transient failure under the same ambient scope; rethrows on exhaustion. |
| `ILatticeRetryPolicy` | `Task<T> ExecuteAsync<T>(Func<CancellationToken, Task<T>> operation, CancellationToken cancellationToken)` | Typed overload. |
| `BoundedExponentialRetryPolicy` | `ctor(int maxAttempts = 4, TimeSpan? initialDelay = null, TimeSpan? maxDelay = null, Func<Exception, bool>? retryableExceptionClassifier = null)` | Shipped default. Delay between attempts: `min(MaxDelay, InitialDelay * 2^(attempt-1))`, held to the timer ceiling (about 49.7 days). No jitter. |
| `BoundedExponentialRetryPolicy` | `ctor(BoundedExponentialRetryPolicyOptions options)` | Options-based constructor used by the DI extension. |
| `BoundedExponentialRetryPolicyOptions` | `int MaxAttempts { get; set; }` (default 4) | Total attempts, including the first. |
| `BoundedExponentialRetryPolicyOptions` | `TimeSpan InitialDelay { get; set; }` (default 50 ms) | First retry backoff. |
| `BoundedExponentialRetryPolicyOptions` | `TimeSpan MaxDelay { get; set; }` (default 2 s) | Per-attempt backoff cap. |
| `BoundedExponentialRetryPolicyOptions` | `Func<Exception, bool>? RetryableExceptionClassifier { get; set; }` (default `null`) | When non-null, only exceptions accepted by the classifier are retried. |
| `LatticeServiceCollectionExtensions` | `static ISiloBuilder AddLatticeRetryPolicy(this ISiloBuilder builder, Action<BoundedExponentialRetryPolicyOptions>? configure = null)` | DI helper that installs `BoundedExponentialRetryPolicy` as `LatticeOptions.RetryPolicy` for every tree. |

## Extension seams and supporting types

The sections above document the call surface an application drives. The
tables below cover the rest of the public surface of the core package:
the registration helpers, the host-replaceable seams, and the value types
those seams exchange, each with a pointer to the page that documents it in
depth. `AddLattice` registers the core default of each replaceable seam
below - the access gate, write interceptor, value decoder, envelope codec,
merge observer, membership and tenancy resolvers, tree placement resolver,
tree ownership guard, merge-mode and origin-cluster resolvers, replication
context, WAL record
encoder, WAL provider catalog, cursor registry, and baseline WAL provider -
with `TryAdd`, so an implementation registered before `AddLattice` is
kept; an add-on package that owns a seam swaps its own implementation in.

### Registration helpers

| Helper | Signature | Purpose |
|--------|-----------|---------|
| `AddLattice` | `ISiloBuilder AddLattice(this ISiloBuilder builder, Action<ISiloBuilder, string> configureStorage)` | Registers Lattice and every core seam default; the callback registers the grain-storage provider under the supplied provider name, and that provider must enforce ETags on write. See [Setup](#setup) and [The grain storage provider must enforce ETags](configuration.md#the-grain-storage-provider-must-enforce-etags). |
| `ConfigureLattice` | `ISiloBuilder ConfigureLattice(this ISiloBuilder builder, Action<LatticeOptions> configure)` and `ConfigureLattice(this ISiloBuilder builder, string treeName, Action<LatticeOptions> configure)` | Options for every tree, or overrides for one tree. See [Configuration](configuration.md). |
| `ConfigureLatticeGrainStorageFencing` | `ISiloBuilder ConfigureLatticeGrainStorageFencing(this ISiloBuilder builder, Action<LatticeGrainStorageFencingOptions> configure)` | Configures the start-up probe that checks the grain storage provider enforces ETags: `Mode` (`LatticeGrainStorageFencingMode.Reject` by default from Orleans.Lattice 10.0, `Warn`, or `Disabled`) and `ProbeTimeout` (30 seconds). See [The grain storage provider must enforce ETags](configuration.md#the-grain-storage-provider-must-enforce-etags). |
| `ConfigureLatticeTagIndexReconciliation` | `(this ISiloBuilder builder, Action<LatticeTagIndexReconciliationOptions> configure)` and `(this ISiloBuilder builder, string indexName, Action<LatticeTagIndexReconciliationOptions> configure)` | Reconciliation options for every tag index, or overrides for one index. See [Background reconciliation](#background-reconciliation). |
| `AddWalStorage` | `ISiloBuilder AddWalStorage(this ISiloBuilder builder, Func<IServiceProvider, IWalStorageProvider>? factory = null)` | Registers the baseline `IWalStorageProvider`. The no-factory form installs `InMemoryWalStorageProvider` only when no provider is registered yet; a factory replaces whatever is registered, so the host's choice is order-independent with respect to `AddLattice`. See [WAL Storage Providers](wal-storage-providers.md#registering-a-provider). |
| `AddLatticeWalStorageProvider` | `ISiloBuilder AddLatticeWalStorageProvider(this ISiloBuilder builder, string key, Func<IServiceProvider, IWalStorageProvider> factory)` | Registers a named provider in the silo's `IWalStorageProviderCatalog` so WAL partitions can be pinned to it. The reserved `default` key is rejected, every silo must register the same key set, and re-registering a key is last-call-wins. See [Multi-account fan-out](wal-storage-providers.md#multi-account-fan-out-named-providers-and-pinned-placement). |
| `AddWalCursorRegistry` | `ISiloBuilder AddWalCursorRegistry(this ISiloBuilder builder, Func<IServiceProvider, IWalCursorRegistry>? factory = null)` | See [WAL consumer cursors](#wal-consumer-cursors---iwalcursorregistry). |
| `AddLatticeWalGc` | `ISiloBuilder AddLatticeWalGc(this ISiloBuilder builder, Func<IServiceProvider, ILatticeWalGc>? factory = null)` | Registers the WAL garbage collector (default `LatticeWalGc`) and the per-silo scheduler that runs it every `LatticeOptions.WalGcInterval`. Idempotent. |
| `AddLatticeRetryPolicy` | `ISiloBuilder AddLatticeRetryPolicy(this ISiloBuilder builder, Action<BoundedExponentialRetryPolicyOptions>? configure = null)` | See [Idempotency keys and retry policy](#idempotency-keys-and-retry-policy). |
| `AddOrMapShape<TKey, TValue>` | `ISiloBuilder AddOrMapShape<TKey, TValue>(this ISiloBuilder builder, string treeName) where TKey : notnull where TValue : ICrdt<TValue>, new()` | Registers the `(TKey, TValue)` shape an OR-Map tree's accessor and receiver-side applier resolve. Registering a different pair for the same tree is a configuration error. |
| `AddLatticeGrainCallObservation` | `ISiloBuilder AddLatticeGrainCallObservation(this ISiloBuilder builder)` | Opt-in silo-wide filter that records outstanding depth and duration for every outgoing grain call, tagged by target grain type. Idempotent. See [Metrics](metrics.md). |
| `AddLatticeViews` / `ConfigureLatticeView` | `LatticeViewsServiceCollectionExtensions` | See [Materialised views](#materialised-views). |
| `AddLatticeAtomicAction` | `ISiloBuilder AddLatticeAtomicAction(this ISiloBuilder builder, Action<AtomicActionRegistrationBuilder>? configure = null)` (`LatticeAtomicActionServiceCollectionExtensions`) | Enables the generic atomic-action coordinator and allow-lists its custom handlers. See [Atomic actions](atomic-action.md). |

### WAL storage seam (`IWalStorageProvider`)

Implement `IWalStorageProvider` to host the write-ahead log on a custom
backend; [WAL Storage Providers - Contract](wal-storage-providers.md#contract)
is the full contract. Members with a default implementation are optional
overrides; every method takes a trailing `CancellationToken`.

| Member | Default implementation | Purpose |
|--------|------------------------|---------|
| `Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken)` | None (required) | All-or-nothing append of dense, ascending, caller-assigned offsets. |
| `Task AppendEncodedBatchAsync(string treeId, int shardIndex, ReadOnlyMemory<ArraySegment<byte>> encodedEntries, ReadOnlyMemory<long> offsets, IWalRecordEncoder encoder, CancellationToken)` | Decodes the segments and delegates to `AppendBatchAsync` | Zero-copy append of pre-encoded payloads, with the same atomicity and offset rules. |
| `int MaxAppendBatchEntries { get; }` | Returns `int.MaxValue` (no per-call cap) | The most entries one append call accepts. A caller that assembles its own batches - the WAL move copy - chunks to it. The Azure Table provider returns its 100-action transaction cap. |
| `int TrimStepEntries { get; }` | Returns `int.MaxValue` (one trim call per pass) | The most entries one `TrimAsync` call of the WAL garbage collector should cover. Before each call the pass asks again which leaves still need the log. The Azure Table provider returns `1000`. See [Trimming in steps](wal-storage-providers.md#trimming-in-steps-trimstepentries). |
| `bool IsRemote { get; }` | Returns `false` (in-memory and file stores) | Whether the provider's store is remote, so a read waits on network round trips rather than local CPU or disk. Only replay sizing reads it: with `LatticeOptions.WalMaterialiserMaxConcurrentReplays` left at its auto default (`-1`), a silo whose registered provider is remote admits 32 concurrent WAL replays and any other silo the CPU-derived ceiling (issue #5957). The Azure Table provider returns `true`, including against a local emulator. See [`WalMaterialiserMaxConcurrentReplays`](configuration.md#walmaterialisermaxconcurrentreplays). |
| `Task WaitForAppendVisibilityAsync(string treeId, int shardIndex, CancellationToken)` | Completes at once | Completes once every append this provider instance had returned before the call is readable through `ReadAsync` / `ReadEncodedAsync`. A provider that counts a returned append in `GetHighestOffsetAsync` before publishing it to readers overrides it; the Azure Table provider waits for the shard's phase-2 manifest commits. The WAL move's quiesce calls it on the writing silo before reporting the source tail, and the move calls it on the target before verifying the copy. |
| `IAsyncEnumerable<WalEntry> ReadAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken)` | None (required) | Entries above `fromOffsetExclusive` in ascending offset order, at most `maxEntries`. |
| `Task<WalShardEncodedPage> ReadEncodedAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, IWalRecordEncoder encoder, CancellationToken)` | Drains `ReadAsync` and re-encodes each entry | The same entries as pre-encoded byte segments. |
| `IAsyncEnumerable<WalEntry> ReadFilteredAsync(string treeId, int shardIndex, long fromOffsetExclusive, long toOffsetInclusive, int maxEntries, WalKeyFilter filter, CancellationToken)` | Drains `ReadAsync` over the window and applies the filter to the decoded entries - the same result, at the full decode cost | Filtered replay read for a reader that owns `filter`. It examines at most `maxEntries` entries of the window `(fromOffsetExclusive, toOffsetInclusive]` and yields every entry the filter does not exclude, in full; when the last entry examined is excluded it is yielded routing-only (offset, `Kind`, and `Key` exact, every other field default) so the reader still advances past everything that was dropped. `maxEntries` below 1 throws `ArgumentOutOfRangeException`. Lets a provider drop foreign records before materialising their payloads. See [Filtered replay read](wal-storage-providers.md#filtered-replay-read-readfilteredasync). |
| `Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken)` | None (required) | The monotonic high-water mark of every offset ever assigned (`-1` for a never-written shard). A trim must never lower it. |
| `Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken)` | None (required) | The lowest still-stored offset, or `-1` when the shard holds no entries. |
| `Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken)` | None (required) | Idempotently removes every entry at or below the offset; called by the WAL GC. |
| `Task<long?> GetTrimWatermarkAsync(string treeId, int shardIndex, CancellationToken)` | Returns `null` (no watermark kept) | The highest offset any trim has trimmed through (`-1` when none). A provider that keeps one persists it before a trim deletes anything and never reads an entry at or below it; readers use it to tell a hole above a trim point from the trim (issue #4621). See [Contract](wal-storage-providers.md#contract). |
| `Task<long?> RefreshTrimWatermarkAsync(string treeId, int shardIndex, CancellationToken)` | Delegates to `GetTrimWatermarkAsync` | The same watermark re-derived from storage alone, replacing any value the provider cached to clamp its reads, so a cached value above the stored trim point stops hiding committed entries. The WAL subscriber and the replication shipper call it when a read jumps a range that was not trimmed, and the subscriber when a partition keeps reading empty under a waiting head (issue #6036). |
| `Task EvaluateCompactionAsync(string treeId, int shardIndex, CancellationToken)` | No-op | Lets a log-structured backend reclaim dead bytes on a pass that trimmed nothing; must not change the shard's logical contents. |
| `Task ReconcileAsync(string treeId, int shardIndex, CancellationToken)` | No-op | Activation-time recovery hook for a backend with a multi-phase commit. |
| `Task<long> GetRetainedByteSizeAsync(string treeId, int shardIndex, CancellationToken)` | Returns `-1` (unsupported) | Retained logical payload bytes, for storage-usage accounting and the byte-pressure retention policy. |
| `Task<long> GetPhysicalByteSizeAsync(string treeId, int shardIndex, CancellationToken)` | Returns `-1` (unsupported) | Bytes physically occupied, including framing and trimmed-but-unreclaimed space. |

| Type | Role |
|------|------|
| `WalEntry` | `readonly record struct` (`Offset`, `Mutation`): the provider-boundary entry, a `LatticeMutation` tagged with its dense per-partition offset. |
| `WalShardEncodedPage` | `readonly record struct` (`EncodedEntries`, `Offsets`, `HighestOffsetInclusive`) returned by `ReadEncodedAsync`. Transient and not an Orleans wire type. |
| `WalKeyFilter` | `readonly record struct`: the keys a WAL reader owns - a half-open ordinal key range (`LowKeyInclusive`, `HighKeyExclusive`; `null` means unbounded on that side) intersected, optionally, with the virtual slots a `ShardMap` routes to one physical shard (`VirtualShardCount`, `OwnedSlots`). Built with `WalKeyFilter(lowKeyInclusive, highKeyExclusive)` or `WalKeyFilter(lowKeyInclusive, highKeyExclusive, shardMap, shardIndex)`; a shard that owns every slot carries no shard constraint. `Owns(key)` tests ownership; `Excludes(kind, key)` is `true` only for a `Set`, `Delete`, or `Tombstone` record whose key it does not own (range deletes and saga terminals are never excluded); `IsUnbounded` and `HasShardConstraint` describe the shape, and the `default` filter owns every key. |
| `IWalRecordEncoder` / `OrleansBinaryWalRecordEncoder` | The single-pass codec for WAL payload bytes (`Encode(in WalRecord, IBufferWriter<byte>)` plus three `Decode` overloads) and its default Orleans-binary implementation. See [WAL](wal.md). |
| `InMemoryWalStorageProvider` | The default provider `AddLattice` registers: process-local, lost on restart, with native `ReadFilteredAsync` and byte accounting. |
| `IWalStorageProviderCatalog` | The silo's named directory of providers: `TryGet(key, out provider)`, `Keys`, and the reserved `DefaultProviderKey` (`default`) naming the baseline provider. |

### WAL garbage collection

| Type | Role |
|------|------|
| `ILatticeWalGc` / `LatticeWalGc` | `Task<LatticeWalGcReport> RunOnceAsync(string treeName, CancellationToken)` and its default implementation, which trims each WAL partition through the largest prefix every retention bound allows. See [WAL - Trim and GC](wal.md#trim-and-gc). |
| `LatticeWalGcReport` | Diagnostic result of one pass over `TreeName`: the bounds it evaluated (`MinCursor`, `TtlCeilingHlc`, `CausalStable`, `BlockedFloor`), `ShardsScanned` (the WAL partitions whose provider resolved and were visited; a partition whose pinned provider key does not resolve on this silo is skipped and not counted, so `0` means none could be visited rather than an empty WAL), `EntriesTrimmed`, the byte-pressure fields (`ByteCeiling`, `RetainedBytesBefore` / `RetainedBytesAfter`, `LogicalRetainedBytes`, `BytePressureTriggered`, `BytePressureOverThreshold`, `CeilingUnsatisfiable`), and why the cursor floor held (`CursorFloorState`, `BlockingConsumerId`, `BlockingConsumerIds`, `RetainedBacklog`). |
| `WalGcCursorFloorState` | Whether the consumer-cursor trim branch was usable: `Available`, `NoCursorReported`, or `BlockedByUnusablePin`. |
| `WalGcBlockingPinState` | The durable-pin state of a consumer the GC singled out as blocking: `CheckpointedUncovered`, `NeverCheckpointed`, `NoDurableState`, `Unreadable`, `Orphaned`, or `CheckpointedCoverageUnknown`. See [Metrics](metrics.md). |
| `TreeWalUsageReport` | The cheap WAL-only storage report (`TreeId`, `WalRetainedBytes`, `WalPhysicalBytes`, `Partial`, `SampledAt`, `Stale`, `OldestMeasuredAtUtc`) behind `ILatticeAdmin.PollWalUsageAsync`. |

### Access gate and write interception

| Type | Role |
|------|------|
| `ILatticeAccessGate` | `ValueTask<LatticeAccessDecision> AuthorizeAsync(in LatticeAccessRequest request, CancellationToken cancellationToken = default)`, consulted at the data-plane choke point before a read, write, delete, range, CRDT, or lifecycle operation. The core default allows everything. See [Access-gate operation flags](#access-gate-operation-flags). |
| `LatticeAccessRequest` | `TreeId`, `Operation` (a `LatticeOperation`), `Subject` (a `LatticeSubject`), and the optional `Key`, `RangeStart`, and `RangeEnd`. |
| `LatticeAccessDecision` | `Allow()`, `Deny(reason)`, or `Filtered(predicate, reason?)` - an allow with a per-key `KeyFilter` the enforcement point applies to prune keys the caller may not observe. Exposes `Allowed`, `Reason`, and `KeyFilter`. |
| `LatticeSubject` | The resolved caller: `SubjectId`, the transitively expanded `GroupIds`, and optional `Claims`; `Anonymous` and `System`, whose ids are the `AnonymousSubjectId` (`anonymous`) and `SystemSubjectId` (`system`) constants, and `IsAnonymous`. |
| `ILatticeMembershipContext` | Resolves the ambient `LatticeCredential` into a `LatticeSubject` (`ResolveCurrentAsync`, `TryResolveCurrent`), and reports what the cluster made of it (`VerifyCurrentCredentialAsync`). The core default is an anonymous fallback that never reports a refusal; the [Membership](../lattice.membership/README.md) package contributes the real implementation. |
| `LatticeCredentialVerdict` | `Absent`, `Accepted`, `Refused` (a registered authenticator recognised the credential and rejected it, such as a wrong password), or `Unverified` (nothing recognises it, or no membership context is registered). A refused credential and no credential both resolve to `LatticeSubject.Anonymous`; the verdict lets a transport binding answer the first as unauthenticated. |
| `LatticeCredentialVerification` | `VerifyCurrentAsync(ILatticeMembershipContext? membership, CancellationToken cancellationToken = default)`: verifies the ambient credential, running any cache-miss directory read under the gate-bypass scope, and reporting `Unverified` when `membership` is `null`. |
| `ILatticeWriteInterceptor` | `ValueTask<LatticeWriteDecision> OnWriteAsync(in LatticeWriteRequest request, CancellationToken cancellationToken = default)`, consulted after the access gate authorizes a write and before the value is appended to the WAL. System-origin writes (replication apply, saga legs, view maintenance) bypass it unless `InterceptsSystemOrigin` returns `true`. `ValueTask<bool> JudgesReplicatedWritesAsync(string treeId, CancellationToken cancellationToken = default)` is asked once per plain last-writer-wins replicated batch to a logical tree; when it returns `true` each row is passed to `OnWriteAsync` as `Write | Replication`, a dead-letter decision diverts it, and an admitted row is stored verbatim (a transformed value is not applied). It defaults to `true`. **Upgrade note:** an existing interceptor that opts into system-origin writes now also receives plain replicated writes, and a rejection stalls the batch until it is dead-lettered; override the member and return `false` to keep the previous behaviour. The core default accepts everything and judges nothing. |
| `LatticeWriteRequest` | `TreeId`, `Key`, `Value`, `Operation`, and the optional `Ttl`. A peer's replicated row also carries its source identity, `ReplicatedOriginClusterId` and `ReplicatedSourceHlc`, so an interceptor can recognise a re-delivery of the same source write; both are `null` for a local write. |
| `LatticeWriteDecision` / `LatticeWriteDecisionKind` | `Accept()`, `AcceptTransformed(newValue)`, `Reject(reason)` (surfaced as `LatticeWriteRejectedException`), or `DeadLetter(reason)`; read back through `Kind`, `TransformedValue`, and `Reason`. |
| `LatticeKeyRange` | `PrefixUpperBound(prefix)`: the exclusive upper bound of a prefix scan under ordinal comparison, or `null` when none exists (an empty prefix or one made only of `U+FFFF`). |

### Value envelopes and merge observation

| Type | Role |
|------|------|
| `ILatticeValueDecoder` | Read-path seam that strips or upcasts a per-value envelope just before stored bytes are returned to a client (`IsActive(treeId)`, `DecodeAsync`). The core default is inactive, so the read path is unchanged. |
| `ILatticeEnvelopeCodec` | The merge-path complement: reports a stored value's schema-version tag (`ReadVersion`) and strips the version envelope from CRDT fold input (`StripForFold`) before it is deserialized, and never upcasts (`IsActive(treeId)`). The core default is inactive. |
| `ILatticeMergeObserver` | Post-merge hook after a per-key CRDT or LWW merge completes (`OnMergedAsync(in LatticeMergeContext ctx, CancellationToken ct)`), returning a `LatticeMergeOutcome`. The core default always accepts. |
| `LatticeMergeContext` | `Key`, `TreeId`, `Mode`, `LocalValue`, `IncomingValue`, `MergedValue`, `LocalVersion`, and `IncomingVersion`. |
| `LatticeMergeOutcome` / `MergeOutcomeKind` | `Accept()`, `AcceptTransformed(mergedValue)` (LWW only), or `AcceptWithEvent(reason)`, read back through `Kind`, `TransformedValue`, and `EventReason`. There is deliberately no reject: the merge has already been applied. An `AcceptWithEvent` outcome is counted on `orleans.lattice.leaf.merge_observer_events` and logged as a warning carrying its reason. See [Schema](../lattice.schema/README.md). |

### Tenancy seams

The core package defines the tenancy seams so tenant-aware choke points
need no dependency on the add-on. The core defaults are no-ops - the
context resolver resolves the reserved default tenant and the placement
resolver the default placement - so a cluster without
[`Orleans.Lattice.Tenancy`](../lattice.tenancy/README.md) behaves as
though tenancy did not exist.

| Type | Role |
|------|------|
| `ITenantContextResolver` | Resolves the caller's active `TenantId` (`ResolveCurrentAsync`, `TryResolveCurrent`). |
| `ITenantAdmissionController` | Admits or refuses a tenant-scoped operation or tree creation (`IsActive`, `IsAdmittedAsync`, `IsReadAdmitted`, `IsTreeCreateAdmittedAsync`). |
| `ITenantEnumerationFilter` | Prunes a tree-id enumeration to the trees a tenant may observe (`IsActive`, `Filter`). |
| `ITenantRegionVisibilityResolver` | Resolves a tenant's per-region standing as a `TenantRegionVisibilityMap` (`IsActive`, `ResolveAsync`). |
| `ITreePlacementResolver` | Resolves a tree's `TreePhysicalPlacement` when it is first registered (`TryResolveForRegistration`, `ResolveForRegistrationAsync`). |
| `TenantId` | A DNS-label-like tenant token (`Value`, `MaxLength` 63, `Default` / `DefaultId` `default`, `IsDefault`) with `Parse` and `TryParse`. |
| `LatticeTenantGroupId` | The identity of a tenant group - a membership group a tenant's administrators manage inside their own tenant - with the reserved grammar `t/{tenant}/{name}` (`Tenant`, `Name`, `Value`, `MaxNameLength` 63). Built with `Compose(tenant, name)`, `Parse` or `TryParse`; `IsTenantGroupId(id)` tests the grammar. The reserved `default` tenant has no tenant groups, so `t/default/{name}` is rejected; `default(LatticeTenantGroupId)` means "no group", and equality is ordinal. |
| `TreeOwnership` | A tree's ownership, always re-derived from its id and never stored (`IsTenantOwned`, `IsPlatformOwned`, `Tenant`; built with the static `Platform` or `ForTenant(tenant)`). |
| `TreePhysicalPlacement` | `WalProviderKey` and the optional `PlacementFilter` seeded into a new tree's WAL placement; `Default`. |
| `TenantRegionVisibility` / `TenantRegionVisibilityMap` / `TenantRegionResidencyStatus` | One tenant's standing in a region (`IsAllowed`, `Status`, and the derived `IsResident` and `IsVisible`), the immutable per-region map of it (`Create`, `TryGet`, `Count`, `IsResolved`, `Empty`, `Unresolved`), and the residency lifecycle (`None`, `Provisioning`, `Backfilling`, `Online`, `Draining`, `Offline`, `Removed`). |
| `LatticeTenantTrees` | The reserved `t/` structural namespace (`SegmentPrefix`): `Compose`, `ComposePrefix`, `IsTenantScoped`, `TryGetTenant`, `LocalName`, and `GetOwner`. |
| `LatticeTenantExtensions` | `ResolveEffectiveTreeIdAsync` (an extension on `ITenantContextResolver`) and the two `GetLatticeAsync` overloads (on `IServiceProvider`, and on `IGrainFactory` with an explicit resolver) that resolve an `ILattice` from a tenant-local tree name. With the core no-op resolver - or with the tenancy add-on registered but no active tenant asserted, which resolves the default tenant - the bare name is returned unchanged, so behaviour is byte-for-byte as before. Under an asserted non-default tenant an unqualified name is scoped into that tenant's `t/{tenant}/{name}` namespace, and an already-qualified, well-formed `t/` id or a `_lattice_` system-tree name passes through unchanged (a well-formed foreign `t/{other}/{name}` is left to the tenancy access gate to adjudicate). The call fails closed with `LatticeTenantAccessDeniedException` when the asserted tenant fails validation against the caller's own membership, or when, under an asserted tenant and outside system origin, it names a `sys-` tree or a malformed `t/` id that belongs to no tenant. |
| `LatticeActiveTenantContext` / `LatticeActiveTenantAssertion` | The ambient active-tenant scope (`Current`, `IsActive`, `With`), and the helper that lifts a caller-asserted tenant off a transport header (default `lattice-active-tenant`) onto it (`Stamp`, `Resolve`, `DefaultHeaderName`). |
| `LatticeTenantAdminScope` / `LatticeTenantAdminAuthorizer` | The platform-wide or delegated per-tenant administration scope (`Platform`, `ForTenant`, `IsPlatformWide`, `Tenant`, and the `TreeScope` built from the `PlatformScopeId` / `TenantScopePrefix` constants, with `ToAdminRequest`), and the authorizer that evaluates it as a whole-scope `Admin` request against the access gate, refusing a key-filtered grant (`IsAuthorizedAsync`, `AuthorizeAsync`). |
| `LatticeTenantLabel` | The single source of the derived `tenant` metric dimension (`TagTenant`, `ForTree`, `ForTenant`, `Resolve`, `PlatformMeasurement`, and the pre-built `Platform` / `Default` tags; `PlatformTenant` `_platform_` for platform-owned series and `DefaultTenant` `default`). |

### Tree ownership guard

The tree registry puts every alias assignment to this seam before it writes
anything - a resize's swap, a shadow-cutover restore's cutover or its revert to
a previous alias, a schema remediation's cutover, and an administrative
set-alias, system-origin maintenance included; removing an alias does not
consult it. The core default allows every alias, and the
[installable apps package](../lattice.apps/README.md) replaces it with a guard
over its tree ownership ledger. See
[Ownership-bounded aliasing](tree-registry.md#ownership-bounded-aliasing) for
the full contract.

| Type | Role |
|------|------|
| `ITreeOwnershipGuard` | `ValueTask<TreeOwnershipDecision> AuthorizeAliasAsync(string logicalTreeId, string physicalTreeId, string? derivedFrom, CancellationToken cancellationToken = default)`. `derivedFrom` is the logical tree the target was created for, read from the registry rather than supplied by the caller (`null` for an independent tree). An in-process service, not a grain; a guard that throws fails the alias change without writing it. |
| `TreeOwnershipDecision` | In-process `readonly struct`: `Allow()`, or `Deny(reason)` with a non-blank, caller-safe reason, read back through `Allowed` and `Reason`. The `default` value denies. A denial surfaces as `LatticeTreeOwnershipDeniedException`. |

### Replication-facing seams and ambient contexts

| Type | Role |
|------|------|
| `ILatticeMergeModeResolver` | Resolves a tree's declared `LatticeMergeMode` at commit time (`Resolve(treeId)`); `null` means not replicated. See [Replication modes](../lattice.replication/replication-modes.md). |
| `ILatticeOriginClusterIdResolver` | Supplies the local cluster id stamped on a WAL record when the mutation carries no origin (`Resolve(treeId)`). See [WAL - Origin cluster id stamping](wal.md#origin-cluster-id-stamping). |
| `LatticeVectorClockContext` / `LatticeHlcOverrideContext` | Ambient scopes (`Current`, `With`) that stamp a `VersionVector` frontier, or a source HLC verbatim, onto the mutations the current logical call authors. |
| `LatticeReplayAdmissionContext` / `LatticeReplayAdmissionClass` | Declares a call chain `Bulk` (`BeginBulkScope()`) rather than the default `Interactive` when it must queue for a WAL replay permit, so the per-silo replay queue can bound and prioritise bulk walks: a bulk waiter yields a freed permit to any queued interactive waiter, and its wait does not feed the replay-permit admission wait mean (`WalReplayPermitMaxQueueWait`) (#6596). |
| `CrdtShapeRegistry` / `CrdtShape` | The typed CRDT shapes a tree's writes and receiver-side applies resolve (`Register`, `TryGet`), with a global fallback for every closed-shape mode; only OR-Map needs per-tree registration (`AddOrMapShape`). A `CrdtShape` is the type-erased descriptor for one mode (`Mode`, `DeserializeState`, `DeserializeDelta`, `MergeDelta`, `MergeStates`, `CreateEmpty`, `SerializeState`, and the optional `SerializeDelta` and `CombineDeltas`), built by the per-mode factories `ForOrSet`, `ForPnCounter`, `ForVersionVector`, `ForMvRegister`, `ForGCounter`, `ForOrFlag`, `ForRwFlag`, `ForGSet`, `ForMaxRegister`, `ForMinRegister`, `ForRwSet`, `ForRga` and `ForOrMap<TKey, TValue>`; it is not intended for direct host construction. |

### CRDT support types

| Type | Role |
|------|------|
| Typed delta records (`LwwRegisterDelta`, `OrSetDelta` / `OrSetDeltaDot`, `PnCounterDelta`, `GCounterDelta`, `GSetDelta`, `VersionVectorDelta`, `MvRegisterDelta`, `OrMapDelta<TKey, TValue>` / `OrMapDeltaEntry` / `OrMapDeltaTombstone`, `RgaDelta` / `RgaDeltaNode`, `OrFlagDelta`, `RwFlagDelta`, `RwSetDelta`, `BoundedRegisterDelta`) | The System.Text.Json-encoded delta payloads a CRDT write carries - the `deltaBytes` of `ApplyCrdtDeltaAsync`, and the author delta on a mutation's `Delta` slot. See [Typed CRDT delta records](../lattice.replication/deltas.md#records). |
| `MvRegisterEntry`, `OrMapEntry<TValue>`, `RgaNode` | The dot-tagged entries inside `MvRegister`, `OrMap<TKey, TValue>`, and `Rga`. See [State Primitives](state-primitives.md). |
| `ICrdtProvenanceDecoder` / `CrdtProvenanceDecoderRegistry` | Turns a CRDT's stored state or author deltas into ordered element-level `CrdtMemberChange` events (`DecodeDeltas`, `DecodeState`) and its live members into `CrdtMemberValue`s (`DecodeCurrentValue`); the registry resolves the decoder by `LatticeMergeMode` or shape tag (`TryGet`), and `CrdtProvenanceDecoderRegistry.Default` carries one built-in decoder per typed CRDT mode - `OrSetProvenanceDecoder`, `PnCounterProvenanceDecoder`, `VersionVectorProvenanceDecoder`, `MvRegisterProvenanceDecoder`, `OrMapProvenanceDecoder`, `SequenceProvenanceDecoder`, `OrFlagProvenanceDecoder`, `RwFlagProvenanceDecoder`, `GCounterProvenanceDecoder`, `GSetProvenanceDecoder`, `RwSetProvenanceDecoder`, `MaxRegisterProvenanceDecoder`, and `MinRegisterProvenanceDecoder`, each exposing a static `Instance`. See [State API surfaces](../lattice.api.state/surfaces.md). |
| `CrdtMemberChange` / `CrdtMemberChangeKind` / `CrdtMemberValue` / `CrdtProvenanceDelta` | A decoded `Added` or `Removed` event (`Element`, `Kind`, `ReplicaId`, the causal `Ordinal`, optional `WallClock`), a live member (`Element`, `ReplicaId`, `Ordinal`), and the in-process `(Delta, WallClock)` input pair a decoder consumes. |

### Change history, events, and diagnostics

| Type | Role |
|------|------|
| `EntryRevision` / `EntryHistorySource` | One revision of a key's timeline in an `EntryHistoryPage` (`Hlc`, `Kind`, `SourceKey`, `OriginClusterId`, `ValuePreview`, `ValueLength`, `ValueTruncated`, `ValueHash`, `Delta`, `Mode`, `RetentionShape`, `EndKey`, `VectorClock`, `Principal` - the authenticated author when a trusted server-side writer such as the access administration surface recorded one), and which substrate served the page (`None`, `View`, `WalWindow`). See [Change history](change-history.md). |
| `LatticeTreeEventKind` / `LatticeEventConstants` | The kinds a `LatticeTreeEvent` carries (`Set`, `Delete`, `DeleteRange`, `SplitCommitted`, `CompactionTriggered`, `CompactionCompleted`, `TreeDeleted`, `TreeRecovered`, `TreePurged`, `SnapshotCompleted`, `ResizeCompleted`, `ReshardCompleted`, `AtomicWriteCompleted`), and the `StreamNamespace` (`orleans.lattice.events`) events are published on. See [Events](events.md). |
| `ShardDiagnosticReport` / `RecentSplit` | The per-shard entries of a `TreeDiagnosticReport` (`ShardIndex`, `Depth`, `RootIsLeaf`, `LiveKeys`, `Tombstones`, `TombstoneRatio`, `OpsPerSecond`, `Reads`, `Writes`, `HotnessWindow`, `SplitInProgress`, `BulkOperationPending`, `SampleFailed`), and one recently committed adaptive split (`ShardIndex`, `AtUtc`). The report itself carries `TreeId`, `ShardCount`, `VirtualShardCount`, `TotalLiveKeys`, `TotalTombstones`, `Shards`, `RecentSplits`, `SampledAt`, and `Deep`. See [Diagnostics](diagnostics.md). |
| `LatticeStorageUsageMetrics` | The process-wide sink behind the storage-usage observable gauges (`Publish`, `PublishWal`, `PublishOverThreshold`, `StalenessHorizon`). `AddLattice` registers it. |
| `LatticeMetrics.WalReplayPermitWaitScope` / `LatticeMetrics.LeafSplitCompletionScope` | Allocation-free disposable scopes returned by `LatticeMetrics.EnterWalReplayPermitWait` and `EnterLeafSplitCompletion`, which feed the in-flight observable gauges. See [Metrics](metrics.md). |

### Grain storage

| Type | Role |
|------|------|
| `ILatticeBinaryPersistedState` / `LatticeGrainStorageSerializer` | The marker for a persisted state type Lattice writes through the Orleans binary serializer instead of the JSON grain-storage serializer, and the serializer `AddLattice` installs to do it (`WritesBinary(stateType)`, `Fallback`). Every other state type is delegated, unchanged, to the serializer registered before it, because the JSON path cannot write a large opaque payload without first materialising it as one contiguous string. On read it also strips the `$type` tag of a compiler-synthesized collection (`<>z__ReadOnlyArray` and its siblings), which an earlier build could persist and JSON cannot construct, so such rows stay readable. `AddLattice` also adds a read-only JSON converter so read-only and immutable dictionaries in grain state read back, which Newtonsoft otherwise refuses under Orleans' reference-preserving settings. |

### Distributed lock and atomic actions

| Type | Role |
|------|------|
| `ILatticeLockGrain`, `LockAcquireRequest`, `LockLease`, `LockToken`, `LockStatus` | The FIFO-fair distributed lock (`AcquireAsync`, `TryAcquireAsync`, `RenewAsync`, `ReleaseAsync`, `GetStatusAsync`) and its request (`LeaseDuration`, `MaxWait`), lease (`Token`, `ExpiresAt`, `LeaseDuration`), fencing token (`FencingToken`), and status (`IsHeld`, `CurrentFencingToken`, `LeaseExpiresAt`, `QueueDepth`) values. See [Distributed lock](distributed-lock.md). |
| `IAtomicActionGrain`, `AtomicActionPlanBuilder`, `AtomicActionTreeWriteBuilder`, `AtomicActionPlan`, `AtomicActionStep`, `AtomicActionStepKind`, `AtomicActionEntry`, `AtomicActionOutcome`, `AtomicActionStatus` | The saga coordinator (`ExecuteAsync`, `TryGetOutcomeAsync`), the fluent plan builder (`Step`, `TreeWrite` with `Upsert` / `Delete`, `Build`), the plan and step shapes (`Custom` or `TreeWrite` steps), and the terminal outcome (`Committed`, `Compensated`, or `CompensationFailed`, with `FailedStepIndex` and `FailureMessage`). See [Atomic actions](atomic-action.md). |
| `IAtomicActionHandler`, `IAtomicActionContext`, `AtomicActionRegistrationBuilder` | A named, versioned forward / compensate pair (`HandlerId`, `VersionTag`, `ForwardAsync`, `CompensateAsync`), the context each effect receives (`OperationId`, `Args`, `GrainFactory`, `CancellationToken`), and the `AddHandler` registration surface `AddLatticeAtomicAction` supplies. |

### Exception reference

Every public exception type the core package defines. Those deriving from a BCL
exception subclass implement [`ILatticeDomainFault`](#domain-faults---ilatticedomainfault);
`LeafProjectionStaleException` also implements `ILatticeLeafUnavailable`,
the marker for "this leaf cannot be activated right now".

| Exception | Base | Carries | Raised when |
|-----------|------|---------|-------------|
| `LatticeAuthorizationDeniedException` | `UnauthorizedAccessException` | `TreeId`, `Operation`, `SubjectId`, `Reason` | The registered `ILatticeAccessGate` denies a write, delete, CRDT, atomic, range-delete, bulk-load, lifecycle, or whole-tree read call, or the backup / restore authorization seam. `LatticeTenantAdminAuthorizer.AuthorizeAsync` raises it when the gate denies a tenant-administration scope or allows only a key-filtered subset of it, and add-on facades (for example telemetry, tenant administration, and app installation) raise it for their own capability denials. With the auth add-on's internal-origin enforcement registered, a direct external-client call to one of a tree's internal shard or leaf grains is refused with it. Nothing is persisted. A denied point or range read reports absence or an empty result instead (see [Reading an empty range read under a gate](#reading-an-empty-range-read-under-a-gate)). |
| `LatticeReservedTreeNamespaceException` | `InvalidOperationException` | `TreeId` | Any `ILattice` call is addressed to an internal system tree (the `_lattice_` prefix). Outside system origin it is also raised when a data-mutation call (write, delete, CRDT apply, bulk load) names a tree in the `sys-` namespace, a `t/` tenant id the caller's active tenant does not own, or the all-trees authorization sentinel `*`, and when a `SnapshotAsync` destination names a `_lattice_`, `sys-`, or another tenant's `t/` tree. Reads of `sys-` and `t/` trees are not refused. App trees (`a/{app}/{tree}`) are ordinary trees and are not reserved; the app registry's `sys-app-` trees fall under `sys-`. |
| `LatticeTreeNotRegisteredException` | `KeyNotFoundException` | `TreeId` | A tree-registry verb that changes an existing tree's entry - a shard-map change, a split's shard-index allocation, a per-tree configuration override, the projection-digest latch, or a WAL placement change - names a tree with no registry entry (never created, or purged). Nothing is created. `SetHistoryRetentionAsync` and `SetPublishEventsEnabledAsync` raise it for a purged tree; a tree that was never created is registered by them instead. The API facades report it as not found. See [Tree Registry](tree-registry.md#changing-a-trees-entry-does-not-create-it). |
| `LatticeTenantAccessDeniedException` | `Exception` | - | Resolving a tree name through `LatticeTenantExtensions` fails closed: the caller's asserted active tenant fails validation against the caller's own membership (an anonymous caller can never act as a tenant), or, under an asserted tenant and outside system origin, the name is a `sys-` tree or a malformed `t/` id that belongs to no tenant. The `ILattice` read and write paths also raise it (the snapshot cursor per page) when an active `ITenantAdmissionController` returns `false` for the tenant's read or write; the tenancy add-on's own controller never returns `false`, and signals a breach with `LatticeQuotaExceededException` instead. Never raised by the core defaults: the no-op resolver always resolves the default tenant and the no-op admission controller is inactive. |
| `LatticeTreeOwnershipDeniedException` | `Exception` | `Reason` | The registered [`ITreeOwnershipGuard`](#tree-ownership-guard) refuses an alias assignment; the alias is not written and no alias-change notification fires. Every assignment consults the guard, system-origin maintenance included - a resize's swap, a shadow-cutover restore's cutover or its revert to a previous alias, a schema remediation's cutover, and an administrative set-alias - so each can meet it, except that a resize swaps its alias after `ResizeAsync` has returned, so a refused swap is retried and leaves the resize in progress rather than reaching that caller. The core default guard never refuses. Deleting through an alias to a copy this tree does not own raises `InvalidOperationException`, not this exception (see [`DeleteTreeAsync`](#tree-lifecycle)). `Reason` is the guard's caller-safe reason. |
| `LatticeReplicationModeMismatchException` | `InvalidOperationException` | `TreeId`, `DeclaredMode`, `AttemptedMode` | A write would break the single-shape rule of a tree declared for cross-cluster replication. |
| `LatticeCrdtShapeNotRegisteredException` | `InvalidOperationException` | `TreeId` | An OR-Map write targets a tree with no registered `(TKey, TValue)` shape. Also raised, at any CRDT mode and with an empty `TreeId`, when a CRDT write reaches a leaf its shard has not yet attached to a tree - a routing or lifecycle race to retry, not a missing registration. |
| `LatticeIdempotencyKeyMismatchException` | `InvalidOperationException` | `OperationId` | An `operationId` is re-submitted with a different key set (cross-tree: tree set or key set). |
| `LatticeIdempotencyKeyExpiredException` | `Exception` | `KeyTimestamp`, `Floor` | A write under an ambient `LatticeIdempotencyKey` reaches a replicated tree after the key's timestamp fell below the tree's WAL clock floor. The write was not applied, and the error is deterministic for that key. See [Idempotency keys and retry policy](#idempotency-keys-and-retry-policy). |
| `LatticeStateWriteFailedException` | `Exception` | `GrainType`, `GrainKey`, `FaultType`, `Conflict` | An atomic-write saga, a cross-tree atomic-write coordinator, or a WAL materialiser pin shard fails to persist its own durable state. The storage provider's exception is summarised in `FaultType` and the message rather than carried as the inner exception, so a client that does not reference the provider can still load it; a fault that is not a conflict is translated only when its exception type comes from such a provider assembly, and a BCL or Lattice exception propagates unchanged. `Conflict` is `true` when the write lost an optimistic-concurrency (ETag) check - typically a storage SDK retry of a write that had already landed: the grain deactivates so the next call reloads its durable state, and retrying the same operation with the same operation id is safe and neither loses nor double-applies a commit or abort decision. Every `ILattice` `SetManyAtomicAsync` / `SetManyAtomicWhereAsync` overload, and the cross-tree `SetManyAtomicAsync` / `LatticeAtomicWriteBuilder.CommitAsync`, re-attaches up to three attempts (after 1 s and 2 s) before surfacing a persistent conflict. |
| `LatticeWriteRejectedException` | `InvalidOperationException` | `TreeId`, `Operation`, `Key`, `Reason` | A registered `ILatticeWriteInterceptor` rejects the value before commit. A dead-letter decision on a single-key write does not raise it (the value is diverted and the call completes normally), but in an atomic batch a dead-letter aborts the whole batch and surfaces here too. |
| `LatticeQuotaExceededException` | `InvalidOperationException` | `TreeId`, `Dimension`, `Current`, `Limit`, `TenantId` | See [Admission back-pressure](#admission-back-pressure---latticequotaexceededexception). |
| `LatticeSaturatedException` | `InvalidOperationException` | `TreeId`, `SaturationSource`, `UnappliedKeys`, `WriteOutcomeUnknown` | See [Saturation back-pressure](#saturation-back-pressure---latticesaturatedexception). |
| `LatticeShuttingDownException` | `InvalidOperationException` | - | See [Shutdown back-pressure](#shutdown-back-pressure---latticeshuttingdownexception). |
| `LatticeWriteFencedException` | `InvalidOperationException` | `TreeId`, `SagaId` | The tree is write-fenced for a cross-cluster saga such as a restore cutover. Transient. |
| `LatticeTreeBootstrappingException` | `Exception` | `TreeId` | The tree's replica is being bootstrapped from a snapshot, and its reads are fenced until the import completes (see [Read fence during the drain](../lattice.replication/snapshot-bootstrap.md#read-fence-during-the-drain)). Transient. |
| `LatticeTreePurgeSettlingException` | `InvalidOperationException` | `TreeId` | A write reaches a tree whose purge still holds the tree id: the purge is walking, or has recorded its completion and still owes the removal of the purged tree's registry entry (issue #5458). Nothing is written. Transient: the purge's keepalive reminder re-drives its tail about once a minute, so a retry after about a minute succeeds and reuses the id. A data read in the same window answers as the empty tree the purge left. See [A write while the purge still holds the ID](tree-deletion.md#a-write-while-the-purge-still-holds-the-id). |
| `LatticeWalQuiescingException` | `InvalidOperationException` | - | A WAL partition is quiesced for an administrative placement move. Transient. |
| `LatticeWalProviderMissingException` | `InvalidOperationException` | `TreeId`, `Partition`, `ProviderKey` | A WAL partition's pinned provider key does not resolve on this silo; the partition fails closed rather than re-routing to the baseline provider. The `ILatticeAdmin` WAL move verbs also raise it, before touching any log, when a move target key (or, for `ReclaimMovedWalSourceAsync`, the source key) does not resolve on the serving silo. |
| `LatticeCursorRegistryPinExhaustedException` | `InvalidOperationException` | - | Opening a point-in-time cursor would push a saga decision registry shard the snapshot touches past `LatticeOptions.MaxPinnedSagaDecisions`; the cursor is not opened, though a snapshot spanning several shards can leave its pin on the shards that accepted it (see [Point-in-time cursors](#point-in-time-cursors)). |
| `LatticeCursorSnapshotExpiredException` | `InvalidOperationException` | - | A point-in-time cursor's registry pin expired between steps; open a fresh cursor. |
| `LatticeSnapshotReplayBudgetExceededException` | `InvalidOperationException` | - | Opening a snapshot cursor would materialise more than `LatticeOptions.MaxSnapshotReplayEntries` baseline rows on its deepest shard. |
| `LatticeSnapshotExpiredException` | `InvalidOperationException` | - | A snapshot cursor's frozen baseline can no longer be loaded; open a fresh cursor. |
| `LeafProjectionStaleException` | `InvalidOperationException` | - | A leaf cannot rebuild its projection at activation: the WAL has been trimmed past its persisted projection checkpoint and no snapshot covers the gap. Every `ProjectionRebuildPolicy` value surfaces it (no automatic recovery path is integrated), and the cost triggers - a replay gap over `MaxLeafReplayEntries` or a checkpoint older than `LeafProjectionRetention` - never raise it. Resolved by an explicit `RebuildLeafProjectionAsync`, never by a retry. See [Projection Rebuild](projection-rebuild.md). |
| `ScanPageStalledException` | `TimeoutException` | `TreeId`, `ShardIndex`, `Operation`, `Phase`, `LeavesVisited`, `TimeoutSeconds`, `LeafInFlight`, `ConsecutiveZeroProgressStalls`, `LeafStranded`, `StrandedRecoveryApplications` | One shard range-scan page fill exceeded `LatticeOptions.MaxScanPageStallDuration` with nothing it could bank: before any leaf contributed, or during a snapshot baseline capture or a bounded range delete, which never bank. A fill that had already accumulated rows returns them as a short page instead, and an aggregate walk (counts, diagnostics, storage usage) banks its partial page. The resilient read scans resume it within their stall budget; the resilient range-delete drain propagates it (see [Enumeration](#enumeration)). `LeafStranded` means the consecutive zero-progress threshold was reached, not permanent unreadability. Recovery eviction backs off and is deferred while the silo replay queue is non-empty; `StrandedRecoveryApplications` counts actual probes historically, not failed probes, and can be zero even after the threshold. Scans can still converge when pressure drains (issue #3521). |
| `ShardActivationTimeoutException` | `TimeoutException` | `TreeId`, `ShardIndex`, `TimeoutSeconds` | A shard root's activation-readiness seed exceeded `LatticeOptions.ActivationReadyTimeout`; entry points that wrap the seed retry up to three attempts before surfacing it. |
| `LatticeTransactionOutcomeUnavailableException` | `TimeoutException` | `TreeId`, `Key`, `KeyCount`, `TransactionIds` | A read's result depends on an atomic-write saga whose outcome the transaction registry could not be reached to establish. A point read raises it for its key; a multi-key read (`GetManyAsync`, the counts, key and entry enumeration) raises it, with a `null` `Key`, when a key it read carried a prepared mutation and its own `MaxScanRetries` retry is exhausted. `GetManyAsync` also raises it when its bounded decision-gated fallback loses lease, topology or registry-coverage certification, or reaches its deadline. If the registry answers that it no longer reports the outcome, the decision it has on record counts. Without one, the reads by key (`GetAsync`, `GetWithVersionAsync`, `ExistsAsync`, `GetManyAsync`), `GetOrSetAsync` and `SetIfVersionAsync` raise it for their key, and scans and counts leave the key out. Retryable; never a guessed value. See [When the registry cannot be reached](atomic-writes.md#when-the-registry-cannot-be-reached-latticetransactionoutcomeunavailableexception). |
| `LatticeLockConflictException` | `Exception` | `LockName` | `ILatticeLockGrain.RenewAsync` is presented a token that no longer holds the lock. |
| `CompensationFailedException` | `Exception` | `StepIndex` | An atomic action's compensating effect faulted after its retry budget. See [Atomic actions](atomic-action.md#when-compensation-itself-fails). |
| `AtomicActionHandlerNotRegisteredException` | `Exception` | `HandlerId` | An atomic-action plan names a custom handler id the silo never registered; handler resolution fails closed. |

## Serializable types

All serializable types - and every grain interface, including the
public `ILattice` - carry stable `[Alias]` attributes (prefixed
`ol.`) to ensure wire-format and grain-manifest compatibility across
versions. An alias must never be renamed or removed: it is part of the
public wire format.

Types marked `public (hidden)` below are annotated with
`[EditorBrowsable(EditorBrowsableState.Never)]`. They remain `public`
for Orleans code generation but are hidden from IntelliSense because
they are implementation details not intended for direct use. The
library's internal wire types (persisted grain state, scan pages,
split, count and compare-and-swap results, and similar) carry `ol.`
aliases too, and those aliases are wire-format contracts, but the
types are not part of the public surface and are not listed here.

The table lists the core wire types most callers meet; it is not
exhaustive. Every other public serializable type in this reference
(cursor pages and specs, mutation-observer and saturation-signal
payloads, orphaned-leaf reports, CRDT state and delta types, and so on)
carries an `ol.` alias too.

| Type | Alias | Visibility | Description |
|------|-------|------------|-------------|
| `HybridLogicalClock` | `ol.hlc` | public (hidden) | Hybrid logical clock for conflict-free timestamps. See [State Primitives](state-primitives.md). |
| `VersionVector` | `ol.vv` | public | Causal version vector (pointwise-max merge). |
| `SnapshotMode` | `ol.snm` | public | Enum: `Offline`, `Online`. |
| `VersionedValue` | `ol.vvl` | public (hidden) | A `byte[]` value paired with its `HybridLogicalClock` version. |
| `Versioned<T>` | `ol.ver` | public | A typed value paired with its `HybridLogicalClock` version (used by typed extensions). |
| `ShardMap` | `ol.sm` | public | Per-tree mapping from virtual shard slots to physical shard indices. |
| `RoutingInfo` | `ol.ri` | public (hidden) | Per-activation routing snapshot returned by `ILattice.GetRoutingAsync()`. |
| `LeafProjectionDigest` | `ol.lpd` | public | `readonly record struct` returned by `ILattice.GetLeafProjectionDigestAsync`. Carries the 16-byte XxHash128 hash, entry count, projection checkpoint offset (the maximum across leaves for a shard digest), and a `Version` field stamping the contribution-function shape. Digests with different `Version` values must not be byte-compared. See [Projection Rebuild](projection-rebuild.md). |
| `ProjectionRebuildPolicy` | - | public | Enum: `SnapshotThenWal` (default), `FullRebuildFromWal`, `Fail`. See [Configuration](configuration.md#projectionrebuildpolicy). |
| `TreeStorageUsageReport` | `ol.tsu` | public | `readonly record struct` returned by `ILattice.GetStorageUsageAsync`. Byte-accurate per-tree storage footprint. |
| `ClusterStorageUsageReport` | `ol.csu` | public | `readonly record struct` returned by `ILatticeAdmin.GetTotalStorageUsageAsync`. Cluster-wide storage roll-up. |
| `SplitActivityReport` | `ol.spa` | public | `readonly record struct` returned by `ILatticeAdmin.GetSplitActivityAsync`. Cluster-wide shard-migration activity (adaptive split sources and consolidation fold donors alike): `InFlight`, `ReportingTrees`, `ObservedAt`, and the `AnyInFlight` projection the autoscaling scale-in gate reads. |
| `LatticeShuttingDownException` | `ol.lsd` | public | Typed `InvalidOperationException` subclass thrown by `ILattice` operators (and the atomic-write saga coordinator) when an operation cannot complete because the owning silo's WAL writer is draining as part of host shutdown. See [Shutdown back-pressure](#shutdown-back-pressure---latticeshuttingdownexception) and [Atomic Writes](atomic-writes.md). |
| `WalPlacement` | `ol.wpl` | public | `readonly record struct` returned by `ILatticeAdmin.GetWalPlacementAsync`. A tree's durable WAL placement pin: `TreeId`, the default catalogue key (`DefaultProviderKey`), the per-partition overrides (`Partitions`), and the compare-and-swap `Version`. See [WAL Storage Providers](wal-storage-providers.md#multi-account-fan-out-named-providers-and-pinned-placement). |
| `WalPartitionPlacement` | `ol.wpe` | public | `readonly record struct` - one partition's resolved catalogue key inside a `WalPlacement` / `WalPlacementAudit` (`Partition`, `ProviderKey`, `ResolvableOnThisSilo`). |
| `WalPlacementAudit` | `ol.wpa` | public | `readonly record struct` returned by `ILatticeAdmin.AuditWalPlacementAsync`. Placement plus per-silo resolvability of every pinned key: `TreeId`, `Version`, `PartitionCount`, `Partitions`, `AllResolvableOnThisSilo`, and the serving silo's `KnownProviderKeys`. |
| `WalMovePlan` | `ol.wmp` | public | `readonly record struct` returned by `ILatticeAdmin.PlanWalMoveAsync`. Read-only dry run of a partition move: `TreeId`, `Partition`, `FromProviderKey`, `ToProviderKey`, `PlacementVersion`, `SourceLowestOffset`, `SourceHighestOffset`, `EntriesToCopy`, `TargetResolvableOnThisSilo`, and `AlreadyAtTarget`. |
| `WalMoveBatchPlan` | `ol.wbp` | public | `readonly record struct` returned by the batch `ILatticeAdmin.PlanWalMoveAsync`. Wraps one `WalMovePlan` per partition (`Moves`) plus `TreeId`, `PlacementVersion`, and `AllTargetsResolvableOnThisSilo`. |
| `WalMoveOptions` | `ol.wmo` | public | `readonly record struct` tuning a move (`QuiesceLease`, `CopyPageSize`, `VerifyAfterCopy`, `MaxConcurrentPartitionMoves`); `WalMoveOptions.Default` for the defaults. A non-positive value falls back to its default through the `EffectiveQuiesceLease` / `EffectiveCopyPageSize` / `EffectiveMaxConcurrentPartitionMoves` projections (`DefaultQuiesceLease` 30 s, `DefaultCopyPageSize` 256, `DefaultMaxConcurrentPartitionMoves` 1). |
| `WalMoveReceipt` | `ol.wmr` | public | `readonly record struct` returned by `ILatticeAdmin.ExecuteWalMoveAsync` / `ReclaimMovedWalSourceAsync`. Records the offset range copied, the new pin version, and the move `Outcome`: `TreeId`, `Partition`, `FromProviderKey`, `ToProviderKey`, `PreviousPlacementVersion`, `NewPlacementVersion`, `CopiedFromOffset`, `CopiedThroughOffset`, `SourceHighestOffset`, `TargetHighestOffset`, `SourceRetained`, and `Outcome`. |
| `WalMoveBatchReceipt` | `ol.wbr` | public | `readonly record struct` returned by the batch `ILatticeAdmin.ExecuteWalMoveAsync`. Wraps one `WalMoveReceipt` per partition (`Moves`) plus the single placement-version transition the batch applied (`PreviousPlacementVersion`, `NewPlacementVersion`), `TreeId`, and `Outcome`. |
| `WalMoveOutcome` | `ol.wmc` | public | Enum: `Moved`, `AlreadyAtTarget`, `SourceReclaimed`, `NoOp`. The terminal disposition of a move / reclaim call. |
| `LatticeSaturatedException` | `ol.lsa` | public | Typed `InvalidOperationException` subclass raised by ten seams - the WAL writer admission gate, the atomic-write saga coordinator, the snapshot-cursor open path, the per-silo replay-permit admission gate, the `SetManyAsync` shard fan-out, the `SetManyAsync` whole-call envelope, the transaction-registry row-size admission bound, the WAL path on a transient storage fault or an in-flight deadline (whose outcome is unknown), the WAL shard refusing an append before dispatch, and a shard with too many batch writes open - when an operation is refused because the tree's storage layer is back-pressured or stalled. Carries the originating `TreeId` and a `SaturationSource` naming the refusing seam. See [Saturation back-pressure](#saturation-back-pressure---latticesaturatedexception) and [WAL Saturation Signal](wal-saturation-signal.md). |
| `LatticeSaturationSource` | `ol.lso` | public | Enum: `Unspecified`, `WalAdmission`, `AtomicWriteSaga`, `SnapshotCursorOpen`, `ReplayPermitAdmission`, `SetManyFanOut`, `TxRegistryCapacity`, `SetManyEnvelope`, `WalStorageFault`, `WalShardRefusal`, `ShardBatchWrites`. Names which seam raised a `LatticeSaturatedException`, so a handler can retry the members that are safe to retry and propagate the rest. Retrying `WalAdmission` below the routing layer re-fans a batch across every shard, so the distinction is load-bearing. See [Saturation back-pressure](#saturation-back-pressure---latticesaturatedexception). |
| `LatticeQuotaExceededException` | `ol.lqe` | public | Typed `InvalidOperationException` subclass thrown when a locally-authored write call is refused because the tree reached its configured `MaxLiveKeys` / `MaxEstimatedBytes` admission cap (`Dimension` is `keys`/`bytes`, the `KeysDimension` / `BytesDimension` constants; only the write calls listed under [Admission back-pressure](#admission-back-pressure---latticequotaexceededexception) check these caps), or - with the optional tenancy add-on registered - because the acting tenant breached an aggregate ceiling (`Dimension` adds `memory`, `trees`, and the transient `ops-per-second`, the `OpsPerSecondDimension` constant; `ops-per-second` is also raised on the read surface, which charges every allowed read against the tenant's request-rate budget). Carries `TreeId`, `Dimension`, `Current`, `Limit`, and `TenantId` (empty for a per-tree cap). See [Admission back-pressure](#admission-back-pressure---latticequotaexceededexception) and [Metrics](metrics.md#per-tree-admission-control). |
| `LatticeIdempotencyKeyMismatchException` | `ol.ikm` | public | Typed `InvalidOperationException` subclass thrown by the atomic-write saga and the cross-tree transaction coordinator when a caller-supplied `operationId` is re-submitted with a different key set (or, cross-tree, a different tree set or key set) than its first submission. A deterministic caller error - distinct from a genuine server-side saga failure - so the API bindings map it to a client-error status. Carries the offending `OperationId`. See [Atomic Writes - Key-set stability](atomic-writes.md#key-set-stability). |
| `LatticeStateWriteFailedException` | `ol.swf` | public | Typed exception deriving directly from `Exception` (so it does not implement `ILatticeDomainFault`), thrown when an atomic-write saga, a cross-tree atomic-write coordinator, or a WAL materialiser pin shard fails to persist its own durable state. It replaces the storage provider's exception at the grain boundary, so a client always receives a serializable Lattice exception it can load. Carries `GrainType`, `GrainKey`, `FaultType`, and `Conflict` (`true` for a lost optimistic-concurrency check, after which a retry with the same operation id is safe). See [Exception reference](#exception-reference). |
| `LatticeCrdtShapeNotRegisteredException` | `ol.csn` | public | Typed `InvalidOperationException` subclass thrown by the leaf grain's typed CRDT apply and prepared-fold paths when an OR-Map verb targets a tree whose host never registered the `(TKey, TValue)` shape via `ISiloBuilder.AddOrMapShape<TKey, TValue>(treeName)`. A deterministic host-configuration precondition - distinct from a genuine server fault - so the API bindings map it to a client-error status (for example gRPC `FailedPrecondition`). Carries the offending `TreeId`. Closed-shape modes never raise it (they resolve through the global registry fallback). Both paths also raise it - at any mode, with an empty `TreeId` - when the leaf activation has no tree id bound, meaning a CRDT write reached a leaf the owning shard root had not yet attached; that variant names the grain, key, and mode, and is a routing/lifecycle race to retry rather than a missing registration. |
| `LatticeTenantAccessDeniedException` | `ol.tad` | public | Typed `Exception` subclass surfaced at the `ILattice` tenant-resolution boundary when the active-tenant context resolver refuses the caller's asserted active tenant - it fails validation against the caller's own membership, and an anonymous caller can never act as a tenant - or when, under an asserted tenant and outside system origin, the name is a `sys-` tree or a malformed `t/` id that belongs to no tenant. A request that asserts no active tenant resolves the reserved default tenant, whatever the caller's memberships, and is never refused here; a header value that `LatticeActiveTenantAssertion` cannot parse as a tenant id is dropped as no assertion rather than refused. Composing a tenant-scoped tree id is refused rather than silently defaulting. The `ILattice` read and write paths also raise it when an active `ITenantAdmissionController` refuses the operation (see [Exception reference](#exception-reference)). The core no-op resolver always resolves the reserved default tenant and the core admission controller is inactive, so a cluster with no tenancy add-on is unaffected. See [`Orleans.Lattice.Tenancy`](../lattice.tenancy/README.md). |
| `LatticeReservedTreeNamespaceException` | `ol.rtn` | public | Typed `InvalidOperationException` subclass thrown when a call names a tree inside a reserved, internally-composed namespace - any `ILattice` call to an internal `_lattice_` tree, and a user-origin data mutation or snapshot destination in the `sys-` namespace or a `t/` tenant namespace the caller's active tenant does not own - or, for a user-origin data mutation, the reserved all-trees authorization sentinel (see [Exception reference](#exception-reference)). A deterministic caller-side precondition rather than an authorization failure, so the API bindings map it to a client-error status (the data gRPC binding maps it to `InvalidArgument`). Carries the offending `TreeId`. |
| `LatticeTreeNotRegisteredException` | `ol.tnr` | public | Typed `KeyNotFoundException` subclass, implementing `ILatticeDomainFault`, thrown when a tree-registry verb that changes an existing tree's entry names a tree with no registry entry (never created, or purged); it refuses and creates nothing, so the API bindings report a not-found status. Carries the offending `TreeId` (see [Exception reference](#exception-reference)). |
| `LatticeWriteFencedException` | `ol.wfx` | public | Typed `InvalidOperationException` subclass thrown by the shard-root write path while the target tree is write-fenced for the duration of a cross-cluster saga (for example a restore cutover). Every write that passes a shard's per-key write gate is refused on every shard of the tree - point, batched, conditional and CRDT writes, single-key deletes, and the legs of an atomic write - so none of them can race the cutover; range deletes, bulk loads and merge applies do not consult the fence, and reads are unaffected. Transient back-pressure - the refused mutation never committed, and the fence lifts on the saga's terminal decision or once the bounded cutover deadline passes. |
| `LatticeTreeBootstrappingException` | `ol.tbf` | public | Thrown by every read of a tree whose replica is being bootstrapped from a snapshot (issue #4526): point and multi-key reads, existence checks, counts, scans, the read-modify-write verbs (`GetOrSetAsync`, conditional and predicate writes) and snapshot baseline captures. The drain applies the import row by row, so the fence keeps any reader from seeing part of it. Plain writes are not refused. Derives directly from `Exception`. Transient - it lifts when the drain completes; a failed drain keeps it up and is re-driven automatically. |
| `LatticeTreePurgeSettlingException` | `ol.tps` | public | Typed `InvalidOperationException` subclass, implementing `ILatticeDomainFault`, thrown when a write reaches a tree whose purge still holds the tree id (issue #5458). Transient - retry after about one keepalive period (one minute). |
| `LatticeWalQuiescingException` | `ol.wqx` | public | Typed `InvalidOperationException` subclass thrown by a WAL partition quiesced for an in-progress administrative placement move, so the coordinator can copy a stable log tail and flip the placement pin without racing a writer. Transient back-pressure - the refused append's entries never committed, and the fence releases within the move's quiesce lease. Self-healing: if the coordinator fails mid-move the lease expires and the next activation re-resolves placement from the durable pin. |
| `LatticeWriteRejectedException` | `ol.wrj` | public | Typed `InvalidOperationException` subclass thrown by the public `ILattice` write, CRDT, atomic, and bulk-load surface when a registered `ILatticeWriteInterceptor` **rejects** a value at the pre-commit choke point. Fail-closed: nothing is persisted before it is raised. A dead-letter decision on a single-key write does **not** raise it (the value is diverted and the caller observes normal completion); in an atomic batch both a reject and a dead-letter abort the whole batch and surface here. |
| `LatticeTreeBatch` | `ol.ltb` | public | `readonly record struct` - one tree's slice of a cross-tree atomic write (`TreeId`, `Entries`, optional `Predicate`, optional `EntryDeltas`, optional `EntryDeletes`). Deliberately **not** `[Immutable]` (mutable members). See [Cross-tree atomic writes](#cross-tree-atomic-writes). |
| `CrossTreeAtomicWriteOutcome` | `ol.cto` | public | Enum: `Committed`, `PreconditionFailed`. Terminal outcome of a cross-tree atomic write. |
| `CrossTreeInFlightObservation` | `ol.cio` | public | `readonly record struct`, `[Immutable]` - a point-in-time observation of one tree's cross-tree delegation state. `InFlightCount` (`int`): cross-tree sagas still delegating a decision on this tree. `RegistrationEpoch` (`long`): monotonically non-decreasing count of distinct cross-tree sagas that ever registered a delegation here, so comparing it across a window detects a saga that both registered and completed inside it. `UnresolvableCount` (`int`): the subset of `InFlightCount` counted only because the coordinator could not be reached, so a persistently non-zero value is a connectivity fault rather than pipelining. Zero on an observation from a node that predates the field. Consumed by the cross-tree-consistent backup fence. |

## Public but not usable

A handful of types are necessarily `public` so that Orleans can
serialize them on the `ILattice` wire surface, but they are **not
intended as direct caller dependencies**. Their shape, members, and
return values can change in any release without notice; treat them
as wire-only.

To make this contract visible in tooling, every type and member in the
table below carries `[EditorBrowsable(EditorBrowsableState.Never)]`:
the wire-only types `HybridLogicalClock`, `VersionedValue`,
`RoutingInfo`, `LatticeIdempotencyKey`, `GatedMultiReadResult`,
`RangeDeleteResult`, and `LeafKeyRange`, and the raw `ILattice` /
`TypedLatticeExtensions` members listed. IDE IntelliSense therefore
hides them from completion lists by default (the standard IntelliSense
behaviour for `EditorBrowsable(Never)`), so callers do not surface them
by accident when typing against `ILattice` or its extensions. The
attribute only hides a symbol from completion - it still compiles - so
the row here remains the contract that it is not caller surface.

The types and members in this category are:

| Symbol | Why public |
|--------|------------|
| `HybridLogicalClock` | Embedded in the wire types below; appears as the `Version` slot of `Versioned<T>` / `VersionedValue`. |
| `VersionedValue` | Return shape of `ILattice.GetWithVersionAsync` (the raw `byte[]` overload). |
| `RoutingInfo` | Return shape of `ILattice.GetRoutingAsync`, consumed by infrastructure helpers such as the streaming bulk loader. |
| `LatticeIdempotencyKey` | Token stamped via `LatticeIdempotencyContext.With(...)` to deduplicate retries; callers usually let the ambient retry policy mint and propagate it. |
| `RangeDeleteResult` | Result of the internal leaf-level range-delete call (tombstoned count, past-range flag, matched keys); public only so Orleans can serialize it. |
| `ILattice.KeysAsync` / `EntriesAsync` | Raw streaming overloads that omit the resume/reconnect handshake. Use `LatticeExtensions.ScanKeysAsync` / `ScanEntriesAsync` instead. |
| `TypedLatticeExtensions.KeysAsync<T>` / `EntriesAsync<T>` / `ValuesAsync<T>` | The typed raw streams, likewise without reconnect handling. Use `ScanKeysAsync<T>` / `ScanEntriesAsync<T>` / `ScanValuesAsync<T>` instead. |
| `ILattice.GetRoutingAsync` (both overloads) | Direct shard-addressing primitive used by infrastructure helpers. |
| `ILattice.KeysWherePredicateAsync` / `EntriesWherePredicateAsync`, the `Open*CursorWherePredicateAsync` family, `SetManyWherePredicateAsync`, `SetManyAtomicWhereAsync`, `DeleteRangeWherePredicateAsync`, and the ranged `CountAsync` | Raw primitives behind the typed predicate and aggregation surfaces; call the typed [predicate operations](#predicate-operations) instead. |
| `GatedMultiReadResult` | Return shape of `ILattice.GetManyWithGateAccountingAsync`. |
| `LeafKeyRange` | Leaf key-range bounds returned by an internal leaf-grain call; public only so Orleans can serialize it. |

`ShardMap` is also `public` (it is reachable through `RoutingInfo`)
but is not marked hidden because it has no useful caller-facing
members beyond what `RoutingInfo` already exposes; treat it as
wire-only as well.

Apart from `ILattice`, `ILatticeAdmin`, `ILatticeLockGrain` (see
[Distributed lock](distributed-lock.md)), and `IAtomicActionGrain`
(see [Atomic actions](atomic-action.md)), every other grain interface in
the assembly - for example the shard root, leaf, internal node, registry,
cursor, atomic-write saga, cross-tree transaction, compaction, snapshot,
resize, reshard, shard split and consolidation, replication apply, WAL
shard, hot-shard monitor, tree deletion / merge, leaf-cache, leaf-replay
coordinator, queue, view, stats, storage-usage, and tx-registry grains -
is declared `internal` and is not visible from
consumer assemblies at all. The C# type system enforces that boundary
at compile time.

## Tag indexes

A **tag index** associates string tags with the keys of a tree and lets
you query keys back by tag. It is built entirely on the public
`ILattice` surface: tag-membership rows live in a sibling ordinary
Lattice tree resolved as `tag-{indexName}`, each keyed
`tag \0 treeId \0 key` with a flag value. No standalone grain is
introduced.

Open an index through the injected `ILatticeTagIndexFactory` (registered by
`AddLattice`). The factory sources the membership convergence mode and the
local replica id from the host's replication configuration, so the same code
runs single-cluster (last-writer-wins) and active-active (flag-CRDT). The
subject tree supplied to `Create` stays the receiver - it supplies the tree
segment of every membership row.

```csharp verify
using Microsoft.Extensions.DependencyInjection;

// Inject ILatticeTagIndexFactory wherever you need an index; here it is resolved
// from the client's service provider for illustration.
var tagIndexFactory = client.ServiceProvider.GetRequiredService<ILatticeTagIndexFactory>();
var tagIndex = tagIndexFactory.Create(tree, "by-color");

// Per-key tag CRUD. SetAsync replaces (read-modify-write diff); AddAsync /
// RemoveAsync are additive / subtractive.
await tagIndex.Key("item:1").AddAsync(["red", "round"], cancellationToken);
_ = await tagIndex.Key("item:1").GetAsync(cancellationToken);

// Intersection (every tag) and de-duplicated union (any tag). Each query is a
// lazy IAsyncEnumerable<string> with CountAsync.
await foreach (var key in tagIndex.WithAllTags("red", "round").WithCancellation(cancellationToken))
{
    _ = key;
}
_ = await tagIndex.WithAnyTags("red", "blue").CountAsync(cancellationToken);

// Enumerate the distinct tags that currently have at least one member key.
await foreach (var tag in tagIndex.TagsAsync(cancellationToken))
{
    _ = tag;
}

// Write a value and its tags together. Eventual by default (two independent
// durable writes); .Atomic() lowers to the cross-tree atomic-write saga so the
// value and its tag rows become visible together.
await tagIndex.SetValueWithTags("item:2", "payload"u8.ToArray(), "blue")
    .Atomic()
    .CommitAsync(cancellationToken);

// On-demand reconcile removes membership rows whose key no longer exists in the
// primary tree, over an optional key range. Idempotent.
TagReconcileReport report = await tagIndex.ReconcileAsync(cancellationToken: cancellationToken);
_ = report.OrphanRowsRemoved;

// The multi-tree view spans every covered tree, yielding TaggedKey, and
// supports InTree(treeId) narrowing.
var multi = tagIndexFactory.CreateMultiTree("by-color");
await foreach (var hit in multi.WithAnyTags("red").WithCancellation(cancellationToken))
{
    _ = (hit.TreeId, hit.Key);
}
```

### Surface

| Type | Role |
|------|------|
| `ILatticeTagIndexFactory` | The injected entry point for opening a tag index (`Create(tree, indexName)` / `CreateMultiTree(indexName, allowedTrees?)`). Pre-wires the index to the host's replication configuration, so the same call runs single-cluster (last-writer-wins) and active-active (flag-CRDT). Registered as a singleton by `AddLattice`. |
| `ILatticeTagIndex` | Single-tree surface: `IndexName`, `TreeId`, `Key`, `WithAllTags`, `WithAnyTags`, `SetValueWithTags`, `TagsAsync`, `ReconcileAsync`, `MultiTree`. |
| `ILatticeKeyTags` | Per-key tag surface: `GetAsync`, `SetAsync` (replace), `AddAsync`, `RemoveAsync`. |
| `ILatticeTagQuery` | Lazy `IAsyncEnumerable<string>` of matching keys with `CountAsync`. |
| `ILatticeValueTagWrite` | Staged value+tags write: `Atomic()` / `Eventual()` / `CommitAsync()`. |
| `ILatticeMultiTreeTagIndex` | Multi-tree view: `IndexName`, `Tree(treeId)`, `WithAllTags`, `WithAnyTags`, `TagsAsync`, `CoveredTreesAsync`, `ReconcileAsync`. |
| `ILatticeMultiTreeTagQuery` | Lazy `IAsyncEnumerable<TaggedKey>` with `InTree(treeId)` narrowing and `CountAsync`. |
| `TaggedKey` | `(TreeId, Key)` pair yielded by multi-tree queries. |
| `TagReconcileReport` | Counts from a reconcile pass: `TreesCovered`, `KeysScanned`, `MembershipRowsScanned`, `OrphanRowsRemoved`; `Empty` and `Combine(other)` aggregate passes. |
| `TagConsistency` | `Eventual` (default) or `Atomic` durability coupling for `SetValueWithTags`. |
| `ILatticeReplicationContext` | Injectable replication-configuration seam (root `Orleans.Lattice` namespace). Exposes `IsReplicationEnabled`, the `LocalReplicaId`, and `ResolveMergeMode(treeId)`. The `ILatticeTagIndexFactory` captures it to select flag-CRDT membership; the core default reports replication disabled, and `AddLatticeReplication` swaps in a configured implementation sourced from `LatticeReplicationOptions`. |

### Notes

- **Producer-side acceptance.** In the default open mode a subject tree
  must already be registered - which happens on its first use, reads
  included - before its keys can be tagged; supplying a closed `allowedTrees` allowlist to
  `ILatticeTagIndexFactory.CreateMultiTree` restricts membership writes to
  the listed trees. A
  single-tree index only ever writes to its bound subject tree, so it has
  no allowlist. Acceptance is validated on the write path only - never as
  an apply-time gate.
- **Additive `SetValueWithTags`.** It associates the supplied tags with
  the key; it does not remove previously-associated tags. Use
  `Key(key).SetAsync(tags)` for replace semantics.
- **Active-active replication.** By default membership rows are
  last-writer-wins - correct and lossless for single-writer-per-key,
  add-mostly indexes, but a concurrent add/remove of the same row across
  clusters resolves by clock and can drop the add. For convergent
  membership under concurrent writes from multiple clusters, the same
  `tagIndexFactory.Create(tree, indexName)` call authors flag-CRDT
  membership: the factory captures the `ILatticeReplicationContext` seam,
  which is the single source of truth for both the membership mode
  (resolved per index tree from `LatticeReplicationOptions.ReplicatedTrees`)
  and the local replica id, so the caller never threads a `membershipMode`
  / `replicaId` pair that could drift from server config.
  Declaring the index tree (`tag-{indexName}`) under `OrFlag` (enable-wins,
  the recommended default) or `RwFlag` (remove-wins, for revocation /
  blocklist facets where a removal must win the tie) selects the mode; the
  core default seam reports replication disabled and falls back to the LWW
  path. A flag mode authors every membership, key-major mirror, and
  covered-marker row as a typed flag-CRDT delta (an enable on add, a
  disable on remove) so the shipped WAL record carries a real
  `OrFlagDelta` / `RwFlagDelta`, and every read decodes flag state so a
  disabled / tombstoned row reads as absent. The index tree
  (`tag-{indexName}`) **must** be declared with the matching
  `LatticeMergeMode` in `LatticeReplicationOptions.ReplicatedTrees`; the
  background reconciliation coordinator auto-detects the same mode
  server-side from the replication-configuration seam, so its orphan
  cleanup also authors flag disables. Under a flag mode,
  `SetValueWithTags(...).Atomic()` honours the all-or-nothing coupling
  between the value and its tag rows: the cross-tree saga stages each
  membership row with a freshly minted flag-enable delta (and stores the
  merged flag state as the row value), so the value and its membership
  rows become visible together and every other cluster converges each row
  by replaying the author's enable dot (enable-wins under `OrFlag`,
  remove-wins under `RwFlag`). The value write on the subject tree stays a
  plain last-writer-wins set. A client that opens the index itself needs the
  replication options too, as the silos do: without them it takes the index
  tree for a plain one, and its atomic writes are refused with
  `LatticeReplicationModeMismatchException`. Flag membership reads scan and decode row
  values (the LWW path scans keys only), the documented cost of convergent
  membership.
- **Reserved characters.** Neither a tag nor a tree id may contain the
  NUL (`\0`) separator. The covered-tree set surfaced by the multi-tree
  view is an over-approximating set of idempotent marker rows on the
  index tree, self-healing from a full scan when absent.
- **Query cost.** Both directions are bounded prefix scans: tag-to-keys
  (`WithAllTags` / `WithAnyTags`) over the tag-major rows, and key-to-tags
  (`Key(key).GetAsync()` / `Key(key).SetAsync(...)`) over a key-major mirror
  row maintained alongside each membership. The mirror roughly doubles
  membership write and storage cost (the usual both-directions index
  trade-off). `TagsAsync()` and `ReconcileAsync()` still scan the whole index
  tree, since enumerating every distinct tag and visiting every row are
  inherently full passes - reserve them for occasional maintenance.

### Background reconciliation

`ReconcileAsync` is also driven automatically in the background, so an index
stays clean without an operator scheduling a pass. The first time a tree is
covered by an index, a per-index coordinator (keyed by `{indexName}`, built on
the shared crash-/restart-safe coordinator machinery) registers a recurring
schedule reminder and, on each firing, runs a **digest-gated** sweep.

Orphan membership rows arise only from key deletions in a covered tree, and
every such deletion folds a tombstone into that tree's `LeafProjectionDigest`.
The sweep exploits this: it folds each covered tree's per-shard leaf-projection
digests into a fingerprint and compares it to the baseline captured at the last
successful reconcile. Trees whose fingerprint is unchanged are skipped with
digest reads only - no scans, no writes - so **a clean index incurs only
digest-probe cost**. Only trees whose digest diverged (or whose digest is
unavailable) are deep-scanned and repaired through the same `ReconcileAsync`
path, after which their baseline advances.

Gating is tree-granular rather than sub-shard: a divergent tree is reconciled in
full. The Merkle-walk machinery that would narrow a dirty tree to a key
sub-range lives in the replication package and is not referenced by the core
library, so it is intentionally not used here.

Tune reconciliation per index with `LatticeTagIndexReconciliationOptions`,
resolved via `IOptionsMonitor<LatticeTagIndexReconciliationOptions>.Get(indexName)`
(the `DefaultInterval`, `MinimumInterval`, and `DefaultChunkSize` constants
hold the defaults and the interval floor below):

| Option | Default | Meaning |
|--------|---------|---------|
| `Enabled` | `true` | Whether the background coordinator runs. Setting it `false` unregisters any existing schedule. |
| `Interval` | `1h` | Cadence between sweeps. Floored at the 1-minute Orleans reminder minimum. |
| `ChunkSize` | `16` | Covered trees probed per phase tick, bounding per-activation work. |
| `ProbeOnly` | `false` | When `true`, the sweep detects and reports dirty trees but never repairs them or advances the baseline. |

```csharp verify
siloBuilder.ConfigureLatticeTagIndexReconciliation("by-color", o =>
{
    o.Interval = TimeSpan.FromHours(6);
    o.ProbeOnly = false;
});
```

The digest probe reads each covered tree's `LeafProjectionDigest`, which
requires `LatticeOptions.MaintainProjectionDigest` (enabled by default) on the
covered trees.

## Materialised views

A **materialised view** is an asynchronous, eventually-consistent projection of a
source tree, maintained by tailing that tree's WAL. It needs a WAL-backed lattice
(`AddLattice`) and `AddLatticeViews(...)` (which folds in `AddWalCursorRegistry()`
so the view can pin the source WAL); it does **not** require the replication
package's `AddLatticeReplication` (that is only for the cross-cluster `ShipView`
mode). See [Materialised views](materialised-views.md) for the full guide and
[configuration](configuration.md#materialised-view-options) for the per-view
options. Runtime-created stateful views use a host-registered
`LatticeRuntimeViewProjectionDescriptor`; its opaque payload is capped at 64 KiB,
and activation fails closed unless the provider reconstructs the exact persisted
projection shape and version. Filter-only predicate views are captured
automatically. See the durability section of the full guide for provider examples
and legacy-registration migration.

```csharp verify
using Microsoft.Extensions.DependencyInjection;

// Delegate-backed runtime shapes use stable, host-registered provider keys.
siloBuilder.AddLatticeViews(views =>
{
    views.AddRuntimeProjectionProvider(
        "app.age-sum.v1",
        (_, context) => new LatticeViewDefinition(
            context.ViewName,
            AggregationLatticeViewProjection.Create<User>(
                AggregationKind.Sum,
                groupKeySelector: u => u.Name,
                selectorVersion: "sum-age-v1",
                valueSelector: u => u.Age)));
    views.AddRuntimeProjectionProvider(
        "app.name-trail.v1",
        (_, context) => new LatticeViewDefinition(
            context.ViewName,
            LatticeFoldProjection.Create<User, string>(
                groupKeySelector: u => u.Age.ToString(),
                initial: () => string.Empty,
                apply: (trail, key, u, hlc) => trail.Length == 0 ? u.Name : trail + "," + u.Name,
                foldVersion: "name-trail-v1")));
});

// ILatticeViewFactory is registered by AddLatticeViews; here it is resolved from
// the service provider for illustration. Prefer constructor injection in practice.
var viewFactory = client.ServiceProvider.GetRequiredService<ILatticeViewFactory>();
var people = grainFactory.GetGrain<ILattice>("people");

// Filter / re-project view.
ILatticeView adults = await viewFactory.CreateAsync(
    people,
    "adults",
    new LatticeViewDefinition("adults", new PredicateLatticeViewProjection(
        LatticePredicateTranslator.Translate<User>(u => u.Age >= 18))));

// Typed read: deserialize the view value to T (defaults to JsonLatticeSerializer<T>).
User? alice = await adults.GetAsync<User>("alice", cancellationToken);
long lag = await adults.GetLagAsync(cancellationToken);

// Read-your-write barrier, then a content digest.
await adults.WaitForSourceHeadAsync(TimeSpan.FromSeconds(5), cancellationToken);
ViewDigest digest = await adults.ComputeDigestAsync(cancellationToken);

// Aggregation view: one reduced value per group.
ILatticeView ageByName = await viewFactory.CreateAsync(
    people,
    "age-sum-by-name",
    new LatticeRuntimeViewProjectionDescriptor("app.age-sum.v1", []));

// Typed aggregate read: null means the group has no live members.
double total = await ageByName.GetAggregateDoubleAsync("Alice", cancellationToken) ?? 0;

// Folded (custom-reducer) view: a user-defined, HLC-ordered fold per group.
ILatticeView nameTrail = await viewFactory.CreateAsync(
    people,
    "name-trail-by-age",
    new LatticeRuntimeViewProjectionDescriptor("app.name-trail.v1", []));

// The accumulator is stored under the bare group key; read it with GetAsync<T>.
string? names = await nameTrail.GetAsync<string>("30", cancellationToken);
```

### Surface

| Type | Role |
|------|------|
| `AddLatticeViews(configure?)` | Silo-builder registration for the view catalog, factory, and hosted maintainer. Part of the core `Orleans.Lattice` package. Declares startup views through `LatticeViewRegistrationBuilder`: `AddView` / `AddAggregationView` / `AddFoldedView`, each with an instance or a `Func<IServiceProvider, ...>` factory overload, and `AddRuntimeProjectionProvider(providerKey, provider)` for the providers runtime-created stateful views are rebuilt from, with an `AddRuntimeProjectionProvider(providerKey, description, provider)` overload that also takes a `LatticeRuntimeViewProviderDescription` so `ILatticeTreeAdmin.ListViewProvidersAsync` can list the provider with its payload shape. |
| `ConfigureLatticeView(viewName, configure)` | Configures the named `LatticeViewOptions` instance for one view. `viewName` is required - a `null` or empty name throws, and there is no no-name overload. |
| `ILatticeViewFactory` | Injected entry point: `CreateAsync(source, viewName, definition, ct?)` persists a durable runtime registration before returning an `ILatticeView` handle; the synchronous `Create(...)` compatibility path persists and activates in the background. `CreateAsync(source, viewName, runtimeProjection, ct?)` (and its synchronous `Create` counterpart, whose default interface implementation throws `NotSupportedException`) creates a view from a `LatticeRuntimeViewProjectionDescriptor` alone; `GetAsync(viewName, ct?)` opens an existing view by name without re-supplying its source or projection; `DeleteAsync(viewName, ct?)` tears a runtime view down completely and is idempotent. Registered as a singleton by `AddLatticeViews`. |
| `ILatticeView` | The view handle: `ViewName`, `GetAsync`, `CountAsync`, `KeysAsync`, `EntriesAsync`, `GetLagAsync`, `RebuildAsync`, `ReconcileAsync`, `ComputeDigestAsync`, `WaitForSourceHlcAsync`, `WaitForSourceHeadAsync`. The raw `KeysAsync` / `EntriesAsync` streams omit reconnect handling; use `LatticeViewExtensions.ScanKeysAsync` / `ScanEntriesAsync` for long-running scans. |
| `LatticeViewExtensions` | Resilient forward view-scan wrappers over `ILatticeView`: `ScanKeysAsync(string? startInclusive, string? endExclusive, int? maxAttempts)` and `ScanEntriesAsync(...)` transparently recover from `EnumerationAbortedException` (remote enumerator reclaimed mid-walk by grain deactivation, idle expiry, or a rebuild's shadow-swap) by resuming from the successor of the last-yielded key - no gaps, no duplicates, ordering preserved. They pass `startInclusive` through unchanged so the view's reserved-floor semantics still apply, and share the `ILattice` wrappers' bounded reconnect budget (`maxAttempts`, default `LatticeExtensions.DefaultScanReconnectAttempts = 8` consecutive reopens, replenished on every yielded record, within `LatticeExtensions.DefaultScanReconnectCeiling` reopens in total). Recommended surface for long-running view scans. |
| `TypedLatticeViewExtensions` | Typed read helpers over `ILatticeView`: `GetAsync<T>` / `EntriesAsync<T>` (deserialize via `ILatticeSerializer<T>`, default `JsonLatticeSerializer<T>`), the resilient `ScanEntriesAsync<T>` (typed layer over `LatticeViewExtensions.ScanEntriesAsync`), and `GetAggregateDoubleAsync` / `GetAggregateInt64Async` (decode aggregate values via `LatticeAggregationValue`). |
| `LatticeViewDefinition` | Pairs a view name with either an `ILatticeViewProjection` (filter / re-project) or an `ILatticeAggregationProjection` (aggregation), optionally marked `Accumulative` (append-only) and carrying the `RuntimeProjection` descriptor it is persisted by; read back through `ViewName`, `Projection`, `AggregationProjection`, `Accumulative`, and `RuntimeProjection`. |
| `ILatticeViewProjection` / `PredicateLatticeViewProjection` | Filter / re-project projection: a predicate, optional value transform, and optional injective key re-map. `ProjectionVersion` is a structural hash that drives rebuild-on-change. `Create<T>(...)` builds one whose value transform runs against a deserialized `T` (defaulting to `JsonLatticeSerializer<T>`). |
| `ILatticeAggregationProjection` / `AggregationLatticeViewProjection` | Aggregation projection: an `AggregationKind`, group-key selector, selector-version tag, and the value / member selector the kind needs. `Create<T>(...)` builds one whose selectors run against a deserialized `T` (defaulting to `JsonLatticeSerializer<T>`). |
| `ILatticeFoldProjection` / `LatticeFoldProjection` | Custom-reducer aggregation projection (`AggregationKind.Fold`): a group-key selector plus a fold seed (`Initial`) and step (`Apply(accumulator, sourceKey, value, hlc)`) applied over a group's surviving members in ascending source-HLC order, re-folded on every change. `Create<TValue, TAccumulator>(...)` builds one whose delegates run against a deserialized `TValue` / `TAccumulator` (defaulting to `JsonLatticeSerializer<T>`). A `foldVersion` tag drives rebuild-on-change. |
| `AggregationKind` | `Count`, `Sum`, `Min`, `Max`, `SetUnion`, `Fold`. |
| `ViewWrite` / `ViewWriteKind` | The SPI value a projection's `Project(...)` yields against the view tree: `Upsert`, `Delete`, `RangeDelete` (a key-preserving projection's slice of an unconstrained source range delete), `RangeReconcile` (re-derive a re-keyed range from source state), or the reserved `CrdtDelta`, which no maintainer emits or applies yet. Built with `ViewWrite.Upsert` / `Delete` / `RangeDelete` / `RangeReconcile`; members `Kind`, `Key`, `EndKey`, `Value`, `ExpiresAtTicks`, `Timestamp`, and `SourceKey`. Authored only when writing a custom projection. |
| `LatticeAggregationValue` | Codec for materialised aggregate bytes: `DecodeDouble` / `EncodeDouble` (`Sum` / `Min` / `Max`) and `DecodeInt64` / `EncodeInt64` (`Count` / `SetUnion`). |
| `ViewDigest` | Order-independent content fingerprint over the materialised `(key, value)` pairs: a `Hash` and an `EntryCount`, compared with `ContentEquals`. |
| `AggregationContribution` / `AggregationContributionKind` | The SPI value an aggregation projection's `Project(...)` yields: a `Contribute` (built with `OfNumeric`, `Membership`, `SetMember`, or `Fold`) naming how a source key participates in a group, a `Retract` of a source key's prior contribution, or a `RangeReconcile`. Members: `Kind`, `GroupKey`, `SourceKey`, `Numeric`, `Member`, `Value`, `Timestamp`, and `EndKey`. Authored only when writing a custom aggregation projection. |
| `LatticeRuntimeViewProviderDescription` / `LatticeRuntimeViewProviderField` / `LatticeRuntimeViewProviderFieldKind` | What an operator is told about a described runtime-view provider (see [Materialised views](materialised-views.md)): `Description` (a one-line description; the constructor rejects a null or empty one, and two fields with the same name) and `PayloadFields`, the payload object's properties in display order - empty when the payload is free-form JSON. Each field carries `Name`, `Label`, an optional `Description`, `Required`, and a `Kind` of `Text`, `Number` or `Boolean` (the JSON value type). A described provider accepts its payload as a UTF-8 JSON object. |
| `LatticeRuntimeViewProjectionDescriptor` / `LatticeRuntimeViewProjectionContext` | A runtime view's host-registered provider key plus an opaque payload capped at `MaxPayloadBytes` (64 KiB), and the `ViewName` / `SourceTreeId` / `Payload` context a provider registered through `AddRuntimeProjectionProvider` receives when it reconstructs the view after a restart. |
| `LatticeHistoryView` / `HistoryLatticeViewProjection` / `HistoryRow` / `HistoryRowKind` | The durable per-key history view: `LatticeHistoryView.Definition(viewName, services)` builds the definition to pass to `CreateAsync` (a history view must be runtime-created so it can be deleted again), and `LatticeHistoryView.Descriptor` names the built-in runtime provider `LatticeHistoryView.ProviderKey` (`orleans.lattice.history.v1`, payload `{}`) that `AddLatticeViews` registers, so a facade or console can create one with no host code; its projection appends one `HistoryRow` (`Timestamp`, `Kind` - `Set`, `Delete`, `CrdtDelta`, or `RangeTombstone` - `SourceKey`, `OriginClusterId`, `Value`, `Delta`, `ValueHash`, `ValueLength`, `Mode`, `RetentionShape`, `EndKey`, `Principal`) per source mutation at `{sourceKey}/{encodedHlc}`. See [History views](history-views.md). |
| `ViewWriteCoalescer` / `ViewKeyCollisionDetector` | The maintainer's batch helpers: `Coalesce` keeps the highest-timestamp write per view key, and `Detect` returns the view keys a batch re-keys from two or more distinct source keys. |
| `LatticeViewOptions` | Per-view options resolved via `IOptionsMonitor<LatticeViewOptions>.Get(viewName)`. See [configuration](configuration.md#materialised-view-options). |
| `LatticeViewReplicationMode` | `DeriveLocally` (default, single-cluster / full-replication) or `ShipView` (replicate the view tree to thin consumer clusters; requires the replication package). |

### Notes

- **No replication required.** Materialised views are part of the core
  `Orleans.Lattice` package. A `DeriveLocally` view is fully local: it tails the
  source WAL through the core commit-log reader registered by `AddLattice`, and a
  single-cluster host never references `Orleans.Lattice.Replication` at all. Only
  the cross-cluster `ShipView` mode pulls in the replication package (its
  `AddLatticeReplication` ships the view tree to consumer clusters and registers
  the startup mode validator).
- **Reminders.** The maintainer registers a keepalive reminder, so a reminder
  provider must be configured on the silo.
- **Read a view by name.** Reading needs neither the source tree nor the
  projection: call `ILatticeViewFactory.GetAsync(viewName)` to open an existing
  view (returns `null` when the view is not registered). The returned
  `ILatticeView` re-resolves the maintainer's active generation on every read, so
  a rebuild that swaps the live view tree underneath you is handled for you.
  (Reads and writes issued against a raw `ILattice` grain bound to a fixed
  `view-{name}` id are rejected - see the next note.)
- **Views are read-only, and the backing tree is private.** The `view-{name}` tree
  is derived state owned by the maintainer; the public `ILattice` surface rejects
  **both** direct writes **and** direct content reads to any `view-*` tree with
  `InvalidOperationException` (a rebuild can swap the active generation underneath a
  raw bind, so a direct read could observe a stale or empty generation). Read
  through the `ILatticeView` handle instead, and write to the source tree to change
  a view's contents. `view-` is therefore a reserved tree-name prefix for
  directly-writable trees. The read-only state API inspection surface
  (`GetTreeStructureAsync`, `ScanEntriesAsync`, `GetEntryAsync`,
  `GetEntryHistoryAsync`) does expose a view's active generation read-only - so the
  Explorer can inspect a view's data, topology, and history - while system-tree
  (`_lattice_*`) ids stay hidden and view writes stay rejected.
- **Source deletion is guarded.** A source tree that still has one or more
  materialised views cannot be deleted: `DeleteTreeAsync` throws
  `InvalidOperationException` naming the dependent view(s). Tear the view(s) down
  first via `ILatticeViewFactory.DeleteAsync`, then delete the source.
- **Plain values only.** A view does not follow changes of counters, sets and maps:
  it is right only after a rebuild. See
  [Counters, sets and maps](materialised-views.md#counters-sets-and-maps).
- **No view-on-view.** A view's source must be a directly-writable tree, not
  another view. `Create` and the startup `AddView` / `AddAggregationView` /
  `AddFoldedView` builders reject a `view-*` source with `InvalidOperationException`.
- **Atomic visibility.** A source atomic write (single-tree or cross-tree) is
  surfaced atomically in the derived views; see
  [Materialised views](materialised-views.md#atomic-write-visibility).
- **Resilient view scans.** `ILatticeView.KeysAsync` / `EntriesAsync` are raw
  streams with no reconnect handling - a rebuild's shadow-swap, grain
  deactivation, or idle-expiry can abort the remote enumerator mid-walk with
  `Orleans.Runtime.EnumerationAbortedException`. For long-running scans use the
  `LatticeViewExtensions.ScanKeysAsync` / `ScanEntriesAsync` wrappers (and the
  typed `TypedLatticeViewExtensions.ScanEntriesAsync<T>`), which transparently
  reconnect - resuming from the successor of the last-yielded key so the stream
  has no gaps or duplicates and preserves ordering, the range bounds, the view's
  reserved floor, and cancellation. They mirror the `ILattice`
  `ScanKeysAsync` / `ScanEntriesAsync` wrappers and share their bounded
  reconnect budget (`maxAttempts`, default `8` consecutive reopens, replenished
  on every yielded record, within 1024 reopens in total).
- **Runtime-view durability.** `CreateAsync` returns after the runtime registration
  is durable. Filter-only predicates are encoded automatically; other stateful or
  delegate-backed projections require a host-registered provider descriptor, and
  activation fails closed unless it reconstructs the exact persisted shape and
  version. `DeleteAsync` rejects a startup-declared view (the declaration would
  re-create it); see
  [Materialised views](materialised-views.md#deleting-a-view).

