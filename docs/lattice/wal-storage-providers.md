---
agent_spec: "docs/agents/deployment.yaml"
---

# WAL Storage Providers

The write-ahead log (WAL) is the per-WAL-partition, durable, ordered record of every committed mutation. `IWalStorageProvider` is the pluggable seam that lets a host swap the WAL's underlying storage backend - in-memory for tests and single-process samples, a local disk file for a durable deployment with no cloud dependency, Azure Table Storage for cross-region replicated production deployments, or a custom backend - without touching the rest of the commit-log pipeline.

## Contract

`IWalStorageProvider` lives in `Orleans.Lattice` (core). Implementations are provider-agnostic; they see only `(treeId, shardIndex, WalEntry)` triples (`shardIndex` is the compatibility name for the WAL partition index) and must satisfy five invariants:

| Invariant | Meaning |
|---|---|
| **All-or-nothing append** | `AppendBatchAsync` (and its zero-copy `AppendEncodedBatchAsync` overload) is atomic per call. Either every entry in the supplied list is durably persisted before the returned task completes, or none of them are. A backend that cannot satisfy this for a particular batch (e.g. a multi-partition write on a backend without cross-partition transactions) must reject the batch at validation time rather than silently fragmenting it. A backend that caps the entries in one call advertises the cap through `MaxAppendBatchEntries` (the Azure Table provider: 100), and the partition-move copy chunks to it. A backend that publishes a returned append to readers later than it counts it in `GetHighestOffsetAsync` overrides `WaitForAppendVisibilityAsync` to wait for that publication (the Azure Table provider: until the batch's manifest commit lands), so a partition move copies a tail it can read. A backend whose store has transient faults (timeouts, throttling, a temporarily unavailable server) classifies them through `IsTransientAppendFault`, so callers receive a backend-neutral `LatticeSaturatedException` for them (see *Transient append faults* below). |
| **Dense offsets** | Caller-assigned offsets are strictly ascending and gap-free within one append call - so a batch cannot run past `long.MaxValue`, and every shipped provider rejects one that would - and dense in aggregate across calls in normal operation. With `WalMaxPendingBatches` above one, a WAL partition's concurrent batches can arrive out of order, and a failed flush can leave a permanent gap, so an implementation must reject overlap with any already-persisted offset and must not assume contiguity with its persisted tail. Implementations must preserve offsets verbatim so `GetHighestOffsetAsync` on activation always returns a value exactly one less than the next offset the caller will assign. |
| **Read order** | `ReadAsync` yields entries with `Offset` strictly greater than `fromOffsetExclusive`, in ascending offset order, capped at `maxEntries`. Pass `-1` to read from the start. |
| **Trim is idempotent** | `TrimAsync` removes every entry with offset `<= throughOffsetInclusive`. Trimming through an offset that has already been trimmed is a no-op. Trimming through an offset that does not yet exist is permitted, but whether the trim point is kept for a future append is provider-specific: the file provider records it and reports it through `GetHighestOffsetAsync`, while the in-memory and Azure Table providers do not (see *A partition with no live entries* below). The persisted head sentinel is never rolled back. |
| **Lowest-offset query** | `GetLowestOffsetAsync` returns the lowest still-persisted offset, or `-1` for an empty / fully-trimmed WAL partition. Together with `GetHighestOffsetAsync` it lets a caller compute the live entry count (`highest - lowest + 1`) without scanning the log, so trim-aware diagnostics observe the persisted footprint rather than the monotonically-growing offset counter. |
| **Trim watermark** | `GetTrimWatermarkAsync` returns the highest offset any `TrimAsync` has trimmed through (`-1` when none), or `null` when the provider keeps none, which is the default. A provider that returns one persists it **before** a trim deletes anything, never returns an entry at or below it from `ReadAsync`, and never reports one from `GetLowestOffsetAsync`. Offsets are not dense - a flush abandoned at its deadline that never lands leaves a hole - and the watermark is what tells a hole above a trim point from the trim (issue #4621). Only `TrimAsync` may move it: the caller keeps the answer in memory until it trims again (issue #7058). A provider that returns `null` keeps readers on the conservative rule that treats any jump in offsets as a trim. The in-memory, file and Azure Table providers all keep one. `RefreshTrimWatermarkAsync` answers the same question re-derived from storage alone: a provider that caches the watermark to clamp its reads replaces the cached value instead of keeping the larger one. The default delegates to `GetTrimWatermarkAsync`; the WAL subscriber and the replication shipper call it when a read jumps a range that was not trimmed, and the subscriber also when a partition keeps reading empty under a waiting head (issue #6036). |

### Transient append faults

The WAL shard asks the provider whether a fault an append raised is transient (issue #6863). A fault the provider classifies as transient reaches every write that flush failed, and every append refused while the shard resyncs, as a `LatticeSaturatedException` whose `SaturationSource` is `LatticeSaturationSource.WalStorageFault`, with the provider's exception as `InnerException`; a caller then handles a storage stall the same way on every backend, without parsing the backend's error codes. The write's outcome is unknown - a request that timed out may still commit - so the caller backs off and retries an idempotent write (see [Saturation back-pressure](api.md#saturation-back-pressure---latticesaturatedexception)). A fault the provider does not classify reaches the caller unchanged, and the shard's own recovery (the sticky failure, the resync from the store, any unknown-outcome fence) is the same either way.

The default answers `false`, so the in-memory and file providers, and a third-party provider that does not override the method, surface their faults as before. An override answers from the exception alone, without I/O, never throws for a non-null fault, and never classifies a cancellation the caller asked for as transient. The Azure Table provider classifies its timeouts, its `408`, `429` and `5xx` answers (including the `OperationTimedOut` and `ServerBusy` table error codes), transport failures, and its own retryable refusals (the [#5810](https://github.com/NSTA1/Orleans.Lattice/issues/5810) phase-2 commit refusal and the [#6689](https://github.com/NSTA1/Orleans.Lattice/issues/6689) conflict refusals) as transient.

The contract:

```text
Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken);
Task AppendEncodedBatchAsync(string treeId, int shardIndex, ReadOnlyMemory<ArraySegment<byte>> encodedEntries, ReadOnlyMemory<long> offsets, IWalRecordEncoder encoder, CancellationToken cancellationToken);
int MaxAppendBatchEntries { get; } // optional, default int.MaxValue (no per-call cap)
int TrimStepEntries { get; } // optional, default int.MaxValue (one TrimAsync call per pass); see Trimming in steps below
bool IsRemote { get; } // optional, default false; sizes the auto WAL replay ceiling (32 when true)
bool IsTransientAppendFault(Exception fault); // optional, default false; see Transient append faults below
Task WaitForAppendVisibilityAsync(string treeId, int shardIndex, CancellationToken cancellationToken); // optional, default completes at once
IAsyncEnumerable<WalEntry> ReadAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken cancellationToken);
Task<WalShardEncodedPage> ReadEncodedAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, IWalRecordEncoder encoder, CancellationToken cancellationToken); // optional, default drains ReadAsync and re-encodes
IAsyncEnumerable<WalEntry> ReadFilteredAsync(string treeId, int shardIndex, long fromOffsetExclusive, long toOffsetInclusive, int maxEntries, WalKeyFilter filter, CancellationToken cancellationToken); // optional, default drains ReadAsync and filters
Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken);
Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken);
Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken);
Task<long?> GetTrimWatermarkAsync(string treeId, int shardIndex, CancellationToken cancellationToken); // optional, default null (no watermark kept)
Task<long?> RefreshTrimWatermarkAsync(string treeId, int shardIndex, CancellationToken cancellationToken); // optional, default delegates to GetTrimWatermarkAsync
Task EvaluateCompactionAsync(string treeId, int shardIndex, CancellationToken cancellationToken); // optional, default no-op
Task ReconcileAsync(string treeId, int shardIndex, CancellationToken cancellationToken); // optional, default no-op
Task<long> GetRetainedByteSizeAsync(string treeId, int shardIndex, CancellationToken cancellationToken); // optional, default -1 (unsupported)
Task<long> GetPhysicalByteSizeAsync(string treeId, int shardIndex, CancellationToken cancellationToken); // optional, default -1 (unsupported)
```

### Reclamation without a trim (`EvaluateCompactionAsync`)

`EvaluateCompactionAsync` asks a provider to decide whether a WAL partition is due for physical reclamation, and to perform it if its own policy says so. The WAL GC calls it wherever a pass ends without invoking `TrimAsync` for a partition: when that partition's scan released nothing, and - because the collector can also return before the per-partition scan begins at all - when the tree holds no usable trim predicate on any partition and no TTL is configured, or when the pass could not read the durable pin and offset census at all and so fails closed, TTL included (see [Predicate](wal.md#predicate)). The second case is the state an unusable durable materialiser pin produces, it can persist indefinitely, and it is distinguishable in telemetry because such a pass reports no trim-stop series at all rather than a zero one.

It exists because trimming and reclamation are separable concerns that a log-structured backend can accidentally weld together. Trimming decides which *live* entries may be released and is gated by consumers that have not yet applied them; reclamation returns space belonging to entries that are *already* trimmed and that nothing references. A provider that reclaims only as a side effect of being trimmed cannot reclaim at all while the retention floor is held - and a held floor is precisely the state in which the backlog is largest. Issue #3207 measured that shape: a partition whose scan stopped on the offset floor at its **first** entry was never evaluated against any compaction threshold, at any dead ratio, for as long as the stop persisted, so no value of any compaction option could reach it. The same issue measured the stronger form of the shape on a tree whose pins had become unusable: the collector returned before the scan, so not even the stop was recorded.

The call carries no watermark and must not move one. It is not a trim, it grants no additional release, and the partition's **logical** contents must be identical either side of it: the offsets `ReadAsync`, `GetLowestOffsetAsync`, and `GetHighestOffsetAsync` report are unchanged whether or not a compaction ran. Whether anything happens is entirely the provider's decision, taken against the same policy - and reported through the same `orleans.lattice.wal.compactions` arms - as the evaluation `TrimAsync` already performs.

The default interface implementation is a no-op. That is correct rather than an omission for a backend whose trim deletes its storage outright: deletion *is* reclamation for the in-memory and Azure Table providers, so no dead bytes exist and there is nothing to evaluate. Only a backend that reclaims by rewriting - the file provider - overrides it.

Because the evaluation is threshold-gated it is self-limiting, and so needs no frequency bound of its own: a compaction zeroes the partition's dead bytes, after which every further evaluation returns at the minimum-dead floor until new trims accumulate, and an evaluation that declines rewrites nothing.

### Trimming in steps (`TrimStepEntries`)

A garbage-collection pass reads how far every leaf has applied the log once, at its start, and over a backlog it can run for minutes. A leaf created meanwhile, for example when a shard splits, is not in what it read. Before each `TrimAsync` call the pass therefore asks again for the leaves that are new, and trims no further than they allow. A new leaf without a position yet keeps its partition for this pass; the next pass starts with that partition.

`TrimStepEntries` is the most entries one `TrimAsync` call should cover, so that the question is asked often enough. Return a bound when a trim takes longer the more entries it deletes: the Azure Table provider returns `1000`. Below the bound the pass picks the size itself: it starts with 100 entries and aims at calls of about a second. The default, `int.MaxValue`, makes the whole trim one call. It suits a store that trims by writing one mark, such as the in-memory and file providers, and a provider that does not implement the member is trimmed as before.

**What remains.** A leaf that is created, reads the log and stores a position, all while one call runs, can still be passed. Measured against a local Azurite on a busy machine, one call took 0.2 to 0.7 seconds at the median and 2 seconds at most, for appends of 1, 10 and 100 entries; real Azure Table Storage has not been measured. Before issue [#7008](https://github.com/NSTA1/Orleans.Lattice/issues/7008) was fixed the same window was the whole pass. No row of such a leaf is lost, because its rows are appended after its creation, but its checkpoint cannot advance and it can refuse to open again with `LeafProjectionStaleException` until an operator rebuilds it. During a rolling upgrade the passes of a silo on an older release still run without asking.

### Activation-time recovery (`ReconcileAsync`)

`ReconcileAsync` is the optional activation-time recovery seam for providers whose commit protocol can leave the durable state inconsistent across crash boundaries. The WAL grain calls it in `OnActivateAsync` before reading the highest offset, so the activation hook runs while the grain is quiescent. It also calls it from the post-failure resync after a flush fails, when the grain's own flush chain has drained but the provider may still hold work the grain has already been told about (for example a pipelined phase-2 commit), so an override must tolerate writes to the same partition that are still settling - the Azure Tables provider waits them out before scanning, including a phase-2 transaction it abandoned on its commit deadline, which can still land after its callers were faulted, and its `GetHighestOffsetAsync` waits for those too, so the resync never resumes the producer beneath rows such a transaction then writes. The default interface implementation is a no-op, suitable for backends whose append is atomic in a single operation (`InMemoryWalStorageProvider` inherits the default). The Azure Tables provider overrides it to repair phase-1/phase-2 orphans (see [Recovery](../lattice.storage.azuretable/architecture.md#recovery) in the Azure Table WAL docs).

### Zero-copy append (`AppendEncodedBatchAsync`)

The WAL grain encodes each captured `WalRecord` exactly once via the configured `IWalRecordEncoder` at append time and tracks that encoded length against `LatticeOptions.WalMaxBatchBytes`. On flush it hands the **same** payload bytes to the provider through `AppendEncodedBatchAsync`, so backends that natively store binary blobs (`AzureTableWalStorageProvider`, file-backed providers) avoid the second encode that the legacy `AppendBatchAsync` shape forced on them.

`IWalStorageProvider.AppendEncodedBatchAsync` ships with a **default interface implementation** that decodes each segment through the supplied `IWalRecordEncoder.Decode(ReadOnlySpan<byte>)` back into a `WalEntry` and delegates to `AppendBatchAsync`. Third-party providers that have not been recompiled against the zero-copy overload therefore keep working unchanged; providers that want the fast path override `AppendEncodedBatchAsync` and skip the round-trip.

The default encoder, `OrleansBinaryWalRecordEncoder`, wraps the canonical `Serializer<WalRecord>` from `Orleans.Serialization`; hosts that wish to substitute a different wire format register their own `IWalRecordEncoder` singleton before `AddLattice` (the default registration uses `TryAddSingleton`).

`ReadEncodedAsync` is the read-side mirror of that seam: it returns the same entries `ReadAsync` would yield, as pre-encoded byte segments rather than materialised `WalEntry` values. The WAL grain's encoded read path and the partition-move copy use it. The default interface implementation drains `ReadAsync` and re-encodes each entry through the supplied encoder, so a provider that has not overridden it keeps working; a provider that stores the encoded bytes natively overrides it to return them verbatim.

A `WalEntry` pairs the `LatticeMutation` with its dense per-partition offset:

```csharp verify
var entry = new WalEntry
{
    Offset = 0L,
    Mutation = new LatticeMutation
    {
        TreeId = "tree",
        Kind = MutationKind.Set,
        Key = "k",
        Value = new byte[] { 1 },
        Timestamp = default,
        OriginClusterId = "site-a",
    },
};
```

### Filtered replay read (`ReadFilteredAsync`)

A WAL partition is shared by every leaf whose keys hash to it, but a leaf replaying the partition on activation applies only the records it owns. `ReadFilteredAsync` lets that replay hand its ownership to the provider as a `WalKeyFilter`, so a provider that can tell a record's key without decoding the record skips the records the leaf would discard (issue #3565). Before it existed, a leaf replaying a busy shared partition decoded every other leaf's value bytes only to drop them.

The read examines the entries of the window `(fromOffsetExclusive, toOffsetInclusive]` in ascending offset order, at most `maxEntries` of them, and yields:

- every examined entry the filter does not exclude, in full;
- no excluded entry, except that when the **last entry examined** is excluded it is yielded *routing-only*: its offset, `Kind`, and `Key` exact, and every other field default.

The trailing routing-only entry keeps the paging contract intact. A reader continues from the last offset it received, so a window holding only other leaves' records would otherwise look empty and end the replay early. With it, an empty enumeration still means the window holds no entry, exactly as for `ReadAsync`. `maxEntries` bounds the entries **examined**, not the entries yielded, so one read costs the same however little of its window the reader owns.

A `WalKeyFilter` has two axes, and a key must satisfy both to be owned: a half-open key range, where `null` means no bound, and optionally the slots of one shard under a `ShardMap`. Only key-scoped records can be excluded - a record that is not about a single key is always delivered - and the default filter excludes nothing.

```csharp verify
// Owns [m, n): "mango" is owned, and a write to "zebra" is excluded.
var byRange = new WalKeyFilter("m", "n");
var ownsMango = byRange.Owns("mango");
var skipsZebra = byRange.Excludes(MutationKind.Set, "zebra");

// Owns [m, n), narrowed to the keys the shard map routes to shard 1.
var byRangeAndShard = new WalKeyFilter("m", "n", ShardMap.CreateDefault(64, 4), 1);
```

The default interface implementation drains `ReadAsync` and applies the same rule to the decoded entries. It returns the same entries, so a provider that has not overridden it keeps working, but it pays the full decode the seam exists to avoid. With an unbounded filter (`WalKeyFilter.IsUnbounded`) the result equals `ReadAsync` over the window. Each shipped provider overrides it; see the provider catalogue below.

### Byte accounting (`GetRetainedByteSizeAsync`, `GetPhysicalByteSizeAsync`)

Two optional members let a provider report its size without scanning the log. `GetRetainedByteSizeAsync` returns the retained **payload** bytes of a WAL partition's live entries - the logical WAL size, excluding per-row framing and bytes already trimmed but not yet reclaimed. `GetPhysicalByteSizeAsync` returns every byte the backend physically holds for the WAL partition, framing and dead bytes included, which is the figure that bounds disk. Both default to `-1`, meaning "byte accounting unsupported": the storage-usage aggregator then reports the affected surface as partial rather than as a wrong zero, and a caller that wants occupancy falls back to the retained figure when the physical one is unsupported. The WAL garbage collector samples them for the advisory byte ceiling ([`WalMaxRetainedBytes`](configuration.md#walmaxretainedbytes)) and for the durability hold ([`WalDurabilityHoldCeilingBytes`](configuration.md#waldurabilityholdceilingbytes)), and the hold declines to engage on a provider that reports no bytes. Providers must answer from a running counter or a bounded metadata read, never by scanning the log.

## Registering a provider

Hosts wire a provider into the silo via `ISiloBuilder.AddWalStorage`. The default registration if no explicit provider is supplied is `InMemoryWalStorageProvider`. The extension takes a `Func<IServiceProvider, IWalStorageProvider>` factory so the provider can resolve its own dependencies from DI:

```csharp verify
siloBuilder.AddWalStorage(sp => new InMemoryWalStorageProvider());
```

`AddWalStorage` has **two different registration semantics depending on the overload**, and the difference is load-bearing because `AddLattice` self-registers the in-memory baseline as part of its own setup:

| Overload | Registration | Wins against |
|---|---|---|
| `AddWalStorage()` (no factory) | `TryAddSingleton` - first registration wins | nothing (only installs if no provider is registered yet) |
| `AddWalStorage(factory)` | `Services.Replace` - last call wins | the in-memory baseline, any prior factory |

Net effect: a host-supplied factory is **order-independent** with respect to `AddLattice`. `siloBuilder.AddLattice(...)` followed by `siloBuilder.AddAzureTableWalStorage(...)` produces the same effective registration as the reverse order - the Azure factory wins either way. Calling `AddWalStorage(factory)` (or one of the package-level overloads that wraps it, such as `AddAzureTableWalStorage`) multiple times follows last-call-wins.

This contract was tightened to fix a silent-drop bug: previously both branches used `TryAddSingleton`, so a host that called `AddLattice` before `AddAzureTableWalStorage` would silently end up on the in-memory baseline because `AddLattice`'s own `AddWalStorage()` call had already won the `TryAdd` race.

`LatticeOptions.WalStorageProvider` is the core per-tree override: an optional `Func<string, IWalStorageProvider>` that receives the tree id and, when it returns a provider, is used for that tree instead of the baseline (default: `null`, so every tree uses the baseline). It applies only to partitions whose placement resolves to the reserved `default` key - a partition pinned to a named key (see below) always resolves through the provider catalogue - and, being one choice per tree, it cannot spread a tree's partitions across accounts. The replication package's `LatticeReplicationOptions.WalStorageProvider` is copied into it when the core option is unset.

For production deployments, the canonical durable WAL backend is the Azure Table Storage provider in the optional `Orleans.Lattice.Storage.AzureTable` package - register it with `AddAzureTableWalStorage` so the commit log survives silo restarts. See [Orleans.Lattice.Storage.AzureTable](../lattice.storage.azuretable/README.md) for its setup, configuration, and operations guide. For a durable WAL with no cloud dependency, the optional `Orleans.Lattice.Storage.File` package persists it to local disk - register it with `AddFileWalStorage`; see [Orleans.Lattice.Storage.File](../lattice.storage.file/README.md).

## Multi-account fan-out: named providers and pinned placement

A single storage account has a throughput ceiling (Azure Table tops out around 22-24 ke/s per account). A tree whose write rate exceeds one account's ceiling needs its WAL partitions spread across **several** accounts. The seam for that is a per-silo **provider catalogue** keyed by string, plus a per-tree **placement pin** that maps each WAL partition to a catalogue key. The pin is durable cluster state; a partition's placement only ever changes through the managed `ILatticeAdmin` move surface, never as a side effect of a config edit. An online resize carries the pin to the copy it builds, so a moved partition stays on its account through the resize and after the alias swap (issue [#6807](https://github.com/NSTA1/Orleans.Lattice/issues/6807)); the moves it carries are complete, so their reclaim fences are not copied.

### Naming providers in the catalogue

`AddWalStorage(factory)` still registers the **baseline** provider under the reserved key `default`. Register every *additional* backend under a distinct key with `AddLatticeWalStorageProvider`:

```csharp verify
siloBuilder.AddWalStorage(sp => new InMemoryWalStorageProvider());
siloBuilder.AddLatticeWalStorageProvider("table-account-b", sp => new InMemoryWalStorageProvider());
siloBuilder.AddLatticeWalStorageProvider("table-account-c", sp => new InMemoryWalStorageProvider());
```

**Cluster contract.** Every silo must register an identical key set. A partition pinned to a key a given silo did not register **fails closed** on that silo (`LatticeWalProviderMissingException`) rather than silently falling back to the baseline. The reserved key `default` cannot be registered through `AddLatticeWalStorageProvider` - it always names the `AddWalStorage` baseline. Re-registering a key is last-call-wins.

Hosts that never call `AddLatticeWalStorageProvider` are unaffected: every tree's pin defaults to `default`, so the resolution path is identical to the pre-placement behaviour.

### Inspecting placement

`ILatticeAdmin` is the cluster-wide administrative singleton; resolve it with `grainFactory.GetGrain<ILatticeAdmin>("_lattice_admin")`. `GetWalPlacementAsync` returns the durable pin (the default key plus any per-partition overrides and the pin's CAS version). `AuditWalPlacementAsync` additionally reports, for the silo that serves the call, whether every pinned key is resolvable there - the cheapest way to catch a missing-key misconfiguration before it fails a partition closed:

```csharp verify
var admin = grainFactory.GetGrain<ILatticeAdmin>("_lattice_admin");
WalPlacement placement = await admin.GetWalPlacementAsync("orders", cancellationToken);
WalPlacementAudit audit = await admin.AuditWalPlacementAsync("orders", cancellationToken);
if (!audit.AllResolvableOnThisSilo)
{
    // One or more partitions are pinned to a key this silo did not register.
}
```

### Moving a partition to another account

Moving a partition is a two-call workflow: `PlanWalMoveAsync` is a read-only dry run that reports what a move would copy (offset range, entry count, whether the target is already current, whether the target key resolves on the serving silo); `ExecuteWalMoveAsync` performs the move:

```csharp verify
var admin = grainFactory.GetGrain<ILatticeAdmin>("_lattice_admin");
WalMovePlan plan = await admin.PlanWalMoveAsync("orders", partition: 0, "table-account-b", cancellationToken);
WalMoveReceipt receipt = await admin.ExecuteWalMoveAsync(
    "orders", partition: 0, "table-account-b", WalMoveOptions.Default, cancellationToken);
```

`ExecuteWalMoveAsync` runs a copy-quiesce-cutover saga: it copies the retained entry range to the target provider **preserving every offset** while the partition still accepts appends, fences the partition's WAL grain (briefly refusing appends) and copies the rest, re-converges on any entries that landed during the copy, flips the durable pin under a compare-and-swap, then forces the WAL grain to deactivate so its next activation - on any silo - reads the new pin and binds the new provider. Appends resume against the target with no offset discontinuity. The move is **non-destructive**: the source's entries are retained (`receipt.SourceRetained == true`) so the operation is recoverable.

**The fence is durable** (issue [#4525](https://github.com/NSTA1/Orleans.Lattice/issues/4525)). Before it quiesces anything, the move records a fence for the partition in the placement pin, beside the placement itself. The in-memory fence a quiesce raises dies with its activation, but the record does not: if the fenced WAL grain is lost mid-move (its silo dies, or it is deactivated), the activation that replaces it reads the record and comes up fenced too, refusing appends with `LatticeWalQuiescingException` instead of acknowledging one the copy never saw. The move renews the fence before every convergence re-quiesce, and the flip's compare-and-swap requires the partition to still carry the move's own fence and clears it in the same write. A move that aborts releases its fence before it releases the source.

Nothing waits on a dead move coordinator. Once `QuiesceLease` has passed, the next activation of the source releases the fence and serves appends again. That release makes the abandoned move's flip impossible, so a coordinator that was only slow, and resumes after its lease lapsed, fails with `InvalidOperationException` and leaves the source live; re-execute the move, which resumes the copy. Two further checks guard the cutover: the move re-reads the source's durable tail just before the flip and aborts if it has passed the quiesced tail, and a quiesce reports the source as not yet stable, which aborts the move rather than copying a tail that is still growing, while any provider call that may still land is outstanding: appends its drain budget (`WalDrainBudget`) force-faulted, and any flush abandoned at its deadline, including one abandoned by an earlier activation of the same WAL grain in the same process (issue [#4699](https://github.com/NSTA1/Orleans.Lattice/issues/4699)). Without that last case a reactivated source would report a stable tail while its predecessor's call could still land under the copy, leaving an entry on the source that the target never holds.

> **Finish a rolling upgrade before you move a partition.** The durable fence protects a move only when every silo understands it. A silo built before it (before issue #4525 was fixed) activates the source WAL grain without reading the fence, and a coordinator built before it flips without checking the fence. Either silo reopens the window in which an acknowledged append is lost. Older silos read a fenced pin without error and ignore the fence. If the registry singleton is hosted on an older silo, any registry write it makes drops the fence; the move then fails closed, because its renewal or its flip finds the fence gone. Start a WAL move only once every silo in the cluster runs a fence-aware build.

`WalMoveOptions.Default` (a 30-second quiesce lease, 256-entry copy pages, and post-copy verification on) is fine for most moves. The copy page size is independent of the target's per-call append cap: each page is written to the target as appends of at most the target's `MaxAppendBatchEntries` (100 for the Azure Table provider), each one all-or-nothing, so an interrupted copy resumes past exactly the appends that landed. What the resume relies on is checked first: see [A target that already holds records](#a-target-that-already-holds-records). To tune `QuiesceLease` or `CopyPageSize` for a large partition, start from it - `WalMoveOptions.Default with { CopyPageSize = 1024 }` - rather than from `new WalMoveOptions { ... }`: an unset lease, page size or batch concurrency falls back to its default, but `VerifyAfterCopy` is a plain `bool` that such an initializer leaves `false`, which skips the check that the target tail matches the copied source range before the pin flips. Independently of that setting, a copy that cannot read the source up to the tail it quiesced aborts before the flip, so switching verification off never cuts over onto a target missing the end of the source.

### A target that already holds records

A target holds records when an earlier attempt was interrupted, or when the partition lived there before. The copy resumes above the highest offset the target holds, so before it copies anything the move:

1. runs the target provider's `ReconcileAsync`, which settles what an interrupted append left there;
2. compares every record the target holds from the source's lowest offset upward with the source's, by offset and content;
3. trims the target below the source's lowest offset.

If the target holds a different record, one the source does not have, or lacks one below its highest offset, the move fails with `InvalidOperationException` that names the offset. The pin is not flipped and the source stays live. Such a record can be a write that failed while the partition lived on that provider: its caller got an error, the source has since given the offset to another write, and before issue [#7017](https://github.com/NSTA1/Orleans.Lattice/issues/7017) was fixed the move did not notice. To go on, move to a different provider key. To use the same target, discard its copy with `ReclaimMovedWalSourceAsync` for that key and move again once the partition's retained range starts above the target's highest offset. The check runs whatever `VerifyAfterCopy` says, and it reads the compared range from both providers, so moving back to a provider that kept its copy reads that copy once.

Comparing a long copy takes long, so most of it is done before the move fences the source, while the partition still accepts appends. That part only reads, and a tracked move reports it as `Verifying`. With the source fenced, the move compares only what the target holds above it, and a repeated attempt does not compare again what an earlier attempt compared or copied.
The copy works the same way. While the source still accepts appends, the move copies in rounds, each as far as every append below has ended, until less than one copy page is left or the writers keep up with it. Then it fences the source, compares and copies the rest, and flips the pin. So the time the partition refuses appends depends on how fast it is written, not on how long its log is. A WAL grain on a silo of an earlier release does not support this; its log is then copied with the source fenced.

### Reverting and reclaiming

Because a move only rewrites the pin, **reverting is just another move** back to the original key - the source still holds every entry it had, so the reverse move copies only what was written since and flips the pin back:

```csharp verify
var admin = grainFactory.GetGrain<ILatticeAdmin>("_lattice_admin");
WalMoveReceipt reverted = await admin.ExecuteWalMoveAsync(
    "orders", partition: 0, "default", WalMoveOptions.Default, cancellationToken);
```

Once you are confident a forward move is permanent, reclaim the now-redundant copy on the **source** provider with `ReclaimMovedWalSourceAsync`. It refuses (throws) if the partition is still pinned to that source - you can only reclaim a placement the pin has already moved away from:

```csharp verify
var admin = grainFactory.GetGrain<ILatticeAdmin>("_lattice_admin");
WalMoveReceipt reclaim = await admin.ReclaimMovedWalSourceAsync(
    "orders", partition: 0, "default", cancellationToken);
```

> **Per-call scope.** A `ReclaimMovedWalSourceAsync` call reclaims exactly one partition's former source. To discard the retained sources after a batch move, reclaim each moved partition in turn.

A reclaim that trims the former source reports `WalMoveOutcome.SourceReclaimed`. Re-running a reclaim is idempotent: once the former source holds no live entries the call reports `WalMoveOutcome.NoOp` and trims nothing, even though the source still reports its high-water mark (a trim never lowers `GetHighestOffsetAsync`).

Reclaiming is what makes a move irreversible. A later move back onto the reclaimed provider is refused with `InvalidOperationException` while that provider's high-water mark covers offsets the partition still retains, because it no longer holds them and resuming past its mark would skip live entries. Move to a different provider key instead, or retry once the partition's retained range starts above the reclaimed mark.

> **A partition with no live entries.** When WAL GC has trimmed a partition completely there is nothing to copy, but the target must still continue the partition's offsets. The move reserves the source's high-water mark on the target as a trim point, and refuses the cutover if the target does not then report it: the file provider records a reserved trim, while the Azure Table and in-memory providers do not, so on those a fully-trimmed partition is movable once it holds live entries again.

### Moving several partitions at once

To relocate a whole tree (or a subset of its partitions) to a different account, use the batch overloads of `PlanWalMoveAsync` / `ExecuteWalMoveAsync`, which take a sequence of `(partition, targetProviderKey)` pairs. The batch flips the placement pin **once**, under a single compare-and-swap, so every partition moves together to the same new placement version - no intermediate placement is ever observable:

```csharp verify
var admin = grainFactory.GetGrain<ILatticeAdmin>("_lattice_admin");
var moves = new (int Partition, string TargetProviderKey)[]
{
    (0, "table-account-b"),
    (1, "table-account-b"),
    (2, "table-account-b"),
};
WalMoveBatchPlan batchPlan = await admin.PlanWalMoveAsync("orders", moves, cancellationToken);
WalMoveBatchReceipt batchReceipt = await admin.ExecuteWalMoveAsync(
    "orders", moves, WalMoveOptions.Default with { MaxConcurrentPartitionMoves = 2 }, cancellationToken);
```

Each partition runs the same quiesce-copy-verify phases as a single move; `WalMoveOptions.MaxConcurrentPartitionMoves` (default `1` = sequential) bounds how many run in parallel, so you can trade a faster cutover against the extra storage-tier pressure of concurrent copies. `batchReceipt.Moves` carries one `WalMoveReceipt` per requested partition, in request order, and `batchReceipt.Outcome` is `Moved` when at least one partition was relocated (or `AlreadyAtTarget` when every partition was already pinned to its target).

The batch is **all-or-nothing**: if any partition's phase fails, the pin is never flipped, every fenced source is released back to service, and the partial target copies are retained so a re-execute resumes without recopying. The batch fails closed before touching any log (throwing `LatticeWalProviderMissingException`) if **any** target key is unresolvable on the serving silo, and rejects an empty batch or a partition named more than once with `ArgumentException`. As with a single move, sources are never trimmed - reclaim each one explicitly with `ReclaimMovedWalSourceAsync` once the move is permanent.


## Grain storage ETag requirement

The WAL provider is not the only persistence seam a durable host must choose
carefully. `AddLattice` also requires the grain storage provider registered under
`LatticeOptions.StorageProviderName` to enforce optimistic concurrency: a write that presents a
stale ETag must fail with `InconsistentStateException`. Lattice writes some grain
state directly through the provider, and a provider that accepts stale writes can
let an older checkpoint overwrite a newer one while a durable WAL pin keeps the
newer offset, allowing a later trim past entries a rebuild still needs.

Each silo probes that provider once as it becomes active. The probe writes a
reserved row twice, then writes it again with the first ETag. The default
`LatticeGrainStorageFencingMode.Reject` fails silo start when the stale write is
accepted; `Warn` (the default before Orleans.Lattice 10.0) only logs that
verdict; `Disabled` skips the probe. A probe
that cannot reach a verdict, for example because storage faults, all retry
attempts race another silo's probe, or the probe outlasts
`LatticeGrainStorageFencingOptions.ProbeTimeout` (30 s by default), warns
rather than rejecting. Configure the mode with
`ConfigureLatticeGrainStorageFencing`.

## Provider catalogue

### `InMemoryWalStorageProvider`

Default implementation shipped in core. Stores every appended entry in a thread-safe per-partition list. State is kept entirely in process memory and is lost on silo restart. Suitable for tests, single-process samples, and as the registered default until a host wires up a durable provider.

- **Atomicity**: validates the supplied offsets are dense ahead of any state mutation; a rejected batch leaves observable state untouched.
- **Throughput**: lock-per-partition append (uncontended outside fan-in benchmarks).
- **Recovery**: none - the provider is process-scoped and reports an empty log on restart.
- **Byte accounting**: reports retained payload bytes from a running counter maintained at append and trim time; the physical figure is unsupported (`-1`).
- **Filtered read**: copies the window out under the partition lock - a struct copy per entry, with no payload duplicated - and filters it after the lock is released, so appends never wait on the filter.

### `AzureTableWalStorageProvider`

Durable Azure Table Storage implementation shipped in the optional `Orleans.Lattice.Storage.AzureTable` NuGet package. It overrides the zero-copy append overload so the WAL grain's already-encoded payload bytes are stored without a second encode - compressed first when that makes them smaller (Zstd, for payloads of at least 256 bytes, by default) - and implements activation-time reconciliation so its multi-phase commit protocol stays consistent across crash boundaries.

Each WAL entry is one table entity whose encoded record is a single binary `Payload` property; the provider neither splits a payload across properties or rows nor checks its size. The Table service data model limits a binary property to 64 KiB, so an entry whose stored payload - after any compression - exceeds 64 KiB fails at append with the service's error. The entries of a flush are written in one table transaction, so that failure fails the whole flush, and the WAL grain faults every append in it and every later append in flight or pending on the same partition (see [Append-failure semantics](wal.md#append-failure-semantics)). To refuse such values at the `ILattice` write surface instead, set `LatticeOptions.MaxValueSizeBytes` below that bound, leaving room for the key and the record's other fields.

Registered through `AddAzureTableWalStorage`, its `ReadFilteredAsync` classifies each row from the routing prefix of its payload, inflating a compressed row into a pooled buffer rather than a new array, and decodes only the rows the reader owns; a provider built through its public constructors returns the same rows but decodes every row it examines. The table service still returns every row of the window, because the key is stored inside the payload, so the saving is the per-row decode and its allocations rather than the transfer. It reports retained payload bytes by summing its live per-batch manifest rows; the physical figure is unsupported (`-1`).

Its storage and row layout, transactional append pipeline, retry and saturation handling, compression, capacity planning, and the Azurite-backed test setup are documented in the dedicated [Azure Table WAL docs](../lattice.storage.azuretable/README.md) - start with [configuration](../lattice.storage.azuretable/configuration.md), [architecture](../lattice.storage.azuretable/architecture.md), and [chaos tests](../lattice.storage.azuretable/chaos-tests.md).

### `FileWalStorageProvider`

Durable local-disk implementation shipped in the optional `Orleans.Lattice.Storage.File` NuGet package, for a deployment that needs a crash-safe WAL without a cloud storage account. Register it with `AddFileWalStorage(o => o.RootDirectory = "/data/wal")`, which, like `AddAzureTableWalStorage`, also wires the WAL cursor registry and garbage collector.

- **Atomicity**: each batch is written as its data records followed by one commit record in a single write, then flushed to disk before the append completes (`FileWalStorageOptions.FlushToDisk`, default `true`). Records that no commit record seals are discarded on recovery. A write or flush that fails is not acknowledged: the partition truncates the file back to its last acknowledged end before rethrowing, so a later recovery cannot roll the failed batch forward, and if that truncation also fails the partition fail-stops until it is reopened. A batch that reuses an offset at or below the partition's trim watermark is refused like any other overlap, even when no live entry holds that offset, because recovery discards every record at or below the watermark.
- **Layout**: one append-only `wal.log` per tree and WAL partition, under `{RootDirectory}/{encoded tree id}/shard-{index}`.
- **Recovery**: `ReconcileAsync` rolls every committed batch forward, truncates a torn or uncommitted tail, and reclaims space already trimmed.
- **Reclamation**: a trim writes a durable trim marker, and space is physically reclaimed by rewriting the file once the configured dead-byte policy is met - by default once at least half of the partition's on-disk payload is dead and at least 64 KiB of it is; an absolute dead-byte ceiling exists but is disabled by default, leaving the ratio as the sole trigger. It is the one shipped provider that overrides `EvaluateCompactionAsync`, and the one that reports a trim point past its last entry through `GetHighestOffsetAsync`.
- **Byte accounting**: overrides both `GetRetainedByteSizeAsync` and `GetPhysicalByteSizeAsync`; the physical figure is the file length, dead bytes included.
- **Filtered read**: registered through `AddFileWalStorage`, classifies each record from the first kilobyte of its payload, read into a stack buffer, so a record the reader does not own costs one short read and no allocation. A record whose key does not fit in that prefix is decoded in full instead, which gives the same answer more slowly. A provider built through its public constructor returns the same records but decodes every record it examines.

Its options, on-disk framing, compaction policy, and recovery behaviour are documented in the dedicated [File WAL docs](../lattice.storage.file/README.md) - see [configuration](../lattice.storage.file/configuration.md) and [architecture](../lattice.storage.file/architecture.md).

## Implementing a custom provider

Authoring a custom provider is purely an exercise in implementing the contract. The guide-rails are:

1. Validate the supplied offsets are dense (`entries[i].Offset == entries[0].Offset + i`) **before** issuing any I/O so a rejected batch leaves observable state untouched. Reject a batch whose run would pass `long.MaxValue` too: `entries[0].Offset + i` wraps to a negative offset there, so a wrapped batch would otherwise pass that comparison.
2. Treat `cancellationToken` as a pre-condition - check it on entry to every public method.
3. Persist a head pointer (or equivalent O(1)-readable structure) so `GetHighestOffsetAsync` does not require scanning the log on activation. Symmetrically, expose the lowest still-persisted offset in O(1) so `GetLowestOffsetAsync` does not scan either - the live entry count is computed from both endpoints on the hot diagnostic path.
4. Make `TrimAsync` idempotent and safe to interrupt - a crash mid-trim must leave the WAL in a state where a subsequent trim resumes correctly.
5. **Optional fast path.** Override `AppendEncodedBatchAsync` when the backend stores binary payloads natively. The default implementation decodes each segment through the supplied `IWalRecordEncoder` and delegates to `AppendBatchAsync`, so a provider that only implements `AppendBatchAsync` keeps working - overriding the zero-copy overload skips the round-trip and stores the grain's already-encoded bytes directly.
6. **Optional activation-time recovery.** Override `ReconcileAsync` if the backend's commit protocol can leave the durable state inconsistent across crash boundaries (e.g. a multi-phase commit, as in the Azure Tables provider). The default implementation is a no-op, suitable for backends whose append is atomic in a single operation. The WAL grain calls `ReconcileAsync` in `OnActivateAsync` before reading the highest offset, so the activation seam is quiescent for the duration; it also calls it from its post-failure resync, where writes to the same partition may still be settling (see [Activation-time recovery](#activation-time-recovery-reconcileasync)).
7. **Optional filtered read.** Override `ReadFilteredAsync` when the backend can read a record's key without materialising its payload. An override must yield exactly what the default implementation would for the same window - the owned entries in full, and the last examined entry routing-only when it is excluded - and must count excluded entries against `maxEntries`. The WAL grain re-applies the rule to whatever the provider yields, so an override that delivers too much never leaks another leaf's payload to a replaying leaf; it only forgoes the saving.

The `InMemoryWalStorageProvider` source under `src/lattice/InMemoryWalStorageProvider.cs` is the canonical reference implementation; the `AzureTableWalStorageProvider` source under `src/lattice.storage.azuretable/` is the canonical durable reference implementation.

Once the implementation is in place, register it through the standard `AddWalStorage` extension. A **durable** provider also needs the two seams the shipped storage packages' registration helpers add for you, because `AddLattice` wires neither: `AddLatticeWalGc()` registers the WAL garbage collector and its per-silo scheduler, without which nothing trims the log, and `AddWalCursorRegistry()` upgrades leaf cursor reporting to mirror each leaf's checkpoint into the durable pin store. Without the second, the collector's trim floor is process-local, so after a full restart it can trim committed writes that a still-dormant leaf has not yet checkpointed (issue #919). Both calls are idempotent:

```csharp verify
siloBuilder.AddWalStorage(sp => new InMemoryWalStorageProvider());
siloBuilder.AddWalCursorRegistry();
siloBuilder.AddLatticeWalGc();
```
