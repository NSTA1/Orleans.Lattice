---
agent_spec: "docs/agents/deployment.yaml"
---

# Configuration

> **Compression** has no core `LatticeOptions` knobs. The seam itself - the `ILatticeCompressor` contract, the registration helpers, the tag-space partitioning, and the shared-dictionary opt-in - is documented in [`compression.md`](compression.md); the knobs of its opt-in auto-trained dictionary are listed under [Compression dictionary training options](#compression-dictionary-training-options) below. The per-consumer option keys live in their owning project's configuration doc: replication framing-tail compression in [Orleans.Lattice.Replication configuration](../lattice.replication/configuration.md#efficiency-bundle-dedup-and-compression), and stored WAL payload compression in [Orleans.Lattice.Storage.AzureTable configuration](../lattice.storage.azuretable/configuration.md#compression-options). The compression **algorithm and Zstd level are safe to change after data already exists**: stored payloads are self-describing and read back by their own per-row tag, so a level/algorithm change applies only to newly written data while existing rows decode unchanged.

## Registering Lattice

Every silo must call `AddLattice` to register the grain storage provider that Lattice grains use internally:

```csharp verify
siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
```

The `name` parameter is the storage provider name (`"lattice"`). Replace `AddMemoryGrainStorage` with any Orleans storage provider (Azure Blob, Azure Table, ADO.NET, etc.) for durable grain state. The write-ahead log is a separate seam: `AddLattice` registers an in-memory WAL provider, so a durable deployment also registers a durable WAL provider - see [WAL storage providers](wal-storage-providers.md).

### The grain storage provider must enforce ETags

The provider `configureStorage` registers must enforce ETags (optimistic concurrency) on write: a write that presents an ETag other than the stored row's current one must fail with Orleans' `InconsistentStateException`. Orleans' memory, Azure Table, Azure Blob, Cosmos DB and ADO.NET providers all do. Lattice depends on it in three ways:

- **Direct writes.** The durable write-ahead-log pin store writes its bucketed slots straight through the provider rather than through `IPersistentState`, and when that grain cannot be reached during shutdown the leaf cursor reporter writes the same slots itself, from outside any grain. Both read a slot and write it back with the ETag they read, so only the provider's ETag check stops one writer from overwriting the other.
- **Duplicate activations.** Orleans' default grain directory is eventually consistent, so during a membership change two activations of the same grain can briefly coexist. The provider's ETag check is what rejects the stale activation's write.
- **WAL append fencing.** A leaf activation claims its write-ahead-log append epoch with a strict conditional write to a reserved row (`_lattice_leaf-append-epoch`), and each WAL partition max-merges its per-leaf epoch entries (`_lattice_wal-append-epoch`), its retired-epoch floor (`_lattice_wal-append-epoch-floor`), its routing-generation table, one row with a slot per initiator (`_lattice_wal-routing-generations`) and its append-epoch directory pages (`_lattice_wal-append-epoch-dir`) through the same provider, the orphaned-row sweep claims each tree's sweep with a conditional write to `_lattice_wal-append-fence-sweep`, and a purge max-merges each tree id's per-initiator routing floors (`_lattice_tree-routing-floor`) before it retires the tree's fence rows. Only the ETag check makes the claim exclusive. See [WAL append fencing](wal.md#append-epoch-fencing).

With a provider that accepts a stale write, a stale activation can persist an older leaf checkpoint while the durable write-ahead-log pin, which merges by maximum, keeps the newer offset. The write-ahead-log garbage collector can then trim entries a later cold rebuild of that leaf needs. Nothing fails at the time, so the loss is silent.

Each silo checks the requirement once as it becomes active. It writes a reserved probe row (grain type and state name `_lattice_grain-storage-fencing-probe`, one row shared by the cluster) twice, then writes it again presenting the first, now stale, ETag, and expects `InconsistentStateException`. What happens next is set by `LatticeGrainStorageFencingOptions.Mode`:

| Mode | Provider rejects the stale write | Provider accepts the stale write | Probe cannot decide |
|------|----------------------------------|----------------------------------|---------------------|
| `Warn` | Logs the posture at `Information`. | Logs a `Warning`; the silo starts. | Logs a `Warning`; the silo starts. |
| `Reject` (default) | Logs the posture at `Information`. | Logs an `Error` and fails silo start. | Logs a `Warning`; the silo starts. |
| `Disabled` | No probe runs; the silo logs once that the check is disabled. | | |

The probe cannot decide when the provider faults, throws something other than `InconsistentStateException` on the stale write, keeps losing races to other silos' probes, is not registered, or does not finish within `ProbeTimeout` (30 seconds by default). Those are not evidence the provider is unsafe, so even `Reject` only warns on them rather than turning a transient storage fault into a failed start.

Providers such as Orleans' Azure Table storage log every write they reject at `Error` (for Azure Table, `Orleans.Storage.AzureTableGrainStorage` event 200107) before they throw, so the probe's deliberate stale write would otherwise leave an `Error` in a healthy silo's log on every start. `AddLattice` therefore drops the `Warning`, `Error` and `Critical` records written on the probe's own calls into the provider while the probe runs. Nothing is lost by it: each outcome of those calls becomes the verdict above, which Lattice logs itself, a provider fault reaches the log as that `Warning` with the provider's exception attached, and records from any other work in the silo, or written after the probe finishes, are never dropped. The host's logging levels and filters are otherwise unchanged.

`Reject` is the default from Orleans.Lattice 10.0.0, so the requirement fails closed: a provider that accepts a stale ETag fails silo start with an error naming the provider. Before Orleans.Lattice 10.0.0 the default was `Warn`. If your provider does not enforce ETags and you cannot change it yet, opt out explicitly to keep the previous behaviour:

```csharp verify
siloBuilder.ConfigureLatticeGrainStorageFencing(o => o.Mode = LatticeGrainStorageFencingMode.Warn);
```

Prefer fixing the provider (use one that enforces ETags, for example the Azure Table, ADO.NET or Lattice storage providers, or make a custom or test double throw `InconsistentStateException` when the presented ETag is stale). Use `Disabled` only for a deliberately non-durable provider, such as a benchmark's no-op storage, where the probe's writes are wasted.

`LatticeGrainStorageFencingOptions` has these settings:

| Option | Type | Default | Validation |
|--------|------|---------|------------|
| `Mode` | `LatticeGrainStorageFencingMode` | `Reject` | Must be a defined `LatticeGrainStorageFencingMode` value: `Warn`, `Reject` or `Disabled`. |
| `ProbeTimeout` | `TimeSpan` | 30 seconds | Must be positive. |

## Setting Options

Lattice uses the standard .NET [named options](https://learn.microsoft.com/dotnet/core/extensions/options#named-options-support-using-iconfigurenamedoptions) pattern. Each tree resolves its options by name (the tree ID passed to `GetGrain<ILattice>(treeId)`).

### Global defaults

Use `ConfigureLattice` without a tree name to set defaults that apply to every tree unless overridden:

```csharp verify
siloBuilder.ConfigureLattice(o =>
{
    o.CacheTtl = TimeSpan.FromMilliseconds(100);
    o.TombstoneGracePeriod = TimeSpan.FromHours(6);
});
```

### Per-tree overrides

Pass a tree name to override specific options for a single tree:

```csharp verify
siloBuilder.ConfigureLattice("high-throughput-tree", o =>
{
    o.HotShardOpsPerSecondThreshold = 500;
    o.PrefetchKeysScan = true;
});

siloBuilder.ConfigureLattice("archive-tree", o =>
{
    o.TombstoneGracePeriod = Timeout.InfiniteTimeSpan; // disable compaction
});
```

Per-tree overrides are layered on top of the global defaults. Only the properties you set in the override are changed; everything else inherits from the global configuration. Configure actions run in registration order, so register the global `ConfigureLattice` call before the per-tree ones: a global call registered later overwrites every property it sets on every tree, per-tree overrides included.

Options are validated when an instance is first built. The global (unnamed) instance is built while the silo starts, so an invalid global value fails silo start. A per-tree instance is built the first time that tree's options are resolved, so an invalid per-tree value does not fail silo start: that tree's operations fail with an `OptionsValidationException` instead.

Not every option is read per tree, and not every option is re-read on every use. Some are read only from the global (unnamed) instance, so a per-tree override of them has no effect, and many are resolved once by the grain that uses them when it activates - a leaf, for example, resolves its tree's options when it activates and keeps them for the life of that activation, so a change reaches it on its next activation. Where it matters, an option's section below says which applies.

A per-tree override is matched to the tree id it names, exactly. A resize, a shadow-cutover restore or a schema remediation moves a tree's data behind an alias onto a physical copy that has an id of its own, and the shards, leaves and write-ahead-log partitions that hold that copy resolve their options under the copy's id rather than the tree's. An override registered for the tree's name therefore does not reach the options those parts read - [`MaxLeafBytes`](#maxleafbytes), [`LeafSnapshotSegmentBytes`](#leafsnapshotsegmentbytes) and [`WalMaxBatchEntries`](#walmaxbatchentries) among them - which take the global values instead. The options the tree's own entry point reads on each call, such as the write bounds and the admission caps, still honour it.

> **Structural sizing is pinned per-tree in the registry, not in `LatticeOptions`.** `MaxLeafKeys`, `MaxInternalChildren`, and `ShardCount` are seeded into the tree's registry entry on first tree use from built-in defaults (128 / 128 / 64) and are mutable only through [`ILattice.ResizeAsync`](tree-sizing.md#resizing-an-existing-tree) and `ILattice.ReshardAsync`. This prevents accidental divergence between the layout a tree was built with and a later configuration change. For capacity-planning guidance and per-provider limits see [Tree Storage](tree-storage.md).

> **The virtual shard space is not a `LatticeOptions` property.** A tree routes over 4096 virtual slots - a compile-time constant - unless its persisted `ShardMap` records a different slot count, which only a tree created by an installed app whose `Orleans.Lattice.Apps` manifest declares a `virtualShardCount` does. Slots are referenced by integer index, so changing a tree's slot count would re-route its keys. The virtual space is deliberately generous; the real ceiling on useful shard counts is scan fan-out and activation cost.

## Cold-start and healing defaults

Lattice ships a set of mechanisms that bound cold-start cost and repair a tree
that autonomic splitting has over-grown. **All of them are on by default.** That
is deliberate: they exist to heal deployments that are already damaged, and a
deployment that is already damaged is exactly the one nobody is going to
reconfigure. A capability that has to be switched on heals nothing.

Each mechanism has its **own** escape hatch, so an operator who hits trouble
disables one behaviour rather than rolling the image back. There is no single
master switch, by design: a global flag would make the safe response to a
problem in one mechanism the loss of all of them.

| Mechanism | What it does | Kill switch | What turning it off restores |
|---|---|---|---|
| Responsive WAL collection | Collects a tree with a growing WAL every 30 seconds instead of hourly, relaxing back when it is quiet | [`WalGcMinInterval`](#walgcmininterval) `= TimeSpan.Zero` (or above `WalGcInterval`) | The historical fixed-interval tick at `WalGcInterval` |
| Early first WAL pass | Runs the first collection pass 15 to 30 seconds after silo start | [`WalGcStartupDelay`](#walgcstartupdelay) `= WalGcInterval` | The historical `[interval / 2, interval)` deferral (30 to 60 minutes) |
| Binary leaf-snapshot codec | Persists leaf snapshots as a compact frame instead of an object graph | [`LeafSnapshotBinaryEncodingEnabled`](#leafsnapshotbinaryencodingenabled) `= false` | Captures persist the legacy row graph; reads stay dual either way |
| Shape-aware split admission | Refuses to shatter a tree under a uniform bulk ingest, and caps autonomic growth | [`HotShardMinSkewRatio`](#hotshardminskewratio) `= 1.0` **and** [`MaxPhysicalShardsPerTree`](#maxphysicalshardspertree) `= 0` **and** [`HotShardMinShardEntries`](#hotshardminshardentries) `= 0` | Pure rate-based admission with no ceiling and no occupancy floor |
| Bounded leaf hydration | Materialises snapshot rows on demand instead of decoding the whole blob at activation | [`LeafPartialHydrationEnabled`](#leafpartialhydrationenabled) `= false` | A full decode at every rehydrate |
| Automatic over-split healing | Folds an over-split tree back towards its pinned base shard count | [`ShardHealingEnabled`](#shardhealingenabled) `= false` | An over-split tree stays over-split forever |
| Leaf-cache pre-warm | Primes the hottest leaf caches at warm-up from a persisted access histogram | [`LeafCachePreWarmCount`](#leafcacheprewarmcount) `= 0` | No access tracking, nothing persisted, and a warm-up that primes nothing |

The recovering replay flush ceiling is the exception with no switch. It is a
defect repair in the leaf's deferred-offset ledger, not a behaviour to opt into,
and there is nothing to configure.

Two things are worth knowing before you reach for any of these.

**Reverting shape-aware split admission takes three settings, not one.** The
physical-shard ceiling and the occupancy floor are separate clauses that did not
exist before the mechanism. An operator who zeroes only the skew ratio still
cannot grow a tree past 256 shards and will conclude the revert did not work.

**The snapshot codec switch is what you set before a rollback.** Reads are always
dual, so the switch is safe to flip in either direction on a running cluster. But
a build that predates the frame has no dual-read and would see a frame-carrying
blob as an *empty row set*. Set `LeafSnapshotBinaryEncodingEnabled = false`,
leave it off until every leaf has captured at least once, and only then roll back.

## Options Reference

| Option | Type | Default | Safe to change after data exists? |
|---|---|---|---|
| [`ActivationReadyTimeout`](#activationreadytimeout) | `TimeSpan` | 15 seconds | Yes (on next seed) |
| [`AdmissionAdvisoryBytes`](#admissionadvisorybytes) | `long?` | `null` (advisory dry-run off) | Yes |
| [`AdmissionAdvisoryLiveKeys`](#admissionadvisorylivekeys) | `long?` | `null` (advisory dry-run off) | Yes |
| [`AsyncBatchLeafSplitCompletion`](#asyncbatchleafsplitcompletion) | `bool` | `false` | Yes |
| [`AsyncLeafSplitCompletion`](#asyncleafsplitcompletion) | `bool` | `true` | Yes |
| [`AtomicActionRetention`](#atomicactionretention) | `TimeSpan` | 48 hours | Yes (global; read from the default options) |
| [`AtomicWriteRetention`](#atomicwriteretention) | `TimeSpan` | 48 hours | Yes |
| [`AutoSplitEnabled`](#autosplitenabled) | `bool` | `true` | Yes |
| [`AutoSplitMinTreeAge`](#autosplitmintreeage) | `TimeSpan` | 60 seconds | Yes |
| [`BackgroundDrainLeavesPerPass`](#backgrounddrainleavesperpass) | `int` | 64 | Yes |
| [`BackgroundDrainMaxDuration`](#backgrounddrainmaxduration) | `TimeSpan` | 10 seconds | Yes |
| [`CacheTtl`](#cachettl) | `TimeSpan` | `TimeSpan.Zero` (refresh on every cross-silo read) | Yes |
| [`CompactionLeafBatchSize`](#compactionleafbatchsize) | `int` | 64 | Yes |
| [`CompactionShardTickInterval`](#compactionshardtickinterval) | `TimeSpan` | 500 milliseconds | Yes |
| [`CompactionTriggerCooldown`](tombstone-compaction.md) | `TimeSpan` | 5 minutes | Yes |
| [`ConsolidationDrainBatchSize`](#consolidationdrainbatchsize) | `int` | 128 | Yes |
| [`ConsolidationDrainLeavesPerPass`](#consolidationdrainleavesperpass) | `int` | 16 | Yes |
| [`CursorIdleTtl`](#cursoridlettl) | `TimeSpan` | 48 hours | Yes |
| [`DefaultLockLeaseDuration`](#defaultlockleaseduration) | `TimeSpan` | 30 seconds | Yes (global; read from the default options) |
| [`DiagnosticsCacheTtl`](#diagnosticscachettl) | `TimeSpan` | 5 seconds | Yes |
| [`DigestCoalescingWindowMs`](#digestcoalescingwindowms) | `int` | 5 (measured sweet spot) | Yes (on each leaf's next activation) |
| [`DigestPublishTimeout`](#digestpublishtimeout) | `TimeSpan` | 15 seconds | Yes (on each node's next activation) |
| [`DirtyLeafFlushIntervalMs`](tombstone-compaction.md#dirtyleafflushintervalms) | `int` | 50 (ms) | Yes |
| [`DirtyLeafStreamFlushIntervalMs`](tombstone-compaction.md#dirtyleafstreamflushintervalms) | `int` | 5000 (ms) | Yes |
| [`EstateLoadSheddingEnabled`](#estateloadsheddingenabled) | `bool` | `true` | Yes (per silo; read from the default options at silo start) |
| [`EstateLoadSheddingMaxDeferral`](#estateloadsheddingmaxdeferral) | `TimeSpan` | 15 minutes | Yes (per silo; read from the default options at silo start) |
| [`EstateLoadSheddingRecoveryWindow`](#estateloadsheddingrecoverywindow) | `TimeSpan` | 30 seconds | Yes (per silo; read from the default options at silo start) |
| [`EstateStorageStallThreshold`](#estatestoragestallthreshold) | `TimeSpan` | 10 seconds | Yes (per silo; read from the default options at silo start) |
| [`EventStreamProviderName`](#eventstreamprovidername) | `string` | `"Default"` | Yes (on next publish) |
| [`HotShardConsolidationSkewRatio`](#hotshardconsolidationskewratio) | `double` | 1.15 | Yes |
| [`HotShardMinShardEntries`](#hotshardminshardentries) | `int` | 1024 | Yes |
| [`HotShardMinSkewRatio`](#hotshardminskewratio) | `double` | 1.5 | Yes |
| [`HotShardOpsPerSecondThreshold`](#hotshardopspersecondthreshold) | `int` | 200 | Yes |
| [`HotShardSampleInterval`](#hotshardsampleinterval) | `TimeSpan` | 30 seconds | Yes |
| [`HotShardSplitCooldown`](#hotshardsplitcooldown) | `TimeSpan` | 2 minutes | Yes |
| [`KeysPageSize`](#keyspagesize) | `int` | 512 | Yes |
| [`LeafAccessModelFlushIntervalMs`](#leafcacheprewarmcount) | `int` | 30000 (ms) | Yes (on next activation) |
| [`LeafCachePreWarmCount`](#leafcacheprewarmcount) | `int` | 8 (enabled) | Yes (on next activation) |
| [`LeafCheckpointStallCheckIntervalSeconds`](#leafcheckpointstallcheckintervalseconds) | `int` | 10 | Yes (on next activation) |
| [`LeafHydrationResidentBytes`](#leafhydrationresidentbytes) | `long` | 1 MiB | Yes (on next activation) |
| [`LeafPartialHydrationEnabled`](#leafpartialhydrationenabled) | `bool` | `true` | Yes (on next activation) |
| [`LeafProjectionRetention`](#leafprojectionretention) | `TimeSpan` | 7 days | Yes |
| [`LeafRetirementRetryDeadline`](#leafretirementretrydeadline) | `TimeSpan` | 2 seconds | Yes |
| [`LeafSnapshotBinaryEncodingEnabled`](#leafsnapshotbinaryencodingenabled) | `bool` | `true` | Yes (write side only; reads are always dual) |
| [`LeafSnapshotMargin`](projection-rebuild.md) | `double` | 0.30 | Yes |
| [`LeafSnapshotMaxCoverageLagSeconds`](#leafsnapshotmaxcoveragelagseconds) | `int` | 300 | Yes |
| [`LeafSnapshotReClassifyEveryNCheckpoints`](projection-rebuild.md) | `int` | 64 | Yes |
| [`LeafSnapshotSegmentBytes`](#leafsnapshotsegmentbytes) | `long` | 4 MiB | Yes (next capture; set it globally - see below) |
| [`MaintainProjectionDigest`](#maintainprojectiondigest) | `bool` | `true` | Yes |
| [`MaterialiserCheckpointEntries`](#materialisercheckpointentries) | `int` | 5000 | Yes |
| [`MaterialiserCheckpointInterval`](#materialisercheckpointinterval) | `TimeSpan` | 5 seconds | Yes |
| [`MaxAtomicActionArgsBytes`](#maxatomicactionargsbytes) | `int` | 32 KiB (32 768) | Yes (global; read from the default options) |
| [`MaxAtomicActionSteps`](#maxatomicactionsteps) | `int` | 64 | Yes (global; read from the default options) |
| [`MaxCacheValueBytes`](#maxcachevaluebytes) | `long?` | `null` (unbounded mirror) | Yes |
| [`MaxConcurrentAutoSplits`](#maxconcurrentautosplits) | `int` | 2 | Yes |
| [`MaxClusterConcurrentAutoSplits`](#maxclusterconcurrentautosplits) | `int?` | `null` (gate disabled) | Yes |
| [`MaxConcurrentDrains`](#maxconcurrentdrains) | `int` | 4 | Yes |
| [`MaxConcurrentBatchWritesPerShard`](#maxconcurrentbatchwritespershard) | `int?` | 4 096 | Yes |
| [`MaxConcurrentMigrations`](#maxconcurrentmigrations) | `int` | 4 | Yes |
| [`MaxConcurrentShardConsolidations`](#maxconcurrentshardconsolidations) | `int` | 1 | Yes |
| [`MaxConcurrentSnapshotBaselineFolds`](#maxconcurrentsnapshotbaselinefolds) | `int` | 4 | Yes |
| [`MaxConcurrentSnapshotCaptures`](#maxconcurrentsnapshotcaptures) | `int` | 4 | Yes |
| [`MaxConcurrentStorageUsageSurfaces`](#maxconcurrentstorageusagesurfaces) | `int` | 16 | Yes |
| [`MaxConcurrentStorageUsageTrees`](#maxconcurrentstorageusagetrees) | `int` | 8 | Yes (cluster-wide; read from the default options) |
| [`MaxConcurrentWalUsageScansPerSilo`](#maxconcurrentwalusagescanspersilo) | `int` | 4 | Yes (per silo; read from the default options at silo start) |
| [`MaxCursorSnapshotPinTtl`](#maxcursorsnapshotpinttl) | `TimeSpan` | 7 days | Yes |
| [`MaxDurableUnresolvedReplayWork`](#maxdurableunresolvedreplaywork) | `int` | 1 024 | Yes |
| [`MaxEstimatedBytes`](#maxestimatedbytes) | `long?` | `null` (unbounded) | Yes |
| [`MaxKeyLength`](#maxkeylength) | `int?` | `null` (unbounded) | Yes |
| [`MaxLeafBytes`](#maxleafbytes) | `long` | 64 MiB | Yes (on next activation) |
| [`MaxLeafEntriesBeforeForcedCompaction`](#maxleafentriesbeforeforcedcompaction) | `int` | 0 (disabled) | Yes |
| [`MaxLeafReplayEntries`](#maxleafreplayentries) | `int` | 10 000 | Yes |
| [`MaxLiveKeys`](#maxlivekeys) | `long?` | `null` (unbounded) | Yes |
| [`MaxLockLeaseDuration`](#maxlockleaseduration) | `TimeSpan` | 5 minutes | Yes (global; read from the default options) |
| [`MaxLeavesPerScanPage`](#maxleavesperscanpage) | `int` | 64 | Yes |
| [`MaxPhysicalShardsPerTree`](#maxphysicalshardspertree) | `int` | 256 | Yes |
| [`MaxPinnedSagaDecisions`](#maxpinnedsagadecisions) | `int` | 100 000 | Yes |
| [`MaxScanPageDuration`](#maxscanpageduration) | `TimeSpan` | 5 seconds | Yes |
| [`MaxScanPageStallDuration`](#maxscanpagestallduration) | `TimeSpan?` | `null` (derived from `ResponseTimeout`) | Yes |
| [`MaxScanRetries`](#maxscanretries) | `int` | 3 | Yes |
| [`MaxSnapshotReplayEntries`](snapshot-cursors.md) | `long` | 10 000 000 | Yes |
| [`MaxValueSizeBytes`](#maxvaluesizebytes) | `int?` | `null` (unbounded) | Yes |
| [`MinTombstoneRatioForCompaction`](tombstone-compaction.md) | `double` | 0.0 (disabled) | Yes |
| [`OptimisticShardRootPointReads`](#optimisticshardrootpointreads) | `bool` | `true` | Yes (on next activation) |
| [`PrefetchEntriesScan`](#prefetchentriesscan) | `bool` | `false` | Yes |
| [`PrefetchKeysScan`](#prefetchkeysscan) | `bool` | `false` | Yes |
| [`ProjectionRebuildPolicy`](#projectionrebuildpolicy) | `ProjectionRebuildPolicy` | `SnapshotThenWal` | Yes |
| [`PublishEvents`](#publishevents) | `bool` | `false` | Yes |
| [`QueueCapacity`](queues.md) | `int?` | `null` (unbounded) | Yes |
| [`RangeDeleteWindowIdleTimeout`](#rangedeletewindowidletimeout) | `TimeSpan` | 5 minutes | Yes |
| [`RetryPolicy`](#retry-policy-options) | `ILatticeRetryPolicy?` | `null` (no retry) | Yes |
| [`ShardForwardTimeout`](#shardforwardtimeout) | `TimeSpan` | 15 seconds | Yes (on each shard root's next activation) |
| [`BulkAppendCatchUpBudget`](#bulkappendcatchupbudget) | `TimeSpan` | 10 seconds | Yes (on each shard root's next activation) |
| [`ShardHealingBackpressureOpsPerSecond`](#shardhealingbackpressureopspersecond) | `double` | 200.0 | Yes (on next sweep) |
| [`ShardHealingCooldown`](#shardhealingcooldown) | `TimeSpan` | 5 minutes | Yes (on next sweep) |
| [`ShardHealingEnabled`](#shardhealingenabled) | `bool` | `true` | Yes (off on next sweep; on at the next sweep or keepalive tick, or at the next healing bootstrap if healing never started) |
| [`ShardHealingInterval`](#shardhealinginterval) | `TimeSpan` | 30 seconds | Yes (on next activation) |
| [`EmptyTreeProbeBudget`](#emptytreeprobebudget) | `TimeSpan` | 10 seconds | Yes (on next reshard or resize) |
| [`ShedSnapshotOpensWhenSaturated`](#shedsnapshotopenswhensaturated) | `bool` | `true` | Yes |
| [`SnapshotBaselineTtl`](snapshot-cursors.md#baseline-ttl-leak-guard) | `TimeSpan` | 6 hours | Yes |
| [`SnapshotLeafIdleTtl`](snapshot-cursors.md) | `TimeSpan` | 30 minutes | Yes (currently inert: no code path reads it) |
| [`SoftDeleteDuration`](#softdeleteduration) | `TimeSpan` | 72 hours | Yes |
| [`SplitDrainBatchSize`](#splitdrainbatchsize) | `int` | 1024 | Yes |
| [`StarvationDriveBudget`](#starvationdrivebudget) | `TimeSpan` | 5 minutes | Yes (on each leaf's next activation) |
| [`LeafReplayBarrierWaitBudget`](#leafreplaybarrierwaitbudget) | `TimeSpan` | 15 seconds | Yes (on each leaf's next activation) |
| [`StorageUsageCacheTtl`](#storageusagecachettl) | `TimeSpan` | 10 seconds | Yes |
| [`StorageUsagePollInterval`](#storageusagepollinterval) | `TimeSpan` | 15 seconds | Yes (global; read once when each silo's poller starts) |
| [`StorageUsageDeepPollInterval`](#storageusagedeeppollinterval) | `TimeSpan` | `TimeSpan.Zero` (disabled) | Yes (global; read once when each silo's poller starts) |
| [`StorageUsageRollupBudget`](#storageusagerollupbudget) | `TimeSpan` | 20 seconds | Yes (cluster-wide; read from the default options) |
| [`TombstoneGracePeriod`](#tombstonegraceperiod) | `TimeSpan` | 24 hours | Yes |
| [`TxDecisionRetention`](#txdecisionretention) | `TimeSpan` | 60 seconds | Yes |
| [`TxRegistryAdmissionBudgetBytes`](#txregistryadmissionbudgetbytes) | `long?` | 768 KiB | Yes |
| [`TxRegistryShardCount`](#txregistryshardcount) | `int` | 1 | Yes (global; read from the default options; see the opt-in note) |
| [`VersionVectorRetention`](#versionvectorretention) | `TimeSpan` | `InfiniteTimeSpan` (disabled) | Yes |
| [`WalAppendDispatchTimeout`](#walappenddispatchtimeout) | `TimeSpan` | 30 seconds | Yes |
| [`WalBytePressureReclaimTarget`](#walbytepressurereclaimtarget) | `double` | 0.8 | Yes |
| [`WalDrainBudget`](#waldrainbudget) | `TimeSpan` | 75 seconds | Yes |
| [`WalMaxBatchBytes`](#walmaxbatchbytes) | `long` | 4 MiB | Yes |
| [`WalMaxBatchEntries`](#walmaxbatchentries) | `int` | 100 | Yes |
| [`WalFlushPreflightTimeout`](#walflushpreflighttimeout) | `TimeSpan` | 5 seconds | Yes |
| [`WalFlushTimeout`](#walflushtimeout) | `TimeSpan` | 15 seconds | Yes |
| [`WalGcInterval`](#walgcinterval) | `TimeSpan` | 1 hour (band ceiling) | Yes (global; read once when the scheduler starts) |
| [`WalGcMinInterval`](#walgcmininterval) | `TimeSpan` | 30 seconds (band floor) | Yes (global; read once when the scheduler starts) |
| [`WalGcStartupDelay`](#walgcstartupdelay) | `TimeSpan` | 30 seconds | Yes (global; read once when the scheduler starts) |
| [`WalMaterialiserMaxConcurrentReplays`](#walmaterialisermaxconcurrentreplays) | `int` | `-1`, auto: `32` on a remote WAL store, otherwise as `0` (`0` = the lesser of `Environment.ProcessorCount` and the container CPU grant) | Yes (on next silo start; set it globally - see below) |
| [`WalReplayServiceRateControllerEnabled`](#walreplayserviceratecontrollerenabled) | `bool` | `true` | Yes (on next silo start; set globally) |
| [`WalMaterialiserPinFlushIntervalMs`](#walmaterialiserpinflushintervalms) | `int` | 250 | Yes (global; read from the default options) |
| [`WalMaterialiserPinBuckets`](#walmaterialiserpinbuckets) | `int` | 1 (floor; the store splits itself above it) | Yes (global; read from the default options; see the rolling-upgrade note) |
| [`WalMaterialiserPinShards`](#walmaterialiserpinshards) | `int` | 8 | No (durable-store migration; see below) |
| [`WalMaterialiserPinShedCeiling`](#walmaterialiserpinshedceiling) | `TimeSpan?` | `null` (disarmed) | Yes (global; read from the default options) |
| [`WalMaxPendingBatches`](#walmaxpendingbatches) | `int` | 16 | Yes |
| [`WalAppendCoalescingInFlightThreshold`](#walappendcoalescinginflightthreshold) | `int` | 1 | Yes |
| [`WalBatchedSingleEntryAppends`](#walbatchedsingleentryappends) | `bool` | `true` | Yes |
| [`WalMergeConcurrentDispatches`](#walmergeconcurrentdispatches) | `bool` | `true` | Yes |
| [`WalMaxRetainedBytes`](#walmaxretainedbytes) | `long?` | `null` (disabled) | Yes |
| [`WalDurabilityHoldCeilingBytes`](#waldurabilityholdceilingbytes) | `long?` | 256 MiB | Yes |
| [`WalPartitions`](#walpartitions) | `int` | 8 | No (per-tree, pinned at first registration) |
| [`WalRetention`](#walretention) | `TimeSpan?` | `null` (disabled) | Yes |
| [`WalReplayPermitQueueDepthPerPermit`](#walreplaypermitqueuedepthperpermit) | `int` | 4 | Yes |
| [`WalReplayPermitMaxQueueWait`](#walreplaypermitmaxqueuewait) | `TimeSpan` | 5 seconds | Yes |
| [`WalReplayMaxRecordsPerTurn`](#walreplaymaxrecordsperturn) | `int` | 256 | Yes |
| [`WalReplaySliceBudget`](#walreplayslicebudget) | `int` | 256 | Yes |
| [`WalReplayPageRingBytes`](#walreplaypageringbytes) | `long` | `-1`, auto: charged to the resident working-set budget (`0` disables, positive caps) | Yes (on the next coordinator activation) |
| [`WalSaturationAcuteOnly`](#walsaturationacuteonly) | `bool` | `true` | Yes (set it globally - see below) |
| [`WalSaturationDispatchTimeoutThreshold`](#walsaturationdispatchtimeoutthreshold) | `int` | 1 | Yes (global; read from the default options) |
| [`WalSaturationFlushLatencySampleWindows`](#walsaturationflushlatencysamplewindows) | `int` | 3 | Yes (global; read from the default options) |
| [`WalSaturationFlushLatencyThreshold`](#walsaturationflushlatencythreshold) | `TimeSpan?` | `null` (disabled) | Yes (the classifier reads the default options; a per-tree value sets only that tree's trip threshold - see below) |
| [`WalSaturationMaterialiserLagSampleWindows`](#walsaturationmaterialiserlagsamplewindows) | `int` | 3 | Yes (global; read from the default options) |
| [`WalSaturationMaterialiserLagThreshold`](#walsaturationmaterialiserlagthreshold) | `TimeSpan?` | 30 seconds | Yes (global; read from the default options) |
| [`WalDrainLagConsumerFreshness`](#waldrainlagconsumerfreshness) | `TimeSpan` | 5 minutes | Yes (global; read from the default options) |
| [`WalDrainLagHolderLogInterval`](#waldrainlagholderloginterval) | `TimeSpan?` | 10 minutes | Yes (global; read from the default options) |
| [`WalSaturationMaterialiserPinLatencySampleWindows`](#walsaturationmaterialiserpinlatencysamplewindows) | `int` | 3 | Yes (global; read from the default options) |
| [`WalSaturationMaterialiserPinLatencyThreshold`](#walsaturationmaterialiserpinlatencythreshold) | `TimeSpan?` | `null` (disabled) | Yes (global; read from the default options) |
| [`WalSaturationProviderFailureRateThreshold`](#walsaturationproviderfailureratethreshold) | `int` | 1 | Yes (global; read from the default options) |
| [`WalSaturationRecoveryWindow`](#walsaturationrecoverywindow) | `TimeSpan` | 1 second | Yes (global; read from the default options) |
| [`WalSaturationRecoveryReleaseBatch`](#walsaturationrecoveryreleasebatch) | `int` | 16 | Yes (global; read from the default options) |
| [`WalSaturationSampleInterval`](#walsaturationsampleinterval) | `TimeSpan` | 200 milliseconds | Yes (global; read once at silo start) |
| [`WalSaturationThrottledRatio`](#walsaturationthrottledratio) | `double` | 0.75 | Yes (global; read from the default options) |
| [`WalAdmissionSaturationWaitBudget`](#waladmissionsaturationwaitbudget) | `TimeSpan` | 5 seconds | Yes |
| [`SetManyFanOutBudget`](#setmanyfanoutbudget) | `TimeSpan` | 30 seconds | Yes |
| [`SetManyEnvelopeBudget`](#setmanyenvelopebudget) | `TimeSpan` | `Timeout.InfiniteTimeSpan` (unbounded) | Yes |
| [`WalAdmissionSaturationCallBudget`](#waladmissionsaturationcallbudget) | `TimeSpan` | 15 seconds | Yes |
| [`WalThrottledAdmissionPace`](#walthrottledadmissionpace) | `TimeSpan` | 25 milliseconds | Yes |
| [`ReplicationClockFloorLag`](#replicationclockfloorlag) | `TimeSpan` | 60 seconds | Yes |
| [`WalStorageProvider`](wal-storage-providers.md) | `Func<string, IWalStorageProvider>?` | `null` (DI default) | Yes |

### Timeout and budget ceiling

The timeout, budget and cadence options the runtime arms as timers - `ActivationReadyTimeout`, `BulkAppendCatchUpBudget`, `CompactionShardTickInterval`, `DigestPublishTimeout`, `EmptyTreeProbeBudget`, `HotShardSampleInterval`, `LeafReplayBarrierWaitBudget`, `MaxScanPageStallDuration`, `SetManyEnvelopeBudget`, `SetManyFanOutBudget`, `ShardForwardTimeout`, `ShardHealingInterval`, `StarvationDriveBudget`, `StorageUsageRollupBudget`, `WalAdmissionSaturationCallBudget`, `WalAdmissionSaturationWaitBudget`, `WalAppendDispatchTimeout`, `WalDrainBudget`, `WalFlushPreflightTimeout`, `WalFlushTimeout`, `WalSaturationSampleInterval` and `WalThrottledAdmissionPace` - must be at most `0xFFFFFFFE` milliseconds (about 49.7 days), the longest wait a .NET timer accepts and the longest period an Orleans grain timer accepts (`CompactionShardTickInterval`, `HotShardSampleInterval` and `ShardHealingInterval` are grain-timer periods). Options validation rejects a longer finite value such as `TimeSpan.MaxValue`, which would otherwise pass and then fail every operation that armed it. Where an option documents `Timeout.InfiniteTimeSpan`, use that to remove the bound instead.

That list is not every cadence the runtime arms. The storage-usage poller and the WAL garbage collector clamp a longer `StorageUsagePollInterval`, `StorageUsageDeepPollInterval`, `WalGcInterval`, `WalGcMinInterval` or `WalGcStartupDelay` to the same ceiling instead of rejecting it, so each wakes at least that often.

### Structural sizing (registry-pinned)

`MaxLeafKeys`, `MaxInternalChildren`, and `ShardCount` used to live on `LatticeOptions` but are now pinned per-tree on the tree's registry entry. They are seeded from built-in defaults on first tree use (128 / 128 / 64) and can be changed through:

- `ILattice.ResizeAsync(newMaxLeafKeys, newMaxInternalChildren)` - see [Tree Sizing](tree-sizing.md#resizing-an-existing-tree). Runs online; empty-tree fast-path if no data exists.
- `ILattice.ReshardAsync(newShardCount)` - see [Online Reshard](online-reshard.md). Grows or shrinks the physical shard count online; an empty tree is re-pinned directly (fast-path).
- Pre-pinning the sizing explicitly before the tree's first use with `ILatticeTreeAdmin.CreateTreeAsync(treeId, shardCount, maxLeafKeys, maxInternalChildren)` from [Orleans.Lattice.Api.TreeAdmin](../lattice.api.treeadmin/README.md). Creation is idempotent, and the supplied sizing is honoured only when the call registers the tree for the first time.
- Declaring it in an installed app's manifest ([Orleans.Lattice.Apps](../lattice.apps/README.md)), whose per-tree `shardCount`, `maxLeafKeys`, `maxInternalChildren`, `walPartitions` and `virtualShardCount` pins are applied when the install first registers each tree the app creates; a tree that already exists keeps its pinned structure.

### Virtual shard space (constant)

The virtual shard space is 4096 virtual slots for every tree except one created by an installed app whose manifest declares a `virtualShardCount` (see [Orleans.Lattice.Apps](../lattice.apps/README.md)): that tree's persisted [`ShardMap`](tree-registry.md#shard-map) is created with the declared slot count when the tree is first registered, and routing always hashes over the slot count the tree's map holds. A resize carries that map over to the resized copy and a reshard keeps its slot count, so the declared count is not lost to either, and a reshard target cannot exceed it. At the default, keys hash into `[0, 4096)`, and the per-tree `ShardMap` collapses ranges of virtual slots onto physical shards. This indirection decouples logical key routing from the physical shard count, enabling adaptive shard splitting without rehashing existing keys.

The default identity map (virtual slot `i` routed to physical shard `i % ShardCount`) reproduces the legacy `hash % ShardCount` routing exactly only when the pinned `ShardCount` divides 4096 evenly. That is a property of the arithmetic, not a checked invariant: `ShardMap.CreateDefault` rejects only a non-positive shard count or one larger than the virtual space, so a count that does not divide 4096 still routes every slot to a shard but no longer reproduces `hash % ShardCount`. The 4096 default is a compile-time constant - a tree with no persisted `ShardMap` routes over it, so changing it in source would re-route that tree's keys, and it is treated as a breaking wire-format change.

### `AdmissionAdvisoryBytes`

Optional non-enforcing advisory ceiling, in bytes, on a tree's estimated storage footprint (the same total `MaxEstimatedBytes` is checked against), used to right-size [`MaxEstimatedBytes`](#maxestimatedbytes) before turning enforcement on. `null` (the default) disables the byte advisory dry-run signal. When set it must be at least `1` (enforced by the options validator). A tree over this ceiling is flagged by the `orleans.lattice.admission.over_advisory` gauge, and each call this ceiling *would* have rejected increments `orleans.lattice.admission.would_reject` (dimension `bytes`) once - counting only the write calls that check the enforcing caps, listed under [`MaxEstimatedBytes`](#maxestimatedbytes) - but the advisory itself never rejects a write. Resolvable per tree.

```csharp verify
// Dry-run a 512 MiB byte ceiling: no rejections, just the would-reject signal.
siloBuilder.ConfigureLattice("bulk-ingest", o => o.AdmissionAdvisoryBytes = 512L * 1024 * 1024);
```

See [Metrics](metrics.md#per-tree-admission-control) for the advisory-first-then-enforce adoption workflow.

### `AdmissionAdvisoryLiveKeys`

Optional non-enforcing advisory ceiling on a tree's live (non-tombstone) key count, used to right-size [`MaxLiveKeys`](#maxlivekeys) before turning enforcement on. `null` (the default) disables the live-key advisory dry-run signal. When set it must be at least `1` (enforced by the options validator). Drives the same non-rejecting `orleans.lattice.admission.over_advisory` and `orleans.lattice.admission.would_reject` (dimension `keys`) signals as [`AdmissionAdvisoryBytes`](#admissionadvisorybytes), for the key dimension. Resolvable per tree.

```csharp verify
// Dry-run a 1,000,000 live-key ceiling before enforcing it.
siloBuilder.ConfigureLattice("bulk-ingest", o => o.AdmissionAdvisoryLiveKeys = 1_000_000);
```

### `AsyncBatchLeafSplitCompletion`

Whether a batch write that leaves a leaf over capacity is acknowledged before the leaf divides, as a point write under concurrent load is (default: `false`; [#6942](https://github.com/NSTA1/Orleans.Lattice/issues/6942)). It has no effect while [`AsyncLeafSplitCompletion`](#asyncleafsplitcompletion) is `false`.

**When off:** the batch write divides the leaf before it returns. No operation waits for that division, and operations that run beside it are answered correctly.

**When on:** the batch write offers the division to its shard root, as described under [`AsyncLeafSplitCompletion`](#asyncleafsplitcompletion). The shard root takes it even when no other write is in flight. Batch writes return sooner, but scans, counts, conditional writes and topology changes on that shard then wait for the division, and calls queued behind one of those wait with it, by-key reads included.

What it costs and gains, measured on one machine with one silo and two shards:

- **Shards kept saturated by four batch writers:** batch throughput rose by about 10% and the median batch took about a quarter less time. The p99 of point reads and atomic writes rose by about 30%, that of point writes by about 25%, and the median point read took more than twice as long.
- **Two batches a second:** the median batch took about a third of the time, and the p99 of the other operations did not change measurably.

Turn it on for a tree whose load is mostly batch inserts and whose other callers tolerate slower tails:

```csharp verify
siloBuilder.ConfigureLattice("bulk-ingest", o => o.AsyncBatchLeafSplitCompletion = true);
```

This option can be changed at any time; a leaf reads it with the rest of its resolved options.

### `AsyncLeafSplitCompletion`

Whether a point write under concurrent load that leaves a leaf over capacity ([`MaxLeafBytes`](#maxleafbytes) or the tree's key-count bound) is acknowledged before the leaf divides (default: `true`). For batch writes see [`AsyncBatchLeafSplitCompletion`](#asyncbatchleafsplitcompletion). A division captures the write-ahead log's heads, drains the commits admitted before them, persists its intent, opens the new sibling's hand-off marker, moves the upper half of the rows, closes the marker, and then needs its separator linked into a parent - several storage round trips. Run inline, all of them land on the one write that tipped the leaf over, which is what lifts write p99 on a growing tree.

When on, such a write offers the division to its shard root. The shard root takes it only while it has another write in flight, a batch write included; the write is acknowledged at once, and the shard root then has the leaf divide and links the new sibling, exactly as it links a division a write returns. Scans, counts, statistics, conditional writes and topology changes on that shard wait for a division the shard root is running, as they waited for a point write that divided inline, so none of them sees that division half-done. By-key reads do not wait: the leaf sends a read for a moved key on to its new leaf, so they are answered correctly while the division runs ([#6958](https://github.com/NSTA1/Orleans.Lattice/issues/6958)). No operation waits for a batch write that divides inline. Beside one, point reads, conditional writes and typed CRDT writes are still answered correctly, because the leaf sends a call for a moved key on to its new leaf ([#6951](https://github.com/NSTA1/Orleans.Lattice/issues/6951), [#6965](https://github.com/NSTA1/Orleans.Lattice/issues/6965)). So are scans and counts, because a dividing leaf also answers for the rows it is moving ([#6966](https://github.com/NSTA1/Orleans.Lattice/issues/6966)). While a rolling upgrade from v10.6.0 is under way, a scan or a count served by an older silo, or one that reaches a leaf on an older silo, can still miss such rows.

That wait is bounded. The shard root lets a waiting operation run before it starts another division, and it holds at most four divisions that leaves asked for at a time, and one more after a large merge, so an operation waits for at most five divisions and their links. A write divides inline when it is a lone point writer, while one of those operations or a deactivation is in progress, while the shard root already holds four divisions, or when it finds its leaf at twice either capacity bound. Merges (replication apply, migration drains and restores) and typed CRDT writes always divide inline. A merge does so once: when it brings more rows than a leaf holds, as an online copy or a shard split does, the shard root divides the halves further afterwards, one leaf after the other, until each is within its limit ([#6997](https://github.com/NSTA1/Orleans.Lattice/issues/6997)). A leaf that such a merge has left over its limit asks for its next division itself about a second later, so this goes on when the shard root restarts, and also when the leaf activates again. A large batch write divides each leaf once, and its leaves can stay over their limit until they are written to again ([#7133](https://github.com/NSTA1/Orleans.Lattice/issues/7133)). An atomic write never divides a leaf, neither with its prepares nor with its commit, so its leaves too can stay over their limit until another write reaches them. One division is in flight per leaf; a division that declines to start or is lost is re-requested after a short back-off, and a leaf that activates with a division it had not finished or seen linked, or that a large merge left over its limit, requests it too. Any other leaf that activates over its limit waits for its next write. See [Leaf Splits](tree-structure.md#leaf-splits).

**When off:** every division runs inside the triggering write, as before, unless the leaf has to read its log first or other writes hold the division up. The leaf then divides shortly afterwards without another write. A large merge then makes all the divisions its rows need, which takes longer. A large batch write divides each leaf once here too, and with this option off a leaf that a large merge left over its limit does not divide by itself when it activates. A leaf that cannot schedule a turn of its own, or whose shard root predates this option during a rolling upgrade, always divides inline.

This option can be changed at any time; a leaf reads it with the rest of its resolved options.

### `AtomicActionRetention`

Retention window for a terminal atomic-action saga's coordinator state (default: 48 hours). Once an `IAtomicActionGrain.ExecuteAsync` plan reaches a terminal outcome, the coordinator retains its persisted progress for this window so that re-issuing the same operation id returns the memoized outcome rather than re-running the plan. After the window expires the coordinator clears its state and a re-issue starts a fresh saga. Minimum effective interval is **1 minute** (Orleans reminder granularity). Set `Timeout.InfiniteTimeSpan` to retain saga state indefinitely. This is the atomic-*action* analogue of the atomic-*write* retention below and is configured independently of it. It is read from the default (unnamed) options, so per-tree overrides do not apply. See [Atomic Actions](atomic-action.md).

### `AtomicWriteRetention`

Retention window for completed `SetManyAtomicAsync` saga state (default: 48 hours). After a saga reaches a terminal state, its coordinator grain retains its persisted progress for this window so duplicate submissions with the same operation ID are idempotent. A retention reminder fires at the end of the window and clears the state. Minimum effective interval is **1 minute** (Orleans reminder granularity); smaller non-infinite values are effectively floored at that granularity. Set `Timeout.InfiniteTimeSpan` to disable automatic cleanup. A single-tree saga resolves the window per tree; everything else that retains state for this window - the cross-tree transaction's coordinator and receiver, the materialised-view cross-tree coordinator, and, with `Orleans.Lattice.Replication`, the cross-cluster saga coordinator, participant and write fence - reads it from the default (unnamed) options. See [Atomic Writes](atomic-writes.md).

This option can be changed freely at any time.

### `AutoSplitEnabled`

Master switch for [adaptive shard splitting](shard-splitting.md). When `true` (the default), the tree's hot-shard monitor periodically polls shard hotness counters and triggers splits when a shard's ops/sec exceeds `HotShardOpsPerSecondThreshold`. When `false`, no autonomic splits occur; the physical shard count then changes only through an explicit `ILattice.ReshardAsync` or [automatic over-split healing](#shardhealingenabled), which is deliberately not gated on this switch.

This option can be changed freely at any time. Turning it off takes effect on the monitor's next sampling pass. Turning it back on resumes a monitor that has run before - on its next sampling pass if its timer is still armed, otherwise on its next one-minute keepalive reminder - but a tree whose monitor has never started, because the tree's grains have only activated while the switch was off, does not start one until those grains next activate.

### `AutoSplitMinTreeAge`

Minimum tree age before the hot-shard monitor begins sampling (default: 60 seconds). Prevents splits during initial bulk-load bursts that would otherwise appear as sustained hot-shard traffic.

This option can be changed freely at any time.

### `CacheTtl`

Minimum time between consecutive delta refreshes from the primary leaf in a leaf's read-through cache, when that primary leaf is activated on another silo. When set to `TimeSpan.Zero` (the default), every such read triggers a delta refresh - the version-vector comparison on the primary is cheap but the RPC overhead remains. Setting a non-zero value allows the cache to serve reads from its local dictionary without contacting the primary, trading freshness for lower read latency.

The TTL does not govern a cache whose primary leaf is activated on the same silo. After its first refresh such a cache compares a revision cookie the primary advances on every state change: while the revision is unchanged it serves from its local dictionary with no refresh at all, and when the revision has moved it refreshes immediately, whatever the TTL. The TTL is therefore a bound on cross-silo refresh traffic.

```csharp verify
// Allow up to 100 ms of staleness for lower read latency
siloBuilder.ConfigureLattice(o => o.CacheTtl = TimeSpan.FromMilliseconds(100));

// Per-tree: aggressive freshness for a real-time tree
siloBuilder.ConfigureLattice("realtime", o =>
{
    o.CacheTtl = TimeSpan.Zero; // refresh on every cross-silo read (default)
});
```

This option can be changed freely at any time. The new TTL takes effect on the next read. A value of `TimeSpan.Zero` preserves the original cross-silo behaviour (refresh on every read).

### `BackgroundDrainLeavesPerPass`

Maximum number of source leaves a background coordinator - the split drain, the cross-tree merge drain, or the online snapshot copy - visits in a single pass before persisting its resume cursor and yielding (default: **64 leaves**).

These walks do not hold a shard root, so unlike an unbounded read walk they cannot head-of-line-block user traffic. What they do hold is their own non-reentrant coordinator, so an unbounded pass over a thousand-leaf shard makes that coordinator unable to answer a progress query or honour a cancellation for the whole sweep, buffers the sweep's working set for its whole duration, and puts the entire sweep at risk from a single interruption. Bounding the pass turns all three into steady background work resumable from a persisted **key** cursor.

Raising it drains faster at the cost of longer individual turns; setting it to `0` or less disables the bound and restores the unbounded walk. It does **not** govern the authoritative post-freeze sweeps in a split's `Swap` / `Complete` phases or a consolidation's `Swap` / `Complete` phases, which are deliberately unbounded - see [Bounded background leaf walks](#bounded-background-leaf-walks) below.

The tombstone compactor, the shard consolidator and the empty-leaf reclaim walk keep their own long-standing per-pass leaf caps ([`CompactionLeafBatchSize`](#compactionleafbatchsize) governs the first and the third, [`ConsolidationDrainLeavesPerPass`](#consolidationdrainleavesperpass) the second) and inherit only the wall-clock net from [`BackgroundDrainMaxDuration`](#backgrounddrainmaxduration). The tombstone compactor inherits that net at two levels: once for its own leaf walk, and once inside each leaf's compaction turn. The shard consolidator also bounds how many donor entries it accumulates into each merge call to the survivor shard; see [`ConsolidationDrainBatchSize`](#consolidationdrainbatchsize).

```csharp verify
// Yield more often on a tree whose coordinators must stay responsive to
// progress queries and cancellation while a large shard drains.
siloBuilder.ConfigureLattice("large-shard-tree", o => o.BackgroundDrainLeavesPerPass = 16);
```

This option can be changed freely at any time. It takes effect on the next pass.

### `BackgroundDrainMaxDuration`

Wall-clock safety net for a single background coordinator drain pass (default: **10 seconds**). When a pass has spent this long it persists its resume cursor and yields at the next leaf boundary that offers one.

[`BackgroundDrainLeavesPerPass`](#backgrounddrainleavesperpass) is the primary, deterministic bound; this covers the case a leaf count cannot, where a small number of leaves are individually very slow - cold activations rehydrating large snapshots, or a fan-out merge into many target shards. Set to `TimeSpan.Zero` to disable it and rely on the leaf count alone.

The **empty-leaf reclaim walk** inherits this same net. Reclaim is the one walk here that does hold a shard root's turn, so it is the walk where the distinction matters most: its leaf bound counts probes, and the cost of a probe varies by orders of magnitude between a warm activation and a cold one rehydrating from storage, so a probe budget tuned for a warm shard is not a time bound on a cold one. A pass has been observed holding a shard root for **59.2 seconds** with a user scan enqueued behind it, which is head-of-line blocking on that shard for the whole of it. Because queue wait falls outside the scan's own page-fill ceiling, that surfaces to the caller as an Orleans `TimeoutException` rather than as a stall the scan can report on itself. See [How fast a shard actually heals](tree-structure.md#how-fast-a-shard-actually-heals).

Every pass logs its elapsed time, probe count, fold count and stop reason at information level, including passes that fold nothing, so the bound can be seen binding in the field rather than only asserted in a test.

A **single leaf's tombstone-compaction turn** runs under this net as well, which is the one place it bounds work *inside* a leaf rather than a walk across leaves. A leaf's reap loop awaits one WAL append per condemned entry, so its cost scales with the tombstone count and an unbounded turn overran the request timeout on exactly the leaves that most needed compacting. Reusing this net rather than adding a knob keeps the budgets on that path reconcilable: at the default a turn stops issuing new appends after 10 seconds and the append already in flight can block for the whole 15-second storage busy window, giving a 25-second worst case against Orleans' 30-second timeout. Raising this much past 15 seconds spends that margin. A truncated turn still reaps at least one condemned entry, and every entry it reaps stays reaped, so each pass finds strictly fewer condemned entries than the one before until the leaf drains; the turn reports itself incomplete so the coordinator keeps the leaf nominated; see [Tombstone Compaction](tombstone-compaction.md#a-leaf-pass-is-bounded).

The orphaned-leaf passes - `ILattice.InspectOrphanedLeavesAsync`, `SurveyOrphanedLeavesAsync` and `RepairOrphanedLeavesAsync` - run under this net too. Each shard batch holds the shard root's turn and yields once it has spent this long, and the tree-level call checks the same budget between shard batches, so one call is bounded by roughly twice this value (about 20 seconds at the default). See [Driving a pass to completion](api.md#driving-a-pass-to-completion).

It also sizes the **slice** an online resize drives its snapshot drain in. Each slice copies for this long, capped at 10 seconds so it returns well inside Orleans' 30-second response timeout, then persists every shard's resume key and hands the snapshot's turn back so its keepalive reminder is not starved. Because that bound is load-bearing for the caller, `TimeSpan.Zero` does not disable it: a zero value falls back to the 10-second cap. See [Tree Sizing](tree-sizing.md#how-it-works).

This option can be changed freely at any time.

### Bounded background leaf walks

The background walks below traverse a shard's leaf chain. Each is either **work-bounded and resumable** or **deliberately atomic**, and which one it is follows from what the surrounding protocol needs rather than from how long the walk happens to be. Most run on a background coordinator. Empty-leaf reclaim, the moved-away seal and the tree purge instead run on the shard root itself, so a call to that shard that does not interleave with them - a range-scan page, for example - waits behind them. Of those three only reclaim is bounded, which is why its bound is the one a user request feels directly:

| Walk | Bounded? | Why |
|---|---|---|
| Split `Drain` phase | Yes | Routing still points every moved slot at the source, and the walk already flushed to the target in batches, so a pass boundary makes nothing newly observable. |
| Split `Swap` / `Complete` final sweeps | No | Each makes the target provably equal to the source's final committed state immediately around the routing flip. The source is frozen for the moved slots, so extra time cannot change what the sweep reads - only how long routing is in flux. |
| Split retroactive prepared-mutation sweep | No | The `Drain` phase that follows imports pre-saga values into the target; the destination-side shadow markers this sweep installs are what stop a reader surfacing one of them. A half-finished sweep would leave markers installed for some in-flight sagas and not others. Its recovery contract is also "re-run the whole sweep", which is what makes its per-snapshot status re-check sound for every leaf. |
| Cross-tree merge drain | Yes | The merge has never been atomic - it merges each leaf's delta as it goes - and its contract is convergence, not a point-in-time image. |
| Online snapshot copy | Yes | An online snapshot is a converging mirror, not a point-in-time image: shadow-forwarding mirrors concurrent writes onto the destination throughout, and shards are already copied one at a time across ticks. |
| Offline snapshot copy | No | The destination shard is assembled bottom-up by a single bulk load, which by contract needs the complete sorted entry set and an empty destination, so there is no intermediate position to resume from. The source is quiesced for the copy's duration. |
| Tombstone compaction | Yes | Per-leaf compaction is idempotent and independent. |
| Empty-leaf reclaim | Yes | A fold is a complete, independently correct unlink; a pass boundary between two folds leaves the chain in a state no reader can distinguish from one where the pass simply had less work. Unlike every other bounded row, this walk holds the **shard root**, so its bound is the only configurable limit on how long a user read or write waits behind a background walk. |
| Consolidation `Drain` phase | Yes | The donor still serves traffic and still shadow-forwards; the survivor's copy only becomes authoritative in `Swap`. |
| Consolidation `Swap` / `Complete` final sweeps | No | Both run inside the freeze window, where nothing they read can change and holding the window open across ticks is a real availability cost. |
| Moved-away seal | No | In a split's or a consolidation's `Swap`, before the shard giving up the moved slots starts rejecting them, its shard root marks every leaf in its chain as having moved those slots away. In a consolidation the surviving shard, which usually sealed the same slots itself when the donor was split out of it, then lifts that seal from its own leaves the same way before the routing flip. Each runs in one turn from the first leaf to the last, because a half-installed seal errs in the dangerous direction: a leaf that is already sealed reports a key its shard still owns as absent. Its recovery contract is to re-run the whole walk, which is idempotent. The per-leaf writes go out a fixed 32 at a time, and no option bounds the walk. After its write each leaf is asked for the leaf behind it again, so a leaf born by a division during the walk is reached as well. |
| Tree purge | No | It runs only on a deleted tree, whose reads and writes already throw, so a request it delays could not have succeeded anyway. It is also destructive, so it has no position to resume from: clearing a leaf removes the sibling pointer that leads to the next one, which is why the walk reads that pointer first. |

Every resumable walk records its position as a **key**, never a leaf grain id. Orleans grains are virtual, so an id persisted across a pass boundary can activate a fresh, empty grain whose sibling pointer is null - a resumed walk would conclude it had reached the end of the chain and stop, silently leaving the rest of the shard unvisited with no exception, metric or log line to show for it. A key is always re-descended onto whichever leaf now owns it, so a leaf that has been split, or reclaimed, between two passes cannot truncate the sweep. (Empty-leaf reclaim holds its key cursor in the shard root's activation rather than in persisted state, so it restarts at the head of the chain when the activation recycles. That is correctness-neutral: the cursor only decides where a pass begins, never what it is willing to fold.)

A walk yields only where it can name that position - the visited leaf's exclusive high bound, which is exactly where the next leaf begins. A leaf that declares no usable high bound is not a stopping point: the walk keeps going rather than stop without a resume position, so a misconfigured bound degrades to the unbounded walk rather than to a truncated sweep.

Each deliberately-atomic walk is instead made *attributable*: when it holds its grain for more than ten seconds it logs a warning naming the operation and the leaf count, so a stalled grain explains itself rather than surfacing only as a flood of Orleans long-request warnings.

### `CompactionLeafBatchSize`

Maximum number of leaves the tombstone-compaction coordinator visits within a single shard before yielding for one `CompactionShardTickInterval`. Default **64 leaves**, floor **1**. The leaf walk resumes on the next timer tick from a persisted in-shard cursor, so progress survives silo crashes the same way the shard cursor does. This is the **dominant control on peak concurrent leaf activations during a pass**: with batching, peak activations are bounded by `CompactionLeafBatchSize * (CollectionAge / CompactionShardTickInterval)` regardless of tree size. The default 64 reproduces pre-batching behaviour exactly on shards with <= 64 leaves (the common case). Values below 1 are clamped to 1 with a one-shot warning per tree per process. Snapshotted at pass start; changing the option mid-pass does not reshape the in-flight pass.

```csharp verify
// Cut peak concurrent leaf activations by yielding more aggressively
// within each shard. Trades pass wall-clock for activation headroom.
siloBuilder.ConfigureLattice("activation-sensitive-tree", o => o.CompactionLeafBatchSize = 16);
```

For the relationship between `CompactionLeafBatchSize` and `CompactionShardTickInterval`, the multiplicative activation-pressure bound, and the worked-example table, see **[Tombstone Compaction - `CompactionLeafBatchSize`](tombstone-compaction.md#compactionleafbatchsize)**.

### `CompactionShardTickInterval`

Gap inserted between consecutive per-shard ticks during a tombstone-compaction pass. Default **500 milliseconds**, floor **100 milliseconds**. The cadence is a scheduler-fairness knob and the **dominant control on activation pressure during a pass** - lowering it shortens the pass but raises the peak concurrent leaf activation count. The cadence is snapshotted at the start of each pass and can be changed freely at any time; the next pass picks up the new value. The value is the pass's grain-timer period, so options validation rejects one above about 49.7 days; see [Timeout and budget ceiling](#timeout-and-budget-ceiling). The default was lowered from 2 s to 500 ms once the dirty-leaves fast path landed - on a tree with no recent deletes a pass activates only the shard root grains, so the tighter cadence is safe to ship by default.

For the worked-example trade-off table, the activation-pressure model, the relationship to `GrainCollectionOptions.CollectionAge`, and operator-triage guidance (use `ILattice.CompactShardAsync` for "compact one shard fast"), see **[Tombstone Compaction - `CompactionShardTickInterval`](tombstone-compaction.md#compactionshardtickinterval)**.

### `ConsolidationDrainBatchSize`

Maximum number of donor entries the online shard consolidator accumulates into a single merge call to the survivor shard while it drains a donor (default: **128 entries**; 1024 up to v10.6.0). Larger values reduce per-call overhead; smaller values bound peak memory on the coordinator silo and the size of the Orleans grain message. Each call has to answer within the Orleans response timeout (30 seconds by default), and the last step of a fold starts again from the donor's first row if one does not. So on very slow storage a large value can make a fold repeat that step for as long as storage stays slow, while the donor's keys are refused; lower the value further there ([#7158](https://github.com/NSTA1/Orleans.Lattice/issues/7158)). The drain is idempotent under any chunking - re-running converges by CRDT last-writer-wins - so this is purely a cost knob and never a correctness input. The options validator rejects a value below `1`, because a fold that flushes no entries could never drain its donor.

This option can be changed freely at any time. The consolidator reads it at the start of each drain pass, so a new value applies from the next pass.

### `ConsolidationDrainLeavesPerPass`

Maximum number of donor leaves the online shard consolidator visits in a single background drain pass before persisting its resume cursor and yielding (default: **16 leaves**). This is what turns consolidating a thousand-leaf donor from one unbounded stall into steady background work: each pass does a bounded amount of drain, records the key it reached, and lets the next timer tick continue, and a crash resumes from that persisted key instead of restarting the sweep. Set it higher to consolidate faster at the cost of longer individual turns on the donor's leaves. Each pass also inherits the wall-clock net of [`BackgroundDrainMaxDuration`](#backgrounddrainmaxduration).

The options validator rejects a value below `1`. Unlike [`BackgroundDrainLeavesPerPass`](#backgrounddrainleavesperpass), where `0` or less disables the bound, a pass that visits no leaf would leave a fold sitting in its drain phase indefinitely rather than disabling anything. To stop automatic healing admitting new folds, set [`MaxConcurrentShardConsolidations`](#maxconcurrentshardconsolidations) to `0` or [`ShardHealingEnabled`](#shardhealingenabled) to `false`.

This option can be changed freely at any time; a new value applies to the next pass.

### `CursorIdleTtl`

Sliding idle timeout for every stateful cursor - one opened via `OpenKeyCursorAsync`, `OpenEntryCursorAsync`, `OpenDeleteRangeCursorAsync`, `OpenSnapshotKeyCursorAsync` or `OpenSnapshotEntryCursorAsync`, or the `WherePredicate` variant of any of them (default: 48 hours). Each successful cursor step refreshes the reminder; if it fires without intervening activity the cursor grain clears its persisted state, unregisters the reminder, and deactivates. Minimum effective interval is **1 minute** (Orleans reminder granularity); smaller values are clamped to the floor. Set `Timeout.InfiniteTimeSpan` to disable automatic cleanup - cursors then live until `CloseCursorAsync` is called. See [Durable Cursors](durable-cursors.md).

This option can be changed freely at any time.

### `DefaultLockLeaseDuration`

The lease `ILatticeLockGrain` grants when an acquire supplies a non-positive `LockAcquireRequest.LeaseDuration`, or passes a non-positive duration to `TryAcquireAsync` - that is, when the caller defers to the server default (default: 30 seconds). A holder that neither renews nor releases before its lease elapses has the lock reclaimed and handed to the next FIFO waiter, so this value bounds how long a crashed holder can wedge a lock. The validator requires it to be positive. Both lock options are read from the default (unnamed) options, so per-tree overrides do not apply. See [Distributed lock](distributed-lock.md).

### `MaxLockLeaseDuration`

The ceiling every granted or renewed lease is clamped to (default: 5 minutes). A caller cannot pin a lock for longer than this even by requesting a larger duration - the grant is silently capped - so a misconfigured client cannot hold a contended lock for hours. The validator requires it to be positive and at least `DefaultLockLeaseDuration`.

### `DiagnosticsCacheTtl`

How long the internal diagnostics grain caches a `TreeDiagnosticReport` before assembling a fresh sample (default: 5 seconds). `ILattice.DiagnoseAsync` is an admin-rate API; caching coalesces repeat callers (e.g. dashboards polling every few seconds) so that a single fan-out walks every shard rather than one per call.

Shallow (`deep: false`) and deep (`deep: true`) reports are cached independently. The cache is invalidated immediately when an adaptive split commits, so the next call after a topology change always returns a fresh report.

Set to `TimeSpan.Zero` to disable caching entirely - every call assembles a new report. This is useful in tests or for tight polling scenarios where staleness is unacceptable.

```csharp verify
// Disable caching for a debug tree
siloBuilder.ConfigureLattice("debug-tree", o => o.DiagnosticsCacheTtl = TimeSpan.Zero);
```

This option can be changed freely at any time. The new TTL takes effect on the next `DiagnoseAsync` call.

### `DigestCoalescingWindowMs`

How long (in milliseconds) a leaf defers a pending cross-grain projection-digest publish to its parent internal node, coalescing multiple per-mutation publishes into a single hop (default: `5` - the c2-xxviii measured sweet spot at the c2-iii operating point, a 27% drop in caller-visible `SetAsync` p50). When set to a positive value, the first mutation that changes the leaf's digest arms a one-shot grain timer; subsequent mutations arriving within the window observe the pending timer and skip rescheduling, so N writes share one cross-grain publish to the parent, which the timer sends after the window, outside any write's commit. Only that publish is deferred: the leaf's own running hash still advances in memory on every mutation. It is not written to storage by each write, though; it is persisted with the rest of the leaf's state, normally at the leaf's next checkpoint flush (see [`MaterialiserCheckpointInterval`](#materialisercheckpointinterval)).

Coalescing is scoped to the per-write hot path: sets, deletes and range deletes (`SetAsync`, `SetManyAsync`, `DeleteAsync`, `DeleteRangeAsync`, with their conditional and predicate forms) and typed CRDT delta applies (`ApplyCrdtDeltaAsync`, `ApplyCrdtDeltaManyAsync`), replicated deltas included. Whole-entry merges - the migration drains and shadow-forwarding of splits and consolidations, replicated last-writer-wins writes, tree merges, snapshot copies, restores and bulk loads - and structural events (leaf split, projection rebuild, saga terminal apply, tombstone-reap compaction, checkpoint flush) bypass the window and publish synchronously so operator-tooling oracles (e.g. `RebuildLeafProjectionAsync` followed by `GetLeafProjectionDigestAsync`) observe post-publish state without a settle delay. What a leaf still owes when it has finished reading its log, on opening or later, goes through the window.

The window is ignored on a leaf whose resolved [`MaintainProjectionDigest`](#maintainprojectiondigest) is `false`, because there is then no upward publish to coalesce.

Set to `0` to restore the synchronous-publish shape on every path - useful for tests that issue read-after-write digest oracles against a parent internal node within the same task continuation, or for operators whose downstream consumers depend on bit-exact synchronous publish timing.

```csharp verify
// Restore the synchronous-publish shape for a test tree
siloBuilder.ConfigureLattice("test-tree", o => o.DigestCoalescingWindowMs = 0);
```

This option can be changed freely at any time. A leaf reads the window with the rest of its resolved options when it activates, so a new value takes effect on each leaf's next activation.

### `EventStreamProviderName`

Name of the Orleans stream provider Lattice publishes `LatticeTreeEvent` notifications onto (default: `"Default"`). The same name must be configured on every silo (publishers) and on the client (subscribers); register the provider via the standard `siloBuilder.AddMemoryStreams("Default")` / equivalent durable-stream extension. Only consulted when `PublishEvents` is `true`.

This option can be changed freely at any time. The new value takes effect on the next publish.

### `HotShardConsolidationSkewRatio`

The load-skew ratio at or **below** which a tree counts as uniformly loaded, and is therefore a candidate for automatic over-split healing rather than for a split (default: `1.15`). Skew is `maxShardRate / medianShardRate`, so a perfectly even tree scores exactly `1.0`.

This is the lower edge of the split/heal hysteresis band; [`HotShardMinSkewRatio`](#hotshardminskewratio) is the upper edge. The interval between them is a dead band in which neither loop acts, and it is what stops a tree being split, folded, and split again forever. Options validation **rejects** a configuration in which the two regions could overlap, so the separation is structural rather than a convention two loops politely observe.

**Cost:** none. It is compared against a statistic the healing sweep already computes.

**When off:** there is no "off". Raising it towards `HotShardMinSkewRatio` narrows the dead band and makes healing act on less uniform trees; lowering it makes healing more conservative. To stop healing entirely use [`ShardHealingEnabled`](#shardhealingenabled).

**When an operator would change it:** on a tree whose steady-state load is genuinely a little uneven and which therefore never quite qualifies as uniform, so an over-split tree sits at a permanent backlog. Raise it, but keep it strictly below `HotShardMinSkewRatio`.

### `HotShardMinShardEntries`

Minimum live-entry count a shard must hold before an autonomic split is admitted (default: `1024`). Splitting a nearly empty shard multiplies grain activations and relieves nothing.

**Cost:** one `CountAsync` leaf-chain walk per candidate shard, and only for candidates that already cleared every cheaper admission clause. A uniformly loaded tree produces no candidates and pays for no probes at all.

**When off:** `0` disables the occupancy floor and its probe, restoring the pre-#1834 behaviour in which a hot but nearly empty shard could be split. Negative values are rejected by options validation.

**When an operator would turn it off:** if the occupancy probe is measurably expensive on a very wide tree, or when deliberately pre-splitting a tree that is about to be loaded and is legitimately empty at admission time.

### `HotShardMinSkewRatio`

The load-skew ratio at or **above** which a tree's load counts as concentrated enough for a split to relieve anything (default: `1.5`).

This is the clause that distinguishes a genuine hot shard from a bulk ingest. Rate alone cannot: a bulk write drives *every* shard far above [`HotShardOpsPerSecondThreshold`](#hotshardopspersecondthreshold) at once, and splitting under that shape relieves nothing while permanently multiplying grain activations - which is exactly how a tree ends up with an order of magnitude more shards than it needs. The gate is applied once per pass at **tree** level, not per candidate, because a per-candidate comparison would refuse the second-hottest shard of a genuinely skewed tree and silently regress multi-shard relief.

**Cost:** none beyond a median over the per-shard rates the pass already collected, computed in a pooled buffer.

**When off:** a value at or below `1.0` disables the clause entirely, restoring pure rate-based admission. Note that reverting the shape gate is **not** the same as reverting to the pre-#1834 behaviour: [`MaxPhysicalShardsPerTree`](#maxphysicalshardspertree) and [`HotShardMinShardEntries`](#hotshardminshardentries) are separate clauses that did not exist before, and both must be zeroed as well.

**When an operator would turn it off:** rarely, and only after confirming the refusals really are hot shards rather than bulk ingest - the `orleans.lattice.split.admission.deferred` counter carries a `uniform_load` reason tag that says which. Do not raise the value above roughly `1.6`: an existing regression test splits a two-shard tree at rates 500/800 (a skew of 1.6), so a higher default would break legitimate hot-shard relief.

### `HotShardOpsPerSecondThreshold`

The ops/sec threshold on a single shard that triggers an adaptive split (default: 200). Lowering this value makes the system more aggressive about splitting; raising it allows shards to absorb more load before splitting.

This option can be changed freely at any time.

### `HotShardSampleInterval`

How often each tree's hot-shard monitor - the per-tree sampler that decides when to trigger an adaptive split - polls every shard's hotness counters (default: 30 seconds). Shorter intervals increase detection responsiveness at the cost of more grain calls. A non-positive value falls back to the 30-second default. The value is the monitor's grain-timer period, so options validation rejects one above about 49.7 days; see [Timeout and budget ceiling](#timeout-and-budget-ceiling).

This option can be changed freely at any time. The monitor arms its sampling timer with this value when it starts, so a new cadence takes effect when the monitor next activates.

### `HotShardSplitCooldown`

Minimum time between consecutive splits of the same shard (default: 2 minutes). Prevents rapid re-splitting before the post-split load distribution has stabilised.

This option can be changed freely at any time.

### `KeysPageSize`

The number of keys (or entries) requested from each shard per page during ordered key scans (`ScanKeysAsync`) and entry scans (`ScanEntriesAsync`) (default: 512). Larger pages reduce the number of grain calls at the cost of larger messages. This is a performance tuning knob and does not affect tree structure. It must be greater than 0; the options validator rejects zero and negative values.

This option can be changed freely at any time. It takes effect on the next scan.

### `LeafCachePreWarmCount`

Number of leaf lookup cache activations each shard root primes when
[`ILattice.WarmUpAsync`](api.md) runs (default: `8`, **enabled**). Paired with
`LeafAccessModelFlushIntervalMs`, which is the coalescing window (in
milliseconds, default `30000`) for persisting the ranking model.

The default matches the shard root's own pre-warm fan-out concurrency, so
warm-up issues exactly one bounded wave of priming calls per shard and never
queues behind its own semaphore: warm-up costs one round trip regardless of how
many shards the tree has. It is one eighth of the hard ceiling of 64, leaving
ample headroom for a deployment with a wider hot set.

The leaf lookup cache is a `[StatelessWorker]` read-through cache. After a silo
restart every activation is cold, so the first read of each leaf pays activation
plus a full delta pull from its primary leaf - a latency spike concentrated on
exactly the leaves a skewed workload reads most. Setting a positive count asks
each shard root to pay that cost up front, at warm-up, off the critical path of
the first real read.

The ranking is not a recency list. Each shard root keeps a bounded **histogram**
of the leaves its reads route to: every routed cache read increments the target
leaf's visit count. At warm-up the histogram is ranked by observed read
frequency - "what fraction of reads land here", rather than "what happened to be
touched last". Under a skewed or cyclic key distribution the two disagree
sharply: a leaf touched once just before shutdown outranks a genuinely hot leaf
under recency, but not under frequency. Measured on held-out synthetic traces
(train on the first half, score against the hot set of the second), frequency
recovered 96% of the true hot set on a Zipf-skewed trace and 98% on a
cyclic/sequential one, against 56% and 53% for a recency list of the same size.

A first-order Markov chain over leaf identities, ranked by personalised
PageRank, was implemented and measured first. It never beat the plain histogram
on any trace - it lost by 12.5 points on the skewed trace and 3.1 on the cyclic
one - because for a chain fitted to a single observed trajectory the empirical
visit vector is already stationary for the fitted matrix, so the ranking pass
reproduced its own input. The transition rows were removed rather than carried
at roughly 100 KB resident per shard-root activation for no ranking benefit.

Bounds, all fixed and independent of the tree's key space:

| Bound | Value | Effect |
|-------|-------|--------|
| Resident tracked leaves | 256 leaves | Coldest 25% pruned when exceeded. |
| Persisted leaves | 64 leaves | Upper bound on `LeafCachePreWarmCount`. |
| Persisted snapshot size | roughly 3 KB | Rides inside the shard root's own state. |
| Pre-warm fan-out concurrency | 8 in flight per shard | Bounded like the shard fan-out it nests inside. |

Operational characteristics:

- **On by default, with `0` as the kill switch.** At `0` no access is tracked,
  nothing is persisted, and warm-up behaves exactly as it did before the option
  existed. Valid values are `0` to `64` inclusive; a value outside that range
  fails options validation. An operator would turn it off to remove
  the per-shard-root model write from a read-saturated box, or to isolate the
  feature while diagnosing a warm-up fault.
- **Zero read-path cost when disabled**, and an O(1) allocation-free record when
  enabled. The read path never awaits a storage write: a grain timer persists the
  model at most once per `LeafAccessModelFlushIntervalMs`, and only when it has
  changed materially - the set of leaves a pre-warm would prime moved, or the
  total observation count at least doubled since the last persisted snapshot. A
  visit count that merely ticked up does not rewrite the shard root's state row,
  so a shard root read only by background maintenance stays write-free. Clean
  deactivation flushes any change once more.
- **Best-effort.** A failure to prime any individual leaf is swallowed, so
  pre-warm can never fail `WarmUpAsync`. `orleans.lattice.warmup.leaf_cache.prewarmed`
  counts the leaves primed successfully, so a failure shows only as a shortfall
  there.
- **Correct silo locality.** The shard root is the only caller of the leaf cache,
  so the stateless-worker activations warm-up creates land on the silo that will
  serve the subsequent reads.
- **Loss bound.** An ungraceful silo kill loses at most one flush window of
  ranking change, and persisted visit counts trail the live ones by less than a
  factor of two. A missing or stale model simply pre-warms fewer (or less useful)
  leaves - it can never produce an incorrect read.

Set `LeafAccessModelFlushIntervalMs` to `0` to persist the model only on clean
deactivation: free under read load, but the model is lost entirely on an
ungraceful kill.

See [Metrics](metrics.md) for the three instruments this feature publishes.

Both options can be changed freely at any time; they take effect on each shard
root's next activation.

### `LeafHydrationResidentBytes`

Ceiling on the resident footprint of a partially hydrated leaf's snapshot, in bytes (default: 1 MiB). Once a leaf's materialised ranges exceed it, the least recently used **clean** hydrated blocks are evicted. Only applies when [`LeafPartialHydrationEnabled`](#leafpartialhydrationenabled) is on.

The default sits above the mean payload leaf measured on the reference deployment and roughly eleven times its mean metadata leaf, so an ordinary leaf hydrates on demand and never evicts; the bound bites only on leaves materially larger than the measured shape.

**Cost:** an eviction re-reads the evicted range from the frame if it is needed again. A block that has taken a mutation is pinned for the rest of the activation and is never evicted, so eviction can never lose a write or resurrect a removal.

**When off:** `0` means unbounded - hydrate on demand and never evict. That is not a kill switch for the mechanism, only for its eviction half. Negative values are rejected by options validation.

**When an operator would change it:** raise it on a read-heavy tree with very large leaves whose working set is being evicted and re-read; set it to `0` when memory is plentiful and the re-read cost matters more than the footprint.

**Interaction with `MaxLeafBytes`:** the leaf read, digest and freeze seams walk bounded key windows rather than the whole cache, and that bounds peak residency only because eviction can shed a window once the walk has moved past it. Eviction only runs while the resident footprint exceeds this budget, so a budget that is unbounded (`0`) or is not materially smaller than `MaxLeafBytes` sheds nothing: those walks stay windowed in shape and become whole-leaf in cost. The lazy hydration frame is retained across a completed ranged hydration rather than released, so in that regime the frame's bytes sit on top of a fully resident leaf. The degradation is silent - every seam still returns the same answer - so the silo logs a one-shot advisory per tree naming both configured values when this budget is unbounded or is at or above a tenth of `MaxLeafBytes`. It is a performance advisory, not a rejection: the configuration is legitimate on a host with ample memory, and nothing is clamped. To restore the bound, set this budget well below `MaxLeafBytes`.

### `LeafPartialHydrationEnabled`

Whether a leaf activating from a binary snapshot attaches the frame as a lazily hydrated backing store instead of decoding every row up front (default: `true`).

This is what stops activation cost being a function of blob size. The cache reports the whole snapshot's row count, footprint, and live count immediately, so nothing observable distinguishes it from a fully decoded cache; entry ranges are materialised out of the frame only as reads require them. A key-addressed read materialises the one block holding the key; `ContainsKey` answers from the frame's index table and materialises nothing.

**Cost:** a seek and a bounded decode on the first read of each range, instead of one whole-blob decode at activation. A leaf that takes a **write** while maintaining its projection digest still materialises in full, because the canonical full-walk hash cannot be folded over rows the leaf has not read - so the saving is on the read-dominated cold-start path, which is the path that matters here.

**When off:** the rehydrate decodes every row up front, exactly as it did before the mechanism existed. The switch is read once per rehydrate and touches no persisted shape, so it is safe to flip in either direction on a running deployment and needs no migration.

**When an operator would turn it off:** to isolate the mechanism while diagnosing an activation-path fault, or on a workload whose every activation reads the entire leaf anyway, where the seeks are pure overhead.

### `LeafProjectionRetention`

Age beyond which a leaf's persisted projection checkpoint counts as stale at activation (default: 7 days). It is an advisory cost signal, like [`MaxLeafReplayEntries`](#maxleafreplayentries), not a recovery trigger: an old checkpoint does not imply the WAL has been trimmed, so when the log still covers the window the leaf needs it tail-replays and converges normally, and only a genuine trim past the checkpoint consults [`ProjectionRebuildPolicy`](#projectionrebuildpolicy). The activation path currently supplies no checkpoint age - the persisted checkpoint carries no capture timestamp - so this trigger never fires from activation today; the option is retained because it is public API and the detector honours it for any caller that does supply an age. Set to `Timeout.InfiniteTimeSpan` to disable the age-based trigger; any other non-positive value is rejected by options validation.

This option can be changed freely at any time.

### `LeafRetirementRetryDeadline`

How long a write blocked by a leaf-retirement latch keeps retrying before it fails (default: **2 seconds**).

Empty-leaf reclaim latches a leaf closed for the handful of grain calls between deciding to fold it and clearing its state. A write routed to that leaf inside the window is **refused, never applied**: applying it would put a record into state that is about to be destroyed. Refusing is what makes the fold safe, but on its own it would turn every write unlucky enough to arrive during an ordinary fold into a caller-visible error. This deadline is what closes that gap - the write retries with exponential backoff and jitter until the latch clears and the range is served by the leaf that now owns it.

The default is derived from two regimes rather than picked:

- **Transient regime.** The latch is held across the compare-and-swap and the routing retirement, and the latter makes up to three attempts at its parent call, so the window's ceiling is four grain calls: sub-millisecond co-located, single-digit milliseconds cross-silo, plus scheduling jitter. Tens of milliseconds is a generous reading, and 2 seconds clears that by about two orders of magnitude, so jitter alone can never exhaust it.
- **Stuck regime.** If those calls are instead hitting the Orleans response timeout (30 seconds by default), the same arithmetic gives about two minutes. The default deliberately does **not** cover that. A fold blocked for minutes is an outage, not a transient overlap, and a write that inherited its wait would exceed any caller's own timeout while reporting nothing.

Exhausting the deadline throws. That is the intended behaviour, and it is the entire point of the interlock: it converts a **silent** loss of an acknowledged write into a **loud** failure the caller can retry or surface.

One caveat worth stating plainly, because the safety argument rests on it: waiting is only safe because a retirement latch clears, and the call that reopens an abandoned fold can itself fail. When it does, the latch is held until the leaf deactivates - far beyond any sane value here - and the write fails loudly. That is the correct outcome, but "the latch is guaranteed to clear" is a conditional guarantee, not an unconditional one.

```csharp verify
// Fail fast instead of waiting out a fold: useful in a test suite, where a
// blocked write should surface immediately rather than retry for seconds.
siloBuilder.ConfigureLattice("latency-sensitive-tree", o => o.LeafRetirementRetryDeadline = TimeSpan.FromMilliseconds(500));
```

Lower this only to make a test suite fail fast; raising it trades caller latency under a slow fold for fewer surfaced faults. This option can be changed freely at any time.

### `LeafSnapshotBinaryEncodingEnabled`

Whether a leaf snapshot capture persists its rows as a compact binary frame rather than as the legacy object graph (default: `true`).

The legacy shape persists each row as an object, which under the default JSON grain-storage serializer costs a property-name envelope and a base64 string for every row. The frame collapses that to one length-prefixed buffer of raw value bytes and lets the decode path run without materialising a key string, a base64 buffer, or a scratch array per row. Measured persisted-size reduction ranges from 64% on a leaf of many small rows to 3% on one packed with 4 KiB float32 payloads (where base64 of the payload dominates either way); the decode-allocation and decode-CPU saving is uniform across all shapes and is the larger lever for cold start.

**This switch gates the write side only. Reading is always dual**: a blob is sniffed for the frame's magic prefix on load, so a legacy blob is decoded exactly as it always was. Adoption is therefore by lazy rewrite, never by migration - a leaf whose durable blob is still legacy simply persists a frame the next time it captures naturally. Nothing rewrites a blob eagerly and nothing discards one.

**Cost:** none in steady state. The encode is one buffer allocation per capture.

**When off:** captures persist the legacy row graph again, byte for byte. Blobs already written as frames stay readable, because the read path does not consult this switch.

**When an operator would turn it off - and this is the case that matters.** Set it to `false` **before** rolling back to a build that predates the frame. Such a build has no dual-read and would see a frame-carrying blob as an **empty row set**, which is data loss rather than a slow start, because the coverage-gated WAL garbage collector has been authorised to trim the prefix that snapshot covers. Turning the switch off pins new captures to the legacy shape so the rollback target can read them; leave it off until every leaf has captured at least once, then roll back.

### `LeafSnapshotMaxCoverageLagSeconds`

Upper bound, in seconds, on how long an active leaf may leave its durable snapshot coverage lagging behind its projection checkpoint (default: 300; `0` disables). A leaf that has been active this long with any partition's checkpoint ahead of the coverage its durable snapshot records drives a capture, closing the gap. The same check also publishes the leaf's durable pin when it has fallen below `min(persisted checkpoint, coverage)`, without taking a replay permit, so a write-idle leaf does not hold the WAL GC offset floor at a stale pin (issue #3599). It exists for the leaf that serves only reads: every other capture driver is activation-scoped or write-driven, and reads keep the grain from deactivating, so without this bound its coverage - and with it the WAL GC offset floor for the whole tree - could lag without limit. A leaf armed for the [live checkpoint advance](wal.md#live-checkpoint-advance) advances its checkpoint over its own writes on this tick, so the capture covers them. A warm activation whose consistent cut advanced its checkpoint without applying any record defers that first persist, capture and pin publish to a point fixed per leaf inside this bound, so leaves woken together after a bulk seed do not all report to the pin shards at once ([#6166](https://github.com/NSTA1/Orleans.Lattice/issues/6166)). The validator accepts `0` to `86400`.

### `LeafCheckpointStallCheckIntervalSeconds`

Interval, in seconds, of the fast check for a leaf whose replay checkpoint has frozen behind its WAL partition (default: 10; `0`, or any value not below [`LeafSnapshotMaxCoverageLagSeconds`](#leafsnapshotmaxcoveragelagseconds), disables the fast check). A materialiser consumer over a quiet source - an aggregation-view leaf with no rows in a partition, say - keeps the checkpoint its last replay claimed while sibling leaves append, and reports that claim as drain lag (issue #6145). The coverage-lag timer runs at this interval instead of the coverage lag, still running its full pass at least once per coverage lag; the fires between check this silo's acknowledged-append timeline for an append beyond a frozen checkpoint and, after three unchanged checks plus up to two of per-leaf jitter, dispatch the same starvation drive the full pass would. The check makes no grain call and allocates nothing, and acts on each piece of evidence once until the checkpoint moves. Appends acknowledged only on another silo are found by the full pass, as before. With the default a frozen consumer drains in 30 to 50 seconds; it is never given up on. A drive dispatched this way publishes the leaf's durable WAL pin, and captures the snapshot that pin needs, at most once per [`LeafSnapshotMaxCoverageLagSeconds`](#leafsnapshotmaxcoveragelagseconds) (issue #6166): during an ingest every resident leaf is driven every few checks, and the pin - a restart backstop and WAL GC trim input, which only retains more WAL when it lags - is still captured and published by the full pass and on deactivation, and the coverage-deficit and zero-coverage repairs still capture on every drive. The validator accepts `0` to `86400`.

### `LeafSnapshotSegmentBytes`

Largest encoded snapshot frame, in bytes, persisted as a single BLOB column (default: 4 MiB). A capture whose frame exceeds it is split into row-aligned segments of at most this size, each in its own `leaf-snapshot-segment` grain-state row, and hydration decodes one segment at a time. This bounds the contiguous allocation on the hydration read path - the storage provider materialises a BLOB column as one array before lattice code runs - rather than the total bytes a leaf holds. The default sits above the Large Object Heap threshold, so ordinary leaves are never segmented. Values below 64 KiB are clamped up rather than rejected. A leaf plans a large capture's segments against its tree's resolved value and stages them itself, but a capture the leaf hands over whole is split by the snapshot store, which is addressed by leaf and carries no tree name and so reads this value from the default (unnamed) options. A per-tree override therefore governs only the leaf-side plan; set it globally so both sides use one window. Splitting needs [`LeafSnapshotBinaryEncodingEnabled`](#leafsnapshotbinaryencodingenabled), which is on by default. See [Tree storage](tree-storage.md#sizing-surface-3---leaf-snapshot-blob).

> **Azure Table grain storage: the default is too large.** Orleans refuses a grain-state row above 983,040 bytes there, and the default splits only above 4 MiB. A snapshot in between cannot be saved while it has that size. That alone loses no data, but the write-ahead log of the whole tree is then no longer trimmed past what that leaf still needs, and it grows. The silo log shows `Data too large to write to Azure table` or `EntityTooLarge` for a `leaf-snapshot` row. If a leaf's snapshot can come near that size, set 256 KiB for the whole silo:

```csharp verify
siloBuilder.ConfigureLattice(opts => opts.LeafSnapshotSegmentBytes = 256 * 1024);
```

With the default 128 keys per leaf that is at about 7 KB per value; with more keys in a leaf, for example after a resize, at smaller values. The setting applies from a leaf's next snapshot on. Reading a stored snapshot does not depend on it. On 10.6.0 and earlier, do not introduce it by restarting one silo after another while clients read: a rolling restart with oversized snapshots can lose rows there ([#6999](https://github.com/NSTA1/Orleans.Lattice/issues/6999)). The leaf then refuses every call, or, without an error, its lost keys read as absent. Stop the cluster and start it with the setting. On later versions a rolling change has not been tested.

So look for these errors before you upgrade from 10.6.0 and before you go back to it, and wait until they have stopped. Keep the setting when you go back. That this is needed for the way back is known by reading the code; a rollback prepared like this has not been tested.

No version can bring back rows that are lost this way. If a later version is the first to open such a leaf, the leaf refuses its calls, so the loss is visible. If a 10.6.0 silo has opened it first, its next snapshot can claim to be complete, and then no version finds the gap any more.

### `MaintainProjectionDigest`

Controls whether each leaf maintains the per-mutation XOR fold and publishes its digest upward to its internal-node ancestors after writing (default: `true`). On the per-write hot path the writes that land within one [`DigestCoalescingWindowMs`](#digestcoalescingwindowms) share a single publish.

When `true` (the default), `ILattice.GetLeafProjectionDigestAsync` returns a pre-folded `O(1)` shard aggregate that operators and chaos tests can poll to detect cross-silo drift. Each leaf mutation costs one in-memory XOR over the entry's contribution. A leaf publishes upward only when its digest has changed. Every internal ancestor that folds a publish rewrites its persisted subtree aggregate, and publishes on to its own parent only when that aggregate changed, re-sending an unchanged one at most once per [`MaterialiserCheckpointInterval`](#materialisercheckpointinterval), so a publish costs at most `O(treeHeight)` writes. With `DigestCoalescingWindowMs` at `0` every digest-changing mutation publishes; otherwise the foreground writes within one window share a publish, while merges and structural events publish immediately (see [`DigestCoalescingWindowMs`](#digestcoalescingwindowms)).

When `false`, leaf mutations take a trimmed path: they LWW-merge the value and bump the delivery sequence but skip both the XOR fold and the upward publication. The persisted `ProjectionHash` is left untouched. `ILattice.GetLeafProjectionDigestAsync` then fast-fails with `InvalidOperationException` at the public surface rather than returning a stale aggregate. Recommended for write-amplification-sensitive deployments that rely on audit logs or external reconciliation for cross-silo state-equivalence and do not poll the digest.

```csharp verify
// Global opt-out:
siloBuilder.ConfigureLattice(opts => opts.MaintainProjectionDigest = false);

// Or per-tree:
siloBuilder.ConfigureLattice("audited-tree", opts =>
{
    opts.MaintainProjectionDigest = false;
});
```

**Disabling is a one-way operation per tree.** The first mutation that lands while maintenance is disabled stamps an irreversible latch on the tree's registry entry (reported as `TreeConfigurationReport.ProjectionDigestPermanentlyDisabled` by the tree-admin configuration read). Once the latch is set, every subsequent activation resolves `MaintainProjectionDigest` as `false` regardless of the per-tree override or the silo-wide default, and `ILattice.GetLeafProjectionDigestAsync` keeps throwing. The latch exists because the digest is an XOR-fold aggregate: any mutation accepted while maintenance was off permanently invalidates the persisted aggregate, and silently re-engaging maintenance would publish a known-stale digest as if it were authoritative. The only way to re-engage digest maintenance for a latched tree is to rebuild it (or its leaf range) from scratch under a fresh registry entry.

**System trees (those whose id begins with `_lattice_`) are always resolved as `false`** regardless of configuration, because system trees are not replicated and have no cross-silo drift-detection consumer.

**Per-tree precedence.** A runtime override persisted on the tree's registry entry - set through `ILatticeTreeAdmin.SetTreeConfigAsync` with `TreeConfigurationUpdate.ApplyMaintainProjectionDigest` - overrides the configured value, whether that comes from a per-tree `ConfigureLattice` override or the silo-wide default; the latch overrides all of them.

See [Projection Rebuild](projection-rebuild.md#opting-out-of-digest-maintenance) for the cost model and the WAL-storage rationale.

### `MaterialiserCheckpointEntries`

Entry-count threshold above which a pending materialiser checkpoint is force-flushed to durable storage even if `MaterialiserCheckpointInterval` has not elapsed (default: 5 000). Together with `MaterialiserCheckpointInterval` this bounds replay cost on a worst-case crash: at most `MaterialiserCheckpointEntries` mutations have to be replayed against the projection on activation. It must be at least 1 (enforced by the options validator).

This option can be changed freely at any time.

### `MaterialiserCheckpointInterval`

How long the leaf-projection materialiser may defer persisting an advancing checkpoint offset before flushing it to durable storage (default: 5 seconds). Combined with `MaterialiserCheckpointEntries`, this controls coalescing of materialiser-side high-water-mark writes: the checkpoint is persisted as soon as **either** threshold is met. Set to `TimeSpan.Zero` to persist on every advance (every-entry mode - strict RTO at the cost of one extra storage write per commit). Set to `Timeout.InfiniteTimeSpan` to disable time-based flushing and rely solely on the entry-count threshold. Any other negative value is rejected by options validation.

A graceful deactivation always force-flushes a pending checkpoint, so a clean silo shutdown loses no progress regardless of interval. A worst-case crash loses up to `MaterialiserCheckpointInterval` x steady-state apply rate of replay work on restart.

The interval is also re-checked on each leaf's coverage-lag tick ([`LeafSnapshotMaxCoverageLagSeconds`](#leafsnapshotmaxcoveragelagseconds)), so a pending advance on a leaf that receives no further advances is still persisted once the interval has elapsed, at the next tick, rather than held until the leaf deactivates.

A leaf's catch-up replay (activation replay or a starvation drive) banks its progress on the interval alone, not on `MaterialiserCheckpointEntries`, and then banks once at its end under the ordinary predicate, so a long catch-up costs a few persists rather than one per entry threshold it scans ([#5851](https://github.com/NSTA1/Orleans.Lattice/issues/5851)). The same interval bounds how long an internal node may hold back an unchanged subtree digest: it re-sends one to its parent at most once per interval, and with `TimeSpan.Zero` it always re-sends. See [Projection Rebuild](projection-rebuild.md).

```csharp verify
// Strict RTO: checkpoint on every advance.
siloBuilder.ConfigureLattice("strict-tree", o => o.MaterialiserCheckpointInterval = TimeSpan.Zero);
```

This option can be changed freely at any time.

### `MaxAtomicActionArgsBytes`

The maximum size, in bytes, of a single custom step's argument payload within an atomic-action plan (default: 32 KiB). A step whose payload exceeds the bound is rejected before the saga starts, so a wire- or storage-supplied payload cannot bloat persisted saga state without bound. Must be positive; the options validator does not check it. It is read from the default (unnamed) options, so per-tree overrides do not apply. See [Atomic Actions](atomic-action.md).

### `MaxAtomicActionSteps`

The maximum number of steps an atomic-action plan submitted to `IAtomicActionGrain.ExecuteAsync` may contain (default: 64). A plan exceeding the bound is rejected before the saga starts, so a pathological plan cannot pin an activation for an unbounded time. Must be positive; the options validator does not check it. It is read from the default (unnamed) options, so per-tree overrides do not apply. See [Atomic Actions](atomic-action.md).

### `MaxCacheValueBytes`

Optional upper bound, in bytes, on the resident **value-payload** memory a single leaf lookup cache activation may hold in its read-through mirror. `null` (the default) leaves the mirror unbounded - it grows to a faithful 1:1 copy of the primary leaf's live entry set, which is the lowest-latency configuration but scales per-silo per-tree memory linearly with the touched-leaf entry count.

When set to a positive value, the cache evicts **value payloads only** (never whole rows) in least-recently-used order once the sum of resident `byte[]` payload lengths would exceed the budget. The per-row metadata envelope (timestamp, delivery-sequence position, tombstone / migration flags, expiry) is always retained, so eviction cannot violate the cursor-based delta-refresh, pending-key, moved-away, or migrated-entry contracts described in [Read Caching](caching.md#value-payload-eviction). A value read that lands on an evicted payload transparently delegates to the primary leaf for the authoritative bytes (one RPC) and is counted as a cache miss; existence checks are answered from the retained metadata with no RPC; hot keys stay resident and continue to serve from memory. Only the value payload is bounded - the retained envelope metadata (tens of bytes per row) is not counted against this budget, so plan for a small fixed overhead per live key on top of the configured budget.

```csharp verify
// Cap each cache activation at 256 MiB of resident value payloads.
siloBuilder.ConfigureLattice(o => o.MaxCacheValueBytes = 256L * 1024 * 1024);

// Per-tree: leave a low-cardinality hot tree unbounded (default) but
// bound a large cold-scan tree so a full sweep cannot pin its whole
// value set in every silo's cache.
siloBuilder.ConfigureLattice("cold-archive", o => o.MaxCacheValueBytes = 32L * 1024 * 1024);
```

Intended as deploy-time configuration; the budget is re-read on each cache refresh so a running silo honours option changes, but toggling it on a warm activation only bounds payloads merged after the change. A `null` budget preserves the original unbounded behaviour. When set it must be at least 1 (enforced by the options validator).

### `MaxConcurrentAutoSplits`

Maximum number of in-flight adaptive splits per tree (default: 2). Because the hot-shard monitor runs once per tree, this limit is enforced independently per tree in a multi-tree cluster.

This option can be changed freely at any time.

### `MaxClusterConcurrentAutoSplits`

Optional cluster-wide ceiling on the total number of autonomic splits that may be in flight concurrently across **all** trees (default: `null` - disabled). Because the hot-shard monitor runs once per tree, `MaxConcurrentAutoSplits` only bounds one tree's splits; in a multi-tenant or many-tree cluster the summed drain I/O from every tree splitting at once can saturate the storage provider even though no single tree exceeds its own cap. Set a positive value to opt in to a singleton admission gate that caps the aggregate concurrent split count; a value below 1 is rejected by options validation.

The cluster ceiling is enforced **in addition to** each tree's `MaxConcurrentAutoSplits` and can only ever **lower** the number of splits a tree triggers, never raise it. When left at its `null` default the gate makes no admission decision, so splitting behaves exactly as it would without the option. The monitor still reports its tree's in-flight split count to the cluster gate while splits are in flight, plus one final call to clear that count once they finish, because the gate is also the cluster's split-activity source - the one `ILatticeAdmin.GetSplitActivityAsync` reads; a tree with no split in flight issues no extra RPC. Admission uses a per-tree heartbeat model: each monitor re-reports its tree's authoritative in-flight split count every pass and the gate expires any footprint that stops being refreshed, so a silo that crashes mid-split has its share of the ceiling reclaimed at expiry instead of wedging splitting cluster-wide.

Per-group tuning composes naturally: low-traffic tree groups clamp their own `MaxConcurrentAutoSplits` down through named options, while a single global `MaxClusterConcurrentAutoSplits` bounds the aggregate.

```csharp verify
// Opt in to a cluster-wide ceiling of 4 concurrent autonomic splits,
// regardless of how many trees are hot at once.
siloBuilder.ConfigureLattice(o => o.MaxClusterConcurrentAutoSplits = 4);

// A low-traffic tree group additionally clamps its own per-tree cap to 1;
// all such trees still share the single global ceiling above.
siloBuilder.ConfigureLattice("cold-archive", o => o.MaxConcurrentAutoSplits = 1);
```

Watch `orleans.lattice.split.in_flight` (summed across the `tree` tag) to size the ceiling, and `orleans.lattice.split.admission.deferred{reason=cluster_cap}` to see whether it is binding (the counter's other reasons fire whether or not the gate is on). This option can be changed freely at any time.

### `MaxConcurrentDrains`

Maximum number of per-shard drains an online snapshot (`ILattice.SnapshotAsync` in `SnapshotMode.Online`) may run concurrently (default: 4). Each drain reads one source shard's leaf chain and bulk-loads it into the corresponding destination shard while live writes keep mirroring onto the destination through shadow-forwarding. Higher values shorten the snapshot at the cost of proportionally more background drain I/O and coordinator memory; values below 1 are treated as 1. The snapshot stays crash-safe and idempotent under any cap, because re-running it converges by last-writer-wins. An online resize drains its snapshot at this concurrency inside each wall-clock-bounded slice (see [`BackgroundDrainMaxDuration`](#backgrounddrainmaxduration)), banking every in-flight shard's resume key when the slice ends.

This option can be changed freely at any time.

### `MaxConcurrentBatchWritesPerShard`

The most batch writes one shard has open at a time (default: 4 096). A `SetManyAsync` or `SetManyWherePredicateAsync` batch that would exceed it is refused with a `LatticeSaturatedException` whose `SaturationSource` is `ShardBatchWrites`, before the shard logs or keeps anything of it. Send it again after a short pause. `null` disables the limit; when set it must be at least `1` (enforced by the options validator).

A shard works on its batch writes side by side. While its log is slow, each further batch is held in memory until its append is confirmed, and without a limit a silo can run out of memory ([#7068](https://github.com/NSTA1/Orleans.Lattice/issues/7068)). A call that gives up waiting leaves its batch open on the shard, and its caller can send the next one, so a few callers are enough to reach the default on a shard that hardly makes progress.

When one of several shards refuses its part of a `SetManyAsync` batch, the call first waits for the other shards, within what is left of [`SetManyFanOutBudget`](#setmanyfanoutbudget). `UnappliedKeys` then names only the keys that were not written. If the budget runs out first, the call fails with `SetManyFanOut` instead, and `UnappliedKeys` also names the keys that may still be written. Both defaults are 30 seconds, so keep the budget below the Orleans response timeout if your callers should always get this answer instead of a plain `TimeoutException`.

- **Counted and refused:** `SetManyAsync` and `SetManyWherePredicateAsync`.
- **Counted but never refused:** the writes of atomic batches. They can exceed the limit.
- **Neither counted nor refused:** point writes, typed CRDT batches, bulk loads, replication, and the copies of a split, merge or resize.
- **The limit counts batches, not their size.** Lower it for a tree with very large batches.

```csharp verify
siloBuilder.ConfigureLattice("bulk-ingest", o => o.MaxConcurrentBatchWritesPerShard = 1024);
```

This option can be changed freely at any time. It is read on each batch write, so a new value takes effect on the next one.

### `MaxConcurrentMigrations`

Maximum number of shard splits (grow) or shard consolidations (shrink) an online reshard (`ILattice.ReshardAsync`) may drive concurrently (default: 4). Each split drains one physical shard's upper-half virtual slots into a newly allocated target shard, and each fold drains one shard into an adjacent survivor; running several in parallel shortens the reshard at the cost of proportionally more background drain I/O. Values below 1 are treated as 1. Splits driven by a reshard are independent of autonomic splits, so this cap and [`MaxConcurrentAutoSplits`](#maxconcurrentautosplits) compose additively. A shrink's folds are bounded by this option, not by [`MaxConcurrentShardConsolidations`](#maxconcurrentshardconsolidations), which governs automatic healing only.

This option can be changed freely at any time.

### `MaxConcurrentShardConsolidations`

How many online shard consolidations (folds) may be in flight against one tree at a time (default: `1`).

Automatic over-split healing admits at most one new fold per sweep and never more than this many concurrently. The cadence, not a burst, is the rate limiter: a badly over-split tree heals steadily rather than converting its damage into a thundering herd of concurrent drains.

**Cost:** each admitted fold drains a donor shard's entries into its survivor in bounded background passes. Raising the cap multiplies that background traffic.

**When off:** `0` is legal and admits nothing (negative values are rejected by options validation). It pauses **admission** while leaving the observer running, so the tree keeps publishing its healing backlog and an operator can watch the damage without acting on it. That is a different question from [`ShardHealingEnabled`](#shardhealingenabled), which switches the mechanism off: no fold is admitted and no shard is polled, and a tree whose healing never started arms no reminder or timer at all.

**When an operator would change it:** raise it to drain a large backlog faster on a box with spare I/O; set it to `0` to freeze healing while keeping the backlog measurement.

### `MaxConcurrentSnapshotBaselineFolds`

Maximum number of per-leaf WAL tail folds that a **single** shard's baseline capture may have in flight at once (default: 4). Applies inside a shard root's baseline capture, the per-shard step of a snapshot-isolated cursor open.

The capture runs in two passes over the shard's leaf chain. The first freezes each leaf's committed projection and must stay sequential, because the chain is discovered one sibling hop at a time. The second folds each frozen leaf's `(leaf_frontier, capturedHead]` WAL tail, and is the dominant cost on a shard whose leaves carry a deep tail. That second pass is safe to overlap: point-in-time consistency comes from the uniform `capturedHead` dominating every leaf's frozen frontier, not from the order the folds run in, so folding several leaves at once cannot change what is captured.

The captured baseline is **byte-identical under any value**, including `1`. Results are consumed in strict leaf-chain order regardless of the order the folds complete, so a key present on more than one leaf resolves exactly as it would under a serial fold. Only the dispatch schedule changes.

The bound is a sliding window over *unconsumed* results, not merely over in-flight calls: a leaf's slot is re-dispatched only once its rows have been merged into the union, so a slow fold early in the chain cannot let every later fold complete and pile its rows in memory. Raising the value shortens the shard's non-reentrant hold on a deep chain at the cost of that much more concurrent fold memory and that many more simultaneous calls into the leaves; lowering it to `1` restores a strictly serial fold. Values below 1 are clamped to 1.

This knob is a different dimension from [`MaxConcurrentSnapshotCaptures`](#maxconcurrentsnapshotcaptures), which bounds how many *shards* capture at once. The two multiply into the peak concurrent leaf folds one snapshot open can dispatch (16 at both defaults), so consider them together when tuning an open on a wide tree.

This option can be changed freely at any time; a new value applies to the next baseline capture.

```csharp verify
// A tree whose leaves carry deep WAL tails: widen the per-shard fold
// window but narrow the shard fan-out, holding the peak at 4 x 4 = 16
// concurrent folds while shortening each individual shard's hold.
siloBuilder.ConfigureLattice("deep-tail", o =>
{
    o.MaxConcurrentSnapshotBaselineFolds = 8;
    o.MaxConcurrentSnapshotCaptures = 2;
});

// Restore a strictly serial fold on a memory-constrained silo.
siloBuilder.ConfigureLattice(o => o.MaxConcurrentSnapshotBaselineFolds = 1);
```

### `MaxConcurrentSnapshotCaptures`

Maximum number of shard roots that opening a snapshot-isolated (point-in-time) cursor may block on their per-shard baseline capture at once (default: 4). Opening such a cursor freezes a baseline on every physical shard root; each capture walks that shard's whole leaf chain and materialises its rows on the shard root's non-reentrant turn, so fanning the capture out to every shard simultaneously blocks every shard root at once - starving cross-cluster replication applies and reads queued on those same roots. Bounding the fan-out keeps all but this many shard roots free while the open proceeds in waves. Lower values reduce the per-open blast radius at the cost of a longer open; higher values open faster but block more shard roots at once. The captured baseline and its point-in-time consistency are identical under any cap - only the dispatch schedule changes. Values below 1 are clamped to 1.

This option can be changed freely at any time; a new value applies to the next snapshot-cursor open.

### `MaxConcurrentStorageUsageTrees`

Maximum number of trees a cluster-wide storage-usage roll-up samples concurrently (default: 8). Applies to `ILatticeAdmin.GetTotalStorageUsageAsync`, `ILatticeAdmin.RefreshStorageUsageAsync`, and the background poller's `ILatticeAdmin.PollWalUsageAsync`.

The roll-up is a **two-level** fan-out and the levels multiply: every tree sampled concurrently fans out again to its own shard roots and WAL partitions, bounded by [`MaxConcurrentStorageUsageSurfaces`](#maxconcurrentstorageusagesurfaces). Left unbounded, a cluster of 90 trees at the default 64 shards and 8 WAL partitions dispatches roughly `90 x (64 + 8) = 6,480` grain calls in a single burst that all race one 30 s Orleans response deadline, so the roll-up fails wholesale with response timeouts instead of merely taking longer. Bounding both levels caps the peak at `MaxConcurrentStorageUsageTrees x MaxConcurrentStorageUsageSurfaces` (128 by default) and makes the roll-up degrade in *latency* instead.

Raising it shortens a roll-up on a large, healthy cluster; lowering it further reduces the burst a roll-up imposes on silos serving live traffic. The aggregated figures are identical under any bound - only the dispatch schedule changes - and the per-tree ordering in `ClusterStorageUsageReport.Trees` follows the registry's sort order regardless. Values below 1 are clamped to 1.

This is a cluster-wide knob read from the default (unnamed) options by the admin grain that drives the roll-up; per-tree overrides do not apply, because the grain is not keyed by tree. It can be changed freely at any time; a new value applies to the next roll-up.

### `MaxConcurrentStorageUsageSurfaces`

Maximum number of per-tree storage surfaces - shard roots plus WAL partitions - that a single tree's storage-usage aggregator queries concurrently (default: 16). Applies to `ILattice.GetStorageUsageAsync` and every path that reaches it, including the cluster roll-up.

The bound spans both surface kinds **jointly**, so a tree never has more than this many usage reads outstanding regardless of how its shard count and `WalPartitions` divide. A wide tree (the default shard count is 64) would otherwise dispatch every shard-root read at once even for a single-tree report. This is the inner level of the two-level fan-out described under [`MaxConcurrentStorageUsageTrees`](#maxconcurrentstorageusagetrees).

The report is byte-for-byte identical under any bound - only the dispatch schedule changes. Values below 1 are clamped to 1.

This option can be changed freely at any time; a new value applies to the next storage-usage fan-out.

```csharp verify
// Halve the cluster-wide roll-up burst on a silo that also serves
// latency-sensitive traffic: 4 x 8 = 32 concurrent calls at peak.
siloBuilder.ConfigureLattice(o =>
{
    o.MaxConcurrentStorageUsageTrees = 4;
    o.MaxConcurrentStorageUsageSurfaces = 8;
});

// A single very wide tree can narrow its own surface fan-out further
// without changing the cluster-wide roll-up bound.
siloBuilder.ConfigureLattice("wide-archive", o => o.MaxConcurrentStorageUsageSurfaces = 4);
```

### `MaxConcurrentWalUsageScansPerSilo`

Maximum number of retained-byte WAL usage scans one silo runs at once, across every tree and WAL partition it hosts (default: 4). On the Azure Table provider a retained-byte scan is a full manifest scan of one WAL partition, against the same table the foreground appends write to. The WAL-usage poll, the deep storage-usage roll-up and `ILattice.GetStorageUsageAsync` all reach it, so without a silo-wide bound their fan-outs multiply into tens of concurrent scans that stall storage for every caller ([#6017](https://github.com/NSTA1/Orleans.Lattice/issues/6017)).

The bound is enforced in the WAL partition grain, where the scan runs, so every usage path is covered. Admission does not queue: a scan that cannot take a slot within a fixed one-second wait is refused, and that partition reports its retained bytes as unavailable for that sample. The storage-usage aggregators then report the partition's last measured figure, if it is no more than five minutes old, and flag the report `Stale`; past five minutes the report is `Partial`, as for any surface that did not answer. Refusals are counted on `orleans.lattice.storage.usage_scans_refused` with `reason = slot`, and `orleans.lattice.storage.usage_scans_in_flight` shows how close the silo runs to the bound (see [Metrics](metrics.md)). The cheap physical-size read is not bounded.

Raising it lets a silo hosting many WAL partitions measure them faster at the cost of more concurrent manifest scans against storage; lowering it protects foreground writes further and leaves more partitions reporting carried figures. Values below 1 are rejected by options validation.

This is a per-silo knob read from the default (unnamed) options when the silo starts; per-tree overrides do not apply, and a changed value takes effect on the next silo start.

```csharp verify
// Allow at most two concurrent retained-byte WAL scans on this silo.
siloBuilder.ConfigureLattice(o => o.MaxConcurrentWalUsageScansPerSilo = 2);
```

### `EstateLoadSheddingEnabled`

Whether this silo sheds background estate maintenance traffic per storage account while that account is saturated (default: `true`, [#6907](https://github.com/NSTA1/Orleans.Lattice/issues/6907)). The estate load governor judges each storage target - the storage account when the provider can name it, otherwise the provider's registration key - and moves it to shedding the moment a precise storage-pressure input trips on it in a 5-second window: throttled or unavailable retries reaching 1% of at least 50 requests, an acute WAL saturation verdict (dispatch timeouts, provider failures or flush latency) on a partition placed there, a background call that failed on storage (a WAL GC read or trim, a materialiser-pin census that timed out, or a starvation drive's slice read given up at its deadline), or a call taking at least [`EstateStorageStallThreshold`](#estatestoragestallthreshold). The WAL saturation input is the partition's own: a tree whose partitions span accounts sheds only the account whose partition saturated, and drain-lag, pin-latency and admission-depth verdicts never trip it.

While a target sheds, background estate work that touches it is deferred: WAL GC passes and reactivation drives, leaf coverage-lag drives, storage-usage polls, tombstone compaction and empty-leaf reclaim, and admitting new shard-healing folds and new hot-shard splits. Foreground reads, writes, activations and their replays, saga terminals, raising any hold, deactivation durability, operator-initiated operations and replication shipping are never deferred, and shedding never lifts or reinterprets a pin. The target resumes after [`EstateLoadSheddingRecoveryWindow`](#estateloadsheddingrecoverywindow) with no trip and releases deferred work in paced batches, never all at once. Work deferred for [`EstateLoadSheddingMaxDeferral`](#estateloadsheddingmaxdeferral) runs anyway. A leaf whose coverage-lag drive is deferred stays resident until the drive runs or is no longer owed, for at most `EstateLoadSheddingMaxDeferral` plus ten minutes, so its debt is paid in the background rather than by the read that next activates it; the resident leaf working set still deactivates such a leaf when it needs the memory ([#6913](https://github.com/NSTA1/Orleans.Lattice/issues/6913)). On the WAL replay gate, background starvation drives yield first: while any target sheds their GC share is a single slot, and the replay storage-pressure governor's withheld permits come out of that share before activations lose any ([#6914](https://github.com/NSTA1/Orleans.Lattice/issues/6914); see [Starvation-drive admission](projection-rebuild.md#starvation-drive-admission)). Transitions and deferrals are reported on the `orleans.lattice.estate.*` instruments (see [Metrics](metrics.md#estate-load-shedding-sourced-from-the-estate-load-governor)).

Set it to `false` to admit all background work always and size the replay gate's GC share as before. This is a per-silo knob read from the default (unnamed) options when the silo starts; per-tree overrides do not apply, and a changed value takes effect on the next silo start.

```csharp verify
// Never defer background estate work on this silo.
siloBuilder.ConfigureLattice(o => o.EstateLoadSheddingEnabled = false);
```

### `EstateLoadSheddingMaxDeferral`

How long background estate work may be deferred by estate load shedding before it runs anyway (default: 15 minutes). Overdue work runs while its target still sheds, holding the target's single trickle token, oldest first, so at most one overdue item per target per silo runs at a time. This keeps WAL GC making progress under perpetual saturation; it does not promise GC keeps up with the write rate. A trickle token held for longer than this is presumed abandoned and reclaimed. Must be positive; options validation rejects zero and negative values. A per-silo knob read from the default (unnamed) options when the silo starts.

```csharp verify
// Let deferred background work wait at most five minutes.
siloBuilder.ConfigureLattice(o => o.EstateLoadSheddingMaxDeferral = TimeSpan.FromMinutes(5));
```

### `EstateLoadSheddingRecoveryWindow`

How long a shedding storage target must go without any tripped input before it starts to resume (default: 30 seconds). Shedding starts on the first trip but ends only after this clean window, so a storage account is not driven straight back into saturation as soon as it recovers. A resuming target then releases deferred work in paced batches - a small first batch per five-second window, doubling while demand exceeds it - and returns to normal after a window in which every caller fitted; any trip while resuming sheds again at once. Must be positive; options validation rejects zero and negative values. A per-silo knob read from the default (unnamed) options when the silo starts.

```csharp verify
// Require a full minute without a trip before a storage account resumes.
siloBuilder.ConfigureLattice(o => o.EstateLoadSheddingRecoveryWindow = TimeSpan.FromMinutes(1));
```

### `EstateStorageStallThreshold`

How long a single storage call must take to count as a stall on its storage target, one of the inputs that moves the target to estate load shedding (default: 10 seconds). Measured on foreground and background calls alike. Must be positive; options validation rejects zero and negative values. A per-silo knob read from the default (unnamed) options when the silo starts.

```csharp verify
// Treat any storage call of five seconds or more as a stall.
siloBuilder.ConfigureLattice(o => o.EstateStorageStallThreshold = TimeSpan.FromSeconds(5));
```

### `ShedSnapshotOpensWhenSaturated`

Whether opening a snapshot-isolated (point-in-time) cursor is shed fast with a `LatticeSaturatedException` whose `SaturationSource` is `LatticeSaturationSource.SnapshotCursorOpen` when the per-silo WAL saturation signal for the WAL partition backing the cursor's starting position (`startInclusive` for a forward cursor, `endExclusive` for a reverse one; an unbounded side routes as the empty key) reports `Saturated` at the moment of the open, before the per-shard baseline capture is fanned out (default: `true`). A snapshot open freezes and materialises every shard's leaf chain on the non-reentrant shard roots - heavier than a single write - so admitting one into an already-saturated tree piles that work onto roots collapsing under write back-pressure, starving replication applies and reads queued on the same roots, and a client that retries on the resulting timeout sustains a scan storm. With the option enabled the open is refused at admission: the caller receives a typed back-pressure error and the fan-out never starts. The refusal is deliberate load shedding, so a caller should not retry it automatically - an automatic retry defeats the shed - but back off and reopen later. Only `Saturated` (the "pause new appends" regime) sheds; a `Throttled` tree is unaffected and stays browsable, mirroring the atomic-write saga's quiesce gate, and a saturated sibling partition does not shed an open whose own partition is not saturated ([#3395](https://github.com/NSTA1/Orleans.Lattice/issues/3395)). The open reads the signal under the id the tree was addressed by, while the signal is sampled under the id of the write-ahead log the tree's writes land in, so on an aliased tree - after a resize, a shadow-cutover restore, a schema remediation or an operator-set alias, whose log belongs to the physical copy - the open never sees `Saturated` and is never shed (see [Resolution and scope](wal-saturation-signal.md#resolution-and-scope)). Over the state-API / Explorer surface the refusal is mapped to gRPC `ResourceExhausted`, and the Explorer shows a plain-language message that the table is very busy and to try again in a few seconds, rather than the raw fault. Set to `false` to restore the prior behaviour where a snapshot open always proceeds regardless of the saturation regime. See [Snapshot Cursors](snapshot-cursors.md).

This option can be changed freely at any time; a new value applies to the next snapshot-cursor open.

### `MaxCursorSnapshotPinTtl`

Hard upper bound on how long the per-tree transaction registry will retain the saga-decision snapshot captured by a point-in-time durable cursor (default: 7 days). A live point-in-time cursor slides this TTL on every `Next*Async`; a stalled cursor that misses the slide will eventually have its pin reaped by the registry, after which the next call surfaces `LatticeCursorSnapshotExpiredException` and the cursor must be reopened.

The cap exists so a forgotten point-in-time cursor cannot stall registry-tombstone pruning forever. A cap shorter than [`TxDecisionRetention`](#txdecisionretention) is floored to it, because the registry's own tombstone retention already covers anything shorter. Any non-positive value (for example `Timeout.InfiniteTimeSpan`) disables the registry-side cap entirely: the pin then never expires on its own and is released only when its cursor closes - through `CloseCursorAsync`, or when [`CursorIdleTtl`](#cursoridlettl) reaps an idle cursor - and it counts toward [`MaxPinnedSagaDecisions`](#maxpinnedsagadecisions) until then. See [Durable Cursors - Point-in-time cursors](durable-cursors.md#point-in-time-cursors).

This option can be changed freely at any time.

### `MaxDurableUnresolvedReplayWork`

Maximum number of unresolved replay-work records a leaf carries in its durable state so that its incremental flush ceiling may advance past them (default: 1 024). A leaf's flush ceiling is clamped below every unresolved saga prepare and every undrained deferred terminal, because neither survives an activation teardown in memory. Recording that work durably removes the need to re-read it, which is what lets a WAL partition that never wins the single first-pass drain slot bank forward progress instead of replaying the identical range on every activation. Records are struck off as the work resolves, so in the steady state the list is empty and this bound is never approached. A record that a stored snapshot already claims past stays until a later snapshot holds its effect. It takes no slot of the bound, and the list as a whole stops accepting deferred terminals at twice the bound.

The bound applies to **deferred terminals only**. Dropping a deferred terminal at the bound is safe because the second replay pass re-reads and drains it, so the fall-back to the older clamping behaviour is transient. The one exception is a deferred terminal at the head of its partition's replay window, whose refusal would freeze that partition's checkpoint rather than slow it: it is admitted past the bound, and at most one offer per partition per activation can qualify. While the list is full, an activation reads the partition that holds the outcomes of the leaf's batches last, where they are applied as they are read and need no slot. If an activation is cut short after the bound refused a record, a warning names the leaf, this option and the partition that is read again. The next attempt of the same activation may then pass the bound, so that it keeps what it reads, until the records in the row take 256 KB: a row larger than the grain storage accepts would not be stored at all. The warning also says when that room is used up. If it repeats for the same leaf, raise the bound, as far as the grain storage's row limit allows. A resident unresolved **prepare** is recorded unconditionally and is never dropped at the bound: nothing drains a prepare whose saga never terminates, so dropping one would pin the flush ceiling one below the prepare offset permanently and the leaf would bank no durable forward progress at all. When a batch is retried, its newest prepare for a key replaces the earlier ones in the row, so the row holds one per batch and key, not one per attempt. Past the bound the persisted row is therefore allowed to grow; rather than capping, every prepare recorded that leaves the ledger at or beyond the bound - deferred terminals and prepares counted together - increments the `orleans.lattice.leaf.unresolved_prepare_ledger_beyond_cap` counter, and the first in each activation also logs a warning. Persist risk: Azure Table grain storage rejects writes above its ~960 KB grain-state limit (see [Storage provider per-row limits](tree-storage.md#storage-provider-per-row-limits)), bounding persisted row growth. A leaf whose row is refused while it reads its log opens all the same: it logs a warning, reads on, and tries again later, or once the row holds half as many records. If it stops before that, the next activation reads that part of the log again. Read risk: the larger SQLite limit on the repository-context host's default `local` durability profile permits growth that can exhaust memory or the read budget during activation, before grain-level repair can run. A successful persist is not proof of a safe activation read. Alert on that counter on every profile. See [Metrics](metrics.md).

Setting this to `0` disables the mechanism entirely, restoring the behaviour in which the in-memory clamp is the only thing keeping unresolved work alive across a teardown.

This option can be changed freely at any time.

### `MaxEstimatedBytes`

Optional enforcing cap, in bytes, on a tree's estimated storage footprint: `TreeStorageUsageReport.TotalBytes`, which sums the WAL's on-disk occupancy (physical bytes, dead bytes not yet compacted included, or the retained payload for a provider that cannot report a physical size), snapshot blobs and leaf/shard-root state. The `orleans.lattice.storage.total_bytes` gauge reports that figure after a deep storage-usage refresh, but the WAL-only poll of [`StorageUsagePollInterval`](#storageusagepollinterval) replaces its WAL term with the retained payload, so between deep refreshes the gauge leaves out the WAL's dead bytes, which the cap counts. `null` (the default) leaves estimated bytes unbounded; enforcement is strictly **opt-in**. When set it must be at least `1` (enforced by the options validator). Once the tree's cached estimated-byte footprint reaches the cap, a locally-authored call to `SetAsync` (and its TTL overload), `SetIfVersionAsync`, `GetOrSetAsync`, `SetManyAsync`, `SetManyWherePredicateAsync`, `SetManyAtomicAsync` (every overload, except a delete-only batch, which can only shrink the tree), `SetManyAtomicWhereAsync` (both overloads), `ApplyCrdtDeltaAsync` (both overloads, which the typed CRDT accessors call) or `ApplyCrdtDeltaManyAsync` is rejected with a `LatticeQuotaExceededException` carrying the `bytes` dimension; an atomic batch is refused before its saga starts. The cross-tree `SetManyAtomicAsync` extension checks it too, for every participating tree whose slice carries an upsert, before any tree is staged. The cap is checked only by those calls, once per call, so a batch is admitted or refused as a whole.

The cap is **best-effort and approximate**: it is evaluated against a cached, eventually-consistent per-tree aggregate (the same TTL-coalesced aggregator that backs the storage-usage gauges), never a per-write fan-out, so every call admitted before a refreshed sample lands - including the whole of a batch admitted on one check - can carry the tree past the cap, and each new activation of the tree's grain (a stateless worker, so a silo can hold several) **fails open** (accepts writes) until its own first sample lands. The cross-tree extension reads that cached aggregate when it admits the batch, and fails open only when the aggregate cannot be read. Replication and atomic-write-saga apply paths bypass the cap, so an incoming replicated write is never rejected. Resolvable per tree.

```csharp verify
// Cap the "bulk-ingest" tree at 1 GiB of estimated storage footprint.
siloBuilder.ConfigureLattice("bulk-ingest", o => o.MaxEstimatedBytes = 1024L * 1024 * 1024);
```

Prefer the advisory-first workflow: dry-run with [`AdmissionAdvisoryBytes`](#admissionadvisorybytes) and watch `orleans.lattice.admission.would_reject` before promoting to this enforcing cap. See [Metrics](metrics.md#per-tree-admission-control). This option can be changed freely at any time; a new value takes effect on the next checked call.

### `MaxKeyLength`

Optional upper bound on the number of characters in a key (default: `null`, unbounded). When set, it is checked on entry by `SetAsync` (and its TTL overload), `SetIfVersionAsync`, `GetOrSetAsync`, `SetManyAsync` (every entry), `SetManyWherePredicateAsync` (every entry, before its predicate is evaluated), `SetManyAtomicAsync` (every upsert, all three overloads; a delete key passed to the upsert-and-delete overload is checked only when the saga writes it, so an over-long one fails the saga with an `InvalidOperationException` once compensation completes rather than being refused up front), `SetManyAtomicWhereAsync` (every entry, before its precondition is evaluated), `ApplyCrdtDeltaAsync` (both overloads, which the typed CRDT accessors call) and `ApplyCrdtDeltaManyAsync` (every entry): a call carrying a longer key is rejected with an `ArgumentException` before any shard work, so an atomic batch is refused before its saga starts. The cross-tree `SetManyAtomicAsync` extension, which the `BeginAtomicWrite` builder's `CommitAsync` also goes through, checks every entry of every participating tree, deletes included, against that tree's bound the same way, before any tree is staged. The bound is checked only by the calls named here. Leaving it `null` preserves the historical unbounded behaviour; when set it must be at least `1`.

```csharp verify
siloBuilder.ConfigureLattice(o => o.MaxKeyLength = 1024);
```

This option can be changed freely at any time. It is read on each checked call, so a new value takes effect on the next one.

### `MaxLeafBytes`

Maximum live state size, in bytes, a single leaf may hold before it splits (default: 64 MiB). The size is the leaf's running total of UTF-8 key length plus stored value length per entry (a tombstone counts its key only). It complements the structural `MaxLeafKeys` bound: the key count bounds how many entries a leaf holds, and this bounds how large they may be in aggregate.

A key-count bound alone cannot keep a leaf snapshottable. A tree with large values can grow a multi-hundred-megabyte leaf while still holding fewer keys than `MaxLeafKeys`, so it never splits on count. Capturing that leaf's snapshot has to materialise its payload in one contiguous buffer, which fails under heap pressure, and a leaf that cannot capture holds its tree's WAL trim floor down, because the floor is a minimum across every leaf - so one oversized leaf is enough to stop the whole tree reclaiming WAL. The bound is therefore checked on the write path and again on the snapshot-capture path, which divides an over-bound leaf before its payload is materialised (splitting repeatedly, up to eight times per pass), so an already-oversized leaf is repaired even on a tree that has stopped taking writes.

A leaf can be over the bound for a while in two cases:

- **While it opens.** It divides only once it has read all of the write-ahead log it needs ([#7042](https://github.com/NSTA1/Orleans.Lattice/issues/7042)) and is open. It does so at once, without waiting for a write, and answers calls meanwhile. Until it has divided it holds every row of its range in memory, and the snapshots it stores on the way are undivided, in segments. A leaf far over the bound therefore needs memory for all of its rows when it opens.
- **While the division that created it is still running.** It waits for that division to end ([#7084](https://github.com/NSTA1/Orleans.Lattice/issues/7084)); no client writes to it before that. If the leaf that is dividing gives no clear answer, for example because it cannot be read, it waits for ten minutes. Then it divides without needing a write if [`AsyncLeafSplitCompletion`](#asyncleafsplitcompletion) is on; if that is off, its next write or snapshot divides it.

A leaf holding a single entry larger than the bound is irreducible - a split pivots on a median key and cannot divide one entry - so it is left intact and reported on `orleans.lattice.leaf.byte.overflow` with `outcome=irreducible` rather than split into an empty donor forever. See [Metrics](metrics.md).

**When off:** `0` disables the byte bound and restores pure key-count splitting. The options validator rejects a negative value.

This option can be changed freely at any time. A leaf reads it with the rest of its resolved options when it activates, so a new value takes effect on each leaf's next activation. Keep [`LeafHydrationResidentBytes`](#leafhydrationresidentbytes) well below it; that section describes the advisory the silo logs when it is not.

### `MaxLeafEntriesBeforeForcedCompaction`

Maximum total entry count (live plus tombstones) on a single leaf before the leaf requests an out-of-cycle compaction pass for its shard (default: `0`, disabled). It complements [`MinTombstoneRatioForCompaction`](tombstone-compaction.md): a small leaf at a high tombstone ratio is reaped through the ratio trigger, while a large leaf that has accumulated tombstones at a low ratio is reaped through this one. It only fires when the leaf actually holds at least one tombstone or expired entry, and the compaction grain enforces a per-shard [`CompactionTriggerCooldown`](tombstone-compaction.md) so a hot leaf cannot monopolise the compactor.

**This default was re-examined during the bounded-cold-start work and deliberately left disabled**, for a reason a host is better placed than the library to accept: the compaction grain opens the `trigger` metric-tag scope only when this knob or `MinTombstoneRatioForCompaction` is non-default, so arming it cluster-wide would start tagging previously untagged per-leaf instruments and silently break any dashboard filtering on the empty trigger label.

Evaluating the trigger is cheap. The leaf evaluates it only after a point or range delete, and reads its entry and live counts in O(1) without materialising any rows, so it does not force a partially hydrated leaf (see [`LeafPartialHydrationEnabled`](#leafpartialhydrationenabled)) to hydrate in full.

Nothing is lost by leaving it off: the reminder-driven compaction pass still reaps tombstones on its regular cadence.

**When an operator would turn it on:** on a tree that churns - repeated re-writes, prunes, or expiries over the same key space - where waiting for the reminder cadence lets tombstones accumulate. Set it per tree rather than globally. The repository-context host does exactly this, arming it at 2000 entries for its churn trees and leaving its write-once payload tree at the library default.

See [Tombstone Compaction](tombstone-compaction.md) for the full trigger model.

### `MaxLeafReplayEntries`

Soft budget on the number of WAL entries a leaf expects to replay against its projection at activation time (default: 10 000). **Exceeding it is not an error**: when the WAL still covers every offset the leaf needs, the leaf replays anyway - the result is identical, just slower - and the overrun is reported as a warning plus the `orleans.lattice.leaf.activation_replays_over_budget` counter. The budget is counted per leaf, after the per-leaf key-range filter, and it never consults [`ProjectionRebuildPolicy`](#projectionrebuildpolicy); only a WAL trimmed past the leaf's checkpoint does. Persistent overruns mean the materialiser is checkpointing too slowly for the write rate - tune [`MaterialiserCheckpointInterval`](#materialisercheckpointinterval) / [`MaterialiserCheckpointEntries`](#materialisercheckpointentries), or raise this budget. It must be at least 1 (enforced by the options validator). See [Projection Rebuild](projection-rebuild.md) for the full trigger set.

```csharp verify
siloBuilder.ConfigureLattice(o => o.MaxLeafReplayEntries = 100_000);
```

This option can be changed freely at any time. The new value takes effect on the next leaf activation.

### `MaxLiveKeys`

Optional enforcing cap on the number of live (non-tombstone) keys a single tree may hold. `null` (the default) leaves the live-key count unbounded; enforcement is strictly **opt-in**. When set it must be at least `1` (enforced by the options validator). Once the tree's cached live-key count reaches the cap, a locally-authored call to one of the write calls listed under [`MaxEstimatedBytes`](#maxestimatedbytes) is rejected with a `LatticeQuotaExceededException` carrying the `keys` dimension; as there, the cap is checked only by those calls, once per call.

Shares the **best-effort / approximate**, fail-open, replication-bypassing semantics of [`MaxEstimatedBytes`](#maxestimatedbytes): the cap is compared against the cached, eventually-consistent per-tree aggregate (never a per-write fan-out), so calls admitted before a refreshed sample lands (a whole batch on one check) can carry the tree past the cap, each new activation of the tree's grain accepts writes until its own first sample lands, and replicated / saga-applied writes are never rejected. A time-expired entry that compaction has not yet reaped counts as live until the next deep re-anchor, so this effect can only make the cap bite early, never late. Resolvable per tree.

```csharp verify
// Cap the "sessions" tree at 5,000,000 live keys.
siloBuilder.ConfigureLattice("sessions", o => o.MaxLiveKeys = 5_000_000);
```

Prefer the advisory-first workflow: dry-run with [`AdmissionAdvisoryLiveKeys`](#admissionadvisorylivekeys) and watch `orleans.lattice.admission.would_reject` before promoting to this enforcing cap. See [Metrics](metrics.md#per-tree-admission-control). This option can be changed freely at any time; a new value takes effect on the next checked call.

### `MaxPhysicalShardsPerTree`

Absolute ceiling on how many physical shards **autonomic growth** may give one tree (default: `256`). It bounds adaptive splitting only; an explicit `ILattice.ReshardAsync` is an operator decision and is not capped by it.

The ceiling is a backstop, not a tuning knob. Without one, a pathological admission sequence has no terminating condition. Note the deployment that motivated this work turned out **not** to have hit it: measurement on a restored copy found every tree, including the three the embedder writes, sitting at exactly the base 64 physical shards. The thousand-plus figure reported for those trees counts **leaf grains** - B+ tree nodes inside a shard - not shards, and a leaf count is not what adaptive split creates or what consolidation folds. The ceiling therefore guards against a failure mode that is real in principle but was not the one observed; the observed cold-start cost was a grain activation per leaf, which bounded hydration and the approximate index address directly.

**Cost:** none. It is one comparison per admission.

**When off:** `0` or any negative value means no ceiling, which is the pre-#1834 behaviour.

**When an operator would change it:** raise it for a genuinely enormous tree whose splits are all justified, after checking that the refusals really are hitting the ceiling - the `orleans.lattice.split.admission.deferred` counter carries a `shard_ceiling` reason tag. Turning it off entirely restores the unbounded growth this ceiling exists to prevent.

### `MaxPinnedSagaDecisions`

Footprint cap on the number of saga decisions that may be pinned across all live point-in-time cursors, enforced by each saga decision registry shard of a tree (default: 100 000). With the default single registry shard ([`TxRegistryShardCount`](#txregistryshardcount) `= 1`) that is one cap for the whole tree; with more shards, each shard and the legacy registry holds its own. `OpenKeyCursorAsync` / `OpenEntryCursorAsync`, or their `WherePredicate` variants, opened with `pointInTime: true` consult the registry: if accepting the new snapshot would push the pinned-decision count past this cap on any registry shard the snapshot touches, the open call throws `LatticeCursorRegistryPinExhaustedException`. With a single registry shard no pin is installed; when the snapshot spans several, a shard that did accept its part of the pin keeps it until the pin's TTL ([`MaxCursorSnapshotPinTtl`](#maxcursorsnapshotpinttl)) lapses. Existing pinned cursors continue paging.

Sized for a tree carrying a steady-state in-flight-saga set in the low thousands plus a handful of overlapping long-running point-in-time cursors. Raise if a workload routinely opens many concurrent multi-day point-in-time cursors against a saga-heavy tree; lower if a single tree must keep registry footprint tightly bounded.

This option can be changed freely at any time.

### `MaxScanRetries`

Maximum bounded-retry passes for `CountAsync`, `CountPerShardAsync`, `GetManyAsync`, `ScanKeysAsync`, and `ScanEntriesAsync` when the shard topology changes mid-operation (default: 3); `GetManyAsync` also spends a pass when a saga commits while its fan-out is in flight. After those optimistic passes, `GetManyAsync` makes one decision-gated fallback with a 30-second deadline and nonrenewed leases. It returns an atomic-consistent answer despite continued saga attempts when that fallback completes under a live gate and stable topology; lease loss, registry coverage growth or a topology change fail closed with `LatticeTransactionOutcomeUnavailableException`. The other operations throw `InvalidOperationException` when their retry budget is exhausted, rather than returning a silently incomplete result. Under the default split rate-limits (`MaxConcurrentAutoSplits = 2`, `HotShardSplitCooldown = 2 minutes`), exhausting 3 retries is not a realistic operational concern. See [Scan reliability](api.md#scan-reliability).

This option can be changed freely at any time.

### `MaxLeavesPerScanPage`

Maximum number of leaves one shard range-scan page fill may visit before returning a partial page with `HasMore` set (default: 64).

A page fill used to be bounded only by its *output* - it walked the sibling chain until the page was full. A leaf can cost a grain call (plus a snapshot rehydration or WAL replay when cold) and still contribute nothing to the page, because its entries were filtered as moved-away by an adaptive split, tombstoned and still inside [`TombstoneGracePeriod`](tombstone-compaction.md), TTL-expired, or rejected by a pushed-down predicate. That made the worst case O(leaves in range) per call, and because shard reads are deliberately non-reentrant such a call head-of-line-blocks every other request to that shard - point reads, writes, splits and health probes alike - for its whole duration.

Bounding the work turns one long call into several short ones, releasing the shard between them so other traffic interleaves. The bound applies whether or not the page has collected anything, because the run of leaves it exists to bound is exactly the run that contributes nothing. A page fill stops on it only where it can name a resume position - the key boundary of the leaf it stopped on - so a page can come back empty while still reporting more, and the scan continues from that position rather than from a returned key. Forward progress is preserved without disarming the bound.

Correctness is unaffected. Each key is shown with a committed value, in order and once, whatever the size of a page. A scan is not one view of an atomic batch that commits while it runs, with or without this bound. See [Scans beside an atomic batch](consistency.md#scans-beside-an-atomic-batch).

Raising it trades shard fairness for fewer round trips. Setting it to `0` or less disables the bound and restores the historical unbounded walk. The default is deliberately well above what a dense scan needs, so a healthy tree never reaches it.

This option can be changed freely at any time.

### `MaxScanPageDuration`

Wall-clock safety net for a single shard range-scan page fill (default: 5 seconds). The clock starts when the grain call begins, so it measures the whole time the shard is held - preparing the grain and traversing down to the start leaf included - rather than only the leaf loop. Once it expires the page fill stops at the first leaf boundary it can name a resume position for, returning a partial page rather than continuing to hold the non-reentrant shard.

[`MaxLeavesPerScanPage`](#maxleavesperscanpage) is the primary, deterministic bound; this covers the case a leaf count cannot, where a small number of leaves are individually very slow - typically cold activations rehydrating a large snapshot or replaying a WAL projection. It is sampled between leaf reads, so it bounds how many slow leaves one page fill chains together; it cannot preempt a leaf read already in flight. Set to `TimeSpan.Zero` to disable it and rely on the leaf count alone.

Because it is cooperative it is a *graceful* bound: it can only stop the walk somewhere the walk can name a resume position, which by construction means between leaf reads. [`MaxScanPageStallDuration`](#maxscanpagestallduration) is the hard ceiling that covers the two cases it structurally cannot.

This option can be changed freely at any time.

### `MaxScanPageStallDuration`

Hard end-to-end ceiling on a single shard range-scan page fill (default: derived, see below). Unlike [`MaxScanPageDuration`](#maxscanpageduration), which the walk samples cooperatively between leaf reads, this one bounds the *whole* grain call: when it elapses the call stops waiting, so the deliberately non-reentrant shard is released and its queue drains. Work the walk has already completed - the rows it has read, or a finished partial page for a walk that accumulates an aggregate - is returned as a short page the caller resumes from; only a fire that catches the walk with nothing to show - or that fires on an operation with no meaningful partial, the snapshot baseline capture and the bounded range delete - faults with a `ScanPageStalledException`.

It exists because a cooperative budget can only stop a walk at a point the walk reaches. Two shapes never reach one:

- the **prologue or descent** parks - preparing the shard, or traversing down to the start leaf, before the leaf loop is entered at all;
- a **single leaf read already in flight** never returns, so the budget is never sampled again.

Either shape holds the shard for as long as the underlying call takes, which in the field has meant minutes: a page fill has been observed holding a shard for 576 seconds against a 5 second budget, head-of-line-blocking every point read, write, split and health probe on that shard for the whole hold.

The fault is retriable and loses no work. A page fill only reads a key range, so nothing is half-applied, and the caller resumes from the continuation token it already holds. Every ceiling fire is counted by `orleans.lattice.shard_root.scan_page.ceiling_outcomes`, tagged `outcome` = `banked` (a short page was returned) or `discarded` (the call faulted). The faulted fires are also counted by `orleans.lattice.shard_root.scan_page.stalls`, tagged with the phase (`prologue`, `descent`, or `leaf-walk`) that names which of the shapes above occurred, or `baseline-fold` for the fold pass of a snapshot cursor open's per-shard baseline capture (`OpenSnapshotKeyCursorAsync` / `OpenSnapshotEntryCursorAsync`), which runs under the same ceiling.

#### The default is derived, not fixed

The ceiling is only useful if it fires *before* the Orleans response timeout that governs the call. Past that deadline the caller has already given up, so it sees an anonymous Orleans timeout instead of the typed `ScanPageStalledException` - and, worse, nothing has released the shard, which is the whole point of the ceiling.

That is a constraint relative to another setting, not an absolute number, so the option is left `null` by default and derived:

```text
effective ceiling = SiloMessagingOptions.ResponseTimeout - 5 seconds
```

floored so it never drops below `MaxScanPageDuration`. With Orleans' own 30 second default response timeout that yields 25 seconds. A deployment that tightens `ResponseTimeout` to 12 seconds gets a 7 second ceiling automatically, where a hardcoded default would have been dead configuration - never firing before the caller's deadline, and so never releasing the shard.

The derivation reads the **local silo's** response timeout, which is the deadline that applies to a silo-to-silo page fill. An external client configured with a different `ClientMessagingOptions.ResponseTimeout` is not visible from the silo; a cluster that sets the two differently should configure this option explicitly.

Set it explicitly to override the derivation:

```csharp verify
siloBuilder.ConfigureLattice(o => o.MaxScanPageStallDuration = TimeSpan.FromSeconds(45));
```

Set it to `Timeout.InfiniteTimeSpan` to disable the ceiling and restore the historical behaviour where a stalled page fill holds the shard until the Orleans response deadline expires. When set explicitly it must be strictly greater than `MaxScanPageDuration`, so the graceful bound always gets the chance to return a partial page before the hard ceiling faults the call.

This option can be changed freely at any time. It is armed per call, so a new value takes effect on the next page fill.

### `MaxValueSizeBytes`

Optional upper bound, in bytes, on the size of a value or CRDT delta (default: `null`, unbounded). It is checked by the same calls, at the same points, as [`MaxKeyLength`](#maxkeylength): on entry by `SetAsync` (and its TTL overload), `SetIfVersionAsync`, `GetOrSetAsync`, `SetManyAsync` (every entry), `SetManyWherePredicateAsync` (every entry), `SetManyAtomicAsync` (every upsert), `SetManyAtomicWhereAsync` (every entry), `ApplyCrdtDeltaAsync` (both overloads, measuring the delta) and `ApplyCrdtDeltaManyAsync` (every entry's delta), where a larger value or delta is rejected with an `ArgumentException` before any shard work. The cross-tree `SetManyAtomicAsync` extension, which the `BeginAtomicWrite` builder's `CommitAsync` also goes through, checks each entry's value - for a write staged with `Set(LatticeStagedCrdtWrite)`, the merged CRDT state it writes rather than its delta - against its tree's bound the same way, for every participating tree, before any tree is staged. The bound is checked only by the calls named here. Leaving it `null` preserves the historical unbounded behaviour; when set it must be at least `1`.

```csharp verify
siloBuilder.ConfigureLattice(o => o.MaxValueSizeBytes = 1024 * 1024);
```

This option can be changed freely at any time. It is read on each checked call, so a new value takes effect on the next one.

### `OptimisticShardRootPointReads`

When enabled (the default), a point read (`GetAsync`) first tries an optimistic read that is allowed to interleave with other reads on the same shard root, rather than queueing behind them. Without it, each shard root serves one point read per full leaf round trip, which caps point-read throughput at roughly the shard count divided by the leaf round-trip time.

The optimistic read always validates the shard root's routing epoch. Routing-changing calls bump the root epoch at entry and exit; point Sets bracket only prepare, split-link/promotion and retired-leaf retry work. An uncontended present read uses the primary leaf's raw byte reply without computing, transporting or comparing an ownership stamp. A point-write admission epoch plus the in-flight count detect writes that start and finish during the await. Reads overlapping point Sets, and raw misses, instead require a versioned reply with a leaf ownership stamp. The stamp combines a fresh activation identity with a generation bumped around splits, seals, move-away, consolidation and retirement. The leaf returns it only when it owns the key's half-open range and can observe ownership and value together without awaiting. A read overlapping root routing changes or returning a missing/different required stamp retries serially, including splits below an internal node that leave the root epoch unchanged.

The optimistic read resolves its leaf only from routing tables the serial path has already cached, and reads the primary leaf grain directly rather than through the leaf cache, because a cache replica refreshed mid-split can briefly disagree with the shard root's routing. Serial reads also warm leaf ownership stamps. A matching stamp proves genuine absence as well as a present value; a null without that proof is always re-read serially. Old-wire leaves omit the additive ownership fields and therefore cannot validate when proof is required. Pending-transaction and shadowed-migration replies cannot supply ownership proof because their visibility may require an awaited registry check.

Non-splitting point Sets do not suppress optimistic reads, so present and absent reads can validate during continuous point writes. Neither do the reads a leaf makes of its shard root while it activates or advances its checkpoint - its hand-off marker, live-advance view and descent verdict - which change no routing state, so a wave of cold activations does not push the shard root's point reads onto the serial path. Other mutations remain conservatively bracketed for their full duration. Disable the option to restore the fully serial read path:

```csharp verify
siloBuilder.ConfigureLattice(o => o.OptimisticShardRootPointReads = false);
```

This option can be changed freely at any time. It is resolved when a grain activation first reads the tree's options, so a new value takes effect as activations are recycled.

### `PrefetchEntriesScan`

When enabled (default: `false`), `ScanEntriesAsync` pre-fetches the next page from each shard in the background while the current page is being consumed by the k-way merge. This hides per-shard grain-call latency and can significantly reduce wall-clock time for large scans across many shards.

```csharp verify
// Enable globally
siloBuilder.ConfigureLattice(o => o.PrefetchEntriesScan = true);
```

Pre-fetch can also be controlled per-call via the `prefetch` parameter on `ScanEntriesAsync`, which overrides the global option:

```csharp verify
// Override for a single call regardless of global setting
await foreach (var entry in tree.ScanEntriesAsync(prefetch: true))
{
    // ...
}
```

Because each pre-fetched page is held in memory until consumed, callers that abort iteration early (e.g. `Take(n)`) pay for pages they never read. For bounded scans, leave this disabled or pass `prefetch: false` explicitly.

This option can be changed freely at any time.

### `PrefetchKeysScan`

When enabled (default: `false`), `ScanKeysAsync` pre-fetches the next page from each shard in the background while the current page is being consumed by the k-way merge. This hides per-shard grain-call latency and can significantly reduce wall-clock time for large scans across many shards.

```csharp verify
// Enable globally
siloBuilder.ConfigureLattice(o => o.PrefetchKeysScan = true);
```

Pre-fetch can also be controlled per-call via the `prefetch` parameter on `ScanKeysAsync`, which overrides the global option:

```csharp verify
// Override for a single call regardless of global setting
await foreach (var key in tree.ScanKeysAsync(prefetch: true))
{
    // ...
}
```

Because each pre-fetched page is held in memory until consumed, callers that abort iteration early (e.g. `Take(n)`) pay for pages they never read. For bounded scans, leave this disabled or pass `prefetch: false` explicitly.

This option can be changed freely at any time.

### `ProjectionRebuildPolicy`

Selects the recovery strategy a leaf takes on **genuine loss**: when the WAL has been trimmed past the leaf's persisted projection checkpoint and no snapshot covers the gap (default: `SnapshotThenWal`). It is never consulted for the cost signals [`MaxLeafReplayEntries`](#maxleafreplayentries) and [`LeafProjectionRetention`](#leafprojectionretention), which indicate a long or stale replay rather than missing data; on those the leaf tail-replays and converges normally.

| Value | Behaviour |
|---|---|
| `SnapshotThenWal` | Uses the per-leaf snapshot as the recovery base, then tail-replays the WAL since it. The snapshot-rehydrate half is live and runs at every activation before this policy is ever consulted. What is not integrated is a recovery after that rehydrate has declined, so on genuine loss the leaf currently surfaces `LeafProjectionStaleException` rather than rebuild over the lost prefix. |
| `FullRebuildFromWal` | Diagnostic. Intended to replay from the absolute tail of the WAL, but the policy is consulted only when the WAL has been trimmed and a complete history is unavailable, so it fails closed with `LeafProjectionStaleException` like the other values; no full-rebuild recovery path is integrated. |
| `Fail` | Surfaces `LeafProjectionStaleException` at activation and waits for an operator-driven rebuild. |

Because the policy is consulted only when the missing prefix is genuinely gone, every value currently fails closed with `LeafProjectionStaleException` in that case: replaying only the surviving suffix would rebuild the leaf over the lost prefix and advance the materialiser pin past unrecoverable data. A value that is not a defined `ProjectionRebuildPolicy` member fails options validation.

This option can be changed freely at any time.

### `PublishEvents`

When `true`, Lattice publishes `LatticeTreeEvent` notifications on the Orleans stream namespace `orleans.lattice.events` covering per-key writes, atomic-write completions, splits, compactions, snapshots, resizes, reshards, and tree-lifecycle transitions (default: `false`, opt-in per tree). Consumers subscribe via `LatticeExtensions.SubscribeToEventsAsync`. Publication is fire-and-forget and log-and-swallow, so a missing or misconfigured stream provider never breaks the write path. Per-tree overrides applied via `ILattice.SetPublishEventsEnabledAsync` are persisted on the tree's registry entry and override the silo-wide default. The one exception is `TreePurged`: a purge removes the tree's registry entry, and the override with it, before it publishes, so the tree's configured `PublishEvents` decides whether that event is published. See [Events](events.md).

This option can be changed freely at any time. Per-tree overrides take effect on the publishing activation immediately; other activations refresh within a few seconds.

### `RangeDeleteWindowIdleTimeout`

How long a tree's range-delete window outlives the last range delete that used it (default: 5 minutes; `TimeSpan.Zero` opens no window). Before a range delete appends anything, every shard must hold the leaves it can reach on the replay-based checkpoint advance. Without a window each delete writes a marker on every shard and closes it again. With one, the first delete of a burst writes one marker per shard over the whole key range, each delete then records its own range in the tree's range-delete fence row only, and each shard takes the window's closes in one write when it ends. See [Hand-off fences](wal.md#hand-off-fences).

A longer window spares marker writes to deletes that are further apart. While one is open, a leaf's checkpoint tick may cost its shard root one more storage read, and a shard root still on a build that predates the window (during a rolling upgrade) holds all its leaves on the replay-based advance, which is slower and never unsafe. The fence checks the window about once a minute, so it ends up to a minute late. That check is an Orleans reminder: with in-memory reminders, a restart of the whole cluster loses it, and an open window then stays open until some time after the next range delete on that tree. Until then it has the costs described above and no others. A negative value is rejected.

This option can be changed at any time; setting it to zero ends an open window at the fence's next check once no delete is using it.

### `ShardForwardTimeout`

Hard ceiling on how long a single outbound shard-to-shard write forward may run before it is cancelled and surfaced to callers as a `TimeoutException` (default: 15 seconds). It bounds both the online-resize shadow forward and the adaptive-split migration forward.

During a reshard swap the destination shard's ownership is changing, and Orleans can reject the outbound forward message and leave the caller-side `await` neither completing nor faulting. Without a ceiling the forwarding turn never returns, the lattice grain's per-shard fan-out saturates at its in-flight limit, and the whole write pipeline wedges with no fault and no activation recycle. With the ceiling the parked forward is abandoned and the turn faults cleanly with a `TimeoutException`, which the existing transient-exception retry envelope on every mutation path catches and re-runs against refreshed routing once the swap has settled. Abandoning a forward never loses data: convergence on the destination shard is independently guaranteed by last-writer-wins plus the split coordinator's authoritative leaf-chain drain (the Drain phase and the Complete-phase final drain).

Set to `InfiniteTimeSpan` to disable the ceiling and restore the historical unbounded-await behaviour; the options validator rejects any other non-positive value.

This option can be changed freely at any time. A shard root resolves its tree's options once per activation, so a new value takes effect on each shard root's next activation.

### `BulkAppendCatchUpBudget`

How long a bulk append waits on the best-effort catch-up drive of the shard's rightmost leaf before it reads the append tail (default: 10 seconds).

The drive replays the WAL backlog into that leaf so the appended leaves start near the head, and it can run for the leaf's whole `StarvationDriveBudget` (five minutes by default). The shard root that waits on it is non-reentrant, so an unbounded wait held every other call to the shard past the Orleans response timeout while a large backlog drained. When the budget elapses the append proceeds at the leaf's current frontier, which only makes the graft's birth-hint cap more conservative, and the drive keeps running on the leaf.

Set to `InfiniteTimeSpan` to wait for the drive unbounded; the options validator rejects any other non-positive value.

This option can be changed freely at any time. A shard root resolves its tree's options once per activation, so a new value takes effect on each shard root's next activation.

### `ShardHealingBackpressureOpsPerSecond`

The tree's **median** shard rate at or above which automatic healing yields to foreground traffic (default: `200.0`).

The median rather than the summed tree rate, deliberately: a sum scales with the shard count, so the thousand-shard tree that most needs healing would look like the busiest tree on the box and would never heal, exactly inverting the intent. Yielding is total - no new fold is admitted and no in-flight fold is driven - so a loaded tree costs no consolidation traffic at all.

The default deliberately equals [`HotShardOpsPerSecondThreshold`](#hotshardopspersecondthreshold). That separates the split and heal loops in the **load** domain as well as the skew domain: at any load where a split is even conceivable, healing has already yielded. If you retune either value, keep backpressure at or below the split threshold or you open a load band in which both control loops are live at once.

**Cost:** none; the median is already computed for the skew ratio.

**When off:** `0` is legal and heals regardless of load. `NaN` and negative values are rejected by options validation.

**When an operator would change it:** lower it on a latency-sensitive tree that should never compete with healing; set it to `0` on a tree that is idle by design and must heal promptly.

### `ShardHealingCooldown`

How long automatic healing stands off a tree after a sweep observes a split in flight on it (default: 5 minutes).

This is the time-domain half of the split/heal hysteresis; the skew dead band is the space-domain half. It deliberately does **not** fire after each completed fold: the sweep interval and the concurrency cap already pace healing, and a per-fold cooldown would make a thousand-fold heal take weeks.

**Cost:** none.

**When off:** `0` is legal and disables the post-split stand-off, leaving only the skew dead band to prevent oscillation. Negative values are rejected by options validation.

**When an operator would change it:** lengthen it on a tree whose post-split load takes a long time to settle; set it to `0` only on a tree where splitting is disabled entirely, so there is no split for healing to stand off from.

### `ShardHealingEnabled`

Whether each tree runs a steady-state observer that automatically folds an over-split tree back towards its registry-pinned base shard count (default: `true`).

A tree that a bulk ingest shattered stays shattered forever without this: shard count only ever grew, and every subsequent cold start paid for the excess. The observer heals it with no operator action, which is the whole point - the deployments that most need healing are the ones nobody reconfigures.

**Cost: a healthy tree polls no shard at all.** The sweep's first phase reads the shard map and the pinned base shard count, both of which the orchestrator already holds, and a tree at or below its base is settled there. Only a tree that really is over-split goes on to poll shard hotness and the tree's quiescence verbs. That is what makes it safe to run forever on every tree.

Healing is deliberately **not** gated on [`AutoSplitEnabled`](#autosplitenabled). Disabling the splitter on an already-shattered deployment is precisely the configuration that most needs healing, and coupling them would leave such a tree damaged forever.

**When off:** no fold is admitted and no shard is polled. A tree whose healing orchestrator has never started registers no reminder and starts no timer. One that is already running keeps sweeping on its timer until it deactivates, but each sweep now only reads the tree's shard map and records a `disabled` decision (still publishing the backlog), and its once-a-minute keepalive reminder stays registered - every later tick of it returns without doing anything. An in-flight fold is left to its own resumable coordinator and is never cancelled, so the tree stays consistent.

It is worth knowing how fast each direction is. Turning it **off** takes effect on the next sweep, because every sweep re-reads the option. Turning it back **on** resumes an orchestrator that has run before on its next sweep if its timer is still armed, otherwise on its next once-a-minute keepalive reminder, which stays registered while healing is off - the same shape as [`AutoSplitEnabled`](#autosplitenabled). Only a tree whose orchestrator has never started, because healing was off every time the tree bootstrapped it, waits longer: the orchestrator does not latch itself while disabled, so it starts on the next bootstrap call, and the tree issues that call when it activates - so in practice re-enabling is picked up the next time the tree activates, whether or not anything writes to it. No redeploy is needed either way, and off is never slower than on, which is the right direction for a kill switch.

**When an operator would turn it off:** to isolate healing while diagnosing shard-routing or consolidation faults, or on a tree that is deliberately over-provisioned above its registry pin and should stay that way. To pause healing while still measuring the backlog, prefer `MaxConcurrentShardConsolidations = 0` instead.

```csharp verify
// Stop automatic healing on one tree (takes effect on the next sweep):
siloBuilder.ConfigureLattice("hand-tuned-tree", o => o.ShardHealingEnabled = false);

// Or keep observing the backlog while admitting no folds:
siloBuilder.ConfigureLattice("hand-tuned-tree", o => o.MaxConcurrentShardConsolidations = 0);
```

### `ShardHealingInterval`

How often each tree's healing orchestrator observes the tree (default: 30 seconds). The value is the orchestrator's grain-timer period, so options validation rejects one above about 49.7 days; see [Timeout and budget ceiling](#timeout-and-budget-ceiling).

**Cost:** one sweep per tree per interval. On a healthy tree that is a map read and a comparison, which is why the cadence can be this short.

**When off:** there is no "off". Options validation **rejects** a non-positive interval rather than treating it as disabled, because an interval that could never schedule an observation is far more likely to be a mistake than an intent; the failure message points at [`ShardHealingEnabled`](#shardhealingenabled) instead.

**When an operator would change it:** lengthen it on a box with very many trees, where the aggregate sweep cost matters more than healing latency.

### `EmptyTreeProbeBudget`

Ceiling on the emptiness probe that reshard and resize initiation run before taking their empty-tree fast paths (default: 10 seconds).

`ReshardAsync` and `ResizeAsync` each need only a boolean - "does this tree hold any live key?" - to decide whether they can repin registry state directly instead of starting a migration coordinator. Both used to answer it with `CountAsync`, a strongly-consistent whole-tree fan-out that walks every leaf chain, then discards its result and retries whenever the shard map moves under it, giving up only once [`MaxScanRetries`](#maxscanretries) is exhausted. Initiation is exactly when that map is most likely to be churning, so an unbounded exact count could consume the caller's whole response budget and time the operation out before it had started.

Both now probe existence directly, OR-ing a short-circuiting per-shard check that stops at the first non-empty leaf. That needs no reconciliation against a moving shard map: a count must reconcile because a key migrating between shards is briefly visible on both the source and the destination, which double-counts, whereas a split only ever *moves* keys - never creating, destroying, or leaving one present on neither side - so a key that exists is seen by at least one shard wherever the split has got to, and seeing it twice still just means "a key exists".

This budget is the remaining backstop for a probe that parks rather than returns. The answer is deliberately one-sided: it may report non-empty while the last keys migrate away, but never empty while a key exists anywhere, and only "empty" unlocks a fast path - so the one consequential direction cannot be wrong. Every inconclusive outcome (the budget elapsing, or a shard faulting) is reported as "not empty", so initiation simply proceeds down the normal coordinator path.

Set to `InfiniteTimeSpan` to wait indefinitely; the options validator rejects any other non-positive value.

This option can be changed freely at any time. The new value takes effect on the next reshard or resize.

### `ActivationReadyTimeout`

Hard ceiling on how long a shard root's one-time activation-readiness seed may run before it is abandoned and surfaced to the preparing turn as a `TimeoutException` (default: 15 seconds). The seed is the chain of cross-grain awaits a brand-new or freshly-reactivated shard runs the first time it prepares for an operation: a defensive re-read of its persisted state, its registration with the tree registry, the deterministic root-leaf init pair, and the initial shard-state write.

This seed runs while the shard holds its non-reentrant activation gate. During a startup reshard or a membership change Orleans can reject or park one of those messages (the target registry or leaf activation is not yet visible) and leave the caller-side `await` neither completing nor faulting. Without a ceiling the parked seed pins the gate, every interleaved read/write turn on the activation stalls behind it, the lattice grain's per-shard fan-out saturates at its in-flight limit, and the whole write pipeline wedges with no fault and no activation recycle until the caller-side Orleans response deadline (30 seconds by default) expires. With the ceiling the parked seed is abandoned and the turn faults cleanly with a `TimeoutException`, which the existing transient-exception retry envelope on every mutation path catches and re-runs against refreshed routing or registration once the startup reshard has settled. Abandoning a parked seed never loses data or double-registers: every cross-grain step is idempotent on retry, and a failed shard-state write reverts the in-memory seed so the retry re-runs cleanly.

Set to `InfiniteTimeSpan` to disable the ceiling and restore the historical unbounded-await behaviour; the options validator rejects any other non-positive value.

When the deadline fires, the seed throws `ShardActivationTimeoutException` (publicly visible, derived from `TimeoutException`). The exception is retriable by construction - every cross-grain step in the seed is idempotent on retry - and every public `ILattice` operator that drives the seed transparently absorbs up to two consecutive occurrences before propagating to the caller, so external code generally does not need to special-case the cold-start race. Coverage spans the per-key read / write surface (via the central stale-routing envelope), multi-shard fan-outs (with per-shard wraps so a single shard's seed-timeout retries only that shard, not every sibling), per-tree coordinator entry points (resize / reshard / snapshot / merge / delete / recover / purge / bulk-load / compaction / projection-rebuild), the saga path (`SetManyAtomicAsync`), the digest path (`GetLeafProjectionDigestAsync`), and the per-shard warmup probe. Callers that want to detect or instrument the absorbed retries explicitly can catch the typed exception (it carries `TreeId`, `ShardIndex`, and `TimeoutSeconds` slots for per-occurrence attribution).

This option can be changed freely at any time. The new value takes effect on the next seed.

### `DigestPublishTimeout`

Hard ceiling on how long a single upward digest publish may run before it is abandoned and surfaced to the publishing turn as a `TimeoutException` (default: 15 seconds). It bounds the child-digest propagation an internal node issues to its parent after folding a child's digest, and the same publish from a leaf to its parent.

The publish is a cross-grain RPC that recurses up the internal-node chain toward the shard root. An internal node sends it only after releasing its non-reentrant split gate, and a parent whose gate is busy parks the incoming snapshot for the gate holder to fold rather than waiting for the gate, but an upward await can still be left neither completing nor faulting - a parent that is itself mid-mutation can hold it until the Orleans response timeout. With the ceiling the parked publish is abandoned and the turn faults with a `TimeoutException`. Abandoning a publish never drifts the digest count: the publish never partially applied at the parent, the digest is staleness-tolerant, and the next mutation's dirty-flag publish re-drives convergence. A non-zero `orleans.lattice.internal.digest_publish.timeouts` counter surfaces the condition for internal-node publishes.

It also caps how long an internal node waits for a new child's digest before it links that child, which is one second at most. A child that does not answer in time is linked without its digest, and the call that follows the link reads it.

Set to `InfiniteTimeSpan` to disable the ceiling and restore the historical unbounded-await behaviour; the options validator rejects any other non-positive value.

This option can be changed freely at any time. Leaves and internal nodes resolve their tree's options once per activation, so a new value takes effect on each node's next activation.

### `SoftDeleteDuration`

How long a soft-deleted tree's data is retained in storage before being permanently purged (default: 72 hours). During this window the shards stored under the tree's own id are marked deleted - reads and writes that reach them throw `InvalidOperationException` - but their grain state still exists in the storage provider. On a resized, restored or remediated tree whose data lives behind an alias, the delete marks and later purges the live copy the alias targets; see [Deleting an aliased tree](tree-deletion.md#deleting-an-aliased-tree). After the duration elapses, a grain reminder triggers a full purge that walks every shard stored under the id, clears all leaf and internal node state, and deactivates each grain. Each purged shard keeps only a purge tombstone, so a caller that still addresses the purged copy is refused rather than served an empty tree (see below).

A resize uses the same window for the tree's old physical copy. It soft-deletes that copy silently - the tree does not read as deleted and no tree-lifecycle event is published - and `ILattice.UndoResizeAsync` can reverse the resize until the copy is purged. See [Retiring a resized tree's original copy](tree-deletion.md#retiring-a-resized-trees-original-copy). The copy an undone resize discards is purged after the same window, but its write-ahead-log retention is released at once; see [Discarding an undone resize's copy](tree-deletion.md#discarding-an-undone-resizes-copy).

Set to `TimeSpan.Zero` to purge on the first reminder tick, which fires one minute after the delete (the reminder period is clamped to a 1-minute minimum by the Orleans reminder floor).

The window bounds how long a copy can be recovered or a resize undone; it is not a bound on how long a router may cache a copy, and correctness does not depend on it. A routing activation caches a tree's (physical copy, shard map) pair for its lifetime and refreshes it only when a shard refuses it, and nothing collects an idle one within the window. So a router can still address a resized tree's old copy - or any other purged copy - after the purge, however short the window. The purge therefore leaves a tombstone on every shard: a call routed through the tree's alias is refused with the same stale-routing signal the soft-delete window gives, so the router refreshes and retries on the live copy, unless the registry resolves the tree to the purged copy again because the id was deliberately reused (see [Reusing a purged tree ID](tree-deletion.md#reusing-a-purged-tree-id)). Before this ([#4503](https://github.com/NSTA1/Orleans.Lattice/issues/4503)) a purged copy answered such a router's read as empty and accepted, then lost, its write.

```csharp verify
// Retain deleted trees for 7 days
siloBuilder.ConfigureLattice(o => o.SoftDeleteDuration = TimeSpan.FromDays(7));

// Immediate purge for a specific tree
siloBuilder.ConfigureLattice("ephemeral-tree", o =>
{
    o.SoftDeleteDuration = TimeSpan.Zero;
});
```

This option can be changed freely at any time. A deleted tree's purge reminder fires on the cadence of the value in force when it was deleted, but each tick compares the elapsed time against the current value, and the reported recovery deadline is computed from the current value too. A change therefore also reaches trees that are already soft-deleted: lengthening it defers their purge to the first reminder tick at or after the new deadline, while shortening it cannot purge one before its first reminder tick.

With `Orleans.Lattice.Apps`, an installed app's manifest can declare this value for each tree the app creates, and `AddLatticeApps` applies it to those trees' named options as a configure step. Under the registration-order rule above, any `ConfigureLattice` call that sets `SoftDeleteDuration` and is registered after `AddLatticeApps` - global or per-tree - still wins. See [Orleans.Lattice.Apps](../lattice.apps/README.md).

### `SplitDrainBatchSize`

Number of entries per batch during the shadow-write drain phase of an adaptive split (default: 1024). Larger batches reduce the number of drain rounds but increase per-round memory and storage I/O. The options validator does not check it; a value of `0` or less falls back to the 1024 default.

This option can be changed freely at any time.

### `StarvationDriveBudget`

Hard ceiling on how long a single WAL GC starved-leaf checkpoint drive may run while holding a permit on the per-silo WAL replay concurrency gate, before it abandons its replay and releases that permit (default: 5 minutes = `4 * WalDrainBudget`).

**What it defends against (issue #3065).** The retention sweep reactivates a dormant leaf whose unusable durable pin is blocking its tree's WAL cursor floor, and drives that leaf's outstanding replay under the same replay permit gate the activation path uses. Before this budget existed, every await inside the permit-guarded region was passed `CancellationToken.None`: no timeout, no cancellation, anywhere. A drive whose commit-log read never returned therefore held one of a small number of per-silo permits **indefinitely**, and could not even be cancelled. The gate drained, every subsequent leaf activation on that silo queued behind it, and the silo presented as an activation outage. Measured on a frozen production container: gate ceiling 2, available 0, 345 activations queued, the oldest for 66.8 minutes.

A caller-side timeout does not help and is not what this option is. The sweep's grain call already times out at the Orleans response-timeout default and records `undelivered`; abandoning the caller's wait does nothing to the grain-side method, which keeps running and keeps holding its permit. The budget has to be enforced **inside** the permit-guarded region, which is what this option does.

**How the budget is enforced.** The drive creates a `CancellationTokenSource` for the budget and passes its token to every await in the region, and additionally bounds its own wait on the work with that token. Both halves are needed and they fail differently: the token genuinely terminates work that honours cancellation, while the wait bound covers a host-supplied storage call that ignores it. In the second case the storage call keeps running detached - but **without a permit**, which is the property that matters. The permit is acquired and released in the outer frame, the only frame guaranteed to run its `finally`, so abandonment cannot skip the release.

**Sizing.** The default is `4 * WalDrainBudget`. A full starved-leaf replay reads at most `MaxLeafReplayEntries` entries in slices of `WalReplaySliceBudget`, which at the shipped defaults is 40 slice reads; 5 minutes leaves 7.5 seconds per read against a healthy sub-millisecond read and a 15-second `WalFlushTimeout`, so a legitimately slow replay finishes comfortably inside it. Raise it if your storage tier is slow enough that real drives are being abandoned - the `orleans.lattice.wal.replay.starvation_drive_abandonments` counter tells you, and it is the only series that can. Lower it only if you are willing to trade drive completion for faster permit recovery.

**Each slice read also has a deadline (issue #6007).** Within the budget, every slice read a drive makes is given up after two thirds of the silo's grain-call response timeout (`SiloMessagingOptions.ResponseTimeout`, resolved once per silo), never less than one second. A read that storage does not answer in that time ends the drive with the `TimedOut` verdict, counted on `orleans.lattice.wal.replay.starvation_drive_abandonments` with `reason="slice_read_deadline"`, instead of surfacing as a raw `TimeoutException` from the cluster. The prefix the replay banked is kept and the permit is released, and the shared page fill the read was waiting on keeps running, so the next drive is served from it. The WAL GC sweep does not charge a timed-out drive against the floor holder's attempts; see `storage_stalled` in [Metrics](metrics.md). When the response timeout is infinite, only this budget applies. An opening leaf gives each read the same deadline. It gives up its replay permit, queues for it again and makes the read once more, until it has stood still for four times [`LeafReplayBarrierWaitBudget`](#leafreplaybarrierwaitbudget).

**`InfiniteTimeSpan` is rejected, unlike most other timeout options here.** An infinite budget restores exactly the outage this option exists to bound, so it is refused at validation rather than honoured at runtime. The validator also rejects zero and negative values.

**Observability.** An abandoned drive increments `orleans.lattice.wal.replay.starvation_drive_abandonments` (tagged `tree` and `reason`: `budget` or `slice_read_deadline`), zero-primed per tree beside the sweep's `attempted` arm so an absent series proves the build is not deployed rather than that no drive has run, and emits a warning log carrying the leaf, the tree, the budget and how long the drive actually ran. The warning takes one of two forms, split at the moment the drive acquired its replay permit (issue #3479). A drive that **was replaying** reports the time it spent being admitted to the replay gate, the time it spent replaying, and how far the replay advanced the leaf's checkpoint (in memory and persisted) before it was abandoned; only this form points at the storage provider and the leaf's replay gap. A drive that was abandoned **before it was admitted** never read storage, so its warning says so and says to raise the budget. GC drives never queue for a replay permit - one that finds no capacity is refused at once, counted on `orleans.lattice.saturation.refusals` under the `replay_permit_admission` source and returned as the `drove_admission_refused` verdict rather than abandoned - so this form arises only when admission itself outlasts the budget: a budget far too small, or a stall of the drive's thread while it is admitted. It also records the `drove_timed_out` verdict on `orleans.lattice.wal.gc.blocked_leaf_reactivations` - but that arm is near-silent in practice, because the caller has usually already timed out, so read the counter and not the verdict. See [Metrics](metrics.md).

This option can be changed freely at any time. A drive reads the budget from its leaf's resolved options, which a leaf resolves when it activates, so a new value reaches each leaf on its next activation.

A drive first waits for the leaf to open, for at most [`LeafReplayBarrierWaitBudget`](#leafreplaybarrierwaitbudget), before it takes a permit. A leaf that has not opened by then is not driven: the sweep retries it later, and the leaf keeps holding the log ([#6985](https://github.com/NSTA1/Orleans.Lattice/issues/6985)).

### `LeafReplayBarrierWaitBudget`

The longest one leaf data operation waits for its activation's WAL replay barrier before it fails with a retryable `LatticeSaturatedException` (`LatticeSaturationSource.ReplayPermitAdmission`; default: 15 seconds). It often fails without waiting at all (see below).

**What it defends against (issue #6447).** Every leaf read and write first awaits the replay that brings the leaf up to date with its WAL. Leaf calls do not interleave, so while one request waits on the barrier every other request to that leaf queues behind it. Before this budget existed the wait was bounded only by the activation's lifetime, so a replay parked indefinitely - for example queued for a per-silo replay permit that never came free - wedged the leaf for as long as it stayed active. Scans over that leaf then failed every page with `ScanPageStalledException`, indefinitely.

**How it is enforced.** Each request bounds its own wait on the barrier with this budget and fails when it fires, releasing the leaf to the next queued request: a point operation with a retryable `LatticeSaturatedException` (`ReplayPermitAdmission`) carrying the budget's `TimeoutException` - a point write has applied nothing, because every leaf write awaits the barrier first ([#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)) - and a range read with a retryable `LatticeSaturatedException`. The replay itself keeps its place, so a slow but healthy replay is not starved by impatient readers. A replay that has read and applied nothing for four budgets is treated as parked: the request whose budget fires cancels it, and the next request arms a fresh replay. The fresh one starts once the cancelled one has ended, because a storage call the cancelled one is in still runs to its end. If that takes four more budgets, the leaf ends its activation and opens in a new one ([#7004](https://github.com/NSTA1/Orleans.Lattice/issues/7004)).

Once one operation has waited a whole budget, a read, write or delete of given keys is refused at once until the leaf is open ([#7015](https://github.com/NSTA1/Orleans.Lattice/issues/7015)). The refusal is the same `LatticeSaturatedException`, without a `TimeoutException` inside. A shard serves most of its calls one at a time, so without this rule every call that waited for the closed leaf would hold up the other leaves of the shard. `SetManyAsync` and the internal steps of splits, merges and atomic writes keep their wait.

A caller who reads given keys (`GetAsync`, `GetWithVersionAsync`, `ExistsAsync`, `GetManyAsync`), or writes one key (`SetAsync`, `SetIfVersionAsync`, `GetOrSetAsync`, `DeleteAsync`, a CRDT change), does not see that refusal while there is hope. The tree's router waits for him, where nobody of the shard queues behind him, and asks the leaf again after 0.1 seconds, then at growing distances of up to about one second. It hands on the refusal once five sixths of the silo's response timeout are over (25 seconds by default), so that the caller learns the reason before his call times out. Each waiting call keeps one of the 256 places the router has per tree and silo. So at most 64 calls of a tree wait on a silo, and any further one is refused at once.

A write is only sent again when the leaf refused it before anything was done. If its shard has applied it and is then refused while it sends it on to the shard that takes the key over, or if an earlier try may have been applied, the caller gets a `LatticeSaturatedException` whose `WriteOutcomeUnknown` is `true`. A host of an older version does not tell the two apart, so during a rolling upgrade a write can still be refused at once.

A range read does not hold the leaf turn on a replay that is unlikely to finish within its budget. It is refused at once, with the same retryable `LatticeSaturatedException`, when the replay is parked in the replay permit queue (issue #6523), when an admitted replay has already been pending for one budget, or when the replay was re-armed after an earlier attempt stalled or failed transiently and has not completed yet (issue #6691). An admitted replay that has refused a range read once is abandoned on the next one if it has stood still for one budget, rather than after four, so the next request re-arms it against the surviving activations (issue #6695). A replay that still moves is never abandoned for its age, however long its catch-up takes ([#7011](https://github.com/NSTA1/Orleans.Lattice/issues/7011)).

**Sizing.** Keep it below [`MaxScanPageStallDuration`](#maxscanpagestallduration) (25 seconds by default) so a scan page sees the leaf fail and retries rather than reporting a stall. `InfiniteTimeSpan`, zero and negative values are rejected at validation, because an unbounded wait restores the wedge.

This option can be changed freely at any time. A leaf reads it from its resolved options, which it resolves when it activates, so a new value reaches each leaf on its next activation.

### `StorageUsageCacheTtl`

Cache lifetime for `ILattice.GetStorageUsageAsync` reports (default: 10 seconds). The per-tree storage-usage aggregator fans out across the tree's shards and WAL partitions to assemble a byte-accurate `TreeStorageUsageReport`; this TTL coalesces repeat callers (dashboard scrapes, the background poller, and direct API calls) so a single fan-out serves a whole window. Set to `TimeSpan.Zero` to disable caching - every call fans out fresh. See [Tree Storage](tree-storage.md#measuring-retained-storage-at-runtime).

```csharp verify
// Hold storage reports for 30 s to cut dashboard fan-out cost
siloBuilder.ConfigureLattice("metrics-tree", o => o.StorageUsageCacheTtl = TimeSpan.FromSeconds(30));
```

This option can be changed freely at any time.

### `StorageUsagePollInterval`

Cadence at which every silo's background storage-usage poller calls `ILatticeAdmin.PollWalUsageAsync` so the WAL-bytes and over-threshold storage gauges (`orleans.lattice.storage.wal_bytes`, `orleans.lattice.storage.policy.over_threshold`) populate automatically, without any caller having to invoke `ILattice.GetStorageUsageAsync`. Default 15 seconds. The poll path is **leaf-free**: it activates only WAL partition grains, so idle trees stay cold. The poll fans out to every registered tree's WAL-only aggregator; each is a single cluster-wide activation, so its publish lands on its own host silo's metrics sink however many silos poll. The tree's deep aggregator publishes the same WAL-bytes series on its own host silo and is placed independently, so more than one silo can export a series for one tree: aggregate the storage gauges across silos with `max by (tree)`, not `sum by (tree)` (see [The `tree` dimension across aliasing](metrics.md#the-tree-dimension-across-aliasing)). Running the poller on every silo is intentional - it needs no leader election, and the aggregator's `StorageUsageCacheTtl` coalesces redundant polls from sibling silos. When a tree's aggregator migrates to another silo, the old silo stops refreshing that series and it expires from its sink after a staleness horizon (four times the slowest active poll interval, floored at 60 seconds), so a migration does not leave a duplicate series behind for good. This poll does not measure the snapshot-bytes and leaf-state-bytes gauges, and the total-bytes gauge publishes nothing for a tree until a deep path has measured it (see [`StorageUsageDeepPollInterval`](#storageusagedeeppollinterval)); after that, each poll recomputes the total from the freshly polled retained WAL payload plus the last deep snapshot and leaf-state figures, so between deep refreshes its WAL term is the retained payload rather than the physical occupancy a deep refresh uses.

This is a **global** knob read from the default (unnamed) options; per-tree overrides do not apply. Set to `TimeSpan.Zero` or a negative value to stop this WAL-bytes poll; while [`StorageUsageDeepPollInterval`](#storageusagedeeppollinterval) is also disabled (its default) the poller then does nothing, and the gauges populate only when the public storage-usage API is called.

```csharp verify
// Poll every 5 s for tighter dashboard freshness
siloBuilder.ConfigureLattice(o => o.StorageUsagePollInterval = TimeSpan.FromSeconds(5));

// Disable the poller (gauges populate only on explicit API calls)
siloBuilder.ConfigureLattice(o => o.StorageUsagePollInterval = TimeSpan.Zero);
```

This option is read once when the poller starts on each silo.

### `StorageUsageDeepPollInterval`

Optional cadence at which the same background poller *also* drives the **deep** storage gauges - `orleans.lattice.storage.snapshot_bytes`, `orleans.lattice.storage.leaf_state_bytes`, and `orleans.lattice.storage.total_bytes` - by calling the non-force `ILatticeAdmin.GetTotalStorageUsageAsync`. The faster [`StorageUsagePollInterval`](#storageusagepollinterval) poll refreshes only the WAL-bytes surface (it touches only WAL partition grains); this deep poll additionally reads each shard root's incrementally-maintained byte totals. That read is **O(1) per shard root** - it never walks the leaf chain or activates per-leaf snapshot grains - so it activates only the shard roots and never pins idle leaves resident. It never invokes the operator-only force-refresh (`ILatticeAdmin.RefreshStorageUsageAsync`) that re-walks every leaf.

Defaults to `TimeSpan.Zero`, which **disables** the deep poll: the snapshot / leaf-state / total-bytes gauges then populate only on demand via `ILattice.GetStorageUsageAsync` or the operator-driven `ILatticeAdmin.RefreshStorageUsageAsync`. Set a positive value - typically a small multiple of `StorageUsagePollInterval` - to keep the deep gauges live on a dashboard. A value at or below `TimeSpan.Zero` disables it. Like `StorageUsagePollInterval`, this is a **global** knob read from the default (unnamed) options; per-tree overrides do not apply. The sink's staleness horizon is sized off the slower of the two cadences, so a deep series survives a few missed deep polls before expiring after a real migration. While the deep poll is disabled, the deep gauges report *no measurement at all* for a tree rather than a synthesised zero, and the companion `orleans.lattice.storage.usage_deep_published` gauge reads `0` for that tree so the absence is explained rather than merely silent (see [Metrics](metrics.md) and issue #2693).

```csharp verify
// Refresh the deep storage gauges once a minute (WAL bytes still refresh
// on the faster StorageUsagePollInterval cadence).
siloBuilder.ConfigureLattice(o => o.StorageUsageDeepPollInterval = TimeSpan.FromSeconds(60));

// Leave disabled (default): deep gauges populate only on explicit API calls.
siloBuilder.ConfigureLattice(o => o.StorageUsageDeepPollInterval = TimeSpan.Zero);
```

This option is read once when the poller starts on each silo.

### `StorageUsageRollupBudget`

Wall-clock budget a cluster-wide storage-usage roll-up may spend sampling trees before it stops dispatching and returns what it has (default: 20 seconds). Applies to `ILatticeAdmin.GetTotalStorageUsageAsync` and `ILatticeAdmin.RefreshStorageUsageAsync`.

Bounding the fan-out with [`MaxConcurrentStorageUsageTrees`](#maxconcurrentstorageusagetrees) and [`MaxConcurrentStorageUsageSurfaces`](#maxconcurrentstorageusagesurfaces) caps the *burst* a roll-up imposes, but it cannot cap the *total* work: a deep refresh re-walks every shard of every tree, so a large enough catalogue cannot be sampled inside one Orleans response deadline however gently it is dispatched. Without a budget the whole call then fails on the deadline and the caller learns nothing at all. With one, the trees sampled so far report real figures, the remainder report as not-answered, and `ClusterStorageUsageReport.Partial` is set - the same "an honest flagged lower bound beats a silently wrong or absent answer" rule the per-surface reporting follows.

Set it comfortably below the response deadline of the transport carrying the call, so the truncated report can still be returned. A non-positive value **disables** the budget, restoring run-to-completion behaviour. A positive budget is armed as a cancellation timer, so options validation rejects one above about 49.7 days (see [Timeout and budget ceiling](#timeout-and-budget-ceiling)); disable the budget with a non-positive value rather than `TimeSpan.MaxValue`.

This is a cluster-wide knob read from the default (unnamed) options by the admin grain that drives the roll-up; per-tree overrides do not apply, because that grain is not keyed by tree.

```csharp verify
// Allow a larger catalogue longer to sample before the roll-up truncates.
siloBuilder.ConfigureLattice(o => o.StorageUsageRollupBudget = TimeSpan.FromSeconds(45));

// Disable the budget: sample every tree however long it takes.
siloBuilder.ConfigureLattice(o => o.StorageUsageRollupBudget = TimeSpan.Zero);
```

This option can be changed freely at any time; a new value applies to the next roll-up.

### `TombstoneGracePeriod`

How long a deleted key's tombstone is retained before it becomes eligible for permanent removal by the compaction process (default: 24 hours). The grace period exists so that all cache replicas (leaf lookup cache activations across silos) have time to observe the delete via delta replication before the tombstone disappears.

Set to `Timeout.InfiniteTimeSpan` to disable tombstone compaction entirely. This is useful for trees where deletes are rare or where tombstone accumulation is acceptable.

```csharp verify
// Compact aggressively (12 hours)
siloBuilder.ConfigureLattice(o => o.TombstoneGracePeriod = TimeSpan.FromHours(12));

// Disable compaction for a specific tree
siloBuilder.ConfigureLattice("archive-tree", o =>
{
    o.TombstoneGracePeriod = Timeout.InfiniteTimeSpan;
});
```

This option can be changed freely at any time. The new grace period takes effect on the next compaction reminder tick. The reminder interval is automatically set to match the grace period (clamped to a minimum of 1 minute, the Orleans reminder floor).

### `TxDecisionRetention`

Retention window for a completed saga's commit/abort decision in the per-tree transaction registry after the saga asks the registry to forget it (default: 60 seconds). The registry stamps a forgotten-at tombstone instead of evicting the decision; for the duration of the window the registry's status and snapshot reads continue to surface the decision so that a process which installs a *new* pending bucket on that txid *after* the saga's terminal fan-out can still resolve the verdict and apply the terminal directly.

The primary race the window guards is the retroactive shadow-forward sweep at the start of an adaptive shard split: the split coordinator replays every in-flight prepared mutation from the source leaves into the destination shard's pending-saga buckets. A destination leaf refuses a replayed or shadow-forwarded prepare whose saga has already decided by reading the retained verdict from the logical tree's registry, and the post-sweep cleanup pass resolves any orphan bucket whose terminal has already broadcast the same way. Without retention, a saga that completed microseconds before the sweep could not be recognised as decided, and would leave a destination-shard orphan with no recoverable outcome.

Once the window elapses the decision is *masked* rather than deleted: the registry's status and snapshot reads report the saga as indeterminate ("a decision exists, and this tree is no longer entitled to report it") rather than as in flight. A txid the tree never recorded at all still reports in flight. Read paths hide a prepared key whose saga is indeterminate instead of falling through to its pre-saga value, because absence asserts nothing while in flight would be an affirmative and possibly wrong claim that the saga did not commit.

Expired tombstones are physically purged by the next forget call against the registry (an inline prune pass), or by a new saga's admission check when the registry shard is at its [`TxRegistryAdmissionBudgetBytes`](#txregistryadmissionbudgetbytes) budget; a repeated commit or abort mark carrying the *same* outcome is recognised as idempotent and deliberately leaves the tombstone in place, so it can never resurrect a decision the tree already retired. A tombstone held by a live point-in-time cursor pin is skipped by both the purge and the read-side mask, so a pinned snapshot keeps reading its decisions for as long as the pin lives. On a host with replication enabled, every tree's expired tombstone is additionally held until every write-ahead-log partition has trimmed past a tail sample taken after the forget, because a prepare of the saga can outlive its decision in the log and be re-shipped to a bootstrapping peer, which can only settle it against a decision the registry still stores ([#4508](https://github.com/NSTA1/Orleans.Lattice/issues/4508)); see [Atomic writes](atomic-writes.md). There a tombstone lives for the longer of this retention and the WAL trim lag, stays masked, and still counts against [`TxRegistryAdmissionBudgetBytes`](#txregistryadmissionbudgetbytes), so a slow-trimming log lowers the saga rate a registry shard admits and a log that stops trimming eventually refuses new sagas until it trims again; a zero retention still tombstones the decision there instead of dropping it. Set `TimeSpan.Zero` to restore the pre-tombstone immediate-evict semantic (legacy behaviour; reintroduces the orphan risk - reserved for tests or trees with `AutoSplitEnabled = false`). Increase beyond 60 s only if your operational profile produces sweep durations longer than that (very large shards under sustained write load, cascading split storms).

This option can be changed freely at any time.

### `TxRegistryAdmissionBudgetBytes`

Fail-safe admission bound on each saga decision registry shard's row (default: 768 KiB, `null` disables it). A tree's registry is split into [`TxRegistryShardCount`](#txregistryshardcount) shards, and each shard persists its whole state as one grain-state row, and every completed saga the registry is asked to forget leaves a tombstone in that row for [`TxDecisionRetention`](#txdecisionretention). Group commit (issue #3475) lets one tree run far more sagas per second than before. So the tombstone count, which is roughly throughput multiplied by retention, can now grow the row past what a storage provider accepts in a single row: about 1 MB for Azure Table grain state. Once the row is that large, every registry write fails, and with it every saga on the tree.

The bound refuses **new** sagas before they do any work, and never refuses work already under way. Before each new saga registers, the registry computes an O(1) estimate of its row size from dictionary counts. The estimate is deliberately weighted to over-count against the real JSON row. If the estimate is at or above the budget, the registry first purges any tombstones that have aged out of the retention window. If the estimate is still at or above the budget, the saga fails with a `LatticeSaturatedException` whose `SaturationSource` is `LatticeSaturationSource.TxRegistryCapacity`.

The refusal is retryable. A refused saga discards the transaction id it drew, so a retry mints a fresh id and, with more than one [`TxRegistryShardCount`](#txregistryshardcount) shard, may land on a shard with room; a single shard's capacity returns only as its tombstones age out, which takes seconds, so on an unsharded tree retry after a back-off. The library never retries a refused single-tree write. A cross-tree write has already recorded its preparing phase and armed its one-minute keepalive reminder before it dispatches the sub-sagas, so while the caller still receives the refusal, the keepalive re-dispatches the prepare phase about once a minute until the sub-sagas are admitted. Recording a saga's commit or abort decision, forgetting a completed saga, recovery, and every status read are never refused, so in-flight sagas always complete, and completing them is what frees room.

Ceiling maths. One tombstone costs about 116 bytes of JSON, so a 1 MB row holds about 8,600 tombstones. At the default 60 s retention, that is about 143 sagas/s sustained per registry shard. The estimate weights a tombstone at 128 bytes (its decision entry plus its forgotten-at stamp), so the 768 KiB default admits about 6,100 tombstones, or about 100 sagas/s per shard at 60 s retention, and leaves headroom for concurrent admissions to overshoot, since each check is a probe and not a reservation. These figures are **per registry shard**: each shard admits against its own row and its own budget, so a tree with eight shards sustains about 800 sagas/s at 60 s retention. Those figures cover single-tree sagas, and cross-tree sub-sagas on a host without replication. On a host with replication enabled, each cross-tree sub-saga also keeps its cross-tree membership (operation id, participant trees, decision stamps and sequences: about 1.1 KiB of JSON, weighted at 1,280 bytes) in its tree's registry for as long as its tombstone, so a shard retains only about 530 cross-tree decisions, or about 9 sustained cross-tree sagas/s at the default budget and retention ([#5073](https://github.com/NSTA1/Orleans.Lattice/issues/5073)). A host without replication records no membership, because only replication reads one. To raise the ceiling further, raise [`TxRegistryShardCount`](#txregistryshardcount), which is the preferred lever because it changes no correctness window. Shortening `TxDecisionRetention` also raises it, subject to that option's own safety guidance.

```csharp verify
siloBuilder.ConfigureLattice("orders", o =>
{
    o.TxRegistryAdmissionBudgetBytes = 512 * 1024;
});
```

Set `null` only on a storage provider with no practical per-row limit. The value must be at least 1 when set. This option can be changed freely at any time.

### `TxRegistryShardCount`

Number of saga decision registry shards that new sagas are minted across, per tree (default: 1, range 1 to 256). Each shard is a separate registry grain activation keyed `_lattice_txshard_{n}_{treeId}`, with its own persisted row, its own [`TxRegistryAdmissionBudgetBytes`](#txregistryadmissionbudgetbytes) budget, and its own decisions revision. The sustained atomic-saga rate a tree can retain within [`TxDecisionRetention`](#txdecisionretention) therefore scales linearly with the shard count: about 100 sagas/s per shard at the default budget and retention.

A saga's shard is chosen when its transaction id is minted, and the shard index is stamped into the id itself (a version-8 UUID). Every later registry call for that saga - from the saga coordinator, a leaf resolving a pending intent, a shard root, a split, or a replication receiver - routes to the owning shard from the stamped index alone, never from this setting. Tree-wide reads (multi-key reads, scans, cursors, backups, and replication snapshots) fan out over every shard up to the tree's durable shard high-water mark, which a shard raises before its first write, plus the legacy registry, and sum the per-shard revisions; a per-silo coalescer shares one fan-out across the concurrent reads of the same tree.

**Opt-in.** The default of `1` keeps the pre-sharding layout: one registry per tree, keyed by the bare tree id, and ordinary version-4 transaction ids that route to it. A silo running an older version resolves every txid against that legacy registry, so raise the value only once every silo, and every replication peer that applies this cluster's sagas, runs a version that understands sharded ids. Transaction ids minted before the change keep routing to the legacy registry, which tree-wide reads always include, so enabling sharding needs no migration and the legacy row drains within one retention window.

**Changing the value.** Because routing never reads the setting and tree-wide reads cover the durable high-water mark, silos configured with different values still agree on every read, and changing the value on a live cluster is safe in either direction. Raising it spreads new sagas across more shards; lowering it, to `1` included, reroutes nothing and still reads every shard already written to.

Eight shards lift the per-tree ceiling from about 100 to about 800 sagas/s while keeping a tree-wide read at nine registry calls (eight shards plus the legacy registry) and one high-water read.

```csharp verify
siloBuilder.ConfigureLattice(o =>
{
    o.TxRegistryShardCount = 16;
});
```

This option is read from the global (unnamed) options, so a per-tree override has no effect.

### `VersionVectorRetention`

Declared retention window for `VersionVector` replica entries (default: `InfiniteTimeSpan`, no pruning). **No Lattice component currently reads this option, so setting it has no effect**: nothing in the library prunes a version vector with a cutoff derived from it, and no cache expunges vectors on its schedule. The pruning primitive it describes is the public `VersionVector.PruneOlderThan(long minRetainedUtcTicks)`, which removes every replica entry whose wall-clock tick is older than the cutoff. A host that prunes vectors itself must apply the same cutoff on every replica that merges against them, because a pruned entry is reinstated by the next merge with a replica that still holds it.

There is an advisory lower bound, `LatticeOptions.DefaultMinVersionVectorRetention` (1 hour). It is **not enforced** - it is provided only as a reference constant - but a cutoff below it is typically unsafe on networks where clock skew exceeds the window, because pruning may then drop entries that are still causally relevant.

### `WalBytePressureReclaimTarget`

Low-water fraction of `WalMaxRetainedBytes` that disarms the advisory byte-pressure policy (default: `0.8`), providing hysteresis so a tree hovering near the ceiling is not trimmed on every GC pass. The policy *arms* when the WAL's sampled on-disk occupancy (see [`WalMaxRetainedBytes`](#walmaxretainedbytes)) crosses the full ceiling (high-water) and re-triggers a byte-pressure trim on each pass until a sample, taken before or after a pass's trim, finds that occupancy at or below `WalMaxRetainedBytes * WalBytePressureReclaimTarget` (low-water), at which point it disarms. While disarmed, growth that stays inside the `(low-water, ceiling]` band does not re-trigger. The value is not validated at startup but is sanitised when a pass evaluates it: a value above `1` is treated as `1`, and a non-positive or `NaN` value falls back to the default `0.8`. Ignored when `WalMaxRetainedBytes` is `null`. See [WAL](wal.md) and [Tree Storage](tree-storage.md).

This option can be changed freely at any time. The new value takes effect on the next GC tick.

### `WalMaxBatchBytes`

Maximum byte budget the WAL partition grain accumulates into a single storage flush (default: **4 MiB**, `4L * 1024 * 1024`). Whichever of `WalMaxBatchBytes` or `WalMaxBatchEntries` is reached first triggers the flush. Measured against the *exact* serialised size of each `WalRecord` under the WAL grain's wire format - the per-entry encoder walks every field through the same Orleans-binary codec the storage provider sees, and the bytes it produces are handed straight to `IWalStorageProvider.AppendEncodedBatchAsync`, so the grain pays exactly one encode per append and the budget is an exact ceiling for any batch of more than one entry (a single entry larger than the whole budget is flushed alone rather than refused), suitable for sizing against the Azure Table Storage 4 MB transactional-batch limit (which has zero tolerance for under-counts).

This option can be changed freely at any time. The new value takes effect on the next batch boundary.

### `WalMaxBatchEntries`

Maximum number of WAL entries the partition grain coalesces into a single storage flush (default: 100). Lower values reduce per-entry flush latency at the cost of throughput. Whichever of `WalMaxBatchEntries` or `WalMaxBatchBytes` is reached first triggers the flush.

This option can be changed freely at any time. The new value takes effect on the next batch boundary.

### `WalFlushTimeout`

Hard ceiling on how long a single WAL partition flush may run before it is cancelled and surfaced to callers as a `LatticeSaturatedException` with `SaturationSource` = `WalStorageFault`, carrying the deadline's `TimeoutException` as its inner exception (default: 15 seconds). The abandoned provider call may still land, so the write's outcome is unknown ([#6863](https://github.com/NSTA1/Orleans.Lattice/issues/6863)). The ceiling covers both the storage-provider append and the post-failure tail resync.

Bounding the flush is what keeps a provider call that hangs indefinitely - for example against a partition left half-activated by a placement/reshard race - from pinning its in-flight slot forever. Without a ceiling the hung slot is never removed from the in-flight chain, the chain saturates at `WalMaxPendingBatches`, and every subsequent append back-pressures behind a flush that can never settle (a steady-state stall with no fault and no activation recycle). With the ceiling the hung flush faults cleanly, the existing failure handler resynchronises the offset tail from the provider, drains the chain, and callers retry. The flush the deadline gave up on may still be running and may still land, so the resync re-seeds the allocator past it rather than reusing its offsets, and a reactivation on the same silo does the same. A call that never lands leaves a hole that readers pass once it settles (#5799).

The default of 15 seconds sits above the Azure Tables SDK's worst-case legitimate retry envelope under sustained throttling (~10 seconds: three exponential backoffs plus the call times), so a healthy flush never trips it, yet well below the SDK's per-try network timeout so a true hang is still caught and the wedged shard self-heals promptly. Set to `InfiniteTimeSpan` to disable the ceiling and restore the historical unbounded-await behaviour; the options validator rejects any other non-positive value.

This option can be changed freely at any time. The new value takes effect on the next flush.

### `WalAppendDispatchTimeout`

Hard ceiling on how long the per-tree WAL writer will wait on a single outbound append dispatch to a WAL partition grain before abandoning the await and surfacing a `LatticeSaturatedException` to the caller (default: 30 seconds). The deadline's `TimeoutException` is the inner exception, and the source says what happened to the append ([#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)): `WalStorageFault` when the dispatch to the partition grain outlived it (the call may still complete, so the outcome is unknown), and `WalAdmission` when the append waited the same deadline for a free slot in its partition's pending-append tracker and was never dispatched (nothing written).

The dispatch is the writer-side cross-grain RPC into the WAL partition grain - it is the outermost observable seam on the write pipeline and was historically unbounded on the writer side, so a wedged partition activation would hold every caller's dispatch parked until the Orleans response deadline (30 seconds by default) expired - a blind hang with no per-shard attribution. Bounding the dispatch converts that blind hang into a structured fault with per-shard counter attribution (the `orleans.lattice.wal.append_dispatch.timeouts` counter, tagged `tree` and `shard`), so a wedged shard surfaces immediately and the request pipeline releases its slot rather than back-filling behind the wedge.

This option does **not** fix the wedge mechanism itself - the grain-side flush / activation deadlines already bound their own regions - it bounds the symptom on the writer side and makes every wedge attributable to a specific `(tree, shard)` in O(timeout) instead of O(response timeout) time.

The default of 30 seconds sits above the legitimate envelope of a fully-saturated dispatch (one healthy flush + headroom). It is the same figure as the Orleans default response timeout, so on a stock silo the two deadlines coincide and what this bound adds is the typed, per-shard-attributed fault; it surfaces a true park ahead of the Orleans deadline only on a silo whose `ResponseTimeout` is raised above it. Set to `InfiniteTimeSpan` to disable the ceiling and restore the historical unbounded-await behaviour; the options validator rejects any other non-positive value.

This option can be changed freely at any time. The new value takes effect on the next dispatch.

### `WalFlushPreflightTimeout`

Hard ceiling on how long a WAL partition's flush may spend in its preflight region (the synchronous setup and initial scheduler yield that precede the bounded provider call) before the flush is abandoned and the slot drains (default: 5 seconds).

The preflight region is normally microseconds, but if the activation's grain scheduler never resumes the post-yield continuation (e.g. a startup reshard / membership change parked the activation, a non-cooperative work item is hogging the scheduler, or the activation is being torn down mid-flush) the slot sits in the partition's in-flight chain with no deadline armed - the existing `WalFlushTimeout` only covers the provider call, which has not yet been issued - and the chain saturates at `WalMaxPendingBatches` with no fault and no activation recycle. With the ceiling the parked preflight faults cleanly - callers receive a `LatticeSaturatedException` with `SaturationSource` = `WalShardRefusal` (no provider call was made, so nothing was written; `LatticeShuttingDownException` during a host shutdown), carrying the deadline's `TimeoutException` ([#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)) - routed through the normal failure handler, the slot drains, and the `orleans.lattice.wal.flush.preflight.timeouts` counter (tagged `tree` and `shard`) attributes the trip to the affected partition.

The default of 5 seconds is orders of magnitude above the legitimate microsecond envelope, yet small enough that a genuinely stalled scheduler is caught before the writer-side dispatch deadline (`WalAppendDispatchTimeout`) trips. Set to `InfiniteTimeSpan` to disable the ceiling and restore the historical unbounded-await behaviour; the options validator rejects any other non-positive value.

This option can be changed freely at any time. The new value takes effect on the next flush.

### `WalDrainBudget`

Hard ceiling on how long a WAL partition grain's `OnDeactivateAsync` drain may run before the remaining in-flight slots are force-faulted and the chain is released so the activation can finish tearing down (default: 75 seconds = `5 * WalFlushTimeout`). Bounds the host-level SIGTERM drain so the silo's shutdown accounting (the benchmark host's `FINAL` line, an `IHostApplicationLifetime.ApplicationStopping` cancellation source) always settles within bounded time of the SIGTERM, regardless of whether the underlying storage provider is healthy.

Defends against the saturating-storage-account wedge: when the provider call's await is parked behind an SDK retry loop in pre-attempt back-off, the existing per-flush `WalFlushTimeout` may not fire promptly (the SDK observes cancellation only between attempts, not during back-off), so a chain with N in-flight slots can hold the deactivation indefinitely. With this budget the drain:

1. Signals every in-flight flush's cancellation token at entry (the per-activation drain `CancellationTokenSource` is linked into each per-flush deadline at flush construction, so a single `Cancel()` cancels every in-flight provider call in one shot);
2. Awaits the chain to settle naturally for up to `WalDrainBudget`;
3. Force-faults any slot that has not unlinked when the budget expires, faulting every parked ack `TaskCompletionSource` so callers parked on a single-entry or batched append to that partition are released rather than parking through the rest of host shutdown. Callers receive a `LatticeSaturatedException` carrying the drain's `TimeoutException` ([#6865](https://github.com/NSTA1/Orleans.Lattice/issues/6865)): `WalStorageFault` for a slot whose provider call may still land, and `WalShardRefusal` for an append never handed to the provider - or `LatticeShuttingDownException` for that append when the deactivation is a host shutdown. A flush whose provider call observes the drain cancellation at step 1 surfaces as `WalStorageFault` too, because its outcome is unknown.

The `orleans.lattice.wal.shard.drain.budget.expirations` counter and `orleans.lattice.wal.shard.drain.budget.force_faulted_slots` histogram (both tagged `tree` and `shard`) attribute every budget-driven force-fault per partition. A zero counter on a healthy drain; any non-zero rate identifies a shard whose provider call could not be cancelled inside the budget.

The default of 75 seconds is `5 * WalFlushTimeout` - sized so a healthy chain with cap = 16 in-flight flushes has time to drain naturally (each flush is itself bounded by `WalFlushTimeout`) while a wedged chain still surfaces within a bounded window of the SIGTERM. Set to `InfiniteTimeSpan` to disable the ceiling and restore the historical unbounded-drain behaviour; the options validator rejects any other non-positive value.

This option can be changed freely at any time. The new value takes effect on the next deactivation.

### `WalSaturationSampleInterval`

Cadence at which the silo-scoped sampler that backs `IWalSaturationSignal` and `IWalSaturationObserver` recomputes the per-tree saturation state from the writer-side admission gate and the recent dispatch-timeout-trip rate (default: 200 ms). A shorter interval lowers the worst-case transition latency observers see (the bound is one sample interval beyond the underlying signal crossing the threshold) at the cost of slightly more timer-driven sampler work. The 200 ms default keeps subscribers well within the one-second transition-latency promise on the public surface while keeping the sampler at a negligible CPU footprint on an idle silo. Set to `InfiniteTimeSpan` to disable the sampler entirely - every tree's signal stays `Healthy` forever, the observable `orleans.lattice.wal.saturation.state` gauge publishes no series (a tree appears in it only once the sampler has observed it), and `IWalSaturationObserver` callbacks never fire. The options validator rejects any other non-positive value. See [WAL Saturation Signal](wal-saturation-signal.md).

This is a **global** knob read from the default (unnamed) options, and it is read once, when the sampler starts: a new value takes effect on the next silo start, and per-tree overrides do not apply. The sampler reads every other classifier option it consults - the `WalSaturation*` thresholds, windows and switches below, and `WalDrainLagConsumerFreshness` / `WalDrainLagHolderLogInterval` - from the same default instance on each tick, so a per-tree override of any of them is ignored by the classifier. (A per-tree `WalSaturationFlushLatencyThreshold` still sets the threshold at which that tree's WAL shards count slow flushes, but the classifier acts on those trips only when the default instance sets a threshold too.)

### `WalSaturationThrottledRatio`

Per-partition admission-depth ratio (in `[0.0, 1.0]`) at or above which the saturation signal raises a tree to `WalSaturationState.Throttled` (default: 0.75). Computed as `in_flight / WalMaxPendingBatches` on each partition; the tree's state is the worst case across its partitions. Below the ratio the tree stays `Healthy`; at or above the ratio - including at the cap itself - it advances to `Throttled`. `Saturated` is reserved for the acute inputs (the dispatch-timeout rate crossing `WalSaturationDispatchTimeoutThreshold`, provider failures, sustained flush latency); a partition at the cap with a non-empty wait queue advances to `Saturated` only when [`WalSaturationAcuteOnly`](#walsaturationacuteonly) is `false`. The 0.75 default leaves a 25%-of-cap headroom for callers to slow down before the cap pins. Must be in the inclusive range `[0.0, 1.0]`; `NaN` is rejected.

This option can be changed freely at any time. The new value takes effect on the next sampler tick.

### `WalSaturationDispatchTimeoutThreshold`

Minimum number of `orleans.lattice.wal.append_dispatch.timeouts` trips observed within a single `WalSaturationSampleInterval` window that raises a tree to `WalSaturationState.Saturated` regardless of admission-semaphore depth (default: 1). Captures the dispatch-deadline failure-tail of the saturation regime (parked dispatches abandoned because a downstream shard wedged) in addition to the admission-depth fast signal. Raise it on dashboards where occasional single trips are expected without operator concern; the value is per-window, so `WalSaturationDispatchTimeoutThreshold = 3` with a 200 ms sample interval permits up to 2 trips per window - 10 trips/second - steady-state before flagging Saturated. Must be greater than or equal to 1.

This option can be changed freely at any time. The new value takes effect on the next sampler tick.

### `WalSaturationProviderFailureRateThreshold`

Minimum number of provider-side commit failures (any exception surfaced from a downstream WAL shard append dispatch other than the writer-side `TimeoutException` already captured by `WalSaturationDispatchTimeoutThreshold`, and other than the cancellations and shutdown refusals excluded below) observed within a single `WalSaturationSampleInterval` window that raises a tree to `WalSaturationState.Saturated` regardless of admission-semaphore depth and dispatch-timeout trips (default: 1). Captures the third saturation regime the writer side cannot otherwise surface: a downstream storage provider whose commit calls return quickly (so neither the admission depth nor the dispatch deadline crosses the threshold) but terminally fail at a high rate, e.g. an Azure Tables single-account 409-Conflict burst where the SDK retry races a server-side-already-committed transaction.

Without this input the caller saw the failure tail (a `SetAsync` / `SetManyAsync` faulted) but the per-tree saturation signal stayed `Healthy` and any back-pressure consumer (the bench TCP reader, an upstream load balancer) had no leading-edge surface to slow down before the leak became visible at the operator level. Cancellations and shutdown refusals are excluded from the counter: every `OperationCanceledException`, whichever token it carries, and every `LatticeShuttingDownException` from this writer's or a downstream peer's drain gate, so neither a caller-side abandonment nor a drain release inflates the saturation signal.

Set to `0` to disable the trigger entirely (matches the `Timeout.InfiniteTimeSpan` sentinel on the sample-interval option). The validator rejects any other negative value. This option can be changed freely at any time; the new value takes effect on the next sampler tick.

### `WalSaturationFlushLatencyThreshold`

Per-provider-flush wall-clock latency at or above which a WAL partition, after each provider flush, increments a per-(tree, shard) flush-latency trip counter that feeds the saturation classifier (default: `null`, disabled). When the threshold is set and the classifier observes a non-zero delta on the trip counter in each of the last `WalSaturationFlushLatencySampleWindows` sample windows in a row, the tree is upgraded to `WalSaturationState.Saturated` regardless of admission-semaphore depth, dispatch-timeout trips, or provider-failure trips. The sampler decides whether the input is on from the default (unnamed) options, like every other classifier setting (see [`WalSaturationSampleInterval`](#walsaturationsampleinterval)); a per-tree value sets only the latency at which that tree's WAL partitions count a trip, and the classifier acts on those trips only while the default instance sets a threshold too.

Captures the **small-batch blind spot** the existing three Saturated inputs cannot see: a workload that issues many small `SetAsync` calls against a saturating storage account never fills the per-partition admission semaphore (every batch is one entry, in-flight is rarely above 1-2), never trips `WalAppendDispatchTimeout` (the dispatch returns quickly with a slow but successful provider flush), and never tallies a `WalSaturationProviderFailureRateThreshold` trip (the flush succeeds, just slowly). The flush-latency input observes the same regime via the per-flush wall-clock cost. Sizing guidance: pick a threshold a few times your steady-state p99 provider flush latency (e.g. 500 ms when steady-state p99 is ~80 ms) so the trip counter stays at zero during healthy traffic and only ticks under genuine saturation.

The input is purely additive. Leaving the threshold at its default `null` is a zero-cost no-op: the WAL partition skips the trip-counter increment entirely and the classifier behaves exactly as it shipped before the input was introduced. Must be positive when set; the validator rejects `TimeSpan.Zero` and any negative value.

This option can be changed freely at any time. The new value takes effect on the next provider flush.

### `WalSaturationFlushLatencySampleWindows`

Number of consecutive `WalSaturationSampleInterval` sample windows that must each observe a non-zero `WalSaturationFlushLatencyThreshold` trip-counter delta before the classifier upgrades the tree to `WalSaturationState.Saturated` (default: 3). Acts as the noise floor for the flush-latency input - a single slow provider flush in an otherwise healthy window is normal jitter; three consecutive windows each containing at least one slow flush is the leading edge of a saturation regime. At the default 200 ms `WalSaturationSampleInterval` the minimum sustained-slow-flush duration that triggers `Saturated` is ~`3 * 200 ms = 600 ms`.

Set lower (minimum 1) to make the input more sensitive at the cost of more transient classifier flaps; set higher to lengthen the sustained-slow regime the classifier requires before flagging. Has no effect when `WalSaturationFlushLatencyThreshold` is left at its default `null`. The validator rejects values less than 1.

This option can be changed freely at any time. The new value takes effect on the next sampler tick.

### `WalSaturationMaterialiserLagThreshold`

Materialiser drain-lag duration above which the saturation sampler holds a tree at `WalSaturationState.Throttled` after `WalSaturationMaterialiserLagSampleWindows` consecutive over-threshold samples (default 30 seconds; `null` disables it). Drain age is the age of the oldest unread WAL offset, measured from its local append time against each fresh consumer's inclusive per-partition checkpoint, not from mutation HLCs. A caught-up checkpoint reads zero even when the leaf's applied HLC is hours old, and a negative checkpoint is "no claim", counted as unclaimed rather than as lag (see [the saturation signal](wal-saturation-signal.md)). Single and batch appends retain at most 8,192 offset timestamps per tree/partition. After restart, remote appends or eviction leave gaps: the sampler warns and uses only the age of an observed unread append as a lower bound; a wholly unknown age emits no sample, never a fabricated zero or an HLC fallback. Custom consumers must report offsets with `IWalCursorRegistry.ReportCheckpointAsync`. Custom registries must store those offsets and implement `GetRegisteredTreeNamesAsync` to discover cursor-only trees after restart; null explicitly means unavailable discovery and produces a warning, not an empty-population success. A registry may implement `ClearCheckpointAsync`, a no-op by default, to drop a claim a resident leaf withdraws after the live advance moves its checkpoint (issue #5981). The `TimeSpan` threshold and millisecond metric remain unchanged. The input never escalates to `Saturated` or changes WAL GC's HLC, causal-vector or blocked-floor predicates.

Captures the **drain-path blind spot** the flush-latency and admission inputs cannot see: a write burst can be accepted and flushed quickly (healthy flush latency, shallow admission depth) yet outrun the rate at which leaf materialisers project committed WAL entries into the tree, so the durable backlog and its pin floor grow while every other saturation input reads healthy. Sizing guidance: pick a threshold a few times your steady-state materialiser drain lag so the observation stays quiet during healthy traffic and only fires when projection genuinely falls behind ingest.

The input is on by default, at the 30-second threshold above. Setting the threshold to `null` disables it at zero cost: the sampler skips the lag computation and the classifier behaves exactly as it did before the input existed. Must be positive when set; the validator rejects `TimeSpan.Zero` and any negative value.

This option can be changed freely at any time. The new value takes effect on the next sampler tick.

### `WalDrainLagConsumerFreshness`

Freshness window a WAL cursor report must fall inside to contribute to materialiser drain age (default 5 minutes; `TimeSpan.Zero` disables report-age exclusion). Cold consumers remain registered for WAL GC. Offset-aware consumers, including leaves, are judged on report age alone: a checkpoint scans the entire partition, including other leaves' entries. Legacy `GetMinCursorForDrainLagAsync` HLC queries retain the position-age exclusion for range-scoped leaves; the sampler does not use those HLCs as drain age. Holder warnings rank up to three consumers by oldest unread append age, with repeat observations controlled by [`WalDrainLagHolderLogInterval`](#waldrainlagholderloginterval). The validator rejects negative values.

### `WalDrainLagHolderLogInterval`

Minimum interval between repeat holder-log observations while a tree remains strictly above `WalSaturationMaterialiserLagThreshold` (default 10 minutes; `null` means edge-only). The first crossing logs immediately, before the classifier necessarily reaches `Throttled`. Up to three Warning lines rank consumers by descending unread-append age, sharing `ObservationId` and `ObservedAtUtc`. Recovery or input disablement clears the interval. This option is global (unnamed options), not per-tree.

This global option is read from the default (unnamed) options on every sampler tick; per-tree overrides are ignored. Rate limiting uses monotonic elapsed time, independently per tree and per silo. Must be positive when set. See [drain-lag holder observations](metrics.md#drain-lag-holder-observations) for the structured fields, identity disclosure and interpretation. The holder selection reuses the existing over-threshold snapshot and does not change the materialiser drain loop or add metric tags.

### `WalSaturationMaterialiserLagSampleWindows`

Number of consecutive saturation-sampler windows that must each observe a materialiser drain-lag level strictly above `WalSaturationMaterialiserLagThreshold` before the classifier holds the tree at `WalSaturationState.Throttled` (default: 3). Acts as the noise floor for the drain-lag input, mirroring `WalSaturationFlushLatencySampleWindows`, so a single sampler tick cannot flip the regime.

Set lower (minimum 1) to make the input more sensitive at the cost of more transient classifier flaps; set higher to lengthen the sustained-lag regime the classifier requires before flagging. Has no effect when `WalSaturationMaterialiserLagThreshold` is set to `null`. The validator rejects values less than 1.

This option can be changed freely at any time. The new value takes effect on the next sampler tick.

### `WalSaturationMaterialiserPinLatencyThreshold`

Duration at or above which a **durable** leaf-materialiser pin write counts as a saturation pressure trip (default: `null`, which disables the input entirely). The reporting leaf measures each pin write at its own call site and counts a trip when the call reaches this threshold or faults. When trips occur in `WalSaturationMaterialiserPinLatencySampleWindows` consecutive sampler windows the tree is held at `WalSaturationState.Throttled`.

Closes the **durable-floor blind spot** (issue #2015). Every other saturation input, the drain-lag input included, is derived from in-memory state: drain lag measures the WAL head against the in-memory cursor registry, which keeps advancing perfectly well while the durable pin store is stalled. But the floor the WAL garbage collector actually trims against is the durable one, so a stalled pin store leaves the WAL growing without bound while every existing input reads `Healthy` - which is exactly what happened in issue #2012. This input measures the durable write itself, so that condition becomes observable and actionable.

Like the drain-lag input, it holds the tree at `Throttled` and **never** escalates to `Saturated`. That is deliberate: a stalled pin store is a retention-floor maintenance problem, not an inability to accept writes. Escalating would engage the writer admission gate's `LatticeSaturatedException` fast-fail and convert slow WAL trimming into user-visible write failures, making the very incident it detects worse. Slowing producers is the correct response - it gives the pin store room to drain.

Measured at the call site, so the reading includes time a report spent queued ahead of the shard's non-reentrant activation, which is what the reporting leaf actually experiences and what a saturation signal should reflect. Sizing guidance: set the threshold well above the duration of a healthy durable pin write, so healthy traffic stays quiet. `orleans.lattice.materialiser.pin.durable_write_latency` records only the writes that met the threshold or faulted (and nothing while the input is disabled), so it shows the trips rather than a steady-state baseline to size from.

The input is purely additive. Leaving it at its default `null` is a zero-cost no-op: nothing is recorded, the sampler's map stays empty, and the classifier behaves exactly as before. Must be positive when set; the validator rejects `TimeSpan.Zero` and any negative value.

This option can be changed freely at any time. The new value takes effect on the next pin report. It is read from the default (unnamed) options - by the reporting leaf as well as by the sampler - so a per-tree override has no effect.

### `WalSaturationMaterialiserPinLatencySampleWindows`

Number of consecutive saturation-sampler windows that must each observe at least one durable pin-write latency trip before the classifier holds the tree at `WalSaturationState.Throttled` (default: 3). Acts as the noise floor for the pin-latency input, mirroring `WalSaturationFlushLatencySampleWindows`, so a single slow write cannot flip the regime.

Set lower (minimum 1) to make the input more sensitive at the cost of more transient classifier flaps; set higher to lengthen the sustained-slow regime the classifier requires before flagging. Has no effect when `WalSaturationMaterialiserPinLatencyThreshold` is left at its default `null`. The validator rejects values less than 1.

This option can be changed freely at any time. The new value takes effect on the next sampler tick.

### `WalSaturationRecoveryWindow`

Window after the most-recently observed `WalSaturationState.Saturated` transition during which the classifier holds a tree at or above `Throttled` even if the current sampler tick's per-partition depth observation would otherwise classify it as `Healthy` (default: 1 second). Defends against bursty per-partition WAL drain where one partition fills to cap, drains entirely in the next tick, and the next partition fills - the per-tick `max(depth_ratio)` across partitions oscillates between `~1.0` and `~0.0` within a single sampler period and the classifier would otherwise flap `Healthy <-> Saturated` at the sampler cadence with `Throttled` never observed as a stable state. Under the default [`WalSaturationAcuteOnly`](#walsaturationacuteonly) classification an at-cap partition already reads `Throttled`, so that depth-driven flap arises only with `WalSaturationAcuteOnly = false`; the window still holds a tree at `Throttled` after the acute causes that raise `Saturated`. With the window in effect, callers see `Throttled` persist as the natural lead-up and fall-back regime around saturation episodes; the canonical TCP / queue ingest reader pattern can take the advisory `Throttled` action (yield-per-line, lower-priority dispatch) for measurable durations rather than seeing only the binary pause-or-go pattern.

The window does NOT affect the `Healthy -> Saturated` transition latency - `Saturated` still fires immediately on the current tick's saturating condition, so the public saturation-signal surface's bound (transition latency under one `WalSaturationSampleInterval`) is preserved. It does NOT affect the recovery path either: once the window elapses AND the current tick observes no saturation pressure, the tree drops to `Healthy` and any pending `IWalSaturationSignal.WaitForHealthyAsync` completes; the window only delays the recovery by the configured value.

Set to `TimeSpan.Zero` to disable the upgrade entirely and restore the per-tick classifier behaviour the sampler shipped with. Set to `Timeout.InfiniteTimeSpan` to hold `Throttled` forever after the first `Saturated` observation - useful for tests that want a sticky `Throttled` floor without arming a wall-clock dependency, or for defensive deployments that prefer the saturation regime to be sticky. The validator rejects any other negative value.

This option can be changed freely at any time. The new value takes effect on the next sampler tick (or the next tick that would otherwise upgrade a tree, if the tree was Saturated more than `WalSaturationRecoveryWindow` ago).

### `WalSaturationRecoveryReleaseBatch`

Maximum number of parked WAL-admission waiters a recovered partition admits per sampler tick (default: 16). Bounds the burst a recovery hands back to the admission pipeline, so a partition that has just dropped to `Healthy` is not immediately re-saturated by the entire population that was waiting on it.

The defect this closes is a thundering herd. `IWalSaturationSignal.WaitForHealthyAsync` parks one waiter per blocked WAL dispatch, and a recovery used to complete every one of them in a single pass. Once the parked population exceeds the partition's admission capacity (`WalMaxPendingBatches`, default 16), the released herd re-fills the pipeline to its cap before any meaningful drain has occurred, the classifier flips straight back to `Saturated` (in this depth-driven form, when [`WalSaturationAcuteOnly`](#walsaturationacuteonly) is `false`, under which an at-cap partition reads `Saturated`), and the cycle repeats with no net progress. Each failed cycle costs its callers a full `WalAdmissionSaturationWaitBudget` while holding a concurrency slot, so at scale the gate stops behaving as a back-pressure valve and becomes an absorbing state: recovery is observed, but no caller ever benefits from it.

Pacing the release turns that into a metered drain. The oldest-parked waiters are released first, so a paced drain cannot starve the callers closest to exhausting their wait budget, and the residue stays parked under the same key. Release is **level-triggered**: every tick that observes the partition `Healthy` releases a further batch, not only the tick that observes the `Saturated -> Healthy` transition. That is what guarantees the residue drains - the later ticks see no transition, so an edge-triggered release would strand every waiter beyond the first batch until the next saturation episode.

The default (16) equals `WalMaxPendingBatches`, so one tick admits exactly enough work to refill the partition's pipeline once. At the default `WalSaturationSampleInterval` of 200 ms that is roughly 80 admissions per second per partition, which comfortably exceeds the offered per-partition append rate of a saturating multi-silo workload, so pacing bounds the recovery burst without becoming the new bottleneck. Raise it if recovery is observed to be the limiting factor on a workload whose partitions drain far faster than the sampler cadence; lower it to meter recovery harder on a provider with a long tail.

Set to `0` to disable pacing entirely and restore the previous release-every-parked-waiter behaviour. The validator rejects negative values.

This option can be changed freely at any time. The new value takes effect on the next sampler tick.

### `WalSaturationAcuteOnly`

When `true`, only *acute* causes - dispatch-timeout trips, provider failures, and sustained flush latency - classify a WAL partition as `Saturated` (default: `true`). A partition whose admission semaphore is merely at its cap then reads `Throttled`, and a caller parked at the writer's admission gate resumes as soon as its partition leaves `Saturated` instead of waiting for `Healthy`.

At-cap is the steady state of a well-pipelined partition, not a fault: the admission semaphore already bounds in-flight work at the cap, and that bound is the back-pressure. Classifying it `Saturated` closes the admission gate on healthy traffic, and the gate then holds each parked append until `Healthy` - a condition the [`WalSaturationRecoveryWindow`](#walsaturationrecoverywindow) hysteresis and the paced [`WalSaturationRecoveryReleaseBatch`](#walsaturationrecoveryreleasebatch) release both defer. A caller arriving during that same `Throttled` window passes the gate without parking - it pays only the [`WalThrottledAdmissionPace`](#walthrottledadmissionpace) delay - so the parked caller was held on a stricter condition than the one that admits a newcomer. On the eight-silo `set-many` rig this gate wait was the dominant per-append cost (see issue #3348).

The historical at-cap classification is that defect, so the corrected verdict is the default. It changes when `IWalSaturationSignal` reports `Saturated` to every consumer (replication flow control, the atomic-write quiesce, cursors, view back-pressure, scaling pressure and the `UnhealthyOnWalSaturated` health check, dashboards): an at-cap partition now reads `Throttled`. It only ever reports `Saturated` less often, so callers observe `LatticeSaturatedException` less often and never in a new place. Set it to `false` to restore the historical classification exactly. The sampler reads this value silo-wide, like the other `WalSaturation*` classifier options, so set it globally rather than per tree; the WAL writer's admission gate reads the tree's own value only to decide whether a parked append resumes when its partition leaves `Saturated` or waits for `Healthy`.

This option can be changed freely at any time. The new value takes effect on the next sampler tick and the next gated append.

### `WalAdmissionSaturationWaitBudget`

Wall-clock budget the WAL writer's pre-admission saturation gate spends parked, before an append enters its WAL partition's admission semaphore, while that partition's saturation verdict stays `Saturated`; when it expires the dispatch is refused with [`LatticeSaturatedException`](api.md#saturation-back-pressure---latticesaturatedexception) (default: 5 seconds). Closes the consumer-coverage gap where the admission semaphore was previously signal-blind: under the storage-account 409-Conflict regime the classifier raised `Saturated` many times before the first observable failure, but every new dispatch still admitted into the semaphore and parked at the cap, taking the full `WalAppendDispatchTimeout` (default 30 seconds) to surface as `TimeoutException` instead of the configured shorter budget.

Mechanically: before each append acquires its partition's admission slot, the writer reads the saturation verdict for **that WAL partition** rather than the tree-wide roll-up (issue #3348), so one partition at its cap cannot refuse appends routed to its idle siblings; genuinely tree-wide causes still reach every partition's verdict. (A replacement `IWalSaturationSignal` that cannot answer per partition falls back to the tree-wide verdict and to waiting for `Healthy`.) On `Healthy` / `Throttled` the gate check is a single concurrent-dictionary lookup and the gate never parks: a `Healthy` caller proceeds directly into the semaphore (no allocation, no extra await), while a `Throttled` caller first pays the separate local pace, [`WalThrottledAdmissionPace`](#walthrottledadmissionpace) (25 ms by default). On `Saturated` the writer parks for at most this budget, or for whatever remains of the enclosing call's [`WalAdmissionSaturationCallBudget`](#waladmissionsaturationcallbudget) if that is smaller. With [`WalSaturationAcuteOnly`](#walsaturationacuteonly) at its default `true` the parked caller resumes as soon as its partition leaves `Saturated`; with it `false` the caller waits for `Healthy`. If the budget expires with the partition still `Saturated`, the writer throws `LatticeSaturatedException` carrying the id of the tree whose write-ahead log refused the append (on an aliased tree, the physical copy's id rather than the id the caller addressed), so the caller can detect the saturation regime via a single `is` check instead of waiting out the full `WalAppendDispatchTimeout`. A borderline-recovery race (the wait expires AND the partition recovered between the wait expiring and the re-check firing) is suppressed: the writer re-reads the verdict once after budget expiry and proceeds without refusal when the partition is no longer `Saturated`.

The budget should be shorter than `WalAppendDispatchTimeout` (so the saturation refusal wins over the dispatch timeout) and longer than one `WalSaturationSampleInterval` (so a transient classifier flap does not surface as a refusal). The default (5 seconds) leaves `WalAppendDispatchTimeout`'s 30-second default as a strict outer bound and gives the storage account a realistic recovery window for the canonical 409-Conflict burst (typical recovery 1-3 seconds once offered load drops). Refusals are counted on the `orleans.lattice.wal.writer.append.admission_saturation_refusals` counter (tagged `tree`, `partition`), distinct from the dispatch-timeout counter (`admission_timeouts`) and the drain-release counter (`drain.releases`).

Set to `TimeSpan.Zero` to disable the admission-gate saturation check entirely (the historical pre-admission-gate behaviour). Set to `Timeout.InfiniteTimeSpan` to wait without limit for the partition to recover. The validator rejects any other negative value.

This option can be changed freely at any time. The new value takes effect on the next admission acquire (which is per-dispatch on the WAL writer hot path).

### `SetManyFanOutBudget`

Wall-clock budget `ILattice.SetManyAsync` spends awaiting its shard fan-out before refusing the call with [`LatticeSaturatedException`](api.md#saturation-back-pressure---latticesaturatedexception) carrying `LatticeSaturationSource.SetManyFanOut` (default: 30 seconds; `Timeout.InfiniteTimeSpan` restores the unbounded wait).

`SetManyAsync` splits a batch across the shards its keys route to and awaits every branch, so the call costs the *slowest* branch rather than the typical one. As the shard count rises the probability that at least one branch is in its slow tail rises with it, so the call tracks the branch p99 and can degrade even as branch-level latency improves. That is the collapse measured in [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348): widening a cluster from four silos to eight *improved* the branch median 7.7x to 386 ms while the branch p99 degraded 11x to 94 s, and the batch tracked the p99.

With an unbounded wait (`Timeout.InfiniteTimeSpan`, the default before Orleans.Lattice 10.0.0) the fan-out is unbounded, which means the fan-out queues load it cannot drain instead of shedding it. Bounding it turns the fan-out into a back-pressure seam: once the budget expires with branches still outstanding, the caller is refused in budget time and can back off.

**The refusal names the outstanding branches.** Its message reports how many of the batch's shard branches were still outstanding and lists their shard indexes (`N of M shard branch(es) still outstanding: shard(s) ...`, at most 16 listed, then `and K more`), so a refusal points at the slow shards rather than only at the budget; a `SetManyEnvelopeBudget` refusal raised on the fan-out wait carries the same list. Once the abandoned branches settle, the silo logs a warning naming each outstanding shard, how it settled, and how long after the refusal; to keep a refusal storm from flooding the log, at most one such report is written per silo every 10 seconds ([#5095](https://github.com/NSTA1/Orleans.Lattice/issues/5095)).

**Refusal sheds the caller; it does not roll anything back.** `SetManyAsync` is not atomic across shards, so branches that already committed stay committed, and outstanding branches keep running to completion. The durable outcome is identical to the unbounded wait - only the moment the caller is told changes. This is the same contract the fan-out already had for a *faulted* branch. Callers that need all-or-nothing semantics across shards should use the atomic-write saga instead. The saga's own batched dispatch also goes through `SetManyAsync`, so this budget bounds it too: a refusal there surfaces as `LatticeSaturatedException` with source `AtomicWriteSaga` and leaves the saga resumable on the caller's retry with the same operation id.

**It also bounds the wait before a batch is sent again.** When a shard refuses its part of a batch because the shard has moved or is not ready yet, `SetManyAsync` sends the whole batch again by itself, but only once every branch of the refused attempt has ended: a branch that landed after the repeated batch was acknowledged would undo writes and deletes acknowledged since ([#7093](https://github.com/NSTA1/Orleans.Lattice/issues/7093)). If the branches do not end within what is left of the budget, the call is refused as above. Each attempt has the full budget.

**Sizing.** Set the budget above the fan-out latency a healthy cluster actually exhibits and below the latency that characterises collapse, so it discriminates rather than fires indiscriminately. Thirty seconds is the default, taken from the multi-silo measurements in [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348) on the reference rig: healthy four- and six-silo cohorts observed a per-call p99 of 5.5 s and 11.5 s, while collapsed eight-silo cohorts observed a per-call p50 of 34.7-60.2 s. Thirty seconds sits in the gap - roughly 2.6x above the healthy ceiling and below the collapsed floor - so it is inert on a healthy cluster and engages on a collapsed one. It also matches the `WalAppendDispatchTimeout` default, so a single stuck branch surfaces as a saturation refusal rather than an opaque dispatch timeout. Re-measure for your own cluster rather than porting that figure blindly: a deployment that sends larger `SetManyAsync` batches, has slower storage, or runs a much wider shard map has a different healthy ceiling.

**The default is finite from Orleans.Lattice 10.0.0.** Before 10.0.0 the default was `Timeout.InfiniteTimeSpan` (unbounded), so a batch that legitimately takes longer than 30 seconds - a wide shard map, a very large batch, or slow storage - now throws `LatticeSaturatedException` where it previously blocked and then succeeded ([#3386](https://github.com/NSTA1/Orleans.Lattice/issues/3386)). **Migration:** raise the budget to suit your workload, or set `Timeout.InfiniteTimeSpan` to retain the previous unbounded behaviour. A refusal does not roll anything back, so a refused batch may be partly or fully committed; retry the same entries (a retry is safe) or use `SetManyAtomicAsync` when you need all-or-nothing semantics.

Unlike `WalAdmissionSaturationWaitBudget`, `TimeSpan.Zero` is **not** a disable sentinel and is rejected by the validator: a zero budget would refuse every batch immediately, which is never a useful configuration and is far more likely to be a mistake than an intention. `Timeout.InfiniteTimeSpan` (the default before Orleans.Lattice 10.0.0) awaits every branch however long it takes. The validator rejects every other non-positive value.

This option can be changed freely at any time. The new value takes effect on the next `SetManyAsync` call that fans out across more than one shard; single-shard batches never consult it, because there is no slowest branch to bound.

### `SetManyEnvelopeBudget`

Wall-clock budget for the **whole** batched write an `ILattice.SetManyAsync` call performs - its gate, route, bucket and fan-out stages together, not one of them - before refusing it with [`LatticeSaturatedException`](api.md#saturation-back-pressure---latticesaturatedexception) carrying `LatticeSaturationSource.SetManyEnvelope` (default: `Timeout.InfiniteTimeSpan`, i.e. unbounded - the bound is opt-in). The clock starts where the `orleans.lattice.set_many.duration` histogram's does, after the call's argument, admission, authorization and write-interceptor checks, and it is enforced on the fan-out wait: stages that overrun before the fan-out are charged against the budget and refused there, and the post-commit `events` stage that publishes change notifications falls outside it.

**What it bounds that `SetManyFanOutBudget` cannot.** A batched write runs four write stages in sequence: `gate` (registering the tree's tombstone-compaction reminder and arming its autonomic loops), `route`, `bucket`, then `fanout`. Each carries its own stage timer, and a per-stage budget can only ever observe one of them. [#2685](https://github.com/NSTA1/Orleans.Lattice/issues/2685) measured a call that breached by *summing*: a `gate` of 4,108.96 ms - 12,085x its 0.34 ms healthy baseline, because an uncached arming path ran on every write - plus a `fanout` of 26,709.17 ms, totalling 30,818 ms against a 30,000 ms Orleans response timeout. **Neither stage breached on its own.** A fan-out budget sized for the fan-out (30 s is the figure [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348) supports) never fires at 26.7 s, so the caller received an anonymous `TimeoutException` from Orleans naming no stage at all.

That has a consequence worth stating plainly, because it determines what a useful guard looks like: **any assertion made about a single stage against the deadline passes both before and after a regression of this kind**, since no single stage is ever the thing that breaches. Only the running total moves.

**It composes with `SetManyFanOutBudget` rather than replacing it.** The fan-out waits for the narrower of the two, so a deployment that sets both keeps its per-fan-out ceiling *and* stops the fan-out being granted a fresh full window by a call that already spent most of the caller's patience upstream. Setting only this one is the simpler configuration.

**It applies to single-shard batches, which `SetManyFanOutBudget` deliberately does not.** A single-shard tree has no branch dispersion to bound, which is why the fan-out budget skips it - but it does have an envelope, and before this option a single-shard tree could not have its batch writes bounded by anything. That is the shape the incident was measured on.

**The refusal carries a per-stage breakdown** of the stages that had finished, next to the share of the envelope that was left for the fan-out it abandoned. The breakdown is taken as the refusal is raised, before the abandoned fan-out's own time is recorded, so for the incident above under a 25-second budget it reads, for example, `gate=4109.0ms, route=0.6ms, bucket=0.0ms, fan-out=0.0ms; elapsed=25000.6ms of a 25000ms envelope budget` - a non-zero `fan-out` figure is time spent in earlier attempts that a routing change retried. Absolute magnitude says where time is spent and the ratio against a healthy baseline says what *moved*, and only the second is diagnostic for a system that was healthy hours earlier - ranking these stages by magnitude finds the fan-out, which had not changed much, while the gate is the stage that degraded by four orders of magnitude.

**Sizing.** Set it *below* the response timeout governing the call - the silo's `SiloMessagingOptions.ResponseTimeout` for a silo-to-silo write, or the client's `ClientMessagingOptions.ResponseTimeout` for an external one - with enough margin for the refusal to be built and marshalled back while the caller is still listening. Above that deadline it is dead configuration: the caller's own RPC deadline expires first and it sees the generic Orleans timeout this option exists to replace. Against the 30-second Orleans default, **25 seconds** leaves a 5-second margin, mirroring `DefaultMaxScanPageStallHeadroom`.

**Refusal sheds the caller; it does not roll anything back.** `SetManyAsync` is not atomic across shards, so branches that already committed stay committed and outstanding branches run to completion. The durable outcome is identical to the unbounded wait - only the moment the caller is told, and what it is told, changes. Callers needing all-or-nothing semantics across shards should use the atomic-write saga instead. Its batched dispatch goes through `SetManyAsync` as well, so this envelope bounds it too: a refusal there surfaces as `LatticeSaturatedException` with source `AtomicWriteSaga` and leaves the saga resumable on the caller's retry with the same operation id.

**The default is unbounded, so this option remains opt-in**, unlike `SetManyFanOutBudget`, which became finite in Orleans.Lattice 10.0.0: a finite default would change when `LatticeSaturatedException` first surfaces for a conforming caller. `TimeSpan.Zero` is rejected by the validator - it would refuse every batch write immediately - as is every other non-positive value except `Timeout.InfiniteTimeSpan`.

This option can be changed freely at any time. The new value takes effect on the next `SetManyAsync` call.

### `WalAdmissionSaturationCallBudget`

Wall-clock budget **one top-level call** may spend waiting at the WAL admission saturation gate, summed across every append that call makes and every retry layer it passes through (default: 15 seconds; `Timeout.InfiniteTimeSpan` removes the bound).

`WalAdmissionSaturationWaitBudget` bounds **one** wait. It does not bound a call, because the write path holds three nested retry layers - the tree grain's stale-routing retry, the shard-activation retry, and the shard root's leaf-batch dispatch retry - and each re-dispatch opens a fresh per-append budget. A call can therefore accumulate a multiple of the configured budget while every individual wait is correctly bounded, which is why a per-append assertion never caught it. The Layer 3 cohort logs for [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348) record the consequence directly: `flush of 4096 failed after 5 retry attempts against LatticeSaturatedException; 10488ms of that was saturation back-off`, against a 5-second per-append budget. This option is the issue's own remedy 3 ("cap the total gate wait per top-level call"), and it subsumes remedy 4 ("reconsider whether all three retry layers may wait at the gate") by making the answer *yes, but out of one shared allowance*.

**How the call is identified.** Every public write entry point establishes its ambient transaction context, which also stamps a call-start instant into `RequestContext` if one is not already present. Nested entry points inherit the outermost stamp rather than re-stamping, so the budget measures the whole call and not each layer of it. The instant is stored as `DateTimeOffset.UtcNow.UtcTicks` rather than a `Stopwatch` timestamp because `RequestContext` values cross silos, where monotonic tick origins are not comparable; NTP skew is small against a multi-second budget, and this bounds back-pressure rather than enforcing a correctness invariant, so the wall-clock reading is sufficient.

**What happens when it is spent.** The gate takes the *smaller* of the remaining call allowance and `WalAdmissionSaturationWaitBudget`, so a call never waits past its allowance and a single append never waits past the per-append bound. Once the allowance is exhausted the gate refuses immediately without opening another wait, throwing [`LatticeSaturatedException`](api.md#saturation-back-pressure---latticesaturatedexception) with `LatticeSaturationSource.WalAdmission` and a message naming `WalAdmissionSaturationCallBudget`, so an operator can tell a per-call refusal from a per-append one.

**Writes with no ambient call.** Convergence-only and background writes never pass through a public entry point, so they carry no call-start stamp. They keep the per-append bound unchanged rather than being refused instantly against an epoch they never set.

**Sizing.** Set it to a small multiple of `WalAdmissionSaturationWaitBudget` - 15 seconds (3x the 5-second per-append default) is the default from Orleans.Lattice 10.0.0. Below 1x it would pre-empt the per-append budget and make that option unreachable; far above 3x it stops discriminating, because the multiplication observed in [#3348](https://github.com/NSTA1/Orleans.Lattice/issues/3348) was roughly 2x the per-append budget in the worst logged case. Keep it below `SetManyFanOutBudget`, so a batch whose branches are stuck at the gate surfaces as a WAL-admission refusal naming the real seam rather than as a fan-out expiry naming the symptom.

`TimeSpan.Zero` is accepted and means "never wait at the gate within a call" - a coherent fail-fast posture, unlike `SetManyFanOutBudget` where zero would refuse every batch outright. `Timeout.InfiniteTimeSpan` (the default before Orleans.Lattice 10.0.0) leaves only the per-append bound in force. The validator rejects every other negative value.

**The default is finite from Orleans.Lattice 10.0.0.** Before 10.0.0 it was `Timeout.InfiniteTimeSpan`, so a call that previously kept waiting through repeated saturation back-off across its retry layers now throws `LatticeSaturatedException` (source `WalAdmission`) once 15 seconds are spent ([#3390](https://github.com/NSTA1/Orleans.Lattice/issues/3390)). **Migration:** tune the value, or set `Timeout.InfiniteTimeSpan` to retain the previous behaviour, where only the per-append `WalAdmissionSaturationWaitBudget` applies.

This option can be changed freely at any time. The new value takes effect at the next admission gate check.

### `ReplicationClockFloorLag`

How far a replicated tree's per-partition WAL [clock floor](wal.md#clock-floor-replicated-trees) trails the partition's wall clock (default 60 seconds; must be between one second and one day) ([#4586](https://github.com/NSTA1/Orleans.Lattice/issues/4586)).

A partition refuses a freshly authored local write stamped below its floor. Single-key writes re-stamp transparently, so the lag decides two things:

- **How long an idempotency key stays usable on a replicated tree.** A `LatticeIdempotencyKey` older than the floor fails with `LatticeIdempotencyKeyExpiredException`, because its stamp is fixed by contract. A key is usable for at least this long after it is minted.
- **How much clock skew between silos the floor tolerates** before refusals start.

A smaller lag lets a replication receiver release a dependent whose exact dependency it no longer remembers sooner. A tree that is not replicated never advances its floor, so the option has no effect on it.

### `WalThrottledAdmissionPace`

Per-append pacing delay the WAL writer applies on the local admission path while the saturation verdict for the append's WAL partition is `WalSaturationState.Throttled` (default: 25 milliseconds; set to `TimeSpan.Zero` to disable local pacing). This is what gives the drain-lag (and any other `Throttled`-mapped) back-pressure teeth on the **single-silo local-write path**, where there is no remote replication sender to drip-feed and the Saturated-only `WalAdmissionSaturationWaitBudget` gate never engages. Before each dispatch admits into the per-partition admission semaphore the writer reads that partition's verdict once; on `Throttled` it awaits a single bounded `Task.Delay` of this duration, pacing the local producer so the materialiser drain can catch up. A partition's verdict carries the tree-wide `Throttled` causes (drain lag, pin latency, and the recovery-window hold) but only its own admission depth, so one busy partition does not pace appends routed to its idle siblings.

It is a pure back-off: it never throws, and it never escalates to `LatticeSaturatedException` - a `Throttled` tree slows callers, it does not fault them. The pacing is a no-op when no saturation signal is registered (single-node / unit-test writers), when the signal reports `Healthy` (a single concurrent-dictionary lookup, no await), and on `Saturated` (the separate admission gate already governs the dispatch, so the pace is skipped to avoid double-charging the caller). Caller-supplied cancellation surfaces as `OperationCanceledException`; a writer drain request short-circuits the pace silently so shutdown is never slowed.

Sizing guidance: the delay is added to every append admitted while its partition is `Throttled`, and concurrent appends wait out their delays in parallel, so it is a per-append latency charge rather than a partition-wide rate cap: one sequential producer is held to roughly `1 / WalThrottledAdmissionPace` appends per second (about 40 per second at the default 25 ms), while concurrent producers are each slowed by the same delay without sharing a budget. Raise it to slow producers harder when the materialiser drain is the bottleneck; lower it (or set `TimeSpan.Zero`) when you would rather rely solely on the replication-side flow control. The validator rejects negative values.

This option can be changed freely at any time. The new value takes effect on the next admission acquire (per-dispatch on the WAL writer hot path).

### `WalMaxPendingBatches`

Maximum number of in-flight storage-provider flushes the partition grain admits concurrently (default: 16, the measured Azure Tables Standard sweet spot at 4,000 keys/s offered load on Standard_D4as_v5). Raising this value increases pipeline depth against the storage provider - the next caller can enqueue a new flush as soon as the in-flight count drops below the cap, rather than waiting for the head of the in-flight chain to settle. The previous default was 8; raising it to 16 produced a +57% increase in steady-state silo throughput at the 4k:5 rung with no reliability regression.

Set to `1` to restore the historical single-in-flight shape (strict ordering against the provider; no pipeline depth). The options validator rejects a value below 1. Most workloads on durable backing stores benefit from the default; the strict-ordering shape is useful only when targeting a provider whose ordering guarantees are weaker than per-request linearisability.

The flush-cap-reached cutover backs off the calling task by awaiting the in-flight head, so the cap also acts as the natural back-pressure ceiling against caller fan-in. Raising the cap above what the storage provider can usefully serve in parallel degrades latency without improving throughput - more concurrent flushes compete for the same provider budget and grow each flush's slow-tail wait. At the canonical `WalPartitions = 8` the combined fan-out is `8 * 16 = 128` concurrent flushes against the provider, which is at the edge of a single Azure Tables Standard storage account's sustained throughput budget; see [WAL Tuning](wal-tuning.md) for the envelope above which the storage account becomes the binding constraint and the recovery path (`WalPartitions` fan-out across accounts, not a higher per-partition cap).

This option can be changed freely at any time. The new value takes effect on the next batch boundary.

### `WalAppendCoalescingInFlightThreshold`

In-flight flush depth at or above which the partition grain stops kicking a flush for the final entry of an arriving append batch, letting that batch instead accumulate into the next flush window (default: 1; `0` disables coalescing and restores the historical unconditional kick).

The problem it solves is that a batched write arrives at any one partition already *divided twice*. `ILattice.SetManyAsync` fans a batch out over the tree's shards, and each shard's slice then fans out over the tree's WAL partitions, which every shard shares, so a 4,096-key batch over 64 shards and 16 partitions reaches each partition as `4096 / 64 / 16 = 4` entries per arrival. Before this option existed, the flush-kick predicate treated the final entry of *every* arriving batch as a reason to flush immediately, so each of those four-entry slices paid a full storage round trip. Append cost therefore never amortised with load: offering more work bought more concurrent *small* appends rather than fuller ones, and measured per-append entry counts *fell* as offered load rose (see [#3396](https://github.com/NSTA1/Orleans.Lattice/issues/3396)).

Suppressing that kick cannot strand a batch, which is why no timer is involved. Suppression requires the in-flight count to be at or above the threshold, and the threshold is at least `1` whenever coalescing is enabled, so a flush is necessarily outstanding at the moment of suppression; the flush-completion path already re-kicks whenever pending segments remain and the in-flight count is below `WalMaxPendingBatches`. The accumulating batch therefore has a guaranteed later drain. A threshold of `0` would be the one unsafe value - suppressing with nothing in flight - and is not expressible, because `0` means disabled.

The default, `1`, is group commit: every arrival behind an outstanding flush accumulates into the next one. It leaves the `WalMaxPendingBatches` pipeline depth intact for full batches, because a batch that reaches `WalMaxBatchEntries` or `WalMaxBatchBytes` opens its own flush whatever the threshold; only partially filled batches wait. A threshold at or above `WalMaxPendingBatches` could never fire, since admission already requires `in_flight < WalMaxPendingBatches`.

The default was `4` until [#6896](https://github.com/NSTA1/Orleans.Lattice/issues/6896) measured it on the [local multi-silo rig](../../benchmark/multi-silo-local/README.md) at two silos. Against `4`, a threshold of `1` raised 64-key atomic saga throughput by about 30% and cross-tree saga throughput by about 35%, raised `SetManyAsync` throughput by about 10%, and held point-write throughput and latency while cutting provider appends by about 40%. Under saga load a partition receives one- and two-entry slices and rarely has four flushes in flight, so with `4` every slice paid a provider round trip of its own; fewer, fuller appends each cost the storage account less. Raise it only for a provider whose per-call cost is negligible next to its latency.

The option never delays an arrival at a quiet partition: with fewer flushes in flight than the threshold - at the default, with none - the predicate is identical to the historical one, so a lone write still opens its own flush at once. Under load, an arrival behind an outstanding flush waits at most for that flush to settle, then leaves with everything that accumulated meanwhile. It changes no method signature, wire format, ordering, durability, or offset assignment - offsets are still assigned under the state gate and each flush window is still strictly above every in-flight window - only how many entries share a window. Accumulation stays bounded by `WalMaxBatchEntries` and `WalMaxBatchBytes`, which cut a flush over regardless of the threshold.

This option can be changed freely at any time. The new value takes effect on the next batch boundary.

### `WalBatchedSingleEntryAppends`

When `true` (the default), every single-entry WAL append - a point append (leaf `SetAsync` / `DeleteAsync` and their conditional forms, CRDT merge apply, pending-transaction staging, inline saga terminals) as well as a bulk append carrying exactly one entry - is dispatched through the interleaving batched grain method instead of the exclusive-turn per-entry overload. Point appends were routed in issue #812: before that they always took the exclusive turn, so each WAL partition admitted one point write per provider round trip and a set-point workload was capped at roughly `WalPartitions` divided by that round trip regardless of shard count. Under a wide fan-out whose per-leaf slices are one entry each - the dominant shape for uniformly distributed keys - the exclusive turn serialised every append on a partition for its whole provider round trip, collapsing concurrency to one and keeping [`WalAppendCoalescingInFlightThreshold`](#walappendcoalescinginflightthreshold) from ever being reached. Ordering, durability, and offset density are unchanged, because the shard's internal state gate, not turn exclusivity, serialises offset assignment and the pending list. The `orleans.lattice.wal.append.turn_wait` and `orleans.lattice.wal.append.queue_depth` histograms are recorded only by the per-entry overload, so with this option on they no longer observe single-entry appends. Set to `false` to restore the per-entry overload.

### `WalMergeConcurrentDispatches`

When `true` (the default), a silo's batch dispatches to one WAL partition that find every one of the partition's [`WalMaxPendingBatches`](#walmaxpendingbatches) writer slots in use share the next slot instead of each waiting for a slot of its own. The first such dispatch waits for a slot, later ones board it, and once it is admitted their appends leave together in one grain call; one that is slow to hand its append over - by more than a quarter of a second - leaves in the next call instead of holding the others back. The partition appends each dispatch's entries exactly as it would have appended a separate call, and each dispatch keeps its own append-fence stamp, result, failure, retries, admission deadline and dispatch deadline ([`WalAppendDispatchTimeout`](#walappenddispatchtimeout)). A shared slot carries at most one grain call at a time, so `WalMaxPendingBatches` keeps its meaning: it caps the grain calls a silo has in flight to one partition. A dispatch that finds a free slot goes alone, as before.

It exists because a batch write is split by key into one dispatch per WAL partition for every leaf it touches. As a tree grows, a batch reaches more leaves and each leaf's share of a partition shrinks - to two to four entries on a 64-shard tree at multi-silo scale - and each of those dispatches used to hold a writer slot for a whole grain round trip. The slots, not the storage, then bounded how many entries reached a partition: the partition flushed small batches with pipeline to spare while callers queued for slots, and `SetManyAsync` throughput fell as silos were added (see [multi-silo scaling](performance-multi-silo.md)).

A partition hosted by a silo that runs an earlier build refuses the merged call before appending anything; the writer then sends its parts as separate calls and stops merging to that partition for 30 seconds, so a rolling upgrade needs no coordination. Set to `false` to give every dispatch its own slot and call. That is an escape hatch and the control arm for throughput measurement, not a safety switch. It is read per call, so it can be changed at runtime. With merging on, `orleans.lattice.wal.writer.append.dispatched` and `orleans.lattice.wal.writer.partition.pending_appends` count grain calls, so a merged call counts once, and `orleans.lattice.wal.shard.dispatch.entries` records every entry a merged call carries; see [Metrics](metrics.md).

### `WalMaxRetainedBytes`

Optional advisory ceiling on a tree's WAL bytes (default: `null`, disabled). Despite the name it bounds **on-disk occupancy**, not live payload: when set, each `ILatticeWalGc.RunOnceAsync` pass samples the WAL's physical size - every byte it occupies, including dead bytes trimmed but not yet reclaimed by compaction, falling back per partition to the retained figure when a provider cannot report physical size - before and after its safe trim; if the pre-trim total exceeds the ceiling the policy schedules a byte-pressure trim (surfaced as the `orleans.lattice.storage.policy.trim_triggered` counter and `LatticeWalGcReport.BytePressureTriggered`), trimming toward `WalMaxRetainedBytes * WalBytePressureReclaimTarget`. The policy is **advisory only**: the GC never trims past the safe frontier (the slowest consumer's cursor, or the [`WalRetention`](#walretention) window where set, overruled where available by the durable materialiser offset floor, intersected with the causal-stable frontier and held below the blocked floor) to honour it, so a tree can remain over the ceiling - `LatticeWalGcReport.BytePressureOverThreshold` and the `orleans.lattice.storage.policy.over_threshold` gauge report that occupancy, not its cause. A lagging consumer pinning the frontier is one cause, but occupancy counts dead bytes awaiting compaction, so a tree that reclaimed everything it was entitled to sets the flag with nothing pinning it; read `LatticeWalGcReport.CursorFloorState` and `LatticeWalGcReport.RetainedBacklog` to tell those apart. `null` disables the policy. See [WAL](wal.md) and [Tree Storage](tree-storage.md).

This option can be changed freely at any time. The new value takes effect on the next GC tick.

**Size it above `LatticeOptions.WalMaxRetainedBytesWorkingSetMultiple` (2) times the largest tree's logical working set.** A log-structured provider reclaims dead bytes only by rewriting a segment once they reach its compaction threshold (half the file at the file provider's default ratio), so a healthy tree's steady-state occupancy is about twice its live set. A ceiling below that multiple is unsatisfiable by construction, and with the default `WalBytePressureReclaimTarget` of 0.8 its disarm point sits below the tree's natural floor, so the advisory alarm arms and never clears. Because the working set grows, nothing validates the rule at startup; every pass evaluates it against the working set it just measured and reports a breach on `orleans.lattice.wal.gc.ceiling_unsatisfiable`, which is zero-primed per tree.

**A per-tree override can be set at runtime, with no silo restart (issue #3333).** The silo-wide value above is the default for every tree; an individual tree can pin its own ceiling through the tree-admin facade (`lattice_treeadmin_tree_set_config` with `applyWalMaxRetainedBytes: true`, or `ILatticeTreeAdmin.SetTreeConfigAsync` with `TreeConfigurationUpdate.ApplyWalMaxRetainedBytes`). The override is persisted on the tree's registry entry and re-read on every GC pass, so it takes effect on that tree's next pass rather than at the next silo start; a `null` value clears the override and restores the silo-wide default. This matters because the silo-wide value is usually sourced from environment or file configuration that a running host cannot change, so before this existed, correcting a ceiling that had become too small for a grown tree cost a restart - and a restart is exactly what an operator wants to avoid on a host whose WAL is already under pressure. The ceiling is advisory in both forms: an override can never cause the GC to trim past the safe frontier, so lowering one cannot lose data, it only moves the point at which byte-pressure trimming and the cadence floor engage.

**This default was re-examined during the bounded-cold-start work and deliberately left disabled.** It is a capacity quota rather than a retention mechanism: a correct value is a fraction of the volume the WAL lives on, which the library cannot know, and any value shipped as a default would be wrong for most deployments in one direction or the other. Enabling it adds no provider call while the default-on durability hold ([`WalDurabilityHoldCeilingBytes`](#waldurabilityholdceilingbytes)) is in force, because every collection pass already samples each WAL partition's byte size, before and after its trim, to bound that hold; only where the hold is disabled does enabling it add that per-partition probe to every pass.

Leaving it off does not blind an operator. `orleans.lattice.wal.gc.passes` is emitted unconditionally with a `reclaimed | blocked | no_partitions | no_consumer | idle | over_ceiling | stranded | unclassified | failed` outcome tag, and reclaimed volume is visible through `orleans.lattice.wal.entries_trimmed`; every pass still samples the WAL's occupancy for the default-on durability hold and records the post-trim sample on `orleans.lattice.wal.gc.backlog_bytes` wherever the provider accounts bytes, and a pass with no sample increments `orleans.lattice.wal.gc.backlog_bytes_unavailable` instead (`reason="policy_disabled"` while this option is unset, `reason="provider_unsupported"` when it is set), so "not measured" is reported rather than inferred from a missing series. The `stranded` arm in particular is reachable with this option off (issue #3213): it is decided by the trim scan's stop reason rather than by a byte sample, so a tree that reclaims nothing while its scan keeps stopping on WAL it must retain is distinguishable from a quiet one even where nothing accounts bytes. Set `WalMaxRetainedBytes` when the WAL volume has a hard size budget **and** the WAL provider accounts bytes; where the durability hold is disabled, it is also what makes the backlog histogram emit.

**Setting it also changes the collection cadence, not only the reporting (issue #3119).** A tree that is over the ceiling and reclaims nothing holds the adaptive interval at `WalGcMinInterval` instead of relaxing toward `WalGcInterval`, and reports the `over_ceiling` outcome rather than `idle`. This is deliberate and is what makes the ceiling enforceable at all: the trim itself can never cross the safe frontier, so when a lagging consumer pins that frontier, pass frequency is the only lever the policy has left, and the previous rule removed it at exactly the moment it was needed. Budget for it as a cost: the per-partition byte probe noted above is then paid at the floor rate for as long as the breach lasts, which is the same rate a reclaiming tree already sustains. It clears on its own once the tree drops back under the ceiling, so a ceiling set below what the tree can ever reach will hold that tree at the floor indefinitely; size the ceiling against a footprint the tree can actually return to. **Leaving it off no longer forfeits the cadence correction entirely (issue #3213).** A tree that reclaims nothing while retaining WAL is now held below the fault-retry ceiling rather than relaxing all the way to `WalGcInterval`, on every deployment and with no option set. Setting `WalMaxRetainedBytes` still buys the stronger guarantee - the cadence *floor* rather than a capped backoff - and it buys it against a budget the operator chose rather than against the mere presence of retained bytes.

### `WalDurabilityHoldCeilingBytes`

Byte ceiling up to which the WAL garbage collector holds back a tree whose durable materialiser offset floor is **absent** - that is, when it cannot establish that any leaf has durably applied anything (default: 256 MiB, so the hold is on; `null`, `0`, or any other non-positive value disables it). The ceiling is compared with the tree's WAL occupancy, sampled as [`WalMaxRetainedBytes`](#walmaxretainedbytes) samples it (physical bytes where the provider reports them, dead bytes included): below it such a partition is not trimmed; at or past it the collector trims anyway, because an unbounded WAL is the worse outage, and records each forced trim on `orleans.lattice.wal.gc.durability_hold_forced`. The hold engages only where the floor is absent, never where a floor exists but has stopped advancing, and only while every consumer cursor that admits trims is a leaf materialiser cursor the durable floor does not cover (or the cursor registry cannot be read), so a tree with a non-materialiser consumer such as a replication shipper that has advanced its cursor is never held, and a deployment with a materialiser wired enters it only transiently, while its floor is absent during a rolling upgrade or leaf churn, until the leaves re-pin (`reason="pin_regressed"` on `orleans.lattice.wal.gc.durability_hold_engaged`); and where the provider reports no byte size at all the hold declines rather than retaining without a bound. It is deliberately separate from the advisory [`WalMaxRetainedBytes`](#walmaxretainedbytes), which never blocks a trim. See [Metrics](metrics.md) for `durability_hold_forced` and `durability_hold_engaged`.

### `WalPartitions`

**Per-tree, pinned at first registration.** A tree pins the value in force for it when it is first registered in the tree registry - on its first use, through `ILatticeTreeAdmin.CreateTreeAsync`, or when an installed app registers it, in which case a manifest-declared `walPartitions` is pinned instead - so a silo-wide default change is non-breaking for already-registered trees - they continue to fan across whatever partition count they were created with. New trees pick up the current default unless an operator override is configured. System trees (ids beginning `_lattice_`) never consult this option or the registry pin: they always use a single WAL partition.

**Activation-time replay is partition-aware.** The leaf grain's activation-time materialiser iterates `[0, WalPartitions)` and runs an independent fall-off-log classification, slice read, and projection-checkpoint advance per partition. Per-partition checkpoints persist in the leaf's durable state as a nullable per-partition offset array (an additive serialization slot), with partition 0 also mirrored into the legacy scalar checkpoint slot so a downgrade to a host that has never observed multi-partition state still reads a valid single-partition shape. Per-partition cursor consumer ids take the form `_lattice_materialiser_{treeId}_{leafGrainId}_{partition}` so the WAL GC trims each partition independently against its own slowest consumer; on `WalPartitions = 1` the legacy unsuffixed shape `_lattice_materialiser_{treeId}_{leafGrainId}` is preserved for wire compatibility with hosts that have never enabled multi-partition replay.

Must be `>= 1`. Values below 1 fail options validation.

### `WalMaterialiserPinShards`

Number of durable-pin grain activations the per-tree leaf-materialiser checkpoint floor is spread across (default: 8). Each active leaf reports its per-WAL-partition projection frontier as a durable pin so the WAL garbage collector never trims past an entry a leaf has not yet projected. Historically every leaf in a tree funnelled its pin into a single per-tree grain, so a leaf-birth or split storm serialized `O(leaves x partitions)` durable writes through one activation and that activation became the bottleneck that wedged the drain path. Sharding spreads the load: each `consumerId` deterministically maps to one shard so the monotonic-max merge stays correct, and the WAL GC fans its read across every shard (plus the legacy single-key shape) so no trim floor is lost.

Set to `1` to restore the historical single-activation shape. Changing this value is a **durable-store migration**, and the two directions are not symmetric. The WAL garbage collector reads every shard under the **current** count (under both the current and the earlier shard-key separator) plus the legacy unsharded key, so raising the count keeps every existing pin readable. Lowering it stops the collector reading pins held by shards at or above the new count - and `1` reads only the legacy key - until each affected consumer re-pins under the new layout on its next report. A deliberate rollout (drain, change, redeploy) is therefore recommended rather than flipping it on a hot cluster. The value is read from the default (unnamed) options, so per-tree overrides do not apply, and it is not validated at startup: a value below `1` is treated as `1`.

### `WalMaterialiserPinBuckets`

The **minimum** number of durable state slots a single pin shard's blob is split across (default: `1`, which is the historical single-slot layout and is byte-for-byte what every pre-bucketing build wrote while the shard is small). Orleans persists grain state as one whole blob, so a shard holding `N` consumer pins rewrites all `N` of them to record one leaf's advance. On a large tree that is a multi-megabyte write per flush, which is what made the pin store the bottleneck in issue #2012. Bucketing splits the persistence of one shard across several slots and rewrites only the slots whose contents changed, turning an `O(consumers on the shard)` write into an `O(consumers in the bucket)` one.

Buckets are the **write** dimension; [`WalMaterialiserPinShards`](#walmaterialiserpinshards) is the **read** dimension. They are orthogonal, and that is the point of having both. Raising the shard count also shrinks each blob, but it widens the WAL garbage collector's per-pass grain fan-in by the same factor, because the collector must read every shard to compute the trim floor. Raising the bucket count shrinks the blob without touching that fan-in at all: one activation still answers for the whole shard and unions its buckets in memory, so reading a shard's pins still costs one grain call per shard. Reach for buckets when pin writes are slow, and for shards when pin calls are queueing.

The configured value is a floor, not the layout. The shard estimates its serialised size as pins change, and when a slot would exceed a 64 KiB byte budget it widens its layout by powers of two (up to 1,024 slots) until each slot is at most half that budget; the width it settled on is recorded in bucket zero. This is what keeps the default safe on a large tree: Orleans' Azure Table grain storage rejects any blob over 983,040 bytes, and before issue #3576 a shard at the default of `1` grew linearly with its consumer count (about 1 MB per 128k preseeded keys) until every flush and birth seed was rejected with `Data too large`. A provider rejection that reports an oversize payload also doubles the size estimate, so an estimate that under-counts drives a split rather than an identical retry. A failing write is retried after a backoff that doubles from 1 s to 60 s rather than on every flush tick; after three consecutive failures a birth seed or removal fails fast without touching the store (the pin is already merged in memory, which is what the WAL garbage collector reads, and it is made durable by the first successful flush). One coalesced flush writes at most eight slots, so a wide shard drains across several ticks instead of monopolising the non-reentrant pin grain.

Changing this value changes the durable layout but needs no migration step, and both directions are safe. Raising it: existing pins stay in the legacy slot, which every activation keeps reading, and each consumer's pin moves to its bucket the next time that consumer reports. Lowering it: an activation reads the wider layout it finds recorded in bucket zero, merges it, and consolidates into the narrower one only when the smaller layout still leaves each slot within half the byte budget; otherwise it stays at the recorded width, so no pin is stranded and no slot is pushed over the provider limit. An automatic widening follows the same crash-safe order as a configured one: the new slots are written before bucket zero records the new width, and the old slots are rewritten last, so an activation that dies part way through reads either the old layout or the new one in full. The direct-store write a leaf falls back to during silo teardown also routes by the width recorded in bucket zero. After a move out of the legacy slot, every activation keeps reading the legacy slot until every bucket that receives its pins has been written; the legacy slot is then emptied, so a consumer removed after the split is not resurrected from it at its pre-split frontier by the next activation. An activation that finds a non-empty legacy slot under a bucketed layout, including one a pre-#3576 build left behind at a bucket count of `2` or more, treats it as an unfinished move: it keeps every one of those pins, rewrites the buckets they route to, and then empties the legacy slot. Every read at activation is fail-closed: if bucket zero or any slot of the recorded layout cannot be read, activation fails and the WAL garbage collector reports the pin census as unavailable and retries, instead of computing a floor from a partial map, which could only raise it. A pass that cannot read the pin or offset census of any shard fails closed: it trims nothing, TTL included, and retries on the next pass.

**Rolling upgrades and rollbacks.** A build that predates #3576 does not read the width recorded in bucket zero, and once the legacy slot has been retired it holds no pins. If a pin shard reactivates on such a silo at a bucket count of `1` while a rollout is in progress, that silo sees none of the split shard's pins. During the rollout window, either drain the older silos before the new build starts serving, or run the whole cluster (old and new silos) at a bucket count of at least `2`, ideally at or above the widest recorded width, so an older silo reads the buckets. The same applies to a rollback to an older build after a shard has split itself. As with the shard count, a deliberate rollout (drain, change, redeploy) is still preferable to flipping it on a hot cluster. It is read from the default (unnamed) options, so per-tree overrides do not apply. Must be `>= 1`; the validator rejects values below 1.

Pair with `orleans.lattice.materialiser.pin.durable_write_latency` and `orleans.lattice.materialiser.pin.reports_shed` when sizing: a sustained non-zero shed rate means the pin store is the bottleneck and the bucket count is the knob for it.

### `WalMaterialiserPinFlushIntervalMs`

Debounce window, in milliseconds, over which a shard's durable pin writes are coalesced behind a grain-timer flush (default: 250 ms). Within the window the shard advances its in-memory monotonic-max frontier on every advancing report but persists at most one durable `WriteStateAsync`, collapsing a report burst into one durable write per shard per window. The coalescing only ever retains **more** WAL than an immediate write would (the persisted floor lags the in-memory floor by at most one window), so it is always GC-safe.

Set to `0` to disable coalescing so every advancing report persists synchronously, matching the historical shape. The value is not validated at startup; a negative value behaves like `0`. It is read from the default (unnamed) options, so per-tree overrides do not apply.

This option can be changed freely at any time. The new value takes effect on the next pin report.

### `WalMaterialiserPinShedCeiling`

Maximum time a durable leaf-materialiser pin shard may shed coalescible reports continuously before one is forced through (default: `null`, disarmed, which preserves the historical shedding exactly). Under sustained leaf-activation churn the non-sheddable pin writes can hold a shed window open indefinitely and starve the path that restamps materialiser coverage, so the durable pin stops advancing and the retained WAL grows. With a ceiling set, once a shard has shed for that long the next report is issued regardless and `orleans.lattice.materialiser.pin.shed_forced` records it, bounding pin staleness at the cost of at most one enqueued write per ceiling period per shard. Arming it cannot lose data. It is read from the default (unnamed) options, so per-tree overrides do not apply. The validator requires a positive value, or `null`.

### `WalMaterialiserMaxConcurrentReplays`

Per-silo ceiling on the number of leaf grains that may run their activation-time WAL replay concurrently (default: `-1`, auto; `0` resolves at runtime to the **lesser** of `Environment.ProcessorCount` and the container's enforced CPU grant, which was the default before issue #5877). Auto resolves when the gate is sized: to `32` when the silo's registered WAL storage provider reports `IWalStorageProvider.IsRemote` (the Azure Table provider does), and otherwise, for the in-memory and file providers, to the same CPU-derived ceiling as `0` (issue #5957). A mass reactivation (for example after a `docker restart` or a silo rejoin) can otherwise stampede the scheduler as every reactivating leaf replays its WAL backlog at once; the ceiling makes the surplus queue on a process-wide gate and drain in waves instead. A no-op activation (a leaf with no tree binding) consumes no permit. Leaves of a fixed set of bounded control-plane system trees - the tree registry, the membership, authorization, app and tenant registries, the backup catalog, the replication configuration, and the schema policy and version-config trees - replay outside the gate, so a queue of data-plane replays cannot make the control plane unreachable (issues #6503, #6518, #6774). Their audit trees, history views and other trees that grow with traffic stay gated.

**Why 32 on a remote store (issue #5877).** A cold leaf replay against a remote WAL store spends almost all of its hold waiting on storage round trips, not CPU. On a 4-vCPU silo restarted cold under write load, the CPU-derived ceiling of 4 completed about 0.55 replays a minute while thousands of leaves queued, and 64 permits completed about 3.0 a minute before CPU saturated. The default is therefore sized for storage concurrency and paired with the [replay concurrency controller](#walreplayserviceratecontrollerenabled), now on by default, which walks the ceiling down when storage throttles or replay slice reads slow - whether from storage or from in-process queueing - so on a CPU-bound host it settles toward the CPU knee. **Past the CPU knee, a higher ceiling does not help.** Once the silo's CPU is saturated, every additional replay shares the same cores, so raising this option only lengthens each hold, and a longer hold trips the admission gate's `no_progress` arm (see [`WalReplayPermitMaxQueueWait`](#walreplaypermitmaxqueuewait)) sooner. Do not raise it to speed up a CPU-bound cold restart. On a 4-vCPU Azure Table silo the controller walked the ceiling from 32 to about 20 while the silo ran at 3.5 to 3.9 of its 4 cores, and it returns the withheld permits once CPU headroom reappears with leaves still queued (issue #5877; see the storage-pressure paragraph under [`WalReplayServiceRateControllerEnabled`](#walreplayserviceratecontrollerenabled)). **Expect more storage queries.** Up to 32 replays per silo, each issuing up to `ReadBatchFetchConcurrency` concurrent table queries on Azure Table, is up to about 256 concurrent replay queries per silo during a cold restart, against the previous handful. **Why not 32 on a local store (issue #5957).** Against an in-memory or file store a replay is CPU-bound, so 32 replays on a small host starve foreground grain turns, and the admission queue, which is a multiple of the ceiling (see [`WalReplayPermitQueueDepthPerPermit`](#walreplaypermitqueuedepthperpermit)), deepens with it, turning fast refusals into request timeouts. The Azure Table provider reports remote even against a co-located Azurite emulator, so a host that runs it on the same machine as Azurite, such as a test or CI host, should set `0`. To restore the previous behaviour set this option to `0` (the CPU-derived ceiling) and, for a fixed ceiling with no adaptation, set `WalReplayServiceRateControllerEnabled` to `false`. On a store that serialises writes, prefer `0` or a value tuned to the store, for the reason given below.

**Why the grant and not the processor count alone.** The ceiling is CPU-derived, so it is only meaningful against the CPU the process can actually obtain - a bound expressed in CPUs that is read off a figure the kernel does not enforce bounds nothing. `Environment.ProcessorCount` reflects the cgroup quota *only while* `DOTNET_PROCESSOR_COUNT` is unset - that variable overrides it, and overriding it is a legitimate thing to do for the thread pool's sake. A container granted 6 CPUs whose environment carries `DOTNET_PROCESSOR_COUNT=16` therefore used to size this gate at 16, a 2.67x oversubscription of the CPU-derived ceiling, with nothing in the process able to tell (issue #2816). The default now reads `/sys/fs/cgroup/cpu.max` (and the cgroup v1 pair) directly and takes the minimum of the two figures, so a quota the kernel actually enforces can lower the ceiling but never raise it. An operator who lowers `DOTNET_PROCESSOR_COUNT` is still obeyed exactly, and every other subsystem sized from the processor count is untouched. An unreadable or unlimited quota - a non-Linux host, a container with no CPU limit - is treated as **unknown**, not as zero, and leaves the processor count as the ceiling.

The resolved ceiling, the configured option, the processor count, the grant, and the resolved managed heap ceiling are all written to the log once per process at silo start, so the effective figure can be read off the log rather than inferred from the host's vCPU count. The heap ceiling is reported there because the first four figures are all CPU quantities while the resource a concurrent replay exhausts first is the managed heap (issue #2784); a record carrying only the CPU side reads as a complete account of the sizing and is not one. It is reported as `unknown` when the runtime declines to supply it, which is a finding in its own right - heap occupancy then yields no verdict and the adaptive layer described below cannot engage on it.

**The ceiling is sized once, but concurrency adapts beneath it (issue #2862).** The sizing above is CPU-derived and correct as far as it goes, but on a mass reactivation the binding constraint is usually the **heap**, not the CPU: a whole-window replay buffers the window, so N concurrent replays hold N such buffers against one fixed managed ceiling. The gate therefore carries a memory dimension on top of the CPU-derived figure. A replay that finishes while managed heap occupancy is at or above **75%** of the GC hard limit does not return its permit, and a replay that fails for memory pressure does not return its permit whatever the occupancy; a withheld permit is returned only when a replay completes cleanly **and** occupancy has receded below **60%**. Those two figures are a hysteresis band, not one edge, so the gate settles at the concurrency the heap can afford rather than oscillating across a single threshold. Occupancy is a live reading that counts garbage not yet collected, so between full collections it can enter the withholding band on garbage alone, and withholding sheds none of it. The replay that reads pressure therefore also requests a non-blocking full collection, with at most one request outstanding, so such a withhold lasts as long as that collection takes rather than until the runtime's own full collection lands (issue #6166). When the collection that answered a request leaves occupancy at or above the restore threshold the heap is live, and nothing further is requested until the runtime runs a full collection of its own, so a live heap induces at most one collection per collection the runtime runs. The occupancy denominator is the **GC hard limit** (`GC.GetGCMemoryInfo().TotalAvailableMemoryBytes`, floored by the cgroup memory limit when one is readable) and not the container memory grant: under a container limit .NET applies its default `GCHeapHardLimitPercent` to the grant, so a 12 GiB grant yields a 9 GiB managed ceiling and a threshold written against the grant would sit 33% above the limit that actually throws. Backpressure never withholds the last permit, so the effective ceiling has a floor of one and the mechanism cannot latch, and it works by declining to return a permit already taken rather than by resizing, so it can never raise concurrency above the configured ceiling. Both arms of `orleans.lattice.wal.replay.permit_adaptations` are primed at zero when the gate is sized, so a flat zero is a measured zero rather than an absent series; the withheld arm additionally carries a `trigger` tag (`occupancy` or `fault`) naming which of the two mechanisms above withheld the permit, and each trigger value is primed separately (issue #2883). The counters are monotonic totals, so neither of them - nor their difference across two scrapes - can express what a process restart destroyed: the adaptation is held entirely in process memory, and a silo that dies at a withheld level of five starts again at zero with nothing in either series marking the discontinuity. `orleans.lattice.wal.replay.permits_withheld` is an observable gauge of that live level, published so the boundary is visible where a delta over the counters cannot show it (issue #2784). It is not a substitute for the counters: being sampled, a withhold and its restore that both fall between two scrapes leave it unchanged while the counters record both.

A warm activation takes its consistent cut before it queues for a permit - the cut's read returns every partition's readable head, so the replay's sweep is ordered from it and probes nothing of its own - since the cut reads no slice, so the permit is held only while the replay reads ([#6166](https://github.com/NSTA1/Orleans.Lattice/issues/6166)); a leaf that the cut proves has nothing to read holds its permit for no round trip at all. Set to a positive value to pin the ceiling explicitly; an explicit value supersedes both figures. Must be `>= -1`; the validator rejects any other negative value. The gate is sized once per silo process, from the resolved options of whichever leaf first takes a replay permit, and is never resized: a new value takes effect on the next silo start. Set it globally, because a per-tree override sizes the whole silo's gate only when a leaf of that tree happens to be first.

**The CPU-derived default is an initial guess, and on a store-bound deployment it is the wrong one (issue #3921).** Both inputs to the default are CPU quantities, which is correct only while a replay is CPU-bound. When the replay waits on the grain store instead - a store that serialises its writes, such as a single SQLite file behind ADO.NET - more permits do not finish more replays per second: each concurrent replay queues behind the same writes, so raising the ceiling only lengthens every **hold**. A long hold is what trips the admission gate's `no_progress` arm (see [`WalReplayPermitMaxQueueWait`](#walreplaypermitmaxqueuewait)), so the gate then refuses more work, not less. Measured on one such deployment, pinning this option from the derived 6 to 16 raised saturation refusals by nearly half, raised timed-out index loads six-fold, took a cold open that had completed in 12 and in 26 minutes to one that did not complete in 45, and left five of six granted cores idle throughout. On a store-bound deployment tune this option to the store's write parallelism. Two instruments tell the regimes apart: `orleans.lattice.wal.replay.permit_hold` is how long each replay held its permit, and the rate of `orleans.lattice.wal.replay.permits_served` is the gate's service rate. If raising the ceiling raises the service rate, replays are CPU-bound and the ceiling was the constraint; if the service rate stays flat while hold time grows, the store is the constraint and the ceiling should come down. The [replay concurrency controller](#walreplayserviceratecontrollerenabled), on by default since issue #5877, implements one-permit probes and storage-pressure steps; store-bound cold-open calibration remains tracked by issue #3933. See [Metrics](metrics.md).

**Starvation drives take a bounded, non-queueing share of the gate (issues #3480, #3575).** The WAL GC sweep's starved-leaf drives and a leaf's own coverage-lag timer drives replay under this same gate, but they never queue for a permit, and together they hold at most half the replay permits in circulation - the resolved ceiling less any the heap backpressure described above is withholding - rounded down, but never below one, leaving the rest for ordinary activations. A drive that cannot take a free permit immediately within that share is refused at once, before it replays anything; the refusal is returned as a result rather than thrown, and is counted on `orleans.lattice.saturation.refusals` under the `replay_permit_admission` source with `arm=gc_share`. Within the share a coverage-lag timer drive never takes the last free slot, which is kept for the sweep - the only drive that clears a pin holding a tree's WAL cursor floor - and on a single-slot share the timer yields that slot while a refused sweep drive is outstanding; both of those timer refusals are counted with `arm=timer_reserve` instead, because they are the reservation working as designed and fire with most permits free (issue #6013). The sweep keeps no more of its touches in flight than the share it can use, so its own drives do not refuse each other, and re-drives a refused touch once a sibling touch of the same pass frees a slot (issue #3761); it records each refusal as the `admission_refused` outcome on `orleans.lattice.wal.gc.blocked_leaf_reactivations`, outside `attempted`, and retries a consumer still refused at the end of the pass after a jittered delay that doubles with each consecutive refusal; the timer counts its refusals, and the drive opportunities its backoff then skips, as the `recheck_drive_refused` and `recheck_drive_deferred` reasons on `orleans.lattice.leaf.snapshot.driver.declines`. While replays are queued on the gate, the timer's drive for a stalled checkpoint is not requested at all: it steps aside, stays owed for the next tick, and is counted as the `recheck_drive_yielded` reason (#5851). See [Metrics](metrics.md).

**This ceiling is one of two factors (issue #2867).** Peak replay memory is the **product** of how many replays run concurrently and how much each one buffers, and the paragraph above is careful about the first while being silent about the second - which is how the ceiling came to be treated as *the* control. It is not. The per-replay factor is the slice width the replay reads the commit log in, and it is settable in its own right as [`WalReplaySliceBudget`](#walreplayslicebudget) (issue #2898). Until that option existed the width was a private constant with no option, no environment variable and no overlay entry behind it, so lowering peak memory by lowering the width was not something configuration could express. Both terms of the product are now settable.

That matters because both ends of the one dial you do have are failure modes, so there is not always a setting that works. Set the ceiling too high and the concurrent whole-window buffers sum past the managed heap hard limit, an `OutOfMemoryException` cancels the activation, and the replay banks nothing. Set it too low and cold leaves queue for a permit past the request timeout, the runtime cancels the activation, and the replay again banks nothing. Either way no snapshot is banked, the durable materialiser pin stays unusable, and WAL garbage collection reports `blocked` - so the next replay window is larger than the one that just failed.

The configured width is a starting point, not a floor: a replay whose slice read fails for memory pressure narrows its own width to a quarter and retries the same range (issue #2742), a reactive, per-replay, per-activation adaptation that widens back towards the configured width on success and starts afresh at it on the next activation. Setting the option lowers the ceiling that adaptation works down from; it does not disable it. Whether it is engaging at all is visible in `orleans.lattice.wal.replay.slice_narrowings`, tagged by tree and partition and primed at zero, which is the instrument to read before concluding that a memory-pressure failure was caused by the slice width - a flat zero alongside climbing activation failures means the failing allocation was somewhere else and the width is not the lever. See [Metrics](metrics.md).

The narrowing reached only the **activation-time** replay when it was introduced. Two further replay sites - the snapshot-cursor rebuild and the frozen-baseline tail fold - kept a constant of the same name and the same value and passed it straight through, so for a period the recovery path was the one without the resilience, and every check that compared the two *values* passed while the *behaviour* had diverged. All three sites now read through one shared reader that owns the width, the retry, the widening and the counter's priming together (issue #2899), and all three honour this option.

### `WalReplayPageRingBytes`

Estimated bytes of WAL pages the per-partition replay coordinators of one silo may hold (default: `-1`, auto, issue #5877; introduced by issue #5896). Every leaf replaying a WAL partition reads its slices through that partition's coordinator, and without a cache each leaf read every page of the partition for itself, so a cold restart cost the number of leaves times the depth of the log in storage round trips (issue #5877). The coordinator now keeps the unfiltered pages it reads and projects each leaf's filtered slice from them, applying exactly the rule a filtered storage read applies, so each page is read once however many leaves replay it.

- **Coverage.** A page covers only up to the last entry its read actually returned, never the upper bound it asked for, so an offset that was not yet readable is never served as empty: anything above a page is read from storage.
- **Incarnation.** Each WAL partition carries a durable incarnation that every path resetting it advances (today, a tree purge, after trimming the partition). A page is served only while its partition is at the incarnation it was read at, checked in memory on every serve, so a purge and a recreate of the same tree id never serve the purged log, not even from a second, transient activation of the coordinator.
- **Memory (issue #5877).** Every coordinator's pages are charged to one silo-wide ledger, which shares its byte budget with resident leaves: a quarter of the heap limit, the same budget that sheds leaves. Pages always give way first, so a cached page never causes a leaf to be shed. With the default `-1`, that shared budget is the only bound, except that when no heap limit can be read the pages are capped at 64 MiB. A positive value caps the pages further. The cache saves the most when it can hold the log a cold restart replays: everything appended since the oldest leaf checkpoint, across the silo's WAL partitions, at about `96 + 2 x key length + value length` bytes an entry (roughly 380 bytes for a 32-character key and a 220-byte value). On an Azure Table silo restarted cold under write load, a 217,000-entry log (about 82 MB) replayed 18 times faster with room for all of it than under a 64 MiB cap. A read in flight additionally holds the page it is reading, bounded by [`WalReplaySliceBudget`](#walreplayslicebudget) entries.
- **Eviction across partitions, by demand (issue #5877).** A full ledger evicts across every partition, so a partition that fills later is never frozen out. A leaf queued for a replay permit declares the offset it will start reading each partition from, and every slice read advances its reader's position. The pages no queued or reading leaf still needs go first; then, if a partition has no declared readers, its most recently cached pages; and last, the pages whose next reader is farthest away. A cold restart replays in waves behind the permit gate, and each new wave reads the head of the log first, so this keeps the head and evicts what is needed latest. Measured on one partition in eight sequential waves with room for a quarter of the log, each entry was read 6.63 times, against 9.81 when the lowest pages were evicted first. Declarations are advisory and leased: they change which pages are evicted, never what a leaf is served, and a reader that stops reading lapses after 10 minutes.
- **Isolation.** Each leaf receives its own copy of every value buffer and version vector it is served, so nothing one leaf does to its slice reaches another.
- **Owner index (issue #5997).** Each cached page carries an index of its entries by key and by virtual slot, built once when the page is filled, so a leaf's slice visits only the entries its key range and shard can own instead of every entry in the partition's log. The index adds about 8 bytes per entry and is charged to the page's size in the shared ledger.

Set to `0` to disable the cache; every replay then reads storage itself, as before. The setting is silo-wide: it is read from the global options, so set it globally; a per-tree override has no effect. A WAL wiped **out of band**, behind the library's back rather than through a purge, is not detected: restart the silo, or set this to `0`, before doing that.

### `WalReplayServiceRateControllerEnabled`

Service-rate probing and storage-pressure stepping beneath the configured replay ceiling (default: `true` since issue #5877; it was an experimental opt-in under issue #3933). Set it to `false` for a fixed ceiling, for example on an in-memory or local store that has nothing to throttle. Set globally before the first leaf sizes the process-wide gate; the flag and ceiling are latched together. No host environment variable is introduced by this option.

The controller compares completed permit holds, not raw hold latency. During sustained queued demand it probes one fewer circulating permit, and keeps the reduction only if measured service rate does not fall. Each observation needs at least **30 seconds and eight completions**. Replay work enrolls with a generation after physical acquisition and before work starts. After a limit change every hold enrolled before that change must complete before a new comparison window starts, including long cold holds; a fixed settling delay would not exclude those. Completion removes enrollment and records its sample under the accounting lock before physical release, so reacquisition and delayed diagnostics cannot corrupt the old-work census. At the floor it periodically tries one service-owned permit back to detect improved parallelism. Unsuccessful probes are reversed; four observation windows separate recovery probes, and an accepted probe has a one-window cooldown. Demand epochs, faults and memory changes invalidate comparisons; an ungraded probe is reversed only when the live heap permits it. Low or intermittent demand does not license a new reduction.

**Separate ownership, shared bound.** Memory recovery restores only memory-owned permits. The controller alone restores service-owned permits, and neither ledger can withhold the last circulating permit or exceed the original ceiling. Admission depth uses the combined withheld count, and so does the GC share, except that with [`EstateLoadSheddingEnabled`](#estateloadsheddingenabled) on the storage-pressure governor's permits come out of the GC share first ([#6914](https://github.com/NSTA1/Orleans.Lattice/issues/6914)). Service adaptations reuse `orleans.lattice.wal.replay.permit_adaptations` with `trigger=service_time` on both outcomes, zero-primed only when enabled. Their difference is the service-owned level; the existing withheld gauge reports the combined level. Starvation drives contribute completed holds but do not themselves make service-rate decisions, so background-only demand does not train the controller.

**Storage pressure (issue #5877).** The same option also enables a storage-pressure governor with a third ledger of its own. It closes a window every 30 seconds and calls it *pressured* when the storage provider retried throttled or unavailable requests (HTTP 408, 429, 500, 502, 503 or 504) on at least 1% of the window's replay slice reads, or when the window's replay slice-read p99 reached twice its baseline. That latency is measured around the whole slice read, so it includes in-process queueing as well as storage time: on a CPU-bound host it rises when the silo itself is saturated, and the governor then walks the ceiling down toward the CPU knee even while storage is healthy. That is the intended way a default of 32 settles on a small host, and it is why the reason is tagged `replay_latency` rather than as storage. Because a ceiling walked down queues more work behind fewer permits, latency alone cannot see the knee move back, so the latency arm is bound to CPU (issue #5971): it withholds only while the process's CPU utilisation over the window is at or above 85% of the CPU it can obtain, and a window that is not throttled, has activations queued for a permit and runs below 60% returns half the withheld permits (at least one) whatever its latency, tagged `storage_recovery`. Throttle retries still withhold regardless of CPU. Latency is bucketed four buckets per power of two, so a bucket overstates a read by at most about 19% and a small drift across a power of two is not read as a doubling. Neither verdict is reached on thin evidence: a window needs at least 50 reads for the throttle ratio and 20 for the p99, and a sparser window steps neither way. The baseline is averaged from unpressured windows only, and latency is not judged until it is seeded. A pressured window withholds a quarter of the circulating permits (at least one) and starts a one-window cooldown; one permit returns after three consecutive clean windows. A quiet silo produces no judged windows, so once four windows' worth of time has passed with only sparse reads and no throttle retry at all, every storage-withheld permit is returned in one step, at the next activation's permit request; the next storm starts at the full ceiling. Retries on any storage request the provider makes count, including WAL appends and grain-state writes, not only replay reads. Fast down and slow up keeps a recovering storage account from being driven straight back into throttling. Each step moves one physical permit per replay release, never takes the last permit, and never raises the gate above the resolved ceiling, configured or default. Steps reuse `orleans.lattice.wal.replay.permit_adaptations` with `trigger=storage_throttle` or `trigger=replay_latency` on the withheld arm and `trigger=storage_recovery` or `trigger=storage_idle` on the restored arm, zero-primed only when enabled; `orleans.lattice.wal.replay.permits_effective` publishes the walked ceiling. Today only the Azure Table provider reports retries; any provider's slice latency is measured.

**Validation boundary.** The windows are an experimental starting policy, not a deployment-calibrated guarantee. Changing work mixes can still bias adjacent service-rate windows. Deterministic serial-store and CPU-scaling models establish controller behavior and the permit bounds, not cold-open latency or a reduction in real `no_progress` refusals. To calibrate it for a store-bound deployment, compare disabled/enabled cold opens on an isolated store-bound deployment with the same cold data trees, store, CPU/memory envelope and retry budget. Record completion, cold replay counts, refusals by arm, service rate, holds and peak withheld level. A warm vector-only File WAL cohort is not that acceptance run.

**Heap evidence (#3614).** Live occupancy remains the withholding and restore signal. Garbage-inflated occupancy is a hypothesis, not established by the implementation or hourly scrapes. Compare live managed bytes with completed full-gen2 heap minus fragmentation at actual permit transitions, without forcing collections. A low historical post-GC figure is not a restore license: a new allocation burst can arrive after that collection. Missing per-transition evidence is unavailable, never zero.

### `WalReplayPermitQueueDepthPerPermit`

How many activations may queue for a WAL replay permit, per permit still in circulation (default: 4; `0` admits an unbounded queue, the historical shape). The admitted-waiter bound is this figure multiplied by the resolved ceiling less withheld permits (at least one) (see [`WalMaterialiserMaxConcurrentReplays`](#walmaterialisermaxconcurrentreplays)), so it scales with the deployment's resolved ceiling - the CPU-derived figure, or 32 on a remote WAL store under the auto default. An activation refused admission gets a fast, attributable [`LatticeSaturatedException`](api.md#saturation-back-pressure---latticesaturatedexception) to retry after a backoff instead of a silent wait that would outlive its request deadline. A refusal is expected backpressure rather than a fault, so it is not logged per occurrence and carries no stack trace: each silo writes at most one warning a minute stating how many replays it refused since the previous one, and the exact count is on `orleans.lattice.saturation.refusals` under the `replay_permit_admission` source (issue #3906). Depth alone never refuses healthy fan-out. A fresh excessive smoothed wait refuses a non-empty queue independently of depth; the no-progress arm still requires this depth bound. Setting this option to zero disables both refusal arms. The validator rejects a negative value.

### `WalReplayPermitMaxQueueWait`

The longest smoothed WAL replay-permit queue wait treated as healthy (default: 5 seconds; `TimeSpan.Zero` disables both time-based refusal arms). It is the demand-side half of the admission rule: depth alone says the queue is long, while this says it is not draining, which is what separates a wide but healthy fan-out from a self-sustaining backlog. A fresh mean reaching this threshold refuses a non-empty queue even below its depth bound (issue #4071). An empty queue is admitted, and a mean with no sample in the last threshold interval expires rather than latching refusal. No progress still requires the depth bound, so an idle interval cannot refuse a fresh burst. The validator rejects a negative value.

The not-draining half has two arms, the second split by what the permit holders are doing, and a refusal names the one that fired, in its message and as the `arm` tag on `orleans.lattice.saturation.refusals` (issue #3921). `wait_exceeded`: the smoothed wait of recently terminated permit waits is at or above this bound, so waits are completing but slowly; increasing [`WalReplayPermitQueueDepthPerPermit`](#walreplaypermitqueuedepthperpermit) cannot suppress this time-based refusal. `no_progress`: no queued activation has acquired a permit for at least this bound, and no replay holding a permit has read a WAL slice in that time either, so the permits already issued are not coming back. `holders_slow` (issue #5877): no permit has been released for that long, but a permit holder read a WAL slice within it, so the holders are advancing, only too slowly for the demand - on remote WAL storage usually per-read latency multiplied by the window each leaf replays. Both are hold-time conditions, not queue-depth ones, and the queue-depth option does nothing for them; past the depth bound both refuse. Its refusal message reports how long it has been since a permit was released to the queue and points at replay and store throughput; if the replays are bound on the grain store, lowering [`WalMaterialiserMaxConcurrentReplays`](#walmaterialisermaxconcurrentreplays) toward the store's write parallelism is the remedy and raising it makes the refusals more frequent. A permit withheld by memory backpressure also does not come back, which `orleans.lattice.wal.replay.permits_withheld` shows. The `no_progress` and `holders_slow` messages also list the activations recorded as holding a permit (grain id, tree, how long each has held it, and whether its permit is out on a nested call; up to eight are named), so a wedge or a slow queue names its holders; they also report the free permits and the queued waiters, so a permit stranded with no holder reads as zero free and no holder named. A replay does not hold its permit across a grain call that can itself need one (issue #5775): the registry shard-map lookup, the forward of a replayed commit to the leaf that now declares the key, and the tx-registry status resolve each return the permit to the gate for the call and queue for it again in FIFO order. The leaf is still inside its replay throughout, so it serves nothing in that gap. Nothing between a permit's grant and its release reads grain state: an activation can be invalidated while its replay runs, after which every state read throws, and a read on that path once stranded the permit for the life of the process. A replay whose leaf has already resolved its options is judged once before its snapshot rehydrate as well as at permit acquisition, so a re-armed replay that would be refused does not first spend a rehydrate (issue #5877); the check before the rehydrate changes no gate state, and the acquisition decides afresh.

**A refused Interactive replay keeps its place in the queue (issue #6006).** When the `wait_exceeded` arm refuses an Interactive replay, its callers are still refused at once with the same `LatticeSaturatedException`, but the replay's own wait for a permit stays parked in its arrival order instead of being abandoned, and it runs when its turn comes. A retry that finds the replay still parked is refused at once as well; once the replay holds a permit, callers wait for it as before. Retention is bounded: no new replay is retained while the retained count is at or above the permits in circulation, a walk-down of that count evicts nothing already retained, and a retained wait is dropped unadmitted after 10 minutes or when its leaf deactivates (including when the resident leaf working set sheds it). Bulk replays are never retained. A retained wait is the longest by construction, so it is kept out of the smoothed wait this option compares against, though it is still recorded on `orleans.lattice.wal.replay.permit_queue_wait`. Retained waits are queued waiters: they count toward the Interactive depth bound, so a fresh Interactive arrival can be refused on depth while replays are retained, and they show on `orleans.lattice.wal.replay.permits_queued` under `retained=true`. A Bulk arrival's own depth check excludes retained waits, and a Bulk arrival is also refused once the whole queue reaches the Interactive bound. A replay that would be retained is not refused before its snapshot rehydrate: it rehydrates and then parks, and if retention has filled in the meantime it is refused at acquisition instead, holding no permit.

### `WalReplayMaxRecordsPerTurn`

Number of WAL records a single activation-time replay projects before yielding the Orleans turn cooperatively (`await Task.Yield()`), so a long replay does not monopolise the activation's turn and starve other grain calls on the same activation (default: 256). This is distinct from the cross-RPC slice width, [`WalReplaySliceBudget`](#walreplayslicebudget), which bounds how many entries a single slice read returns; this option bounds the synchronous run length **within** a single replay turn. They default to the same number and mean different things.

Set to `0` to disable the cooperative yield so replay runs to completion without voluntarily yielding (the historical shape). Must be `>= 0`; the validator rejects negative values.

### `WalReplaySliceBudget`

Number of WAL entries a single replay requests per commit-log slice read, and the
width it widens back towards after a memory-pressure narrowing (default: 256).

**This is the second of the two factors that set peak replay memory (issue
#2898).** Peak draw is the *product* of how many replays run at once and how much
each one buffers; the first factor is
[`WalMaterialiserMaxConcurrentReplays`](#walmaterialisermaxconcurrentreplays) and
this is the second. Lowering it trades round trips for a smaller resident slice on
a host that cannot afford the default width.

**It bounds what a slice returns; a slice served from the replay page cache may
examine more (issue #5997).** A read from storage examines at most this many
entries, because storage must materialise an entry to filter it. A slice served
from the coordinator's page cache (see
[`WalReplayPageRingBytes`](#walreplaypageringbytes)) uses each cached page's owner
index to skip the entries the leaf does not own, so it may examine up to a fixed
64 times this budget while still returning at most this many entries plus one
trailing routing-only marker. A leaf replaying from cached pages therefore makes
up to 64 times fewer slice reads; the memory a slice holds is unchanged.

Do not confuse it with
[`WalReplayMaxRecordsPerTurn`](#walreplaymaxrecordsperturn), which defaults to the
same number. That option bounds how many records a replay applies **within** one
scheduler turn before yielding cooperatively, and so governs silo responsiveness.
This one bounds how many entries a single cross-RPC slice read **returns**, and so
governs allocation. Changing one does not change the other.

The value is the *starting* width, not a floor. A read refused for memory pressure
is retried at a quarter of the current width, floored at a single entry, and widens
back towards this value on success - so configuring it lowers the ceiling the
replay works down from rather than disabling the adaptation. Whether the adaptation
is engaging is visible in `orleans.lattice.wal.replay.slice_narrowings`; see
[Metrics](metrics.md).

All three replay sites honour it: the activation-time replay, the snapshot-cursor
rebuild, and the frozen-baseline tail fold.

Must be `>= 1`; the validator rejects zero and negative values, because a single
entry is the narrowest legal read and a width of zero would request nothing and
never advance.

### `WalGcInterval`

Upper bound on the cadence at which the per-silo core WAL garbage-collection scheduler runs a `ILatticeWalGc.RunOnceAsync` pass over **every** registered tree (default: 1 hour, **enabled**). This is the *quiet-path* ceiling of an adaptive band whose floor is [`WalGcMinInterval`](#walgcmininterval): a tree that is reclaiming entries is collected far more often, and relaxes back to this interval once it has nothing left to reclaim. The core library ships the WAL garbage collector, but historically only drove it for *replicated* trees (via the replication package's per-tree maintenance grain). That left two retention gaps: a durable-WAL host that runs **without** the replication package never trimmed its WAL at all, and every **non-replicated** tree in a replicated host was never collected - both grew without bound, and `WalRetention` was inert for them. The built-in scheduler closes the gap by collecting every registered tree, replicated or not, so `WalRetention` is effective with no further configuration wherever the scheduler runs. It runs only where the WAL garbage collector is registered: `AddLatticeWalGc` installs both, and the durable WAL provider registrations (`AddAzureTableWalStorage`, `AddFileWalStorage`) and `AddLatticeReplication` call it for you, but `AddLattice` alone does not, so a host that supplies its own durable provider through `AddWalStorage(factory)` calls `AddLatticeWalGc` itself.

A pass is retention housekeeping, not a latency-sensitive operation. Its cost scales with `trees x WalPartitions` storage reads (a head scan plus a trim per partition) and runs on every silo, so this ceiling is deliberately coarse to keep the **idle** storage cost low. Lowering it would only make a quiet tree poll more often, paying for passes that reclaim nothing, while buying no responsiveness on a tree that has work to do - that is what the floor is for. A host that needs a tighter disk bound - a high write rate paired with a small `WalRetention` - can lower it; `TimeSpan.Zero` (or any non-positive value) **disables** the scheduler entirely, restoring the historical caller-driven behaviour.

The first pass is not run at silo start: it is staggered by [`WalGcStartupDelay`](#walgcstartupdelay), a random offset of half to one full stagger window (15 to 30 seconds by default), so the silo finishes activating before the scheduler adds scan/trim I/O and a rolling cluster restart does not align every silo's fan-out into a correlated I/O storm.

```csharp verify
// Tighten the cadence on a high-write durable-WAL host, or disable it.
siloBuilder.ConfigureLattice(o => o.WalGcInterval = TimeSpan.FromMinutes(5));
siloBuilder.ConfigureLattice(o => o.WalGcInterval = TimeSpan.Zero); // disable
```

The scheduler composes with the replication maintenance grain (which collects replicated trees on its own faster cadence): `RunOnceAsync` and the underlying WAL `TrimAsync` are idempotent, and the pass never trims past the minimum consumer cursor or the leaf-materialiser checkpoint floor, so a tree collected by both drivers is trimmed safely and it never over-trims. A per-tree GC failure is logged and skipped without stalling the rest of the pass. This is a **global** knob read from the default (unnamed) options; per-tree overrides do not apply. It is read once when the scheduler starts; change it before silo start to take effect.

### `WalGcMinInterval`

Floor of the WAL garbage collector's per-tree adaptive cadence band (default: 30 seconds). [`WalGcInterval`](#walgcinterval) is the ceiling.

The scheduler tracks a cadence per registered tree. A pass that reclaims at least one entry sets that tree's next interval to this floor; a pass that reclaims nothing, or throws, doubles it geometrically up to the ceiling. A tree with a growing log is therefore collected every 30 seconds while it has work to do, and a quiet tree relaxes back to the hourly ceiling. The `orleans.lattice.wal.gc.interval` histogram publishes the cadence chosen for each tree, so a series pinned at the floor means a log that is still growing.

A **blocked** tree is one exception, and is also held at this floor. A pass that reclaimed nothing because an unusable durable leaf-materialiser pin disabled the consumer-cursor branch (`outcome="blocked"` on `orleans.lattice.wal.gc.passes`) is not a quiet tree: it cannot reclaim at all, and its WAL grows without bound. Backing it off would give it the fewest passes precisely when it needs the most, and because the same observation drove both the label and the cadence, the backoff was previously self-reinforcing - being unable to reclaim was itself the evidence used to decide to look less often (issue #2702). Holding it at the floor also bounds recovery: whatever repairs the pin, the stranded bytes do not return until a pass runs and trims them, so this floor is the time-to-reclaim after a repair. The floor introduces no new load level, because a reclaiming tree already runs at it indefinitely, and it is not a latch - a tree that stops being blocked relaxes exactly like any other quiet tree. The other two exceptions are described under [`WalMaxRetainedBytes`](#walmaxretainedbytes): a tree over its byte ceiling is also held at this floor, and a tree that reclaims nothing while its scan keeps stopping on WAL it must retain (`outcome="stranded"`) relaxes only as far as the faulted ladder's cap described below (five minutes at the defaults) rather than to `WalGcInterval`.

**Cost:** a pass on a tree with a backlog is exactly the pass that would have run later anyway; the adaptivity moves the work earlier rather than adding it. A tree with nothing to reclaim relaxes off the floor within a few passes. A tree that is blocked and cannot recover polls at the floor indefinitely; that is the alarm state, and its cost is bounded by the floor while the unbounded WAL growth it signals is not.

**Separately from the per-tree cadence, the scheduler runs two silo-wide ladders**, for the two conditions in which a pass has no per-tree cadence to set at all. Both start at this floor and double geometrically, and both are published as `orleans.lattice.wal.gc.scheduler_backoff`, tagged `cause`.

- **`cause="empty"`** - the tree registry was read successfully and holds no collectable tree. That is a correct observation of an idle silo rather than a fault, so this ladder relaxes all the way to [`WalGcInterval`](#walgcinterval): an empty host costs nothing, while one whose first tree is about to register still picks it up promptly.
- **`cause="faulted"`** - the registry could not be read at all. This ladder is capped far lower, at five minutes clamped into `[WalGcMinInterval, WalGcInterval]`, because the wait a faulted pass picks **is the operator's blindness window**: the scheduler has learned nothing, so it cannot notice the fault clearing until it next tries. Sharing the quiet ceiling made that window up to a full `WalGcInterval` - an hour at stock defaults - during which a silo that had already recovered was indistinguishable from one that was dead (issue #3064). The cap bounds recovery without retrying hard: the enumeration that failed is a full key-range scan across every registry shard, so retrying it at the floor forever is how a transient fault becomes a storm.

A pass that finds trees and schedules their ordinary per-tree cadences records `cause="scheduled"` at the floor instead, meaning no scheduler-wide backoff is in force. That arm is recorded on every healthy pass, so it is also what shows the series is deployed at all.

Either ladder resets to the floor on the next pass that finds work, and the **faulted** ladder additionally resets on any pass whose enumeration merely succeeded - including one that found nothing. A registry that answered "nothing here" has proved it can be read, which is the only thing that ladder measures. Pair the backoff series with `orleans.lattice.wal.gc.scheduler_consecutive_faults`, which reports the current fault streak and returns to a measured zero on the first success.

**When off:** a non-positive value, **or any value above `WalGcInterval`**, collapses the band to `WalGcInterval`, which reproduces the historical fixed-interval tick exactly. Both spellings are honoured; neither is a validation error.

**When an operator would turn it off:** if the responsive cadence is producing more storage traffic than the retention it buys is worth - typically a host with very many quiet trees whose logs never grow.

Like `WalGcInterval`, this is a **global** knob read from the default (unnamed) options once, when the scheduler starts; per-tree overrides do not apply.

### `WalGcStartupDelay`

Upper bound on the randomized delay before a silo's WAL garbage collector runs its **first** pass (default: 30 seconds). The scheduler draws a uniform offset in `[delay / 2, delay)`, so the first pass lands 15 to 30 seconds after start. The value is capped at [`WalGcInterval`](#walgcinterval), so a host never waits longer for its first pass than its own ceiling.

The floor of half a window keeps the first pass out of the silo's activation storm; the random component de-correlates silos so a rolling restart does not align every silo's fan-out into one I/O spike.

Before this existed the first pass was drawn from `[WalGcInterval / 2, WalGcInterval)` - 30 to 60 minutes at the shipped ceiling - which meant a freshly restarted silo did no WAL collection at all for up to an hour. On a box whose leaves cannot resume replay until the WAL prefix is actually trimmed, that hour is a cold start that never converges.

**Cost:** one fan-out earlier in the silo's life than before.

**When off:** `TimeSpan.Zero` (or any non-positive value) means no stagger at all and runs the first pass immediately, forfeiting both the activation-window guard and the de-correlation. To restore the **historical** deferral instead, set it equal to `WalGcInterval`: the draw is then `[interval / 2, interval)`, exactly as it was. These are two different settings and it is worth being deliberate about which one you want.

**When an operator would change it:** lengthen it on a silo whose activation storm is long enough that 15 seconds is still inside it; set it to `WalGcInterval` when the early first pass itself is the problem.

This is a **global** knob read from the default (unnamed) options when the scheduler starts.

### `WalRetention`

Optional wall-clock hard ceiling on WAL retention (default: `null`, disabled). When set, the WAL garbage collector trims entries whose HLC wall-clock is older than `now - WalRetention` regardless of consumer cursor position, bounding worst-case disk usage even when a registered consumer is hopelessly behind. The lagging consumer then "falls off the log" on its next read, surfacing the gap to the auto-bootstrap trigger (replication-side concern). The ceiling never overtakes a leaf materialiser, however (issue #4622): it stops at the partition's durable materialiser offset floor, a partition a leaf's block pin or override hold names admits nothing (issue #4641), and an uncovered leaf pin caps the ceiling at its frontier, so a leaf that never checkpoints or captures holds its partitions past the window. Watch `orleans.lattice.wal.gc.leaf_pin_hold_age` for that (see [Write-ahead log](wal.md)). When `null`, the GC predicate is purely `min(consumer cursors)`, and a lagging consumer pins the WAL until it catches up. Must be strictly greater than `TimeSpan.Zero` when set. The core options validator does not enforce that (the replication package's `LatticeReplicationOptions.WalRetention`, which is copied into this option when this one is unset, is validated): a zero or negative value puts the TTL ceiling at or after the current time, so the TTL clause then admits effectively every entry for trimming.

This option can be changed freely at any time. The new value takes effect on the next GC tick.

## Storage Provider Name

Lattice grains use the storage provider named `"lattice"` (exposed as `LatticeOptions.StorageProviderName`). The `AddLattice` extension method passes this name to your storage registration delegate. In advanced scenarios where you register storage directly, use this constant to ensure the provider name matches:

```csharp verify
siloBuilder.AddMemoryGrainStorage(LatticeOptions.StorageProviderName);
```

## Replication options

Cross-cluster replication is configured by the
`Orleans.Lattice.Replication` package, not by `LatticeOptions`. The
full options reference - including `ReplicatedTrees`, `ReplicationPeers`,
`ShipDoorbellEnabled`, the backoff triple, and the maintenance cadence
knobs - lives on `LatticeReplicationOptions` and is documented in
[Orleans.Lattice.Replication configuration](../lattice.replication/configuration.md#options-reference---latticereplicationoptions);
the shipper and maintenance drivers those knobs tune are described in
[Replication drivers](../lattice.replication/replication-drivers.md).
Peer membership in particular has its own resolution model (topology
seam vs. `ReplicationPeers` projection) covered in
[Peer configuration](../lattice.replication/replication-drivers.md#peer-configuration-topology-vs-replicationpeers).

`AddLatticeReplication` also supplies values for some options in this file:
it mirrors the replication-side `ReplogPartitions` (onto `WalPartitions`),
`WalMaxBatchEntries`, `WalMaxBatchBytes`, `WalMaxPendingBatches`,
`WalStorageProvider`, and `WalRetention` onto the tree's `LatticeOptions`,
but only when the replication-side value is set away from its own default and
the core value is still at the core default, so a direct `LatticeOptions`
override wins whenever it sets a value other than the core default (an override
that sets the core default itself cannot be told apart from no override, and
the replication-side value replaces it). See
[WAL and replog](../lattice.replication/configuration.md#wal-and-replog).

The replication receiver also consumes this file's WAL-saturation options
indirectly: with `AddLatticeReplication`, a receiver translates its local
WAL-saturation state (driven by `WalSaturationThrottledRatio` and the other
`WalSaturation*` knobs above) into sender backoff hints **by default**. The
receiver reads the signal under the tree name the batch carries, while the
signal is sampled under the id of the write-ahead log the tree's writes land
in, so on an aliased tree - after a resize, a shadow-cutover restore, a schema
remediation or an operator-set alias, whose log belongs to the physical copy -
the receiver never sees that saturation and sends no backoff hint (see
[Resolution and scope](wal-saturation-signal.md#resolution-and-scope)). That
mapping is tuned with the separate `WalSaturationReceiverFlowControlOptions`,
documented in
[Receiver flow control](../lattice.replication/receiver-flow-control.md#built-in-wal-saturation-policy).

## Materialised view options

Materialised views are configured per view name on a separate options type,
`LatticeViewOptions`, not on `LatticeOptions`. Set a per-view override with
`ConfigureLatticeView(viewName, ...)`. There is no no-name overload: each view
resolves its options by its view name, so a default for every view goes through
the standard options API as `siloBuilder.Services.ConfigureAll<LatticeViewOptions>(...)`
(a plain `Configure<LatticeViewOptions>(...)` reaches only the unnamed instance):

```csharp verify
siloBuilder.ConfigureLatticeView("adults", options =>
{
    options.BatchSize = 512;
    options.CoalesceWindow = TimeSpan.FromMilliseconds(100);
});
```

| Option | Type | Default | Meaning |
|--------|------|---------|---------|
| `BatchSize` | `int` | 256 | Maximum WAL entries read from each source partition per drain pass. Must be positive. |
| `CoalesceWindow` | `TimeSpan` | 50 ms | Period of the background drain timer. Must be greater than zero and at most `0xFFFFFFFE` milliseconds (about 49.7 days), the longest period a grain timer accepts. |
| `SourceIdentityBackstopInterval` | `TimeSpan` | 30 s | Safety-net interval after which the maintainer re-resolves its source tree's physical identity from the registry when no alias-change notification has arrived. In steady state the source binding is event-driven, so this backstop only covers a missed push. Must be greater than zero. |
| `AggregationFanout` | `int` | 1 | Aggregation views only: shards each group's accumulator into this many sub-accumulators hashed on the source key, merged at read. Must be at least 1. |
| `AggregationMaxGroupEntries` | `int` | 0 | Aggregation views only: when greater than zero, bounds each `Min` / `Max` / `SetUnion` group shard (approximate mode). 0 keeps every group exact. Must not be negative. |
| `MaxStagedTransactions` | `int` | 1024 | Maximum in-flight atomic-write transactions buffered before the backstop forces a rebuild. Must be at least 1. |
| `MaxStagedBytes` | `long` | 64 MiB | Maximum buffered prepared-entry payload before the backstop forces a rebuild. Must be at least 1. |
| `ReadHandleCacheTtl` | `TimeSpan` | 1 s | How long an `ILatticeView` handle caches the resolved live view tree id. Bounds the post-swap read-staleness window. A handle that itself rebuilt, reconciled or waited on a read-your-writes barrier drops its cached id, so its next read re-resolves. Must be greater than zero. |
| `OldGenerationReclaimGrace` | `TimeSpan` | 5 s | How long a swapped-out view tree is retained before it is deleted. Must exceed `ReadHandleCacheTtl`. |
| `CrossTreeReadinessTimeout` | `TimeSpan` | 5 s | Cross-tree atomic visibility only: how long a completed cross-tree batch waits for every present participant view before degrading to per-tree atomicity. Must be greater than zero. |
| `ReplicationMode` | `LatticeViewReplicationMode` | `DeriveLocally` | How the view tree is made available across clusters. `ShipView` requires the replication package. |
| `ShipViewProducerClusterId` | `string?` | `null` | Required only when `ShipView` replicates both source and view trees. The stable, case-sensitive replication cluster id of the single producer. When set it must be non-empty and `ReplicationMode` must be `ShipView` (enforced by the options validator); the replication topology guards also reject a value on a view whose source tree is not replicated. |
| `MaxLagBudget` | `long` | 0 | Maximum committed-but-unapplied source entries before the view is force-evicted (WAL unpinned and rebuilt). 0 disables eviction. Must not be negative. |
| `LagEvictionCooldown` | `TimeSpan` | 30 s | Minimum interval between two lag-budget evictions of the same view. A non-positive value falls back to the 30-second default. Has no effect when `MaxLagBudget` is 0. |
| `ObeySourceBackpressure` | `bool` | `true` | Whether the maintainer throttles its own drain when the source tree's WAL is under saturation back-pressure (smaller batch + deferred ticks). The maintainer reads the signal under the source tree id the view was declared with, while the signal is sampled under the id of the write-ahead log the source's writes land in, so on an aliased source tree (after a resize, a shadow-cutover restore, a schema remediation or an operator-set alias) it never sees back-pressure and drains at full rate (see [Resolution and scope](wal-saturation-signal.md#resolution-and-scope)). Set to `false` to always drain at full rate. |
| `ThrottledBatchRatio` | `double` | 0.5 | Fraction of `BatchSize` drained per pass while the source is `Throttled`. Must be within `[0, 1]` (enforced by the options validator); the effective batch is clamped to `[1, BatchSize]`. |
| `ThrottledPauseMs` | `int` | 50 | Milliseconds background drain ticks are skipped after a pass that saw a `Throttled` source. `<= 0` disables the deferral. |
| `SaturatedBatchSize` | `int` | 16 | Drip-feed batch drained per pass while the source is `Saturated`. Must be at least 1 (enforced by the options validator); the effective batch is clamped to `BatchSize`. |
| `SaturatedPauseMs` | `int` | 500 | Milliseconds background drain ticks are skipped after a pass that saw a `Saturated` source. `<= 0` disables the deferral. |
| `HistoryHybridFullValueWindow` | `TimeSpan` | 5 minutes | Durable history views under `HistoryRetentionMode.Hybrid` only: the maximum apply-time age of a revision for which full LWW value bytes are kept; an older revision (drained from a backlog or a catch-up replay) is shaped to metadata only. A non-positive value degrades hybrid to metadata-only. See [History views](history-views.md). |

See [Materialised views](materialised-views.md) for the full behaviour of each
option, including what registrations a view needs (`AddLattice` +
`AddLatticeViews`, the latter folding in `AddWalCursorRegistry`).

## Tag-index reconciliation options

The background sweep that keeps each tag index consistent with the trees it
covers is tuned on a separate options type, `LatticeTagIndexReconciliationOptions`,
which each index resolves by its index name. Set a
default for every index with `ConfigureLatticeTagIndexReconciliation(configure)`
and a per-index override with
`ConfigureLatticeTagIndexReconciliation(indexName, configure)`. The default form
applies through `ConfigureAll`, so, as with `ConfigureLattice`, register it before
any per-index override that should win over it:

| Option | Type | Default | Meaning |
|--------|------|---------|---------|
| `Enabled` | `bool` | `true` | Whether the scheduled background sweep runs for the index; `false` unregisters its schedule. The on-demand reconcile call is unaffected. |
| `Interval` | `TimeSpan` | 1 hour | Cadence between digest-gated sweeps. Must be positive (enforced by the options validator); a value below the 1-minute Orleans reminder minimum is clamped up to it. |
| `ChunkSize` | `int` | 16 | Covered trees processed per phase-timer tick, bounding the work one tick performs. Must be at least 1 (enforced by the options validator). |
| `ProbeOnly` | `bool` | `false` | Audit-only: the sweep probes and reports digest mismatches but never repairs them or advances the digest baseline. |

See [Background reconciliation](api.md#background-reconciliation) for how the
digest-gated sweep works.

## Retry policy options

`LatticeOptions.RetryPolicy` accepts any `ILatticeRetryPolicy`; the shipped
`BoundedExponentialRetryPolicy` is tuned by `BoundedExponentialRetryPolicyOptions`.
That type is not resolved through the options pattern.
`AddLatticeRetryPolicy(configure)` builds one policy from it at the moment of the
call and assigns that single instance to `RetryPolicy` for every tree, and
`new BoundedExponentialRetryPolicy(options)` builds one for you to assign
yourself. The values are captured when the policy is built, so later changes to
the options instance have no effect, and an out-of-range value throws
`ArgumentOutOfRangeException` from that call rather than at first use.

| Option | Type | Default | Meaning |
|--------|------|---------|---------|
| `MaxAttempts` | `int` | 4 | Total attempts, including the first. Must be at least 1. |
| `InitialDelay` | `TimeSpan` | 50 ms | Delay after the first failed attempt; each later delay doubles, up to `MaxDelay`. Must not be negative; `TimeSpan.Zero` retries without waiting. |
| `MaxDelay` | `TimeSpan` | 2 seconds | Upper bound on any single delay. Must be at least `InitialDelay`. |
| `RetryableExceptionClassifier` | `Func<Exception, bool>?` | `null` (every exception is retried) | When set, an exception the classifier rejects is rethrown immediately. A cancellation of the caller's token is never retried. |

The policy wraps only the single-key and range mutations - `SetAsync` (with and
without a TTL), `SetIfVersionAsync`, `GetOrSetAsync`, `DeleteAsync`,
`ApplyCrdtDeltaAsync`, `DeleteRangeAsync` and `DeleteRangeWherePredicateAsync`;
batch, atomic and bulk-load writes never enter it. It runs only for a mutation
made inside a `LatticeIdempotencyContext` scope - without one there is no retry,
whatever `RetryPolicy` holds - and when its budget is exhausted the original
failure is rethrown with its stack trace. Because `AddLatticeRetryPolicy` assigns
through `ConfigureAll`, a per-tree `ConfigureLattice(treeName, o => o.RetryPolicy = ...)`
override wins only when it is registered after `AddLatticeRetryPolicy` (see
[Per-tree overrides](#per-tree-overrides)). See [Retry policy](retry-policy.md)
for the full model.

## Compression dictionary training options

Compression has no `LatticeOptions` knobs (see the note at the top of this
page), but its opt-in auto-trained shared dictionary is tuned by
`CompressionDictionaryTrainingOptions`. Like the retry options, this type is not
resolved through the options pattern: `AddLatticeAutoTrainingCompressionDictionary(configure)`
on the service collection captures one silo-wide instance at the moment of the
call, validates it then - throwing `ArgumentOutOfRangeException` for a value
outside the ranges below - and registers a single provider built from it. The
replication package's `AddLatticeAutoSharedDictionary(configure)` takes the same
options and forces `Enabled` on.

| Option | Type | Default | Meaning |
|--------|------|---------|---------|
| `Enabled` | `bool` | `false` | Whether auto-training is active. While `false` the provider ignores observed payloads, trains nothing, resolves no dictionary id and emits no telemetry. |
| `MaxSampleCount` | `int` | 1024 | Reservoir cap in samples; the oldest sample is evicted to admit a new one. Must be at least 1. |
| `MaxReservoirBytes` | `long` | 8 MiB | Reservoir cap in total bytes; the oldest samples are evicted until the reservoir fits. Must be at least 1 and at least `MaxSampleBytes`. |
| `MaxSampleBytes` | `int` | 64 KiB | Largest payload admitted to the reservoir; a larger one is ignored rather than truncated. Must be at least 1. |
| `SamplingRate` | `double` | 1.0 | Probability that an observed payload is admitted. Must be in `[0, 1]`; `NaN` is rejected. |
| `DictionaryCapacityBytes` | `int` | 112 KiB | Largest trained dictionary; also caps the footprint of every retained version. Must be at least 1. |
| `MinSamplesToTrain` | `int` | 100 | Samples required before a training pass runs; a pass requested below it is skipped rather than throwing. Must be at least 1. |
| `MinTrainingInterval` | `TimeSpan` | 5 minutes | Minimum interval since the previous training attempt; a pass requested inside it is skipped. `TimeSpan.Zero` disables the cadence gate. Must not be negative. |
| `RetainedVersionCount` | `int` | 4 | Dictionary versions kept resolvable after a roll-over, including the current one. Must be at least 1. |
| `FirstDictionaryId` | `uint` | 1 | Id of the first trained dictionary; later versions count up from it. Must not be `0`, which is reserved for "no dictionary". |

See [Auto-trained dictionaries](compression.md#auto-trained-dictionaries) for how
sampling, training and roll-over behave.

## Per-call option types

`WalMoveOptions` is passed to each `ILatticeAdmin.ExecuteWalMoveAsync` call
rather than registered as silo configuration; a `null` argument uses
`WalMoveOptions.Default`.

| Option | Type | Default | Meaning |
|--------|------|---------|---------|
| `QuiesceLease` | `TimeSpan` | 30 seconds | How long the source partition stays fenced while the move copies its tail and flips the placement pin. The fence is held durably in the placement pin and renewed before every convergence re-quiesce, so it survives the loss of the fenced WAL grain; if the move coordinator dies, the next activation of the source releases the fence once this lease has passed, and the abandoned move can then no longer flip. A non-positive value uses the default. |
| `CopyPageSize` | `int` | 256 | Entries copied per page from source to target. A non-positive value uses the default. Each page is written to the target in appends of at most the target provider's `MaxAppendBatchEntries` (100 for Azure Table), so the page size never has to fit the target's batch cap. |
| `VerifyAfterCopy` | `bool` | `true` in `WalMoveOptions.Default` | Whether the move checks that the target tail matches the copied source range before flipping the pin. It is a plain `bool`, so `new WalMoveOptions { ... }` leaves it `false`; start from `WalMoveOptions.Default with { ... }` instead. With it off, a copy that cannot read the source up to its quiesced tail still aborts before the flip. |
| `MaxConcurrentPartitionMoves` | `int` | 1 | Partitions a batch move copies in parallel; ignored by the single-partition overload. A non-positive value uses the default. |

See [Moving a partition to another account](wal-storage-providers.md#moving-a-partition-to-another-account)
for the move itself.

## Full Example

```csharp verify
using Azure.Storage.Blobs;

var connectionString = "UseDevelopmentStorage=true";
var builder = WebApplication.CreateBuilder();

builder.UseOrleans(silo =>
{
    silo.UseLocalhostClustering();

    // Register Lattice with Azure Blob grain storage. The write-ahead log stays
    // in memory unless a durable WAL provider is registered as well - see
    // wal-storage-providers.md.
    silo.AddLattice((silo, name) =>
        silo.AddAzureBlobGrainStorage(name, options =>
        {
            options.BlobServiceClient = new BlobServiceClient(connectionString);
        }));

    // Global defaults
    silo.ConfigureLattice(o =>
    {
        o.KeysPageSize = 1024;
        o.TombstoneGracePeriod = TimeSpan.FromHours(12);
        o.SoftDeleteDuration = TimeSpan.FromHours(72);
    });

    // Per-tree: enable prefetch for a scan-heavy tree
    silo.ConfigureLattice("events", o =>
    {
        o.PrefetchKeysScan = true;
    });

    // Per-tree: disable compaction for an append-only tree
    silo.ConfigureLattice("audit-log", o =>
    {
        o.TombstoneGracePeriod = Timeout.InfiniteTimeSpan;
    });
});
```
