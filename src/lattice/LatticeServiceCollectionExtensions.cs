using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice;

/// <summary>
/// Extension methods for configuring Lattice on an Orleans silo.
/// </summary>
public static class LatticeServiceCollectionExtensions
{
    /// <summary>
    /// Adds Lattice to the silo and registers the grain storage provider
    /// that Lattice grains require. The <paramref name="configureStorage"/>
    /// delegate receives the <see cref="ISiloBuilder"/> and the provider
    /// name that must be used when registering storage.
    /// <para>
    /// Also registers the core write-ahead-log adapters
    /// (<see cref="ICommitLogReader"/>, <see cref="ICommitLogWriter"/>)
    /// and the in-memory <see cref="IWalStorageProvider"/> baseline so a
    /// single-cluster host gets a working commit-log pipeline with no
    /// extra wiring. Hosts that need a durable WAL backing store call
    /// <see cref="AddWalStorage"/> with a custom factory - or one of the
    /// package-level overloads that wraps it (for example
    /// <c>AddAzureTableWalStorage</c>) - either before or after
    /// <c>AddLattice</c>. The host-supplied factory wins regardless of
    /// order: <see cref="AddWalStorage"/> with a factory uses
    /// <c>Services.Replace</c> so it displaces the in-memory baseline
    /// rather than being silently dropped by the <c>TryAdd</c> path that
    /// installs the baseline. See <see cref="AddWalStorage"/> for the
    /// full registration-order contract.
    /// </para>
    /// <para>
    /// <b>The grain storage provider must enforce ETags on write.</b> A write
    /// that presents an ETag other than the stored row's current one must fail
    /// with <c>InconsistentStateException</c>. Lattice writes some grain state
    /// directly through the provider, bypassing <c>IPersistentState</c> and in
    /// one case from outside any grain, reading a row and
    /// writing it back with the ETag it read, and during membership changes it
    /// relies on the provider rejecting a stale duplicate activation's write.
    /// With a provider that accepts stale writes, an older checkpoint can
    /// overwrite a newer one while the write-ahead-log pin keeps the newer
    /// offset, so the log can be trimmed past entries a later rebuild needs.
    /// Orleans' memory, Azure Table, Azure Blob, Cosmos DB and ADO.NET providers
    /// all enforce ETags. Each silo checks this once as it becomes active and,
    /// by default, logs a warning when the provider does not; see
    /// <see cref="LatticeGrainStorageFencingOptions"/> and
    /// <see cref="ConfigureLatticeGrainStorageFencing"/>.
    /// </para>
    /// <para>Example:</para>
    /// <code>
    /// silo.AddLattice((silo, name) =&gt; silo.AddMemoryGrainStorage(name));
    /// </code>
    /// </summary>
    public static ISiloBuilder AddLattice(
        this ISiloBuilder builder,
        Action<ISiloBuilder, string> configureStorage)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configureStorage);

        // Register the GrainId TypeConverter before any grain storage is
        // configured below so Newtonsoft.Json (the default serialiser
        // backing AzureTableGrainStorage) can round-trip the
        // GrainId-keyed dictionaries the lattice persists (e.g.
        // InternalNodeState.ChildDigests). Without this, the first
        // grain reactivation against a non-empty Azure Tables grain-
        // state table throws JsonSerializationException. Idempotent.
        Internal.GrainIdTypeConverterRegistration.EnsureRegistered();

        configureStorage(builder, LatticeOptions.StorageProviderName);

        // Epic #6907 (#6909): time every grain-state call against the provider's
        // storage target, so estate load shedding can see a stalled or failing
        // grain-state account. The provider is host-owned and its client carries
        // no Lattice pipeline policy, so the decorator is the only seam there is.
        StoragePressureGrainStorage.Decorate(builder.Services);

        // Install the Lattice grain-storage serializer after the storage
        // provider is registered, so it displaces the Orleans JSON default
        // that a provider would otherwise be post-configured with. It writes
        // only the state types marked ILatticeBinaryPersistedState through
        // the Orleans binary serializer and delegates everything else to the
        // serializer registered before it, so no other state type changes
        // format. See LatticeGrainStorageSerializer for why the JSON path
        // cannot write a large leaf snapshot without exhausting the heap.
        builder.Services.AddLatticeGrainStorageSerializer();

        builder.Services.AddSingleton<IValidateOptions<LatticeOptions>, LatticeOptionsValidator>();
        builder.Services.AddSingleton<IValidateOptions<LatticeTagIndexReconciliationOptions>, LatticeTagIndexReconciliationOptionsValidator>();

        // Start-up check that the grain storage provider registered above
        // enforces ETags, which Lattice requires (see
        // LatticeGrainStorageFencingOptions). It runs once as the silo becomes
        // active; in Disabled mode it subscribes to nothing. TryAdd so a
        // repeated AddLattice call registers it once.
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IValidateOptions<LatticeGrainStorageFencingOptions>, LatticeGrainStorageFencingOptionsValidator>());
        // Also resolvable by type, so a leaf's live checkpoint advance can read the
        // verdict: it arms only on a provider the probe found fenced (epic #5605).
        if (!builder.Services.Any(static d => d.ServiceType == typeof(GrainStorageFencingCheck)))
        {
            builder.Services.AddSingleton<GrainStorageFencingCheck>();
            builder.Services.AddSingleton<ILifecycleParticipant<ISiloLifecycle>>(static sp => sp.GetRequiredService<GrainStorageFencingCheck>());
        }

        // The probe makes the provider reject a write on purpose, which providers
        // such as Azure Table storage log at Error; drop the records written on
        // the probe's own flow so a healthy start logs no Error (issue #5442).
        // The check reports every outcome of the probe itself.
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IPostConfigureOptions<LoggerFilterOptions>, GrainStorageFencingProbeLogFilter>());

        // Epic #5605: fence rejections are retried for as long as the silo's
        // response timeout lets the carrying call answer.
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<ILifecycleParticipant<ISiloLifecycle>, BPlusTree.Grains.WalFenceSeamRetryBudget>());
        builder.Services.AddSingleton<LatticeOptionsResolver>();
        // Per-silo storage-target identity (epic #6907): names the storage
        // account behind a WAL partition or the grain-state provider, so estate
        // load shedding can scope pressure and deferral per account.
        builder.Services.TryAddSingleton<StorageTargetResolver>();
        // Per-silo estate load governor (epic #6907): decides, per storage
        // target, whether background estate work may run now (the gate), and
        // takes the per-target storage-pressure verdicts (the input). One
        // instance serves both seams. Its instruments are registered here so the
        // deferred-work series are zero-primed from silo build.
        builder.Services.TryAddSingleton<EstateLoadGovernor>();
        builder.Services.TryAddSingleton<IEstateLoadGate>(static sp => sp.GetRequiredService<EstateLoadGovernor>());
        builder.Services.TryAddSingleton<IEstateLoadInput>(static sp => sp.GetRequiredService<EstateLoadGovernor>());
        EstateLoadGovernor.EnsureInstrumentsRegistered();
        // Per-silo estate load inputs (epic #6907, item #6911): every 5 s window
        // the evaluator judges each storage target's recorded pressure, and the
        // WAL partitions whose own acute saturation input crossed (noted by the
        // saturation sampler into the ledger), and reports each target to the
        // governor. Inert when estate load shedding is disabled.
        builder.Services.TryAddSingleton<BPlusTree.Grains.WalAcutePartitionLedger>();
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, EstateLoadInputEvaluator>());
        builder.Services.TryAddSingleton<BPlusTree.Grains.RowlessLeafQuarantine>();
        builder.Services.TryAddSingleton<BPlusTree.OpeningLeafWaiters>();
        builder.Services.TryAddSingleton(static _ => new BPlusTree.Grains.OpenedLeafDivisionQueue());
        builder.Services.AddOptions<Operations.LatticeOperationOptions>();
        builder.Services.TryAddSingleton<Operations.ILatticeOperationSiloLiveness, Operations.ClusterMembershipOperationSiloLiveness>();
        builder.Services.TryAddSingleton<Operations.LatticeOperationRunner>();
        builder.Services.AddSingleton<BPlusTree.Grains.TxRegistryReadCoalescer>();
        builder.Services.AddSingleton<BPlusTree.Grains.HistoryViewCatchUpCoalescer>();
        builder.Services.AddSingleton<MutationObserverDispatcher>();
        builder.Services.AddSingleton<TreeAliasObserverDispatcher>();
        builder.Services.AddSingleton<TreeLineageObserverDispatcher>();
        builder.Services.AddSingleton<ILatticeFallOffLogDetector, LatticeFallOffLogDetector>();

        // Storage-usage observable-gauge sink. Constructing the singleton
        // registers the byte-accurate storage gauges on the shared meter
        // (idempotent, process-wide); the per-tree aggregator pushes the
        // latest report here so a meter scrape never fans out to grains.
        builder.Services.AddSingleton<LatticeStorageUsageMetrics>();

        // Per-tree admission-control observable-gauge sink. Constructing the
        // singleton registers the admission gauges (live_keys, estimated_bytes,
        // over_advisory, utilization) on the shared meter (idempotent,
        // process-wide); the per-tree aggregator pushes the latest admission
        // sample here so a meter scrape never fans out to grains.
        builder.Services.AddSingleton<LatticeAdmissionMetrics>();

        // Resident leaf working-set gauges (issue #2788). Registered eagerly
        // here rather than from a DI singleton's constructor like the two sinks
        // above, because those register only when something first resolves them
        // and these must be present from silo build: a scrape taken before the
        // first leaf activation would otherwise show no series at all, which is
        // the absent-versus-zero ambiguity these gauges exist to remove. The
        // call is process-wide and idempotent.
        BPlusTree.Grains.LeafResidencyMetrics.EnsureRegistered();

        // Per-silo background poller that drives every registered tree's
        // storage-usage aggregator on a cadence so the gauges populate
        // without any caller invoking ILattice.GetStorageUsageAsync. Each
        // aggregator publishes to its own host silo's sink, so a tree's
        // series appears on exactly one silo and a cross-silo sum counts it
        // once; the sink's staleness horizon clears a migrated tree from the
        // old silo. Safe to run on every silo (redundant polls hit the
        // aggregator's cache).
        builder.Services.AddSingleton<IHostedService, LatticeStorageUsagePoller>();

        // Core WAL durability seams: in-memory provider as the singleton
        // default (hosts replace via AddWalStorage), commit-log writer
        // and reader, and a null-returning mode resolver. The replication
        // package replaces the resolver via services.Replace(...) so per-
        // tree mode resolution kicks in only when replication is added.
        builder.AddWalStorage();
        // Per-tree pinned WAL placement: the catalog turns the durable
        // per-partition provider keys (recorded in TreeRegistryEntry.WalPlacement)
        // back into live IWalStorageProvider instances at WAL shard activation.
        // The "default" key always resolves to the IWalStorageProvider baseline
        // registered just above; named keys are added through
        // AddLatticeWalStorageProvider. TryAdd so a host or downstream package
        // can supply an alternate catalog implementation.
        builder.Services.TryAddSingleton<IWalStorageProviderCatalog, WalStorageProviderCatalog>();
        builder.Services.TryAddSingleton<ICommitLogWriter, WalCommitLogWriter>();
        builder.Services.TryAddSingleton<ICommitLogReader, WalCommitLogReader>();
        // Per-silo writer drain: wire WalCommitLogWriter.DrainAsync into
        // the host's StopAsync stage so every parked admission caller is
        // released within bounded time of SIGTERM. Each silo process gets
        // its own hosted-service instance bound to its own writer singleton;
        // peer silos in the cluster drain independently with no cross-silo
        // coordination. The hosted service safely no-ops on hosts where
        // ICommitLogWriter is replaced with a non-WalCommitLogWriter
        // implementation (test doubles, future alternates).
        builder.Services.AddSingleton<IHostedService, BPlusTree.Grains.WalCommitLogWriterDrainer>();
        // Per-silo WAL saturation back-pressure surface: the signal
        // singleton backs the public IWalSaturationSignal (polling +
        // await-able gate), the observer dispatcher fans out per-
        // transition notifications to every registered
        // IWalSaturationObserver, and the sampler hosted-service
        // recomputes the per-tree classification on a fixed cadence
        // (LatticeOptions.WalSaturationSampleInterval, default 200 ms).
        // All three are zero-cost when no caller queries the signal
        // and no observer is registered - the sampler still runs but
        // its per-tick work is a small dictionary enumeration that
        // never reaches a grain.
        builder.Services.TryAddSingleton<BPlusTree.Grains.WalSaturationSignal>();
        builder.Services.TryAddSingleton<IWalSaturationSignal>(sp => sp.GetRequiredService<BPlusTree.Grains.WalSaturationSignal>());
        builder.Services.TryAddSingleton<BPlusTree.Grains.WalSaturationObserverDispatcher>();
        // Per-silo census of the WAL retention pins held by snapshot cursors,
        // and the source of the orleans.lattice.snapshot.pins observable gauge.
        // Resolved lazily by the cursor grain and eagerly by the WAL GC
        // scheduler (a hosted service), so the gauge is registered on the meter
        // from silo start rather than only once a snapshot cursor is first
        // opened. The cursor registry is resolved optionally: without one the
        // census still reports the pins it was told about, it simply cannot
        // re-derive them.
        builder.Services.TryAddSingleton(sp => new BPlusTree.Grains.SnapshotPinCensus(
            sp.GetService<IWalCursorRegistry>()));
        // Per-silo census of how many leaf-snapshot captures run at once, and
        // the source of the
        // orleans.lattice.leaf.snapshot.capture.concurrency_peak observable
        // gauge (issue #2696). Registered eagerly here rather than on first
        // capture: a gauge that materialises on first use reports nothing on a
        // silo that has never captured, so its absence would mean "no detector"
        // precisely when the operator needs it to mean "measured none". The
        // census itself is a process-wide static, because the value is a maximum
        // across every leaf on the silo and a split instance would hold only a
        // partial maximum.
        BPlusTree.Grains.LeafSnapshotCaptureConcurrencyCensus.EnsureGaugeRegistered();
        // Per-silo bound on concurrent retained-byte WAL usage scans (issue
        // #6017), enforced by the WAL partition grain where the scan runs. A DI
        // singleton rather than a static, so each silo of an in-process test
        // cluster holds its own bound; the in-flight gauge is registered here so
        // its zero is evidential from silo build.
        builder.Services.TryAddSingleton<BPlusTree.Grains.WalUsageScanLimiter>();
        BPlusTree.Grains.WalUsageScanLimiter.EnsureGaugeRegistered();
        // Always-on in-memory consumer-cursor registry. The WAL is integral to
        // every Lattice deployment, so the registry that the saturation sampler
        // reads to compute materialiser drain lag must never be silently absent:
        // a missing registry would turn the drain-lag back-pressure input off
        // without any signal. We register the process-local
        // InMemoryWalCursorRegistry here as a guaranteed fallback so the sampler
        // can take a hard dependency on IWalCursorRegistry. Hosts that opt into
        // a materialiser/replication stack call AddWalCursorRegistry, which
        // layers in the leaf cursor reporter (and may replace this default with
        // a host-supplied factory); core-only hosts still get a live registry
        // that reports a null frontier (no reporters) - correctly yielding zero
        // drain lag rather than a disabled signal. TryAdd so a downstream
        // package or host registration still wins.
        builder.Services.TryAddSingleton<IWalCursorRegistry, InMemoryWalCursorRegistry>();
        // Always-on leaf cursor reporting. Registering the registry alone is not
        // enough: the registry is the container, and the leaf cursor reporter is
        // the producer that publishes each leaf's applied checkpoint frontier
        // into it. Without a reporter the registry stays empty, GetMinCursorAsync
        // returns null, and the sampler's drain-lag input reads zero forever -
        // the same silent-off failure mode one layer down. We register the
        // lightweight InMemoryLeafCursorReporter here so every leaf reports its
        // in-memory cursor by default and drain-lag back-pressure is live for
        // every write workload. It does only the cheap in-memory work; the
        // durable cross-restart pin store (real write amplification) stays
        // opt-in, layered in by AddWalCursorRegistry, which Replaces this
        // default with the durable-pin-aware LeafCursorReporter. TryAdd so an
        // opt-in registration still wins.
        builder.Services.TryAddSingleton<BPlusTree.Grains.ILeafCursorReporter, BPlusTree.Grains.InMemoryLeafCursorReporter>();
        builder.Services.AddSingleton<IHostedService, BPlusTree.Grains.WalSaturationSampler>();
        // WAL byte-budget encoder: the canonical Orleans-binary
        // implementation produces the exact serialised bytes for each
        // captured WalRecord, so WalShardGrain pays one encode per
        // append and hands the same bytes straight to the configured
        // IWalStorageProvider via AppendEncodedBatchAsync. Singleton-
        // scoped so the underlying codec stays hot.
        builder.Services.TryAddSingleton<IWalRecordEncoder, OrleansBinaryWalRecordEncoder>();
        // Issue #4586: a replicated tree's WAL partitions advance their clock
        // floor only while every active silo advertises the floor capability.
        builder.Services.TryAddSingleton<IWalClockFloorGate, ClusterManifestWalClockFloorGate>();
        // Epic #5605: leaves claim append epochs and stamp WAL appends only while
        // every active silo advertises the append-fence capability.
        builder.Services.TryAddSingleton<IWalAppendFenceGate, ClusterManifestWalAppendFenceGate>();
        // Issue #6903: a shard root of a tree re-created after a purge refuses an
        // unstamped routed call only while every active silo stamps the incarnation.
        builder.Services.TryAddSingleton<IRoutedIncarnationGate, ClusterManifestRoutedIncarnationGate>();
        // Issue #4615: a tree reaps tombstones on the grace period alone unless
        // a replicating host bounds the reap on its replication frontier.
        builder.Services.TryAddSingleton<ITombstoneReapGate, UngatedTombstoneReapGate>();
        builder.Services.TryAddSingleton<ILatticeMergeModeResolver, DefaultLatticeMergeModeResolver>();
        // Membership seam: default to the anonymous-resolving no-op so a
        // consumer of ILatticeMembershipContext (for example the later
        // access-gate) always resolves an instance. AddLatticeMembership
        // replaces this with the real credential-resolving implementation.
        builder.Services.TryAddSingleton<ILatticeMembershipContext, NullLatticeMembershipContext>();
        // Access-gate seam: default to the allow-all no-op so the data-plane
        // choke point always resolves a gate and behaviour is byte-for-byte
        // unchanged until an auth add-on registers a real, policy-evaluating
        // gate. The null gate returns a cached, synchronously-completed allow
        // decision, so an unregistered gate adds no per-call allocation.
        builder.Services.TryAddSingleton<ILatticeAccessGate, NullLatticeAccessGate>();
        // Tenant-administration capability seam: the single core choke point that
        // resolves the platform-operator vs delegated-per-tenant-admin distinction
        // (a scope over the existing Admin capability) against the registered gate.
        // Stateless over ILatticeAccessGate, so a singleton is safe and cheap; with
        // the default null gate every check short-circuits to allow, so registering
        // it changes no behaviour until a real gate is present.
        builder.Services.TryAddSingleton<LatticeTenantAdminAuthorizer>();
        // Write-path value interceptor seam: default to the always-accept no-op
        // so the data-plane choke point always resolves an interceptor and the
        // write path is byte-for-byte unchanged until a companion package (for
        // example a schema-enforcement add-on) registers a real, value-evaluating
        // interceptor. The null interceptor returns a cached, synchronously-
        // completed accept decision and is detected by reference at the choke
        // point, so an unregistered interceptor adds no per-call allocation.
        builder.Services.TryAddSingleton<ILatticeWriteInterceptor, NullLatticeWriteInterceptor>();
        // Read-path value-decoder seam: default to the never-active no-op so
        // the client-facing read boundary (point read / range scan / cursor
        // page) always resolves a decoder. The null decoder's IsActive is
        // always false, so the read-boundary wiring caches an inactive flag per
        // activation and never calls DecodeAsync - the default read path is
        // byte-for-byte identical and adds no per-read allocation. A schema /
        // versioning add-on replaces this with a real, envelope-stripping
        // decoder.
        builder.Services.TryAddSingleton<ILatticeValueDecoder, NullLatticeValueDecoder>();
        // CRDT post-merge observer seam: default to the accept-all no-op so the
        // leaf-grain post-merge wiring always resolves an observer. The null
        // observer returns a cached, synchronously-completed accept outcome, so
        // the default merge path is byte-for-byte unchanged and allocation-free.
        // A schema / versioning add-on replaces this with a real, validating /
        // normalising observer.
        builder.Services.TryAddSingleton<ILatticeMergeObserver, NullLatticeMergeObserver>();
        // Merge / apply-path envelope codec seam: default to the never-active no-op
        // so the leaf-grain merge and CRDT-apply wiring always resolves a codec. The
        // null codec's IsActive is always false, so the wiring caches an inactive
        // flag per activation and never reads a version or strips a delta - the
        // default fold path stays byte-for-byte identical with no per-fold
        // allocation. A schema / versioning add-on replaces this with a real,
        // envelope-aware codec that reports the stamped version (for the post-merge
        // observer's per-record upcaster dispatch) and strips the version envelope
        // from a durable CRDT delta before it is folded.
        builder.Services.TryAddSingleton<ILatticeEnvelopeCodec, NullLatticeEnvelopeCodec>();
        // Multi-tenancy seams (opt-in): default to the pass-through no-ops so a
        // cluster with no tenancy add-on resolves the reserved 'default' tenant,
        // admits every operation, and enumerates every tree unchanged - core is
        // byte-for-byte identical with no per-operation cost. The null resolver
        // returns a cached, synchronously-completed default-tenant result; the
        // null admission controller and enumeration filter both report
        // IsActive == false so a tenant-aware choke point caches the inactive
        // flag and never calls into them. The tenancy package replaces these
        // with the real context-reading / quota-evaluating / tenant-pruning
        // implementations.
        builder.Services.TryAddSingleton<ITenantContextResolver, NullTenantContextResolver>();
        builder.Services.TryAddSingleton<ITenantAdmissionController, NullTenantAdmissionController>();
        builder.Services.TryAddSingleton<ITenantEnumerationFilter, NullTenantEnumerationFilter>();
        // Per-tenant region-standing seam (opt-in): default to the no-op resolver
        // that reports IsActive == false, so a region-discovery surface never calls
        // it and advertises the full routing topology exactly as before. The tenancy
        // package replaces it with the registry-backed resolver that reports a
        // tenant's allowed and resident regions.
        builder.Services.TryAddSingleton<ITenantRegionVisibilityResolver, NullTenantRegionVisibilityResolver>();
        // Physical tree-placement seam (opt-in): default to the pass-through no-op
        // so a cluster with no tenancy add-on seeds every tree with the baseline WAL
        // placement (the catalog's default provider key, no override) - byte-for-byte
        // identical to pre-placement behaviour with no per-registration cost. The
        // null resolver resolves synchronously and allocation-free. The tenancy
        // package replaces it with the resolver that pins a tenant's trees to the
        // dedicated WAL provider named on the tenant's placement binding.
        builder.Services.TryAddSingleton<ITreePlacementResolver, NullTreePlacementResolver>();
        builder.Services.TryAddSingleton<ITreeOwnershipGuard>(NullTreeOwnershipGuard.Instance);
        // CRDT shape registry: every closed-shape mode (the twelve merge
        // modes other than OrMap, see the CrdtShapeRegistry constructor) is
        // pre-populated on construction so no host registration is required
        // for them. Generic OrMap descriptors are installed per tree via
        // AddOrMapShape.
        builder.Services.TryAddSingleton<CrdtShapeRegistry>();
        // Single-cluster default for the per-tree origin-cluster-id resolver.
        // Returns string.Empty for every tree so the WAL writer stamps an
        // empty OriginClusterId on locally-authored records. The replication
        // package replaces this with ConfiguredLatticeOriginClusterIdResolver
        // (reads LatticeReplicationOptions.ClusterId) via services.Replace(...).
        builder.Services.TryAddSingleton<ILatticeOriginClusterIdResolver, DefaultLatticeOriginClusterIdResolver>();
        // Single-cluster default for the replication-configuration seam. Reports
        // "replication disabled", an empty local replica id, and a null merge
        // mode for every tree, so core features (e.g. the tag index) use their
        // single-writer path. The replication package replaces this with
        // ConfiguredLatticeReplicationContext (backed by the replication
        // options) via the same remove-Default-then-TryAdd swap it uses for the
        // merge-mode and origin-cluster-id resolvers.
        builder.Services.TryAddSingleton<ILatticeReplicationContext, DefaultLatticeReplicationContext>();
        // Tag-index factory. Captures the replication-configuration seam so an
        // injected tag index derives its membership mode and replica id from
        // server config instead of per-call parameters; the TagIndex extension
        // methods remain the single-cluster (last-writer-wins) convenience path.
        builder.Services.TryAddSingleton<ILatticeTagIndexFactory, DefaultLatticeTagIndexFactory>();
        // Prompt tag-index reconcile trigger. Fired by the operations that swap a
        // tree's physical identity (shadow-cutover restore, resize, reshard) so an
        // index covering the swapped tree converges to the restored / rebuilt
        // subject state without waiting for the next scheduled reconcile sweep.
        builder.Services.TryAddSingleton<ITagIndexReconcileTrigger, TagIndexReconcileTrigger>();

        // In-library shutdown log demotion. During the host deactivation
        // window the Orleans runtime emits a Warning per in-flight grain
        // call from two transport tear-down categories ("Orleans.Messaging"
        // and the placement service) - the silo is refusing application
        // messages and cannot create local activations because the
        // placement directory is being torn down. That is expected
        // shutdown back-pressure, not a fault, but at steady-state log
        // verbosity it floods the silo log on every clean stop. The filter
        // below demotes ONLY those two categories' Warning-level records to
        // suppressed, and ONLY while IHostApplicationLifetime.ApplicationStopping
        // is signalled; on a healthy host the categories keep their Warning
        // floor untouched, and Error/Critical always survive even during
        // shutdown. The mechanism is a dynamic MEL LoggerFilterRule rather
        // than an IGrainCallFilter because the offending records originate
        // in the Orleans runtime's own logging, not in the grain-call
        // pipeline, so a call filter could never intercept them. The filter
        // instance resolves the lifetime lazily at first log-time (never at
        // logging-options build time) so it cannot perturb host startup.
        builder.Services.TryAddSingleton<LatticeShutdownLogFilter>();

        // Errors are deliberately not demoted above, so the calls behind them
        // must not be sent: once a grain type is proven withdrawn cluster-wide
        // during a stop, leaves and the pin reporter skip calls to it rather
        // than flood the log with placement errors (issue #5100).
        builder.Services.TryAddSingleton<BPlusTree.Grains.SiloStopRoutingLatch>();
        builder.Services.AddOptions<LoggerFilterOptions>()
            .Configure<LatticeShutdownLogFilter>(static (options, filter) =>
            {
                foreach (var category in LatticeShutdownLogFilter.DemotedCategories)
                {
                    // logLevel:Warning sets the per-category floor so the
                    // categories behave as on a healthy host (Warning+
                    // visible); the filter predicate additionally suppresses
                    // the Warning level once the host is stopping.
                    options.Rules.Add(new LoggerFilterRule(
                        providerName: null,
                        categoryName: category,
                        logLevel: LogLevel.Warning,
                        filter: (provider, cat, level) => filter.ShouldEmit(cat, level)));
                }
            });
        return builder;
    }

    /// <summary>
    /// Configures global <see cref="LatticeOptions"/> that apply to all trees
    /// unless a per-tree override is registered.
    /// </summary>
    public static ISiloBuilder ConfigureLattice(
        this ISiloBuilder builder,
        Action<LatticeOptions> configure)
    {
        builder.Services.ConfigureAll(configure);
        return builder;
    }

    /// <summary>
    /// Configures <see cref="LatticeOptions"/> for a specific tree identified
    /// by <paramref name="treeName"/>. These settings override the global defaults
    /// for that tree only.
    /// </summary>
    public static ISiloBuilder ConfigureLattice(
        this ISiloBuilder builder,
        string treeName,
        Action<LatticeOptions> configure)
    {
        builder.Services.Configure(treeName, configure);
        return builder;
    }

    /// <summary>
    /// Configures the start-up check that the grain storage provider registered
    /// by <see cref="AddLattice"/> enforces ETags on write. See
    /// <see cref="LatticeGrainStorageFencingOptions"/>.
    /// </summary>
    /// <param name="builder">The silo builder.</param>
    /// <param name="configure">Configures the check.</param>
    /// <returns>The same <paramref name="builder"/>.</returns>
    public static ISiloBuilder ConfigureLatticeGrainStorageFencing(
        this ISiloBuilder builder,
        Action<LatticeGrainStorageFencingOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);
        builder.Services.Configure(configure);
        return builder;
    }

    /// <summary>
    /// Configures global <see cref="LatticeTagIndexReconciliationOptions"/> that
    /// apply to every tag index unless a per-index override is registered.
    /// </summary>
    public static ISiloBuilder ConfigureLatticeTagIndexReconciliation(
        this ISiloBuilder builder,
        Action<LatticeTagIndexReconciliationOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);
        builder.Services.ConfigureAll(configure);
        return builder;
    }

    /// <summary>
    /// Configures <see cref="LatticeTagIndexReconciliationOptions"/> for a
    /// specific tag index identified by <paramref name="indexName"/>. These
    /// settings override the global defaults for that index only.
    /// </summary>
    public static ISiloBuilder ConfigureLatticeTagIndexReconciliation(
        this ISiloBuilder builder,
        string indexName,
        Action<LatticeTagIndexReconciliationOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(indexName);
        ArgumentNullException.ThrowIfNull(configure);
        builder.Services.Configure(indexName, configure);
        return builder;
    }

    /// <summary>
    /// Registers an <see cref="IWalStorageProvider"/> on the silo. When
    /// <paramref name="factory"/> is supplied it is invoked once at
    /// resolution time; otherwise the in-memory default
    /// (<see cref="InMemoryWalStorageProvider"/>) is registered. This is
    /// the core-side seam consumed by single-cluster deployments under
    /// the WAL-as-sole-commit-point flip; the replication package builds
    /// on top of this registration via
    /// <see cref="LatticeOptions.WalStorageProvider"/> for per-tree
    /// configurability.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Registration semantics differ by overload, and the difference is
    /// load-bearing because <see cref="AddLattice"/> self-registers the
    /// in-memory baseline via the no-factory overload as part of its
    /// own setup:
    /// </para>
    /// <list type="bullet">
    /// <item><description>
    /// <b>No-factory baseline</b> (<c>AddWalStorage()</c>): registered via
    /// <c>TryAddSingleton</c>. First registration wins, so a host (or a
    /// downstream package) that has already registered a real provider
    /// keeps it - the baseline never displaces an explicit choice.
    /// </description></item>
    /// <item><description>
    /// <b>Host-supplied factory</b> (<c>AddWalStorage(factory)</c>):
    /// registered via <c>Services.Replace(...)</c>. Supplying a factory
    /// is unambiguous host intent to override; the call therefore wins
    /// regardless of whether <see cref="AddLattice"/> (or any other
    /// downstream extension that wraps <c>AddWalStorage</c>) has already
    /// installed the in-memory baseline.
    /// </description></item>
    /// </list>
    /// <para>
    /// Net effect: the host's choice of WAL provider is order-independent
    /// with respect to <see cref="AddLattice"/>. <c>AddWalStorage(factory)</c>
    /// and the package-level overloads that build on it
    /// (e.g. <c>AddAzureTableWalStorage</c>) may be called before or
    /// after <see cref="AddLattice"/> and the durable provider survives.
    /// Calling <c>AddWalStorage(factory)</c> multiple times follows
    /// last-call-wins.
    /// </para>
    /// </remarks>
    public static ISiloBuilder AddWalStorage(
        this ISiloBuilder builder,
        Func<IServiceProvider, IWalStorageProvider>? factory = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (factory is null)
        {
            // Baseline registration: first-wins so AddLattice's self-call
            // never stomps a real provider that a host registered earlier
            // in the builder.
            builder.Services.TryAddSingleton<IWalStorageProvider, InMemoryWalStorageProvider>();
        }
        else
        {
            // Explicit host intent: replace whatever is there (the in-memory
            // baseline installed by AddLattice, a sibling package's earlier
            // registration, or nothing) with the supplied factory. Using
            // Replace rather than TryAdd makes the host's choice
            // order-independent with respect to AddLattice; using TryAdd
            // here would silently drop the host's factory when AddLattice
            // had already installed the baseline, which is the bug this
            // overload exists to prevent.
            builder.Services.Replace(ServiceDescriptor.Singleton<IWalStorageProvider>(factory));
        }
        return builder;
    }

    /// <summary>
    /// Registers a named <see cref="IWalStorageProvider"/> in the silo's
    /// <see cref="IWalStorageProviderCatalog"/> under <paramref name="key"/>, so
    /// a tree's WAL partitions can be pinned to it (and moved to it through the
    /// <see cref="ILatticeAdmin"/> move surface) by referencing the key. This is
    /// the safe, multi-account fan-out seam: register one provider per storage
    /// backend (for example one Azure Table account each) under distinct keys,
    /// then place a hot tree's partitions across them to exceed a single
    /// account's throughput ceiling.
    /// <para>
    /// <b>Cluster contract.</b> Every silo in the cluster must register an
    /// identical set of keys. A partition pinned to a key that a given silo did
    /// not register fails closed on that silo (see
    /// <see cref="LatticeWalProviderMissingException"/>) rather than silently
    /// re-routing to the baseline provider.
    /// </para>
    /// <para>
    /// The reserved key <see cref="IWalStorageProviderCatalog.DefaultProviderKey"/>
    /// names the baseline provider registered through <see cref="AddWalStorage"/>
    /// and cannot be registered here. Registering the same key twice follows
    /// last-call-wins.
    /// </para>
    /// </summary>
    /// <param name="builder">The silo builder.</param>
    /// <param name="key">The catalog key. Must not be <see cref="IWalStorageProviderCatalog.DefaultProviderKey"/>.</param>
    /// <param name="factory">Factory producing the provider for this key.</param>
    public static ISiloBuilder AddLatticeWalStorageProvider(
        this ISiloBuilder builder,
        string key,
        Func<IServiceProvider, IWalStorageProvider> factory)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(factory);
        if (string.Equals(key, IWalStorageProviderCatalog.DefaultProviderKey, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"'{IWalStorageProviderCatalog.DefaultProviderKey}' is reserved for the baseline provider registered through AddWalStorage; choose a different key.",
                nameof(key));
        }

        // Keyed singleton resolved lazily by the catalog on first use; last-call
        // -wins via Replace so re-registering a key swaps the factory.
        builder.Services.Replace(ServiceDescriptor.KeyedSingleton<IWalStorageProvider>(key, (sp, _) => factory(sp)));
        // Marker enumerated by the catalog to learn its key set. One per key;
        // de-duplicated by the catalog's HashSet so a re-registration is benign.
        builder.Services.AddSingleton(new WalStorageProviderRegistration(key));
        return builder;
    }

    /// <summary>
    /// Registers the WAL consumer-cursor registry on the silo. Single-cluster
    /// deployments need the registry so the leaf-as-materialiser cursor
    /// can pin the per-shard WAL GC against the leaf's durably-applied
    /// frontier. The default <see cref="InMemoryWalCursorRegistry"/> is
    /// process-local and is wiped on restart; the durability backstop for that
    /// is the cluster-wide <c>IWalMaterialiserPinGrain</c> (persisted through
    /// the configured grain storage), which the WAL GC consults so it never
    /// trims past a leaf's durable checkpoint for a leaf that has not yet
    /// re-activated and re-reported after a restart. Forward consumers (for
    /// example the replication shipper) still re-report their own
    /// durably-persisted cursors on restart, and the fall-off-log seam handles
    /// any genuine retention gap. The default <see cref="InMemoryWalCursorRegistry"/>
    /// is already registered by <see cref="AddLattice"/> as an always-on
    /// fallback, so calling this without a <paramref name="factory"/> only adds
    /// the leaf reporter and tailing subscriber. A host-supplied
    /// <paramref name="factory"/> takes precedence over that core default
    /// (registered via <c>Replace</c>); a repeated default call is a no-op.
    /// </summary>
    public static ISiloBuilder AddWalCursorRegistry(
        this ISiloBuilder builder,
        Func<IServiceProvider, IWalCursorRegistry>? factory = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (factory is null)
        {
            builder.Services.TryAddSingleton<IWalCursorRegistry, InMemoryWalCursorRegistry>();
        }
        else
        {
            // Replace (not TryAdd) so a host-supplied factory wins even though
            // AddLattice has already registered the in-memory default - TryAdd
            // would silently drop the host's registry.
            builder.Services.Replace(ServiceDescriptor.Singleton<IWalCursorRegistry>(factory));
        }

        // Opting into the cursor registry implies opting into the durable
        // leaf-as-materialiser cursor reporting: upgrade the always-on
        // lightweight InMemoryLeafCursorReporter (registered by AddLattice)
        // to the durable-pin-aware LeafCursorReporter so BPlusLeafGrain
        // .CursorRegistry not only reports its applied frontier in-memory but
        // also mirrors it into the sharded cluster-wide IWalMaterialiserPinGrain
        // store, pinning the WAL GC trim floor across restarts. We drop only
        // the core in-memory default and then TryAdd the durable reporter: a
        // host that registered its own custom ILeafCursorReporter (in either
        // order) keeps it - matching the extensibility contract that
        // AddWalCursorRegistry never clobbers a host-supplied reporter - and a
        // host that never opts in keeps the lightweight in-memory default with
        // its drain-lag signal still live.
        var coreDefaultReporter = builder.Services.FirstOrDefault(d =>
            d.ServiceType == typeof(ILeafCursorReporter) &&
            d.ImplementationType == typeof(InMemoryLeafCursorReporter));
        if (coreDefaultReporter is not null)
        {
            builder.Services.Remove(coreDefaultReporter);
        }

        // Inject the keyed durable grain-storage provider so the reporter can
        // fall back to a direct-store pin write when its IWalMaterialiserPinGrain
        // call is rejected during full-silo graceful shutdown (issue #1464). The
        // provider is resolved as an optional keyed service: a host without the
        // "lattice" storage provider (a pre-WAL / bare-IServiceProvider setup)
        // simply gets null and the reporter degrades to its prior swallow-and-log
        // behaviour. TryAdd still lets a host-supplied reporter win.
        // The stop-routing latch lets the reporter stop sending pin writes once
        // the pin grain type is withdrawn cluster-wide during a stop, writing
        // them straight to storage instead (issue #5100).
        builder.Services.TryAddSingleton<BPlusTree.Grains.SiloStopRoutingLatch>();
        builder.Services.TryAddSingleton<ILeafCursorReporter>(sp =>
            new LeafCursorReporter(
                sp.GetRequiredService<IWalCursorRegistry>(),
                sp.GetService<IGrainFactory>(),
                sp.GetService<IOptionsMonitor<LatticeOptions>>(),
                sp.GetService<ILogger<LeafCursorReporter>>(),
                sp.GetKeyedService<Orleans.Storage.IGrainStorage>(LatticeOptions.StorageProviderName),
                optionsResolver: sp.GetService<LatticeOptionsResolver>(),
                stopLatch: sp.GetService<BPlusTree.Grains.SiloStopRoutingLatch>()));

        // Flush durable materialiser-pin advances the reporter's debounce
        // coalesced but never wrote, at silo stop, after grain deactivation and
        // before storage teardown (issue #3509).
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<ILifecycleParticipant<ISiloLifecycle>, BPlusTree.Grains.LeafCursorReporterShutdownFlushParticipant>());

        // Reusable per-shard WAL tailing loop shared by every log consumer
        // (materialised views, the replication producer, future change-feed /
        // audit sinks). It depends on both the commit-log reader (registered by
        // AddLattice) and the cursor registry registered just above, so it is
        // wired here - where the registry is guaranteed present - rather than in
        // AddLattice, which a core-only host may call without a cursor registry.
        builder.Services.TryAddSingleton<Orleans.Lattice.Wal.IWalSubscriber, Orleans.Lattice.Wal.WalLogSubscriber>();
        return builder;
    }

    /// <summary>
    /// Registers the WAL garbage collector on the silo. The GC consumes the
    /// <see cref="IWalCursorRegistry"/> and the <see cref="IWalStorageProvider"/>
    /// registered above, plus <see cref="LatticeOptions.WalRetention"/> as an
    /// optional wall-clock hard ceiling, and trims per-shard WAL partitions
    /// to the safe trim point. Hosts decide when to run a GC pass: a hosted
    /// background service, an Orleans reminder, or an admin-triggered call.
    /// Idempotent: a host-supplied registration via <paramref name="factory"/>
    /// takes precedence and a second call is a no-op.
    /// </summary>
    public static ISiloBuilder AddLatticeWalGc(
        this ISiloBuilder builder,
        Func<IServiceProvider, ILatticeWalGc>? factory = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (factory is null)
        {
            builder.Services.TryAddSingleton<ILatticeWalGc, LatticeWalGc>();
        }
        else
        {
            builder.Services.TryAddSingleton<ILatticeWalGc>(factory);
        }

        // Per-silo background scheduler that drives the WAL GC for every
        // registered tree on the LatticeOptions.WalGcInterval cadence so
        // a durable-WAL host gets bounded retention out of the box,
        // independent of the replication package. Enabled by default
        // (WalGcInterval defaults to 1 hour); the scheduler short-circuits
        // at start only when a host sets WalGcInterval to TimeSpan.Zero or
        // another non-positive value. TryAddEnumerable keeps a single
        // registration even though AddLatticeWalGc, the WAL storage
        // provider registrations, and the replication package all call
        // this method.
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, LatticeWalGcScheduler>());

        // Sweeps the WAL append fence's rows that a clear on an older-build silo
        // left behind (#5634), once per tree per interval across the cluster.
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, BPlusTree.Grains.WalAppendFenceSweeper>());

        // The orphan-pin sweep runs once per tree for the whole cluster on a
        // tree-keyed coordinator grain (issue #5097). The grain borrows this
        // silo's scheduler instance to run it, so the runner resolves the hosted
        // singleton rather than constructing a second scheduler.
        builder.Services.TryAddSingleton<IWalOrphanPinSweepCoordinator, WalOrphanPinSweepCoordinator>();
        builder.Services.TryAddSingleton<IWalOrphanPinSweepRunner>(
            sp => sp.GetServices<IHostedService>().OfType<LatticeWalGcScheduler>().First());
        return builder;
    }

    /// <summary>
    /// Configures the shipped <see cref="BoundedExponentialRetryPolicy"/>
    /// as the global <see cref="LatticeOptions.RetryPolicy"/> for every
    /// tree on the silo. The policy is constructed once from the
    /// populated <see cref="BoundedExponentialRetryPolicyOptions"/>
    /// instance and assigned to <see cref="LatticeOptions.RetryPolicy"/>
    /// via <c>ConfigureAll</c>. Hosts that want a per-tree policy
    /// (different budgets for different trees) skip this convenience
    /// and use <c>ConfigureLattice("tree", o =&gt; o.RetryPolicy = ...)</c>
    /// directly.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The retry policy only takes effect when the caller has also
    /// entered a <see cref="LatticeIdempotencyContext"/> scope so the
    /// retried mutation re-stamps the same
    /// <see cref="Orleans.Lattice.Primitives.LwwValue{T}.Timestamp"/> and collapses through the
    /// existing dedup paths. Authoring cluster identity is stamped
    /// independently by the silo via
    /// <see cref="LatticeOriginContext"/> /
    /// <see cref="ILatticeOriginClusterIdResolver"/> and is not part
    /// of the idempotency key. Mutating calls without an ambient
    /// idempotency key bypass the policy entirely - retry without an
    /// idempotency key would double-count a
    /// <see cref="PnCounterAccessor"/> increment and produce N
    /// distinct WAL appends per logical operation, which is exactly
    /// the negative-control behaviour the feature is designed to
    /// prevent.
    /// </para>
    /// </remarks>
    public static ISiloBuilder AddLatticeRetryPolicy(
        this ISiloBuilder builder,
        Action<BoundedExponentialRetryPolicyOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var options = new BoundedExponentialRetryPolicyOptions();
        configure?.Invoke(options);
        var policy = new BoundedExponentialRetryPolicy(options);
        builder.Services.ConfigureAll<LatticeOptions>(o => o.RetryPolicy = policy);
        return builder;
    }

    /// <summary>
    /// Registers a typed OR-Map shape for the tree identified by
    /// <paramref name="treeName"/>. Required whenever a tree is configured
    /// for <see cref="LatticeMergeMode.OrMap"/>: the producer-side accessor
    /// and the receiver-side applier both look the descriptor up at runtime
    /// so they can deserialise the generic
    /// <see cref="OrMap{TKey, TValue}"/> state and the matching
    /// <see cref="OrMapDelta{TKey, TValue}"/> wire payload, and fold the
    /// delta in via
    /// <see cref="OrMap{TKey, TValue}.MergeDelta(OrMapDelta{TKey, TValue})"/>
    /// through a single type-erased seam. Every other CRDT merge mode
    /// (<see cref="LatticeMergeMode.OrSet"/>, <see cref="LatticeMergeMode.PnCounter"/>,
    /// <see cref="LatticeMergeMode.VersionVector"/>, <see cref="LatticeMergeMode.MvRegister"/>,
    /// <see cref="LatticeMergeMode.Sequence"/>, <see cref="LatticeMergeMode.OrFlag"/>,
    /// <see cref="LatticeMergeMode.RwFlag"/>, <see cref="LatticeMergeMode.GCounter"/>,
    /// <see cref="LatticeMergeMode.GSet"/>, <see cref="LatticeMergeMode.RwSet"/>,
    /// <see cref="LatticeMergeMode.MaxRegister"/> and <see cref="LatticeMergeMode.MinRegister"/>)
    /// does not require host registration because its descriptor is
    /// unambiguous; the <see cref="CrdtShapeRegistry"/> pre-populates those
    /// per-mode global defaults on construction. Registering a different
    /// shape for the same tree - a different <c>(TKey, TValue)</c> pair, or
    /// even the same pair registered twice - is a configuration error that the
    /// hosted startup service throws while installing descriptors, so host
    /// startup fails.
    /// </summary>
    public static ISiloBuilder AddOrMapShape<TKey, TValue>(
        this ISiloBuilder builder,
        string treeName)
        where TKey : notnull
        where TValue : ICrdt<TValue>, new()
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrEmpty(treeName);
        builder.Services.TryAddSingleton<CrdtShapeRegistry>();
        builder.Services.AddSingleton<IConfigureOptions<CrdtShapeRegistryStartupMarker>>(
            new ConfigureCrdtShape(treeName, CrdtShape.ForOrMap<TKey, TValue>()));
        // Eager registration via a hosted-startup hook so the descriptor is
        // installed before the first producer emission or WAL apply runs.
        builder.Services.AddSingleton<IHostedService, CrdtShapeStartup>();
        return builder;
    }

    /// <summary>
    /// Installs the silo-wide grain-call observation filter, which records
    /// <see cref="LatticeMetrics.GrainCallOutstandingDepth"/> and
    /// <see cref="LatticeMetrics.GrainCallDuration"/> for every outgoing grain
    /// call this silo makes, tagged by target grain type. Idempotent: calling it
    /// more than once installs a single filter.
    /// <para>
    /// <b>What it is for.</b> Orleans describes its per-activation
    /// non-reentrancy queue through exactly one channel out of the box - the
    /// <c>NonReentrancyQueueSize=</c> clause of the
    /// <c>Response did not arrive on time</c> timeout diagnostic - and that
    /// channel is censored: it fires only for a request already approaching the
    /// message timeout, and the clause describes that request's own wait, so a
    /// grain type whose calls queue deeply but which never itself trips the
    /// timeout contributes <b>no rows at all</b>. An operator reading only that
    /// channel can therefore conclude, consistently and reproducibly, that
    /// nothing is queueing while a grain type carries the deepest queues in the
    /// cluster. This filter observes at dispatch instead, unconditionally, so
    /// the depth of a grain type's queue is visible during a <em>healthy</em>
    /// run with no timeout required.
    /// </para>
    /// <para>
    /// <b>Why it is opt-in.</b> It runs on every outgoing grain call, so it is
    /// not free: a dictionary lookup, a lock, and two histogram records per
    /// call. A host that has not asked for the observation pays none of it.
    /// Enable it on a host being investigated for saturation, or on one whose
    /// operators want per-grain-type contention permanently visible.
    /// </para>
    /// <para>
    /// Read <see cref="LatticeMetrics.GrainCallOutstandingDepth"/> for the
    /// precise semantics of the recorded value, including the three limits that
    /// make it a floor on contention rather than a measurement of Orleans' own
    /// queue: it counts only calls issued from this silo, it counts dispatch
    /// rather than admission, and on a reentrant grain type outstanding calls
    /// interleave rather than queue.
    /// </para>
    /// <para>Example:</para>
    /// <code>
    /// silo.AddLattice((silo, name) =&gt; silo.AddMemoryGrainStorage(name))
    ///     .AddLatticeGrainCallObservation();
    /// </code>
    /// </summary>
    /// <param name="builder">The silo builder. Must not be <c>null</c>.</param>
    /// <returns>The same <paramref name="builder"/>, for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="builder"/> is <c>null</c>.</exception>
    public static ISiloBuilder AddLatticeGrainCallObservation(this ISiloBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        // TryAddEnumerable keyed on the implementation type, so repeated calls
        // (a host that enables it and a package that also does) install one
        // filter rather than double-counting every call.
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IOutgoingGrainCallFilter, LatticeGrainCallObservationFilter>());
        return builder;
    }

    /// <summary>Internal hosted-service marker; registered once per silo.</summary>
    internal sealed class CrdtShapeRegistryStartupMarker { }

    /// <summary>Internal <see cref="IConfigureOptions{TOptions}"/> carrying one shape registration.</summary>
    internal sealed class ConfigureCrdtShape(string treeId, CrdtShape shape)
        : IConfigureOptions<CrdtShapeRegistryStartupMarker>
    {
        /// <summary>The tree id this shape is bound to.</summary>
        public string TreeId { get; } = treeId;

        /// <summary>The shape descriptor.</summary>
        public CrdtShape Shape { get; } = shape;

        /// <inheritdoc />
        public void Configure(CrdtShapeRegistryStartupMarker options) { }
    }

    /// <summary>
    /// Hosted service that drains every registered
    /// <see cref="ConfigureCrdtShape"/> into the singleton
    /// <see cref="CrdtShapeRegistry"/> at silo start, before any
    /// producer-side accessor or receiver-side applier accepts an entry.
    /// </summary>
    internal sealed class CrdtShapeStartup(
        CrdtShapeRegistry registry,
        IEnumerable<IConfigureOptions<CrdtShapeRegistryStartupMarker>> registrations) : IHostedService
    {
        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            foreach (var entry in registrations)
            {
                if (entry is ConfigureCrdtShape c)
                {
                    registry.Register(c.TreeId, c.Shape);
                }
            }
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    /// <summary>
    /// In-library logging seam that demotes a narrowly-scoped set of Orleans
    /// transport tear-down warnings while the host is shutting down, then
    /// restores their normal Warning visibility once the host is healthy
    /// again. Registered by <see cref="AddLattice"/> as a dynamic
    /// <see cref="LoggerFilterRule"/> per managed category.
    /// <para>
    /// <b>Why a logger filter and not an <c>IGrainCallFilter</c>.</b> The
    /// warnings this seam targets ("the silo is blocking application
    /// messages" from <c>Orleans.Messaging</c> and "Unable to create local
    /// activation" from the placement service) originate inside the Orleans
    /// runtime's own logging, not inside the grain-call pipeline, so an
    /// <c>IGrainCallFilter</c> can never intercept them. A Microsoft.Extensions.Logging
    /// <see cref="LoggerFilterRule"/> gated on
    /// <see cref="IHostApplicationLifetime.ApplicationStopping"/> is the
    /// mechanism that actually sees those records.
    /// </para>
    /// <para>
    /// <b>Conservative scoping.</b> The filter only ever affects the two
    /// categories in <see cref="DemotedCategories"/> (matched by prefix), it
    /// only suppresses the <see cref="LogLevel.Warning"/> level, and it only
    /// suppresses while the host is stopping. On a healthy host the
    /// categories keep their Warning floor (the registration sets the rule's
    /// floor to <see cref="LogLevel.Warning"/>) so the same warnings stay
    /// visible; <see cref="LogLevel.Error"/> and above always survive, even
    /// during shutdown, so a genuine transport fault is never hidden.
    /// </para>
    /// <para>
    /// The lifetime is resolved lazily on first log-time (never at
    /// logging-options build time, which runs before
    /// <see cref="IHostApplicationLifetime"/> is usable) and cached, mirroring
    /// the lazy-resolve pattern the lattice write grains use for their own
    /// shutdown fast-fail guard.
    /// </para>
    /// </summary>
    internal sealed class LatticeShutdownLogFilter(IServiceProvider services)
    {
        /// <summary>
        /// The Orleans logger categories whose Warning-level tear-down
        /// chatter is suppressed while the host is shutting down. Matched by
        /// prefix so nested sub-categories are covered. Kept in sync with the
        /// benchmark-side static log filter that performs the same demotion
        /// unconditionally for the throughput harness.
        /// </summary>
        public static readonly string[] DemotedCategories =
        [
            "Orleans.Messaging",
            "Orleans.Runtime.Placement.PlacementService",
        ];

        private IHostApplicationLifetime? _lifetime;
        private bool _lifetimeResolved;
        private bool _servicesClosed;

        private bool IsApplicationStopping
        {
            get
            {
                if (!_lifetimeResolved)
                {
                    try
                    {
                        _lifetime = services.GetService<IHostApplicationLifetime>();
                    }
                    catch (ObjectDisposedException)
                    {
                        // Orleans can still log from a thread-pool thread once the host is closed. An
                        // exception there would end the process (issue #7056).
                        _servicesClosed = true;
                    }

                    _lifetimeResolved = true;
                }
                return _servicesClosed || (_lifetime is not null && _lifetime.ApplicationStopping.IsCancellationRequested);
            }
        }

        /// <summary>
        /// Logger-filter predicate: returns whether a record for
        /// <paramref name="category"/> at <paramref name="level"/> should be
        /// emitted given the host's current lifetime state.
        /// </summary>
        /// <param name="category">The log record's category name.</param>
        /// <param name="level">The log record's level.</param>
        /// <returns><see langword="true"/> to emit the record; <see langword="false"/> to suppress it.</returns>
        public bool ShouldEmit(string? category, LogLevel level)
            => ShouldEmit(category, level, IsApplicationStopping);

        /// <summary>
        /// Pure demotion policy. For a managed category (see
        /// <see cref="IsDemotedCategory"/>) the floor is
        /// <see cref="LogLevel.Warning"/> (Trace/Debug/Information are
        /// suppressed, matching the healthy-host Warning floor), the
        /// Warning level is suppressed only while
        /// <paramref name="applicationStopping"/> is <see langword="true"/>,
        /// and Error/Critical always survive. Non-managed categories are
        /// always emitted (the rule is only ever installed for managed
        /// categories, so this is a defensive default).
        /// </summary>
        /// <param name="category">The log record's category name.</param>
        /// <param name="level">The log record's level.</param>
        /// <param name="applicationStopping">Whether the host has begun shutting down.</param>
        /// <returns><see langword="true"/> to emit the record; <see langword="false"/> to suppress it.</returns>
        public static bool ShouldEmit(string? category, LogLevel level, bool applicationStopping)
        {
            if (!IsDemotedCategory(category)) return true;
            if (level < LogLevel.Warning) return false;
            if (level == LogLevel.Warning && applicationStopping) return false;
            return true;
        }

        /// <summary>
        /// Returns whether <paramref name="category"/> is one of the managed
        /// Orleans transport tear-down categories (prefix match against
        /// <see cref="DemotedCategories"/>).
        /// </summary>
        /// <param name="category">The log record's category name.</param>
        /// <returns><see langword="true"/> when the category is managed by this filter.</returns>
        public static bool IsDemotedCategory(string? category)
        {
            if (string.IsNullOrEmpty(category)) return false;
            foreach (var demoted in DemotedCategories)
            {
                if (category.StartsWith(demoted, StringComparison.Ordinal)) return true;
            }
            return false;
        }
    }
}
