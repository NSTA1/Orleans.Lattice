using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication;
using Orleans.Lattice.Views;
using Orleans.TestingHost;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Single-cluster integration harness for materialised views. Brings up one
/// silo registering <c>AddLattice</c> (memory storage) + an in-memory reminder
/// service + <c>AddLatticeReplication</c> + <c>AddLatticeViews</c>. The real
/// write-ahead log is populated on every commit, so the view maintainer's
/// <c>ICommitLogReader</c> tail sees committed source mutations.
/// </summary>
internal sealed class MaterialisedViewClusterFixture
{
    private const string ClusterId = "view-site";

    /// <summary>The single-silo test cluster.</summary>
    public TestCluster Cluster { get; private set; } = null!;

    /// <summary>The silo's service provider, used to resolve the silo-side view factory.</summary>
    public IServiceProvider SiloServices =>
        Cluster.Silos.OfType<InProcessSiloHandle>().First().SiloHost.Services;

    /// <summary>Stands up the cluster and waits for it to become ready.</summary>
    public async Task InitializeAsync()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        Cluster = builder.Build();
        await Cluster.DeployAsync();
    }

    /// <summary>
    /// Resolves the maintainer's currently-active view tree. Because a rebuild
    /// performs a shadow-swap to a new generation tree id, callers must re-resolve
    /// the active tree after any drain that may have rebuilt rather than caching a
    /// fixed <c>view-{name}</c> grain (which is the legacy generation-0 id only).
    /// </summary>
    public async Task<ILattice> ActiveViewTreeAsync(string viewName)
    {
        var maintainer = Cluster.Client.GetGrain<IViewMaintainerGrain>(viewName);
        var treeId = await maintainer.GetActiveTreeIdAsync();
        return Cluster.Client.GetGrain<ILattice>(treeId);
    }
    public async Task DisposeAsync()
    {
        if (Cluster is not null)
        {
            await Cluster.StopAllSilosAsync();
            await Cluster.DisposeAsync();
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddLatticeReplication(opts =>
            {
                opts.ClusterId = ClusterId;
                opts.ReplicatedTrees = new Dictionary<string, LatticeMergeMode>(StringComparer.Ordinal)
                {
                    [$"view-{ShipViewProducerViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{ShipViewConsumerViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{ShipViewLateSourceViewName}"] = LatticeMergeMode.LwwRegister,
                    [ShipViewExplicitProducerSourceTreeId] = LatticeMergeMode.LwwRegister,
                    [ShipViewExplicitConsumerSourceTreeId] = LatticeMergeMode.LwwRegister,
                    [ShipViewAmbiguousSourceTreeId] = LatticeMergeMode.LwwRegister,
                    [ShipViewRuntimeAmbiguousSourceTreeId] = LatticeMergeMode.LwwRegister,
                    [$"view-{ShipViewExplicitProducerViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{ShipViewExplicitConsumerViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{ShipViewAmbiguousViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{ShipViewRuntimeAmbiguousViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{ShipViewHistoryViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{CrossTreeBackstopShipViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{CrossTreeBackstopFaultRebuildViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{CrossTreeBackstopReactivationRebuildViewName}"] = LatticeMergeMode.LwwRegister,
                    [$"view-{CrossTreePriorRegistrationViewName}"] = LatticeMergeMode.LwwRegister,
                };
            });
            siloBuilder.AddLatticeViews(MaterialisedViewRuntimeProjectionProvider.Configure);
            siloBuilder.AddIncomingGrainCallFilter<CrossTreeDegradeFaultFilter>();
            siloBuilder.AddIncomingGrainCallFilter<RawVersionReadHoldFilter>();
            siloBuilder.AddIncomingGrainCallFilter<LeafTerminalFaultFilter>();
            siloBuilder.AddOutgoingGrainCallFilter<CrossTreeRegisterReadyHookFilter>();
            siloBuilder.AddOutgoingGrainCallFilter<HistoryPublicationHoldFilter>();
            siloBuilder.AddOutgoingGrainCallFilter<NumericPublicationResponseFaultFilter>();

            // Pin a long coalesce window for every view so the maintainer's
            // background drain timer stays dormant during the test and
            // convergence is driven deterministically via explicit DrainAsync.
            // Shrink the read-handle cache TTL and old-generation reclaim grace so
            // generation reclamation is observable within a test without long waits
            // (the grace must stay above the cache TTL - see the validator).
            siloBuilder.Services.ConfigureAll<LatticeViewOptions>(o =>
            {
                o.CoalesceWindow = TimeSpan.FromMinutes(5);
                o.ReadHandleCacheTtl = TimeSpan.FromMilliseconds(50);
                o.OldGenerationReclaimGrace = TimeSpan.FromMilliseconds(200);
            });

            // A reserved view name with a deliberately tiny atomic-staging cap so
            // the bounded-buffer backstop can be exercised: a second concurrent
            // un-terminated atomic transaction trips the cap and forces a rebuild.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                BackstopViewName,
                o => o.MaxStagedTransactions = 1);

            // A reserved view name with a two-entry drain batch so an atomic
            // batch's commit terminal can sit further past its staged prepare
            // than one drain pass reads.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                NarrowBatchStagingViewName,
                o => o.BatchSize = 2);

            // A second backstop view (same cap) so the backstop-then-commit split
            // can be driven against its own source tree.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                BackstopSplitViewName,
                o => o.MaxStagedTransactions = 1);

            // A backstop view for the abandoned-batch-under-replay-fence regression.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                BackstopFenceViewName,
                o => o.MaxStagedTransactions = 1);

            // A backstop view that remembers a single abandoned batch, so a second
            // abandoned batch evicts the first.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                AbandonedEvictionViewName,
                o =>
                {
                    o.MaxStagedTransactions = 1;
                    o.AbandonedTransactionCapacity = 1;
                });

            // A view whose rebuild resume-floor capture examines a single WAL entry
            // per partition, so an in-flight batch's prepare can fall outside it.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                TruncatedRebuildScanViewName,
                o => o.RebuildPrepareScanLimit = 1);

            // A backstop view for an abandoned batch that commits shard by shard.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                AbandonedMultiShardViewName,
                o => o.MaxStagedTransactions = 1);

            // A cross-tree participant view whose backstop discards a registered batch.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                CrossTreeBackstopViewName,
                o => o.MaxStagedTransactions = 1);

            // The same discarded-registration regression on a ShipView producer, which
            // rebuilds in place into its stable generation-0 view tree.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                CrossTreeBackstopShipViewName,
                o =>
                {
                    o.MaxStagedTransactions = 1;
                    o.ReplicationMode = LatticeViewReplicationMode.ShipView;
                });

            // Cross-tree backstop views whose first degrade call at the joint
            // coordinator is failed by CrossTreeDegradeFaultFilter.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                CrossTreeBackstopFaultViewName,
                o => o.MaxStagedTransactions = 1);
            siloBuilder.Services.Configure<LatticeViewOptions>(
                CrossTreeBackstopReactivationViewName,
                o => o.MaxStagedTransactions = 1);
            siloBuilder.Services.Configure<LatticeViewOptions>(
                CrossTreeBackstopFaultRebuildViewName,
                o =>
                {
                    o.MaxStagedTransactions = 1;
                    o.ReplicationMode = LatticeViewReplicationMode.ShipView;
                });
            siloBuilder.Services.Configure<LatticeViewOptions>(
                CrossTreeBackstopReactivationRebuildViewName,
                o =>
                {
                    o.MaxStagedTransactions = 1;
                    o.ReplicationMode = LatticeViewReplicationMode.ShipView;
                });

            // A one-entry-per-pass view over a two-second-retention source for the
            // regression in which a backstop rebuild after reactivation resumes past
            // a cross-tree slice the previous activation registered.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                CrossTreePriorRegistrationViewName,
                o =>
                {
                    o.BatchSize = 1;
                    o.ReplicationMode = LatticeViewReplicationMode.ShipView;
                });
            siloBuilder.ConfigureLattice(
                CrossTreePriorRegistrationSourceTreeId,
                o => o.WalRetention = TimeSpan.FromSeconds(2));

            // Issue #6861: MaterialisedViewDecisionBeforeTerminalTests holds a committed
            // terminal unapplied with LeafTerminalFaultFilter, but the coverage-lag
            // timer's starved-checkpoint drive replays the TxCommit already in the WAL
            // without a grain call, so it bypasses the filter and drains the leaves
            // whenever a tick lands inside the hold. Turn the timer off for those
            // source trees only.
            for (var caseId = 0; caseId < 4; caseId++)
            {
                siloBuilder.ConfigureLattice(
                    DecisionBeforeTerminalSourceTreeId(caseId),
                    o => o.LeafSnapshotMaxCoverageLagSeconds = 0);
            }

            // A reserved view name with a deliberately tiny cross-tree readiness
            // timeout so the joint-flip liveness path (degrade to per-tree-slice
            // atomicity when a participant view never becomes ready) is exercised
            // without a multi-second wait.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                CrossTreeDegradeViewName,
                o => o.CrossTreeReadinessTimeout = TimeSpan.FromMilliseconds(1));

            // Phase 7: a view with a small lag budget and a one-entry batch so a
            // backlog larger than the budget force-evicts (unpin + rebuild) in a
            // single drain rather than catching up incrementally.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                LagBudgetEvictionViewName,
                o =>
                {
                    o.MaxLagBudget = 3;
                    o.BatchSize = 1;
                });

            // Phase 7 control: the lag budget disabled (0) with the same one-entry
            // batch, so an over-budget backlog is NOT evicted and only catches up
            // incrementally.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                LagBudgetDisabledViewName,
                o =>
                {
                    o.MaxLagBudget = 0;
                    o.BatchSize = 1;
                });

            // Phase 7: same small budget and one-entry batch as the eviction view,
            // but with a long eviction cooldown so a second over-budget backlog
            // within the cooldown does NOT trigger a second eviction rebuild.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                LagEvictionCooldownViewName,
                o =>
                {
                    o.MaxLagBudget = 3;
                    o.BatchSize = 1;
                    o.LagEvictionCooldown = TimeSpan.FromMinutes(10);
                });

            // Phase 7: ShipView views. Producer / consumer designation is decided at
            // activation by whether the source WAL is locally readable, so the same
            // option suffices for both the producer and consumer test cases.
            siloBuilder.Services.Configure<LatticeViewOptions>(
                ShipViewProducerViewName,
                o => o.ReplicationMode = LatticeViewReplicationMode.ShipView);
            siloBuilder.Services.Configure<LatticeViewOptions>(
                ShipViewConsumerViewName,
                o => o.ReplicationMode = LatticeViewReplicationMode.ShipView);
            siloBuilder.Services.Configure<LatticeViewOptions>(
                ShipViewLateSourceViewName,
                o => o.ReplicationMode = LatticeViewReplicationMode.ShipView);
            siloBuilder.Services.Configure<LatticeViewOptions>(
                ShipViewExplicitProducerViewName,
                o =>
                {
                    o.ReplicationMode = LatticeViewReplicationMode.ShipView;
                    o.ShipViewProducerClusterId = ClusterId;
                });
            siloBuilder.Services.Configure<LatticeViewOptions>(
                ShipViewExplicitConsumerViewName,
                o =>
                {
                    o.ReplicationMode = LatticeViewReplicationMode.ShipView;
                    o.ShipViewProducerClusterId = "remote-site";
                });
            siloBuilder.Services.Configure<LatticeViewOptions>(
                ShipViewAmbiguousViewName,
                o => o.ReplicationMode = LatticeViewReplicationMode.ShipView);
            siloBuilder.Services.Configure<LatticeViewOptions>(
                ShipViewRuntimeAmbiguousViewName,
                o => o.ReplicationMode = LatticeViewReplicationMode.ShipView);
            siloBuilder.Services.Configure<LatticeViewOptions>(
                ShipViewHistoryViewName,
                o => o.ReplicationMode = LatticeViewReplicationMode.ShipView);
        }
    }

    /// <summary>
    /// View name pre-configured with <c>MaxStagedTransactions = 1</c> so the
    /// bounded-buffer staging backstop fires on the second staged transaction.
    /// </summary>
    public const string BackstopViewName = "mv-atomic-backstop-view";

    /// <summary>
    /// View name pre-configured with <c>BatchSize = 2</c> so a staged atomic
    /// batch's terminal lies beyond one drain pass of its held-back checkpoint.
    /// </summary>
    public const string NarrowBatchStagingViewName = "mv-atomic-narrow-batch-view";

    /// <summary>
    /// View name pre-configured with <c>MaxStagedTransactions = 1</c>, separate from
    /// <see cref="BackstopViewName"/>, for the backstop-then-commit split regression.
    /// </summary>
    public const string BackstopSplitViewName = "mv-atomic-backstop-split-view";

    /// <summary>
    /// View name pre-configured with <c>MaxStagedTransactions = 1</c> for the regression in
    /// which a replay fence resolved a batch the staging backstop had abandoned.
    /// </summary>
    public const string BackstopFenceViewName = "mv-atomic-backstop-fence-view";

    /// <summary>
    /// View name pre-configured with <c>MaxStagedTransactions = 1</c> and a one-entry
    /// abandoned-batch memory, so a second abandoned batch evicts the first.
    /// </summary>
    public const string AbandonedEvictionViewName = "mv-atomic-abandoned-eviction-view";

    /// <summary>
    /// View name whose rebuild resume-floor capture examines one WAL entry per
    /// partition, so an in-flight batch's prepare can lie outside the scan.
    /// </summary>
    public const string TruncatedRebuildScanViewName = "mv-atomic-truncated-scan-view";

    /// <summary>
    /// View name pre-configured with <c>MaxStagedTransactions = 1</c> for an abandoned
    /// batch whose shard terminals commit in separate drain passes.
    /// </summary>
    public const string AbandonedMultiShardViewName = "mv-atomic-abandoned-multishard-view";

    /// <summary>
    /// View name pre-configured with <c>MaxStagedTransactions = 1</c> for the regression in
    /// which the staging backstop discarded a registered cross-tree batch whose joint flip
    /// later landed the stale registered slice.
    /// </summary>
    public const string CrossTreeBackstopViewName = "mv-xt-backstop-view";

    /// <summary>
    /// ShipView producer view name pre-configured with <c>MaxStagedTransactions = 1</c>
    /// for the discarded-registration regression on a view that rebuilds in place.
    /// </summary>
    public const string CrossTreeBackstopShipViewName = "mv-xt-backstop-shipview";

    /// <summary>
    /// View name pre-configured with <c>MaxStagedTransactions = 1</c> for the regression in
    /// which degrading a discarded cross-tree registration fails and the next drain must retry it.
    /// </summary>
    public const string CrossTreeBackstopFaultViewName = "mv-xt-backstop-fault-view";

    /// <summary>
    /// View name pre-configured with <c>MaxStagedTransactions = 1</c> for the regression in
    /// which the maintainer reactivates between a failed degrade and its retry.
    /// </summary>
    public const string CrossTreeBackstopReactivationViewName = "mv-xt-backstop-reactivation-view";

    /// <summary>
    /// ShipView producer view name pre-configured with <c>MaxStagedTransactions = 1</c> for the
    /// regression in which an in-place rebuild runs between a failed degrade and any drain that would retry it.
    /// </summary>
    public const string CrossTreeBackstopFaultRebuildViewName = "mv-xt-backstop-fault-rebuild-view";

    /// <summary>
    /// ShipView producer view name pre-configured with <c>MaxStagedTransactions = 1</c> for the
    /// regression in which the maintainer reactivates and then rebuilds in place after a failed degrade.
    /// </summary>
    public const string CrossTreeBackstopReactivationRebuildViewName = "mv-xt-backstop-reactivation-rebuild-view";

    /// <summary>
    /// View name pre-configured with <c>BatchSize = 1</c> for the regression in which a
    /// backstop rebuild after reactivation resumes past a cross-tree slice the previous activation registered.
    /// </summary>
    public const string CrossTreePriorRegistrationViewName = "mv-xt-prior-registration-view";

    /// <summary>
    /// Source tree of <see cref="CrossTreePriorRegistrationViewName"/>, configured with a two-second
    /// <c>WalRetention</c> so a re-read un-terminated batch trips the retention backstop.
    /// </summary>
    public const string CrossTreePriorRegistrationSourceTreeId = "mv-xt-prior-reg-a-src";

    /// <summary>
    /// Source tree of a <c>MaterialisedViewDecisionBeforeTerminalTests</c> case, configured
    /// with the coverage-lag timer off so its held terminal stays unapplied (issue #6861).
    /// </summary>
    public static string DecisionBeforeTerminalSourceTreeId(int caseId) => $"mv-dbt-{caseId}-src";

    /// <summary>
    /// View name pre-configured with a tiny <c>CrossTreeReadinessTimeout</c> so
    /// the cross-tree joint-flip degrade-on-timeout path fires quickly when a
    /// participant view never becomes ready.
    /// </summary>
    public const string CrossTreeDegradeViewName = "mv-xt-degrade-view";

    /// <summary>
    /// View name pre-configured with <c>MaxLagBudget = 3</c> and <c>BatchSize = 1</c>
    /// so a backlog larger than the budget force-evicts (unpin + rebuild) in a
    /// single drain.
    /// </summary>
    public const string LagBudgetEvictionViewName = "mv-lag-evict-view";

    /// <summary>
    /// View name pre-configured with <c>MaxLagBudget = 0</c> (eviction disabled) and
    /// <c>BatchSize = 1</c> so an over-budget backlog is never evicted.
    /// </summary>
    public const string LagBudgetDisabledViewName = "mv-lag-noevict-view";

    public const string ShipViewHistoryViewName = "mv-shipview-history";

    /// <summary>
    /// View name pre-configured with <c>MaxLagBudget = 3</c>, <c>BatchSize = 1</c>
    /// and a long <c>LagEvictionCooldown</c> so a second over-budget backlog within
    /// the cooldown does not trigger a second eviction rebuild.
    /// </summary>
    public const string LagEvictionCooldownViewName = "mv-lag-cooldown-view";

    /// <summary>View name pre-configured with <c>ReplicationMode = ShipView</c>, used for the producer case (source present).</summary>
    public const string ShipViewProducerViewName = "mv-shipview-producer";

    /// <summary>View name pre-configured with <c>ReplicationMode = ShipView</c>, used for the consumer case (source absent).</summary>
    public const string ShipViewConsumerViewName = "mv-shipview-consumer";

    /// <summary>
    /// View name pre-configured with <c>ReplicationMode = ShipView</c>, used for the
    /// late-source case: a producer that activated over a still-empty source and must
    /// un-suppress on a later keepalive once the source becomes locally readable.
    /// </summary>
    public const string ShipViewLateSourceViewName = "mv-shipview-late-source";

    /// <summary>Replicated source tree for the explicit local-producer case.</summary>
    public const string ShipViewExplicitProducerSourceTreeId = "mv-shipview-explicit-producer-source";

    /// <summary>Replicated source tree for the explicit remote-producer case.</summary>
    public const string ShipViewExplicitConsumerSourceTreeId = "mv-shipview-explicit-consumer-source";

    /// <summary>Replicated source tree for the missing-producer rejection case.</summary>
    public const string ShipViewAmbiguousSourceTreeId = "mv-shipview-ambiguous-source";

    /// <summary>ShipView whose explicit producer is this fixture's local cluster.</summary>
    public const string ShipViewExplicitProducerViewName = "mv-shipview-explicit-producer";

    /// <summary>ShipView whose explicit producer is a different cluster.</summary>
    public const string ShipViewExplicitConsumerViewName = "mv-shipview-explicit-consumer";

    /// <summary>ShipView with a replicated source but no producer designation.</summary>
    public const string ShipViewAmbiguousViewName = "mv-shipview-ambiguous";

    /// <summary>Replicated source tree for runtime-create topology preflight.</summary>
    public const string ShipViewRuntimeAmbiguousSourceTreeId = "mv-shipview-runtime-ambiguous-source";

    /// <summary>Runtime-created ShipView with both trees replicated but no producer.</summary>
    public const string ShipViewRuntimeAmbiguousViewName = "mv-shipview-runtime-ambiguous";
}
