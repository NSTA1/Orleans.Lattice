using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Hosting;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Backup;
using Orleans.Lattice.Membership;
using Orleans.Lattice.Replication;

namespace Orleans.Lattice.Tenancy;

/// <summary>
/// Extension methods for configuring the <c>Orleans.Lattice.Tenancy</c> tenant
/// registry on an Orleans silo.
/// </summary>
public static class LatticeTenancyServiceCollectionExtensions
{
    /// <summary>
    /// Adds the <c>Orleans.Lattice.Tenancy</c> tenant registry to the silo: the
    /// durable, CRDT-backed <see cref="ITenantRegistry"/> backed by the reserved
    /// <c>sys-tenant-*</c> trees, its options, and the once-per-silo bootstrap
    /// that sets history retention and seeds the reserved default tenant with an
    /// unbounded quota. Also ensures the view infrastructure is present so the
    /// registry tree gets durable per-key history out of the box.
    /// When replication is also registered, the definition registry is enrolled
    /// automatically on every region as a last-writer-wins tree, independently
    /// of registration order. Usage and overage trees remain opt-in.
    /// A host combining tenancy, replication and backup must supply a shared external
    /// <see cref="ILatticeBackupSink"/>; the default in-cluster sink cannot
    /// support coordinated restore of the replicated registry.
    /// <para>
    /// Enabling tenancy hard-depends on the core, membership, and auth add-ons,
    /// so this must be called <i>after</i>
    /// <see cref="LatticeServiceCollectionExtensions.AddLattice(ISiloBuilder, Action{ISiloBuilder, string})"/>,
    /// <c>AddLatticeMembership(...)</c>, and <c>AddLatticeAuth(...)</c>: the core
    /// registration owns the tree registry and options system the registry builds
    /// on, membership resolves the tenant-admin subjects the registry names, and
    /// auth is the enforcement seam that acts on tenant status, quotas, and
    /// grants. Calling it before any of them fails fast with an actionable
    /// message. When this method is never called, the add-on registers nothing
    /// and the core tenancy seams stay inert, so core behaves exactly as it did
    /// before tenancy existed.
    /// </para>
    /// </summary>
    /// <param name="builder">The silo builder.</param>
    /// <param name="configure">Optional delegate that populates <see cref="LatticeTenancyOptions"/>.</param>
    /// <returns>The same <paramref name="builder"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="builder"/> is <c>null</c>.</exception>
    /// <exception cref="InvalidOperationException"><c>AddLattice(...)</c>, <c>AddLatticeMembership(...)</c>, or <c>AddLatticeAuth(...)</c> was not called first.</exception>
    public static ISiloBuilder AddLatticeTenancy(
        this ISiloBuilder builder,
        Action<LatticeTenancyOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        // Ordering guard: AddLattice registers the core options validator
        // (IValidateOptions<LatticeOptions>). Its absence means the registry
        // would have no tree registry to dogfood, so fail fast at registration
        // with an actionable message.
        if (!builder.Services.Any(d => d.ServiceType == typeof(IValidateOptions<LatticeOptions>)))
        {
            throw new InvalidOperationException(
                "AddLatticeTenancy() must be called after AddLattice(). Register the core " +
                "lattice (siloBuilder.AddLattice(...)) before adding tenancy.");
        }

        // Ordering guard: enabling tenancy hard-depends on membership - the
        // tenant-admin subjects a registry names are resolved through the
        // membership directory. AddLatticeMembership is the only registrar of
        // ILatticeMembershipDirectory, so its absence is a misconfiguration.
        if (!builder.Services.Any(d => d.ServiceType == typeof(ILatticeMembershipDirectory)))
        {
            throw new InvalidOperationException(
                "AddLatticeTenancy() must be called after AddLatticeMembership(). Register " +
                "membership (siloBuilder.AddLatticeMembership(...)) before adding tenancy so the " +
                "registry's tenant-admin subjects can be resolved.");
        }

        // Ordering guard: enabling tenancy hard-depends on auth - the enforcement
        // seam that acts on tenant status, quotas, and cross-tenant grants.
        // AddLatticeAuth is the only registrar of ILatticeDecisionEngine, so its
        // absence means tenancy could never be enforced.
        if (!builder.Services.Any(d => d.ServiceType == typeof(ILatticeDecisionEngine)))
        {
            throw new InvalidOperationException(
                "AddLatticeTenancy() must be called after AddLatticeAuth(). Register " +
                "authorization (siloBuilder.AddLatticeAuth(...)) before adding tenancy so tenant " +
                "status, quotas, and grants can be enforced.");
        }

        // A repeat call still layers any supplied configure delegate but performs
        // the structural wiring only once.
        var alreadyRegistered = builder.Services.Any(d => d.ServiceType == typeof(TenancyRegistrationMarker));
        if (configure is not null)
        {
            builder.Services.Configure(configure);
        }

        if (alreadyRegistered)
        {
            return builder;
        }

        builder.Services.AddSingleton<TenancyRegistrationMarker>();

        // A static floor is present on every receiver before the first write,
        // unlike independent runtime enrolments, which can become ambiguous.
        builder.Services.PostConfigureAll<LatticeReplicationOptions>(options =>
        {
            // Inspect the completed registrations when options resolve, not the
            // registration order, and do not instantiate the options-dependent applier.
            if (!builder.Services.Any(d => d.ServiceType == typeof(IReplicationApplier)))
            {
                return;
            }

            var trees = options.ReplicatedTrees is null
                ? new Dictionary<string, LatticeMergeMode>(StringComparer.Ordinal)
                : new Dictionary<string, LatticeMergeMode>(options.ReplicatedTrees, StringComparer.Ordinal);
            trees[TenantTreeNames.RegistryTree] = LatticeMergeMode.LwwRegister;
            options.ReplicatedTrees = trees;
        });

        // Durable per-key history for the sys-tenant-* trees rides on the view
        // infrastructure; ensure it is present (idempotent).
        builder.AddLatticeViews();

        // Fail-fast on an invalid options value at host build time rather than at
        // the first registry operation.
        builder.Services.AddOptions<LatticeTenancyOptions>().ValidateOnStart();
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IValidateOptions<LatticeTenancyOptions>, LatticeTenancyOptionsValidator>());

        // The single authority for the region this silo serves (issue #5575): the
        // replication cluster id on a replicated host, which is the id allowed
        // regions and residency name, else the Orleans cluster id. Every
        // region-scoped tenancy component resolves it here, and the silo refuses to
        // start when it cannot be resolved rather than defaulting a region.
        builder.Services.TryAddSingleton<TenantLocalRegion>();
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, TenantLocalRegionStartupValidator>());

        // The registry persists TenantRecord state through the Orleans binary
        // serializer (not the lossy default JSON path), so register the wrapper
        // as an open generic that binds Orleans' Serializer<T> for the record.
        builder.Services.TryAddSingleton(typeof(OrleansLatticeSerializer<>));

        builder.Services.TryAddSingleton<TenantRegistryInitializer>();
        builder.Services.TryAddSingleton<ITenantAccessDataPurge>(TenantAccessDataPurge.FromServices);
        builder.Services.TryAddSingleton<ITenantRegistry, LatticeTenantRegistry>();

        // Delegated tenant access administration (epic #4154). One per-silo live
        // view of the opt-in flag, read by the compiled snapshot maintainer below
        // (which rebuilds when it flips), by the tenant rule layer that Replaces
        // auth's null default (IsActive = the flag, so with it off the
        // authorization engine never enters the tenant rule layer), and by the
        // facades.
        //
        // Membership's tenant group claim filter, which strips claim-asserted t/
        // group ids, is NOT flag-gated: once tenancy is registered the whole t/
        // namespace is reserved to the tenant tier whatever the flag says. Operator
        // rules and app role bindings may name t/{T}/x and are honoured whatever
        // the flag, so a filter that followed the flag would let a token asserting
        // t/{T}/x match them after the flag is turned off (a rollback, or one silo
        // ahead of another). The cost is one ordinal prefix test per claim-derived
        // group on the cold (cache-miss) resolution path only; the warm path never
        // reaches the filter. Replace (not TryAdd) deterministically supersedes the
        // null seams regardless of order. Hosts without tenancy keep membership's
        // inactive null filter, unchanged.
        //
        // A flag change still flushes membership's resolution cache in both
        // directions: it is cheap, and it guarantees no subject resolved before the
        // flip outlives a change in what the flag governs.
        builder.Services.TryAddSingleton(sp =>
        {
            var flag = new DelegatedTenantAccessFlag(sp.GetRequiredService<IOptionsMonitor<LatticeTenancyOptions>>());
            if (sp.GetService<MembershipResolutionCache>() is { } membershipCache)
            {
                flag.Changed += membershipCache.Clear;
            }

            return flag;
        });
        builder.Services.Replace(
            ServiceDescriptor.Singleton<ITenantRuleLayer, TenancyTenantRuleLayer>());
        builder.Services.Replace(
            ServiceDescriptor.Singleton<ITenantGroupClaimFilter>(new TenantGroupClaimFilter(static () => true)));
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, TenancyPostureLogger>());

        // The compiled tenant-policy snapshot maintainer: a per-silo singleton
        // registered twice at the same instance - once as the concrete singleton
        // and once as an IMutationObserver - so a sys-tenant-registry write
        // refreshes the exact snapshot the tenant-policy engine reads. The
        // AddSingleton<IMutationObserver>(...) factory is intentionally not
        // idempotent under TryAdd, which is why the whole block runs only once
        // (guarded by TenancyRegistrationMarker above).
        builder.Services.TryAddSingleton<CompiledTenantPolicySnapshotMaintainer>();
        builder.Services.AddSingleton<IMutationObserver>(
            sp => sp.GetRequiredService<CompiledTenantPolicySnapshotMaintainer>());
        builder.Services.AddSingleton<ITreeAliasObserver>(
            sp => sp.GetRequiredService<CompiledTenantPolicySnapshotMaintainer>());

        // Cross-silo currency for that snapshot (issue #4030): the change-feed hook
        // fires only on the silo that committed the registry write, so the
        // committing silo publishes the change through the cluster-wide epoch grain,
        // and every silo's subscription keeps its snapshot leased by, and
        // subscribed to, that grain (and warms it at start-up). The maintainer
        // reads TimeProvider, which is registered TryAdd here as well as below.
        builder.Services.TryAddSingleton(TimeProvider.System);
        builder.Services.TryAddSingleton<ITenantPolicyEpochPublisher, GrainTenantPolicyEpochPublisher>();
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, TenantPolicyEpochSubscription>());

        // Every per-silo tenant-registry snapshot the subscription keeps current:
        // the compiled policy here, and the residency and placement snapshots
        // registered below (issues #4051, #4052). Like the IMutationObserver
        // factories, these are not idempotent under TryAdd and rely on the
        // once-only guard above.
        builder.Services.AddSingleton<ITenantEpochSubscriber>(
            sp => sp.GetRequiredService<CompiledTenantPolicySnapshotMaintainer>());
        builder.Services.AddSingleton<ITenantEpochSubscriber>(
            sp => sp.GetRequiredService<TenantResidencySnapshotMaintainer>());
        builder.Services.AddSingleton<ITenantEpochSubscriber>(
            sp => sp.GetRequiredService<TenantPlacementSnapshotMaintainer>());

        // The tenant-policy decision engine: the in-memory decision surface that
        // resolves a subject's allowed tenants, validates an active tenant, and
        // resolves cross-tenant grants against the compiled snapshot. It is live on
        // the data path: the tenant context resolver and the tenant gate enforcer
        // registered below consult it to validate the active tenant and to admit a
        // cross-tenant crossing, and the tenant observability view reads it too.
        builder.Services.TryAddSingleton<LatticeTenantPolicyEngine>();
        builder.Services.TryAddSingleton<ITenantPolicyEngine>(
            sp => sp.GetRequiredService<LatticeTenantPolicyEngine>());

        // The per-tenant, silo-local request-rate limiter (T9): a per-silo
        // singleton token-bucket service the data-plane entry path consults with a
        // lock-free, allocation-free, grain-hop-free acquire. A low-frequency
        // budget coordinator (hosted service) apportions each tenant's cluster-wide
        // rate across the live silos at lease cadence and (re)sizes the buckets;
        // nothing on the hot path is a grain call. LatticeTenantAdmissionController
        // acquires from it ahead of the footprint-quota evaluation, so registering
        // the stack arms rate enforcement for any tenant carrying a MaxOpsPerSecond
        // budget. Appended at the end of the once-only block so the whole limiter
        // stack registers exactly once.
        builder.Services.AddOptions<LatticeTenantRateLimiterOptions>();
        builder.Services.TryAddSingleton(TimeProvider.System);
        builder.Services.TryAddSingleton<SiloLocalTenantRateLimiter>();
        builder.Services.TryAddSingleton<ITenantRateLimiter>(
            sp => sp.GetRequiredService<SiloLocalTenantRateLimiter>());
        builder.Services.TryAddSingleton<RegistryTenantRateProvider>();
        // The configured rates come from a whole-tree registry scan, so they are
        // cached with their own TTL: the coordinator re-apportions buckets on its
        // lease cadence without re-reading the registry every tick.
        builder.Services.TryAddSingleton<ITenantRateProvider>(sp => new CachingTenantRateProvider(
            sp.GetRequiredService<RegistryTenantRateProvider>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<IOptionsMonitor<LatticeTenantRateLimiterOptions>>(),
            sp.GetRequiredService<ILogger<CachingTenantRateProvider>>()));
        builder.Services.TryAddSingleton<ILiveSiloCountProvider, ManagementLiveSiloCountProvider>();
        builder.Services.TryAddSingleton<ITenantClusterDemandExchange, LocalTenantClusterDemandExchange>();
        builder.Services.TryAddSingleton<TenantRateBudgetCoordinator>();
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, TenantRateBudgetCoordinatorHostedService>());

        // Tenant-aware gate enforcement (issue #1624, T7). The residency/online
        // resolver is a nested null-default seam: register the allow-everything
        // default so a residency feature (T20) can later Replace it. The active
        // TenantGateEnforcer replaces the auth package's NullTenantGateEnforcer
        // (registered by AddLatticeAuth, which runs before this) so the auth gate
        // composes tenant isolation on top of its policy decision. Replace (not
        // TryAdd) guarantees exactly one ITenantGateEnforcer resolves and it is
        // the active one.
        builder.Services.TryAddSingleton<ITenantResidencyResolver, NullTenantResidencyResolver>();
        builder.Services.TryAddSingleton<TenantGateEnforcer>();
        builder.Services.Replace(
            ServiceDescriptor.Singleton<ITenantGateEnforcer>(
                sp => sp.GetRequiredService<TenantGateEnforcer>()));

        // Signal to the core reserved-namespace guards that a cross-tenant
        // crossing is now decided by the tenant gate against delegated grants
        // (issue #6386). Without this marker the guards deny every crossing.
        builder.Services.TryAddSingleton<LatticeTenantCrossingEnforcementMarker>();

        // Replace the core null tenant-context and enumeration seams with the
        // active implementations. Both are declared in core with a no-op default
        // so a non-tenancy cluster pays nothing, and both document that "the
        // tenancy package replaces it" - registering them here is what makes that
        // true. Without the context resolver, ComposeEffectiveTreeId always took
        // the default-tenant branch and returned the caller's bare tree name
        // unchanged, so GetLatticeAsync handed every tenant the SAME physical
        // tree; without the enumeration filter, a tree-id enumeration was never
        // pruned to the active tenant. Replace (not TryAdd) deterministically
        // supersedes the core registrations regardless of registration order.
        builder.Services.Replace(
            ServiceDescriptor.Singleton<ITenantContextResolver, TenantContextResolver>());
        builder.Services.Replace(
            ServiceDescriptor.Singleton<ITenantEnumerationFilter, TenantEnumerationFilter>());

        // Replace the core null per-tenant region-standing seam with the active,
        // registry-backed resolver (issue #1714). Registering it here - with the
        // tenancy engine itself rather than with the tenant-admin facade - is what
        // keeps a region-discovery surface fail-closed: a host that runs tenancy but
        // not the control facade must still scope what it advertises to a tenant
        // caller. Replace (not TryAdd) deterministically supersedes the core
        // NullTenantRegionVisibilityResolver regardless of registration order.
        builder.Services.Replace(
            ServiceDescriptor.Singleton<ITenantRegionVisibilityResolver, TenantRegionVisibilityResolver>());

        // Per-tenant region residency (issue #1637, T20). Replace the null residency
        // seam with the active resolver, which reads its decision from an in-memory
        // per-region snapshot kept current off the core change-feed - NOT from a live
        // registry read, so the resolver stays a pure synchronous O(1) lookup even
        // when consulted inside the singleton, non-reentrant registry grain's turn
        // (same re-entrancy constraint as the placement resolver above). The
        // maintainer is registered once and exposed as an IMutationObserver so it
        // rebuilds when the sys-tenant-registry tree mutates, and a start-up warm-up
        // hosted service closes the cold-start admit-all window promptly. Replace (not
        // TryAdd) guarantees the active resolver is the one that resolves.
        builder.Services.TryAddSingleton<TenantResidencySnapshotMaintainer>();
        builder.Services.AddSingleton<IMutationObserver>(
            sp => sp.GetRequiredService<TenantResidencySnapshotMaintainer>());
        builder.Services.Replace(
            ServiceDescriptor.Singleton<ITenantResidencyResolver>(
                sp => new TenantResidencyResolver(
                    sp.GetRequiredService<TenantResidencySnapshotMaintainer>(),
                    sp.GetRequiredService<ITenantRegistry>())));
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, TenantResidencyWarmupHostedService>());

        // Replace the core null tree-placement seam with the active resolver that
        // pins a tenant's trees to its dedicated WAL provider at registration. Using
        // Replace (not TryAdd) deterministically supersedes the NullTreePlacementResolver
        // that AddLattice registered, regardless of registration order.
        builder.Services.Replace(
            ServiceDescriptor.Singleton<ITreePlacementResolver, TenantWalPlacementResolver>());

        // The active resolver reads placement from an in-memory snapshot kept
        // current off the core change-feed, NOT from a live registry read. That is
        // load-bearing: the resolver runs inside the singleton, non-reentrant
        // registry grain's RegisterAsync turn, so a live registry read would
        // re-enter the same grain and self-deadlock. Register the maintainer once
        // and expose the same instance as an IMutationObserver so it rebuilds when
        // the sys-tenant-registry tree mutates.
        builder.Services.TryAddSingleton<TenantPlacementSnapshotMaintainer>();
        builder.Services.AddSingleton<IMutationObserver>(
            sp => sp.GetRequiredService<TenantPlacementSnapshotMaintainer>());

        // Per-tenant aggregate usage accounting and quota enforcement (T8). The
        // usage store dogfoods the reserved sys-tenant-usage tree through the same
        // Orleans binary serializer and optimistic-merge path the registry uses;
        // the index maintainer folds the registry quotas and the per-cluster usage
        // slots into a warm snapshot, refreshed by observing sys-tenant-registry
        // and sys-tenant-usage mutations; the publisher rolls per-tree samples up
        // into this cluster's slot on a hysteresis-gated cadence; and the admission
        // controller enforces the folded quota on the write-admission path.
        builder.Services.AddOptions<TenantUsageAccountingOptions>();
        builder.Services.TryAddSingleton<ITenantUsageStore, TenantUsageStore>();
        builder.Services.TryAddSingleton<ITenantEnforcementScopeResolver, OptionsTenantEnforcementScopeResolver>();

        // The usage index maintainer: a per-silo singleton registered at one
        // instance three ways - as itself, as the ITenantUsageIndex the admission
        // controller reads, and as an IMutationObserver so a registry or usage
        // write refreshes the exact snapshot enforcement admits against. As with
        // the policy maintainer above, the AddSingleton<IMutationObserver>(...)
        // factory is deliberately not idempotent, so this whole block runs once.
        builder.Services.TryAddSingleton<TenantUsageIndexMaintainer>();
        builder.Services.TryAddSingleton<ITenantUsageIndex>(
            sp => sp.GetRequiredService<TenantUsageIndexMaintainer>());
        builder.Services.AddSingleton<IMutationObserver>(
            sp => sp.GetRequiredService<TenantUsageIndexMaintainer>());

        builder.Services.TryAddSingleton<TenantUsagePublisher>();

        // The cadence driver for the publisher above. Without it nothing ever calls
        // RollUpAndPublishAsync, so no usage sample lands, the admission controller
        // permanently takes its "fail open until the first sample" branch, and every
        // authored per-tenant quota is inert however small it is set (issue #1688).
        // Registered only here, so a cluster without the tenancy add-on meters
        // nothing and is byte-for-byte unchanged. Registered by concrete
        // implementation type (not a factory) so TryAddEnumerable can tell it apart
        // from the other hosted services, exactly as the rate-budget coordinator is.
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, TenantUsageMeteringService>());

        // First-class, billing-ready per-tenant overage metering (T10). The overage
        // store dogfoods the reserved sys-tenant-overage tree through the same
        // Orleans binary serializer and optimistic-merge path the usage store uses;
        // the meter accrues observed overage (usage above the steady-state cap) into
        // this cluster's grow-only counter component on the caller's cadence; and the
        // public billing reader folds every cluster's counters into a converged
        // aggregate a billing consumer can poll. Overage never sits on the warm
        // admission path. The metering cadence is driven by the usage-metering
        // hosted service registered above, which accrues overage on every metering
        // tick, whether or not that tick's usage sample is published.
        builder.Services.TryAddSingleton<ITenantOverageStore, TenantOverageStore>();
        builder.Services.TryAddSingleton<TenantOverageMeter>();
        builder.Services.TryAddSingleton<ITenantOverageBilling, LatticeTenantOverageBilling>();

        // The real admission controller overrides the core NullTenantAdmissionController
        // (registered with TryAdd). A non-Try AddSingleton appends this registration
        // after the core default, so a single ITenantAdmissionController resolve on
        // the write path returns this quota-enforcing controller.
        builder.Services.AddSingleton<ITenantAdmissionController, LatticeTenantAdmissionController>();

        // Tenant-aware backup / restore isolation (issue #1632, T15). The active
        // TenantBackupScope replaces the backup package's inert
        // NullLatticeBackupTenantScope so a capture is confined to the active
        // tenant's namespace and a restore is confined to that namespace and the
        // tenant's key quota. Replace (not TryAdd) guarantees the active scope is
        // the one that resolves regardless of add-on registration order.
        builder.Services.TryAddSingleton<TenantBackupScope>();
        builder.Services.Replace(
            ServiceDescriptor.Singleton<ILatticeBackupTenantScope>(
                sp => sp.GetRequiredService<TenantBackupScope>()));

        // Tenant-aware replication isolation (issue #1633, T16). Replace the core
        // replication package's NullReplicationTenantIsolationGate (registered by
        // AddLatticeReplication) with the active gate so the inbound apply path keeps
        // a replicated write inside its correct tenant namespace: it refuses a write
        // for a non-existent tenant or a tenant not resident in this serving region,
        // deriving ownership from the tree id and never auto-creating a tenant. It
        // consults the same ITenantRegistry and ITenantResidencyResolver as the T7
        // authoring gate, so replication and authoring share one isolation policy.
        // Replace (not TryAdd) guarantees exactly one IReplicationTenantIsolationGate
        // resolves and it is the active one. When tenancy is never added, the core
        // null default (IsActive=false) leaves replication byte-for-byte unchanged.
        builder.Services.TryAddSingleton<ReplicationTenantIsolationGate>();
        builder.Services.Replace(
            ServiceDescriptor.Singleton<IReplicationTenantIsolationGate>(
                sp => sp.GetRequiredService<ReplicationTenantIsolationGate>()));

        // Per-tenant observability dimensioning (issue #1634, T17). The source
        // composes the warm usage index (T8) and the durable overage billing seam
        // (T10) into per-tenant snapshots; the publisher hosted service samples
        // them on a TimeProvider-driven cadence, off the metric scrape path, and
        // publishes pre-built measurement arrays to the observable gauges on the
        // orleans.lattice.tenancy meter. The fail-closed read surface
        // (ITenantObservabilityView) resolves the caller's own active tenant by
        // default and exposes the all-tenant view only under an explicit,
        // gate-validated platform-operator scope assertion. The whole stack is
        // registered only here, so a cluster without tenancy publishes no tenancy
        // meter and adds no per-tenant series - the tenancy-off path is unchanged.
        builder.Services.AddOptions<TenantObservabilityOptions>();
        builder.Services.TryAddSingleton<TenantObservabilitySource>();
        builder.Services.TryAddSingleton<ITenantObservabilityView, TenantObservabilityView>();

        // The by-id usage-reading seam a control facade projects a tenant's quota
        // panel from. Unlike ITenantObservabilityView above it performs no
        // visibility check of its own - it is engine state keyed by tenant id,
        // exactly as ITenantRegistry is - so every consumer must authorize the
        // caller against the requested tenant at its own narrowest seam first.
        builder.Services.TryAddSingleton<ITenantUsageReader, TenantUsageReader>();
        builder.Services.TryAddSingleton<TenantObservabilityPublisher>();
        // Register the shared publisher singleton as a hosted service. AddSingleton
        // (not TryAddEnumerable) is required here: the host resolves IHostedService as
        // an enumerable, and a factory-form descriptor whose delegate returns the
        // IHostedService interface itself has no distinct implementation type, so
        // TryAddEnumerable rejects it as indistinguishable. The surrounding block runs
        // exactly once (guarded by TenancyRegistrationMarker above), so a plain append
        // is idempotent across repeat AddLatticeTenancy calls.
        builder.Services.AddSingleton<IHostedService>(
            sp => sp.GetRequiredService<TenantObservabilityPublisher>());

        return builder;
    }

    /// <summary>
    /// Layers an additional <see cref="LatticeTenancyOptions"/> configuration
    /// delegate. Use to adjust tenancy options after
    /// <see cref="AddLatticeTenancy"/>.
    /// </summary>
    /// <param name="builder">The silo builder.</param>
    /// <param name="configure">The options configuration delegate.</param>
    /// <returns>The same <paramref name="builder"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="builder"/> or <paramref name="configure"/> is <c>null</c>.</exception>
    public static ISiloBuilder ConfigureLatticeTenancy(
        this ISiloBuilder builder,
        Action<LatticeTenancyOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);
        builder.Services.Configure(configure);
        return builder;
    }
}
