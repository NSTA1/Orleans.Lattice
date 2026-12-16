using System.Collections.Immutable;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Options;
using Orleans.Lattice;
using Orleans.Lattice.Api.Data;
using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Backup;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Operations;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.Api.TreeAdmin;

/// <summary>
/// Default <see cref="ILatticeTreeAdmin"/> implementation. Registered as a silo
/// singleton by <c>AddLatticeTreeAdminApi</c>. It owns no admin plane of its own;
/// following <b>composition over absorption</b>, it wraps the existing schema
/// control facade (<see cref="ILatticeSchemaControl"/>) by delegation and reaches the
/// existing <b>public</b> grain surface (<see cref="ILattice"/>, <see cref="ILatticeAdmin"/>)
/// through the grain factory for read-only diagnostics, presenting one coherent
/// tree-administration surface every transport binding (gRPC, MCP) adapts over.
/// </summary>
/// <remarks>
/// <para>
/// The read-only diagnostics operations wrap public grain methods rather than
/// re-implementing shard fan-out, and each authorizes through the shared core access
/// gate before dialing the grain: the per-tree verbs require
/// <see cref="LatticeOperation.Read"/> over the whole tree, and the cluster-wide
/// storage accounting requires the distinct <see cref="LatticeOperation.Telemetry"/>
/// capability. The facade adds no bespoke authorization path; it reuses the audited
/// enforcement primitive through <see cref="TreeAdminAccessAuthorizer"/>.
/// </para>
/// <para>
/// <b>Tenant scoping.</b> Every verb that takes a caller-supplied tree id composes
/// it through <see cref="ITenantContextResolver"/> at its entry point, before the
/// reserved-namespace guard and before the authorization gate, and then uses that
/// single effective id for the guard, the gate, and the grain dial alike - so the
/// facade can never authorize one tree and administer another. A verb taking two
/// tree ids (an alias target, a snapshot destination) composes both, because
/// scoping only one would leave the other free to name a tree outside the caller's
/// namespace. Responses echo the caller's own unqualified name, so the internal
/// composition never leaks onto the wire. With tenancy off the core no-op resolver
/// returns the bare name unchanged, synchronously and without allocating, so this
/// surface is byte-for-byte identical to a non-tenant cluster.
/// </para>
/// </remarks>
internal sealed partial class LatticeTreeAdmin : ILatticeTreeAdmin, ILatticeTreeAdminOperations
{
    private readonly ILatticeSchemaControl _schemaControl;
    private readonly IGrainFactory _grainFactory;
    private readonly TreeAdminAccessAuthorizer _authorizer;
    private readonly ITenantContextResolver _tenantResolver;
    private readonly ILatticeBackupRestoreService? _restoreService;
    private readonly IViewCatalog? _viewCatalog;
    private readonly ILatticeViewFactory? _viewFactory;
    private readonly ILatticeTagIndexFactory? _tagIndexFactory;
    private readonly ITenantAdmissionController? _admission;
    private readonly LatticeOperationRunner? _operationRunner;
    private readonly RuntimeViewProjectionProviderCatalog? _viewProviders;
    private readonly ILatticeAdminAuditTrail? _audit;
    private readonly LatticeTenantCrossingEnforcementMarker? _crossingMarker;

    /// <summary>Initializes a new <see cref="LatticeTreeAdmin"/>.</summary>
    /// <param name="schemaControl">
    /// The wrapped schema-management control facade this facade composes. Must not be
    /// <c>null</c>.
    /// </param>
    /// <param name="grainFactory">
    /// The grain factory used to reach the public <see cref="ILattice"/> and
    /// <see cref="ILatticeAdmin"/> grain surface for read-only diagnostics. Must not be
    /// <c>null</c>.
    /// </param>
    /// <param name="authorizer">
    /// The fail-closed diagnostics authorization seam consulted before every read.
    /// Must not be <c>null</c>.
    /// </param>
    /// <param name="options">The facade options. Must not be <c>null</c>.</param>
    /// <param name="tenantResolver">
    /// The active-tenant context resolver that binds a caller-supplied, tenant-local
    /// tree name to the caller's own <c>t/{tenant}/{name}</c> namespace. Must not be
    /// <c>null</c>. With no tenancy add-on registered the core no-op resolver returns
    /// the bare name unchanged, so the facade behaves exactly as it did before.
    /// </param>
    /// <param name="restoreService">
    /// The optional backup/restore engine the restore verbs compose, or <c>null</c>
    /// when no backup add-on is registered on the cluster. When <c>null</c> the restore
    /// verbs throw <see cref="InvalidOperationException"/> and the restore capability
    /// probe reports <see langword="false"/>.
    /// </param>
    /// <param name="viewCatalog">
    /// The optional silo-local materialised-view catalog, or <c>null</c> when the
    /// materialised-view subsystem is not enabled on this cluster. When <c>null</c> the
    /// view administration verbs throw <see cref="InvalidOperationException"/>.
    /// </param>
    /// <param name="viewFactory">
    /// The optional materialised-view factory the view-drop verb composes, or <c>null</c>
    /// when the materialised-view subsystem is not enabled on this cluster.
    /// </param>
    /// <param name="tagIndexFactory">
    /// The optional tag-index factory the tag-index administration verbs compose, or
    /// <c>null</c> when the tag-index subsystem is not available on this cluster. It is
    /// registered by <c>AddLattice</c>, so it is present on every real host; when
    /// <c>null</c> the tag-index verbs throw <see cref="InvalidOperationException"/>.
    /// </param>
    /// <param name="admission">
    /// The optional tenant admission controller that decides whether a tree create is
    /// within the active tenant's quota, or <c>null</c> when no tenancy add-on
    /// registers one. When <c>null</c> or inactive, and for a system-origin call,
    /// creates are not quota-checked.
    /// </param>
    /// <param name="operationRunner">
    /// The core coordinator the accept-then-poll verbs of
    /// <see cref="ILatticeTreeAdminOperations"/> run on, registered by <c>AddLattice</c>,
    /// or <c>null</c> for a facade built without it. When <c>null</c> the start verbs
    /// throw <see cref="InvalidOperationException"/>.
    /// </param>
    /// <param name="viewProviders">
    /// The silo's host-registered runtime-view projection providers, registered with the
    /// view factory by <c>AddLatticeViews</c>, or <c>null</c> when the materialised-view
    /// subsystem is not enabled. When <c>null</c> the provider listing is empty.
    /// </param>
    /// <param name="auditTrail">
    /// The optional administrative audit trail, or <c>null</c> when none is registered.
    /// </param>
    /// <param name="crossingMarker">
    /// The tenancy layer's crossing-enforcement marker, or <c>null</c> when no tenancy
    /// add-on is registered. When present (and a real access gate is registered) a
    /// caller-supplied id in another tenant's <c>t/{tenant}/</c> namespace is handed to
    /// the authorizer, which decides it against the owner's delegated grants; when
    /// absent such an id is denied fail-closed.
    /// </param>
    /// <exception cref="ArgumentNullException">A required dependency is <c>null</c>.</exception>
    public LatticeTreeAdmin(
        ILatticeSchemaControl schemaControl,
        IGrainFactory grainFactory,
        TreeAdminAccessAuthorizer authorizer,
        IOptions<LatticeApiTreeAdminOptions> options,
        ITenantContextResolver tenantResolver,
        ILatticeBackupRestoreService? restoreService = null,
        IViewCatalog? viewCatalog = null,
        ILatticeViewFactory? viewFactory = null,
        ILatticeTagIndexFactory? tagIndexFactory = null,
        ITenantAdmissionController? admission = null,
        LatticeOperationRunner? operationRunner = null,
        RuntimeViewProjectionProviderCatalog? viewProviders = null,
        ILatticeAdminAuditTrail? auditTrail = null,
        LatticeTenantCrossingEnforcementMarker? crossingMarker = null)
    {
        ArgumentNullException.ThrowIfNull(schemaControl);
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(authorizer);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(tenantResolver);

        _schemaControl = schemaControl;
        _grainFactory = grainFactory;
        _authorizer = authorizer;
        _tenantResolver = tenantResolver;
        _restoreService = restoreService;
        _viewCatalog = viewCatalog;
        _viewFactory = viewFactory;
        _tagIndexFactory = tagIndexFactory;
        _admission = admission;
        _operationRunner = operationRunner;
        _viewProviders = viewProviders;
        _audit = auditTrail;
        _crossingMarker = crossingMarker;
    }

    /// <summary>
    /// Resolves the effective, tenant-scoped tree id a caller-supplied tree name
    /// addresses. This is the single composition seam of the tree-administration
    /// surface: every verb that accepts a tree id calls it once, at its entry
    /// point, and then uses the result for the reserved-namespace guard, the
    /// authorization gate, and the grain dial alike, so the facade can never
    /// authorize one tree and administer another.
    /// </summary>
    /// <param name="treeId">The caller-supplied, tenant-local tree name.</param>
    /// <param name="cancellationToken">Cancels an asynchronous tenant resolution.</param>
    /// <returns>The effective tree id to guard, authorize, and address.</returns>
    /// <remarks>
    /// The resolver's synchronously-completed result is returned unwrapped, so a
    /// cluster with tenancy off adds no allocation and no state machine here: the
    /// core no-op resolver resolves <see cref="TenantId.Default"/> synchronously
    /// and the bare name comes back unchanged (the same <see cref="string"/>
    /// reference). Awaiting an already-completed <see cref="ValueTask{TResult}"/>
    /// inside an existing <c>async</c> verb continues synchronously, so the warm
    /// path never suspends.
    /// </remarks>
    /// <exception cref="ArgumentException"><paramref name="treeId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="LatticeTenantAccessDeniedException">
    /// The resolver denied the operation (no valid active tenant).
    /// </exception>
    private ValueTask<string> EffectiveTreeIdAsync(string treeId, CancellationToken cancellationToken)
    {
        // Guarded here as well as inside the core helper so the rejection names
        // this facade's own parameter rather than the helper's 'treeName'.
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        return _tenantResolver.ResolveEffectiveTreeIdAsync(treeId, cancellationToken);
    }

    /// <summary>
    /// Consults the registered <see cref="ITenantAdmissionController"/> for the
    /// caller's active tenant and refuses a create the tenant's quota does not
    /// admit. Completely inert unless the tenancy add-on is registered: with no
    /// controller in DI, or an inactive one, this is a single null / bool read and
    /// allocates nothing, so a non-tenancy host is unaffected.
    /// </summary>
    /// <remarks>
    /// Must be called only after the tree-admin authorizer has admitted the call.
    /// The active tenant is a client-supplied assertion, and charging a quota to a
    /// tenant the caller has not been shown to belong to would let an unauthorized
    /// caller drain a victim's budget and read its usage back out of the refusal.
    /// </remarks>
    /// <param name="effectiveTreeId">The composed, tenant-scoped tree id being created.</param>
    /// <param name="cancellationToken">Cancels the admission evaluation.</param>
    /// <exception cref="LatticeTenantAccessDeniedException">The tenant's quota does not admit the create.</exception>
    private async ValueTask AdmitTenantCreateAsync(string effectiveTreeId, CancellationToken cancellationToken)
    {
        var admission = _admission;
        if (admission is not { IsActive: true } || LatticeAccessGateContext.IsSystemOrigin)
        {
            return;
        }

        var tenant = LatticeActiveTenantContext.Current ?? TenantId.Default;

        // The real controller throws LatticeQuotaExceededException on a breach; a
        // plain refusal is treated as fail-closed, matching the tenant-scoped facade.
        //
        // The controller is handed a callback rather than a count so that the
        // authoritative read happens only if it has a tree-count ceiling to
        // enforce. Counting from the registry - rather than from the tenant's
        // metered usage sample - is what makes MaxTreeCount actually bind: the
        // sample is published on a cadence and is absent entirely for a tenant that
        // has never been metered, so a controller deciding on it alone admits a new
        // tenant's creates without limit and lets an established tenant overshoot
        // by a whole metering interval's worth of concurrent creates.
        if (!await admission
                .IsTreeCreateAdmittedAsync(tenant, effectiveTreeId, CountTenantTreesAsync, cancellationToken)
                .ConfigureAwait(false))
        {
            throw new LatticeTenantAccessDeniedException(
                $"Tenant '{tenant}' is not admitted to create tree '{effectiveTreeId}': the tenant's quota would be exceeded.");
        }

        async ValueTask<long> CountTenantTreesAsync(CancellationToken ct)
        {
            // The registry is reserved infrastructure, so the count is read under a
            // system-origin scope exactly as the tenancy layer's own metering pass
            // reads it. Prefix-scoped to the tenant's own contiguous key range
            // rather than enumerating the whole cluster catalog.
            using var origin = LatticeAccessGateContext.EnterSystemOrigin();
            var ids = await _grainFactory
                .GetLatticeRegistry()
                .GetAllTreeIdsAsync(LatticeTenantTrees.ComposePrefix(tenant))
                .ConfigureAwait(false);
            return ids.Count;
        }
    }

    /// <summary>
    /// Admits an alias assignment against the tenant's tree quota when, and only
    /// when, it adds a registry row: an alias onto a logical id that has no row is
    /// charged exactly as a create through <see cref="AdmitTenantCreateAsync"/>,
    /// and a re-point of an existing logical id is not charged. Inert, with no
    /// registry read, unless an active admission controller applies to the caller.
    /// </summary>
    /// <remarks>Must be called only after the alias's authorizations have admitted the call.</remarks>
    /// <param name="effectiveTreeId">The composed, tenant-scoped logical tree id being aliased.</param>
    /// <param name="cancellationToken">Cancels the admission evaluation.</param>
    /// <exception cref="LatticeTenantAccessDeniedException">The tenant's quota does not admit the new logical id.</exception>
    private async ValueTask AdmitTenantAliasAsync(string effectiveTreeId, CancellationToken cancellationToken)
    {
        if (_admission is not { IsActive: true } || LatticeAccessGateContext.IsSystemOrigin)
        {
            return;
        }

        var exists = await _grainFactory.GetLatticeRegistry().ExistsAsync(effectiveTreeId).ConfigureAwait(false);
        if (!exists)
        {
            await AdmitTenantCreateAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Scopes a caller-supplied materialised-view name to the caller's active
    /// tenant, so two tenants using the same unqualified view name address
    /// different maintainers and different view trees.
    /// </summary>
    /// <remarks>
    /// A view name is scoped exactly as a tree name is, through the same audited
    /// seam: the composed view tree id derives from the name, so scoping the name
    /// is what places the tree inside the tenant's own structural namespace. With
    /// tenancy off the core no-op resolver returns the bare name unchanged (the
    /// same <see cref="string"/> reference), so nothing changes. A caller cannot
    /// smuggle a tenant segment in, because <c>ViewNameValidator</c> rejects a
    /// name containing <c>/</c> at every creation seam.
    /// </remarks>
    /// <param name="viewName">The caller-supplied view name.</param>
    /// <param name="cancellationToken">Cancels an asynchronous tenant resolution.</param>
    /// <returns>The effective, tenant-scoped view name.</returns>
    /// <exception cref="ArgumentException"><paramref name="viewName"/> is <c>null</c> or empty.</exception>
    /// <exception cref="LatticeTenantAccessDeniedException">
    /// The resolver denied the operation (no valid active tenant).
    /// </exception>
    private ValueTask<string> EffectiveViewNameAsync(string viewName, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(viewName);
        return _tenantResolver.ResolveEffectiveTreeIdAsync(viewName, cancellationToken);
    }

    /// <inheritdoc />
    public async Task<LatticeTreeAdminCapabilities> ProbeCapabilitiesAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);

        // Composed first, so every capability below is probed against the tree the
        // caller would actually operate on - a capability report for a different
        // tree than the verbs address would be worse than none at all.
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);

        // Composition, not absorption: the schema portion of the tree-administration
        // capability report is delegated to the wrapped schema facade, which
        // evaluates its own fail-closed gates with no side effects.
        var schema = await _schemaControl
            .ProbeCapabilitiesAsync(effectiveTreeId, cancellationToken)
            .ConfigureAwait(false);

        // The read-only diagnostics capability is probed through the same fail-closed
        // gate the diagnostics verbs use, with no side effects.
        var canViewDiagnostics = await _authorizer
            .IsTreeReadAuthorizedAsync(effectiveTreeId, cancellationToken)
            .ConfigureAwait(false);

        // The lifecycle administration capability is probed through the same
        // fail-closed Admin gate the mutating lifecycle verbs use, with no side effects.
        var canAdministerTree = await _authorizer
            .IsTreeAdminAuthorizedAsync(effectiveTreeId, cancellationToken)
            .ConfigureAwait(false);

        // The irreversible / structural lifecycle capability is probed through its
        // own distinct fail-closed gate (TreeLifecycle), which Admin does not confer,
        // with no side effects.
        var canManageTreeLifecycle = await _authorizer
            .IsTreeLifecycleAuthorizedAsync(effectiveTreeId, cancellationToken)
            .ConfigureAwait(false);

        // The bulk-load capability is probed through its own distinct fail-closed
        // gate (BulkLoad), which neither Admin nor TreeLifecycle confers, with no
        // side effects.
        var canBulkLoad = await _authorizer
            .IsBulkLoadAuthorizedAsync(effectiveTreeId, cancellationToken)
            .ConfigureAwait(false);

        // The restore capability is probed through its own distinct fail-closed gate
        // (Restore) with no side effects, and only when a backup/restore engine is
        // actually registered - the surface never advertises a restore the cluster
        // cannot serve.
        var canRestore = _restoreService is not null
            && await _authorizer
                .IsRestoreAuthorizedAsync(effectiveTreeId, cancellationToken)
                .ConfigureAwait(false);

        // The cluster-wide Telemetry capability does not depend on the tree; it is
        // probed through the same fail-closed gate the storage-usage read uses, so a
        // surface can decide on estate-wide figures without paying for that read.
        var canViewClusterTelemetry = await _authorizer
            .IsClusterTelemetryAuthorizedAsync(cancellationToken)
            .ConfigureAwait(false);

        return new LatticeTreeAdminCapabilities
        {
            TreeId = treeId,
            CanAdministerTree = canAdministerTree,
            CanManageTreeLifecycle = canManageTreeLifecycle,
            CanViewDiagnostics = canViewDiagnostics,
            CanBulkLoad = canBulkLoad,
            CanRestore = canRestore,
            CanViewClusterTelemetry = canViewClusterTelemetry,
            Schema = schema,
        };
    }

    /// <inheritdoc />
    public async Task<TreeHotnessReport> GetShardHotnessAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var report = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .DiagnoseAsync(deep: false, cancellationToken)
            .ConfigureAwait(false);

        var shards = ImmutableArray.CreateBuilder<ShardHotnessSnapshot>(report.Shards.Length);
        long totalReads = 0;
        long totalWrites = 0;
        double totalOps = 0;
        foreach (var shard in report.Shards)
        {
            totalReads += shard.Reads;
            totalWrites += shard.Writes;
            totalOps += shard.OpsPerSecond;
            shards.Add(new ShardHotnessSnapshot
            {
                ShardIndex = shard.ShardIndex,
                Reads = shard.Reads,
                Writes = shard.Writes,
                OpsPerSecond = shard.OpsPerSecond,
                WindowSeconds = shard.HotnessWindow.TotalSeconds,
            });
        }

        return new TreeHotnessReport
        {
            TreeId = treeId,
            ShardCount = report.ShardCount,
            TotalReads = totalReads,
            TotalWrites = totalWrites,
            TotalOpsPerSecond = totalOps,
            SampledAt = report.SampledAt,
            Shards = shards.MoveToImmutable(),
        };
    }

    /// <inheritdoc />
    public async Task<TreeAdminDiagnosticReport> GetDiagnosticsAsync(
        string treeId, bool deep = false, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var report = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .DiagnoseAsync(deep, cancellationToken)
            .ConfigureAwait(false);

        var shards = ImmutableArray.CreateBuilder<ShardDiagnosticSnapshot>(report.Shards.Length);
        foreach (var shard in report.Shards)
        {
            shards.Add(new ShardDiagnosticSnapshot
            {
                ShardIndex = shard.ShardIndex,
                Depth = shard.Depth,
                RootIsLeaf = shard.RootIsLeaf,
                LiveKeys = shard.LiveKeys,
                Tombstones = shard.Tombstones,
                TombstoneRatio = shard.TombstoneRatio,
                OpsPerSecond = shard.OpsPerSecond,
                Reads = shard.Reads,
                Writes = shard.Writes,
                WindowSeconds = shard.HotnessWindow.TotalSeconds,
                SplitInProgress = shard.SplitInProgress,
                BulkOperationPending = shard.BulkOperationPending,
            });
        }

        return new TreeAdminDiagnosticReport
        {
            TreeId = treeId,
            ShardCount = report.ShardCount,
            VirtualShardCount = report.VirtualShardCount,
            TotalLiveKeys = report.TotalLiveKeys,
            TotalTombstones = report.TotalTombstones,
            Deep = report.Deep,
            RecentSplitCount = report.RecentSplits.Length,
            SampledAt = report.SampledAt,
            Shards = shards.MoveToImmutable(),
        };
    }

    /// <inheritdoc />
    public async Task<ShardMapInspection> InspectShardMapAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Force-refreshed: the tree's stateless worker caches its routing per
        // activation, a reshard does not invalidate that cache, and this read
        // meets no stale-routing refusal that would. An unforced read went on
        // reporting the pre-reshard map - version 0 and the old shard count -
        // while the registry held the new one (#4146).
        var routing = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .GetRoutingAsync(forceRefresh: true, cancellationToken)
            .ConfigureAwait(false);

        var physical = routing.Map.GetPhysicalShardIndices();
        var indices = ImmutableArray.CreateBuilder<int>(physical.Count);
        // Indexed loop over the IReadOnlyList<int> avoids boxing an interface
        // enumerator (the backing list's struct enumerator would box through
        // IReadOnlyList<int>); GetPhysicalShardIndices returns an indexable list.
        for (var i = 0; i < physical.Count; i++)
        {
            indices.Add(physical[i]);
        }
        indices.Sort();
        var sorted = indices.MoveToImmutable();

        // Count the virtual slots each shard owns, position for position with
        // the sorted indices; every slot names one of them.
        var slotCounts = new int[sorted.Length];
        foreach (var shard in routing.Map.Slots)
        {
            var position = sorted.BinarySearch(shard);
            if (position >= 0)
            {
                slotCounts[position]++;
            }
        }

        return new ShardMapInspection
        {
            TreeId = treeId,
            PhysicalTreeId = routing.PhysicalTreeId,
            VirtualShardCount = routing.Map.VirtualShardCount,
            PhysicalShardCount = physical.Count,
            MapVersion = routing.Map.Version,
            PhysicalShardIndices = sorted,
            SlotCounts = ImmutableCollectionsMarshal.AsImmutableArray(slotCounts),
        };
    }

    /// <inheritdoc />
    public async Task<ShardProjectionDigestReport> GetProjectionDigestAsync(
        string treeId, int shardIndex, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentOutOfRangeException.ThrowIfNegative(shardIndex);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var digest = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .GetLeafProjectionDigestAsync(shardIndex, cancellationToken)
            .ConfigureAwait(false);

        return new ShardProjectionDigestReport
        {
            TreeId = treeId,
            ShardIndex = shardIndex,
            HashHex = Convert.ToHexStringLower(digest.Hash),
            EntryCount = digest.EntryCount,
            CheckpointOffset = digest.CheckpointOffset,
            Version = digest.Version,
        };
    }

    /// <inheritdoc />
    public async Task<TreeStatsReport> GetTreeStatsAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var tree = _grainFactory.GetGrain<ILattice>(effectiveTreeId);

        // Probe the catalogue before routing into the tree. Diagnostics and storage
        // accounting both fan out through the shard roots, and activating those
        // grains lazily seeds a durable registration for a tree that has none - so
        // reading the statistics of a name nobody created would create it. An
        // unregistered (or unreadable) tree reports a zeroed snapshot instead,
        // which is also what a freshly created empty tree reports.
        if (!await tree.TreeExistsAsync(cancellationToken).ConfigureAwait(false))
        {
            return new TreeStatsReport
            {
                TreeId = treeId,
                SampledAt = DateTimeOffset.UtcNow,
            };
        }

        var diagnosticsTask = tree.DiagnoseAsync(deep: false, cancellationToken);
        var storageTask = tree.GetStorageUsageAsync(cancellationToken);
        await Task.WhenAll(diagnosticsTask, storageTask).ConfigureAwait(false);
        var diagnostics = await diagnosticsTask.ConfigureAwait(false);
        var storage = await storageTask.ConfigureAwait(false);

        return new TreeStatsReport
        {
            TreeId = treeId,
            ShardCount = diagnostics.ShardCount,
            VirtualShardCount = diagnostics.VirtualShardCount,
            TotalLiveKeys = diagnostics.TotalLiveKeys,
            TotalTombstones = diagnostics.TotalTombstones,
            LeafStateBytes = storage.LeafStateBytes,
            SnapshotBytes = storage.SnapshotBytes,
            WalRetainedBytes = storage.WalRetainedBytes,
            TotalBytes = storage.TotalBytes,
            PartialStorage = storage.Partial,
            StaleStorage = storage.Stale,
            SampledAt = storage.SampledAt,
        };
    }

    /// <inheritdoc />
    public async Task<ClusterStorageUsageSummary> GetStorageUsageAsync(
        bool deep = false, CancellationToken cancellationToken = default)
    {
        await _authorizer.AuthorizeClusterTelemetryAsync(cancellationToken).ConfigureAwait(false);

        var admin = _grainFactory.GetGrain<ILatticeAdmin>(LatticeConstants.AdminGrainKey);
        var report = deep
            ? await admin.RefreshStorageUsageAsync(cancellationToken).ConfigureAwait(false)
            : await admin.GetTotalStorageUsageAsync(cancellationToken).ConfigureAwait(false);

        var trees = ImmutableArray.CreateBuilder<TreeStorageUsageSnapshot>(report.Trees.Length);
        foreach (var tree in report.Trees)
        {
            trees.Add(new TreeStorageUsageSnapshot
            {
                TreeId = tree.TreeId,
                WalRetainedBytes = tree.WalRetainedBytes,
                SnapshotBytes = tree.SnapshotBytes,
                LeafStateBytes = tree.LeafStateBytes,
                TotalBytes = tree.TotalBytes,
                Partial = tree.Partial,
                LiveKeys = tree.LiveKeys,
                SampledAt = tree.SampledAt,
                Stale = tree.Stale,
            });
        }

        return new ClusterStorageUsageSummary
        {
            TreeCount = report.TreeCount,
            WalRetainedBytes = report.WalRetainedBytes,
            SnapshotBytes = report.SnapshotBytes,
            LeafStateBytes = report.LeafStateBytes,
            TotalBytes = report.TotalBytes,
            Partial = report.Partial,
            Stale = report.Stale,
            Deep = deep,
            SampledAt = report.SampledAt,
            Trees = trees.MoveToImmutable(),
        };
    }

    /// <inheritdoc />
    public async Task<TreeCreationResult> CreateTreeAsync(
        string treeId,
        int? shardCount = null,
        int? maxLeafKeys = null,
        int? maxInternalChildren = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        if (shardCount is { } sc)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(sc);
        }
        if (maxLeafKeys is { } mlk)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(mlk);
        }
        if (maxInternalChildren is { } mic)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(mic);
        }
        await _authorizer.AuthorizeTreeAdminAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Count the create against the tenant's quota - MaxTreeCount in particular -
        // before it is applied. This is the narrowest seam every create funnels
        // through: the tenant-scoped facade delegates here, and this facade is
        // itself tenant-aware (EffectiveTreeIdAsync composed the caller's active
        // tenant into the id above), so a tenant reaching it directly was creating
        // trees inside its own namespace with no ceiling at all - the one quota
        // dimension whose whole purpose is to bound tree creation did not bind at
        // the point of creation.
        //
        // Strictly after authorization, never before: the tenant comes from the
        // ambient active-tenant assertion, which is client-supplied and validated
        // only by the authorizer above, so charging first would let an unauthorized
        // caller consume a named victim's quota and rate budget and read its usage
        // and ceiling back out of the resulting quota exception.
        await AdmitTenantCreateAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var registry = _grainFactory.GetLatticeRegistry();

        // Idempotent create: registering a tree that already exists is a registry
        // no-op that preserves the existing configuration, so the caller-supplied
        // sizing is honoured only on first registration. One registry call reports
        // whether this call created the tree and returns the effective
        // (default-seeded or preserved) entry, in place of an existence probe, the
        // register and a re-read - three serial hops on the registry singleton.
        var entry = (shardCount is null && maxLeafKeys is null && maxInternalChildren is null)
            ? null
            : new TreeRegistryEntry
            {
                ShardCount = shardCount,
                MaxLeafKeys = maxLeafKeys,
                MaxInternalChildren = maxInternalChildren,
            };

        var (created, effective) = await registry.RegisterAndGetEntryAsync(effectiveTreeId, entry).ConfigureAwait(false);

        return new TreeCreationResult
        {
            TreeId = treeId,
            Created = created,
            ShardCount = effective?.ShardCount ?? LatticeConstants.DefaultShardCount,
            MaxLeafKeys = effective?.MaxLeafKeys ?? LatticeConstants.DefaultMaxLeafKeys,
            MaxInternalChildren = effective?.MaxInternalChildren ?? LatticeConstants.DefaultMaxInternalChildren,
        };
    }

    /// <inheritdoc />
    public async Task<TreeExistenceResult> CheckTreeExistsAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var exists = await _grainFactory.GetLatticeRegistry()
            .ExistsAsync(effectiveTreeId)
            .ConfigureAwait(false);

        return new TreeExistenceResult
        {
            TreeId = treeId,
            Exists = exists,
        };
    }

    /// <inheritdoc />
    public async Task<TreeAliasResolution> SetTreeAliasAsync(
        string treeId, string physicalTreeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentException.ThrowIfNullOrEmpty(physicalTreeId);

        // BOTH ids are caller-supplied and BOTH name a tree, so both are composed:
        // scoping only the logical id would let a tenant point its own alias at a
        // bare, cluster-global (or another tenant's) physical tree and read through
        // it - a cross-tenant crossing dressed up as an alias. The guard then runs
        // on both composed ids, so an explicitly-qualified id naming a namespace the
        // caller does not own is refused on either side.
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        var effectivePhysicalTreeId =
            await EffectiveTreeIdAsync(physicalTreeId, cancellationToken).ConfigureAwait(false);

        ThrowIfReserved(effectiveTreeId);
        ThrowIfReserved(effectivePhysicalTreeId, nameof(physicalTreeId));
        if (string.Equals(effectiveTreeId, effectivePhysicalTreeId, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                "The physical tree id must differ from the logical tree id.", nameof(physicalTreeId));
        }
        // The alias is recorded to the admin audit trail (#3638), filed under the
        // owning tenant's partition for a tenant tree, anchored at the logical tree's
        // registry row, which every alias write rewrites.
        var audit = new LatticeAdminAuditRequest(
            LatticeAdminAuditAction.AliasSet,
            LatticeTenantTrees.TryGetTenant(effectiveTreeId, out var owner)
                ? LatticeAdminAuditRequest.TenantScope(owner.Value!)
                : LatticeAdminAuditRequest.ClusterScope,
            LatticeAdminAuditTargetKind.Alias,
            effectiveTreeId,
            new LatticeAdminAuditAnchor(LatticeConstants.RegistryTreeId, effectiveTreeId),
            new Dictionary<string, string>(1, StringComparer.Ordinal) { ["physicalTreeId"] = effectivePhysicalTreeId });
        await LatticeAdminAudit
            .AuthorizeAsync(
                _audit,
                audit,
                async ct =>
                {
                    await _authorizer.AuthorizeTreeAdminAsync(effectiveTreeId, ct).ConfigureAwait(false);

                    // The alias TARGET is a second, independent authorization boundary, and it is
                    // the one that decides where the data plane actually lands. Every data-plane
                    // gate - LatticeGrain's access-gate enforcement, and the access-gate request
                    // this facade's own verbs build - is evaluated against the LOGICAL tree id,
                    // *before* the registry resolves the alias; the physical shard and leaf grains
                    // deliberately enforce no policy of their own because they are documented as
                    // reachable only through an already-authorized logical identity. Authorizing
                    // only the logical id therefore transplants an authorized logical identity
                    // onto an arbitrary physical tree: a caller holding Admin on a single tree it
                    // legitimately owns could alias that tree onto a tree it holds nothing on and
                    // then read and rewrite the target's contents through the ordinary data-plane
                    // surface, under its own tree's policy.
                    //
                    // The registry's own ThrowIfAliasEscalatesNamespace guard is namespace-shaped
                    // (it refuses a '_lattice_' target, an ordinary -> 'sys-' crossing, and a
                    // foreign-tenant target), so two ordinary same-namespace ids pass it
                    // unconditionally - which is exactly the ordinary-to-ordinary case this check
                    // closes. It mirrors the assertion the backup engine already makes at its own
                    // alias-swap seam (LatticeBackupRestoreService.AssertPhysicalBelongsToTargetAsync).
                    await _authorizer.AuthorizeTreeAdminAsync(effectivePhysicalTreeId, ct).ConfigureAwait(false);
                },
                cancellationToken)
            .ConfigureAwait(false);

        // An alias onto a logical id with no registry row adds a row, which is what
        // MaxTreeCount bounds, so it is admitted exactly as a create (#5333): the same
        // authoritative count, charged for the composed logical id, strictly after
        // both authorizations and before the registry write. A re-point of an existing
        // logical id rewrites its row and is not charged, so a tenant at its cap can
        // still move an alias. Decided in spec/tenant-quotas/RefinementTreeCount.md.
        await AdmitTenantAliasAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Routing reads the shard map under the logical id, so the target's map is
        // carried onto the logical entry in the same registry write as the alias
        // (#4263, #4336), and the previous copy is armed to redirect routing
        // activations that still cache it onto the target.
        await LatticeAdminAudit
            .RunAsync(
                _audit,
                audit,
                ct => AliasCutoverShardMaps.CarryAcrossExplicitAliasAsync(
                    _grainFactory,
                    effectiveTreeId,
                    effectivePhysicalTreeId,
                    ct),
                cancellationToken)
            .ConfigureAwait(false);

        // Both registry writers on this path (SetAliasAsync for a re-set,
        // SwapAliasAsync for a move) stamp exactly this physical id onto the
        // logical row, and a refused write throws, so the alias this call
        // established is known without a post-write ResolveAsync round trip.
        return new TreeAliasResolution
        {
            TreeId = treeId,
            PhysicalTreeId = effectivePhysicalTreeId,
            IsAliased = true,
        };
    }

    /// <inheritdoc />
    public async Task<TreeAliasResolution> ResolveTreeAliasAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var resolved = await _grainFactory.GetLatticeRegistry()
            .ResolveAsync(effectiveTreeId)
            .ConfigureAwait(false);

        return new TreeAliasResolution
        {
            TreeId = treeId,
            PhysicalTreeId = resolved,
            IsAliased = !string.Equals(effectiveTreeId, resolved, StringComparison.Ordinal),
        };
    }

    /// <inheritdoc />
    public async Task<TreeConfigurationReport> GetTreeConfigAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var entry = await _grainFactory.GetLatticeRegistry()
            .GetEntryAsync(effectiveTreeId)
            .ConfigureAwait(false);

        return ProjectConfig(treeId, entry);
    }

    /// <inheritdoc />
    public async Task<TreeConfigurationReport> SetTreeConfigAsync(
        string treeId, TreeConfigurationUpdate update, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentNullException.ThrowIfNull(update);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        if (update.ApplyHistoryRetention && update.HistoryRetentionWindowTicks is { } ticks)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ticks);
        }
        if (update.ApplyWalMaxRetainedBytes && update.WalMaxRetainedBytes is { } ceiling)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ceiling);
        }
        await _authorizer.AuthorizeTreeAdminAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var registry = _grainFactory.GetLatticeRegistry();

        if (update.ApplyPublishEvents)
        {
            await registry.SetPublishEventsAsync(effectiveTreeId, update.PublishEvents).ConfigureAwait(false);
        }
        if (update.ApplyMaintainProjectionDigest)
        {
            await registry.SetMaintainProjectionDigestAsync(effectiveTreeId, update.MaintainProjectionDigest).ConfigureAwait(false);
        }
        if (update.ApplyHistoryRetention)
        {
            var window = update.HistoryRetentionWindowTicks is { } t ? TimeSpan.FromTicks(t) : (TimeSpan?)null;
            await registry.SetHistoryRetentionAsync(effectiveTreeId, update.HistoryRetentionMode, window).ConfigureAwait(false);
        }
        if (update.ApplyWalMaxRetainedBytes)
        {
            await registry.SetWalMaxRetainedBytesAsync(effectiveTreeId, update.WalMaxRetainedBytes).ConfigureAwait(false);
        }

        var entry = await registry.GetEntryAsync(effectiveTreeId).ConfigureAwait(false);
        return ProjectConfig(treeId, entry);
    }

    /// <inheritdoc />
    public async Task<TreeShardMapView> GetShardMapAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var map = await _grainFactory.GetLatticeRegistry()
            .GetShardMapAsync(effectiveTreeId)
            .ConfigureAwait(false);

        if (map is null)
        {
            return new TreeShardMapView { TreeId = treeId, HasCustomMap = false };
        }

        var physical = map.GetPhysicalShardIndices();
        var indices = ImmutableArray.CreateBuilder<int>(physical.Count);
        // Indexed loop over IReadOnlyList<int> avoids boxing an interface enumerator.
        for (var i = 0; i < physical.Count; i++)
        {
            indices.Add(physical[i]);
        }
        indices.Sort();

        return new TreeShardMapView
        {
            TreeId = treeId,
            HasCustomMap = true,
            MapVersion = map.Version,
            VirtualShardCount = map.VirtualShardCount,
            PhysicalShardCount = physical.Count,
            PhysicalShardIndices = indices.MoveToImmutable(),
        };
    }

    /// <inheritdoc />
    public async Task<TreeDeletionStatus> DeleteTreeAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeTreeLifecycleAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Wrap the public ILattice verb so the tree's own guards (system-tree,
        // protected-view, materialised-view-source) and internal-origin marker are
        // inherited rather than duplicated. The core re-enforces TreeLifecycle.
        await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .DeleteTreeAsync(cancellationToken)
            .ConfigureAwait(false);

        return await ReadStatusAsync(effectiveTreeId, treeId).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeDeletionStatus> RecoverTreeAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeTreeLifecycleAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .RecoverTreeAsync(cancellationToken)
            .ConfigureAwait(false);

        return await ReadStatusAsync(effectiveTreeId, treeId).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeDeletionStatus> PurgeTreeAsync(
        string treeId, bool confirm, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        if (!confirm)
        {
            throw new ArgumentException(
                "The irreversible tree purge must be explicitly confirmed by passing confirm=true.",
                nameof(confirm));
        }
        await _authorizer.AuthorizeTreeLifecycleAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .PurgeTreeAsync(cancellationToken)
            .ConfigureAwait(false);

        return await ReadStatusAsync(effectiveTreeId, treeId).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeDeletionStatus> GetTreeDeletionStatusAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        return await ReadStatusAsync(effectiveTreeId, treeId).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeBulkLoadSession> BeginBulkLoadAsync(
        string treeId, string operationId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        ThrowIfInvalidOperationId(operationId);
        await _authorizer.AuthorizeBulkLoadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Bulk-load is a bottom-up tree-creation primitive, so require the target to
        // start empty: an "already exists / has data" is surfaced as a distinct, typed
        // TreeNotEmptyException rather than a silent right-edge append. The per-shard
        // projection distinguishes an empty tree from a populated one; a tree carrying
        // only tombstones is likewise treated as non-empty. The probe must be deep:
        // the shallow projection only counts live keys (it never populates
        // TotalTombstones), so a shallow probe would let an all-deleted, tombstone-only
        // tree masquerade as empty. Deep is not asymptotically dearer here - both modes
        // walk the whole leaf chain; deep just reads per-leaf stats (live + tombstones)
        // instead of a live-only count.
        //
        // The probe is a correctness decision, so it must not be answered from the
        // diagnostics cache (LatticeOptions.DiagnosticsCacheTtl, default 5 s). A deep
        // report cached while the tree was still empty - by an earlier begin, or by
        // any other DiagnoseAsync caller - would otherwise admit a second session onto
        // a tree that chunks have since been grafted onto. Dropping the cached reports
        // first forces the gated DiagnoseAsync below to sample the shards afresh.
        await _grainFactory.GetGrain<ILatticeStats>(effectiveTreeId)
            .InvalidateAsync()
            .ConfigureAwait(false);
        var diagnostics = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .DiagnoseAsync(deep: true, cancellationToken)
            .ConfigureAwait(false);
        if (diagnostics.TotalLiveKeys > 0 || diagnostics.TotalTombstones > 0)
        {
            throw new TreeNotEmptyException(treeId);
        }

        // The diagnostics fan-out contains a faulting shard as an all-zero report
        // rather than failing the whole report, so zero totals prove emptiness only
        // when every shard was actually sampled. Fail closed on any shard that was
        // not: it may hold the data that makes this tree non-empty.
        if (!diagnostics.Shards.IsDefault)
        {
            foreach (var shard in diagnostics.Shards)
            {
                if (shard.SampleFailed)
                {
                    throw new InvalidOperationException(
                        $"Cannot begin a bulk load on tree '{treeId}': shard {shard.ShardIndex} could not be sampled, " +
                        "so the tree cannot be verified empty. Retry once the shard is reachable.");
                }
            }
        }

        return new TreeBulkLoadSession { TreeId = treeId, OperationId = operationId };
    }

    /// <inheritdoc />
    public async Task<TreeBulkLoadChunkAck> AppendBulkLoadAsync(
        string treeId,
        string operationId,
        long chunkIndex,
        IReadOnlyList<DataEntry> entries,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        ThrowIfInvalidOperationId(operationId);
        ArgumentNullException.ThrowIfNull(entries);
        ArgumentOutOfRangeException.ThrowIfNegative(chunkIndex);
        await _authorizer.AuthorizeBulkLoadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Validate strict ascending key order within the chunk and project onto the
        // core entry shape in a single pass. An out-of-order chunk is rejected before
        // any grain call, so no partial data is grafted.
        var pairs = new List<KeyValuePair<string, byte[]>>(entries.Count);
        string? previousKey = null;
        foreach (var entry in entries)
        {
            var key = entry.Key;
            ArgumentException.ThrowIfNullOrEmpty(key);
            if (previousKey is not null && string.CompareOrdinal(key, previousKey) <= 0)
            {
                throw new BulkLoadOrderException(treeId, chunkIndex, key, previousKey);
            }
            previousKey = key;
            pairs.Add(new KeyValuePair<string, byte[]>(key, entry.Value ?? []));
        }

        var accepted = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .BulkAppendChunkAsync($"{operationId}/{chunkIndex}", pairs, cancellationToken)
            .ConfigureAwait(false);

        return new TreeBulkLoadChunkAck
        {
            TreeId = treeId,
            OperationId = operationId,
            ChunkIndex = chunkIndex,
            AcceptedEntryCount = accepted,
            NextChunkIndex = chunkIndex + 1,
        };
    }

    /// <inheritdoc />
    public async Task<TreeBulkLoadResult> CommitBulkLoadAsync(
        string treeId, string operationId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        ThrowIfInvalidOperationId(operationId);
        await _authorizer.AuthorizeBulkLoadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Commit is the caller's explicit end-of-stream marker; the grafted chunks are
        // already durable, so this persists nothing further and just reports the tree's
        // observed live-key count for a client-side sanity check. CountAsync is used in
        // preference to DiagnoseAsync because the shallow diagnostic report is cached for
        // LatticeOptions.DiagnosticsCacheTtl (default 5 s): the emptiness probe in
        // BeginBulkLoadAsync populates that cache with a zero count, so a begin/append/
        // commit sequence completing inside the TTL would otherwise report a stale 0.
        //
        // The cached reports are dropped as well (issue #5460): a statistics read
        // made while the chunks landed - the Explorer polls its tree header through
        // one - would otherwise go on answering the pre-commit count for up to the
        // TTL, so a read straight after commit could report fewer keys than were
        // loaded.
        await _grainFactory.GetGrain<ILatticeStats>(effectiveTreeId)
            .InvalidateAsync()
            .ConfigureAwait(false);
        var liveKeys = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .CountAsync(cancellationToken)
            .ConfigureAwait(false);

        return new TreeBulkLoadResult
        {
            TreeId = treeId,
            OperationId = operationId,
            TotalLiveKeys = liveKeys,
        };
    }

    /// <inheritdoc />
    public async Task<TreeRestoreResult> RestoreTreeAsync(
        string treeId,
        string backupId,
        string? operationId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentException.ThrowIfNullOrEmpty(backupId);
        if (operationId is not null)
        {
            ArgumentException.ThrowIfNullOrEmpty(operationId);
        }
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeRestoreAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var service = RequireRestoreService();

        // Force ShadowCutover: a tree-administration restore installs into a fresh
        // shadow physical tree and cuts the alias over atomically, so the restore is
        // online and reversible via RevertTreeRestoreAsync. The backup engine
        // re-enforces the Restore capability for the target scope fail-closed.
        var request = new LatticeRestoreRequest(
            backupId,
            targetTreeId: effectiveTreeId,
            mode: LatticeRestoreMode.ShadowCutover,
            operationId: operationId);

        var result = await service.RestoreAsync(request, cancellationToken).ConfigureAwait(false);

        // The result echoes the caller's own unqualified name, so the composition
        // never leaks onto the wire. RevertTreeRestoreAsync re-composes it, which
        // also means a revert only ever succeeds under the same active tenant that
        // performed the restore.
        return ToRestoreResult(result, treeId);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<TreeRestoreResult>> RestoreTreeSetAsync(
        string setId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(setId);

        // No facade-level whole-tree authorization: a set spans multiple member trees,
        // so the restore engine authorizes each member's Restore scope fail-closed as
        // it applies it. A single whole-tree gate here would be neither sufficient nor
        // correct for the multi-tree unit.
        var service = RequireRestoreService();

        var results = await service.RestoreSetAsync(setId, cancellationToken).ConfigureAwait(false);
        var projected = new List<TreeRestoreResult>(results.Count);
        foreach (var result in results)
        {
            projected.Add(ToRestoreResult(result));
        }

        return projected;
    }

    /// <inheritdoc />
    public async Task RevertTreeRestoreAsync(
        TreeRestoreResult restore,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(restore);

        // The DTO carries the caller's own unqualified name (RestoreTreeAsync echoes
        // it), so it is composed again here under the CURRENT active tenant. A
        // result handed to a different tenant therefore composes into that tenant's
        // own namespace instead of reverting the original tree.
        var effectiveTreeId =
            await EffectiveTreeIdAsync(restore.TargetTreeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeRestoreAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var service = RequireRestoreService();

        // Reconstruct the backup engine's own result shape from the transport DTO so
        // the revert swaps the alias back to PreviousPhysicalTreeId. The engine
        // rejects a non-shadow-cutover result (ArgumentException).
        await service.RevertRestoreAsync(ToRestoreResult(restore, effectiveTreeId), cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeReshardStatus> ReshardTreeAsync(
        string treeId, int targetShardCount, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeTreeLifecycleAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Wrap the public ILattice verb so the tree's own guards (system-tree) and
        // argument validation are inherited rather than duplicated, and the
        // core re-enforces TreeLifecycle. Orchestration is accepted synchronously; the
        // migration then runs online anchored by reminders.
        await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .ReshardAsync(targetShardCount, cancellationToken)
            .ConfigureAwait(false);

        return await ReadReshardStatusAsync(effectiveTreeId, treeId, targetShardCount).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeReshardStatus> GetReshardStatusAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        return await ReadReshardStatusAsync(effectiveTreeId, treeId, requestedShardCount: null).ConfigureAwait(false);
    }

    /// <summary>
    /// Projects the tree's observable reshard signal - the coordinator's idle/in-flight
    /// state (via the reshard coordinator's progress read, whose in-flight flag is the
    /// same durable state <see cref="ILattice.IsReshardCompleteAsync"/> reports) and the
    /// current <see cref="ShardMap"/> fan-out (via the registry) - onto the
    /// transport-agnostic <see cref="TreeReshardStatus"/>. A tree with no custom map yet
    /// reports zeroed shard counts. <paramref name="requestedShardCount"/> echoes the
    /// trigger's target and is <see langword="null"/> for a standalone status read.
    /// </summary>
    private async Task<TreeReshardStatus> ReadReshardStatusAsync(
        string effectiveTreeId, string reportedTreeId, int? requestedShardCount)
    {
        // The facade has already made the authorization decision for this tree at
        // its own boundary before any caller reaches here: a standalone status
        // read authorizes TreeRead, and the trigger path authorizes
        // TreeLifecycle. Projecting the status is an internal continuation of
        // that already-authorized operation, so it enters a system-origin scope
        // rather than re-authorizing at the grain's Read gate.
        //
        // This is load-bearing, not cosmetic. LatticeOperation grants are
        // independent per-bit, so TreeLifecycle-without-Read is an expressible
        // policy; without this scope such a subject would trigger the reshard
        // successfully and only then be denied while projecting the result -
        // throwing *after* the mutation had already been applied.
        bool complete;
        ReshardProgress progress;
        Orleans.Lattice.BPlusTree.Grains.LatticeGrain.ThrowIfSystemTree(effectiveTreeId);
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            // ILattice.IsReshardCompleteAsync forwards to ITreeReshardGrain.IsIdleAsync,
            // which is exactly !InProgress of the same durable state GetProgressAsync
            // reports, so the progress read alone answers both: 3 grain calls -> 1.
            // The system-tree rejection the ILattice verb applied is kept above.
            progress = await _grainFactory.GetGrain<ITreeReshardGrain>(effectiveTreeId)
                .GetProgressAsync()
                .ConfigureAwait(false);
            complete = !progress.InProgress;
        }

        var map = await _grainFactory.GetLatticeRegistry()
            .GetShardMapAsync(effectiveTreeId)
            .ConfigureAwait(false);

        var running = !complete && progress.InProgress;
        return new TreeReshardStatus
        {
            TreeId = reportedTreeId,
            InProgress = !complete,
            CurrentPhysicalShardCount = map?.GetPhysicalShardIndices().Count ?? 0,
            VirtualShardCount = map?.VirtualShardCount ?? 0,
            MapVersion = map?.Version ?? 0,
            RequestedShardCount = requestedShardCount,
            TargetShardCount = running && progress.TargetShardCount > 0 ? progress.TargetShardCount : null,
            StartPhysicalShardCount = running && progress.StartShardCount > 0 ? progress.StartShardCount : null,
        };
    }

    /// <inheritdoc />
    public async Task<TreeResizeStatus> ResizeTreeAsync(
        string treeId, int newMaxLeafKeys, int newMaxInternalChildren,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeTreeLifecycleAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Wrap the public ILattice verb so the tree's own guards (system-tree,
        // protected-view) and capacity argument validation are inherited rather than
        // duplicated, and the core re-enforces TreeLifecycle. Orchestration is accepted
        // synchronously; the online snapshot + alias swap then runs anchored by reminders.
        await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .ResizeAsync(newMaxLeafKeys, newMaxInternalChildren, cancellationToken)
            .ConfigureAwait(false);

        return await ReadResizeStatusAsync(effectiveTreeId, treeId, newMaxLeafKeys, newMaxInternalChildren)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeResizeStatus> UndoTreeResizeAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeTreeLifecycleAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .UndoResizeAsync(cancellationToken)
            .ConfigureAwait(false);

        return await ReadResizeStatusAsync(
                effectiveTreeId, treeId, requestedMaxLeafKeys: null, requestedMaxInternalChildren: null)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeResizeStatus> GetResizeStatusAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        return await ReadResizeStatusAsync(
                effectiveTreeId, treeId, requestedMaxLeafKeys: null, requestedMaxInternalChildren: null)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeSnapshotStatus> SnapshotTreeAsync(
        string treeId, string destinationTreeId, TreeSnapshotMode mode,
        int? maxLeafKeys = null, int? maxInternalChildren = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentException.ThrowIfNullOrEmpty(destinationTreeId);
        ThrowIfUndefinedSnapshotMode(mode);

        // BOTH ids are caller-supplied and BOTH name a tree, so both are composed:
        // scoping only the source would let a tenant drain its own tree into a bare,
        // cluster-global (or another tenant's) destination - an exfiltration path
        // dressed up as a snapshot.
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        var effectiveDestinationTreeId =
            await EffectiveTreeIdAsync(destinationTreeId, cancellationToken).ConfigureAwait(false);

        ThrowIfReserved(effectiveTreeId);
        ThrowIfReserved(effectiveDestinationTreeId, nameof(destinationTreeId));
        await _authorizer.AuthorizeTreeAdminAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // The destination is a second, independent authorization boundary. A snapshot
        // CREATES its destination tree in the registry (with caller-chosen structural
        // sizing) and then drains the source's whole contents into it, so authorizing
        // only the source lets a caller holding Admin on one tree it owns stand up a
        // fully-populated tree at an id it holds nothing on - bypassing both
        // CreateTreeAsync, which authorizes the exact id being created, and
        // BeginBulkLoadAsync, which authorizes the BulkLoad capability on it. Where a
        // victim's policy grants a tree id they have not created yet, that plants
        // forged content the victim subsequently reads as its own.
        //
        // The core's own destination guard (ThrowIfReservedSnapshotDestination) is
        // namespace-shaped only, and the core now also enforces Admin on the
        // destination (LatticeGrain.SnapshotAsync); authorizing it here as well keeps
        // the facade's own transport authorizer covering both trees. This is the
        // mirror of the far-side check the sibling cross-tree verb
        // LatticeGrain.MergeAsync makes via EnforceSourceTreeReadAsync.
        await _authorizer.AuthorizeTreeAdminAsync(effectiveDestinationTreeId, cancellationToken).ConfigureAwait(false);

        // Wrap the public ILattice verb so the tree's own guards (system-tree) and
        // destination-existence / in-progress validation are inherited rather than
        // duplicated, and the core re-enforces Admin. Orchestration is accepted
        // synchronously; the shard-by-shard drain then runs anchored by reminders.
        await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .SnapshotAsync(effectiveDestinationTreeId, ToSnapshotMode(mode), maxLeafKeys, maxInternalChildren, cancellationToken)
            .ConfigureAwait(false);

        return await ReadSnapshotStatusAsync(effectiveTreeId, treeId, destinationTreeId, mode).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeSnapshotStatus> GetSnapshotStatusAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        return await ReadSnapshotStatusAsync(
                effectiveTreeId, treeId, requestedDestinationTreeId: null, requestedMode: null)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeWalPlacement> GetWalPlacementAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var placement = await _grainFactory.GetGrain<ILatticeAdmin>(LatticeConstants.AdminGrainKey)
            .GetWalPlacementAsync(effectiveTreeId, cancellationToken)
            .ConfigureAwait(false);

        return ToWalPlacement(placement, treeId);
    }

    /// <inheritdoc />
    public async Task<TreeWalPlacementAudit> AuditWalPlacementAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var audit = await _grainFactory.GetGrain<ILatticeAdmin>(LatticeConstants.AdminGrainKey)
            .AuditWalPlacementAsync(effectiveTreeId, cancellationToken)
            .ConfigureAwait(false);

        return ToWalPlacementAudit(audit, treeId);
    }

    /// <inheritdoc />
    public async Task<TreeOrphanedLeafReport> AuditOrphanedLeavesAsync(
        string treeId, string? resumeFrom = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var report = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .InspectOrphanedLeavesAsync(resumeFrom, cancellationToken)
            .ConfigureAwait(false);

        return ToOrphanedLeafReport(report, treeId);
    }

    /// <inheritdoc />
    public async Task<TreeOrphanedLeafReport> SurveyOrphanedLeavesAsync(
        string treeId, string? resumeFrom = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var report = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .SurveyOrphanedLeavesAsync(resumeFrom, cancellationToken)
            .ConfigureAwait(false);

        return ToOrphanedLeafReport(report, treeId);
    }

    /// <inheritdoc />
    public async Task<TreeOrphanedLeafReport> RepairOrphanedLeavesAsync(
        string treeId, string? resumeFrom = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeTreeLifecycleAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var report = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .RepairOrphanedLeavesAsync(resumeFrom, cancellationToken)
            .ConfigureAwait(false);

        return ToOrphanedLeafReport(report, treeId);
    }

    /// <summary>
    /// Projects the core orphaned-leaf report onto the control-API mirror, echoing
    /// the caller's own unqualified tree name so the tenant composition never leaks
    /// onto the wire.
    /// </summary>
    private static TreeOrphanedLeafReport ToOrphanedLeafReport(
        OrphanedLeafRepairReport report, string treeId)
    {
        var source = report.Findings;
        var findings = ImmutableArray.CreateBuilder<TreeOrphanedLeafFinding>(source?.Count ?? 0);
        if (source is not null)
        {
            foreach (var finding in source)
            {
                findings.Add(new TreeOrphanedLeafFinding
                {
                    ShardIndex = finding.ShardIndex,
                    LeafId = finding.LeafId ?? string.Empty,
                    LowKeyInclusive = finding.LowKeyInclusive,
                    HighKeyExclusive = finding.HighKeyExclusive,
                    KeyCount = finding.KeyCount,
                    VerifiedKeyCount = finding.VerifiedKeyCount,
                    Disposition = (TreeOrphanedLeafDisposition)finding.Disposition,
                    UnverifiedKey = finding.UnverifiedKey,
                    SurveyVerifiedKeyCount = finding.SurveyVerifiedKeyCount,
                    SurveyMissingKeyCount = finding.SurveyMissingKeyCount,
                    SurveyRoutingContradictionKeyCount = finding.SurveyRoutingContradictionKeyCount,
                });
            }
        }

        var gapSource = report.Gaps;
        var gaps = ImmutableArray.CreateBuilder<TreeOrphanedLeafGap>(gapSource?.Count ?? 0);
        if (gapSource is not null)
        {
            foreach (var gap in gapSource)
            {
                gaps.Add(new TreeOrphanedLeafGap
                {
                    ShardIndex = gap.ShardIndex,
                    Reason = (TreeOrphanedLeafGapReason)gap.Reason,
                    LeafId = gap.LeafId,
                    KeyHint = gap.KeyHint,
                });
            }
        }

        return new TreeOrphanedLeafReport
        {
            TreeId = treeId,
            DryRun = report.DryRun,
            Survey = report.Survey,
            LeavesWalked = report.LeavesWalked,
            Findings = findings.MoveToImmutable(),
            Gaps = gaps.MoveToImmutable(),
            ResumeFrom = report.ResumeFrom,
        };
    }

    /// <inheritdoc />
    public async Task<TreeWalMovePlan> PlanWalMoveAsync(
        string treeId, int partition, string targetProviderKey,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentException.ThrowIfNullOrEmpty(targetProviderKey);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var plan = await _grainFactory.GetGrain<ILatticeAdmin>(LatticeConstants.AdminGrainKey)
            .PlanWalMoveAsync(effectiveTreeId, partition, targetProviderKey, cancellationToken)
            .ConfigureAwait(false);

        return ToWalMovePlan(plan, treeId);
    }

    /// <inheritdoc />
    public async Task<TreeWalMoveReceipt> ReclaimMovedWalSourceAsync(
        string treeId, int partition, string sourceProviderKey,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentException.ThrowIfNullOrEmpty(sourceProviderKey);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeTreeLifecycleAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var receipt = await _grainFactory.GetGrain<ILatticeAdmin>(LatticeConstants.AdminGrainKey)
            .ReclaimMovedWalSourceAsync(effectiveTreeId, partition, sourceProviderKey, cancellationToken)
            .ConfigureAwait(false);

        return ToWalMoveReceipt(receipt, treeId);
    }

    /// <inheritdoc />
    public async Task<TreeViewCatalog> ListViewsAsync(
        CancellationToken cancellationToken = default)
    {
        RequireViews();
        await _authorizer.AuthorizeClusterTelemetryAsync(cancellationToken).ConfigureAwait(false);

        var registrations = await _grainFactory
            .GetGrain<IViewRegistryGrain>(IViewRegistryGrain.SingletonKey)
            .ListAsync()
            .ConfigureAwait(false);

        var views = ImmutableArray.CreateBuilder<TreeViewInfo>(registrations.Count);
        foreach (var r in registrations)
        {
            views.Add(new TreeViewInfo
            {
                ViewName = r.ViewName,
                SourceTreeId = r.SourceTreeId,
                IsAggregation = r.IsAggregation,
                Accumulative = r.Accumulative,
                ProviderKey = r.ProjectionProviderKey,
                ProjectionVersion = r.ProjectionVersion,
            });
        }

        return new TreeViewCatalog { Views = views.ToImmutable() };
    }

    /// <inheritdoc />
    public async Task<TreeViewProviderCatalog> ListViewProvidersAsync(
        string sourceTreeId,
        CancellationToken cancellationToken = default)
    {
        RequireViews();
        ArgumentException.ThrowIfNullOrEmpty(sourceTreeId);
        if (LatticeViewTrees.IsViewTree(sourceTreeId))
        {
            throw new ArgumentException(
                $"Source tree '{sourceTreeId}' is itself a materialised view; a view cannot derive from another view.",
                nameof(sourceTreeId));
        }

        var effectiveSourceTreeId =
            await EffectiveTreeIdAsync(sourceTreeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveSourceTreeId, nameof(sourceTreeId));

        // The same boundary as CreateViewAsync: a caller who could not create a view
        // over this source is not told which providers the host registered.
        await _authorizer.AuthorizeTreeAdminAsync(effectiveSourceTreeId, cancellationToken).ConfigureAwait(false);

        var registrations = _viewProviders?.HostProviders ?? [];
        var providers = ImmutableArray.CreateBuilder<TreeViewProviderInfo>(registrations.Count);
        foreach (var registration in registrations)
        {
            var described = registration.Description;
            var fields = ImmutableArray<TreeViewProviderField>.Empty;
            if (described is { PayloadFields.Count: > 0 })
            {
                var builder = ImmutableArray.CreateBuilder<TreeViewProviderField>(described.PayloadFields.Count);
                foreach (var field in described.PayloadFields)
                {
                    builder.Add(new TreeViewProviderField
                    {
                        Name = field.Name,
                        Label = field.Label,
                        Description = field.Description,
                        Required = field.Required,
                        Kind = (TreeViewProviderFieldKind)(int)field.Kind,
                    });
                }

                fields = builder.MoveToImmutable();
            }

            providers.Add(new TreeViewProviderInfo
            {
                ProviderKey = registration.ProviderKey,
                Description = described?.Description,
                PayloadFields = fields,
            });
        }

        return new TreeViewProviderCatalog { Providers = providers.MoveToImmutable() };
    }

    /// <inheritdoc />
    public async Task<TreeViewStatus> CreateViewAsync(
        string viewName,
        string sourceTreeId,
        string providerKey,
        byte[] payload,
        CancellationToken cancellationToken = default)
    {
        RequireViews();
        ViewNameValidator.ThrowIfInvalid(viewName, nameof(viewName));
        ArgumentException.ThrowIfNullOrEmpty(sourceTreeId);
        ArgumentException.ThrowIfNullOrEmpty(providerKey);
        ArgumentNullException.ThrowIfNull(payload);
        if (payload.Length > LatticeRuntimeViewProjectionDescriptor.MaxPayloadBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(payload),
                payload.Length,
                $"A runtime projection payload cannot exceed {LatticeRuntimeViewProjectionDescriptor.MaxPayloadBytes} bytes.");
        }

        // Rejected on the CALLER's id, before composition, so a caller naming a
        // view as its source is refused in its own vocabulary. The check is
        // composition-aware (LatticeViewTrees.IsViewTree), so an already-composed
        // 't/{tenant}/view-x' is caught too rather than slipping past a bare
        // leading-prefix test.
        if (LatticeViewTrees.IsViewTree(sourceTreeId))
        {
            throw new ArgumentException(
                $"Source tree '{sourceTreeId}' is itself a materialised view; a view cannot derive from another view.",
                nameof(sourceTreeId));
        }

        // The caller-supplied source names a tree, so it is composed into the
        // caller's own tenant namespace before it is guarded, authorized, or dialed.
        var effectiveSourceTreeId =
            await EffectiveTreeIdAsync(sourceTreeId, cancellationToken).ConfigureAwait(false);

        // The reserved system namespace is off-limits as a projection source, as it
        // is for every other mutating verb on this facade. The view maintainer
        // deliberately supports a system-tree source (it short-circuits the registry
        // alias for one), so without this guard an admin-scoped caller could stand a
        // view over a '_lattice_' internal tree - the tree registry, a WAL, queue
        // state - and have it continuously mirrored into an ordinary, readable
        // 'view-' tree governed only by that view's own read policy.
        ThrowIfReserved(effectiveSourceTreeId, nameof(sourceTreeId));

        var descriptor = new LatticeRuntimeViewProjectionDescriptor(providerKey, payload);

        // This ordering is security-critical: the caller-supplied source is the
        // authorization boundary, and no provider code may run before it is granted.
        await _authorizer.AuthorizeTreeAdminAsync(effectiveSourceTreeId, cancellationToken).ConfigureAwait(false);

        var source = _grainFactory.GetGrain<ILattice>(effectiveSourceTreeId);

        // The view name is scoped to the caller's tenant for the same reason the
        // source is: the view tree id derives from the name, so scoping the name
        // is what places the view tree inside the tenant's own namespace and
        // gives two tenants using one unqualified name different maintainers.
        var effectiveViewName =
            await EffectiveViewNameAsync(viewName, cancellationToken).ConfigureAwait(false);

        // A view name is a named resource, and registration is last-write-wins at both
        // layers (ViewRegistryGrain.RegisterAsync overwrites the durable record;
        // ViewCatalog.Register overwrites the entry). Authorizing only the caller's
        // chosen SOURCE therefore lets a caller holding Admin on any tree it owns
        // re-point an existing view - whose incumbent source it holds nothing on - at
        // its own tree: the maintainer then projects attacker-controlled data into the
        // established 'view-' tree, which it cannot write to directly (the maintainer
        // runs under a system-origin bypass), and the incumbent's owner is locked out,
        // because RebuildViewAsync / ReconcileViewAsync / DropViewAsync all authorize
        // against the *resolved* source, which is now the attacker's tree.
        //
        // So the incumbent registration is a second, independent authorization
        // boundary: rebinding a live view requires Admin on the source it currently
        // tails as well as on the one it is being moved to. A first-time create (no
        // incumbent) and an idempotent re-create over the same source are unaffected.
        //
        // The refusal names only the caller's view name: the incumbent's source is
        // a tree the caller holds nothing on, so naming it would disclose it.
        var incumbent = await TryResolveViewAsync(effectiveViewName, cancellationToken).ConfigureAwait(false);
        if (incumbent is { } existing
            && !string.Equals(existing.SourceTreeId, effectiveSourceTreeId, StringComparison.Ordinal)
            && !await _authorizer.IsTreeAdminAuthorizedAsync(existing.SourceTreeId, cancellationToken).ConfigureAwait(false))
        {
            throw ViewDenied(viewName);
        }

        await _viewFactory!.CreateAsync(source, effectiveViewName, descriptor, cancellationToken)
            .ConfigureAwait(false);

        var resolved = await ResolveViewAsync(effectiveViewName, cancellationToken).ConfigureAwait(false);
        return await CaptureViewStatusAsync(effectiveViewName, viewName, resolved, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeViewStatus> GetViewStatusAsync(
        string viewName, CancellationToken cancellationToken = default)
    {
        RequireViews();
        var effectiveViewName = await EffectiveViewNameAsync(viewName, cancellationToken).ConfigureAwait(false);
        var resolved = await AuthorizeViewAsync(viewName, effectiveViewName, requireAdmin: false, cancellationToken)
                .ConfigureAwait(false)
            ?? throw ViewNotFound(viewName);

        return await CaptureViewStatusAsync(effectiveViewName, viewName, resolved, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task DropViewAsync(
        string viewName, CancellationToken cancellationToken = default)
    {
        RequireViews();
        var effectiveViewName = await EffectiveViewNameAsync(viewName, cancellationToken).ConfigureAwait(false);

        // Documented as idempotent for an already-absent view, so resolution must
        // not fault here the way it does for the verbs that report a view's live
        // state - but only for a caller entitled to learn the view is absent. Any
        // other caller receives the same denial whether or not the view exists.
        var resolved = await AuthorizeViewAsync(viewName, effectiveViewName, requireAdmin: true, cancellationToken)
            .ConfigureAwait(false);
        if (resolved is null)
        {
            return;
        }

        await _viewFactory!.DeleteAsync(effectiveViewName, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<TreeTagIndexCatalog> ListTagIndexesAsync(
        CancellationToken cancellationToken = default)
    {
        RequireTagIndex();
        await _authorizer.AuthorizeClusterTelemetryAsync(cancellationToken).ConfigureAwait(false);

        var registry = _grainFactory.GetLatticeRegistry();

        // Push the tag-index prefix down: the registry is ordinally sorted, so
        // this is a bounded range scan rather than a full catalog read that keeps
        // only the tag- prefixed ids.
        //
        // Tag-index trees are still cluster-global (the core tag-index factory
        // derives "tag-{name}" without a tenant segment), so the bare prefix is
        // the correct range. When they are partitioned this prefix must become
        // tenant-scoped in the same change - scanning "tag-" would otherwise
        // return only cluster-global indexes and none of a tenant's own.
        var allIds = await registry
            .GetAllTreeIdsAsync(LatticeConstants.TagIndexTreePrefix)
            .ConfigureAwait(false);

        var indexTreeIds = allIds
            .Where(static id => LatticeTenantTrees.LocalName(id.AsSpan())
                .StartsWith(LatticeConstants.TagIndexTreePrefix, StringComparison.Ordinal))
            .OrderBy(id => id, StringComparer.Ordinal)
            .ToList();

        var indexes = ImmutableArray.CreateBuilder<TreeTagIndexInfo>(indexTreeIds.Count);
        foreach (var treeId in indexTreeIds)
        {
            var indexName = new string(
                LatticeTenantTrees.LocalName(treeId.AsSpan())[LatticeConstants.TagIndexTreePrefix.Length..]);
            var entry = await registry.GetEntryAsync(treeId).ConfigureAwait(false);
            var covered = await _tagIndexFactory!.CreateMultiTree(indexName)
                .CoveredTreesAsync(cancellationToken)
                .ConfigureAwait(false);

            indexes.Add(new TreeTagIndexInfo
            {
                IndexName = indexName,
                TreeId = treeId,
                ShardCount = entry?.ShardCount ?? LatticeConstants.DefaultShardCount,
                CoveredTrees = covered is null
                    ? ImmutableArray<string>.Empty
                    : covered.ToImmutableArray(),
            });
        }

        return new TreeTagIndexCatalog { Indexes = indexes.ToImmutable() };
    }

    /// <inheritdoc />
    public async Task<TreeTagIndexStatus> GetTagIndexStatusAsync(
        string indexName, CancellationToken cancellationToken = default)
    {
        RequireTagIndex();
        ArgumentException.ThrowIfNullOrEmpty(indexName);

        // A tag index materialises as the cluster-global reserved tree
        // "tag-{indexName}", derived here rather than supplied by the caller, so
        // there is no caller-supplied tree name to bind to a tenant namespace and
        // nothing to compose. Tag indexes are not tenant-partitioned today; the
        // authorization gate remains the boundary on this path.
        var treeId = ResolveTagIndexTreeId(indexName);
        await _authorizer.AuthorizeTreeReadAsync(treeId, cancellationToken).ConfigureAwait(false);

        var entry = await ResolveTagIndexEntryAsync(treeId, cancellationToken).ConfigureAwait(false);

        var covered = await _tagIndexFactory!.CreateMultiTree(indexName)
            .CoveredTreesAsync(cancellationToken)
            .ConfigureAwait(false);
        var idle = await _grainFactory.GetGrain<ITagIndexReconcileGrain>(indexName)
            .IsIdleAsync()
            .ConfigureAwait(false);

        return new TreeTagIndexStatus
        {
            IndexName = indexName,
            TreeId = treeId,
            ShardCount = entry.ShardCount ?? LatticeConstants.DefaultShardCount,
            CoveredTrees = covered is null
                ? ImmutableArray<string>.Empty
                : covered.ToImmutableArray(),
            ReconcileIdle = idle,
        };
    }

    /// <inheritdoc />
    public async Task<TreeCompactionTriggerResult> TriggerShardCompactionAsync(
        string treeId, int shardIndex, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        await _authorizer.AuthorizeTreeAdminAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        // Wrap the public operator-tooling trigger so the tree inherits its own guards
        // (compaction-disabled and in-flight gating) and re-enforces the boundary. The
        // pass reaps only tombstones and TTL-expired entries, never live data.
        var accepted = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .CompactShardAsync(shardIndex, cancellationToken)
            .ConfigureAwait(false);

        return new TreeCompactionTriggerResult
        {
            TreeId = treeId,
            ShardIndex = shardIndex,
            Accepted = accepted,
        };
    }

    /// <inheritdoc />
    public async Task<TreeHistoryRetention> GetHistoryRetentionAsync(
        string treeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        await _authorizer.AuthorizeTreeReadAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var settings = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .GetHistoryRetentionAsync(cancellationToken)
            .ConfigureAwait(false);

        return ToRetention(treeId, settings);
    }

    /// <inheritdoc />
    public async Task<TreeHistoryRetention> SetHistoryRetentionAsync(
        string treeId, TreeHistoryRetentionMode? mode, TimeSpan? window,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ThrowIfUndefinedRetentionMode(mode);
        if (window is { } w && w <= TimeSpan.Zero)
        {
            throw new ArgumentException("The retention window must be strictly positive.", nameof(window));
        }

        var effectiveTreeId = await EffectiveTreeIdAsync(treeId, cancellationToken).ConfigureAwait(false);
        ThrowIfReserved(effectiveTreeId);
        ThrowIfSystemDataTree(effectiveTreeId);
        await _authorizer.AuthorizeTreeAdminAsync(effectiveTreeId, cancellationToken).ConfigureAwait(false);

        var engineMode = ToRetentionMode(mode);
        await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
            .SetHistoryRetentionAsync(engineMode, window, cancellationToken)
            .ConfigureAwait(false);

        // The effective policy is computed from the values just written rather than
        // read back: the registry stores the mode and window verbatim (a null clears
        // the override), and the grain's read maps an absent mode to MetadataOnly and
        // an absent window to zero. Reading back cost a tree-grain call plus a
        // registry call per set, and a concurrent setter landing in between would
        // have made the reply report someone else's write instead of this one.
        var settings = new HistoryRetentionSettings
        {
            Mode = engineMode ?? HistoryRetentionMode.MetadataOnly,
            Window = window ?? TimeSpan.Zero,
        };
        return ToRetention(treeId, settings);
    }

    /// <summary>
    /// Asserts the tag-index subsystem is available on this cluster, throwing
    /// <see cref="InvalidOperationException"/> when it is not. The tag-index factory is
    /// registered by <c>AddLattice</c>, so a <c>null</c> factory is the authoritative
    /// "tag indexes not available" signal.
    /// </summary>
    private void RequireTagIndex()
    {
        if (_tagIndexFactory is null)
        {
            throw new InvalidOperationException(
                "The tag-index subsystem is not available on this cluster. " +
                "It is registered by AddLattice; ensure the silo registers Lattice.");
        }
    }

    /// <summary>
    /// Derives a tag index's backing membership tree id authoritatively from its name by
    /// prefixing the reserved <c>tag-</c> namespace, so the index's authorization boundary
    /// is derived from the caller-supplied name rather than trusted as a tree id.
    /// </summary>
    private static string ResolveTagIndexTreeId(string indexName) =>
        LatticeConstants.TagIndexTreePrefix + indexName;

    /// <summary>
    /// Resolves the registry entry for a tag index's backing membership tree, throwing
    /// <see cref="KeyNotFoundException"/> fail-closed when no such index is registered.
    /// </summary>
    private async Task<TreeRegistryEntry> ResolveTagIndexEntryAsync(
        string treeId, CancellationToken cancellationToken)
    {
        var entry = await _grainFactory.GetLatticeRegistry()
            .GetEntryAsync(treeId)
            .ConfigureAwait(false);

        if (entry is null)
        {
            throw new KeyNotFoundException(
                $"No tag index backed by tree '{treeId}' is registered on this cluster.");
        }

        return entry;
    }

    /// <summary>
    /// Asserts the materialised-view subsystem is enabled on this cluster, throwing
    /// <see cref="InvalidOperationException"/> when it is not. Both the silo-local
    /// catalog and the view factory are registered together by <c>AddLatticeViews</c>,
    /// so a <c>null</c> factory is the authoritative "views not enabled" signal.
    /// </summary>
    private void RequireViews()
    {
        if (_viewFactory is null)
        {
            throw new InvalidOperationException(
                "The materialised-view subsystem is not enabled on this cluster. " +
                "Register it with AddLatticeViews before using view administration.");
        }
    }

    /// <summary>
    /// Resolves the source tree a view tails, authoritatively and fail-closed, so a
    /// view's authorization boundary is derived from its source rather than trusted from
    /// the caller. The silo-local catalog is consulted first (covering both startup-declared
    /// and runtime views resident on this silo); on a miss the cluster-wide runtime-view
    /// registry is queried. A view that resolves through neither is reported absent with a
    /// <see cref="KeyNotFoundException"/>.
    /// </summary>
    private async Task<(string SourceTreeId, bool IsAggregation, string? ProviderKey, string? ProjectionVersion)> ResolveViewAsync(
        string viewName, CancellationToken cancellationToken)
        => await TryResolveViewAsync(viewName, cancellationToken).ConfigureAwait(false)
            ?? throw ViewNotFound(viewName);

    private static KeyNotFoundException ViewNotFound(string viewName) =>
        new($"No materialised view named '{viewName}' is registered on this cluster.");

    /// <summary>
    /// Resolves the view <paramref name="effectiveViewName"/> names and authorizes the
    /// caller over its source, returning the resolution when the caller may act on it
    /// and <see langword="null"/> when the view must be reported absent.
    /// </summary>
    /// <remarks>
    /// Authorizing only a resolved view made every per-view verb an existence oracle:
    /// an absent name answered not-found, and a present one outside the caller's grant
    /// answered a denial that also named the hidden source tree. The answer now depends
    /// only on whether the caller is authorized. A caller that is not receives
    /// <see cref="ViewDenied"/> whether or not the view exists, unless the view is
    /// absent and the caller holds the cluster-wide Telemetry grant that lists every
    /// view, in which case absence is no secret.
    /// </remarks>
    private async Task<(string SourceTreeId, bool IsAggregation, string? ProviderKey, string? ProjectionVersion)?> AuthorizeViewAsync(
        string viewName, string effectiveViewName, bool requireAdmin, CancellationToken cancellationToken)
    {
        var resolved = await TryResolveViewAsync(effectiveViewName, cancellationToken).ConfigureAwait(false);
        if (resolved is { } view)
        {
            var authorized = requireAdmin
                ? await _authorizer.IsTreeAdminAuthorizedAsync(view.SourceTreeId, cancellationToken).ConfigureAwait(false)
                : await _authorizer.IsTreeReadAuthorizedAsync(view.SourceTreeId, cancellationToken).ConfigureAwait(false);
            if (authorized)
            {
                return view;
            }
        }
        else if (await _authorizer.IsClusterTelemetryAuthorizedAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        throw ViewDenied(viewName);
    }

    /// <summary>
    /// The single denial a caller without the grant receives for a view name, whether
    /// or not a view has it. It names only the caller-supplied name, so it discloses
    /// neither the view's existence nor the source tree it tails.
    /// </summary>
    private static LatticeAuthorizationDeniedException ViewDenied(string viewName) =>
        new($"Access denied: the caller is not authorized over view '{viewName}', or no such view exists.");

    /// <summary>
    /// The non-throwing half of <see cref="ResolveViewAsync"/>: resolves the view's
    /// source and projection identity from the silo-local catalog, falling back to
    /// the cluster-wide runtime-view registry, and returns <c>null</c> when the view
    /// is registered in neither. Used by the verbs whose contract documents an
    /// absent view as a routine outcome rather than a fault.
    /// </summary>
    private async Task<(string SourceTreeId, bool IsAggregation, string? ProviderKey, string? ProjectionVersion)?> TryResolveViewAsync(
        string viewName, CancellationToken cancellationToken)
    {
        if (_viewCatalog?.TryGet(viewName) is { } registration)
        {
            return (
                registration.SourceTreeId,
                registration.IsAggregation,
                registration.ProjectionProviderKey,
                registration.ProjectionVersion);
        }

        var registrations = await _grainFactory
            .GetGrain<IViewRegistryGrain>(IViewRegistryGrain.SingletonKey)
            .ListAsync()
            .ConfigureAwait(false);

        foreach (var r in registrations)
        {
            if (string.Equals(r.ViewName, viewName, StringComparison.Ordinal))
            {
                return (
                    r.SourceTreeId,
                    r.IsAggregation,
                    r.ProjectionProviderKey,
                    r.ProjectionVersion);
            }
        }

        return null;
    }

    /// <summary>
    /// Captures a view's live status - apply lag and active generation tree id - from
    /// its maintainer, after the caller has already resolved and authorized the source.
    /// </summary>
    /// <remarks>
    /// Takes the effective (tenant-scoped) name to dial the maintainer and the
    /// caller's own name to report, so the composed name never leaks back to the
    /// caller, exactly as the tree-id verbs echo the tree name they were given.
    /// </remarks>
    private async Task<TreeViewStatus> CaptureViewStatusAsync(
        string effectiveViewName,
        string reportedViewName,
        (string SourceTreeId, bool IsAggregation, string? ProviderKey, string? ProjectionVersion) registration,
        CancellationToken cancellationToken)
    {
        var status = await _grainFactory.GetGrain<IViewMaintainerGrain>(effectiveViewName)
            .GetStatusAsync(cancellationToken)
            .ConfigureAwait(false);
        var lag = status.Lag;
        var activeTreeId = status.ActiveTreeId;

        return new TreeViewStatus
        {
            ViewName = reportedViewName,
            SourceTreeId = registration.SourceTreeId,
            IsAggregation = registration.IsAggregation,
            ApplyLag = lag,
            ApplyLagAge = status.LagAge,
            ActiveTreeId = activeTreeId ?? string.Empty,
            ProviderKey = registration.ProviderKey,
            ProjectionVersion = registration.ProjectionVersion,
        };
    }

    /// <summary>Projects the core <see cref="WalPartitionPlacement"/> onto the transport-agnostic <see cref="TreeWalPartitionPlacement"/>.</summary>
    private static TreeWalPartitionPlacement ToWalPartitionPlacement(WalPartitionPlacement p) =>
        new()
        {
            Partition = p.Partition,
            ProviderKey = p.ProviderKey ?? string.Empty,
            ResolvableOnThisSilo = p.ResolvableOnThisSilo,
        };

    /// <summary>
    /// Projects the core <see cref="WalPlacement"/> onto the transport-agnostic
    /// <see cref="TreeWalPlacement"/>, reporting <paramref name="reportedTreeId"/>
    /// (the caller's own unqualified name) rather than the internally-composed,
    /// tenant-scoped id the core result carries.
    /// </summary>
    private static TreeWalPlacement ToWalPlacement(WalPlacement placement, string reportedTreeId) =>
        new()
        {
            TreeId = reportedTreeId,
            Version = placement.Version,
            DefaultProviderKey = placement.DefaultProviderKey ?? string.Empty,
            Partitions = placement.Partitions.IsDefault
                ? ImmutableArray<TreeWalPartitionPlacement>.Empty
                : placement.Partitions.Select(ToWalPartitionPlacement).ToImmutableArray(),
        };

    /// <summary>
    /// Projects the core <see cref="WalPlacementAudit"/> onto the transport-agnostic
    /// <see cref="TreeWalPlacementAudit"/>, reporting the caller's own unqualified
    /// name rather than the internally-composed, tenant-scoped id.
    /// </summary>
    private static TreeWalPlacementAudit ToWalPlacementAudit(WalPlacementAudit audit, string reportedTreeId) =>
        new()
        {
            TreeId = reportedTreeId,
            Version = audit.Version,
            PartitionCount = audit.PartitionCount,
            Partitions = audit.Partitions.IsDefault
                ? ImmutableArray<TreeWalPartitionPlacement>.Empty
                : audit.Partitions.Select(ToWalPartitionPlacement).ToImmutableArray(),
            AllResolvableOnThisSilo = audit.AllResolvableOnThisSilo,
            KnownProviderKeys = audit.KnownProviderKeys.IsDefault
                ? ImmutableArray<string>.Empty
                : audit.KnownProviderKeys,
        };

    /// <summary>
    /// Projects the core <see cref="WalMovePlan"/> onto the transport-agnostic
    /// <see cref="TreeWalMovePlan"/>, reporting the caller's own unqualified name
    /// rather than the internally-composed, tenant-scoped id.
    /// </summary>
    private static TreeWalMovePlan ToWalMovePlan(WalMovePlan plan, string reportedTreeId) =>
        new()
        {
            TreeId = reportedTreeId,
            Partition = plan.Partition,
            FromProviderKey = plan.FromProviderKey ?? string.Empty,
            ToProviderKey = plan.ToProviderKey ?? string.Empty,
            PlacementVersion = plan.PlacementVersion,
            SourceLowestOffset = plan.SourceLowestOffset,
            SourceHighestOffset = plan.SourceHighestOffset,
            EntriesToCopy = plan.EntriesToCopy,
            TargetResolvableOnThisSilo = plan.TargetResolvableOnThisSilo,
            AlreadyAtTarget = plan.AlreadyAtTarget,
        };

    /// <summary>
    /// Projects the core <see cref="WalMoveReceipt"/> onto the transport-agnostic
    /// <see cref="TreeWalMoveReceipt"/>, reporting the caller's own unqualified name
    /// rather than the internally-composed, tenant-scoped id.
    /// </summary>
    private static TreeWalMoveReceipt ToWalMoveReceipt(WalMoveReceipt receipt, string reportedTreeId) =>
        new()
        {
            TreeId = reportedTreeId,
            Partition = receipt.Partition,
            FromProviderKey = receipt.FromProviderKey ?? string.Empty,
            ToProviderKey = receipt.ToProviderKey ?? string.Empty,
            PreviousPlacementVersion = receipt.PreviousPlacementVersion,
            NewPlacementVersion = receipt.NewPlacementVersion,
            CopiedFromOffset = receipt.CopiedFromOffset,
            CopiedThroughOffset = receipt.CopiedThroughOffset,
            SourceHighestOffset = receipt.SourceHighestOffset,
            TargetHighestOffset = receipt.TargetHighestOffset,
            SourceRetained = receipt.SourceRetained,
            Outcome = ToWalMoveOutcome(receipt.Outcome),
        };

    /// <summary>Maps the core <see cref="WalMoveOutcome"/> onto the transport-agnostic <see cref="TreeWalMoveOutcome"/>.</summary>
    private static TreeWalMoveOutcome ToWalMoveOutcome(WalMoveOutcome outcome) => outcome switch
    {
        WalMoveOutcome.Moved => TreeWalMoveOutcome.Moved,
        WalMoveOutcome.AlreadyAtTarget => TreeWalMoveOutcome.AlreadyAtTarget,
        WalMoveOutcome.SourceReclaimed => TreeWalMoveOutcome.SourceReclaimed,
        _ => TreeWalMoveOutcome.NoOp,
    };

    /// <summary>
    /// Maps the transport-agnostic <see cref="TreeWalMoveOptions"/> onto the core
    /// <see cref="WalMoveOptions"/>, translating the wire-safe zero-defaulted fields
    /// (seconds, page size, inverted verify flag) into the core's typed tunables and
    /// leaving unset fields at zero so the core substitutes its conventional defaults.
    /// A <see langword="null"/> argument maps to <see langword="null"/> so the core
    /// applies its full default set.
    /// </summary>
    private static WalMoveOptions? ToWalMoveOptions(TreeWalMoveOptions? options)
    {
        if (options is not { } o)
        {
            return null;
        }

        return new WalMoveOptions
        {
            QuiesceLease = o.QuiesceLeaseSeconds > 0
                ? TimeSpan.FromSeconds(o.QuiesceLeaseSeconds)
                : TimeSpan.Zero,
            CopyPageSize = o.CopyPageSize,
            VerifyAfterCopy = !o.DisableVerifyAfterCopy,
        };
    }

    /// <summary>
    /// Projects the source tree's observable snapshot signal - the coordinator's
    /// idle/in-flight state via the public <see cref="ILattice.IsSnapshotCompleteAsync"/>
    /// read - onto the transport-agnostic <see cref="TreeSnapshotStatus"/>. The
    /// requested destination/mode fields echo the trigger's arguments and are
    /// <see langword="null"/> for a standalone status read.
    /// </summary>
    private async Task<TreeSnapshotStatus> ReadSnapshotStatusAsync(
        string effectiveTreeId,
        string reportedTreeId,
        string? requestedDestinationTreeId,
        TreeSnapshotMode? requestedMode)
    {
        // Already authorized at the facade boundary (TreeRead for a standalone
        // status read, TreeAdmin for the trigger path); see ReadReshardStatusAsync
        // for why this internal continuation carries system origin instead of
        // re-authorizing at the grain's Read gate.
        bool complete;
        SnapshotProgress progress;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            complete = await _grainFactory.GetGrain<ILattice>(effectiveTreeId)
                .IsSnapshotCompleteAsync()
                .ConfigureAwait(false);
            progress = await _grainFactory.GetGrain<ITreeSnapshotGrain>(effectiveTreeId)
                .GetProgressAsync()
                .ConfigureAwait(false);
        }

        var running = !complete && progress.InProgress;
        return new TreeSnapshotStatus
        {
            TreeId = reportedTreeId,
            InProgress = !complete,
            RequestedDestinationTreeId = requestedDestinationTreeId,
            RequestedMode = requestedMode,
            Phase = running ? ToSnapshotPhase(progress.Phase) : null,
            CopiedShardCount = running ? progress.CopiedShardCount : 0,
            ShardCount = running && progress.ShardCount > 0 ? progress.ShardCount : null,
            FailureReason = running ? null : progress.FailureReason,
        };
    }

    /// <summary>Maps the core snapshot engine's phase onto the transport-agnostic <see cref="TreeSnapshotPhase"/>.</summary>
    private static TreeSnapshotPhase ToSnapshotPhase(SnapshotPhase phase) => phase switch
    {
        SnapshotPhase.Lock => TreeSnapshotPhase.LockSource,
        SnapshotPhase.ShadowBegin => TreeSnapshotPhase.BeginForwarding,
        SnapshotPhase.Unmark => TreeSnapshotPhase.UnlockSource,
        _ => TreeSnapshotPhase.Copy,
    };

    /// <summary>Maps the core resize coordinator's phase onto the transport-agnostic <see cref="TreeResizePhase"/>.</summary>
    private static TreeResizePhase ToResizePhase(ResizePhase phase) => phase switch
    {
        ResizePhase.Swap => TreeResizePhase.Swap,
        ResizePhase.Reject => TreeResizePhase.RejectOldShards,
        ResizePhase.Cleanup => TreeResizePhase.RetireOldCopy,
        _ => TreeResizePhase.Copy,
    };

    /// <summary>Maps the transport-agnostic <see cref="TreeSnapshotMode"/> onto the core snapshot engine's mode.</summary>
    private static SnapshotMode ToSnapshotMode(TreeSnapshotMode mode) => mode switch
    {
        TreeSnapshotMode.Online => SnapshotMode.Online,
        TreeSnapshotMode.Offline => SnapshotMode.Offline,
        _ => throw UndefinedMode(mode, nameof(mode)),
    };

    /// <summary>
    /// Maps the transport-agnostic <see cref="TreeHistoryRetentionMode"/> onto the core
    /// engine's <see cref="HistoryRetentionMode"/>, or <see langword="null"/> through to
    /// clear the override (the core falls back to its default). Only <see langword="null"/>
    /// clears it; an undefined value is rejected rather than read as a clear.
    /// </summary>
    private static HistoryRetentionMode? ToRetentionMode(TreeHistoryRetentionMode? mode) => mode switch
    {
        null => null,
        TreeHistoryRetentionMode.FullValue => HistoryRetentionMode.FullValue,
        TreeHistoryRetentionMode.Hybrid => HistoryRetentionMode.Hybrid,
        TreeHistoryRetentionMode.MetadataOnly => HistoryRetentionMode.MetadataOnly,
        _ => throw UndefinedMode(mode.Value, nameof(mode)),
    };

    /// <summary>
    /// Rejects a <see cref="TreeSnapshotMode"/> outside the declared set before any tree
    /// is resolved or authorized. Every transport hands the value through unchecked (the
    /// gRPC service passes the wire field verbatim), and the mapping used to read any
    /// unknown value as <see cref="TreeSnapshotMode.Offline"/>, which quiesces the source
    /// for the whole copy (issue #4075).
    /// </summary>
    private static void ThrowIfUndefinedSnapshotMode(TreeSnapshotMode mode)
    {
        if (!Enum.IsDefined(mode))
        {
            throw UndefinedMode(mode, nameof(mode));
        }
    }

    /// <summary>
    /// Rejects a non-null <see cref="TreeHistoryRetentionMode"/> outside the declared set
    /// before any tree is resolved or authorized. The mapping used to read any unknown
    /// value as <see langword="null"/>, clearing the override, which the contract reserves
    /// for an explicit <see langword="null"/> (issue #4075).
    /// </summary>
    private static void ThrowIfUndefinedRetentionMode(TreeHistoryRetentionMode? mode)
    {
        if (mode is { } value && !Enum.IsDefined(value))
        {
            throw UndefinedMode(value, nameof(mode));
        }
    }

    private static ArgumentOutOfRangeException UndefinedMode<TMode>(TMode mode, string paramName)
        where TMode : struct, Enum
        => new(paramName, mode, $"'{mode}' is not a defined {typeof(TMode).Name} value.");

    /// <summary>Projects the core engine's effective retention settings onto the transport-agnostic DTO.</summary>
    private static TreeHistoryRetention ToRetention(string treeId, HistoryRetentionSettings settings) => new()
    {
        TreeId = treeId,
        Mode = settings.Mode switch
        {
            HistoryRetentionMode.FullValue => TreeHistoryRetentionMode.FullValue,
            HistoryRetentionMode.Hybrid => TreeHistoryRetentionMode.Hybrid,
            _ => TreeHistoryRetentionMode.MetadataOnly,
        },
        Window = settings.Window,
    };

    /// <summary>
    /// Projects the current effective B+ node capacity (via the registry, default-seeded) onto the
    /// transport-agnostic <see cref="TreeResizeStatus"/>. The requested-capacity fields
    /// echo the trigger's target and are <see langword="null"/> for a standalone status
    /// read or an undo.
    /// </summary>
    private async Task<TreeResizeStatus> ReadResizeStatusAsync(
        string effectiveTreeId, string reportedTreeId, int? requestedMaxLeafKeys, int? requestedMaxInternalChildren)
    {
        // Already authorized at the facade boundary (TreeRead for a standalone
        // status read, TreeLifecycle for the trigger and undo paths); see
        // ReadReshardStatusAsync for why this internal continuation carries
        // system origin instead of re-authorizing at the grain's Read gate.
        bool complete;
        bool undoRequested;
        ResizeProgress progress;
        Orleans.Lattice.BPlusTree.Grains.LatticeGrain.ThrowIfSystemTree(effectiveTreeId);
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            // One fused coordinator read replaces ILattice.IsResizeCompleteAsync and
            // ILattice.IsResizeUndoPendingAsync (each a LatticeGrain hop forwarding to
            // this coordinator) plus the direct GetProgressAsync: 5 grain calls -> 1.
            // The system-tree rejection the ILattice verbs applied is kept above.
            var status = await _grainFactory.GetGrain<ITreeResizeGrain>(effectiveTreeId)
                .GetStatusAsync()
                .ConfigureAwait(false);
            complete = status.Idle;
            undoRequested = status.UndoPending;
            progress = status.Progress;
        }

        var entry = await _grainFactory.GetLatticeRegistry()
            .GetEntryAsync(effectiveTreeId)
            .ConfigureAwait(false);

        // An accepted undo is reported ahead of the resize it unwinds, and
        // reports no units: the unwind is one idempotent step with no durable
        // position inside it.
        var running = !undoRequested && !complete && progress.InProgress;
        return new TreeResizeStatus
        {
            TreeId = reportedTreeId,
            InProgress = !complete,
            CurrentMaxLeafKeys = entry?.MaxLeafKeys ?? LatticeConstants.DefaultMaxLeafKeys,
            CurrentMaxInternalChildren = entry?.MaxInternalChildren ?? LatticeConstants.DefaultMaxInternalChildren,
            RequestedMaxLeafKeys = requestedMaxLeafKeys,
            RequestedMaxInternalChildren = requestedMaxInternalChildren,
            UndoRequested = undoRequested,
            Phase = undoRequested ? TreeResizePhase.Undo : running ? ToResizePhase(progress.Phase) : null,
            CompletedUnits = running ? progress.CompletedUnits : 0,
            TotalUnits = running && progress.TotalUnits > 0 ? progress.TotalUnits : null,
            BootstrapEntriesApplied = running && progress.BootstrapEntriesApplied > 0
                ? progress.BootstrapEntriesApplied
                : null,
        };
    }

    /// <summary>
    /// Resolves the composed backup/restore engine, throwing a clear
    /// <see cref="InvalidOperationException"/> when no backup add-on is registered so a
    /// restore verb fails with an actionable message rather than a null reference.
    /// </summary>
    private ILatticeBackupRestoreService RequireRestoreService() =>
        _restoreService ?? throw new InvalidOperationException(
            "No backup/restore engine is registered on this cluster. Register the "
            + "Orleans.Lattice.Backup add-on to enable tree-administration restore.");

    /// <summary>
    /// Projects the backup engine's <see cref="LatticeRestoreResult"/> onto the
    /// transport-agnostic <see cref="TreeRestoreResult"/>, reporting
    /// <paramref name="reportedTreeId"/> (the caller's own unqualified name) as the
    /// target rather than the internally-composed, tenant-scoped id.
    /// </summary>
    private static TreeRestoreResult ToRestoreResult(LatticeRestoreResult result, string reportedTreeId) =>
        new()
        {
            BackupId = result.BackupId,
            TargetTreeId = reportedTreeId,
            Mode = ToRestoreMode(result.Mode),
            OperationId = result.OperationId,
            ManifestChain = result.ManifestChain,
            EntriesApplied = result.EntriesApplied,
            ShadowPhysicalTreeId = result.ShadowPhysicalTreeId,
            PreviousPhysicalTreeId = result.PreviousPhysicalTreeId,
        };

    /// <summary>Projects the backup engine's <see cref="LatticeRestoreResult"/> onto the transport-agnostic <see cref="TreeRestoreResult"/>.</summary>
    private static TreeRestoreResult ToRestoreResult(LatticeRestoreResult result) =>
        ToRestoreResult(result, result.TargetTreeId);

    /// <summary>
    /// Reconstructs the backup engine's <see cref="LatticeRestoreResult"/> from the
    /// transport-agnostic <see cref="TreeRestoreResult"/> for a revert, addressing
    /// <paramref name="effectiveTreeId"/> (the tenant-composed target) rather than
    /// the unqualified name the DTO carries.
    /// </summary>
    private static LatticeRestoreResult ToRestoreResult(TreeRestoreResult restore, string effectiveTreeId) =>
        new(
            restore.BackupId,
            effectiveTreeId,
            ToRestoreMode(restore.Mode),
            restore.OperationId,
            restore.ManifestChain,
            restore.EntriesApplied,
            restore.ShadowPhysicalTreeId,
            restore.PreviousPhysicalTreeId);

    /// <summary>Maps the backup engine's restore mode onto the transport-agnostic <see cref="TreeRestoreMode"/>.</summary>
    private static TreeRestoreMode ToRestoreMode(LatticeRestoreMode mode) => mode switch
    {
        LatticeRestoreMode.ShadowCutover => TreeRestoreMode.ShadowCutover,
        _ => TreeRestoreMode.InPlace,
    };

    /// <summary>Maps the transport-agnostic <see cref="TreeRestoreMode"/> back onto the backup engine's restore mode.</summary>
    private static LatticeRestoreMode ToRestoreMode(TreeRestoreMode mode) => mode switch
    {
        TreeRestoreMode.ShadowCutover => LatticeRestoreMode.ShadowCutover,
        _ => LatticeRestoreMode.InPlace,
    };

    /// <summary>
    /// Reads the deletion snapshot straight from the per-tree deletion coordinator
    /// (a pure read that asserts no internal-origin marker) and projects it onto the
    /// transport-agnostic <see cref="TreeDeletionStatus"/>.
    /// </summary>
    private async Task<TreeDeletionStatus> ReadStatusAsync(string effectiveTreeId, string reportedTreeId)
    {
        var snapshot = await _grainFactory.GetGrain<ITreeDeletionGrain>(effectiveTreeId)
            .GetDeletionStatusAsync()
            .ConfigureAwait(false);
        return ToStatus(reportedTreeId, snapshot);
    }

    /// <summary>
    /// Projects the core <see cref="TreeDeletionSnapshot"/> onto the public
    /// <see cref="TreeDeletionStatus"/> DTO.
    /// </summary>
    private static TreeDeletionStatus ToStatus(string treeId, TreeDeletionSnapshot snapshot) =>
        new()
        {
            TreeId = treeId,
            IsDeleted = snapshot.IsDeleted,
            DeletedAtUtc = snapshot.DeletedAtUtc,
            RecoveryDeadlineUtc = snapshot.RecoveryDeadlineUtc,
            PurgeInProgress = snapshot.PurgeInProgress,
            PurgeComplete = snapshot.PurgeComplete,
            CanRecover = snapshot.CanRecover,
            PurgedShardCount = snapshot.PurgedShardCount,
            PurgeShardCount = snapshot.PurgeShardCount,
            RecoverInProgress = snapshot.RecoverInProgress,
        };

    /// <summary>
    /// Rejects a reserved system tree id (the <see cref="LatticeConstants.SystemTreePrefix"/>
    /// namespace) fail-closed at the facade boundary, so a reserved-id mutation is
    /// refused before any grain is dialed. The registry enforces the same guard, but
    /// asserting it here keeps the rejection unit-testable without a throwing registry.
    /// </summary>
    /// <remarks>
    /// Also rejects an id in the structural tenant namespace (<c>t/{tenant}/{name}</c>)
    /// that the ambient active tenant does not own. That namespace is composed
    /// internally - this facade composes it from the caller's unqualified name
    /// through <see cref="ITenantContextResolver"/>, <c>LatticeTenantScopedTreeAdmin</c>
    /// composes it under the tenant in scope, and the data plane refuses a direct
    /// user-origin write to a <c>t/</c> id outright - so a caller-supplied id
    /// naming a namespace the caller is not operating in has no legitimate source.
    /// Without this the two paths disagreed: tree administration happily created
    /// <c>t/other/name</c> while every subsequent read and write against it faulted
    /// on the data plane's reserved-namespace guard, leaving a registered,
    /// catalogued, permanently unusable tree inside another tenant's namespace. A
    /// composed id whose owner IS the active tenant is allowed through unchanged,
    /// which is exactly what the facade's own composition produces, so a tenant
    /// caller naming its own tree by its unqualified name passes cleanly. A
    /// well-formed id owned by a different tenant than the active one is a
    /// cross-tenant crossing rather than a namespace misuse: it passes to the
    /// authorizer only when the tenancy gate will decide it against the owner's
    /// delegated grants, and is otherwise refused with
    /// <see cref="LatticeAuthorizationDeniedException"/> (issue #6386). A
    /// <c>t/</c> id the caller may not name is refused with
    /// <see cref="LatticeReservedTreeNamespaceException"/>, the same type the data
    /// plane throws for it; the <see cref="LatticeConstants.SystemTreePrefix"/>
    /// namespace is refused with <see cref="ArgumentException"/>.
    /// </remarks>
    /// <param name="treeId">The (already tenant-composed) tree id to guard.</param>
    /// <param name="paramName">
    /// The name of the facade parameter the id arrived on, so a verb taking a
    /// second tree id (an alias target, a snapshot destination) reports the
    /// rejection against the right argument.
    /// </param>
    private void ThrowIfReserved(string treeId, string paramName = "treeId")
    {
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"Tree id '{treeId}' is reserved: the '{LatticeConstants.SystemTreePrefix}' namespace is managed by the library.",
                paramName);
        }

        if (!LatticeTenantTrees.IsTenantScoped(treeId))
        {
            return;
        }

        var owner = LatticeTenantTrees.GetOwner(treeId);
        var active = LatticeActiveTenantContext.Current;
        if (active is { Value: not null } activeTenant
            && owner.IsTenantOwned
            && owner.Tenant.Equals(activeTenant))
        {
            return;
        }

        // A well-formed id owned by another tenant than the active one is a
        // cross-tenant crossing (issue #6386). It is handed to the authorizer that
        // every verb consults next only when that gate will decide it against the
        // owner's delegated grants (tenancy marker registered, real gate, not
        // bypassed); otherwise it is denied here, fail-closed, as an authorization
        // failure. Mirrors the data plane's LatticeGrain reserved-namespace guard.
        if (LatticeTenantCrossingGuard.IsCrossing(treeId))
        {
            if (_crossingMarker is not null
                && _authorizer.IsGateActive
                && !LatticeAccessGateContext.IsGateBypassed)
            {
                return;
            }

            throw LatticeTenantCrossingGuard.CreateUndecidableCrossingDenial(treeId, LatticeOperation.Admin);
        }

        // Same exception type as the data plane's guard for the structural tenant
        // namespace, so callers and the gRPC status mapping see one failure shape
        // for one refusal (issue #6819).
        throw new LatticeReservedTreeNamespaceException(
            treeId,
            $"Tree id '{treeId}' is reserved: the '{LatticeTenantTrees.SegmentPrefix}' namespace is the structural "
            + "tenant namespace and is composed internally by the Lattice tenancy layer. Administer a tenant's tree "
            + "through the tenant-scoped tree-administration surface, by its unqualified name.");
    }

    /// <summary>
    /// Rejects a reserved <b>system data</b> tree id (the
    /// <see cref="LatticeConstants.SystemDataTreePrefix"/> namespace, for example
    /// <c>sys-auth-policy</c> or <c>sys-membership-groups</c>) for the verbs whose
    /// contract documents that a reserved system tree is refused.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is deliberately narrower than <see cref="ThrowIfReserved"/>, which
    /// guards the <c>_lattice_</c> control namespace and the structural tenant
    /// namespace. The <c>sys-</c> trees are ordinary Lattice trees that first-party
    /// add-ons own as their durable store: an add-on writes to them under a
    /// system-origin scope, and the data plane already refuses a user-origin write.
    /// Broadening <see cref="ThrowIfReserved"/> to cover them would change every
    /// verb that calls it, so the extra guard is applied only where the tool
    /// contract promises it.
    /// </para>
    /// <para>
    /// The concrete hazard it closes is retention: an operator could bound the
    /// durable history window of the authorization policy tree, which would age out
    /// auth history the add-on owns and never asked to have expired.
    /// </para>
    /// </remarks>
    /// <param name="treeId">The (already tenant-composed) tree id to guard.</param>
    /// <param name="paramName">The name of the facade parameter the id arrived on.</param>
    private static void ThrowIfSystemDataTree(string treeId, string paramName = "treeId")
    {
        if (treeId.StartsWith(LatticeConstants.SystemDataTreePrefix, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"Tree id '{treeId}' is reserved: the '{LatticeConstants.SystemDataTreePrefix}' namespace holds "
                + "first-party add-on state and its history retention is managed by the owning add-on.",
                paramName);
        }
    }

    /// <summary>
    /// Validates a bulk-load session operation id. It must be non-empty and must not
    /// contain <c>'/'</c>, because the facade composes the per-chunk core operation id
    /// as <c>"{operationId}/{chunkIndex}"</c>; a caller id carrying <c>'/'</c> would
    /// collide chunk boundaries and break the idempotent per-chunk keying.
    /// </summary>
    private static void ThrowIfInvalidOperationId(string operationId)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);
        if (operationId.Contains('/'))
        {
            throw new ArgumentException(
                "The bulk-load operation id must not contain '/'.",
                nameof(operationId));
        }
    }

    /// <summary>
    /// Projects a nullable <see cref="TreeRegistryEntry"/> into the transport-agnostic
    /// <see cref="TreeConfigurationReport"/>. A <c>null</c> entry reports the tree as
    /// not existing with every other field at its unset default.
    /// </summary>
    private static TreeConfigurationReport ProjectConfig(string treeId, TreeRegistryEntry? entry) =>
        new()
        {
            TreeId = treeId,
            Exists = entry is not null,
            PhysicalTreeId = entry?.PhysicalTreeId,
            ShardCount = entry?.ShardCount,
            MaxLeafKeys = entry?.MaxLeafKeys,
            MaxInternalChildren = entry?.MaxInternalChildren,
            PublishEvents = entry?.PublishEvents,
            MaintainProjectionDigest = entry?.MaintainProjectionDigest,
            ProjectionDigestPermanentlyDisabled = entry?.ProjectionDigestPermanentlyDisabled ?? false,
            HistoryRetentionMode = entry?.HistoryRetentionMode,
            HistoryRetentionWindowTicks = entry?.HistoryRetentionWindowTicks,
            WalMaxRetainedBytes = entry?.WalMaxRetainedBytes,
        };
}
