using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Orleans.Lattice;
using Orleans.Lattice.Tenancy;

namespace Orleans.Lattice.Api.TenantAdmin;

/// <summary>
/// The in-process implementation of the transport-agnostic read-only
/// <see cref="ILatticeTenantSelfService"/> tenant self-awareness facade. It is the
/// single narrowest seam at which a caller's tenant context is projected and the
/// tenants it may enumerate or inspect are scoped, fail-closed, to its resolved
/// subject; every transport binding (the MCP tool group) is a thin adapter over
/// this one surface. It is an append-only sibling of <see cref="LatticeTenantAdmin"/>
/// and <see cref="LatticeTenantRegionAdmin"/> and shares their conventions, so the
/// mutating lifecycle facades are unchanged.
/// </summary>
/// <remarks>
/// <para>
/// <b>Leak-free enumeration.</b> Enumeration and inspection are scoped to the
/// caller's resolved subject through the tenancy <see cref="ITenantPolicyEngine"/>:
/// the caller sees only the tenants it administers plus its own non-default
/// current tenant, and <see cref="GetTenantAsync"/> unifies an absent tenant with
/// an inaccessible one into a single <see cref="TenantNotFoundException"/>, so no
/// caller can probe for a tenant outside its authority. An anonymous or unresolved
/// subject administers nothing.
/// </para>
/// <para>
/// <b>Subject resolution mirrors the admin authorizer.</b> The caller subject is
/// resolved through the same membership seam the mutating facades use: a warm
/// synchronous cache hit avoids any directory read, and a cache miss reads the
/// membership directory's own gated trees under a system-origin scope. No
/// authorization gate is consulted here because this facade grants no lifecycle
/// authority; visibility alone is enforced through the policy engine.
/// </para>
/// </remarks>
internal sealed class LatticeTenantSelfService : ILatticeTenantSelfService
{
    private readonly ITenantContextResolver _resolver;
    private readonly ITenantPolicyEngine _policyEngine;
    private readonly ITenantRegistry _registry;
    private readonly ILatticeMembershipContext? _membership;
    private readonly ILogger _logger;

    /// <summary>
    /// Initializes a new <see cref="LatticeTenantSelfService"/>.
    /// </summary>
    /// <param name="resolver">The ambient tenant-context resolver used to report the caller's current tenant. Must not be <c>null</c>.</param>
    /// <param name="policyEngine">The tenancy policy engine that scopes enumeration to the caller's subject. Must not be <c>null</c>.</param>
    /// <param name="registry">The tenancy engine's lifecycle store, read for status and residency. Must not be <c>null</c>.</param>
    /// <param name="membership">
    /// The membership context used to resolve the caller subject, or <c>null</c>
    /// when none is registered (every caller then resolves to
    /// <see cref="LatticeSubject.Anonymous"/>, which administers no tenant).
    /// </param>
    /// <param name="logger">The logger that records the specific cause of a denied standing read at debug level, or <c>null</c> for none.</param>
    /// <exception cref="ArgumentNullException"><paramref name="resolver"/>, <paramref name="policyEngine"/>, or <paramref name="registry"/> is <c>null</c>.</exception>
    public LatticeTenantSelfService(
        ITenantContextResolver resolver,
        ITenantPolicyEngine policyEngine,
        ITenantRegistry registry,
        ILatticeMembershipContext? membership = null,
        ILogger<LatticeTenantSelfService>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(resolver);
        ArgumentNullException.ThrowIfNull(policyEngine);
        ArgumentNullException.ThrowIfNull(registry);
        _resolver = resolver;
        _policyEngine = policyEngine;
        _registry = registry;
        _membership = membership;
        _logger = (ILogger?)logger ?? NullLogger.Instance;
    }

    /// <inheritdoc />
    public async Task<TenantDescriptor> GetCurrentTenantAsync(CancellationToken cancellationToken = default)
    {
        var tenant = await _resolver.ResolveCurrentAsync(cancellationToken).ConfigureAwait(false);
        if (tenant.Value is null)
        {
            // The resolver refused the assertion. Its fence admits only an active
            // tenant, so a suspended tenant's own admins land here too; they may
            // still read that tenant's standing (issue #6414). Every other denial -
            // an unregistered tenant, a non-member, an anonymous caller - throws
            // the same generic denial, so nothing distinguishes them.
            return await GetSuspendedStandingAsync(cancellationToken).ConfigureAwait(false);
        }

        var status = await ReadStatusAsync(tenant, cancellationToken).ConfigureAwait(false);
        return new TenantDescriptor
        {
            TenantId = tenant.Value,
            Status = status,
            IsDefault = tenant.IsDefault,
        };
    }

    /// <summary>
    /// Answers <see cref="GetCurrentTenantAsync"/> for an asserted tenant the
    /// resolver refused, through the policy engine's separate standing-read rule:
    /// the subject's admission is decided first, exactly as the active-tenant fence
    /// would decide it were the tenant active, and only an admitted subject is told
    /// the tenant's status. Fails closed with the generic denial otherwise; the
    /// specific cause is logged at debug level only.
    /// </summary>
    private async Task<TenantDescriptor> GetSuspendedStandingAsync(CancellationToken cancellationToken)
    {
        if (LatticeActiveTenantContext.Current is not { Value: not null } asserted || asserted.IsDefault)
        {
            throw new LatticeTenantAccessDeniedException();
        }

        var subject = await ResolveSubjectAsync(cancellationToken).ConfigureAwait(false);
        if (subject.IsAnonymous || string.IsNullOrEmpty(subject.SubjectId))
        {
            LogStandingDenied(asserted, "the caller subject is anonymous");
            throw new LatticeTenantAccessDeniedException();
        }

        var decision = _policyEngine.ValidateTenantStandingRead(
            subject.SubjectId, subject.GroupIds ?? Array.Empty<string>(), asserted);
        if (!decision.Allowed)
        {
            LogStandingDenied(asserted, decision.Reason);
            throw new LatticeTenantAccessDeniedException();
        }

        // Admitted under the tenant id it was read for only, and only while it is
        // not active: an active tenant the resolver still refused (a stale
        // snapshot, say) is not this exception's to report.
        var record = await _registry.GetAsync(asserted, cancellationToken).ConfigureAwait(false);
        if (record is null || !record.Id.Equals(asserted) || record.Status == TenantStatus.Active)
        {
            LogStandingDenied(asserted, "the registry record is absent, misdirected, or active");
            throw new LatticeTenantAccessDeniedException();
        }

        return new TenantDescriptor
        {
            TenantId = asserted.Value,
            Status = TenantLifecycleMapping.ToLifecycleStatus(record.Status),
            IsDefault = false,
        };
    }

    private void LogStandingDenied(TenantId tenant, string? reason)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
        {
            _logger.LogDebug(
                "Tenant standing read for asserted tenant '{Tenant}' was denied: {Reason}",
                tenant.Value,
                reason);
        }
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<TenantDescriptor>> ListAccessibleTenantsAsync(
        CancellationToken cancellationToken = default)
    {
        var accessible = new SortedSet<string>(StringComparer.Ordinal);

        // The caller's own current tenant is always visible to itself, but the
        // reserved default tenant is the "no tenant" pseudo-tenant, so it is only
        // surfaced when the caller is operating under a real, non-default tenant.
        var current = await _resolver.ResolveCurrentAsync(cancellationToken).ConfigureAwait(false);
        ThrowIfDenied(current);

        if (!current.IsDefault)
        {
            accessible.Add(current.Value);
        }

        // Tenants the caller may act as, scoped to its resolved subject and the
        // groups it resolves to: under delegated tenant access administration a
        // member through a tenant group (or a group entry in an admin set) is
        // admitted, and with the feature off the engine answers the exact-id admin
        // set alone. An anonymous or unresolved subject administers nothing, so it
        // fails closed to an empty set.
        var subject = await ResolveSubjectAsync(cancellationToken).ConfigureAwait(false);
        if (!subject.IsAnonymous && !string.IsNullOrEmpty(subject.SubjectId))
        {
            foreach (var tenant in _policyEngine.ResolveAllowedTenants(subject.SubjectId, subject.GroupIds ?? Array.Empty<string>()))
            {
                accessible.Add(tenant.Value);
            }
        }

        if (accessible.Count == 0)
        {
            return Array.Empty<TenantDescriptor>();
        }

        var descriptors = new List<TenantDescriptor>(accessible.Count);
        foreach (var tenantId in accessible)
        {
            _ = TenantId.TryParse(tenantId, out var tenant);
            var status = await ReadStatusAsync(tenant, cancellationToken).ConfigureAwait(false);
            descriptors.Add(new TenantDescriptor
            {
                TenantId = tenantId,
                Status = status,
                IsDefault = tenant.IsDefault,
            });
        }

        return descriptors;
    }

    /// <inheritdoc />
    public async Task<TenantStatusReport> GetTenantAsync(
        string tenantId, CancellationToken cancellationToken = default)
    {
        var tenant = TenantAdminArguments.ParseTenantId(tenantId);

        if (!await IsAccessibleAsync(tenant, cancellationToken).ConfigureAwait(false))
        {
            // Unify "no such tenant" and "not authorized to see it" into one
            // outcome so a caller can never probe for a tenant outside its
            // authority by distinguishing the two.
            throw new TenantNotFoundException(tenant.Value);
        }

        var record = await _registry.GetAsync(tenant, cancellationToken).ConfigureAwait(false)
            ?? throw new TenantNotFoundException(tenant.Value);

        return new TenantStatusReport
        {
            TenantId = tenant.Value,
            Status = TenantLifecycleMapping.ToLifecycleStatus(record.Status),
            IsDefault = tenant.IsDefault,
            Regions = TenantLifecycleMapping.DescribeRegions(record),
            Quotas = TenantQuotasMapping.ToDescriptor(record.Quotas),
        };
    }

    private async Task<bool> IsAccessibleAsync(TenantId tenant, CancellationToken cancellationToken)
    {
        // A caller can always inspect its own non-default current tenant.
        var current = await _resolver.ResolveCurrentAsync(cancellationToken).ConfigureAwait(false);
        if (!current.IsDefault && string.Equals(current.Value, tenant.Value, StringComparison.Ordinal))
        {
            return true;
        }

        var subject = await ResolveSubjectAsync(cancellationToken).ConfigureAwait(false);
        if (subject.IsAnonymous || string.IsNullOrEmpty(subject.SubjectId))
        {
            return false;
        }

        foreach (var allowed in _policyEngine.ResolveAllowedTenants(subject.SubjectId, subject.GroupIds ?? Array.Empty<string>()))
        {
            if (string.Equals(allowed.Value, tenant.Value, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private async Task<TenantLifecycleStatus> ReadStatusAsync(TenantId tenant, CancellationToken cancellationToken)
    {
        // The uninitialised default(TenantId) is the resolver's fail-closed "no
        // valid tenant" sentinel, not the reserved default tenant (whose Value is
        // "default"). It must never be reported as a live tenant: callers guard
        // with ThrowIfDenied before reaching here, so this is a defensive floor
        // rather than a reachable path.
        if (tenant.Value is null)
        {
            throw new LatticeTenantAccessDeniedException();
        }

        var record = await _registry.GetAsync(tenant, cancellationToken).ConfigureAwait(false);
        return record is null ? TenantLifecycleStatus.Active : TenantLifecycleMapping.ToLifecycleStatus(record.Status);
    }

    /// <summary>
    /// Fails closed when the resolver denied the caller's assertion. The resolver
    /// signals a denial by resolving the uninitialised <c>default(TenantId)</c>
    /// "no tenant" value - a <c>null</c> <see cref="TenantId.Value"/>, distinct
    /// from the reserved <see cref="TenantId.Default"/> - which the data plane
    /// already turns into a <see cref="LatticeTenantAccessDeniedException"/>. This
    /// surface must agree: reporting the sentinel as a tenant would answer "which
    /// tenant am I acting as" with a fabricated live descriptor for an assertion
    /// that was actually refused, and would emit an entry with a <c>null</c> id
    /// into the accessible-tenant list.
    /// </summary>
    private static void ThrowIfDenied(TenantId tenant)
    {
        if (tenant.Value is null)
        {
            throw new LatticeTenantAccessDeniedException();
        }
    }

    private ValueTask<LatticeSubject> ResolveSubjectAsync(CancellationToken cancellationToken)
    {
        if (_membership is null)
        {
            return new ValueTask<LatticeSubject>(LatticeSubject.Anonymous);
        }

        // Warm fast path: a cached or anonymous subject resolves synchronously
        // with no directory read, so the system-origin scope is unnecessary.
        if (_membership.TryResolveCurrent(out var subject))
        {
            return new ValueTask<LatticeSubject>(subject);
        }

        // Cache miss: resolution reads the membership directory's own gated trees,
        // so it must run under a system-origin scope to bypass the gate.
        return ResolveUncachedAsync(cancellationToken);
    }

    private async ValueTask<LatticeSubject> ResolveUncachedAsync(CancellationToken cancellationToken)
    {
        using (LatticeSystemOrigin.Enter())
        {
            return await _membership!.ResolveCurrentAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
