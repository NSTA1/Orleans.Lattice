using Orleans.Lattice.Api.TenantAdmin;

namespace Orleans.Lattice.Api.Mcp;

/// <summary>
/// The pure adapter layer between the tenant-admin MCP tools and the
/// <see cref="ILatticeTenantAdmin"/> facade: one method per tool that maps the
/// tool's arguments onto a facade call and projects the facade result onto the
/// compact MCP DTO. These methods hold no transport, authorization, or
/// fault-translation concern - the fail-closed tenant-admin access gate lives in
/// the facade, the caller credential is stamped on the ambient context by the
/// tool delegate before the method runs, and any escaping fault is translated to
/// an actionable <see cref="ModelContextProtocol.McpException"/> at the shared
/// <see cref="CredentialStampingTool"/> invocation seam - so they are directly
/// unit-testable against a fake facade.
/// </summary>
internal static class TenantAdminToolInvocations
{
    /// <summary>Creates a new tenant in the active status, seeding its admin subjects.</summary>
    /// <param name="admin">The tenant-admin facade. Must not be <c>null</c>.</param>
    /// <param name="tenantId">The tenant id to create.</param>
    /// <param name="adminSubjects">
    /// The tenant-admin subject ids to seed onto the new tenant, or <c>null</c> /
    /// empty to seed the calling subject.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The MCP create-result DTO.</returns>
    public static async Task<McpTenantCreateResult> CreateTenantAsync(
        ILatticeTenantAdmin admin,
        string tenantId,
        IReadOnlyCollection<string>? adminSubjects,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(admin);
        var result = await admin
            .CreateTenantAsync(tenantId, adminSubjects, cancellationToken)
            .ConfigureAwait(false);
        return TenantAdminToolMappings.ToMcp(result);
    }

    /// <summary>Suspends a tenant, transitioning it to the suspended status.</summary>
    /// <param name="admin">The tenant-admin facade. Must not be <c>null</c>.</param>
    /// <param name="tenantId">The tenant id to suspend.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The MCP status-change DTO.</returns>
    public static async Task<McpTenantStatusChangeResult> SuspendTenantAsync(
        ILatticeTenantAdmin admin,
        string tenantId,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(admin);
        var result = await admin.SuspendTenantAsync(tenantId, cancellationToken).ConfigureAwait(false);
        return TenantAdminToolMappings.ToMcp(result);
    }

    /// <summary>Resumes a tenant, transitioning it back to the active status.</summary>
    /// <param name="admin">The tenant-admin facade. Must not be <c>null</c>.</param>
    /// <param name="tenantId">The tenant id to resume.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The MCP status-change DTO.</returns>
    public static async Task<McpTenantStatusChangeResult> ResumeTenantAsync(
        ILatticeTenantAdmin admin,
        string tenantId,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(admin);
        var result = await admin.ResumeTenantAsync(tenantId, cancellationToken).ConfigureAwait(false);
        return TenantAdminToolMappings.ToMcp(result);
    }

    /// <summary>Deletes a tenant, cascading the delete to every tree it owns.</summary>
    /// <param name="admin">The tenant-admin facade. Must not be <c>null</c>.</param>
    /// <param name="tenantId">The tenant id to delete.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The MCP delete-result DTO.</returns>
    public static async Task<McpTenantDeleteResult> DeleteTenantAsync(
        ILatticeTenantAdmin admin,
        string tenantId,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(admin);
        var result = await admin.DeleteTenantAsync(tenantId, cancellationToken).ConfigureAwait(false);
        return TenantAdminToolMappings.ToMcp(result);
    }

    /// <summary>Authors a tenant's resource quotas and burst allowance.</summary>
    /// <param name="admin">The tenant-admin facade. Must not be <c>null</c>.</param>
    /// <param name="tenantId">The tenant id whose quotas to author.</param>
    /// <param name="quotas">The quotas to apply.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The MCP set-quotas DTO.</returns>
    public static async Task<McpTenantSetQuotasResult> SetTenantQuotasAsync(
        ILatticeTenantAdmin admin,
        string tenantId,
        TenantQuotasDescriptor quotas,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(admin);
        var result = await admin.SetTenantQuotasAsync(tenantId, quotas, cancellationToken).ConfigureAwait(false);
        return TenantAdminToolMappings.ToMcp(result);
    }

    /// <summary>
    /// Authors a tenant's allowed region set (an operator action), replacing it
    /// with exactly <paramref name="allowedRegions"/>.
    /// </summary>
    /// <param name="regionAdmin">The region-residency facade. Must not be <c>null</c>.</param>
    /// <param name="tenantId">The tenant id whose allowed set to author.</param>
    /// <param name="allowedRegions">The complete desired allowed region set.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The MCP allowed-region authorization DTO.</returns>
    public static async Task<McpTenantRegionAuthorizationResult> AuthorizeAllowedRegionsAsync(
        ILatticeTenantRegionAdmin regionAdmin,
        string tenantId,
        IReadOnlyCollection<string> allowedRegions,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(regionAdmin);
        var result = await regionAdmin
            .AuthorizeAllowedRegionsAsync(tenantId, allowedRegions, cancellationToken)
            .ConfigureAwait(false);
        return TenantAdminToolMappings.ToMcp(result);
    }

    /// <summary>
    /// Authors a tenant's residency set within its allowed regions (a tenant-admin
    /// action), replacing it with exactly <paramref name="residencyRegions"/>.
    /// </summary>
    /// <param name="regionAdmin">The region-residency facade. Must not be <c>null</c>.</param>
    /// <param name="tenantId">The tenant id whose residency to author.</param>
    /// <param name="residencyRegions">The complete desired residency set.</param>
    /// <param name="allowStrandingUnenrolledTrees">
    /// Whether a drain may proceed even though it strands tenant trees that are not
    /// enrolled for replication. <see langword="false"/> refuses such a drain.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The MCP residency-change DTO.</returns>
    public static async Task<McpTenantResidencyChangeResult> SetResidencyAsync(
        ILatticeTenantRegionAdmin regionAdmin,
        string tenantId,
        IReadOnlyCollection<string> residencyRegions,
        bool allowStrandingUnenrolledTrees,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(regionAdmin);
        var result = await regionAdmin
            .SetResidencyAsync(tenantId, residencyRegions, allowStrandingUnenrolledTrees, cancellationToken)
            .ConfigureAwait(false);
        return TenantAdminToolMappings.ToMcp(result);
    }

    /// <summary>Reads a tenant's per-region residency status (a tenant-admin action).</summary>
    /// <param name="regionAdmin">The region-residency facade. Must not be <c>null</c>.</param>
    /// <param name="tenantId">The tenant id to report on.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The MCP per-region status DTO.</returns>
    public static async Task<McpTenantRegionStatusResult> GetTenantRegionStatusAsync(
        ILatticeTenantRegionAdmin regionAdmin,
        string tenantId,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(regionAdmin);
        var result = await regionAdmin
            .GetTenantRegionStatusAsync(tenantId, cancellationToken)
            .ConfigureAwait(false);
        return TenantAdminToolMappings.ToMcp(result);
    }

    /// <summary>Advances one tenant-region lifecycle step after operator acknowledgement.</summary>
    public static async Task<McpTenantRegionStatusResult> AdvanceRegionAsync(
        ILatticeTenantRegionAdmin regionAdmin,
        string tenantId,
        string regionId,
        bool acknowledgeDataInPlace,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(regionAdmin);
        var result = await regionAdmin
            .AdvanceRegionAsync(tenantId, regionId, acknowledgeDataInPlace, cancellationToken)
            .ConfigureAwait(false);
        return TenantAdminToolMappings.ToMcp(result);
    }
}
