namespace Orleans.Lattice.Api.TenantAdmin;

/// <summary>Shared bounds for the tenant-access history reads.</summary>
internal static class TenantAccessHistory
{
    /// <summary>The most revisions one history page returns.</summary>
    internal const int MaxPageSize = 200;

    /// <summary>Clamps a requested page size to <c>1..<see cref="MaxPageSize"/></c>.</summary>
    internal static int ClampLimit(int limit) => Math.Clamp(limit, 1, MaxPageSize);

    /// <summary>
    /// Returns the registered reader, or throws when none is registered so the surface
    /// fails closed rather than answering as if the history were empty.
    /// </summary>
    internal static ITenantAccessHistoryReader Require(ITenantAccessHistoryReader? reader) =>
        reader ?? throw new InvalidOperationException(
            "No tenant-access history reader is registered; register the tenant administration surface with its default services.");
}
