namespace Orleans.Lattice.Api.TenantAdmin;

/// <summary>
/// Reads the change history of one key in a reserved access tree (the membership
/// groups tree or the policy tree) on behalf of a tenant-access facade. The facade
/// authorizes the caller and composes the tree id and key from the tenant the call
/// names before it reaches this seam; this seam performs no authorization of its own
/// and is never exposed to a caller directly.
/// </summary>
internal interface ITenantAccessHistoryReader
{
    /// <summary>Reads one oldest-first page of the history of <paramref name="key"/> in <paramref name="treeId"/>.</summary>
    /// <param name="treeId">The reserved tree to read.</param>
    /// <param name="key">The key whose history to read.</param>
    /// <param name="limit">The maximum revisions to return; already clamped by the caller.</param>
    /// <param name="continuationToken">The cursor from a previous page, or <c>null</c> for the first page.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    Task<TenantAccessHistoryPage> ReadAsync(
        string treeId, string key, int limit, string? continuationToken, CancellationToken cancellationToken);
}
