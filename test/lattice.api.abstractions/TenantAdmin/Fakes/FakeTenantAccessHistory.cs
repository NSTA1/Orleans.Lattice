using Orleans.Lattice.Api.State;

namespace Orleans.Lattice.Api.TenantAdmin.Fakes;

/// <summary>
/// Seeded per-tenant change history for the tenant-access fakes: the revisions of a
/// group or rule, keyed by tenant and local name, paged oldest first with an opaque
/// offset cursor. Keys are confined to their tenant, so one tenant's history is
/// never returned for another.
/// </summary>
internal sealed class FakeTenantAccessHistory
{
    private readonly Dictionary<(string Tenant, string Name), List<EntryRevisionRecord>> _revisions = [];

    /// <summary>Appends <paramref name="revisions"/> to the history of <paramref name="name"/> in <paramref name="tenantId"/>.</summary>
    /// <param name="tenantId">The tenant.</param>
    /// <param name="name">The group name or tenant-local rule id.</param>
    /// <param name="revisions">The revisions, oldest first.</param>
    public void Seed(string tenantId, string name, IEnumerable<EntryRevisionRecord> revisions)
    {
        ArgumentNullException.ThrowIfNull(revisions);
        if (!_revisions.TryGetValue((tenantId, name), out var list))
        {
            list = [];
            _revisions[(tenantId, name)] = list;
        }

        list.AddRange(revisions);
    }

    /// <summary>Reads one page of the history of <paramref name="name"/> in <paramref name="tenantId"/>.</summary>
    /// <param name="tenantId">The tenant.</param>
    /// <param name="name">The group name or tenant-local rule id.</param>
    /// <param name="limit">The page size; non-positive reads everything.</param>
    /// <param name="continuationToken">The cursor of a previous page, or <see langword="null"/>.</param>
    /// <returns>The page; <see cref="StateQueryStatus.KeyNotFound"/> when nothing was seeded.</returns>
    public TenantAccessHistoryPage Read(string tenantId, string name, int limit, string? continuationToken)
    {
        if (!_revisions.TryGetValue((tenantId, name), out var list) || list.Count == 0)
        {
            return new TenantAccessHistoryPage { Status = StateQueryStatus.KeyNotFound };
        }

        var start = string.IsNullOrEmpty(continuationToken) ? 0 : int.Parse(continuationToken, System.Globalization.CultureInfo.InvariantCulture);
        var count = limit <= 0 ? list.Count - start : Math.Min(limit, list.Count - start);
        var next = start + count < list.Count ? (start + count).ToString(System.Globalization.CultureInfo.InvariantCulture) : null;
        return new TenantAccessHistoryPage
        {
            Status = StateQueryStatus.Found,
            Revisions = list.GetRange(start, count),
            ContinuationToken = next,
            Bound = EntryHistoryBound.BoundedByAge,
        };
    }
}
