using Orleans.Lattice.Api.State;

namespace Orleans.Lattice.Api.TenantAdmin;

/// <summary>
/// One page of the change history of a tenant's group or tenant-tier rule, read
/// oldest first. It is returned by
/// <see cref="ILatticeTenantDirectoryAdmin.GetGroupHistoryAsync(string, string, int, string?, CancellationToken)"/>
/// and
/// <see cref="ILatticeTenantPolicyAdmin.GetRuleHistoryAsync(string, string, int, string?, CancellationToken)"/>,
/// which authorize the caller as a platform operator or an admin of the tenant and
/// read the reserved membership or policy tree on its behalf. The generic state API
/// never exposes those reserved trees.
/// </summary>
/// <remarks>
/// The shape is additive. An authoring principal per revision can be added later,
/// either as a new <c>[Id]</c> on <see cref="EntryRevisionRecord"/> or as a parallel
/// per-revision list here, without breaking a caller or the wire format.
/// </remarks>
[GenerateSerializer]
[Alias(ApiTenantAdminTypeAliases.TenantAccessHistoryPage)]
[Immutable]
public sealed record TenantAccessHistoryPage
{
    /// <summary>
    /// The read outcome: <see cref="StateQueryStatus.Found"/> when the history was read,
    /// <see cref="StateQueryStatus.KeyNotFound"/> when the group or rule has no
    /// recorded history (or, for a rule, does not exist), and
    /// <see cref="StateQueryStatus.TreeNotFound"/> when the backing reserved tree does
    /// not exist on this cluster.
    /// </summary>
    [Id(0)] public StateQueryStatus Status { get; init; }

    /// <summary>The revisions on this page, oldest first. Empty unless <see cref="Status"/> is <see cref="StateQueryStatus.Found"/>.</summary>
    [Id(1)] public IReadOnlyList<EntryRevisionRecord> Revisions { get; init; } = Array.Empty<EntryRevisionRecord>();

    /// <summary>The cursor to pass back for the next page, or <see langword="null"/> when this is the last page.</summary>
    [Id(2)] public string? ContinuationToken { get; init; }

    /// <summary>How completely the backing substrate retains the history.</summary>
    [Id(3)] public EntryHistoryBound Bound { get; init; }

    /// <summary>
    /// The earliest point still retained when <see cref="Bound"/> is
    /// <see cref="EntryHistoryBound.Truncated"/>; otherwise <see cref="HybridLogicalClock.Zero"/>.
    /// </summary>
    [Id(4)] public HybridLogicalClock EarliestAvailable { get; init; }
}
