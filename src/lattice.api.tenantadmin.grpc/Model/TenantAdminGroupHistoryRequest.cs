namespace Orleans.Lattice.Api.TenantAdmin.Grpc;

/// <summary>
/// Wire request for the <c>GetTenantGroupHistory</c> RPC: one page of the change
/// history of one of a tenant's groups, named by its tenant-local name.
/// </summary>
[GenerateSerializer]
[Alias(GrpcTenantAdminTypeAliases.TenantAdminGroupHistoryRequest)]
[Immutable]
public sealed record TenantAdminGroupHistoryRequest
{
    /// <summary>The tenant id that owns the group.</summary>
    [Id(0)] public required string TenantId { get; init; }

    /// <summary>The group's tenant-local name.</summary>
    [Id(1)] public required string GroupName { get; init; }

    /// <summary>The page size requested; the facade clamps it.</summary>
    [Id(2)] public int Limit { get; init; }

    /// <summary>The continuation token from the previous page, or <see langword="null"/> for the first page.</summary>
    [Id(3)] public string? ContinuationToken { get; init; }
}
