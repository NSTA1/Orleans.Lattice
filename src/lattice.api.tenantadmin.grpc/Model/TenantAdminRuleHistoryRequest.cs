namespace Orleans.Lattice.Api.TenantAdmin.Grpc;

/// <summary>
/// Wire request for the <c>GetTenantRuleHistory</c> RPC: one page of the change
/// history of one of a tenant's tenant-tier rules, named by its tenant-local id.
/// </summary>
[GenerateSerializer]
[Alias(GrpcTenantAdminTypeAliases.TenantAdminRuleHistoryRequest)]
[Immutable]
public sealed record TenantAdminRuleHistoryRequest
{
    /// <summary>The tenant id that owns the rule.</summary>
    [Id(0)] public required string TenantId { get; init; }

    /// <summary>The rule's tenant-local id.</summary>
    [Id(1)] public required string RuleId { get; init; }

    /// <summary>The page size requested; the facade clamps it.</summary>
    [Id(2)] public int Limit { get; init; }

    /// <summary>The continuation token from the previous page, or <see langword="null"/> for the first page.</summary>
    [Id(3)] public string? ContinuationToken { get; init; }
}
