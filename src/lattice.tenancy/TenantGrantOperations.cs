namespace Orleans.Lattice.Tenancy;

/// <summary>
/// The set of operations a <see cref="CrossTenantGrant"/> authorizes on the
/// granting tenant's scope. A flags enum so a single grant can authorize any
/// combination; <see cref="ReadWrite"/> is the common read-and-write pair.
/// </summary>
/// <remarks>
/// The numeric values are wire and persisted format: a value is only ever
/// appended, never renumbered or reused.
/// </remarks>
[GenerateSerializer]
[Alias(TenantTypeAliases.TenantGrantOperations)]
[Flags]
public enum TenantGrantOperations
{
    /// <summary>No operation is authorized (an inert grant).</summary>
    None = 0,

    /// <summary>Read operations are authorized.</summary>
    Read = 1,

    /// <summary>Write operations are authorized.</summary>
    Write = 2,

    /// <summary>Both read and write operations are authorized.</summary>
    ReadWrite = Read | Write,

    /// <summary>
    /// Administrative operations (<see cref="LatticeOperation.Admin"/>) are
    /// authorized. Deliberately distinct from <see cref="Write"/>: a grant must
    /// carry this bit explicitly for the grantee to clear the tenant layer for an
    /// administrative verb on the granting tenant's scope, and neither
    /// <see cref="Write"/> nor <see cref="ReadWrite"/> confers it.
    /// </summary>
    Admin = 4,
}
