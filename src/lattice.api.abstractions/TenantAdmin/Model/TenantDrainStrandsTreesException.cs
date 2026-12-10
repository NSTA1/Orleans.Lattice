namespace Orleans.Lattice.Api.TenantAdmin;

/// <summary>
/// Thrown when a tenant admin's residency change would drain a region while the
/// tenant owns trees that are not enrolled for replication. A region added to a
/// tenant's residency is filled only by replication backfill, which copies only
/// enrolled trees, so once every region currently holding an unenrolled tree has
/// drained, that tree is no longer served anywhere. The control facade refuses
/// such a drain fail-closed and names the stranded trees; the caller can enrol
/// them for replication first, or retry with the explicit
/// <c>allowStrandingUnenrolledTrees</c> override to drain knowingly. A transport
/// binding surfaces it as a failed-precondition outcome. Lists only trees owned
/// by <see cref="TenantId"/>.
/// </summary>
public sealed class TenantDrainStrandsTreesException : Exception
{
    /// <summary>
    /// The stable prefix every message of this exception starts with. A remote
    /// client that receives the refusal as transport status text can match it to
    /// recognise the refusal and offer the override.
    /// </summary>
    public const string MessagePrefix = "The residency change would strand tenant trees that are not enrolled for replication";

    /// <summary>The maximum number of tree ids named in <see cref="Exception.Message"/>.</summary>
    public const int MaxTreesNamedInMessage = 10;

    /// <summary>Initialises the exception for <paramref name="tenantId"/>.</summary>
    /// <param name="tenantId">The tenant whose drain was refused.</param>
    /// <param name="drainedRegions">The resident regions the refused change would have drained.</param>
    /// <param name="strandedTrees">The tenant's trees that are not enrolled for replication, ordinally sorted. At least one.</param>
    /// <exception cref="ArgumentNullException"><paramref name="tenantId"/>, <paramref name="drainedRegions"/> or <paramref name="strandedTrees"/> is <c>null</c>.</exception>
    public TenantDrainStrandsTreesException(
        string tenantId, IReadOnlyList<string> drainedRegions, IReadOnlyList<string> strandedTrees)
        : base(BuildMessage(tenantId, drainedRegions, strandedTrees))
    {
        TenantId = tenantId;
        DrainedRegions = drainedRegions;
        StrandedTrees = strandedTrees;
    }

    /// <summary>The tenant whose drain was refused.</summary>
    public string TenantId { get; }

    /// <summary>The resident regions the refused change would have drained.</summary>
    public IReadOnlyList<string> DrainedRegions { get; }

    /// <summary>Every tenant tree that is not enrolled for replication, ordinally sorted.</summary>
    public IReadOnlyList<string> StrandedTrees { get; }

    private static string BuildMessage(
        string tenantId, IReadOnlyList<string> drainedRegions, IReadOnlyList<string> strandedTrees)
    {
        ArgumentNullException.ThrowIfNull(tenantId);
        ArgumentNullException.ThrowIfNull(drainedRegions);
        ArgumentNullException.ThrowIfNull(strandedTrees);

        var named = strandedTrees.Count <= MaxTreesNamedInMessage
            ? string.Join("', '", strandedTrees)
            : string.Join("', '", strandedTrees.Take(MaxTreesNamedInMessage));
        var more = strandedTrees.Count > MaxTreesNamedInMessage
            ? $" and {strandedTrees.Count - MaxTreesNamedInMessage} more"
            : string.Empty;
        return $"{MessagePrefix}: draining region(s) '{string.Join("', '", drainedRegions)}' of tenant '{tenantId}' "
            + $"would leave {strandedTrees.Count} tree(s) with no resident region serving them: '{named}'{more}. "
            + "Enrol the trees for replication and retry, or retry with allowStrandingUnenrolledTrees to drain anyway.";
    }
}
