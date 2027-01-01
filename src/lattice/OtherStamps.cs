using Orleans.Lattice.Primitives;

namespace Orleans.Lattice;

/// <summary>
/// The stamps beside its own that few records of the log carry. They share one object, because lists of
/// <see cref="LatticeMutation"/> are copied as a whole wherever the log is read, and there they take no room in the others.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.OtherStamps)]
[Immutable]
internal sealed record OtherStamps
{
    /// <summary>Mirrors <see cref="WalRecord.BuildsOnDelete"/>.</summary>
    [Id(0)] public HybridLogicalClock? BuildsOnDelete { get; init; }

    /// <summary>Mirrors <see cref="WalRecord.ReplacedAt"/>.</summary>
    [Id(1)] public HybridLogicalClock? ReplacedAt { get; init; }

    /// <summary>These stamps, or <see langword="null"/> if there are none, so that equal records stay equal.</summary>
    internal static OtherStamps? Of(HybridLogicalClock? buildsOnDelete, HybridLogicalClock? replacedAt) =>
        buildsOnDelete is null && replacedAt is null ? null : new() { BuildsOnDelete = buildsOnDelete, ReplacedAt = replacedAt };
}
