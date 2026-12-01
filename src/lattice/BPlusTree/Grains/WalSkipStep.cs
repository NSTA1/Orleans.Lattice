namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// One step of a WAL partition's skip plan for a filtered reader (issue #6166,
/// <see cref="IWalShardGrain.SkipUnownedAsync"/>): offsets <see cref="First"/> through
/// <see cref="Last"/> either hold no record the reader keeps - passed unread, ended by
/// <see cref="Marker"/>, the record at <see cref="Last"/> routing-only - or may hold one,
/// and are read.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.WalSkipStep)]
[Immutable]
internal readonly record struct WalSkipStep
{
    /// <summary>The step's first offset.</summary>
    [Id(0)] public long First { get; init; }

    /// <summary>The step's last offset.</summary>
    [Id(1)] public long Last { get; init; }

    /// <summary>
    /// The routing-only record at <see cref="Last"/> when the step is passed unread;
    /// <see langword="null"/> when the step must be read.
    /// </summary>
    [Id(2)] public WalRecord? Marker { get; init; }
}