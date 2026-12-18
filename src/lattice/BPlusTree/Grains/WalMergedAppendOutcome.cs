namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The outcome of one <see cref="WalMergedAppendPart"/> of a merged WAL dispatch:
/// what that part's own <see cref="IWalShardGrain.AppendBatchAsync"/> or
/// <see cref="IWalShardGrain.AppendBatchStampedAsync"/> call would have returned
/// or thrown. Exactly one member is set.
/// </summary>
/// <remarks>
/// A failed part carries its exception rather than failing the merged call,
/// because the other parts may have been allocated and must not be re-sent.
/// <see cref="ImmutableAttribute"/> lets a same-silo call hand the exception
/// back without a deep copy, as a direct call's fault would be.
/// </remarks>
/// <param name="Offsets">An unstamped part's offsets, parallel to its entries.</param>
/// <param name="Stamped">A stamped part's result.</param>
/// <param name="Error">The exception the part's append threw.</param>
[GenerateSerializer]
[Immutable]
[Alias(TypeAliases.WalMergedAppendOutcome)]
internal readonly record struct WalMergedAppendOutcome(
    [property: Id(0)] IReadOnlyList<long>? Offsets,
    [property: Id(1)] WalStampedBatchResult? Stamped,
    [property: Id(2)] Exception? Error);
