namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// One caller's part of a merged WAL dispatch
/// (<see cref="IWalShardGrain.AppendMergedAsync"/>): exactly the arguments that
/// caller would otherwise have sent as its own
/// <see cref="IWalShardGrain.AppendBatchAsync"/> (no <see cref="Stamp"/>) or
/// <see cref="IWalShardGrain.AppendBatchStampedAsync"/> (with one) call.
/// </summary>
/// <param name="Entries">The caller's records, in its order.</param>
/// <param name="Stamp">The caller's append-fence stamp, or <see langword="null"/> for an unstamped append.</param>
[GenerateSerializer]
[Immutable]
[Alias(TypeAliases.WalMergedAppendPart)]
internal readonly record struct WalMergedAppendPart(
    [property: Id(0)] IReadOnlyList<WalRecord> Entries,
    [property: Id(1)] WalAppendStamp? Stamp);
