namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Issues the two batch append calls a WAL dispatch makes to its partition
/// (<see cref="IWalShardGrain.AppendBatchAsync"/> and
/// <see cref="IWalShardGrain.AppendBatchStampedAsync"/>) on the dispatch's
/// behalf. <see cref="WalDispatchSeat"/> implements it to carry the call in a
/// merged dispatch; a dispatch with no invoker calls the grain directly.
/// </summary>
internal interface IWalBatchAppendInvoker
{
    /// <summary>Appends <paramref name="entries"/> unstamped, as <see cref="IWalShardGrain.AppendBatchAsync"/> would.</summary>
    /// <param name="grain">The partition's WAL shard.</param>
    /// <param name="entries">The dispatch's records.</param>
    /// <param name="cancellationToken">The dispatch's cancellation, or its deadline.</param>
    /// <returns>The offsets, parallel to <paramref name="entries"/>.</returns>
    Task<IReadOnlyList<long>> AppendBatchAsync(IWalShardGrain grain, IReadOnlyList<WalRecord> entries, CancellationToken cancellationToken);

    /// <summary>Appends <paramref name="entries"/> under <paramref name="stamp"/>, as <see cref="IWalShardGrain.AppendBatchStampedAsync"/> would.</summary>
    /// <param name="grain">The partition's WAL shard.</param>
    /// <param name="entries">The dispatch's records.</param>
    /// <param name="stamp">The dispatch's append-fence stamp.</param>
    /// <param name="cancellationToken">The dispatch's cancellation, or its deadline.</param>
    /// <returns>The stamped result.</returns>
    Task<WalStampedBatchResult> AppendBatchStampedAsync(IWalShardGrain grain, IReadOnlyList<WalRecord> entries, WalAppendStamp stamp, CancellationToken cancellationToken);
}
