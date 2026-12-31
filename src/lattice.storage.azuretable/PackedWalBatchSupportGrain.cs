namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>Implementation of <see cref="IPackedWalBatchSupportGrain"/>. It holds no state and is never activated.</summary>
internal sealed class PackedWalBatchSupportGrain : Grain, IPackedWalBatchSupportGrain
{
    /// <inheritdoc />
    public Task<bool> IsSupportedAsync() => Task.FromResult(true);
}
