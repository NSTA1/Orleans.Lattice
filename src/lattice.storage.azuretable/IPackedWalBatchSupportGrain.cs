namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Marks a silo whose Azure Table log provider reads packed batches (epic #7131), whose entries
/// lie in the manifest row itself. v10.6.0 cannot read them, so none is written until every
/// silo of the cluster hosts this interface; see <see cref="PackedWalBatchGate"/>. It lives in
/// this package because a silo can run a newer core beside an older storage package. The grain
/// is never activated.
/// </summary>
[Alias(TypeAliases.IPackedWalBatchSupportGrain)]
internal interface IPackedWalBatchSupportGrain : IGrainWithIntegerKey
{
    /// <summary>Returns <see langword="true"/>; exists so the interface has a method.</summary>
    Task<bool> IsSupportedAsync();
}
