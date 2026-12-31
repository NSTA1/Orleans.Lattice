namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Stable Orleans aliases of this package. They are part of the wire format: never rename or
/// remove one. The table is the package's own because the core table's gate allows only
/// constants that a core type uses.
/// </summary>
internal static class TypeAliases
{
    /// <summary>Alias of the marker interface of a silo that reads packed log batches.</summary>
    internal const string IPackedWalBatchSupportGrain = "ol.wpk";
}
