using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// What one leaf itself stores for a key, for tests about which leaf holds a row.
/// <para>
/// A leaf's own reads cannot answer that: since issue #6951 a read for a key the leaf
/// does not hold goes on to the leaf that covers it. The delta since the empty version
/// is every row the leaf stores, tombstones and expired rows included. It is neither
/// forwarded nor cut to the leaf's declared range, so a row the leaf should not hold is
/// still reported.
/// </para>
/// </summary>
internal static class LeafStoredRow
{
    /// <summary>The row <paramref name="leaf"/> stores for <paramref name="key"/>, or <see langword="null"/> if it stores none.</summary>
    public static async Task<LwwValue<byte[]>?> ReadAsync(IBPlusLeafGrain leaf, string key) =>
        (await leaf.GetDeltaSinceAsync(new VersionVector())).Entries.TryGetValue(key, out var row) ? row : null;
}
