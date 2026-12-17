using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.Fakes;

/// <summary>
/// Reads one half of a real leaf's <see cref="IBPlusLeafGrain.GetCacheRefreshAsync"/>,
/// the grain call that carries a leaf's pending-key set and its cursor-addressed
/// delta, for fixtures that assert on only one of them.
/// </summary>
internal static class LeafCacheRefreshReads
{
    /// <summary>The keys the leaf currently holds a pending-tx mutation for.</summary>
    public static async Task<List<string>> GetPendingKeysViaCacheRefreshAsync(this IBPlusLeafGrain leaf) =>
        (await leaf.GetCacheRefreshAsync(LeafDeliveryCursor.Empty)).PendingKeys;

    /// <summary>The entries the leaf has delivered since <paramref name="sinceCursor"/>.</summary>
    public static async Task<StateDelta> GetDeltaViaCacheRefreshAsync(this IBPlusLeafGrain leaf, LeafDeliveryCursor sinceCursor) =>
        (await leaf.GetCacheRefreshAsync(sinceCursor)).Delta;
}
