using System.Globalization;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree;

namespace VehicleFleetSimulator.AzureThroughput.Engine;

/// <summary>
/// Reports how full a tree's leaves are (#6947), by walking the leaf chain of every shard.
/// It activates every leaf it visits, so run it after the measured window.
/// </summary>
internal static class BenchLeafWalk
{
    /// <summary>Reads the statistics of every leaf of the tree behind <paramref name="lattice"/>.</summary>
    public static async Task<List<LeafStats>> WalkAsync(IGrainFactory grains, ILattice lattice, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(grains);
        ArgumentNullException.ThrowIfNull(lattice);
        var routing = await lattice.GetRoutingAsync(forceRefresh: true, ct).ConfigureAwait(false);
        var perShard = await Task.WhenAll(routing.Map.GetPhysicalShardIndices().Select(WalkShardAsync)).ConfigureAwait(false);
        return perShard.SelectMany(static leaves => leaves).ToList();

        async Task<List<LeafStats>> WalkShardAsync(int shard)
        {
            var leaves = new List<LeafStats>();
            var next = await grains.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{shard}").GetLeftmostLeafIdAsync().ConfigureAwait(false);
            while (next is { } leaf)
            {
                ct.ThrowIfCancellationRequested();
                var page = await grains.GetGrain<IBPlusLeafGrain>(leaf).GetStatsAndNextSiblingAsync().ConfigureAwait(false);
                leaves.Add(page.Stats);
                next = page.Link.NextSibling;
            }

            return leaves;
        }
    }

    /// <summary>The distribution of <paramref name="leaves"/> as one <c>structural-leaves</c> line.</summary>
    public static string Format(IReadOnlyList<LeafStats> leaves)
    {
        ArgumentNullException.ThrowIfNull(leaves);
        var keys = leaves.Select(static l => (long)l.LiveKeys).Order().ToArray();
        var bytes = leaves.Select(static l => l.StateBytes).Order().ToArray();
        return string.Create(CultureInfo.InvariantCulture,
            $"[producer] structural-leaves count={leaves.Count} empty={keys.Count(static k => k == 0)} keysP50={At(keys, 0.5)} keysP90={At(keys, 0.9)} keysMax={At(keys, 1)} bytesP50={At(bytes, 0.5)} bytesP90={At(bytes, 0.9)} bytesMax={At(bytes, 1)} bytesTotal={bytes.Sum()}");
    }

    private static long At(long[] sorted, double quantile) =>
        sorted.Length == 0 ? 0 : sorted[Math.Max(0, (int)Math.Ceiling(quantile * sorted.Length) - 1)];
}
