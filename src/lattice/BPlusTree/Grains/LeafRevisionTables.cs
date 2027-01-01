using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Options;
using Orleans.Configuration;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What the leaves of one cluster publish in this process for the grains beside them: see
/// <see cref="BPlusLeafGrain.TryGetLeafRevision"/>, <see cref="BPlusLeafGrain.TryGetLeafExpiryHorizon"/> and
/// <see cref="BPlusLeafGrain.TryGetLeafTransactionalReadRevision"/>.
/// </summary>
/// <remarks>
/// A process can host silos of two clusters, and a leaf's <see cref="GrainId"/> does not tell them apart: a shard's first
/// leaf has its id from the tree's name and the shard. With one table for the process, the leaf that opened last
/// hid the other cluster's leaf of that id, whose readers then took an old answer for the newest. A grain finds its
/// cluster's tables once and keeps them, so that a read costs no more than with one table.
/// </remarks>
internal sealed class LeafRevisionTables
{
    private static readonly ConcurrentDictionary<(string? ServiceId, string? ClusterId), LeafRevisionTables> ByCluster = new();

    private LeafRevisionTables()
    {
    }

    /// <summary>The revision cookie of each leaf that is open here. Kept by <see cref="BPlusLeafGrain"/>.</summary>
    internal ConcurrentDictionary<GrainId, StrongBox<long>> Revisions { get; } = new();

    /// <summary>The newest cookie of each leaf at which a range read met writes of an undecided batch.</summary>
    internal ConcurrentDictionary<GrainId, StrongBox<long>> TransactionalReads { get; } = new();

    /// <summary>The earliest expiry among the rows that range reads of each leaf have given.</summary>
    internal ConcurrentDictionary<GrainId, StrongBox<long>> ExpiryHorizons { get; } = new();

    /// <summary>The tables of the cluster that <paramref name="context"/>'s silo belongs to.</summary>
    internal static LeafRevisionTables Of(IGrainContext? context) =>
        Of((context?.ActivationServices?.GetService(typeof(IOptions<ClusterOptions>)) as IOptions<ClusterOptions>)?.Value);

    /// <summary>The tables of the cluster that <paramref name="cluster"/> names, or those of a grain that runs in no silo.</summary>
    internal static LeafRevisionTables Of(ClusterOptions? cluster = null)
    {
        cluster ??= new();
        return ByCluster.GetOrAdd((cluster.ServiceId, cluster.ClusterId), static _ => new());
    }
}
