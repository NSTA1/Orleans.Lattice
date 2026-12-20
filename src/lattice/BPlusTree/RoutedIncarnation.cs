using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The routed incarnation of a tree re-created after a purge (issue #6903), shared by
/// the routing tier, which stamps it, and the shard root, which records it at its seed
/// and checks it on every routed call.
/// </summary>
internal static class RoutedIncarnation
{
    /// <summary>
    /// The incarnation a registry row routes <paramref name="treeId"/>'s own shards
    /// under: the row's <see cref="TreeRegistryEntry.Lineage"/> when it re-created a
    /// purged id (<see cref="TreeRegistryEntry.RecreatedAfterPurge"/>) and routes to
    /// <paramref name="treeId"/>'s own shards rather than through an alias; otherwise
    /// <see langword="null"/>, and nothing is stamped or checked.
    /// </summary>
    internal static Guid? Of(TreeRegistryEntry? entry, string treeId) =>
        entry is { RecreatedAfterPurge: true, Lineage: { } lineage }
        && (entry.PhysicalTreeId is null || string.Equals(entry.PhysicalTreeId, treeId, StringComparison.Ordinal))
            ? lineage
            : null;
}
