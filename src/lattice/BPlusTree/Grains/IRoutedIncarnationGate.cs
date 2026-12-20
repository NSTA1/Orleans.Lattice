namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Decides whether a shard root of a tree re-created after a purge may refuse a routed
/// call that carries no incarnation stamp (issue #6903). Open only while every active
/// silo advertises <see cref="IRoutedIncarnationCapable"/>; it is not ratcheted, so it
/// closes again by itself if a silo running an older build joins. A stamp that is
/// present and different is refused whether the gate is open or not, since only a
/// capable router sends one.
/// </summary>
internal interface IRoutedIncarnationGate
{
    /// <summary>
    /// <see langword="true"/> while every active silo in the cluster advertises
    /// <see cref="IRoutedIncarnationCapable"/>.
    /// </summary>
    bool IsOpen { get; }
}
