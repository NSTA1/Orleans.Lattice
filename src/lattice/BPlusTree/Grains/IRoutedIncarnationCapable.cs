namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Capability marker (issue #6903): a silo whose build advertises this grain interface
/// stamps the routed incarnation
/// (<see cref="LatticeEventConstants.RoutedIncarnationRequestContextKey"/>) on every
/// routed call to a tree re-created after a purge. While every active silo advertises
/// it, a shard root of such a tree refuses a routed call that carries no stamp; until
/// then, and again if a silo without it joins, an unstamped routed call is admitted as
/// before, so a router on an older build is never refused for a stamp it cannot send.
/// Implemented by <see cref="LatticeGrain"/>, the routing tier; it declares no methods.
/// </summary>
[Alias(TypeAliases.IRoutedIncarnationCapable)]
internal interface IRoutedIncarnationCapable : IGrainWithStringKey
{
}
