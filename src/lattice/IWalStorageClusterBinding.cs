namespace Orleans.Lattice;

/// <summary>
/// A log storage provider that has to know which builds the cluster's silos run before it may
/// write a form that older ones cannot read (epic #7131). A log shard hands its services over
/// each time it opens, so a provider the host built itself is told too.
/// </summary>
internal interface IWalStorageClusterBinding
{
    /// <summary>Tells the provider about the cluster its silo is in. May be called any number of times.</summary>
    /// <param name="services">Services of the running silo. They may be scoped, so they must not be kept.</param>
    void BindCluster(IServiceProvider services);
}
