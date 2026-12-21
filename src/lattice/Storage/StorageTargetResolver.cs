using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice;

/// <summary>
/// Resolves the <see cref="StorageTargetKey"/> - the storage account - that a
/// WAL partition or the Lattice grain-state provider reads and writes, so
/// estate load shedding can record pressure and defer work per account (epic
/// #6907, item #6908). One instance per silo; it resolves identity only and
/// records, governs, and consumes nothing.
/// <para>
/// <b>Resolution.</b> A provider that implements
/// <see cref="IStorageAccountIdentity"/> and reports a usable identity resolves
/// to its account (<see cref="StorageTargetKey.TryForAccount"/>), so every
/// partition and every catalog key backed by one account shares one key. Any
/// other provider resolves to a stable per-provider key: its WAL catalog key
/// (<see cref="StorageTargetKey.ForWalProvider"/>) or its grain-storage name
/// (<see cref="StorageTargetKey.ForGrainStorage"/>).
/// </para>
/// <para>
/// <b>Caching.</b> Every lookup is cached so a repeat lookup allocates nothing.
/// A WAL partition's entry is stamped with the placement version and the
/// catalog key it was resolved under, and is re-resolved as soon as the
/// supplied <see cref="WalPlacementPin"/> disagrees with either - a WAL move or
/// a placement spread bumps the version, and a recreated tree whose version
/// restarts cannot reuse an entry whose key no longer matches. Entries are not
/// evicted when a tree is deleted; like the resolver's WAL-partition cache the
/// set is bounded by the trees and partitions this silo has seen. The per-tree
/// legacy <see cref="LatticeOptions.WalStorageProvider"/> delegate is consulted
/// only on a miss, so a runtime change to it is not observed until the
/// partition's placement next changes.
/// </para>
/// <para>
/// Resolution never fails a caller over a key: a partition pinned to a catalog
/// key this silo did not register resolves to that key's fallback rather than
/// throwing <see cref="LatticeWalProviderMissingException"/>.
/// </para>
/// </summary>
internal sealed class StorageTargetResolver
{
    private readonly LatticeOptionsResolver _optionsResolver;
    private readonly IServiceProvider _services;
    private readonly ConcurrentDictionary<(string TreeId, int Partition), WalPartitionTarget> _partitions = new();
    private readonly ConditionalWeakTable<IWalStorageProvider, WalProviderTarget> _providers = new();

    // Written once with the resolved value; StorageTargetKey is a single
    // reference wide, so a racing reader sees either the empty key or the
    // whole resolved one.
    private StorageTargetKey _grainStateTarget;

    /// <summary>
    /// Initialises the resolver.
    /// </summary>
    /// <param name="optionsResolver">Resolves a WAL partition's provider from its placement pin.</param>
    /// <param name="services">The silo's service provider, used to resolve the Lattice grain-state provider.</param>
    public StorageTargetResolver(LatticeOptionsResolver optionsResolver, IServiceProvider services)
    {
        ArgumentNullException.ThrowIfNull(optionsResolver);
        ArgumentNullException.ThrowIfNull(services);
        _optionsResolver = optionsResolver;
        _services = services;
    }

    /// <summary>
    /// The target of the Lattice grain-state provider, the grain storage
    /// registered under <see cref="LatticeOptions.StorageProviderName"/>:
    /// its account when it implements <see cref="IStorageAccountIdentity"/>,
    /// otherwise <c>grain-storage:lattice</c>. Resolved on first read and
    /// cached for the silo's lifetime, since a grain-storage registration does
    /// not change while the silo runs.
    /// </summary>
    public StorageTargetKey GrainStateTarget
    {
        get
        {
            var cached = _grainStateTarget;
            if (!cached.IsEmpty)
            {
                return cached;
            }

            var resolved = IdentifyGrainStorage(WalAppendFenceStorage.Resolve(_services));
            _grainStateTarget = resolved;
            return resolved;
        }
    }

    /// <summary>
    /// The target of a grain-state provider registered under
    /// <see cref="LatticeOptions.StorageProviderName"/>: its account when it
    /// implements <see cref="IStorageAccountIdentity"/> and names a usable one,
    /// otherwise <c>grain-storage:lattice</c>. The rule behind
    /// <see cref="GrainStateTarget"/>, shared with the grain-state timing
    /// decorator so the two never disagree.
    /// </summary>
    /// <param name="storage">The grain storage provider, or <see langword="null"/> when none is registered.</param>
    internal static StorageTargetKey IdentifyGrainStorage(object? storage) =>
        Identify(storage) ?? StorageTargetKey.ForGrainStorage(LatticeOptions.StorageProviderName);

    /// <summary>
    /// Resolves the target backing <paramref name="partition"/> of
    /// <paramref name="treeId"/> under the placement pin this silo most recently
    /// read for the tree (see
    /// <see cref="LatticeOptionsResolver.TryGetObservedWalPlacement"/>), for a
    /// caller that holds no pin of its own - a replaying leaf. No registry read
    /// is made: a leaf resolves its options, and with them the tree's registry
    /// entry and pin, before it replays, so the pin is as fresh as this silo's
    /// latest read. A cached lookup allocates nothing.
    /// </summary>
    /// <param name="treeId">The physical tree whose WAL partition is resolved.</param>
    /// <param name="partition">The WAL partition index.</param>
    /// <param name="target">The partition's target when the method returns <see langword="true"/>.</param>
    /// <returns><see langword="false"/> when this silo has read no pin for the tree yet.</returns>
    public bool TryResolveObservedWalPartition(string treeId, int partition, out StorageTargetKey target)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (!_optionsResolver.TryGetObservedWalPlacement(treeId, out var pin))
        {
            target = default;
            return false;
        }

        target = ResolveWalPartition(treeId, pin, partition);
        return true;
    }

    /// <summary>
    /// Resolves the target backing <paramref name="partition"/> of
    /// <paramref name="treeId"/> under <paramref name="pin"/>. The result is
    /// cached per partition and re-resolved when <paramref name="pin"/>'s
    /// <see cref="WalPlacementPin.Version"/> or the partition's catalog key
    /// differs from the ones it was cached under; a cached lookup allocates
    /// nothing.
    /// </summary>
    /// <param name="treeId">The physical tree whose WAL partition is resolved.</param>
    /// <param name="pin">The tree's current placement pin, as the caller last read it.</param>
    /// <param name="partition">The WAL partition index.</param>
    public StorageTargetKey ResolveWalPartition(string treeId, WalPlacementPin pin, int partition)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(pin);

        var catalogKey = pin.ResolveKey(partition);
        if (_partitions.TryGetValue((treeId, partition), out var cached)
            && cached.PlacementVersion == pin.Version
            && string.Equals(cached.CatalogKey, catalogKey, StringComparison.Ordinal))
        {
            return cached.Target;
        }

        StorageTargetKey target;
        try
        {
            var (provider, resolvedKey) = _optionsResolver.ResolveWalProvider(treeId, pin, partition);
            target = ResolveWalProvider(provider, resolvedKey);
        }
        catch (LatticeWalProviderMissingException)
        {
            // This silo cannot resolve the pinned key, so it cannot ask the
            // provider for its account either; key the partition by its
            // catalog key, which is still a stable name for the target.
            target = StorageTargetKey.ForWalProvider(catalogKey);
        }

        _partitions[(treeId, partition)] = new WalPartitionTarget(pin.Version, catalogKey, target);
        return target;
    }

    /// <summary>
    /// Resolves the target of a WAL provider already in hand - for example the
    /// provider a WAL shard activated against - registered under
    /// <paramref name="providerKey"/>. The result is cached per provider
    /// instance and per key; a cached lookup allocates nothing.
    /// </summary>
    /// <param name="provider">The WAL provider.</param>
    /// <param name="providerKey">The <see cref="IWalStorageProviderCatalog"/> key the provider was resolved under.</param>
    public StorageTargetKey ResolveWalProvider(IWalStorageProvider provider, string providerKey)
    {
        ArgumentNullException.ThrowIfNull(provider);
        ArgumentException.ThrowIfNullOrEmpty(providerKey);

        if (_providers.TryGetValue(provider, out var cached)
            && string.Equals(cached.ProviderKey, providerKey, StringComparison.Ordinal))
        {
            return cached.Target;
        }

        var target = Identify(provider) ?? StorageTargetKey.ForWalProvider(providerKey);
        _providers.AddOrUpdate(provider, new WalProviderTarget(providerKey, target));
        return target;
    }

    private static StorageTargetKey? Identify(object? provider) =>
        provider is IStorageAccountIdentity named
            && StorageTargetKey.TryForAccount(named.StorageAccountIdentity, out var account)
            ? account
            : null;

    private sealed record WalPartitionTarget(long PlacementVersion, string CatalogKey, StorageTargetKey Target);

    private sealed record WalProviderTarget(string ProviderKey, StorageTargetKey Target);
}
