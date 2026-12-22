using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// Tests for <see cref="StorageTargetResolver"/> (epic #6907, item #6908): WAL
/// partitions and the grain-state provider resolve to their storage account
/// when the provider can name it and to a stable per-provider key when it
/// cannot, and a WAL partition's cached target follows a placement change while
/// a cached lookup allocates nothing.
/// </summary>
[TestFixture]
public sealed class StorageTargetResolverTests
{
    private const string Tree = "tree-a";
    private const string AccountA = "acct-a.table.core.windows.net";
    private const string AccountB = "acct-b.table.core.windows.net";

    [Test]
    public void ResolveWalPartition_maps_partitions_on_one_account_to_one_key()
    {
        var catalog = new CountingCatalog
        {
            ["a1"] = Provider(AccountA),
            ["a2"] = Provider("ACCT-A.table.core.windows.net"),
        };
        var resolver = Build(catalog);
        var pin = WalPlacementPin.Create().WithPartitions([(0, "a1"), (1, "a2")], newVersion: 1);

        var first = resolver.ResolveWalPartition(Tree, pin, 0);
        var second = resolver.ResolveWalPartition(Tree, pin, 1);

        Assert.That(first, Is.EqualTo(second));
        Assert.That(first.IsAccount, Is.True);
        Assert.That(first.Value, Is.EqualTo("account:" + AccountA));
    }

    [Test]
    public void ResolveWalPartition_separates_providers_on_different_accounts()
    {
        var catalog = new CountingCatalog { ["a"] = Provider(AccountA), ["b"] = Provider(AccountB) };
        var resolver = Build(catalog);
        var pin = WalPlacementPin.Create().WithPartitions([(0, "a"), (1, "b")], newVersion: 1);

        Assert.That(resolver.ResolveWalPartition(Tree, pin, 0), Is.Not.EqualTo(resolver.ResolveWalPartition(Tree, pin, 1)));
    }

    [Test]
    public void ResolveWalPartition_keys_a_provider_that_cannot_name_its_account_by_its_catalog_key()
    {
        var catalog = new CountingCatalog
        {
            [IWalStorageProviderCatalog.DefaultProviderKey] = Substitute.For<IWalStorageProvider>(),
            ["plain"] = Substitute.For<IWalStorageProvider>(),
        };
        var pin = WalPlacementPin.Create().WithPartition(1, "plain", newVersion: 1);

        var baseline = Build(catalog).ResolveWalPartition(Tree, pin, 0);
        var plain = Build(catalog).ResolveWalPartition(Tree, pin, 1);

        Assert.That(baseline, Is.EqualTo(StorageTargetKey.ForWalProvider(IWalStorageProviderCatalog.DefaultProviderKey)));
        Assert.That(plain, Is.EqualTo(StorageTargetKey.ForWalProvider("plain")));
        Assert.That(Build(catalog).ResolveWalPartition(Tree, pin, 1), Is.EqualTo(plain), "the fallback is stable across resolvers");
    }

    [Test]
    public void ResolveWalPartition_follows_a_placement_version_change()
    {
        var catalog = new CountingCatalog
        {
            [IWalStorageProviderCatalog.DefaultProviderKey] = Provider(AccountA),
            ["b"] = Provider(AccountB),
        };
        var resolver = Build(catalog);
        var before = WalPlacementPin.Create();
        var moved = before.WithPartition(0, "b", newVersion: 1);

        var original = resolver.ResolveWalPartition(Tree, before, 0);
        Assert.That(resolver.ResolveWalPartition(Tree, before, 0), Is.EqualTo(original));
        Assert.That(catalog.Lookups, Is.EqualTo(1), "a repeat lookup is served from the cache");

        var afterMove = resolver.ResolveWalPartition(Tree, moved, 0);

        Assert.That(original.Value, Is.EqualTo("account:" + AccountA));
        Assert.That(afterMove.Value, Is.EqualTo("account:" + AccountB));
        Assert.That(catalog.Lookups, Is.EqualTo(2));
    }

    [Test]
    public void ResolveWalPartition_re_resolves_when_the_catalog_key_changes_at_the_same_version()
    {
        // A tree deleted and recreated under the same id restarts its placement
        // version, so a stale entry can carry the version a new pin reaches.
        var catalog = new CountingCatalog { ["a"] = Provider(AccountA), ["b"] = Provider(AccountB) };
        var resolver = Build(catalog);

        var old = resolver.ResolveWalPartition(Tree, WalPlacementPin.Create().WithPartition(0, "a", newVersion: 1), 0);
        var recreated = resolver.ResolveWalPartition(Tree, WalPlacementPin.Create().WithPartition(0, "b", newVersion: 1), 0);

        Assert.That(old.Value, Is.EqualTo("account:" + AccountA));
        Assert.That(recreated.Value, Is.EqualTo("account:" + AccountB));
    }

    [Test]
    public void ResolveWalPartition_falls_back_to_the_catalog_key_this_silo_lacks()
    {
        var resolver = Build(new CountingCatalog());
        var pin = WalPlacementPin.Create().WithPartition(0, "unregistered", newVersion: 3);

        Assert.That(resolver.ResolveWalPartition(Tree, pin, 0), Is.EqualTo(StorageTargetKey.ForWalProvider("unregistered")));
    }

    [Test]
    public void ResolveWalPartition_honours_the_legacy_per_tree_provider_for_the_default_key()
    {
        var legacy = Provider(AccountB);
        var catalog = new CountingCatalog { [IWalStorageProviderCatalog.DefaultProviderKey] = Provider(AccountA) };
        var resolver = Build(catalog, new LatticeOptions { WalStorageProvider = _ => legacy });

        var target = resolver.ResolveWalPartition(Tree, WalPlacementPin.Create(), 0);

        Assert.That(target.Value, Is.EqualTo("account:" + AccountB));
        Assert.That(catalog.Lookups, Is.Zero);
    }

    [Test]
    public void ResolveWalProvider_refuses_an_identity_that_carries_a_credential()
    {
        var resolver = Build(new CountingCatalog());
        var leaky = Provider("AccountName=acct;AccountKey=c2VjcmV0");

        var target = resolver.ResolveWalProvider(leaky, "leaky");

        Assert.That(target, Is.EqualTo(StorageTargetKey.ForWalProvider("leaky")));
        Assert.That(target.Value, Does.Not.Contain("c2VjcmV0"));
    }

    [Test]
    public void ResolveWalProvider_rekeys_a_provider_registered_under_another_key()
    {
        var resolver = Build(new CountingCatalog());
        var plain = Substitute.For<IWalStorageProvider>();

        Assert.That(resolver.ResolveWalProvider(plain, "x"), Is.EqualTo(StorageTargetKey.ForWalProvider("x")));
        Assert.That(resolver.ResolveWalProvider(plain, "y"), Is.EqualTo(StorageTargetKey.ForWalProvider("y")));
    }

    [Test]
    public void Cached_lookups_allocate_nothing()
    {
        var catalog = new CountingCatalog
        {
            [IWalStorageProviderCatalog.DefaultProviderKey] = Provider(AccountA),
            ["b"] = Provider(AccountB),
        };
        var resolver = Build(catalog);
        var pin = WalPlacementPin.Create().WithPartition(1, "b", newVersion: 1);
        var provider = catalog["b"];
        _ = resolver.ResolveWalPartition(Tree, pin, 0);
        _ = resolver.ResolveWalPartition(Tree, pin, 1);
        _ = resolver.ResolveWalProvider(provider, "b");
        _ = resolver.GrainStateTarget;

        var growth = AllocationProbe.Growth(
            _ => resolver,
            (probe, iterations) =>
            {
                long hits = 0;
                for (var i = 0; i < iterations; i++)
                {
                    hits += probe.ResolveWalPartition(Tree, pin, i & 1).IsAccount ? 1 : 0;
                    hits += probe.ResolveWalProvider(provider, "b").IsAccount ? 1 : 0;
                    hits += probe.GrainStateTarget.IsEmpty ? 0 : 1;
                }

                AllocationProbe.ScalarSink = hits;
            },
            smallSize: 1_000,
            largeSize: 10_000);

        Assert.That(growth, Is.Zero);
        Assert.That(catalog.Lookups, Is.EqualTo(2), "every measured lookup was a cache hit");
    }

    [Test]
    public void GrainStateTarget_names_the_account_when_the_grain_storage_can()
    {
        var storage = Substitute.For<IGrainStorage, IStorageAccountIdentity>();
        ((IStorageAccountIdentity)storage).StorageAccountIdentity.Returns("127.0.0.1:10002/devstoreaccount1");
        var services = new ServiceCollection()
            .AddKeyedSingleton(LatticeOptions.StorageProviderName, storage)
            .BuildServiceProvider();

        var target = Build(new CountingCatalog(), services: services).GrainStateTarget;

        Assert.That(target.Value, Is.EqualTo("account:127.0.0.1:10002/devstoreaccount1"));
    }

    [Test]
    public void GrainStateTarget_falls_back_to_the_grain_storage_name()
    {
        var plain = new ServiceCollection()
            .AddKeyedSingleton(LatticeOptions.StorageProviderName, Substitute.For<IGrainStorage>())
            .BuildServiceProvider();
        var none = new ServiceCollection().BuildServiceProvider();
        var expected = StorageTargetKey.ForGrainStorage(LatticeOptions.StorageProviderName);

        Assert.That(Build(new CountingCatalog(), services: plain).GrainStateTarget, Is.EqualTo(expected));
        Assert.That(Build(new CountingCatalog(), services: none).GrainStateTarget, Is.EqualTo(expected));
    }

    [Test]
    public void Members_reject_missing_arguments()
    {
        var resolver = Build(new CountingCatalog());
        var options = BuildOptionsResolver(new CountingCatalog(), null);

        Assert.That(() => new StorageTargetResolver(null!, new ServiceCollection().BuildServiceProvider()), Throws.ArgumentNullException);
        Assert.That(() => new StorageTargetResolver(options, null!), Throws.ArgumentNullException);
        Assert.That(() => resolver.ResolveWalPartition(null!, WalPlacementPin.Create(), 0), Throws.ArgumentNullException);
        Assert.That(() => resolver.ResolveWalPartition(Tree, null!, 0), Throws.ArgumentNullException);
        Assert.That(() => resolver.ResolveWalProvider(null!, "k"), Throws.ArgumentNullException);
        Assert.That(() => resolver.ResolveWalProvider(Substitute.For<IWalStorageProvider>(), string.Empty), Throws.ArgumentException);
    }

    [Test]
    public void AddLattice_registers_the_resolver_as_a_singleton()
    {
        var services = new ServiceCollection();
        var builder = Substitute.For<ISiloBuilder>();
        builder.Services.Returns(services);

        builder.AddLattice((_, _) => { });

        var descriptor = services.Single(d => d.ServiceType == typeof(StorageTargetResolver));
        Assert.That(descriptor.Lifetime, Is.EqualTo(ServiceLifetime.Singleton));
    }

    [Test]
    public async Task TryResolveObservedWalPartition_follows_the_pin_this_silo_last_read()
    {
        var catalog = new CountingCatalog { ["a"] = Provider(AccountA), ["b"] = Provider(AccountB) };
        var registry = Substitute.For<ILatticeRegistry>();
        var optionsResolver = BuildOptionsResolver(catalog, null, registry);
        var resolver = new StorageTargetResolver(optionsResolver, new ServiceCollection().BuildServiceProvider());

        Assert.That(resolver.TryResolveObservedWalPartition(Tree, 0, out _), Is.False, "no pin has been read yet");

        registry.GetWalPlacementAsync(Tree).Returns(Task.FromResult(WalPlacementPin.Create().WithPartition(0, "a", newVersion: 1)));
        await optionsResolver.GetWalPlacementSnapshotAsync(Tree);
        Assert.That(resolver.TryResolveObservedWalPartition(Tree, 0, out var before), Is.True);

        registry.GetWalPlacementAsync(Tree).Returns(Task.FromResult(WalPlacementPin.Create().WithPartition(0, "b", newVersion: 2)));
        await optionsResolver.GetWalPlacementSnapshotAsync(Tree);
        Assert.That(resolver.TryResolveObservedWalPartition(Tree, 0, out var after), Is.True);

        Assert.Multiple(() =>
        {
            Assert.That(before.Value, Is.EqualTo("account:" + AccountA));
            Assert.That(after.Value, Is.EqualTo("account:" + AccountB), "a WAL move is followed at the next read");
        });
    }

    [Test]
    public async Task TryResolveObservedWalPartition_reads_the_pin_carried_by_a_registry_entry()
    {
        var catalog = new CountingCatalog
        {
            [IWalStorageProviderCatalog.DefaultProviderKey] = Provider(AccountA),
            ["b"] = Provider(AccountB),
        };
        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetEntryAsync(Tree).Returns(Task.FromResult<TreeRegistryEntry?>(new TreeRegistryEntry
        {
            MaxLeafKeys = LatticeConstants.DefaultMaxLeafKeys,
            MaxInternalChildren = LatticeConstants.DefaultMaxInternalChildren,
            ShardCount = LatticeConstants.DefaultShardCount,
            WalPlacement = WalPlacementPin.Create().WithPartition(1, "b", newVersion: 1),
        }));
        var optionsResolver = BuildOptionsResolver(catalog, null, registry);
        var resolver = new StorageTargetResolver(optionsResolver, new ServiceCollection().BuildServiceProvider());

        await optionsResolver.ResolveAsync(Tree);

        Assert.Multiple(() =>
        {
            Assert.That(resolver.TryResolveObservedWalPartition(Tree, 0, out var zero) ? zero.Value : null, Is.EqualTo("account:" + AccountA));
            Assert.That(resolver.TryResolveObservedWalPartition(Tree, 1, out var one) ? one.Value : null, Is.EqualTo("account:" + AccountB));
            Assert.That(resolver.TryResolveObservedWalPartition(LatticeConstants.SystemTreePrefix + "registry", 0, out var system), Is.True,
                "a system tree resolves its default placement without a registry read");
            Assert.That(system.Value, Is.EqualTo("account:" + AccountA));
            Assert.That(() => resolver.TryResolveObservedWalPartition(null!, 0, out _), Throws.ArgumentNullException);
        });
    }

    [Test]
    public async Task The_recorder_resolves_tallies_through_the_services_a_seam_holds()
    {
        var catalog = new CountingCatalog { ["a"] = Provider(AccountA) };
        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetWalPlacementAsync(Tree).Returns(Task.FromResult(WalPlacementPin.Create().WithPartition(0, "a", newVersion: 1)));
        var optionsResolver = BuildOptionsResolver(catalog, null, registry);
        var services = new ServiceCollection()
            .AddSingleton(sp => new StorageTargetResolver(optionsResolver, sp))
            .BuildServiceProvider();
        var unregistered = new ServiceCollection().BuildServiceProvider();
        var plain = Substitute.For<IWalStorageProvider>();

        var beforeRead = StoragePressureRecorder.ForObservedWalPartition(services, Tree, 0);
        await optionsResolver.GetWalPlacementSnapshotAsync(Tree);

        Assert.Multiple(() =>
        {
            Assert.That(beforeRead, Is.Null, "no pin read yet");
            Assert.That(StoragePressureRecorder.ForObservedWalPartition(services, Tree, 0)?.Target.Value, Is.EqualTo("account:" + AccountA));
            Assert.That(StoragePressureRecorder.ForObservedWalPartition(unregistered, Tree, 0), Is.Null);
            Assert.That(StoragePressureRecorder.ForObservedWalPartition(null, Tree, 0), Is.Null);
            Assert.That(StoragePressureRecorder.ForWalProvider(services, plain, "s1-plain")?.Target, Is.EqualTo(StorageTargetKey.ForWalProvider("s1-plain")));
            Assert.That(StoragePressureRecorder.ForWalProvider(unregistered, plain, "s1-plain"), Is.Null);
            Assert.That(StoragePressureRecorder.ForWalProvider(services, null, "s1-plain"), Is.Null);
            Assert.That(StoragePressureRecorder.ForWalProvider(services, plain, null), Is.Null);
        });
    }

    private static IWalStorageProvider Provider(string identity)
    {
        var provider = Substitute.For<IWalStorageProvider, IStorageAccountIdentity>();
        ((IStorageAccountIdentity)provider).StorageAccountIdentity.Returns(identity);
        return provider;
    }

    private static StorageTargetResolver Build(
        CountingCatalog catalog, LatticeOptions? options = null, IServiceProvider? services = null) =>
        new(BuildOptionsResolver(catalog, options), services ?? new ServiceCollection().BuildServiceProvider());

    private static LatticeOptionsResolver BuildOptionsResolver(
        CountingCatalog catalog, LatticeOptions? options, ILatticeRegistry? registry = null)
    {
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(options ?? new LatticeOptions());
        var factory = Substitute.For<IGrainFactory>();
        if (registry is not null)
        {
            factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        }

        return new LatticeOptionsResolver(factory, monitor, logger: null, walProviderCatalog: catalog);
    }

    /// <summary>A dictionary-backed catalog that counts the lookups the resolver makes.</summary>
    private sealed class CountingCatalog : Dictionary<string, IWalStorageProvider>, IWalStorageProviderCatalog
    {
        public CountingCatalog()
            : base(StringComparer.Ordinal)
        {
        }

        public int Lookups { get; private set; }

        IReadOnlyCollection<string> IWalStorageProviderCatalog.Keys => base.Keys;

        public bool TryGet(string key, out IWalStorageProvider provider)
        {
            Lookups++;
            var found = TryGetValue(key, out var value);
            provider = value!;
            return found;
        }
    }
}
