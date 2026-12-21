using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.Wal;

/// <summary>
/// Epic #6907, item #6909: a WAL GC pass records its own provider calls - head
/// reads, scan pages and trims - as background calls against the storage
/// target of the partition each one reaches, so a pass over a tree spread
/// across accounts attributes every call to the right one.
/// </summary>
[TestFixture]
public sealed class LatticeWalGcStoragePressureTests
{
    private const string Tree = "gc-storage-pressure-6909";

    private static HybridLogicalClock Hlc(long ticks) => new() { WallClockTicks = ticks };

    private static WalEntry Entry(long offset, HybridLogicalClock ts) => new()
    {
        Offset = offset,
        Mutation = new LatticeMutation
        {
            TreeId = Tree,
            Kind = MutationKind.Set,
            Key = $"k{offset}",
            Value = [1],
            Timestamp = ts,
        },
    };

    [Test]
    public async Task Each_partitions_head_read_scan_and_trim_land_on_its_own_target()
    {
        // Partition 0 on one provider holds two eligible entries; partition 1 on
        // another is empty. The keys are unique, so each target is this test's.
        var keyA = "s1-gc-a-" + Guid.NewGuid().ToString("N");
        var keyB = "s1-gc-b-" + Guid.NewGuid().ToString("N");
        var providerA = new InMemoryWalStorageProvider();
        var providerB = new InMemoryWalStorageProvider();
        await providerA.AppendBatchAsync(Tree, 0, [Entry(0, Hlc(10)), Entry(1, Hlc(20))], CancellationToken.None);

        var options = new LatticeOptions { WalPartitions = 2, WalDurabilityHoldCeilingBytes = 0 };
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.CurrentValue.Returns(options);
        monitor.Get(Arg.Any<string>()).Returns(options);

        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetEntryAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<TreeRegistryEntry?>(new TreeRegistryEntry
        {
            MaxLeafKeys = LatticeConstants.DefaultMaxLeafKeys,
            MaxInternalChildren = LatticeConstants.DefaultMaxInternalChildren,
            ShardCount = LatticeConstants.DefaultShardCount,
            WalPartitions = 2,
        }));
        registry.GetWalPlacementAsync(Arg.Any<string>()).Returns(_ => Task.FromResult(
            WalPlacementPin.Create().WithPartitions([(0, keyA), (1, keyB)], newVersion: 1)));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);

        var catalog = Substitute.For<IWalStorageProviderCatalog>();
        catalog.TryGet(keyA, out Arg.Any<IWalStorageProvider>()).Returns(ci => { ci[1] = providerA; return true; });
        catalog.TryGet(keyB, out Arg.Any<IWalStorageProvider>()).Returns(ci => { ci[1] = providerB; return true; });

        var services = new ServiceCollection();
        services.AddSingleton(new LatticeOptionsResolver(factory, monitor, logger: null, walProviderCatalog: catalog));
        services.AddSingleton(sp => new StorageTargetResolver(sp.GetRequiredService<LatticeOptionsResolver>(), sp));

        var cursors = new InMemoryWalCursorRegistry();
        await cursors.ReportCursorAsync(Tree, "shipper", Hlc(30));
        LatticeOptionsResolver.ResetWarnedLatchedTreesForTests();
        var sut = new LatticeWalGc(services.BuildServiceProvider(), cursors, monitor);

        var report = await sut.RunOnceAsync(Tree);

        var a = StoragePressureRecorder.For(StorageTargetKey.ForWalProvider(keyA))!.Read();
        var b = StoragePressureRecorder.For(StorageTargetKey.ForWalProvider(keyB))!.Read();
        Assert.Multiple(() =>
        {
            Assert.That(report.EntriesTrimmed, Is.EqualTo(2));
            Assert.That(a.Calls(StorageCallKind.Background), Is.EqualTo(3), "a head read, one scan page and the trim");
            Assert.That(b.Calls(StorageCallKind.Background), Is.EqualTo(2), "a head read and one empty scan page; nothing to trim");
            Assert.That(a.Failures(StorageCallKind.Background) + b.Failures(StorageCallKind.Background), Is.Zero);
            Assert.That(a.Calls(StorageCallKind.Foreground) + a.Requests, Is.Zero, "the GC's calls are background calls only");
        });
    }
}
