using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.Wal;

/// <summary>
/// Epic #6907, item #6912: a scheduled WAL GC pass skips the partitions of a
/// storage target that is shedding estate load - no head read, no scan, no trim
/// - and holds their trim floor exactly as a failed head read does, while an
/// explicit <see cref="ILatticeWalGc.RunOnceAsync"/> caller is never shed.
/// </summary>
[TestFixture]
public sealed class LatticeWalGcPartitionSheddingTests
{
    private const string Tree = "gc-partition-shedding-6912";
    private const string NeverWrittenLeafConsumer = "_lattice_materialiser_gc-partition-shedding-6912_leaf-never-written";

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

    /// <summary>Refuses every target in <see cref="Shedding"/> and records each question.</summary>
    private sealed class Admission : IWalGcPartitionAdmission
    {
        public HashSet<StorageTargetKey> Shedding { get; } = [];

        public List<StorageTargetKey> Asked { get; } = [];

        public bool MayCollect(StorageTargetKey target)
        {
            Asked.Add(target);
            return !Shedding.Contains(target);
        }
    }

    /// <summary>
    /// A GC over one provider per partition, each pinned to its own catalog key
    /// so each is its own storage target. With <paramref name="pinGrain"/> the
    /// durable pin census is read from it; without one the census is absent.
    /// </summary>
    private static LatticeWalGc Gc(
        IReadOnlyList<(string Key, IWalStorageProvider Provider)> partitions,
        IWalCursorRegistry cursors,
        IWalMaterialiserPinGrain? pinGrain = null)
    {
        var options = new LatticeOptions { WalPartitions = partitions.Count, WalDurabilityHoldCeilingBytes = 0 };
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.CurrentValue.Returns(options);
        monitor.Get(Arg.Any<string>()).Returns(options);

        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetEntryAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<TreeRegistryEntry?>(new TreeRegistryEntry
        {
            MaxLeafKeys = LatticeConstants.DefaultMaxLeafKeys,
            MaxInternalChildren = LatticeConstants.DefaultMaxInternalChildren,
            ShardCount = LatticeConstants.DefaultShardCount,
            WalPartitions = partitions.Count,
        }));
        var placement = partitions.Select((p, i) => (i, p.Key)).ToArray();
        registry.GetWalPlacementAsync(Arg.Any<string>()).Returns(_ => Task.FromResult(
            WalPlacementPin.Create().WithPartitions(placement, newVersion: 1)));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);

        var catalog = Substitute.For<IWalStorageProviderCatalog>();
        foreach (var (key, provider) in partitions)
        {
            catalog.TryGet(key, out Arg.Any<IWalStorageProvider>()).Returns(ci => { ci[1] = provider; return true; });
        }

        var services = new ServiceCollection();
        services.AddSingleton(new LatticeOptionsResolver(factory, monitor, logger: null, walProviderCatalog: catalog));
        services.AddSingleton(sp => new StorageTargetResolver(sp.GetRequiredService<LatticeOptionsResolver>(), sp));
        if (pinGrain is not null)
        {
            factory.GetGrain<IWalMaterialiserPinGrain>(Arg.Any<string>()).Returns(pinGrain);
            services.AddSingleton(factory);
        }

        LatticeOptionsResolver.ResetWarnedLatchedTreesForTests();
        return new LatticeWalGc(services.BuildServiceProvider(), cursors, monitor);
    }

    private static string UniqueKey(string label) => $"c1-{label}-" + Guid.NewGuid().ToString("N");

    private static long BackgroundCalls(string key) =>
        StoragePressureRecorder.For(StorageTargetKey.ForWalProvider(key))!.Read().Calls(StorageCallKind.Background);

    [Test]
    public async Task A_shedding_wal_target_skips_only_its_partitions_and_an_explicit_pass_still_trims_them()
    {
        var keyA = UniqueKey("a");
        var keyB = UniqueKey("b");
        var providerA = new InMemoryWalStorageProvider();
        var providerB = new InMemoryWalStorageProvider();
        await providerA.AppendBatchAsync(Tree, 0, [Entry(0, Hlc(10)), Entry(1, Hlc(20))], CancellationToken.None);
        await providerB.AppendBatchAsync(Tree, 1, [Entry(0, Hlc(10)), Entry(1, Hlc(20))], CancellationToken.None);

        var cursors = new InMemoryWalCursorRegistry();
        await cursors.ReportCursorAsync(Tree, "shipper", Hlc(30));
        var sut = Gc([(keyA, providerA), (keyB, providerB)], cursors);
        var admission = new Admission();
        admission.Shedding.Add(StorageTargetKey.ForWalProvider(keyA));

        var shed = await ((IWalGcPartitionShedding)sut).RunOnceAsync(Tree, admission, CancellationToken.None);

        var callsOnA = BackgroundCalls(keyA);
        Assert.Multiple(() =>
        {
            Assert.That(admission.Asked, Is.EquivalentTo(new[] { StorageTargetKey.ForWalProvider(keyA), StorageTargetKey.ForWalProvider(keyB) }),
                "every partition's target is asked about once, before the pass reads anything.");
            Assert.That(callsOnA, Is.Zero, "the shedding account sees no head read, scan page or trim.");
            Assert.That(BackgroundCalls(keyB), Is.GreaterThan(0));
            Assert.That(shed.EntriesTrimmed, Is.EqualTo(2), "only the other account's partition is trimmed.");
            Assert.That(shed.ShardsScanned, Is.EqualTo(1));
        });
        Assert.That(await providerA.GetLowestOffsetAsync(Tree, 0, CancellationToken.None), Is.EqualTo(0),
            "the skipped partition retains everything, as a partition whose head read failed does.");

        // An explicit caller is never shed, whatever the scheduler's admission says.
        var explicitPass = await sut.RunOnceAsync(Tree);

        Assert.Multiple(() =>
        {
            Assert.That(explicitPass.EntriesTrimmed, Is.EqualTo(2), "an explicit RunOnceAsync trims the shedding account's partition.");
            Assert.That(BackgroundCalls(keyA), Is.GreaterThan(callsOnA));
        });
    }

    [Test]
    public async Task A_skipped_partition_is_never_proven_empty_so_its_zero_pin_keeps_blocking()
    {
        // The empty-WAL rule (#3453) exempts an abstained (Zero, -1) pin on a
        // partition its head read proves empty. A shed partition's head is not
        // read, and a skipped read must never count as an empty partition: the
        // pin stays blocking and named, exactly as when the head read fails.
        var key = UniqueKey("empty");
        var provider = new InMemoryWalStorageProvider();
        var cursors = new InMemoryWalCursorRegistry();
        await cursors.ReportCursorAsync(Tree, "shipper", Hlc(1_000));

        var pinGrain = Substitute.For<IWalMaterialiserPinGrain>();
        pinGrain.GetPinsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, HybridLogicalClock>>(
            new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal) { [NeverWrittenLeafConsumer] = HybridLogicalClock.Zero }));
        pinGrain.GetPinOffsetsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, long>>(
            new Dictionary<string, long>(StringComparer.Ordinal) { [NeverWrittenLeafConsumer] = -1 }));
        var sut = Gc([(key, provider)], cursors, pinGrain);

        // Control: admitted, the head read proves the partition empty and the
        // pin is exempt.
        var admitted = await ((IWalGcPartitionShedding)sut).RunOnceAsync(Tree, new Admission(), CancellationToken.None);
        Assert.That(admitted.BlockingConsumerId, Is.Null, "Precondition: the admitted pass proves the partition empty.");

        var admission = new Admission();
        admission.Shedding.Add(StorageTargetKey.ForWalProvider(key));
        var before = BackgroundCalls(key);

        var shed = await ((IWalGcPartitionShedding)sut).RunOnceAsync(Tree, admission, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(BackgroundCalls(key), Is.EqualTo(before), "the shedding account's head is not read, by the pass or by the empty-WAL rule.");
            Assert.That(shed.CursorFloorState, Is.EqualTo(WalGcCursorFloorState.BlockedByUnusablePin),
                "a skipped head read must never be read as an empty partition.");
            Assert.That(shed.BlockingConsumerId, Is.EqualTo(NeverWrittenLeafConsumer));
            Assert.That(shed.EntriesTrimmed, Is.Zero);
        });
    }
}
