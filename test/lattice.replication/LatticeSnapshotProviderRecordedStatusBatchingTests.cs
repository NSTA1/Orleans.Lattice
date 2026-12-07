using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// The prepared pass of a snapshot export resolves the recorded verdict of every
/// <see cref="TxStatus.Indeterminate"/> saga on a leaf page (#4481) in one
/// batched <see cref="ITxRegistryGrain.GetRecordedStatusManyAsync"/> read, not
/// one <see cref="ITxRegistryGrain.GetRecordedStatusAsync"/> per saga.
/// </summary>
[TestFixture]
public class LatticeSnapshotProviderRecordedStatusBatchingTests
{
    private const string Tree = "snap-recorded-batching";
    private const string Physical = Tree + "-copy";

    [Test]
    public async Task Prepared_pass_resolves_a_page_of_indeterminate_sagas_in_one_registry_read()
    {
        var committed = Guid.NewGuid();
        var unresolved = Guid.NewGuid();
        var inFlight = Guid.NewGuid();

        var factory = Substitute.For<IGrainFactory>();
        var cursors = Substitute.For<IWalCursorRegistry>();
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(new VersionVector()));

        var lattice = Substitute.For<ILattice>();
        lattice.EntriesAsync(
            Arg.Any<string?>(),
            Arg.Any<string?>(),
            Arg.Any<bool>(),
            Arg.Any<bool?>(),
            Arg.Any<CancellationToken>()).Returns(_ => Empty());
        factory.GetGrain<ILattice>(Arg.Any<string>()).Returns(lattice);

        var map = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, 1);
        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetEntryAsync(Tree).Returns(Task.FromResult<TreeRegistryEntry?>(
            new TreeRegistryEntry { PhysicalTreeId = Physical, ShardCount = 1, ShardMap = map }));
        registry.ResolveAsync(Tree).Returns(Task.FromResult(Physical));
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);

        // The export's cross-tree naming groups registries by grain id, so the
        // substitute must be addressable.
        var txRegistry = Substitute.For<ITxRegistryGrain, IGrainBase>();
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("txreg", Physical));
        ((IGrainBase)txRegistry).GrainContext.Returns(context);
        txRegistry.GetCrossTreeMembershipsAsync(Arg.Any<IReadOnlyList<Guid>>())
            .Returns(Task.FromResult(new Dictionary<Guid, CrossTreeMembership>()));
        txRegistry.SnapshotAsync().Returns(Task.FromResult(new Dictionary<Guid, TxStatus>
        {
            [committed] = TxStatus.Indeterminate,
            [unresolved] = TxStatus.Indeterminate,
            [inFlight] = TxStatus.InFlight,
        }));
        txRegistry.GetRecordedStatusManyAsync(Arg.Any<IReadOnlyList<Guid>>())
            .Returns(Task.FromResult(new Dictionary<Guid, TxStatus>
            {
                [committed] = TxStatus.Committed,
                [unresolved] = TxStatus.Indeterminate,
            }));
        factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(txRegistry);

        var leafId = GrainId.Create("leaf", "recorded-batching");
        var shard = Substitute.For<IShardRootGrain>();
        shard.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(leafId));
        factory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(shard);

        var stamp = new HybridLogicalClock { WallClockTicks = 1 };
        var leaf = Substitute.For<IBPlusLeafGrain>();
        leaf.GetPendingMutationsForSlotsAndNextSiblingAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(Task.FromResult(new LeafPendingMutationsPage
            {
                Mutations =
                [
                    Pending(committed, "a", stamp),
                    Pending(committed, "b", stamp),
                    Pending(unresolved, "c", stamp),
                    Pending(inFlight, "d", stamp),
                ],
                NextSibling = null,
            }));
        leaf.GetDeltaSinceAndNextSiblingAsync(Arg.Any<VersionVector>())
            .Returns(Task.FromResult(new LeafDeltaPage
            {
                Delta = new StateDelta { Entries = [], Version = new VersionVector() },
                NextSibling = null,
            }));
        factory.GetGrain<IBPlusLeafGrain>(leafId).Returns(leaf);

        var provider = new LatticeSnapshotProvider(factory, cursors, LatticeSnapshotProviderUnitTests.TestOptions());
        // Later passes (late-decision and close-snapshot rows) issue their own
        // snapshot-wide batched reads; only the prepared pass's are asserted.
        List<IReadOnlyList<Guid>>? preparedPassReads = null;
        provider.AfterPreparedPassForTesting = () =>
        {
            preparedPassReads = txRegistry.ReceivedCalls()
                .Where(c => c.GetMethodInfo().Name == nameof(ITxRegistryGrain.GetRecordedStatusManyAsync))
                .Select(c => (IReadOnlyList<Guid>)c.GetArguments()[0]!)
                .ToList();
            return Task.CompletedTask;
        };
        var stream = await provider.ExportAsync(Tree, HybridLogicalClock.Zero);
        var entries = new List<SnapshotEntry>();
        await foreach (var entry in stream.Entries)
        {
            entries.Add(entry);
        }

        Assert.That(preparedPassReads, Is.Not.Null, "the prepared pass completed");
        Assert.That(preparedPassReads!, Has.Count.EqualTo(1), "one batched read for the whole page");
        Assert.That(preparedPassReads![0], Is.EquivalentTo(new[] { committed, unresolved }));
        await txRegistry.DidNotReceive().GetRecordedStatusAsync(Arg.Any<Guid>());

        var byKey = entries.Where(e => !string.IsNullOrEmpty(e.Key)).ToDictionary(e => e.Key);
        Assert.Multiple(() =>
        {
            Assert.That(byKey["a"].IsPrepared, Is.False, "a recorded commit ships as a committed row");
            Assert.That(byKey["b"].IsPrepared, Is.False, "a recorded commit ships as a committed row");
            Assert.That(byKey["c"].IsPrepared, Is.True, "no stored verdict still ships as prepared");
            Assert.That(byKey["d"].IsPrepared, Is.True, "an in-flight saga ships as prepared");
        });
    }

    private static PendingMutationSnapshot Pending(Guid txid, string key, HybridLogicalClock stamp) => new()
    {
        TransactionId = txid,
        Key = key,
        Value = [1],
        Timestamp = stamp,
    };

    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> Empty()
    {
        await Task.CompletedTask;
        yield break;
    }
}
