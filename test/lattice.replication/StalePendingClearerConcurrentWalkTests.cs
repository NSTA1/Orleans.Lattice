using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// The stale-pending clearer walks every physical shard's leaf chain. The
/// chains are disjoint pure reads, so they are walked concurrently (bounded)
/// rather than shard by shard, and the per-shard results are merged in shard
/// order so the settle order is unchanged.
/// </summary>
[TestFixture]
public class StalePendingClearerConcurrentWalkTests
{
    private const string Tree = "stale-pending-concurrent-walk";
    private const string Source = "site-a";
    private const int ShardCount = 4;

    [Test]
    public async Task Capture_walks_every_shard_chain_concurrently()
    {
        var h = new Harness();

        var pending = await StalePendingClearer.CapturePendingAsync(h.Factory, Tree, Source, CancellationToken.None);

        Assert.That(h.PeakInFlight, Is.EqualTo(ShardCount), "every shard's first leaf read must be in flight at once");
        Assert.That(pending, Is.EquivalentTo(h.AllTransactions));
    }

    [Test]
    public async Task Clear_settles_each_saga_on_exactly_the_shards_that_hold_it_in_shard_order()
    {
        var h = new Harness();
        var decided = h.AllTransactions.ToDictionary(t => t, _ => true);

        var cleared = await StalePendingClearer.ClearAsync(
            h.Factory, Tree, Source, new HashSet<Guid>(), decided, CancellationToken.None);

        Assert.That(h.PeakInFlight, Is.EqualTo(ShardCount));
        Assert.That(cleared, Is.EqualTo(h.AllTransactions.Count));
        // The shared saga sits on every shard; it was first seen on shard 0, so it
        // settles first, then each shard's own saga in shard order.
        Assert.That(h.SettledOrder.Select(s => s.TxId).Distinct(), Is.EqualTo(new[] { h.Shared }.Concat(h.PerShard)));
        Assert.That(
            h.SettledOrder.Where(s => s.TxId == h.Shared).Select(s => s.Shard).OrderBy(s => s),
            Is.EqualTo(h.ShardIndices));
        for (var i = 0; i < h.PerShard.Length; i++)
        {
            Assert.That(
                h.SettledOrder.Where(s => s.TxId == h.PerShard[i]).Select(s => s.Shard),
                Is.EqualTo(new[] { h.ShardIndices[i] }));
        }
    }

    private sealed class Harness
    {
        private readonly object _sync = new();
        private readonly TaskCompletionSource _allArrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _inFlight;

        public Harness()
        {
            var map = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, ShardCount);
            ShardIndices = map.GetPhysicalShardIndices().ToArray();
            PerShard = ShardIndices.Select(_ => Guid.NewGuid()).ToArray();
            var registry = Substitute.For<ILatticeRegistry>();
            registry.GetEntryAsync(Tree).Returns(Task.FromResult<TreeRegistryEntry?>(
                new TreeRegistryEntry { PhysicalTreeId = Tree, ShardCount = ShardCount, ShardMap = map }));
            Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);

            for (var i = 0; i < ShardIndices.Length; i++)
            {
                var shardIndex = ShardIndices[i];
                var own = PerShard[i];
                var firstId = GrainId.Create("leaf", $"{shardIndex}-0");
                var secondId = GrainId.Create("leaf", $"{shardIndex}-1");

                var shard = Substitute.For<IShardRootGrain>();
                shard.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(firstId));
                shard.AppendTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<bool>(), Arg.Any<IReadOnlyDictionary<string, byte[]>?>(), Arg.Any<CancellationToken>(), Arg.Any<bool>())
                    .Returns(call =>
                    {
                        lock (_sync)
                        {
                            SettledOrder.Add((call.ArgAt<Guid>(0), shardIndex));
                        }

                        return Task.FromResult<WalRecord?>(null);
                    });
                Factory.GetGrain<IShardRootGrain>($"{Tree}/{shardIndex}").Returns(shard);

                var first = Substitute.For<IBPlusLeafGrain>();
                first.GetPendingMutationsForSlotsAndNextSiblingAsync(Arg.Any<int[]>(), Arg.Any<int>())
                    .Returns(_ => GatedPageAsync(new LeafPendingMutationsPage
                    {
                        Mutations = [Pending(Shared), Pending(own), Pending(Shared)],
                        NextSibling = secondId,
                    }));
                Factory.GetGrain<IBPlusLeafGrain>(firstId).Returns(first);

                var second = Substitute.For<IBPlusLeafGrain>();
                second.GetPendingMutationsForSlotsAndNextSiblingAsync(Arg.Any<int[]>(), Arg.Any<int>())
                    .Returns(Task.FromResult(new LeafPendingMutationsPage
                    {
                        Mutations = [Pending(own), Pending(Guid.NewGuid(), origin: "other-site")],
                        NextSibling = null,
                    }));
                Factory.GetGrain<IBPlusLeafGrain>(secondId).Returns(second);
            }
        }

        public IGrainFactory Factory { get; } = Substitute.For<IGrainFactory>();

        public int[] ShardIndices { get; }

        public Guid Shared { get; } = Guid.NewGuid();

        public Guid[] PerShard { get; }

        public IReadOnlyCollection<Guid> AllTransactions => [Shared, .. PerShard];

        public int PeakInFlight { get; private set; }

        public List<(Guid TxId, int Shard)> SettledOrder { get; } = [];

        private static PendingMutationSnapshot Pending(Guid txid, string origin = Source) =>
            new() { TransactionId = txid, Key = "k", OriginClusterId = origin };

        private async Task<LeafPendingMutationsPage> GatedPageAsync(LeafPendingMutationsPage page)
        {
            lock (_sync)
            {
                _inFlight++;
                PeakInFlight = Math.Max(PeakInFlight, _inFlight);
                if (_inFlight == ShardCount)
                {
                    _allArrived.TrySetResult();
                }
            }

            // A sequential walk never gets a second shard in flight, so the
            // timeout keeps it from hanging and lets the peak assertion fail.
            await Task.WhenAny(_allArrived.Task, Task.Delay(TimeSpan.FromSeconds(5)));
            lock (_sync)
            {
                _inFlight--;
            }

            return page;
        }
    }
}
