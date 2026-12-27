using System.Runtime.CompilerServices;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Wal;

namespace Orleans.Lattice.Backup.Tests;

/// <summary>An increment leaves out the row that a batch's commit has left (issue #7031): the change is in the log already.</summary>
public sealed partial class IncrementalDeltaCollectorTests
{
    [Test]
    public async Task An_increment_leaves_out_the_row_that_a_batchs_commit_has_left()
    {
        var plain = new LatticeMutation
        {
            TreeId = "orders", Kind = MutationKind.Set, Key = "plain", Value = [1], OriginClusterId = "cluster-x",
            Timestamp = new HybridLogicalClock { WallClockTicks = 100 },
        };
        var row = plain with
        {
            Key = "counter", Timestamp = new HybridLogicalClock { WallClockTicks = 102 }, Category = MutationCategory.Maintenance,
            KnowsDeletes = true, BuildsOnDelete = new HybridLogicalClock { WallClockTicks = 101 }, TransactionId = Guid.NewGuid(),
        };
        var collector = MakeCollector(new WalLogSubscriber(new RecordsReader(plain, row), new InMemoryWalCursorRegistry()));

        await foreach (var _ in collector.StreamAsync(CancellationToken.None))
        {
        }

        Assert.That(collector.KeyDescriptors.Select(static descriptor => descriptor.Key), Is.EqualTo(new[] { "plain" }));
    }

    private sealed class RecordsReader(params LatticeMutation[] records) : ICommitLogReader
    {
        public async IAsyncEnumerable<(long Offset, LatticeMutation Mutation)> ReadAsync(
            string treeId, int shardIndex, long fromOffsetExclusive, [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            for (var offset = fromOffsetExclusive + 1; offset < records.Length; offset++)
                yield return (offset, records[offset]);
        }

        public Task<long> GetHeadOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken = default) =>
            Task.FromResult((long)records.Length);

        public ValueTask<long> GetIncarnationAsync(string treeId, int shardIndex, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(0L);

        public Task<long> GetTailOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken = default) =>
            Task.FromResult(0L);
    }
}
