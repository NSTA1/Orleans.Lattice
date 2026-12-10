using System.Runtime.CompilerServices;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public sealed partial class LatticeGrainHistoryWalFallbackTests
{
    // Issue #6623: the fallback read the whole retained partition on every page,
    // so a key sharing its partition with a high-rate writer timed out under load.

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_does_not_read_other_keys_records()
    {
        var (reader, fake) = BusyPartition();
        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.That(page.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 1003, 1006, 1009 }));
        Assert.That(page.Truncated, Is.True);
        Assert.That(page.EarliestAvailable.WallClockTicks, Is.EqualTo(1002));
        Assert.That(reader.UnfilteredEntriesRead, Is.Zero);
        Assert.That(reader.OtherKeyPayloadsDelivered, Is.Zero);
        Assert.That(fake.Reads, Is.Not.Empty);
    }

    [Test]
    public async Task ScanEntryHistoryAsync_reverse_wal_fallback_does_not_read_other_keys_records()
    {
        var (reader, _) = BusyPartition();
        var grain = CreateGrain(ServicesWith(reader));

        var first = await grain.ScanEntryHistoryAsync("k", null, null, 2, null, reverse: true);
        var second = await grain.ScanEntryHistoryAsync("k", null, null, 2, first.Continuation, reverse: true);

        Assert.That(first.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 1009, 1006 }));
        Assert.That(second.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 1003 }));
        Assert.That(second.Continuation, Is.Null);
        Assert.That(second.EarliestAvailable.WallClockTicks, Is.EqualTo(1002));
        Assert.That(reader.UnfilteredEntriesRead, Is.Zero);
        Assert.That(reader.OtherKeyPayloadsDelivered, Is.Zero);
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_still_reports_a_covering_range_delete()
    {
        var fake = new FakeCommitLogReader();
        fake.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        fake.Append(TreeId, 0, Set("other", new byte[] { 2 }, 11));
        fake.Append(TreeId, 0, new LatticeMutation
        {
            Kind = MutationKind.DeleteRange,
            TreeId = TreeId,
            Key = "a",
            EndExclusiveKey = "z",
            Timestamp = new HybridLogicalClock { WallClockTicks = 20 },
        });
        var reader = new KeyFilterCountingReader(fake, "k");
        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.That(page.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 10, 20 }));
        Assert.That(reader.OtherKeyPayloadsDelivered, Is.Zero);
    }

    // Offsets 0-1 trimmed; "k" at 1003, 1006 and 1009 among "other/i" writes,
    // and the partition ends on an excluded record so a routing-only marker trails.
    private static (KeyFilterCountingReader Reader, FakeCommitLogReader Fake) BusyPartition()
    {
        var fake = new FakeCommitLogReader();
        for (var i = 0; i < 11; i++)
        {
            var wall = 1000L + i;
            fake.Append(TreeId, 0, i is 3 or 6 or 9
                ? Set("k", new byte[] { (byte)i }, wall)
                : Set($"other/{i}", new byte[64], wall));
        }

        fake.TrimBefore(TreeId, 0, 2);
        return (new KeyFilterCountingReader(fake, "k"), fake);
    }

    /// <summary>
    /// Wraps the shared fake with a storage-faithful filtered read and counts what
    /// crosses the read seam: entries from the unfiltered read, and full payloads
    /// of any other key from the filtered read.
    /// </summary>
    private sealed class KeyFilterCountingReader(FakeCommitLogReader inner, string key) : ICommitLogReader
    {
        public int UnfilteredEntriesRead { get; private set; }

        public int OtherKeyPayloadsDelivered { get; private set; }

        public async IAsyncEnumerable<(long Offset, LatticeMutation Mutation)> ReadAsync(
            string treeId,
            int shardIndex,
            long fromOffsetExclusive,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await foreach (var entry in inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, cancellationToken))
            {
                UnfilteredEntriesRead++;
                yield return entry;
            }
        }

        public async IAsyncEnumerable<(long Offset, LatticeMutation Mutation)> ReadFilteredAsync(
            string treeId,
            int shardIndex,
            long fromOffsetExclusive,
            long toOffsetInclusive,
            int maxExamined,
            WalKeyFilter filter,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await foreach (var (offset, mutation) in WalFilteredRead.ApplyAsync(
                inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, cancellationToken),
                toOffsetInclusive,
                maxExamined,
                filter,
                cancellationToken))
            {
                if (!filter.IsUnbounded
                    && mutation.Kind == MutationKind.Set
                    && mutation.Key != key
                    && mutation.Value is not null)
                {
                    OtherKeyPayloadsDelivered++;
                }

                yield return (offset, mutation);
            }
        }

        public Task<long> GetHeadOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken = default) =>
            inner.GetHeadOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetTailOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken = default) =>
            inner.GetTailOffsetAsync(treeId, shardIndex, cancellationToken);

        public ValueTask<long> GetIncarnationAsync(string treeId, int shardIndex, CancellationToken cancellationToken = default) =>
            inner.GetIncarnationAsync(treeId, shardIndex, cancellationToken);
    }
}
