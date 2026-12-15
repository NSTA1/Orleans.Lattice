using System.Runtime.CompilerServices;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The WAL shard's tail read cache: repeated reads of entries this activation just
/// flushed are answered without a provider round-trip, and the pages match what the
/// provider would have returned.
/// </summary>
public partial class WalShardGrainTests
{
    private static async Task<(WalShardGrain Grain, TailReadCacheCountingWalStorageProvider Provider)> CreateGrainWithAppendedTailAsync(int count)
    {
        var provider = new TailReadCacheCountingWalStorageProvider();
        var grain = await CreateGrainAsync(provider);
        for (var i = 0; i < count; i++)
        {
            await grain.AppendAsync(MakeEntry($"m{i}"), CancellationToken.None);
        }

        await ReadUntilAtLeastAsync(grain, 0, count);
        return (grain, provider);
    }

    [Test]
    public async Task Tail_reads_of_just_flushed_entries_do_not_read_the_provider()
    {
        var (grain, provider) = await CreateGrainWithAppendedTailAsync(4);
        provider.ResetCounts();

        for (var i = 0; i < 3; i++)
        {
            var page = await grain.ReadAsync(0, 10, CancellationToken.None);
            var filtered = await grain.ReadFilteredAsync(0, 10, 10, FilteredOwnsM, CancellationToken.None);
            var shipping = await grain.ReadShippingAsync(0, 10, CancellationToken.None);
            Assert.Multiple(() =>
            {
                Assert.That(page.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 0L, 1L, 2L, 3L }));
                Assert.That(filtered.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 0L, 1L, 2L, 3L }));
                Assert.That(shipping.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 0L, 1L, 2L, 3L }));
                Assert.That(shipping.NextSequence, Is.EqualTo(4));
            });
        }

        Assert.That(provider.Reads, Is.Zero, "Tail reads of acknowledged entries are served from the cache.");
    }

    [Test]
    public async Task Cached_pages_match_the_pages_the_provider_returns()
    {
        var (cachedGrain, provider) = await CreateGrainWithAppendedTailAsync(5);
        provider.ResetCounts();
        var cachedPage = await cachedGrain.ReadAsync(1, 3, CancellationToken.None);
        var cachedFiltered = await cachedGrain.ReadFilteredAsync(0, 10, 10, new WalKeyFilter("m1", "m3"), CancellationToken.None);
        var cachedShipping = await cachedGrain.ReadShippingAsync(2, 10, CancellationToken.None);
        Assert.That(provider.Reads, Is.Zero, "The warm activation serves every page from its cache.");

        // A fresh activation over the same log has an empty cache and reads storage.
        var cold = await CreateGrainAsync(provider);
        provider.ResetCounts();
        var coldPage = await cold.ReadAsync(1, 3, CancellationToken.None);
        var coldFiltered = await cold.ReadFilteredAsync(0, 10, 10, new WalKeyFilter("m1", "m3"), CancellationToken.None);
        var coldShipping = await cold.ReadShippingAsync(2, 10, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(provider.Reads, Is.GreaterThanOrEqualTo(3), "A new activation starts with an empty cache.");
            Assert.That(cachedPage.Entries.Select(e => (e.Sequence, e.Entry.Key, e.Entry.Op)),
                Is.EqualTo(coldPage.Entries.Select(e => (e.Sequence, e.Entry.Key, e.Entry.Op))));
            Assert.That(cachedPage.NextSequence, Is.EqualTo(coldPage.NextSequence));
            Assert.That(cachedFiltered.Entries.Select(e => (e.Sequence, e.Entry.Key, e.Entry.Value is null)),
                Is.EqualTo(coldFiltered.Entries.Select(e => (e.Sequence, e.Entry.Key, e.Entry.Value is null))));
            Assert.That(cachedFiltered.NextSequence, Is.EqualTo(coldFiltered.NextSequence));
            Assert.That(cachedShipping.Entries.Select(e => e.Sequence), Is.EqualTo(coldShipping.Entries.Select(e => e.Sequence)));
            Assert.That(cachedShipping.NextSequence, Is.EqualTo(coldShipping.NextSequence));
            for (var i = 0; i < cachedShipping.Entries.Count; i++)
            {
                Assert.That(cachedShipping.Entries[i].EncodedPayload, Is.EqualTo(coldShipping.Entries[i].EncodedPayload));
            }
        });
    }

    [Test]
    public async Task Shipping_reads_from_the_cache_hand_out_independent_payload_copies()
    {
        var (grain, _) = await CreateGrainWithAppendedTailAsync(2);
        var first = await grain.ReadShippingAsync(0, 10, CancellationToken.None);
        var expected = first.Entries[0].EncodedPayload.ToArray();
        first.Entries[0].EncodedPayload[0] ^= 0xFF;

        var second = await grain.ReadShippingAsync(0, 10, CancellationToken.None);

        Assert.That(second.Entries[0].EncodedPayload, Is.EqualTo(expected));
    }

    [Test]
    public async Task A_read_below_the_cached_run_falls_back_to_the_provider()
    {
        var provider = new TailReadCacheCountingWalStorageProvider();
        var grain = await CreateGrainAsync(provider);
        var total = WalShardGrain.ReadCacheMaxEntries + 4;
        for (var i = 0; i < total; i++)
        {
            await grain.AppendAsync(MakeEntry($"k{i}"), CancellationToken.None);
        }

        await ReadUntilAtLeastAsync(grain, total - 1, 1);
        provider.ResetCounts();

        var tail = await grain.ReadAsync(total - 4, 10, CancellationToken.None);
        Assert.That(provider.Reads, Is.Zero, "The tail is still cached.");

        var head = await grain.ReadAsync(0, 2, CancellationToken.None);
        Assert.Multiple(() =>
        {
            Assert.That(provider.Reads, Is.EqualTo(1), "An evicted offset is read from storage.");
            Assert.That(tail.Entries.Select(e => e.Sequence), Is.EqualTo(Enumerable.Range(total - 4, 4).Select(i => (long)i)));
            Assert.That(head.Entries.Select(e => e.Entry.Key), Is.EqualTo(new[] { "k0", "k1" }));
        });
    }

    [Test]
    public async Task Batches_flushed_out_of_order_are_all_served_from_the_cache()
    {
        // Concurrent flushes land in any order (#6777). The cache once admitted a
        // batch only when it extended a contiguous run and dropped the run on any
        // gap, so under concurrent flushes it was nearly always empty.
        var provider = new TailReadCacheCountingWalStorageProvider();
        var grain = await CreateGrainAsync(provider, new LatticeOptions { WalMaxBatchEntries = 1, WalMaxPendingBatches = 4 });
        for (var offset = 0L; offset < 4; offset++)
        {
            provider.Hold(offset);
        }

        var appends = Enumerable.Range(0, 4).Select(i => grain.AppendAsync(MakeEntry($"m{i}"), CancellationToken.None)).ToArray();
        await provider.WaitForHeldAppendsAsync();
        foreach (var offset in new long[] { 1, 3, 2, 0 })
        {
            await provider.ReleaseAsync(offset);
        }

        await Task.WhenAll(appends);
        await ReadUntilAtLeastAsync(grain, 0, 4);
        provider.ResetCounts();

        var page = await grain.ReadAsync(0, 10, CancellationToken.None);
        var shipping = await grain.ReadShippingAsync(0, 10, CancellationToken.None);
        var filtered = await grain.ReadFilteredAsync(0, 10, 10, FilteredOwnsM, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(page.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 0L, 1L, 2L, 3L }));
            Assert.That(shipping.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 0L, 1L, 2L, 3L }));
            Assert.That(filtered.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 0L, 1L, 2L, 3L }));
            Assert.That(provider.Reads, Is.Zero, "Every flushed batch is cached whatever order the flushes completed in.");
        });
    }

    [Test]
    public async Task A_pending_trim_stops_the_cache_serving_the_trimmed_offsets()
    {
        var (grain, provider) = await CreateGrainWithAppendedTailAsync(6);
        Assert.That((await grain.ReadAsync(0, 10, CancellationToken.None)).Entries, Has.Count.EqualTo(6), "Precondition: the tail is cached.");

        // The WAL GC announces the trim before storage drops the prefix (#6777).
        await grain.NoteTrimPendingAsync(2, CancellationToken.None);
        await provider.TrimAsync(TreeId, ShardIndex, 2, CancellationToken.None);

        var page = await grain.ReadAsync(0, 10, CancellationToken.None);
        var filtered = await grain.ReadFilteredAsync(0, 10, 10, FilteredOwnsM, CancellationToken.None);
        var shipping = await grain.ReadShippingAsync(0, 10, CancellationToken.None);
        var tail = await grain.ReadAsync(4, 10, CancellationToken.None);

        Assert.Multiple(() =>
        {
            // Storage reports the trimmed prefix as gone; the cache must not resurrect it.
            Assert.That(page.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 3L, 4L, 5L }));
            Assert.That(filtered.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 3L, 4L, 5L }));
            Assert.That(shipping.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 3L, 4L, 5L }));
            Assert.That(tail.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 4L, 5L }), "The untrimmed tail is still served.");
        });
    }

    /// <summary>Counts the provider's read calls; everything else is forwarded.</summary>
    private sealed class TailReadCacheCountingWalStorageProvider : IWalStorageProvider
    {
        private readonly IWalStorageProvider _inner = new InMemoryWalStorageProvider();
        private readonly System.Collections.Concurrent.ConcurrentDictionary<long, HeldAppend> _holds = new();
        private long _reads;

        public long Reads => Interlocked.Read(ref _reads);

        public void ResetCounts() => Interlocked.Exchange(ref _reads, 0);

        public async IAsyncEnumerable<WalEntry> ReadAsync(
            string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _reads);
            await foreach (var entry in _inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken))
            {
                yield return entry;
            }
        }

        public async IAsyncEnumerable<WalEntry> ReadFilteredAsync(
            string treeId, int shardIndex, long fromOffsetExclusive, long toOffsetInclusive, int maxEntries, WalKeyFilter filter,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _reads);
            await foreach (var entry in _inner.ReadFilteredAsync(treeId, shardIndex, fromOffsetExclusive, toOffsetInclusive, maxEntries, filter, cancellationToken))
            {
                yield return entry;
            }
        }

        public Task<WalShardEncodedPage> ReadEncodedAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, IWalRecordEncoder encoder, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _reads);
            return _inner.ReadEncodedAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, encoder, cancellationToken);
        }

        /// <summary>Holds the append of the batch starting at <paramref name="offset"/> until <see cref="Release"/>.</summary>
        public void Hold(long offset) => _holds[offset] = new HeldAppend();

        /// <summary>Lets the held append of the batch starting at <paramref name="offset"/> land.</summary>
        public Task ReleaseAsync(long offset)
        {
            var held = _holds[offset];
            held.Gate.TrySetResult();
            return held.Landed.Task.WaitAsync(TimeSpan.FromSeconds(15));
        }

        /// <summary>Waits until every held append has reached the provider.</summary>
        public async Task WaitForHeldAppendsAsync()
        {
            foreach (var held in _holds.Values)
            {
                await held.Arrived.Task.WaitAsync(TimeSpan.FromSeconds(15));
            }
        }

        public async Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
        {
            var held = entries.Count > 0 && _holds.TryGetValue(entries[0].Offset, out var h) ? h : null;
            await WaitHeldAsync(held, cancellationToken);
            await _inner.AppendBatchAsync(treeId, shardIndex, entries, cancellationToken);
            held?.Landed.TrySetResult();
        }

        public async Task AppendEncodedBatchAsync(string treeId, int shardIndex, ReadOnlyMemory<ArraySegment<byte>> encodedEntries, ReadOnlyMemory<long> offsets, IWalRecordEncoder encoder, CancellationToken cancellationToken)
        {
            var held = offsets.Length > 0 && _holds.TryGetValue(offsets.Span[0], out var h) ? h : null;
            await WaitHeldAsync(held, cancellationToken);
            await _inner.AppendEncodedBatchAsync(treeId, shardIndex, encodedEntries, offsets, encoder, cancellationToken);
            held?.Landed.TrySetResult();
        }

        private static async Task WaitHeldAsync(HeldAppend? held, CancellationToken cancellationToken)
        {
            if (held is null)
            {
                return;
            }

            held.Arrived.TrySetResult();
            await held.Gate.Task.WaitAsync(cancellationToken);
        }

        private sealed class HeldAppend
        {
            public TaskCompletionSource Arrived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public TaskCompletionSource Gate { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public TaskCompletionSource Landed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
            => _inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);

        public Task ReconcileAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.ReconcileAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetRetainedByteSizeAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetRetainedByteSizeAsync(treeId, shardIndex, cancellationToken);
    }
}
