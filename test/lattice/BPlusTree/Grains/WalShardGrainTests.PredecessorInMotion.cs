using Orleans.Lattice;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class WalShardGrainTests
{
    // Issue #6342: the post-failure resync waited for the flushes ordered after the
    // failed one but not for those ordered before it. A predecessor whose provider
    // call was still in motion was in neither the tail it read nor the abandoned
    // record, so the allocator was re-seeded beneath it and the next append was
    // issued an offset that batch was still writing.

    [Test]
    public async Task The_resync_after_a_failed_flush_does_not_reissue_a_predecessor_window_still_in_motion()
    {
        var provider = new HeldPredecessorWalStorageProvider(new InMemoryWalStorageProvider(), heldOffset: 0, faultedOffset: 1);
        var grain = await CreateGrainAsync(provider, new LatticeOptions
        {
            WalMaxBatchEntries = 1,
            WalMaxPendingBatches = 8,
        });

        var predecessor = grain.AppendAsync(MakeEntry("k0"), CancellationToken.None);
        await provider.Held.Task.WaitAsync(TimeSpan.FromSeconds(15));

        Assert.That(async () => await grain.AppendAsync(MakeEntry("k1"), CancellationToken.None),
            Throws.TypeOf<IOException>(), "PRECONDITION: the successor's flush fails while the predecessor is in motion");

        var next = grain.AppendAsync(MakeEntry("k2"), CancellationToken.None);
        provider.Release();
        var predecessorOffset = await predecessor;
        var nextOffset = await next;
        await WaitForOwnFlushToSettleAsync(grain, nextOffset);
        var stored = await ReadAllAsync(provider);

        Assert.Multiple(() =>
        {
            Assert.That(predecessorOffset, Is.EqualTo(0L));
            Assert.That(nextOffset, Is.EqualTo(1L),
                "the allocator is re-seeded past the predecessor window, not beneath it");
            Assert.That(provider.OverlappingWrites, Is.Zero, "no offset is written while another batch is writing it");
            Assert.That(stored.Select(e => (e.Offset, e.Mutation.Key)), Is.EqualTo(new[] { (0L, "k0"), (1L, "k2") }));
        });
    }

    /// <summary>
    /// <see cref="IWalStorageProvider"/> decorator that holds the first call for one
    /// offset in motion until released, fails the first call for another at once with
    /// a plain fault, and counts any call that writes an offset a held call is writing.
    /// </summary>
    private sealed class HeldPredecessorWalStorageProvider(IWalStorageProvider inner, long heldOffset, long faultedOffset) : IWalStorageProvider
    {
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _heldOnce;
        private int _faultedOnce;
        private volatile bool _holding;
        private int _overlappingWrites;

        /// <summary>Completes once the held call is in motion.</summary>
        internal TaskCompletionSource Held { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int OverlappingWrites => Volatile.Read(ref _overlappingWrites);

        public void Release() => _release.TrySetResult();

        public async Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
        {
            if (entries.Any(e => e.Offset == heldOffset))
            {
                if (Interlocked.Exchange(ref _heldOnce, 1) == 0)
                {
                    _holding = true;
                    Held.TrySetResult();
                    await _release.Task.WaitAsync(TimeSpan.FromSeconds(15)).ConfigureAwait(false);
                    _holding = false;
                }
                else if (_holding)
                {
                    Interlocked.Increment(ref _overlappingWrites);
                }
            }

            if (entries.Any(e => e.Offset == faultedOffset) && Interlocked.Exchange(ref _faultedOnce, 1) == 0)
            {
                throw new IOException("the successor flush failed while its predecessor was in motion");
            }

            await inner.AppendBatchAsync(treeId, shardIndex, entries, cancellationToken).ConfigureAwait(false);
        }

        public IAsyncEnumerable<WalEntry> ReadAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken cancellationToken)
            => inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken);

        public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
            => inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);
    }
}
