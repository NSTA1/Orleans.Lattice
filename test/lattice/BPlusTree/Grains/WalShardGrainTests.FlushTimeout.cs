using Orleans.Lattice.BPlusTree;
using Orleans.Lattice;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

// WAL flush-deadline tests. A provider call that hangs indefinitely
// (e.g. against a partition left half-activated by a placement /
// reshard race) would, without a bound, never settle its in-flight
// slot - the slot would never leave the in-flight chain, the chain
// would saturate at WalMaxPendingBatches, and every subsequent append
// would back-pressure behind a flush that can never complete (a
// steady-state stall with no fault and no activation recycle). The
// LatticeOptions.WalFlushTimeout deadline converts that hang into a
// recoverable failure routed through the normal failure handler. The
// abandoned call may still land, so callers receive it as a
// LatticeSaturatedException (WalStorageFault) carrying the deadline's
// TimeoutException (issue #6863). The base fixture lives in
// WalShardGrainTests.cs.
public partial class WalShardGrainTests
{
    /// <summary>
    /// The refusal an append abandoned at the flush deadline surfaces as (issue #6863):
    /// outcome unknown, with the deadline's <see cref="TimeoutException"/> inside.
    /// </summary>
    private static NUnit.Framework.Constraints.IResolveConstraint ThrowsFlushDeadlineRefusal()
        => Throws.TypeOf<LatticeSaturatedException>()
            .With.Property(nameof(LatticeSaturatedException.SaturationSource)).EqualTo(LatticeSaturationSource.WalStorageFault)
            .And.InnerException.TypeOf<TimeoutException>();

    [Test]
    public async Task AppendAsync_hung_provider_flush_faults_with_timeout_when_deadline_elapses()
    {
        // The provider's flush hangs forever. With a short flush
        // deadline the grain must surface a TimeoutException to the
        // append caller rather than parking it indefinitely.
        var hanging = new HangingAppendWalStorageProvider(new InMemoryWalStorageProvider());
        var grain = await CreateGrainAsync(hanging, new LatticeOptions
        {
            WalMaxBatchEntries = 1,
            WalMaxPendingBatches = 1,
            WalFlushTimeout = TimeSpan.FromMilliseconds(100),
        });

        Assert.That(
            async () => await grain.AppendAsync(MakeEntry("a"), CancellationToken.None),
            ThrowsFlushDeadlineRefusal());
    }

    [Test]
    public async Task AppendAsync_hung_flush_does_not_wedge_the_in_flight_chain()
    {
        // The regression this whole fix targets: after a flush hangs
        // and trips the deadline, the in-flight chain must drain so a
        // subsequent append succeeds. Without the bound the first
        // flush's slot would pin the chain at the cap forever and this
        // second append would never complete.
        var inner = new InMemoryWalStorageProvider();
        var hanging = new HangingAppendWalStorageProvider(inner, hangCount: 1);
        var grain = await CreateGrainAsync(hanging, new LatticeOptions
        {
            WalMaxBatchEntries = 1,
            WalMaxPendingBatches = 1,
            WalFlushTimeout = TimeSpan.FromMilliseconds(100),
        });

        // First append hangs in the provider, trips the deadline, and
        // faults - the slot is removed and the tail is resynced.
        Assert.That(
            async () => await grain.AppendAsync(MakeEntry("a"), CancellationToken.None),
            ThrowsFlushDeadlineRefusal());

        // The chain has drained; the next append flows through to the
        // (now un-gated) inner provider. The hung call observes the deadline's
        // cancellation and settles without landing, so its offset is reused (0)
        // when it has finished unwinding before the resync reads the tail, and
        // skipped (1) when it is still unwinding then: the allocator never
        // re-seeds beneath a call still in motion (issue #5799).
        var offset = await grain.AppendAsync(MakeEntry("b"), CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(offset, Is.AnyOf(0L, 1L));
    }

    [Test]
    public async Task AppendAsync_infinite_flush_timeout_preserves_unbounded_await()
    {
        // With the deadline disabled the historical unbounded-await
        // behaviour holds: a gated flush parks the append until the
        // gate opens, with no spurious timeout.
        var gated = new GatedWalStorageProvider(new InMemoryWalStorageProvider());
        var grain = await CreateGrainAsync(gated, new LatticeOptions
        {
            WalMaxBatchEntries = 1,
            WalMaxPendingBatches = 1,
            WalFlushTimeout = Timeout.InfiniteTimeSpan,
        });

        var append = grain.AppendAsync(MakeEntry("a"), CancellationToken.None);

        // Give the flush a window to spuriously time out if the bound
        // were mis-applied; it must still be pending.
        await Task.Delay(150);
        Assert.That(append.IsCompleted, Is.False);

        gated.Open();
        var offset = await append.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(offset, Is.EqualTo(0L));
    }

    /// <summary>
    /// Provider whose first <paramref name="hangCount"/> append calls
    /// block forever (honouring the supplied cancellation token, so the
    /// grain's flush deadline can cancel them); subsequent calls forward
    /// to the inner provider. Models a partition whose provider call
    /// hangs against a half-activated backend.
    /// </summary>
    private sealed class HangingAppendWalStorageProvider(
        IWalStorageProvider inner,
        int hangCount = int.MaxValue) : IWalStorageProvider
    {
        private int _calls;

        public async Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
        {
            var ordinal = Interlocked.Increment(ref _calls);
            if (ordinal <= hangCount)
            {
                // Hang until cancelled by the grain's flush deadline.
                await Task.Delay(Timeout.Infinite, cancellationToken).ConfigureAwait(false);
                return;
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

    [Test]
    public async Task AppendAsync_uncancellable_hung_provider_flush_faults_with_timeout()
    {
        // The wedge this targets: a provider whose hang does NOT observe
        // the flush deadline's cancellation token (a non-cancellable SDK
        // wait, an internal retry loop that swallows cancellation, or a
        // genuinely wedged half-activated partition). The token-only bound
        // could not break such a hang - the CTS would fire but the grain's
        // own await would never return, so the slot would never leave the
        // in-flight chain. The grain must bound its OWN await so recovery
        // still fires.
        var hanging = new UncancellableHangingWalStorageProvider(new InMemoryWalStorageProvider());
        var grain = await CreateGrainAsync(hanging, new LatticeOptions
        {
            WalMaxBatchEntries = 1,
            WalMaxPendingBatches = 1,
            WalFlushTimeout = TimeSpan.FromMilliseconds(100),
        });

        Assert.That(
            async () => await grain.AppendAsync(MakeEntry("a"), CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(5)),
            ThrowsFlushDeadlineRefusal());
    }

    [Test]
    public async Task AppendAsync_uncancellable_hung_flush_does_not_wedge_the_in_flight_chain()
    {
        // After a flush hangs in a token-ignoring provider call and the
        // grain's own deadline trips, the in-flight chain must still drain
        // so a subsequent append succeeds. Without the grain bounding its
        // own await, the abandoned provider task would pin the slot at the
        // cap forever and this second append would never complete - the
        // exact 'inFlight pinned at WalMaxPendingBatches, no recovery'
        // wedge observed on the real-Azure saturation rung.
        var inner = new InMemoryWalStorageProvider();
        var hanging = new UncancellableHangingWalStorageProvider(inner, hangCount: 1);
        var grain = await CreateGrainAsync(hanging, new LatticeOptions
        {
            WalMaxBatchEntries = 1,
            WalMaxPendingBatches = 1,
            WalFlushTimeout = TimeSpan.FromMilliseconds(100),
        });

        Assert.That(
            async () => await grain.AppendAsync(MakeEntry("a"), CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(5)),
            ThrowsFlushDeadlineRefusal());

        // The chain has drained even though the first provider call is
        // still hung; the next append flows through to the inner provider.
        // It is allocated past the hung window, never offset 0 again: the hung
        // call may still land there, and a reissued offset would collide with
        // that landing (issue #5799).
        var offset = await grain.AppendAsync(MakeEntry("b"), CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(offset, Is.EqualTo(1L));
    }

    /// <summary>
    /// Provider whose first <paramref name="hangCount"/> append calls
    /// block forever and deliberately <b>ignore</b> the supplied
    /// cancellation token; subsequent calls forward to the inner
    /// provider. Models a wedged half-activated partition whose hang the
    /// flush deadline's token cannot break, so only the grain bounding its
    /// own await can recover. The parked task is intentionally never
    /// released; the grain abandons it on the deadline exactly as the
    /// production path does, and it is harmlessly collected at process
    /// exit.
    /// </summary>
    private sealed class UncancellableHangingWalStorageProvider(
        IWalStorageProvider inner,
        int hangCount = int.MaxValue) : IWalStorageProvider
    {
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _calls;

        public async Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
        {
            var ordinal = Interlocked.Increment(ref _calls);
            if (ordinal <= hangCount)
            {
                // Hang on a TCS that the flush deadline's token cannot
                // cancel - the wait observes no token at all.
                await _release.Task.ConfigureAwait(false);
                return;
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
