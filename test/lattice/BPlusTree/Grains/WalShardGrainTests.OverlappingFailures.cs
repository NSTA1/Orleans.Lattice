using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

// Two storage calls of one shard fail, the later one first, and one in between lands (epic #7131).
public partial class WalShardGrainTests
{
    /// <summary>
    /// The later failure is over, and with it the state in which the shard refuses writes, while the earlier one still waits for the call in between. That call must not empty the list of its writers: the
    /// earlier failure has yet to answer them.
    /// </summary>
    [Test]
    public async Task A_flush_between_two_that_fail_still_answers_its_writers()
    {
        var store = new OverlappingFaultsStore();
        var grain = await CreateGrainAsync(store, new LatticeOptions { WalAppendCoalescingInFlightThreshold = 0, WalMaxPendingBatches = 4 });
        var writes = new List<Task>();
        for (var i = 0; i < 3; i++)
        {
            writes.Add(grain.AppendBatchAsync([MakeEntry($"k{i}")], CancellationToken.None));
            await store.Calls[i].Arrived.Task.WaitAsync(OverlapPatience);
        }

        store.TailRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.Calls[2].End.SetException(new InvalidOperationException("the last call fails"));
        await store.TailAsked.Task.WaitAsync(OverlapPatience);

        // An end runs on inside this call, so the first failure's handler waits for the call in between when it returns.
        // Were that ever to change, the test could only pass too easily, never fail.
        store.Calls[0].End.SetException(new InvalidOperationException("so does the first"));
        store.TailRead.SetResult();
        Assert.That(async () => await writes[2].WaitAsync(OverlapPatience), Throws.InstanceOf<InvalidOperationException>());
        store.Calls[1].End.SetResult();

        Assert.That(async () => await writes[1].WaitAsync(OverlapPatience), Throws.InstanceOf<InvalidOperationException>(), "the writer in between is answered");
        Assert.That(async () => await writes[0].WaitAsync(OverlapPatience), Throws.InstanceOf<InvalidOperationException>());
    }

    private static readonly TimeSpan OverlapPatience = TimeSpan.FromSeconds(20);

    private sealed class OverlappingFaultsStore : IWalStorageProvider
    {
        private readonly InMemoryWalStorageProvider _inner = new();
        private int _arrived;

        internal (TaskCompletionSource Arrived, TaskCompletionSource End)[] Calls { get; } =
            [.. Enumerable.Range(0, 3).Select(static _ => (new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), new TaskCompletionSource()))];

        /// <summary>Holds the first read of the tail back, if set.</summary>
        internal TaskCompletionSource? TailRead { get; set; }

        internal TaskCompletionSource TailAsked { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
        {
            var call = Calls[Interlocked.Increment(ref _arrived) - 1];
            call.Arrived.SetResult();
            await call.End.Task;
            await _inner.AppendBatchAsync(treeId, shardIndex, entries, CancellationToken.None);
        }

        public async Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        {
            if (TailRead is { } held && TailAsked.TrySetResult())
                await held.Task;
            return await _inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);
        }

        public IAsyncEnumerable<WalEntry> ReadAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken cancellationToken) =>
            _inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken);

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken) => _inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken) => _inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);
    }
}
