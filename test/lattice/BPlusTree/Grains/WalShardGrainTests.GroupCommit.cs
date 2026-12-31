using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

// Epic #7131: which arrivals behind a flush open a flush of their own, and which gather.
// Time is virtual and every storage call is held until the test ends it, so what a test
// sees does not depend on the speed of the machine. The base fixture is in
// WalShardGrainTests.cs.
public partial class WalShardGrainTests
{
    private static readonly TimeSpan StorageCall = TimeSpan.FromMilliseconds(16);

    /// <summary>The distance the grain keeps between two flush starts once it knows <see cref="StorageCall"/>.</summary>
    private static readonly TimeSpan GatherTime = StorageCall / WalShardGrain.GatherDivisor;

    [Test]
    public async Task A_write_behind_a_flush_that_started_a_while_ago_does_not_wait_for_it()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions());

        var first = Append(grain, "a");
        await store.ReachedAsync(1);
        clock.Advance(GatherTime);
        var second = Append(grain, "b");
        await store.ReachedAsync(2);

        Assert.That(first.IsCompleted, Is.False, "the second write's storage call started while the first one's was running");
        store.End(1);
        Assert.That(await second.WaitAsync(Patience), Is.EqualTo(new[] { 2L }), "and it is confirmed without the first");
        Assert.That(first.IsCompleted, Is.False);
        store.End(0);
        Assert.That(await first.WaitAsync(Patience), Is.EqualTo(new[] { 1L }));
    }

    [Test]
    public async Task Writes_that_arrive_together_behind_a_flush_share_the_next_one_without_waiting_for_it()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions());

        var first = Append(grain, "a");
        await store.ReachedAsync(1);
        var slices = Enumerable.Range(0, 6).Select(i => Append(grain, $"b{i}")).ToArray();
        Assert.That(clock.Delays, Is.EqualTo(new[] { GatherTime }), "one timer serves all that gather");
        clock.Advance(GatherTime);
        await store.ReachedAsync(2);

        Assert.That(first.IsCompleted, Is.False);
        Assert.That(store.Sizes, Is.EqualTo(new[] { 1, 6 }));
        store.EndAll();
        var offsets = await Task.WhenAll(slices.Prepend(first)).WaitAsync(Patience);
        Assert.That(offsets.SelectMany(o => o), Is.EqualTo(Enumerable.Range(1, 7).Select(i => (long)i)), "offsets follow the order of arrival");
    }

    [Test]
    public async Task What_gathers_leaves_with_the_flush_that_settles_and_its_timer_then_does_nothing()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions());

        var first = Append(grain, "a");
        await store.ReachedAsync(1);
        var second = Append(grain, "b");
        store.End(0);
        await first.WaitAsync(Patience);
        await store.ReachedAsync(2);
        clock.Advance(GatherTime / 2);
        var third = Append(grain, "c");
        clock.Advance(GatherTime / 2);
        var fourth = Append(grain, "d");
        clock.Advance(GatherTime);
        await store.ReachedAsync(3);
        store.EndAll();
        await Task.WhenAll(second, third, fourth).WaitAsync(Patience);

        Assert.That(store.Sizes.Sum(), Is.EqualTo(4), "nothing is stored twice");
        Assert.That(store.Offsets, Is.Unique);
    }

    [Test]
    public async Task Only_as_many_partial_flushes_run_at_once_as_the_threshold_allows([Values(2, 4)] int threshold)
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions { WalAppendCoalescingInFlightThreshold = threshold });

        var writes = new List<Task<IReadOnlyList<long>>>();
        for (var i = 0; i < threshold; i++)
        {
            writes.Add(Append(grain, $"k{i}"));
            await store.ReachedAsync(i + 1);
            clock.Advance(GatherTime);
        }

        for (var i = 0; i < 3; i++)
        {
            writes.Add(Append(grain, $"late{i}"));
            clock.Advance(StorageCall);
        }

        store.End(0);
        await store.ReachedAsync(threshold + 1);
        store.EndAll();
        await Task.WhenAll(writes).WaitAsync(Patience);
        Assert.That(store.Sizes, Is.EqualTo(Enumerable.Repeat(1, threshold).Append(3)));
    }

    [Test]
    public async Task A_threshold_of_one_that_a_user_has_set_keeps_one_partial_flush_at_a_time()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions { WalAppendCoalescingInFlightThreshold = 1 });

        var first = Append(grain, "a");
        await store.ReachedAsync(1);
        clock.Advance(StorageCall);
        var second = Append(grain, "b");
        clock.Advance(StorageCall);
        var third = Append(grain, "c");
        store.End(0);
        await store.ReachedAsync(2);
        store.EndAll();
        await Task.WhenAll(first, second, third).WaitAsync(Patience);

        Assert.That(store.Sizes, Is.EqualTo(new[] { 1, 2 }));
        Assert.That(clock.Delays, Is.Empty);
    }

    [Test]
    public async Task A_threshold_of_zero_gathers_nothing()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions { WalAppendCoalescingInFlightThreshold = 0 });

        var writes = Enumerable.Range(0, 6).Select(i => Append(grain, $"k{i}")).ToArray();
        await store.ReachedAsync(6);
        store.EndAll();
        await Task.WhenAll(writes).WaitAsync(Patience);

        Assert.That(clock.Delays, Is.Empty);
    }

    [TestCase(80, 10)]
    [TestCase(10_000, 25)]
    public async Task Slower_storage_lets_more_gather_up_to_a_bound(int callMs, int gatherMs)
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions(), TimeSpan.FromMilliseconds(callMs));

        var first = Append(grain, "a");
        await store.ReachedAsync(1);
        var second = Append(grain, "b");

        Assert.That(clock.Delays, Is.EqualTo(new[] { TimeSpan.FromMilliseconds(gatherMs) }));
        store.End(0);
        await store.ReachedAsync(2);
        store.EndAll();
        await Task.WhenAll(first, second).WaitAsync(Patience);
    }

    [Test]
    public async Task A_wait_the_clock_cannot_keep_is_not_begun()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions());
        grain.ShortestGatherWait = GatherTime + TimeSpan.FromMilliseconds(1);

        var writes = new[] { Append(grain, "a"), Append(grain, "b") };
        await store.ReachedAsync(2);
        store.EndAll();
        await Task.WhenAll(writes).WaitAsync(Patience);

        Assert.That(clock.Delays, Is.Empty);
        Assert.That(store.Sizes, Is.EqualTo(new[] { 1, 1 }));
    }

    [Test]
    public async Task One_very_slow_storage_call_hardly_lengthens_the_wait()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions());

        var slow = Append(grain, "slow");
        await store.ReachedAsync(1);
        clock.Advance(TimeSpan.FromSeconds(12));
        store.End(0);
        await slow.WaitAsync(Patience);
        var first = Append(grain, "a");
        await store.ReachedAsync(2);
        var second = Append(grain, "b");

        // 16 ms rises by a fifth to 19.2 ms, an eighth of which is 2.4 ms, and timers count whole milliseconds.
        Assert.That(clock.Delays, Is.EqualTo(new[] { TimeSpan.FromMilliseconds(3) }));
        store.EndAll();
        await Task.WhenAll(first, second).WaitAsync(Patience);
    }

    [Test]
    public async Task Storage_that_stays_slow_is_followed()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions());

        for (var i = 0; i < 20; i++)
        {
            var write = Append(grain, $"slow{i}");
            await store.ReachedAsync(i + 1);
            clock.Advance(TimeSpan.FromMilliseconds(80));
            store.End(i);
            await write.WaitAsync(Patience);
        }

        var first = Append(grain, "a");
        await store.ReachedAsync(21);
        var second = Append(grain, "b");
        Assert.That(clock.Delays.Single(), Is.InRange(TimeSpan.FromMilliseconds(9), TimeSpan.FromMilliseconds(10)));
        store.EndAll();
        await Task.WhenAll(first, second).WaitAsync(Patience);
    }

    [Test]
    public async Task Nothing_gathers_in_a_new_activation_until_its_first_flush_has_landed()
    {
        var store = new HeldWalStorageProvider();
        var clock = new GatherTestClock();
        var grain = await CreateGrainAsync(store, new LatticeOptions());
        grain.GatherClock = clock;
        grain.ShortestGatherWait = TimeSpan.Zero;

        var writes = new[] { Append(grain, "a"), Append(grain, "b") };
        await store.ReachedAsync(2);
        store.EndAll();
        await Task.WhenAll(writes).WaitAsync(Patience);

        Assert.That(clock.Delays, Is.Empty);
    }

    [Test]
    public async Task What_gathers_behind_a_flush_that_is_given_up_is_answered_and_later_writes_are_stored()
    {
        var options = new LatticeOptions { WalFlushTimeout = TimeSpan.FromSeconds(2) };
        var (grain, store, clock) = await CreateGatheringGrainAsync(options);

        var first = Append(grain, "a");
        await store.ReachedAsync(1);
        var second = Append(grain, "b");
        Assert.That(async () => await first.WaitAsync(Patience), Throws.InstanceOf<LatticeSaturatedException>());
        Assert.That(async () => await second.WaitAsync(Patience), Throws.InstanceOf<LatticeSaturatedException>());
        clock.Advance(GatherTime);
        options.WalFlushTimeout = Timeout.InfiniteTimeSpan;
        var again = Append(grain, "c");
        await store.ReachedAsync(2);
        store.End(1);

        await again.WaitAsync(Patience);
        Assert.That(store.Sizes, Is.EqualTo(new[] { 1, 1 }), "the timer of the batch that was refused stored nothing");
        store.EndAll();
    }

    [Test]
    public async Task What_gathers_behind_a_flush_that_fails_fails_with_it_and_its_timer_stores_nothing()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions());

        var first = Append(grain, "a");
        await store.ReachedAsync(1);
        var second = Append(grain, "b");
        store.Fail(0, new InvalidOperationException("storage is broken"));
        Assert.That(async () => await first.WaitAsync(Patience), Throws.InstanceOf<InvalidOperationException>());
        Assert.That(async () => await second.WaitAsync(Patience), Throws.InstanceOf<InvalidOperationException>());
        clock.Advance(GatherTime);
        var again = Append(grain, "c");
        await store.ReachedAsync(2);
        store.EndAll();

        Assert.That(await again.WaitAsync(Patience), Is.EqualTo(new[] { 1L }), "the offsets of what failed are free again");
        Assert.That(store.Sizes, Is.EqualTo(new[] { 1, 1 }));
    }

    [Test]
    public async Task A_shard_that_closes_answers_what_was_still_gathering_and_its_timer_stores_nothing()
    {
        var (grain, store, clock) = await CreateGatheringGrainAsync(new LatticeOptions());

        var first = Append(grain, "a");
        await store.ReachedAsync(1);
        var second = Append(grain, "b");
        Assert.That(clock.Delays, Has.Count.EqualTo(1));
        await grain.OnDeactivateAsync(new DeactivationReason(DeactivationReasonCode.ActivationIdle, "test"), CancellationToken.None).WaitAsync(Patience);

        // The close cancels the storage call, whose outcome is then unknown, and refuses what waits behind it.
        Assert.That(async () => await first.WaitAsync(Patience), Throws.InstanceOf<LatticeSaturatedException>());
        Assert.That(async () => await second.WaitAsync(Patience), Throws.InstanceOf<LatticeSaturatedException>());
        clock.Advance(GatherTime);
        Assert.That(store.Sizes, Is.EqualTo(new[] { 1 }));
        store.EndAll();
    }

    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    private static Task<IReadOnlyList<long>> Append(WalShardGrain grain, string key) =>
        grain.AppendBatchAsync([MakeEntry(key)], CancellationToken.None);

    /// <summary>A grain whose one earlier write took the store <paramref name="call"/>, at offset 0.</summary>
    private static async Task<(WalShardGrain Grain, HeldWalStorageProvider Store, GatherTestClock Clock)> CreateGatheringGrainAsync(
        LatticeOptions options, TimeSpan? call = null)
    {
        var store = new HeldWalStorageProvider();
        var clock = new GatherTestClock();
        var grain = await CreateGrainAsync(store, options);
        grain.GatherClock = clock;
        grain.ShortestGatherWait = TimeSpan.Zero;
        var warmUp = Append(grain, "warm-up");
        await store.ReachedAsync(1);
        clock.Advance(call ?? StorageCall);
        store.End(0);
        await warmUp.WaitAsync(Patience);
        store.Forget();
        return (grain, store, clock);
    }

    /// <summary>Virtual time that also moves the timestamps, which <see cref="VirtualTimeProvider"/> leaves to the machine.</summary>
    private sealed class GatherTestClock : TimeProvider
    {
        private readonly VirtualTimeProvider _time = new();

        public IReadOnlyList<TimeSpan> Delays => _time.ScheduledDelays;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public void Advance(TimeSpan by) => _time.Advance(by);

        public override long GetTimestamp() => _time.GetUtcNow().Ticks;

        public override DateTimeOffset GetUtcNow() => _time.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            _time.CreateTimer(callback, state, dueTime, period);
    }

    /// <summary>A log that holds each append until the test ends it, and stores it then.</summary>
    private sealed class HeldWalStorageProvider : IWalStorageProvider
    {
        private readonly InMemoryWalStorageProvider _inner = new();
        private readonly Lock _gate = new();
        private readonly List<(IReadOnlyList<WalEntry> Entries, TaskCompletionSource End)> _calls = [];
        private TaskCompletionSource _arrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private bool _open;

        public int[] Sizes
        {
            get { lock (_gate) { return [.. _calls.Select(c => c.Entries.Count)]; } }
        }

        public long[] Offsets
        {
            get { lock (_gate) { return [.. _calls.SelectMany(c => c.Entries).Select(e => e.Offset)]; } }
        }

        public async Task ReachedAsync(int calls)
        {
            while (true)
            {
                Task arrived;
                lock (_gate)
                {
                    if (_calls.Count >= calls)
                    {
                        return;
                    }

                    arrived = _arrived.Task;
                }

                await arrived.WaitAsync(Patience);
            }
        }

        public void End(int call)
        {
            lock (_gate) { _calls[call].End.TrySetResult(); }
        }

        public void Fail(int call, Exception fault)
        {
            lock (_gate) { _calls[call].End.TrySetException(fault); }
        }

        /// <summary>Ends every call, those still to come too.</summary>
        public void EndAll()
        {
            lock (_gate)
            {
                _open = true;
                foreach (var (_, end) in _calls)
                {
                    end.TrySetResult();
                }
            }
        }

        public void Forget()
        {
            lock (_gate) { _calls.Clear(); }
        }

        public async Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
        {
            var end = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            lock (_gate)
            {
                _calls.Add((entries, end));
                if (_open)
                {
                    end.TrySetResult();
                }

                _arrived.TrySetResult();
                _arrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            await end.Task.ConfigureAwait(false);
            await _inner.AppendBatchAsync(treeId, shardIndex, entries, CancellationToken.None).ConfigureAwait(false);
        }

        public IAsyncEnumerable<WalEntry> ReadAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken cancellationToken)
            => _inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken);

        public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
            => _inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);
    }
}