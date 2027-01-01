using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// <see cref="LatticeOptions.WalMergeConcurrentDispatches"/>: a silo's batch
/// dispatches to one WAL partition that find every admission slot in use share the
/// next slot and leave in one <see cref="IWalShardGrain.AppendMergedAsync"/> call,
/// each with its own result, failure, stamp and admission deadline. Without this,
/// every per-leaf slice holds a slot of its own for a whole grain round trip, which
/// is what kept <c>SetManyAsync</c> from scaling with the silo count.
/// </summary>
[TestFixture]
public class WalCommitLogWriterMergedDispatchTests
{
    private static readonly Guid MergeLeaf = new("6e6e6e6e-0000-0000-0000-000000000001");

    private static string NewTree() => $"merge-{Guid.NewGuid():N}";

    private static WalRecord Record(string treeId, string key) => new()
    {
        TreeId = treeId,
        Op = MutationKind.Set,
        Key = key,
        Value = [1],
        Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
    };

    private static WalCommitLogWriter CreateWriter(IWalShardGrain shard, LatticeOptions options)
    {
        var grainFactory = Substitute.For<IGrainFactory>();
        grainFactory.GetGrain<IWalShardGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(shard);
        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        optionsMonitor.Get(Arg.Any<string>()).Returns(options);
        var modeResolver = Substitute.For<ILatticeMergeModeResolver>();
        modeResolver.Resolve(Arg.Any<string>()).Returns(LatticeMergeMode.LwwRegister);
        var clusterIdResolver = Substitute.For<ILatticeOriginClusterIdResolver>();
        clusterIdResolver.Resolve(Arg.Any<string>()).Returns("site-test");
        return new WalCommitLogWriter(
            grainFactory,
            optionsMonitor,
            TestOptionsResolver.Create(baseOptions: options, factory: grainFactory),
            modeResolver,
            clusterIdResolver);
    }

    private static LatticeOptions Options(int maxPending, bool merge = true, TimeSpan? dispatchTimeout = null) => new()
    {
        WalPartitions = 1,
        WalMaxPendingBatches = maxPending,
        WalMergeConcurrentDispatches = merge,
        WalAppendDispatchTimeout = dispatchTimeout ?? TimeSpan.FromSeconds(30),
    };

    private static async Task WaitAboardAsync(string treeId, int expected)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (true)
        {
            var aboard = WalCommitLogWriter._trackers.TryGetValue((treeId, 0), out var tracker) ? tracker.WaitingAboard : 0;
            if (aboard == expected)
            {
                return;
            }

            if (DateTime.UtcNow > deadline)
            {
                Assert.Fail($"expected {expected} dispatches aboard the waiting carrier, saw {aboard}");
            }

            await Task.Delay(5);
        }
    }

    /// <summary>
    /// A shard whose first unstamped batch call holds its slot until <c>Release</c>, and
    /// which records every merged call. Offsets are allocated densely across calls.
    /// </summary>
    private sealed class GatedShard
    {
        private readonly TaskCompletionSource _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private long _next;
        private int _batchCalls;
        private int _stampedCalls;

        public GatedShard(Func<WalMergedAppendPart[], WalMergedAppendOutcome[]>? merged = null)
        {
            Grain = Substitute.For<IWalShardGrain>();
            Grain.AppendBatchAsync(Arg.Any<IReadOnlyList<WalRecord>>(), Arg.Any<CancellationToken>())
                .Returns(call => BatchAsync((IReadOnlyList<WalRecord>)call[0]));
            Grain.AppendBatchStampedAsync(Arg.Any<IReadOnlyList<WalRecord>>(), Arg.Any<WalAppendStamp>(), Arg.Any<CancellationToken>())
                .Returns(call =>
                {
                    Interlocked.Increment(ref _stampedCalls);
                    return Task.FromResult(Admit(((IReadOnlyList<WalRecord>)call[0]).Count));
                });
            Grain.AppendMergedAsync(Arg.Any<WalMergedAppendPart[]>(), Arg.Any<CancellationToken>())
                .Returns(call =>
                {
                    var parts = (WalMergedAppendPart[])call[0];
                    MergedCalls.Add(parts);
                    foreach (var record in parts.SelectMany(static part => part.Entries))
                        Keys.Add(record.Key);
                    return Task.FromResult(merged?.Invoke(parts) ?? parts.Select(Append).ToArray());
                });
        }

        public IWalShardGrain Grain { get; }

        public List<WalMergedAppendPart[]> MergedCalls { get; } = [];

        /// <summary>The key of each record that reached this shard, except by a stamped call.</summary>
        public System.Collections.Concurrent.ConcurrentBag<string> Keys { get; } = [];

        public int BatchCalls => Volatile.Read(ref _batchCalls);

        public int StampedCalls => Volatile.Read(ref _stampedCalls);

        public void Release() => _gate.TrySetResult();

        public WalMergedAppendOutcome Append(WalMergedAppendPart part) =>
            part.Stamp is null
                ? new WalMergedAppendOutcome(Allocate(part.Entries.Count), null, null)
                : new WalMergedAppendOutcome(null, Admit(part.Entries.Count), null);

        private async Task<IReadOnlyList<long>> BatchAsync(IReadOnlyList<WalRecord> entries)
        {
            foreach (var record in entries)
                Keys.Add(record.Key);
            if (Interlocked.Increment(ref _batchCalls) == 1)
            {
                await _gate.Task;
            }

            return Allocate(entries.Count);
        }

        private long[] Allocate(int count)
        {
            var first = Interlocked.Add(ref _next, count) - count;
            return Enumerable.Range(0, count).Select(i => first + i).ToArray();
        }

        private WalStampedBatchResult Admit(int count)
        {
            var offsets = Allocate(count);
            return new WalStampedBatchResult(offsets, count, -1, WalAppendFenceOutcome.Admitted);
        }
    }

    /// <summary>A fence that stamps every append for one leaf, after <c>gate</c> completes when one is given.</summary>
    private sealed class StampingFence(Task? gate = null) : ILeafAppendFence
    {
        public ValueTask<WalAppendStamp?> StampForAsync(IWalShardGrain shard, int partition, CancellationToken cancellationToken) =>
            gate is null
                ? ValueTask.FromResult<WalAppendStamp?>(WalAppendStamp.ForLeaf(MergeLeaf, 1))
                : new ValueTask<WalAppendStamp?>(StampAfterGateAsync(gate));

        private static async Task<WalAppendStamp?> StampAfterGateAsync(Task gate)
        {
            await gate;
            return WalAppendStamp.ForLeaf(MergeLeaf, 1);
        }

        public void OnStampedAppended(int partition, long unstampedWatermark)
        {
        }

        public void OnUnstampedAppended(int partition, long highestOffset)
        {
        }

        public void OnUnloaded(int partition, WalAppendStamp stamp)
        {
        }

        public LeafRetiredException OnStale(WalAppendStamp stamp) => LeafRetiredException.ForSupersededActivation(MergeLeaf, 1);

        public LeafRetiredException? OnAdmitted(long admissionMark) => null;

        public void OnStampedMethodUnknown()
        {
        }

        public void OnClaimsExhausted()
        {
        }

        public void OnRefusedUnallocated()
        {
        }
    }

    /// <summary>Starts one dispatch that takes the only slot and holds it, then <paramref name="followers"/> that board.</summary>
    private static async Task<(Task<IReadOnlyList<long>> Holder, Task<IReadOnlyList<long>>[] Followers)> HoldAndBoardAsync(
        WalCommitLogWriter writer, string treeId, string[] followers, ILeafAppendFence? fence = null)
    {
        var holder = writer.AppendManyAsync([Record(treeId, "holder")]);
        await WaitHeldAsync(treeId);
        var boarded = followers
            .Select(key => fence is null
                ? writer.AppendManyAsync([Record(treeId, key)])
                : writer.AppendManyAsync([Record(treeId, key)], fence, WalRoutingStamp.None, CancellationToken.None))
            .ToArray();
        await WaitAboardAsync(treeId, followers.Length);
        return (holder, boarded);
    }

    private static async Task WaitHeldAsync(string treeId)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (!(WalCommitLogWriter._trackers.TryGetValue((treeId, 0), out var tracker) && tracker.SnapshotDepth().InFlightDepth == 1))
        {
            if (DateTime.UtcNow > deadline)
            {
                Assert.Fail("the holder never took the partition's slot");
            }

            await Task.Delay(5);
        }
    }

    [Test]
    public async Task Dispatches_that_find_every_slot_in_use_leave_in_one_merged_call()
    {
        var treeId = NewTree();
        var shard = new GatedShard();
        var writer = CreateWriter(shard.Grain, Options(maxPending: 1));

        var (holder, followers) = await HoldAndBoardAsync(writer, treeId, ["b", "c", "d"]);
        shard.Release();
        await holder;
        var results = await Task.WhenAll(followers);

        Assert.Multiple(() =>
        {
            Assert.That(shard.MergedCalls, Has.Count.EqualTo(1), "the three boarders share one grain call");
            Assert.That(shard.MergedCalls[0], Has.Length.EqualTo(3));
            Assert.That(shard.MergedCalls[0].Select(p => p.Entries.Single().Key), Is.EquivalentTo(new[] { "b", "c", "d" }));
            Assert.That(shard.MergedCalls[0].Select(p => p.Stamp), Is.All.Null, "an unfenced dispatch sends an unstamped part");
            Assert.That(shard.BatchCalls, Is.EqualTo(1), "only the holder called the grain itself");
            Assert.That(results.Select(r => r.Single()), Is.Unique, "each boarder receives its own part's offset");
        });
    }

    /// <summary>
    /// Silos of two clusters in one process have one tracker for a tree of the same name. A merged call goes to one
    /// log, so a dispatch must never leave with those of the other cluster's writer.
    /// </summary>
    [Test]
    public async Task Dispatches_of_two_clusters_in_one_process_each_reach_their_own_log()
    {
        var treeId = NewTree();
        var (here, there) = (new GatedShard(), new GatedShard());
        var writer = CreateWriter(here.Grain, Options(maxPending: 1));
        var other = CreateWriter(there.Grain, Options(maxPending: 1));
        var (holder, followers) = await HoldAndBoardAsync(writer, treeId, ["b", "c"]);
        var others = new[] { "x", "y" }.Select(key => other.AppendManyAsync([Record(treeId, key)])).ToArray();
        there.Release();
        here.Release();

        await holder.WaitAsync(TimeSpan.FromSeconds(20));
        await Task.WhenAll([.. followers, .. others]).WaitAsync(TimeSpan.FromSeconds(20));

        Assert.That(here.Keys.Order(), Is.EqualTo(new[] { "b", "c", "holder" }));
        Assert.That(there.Keys.Order(), Is.EqualTo(new[] { "x", "y" }));
    }

    [Test]
    public async Task A_failed_part_fails_only_the_dispatch_it_belongs_to()
    {
        var treeId = NewTree();
        GatedShard? shard = null;
        shard = new GatedShard(parts => parts
            .Select(p => p.Entries.Single().Key == "c"
                ? new WalMergedAppendOutcome(null, null, new InvalidOperationException("part c refused"))
                : shard!.Append(p))
            .ToArray());
        var writer = CreateWriter(shard.Grain, Options(maxPending: 1));

        var (holder, followers) = await HoldAndBoardAsync(writer, treeId, ["b", "c", "d"]);
        shard.Release();
        await holder;

        Assert.Multiple(() =>
        {
            Assert.That(async () => await followers[0], Throws.Nothing);
            Assert.That(async () => await followers[1], Throws.InvalidOperationException.With.Message.EqualTo("part c refused"));
            Assert.That(async () => await followers[2], Throws.Nothing);
        });
    }

    [Test]
    public async Task Fenced_dispatches_merge_with_their_own_stamps()
    {
        var treeId = NewTree();
        var shard = new GatedShard();
        var writer = CreateWriter(shard.Grain, Options(maxPending: 1));
        var fence = new StampingFence();

        var (holder, followers) = await HoldAndBoardAsync(writer, treeId, ["b", "c"], fence);
        shard.Release();
        await holder;
        var results = await Task.WhenAll(followers);

        Assert.Multiple(() =>
        {
            Assert.That(shard.MergedCalls, Has.Count.EqualTo(1));
            Assert.That(shard.MergedCalls[0].Select(p => p.Stamp), Is.All.EqualTo(WalAppendStamp.ForLeaf(MergeLeaf, 1)));
            Assert.That(shard.StampedCalls, Is.Zero, "no boarder called the stamped method itself");
            Assert.That(results.Select(r => r.Single()), Is.Unique);
        });
    }

    [Test]
    public async Task A_partition_on_an_earlier_build_receives_the_parts_as_separate_calls()
    {
        var treeId = NewTree();
        var shard = new GatedShard(_ => throw new TypeLoadException($"{WalAppendFenceMethodProbe.UnresolvedAliasPrefix} 'ol.wdp'"));
        var writer = CreateWriter(shard.Grain, Options(maxPending: 1));

        var (holder, followers) = await HoldAndBoardAsync(writer, treeId, ["b", "c", "d"]);
        shard.Release();
        await holder;
        var results = await Task.WhenAll(followers);

        Assert.Multiple(() =>
        {
            Assert.That(shard.MergedCalls, Has.Count.EqualTo(1), "the merged call was tried once");
            Assert.That(shard.BatchCalls, Is.EqualTo(4), "then each part went alone, after the holder's call");
            Assert.That(results.Select(r => r.Single()), Is.Unique);
            Assert.That(WalCommitLogWriter._trackers[(treeId, 0)].IsMergeSuspended, Is.True, "merging stops while the earlier build may host the partition");
        });
    }

    [Test]
    public async Task With_merging_off_every_dispatch_takes_its_own_slot_and_call()
    {
        var treeId = NewTree();
        var shard = new GatedShard();
        var writer = CreateWriter(shard.Grain, Options(maxPending: 1, merge: false));

        var holder = writer.AppendManyAsync([Record(treeId, "holder")]);
        await WaitHeldAsync(treeId);
        var followers = new[] { "b", "c", "d" }.Select(k => writer.AppendManyAsync([Record(treeId, k)])).ToArray();
        await Task.Delay(50);
        Assert.That(WalCommitLogWriter._trackers[(treeId, 0)].WaitingAboard, Is.Zero, "nothing boards with merging off");
        shard.Release();
        await holder;
        await Task.WhenAll(followers);

        Assert.Multiple(() =>
        {
            Assert.That(shard.MergedCalls, Is.Empty);
            Assert.That(shard.BatchCalls, Is.EqualTo(4));
        });
    }

    [Test]
    public async Task An_uncontended_dispatch_goes_alone()
    {
        var treeId = NewTree();
        var shard = new GatedShard();
        shard.Release();
        var writer = CreateWriter(shard.Grain, Options(maxPending: 4));

        await writer.AppendManyAsync([Record(treeId, "a")]);

        Assert.Multiple(() =>
        {
            Assert.That(shard.MergedCalls, Is.Empty);
            Assert.That(shard.BatchCalls, Is.EqualTo(1));
        });
    }

    [Test]
    public async Task A_boarder_whose_admission_deadline_passes_is_refused_as_a_lone_waiter_would_be()
    {
        var treeId = NewTree();
        var shard = new GatedShard();
        shard.Release();
        var writer = CreateWriter(shard.Grain, Options(maxPending: 1, dispatchTimeout: TimeSpan.FromMilliseconds(200)));

        // Hold the partition's only slot directly, so nothing but the boarder's own
        // admission deadline can end its wait.
        var tracker = WalCommitLogWriter._trackers.GetOrAdd((treeId, 0), key => new WalCommitLogWriter.PartitionTracker(key.TreeId, key.Partition));
        await tracker.AcquireAsync(1, Timeout.InfiniteTimeSpan, CancellationToken.None, CancellationToken.None);
        var late = writer.AppendManyAsync([Record(treeId, "late")]);
        await WaitAboardAsync(treeId, 1);
        var refusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await late);

        Assert.Multiple(() =>
        {
            Assert.That(refusal!.SaturationSource, Is.EqualTo(LatticeSaturationSource.WalAdmission));
            Assert.That(refusal.InnerException, Is.TypeOf<TimeoutException>());
            Assert.That(refusal.InnerException!.Message, Does.Contain("admission deadline"));
            Assert.That(tracker.WaitingAboard, Is.Zero, "the abandoned carrier takes no more boarders");
            Assert.That(shard.BatchCalls + shard.MergedCalls.Count, Is.Zero, "the refused dispatch sent nothing");
        });

        tracker.ReleaseAdmission();
        Assert.That(await writer.AppendManyAsync([Record(treeId, "after")]), Has.Count.EqualTo(1), "the slot is free again");
    }

    [Test]
    public async Task A_dispatch_alone_aboard_its_carrier_calls_the_grain_itself()
    {
        var treeId = NewTree();
        var shard = new GatedShard();
        shard.Release();
        var writer = CreateWriter(shard.Grain, Options(maxPending: 1));
        var tracker = WalCommitLogWriter._trackers.GetOrAdd((treeId, 0), key => new WalCommitLogWriter.PartitionTracker(key.TreeId, key.Partition));
        await tracker.AcquireAsync(1, Timeout.InfiniteTimeSpan, CancellationToken.None, CancellationToken.None);

        var lone = writer.AppendManyAsync([Record(treeId, "lone")]);
        await WaitAboardAsync(treeId, 1);
        tracker.ReleaseAdmission();
        var offsets = await lone;

        Assert.Multiple(() =>
        {
            Assert.That(offsets, Has.Count.EqualTo(1));
            Assert.That(shard.MergedCalls, Is.Empty, "a carrier of one sends no merged call");
            Assert.That(shard.BatchCalls, Is.EqualTo(1), "the only member called the grain itself");
            Assert.That(tracker.SnapshotDepth().InFlightDepth, Is.Zero, "the carrier returned its slot");
        });
    }

    [Test]
    public async Task A_straggler_does_not_hold_back_the_first_wave_past_the_departure_grace()
    {
        var treeId = NewTree();
        var shard = new GatedShard();
        var writer = CreateWriter(shard.Grain, Options(maxPending: 1));
        var stragglerGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var prompt = new StampingFence();
        var straggling = new StampingFence(stragglerGate.Task);

        var holder = writer.AppendManyAsync([Record(treeId, "holder")]);
        await WaitHeldAsync(treeId);
        var b = writer.AppendManyAsync([Record(treeId, "b")], prompt, WalRoutingStamp.None, CancellationToken.None);
        var c = writer.AppendManyAsync([Record(treeId, "c")], straggling, WalRoutingStamp.None, CancellationToken.None);
        var d = writer.AppendManyAsync([Record(treeId, "d")], prompt, WalRoutingStamp.None, CancellationToken.None);
        await WaitAboardAsync(treeId, 3);
        shard.Release();
        await holder;

        // The straggler is still waiting for its stamp, so only the departure grace
        // can release the first wave.
        var first = await Task.WhenAll(b, d).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Multiple(() =>
        {
            Assert.That(c.IsCompleted, Is.False, "the straggler has not submitted yet");
            Assert.That(shard.MergedCalls, Has.Count.EqualTo(1));
            Assert.That(shard.MergedCalls[0].Select(p => p.Entries.Single().Key), Is.EquivalentTo(new[] { "b", "d" }));
        });

        stragglerGate.SetResult();
        var late = await c.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Multiple(() =>
        {
            Assert.That(shard.MergedCalls, Has.Count.EqualTo(1), "the straggler's part left on its own, in the next wave");
            Assert.That(shard.StampedCalls, Is.EqualTo(1));
            Assert.That(first.Append(late).Select(r => r.Single()), Is.Unique);
            Assert.That(WalCommitLogWriter._trackers[(treeId, 0)].SnapshotDepth().InFlightDepth, Is.Zero, "the slot came back once every member finished");
        });
    }

    [Test]
    public async Task Members_whose_dispatch_deadline_passes_mid_call_release_the_slot_without_another_wave()
    {
        var treeId = NewTree();
        var merged = 0;
        long next = 0;
        var grain = Substitute.For<IWalShardGrain>();
        grain.AppendBatchAsync(Arg.Any<IReadOnlyList<WalRecord>>(), Arg.Any<CancellationToken>())
            .Returns(call => Task.FromResult<IReadOnlyList<long>>([Interlocked.Increment(ref next)]));
        grain.AppendMergedAsync(Arg.Any<WalMergedAppendPart[]>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref merged);
                return new TaskCompletionSource<WalMergedAppendOutcome[]>().Task;
            });
        var writer = CreateWriter(grain, Options(maxPending: 1, dispatchTimeout: TimeSpan.FromMilliseconds(500)));
        var tracker = WalCommitLogWriter._trackers.GetOrAdd((treeId, 0), key => new WalCommitLogWriter.PartitionTracker(key.TreeId, key.Partition));
        await tracker.AcquireAsync(1, Timeout.InfiniteTimeSpan, CancellationToken.None, CancellationToken.None);

        var b = writer.AppendManyAsync([Record(treeId, "b")]);
        var c = writer.AppendManyAsync([Record(treeId, "c")]);
        await WaitAboardAsync(treeId, 2);
        tracker.ReleaseAdmission();

        var refusals = new[] { b, c }
            .Select(t => Assert.ThrowsAsync<LatticeSaturatedException>(async () => await t))
            .ToArray();

        Assert.Multiple(() =>
        {
            Assert.That(refusals.Select(r => r!.SaturationSource), Is.All.EqualTo(LatticeSaturationSource.WalStorageFault));
            Assert.That(refusals.Select(r => r!.InnerException), Is.All.TypeOf<TimeoutException>());
            Assert.That(Volatile.Read(ref merged), Is.EqualTo(1), "the wedged call is the only one the carrier sent");
            Assert.That(tracker.SnapshotDepth().InFlightDepth, Is.Zero, "the slot came back when the last member gave up");
        });

        Assert.That(await writer.AppendManyAsync([Record(treeId, "after")]), Has.Count.EqualTo(1), "a later dispatch takes the slot");
        Assert.That(Volatile.Read(ref merged), Is.EqualTo(1), "the released carrier sent nothing more");
    }

    [Test]
    public async Task The_cap_still_bounds_the_grain_calls_in_flight()
    {
        const int cap = 2;
        var treeId = NewTree();
        var inFlight = 0;
        var peak = 0;
        var merged = 0;
        long next = 0;
        var grain = Substitute.For<IWalShardGrain>();

        async Task<T> Track<T>(Func<T> result)
        {
            var now = Interlocked.Increment(ref inFlight);
            InterlockedMax(ref peak, now);
            await Task.Delay(20);
            Interlocked.Decrement(ref inFlight);
            return result();
        }

        long[] Allocate(int count)
        {
            var first = Interlocked.Add(ref next, count) - count;
            return Enumerable.Range(0, count).Select(i => first + i).ToArray();
        }

        grain.AppendBatchAsync(Arg.Any<IReadOnlyList<WalRecord>>(), Arg.Any<CancellationToken>())
            .Returns(call => Track<IReadOnlyList<long>>(() => Allocate(((IReadOnlyList<WalRecord>)call[0]).Count)));
        grain.AppendMergedAsync(Arg.Any<WalMergedAppendPart[]>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                Interlocked.Increment(ref merged);
                var parts = (WalMergedAppendPart[])call[0];
                return Track(() => parts.Select(p => new WalMergedAppendOutcome(Allocate(p.Entries.Count), null, null)).ToArray());
            });
        var writer = CreateWriter(grain, Options(maxPending: cap));

        var results = await Task.WhenAll(Enumerable.Range(0, 40).Select(i => writer.AppendManyAsync([Record(treeId, $"k{i}")])));

        Assert.Multiple(() =>
        {
            Assert.That(peak, Is.LessThanOrEqualTo(cap), "a carrier holds one slot and makes one call");
            Assert.That(merged, Is.GreaterThan(0), "contended dispatches merged");
            Assert.That(results.Select(r => r.Single()), Is.Unique, "every dispatch received its own offset");
        });
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int current;
        while ((current = Volatile.Read(ref target)) < value && Interlocked.CompareExchange(ref target, value, current) != current)
        {
        }
    }
}
