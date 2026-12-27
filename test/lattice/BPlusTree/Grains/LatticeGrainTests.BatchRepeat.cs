using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Testing;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression coverage for #7093: a refused batch is sent again only once every call of the refused attempt has ended,
/// because a call that arrives after the repeated batch was acknowledged undoes the writes and deletes acknowledged since.
/// </summary>
public partial class LatticeGrainTests
{
    public enum RepeatedFault { StaleShard, StaleTree, ShardActivationTimeout, SiloUnavailable, StaleAlias }

    [Test]
    public async Task SetManyAsync_sends_a_refused_batch_again_only_after_the_first_attempt_has_ended([Values] RepeatedFault kind)
    {
        var (grain, shard0, shard1) = CreateTwoShardGrain($"batch-repeat-{kind}", new LatticeOptions());

        // These two are first retried against the one shard; only the last attempt's fault reaches the batch.
        var refusals = kind is RepeatedFault.ShardActivationTimeout or RepeatedFault.SiloUnavailable ? ShardActivationRetry.MaxAttempts : 1;
        var refused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls0 = 0;
        shard0.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns<Task>(_ =>
        {
            if (++calls0 > refusals) return Task.CompletedTask;
            if (calls0 == refusals) refused.SetResult();
            return Task.FromException(CreateRepeatedFault(kind));
        });
        var slow = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls1 = 0;
        shard1.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())
            .Returns(_ => ++calls1 == 1 ? slow.Task : Task.CompletedTask);

        var batch = grain.SetManyAsync(TwoShardBatch());
        await refused.Task.WaitAsync(TimeSpan.FromSeconds(30));
        // Longer than the pause of a second the batch makes before it repeats these two.
        await Task.WhenAny(batch, Task.Delay(TimeSpan.FromMilliseconds(refusals == 1 ? 500 : 2_500)));
        Assert.Multiple(() =>
        {
            Assert.That(batch.IsCompleted, Is.False, "a call of the first attempt is still under way");
            Assert.That(calls1, Is.EqualTo(1), "and the batch must not have been sent again beside it");
        });

        slow.SetResult();
        await batch.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.That((calls0, calls1), Is.EqualTo((refusals + 1, 2)), "then it is sent again");
    }

    [Test]
    public async Task SetManyAsync_fails_when_a_refused_attempt_does_not_end_within_the_budget()
    {
        const string treeId = "batch-repeat-budget";
        var (grain, shard0, shard1) = CreateTwoShardGrain(treeId, new LatticeOptions { SetManyFanOutBudget = TimeSpan.FromMilliseconds(400) });
        shard0.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => Task.FromException(new StaleShardRoutingException(0, 0, 0)));
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        shard1.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => never.Task);

        var thrown = Assert.ThrowsAsync<LatticeSaturatedException>(
            async () => await grain.SetManyAsync(TwoShardBatch()).WaitAsync(TimeSpan.FromSeconds(15)));

        Assert.Multiple(() =>
        {
            Assert.That(thrown!.SaturationSource, Is.EqualTo(LatticeSaturationSource.SetManyFanOut));
            Assert.That(thrown.TreeId, Is.EqualTo(treeId));
            Assert.That(thrown.Message, Does.Contain("1 of 2 shard branch(es) still outstanding: shard(s) 1"));
        });
        await shard0.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
        await shard1.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
        never.SetResult();
    }

    [Test]
    public async Task SetManyAsync_refused_by_a_full_shard_ends_with_its_other_calls_and_names_what_is_left()
    {
        // Issue #7068: a caller that sends the batch again at once would put one more on the slow shard each time.
        var (grain, shard0, shard1) = CreateTwoShardGrain("batch-limit-waits", new LatticeOptions());
        shard0.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => Task.FromException(FullShard()));
        var slow = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        shard1.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => slow.Task);
        var entries = TwoShardBatch();

        var batch = grain.SetManyAsync(entries);
        Assert.That(await TestPoll.TryUntilAsync(() => batch.IsCompleted, TimeSpan.FromMilliseconds(500)), Is.False, "the other shard still works on the batch");
        slow.SetResult();

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await batch.WaitAsync(TimeSpan.FromSeconds(15)))!;
        Assert.Multiple(() =>
        {
            Assert.That(refused.SaturationSource, Is.EqualTo(LatticeSaturationSource.ShardBatchWrites));
            Assert.That(refused.UnappliedKeys, Is.EqualTo(new[] { entries[0].Key }), "only the full shard's key is left");
        });
        await shard0.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
        await shard1.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
    }

    [Test]
    public async Task SetManyAsync_refused_by_a_full_shard_waits_no_longer_than_the_budget()
    {
        var (grain, shard0, shard1) = CreateTwoShardGrain("batch-limit-budget", new LatticeOptions { SetManyFanOutBudget = TimeSpan.FromMilliseconds(400) });
        shard0.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => Task.FromException(FullShard()));
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        shard1.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => never.Task);
        var entries = TwoShardBatch();

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(
            async () => await grain.SetManyAsync(entries).WaitAsync(TimeSpan.FromSeconds(15)))!;

        Assert.Multiple(() =>
        {
            Assert.That(refused.SaturationSource, Is.EqualTo(LatticeSaturationSource.SetManyFanOut));
            Assert.That(refused.UnappliedKeys, Is.EquivalentTo(entries.Select(e => e.Key)), "the slow shard's key may still land");
        });
        await shard0.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
        never.SetResult();
    }

    private static LatticeSaturatedException FullShard() => new("full", "tree", LatticeSaturationSource.ShardBatchWrites);

    [Test]
    public async Task SetManyAsync_reports_a_timed_out_call_instead_of_repeating_a_refused_batch(
        [Values(0, 1)] int refusing, [Values] bool timesOutLater)
    {
        // The call that timed out may still arrive, so a repeated batch must not be acknowledged above it.
        var (grain, shard0, shard1) = CreateTwoShardGrain($"batch-repeat-timeout-{refusing}-{timesOutLater}", new LatticeOptions());
        var (refuses, timesOut) = refusing == 0 ? (shard0, shard1) : (shard1, shard0);
        refuses.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => Task.FromException(new StaleShardRoutingException(0, 0, 0)));
        timesOut.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(async _ =>
        {
            if (timesOutLater) await Task.Delay(200);
            throw new TimeoutException("no response");
        });

        Assert.ThrowsAsync<TimeoutException>(async () => await grain.SetManyAsync(TwoShardBatch()).WaitAsync(TimeSpan.FromSeconds(15)));

        await refuses.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
        await timesOut.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
    }

    [Test]
    public async Task SetManyAsync_still_reports_a_fault_it_does_not_repeat_at_once()
    {
        var (grain, shard0, shard1) = CreateTwoShardGrain("batch-repeat-fail-fast", new LatticeOptions { SetManyFanOutBudget = Timeout.InfiniteTimeSpan });
        shard0.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => Task.FromException(new TimeoutException("no response")));
        var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        shard1.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => never.Task);

        var batch = grain.SetManyAsync(TwoShardBatch());

        Assert.That(await Task.WhenAny(batch, Task.Delay(TimeSpan.FromSeconds(15))), Is.SameAs(batch), "the slow shard must not be waited for");
        Assert.That(batch.Exception?.InnerException, Is.TypeOf<TimeoutException>());
        never.SetResult();
    }

    [Test]
    public async Task SetManyWhereAsync_reports_a_timed_out_call_instead_of_repeating_a_refused_batch()
    {
        var (grain, shard0, shard1) = CreateTwoShardGrain("batch-repeat-where", new LatticeOptions());
        shard0.SetManyWherePredicateAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<LatticePredicateNode>())
            .Returns(_ => Task.FromException<IReadOnlyList<string>>(new StaleShardRoutingException(0, 0, 0)));
        shard1.SetManyWherePredicateAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<LatticePredicateNode>())
            .Returns(_ => Task.FromException<IReadOnlyList<string>>(new TimeoutException("no response")));

        var one = LatticePredicateNode.Const(LatticeConstant.Integer(1));

        Assert.ThrowsAsync<TimeoutException>(async () => await grain
            .SetManyWherePredicateAsync(TwoShardBatch(), LatticePredicateNode.Compare(LatticeComparisonOperator.Equal, one, one))
            .WaitAsync(TimeSpan.FromSeconds(15)));

        await shard1.Received(1).SetManyWherePredicateAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<LatticePredicateNode>());
    }

    private static Exception CreateRepeatedFault(RepeatedFault kind) => kind switch
    {
        RepeatedFault.StaleShard => new StaleShardRoutingException(0, 0, 0),
        RepeatedFault.StaleTree => new StaleTreeRoutingException("tree", "tree", "tree/resized"),
        RepeatedFault.ShardActivationTimeout => new ShardActivationTimeoutException("cold"),
        RepeatedFault.SiloUnavailable => new SiloUnavailableException("gone"),
        _ => new InvalidOperationException("stale alias"),
    };

    private static List<KeyValuePair<string, byte[]>> TwoShardBatch() => [new(FindKeyForSlot(0, 2), [1]), new(FindKeyForSlot(1, 2), [2])];

    private static (LatticeGrain Grain, IShardRootGrain Shard0, IShardRootGrain Shard1) CreateTwoShardGrain(string treeId, LatticeOptions options)
    {
        var (grain, factory, registry) = CreateGrainWithRegistry(treeId, options, shardCount: 2, virtualShardCount: 2);
        SetupCompactionGrain(factory, treeId);
        registry.GetShardMapAsync(treeId).Returns(Task.FromResult<ShardMap?>(new ShardMap { Slots = [0, 1], Version = 1 }));
        var (shard0, shard1) = (Substitute.For<IShardRootGrain>(), Substitute.For<IShardRootGrain>());
        factory.GetGrain<IShardRootGrain>($"{treeId}/0", Arg.Any<string>()).Returns(shard0);
        factory.GetGrain<IShardRootGrain>($"{treeId}/1", Arg.Any<string>()).Returns(shard1);
        return (grain, shard0, shard1);
    }
}