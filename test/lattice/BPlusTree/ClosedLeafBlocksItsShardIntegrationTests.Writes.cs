using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A write of one key waits for an opening leaf in the router as a read does. It is only sent again if the refusal says that
/// nothing was applied: otherwise its caller would get the answer to the second try.
/// </summary>
public sealed partial class ClosedLeafBlocksItsShardIntegrationTests
{
    /// <summary>A key of the closed leaf that does not exist yet.</summary>
    private const string Fresh = "k000";

    private static byte[] Newer => "{\"Score\":3}"u8.ToArray();

    /// <summary>Each write, and the answer of one that is applied once.</summary>
    private static readonly Dictionary<string, (Func<ILattice, CancellationToken, Task<object?>> Run, object? Answer)> Writes = new()
    {
        ["set"] = (async (tree, stop) =>
        {
            await tree.SetAsync(InClosed, New, stop);
            return await tree.GetAsync(InClosed, stop);
        }, New),
        ["set with expiry"] = (async (tree, stop) =>
        {
            await tree.SetAsync(InClosed, New, TimeSpan.FromHours(1), stop);
            return await tree.GetAsync(InClosed, stop);
        }, New),
        ["delete"] = (async (tree, stop) => await tree.DeleteAsync(InClosed, stop), true),
        ["counter"] = (async (tree, stop) =>
        {
            await tree.GCounter(Fresh).IncrementAsync("replica", 1, stop);
            return await tree.GCounter(Fresh).ValueAsync(stop);
        }, 1L),
        ["set if version"] = (async (tree, stop) => await tree.SetIfVersionAsync(Fresh, New, HybridLogicalClock.Zero, stop), true),
        ["get or set"] = (async (tree, stop) => await tree.GetOrSetAsync(Fresh, New, stop), null),
    };

    private static IEnumerable<string> WriteNames => Writes.Keys;

    [TestCaseSource(nameof(WriteNames))]
    public async Task Write_is_applied_once_when_the_leaf_opens_and_the_other_leaf_is_read_meanwhile(string write)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = await CloseOneLeafAsync();
        var call = Writes[write].Run(tree, CancellationToken.None);
        await UntilWaitingAsync(tree, 1);
        Assert.That(await tree.ExistsAsync(InOpen), Is.True);

        var end = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(_closed!.Id).ForceDeactivateAsync();
        _closed.BreakOff();
        await end;
        var refusals = _closed.Refusals;
        await TestPoll.UntilAsync(() => _closed.Refusals >= refusals + 3, "the write to be sent again");
        Assert.That(call.IsCompleted, Is.False);

        _closed.Open();
        Assert.That(await call, Is.EqualTo(Writes[write].Answer));
        Assert.That(_closed.FullWaits, Is.EqualTo(1), "only its first try held the shard up");
        await UntilWaitingAsync(tree, 0);
    }

    [TestCase("set")]
    [TestCase("get or set")]
    public async Task Write_to_a_leaf_that_never_opens_is_refused_and_not_applied(string write)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = await CloseOneLeafAsync();

        Assert.That(
            async () => await Writes[write].Run(tree, CancellationToken.None),
            Throws.TypeOf<LatticeSaturatedException>().With.Property(nameof(LatticeSaturatedException.SaturationSource))
                .EqualTo(LatticeSaturationSource.ReplayPermitAdmission)
                .And.Property(nameof(LatticeSaturatedException.WriteOutcomeUnknown)).False);
        await UntilWaitingAsync(tree, 0);

        _closed!.Open();
        Assert.That(await tree.GetAsync(InClosed), Is.EqualTo(Old));
        Assert.That(await tree.GetAsync(Fresh), Is.Null);
    }

    [TestCase("set")]
    [TestCase("delete")]
    public async Task Cancelled_write_stops_waiting(string write)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = await CloseOneLeafAsync();
        using var stop = new CancellationTokenSource();
        var call = Writes[write].Run(tree, stop.Token);
        await UntilWaitingAsync(tree, 1);

        await stop.CancelAsync();

        Assert.That(async () => await call, Throws.InstanceOf<OperationCanceledException>());
        await UntilWaitingAsync(tree, 0);
    }

    /// <summary>
    /// The shard has applied the write, and is refused while it sends it on. A second try would answer "false", "not there" or
    /// the caller's own value, or would undo what another caller wrote in between.
    /// </summary>
    [TestCase("set if version", Fresh, nameof(IShardRootGrain.SetIfVersionAsync))]
    [TestCase("get or set", Fresh, nameof(IShardRootGrain.GetOrSetAsync))]
    [TestCase("delete", InClosed, nameof(IShardRootGrain.DeleteAsync))]
    [TestCase("set", InClosed, nameof(IShardRootGrain.SetAsync))]
    public async Task Write_that_the_shard_applied_before_it_was_refused_is_not_sent_again(string write, string key, string method)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = _cluster.GrainFactory.GetGrain<ILattice>($"applied-{Guid.NewGuid():N}");
        await tree.SetAsync(InClosed, Old);
        var shards = tree.GetPrimaryKeyString() + "/";
        // Leaves and the registry call shard roots in the background at any time, so only the write itself counts.
        bool IsTheWrite(IIncomingGrainCallContext call) => call.InterfaceMethod.Name == method
            && call.TargetId.Key.ToString()!.StartsWith(shards, StringComparison.Ordinal)
            && key.Equals(call.Request.GetArgument(0));

        var shardCalls = 0;
        _onShard = async call =>
        {
            if (!IsTheWrite(call))
            {
                await call.Invoke();
                return;
            }

            await call.Invoke();
            if (Interlocked.Increment(ref shardCalls) > 1)
                return;
            _onShard = null;
            if (method == nameof(IShardRootGrain.SetAsync))
                await tree.SetAsync(key, Newer);
            _onShard = async again =>
            {
                if (IsTheWrite(again))
                    Interlocked.Increment(ref shardCalls);
                await again.Invoke();
            };
            throw new LatticeSaturatedException("nothing was applied", tree.GetPrimaryKeyString(), LatticeSaturationSource.ReplayPermitAdmission);
        };

        Assert.That(async () => await Writes[write].Run(tree, CancellationToken.None), Throws.TypeOf<LatticeSaturatedException>());

        Assert.That(shardCalls, Is.EqualTo(1));
        _onShard = null;
        if (write == "set")
            Assert.That(await tree.GetAsync(key), Is.EqualTo(Newer), "the later write stands");
    }

    private static volatile Func<IIncomingGrainCallContext, Task>? _onShard;

    private sealed class ShardFilter : IIncomingGrainCallFilter
    {
        public Task Invoke(IIncomingGrainCallContext context) =>
            _onShard is { } onShard && context.InterfaceMethod?.DeclaringType == typeof(IShardRootGrain) ? onShard(context) : context.Invoke();
    }
}