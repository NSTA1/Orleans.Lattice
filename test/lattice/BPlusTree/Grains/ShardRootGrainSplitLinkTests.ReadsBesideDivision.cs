using NSubstitute;
using Orleans.Concurrency;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;
using Orleans.Serialization.Invocation;
using System.Reflection;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Which serial turns may run beside a root-driven leaf division (issue #6958): the
/// by-key reads and nothing else, and those only as far as the division is concerned.
/// </summary>
public sealed partial class ShardRootGrainSplitLinkTests
{
    private static Task ShardCall(ShardRootGrain grain, Type interfaceType, string methodName, MethodInfo? method, Func<Task> body)
    {
        var request = Substitute.For<IInvokable>();
        request.GetInterfaceType().Returns(interfaceType);
        request.GetMethodName().Returns(methodName);
        request.GetMethod().Returns(method!);
        var context = Substitute.For<IIncomingGrainCallContext>();
        context.Request.Returns(request);
        context.Invoke().Returns(_ => body());
        return ((IIncomingGrainCallFilter)grain).Invoke(context);
    }

    private static string Signature(MethodInfo method) =>
        $"{method.Name}({string.Join(", ", method.GetParameters().Select(p => p.ParameterType.Name))})";

    /// <summary>
    /// Every serial method of the shard root, one signature at a time, so an overload or a
    /// method added later fails here until someone has decided whether it may be on the list.
    /// </summary>
    [Test]
    public Task Only_by_key_reads_run_beside_a_root_driven_division() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, LeftLeafId), Is.True);
        await UntilAsync(() => leaf.Calls == 1, "the run to ask the leaf to divide");

        var serial = typeof(IShardRootGrain).GetMethods().Where(m => !m.IsDefined(typeof(AlwaysInterleaveAttribute), inherit: true)).ToArray();
        var started = new List<string>();
        var calls = serial.Select(m => ShardCall(h.Grain, typeof(IShardRootGrain), m.Name, m, () =>
        {
            started.Add(Signature(m));
            return Task.CompletedTask;
        })).ToList();
        calls.Add(ShardCall(h.Grain, typeof(IShardRootGrain), "AddedLaterAsync", null, () =>
        {
            started.Add("a method the list does not name");
            return Task.CompletedTask;
        }));
        calls.Add(ShardCall(h.Grain, typeof(IBPlusLeafGrain), nameof(IShardRootGrain.GetAsync), null, () =>
        {
            started.Add("another interface's method of a listed name");
            return Task.CompletedTask;
        }));
        await SettleAsync();

        Assert.That(started, Is.EquivalentTo(new[]
        {
            "GetAsync(String)",
            "ExistsAsync(String)",
            "GetWithVersionAsync(String)",
            "GetManyAsync(List`1)",
            "GetRawEntryAsync(String)",
            "GetRawEntriesAsync(List`1)",
            "GetVisibleRawEntriesAsync(List`1)",
        }), "THE ASSERTION. Only these run while the division is in flight.");

        leaf.Answer(null);
        await Task.WhenAll(calls).WaitAsync(DivisionTestTimeout);
        Assert.That(started, Has.Count.EqualTo(serial.Length + 2), "every other turn runs once the division is over");
    });

    /// <summary>
    /// A read beside a division still waits for the point calls a serial turn excludes, and
    /// is woken when they finish although the division goes on. A topology turn woken with
    /// it must look again and keep waiting.
    /// </summary>
    [TestCase(nameof(IShardRootGrain.SetAsync))]
    [TestCase(nameof(IShardRootGrain.AppendTxTerminalAsync))]
    public Task A_read_beside_a_division_waits_for_point_calls_and_not_for_the_division(string pointCall) => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, LeftLeafId), Is.True);
        await UntilAsync(() => leaf.Calls == 1, "the run to ask the leaf to divide");

        var pointBody = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var point = ShardCall(h.Grain, pointCall, () => pointBody.Task);
        bool readStarted = false, topologyStarted = false;
        var topology = SerialTurn(h.Grain, () =>
        {
            topologyStarted = true;
            return Task.CompletedTask;
        });
        var read = ShardCall(h.Grain, nameof(IShardRootGrain.GetAsync), () =>
        {
            readStarted = true;
            return Task.CompletedTask;
        });
        await SettleAsync();
        Assert.That(readStarted, Is.False, "a read waits for a point call in flight, division or not");

        pointBody.SetResult();
        await point;
        await read.WaitAsync(DivisionTestTimeout);
        await SettleAsync();
        Assert.Multiple(() =>
        {
            Assert.That(h.Grain.LeafDivisionsInFlight, Is.EqualTo(1), "precondition: the division is still in flight");
            Assert.That(topologyStarted, Is.False, "THE ASSERTION. A topology turn waits for the division too.");
        });

        leaf.Answer(null);
        await topology.WaitAsync(DivisionTestTimeout);
    });

    /// <summary>
    /// To everything but its own wait, a read is a serial turn: the run parks for it
    /// between divisions, and no write's division is taken while it runs.
    /// </summary>
    [Test]
    public Task A_run_yields_to_a_read_running_beside_it_and_no_writes_division_is_taken_meanwhile() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        var other = new DividingLeaf(h, RightLeafId);
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, LeftLeafId), Is.True);
        await UntilAsync(() => leaf.Calls == 1, "the run to ask the leaf to divide");

        var readBody = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readStarted = false;
        var read = ShardCall(h.Grain, nameof(IShardRootGrain.GetManyAsync), () =>
        {
            readStarted = true;
            return readBody.Task;
        });
        Assert.That(readStarted, Is.True, "precondition: the read runs beside the division");
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, RightLeafId), Is.False, "THE ASSERTION. A write divides inline while a read runs.");

        leaf.Answer("g");
        await UntilAsync(() => h.Grain.LeafDivisionsInFlight == 0, "the run to park");
        await SettleAsync();
        Assert.Multiple(() =>
        {
            Assert.That(leaf.Calls, Is.EqualTo(1), "THE ASSERTION. The run starts no other division while the read runs.");
            Assert.That(h.Grain.LeafDivisionRuns, Is.EqualTo(1), "but it is still held");
            Assert.That(other.Calls, Is.Zero);
        });

        readBody.SetResult();
        await read;
        await UntilAsync(() => leaf.Calls == 2, "the parked run to resume after the read");
        leaf.Answer(null);
        await UntilAsync(() => h.Grain.LeafDivisionRuns == 0, "the run to finish");
    });
}
