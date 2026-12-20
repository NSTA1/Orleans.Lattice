using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6896, item 1: the saga's two split-forward closure probes run
/// alongside the steps they do not depend on - the read-back's alongside the
/// prepare dispatch, the broadcast's alongside the commit decision - instead of
/// adding a round of their own to the saga's latency. Each test holds the step
/// and asserts the probe already ran while it was held, and that the later step
/// took the early probe rather than probing again.
/// </summary>
public partial class AtomicWriteGrainTests
{
    private static readonly TimeSpan ClosureProbeHoldTimeout = TimeSpan.FromSeconds(10);

    [Test]
    public async Task The_read_back_closure_probe_runs_while_the_batch_is_dispatched()
    {
        var (grain, state, lattice, shard, _) = CreateGrainForTerminalOrdering();
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lattice.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())
            .Returns(_ =>
            {
                reached.TrySetResult();
                return release.Task;
            });

        var saga = grain.ExecuteAsync(TreeId, MakeEntries(("k", [1])));
        await reached.Task.WaitAsync(ClosureProbeHoldTimeout);

        try
        {
            await shard.Received(1).GetSplitForwardTargetsAsync();
            await shard.DidNotReceiveWithAnyArgs().GetOriginalPrepareStampsAsync(default, default);
        }
        finally
        {
            release.TrySetResult();
        }

        await saga.WaitAsync(ClosureProbeHoldTimeout);
        Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Completed));
        await shard.ReceivedWithAnyArgs(1).GetOriginalPrepareStampsAsync(default, default);
        await shard.Received(2).GetSplitForwardTargetsAsync();
    }

    [Test]
    public async Task The_broadcast_closure_probe_runs_while_the_decision_is_recorded()
    {
        var (grain, state, _, shard, registry) = CreateGrainForTerminalOrdering();
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        registry.MarkCommittedAsync(Arg.Any<Guid>())
            .Returns(_ =>
            {
                reached.TrySetResult();
                return release.Task;
            });

        var saga = grain.ExecuteAsync(TreeId, MakeEntries(("k", [1])));
        await reached.Task.WaitAsync(ClosureProbeHoldTimeout);

        try
        {
            await shard.Received(2).GetSplitForwardTargetsAsync();
            ExpectNoTerminalBroadcastYet(shard);
        }
        finally
        {
            release.TrySetResult();
        }

        await saga.WaitAsync(ClosureProbeHoldTimeout);
        Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Completed));
        await AssertTerminalBroadcastReceivedOnce(shard, committed: true);
        await shard.Received(2).GetSplitForwardTargetsAsync();
    }

    private static void ExpectNoTerminalBroadcastYet(IShardRootGrain shard) =>
        shard.DidNotReceive().AppendTxTerminalAsync(
            Arg.Any<Guid>(),
            Arg.Any<bool>(),
            Arg.Any<IReadOnlyDictionary<string, byte[]>?>(),
            Arg.Any<CancellationToken>(),
            Arg.Any<bool>());
}
