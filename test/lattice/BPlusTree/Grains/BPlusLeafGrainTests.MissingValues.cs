using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7128: a leaf that refuses reads for the value of a committed batch asks the leaves to its left to
/// carry the batch out.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly GrainId AskingLeafId = GrainId.Create("leaf", "asks-for-a-value");
    private static readonly GrainId LeftLeafId = GrainId.Create("leaf", "left-of-it");

    /// <summary>A leaf with a marker of a committed batch on "x", and the leaf to its left.</summary>
    private static async Task<(BPlusLeafGrain Leaf, IBPlusLeafGrain Left, Guid Batch, ManualTimeProvider Clock)> CreateLeafWithAMissingValueAsync()
    {
        var (batch, left, itself) = (Guid.NewGuid(), Substitute.For<IBPlusLeafGrain>(), Substitute.For<IBPlusLeafGrain>());
        itself.CarryOutCommittedBatchAsync(batch).Returns(LeftLeafId);
        var registry = Substitute.For<ITxRegistryGrain>();
        registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        var leaf = CreateGrain(new() { State = { TreeId = BackstopJoinTreeId } }, AskingLeafId.Key.ToString()!,
            leafStubs: new Dictionary<GrainId, IBPlusLeafGrain> { [LeftLeafId] = left, [AskingLeafId] = itself },
            configureGrainFactory: factory => factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(registry));
        var clock = new ManualTimeProvider();
        leaf.MissingValueClock = clock;
        await leaf.MarkSagaShadowAsync(batch, ["x"]);
        return (leaf, left, batch, clock);
    }

    private static async Task ReadIsRefusedAsync(BPlusLeafGrain leaf) =>
        await Assert.ThatAsync(() => leaf.GetAsync("x"), Throws.InstanceOf<StaleShardRoutingException>());

    [Test]
    public async Task Missing_value_is_asked_for_after_a_pause_and_only_once_at_a_time()
    {
        var (leaf, left, batch, clock) = await CreateLeafWithAMissingValueAsync();
        var answer = new TaskCompletionSource<GrainId?>();
        left.CarryOutCommittedBatchAsync(batch).Returns(answer.Task);

        await ReadIsRefusedAsync(leaf);
        clock.Advance(TimeSpan.FromSeconds(0.9));
        await ReadIsRefusedAsync(leaf);
        await left.DidNotReceive().CarryOutCommittedBatchAsync(batch);

        clock.Advance(TimeSpan.FromSeconds(0.1));
        for (var i = 0; i < 20; i++)
            await ReadIsRefusedAsync(leaf);
        clock.Advance(TimeSpan.FromMinutes(1));
        await ReadIsRefusedAsync(leaf);
        await left.Received(1).CarryOutCommittedBatchAsync(batch);
        answer.SetResult(null);
    }

    /// <summary>Asking did not help: the next question waits twice as long, and at most 16 s.</summary>
    [Test]
    public async Task Missing_value_is_asked_for_again_after_a_longer_pause()
    {
        var (leaf, left, batch, clock) = await CreateLeafWithAMissingValueAsync();
        await ReadIsRefusedAsync(leaf);

        var asked = 0;
        foreach (var pause in new[] { 1, 2, 4, 8, 16, 16 })
        {
            clock.Advance(TimeSpan.FromSeconds(pause - 0.1));
            await ReadIsRefusedAsync(leaf);
            await left.Received(asked).CarryOutCommittedBatchAsync(batch);

            clock.Advance(TimeSpan.FromSeconds(0.1));
            await ReadIsRefusedAsync(leaf);
            await left.Received(++asked).CarryOutCommittedBatchAsync(batch);
        }
    }

    [Test]
    public async Task Missing_value_is_not_looked_for_without_end()
    {
        var (leaf, left, batch, clock) = await CreateLeafWithAMissingValueAsync();
        left.CarryOutCommittedBatchAsync(batch).Returns(LeftLeafId);

        await ReadIsRefusedAsync(leaf);
        clock.Advance(TimeSpan.FromSeconds(1));
        await ReadIsRefusedAsync(leaf);

        await left.Received(15).CarryOutCommittedBatchAsync(batch);
    }

    /// <summary>A leaf of an older build does not know the question. Reads are refused as before.</summary>
    [Test]
    public async Task Missing_value_that_nobody_can_send_leaves_reads_refused()
    {
        var (leaf, left, batch, clock) = await CreateLeafWithAMissingValueAsync();
        left.CarryOutCommittedBatchAsync(batch).Returns<GrainId?>(_ => throw new NotSupportedException("unknown method"));

        await ReadIsRefusedAsync(leaf);
        clock.Advance(TimeSpan.FromSeconds(1));
        await ReadIsRefusedAsync(leaf);

        await left.Received(1).CarryOutCommittedBatchAsync(batch);
        await ReadIsRefusedAsync(leaf);
    }

    /// <summary>The refusal names no key. So the leaf names it in the log, once, if reads of it are refused for long.</summary>
    [Test]
    public async Task Key_whose_reads_are_refused_for_more_than_a_minute_is_named_once_in_the_log()
    {
        var (leaf, _, batch, clock) = await CreateLeafWithAMissingValueAsync();
        var log = new ColdReplayLoopCapturingLoggerFactory();
        ((IGrainBase)leaf).GrainContext.ActivationServices.Returns(new ServiceCollection().AddSingleton<ILoggerFactory>(log).BuildServiceProvider());

        await ReadIsRefusedAsync(leaf);
        clock.Advance(BPlusLeafGrain.LastingRefusal - TimeSpan.FromSeconds(1));
        await ReadIsRefusedAsync(leaf);
        Assert.That(log.Warnings, Is.Empty);

        clock.Advance(TimeSpan.FromSeconds(1));
        await ReadIsRefusedAsync(leaf);
        clock.Advance(BPlusLeafGrain.LastingRefusal);
        await ReadIsRefusedAsync(leaf);
        Assert.That(log.Warnings, Has.Count.EqualTo(1));
        Assert.That(log.Warnings[0], Does.Contain("key x ").And.Contain($"{batch}").And.Contain($"{AskingLeafId}"));
    }

    /// <summary>A read of many keys that began before the commit still goes through. The minute starts again after it.</summary>
    [Test]
    public async Task Key_that_was_readable_in_between_is_not_named_in_the_log()
    {
        var (leaf, _, _, clock) = await CreateLeafWithAMissingValueAsync();
        var log = new ColdReplayLoopCapturingLoggerFactory();
        ((IGrainBase)leaf).GrainContext.ActivationServices.Returns(new ServiceCollection().AddSingleton<ILoggerFactory>(log).BuildServiceProvider());

        await ReadIsRefusedAsync(leaf);
        clock.Advance(BPlusLeafGrain.LastingRefusal);
        LatticeRegistrySnapshotContext.Current = new Dictionary<Guid, TxStatus>();
        try
        {
            await leaf.GetAsync("x");
        }
        finally
        {
            LatticeRegistrySnapshotContext.Current = null;
        }

        await ReadIsRefusedAsync(leaf);
        Assert.That(log.Warnings, Is.Empty);
        clock.Advance(BPlusLeafGrain.LastingRefusal);
        await ReadIsRefusedAsync(leaf);
        Assert.That(log.Warnings, Has.Count.EqualTo(1));
    }

    /// <summary>Only a commit that the registry reports to this leaf is carried out, whatever the caller thinks.</summary>
    [Test]
    public async Task CarryOutCommittedBatch_asks_the_registry_itself(
        [Values(nameof(TxStatus.InFlight), nameof(TxStatus.Committed), nameof(TxStatus.Aborted), nameof(TxStatus.Indeterminate))] string status)
    {
        var reported = Enum.Parse<TxStatus>(status);
        var registry = Substitute.For<ITxRegistryGrain>();
        var (state, batch, right) = (new FakePersistentState<LeafNodeState> { State = { TreeId = BackstopJoinTreeId } }, Guid.NewGuid(), Substitute.For<IBPlusLeafGrain>());
        registry.GetStatusForTerminalAsync(batch).Returns(reported);
        registry.GetRecordedStatusAsync(batch).Returns(TxStatus.Committed);
        var leaf = CreateGrain(state, leafStubs: new Dictionary<GrainId, IBPlusLeafGrain> { [StrandedSuccessorId] = right },
            configureGrainFactory: factory => factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(registry));
        await PreparedSetAsync(leaf, batch, "a", [1]);
        await PreparedSetAsync(leaf, batch, "x", [2]);
        NarrowTo(state, "m");
        state.State.PrevSibling = LeftLeafId;

        Assert.That(await leaf.CarryOutCommittedBatchAsync(batch), Is.EqualTo(LeftLeafId));

        var carriedOut = reported == TxStatus.Committed;
        Assert.That(leaf.EntriesForTest.Keys, Is.EquivalentTo(carriedOut ? new[] { "a" } : []));
        await right.Received(carriedOut ? 1 : 0).ApplyPreparedReplayCommitAsync(batch,
            Arg.Is<List<PendingMutationSnapshot>>(sent => sent.Count == 1 && sent[0].Key == "x" && sent[0].Value![0] == 2),
            Arg.Any<HybridLogicalClock>(), Arg.Any<int>());
        Assert.That(await leaf.CarryOutCommittedBatchAsync(Guid.NewGuid()), Is.EqualTo(LeftLeafId), "a batch it does not have");
    }

    /// <summary>A leaf that hands on what it holds need not hold all of the batch. The other key still waits.</summary>
    [Test]
    public async Task Value_of_one_key_does_not_release_another_key_of_the_same_batch()
    {
        var (leaf, _, batch, _) = await CreateLeafWithAMissingValueAsync();
        await leaf.MarkSagaShadowAsync(batch, ["y"]);

        await leaf.ApplyPreparedReplayCommitAsync(batch,
            [new() { TransactionId = batch, Key = "y", Value = [2], Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks }, StampIsOriginal = true }],
            new() { WallClockTicks = DateTime.UtcNow.Ticks });

        Assert.That(await leaf.GetAsync("y"), Is.EqualTo(new byte[] { 2 }));
        await ReadIsRefusedAsync(leaf);

        await leaf.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { ["x"] = [3], ["y"] = [2] });
        Assert.That(await leaf.GetAsync("x"), Is.EqualTo(new byte[] { 3 }));
    }
}
