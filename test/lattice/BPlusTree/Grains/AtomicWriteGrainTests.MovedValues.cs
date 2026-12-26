using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6991: a value whose slot changes hands after the batch has resolved the owners is sent on
/// to the shard that a shard's answer names.
/// </summary>
public partial class AtomicWriteGrainTests
{
    private static readonly int SlotOfA = ShardMap.GetVirtualSlot("a", LatticeConstants.DefaultVirtualShardCount);

    /// <summary>
    /// The owner is retired and stored nothing, or is frozen and stored the values. The other shard
    /// names the owner in turn, as the receiver of a merge does until it takes the slots back.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task A_value_is_sent_on_once_to_the_shard_its_slot_went_to(bool isStored)
    {
        var owner = LatticeConstants.DefaultShardCount;
        var other = CreateOtherShard(out _);
        var sent = new List<string>();
        var (grain, state, _, _, shard) = CreateGrain(
            configureFactory: factory => factory.GetGrain<IShardRootGrain>($"{TreeId}/{OtherShard}").Returns(other));
        StubForwards(shard, answer: null);
        StubAnswer(shard, "owner", sent, () => new TxTerminalAnswer { IsStored = isStored, SlotTargets = new() { [SlotOfA] = OtherShard } });
        var ownerIndex = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, owner).Resolve("a");
        StubAnswer(other, "other", sent, () => new TxTerminalAnswer { IsStored = true, SlotTargets = isStored ? new() { [SlotOfA] = ownerIndex } : null });

        await grain.ExecuteAsync(TreeId, MakeEntries(("a", [1]), ("b", [2])));

        Assert.Multiple(() =>
        {
            Assert.That(sent.Where(s => s.StartsWith("other", StringComparison.Ordinal)), Is.EqualTo(new[] { "other:a" }));
            Assert.That(sent.Count(s => s.StartsWith("owner", StringComparison.Ordinal) && s.Contains('a')), Is.EqualTo(1));
            Assert.That(state.State.TouchedShards, Does.Contain(OtherShard));
            Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Completed));
        });
    }

    /// <summary>
    /// The owner was retired when the commit reached it, and has got the slot back since. It stored
    /// nothing the first time, so it is sent the value again.
    /// </summary>
    [Test]
    public async Task A_value_goes_back_to_a_shard_that_was_retired_and_has_the_slot_again()
    {
        var other = CreateOtherShard(out _);
        var sent = new List<string>();
        var (grain, _, _, _, shard) = CreateGrain(
            configureFactory: factory => factory.GetGrain<IShardRootGrain>($"{TreeId}/{OtherShard}").Returns(other));
        StubForwards(shard, answer: null);
        var ownerIndex = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, LatticeConstants.DefaultShardCount).Resolve("a");
        StubAnswer(shard, "owner", sent, () => sent.Count == 1
            ? new TxTerminalAnswer { SlotTargets = new() { [SlotOfA] = OtherShard } }
            : new TxTerminalAnswer { IsStored = true });
        StubAnswer(other, "other", sent, () => new TxTerminalAnswer { SlotTargets = new() { [SlotOfA] = ownerIndex } });

        await grain.ExecuteAsync(TreeId, MakeEntries(("a", [1])));

        Assert.That(sent, Is.EqualTo(new[] { "owner:a", "other:a", "owner:a" }));
    }

    /// <summary>
    /// Each shard has passed the slot on. The batch is not acknowledged, and its retry sends the same
    /// values under the same transaction and stamps.
    /// </summary>
    [Test]
    public async Task A_batch_whose_slot_keeps_moving_is_retried_with_the_same_stamps()
    {
        var stamp = new HybridLogicalClock { WallClockTicks = 5_000, Counter = 3 };
        var sends = new List<(int Shard, Guid Tx, HybridLogicalClock? Stamp)>();
        var isSettled = false;
        TxTerminalAnswer Answer(int shardIndex, Guid tx)
        {
            sends.Add((shardIndex, tx, LatticeOriginalPrepareStampContext.TryGetStamp("a", out var carried) ? carried : null));
            return isSettled
                ? new TxTerminalAnswer { IsStored = true }
                : new TxTerminalAnswer { SlotTargets = new() { [SlotOfA] = shardIndex + 1 } };
        }

        var (grain, state, _, _, shard) = CreateGrain(configureFactory: factory =>
        {
            for (var i = OtherShard; i < OtherShard + 20; i++)
            {
                var index = i;
                var next = CreateOtherShard(out _);
                next.AppendTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyDictionary<string, byte[]>>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
                    .Returns(call => Task.FromResult(Answer(index, call.Arg<Guid>())));
                factory.GetGrain<IShardRootGrain>($"{TreeId}/{index}").Returns(next);
            }
        });
        StubForwards(shard, answer: null);
        shard.GetOriginalPrepareStampsAsync(Arg.Any<Guid>(), Arg.Any<bool>())
            .Returns(_ => Task.FromResult(new Dictionary<string, HybridLogicalClock?> { ["a"] = stamp }));
        shard.AppendTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyDictionary<string, byte[]>>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(call => Task.FromResult(Answer(OtherShard - 1, call.Arg<Guid>())));

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.ExecuteAsync(TreeId, MakeEntries(("a", [1]))));

        Assert.That(sends.Select(s => s.Shard), Is.EqualTo(Enumerable.Range(OtherShard - 1, AtomicWriteGrain.MaxMovedValueRounds + 1)));
        Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Execute), "decided and not acknowledged");

        isSettled = true;
        await grain.ReceiveReminder("atomic-write-keepalive", default);

        Assert.Multiple(() =>
        {
            Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Completed));
            Assert.That(sends, Has.Count.GreaterThan(AtomicWriteGrain.MaxMovedValueRounds + 1));
            Assert.That(sends.Select(s => s.Tx).Distinct().Count(), Is.EqualTo(1));
            Assert.That(sends.Select(s => s.Stamp).Distinct(), Is.EqualTo(new HybridLogicalClock?[] { stamp }));
        });
    }

    /// <summary>
    /// The owner answered the closure and went back to an older build before the commit reached it.
    /// It is sent its values as that build expects. The other shard, which owns none of the keys, is
    /// sent all of them, as when the owner could not say from the start, but none of them twice.
    /// </summary>
    [TestCase(ForwardAnswer.OtherSlotsMoved, "", "a,b")]
    [TestCase(ForwardAnswer.SlotOfAMoves, "a", "b")]
    public async Task An_older_build_met_after_the_owners_were_resolved_is_sent_the_batch_as_before(
        ForwardAnswer answer, string first, string then)
    {
        var other = CreateOtherShard(out var sentToOther);
        var sentToOwner = new List<string>();
        var (grain, state, _, _, shard) = CreateGrain(
            configureFactory: factory => factory.GetGrain<IShardRootGrain>($"{TreeId}/{OtherShard}").Returns(other));
        StubForwards(shard, answer);
        CaptureSentKeys(shard, sentToOwner);
        shard.AppendTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyDictionary<string, byte[]>>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException<TxTerminalAnswer>(ShardBulkLoadCompletionTests.MethodUnknown()));

        await grain.ExecuteAsync(TreeId, MakeEntries(("a", [1]), ("b", [2])));

        Assert.Multiple(() =>
        {
            Assert.That(sentToOwner.SelectMany(s => s.Split(',')), Is.EquivalentTo(new[] { "a", "b" }));
            Assert.That(sentToOther, Is.EqualTo(new[] { first, then }));
            Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Completed));
        });
    }

    /// <summary>
    /// A shard that registers after the first round is sent <c>a</c>, and passes it on to a shard
    /// that was sent only its own key in the first round.
    /// </summary>
    [Test]
    public async Task A_value_that_a_late_shard_passes_on_reaches_a_shard_that_was_already_sent_others()
    {
        var map = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, LatticeConstants.DefaultShardCount);
        var own = Enumerable.Range(0, 1000).Select(i => $"b{i}").First(k => map.Resolve(k) != map.Resolve("a"));
        var receiverIndex = map.Resolve(own);
        var sent = new List<string>();
        var receiver = CreateOtherShard(out _);
        PreparedKeysReadBack.Stub(receiver, () => [own]);
        receiver.GetRawEntriesAsync(Arg.Any<List<string>>())
            .Returns(call => Task.FromResult(call.Arg<List<string>>().Select(_ => (LwwEntry?)null).ToList()));
        StubAnswer(receiver, "receiver", sent, () => new TxTerminalAnswer { IsStored = true });
        var late = CreateOtherShard(out _);
        StubForwards(late, ForwardAnswer.SlotOfAMoves, receiverIndex);
        StubAnswer(late, "late", sent, () => new TxTerminalAnswer { SlotTargets = new() { [SlotOfA] = receiverIndex } });
        var (grain, _, shard, registry) = CreateGrainWithRegistry(configureFactory: factory =>
        {
            factory.GetGrain<IShardRootGrain>($"{TreeId}/{receiverIndex}").Returns(receiver);
            factory.GetGrain<IShardRootGrain>($"{TreeId}/{OtherShard}").Returns(late);
        });
        StubForwards(shard, answer: null);
        CaptureSentKeys(shard, []);
        registry.GetParticipantsAsync(Arg.Any<Guid>()).Returns(_ =>
        {
            StubForwards(shard, ForwardAnswer.SlotOfAMoves);
            return Task.FromResult<IReadOnlyList<int>>([OtherShard]);
        });

        await grain.ExecuteAsync(TreeId, MakeEntries(("a", [1]), (own, [2])));

        Assert.That(sent, Is.EqualTo(new[] { $"receiver:{own}", "late:a", "receiver:a" }));
    }

    private static void StubAnswer(IShardRootGrain shard, string name, List<string> sent, Func<TxTerminalAnswer> answer) =>
        shard.AppendTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyDictionary<string, byte[]>>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                sent.Add($"{name}:{string.Join(',', call.Arg<IReadOnlyDictionary<string, byte[]>>().Keys.Order(StringComparer.Ordinal))}");
                return Task.FromResult(answer());
            });
}
