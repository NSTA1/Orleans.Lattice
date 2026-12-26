using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6991: which of a committed batch's values each shard is sent. A shard that owns none of
/// the keys gets only those it is about to own.
/// </summary>
public partial class AtomicWriteGrainTests
{
    private const int OtherShard = 99;

    /// <summary>What the shard that owns the batch's keys says about <see cref="OtherShard"/>.</summary>
    public enum ForwardAnswer
    {
        /// <summary>It gave the other shard slots that hold none of the batch's keys.</summary>
        OtherSlotsMoved,

        /// <summary>It is moving the slot of <c>a</c> to the other shard.</summary>
        SlotOfAMoves,

        /// <summary>Its records count slots differently.</summary>
        CannotSay,

        /// <summary>It runs a build that does not know the question.</summary>
        OlderBuild,
    }

    [TestCase(ForwardAnswer.OtherSlotsMoved, "")]
    [TestCase(ForwardAnswer.SlotOfAMoves, "a")]
    [TestCase(ForwardAnswer.CannotSay, "a,b")]
    [TestCase(ForwardAnswer.OlderBuild, "a,b")]
    public async Task A_shard_that_owns_no_key_of_the_batch_is_sent_only_what_it_is_about_to_own(ForwardAnswer answer, string expected)
    {
        var other = CreateOtherShard(out var sent);
        var (grain, state, _, _, shard) = CreateGrain(
            configureFactory: factory => factory.GetGrain<IShardRootGrain>($"{TreeId}/{OtherShard}").Returns(other));
        StubForwards(shard, answer);
        CaptureSentKeys(shard, []);

        await grain.ExecuteAsync(TreeId, MakeEntries(("a", [1]), ("b", [2])));

        Assert.That(state.State.TouchedShards, Does.Contain(OtherShard));
        Assert.That(sent, Is.EqualTo(new[] { expected }), "one terminal, with these keys' values");
    }

    [Test]
    public async Task A_shard_that_registers_late_is_sent_what_it_is_about_to_own()
    {
        var (grain, _, shard, registry) = CreateGrainWithRegistry();
        registry.GetParticipantsAsync(Arg.Any<Guid>()).Returns(_ =>
        {
            // The move begins after the first fan-out.
            StubForwards(shard, ForwardAnswer.SlotOfAMoves);
            return Task.FromResult<IReadOnlyList<int>>([OtherShard]);
        });
        StubForwards(shard, answer: null);
        var sent = new List<string>();
        CaptureSentKeys(shard, sent);

        await grain.ExecuteAsync(TreeId, MakeEntries(("a", [1]), ("b", [2])));

        Assert.That(sent[^1], Is.EqualTo("a"));
    }

    [Test]
    public async Task A_shard_with_keys_of_its_own_is_also_sent_what_it_is_about_to_own()
    {
        var map = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, LatticeConstants.DefaultShardCount);
        var own = Enumerable.Range(0, 1000).Select(i => $"b{i}").First(k => map.Resolve(k) != map.Resolve("a"));
        var receiver = CreateOtherShard(out var sent);
        var (grain, _, _, _, shard) = CreateGrain(
            configureFactory: factory => factory.GetGrain<IShardRootGrain>($"{TreeId}/{map.Resolve(own)}").Returns(receiver));
        PreparedKeysReadBack.Stub(receiver, () => [own]);
        receiver.GetRawEntriesAsync(Arg.Any<List<string>>())
            .Returns(call => Task.FromResult(call.Arg<List<string>>().Select(_ => (LwwEntry?)null).ToList()));
        StubForwards(shard, ForwardAnswer.SlotOfAMoves, map.Resolve(own));
        CaptureSentKeys(shard, []);

        await grain.ExecuteAsync(TreeId, MakeEntries(("a", [1]), (own, [2])));

        Assert.That(sent, Is.EqualTo(new[] { $"a,{own}" }));
    }

    private static IShardRootGrain CreateOtherShard(out List<string> sent)
    {
        var other = Substitute.For<IShardRootGrain>();
        other.GetSplitForwardSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(Task.FromResult<SplitForwardReport?>(new SplitForwardReport { Targets = [] }));
        other.GetOriginalPrepareStampsAsync(Arg.Any<Guid>(), Arg.Any<bool>())
            .Returns(_ => Task.FromResult(new Dictionary<string, HybridLogicalClock?>()));
        CaptureSentKeys(other, sent = []);
        return other;
    }

    private static void CaptureSentKeys(IShardRootGrain shard, List<string> sent)
    {
        shard.AppendTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyDictionary<string, byte[]>>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                lock (sent) sent.Add(string.Join(',', call.Arg<IReadOnlyDictionary<string, byte[]>>().Keys.Order(StringComparer.Ordinal)));
                return Task.FromResult(new TxTerminalAnswer { IsStored = true });
            });
        shard.AppendTxTerminalAsync(Arg.Any<Guid>(), true, Arg.Any<IReadOnlyDictionary<string, byte[]>?>(), Arg.Any<CancellationToken>(), Arg.Any<bool>())
            .Returns(call =>
            {
                var values = (IReadOnlyDictionary<string, byte[]>?)call[2];
                lock (sent) sent.Add(string.Join(',', (values?.Keys ?? []).Order(StringComparer.Ordinal)));
                return Task.FromResult<WalRecord?>(null);
            });
    }

    private static void StubForwards(IShardRootGrain shard, ForwardAnswer? answer, int target = OtherShard)
    {
        List<int> targets = answer is null ? [] : [target];
        shard.GetSplitForwardTargetsAsync().Returns(_ => Task.FromResult(new List<int>(targets)));
        var slotOfA = ShardMap.GetVirtualSlot("a", LatticeConstants.DefaultVirtualShardCount);
        shard.GetSplitForwardSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns(_ => answer switch
        {
            ForwardAnswer.CannotSay => Task.FromResult<SplitForwardReport?>(null),
            ForwardAnswer.OlderBuild => Task.FromException<SplitForwardReport?>(ShardBulkLoadCompletionTests.MethodUnknown()),
            _ => Task.FromResult<SplitForwardReport?>(new SplitForwardReport
            {
                Targets = [.. targets],
                SlotTargets = answer == ForwardAnswer.SlotOfAMoves ? new() { [slotOfA] = target } : null,
            }),
        });
    }
}
