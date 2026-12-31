using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7002: a shard that is giving a key away says in its answer to a commit when it has a newer row for the
/// key, so that the shard that receives the key is not sent the batch's value.
/// </summary>
[TestFixture]
public sealed class ShardRootGrainReplacedKeysTests
{
    private const string TreeId = "replaced-keys";
    private const int VirtualShards = LatticeConstants.DefaultVirtualShardCount;
    private static readonly HybridLogicalClock Prepared = new() { WallClockTicks = 1_000, Counter = 2 };

    /// <summary>What the leaf holds for the key once it has applied the commit.</summary>
    public enum Held
    {
        TheBatchsValue,
        LaterValue,
        LaterDelete,
        LaterValueOfACounter,
        LaterDeleteOfACounter,
        LaterUnmarkedValueInACounterTree,
        CounterOnALaterDelete,
        CounterOnAnOlderDelete,
        Nothing,
    }

    private static (ShardRootGrain Shard, IBPlusLeafGrain Leaf) Create(Held held, bool isMoving)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("shard", $"{TreeId}/0"));
        var modes = Substitute.For<ILatticeMergeModeResolver>();
        modes.Resolve(TreeId).Returns(held is Held.LaterUnmarkedValueInACounterTree ? LatticeMergeMode.GCounter : null);
        context.ActivationServices.GetService(typeof(ILatticeMergeModeResolver)).Returns(modes);

        var leafId = GrainId.Create("leaf", "replaced-keys-leaf");
        var state = new FakePersistentState<ShardRootState> { State = { RootNodeId = leafId, RootIsLeaf = true } };
        if (isMoving)
        {
            state.State.MovedAwaySlots[ShardMap.GetVirtualSlot("a", VirtualShards)] = 1;
            state.State.MovedAwayVirtualShardCount = VirtualShards;
        }

        var later = Prepared with { Counter = Prepared.Counter + 1 };
        LwwEntry? RowOf(string key) => held switch
        {
            Held.Nothing => null,
            Held.TheBatchsValue => new LwwEntry(key, LwwValue<byte[]>.Create([1], Prepared)),
            Held.LaterDelete => new LwwEntry(key, LwwValue<byte[]>.Tombstone(later)),
            Held.LaterDeleteOfACounter => new LwwEntry(key, LwwValue<byte[]>.Tombstone(later), LatticeMergeMode.GCounter),
            Held.CounterOnALaterDelete => new LwwEntry(key, LwwValue<byte[]>.Create([2], later), LatticeMergeMode.GCounter) { DeletedUpTo = later },
            Held.CounterOnAnOlderDelete => new LwwEntry(key, LwwValue<byte[]>.Create([2], later), LatticeMergeMode.GCounter) { DeletedUpTo = Prepared with { Counter = 1 } },
            Held.LaterValueOfACounter => new LwwEntry(key, LwwValue<byte[]>.Create([2], later), LatticeMergeMode.GCounter),
            _ => new LwwEntry(key, LwwValue<byte[]>.Create([2], later)),
        };
        var leaf = LeafSubstituteCombinedCalls.CreateComposed();
        leaf.GetRawEntriesAsync(Arg.Any<List<string>>()).Returns(call => Task.FromResult(call.Arg<List<string>>().Select(RowOf).ToList()));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IBPlusLeafGrain>(leafId).Returns(leaf);

        return (new ShardRootGrain(context, state, factory,
            TestOptionsResolver.Create(baseOptions: new LatticeOptions(), shardCount: 1, factory: factory),
            NullLogger<ShardRootGrain>.Instance, TestMutationObservers.NoObservers()), leaf);
    }

    private static async Task<TxTerminalAnswer> CommitAsync(ShardRootGrain shard, bool withStamps = true)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        using var stamps = LatticeOriginalPrepareStampContext.With(withStamps ? new() { ["a"] = Prepared, ["b"] = Prepared } : null);
        return await shard.AppendTxTerminalAsync(Guid.NewGuid(), new Dictionary<string, byte[]> { ["a"] = [1], ["b"] = [1] }, VirtualShards);
    }

    /// <remarks>
    /// A live counter is not reported: it can have taken the batch's change in after the move copied it, and its stamp
    /// does not show that.
    /// </remarks>
    [TestCase(Held.TheBatchsValue, false)]
    [TestCase(Held.LaterValue, true)]
    [TestCase(Held.LaterDelete, true)]
    [TestCase(Held.LaterValueOfACounter, false)]
    [TestCase(Held.LaterDeleteOfACounter, true)]
    [TestCase(Held.LaterUnmarkedValueInACounterTree, false)]
    [TestCase(Held.CounterOnALaterDelete, true)]
    [TestCase(Held.CounterOnAnOlderDelete, false)]
    [TestCase(Held.Nothing, false)]
    public async Task Shard_that_gives_a_key_away_reports_a_newer_row_of_it(Held held, bool isReported)
    {
        var (shard, _) = Create(held, isMoving: true);

        var answer = await CommitAsync(shard);

        Assert.That(answer.SlotTargets, Has.Count.EqualTo(1), "precondition: only the slot of a moves");
        Assert.That(answer.ReplacedKeys, isReported ? Is.EqualTo(new[] { "a" }) : Is.Null);
    }

    /// <summary>The batch's own change was added to the counter that stands on the delete, so it is not reported.</summary>
    [Test]
    public async Task Shard_does_not_report_a_change_on_a_later_delete()
    {
        var (shard, _) = Create(Held.CounterOnALaterDelete, isMoving: true);
        using var changes = LatticeTerminalChangeContext.With(new() { ["a"] = ([1], LatticeMergeMode.GCounter) });

        var answer = await CommitAsync(shard);

        Assert.That(answer.ReplacedKeys, Is.Null.Or.Empty);
    }

    [Test]
    public async Task Shard_does_not_look_at_rows_when_it_keeps_the_keys_or_was_sent_no_stamps([Values] bool isMoving)
    {
        var (shard, leaf) = Create(Held.LaterDelete, isMoving);

        var answer = await CommitAsync(shard, withStamps: !isMoving);

        Assert.That(answer.ReplacedKeys, Is.Null);
        await leaf.DidNotReceive().GetRawEntriesAsync(Arg.Any<List<string>>());
    }
}
