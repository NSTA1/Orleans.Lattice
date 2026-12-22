using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6959: where a raw read goes for a key the leaf holds no row for. The leaf here is
/// dividing <c>[b, t)</c> at <c>m</c>.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly GrainId MovedPrevious = GrainId.Create("leaf", "moved-previous");
    private static readonly GrainId MovedSibling = GrainId.Create("leaf", "moved-sibling");
    private static readonly GrainId MovedSuccessor = GrainId.Create("leaf", "moved-successor");

    private static async Task<(BPlusLeafGrain Grain, Dictionary<GrainId, IBPlusLeafGrain> Others)> DividingLeafAsync(
        bool chainNamesSibling, params string[] deleted)
    {
        var state = new FakePersistentState<LeafNodeState>();
        state.State.TreeId = "moved-reads";
        var others = new[] { MovedPrevious, MovedSibling, MovedSuccessor }
            .ToDictionary(id => id, _ => Substitute.For<IBPlusLeafGrain>());
        foreach (var (id, leaf) in others)
        {
            leaf.GetRawEntryAsync(Arg.Any<string>()).Returns(call => (LwwEntry?)RowOf(id, call.Arg<string>()));
            leaf.GetRawEntriesAsync(Arg.Any<List<string>>())
                .Returns(call => call.Arg<List<string>>().ConvertAll(k => (LwwEntry?)RowOf(id, k)));
            leaf.GetVisibleRawEntriesAsync(Arg.Any<List<string>>())
                .Returns(call => call.Arg<List<string>>().ConvertAll(k => (LwwEntry?)RowOf(id, k)));
        }

        var grain = CreateGrain(state, leafStubs: others);
        foreach (var key in deleted)
        {
            await grain.SetAsync(key, [1]);
            await grain.DeleteAsync(key);
        }

        state.State.LowKeyInclusive = "b";
        state.State.HighKeyExclusive = "t";
        state.State.PrevSibling = MovedPrevious;
        state.State.OldNextSibling = MovedSuccessor;
        state.State.NextSibling = chainNamesSibling ? MovedSibling : MovedSuccessor;
        state.State.SplitState = SplitState.SplitInProgress;
        state.State.SplitKey = "m";
        state.State.SplitSiblingId = MovedSibling;
        return (grain, others);

        static LwwEntry RowOf(GrainId id, string key) => new(
            key,
            LwwValue<byte[]>.Create(System.Text.Encoding.UTF8.GetBytes(id.Key.ToString()!), new HybridLogicalClock { WallClockTicks = 1 }),
            LatticeMergeMode.LwwRegister);
    }

    private static async Task<string?[]> RawAnswersAsync(BPlusLeafGrain grain, string key)
    {
        var single = await grain.GetRawEntryAsync(key);
        var raw = (await grain.GetRawEntriesAsync([key]))[0];
        var visible = (await grain.GetVisibleRawEntriesAsync([key]))[0];
        return [.. new[] { single, raw, visible }.Select(
            row => row is not { } r ? null : r.IsTombstone ? "tombstone" : System.Text.Encoding.UTF8.GetString(r.Value!))];
    }

    [TestCase("m", "moved-sibling", TestName = "Raw_read_miss_at_the_split_key_is_answered_by_the_sibling")]
    [TestCase("s", "moved-sibling", TestName = "Raw_read_miss_in_the_moved_half_is_answered_by_the_sibling")]
    [TestCase("t", "moved-successor", TestName = "Raw_read_miss_past_the_leafs_range_is_answered_by_its_old_successor")]
    [TestCase("c", null, TestName = "Raw_read_miss_in_the_half_that_stays_is_final")]
    [TestCase("a", null, TestName = "Raw_read_miss_below_the_leafs_range_is_never_passed_left")]
    public async Task Raw_read_miss_while_dividing(string key, string? answeredBy)
    {
        var (grain, _) = await DividingLeafAsync(chainNamesSibling: true);

        Assert.That(await RawAnswersAsync(grain, key), Is.EqualTo(new[] { answeredBy, answeredBy, answeredBy }));
    }

    [Test]
    public async Task Raw_read_miss_before_the_chain_names_the_sibling_never_calls_it()
    {
        var (grain, others) = await DividingLeafAsync(chainNamesSibling: false);

        Assert.That(await RawAnswersAsync(grain, "s"), Is.EqualTo(new string?[] { null, null, null }));
        Assert.That(others[MovedSibling].ReceivedCalls(), Is.Empty, "the sibling is not born yet");
    }

    [Test]
    public async Task Raw_read_of_a_tombstone_in_the_moved_half_is_answered_here()
    {
        var (grain, others) = await DividingLeafAsync(chainNamesSibling: true, deleted: "s");

        Assert.That(await RawAnswersAsync(grain, "s"), Is.EqualTo(new[] { "tombstone", "tombstone", "tombstone" }),
            "a delete that landed here is newer than the copy the sibling took");
        Assert.That(others[MovedSibling].ReceivedCalls(), Is.Empty);
    }
}
