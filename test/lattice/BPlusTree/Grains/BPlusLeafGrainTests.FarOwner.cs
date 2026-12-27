using System.Text;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7177. A leaf that opens reads the commit of a batch whose key belongs to another leaf since. Leaves handed such a
/// batch from neighbour to neighbour, and gave up after 64. A leaf with more leaves between could never open again.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const string FarTreeId = "far-owner-tree";

    private static string BeginOf(int leaf) => $"k{leaf:D3}";

    private static GrainId ChainLeafId(int leaf) => GrainId.Create("leaf", $"chain-{leaf}");

    private static PendingMutationSnapshot PrepareOf(Guid batch, string key) =>
        new() { TransactionId = batch, Key = key, Value = [7], Timestamp = new() { WallClockTicks = 9000 }, StampIsOriginal = true };

    /// <summary>A chain of leaves, each with one key's range. <paramref name="between"/> can take a call before its leaf does.</summary>
    private static (BPlusLeafGrain[] Leaves, FakePersistentState<LeafNodeState>[] Rows) CreateChain(
        int length, Func<int, IBPlusLeafGrain, IBPlusLeafGrain>? between = null)
    {
        var rows = Enumerable.Range(0, length).Select(i => new FakePersistentState<LeafNodeState>
        {
            State =
            {
                TreeId = FarTreeId, ShardIndex = 0,
                LowKeyInclusive = i == 0 ? null : BeginOf(i), HighKeyExclusive = i == length - 1 ? null : BeginOf(i + 1),
                PrevSibling = i == 0 ? null : ChainLeafId(i - 1), NextSibling = i == length - 1 ? null : ChainLeafId(i + 1),
            },
        }).ToArray();
        var leaves = new BPlusLeafGrain[length];
        for (var i = 0; i < length; i++)
        {
            leaves[i] = CreateGrain(rows[i], $"chain-{i}", configureGrainFactory: factory =>
                factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(call =>
                {
                    var at = int.Parse(call.ArgAt<GrainId>(0).Key.ToString()!["chain-".Length..]);
                    return between?.Invoke(at, leaves[at]) ?? leaves[at];
                }));
        }

        return (leaves, rows);
    }

    [TestCase(1)]
    [TestCase(64)]
    [TestCase(65)]
    [TestCase(120)]
    public async Task A_batch_reaches_its_owner_however_many_leaves_away(int distance)
    {
        var (leaves, _) = CreateChain(distance + 2);
        var batch = Guid.NewGuid();

        await leaves[0].ApplyPreparedReplayCommitAsync(batch, [PrepareOf(batch, BeginOf(distance))], new() { WallClockTicks = 9000 });

        Assert.That(leaves[distance].EntriesForTest.Keys, Is.EqualTo(new[] { BeginOf(distance) }));
        Assert.That(leaves.Where((_, at) => at != distance).SelectMany(static leaf => leaf.EntriesForTest), Is.Empty, "and nobody else has it");
    }

    /// <summary>The owner divides after it was found. It gives the batch to its new leaf itself.</summary>
    [Test]
    public async Task A_batch_reaches_a_leaf_that_took_the_key_from_its_owner_on_the_way()
    {
        const int owner = 70;
        FakePersistentState<LeafNodeState>[] rows = [];
        var found = false;
        var (leaves, states) = CreateChain(owner + 2, (at, leaf) => at != owner || found ? leaf
            : StoryReference.To<IBPlusLeafGrain>(ChainLeafId(at), (method, args) =>
            {
                var answer = method.Invoke(leaf, args);
                if (method.Name == nameof(IBPlusLeafGrain.GetKeyRangeAndNextSiblingAsync))
                {
                    found = true;
                    rows[owner].State.HighKeyExclusive = BeginOf(owner) + "m";
                    rows[owner + 1].State.LowKeyInclusive = BeginOf(owner) + "m";
                }

                return answer;
            }));
        rows = states;
        var (batch, moved) = (Guid.NewGuid(), BeginOf(owner) + "x");

        await leaves[0].ApplyPreparedReplayCommitAsync(batch, [PrepareOf(batch, BeginOf(owner)), PrepareOf(batch, moved)], new() { WallClockTicks = 9000 });

        Assert.That(found, Is.True, "precondition");
        Assert.That(leaves[owner].EntriesForTest.Keys, Is.EqualTo(new[] { BeginOf(owner) }));
        Assert.That(leaves[owner + 1].EntriesForTest.Keys, Is.EqualTo(new[] { moved }));
    }

    [TestCase(3, Description = "a leaf far on names one that was passed")]
    [TestCase(0, Description = "it names the leaf that asks")]
    public void A_chain_that_leads_back_ends_in_an_error(int namesNext)
    {
        var (leaves, rows) = CreateChain(12);
        rows[8].State.NextSibling = ChainLeafId(namesNext);
        var batch = Guid.NewGuid();

        Assert.That(
            () => leaves[0].ApplyPreparedReplayCommitAsync(batch, [PrepareOf(batch, BeginOf(10))], new() { WallClockTicks = 9000 }).WaitAsync(TimeSpan.FromMinutes(1)),
            Throws.InvalidOperationException.With.Message.Contains("#7177"));
    }

    /// <summary>
    /// The first leaf stops while batches are open on it, and the shard grows. When it opens it reads that they have committed.
    /// </summary>
    [Test]
    public Task A_leaf_opens_whose_batches_belong_to_leaves_far_away([Values(1, 40)] int batches) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 4);
        await shard.OpenRootAsync();
        await shard.Root.SetAsync("a", Encoding.UTF8.GetBytes("first"));
        var open = Enumerable.Range(0, batches).Select(number => new StoryBatch(number) { Values = { [$"z{number:D2}"] = Encoding.UTF8.GetBytes($"v{number}") } }).ToArray();
        foreach (var batch in open)
            Assert.That(await shard.PrepareAsync(batch), Is.True, "precondition");
        var first = shard.Leaves.Keys.Single();
        for (var i = 0; i < 280; i++)
            await shard.Root.SetAsync($"m{i:D3}", [1]);
        foreach (var batch in open)
            await shard.DecideAsync(batch, committed: true);
        var last = await shard.Root.GetLeafIdForKeyAsync("z00");
        Assert.That(await DistanceAsync(), Is.GreaterThan(64), "precondition");

        // The coordinator has logged the ends, and the first leaf was told of none.
        shard.LeafOf(first).Crash();
        foreach (var batch in open)
        {
            await shard.Terminals.AppendAsync(new WalRecord
            {
                TreeId = MaterialiserTreeId, ShardIndex = 0, Op = MutationKind.TxCommit, Key = "0", TransactionId = batch.Id,
                Timestamp = new() { WallClockTicks = shard.Clock.GetUtcNow().UtcTicks },
            });
        }

        shard.Calls.Clear();
        await shard.ReopenAsync(shard.LeafOf(first));
        Assert.That(Encoding.UTF8.GetString((await shard.Root.GetAsync("a"))!), Is.EqualTo("first"), "the first leaf has opened");
        var asked = shard.Calls.GetValueOrDefault(nameof(IBPlusLeafGrain.GetKeyRangeAndNextSiblingAsync));
        TestContext.Out.WriteLine($"{shard.Leaves.Count} leaves, asked {asked} times");
        Assert.That(asked, Is.LessThan(shard.Leaves.Count + (3 * batches)), "one way through the chain, and not one for each batch");
        foreach (var batch in open)
        {
            foreach (var (key, value) in batch.Values)
                Assert.That(await shard.Root.GetAsync(key), Is.EqualTo(value), key);
        }

        Assert.That(shard.LeafOf(last!.Value).Grain.EntriesForTest, Does.ContainKey("z00"));

        async Task<int> DistanceAsync()
        {
            var leaves = 0;
            for (GrainId? at = first; at is { } leaf && leaf != last; at = shard.LeafOf(leaf).Row.NextSibling)
                leaves++;
            return leaves;
        }
    });
}
