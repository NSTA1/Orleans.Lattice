using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A cache does not ask its leaf while the leaf's published revision stands still. Orleans stops waiting for an
/// opening or a shutdown that runs over its time, and the leaf can then live on another silo. What is left of it
/// here must not publish a revision, or the cache would answer from its old picture.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <param name="late">Whether Orleans gives up only once the leaf has done its part.</param>
    [Test]
    public async Task Cache_asks_the_leaf_that_lives_elsewhere_after_an_opening_here_was_given_up([Values] bool late)
    {
        var givenUp = CreateGrain(replicaId: $"given-up-{Guid.NewGuid():N}");
        var id = ((IGrainBase)givenUp).GrainContext.GrainId;
        using var limit = new CancellationTokenSource();
        if (!late)
            limit.Cancel();
        await ((IGrainBase)givenUp).OnActivateAsync(limit.Token);
        limit.Cancel();
        await AssertAsksAsync(id);

        // What is left of it goes on, and counts.
        await givenUp.SetAsync("other", [1]);
        await AssertAsksAsync(id);
    }

    [Test]
    public async Task A_late_shutdown_does_not_take_out_the_revision_of_the_leaf_that_has_opened_here_since()
    {
        var name = $"again-{Guid.NewGuid():N}";
        var leaving = CreateGrain(replicaId: name);
        await ((IGrainBase)leaving).OnActivateAsync(CancellationToken.None);
        await ((IGrainBase)leaving).OnDeactivateAsync(new(DeactivationReasonCode.ApplicationRequested, "test"), CancellationToken.None);
        var opened = CreateGrain(replicaId: name);
        var id = ((IGrainBase)opened).GrainContext.GrainId;
        await ((IGrainBase)opened).OnActivateAsync(CancellationToken.None);
        await opened.ReplayBarrierForTest!;
        Assert.That(BPlusLeafGrain.TryGetLeafRevision(LeafRevisionTables.Of(), id, out var revision), Is.True, "precondition: the new one publishes its revision");

        await leaving.SetAsync("other", [1]);
        await ((IGrainBase)leaving).OnDeactivateAsync(new(DeactivationReasonCode.ApplicationRequested, "test"), CancellationToken.None);

        Assert.That(BPlusLeafGrain.TryGetLeafRevision(LeafRevisionTables.Of(), id, out var after), Is.True, "the new one's revision was taken out");
        Assert.That(after, Is.EqualTo(revision), "the one that has gone counted for the new one");
    }

    [Test]
    public async Task Cache_asks_the_leaf_that_lives_elsewhere_while_the_one_here_still_shuts_down()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var leaving = CreateGrain(state, $"leaving-{Guid.NewGuid():N}");
        var id = ((IGrainBase)leaving).GrainContext.GrainId;
        await ((IGrainBase)leaving).OnActivateAsync(CancellationToken.None);
        await leaving.SetAsync("other", [1]);
        Assert.That(BPlusLeafGrain.TryGetLeafRevision(LeafRevisionTables.Of(), id, out _), Is.True, "precondition: the leaf publishes its revision");

        var stillPublished = 0;
        state.OnStateAccess = () => stillPublished += BPlusLeafGrain.TryGetLeafRevision(LeafRevisionTables.Of(), id, out _) ? 1 : 0;
        await ((IGrainBase)leaving).OnDeactivateAsync(new(DeactivationReasonCode.ApplicationRequested, "test"), CancellationToken.None);

        Assert.That(stillPublished, Is.Zero, "the revision was still published while the shutdown worked on");
        await AssertAsksAsync(id);
    }

    [Test]
    public async Task A_new_activation_counts_in_a_revision_of_its_own()
    {
        var name = $"two-{Guid.NewGuid():N}";
        var older = CreateGrain(replicaId: name);
        var id = ((IGrainBase)older).GrainContext.GrainId;
        await ((IGrainBase)older).OnActivateAsync(CancellationToken.None);
        await older.SetAsync("other", [1]);
        BPlusLeafGrain.TryGetLeafRevision(LeafRevisionTables.Of(), id, out var before);

        var newer = CreateGrain(replicaId: name);
        await ((IGrainBase)newer).OnActivateAsync(CancellationToken.None);
        await newer.ReplayBarrierForTest!;
        BPlusLeafGrain.TryGetLeafRevision(LeafRevisionTables.Of(), id, out var opened);
        await older.SetAsync("other", [2]);

        Assert.That(opened, Is.GreaterThan(before), "the number of the older one can come again");
        Assert.That(BPlusLeafGrain.TryGetLeafRevision(LeafRevisionTables.Of(), id, out var after) && after == opened, Is.True, "the older one counts for the new one");
    }

    private static async Task AssertAsksAsync(GrainId id)
    {
        var (elsewhere, rows) = LeafElsewhere();
        var cache = CacheBefore(id, elsewhere);
        Assert.That(await cache.GetAsync("key"), Is.Null, "precondition: there is no such row yet");

        rows["key"] = LwwValue<byte[]>.Create([1], HybridLogicalClock.Tick(HybridLogicalClock.Zero));
        Assert.That(await cache.GetAsync("key"), Is.Not.Null, "the cache did not ask the leaf again");
    }

    /// <summary>A leaf on another silo, and its rows.</summary>
    private static (IBPlusLeafGrain Leaf, Dictionary<string, LwwValue<byte[]>> Rows) LeafElsewhere()
    {
        var leaf = Substitute.For<IBPlusLeafGrain>();
        leaf.GetTreeIdAsync().Returns("tree");
        var rows = new Dictionary<string, LwwValue<byte[]>>();
        var sequence = 0;
        leaf.GetCacheRefreshAsync(Arg.Any<LeafDeliveryCursor>()).Returns(_ => (new List<string>(), new StateDelta
        {
            Entries = new(rows),
            Version = new(),
            DeliveryCursor = new() { Epoch = 7, Sequence = ++sequence },
        }));
        return (leaf, rows);
    }
}
