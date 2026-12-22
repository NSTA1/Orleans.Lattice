using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for a shard root's view of the range-delete window (#6941): a leaf's
/// live-advance view is the shard's row refined by the fence's row when, and only when, that
/// row names the open token, and the fence's row is read fresh for every request. The names
/// in brackets are the mutations of <c>spec/wal/WalRangeDeleteWindow.tla</c>.
/// </summary>
[TestFixture]
public sealed class ShardRootRangeDeleteWindowTests
{
    private const string Tree = "rd-window-view";
    private static readonly Guid Token = new("69410000-0000-0000-0000-000000000001");
    private static readonly GrainId Leaf = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
    private static readonly GrainId Fence = GrainId.Create("rdfence", Tree);

    /// <summary>Counts and can hold or fail reads of the fence's row.</summary>
    private sealed class FenceReadStorage(IGrainStorage inner) : IGrainStorage
    {
        public int FenceReads { get; private set; }

        public Func<int, Task>? OnFenceRead { get; set; }

        public async Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            if (stateName == TreeRangeDeleteFenceGrain.StateName)
            {
                FenceReads++;

                // The provider answers from what is stored now, however long the reply takes.
                await inner.ReadStateAsync(stateName, grainId, grainState);
                await (OnFenceRead?.Invoke(FenceReads) ?? Task.CompletedTask);
                return;
            }

            await inner.ReadStateAsync(stateName, grainId, grainState);
        }

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            inner.WriteStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            inner.ClearStateAsync(stateName, grainId, grainState);
    }

    private static ShardRootGrain CreateGrain(IGrainStorage storage)
    {
        var services = new ServiceCollection();
        services.AddKeyedSingleton(LatticeOptions.StorageProviderName, storage);
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("shard", $"{Tree}/0"));
        context.ActivationServices.Returns(services.BuildServiceProvider());
        var fence = Substitute.For<ITreeRangeDeleteFenceGrain, IGrainBase>();
        var fenceContext = Substitute.For<IGrainContext>();
        fenceContext.GrainId.Returns(Fence);
        ((IGrainBase)fence).GrainContext.Returns(fenceContext);
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<ITreeRangeDeleteFenceGrain>(Tree, null).Returns(fence);
        return new ShardRootGrain(
            context,
            new FakePersistentState<ShardRootState>(),
            factory,
            TestOptionsResolver.Create(baseOptions: new LatticeOptions(), shardCount: 1, factory: factory),
            NullLogger<ShardRootGrain>.Instance,
            TestMutationObservers.NoObservers());
    }

    private static Task SeedMarkerAsync(IGrainStorage storage, Action<ShardHandOffState>? also = null) =>
        HandOffMarkerRows.UpdateShardAsync(storage, Tree, 0, m =>
        {
            m.Initialised = true;
            HandOffMarkerCore.Open(m, TreeRangeDeleteFenceGrain.MarkerToken(Token), null, null);
            also?.Invoke(m);
            return true;
        });

    private static async Task SeedFenceAsync(IGrainStorage storage, Guid windowToken, Action<TreeRangeDeleteWindow> window)
    {
        var row = new GrainState<TreeRangeDeleteFenceState>(new TreeRangeDeleteFenceState());
        await storage.ReadStateAsync(TreeRangeDeleteFenceGrain.StateName, Fence, row);
        var state = row.State ?? new TreeRangeDeleteFenceState();
        state.Window ??= new TreeRangeDeleteWindow { IntentId = windowToken };
        window(state.Window);
        row.State = state;
        await storage.WriteStateAsync(TreeRangeDeleteFenceGrain.StateName, Fence, row);
    }

    private static void OpenDelete(TreeRangeDeleteWindow window, string token, string low, string high) =>
        HandOffMarkerCore.Open(window, token, low, high);

    [Test]
    public async Task A_leaf_an_open_delete_overlaps_is_held_and_a_disjoint_one_is_not()
    {
        // [ViewIgnoresWindow]
        var storage = new EnumerableMemoryGrainStorage();
        await SeedMarkerAsync(storage);
        await SeedFenceAsync(storage, Token, w => OpenDelete(w, "rd:d1", "c", "f"));
        var grain = CreateGrain(storage);

        var overlapping = await grain.GetLiveAdvanceViewAsync(Leaf, "e", "h");
        var disjoint = await grain.GetLiveAdvanceViewAsync(Leaf, "f", "h");

        Assert.Multiple(() =>
        {
            Assert.That(overlapping.Initialised, Is.True);
            Assert.That(overlapping.HeldOpen, Is.True);
            Assert.That(disjoint.HeldOpen, Is.False, "the token itself no longer holds a leaf once the row refines it");
        });
    }

    [Test]
    public async Task The_heads_a_leaf_owes_are_the_maximum_of_both_rows_over_its_own_range()
    {
        var storage = new EnumerableMemoryGrainStorage();
        await SeedMarkerAsync(storage, m => HandOffMarkerCore.Close(m, "migrate:x", [5, 9], "a", "m"));
        await SeedFenceAsync(storage, Token, w =>
        {
            HandOffMarkerCore.Close(w, "rd:d1", [7, 3], "a", "f");
            HandOffMarkerCore.Close(w, "rd:d2", [100, 100], "x", "z");
            w.CompactedHeads = [2, 2];
        });
        var grain = CreateGrain(storage);

        var both = await grain.GetLiveAdvanceViewAsync(Leaf, "b", "c");
        var shardOnly = await grain.GetLiveAdvanceViewAsync(Leaf, "g", "h");
        var neither = await grain.GetLiveAdvanceViewAsync(Leaf, "n", "o");

        Assert.Multiple(() =>
        {
            Assert.That(both.CloseHeads, Is.EqualTo(new long[] { 7, 9 }));
            Assert.That(shardOnly.CloseHeads, Is.EqualTo(new long[] { 5, 9 }));
            Assert.That(neither.CloseHeads, Is.EqualTo(new long[] { 2, 2 }), "only the compacted heads bind every leaf");
        });
    }

    [Test]
    public async Task A_row_that_does_not_name_the_open_token_leaves_it_holding_every_leaf()
    {
        // [RefineUnderUnnamedToken]
        var storage = new EnumerableMemoryGrainStorage();
        await SeedMarkerAsync(storage);
        var grain = CreateGrain(storage);
        var absent = await grain.GetLiveAdvanceViewAsync(Leaf, "x", "z");
        await SeedFenceAsync(storage, Guid.NewGuid(), w => OpenDelete(w, "rd:d1", "a", "b"));

        var otherToken = await grain.GetLiveAdvanceViewAsync(Leaf, "x", "z");

        Assert.Multiple(() =>
        {
            Assert.That(absent.HeldOpen, Is.True, "no fence row");
            Assert.That(otherToken.HeldOpen, Is.True, "a window exists, but it is another token's");
        });
    }

    [Test]
    public async Task A_fence_row_that_cannot_be_read_leaves_the_token_holding_every_leaf()
    {
        var inner = new EnumerableMemoryGrainStorage();
        await SeedMarkerAsync(inner);
        await SeedFenceAsync(inner, Token, w => OpenDelete(w, "rd:d1", "a", "b"));
        var storage = new FenceReadStorage(inner) { OnFenceRead = n => n == 1 ? throw new TimeoutException() : Task.CompletedTask };
        var grain = CreateGrain(storage);

        var unreadable = await grain.GetLiveAdvanceViewAsync(Leaf, "x", "z");
        var next = await grain.GetLiveAdvanceViewAsync(Leaf, "x", "z");

        Assert.Multiple(() =>
        {
            Assert.That(unreadable.HeldOpen, Is.True);
            Assert.That(next.HeldOpen, Is.False, "the failure is not remembered");
        });
    }

    [Test]
    public async Task A_request_never_joins_a_fence_read_that_has_started_and_later_ones_share_the_next()
    {
        // [ReadJoinsStartedFenceRead]
        var inner = new EnumerableMemoryGrainStorage();
        await SeedMarkerAsync(inner);
        await SeedFenceAsync(inner, Token, w => OpenDelete(w, "rd:d1", "a", "b"));
        var firstRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var storage = new FenceReadStorage(inner) { OnFenceRead = n => n == 1 ? firstRead.Task : Task.CompletedTask };
        var grain = CreateGrain(storage);

        var first = grain.GetLiveAdvanceViewAsync(Leaf, "x", "z");
        await SeedFenceAsync(inner, Token, w => OpenDelete(w, "rd:d2", "x", "z"));
        var second = grain.GetLiveAdvanceViewAsync(Leaf, "x", "z");
        var third = grain.GetLiveAdvanceViewAsync(Leaf, "y", "z");
        firstRead.SetResult();

        Assert.Multiple(async () =>
        {
            Assert.That((await first).HeldOpen, Is.False, "precondition: the first read predates the second delete");
            Assert.That((await second).HeldOpen, Is.True, "a request made after the delete was recorded sees it");
            Assert.That((await third).HeldOpen, Is.True);
            Assert.That(storage.FenceReads, Is.EqualTo(2), "the two later requests shared one read");
        });
    }

    [Test]
    public async Task A_marker_with_no_window_token_costs_no_read_of_the_fences_row()
    {
        var inner = new EnumerableMemoryGrainStorage();
        await HandOffMarkerRows.UpdateShardAsync(inner, Tree, 0, m => HandOffMarkerCore.Open(m, "rd:own", "a", "b"));
        var storage = new FenceReadStorage(inner);
        var grain = CreateGrain(storage);

        var view = await grain.GetLiveAdvanceViewAsync(Leaf, "a", "b");

        Assert.Multiple(() =>
        {
            Assert.That(view.HeldOpen, Is.True);
            Assert.That(storage.FenceReads, Is.Zero);
        });
    }

    [Test]
    public async Task A_bulk_switch_during_a_window_keeps_its_close_heads_apart_from_the_windows()
    {
        var storage = new EnumerableMemoryGrainStorage();
        await SeedMarkerAsync(storage, m =>
        {
            HandOffMarkerCore.Close(m, ShardRootGrain.BulkHandOffToken("run"), [50], "a", null);
            m.CompactedBulkHeads = [40];
        });
        await SeedFenceAsync(storage, Token, w => HandOffMarkerCore.Close(w, "rd:d1", [7], "a", "f"));
        var grain = CreateGrain(storage);

        var view = await grain.GetLiveAdvanceViewAsync(Leaf, "b", "c");

        Assert.Multiple(() =>
        {
            Assert.That(view.BulkSeparated, Is.True);
            Assert.That(view.CloseHeads, Is.EqualTo(new long[] { 50 }));
            Assert.That(view.NonBulkCloseHeads, Is.EqualTo(new long[] { 7 }), "a leaf with its own bulk birth close still owes the window's");
        });
    }
}
