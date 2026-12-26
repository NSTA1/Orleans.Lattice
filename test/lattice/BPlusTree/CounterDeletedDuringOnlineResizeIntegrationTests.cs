using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A counter that is deleted while an online resize copies its tree (issue #7138). The new copy already holds a
/// batch's change of the counter when it gets the counter's row, joins the two, and gets the delete after that.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class CounterDeletedDuringOnlineResizeIntegrationTests
{
    private const string Key = "k-1";

    private static readonly ConcurrentDictionary<string, LatticeMergeMode> DeclaredTrees = new(StringComparer.Ordinal);

    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        Hold.ReleaseAll();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void ReleaseHolds() => Hold.ReleaseAll();

    public enum Deletes
    {
        /// <summary>A range delete that a peer sent.</summary>
        PeersRange,

        /// <summary>A delete that a peer sent.</summary>
        PeersSingle,

        /// <summary>A delete in an atomic batch.</summary>
        InABatch,

        /// <summary>A range delete of a client, which only a tree takes that declares no kind.</summary>
        Range,
    }

    [Test]
    public async Task A_counter_deleted_during_an_online_resize_stays_deleted([Values] Deletes delete, [Values] bool countsAgain)
    {
        var id = $"resized-counter-{Guid.NewGuid():N}";
        if (delete != Deletes.Range)
            DeclaredTrees[id] = LatticeMergeMode.GCounter;
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 8 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        await tree.GCounter(Key).IncrementAsync("before", 8);

        // The copy has read the counter, and its row is on the way.
        var page = Hold.Arm(id, fromSnapshot: true);
        var resize = _cluster.GrainFactory.GetGrain<ITreeResizeGrain>(id);
        await resize.ResizeAsync(16, 64);
        var pass = resize.RunResizePassAsync();
        await page.Reached.Task.WaitAsync(TimeSpan.FromSeconds(30));

        // The copy gets a batch's change first, and folds it at a stamp of its own.
        var staged = await tree.GCounter(Key).StageIncrementAsync("batch", 2);
        Assert.That(await _cluster.GrainFactory.BeginAtomicWrite($"add-{id}").ForTree(id).Set(staged).CommitAsync(),
            Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
        Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(10), "precondition");

        // The counter is deleted, and the copy hears of it only after the row has arrived there.
        var tombstones = Hold.Arm(id, fromSnapshot: false);
        var deleting = DeleteAsync(id, delete);
        await tombstones.Reached.Task.WaitAsync(TimeSpan.FromSeconds(30));
        page.Release.TrySetResult();
        await page.Done.Task.WaitAsync(TimeSpan.FromSeconds(30));
        tombstones.Release.TrySetResult();
        await deleting;
        if (countsAgain)
            await tree.GCounter(Key).IncrementAsync("after", 5);

        var expected = countsAgain ? 5 : 0;
        Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(expected), "precondition: the old copy has it right");

        await pass;
        Assert.That((await _cluster.GrainFactory.GetLatticeRegistry().GetEntryAsync(id))?.PhysicalTreeId, Is.Not.Null.And.Not.EqualTo(id), "precondition: the tree has switched");
        await tree.GetRoutingAsync(forceRefresh: true);
        Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(expected));

        // Undoing the resize copies no rows: the old copy is used again as it was. An increase that came after the
        // switch goes with the new copy.
        await resize.UndoResizeAsync();
        await tree.GetRoutingAsync(forceRefresh: true);
        Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(expected).Or.Zero, "after the undo");
    }

    private async Task DeleteAsync(string id, Deletes delete)
    {
        var now = new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.UtcTicks };
        var apply = _cluster.GrainFactory.GetGrain<IReplicationApplyGrain>(id);
        switch (delete)
        {
            case Deletes.PeersRange:
                await apply.ApplyDeleteRangeAsync("k", "l", now, "peer", sourceVectorClock: null);
                break;
            case Deletes.PeersSingle:
                await apply.ApplyDeleteAsync(Key, now, "peer", sourceVectorClock: null);
                break;
            case Deletes.Range:
                await _cluster.GrainFactory.GetGrain<ILattice>(id).DeleteRangeAsync("k", "l");
                break;
            default:
                await _cluster.GrainFactory.BeginAtomicWrite($"delete-{id}").ForTree(id).Delete(Key).CommitAsync();
                break;
        }
    }

    /// <summary>One held call to the new copy: the copied rows, or the first call that tells it of the delete.</summary>
    private sealed class Hold(string tree, bool fromSnapshot)
    {
        private static readonly ConcurrentDictionary<Hold, bool> Armed = new();

        internal TaskCompletionSource Reached { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static Hold Arm(string tree, bool fromSnapshot)
        {
            var hold = new Hold(tree, fromSnapshot);
            Armed[hold] = true;
            return hold;
        }

        internal static void ReleaseAll()
        {
            foreach (var hold in Armed.Keys)
                hold.Release.TrySetResult();
            Armed.Clear();
        }

        internal static Hold? Take(IOutgoingGrainCallContext call)
        {
            if (Armed.IsEmpty || call.SourceId is not { } source || !call.TargetId.Type.ToString()!.Contains("shardroot", StringComparison.OrdinalIgnoreCase))
                return null;
            foreach (var hold in Armed.Keys)
            {
                if (hold.Matches(call, source) && Armed.TryRemove(hold, out _))
                    return hold;
            }

            return null;
        }

        private bool Matches(IOutgoingGrainCallContext call, GrainId source)
        {
            if (!call.TargetId.Key.ToString()!.StartsWith($"{tree}/resized/", StringComparison.Ordinal))
                return false;
            var isSnapshot = source.Type.ToString()!.Contains("snapshot", StringComparison.OrdinalIgnoreCase);
            if (fromSnapshot)
                return isSnapshot && call.InterfaceMethod?.Name == nameof(IShardRootGrain.MergeManyAsync);
            return !isSnapshot && call.InterfaceMethod?.Name switch
            {
                nameof(IShardRootGrain.MergeManyAsync) => call.Request.GetArgument(0) is Dictionary<string, LwwValue<byte[]>> rows && rows.Values.Any(static row => row.IsTombstone),
                nameof(IShardRootGrain.AppendTxTerminalAsync) => true,
                _ => false,
            };
        }
    }

    private sealed class HoldFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var hold = Hold.Take(context);
            if (hold is null)
            {
                await context.Invoke();
                return;
            }

            hold.Reached.TrySetResult();
            await hold.Release.Task;
            await context.Invoke();
            hold.Done.TrySetResult();
        }
    }

    private sealed class DeclaredModes : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => DeclaredTrees.TryGetValue(treeId, out var mode) ? mode : null;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, DeclaredModes>();
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<HoldFilter>();
        }
    }
}