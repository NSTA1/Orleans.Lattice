using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A walk that meets a leaf while a write divides it (#6968). The leaf then declares its old
/// upper bound although rows below it have moved to a new sibling, so a walk that stops there
/// and resumes from that bound, or takes the leaf's higher keys for the end of its range, skips
/// those rows: a resize or a merge loses them, and a range delete leaves them alive.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed partial class BoundedWalkDuringDivisionIntegrationTests
{
    private const int LeafKeys = 8;
    private const string UnboundedPages = "divide-unbounded-pages";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(25);
    private static readonly byte[] Large = new byte[40 * 1024];

    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => DivisionHook.Disarm();

    [Test]
    public async Task A_resize_that_stops_on_a_dividing_leaf_copies_every_row()
    {
        var (tree, id, keys) = await CreateAsync($"divide-resize-{Guid.NewGuid():N}");
        DivisionHook.HoldFirstCallOf<TreeSnapshotGrain>(nameof(IBPlusLeafGrain.GetLiveRawEntriesAndNextSiblingAsync));
        var resize = _cluster.Client.GetGrain<ITreeResizeGrain>(id);
        await resize.ResizeAsync(64, 64);
        await DivisionHook.WalkHeld.WaitAsync(Limit);

        var write = await DivideAsync(tree);
        DivisionHook.ReleaseWalk();
        await UntilAsync(() => resize.IsIdleAsync(), TimeSpan.FromSeconds(10));
        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);
        await UntilAsync(() => resize.IsIdleAsync(), Limit);
        Assert.That(await resize.IsIdleAsync(), Is.True, "precondition: the resize completed");

        Assert.That(await MissingAsync(tree, keys), Is.Empty, "acknowledged rows are gone from the resized tree");
    }

    [Test]
    public async Task A_merge_that_stops_on_a_dividing_leaf_copies_every_row()
    {
        var (source, sourceId, keys) = await CreateAsync($"divide-merge-{Guid.NewGuid():N}");
        var target = await RegisterAsync($"divide-merged-{Guid.NewGuid():N}");
        await target.SetAsync("z", [1]);
        DivisionHook.HoldFirstCallOf<TreeMergeGrain>(nameof(IBPlusLeafGrain.GetDeltaSinceAndNextSiblingAsync));
        var merging = target.MergeAsync(sourceId);
        await DivisionHook.WalkHeld.WaitAsync(Limit);

        var write = await DivideAsync(source);
        DivisionHook.ReleaseWalk();
        await UntilAsync(async () => merging.IsCompleted && await target.IsMergeCompleteAsync(), TimeSpan.FromSeconds(10));
        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);
        await merging.WaitAsync(Limit);
        await UntilAsync(() => target.IsMergeCompleteAsync(), Limit);

        Assert.That(await MissingAsync(target, keys), Is.Empty, "acknowledged rows never reached the target");
    }

    [Test]
    public async Task A_range_delete_page_that_ends_on_a_dividing_leaf_leaves_no_key_alive()
    {
        var (tree, _, keys) = await CreateAsync($"divide-delete-{Guid.NewGuid():N}");
        var write = await DivideAsync(tree);

        var delete = tree.DeleteRangeAsync("k-000", "k-999");
        await UntilAsync(() => Task.FromResult(delete.IsCompleted), TimeSpan.FromSeconds(10));
        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);
        await delete.WaitAsync(Limit);

        Assert.That(await PresentAsync(tree, keys), Is.Empty, "acknowledged, yet older keys are alive");
    }

    [Test]
    public async Task A_range_delete_that_meets_a_partly_moved_leaf_goes_on_to_its_new_sibling()
    {
        // The rows are large, so they move in several batches, the lowest first. The hold is
        // once an older key has moved, when the old leaf still has keys above the deleted range.
        var (tree, _, keys) = await CreateAsync(UnboundedPages, Large);
        var write = await DivideAsync(tree, Large, partWay: true);
        var moved = DivisionHook.MovedKeys.Where(keys.Contains).Order(StringComparer.Ordinal).ToArray();
        Assert.That(moved, Is.Not.Empty, "precondition: an older key moved");

        var delete = tree.DeleteRangeAsync("k-000", moved[^1] + "\0");
        await UntilAsync(() => Task.FromResult(delete.IsCompleted), TimeSpan.FromSeconds(10));
        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);
        await delete.WaitAsync(Limit);

        var inRange = keys.Where(key => string.CompareOrdinal(key, moved[^1]) <= 0).ToArray();
        Assert.That(await PresentAsync(tree, inRange), Is.Empty, "acknowledged, yet older keys are alive");
    }

    /// <summary>
    /// Overfills the leaf that holds <paramref name="at"/>, by default the second one, and
    /// returns once its division is held.
    /// </summary>
    private static async Task<Task> DivideAsync(ILattice tree, byte[]? value = null, bool partWay = false, string at = "k-004")
    {
        DivisionHook.HoldDivision(partWay);
        var batch = Enumerable.Range(0, LeafKeys)
            .Select(i => KeyValuePair.Create($"{at}-{i}", value ?? [2]))
            .ToList();
        var write = tree.SetManyAsync(batch);
        await DivisionHook.DivisionHeld.WaitAsync(Limit);
        return write;
    }

    private async Task<ILattice> RegisterAsync(string id)
    {
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = LeafKeys, MaxInternalChildren = 64 });
        return _cluster.Client.GetGrain<ILattice>(id);
    }

    private async Task<(ILattice Tree, string Id, string[] Keys)> CreateAsync(string id, byte[]? value = null)
    {
        var tree = await RegisterAsync(id);
        var keys = Enumerable.Range(0, 40).Select(i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, value ?? Encoding.UTF8.GetBytes("v"));
        }

        return (tree, id, keys);
    }

    private static async Task<string[]> PresentAsync(ILattice tree, string[] keys)
    {
        var present = new List<string>();
        foreach (var key in keys)
        {
            if (await tree.GetAsync(key) is not null)
            {
                present.Add(key);
            }
        }

        return [.. present];
    }

    private static async Task<string[]> MissingAsync(ILattice tree, string[] keys) =>
        [.. keys.Except(await PresentAsync(tree, keys))];

    private static async Task UntilAsync(Func<Task<bool>> condition, TimeSpan limit)
    {
        for (var deadline = DateTime.UtcNow + limit; DateTime.UtcNow < deadline && !await condition();)
        {
            await Task.Delay(50);
        }
    }

    /// <summary>
    /// Holds one leaf division between moving its rows and narrowing its own range, or as
    /// soon as one older key has moved, and holds one background walk before its first leaf call.
    /// </summary>
    private sealed class DivisionHook : IOutgoingGrainCallFilter
    {
        private static TaskCompletionSource _divisionHeld = New();
        private static TaskCompletionSource _releaseDivision = New();
        private static TaskCompletionSource _walkHeld = New();
        private static TaskCompletionSource _releaseWalk = New();
        private static Type? _walker;
        private static string? _walkMethod;
        private static int _armed;
        private static GrainId _donor;
        private static TaskCompletionSource _readHeld = New();
        private static TaskCompletionSource _releaseRead = New();
        private static bool _holdReadOfDonor;
        private static bool _olderLeaves;
        private static bool _olderShardRoots;

        public static List<string> MovedKeys { get; } = [];

        public static Task DivisionHeld => _divisionHeld.Task;

        public static Task WalkHeld => _walkHeld.Task;

        public static void HoldDivision(bool partWay)
        {
            Volatile.Write(ref _armed, partWay ? 2 : 1);
        }

        public static void HoldFirstCallOf<TGrain>(string method)
        {
            _walkMethod = method;
            _walker = typeof(TGrain);
        }

        public static void ReleaseDivision() => _releaseDivision.TrySetResult();

        public static Task ReadHeld => _readHeld.Task;

        /// <summary>Holds the shard root's next key read of the dividing leaf.</summary>
        public static void HoldReadOfDividingLeaf() => _holdReadOfDonor = true;

        public static void ReleaseRead() => _releaseRead.TrySetResult();

        /// <summary>
        /// Makes every leaf answer as v10.6.0 does: for its own rows only, and without saying
        /// that it is dividing.
        /// </summary>
        public static void AnswerAsOlderLeaves() => _olderLeaves = true;

        /// <summary>
        /// Makes every shard root read leaves as v10.6.0's does: it does not say that it
        /// understands a dividing leaf's answer, and it sees nothing new in a leaf's link.
        /// </summary>
        public static void CallAsOlderShardRoots() => _olderShardRoots = true;

        public static void ReleaseWalk() => _releaseWalk.TrySetResult();

        public static void Disarm()
        {
            _walker = null;
            _armed = 0;
            _releaseDivision.TrySetResult();
            _releaseWalk.TrySetResult();
            _divisionHeld = New();
            _releaseDivision = New();
            _walkHeld = New();
            _releaseWalk = New();
            _donor = default;
            _holdReadOfDonor = false;
            _olderLeaves = false;
            _olderShardRoots = false;
            _releaseRead.TrySetResult();
            _readHeld = New();
            _releaseRead = New();
            MovedKeys.Clear();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var caller = context.SourceContext?.GrainInstance;
            if (_walker is { } walker && caller?.GetType() == walker && context.MethodName == _walkMethod)
            {
                _walker = null;
                _walkHeld.TrySetResult();
                await _releaseWalk.Task;
            }

            if (_holdReadOfDonor
                && caller is ShardRootGrain
                && context.TargetId == _donor
                && context.MethodName == nameof(IBPlusLeafGrain.GetKeysAsync))
            {
                _holdReadOfDonor = false;
                _readHeld.TrySetResult();
                await _releaseRead.Task;
            }

            if (_olderLeaves && caller is BPlusLeafGrain && context.MethodName == nameof(IBPlusLeafGrain.GetKeysAsync))
            {
                context.Result = new List<string>();
                return;
            }

            if (caller is BPlusLeafGrain && Volatile.Read(ref _armed) != 0)
            {
                // The last call before the donor narrows its range: every row has moved.
                if (_armed == 1
                    && context.MethodName == nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync)
                    && Interlocked.Exchange(ref _armed, 0) == 1)
                {
                    await HoldAsync();
                }
                else if (_armed == 2 && context.MethodName == nameof(IBPlusLeafGrain.MergeEntriesAsync))
                {
                    if (_donor == default)
                    {
                        _donor = context.SourceId!.Value;
                    }

                    if (context.SourceId == _donor)
                    {
                        if (MovedKeys.Any(key => key.Length == "k-000".Length))
                        {
                            _armed = 0;
                            await HoldAsync();
                        }
                        else if (context.Request.GetArgument(0) is Dictionary<string, LwwValue<byte[]>> rows)
                        {
                            MovedKeys.AddRange(rows.Keys);
                        }
                    }
                }
            }

            if (_olderShardRoots && caller is ShardRootGrain)
            {
                RequestContext.Remove(LatticeEventConstants.DividingReadRequestContextKey);
            }

            await context.Invoke();
            if (_olderLeaves || _olderShardRoots)
            {
                context.Result = context.Result switch
                {
                    LeafPrevChainLink link => new LeafPrevChainLink { KeyRange = link.KeyRange, PrevSibling = link.PrevSibling },
                    LeafCountPage page => page with { Link = page.Link with { Dividing = false } },
                    _ => context.Result,
                };
            }
        }

        private static async Task HoldAsync()
        {
            _divisionHeld.TrySetResult();
            await _releaseDivision.Task;
        }

        private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options =>
            {
                options.BackgroundDrainLeavesPerPass = 1;
                options.MaxLeavesPerScanPage = 1;

                // A division the shard root runs would make every scan and range delete
                // wait for it (#6942), so none would meet the dividing leaf.
                options.AsyncLeafSplitCompletion = false;
            });
            siloBuilder.ConfigureLattice(UnboundedPages, options =>
            {
                options.MaxLeavesPerScanPage = 1000;
                options.LeafHydrationResidentBytes = 64 * 1024;
            });
            ConfigureScanTrees(siloBuilder);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<DivisionHook>();
        }
    }
}
