using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A shard gives slots away and takes them back while one of its leaves divides (issue #7101). The
/// leaves refuse the slots that have moved away, and the merge lifts that on every leaf the chain
/// names. The new leaf is born with a copy of the refusal and is not in the chain yet.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class SealLiftBesideDivisionIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => MergeHook.Disarm();

    [Test]
    public async Task A_leaf_born_while_a_merge_lifts_the_seals_serves_the_slots_that_came_back()
    {
        var (id, tree, keys) = await CreateTreeAsync();
        var (map, donor) = await SplitAsync(id, tree, keys);

        // A leaf of the shard that takes the slots back, whose last key is one of them.
        var (dividing, low) = await FindLeafAsync(id, keys, last => map.Resolve(last) == donor);
        SplitResult? division = null;
        MergeHook.Arm(dividing, async () =>
        {
            for (var i = 0; division is null && i < 200; i++)
            {
                var key = $"{low}-{i:D3}";
                if (map.Resolve(key) != 0)
                {
                    continue;
                }

                keys.Add(key);
                division = await Leaf(dividing).SetAsync(key, Value(key));
            }
        });

        await MergeBackAsync(id, donor);
        await MergeHook.Division!.WaitAsync(Limit);
        var after = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        Assert.Multiple(async () =>
        {
            Assert.That(division, Is.Not.Null, "precondition: the leaf divided beside the merge");
            Assert.That(keys.Select(after.Resolve), Is.All.Zero, "precondition: the slots came back");
            Assert.That(await Leaf(dividing).GetNextSiblingAsync(), Is.EqualTo(division!.NewSiblingId));
        });

        // A write to the new leaf's range has its parent link it.
        await tree.SetAsync(division!.PromotedKey, Value(division.PromotedKey));

        Assert.That(await FindWrongAsync(tree, keys), Is.Empty);
    }

    [Test]
    public async Task A_leaf_whose_division_was_interrupted_before_a_merge_serves_the_slots_that_came_back()
    {
        var (id, tree, keys) = await CreateTreeAsync();
        var (map, donor) = await SplitAsync(id, tree, keys);
        var (dividing, low) = await FindLeafAsync(id, keys, last => map.Resolve(last) == donor);
        var own = Enumerable.Range(0, 200).Select(i => $"{low}-{i:D3}").Where(key => map.Resolve(key) == 0).ToArray();
        var written = 0;
        MergeHook.Arm(dividing, async () =>
        {
            try
            {
                while (MergeHook.Interruptions == 0)
                {
                    var key = own[written++];
                    keys.Add(key);
                    await Leaf(dividing).SetAsync(key, Value(key));
                }
            }
            catch (TimeoutException)
            {
                // The division stops here. The row itself is stored.
            }
        }, interrupts: true);

        await MergeBackAsync(id, donor);

        // The next write to the leaf ends the division.
        keys.Add(own[written]);
        await tree.SetAsync(own[written], Value(own[written]));
        await tree.GetRoutingAsync(forceRefresh: true);

        Assert.That(MergeHook.Interruptions, Is.Positive, "precondition: the division stopped after the birth of the new leaf");
        Assert.That(await SealedSlotCountsAsync(id), Is.All.Zero);
        Assert.That(await FindWrongAsync(tree, keys), Is.Empty);
    }

    [Test]
    public async Task A_clean_up_pass_reads_the_shard_map_once_and_warns_once()
    {
        var (id, _, _) = await CreateTreeAsync();
        var leaves = 0;
        string? first = null;
        for (var next = await Shard(id).GetLeftmostLeafIdAsync(); next is { } leaf; next = await Leaf(leaf).GetNextSiblingAsync())
        {
            first ??= leaf.ToString();
            leaves++;
            await Leaf(leaf).MarkSlotsMovedAwayAsync([1, 2], LatticeConstants.DefaultVirtualShardCount);
        }

        var before = MergeHook.MapReads;
        await Shard(id).ReclaimEmptyLeavesAsync(16);

        Assert.Multiple(() =>
        {
            Assert.That(leaves, Is.GreaterThan(5), "precondition");
            Assert.That(MergeHook.MapReads - before, Is.EqualTo(1));
            Assert.That(SealLog.Of(id).Single(), Does.Contain(first!).And.Contain($"{leaves} leaf/leaves"));
        });
    }

    [Test]
    public async Task A_clean_up_pass_lifts_a_seal_that_an_earlier_merge_has_left_behind()
    {
        var (id, tree, keys) = await CreateTreeAsync();
        var (map, donor) = await SplitAsync(id, tree, keys);
        await MergeBackAsync(id, donor);

        // What the merge left before it was repaired: one leaf that still refuses the slots.
        var (leaf, _) = await FindLeafAsync(id, keys, last => map.Resolve(last) == donor);
        var refusedSlots = SlotsOf(map, donor);
        await Leaf(leaf).MarkSlotsMovedAwayAsync(refusedSlots, map.VirtualShardCount);
        await tree.GetRoutingAsync(forceRefresh: true);
        var refused = keys.Where(key => map.Resolve(key) == donor).ToList();
        var absent = await FindAbsentAsync(tree, refused);
        Assert.That(absent, Is.Not.Empty, "precondition: the leaf refuses keys");

        // As the troubleshooting page says: a scan returns them, and a write succeeds.
        await tree.SetAsync(absent[0], Value(absent[0]));
        var scanned = new List<string>();
        await foreach (var entry in tree.ScanEntriesAsync())
        {
            Assert.That(entry.Value, Is.EqualTo(Value(entry.Key)));
            scanned.Add(entry.Key);
        }

        Assert.That(scanned, Is.EqualTo(keys));

        await Shard(id).ReclaimEmptyLeavesAsync(16);

        Assert.That((await Leaf(leaf).GetReclaimProbeAsync()).SealedSlotCount, Is.Zero);
        Assert.That(SealLog.Of(id).Single(), Does.Contain("lifted a leftover seal").And.Contain($"{refusedSlots.Length} slot(s)"));
        Assert.That(await FindWrongAsync(tree, keys), Is.Empty);
    }

    [Test]
    public async Task A_clean_up_pass_keeps_the_seal_for_slots_that_have_moved_away()
    {
        var (id, tree, keys) = await CreateTreeAsync();
        var (map, donor) = await SplitAsync(id, tree, keys);
        var moved = SlotsOf(map, donor);
        var leaf = (await Shard(id).GetLeftmostLeafIdAsync())!.Value;
        await Leaf(leaf).MarkSlotsMovedAwayAsync([.. Enumerable.Range(0, map.VirtualShardCount)], map.VirtualShardCount);

        await Shard(id).ReclaimEmptyLeavesAsync(16);

        Assert.That(await SealedSlotCountsAsync(id), Is.All.EqualTo(moved.Length));
        Assert.That(await FindWrongAsync(tree, keys), Is.Empty);
    }

    [Test]
    public async Task A_clean_up_pass_keeps_the_seals_of_a_split_in_progress()
    {
        var (id, tree, keys) = await CreateTreeAsync();
        var (map, donor) = await SplitAsync(id, tree, keys);
        await MergeBackAsync(id, donor);
        var moved = SlotsOf(map, donor);

        // The map still sends the slots to the shard: it changes only after the leaves are sealed.
        await Shard(id).BeginSplitAsync(donor + 1, moved, map.VirtualShardCount);
        await Shard(id).SealMovedSlotsAndEnterRejectAsync(moved, map.VirtualShardCount);

        await Shard(id).ReclaimEmptyLeavesAsync(16);

        Assert.That(await SealedSlotCountsAsync(id), Is.All.EqualTo(moved.Length));
    }

    [Test]
    public async Task A_clean_up_pass_keeps_the_seal_for_slots_the_shard_lists_before_the_map_moves_them()
    {
        var (id, tree, keys) = await CreateTreeAsync();
        var (map, donor) = await SplitAsync(id, tree, keys);
        await MergeBackAsync(id, donor);
        var moved = SlotsOf(map, donor);
        await Shard(id).FenceMovedSlotsAsync(moved, [.. moved.Select(_ => donor)], map.VirtualShardCount);
        var leaf = (await Shard(id).GetLeftmostLeafIdAsync())!.Value;
        await Leaf(leaf).MarkSlotsMovedAwayAsync([SlotsOf(map, 0)[0]], map.VirtualShardCount);

        await Shard(id).ReclaimEmptyLeavesAsync(16);

        Assert.That(await SealedSlotCountsAsync(id), Is.All.EqualTo(moved.Length));
    }

    [Test]
    public async Task A_clean_up_pass_keeps_a_seal_when_the_tree_has_no_shard_map()
    {
        var (id, _, _) = await CreateTreeAsync();
        var leaf = (await Shard(id).GetLeftmostLeafIdAsync())!.Value;
        await Leaf(leaf).MarkSlotsMovedAwayAsync([1, 2], LatticeConstants.DefaultVirtualShardCount);

        await Shard(id).ReclaimEmptyLeavesAsync(16);

        Assert.That((await Leaf(leaf).GetReclaimProbeAsync()).SealedSlotCount, Is.EqualTo(2));
        Assert.That(SealLog.Of(id).Single(), Does.Contain("keeps a leftover seal"), "an operator must not read that it was lifted");
    }

    private async Task<(string Id, ILattice Tree, List<string> Keys)> CreateTreeAsync()
    {
        var id = $"seal-lift-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 60).Select(static i => $"k-{i:D3}").ToList();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, Value(key));
        }

        return (id, tree, keys);
    }

    private async Task<(ShardMap Map, int Donor)> SplitAsync(string id, ILattice tree, List<string> keys)
    {
        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{id}/0");
        await split.SplitAsync(0).WaitAsync(Limit);
        await split.RunSplitPassAsync().WaitAsync(Limit);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        return (map, keys.Select(key => map.Resolve(key)).Distinct().Single(static shard => shard != 0));
    }

    private async Task MergeBackAsync(string id, int donor)
    {
        var fold = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{id}/{donor}");
        await fold.StartAsync(0);
        for (var pass = 0; pass < 200 && !await fold.IsIdleAsync(); pass++)
        {
            await fold.RunConsolidationPassAsync().WaitAsync(Limit);
        }

        Assert.That(await fold.IsIdleAsync(), Is.True, "precondition: the merge has ended");
    }

    private static int[] SlotsOf(ShardMap map, int shard) =>
        [.. Enumerable.Range(0, map.VirtualShardCount).Where(slot => map.Slots[slot] == shard)];

    private async Task<List<int>> SealedSlotCountsAsync(string id)
    {
        var counts = new List<int>();
        for (var next = await Shard(id).GetLeftmostLeafIdAsync(); next is { } leaf; next = await Leaf(leaf).GetNextSiblingAsync())
        {
            counts.Add((await Leaf(leaf).GetReclaimProbeAsync()).SealedSlotCount);
        }

        return counts;
    }

    private static async Task<List<string>> FindAbsentAsync(ILattice tree, List<string> keys)
    {
        var absent = new List<string>();
        foreach (var key in keys)
        {
            if ((await tree.GetWithVersionAsync(key)).Value is null)
            {
                absent.Add(key);
            }
        }

        return absent;
    }

    private static async Task<List<string>> FindWrongAsync(ILattice tree, List<string> keys)
    {
        var wrong = new List<string>();
        foreach (var key in keys)
        {
            string read;
            try
            {
                read = await tree.GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : "absent";
            }
            catch (Exception ex)
            {
                read = ex.GetType().Name;
            }

            var versioned = (await tree.GetWithVersionAsync(key)).Value is { } withVersion ? Encoding.UTF8.GetString(withVersion) : "absent";
            if (read != key || versioned != key)
            {
                wrong.Add($"{key}: {read}, with version: {versioned}");
            }
        }

        return wrong;
    }

    private async Task<(GrainId Leaf, string Low)> FindLeafAsync(string id, List<string> keys, Func<string, bool> last)
    {
        for (var next = await Shard(id).GetLeftmostLeafIdAsync(); next is { } leaf; next = await Leaf(leaf).GetNextSiblingAsync())
        {
            var range = (await Leaf(leaf).GetKeyRangeAndNextSiblingAsync()).KeyRange;
            var held = keys.Where(key => (range.LowKeyInclusive is null || string.CompareOrdinal(key, range.LowKeyInclusive) >= 0)
                && (range.HighKeyExclusive is null || string.CompareOrdinal(key, range.HighKeyExclusive) < 0)).ToList();
            if (range.LowKeyInclusive is not null && held.Count >= 2 && last(held[^1]))
            {
                return (leaf, held[0]);
            }
        }

        throw new InvalidOperationException("precondition: no leaf fits");
    }

    private IShardRootGrain Shard(string id) => _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0");

    private IBPlusLeafGrain Leaf(GrainId id) => _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id);

    private static byte[] Value(string key) => Encoding.UTF8.GetBytes(key);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<MergeHook>();
            siloBuilder.Services.AddSingleton<ILoggerProvider, SealLog>();
        }
    }

    /// <summary>What the silo logs about leftover seals.</summary>
    private sealed class SealLog : ILoggerProvider, ILogger
    {
        private static readonly ConcurrentQueue<string> Lines = new();

        public static List<string> Of(string tree) => [.. Lines.Where(line => line.Contains(tree, StringComparison.Ordinal))];

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var line = formatter(state, exception);
            if (line.Contains("leftover seal", StringComparison.Ordinal))
            {
                Lines.Enqueue(line);
            }
        }

        public void Dispose()
        {
        }
    }

    /// <summary>
    /// Starts a division when the merge asks the shard to take the slots back. Holds it between the
    /// birth of the new leaf and the write that names it in the chain, until the shard has listed its leaves.
    /// Only the division of the leaf it is armed for: a shard also divides leaves by itself, and the merge waits for
    /// such a division before it lists them.
    /// </summary>
    private sealed class MergeHook : IOutgoingGrainCallFilter
    {
        private static Func<Task>? _divide;
        private static TaskCompletionSource _born = new();
        private static TaskCompletionSource _listed = new();

        private static GrainId _dividing;
        private static bool _interrupts;
        private static int _interruptions;
        private static int _mapReads;

        public static Task? Division { get; private set; }

        public static int Interruptions => Volatile.Read(ref _interruptions);

        /// <summary>How often a shard has read the shard map.</summary>
        public static int MapReads => Volatile.Read(ref _mapReads);

        /// <summary>With <paramref name="interrupts"/> the division stops after the birth, and stays so until the merge has lifted the seals.</summary>
        public static void Arm(GrainId dividing, Func<Task> divide, bool interrupts = false)
        {
            _dividing = dividing;
            _interrupts = interrupts;
            _interruptions = 0;
            _born = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _listed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Division = null;
            _divide = divide;
        }

        public static void Disarm()
        {
            _divide = null;
            _dividing = default;
            _interrupts = false;
            Division = null;
            _listed.TrySetResult();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            switch (context.MethodName)
            {
                case nameof(IShardRootGrain.ReclaimSlotsAsync) when Interlocked.Exchange(ref _divide, null) is { } divide:
                    using (ExecutionContext.SuppressFlow())
                    {
                        Division = Task.Run(divide);
                    }

                    await (_interrupts ? Division : _born.Task).WaitAsync(Limit);
                    await context.Invoke();
                    _interrupts = false;
                    break;

                case nameof(ILatticeRegistry.GetShardMapAsync) when context.SourceContext?.GrainInstance is ShardRootGrain:
                    Interlocked.Increment(ref _mapReads);
                    await context.Invoke();
                    break;

                case nameof(IBPlusLeafGrain.InitializeSiblingAsync) when _interrupts && context.SourceId == _dividing:
                    await context.Invoke();
                    Interlocked.Increment(ref _interruptions);
                    throw new TimeoutException("The test stops the division behind the birth of the new leaf.");

                case nameof(IBPlusLeafGrain.InitializeSiblingAsync) when Division is not null && context.SourceId == _dividing:
                    await context.Invoke();
                    _born.TrySetResult();
                    await _listed.Task.WaitAsync(Limit);
                    break;

                case nameof(IBPlusLeafGrain.UnmarkSlotsMovedAwayAsync):
                    _listed.TrySetResult();
                    await context.Invoke();
                    break;

                default:
                    await context.Invoke();
                    break;
            }
        }
    }
}