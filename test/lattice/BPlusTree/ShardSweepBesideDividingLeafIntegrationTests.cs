using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A sweep over a shard's leaves whose page ends beside a leaf that is dividing (issue #7102). The leaf
/// still declares the upper bound it had before, so a sweep that goes on from there passes over the new
/// leaf, although it holds rows.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class ShardSweepBesideDividingLeafIntegrationTests
{
    private const string OneLeafPages = "sweep-one-leaf-pages";
    private const string ShortPages = "sweep-short-pages";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan PageLimit = TimeSpan.FromSeconds(1);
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
        Sweep.Reset();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => Sweep.Reset();

    [Test]
    public async Task A_projection_rebuild_reaches_the_new_leaf_when_a_page_ends_beside_it([Values] bool isOlderLeaf)
    {
        Sweep.AnswersAsOlderLeaves = isOlderLeaf;
        var (shard, leaves) = await DivideAsync($"{OneLeafPages}-{isOlderLeaf}");
        Sweep.Watch(nameof(IBPlusLeafGrain.RebuildProjectionAndNextSiblingAsync));

        await SweepAsync(async from => (await shard.RebuildShardProjectionBoundedAsync(from, default)).ResumeFromInclusive);

        Assert.That(Sweep.Answered.Distinct(), Is.EquivalentTo(leaves), "a leaf was not rebuilt");
    }

    [Test]
    public async Task A_projection_rebuild_reaches_the_new_leaf_when_the_time_of_a_page_ends_there()
    {
        var (shard, leaves) = await DivideAsync($"{ShortPages}-rebuild");
        Sweep.Watch(nameof(IBPlusLeafGrain.RebuildProjectionAndNextSiblingAsync), stallAt: Sweep.NewLeaf);

        await SweepAsync(async from => (await shard.RebuildShardProjectionBoundedAsync(from, default)).ResumeFromInclusive);

        Assert.That(Sweep.Answered.Distinct(), Is.EquivalentTo(leaves), "a leaf was not rebuilt");
    }

    [Test]
    public async Task The_storage_usage_counts_the_new_leaf_when_the_time_of_a_page_ends_there()
    {
        var (shard, leaves) = await DivideAsync($"{ShortPages}-usage");
        Sweep.Watch(nameof(IBPlusLeafGrain.GetStatsAndNextSiblingAsync), stallAt: Sweep.NewLeaf);

        await SweepAsync(async from =>
            (await shard.RefreshLeafByteFootprintsBoundedAsync(from, default, default)).ResumeFromInclusive);

        Assert.That(Sweep.Answered.Distinct(), Is.EquivalentTo(leaves), "a leaf is missing from the usage");
    }

    [Test]
    public async Task The_materialiser_lag_counts_the_new_leaf_when_the_time_of_a_page_ends_there()
    {
        var (shard, leaves) = await DivideAsync($"{ShortPages}-lag");
        Sweep.Watch(nameof(IBPlusLeafGrain.GetProjectionCheckpointAndNextSiblingAsync), stallAt: Sweep.NewLeaf);

        await SweepAsync(async from => (await shard.GetShardMaterialiserLagBoundedAsync(from, default)).ResumeFromInclusive);

        Assert.That(Sweep.Answered.Distinct(), Is.EquivalentTo(leaves), "a leaf is missing from the lag");
    }

    /// <summary>
    /// Builds a tree of several leaves and interrupts the division of the second one after its rows have
    /// moved. Returns the shard and every leaf of its chain.
    /// </summary>
    private async Task<(IShardRootGrain Shard, GrainId[] Leaves)> DivideAsync(string id)
    {
        var client = _cluster.Client;
        await client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4, MaxInternalChildren = 64 });
        var tree = client.GetGrain<ILattice>(id);
        for (var i = 0; i < 16; i++)
        {
            await tree.SetAsync($"k{i:D2}", [1]);
        }

        var shard = client.GetGrain<IShardRootGrain>($"{id}/0");
        var before = await ChainAsync(shard);
        Assert.That(before, Has.Count.GreaterThan(3), "precondition: the tree has several leaves");

        Sweep.InterruptDivisions = true;
        var at = (await _cluster.Client.GetGrain<IBPlusLeafGrain>(before[1].GetGuidKey()).GetKeyRangeAndNextSiblingAsync())
            .KeyRange.LowKeyInclusive;
        var write = tree.SetManyAsync([.. Enumerable.Range(0, 5).Select(i => KeyValuePair.Create($"{at}-{i}", new byte[] { 2 }))]);
        _ = write.ContinueWith(static done => done.Exception, TaskScheduler.Default);
        await Sweep.Interrupted.WaitAsync(Limit);

        var chain = await ChainAsync(shard);
        Assert.That(chain, Has.Count.EqualTo(before.Count + 1), "precondition: the chain names the new leaf");
        Sweep.NewLeaf = chain.Except(before).Single();
        var newLow = (await Range(Sweep.NewLeaf)).LowKeyInclusive;
        var oldHigh = (await Range(chain[chain.IndexOf(Sweep.NewLeaf) - 1])).HighKeyExclusive;
        Assert.That(string.CompareOrdinal(newLow, oldHigh), Is.LessThan(0), "precondition: the old leaf has not narrowed");
        return (shard, [.. chain]);

        async Task<LeafKeyRange> Range(GrainId leaf) =>
            (await client.GetGrain<IBPlusLeafGrain>(leaf.GetGuidKey()).GetKeyRangeAndNextSiblingAsync()).KeyRange;
    }

    private async Task<List<GrainId>> ChainAsync(IShardRootGrain shard)
    {
        var chain = new List<GrainId>();
        for (var next = await shard.GetLeftmostLeafIdAsync(); next is { } leaf;)
        {
            chain.Add(leaf);
            next = (await _cluster.Client.GetGrain<IBPlusLeafGrain>(leaf.GetGuidKey()).GetKeyRangeAndNextSiblingAsync()).NextSibling;
        }

        return chain;
    }

    private static async Task SweepAsync(Func<string?, Task<string?>> page)
    {
        string? from = null;
        var pages = 0;
        do
        {
            var next = await page(from).WaitAsync(Limit);
            Assert.That(next is null || string.CompareOrdinal(next, from) > 0, "the sweep does not advance");
            from = next;
            pages++;
        }
        while (from is not null);
        Assert.That(pages, Is.GreaterThan(1), "precondition: the sweep took more than one page");
    }

    /// <summary>
    /// Interrupts every division before the old leaf narrows, notes the leaves that answered the watched
    /// call, and lets that call to one leaf outlast the page once.
    /// </summary>
    private sealed class Sweep : IOutgoingGrainCallFilter
    {
        private static readonly List<GrainId> _answered = [];
        private static TaskCompletionSource _interrupted = New();
        private static string? _watched;
        private static GrainId? _stallAt;

        public static bool InterruptDivisions { get; set; }

        public static GrainId NewLeaf { get; set; }

        /// <summary>Takes out of every answer what a leaf of an earlier version does not say.</summary>
        public static bool AnswersAsOlderLeaves { get; set; }

        public static Task Interrupted => _interrupted.Task;

        public static GrainId[] Answered
        {
            get
            {
                lock (_answered)
                {
                    return [.. _answered];
                }
            }
        }

        public static void Watch(string method, GrainId? stallAt = null)
        {
            _stallAt = stallAt;
            _watched = method;
        }

        public static void Reset()
        {
            InterruptDivisions = false;
            AnswersAsOlderLeaves = false;
            _watched = null;
            _stallAt = null;
            _interrupted = New();
            lock (_answered)
            {
                _answered.Clear();
            }
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            // The last call of a division before the old leaf narrows: every row has moved. A resumed
            // division leaves that call out, so it is stopped at its first one.
            if (InterruptDivisions
                && context.SourceContext?.GrainInstance is BPlusLeafGrain
                && (context.MethodName == nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync)
                    || (Interrupted.IsCompleted && context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync))))
            {
                _interrupted.TrySetResult();
                throw new InvalidOperationException("The test interrupts this division.");
            }

            if (_watched is null || context.MethodName != _watched)
            {
                await context.Invoke();
                return;
            }

            if (_stallAt == context.TargetId)
            {
                // A stall on purpose, so there is nothing to wait for. The page has given up by then, and this answer reaches nobody.
                _stallAt = null;
                await Task.Delay(PageLimit * 3);
                await context.Invoke();
                return;
            }

            await context.Invoke();
            if (AnswersAsOlderLeaves && context.Result is LeafChainLink link)
            {
                context.Result = link with { NextBeginsBelowHigh = false };
            }

            lock (_answered)
            {
                _answered.Add(context.TargetId);
            }
        }

        private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice($"{OneLeafPages}-{true}", options => options.MaxLeavesPerScanPage = 1);
            siloBuilder.ConfigureLattice($"{OneLeafPages}-{false}", options => options.MaxLeavesPerScanPage = 1);
            foreach (var sweep in new[] { "rebuild", "usage", "lag" })
            {
                siloBuilder.ConfigureLattice($"{ShortPages}-{sweep}", options =>
                {
                    options.MaxLeavesPerScanPage = 1000;
                    options.MaxScanPageDuration = PageLimit * 0.9;
                    options.MaxScanPageStallDuration = PageLimit;
                });
            }

            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<Sweep>();
        }
    }
}
