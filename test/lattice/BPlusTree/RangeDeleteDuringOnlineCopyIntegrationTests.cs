using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A range delete while an online resize or snapshot copies the tree (issue #7062). The copy may have read a page
/// of rows before the delete and store it afterwards. The delete then finds nothing in the copy, and must still
/// keep the page's rows from coming back.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class RangeDeleteDuringOnlineCopyIntegrationTests
{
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
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    /// <summary>A tree of <paramref name="keys"/> that begins to send what changes to a copy, and the page the copy has read.</summary>
    private async Task<(ILattice Source, ILattice Copy, IShardRootGrain CopyShard, Dictionary<string, LwwValue<byte[]>> Page)> BeginCopyAsync(string[] keys, bool copyHasRows)
    {
        var id = $"copy-{Guid.NewGuid():N}";
        var registry = _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 8 });
        await registry.RegisterAsync($"{id}-r", new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 8 });
        var source = _cluster.GrainFactory.GetGrain<ILattice>(id);
        foreach (var key in keys)
            await source.SetAsync(key, "{\"n\":1}"u8.ToArray());

        var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0");
        var copyShard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}-r/0");
        if (copyHasRows)
            await copyShard.MergeManyAsync(new() { ["zz"] = LwwValue<byte[]>.Create([1], new() { WallClockTicks = 1 }) });
        var page = (await shard.GetRawEntriesAsync([.. keys])).ToDictionary(static row => row!.Value.Key, static row => row!.Value.ToLwwValue());
        await shard.BeginShadowForwardAsync($"{id}-r", "op", id);
        return (source, _cluster.GrainFactory.GetGrain<ILattice>($"{id}-r"), copyShard, page);
    }

    private sealed record Row(int n);

    private static Task<int> DeleteAsync(ILattice tree, bool filtered) => filtered
        ? tree.DeleteRangeAsync<Row>(static row => row.n == 1, "k-", "k-~")
        : tree.DeleteRangeAsync("k-", "k-~");

    [Test]
    public async Task A_page_that_arrives_after_a_range_delete_brings_nothing_back([Values] bool filtered, [Values] bool copyHasRows, [Values(1, 40)] int count)
    {
        var keys = Enumerable.Range(0, count).Select(static i => $"k-{i:D3}").ToArray();
        var (source, copy, copyShard, page) = await BeginCopyAsync(keys, copyHasRows);

        Assert.That(await DeleteAsync(source, filtered), Is.EqualTo(count));
        await copyShard.MergeManyAsync(page);

        Assert.That((await copy.GetManyAsync([.. keys])).Keys, Is.Empty);
    }

    [Test]
    public async Task A_page_that_arrives_after_a_range_delete_leaves_a_key_alone_that_was_written_again([Values] bool filtered)
    {
        string[] keys = ["k-1", "k-2"];
        var (source, copy, copyShard, page) = await BeginCopyAsync(keys, copyHasRows: true);

        await DeleteAsync(source, filtered);
        await source.SetAsync("k-1", "again"u8.ToArray());
        await copyShard.MergeManyAsync(page);

        var held = await copy.GetManyAsync([.. keys]);
        Assert.That(held.Keys, Is.EqualTo(new[] { "k-1" }));
        Assert.That(Encoding.UTF8.GetString(held["k-1"]), Is.EqualTo("again"));
    }

    /// <summary>The copy could not be reached, so the call failed. The keys are deleted in the tree by then, and a repeat finds none of them.</summary>
    [Test]
    public async Task A_repeated_range_delete_sends_the_copy_what_the_failed_one_did_not()
    {
        string[] keys = ["k-1", "k-2"];
        var (source, copy, copyShard, page) = await BeginCopyAsync(keys, copyHasRows: true);
        CopyIsUnreachable.Tree = copy.GetPrimaryKeyString();
        try
        {
            Assert.That(async () => await DeleteAsync(source, filtered: false), Throws.InstanceOf<IOException>());
        }
        finally
        {
            CopyIsUnreachable.Tree = null;
        }

        Assert.That(await DeleteAsync(source, filtered: false), Is.Zero);
        await copyShard.MergeManyAsync(page);

        Assert.That((await copy.GetManyAsync([.. keys])).Keys, Is.Empty);
    }

    private sealed class CopyIsUnreachable : IIncomingGrainCallFilter
    {
        public static volatile string? Tree;

        public Task Invoke(IIncomingGrainCallContext context) =>
            Tree is { } tree && context.InterfaceMethod.DeclaringType == typeof(IShardRootGrain) && context.TargetId.Key.ToString()!.StartsWith($"{tree}/", StringComparison.Ordinal)
                ? throw new IOException("the copy cannot be reached")
                : context.Invoke();
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddIncomingGrainCallFilter<CopyIsUnreachable>();
        }
    }
}
