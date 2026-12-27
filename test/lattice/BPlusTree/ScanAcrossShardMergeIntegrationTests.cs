using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7164: a shard is merged into another one and retired between two pages of a scan. The
/// retired shard has no rows any more, and the receiving shard lists them only from where the scan
/// has got to on it. The keys in between must still come in order, because a reader that stops and
/// continues from its last key would never see one that comes late.
/// </summary>
[TestFixture]
[Category("Integration")]
public class ScanAcrossShardMergeIntegrationTests
{
    private const int KeyCount = 400;

    /// <summary>Which shard is merged into which. The last one takes back what was split from it, and still has the old rows.</summary>
    public enum Merge { UpIntoDown, DownIntoUp, BackAfterASplit }

    private MultiPageFourShardClusterFixture _fixture = null!;
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _fixture = new MultiPageFourShardClusterFixture();
        await _fixture.InitializeAsync();
        _cluster = _fixture.Cluster;
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _fixture.DisposeAsync();

    [Test]
    public async Task A_scan_keeps_its_order_while_a_shard_is_merged_away(
        [Values] Merge kind, [Values] bool entries, [Values] bool reverse)
    {
        var (tree, keys, merge) = await PrepareAsync(kind);
        if (reverse) Array.Reverse(keys);

        var read = new List<string>();
        await foreach (var key in Scan(tree, entries, reverse))
        {
            if (read.Count == 0) await merge();
            read.Add(key);
        }

        Assert.That(read, Is.EqualTo(keys));
    }

    [Test]
    public async Task A_reader_that_stops_and_continues_from_its_last_key_misses_none([Values] Merge kind, [Values] bool reverse)
    {
        var (tree, keys, merge) = await PrepareAsync(kind);
        if (reverse) Array.Reverse(keys);

        var read = new List<string>();
        await foreach (var key in tree.ScanKeysAsync(reverse: reverse))
        {
            if (read.Count == 0) await merge();
            read.Add(key);
            if (read.Count == KeyCount * 3 / 4) break;
        }

        var rest = reverse ? tree.ScanKeysAsync(endExclusive: read[^1], reverse: true) : tree.ScanKeysAsync(startInclusive: read[^1] + "\0");
        await foreach (var key in rest) read.Add(key);

        Assert.That(keys.Except(read), Is.Empty, "keys that the reader never got");
        Assert.That(read, Is.EqualTo(keys));
    }

    private static async IAsyncEnumerable<string> Scan(ILattice tree, bool entries, bool reverse)
    {
        if (entries)
            await foreach (var entry in tree.ScanEntriesAsync(reverse: reverse)) yield return entry.Key;
        else
            await foreach (var key in tree.ScanKeysAsync(reverse: reverse)) yield return key;
    }

    /// <summary>A tree and a merge of two of its shards.</summary>
    private async Task<(ILattice Tree, string[] Keys, Func<Task> Merge)> PrepareAsync(Merge kind)
    {
        var treeId = $"scan-merge-{Guid.NewGuid():N}";
        await _fixture.RegisterTreeAsync(treeId);
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var keys = Enumerable.Range(0, KeyCount).Select(i => $"k{i:D5}").ToArray();
        foreach (var key in keys) await tree.SetAsync(key, Encoding.UTF8.GetBytes(key));

        var (donor, survivor) = kind == Merge.DownIntoUp ? (2, 3) : (3, 2);
        if (kind == Merge.BackAfterASplit)
        {
            survivor = 3;
            var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/{survivor}");
            await split.SplitAsync(survivor);
            await split.RunSplitPassAsync();
            Assert.That(await split.IsIdleAsync(), Is.True);
            donor = (await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(treeId))!
                .GetPhysicalShardIndices().Max();
        }

        // Makes the routers take the map as it is now.
        foreach (var key in keys) Assert.That(await tree.GetAsync(key), Is.Not.Null);

        return (tree, keys, async () =>
        {
            var merge = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{treeId}/{donor}");
            await merge.StartAsync(survivor);
            for (var i = 0; i < 64 && !await merge.IsIdleAsync(); i++) await merge.RunConsolidationPassAsync();
            Assert.That(await merge.IsIdleAsync(), Is.True);
            Assert.That(await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{donor}").IsRetiredAsync(), Is.True);
        });
    }
}