using Orleans.Lattice.BPlusTree;
using Orleans.TestingHost;
using System.Collections.Concurrent;
using System.Text;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// multi-page / range / prefetch ordering tests. The default
/// <see cref="FourShardClusterFixture"/> uses <c>KeysPageSize=512</c>,
/// which means a 400-key seed set fits in a single page per shard - the
/// in-line reconciliation path never fires on a non-first page. This
/// fixture forces <c>KeysPageSize=16</c> so moved-slot reports arrive
/// mid-scan, exercising the real reconciliation code path.
/// </summary>
[TestFixture]
[Category("Integration")]
public class MultiPageScanOrderingIntegrationTests
{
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
    public async Task OneTimeTearDown()
    {
        await _fixture.DisposeAsync();
    }

    private async Task<Dictionary<string, byte[]>> SeedAsync(string treeId, int keyCount)
    {
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var expected = new Dictionary<string, byte[]>(keyCount);
        for (int i = 0; i < keyCount; i++)
        {
            var key = $"mp-{i:D5}";
            var value = Encoding.UTF8.GetBytes($"v-{i}");
            await tree.SetAsync(key, value);
            expected[key] = value;
        }
        return expected;
    }

    // Runs a scanner in a tight loop; returns the outcome of at least one
    // completed scan that overlapped with the concurrent split.
    private async Task RunConcurrentSplitScanAsync(
        string treeId,
        int keyCount,
        Func<ILattice, IAsyncEnumerable<string>> scan,
        Func<string?, string, bool> orderViolation,
        int? expectedCount = null,
        Func<string, string?>? keyViolation = null,
        string failureHeading = "Ordering failures during concurrent split")
    {
        await SeedAsync(treeId, keyCount);
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var failures = new ConcurrentBag<string>();
        var progress = new ConcurrentScanProgress(1);
        using var cts = new CancellationTokenSource();

        var scanner = Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                try
                {
                    string? prev = null;
                    var count = 0;
                    await foreach (var k in scan(tree))
                    {
                        if (cts.IsCancellationRequested) break;
                        if (keyViolation?.Invoke(k) is { } violation)
                            failures.Add(violation);
                        if (prev is not null && orderViolation(prev, k))
                            failures.Add($"ordering break at idx {count}: '{prev}' -> '{k}'");
                        prev = k;
                        count++;
                    }
                    if (!cts.IsCancellationRequested)
                    {
                        if (expectedCount is int ec && count != ec)
                            failures.Add($"yielded {count}, expected {ec}");
                        progress.RecordPass();
                    }
                }
                catch (Exception ex) when (cts.IsCancellationRequested) { _ = ex; }
                catch (Exception ex) when (ex.GetType().Name == "EnumerationAbortedException") { }
                catch (InvalidOperationException ex) when (ex.Message.Contains("retries while topology kept changing"))
                {
                    // MaxScanRetries exhaustion is a valid outcome under
                    // tight retry caps - count as completed for liveness.
                    progress.RecordPass();
                }
                catch (Exception ex) { failures.Add($"threw {ex.GetType().Name}: {ex.Message}"); }
            }
        });

        // The scanner must be provably mid-flight before the split starts, and
        // must complete a further pass after the swap commits, so the split is
        // genuinely overlapped rather than merely preceded by a fixed sleep.
        await progress.WaitForOnePassEachAsync("before starting the split");
        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/0");
        var beforeSwap = progress.Snapshot();
        await split.SplitAsync(0);
        await split.RunSplitPassAsync();
        Assert.That(await split.IsIdleAsync(), Is.True);
        await progress.WaitForFurtherPassEachAsync(beforeSwap, "after the split committed");

        cts.Cancel();
        await scanner;

        Assert.That(failures, Is.Empty,
            $"{failureHeading}:\n {string.Join("\n ", failures.Take(20))}");
    }

    /// <summary>
    /// Projects <see cref="ILattice.EntriesAsync"/> onto its keys so entry
    /// scans can reuse the shared key-ordering scan driver.
    /// </summary>
    private static async IAsyncEnumerable<string> EntryKeysAsync(ILattice tree)
    {
        await foreach (var kv in tree.ScanEntriesAsync()) yield return kv.Key;
    }

    [Test]
    public async Task KeysAsync_multipage_during_concurrent_split_yields_strictly_ascending_order()
    {
        var treeId = $"mp-fwd-{Guid.NewGuid():N}";
        await RunConcurrentSplitScanAsync(
            treeId, keyCount: 400,
            scan: t => t.KeysAsync(),
            orderViolation: (prev, k) => string.CompareOrdinal(prev, k) >= 0,
            expectedCount: 400);
    }

    [Test]
    public async Task KeysAsync_multipage_reverse_during_concurrent_split_yields_strictly_descending_order()
    {
        var treeId = $"mp-rev-{Guid.NewGuid():N}";
        await RunConcurrentSplitScanAsync(
            treeId, keyCount: 400,
            scan: t => t.KeysAsync(null, null, reverse: true),
            orderViolation: (prev, k) => string.CompareOrdinal(prev, k) <= 0,
            expectedCount: 400);
    }

    [Test]
    public async Task EntriesAsync_multipage_during_concurrent_split_yields_strictly_ascending_key_order()
    {
        var treeId = $"mp-ent-{Guid.NewGuid():N}";
        await RunConcurrentSplitScanAsync(
            treeId, keyCount: 400,
            scan: EntryKeysAsync,
            orderViolation: (prev, k) => string.CompareOrdinal(prev, k) >= 0,
            expectedCount: 400,
            failureHeading: "Ordering failures");
    }

    [Test]
    public async Task KeysAsync_range_bounded_during_concurrent_split_yields_strictly_ascending_in_range()
    {
        var treeId = $"mp-range-{Guid.NewGuid():N}";
        var start = $"mp-{100:D5}";
        var end = $"mp-{300:D5}";

        await RunConcurrentSplitScanAsync(
            treeId, keyCount: 400,
            scan: t => t.KeysAsync(start, end),
            orderViolation: (prev, k) => string.CompareOrdinal(prev, k) >= 0,
            expectedCount: 200,
            keyViolation: k => string.CompareOrdinal(k, start) < 0 || string.CompareOrdinal(k, end) >= 0
                ? $"out-of-range '{k}'"
                : null,
            failureHeading: "Range-scan ordering failures");
    }

    [Test]
    public async Task KeysAsync_prefetch_multipage_during_concurrent_split_yields_strictly_ascending_order()
    {
        var treeId = $"mp-pref-{Guid.NewGuid():N}";
        await RunConcurrentSplitScanAsync(
            treeId, keyCount: 400,
            scan: t => t.KeysAsync(null, null, reverse: false, prefetch: true),
            orderViolation: (prev, k) => string.CompareOrdinal(prev, k) >= 0,
            expectedCount: 400);
    }

    /// <summary>
    /// Issue #7161: a split leaves the moved rows on the old shard, which leaves them out of every
    /// page. A scan that knows the new map took each such page for another change of the topology,
    /// so a tree with more pages than retries could not be listed any more. The second split takes
    /// slots from the shard that the first one made.
    /// </summary>
    [Test]
    public async Task A_quiet_tree_is_listed_in_full_after_its_shards_were_split()
    {
        var treeId = $"mp-quiet-{Guid.NewGuid():N}";
        await _fixture.RegisterTreeAsync(treeId);
        var keys = (await SeedAsync(treeId, 400)).Keys.Order(StringComparer.Ordinal).ToArray();
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var registry = _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await SplitAsync(0);
        await SplitAsync((await registry.GetShardMapAsync(treeId))!.GetPhysicalShardIndices().Max());

        // A read of a moved key makes the routers take the new map. With the old one a scan
        // compares the two maps, and covers all moved slots in one retry.
        foreach (var key in keys) Assert.That(await tree.GetAsync(key), Is.Not.Null);

        string[] backwards = [.. keys.Reverse()];
        foreach (var prefetch in new[] { false, true })
        {
            Assert.That(await ListAsync(tree.ScanKeysAsync(prefetch: prefetch)), Is.EqualTo(keys));
            Assert.That(await ListAsync(tree.ScanKeysAsync(reverse: true, prefetch: prefetch)), Is.EqualTo(backwards));
            Assert.That(await ListAsync(tree.ScanEntriesAsync(prefetch: prefetch).Select(e => e.Key)), Is.EqualTo(keys));
            Assert.That(await ListAsync(tree.ScanEntriesAsync(reverse: true, prefetch: prefetch).Select(e => e.Key)), Is.EqualTo(backwards));
        }

        Assert.That(await ListAsync(tree.ScanKeysAsync(keys[20], keys[380])), Is.EqualTo(keys[20..380]));

        async Task SplitAsync(int shard)
        {
            var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/{shard}");
            await split.SplitAsync(shard);
            await split.RunSplitPassAsync();
            Assert.That(await split.IsIdleAsync(), Is.True);
        }

        static async Task<string[]> ListAsync(IAsyncEnumerable<string> scan) => await scan.ToArrayAsync();
    }

    [Test]
    public async Task KeysAsync_multipage_after_split_completes_yields_strictly_ascending_order()
    {
        // Regression guard for the final-stability code path: seed, split
        // and drain fully, THEN scan. All live-cursor drains plus
        // final-stability reconcile must still produce strict order under
        // multi-page pagination.
        var treeId = $"mp-post-{Guid.NewGuid():N}";
        var expected = await SeedAsync(treeId, 400);
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);

        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/0");
        await split.SplitAsync(0);
        await split.RunSplitPassAsync();
        Assert.That(await split.IsIdleAsync(), Is.True);

        var observed = new List<string>();
        await foreach (var k in tree.ScanKeysAsync()) observed.Add(k);

        Assert.Multiple(() =>
        {
            Assert.That(observed.Count, Is.EqualTo(expected.Count));
            for (int i = 1; i < observed.Count; i++)
                Assert.That(string.CompareOrdinal(observed[i - 1], observed[i]), Is.LessThan(0),
                    $"Not strictly ascending at index {i}: '{observed[i - 1]}' vs '{observed[i]}'");
        });
    }
}
