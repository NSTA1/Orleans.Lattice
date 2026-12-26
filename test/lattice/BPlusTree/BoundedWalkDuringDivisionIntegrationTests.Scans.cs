using System.Diagnostics.Metrics;
using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Counts and scans that meet a leaf while a write divides it (#6966).
/// </summary>
public sealed partial class BoundedWalkDuringDivisionIntegrationTests
{
    /// <summary>Where the pages of a scan end.</summary>
    public enum Pages
    {
        /// <summary>After every leaf: its leaf budget is one.</summary>
        EndOnEveryLeaf,

        /// <summary>After three rows.</summary>
        EndAfterThreeRows,

        /// <summary>At the end of the chain only.</summary>
        AreLong,
    }

    private static string ScanTree(string purpose, Pages pages, bool partWay, bool last) =>
        $"divide-scan-{purpose}-{pages}-{partWay}-{last}".ToLowerInvariant();

    private static void ConfigureScanTrees(ISiloBuilder siloBuilder)
    {
        foreach (var purpose in new[] { "held", "ends", "older", "older-root" })
        {
            foreach (var pages in Enum.GetValues<Pages>())
            {
                foreach (var partWay in new[] { false, true })
                {
                    foreach (var last in new[] { false, true })
                    {
                        siloBuilder.ConfigureLattice(ScanTree(purpose, pages, partWay, last), options =>
                        {
                            options.LeafHydrationResidentBytes = 64 * 1024;
                            options.MaxLeavesPerScanPage = pages == Pages.EndOnEveryLeaf ? 1 : 1000;
                            if (pages == Pages.EndAfterThreeRows)
                            {
                                options.KeysPageSize = 3;
                            }
                        });
                    }
                }
            }
        }
    }

    [Test]
    public async Task Counts_and_scans_beside_a_division_return_every_row_once(
        [Values] Pages pages, [Values] bool partWay, [Values] bool last)
    {
        var (tree, id, keys) = await CreateAsync(ScanTree("held", pages, partWay, last), partWay ? Large : null);
        var at = last ? "k-036" : "k-004";
        var write = await DivideAsync(tree, partWay ? Large : null, partWay, at);
        var all = keys.Concat(Enumerable.Range(0, LeafKeys).Select(i => $"{at}-{i}")).Order(StringComparer.Ordinal).ToArray();
        var from = $"{at}-6";
        var to = last ? "k-038" : "k-006";
        var inner = all.Where(key => string.CompareOrdinal(key, from) >= 0 && string.CompareOrdinal(key, to) < 0).ToArray();
        long orphans = 0;
        using var listener = MeterListening.StartForInstrument(
            LatticeMetrics.ScanChainRegressions,
            meter => meter.SetMeasurementEventCallback<long>((_, measurement, _, _) => Interlocked.Add(ref orphans, measurement)));

        await Assert.MultipleAsync(async () =>
        {
            Assert.That(await ListAsync(tree.ScanKeysAsync()), Is.EqualTo(all), "keys");
            Assert.That(await ListAsync(tree.ScanKeysAsync(reverse: true)), Is.EqualTo(all.Reverse()), "keys, reverse");
            Assert.That(await ListAsync(tree.ScanKeysAsync(from, to)), Is.EqualTo(inner), "keys inside the moving half");
            Assert.That(await ListAsync(tree.ScanKeysAsync(from, to, reverse: true)), Is.EqualTo(inner.Reverse()), "keys inside the moving half, reverse");
            Assert.That((await ListAsync(tree.ScanEntriesAsync())).Select(entry => entry.Key), Is.EqualTo(all), "entries");
            Assert.That((await ListAsync(tree.ScanEntriesAsync(reverse: true))).Select(entry => entry.Key), Is.EqualTo(all.Reverse()), "entries, reverse");
            Assert.That(await tree.CountAsync(), Is.EqualTo(all.Length), "count");
            Assert.That(await tree.CountAsync(from, to), Is.EqualTo(inner.Length), "count inside the moving half");
            var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0");
            Assert.That((await shard.GetDiagnosticsAsync(deep: false)).LiveKeys, Is.EqualTo(all.Length), "diagnostics");
        });
        Assert.That(orphans, Is.Zero, "a division was reported as an orphaned leaf");

        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);

        // The old leaf's answer rested on rows that are now the sibling's to change.
        await tree.SetAsync(from, "after"u8.ToArray());
        var after = (await ListAsync(tree.ScanEntriesAsync())).ToDictionary(entry => entry.Key, entry => entry.Value);
        Assert.That(after[from], Is.EqualTo("after"u8.ToArray()), "an answer given during the division was used again");
    }

    [Test]
    public async Task A_reverse_scan_returns_every_row_when_the_division_ends_between_its_two_leaves([Values] Pages pages)
    {
        // The scan reads the half-filled sibling first; the old leaf then narrows before the
        // scan reads it, so neither answer has the rows that were still to be moved.
        var (tree, _, keys) = await CreateAsync(ScanTree("ends", pages, true, false), Large);
        var write = await DivideAsync(tree, Large, partWay: true);
        DivisionHook.HoldReadOfDividingLeaf();
        var scan = ListAsync(tree.ScanKeysAsync(reverse: true));
        await DivisionHook.ReadHeld.WaitAsync(Limit);
        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);
        DivisionHook.ReleaseRead();

        var all = keys.Concat(Enumerable.Range(0, LeafKeys).Select(i => $"k-004-{i}")).Order(StringComparer.Ordinal);
        Assert.That(await scan.WaitAsync(Limit), Is.EqualTo(all.Reverse()));
    }

    [Test]
    public async Task A_write_and_a_delete_that_land_while_rows_move_decide_their_keys()
    {
        var (tree, _, keys) = await CreateAsync(ScanTree("ends", Pages.AreLong, true, true), Large);
        var write = await DivideAsync(tree, Large, partWay: true, at: "k-036");
        var moved = DivisionHook.MovedKeys.First(keys.Contains);
        var acknowledged = Task.WhenAll(tree.DeleteAsync(moved), tree.SetAsync("k-039", Encoding.UTF8.GetBytes("new")));
        if (await Task.WhenAny(acknowledged, Task.Delay(TimeSpan.FromSeconds(3))) != acknowledged)
        {
            DivisionHook.ReleaseDivision();
            await write.WaitAsync(Limit);
            await acknowledged.WaitAsync(Limit);
        }

        var entries = (await ListAsync(tree.ScanEntriesAsync())).ToDictionary(entry => entry.Key, entry => entry.Value);
        var reverse = (await ListAsync(tree.ScanEntriesAsync(reverse: true))).ToDictionary(entry => entry.Key, entry => entry.Value);
        Assert.Multiple(() =>
        {
            Assert.That(entries.Keys, Does.Not.Contain(moved));
            Assert.That(reverse.Keys, Does.Not.Contain(moved));
            Assert.That(entries["k-039"], Is.EqualTo("new"u8.ToArray()));
            Assert.That(reverse["k-039"], Is.EqualTo("new"u8.ToArray()));
        });
        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);
    }

    [Test]
    public async Task A_stepped_delete_of_keys_that_are_all_moving_deletes_them()
    {
        var (tree, _, _) = await CreateAsync($"divide-cursor-{Guid.NewGuid():N}");
        var write = await DivideAsync(tree);
        var cursor = await tree.OpenDeleteRangeCursorAsync("k-005", "k-008");

        var step = tree.DeleteRangeStepAsync(cursor, 100);
        await UntilAsync(() => Task.FromResult(step.IsCompleted), TimeSpan.FromSeconds(10));
        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);
        var progress = await step.WaitAsync(Limit);

        Assert.That(progress.IsComplete, Is.True);
        Assert.That(await PresentAsync(tree, ["k-005", "k-006", "k-007"]), Is.Empty, "reported complete, yet the keys are alive");
    }

    [Test]
    public async Task A_dividing_leaf_of_an_older_build_is_read_as_before()
    {
        var (tree, _, keys) = await CreateAsync(ScanTree("older", Pages.AreLong, false, false));
        DivisionHook.AnswerAsOlderLeaves();
        var write = await DivideAsync(tree);
        var all = keys.Concat(Enumerable.Range(0, LeafKeys).Select(i => $"k-004-{i}")).Order(StringComparer.Ordinal).ToArray();

        Assert.That(await ListAsync(tree.ScanKeysAsync()), Is.EqualTo(all));
        Assert.That(await ListAsync(tree.ScanKeysAsync(reverse: true)), Is.EqualTo(all.Reverse()));

        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);
    }

    [Test]
    public async Task A_shard_root_of_an_older_build_gets_from_a_dividing_leaf_what_it_gets_today([Values] bool last)
    {
        // v10.6.0 returns every row here: it reads the new sibling as a leaf of its own.
        var (tree, _, keys) = await CreateAsync(ScanTree("older-root", Pages.AreLong, false, last));
        DivisionHook.CallAsOlderShardRoots();
        var at = last ? "k-036" : "k-004";
        var write = await DivideAsync(tree, at: at);
        var all = keys.Concat(Enumerable.Range(0, LeafKeys).Select(i => $"{at}-{i}")).Order(StringComparer.Ordinal).ToArray();

        Assert.That(await ListAsync(tree.ScanKeysAsync()), Is.EqualTo(all));
        if (last)
        {
            Assert.That(await tree.CountAsync(), Is.EqualTo(all.Length));
        }
        else
        {
            Assert.That(await ListAsync(tree.ScanKeysAsync(reverse: true)), Is.EqualTo(all.Reverse()));
        }

        DivisionHook.ReleaseDivision();
        await write.WaitAsync(Limit);
    }

    private static async Task<List<T>> ListAsync<T>(IAsyncEnumerable<T> source)
    {
        var list = new List<T>();
        await foreach (var item in source)
        {
            list.Add(item);
        }

        return list;
    }
}
