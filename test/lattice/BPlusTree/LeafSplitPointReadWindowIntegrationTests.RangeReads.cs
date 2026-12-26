using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed partial class LeafSplitPointReadWindowIntegrationTests
{
    /// <summary>
    /// Counts and scans issued one at a time while a batch write's division is held (#6966).
    /// A first division held at its link has no case: every call waits for the new root.
    /// </summary>
    [TestCase(SplitReadWindow.Transfer, Division.First)]
    [TestCase(SplitReadWindow.Transfer, Division.Later)]
    [TestCase(SplitReadWindow.Link, Division.Later)]
    public async Task Range_reads_while_a_batchs_division_is_held_cover_every_row(SplitReadWindow window, Division division)
    {
        var held = await HoldDivisionAsync("range", window, division, asyncCompletion: false, batchTrigger: true);
        await CheckRangeReadsAsync(held.Lattice, [.. Enumerable.Range(0, held.TriggerIndex + 1).Select(Key)], held.Trigger);
    }

    /// <summary>As above, for a leaf with a successor: its declared range has an upper bound.</summary>
    [TestCase(SplitReadWindow.Transfer)]
    [TestCase(SplitReadWindow.Link)]
    public async Task Range_reads_while_a_batch_divides_a_middle_leaf_cover_every_row(SplitReadWindow window)
    {
        var tree = TreeName("range-middle", window, Division.Later, asyncCompletion: false, batchTrigger: true);
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(tree, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = MaxLeafKeys });
        var lattice = _cluster.Client.GetGrain<ILattice>(tree);
        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{tree}/0");
        for (var i = 0; i <= MaxLeafKeys; i++)
            await lattice.SetAsync(Key(i), Value(i));
        await AwaitLinkedAsync(shard, 2, "the first division to link");
        var donor = (await ChainAsync(shard))[0];
        var rows = (await _cluster.Client.GetGrain<IBPlusLeafGrain>(donor).GetKeysAsync()).Count;
        var all = Enumerable.Range(0, MaxLeafKeys + 1).Select(Key).ToList();
        for (var i = 0; rows < MaxLeafKeys; i++, rows++)
        {
            await lattice.SetAsync($"k000-{i}", Value(i));
            all.Add($"k000-{i}");
        }

        ReadWindowHold.Arm(window, donor);
        var trigger = lattice.SetManyAsync([new("k000-9", Value(9))]);
        all.Add("k000-9");
        await ReadWindowHold.Entered.WaitAsync(HoldReachedTimeout);
        all.Sort(StringComparer.Ordinal);
        await CheckRangeReadsAsync(lattice, all, trigger);
    }

    private static async Task CheckRangeReadsAsync(ILattice lattice, List<string> all, Task trigger)
    {
        var end = all[^1] + "~";
        var wrong = new List<string>();
        async Task Check(string name, Func<Task<string>> read, string expected)
        {
            var task = read();
            var done = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(4))) == task;
            if (!done) { wrong.Add($"{name}: waited"); return; }
            var got = await task;
            if (got != expected) wrong.Add($"{name}: {got} instead of {expected}");
        }

        var forward = string.Join(',', all);
        var reverse = string.Join(',', Enumerable.Reverse(all));
        await Check("count", async () => (await lattice.CountAsync()).ToString(), all.Count.ToString());
        await Check("count range", async () => (await lattice.CountAsync("k", end)).ToString(), all.Count.ToString());
        await Check("keys", async () => string.Join(',', await ListAsync(lattice.ScanKeysAsync())), forward);
        await Check("keys to end", async () => string.Join(',', await ListAsync(lattice.ScanKeysAsync("k", end))), forward);
        await Check("keys reverse", async () => string.Join(',', await ListAsync(lattice.ScanKeysAsync(reverse: true))), reverse);
        await Check("keys reverse from end", async () => string.Join(',', await ListAsync(lattice.ScanKeysAsync("k", end, reverse: true))), reverse);
        await Check("keys to the moved half's end", async () => string.Join(',', await ListAsync(lattice.ScanKeysAsync("k", "k001"))), string.Join(',', all.Where(k => string.CompareOrdinal(k, "k001") < 0)));
        await Check("count to the moved half's end", async () => (await lattice.CountAsync("k", "k001")).ToString(), all.Count(k => string.CompareOrdinal(k, "k001") < 0).ToString());
        await Check("entries", async () => string.Join(',', (await ListAsync(lattice.ScanEntriesAsync())).Select(e => e.Key)), forward);
        var stillHeld = !ReadWindowHold.Released;
        ReadWindowHold.Release();
        await trigger;

        Assert.That(wrong, Is.Empty, $"still held: {stillHeld}");
    }

    private static async Task<List<T>> ListAsync<T>(IAsyncEnumerable<T> source)
    {
        var list = new List<T>();
        await foreach (var item in source)
            list.Add(item);
        return list;
    }
}
