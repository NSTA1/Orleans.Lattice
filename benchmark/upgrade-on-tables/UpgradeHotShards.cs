using System.Collections.Concurrent;
using System.Diagnostics;
using Azure.Data.Tables;

namespace Orleans.Lattice.Benchmark.UpgradeOnTables;

/// <summary>
/// Shards that get so many calls that the silos split them by themselves, as a busy host's do with default settings. Each step heats shards that were cold before: one that has been split is left alone for some minutes.
/// Half of the counters in them get single calls only, the other half batches too. No key has two writers of the same kind.
/// </summary>
internal sealed class UpgradeHotShards(IGrainFactory grains, UpgradeWorkload work)
{
    private const int Steps = 3, ShardsPerStep = 2, KeysPerShard = 1400, Written = 720, Loops = 6, Readers = 10;

    private static readonly string[] Trees = [UpgradeWorkload.Points, UpgradeCounters.Declared, UpgradeCounters.Free];

    private static readonly string[] AllTrees = [.. Trees, UpgradeWorkload.Batches, UpgradeWorkload.Atomics, UpgradeWorkload.Counters];

    private readonly Dictionary<(string Tree, int Step, int Shard), string[]> _keys = [];

    /// <summary>A few counters that many batches increase at the same time.</summary>
    private readonly Dictionary<(string Tree, int Step, int Shard), string[]> _shared = [];
    private readonly ConcurrentQueue<string> _events = new();
    private readonly Dictionary<string, HashSet<int>> _shards = [];
    private readonly Dictionary<(string Tree, int Shard), DateTimeOffset> _splitting = [];
    private readonly Dictionary<string, double> _busiest = [];
    private int _splits, _folds, _leaves;
    private TimeSpan _longestSplit;
    private volatile bool _stop;
    private Task _watch = Task.CompletedTask;

    /// <summary>Which shards are hot now.</summary>
    internal int Step { get; set; }

    /// <summary>Writes as many keys into each of the shards as one needs before it is split.</summary>
    internal async Task FillAsync()
    {
        foreach (var tree in Trees)
        {
            var map = (await grains.GetGrain<ILattice>(tree).GetRoutingAsync(forceRefresh: true)).Map;
            for (var step = 0; step < Steps; step++)
            {
                for (var n = 0; n < ShardsPerStep; n++)
                {
                    var shard = 5 + (step * 20) + (n * 9);
                    _keys[(tree, step, n)] = [.. Enumerable.Range(0, int.MaxValue).Select(static i => $"{(i % 2 == 0 ? 'g' : 'h')}{i:D7}").Where(key => map.Resolve(key) == shard).Take(KeysPerShard)];
                    _shared[(tree, step, n)] = [.. Enumerable.Range(0, int.MaxValue).Select(static i => $"m{i:D7}").Where(key => map.Resolve(key) == shard).Take(4)];
                }
            }
        }

        // All shards side by side: one takes its writes one after the other.
        var all = _keys.SelectMany(static one => one.Value.Select((key, i) => (one.Key.Tree, Key: key, Order: i))).OrderBy(static one => one.Order);
        await Parallel.ForEachAsync(all, new ParallelOptions { MaxDegreeOfParallelism = 64 }, async (one, _) => await WriteAsync(one.Tree, one.Key, 1, "fill"));
    }

    private Task WriteAsync(string tree, string key, int amount, string round) =>
        tree == UpgradeWorkload.Points ? work.WriteAsync(key, round) : work.InBatches.IncreaseAsync(tree, key, "s", amount, work.Build);

    /// <summary>How many readers ask for the counters outside the hot shards all the time. They keep every leaf awake; with none, a leaf is asked for an increase now and then only.</summary>
    internal int CounterReaders { get; init; } = 16;

    /// <summary>How many writers make new counters from step (b) on, so that leaves of all shards divide, first while both versions run and then with this one alone.</summary>
    internal int Growing { get; init; }

    /// <summary>How many writers of batches increase the same few counters of a tree at once. They soon fill the list of the batches decided lately, and then the silos refuse most other batches too.</summary>
    internal int Crowd { get; init; } = 10;

    /// <summary>The writers' loops. Each call makes one write.</summary>
    internal IEnumerable<Func<int, Task>> Writers()
    {
        for (var l = 0; l < CounterReaders; l++)
        {
            var random = new Random(800 + l);
            yield return async _ =>
            {
                if (work.InBatches.SomeConfirmed(random) is { } one)
                {
                    await work.ReadAsync(one.Tree, one.Key, one.Writer, one.Least);
                }

                await Task.Delay(2);
            };
        }

        for (var l = 0; l < Growing; l++)
        {
            var (writer, random) = (l, new Random(900 + l));
            yield return async round =>
            {
                if (Step == 0)
                {
                    await Task.Delay(200);
                    return;
                }

                // Slowly: every one of them is read back after each step.
                await Task.Delay(100);
                await work.InBatches.IncreaseAsync(round % 2 == 0 ? UpgradeCounters.Declared : UpgradeCounters.Free, $"q{writer:D2}-{round:D6}", "q", random.Next(1, 10), work.Build);
            };
        }

        foreach (var tree in Trees)
        {
            for (var n = 0; n < ShardsPerStep; n++)
            {
                for (var l = 0; l < Loops; l++)
                {
                    var (shard, loop, random) = (n, l, new Random(400 + (n * Loops) + l));
                    yield return round =>
                    {
                        var keys = _keys[(tree, Step, shard)];
                        return WriteAsync(tree, keys[(random.Next(Written / Loops) * Loops) + loop], random.Next(1, 10), $"{loop}-{round}");
                    };
                }
                // On tables a shard takes some 60 single writes a second. It is its readers that make it hot.
                for (var l = 0; l < Readers; l++)
                {
                    var (shard, random) = (n, new Random(600 + (n * Readers) + l));
                    yield return async _ =>
                    {
                        var keys = _keys[(tree, Step, shard)];
                        // Not in the leaves that are written to, where a read waits for the writes before it.
                        var key = keys[random.Next(Written + 100, keys.Length)];
                        if (work.IsConfirmed(tree, key))
                        {
                            await work.ReadAsync(tree, key);
                        }

                        await Task.Delay(2);
                    };
                }
            }

            if (tree == UpgradeWorkload.Points)
            {
                continue;
            }

            // Each batch writes to both of the step's shards.
            for (var l = 0; l < Crowd; l++)
            {
                var (writer, random) = (l, new Random(700 + l));
                yield return async _ =>
                {
                    await Task.Delay(random.Next(200, 1000));
                    var keys = _shared[(tree, Step, 0)].Concat(_shared[(tree, Step, 1)]).ToArray();
                    random.Shuffle(keys);
                    await work.InBatches.BatchAsync(tree, keys[..random.Next(2, 9)], $"m{writer}", random.Next(1, 10), work.Build);
                };
            }

            for (var l = 0; l < 2; l++)
            {
                var (loop, random) = (l, new Random(500 + l));
                yield return async round =>
                {
                    await Task.Delay(random.Next(700, 1500));
                    var keys = Enumerable.Range(0, 4).Select(i => _keys[(tree, Step, i % ShardsPerStep)].Where(static key => key[0] == 'h').ElementAt((random.Next(Written / 4) * 2) + loop)).Distinct().ToArray();
                    await work.InBatches.BatchAsync(tree, keys, "b", random.Next(1, 10), work.Build);
                };
            }
        }
    }

    internal void Watch() => _watch = Task.Run(async () =>
    {
        while (!_stop)
        {
            foreach (var tree in AllTrees)
            {
                try
                {
                    await LookAsync(tree);
                }
                catch (Exception)
                {
                    // A silo is being replaced. The next look tells.
                }
            }

            await Task.Delay(2000);
        }
    });

    internal Task StopWatchingAsync()
    {
        _stop = true;
        return _watch;
    }

    private async Task LookAsync(string tree)
    {
        var lattice = grains.GetGrain<ILattice>(tree);
        HashSet<int> now = [.. (await lattice.GetRoutingAsync(forceRefresh: true)).Map.GetPhysicalShardIndices()];
        if (_shards.TryGetValue(tree, out var before))
        {
            foreach (var shard in now.Except(before))
            {
                Interlocked.Increment(ref _splits);
                _events.Enqueue($"{DateTimeOffset.UtcNow:HH:mm:ss} {tree} has the new shard {shard}");
            }

            foreach (var shard in before.Except(now))
            {
                Interlocked.Increment(ref _folds);
                _events.Enqueue($"{DateTimeOffset.UtcNow:HH:mm:ss} {tree} has no shard {shard} any more");
            }
        }

        _shards[tree] = now;
        if (!Trees.Contains(tree))
        {
            return;
        }

        foreach (var shard in (await lattice.DiagnoseAsync()).Shards)
        {
            lock (_busiest)
            {
                _busiest[tree] = Math.Max(shard.OpsPerSecond, _busiest.GetValueOrDefault(tree));
            }

            if (shard.SplitInProgress)
            {
                _splitting.TryAdd((tree, shard.ShardIndex), DateTimeOffset.UtcNow);
            }
            else if (_splitting.Remove((tree, shard.ShardIndex), out var since))
            {
                var took = DateTimeOffset.UtcNow - since;
                _longestSplit = took > _longestSplit ? took : _longestSplit;
                _events.Enqueue($"{DateTimeOffset.UtcNow:HH:mm:ss} {tree}/{shard.ShardIndex} is no longer splitting or folding, after {took.TotalSeconds:F0} s");
            }
        }
    }

    /// <summary>What the trees did since this was asked last.</summary>
    internal async Task<(int Splits, List<string> Told)> TakeAsync()
    {
        var (splits, folds) = (Interlocked.Exchange(ref _splits, 0), Interlocked.Exchange(ref _folds, 0));
        var before = _leaves;
        _leaves = await CountLeavesAsync();
        string busiest;
        lock (_busiest)
        {
            busiest = string.Join(", ", _busiest.Select(static one => $"{one.Key} {one.Value:F0}"));
            _busiest.Clear();
        }

        List<string> told =
        [
            $"shards: {splits} splits, {folds} folds, the longest under way for {_longestSplit.TotalSeconds:F0} s, {_splitting.Count} under way now ({string.Join(", ", _splitting.Select(static one => $"{one.Key.Tree}/{one.Key.Shard} since {one.Value:HH:mm:ss}"))}); calls a second in the busiest shard: {busiest}",
            $"leaves: {_leaves} are stored, {_leaves - before} more than at the step before",
        ];
        _longestSplit = default;
        while (_events.TryDequeue(out var one))
        {
            told.Add($"   {one}");
        }

        return (splits, told);
    }

    private static async Task<int> CountLeavesAsync()
    {
        var leaves = new HashSet<string>(StringComparer.Ordinal);
        await foreach (var row in UpgradeStorage.Client().GetTableClient(UpgradeStorage.State).QueryAsync<TableEntity>(static row => row.PartitionKey.CompareTo("upgrade_bplusleaf") >= 0 && row.PartitionKey.CompareTo("upgrade_bplusleag") < 0, select: ["PartitionKey"]))
        {
            leaves.Add(row.PartitionKey);
        }

        return leaves.Count;
    }
}
