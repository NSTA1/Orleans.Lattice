using System.Collections.Concurrent;
using System.Diagnostics;

namespace Orleans.Lattice.Benchmark.UpgradeOnTables;

/// <summary>
/// Counters that atomic batches and single calls increase side by side, in a tree that declares them (as a replicated tree does) and in one that does not. A writer has a replica name of its own, and a counter
/// is increased by one writer of batches and one of single calls. What was confirmed is the least a writer's share may be; a call that failed or got no answer may count or not.
/// </summary>
internal sealed class UpgradeCounters(IGrainFactory grains, Func<string, Func<Task>, Task<bool>> tryAsync)
{
    internal const string Declared = "declaredcounters", Free = "freecounters";

    private const int Keys = 400;
    private readonly ConcurrentDictionary<(string Tree, string Key, string Replica), Count> _counts = new();
    private volatile bool _noBatches;
    private int _openBatches;
    private long _batches;
    private readonly ConcurrentDictionary<string, (long Made, long Lost, long Amount, long LostAmount)> _phase = new();
    private readonly ConcurrentBag<(string Tree, string Key)> _wrong = [];

    /// <summary>For each tree and kind of counter, how many increases were confirmed since this was read last, and how many shares the checks since then found too small.</summary>
    internal List<string> TakePhase()
    {
        List<string> told = [.. _phase.OrderBy(static p => p.Key, StringComparer.Ordinal).Select(static p => $"{p.Key}: {p.Value.Made} increases confirmed, {p.Value.Lost} shares too small, {p.Value.Lost * 10_000.0 / Math.Max(1, p.Value.Made):F2} for 10,000; {p.Value.LostAmount} lost of {p.Value.Amount} added, {p.Value.LostAmount * 100.0 / Math.Max(1, p.Value.Amount):F2} %")];
        _phase.Clear();
        return told;
    }

    /// <summary>The counters that were wrong since this was read last.</summary>
    internal List<(string Tree, string Key)> TakeWrong()
    {
        List<(string Tree, string Key)> wrong = [.. _wrong.Distinct()];
        _wrong.Clear();
        return wrong;
    }

    /// <summary>A counter that is there for certain, for a reader, and what one of its writers has confirmed on it at least.</summary>
    internal (string Tree, string Key, string Writer, long Least)? SomeConfirmed(Random random)
    {
        for (var i = 0; i < 20; i++)
        {
            var (tree, writer) = (random.Next(2) == 0 ? Declared : Free, random.Next(4));
            var (key, replica) = random.Next(2) == 0 ? ($"n{writer}-{random.Next(Keys):D4}", $"s{writer}") : ($"o{writer}-{random.Next(Keys):D4}", $"o{writer}");
            if (_counts.TryGetValue((tree, key, replica), out var count) && count.Sure is > 0 and var least)
            {
                return (tree, key, replica, least);
            }
        }

        return null;
    }

    internal bool IsConfirmed(string tree, string key, string replica) => _counts.TryGetValue((tree, key, replica), out var count) && count.Sure > 0;

    private static string KindOf(string tree, string key) => $"{tree} {key[0] switch { 'o' => "with one writer", 'g' => "in hot shards with one writer", 'h' => "in hot shards with two writers", 'm' => "that many batches increase at once", 'q' => "made from step (b) on", _ => "with two writers" }}";

    /// <summary>The batches confirmed so far.</summary>
    internal long Batches => Interlocked.Read(ref _batches);

    /// <summary>How long a writer of batches waits at least before the next one, in milliseconds. The silos refuse batches that come too fast for the list of those that were decided lately.</summary>
    internal int BatchPause { get; set; } = 200;

    /// <summary>How many writers of single increases share each of the counters that batches increase too.</summary>
    internal int Singles { get; set; } = 1;

    /// <summary>The writers' loops. Each call makes one write.</summary>
    internal IEnumerable<Func<int, Task>> Writers(Func<string> build)
    {
        foreach (var tree in new[] { Declared, Free })
        {
            for (var w = 0; w < 4; w++)
            {
                var (writer, batch, single) = (w, new Random(100 + w), new Random(200 + w));
                yield return round => BatchAsync(tree, $"n{writer}", $"b{writer}", batch, build());
                for (var more = 0; more < Singles; more++)
                {
                    var (replica, random) = ($"{(char)('s' + more)}{writer}", more == 0 ? single : new Random(1000 + (10 * more) + w));
                    yield return async round =>
                    {
                        await Task.Delay(random.Next(10, 60));
                        await IncreaseAsync(tree, $"n{writer}", replica, random, build());
                    };
                }

                // These have one writer, and one call after the other. v10.6.0 by itself loses single calls beside a batch in a tree that declares nothing, which hides what an upgrade loses.
                var one = new Random(300 + w);
                yield return round => one.Next(2) == 0 ? BatchAsync(tree, $"o{writer}", $"o{writer}", one, build()) : IncreaseAsync(tree, $"o{writer}", $"o{writer}", one, build());
            }
        }
    }

    private Task IncreaseAsync(string tree, string keys, string replica, Random random, string build) => IncreaseAsync(tree, $"{keys}-{random.Next(Keys):D4}", replica, random.Next(1, 10), build);

    internal async Task IncreaseAsync(string tree, string key, string replica, int amount, string build)
    {
        var at = DateTimeOffset.UtcNow;
        Note(tree, key, replica, await tryAsync("increase", () => grains.GetGrain<ILattice>(tree).GCounter(key).IncrementAsync(replica, amount)), amount, $"{at:HH:mm:ss.f} {build} alone");
    }

    /// <summary>Holds the batches back and waits until none is open: what remains is then no batch that a stopped silo left half done.</summary>
    internal async Task HoldBatchesAsync()
    {
        _noBatches = true;
        while (Volatile.Read(ref _openBatches) > 0)
        {
            await Task.Delay(20);
        }
    }

    internal void LetBatchesGo() => _noBatches = false;

    /// <summary>Compares each writer's share of each counter. Call while nothing is written.</summary>
    internal async Task<int> CheckAsync(ConcurrentBag<string> wrong, Func<Func<Task<GCounter>>, Task<GCounter>> retryAsync)
    {
        ConcurrentDictionary<(string Tree, string Key), IReadOnlyDictionary<string, long>> held = new();
        await Parallel.ForEachAsync(_counts, new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (one, _) =>
        {
            var ((tree, key, replica), count) = one;
            var counter = await retryAsync(() => grains.GetGrain<ILattice>(tree).GCounter(key).GetAsync());
            held[(tree, key)] = counter.Increments;
            var value = counter.Increments.GetValueOrDefault(replica);
            if (value < count.Sure || value > count.Sure + count.Unsure)
            {
                _wrong.Add((tree, key));
                if (value < count.Sure)
                {
                    _phase.AddOrUpdate(KindOf(tree, key), (0, 1, 0, count.Sure - value), (_, p) => p with { Lost = p.Lost + 1, LostAmount = p.LostAmount + count.Sure - value });
                }

                wrong.Add($"{tree}/{key} counts {value} of {replica}, {(value < count.Sure ? $"{count.Sure - value} LOST" : $"{value - count.Sure - count.Unsure} too much")}, may count {count.Sure} to {count.Sure + count.Unsure}; the last: {count}");
                count.Sure = value; // Told once.
                count.Unsure = 0;
            }
        });

        // A scan has to say the same as the reads by key: each counter once, with the same shares.
        foreach (var tree in new[] { Declared, Free })
        {
            var scanned = await ScanAsync(tree);
            foreach (var ((_, key), shares) in held.Where(one => one.Key.Tree == tree))
            {
                var times = scanned.GetValueOrDefault(key, []);
                if (times.Count > 1 || (times.Count == 0 && shares.Count > 0))
                {
                    wrong.Add($"{tree}/{key} is {times.Count} times in a scan, by itself it holds {Short(shares)}");
                }
                else if (times.Count == 1 && !(times[0].Count == shares.Count && shares.All(share => times[0].GetValueOrDefault(share.Key) == share.Value)))
                {
                    wrong.Add($"{tree}/{key} holds {Short(times[0])} in a scan, by itself {Short(shares)}");
                }
            }
        }

        return _counts.Count;
    }

    private static string Short(IReadOnlyDictionary<string, long> shares) => $"{{{string.Join(", ", shares.Select(static one => $"{one.Key}:{one.Value}"))}}}";

    private async Task<Dictionary<string, List<IReadOnlyDictionary<string, long>>>> ScanAsync(string tree)
    {
        for (var attempt = 1; ; attempt++)
        {
            Dictionary<string, List<IReadOnlyDictionary<string, long>>> scanned = [];
            try
            {
                await foreach (var (key, value) in grains.GetGrain<ILattice>(tree).ScanEntriesAsync())
                {
                    (scanned.TryGetValue(key, out var times) ? times : scanned[key] = []).Add(JsonLatticeSerializer<GCounter>.Default.Deserialize(value).Increments);
                }

                return scanned;
            }
            catch (Exception) when (attempt < 60)
            {
                await Task.Delay(1000);
            }
        }
    }

    private async Task BatchAsync(string tree, string from, string replica, Random random, string build)
    {
        await Task.Delay(random.Next(BatchPause, 3 * BatchPause));
        await BatchAsync(tree, [.. Enumerable.Range(0, random.Next(2, 6)).Select(_ => $"{from}-{random.Next(Keys):D4}").Distinct()], replica, random.Next(1, 10), build);
    }

    internal async Task BatchAsync(string tree, string[] keys, string replica, int amount, string build)
    {
        Interlocked.Increment(ref _openBatches);
        try
        {
            if (_noBatches)
            {
                return;
            }

            var at = DateTimeOffset.UtcNow;
            var sent = false;
            var sure = await tryAsync("batch of increases", async () =>
            {
                var lattice = grains.GetGrain<ILattice>(tree);
                var batch = grains.BeginAtomicWrite($"{tree}-{replica}-{Guid.NewGuid():N}").ForTree(tree);
                foreach (var key in keys)
                {
                    batch.Set(await lattice.GCounter(key).StageIncrementAsync(replica, amount));
                }

                sent = true;
                if (await batch.CommitAsync() != CrossTreeAtomicWriteOutcome.Committed)
                {
                    throw new InvalidOperationException("The batch was not committed.");
                }
            });
            foreach (var key in sent ? keys : [])
            {
                Note(tree, key, replica, sure, amount, $"{at:HH:mm:ss.f}-{DateTimeOffset.UtcNow:ss.f} {build} batch of {keys.Length}");
            }

            if (sure)
            {
                Interlocked.Increment(ref _batches);
            }
        }
        finally
        {
            Interlocked.Decrement(ref _openBatches);
        }
    }

    private void Note(string tree, string key, string replica, bool sure, int amount, string what)
    {
        if (sure)
        {
            _phase.AddOrUpdate(KindOf(tree, key), (1, 0, amount, 0), (_, p) => p with { Made = p.Made + 1, Amount = p.Amount + amount });
        }

        _counts.GetOrAdd((tree, key, replica), static _ => new()).Note(sure, amount, what);
    }

    private sealed class Count
    {
        private readonly Queue<string> _last = [];

        internal long Sure { get; set; }

        internal long Unsure { get; set; }

        internal void Note(bool sure, int amount, string what)
        {
            lock (_last)
            {
                (Sure, Unsure) = sure ? (Sure + amount, Unsure) : (Sure, Unsure + amount);
                _last.Enqueue($"{(sure ? "+" : "?")}{amount} {what}");
                if (_last.Count > 12)
                {
                    _last.Dequeue();
                }
            }
        }

        public override string ToString() => string.Join(", ", _last);
    }
}
