using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;

namespace Orleans.Lattice.Benchmark.UpgradeOnTables;

/// <summary>
/// The writers, and what each key may hold. A key has one writer only. A confirmed call leaves one value; one that failed or got no answer
/// leaves what was there or what it wrote, until the next confirmed call on that key. Such a call can take effect later still, also after that one:
/// then the value has a stamp from after the confirmed call began. With an older stamp the confirmed one was lost.
/// </summary>
internal sealed class UpgradeWorkload(IGrainFactory grains)
{
    internal const string Points = "points", Batches = "batches", Atomics = "atomics", Counters = "counters";

    private const string None = "(none)";
    private readonly ConcurrentDictionary<(string Tree, string Key), string[]> _may = new();
    private readonly ConcurrentDictionary<(string Tree, string Key), (DateTimeOffset Began, DateTimeOffset Ended, string By)> _confirmedAt = new();
    private readonly ConcurrentDictionary<(string Tree, string Key), string[]> _unanswered = new();
    private int _late;
    private readonly ConcurrentDictionary<string, (long Sure, long Unsure)> _counts = new();
    private readonly ConcurrentBag<(string[] Keys, string Value, string[][] Before)> _undecided = [];
    private readonly ConcurrentDictionary<string, int> _faults = new();
    private long _confirmed, _failed, _longestGap;
    private long _lastConfirmed = Stopwatch.GetTimestamp();
    private volatile TaskCompletionSource? _paused;
    private int _running;
    private volatile bool _stop;
    private readonly List<Task> _writers = [];
    private UpgradeCounters? _counters;
    private readonly ConcurrentBag<(string Tree, string Key)> _wrongValues = [];

    /// <summary>The keys that were wrong since this was read last, counters too.</summary>
    internal List<(string Tree, string Key)> TakeWrong()
    {
        List<(string Tree, string Key)> wrong = [.. _wrongValues.Distinct(), .. InBatches.TakeWrong()];
        _wrongValues.Clear();
        return wrong;
    }

    /// <summary>The counters that batches and single calls increase.</summary>
    internal UpgradeCounters InBatches => _counters!;

    /// <summary>Call first: the writers of a fill begin side by side.</summary>
    internal UpgradeWorkload Prepare()
    {
        _counters = new(grains, TryAsync);
        return this;
    }

    /// <summary>The shards that are to be split by themselves, if the run has any.</summary>
    internal UpgradeHotShards? Hot { get; set; }

    /// <summary>How long the confirmed calls took since this was read last.</summary>
    internal string TakeDurations()
    {
        var calls = new List<double>();
        while (_durations.TryTake(out var one))
        {
            calls.Add(one);
        }

        calls.Sort();
        return calls.Count == 0 ? "none" : $"half within {calls[calls.Count / 2]:F0} ms, 99 in 100 within {calls[calls.Count * 99 / 100]:F0} ms, the longest {calls[^1] / 1000:F1} s, {calls.Count(static one => one > 5000)} over 5 s";
    }

    private readonly ConcurrentBag<double> _durations = [];

    private long _reads;

    /// <summary>How many reads beside the writes were answered since this was read last.</summary>
    internal long TakeReads() => Interlocked.Exchange(ref _reads, 0);

    /// <summary>
    /// One read of a key that was written once at least and is never deleted. It has to be there, and if it is a counter it has to hold what its writer had confirmed on it before the read was asked.
    /// A read that says otherwise for a moment only is told one by one; what is gone for good the check at the end of the step finds.
    /// </summary>
    internal async Task ReadAsync(string tree, string key, string? writer = null, long least = 0)
    {
        try
        {
            var began = DateTimeOffset.UtcNow;
            var held = Share(await grains.GetGrain<ILattice>(tree).GetAsync(key), writer);
            var ended = DateTimeOffset.UtcNow;
            Interlocked.Increment(ref _reads);
            if (held >= least)
            {
                return;
            }

            // How long is it gone? And for both ways to read it?
            List<string> after = [];
            var forGood = true;
            for (var i = 0; i < 5; i++)
            {
                var lattice = grains.GetGrain<ILattice>(tree);
                var (one, many) = (Share(await lattice.GetAsync(key), writer), Share((await lattice.GetManyAsync([key])).GetValueOrDefault(key), writer));
                after.Add($"{DateTimeOffset.UtcNow:ss.fff} {one}/{many}");
                forGood &= one < least && many < least;
                await Task.Delay(i * 20);
            }

            if (forGood)
            {
                Interlocked.Increment(ref _goneForGood);
                return;
            }

            var shard = (await grains.GetGrain<ILattice>(tree).GetRoutingAsync(forceRefresh: true)).Map.Resolve(key);
            _missing.Enqueue($"{tree}/{key} in shard {shard} was read {(held < 0 ? "as missing" : $"with {held} of {writer}, {least} were confirmed")}, asked {began:HH:mm:ss.fff}, answered {ended:HH:mm:ss.fff}; then {string.Join(", ", after)}");
        }
        catch (Exception ex)
        {
            NoteFault("read", ex);
            await Task.Delay(50);
        }
    }

    /// <summary>What a counter says of one writer, -1 if there is none. Of a key that is no counter: 0 if it is there.</summary>
    private static long Share(byte[]? value, string? writer) =>
        value is null ? -1 : writer is null ? 0 : JsonLatticeSerializer<GCounter>.Default.Deserialize(value).Increments.GetValueOrDefault(writer);

    /// <summary>Whether a write of a key in a hot shard was confirmed. One that was refused may have left nothing to read.</summary>
    internal bool IsConfirmed(string tree, string key) => tree == Points ? _confirmedAt.ContainsKey((tree, key)) : InBatches.IsConfirmed(tree, key, "s");

    private readonly ConcurrentQueue<string> _missing = new();
    private long _goneForGood;

    /// <summary>The reads since this was asked last that for a moment did not find what is there, and how many did not find it the next five times either.</summary>
    internal (List<string> Told, long ForGood) TakeMissing()
    {
        List<string> missing = [];
        while (_missing.TryDequeue(out var one))
        {
            missing.Add(one);
        }

        return (missing, Interlocked.Exchange(ref _goneForGood, 0));
    }

    // Without the numbers, which are different in each.
    private void NoteFault(string what, Exception ex) =>
        _faults.AddOrUpdate($"{what}: {ex.GetType().Name}: {System.Text.RegularExpressions.Regex.Replace(ex.Message.ReplaceLineEndings(" ")[..Math.Min(170, ex.Message.Length)], "[0-9]+", "#")}", 1, static (_, n) => n + 1);

    /// <summary>Which build has the silos, for what is confirmed now. A client does not see which silo has confirmed its call.</summary>
    internal string Build { get; set; } = "v10.6.0";

    internal long Confirmed => Interlocked.Read(ref _confirmed);

    internal long Failed => Interlocked.Read(ref _failed);

    /// <summary>How many keys the last check found with the value of a call that got no answer and took effect after a later one.</summary>
    internal int Late => _late;

    /// <summary>The calls that were not confirmed since this was read last, by what they failed with.</summary>
    internal List<KeyValuePair<string, int>> TakeFaults()
    {
        List<KeyValuePair<string, int>> faults = [.. _faults.OrderByDescending(static f => f.Value)];
        _faults.Clear();
        return faults;
    }

    /// <summary>The longest time in which no call was confirmed since this was read last.</summary>
    internal TimeSpan TakeLongestGap() => Stopwatch.GetElapsedTime(0, Interlocked.Exchange(ref _longestGap, 0));

    /// <summary>Fills the trees until their leaves have divided several times.</summary>
    internal async Task FillAsync(int keys)
    {
        await Parallel.ForEachAsync(Enumerable.Range(0, keys / 100), new ParallelOptions { MaxDegreeOfParallelism = 8 }, async (i, _) =>
            await WriteManyAsync(Batches, [.. Enumerable.Range(i * 100, 100).Select(static k => $"b{k:D6}")], "fill", atomic: false));
        await Parallel.ForEachAsync(Enumerable.Range(0, keys / 20), new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (i, _) =>
            await WriteAsync($"p{i % 4}-{i / 4:D6}", "fill"));
    }

    internal void Start(int keys)
    {
        Interlocked.Exchange(ref _longestGap, 0);
        foreach (var write in InBatches.Writers(() => Build).Concat(Hot?.Writers() ?? []))
        {
            _writers.Add(LoopAsync(write));
        }

        for (var w = 0; w < 4; w++)
        {
            var (writer, random) = (w, new Random(w));
            _writers.Add(LoopAsync(async round =>
            {
                // Four in ten calls write a new key, so that leaves go on dividing; one in ten deletes.
                var key = $"p{writer}-{(random.Next(10) < 4 ? keys + round : random.Next(keys / 80)):D6}";
                await WriteAsync(key, random.Next(10) == 0 ? null : $"{round}");
            }));
        }

        for (var w = 0; w < 2; w++)
        {
            var (writer, random) = (w, new Random(10 + w));
            _writers.Add(LoopAsync(round => WriteManyAsync(Batches,
                [.. Enumerable.Range(0, 50).Select(_ => random.Next(keys / 2) * 2 + writer).Distinct().Select(static k => $"b{k:D6}")], $"{round}", atomic: false)));
            _writers.Add(LoopAsync(round => WriteManyAsync(Atomics,
                [.. Enumerable.Range(0, random.Next(2, 21)).Select(_ => random.Next(2000)).Distinct().Select(k => $"a{writer}-{k:D5}")], $"{round}", atomic: true)));
            _writers.Add(LoopAsync(async round =>
            {
                var key = $"c{writer}-{random.Next(300):D4}";
                var amount = random.Next(1, 10);
                var sure = await TryAsync("count", () => grains.GetGrain<ILattice>(Counters).PnCounter(key).IncrementAsync($"{writer}-{round}", amount));
                _counts.AddOrUpdate(key, sure ? (amount, 0) : (0, amount), (_, c) => sure ? (c.Sure + amount, c.Unsure) : (c.Sure, c.Unsure + amount));
            }));
        }
    }

    internal async Task StopAsync()
    {
        _stop = true;
        await Task.WhenAll(_writers);
    }

    /// <summary>Holds the writers, reads every key back and compares.</summary>
    /// <returns>What is wrong, with the keys.</returns>
    internal async Task<(int Read, List<string> Wrong)> CheckAsync()
    {
        _paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        while (Volatile.Read(ref _running) > 0)
        {
            await Task.Delay(20);
        }

        // A call that got no answer can still end now, so what a key may hold is not narrowed to what it holds.
        var wrong = new ConcurrentBag<string>();
        var found = new ConcurrentDictionary<(string Tree, string Key), string>();
        var read = 0;
        _late = 0;
        foreach (var tree in _may.GroupBy(static m => m.Key.Tree))
        {
            await Parallel.ForEachAsync(tree.Chunk(100), new ParallelOptions { MaxDegreeOfParallelism = 8 }, async (keys, _) =>
            {
                var lattice = grains.GetGrain<ILattice>(tree.Key);
                var held = await RetryAsync(() => lattice.GetManyAsync([.. keys.Select(static k => k.Key.Key)]));
                foreach (var ((_, key), may) in keys)
                {
                    Interlocked.Increment(ref read);
                    var value = held.TryGetValue(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : None;
                    found[(tree.Key, key)] = value;
                    if (!may.Contains(value))
                    {
                        if (await CameLateAsync(lattice, tree.Key, key, value))
                        {
                            Interlocked.Increment(ref _late);
                            continue;
                        }

                        // By itself, too: another way to the same row.
                        var again = await RetryAsync(() => lattice.GetAsync(key));
                        _wrongValues.Add((tree.Key, key));
                        wrong.Add($"{tree.Key}/{key} holds {Short(value)}, by itself {Short(again is null ? None : Encoding.UTF8.GetString(again))}, may hold {string.Join(" or ", may.Select(Short))}, last confirmed {When(tree.Key, key)}");
                    }
                }
            });

            // A scan sees each key once and no other one.
            var scanned = new Dictionary<string, int>();
            await RetryAsync(async () =>
            {
                scanned.Clear();
                await foreach (var key in grains.GetGrain<ILattice>(tree.Key).ScanKeysAsync())
                {
                    scanned[key] = scanned.GetValueOrDefault(key) + 1;
                }

                return true;
            });
            foreach (var ((_, key), may) in tree)
            {
                var times = scanned.GetValueOrDefault(key);
                var got = found[(tree.Key, key)];
                if (times > 1 || (times == 0 && got != None && !may.Contains(None)) || (times == 1 && got == None && may is [None]))
                {
                    wrong.Add($"{tree.Key}/{key} is {times} times in a scan, may hold {string.Join(" or ", may.Select(Short))}, last confirmed {When(tree.Key, key)}");
                }
            }

            foreach (var key in scanned.Keys.Where(key => !_may.ContainsKey((tree.Key, key))))
            {
                wrong.Add($"{tree.Key}/{key} is in a scan and was never written");
            }
        }

        // Told once: from now on the key holds what it holds.
        foreach (var (place, value) in found)
        {
            _may.AddOrUpdate(place, [value], (_, may) => may.Contains(value) ? may : [value]);
        }

        // A batch without an answer is there as a whole or not at all, as far as nothing was written over it since.
        foreach (var batch in _undecided)
        {
            var there = batch.Keys.Count(key => found[(Atomics, key)] == batch.Value);
            var before = batch.Keys.Where((key, i) => batch.Before[i].Contains(found[(Atomics, key)])).Count();
            if (there > 0 && before > 0)
            {
                wrong.Add($"{Atomics}: the batch {Short(batch.Value)} is there in {there} keys and not in {before}");
            }
        }

        await Parallel.ForEachAsync(_counts, new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (count, _) =>
        {
            Interlocked.Increment(ref read);
            var value = await RetryAsync(() => grains.GetGrain<ILattice>(Counters).PnCounter(count.Key).ValueAsync());
            if (value < count.Value.Sure || value > count.Value.Sure + count.Value.Unsure)
            {
                _wrongValues.Add((Counters, count.Key));
                wrong.Add($"{Counters}/{count.Key} counts {value}, may count {count.Value.Sure}{(count.Value.Unsure > 0 ? $" to {count.Value.Sure + count.Value.Unsure}" : "")}");
            }
        });
        read += await InBatches.CheckAsync(wrong, RetryAsync);
        return (read, [.. wrong.Order(StringComparer.Ordinal)]);
    }

    private async Task<bool> CameLateAsync(ILattice lattice, string tree, string key, string value)
    {
        if (!_unanswered.TryGetValue((tree, key), out var late) || !late.Contains(value))
        {
            return false;
        }

        // A delete leaves no stamp to look at.
        var held = await RetryAsync(() => lattice.GetWithVersionAsync(key));
        return held.Value is null || held.Version.WallClockTicks >= _confirmedAt.GetValueOrDefault((tree, key)).Began.UtcTicks;
    }

    internal void Resume()
    {
        Interlocked.Exchange(ref _lastConfirmed, Stopwatch.GetTimestamp());
        var paused = _paused;
        _paused = null;
        paused?.TrySetResult();
    }

    private static string Short(string value) => value.Length > 40 ? value[..40] : value;

    private static byte[] Bytes(string value) => Encoding.UTF8.GetBytes(value);

    // Does not compress away, so that a batch can be too large for the packed form of the log.
    private static string Value(string key, string round) =>
        $"{key}@{round}:{Convert.ToHexString(System.Security.Cryptography.SHA512.HashData(Encoding.UTF8.GetBytes(key + round)))}";

    private Task LoopAsync(Func<int, Task> write) => Task.Run(async () =>
    {
        for (var round = 0; !_stop; round++)
        {
            Interlocked.Increment(ref _running);
            if (_paused is { } paused)
            {
                Interlocked.Decrement(ref _running);
                await paused.Task;
                continue;
            }

            try
            {
                await write(round);
            }
            finally
            {
                Interlocked.Decrement(ref _running);
            }
        }
    });

    internal async Task WriteAsync(string key, string? round)
    {
        var value = round is null ? None : Value(key, round);
        var lattice = grains.GetGrain<ILattice>(Points);
        var began = (DateTimeOffset.UtcNow, Build);
        Note(Points, key, value, began, await TryAsync(round is null ? "delete" : "set", () => round is null ? lattice.DeleteAsync(key) : lattice.SetAsync(key, Bytes(value))));
    }

    private async Task WriteManyAsync(string tree, string[] keys, string round, bool atomic)
    {
        // One value for all keys of an atomic batch, to tell it apart.
        var one = atomic ? Value(keys[0], round) : null;
        var entries = keys.Select(key => KeyValuePair.Create(key, Bytes(one ?? Value(key, round)))).ToList();
        var before = keys.Select(key => _may.GetValueOrDefault((tree, key), [None])).ToArray();
        var lattice = grains.GetGrain<ILattice>(tree);
        var began = (DateTimeOffset.UtcNow, Build);
        var sure = await TryAsync(atomic ? "atomic" : "batch", () => atomic ? lattice.SetManyAtomicAsync(entries) : lattice.SetManyAsync(entries));
        foreach (var key in keys)
        {
            Note(tree, key, one ?? Value(key, round), began, sure);
        }

        if (atomic && !sure)
        {
            _undecided.Add((keys, one!, before));
        }
    }

    private string When(string tree, string key) => _confirmedAt.TryGetValue((tree, key), out var at) ? $"{at.Began:HH:mm:ss.fff} to {at.Ended:HH:mm:ss.fff} by {at.By}" : "never";

    private void Note(string tree, string key, string value, (DateTimeOffset At, string By) began, bool sure)
    {
        if (sure)
        {
            _confirmedAt[(tree, key)] = (began.At, DateTimeOffset.UtcNow, began.By);
        }
        else
        {
            _unanswered.AddOrUpdate((tree, key), [value], (_, late) => [.. late, value]);
        }

        _may.AddOrUpdate((tree, key), sure ? [value] : [None, value], (_, may) => sure ? [value] : [.. may, value]);
    }

    private async Task<bool> TryAsync(string what, Func<Task> call)
    {
        var began = Stopwatch.GetTimestamp();
        try
        {
            await call();
            _durations.Add(Stopwatch.GetElapsedTime(began).TotalMilliseconds);
            Interlocked.Increment(ref _confirmed);
            var now = Stopwatch.GetTimestamp();
            var gap = now - Interlocked.Exchange(ref _lastConfirmed, now);
            for (var longest = Interlocked.Read(ref _longestGap); gap > longest; longest = Interlocked.Read(ref _longestGap))
            {
                Interlocked.CompareExchange(ref _longestGap, gap, longest);
            }

            return true;
        }
        catch (Exception ex)
        {
            Interlocked.Increment(ref _failed);
            NoteFault(what, ex);
            await Task.Delay(50);
            return false;
        }
    }

    private static async Task<T> RetryAsync<T>(Func<Task<T>> read)
    {
        for (var since = Stopwatch.GetTimestamp(); ;)
        {
            try
            {
                return await read();
            }
            catch (Exception) when (Stopwatch.GetElapsedTime(since) < TimeSpan.FromMinutes(10))
            {
                await Task.Delay(250);
            }
        }
    }

    public override string ToString() => string.Create(CultureInfo.InvariantCulture, $"{Confirmed} calls confirmed, {Failed} not");
}
