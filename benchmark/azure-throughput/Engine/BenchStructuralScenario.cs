using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using Orleans.Lattice;

namespace VehicleFleetSimulator.AzureThroughput.Engine;

/// <summary>
/// Runs the structural scenario (#6947) that <see cref="BenchStructuralSettings"/> describes and
/// reports the latency, the failures and the throughput of every operation it makes.
/// </summary>
/// <remarks>
/// The writers are closed loops, so a slower operation lowers their throughput. The background
/// is an open loop: an operation is issued when it is due whatever the cluster is doing, so a
/// stall shows as latency rather than as fewer samples.
/// </remarks>
internal sealed class BenchStructuralScenario
{
    /// <summary>Background operations in flight at most, per kind; a due one beyond it is counted as shed.</summary>
    internal const int BackgroundConcurrency = 64;

    /// <summary>The acknowledged batches the read-back picks from, newest last.</summary>
    internal const int RecentBatches = 64;

    /// <summary>Keys per multi-key read-back.</summary>
    internal const int ReadBackManyKeys = 16;

    private const int FollowedMisses = 200;
    private static readonly TimeSpan FollowMissFor = TimeSpan.FromSeconds(10);
    private const int SagaKeys = 4;
    private const int ScanSlices = 16;
    private const int SeedChunk = 256;

    private readonly BenchStructuralSettings _settings;
    private readonly Func<int, ILattice> _latticeFor;
    private readonly Action<string> _log;
    private readonly TimeSpan _steadyFrom;
    private readonly ConcurrentDictionary<string, OpStats> _ops = new(StringComparer.Ordinal);
    private readonly (string Prefix, long FirstKey, long At)[] _recent = new (string, long, long)[RecentBatches];
    private readonly ConcurrentBag<Task> _follows = [];
    private long _acknowledged;
    private long _next;
    private long _keysWritten;
    private double _activeSec;
    private volatile bool _steady;

    /// <summary>
    /// Creates a scenario. <paramref name="latticeFor"/> spreads calls over the producer's
    /// clients, and latency is reported from <paramref name="steadyFrom"/> into the run.
    /// </summary>
    public BenchStructuralScenario(BenchStructuralSettings settings, Func<int, ILattice> latticeFor, Action<string> log, TimeSpan steadyFrom)
    {
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(latticeFor);
        ArgumentNullException.ThrowIfNull(log);
        _settings = settings;
        _latticeFor = latticeFor;
        _log = log;
        _steadyFrom = steadyFrom;
    }

    /// <summary>Writes the keys the background works on.</summary>
    public async Task PrepareAsync(CancellationToken ct)
    {
        for (var from = 0; from < _settings.BackgroundKeys; from += SeedChunk)
        {
            var chunk = new List<KeyValuePair<string, byte[]>>(SeedChunk);
            for (var i = from; i < Math.Min(from + SeedChunk, _settings.BackgroundKeys); i++)
            {
                chunk.Add(new(BackgroundKey(i), Value(64)));
            }

            await Lattice().SetManyAsync(chunk, ct).ConfigureAwait(false);
        }
    }

    /// <summary>Runs the writers and the background for <paramref name="duration"/>, then waits for what is in flight.</summary>
    public async Task RunAsync(TimeSpan duration, CancellationToken ct)
    {
        var started = Stopwatch.GetTimestamp();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        stop.CancelAfter(duration);
        var steady = MarkSteadyAsync(stop.Token);
        var isSplitBatch = _settings.Kind == BenchStructuralKind.SplitBatch;
        var background = new[]
        {
            BackgroundAsync("read-back", isSplitBatch ? _settings.ReadBackRatePerSec : 0, ReadBackAsync, stop.Token, AnyAcknowledged),
            BackgroundAsync("read-back-many", isSplitBatch ? _settings.ReadBackManyRatePerSec : 0, ReadBackManyAsync, stop.Token, AnyAcknowledged),
            BackgroundAsync("get-or-set", isSplitBatch ? _settings.GetOrSetRatePerSec : 0, GetOrSetAsync, stop.Token, AnyAcknowledged),
            BackgroundAsync("read", _settings.ReadRatePerSec, ReadAsync, stop.Token),
            BackgroundAsync("write", _settings.WriteRatePerSec, WriteAsync, stop.Token),
            BackgroundAsync("scan", _settings.ScanRatePerSec, ScanAsync, stop.Token),
            BackgroundAsync("saga", _settings.SagaRatePerSec, SagaAsync, stop.Token),
        };
        var writers = new Task[_settings.Writers];
        for (var w = 0; w < writers.Length; w++)
        {
            writers[w] = isSplitBatch
                ? SplitBatchesAsync(w, stop.Token)
                : RangeDeletesAsync(w, stop.Token);
        }

        await Task.WhenAll(writers).ConfigureAwait(false);
        _activeSec = Stopwatch.GetElapsedTime(started).TotalSeconds;
        await Task.WhenAll(background).ConfigureAwait(false);
        await Task.WhenAll(_follows).ConfigureAwait(false);
        await steady.ConfigureAwait(false);
    }

    /// <summary>Writes one line per operation and outcome, then the throughput.</summary>
    public void ReportFinal()
    {
        foreach (var (name, stats) in _ops.OrderBy(static p => p.Key, StringComparer.Ordinal))
        {
            var summary = stats.Latency.Steady();
            _log(string.Create(CultureInfo.InvariantCulture,
                $"[producer] structural-final op={name} count={summary.Count} p50Ms={summary.P50Ms:0.000} p90Ms={stats.Latency.SteadyQuantileMs(0.90):0.000} p99Ms={summary.P99Ms:0.000} maxMs={summary.MaxMs:0.000} total={stats.Completed} failed={stats.Failed} shed={stats.Shed} absent={stats.Absent}{(stats.Keys > 0 ? $" keys={stats.Keys}" : "")}"));
            foreach (var (failure, count) in stats.Failures.OrderBy(static p => p.Key, StringComparer.Ordinal))
            {
                _log(string.Create(CultureInfo.InvariantCulture, $"[producer] structural-failures op={name} class={failure} count={count}"));
            }
        }

        var keys = Interlocked.Read(ref _keysWritten);
        _log(string.Create(CultureInfo.InvariantCulture,
            $"[producer] structural-summary {_settings.Describe()} keysWritten={keys} activeSec={_activeSec:0.0} keysPerSec={(_activeSec > 0 ? keys / _activeSec : 0):0.0}"));
    }

    private static string BackgroundKey(int index) => string.Create(CultureInfo.InvariantCulture, $"bg/{index:x8}");

    private static byte[] Value(int bytes)
    {
        var value = new byte[bytes];
        Random.Shared.NextBytes(value);
        return value;
    }

    private ILattice Lattice() => _latticeFor((int)(Interlocked.Increment(ref _next) & int.MaxValue));

    private OpStats Stats(string op)
    {
        var stats = _ops.GetOrAdd(op, static _ => new OpStats());

        // An operation first made after the steady window opened starts out steady.
        if (_steady)
        {
            stats.Latency.MarkSteady();
        }

        return stats;
    }

    private async Task MarkSteadyAsync(CancellationToken stop)
    {
        try
        {
            await Task.Delay(_steadyFrom, stop).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        _steady = true;
    }

    private async Task SplitBatchesAsync(int writer, CancellationToken stop)
    {
        for (var batch = 0L; !stop.IsCancellationRequested; batch++)
        {
            await WriteBatchAsync(string.Create(CultureInfo.InvariantCulture, $"s{writer:x2}/"), batch).ConfigureAwait(false);
        }
    }

    private async Task RangeDeletesAsync(int writer, CancellationToken stop)
    {
        for (var round = 0L; !stop.IsCancellationRequested; round++)
        {
            for (var batch = 0; batch < _settings.RoundBatches && !stop.IsCancellationRequested; batch++)
            {
                await WriteBatchAsync(RoundPrefix(writer, round) + "/", batch).ConfigureAwait(false);
            }

            if (round > 0 && !stop.IsCancellationRequested)
            {
                var previous = RoundPrefix(writer, round - 1);

                // '0' is the character after '/', so the range is exactly the round's keys.
                await TimedAsync("range-delete", () => Lattice().DeleteRangeAsync(previous + "/", previous + "0")).ConfigureAwait(false);
            }
        }
    }

    private static string RoundPrefix(int writer, long round) => string.Create(CultureInfo.InvariantCulture, $"r{writer:x2}-{round:x8}");

    private async Task WriteBatchAsync(string prefix, long batch)
    {
        var entries = new List<KeyValuePair<string, byte[]>>(_settings.BatchKeys);
        var first = batch * _settings.BatchKeys;
        for (var i = 0; i < _settings.BatchKeys; i++)
        {
            entries.Add(new(BatchKey(prefix, first + i), Value(_settings.ValueBytes)));
        }

        if (await TimedAsync("batch", () => Lattice().SetManyAsync(entries)).ConfigureAwait(false))
        {
            Interlocked.Add(ref _keysWritten, entries.Count);
            lock (_recent)
            {
                _recent[_acknowledged++ % RecentBatches] = (prefix, first, Stopwatch.GetTimestamp());
            }
        }
    }

    private static string BatchKey(string prefix, long index) => string.Create(CultureInfo.InvariantCulture, $"{prefix}{index:x16}");

    /// <summary>A key of a recently acknowledged batch; call only once there is one.</summary>
    private (string Key, long AcknowledgedAt) RecentKey()
    {
        lock (_recent)
        {
            var (prefix, first, at) = _recent[Random.Shared.NextInt64(Math.Min(_acknowledged, RecentBatches))];
            return (BatchKey(prefix, first + Random.Shared.Next(_settings.BatchKeys)), at);
        }
    }

    private bool AnyAcknowledged()
    {
        lock (_recent)
        {
            return _acknowledged > 0;
        }
    }

    // Each of these counts a key found without a value although it was acknowledged before the call began.
    private async Task ReadBackAsync()
    {
        var (key, at) = RecentKey();
        if (await Lattice().GetAsync(key).ConfigureAwait(false) is null)
        {
            CountMiss("read-back", key, at);
        }
    }

    private async Task ReadBackManyAsync()
    {
        var asked = new Dictionary<string, long>(StringComparer.Ordinal);
        for (var i = 0; i < ReadBackManyKeys; i++)
        {
            var (key, at) = RecentKey();
            asked[key] = at;
        }

        var stats = Stats("read-back-many");
        var found = await Lattice().GetManyAsync([.. asked.Keys]).ConfigureAwait(false);
        Interlocked.Add(ref stats.Keys, asked.Count);
        foreach (var (key, at) in asked)
        {
            if (!found.ContainsKey(key))
            {
                CountMiss("read-back-many", key, at);
            }
        }
    }

    private async Task GetOrSetAsync()
    {
        var (key, _) = RecentKey();
        if (await Lattice().GetOrSetAsync(key, Value(64)).ConfigureAwait(false) is null)
        {
            Interlocked.Increment(ref Stats("get-or-set").Absent);
        }
    }

    private void CountMiss(string op, string key, long acknowledgedAt)
    {
        if (Interlocked.Increment(ref Stats(op).Absent) <= FollowedMisses)
        {
            _follows.Add(FollowMissAsync(op, key, DateTime.UtcNow, Stopwatch.GetElapsedTime(acknowledgedAt)));
        }
    }

    /// <summary>Reads a missed key again at once and then every 50 ms, to show whether the miss passes by itself.</summary>
    private async Task FollowMissAsync(string op, string key, DateTime missedAt, TimeSpan sinceAcknowledged)
    {
        var started = Stopwatch.GetTimestamp();
        var rereads = 0;
        var isFound = false;
        while (!isFound && Stopwatch.GetElapsedTime(started) < FollowMissFor)
        {
            try
            {
                rereads++;
                isFound = await Lattice().GetAsync(key).ConfigureAwait(false) is not null;
            }
            catch (Exception)
            {
                // A read that fails says nothing about the key.
            }

            if (!isFound)
            {
                await Task.Delay(50).ConfigureAwait(false);
            }
        }

        _log(string.Create(CultureInfo.InvariantCulture,
            $"[producer] structural-miss op={op} key={key} missedAt={missedAt:HH:mm:ss.fff} sinceAcknowledgedMs={sinceAcknowledged.TotalMilliseconds:0} rereads={rereads} {(isFound ? "found" : "stillAbsent")}AfterMs={Stopwatch.GetElapsedTime(started).TotalMilliseconds:0}"));
    }

    private Task ReadAsync() => Lattice().GetAsync(RandomBackgroundKey());

    private Task WriteAsync() => Lattice().SetAsync(RandomBackgroundKey(), Value(64));

    private async Task ScanAsync()
    {
        var width = _settings.BackgroundKeys / ScanSlices;
        var from = Random.Shared.Next(ScanSlices) * width;
        await foreach (var _ in Lattice().ScanKeysAsync(BackgroundKey(from), BackgroundKey(from + width)).ConfigureAwait(false))
        {
        }
    }

    private Task SagaAsync()
    {
        var keys = new HashSet<string>(StringComparer.Ordinal);
        while (keys.Count < SagaKeys)
        {
            keys.Add(RandomBackgroundKey());
        }

        return Lattice().SetManyAtomicAsync(keys.Select(static k => new KeyValuePair<string, byte[]>(k, Value(64))).ToList());
    }

    private string RandomBackgroundKey() => BackgroundKey(Random.Shared.Next(_settings.BackgroundKeys));

    /// <summary>
    /// Issues <paramref name="operation"/> whenever it is due until <paramref name="stop"/>, then
    /// waits for those in flight. One due before <paramref name="ready"/> holds is skipped.
    /// </summary>
    private async Task BackgroundAsync(string op, int ratePerSec, Func<Task> operation, CancellationToken stop, Func<bool>? ready = null)
    {
        if (ratePerSec == 0)
        {
            return;
        }

        var stats = Stats(op);
        var inFlight = new List<Task>();
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1.0 / ratePerSec));
        try
        {
            while (await timer.WaitForNextTickAsync(stop).ConfigureAwait(false))
            {
                if (ready is not null && !ready())
                {
                    continue;
                }

                inFlight.RemoveAll(static t => t.IsCompleted);
                if (inFlight.Count >= BackgroundConcurrency)
                {
                    Interlocked.Increment(ref stats.Shed);
                    continue;
                }

                inFlight.Add(TimedAsync(op, operation));
            }
        }
        catch (OperationCanceledException)
        {
        }

        await Task.WhenAll(inFlight).ConfigureAwait(false);
    }

    /// <summary>Times one call; a failure is classified and counted, never thrown.</summary>
    private async Task<bool> TimedAsync(string op, Func<Task> call)
    {
        var stats = Stats(op);
        var started = Stopwatch.GetTimestamp();
        try
        {
            await call().ConfigureAwait(false);
            stats.Latency.RecordSince(started);
            Interlocked.Increment(ref stats.Completed);
            return true;
        }
        catch (Exception ex)
        {
            Interlocked.Increment(ref stats.Failed);
            stats.Failures.AddOrUpdate(BenchEstateProbe.ClassifyFailure(ex), 1, static (_, n) => n + 1);
            return false;
        }
    }

    private sealed class OpStats
    {
        public readonly BenchLatencyRecorder Latency = new();
        public readonly ConcurrentDictionary<string, long> Failures = new(StringComparer.Ordinal);
        public long Completed;
        public long Failed;
        public long Shed;
        public long Absent;
        public long Keys;
    }
}
