using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using Orleans.Lattice;

namespace VehicleFleetSimulator.AzureThroughput.Engine;

/// <summary>
/// The foreground probe of the estate scenario (#6917): an open-loop stream of
/// point reads and writes against uniformly random estate trees and keys, so a
/// probe usually lands on a tree whose grains have deactivated and has to
/// activate them - the path a storage-saturated estate starves. Every call is
/// timed (success or failure) and every failure is classified, so a cohort reports
/// foreground latency, activation timeouts and saturation refusals per operation.
/// </summary>
internal sealed class BenchEstateProbe
{
    private readonly BenchEstateSettings _settings;
    private readonly Func<int, ILattice> _latticeFor;
    private readonly Action<string> _log;
    private readonly OpStats _read = new();
    private readonly OpStats _write = new();
    private long _issued;
    private long _shed;
    private long _inFlight;

    /// <summary>Creates a probe over the estate <paramref name="settings"/> describe.</summary>
    public BenchEstateProbe(BenchEstateSettings settings, Func<int, ILattice> latticeFor, Action<string> log)
    {
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(latticeFor);
        ArgumentNullException.ThrowIfNull(log);
        _settings = settings;
        _latticeFor = latticeFor;
        _log = log;
    }

    /// <summary>Probes issued so far.</summary>
    public long Issued => Interlocked.Read(ref _issued);

    /// <summary>Due probes not issued because <see cref="BenchEstateSettings.ProbeConcurrency"/> were already in flight.</summary>
    public long Shed => Interlocked.Read(ref _shed);

    /// <summary>
    /// Issues probes at <see cref="BenchEstateSettings.ProbeRatePerSec"/> until
    /// <paramref name="ct"/> is cancelled, then waits for the probes in flight
    /// (each bounded by its own deadline) and returns.
    /// </summary>
    public async Task RunAsync(CancellationToken ct)
    {
        var started = Stopwatch.GetTimestamp();
        var lastReport = started;
        var outstanding = new ConcurrentDictionary<long, Task>();
        long sequence = 0;
        var steadyMarked = false;
        while (!ct.IsCancellationRequested)
        {
            var elapsed = Stopwatch.GetElapsedTime(started).TotalSeconds;
            if (!steadyMarked && elapsed >= SteadyFromSec)
            {
                _read.MarkSteady();
                _write.MarkSteady();
                steadyMarked = true;
            }

            var due = (long)(elapsed * _settings.ProbeRatePerSec);
            while (Interlocked.Read(ref _issued) + Interlocked.Read(ref _shed) < due)
            {
                if (Interlocked.Read(ref _inFlight) >= _settings.ProbeConcurrency)
                {
                    Interlocked.Increment(ref _shed);
                    continue;
                }

                Interlocked.Increment(ref _issued);
                Interlocked.Increment(ref _inFlight);
                var id = Interlocked.Increment(ref sequence);
                var task = ProbeOnceAsync(Random.Shared.Next(100) < _settings.ProbeWritePercent);
                outstanding[id] = task;
                _ = task.ContinueWith(
                    (_, state) =>
                    {
                        var (map, key) = ((ConcurrentDictionary<long, Task>, long))state!;
                        map.TryRemove(key, out Task? _);
                    },
                    (outstanding, id),
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }

            if (Stopwatch.GetElapsedTime(lastReport).TotalSeconds >= _settings.ProbeReportSec)
            {
                lastReport = Stopwatch.GetTimestamp();
                ReportWindow(elapsed);
            }

            try
            {
                await Task.Delay(TickInterval, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        await Task.WhenAll(outstanding.Values).ConfigureAwait(false);
    }

    /// <summary>Writes the final quantile, failure and accounting lines.</summary>
    public void ReportFinal()
    {
        foreach (var (name, stats) in new[] { ("read", _read), ("write", _write) })
        {
            _log($"[producer] estate-probe-final op={name} outcome=ok window=steady {stats.Ok.Steady().Format()}");
            _log($"[producer] estate-probe-final op={name} outcome=all window=steady {stats.All.Steady().Format()}");
            _log($"[producer] estate-probe-final op={name} outcome=all window=total {stats.All.Total().Format()}");
            foreach (var (failure, count) in stats.Failures.OrderBy(p => p.Key, StringComparer.Ordinal))
            {
                _log(string.Create(CultureInfo.InvariantCulture, $"[producer] estate-probe-failures op={name} class={failure} count={count}"));
            }
        }

        _log(string.Create(CultureInfo.InvariantCulture,
            $"[producer] estate-probe-summary issued={Issued} shed={Shed} reads={_read.Calls} readFailed={_read.Failed} writes={_write.Calls} writeFailed={_write.Failed}"));
    }

    /// <summary>
    /// The failure class reported for <paramref name="ex"/>: the first Lattice
    /// activation timeout or saturation refusal on its inner-exception chain
    /// (a saturation refusal carries its source), else the outermost type name.
    /// </summary>
    public static string ClassifyFailure(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);
        for (var e = ex; e is not null; e = e.InnerException)
        {
            if (e is AggregateException { InnerExceptions.Count: 1 } aggregate)
            {
                return ClassifyFailure(aggregate.InnerExceptions[0]);
            }

            switch (e)
            {
                case ShardActivationTimeoutException:
                    return "ShardActivationTimeout";
                case LatticeSaturatedException saturated:
                    return "Saturated:" + saturated.SaturationSource;
            }
        }

        return ex.GetType().Name;
    }

    /// <summary>Samples before this many seconds of the probe are the cold window.</summary>
    internal const double SteadyFromSec = 15.0;

    private static readonly TimeSpan TickInterval = TimeSpan.FromMilliseconds(10);

    private async Task ProbeOnceAsync(bool write)
    {
        // Yield first so the issuing loop never runs a probe's synchronous prefix.
        await Task.Yield();
        var stats = write ? _write : _read;
        var tree = Random.Shared.Next(_settings.Trees);
        var key = Random.Shared.Next(_settings.KeysPerTree);
        var started = Stopwatch.GetTimestamp();
        Task? call = null;
        try
        {
            var lattice = _latticeFor(tree);
            call = write
                ? lattice.SetAsync(BenchEstateSettings.KeyFor(key), BenchEstateSettings.PayloadFor(key, _settings.Rounds))
                : lattice.GetAsync(BenchEstateSettings.KeyFor(key));
            await call.WaitAsync(TimeSpan.FromSeconds(_settings.ProbeTimeoutSec)).ConfigureAwait(false);
            stats.Ok.RecordSince(started);
        }
        catch (TimeoutException) when (call is { IsCompleted: false })
        {
            // The client deadline fired while the call was still running; the
            // call itself carries on server-side, as a real caller's would.
            stats.Fail("ClientDeadline");
            _ = call.ContinueWith(static t => _ = t.Exception, TaskScheduler.Default);
        }
        catch (Exception ex)
        {
            stats.Fail(ClassifyFailure(ex));
        }
        finally
        {
            stats.All.RecordSince(started);
            Interlocked.Increment(ref stats.CallCount);
            Interlocked.Decrement(ref _inFlight);
        }
    }

    private void ReportWindow(double elapsed)
    {
        foreach (var (name, stats) in new[] { ("read", _read), ("write", _write) })
        {
            var window = stats.All.DrainWindow();
            var failed = Interlocked.Exchange(ref stats.WindowFailed, 0);
            if (window.Count == 0 && failed == 0) continue;
            _log(string.Create(CultureInfo.InvariantCulture,
                $"[producer] estate-probe t={elapsed:0.0}s op={name} failed={failed} inFlight={Interlocked.Read(ref _inFlight)} {window.Format()}"));
        }
    }

    private sealed class OpStats
    {
        public readonly BenchLatencyRecorder Ok = new();
        public readonly BenchLatencyRecorder All = new();
        public readonly ConcurrentDictionary<string, long> Failures = new(StringComparer.Ordinal);
        public long CallCount;
        public long FailedCount;
        public long WindowFailed;

        public long Calls => Interlocked.Read(ref CallCount);

        public long Failed => Interlocked.Read(ref FailedCount);

        public void MarkSteady()
        {
            Ok.MarkSteady();
            All.MarkSteady();
        }

        public void Fail(string failure)
        {
            Interlocked.Increment(ref FailedCount);
            Interlocked.Increment(ref WindowFailed);
            Failures.AddOrUpdate(failure, 1, static (_, n) => n + 1);
        }
    }
}
