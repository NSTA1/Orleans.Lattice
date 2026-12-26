using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Benchmark.SplitWriteBudget;

/// <summary>
/// Decorates the Lattice grain-storage provider: counts writes by row type (the row's grain
/// type; a clear is counted under its own <c>(clear)</c> name), optionally prices them, and
/// optionally records them in a trace alongside the timed regions.
/// </summary>
internal sealed class CountingStorage(IGrainStorage inner) : IGrainStorage, ILifecycleParticipant<ISiloLifecycle>
{
    private static readonly ConcurrentDictionary<string, int> Writes = new(StringComparer.Ordinal);
    private static readonly SemaphoreSlim SingleWriter = new(1, 1);
    private static ConcurrentQueue<TraceEntry>? _trace;
    private static long _lastWrite = Stopwatch.GetTimestamp();

    /// <summary>Milliseconds each write holds the process-wide single writer; 0 for none.</summary>
    public static double LockMs { get; set; }

    /// <summary>Milliseconds each write spins without excluding any other write; 0 for none.</summary>
    public static double DelayMs { get; set; }

    public static void Decorate(IServiceCollection services, string name)
    {
        var registered = services.Last(d => d.IsKeyedService && d.ServiceType == typeof(IGrainStorage) && Equals(d.ServiceKey, name));
        services.Remove(registered);
        services.AddKeyedSingleton<IGrainStorage>(name, (sp, key) =>
            new CountingStorage((IGrainStorage)registered.KeyedImplementationFactory!(sp, key)));
    }

    public static Dictionary<string, int> Snapshot() => new(Writes, StringComparer.Ordinal);

    public static void BeginTrace() => _trace = new();

    /// <summary>Records a timed region's begin or end; the leaf's background timers are left out.</summary>
    public static void Region(string region, string grain, bool begin)
    {
        if (_trace is not { } trace || region.StartsWith("leaf.timer", StringComparison.Ordinal))
        {
            return;
        }

        var now = Stopwatch.GetTimestamp();
        trace.Enqueue(new(now, now, (begin ? ">> " : "<< ") + region, grain));
    }

    /// <summary>Ends the trace and formats it in time order, relative to <paramref name="origin"/>.</summary>
    public static string EndTrace(long origin)
    {
        var entries = Interlocked.Exchange(ref _trace, null)?.ToArray() ?? [];
        var text = new StringBuilder();
        var n = 0;
        foreach (var e in entries.OrderBy(static e => e.Start))
        {
            var at = Stopwatch.GetElapsedTime(origin, e.Start).TotalMilliseconds;
            var took = Stopwatch.GetElapsedTime(e.Start, e.End).TotalMilliseconds;
            text.AppendLine(string.Create(CultureInfo.InvariantCulture, $"{++n,3} t={at,7:F2} dur={took,5:F2} {e.What,-34} {e.Key}"));
        }

        return text.ToString();
    }

    /// <summary>Waits until no write has finished for <paramref name="quiet"/>; returns when the last one did.</summary>
    public static async Task<long> SettleAsync(TimeSpan quiet, TimeSpan limit)
    {
        var started = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(Volatile.Read(ref _lastWrite)) < quiet && Stopwatch.GetElapsedTime(started) < limit)
        {
            await Task.Delay(10);
        }

        return Volatile.Read(ref _lastWrite);
    }

    public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
        PricedAsync(grainId, string.Empty, () => inner.WriteStateAsync(stateName, grainId, grainState));

    public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
        PricedAsync(grainId, " (clear)", () => inner.ClearStateAsync(stateName, grainId, grainState));

    public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
        inner.ReadStateAsync(stateName, grainId, grainState);

    public void Participate(ISiloLifecycle lifecycle) => (inner as ILifecycleParticipant<ISiloLifecycle>)?.Participate(lifecycle);

    private static async Task PricedAsync(GrainId grainId, string suffix, Func<Task> write)
    {
        var type = grainId.Type.ToString() + suffix;
        Writes.AddOrUpdate(type, 1, static (_, n) => n + 1);
        var trace = _trace;
        var start = Stopwatch.GetTimestamp();
        if (LockMs > 0)
        {
            await SingleWriter.WaitAsync();
            try
            {
                Spin(LockMs);
            }
            finally
            {
                SingleWriter.Release();
            }
        }
        else if (DelayMs > 0)
        {
            await Task.Run(static () => Spin(DelayMs));
        }

        await write();
        var end = Stopwatch.GetTimestamp();
        Volatile.Write(ref _lastWrite, end);
        trace?.Enqueue(new(start, end, type, grainId.Key.ToString() ?? string.Empty));
    }

    // Spun rather than slept: a timer's resolution is several times the price of one write.
    private static void Spin(double ms)
    {
        var until = Stopwatch.GetTimestamp() + (long)(ms * Stopwatch.Frequency / 1000);
        while (Stopwatch.GetTimestamp() < until)
        {
            Thread.SpinWait(50);
        }
    }

    private readonly record struct TraceEntry(long Start, long End, string What, string Key);
}