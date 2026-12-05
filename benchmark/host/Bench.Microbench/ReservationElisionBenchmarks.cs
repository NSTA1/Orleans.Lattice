using System;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;

namespace Orleans.Lattice.Benchmark.Microbench;

/// <summary>
/// Evidence for three grain-call reductions (perf run 168). Each lane replays the
/// grain calls the path issues, priced as a fixed simulated hop; the exact call
/// shapes are pinned by unit tests against the shipped code.
/// <para>
/// (1) <b>Schema remediation reserves its tree lifecycle once per activation.</b>
/// <c>LatticeSchemaRemediationGrain.RunSliceAsync</c> re-issued
/// <c>ITreeDeletionGrain.BeginAliasChangeAsync</c> on every slice; the holder's
/// repeat is a no-op, so it is now issued once per activation
/// (<c>LatticeSchemaRemediationGrainTests</c>).
/// </para>
/// <para>
/// (2) <b>Resize reserves its tree lifecycle once per activation.</b>
/// <c>TreeResizeGrain.ProcessNextPhaseAsync</c> did the same on every phase tick
/// (<c>TreeResizeGrainTests.LifecycleReservation</c>).
/// </para>
/// <para>
/// (3) <b>Admin-audit retention range-deletes each scope.</b>
/// <c>AdminAuditReconciler</c> deleted each expired record with its own
/// <c>DeleteAsync</c>; it now issues one <c>DeleteRangeAsync</c> per contiguous
/// run of expired records in a scope (<c>AdminAuditReconcilerTests</c>).
/// </para>
/// <para>
/// Run via <c>--suite reservationelisions</c>. No silo is needed.
/// </para>
/// </summary>
[MemoryDiagnoser]
[ThreadingDiagnoser]
public class ReservationElisionBenchmarks
{
    private const int HopMicroseconds = 200;

    /// <summary>Slices or phase ticks one activation runs under one reservation.</summary>
    [Params(16)]
    public int Ticks { get; set; }

    /// <summary>Expired audit records one retention pass removes.</summary>
    [Params(64)]
    public int ExpiredRecords { get; set; }

    /// <summary>Audit scopes (cluster plus tenants) those records span.</summary>
    [Params(2)]
    public int Scopes { get; set; }

    /// <summary>Prints the per-lane hop counts once.</summary>
    [GlobalSetup]
    public void Setup()
    {
        Console.WriteLine(
            $"[reservationelisions] lifecycle reservation over {Ticks} ticks: per tick={Ticks} hops, per activation=1 hop");
        Console.WriteLine(
            $"[reservationelisions] retention of {ExpiredRecords} records in {Scopes} scopes: per record={ExpiredRecords} hops, per scope={Scopes} hops");
    }

    /// <summary>Old: one Begin per slice or tick (schema remediation and resize alike).</summary>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory("reserve")]
    public async Task<int> Reserve_PerTick()
    {
        for (var i = 0; i < Ticks; i++)
        {
            await Hop();
        }

        return Ticks;
    }

    /// <summary>Shipped: one Begin per activation.</summary>
    [Benchmark]
    [BenchmarkCategory("reserve")]
    public async Task<int> Reserve_PerActivation()
    {
        await Hop();
        return 1;
    }

    /// <summary>Old: one sequential point delete per expired record.</summary>
    [Benchmark]
    [BenchmarkCategory("retention")]
    public async Task<int> Retention_DeletePerRecord()
    {
        for (var i = 0; i < ExpiredRecords; i++)
        {
            await Hop();
        }

        return ExpiredRecords;
    }

    /// <summary>Shipped: one range delete per scope.</summary>
    [Benchmark]
    [BenchmarkCategory("retention")]
    public async Task<int> Retention_RangeDeletePerScope()
    {
        for (var i = 0; i < Scopes; i++)
        {
            await Hop();
        }

        return Scopes;
    }

    private static Task Hop() => SimulatedHop.Wait(HopMicroseconds);

    /// <summary>A fixed-duration simulated grain hop that does not depend on timer resolution.</summary>
    private static class SimulatedHop
    {
        public static async Task Wait(int microseconds)
        {
            await Task.Yield();
            var until = System.Diagnostics.Stopwatch.GetTimestamp()
                + (System.Diagnostics.Stopwatch.Frequency * microseconds / 1_000_000);
            var spin = new SpinWait();
            while (System.Diagnostics.Stopwatch.GetTimestamp() < until)
            {
                spin.SpinOnce(sleep1Threshold: -1);
            }
        }
    }
}
