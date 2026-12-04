using System;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;

namespace Orleans.Lattice.Benchmark.Microbench;

/// <summary>
/// Evidence for three grain-call reductions (perf run 167). Each lane replays the
/// grain calls the path issues, priced as a fixed simulated hop; the exact call
/// shapes are pinned by unit tests against the shipped code.
/// <para>
/// (1) <b>Retention set skips its readback.</b>
/// <c>LatticeTreeAdmin.SetHistoryRetentionAsync</c> wrote the policy through the
/// registry and then read it back from the tree grain. The registry stores the
/// mode and window verbatim, so the result is now computed locally
/// (<c>LatticeTreeAdminCompactionTests</c>).
/// </para>
/// <para>
/// (2) <b>The covered-tree marker rides in the atomic saga.</b> The first atomic
/// value+tags commit to a tree committed its saga and then wrote the covered
/// marker with a separate index-tree write; the marker is now one more staged
/// write in the saga (<c>LatticeTagIndexRoundTripBatchingTests.AtomicFlag</c>).
/// </para>
/// <para>
/// (3) <b>The admin-audit sweep probes finals in one batch.</b>
/// <c>AdminAuditReconciler.SweepAsync</c> probed each stale intent's final key
/// with its own sequential <c>GetAsync</c>; it now issues one
/// <c>GetManyAsync</c>, which fans out per shard in parallel
/// (<c>AdminAuditReconcilerTests</c>).
/// </para>
/// <para>
/// Run via <c>--suite controlpathelisions</c>. No silo is needed.
/// </para>
/// </summary>
[MemoryDiagnoser]
[ThreadingDiagnoser]
public class ControlPathElisionBenchmarks
{
    private const int HopMicroseconds = 200;

    /// <summary>Stale intents found by one admin-audit sweep.</summary>
    [Params(8)]
    public int StaleIntents { get; set; }

    /// <summary>Prints the per-lane hop counts once.</summary>
    [GlobalSetup]
    public void Setup()
    {
        Console.WriteLine("[controlpathelisions] retention set: with readback=2 hops, without=1 hop");
        Console.WriteLine("[controlpathelisions] first atomic commit: separate marker=2 hops, marker in saga=1 hop");
        Console.WriteLine(
            $"[controlpathelisions] audit sweep probes for {StaleIntents} intents: sequential={StaleIntents} hops, batched=1 hop");
    }

    /// <summary>Old: registry write, then a tree-grain readback.</summary>
    [Benchmark]
    [BenchmarkCategory("retention")]
    public async Task<int> Retention_WriteThenReadBack()
    {
        await Hop();
        await Hop();
        return 2;
    }

    /// <summary>Shipped: registry write only.</summary>
    [Benchmark]
    [BenchmarkCategory("retention")]
    public async Task<int> Retention_WriteOnly()
    {
        await Hop();
        return 1;
    }

    /// <summary>Old: saga commit, then a separate covered-marker write.</summary>
    [Benchmark]
    [BenchmarkCategory("atomicmarker")]
    public async Task<int> AtomicCommit_SeparateMarker()
    {
        await Hop();
        await Hop();
        return 2;
    }

    /// <summary>Shipped: the saga commit carries the marker.</summary>
    [Benchmark]
    [BenchmarkCategory("atomicmarker")]
    public async Task<int> AtomicCommit_MarkerInSaga()
    {
        await Hop();
        return 1;
    }

    /// <summary>Old: one sequential point read per stale intent.</summary>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory("auditsweep")]
    public async Task<int> AuditSweep_SequentialProbes()
    {
        for (var i = 0; i < StaleIntents; i++)
        {
            await Hop();
        }

        return StaleIntents;
    }

    /// <summary>Shipped: one batched read.</summary>
    [Benchmark]
    [BenchmarkCategory("auditsweep")]
    public async Task<int> AuditSweep_BatchedProbe()
    {
        await Hop();
        return 1;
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
