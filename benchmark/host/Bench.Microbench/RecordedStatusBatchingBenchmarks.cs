using System;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;

namespace Orleans.Lattice.Benchmark.Microbench;

/// <summary>
/// Evidence for three transaction-registry read reductions (perf run 169). Each
/// lane replays the registry calls the path issues, priced as a fixed simulated
/// hop; the exact call shapes are pinned by unit tests against the shipped code.
/// <para>
/// (1) <b>The stale-pending clear reads recorded verdicts in one batch.</b>
/// <c>StalePendingClearer.ClearAsync</c> issued one sequential
/// <c>GetRecordedStatusAsync</c> per leftover saga inside its settle loop; it
/// now issues one <c>GetRecordedStatusManyAsync</c> per owning registry key, run
/// concurrently (<c>StalePendingClearerConcurrentWalkTests</c>,
/// <c>DecommissionCallReductionTests</c>).
/// </para>
/// <para>
/// (2) <b>The snapshot provider batches its recorded-status reads.</b> The three
/// per-transaction loops in <c>LatticeSnapshotProvider</c> each read one
/// transaction's recorded status at a time; each loop now issues one batched read
/// (<c>TxRegistryFanOutTests</c>).
/// </para>
/// <para>
/// (3) <b>Terminal verdicts are shared across a drain's physical trees.</b> A
/// bootstrap drain clears each physical tree in turn, and each pass re-read the
/// same sagas. A recorded terminal verdict is permanent, so the passes now share a
/// memo and only in-flight sagas are read again.
/// </para>
/// <para>
/// Run via <c>--suite recordedstatusbatching</c>. No silo is needed.
/// </para>
/// </summary>
[MemoryDiagnoser]
[ThreadingDiagnoser]
public class RecordedStatusBatchingBenchmarks
{
    private const int HopMicroseconds = 200;

    /// <summary>Leftover sagas one clear (or one snapshot loop) resolves.</summary>
    [Params(16)]
    public int Sagas { get; set; }

    /// <summary>Physical trees one bootstrap drain clears.</summary>
    [Params(2)]
    public int PhysicalTrees { get; set; }

    /// <summary>Prints the per-lane hop counts once.</summary>
    [GlobalSetup]
    public void Setup()
    {
        Console.WriteLine(
            $"[recordedstatusbatching] stale clear of {Sagas} sagas: sequential={Sagas} hops, batched=1 wave");
        Console.WriteLine(
            $"[recordedstatusbatching] drain over {PhysicalTrees} trees: unshared={Sagas * PhysicalTrees} reads, memoised={Sagas} reads");
    }

    /// <summary>Old: one sequential recorded read per saga.</summary>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory("staleclear")]
    public async Task<int> StaleClear_SequentialReads()
    {
        for (var i = 0; i < Sagas; i++)
        {
            await Hop();
        }

        return Sagas;
    }

    /// <summary>Shipped: one batched read per owning key, concurrently.</summary>
    [Benchmark]
    [BenchmarkCategory("staleclear")]
    public async Task<int> StaleClear_BatchedRead()
    {
        await Hop();
        return 1;
    }

    /// <summary>Old: every physical tree re-reads every saga, one at a time.</summary>
    [Benchmark]
    [BenchmarkCategory("drainmemo")]
    public async Task<int> Drain_UnsharedSequentialReads()
    {
        for (var tree = 0; tree < PhysicalTrees; tree++)
        {
            for (var i = 0; i < Sagas; i++)
            {
                await Hop();
            }
        }

        return Sagas * PhysicalTrees;
    }

    /// <summary>Shipped: the first tree batch-reads; terminal verdicts are memoised for the rest.</summary>
    [Benchmark]
    [BenchmarkCategory("drainmemo")]
    public async Task<int> Drain_MemoisedBatchedRead()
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
