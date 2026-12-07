using System;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;

namespace Orleans.Lattice.Benchmark.Microbench;

/// <summary>
/// Evidence for three transaction-registry reductions (perf run 170). Each lane
/// replays the registry hops (or durability waits) the path issues, priced as a
/// fixed simulated hop; the exact call shapes are pinned by unit tests against
/// the shipped code.
/// <para>
/// (1) <b>The snapshot provider's prepared pass reads indeterminate verdicts per
/// page.</b> <c>LatticeSnapshotProvider</c> resolved each held prepared mutation
/// whose live status was indeterminate with one <c>GetRecordedStatusAsync</c>; it
/// now issues one <c>GetRecordedStatusManyAsync</c> per page
/// (<c>LatticeSnapshotProviderRecordedStatusBatchingTests</c>).
/// </para>
/// <para>
/// (2) <b>The prepared-bucket sweep pre-checks a page in one dispatch.</b>
/// <c>PreparedBucketSweep</c> issued one registry decision read per prepared
/// snapshot; it now pre-checks the whole page with one batched read and falls back
/// to the single read only for transactions the batch could not settle
/// (<c>TreeShardSplitGrainTests.RetroactiveSweep_pre_checks_a_page_in_one_registry_dispatch</c>).
/// </para>
/// <para>
/// (3) <b>Settlement reads await durability once.</b>
/// <c>TxRegistryGrain.GetStatusManyForSettlementAsync</c> resolved each
/// transaction through its own recorded-read pass, each ending in its own
/// <c>WhenDurableAsync</c>; one pass now covers the batch with a single durability
/// wait (<c>TxRegistryGrainTests.SettlementFusion</c>).
/// </para>
/// <para>
/// Run via <c>--suite preparedstatusbatching</c>. No silo is needed.
/// </para>
/// </summary>
[MemoryDiagnoser]
[ThreadingDiagnoser]
public class PreparedStatusBatchingBenchmarks
{
    private const int HopMicroseconds = 200;

    /// <summary>Transactions on one page (prepared mutations, snapshots, or settlement batch).</summary>
    [Params(16)]
    public int Transactions { get; set; }

    /// <summary>Prints the per-lane hop counts once.</summary>
    [GlobalSetup]
    public void Setup()
    {
        Console.WriteLine(
            $"[preparedstatusbatching] snapshot prepared page of {Transactions}: per-mutation={Transactions} hops, batched=1 hop");
        Console.WriteLine(
            $"[preparedstatusbatching] bucket sweep page of {Transactions}: per-snapshot={Transactions} hops, batched=1 hop");
        Console.WriteLine(
            $"[preparedstatusbatching] settlement batch of {Transactions}: per-tx={Transactions} durability waits, fused=1 wait");
    }

    /// <summary>Old: one recorded read per indeterminate prepared mutation.</summary>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory("snapshotprepared")]
    public Task<int> SnapshotPrepared_PerMutationReads() => Sequential(Transactions);

    /// <summary>Shipped: one batched recorded read per page.</summary>
    [Benchmark]
    [BenchmarkCategory("snapshotprepared")]
    public Task<int> SnapshotPrepared_PagedRead() => Sequential(1);

    /// <summary>Old: one registry decision read per prepared snapshot.</summary>
    [Benchmark]
    [BenchmarkCategory("bucketsweep")]
    public Task<int> BucketSweep_PerSnapshotReads() => Sequential(Transactions);

    /// <summary>Shipped: one batched pre-check per page.</summary>
    [Benchmark]
    [BenchmarkCategory("bucketsweep")]
    public Task<int> BucketSweep_PagedPreCheck() => Sequential(1);

    /// <summary>Old: one durability wait per settled transaction.</summary>
    [Benchmark]
    [BenchmarkCategory("settlement")]
    public Task<int> Settlement_PerTxDurabilityWaits() => Sequential(Transactions);

    /// <summary>Shipped: one durability wait for the batch.</summary>
    [Benchmark]
    [BenchmarkCategory("settlement")]
    public Task<int> Settlement_FusedDurabilityWait() => Sequential(1);

    private static async Task<int> Sequential(int hops)
    {
        for (var i = 0; i < hops; i++)
        {
            await SimulatedHop.Wait(HopMicroseconds);
        }

        return hops;
    }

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
