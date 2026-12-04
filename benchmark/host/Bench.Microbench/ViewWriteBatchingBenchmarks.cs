using BenchmarkDotNet.Attributes;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.Benchmark.Microbench;

/// <summary>
/// Dispatch-model evidence for the three view-tree write batchings in perf run 166.
/// Each lane counts the grain calls a view maintainer issues into its view tree.
/// <list type="bullet">
/// <item><see cref="Site.DrainSurvivors"/> - a coalesced drain batch of
/// <see cref="Items"/> distinct-key non-expiring upserts: bounded waves of point
/// <c>SetAsync</c> calls (N calls) become one <c>SetManyAsync</c> (1 call), via
/// the shipped <c>ViewSurvivorApplier</c>.</item>
/// <item><see cref="Site.RebuildProjection"/> - a rebuild re-projecting
/// <see cref="Items"/> source keys: one awaited <c>SetAsync</c> per key (N serial
/// calls) becomes the shipped <c>ViewRebuildWriteBuffer</c> (ceil(N / 256)
/// <c>SetManyAsync</c> calls).</item>
/// <item><see cref="Site.ClearGeneration"/> - clearing an <see cref="Items"/>-key
/// view generation: bounded waves of point <c>DeleteAsync</c> calls (N calls)
/// become one <c>DeleteRangeAsync</c> (1 call).</item>
/// </list>
/// The view tree is an NSubstitute <see cref="ILattice"/> whose every call pays one
/// simulated hop. Yield measures scheduling overhead; Delay1Ms models latency, not
/// real Orleans throughput. Run with --suite viewwritebatching.
/// </summary>
[MemoryDiagnoser]
public class ViewWriteBatchingBenchmarks
{
    /// <summary>The maintainer write site.</summary>
    public enum Site
    {
        /// <summary>Drain survivor apply.</summary>
        DrainSurvivors,
        /// <summary>Rebuild / shadow-build projection writes.</summary>
        RebuildProjection,
        /// <summary>View-generation clear.</summary>
        ClearGeneration,
    }

    /// <summary>The write site under measurement.</summary>
    [ParamsAllValues]
    public Site Path { get; set; }

    /// <summary>The existing harness's simulated transport.</summary>
    [Params(LeafChainWalkElisionBenchmarks.HopModel.Yield, LeafChainWalkElisionBenchmarks.HopModel.Delay1Ms)]
    public LeafChainWalkElisionBenchmarks.HopModel Hop { get; set; }

    /// <summary>Writes (or keys) per operation.</summary>
    [Params(64)]
    public int Items { get; set; }

    private ILattice _tree = null!;
    private List<ViewWrite> _writes = null!;
    private List<string> _keys = null!;
    private int _calls;
    private long _rows;

    /// <summary>Build the store and verify row effect and call budgets.</summary>
    [GlobalSetup]
    public void Setup()
    {
        _keys = Enumerable.Range(0, Items).Select(i => $"k{i:D6}").ToList();
        _writes = _keys.Select(k => ViewWrite.Upsert(k, [1], HybridLogicalClock.Zero)).ToList();
        _tree = Substitute.For<ILattice>();
        _tree.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<CancellationToken>())
            .Returns(_ => HopAsync(1));
        _tree.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>())
            .Returns(call => HopAsync(call.ArgAt<List<KeyValuePair<string, byte[]>>>(0).Count));
        _tree.DeleteAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(async _ => { await HopAsync(1); return true; });
        _tree.DeleteRangeAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(async _ => { await HopAsync(Items); return Items; });

        var before = Measure(BeforeAsync);
        var after = Measure(AfterAsync);
        var expectedAfter = Path == Site.RebuildProjection
            ? (Items + ViewRebuildWriteBuffer.DefaultCapacity - 1) / ViewRebuildWriteBuffer.DefaultCapacity
            : 1;
        if (before.Rows != Items || after.Rows != Items || before.Calls != Items || after.Calls != expectedAfter)
        {
            throw new InvalidOperationException(
                $"View write batching row effect or call budget differs: before {before}, after {after}.");
        }
    }

    /// <summary>The per-key form each site used before.</summary>
    [Benchmark(Baseline = true)]
    public async Task<long> BeforeAsync()
    {
        switch (Path)
        {
            case Site.DrainSurvivors:
                await BoundedFanOut.ForEachAsync(
                    _writes, BoundedFanOut.DefaultWidth, w => _tree.SetAsync(w.Key, w.Value!, CancellationToken.None));
                break;
            case Site.RebuildProjection:
                foreach (var w in _writes)
                {
                    await _tree.SetAsync(w.Key, w.Value!, CancellationToken.None);
                }

                break;
            default:
                await BoundedFanOut.ForEachAsync(
                    _keys, BoundedFanOut.DefaultWidth, k => _tree.DeleteAsync(k, CancellationToken.None));
                break;
        }

        return Volatile.Read(ref _rows);
    }

    /// <summary>The batched form shipped in perf run 166.</summary>
    [Benchmark]
    public async Task<long> AfterAsync()
    {
        switch (Path)
        {
            case Site.DrainSurvivors:
                await ViewSurvivorApplier.ApplyAsync(_tree, _writes, CancellationToken.None);
                break;
            case Site.RebuildProjection:
                var buffer = new ViewRebuildWriteBuffer(_tree);
                foreach (var w in _writes)
                {
                    await buffer.AddAsync(w, CancellationToken.None);
                }

                await buffer.FlushAsync(CancellationToken.None);
                break;
            default:
                await _tree.DeleteRangeAsync(_keys[0], _keys[^1] + "\0", CancellationToken.None);
                break;
        }

        return Volatile.Read(ref _rows);
    }

    private (int Calls, long Rows) Measure(Func<Task<long>> lane)
    {
        _calls = 0;
        _rows = 0;
        lane().GetAwaiter().GetResult();
        return (_calls, _rows);
    }

    private async Task HopAsync(int rows)
    {
        Interlocked.Increment(ref _calls);
        Interlocked.Add(ref _rows, rows);
        if (Hop == LeafChainWalkElisionBenchmarks.HopModel.Yield)
        {
            await Task.Yield();
        }
        else
        {
            await Task.Delay(1);
        }
    }
}
