using System.Diagnostics.Metrics;
using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6900: the coordinator takes each key's original prepare stamp from its
/// prepares' own answers, so on the common path it never reads the stamps back -
/// including when a split moves the buckets between the prepare and the decision.
/// </summary>
public sealed partial class AtomicWriteBackstopOriginalStampIntegrationTests
{    private static MeterListener RecordSlowPaths(List<(string? Tree, string? Reason)> recorded) =>
        MeterListening.StartForInstrument(
            LatticeMetrics.AtomicWritePrepareStampReadBackSlowPath,
            l => l.SetMeasurementEventCallback<long>((_, _, tags, _) =>
            {
                string? tree = null, reason = null;
                foreach (var tag in tags)
                {
                    if (tag.Key == LatticeMetrics.TagTree) tree = tag.Value as string;
                    else if (tag.Key == LatticeMetrics.TagReason) reason = tag.Value as string;
                }

                lock (recorded) recorded.Add((tree, reason));
            }));

    [Test]
    public async Task A_saga_across_shards_takes_every_stamp_from_its_prepares_and_never_reads_them_back()
    {
        // Issue #6900's common path: each shard passes back the stamps its leaves
        // bucketed, so the coordinator commits with every key's stamp and makes no
        // read-back call at all.
        var recorded = new List<(string? Tree, string? Reason)>();
        using var listener = RecordSlowPaths(recorded);
        var (tree, router, _) = await CreateTreeAsync("reported", shardCount: 4);
        ReadBackCalls.Reset();

        await router.SetManyAtomicAsync(
            Enumerable.Range(0, KeyCount)
                .Select(i => new KeyValuePair<string, byte[]>(Key(i), Encoding.UTF8.GetBytes($"saga-{Key(i)}")))
                .ToList())
            .WaitAsync(TimeSpan.FromSeconds(60));

        var routing = await router.GetRoutingAsync(forceRefresh: true);
        Assert.That(Enumerable.Range(0, KeyCount).Select(i => routing.Map.Resolve(Key(i))).Distinct().Count(), Is.GreaterThan(1),
            "PRECONDITION: the batch spans several shards, so the report merges more than one shard's stamps");
        for (var i = 0; i < KeyCount; i++)
            Assert.That(await ReadAsync(router, Key(i)), Is.EqualTo($"saga-{Key(i)}"), Key(i));
        Assert.That(ReadBackCalls.Count, Is.Zero, "the coordinator read no stamps back");
        lock (recorded)
        {
            Assert.That(recorded.Where(r => r.Tree == tree), Is.Empty, "the stamps never left the fast path");
        }
    }

    [Test]
    public async Task A_shard_split_between_the_prepare_and_the_decision_still_never_overwrites_a_later_write()
    {
        // The window the read-back covered (#4522), on the reported path: a split
        // after the prepares moves buckets to a new shard before the decision. A
        // bucket keeps its prepare's stamp wherever it moves, so the stamps the
        // prepares reported still order the backstop below a write acknowledged on
        // a moved key after the decision - with no read-back.
        var (tree, router, _) = await CreateTreeAsync("reported-split");
        ReadBackCalls.Reset();
        DecisionHold.Arm();
        CoordinatorHold.Arm();
        var write = router.SetManyAtomicAsync(
            Enumerable.Range(0, KeyCount)
                .Select(i => new KeyValuePair<string, byte[]>(Key(i), Encoding.UTF8.GetBytes($"saga-{Key(i)}")))
                .ToList());
        string moved;
        try
        {
            var atDecision = await Task.WhenAny(DecisionHold.Reached, write, Task.Delay(TimeSpan.FromSeconds(30)));
            Assert.That(atDecision, Is.SameAs(DecisionHold.Reached), "PRECONDITION: the saga prepared and reached its decision");
            var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{tree}/0");
            await split.SplitAsync(0).WaitAsync(TimeSpan.FromSeconds(60));
            await split.RunSplitPassAsync().WaitAsync(TimeSpan.FromSeconds(60));
            DecisionHold.Release();

            var reached = await Task.WhenAny(CoordinatorHold.Reached, write, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.That(reached, Is.SameAs(CoordinatorHold.Reached), "PRECONDITION: the saga decided and reached its broadcast");

            var routing = await router.GetRoutingAsync(forceRefresh: true);
            moved = Enumerable.Range(0, KeyCount).Select(Key).First(k => routing.Map.Resolve(k) != 0);
            await router.SetAsync(moved, Encoding.UTF8.GetBytes("later")).WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            DecisionHold.Release();
            CoordinatorHold.Release();
        }

        await write.WaitAsync(TimeSpan.FromSeconds(60));

        Assert.That(await ReadAsync(router, moved), Is.EqualTo("later"));
        for (var i = 0; i < KeyCount; i++)
        {
            if (Key(i) == moved) continue;
            Assert.That(await ReadAsync(router, Key(i)), Is.EqualTo($"saga-{Key(i)}"), Key(i));
        }

        Assert.That(ReadBackCalls.Count, Is.Zero, "the reported stamps were used; nothing was read back");
    }
}
