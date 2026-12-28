using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The store refuses the leaf's row while the leaf reads its log. With many batches the row is larger than Azure Table takes,
/// because it holds each prepare until the end of its batch is read. The leaf opens all the same.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int RefusedRowBatches = 60;

    private static string RefusedRowKey(int batch) => DeferredWorkKey(1, 1 + batch);

    /// <summary>Finished batches, whose values are in one log partition and whose ends are in the other, which is read last.</summary>
    private static DeferredWorkLeaf LeafWithManyBatches(long rowLimit = long.MaxValue, TimeSpan? persistInterval = null)
    {
        var leaf = new DeferredWorkLeaf { RowLimit = rowLimit, PersistInterval = persistInterval ?? TimeSpan.Zero, DetectsTrim = true };
        var batches = Enumerable.Range(0, RefusedRowBatches).Select(_ => Guid.NewGuid()).ToArray();
        leaf.Wal[1].GrowTo(RefusedRowBatches, o => BuildPreparedSet(batches[o - 1], RefusedRowKey((int)o - 1), DeferredWorkValue($"batch {o - 1}"), hlcPhysical: 200 + o));
        leaf.Wal[0].GrowTo(2 * RefusedRowBatches, o => o <= RefusedRowBatches ? BuildTerminal(batches[o - 1], committed: true) : Filler(0, 300));
        foreach (var wal in leaf.Wal)
            wal.MaxRecordsPerSlice = 5;
        return leaf;
    }

    private static async Task<string> LostOfManyBatchesAsync(DeferredWorkLeaf leaf)
    {
        List<int> lost = [];
        for (var i = 0; i < RefusedRowBatches; i++)
        {
            if (await leaf.Grain.GetAsync(RefusedRowKey(i)) is not { } value || !value.SequenceEqual(DeferredWorkValue($"batch {i}")))
                lost.Add(i);
        }

        return string.Join(',', lost);
    }

    [Test]
    public async Task A_leaf_opens_although_its_row_is_too_large_for_the_store_meanwhile([Values] bool snapshotsFail)
    {
        // Room for ten of the sixty values.
        var leaf = LeafWithManyBatches(rowLimit: 10 * DeferredWorkValue("batch 10").Length);
        if (snapshotsFail)
            leaf.OnSave = _ => throw new IOException("the snapshot is refused");
        var refused = 0;
        leaf.OnRowWrite = () => refused += (leaf.State.State.UnresolvedReplayWork?.Count ?? 0) > 10 ? 1 : 0;

        await leaf.ActivateAsync();

        Assert.That(refused, Is.GreaterThan(0), "precondition: a row was too large");
        Assert.That(await LostOfManyBatchesAsync(leaf), Is.Empty);
        await leaf.Grain.SetAsync("written", [1]);
    }

    /// <summary>
    /// The leaf has read everything and none of it is stored. Neither what it reports to the log's clean-up nor the snapshot may
    /// say so, or the log is trimmed behind it and the next activation lacks what was there.
    /// </summary>
    [Test]
    public async Task What_a_refused_row_has_not_stored_stays_in_the_log([Values] bool cleanly)
    {
        var leaf = LeafWithManyBatches();
        long[] pins = [-1, -1];
        leaf.Reporter.FlushDurableMaterialiserFrontierAsync(Arg.Any<string>(), Arg.Any<IReadOnlyList<MaterialiserPinReport>>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                var reports = call.ArgAt<IReadOnlyList<MaterialiserPinReport>>(1);
                for (var p = 0; p < reports.Count; p++)
                    pins[p] = Math.Max(pins[p], reports[p].CheckpointOffset);
                return Task.FromResult(true);
            });
        leaf.FailRowWrites = true;
        await leaf.ActivateAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        await Assert.ThatAsync(async () => await leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None), Throws.InstanceOf<IOException>(), "the leaf's timer tries again, and next time once more");
        Assert.That(await LostOfManyBatchesAsync(leaf), Is.Empty, "precondition: the leaf has opened");
        Assert.That(leaf.Row.ProjectionCheckpointOffset, Is.LessThanOrEqualTo(0), "precondition: nothing of it is stored");

        for (var p = 0; p < 2; p++)
        {
            Assert.That(pins[p], Is.LessThanOrEqualTo(p == 0 ? 0 : -1), $"what partition {p} may be trimmed to");
            if (pins[p] >= 0)
                leaf.Wal[p].TrimThrough(pins[p]);
        }

        try
        {
            await leaf.RestartAsync(cleanly);
        }
        catch (IOException)
        {
            leaf.Crash();
        }

        leaf.FailRowWrites = false;
        leaf.Crash();
        await leaf.ActivateAsync();
        Assert.That(await LostOfManyBatchesAsync(leaf), Is.Empty);
    }

    [Test]
    public async Task A_refused_row_is_not_tried_again_with_every_page_of_the_log()
    {
        var leaf = LeafWithManyBatches();
        var tries = 0;
        leaf.OnRowWrite = () =>
        {
            tries++;
            throw new IOException("the row is too large");
        };

        await leaf.ActivateAsync();

        // Once, then each time it holds half as many records, and at the end. Without a pause it is once a page and once a batch.
        Assert.That(tries, Is.InRange(1, 14));
        Assert.That(leaf.Logs.Warnings.Count(static warning => warning.Contains("could not store how far it has read its log", StringComparison.Ordinal)), Is.EqualTo(tries).Or.EqualTo(tries - 1));
    }

    [Test]
    public async Task Another_activation_s_row_and_a_cancelled_write_still_end_the_opening([Values] bool another)
    {
        var leaf = LeafWithManyBatches();
        leaf.OnRowWrite = () => throw (another
            ? new Orleans.Storage.InconsistentStateException("another activation has written the row")
            : new OperationCanceledException("cancelled"));

        await Assert.ThatAsync(async () => await leaf.ActivateAsync(), another
            ? Throws.InstanceOf<Orleans.Storage.InconsistentStateException>()
            : Throws.InstanceOf<OperationCanceledException>());
    }
}
