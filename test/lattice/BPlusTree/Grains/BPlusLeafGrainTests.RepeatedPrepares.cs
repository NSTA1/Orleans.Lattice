using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch that is retried logs the same prepare with every attempt. An opening leaf recorded each
/// of them in its row until the store refused the row, and then stayed closed (issue #7020).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int AzureTableRowLimit = 983_040;

    private static LatticeMutation RepeatedPrepare(Guid saga, string key, string value, long stamp) =>
        BuildPreparedSet(saga, key, DeferredWorkValue(value), stamp);

    /// <summary>
    /// What a build without the fix left: a row with every prepare read so far, a snapshot that
    /// names them as missing, and a log trimmed behind it.
    /// </summary>
    private static async Task LeaveRowOfAnEarlierBuildAsync(DeferredWorkLeaf leaf, params LatticeMutation[] prepares)
    {
        await leaf.ActivateAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        var first = leaf.Wal[1].NewestOffset + 1;
        leaf.Wal[1].GrowTo(leaf.Wal[1].NewestOffset + prepares.Length, o => prepares[o - first]);
        leaf.Crash();
        leaf.EditRow(row =>
        {
            row.UnresolvedReplayWork = [.. prepares.Select((prepare, i) => new UnresolvedReplayWorkEntry(1, first + i, prepare))];
            row.ProjectionCheckpointOffsetsByPartition![1] = leaf.Wal[1].NewestOffset;
        });
        leaf.Stored!.SnapshotOffsetsByPartition![1] = leaf.Wal[1].NewestOffset;
        leaf.Stored.UnappliedReplayRecords = [.. prepares.Select((_, i) => new UnappliedReplayRecord(1, first + i))];
        leaf.Wal[1].TrimThrough(leaf.Wal[1].NewestOffset);
    }

    [Test]
    public async Task Leaf_opens_over_a_batch_that_was_retried_many_times(
        [Values] bool committed, [Values] bool rowFilledByAnEarlierBuild)
    {
        const int Attempts = 600;
        var (saga, other) = (Guid.NewGuid(), Guid.NewGuid());
        var (key, untouched) = (DeferredWorkKey(1), DeferredWorkKey(1, 1));
        var large = new string('v', 2048);
        var leaf = new DeferredWorkLeaf { RowLimit = AzureTableRowLimit };
        leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(TxStatus.InFlight);
        leaf.Wal[0].GrowTo(1, _ => Filler(0, 50));
        leaf.Wal[1].GrowTo(1, _ => BuildCommittedSet(key, DeferredWorkValue("before"), hlcPhysical: 100));
        if (rowFilledByAnEarlierBuild)
            await LeaveRowOfAnEarlierBuildAsync(leaf, [.. Enumerable.Range(2, 450).Select(o => Logged(o))]);
        leaf.Wal[1].GrowTo(Attempts + 2, Logged);

        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(untouched), Is.Null, "the leaf is open, and the other batch is undecided");
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(1), Is.EqualTo(Attempts + 2), "a dropped prepare holds no position back");
        await leaf.RestartAsync(cleanly: false);
        Assert.That(
            leaf.Row.UnresolvedReplayWork!.Select(entry => (entry.Mutation.TransactionId, entry.Offset)),
            Is.EquivalentTo(new[] { (other, 2L), (saga, Attempts + 2L) }), "the row holds the newest prepare of each batch");
        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition![1], Is.EqualTo(Attempts + 2));

        leaf.Wal[0].GrowTo(2, _ => BuildTerminal(saga, committed));
        await leaf.Grain.ApplyTxTerminalAsync(saga, committed);
        foreach (var cleanly in new[] { true, false })
        {
            Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue(committed ? $"{large}{Attempts + 2}" : "before")));
            await leaf.RestartAsync(cleanly);
        }

        await leaf.Grain.ApplyTxTerminalAsync(other, committed: true);
        Assert.That(await leaf.Grain.GetAsync(untouched), Is.EqualTo(DeferredWorkValue("of another batch")));

        LatticeMutation Logged(long o) =>
            o == 2 ? RepeatedPrepare(other, untouched, "of another batch", 150) : RepeatedPrepare(saga, key, $"{large}{o}", 200 + o);
    }

    /// <summary>
    /// The value the batch leaves must be the one a leaf without the record in its row leaves, which
    /// reads every prepare again from the log.
    /// </summary>
    [TestCase("newer value", 1)]
    [TestCase("newer delete", 1)]
    [TestCase("newer value over a delete", 1)]
    [TestCase("same stamp and value", 1)]
    [TestCase("same stamp, other value", 2)]
    [TestCase("older stamp", 2)]
    [TestCase("original stamp, then a fresh one", 1)]
    [TestCase("fresh stamp, then an original one", 1)]
    [TestCase("newer count", 1)]
    [TestCase("count, then a value without one", 2)]
    [TestCase("other batch", 2)]
    [TestCase("other key", 2)]
    public async Task Only_a_prepare_a_later_one_repeats_leaves_the_row(string shape, int recorded)
    {
        var saga = Guid.NewGuid();
        var second = shape == "other batch" ? Guid.NewGuid() : saga;
        var (key, secondKey) = (DeferredWorkKey(1), DeferredWorkKey(1, shape == "other key" ? 1 : 0));
        var (a, b) = (RepeatedPrepare(saga, key, "a", 200), RepeatedPrepare(second, secondKey, "b", 300));
        (a, b) = shape switch
        {
            "newer delete" => (a, AsDelete(b)),
            "newer value over a delete" => (AsDelete(a), b),
            "same stamp and value" => (a, a with { PrepareStampOriginal = true }),
            "same stamp, other value" => (b, a with { Timestamp = b.Timestamp }),
            "older stamp" => (b, a),
            "original stamp, then a fresh one" => (a with { PrepareStampOriginal = true }, b),
            "fresh stamp, then an original one" => (a, b with { PrepareStampOriginal = true }),
            "newer count" => (Count(a, 3), Count(b, 4)),
            "count, then a value without one" => (Count(a, 3), b with { Value = GCounterState(("A", 9)) }),
            _ => (a, b),
        };

        var (kept, rows) = await RunAsync(LatticeOptions.DefaultMaxDurableUnresolvedReplayWork);
        var (expected, _) = await RunAsync(cap: 0);

        Assert.That(rows, Is.EqualTo(recorded));
        Assert.That(kept, Is.EqualTo(expected));

        async Task<(byte[]?[] Values, int Recorded)> RunAsync(int cap)
        {
            var leaf = new DeferredWorkLeaf { Cap = cap, MergeMode = shape.Contains("count") ? LatticeMergeMode.GCounter : null };
            leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(TxStatus.InFlight);
            leaf.Wal[0].GrowTo(1, _ => BuildTerminal(Guid.NewGuid(), committed: false));
            leaf.Wal[1].GrowTo(2, o => o == 1 ? a : b);
            await leaf.ActivateAsync();
            await leaf.RestartAsync(cleanly: false);
            var count = leaf.Row.UnresolvedReplayWork?.Count ?? 0;
            foreach (var transaction in new[] { saga, second }.Distinct())
                await leaf.Grain.ApplyTxTerminalAsync(transaction, committed: true);
            await leaf.RestartAsync(cleanly: true);
            return ([await leaf.Grain.GetAsync(key), await leaf.Grain.GetAsync(secondKey)], count);
        }

        static LatticeMutation AsDelete(LatticeMutation prepare) =>
            prepare with { Kind = MutationKind.Delete, Value = null, IsTombstone = true };

        static LatticeMutation Count(LatticeMutation prepare, long count) => prepare with
        {
            Value = GCounterState(("A", count)), Delta = GCounterDeltaBytes("A", count), Mode = LatticeMergeMode.GCounter,
        };
    }

    [Test]
    public async Task Without_the_ledger_no_prepare_is_dropped_from_a_row_that_still_has_some()
    {
        var (saga, key) = (Guid.NewGuid(), DeferredWorkKey(1));
        var leaf = new DeferredWorkLeaf { Cap = 0 };
        leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(TxStatus.InFlight);
        leaf.Wal[0].GrowTo(1, _ => Filler(0, 50));
        leaf.Wal[1].GrowTo(1, _ => Filler(1, 60));
        await LeaveRowOfAnEarlierBuildAsync(leaf, RepeatedPrepare(saga, key, "first", 200), RepeatedPrepare(saga, key, "second", 201));

        await leaf.ActivateAsync();

        Assert.That(leaf.State.State.UnresolvedReplayWork, Has.Count.EqualTo(2));
    }
}
