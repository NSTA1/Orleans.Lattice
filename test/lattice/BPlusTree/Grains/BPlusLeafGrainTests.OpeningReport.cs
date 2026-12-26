using Microsoft.Extensions.Logging;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The line written when a leaf has opened (issue #7004). It is what a lost record is explained
/// from: where each partition was started and why, and what was passed unread or held back.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task Opening_that_only_reads_says_where_it_started_at_debug()
    {
        var leaf = await StopWithUnreadRecordsAsync(new DeferredWorkLeaf());
        await leaf.ActivateAsync();

        Assert.That(OpeningLines(leaf, LogLevel.Information), Is.Empty);
        var line = OpeningLines(leaf, LogLevel.Debug)[^1];
        Assert.That(line, Does.Contain("opened in attempt 1 (warm)")
            .And.Contain("0 from the row, 0 applied, 0 left, 0 undecided")
            .And.Contain("p0 1 (snapshot) to 20; p1 1 (snapshot) to 2. Commits are in p0."));
    }

    [Test]
    public async Task First_opening_says_it_started_at_the_start_of_the_log()
    {
        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].GrowTo(3, o => BuildCommittedSet(DeferredWorkKey(0, (int)o), DeferredWorkValue("v"), hlcPhysical: 100 + o));
        await leaf.ActivateAsync();

        Assert.That(OpeningLines(leaf, LogLevel.Debug).Single(), Does.Contain("(cold)").And.Contain("p0 -1 (start of the log) to 3"));
    }

    [Test]
    public async Task Opening_that_applies_held_back_records_counts_them()
    {
        var saga = Guid.NewGuid();
        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].GrowTo(1, _ => BuildTerminal(saga, committed: true));
        leaf.Wal[1].GrowTo(2, o => o == 1
            ? BuildPreparedSet(saga, DeferredWorkKey(1), DeferredWorkValue("v"), hlcPhysical: 100)
            : BuildPreparedSet(Guid.NewGuid(), DeferredWorkKey(1, 1), DeferredWorkValue("undecided"), hlcPhysical: 110));
        await leaf.ActivateAsync();

        Assert.That(OpeningLines(leaf, LogLevel.Information).Single(), Does.Contain("0 from the row, 1 applied, 1 left, 1 undecided"));

        await leaf.RestartAsync(cleanly: true);
        Assert.That(OpeningLines(leaf, LogLevel.Information)[^1], Does.Contain("3 from the row, 0 applied, 1 left, 1 undecided"));
    }

    [Test]
    [NonParallelizable]
    public Task Opening_says_what_its_cut_passed_unread_and_when_it_left_the_commits_alone([Values] bool otherPartitionHeld) => OneTurnAtATimeAsync(async () =>
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var (leaf, foreignHigh) = await StopWithCutsAsync();
            foreignHigh[1] = otherPartitionHeld ? leaf.Wal[1].NewestOffset : 1;
            await leaf.ActivateAsync();

            var line = OpeningLines(leaf, LogLevel.Information)[^1];
            Assert.That(line, Does.Contain("p0 ").And.Contain(" to 20, ").And.Contain("passed unread from 1 to 20").And.Contain("Commits are in p0, passed unread as"));
            Assert.That(line, otherPartitionHeld
                ? Does.Contain("p1 1 (snapshot) to 2.").And.Contain("first left out as another partition had unread records")
                : Does.Contain("p1 2 (cut) to 2, row 1, snapshot 1, passed unread from 1 to 2").And.Not.Contain("left out"));
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    });

    [Test]
    [NonParallelizable]
    public Task Open_leaf_that_moves_past_the_commits_unread_says_so() => OneTurnAtATimeAsync(async () =>
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var (leaf, _) = await StopWithCutsAsync();
            await leaf.ActivateAsync();
            Assert.That(Moves(), Is.Empty);

            leaf.Wal[0].GrowTo(25, _ => BuildTerminal(Guid.NewGuid(), committed: true));
            leaf.Wal[1].GrowTo(4, o => BuildCommittedSet("other", DeferredWorkValue("v"), hlcPhysical: 200 + o));
            await leaf.Grain.TryAdvanceCheckpointFromCutAsync(DeferredWorkPartitions);
            Assert.That(Moves(), Has.Length.EqualTo(1));
            Assert.That(Moves()[0], Does.Contain("in p0 from 20 to 25 by a cut, with 0 held-back records and 0 undecided batches"));

            string[] Moves() => [.. leaf.Logs.At(LogLevel.Debug).Where(l => l.Contains("moves past the commits", StringComparison.Ordinal))];
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    });

    [Test]
    public async Task Leaf_opens_when_the_log_of_its_opening_fails()
    {
        var leaf = await StopWithUnreadRecordsAsync(new DeferredWorkLeaf());
        leaf.Logs.FailsFor = nameof(LeafOpeningReport);
        await leaf.ActivateAsync();

        await AssertOpenedCompleteAsync(leaf, DeferredWorkKey(0, 20));
    }

    [Test]
    public async Task Leaf_without_a_tree_opens_without_asking_the_registry()
    {
        // The registry may be creating this very leaf for its own tree, and then waits for it.
        var leaf = new DeferredWorkLeaf();
        leaf.EditRow(row => row.TreeId = null);
        await leaf.ActivateAsync();

        Assert.That(leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).ReceivedCalls(), Is.Empty);
    }

    [Test]
    public void Report_ignores_a_number_that_is_no_partition([Values(-1, LeafOpeningReport.MaxPartitions)] int partition)
    {
        var report = new LeafOpeningReport(attempt: 1, row: [5]);
        report.NoteSnapshot(partition, 1);
        report.NoteStart(partition, 1, "snapshot");
        report.NoteCut(partition, 1, 2);

        Assert.That((report.IsCut(partition, 2), report.IsSnapshot(partition, 1), report.IsNotable), Is.EqualTo((false, false, false)));
        Assert.That(report.Describe(_ => 7, commitPartition: partition), Does.StartWith("p0 not begun to 7, row 5. Commits are in p"));
    }

    [Test]
    public void Report_takes_a_partition_the_row_does_not_know()
    {
        var report = new LeafOpeningReport(attempt: 1, row: [5]);
        report.NoteStart(2, 3, "birth");

        Assert.That(report.Describe(_ => 7, commitPartition: null), Is.EqualTo("p0 not begun to 7, row 5; p1 not begun to 7; p2 3 (birth) to 7"));
    }

    /// <summary>
    /// A closed leaf with unread records in both partitions, and a log that takes cuts. The
    /// array says how far each partition holds records of the leaf that it has to read.
    /// </summary>
    private static async Task<(DeferredWorkLeaf Leaf, long[] ForeignHigh)> StopWithCutsAsync()
    {
        var rig = new LiveAdvanceRig(DeferredWorkPartitions);
        rig.FenceGate.IsPreArmOpen = true;
        await InitialiseOwnMarkerAsync(rig);
        var leaf = new DeferredWorkLeaf(rig) { MaxConcurrentReplays = 1 };
        var foreignHigh = new long[] { 1, 1 };
        var cuts = 0;
        rig.Shard.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                var p = cuts++ % DeferredWorkPartitions;
                return Task.FromResult(new WalSplitCut(leaf.Wal[p].Head, foreignHigh[p], UnstampedWatermark: -1));
            });
        await StopWithUnreadRecordsAsync(leaf);
        cuts = 0;
        return (leaf, foreignHigh);
    }

    private static string[] OpeningLines(DeferredWorkLeaf leaf, LogLevel level) =>
        [.. leaf.Logs.At(level).Where(line => line.Contains(" opened in attempt ", StringComparison.Ordinal))];
}