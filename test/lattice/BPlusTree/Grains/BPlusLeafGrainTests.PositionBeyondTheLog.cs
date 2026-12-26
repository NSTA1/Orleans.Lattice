using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>Issue #7037: a leaf corrects a stored position beyond the end of its log when it opens.</summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>A leaf with four rows of each partition in its snapshot and four more only in the log. The first record has offset 1.</summary>
    private static async Task<DeferredWorkLeaf> LeafWithASnapshotAsync()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true };
        leaf.Wal[0].GrowTo(4, o => BuildCommittedSet(DeferredWorkKey(0, (int)o - 1), DeferredWorkValue("old"), hlcPhysical: 100 + o));
        leaf.Wal[1].GrowTo(4, o => BuildCommittedSet(DeferredWorkKey(1, (int)o - 1), DeferredWorkValue("old"), hlcPhysical: 100 + o));
        await leaf.ActivateAsync();
        await leaf.RestartAsync(cleanly: true);
        Assert.That(leaf.Stored?.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { 4, 4 }), "precondition: the snapshot has the first rows");
        AppendUnsaved(leaf, 0, 4);
        return leaf;
    }

    /// <summary>A silo of an earlier version that keeps the snapshot cannot lower its claim. The leaf opens all the same, each time.</summary>
    [Test]
    public async Task A_leaf_with_a_position_beyond_its_log_opens_whole_whoever_keeps_its_snapshot([Values] bool earlierVersion)
    {
        var leaf = await LeafWithASnapshotAsync();
        leaf.EditRow(row => (row.ProjectionCheckpointOffset, row.ProjectionCheckpointOffsetsByPartition) = (300, [300, 4]));
        (leaf.Stored!.SnapshotOffset, leaf.Stored.SnapshotOffsetsByPartition) = (300, [300, 4]);
        leaf.StoreIsOlder = earlierVersion;
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;

        for (var opening = 0; opening < 2; opening++)
        {
            await AssertServesAsync(leaf, partition: 0, count: 4, "new");
            await AssertServesAsync(leaf, partition: 1, count: 4, "old");
        }

        Assert.That(leaf.Row.ProjectionCheckpointOffset, Is.LessThanOrEqualTo(leaf.Wal[0].NewestOffset));
        Assert.That(leaf.Stored.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { earlierVersion ? 300 : -1, 4 }));
    }

    [Test]
    public async Task A_birth_position_beyond_the_log_is_dropped()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true };
        leaf.Wal[0].GrowTo(1, o => BuildCommittedSet("other", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        AppendUnsaved(leaf, 0, 4);
        leaf.EditRow(row => row.BirthReadPositions = [300, -1]);

        await AssertServesAsync(leaf, partition: 0, count: 4, "new");

        Assert.That(leaf.Row.BirthReadPositions, Is.EqualTo(new long[] { -1, -1 }));
    }

    /// <summary>A position at the end of the log would skip the next record. The one of the last record is true.</summary>
    [TestCase(9, true)]
    [TestCase(8, false)]
    public async Task Only_a_position_at_or_beyond_the_end_is_corrected(long position, bool corrected)
    {
        var leaf = await LeafWithASnapshotAsync();
        await leaf.ActivateAsync();
        await leaf.RestartAsync(cleanly: true);
        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![0], Is.EqualTo(8), "precondition: the snapshot has the whole log");
        leaf.EditRow(row => (row.ProjectionCheckpointOffset, row.ProjectionCheckpointOffsetsByPartition) = (position, [position, 4]));
        (leaf.Stored.SnapshotOffset, leaf.Stored.SnapshotOffsetsByPartition) = (position, [position, 4]);
        foreach (var wal in leaf.Wal)
            wal.Coordinator.ClearReceivedCalls();

        await AssertServesAsync(leaf, partition: 0, count: 4, "new");

        Assert.That(leaf.Logs.Warnings.Count(warning => warning.Contains("#7037", StringComparison.Ordinal)), Is.EqualTo(corrected ? 1 : 0));
        if (corrected)
            return;

        // A healthy leaf asks for the end of its log as before, and nothing else.
        foreach (var wal in leaf.Wal)
        {
            await wal.Coordinator.Received(1).GetHeadOffsetAsync(Arg.Any<CancellationToken>());
            await wal.Coordinator.DidNotReceive().GetTailOffsetAsync(Arg.Any<CancellationToken>());
        }
    }
}
