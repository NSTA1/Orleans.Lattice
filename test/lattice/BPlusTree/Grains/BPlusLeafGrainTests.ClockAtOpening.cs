using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The clock a leaf opens with (issue #7060), and what an empty report may claim of it (issue #7059). A new
/// write must get a stamp above everything the leaf had confirmed, also on a silo whose clock is behind.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static HybridLogicalClock MinutesAhead(int minutes) => new() { WallClockTicks = DateTime.UtcNow.AddMinutes(minutes).Ticks };

    public enum Snapshot
    {
        NamesTheClock,
        AttachedWithoutClock,
        LegacyRowsWithoutClock,
        SegmentsWithoutClock,
    }

    /// <summary>A snapshot that names no clock is one that v10.6.0 has made or stored.</summary>
    [Test]
    public async Task A_leaf_that_opens_from_a_snapshot_has_a_clock_at_or_above_everything_in_it([Values] Snapshot kind)
    {
        var ahead = MinutesAhead(10);
        LeafSnapshotRow[] rows = [Row("j", MinutesAhead(-1)), Row("k", ahead), Row("l", MinutesAhead(-2))];
        var blob = new LeafSnapshotBlob { SnapshotOffset = 50, CapturedAtTicks = DateTime.UtcNow.Ticks };
        switch (kind)
        {
            case Snapshot.NamesTheClock:
                // The delete with this stamp has left no row.
                blob.EncodedRows = LeafSnapshotCodec.Encode([rows[0], rows[2]]);
                blob.LeafClock = ahead;
                break;
            case Snapshot.LegacyRowsWithoutClock:
                blob.Rows = rows;
                break;
            case Snapshot.AttachedWithoutClock:
                blob.EncodedRows = LeafSnapshotCodec.Encode(rows);
                break;
            default:
                blob.SegmentCount = 1;
                break;
        }

        var (grain, _, snapshots, _) = CreateGrainWithSnapshotAndCoordinator(blob, persistedCheckpoint: 10, walHead: 50);
        snapshots.LoadSegmentFrameAsync(0, Arg.Any<CancellationToken>()).Returns(Task.FromResult<byte[]?>(LeafSnapshotCodec.Encode(rows)));

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        Assert.That(await grain.GetClockAsync(), Is.GreaterThanOrEqualTo(ahead));
        await grain.SetAsync("k", [2]);
        Assert.That(await grain.GetAsync("k"), Is.EqualTo(new byte[] { 2 }));

        static LeafSnapshotRow Row(string key, HybridLogicalClock stamp) => new(key, LwwValue<byte[]>.Create([1], stamp));
    }

    [Test]
    public async Task A_snapshot_names_a_clock_at_or_above_the_leafs_and_every_rows()
    {
        LeafSnapshotBlob? saved = null;
        var (grain, state, _, snapshots) = CreateResidualLeaf(walPartitions: 1);
        snapshots.SaveAsync(Arg.Do<LeafSnapshotBlob>(b => saved = b), Arg.Any<CancellationToken>()).Returns(Task.FromResult(LeafSnapshotSaveOutcome.Kept));
        await grain.SetAsync("k", [1]);
        await AsProjection(grain).SetCheckpointOffsetAsync(1, default);

        await grain.CaptureSnapshotAsync();
        Assert.That(saved!.LeafClock, Is.EqualTo(state.State.Clock));

        // As a leaf that an older build had opened with a clock behind its rows.
        var row = grain.EntriesForTest["k"].Timestamp;
        state.State.Clock = MinutesAhead(-10);
        await AsProjection(grain).SetCheckpointOffsetAsync(2, default);
        await grain.CaptureSnapshotAsync();
        Assert.That(saved!.LeafClock, Is.EqualTo(row));
    }
    [Test]
    public async Task A_leaf_that_was_never_written_to_keeps_its_zero_clock_when_it_opens_from_a_snapshot()
    {
        var blob = new LeafSnapshotBlob { SnapshotOffset = 50, CapturedAtTicks = DateTime.UtcNow.Ticks };
        var (grain, state, _, _) = CreateGrainWithSnapshotAndCoordinator(blob, persistedCheckpoint: 10, walHead: 50);

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(50), "precondition: it opened from the snapshot");
        Assert.That(state.State.Clock, Is.EqualTo(HybridLogicalClock.Zero));
    }

    [Test]
    public async Task An_empty_report_claims_no_clock_that_the_stored_row_does_not_have()
    {
        var log = new FakeCommitLogWriter();
        var (grain, state, lastFlush, _) = CreateResidualLeaf(walPartitions: 2, commitLog: log);
        var (_, partition) = FirstKeyInNonZeroPartition(2);
        var elsewhere = Enumerable.Range(0, 100).Select(i => $"e{i}").First(k => WalPartitionHash.Compute(k, 2) == 0);
        var stored = HybridLogicalClock.Zero;
        state.OnWriteState = row => stored = row.Clock;
        await grain.SetAsync(elsewhere, [1]);
        await AsProjection(grain).SetCheckpointOffsetAsync(1, default);
        await AsProjection(grain).FlushCheckpointAsync(default);
        Assert.That(stored, Is.GreaterThan(HybridLogicalClock.Zero), "precondition: the row is stored with a clock");

        log.ThrowOnAppend = new TimeoutException("not appended");
        Assert.That(async () => await grain.SetAsync(elsewhere, [2]), Throws.InstanceOf<TimeoutException>());
        Assert.That(state.State.Clock, Is.GreaterThan(stored), "precondition: the failed write moved the clock");
        await grain.FlushDurableMaterialiserFrontierAsync();

        var reported = lastFlush()![partition];
        Assert.Multiple(() =>
        {
            Assert.That(reported.CheckpointOffset, Is.EqualTo(-1), "the leaf holds nothing there");
            Assert.That(reported.Frontier, Is.EqualTo(stored));
        });
    }

    /// <summary>A row write that fails stores nothing, so the report stays at the row before it until one succeeds.</summary>
    [Test]
    public async Task An_empty_report_follows_the_row_only_once_it_is_stored()
    {
        var (grain, state, lastFlush, _) = CreateResidualLeaf(walPartitions: 2, commitLog: new FakeCommitLogWriter());
        var (_, partition) = FirstKeyInNonZeroPartition(2);
        var elsewhere = Enumerable.Range(0, 100).Select(i => $"e{i}").First(k => WalPartitionHash.Compute(k, 2) == 0);
        var stored = HybridLogicalClock.Zero;
        state.OnWriteState = row => stored = row.Clock;
        await grain.SetAsync(elsewhere, [1]);
        await AsProjection(grain).SetCheckpointOffsetAsync(1, default);
        await grain.FlushDurableMaterialiserFrontierAsync();
        var first = stored;
        Assert.That(lastFlush()![partition].Frontier, Is.EqualTo(first).And.GreaterThan(HybridLogicalClock.Zero));

        await grain.SetAsync(elsewhere, [2]);
        state.ThrowOnWrite = new TimeoutException("row not stored");
        Assert.That(async () => await AsProjection(grain).SetCheckpointOffsetAsync(2, default), Throws.InstanceOf<TimeoutException>());
        await grain.FlushDurableMaterialiserFrontierAsync();
        Assert.That(stored, Is.EqualTo(first), "precondition: no other row was stored");
        Assert.That(lastFlush()![partition].Frontier, Is.EqualTo(first), "after the failed write");

        await AsProjection(grain).FlushCheckpointAsync(default);
        await grain.FlushDurableMaterialiserFrontierAsync();
        Assert.That(stored, Is.GreaterThan(first), "precondition: the write was repeated");
        Assert.That(lastFlush()![partition].Frontier, Is.EqualTo(stored), "after the repeated write");
    }

    [Test]
    public async Task An_empty_report_after_an_opening_names_the_clock_of_the_loaded_row()
    {
        var (grain, state, lastFlush, _) = CreateResidualLeaf(walPartitions: 2, commitLog: new FakeCommitLogWriter());
        var (_, partition) = FirstKeyInNonZeroPartition(2);
        var loaded = MinutesAhead(-10);
        state.State.Clock = loaded;
        try
        {
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
        }
        catch (InvalidOperationException)
        {
            // This leaf has no log to read. It has loaded its row before that.
        }

        await grain.FlushDurableMaterialiserFrontierAsync();
        Assert.That(lastFlush()![partition].Frontier, Is.EqualTo(loaded));
    }
}
