using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A read of the log was cut off, and the log does not name its oldest record in time. The leaf cannot tell then whether what it read was whole, and claims
/// nothing of it (issue #7009). That goes for the partitions without an answer. What stands in the others is stored.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int SilentLogPartitions = 8;

    private static string KeyIn(int partition, int n = 0) => DeferredWorkKey(partition, n, SilentLogPartitions);

    /// <summary>
    /// A leaf with a snapshot that covers one row in each partition. Then every partition gets another row that a drive reads, all but the last partition, where
    /// its read fails.
    /// </summary>
    private static async Task<(DeferredWorkLeaf Leaf, Action LogAnswersAgain)> LeafWithACutOffDriveAsync(Func<int, bool> isSilent)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true, PersistInterval = TimeSpan.FromHours(1), Wal = [.. Enumerable.Range(0, SilentLogPartitions).Select(static _ => new GrowingWal())] };
        for (var p = 0; p < SilentLogPartitions; p++)
        {
            var partition = p;
            leaf.Wal[p].GrowTo(1, _ => BuildCommittedSet(KeyIn(partition), DeferredWorkValue("old"), hlcPhysical: 100));
            leaf.Wal[p].Coordinator.GetTailOffsetAsync(Arg.Any<CancellationToken>()).Returns(
                _ => isSilent(partition) ? new TaskCompletionSource<long>().Task : Task.FromResult(leaf.Wal[partition].TrimWatermark + 1 ?? 0));
        }

        var silent = isSilent;
        isSilent = static _ => false;
        await leaf.ActivateAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored?.SnapshotOffsetsByPartition, Is.EqualTo(Enumerable.Repeat(1L, SilentLogPartitions)), "precondition: a snapshot covers all partitions");
        for (var p = 0; p < SilentLogPartitions; p++)
        {
            var partition = p;
            leaf.Wal[p].GrowTo(3, o => BuildCommittedSet(KeyIn(partition, (int)o - 1), DeferredWorkValue("new"), hlcPhysical: 200 + o));
        }

        leaf.Wal[^1].OnRead = () =>
        {
            isSilent = silent;
            throw new IOException("the storage account does not answer");
        };
        try
        {
            await leaf.Grain.DriveStarvedCheckpointAsync();
        }
        catch (IOException)
        {
        }

        leaf.Wal[^1].OnRead = null;
        return (leaf, () => isSilent = static _ => false);
    }

    private static Task CloseAsync(DeferredWorkLeaf leaf) => ((IGrainBase)leaf.Grain).OnDeactivateAsync(
        new DeactivationReason(DeactivationReasonCode.ShuttingDown, "the silo stops"), CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(30));

    [Test]
    public async Task A_leaf_stores_what_it_has_read_in_the_partitions_that_answer(
        [Values("none", "the first", "one in the middle", "all")] string silent, [Values] bool isAskedAgain)
    {
        bool IsSilent(int p) => silent switch { "none" => false, "the first" => p == 0, "one in the middle" => p == 3, _ => true };
        var (leaf, logAnswersAgain) = await LeafWithACutOffDriveAsync(IsSilent);
        if (isAskedAgain)
        {
            await leaf.Grain.SetAsync(KeyIn(1, 5), DeferredWorkValue("own"));
            await leaf.Grain.CaptureSnapshotAsync();
        }

        await CloseAsync(leaf);

        // The drive read partitions 0 to 6. The last one has nothing new to store.
        long Claimed(int p) => IsSilent(p) || p == SilentLogPartitions - 1 ? 1 : 3;
        var expected = Enumerable.Range(0, SilentLogPartitions).Select(Claimed).ToArray();
        long[] At(long[]? positions) => [.. (positions ?? []).Select((at, p) => p == 1 && !IsSilent(1) ? Math.Min(at, 3) : at)];
        Assert.Multiple(() =>
        {
            var row = At(leaf.Row.ProjectionCheckpointOffsetsByPartition);
            for (var p = 0; p < expected.Length; p++)
            {
                var stored = p < row.Length ? row[p] : -1;
                Assert.That(stored, IsSilent(p) ? Is.LessThanOrEqualTo(1) : Is.EqualTo(expected[p]), $"the row in partition {p}");
            }

            Assert.That(At(leaf.Stored!.SnapshotOffsetsByPartition), Is.EqualTo(expected), "the snapshot");
        });

        logAnswersAgain();
        leaf.Crash();
        for (var restart = 0; restart < 2; restart++)
        {
            await leaf.ActivateAsync();
            for (var p = 0; p < SilentLogPartitions; p++)
            {
                Assert.That(await leaf.Grain.GetAsync(KeyIn(p)), Is.EqualTo(DeferredWorkValue("old")), $"partition {p}");
                Assert.That(await leaf.Grain.GetAsync(KeyIn(p, 1)), Is.EqualTo(DeferredWorkValue("new")), $"partition {p}");
                Assert.That(await leaf.Grain.GetAsync(KeyIn(p, 2)), Is.EqualTo(DeferredWorkValue("new")), $"partition {p}");
            }
        }
    }

    /// <summary>
    /// The log of the silent partition was trimmed under the drive, which had not read the records that are gone. The leaf has not stored a position above them,
    /// and refuses to open.
    /// </summary>
    [Test]
    public async Task A_leaf_does_not_hide_a_trim_in_a_partition_that_does_not_answer([Values] bool isAskedAgain)
    {
        var (leaf, logAnswersAgain) = await LeafWithACutOffDriveAsync(static p => p == 3);
        leaf.Wal[3].TrimThrough(2);
        if (isAskedAgain)
            await leaf.Grain.CaptureSnapshotAsync();
        await CloseAsync(leaf);
        logAnswersAgain();

        await AssertRefusesToOpenAsync(leaf, "records above what was stored are gone");
        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition![4], Is.EqualTo(3), "the others were stored");
    }

    /// <summary>
    /// The row names a position, but there is no snapshot, so the leaf reads its log from the start again. The log confirms what it has read so far, and
    /// is trimmed after that. The confirmation goes as far as that reading had come, not up to the position in the row.
    /// </summary>
    [Test]
    public async Task What_the_log_confirms_while_a_leaf_reads_from_the_start_ends_where_it_had_read_to()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true };
        var wal = leaf.Wal[0];
        wal.GrowTo(11, o => BuildCommittedSet(DeferredWorkKey(0, (int)o), DeferredWorkValue("own"), hlcPhysical: 100 + o));
        wal.GrowTo(20, OtherLeafsRecord);
        leaf.EditRow(row =>
        {
            row.ProjectionCheckpointOffset = 20;
            row.ProjectionCheckpointOffsetAssigned = true;
            row.ProjectionCheckpointOffsetsByPartition = [20, -1];
        });
        wal.MaxRecordsPerSlice = 2;
        List<long> claims = [];
        var reads = 0;
        wal.OnRead = async () =>
        {
            if (++reads is not (4 or 6))
                return;
            await leaf.Grain.CaptureSnapshotAsync();
            claims.Add(leaf.Stored!.SnapshotOffsetsByPartition![0]);
            if (reads == 4)
                wal.TrimThrough(15);
        };

        for (var attempt = 0; attempt < 2; attempt++)
            await AssertRefusesToOpenAsync(leaf, $"attempt {attempt}: the leaf had not read all that is gone");
        Assert.That(claims[0], Is.InRange(1, 7), "precondition: the first snapshot claims what was read by then");
        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![0], Is.EqualTo(claims[0]), "no later one hides the gap");
    }
}
