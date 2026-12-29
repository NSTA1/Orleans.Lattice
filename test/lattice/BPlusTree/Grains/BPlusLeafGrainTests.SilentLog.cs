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

    /// <summary>The partition that <see cref="LeafThatReadOnWhileItsLogFailsAsync"/> trims, and whose question fails.</summary>
    private const int FailingPartition = 3;

    /// <summary>
    /// A leaf with a snapshot that covers one row in each partition, and three more rows in each that a drive reads. From then on the question for the oldest
    /// record of one partition ends in an error, or in none until the call times out. If <paramref name="isTrimmed"/>, that log is trimmed between two reads, and
    /// the leaf never sees the row <c>KeyIn(FailingPartition, 2)</c>.
    /// </summary>
    private static async Task<(DeferredWorkLeaf Leaf, Action LogAnswersAgain, Func<int> Questions)> LeafThatReadOnWhileItsLogFailsAsync(
        bool isTrimmed, bool answersWithAnError, bool isCutOff, int maxLeafKeys = 128)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true, MaxLeafKeys = maxLeafKeys, AsyncSplits = false, PersistInterval = TimeSpan.FromHours(1), Wal = [.. Enumerable.Range(0, SilentLogPartitions).Select(static _ => new GrowingWal())] };
        var (fails, questions) = (false, 0);
        for (var p = 0; p < SilentLogPartitions; p++)
        {
            var partition = p;
            leaf.Wal[p].GrowTo(1, _ => BuildCommittedSet(KeyIn(partition), DeferredWorkValue("old"), hlcPhysical: 100));
            leaf.Wal[p].Coordinator.GetTailOffsetAsync(Arg.Any<CancellationToken>()).Returns(async _ =>
            {
                questions++;
                if (fails && partition == FailingPartition)
                {
                    if (!answersWithAnError)
                        await Task.Delay(TimeSpan.FromSeconds(3));
                    throw answersWithAnError ? new IOException("the storage answers with an error") : new TimeoutException("the call got no answer");
                }

                return leaf.Wal[partition].TrimWatermark + 1 ?? 0;
            });
        }

        await leaf.ActivateAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        AppendInEachPartition(leaf, through: 4);
        leaf.Wal[FailingPartition].MaxRecordsPerSlice = 1;
        leaf.Wal[FailingPartition].OnRead = () =>
        {
            fails = true;
            if (isTrimmed)
                leaf.Wal[FailingPartition].TrimThrough(3);
            return Task.CompletedTask;
        };
        if (isCutOff)
            leaf.Wal[^1].OnRead = static () => throw new IOException("the storage account does not answer");
        await DriveAsync(leaf);
        leaf.Wal[^1].OnRead = leaf.Wal[FailingPartition].OnRead = null;
        return (leaf, () => fails = false, () => questions);
    }

    private static void AppendInEachPartition(DeferredWorkLeaf leaf, long through)
    {
        for (var p = 0; p < SilentLogPartitions; p++)
        {
            var partition = p;
            leaf.Wal[p].GrowTo(through, o => BuildCommittedSet(KeyIn(partition, (int)o - 1), DeferredWorkValue("new"), hlcPhysical: 200 + o));
        }
    }

    private static async Task DriveAsync(DeferredWorkLeaf leaf)
    {
        try
        {
            await leaf.Grain.DriveStarvedCheckpointAsync();
        }
        catch (Exception fault) when (fault is IOException or TimeoutException or LeafProjectionStaleException)
        {
        }
    }

    /// <summary>
    /// A record is gone that the leaf has not read, and the log cannot say so when it is asked. The leaf claims nothing there, and its next opening refuses
    /// instead of answering that the key is absent. That holds too if the leaf reads on once the log answers again: this read begins above the gap, and
    /// nothing is missing from it.
    /// </summary>
    [Test]
    public async Task A_leaf_does_not_hide_a_trim_that_the_log_could_not_tell_it_of(
        [Values] bool answersWithAnError, [Values] bool isCutOff, [Values] bool readsOnOnceItAnswers)
    {
        var (leaf, logAnswersAgain, _) = await LeafThatReadOnWhileItsLogFailsAsync(isTrimmed: true, answersWithAnError, isCutOff);
        if (readsOnOnceItAnswers)
        {
            logAnswersAgain();
            AppendInEachPartition(leaf, through: 5);
            await DriveAsync(leaf);
        }

        await leaf.Grain.CaptureSnapshotAsync();
        await CloseAsync(leaf);
        logAnswersAgain();

        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![FailingPartition], Is.EqualTo(1), "nothing above the gap is claimed");
        if (!readsOnOnceItAnswers)
            Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![FailingPartition + 1], Is.EqualTo(4), "the others are stored");
        await AssertRefusesToOpenAsync(leaf, "a record is gone that the leaf never read");
    }

    /// <summary>
    /// A snapshot asks the log, and the answer is slow. Meanwhile the leaf reads on, the log is trimmed under that, and the question at the end of the read
    /// fails. Then the slow answer comes. It confirms what had been read when it was asked, and nothing that was read since.
    /// </summary>
    [Test]
    public async Task A_late_answer_of_the_log_does_not_confirm_what_was_read_after_the_question([Values] bool asksDuringTheRead)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true, PersistInterval = TimeSpan.FromHours(1) };
        var wal = leaf.Wal[0];
        var (fails, isAsked, answer) = (false, new TaskCompletionSource(), (TaskCompletionSource<long>?)null);
        wal.Coordinator.GetTailOffsetAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            if (answer is { } late && isAsked.TrySetResult())
                return late.Task;
            return fails ? Task.FromException<long>(new IOException("the storage answers with an error")) : Task.FromResult(wal.TrimWatermark + 1 ?? 0);
        });
        Append(through: 1);
        await leaf.ActivateAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        wal.MaxRecordsPerSlice = 1;
        var question = Task.CompletedTask;
        async Task AskAsync()
        {
            answer = new();
            question = leaf.Grain.CaptureSnapshotAsync();
            await isAsked.Task.WaitAsync(TimeSpan.FromSeconds(10));
        }

        Append(through: 5);
        var reads = 0;
        wal.OnRead = async () =>
        {
            fails = true;
            if (++reads != 2 || !asksDuringTheRead)
                return;
            await AskAsync();
            wal.TrimThrough(4);
        };
        await DriveAsync(leaf);
        if (!asksDuringTheRead)
        {
            await AskAsync();
            Append(through: 8);
            fails = false;
            wal.OnRead = () =>
            {
                fails = true;
                wal.TrimThrough(7);
                return Task.CompletedTask;
            };
            await DriveAsync(leaf);
        }

        wal.OnRead = null;
        answer!.SetResult(0);
        await question.WaitAsync(TimeSpan.FromSeconds(10));
        fails = false;
        await leaf.Grain.CaptureSnapshotAsync();
        await CloseAsync(leaf);

        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![0], Is.EqualTo(asksDuringTheRead ? 2 : 5), "what had been read when the log was asked");
        await AssertRefusesToOpenAsync(leaf, "a record is gone that the leaf never read");

        void Append(long through) =>
            wal.GrowTo(through, o => BuildCommittedSet(DeferredWorkKey(0, (int)o), DeferredWorkValue("own"), hlcPhysical: 100 + o));
    }

    /// <summary>
    /// Nothing is missing, but the question for one partition fails. The leaf answers all the same, stores the other partitions and closes. Once the log
    /// answers, be it before or after a restart, it stores that partition too, and asks no more.
    /// </summary>
    [Test]
    public async Task A_leaf_whose_log_fails_in_one_partition_goes_on_without_it([Values] bool restartsFirst)
    {
        var (leaf, logAnswersAgain, questions) = await LeafThatReadOnWhileItsLogFailsAsync(isTrimmed: false, answersWithAnError: true, isCutOff: false);
        await AssertHasAllAsync("while the question fails");
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition, Is.EqualTo(Enumerable.Range(0, SilentLogPartitions).Select(static p => p == FailingPartition ? 1L : 4L)));
        if (restartsFirst)
        {
            await CloseAsync(leaf);
            leaf.Crash();
            await Assert.ThatAsync(
                async () =>
                {
                    await leaf.ActivateAsync();
                    await leaf.Grain.GetAsync(KeyIn(0));
                },
                Throws.InstanceOf<LatticeSaturatedException>().With.Message.Contains($"partition {FailingPartition} of its log"),
                "it has to read that partition again, and says which one it is");
            logAnswersAgain();
            leaf.Crash();
            await leaf.ActivateAsync();
            await AssertHasAllAsync("after the restart");
        }

        logAnswersAgain();
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition, Has.All.EqualTo(4L), "the log has confirmed what was read");
        var asked = questions();
        await leaf.Grain.SetAsync(KeyIn(FailingPartition, 9), DeferredWorkValue("own"));
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(questions(), Is.EqualTo(asked), "it does not ask again for its own writes");

        async Task AssertHasAllAsync(string when)
        {
            for (var p = 0; p < SilentLogPartitions; p++)
            {
                for (var n = 0; n < 4; n++)
                    Assert.That(await leaf.Grain.GetAsync(KeyIn(p, n)), Is.EqualTo(DeferredWorkValue(n == 0 ? "old" : "new")), $"{when}, partition {p}, row {n}");
            }
        }
    }

    /// <summary>A new leaf reads the log from where its old leaf says that it had read it. That does not go above a gap either.</summary>
    [Test]
    public async Task A_new_leaf_is_not_told_of_reads_that_the_log_has_not_confirmed([Values] bool isCutOff)
    {
        var (leaf, _, _) = await LeafThatReadOnWhileItsLogFailsAsync(isTrimmed: true, answersWithAnError: true, isCutOff, maxLeafKeys: 32);
        List<SiblingInitialization> births = [];
        leaf.Sibling.InitializeSiblingAsync(Arg.Do<SiblingInitialization>(births.Add)).Returns(Task.CompletedTask);
        for (var n = 7; n < 16; n++)
            await leaf.Grain.SetAsync(KeyIn(0, n), DeferredWorkValue("own"));

        Assert.That(births, Is.Not.Empty, "precondition: the leaf has divided");
        Assert.That(births[0].ReadPositionsAtBirth![FailingPartition], Is.LessThanOrEqualTo(1), "the gap lies above");
        Assert.That(births[0].ReadPositionsAtBirth![FailingPartition + 1], Is.EqualTo(isCutOff ? 1 : 4), "a read that was cut off has confirmed nothing yet");
    }
}
