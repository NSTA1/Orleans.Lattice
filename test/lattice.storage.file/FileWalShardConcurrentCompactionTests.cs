using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;
using IoKind = Orleans.Lattice.Storage.File.Tests.RecordingFileWalFileSystem.IoKind;
using IoTarget = Orleans.Lattice.Storage.File.Tests.RecordingFileWalFileSystem.IoTarget;

namespace Orleans.Lattice.Storage.File.Tests;

/// <summary>
/// Regression tests for issue #6905: a File WAL compaction rewrote the whole
/// shard while holding the shard's gate and on the calling thread, so every
/// append and read on the shard waited for a copy proportional to its live
/// bytes, and the call that triggered it - a WAL GC pass, or the WAL grain's
/// activation or resync - was blocked for as long.
/// <para>
/// Each test freezes a compaction by holding the <c>Flush(true)</c> of its
/// compaction target through <see cref="RecordingFileWalFileSystem"/>. That
/// flush ends the copy step: every snapshot record has been written, and the
/// gate must not be held. Waits are bounded, so a regression that holds the
/// gate across the copy fails naming the operation that could not get
/// through, rather than hanging the run.
/// </para>
/// </summary>
[TestFixture]
public sealed class FileWalShardConcurrentCompactionTests
{
    private const string TreeId = "tree-concurrent-compaction";
    private const int PayloadBytes = 1024;

    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(15);

    private ServiceProvider _services = null!;
    private Serializer<WalRecord> _serializer = null!;
    private string _root = null!;

    /// <summary>The call that admits a compaction.</summary>
    public enum Trigger
    {
        /// <summary><c>TrimAsync</c>, whose own evaluation crosses the ratio.</summary>
        Trim,

        /// <summary><c>EvaluateCompactionAsync</c>, the WAL GC's path for a shard it cannot trim.</summary>
        Evaluate,

        /// <summary><c>ReconcileAsync</c>, the WAL grain's activation and resync path.</summary>
        Reconcile,
    }

    [OneTimeSetUp]
    public void OneTimeSetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _serializer = _services.GetRequiredService<Serializer<WalRecord>>();
    }

    [OneTimeTearDown]
    public void OneTimeTearDown() => _services.Dispose();

    [SetUp]
    public void SetUp()
    {
        _root = Path.Combine(Path.GetTempPath(), "lattice-file-wal-concurrent-compaction", Guid.NewGuid().ToString("N"));
        System.IO.Directory.CreateDirectory(_root);
    }

    [TearDown]
    public void TearDown()
    {
        try
        {
            if (System.IO.Directory.Exists(_root))
            {
                System.IO.Directory.Delete(_root, recursive: true);
            }
        }
        catch (IOException)
        {
            // Best-effort cleanup; a leaked temp directory does not fail the test.
        }
    }

    [TestCase(Trigger.Trim)]
    [TestCase(Trigger.Evaluate)]
    [TestCase(Trigger.Reconcile)]
    public async Task The_call_that_admits_a_compaction_returns_before_the_rewrite_is_copied(Trigger trigger)
    {
        var fileSystem = new RecordingFileWalFileSystem();
        using var sut = await ArrangeCompactionAsync(trigger, fileSystem);
        var start = fileSystem.Events.Count;

        var hold = fileSystem.ArmHold(IoTarget.CompactionTarget);
        try
        {
            // On a thread of its own: a call that ran the rewrite inline would
            // block in the held flush, and the test must fail rather than hang.
            var invocation = Task.Factory.StartNew(
                () => Invoke(trigger, sut),
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
            await hold.Entered.WaitAsync(Patience);

            Assert.That(
                await Task.WhenAny(invocation, Task.Delay(Patience)),
                Is.SameAs(invocation),
                $"{trigger} did not return while its compaction's copy was held: the rewrite runs on the calling thread.");
            var compaction = await invocation;
            Assert.That(
                compaction.IsCompleted,
                Is.False,
                $"{trigger} completed while its own compaction was still copying.");

            hold.Release();
            await compaction.WaitAsync(Patience);
        }
        finally
        {
            hold.Release();
        }

        var offsets = await ReadOffsetsAsync(sut);
        Assert.Multiple(() =>
        {
            Assert.That(fileSystem.Events.Skip(start).Count(e => e.Kind == IoKind.Replace), Is.EqualTo(1));
            Assert.That(offsets, Is.EqualTo(Range(15, 5)));
        });
    }

    [TestCase(Trigger.Trim)]
    [TestCase(Trigger.Evaluate)]
    [TestCase(Trigger.Reconcile)]
    public async Task Appends_and_reads_are_served_while_a_compaction_copies(Trigger trigger)
    {
        var fileSystem = new RecordingFileWalFileSystem();
        using (var sut = await ArrangeCompactionAsync(trigger, fileSystem))
        {
            var hold = fileSystem.ArmHold(IoTarget.CompactionTarget);
            var compaction = Task.Run(() => Invoke(trigger, sut));
            try
            {
                await hold.Entered.WaitAsync(Patience);

                var append = sut.AppendBatchAsync(TreeId, 0, Entries(20, 3), CancellationToken.None);
                Assert.That(
                    await Task.WhenAny(append, Task.Delay(Patience)),
                    Is.SameAs(append),
                    "An append waited for the compaction's copy: the rewrite holds the shard gate.");
                await append;

                var read = ReadEntriesAsync(sut);
                Assert.That(
                    await Task.WhenAny(read, Task.Delay(Patience)),
                    Is.SameAs(read),
                    "A read waited for the compaction's copy: the rewrite holds the shard gate.");
                Assert.That((await read).Select(e => e.Offset), Is.EqualTo(Range(15, 8)));
                Assert.That(compaction.IsCompleted, Is.False, "The append must land while the copy is still held.");
            }
            finally
            {
                hold.Release();
            }

            await compaction.WaitAsync(Patience);

            AssertEntries(await ReadEntriesAsync(sut), Range(15, 8));
            Assert.That(await sut.GetPhysicalByteSizeAsync(TreeId, 0, CancellationToken.None), Is.EqualTo(LogLength()),
                "The physical size must still be the rewritten log's exact length.");
        }

        using var reopened = CreateProvider(PhysicalFileWalFileSystem.Instance);
        AssertEntries(await ReadEntriesAsync(reopened), Range(15, 8));
    }

    [Test]
    public async Task Entries_appended_out_of_order_while_a_compaction_copies_keep_their_payloads_across_the_swap_and_a_reopen()
    {
        // The snapshot holds 5..9 and 14..15, so the entries appended while it
        // copies fall between and above them in offset order, while their
        // records all lie above the snapshot's end of file.
        using (var writer = CreateProvider(PhysicalFileWalFileSystem.Instance, compactionThreshold: 2.0))
        {
            await writer.AppendBatchAsync(TreeId, 0, Entries(0, 10), CancellationToken.None);
            await writer.AppendBatchAsync(TreeId, 0, Entries(14, 2), CancellationToken.None);
            await writer.TrimAsync(TreeId, 0, 4L, CancellationToken.None);
        }

        var fileSystem = new RecordingFileWalFileSystem();
        using (var sut = CreateProvider(fileSystem, compactionThreshold: 2.0))
        {
            var hold = fileSystem.ArmHold(IoTarget.CompactionTarget);
            var compaction = Task.Run(() => sut.ReconcileAsync(TreeId, 0, CancellationToken.None));
            try
            {
                await hold.Entered.WaitAsync(Patience);
                await sut.AppendBatchAsync(TreeId, 0, Entries(12, 2), CancellationToken.None).WaitAsync(Patience);
                await sut.AppendBatchAsync(TreeId, 0, Entries(10, 2), CancellationToken.None).WaitAsync(Patience);
                await sut.AppendBatchAsync(TreeId, 0, Entries(16, 2), CancellationToken.None).WaitAsync(Patience);
            }
            finally
            {
                hold.Release();
            }

            await compaction.WaitAsync(Patience);

            AssertEntries(await ReadEntriesAsync(sut), Range(5, 13));
            Assert.That(await sut.GetPhysicalByteSizeAsync(TreeId, 0, CancellationToken.None), Is.EqualTo(LogLength()));
        }

        using var reopened = CreateProvider(PhysicalFileWalFileSystem.Instance);
        AssertEntries(await ReadEntriesAsync(reopened), Range(5, 13));
    }

    [Test]
    public async Task Entries_trimmed_while_a_compaction_copies_stay_trimmed_after_a_reopen()
    {
        var fileSystem = new RecordingFileWalFileSystem();
        using (var sut = await ArrangeTrimDuringCompactionAsync(fileSystem))
        {
            Assert.That(await ReadOffsetsAsync(sut), Is.EqualTo(Range(10, 10)));
        }

        // The copied entries 5..9 are in the rewritten log, so only the trim
        // marker written with the swap keeps recovery from resurrecting them.
        using var reopened = CreateProvider(PhysicalFileWalFileSystem.Instance, compactionThreshold: 2.0);
        var offsets = await ReadOffsetsAsync(reopened);
        var lowest = await reopened.GetLowestOffsetAsync(TreeId, 0, CancellationToken.None);
        var watermark = await reopened.GetTrimWatermarkAsync(TreeId, 0, CancellationToken.None);
        Assert.Multiple(() =>
        {
            Assert.That(offsets, Is.EqualTo(Range(10, 10)));
            Assert.That(lowest, Is.EqualTo(10L));
            Assert.That(watermark, Is.EqualTo(9L));
        });
    }

    [Test]
    public async Task Entries_trimmed_while_a_compaction_copies_are_reclaimed_by_the_next_compaction()
    {
        var fileSystem = new RecordingFileWalFileSystem();
        using var sut = await ArrangeTrimDuringCompactionAsync(fileSystem);
        var afterFirst = await sut.GetPhysicalByteSizeAsync(TreeId, 0, CancellationToken.None);

        // Reconcile compacts only while dead bytes are held, so it reclaims the
        // copied entries only if the first compaction counted them as dead.
        await sut.ReconcileAsync(TreeId, 0, CancellationToken.None).WaitAsync(Patience);
        var afterSecond = await sut.GetPhysicalByteSizeAsync(TreeId, 0, CancellationToken.None);
        var offsets = await ReadOffsetsAsync(sut);

        Assert.Multiple(() =>
        {
            Assert.That(fileSystem.Events.Count(e => e.Kind == IoKind.Replace), Is.EqualTo(2));
            Assert.That(afterSecond, Is.LessThan(afterFirst),
                "The entries trimmed during the first compaction's copy must be dead in the log it wrote.");
            Assert.That(afterSecond, Is.EqualTo(LogLength()));
            Assert.That(offsets, Is.EqualTo(Range(10, 10)));
        });
    }

    [Test]
    public async Task A_second_trigger_waits_for_the_compaction_in_flight_instead_of_copying_alongside_it()
    {
        var fileSystem = new RecordingFileWalFileSystem();
        using var sut = await ArrangeCompactionAsync(Trigger.Reconcile, fileSystem);
        var start = fileSystem.Events.Count;

        var hold = fileSystem.ArmHold(IoTarget.CompactionTarget);
        var first = Task.Run(() => sut.ReconcileAsync(TreeId, 0, CancellationToken.None));
        Task second;
        try
        {
            await hold.Entered.WaitAsync(Patience);
            second = Task.Run(() => sut.ReconcileAsync(TreeId, 0, CancellationToken.None));

            // A second copy alongside the first would reopen the compaction
            // target the first still holds, and fault at once.
            Assert.That(
                await Task.WhenAny(second, Task.Delay(TimeSpan.FromMilliseconds(500))),
                Is.Not.SameAs(second),
                "A second compaction ran while the first was still copying.");
        }
        finally
        {
            hold.Release();
        }

        await first.WaitAsync(Patience);
        await second.WaitAsync(Patience);
        var offsets = await ReadOffsetsAsync(sut);

        Assert.Multiple(() =>
        {
            Assert.That(fileSystem.Events.Skip(start).Count(e => e.Kind == IoKind.Replace), Is.EqualTo(1),
                "The first compaction reclaimed every dead byte, so the second must decline.");
            Assert.That(offsets, Is.EqualTo(Range(15, 5)));
        });
    }

    [Test]
    public async Task A_compaction_whose_shard_fail_stops_while_it_copies_does_not_replace_the_log()
    {
        var fileSystem = new RecordingFileWalFileSystem();
        using var sut = await ArrangeCompactionAsync(Trigger.Reconcile, fileSystem);
        var start = fileSystem.Events.Count;

        var hold = fileSystem.ArmHold(IoTarget.CompactionTarget);
        var compaction = Task.Run(() => sut.ReconcileAsync(TreeId, 0, CancellationToken.None));
        try
        {
            await hold.Entered.WaitAsync(Patience);

            // The append's fsync fails and so does the rollback's, so the
            // shard fail-stops while the compaction is still copying.
            fileSystem.ArmFault(count: 2);
            Assert.That(
                async () => await sut.AppendBatchAsync(TreeId, 0, Entries(20, 1), CancellationToken.None).WaitAsync(Patience),
                Throws.InstanceOf<IOException>().And.Not.InstanceOf<TimeoutException>());
        }
        finally
        {
            hold.Release();
        }

        var failure = Assert.ThrowsAsync<IOException>(async () => await compaction.WaitAsync(Patience));
        Assert.Multiple(() =>
        {
            Assert.That(failure!.Message, Does.Contain("fail-stopped"));
            Assert.That(fileSystem.Events.Skip(start).Any(e => e.Kind == IoKind.Replace), Is.False,
                "A rewrite must not be swapped in over a log whose tail is of unknown fate.");
        });
    }

    [Test]
    public async Task Entries_appended_during_the_copy_are_caught_up_outside_the_gate_and_survive_the_swap_and_a_reopen()
    {
        var fileSystem = new RecordingFileWalFileSystem();
        using (var sut = await ArrangeCatchUpAsync(fileSystem))
        {
            AssertEntries(await ReadEntriesAsync(sut), CaughtUpSurvivors());
            Assert.That(await sut.GetPhysicalByteSizeAsync(TreeId, 0, CancellationToken.None), Is.EqualTo(LogLength()));
        }

        using var reopened = CreateProvider(PhysicalFileWalFileSystem.Instance, compactionThreshold: 2.0);
        AssertEntries(await ReadEntriesAsync(reopened), CaughtUpSurvivors());
    }

    [Test]
    public async Task Caught_up_entries_trimmed_before_the_swap_are_reclaimed_by_the_next_compaction()
    {
        var fileSystem = new RecordingFileWalFileSystem();
        using var sut = await ArrangeCatchUpAsync(fileSystem);
        var afterFirst = await sut.GetPhysicalByteSizeAsync(TreeId, 0, CancellationToken.None);

        // The caught-up entries 20..100 are the only dead bytes, so reconcile -
        // which compacts only while dead bytes are held - reclaims them only if
        // the swap counted them as dead.
        await sut.ReconcileAsync(TreeId, 0, CancellationToken.None).WaitAsync(Patience);
        var afterSecond = await sut.GetPhysicalByteSizeAsync(TreeId, 0, CancellationToken.None);
        var offsets = await ReadOffsetsAsync(sut);

        Assert.Multiple(() =>
        {
            Assert.That(fileSystem.Events.Count(e => e.Kind == IoKind.Replace), Is.EqualTo(2));
            Assert.That(afterFirst - afterSecond, Is.GreaterThan(81L * PayloadBytes),
                "The 81 caught-up entries trimmed before the swap must be dead in the log it wrote.");
            Assert.That(afterSecond, Is.EqualTo(LogLength()));
            Assert.That(offsets, Is.EqualTo(CaughtUpSurvivors()));
        });
    }

    [Test]
    public async Task A_compaction_leaves_no_retained_log_and_removes_one_a_crash_left_behind()
    {
        // A crash between retaining the replaced log and deleting it leaves the
        // old log under a second name. Recovery must not read it, and the next
        // compaction must delete it.
        var fileSystem = new RecordingFileWalFileSystem();
        using var sut = await ArrangeCompactionAsync(Trigger.Reconcile, fileSystem);
        var retained = LogPath() + ".retired";
        System.IO.File.Copy(LogPath(), retained);

        Assert.That(await ReadOffsetsAsync(sut), Is.EqualTo(Range(15, 5)), "Recovery must read wal.log alone.");
        await sut.ReconcileAsync(TreeId, 0, CancellationToken.None).WaitAsync(Patience);

        Assert.Multiple(() =>
        {
            Assert.That(System.IO.File.Exists(retained), Is.False,
                "The compaction must delete a stale retained log and the one it retained itself.");
            Assert.That(fileSystem.Events.Count(e => e.Kind == IoKind.Replace), Is.EqualTo(1));
        });
        Assert.That(await ReadOffsetsAsync(sut), Is.EqualTo(Range(15, 5)));
    }

    /// <summary>
    /// Leaves a shard holding 0..19 with 0..14 trimmed but not compacted, behind
    /// a provider on <paramref name="fileSystem"/> whose <paramref name="trigger"/>
    /// call will compact it.
    /// </summary>
    private async Task<FileWalStorageProvider> ArrangeCompactionAsync(Trigger trigger, RecordingFileWalFileSystem fileSystem)
    {
        if (trigger == Trigger.Trim)
        {
            var provider = CreateProvider(fileSystem);
            await provider.AppendBatchAsync(TreeId, 0, Entries(0, 20), CancellationToken.None);
            return provider;
        }

        using (var writer = CreateProvider(PhysicalFileWalFileSystem.Instance, compactionThreshold: 2.0))
        {
            await writer.AppendBatchAsync(TreeId, 0, Entries(0, 20), CancellationToken.None);
            await writer.TrimAsync(TreeId, 0, 14L, CancellationToken.None);
        }

        return CreateProvider(fileSystem);
    }

    /// <summary>
    /// Runs a reconcile compaction of 5..19 and, while it copies, trims through
    /// 9. The ratio trigger is disabled, so that trim compacts nothing itself.
    /// </summary>
    private async Task<FileWalStorageProvider> ArrangeTrimDuringCompactionAsync(RecordingFileWalFileSystem fileSystem)
    {
        var sut = CreateProvider(fileSystem, compactionThreshold: 2.0);
        await sut.AppendBatchAsync(TreeId, 0, Entries(0, 20), CancellationToken.None);
        await sut.TrimAsync(TreeId, 0, 4L, CancellationToken.None);

        var hold = fileSystem.ArmHold(IoTarget.CompactionTarget);
        var compaction = Task.Run(() => sut.ReconcileAsync(TreeId, 0, CancellationToken.None));
        try
        {
            await hold.Entered.WaitAsync(Patience);
            var trim = sut.TrimAsync(TreeId, 0, 9L, CancellationToken.None);
            Assert.That(
                await Task.WhenAny(trim, Task.Delay(Patience)),
                Is.SameAs(trim),
                "A trim waited for the compaction's copy: the rewrite holds the shard gate.");
            await trim;
            Assert.That(await sut.GetLowestOffsetAsync(TreeId, 0, CancellationToken.None), Is.EqualTo(10L));
        }
        finally
        {
            hold.Release();
        }

        await compaction.WaitAsync(Patience);
        return sut;
    }

    /// <summary>
    /// Leaves a shard holding 1000..1004, with 0..9 trimmed but not compacted,
    /// and runs a reconcile compaction of it. While that copies, appends
    /// 20..319 - more than <see cref="FileWalShard.CatchUpThresholdBytes"/>, at
    /// offsets below the snapshot's - so a catch-up round copies them before
    /// the swap. While that round flushes, appends 320 and trims through 100,
    /// both of which must be served. The trim removes caught-up entries only,
    /// so after the swap they are the only dead bytes the shard holds.
    /// </summary>
    private async Task<FileWalStorageProvider> ArrangeCatchUpAsync(RecordingFileWalFileSystem fileSystem)
    {
        using (var writer = CreateProvider(PhysicalFileWalFileSystem.Instance, compactionThreshold: 2.0))
        {
            await writer.AppendBatchAsync(TreeId, 0, Entries(0, 10), CancellationToken.None);
            await writer.AppendBatchAsync(TreeId, 0, Entries(1000, 5), CancellationToken.None);
            await writer.TrimAsync(TreeId, 0, 9L, CancellationToken.None);
        }

        var sut = CreateProvider(fileSystem);
        Assert.That(300L * PayloadBytes, Is.GreaterThan(FileWalShard.CatchUpThresholdBytes));

        var copyHold = fileSystem.ArmHold(IoTarget.CompactionTarget);
        var compaction = Task.Run(() => sut.ReconcileAsync(TreeId, 0, CancellationToken.None));
        RecordingFileWalFileSystem.Hold? catchUpHold = null;
        try
        {
            await copyHold.Entered.WaitAsync(Patience);
            await sut.AppendBatchAsync(TreeId, 0, Entries(20, 300), CancellationToken.None).WaitAsync(Patience);

            // The next flush of the target after the snapshot's is the catch-up
            // round's. Without a catch-up it would be the swap's, under the gate.
            catchUpHold = fileSystem.ArmHold(IoTarget.CompactionTarget);
            copyHold.Release();
            await catchUpHold.Entered.WaitAsync(Patience);

            var append = sut.AppendBatchAsync(TreeId, 0, Entries(320, 1), CancellationToken.None);
            Assert.That(
                await Task.WhenAny(append, Task.Delay(Patience)),
                Is.SameAs(append),
                "An append waited while the entries appended during the copy were flushed: they were copied under the gate.");
            await append;

            // Below the ratio, so this trim compacts nothing itself.
            await sut.TrimAsync(TreeId, 0, 100L, CancellationToken.None).WaitAsync(Patience);
            Assert.That(compaction.IsCompleted, Is.False);
        }
        finally
        {
            copyHold.Release();
            catchUpHold?.Release();
        }

        await compaction.WaitAsync(Patience);
        Assert.That(fileSystem.Events.Count(e => e.Kind == IoKind.Replace), Is.EqualTo(1));
        return sut;
    }

    private static Task Invoke(Trigger trigger, FileWalStorageProvider sut) => trigger switch
    {
        Trigger.Trim => sut.TrimAsync(TreeId, 0, 14L, CancellationToken.None),
        Trigger.Evaluate => sut.EvaluateCompactionAsync(TreeId, 0, CancellationToken.None),
        _ => sut.ReconcileAsync(TreeId, 0, CancellationToken.None),
    };

    private FileWalStorageProvider CreateProvider(IFileWalFileSystem fileSystem, double compactionThreshold = 0.5)
    {
        var options = Options.Create(new FileWalStorageOptions
        {
            RootDirectory = _root,
            FlushToDisk = true,
            CompactionThreshold = compactionThreshold,
            CompactionMinimumDeadBytes = PayloadBytes,
        });
        return new FileWalStorageProvider(options, _serializer, GcWalReadPressureGovernor.Instance, fileSystem);
    }

    private string LogPath() =>
        Path.Combine(_root, FileWalStorageProvider.EncodePathSegment(TreeId), "shard-0", "wal.log");

    private long LogLength() => new FileInfo(LogPath()).Length;

    private static long[] CaughtUpSurvivors() => Range(101, 220).Concat(Range(1000, 5)).ToArray();

    private static long[] Range(long first, int count) =>
        Enumerable.Range(0, count).Select(i => first + i).ToArray();

    private static byte[] Payload(long offset)
    {
        var value = new byte[PayloadBytes];
        for (var i = 0; i < value.Length; i++)
        {
            value[i] = (byte)((offset * 31) + i);
        }

        return value;
    }

    private static WalEntry[] Entries(long first, int count) =>
        Range(first, count).Select(offset => new WalEntry
        {
            Offset = offset,
            Mutation = new LatticeMutation
            {
                TreeId = TreeId,
                Kind = MutationKind.Set,
                Key = "k" + offset.ToString(System.Globalization.CultureInfo.InvariantCulture),
                Value = Payload(offset),
                Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
                OriginClusterId = "site-a",
            },
        }).ToArray();

    private static async Task<List<WalEntry>> ReadEntriesAsync(FileWalStorageProvider provider)
    {
        var entries = new List<WalEntry>();
        await foreach (var entry in provider.ReadAsync(TreeId, 0, -1L, 1024, CancellationToken.None))
        {
            entries.Add(entry);
        }

        return entries;
    }

    private static async Task<long[]> ReadOffsetsAsync(FileWalStorageProvider provider) =>
        (await ReadEntriesAsync(provider)).Select(e => e.Offset).ToArray();

    private static void AssertEntries(IReadOnlyList<WalEntry> entries, long[] expectedOffsets)
    {
        Assert.That(entries.Select(e => e.Offset), Is.EqualTo(expectedOffsets));
        Assert.Multiple(() =>
        {
            foreach (var entry in entries)
            {
                Assert.That(entry.Mutation.Value, Is.EqualTo(Payload(entry.Offset)), $"Payload of offset {entry.Offset}.");
            }
        });
    }
}
