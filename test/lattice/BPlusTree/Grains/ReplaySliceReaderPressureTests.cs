using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Epic #6907, item #6909: <see cref="ReplaySliceReader"/> records each slice
/// read against the storage target of the partition it reads, beside the
/// process-wide aggregate the replay governor reads.
/// </summary>
[TestFixture]
public sealed class ReplaySliceReaderPressureTests
{
    private static StoragePressureTally UniqueTally() =>
        StoragePressureRecorder.For(StorageTargetKey.ForWalProvider("s1-slice-" + Guid.NewGuid().ToString("N")))!;

    private static ReplaySliceReader Create(
        Func<CancellationToken, Task<IReadOnlyList<CommitLogSliceEntry>>> read,
        StoragePressureTally? pressure,
        TimeSpan deadline = default,
        bool background = false)
    {
        var coordinator = Substitute.For<ILeafReplayCoordinatorGrain>();
        coordinator.ReadSliceAsync(Arg.Any<long>(), Arg.Any<long>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(call => read(call.ArgAt<CancellationToken>(3)));
        return new ReplaySliceReader(coordinator, "pressure-tree", 2, readDeadline: deadline, pressure: pressure, background: background);
    }

    [Test]
    [NonParallelizable]
    public async Task A_successful_read_is_a_foreground_call_on_the_partitions_target_and_still_feeds_the_aggregate()
    {
        var tally = UniqueTally();
        var reader = Create(_ => Task.FromResult<IReadOnlyList<CommitLogSliceEntry>>([]), tally);
        ReplayStoragePressure.ResetForTest();
        try
        {
            await reader.ReadSliceAsync(-1, 9, onNarrowed: null, CancellationToken.None);
            await Create(_ => Task.FromResult<IReadOnlyList<CommitLogSliceEntry>>([]), pressure: null)
                .ReadSliceAsync(-1, 9, onNarrowed: null, CancellationToken.None);

            var sample = tally.Read();
            Assert.Multiple(() =>
            {
                Assert.That(sample.Calls(StorageCallKind.Foreground), Is.EqualTo(1));
                Assert.That(sample.ForegroundLatencySamples, Is.EqualTo(1));
                Assert.That(sample.Failures(StorageCallKind.Foreground), Is.Zero);
                Assert.That(ReplayStoragePressure.Read().SliceReads, Is.EqualTo(2),
                    "the governor's aggregate counts every read, named target or not");
            });
        }
        finally
        {
            ReplayStoragePressure.ResetForTest();
        }
    }

    [Test]
    public void A_read_given_up_at_its_deadline_is_a_failed_foreground_call()
    {
        var tally = UniqueTally();
        var reader = Create(
            async token =>
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
                return [];
            },
            tally,
            TimeSpan.FromMilliseconds(100));

        Assert.ThrowsAsync<ReplaySliceReadDeadlineExceededException>(
            async () => await reader.ReadSliceAsync(-1, 9, onNarrowed: null, CancellationToken.None));

        var sample = tally.Read();
        Assert.Multiple(() =>
        {
            Assert.That(sample.Calls(StorageCallKind.Foreground), Is.EqualTo(1));
            Assert.That(sample.Failures(StorageCallKind.Foreground), Is.EqualTo(1));
            Assert.That(sample.ForegroundLatencySamples, Is.Zero, "a failed read is not a latency sample");
        });
    }

    [Test]
    public void A_drives_read_given_up_at_its_deadline_is_a_failed_background_call()
    {
        var tally = UniqueTally();
        var reader = Create(
            async token =>
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
                return [];
            },
            tally,
            TimeSpan.FromMilliseconds(100),
            background: true);

        Assert.ThrowsAsync<ReplaySliceReadDeadlineExceededException>(
            async () => await reader.ReadSliceAsync(-1, 9, onNarrowed: null, CancellationToken.None));

        var sample = tally.Read();
        Assert.Multiple(() =>
        {
            Assert.That(sample.Failures(StorageCallKind.Background), Is.EqualTo(1),
                "estate load shedding reads a drive's deadline as a background stall outcome (#6911)");
            Assert.That(sample.Calls(StorageCallKind.Foreground), Is.Zero);
            Assert.That(sample.Failures(StorageCallKind.Foreground), Is.Zero);
        });
    }
}
