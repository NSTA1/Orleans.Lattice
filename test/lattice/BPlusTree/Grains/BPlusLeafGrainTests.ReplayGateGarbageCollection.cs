using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6166: the replay gate's memory arm withholds on an occupancy reading that counts
/// garbage, and only a full collection sheds that garbage. On the 10M rig every deep
/// read-phase stall was a withhold episode that lasted until the runtime's own full
/// collection landed, with live heap well below the band throughout. A pressured release
/// therefore requests one collection when the last full collection proved one would
/// relieve the gate.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static IDisposable SimulatedCollections(Func<(long Index, long OccupancyBytes)> lastFull, Action collector)
    {
        ReplayHeapPressure.ResetCollectionRequestForTest();
        ReplayHeapPressure.FullCollectionReaderForTest = lastFull;
        ReplayHeapPressure.CollectorForTest = collector;
        return new SimulatedCollectionsScope();
    }

    private sealed class SimulatedCollectionsScope : IDisposable
    {
        public void Dispose()
        {
            ReplayHeapPressure.FullCollectionReaderForTest = null;
            ReplayHeapPressure.CollectorForTest = null;
            ReplayHeapPressure.ResetCollectionRequestForTest();
        }
    }

    private static long BelowRestoreBandBytes(long ceilingBytes) =>
        ceilingBytes / 100 * (ReplayHeapPressure.RestoreOccupancyPercent / 2);

    [Test]
    [NonParallelizable]
    public void A_pressured_reading_requests_one_collection_per_completed_full_collection_while_the_last_left_garbage()
    {
        var collections = 0;
        long index = 5;
        var pressured = new ReplayHeapReading(RunTenHeapCeilingBytes / 10 * 9, RunTenHeapCeilingBytes);
        using (SimulatedCollections(() => (index, BelowRestoreBandBytes(RunTenHeapCeilingBytes)), () => collections++))
        {
            Assert.Multiple(() =>
            {
                Assert.That(
                    ReplayHeapPressure.TryRequestCollectionOfGarbage(
                        new ReplayHeapReading(MidHysteresisBandBytes(RunTenHeapCeilingBytes), RunTenHeapCeilingBytes)),
                    Is.EqualTo(0), "an unpressured reading never collects");
                Assert.That(ReplayHeapPressure.TryRequestCollectionOfGarbage(pressured), Is.EqualTo(1),
                    "pressure the last full collection did not see is garbage: collect it");
                Assert.That(ReplayHeapPressure.TryRequestCollectionOfGarbage(pressured), Is.EqualTo(0),
                    "one request at a time: the next waits for a later full collection to complete");
            });

            index++;
            Assert.Multiple(() =>
            {
                Assert.That(ReplayHeapPressure.TryRequestCollectionOfGarbage(pressured), Is.EqualTo(1),
                    "once a full collection completed, garbage that climbed back may be collected again");
                Assert.That(collections, Is.EqualTo(2));
            });
        }
    }

    [Test]
    [NonParallelizable]
    public void A_pressured_reading_requests_no_collection_when_the_last_full_collection_left_live_heap_in_the_band()
    {
        // A heap full of live data is the run-10 shape: a collection would not relieve the
        // gate, so inducing one only burns CPU, and inducing one per completed collection
        // would collect back to back.
        var collections = 0;
        var pressured = new ReplayHeapReading(RunTenHeapCeilingBytes / 10 * 9, RunTenHeapCeilingBytes);
        using (SimulatedCollections(() => (7, MidHysteresisBandBytes(RunTenHeapCeilingBytes)), () => collections++))
        {
            Assert.Multiple(() =>
            {
                Assert.That(ReplayHeapPressure.TryRequestCollectionOfGarbage(pressured), Is.EqualTo(-1));
                Assert.That(collections, Is.Zero);
            });
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_pressured_activation_release_requests_a_collection_of_garbage_and_still_withholds()
    {
        var gate = await QuiescentReplayGateAsync();
        var collections = 0;

        try
        {
            using (SimulatedHeap(RunTenHeapCeilingBytes / 10 * 9, RunTenHeapCeilingBytes))
            using (SimulatedCollections(() => (3, BelowRestoreBandBytes(RunTenHeapCeilingBytes)), () => collections++))
            {
                await ActivateWithCleanReplayAsync();
            }

            Assert.Multiple(() =>
            {
                Assert.That(collections, Is.EqualTo(1),
                    "the release that withholds on garbage must ask for the collection that sheds it; "
                    + "otherwise the gate stays depressed until the runtime's own full collection lands");
                Assert.That(BPlusLeafGrain.WithheldReplayPermitsForTest, Is.EqualTo(1),
                    "withholding is unchanged: the collection is requested alongside it, not instead of it");
            });
        }
        finally
        {
            DrainWithheldReplayPermits(gate);
        }
    }
}
