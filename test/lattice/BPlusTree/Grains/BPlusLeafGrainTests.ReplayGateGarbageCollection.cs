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
    public void A_pressured_reading_requests_one_collection_per_runtime_collection_while_the_answer_shows_live_heap()
    {
        // #6166, 10M: at read start the last full collection the runtime ran was the seed's,
        // whose live set the seed then released. A live verdict is taken only from the
        // collection that answered a request; a heap that is live after it induces nothing
        // more until the runtime collects on its own, so at most one induced per runtime one.
        var collections = 0;
        long index = 7;
        var pressured = new ReplayHeapReading(RunTenHeapCeilingBytes / 10 * 9, RunTenHeapCeilingBytes);
        using (SimulatedCollections(() => (index, MidHysteresisBandBytes(RunTenHeapCeilingBytes)), () => collections++))
        {
            Assert.That(ReplayHeapPressure.TryRequestCollectionOfGarbage(pressured), Is.EqualTo(1),
                "a runtime collection's live reading may predate a release: collect once to find out");

            index++;
            Assert.Multiple(() =>
            {
                Assert.That(ReplayHeapPressure.TryRequestCollectionOfGarbage(pressured), Is.EqualTo(-1),
                    "the collection that answered the request found the heap live");
                Assert.That(ReplayHeapPressure.TryRequestCollectionOfGarbage(pressured), Is.EqualTo(-1),
                    "and nothing more is requested on that answer");
            });

            index++;
            Assert.Multiple(() =>
            {
                Assert.That(ReplayHeapPressure.TryRequestCollectionOfGarbage(pressured), Is.EqualTo(1),
                    "a collection the runtime ran on its own re-arms one request");
                Assert.That(collections, Is.EqualTo(2));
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
