using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7000. A snapshot saved in segments takes several calls, and the store counts them in memory
/// only. Another activation can take over between two of them, as when a silo is stopped, and knows
/// nothing of the segments before.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task Capture_whose_store_is_replaced_part_way_keeps_the_previous_snapshot([Values(1, 2)] int segmentsBefore)
    {
        const int rowCount = 256;
        var (first, segments, manifest) = CreateSegmentingStore();
        var store = new ReplacedSnapshotStore(first);
        var (leaf, leafState) = CreateResidualLeafWithSnapshotStore(1, store, leafSnapshotSegmentBytes: SegmentTestWindowBytes);
        await FillAndCaptureAsync(leaf, leafState, rowCount, valueBytes: 2048);
        var previous = manifest.State;
        Assert.That(previous.SegmentCount, Is.GreaterThan(segmentsBefore + 1), "precondition: a capture takes several calls");
        Assert.That(await RowsAfterReopeningAsync(), Is.EqualTo(rowCount), "precondition");

        store.ReplaceAfter(segmentsBefore, CreateSegmentingStore(segments: segments, state: manifest, context: ((IGrainBase)first).GrainContext).Store);
        Assert.That(async () => await leaf.CaptureSnapshotAsync(), Throws.InvalidOperationException);

        Assert.That(manifest.State, Is.SameAs(previous), "nothing was published");
        Assert.That(await RowsAfterReopeningAsync(), Is.EqualTo(rowCount));

        await leaf.CaptureSnapshotAsync();

        Assert.That(manifest.State.SegmentGeneration, Is.GreaterThan(previous.SegmentGeneration), "the next capture is kept");
        Assert.That(await RowsAfterReopeningAsync(), Is.EqualTo(rowCount));

        async Task<int> RowsAfterReopeningAsync()
        {
            var (reopened, state) = CreateResidualLeafWithSnapshotStore(1, store);
            state.State.TreeId = SegmentedTreeId;
            state.State.ProjectionCheckpointOffset = -1L;
            return await reopened.TryRehydrateFromSnapshotAsync(default) ? reopened.EntriesForTest.Count : 0;
        }
    }

    /// <summary>A store whose activation is replaced once it has taken a number of segments.</summary>
    private sealed class ReplacedSnapshotStore(ILeafSnapshotStorageGrain current) : ILeafSnapshotStorageGrain
    {
        private ILeafSnapshotStorageGrain _current = current;
        private ILeafSnapshotStorageGrain? _successor;
        private int _segmentsLeft;

        public void ReplaceAfter(int segments, ILeafSnapshotStorageGrain successor) => (_segmentsLeft, _successor) = (segments, successor);

        public async Task<int> StageSnapshotSegmentAsync(byte[] frame, int rowCount, CancellationToken cancellationToken)
        {
            var index = await _current.StageSnapshotSegmentAsync(frame, rowCount, cancellationToken);
            if (_successor is { } successor && --_segmentsLeft == 0)
                (_current, _successor) = (successor, null);
            return index;
        }

        public Task BeginStagedSnapshotAsync(CancellationToken cancellationToken) => _current.BeginStagedSnapshotAsync(cancellationToken);

        public Task<bool> CommitStagedSnapshotAsync(LeafSnapshotBlob manifest, CancellationToken cancellationToken) =>
            _current.CommitStagedSnapshotAsync(manifest, cancellationToken);

        public Task<LeafSnapshotSaveOutcome> SaveAsync(LeafSnapshotBlob blob, CancellationToken cancellationToken) => _current.SaveAsync(blob, cancellationToken);

        public Task LowerClaimsAsync(long[] ceilings, CancellationToken cancellationToken) => _current.LowerClaimsAsync(ceilings, cancellationToken);

        public Task<LeafSnapshotBlob?> LoadAsync(CancellationToken cancellationToken) => _current.LoadAsync(cancellationToken);

        public Task<byte[]?> LoadSegmentFrameAsync(int index, CancellationToken cancellationToken) => _current.LoadSegmentFrameAsync(index, cancellationToken);

        public Task<long> GetSnapshotByteSizeAsync(CancellationToken cancellationToken) => _current.GetSnapshotByteSizeAsync(cancellationToken);

        public Task ClearAsync(CancellationToken cancellationToken) => _current.ClearAsync(cancellationToken);
    }
}
