using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The shard root's side of the range-delete window (#6941): refining the window's token by
/// the tree's range-delete fence row before the marker is projected onto a leaf, and taking
/// over the window's closes when it ends.
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>The fence-row read in flight, or <see langword="null"/>.</summary>
    private Task<TreeRangeDeleteFenceState?>? _fenceRowRead;

    /// <summary>The fence-row read that starts when the one in flight ends, or <see langword="null"/>.</summary>
    private Task<TreeRangeDeleteFenceState?>? _fenceRowNextRead;

    /// <inheritdoc />
    public Task CloseRangeDeleteWindowAsync(string token, List<HandOffClose> closes, long[] compactedHeads)
    {
        ArgumentException.ThrowIfNullOrEmpty(token);
        ArgumentNullException.ThrowIfNull(closes);
        ArgumentNullException.ThrowIfNull(compactedHeads);
        return UpdateHandOffMarkerAsync(marker => HandOffMarkerCore.CloseWindow(marker, token, closes, compactedHeads));
    }

    /// <summary>
    /// <paramref name="marker"/> with an open window token replaced by the open deletes and the
    /// closes the fence's row holds for it, or <paramref name="marker"/> itself when it holds
    /// none or the row does not name it: the token then stands, and holds every leaf.
    /// </summary>
    /// <remarks>
    /// The row is read after the marker, so after the leaf asked: read first, a delete that
    /// opened in between would be missed. A window that ends in between has left the row, so the
    /// token read open stands; one that ended before the marker was read left its closes there.
    /// </remarks>
    private async Task<ShardHandOffState> RefineByRangeDeleteWindowAsync(ShardHandOffState marker)
    {
        if (!HandOffMarkerCore.HoldsWholeRangeDeleteToken(marker))
        {
            return marker;
        }

        return await ReadRangeDeleteFenceAsync() is { Window: { } window }
            ? HandOffMarkerCore.RefineByWindow(marker, TreeRangeDeleteFenceGrain.MarkerToken(window.IntentId), window)
            : marker;
    }

    /// <summary>
    /// Reads the tree's range-delete fence row fresh from storage, shared by the leaves asking
    /// at once: a request joins only a read that has not started, so the row it is answered from
    /// is never older than the request. <see langword="null"/> when the row is absent or cannot
    /// be read.
    /// </summary>
    private Task<TreeRangeDeleteFenceState?> ReadRangeDeleteFenceAsync()
    {
        if (_fenceRowNextRead is { } queued)
        {
            return queued;
        }

        return _fenceRowRead is { } running
            ? _fenceRowNextRead = ReadRangeDeleteFenceAfterAsync(running)
            : StartRangeDeleteFenceRead();
    }

    private async Task<TreeRangeDeleteFenceState?> ReadRangeDeleteFenceAfterAsync(Task<TreeRangeDeleteFenceState?> running)
    {
        await running;

        // This read starts now, so a later request must wait for another.
        _fenceRowNextRead = null;
        return await StartRangeDeleteFenceRead();
    }

    private Task<TreeRangeDeleteFenceState?> StartRangeDeleteFenceRead()
    {
        var read = ReadRangeDeleteFenceCoreAsync();
        _fenceRowRead = read.IsCompleted ? null : read;
        return read;
    }

    /// <summary>Never throws: a row that cannot be read refines nothing.</summary>
    private async Task<TreeRangeDeleteFenceState?> ReadRangeDeleteFenceCoreAsync()
    {
        try
        {
            var fence = grainFactory.GetGrain<ITreeRangeDeleteFenceGrain>(TreeId).GetGrainId();
            var row = new GrainState<TreeRangeDeleteFenceState>(new TreeRangeDeleteFenceState());
            await HandOffStorage().ReadStateAsync(TreeRangeDeleteFenceGrain.StateName, fence, row);
            return row.RecordExists ? row.State : null;
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "Shard root {TreeId}/{ShardIndex}: could not read the range-delete fence's row; its window token holds every leaf (#6941).",
                TreeId,
                ShardIndex);
            return null;
        }
        finally
        {
            _fenceRowRead = null;
        }
    }
}
