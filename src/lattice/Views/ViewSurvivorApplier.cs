using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Views;

/// <summary>
/// Applies a coalesced batch of point view writes (the drain fold's survivors)
/// to a view tree. Every survivor carries a distinct view key and the batch
/// holds no range write, so no two writes can touch the same view row and the
/// order in which they land does not matter.
/// <para>
/// Upserts that do not expire are sent as one
/// <see cref="ILattice.SetManyAsync"/> call: the view tree's own grain buckets
/// them by shard, so the batch costs one call into the view tree instead of one
/// per row. Writes that the batch API cannot express - expiring upserts (there
/// is no per-entry TTL on <c>SetManyAsync</c>) and deletes - keep their per-key
/// calls, issued in bounded waves alongside the batch. Each row still receives
/// exactly the plain overwrite it did before, which is the apply the
/// materialised-view TLA+ modules model.
/// </para>
/// </summary>
internal static class ViewSurvivorApplier
{
    /// <summary>
    /// Applies <paramref name="survivors"/> to <paramref name="viewTree"/> and
    /// returns how many writes were applied.
    /// </summary>
    public static async Task<int> ApplyAsync(ILattice viewTree, IReadOnlyList<ViewWrite> survivors, CancellationToken cancellationToken)
    {
        List<KeyValuePair<string, byte[]>>? batched = null;
        List<ViewWrite>? single = null;
        for (var i = 0; i < survivors.Count; i++)
        {
            var write = survivors[i];
            if (write.Kind == ViewWriteKind.Upsert && write.ExpiresAtTicks <= 0)
            {
                (batched ??= new List<KeyValuePair<string, byte[]>>(survivors.Count))
                    .Add(new KeyValuePair<string, byte[]>(write.Key, write.Value!));
            }
            else
            {
                (single ??= []).Add(write);
            }
        }

        // A lone non-expiring upsert gains nothing from the batch envelope.
        if (batched is { Count: 1 })
        {
            (single ??= []).Add(ViewWrite.Upsert(batched[0].Key, batched[0].Value, default));
            batched = null;
        }

        var batch = batched is null
            ? Task.CompletedTask
            : viewTree.SetManyAsync(batched, cancellationToken);
        var rest = single is null
            ? Task.CompletedTask
            : BoundedFanOut.ForEachAsync(
                single,
                BoundedFanOut.DefaultWidth,
                write => ApplyOneAsync(viewTree, write, cancellationToken));
        await Task.WhenAll(batch, rest);

        return survivors.Count;
    }

    /// <summary>
    /// Applies one view write as a plain overwrite: an upsert (with its
    /// remaining TTL, or a delete when it has already expired), a delete, or a
    /// key-preserving range delete.
    /// </summary>
    public static async Task ApplyOneAsync(ILattice viewTree, ViewWrite write, CancellationToken cancellationToken)
    {
        switch (write.Kind)
        {
            case ViewWriteKind.Upsert:
                if (write.ExpiresAtTicks > 0)
                {
                    var remaining = write.ExpiresAtTicks - DateTime.UtcNow.Ticks;
                    if (remaining <= 0)
                    {
                        // Already expired by the time it would be applied: removing
                        // the key is the correct convergent outcome.
                        await viewTree.DeleteAsync(write.Key, cancellationToken);
                        return;
                    }

                    await viewTree.SetAsync(write.Key, write.Value!, TimeSpan.FromTicks(remaining), cancellationToken);
                    return;
                }

                await viewTree.SetAsync(write.Key, write.Value!, cancellationToken);
                return;

            case ViewWriteKind.Delete:
                await viewTree.DeleteAsync(write.Key, cancellationToken);
                return;

            case ViewWriteKind.RangeDelete:
                // Key-preserving range retraction: the view key equals the source
                // key, so removing the view's slice of [Key, EndKey) is exact.
                await viewTree.DeleteRangeAsync(write.Key, write.EndKey!, cancellationToken);
                return;

            default:
                // ViewWriteKind.CrdtDelta is reserved for a later phase, and
                // ViewWriteKind.RangeReconcile is resolved to a rebuild before
                // apply; neither is ever applied here.
                return;
        }
    }
}
