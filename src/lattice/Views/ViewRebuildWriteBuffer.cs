using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Views;

/// <summary>
/// Buffers the point view writes a rebuild re-projects (an in-place rebuild or
/// a shadow build) so they reach the view tree in batches instead of one call
/// per write.
/// <para>
/// Upserts and deletes are plain per-key overwrites, so a window of them
/// collapses to the last write per view key in emission order - the same row
/// state the serial apply left behind - and the collapsed survivors carry
/// distinct keys, so <see cref="ViewSurvivorApplier"/> can land them in any
/// order (non-expiring upserts as one <see cref="ILattice.SetManyAsync"/>).
/// Any other write kind (a range delete) is order-sensitive against the
/// buffered writes, so the buffer is flushed first and the write is applied on
/// its own, exactly as before.
/// </para>
/// <para>
/// <b>Adaptive batch size.</b> Under view-write saturation a full window can
/// take longer than the grain response timeout, and a rebuild that let that
/// one <see cref="TimeoutException"/> escape failed the whole shadow build or
/// reconcile with no progress (#6733). A batch that times out is instead split
/// in half and each half re-applied, and the flush threshold halves with it,
/// recovering by doubling after each successful flush. Re-applying is safe
/// because every buffered write is a plain overwrite carrying the same value
/// the timed-out call carried. Only <see cref="MaxConsecutiveTimeouts"/>
/// consecutive timeouts are absorbed, and a single write that times out is
/// surfaced, so a genuinely stuck view tree still fails the rebuild.
/// </para>
/// </summary>
internal sealed class ViewRebuildWriteBuffer(ILattice viewTree, int capacity = ViewRebuildWriteBuffer.DefaultCapacity)
{
    /// <summary>The number of distinct view keys buffered before a flush.</summary>
    public const int DefaultCapacity = 256;

    /// <summary>The number of back-to-back timed-out applies a flush absorbs by splitting before it surfaces the timeout.</summary>
    public const int MaxConsecutiveTimeouts = 4;

    private readonly List<ViewWrite> _writes = new(capacity);
    private readonly Dictionary<string, int> _slots = new(capacity, StringComparer.Ordinal);
    private readonly int _capacity = capacity;
    private int _effectiveCapacity = capacity;
    private int _consecutiveTimeouts;

    /// <summary>The number of distinct view writes awaiting a flush.</summary>
    public int Count => _writes.Count;

    /// <summary>The current flush threshold: the configured capacity, lowered after a timed-out apply.</summary>
    public int EffectiveCapacity => _effectiveCapacity;

    /// <summary>
    /// Adds <paramref name="write"/>, flushing when the buffer reaches capacity
    /// or when the write cannot be reordered against the buffered writes.
    /// </summary>
    public async Task AddAsync(ViewWrite write, CancellationToken cancellationToken)
    {
        if (write.Kind is not (ViewWriteKind.Upsert or ViewWriteKind.Delete))
        {
            await FlushAsync(cancellationToken);
            await ViewSurvivorApplier.ApplyOneAsync(viewTree, write, cancellationToken);
            return;
        }

        if (_slots.TryGetValue(write.Key, out var slot))
        {
            _writes[slot] = write;
            return;
        }

        _slots.Add(write.Key, _writes.Count);
        _writes.Add(write);
        if (_writes.Count >= _effectiveCapacity)
        {
            await FlushAsync(cancellationToken);
        }
    }

    /// <summary>Applies every buffered write and empties the buffer.</summary>
    public async Task FlushAsync(CancellationToken cancellationToken)
    {
        if (_writes.Count == 0)
        {
            return;
        }

        await ApplySplittingOnTimeoutAsync(_writes, cancellationToken);
        _writes.Clear();
        _slots.Clear();
        if (_effectiveCapacity < _capacity)
        {
            _effectiveCapacity = (int)Math.Min(_capacity, (long)_effectiveCapacity * 2);
        }
    }

    private async Task ApplySplittingOnTimeoutAsync(IReadOnlyList<ViewWrite> writes, CancellationToken cancellationToken)
    {
        try
        {
            await ViewSurvivorApplier.ApplyAsync(viewTree, writes, cancellationToken);
        }
        catch (Exception ex) when (writes.Count > 1 && IsWriteTimeout(ex, cancellationToken))
        {
            if (++_consecutiveTimeouts > MaxConsecutiveTimeouts)
            {
                throw;
            }

            _effectiveCapacity = Math.Max(1, Math.Min(_effectiveCapacity, writes.Count) / 2);

            // Allocates only on the timeout path; the steady state applies the buffer itself.
            var half = writes.Count / 2;
            var all = writes as List<ViewWrite> ?? [.. writes];
            await ApplySplittingOnTimeoutAsync(all.GetRange(0, half), cancellationToken);
            await ApplySplittingOnTimeoutAsync(all.GetRange(half, all.Count - half), cancellationToken);
            return;
        }

        _consecutiveTimeouts = 0;
    }

    private static bool IsWriteTimeout(Exception ex, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return false;
        }

        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current is TimeoutException)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Best-effort flush used when the rebuild is already failing: lands the
    /// writes the serial form would have applied before the fault, and never
    /// masks the original fault with a flush failure.
    /// </summary>
    /// <returns><see langword="true"/> when every buffered write was applied.</returns>
    public async Task<bool> TryFlushAsync(CancellationToken cancellationToken)
    {
        try
        {
            await FlushAsync(cancellationToken);
            return true;
        }
        catch (Exception)
        {
            return false;
        }
    }
}
