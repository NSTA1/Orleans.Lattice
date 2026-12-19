namespace Orleans.Lattice;

/// <summary>
/// A lock-free, bounded pool of disposable contexts that are not safe for
/// concurrent use, such as the Zstandard compressor and decompressor contexts
/// (issue #6890).
/// <para>
/// It replaces a <see cref="System.Collections.Concurrent.ConcurrentBag{T}"/>,
/// whose per-thread queues take a lock on push whenever the pushing thread's
/// queue is nearly empty - the steady state of a rent-then-return pool - and
/// whose renters steal from other threads' queues under those same locks. On
/// the WAL write path that contention cost about 5% of a silo's CPU without
/// compressing anything.
/// </para>
/// <para>
/// The slots are striped by processor: a renter takes, and a returner gives
/// back, a slot of the stripe of the processor it is running on first, and
/// tries the other stripes only when that one has none. A context is therefore
/// normally reused on the core that last used it, with its working memory still
/// in that core's cache, and the stripes sit on separate cache lines, so cores
/// do not contend for them. A flat slot array shared by every core measured
/// slower than the bag it replaced, because it moved contexts between cores.
/// Every slot is claimed and released with
/// <see cref="Interlocked.CompareExchange{T}(ref T, T, T)"/>, so a context is
/// never handed to two renters. A return that finds every slot full disposes
/// the context instead of keeping it, which bounds the pool. Disposing the pool
/// disposes every pooled context exactly once, including one returned while
/// the pool is being disposed.
/// </para>
/// </summary>
/// <typeparam name="T">The pooled context type.</typeparam>
internal sealed class BoundedDisposablePool<T> : IDisposable where T : class, IDisposable
{
    // Slots of one stripe share a 128-byte block (16 references), so two
    // stripes never share a cache line, nor one an adjacent-line prefetcher
    // pairs with it.
    private const int MinStride = 16;

    private readonly Func<T> _factory;
    private readonly T?[] _slots;
    private readonly int _stripes;
    private readonly int _stride;
    private readonly int _perStripe;
    private readonly int _capacity;
    private volatile bool _disposed;

    /// <summary>
    /// The default capacity: two contexts per processor the process may use,
    /// which is the processor count capped by the container's enforced CPU grant.
    /// Each pooled context serves one synchronous call at a time, so the number in
    /// use at once is bounded by the threads running such calls, and under a
    /// grant far below the host's processor count sizing from the host would keep
    /// idle contexts that can never all be in use. Read once.
    /// </summary>
    public static int DefaultCapacity { get; } =
        Math.Max(1, Math.Min(Environment.ProcessorCount, Internal.Cgroups.ContainerCpuGrant.Read() ?? Environment.ProcessorCount)) * 2;

    /// <summary>
    /// Initialises an empty pool that creates contexts with
    /// <paramref name="factory"/> and keeps at most <paramref name="capacity"/>
    /// of them.
    /// </summary>
    public BoundedDisposablePool(Func<T> factory, int capacity)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);
        _factory = factory;
        _capacity = capacity;
        // grant-exempt: stripes partition the processor-id space Thread.GetCurrentProcessorId() reports, not a pool size; the capacity bounds the pool.
        _stripes = Math.Min(Environment.ProcessorCount, capacity);
        _perStripe = (capacity + _stripes - 1) / _stripes;
        _stride = Math.Max(MinStride, _perStripe);
        _slots = new T?[_stripes * _stride];
    }

    /// <summary>The most contexts the pool keeps.</summary>
    public int Capacity => _capacity;

    /// <summary>How many contexts the pool holds right now. Diagnostic only.</summary>
    public int PooledCount
    {
        get
        {
            var count = 0;
            for (var i = 0; i < _slots.Length; i++)
            {
                if (Volatile.Read(ref _slots[i]) is not null)
                    count++;
            }

            return count;
        }
    }

    /// <summary>
    /// Takes a pooled context, or creates one when the pool is empty. The caller
    /// owns it until it passes it to <see cref="Return"/>.
    /// </summary>
    public T Rent()
    {
        var slots = _slots;
        var home = HomeStripe();
        for (var s = 0; s < _stripes; s++)
        {
            var stripe = home + s;
            if (stripe >= _stripes)
                stripe -= _stripes;
            var start = stripe * _stride;
            var end = start + SlotsIn(stripe);
            for (var i = start; i < end; i++)
            {
                var item = Volatile.Read(ref slots[i]);
                if (item is not null && Interlocked.CompareExchange(ref slots[i], null, item) == item)
                    return item;
            }
        }

        return _factory();
    }

    /// <summary>
    /// Gives a rented context back. It is kept when a slot is free and the pool
    /// is not disposed; otherwise it is disposed.
    /// </summary>
    public void Return(T item)
    {
        ArgumentNullException.ThrowIfNull(item);
        if (!_disposed)
        {
            var slots = _slots;
            var home = HomeStripe();
            for (var s = 0; s < _stripes; s++)
            {
                var stripe = home + s;
                if (stripe >= _stripes)
                    stripe -= _stripes;
                var start = stripe * _stride;
                var end = start + SlotsIn(stripe);
                for (var i = start; i < end; i++)
                {
                    if (Volatile.Read(ref slots[i]) is null && Interlocked.CompareExchange(ref slots[i], item, null) is null)
                    {
                        ReclaimIfDisposed();
                        return;
                    }
                }
            }
        }

        item.Dispose();
    }

    /// <summary>Disposes every pooled context. Later returns dispose their context.</summary>
    public void Dispose()
    {
        _disposed = true;
        DisposePooled();
    }

    private int HomeStripe() => _stripes == 1 ? 0 : (int)((uint)Thread.GetCurrentProcessorId() % (uint)_stripes);

    // The last stripe holds the remainder when the capacity does not divide evenly.
    private int SlotsIn(int stripe) => Math.Min(_perStripe, _capacity - stripe * _perStripe);

    // A return that stored its context after Dispose drained that slot would
    // otherwise leak it. The store is a full fence and Dispose sets the flag
    // before it drains, so such a return always observes the flag here.
    private void ReclaimIfDisposed()
    {
        if (_disposed)
            DisposePooled();
    }

    private void DisposePooled()
    {
        var slots = _slots;
        for (var i = 0; i < slots.Length; i++)
            Interlocked.Exchange(ref slots[i], null)?.Dispose();
    }
}
