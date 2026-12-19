namespace Orleans.Lattice.Benchmark.Microbench;

/// <summary>
/// The pool shape issue #6890 proposed, kept for comparison: one fast-path slot
/// plus a flat slot array shared by every core, each slot claimed with
/// <see cref="Interlocked.CompareExchange{T}(ref T, T, T)"/>, as
/// <c>Microsoft.Extensions.ObjectPool.DefaultObjectPool</c> lays it out.
/// </summary>
internal sealed class FlatCandidatePool<T> where T : class, IDisposable
{
    private readonly Func<T> _factory;
    private readonly T?[] _items;
    private T? _first;

    public FlatCandidatePool(Func<T> factory)
    {
        _factory = factory;
        _items = new T?[Environment.ProcessorCount * 2 - 1];
    }

    public T Rent()
    {
        var item = _first;
        if (item is not null && Interlocked.CompareExchange(ref _first, null, item) == item)
            return item;

        for (var i = 0; i < _items.Length; i++)
        {
            item = _items[i];
            if (item is not null && Interlocked.CompareExchange(ref _items[i], null, item) == item)
                return item;
        }

        return _factory();
    }

    public void Return(T item)
    {
        if (_first is null && Interlocked.CompareExchange(ref _first, item, null) is null)
            return;

        for (var i = 0; i < _items.Length; i++)
        {
            if (_items[i] is null && Interlocked.CompareExchange(ref _items[i], item, null) is null)
                return;
        }

        item.Dispose();
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref _first, null)?.Dispose();
        for (var i = 0; i < _items.Length; i++)
            Interlocked.Exchange(ref _items[i], null)?.Dispose();
    }
}
