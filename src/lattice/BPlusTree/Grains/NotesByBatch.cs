using System.Collections;
using System.Diagnostics.CodeAnalysis;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Something that is noted for a batch and a key. An end looks up what is noted for its own batch, and a row what is noted for its key, and neither walks all the others.
/// </summary>
/// <typeparam name="T">What is noted.</typeparam>
internal sealed class NotesByBatch<T> : IEnumerable<KeyValuePair<(Guid Batch, string Key), T>>
{
    private readonly Dictionary<Guid, Dictionary<string, T>> _batches = [];
    private readonly Dictionary<string, List<Guid>> _byKey = new(StringComparer.Ordinal);

    /// <summary>How many notes there are.</summary>
    public int Count { get; private set; }

    /// <summary>The batches and keys that are noted.</summary>
    public IEnumerable<(Guid Batch, string Key)> Keys => this.Select(static one => one.Key);

    /// <summary>Notes <paramref name="value"/>, in place of what was noted before.</summary>
    /// <param name="at">The batch and the key.</param>
    /// <param name="value">What is noted.</param>
    public T this[(Guid Batch, string Key) at]
    {
        get => _batches[at.Batch][at.Key];
        set
        {
            if (!_batches.TryGetValue(at.Batch, out var keys))
                _batches[at.Batch] = keys = new(StringComparer.Ordinal);
            if (!keys.ContainsKey(at.Key))
            {
                Count++;
                if (!_byKey.TryGetValue(at.Key, out var batches))
                    _byKey[at.Key] = batches = [];
                batches.Add(at.Batch);
            }

            keys[at.Key] = value;
        }
    }

    /// <summary>What is noted for a batch and a key.</summary>
    /// <param name="at">The batch and the key.</param>
    /// <param name="value">What is noted.</param>
    /// <returns>Whether anything is.</returns>
    public bool TryGetValue((Guid Batch, string Key) at, [MaybeNullWhen(false)] out T value)
    {
        value = default;
        return _batches.TryGetValue(at.Batch, out var keys) && keys.TryGetValue(at.Key, out value);
    }

    /// <summary>Whether anything is noted for a batch and a key.</summary>
    /// <param name="at">The batch and the key.</param>
    public bool ContainsKey((Guid Batch, string Key) at) => _batches.TryGetValue(at.Batch, out var keys) && keys.ContainsKey(at.Key);

    /// <summary>All that is noted for <paramref name="batch"/>, as it is now: the notes may be changed while it is read.</summary>
    /// <param name="batch">The batch.</param>
    public KeyValuePair<string, T>[] Of(Guid batch) => _batches.TryGetValue(batch, out var keys) ? [.. keys] : [];

    /// <summary>All that is noted for <paramref name="key"/>, in the order in which it came.</summary>
    /// <param name="key">The key.</param>
    public (Guid Batch, T Value)[] Of(string key) => _byKey.TryGetValue(key, out var batches) ? [.. batches.Select(batch => (batch, _batches[batch][key]))] : [];

    /// <summary>Takes one note away.</summary>
    /// <param name="at">The batch and the key.</param>
    /// <returns>Whether there was one.</returns>
    public bool Remove((Guid Batch, string Key) at)
    {
        if (!_batches.TryGetValue(at.Batch, out var keys) || !keys.Remove(at.Key))
            return false;
        Forget(at.Batch, at.Key);
        if (keys.Count == 0)
            _batches.Remove(at.Batch);
        return true;
    }

    /// <summary>Takes away all that is noted for <paramref name="batch"/>.</summary>
    /// <param name="batch">The batch.</param>
    public void Remove(Guid batch)
    {
        if (!_batches.Remove(batch, out var keys))
            return;
        foreach (var key in keys.Keys)
            Forget(batch, key);
    }

    private void Forget(Guid batch, string key)
    {
        Count--;
        var batches = _byKey[key];
        batches.Remove(batch);
        if (batches.Count == 0)
            _byKey.Remove(key);
    }

    /// <inheritdoc />
    public IEnumerator<KeyValuePair<(Guid Batch, string Key), T>> GetEnumerator()
    {
        foreach (var (batch, keys) in _batches)
        {
            foreach (var (key, value) in keys)
                yield return new((batch, key), value);
        }
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
