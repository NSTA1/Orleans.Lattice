namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Which open batches have a prepare of a key here. A write of a key, and every record that an opening reads, can tell at
/// once whether a batch has it, however many are open.
/// </summary>
internal sealed class OpenBatchesByKey
{
    private Dictionary<string, List<Guid>>? _batches;

    /// <summary>The batches with a prepare of <paramref name="key"/>, or <see langword="null"/> for none.</summary>
    internal List<Guid>? Of(string key) => _batches?.GetValueOrDefault(key);

    /// <summary>Whether a batch other than <paramref name="batch"/> has a prepare of <paramref name="key"/>.</summary>
    internal bool HasOther(string key, Guid batch) => Of(key) is { } open && (open.Count > 1 || open[0] != batch);

    /// <summary>Call when a batch has prepared a key that it had not prepared before.</summary>
    internal void Add(string key, Guid batch)
    {
        _batches ??= new(StringComparer.Ordinal);
        if (!_batches.TryGetValue(key, out var batches))
            _batches[key] = batches = new(1);
        batches.Add(batch);
    }

    /// <summary>Call when the prepares of these keys are taken out.</summary>
    internal void Remove<T>(Dictionary<string, T>.KeyCollection keys, Guid batch)
    {
        foreach (var key in keys)
            Remove(key, batch);
    }

    internal void Remove(string key, Guid batch)
    {
        if (_batches?.TryGetValue(key, out var batches) == true && batches.Remove(batch) && batches.Count == 0)
            _batches.Remove(key);
    }

    internal void Clear() => _batches = null;
}
