using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>By which order the whole value of a batch replaces the changes of others: what its prepare says, or the tree.</summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The prepared values here whose prepare does not say <see cref="BatchValueOrder.ByPrepares"/>, with what it says
    /// instead. Nearly all say it, and cost nothing. By batch, so that the end of one looks at its own only.
    /// </summary>
    private Dictionary<Guid, Dictionary<string, BatchValueOrder?>>? _valuesNotByPrepares;

    /// <summary>What the leaf that a key came from said of values whose prepare this one need not have.</summary>
    private Dictionary<Guid, Dictionary<string, BatchValueOrder?>>? _valueOrdersTold;

    /// <summary>
    /// By which order the value counts that <paramref name="batch"/> writes to <paramref name="key"/>. For a value that is
    /// prepared here, or was where the key came from.
    /// </summary>
    internal BatchValueOrder OrderOfValue(Guid batch, string key) => BatchValueOrders.Of(SaidOrderOf(batch, key), DeclaredMergeMode());

    /// <summary>
    /// The same for a value that the end of <paramref name="batch"/> brings with the current call. A leaf that has neither the
    /// prepare nor word of it, and gets an end that says nothing, goes by its tree: that can be wrong if the tree has declared
    /// another kind since the prepare.
    /// </summary>
    internal BatchValueOrder OrderOfDeliveredValue(Guid batch, string key) =>
        BatchValueOrders.Of(SaidOrderOf(batch, key) ?? LatticeValueOrderContext.Of(key), DeclaredMergeMode());

    /// <summary>What the prepare of a value says, or <see langword="null"/> if it says nothing or is not known here.</summary>
    private BatchValueOrder? SaidOrderOf(Guid batch, string key)
    {
        if (_pendingTx?.TryGetValue(batch, out var prepared) != true || !prepared!.TryGetValue(key, out var value))
            return _valueOrdersTold?.GetValueOrDefault(batch)?.GetValueOrDefault(key);
        if (value.IsTombstone || IsCrdtChange(batch, key))
            return null;
        return _valuesNotByPrepares?.GetValueOrDefault(batch)?.TryGetValue(key, out var said) == true ? said : BatchValueOrder.ByPrepares;
    }

    /// <summary>What this leaf's tree lets a new prepare of a value say. Asked once for all values of a call.</summary>
    private BatchValueOrder? OrderToSay() => BatchValueOrders.ToSay(DeclaredMergeMode());

    /// <summary>What a prepare of a value says that is logged now: what the original of a copy says, or else <paramref name="toSay"/>.</summary>
    private static BatchValueOrder? OrderToLog(string key, BatchValueOrder? toSay) => LatticeValueOrderContext.Of(key) ?? toSay;

    private void NoteValueOrder(Guid batch, string key, bool isValue, BatchValueOrder? said)
    {
        if (isValue && said != BatchValueOrder.ByPrepares)
            Note(ref _valuesNotByPrepares, batch, key, said);
        else
            Forget(_valuesNotByPrepares, batch, key);
    }

    private void NoteValueOrdersTold(State.BatchOpenElsewhere[]? open)
    {
        foreach (var told in open ?? [])
        {
            if (told is { HasEnded: false, ValueOrder: { } order })
                Note(ref _valueOrdersTold, told.Batch, told.Key, order);
        }
    }

    private void ForgetValueOrders(Guid batch)
    {
        _valuesNotByPrepares?.Remove(batch);
        _valueOrdersTold?.Remove(batch);
    }

    private void ForgetValueOrderTold(Guid batch, string key) => Forget(_valueOrdersTold, batch, key);

    private static void Note(ref Dictionary<Guid, Dictionary<string, BatchValueOrder?>>? orders, Guid batch, string key, BatchValueOrder? order)
    {
        orders ??= [];
        if (!orders.TryGetValue(batch, out var ofBatch))
            orders[batch] = ofBatch = new(StringComparer.Ordinal);
        ofBatch[key] = order;
    }

    private static void Forget(Dictionary<Guid, Dictionary<string, BatchValueOrder?>>? orders, Guid batch, string key)
    {
        if (orders?.GetValueOrDefault(batch) is { } ofBatch && ofBatch.Remove(key) && ofBatch.Count == 0)
            orders.Remove(batch);
    }
}
