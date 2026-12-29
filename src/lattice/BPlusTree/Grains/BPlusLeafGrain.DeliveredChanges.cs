using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// CRDT changes that a batch's end brings to a leaf that did not stage them, or has settled them already (issue #7141).
/// The end also brings each value as it was when the change was staged. What was deleted since is still in it, so the
/// leaf adds the change alone, and adds none that it has added before.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The changes a call brings, or that this leaf passes on. Without one, only the whole value is known.</summary>
    private readonly record struct DeliveredChanges(IReadOnlyDictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? ByKey)
    {
        internal static DeliveredChanges OfThisCall() => new(LatticeTerminalChangeContext.Current?.ToDictionary(
            static change => change.Key, static change => (change.Value, LatticeTerminalChangeContext.KindOf(change.Key)), StringComparer.Ordinal));

        internal IEnumerable<string> Keys => ByKey?.Keys ?? [];

        internal bool TryGet(string key, out (byte[] Delta, LatticeMergeMode Kind) change)
        {
            change = default;
            return ByKey?.TryGetValue(key, out change) == true;
        }

        internal DeliveredChanges With(Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? more)
        {
            if (more is null)
                return this;
            if (ByKey is null)
                return new(more);
            foreach (var (key, change) in ByKey)
                more[key] = change;
            return new(more);
        }

        /// <summary>Sends those of <paramref name="keys"/>, and no others, with the calls until the scope ends.</summary>
        internal IDisposable? For(IEnumerable<string> keys)
        {
            Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? some = null;
            foreach (var key in keys)
            {
                if (TryGet(key, out var change))
                    (some ??= new(StringComparer.Ordinal))[key] = change;
            }

            return LatticeTerminalChangeContext.With(some);
        }
    }

    /// <summary>The changes of <paramref name="keys"/> that <paramref name="batch"/> has staged here.</summary>
    private Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? StagedHere(Guid batch, HashSet<string>? keys)
    {
        if (keys is null || _pendingTxDeltas?.TryGetValue(batch, out var deltas) != true)
            return null;
        Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? staged = null;
        foreach (var key in keys)
        {
            if (deltas!.TryGetValue(key, out var change))
                (staged ??= new(StringComparer.Ordinal))[key] = (change.Delta, change.Mode);
        }

        return staged;
    }

    /// <summary>The kind the end's value of <paramref name="key"/> is added by, or <see cref="LatticeMergeMode.LwwRegister"/> for a plain one.</summary>
    private LatticeMergeMode KindDelivered(string key, DeliveredChanges changes)
    {
        if (IsCrdtTree)
            return ResolveMergeMode();
        return changes.TryGet(key, out var change) && change.Kind != LatticeMergeMode.LwwRegister
            && ResolveCrdtShapeRegistry().TryGet(LogicalTreeId(state.State.TreeId ?? string.Empty), change.Kind) is not null
                ? change.Kind : LatticeMergeMode.LwwRegister;
    }

    /// <summary>
    /// Whether the plain <paramref name="value"/> of a batch is not in the row because a change is newer. A later value or delete that has replaced
    /// it is another matter: then the row stands on that.
    /// </summary>
    private bool IsKeptOutByNewerChange(string key, in LwwValue<byte[]> value) =>
        !value.IsTombstone && Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone && row.Timestamp > value.Timestamp
        && !HasReplacedWhatIsOlder(key, row) && !(NotedDeleteUnder(key) >= value.Timestamp);

    /// <summary>What the key holds now with the change, or joined with the whole <paramref name="value"/> of a batch that brings no change.</summary>
    private byte[] WithDelivered(string key, LatticeMergeMode kind, byte[] value, DeliveredChanges changes)
    {
        if (!changes.TryGet(key, out var change))
            return JoinCrdtStateIntoRow(key, kind, value);
        NoteCopyUnder(key);
        return AddChange(key, change.Delta, kind, Cache.TryGetRow(key, out var row) && !row.IsTombstone && row.Value is { Length: > 0 } held ? held : null);
    }

    /// <summary>
    /// Whether the row stays one that came from elsewhere. Another shard can still own the key while a split copies it,
    /// and what is deleted there has to win over the change here. A row that was written here is this shard's own.
    /// </summary>
    private static bool IsStillACopy(in LwwValue<byte[]> row) => row.Timestamp == default || row.IsMigrated;

    /// <summary>Whether the end has a CRDT change of a key that this batch has not staged here. A look at the settled keys then has to know all of them.</summary>
    private bool BringsChangeItHasNotStaged(Guid batch, IReadOnlyDictionary<string, byte[]>? values, DeliveredChanges changes)
    {
        if (values is not { Count: > 0 } || (changes.ByKey is null && !IsCrdtTree))
            return false;
        Dictionary<string, LwwValue<byte[]>>? bucket = null;
        _pendingTx?.TryGetValue(batch, out bucket);
        return values.Keys.Any(key => bucket?.ContainsKey(key) != true);
    }

    /// <summary>
    /// Whether the batch's change of <paramref name="key"/> has been added here before: by an earlier end, from the log, or
    /// ahead of a delete, or by the leaf that divided. That it is not in the row any more means it was deleted since.
    /// </summary>
    private bool IsChangeSettledHere(Guid batch, string key, DeliveredChanges changes) =>
        KindDelivered(key, changes) != LatticeMergeMode.LwwRegister && (IsTerminalWitnessed(batch, key) || IsSettledChangeReadAgain(batch, key, out _));
}
