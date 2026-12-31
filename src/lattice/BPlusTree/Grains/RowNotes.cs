using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What a leaf says of a row, written into the row itself for its way to another shard or tree: what it stands on, its kind, and the batches that have a change open on its key (issue #7131).
/// <para>
/// A copy has that beside its rows (<see cref="CopyBatch"/>). But while an upgrade is rolling, a coordinator or a shard root of v10.6.0 can read a row from a
/// leaf of this build and send it on without it. The new leaf would then take the row for one of v10.6.0, and drop
/// a confirmed change that it lacks. What v10.6.0 does send on, unchanged, is the row's vector clock. A tree that declares no kind has no use for
/// one, as it is shipped to nobody. An open change itself says there what kind of value it is for, which v10.6.0 leaves out too: without that it counts as a plain value.
/// </para>
/// </summary>
/// <remarks>
/// Only such a tree gets them, and not a plain value or a delete without an open change: that has nothing to say. This build takes them out wherever a row comes in or is read back, so it never
/// stores one. A copy on v10.6.0 stores them with its row, and passes them over: they decide nothing there. Once it has changed the row, they no longer count, as they name its stamp.
/// <para>
/// The log of such a silo keeps them. A record is trimmed once its clock is within the vector frontier that the readers of the log have reported (<see cref="WalGcTrimCore"/>). No reader reports
/// one today, only a stamp. One that did so for a tree without a declared kind would never pass such a record there, and that silo would keep its log.
/// </para>
/// </remarks>
internal static class RowNotes
{
    /// <summary>It begins with a control character, so that no cluster is called that. It is read only in a tree that is shipped to nobody, and only from rows that are being copied.</summary>
    private const string Beginning = "\u0001ol/";

    private const string Prefix = Beginning + "open/";

    private const string NotSaid = Prefix + "?";

    private const string KindName = Beginning + "kind";

    private const string RowName = Beginning + "row";

    private const string DeleteName = Beginning + "stands-on";

    private const string ValueName = Beginning + "value/";

    private const string RemovalName = Beginning + "delete/";

    /// <summary>
    /// What a row says of itself: <see cref="LwwEntry.OpenChanges"/>, <see cref="LwwEntry.DeletedUpTo"/> and <see cref="LwwEntry.MergeMode"/>. One that has been read says also
    /// when the changes were prepared.
    /// </summary>
    internal readonly record struct Said(Guid[]? OpenChanges, HybridLogicalClock? DeletedUpTo, LatticeMergeMode? Kind, HybridLogicalClock[]? PreparedAt = null)
    {
        /// <summary>Of the open batches that delete the key or write it as a plain value, those that replace a change that is open too, by when they prepared. Not what each leaves of the row: that would be too much for a clock.</summary>
        internal (Guid Batch, HybridLogicalClock At, bool Deletes)[]? Replacements { get; init; }

        /// <summary>Whether it is no more than what is taken of a row that says nothing.</summary>
        internal bool IsNothing(bool isTombstone) =>
            OpenChanges is { Length: 0 } && (isTombstone || (DeletedUpTo == default(HybridLogicalClock) && Kind is null or LatticeMergeMode.LwwRegister));
    }

    /// <summary>The stamp of a prepare that the leaf does not know: later than all it knows of.</summary>
    internal static HybridLogicalClock NotKnown(HybridLogicalClock now) => now with { Counter = int.MaxValue };

    /// <summary>When <paramref name="batch"/>, one of those that are <paramref name="open"/>, prepared its change, or <see langword="null"/> if that is not known.</summary>
    internal static HybridLogicalClock? PreparedAt(Guid batch, Guid[] open, HybridLogicalClock[] preparedAt) =>
        Array.IndexOf(open, batch) is >= 0 and var at && at < preparedAt.Length && preparedAt[at].Counter != int.MaxValue ? preparedAt[at] : null;

    /// <summary>More than this many are not named, so that the row stays small. It says then that it does not say.</summary>
    internal const int MaxNamed = 8;

    /// <summary>The row with what is <paramref name="said"/> of it. A batch that is open comes with the stamp of its prepare.</summary>
    internal static LwwValue<byte[]> With(in LwwValue<byte[]> row, in Said said, Func<Guid, HybridLogicalClock> preparedAt)
    {
        if (said.IsNothing(row.IsTombstone))
            return Without(row);
        var clock = Without(row.VectorClock)?.Clone() ?? new VersionVector();
        if (said.Kind is { } kind and not LatticeMergeMode.LwwRegister)
            clock.Entries[KindName] = new HybridLogicalClock { Counter = (int)kind };
        clock.Entries[RowName] = row.Timestamp;
        if (said.DeletedUpTo is { } delete)
            clock.Entries[DeleteName] = delete;
        if (said.OpenChanges is not { Length: <= MaxNamed } open)
            clock.Entries[NotSaid] = HybridLogicalClock.Zero;
        else
            foreach (var batch in open)
                clock.Entries[Prefix + batch.ToString("N")] = preparedAt(batch);
        if (said.Replacements is { Length: <= MaxNamed } replacements)
            foreach (var (batch, at, deletes) in replacements)
                clock.Entries[(deletes ? RemovalName : ValueName) + batch.ToString("N")] = at;
        return row with { VectorClock = clock };
    }

    /// <summary>Whether the row says anything of itself. Not if it has been changed since: then its stamp is another one.</summary>
    internal static bool TryRead(in LwwValue<byte[]> row, out Said said)
    {
        said = default;
        if (row.VectorClock?.Entries is not { } entries || !entries.TryGetValue(RowName, out var at) || at != row.Timestamp)
            return false;
        said = new(
            entries.ContainsKey(NotSaid) ? null : [.. entries.Keys.Where(static name => name.StartsWith(Prefix, StringComparison.Ordinal)).Select(static name => Guid.TryParseExact(name.AsSpan(Prefix.Length), "N", out var batch) ? batch : default)],
            entries.TryGetValue(DeleteName, out var delete) ? delete : null,
            KindIn(row.VectorClock),
            [.. entries.Where(static name => name.Key.StartsWith(Prefix, StringComparison.Ordinal) && name.Key != NotSaid).Select(static name => name.Value)])
        {
            Replacements = [.. Named(entries, ValueName, deletes: false), .. Named(entries, RemovalName, deletes: true)],
        };
        return true;

        static IEnumerable<(Guid Batch, HybridLogicalClock At, bool Deletes)> Named(Dictionary<string, HybridLogicalClock> entries, string name, bool deletes)
        {
            foreach (var (id, preparedAt) in entries)
            {
                if (id.StartsWith(name, StringComparison.Ordinal) && Guid.TryParseExact(id.AsSpan(name.Length), "N", out var batch))
                    yield return (batch, preparedAt, deletes);
            }
        }
    }

    /// <summary>The clock of a batch's change with the kind of value it is for.</summary>
    internal static VersionVector? WithKind(VersionVector? clock, LatticeMergeMode kind)
    {
        if (kind == LatticeMergeMode.LwwRegister)
            return clock;
        var with = Without(clock)?.Clone() ?? new VersionVector();
        with.Entries[KindName] = new HybridLogicalClock { Counter = (int)kind };
        return with;
    }

    internal static LatticeMergeMode? KindIn(VersionVector? clock) => clock?.Entries.TryGetValue(KindName, out var kind) == true ? (LatticeMergeMode)kind.Counter : null;

    internal static LwwValue<byte[]> Without(in LwwValue<byte[]> row) => HasNames(row.VectorClock) ? row with { VectorClock = Without(row.VectorClock) } : row;

    /// <summary>The clock without them, or the very same if it has none.</summary>
    internal static VersionVector? Without(VersionVector? clock)
    {
        if (!HasNames(clock))
            return clock;
        var left = new VersionVector();
        foreach (var (id, at) in clock!.Entries)
        {
            if (!IsName(id))
                left.Entries[id] = at;
        }

        return left.IsBottom ? null : left;
    }

    /// <summary>
    /// The rows without them, and what they said. The dictionary itself if no row says anything. A row can have lain on a silo of v10.6.0 for long and still name what
    /// was open then: the batches that prepared before <paramref name="since"/> are left out.
    /// </summary>
    internal static Dictionary<string, LwwValue<byte[]>> TakeFrom(
        Dictionary<string, LwwValue<byte[]>> rows, HybridLogicalClock since, out Dictionary<string, Said> said)
    {
        said = [];
        var clean = true;
        foreach (var (key, row) in rows)
        {
            clean &= !HasNames(row.VectorClock);
            if (!TryRead(row, out var own))
                continue;
            var clock = row.VectorClock!.Entries;
            if (own.OpenChanges is { Length: > 0 } named)
            {
                named = Array.FindAll(named, batch => !(clock[Prefix + batch.ToString("N")] < since));
                own = own with { OpenChanges = named, PreparedAt = Array.ConvertAll(named, batch => clock[Prefix + batch.ToString("N")]) };
            }

            if (own.Replacements is { Length: > 0 } replacements)
                own = own with { Replacements = Array.FindAll(replacements, one => one.At >= since) };

            said[key] = own;
        }

        return clean ? rows : rows.ToDictionary(static row => row.Key, static row => Without(row.Value), rows.Comparer);
    }

    private static bool HasNames(VersionVector? clock)
    {
        if (clock is null)
            return false;
        foreach (var id in clock.Entries.Keys)
        {
            if (IsName(id))
                return true;
        }

        return false;
    }

    /// <summary>Whether <paramref name="id"/> is one of these names and no cluster.</summary>
    internal static bool IsName(string id) => id.StartsWith(Beginning, StringComparison.Ordinal);
}
