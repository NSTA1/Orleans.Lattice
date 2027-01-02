using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Marks a split donor's transfer of rows into its sibling (#5837, transfer condition (d)):
/// only the rows the donor applied - the transfer batches and the stragglers - ride the
/// transfer class. Carried in the request context, so the leaf grain interface is unchanged
/// and a build that does not read it appends the transfer unstamped, as before.
/// </summary>
internal static class SplitTransferScope
{
    /// <summary>The request-context key the mark travels under.</summary>
    internal const string ContextKey = "lattice.split.transfer";

    private const string DeletesKey = "lattice.split.transfer.deletes";
    private const string DeletesUnknownUpToKey = "lattice.split.transfer.deletes-unknown-up-to";
    private const string KindsKey = "lattice.split.transfer.kinds";
    private const string TreeKindKey = "lattice.split.transfer.tree-kind";
    private const string CopiesKey = "lattice.split.transfer.copies";
    private const string StandOnlyOnKey = "lattice.split.transfer.stand-only-on";
    private const string DividesOnKey = "lattice.split.transfer.divides-on";

    /// <summary>
    /// Every key of this scope. <see cref="LatticeCapabilityStrippingCallFilter"/> removes them from an external
    /// client's call, so a new key belongs here (issue #7137).
    /// </summary>
    internal static readonly string[] Keys = [ContextKey, DeletesKey, DeletesUnknownUpToKey, KindsKey, TreeKindKey, CopiesKey, StandOnlyOnKey, DividesOnKey];

    /// <summary>What a donor says about the rows it transfers (issue #7080). One of an earlier build says nothing.</summary>
    /// <param name="DeletesUnderRows">The newest delete it knows under each row that stands on one.</param>
    /// <param name="DeletesUnknownUpTo">Rows stamped up to here may stand on a delete it does not know.</param>
    /// <param name="Kinds">The kind of each row it knows one of, where that is not the whole tree's.</param>
    /// <param name="TreeKind">The kind the whole tree is declared for, if it is.</param>
    /// <param name="CopiesUnderRows">The newest copy from another shard in each CRDT row that holds one, by the stamp it was sent with (issue #7088).</param>
    /// <param name="StandOnlyOn">For each row that holds a copy which stands on an older delete than <paramref name="DeletesUnderRows"/> says: that delete (issue #7033).</param>
    /// <param name="OpenChanges">For copies to another shard or tree: <see cref="LwwEntry.OpenChanges"/> of the rows that have an open change or do not say. <see langword="null"/> if none says.</param>
    /// <param name="OpenChangesPreparedAt">When each of them was prepared, for the rows that say it.</param>
    /// <param name="OpenReplacements">For the rows that have some: the open batches that delete the key or write it as a plain value.</param>
    /// <param name="Silent">The rows that say nothing, beside others that do (<see cref="RowNotes"/>): a leaf of v10.6.0 has sent them.</param>
    /// <param name="Untold">Those that do not say what they stand on. Not sent.</param>
    /// <param name="DividesOn">The rows came in a merge of more than a leaf holds, so the new leaf divides until it is within its limit (issue #6997).</param>
    internal readonly record struct Notes(
        Dictionary<string, HybridLogicalClock>? DeletesUnderRows,
        HybridLogicalClock? DeletesUnknownUpTo,
        Dictionary<string, LatticeMergeMode>? Kinds,
        LatticeMergeMode? TreeKind = null,
        Dictionary<string, HybridLogicalClock>? CopiesUnderRows = null,
        Dictionary<string, HybridLogicalClock>? StandOnlyOn = null,
        bool DividesOn = false,
        Dictionary<string, Guid[]?>? OpenChanges = null,
        HashSet<string>? Silent = null,
        HashSet<string>? Untold = null,
        Dictionary<string, HybridLogicalClock[]>? OpenChangesPreparedAt = null,
        Dictionary<string, State.BatchOpenElsewhere[]>? OpenReplacements = null)
    {
        /// <summary>The kind of CRDT value <paramref name="key"/> holds; <see langword="null"/> for a plain value and when the donor did not say.</summary>
        internal LatticeMergeMode? KindOf(string key) =>
            (Kinds?.TryGetValue(key, out var own) == true ? own : TreeKind) is { } kind and not LatticeMergeMode.LwwRegister ? kind : null;

        /// <summary>When a batch prepared the change of <paramref name="key"/> that is said to be open; <see langword="null"/> if that is not known.</summary>
        internal HybridLogicalClock? OpenChangePreparedAt(string key, Guid batch) =>
            OpenChanges?.GetValueOrDefault(key) is { } open && OpenChangesPreparedAt?.GetValueOrDefault(key) is { } stamps ? RowNotes.PreparedAt(batch, open, stamps) : null;

        /// <summary>The newest copy <paramref name="key"/>'s row holds, if the donor named one.</summary>
        internal HybridLogicalClock? CopyUnder(string key) => CopiesUnderRows?.TryGetValue(key, out var copy) == true ? copy : null;

        /// <summary>What is said about <paramref name="rows"/> alone.</summary>
        internal Notes For(Dictionary<string, LwwValue<byte[]>> rows) => this with
        {
            DeletesUnderRows = Pick(DeletesUnderRows, rows),
            Kinds = Pick(Kinds, rows),
            CopiesUnderRows = Pick(CopiesUnderRows, rows),
            StandOnlyOn = Pick(StandOnlyOn, rows),
            OpenChanges = OpenChanges is null ? null : Pick(OpenChanges, rows) ?? [],
            OpenChangesPreparedAt = Pick(OpenChangesPreparedAt, rows),
            OpenReplacements = Pick(OpenReplacements, rows),
            Silent = Silent?.Where(rows.ContainsKey).ToHashSet(StringComparer.Ordinal),
        };

        private static Dictionary<string, T>? Pick<T>(Dictionary<string, T>? of, Dictionary<string, LwwValue<byte[]>> rows)
        {
            Dictionary<string, T>? picked = null;
            foreach (var key in of is null ? [] : rows.Keys.ToArray())
            {
                if (of!.TryGetValue(key, out var value))
                    (picked ??= new(StringComparer.Ordinal))[key] = value;
            }

            return picked;
        }

        internal HybridLogicalClock? DeleteUnder(string key) => DeletesUnderRows?.TryGetValue(key, out var delete) == true ? delete : null;

        /// <summary>Whether the sender knows every delete under the row of <paramref name="key"/>, sent with <paramref name="stamp"/>.</summary>
        internal bool KnowsDeletesUnder(string key, HybridLogicalClock stamp) =>
            DeletesUnknownUpTo is { } unknownUpTo && stamp > unknownUpTo && CopyUnder(key) is null && !IsSilent(key) && Untold?.Contains(key) != true;

        /// <summary>Whether nothing at all is said of the row of <paramref name="key"/>, as by a sender of v10.6.0.</summary>
        internal bool IsSilent(string key) => DeletesUnknownUpTo is null || Silent?.Contains(key) == true;

        /// <summary>Whether something is said of the open changes on <paramref name="key"/>, be it that they are not known.</summary>
        internal bool SaysWhatIsOpen(string key) => OpenChanges is not null && Silent?.Contains(key) != true;
    }

    /// <summary>
    /// Takes the donor's notes out of the context, so that the calls the sibling makes itself do not carry them.
    /// They travel as separate values of types that v10.6.0 reads too: a silo that cannot read one fails the call.
    /// </summary>
    internal static Notes TakeNotes()
    {
        var notes = new Notes(
            RequestContext.Get(DeletesKey) as Dictionary<string, HybridLogicalClock>,
            RequestContext.Get(DeletesUnknownUpToKey) as HybridLogicalClock?,
            RequestContext.Get(KindsKey) as Dictionary<string, LatticeMergeMode>,
            RequestContext.Get(TreeKindKey) as LatticeMergeMode?,
            RequestContext.Get(CopiesKey) as Dictionary<string, HybridLogicalClock>,
            RequestContext.Get(StandOnlyOnKey) as Dictionary<string, HybridLogicalClock>,
            RequestContext.Get(DividesOnKey) is true);
        RemoveNotes();
        return notes;
    }

    private static void RemoveNotes()
    {
        RequestContext.Remove(DeletesKey);
        RequestContext.Remove(DeletesUnknownUpToKey);
        RequestContext.Remove(KindsKey);
        RequestContext.Remove(TreeKindKey);
        RequestContext.Remove(CopiesKey);
        RequestContext.Remove(StandOnlyOnKey);
        RequestContext.Remove(DividesOnKey);
    }

    /// <summary>Whether the call in flight is a split donor's transfer.</summary>
    internal static bool IsTransfer => RequestContext.Get(ContextKey) is true;

    /// <summary>
    /// Runs <paramref name="call"/>, a transfer into a split sibling, marked as one. A division runs in the context of
    /// the write that led to it, but its rows are not that write: they do not carry the leaves it was forwarded
    /// through (<see cref="WalForwardChain"/>). A chain past its bound would have them logged unstamped, and through the
    /// new leaf's own division those of every leaf after it (issue #7131).
    /// </summary>
    internal static async Task RunAsync(Func<Task> call, Notes notes = default)
    {
        var previous = RequestContext.Get(ContextKey);
        var forwards = RequestContext.Get(WalForwardChain.ContextKey);
        RequestContext.Set(ContextKey, true);
        if (forwards is not null) RequestContext.Remove(WalForwardChain.ContextKey);
        if (notes.DeletesUnderRows is { } deletes) RequestContext.Set(DeletesKey, deletes);
        if (notes.DeletesUnknownUpTo is { } unknownUpTo) RequestContext.Set(DeletesUnknownUpToKey, unknownUpTo);
        if (notes.Kinds is { } kinds) RequestContext.Set(KindsKey, kinds);
        if (notes.CopiesUnderRows is { } copies) RequestContext.Set(CopiesKey, copies);
        if (notes.StandOnlyOn is { } standOnlyOn) RequestContext.Set(StandOnlyOnKey, standOnlyOn);
        if (notes.TreeKind is { } treeKind) RequestContext.Set(TreeKindKey, treeKind);
        if (notes.DividesOn) RequestContext.Set(DividesOnKey, true);
        try
        {
            await call();
        }
        finally
        {
            RemoveNotes();
            if (forwards is not null) RequestContext.Set(WalForwardChain.ContextKey, forwards);
            if (previous is null)
            {
                RequestContext.Remove(ContextKey);
            }
            else
            {
                RequestContext.Set(ContextKey, previous);
            }
        }
    }
}
