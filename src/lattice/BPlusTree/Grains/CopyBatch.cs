using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Rows on their way to another shard or tree, with what their leaf knows of each: the newest delete under it
/// and its kind (issues #7049 and #7064). The value of a CRDT row does not say what had been deleted before,
/// so the leaf that gets it could not tell an amount the copy lacks from one that was deleted.
/// </summary>
/// <remarks>
/// They travel in the request context, beside a merge call that v10.6.0 has too, as those of a leaf division do.
/// A silo of that build passes them over.
/// </remarks>
internal sealed class CopyBatch(int capacity)
{
    private Dictionary<string, HybridLogicalClock>? _deletes;
    private Dictionary<string, LatticeMergeMode>? _kinds;
    private LatticeMergeMode? _treeKind;
    private HybridLogicalClock _deletesUnknownUpTo;
    private Dictionary<string, Guid[]?>? _openChanges;
    private Dictionary<string, HybridLogicalClock[]>? _openChangesPreparedAt;
    private Dictionary<string, State.BatchOpenElsewhere[]>? _openReplacements;
    private bool _saysWhatIsOpen;
    private HashSet<string>? _silent;
    private bool _anySpeaks;
    private long _noteBytes;

    internal Dictionary<string, LwwValue<byte[]>> Rows { get; } = new(capacity, StringComparer.Ordinal);

    /// <summary>Whether it has <paramref name="rows"/> rows, or as many notes as one call may carry.</summary>
    internal bool IsFull(int rows) => Rows.Count >= rows || _noteBytes >= BPlusLeafGrain.MaxNoteBytes;

    /// <summary>Adds a row that a leaf sent in <paramref name="page"/>.</summary>
    internal void Add(string key, in LwwValue<byte[]> row, StateDelta page)
    {
        _treeKind ??= page.TreeKind;
        AddSilence(key, page is { DeletesUnknownUpTo: null, OpenChanges: null });
        AddOpenChanges(key, page.OpenChanges is not { } open ? null : open.TryGetValue(key, out var named) ? named : [], page.OpenChanges is not null, page.OpenChangesPreparedAt?.GetValueOrDefault(key));
        AddOpenReplacements(key, page.OpenReplacements?.GetValueOrDefault(key));
        Add(key, row, page.DeletesUnknownUpTo, page.DeletesUnderRows?.TryGetValue(key, out var delete) == true ? delete : null,
            page.Kinds?.TryGetValue(key, out var kind) == true ? kind : null);
    }

    internal void Add(in LwwEntry entry)
    {
        AddSilence(entry.Key, entry is { OpenChanges: null, OpenChangesPreparedAt: null, DeletedUpTo: null });
        AddOpenChanges(entry.Key, entry.OpenChanges, entry.OpenChanges is not null, entry.OpenChangesPreparedAt);
        AddOpenReplacements(entry.Key, entry.OpenReplacements);
        // With what it says itself: the row may pass a silo that drops what goes beside it.
        Add(entry.Key, entry.ToLwwValue() with { VectorClock = entry.VectorClock }, entry.DeletedUpTo is null ? null : default(HybridLogicalClock),
            entry.DeletedUpTo is { } delete && delete != default ? delete : null, entry.MergeMode);
    }

    /// <summary>
    /// A leaf of v10.6.0 says nothing of its rows. That is passed on, as from a coordinator of v10.6.0: "not known" would mean something else. The rows are listed only beside others,
    /// so that a page of such a leaf costs nothing (<see cref="IsSilent"/>).
    /// </summary>
    private void AddSilence(string key, bool isSilent)
    {
        if (!isSilent && !_anySpeaks)
        {
            _anySpeaks = true;
            foreach (var silent in Rows.Keys)
                List(silent);
        }

        if (!isSilent)
            _silent?.Remove(key);
        else if (_anySpeaks)
            List(key);

        void List(string silent)
        {
            if ((_silent ??= new(StringComparer.Ordinal)).Add(silent))
                _noteBytes += LeafEntryCache.EntryBytes(silent, null);
        }
    }

    private bool IsSilent(string key) => !_anySpeaks || _silent?.Contains(key) == true;

    /// <summary>
    /// Notes the rows that have an open change, and those that do not say. For the others it is enough that one of the batch says it.
    /// As long as no row of the batch says anything, nothing is noted.
    /// </summary>
    private void AddOpenChanges(string key, Guid[]? open, bool says, HybridLogicalClock[]? preparedAt)
    {
        _openChangesPreparedAt?.Remove(key);
        if (!says && !_saysWhatIsOpen)
            return;
        if (!_saysWhatIsOpen)
        {
            _saysWhatIsOpen = true;
            foreach (var silent in Rows.Keys)
                (_openChanges ??= new(StringComparer.Ordinal))[silent] = null;
        }

        if (open is { Length: 0 })
        {
            _openChanges?.Remove(key);
            return;
        }

        (_openChanges ??= new(StringComparer.Ordinal))[key] = open;
        if (open is not null)
            _noteBytes += LeafEntryCache.EntryBytes(key, null) + open.Length * 16;
        if (open is null || preparedAt is not { Length: > 0 })
            return;
        (_openChangesPreparedAt ??= new(StringComparer.Ordinal))[key] = preparedAt;
        _noteBytes += LeafEntryCache.EntryBytes(key, null) + preparedAt.Length * 16;
    }

    private void AddOpenReplacements(string key, State.BatchOpenElsewhere[]? open)
    {
        _openReplacements?.Remove(key);
        if (open is not { Length: > 0 })
            return;
        (_openReplacements ??= new(StringComparer.Ordinal))[key] = open;
        foreach (var one in open)
            _noteBytes += LeafEntryCache.EntryBytes(key, null) + 96 + (one.Under?.Value?.Length ?? 0) + (one.Added?.Value?.Length ?? 0);
    }

    private void Add(string key, in LwwValue<byte[]> row, HybridLogicalClock? unknownUpTo, HybridLogicalClock? delete, LatticeMergeMode? kind)
    {
        Rows[key] = row;
        if (row.IsTombstone)
            return;

        // A leaf of v10.6.0 says nothing, and then its row is named as silent. That must not hide what is known of the others.
        if (!IsSilent(key) && (unknownUpTo is not { } said || row.Timestamp <= said) && row.Timestamp > _deletesUnknownUpTo)
            _deletesUnknownUpTo = row.Timestamp;
        if (delete is { } under)
        {
            (_deletes ??= new(StringComparer.Ordinal))[key] = under;
            _noteBytes += LeafEntryCache.EntryBytes(key, null) + BPlusLeafGrain.DeleteNoteBytes;
        }

        if (kind is { } told)
        {
            (_kinds ??= new(StringComparer.Ordinal))[key] = told;
            _noteBytes += LeafEntryCache.EntryBytes(key, null) + BPlusLeafGrain.KindNoteBytes;
        }
    }

    /// <summary>One row by itself.</summary>
    internal static Task SendAsync(LwwEntry entry, Func<Dictionary<string, LwwValue<byte[]>>, Task> merge)
    {
        var batch = new CopyBatch(1);
        batch.Add(entry);
        return batch.SendLastAsync(merge);
    }

    /// <summary>
    /// Sends <paramref name="entries"/> in calls of at most <paramref name="rows"/> rows, a key only once in each. Rows
    /// whose leaf says nothing, such as the value of a batch that a leaf has not applied yet, go by themselves:
    /// beside them the others would count as unknown too.
    /// </summary>
    internal static async Task SendAsync(IReadOnlyCollection<LwwEntry> entries, int rows, Func<Dictionary<string, LwwValue<byte[]>>, Task> merge)
    {
        var batch = new CopyBatch(Math.Min(entries.Count, rows));
        var saysNothing = false;
        foreach (var entry in entries.OrderBy(SaysNothing))
        {
            var switches = SaysNothing(entry) && !saysNothing;
            saysNothing |= switches;
            if (batch.Rows.Count > 0 && (switches || batch.IsFull(rows) || batch.Rows.ContainsKey(entry.Key)))
                await batch.SendAsync(merge);
            batch.Add(entry);
        }

        if (batch.Rows.Count > 0)
            await batch.SendLastAsync(merge);

        static bool SaysNothing(LwwEntry entry) => entry.DeletedUpTo is null && !entry.IsTombstone;
    }

    /// <summary>
    /// Sends the rows with their notes, and is empty then. Orleans copies the arguments of a call before it leaves, also
    /// within a silo, so the collection is used again. If the call fails, it keeps its rows.
    /// </summary>
    internal async Task SendAsync(Func<Dictionary<string, LwwValue<byte[]>>, Task> merge)
    {
        await SendLastAsync(merge);
        Rows.Clear();
        (_deletes, _kinds, _treeKind, _deletesUnknownUpTo, _openChanges, _openChangesPreparedAt, _openReplacements, _saysWhatIsOpen, _silent, _anySpeaks, _noteBytes) = (null, null, null, default, null, null, null, false, null, false, 0);
    }

    /// <summary>Sends the rows with their notes, and leaves it as it is.</summary>
    private Task SendLastAsync(Func<Dictionary<string, LwwValue<byte[]>>, Task> merge) =>
        !_anySpeaks && _kinds is null && _treeKind is null ? SayNothingAsync(merge) : RunAsync(() => merge(Rows), new(_deletes, _deletesUnknownUpTo, _kinds, _treeKind, OpenChanges: _saysWhatIsOpen ? _openChanges ?? [] : null,
            Silent: !_anySpeaks ? [.. Rows.Keys] : _silent is { Count: > 0 } ? _silent : null, OpenChangesPreparedAt: _openChangesPreparedAt is { Count: > 0 } ? _openChangesPreparedAt : null,
            OpenReplacements: _openReplacements is { Count: > 0 } ? _openReplacements : null));

    /// <summary>
    /// Not even that nothing is known (<see cref="SayNotKnown"/>), if a caller has said that for all its rows. What is held of another call does not matter: the shard root that gets this one
    /// holds nothing then (<see cref="HoldNotes"/>).
    /// </summary>
    private async Task SayNothingAsync(Func<Dictionary<string, LwwValue<byte[]>>, Task> merge)
    {
        var before = RequestContext.Get(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey);
        Set(default);
        try
        {
            await merge(Rows);
        }
        finally
        {
            Set(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey, before);
        }
    }

    private static readonly AsyncLocal<SplitTransferScope.Notes> Held = new();

    /// <summary>
    /// Keeps the notes of the merge call a shard root is in for its leaves, and takes them out of the context: the
    /// calls that route the rows need not carry them.
    /// </summary>
    internal static void HoldNotes()
    {
        var notes = TakeNotes();
        if (notes.DeletesUnknownUpTo is not null || Held.Value.DeletesUnknownUpTo is not null)
            Held.Value = notes;
    }

    /// <summary>What is held for <paramref name="rows"/>, or nothing.</summary>
    internal static SplitTransferScope.Notes NotesFor(Dictionary<string, LwwValue<byte[]>> rows) =>
        Held.Value is { DeletesUnknownUpTo: not null } held ? held.For(rows) : default;

    /// <summary>Runs <paramref name="call"/>, a merge of copied rows, with what is known of them. Nothing is set if nothing was said.</summary>
    internal static async Task RunAsync(Func<Task> call, SplitTransferScope.Notes notes)
    {
        if (notes.DeletesUnknownUpTo is null)
        {
            await call();
            return;
        }

        var before = RequestContext.Get(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey);
        Set(notes);
        try
        {
            await call();
        }
        finally
        {
            Set(default);
            Set(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey, before);
        }
    }

    internal static async Task<T> RunAsync<T>(Func<Task<T>> call, SplitTransferScope.Notes notes)
    {
        if (notes.DeletesUnknownUpTo is null)
            return await call();

        var before = RequestContext.Get(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey);
        Set(notes);
        try
        {
            return await call();
        }
        finally
        {
            Set(default);
            Set(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey, before);
        }
    }

    private static readonly HybridLogicalClock Always = new() { WallClockTicks = long.MaxValue, Counter = int.MaxValue };

    /// <summary>Until it is disposed, a merge says of its rows that nothing is known of the deletes under them, if its sender says nothing better. <see langword="null"/> if something is said already.</summary>
    internal static IDisposable? SayNotKnown()
    {
        if (RequestContext.Get(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey) is not null)
            return null;
        Set(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey, Always);
        return new NotKnown();
    }

    private sealed class NotKnown : IDisposable
    {
        public void Dispose() => Set(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey, null);
    }

    /// <summary>
    /// Takes the notes out of the context, so that the calls the leaf makes itself do not carry them. Those of a
    /// sender that says nothing have no <see cref="SplitTransferScope.Notes.DeletesUnknownUpTo"/>.
    /// </summary>
    internal static SplitTransferScope.Notes TakeNotes()
    {
        if (RequestContext.Get(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey) is not HybridLogicalClock unknownUpTo)
            return default;
        var notes = new SplitTransferScope.Notes(
            RequestContext.Get(LatticeEventConstants.CopyDeletesRequestContextKey) as Dictionary<string, HybridLogicalClock>,
            unknownUpTo,
            RequestContext.Get(LatticeEventConstants.CopyKindsRequestContextKey) as Dictionary<string, LatticeMergeMode>,
            RequestContext.Get(LatticeEventConstants.CopyTreeKindRequestContextKey) as LatticeMergeMode?,
            OpenChanges: RequestContext.Get(LatticeEventConstants.CopyOpenChangesRequestContextKey) as Dictionary<string, Guid[]?>,
            OpenChangesPreparedAt: RequestContext.Get(LatticeEventConstants.CopyOpenChangesPreparedAtRequestContextKey) as Dictionary<string, HybridLogicalClock[]>,
            Silent: (RequestContext.Get(LatticeEventConstants.CopySilentRowsRequestContextKey) as string[])?.ToHashSet(StringComparer.Ordinal),
            OpenReplacements: (RequestContext.Get(LatticeEventConstants.CopyOpenReplacementsRequestContextKey) as StateDelta)?.OpenReplacements);
        Set(default);
        return notes;
    }

    private static void Set(SplitTransferScope.Notes notes)
    {
        Set(LatticeEventConstants.CopyDeletesRequestContextKey, notes.DeletesUnderRows);
        Set(LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey, notes.DeletesUnknownUpTo);
        Set(LatticeEventConstants.CopyKindsRequestContextKey, notes.Kinds);
        Set(LatticeEventConstants.CopyTreeKindRequestContextKey, notes.TreeKind);
        Set(LatticeEventConstants.CopyOpenChangesRequestContextKey, notes.OpenChanges);
        Set(LatticeEventConstants.CopyOpenChangesPreparedAtRequestContextKey, notes.OpenChangesPreparedAt);
        Set(LatticeEventConstants.CopySilentRowsRequestContextKey, notes.Silent?.ToArray());
        // In a type that v10.6.0 has. It refuses a whole call with a value of a type that it does not know, and passes over a new member of one that it knows.
        Set(LatticeEventConstants.CopyOpenReplacementsRequestContextKey, notes.OpenReplacements is null ? null : new StateDelta { Entries = [], Version = new(), OpenReplacements = notes.OpenReplacements });
    }

    private static void Set(string key, object? value)
    {
        if (value is null)
            RequestContext.Remove(key);
        else
            RequestContext.Set(key, value);
    }
}
