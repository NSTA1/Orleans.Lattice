namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// What a leaf says of a row beside its value: the parts are the properties of <see cref="LwwEntry"/> with the same names.
/// </summary>
/// <remarks>
/// Orleans writes two bytes for each field of a row, also for an empty one, and an object that comes again in a call only as a reference.
/// So the parts are one field of the row, and all rows that say the same and name no batch and no delete share one object.
/// </remarks>
[GenerateSerializer]
[Alias(TypeAliases.LwwEntryNotes)]
[Immutable]
internal sealed record LwwEntryNotes
{
    /// <summary>One for each way to leave a part out: not said, or said to be none. The first says nothing at all, which is no object.</summary>
    private static readonly LwwEntryNotes?[] Shared = [.. Enumerable.Range(0, 8).Select(static said => said == 0 ? null : new LwwEntryNotes
    {
        DeletedUpTo = (said & 1) == 0 ? null : default(HybridLogicalClock),
        OpenChanges = (said & 2) == 0 ? null : [],
        OpenChangesPreparedAt = (said & 4) == 0 ? null : [],
    })];

    /// <inheritdoc cref="LwwEntry.DeletedUpTo"/>
    [Id(0)] public HybridLogicalClock? DeletedUpTo { get; private init; }

    /// <inheritdoc cref="LwwEntry.OpenChanges"/>
    [Id(1)] public Guid[]? OpenChanges { get; private init; }

    /// <inheritdoc cref="LwwEntry.OpenChangesPreparedAt"/>
    [Id(2)] public HybridLogicalClock[]? OpenChangesPreparedAt { get; private init; }

    /// <inheritdoc cref="LwwEntry.OpenReplacements"/>
    [Id(3)] public State.BatchOpenElsewhere[]? OpenReplacements { get; private init; }

    /// <summary>The notes with these parts, or <see langword="null"/> if they say nothing.</summary>
    internal static LwwEntryNotes? Of(
        HybridLogicalClock? deletedUpTo, Guid[]? openChanges, HybridLogicalClock[]? openChangesPreparedAt, State.BatchOpenElsewhere[]? openReplacements)
    {
        if (openReplacements is null && openChanges is null or { Length: 0 } && openChangesPreparedAt is null or { Length: 0 } && !(deletedUpTo > default(HybridLogicalClock)))
            return Shared[(deletedUpTo is null ? 0 : 1) | (openChanges is null ? 0 : 2) | (openChangesPreparedAt is null ? 0 : 4)];
        return new()
        {
            DeletedUpTo = deletedUpTo,
            OpenChanges = openChanges,
            OpenChangesPreparedAt = openChangesPreparedAt,
            OpenReplacements = openReplacements,
        };
    }
}
