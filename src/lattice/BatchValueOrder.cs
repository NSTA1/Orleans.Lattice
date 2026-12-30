namespace Orleans.Lattice;

/// <summary>
/// By which order a whole value that an atomic batch writes replaces the CRDT changes that other batches make to its key.
/// The prepare says it (<see cref="WalRecord.ValueOrder"/>), because the answer of the tree can change while the
/// log is kept.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.BatchValueOrder)]
internal enum BatchValueOrder : byte
{
    /// <summary>
    /// The value replaces every change with an older prepare, whichever batch ended first: as v10.6.0 does in a tree that
    /// declares no CRDT kind.
    /// </summary>
    ByPrepares = 1,

    /// <summary>The value replaces the changes that ended before it did. One that ends later is added to it.</summary>
    ByEnds = 2,
}
