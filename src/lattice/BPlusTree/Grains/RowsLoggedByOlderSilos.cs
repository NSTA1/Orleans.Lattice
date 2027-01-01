namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What a silo of v10.6.0 logs when a batch ends in a tree that declares a counter, set or map and brings a change that the leaf had not staged, or had added already (issue #7131).
/// </summary>
/// <remarks>
/// It is the leaf's whole row with the change in it. So it takes the place of an older row, which a snapshot can have from before a delete. But it is no plain value: the changes of batches that are
/// still open have not been replaced. The record names the kind as <see cref="LatticeMutation.Mode"/> alone, and this version always names it as <see cref="LatticeMutation.JoinedAs"/> too. That is told
/// from the record and not where the log is read: during a rolling upgrade a silo of v10.6.0 can read it for a leaf of this version.
/// </remarks>
internal static class RowsLoggedByOlderSilos
{
    /// <summary>Not a row that a division hands on: that one is joined with what the new leaf reads.</summary>
    internal static bool Is(in LatticeMutation record) =>
        record is { Kind: MutationKind.Set, IsBackstop: true, IsMigrated: false, IsPrepared: false, IsTombstone: false, Delta: null, JoinedAs: null, Mode: not LatticeMergeMode.LwwRegister };

    /// <summary>The same record as this version logs it.</summary>
    internal static LatticeMutation AsLoggedNow(in LatticeMutation record) => record with { JoinedAs = record.Mode };
}
