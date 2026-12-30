namespace Orleans.Lattice;

/// <summary>
/// The answer that a leaf and a fold give for a batch's value. Both ask here, so that they cannot differ.
/// </summary>
internal static class BatchValueOrders
{
    /// <summary>
    /// The order a value counts by: the one its prepare says, or else the one of a tree that declares
    /// <paramref name="declared"/>. A prepare of v10.6.0 says none, nor does one in a tree that declares a CRDT kind.
    /// </summary>
    public static BatchValueOrder Of(BatchValueOrder? said, LatticeMergeMode? declared) =>
        Known(said) ?? (IsCrdt(declared) ? BatchValueOrder.ByEnds : BatchValueOrder.ByPrepares);

    /// <summary>
    /// What a new prepare says. v10.6.0 passes over it and does the same in such a tree, so no silo and no peer has to be
    /// asked first. In a tree that declares a CRDT kind it would do something else, so nothing is said there.
    /// </summary>
    public static BatchValueOrder? ToSay(LatticeMergeMode? declared) => IsCrdt(declared) ? null : BatchValueOrder.ByPrepares;

    /// <summary>A value of a later build, or of a peer, that this one does not know says nothing.</summary>
    public static BatchValueOrder? Known(BatchValueOrder? said) => said is BatchValueOrder.ByPrepares or BatchValueOrder.ByEnds ? said : null;

    private static bool IsCrdt(LatticeMergeMode? declared) => declared is { } kind && kind != LatticeMergeMode.LwwRegister;
}
