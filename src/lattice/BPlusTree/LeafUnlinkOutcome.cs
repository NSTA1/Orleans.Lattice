namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Why a predecessor accepted or refused to unlink its successor
/// (<c>IBPlusLeafGrain.TryUnlinkSuccessorAsync</c>).
/// <para>
/// This replaced a <see langword="bool"/>, and the reason is issue #2160's
/// reopen. Four genuinely different conditions decline that call, and the
/// caller could not tell them apart, so every one of them was reported by a
/// single log line that named only the first: <em>"its predecessor no longer
/// points at it, so a split landed underneath the reclaim"</em>. For two of
/// the three that sentence is simply untrue.
/// </para>
/// <para>
/// <b>The cost of that was not cosmetic.</b> A production audit of a tree
/// accumulating orphaned leaves searched 13 MB of container logs for that line,
/// found zero occurrences, and concluded from its absence that the split guard
/// was never firing - when the line is emitted at Debug, which a deployed
/// container does not enable, and would have been the wrong line in any case.
/// A diagnostic that collapses distinct causes into one message does not merely
/// fail to help; it supports a confident wrong inference, which is worse than
/// silence.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.LeafUnlinkOutcome)]
internal enum LeafUnlinkOutcome
{
    /// <summary>
    /// The successor was unlinked and its range absorbed, in one persist.
    /// </summary>
    Unlinked = 0,

    /// <summary>
    /// This leaf no longer points at the successor the caller named, so a
    /// division landed between the two AFTER the caller built its plan. The
    /// compare half of the compare-and-swap.
    /// </summary>
    DeclinedPredecessorMoved = 1,

    /// <summary>
    /// This leaf has a division that has not ended, or whose new leaf is not
    /// linked into its parent yet. The opposite ordering to
    /// <see cref="DeclinedPredecessorMoved"/>, and invisible to it: the pointer
    /// comparison agrees. The successor is the division's new leaf (issue #2160),
    /// or the leaf the division still has to link back to it (issue #7100).
    /// </summary>
    DeclinedSplitInFlight = 2,

    /// <summary>
    /// This leaf carries a moved-away seal, so widening it onto the vacated
    /// range would make it the legitimate owner of keys its own read gate
    /// refuses to serve. A question about the PREDECESSOR rather than about the
    /// successor. See issue #2143 and <c>HasWidenBlockingState</c>. Returned only
    /// when the call would actually widen this leaf: an unlink that keeps this
    /// leaf's own high bound, as an orphaned-leaf unsplice does, is not declined
    /// for a seal (#5550).
    /// </summary>
    DeclinedWidenSealed = 3,

    /// <summary>
    /// This leaf still owes completion of an earlier successor reclaim, so a
    /// second unlink must wait rather than overwrite its durable recovery marker.
    /// </summary>
    DeclinedReclaimPending = 4,
}
