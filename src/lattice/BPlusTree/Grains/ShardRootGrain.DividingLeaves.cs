using System.Diagnostics;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// How a scan treats leaves that divide while it runs (#6966). A dividing leaf answers for
/// its whole declared range, the half it is moving included, so a walk then meets its new
/// sibling as well.
/// </summary>
/// <remarks>
/// Rows only ever move to the right. A forward walk therefore misses none: it reads the old
/// leaf first, and drops what the sibling repeats. A reverse walk can meet the sibling first,
/// by the old successor's back pointer and while rows are still arriving, so it checks each
/// leaf it reached that way against the leaf to its left before it relies on the answer.
/// </remarks>
internal sealed partial class ShardRootGrain
{
    /// <summary>One leaf a reverse walk has read, and where the page stood before it.</summary>
    private sealed record ReverseStep(
        GrainId Leaf, int RowsBefore, ScanChainCursor ChainBefore, long ReadStarted, ReverseStep? Right);

    /// <summary>
    /// The leaf an unbounded reverse walk starts at. The rightmost leaf in the routing tables
    /// can have divided without its parent linking the new sibling yet, so the walk starts at
    /// the end of the chain.
    /// </summary>
    private async Task<GrainId> FollowToChainEndAsync(GrainId leafId)
    {
        for (var hops = 0; hops < MaxTreeDescentLevels; hops++)
        {
            var link = await ResolveLeafGrain(leafId).GetKeyRangeAndNextSiblingAsync();

            // No high bound: the leaf answers to the end of the key space, dividing or not.
            if (link.KeyRange.HighKeyExclusive is null || link.NextSibling is not { } next)
            {
                break;
            }

            leafId = next;
        }

        return leafId;
    }

    /// <summary>
    /// Where a reverse walk has to go on from instead of <paramref name="step"/>, given the
    /// link of the leaf it has just read as that step; <see langword="null"/> when what it
    /// has read so far is complete. Takes back the rows that may not be.
    /// </summary>
    private static (GrainId Leaf, ReverseStep? Right)? ReviseReverseWalk<TRow>(
        List<TRow> rows, ref ScanChainCursor chain, ref ReverseStep step, LeafPrevChainLink link)
    {
        if (step.Right is not { } right || !link.DividedSince(right.ReadStarted))
        {
            return null;
        }

        var sibling = link.DividedInto!.Value;
        if (sibling == right.Leaf)
        {
            // The leaf to the right was read while rows were still moving to it.
            rows.RemoveRange(right.RowsBefore, rows.Count - right.RowsBefore);
            chain = right.ChainBefore;
            right = right.Right;
            step = step with { RowsBefore = rows.Count, ChainBefore = chain, Right = right };
        }

        // Still dividing: this leaf's answer covers the sibling. Otherwise the sibling is
        // complete by now and comes first.
        return link.Dividing ? null : (sibling, right);
    }

    /// <summary>
    /// Whether a page may end on the leaf of <paramref name="step"/>, which was reached by a
    /// back pointer: <see langword="null"/> when it may, else the leaf to read instead, because
    /// the leaf to its left was still moving rows to it.
    /// </summary>
    private async Task<GrainId?> FindIncompleteReverseEndAsync(ReverseStep step, GrainId? previous)
    {
        if (previous is not { } left)
        {
            return null;
        }

        LeafPrevChainLink link;
        try
        {
            link = await grainFactory.GetGrain<IBPlusLeafGrain>(left).GetKeyRangeAndPrevSiblingAsync();
        }
        catch (LeafStateRowLostException)
        {
            // It is not dividing: it has no state to divide. The page ends here, and the
            // next one starts at that leaf and meets the fault.
            return null;
        }

        if (link.DividedInto != step.Leaf || !link.DividedSince(step.ReadStarted))
        {
            return null;
        }

        return link.Dividing ? left : step.Leaf;
    }

    /// <summary>
    /// Reports a leaf that regressed a forward walk, unless the leaf before it,
    /// <paramref name="previous"/>, divided into it since the walk began to read that leaf.
    /// </summary>
    private async ValueTask ReportScanChainRegressionAsync(
        ScanPageWalk scan, (GrainId Leaf, long ReadStarted)? previous, GrainId leafId, string? watermark)
    {
        if (previous is { } left)
        {
            try
            {
                var link = await grainFactory.GetGrain<IBPlusLeafGrain>(left.Leaf).GetKeyRangeAndPrevSiblingAsync();
                if (link.DividedInto == leafId && link.DividedSince(left.ReadStarted))
                {
                    return;
                }
            }
            catch (LeafStateRowLostException)
            {
            }
        }

        WarnScanChainRegression(scan, leafId, watermark);
    }
}
