using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A key can leave this shard and come back as a copy (issue #7079). A leaf that opens in between passes
/// over its own old records of the key, a delete among them, and storage does not even send them. Where
/// the checkpoint could not follow, because an append below was still open or an unfinished batch could
/// not be recorded, the leaf reads that stretch again. By then the key is its own, and an old change of a
/// counter would be added to the copy.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>Per partition, how far this activation has read, the map the pass that came so far judged by, and the leaf's time before it asked for that.</summary>
    private (long Through, ShardMap Map, HybridLogicalClock From)?[]? _passes;

    private void NotePass(int partition, int partitionCount, long through, ShardMap? map, HybridLogicalClock from)
    {
        if (map is null)
            return;
        if (_passes?.Length != partitionCount)
            _passes = new (long, ShardMap, HybridLogicalClock)?[partitionCount];
        // A later pass that ends lower, at an append still open, has not judged what lies above it.
        if (_passes[partition] is not { } last || through >= last.Through)
            _passes[partition] = (through, map, from);
        // So that every later change of the leaf is stamped above it, also if the silo's clock is set back.
        if (through > GetCurrentCheckpointForPartition(partition))
            AdvanceProjectionClock(from);
    }

    /// <summary>
    /// Call as a shard move's first copy of <paramref name="key"/> arrives. If the leaf passed over its own
    /// records of the key and will read them again, they are older than the copy: it contains them, or they
    /// were deleted before it was made. So a delete is noted under the row, which a snapshot keeps.
    /// </summary>
    /// <remarks>
    /// While a change is being logged here, the stamp is not above the leaf's time before that pass. The shard
    /// refused every change of the key then, so that one is newer, and counts even if the copy is newer still.
    /// Otherwise it is the copy's: the old records may be stamped by a clock that was ahead of this leaf's, and
    /// a change that follows names the delete. A tree that declares its kind of value needs none of this: it
    /// refuses a caller's delete.
    /// </remarks>
    private void NoteWhatWasPassedOver(string key, HybridLogicalClock copied)
    {
        if (_passes is not { } passes || IsCrdtTree)
            return;
        var partition = WalPartitionHash.Compute(key, passes.Length);
        if (passes[partition] is not { } pass || pass.Through <= GetCurrentCheckpointForPartition(partition))
            return;

        var own = new LatticeMutation { Kind = MutationKind.Set, Key = key, ShardIndex = LogsAsShard };
        if (!IsShardOwnedDuringReplay(own, state.State.ShardIndex, pass.Map))
        {
            // The merge itself is one of them.
            var changesUnderWay = _mutationsInFlight > 1;
            NoteDeleteUnder(key, changesUnderWay && pass.From < copied ? pass.From : copied);
        }
    }
}
