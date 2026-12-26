using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Replication.Grains;

/// <summary>
/// Deletes from before a tree was declared as a CRDT (issue #7026). A declared tree refuses them, so a peer
/// has no order for them: it gives every change a stamp of its own, and an old delete loses to the change it
/// had removed. Such a peer gets that time as a snapshot, which holds what is left, and the log from there on.
/// </summary>
internal sealed partial class ReplicationShipperGrain
{
    /// <summary>Whether this activation has looked at a log from which its peer has had nothing yet.</summary>
    private bool _olderDeletesLookedFor;

    private bool IsCrdtTree => _replicationContext?.ResolveMergeMode(_treeName) is { } mode && mode != LatticeMergeMode.LwwRegister;

    /// <summary>
    /// Before the first record goes to a new peer: starts it from a snapshot if the log of a CRDT tree holds a
    /// delete, or can have held one. A tree in which nothing was deleted is shipped from its log, as any other.
    /// </summary>
    private async Task StartNewPeerAfterOlderDeletesAsync(int partitions, int pageSize, CancellationToken cancellationToken)
    {
        if (_olderDeletesLookedFor)
            return;

        if (state.State is { PartitionCursors.Count: 0, SourceLineageBoundary.Count: 0, ReplayFilterHorizon: null, ReseedRequiredEpoch: null }
            && state.State.Cursor == HybridLogicalClock.Zero
            && IsCrdtTree)
        {
            if (!await HasOlderDeletesAsync(partitions, pageSize, cancellationToken))
            {
                // Stored, so that the log is not searched again while the peer cannot be reached. No cursor means 0 too.
                for (var p = 0; p < partitions; p++)
                    state.State.PartitionCursors[p] = 0;
                await state.WriteStateAsync();
                _olderDeletesLookedFor = true;
                return;
            }

            var epoch = await ShipOnlyWhatComesNextAsync(partitions);
            Logger.LogInformation(
                "{Context}: the tree is replicated as a CRDT, and its log goes back to deletes from before that, which a "
                + "peer cannot apply. The new peer gets what is there now as a snapshot, from an export after epoch {Epoch}.",
                LogContext, epoch);
        }

        _olderDeletesLookedFor = true;
    }

    /// <summary>
    /// Whether the log has, or can have had, a record of something deleted. No time limit cuts the search. A grain
    /// that moves in the middle begins again, up to where the log ends then: 400,000 records took 4 s in memory.
    /// </summary>
    private async Task<bool> HasOlderDeletesAsync(int partitions, int pageSize, CancellationToken cancellationToken)
    {
        for (var p = 0; p < partitions; p++)
        {
            var log = _grainFactory.GetGrain<IWalShardGrain>($"{_walTreeId}/{p}");
            // What comes while this reads is from after the tree was declared.
            var next = await log.GetNextSequenceAsync(cancellationToken);
            for (var from = 0L; from < next;)
            {
                var page = await log.ReadShippingAsync(from, pageSize, cancellationToken);

                // What was trimmed can have been a delete of something that is still there in another partition.
                if (from == 0 && (page.Entries.Count > 0 ? page.Entries[0].Sequence : page.NextSequence) > 0)
                    return true;
                if (page.Entries.Count == 0)
                    break;

                foreach (var entry in page.Entries)
                {
                    var record = _walRecordEncoder.Decode(entry.EncodedPayload, _treeName);
                    if (record.IsTombstone || record.Op is MutationKind.Delete or MutationKind.DeleteRange or MutationKind.Tombstone)
                        return true;
                }

                from = page.Entries[^1].Sequence + 1;
            }
        }

        return false;
    }
}
