using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Replication.Grains;

/// <summary>
/// Forced-gap handling (issue #4534). A write-ahead-log trim under the
/// <see cref="LatticeOptions.WalRetention"/> ceiling can remove records this
/// shipper has not delivered to its peer. The shipper used to skip the trimmed
/// prefix silently. When the lost record was a saga prepare whose terminal is
/// still retained, the terminal then reached the peer without it: the receiver
/// committed the saga and drained the other keys while the lost key had no
/// bucket, a torn saga.
/// <para>
/// A shipping read whose first entry is above the requested sequence is that
/// gap (offsets are dense, and only a trim removes them). On finding one, the
/// shipper durably records the tree's current snapshot export epoch in
/// <see cref="ReplicationShipperState.ReseedRequiredEpoch"/>, before it
/// consumes past the gap, and from then on withholds every saga record -
/// prepares, terminals, and terminals it was holding - from the peer, while
/// plain writes keep shipping. Nothing the peer already holds can tear: a
/// staged bucket with no terminal stays invisible. The marker clears once the
/// peer acknowledges a full bootstrap from an export taken after it
/// (<see cref="ReplicationAck.BootstrapEpoch"/> greater than the recorded
/// epoch); the shipper then re-ships every partition from its lowest retained
/// entry, which, with the export's decision rows, delivers every retained
/// saga whole.
/// </para>
/// </summary>
internal sealed partial class ReplicationShipperGrain
{
    /// <summary><see langword="true"/> while the peer must be re-seeded before it may receive saga records.</summary>
    internal bool ReseedRequired => state.State.ReseedRequiredEpoch is not null;

    private static bool IsSagaRecord(in WalRecord record) =>
        record.IsPrepared || record.Op is MutationKind.TxCommit or MutationKind.TxAbort;

    /// <summary>
    /// Takes the peer off the log after a forced gap on <paramref name="partition"/>.
    /// Idempotent while a re-seed is outstanding.
    /// </summary>
    private async Task MarkReseedRequiredAsync(int partition, long requested, long firstRetained)
    {
        if (ReseedRequired)
        {
            return;
        }

        // Durable before the merge consumes past the gap.
        var epoch = await TakePeerOffLogAsync();

        Logger.LogWarning(
            "{Context}: WAL partition {Partition} was trimmed past the unshipped cursor (requested sequence {Requested}, "
            + "first retained {FirstRetained}). Saga records are withheld from the peer until it is re-seeded from a "
            + "snapshot export after epoch {Epoch}.",
            LogContext, partition, requested, firstRetained, epoch);
    }

    /// <summary>
    /// Durably records the re-seed marker at the tree's current export epoch,
    /// dropping every held terminal, tally and staged saga record, and returns
    /// the epoch. From the write on, every saga record is withheld from the peer.
    /// </summary>
    private async Task<long> TakePeerOffLogAsync()
    {
        // The replay hold first, then the marker and the retain point (#4533).
        var epoch = await TakePeerOffLogStateAsync();

        // A held terminal may belong to a saga that lost a prepare in the gap.
        _terminalHolds.Clear();
        _prepareTallies.Clear();
        _prepareTallyOrder.Clear();
        PurgeSagaRecordsFromDrainBuffer();

        await state.WriteStateAsync();
        ReportReseedState();
        return epoch;
    }

    /// <summary>
    /// Takes the replay hold, then records the re-seed marker at the tree's
    /// current export epoch and the per-partition point the rewind must still
    /// find retained, in state, without writing it. Returns the epoch.
    /// When <paramref name="acceptCoveringExport"/> is set (a move of the
    /// peer's lineage, issue #5794), the marker is lowered to just below the
    /// earliest export that still covers the log's retained heads, so the
    /// bootstrap that moved the lineage settles the re-seed it forced.
    /// </summary>
    private async Task<long> TakePeerOffLogStateAsync(bool acceptCoveringExport = false)
    {
        // The replay hold first: every export the re-seed can complete from is
        // taken after the epoch read below, so no saga in flight at it loses its
        // decision while the replay may still read it (#4533).
        await TakeReplayHoldAsync();
        var epoch = await _grainFactory.GetGrain<IReplicationExportEpochGrain>(_treeName).GetAsync();

        // Every saga record withheld from here on sits at or above the durable
        // cursor and is still retained, so keep it from the GC until the rewind
        // re-ships it (#4533).
        var heads = await ReadRetainedHeadsAsync();
        var retain = new long[heads.Length];
        for (var p = 0; p < heads.Length; p++)
        {
            var cursor = state.State.PartitionCursors.TryGetValue(p, out var c) ? Math.Max(0, c) : 0;
            retain[p] = Math.Max(cursor, heads[p]);
        }

        if (acceptCoveringExport)
        {
            var covering = await CoveringMarkerAsync(epoch, heads);
            if (covering < epoch)
            {
                // The rewind must start at or below the covering export's
                // opening heads, so retain from the heads that export covers
                // rather than from a cursor above them; a trim past them fails
                // the clear-time check and falls back to a fresh export.
                epoch = covering;
                retain = heads;
            }
        }

        state.State.ReseedRetainFrom = retain;
        state.State.ReseedRequiredEpoch = epoch;
        // A new re-seed supersedes whatever an earlier one settled.
        state.State.Frontier.SettledReseedLineage = null;
        state.State.ReseedRequiredSinceUtcTicks = _cursorFlushClock.GetUtcNow().UtcTicks;

        // Marked while a silo predates the purge hold: an export it opens
        // cannot settle the re-seed (#4664).
        if (!AllSilosHonourPurgeHolds())
        {
            state.State.ReseedSpansPreHoldSilo = true;
        }

        return epoch;
    }

    /// <summary>
    /// The replay that follows a rewind is exact only if every registry
    /// honoured the replay's purge hold for the whole window from the re-seed
    /// marker to the snapshot of the export that settles it (#4533, #4664). A
    /// registry that predates the hold may purge a decision the export's saga
    /// still needs; the replay filter would then withhold the saga whole and
    /// strand the prepared rows the peer restaged. While the peer is off the
    /// log, a tick that sees such a silo records it durably and defers; the
    /// first tick that sees every silo honour the hold raises the marker to
    /// the tree's current export epoch, so only an export opened after that
    /// point settles the re-seed. Returns <see langword="true"/> when this
    /// tick must not consider an echo.
    /// </summary>
    private async Task<bool> GuardPreHoldWindowAsync()
    {
        if (!ReseedRequired)
        {
            return false;
        }

        if (!AllSilosHonourPurgeHolds())
        {
            LogPurgeHoldUnsupported();
            if (!state.State.ReseedSpansPreHoldSilo)
            {
                state.State.ReseedSpansPreHoldSilo = true;
                await state.WriteStateAsync();
            }

            return true;
        }

        if (!state.State.ReseedSpansPreHoldSilo)
        {
            return false;
        }

        var epoch = await _grainFactory.GetGrain<IReplicationExportEpochGrain>(_treeName).GetAsync();
        if (state.State.ReseedRequiredEpoch is { } marker && epoch > marker)
        {
            state.State.ReseedRequiredEpoch = epoch;
        }

        state.State.ReseedSpansPreHoldSilo = false;
        await state.WriteStateAsync();
        Logger.LogWarning(
            "{Context}: every silo now honours the decision-purge hold. An export drained before then may lack a decision "
            + "an older registry purged, so the peer must be re-seeded from a snapshot export after epoch {Epoch}.",
            LogContext, state.State.ReseedRequiredEpoch);
        return true;
    }

    /// <summary>
    /// The re-seed marker a lineage move needs (issue #5794): one below the
    /// earliest export, contiguous up to <paramref name="current"/> on this
    /// physical log, that opened at or above every retained head in
    /// <paramref name="heads"/>, or <paramref name="current"/> when none does.
    /// Such an export opened under its purge hold before its decision snapshot,
    /// so the rewind to the retained heads re-ships everything it may lack.
    /// While a silo predates the purge hold no export can be trusted that way.
    /// </summary>
    private async Task<long> CoveringMarkerAsync(long current, long[] heads)
    {
        if (current <= 0 || heads.Length == 0 || !AllSilosHonourPurgeHolds())
        {
            return current;
        }

        try
        {
            var earliest = await _grainFactory.GetGrain<IReplicationExportEpochGrain>(_treeName)
                .GetEarliestCoveringEpochAsync(_walTreeId, heads);
            return earliest is { } k && k >= 1 && k <= current ? k - 1 : current;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Logger.LogWarning(ex, "{Context}: reading the export cuts failed; the re-seed waits for a new export.", LogContext);
            return current;
        }
    }

    /// <summary>Each partition's lowest retained sequence (its next sequence when empty).</summary>
    private async Task<long[]> ReadRetainedHeadsAsync()
    {
        return await BoundedFanOut.RunAsync(_partitionCount, BoundedFanOut.DefaultWidth, async p =>
        {
            var grain = _partitionGrainCache[p] ??=
                _grainFactory.GetGrain<IWalShardGrain>($"{_walTreeId}/{p}");
            var head = await grain.ReadShippingAsync(0, 1, CancellationToken.None);
            return head.Entries.Count > 0 ? head.Entries[0].Sequence : head.NextSequence;
        });
    }

    // The highest export epoch the peer echoed this tick, by any ack: a push
    // (serial or pipelined) or a liveness probe.
    private long? _reseedEchoThisTick;

    // The receiver lineage the ack carrying _reseedEchoThisTick reported: the
    // receiver binds the echo to it, so it is the lineage the bootstrap that
    // settles the re-seed installed (#4768).
    private Guid? _reseedEchoLineageThisTick;

    /// <summary>Records the bootstrap epoch an ack echoes, for <see cref="MaybeClearReseedAsync"/>.</summary>
    private void NoteReseedEcho(ReplicationAck ack)
    {
        if (ack.BootstrapEpoch is { } echoed && (_reseedEchoThisTick is not { } seen || echoed > seen))
        {
            _reseedEchoThisTick = echoed;
            _reseedEchoLineageThisTick = ack.ReceiverLineage;
        }
    }

    /// <summary>
    /// Clears the re-seed marker once the peer acknowledged, by any ack this
    /// tick, a bootstrap from an export taken after it, and rewinds every
    /// partition to its lowest retained entry so every retained saga is
    /// delivered whole. Runs at the end of the pump tick, after every batch
    /// has folded its cursors, so no fold raises a rewound partition again.
    /// </summary>
    private async Task MaybeClearReseedAsync()
    {
        var echo = _reseedEchoThisTick;
        var echoLineage = _reseedEchoLineageThisTick;
        _reseedEchoThisTick = null;
        _reseedEchoLineageThisTick = null;

        // Before any echo is considered: an export drained while a silo
        // predated the purge hold never settles the re-seed (#4664).
        if (await GuardPreHoldWindowAsync())
        {
            return;
        }

        if (echo is not { } echoedThisTick)
        {
            return;
        }

        // Once the peer reports lineages, only an echo bound to the lineage its
        // ack reported vouches for the peer's current contents (#4768). An ack
        // that reported none (its frontier was unreachable) waits for the next.
        if (state.State.Frontier.LineageObserved
            && state.State.Frontier.Lineage is { } knownLineage
            && knownLineage != Guid.Empty
            && (echoLineage is not { } boundLineage || boundLineage == Guid.Empty))
        {
            return;
        }

        var ack = new ReplicationAck { Accepted = true, BootstrapEpoch = echoedThisTick };

        // A detached shipper (its peer left the topology) keeps the marker: the
        // GC no longer holds the log for it, so a later trim could pass a
        // prepare it has not read.
        if (state.State.ReseedRequiredEpoch is not { } marker
            || ack.BootstrapEpoch is not { } echoed
            || echoed <= marker
            || state.State.DetachedFromLog)
        {
            return;
        }

        // Hold every partition from offset 0 while the rewind reads each head,
        // so no GC pass on any silo trims between the read and the rewind
        // (issue #4579): the rewound positions are below the published ones.
        HoldPublishedReadPositionsAtZero();
        var heads = await ReadRetainedHeadsAsync();

        // The retention ceiling trimmed records this shipper withheld since it
        // took the peer off the log: the echoed export may predate their saga's
        // decision, so the rewind could not deliver it whole. Wait for an export
        // taken after this point instead.
        if (state.State.ReseedRetainFrom is { } retainFrom)
        {
            for (var p = 0; p < heads.Length; p++)
            {
                if (p < retainFrom.Length && heads[p] > retainFrom[p])
                {
                    var renewed = await TakePeerOffLogStateAsync();
                    await state.WriteStateAsync();
                    PublishDurableReadPositions();
                    ReportReseedState();
                    Logger.LogWarning(
                        "{Context}: WAL partition {Partition} was trimmed past saga records withheld for the re-seed; "
                        + "the peer must be re-seeded again, from a snapshot export after epoch {Epoch}.",
                        LogContext, p, renewed);
                    return;
                }
            }
        }

        for (var p = 0; p < _partitionCount; p++)
        {
            var lowest = heads[p];
            if (!state.State.PartitionCursors.TryGetValue(p, out var cursor) || cursor > lowest)
            {
                state.State.PartitionCursors[p] = lowest;
            }
        }

        // Every rewound position is at or below its partition's lowest retained
        // entry, so publishing it before the write releases nothing retained.
        PublishDurableReadPositions();
        Array.Clear(_ackedNext);
        state.State.ReseedRequiredEpoch = null;
        state.State.ReseedRetainFrom = null;
        state.State.ReseedSpansPreHoldSilo = false;
        // Re-shipping from the lowest retained entry is a replay whose
        // snapshot carries any saga it withholds (#4533).
        await BeginReplayFilterAsync(_partitionCount, carried: true);
        state.State.ReseedRequiredSinceUtcTicks = 0;
        // Durable, not per tick: the ack reporting the settling bootstrap's own
        // lineage can land in a later tick, or after a reactivation (#6538).
        state.State.Frontier.SettledReseedLineage = echoLineage is { } settled && settled != Guid.Empty ? settled : null;
        // The re-seed settled what the applied low watermark was clamped on (#4586).
        await OnReseedRewoundForFrontierAsync(echoed);
        await state.WriteStateAsync();
        ReportReseedState();

        // Every rewound position is past whatever a trim removed, so the
        // decision-purge hold a forced trim recorded is now covered.
        await MaybeReleasePurgeHoldAsync(force: true);

        Logger.LogInformation(
            "{Context}: the peer completed a bootstrap from export epoch {Echoed} (marker {Marker}); saga records "
            + "resume and every partition re-ships from its lowest retained entry.",
            LogContext, echoed, marker);
    }

    /// <summary>
    /// Publishes the re-seed state to the peer-status read path, where a peer
    /// awaiting a re-seed classifies as stalled.
    /// </summary>
    private void ReportReseedState() =>
        _peerStats.RecordReseedRequired(
            _treeName,
            _peerClusterId,
            ReseedRequired ? new DateTimeOffset(state.State.ReseedRequiredSinceUtcTicks, TimeSpan.Zero) : null);

    /// <summary>Removes every saga record staged in the current batch.</summary>
    private void PurgeSagaRecordsFromDrainBuffer()
    {
        var write = 0;
        for (var read = 0; read < _drainBuffer.Count; read++)
        {
            var record = _drainBuffer[read];
            if (IsSagaRecord(in record))
            {
                _drainEncodedByteCount -= _drainEncodedSegments[read].Count;
                continue;
            }

            _drainBuffer[write] = record;
            _drainEncodedSegments[write] = _drainEncodedSegments[read];
            write++;
        }

        _drainBuffer.RemoveRange(write, _drainBuffer.Count - write);
        _drainEncodedSegments.RemoveRange(write, _drainEncodedSegments.Count - write);
    }
}
