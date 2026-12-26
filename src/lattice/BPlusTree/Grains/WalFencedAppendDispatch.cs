using System.Runtime.CompilerServices;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The stamped dispatch of a fenced WAL append (epic #5605), called by
/// <see cref="WalCommitLogWriter"/> from inside its outbound shard-RPC dispatch
/// sites when the append carries a leaf fence. It asks the fence for a stamp,
/// calls the stamped shard method, and handles every fence outcome:
/// </summary>
/// <remarks>
/// <list type="bullet">
///   <item><description><b>Gate closed:</b> the existing, unstamped method, then the
///   leaf's self-report of its own unstamped append.</description></item>
///   <item><description><b>Unloaded entry:</b> the partition restarted or moved since
///   the claim; the fence re-presents its claim, which loads the entry, and the append
///   is retried. Nothing was allocated. After <see cref="MaxUnloadedRetries"/> such
///   rejections the fence closes its view of the gate for a backoff and the append goes
///   unstamped: that is not a supersession, so the activation does not deactivate.</description></item>
///   <item><description><b>Stale:</b> the activation was superseded; the fence stops
///   it and the append fails with a superseded-activation <see cref="LeafRetiredException"/>, which the
///   seam that called the leaf retries against the live activation.</description></item>
///   <item><description><b>Method unknown:</b> the partition is hosted by a silo
///   running an older build that joined before this silo's gate observed it; only on
///   that definite failure is the append re-issued unstamped, and the fence closes its
///   view of the gate. Any other failure, above all a timeout, may have been allocated,
///   so it propagates unchanged.</description></item>
/// </list>
/// <para>
/// <b>Why <c>ConfigureAwait(false)</c>.</b> Every await here is part of the outbound
/// shard-RPC dispatch that the writer's wedge-attribution sites await with
/// <c>ConfigureAwait(false)</c>, so its continuations must not be queued back onto a
/// possibly-wedged caller grain context either. The fence's mutable state is guarded
/// by its own lock, not by the grain turn.
/// </para>
/// </remarks>
internal static class WalFencedAppendDispatch
{
    /// <summary>How many times an append re-presents a claim after an unloaded-entry rejection.</summary>
    internal const int MaxUnloadedRetries = 8;

    /// <summary>Appends one entry through <paramref name="fence"/>.</summary>
    /// <param name="grain">The partition's WAL shard.</param>
    /// <param name="entry">The record to append.</param>
    /// <param name="batched">Use the interleaving batched overloads, as the writer's point path does.</param>
    /// <param name="partition">The partition index.</param>
    /// <param name="fence">The leaf activation's fence.</param>
    /// <param name="routing">The shard-level generation the write was admitted under, or <see cref="WalRoutingStamp.None"/>.</param>
    /// <param name="waitForDeadline">
    /// Also abandon each shard call when <paramref name="cancellationToken"/> fires,
    /// whether or not the callee honours it, exactly as the writer's bounded
    /// dispatch does for an unfenced append.
    /// </param>
    /// <param name="cancellationToken">The dispatch's cancellation, or its deadline.</param>
    /// <remarks>
    /// Built on the pooling builder, so a fenced append whose stamp is already
    /// claimed allocates no state machine of its own (the note's cost bound).
    /// </remarks>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal static async ValueTask<long> AppendPointAsync(
        IWalShardGrain grain,
        WalRecord entry,
        bool batched,
        int partition,
        ILeafAppendFence fence,
        WalRoutingStamp routing,
        bool waitForDeadline,
        CancellationToken cancellationToken)
    {
        // #5837, rule D: every append is counted for the donor's drain, and each landed
        // offset noted, before the ticket ends.
        var ticket = fence.BeginAppend(in routing);
        try
        {
            for (var attempt = 0; ; attempt++)
            {
                var leafStamp = await fence.StampForAsync(grain, partition, cancellationToken).ConfigureAwait(false);
                if (leafStamp is { IsPreArm: true } && !routing.IsSet)
                {
                    // #5833, revision 2, C4: a write with no routing generation is never pre-arm;
                    // it goes unstamped and raises the shared watermark.
                    leafStamp = null;
                    CountUnstampedExit("pre-arm-unrouted");
                }
                else if (leafStamp is null)
                {
                    CountUnstampedExit("no-leaf-stamp");
                }
                else if (routing.ForcesUnstamped)
                {
                    CountUnstampedExit("forced-unstamped");
                }

                if (leafStamp is not null && !routing.ForcesUnstamped && fence.OnAdmitted(routing.AdmissionMark) is { } admittedBeforeClose)
                {
                    // #5664 (a): admitted before a hand-off close this activation has since
                    // made; never appended under the raised epoch.
                    throw admittedBeforeClose;
                }

                if (leafStamp is null || routing.ForcesUnstamped)
                {
                    long offset;
                    if (batched)
                    {
                        var offsets = await Bound(grain.AppendBatchAsync(new[] { entry }, cancellationToken), waitForDeadline, cancellationToken).ConfigureAwait(false);
                        offset = offsets[0];
                    }
                    else
                    {
                        offset = await Bound(grain.AppendAsync(entry, cancellationToken), waitForDeadline, cancellationToken).ConfigureAwait(false);
                    }

                    fence.OnUnstampedAppended(partition, offset);
                    fence.NoteOwnAppend(partition, in entry, offset);
                    return offset;
                }

                WalAppendStamp? stamp = routing.Apply(leafStamp.Value);
                WalAppendFenceOutcome outcome;
                long admitted;
                long watermark;
                try
                {
                    if (batched)
                    {
                        var result = await Bound(grain.AppendBatchStampedAsync(new[] { entry }, stamp.Value, cancellationToken), waitForDeadline, cancellationToken).ConfigureAwait(false);
                        outcome = result.Outcome;
                        admitted = result.Offsets.Length == 0 ? WalStampedBatchResult.Rejected : result.Offsets[0];
                        watermark = result.UnstampedWatermark;
                    }
                    else
                    {
                        var result = await Bound(grain.AppendStampedAsync(entry, stamp.Value, cancellationToken), waitForDeadline, cancellationToken).ConfigureAwait(false);
                        outcome = result.Outcome;
                        admitted = result.Offset;
                        watermark = result.UnstampedWatermark;
                    }
                }
                catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
                {
                    fence.OnStampedMethodUnknown();
                    continue;
                }

                if (outcome == WalAppendFenceOutcome.Admitted)
                {
                    fence.OnStampedAppended(partition, watermark, stamp.Value);
                    fence.NoteOwnAppend(partition, in entry, admitted);
                    return admitted;
                }

                if (await IsGenerationRejectionRetriedAsync(grain, stamp.Value, outcome, attempt, cancellationToken).ConfigureAwait(false))
                {
                    continue;
                }

                HandleRejection(fence, partition, stamp.Value, outcome, attempt);
            }
        }
        catch (Exception ex) when (!IsUnallocatedRefusal(ex, 1))
        {
            fence.NoteFailedAppend(in entry);
            fence.NoteUnappliedAppend(partition);
            throw;
        }
        finally
        {
            fence.EndAppend(ticket);
        }
    }

    /// <summary>
    /// Counts, on the benchmark census (#6166), why the dispatch appends a record unstamped:
    /// a pre-arm stamp with no routing generation (C4), no stamp from the fence, or a
    /// routing that forces it. One static read when the diagnostic is disabled.
    /// </summary>
    private static void CountUnstampedExit(string reason)
    {
        if (AwaitDiagnostics.Enabled)
        {
            AwaitDiagnostics.Count(string.Concat("wal.dispatch.unstamped.", reason));
        }
    }

    /// <summary>Appends one partition's slice of a batch through <paramref name="fence"/>.</summary>
    /// <param name="grain">The partition's WAL shard.</param>
    /// <param name="entries">The partition's slice.</param>
    /// <param name="partition">The partition index.</param>
    /// <param name="fence">The leaf activation's fence.</param>
    /// <param name="routing">The shard-level generation the write was admitted under, or <see cref="WalRoutingStamp.None"/>.</param>
    /// <param name="waitForDeadline">As for <see cref="AppendPointAsync"/>.</param>
    /// <param name="cancellationToken">The dispatch's cancellation, or its deadline.</param>
    /// <param name="invoker">
    /// Issues the slice's append calls instead of the grain, or <see langword="null"/>
    /// to call the grain directly: a <see cref="WalDispatchSeat"/> when the dispatch is
    /// aboard a merged dispatch. Every other call (claims, probes) goes to the grain.
    /// </param>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal static async ValueTask<IReadOnlyList<long>> AppendBatchAsync(
        IWalShardGrain grain,
        IReadOnlyList<WalRecord> entries,
        int partition,
        ILeafAppendFence fence,
        WalRoutingStamp routing,
        bool waitForDeadline,
        CancellationToken cancellationToken,
        IWalBatchAppendInvoker? invoker = null)
    {
        // #5837, rule D: every append is counted for the donor's drain, and each landed
        // offset noted, before the ticket ends.
        var ticket = fence.BeginAppend(in routing);
        try
        {
            for (var attempt = 0; ; attempt++)
            {
                var leafStamp = await fence.StampForAsync(grain, partition, cancellationToken).ConfigureAwait(false);
                if (leafStamp is { IsPreArm: true } && !routing.IsSet)
                {
                    // #5833, revision 2, C4: a write with no routing generation is never pre-arm;
                    // it goes unstamped and raises the shared watermark.
                    leafStamp = null;
                    CountUnstampedExit("pre-arm-unrouted");
                }
                else if (leafStamp is null)
                {
                    CountUnstampedExit("no-leaf-stamp");
                }
                else if (routing.ForcesUnstamped)
                {
                    CountUnstampedExit("forced-unstamped");
                }

                if (leafStamp is not null && !routing.ForcesUnstamped && fence.OnAdmitted(routing.AdmissionMark) is { } admittedBeforeClose)
                {
                    // #5664 (a): admitted before a hand-off close this activation has since
                    // made; never appended under the raised epoch.
                    throw admittedBeforeClose;
                }

                if (leafStamp is null || routing.ForcesUnstamped)
                {
                    var unstampedCall = invoker?.AppendBatchAsync(grain, entries, cancellationToken)
                        ?? grain.AppendBatchAsync(entries, cancellationToken);
                    var offsets = await Bound(unstampedCall, waitForDeadline, cancellationToken).ConfigureAwait(false);
                    if (offsets.Count > 0)
                    {
                        fence.OnUnstampedAppended(partition, offsets[offsets.Count - 1]);
                    }

                    NoteOwnAppends(fence, partition, entries, offsets);
                    return offsets;
                }

                WalAppendStamp? stamp = routing.Apply(leafStamp.Value);
                WalStampedBatchResult result;
                try
                {
                    var stampedCall = invoker?.AppendBatchStampedAsync(grain, entries, stamp.Value, cancellationToken)
                        ?? grain.AppendBatchStampedAsync(entries, stamp.Value, cancellationToken);
                    result = await Bound(stampedCall, waitForDeadline, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
                {
                    fence.OnStampedMethodUnknown();
                    continue;
                }

                if (result.Outcome == WalAppendFenceOutcome.Admitted)
                {
                    fence.OnStampedAppended(partition, result.UnstampedWatermark, stamp.Value);
                    NoteOwnAppends(fence, partition, entries, result.Offsets);
                    return result.Offsets;
                }

                // A partially admitted batch is a stale one: an unloaded entry is only
                // ever met before the first allocation.
                if (await IsGenerationRejectionRetriedAsync(grain, stamp.Value, result.Outcome, attempt, cancellationToken).ConfigureAwait(false))
                {
                    continue;
                }

                HandleRejection(fence, partition, stamp.Value, result.Outcome, attempt);
            }
        }
        catch (Exception ex) when (!IsUnallocatedRefusal(ex, entries.Count))
        {
            for (var i = 0; i < entries.Count; i++)
            {
                var failed = entries[i];
                fence.NoteFailedAppend(in failed);
            }

            fence.NoteUnappliedAppend(partition);
            throw;
        }
        finally
        {
            fence.EndAppend(ticket);
        }
    }

    /// <summary>
    /// Handles a routing-generation outcome (member 2). A stale generation means a
    /// hand-off close re-claimed it after the write was admitted: nothing was
    /// allocated, and the write must be re-admitted by its initiator under the current
    /// routing, never re-stamped here (design note section 5), so it throws
    /// <see cref="WalRoutingGenerationStaleException"/>. An unloaded generation means
    /// the partition restarted or moved since the initiator claimed it: the same
    /// generation is re-presented, which reloads it if it is still current (the
    /// claim's <c>AlreadyDurable</c> case) and is refused if a close has re-claimed it
    /// since, which is then the stale case. Returns <see langword="true"/> when the
    /// append should be retried; <see langword="false"/> for any other outcome.
    /// </summary>
    private static async ValueTask<bool> IsGenerationRejectionRetriedAsync(
        IWalShardGrain grain,
        WalAppendStamp stamp,
        WalAppendFenceOutcome outcome,
        int attempt,
        CancellationToken cancellationToken)
    {
        if (outcome == WalAppendFenceOutcome.StaleGeneration)
        {
            // #5663: read the threshold the write was refused at, on the rejection path
            // only; a refused claim writes nothing. The initiator decides whether its
            // own generation is behind it.
            long refusal = 0;
            try
            {
                var probe = await grain.ClaimRoutingGenerationAsync(stamp.Initiator, stamp.Generation, cancellationToken).ConfigureAwait(false);
                refusal = probe.Accepted ? 0 : probe.Refusal;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
            }

            throw new WalRoutingGenerationStaleException(stamp.Initiator, stamp.Generation, refusal);
        }

        if (outcome != WalAppendFenceOutcome.UnloadedGeneration)
        {
            return false;
        }

        if (attempt >= MaxUnloadedRetries)
        {
            throw new WalRoutingGenerationStaleException(stamp.Initiator, stamp.Generation);
        }

        var represented = await grain.ClaimRoutingGenerationAsync(stamp.Initiator, stamp.Generation, cancellationToken).ConfigureAwait(false);
        if (!represented.Accepted)
        {
            throw new WalRoutingGenerationStaleException(stamp.Initiator, stamp.Generation, represented.Refusal);
        }

        return true;
    }

    private static Task<T> Bound<T>(Task<T> call, bool waitForDeadline, CancellationToken cancellationToken) =>
        waitForDeadline ? call.WaitAsync(cancellationToken) : call;

    /// <summary>Notes each landed record of a batch with its offset (#5837, rule D).</summary>
    private static void NoteOwnAppends(ILeafAppendFence fence, int partition, IReadOnlyList<WalRecord> entries, IReadOnlyList<long> offsets)
    {
        var count = Math.Min(entries.Count, offsets.Count);
        for (var i = 0; i < count; i++)
        {
            var entry = entries[i];
            fence.NoteOwnAppend(partition, in entry, offsets[i]);
        }

        for (var i = count; i < entries.Count; i++)
        {
            var entry = entries[i];
            fence.NoteFailedAppend(in entry);
        }
    }

    /// <summary>
    /// Whether <paramref name="exception"/>, ending one partition's append of
    /// <paramref name="sliceEntries"/> records, is a definite refusal that allocated
    /// nothing there (#5708): a superseded-form <see cref="LeafRetiredException"/> (the
    /// self-fence of a write admitted before a hand-off close, or a stale rejection,
    /// both raised before or instead of any allocation, and a multi-entry stamped batch
    /// is never left partially admitted because claim and generation raises wait it
    /// out); a <see cref="WalRoutingGenerationStaleException"/> (rejected before
    /// allocation); or a <see cref="WalStampBelowFloorException"/> for a single record.
    /// A floor refusal of a multi-record slice may follow entries already enqueued, and
    /// any other failure - a timeout, a provider fault - is ambiguous, so neither counts.
    /// </summary>
    internal static bool IsUnallocatedRefusal(Exception exception, int sliceEntries) => exception switch
    {
        LeafRetiredException { ActivationSuperseded: true } => true,
        WalRoutingGenerationStaleException => true,
        WalStampBelowFloorException => sliceEntries == 1,
        _ => false,
    };

    private static void HandleRejection(ILeafAppendFence fence, int partition, WalAppendStamp stamp, WalAppendFenceOutcome outcome, int attempt)
    {
        if (outcome == WalAppendFenceOutcome.UnloadedEntry)
        {
            fence.OnUnloaded(partition, stamp);
            if (attempt >= MaxUnloadedRetries)
            {
                // Not a supersession (#5605 review, N1): the next stamp request finds
                // the gate view closed and the append goes unstamped.
                fence.OnClaimsExhausted();
            }

            return;
        }

        throw fence.OnStale(stamp);
    }
}
