using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Leaf-node split logic: two-phase crash-safe split with deterministic sibling identity.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Per-activation gated entry point for <see cref="SplitAsync"/>.
    /// Tries to acquire <c>_splitGate</c> <em>without blocking</em>; the
    /// single turn that wins the gate owns the split and runs it, while
    /// every concurrent overflowing turn returns immediately rather than
    /// convoying on the gate. Inside the gate the overflow predicate is
    /// re-checked (a just-completed in-flight split may have already
    /// pushed <c>Cache.Count</c> back under the threshold), and the
    /// split runs only if still required. Returns <see langword="null"/>
    /// when the caller did not own the split (either the gate was held
    /// by an in-flight split, or the re-check found nothing to do),
    /// mirroring the no-split branch of the foreground commit paths.
    /// <para>
    /// Why non-blocking: the mutation surface
    /// (<see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetAsync(string, byte[])"/>,
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetManyAsync"/>,
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.DeleteAsync"/>,
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.MergeManyAsync"/>) is marked
    /// <c>[AlwaysInterleave]</c>, so under a write burst many interleaved
    /// turns observe overflow on the same hot leaf at once. Each turn's
    /// data is already durable (WAL append + projection apply both run
    /// <em>before</em> this predicate is evaluated), and an in-flight
    /// split's cross-grain migration runs a long chain of Azure-Table
    /// round-trips while holding the gate. A blocking
    /// <c>WaitAsync()</c> here parks every concurrent producer slot on
    /// the gate for the full migration duration only for each to
    /// discover, via the re-check, that the in-flight split already
    /// absorbed its overflow - a dead convoy that stalls ingest under
    /// table saturation. Skipping when the gate is contended keeps those
    /// slots flowing; the leaf is transiently over-full but correct (the
    /// owning split, or the next write that wins the gate, migrates the
    /// excess), and reads/writes against an over-full leaf are
    /// unaffected.
    /// </para>
    /// </summary>
    private async Task<SplitResult?> SplitIfNeededUnderGateAsync(int maxLeafKeys, long maxLeafBytes, int ownMutationScopes)
    {
        SplitResult? result;
        using (AwaitDiagnostics.Begin("leaf.split", context.GrainId, AwaitDiagnostics.Enabled ? "keys=" + maxLeafKeys : null))
        {
            result = await SplitIfNeededHoldingGateAsync(maxLeafKeys, maxLeafBytes, ownMutationScopes);
        }

        if (result is not null)
        {
            using (AwaitDiagnostics.Begin(
                "leaf.split-digest", context.GrainId, AwaitDiagnostics.Enabled ? "sibling=" + result.NewSiblingId : null))
            {
                await PublishSplitDigestAsync(result.PromotedKey);
            }
        }

        return result;
    }

    /// <summary>
    /// Publishes the digest a completed division changed, after the caller has
    /// released <c>_splitGate</c> (issue #3523).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Publishing outside the gate is what keeps leaf and parent split gates
    /// from forming a cycle: a parent seeding a freshly linked sibling holds
    /// its own gate while it waits for the sibling's, so a leaf that published
    /// while holding its gate could wait on that parent indefinitely.
    /// </para>
    /// <para>
    /// A failure is contained rather than thrown. The division is complete
    /// and its <see cref="SplitResult"/> is the only way the new sibling is
    /// ever linked; thrown, the result is lost, a retried write finds no
    /// interrupted split to recover, and the sibling stays spliced into the
    /// chain but unreachable by descent with every key on it. The digest is
    /// staleness-tolerant - a failed publish leaves it dirty and the next
    /// mutation republishes - so containment costs only a late aggregate.
    /// Cooperative cancellation still propagates.
    /// </para>
    /// </remarks>
    private async Task PublishSplitDigestAsync(string splitKey)
    {
        try
        {
            await PublishDigestUpwardInlineAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var logger = ResolveLogger();
            if (logger is not null && logger.IsEnabled(LogLevel.Warning))
            {
                logger.LogWarning(
                    ex,
                    "Leaf '{LeafId}' of tree '{TreeId}' completed a split at '{SplitKey}' but could not publish "
                    + "its digest to its parent; the digest stays dirty and the next mutation republishes it.",
                    context.GrainId,
                    state.State.TreeId,
                    splitKey);
            }
        }
    }

    /// <summary>
    /// Runs a mutation's trailing per-write digest publish, containing its
    /// failure when the mutation also produced a <see cref="SplitResult"/>
    /// (issue #3523).
    /// </summary>
    /// <remarks>
    /// The trailing publish runs after the division is durable, so a fault
    /// thrown from it loses the result exactly as a fault from
    /// <see cref="PublishSplitDigestAsync"/> would: the sibling is never
    /// linked and every key on it becomes unreachable by descent. With no
    /// split the publish keeps its existing fault semantics, and the
    /// no-split path stays a non-async pass-through so the hot write path
    /// allocates nothing extra.
    /// </remarks>
    private Task PublishDigestUpwardAfterWriteAsync(SplitResult? splitResult) =>
        splitResult is null
            ? PublishDigestUpwardAsync()
            : PublishDigestUpwardAfterSplitAsync(splitResult.PromotedKey);

    private async Task PublishDigestUpwardAfterSplitAsync(string splitKey)
    {
        try
        {
            await PublishDigestUpwardAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var logger = ResolveLogger();
            if (logger is not null && logger.IsEnabled(LogLevel.Warning))
            {
                logger.LogWarning(
                    ex,
                    "Leaf '{LeafId}' of tree '{TreeId}' split at '{SplitKey}' during a write but could not publish "
                    + "the write's digest to its parent; the digest stays dirty and the next mutation republishes it.",
                    context.GrainId,
                    state.State.TreeId,
                    splitKey);
            }
        }
    }

    private async Task<SplitResult?> SplitIfNeededHoldingGateAsync(int maxLeafKeys, long maxLeafBytes, int ownMutationScopes)
    {
        // Non-blocking acquire: the loser of the race does NOT wait for
        // the in-flight split's cross-grain migration to drain. Its
        // write is already durable and the owning split (or a later
        // write) will carry the leaf back under threshold, so returning
        // null here is the same observable outcome the blocking re-check
        // would have produced - minus the convoy wait.
        if (!_splitGate.Wait(0))
        {
            RecordSplitAttempt(LatticeMetrics.LeafSplitGateContended);
            return null;
        }
        try
        {
            // Re-check inside the gate. A concurrent turn may have
            // already split this leaf and removed our overflow's
            // entries to the sibling, leaving Cache.Count back under
            // the threshold; in that case we have nothing to do.
            // An activation whose projection a rebuild has discarded holds at most what a
            // drive put back, so it never divides (issue #6994); its successor does.
            if (_projectionDiscarded || !IsLeafOverCapacity(maxLeafKeys, maxLeafBytes))
            {
                RecordSplitAttempt(LatticeMetrics.LeafSplitAlreadyUnderCapacity);
                return null;
            }

            // Sampled before SplitAsync, which clears the marker when it
            // completes. A leaf still holding a durable half-finished division
            // is RESUMED by SplitAsync rather than divided afresh, so its
            // completion is the continuation of a division LeafSplits already
            // counted and must land on `recovered`, not `divided` (issue #2860).
            var resuming = HasInterruptedSplit;
            var result = await SplitAsync(ownMutationScopes);
            if (result is null)
            {
                // SplitAsync already recorded the decline outcome.
                return null;
            }
            RecordSplitAttempt(resuming ? LatticeMetrics.LeafSplitRecovered : LatticeMetrics.LeafSplitDivided);
            return result;
        }
        catch (Exception ex)
        {
            // A division that begins and throws must land on an outcome arm,
            // or it lands on none (issue #2845). The three arms above all
            // describe a division that declined to START, so without this the
            // only trace a started-and-failed division leaves on this counter
            // is the absence of a `divided` - which is indistinguishable from
            // a leaf nothing ever tried to divide, and is precisely the
            // collapse LeafSplitAttempts was introduced to prevent.
            //
            // The rethrow is unconditional and unchanged, so this seam is
            // observation only: every caller still sees the exception it would
            // have seen. `throw;` rather than `throw ex;` keeps the original
            // stack trace intact.
            RecordSplitFault(ClassifySplitFault(ex));
            throw;
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <summary>
    /// The leaf overflow predicate: whether the leaf exceeds either the
    /// structural key-count bound or the <see cref="LatticeOptions.MaxLeafBytes"/>
    /// byte bound. Both call sites on the write path and the snapshot-capture
    /// self-repair path evaluate it through here, so the two can never drift
    /// into disagreeing about what "over capacity" means.
    /// <para>
    /// The byte arm carries an extra condition the count arm does not need:
    /// <c>Cache.Count &gt; 1</c>. A split pivots on the median key, so a leaf
    /// holding one entry has no median: <c>SplitAsync</c> would choose that
    /// single key as the split key, migrate every entry to the sibling, and
    /// leave an empty donor. The predicate would then hold on the sibling,
    /// which would split again, forever, allocating a fresh leaf grain each
    /// time and never making progress. Excluding the single-entry case makes
    /// the predicate strictly progress-bounded: every leaf it fires on has at
    /// least two entries, so a split always leaves both sides non-empty and
    /// strictly smaller than the original.
    /// </para>
    /// <para>
    /// A value larger than the bound on its own is therefore irreducible by
    /// splitting and is reported rather than repaired; see
    /// <see cref="LatticeMetrics.LeafByteOverflowIrreducible"/>.
    /// </para>
    /// </summary>
    private bool IsLeafOverCapacity(int maxLeafKeys, long maxLeafBytes)
        => Cache.Count > maxLeafKeys
            || (maxLeafBytes > 0 && Cache.Count > 1 && Cache.StateBytes > maxLeafBytes);

    /// <summary>
    /// Per-pass ceiling on consecutive byte-overflow splits. Each split halves
    /// the donor, so the passes needed are logarithmic in the overshoot: eight
    /// admits a leaf 256 times the bound, which is far beyond anything the
    /// key-count bound can let accumulate. It exists to keep the loop provably
    /// terminating rather than because the limit is expected to bind.
    /// </summary>
    private const int MaxByteOverflowSplitsPerPass = 8;

    /// <summary>Whether a capture left this leaf over its byte limit, or a division of it without a link, because it could not see to that yet.</summary>
    private bool _divisionPutOff;

    /// <summary>Whether the last division was put off until this leaf has read a part of the log (issue #7042).</summary>
    private bool _divisionAwaitsRead;

    private bool IsReadingToOpen => _replayBarrierArmed && !_replayBarrierSatisfied;

    /// <summary>
    /// Divides a leaf that a capture found over its byte limit while it was opening (issue #7042), and has a division linked
    /// that nobody has linked yet. It takes one more capture, as that is the seam which does both, up to
    /// <see cref="MaxByteOverflowSplitsPerPass"/> times. Started as soon as the leaf is open, so no write and no timer is
    /// needed, and nobody waits for it: a caller of this leaf can be what the shard root waits for. Best effort: if it fails,
    /// the next capture does it.
    /// </summary>
    private async Task DividePutOffLeafAsync()
    {
        if (!_divisionPutOff)
        {
            return;
        }

        _divisionPutOff = false;
        var options = await GetOptionsAsync();
        if (HasUnlinkedSplit || IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes))
        {
            await TryCaptureSnapshotForAdvisoryAsync();
        }
    }

    /// <summary>
    /// Divides a leaf that is over the <see cref="LatticeOptions.MaxLeafBytes"/>
    /// bound back under it, splitting repeatedly because one split only halves
    /// the donor and a leaf may be several multiples of the bound.
    /// <para>
    /// <b>This is the self-repair half of the byte bound, and it is what makes
    /// an already-oversized deployment recover without operator action.</b> The
    /// write-path predicate alone cannot do that: it is only evaluated when a
    /// leaf is written, so a leaf that grew oversized and then went quiet would
    /// stay oversized, stay uncapturable, and keep its tree's WAL trim floor
    /// pinned at zero forever. This entry point is reached from
    /// <c>CaptureSnapshotCoreAsync</c>, the single seam every snapshot-capture
    /// driver passes through, so a leaf is divided before its payload is
    /// materialised whichever driver brought it to capture - including on a
    /// tree that has stopped taking writes entirely.
    /// </para>
    /// <para>
    /// It was previously reached only from the zero-coverage repair driver,
    /// behind that driver's <c>HasCheckpointedPartitionWithoutCoverage</c>
    /// predicate. A tree with no proven-checkpointed partition never satisfied
    /// it, so no leaf on such a tree was ever divided and every capture route
    /// threw <see cref="OutOfMemoryException"/> instead (issue #2733). Do not
    /// re-add a call behind a driver-specific predicate: the guard is only
    /// sound where every driver passes.
    /// </para>
    /// <para>
    /// Returns whether any split occurred. A leaf that cannot be divided (one
    /// entry larger than the bound) is reported on
    /// <see cref="LatticeMetrics.LeafByteOverflows"/> as <c>irreducible</c> and
    /// left intact; see <see cref="IsLeafOverCapacity"/> for why splitting it
    /// anyway would not terminate.
    /// </para>
    /// </summary>
    private async Task<bool> TrySplitForByteOverflowAsync(int maxLeafKeys, long maxLeafBytes)
    {
        // Issue #2756. Zero-prime BOTH outcomes before any early return, so a
        // leaf that reaches this seam and needs no division still mints the
        // series. A Counter exports nothing at all until its first Add, so
        // without this an absent leaf_byte_overflow_total spans three states
        // that a reader cannot tell apart: the hoist of this call to the
        // capture seam (issue #2733) did not land, or it landed and no leaf is
        // oversized, or no leaf has activated yet. That ambiguity is not
        // hypothetical - the absence of this very series was read as evidence
        // the capture-seam hoist had failed, when it equally indicated success.
        //
        // Priming HERE rather than at activation is what makes the series a
        // reachability proof: this method is reached only through
        // CaptureSnapshotCoreAsync, so a minted zero says the capture seam ran
        // and evaluated the bound, which is the property in question. An absent
        // series then means the seam was never reached, which is a positive
        // statement rather than silence.
        //
        // Primed through RecordLeafByteOverflow rather than by calling Add
        // directly, so the primed series carries a tag set identical to a real
        // emission BY CONSTRUCTION. A prime on a divergent tag shape would mint
        // a second series that never converges with the one actually counting,
        // leaving a permanently-zero line beside a live counter - worse than
        // absence, because it reads as a measured zero.
        RecordLeafByteOverflow(LatticeMetrics.LeafByteOverflowSplit, 0);
        RecordLeafByteOverflow(LatticeMetrics.LeafByteOverflowIrreducible, 0);

        // Prime the split-attempt outcomes here too, for the identical reason
        // and at the identical seam. Without this, "this leaf is over threshold
        // and no division was ever sought" is an ABSENCE, indistinguishable
        // from "the instrument was never reached" - which reproduces exactly
        // the ambiguity the counter exists to remove, one level up. A reader
        // asking why an oversized leaf never divided needs "sought zero
        // divisions" to be a positive statement, not silence.
        //
        // This matters more than the byte-overflow prime does, because the
        // question it answers is asymmetric. A NON-zero refusal count settles
        // the forfeiture immediately; a zero refusal count settles nothing
        // unless the attempt count is readable beside it. So the series that
        // must never be absent is this one.
        //
        // Primed through RecordSplitAttempt for the same tag-shape reason: a
        // prime on a divergent tag set mints a second series that never
        // converges with the one actually counting, which reads as a measured
        // zero rather than as absence and is therefore worse than nothing.
        RecordSplitAttempt(LatticeMetrics.LeafSplitDivided, 0);
        RecordSplitAttempt(LatticeMetrics.LeafSplitGateContended, 0);
        RecordSplitAttempt(LatticeMetrics.LeafSplitAlreadyUnderCapacity, 0);

        // Primed for the same reason, and it is the arm where the reasoning
        // bites hardest: declining a division for want of an admissible pivot
        // is rare, so absence is the expected reading on a healthy estate. That
        // is exactly what makes it uninterpretable unprimed - a reader who
        // finds no line cannot tell "no division was ever declined" from "this
        // build predates the guard", and the second is the reading they need
        // when a key has frozen. A measured zero settles it.
        RecordSplitAttempt(LatticeMetrics.LeafSplitNoAdmissiblePivot, 0);
        RecordSplitAttempt(LatticeMetrics.LeafSplitCommitsInFlight, 0);

        // And the recovery arm (issue #2860). A division completed by the
        // recovery path is the one most likely to occur on a restart-dominated
        // corpus, and before this arm existed it landed on no outcome at all,
        // so "a stranded division is completing" and "no division was ever
        // sought" read identically. Primed so that its zero is measured too.
        RecordSplitAttempt(LatticeMetrics.LeafSplitRecovered, 0);

        // The fault arm is primed per failure class, because the class tag is
        // part of its series identity: priming `faulted` on one class would
        // leave the other two absent, so a reader could not tell "no division
        // timed out" from "the timeout class is never recorded". Every arm a
        // reader may find at zero has to be mintable at zero, or the arm that
        // is missing is the one they cannot interpret.
        RecordSplitFault(LatticeMetrics.LeafSplitFaultUnaffordable, 0);
        RecordSplitFault(LatticeMetrics.LeafSplitFaultTimeout, 0);
        RecordSplitFault(LatticeMetrics.LeafSplitFaultOther, 0);

        // An opening never waits for the shard root. If the link makes the leaf's parent divide, the new parent asks this leaf
        // for its digest, and that waits until the leaf is open: a circle that only the wait budget breaks, while the shard root
        // links nothing else. Nor may a leaf divide before it has read every partition (issue #7042). It has no position in
        // one it has not begun, and both halves would take the head of the log there: a record below it would be read by
        // neither. The capture goes on undivided, in segments, so an opening that is cut off keeps what it has read, and
        // DividePutOffLeafAsync sees to both once the leaf is open.
        if (IsReadingToOpen)
        {
            _divisionPutOff = true;
            return false;
        }

        // Capture is also the recovery driver for a split whose parent link
        // could not be recorded on an earlier attempt. Drain it even when the
        // donor is now under the byte bound; otherwise no later write may ever
        // re-surface the durable marker.
        //
        // Not while this activation's _splitGate is held (issue #4918). A capture
        // nested inside a gated division (the checkpoint-hint loop at the end of
        // SplitAsync can flush and recheck capture inline) would otherwise call the
        // shard root while the suspended division still owns the gate. If that
        // link overflows the parent, the parent's split re-parents this leaf
        // through SetParentAsync, which is admitted ([AlwaysInterleave], #4914)
        // but waits on the very gate the suspended division holds while it waits
        // on the root: a cross-grain wait cycle only the call timeout breaks.
        // Deferring loses nothing: the marker is durable, the gate holder that
        // produced it returns its SplitResult for linking once it has released
        // the gate, and any later write or capture re-surfaces it otherwise.
        if (HasUnlinkedSplit && _splitGate.CurrentCount > 0)
        {
            await LinkCaptureSplitAsync(UnlinkedSplitResult());
        }

        if (maxLeafBytes <= 0 || Cache.StateBytes <= maxLeafBytes)
        {
            return false;
        }

        // A capture taken mid-replay can find a range delete recorded but not yet
        // applied. The sibling would start reading past it, so the rows it covers would
        // stay live there (issue #6964). The replay applies it before it ends, and the
        // next capture divides the leaf.
        if (HasUnappliedRangeDelete())
        {
            _divisionPutOff = true;
            return false;
        }

        if (await MayBeUnattachedAsync())
        {
            return false;
        }

        var splits = 0;
        while (splits < MaxByteOverflowSplitsPerPass
               && IsLeafOverCapacity(maxLeafKeys, maxLeafBytes))
        {
            // A contended gate returns null, as does a re-check that finds the
            // leaf already back under bound. Either way there is no progress to
            // make on this turn, so stop rather than spin.
            // Not inside a mutation of this leaf: the capture seam's own turn.
            var split = await SplitIfNeededUnderGateAsync(maxLeafKeys, maxLeafBytes, ownMutationScopes: 0);
            if (split is null)
            {
                break;
            }

            // Complete the root's durable link before another division can
            // overwrite this leaf's single unlinked-split marker.
            await LinkCaptureSplitAsync(split);
            splits++;
        }

        if (splits > 0)
        {
            RecordLeafByteOverflow(LatticeMetrics.LeafByteOverflowSplit);
        }

        // Report separately from the split outcome rather than as an else: a
        // leaf can both split usefully and still end up irreducible, when the
        // divisions strand a single oversized entry on one side.
        if (Cache.Count <= 1 && Cache.StateBytes > maxLeafBytes)
        {
            RecordLeafByteOverflow(LatticeMetrics.LeafByteOverflowIrreducible);

            // Say it ONCE per activation, not once per capture.
            //
            // This seam is now reached by every capture route, and the hottest
            // of them is the cadence recheck, which fires after every durable
            // checkpoint flush. On the deployment that motivated issue #2733
            // that produced 86 identical capture failures in 19 minutes across
            // 32 leaves - 2,761 OutOfMemoryException lines - each saying the
            // capture "will retry on next periodic recheck or reactivation".
            // An irreducible leaf makes that retry loop unbounded and
            // structurally hopeless: no number of further attempts can divide a
            // single entry larger than the bound, so repeating the message per
            // attempt buries the one fact an operator needs.
            //
            // The latch is per-activation, which needs no explicit reset: an
            // Orleans activation is a fresh grain instance, so the field starts
            // false each time the leaf comes online. That is the behaviour we
            // want - a condition that survives a restart is re-announced once,
            // rather than being silenced for the life of the process.
            if (!_irreducibleByteOverflowAnnounced)
            {
                _irreducibleByteOverflowAnnounced = true;
                ResolveLogger()?.LogWarning(
                    "Leaf {GrainId} on tree {TreeId} holds a single entry of {StateBytes} bytes, "
                    + "over the {MaxLeafBytes}-byte MaxLeafBytes bound, and cannot be divided - a "
                    + "split needs at least two entries to pivot on. Snapshot capture for this "
                    + "leaf will keep failing if the payload exceeds what can be serialised "
                    + "contiguously, which holds its tree's WAL trim floor at zero. This is "
                    + "reported once per activation; the leaf_byte_overflow_total counter carries "
                    + "the per-attempt series under outcome=irreducible.",
                    context.GrainId,
                    state.State.TreeId ?? string.Empty,
                    Cache.StateBytes,
                    maxLeafBytes);
            }
        }

        return splits > 0;
    }

    private async Task LinkCaptureSplitAsync(SplitResult splitResult)
    {
        var treeId = state.State.TreeId
            ?? throw new InvalidOperationException("A capture split cannot be linked before the leaf has a tree id.");
        var shardIndex = state.State.ShardIndex ?? 0;
        var shardRoot = grainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shardIndex}");
        await shardRoot.LinkLeafSplitFromCaptureAsync(splitResult);

        if (splitResult.Donor == context.GrainId)
        {
            await AcknowledgeSplitLinkRecordedAsync(splitResult.NewSiblingId);
        }
    }

    /// <summary>
    /// Latches the once-per-activation irreducible-leaf warning above. An
    /// Orleans activation is a fresh grain instance, so this starts false every
    /// time the leaf comes online and needs no explicit reset.
    /// </summary>
    private bool _irreducibleByteOverflowAnnounced;

    /// <summary>
    /// Records one byte-overflow outcome, or mints its series without moving it
    /// when <paramref name="delta"/> is zero. Both the real emission and the
    /// zero-prime go through here so they cannot drift apart in tag shape.
    /// </summary>
    private void RecordLeafByteOverflow(KeyValuePair<string, object?> outcome, long delta = 1)
    {
        var treeId = state.State.TreeId ?? string.Empty;
        LatticeMetrics.LeafByteOverflows.Add(
            delta,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            outcome,
            LatticeTenantLabel.ForTree(treeId));
    }

    /// <summary>
    /// Per-activation gated entry point for the recovery-path
    /// <see cref="CompleteSplitAsync"/> calls in
    /// <see cref="SetCoreAsync"/> and
    /// <see cref="MergeManyAsync"/>.
    /// Acquires <c>_splitGate</c>, re-checks
    /// <see cref="Primitives.SplitState.SplitInProgress"/> inside the
    /// gate (a concurrent turn may have already completed the split),
    /// and runs <see cref="CompleteSplitAsync"/> + <see cref="PersistAsync"/>
    /// only if the in-progress state is still observed. Returns
    /// <see langword="null"/> when a concurrent turn already finished
    /// the recovery; the caller then routes its own write by the declared
    /// span, which is correct either way. It must not route by
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.SplitKey"/> /
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.SplitSiblingId"/>:
    /// a new division can start before the caller resumes, and those fields
    /// would then name its not-yet-initialised sibling (issue #3583).
    /// <para>
    /// This recovery acquire stays <em>blocking</em> (unlike the
    /// non-blocking acquire in <see cref="SplitIfNeededUnderGateAsync"/>)
    /// because it guards the migration-serialisation invariant: while a
    /// split is mid-flight, <see cref="CompleteSplitAsync"/> snapshots
    /// the donor's <c>&gt;= splitKey</c> entries into the sibling and
    /// then removes them from the donor. A contended turn that skipped
    /// the gate here would route its write to a sibling that is not yet
    /// initialised (tree id / key range / entries unset) or race the
    /// snapshot-then-remove window and lose the write. The thundering
    /// herd that motivated the non-blocking split-predicate acquire is
    /// the simultaneous-overflow case on a not-yet-splitting leaf, which
    /// arrives through <see cref="SplitIfNeededUnderGateAsync"/>, not
    /// here; mid-migration arrivals through this path are comparatively
    /// few and must serialise for correctness.
    /// </para>
    /// </summary>
    private async Task<SplitResult?> CompleteRecoverySplitUnderGateAsync()
    {
        var recovered = await CompleteRecoverySplitHoldingGateAsync();
        if (recovered is not null)
        {
            await PublishSplitDigestAsync(recovered.PromotedKey);
        }

        return recovered;
    }

    private async Task<SplitResult?> CompleteRecoverySplitHoldingGateAsync()
    {
        using (AwaitDiagnostics.Begin("leaf.split-gate", context.GrainId, "recovery"))
        {
            await _splitGate.WaitAsync().ConfigureAwait(true);
        }

        try
        {
            // Issue #3265. This re-check is the inverted twin of the callers'
            // guard, and it must ask the same question they do. Left as
            // `!= SplitInProgress` it read true on every leaf that had ever
            // split, so a recovery the caller had correctly decided to enter
            // returned null here without resuming anything - silently undoing
            // the fix at the seam it exists to protect.
            if (!HasInterruptedSplit)
            {
                return HasUnlinkedSplit ? UnlinkedSplitResult() : null;
            }

            // The rows to move are gone from this activation (issue #6994). The leaf still
            // declares its whole range, so the caller's own write lands here and is replayed
            // by the activation that resumes the division.
            if (_projectionDiscarded)
            {
                return null;
            }

            var recovered = await CompleteSplitAsync();
            await PersistAsync();

            // Issue #2860. The completion of a division initiated earlier -
            // in this activation, a previous one, or a previous process - must
            // land on an outcome arm, or an over-threshold leaf whose division
            // is genuinely completing reads identically to one nothing ever
            // tried to divide. It lands on `recovered`, NOT on `divided` and
            // NOT on LeafSplits: LeafSplits counts initiations and already
            // counted this one when its intent was persisted, and a grain
            // reactivates for idle collection with the process alive, so a
            // second increment there would double-count a single division.
            // Recorded only once the completion is durable, so a completion
            // that throws lands on `faulted` below and never on both arms.
            RecordSplitAttempt(LatticeMetrics.LeafSplitRecovered);
            return recovered;
        }
        catch (Exception ex)
        {
            // The recovery path re-enters a division whose intent is already
            // durable by construction, so a throw here always leaves the leaf
            // still holding that half-finished division and must be as visible
            // as one on the forward path (issue #2845). Without it, a leaf
            // whose recovery fails on every write reports nothing at all on
            // this counter while re-entering, re-failing, and staying wedged.
            // (The forward path carries no such guarantee - a division that
            // throws before its intent is persisted strands nothing - which is
            // why the durable reading is `splits - divided` rather than the
            // fault count. Here alone the two coincide.)
            //
            // The success path records `recovered`, never `divided`: a recovery
            // is the continuation of a division that was already sought, so
            // counting it as a fresh division would double-count one division.
            // A fault, by contrast, is a fresh event each time recovery is
            // re-entered and re-fails, which is exactly the rate worth watching.
            RecordSplitFault(ClassifySplitFault(ex));
            throw;
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <summary>
    /// Records that a division was sought on an over-capacity leaf, tagged with
    /// how it ended.
    /// <para>
    /// This is what makes <see cref="LatticeMetrics.LeafBisectRefusals"/>
    /// readable at zero. A refusal count of zero on an undivided over-threshold
    /// leaf means either that a division succeeded or that none was ever
    /// sought, and those have opposite bearing on whether the forfeiture is the
    /// cause. Counting the attempt separates them.
    /// </para>
    /// </summary>
    private void RecordSplitAttempt(KeyValuePair<string, object?> outcome, long value = 1)
    {
        var treeId = state.State.TreeId ?? string.Empty;
        LatticeMetrics.LeafSplitAttempts.Add(value,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            outcome,
            LatticeTenantLabel.ForTree(treeId));
    }

    /// <summary>
    /// Records that a division began and threw, tagged with the failure class,
    /// or mints one such series without moving it when <paramref name="value"/>
    /// is zero.
    /// <para>
    /// Separate from <see cref="RecordSplitAttempt"/> because the fault arm
    /// carries the extra <see cref="LatticeMetrics.TagFailureClass"/> dimension
    /// that the declining outcomes have no use for. Routing both the real
    /// emission and the zero-prime through this one method is what keeps the
    /// primed tag shape identical to a real one BY CONSTRUCTION: a prime on a
    /// divergent tag set would mint a second series that never converges with
    /// the one actually counting, leaving a permanently-zero line beside a live
    /// counter, which reads as a measured zero and is therefore worse than
    /// absence.
    /// </para>
    /// </summary>
    private void RecordSplitFault(KeyValuePair<string, object?> failureClass, long value = 1)
    {
        var treeId = state.State.TreeId ?? string.Empty;
        LatticeMetrics.LeafSplitAttempts.Add(value,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            LatticeMetrics.LeafSplitFaulted,
            failureClass,
            LatticeTenantLabel.ForTree(treeId));
    }

    /// <summary>
    /// Sorts a division's failure into the small closed vocabulary on
    /// <see cref="LatticeMetrics.TagFailureClass"/>. The two named classes are
    /// the ones that actually occur on an oversized leaf and they have opposite
    /// remedies, which is the whole reason the dimension exists: a division
    /// that could not be paid for in memory needs a smaller leaf or a bigger
    /// budget, while one that ran out of time was affordable and needs the path
    /// under it examined.
    /// <para>
    /// The timeout arm is matched on <see cref="TimeoutException"/> rather than
    /// on the individual typed deadlines, which is load-bearing: this library's
    /// own deadline types (<c>ShardActivationTimeoutException</c>,
    /// <c>ScanPageStalledException</c>) derive from it deliberately so that
    /// handlers matching the base type keep working, and Orleans surfaces a
    /// plain response deadline as the base type itself. Enumerating the
    /// subclasses instead would silently reclassify any future one as
    /// <c>other</c>.
    /// </para>
    /// <para>
    /// Anything unrecognised is classified rather than dropped. An
    /// unclassifiable fault is still a fault, and the arm that matters -
    /// <c>outcome=faulted</c> - must never be conditional on recognising the
    /// exception.
    /// </para>
    /// <para>
    /// There is deliberately no <c>cancelled</c> class, because no cancellation
    /// reaches this seam as an <see cref="OperationCanceledException"/>. The
    /// split path passes <see cref="CancellationToken.None"/> at every seam
    /// that accepts a token and parks on an untokened gate; the hydration
    /// admission gate converts its cancellation arms into a non-exceptional
    /// return rather than propagating them; and the case that looks most like
    /// orderly shutdown - the WAL writer's drain releasing an append while the
    /// silo stops - is converted to a <see cref="TimeoutException"/> at source,
    /// specifically so a catch site can attribute it without source-walking.
    /// A <c>cancelled</c> arm would therefore be primed at zero and stay there
    /// forever, which is the permanently-zero-series failure this file warns
    /// about elsewhere. Revisit this if a cancellable token is ever threaded
    /// into the split path.
    /// </para>
    /// </summary>
    private static KeyValuePair<string, object?> ClassifySplitFault(Exception exception) => exception switch
    {
        // Both mean the same thing to an operator: the division could not be
        // paid for in memory. The typed exception is the admission gate
        // declining in advance; the raw one is the allocation failing anyway.
        LeafSnapshotUnaffordableException or OutOfMemoryException
            => LatticeMetrics.LeafSplitFaultUnaffordable,
        TimeoutException => LatticeMetrics.LeafSplitFaultTimeout,
        _ => LatticeMetrics.LeafSplitFaultOther,
    };

    /// <summary>
    /// Records that a division could not pivot from the snapshot frame and is
    /// about to fall back to the ordered view, tagged with the refusal reason
    /// and the cache surface that had already released the frame.
    /// <para>
    /// The reason decides what the fallback costs (issue #2856).
    /// <see cref="LeafBisectRefusalReason.NoSnapshotAttached"/> means no frame
    /// is attached and every row is already resident, so the fallback
    /// materialises nothing; its seam is <c>none</c> for a leaf that never
    /// attached a frame and otherwise names the earlier surface that already
    /// paid for the whole leaf. A refusal taken with a frame still attached
    /// (<see cref="LeafBisectRefusalReason.FrameKeyUnreadable"/>,
    /// <see cref="LeafBisectRefusalReason.NoKeySortsBelowPivot"/>) is the
    /// expensive one: the fallback itself materialises the whole remainder of
    /// the leaf, resident and unsheddable for the life of the activation.
    /// </para>
    /// </summary>
    private void RecordBisectRefusal(LeafBisectRefusalReason reason, LeafSnapshotDetachSeam seam)
    {
        var treeId = state.State.TreeId ?? string.Empty;
        LatticeMetrics.LeafBisectRefusals.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagReason, BisectRefusalTag(reason)),
            new KeyValuePair<string, object?>(LatticeMetrics.TagDetachSeam, DetachSeamTag(seam)),
            LatticeTenantLabel.ForTree(treeId));
    }

    private static string BisectRefusalTag(LeafBisectRefusalReason reason) => reason switch
    {
        LeafBisectRefusalReason.NoSnapshotAttached => "no_snapshot_attached",
        LeafBisectRefusalReason.TooFewRows => "too_few_rows",
        LeafBisectRefusalReason.FrameKeyUnreadable => "frame_key_unreadable",
        LeafBisectRefusalReason.NoKeySortsBelowPivot => "no_key_sorts_below_pivot",
        _ => "none",
    };

    /// <summary>
    /// Projects a detach seam onto the closed vocabulary carried on
    /// <see cref="LatticeMetrics.TagDetachSeam"/>.
    /// <para>
    /// Every member of <see cref="LeafSnapshotDetachSeam"/> has an arm here, and
    /// that is load-bearing rather than tidy: a member with no arm falls through
    /// to <c>none</c>, which is the tag value that means "no frame was ever
    /// attached". A real forfeiture would then be reported as the benign case
    /// this counter exists to distinguish it from, silently and with no missing
    /// series to notice. <c>Every_detach_seam_has_its_own_metric_tag</c> pins
    /// the total mapping so a member added without an arm reddens.
    /// </para>
    /// <para>
    /// Two arms are unreachable in a deployed process and are kept deliberately:
    /// <see cref="LeafSnapshotDetachSeam.UnderlyingRowsAccessor"/>, whose only
    /// producer is reached solely through a test accessor, and
    /// <see cref="LeafSnapshotDetachSeam.RangeHydrationCompleted"/>, which
    /// nothing assigns since issue #2843. Their absence from a scrape is
    /// expected and is not evidence that no frame was consumed; see the
    /// <c>orleans.lattice.leaf.bisect_refusals</c> row in
    /// <c>docs/lattice/metrics.md</c>.
    /// </para>
    /// </summary>
    private static string DetachSeamTag(LeafSnapshotDetachSeam seam) => seam switch
    {
        LeafSnapshotDetachSeam.Clear => "clear",
        LeafSnapshotDetachSeam.KeysAccessor => "keys_accessor",
        LeafSnapshotDetachSeam.EnumerateRowsAccessor => "enumerate_rows_accessor",
        LeafSnapshotDetachSeam.UnderlyingRowsAccessor => "underlying_rows_accessor",
        LeafSnapshotDetachSeam.RangeHydrationCompleted => "range_hydration_completed",
        LeafSnapshotDetachSeam.FrameDecodeFallback => "frame_decode_fallback",
        _ => "none",
    };

    /// <summary>
    /// True while a division of this leaf has published durable intent but has
    /// not yet completed (issue #3265).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Do not simplify this back to <c>SplitState == SplitInProgress</c>.</b>
    /// That was the defect. <see cref="Primitives.SplitState"/> is a monotone
    /// max lattice - <c>Unsplit &lt; SplitInProgress &lt; SplitComplete</c>,
    /// merged with <c>max</c> and never decreasing - so once a leaf completes
    /// its first division it reads <c>SplitComplete</c> for the rest of its
    /// life, and the <c>Merge(SplitInProgress)</c> that opens every later
    /// division is a no-op on it. The field therefore says "complete" while a
    /// second or later division is actually in flight.
    /// </para>
    /// <para>
    /// The consequence was not a stale flag but lost data reachability. Every
    /// site that asks "was a split interrupted?" used the equality test, so for
    /// any leaf that had ever split before, the answer was always no. An
    /// interrupted second division was not resumed; the next overflow fell
    /// through to a fresh <c>SplitAsync</c>, which minted a brand-new sibling
    /// identity from <c>Guid.NewGuid()</c> and spliced it in ahead of the
    /// previous one. The abandoned sibling stayed durable, stayed in the
    /// sibling chain, and kept the WAL materialiser pin it published at birth -
    /// but its separator was overwritten, so nothing ever taught a parent to
    /// route to it. A leaf no descent reaches receives no writes, so it
    /// materialises nothing, so it checkpoints nothing, so its pin can never
    /// advance; and a pin that never advances freezes the shard's trim floor
    /// permanently. Trim is upstream of compaction, so the tree's write-ahead
    /// log then grows with no bound.
    /// </para>
    /// <para>
    /// This unreachability was already documented in this repository before
    /// issue #3265 was raised, by someone solving a different problem:
    /// <c>BPlusLeafGrain.SpanAdmission.cs</c> records that the forwarding
    /// guards "are therefore dead code exactly on the leaves that have split
    /// most, which is the opposite of the population that needs them", and
    /// keys span admission off the declared span to route around it. That
    /// workaround was applied at one seam; the ratchet itself was never fixed
    /// and every recovery guard was left carrying it. This predicate fixes the
    /// remaining sites rather than routing around them again.
    /// </para>
    /// <para>
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.SplitInFlight"/> is the discriminator, and it
    /// is a dedicated field rather than an inference because every field that
    /// could have been inferred from is overloaded. <c>OldNextSibling</c> is a
    /// verbatim copy of <c>NextSibling</c>, so it is null during a division of
    /// a leaf with no successor; <c>SplitSiblingId</c> and <c>SplitKey</c> are
    /// nulled by the absorbed-boundary clear on the reclaim path. Conjoining
    /// overloaded terms inherits every overload rather than cancelling any, so
    /// only a field no other concern writes can answer this question. The
    /// legacy marker is still honoured so a division already in flight at
    /// upgrade time is recovered rather than stranded by the fix.
    /// </para>
    /// </remarks>
    private bool HasInterruptedSplit
        => state.State.SplitInFlight
            || state.State.SplitState == Primitives.SplitState.SplitInProgress;

    /// <summary>
    /// Whether a completed division is still unacknowledged by the shard root
    /// (issue #4795). Unlike <see cref="HasInterruptedSplit"/> there is nothing
    /// left to migrate; only the separator still has to reach a parent.
    /// </summary>
    private bool HasUnlinkedSplit => state.State.UnlinkedSplitSiblingId is not null;

    private bool NeedsSplitRecovery => HasInterruptedSplit || HasUnlinkedSplit;

    private SplitResult UnlinkedSplitResult() => new()
    {
        PromotedKey = state.State.UnlinkedSplitKey!,
        NewSiblingId = state.State.UnlinkedSplitSiblingId!.Value,
        ChildIsLeaf = true,
        Donor = context.GrainId,
    };

    /// <inheritdoc />
    public async Task AcknowledgeSplitLinkRecordedAsync(GrainId siblingId)
    {
        // A checkpoint flush can synchronously run a snapshot recheck while a
        // foreground split still owns this gate. That capture may link this
        // donor's split before returning to the split that owns the gate; waiting
        // here would make the outer split wait on its own gate. Issue #6570: the
        // acknowledgement is not dropped, though - nothing guarantees a later
        // operation re-surfaces it, so the sibling's marker would stay open. It is
        // re-driven on its own interleaving turn once the gate is free.
        if (!_splitGate.Wait(0))
        {
            DeferSplitAcknowledgement(siblingId);
            return;
        }

        try
        {
            await AcknowledgeSplitLinkUnderGateAsync(siblingId);
        }
        finally
        {
            _splitGate.Release();
        }
    }

    private async Task AcknowledgeSplitLinkUnderGateAsync(GrainId siblingId)
    {
        if (state.State.UnlinkedSplitSiblingId != siblingId)
        {
            return;
        }

        // Epic #5605, member 2: re-drives a split marker close that failed at
        // completion. A no-op (one marker read) when the close already landed.
        // #5837, L3 and #6570: an unsettled close keeps the obligation in every
        // mode; the split re-surfaces and the shard root's link re-drives it.
        // Retiring it here would strand the sibling's marker open for ever.
        if (!await CloseSplitHandOffAsync(siblingId))
        {
            // The shard root does not link the same division twice in one run, so ask again later.
            if (_divisionWatchdog is null)
            {
                TryArmDivisionWatchdog(DivisionWatchdogInitialDelay);
            }

            return;
        }

        state.State.UnlinkedSplitSiblingId = null;
        state.State.UnlinkedSplitKey = null;
        await PersistAsync();
    }

    /// <summary>
    /// Issue #6570: records an acknowledgement that arrived while the split gate
    /// was held and dispatches at most one one-shot interleaving turn that waits
    /// for the gate and applies it. The wait is on a separate turn, so it cannot
    /// deadlock a split nested under the holder (#4918). With no grain runtime
    /// (a unit-test harness) nothing is dispatched and the durable obligation
    /// re-surfaces on the next write, as before.
    /// </summary>
    private void DeferSplitAcknowledgement(GrainId siblingId)
    {
        _pendingSplitAcknowledgement = siblingId;
        if (_splitAcknowledgementRedrive is not null)
        {
            return;
        }

        try
        {
            // The callback cannot run before this assignment: it is queued on the
            // activation and the current turn does not yield before it.
            _splitAcknowledgementRedrive = this.RegisterGrainTimer(
                _ => RedriveSplitAcknowledgementAsync(),
                new GrainTimerCreationOptions(TimeSpan.Zero, Timeout.InfiniteTimeSpan) { Interleave = true });
        }
        catch
        {
            _splitAcknowledgementRedrive = null;
        }
    }

    private async Task RedriveSplitAcknowledgementAsync()
    {
        try
        {
            await _splitGate.WaitAsync();
            try
            {
                while (_pendingSplitAcknowledgement is { } siblingId)
                {
                    _pendingSplitAcknowledgement = null;
                    await AcknowledgeSplitLinkUnderGateAsync(siblingId);
                }
            }
            finally
            {
                _splitGate.Release();
            }
        }
        finally
        {
            System.Threading.Interlocked.Exchange(ref _splitAcknowledgementRedrive, null)?.Dispose();
        }
    }

    /// <param name="ownMutationScopes">
    /// How many of this leaf's mutation scopes the caller holds: <c>1</c> when a
    /// mutation divides the leaf after applying its rows, <c>0</c> otherwise. The
    /// division waits for every other mutation admitted before its head capture
    /// (issue #5706).
    /// </param>
    private async Task<SplitResult?> SplitAsync(int ownMutationScopes)
    {
        _divisionWaits = false;
        _divisionOwed = false;
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;

        // Issue #4795. A completed division whose separator the shard root has
        // not acknowledged is handed back before another begins: a second
        // division would overwrite the single record and strand the first.
        if (!HasInterruptedSplit && HasUnlinkedSplit)
        {
            return UnlinkedSplitResult();
        }

        // Issue #3265. A split whose intent is already durable must be RESUMED,
        // never re-minted.
        //
        // Everything below this guard mints a brand-new sibling identity from
        // Guid.NewGuid(), splices it into the doubly-linked sibling chain, and
        // persists - and it used to do so unconditionally. A second call
        // against a leaf whose previous split had persisted its intent but not
        // finished therefore did not resume that split; it started another one.
        // The abandoned sibling is not rolled back by that, because nothing
        // rolls it back: it stays durable, stays spliced into the chain (the
        // new attempt captures it as OldNextSibling and the completing sibling
        // re-links to it), and keeps the WAL materialiser pin it published at
        // birth. What it loses is the only thing that was still outstanding -
        // the separator that would have taught a parent to route to it - so it
        // ends up reachable by sibling walk and unreachable by descent.
        //
        // A leaf in that state can never advance its pin: no descent reaches
        // it, so no write routes to it, so it materialises nothing and
        // checkpoints nothing. Both dispositions of such a pin wedge the tree -
        // at -1 the block-pin branch stops the trim tree-wide, and at >= 0 it
        // freezes the durable offset floor - and trim is upstream of
        // compaction, so the tree's write-ahead log then grows with no bound.
        // Repeated attempts stack: each one mints another leaf declaring the
        // SAME [splitKey, High) window and splices it in ahead of the last,
        // which is why the observed damage was several unparented leaves all
        // claiming one range.
        //
        // The discriminator is LeafNodeState.SplitInFlight, an explicit durable
        // marker, and it has to be explicit. SplitState cannot serve: it is a
        // monotone max lattice (Unsplit < SplitInProgress < SplitComplete), so
        // once a leaf has completed any split it reads SplitComplete for the
        // rest of its life and Merge(SplitInProgress) cannot move it back. A
        // guard on SplitState would therefore be dead after the first split -
        // precisely for the long-lived, frequently splitting leaves that
        // accumulate this damage.
        //
        // Nor can it be inferred from the fields written beside the intent.
        // OldNextSibling is a verbatim copy of NextSibling, so it is null
        // during a division of a leaf that has no successor - reachable by
        // splitting and then absorbing the rightmost successor through the
        // reclaim widen path. SplitSiblingId and SplitKey are nulled by the
        // absorbed-boundary clear on that same path. Conjoining those terms
        // inherits both blind spots instead of cancelling either, so the marker
        // is a field no other concern writes. See LeafNodeState.SplitInFlight.
        if (HasInterruptedSplit)
        {
            ResolveLogger()?.LogWarning(
                "Leaf {LeafId} was asked to split again while a previous division to sibling {SiblingId} at key "
                + "'{SplitKey}' is still in flight; resuming that division instead of minting a second sibling. "
                + "Minting one would strand the earlier sibling in the chain with no parent routing to it.",
                context.GrainId,
                state.State.SplitSiblingId,
                state.State.SplitKey ?? "(none)");

            // Null heads: CompleteSplitAsync captures the current per-partition
            // WAL heads itself when it is resumed rather than driven inline,
            // which is the same path activation recovery takes.
            return await CompleteSplitAsync(null);
        }

        if (await IsDonorStillDividingAsync())
        {
            _divisionOwed = true;
            return null;
        }

        // Only the median key is needed to pivot the split. Asking the cache's
        // ordered key view for it looks free - it reads as a projection over an
        // in-memory dictionary - but Keys calls HydrateAll() first, so placing
        // the cut used to require materialising every row in the leaf. That is
        // self-defeating on exactly the leaves this exists to divide: the
        // larger the leaf, the more certain the hydration fails, and division
        // is the only thing that would have made it smaller (issue #2771).
        //
        // Take the pivot from the frame's ordinal index instead, which decodes
        // one key and no payload.
        //
        // The fallback is the old path. Its cost is NOT uniform, and it is
        // decided by whether a frame is still attached (issue #2856). When the
        // refusal is NoSnapshotAttached no frame is attached, so every row is
        // already resident and the ordered view materialises nothing - whether
        // no frame was ever attached (a leaf replayed from the WAL) or an
        // earlier whole-leaf operation already consumed it. In the second case
        // the cost was paid by that earlier operation, which the detach seam
        // names; this seam merely observes it. TooFewRows is frame-attached but
        // cheap because the fallback materialises at most one row. The expensive
        // refusals are the frame-attached cases that still have rows to
        // materialise (FrameKeyUnreadable, NoKeySortsBelowPivot): there Keys
        // below materialises the whole remainder of the leaf and detaches the
        // frame, unsheddable for the life of the activation, on precisely the
        // oversized leaf that can least afford it. That is why the refusal is
        // metered with its reason and the detaching seam rather than merely taken.
        if (!Cache.TryGetBisectingKeyWithoutHydrating(out var splitKey, out var refusalReason))
        {
            // Recorded before the fallback runs, because on a frame-attached
            // refusal the fallback detaches the frame and overwrites
            // LastDetachSeam with its own surface. Read afterwards it would
            // report the division itself rather than the frame's true state at
            // the refusal.
            RecordBisectRefusal(refusalReason, Cache.LastDetachSeam);

            var keys = Cache.Keys;
            int mid = keys.Count() / 2;
            splitKey = keys.ElementAt(mid);
        }

        // Admissibility. A pivot has to fall strictly inside this leaf's own
        // declared range, because the division hands [Low, pivot) to the donor
        // and [pivot, High) to the sibling: a pivot equal to Low leaves the
        // donor owning nothing, and one at or past High leaves the sibling
        // owning nothing. Either half is then a leaf that still holds rows and
        // still answers reads, but that no routing descent can ever select,
        // because every descent tests a key against exactly this range. Writes
        // land on the real custodian while reads can be served the marooned
        // copy, which is a torn read that never heals (issue 3117).
        //
        // The pivot comes from the row set, not from the range, so it is only
        // as sound as the row set is. A leaf can legitimately hold rows outside
        // its own span: the span-admission forward is deliberately fail-open
        // (see BPlusLeafGrain.SpanAdmission.cs), and a cross-shard migration
        // grafts rows before the range fixup lands. Bisecting such a leaf can
        // therefore return an out-of-span key, and did.
        if (!IsAdmissibleSplitPivot(splitKey))
        {
            splitKey = TryFindAdmissibleSplitPivot();
            if (splitKey is null)
            {
                // Every row is out of span, so there is nothing here this leaf
                // owns to divide. Declining is safe and self-correcting: the
                // orphan rows drain to their real custodians, after which the
                // leaf is either under threshold or divisible.
                RecordSplitAttempt(LatticeMetrics.LeafSplitNoAdmissiblePivot);
                ResolveLogger()?.LogWarning(
                    "Leaf {LeafId} is over capacity with {RowCount} rows but no admissible split pivot inside its "
                    + "declared range [{Low}, {High}); declining the division rather than minting a leaf that owns "
                    + "no key range.",
                    context.GrainId,
                    Cache.Count,
                    state.State.LowKeyInclusive ?? "(unbounded)",
                    state.State.HighKeyExclusive ?? "(unbounded)");
                return null;
            }
        }

        // Issue #6972: the row takes the prepares this division moves, and has a size limit.
        _divisionAwaitsPrepares = DivisionAwaitsPrepares(splitKey);
        if (_divisionAwaitsPrepares)
        {
            _divisionOwed = true;
            RecordSplitAttempt(LatticeMetrics.LeafSplitCommitsInFlight);
            return null;
        }

        // The read this division waits for has not run yet, so it need not look at the log again.
        if (_divisionAwaitsRead && _interleavedTimerDrive is not null)
        {
            PutDivisionOff();
            return null;
        }

        // Snapshot the WAL head per partition before the split's
        // intent is persisted. Under multi-partition replay every
        // partition has its own offset space, so the sibling's per-
        // partition replay-from-zero must be bounded by the matching
        // partition's head; a single scalar would conflate them.
        var treeId = state.State.TreeId;
        long[]? walHeadsAtSplit = null;
        long[]? closeHeads = null;
        long[]? readFrom = null;
        if (!string.IsNullOrEmpty(treeId))
        {
            // #5837, rule D: armed before the heads, so every own moved-key record
            // allocated after them is noted for the sibling's close.
            ArmSplitCloseWindow(splitKey);
            var (heads, cut, cutReader) = await CaptureSplitCutAsync(treeId);
            walHeadsAtSplit = heads;
            closeHeads = heads;

            // #5837, D4 and V: the view is read after the cut and overlaps the drain
            // below; it is evaluated only after the drain, against the frontier the drain
            // leaves (V1), and a declined drain discards it (V2).
            var cutView = cut is not null ? ReadLiveAdvanceHandOffAsync() : null;

            // Issue #5706. The heads become the sibling's read position, and this
            // leaf narrows to the split key before the division completes. A commit
            // admitted before the capture may hold a record below the heads that
            // this leaf has not applied yet; if the activation died after the narrow,
            // this leaf's replay would skip it as out of span and the sibling's would
            // start above it. So every such commit applies before the division
            // begins. Nothing is persisted yet, so a drain that does not finish
            // puts the division off.
            if (!await DrainMutationsAdmittedBeforeAsync(ownMutationScopes))
            {
                _appendFence?.DisarmSplitWindow();
                PutDivisionOff();
                return null;
            }

            // Issue #5752. The drain covers this activation's own commits only. A
            // record of the moved range that another author appended below the heads
            // - another shard's range-delete walk, a duplicate activation's append -
            // and that this leaf has not replayed yet would be skipped by the sibling
            // starting at the heads and, once this leaf narrows, by this leaf too. So
            // neither leaf's read position may pass how far this leaf has replayed,
            // read now, before the intent is persisted: until then the leaf still
            // declares the whole range, so its replay applies every such record rather
            // than stepping past it. The same capped heads advance this leaf's own
            // checkpoint (issue #5756), which a record of the range it keeps would
            // otherwise be skipped by in the same way; where it has a frontier, that
            // advance is a no-op.
            readFrom = ProvenReadPositions(HeadsAsCheckpoints(walHeadsAtSplit));
            walHeadsAtSplit = CapAtOwnReadFrontier(HeadsAsCheckpoints(walHeadsAtSplit));
            var view = cutView is null ? null : await cutView;
            if (cut is not null)
            {
                UpliftSplitHintsFromCut(walHeadsAtSplit, cut, cutReader, view, readFrom);
            }

            // Issue #7042. In a partition without a position the head would be passed on over
            // records this leaf has not read, and over a range delete it holds back the new leaf
            // would never hear of it. So the leaf reads the log first and divides afterwards.
            // The read runs at once: the leaf grows until then. It ends at the last record the cut
            // names, unless a hand-off is open: the drive would then wait for that to close.
            _divisionAwaitsRead = HasUnappliedRangeDelete() || LacksReadPosition(walHeadsAtSplit, heads);
            if (_divisionAwaitsRead)
            {
                _appendFence?.DisarmSplitWindow();
                PutDivisionOff();
                await DispatchTimerDriveAsync(heads.Length, OwedReadArm, cutFirst: IsCutUsable(view, in cutReader, out _));
                return null;
            }
        }

        var priorSplitState = state.State.SplitState;
        var priorSplitKey = state.State.SplitKey;
        var priorSiblingId = state.State.SplitSiblingId;
        var priorOldNext = state.State.OldNextSibling;
        var priorInFlight = state.State.SplitInFlight;
        state.State.SplitState = state.State.SplitState.Merge(Primitives.SplitState.SplitInProgress);
        state.State.SplitKey = splitKey;
        state.State.SplitSiblingId = grainFactory.GetGrain<IBPlusLeafGrain>(Guid.NewGuid()).GetGrainId();
        state.State.OldNextSibling = state.State.NextSibling;

        // Issue #3265. The unambiguous record that a division is outstanding.
        // It is set here and cleared only in CompleteSplitAsync, in the SAME
        // persist as the intent above - a marker written in a later write
        // would leave a window whose crash is exactly the case it exists to
        // survive. Every other field on these four lines is overloaded: the
        // ratchet cannot move on a leaf that has split before, and both
        // OldNextSibling and SplitSiblingId have reachable nulls during an
        // in-flight division. See LeafNodeState.SplitInFlight.
        state.State.SplitInFlight = true;
        _handedOver = null;

        // #5837, O1-O4: under the pre-arm gate the sibling's marker opens concurrently with
        // the intent persist, since it need only precede the sibling's birth; the birth
        // awaits both and is skipped if either faults (O1). A persist that fails reverts
        // the intent in memory, so a retry mints a new sibling (O2); an ambiguous one that
        // landed is resumed from durable state as any other (O3). The open's row on a
        // sibling never born is left behind, one per failed persist, and holds nothing
        // (O4).
        var siblingToOpen = state.State.SplitSiblingId!.Value;
        var open = IsPreArmGateOpen() ? OpenSplitHandOffAsync(siblingToOpen) : null;
        try
        {
            await PersistAsync();
        }
        catch when (open is not null)
        {
            state.State.SplitState = priorSplitState;
            state.State.SplitKey = priorSplitKey;
            state.State.SplitSiblingId = priorSiblingId;
            state.State.OldNextSibling = priorOldNext;
            state.State.SplitInFlight = priorInFlight;

            // A cache that heard of the division has dropped the rows it was to move, and
            // would take their absence for final. A new epoch makes it fetch them again.
            _deliveryEpoch = 0;
            BumpLocalRevision();
            _appendFence?.DisarmSplitWindow();
            await ObserveFaultAsync(open!);
            throw;
        }

        if (open is not null)
        {
            // E4: the open's row is kept only now that both the open and the persist completed.
            var openedRow = await open;
            _siblingMarkerOpened = siblingToOpen;
            _siblingMarkerRow = openedRow is null ? null : (siblingToOpen, openedRow);
        }

        LatticeMetrics.LeafSplits.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            LatticeTenantLabel.ForTree(state.State.TreeId ?? string.Empty));
        _splitCloseHeads = closeHeads;
        _splitReadPositions = readFrom;
        return await CompleteSplitAsync(walHeadsAtSplit);
    }

    /// <summary>The split's raw heads, handed from <c>SplitAsync</c> to the completion it starts (#5837, rule D).</summary>
    private long[]? _splitCloseHeads;

    /// <summary>The sibling whose marker the intent persist's overlapped open opened (#5837, O1), until its birth.</summary>
    private GrainId? _siblingMarkerOpened;

    /// <summary>Awaits <paramref name="task"/> for its fault only, so a failure already being thrown is not masked.</summary>
    private static async Task ObserveFaultAsync(Task task)
    {
        try
        {
            await task;
        }
        catch
        {
            // Observed; the persist's failure is the one thrown.
        }
    }

    /// <summary>
    /// The split's heads, with the consistent cut (#5837, D4) when this activation stamps
    /// pre-arm: each partition's readable head read in one turn with the bounds the leaf
    /// must have read past. Any failure - a partition on an earlier build among them -
    /// reads the heads alone, which the caller caps at the leaf's own frontier as before.
    /// </summary>
    private async Task<(long[] Heads, WalSplitCut[]? Cut, WalAppendStamp Reader)> CaptureSplitCutAsync(string treeId)
    {
        if (IsPreArmGateOpen() && _appendFence is not null && !_carriedClosesRead)
        {
            // #5851, LA4: an activation that has not yet read its view would take a reader
            // carrying none of the closes its marker carries, and the view read after the
            // cut would cap the hint on the mismatch. Read it once, first; a close recorded
            // after this read still mismatches, and the cut is still capped on it.
            await ReadLiveAdvanceHandOffAsync();
        }

        if (IsPreArmGateOpen() && _appendFence is { } fence && fence.TryGetCutReader(out var reader))
        {
            try
            {
                var partitions = Math.Max(1, (await GetOptionsAsync()).WalPartitions);
                var cut = new WalSplitCut[partitions];
                await ReadConsistentCutAsync(treeId, reader, cut, new Task<WalSplitCut>[partitions]);
                var heads = new long[partitions];
                for (var p = 0; p < partitions; p++)
                {
                    heads[p] = cut[p].Head;
                }

                return (heads, cut, reader);
            }
            catch (Exception ex)
            {
                ResolveLogger()?.LogDebug(
                    ex,
                    "Leaf {LeafId}: could not read its split's consistent cut; its heads are capped at its own frontier (#5837).",
                    context.GrainId);
            }
        }

        return (await CaptureWalHeadsByPartitionAsync(treeId), null, default);
    }

    /// <summary>
    /// Raises each capped split hint in <paramref name="hints"/> to its partition's cut head
    /// (#5837, D4) where this leaf's applied frontier, read after the drain (V1), is at or
    /// above every bound the cut and the view read after it hold: another author's records
    /// and the stale highs of the closes <paramref name="reader"/> carried, the shared
    /// watermark, and every close head on the leaf's and the shard's markers. Nothing is
    /// raised while a hand-off is open on the leaf, or when the view shows a donor close
    /// the cut's reader did not carry, nor where a write of this leaf failed and may be in the
    /// log: the cut leaves the leaf's own records out, and this one is not in its rows (#7075).
    /// </summary>
    private void UpliftSplitHintsFromCut(long[] hints, WalSplitCut[] cut, WalAppendStamp reader, LiveAdvanceHandOff? view, long[]? readFrom = null)
    {
        if (!IsCutUsable(view, in reader, out var handOff) || hints.Length != cut.Length)
        {
            return;
        }

        var low = state.State.LowKeyInclusive;
        var high = state.State.HighKeyExclusive;
        for (var p = 0; p < hints.Length; p++)
        {
            if (_appendFence?.MayHoldUnappliedAppend(p) == true)
            {
                NoteReportedBoundCatchUp(p, hints.Length, cut[p].Head - 1);
                continue;
            }

            // W2: every cap is read from this cut and this view, in this turn; a catch-up
            // that passed an earlier value of one is never remembered as passing it now.
            var raised = CutAdvanceTarget(p, hints.Length, GetCurrentCheckpointForPartition(p), in cut[p], handOff, low, high, out _);
            if (raised >= 0)
            {
                hints[p] = Math.Max(hints[p], raised);
                if (readFrom is not null)
                    readFrom[p] = hints[p];
            }
        }
    }

    /// <summary>
    /// Test seam: the D4 hint a split taken now would hand its sibling at each partition,
    /// from <paramref name="cut"/> and a fresh marker view, read as the split reads them
    /// (#5851, W2), starting from <paramref name="hints"/>. Notes any catch-up owed, as the
    /// split does. Returns <paramref name="hints"/>, raised where the cut allows.
    /// </summary>
    internal async Task<long[]> UpliftSplitHintsForTestAsync(long[] hints, WalSplitCut[] cut)
    {
        if (_appendFence is not { } fence || !fence.TryGetCutReader(out var reader))
        {
            return hints;
        }

        UpliftSplitHintsFromCut(hints, cut, reader, await ReadLiveAdvanceHandOffAsync());
        return hints;
    }

    /// <summary>
    /// The read position a leaf born now may take from WAL heads read now (issue #5760):
    /// per partition, the head minus one. A head is exclusive - the next offset the log
    /// will assign - while a checkpoint is inclusive - the leaf replays every record
    /// above it - so a head stamped as it is would skip the record first allocated at
    /// it, which, written by another author, no leaf would then apply. At most one
    /// record is re-applied instead, which last-writer-wins makes idempotent. A head of
    /// 0 becomes -1, the "nothing applied" sentinel.
    /// </summary>
    internal static long[] HeadsAsCheckpoints(long[] heads)
    {
        var checkpoints = new long[heads.Length];
        for (var p = 0; p < checkpoints.Length; p++)
        {
            checkpoints[p] = heads[p] - 1;
        }

        return checkpoints;
    }

    /// <summary>
    /// A copy of <paramref name="heads"/> - already in checkpoint space, see
    /// <see cref="HeadsAsCheckpoints"/> - with each lowered to this leaf's projection
    /// checkpoint for that partition (issue #5752). Both are inclusive checkpoints - a
    /// leaf replays every record above its own - so a record at the checkpoint plus one,
    /// the first this leaf has not applied, is replayed by a leaf that starts there. A partition
    /// in which this leaf knows no position gets -1: unless its cut proves that the leaf holds
    /// everything there, the leaf reads it before it divides (issue #7042).
    /// </summary>
    private long[] CapAtOwnReadFrontier(long[] heads)
    {
        var capped = new long[heads.Length];
        for (var p = 0; p < capped.Length; p++)
        {
            // The frontier is in memory - the projection checkpoint, pending or
            // persisted - so it includes this activation's replay to its barrier. A leaf
            // born by a division knows where to start before it has read anything.
            capped[p] = Math.Min(heads[p], ReadFrontierOrBirthHint(p, capped.Length));
        }

        return capped;
    }

    /// <summary>
    /// Whether <paramref name="positions"/> names none in a partition whose log has records: the
    /// partition was empty when this leaf opened or was born, and holds something since that the
    /// leaf may not have. A new leaf that was told so would read the log from its start, and its
    /// pin would keep the log from being trimmed (#3094).
    /// </summary>
    private static bool LacksReadPosition(long[] positions, long[] heads)
    {
        for (var p = 0; p < positions.Length; p++)
        {
            if (positions[p] < 0 && heads[p] > 0)
                return true;
        }

        return false;
    }

    /// <summary>
    /// Captures the current WAL head offset across every partition for
    /// the leaf's tree. Returns a non-null array whose length is the
    /// configured <see cref="LatticeOptions.WalPartitions"/>; entry
    /// <c>i</c> is the head of partition <c>i</c> at capture time.
    /// </summary>
    private async Task<long[]> CaptureWalHeadsByPartitionAsync(string treeId)
    {
        var options = await GetOptionsAsync();
        var partitionCount = Math.Max(1, options.WalPartitions);
        if (partitionCount == 1)
        {
            // Common single-partition shape: skip the WhenAll plumbing.
            var coordinator = grainFactory.GetGrain<ILeafReplayCoordinatorGrain>(
                $"{treeId}/0");
            return [await coordinator.GetHeadOffsetAsync(CancellationToken.None)];
        }

        // Each partition's head lives on an independent coordinator grain,
        // so the reads have no ordering dependency - fan them out in
        // parallel instead of awaiting each one serially. On the split
        // fast-path this turns an O(WalPartitions) round-trip chain into a
        // single round-trip's worth of wall-clock latency.
        var tasks = new Task<long>[partitionCount];
        for (var p = 0; p < partitionCount; p++)
        {
            var coordinator = grainFactory.GetGrain<ILeafReplayCoordinatorGrain>(
                $"{treeId}/{p}");
            tasks[p] = coordinator.GetHeadOffsetAsync(CancellationToken.None);
        }
        return await Task.WhenAll(tasks);
    }

    /// <summary>
    /// Completes (or resumes) a split whose intent has already been persisted.
    /// Safe to call multiple times - MergeEntriesAsync is idempotent (LWW merge).
    /// On the recovery path (caller does not hold captured WAL heads) the
    /// optional <paramref name="walHeadsAtSplit"/> is omitted and no read
    /// position is applied to either leaf (issue #5706): heads read now could lie
    /// above a commit admitted before them and not yet applied, which a recovery
    /// cannot drain, so the sibling replays its range from the log's start.
    /// <paramref name="walHeadsAtSplit"/> is the read position of both leaves, one
    /// below the heads read (issue #5760) and capped at this leaf's replay frontier
    /// (issues #5752 and #5756).
    /// </summary>
    private async Task<SplitResult> CompleteSplitAsync(long[]? walHeadsAtSplit = null)
    {
        // #5837, rule D: the raw heads of the split this activation began; a resumed
        // division has none, and its donor closes by rule R.
        var closeHeads = _splitCloseHeads;
        _splitCloseHeads = null;
        var readFrom = _splitReadPositions;
        _splitReadPositions = null;
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;
        // Register this completion as in flight for as long as this call is
        // suspended inside the method body (issue #2967). The scope disposes on
        // every exit - return or throw - so a division that hangs at an await
        // and never resumes keeps its registry entry, which is exactly what
        // makes the wedge visible on LeafSplitCompletionOldestAge. Both the
        // forward caller (SplitAsync) and the recovery caller
        // (CompleteRecoverySplitUnderGateAsync) reach the completion through
        // here, so both are covered by this single seam.
        using var completionScope = LatticeMetrics.EnterLeafSplitCompletion(state.State.TreeId ?? string.Empty);
        var splitKey = state.State.SplitKey!;
        var siblingId = state.State.SplitSiblingId!.Value;
        var donorPreSplitHigh = state.State.HighKeyExclusive;
        var newLeaf = grainFactory.GetGrain<IBPlusLeafGrain>(siblingId);
        var splitDiag = AwaitDiagnostics.Enabled ? "sibling=" + siblingId : null;

        // The recovery path has no heads (issue #5706). Heads read now would lie
        // above any commit this activation admitted before them and has not applied
        // yet, and the recovery cannot drain those: a mutation waiting for the gate
        // this completion holds is one of them. So a resumed division gives the
        // sibling no read position, and it replays its range from the log's start,
        // and the donor keeps its own; both see every record they own.
        long[]? resolvedHeads = walHeadsAtSplit;

        var oldNextId = state.State.OldNextSibling;

        // Seed every birth-time metadata slot on the sibling in one
        // round-trip: tree id, shard index, ownership key range, and the
        // next/prev sibling pointers. This replaces five separate gated
        // setter RPCs (each its own gate acquire + WriteStateAsync) with a
        // single gate acquire and a single persist on the sibling.
        //
        // The sibling inherits this leaf's binding verbatim, so a donor that
        // is itself unbound mints an unbound sibling - which is how a single
        // unseeded node propagates across a key range (issue #1744). Surface
        // it rather than passing it on silently; the shard root re-binds both
        // on the next typed CRDT write routed to them, so this is a warning
        // and not a fault.
        if (string.IsNullOrEmpty(state.State.TreeId))
        {
            ResolveLogger()?.LogWarning(
                "Leaf {LeafId} is splitting with no tree id bound, so its new sibling {SiblingId} inherits an "
                + "unbound tree id and will reject typed CRDT writes until the owning shard root re-binds it.",
                context.GrainId,
                siblingId);
        }

        // The witness for the moved keys rides the sibling's birth write below.
        using (AwaitDiagnostics.Begin("leaf.split.witness-hydrate", context.GrainId, splitDiag))
        {
            await EnsureTerminalWitnessHydratedAsync();
        }
        var spanRouting = SpanRoutingForSibling();
        var besideABatch = HoldsUndecidedWorkFrom(splitKey);
        var openAtBirth = BatchesOpenFrom(splitKey, alsoTold: true);
        var waiting = OldestWaiting(openAtBirth);
        var stillNeeded = ChangesStillNeeded(splitKey, openAtBirth, waiting);
        if (stillNeeded is { Length: > 0 })
            openAtBirth = [.. openAtBirth ?? [], .. stillNeeded];
        var settledAtBirth = SettledBefore(readFrom, splitKey, openAtBirth, unnamed: stillNeeded is null ? waiting.Keys : []);
        var siblingInit = new SiblingInitialization
        {
            SplitBirth = true,
            SpanShard = spanRouting.Shard,
            SpanGeneration = spanRouting.Generation,
            TreeId = state.State.TreeId!,
            ShardIndex = state.State.ShardIndex,
            LowKeyInclusive = splitKey,
            HighKeyExclusive = donorPreSplitHigh,
            NextSibling = oldNextId,
            PrevSibling = context.GrainId,

            // #6944: the parent that links the sibling is almost always this leaf's own.
            ParentId = state.State.ParentId,

            // The moved-away seal rides the existing round-trip rather than a call
            // of its own, and it is armed here - before the transfer loop below
            // makes any migrated row visible on the sibling - for exactly the
            // reason TransferShadowMarkersToSiblingAsync is ordered ahead of
            // MergeEntriesAsync. A sibling that received rows before the seal would
            // serve migrated orphans in the gap. Issue 3121.
            MovedAwaySlots = state.State.MovedAwaySlots is { Length: > 0 } sealedSlots
                ? sealedSlots
                : null,
            MovedAwayVirtualShardCount = state.State.MovedAwayVirtualShardCount,

            // The donor's clock (issue #4522), so the sibling stamps every later
            // write above every prepare the donor minted for its keys.
            DonorClock = state.State.Clock,
            // The heads captured above ride this same round-trip so the
            // sibling's birth pin can publish a real offset rather than the
            // "-1" sentinel (issue #3094). They are the identical values
            // SetCheckpointOffsetHintsAsync stamps below, so the pin and the
            // sibling's projection checkpoint start life in agreement.
            WalHeadsAtBirth = resolvedHeads,
            AwaitsBirthHint = resolvedHeads is not null,
            ReadPositionsAtBirth = besideABatch ? null : readFrom,
            LogEndsAtBirth = besideABatch ? LogEndsBesideABatch(readFrom) : state.State.LogEndsAtBirth,

            // The donor's applied-terminal witnesses for the moved keys (issue
            // #4545), adopted before any migrated row or shadow marker reaches the
            // sibling, so a delayed marker for a saga whose terminal the donor
            // already applied to one of those keys is recognised there too.
            TerminalWitnesses = CollectTerminalWitnessesForSibling(splitKey),
            BatchesOpenElsewhere = BatchesOpenElsewhereFrom(splitKey),
            BatchesOpenAtBirth = openAtBirth,
            SettledAtBirth = settledAtBirth,
            CarriedPreparesUpTo = CaptureCarriedPreparesUpTo(),
            SettledChangesInRows = SettledChangesInRowsFrom(splitKey, settledAtBirth, waiting),
            SettledChangesOfDeletedKeys = SettledChangesFrom(splitKey),
            DividesOnAfterMerge = state.State.DividesOnAfterMerge,
        };

        // What the sibling has a marker for or needs none for, so that no key is marked twice. In a resumed
        // division a key without a row may have left before.
        var marked = walHeadsAtSplit is null ? null : DeletesOfAbsentKeys(splitKey, donorPreSplitHigh);

        // Epic #5605, member 2: the split's hand-off marker opens on the sibling
        // before its birth, so the sibling is held from its first moment; a resume
        // re-runs this, which opens a marker a split begun with the gate closed lacks.
        if (_siblingMarkerOpened == siblingId)
        {
            // #5837, O1: opened with the intent persist, which this birth awaited.
            _siblingMarkerOpened = null;
        }
        else
        {
            // E1: a resumed or eager split's open is not kept; its close reads the marker.
            _siblingMarkerRow = null;
            using (AwaitDiagnostics.Begin("leaf.split.open-marker", context.GrainId, splitDiag))
            {
                await OpenSplitHandOffAsync(siblingId);
            }
        }

        // The sibling is being created here, so its first row write carries a
        // create intent naming it (issue #4654).
        using (LatticeNewLeafIntentContext.BeginScope(siblingId))
        using (AwaitDiagnostics.Begin("leaf.split.init-sibling", context.GrainId, splitDiag))
        {
            await newLeaf.InitializeSiblingAsync(siblingInit);
        }

        // Issue #4775: durable intent names the sibling for recovery, but a
        // chain pointer must not name it until its birth row exists. Otherwise
        // an interleaved scan reaches an unadmitted rowless leaf and the #4654
        // gate correctly fails it closed. Persist the link before removing
        // any donor rows, so a crash cannot strand a transferred batch.
        _rowsMayBeAway = true;
        StopDriveBeforeRowsLeave();
        if (state.State.NextSibling != siblingId)
        {
            if (walHeadsAtSplit is null)
            {
                await LiftSealsLiftedSinceBirthAsync(newLeaf);
            }

            var previousNext = state.State.NextSibling;
            state.State.NextSibling = siblingId;
            _isStoringDivisionLink = true;
            try
            {
                using (AwaitDiagnostics.Begin("leaf.split.persist-link", context.GrainId, splitDiag))
                {
                    await PersistAsync();
                }
            }
            catch
            {
                state.State.NextSibling = previousNext;
                throw;
            }
            finally
            {
                _isStoringDivisionLink = false;
            }
        }

        // Reverse traversal must not expose an unborn sibling either. The
        // fixup is idempotent on recovery and still precedes every transfer. A resumed
        // division can meet a sibling that has divided since: the leaf before the old
        // successor is then that sibling's own new half, which has set this link (#7084).
        if (oldNextId is { } oldNext
            && (walHeadsAtSplit is not null || await newLeaf.GetNextSiblingAsync() is not { } behindSibling || behindSibling == oldNext))
        {
            using (AwaitDiagnostics.Begin("leaf.split.set-prev", context.GrainId, splitDiag))
            {
                await grainFactory.GetGrain<IBPlusLeafGrain>(oldNext).SetPrevSiblingAsync(siblingId);
            }
        }

        // Migrate the >= splitKey rows in bounded batches rather than in one
        // pass. The single pass read them through Cache.EnumerateRows(), which
        // - like Keys - calls HydrateAll() first, so it materialised the whole
        // leaf, built a dictionary holding the entire right half, and handed
        // that to MergeEntriesAsync to be deep-copied: three whole-leaf-scale
        // costs alive at once, on a leaf already known to be oversized.
        //
        // The third of those costs is now gone outright rather than bounded:
        // MergeEntriesAsync's parameter is marked [Immutable] (issue #2799), so
        // the same-silo call hands these payload arrays through instead of
        // cloning each one. Read the paragraph below as bounding the first two.
        //
        // Batching bounds the peak to one batch regardless of how large the
        // leaf is, which is the property that makes this a fix rather than a
        // mitigation: a leaf twice the size divides at the same peak, not at
        // twice the peak. The batch width is derived at runtime from the
        // frame's own measured mean row footprint, or the actual accounted
        // row lengths when the frame is absent, against the resident budget.
        // Already-resident payloads still need bounded transfer messages;
        // only an indivisible oversized row may exceed that budget alone.
        //
        // Crash-safety is unchanged by batching. The split intent - SplitKey,
        // SplitSiblingId - and the chain link are durable before any row moves
        // (intent persisted by SplitAsync, link after birth above), so
        // a process that dies mid-transfer reactivates with SplitInProgress and
        // re-runs this method against the same durable SplitKey. The donor's
        // own remaining rows are the resume cursor: rows already migrated and
        // removed are simply not seen again, and rows migrated but not yet
        // removed are re-sent into an idempotent LWW merge. That is the same
        // contract the single-pass transfer relied on - it too had a durable
        // window, between the sibling's merge landing and the donor's removals
        // being persisted, in which a key existed on both leaves - so batching
        // changes how many such windows occur, not what state they leave
        // behind.
        // Only the rows of the leaf's own range (issue #7040): the new sibling's range ends where
        // this one's did, and nothing would drop a row above it there.
        await DropRowsAboveRangeAsync();
        var transferEnd = oldNextId is not null ? donorPreSplitHigh : null;
        var transferOptions = await GetOptionsAsync();
        var batchBoundaries = Cache.GetTransferBatchBoundariesWithoutHydrating(
            splitKey, transferOptions.LeafHydrationResidentBytes);

        var batchStart = splitKey;
        for (var boundary = 0; boundary <= batchBoundaries.Count; boundary++)
        {
            var isLastBatch = boundary == batchBoundaries.Count
                || (transferEnd is not null && string.CompareOrdinal(batchBoundaries[boundary], transferEnd) >= 0);
            var batchEndExclusive = isLastBatch ? transferEnd : batchBoundaries[boundary];

            // Materialised into a dictionary before any mutation: EnumerateRange
            // hands back a live view over the backing dictionary, and RemoveEntry
            // below structurally modifies it.
            var batch = new Dictionary<string, LwwValue<byte[]>>();
            foreach (var (key, lww) in Cache.EnumerateRange(batchStart, batchEndExclusive))
            {
                batch[key] = lww;
            }

            if (batch.Count > 0)
            {
                // Arm the sibling's read gate BEFORE the migrated entries land
                // on it. While a cross-shard reshard saga is mid-flight a leaf
                // can hold an IsMigrated=true value for a key whose atomic
                // isolation is provided EITHER by a destination-side shadow
                // marker (_shadowedSagas, installed by the shard shadow-forward)
                // OR by a locally prepared saga bucket (_pendingTx, when the
                // saga prepared directly on this leaf). Both are per-key state on
                // the donor; a split moves only the committed Entries row to the
                // sibling. Without carrying that isolation the sibling would
                // surface the migrated pre-saga value ungated, and once the saga
                // commits a concurrent reader could observe it while sibling keys
                // already show the post-saga value - the torn read the reshard
                // chaos fixture catches. Re-arm the sibling with a shadow marker
                // for every such saga so the read gate rejects a
                // Committed-without-backstop read until the saga's committed-values
                // backstop terminal lands on the sibling (it routes there as the
                // key's current owner and clears the marker). Must precede
                // MergeEntriesAsync so the gate is armed before the migrated value
                // becomes visible on the sibling.
                using (AwaitDiagnostics.Begin("leaf.split.transfer-shadow", context.GrainId, splitDiag))
                {
                    NoteUnmarkedPrepares(splitKey, transferEnd, ref marked, batch.Keys);
                    await TransferShadowMarkersToSiblingAsync(newLeaf, batch.Keys);
                }

                // The batch's payload arrays are the donor cache's own arrays,
                // and MergeEntriesAsync's parameter is [Immutable], so the
                // sibling retains these references rather than copies of them.
                // Nothing below may write into them: the removal loop only drops
                // the donor's reference, which is why sharing them is safe here.
                using (AwaitDiagnostics.Begin(
                    "leaf.split.merge-batch", context.GrainId, AwaitDiagnostics.Enabled ? splitDiag + " rows=" + batch.Count : null))
                {
                    await WalFenceSeamRetry.RunAsync(
                        () => HandOverAsync(newLeaf, batch, transferOptions.LeafHydrationResidentBytes), WalFenceSeamRetry.CallerLeaf, state.State.TreeId);
                }

                // Drop the batch from the donor before reading the next one, so
                // the migrated payload is released rather than accumulating
                // across batches. The rows are resident from the enumeration
                // just above, so this costs no further hydration.
                NoteHandedOver(batch.Keys, transferOptions.WalPartitions);
                RemoveTransferredRows(batch);

                // Issue #2796. Every batch that leaves the donor is an
                // observable change to the set of rows this leaf owns, so it
                // has to advance the revision cookie. The cookie's contract is
                // equality-only: equal means "nothing has advanced", and
                // LeafCacheGrain acts on that by returning early, ahead of the
                // TTL gate, on the strength of it. Without this bump a
                // same-silo cache holding the pre-division cookie concludes
                // "provably fresh" and keeps serving keys this leaf has just
                // handed to the sibling.
                //
                // No other bump covers this. A division reached through
                // TrySplitForByteOverflowAsync runs at the snapshot-capture
                // seam with no accompanying write, so there is no write bump
                // to mask the omission on that path.
                //
                // Bumped per batch rather than once when the transfer
                // finishes, because the donor is observably changed after each
                // batch and a reader can sample between them. The asymmetry
                // decides it: an extra bump costs one needless refresh, a
                // missed bump costs a stale read that nothing downstream can
                // detect.
                BumpLocalRevision();
            }

            if (isLastBatch)
            {
                break;
            }

            batchStart = batchEndExclusive!;
        }

        // Per-partition projection-checkpoint hints on the sibling, applied
        // in a single round-trip. Each partition's hint is scoped to that
        // partition inside the callee so the sibling's clamp targets the
        // right offset space - replacing the per-partition RPC fan-out.
        if (resolvedHeads is not null)
        {
            using (AwaitDiagnostics.Begin("leaf.split.sibling-hints", context.GrainId, splitDiag))
            {
                await newLeaf.SetCheckpointOffsetHintsAsync(resolvedHeads);
            }
        }

        // Sweep for rows at or above the split key that arrived while the
        // batches were moving (issue #3523). Foreground commits interleave
        // with this method at every await, and until the narrow below this
        // leaf still declares the whole right half. A commit that lands in a
        // batch's range after that batch was read stays here. Once the high
        // bound narrows, no read is routed to it. The sweep repeats until it
        // finds nothing. The empty check and the narrow then run in one
        // synchronous step, so nothing can land between them. From that
        // point the commit paths' own span re-check (StoreAdmittedEntry) takes
        // over. In the common case no commit raced the transfer, and the sweep
        // costs one empty range read.
        while (true)
        {
            Dictionary<string, LwwValue<byte[]>>? stragglers = null;
            foreach (var (key, lww) in Cache.EnumerateRange(splitKey, transferEnd))
            {
                (stragglers ??= new Dictionary<string, LwwValue<byte[]>>())[key] = lww;
            }

            // A key an open batch creates has no row that would bring its marker along (issue #7117),
            // and a batch can have prepared a key after its row had left.
            if (NoteUnmarkedPrepares(splitKey, transferEnd, ref marked) is { } unmarked)
            {
                using (AwaitDiagnostics.Begin("leaf.split.transfer-shadow", context.GrainId, splitDiag))
                {
                    await TransferShadowMarkersToSiblingAsync(newLeaf, unmarked);
                }

                continue;
            }

            if (stragglers is null)
            {
                break;
            }

            using (AwaitDiagnostics.Begin(
                "leaf.split.stragglers", context.GrainId, AwaitDiagnostics.Enabled ? splitDiag + " rows=" + stragglers.Count : null))
            {
                await TransferShadowMarkersToSiblingAsync(newLeaf, stragglers.Keys);
                await WalFenceSeamRetry.RunAsync(
                    () => HandOverAsync(newLeaf, stragglers, transferOptions.LeafHydrationResidentBytes), WalFenceSeamRetry.CallerLeaf, state.State.TreeId);
            }
            NoteHandedOver(stragglers.Keys, transferOptions.WalPartitions);
            RemoveTransferredRows(stragglers);
            BumpLocalRevision();
        }

        SetHighKeyExclusive(splitKey);
        _lastDivided = Stopwatch.GetTimestamp();
        RecordPreparesOutsideSpan();
        state.State.OldNextSibling = null;
        state.State.SplitInFlight = false;

        // Issue #4795. The division is complete, but its separator reaches a
        // parent only through the SplitResult returned below, and the shard
        // root records its link intent only after receiving it. The obligation
        // is therefore recorded here, in the persist that retires the in-flight
        // marker, and retired by the root's acknowledgement.
        state.State.UnlinkedSplitSiblingId = siblingId;
        state.State.UnlinkedSplitKey = splitKey;
        state.State.SplitState = state.State.SplitState.Merge(Primitives.SplitState.SplitComplete);

        // A terminal can interleave with the transfer above (the leaf mutation
        // surface is [AlwaysInterleave]) and, while this leaf still declared the
        // moved range, settle a moved key here and record its witness on this
        // leaf only - after the sibling adopted the witnesses sent at its birth
        // (issue #4545). The span has just narrowed, so from here on such a
        // terminal is re-routed to the sibling, which records the witness itself;
        // what was recorded before is re-sent now, before any write can persist
        // the narrowed span. The sibling adopts it as a union and makes it
        // durable in its own sidecar before this call returns. Not the moved-away
        // seal again: the sibling has it since its birth, this leaf's own cannot
        // change while the split holds the gate, and a merge may have lifted it on
        // the sibling since (issue #7101).
        var movedWitnesses = CollectTerminalWitnessesForSibling(splitKey);
        if (HasWitnessNotIn(movedWitnesses, siblingInit.TerminalWitnesses))
        {
            using (LatticeNewLeafIntentContext.BeginScope(siblingId))
            using (AwaitDiagnostics.Begin("leaf.split.reinit-sibling", context.GrainId, splitDiag))
            {
                await newLeaf.InitializeSiblingAsync(siblingInit with
                {
                    TerminalWitnesses = movedWitnesses,
                    MovedAwaySlots = null,
                    MovedAwayVirtualShardCount = null,
                });
            }
        }

        // Advance the donor's per-partition projection checkpoints to
        // the WAL heads captured at split time.
        //
        // A split is not instantaneous: while it is in flight the donor
        // keeps applying WAL entries on these partitions, advancing the
        // projection checkpoint past the head captured at split start.
        // The advance here is only meant to push the donor forward to
        // the split frontier, so a head that no longer moves the donor
        // forward must be dropped - asking the projection seam to move
        // the checkpoint backward trips its monotonic-non-decreasing
        // guard, which throws. See issue 905.
        //
        // The drop, the partition scoping, and the seam call all live in
        // ApplyCheckpointHintAsync, which the sibling hint path above
        // reaches through SetCheckpointOffsetHintsAsync. Both split call
        // sites therefore share one guard: issue 905 guarded this site
        // inline and left the sibling site 28 lines above unguarded,
        // which is issue #3360.
        //
        // The heads are capped at this donor's own replay frontier (issues #5752 and
        // #5756), so this advance never moves the donor past a record of the range it
        // keeps that it has not applied: where it has a frontier the advance is a
        // no-op, and only a partition it has never scanned takes one below the head,
        // as in 10.2.0.
        var donorAdvance = resolvedHeads;
        if (donorAdvance is not null)
        {
            using (AwaitDiagnostics.Begin("leaf.split.donor-hints", context.GrainId, splitDiag))
            {
                for (var p = 0; p < donorAdvance.Length; p++)
                {
                    await ApplyCheckpointHintAsync(p, donorAdvance[p]);
                }
            }
        }

        // The post-split digest is deliberately NOT published here. Every
        // gated caller runs this while holding _splitGate, and a publish
        // waits on the parent's own split gate - which the parent may be
        // holding while it seeds this leaf's new sibling, a call that waits
        // on a leaf split gate in turn (issue #3523). The two gates then
        // deadlock until the publish deadline breaks the cycle, and the
        // thrown deadline used to take the SplitResult below with it. The
        // caller publishes through PublishSplitDigestAsync once it has let
        // the gate go.
        KeepDividingWhileOverLimit(transferOptions);
        using (AwaitDiagnostics.Begin("leaf.split.persist-final", context.GrainId, splitDiag))
        {
            await PersistAsync();
        }

        RequestNextDivision(transferOptions);

        // #5837, X4/X7: the narrow persisted with the sibling obligation, so its forwards
        // may now be left out of the foreign high this activation is reported.
        NotePersistedNarrow(WalForwardChain.KeyOf(siblingId));

        // Epic #5605, member 2: the span has narrowed, so admission of the moved
        // keys has stopped; the donor's epoch bump fences what it admitted before,
        // and the sibling's marker closes with the heads (design owner, Q1). A
        // failure leaves the marker open and is re-driven by the link acknowledgement.
        using (AwaitDiagnostics.Begin("leaf.split.close-marker", context.GrainId, splitDiag))
        {
            await CloseSplitHandOffAsync(siblingId, closeHeads);
        }

        return new SplitResult
        {
            PromotedKey = splitKey,
            NewSiblingId = siblingId,
            ChildIsLeaf = true,
            Donor = context.GrainId,
        };
    }

    /// <summary>
    /// Lifts on the new sibling of a resumed split every moved-away slot this leaf no longer has. A
    /// merge can have lifted it here while the split was interrupted (issue #7101). It cannot reach
    /// the sibling, which the chain does not name yet, so this leaf's own seal is the right one.
    /// </summary>
    private Task LiftSealsLiftedSinceBirthAsync(IBPlusLeafGrain newLeaf)
    {
        // Kept when the last slot is lifted, so a leaf without it has never had a seal to pass on.
        if (state.State.MovedAwayVirtualShardCount is not { } virtualShardCount)
        {
            return Task.CompletedTask;
        }

        var current = state.State.MovedAwaySlots ?? [];
        return newLeaf.UnmarkSlotsMovedAwayAsync(
            [.. Enumerable.Range(0, virtualShardCount).Where(slot => Array.BinarySearch(current, slot) < 0)], virtualShardCount);
    }

    /// <summary>
    /// Removes rows the split has just copied to its new sibling, but only a
    /// row still holding the value that was copied. The transfer awaits the
    /// sibling between reading a batch and removing it, and a foreground
    /// commit can overwrite one of those rows in that window. Removing it
    /// unconditionally would discard an acknowledged write the sibling never
    /// received (issue #3523). A row that changed stays behind for the
    /// straggler sweep in <see cref="CompleteSplitAsync"/> to carry across.
    /// </summary>
    private void RemoveTransferredRows(Dictionary<string, LwwValue<byte[]>> transferred)
    {
        foreach (var (key, sent) in transferred)
        {
            if (Cache.TryGetRow(key, out var current)
                && current.Timestamp == sent.Timestamp)
            {
                RemoveEntry(key);
            }
        }
    }

    /// <summary>
    /// The deletes in [<paramref name="from"/>, <paramref name="to"/>) that a batch has prepared for a key
    /// without a row, or <see langword="null"/>. The key is absent whether or not the batch commits, so a
    /// marker would only hold up reads. The sibling's clock starts above these prepares.
    /// </summary>
    private HashSet<(Guid Batch, string Key)>? DeletesOfAbsentKeys(string from, string? to)
    {
        HashSet<(Guid Batch, string Key)>? deletes = null;
        foreach (var (batch, bucket) in _pendingTx ?? [])
        {
            foreach (var (key, prepared) in bucket)
            {
                if (prepared.IsTombstone
                    && string.CompareOrdinal(key, from) >= 0 && (to is null || string.CompareOrdinal(key, to) < 0)
                    && !Cache.TryGetRow(key, out _))
                {
                    (deletes ??= []).Add((batch, key));
                }
            }
        }

        return deletes;
    }

    /// <summary>
    /// The keys in [<paramref name="from"/>, <paramref name="to"/>) that a batch holds or marks here and
    /// that are not in <paramref name="marked"/> yet, or <see langword="null"/>. Adds them to it.
    /// </summary>
    private HashSet<string>? NoteUnmarkedPrepares(
        string from, string? to, ref HashSet<(Guid Batch, string Key)>? marked, IReadOnlyCollection<string>? only = null)
    {
        if (_pendingTx is not { Count: > 0 } && _shadowedSagas is not { Count: > 0 })
            return null;

        HashSet<string>? unmarked = null;
        foreach (var (batch, bucket) in _pendingTx ?? [])
        {
            foreach (var key in bucket.Keys)
                Note(batch, key, ref marked);
        }

        foreach (var (key, batches) in _shadowedSagas ?? [])
        {
            foreach (var batch in batches)
                Note(batch, key, ref marked);
        }

        return unmarked;

        void Note(Guid batch, string key, ref HashSet<(Guid Batch, string Key)>? known)
        {
            if (string.CompareOrdinal(key, from) >= 0 && (to is null || string.CompareOrdinal(key, to) < 0)
                && only?.Contains(key) != false && (known ??= []).Add((batch, key)))
            {
                (unmarked ??= new(StringComparer.Ordinal)).Add(key);
            }
        }
    }

    /// <summary>
    /// Re-arms the sibling's reshard read gate for the keys moving to it in
    /// a split, by installing a destination-side shadow marker
    /// (<see cref="MarkSagaShadowAsync"/>) on the sibling for every saga
    /// that is still isolating one of those keys on this donor - both the
    /// keys already carrying an explicit <see cref="_shadowedSagas"/> marker
    /// and the keys with a locally prepared, not-yet-terminal bucket in
    /// <see cref="_pendingTx"/>. Armed on the sibling before the migrated
    /// rows are merged there, this preserves the reshard atomic-visibility
    /// gate across a leaf split: an
    /// <see cref="Orleans.Lattice.Primitives.LwwValue{T}.IsMigrated"/>=<c>true</c>
    /// value that moves to the sibling stays gated for a
    /// Committed-without-backstop read until the saga's committed-values
    /// backstop terminal lands on the sibling (which routes there as the
    /// key's current owner and clears the marker via
    /// <see cref="ApplyTxTerminalAsync"/>).
    /// <para>
    /// Modelling the moved-key isolation as a shadow marker on the sibling -
    /// rather than copying the prepared <see cref="_pendingTx"/> bucket and
    /// its per-partition WAL offsets - keeps the sibling's projection-
    /// checkpoint offset space untouched (the offsets are meaningful only in
    /// the donor's replay stream) while still gating the read: an InFlight or
    /// Aborted saga passes through (serving the migrated pre-saga value is the
    /// strict-isolation-correct answer), and a Committed saga gates until its
    /// backstop lands, exactly as the shard shadow-forward path does.
    /// </para>
    /// <para>
    /// The donor keeps its own <see cref="_pendingTx"/> bucket and
    /// <see cref="_shadowedSagas"/> markers for the moved keys: they are
    /// cleared per-saga by <see cref="ApplyTxTerminalAsync"/> on the saga's
    /// terminal, which re-routes a committed moved key to the leaf that now
    /// declares it rather than draining it into this donor (issue #4335), so
    /// their lifetime stays bounded by saga progress. Removing them here instead
    /// would open a window - between this transfer and the donor dropping the
    /// moved rows from its own cache - in which the donor still serves the
    /// migrated value but no longer gates it.
    /// </para>
    /// </summary>
    private async Task TransferShadowMarkersToSiblingAsync(
        IBPlusLeafGrain sibling,
        IReadOnlyCollection<string> movedKeys)
    {
        // The marker transfer reads the applied-terminal witness (issue #4545).
        await EnsureTerminalWitnessHydratedAsync();
        var bySaga = CollectShadowMarkers(movedKeys);
        if (bySaga is null)
            return;

        // Each saga's markers travel with the marked prepare stamp P each one
        // carries here, so the sibling's read gate can release them once the
        // row it guards incorporates the saga (issue #4545). A marker without a
        // known P travels without one and keeps the gate it had here.
        foreach (var (txid, (keys, stamps)) in bySaga)
        {
            using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
            using (LatticeOriginalPrepareStampContext.With(stamps))
            {
                await sibling.MarkSagaShadowAsync(txid, keys);
            }
        }
    }

    /// <summary>
    /// Gathers the saga shadow markers this leaf holds that cover any of
    /// <paramref name="movedKeys"/>, grouped by transaction, each with the marked
    /// prepare stamps known for its keys. Returns <c>null</c> - without
    /// allocating - when this leaf holds neither markers nor prepared buckets,
    /// which is the steady state.
    /// <para>
    /// A saga whose terminal this leaf has already applied is skipped (issue
    /// #4545): its markers here guard nothing, and the terminal that would clear
    /// a copy on the sibling has already been delivered here, so the copy would
    /// gate the moved key until the decision aged out.
    /// </para>
    /// </summary>
    private Dictionary<Guid, (List<string> Keys, Dictionary<string, HybridLogicalClock>? Stamps)>? CollectShadowMarkers(
        IReadOnlyCollection<string> movedKeys)
    {
        var haveMarkers = HasMarkers;
        var havePending = _pendingTx is { Count: > 0 };
        if (!haveMarkers && !havePending)
            return null;

        Dictionary<Guid, (List<string> Keys, Dictionary<string, HybridLogicalClock>? Stamps)>? bySaga = null;

        // Existing destination-side markers for the moved keys.
        if (haveMarkers)
        {
            foreach (var key in movedKeys)
            {
                if (TryGetShadowedSagas(key, out var sagas))
                {
                    foreach (var txid in sagas)
                    {
                        if (IsTerminalWitnessed(txid, key))
                            continue;
                        AddSagaKeyMarker(ref bySaga, txid, key, ShadowMarkerStamp(key, txid));
                    }
                }
            }
        }

        // Locally prepared, not-yet-terminal sagas whose bucket still holds a
        // moved key - the isolation that a same-shard prepare relies on, which
        // has no explicit marker of its own. A marked last-writer-wins prepare
        // carries its own stamp, which is the saga's original P (issue #4522).
        if (havePending)
        {
            var moved = movedKeys as HashSet<string>
                ?? new HashSet<string>(movedKeys, StringComparer.Ordinal);
            foreach (var (txid, bucket) in _pendingTx!)
            {
                // Per saga, unlike the marker loop above: a terminal drains every
                // bucket of its saga present at that moment, so a bucket that
                // outlives the saga's terminal here is a late orphan the next
                // delivery discards, and it needs no isolation on the sibling.
                if (IsRecentlyTerminal(txid))
                    continue;

                Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>? deltaBucket = null;
                _pendingTxDeltas?.TryGetValue(txid, out deltaBucket);
                foreach (var (key, prepared) in bucket)
                {
                    if (!moved.Contains(key))
                        continue;

                    // It has only read the prepare again: the row has the change, and the new leaf is told so.
                    if (deltaBucket?.ContainsKey(key) == true && IsSettledChangeReadAgain(txid, key, out var heldAt) && prepared.Timestamp <= heldAt)
                        continue;

                    // Also what is applied at its own stamp unmarked: if it loses to the row, no value of it ever comes, and only the stamp says so.
                    var stamp = IsMarkedLwwPrepare(txid, key, deltaBucket) || IsPrepareAtItsOwnStamp(txid, key, prepared, deltaBucket)
                        ? prepared.Timestamp
                        : (HybridLogicalClock?)null;
                    AddSagaKeyMarker(ref bySaga, txid, key, stamp);
                }
            }
        }

        return bySaga;
    }

    private static void AddSagaKeyMarker(
        ref Dictionary<Guid, (List<string> Keys, Dictionary<string, HybridLogicalClock>? Stamps)>? bySaga,
        Guid txid,
        string key,
        HybridLogicalClock? stamp)
    {
        bySaga ??= new Dictionary<Guid, (List<string> Keys, Dictionary<string, HybridLogicalClock>? Stamps)>();
        if (!bySaga.TryGetValue(txid, out var entry))
        {
            entry = (new List<string>(), null);
        }
        if (!entry.Keys.Contains(key))
            entry.Keys.Add(key);
        if (stamp is { } p)
        {
            var stamps = entry.Stamps ?? new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal);
            stamps[key] = stamps.TryGetValue(key, out var existing) && existing.CompareTo(p) > 0 ? existing : p;
            entry = (entry.Keys, stamps);
        }
        bySaga[txid] = entry;
    }
}
