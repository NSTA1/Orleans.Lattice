using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The bulk switch's hand-off (epic #5605, member 3; design note section 3, "The bulk
/// birth hint", and the hand-off table's bulk row): the birth-head hint every leaf a
/// bulk load or bulk append creates starts reading from, and the shard-level marker
/// that holds those leaves until the switch is closed by fence.
/// </summary>
/// <remarks>
/// <para>
/// <b>Begin.</b> Before the first leaf it creates, the operation stores its hint,
/// together with the open marker <c>bulk:{operationId}</c>, in one write of the shard's
/// <c>_lattice_shard-handoff</c> row. A resume of the same operation reuses the stored
/// hint, so a crash between the capture and the switch cannot move it later than the
/// window it covers.
/// </para>
/// <para>
/// <b>Each chunk reads its own heads (issue #6160).</b> A hint may be any head read before
/// the operation's first leaf is born: a lower hint is never above a record the leaf has
/// not applied, it only lengthens the replay. Review C1 of #5702 therefore let a chunk
/// reuse the previous chunk's hint. But the replay that adds is every record the run has
/// appended since that hint, so a seed of many chunks hands each later chunk's leaves a
/// longer replay, and the seed's cost grows with the size of the log. A chunk therefore
/// takes the heads of the fence it folds, or reads the partitions' heads itself - one
/// head read per partition, which costs no claim and no row write.
/// </para>
/// <para>
/// <b>Why the hint is applied only at the switch's end.</b> A leaf whose checkpoint is
/// the hint never replays a record allocated before it. Every row the new leaves own
/// whose record lies below the hint is a row the shard held before the switch: the
/// old rightmost leaf's rows in the appended range (issue #5610), or a batch write
/// stored on the root a bulk load replaces (issue #5642). Both are re-appended above
/// the hint when they are relocated. So the hint is applied once the relocation has
/// completed through the seams that guarantee it, and never otherwise: when the old
/// leaf could not be narrowed and relocated (an older silo hosts it, or the gate is
/// closed), the new leaves keep reading from the log's start, which is what recovers
/// such rows in 10.2.0 (review N2 of #5646).
/// </para>
/// <para>
/// <b>Close by fence, amortised over a run (review C1 of #5702).</b> A close raises the
/// shard root's routing generation, re-claims it at every WAL partition and records the
/// claim heads as the close of every switch it covers, removing their hints in the same
/// write. Every write admitted before the close was then either allocated below the
/// heads or is rejected and re-admitted under the new routing. A bulk load closes at its
/// end. A bulk append does not close its own switch: a streaming import sends one
/// append per chunk, and a close per chunk would cost a claim per partition and two
/// row writes, and reject every concurrent stamped write once, per chunk. Instead the
/// completed switches stay open, which only holds their leaves on the replay-based
/// advance a little longer, and are closed together by one fence: when
/// <see cref="BulkSwitchesPerFence"/> have accumulated (folded into the next chunk's
/// open write), when the shard has seen no bulk chunk for
/// <see cref="BulkSwitchIdleClose"/>, or by the next bulk load. With the gate closed a
/// close records the allocator heads instead, as a migration's does. Nothing here arms
/// a leaf: member 3 is inert.
/// </para>
/// </remarks>
internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// How many completed bulk-append switches a shard keeps open before the next chunk
    /// closes them with one fence (review C1 of #5702).
    /// </summary>
    internal const int BulkSwitchesPerFence = 8;

    /// <summary>
    /// How long a shard waits after its last bulk-append chunk before it closes the
    /// switches still open, ending the run.
    /// </summary>
    internal static readonly TimeSpan BulkSwitchIdleClose = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Whether this activation has begun a bulk switch since the run last closed;
    /// <see langword="false"/> between runs and on a fresh activation, when a completed
    /// switch on the marker is one an earlier activation abandoned (review N1 of #5702).
    /// </summary>
    private bool _bulkRunActive;

    /// <summary>The one-shot timer that ends a run; registered once, re-armed per chunk.</summary>
    private IGrainTimer? _bulkIdleCloseTimer;

    /// <summary>When that timer fires next, or did last, in <see cref="Environment.TickCount64"/>.</summary>
    private long _bulkIdleCloseDueAt;

    /// <summary>The token a bulk operation opens on its shard's marker.</summary>
    internal static string BulkHandOffToken(string operationId) => string.Concat("bulk:", operationId);

    /// <summary>
    /// Begins bulk operation <paramref name="operationId"/>'s switch while the append-fence
    /// gate is open: stores its birth hint and opens its marker over
    /// <c>[<paramref name="lowInclusive"/>, open)</c>, in one write. The hint is the one a
    /// previous attempt stored, else the heads of the fence this call folds, else the
    /// partitions' heads read now (issue #6160). When <see cref="BulkSwitchesPerFence"/> completed
    /// switches are open, or any are and the activation has begun no run, they are closed
    /// by one fence and the close lands in the same write as the open. Called in the
    /// operation's serial turn, before it creates its first leaf. Returns the stored hint,
    /// or <see langword="null"/> while the gate is closed or the silo provides no marker
    /// storage.
    /// </summary>
    /// <param name="operationId">The bulk operation.</param>
    /// <param name="lowInclusive">The low bound of the marker's range; <see langword="null"/> for the whole shard.</param>
    /// <param name="withHint">
    /// <see langword="false"/> when the operation's leaves were born before this open (the
    /// never-written fallback of #5812): no hint is stored or applied, so they read from
    /// the log's start, and only the marker opens.
    /// </param>
    private async Task<long[]?> BeginBulkSwitchAsync(string operationId, string? lowInclusive, bool withHint = true, int bornLeaves = 0, Guid narrowedLeaf = default)
    {
        if (!IsAppendFenceGateOpen() || !HasHandOffStorage())
        {
            await NoteLeavesWithoutASwitchAsync(operationId, bornLeaves);
            return null;
        }

        var marker = await LoadHandOffMarkerAsync();
        marker.BulkBirthHints.TryGetValue(operationId, out var stored);

        // Review N1 of #5702: an abandoned switch counts here, so a fresh activation,
        // which has begun no run, closes it before it opens anything.
        var completed = CountCompletedBulkSwitches(marker, operationId);
        List<string>? closing = null;
        long[]? fenceHeads = null;
        if (completed >= BulkSwitchesPerFence || (completed > 0 && stored is null && !_bulkRunActive))
        {
            closing = CollectCompletedBulkSwitches(marker, operationId);
            fenceHeads = await FenceBulkSwitchesAsync(drainBatchWrites: true);
            await RecordBulkBirthClosesAsync(marker, closing, fenceHeads);
        }

        // Heads are exclusive and a hint is an inclusive checkpoint, so every head
        // becomes a hint one below it (issue #5760); a stored hint already is. No
        // earlier chunk's hint is reused: its leaves would replay every record the run
        // appended since (issue #6160).
        var hint = !withHint
            ? null
            : stored
                ?? (fenceHeads is null ? null : BPlusLeafGrain.HeadsAsCheckpoints(fenceHeads))
                ?? BPlusLeafGrain.HeadsAsCheckpoints(await CaptureBulkBirthHeadsAsync());
        var token = BulkHandOffToken(operationId);
        var opened = false;
        var closed = 0;
        var updated = await UpdateHandOffMarkerAsync(m =>
        {
            var changed = false;
            if (closing is not null)
            {
                foreach (var op in closing)
                {
                    if (HandOffMarkerCore.Close(m, BulkHandOffToken(op), fenceHeads!))
                    {
                        closed++;
                    }

                    changed |= m.BulkBirthHints.Remove(op);
                    changed |= _attachedBulkAppends.Contains(op) && m.BulkLeafCounts.Remove(op);
                    changed |= m.BulkNarrowedLeaves.Remove(op);
                }
            }

            if (hint is not null)
            {
                changed |= m.BulkBirthHints.TryAdd(operationId, hint);
            }

            changed |= NoteBornLeaves(m, operationId, bornLeaves);

            if (narrowedLeaf != Guid.Empty)
            {
                changed |= m.BulkNarrowedLeaves.TryAdd(operationId, narrowedLeaf);
            }

            opened = HandOffMarkerCore.Open(m, token, lowInclusive, null);
            return changed | closed > 0 | opened;
        });

        RecordBulkSwitchMarkers(opened ? 1 : 0, closed);
        closing?.ForEach(op => _attachedBulkAppends.Remove(op));

        // A stored array is never mutated once stored (review C2), so none is cloned.
        var durable = updated.BulkBirthHints.TryGetValue(operationId, out var d) ? d : null;
        _bulkRunActive = true;

        // An operation that breaks off never gets to the arming at its end (issue #7121).
        ArmBulkIdleClose();
        return durable;
    }

    /// <summary>An attempt that broke off can have made another number of leaves, so the larger one stays.</summary>
    private static bool NoteBornLeaves(ShardHandOffState marker, string operationId, int bornLeaves)
    {
        if (bornLeaves <= marker.BulkLeafCounts.GetValueOrDefault(operationId))
            return false;

        marker.BulkLeafCounts[operationId] = bornLeaves;
        return true;
    }

    /// <summary>
    /// Notes the leaves of an append that opens no switch because the gate is closed, as right after a start or beside an old
    /// silo. If it breaks off, nothing else names them (issue #7121). The idle close forgets those that are in the tree.
    /// </summary>
    private async Task NoteLeavesWithoutASwitchAsync(string operationId, int bornLeaves)
    {
        if (bornLeaves == 0 || !HasHandOffStorage())
            return;

        await UpdateHandOffMarkerAsync(m => NoteBornLeaves(m, operationId, bornLeaves));
        ArmBulkIdleClose();
    }

    /// <summary>
    /// Ends bulk operation <paramref name="operationId"/>'s switch: applies its stored birth
    /// hint to <paramref name="leaves"/> when <paramref name="relocated"/>, then either
    /// closes every completed bulk switch of the shard by one fence
    /// (<paramref name="closeNow"/>) or leaves the switch for the run's fence and re-arms the
    /// idle close. A no-op when the operation stored no hint and opened no marker.
    /// Idempotent, so a resumed switch re-runs it.
    /// </summary>
    /// <param name="operationId">The bulk operation.</param>
    /// <param name="leaves">Every leaf the operation created.</param>
    /// <param name="relocated">
    /// Whether every row the shard held in the operation's range before the switch has been
    /// re-appended above the hint. When <see langword="false"/> the hint is not applied and
    /// the leaves read from the log's start.
    /// </param>
    /// <param name="closeNow">
    /// <see langword="true"/> for a bulk load, which is not part of a run;
    /// <see langword="false"/> for a bulk append, whose switch the run's fence closes.
    /// </param>
    /// <param name="readFrontier">
    /// The replay frontier of the leaves whose range the new leaves take over: for a bulk
    /// append, the old rightmost leaf's when it narrowed (issue #5752); for a bulk load,
    /// the per-partition minimum over the leaves of the root it replaced (issue #5766).
    /// The hint is applied capped at it per partition, so a record of the range that
    /// those leaves never applied is replayed by the new leaf that owns it. With none,
    /// no hint is applied and the new leaves read from the log's start, as in 10.2.0.
    /// </param>
    /// <param name="applyHint">
    /// <see langword="false"/> when the caller already applied the hint by
    /// <see cref="ApplyBulkBirthHintAsync(string, IReadOnlyList{GrainId}, long[])"/>.
    /// </param>
    private async Task FinishBulkSwitchAsync(
        string operationId,
        IReadOnlyList<GrainId> leaves,
        bool relocated,
        bool closeNow,
        long[]? readFrontier = null,
        bool applyHint = true)
    {
        if (!HasHandOffStorage())
        {
            return;
        }

        var marker = await LoadHandOffMarkerAsync();
        marker.BulkBirthHints.TryGetValue(operationId, out var hint);
        if (hint is null && !marker.Open.ContainsKey(BulkHandOffToken(operationId)))
        {
            return;
        }

        if (applyHint && relocated)
        {
            await ApplyBulkBirthHintAsync(hint, leaves, readFrontier);
        }

        if (closeNow)
        {
            await CloseBulkSwitchesAsync(drainBatchWrites: false);
            return;
        }

        ArmBulkIdleClose();
    }

    /// <summary>
    /// Closes, by one fence and one marker write, every bulk switch open on this shard
    /// except a still-pending graft's: the completed switches of a run, and any a previous
    /// operation opened and abandoned (review N1 of #5702). Their hints are removed and
    /// none is applied: a completed switch applied its own, and an abandoned append's
    /// leaves were never grafted, so a later re-drive of it re-merges every entry above
    /// the hint it is then given. Ends the run.
    /// </summary>
    /// <param name="drainBatchWrites">
    /// Whether to wait for the batch writes admitted before the close first. Only a turn
    /// that is not a batch write may pass <see langword="true"/>, or it would wait for
    /// itself. The wait only lowers how many writes the fence rejects.
    /// </param>
    private async Task CloseBulkSwitchesAsync(bool drainBatchWrites)
    {
        _bulkRunActive = false;
        if (!HasHandOffStorage())
        {
            return;
        }

        var marker = await LoadHandOffMarkerAsync();
        if (CountCompletedBulkSwitches(marker, currentOperationId: null) == 0)
        {
            return;
        }

        var closing = CollectCompletedBulkSwitches(marker, currentOperationId: null);
        var heads = await FenceBulkSwitchesAsync(drainBatchWrites);
        await RecordBulkBirthClosesAsync(marker, closing, heads);
        var closed = 0;
        await UpdateHandOffMarkerAsync(m =>
        {
            var changed = false;
            foreach (var op in closing)
            {
                if (HandOffMarkerCore.Close(m, BulkHandOffToken(op), heads))
                {
                    closed++;
                }

                changed |= m.BulkBirthHints.Remove(op);
                changed |= _attachedBulkAppends.Contains(op) && m.BulkLeafCounts.Remove(op);
                changed |= m.BulkNarrowedLeaves.Remove(op);
            }

            return changed | closed > 0;
        });

        RecordBulkSwitchMarkers(0, closed);
        closing.ForEach(op => _attachedBulkAppends.Remove(op));
    }

    /// <summary>
    /// How many leaf markers a fence writes a bulk birth close to at once (#6166): the
    /// writes are independent rows, so they overlap, bounded so one fence never holds more
    /// than this many storage calls in flight.
    /// </summary>
    internal const int BulkBirthCloseWriteConcurrency = 32;

    /// <summary>
    /// Records the fence's <paramref name="heads"/> on the marker of every leaf each bulk
    /// append in <paramref name="closing"/> created (#6166), before the shard marker's close
    /// of the same switches is written: until then the switch's open token holds those
    /// leaves. A leaf is then held by its own copy of the close, which the shard marker's
    /// retention never folds into a later fence's heads. The leaves' keys are derived from
    /// the operation, as the append derived them, so only their count is stored. A write
    /// that fails fails the fence, and the switches stay open for the next one.
    /// </summary>
    private async Task RecordBulkBirthClosesAsync(ShardHandOffState marker, List<string> closing, long[] heads)
    {
        if (!HasHandOffStorage())
        {
            return;
        }

        var storage = HandOffStorage();
        var shardKey = context.GrainId.Key.ToString()!;
        Task[]? writes = null;
        foreach (var op in closing)
        {
            var token = BulkHandOffToken(op);
            if (marker.BulkNarrowedLeaves.TryGetValue(op, out var narrowed))
            {
                // The leaf the switch narrowed, unless a bulk append bore it (#6166).
                await HandOffMarkerRows.UpdateLeafAsync(storage, narrowed, m => HandOffMarkerCore.RecordNarrowedBirthClose(m, token, heads));
            }

            if (!marker.BulkLeafCounts.TryGetValue(op, out var count) || count <= 0)
            {
                continue;
            }

            writes ??= new Task[Math.Min(BulkBirthCloseWriteConcurrency, count)];
            for (var start = 0; start < count; start += writes.Length)
            {
                var batch = Math.Min(writes.Length, count - start);
                for (var j = 0; j < batch; j++)
                {
                    var leaf = DeterministicGuid($"{shardKey}/append/{op}/leaf/{start + j}");
                    writes[j] = HandOffMarkerRows.UpdateLeafAsync(storage, leaf, m => HandOffMarkerCore.RecordBulkBirthClose(m, token, heads));
                }

                await Task.WhenAll(new ReadOnlySpan<Task>(writes, 0, batch));
                Array.Clear(writes);
            }
        }
    }

    /// <summary>
    /// The heads a bulk close records: the routing generation's re-claim at every partition
    /// while the gate is open, else the allocator heads.
    /// </summary>
    private async Task<long[]> FenceBulkSwitchesAsync(bool drainBatchWrites)
    {
        if (drainBatchWrites)
        {
            await DrainBatchWritesAdmittedBeforeAsync();
        }

        return IsAppendFenceGateOpen()
            ? await RaiseAndReclaimRoutingGenerationAsync()
            : await BPlusLeafGrain.CaptureAllocatorHeadsAsync(
                grainFactory, TreeId, Math.Max(1, await optionsResolver.GetWalPartitionsAsync(TreeId)));
    }

    /// <summary>
    /// Re-arms the one-shot timer that closes the run's switches once no bulk chunk has
    /// reached the shard for <see cref="BulkSwitchIdleClose"/>. The timer is registered
    /// once per activation and re-armed in place, so a chunk allocates nothing here.
    /// A registration that fails is retried by the next chunk rather than given up for
    /// the activation (review N2 of #5702); until one succeeds the switches close at the
    /// shard's next fence or bulk load, which costs arming liveness, not safety.
    /// </summary>
    /// <param name="dueTime">When it fires, if not after <see cref="BulkSwitchIdleClose"/>; the next chunk brings that back.</param>
    private void ArmBulkIdleClose(TimeSpan? dueTime = null)
    {
        var due = dueTime ?? BulkSwitchIdleClose;
        _bulkIdleCloseDueAt = Environment.TickCount64 + (long)due.TotalMilliseconds;
        if (_bulkIdleCloseTimer is { } timer)
        {
            timer.Change(due, Timeout.InfiniteTimeSpan);
            return;
        }

        try
        {
            _bulkIdleCloseTimer = this.RegisterGrainTimer(
                OnBulkIdleCloseAsync,
                new GrainTimerCreationOptions(dueTime: due, period: Timeout.InfiniteTimeSpan));
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Could not register the bulk switch idle close on shard {ShardKey}; the next bulk chunk retries.",
                context.GrainId.Key.ToString());
        }
    }

    /// <summary>
    /// Review S1 of #5815: arms the idle close on an activation of a shard that has
    /// completed a bulk operation, which is the only kind whose switch can have been left
    /// open by a previous activation (a tail that faulted, or a deactivation before the
    /// run's close), of a shard that still owes a leaf its clear (issue #7121), and of one
    /// whose row notes a load that has not published its tree (issue #7139). Reads nothing:
    /// the timer reads the marker, and closes only when a bulk switch is open. A shard that
    /// never bulk-loaded pays one null check.
    /// <para>
    /// <b>Cost (review N1 of #5815).</b> A completed bulk append records its id too, so
    /// "has completed a bulk operation" covers every shard a bulk load or a streaming
    /// import ever touched: most imported shards pay one marker read when the timer
    /// fires, if no write has read the marker first. That is once per activation, never
    /// per write.
    /// </para>
    /// </summary>
    private void ArmBulkIdleCloseOnActivation()
    {
        if ((state.State.LastCompletedBulkOperationId is not null && HasHandOffStorage())
            || state.State.PendingLeafClears.Count > 0
            || state.State.ReplacedRoot is not null
            || state.State.BulkLoadsBegun is { Count: > 0 })
        {
            ArmBulkIdleClose();
        }
    }

    /// <summary>
    /// Arms the idle close when the marker this activation has just read holds an open
    /// bulk switch, which covers a switch abandoned before its operation completed. Runs
    /// on the marker's first read by an activation, which happens anyway, so it reads
    /// nothing; compares as spans, so it allocates nothing.
    /// </summary>
    private void ArmBulkIdleCloseIfSwitchOpen(ShardHandOffState marker)
    {
        if (marker.BulkLeafCounts.Count > 0
            || (marker.Open.Count > 0 && CountCompletedBulkSwitches(marker, currentOperationId: null) > 0))
        {
            ArmBulkIdleClose();
        }
    }

    /// <summary>How many idle closes in a row have left something undone.</summary>
    private int _failedIdleCloses;

    /// <summary>
    /// The pause before the idle close is tried again: <see cref="BulkSwitchIdleClose"/>, doubled with every failure up to
    /// about ten minutes.
    /// </summary>
    internal static TimeSpan PauseAfterFailedIdleCloses(int failures) =>
        BulkSwitchIdleClose * Math.Min(1 << Math.Min(failures - 1, 7), 120);

    private async Task OnBulkIdleCloseAsync(CancellationToken cancellationToken)
    {
        // A timer can fire some milliseconds before the time that is noted. The clean-up below would then take it for one that
        // is still to come, and not come back.
        _bulkIdleCloseDueAt = 0;
        var done = false;
        try
        {
            await TryMoveReplacedRootAsync();
            await CloseBulkSwitchesAsync(drainBatchWrites: true);
            var appendsAreDone = await ClearLeavesOfAbandonedAppendsAsync();
            await ClearPartsOfAbandonedLoadsAsync();

            // The old root holds the log of the whole tree back too, so its move is tried again also if nobody calls (issue #7149).
            done = appendsAreDone && state.State.ReplacedRoot is null;
        }
        catch (Exception ex)
        {
            // The switches stay open, which only holds their leaves on the replay-based
            // advance.
            logger.LogWarning(ex, "The bulk switch idle close failed on shard {ShardKey}.", context.GrainId.Key.ToString());
        }

        if (done)
        {
            _failedIdleCloses = 0;
            return;
        }

        // Nobody may call the shard again, and a leaf that is left holds the log of the whole tree back (issue #7121).
        ArmBulkIdleClose(PauseAfterFailedIdleCloses(++_failedIdleCloses));
    }

    /// <summary>Test seam: opens bulk operation <paramref name="operationId"/>'s switch.</summary>
    internal Task<long[]?> BeginBulkSwitchForTestingAsync(string operationId, string? lowInclusive) =>
        BeginBulkSwitchAsync(operationId, lowInclusive);

    /// <summary>Test seam: the run's idle close, as its timer runs it.</summary>
    internal Task CloseBulkSwitchesForTestingAsync() => OnBulkIdleCloseAsync(CancellationToken.None);

    /// <summary>
    /// How many bulk switches are open on <paramref name="marker"/> other than
    /// <paramref name="currentOperationId"/>'s and a still-pending graft's. Compares as
    /// spans, so it allocates nothing.
    /// </summary>
    private int CountCompletedBulkSwitches(ShardHandOffState marker, string? currentOperationId)
    {
        var count = 0;
        foreach (var token in marker.Open.Keys)
        {
            if (IsCompletedBulkSwitch(token, currentOperationId))
            {
                count++;
            }
        }

        return count;
    }

    private List<string> CollectCompletedBulkSwitches(ShardHandOffState marker, string? currentOperationId)
    {
        var operations = new List<string>();
        foreach (var token in marker.Open.Keys)
        {
            if (IsCompletedBulkSwitch(token, currentOperationId))
            {
                operations.Add(token["bulk:".Length..]);
            }
        }

        return operations;
    }

    private bool IsCompletedBulkSwitch(string token, string? currentOperationId)
    {
        if (!token.StartsWith("bulk:", StringComparison.Ordinal))
        {
            return false;
        }

        var operationId = token.AsSpan("bulk:".Length);
        return !operationId.SequenceEqual(currentOperationId)
            && !operationId.SequenceEqual(state.State.PendingBulkGraft?.OperationId);
    }

    private void RecordBulkSwitchMarkers(int opened, int closed)
    {
        if (opened > 0)
        {
            LatticeMetrics.RecordHandOffMarker(LatticeMetrics.HandOffKindBulk, opened: true, TreeId);
        }

        for (var i = 0; i < closed; i++)
        {
            LatticeMetrics.RecordHandOffMarker(LatticeMetrics.HandOffKindBulk, opened: false, TreeId);
        }
    }

    /// <summary>
    /// The hint an appended leaf applies: per partition, the lower of the stored hint
    /// and the old leaf's replay frontier (issue #5752). Both are applied as an
    /// inclusive checkpoint - the leaf replays every record above it - so the frontier
    /// is taken as it is, not plus one: a record at the frontier plus one is exactly the
    /// first the old leaf had not applied. A partition the frontier does not cover reads
    /// as <c>-1</c>, which the leaf ignores, replaying that partition from the start.
    /// One array per graft; the stored hint is never mutated.
    /// </summary>
    internal static long[] CapAtReadFrontier(long[] hint, long[] readFrontier)
    {
        var capped = new long[hint.Length];
        for (var p = 0; p < capped.Length; p++)
        {
            capped[p] = Math.Min(hint[p], p < readFrontier.Length ? readFrontier[p] : -1);
        }

        return capped;
    }

    /// <summary>
    /// Applies bulk operation <paramref name="operationId"/>'s stored birth hint, capped at
    /// <paramref name="readFrontier"/>, to <paramref name="leaves"/>. A bulk append calls it
    /// before it links the leaves, so a leaf's first coverage tick does not find it starved
    /// of a checkpoint and replay every partition from its start (issue #6153). A no-op
    /// when the operation stored no hint. Idempotent.
    /// </summary>
    private async Task ApplyBulkBirthHintAsync(string operationId, IReadOnlyList<GrainId> leaves, long[] readFrontier)
    {
        if (!HasHandOffStorage())
        {
            return;
        }

        var marker = await LoadHandOffMarkerAsync();
        marker.BulkBirthHints.TryGetValue(operationId, out var hint);
        await ApplyBulkBirthHintAsync(hint, leaves, readFrontier);
    }

    private async Task ApplyBulkBirthHintAsync(long[]? hint, IReadOnlyList<GrainId> leaves, long[]? readFrontier)
    {
        if (hint is null || readFrontier is null || leaves.Count == 0)
        {
            return;
        }

        var applied = CapAtReadFrontier(hint, readFrontier);
        await BoundedFanOut.ForEachAsync(
            leaves,
            BoundedFanOut.DefaultWidth,
            leafId => grainFactory.GetGrain<IBPlusLeafGrain>(leafId).SetCheckpointOffsetHintsAsync(applied));
    }

    /// <summary>
    /// Every WAL partition's head, read as a split reads its donor's
    /// (<c>WalHeadsAtBirth</c>): the read position a leaf created now may start from.
    /// </summary>
    private async Task<long[]> CaptureBulkBirthHeadsAsync()
    {
        var partitions = Math.Max(1, await optionsResolver.GetWalPartitionsAsync(TreeId));
        var reads = new Task<long>[partitions];
        for (var p = 0; p < partitions; p++)
        {
            reads[p] = grainFactory
                .GetGrain<ILeafReplayCoordinatorGrain>(string.Concat(TreeId, "/", p.ToString(System.Globalization.CultureInfo.InvariantCulture)))
                .GetHeadOffsetAsync(CancellationToken.None);
        }

        return await Task.WhenAll(reads);
    }

    /// <summary>Whether this shard root can reach its hand-off marker row.</summary>
    private bool HasHandOffStorage() =>
        _handOffStorage is not null || WalAppendFenceStorage.Resolve(context.ActivationServices) is not null;
}
