using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.Logging;
using Orleans.Concurrency;
using Orleans.Serialization.Invocation;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Serial-turn exclusion for interleaved point writes (issue #812).
/// <para>
/// <see cref="IShardRootGrain.SetAsync(string, byte[])"/> and its TTL overload are
/// <see cref="AlwaysInterleaveAttribute"/> so point writes aimed at one shard root
/// overlap each other instead of queueing behind one leaf round trip apiece. That
/// alone is not enough. Orleans admits a non-reentrant request while only
/// always-interleave requests are running, so without this guard every serial
/// turn could start part-way through an in-flight point write. That includes the
/// split / fold phase transitions (<c>EnterRejectPhaseAsync</c>,
/// <c>CompleteSplitAsync</c>, <c>MarkLeavesMovedAwayAsync</c>, the coordinators'
/// authoritative final drains), activation shutdown, and the serial reads.
/// </para>
/// <para>
/// Those turns were written, and are still reasoned about, on the premise that no
/// point write straddles them: a write either finished before the turn began or
/// had not yet passed its <see cref="ThrowIfRejectedForKey"/> gate. Breaking that
/// premise lost acknowledged writes in
/// <c>ShardConsolidationChaosTests.Consolidation_under_split_pressure_write_load_and_reactivation_loses_nothing</c>
/// 3 runs out of 3. A write that passed the gate before a fold froze its donor
/// could land on the donor's leaf after the fold's authoritative drain.
/// </para>
/// <para>
/// The guard restores that premise exactly, without serialising point writes
/// against each other:
/// </para>
/// <list type="bullet">
/// <item><description>A point write is admitted only while no serial turn is
/// active, and is counted in <see cref="_interleavedPointWritesInFlight"/> for its
/// whole duration.</description></item>
/// <item><description>A serial turn (any incoming call whose interface method is
/// not <see cref="AlwaysInterleaveAttribute"/>) marks itself active first. That
/// holds back new point writes. It then waits for the point writes already in
/// flight to drain before it runs.</description></item>
/// <item><description>Every other always-interleave call (for example
/// <see cref="IShardRootGrain.SetManyAsync"/>,
/// <see cref="IShardRootGrain.SetManyWherePredicateAsync"/> and the optimistic
/// read) passes straight through. Both batch-write methods count themselves only
/// for deactivation, never for serial-turn exclusion.</description></item>
/// <item><description>A saga's per-shard resolution calls - the split-forward
/// closure, the original-prepare-stamp read-back and the terminal
/// (<see cref="IsTransactionResolutionMethod"/>) - are always-interleave too, so
/// sagas no longer queue behind one another's resolution on a shard they share,
/// but they are excluded from serial turns exactly as point writes are: each waits
/// out an active serial turn and is counted until it finishes, so a split, fold or
/// resize phase transition never starts part-way through one. Unlike a point write
/// one is never refused; see <see cref="InvokeTransactionResolutionAsync"/>.</description></item>
/// </list>
/// <para>
/// The steady-state cost to a point write is one counter check and one
/// increment/decrement pair. A serial turn pays nothing when no point write is in
/// flight. Contention allocates one <see cref="TaskCompletionSource"/> per drain
/// or release, not per call.
/// </para>
/// <para>
/// Serial turns do not deadlock against point writes. A serial turn waiting on an
/// in-flight point write blocks the activation to other serial work exactly as
/// that write's own non-reentrant turn used to, so any serial callback the write
/// path needed would already have deadlocked before the write was made
/// interleavable. The write path's own callbacks into this grain (the leaf's
/// <see cref="IShardRootGrain.PublishLeafByteFootprintAsync"/> from its persist
/// path, the split-link and digest hops) are all always-interleave.
/// </para>
/// <para>
/// Deactivation is the exception, and the guard fences it explicitly. An
/// activation that is deactivating waits for its running requests and serves no
/// new calls, always-interleave ones included. A point write dispatched after
/// <c>DeactivateOnIdle</c> therefore stalls: its leaf's persist path awaits the
/// footprint publish to this activation, which cannot be served, until the
/// response timeout. A split the leaf performed is carried back on that timed-out
/// reply, so its sibling is never linked and acknowledged writes are lost. The
/// consolidation chaos fixture reached this through <c>ForceDeactivateAsync</c>:
/// the non-reentrant point write it replaced held the turn, so deactivation could
/// never be requested mid-write. Every deactivation this grain requests now goes
/// through <see cref="RequestDeactivationFencingPointWrites"/>, which sets
/// <see cref="_deactivationRequested"/> first, then defers the runtime request
/// until both point and batch writes have drained. This also covers flush timer
/// callbacks, which bypass the serial-turn guard. New writes are refused with
/// <see cref="ShardRootDeactivatingException"/> before touching a leaf, and the
/// caller retries on the next activation. If the runtime refuses the request,
/// the admission fence is cleared so the activation remains usable.
/// Deactivations the runtime starts on its own (silo shutdown, rebalancing) have
/// no grain-side hook before the runtime stops serving calls. That exposure is the
/// same one every always-interleave write path here, <see cref="IShardRootGrain.SetManyAsync"/>
/// included, already carries.
/// </para>
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// Per-interface-method cache of whether the method carries
    /// <see cref="AlwaysInterleaveAttribute"/>, so the per-call classification
    /// does no reflection after first use.
    /// </summary>
    private static readonly ConcurrentDictionary<MethodInfo, bool> AlwaysInterleaveByMethod = new();

    /// <summary>Point writes currently admitted and not yet finished.</summary>
    private int _interleavedPointWritesInFlight;

    /// <summary>
    /// Transaction-resolution calls (<see cref="IncomingTurnKind.TransactionResolution"/>)
    /// admitted and not yet finished. Serial turns drain them as they drain point writes.
    /// </summary>
    private int _transactionResolutionsInFlight;

    /// <summary>
    /// The subset of <see cref="_transactionResolutionsInFlight"/> admitted while no
    /// deactivation was pending. A deferred deactivation waits for these only, so a
    /// steady stream of later ones cannot hold it off.
    /// </summary>
    private int _transactionResolutionsHoldingDeactivation;

    // Unlike the in-flight count, this detects a write that both starts and
    // finishes while a raw optimistic leaf read is awaiting its reply.
    private long _pointWriteAdmissionEpoch;

    /// <summary>Batch writes counted only for deactivation, not serial-turn exclusion.</summary>
    private int _interleavedBatchWritesInFlight;

    /// <summary>
    /// The batch-write admission epoch (issue #5642). Its parity selects the slot of
    /// <see cref="_batchWritesInFlightByEpoch"/> a newly admitted batch write counts
    /// in, so <see cref="DrainBatchWritesAdmittedBeforeAsync"/> can wait for exactly
    /// the batch writes admitted before it, without waiting for later ones.
    /// </summary>
    private long _batchWriteEpoch;

    /// <summary>Batch writes in flight, per admission-epoch parity.</summary>
    private readonly int[] _batchWritesInFlightByEpoch = new int[2];

    /// <summary>Completed when a slot of <see cref="_batchWritesInFlightByEpoch"/> reaches zero.</summary>
    private TaskCompletionSource? _batchEpochDrained;

    /// <summary>
    /// Serial turns that are active, or waiting for in-flight point writes to
    /// drain. While non-zero, new point writes wait.
    /// </summary>
    private int _serialTurnsActive;

    /// <summary>
    /// Completed when no point write and no counted transaction-resolution call is
    /// in flight, and again when the last root-driven leaf division ends.
    /// </summary>
    private TaskCompletionSource? _pointWritesDrained;

    /// <summary>Completed when <see cref="_serialTurnsActive"/> reaches zero.</summary>
    private TaskCompletionSource? _serialTurnsReleased;

    /// <summary>
    /// The method of the serial turn most recently admitted, and its await
    /// diagnostic scope. Populated only while <see cref="AwaitDiagnostics"/> is enabled.
    /// </summary>
    private string? _serialTurnOwner;

    private AwaitDiagnostics.Scope _serialTurnDiagScope;

    /// <summary>
    /// Fences new writes while deactivation is pending or issued. Cleared only
    /// when the runtime refuses the request.
    /// </summary>
    private bool _deactivationRequested;

    private bool _deactivationIssued;

    /// <summary>Point writes currently in flight. Exposed for unit tests.</summary>
    internal int InterleavedPointWritesInFlight => _interleavedPointWritesInFlight;

    /// <summary>Counted transaction-resolution calls currently in flight. Exposed for unit tests.</summary>
    internal int TransactionResolutionsInFlight => _transactionResolutionsInFlight;

    /// <summary>Serial turns active or waiting to run. Exposed for unit tests.</summary>
    internal int SerialTurnsActive => _serialTurnsActive;

    /// <summary>
    /// The calls a serial turn waits out before it runs: point writes, counted
    /// transaction resolutions, and root-driven leaf divisions (issue #5847). By-key
    /// reads do not wait for the divisions; see <see cref="RunsBesideLeafDivision"/>.
    /// </summary>
    private bool SerialExcludedCallsInFlight => PointCallsInFlight || _leafDivisionsInFlight > 0;

    /// <summary>
    /// The part of <see cref="SerialExcludedCallsInFlight"/> every serial turn waits
    /// out, a read that may run beside a leaf division included.
    /// </summary>
    private bool PointCallsInFlight => _interleavedPointWritesInFlight > 0 || _transactionResolutionsInFlight > 0;

    /// <summary>True once this activation has requested its own deactivation. Exposed for unit tests.</summary>
    internal bool DeactivationRequested => _deactivationRequested;

    /// <summary>Whether this activation has issued its runtime deactivation request. Exposed for unit tests.</summary>
    internal bool DeactivationIssued => _deactivationIssued;

    /// <summary>
    /// Fences new point and batch writes, then requests deactivation once every
    /// admitted write has drained. Every <c>DeactivateOnIdle</c> this grain issues
    /// goes through here; see the class remarks for why.
    /// </summary>
    private void RequestDeactivationFencingPointWrites()
    {
        _deactivationRequested = true;
        IssueDeactivationIfWritesDrained();
    }

    private void IssueDeactivationIfWritesDrained()
    {
        if (!_deactivationRequested || _deactivationIssued
            || _interleavedPointWritesInFlight != 0
            || _transactionResolutionsHoldingDeactivation != 0
            || _leafDivisionsInFlight != 0
            || Volatile.Read(ref _interleavedBatchWritesInFlight) != 0)
        {
            return;
        }

        try
        {
            this.DeactivateOnIdle();
            _deactivationIssued = true;
        }
        catch
        {
            _deactivationRequested = false;
            throw;
        }
    }

    private void CompleteDeferredDeactivation()
    {
        // All release paths retain the activation scheduler: both batch methods and
        // the point-write filter await without ConfigureAwait(false).
        if (!_deactivationRequested) return;

        try
        {
            IssueDeactivationIfWritesDrained();
        }
        catch (Exception ex)
        {
            // The write has finished: a failed runtime request must not replace
            // its result. IssueDeactivationIfWritesDrained reopened admission.
            logger.LogWarning(ex,
                "Could not request deferred deactivation of shard {ShardKey}; the admission fence was cleared and the activation stays up.",
                context.GrainId.Key.ToString());
        }
    }

    /// <summary>
    /// Refuses a batch write that would exceed
    /// <see cref="LatticeOptions.MaxConcurrentBatchWritesPerShard"/> (issue #7068). Call it
    /// directly before <see cref="BeginBatchWrite"/>, with no await in between, so two
    /// batches cannot both take the last place.
    /// <para>
    /// The prepare of an atomic batch is counted but never refused. A refusal would leave its
    /// batch undecided or roll it back, and some callers cannot start again: a view and a
    /// grain index repeat a batch whose source is already written under a fixed operation id,
    /// and a resize passes on a prepare that the old copy has already applied.
    /// </para>
    /// </summary>
    private void ThrowIfBatchWriteLimitReached()
    {
        if (_deactivationRequested
            || LatticePreparedContext.Current
            || optionsResolver.GetMaxConcurrentBatchWritesPerShard(TreeId) is not { } limit
            || Volatile.Read(ref _interleavedBatchWritesInFlight) < limit)
        {
            return;
        }

        LatticeMetrics.RecordSaturationRefusal(TreeId, LatticeSaturationSource.ShardBatchWrites);
        throw new LatticeSaturatedException(
            $"Shard {ShardIndex} of tree '{TreeId}' has {limit} batch writes open, the most that "
            + $"{nameof(LatticeOptions.MaxConcurrentBatchWritesPerShard)} allows. It wrote nothing of this batch; send it again after a short pause.",
            TreeId,
            LatticeSaturationSource.ShardBatchWrites);
    }

    /// <summary>
    /// Admits a batch write, returning the epoch slot it counts in; pass it to
    /// <see cref="EndBatchWrite"/>.
    /// </summary>
    internal int BeginBatchWrite()
    {
        if (_deactivationRequested)
        {
            throw new ShardRootDeactivatingException(ShardKeyForFence());
        }

        var slot = (int)(_batchWriteEpoch & 1);
        _batchWritesInFlightByEpoch[slot]++;
        Interlocked.Increment(ref _interleavedBatchWritesInFlight);
        return slot;
    }

    internal void EndBatchWrite(int slot)
    {
        if (--_batchWritesInFlightByEpoch[slot] == 0 && _batchEpochDrained is { } drained)
        {
            _batchEpochDrained = null;
            drained.TrySetResult();
        }

        if (Interlocked.Decrement(ref _interleavedBatchWritesInFlight) == 0)
        {
            CompleteDeferredDeactivation();
        }
    }

    /// <summary>
    /// Waits until every batch write admitted before this call has finished,
    /// including its leaf calls (issue #5642). A batch write admitted afterwards
    /// counts in the next epoch and is not waited for. Called from a serial turn
    /// after it has changed routing, it returns once no batch write that could
    /// still act on the old routing is in flight. Each call waits its epoch out
    /// before the next can reuse the slot, so one that comes meanwhile waits: a batch
    /// write can call this too, beside a serial turn (issue #7149).
    /// </summary>
    internal async Task DrainBatchWritesAdmittedBeforeAsync()
    {
        while (_batchWriteDrain is { IsCompleted: false } running)
            await running;
        await (_batchWriteDrain = DrainBatchWritesOfThisEpochAsync());
    }

    private Task? _batchWriteDrain;

    private async Task DrainBatchWritesOfThisEpochAsync()
    {
        var slot = (int)(_batchWriteEpoch & 1);
        _batchWriteEpoch++;
        while (_batchWritesInFlightByEpoch[slot] > 0)
        {
            _batchEpochDrained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await _batchEpochDrained.Task;
        }
    }

    /// <summary>
    /// Classifies an incoming call for the quiesce guard.
    /// </summary>
    internal static IncomingTurnKind ClassifyIncomingTurn(IInvokable request)
    {
        if (request.GetInterfaceType() == typeof(IShardRootGrain))
        {
            var methodName = request.GetMethodName();
            if (methodName == nameof(IShardRootGrain.SetAsync))
            {
                return IncomingTurnKind.PointWrite;
            }

            if (IsTransactionResolutionMethod(methodName))
            {
                return IncomingTurnKind.TransactionResolution;
            }
        }

        var method = request.GetMethod();
        if (method is not null
            && AlwaysInterleaveByMethod.GetOrAdd(method, static m => m.IsDefined(typeof(AlwaysInterleaveAttribute), inherit: true)))
        {
            return IncomingTurnKind.Interleaved;
        }

        return IncomingTurnKind.Serial;
    }

    /// <summary>
    /// The <see cref="IShardRootGrain"/> calls an atomic-write saga, and every other
    /// resolver of a saga's prepares, makes on each shard it touched: the split-forward
    /// closure, the original-prepare-stamp read-back and the terminal. They are
    /// <see cref="AlwaysInterleaveAttribute"/>, so they no longer queue behind one
    /// another as serial turns, and the quiesce guard keeps each of them atomic against
    /// every serial turn (see <see cref="IncomingTurnKind.TransactionResolution"/>).
    /// </summary>
    internal static bool IsTransactionResolutionMethod(string? methodName) => methodName switch
    {
        nameof(IShardRootGrain.GetSplitForwardTargetsAsync) => true,
        nameof(IShardRootGrain.GetSplitForwardSlotsAsync) => true,
        nameof(IShardRootGrain.GetOriginalPrepareStampsAsync) => true,
        nameof(IShardRootGrain.AppendTxTerminalAsync) => true,
        _ => false,
    };

    /// <summary>
    /// Runs a transaction-resolution call, first waiting out any active serial turn,
    /// and counts it so that a serial turn arriving later waits for it to finish. It is
    /// never refused - its callers (sagas, replication apply, split sweeps, the resize
    /// mirror) do not retry a deactivation refusal. One that arrives once this
    /// activation has requested its own deactivation still excludes serial turns but
    /// does not hold the deactivation, as the serial turn it replaces did not, so a
    /// steady stream of them cannot hold the deactivation off.
    /// </summary>
    private Task InvokeTransactionResolutionAsync(IIncomingGrainCallContext context)
    {
        if (_serialTurnsActive > 0)
        {
            return InvokeTransactionResolutionAfterSerialTurnsAsync(context);
        }

        return InvokeAdmittedTransactionResolution(context);
    }

    private async Task InvokeTransactionResolutionAfterSerialTurnsAsync(IIncomingGrainCallContext context)
    {
        // Loop: another serial turn may have become active between the release and
        // this continuation running.
        while (_serialTurnsActive > 0)
        {
            _serialTurnsReleased ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await _serialTurnsReleased.Task;
        }

        await InvokeAdmittedTransactionResolution(context);
    }

    private Task InvokeAdmittedTransactionResolution(IIncomingGrainCallContext context)
    {
        // Counted for serial-turn exclusion always; for the deferred deactivation only
        // when admitted before it was requested, as a serial turn never held it either.
        var holdsDeactivation = !_deactivationRequested;
        _transactionResolutionsInFlight++;
        if (holdsDeactivation) _transactionResolutionsHoldingDeactivation++;
        Task invocation;
        try
        {
            invocation = InvokeRoutingFiltered(context);
        }
        catch
        {
            EndTransactionResolution(holdsDeactivation);
            throw;
        }

        if (invocation.IsCompleted)
        {
            EndTransactionResolution(holdsDeactivation);
            return invocation;
        }

        return AwaitTransactionResolutionAsync(invocation, holdsDeactivation);
    }

    private async Task AwaitTransactionResolutionAsync(Task invocation, bool holdsDeactivation)
    {
        try
        {
            await invocation;
        }
        finally
        {
            EndTransactionResolution(holdsDeactivation);
        }
    }

    private void EndTransactionResolution(bool holdsDeactivation)
    {
        if (--_transactionResolutionsInFlight == 0)
        {
            ReleaseSerialTurnDrainIfIdle();
        }

        if (holdsDeactivation && --_transactionResolutionsHoldingDeactivation == 0)
        {
            CompleteDeferredDeactivation();
        }
    }

    /// <summary>
    /// Whether <paramref name="request"/> is a serial read that need not wait for a
    /// root-driven leaf division (issue #6958). Each looks keys up one by one, and the
    /// leaf a division is taking a key from passes the lookup on to the leaf that has it
    /// (issues #6951 and #6959), so none can miss an acknowledged row. In every other
    /// respect such a read is a serial turn: it waits for point writes and transaction
    /// resolutions, a run yields to it, and no write's division is taken while it runs.
    /// <para>
    /// The list is closed: a method that is not on it waits for divisions. Scans, counts
    /// and statistics must stay off it while they can leave out a row that is moving
    /// (issue #6966), and so must every call that changes data or topology.
    /// </para>
    /// </summary>
    internal static bool RunsBesideLeafDivision(IInvokable request) =>
        request.GetInterfaceType() == typeof(IShardRootGrain)
        && request.GetMethodName() is nameof(IShardRootGrain.GetAsync)
            or nameof(IShardRootGrain.ExistsAsync)
            or nameof(IShardRootGrain.GetWithVersionAsync)
            or nameof(IShardRootGrain.GetManyAsync)
            or nameof(IShardRootGrain.GetRawEntryAsync)
            or nameof(IShardRootGrain.GetRawEntriesAsync)
            or nameof(IShardRootGrain.GetVisibleRawEntriesAsync);

    /// <summary>
    /// Wakes a waiting serial turn once it may be able to run. A read may as soon as the
    /// point calls are done, so a division still in flight does not hold the wake back;
    /// a turn that must also wait for the division looks again and waits on.
    /// </summary>
    private void ReleaseSerialTurnDrainIfIdle()
    {
        if (!PointCallsInFlight && _pointWritesDrained is { } drained)
        {
            _pointWritesDrained = null;
            drained.TrySetResult();
        }
    }

    /// <summary>
    /// Runs a point write, first waiting out any active serial turn. Refuses it
    /// once this activation has requested its own deactivation.
    /// </summary>
    private Task InvokePointWriteAsync(IIncomingGrainCallContext context)
    {
        if (_deactivationRequested)
        {
            return Task.FromException(new ShardRootDeactivatingException(ShardKeyForFence()));
        }

        if (_serialTurnsActive > 0)
        {
            return InvokePointWriteAfterSerialTurnsAsync(context);
        }

        return InvokeAdmittedPointWrite(context);
    }

    private string ShardKeyForFence() => this.GetGrainId().Key.ToString()!;

    private async Task InvokePointWriteAfterSerialTurnsAsync(IIncomingGrainCallContext context)
    {
        // Loop: another serial turn may have become active between the release
        // and this continuation running.
        using var awaitDiag = AwaitDiagnostics.Enabled
            ? AwaitDiagnostics.Begin(
                "shard.point-wait-serial",
                this.GetGrainId(),
                $"owner={_serialTurnOwner} serialActive={_serialTurnsActive} pointInFlight={_interleavedPointWritesInFlight}")
            : default;
        while (_serialTurnsActive > 0)
        {
            _serialTurnsReleased ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await _serialTurnsReleased.Task;
        }

        // The serial turn this write waited out may have been the one that
        // requested deactivation (ForceDeactivateAsync, for example).
        if (_deactivationRequested)
        {
            throw new ShardRootDeactivatingException(ShardKeyForFence());
        }

        // Or a bootstrap drop-floor arm, which raised the floor epoch (#4549).
        ThrowIfFloorAdmissionStale();

        await InvokeAdmittedPointWrite(context);
    }

    private Task InvokeAdmittedPointWrite(IIncomingGrainCallContext context)
    {
        _pointWriteAdmissionEpoch++;
        _interleavedPointWritesInFlight++;
        Task invocation;
        try
        {
            invocation = InvokeRoutingFiltered(context);
        }
        catch
        {
            EndPointWrite();
            throw;
        }

        if (invocation.IsCompleted)
        {
            EndPointWrite();
            return invocation;
        }

        return AwaitPointWriteAsync(invocation);
    }

    private async Task AwaitPointWriteAsync(Task invocation)
    {
        try
        {
            await invocation;
        }
        finally
        {
            EndPointWrite();
        }
    }

    private void EndPointWrite()
    {
        if (--_interleavedPointWritesInFlight == 0)
        {
            ReleaseSerialTurnDrainIfIdle();
            CompleteDeferredDeactivation();
        }
    }

    /// <summary>
    /// Runs a serial turn: holds back new point writes, waits for in-flight ones, and
    /// for root-driven leaf divisions unless it is a read that need not, then invokes.
    /// </summary>
    private Task InvokeSerialTurnAsync(IIncomingGrainCallContext context)
    {
        _serialTurnsActive++;
        if (AwaitDiagnostics.Enabled)
        {
            _serialTurnDiagScope.Dispose();
            _serialTurnOwner = context.Request.GetInterfaceName() + "." + context.Request.GetMethodName();
            _serialTurnDiagScope = AwaitDiagnostics.Begin(
                "shard.serial-turn",
                this.GetGrainId(),
                $"method={_serialTurnOwner} pointInFlight={_interleavedPointWritesInFlight}");
        }

        if (SerialExcludedCallsInFlight)
        {
            var besideDivision = RunsBesideLeafDivision(context.Request);
            if (!besideDivision || PointCallsInFlight)
            {
                return InvokeSerialTurnAfterDrainAsync(context, besideDivision);
            }
        }

        Task invocation;
        try
        {
            invocation = InvokeRoutingFiltered(context);
        }
        catch
        {
            EndSerialTurn();
            throw;
        }

        if (invocation.IsCompleted)
        {
            EndSerialTurn();
            return invocation;
        }

        return AwaitSerialTurnAsync(invocation);
    }

    private async Task InvokeSerialTurnAfterDrainAsync(IIncomingGrainCallContext context, bool besideDivision)
    {
        try
        {
            using (AwaitDiagnostics.Enabled
                ? AwaitDiagnostics.Begin(
                    "shard.serial-drain-wait",
                    this.GetGrainId(),
                    $"method={_serialTurnOwner} pointInFlight={_interleavedPointWritesInFlight} divisionsInFlight={_leafDivisionsInFlight}")
                : default)
            {
                while (besideDivision ? PointCallsInFlight : SerialExcludedCallsInFlight)
                {
                    _pointWritesDrained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    await _pointWritesDrained.Task;
                }
            }

            await InvokeRoutingFiltered(context);
        }
        finally
        {
            EndSerialTurn();
        }
    }

    private async Task AwaitSerialTurnAsync(Task invocation)
    {
        try
        {
            await invocation;
        }
        finally
        {
            EndSerialTurn();
        }
    }

    private void EndSerialTurn()
    {
        if (--_serialTurnsActive == 0)
        {
            _serialTurnDiagScope.Dispose();
            _serialTurnDiagScope = default;
        }

        if (_serialTurnsActive == 0 && _serialTurnsReleased is { } released)
        {
            _serialTurnsReleased = null;
            released.TrySetResult();
        }
    }

    /// <summary>
    /// How the quiesce guard treats an incoming call.
    /// </summary>
    internal enum IncomingTurnKind
    {
        /// <summary>A point <see cref="IShardRootGrain.SetAsync(string, byte[])"/>, either overload.</summary>
        PointWrite,

        /// <summary>Any other always-interleave call; not held back and does not hold anything back.</summary>
        Interleaved,

        /// <summary>
        /// A saga's per-shard resolution call (<see cref="IsTransactionResolutionMethod"/>):
        /// concurrent with every call but a serial turn, against which it is exclusive,
        /// as a point write is, without ever being refused.
        /// </summary>
        TransactionResolution,

        /// <summary>A non-reentrant call; exclusive against point writes.</summary>
        Serial,
    }
}
