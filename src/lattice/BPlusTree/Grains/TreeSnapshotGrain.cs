using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Snapshots a source tree into a new destination tree, copying the live
/// entries of every physical shard the source's routing map names into the
/// destination shard with the same index. Supports offline mode (source
/// tree locked during copy) and online mode (source tree remains available).
/// <para>
/// The destination is registered with the source's pinned shard count, its
/// routing map, and its split allocation high-water mark (see
/// <see cref="InitiateSnapshotStateAsync"/>), so a slot routes to the same
/// physical index on both trees and an index-for-index copy and shadow-forward
/// land every key on the shard that owns it. The shards visited are the union
/// of <c>0</c> to <c>ShardCount - 1</c> and every index the map names
/// (<see cref="RoutedShardIndices"/>), so a shard an adaptive split allocated
/// above the pinned count is copied too (issue 3880). A copied entry is kept
/// only when the map routes it to the shard it was read from: a split leaves a
/// sealed copy of every entry it moved on the shard that gave the slots up,
/// hidden from reads there but returned by the drain's
/// <c>GetLiveRawEntriesAsync</c>, and copying it would resurrect the value
/// the key held when the split moved it.
/// </para>
/// <para>
/// Follows the same reminder + keepalive + grain-timer pattern used by
/// <see cref="TombstoneCompactionGrain"/> and <see cref="TreeResizeGrain"/>.
/// Progress is persisted per-phase so that a silo restart mid-snapshot can
/// resume without data loss.
/// </para>
/// Key format: <c>{sourceTreeId}</c>.
/// </summary>
internal sealed partial class TreeSnapshotGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    LatticeOptionsResolver optionsResolver,
    ILogger<TreeSnapshotGrain> logger,
    [PersistentState("tree-snapshot", LatticeOptions.StorageProviderName)]
    IPersistentState<TreeSnapshotState> state)
    : CoordinatorGrain<TreeSnapshotGrain>(context, reminderRegistry, logger), ITreeSnapshotGrain
{
    private const int MaxRetriesPerPhase = 1;

    private string SourceTreeId => Context.GrainId.Key.ToString()!;
    private LatticeOptions Options => optionsMonitor.Get(SourceTreeId);

    /// <summary>
    /// The physical tree whose shards the snapshot reads, pinned when it
    /// started (see <see cref="TreeSnapshotState.SourcePhysicalTreeId"/>).
    /// Every source-shard address goes through this rather than
    /// <see cref="SourceTreeId"/>, which after a resize names the retired copy.
    /// </summary>
    private string SourcePhysicalTreeId => string.IsNullOrEmpty(state.State.SourcePhysicalTreeId)
        ? SourceTreeId
        : state.State.SourcePhysicalTreeId;

    /// <summary>
    /// The physical shard indices this snapshot visits, in ascending order (see
    /// <see cref="TreeSnapshotState.ShardIndices"/>). <see cref="TreeSnapshotState.NextShardIndex"/>
    /// is a position in this array.
    /// </summary>
    private int[] CopiedShardIndices =>
        RoutedShardIndices.OrContiguous(state.State.ShardIndices, state.State.ShardCount);

    /// <inheritdoc />
    protected override string KeepaliveReminderName => "snapshot-keepalive";

    /// <inheritdoc />
    protected override bool InProgress => state.State.InProgress;

    /// <inheritdoc />
    protected override string LogContext => $"tree {SourceTreeId}";

    // What the interleaved GetProgressAsync answers from. Every transition
    // mutates the in-memory state first, then awaits the write, and reverts the
    // mutation if the write fails - so an interleaved read of the live state
    // could report progress that is then rolled back. This copy moves only once
    // a write has succeeded, and is captured at activation from the persisted
    // state, so the progress it reports never runs ahead of disk.
    private SnapshotProgress? _durableProgress;

    private SnapshotProgress DurableProgress => _durableProgress ??= CaptureProgress();

    private SnapshotProgress CaptureProgress()
    {
        var snapshot = state.State;
        if (!snapshot.InProgress)
        {
            return new SnapshotProgress(false, snapshot.Complete, snapshot.OperationId, snapshot.Phase, 0, 0,
                snapshot.FailureReason);
        }

        var total = snapshot.ShardIndices?.Length ?? snapshot.ShardCount;
        var copied = Math.Min(total, snapshot.NextShardIndex + (snapshot.DrainedPositions?.Count ?? 0));
        return new SnapshotProgress(true, snapshot.Complete, snapshot.OperationId, snapshot.Phase, copied, total);
    }

    /// <inheritdoc />
    protected override Task OnActivateCoreAsync(CancellationToken cancellationToken)
    {
        _durableProgress = CaptureProgress();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Persists <see cref="TreeSnapshotState"/> and, only once the write has
    /// succeeded, publishes the progress it records to <see cref="GetProgressAsync"/>.
    /// </summary>
    private async Task WriteSnapshotStateAsync()
    {
        var written = CaptureProgress();
        await state.WriteStateAsync();
        _durableProgress = written;
    }

    /// <inheritdoc />
    public Task<SnapshotProgress> GetProgressAsync() => Task.FromResult(DurableProgress);

    public async Task SnapshotAsync(string destinationTreeId, SnapshotMode mode,
        int? maxLeafKeys = null, int? maxInternalChildren = null)
    {
        // A standalone snapshot owns the shadow-forward an online copy installs
        // on the source shards, so it releases it on completion; nothing else
        // would, and the source would keep mirroring every write into the
        // (by then independent) destination tree forever.
        await StartSnapshotAsync(destinationTreeId, mode, maxLeafKeys, maxInternalChildren,
            Guid.NewGuid().ToString("N"), SourceTreeId, releasesShadowForwardOnCompletion: true);
    }

    /// <inheritdoc />
    public Task SnapshotWithOperationIdAsync(string destinationTreeId, SnapshotMode mode,
        int? maxLeafKeys, int? maxInternalChildren, string operationId, string logicalTreeId) =>
        StartSnapshotAsync(destinationTreeId, mode, maxLeafKeys, maxInternalChildren,
            operationId, logicalTreeId, releasesShadowForwardOnCompletion: false);

    private async Task StartSnapshotAsync(string destinationTreeId, SnapshotMode mode,
        int? maxLeafKeys, int? maxInternalChildren, string operationId, string logicalTreeId,
        bool releasesShadowForwardOnCompletion)
    {
        ArgumentNullException.ThrowIfNull(destinationTreeId);
        ArgumentException.ThrowIfNullOrEmpty(operationId);
        ArgumentNullException.ThrowIfNull(logicalTreeId);

        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, SourceTreeId, LatticeOperation.Admin);

        if (maxLeafKeys is not null && maxLeafKeys <= 1)
            throw new ArgumentOutOfRangeException(nameof(maxLeafKeys), "Must be greater than 1.");
        if (maxInternalChildren is not null && maxInternalChildren <= 2)
            throw new ArgumentOutOfRangeException(nameof(maxInternalChildren), "Must be greater than 2.");

        if (string.Equals(SourceTreeId, destinationTreeId, StringComparison.Ordinal))
            throw new ArgumentException("Destination tree ID must differ from the source tree ID.", nameof(destinationTreeId));

        if (destinationTreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
            throw new ArgumentException($"Destination tree ID must not start with the reserved prefix '{LatticeConstants.SystemTreePrefix}'.", nameof(destinationTreeId));

        if (state.State.InProgress)
        {
            // Idempotent if same parameters.
            if (state.State.DestinationTreeId == destinationTreeId &&
                state.State.Mode == mode &&
                state.State.MaxLeafKeys == maxLeafKeys &&
                state.State.MaxInternalChildren == maxInternalChildren)
                return;

            throw new InvalidOperationException(
                $"A snapshot is already in progress for tree '{SourceTreeId}' to destination '{state.State.DestinationTreeId}'.");
        }

        if (state.State.Complete)
        {
            state.State.Complete = false;
        }

        // Capture the source's routing. Splits and reshards write the routing
        // map and the split allocation high-water mark to the LOGICAL tree's
        // entry, never to the physical copy an alias points at, so the logical
        // id is what is read. System trees never carry a custom map, and reading
        // one would be a circular registry call.
        var registry = grainFactory.GetLatticeRegistry();
        var routingTreeId = string.IsNullOrEmpty(logicalTreeId) ? SourceTreeId : logicalTreeId;
        var sourceEntry = routingTreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal)
            ? null
            : await registry.GetEntryAsync(routingTreeId);

        // Resolve the source tree's pinned structural sizing from the registry.
        // When routingTreeId matches SourceTreeId (the standard snapshot case),
        // sourceEntry already holds the registry row and optionsResolver.Resolve
        // resolves synchronously without issuing a second registry grain RPC.
        // The destination tree is created by this grain (see InitiateSnapshotStateAsync)
        // and inherits the source's ShardCount - there is no pre-existing
        // destination to compare against, so no "shard counts must match"
        // check against destOptions.ShardCount is required.
        var sourceResolved = string.Equals(routingTreeId, SourceTreeId, StringComparison.Ordinal)
            ? optionsResolver.Resolve(SourceTreeId, sourceEntry)
            : await optionsResolver.ResolveAsync(SourceTreeId);

        // The destination must not already exist. That is enforced by the
        // registration itself (requireNewDestination), which observes the row
        // and creates it in one registry call, rather than by a separate
        // ExistsAsync probe ahead of it.
        await InitiateSnapshotStateCoreAsync(destinationTreeId, mode, sourceResolved.ShardCount,
            maxLeafKeys, maxInternalChildren, operationId, logicalTreeId,
            releasesShadowForwardOnCompletion, sourceEntry, requireNewDestination: true);
        await StartCoordinatorAsync();
    }

    /// <summary>
    /// Persists snapshot intent and registers the destination tree in the registry.
    /// For offline mode, sets <see cref="SnapshotPhase.Lock"/> so that shard marking
    /// is deferred to <see cref="LockSourceShardsAsync"/>. Exposed as <c>internal</c>
    /// for unit testing.
    /// </summary>
    /// <param name="releasesShadowForwardOnCompletion">
    /// Whether <see cref="CompleteSnapshotAsync"/> releases the online copy's
    /// shadow-forward on the source shards. <see langword="true"/> for a
    /// standalone snapshot; <see langword="false"/> for a coordinator that
    /// manages the shadow-forward itself.
    /// </param>
    /// <param name="destinationTreeId">The physical destination tree id.</param>
    /// <param name="logicalTreeId">The optional logical source tree id.</param>
    /// <param name="maxInternalChildren">The optional destination internal-node fan-out limit.</param>
    /// <param name="maxLeafKeys">The optional destination leaf key-count limit.</param>
    /// <param name="mode">The snapshot mode.</param>
    /// <param name="operationId">The optional operation id for the snapshot.</param>
    /// <param name="shardCount">The number of destination shards.</param>
    internal async Task InitiateSnapshotStateAsync(string destinationTreeId, SnapshotMode mode,
        int shardCount, int? maxLeafKeys = null, int? maxInternalChildren = null,
        string? operationId = null, string? logicalTreeId = null,
        bool releasesShadowForwardOnCompletion = false)
    {
        var registry = grainFactory.GetLatticeRegistry();
        var routingTreeId = string.IsNullOrEmpty(logicalTreeId) ? SourceTreeId : logicalTreeId;
        var sourceEntry = routingTreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal)
            ? null
            : await registry.GetEntryAsync(routingTreeId);
        await InitiateSnapshotStateCoreAsync(destinationTreeId, mode, shardCount,
            maxLeafKeys, maxInternalChildren, operationId, logicalTreeId,
            releasesShadowForwardOnCompletion, sourceEntry);
    }

    private async Task InitiateSnapshotStateCoreAsync(
        string destinationTreeId, SnapshotMode mode, int shardCount,
        int? maxLeafKeys, int? maxInternalChildren, string? operationId,
        string? logicalTreeId, bool releasesShadowForwardOnCompletion,
        TreeRegistryEntry? sourceEntry, bool requireNewDestination = false)
    {
        await QuiesceCarriedSliceWorkAsync();

        var registry = grainFactory.GetLatticeRegistry();
        var routingTreeId = string.IsNullOrEmpty(logicalTreeId) ? SourceTreeId : logicalTreeId;
        // The front door already captured this row for sizing. Reuse the same
        // alias/map/high-water snapshot when persisting the copy's intent.
        var sourceMap = sourceEntry?.ShardMap;
        var shardIndices = RoutedShardIndices.Resolve(shardCount, sourceMap);

        // Register the destination tree in the registry before any data is written.
        // Always seed the ShardCount pin from the source so the registry
        // resolver has a complete structural pin for the destination tree.
        // MaxLeafKeys / MaxInternalChildren are propagated only when the
        // caller overrode them (resize case); otherwise the registry-grain's
        // seeding fills defaults. The source's routing map and split
        // high-water mark are carried over so every slot routes to the same
        // physical index on both trees - the index-for-index copy and
        // shadow-forward depend on it - and a later split of the destination
        // allocates above every index the copy populated.
        var entry = DerivedTreeEntries.ForCopy(
            sourceMap,
            sourceEntry?.NextShardIndex,
            shardCount,
            maxLeafKeys,
            maxInternalChildren,
            derivedFrom: releasesShadowForwardOnCompletion ? null : logicalTreeId);

        // Pin the physical tree the copy reads. A resized tree's logical id
        // aliases its live data to the resized copy, while the shards under the
        // logical id itself are the retired copy (in its rejecting phase, then
        // soft-deleted and purged), so copying those would snapshot stale or
        // empty data. A resize coordinator addresses this grain by an already
        // resolved physical id, which resolves to itself. System trees never
        // resolve aliases: the registry is itself a system tree.
        // When no logical id was supplied the routing read above already fetched
        // the source's own entry, and ResolveAsync is a projection of it
        // (PhysicalTreeId ?? id), so that entry answers without a second
        // registry round trip.
        var sourceIsSystemTree = SourceTreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal);
        var sourcePhysicalTreeId = sourceIsSystemTree
            ? SourceTreeId
            : string.Equals(routingTreeId, SourceTreeId, StringComparison.Ordinal)
                ? sourceEntry?.PhysicalTreeId ?? SourceTreeId
                : await registry.ResolveAsync(SourceTreeId);
        if (string.IsNullOrEmpty(sourcePhysicalTreeId)) sourcePhysicalTreeId = SourceTreeId;

        // A resize copy becomes the tree's live physical tree once the alias
        // swaps, and the swap clears the logical row's placement, so the copy
        // must carry the source's WAL placement pin or every partition an
        // operator moved silently falls back to the default provider. It is
        // carried at registration because the shadow-forward writes the copy's
        // WAL as soon as it is installed. Move fences are not carried: they
        // belong to a move copying the source's own WAL. A standalone snapshot
        // is an independent tree and keeps the default placement.
        if (!releasesShadowForwardOnCompletion && !sourceIsSystemTree)
        {
            var sourcePin = string.Equals(sourcePhysicalTreeId, routingTreeId, StringComparison.Ordinal)
                ? sourceEntry?.WalPlacement
                : await registry.GetWalPlacementAsync(sourcePhysicalTreeId);
            if (sourcePin is not null
                && (sourcePin.Version != 0
                    || sourcePin.Overrides is { Count: > 0 }
                    || !string.Equals(sourcePin.DefaultProviderKey, IWalStorageProviderCatalog.DefaultProviderKey, StringComparison.Ordinal)))
            {
                entry = entry with { WalPlacement = sourcePin with { Fences = null } };
            }
        }

        if (requireNewDestination)
        {
            // The front door refuses an existing destination. Registering and
            // observing whether this call created the row is one registry hop,
            // where a separate existence probe followed by RegisterAsync was two
            // (and left a window between them). Nothing below has run yet, so a
            // refusal leaves the grain's state untouched.
            var (created, _) = await registry.RegisterAndGetEntryAsync(destinationTreeId, entry);
            if (!created)
                throw new InvalidOperationException(
                    $"Destination tree '{destinationTreeId}' already exists. Choose a new tree ID.");
        }
        else
        {
            await registry.RegisterAsync(destinationTreeId, entry);
        }

        // Snapshot every field the mutation set touches so a failing
        // WriteStateAsync leaves the activation observably equal to what
        // disk (and any future reactivation) see. Without this, the
        // in-memory InProgress / DestinationTreeId / Mode / OperationId
        // would survive the throw and the SnapshotAsync idempotency guard
        // at L73-84 would short-circuit subsequent retries on dirty values -
        // a transient storage failure becoming a permanent "snapshot never
        // started" state until the activation recycles. The cross-grain
        // registry.RegisterAsync above is intentionally not reverted: it
        // is idempotent on the destination key and a retry will succeed
        // (or surface a separate failure) on its own merits.
        var prevInProgress = state.State.InProgress;
        var prevPhase = state.State.Phase;
        var prevNextShardIndex = state.State.NextShardIndex;
        var prevShardRetries = state.State.ShardRetries;
        var prevCopyCursorKeyStart = state.State.CopyCursorKey;
        var prevDestinationTreeId = state.State.DestinationTreeId;
        var prevMode = state.State.Mode;
        var prevOperationId = state.State.OperationId;
        var prevShardCount = state.State.ShardCount;
        var prevMaxLeafKeys = state.State.MaxLeafKeys;
        var prevMaxInternalChildren = state.State.MaxInternalChildren;
        var prevComplete = state.State.Complete;
        var prevLogicalTreeId = state.State.LogicalTreeId;
        var prevReleasesShadowForward = state.State.ReleasesShadowForwardOnCompletion;
        var prevSourcePhysicalTreeId = state.State.SourcePhysicalTreeId;
        var prevShardIndices = state.State.ShardIndices;
        var prevSourceShardMap = state.State.SourceShardMap;
        var prevDrainCursors = state.State.DrainCursors;
        var prevDrainedPositions = state.State.DrainedPositions;
        var prevFailedTicks = state.State.FailedTicks;
        var prevFailureReason = state.State.FailureReason;
        var prevMigrationWaitStarted = state.State.MigrationWaitStartedTicks;
        var prevCommittedBatches = state.State.CommittedBatches;

        // Persist intent BEFORE any shard-marking side effects.
        state.State.InProgress = true;
        state.State.Phase = mode switch
        {
            SnapshotMode.Offline => SnapshotPhase.Lock,
            SnapshotMode.Online => SnapshotPhase.ShadowBegin,
            _ => throw new ArgumentOutOfRangeException(nameof(mode)),
        };
        state.State.NextShardIndex = 0;
        state.State.ShardRetries = 0;
        state.State.CopyCursorKey = null;
        state.State.DestinationTreeId = destinationTreeId;
        state.State.Mode = mode;
        state.State.OperationId = operationId ?? Guid.NewGuid().ToString("N");
        state.State.ShardCount = shardCount;
        state.State.MaxLeafKeys = maxLeafKeys;
        state.State.MaxInternalChildren = maxInternalChildren;
        state.State.Complete = false;
        state.State.LogicalTreeId = logicalTreeId ?? "";
        state.State.ReleasesShadowForwardOnCompletion = releasesShadowForwardOnCompletion;
        state.State.SourcePhysicalTreeId = sourcePhysicalTreeId;
        state.State.ShardIndices = shardIndices;
        state.State.SourceShardMap = sourceMap;
        state.State.DrainCursors = null;
        state.State.DrainedPositions = null;
        state.State.FailedTicks = 0;
        state.State.FailureReason = null;
        state.State.MigrationWaitStartedTicks = null;
        state.State.CommittedBatches = null;
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.Phase = prevPhase;
            state.State.NextShardIndex = prevNextShardIndex;
            state.State.ShardRetries = prevShardRetries;
            state.State.CopyCursorKey = prevCopyCursorKeyStart;
            state.State.DestinationTreeId = prevDestinationTreeId;
            state.State.Mode = prevMode;
            state.State.OperationId = prevOperationId;
            state.State.ShardCount = prevShardCount;
            state.State.MaxLeafKeys = prevMaxLeafKeys;
            state.State.MaxInternalChildren = prevMaxInternalChildren;
            state.State.Complete = prevComplete;
            state.State.LogicalTreeId = prevLogicalTreeId;
            state.State.ReleasesShadowForwardOnCompletion = prevReleasesShadowForward;
            state.State.SourcePhysicalTreeId = prevSourcePhysicalTreeId;
            state.State.ShardIndices = prevShardIndices;
            state.State.SourceShardMap = prevSourceShardMap;
            state.State.DrainCursors = prevDrainCursors;
            state.State.DrainedPositions = prevDrainedPositions;
            state.State.FailedTicks = prevFailedTicks;
            state.State.FailureReason = prevFailureReason;
            state.State.MigrationWaitStartedTicks = prevMigrationWaitStarted;
            state.State.CommittedBatches = prevCommittedBatches;
            throw;
        }

        // A copy that is to replace its logical tree behind an alias (a resize) is
        // re-shipped from its log start by the logical tree's replication shippers
        // once the alias swaps to it, so its log is held while it is built
        // (#5471). Armed before the first write to the copy.
        await RenewCopyLogHoldAsync();
    }

    /// <summary>
    /// Arms or renews the bounded hold on the copy's WAL while a copy that backs
    /// a logical tree is built (#5471). A snapshot to an independent destination
    /// holds nothing. Best effort.
    /// </summary>
    private Task RenewCopyLogHoldAsync() =>
        state.State.InProgress
        && !string.IsNullOrEmpty(state.State.LogicalTreeId)
        && !state.State.ReleasesShadowForwardOnCompletion
        && state.State.DestinationTreeId is { } copy
            ? WalCopyLogHold.ArmAsync(grainFactory, copy, SourcePhysicalTreeId, Logger)
            : Task.CompletedTask;

    /// <summary>
    /// Marks every source shard the copy reads (see
    /// <see cref="TreeSnapshotState.ShardIndices"/>) as deleted. Called once when the
    /// <see cref="SnapshotPhase.Lock"/> phase is processed (offline mode only).
    /// Exposed as <c>internal</c> for unit testing.
    /// </summary>
    internal async Task LockSourceShardsAsync()
    {
        var shardIndices = CopiedShardIndices;
        var tasks = new Task[shardIndices.Length];
        for (int i = 0; i < shardIndices.Length; i++)
        {
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{SourcePhysicalTreeId}/{shardIndices[i]}");
            tasks[i] = shard.MarkDeletedAsync();
        }
        await Task.WhenAll(tasks);
        var committedBatches = await ReadCommittedBatchesAsync();

        // Snapshot the two fields the Lock->Copy flip mutates so a failing
        // persist doesn't leak Phase=Copy / ShardRetries=0 ahead of disk.
        // Bundled with the high-priority guarded sites per the same-grain
        // Class B rule: this site self-heals via Phase replay on a
        // subsequent reactivation, but a concurrent reader on the dirty
        // in-memory Phase could observe Copy while disk still says Lock.
        var prevPhase = state.State.Phase;
        var prevShardRetries = state.State.ShardRetries;
        var prevCommittedBatches = state.State.CommittedBatches;
        state.State.Phase = SnapshotPhase.Copy;
        state.State.ShardRetries = 0;
        state.State.CommittedBatches = committedBatches;
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.Phase = prevPhase;
            state.State.ShardRetries = prevShardRetries;
            state.State.CommittedBatches = prevCommittedBatches;
            throw;
        }
    }

    /// <summary>
    /// The batches with an open prepare on a locked source shard that are committed (issue #7111). The lock
    /// does not hold a decision up, because it is recorded in the transaction registry. So it is asked
    /// for once, for all shards, before the first one is copied.
    /// <para>
    /// A leaf that is loaded during the copy settles its batches with the registry by itself, and this
    /// answer does not reach it. So an open batch is waited for, up to <see cref="MaxOpenBatchWait"/>: once
    /// all are decided, the leaf comes to the same result. The locked shards take no new prepare meanwhile.
    /// </para>
    /// </summary>
    private async Task<List<Guid>> ReadCommittedBatchesAsync()
    {
        var open = (await Task.WhenAll(CopiedShardIndices.Select(ReadOpenBatchesAsync))).SelectMany(static batches => batches).Distinct().ToList();
        if (open.Count == 0) return [];
        var waitStarted = Stopwatch.GetTimestamp();
        var decisions = await TxRegistryFanOut.GetStatusManyForSettlementAsync(grainFactory, DecisionTreeId, open);
        while (open.Exists(batch => decisions.GetValueOrDefault(batch) is not (TxStatus.Committed or TxStatus.Aborted))
            && Stopwatch.GetElapsedTime(waitStarted) < MaxOpenBatchWait)
        {
            await Task.Delay(OpenBatchPollInterval);
            decisions = await TxRegistryFanOut.GetStatusManyForSettlementAsync(grainFactory, DecisionTreeId, open);
        }

        return open.FindAll(batch => decisions.GetValueOrDefault(batch) == TxStatus.Committed);

        async Task<HashSet<Guid>> ReadOpenBatchesAsync(int shardIndex)
        {
            var batches = new HashSet<Guid>();
            var (slots, virtualShardCount) = SlotsOf(shardIndex);
            var next = await grainFactory.GetGrain<IShardRootGrain>($"{SourcePhysicalTreeId}/{shardIndex}").GetLeftmostLeafIdAsync();
            while (next is { } leafId)
            {
                var page = await grainFactory.GetGrain<IBPlusLeafGrain>(leafId).GetPendingMutationsForSlotsAndNextSiblingAsync(slots, virtualShardCount);
                foreach (var prepare in page.Mutations) batches.Add(prepare.TransactionId);
                next = page.NextSibling;
            }

            return batches;
        }
    }

    /// <summary>
    /// How long an offline snapshot waits, with its source locked, for open batches to be decided. As long
    /// as a phase tick, so that the turn stays well inside the response timeout.
    /// </summary>
    internal static readonly TimeSpan MaxOpenBatchWait = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan OpenBatchPollInterval = TimeSpan.FromMilliseconds(100);

    /// <summary>The tree under which the source's batches record their decisions.</summary>
    private string DecisionTreeId => string.IsNullOrEmpty(state.State.LogicalTreeId) ? SourceTreeId : state.State.LogicalTreeId;

    public async Task RunSnapshotPassAsync()
    {
        if (!state.State.InProgress) return;

        await RenewCopyLogHoldAsync();
        if (!await SettleSourceRoutingAsync()) return;

        if (state.State.Phase == SnapshotPhase.Lock)
        {
            await LockSourceShardsAsync();
        }

        if (state.State.Phase == SnapshotPhase.ShadowBegin)
        {
            await BeginShadowForwardAllShardsAsync();
        }

        if (state.State.Mode == SnapshotMode.Online
            && state.State.Phase == SnapshotPhase.Copy
            && state.State.NextShardIndex < CopiedShardIndices.Length)
        {
            await DrainAllShardsOnlineAsync();
        }
        else
        {
            while (state.State.InProgress && state.State.NextShardIndex < CopiedShardIndices.Length)
            {
                await ProcessCurrentPhaseAsync();
            }
        }

        if (state.State.InProgress) await CompleteSnapshotAsync();
    }

    /// <summary>
    /// The longest a single <see cref="RunSnapshotSliceAsync"/> call may keep
    /// advancing before it banks its progress and returns. It sits well below
    /// Orleans' default thirty-second response timeout, so the caller never times
    /// out a slice that is behaving correctly, and it caps a large
    /// <see cref="LatticeOptions.BackgroundDrainMaxDuration"/> - which has no upper
    /// bound of its own - for the same reason (issue 3904).
    /// </summary>
    internal static readonly TimeSpan MaxSnapshotSliceDuration = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The wall-clock length of one snapshot slice:
    /// <see cref="LatticeOptions.BackgroundDrainMaxDuration"/> capped at
    /// <see cref="MaxSnapshotSliceDuration"/>. A zero or negative value, which
    /// disables the per-pass wall clock elsewhere, does not disable the slice: the
    /// slice bound is exactly the guarantee a timer-driven caller relies on, so it
    /// falls back to the cap instead.
    /// </summary>
    internal static TimeSpan SliceDuration(LatticeOptions options)
    {
        var configured = options.BackgroundDrainMaxDuration;
        return configured > TimeSpan.Zero && configured < MaxSnapshotSliceDuration
            ? configured
            : MaxSnapshotSliceDuration;
    }

    private static bool SliceExpired(long sliceStart, TimeSpan sliceDuration) =>
        Stopwatch.GetElapsedTime(sliceStart) >= sliceDuration;

    /// <summary>
    /// How long a slice waits for work it launched before carrying it to the next
    /// slice (#6467): the slice bound plus half again, for a copy finishing the pass
    /// it was in at the deadline. At the ten-second maximum slice this is fifteen
    /// seconds, well inside the thirty-second call deadline.
    /// </summary>
    internal static TimeSpan CarryAfter(TimeSpan sliceDuration) => sliceDuration + sliceDuration / 2;

    private static TimeSpan SliceRemaining(long sliceStart, TimeSpan sliceDuration)
    {
        var remaining = sliceDuration - Stopwatch.GetElapsedTime(sliceStart);
        return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
    }

    /// <summary>
    /// Shard copies a slice launched but did not see finish (#6467), keyed by
    /// position. A copy blocked in one destination call (an activation seed, a
    /// merge under back-pressure) cannot be interrupted at the slice deadline, so
    /// rather than hold the turn for it the slice leaves it running and the next
    /// slice adopts it instead of launching the same shard again. Activation memory
    /// only: a reactivated snapshot resumes every shard from its banked cursor.
    /// </summary>
    private Dictionary<int, Task<ShardDrainOutcome>>? _inFlightDrains;

    /// <summary>The operation <see cref="_inFlightDrains"/> belongs to.</summary>
    private string? _inFlightDrainsOpId;

    /// <summary>
    /// The ShadowBegin fan-out and prepared-bucket sweep a slice started but did
    /// not see finish (#6467); the next slice adopts it rather than start it again.
    /// </summary>
    private Task? _shadowBeginWork;

    /// <summary>The operation <see cref="_shadowBeginWork"/> belongs to.</summary>
    private string? _shadowBeginOpId;

    /// <summary>
    /// Waits for, then forgets, every piece of carried slice work. Called wherever
    /// the snapshot's operation ends or restarts, before any cleanup fan-out, so a
    /// later operation never adopts an earlier one's outcome, and a carried
    /// shadow-forward begin or destination merge can never land after the cleanup
    /// that was meant to follow it. This restores the ordering the snapshot had
    /// when a slice held its turn until its work finished; the wait is only ever as
    /// long as that turn would have been. Faults are not rethrown: the operation
    /// they belonged to is being ended or replaced.
    /// </summary>
    private async Task QuiesceCarriedSliceWorkAsync()
    {
        var carried = new List<Task>();
        if (_inFlightDrains is { } drains) carried.AddRange(drains.Values);
        if (_shadowBeginWork is { } shadow) carried.Add(shadow);
        _inFlightDrains = null;
        _inFlightDrainsOpId = null;
        _shadowBeginWork = null;
        _shadowBeginOpId = null;
        if (carried.Count == 0) return;

        try
        {
            await Task.WhenAll(carried);
        }
        catch (Exception ex)
        {
            Logger.LogDebug(ex, "Snapshot of tree {TreeId}: carried slice work faulted while being quiesced.", SourceTreeId);
        }
    }

    /// <summary>Whether a slice's copy is still running in the background. Test seam.</summary>
    internal int InFlightDrainCount => _inFlightDrains?.Count ?? 0;

    /// <summary>Whether a slice's ShadowBegin work is still running in the background. Test seam.</summary>
    internal bool ShadowBeginInFlight => _shadowBeginWork is not null;

    /// <inheritdoc />
    public Task<bool> RunSnapshotSliceAsync()
    {
        if (!state.State.InProgress) return Task.FromResult(true);

        var drainOptions = optionsResolver.GetConfiguredOptions(SourceTreeId);
        return RunSliceCoreAsync(drainOptions, SliceDuration(drainOptions),
            yieldOnRetry: false, CancellationToken.None);
    }

    /// <summary>
    /// The longest one phase-timer tick (<see cref="ProcessPhaseTickAsync"/>)
    /// keeps advancing the snapshot. Half of <see cref="MaxSnapshotSliceDuration"/>:
    /// a resize drives its snapshot through <see cref="RunSnapshotSliceAsync"/>
    /// on the same non-reentrant turn as this timer, so a call queued behind a
    /// tick waits at most this long before its own slice starts, and the two
    /// together stay well inside Orleans' thirty-second response timeout
    /// (issue #5455).
    /// </summary>
    internal static readonly TimeSpan MaxPhaseTickSliceDuration = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The wall-clock length of one phase-timer tick: <see cref="SliceDuration"/>
    /// capped at <see cref="MaxPhaseTickSliceDuration"/>.
    /// </summary>
    internal static TimeSpan PhaseTickSliceDuration(LatticeOptions options)
    {
        var slice = SliceDuration(options);
        return slice < MaxPhaseTickSliceDuration ? slice : MaxPhaseTickSliceDuration;
    }

    /// <summary>
    /// Advances the snapshot through as many steps as fit in one bounded slice
    /// (<see cref="PhaseTickSliceDuration"/>) rather than the single step the base
    /// coordinator takes per tick. Every step is a short fan-out or one shard's
    /// copy or unlock, so one step per two-second tick paced an offline snapshot
    /// of a 96-shard tree at over six minutes, with the source locked throughout
    /// (issue #5455). A step that fails and spends its retry ends the tick, so a
    /// retry waits for the next tick as it always has; a teardown of the timer
    /// ends it too.
    /// </summary>
    /// <remarks>
    /// A standalone snapshot whose ticks keep faulting is failed terminally after
    /// <see cref="MaxFailedPhaseTicks"/> consecutive failed ticks
    /// (<see cref="FailSnapshotAsync"/>, issue #5464) instead of being retried
    /// forever with its source shards locked. A snapshot driven by a resize is
    /// left to that coordinator: it reads an idle snapshot as a finished copy, so
    /// failing it here would let the resize swap onto a partial destination.
    /// </remarks>
    protected internal override async Task ProcessPhaseTickAsync()
    {
        if (!state.State.InProgress) return;

        var drainOptions = optionsResolver.GetConfiguredOptions(SourceTreeId);
        try
        {
            await RunSliceCoreAsync(drainOptions, PhaseTickSliceDuration(drainOptions),
                yieldOnRetry: true, PhaseTickToken);
        }
        catch (OperationCanceledException) when (PhaseTickToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (state.State.InProgress && state.State.ReleasesShadowForwardOnCompletion)
        {
            var failedTicks = state.State.FailedTicks + 1;
            if (failedTicks >= MaxFailedPhaseTicks)
            {
                await FailSnapshotAsync(
                    $"Snapshot of tree '{SourceTreeId}' to '{state.State.DestinationTreeId}' failed in phase " +
                    $"{state.State.Phase} after {failedTicks} consecutive failed attempts: {ex.Message}");
                return;
            }

            await PersistFailedTicksAsync(failedTicks);
            throw;
        }

        if (state.State.FailedTicks != 0)
        {
            await PersistFailedTicksAsync(0);
        }
    }

    /// <summary>
    /// How many consecutive phase-timer ticks a standalone snapshot may fault
    /// before <see cref="ProcessPhaseTickAsync"/> fails it terminally (issue #5464).
    /// </summary>
    internal const int MaxFailedPhaseTicks = 10;

    private async Task PersistFailedTicksAsync(int failedTicks)
    {
        var prev = state.State.FailedTicks;
        state.State.FailedTicks = failedTicks;
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.FailedTicks = prev;
            throw;
        }
    }

    /// <summary>
    /// Ends a standalone snapshot that cannot make progress (issue #5464). Best
    /// effort, it gives the source back first: an offline snapshot unmarks every
    /// source shard it may have locked (unmarking is idempotent, so shards the
    /// Lock phase never reached are harmless), and an online snapshot releases
    /// the shadow-forward it installed. It then records
    /// <paramref name="reason"/> in <see cref="TreeSnapshotState.FailureReason"/>,
    /// which <see cref="GetProgressAsync"/> and the tree-admin snapshot status
    /// surface, and stops the coordinator. The destination tree stays registered
    /// with whatever was copied so far; it is incomplete and is the operator's to
    /// delete. <see cref="TreeSnapshotState.DestinationTreeId"/> and
    /// <see cref="TreeSnapshotState.OperationId"/> are kept for diagnosis.
    /// </summary>
    internal async Task FailSnapshotAsync(string reason)
    {
        await QuiesceCarriedSliceWorkAsync();

        if (state.State.Mode == SnapshotMode.Online)
        {
            try
            {
                await ReleaseSourceShadowForwardAsync();
            }
            catch (Exception ex)
            {
                Logger.LogWarning(ex,
                    "Failed to release the shadow-forward of failed snapshot of tree {TreeId}.", SourceTreeId);
            }
        }
        else
        {
            var shardIndices = CopiedShardIndices;
            for (int i = 0; i < shardIndices.Length; i++)
            {
                try
                {
                    await grainFactory.GetGrain<IShardRootGrain>($"{SourcePhysicalTreeId}/{shardIndices[i]}")
                        .UnmarkDeletedAsync();
                }
                catch (Exception ex)
                {
                    Logger.LogWarning(ex,
                        "Failed to unlock source shard {ShardIndex} of failed snapshot of tree {TreeId}.",
                        shardIndices[i], SourceTreeId);
                }
            }
        }

        var prevInProgress = state.State.InProgress;
        var prevComplete = state.State.Complete;
        var prevNextShardIndex = state.State.NextShardIndex;
        var prevShardRetries = state.State.ShardRetries;
        var prevPhase = state.State.Phase;
        var prevReleasesShadowForward = state.State.ReleasesShadowForwardOnCompletion;
        var prevShardIndices = state.State.ShardIndices;
        var prevSourceShardMap = state.State.SourceShardMap;
        var prevDrainCursors = state.State.DrainCursors;
        var prevDrainedPositions = state.State.DrainedPositions;
        var prevFailedTicks = state.State.FailedTicks;
        var prevFailureReason = state.State.FailureReason;

        state.State.InProgress = false;
        state.State.Complete = false;
        state.State.NextShardIndex = 0;
        state.State.ShardRetries = 0;
        state.State.Phase = SnapshotPhase.Lock;
        state.State.ReleasesShadowForwardOnCompletion = false;
        state.State.ShardIndices = null;
        state.State.SourceShardMap = null;
        state.State.DrainCursors = null;
        state.State.DrainedPositions = null;
        state.State.FailedTicks = 0;
        state.State.FailureReason = reason;
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.Complete = prevComplete;
            state.State.NextShardIndex = prevNextShardIndex;
            state.State.ShardRetries = prevShardRetries;
            state.State.Phase = prevPhase;
            state.State.ReleasesShadowForwardOnCompletion = prevReleasesShadowForward;
            state.State.ShardIndices = prevShardIndices;
            state.State.SourceShardMap = prevSourceShardMap;
            state.State.DrainCursors = prevDrainCursors;
            state.State.DrainedPositions = prevDrainedPositions;
            state.State.FailedTicks = prevFailedTicks;
            state.State.FailureReason = prevFailureReason;
            throw;
        }

        Logger.LogError("Snapshot of tree {TreeId} failed terminally: {Reason}", SourceTreeId, reason);
        await CompleteCoordinatorAsync();
    }

    /// <inheritdoc />
    protected override bool AbandonsSagaOnPurgedTree => true;

    /// <inheritdoc />
    protected override Task<bool> IsTreePurgedAsync() =>
        PurgedTreeRegistrationGuard.IsPurgedAsync(grainFactory, SourceTreeId);

    /// <summary>
    /// Ends a snapshot whose source tree was purged (issue #5464): there is no
    /// source left to copy or unlock, so the saga is recorded as failed and the
    /// coordinator stops rather than retrying against a tree that cannot return.
    /// </summary>
    protected override async Task ClearSagaStateForPurgedTreeAsync()
    {
        await QuiesceCarriedSliceWorkAsync();

        var prevInProgress = state.State.InProgress;
        var prevComplete = state.State.Complete;
        var prevShardIndices = state.State.ShardIndices;
        var prevSourceShardMap = state.State.SourceShardMap;
        var prevDrainCursors = state.State.DrainCursors;
        var prevDrainedPositions = state.State.DrainedPositions;
        var prevFailedTicks = state.State.FailedTicks;
        var prevFailureReason = state.State.FailureReason;

        state.State.InProgress = false;
        state.State.Complete = false;
        state.State.ShardIndices = null;
        state.State.SourceShardMap = null;
        state.State.DrainCursors = null;
        state.State.DrainedPositions = null;
        state.State.FailedTicks = 0;
        state.State.FailureReason = $"Source tree '{SourceTreeId}' was purged while the snapshot was in progress.";
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.Complete = prevComplete;
            state.State.ShardIndices = prevShardIndices;
            state.State.SourceShardMap = prevSourceShardMap;
            state.State.DrainCursors = prevDrainCursors;
            state.State.DrainedPositions = prevDrainedPositions;
            state.State.FailedTicks = prevFailedTicks;
            state.State.FailureReason = prevFailureReason;
            throw;
        }
    }

    /// <summary>
    /// Steps the snapshot until it completes, <paramref name="sliceDuration"/>
    /// expires, or <paramref name="cancellationToken"/> is cancelled, always
    /// taking at least one step. When <paramref name="yieldOnRetry"/> is set, a
    /// step that failed and spent a retry (<see cref="TreeSnapshotState.ShardRetries"/>
    /// rose) ends the slice. Each step is itself bounded: the phase transitions
    /// are single fan-outs, and the online copy yields at the slice deadline.
    /// </summary>
    /// <returns>Whether no snapshot is in progress any more.</returns>
    private async Task<bool> RunSliceCoreAsync(
        LatticeOptions drainOptions, TimeSpan sliceDuration, bool yieldOnRetry,
        CancellationToken cancellationToken)
    {
        var sliceStart = Stopwatch.GetTimestamp();

        await RenewCopyLogHoldAsync();
        if (!await SettleSourceRoutingAsync()) return !state.State.InProgress;

        // Always take at least one step, so a slice whose prologue already spent
        // the budget still makes progress; then keep stepping until the snapshot
        // completes or the slice expires.
        do
        {
            var retriesBefore = state.State.ShardRetries;
            if (state.State.Mode == SnapshotMode.Online
                && state.State.Phase == SnapshotPhase.Copy
                && state.State.NextShardIndex < CopiedShardIndices.Length)
            {
                await DrainOnlineSliceAsync(drainOptions, sliceStart, sliceDuration);
            }
            else if (state.State.Mode == SnapshotMode.Online
                && state.State.Phase == SnapshotPhase.ShadowBegin)
            {
                await BeginShadowForwardForSliceAsync(sliceStart, sliceDuration);
            }
            else
            {
                await ProcessNextPhaseAsync();
            }

            if (yieldOnRetry && state.State.ShardRetries > retriesBefore) break;
        }
        while (state.State.InProgress
            && !cancellationToken.IsCancellationRequested
            && !SliceExpired(sliceStart, sliceDuration));

        return !state.State.InProgress;
    }

    /// <summary>
    /// Processes the next phase of the current shard. If all shards are done,
    /// completes the snapshot. Exposed as <c>internal</c> via <c>protected</c>
    /// override for unit testing.
    /// </summary>
    protected internal override async Task ProcessNextPhaseAsync()
    {
        if (state.State.Phase == SnapshotPhase.Lock)
        {
            await LockSourceShardsAsync();
            return;
        }

        if (state.State.Phase == SnapshotPhase.ShadowBegin)
        {
            await BeginShadowForwardAllShardsAsync();
            return;
        }

        if (state.State.NextShardIndex >= CopiedShardIndices.Length)
        {
            await CompleteSnapshotAsync();
            return;
        }

        await ProcessCurrentPhaseAsync();
    }

    private async Task ProcessCurrentPhaseAsync()
    {
        var shardIndex = CopiedShardIndices[state.State.NextShardIndex];

        try
        {
            switch (state.State.Phase)
            {
                case SnapshotPhase.Copy:
                    var cursorBeforeCopy = state.State.CopyCursorKey;
                    var copyBudget = state.State.Mode == SnapshotMode.Online
                        ? LeafWalkBudget.ForBackgroundDrain(optionsResolver.GetConfiguredOptions(SourceTreeId))
                        : LeafWalkBudget.Unbounded();
                    var (copyComplete, copyResumeFrom) = await CopyShardAsync(
                        shardIndex, cursorBeforeCopy, copyBudget);

                    if (!copyComplete)
                    {
                        // An offline copy is incomplete only while the destination
                        // still runs an earlier attempt's load (#5812): there is no
                        // cursor to bank and the retry is not spent, so nothing changes.
                        if (state.State.Mode != SnapshotMode.Online) break;

                        // A bounded online pass that yielded. Persist the resume
                        // position and stay on this shard and phase; the next
                        // tick continues from the key. The retry budget is reset
                        // only when the cursor actually moved, so a partial pass
                        // counts as progress rather than as a failed attempt and
                        // a large-but-healthy shard is never retried out.
                        var madeProgress = !string.Equals(
                            copyResumeFrom, cursorBeforeCopy, StringComparison.Ordinal);
                        var prevRetriesPartial = state.State.ShardRetries;
                        state.State.CopyCursorKey = copyResumeFrom;
                        if (madeProgress) state.State.ShardRetries = 0;
                        try
                        {
                            await WriteSnapshotStateAsync();
                        }
                        catch
                        {
                            state.State.CopyCursorKey = cursorBeforeCopy;
                            state.State.ShardRetries = prevRetriesPartial;
                            throw;
                        }
                        break;
                    }

                    if (state.State.Mode == SnapshotMode.Online)
                    {
                        // Online mode: mark this shard drained (shadow-forward
                        // continues until the coordinator transitions to
                        // Rejecting) and advance the head past it - and past any
                        // later shard a concurrent slice already drained - taking
                        // up the new head's banked cursor.
                        await MarkShardDrainedAsync(shardIndex);
                        await CommitDrainProgressAsync(
                            [new ShardDrainOutcome(state.State.NextShardIndex, Drained: true, null, Progressed: true, null)]);
                        break;
                    }

                    if (await FailIfShardGaveUpSlotsAsync(shardIndex)) break;

                    // Snapshot the fields the Copy-success flip mutates
                    // so a failing persist doesn't leak Phase=Unmark /
                    // ShardRetries=0 ahead of disk. The outer try/catch below
                    // would otherwise see the dirty in-memory state and
                    // increment ShardRetries from the already-zeroed value.
                    // Bundled with the high-priority guarded sites per the
                    // same-grain Class B rule.
                    var prevPhaseCopy = state.State.Phase;
                    var prevNextShardIndexCopy = state.State.NextShardIndex;
                    var prevShardRetriesCopy = state.State.ShardRetries;
                    var prevCopyCursorKey = state.State.CopyCursorKey;

                    state.State.Phase = SnapshotPhase.Unmark;
                    state.State.ShardRetries = 0;
                    // Each shard owns its own sweep, so the cursor never carries
                    // across a shard advance - a stale key would re-descend into
                    // the wrong shard's keyspace.
                    state.State.CopyCursorKey = null;
                    try
                    {
                        await WriteSnapshotStateAsync();
                    }
                    catch
                    {
                        state.State.Phase = prevPhaseCopy;
                        state.State.NextShardIndex = prevNextShardIndexCopy;
                        state.State.ShardRetries = prevShardRetriesCopy;
                        state.State.CopyCursorKey = prevCopyCursorKey;
                        throw;
                    }
                    break;

                case SnapshotPhase.Unmark:
                    await UnmarkSourceShardAsync(shardIndex);

                    // Same shape as the Copy-success branch: snapshot the
                    // three fields the Unmark-success flip mutates so a
                    // failing persist doesn't leak Phase=Copy /
                    // NextShardIndex+1 / ShardRetries=0 ahead of disk.
                    var prevPhaseUnmark = state.State.Phase;
                    var prevNextShardIndexUnmark = state.State.NextShardIndex;
                    var prevShardRetriesUnmark = state.State.ShardRetries;
                    var prevCopyCursorUnmark = state.State.CopyCursorKey;

                    state.State.NextShardIndex++;
                    state.State.Phase = SnapshotPhase.Copy;
                    state.State.ShardRetries = 0;
                    state.State.CopyCursorKey = null;
                    try
                    {
                        await WriteSnapshotStateAsync();
                    }
                    catch
                    {
                        state.State.Phase = prevPhaseUnmark;
                        state.State.NextShardIndex = prevNextShardIndexUnmark;
                        state.State.ShardRetries = prevShardRetriesUnmark;
                        state.State.CopyCursorKey = prevCopyCursorUnmark;
                        throw;
                    }
                    break;
            }
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex, "Snapshot phase {Phase} failed for shard {ShardIndex} of tree {TreeId}",
                state.State.Phase, shardIndex, SourceTreeId);

            if (state.State.ShardRetries < MaxRetriesPerPhase)
            {
                // Snapshot the retry counter so a failing persist of the
                // retry-bump doesn't leak ShardRetries++ ahead of disk - on
                // reactivation the budget check would observe the dirty
                // counter while disk holds the pre-bump value, double-burning
                // retries in lock-step with reactivation.
                var prevShardRetries = state.State.ShardRetries;
                state.State.ShardRetries++;
                try
                {
                    await WriteSnapshotStateAsync();
                }
                catch
                {
                    state.State.ShardRetries = prevShardRetries;
                    throw;
                }
            }
            else
            {
                throw;
            }
        }
    }

    /// <summary>
    /// Drains live entries from the source shard's leaf chain into the
    /// destination shard. Uses the raw-LwwValue drain path so TTL
    /// (<c>ExpiresAtTicks</c>) and source HLC metadata are preserved on the
    /// destination tree - a snapshot of a key with remaining TTL reappears
    /// on the destination with the same absolute expiry, not a fresh
    /// zero-expiry entry.
    /// <para>
    /// For offline snapshots, the source shards are quiesced via
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.MarkDeletedAsync"/> before drain begins,
    /// so the destination shard is guaranteed empty and we can use the
    /// efficient bottom-up <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.BulkLoadRawAsync"/>
    /// path. For online snapshots, shadow-forwarding is active on every copied
    /// source shard before drain starts, so concurrent writes can reach the
    /// destination shard - each through its own forwarded call - before the
    /// drain's batch arrives. We therefore merge with
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.MergeManyAsync"/>
    /// for online mode too - its LWW semantics keep whichever version of a key
    /// carries the higher HLC. A forwarded write is stamped by the destination
    /// leaf rather than carrying the source's HLC (see
    /// <see cref="ShardRootGrain"/>'s shadow-forward notes), so which version
    /// that is can depend on whether the drained entry or the forward arrived
    /// first.
    /// </para>
    /// <para>
    /// <b>The online copy is work-bounded and resumable; the offline copy is
    /// deliberately atomic</b> (issue 1973).
    /// </para>
    /// <para>
    /// <i>Online.</i> One pass visits at most
    /// <see cref="LatticeOptions.BackgroundDrainLeavesPerPass"/> source leaves,
    /// merges what it read, and persists the key the next pass re-descends
    /// onto. A pass boundary makes nothing observable that a shard boundary did
    /// not already: the destination tree is populated shard by shard across
    /// timer ticks anyway, shadow-forwarding mirrors concurrent writes onto it
    /// throughout, and every copied entry carries its source HLC, so a
    /// partially copied destination is a state this mode has always been able
    /// to present. An online snapshot
    /// is a converging mirror, not a point-in-time image, so there is no
    /// instant of consistency for a bound to break.
    /// </para>
    /// <para>
    /// <i>Offline.</i> <b>DELIBERATELY NOT WORK-BOUNDED.</b> The offline copy
    /// assembles the destination shard bottom-up through
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.BulkLoadRawAsync"/>,
    /// which by contract refuses a shard that already has a root node and needs
    /// the complete sorted entry set in one call. There is therefore no
    /// intermediate state for a cursor to name: a bounded pass could only
    /// resume by abandoning the bulk-load path for per-pass merges, which would
    /// trade a single bottom-up build for repeated top-down inserts on every
    /// offline snapshot and restore. The source is quiesced by
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.MarkDeletedAsync"/>
    /// before the copy begins, so nothing it reads can change while it runs.
    /// Made attributable through <see cref="AtomicLeafWalk"/> instead.
    /// </para>
    /// </summary>
    /// <returns>
    /// Whether the source shard's whole leaf chain has been copied, and the key
    /// the next pass resumes from when it has not. The offline path reports the
    /// copy complete, except while the destination is still running the load an
    /// earlier, timed-out attempt issued (#5812).
    /// </returns>
    private async Task<(bool CopyComplete, string? ResumeFromInclusive)> CopyShardAsync(
        int shardIndex,
        string? resumeFromInclusive,
        LeafWalkBudget budget)
    {
        var sourceShardKey = $"{SourcePhysicalTreeId}/{shardIndex}";
        var sourceShard = grainFactory.GetGrain<IShardRootGrain>(sourceShardKey);
        var offline = state.State.Mode != SnapshotMode.Online;
        // Read once, before any await: an online copy can outlive its slice
        // (#6467), and must keep merging into the destination it started on.
        var destinationTreeId = state.State.DestinationTreeId;

        // Issue #5812: a load's size is unbounded, so an earlier attempt's load can
        // outrun the response timeout while the destination keeps running it. A retry
        // asks the destination first rather than re-walking the source and queueing a
        // second load behind the first: a completed load completes the copy, and a
        // running one is waited for without spending the retry budget. The first
        // attempt (no retry spent) skips the read, so the healthy path costs nothing.
        var isLoaded = false;
        if (offline && state.State.ShardRetries > 0)
        {
            switch (await ReadOfflineLoadStatusAsync(shardIndex))
            {
                case BulkOperationStatus.Completed:
                    _offlineLoadWaitStarted = 0;

                    // The rows behind the load may not have arrived (issue #7104). An activation
                    // that did not issue the load does not know them, and reads the source again.
                    if (_offlineSecondRows is not { } known || known.Shard != shardIndex)
                    {
                        isLoaded = true;
                        break;
                    }

                    if (known.Rows is not null) await MergeCopiedRowsAsync(OfflineDestination(shardIndex), known.Rows);
                    _offlineSecondRows = null;
                    return (true, null);
                case BulkOperationStatus.Running:
                    ThrowIfOfflineLoadWaitExpired(shardIndex);
                    await Task.Delay(OfflineLoadPollInterval);
                    return (false, null);
            }

            _offlineLoadWaitStarted = 0;
        }

        var atomicWalk = offline ? new AtomicLeafWalk("SnapshotOfflineCopyShardAsync") : default;

        // The offline path never resumes and is never bounded: it must read the
        // source's whole chain so the bulk load receives the complete sorted
        // set. Forcing both here rather than trusting the caller means a stray
        // cursor or budget can never turn a bulk load into a partial one, which
        // would be silent data loss on the destination.
        var walk = await BoundedLeafWalk.StartAsync(
            grainFactory,
            sourceShard,
            offline ? null : resumeFromInclusive,
            offline ? LeafWalkBudget.Unbounded() : budget);

        // Keep only the entries the source's routing map sends to this shard.
        // An adaptive split leaves a sealed copy of every entry it moved on the
        // shard that gave the slots up; reads there hide it, but this raw drain
        // does not, and because the destination routes by the same map those
        // entries would otherwise resurrect the values the keys held when the
        // split moved them (issue 3880). A source on its default routing holds
        // no such copies, so it skips the per-entry hash.
        var sourceMap = state.State.SourceShardMap;
        var entries = new List<LwwEntry>();
        Dictionary<string, HybridLogicalClock>? deleted = null;
        IBPlusLeafGrain? previousLeaf = null;
        LeafKeyRange previousRange = default;
        List<PendingMutationSnapshot>? prepares = null;
        Dictionary<string, HashSet<IBPlusLeafGrain>>? changedOn = null;
        var (slots, virtualShardCount) = offline ? SlotsOf(shardIndex) : default;

        // Issue #7111: a leaf shows the values of committed batches among its live rows, and would ask for
        // the decisions at its own moment. A batch that is not in this answer counts as undecided there.
        var decisions = offline ? state.State.CommittedBatches?.ToDictionary(static batch => batch, static _ => TxStatus.Committed) : null;
        using var decided = decisions is null ? null : LatticeRegistrySnapshotContext.BeginScope(decisions);
        while (walk.HasLeaf)
        {
            var earlierPrepares = prepares?.Count ?? 0;
            if (offline)
            {
                // Before the leaf's rows (issue #7108). A prepare stays on its leaf when a division moves
                // the row it replaces to a leaf behind, and a commit stores the value there before the
                // prepare goes. So a value whose prepare is not seen here is found as a row.
                var open = await walk.CurrentLeaf.GetPendingMutationsForSlotsAsync(slots, virtualShardCount);
                // One that a newer row replaces brings no value, but a division can take that row away before
                // the leaf is read below, and the leaf then shows the prepare's value. The newer row can be a
                // delete, so the leaves behind are asked for this key too.
                if (open.Count > 0) (prepares ??= []).AddRange(open);
                foreach (var change in open.Where(IsChange))
                {
                    changedOn ??= new(StringComparer.Ordinal);
                    if (!changedOn.TryGetValue(change.Key, out var leaves)) changedOn[change.Key] = leaves = [];
                    leaves.Add(walk.CurrentLeaf);
                }
            }

            // The entries and the leaf's chain link come back from one leaf
            // turn, so advancing past the leaf costs no further grain call.
            var page = await walk.CurrentLeaf.GetLiveRawEntriesAndNextSiblingAsync();
            if (previousLeaf is not null && page.KeyRange.LowKeyInclusive is { } low
                && (previousRange.HighKeyExclusive is not { } previousHigh || string.CompareOrdinal(low, previousHigh) < 0))
            {
                // The leaf before this one is dividing into it (issue #7104). It can hold a delete whose
                // older row is live here, and its page above does not show deletes. This leaf is read
                // again afterwards: the division may have handed the delete over before it was asked.
                deleted ??= new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal);
                await NoteDeletedRowsAsync(deleted, previousLeaf, low, sourceMap?.VirtualShardCount ?? LatticeConstants.DefaultVirtualShardCount);
                page = await walk.CurrentLeaf.GetLiveRawEntriesAndNextSiblingAsync();
            }

            if (earlierPrepares > 0 && prepares!.Take(earlierPrepares).Any(prepare =>
                SplitBoundary.Owns(prepare.Key, page.KeyRange.LowKeyInclusive, page.KeyRange.HighKeyExclusive)))
            {
                // The key of a prepare on an earlier leaf is this leaf's. A delete here can be newer than the
                // prepare, and the page above does not show it.
                deleted ??= new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal);
                var link = await NoteDeletedRowsAsync(deleted, walk.CurrentLeaf, page.KeyRange.LowKeyInclusive ?? "", virtualShardCount);
                if (link != page.Link)
                {
                    // It has begun to divide since the page, and the delete can be on a leaf that the page does
                    // not name. It names that leaf before the rows move, and narrows its range at the end.
                    page = await walk.CurrentLeaf.GetLiveRawEntriesAndNextSiblingAsync();
                }
            }

            previousLeaf = walk.CurrentLeaf;
            previousRange = page.KeyRange;
            var liveRaw = await KeepRowsInRangeAsync(page, sourceShard, offline);
            if (deleted is { Count: > 0 })
            {
                liveRaw = liveRaw.FindAll(entry => !deleted.TryGetValue(entry.Key, out var stamp) || entry.ToLwwValue().Timestamp > stamp);
            }

            if (sourceMap is null)
            {
                entries.AddRange(liveRaw);
            }
            else
            {
                foreach (var entry in liveRaw)
                {
                    if (sourceMap.Resolve(entry.Key) == shardIndex) entries.Add(entry);
                }
            }
            if (!await walk.MoveNextAsync(page.Link)) break;
        }

        decided?.Dispose();
        if (offline)
        {
            atomicWalk.RecordLeavesVisited(walk.LeavesVisited);
            atomicWalk.ReportIfSlow(Logger, Context.GrainId);

            if (prepares is { Count: > 0 }) await ApplyCommittedPreparesAsync(entries, prepares, changedOn ?? [], deleted ?? [], decisions);
            if (entries.Count == 0) return (true, null);

            // Offline drain: source is locked, destination is guaranteed empty.
            // Use the bottom-up bulk-load path for minimal storage I/O.
            entries.Sort((a, b) => string.Compare(a.Key, b.Key, StringComparison.Ordinal));
            var secondRows = TakeOlderRowsOfSameKey(entries);
            _offlineSecondRows = (shardIndex, secondRows);
            if (!isLoaded) await OfflineDestination(shardIndex).BulkLoadRawAsync(OfflineLoadOperationId(shardIndex), entries);
            if (secondRows is not null) await MergeCopiedRowsAsync(OfflineDestination(shardIndex), secondRows);
            _offlineSecondRows = null;
            return (true, null);
        }

        // Online drain: destination shard may already have entries from
        // concurrent shadow-forward writes. Use LWW MergeManyAsync so
        // the two populate streams converge - whichever entry carries
        // the higher HLC wins, per the CRDT invariant.
        //
        // The merge is issued before the cursor is returned, so the position
        // the caller persists is never ahead of the entries the destination has
        // accepted; a cursor past an unmerged batch would drop those entries
        // permanently, because the next pass resumes beyond them.
        if (entries.Count > 0)
        {
            await MergeCopiedRowsAsync(
                grainFactory.GetGrain<IShardRootGrain>($"{destinationTreeId}/{shardIndex}"), entries);
        }

        return (walk.Completed, walk.ResumeFromInclusive);
    }

    /// <summary>The virtual slots that the source's routing map sends to a shard, sorted, and the number of slots of that map.</summary>
    private (int[] Slots, int VirtualShardCount) SlotsOf(int shardIndex)
    {
        var map = state.State.SourceShardMap
            ?? ShardMap.GetOrCreateDefaultShared(LatticeConstants.DefaultVirtualShardCount, state.State.ShardCount);
        return ([.. Enumerable.Range(0, map.Slots.Length).Where(slot => map.Slots[slot] == shardIndex)], map.Slots.Length);
    }

    /// <summary>
    /// Adds the values of committed batches among <paramref name="prepares"/> to <paramref name="entries"/>,
    /// and takes out what their deletes replace (issue #7108). A leaf resolves its own prepares when it
    /// answers with its live rows, but not for a row on another leaf. A batch that is not decided is left
    /// out. The leaf's range says nothing about these values: they are not old copies of a moved row.
    /// <para>
    /// A later delete undoes a value, but not a change of a counter, set or map: the source joins such a
    /// change into the deleted row when it carries the batch out, and the key is there again. The value that
    /// came with the change is the one of the moment when it was staged, so the leaf that holds the prepare is
    /// asked what it shows now.
    /// </para>
    /// </summary>
    /// <param name="entries">The live rows of the shard.</param>
    /// <param name="prepares">The open prepares of the shard's leaves.</param>
    /// <param name="changedOn">The leaves that hold a prepare with such a change, by key.</param>
    /// <param name="decisions">The decisions of the whole snapshot, or <see langword="null"/> to ask for them now.</param>
    /// <param name="deleted">The deletes and expired rows that can be newer than a prepare, with their stamps. The batches' own are added.</param>
    private async Task ApplyCommittedPreparesAsync(
        List<LwwEntry> entries, List<PendingMutationSnapshot> prepares, Dictionary<string, HashSet<IBPlusLeafGrain>> changedOn,
        Dictionary<string, HybridLogicalClock> deleted, Dictionary<Guid, TxStatus>? decisions)
    {
        decisions ??= await TxRegistryFanOut.GetStatusManyForSettlementAsync(
            grainFactory, DecisionTreeId, [.. prepares.Select(static prepare => prepare.TransactionId).Distinct()]);
        var now = DateTimeOffset.UtcNow.UtcTicks;
        var values = new List<(LwwEntry Entry, bool IsChange)>();
        Dictionary<IBPlusLeafGrain, HashSet<string>> changed = [];
        var shownKeys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var prepare in prepares)
        {
            if (prepare.SupersededByRow || decisions.GetValueOrDefault(prepare.TransactionId) != TxStatus.Committed) continue;
            if (IsChange(prepare))
            {
                foreach (var leaf in changedOn[prepare.Key])
                {
                    if (!changed.TryGetValue(leaf, out var keys)) changed[leaf] = keys = [];
                    keys.Add(prepare.Key);
                }
            }

            var value = new LwwValue<byte[]>
            {
                Value = prepare.Value,
                Timestamp = prepare.Timestamp,
                IsTombstone = prepare.IsTombstone,
                ExpiresAtTicks = prepare.ExpiresAtTicks,
                OriginClusterId = prepare.OriginClusterId,
                VectorClock = prepare.VectorClock,
            };
            if (!value.IsTombstone && !value.IsExpired(now))
            {
                values.Add((new LwwEntry(prepare.Key, value), IsChange(prepare)));
            }
            else if (value.Timestamp > deleted.GetValueOrDefault(prepare.Key))
            {
                deleted[prepare.Key] = value.Timestamp;
            }
        }

        using (LatticeRegistrySnapshotContext.BeginScope(decisions))
        {
            foreach (var (leaf, keys) in changed)
            {
                foreach (var shown in await leaf.GetVisibleRawEntriesAsync([.. keys]))
                {
                    if (shown is not { } entry || entry.IsTombstone || entry.ToLwwValue().IsExpired(now)) continue;
                    values.RemoveAll(value => value.IsChange && value.Entry.Key == entry.Key && !shownKeys.Contains(entry.Key));
                    shownKeys.Add(entry.Key);
                    values.Add((entry, true));
                }
            }
        }

        if (deleted.Count > 0) entries.RemoveAll(IsDeleted);
        if (values.Count == 0) return;

        var known = entries.Select(static entry => (entry.Key, entry.Timestamp)).ToHashSet();
        foreach (var (entry, isChange) in values)
        {
            if ((isChange || !IsDeleted(entry)) && known.Add((entry.Key, entry.Timestamp))) entries.Add(entry);
        }

        bool IsDeleted(LwwEntry entry) => deleted.TryGetValue(entry.Key, out var stamp) && entry.Timestamp <= stamp;
    }

    private static bool IsChange(PendingMutationSnapshot prepare) =>
        prepare.Delta is not null && prepare.Mode != LatticeMergeMode.LwwRegister;

    /// <summary>
    /// Adds to <paramref name="deleted"/> every key from <paramref name="low"/> on that
    /// <paramref name="leaf"/> holds as deleted or expired, with its stamp. Returns the range and the next leaf it has then.
    /// </summary>
    private static async Task<LeafChainLink> NoteDeletedRowsAsync(
        Dictionary<string, HybridLogicalClock> deleted, IBPlusLeafGrain leaf, string low, int virtualShardCount)
    {
        var page = await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(
            new VersionVector(), [.. Enumerable.Range(0, virtualShardCount)], virtualShardCount);
        var now = DateTimeOffset.UtcNow.UtcTicks;
        foreach (var (key, row) in page.Delta.Entries)
        {
            if ((row.IsTombstone || row.IsExpired(now)) && string.CompareOrdinal(key, low) >= 0
                && row.Timestamp > deleted.GetValueOrDefault(key))
            {
                deleted[key] = row.Timestamp;
            }
        }

        return new LeafChainLink { KeyRange = page.KeyRange, NextSibling = page.NextSibling };
    }

    /// <summary>The most rows one merge of an online copy carries, as many as a shard division's drain sends by default.</summary>
    private const int MaxRowsPerCopyMerge = LatticeOptions.DefaultSplitDrainBatchSize;

    /// <summary>
    /// Merges <paramref name="entries"/> into <paramref name="destination"/>. Both halves of a dividing
    /// leaf can hold a key, the old one the newer row. The destination gets each by itself, so it takes
    /// the newer one, or joins them. A call carries at most <see cref="MaxRowsPerCopyMerge"/> rows: a
    /// pass can read many more, and the leaf they go to holds them all until it has divided often
    /// enough (issue #6997).
    /// </summary>
    private static async Task MergeCopiedRowsAsync(IShardRootGrain destination, List<LwwEntry> entries)
    {
        // Issue #4618: the destination may have folded a mirrored saga
        // terminal of a CRDT key at its own stamp, so a drained source row
        // below that stamp still carries contributions the fold lacks; join
        // CRDT rows instead of keeping only the last-writer-wins winner.
        // Issue #7138: the rows say which deletes lie under them. Without that, a joined row gets a new
        // time, and a delete that is on its way there is older than the row it has to remove.
        using var join = LatticeCrdtJoinMergeContext.BeginScope();
        await CopyBatch.SendAsync(entries, MaxRowsPerCopyMerge, rows => destination.MergeManyAsync(rows));
    }

    /// <summary>
    /// Takes out of <paramref name="sorted"/> every row whose key has a newer one there, and returns
    /// them, or <see langword="null"/> when each key is there once. A bulk load needs unique keys.
    /// </summary>
    private static List<LwwEntry>? TakeOlderRowsOfSameKey(List<LwwEntry> sorted)
    {
        List<LwwEntry>? older = null;
        var kept = 0;
        for (var i = 1; i < sorted.Count; i++)
        {
            if (!string.Equals(sorted[i].Key, sorted[kept].Key, StringComparison.Ordinal))
            {
                sorted[++kept] = sorted[i];
                continue;
            }

            var isNewer = sorted[i].ToLwwValue().Timestamp > sorted[kept].ToLwwValue().Timestamp;
            (older ??= []).Add(isNewer ? sorted[kept] : sorted[i]);
            if (isNewer) sorted[kept] = sorted[i];
        }

        if (older is not null) sorted.RemoveRange(kept + 1, sorted.Count - kept - 1);
        return older;
    }

    /// <summary>
    /// The rows of <paramref name="page"/> without those at or above the leaf's upper bound, when
    /// the chain names the leaf that owns them (issue #7040). They are old copies of rows a
    /// division moved away, and a delete of theirs is not on the page. An unfinished bulk append
    /// leaves rows there on purpose, so the shard is asked before any is left out. A current
    /// leaf drops them itself before it answers; one on an older silo does not.
    /// </summary>
    private async Task<List<LwwEntry>> KeepRowsInRangeAsync(LeafLiveRawEntriesPage page, IShardRootGrain sourceShard, bool offline)
    {
        if (page.KeyRange.HighKeyExclusive is not { } high || page.NextSibling is null)
            return page.Entries;

        // No division left an old copy on a leaf whose range is empty: what it holds is the only one. Such a leaf
        // hands these rows on itself, one on an older silo does not. An offline copy could not join them.
        if (!offline && page.KeyRange.LowKeyInclusive is { } low && string.CompareOrdinal(low, high) >= 0)
            return page.Entries;

        var above = 0;
        foreach (var entry in page.Entries)
        {
            if (string.CompareOrdinal(entry.Key, high) >= 0) above++;
        }

        if (above == 0 || (await sourceShard.GetSamplingStatusAsync()).HasPendingBulkOperation)
            return page.Entries;

        Logger.LogInformation(
            "Snapshot of tree {TreeId}: left out {Count} rows of a leaf that lie at or above its upper bound '{High}' (issue #7040).",
            SourceTreeId, above, high);
        return page.Entries.FindAll(entry => string.CompareOrdinal(entry.Key, high) < 0);
    }

    /// <summary>
    /// The outcome of one shard's share of a concurrent online drain slice.
    /// </summary>
    /// <param name="Position">The shard's position in <see cref="CopiedShardIndices"/>.</param>
    /// <param name="Drained">Whether the shard's whole leaf chain was copied and the shard marked drained.</param>
    /// <param name="ResumeFrom">The key the shard's next pass resumes from when it is not drained; <see langword="null"/> to start at its leftmost leaf.</param>
    /// <param name="Progressed">Whether the shard's copy moved forward in this slice.</param>
    /// <param name="Fault">The failure that stopped the shard's copy, if any; its progress up to the fault is still banked.</param>
    private readonly record struct ShardDrainOutcome(
        int Position, bool Drained, string? ResumeFrom, bool Progressed, Exception? Fault);

    /// <summary>
    /// The resume key of the shard at <paramref name="position"/>: the head
    /// shard's lives in <see cref="TreeSnapshotState.CopyCursorKey"/>, every
    /// later one's in <see cref="TreeSnapshotState.DrainCursors"/>.
    /// </summary>
    private string? CursorFor(int position) =>
        position == state.State.NextShardIndex
            ? state.State.CopyCursorKey
            : state.State.DrainCursors is { } cursors && cursors.TryGetValue(position, out var key) ? key : null;

    /// <summary>
    /// How long a retry waits before it reports the destination's load still running
    /// (#5812), so a slice polls the destination about once a second rather than spinning.
    /// </summary>
    internal static readonly TimeSpan OfflineLoadPollInterval = TimeSpan.FromSeconds(1);

    /// <summary>
    /// When this activation began waiting for a shard's running offline load, as a
    /// <see cref="Stopwatch"/> timestamp; 0 when it is not waiting. Activation memory
    /// only: a reactivated snapshot starts the guard again.
    /// </summary>
    private long _offlineLoadWaitStarted;

    /// <summary>
    /// The older rows to merge behind the offline load this activation has issued for a shard, or
    /// <see langword="null"/> rows when each key was there once (issue #7104).
    /// </summary>
    private (int Shard, List<LwwEntry>? Rows)? _offlineSecondRows;

    /// <summary>The shard <see cref="_offlineLoadWaitStarted"/> belongs to.</summary>
    private int _offlineLoadWaitShard = -1;

    /// <summary>
    /// The hang guard on waiting for a destination's running offline load (#5812): the
    /// restore's, <see cref="ShardBulkLoadCompletion.DefaultWaitCeiling"/>. Past it the
    /// wait fails the copy step with a timeout, which spends the shard's retry.
    /// </summary>
    internal TimeSpan OfflineLoadWaitCeiling { get; set; } = ShardBulkLoadCompletion.DefaultWaitCeiling;

    private void ThrowIfOfflineLoadWaitExpired(int shardIndex)
    {
        if (_offlineLoadWaitStarted == 0 || _offlineLoadWaitShard != shardIndex)
        {
            _offlineLoadWaitStarted = Stopwatch.GetTimestamp();
            _offlineLoadWaitShard = shardIndex;
            return;
        }

        if (Stopwatch.GetElapsedTime(_offlineLoadWaitStarted) >= OfflineLoadWaitCeiling)
        {
            _offlineLoadWaitStarted = 0;
            throw new TimeoutException(
                $"Snapshot of tree '{SourceTreeId}': shard {shardIndex}'s offline load was still running on the destination after {OfflineLoadWaitCeiling}.");
        }
    }

    private string OfflineLoadOperationId(int shardIndex) => $"{state.State.OperationId}-snapshot-{shardIndex}";

    private IShardRootGrain OfflineDestination(int shardIndex) =>
        grainFactory.GetGrain<IShardRootGrain>($"{state.State.DestinationTreeId}/{shardIndex}");

    /// <summary>
    /// The destination's status for this shard's offline load (#5812). A destination
    /// on lattice 10.2.0, which answers the read with the definite "method unknown"
    /// failure, reports <see cref="BulkOperationStatus.NotRunning"/>, so the retry
    /// re-walks and re-issues exactly as it did before. Any other failure of the read
    /// is transient and reports <see cref="BulkOperationStatus.Running"/>: the retry
    /// waits and reads again, within the hang guard, rather than re-issue a load the
    /// destination may still be running.
    /// </summary>
    private async Task<BulkOperationStatus> ReadOfflineLoadStatusAsync(int shardIndex)
    {
        try
        {
            var status = await OfflineDestination(shardIndex).GetBulkOperationStatusAsync(OfflineLoadOperationId(shardIndex));
            if (status == BulkOperationStatus.Running)
            {
                Logger.LogInformation(
                    "Snapshot of tree {TreeId}: shard {ShardIndex}'s offline load is still running on the destination after a timeout; waiting for it rather than re-issuing it.",
                    SourceTreeId, shardIndex);
            }

            return status;
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            Logger.LogDebug(ex, "Snapshot of tree {TreeId}: shard {ShardIndex}'s destination cannot report its offline load's status.",
                SourceTreeId, shardIndex);
            return BulkOperationStatus.NotRunning;
        }
        catch (Exception ex)
        {
            Logger.LogDebug(ex, "Snapshot of tree {TreeId}: shard {ShardIndex}'s destination could not report its offline load's status this time; reading again.",
                SourceTreeId, shardIndex);
            return BulkOperationStatus.Running;
        }
    }

    /// <summary>
    /// Copies one shard for as many bounded passes as fit in the current slice.
    /// Every pass shares the slice's deadline, so the copy stops at the first
    /// leaf past it rather than being granted a fresh wall-clock allowance per
    /// pass. A fault is returned, not thrown, so the progress every other shard
    /// made in the same slice is still banked before it surfaces. The copy may
    /// outlive the slice that launched it (a destination call cannot be cut off
    /// at the deadline), so it is pinned to <paramref name="operationId"/> and
    /// stops between passes once the snapshot has moved on to another operation.
    /// </summary>
    private async Task<ShardDrainOutcome> DrainShardForSliceAsync(
        int position, int shardIndex, string? cursor, LatticeOptions options,
        long sliceStart, TimeSpan sliceDuration, string operationId)
    {
        var progressed = false;
        try
        {
            while (true)
            {
                var budget = new LeafWalkBudget(options.BackgroundDrainLeavesPerPass, sliceDuration, sliceStart);
                var (complete, resumeFrom) = await CopyShardAsync(shardIndex, cursor, budget);
                if (!string.Equals(state.State.OperationId, operationId, StringComparison.Ordinal))
                    return new ShardDrainOutcome(position, Drained: false, cursor, progressed, null);

                if (complete)
                {
                    await MarkShardDrainedAsync(shardIndex, operationId);
                    return new ShardDrainOutcome(position, Drained: true, null, Progressed: true, null);
                }

                progressed |= !string.Equals(resumeFrom, cursor, StringComparison.Ordinal);
                cursor = resumeFrom;
                if (SliceExpired(sliceStart, sliceDuration))
                    return new ShardDrainOutcome(position, Drained: false, cursor, progressed, null);
            }
        }
        catch (Exception ex)
        {
            return new ShardDrainOutcome(position, Drained: false, cursor, progressed, ex);
        }
    }

    private async Task UnmarkSourceShardAsync(int shardIndex)
    {
        var shardKey = $"{SourcePhysicalTreeId}/{shardIndex}";
        var shard = grainFactory.GetGrain<IShardRootGrain>(shardKey);
        await shard.UnmarkDeletedAsync();
    }

    /// <summary>
    /// Begins shadow-forwarding on every source shard the copy reads (see
    /// <see cref="TreeSnapshotState.ShardIndices"/>). Must complete before
    /// any drain reader starts so that live writes landing during drain are
    /// mirrored to the destination tree. Exposed as <c>internal</c> for unit
    /// testing.
    /// </summary>
    internal async Task BeginShadowForwardAllShardsAsync()
    {
        var carried = string.Equals(_shadowBeginOpId, state.State.OperationId, StringComparison.Ordinal)
            ? _shadowBeginWork
            : null;
        _shadowBeginWork = null;
        _shadowBeginOpId = null;
        await (carried ?? BeginShadowForwardWorkAsync());
        await FlipShadowBeginToCopyAsync();
    }

    /// <summary>
    /// The slice-bounded form of <see cref="BeginShadowForwardAllShardsAsync"/>
    /// (#6467). The fan-out and the prepared-bucket sweep cannot be interrupted
    /// part-way, and under back-pressure they can outlast the slice - and with it
    /// the caller's call deadline - so the slice waits for them only as long as its
    /// budget allows and leaves them running otherwise; the next slice adopts the
    /// same work instead of starting it again. The phase flips to Copy only once
    /// the work has finished.
    /// </summary>
    private async Task BeginShadowForwardForSliceAsync(long sliceStart, TimeSpan sliceDuration)
    {
        var opId = state.State.OperationId
            ?? throw new InvalidOperationException(
                $"Snapshot state for tree '{SourceTreeId}' has no OperationId; cannot begin shadow forward.");
        if (_shadowBeginWork is null || !string.Equals(_shadowBeginOpId, opId, StringComparison.Ordinal))
        {
            _shadowBeginWork = BeginShadowForwardWorkAsync();
            _shadowBeginOpId = opId;
        }

        var work = _shadowBeginWork;
        if (!work.IsCompleted)
        {
            var remaining = SliceRemaining(sliceStart, sliceDuration);
            if (remaining > TimeSpan.Zero)
            {
                using var cts = new CancellationTokenSource();
                var winner = await Task.WhenAny(work, Task.Delay(remaining, cts.Token));
                if (winner == work) cts.Cancel();
            }

            if (!work.IsCompleted) return;
        }

        _shadowBeginWork = null;
        _shadowBeginOpId = null;
        await work;
        if (!string.Equals(state.State.OperationId, opId, StringComparison.Ordinal)
            || state.State.Phase != SnapshotPhase.ShadowBegin)
        {
            return;
        }

        await FlipShadowBeginToCopyAsync();
    }

    private async Task BeginShadowForwardWorkAsync()
    {
        var opId = state.State.OperationId
            ?? throw new InvalidOperationException(
                $"Snapshot state for tree '{SourceTreeId}' has no OperationId; cannot begin shadow forward.");
        var destinationTreeId = state.State.DestinationTreeId
            ?? throw new InvalidOperationException(
                $"Snapshot state for tree '{SourceTreeId}' has no DestinationTreeId; cannot begin shadow forward.");

        // Fall back to SourceTreeId when no logical name was threaded in -
        // preserves offline/standalone-snapshot behaviour where the source
        // grain key already IS the user-visible name.
        var logicalTreeId = DecisionTreeId;

        var shardIndices = CopiedShardIndices;
        var tasks = new Task[shardIndices.Length];
        for (int i = 0; i < shardIndices.Length; i++)
        {
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{SourcePhysicalTreeId}/{shardIndices[i]}");
            tasks[i] = shard.BeginShadowForwardAsync(destinationTreeId, opId, logicalTreeId);
        }
        await Task.WhenAll(tasks);

        // Only now, with every source shard mirroring, carry the prepared
        // buckets the shards already held: the copy drains live entries, and
        // a prepared bucket is not one, so a saga that prepared a key before
        // the mirroring began would otherwise reach the destination with part
        // of its batch - torn on it once it serves (issue #4455). A prepare
        // after this point is mirrored, and so is every terminal. Re-run in
        // full if this step is retried; the sweep is idempotent.
        await SweepPreparedBucketsAsync(destinationTreeId, logicalTreeId);
    }

    private async Task FlipShadowBeginToCopyAsync()
    {
        // Snapshot the three fields the ShadowBegin->Copy flip mutates so
        // a failing persist doesn't leak Phase=Copy / NextShardIndex=0 /
        // ShardRetries=0 ahead of disk. Bundled with the high-priority
        // guarded sites per the same-grain Class B rule: cross-grain
        // BeginShadowForwardAsync side effects on the source shards are
        // deliberately not reverted (they are idempotent on the
        // operationId + destinationTreeId tuple).
        var prevPhase = state.State.Phase;
        var prevNextShardIndex = state.State.NextShardIndex;
        var prevShardRetries = state.State.ShardRetries;
        state.State.Phase = SnapshotPhase.Copy;
        state.State.NextShardIndex = 0;
        state.State.ShardRetries = 0;
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.Phase = prevPhase;
            state.State.NextShardIndex = prevNextShardIndex;
            state.State.ShardRetries = prevShardRetries;
            throw;
        }
    }

    /// <summary>
    /// Carries every prepared saga mutation a copied source shard holds onto
    /// the destination shard of the same index, for the slots the source's
    /// routing map sends to that shard (see <see cref="PreparedBucketSweep"/>).
    /// Sagas record their decisions under the logical tree, so
    /// <paramref name="decisionTreeId"/> is the logical id. Each shard's walk is
    /// sequential, as the split's is; shards are swept concurrently.
    /// </summary>
    private async Task SweepPreparedBucketsAsync(string destinationTreeId, string decisionTreeId)
    {
        var shardIndices = CopiedShardIndices;
        var progress = new PreparedBucketSweepProgress[shardIndices.Length];
        var sweeps = new Task[shardIndices.Length];
        for (var i = 0; i < shardIndices.Length; i++)
        {
            progress[i] = new PreparedBucketSweepProgress();
            sweeps[i] = SweepShardAsync(shardIndices[i], progress[i]);
        }

        var atomicWalk = new AtomicLeafWalk(nameof(SweepPreparedBucketsAsync));
        try
        {
            await Task.WhenAll(sweeps);
        }
        finally
        {
            foreach (var shard in progress) atomicWalk.RecordLeavesVisited(shard.LeavesVisited);
            atomicWalk.ReportIfSlow(Logger, Context.GrainId);
        }

        async Task SweepShardAsync(int shardIndex, PreparedBucketSweepProgress shardProgress)
        {
            var (slots, virtualShardCount) = SlotsOf(shardIndex);
            if (slots.Length == 0) return;

            var source = grainFactory.GetGrain<IShardRootGrain>($"{SourcePhysicalTreeId}/{shardIndex}");
            if (await source.GetLeftmostLeafIdAsync() is not { } firstLeaf) return;

            var target = grainFactory.GetGrain<IShardRootGrain>($"{destinationTreeId}/{shardIndex}");
            // The resize mirror ships every write at the source copy's own stamps
            // (issue #4522), so the destination is on the source's clock lineage
            // and each swept prepare carries its original stamp.
            await PreparedBucketSweep.RunAsync(
                grainFactory, decisionTreeId, firstLeaf, target, slots, virtualShardCount, shardProgress,
                carryOriginalStamps: true);
        }
    }

    /// <summary>
    /// Drains every remaining source shard into the destination, running
    /// wall-clock-bounded slices of the concurrent drain back to back until
    /// every shard is drained. Online-mode only. Unbounded in wall clock by
    /// design: it backs the run-to-completion <see cref="RunSnapshotPassAsync"/>.
    /// Exposed as <c>internal</c> for unit testing.
    /// </summary>
    internal async Task DrainAllShardsOnlineAsync()
    {
        var drainOptions = optionsResolver.GetConfiguredOptions(SourceTreeId);
        var sliceDuration = SliceDuration(drainOptions);
        while (state.State.NextShardIndex < CopiedShardIndices.Length)
        {
            await DrainOnlineSliceAsync(drainOptions, Stopwatch.GetTimestamp(), sliceDuration);
        }
    }

    /// <summary>
    /// Runs one wall-clock-bounded slice of the online drain: keeps up to
    /// <see cref="LatticeOptions.MaxConcurrentDrains"/> source shards copying at
    /// once, each for as many bounded passes as fit before the slice deadline,
    /// then persists the progress of every shard that finished its share in one
    /// write (issue 3904). No new shard is started once the slice has expired.
    /// A shard copy blocked inside one destination call when the slice expires
    /// (an activation seed or a merge under back-pressure) is not waited for:
    /// it is carried to the next slice, which adopts it rather than launching
    /// the same shard again, so a slice never holds the turn past its deadline
    /// for work it cannot interrupt (issue #6467).
    /// </summary>
    private async Task DrainOnlineSliceAsync(LatticeOptions drainOptions, long sliceStart, TimeSpan sliceDuration)
    {
        var shardIndices = CopiedShardIndices;
        var cap = Math.Max(1, Options.MaxConcurrentDrains);
        var opId = state.State.OperationId
            ?? throw new InvalidOperationException(
                $"Snapshot state for tree '{SourceTreeId}' has no OperationId; cannot drain.");

        if (!string.Equals(_inFlightDrainsOpId, opId, StringComparison.Ordinal)) _inFlightDrains = null;
        var inFlight = _inFlightDrains ??= new Dictionary<int, Task<ShardDrainOutcome>>();
        _inFlightDrainsOpId = opId;

        var head = state.State.NextShardIndex;
        var finishedPositions = new HashSet<int>();
        var outcomes = new List<ShardDrainOutcome>();
        var nextPosition = head;
        try
        {
            while (true)
            {
                while (inFlight.Count < cap && nextPosition < shardIndices.Length)
                {
                    var position = nextPosition;

                    // The head is never skipped: it is the one position a slice must
                    // always be able to advance, so even a stray record naming it cannot
                    // leave the drain spinning without launching any work.
                    if (inFlight.ContainsKey(position)
                        || finishedPositions.Contains(position)
                        || (position != head && state.State.DrainedPositions?.Contains(position) == true))
                    {
                        nextPosition++;
                        continue;
                    }

                    // The first shard always starts, so a slice whose budget was spent
                    // before it got here still makes progress.
                    if ((inFlight.Count > 0 || outcomes.Count > 0) && SliceExpired(sliceStart, sliceDuration)) break;

                    inFlight[position] = DrainShardForSliceAsync(position, shardIndices[position], CursorFor(position),
                        drainOptions, sliceStart, sliceDuration, opId);
                    nextPosition++;
                }

                if (inFlight.Count == 0) break;

                // A copy stops at the slice deadline but finishes the pass it is in,
                // so allow it a grace beyond the deadline to report and bank what it
                // copied; only work still blocked after that is carried.
                var carryAfter = CarryAfter(sliceDuration);
                var remaining = SliceRemaining(sliceStart, carryAfter);
                var anyFinished = Task.WhenAny(inFlight.Values);
                if (remaining > TimeSpan.Zero)
                {
                    using var cts = new CancellationTokenSource();
                    await Task.WhenAny(anyFinished, Task.Delay(remaining, cts.Token));
                    cts.Cancel();
                }

                List<int>? done = null;
                foreach (var (position, task) in inFlight)
                {
                    if (task.IsCompleted) (done ??= new List<int>()).Add(position);
                }

                if (done is not null)
                {
                    foreach (var position in done)
                    {
                        inFlight.Remove(position, out var task);
                        finishedPositions.Add(position);
                        // DrainShardForSliceAsync returns its faults; it never throws.
                        var outcome = task!.Result;
                        if (outcome.Position >= head) outcomes.Add(outcome);
                    }
                }

                if (SliceExpired(sliceStart, carryAfter)) break;
            }
        }
        finally
        {
            if (inFlight.Count == 0 && ReferenceEquals(_inFlightDrains, inFlight))
            {
                _inFlightDrains = null;
                _inFlightDrainsOpId = null;
            }
        }

        if (outcomes.Count == 0) return;

        await CommitDrainProgressAsync(outcomes);

        foreach (var outcome in outcomes)
        {
            if (outcome.Fault is { } fault) ExceptionDispatchInfo.Capture(fault).Throw();
        }
    }

    /// <summary>
    /// Persists the progress a set of online-drain outcomes represents: drained
    /// shards are recorded, the head advances past every leading drained shard
    /// and takes up the new head's banked cursor, and every partly copied
    /// shard's resume key is banked. The in-memory state is left untouched if
    /// the write fails, so a retry resumes from what disk actually holds.
    /// </summary>
    private async Task CommitDrainProgressAsync(IReadOnlyList<ShardDrainOutcome> outcomes)
    {
        var total = CopiedShardIndices.Length;
        var head = state.State.NextShardIndex;
        var headCursor = state.State.CopyCursorKey;
        var cursors = state.State.DrainCursors is { } existingCursors ? new Dictionary<int, string>(existingCursors) : null;
        var drained = state.State.DrainedPositions is { } existingDrained ? new HashSet<int>(existingDrained) : null;
        var progressed = false;
        var headDrained = false;

        foreach (var outcome in outcomes)
        {
            progressed |= outcome.Progressed;
            if (outcome.Drained)
            {
                cursors?.Remove(outcome.Position);
                if (outcome.Position == head) headDrained = true;
                else (drained ??= new HashSet<int>()).Add(outcome.Position);
            }
            else if (outcome.Position == head)
            {
                headCursor = outcome.ResumeFrom;
            }
            else if (outcome.ResumeFrom is { } key)
            {
                (cursors ??= new Dictionary<int, string>())[outcome.Position] = key;
            }
            else
            {
                cursors?.Remove(outcome.Position);
            }
        }

        var next = head;
        if (headDrained)
        {
            next++;
            while (next < total && drained is not null && drained.Remove(next)) next++;
            headCursor = cursors is not null && cursors.Remove(next, out var nextCursor) ? nextCursor : null;
        }

        if (cursors is { Count: 0 }) cursors = null;
        if (drained is { Count: 0 }) drained = null;

        var prevNextShardIndex = state.State.NextShardIndex;
        var prevCopyCursorKey = state.State.CopyCursorKey;
        var prevShardRetries = state.State.ShardRetries;
        var prevDrainCursors = state.State.DrainCursors;
        var prevDrainedPositions = state.State.DrainedPositions;

        state.State.NextShardIndex = next;
        state.State.CopyCursorKey = headCursor;
        state.State.DrainCursors = cursors;
        state.State.DrainedPositions = drained;
        if (progressed) state.State.ShardRetries = 0;
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.NextShardIndex = prevNextShardIndex;
            state.State.CopyCursorKey = prevCopyCursorKey;
            state.State.ShardRetries = prevShardRetries;
            state.State.DrainCursors = prevDrainCursors;
            state.State.DrainedPositions = prevDrainedPositions;
            throw;
        }
    }

    /// <summary>
    /// Transitions a single source shard from
    /// <c>ShadowForwardPhase.Draining</c> to <c>ShadowForwardPhase.Drained</c>.
    /// Online-mode only.
    /// </summary>
    private async Task MarkShardDrainedAsync(int shardIndex, string? operationId = null)
    {
        var opId = operationId ?? state.State.OperationId
            ?? throw new InvalidOperationException(
                $"Snapshot state for tree '{SourceTreeId}' has no OperationId; cannot mark shard drained.");
        var shard = grainFactory.GetGrain<IShardRootGrain>($"{SourcePhysicalTreeId}/{shardIndex}");
        await shard.MarkDrainedAsync(opId);
    }

    internal async Task CompleteSnapshotAsync()
    {
        await QuiesceCarriedSliceWorkAsync();

        // A standalone online snapshot releases the shadow-forward it put on
        // the source shards BEFORE the completion flip is persisted. The order
        // is what makes it crash-safe: a crash after the release but before
        // the persist re-enters here on reactivation, and the release is
        // idempotent (ClearShadowForwardAsync on an already-cleared shard is a
        // no-op), whereas persisting first would lose the obligation. Leaving
        // it in place kept every later source write mirroring into the
        // destination, refused every later online snapshot or resize of the
        // source (a shard takes part in one shadow-forward operation at a
        // time), and failed source writes outright once the destination tree
        // was deleted.
        if (state.State.Mode == SnapshotMode.Online && state.State.ReleasesShadowForwardOnCompletion)
        {
            await ReleaseSourceShadowForwardAsync();
            if (await FailIfSourceMapChangedAsync()) return;
        }

        // Snapshot every field the completion flip mutates. Without this,
        // a failing WriteStateAsync would leave InProgress=false /
        // Complete=true / Phase=Lock in memory while disk still says the
        // snapshot is running. IsIdleAsync (defined as `!InProgress`) would
        // then lie to callers; the keepalive reminder would still tick and
        // re-enter RunSnapshotPassAsync which now short-circuits at its
        // !InProgress guard - the snapshot halts on this activation while
        // disk-loaded reactivations would resume.
        var prevInProgress = state.State.InProgress;
        var prevComplete = state.State.Complete;
        var prevNextShardIndex = state.State.NextShardIndex;
        var prevShardRetries = state.State.ShardRetries;
        var prevPhase = state.State.Phase;
        var prevReleasesShadowForward = state.State.ReleasesShadowForwardOnCompletion;
        var prevShardIndices = state.State.ShardIndices;
        var prevSourceShardMap = state.State.SourceShardMap;
        var prevDrainCursors = state.State.DrainCursors;
        var prevDrainedPositions = state.State.DrainedPositions;

        state.State.InProgress = false;
        state.State.Complete = true;
        state.State.NextShardIndex = 0;
        state.State.ShardRetries = 0;
        state.State.Phase = SnapshotPhase.Lock;
        state.State.ReleasesShadowForwardOnCompletion = false;
        state.State.ShardIndices = null;
        state.State.SourceShardMap = null;
        state.State.DrainCursors = null;
        state.State.DrainedPositions = null;
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.Complete = prevComplete;
            state.State.NextShardIndex = prevNextShardIndex;
            state.State.ShardRetries = prevShardRetries;
            state.State.Phase = prevPhase;
            state.State.ReleasesShadowForwardOnCompletion = prevReleasesShadowForward;
            state.State.ShardIndices = prevShardIndices;
            state.State.SourceShardMap = prevSourceShardMap;
            state.State.DrainCursors = prevDrainCursors;
            state.State.DrainedPositions = prevDrainedPositions;
            throw;
        }

        // Ensure tombstone compaction is active on the destination tree.
        var destCompaction = grainFactory.GetGrain<ITombstoneCompactionGrain>(state.State.DestinationTreeId!);
        await destCompaction.EnsureReminderAsync();

        LatticeMetrics.CoordinatorCompleted.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, LogicalMetricsTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagKind, "snapshot"),
            LatticeTenantLabel.ForTree(SourceTreeId));

        await PublishSnapshotCompletedAsync();

        await CompleteCoordinatorAsync();
    }

    private async Task PublishSnapshotCompletedAsync()
    {
        var opts = Options;
        if (!await _eventsGate.IsEnabledAsync(grainFactory, SourceTreeId, opts)) return;
        var evt = LatticeEventPublisher.CreateEvent(LatticeTreeEventKind.SnapshotCompleted, SourceTreeId);
        await LatticeEventPublisher.PublishAsync(Context.ActivationServices, opts, evt, Logger);
    }

    /// <summary>
    /// Clears the shadow-forward this snapshot installed on every source shard
    /// (<see cref="BeginShadowForwardAllShardsAsync"/> covers the same
    /// <see cref="TreeSnapshotState.ShardIndices"/> under the same operation id),
    /// so writes to the source stop reaching the destination once the copy is
    /// complete. Idempotent per shard.
    /// </summary>
    private async Task ReleaseSourceShadowForwardAsync()
    {
        var opId = state.State.OperationId;
        if (string.IsNullOrEmpty(opId)) return;

        var shardIndices = CopiedShardIndices;
        var tasks = new Task[shardIndices.Length];
        for (int i = 0; i < shardIndices.Length; i++)
        {
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{SourcePhysicalTreeId}/{shardIndices[i]}");
            tasks[i] = shard.ClearShadowForwardAsync(opId);
        }
        await Task.WhenAll(tasks);
    }

    private readonly PublishEventsGate _eventsGate = new();

    /// <inheritdoc />
    public async Task AbortAsync(string operationId)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);

        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, SourceTreeId, LatticeOperation.Admin);

        // Idempotent - nothing to abort.
        if (!state.State.InProgress) return;

        // Refuse to abort a snapshot started under a different operationId.
        // This prevents a stale coordinator from tearing down a newer operation.
        if (!string.Equals(state.State.OperationId, operationId, StringComparison.Ordinal))
            return;

        // A carried shard copy or shadow-forward begin must not land after the
        // coordinator's cleanup that follows this abort (#6467).
        await QuiesceCarriedSliceWorkAsync();

        // Clear all in-flight state so the grain deactivates cleanly. Shadow-
        // forward state on the source shards is the coordinator's responsibility
        // to clear (via ClearShadowForwardAsync); the snapshot grain does not
        // touch it here because the coordinator may want to preserve it across
        // retries.
        // Snapshot every field the abort-clear mutates so a failing
        // WriteStateAsync doesn't leak InProgress=false / OperationId=null
        // ahead of disk. Without this, the L488 idempotency guard
        // `if (!state.State.InProgress) return` would short-circuit every
        // subsequent abort retry, and the L492
        // `if (!state.State.OperationId.Equals(operationId)) return` guard
        // on a dirty in-memory OperationId=null would silently no-op every
        // abort from any caller - a transient storage failure permanently
        // blocking abort recovery until activation recycles.
        var prevInProgress = state.State.InProgress;
        var prevComplete = state.State.Complete;
        var prevNextShardIndex = state.State.NextShardIndex;
        var prevShardRetries = state.State.ShardRetries;
        var prevPhase = state.State.Phase;
        var prevDestinationTreeId = state.State.DestinationTreeId;
        var prevOperationId = state.State.OperationId;
        var prevMaxLeafKeys = state.State.MaxLeafKeys;
        var prevMaxInternalChildren = state.State.MaxInternalChildren;
        var prevLogicalTreeId = state.State.LogicalTreeId;
        var prevReleasesShadowForward = state.State.ReleasesShadowForwardOnCompletion;
        var prevShardIndices = state.State.ShardIndices;
        var prevSourceShardMap = state.State.SourceShardMap;
        var prevDrainCursors = state.State.DrainCursors;
        var prevDrainedPositions = state.State.DrainedPositions;

        state.State.InProgress = false;
        state.State.Complete = false;
        state.State.NextShardIndex = 0;
        state.State.ShardRetries = 0;
        state.State.Phase = SnapshotPhase.Lock;
        state.State.DestinationTreeId = null;
        state.State.OperationId = null;
        state.State.MaxLeafKeys = null;
        state.State.MaxInternalChildren = null;
        state.State.LogicalTreeId = "";
        state.State.ReleasesShadowForwardOnCompletion = false;
        state.State.ShardIndices = null;
        state.State.SourceShardMap = null;
        state.State.DrainCursors = null;
        state.State.DrainedPositions = null;
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.Complete = prevComplete;
            state.State.NextShardIndex = prevNextShardIndex;
            state.State.ShardRetries = prevShardRetries;
            state.State.Phase = prevPhase;
            state.State.DestinationTreeId = prevDestinationTreeId;
            state.State.OperationId = prevOperationId;
            state.State.MaxLeafKeys = prevMaxLeafKeys;
            state.State.MaxInternalChildren = prevMaxInternalChildren;
            state.State.LogicalTreeId = prevLogicalTreeId;
            state.State.ReleasesShadowForwardOnCompletion = prevReleasesShadowForward;
            state.State.ShardIndices = prevShardIndices;
            state.State.SourceShardMap = prevSourceShardMap;
            state.State.DrainCursors = prevDrainCursors;
            state.State.DrainedPositions = prevDrainedPositions;
            throw;
        }

        // An aborted copy is never cut over: release the hold on its log (#5471).
        if (prevDestinationTreeId is { } abortedCopy)
        {
            await WalCopyLogHold.ReleaseAsync(grainFactory, abortedCopy, Logger);
        }

        await CompleteCoordinatorAsync();
    }

    /// <inheritdoc />
    public async Task<bool> IsIdleAsync()
    {
        if (!state.State.InProgress) return true;

        // A stop between saving the intent and registering the reminder leaves a
        // snapshot that nothing drives. Splits, folds and grows wait for it, so
        // whoever asks also restarts it (issue #6995).
        try
        {
            await StartIfUndrivenAsync();
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex, "Snapshot of tree {TreeId}: could not restart a snapshot that nothing drives.", SourceTreeId);
        }

        return false;
    }
}
