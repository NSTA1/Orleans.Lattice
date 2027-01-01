using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Coordinator that drives an online shard consolidation end-to-end: the
/// inverse of an adaptive shard split.
/// <para>
/// An adaptive split is a one-way door. A tree that has been split has no way
/// back however wrong the split turned out to be, and neither of the two
/// things in this codebase named "merge" is the missing inverse:
/// <c>TreeMergeGrain</c> bulk-loads one whole tree into another, and
/// <c>ShardRootGrain.TraverseForMergeAsync</c> merges a B+ tree <em>node</em>
/// during traversal. Neither reduces a tree's physical shard count. This
/// coordinator does, by folding one physical donor shard's virtual slots back
/// onto an adjacent physical survivor shard and retiring the donor from the
/// routing map.
/// </para>
/// <para>
/// <b>Fully online.</b> No shard is taken offline and the tree is never
/// quiesced, because consolidation has to be usable on exactly the busy,
/// already-damaged deployments it exists to heal. That is achieved by reusing
/// the split's per-shard shadow-write primitive verbatim on the donor: the
/// donor mirrors every accepted write on the folding slots to the survivor
/// while a bounded background drain copies its history across, and CRDT LWW
/// makes the two streams converge regardless of interleaving.
/// </para>
/// <para>
/// Phase machine:
/// </para>
/// <list type="number">
/// <item><description>
/// <see cref="ShardConsolidationPhase.BeginShadowWrite"/> - persist intent,
/// open the donor's shadow-write window onto the survivor, and replay onto the
/// survivor every saga prepare already on the donor's folding slots (see
/// <see cref="RetroactiveSweepPreparedMutationsAsync"/>).
/// </description></item>
/// <item><description>
/// <see cref="ShardConsolidationPhase.Drain"/> - copy the donor's entries for
/// the folding slots to the survivor, a bounded number of leaves per pass,
/// resuming from a persisted cursor. Tombstones, expiries and CRDT causality
/// metadata ride along verbatim because the drain moves whole
/// <see cref="LwwValue{T}"/> records, not values.
/// </description></item>
/// <item><description>
/// <see cref="ShardConsolidationPhase.Swap"/> - the single freeze-and-flip
/// step: seal the donor's leaves, freeze the donor, run one authoritative
/// final drain over the now-frozen donor, reclaim the slots on the survivor,
/// and re-point the registry's <see cref="ShardMap"/>.
/// </description></item>
/// <item><description>
/// <see cref="ShardConsolidationPhase.Reject"/> - the donor refuses folded-slot
/// operations so stale routing caches self-heal onto the survivor.
/// </description></item>
/// <item><description>
/// <see cref="ShardConsolidationPhase.Complete"/> - a last drain pass, then the
/// donor records the folded slots permanently, its storage is released, and the
/// coordinator retires.
/// </description></item>
/// </list>
/// <para>
/// <b>Durability.</b> The donor's storage is released only once the survivor has
/// durably absorbed everything it held, and only after the routing map has
/// stopped referencing it. Every drained batch reaches the survivor through
/// <see cref="IShardRootGrain.MergeManyAsync"/>, whose leaf apply appends each
/// entry to the survivor's write-ahead log before it returns, so the survivor's
/// own materialiser pins cover the absorbed data. The authoritative sweeps run
/// over a frozen donor, after which <see cref="IShardRootGrain.RetireAsync"/>
/// clears the donor's leaves and internal nodes - retiring the leaves' WAL
/// materialiser pins, which would otherwise sit at a frontier that can never
/// advance and hold the tree's WAL trim horizon back for good - and leaves the
/// donor's shard root as a routing tombstone that keeps its moved-away fence.
/// A donor the live map still routes a slot to, or one that refuses retirement,
/// keeps its storage.
/// </para>
/// <para>
/// Key format: <c>{treeId}/{donorShardIndex}</c>.
/// </para>
/// </summary>
internal sealed partial class TreeShardConsolidationGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    LatticeOptionsResolver optionsResolver,
    ILogger<TreeShardConsolidationGrain> logger,
    [PersistentState("tree-shard-consolidation", LatticeOptions.StorageProviderName)]
    IPersistentState<TreeShardConsolidationState> state)
    : CoordinatorGrain<TreeShardConsolidationGrain>(context, reminderRegistry, logger), ITreeShardConsolidationGrain
{
    /// <inheritdoc />
    protected override string KeepaliveReminderName => "shard-consolidation-keepalive";

    /// <inheritdoc />
    protected override bool InProgress => state.State.InProgress;

    /// <inheritdoc />
    protected override string LogContext => $"tree {TreeId} donor {DonorShardIndexFromKey}";

    /// <inheritdoc />
    protected override string MetricsTreeId => TreeId;

    /// <inheritdoc />
    protected override bool AbandonsSagaOnPurgedTree => true;

    /// <inheritdoc />
    protected override Task<bool> IsTreePurgedAsync() => PurgedTreeRegistrationGuard.IsPurgedAsync(grainFactory, TreeId);

    /// <inheritdoc />
    protected override Task ClearSagaStateForPurgedTreeAsync() => state.ClearStateAsync();

    /// <summary>
    /// Clock used for progress timestamps. Defaults to
    /// <see cref="TimeProvider.System"/>; unit tests substitute a controllable
    /// provider so no assertion depends on the wall clock.
    /// </summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <summary>
    /// Parses the grain key as <c>{treeId}/{donorShardIndex}</c>: everything
    /// before the final '/' is the tree id.
    /// </summary>
    private string TreeId
    {
        get
        {
            var key = Context.GrainId.Key.ToString()!;
            var slash = key.LastIndexOf('/');
            return slash < 0 ? key : key[..slash];
        }
    }

    /// <summary>
    /// The donor shard index encoded in the grain key, or <c>-1</c> when the
    /// key carries no parseable integer suffix.
    /// </summary>
    private int DonorShardIndexFromKey
    {
        get
        {
            var key = Context.GrainId.Key.ToString()!;
            var slash = key.LastIndexOf('/');
            if (slash < 0 || slash == key.Length - 1) return -1;
            return int.TryParse(key.AsSpan(slash + 1), out var idx) ? idx : -1;
        }
    }

    private LatticeOptions Options => optionsMonitor.Get(TreeId);

    private string? _physicalTreeId;

    /// <summary>
    /// Activation-scoped cache of the folding slot set, so the drain does not
    /// rebuild an array from the persisted list on every pass.
    /// </summary>
    private int[]? _donorSlotsCache;

    /// <summary>
    /// Activation-scoped grain references for the two shards this fold moves
    /// data between. Resolving them per pass would format two interpolated
    /// keys and take two factory lookups every timer tick for the whole life
    /// of a fold; the pair is fixed for the duration of an operation, so it is
    /// resolved once and reset when a new intent is persisted.
    /// </summary>
    private IShardRootGrain? _donorCache;
    private IShardRootGrain? _survivorCache;

    /// <summary>
    /// The physical tree this fold drains and swaps. An in-flight fold stays
    /// bound to the tree it started on, even across a reactivation, so a
    /// cutover that re-points the logical id is detected rather than followed
    /// (issue #4264); a new fold resolves the logical id afresh.
    /// </summary>
    private async Task<string> GetPhysicalTreeIdAsync()
    {
        if (_physicalTreeId is not null) return _physicalTreeId;
        if (state.State.InProgress && state.State.PhysicalTreeId is { } bound)
        {
            _physicalTreeId = bound;
            return bound;
        }

        var registry = grainFactory.GetLatticeRegistry();
        _physicalTreeId = await registry.ResolveAsync(TreeId);
        return _physicalTreeId;
    }

    /// <summary>
    /// <see cref="GetPhysicalTreeIdAsync"/> for a caller that has already read
    /// the logical tree's registry entry: binds to the entry's physical tree
    /// (<c>ResolveAsync</c> is <c>GetEntryAsync(id)?.PhysicalTreeId ?? id</c>)
    /// instead of paying a second registry round trip, unless a binding is
    /// already held.
    /// </summary>
    private string BindPhysicalTreeId(TreeRegistryEntry? entry)
    {
        if (_physicalTreeId is not null) return _physicalTreeId;
        if (state.State.InProgress && state.State.PhysicalTreeId is { } bound)
        {
            _physicalTreeId = bound;
            return bound;
        }

        _physicalTreeId = entry?.PhysicalTreeId ?? TreeId;
        return _physicalTreeId;
    }

    /// <summary>
    /// Whether the logical tree's registry entry still describes the physical
    /// tree this fold is bound to. See <see cref="ShardMapCommitFence"/>.
    /// </summary>
    private async Task<bool> IsBoundTreeCurrentAsync()
    {
        var registry = grainFactory.GetLatticeRegistry();
        var entry = await registry.GetEntryAsync(TreeId);
        return await ShardMapCommitFence.AdmitsAsync(registry, entry, TreeId, await GetPhysicalTreeIdAsync());
    }

    private int[] DonorSlots
    {
        get
        {
            if (_donorSlotsCache is { } cached && cached.Length == state.State.DonorSlots.Count)
                return cached;
            var slots = state.State.DonorSlots.ToArray();
            Array.Sort(slots);
            _donorSlotsCache = slots;
            return slots;
        }
    }

    private int VirtualShardCount => state.State.OriginalShardMap!.Slots.Length;

    /// <inheritdoc />
    public async Task StartAsync(int survivorShardIndex)
    {
        if (survivorShardIndex < 0)
            throw new ArgumentOutOfRangeException(nameof(survivorShardIndex), "Must be non-negative.");

        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, TreeId, LatticeOperation.Admin);

        var donorShardIndex = DonorShardIndexFromKey;
        if (donorShardIndex < 0)
            throw new InvalidOperationException(
                $"Consolidation coordinator key '{Context.GrainId.Key}' does not carry a donor shard index; expected '{{treeId}}/{{donorShardIndex}}'.");

        if (donorShardIndex == survivorShardIndex)
            throw new ArgumentException(
                "Donor and survivor must be different physical shards.", nameof(survivorShardIndex));

        if (state.State.InProgress)
        {
            // Idempotent re-entry for the same target; refused for a different
            // one so a driver cannot silently re-aim an in-flight fold.
            await StartIfUndrivenAsync();
            if (state.State.SurvivorShardIndex == survivorShardIndex) return;
            throw new InvalidOperationException(
                $"A consolidation of shard {donorShardIndex} into shard {state.State.SurvivorShardIndex} is already in progress for tree '{TreeId}'.");
        }

        await InitiateConsolidationStateAsync(donorShardIndex, survivorShardIndex);
    }

    private string SnapshotHoldsFoldMessage(int donorShardIndex) =>
        $"Shard {donorShardIndex} of tree '{TreeId}' cannot be consolidated while a snapshot of the tree is running.";

    /// <inheritdoc />
    public Task EnsureDrivenAsync() => StartIfUndrivenAsync();

    /// <summary>
    /// Validates the pair, starts the coordinator, persists the consolidation
    /// intent, and opens the donor's shadow-write window onto the survivor. The
    /// coordinator is started before the intent is saved, so a failure after that
    /// leaves a fold that is still driven to its end (issue #6969). Leaves
    /// <see cref="TreeShardConsolidationState.InProgress"/> <see langword="false"/>
    /// when the donor already owns no virtual slot, which is what makes
    /// consolidating an already-consolidated pair a clean no-op. Exposed as
    /// <c>internal</c> for unit testing.
    /// </summary>
    internal async Task InitiateConsolidationStateAsync(int donorShardIndex, int survivorShardIndex)
    {
        // A new fold binds to the physical tree the logical id resolves to now,
        // not to whichever one an earlier fold on this coordinator used.
        _physicalTreeId = null;

        // Refuse while a snapshot runs (issue #6995), before the map is touched
        // below; the read after the donor's record opens is what closes the race.
        if (await ShardMigrationResizeInterlock.SnapshotHoldsShardMigrationsAsync(grainFactory, TreeId))
            throw new InvalidOperationException(SnapshotHoldsFoldMessage(donorShardIndex));

        var registry = grainFactory.GetLatticeRegistry();

        // One registry entry carries the shard map, the alias and any in-flight
        // cutover, so the plan, the bound physical tree and the fence below are
        // read as one consistent pair instead of as separate options, map,
        // alias and entry round trips.
        var entry = await registry.GetEntryAsync(TreeId);
        var currentMap = entry?.ShardMap;
        if (currentMap is null)
        {
            // A tree that has never changed topology has no persisted map, and
            // its readers take a version-0 fast path that counts every entry on
            // every shard without asking which slots each owns - sound only
            // while no shard holds another's entries. A fold breaks that from
            // the moment the survivor absorbs its first drained copy, while the
            // map would still read version 0. Materialise the map first, so any
            // reader that overlaps the fold sees a version change and falls back
            // to slot-owned counting. An empty reassignment persists the live map
            // (or this default) inside one registry call, so it cannot erase a
            // concurrent split's reassignment the way a get-then-set could.
            var defaultMap = await RegistryEntryShardMap.ResolveAsync(registry, optionsResolver, TreeId, entry);
            currentMap = await registry.ReassignSlotsAsync(TreeId, [], survivorShardIndex, defaultMap);

            // The materialisation wrote the entry, so the alias and cutover the
            // fence checks are re-read after it rather than taken from the
            // pre-write snapshot. Rare: once per tree, on its first fold.
            entry = await registry.GetEntryAsync(TreeId);
        }

        if (!ShardConsolidationPlanner.TryPlan(
                currentMap, donorShardIndex, survivorShardIndex, out var plan, out var reason))
        {
            // "Already consolidated" is the idempotent no-op, not a fault:
            // a driver re-running a healing sweep must be able to re-issue
            // every pair it planned without special-casing the finished ones.
            if (ShardConsolidationPlanner.CountOwnedSlots(currentMap, donorShardIndex) == 0)
            {
                Logger.LogDebug(
                    "Consolidation of shard {Donor} into shard {Survivor} on tree {TreeId} is a no-op: the donor owns no virtual slot.",
                    donorShardIndex, survivorShardIndex, TreeId);
                return;
            }

            throw new InvalidOperationException(
                $"Shard {donorShardIndex} of tree '{TreeId}' cannot be consolidated into shard {survivorShardIndex}: {reason}");
        }

        var physicalTreeId = BindPhysicalTreeId(entry);

        // Refuse while an alias cutover has carried another tree's map onto the
        // logical entry but not yet swapped the alias: the plan above would then
        // describe the copy while the shards below belong to the replaced tree
        // (issue #4264).
        if (!ShardMapCommitFence.Admits(entry, TreeId, physicalTreeId))
            throw new InvalidOperationException(
                $"Shard {donorShardIndex} of tree '{TreeId}' cannot be consolidated while an alias cutover of the tree is in progress.");

        // Refuse a coordinator keyed by a copy another tree aliases: its own row
        // is not the map routing reads, so the fold would retire a shard routing
        // still sends traffic to (issue #6083).
        if (await ShardMapCommitFence.IsAliasTargetAsync(registry, entry, TreeId))
            throw new InvalidOperationException(
                $"Shard {donorShardIndex} of tree '{TreeId}' cannot be consolidated through the copy's own id: tree '{entry!.DerivedFrom}' routes through it. Consolidate through '{entry.DerivedFrom}'.");

        // Refuse while a resize of the tree holds shard migrations (issue
        // #4452); the read after the donor's record opens below is what closes
        // the race.
        if (await ShardMigrationResizeInterlock.ResizeHoldsShardMigrationsAsync(grainFactory, TreeId))
            throw new InvalidOperationException(
                $"Shard {donorShardIndex} of tree '{TreeId}' cannot be consolidated while a resize of the tree is in progress or can still be undone.");

        var donor = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{donorShardIndex}");
        var survivor = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{survivorShardIndex}");

        // Serialise behind any adaptive split touching either side. A split
        // and a consolidation contending for the same shard's single
        // SplitInProgress record would each clobber the other's migration
        // intent, and the loser's slots would be stranded.
        if (await donor.IsSplittingAsync())
            throw new InvalidOperationException(
                $"Shard {donorShardIndex} of tree '{TreeId}' cannot be consolidated while an adaptive split is in progress on it.");
        if (await survivor.IsSplittingAsync())
            throw new InvalidOperationException(
                $"Shard {donorShardIndex} of tree '{TreeId}' cannot be consolidated into shard {survivorShardIndex} while an adaptive split is in progress on the survivor.");

        await ThrowIfMigrationTargetAsync(physicalTreeId, currentMap, donorShardIndex, survivorShardIndex);

        var previous = Snapshot();

        var now = Clock.GetUtcNow().UtcTicks;
        state.State.InProgress = true;
        state.State.Complete = false;
        state.State.Cancelled = false;
        state.State.CancelRequested = false;
        state.State.OperationId = Guid.NewGuid().ToString("N");
        state.State.Phase = ShardConsolidationPhase.BeginShadowWrite;
        state.State.DonorShardIndex = donorShardIndex;
        state.State.SurvivorShardIndex = survivorShardIndex;
        state.State.DonorSlots = new List<int>(plan.DonorSlots);
        state.State.OriginalShardMap = currentMap;
        state.State.PhysicalTreeId = physicalTreeId;
        state.State.DrainCursorKey = null;
        state.State.DrainSweepComplete = false;
        state.State.EntriesDrained = 0;
        state.State.LeavesScanned = 0;
        state.State.StartedAtTicks = now;
        state.State.UpdatedAtTicks = now;
        _donorSlotsCache = null;
        _donorCache = null;
        _survivorCache = null;

        try
        {
            await StartCoordinatorAsync();
            await state.WriteStateAsync();
        }
        catch
        {
            Restore(previous);
            await StopCoordinatorAsync();
            throw;
        }

        // Open the shadow-write window. The donor plays exactly the role a
        // split gives its source shard, so this is the split primitive reused
        // rather than a parallel implementation.
        try
        {
            await NoteFoldAsync(state.State.SurvivorShardIndex, beforeLastCopy: true);
            await AdmitOnSurvivorAsync();
            await OpenDonorWindowAsync(donor);
        }
        catch (InvalidOperationException ex) when (ex is not LatticeSaturatedException)
        {
            // The donor acquired a migration record between the IsSplittingAsync
            // pre-check above and this call. Unwind the intent just persisted:
            // resuming later would drive a slot plan the other migration has
            // since invalidated. A saturated donor is not a refusal - it may have
            // opened its record before it faulted - so it is left to the
            // coordinator, which re-asserts the record.
            await EndSurvivorAdmissionAsync();
            await UndoStartAsync();
            throw;
        }

        // The donor's record is open, so a resize that starts from here on sees
        // it; one that started earlier is seen now (issue #4452). Back out while
        // the record is still reversible.
        if (await ShardMigrationResizeInterlock.ResizeHoldsShardMigrationsAsync(grainFactory, TreeId))
        {
            await SealLeftoversOnSurvivorAsync();
            await donor.AbortSplitAsync();
            await EndSurvivorAdmissionAsync();
            await UndoStartAsync();
            throw new InvalidOperationException(
                $"Shard {donorShardIndex} of tree '{TreeId}' cannot be consolidated while a resize of the tree is in progress or can still be undone.");
        }

        // The same for a snapshot (issue #6995).
        if (await ShardMigrationResizeInterlock.SnapshotHoldsShardMigrationsAsync(grainFactory, TreeId))
        {
            await SealLeftoversOnSurvivorAsync();
            await donor.AbortSplitAsync();
            await EndSurvivorAdmissionAsync();
            await UndoStartAsync();
            throw new InvalidOperationException(SnapshotHoldsFoldMessage(donorShardIndex));
        }

        // Carry prepares that landed on the donor before the window opened onto
        // the survivor before the drain may start (issue #5125). A failed sweep
        // leaves the fold in BeginShadowWrite, whose recovery re-runs the whole
        // sweep, so it delays the drain rather than letting it start unguarded.
        try
        {
            await RetroactiveSweepPreparedMutationsAsync();
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Consolidation {OperationId} of shard {Donor} into shard {Survivor} on tree {TreeId} could not sweep the donor's prepared mutations; the coordinator retries before draining.",
                state.State.OperationId, donorShardIndex, survivorShardIndex, TreeId);
            return;
        }

        await AdvancePhaseAsync(ShardConsolidationPhase.Drain);

        Logger.LogInformation(
            "Consolidation {OperationId} started on tree {TreeId}: folding {SlotCount} virtual slot(s) from shard {Donor} into shard {Survivor}.",
            state.State.OperationId, TreeId, plan.DonorSlots.Length, donorShardIndex, survivorShardIndex);

        async Task UndoStartAsync()
        {
            // If this fails, the saved intent stands, and the resume backs out.
            await NoteFoldAsync(survivorShardIndex: null);
            Restore(previous);
            try
            {
                await state.WriteStateAsync();
            }
            catch
            {
                // The saved intent stands, so the keepalive stays: it reactivates
                // the coordinator from what was saved, and the resume backs out.
                this.DeactivateOnIdle();
                throw;
            }

            await StopCoordinatorAsync();
        }
    }

    /// <summary>
    /// Whether the plan saved before the donor's record was open still holds: the
    /// donor owns every slot it was to give up, and the survivor is still routed
    /// to. Until the record is open another migration can take either shard.
    /// </summary>
    private async Task<bool> PlanStillHoldsAsync()
    {
        var map = await ReadRoutingMapAsync();
        foreach (var slot in DonorSlots)
            if (slot >= map.Slots.Length || map.Slots[slot] != state.State.DonorShardIndex) return false;
        return ShardConsolidationPlanner.CountOwnedSlots(map, state.State.SurvivorShardIndex) > 0;
    }

    /// <summary>The fold this activation has learned that the survivor has no sealed slot for.</summary>
    private string? _foldNeedingNoAdmission;

    /// <summary>
    /// Has the survivor take this fold's saga prepares into slots it still has sealed from an
    /// earlier split or a given-up fold, where it would refuse them (issue #6987). Returns whether
    /// it has any. If not, it is not asked again: only the end of this fold can seal them.
    /// A survivor on an earlier version does not know the call and refuses the prepares.
    /// </summary>
    private async Task<bool> AdmitOnSurvivorAsync()
    {
        if (_foldNeedingNoAdmission == state.State.OperationId) return false;
        try
        {
            var survivor = await GetSurvivorAsync();
            if (await survivor.AdmitFoldAsync(state.State.OperationId!, DonorSlots, VirtualShardCount)) return true;
            _foldNeedingNoAdmission = state.State.OperationId;
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
        }

        return false;
    }

    /// <summary>
    /// Ends that admission for a fold that is given up. Called after the donor's record is cleared,
    /// so that the donor forwards nothing more, and before the give-up is saved, so that a failure
    /// here repeats it.
    /// </summary>
    private async Task EndSurvivorAdmissionAsync()
    {
        try
        {
            var survivor = await GetSurvivorAsync();
            await survivor.EndFoldAdmissionAsync(state.State.OperationId!);
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
        }
    }

    /// <summary>
    /// Opens the donor's shadow-write window, or asserts it again, and gives the donor the name of
    /// this fold for the prepares it forwards.
    /// </summary>
    private async Task OpenDonorWindowAsync(IShardRootGrain donor)
    {
        using var fold = LatticeFoldOperationContext.With(state.State.OperationId);
        await donor.BeginSplitAsync(state.State.SurvivorShardIndex, DonorSlots, VirtualShardCount);
    }

    private async Task<ShardMap> ReadRoutingMapAsync()
    {
        var registry = grainFactory.GetLatticeRegistry();
        var entry = await registry.GetEntryAsync(TreeId);
        return await RegistryEntryShardMap.ResolveAsync(registry, optionsResolver, TreeId, entry);
    }

    /// <summary>
    /// Seals the folding slots on the survivor of a fold that is given up before the flip
    /// (#6981), as a split seals the slots it gave away on its source. The rows the fold has
    /// copied stay there. The map keeps reads by key off them, but a scan merges the rows of
    /// every shard by stamp, so without the seal it would show such a key again once it is
    /// deleted on the donor, which alone hears of the delete.
    /// <para>
    /// Called before the donor's migration record is cleared: the give-up is not finished
    /// before the seal is durable, and a mirrored write still on its way then lands on a sealed
    /// slot. A slot the map gives to the survivor is left alone, because its keys would become
    /// unreadable. A later fold of the pair imports into sealed slots by stamp and lifts the
    /// seal just before its flip (#5130).
    /// </para>
    /// </summary>
    private async Task SealLeftoversOnSurvivorAsync()
    {
        var map = await ReadRoutingMapAsync();
        if (map.Slots.Length != VirtualShardCount) return;

        var slots = Array.FindAll(DonorSlots, slot => map.Slots[slot] != state.State.SurvivorShardIndex);
        if (slots.Length == 0) return;

        var survivor = await GetSurvivorAsync();
        await survivor.FenceMovedSlotsAsync(slots, Array.ConvertAll(slots, slot => map.Slots[slot]), VirtualShardCount);
    }

    /// <summary>
    /// Abandons a fold resumed before its drain whose plan was overtaken: it
    /// stopped before its donor opened a record for it, and since then the donor
    /// has refused it or the routing map has changed (issue #6969). No slot has
    /// moved, so a later fold can be proposed afresh.
    /// </summary>
    private async Task AbandonOvertakenAsync(bool ownsDonorRecord)
    {
        Logger.LogWarning(
            "Consolidation {OperationId} of shard {Donor} into shard {Survivor} on tree {TreeId} abandoned before its drain: the pair was no longer available to it when it resumed.",
            state.State.OperationId, state.State.DonorShardIndex, state.State.SurvivorShardIndex, TreeId);
        await SealLeftoversOnSurvivorAsync();
        await AbandonUnreportedAsync(donorFrozen: !ownsDonorRecord);
    }

    /// <summary>
    /// Refuses the pair while either side is the target of another shard's
    /// in-flight migration. A split keeps its migration record on its source,
    /// so <see cref="IShardRootGrain.IsSplittingAsync"/> on the pair itself
    /// cannot see it; yet from the split's swap onwards its target is in the
    /// map, eligible to be planned, and still owed the split's final drain.
    /// Folding that target away would retire it under the drain - the split
    /// could then never finish, and the entries it forwards would reach a shard
    /// the map no longer routes to. A split always aims at a freshly allocated
    /// index, so no split that starts after this check can target the pair; a
    /// second fold aimed at either side is excluded by the drivers themselves,
    /// which never run two folds sharing a shard.
    /// </summary>
    private async Task ThrowIfMigrationTargetAsync(
        string physicalTreeId, ShardMap map, int donorShardIndex, int survivorShardIndex)
    {
        var shards = map.GetPhysicalShardIndices();
        var targets = new Task<int?>[shards.Count];
        for (var i = 0; i < shards.Count; i++)
        {
            targets[i] = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shards[i]}")
                .GetMigrationTargetShardIndexAsync();
        }

        await Task.WhenAll(targets);

        for (var i = 0; i < shards.Count; i++)
        {
            var target = targets[i].Result;
            if (target == donorShardIndex || target == survivorShardIndex)
            {
                throw new InvalidOperationException(
                    $"Shard {donorShardIndex} of tree '{TreeId}' cannot be consolidated into shard {survivorShardIndex}: shard {target} is the target of an in-flight migration from shard {shards[i]}.");
            }
        }
    }

    /// <inheritdoc />
    public async Task RunConsolidationPassAsync()
    {
        if (!state.State.InProgress) return;

        // Bounded by the phase count plus the drain's own per-pass cap, so a
        // caller driving the fold synchronously still yields between passes on
        // a large donor rather than blocking the activation indefinitely.
        for (var guard = 0; guard < 8 && state.State.InProgress; guard++)
        {
            var phaseBefore = state.State.Phase;
            var drainedToCompletion = await ProcessPhaseAsync();
            if (!drainedToCompletion && state.State.Phase == phaseBefore) return;
        }
    }

    /// <inheritdoc />
    public Task<ShardConsolidationProgress> GetProgressAsync()
        => Task.FromResult(new ShardConsolidationProgress
        {
            InProgress = state.State.InProgress,
            Complete = state.State.Complete,
            Cancelled = state.State.Cancelled,
            Phase = state.State.Phase,
            DonorShardIndex = state.State.DonorShardIndex,
            SurvivorShardIndex = state.State.SurvivorShardIndex,
            SlotsToFold = state.State.DonorSlots.Count,
            EntriesDrained = state.State.EntriesDrained,
            LeavesScanned = state.State.LeavesScanned,
            OperationId = state.State.OperationId,
            StartedAtTicks = state.State.StartedAtTicks,
            UpdatedAtTicks = state.State.UpdatedAtTicks,
            CancelRequested = state.State.CancelRequested,
        });

    /// <inheritdoc />
    public async Task<bool> CancelAsync()
    {
        if (!state.State.InProgress) return false;

        var acceptable = IsCancellable(state.State.Phase);

        // Record the request either way so a poll shows it was received, but
        // only report success when it can actually be honoured. Past the swap
        // the routing map has already flipped and abandoning would strand the
        // donor mid-retirement, so the fold deliberately runs to completion.
        if (!state.State.CancelRequested)
        {
            state.State.CancelRequested = true;
            state.State.UpdatedAtTicks = Clock.GetUtcNow().UtcTicks;
            await state.WriteStateAsync();
        }

        return acceptable;
    }

    /// <inheritdoc />
    public Task<bool> IsIdleAsync() => Task.FromResult(!state.State.InProgress);

    /// <summary>
    /// Whether a consolidation in <paramref name="phase"/> can still be
    /// abandoned without having changed the tree's routing.
    /// </summary>
    private static bool IsCancellable(ShardConsolidationPhase phase)
        => phase is ShardConsolidationPhase.BeginShadowWrite or ShardConsolidationPhase.Drain;

    /// <inheritdoc />
    protected internal override async Task ProcessNextPhaseAsync()
    {
        if (!state.State.InProgress) return;

        try
        {
            await ProcessPhaseAsync();
        }
        catch (Exception ex)
        {
            if (await TryAbandonSagaOnPurgedTreeAsync()) return;

            Logger.LogWarning(ex,
                "Shard-consolidation phase {Phase} failed for {Context}", state.State.Phase, LogContext);
        }
    }

    /// <summary>
    /// Advances the phase machine by one step. Returns <see langword="true"/>
    /// when the step made progress that a synchronous driver should follow
    /// immediately, and <see langword="false"/> when the current phase still
    /// has bounded work outstanding.
    /// </summary>
    private async Task<bool> ProcessPhaseAsync()
    {
        // Honour a cancel only at a boundary where the tree's routing is still
        // untouched. Checked before the phase body so a request that lands
        // mid-drain takes effect at the start of the next pass rather than
        // tearing the one in flight.
        if (state.State.CancelRequested && IsCancellable(state.State.Phase))
        {
            await AbandonAsync();
            return true;
        }

        // A fold whose tree was cut over before it committed is abandoned
        // rather than driven on against the replaced tree (issue #4264).
        // SwapAsync makes the same check for itself.
        if (IsCancellable(state.State.Phase) && !await IsBoundTreeCurrentAsync())
        {
            await AbandonRetargetedAsync(donorFrozen: false);
            return true;
        }

        switch (state.State.Phase)
        {
            case ShardConsolidationPhase.BeginShadowWrite:
                await ReopenShadowWriteAsync();
                return true;

            case ShardConsolidationPhase.Drain:
                return await DrainAsync();

            case ShardConsolidationPhase.Swap:
                await SwapAsync();
                return true;

            case ShardConsolidationPhase.Reject:
                await EnterRejectAsync();
                return true;

            case ShardConsolidationPhase.Complete:
                return await FinaliseAsync();

            default:
                return false;
        }
    }

    /// <summary>
    /// Crash-recovery re-entry for
    /// <see cref="ShardConsolidationPhase.BeginShadowWrite"/>: re-issues the
    /// donor's shadow-write window in case the coordinator crashed between
    /// persisting intent and reaching the donor. Idempotent on the donor side.
    /// Exposed as <c>internal</c> for unit testing.
    /// </summary>
    internal async Task ReopenShadowWriteAsync()
    {
        var donor = await GetDonorAsync();
        try
        {
            await NoteFoldAsync(state.State.SurvivorShardIndex, beforeLastCopy: true);
            await AdmitOnSurvivorAsync();
            await OpenDonorWindowAsync(donor);
        }
        catch (InvalidOperationException ex) when (ex is not LatticeSaturatedException)
        {
            // Only this coordinator folds the donor into the survivor, and a split
            // always aims at a fresh index, so a record with this aim is its own
            // and must not be left behind.
            if (await donor.GetMigrationTargetShardIndexAsync() == state.State.SurvivorShardIndex) throw;
            await AbandonOvertakenAsync(ownsDonorRecord: false);
            return;
        }

        // A resize that started between this fold persisting its intent and
        // opening the donor's record could not see the fold (issue #4452), nor
        // could a snapshot (issue #6995).
        var holder =
            await ShardMigrationResizeInterlock.ResizeHoldsShardMigrationsAsync(grainFactory, TreeId) ? "a resize of the tree holds shard migrations"
            : await ShardMigrationResizeInterlock.SnapshotHoldsShardMigrationsAsync(grainFactory, TreeId) ? "a snapshot of the tree is running"
            : null;
        if (holder is not null)
        {
            Logger.LogWarning(
                "Consolidation {OperationId} of shard {Donor} into shard {Survivor} on tree {TreeId} abandoned before its drain: {Holder}.",
                state.State.OperationId, state.State.DonorShardIndex, state.State.SurvivorShardIndex, TreeId, holder);
            await SealLeftoversOnSurvivorAsync();
            await AbandonUnreportedAsync(donorFrozen: false);
            return;
        }

        if (!await PlanStillHoldsAsync())
        {
            await AbandonOvertakenAsync(ownsDonorRecord: true);
            return;
        }

        // Re-run the retroactive sweep on crash recovery (issue #5125). It is
        // idempotent: the survivor's pending bucket merges per (txid, key) under
        // LWW and a re-installed marker is a no-op.
        await RetroactiveSweepPreparedMutationsAsync();

        await AdvancePhaseAsync(ShardConsolidationPhase.Drain);
    }

    /// <summary>
    /// Retroactive shadow-forward of the donor's in-flight prepared mutations on
    /// the folding slots, onto the survivor (issue #5125).
    /// <para>
    /// The shadow-write window mirrors a saga prepare that reaches the donor
    /// after it opens, together with a shadow marker on the survivor. A prepare
    /// that landed before it never reached the survivor, yet the drain imports
    /// the donor's pre-saga value there as a migrated row. Once the map flips, a
    /// reader reaching the survivor after the saga's decision but before its
    /// terminal would serve that value against siblings already showing the
    /// committed batch. This is the split's sweep
    /// (<see cref="PreparedBucketSweep"/>), which replays each in-flight prepare
    /// on the survivor and installs its marker, and settles an already-decided
    /// saga there directly.
    /// </para>
    /// <para>
    /// Deliberately not work-bounded, for the reasons documented on the split's
    /// <c>TreeShardSplitGrain.RetroactiveSweepPreparedMutationsAsync</c>: the
    /// drain must not start with markers for some in-flight sagas and not
    /// others, and recovery re-runs the whole sweep rather than resuming it.
    /// </para>
    /// </summary>
    private async Task RetroactiveSweepPreparedMutationsAsync()
    {
        var donor = await GetDonorAsync();
        var survivor = await GetSurvivorAsync();
        var slots = DonorSlots;
        var vsc = VirtualShardCount;
        var progress = new PreparedBucketSweepProgress();
        var atomicWalk = new AtomicLeafWalk(nameof(RetroactiveSweepPreparedMutationsAsync));

        try
        {
            // Re-resolve the leftmost leaf on each attempt: a leaf the walk named
            // can be retired by a concurrent topology change mid-sweep, which
            // surfaces as LeafStateRowLostException on a stale chain read. Mirrors
            // the split's bounded retry.
            const int maxAttempts = 5;
            for (var attempt = 1; ; attempt++)
            {
                var firstLeafId = await donor.GetLeftmostLeafIdAsync();
                if (firstLeafId is null) return;

                progress.Replayed = 0;
                progress.LeavesVisited = 0;

                try
                {
                    await PreparedBucketSweep.RunAsync(
                        grainFactory, TreeId, firstLeafId.Value, survivor, slots, vsc,
                        progress, carryOriginalStamps: true, foldOperationId: state.State.OperationId);
                    return;
                }
                catch (LeafStateRowLostException) when (attempt < maxAttempts)
                {
                }
            }
        }
        finally
        {
            atomicWalk.RecordLeavesVisited(progress.LeavesVisited);
            atomicWalk.ReportIfSlow(Logger, Context.GrainId);
        }
    }

    /// <summary>
    /// Runs one bounded drain pass and advances to
    /// <see cref="ShardConsolidationPhase.Swap"/> once the donor's whole leaf
    /// chain has been swept. Returns <see langword="true"/> when the sweep
    /// completed on this pass. Exposed as <c>internal</c> for unit testing.
    /// </summary>
    internal async Task<bool> DrainAsync()
    {
        // Repeated, because a shard that was on an earlier version meanwhile has lost it. So is the note: a coordinator of v10.6.0 that began the fold wrote none, and its registry drops it.
        await NoteFoldAsync(state.State.SurvivorShardIndex, beforeLastCopy: true);
        if (await AdmitOnSurvivorAsync())
            await OpenDonorWindowAsync(await GetDonorAsync());

        // Waited for here, where the fold can still be given up and no write waits for it.
        var earlierBatchesEnded = await HaveEarlierBatchesEndedAsync();
        var sweepComplete = await DrainPassAsync(
            LeafWalkBudget.ForBackgroundDrain(Options.ConsolidationDrainLeavesPerPass, Options));
        if (!sweepComplete || !earlierBatchesEnded) return false;

        await AdvancePhaseAsync(ShardConsolidationPhase.Swap);
        return true;
    }

    /// <summary>
    /// The single freeze-and-flip step.
    /// <para>
    /// <b>Ordering invariant.</b> The donor must be sealed and frozen
    /// <em>before</em> the registry's map flips, and the survivor must reclaim
    /// the slots <em>after</em> the authoritative final drain and
    /// <em>before</em> the flip. Each of those three orderings closes a
    /// distinct hole:
    /// </para>
    /// <list type="bullet">
    /// <item><description>Freezing before the flip forces a stale-routing
    /// reader off the donor instead of letting it read a value the survivor
    /// has since superseded - the same invariant the split's swap documents.
    /// </description></item>
    /// <item><description>Draining after the freeze makes the survivor's copy
    /// provably identical to the donor's final committed state, because the
    /// donor can no longer accept a folded-slot write. The hot-path
    /// shadow-forward is best-effort under LWW and can lag; this pass is what
    /// turns "eventually equal" into "equal now".</description></item>
    /// <item><description>Reclaiming before the flip is the step that has no
    /// analogue in a split, and the one whose absence would make every folded
    /// key permanently unreachable: the survivor is usually the shard the
    /// donor was split out of, so until it reclaims, it refuses the very slots
    /// the map is about to send it.</description></item>
    /// <item><description>Tombstoning, with the final drain and before the
    /// reclaim, every row the survivor holds for a key the donor does not: one
    /// it kept sealed since that split, whose key the donor has since deleted
    /// and reaped (issue #5130), or one that a batch of an older build left on
    /// it (issue #6991). The survivor would otherwise serve it. See
    /// <see cref="SurvivorComparison"/>.</description></item>
    /// </list>
    /// <para>
    /// Every action is idempotent, so a crash anywhere inside this step is
    /// recovered by simply re-running it. Exposed as <c>internal</c> for unit
    /// testing.
    /// </para>
    /// </summary>
    internal async Task SwapAsync()
    {
        var donor = await GetDonorAsync();
        var slots = DonorSlots;
        var vsc = VirtualShardCount;

        // Abandon before anything irreversible when the tree was cut over to
        // another physical tree since this fold started (issue #4264): the seal,
        // freeze and survivor reclaim below cannot be undone, and the diff could
        // not be applied.
        if (!await IsBoundTreeCurrentAsync())
        {
            await AbandonRetargetedAsync(donorFrozen: false);
            return;
        }

        // An earlier pass changed the map and could not note it. The survivor has taken writes
        // since, and may have handed slots on itself: a copy would put the donor's rows over them,
        // and the map change below would take the slots back (issue #7067). Nothing is left to do.
        if (await HasMapChangedAsync())
        {
            await AdvancePhaseAsync(ShardConsolidationPhase.Reject);
            return;
        }

        // Before the freeze, so waiting for a running compaction batch delays no write.
        await HoldSurvivorCompactionAsync();

        // Before the last copy, so that a survivor's leaf which restarts after it keeps what was
        // copied (issue #6978); the map change below removes the note in the same write. Before
        // the freeze, so that a registry fault here costs no availability.
        await NoteFoldAsync(state.State.SurvivorShardIndex);

        // Seal the donor's leaves first so no read crosses the freeze
        // observing an unsealed leaf under a frozen shard.
        await donor.SealMovedSlotsAndEnterRejectAsync(slots, vsc);

        // Authoritative final sweep over the now-frozen donor. Unbounded on
        // purpose: the donor's folded slots can no longer change, and leaving
        // the freeze window open across many timer ticks would be a real
        // availability cost for no correctness gain. See
        // DrainToEndAtomicallyAsync.
        state.State.DrainCursorKey = null;
        state.State.DrainSweepComplete = false;

        // The survivor's own rows for these slots, kept sealed since a split
        // took them away or stored there by a batch of an older build, come into
        // view when it owns them. The drain supersedes every one the donor still
        // holds; any other would be resurrected (issues #5130, #6991), so the
        // drain compares the two shards as it goes.
        var comparison = new SurvivorComparison(
            this, includeUnsealed: state.State.CompareUnsealedRows, noBatchIsOpen: await IsNoBatchOpenAsync());
        await DrainToEndAtomicallyAsync("ConsolidationSwapFinalDrain", comparison);

        // Lift the survivor's seal only now that its copy is authoritative.
        var survivor = await GetSurvivorAsync();
        await survivor.ReclaimSlotsAsync(slots, vsc);
        await RestoreRowsWrittenAfterARangeDeleteAsync(comparison.RefusedImports);

        // Apply this fold's slot diff inside a single registry call so
        // concurrent topology changes compose: ReassignSlotsAsync re-reads the
        // live map and persists the reassigned copy without interleaving, so
        // an adaptive split landing alongside this fold cannot erase either
        // coordinator's reassignment. Performing the same get-modify-set here
        // across two calls would not be atomic - the registry grain's
        // non-reentrancy serialises each individual call, not a sequence of
        // them, so a split persisting in the gap would be clobbered by the
        // write below and its moved slots would keep routing to the source it
        // had already migrated away from.
        //
        // The fenced overload also refuses, inside that same call, a diff for a
        // tree an alias cutover has re-pointed since the check above: the diff's
        // shard indices describe the replaced tree, not the copy whose map the
        // cutover carried onto the logical entry (issue #4264).
        var registry = grainFactory.GetLatticeRegistry();
        var reassigned = await registry.ReassignSlotsAsync(
            TreeId,
            slots,
            state.State.SurvivorShardIndex,
            state.State.OriginalShardMap!,
            await GetPhysicalTreeIdAsync());
        if (reassigned is null)
        {
            await AbandonRetargetedAsync(donorFrozen: true);
            return;
        }

        await AdvancePhaseAsync(ShardConsolidationPhase.Reject);
    }

    private static bool IsSealed(StateDelta leaf, string key, int vsc) =>
        leaf.MovedAwayVsc == vsc
        && leaf.MovedAwaySlots is { Length: > 0 } slots
        && Array.BinarySearch(slots, ShardMap.GetVirtualSlot(key, vsc)) >= 0;

    /// <summary>Whether the survivor refuses to replace <paramref name="row"/> by an import.</summary>
    private static bool IsOwnTombstone(StateDelta leaf, string key, in LwwValue<byte[]> row, int vsc) =>
        row.IsTombstone && !row.IsMigrated && !IsSealed(leaf, key, vsc);

    /// <summary>
    /// Gives the survivor back every row that a client wrote on the donor after a range delete
    /// had tombstoned the survivor's copy of it.
    /// <para>
    /// Both shards of a fold are in the map, so a range delete walks both, and tombstones the
    /// rows the drain has already copied to the survivor. Such a tombstone is not marked as an
    /// import. The survivor takes it for a commit of the slot's new owner and refuses every
    /// later import of the key whatever its stamp, so a key written again on the donor, and
    /// acknowledged, would read as deleted once the map flips and be gone with the donor.
    /// </para>
    /// <para>
    /// The frozen donor is the authority for the folding slots, so each of its rows that is
    /// newer than the survivor's tombstone is merged once more, by last-writer-wins and as
    /// maintenance, because the write itself has been published. A range delete issued after
    /// such a write is stamped above it, so its tombstone wins whether it arrives before this
    /// merge or after it. The tombstones were read inside the freeze: one that arrives later
    /// belongs to a delete no write on the donor can have followed. Idempotent.
    /// </para>
    /// <para>
    /// The donor's newer tombstones are given back like its values (issue #7069). The key reads as
    /// deleted without that, but an atomic batch prepared between the two deletes and still open
    /// would commit over the older one, and bring the key back.
    /// </para>
    /// <para>
    /// An atomic batch can commit on the survivor after the last copy, and its value, or its
    /// delete, then stands where the tombstone was (issue #7071). Such a row is marked as a copy,
    /// so the donor's newer row is simply imported again.
    /// </para>
    /// </summary>
    private async Task RestoreRowsWrittenAfterARangeDeleteAsync(Dictionary<string, RefusedImport> refused)
    {
        if (refused.Count == 0) return;

        var slots = DonorSlots;
        var vsc = VirtualShardCount;
        var atomicWalk = new AtomicLeafWalk(nameof(RestoreRowsWrittenAfterARangeDeleteAsync));
        var leavesVisited = 0;
        try
        {
            var donor = await GetDonorAsync();
            var survivor = await GetSurvivorAsync();
            leavesVisited += await ForgetRowsOfACommittedSagaAsync(donor, survivor, refused);

            var batchSize = Options.ConsolidationDrainBatchSize;
            if (batchSize <= 0) batchSize = LatticeOptions.DefaultConsolidationDrainBatchSize;
            var overTombstones = new CopyBatch(0);
            var overCopies = new CopyBatch(0);
            var restored = 0;
            leavesVisited += await WalkSlotRowsAsync(donor, slots, vsc, async page =>
            {
                foreach (var (key, row) in page.Delta.Entries)
                {
                    if (!refused.TryGetValue(key, out var held) || row.Timestamp <= held.Timestamp)
                        continue;
                    var batch = held.IsCopy ? overCopies : overTombstones;
                    if (batch.Rows.ContainsKey(key)) await FlushAsync(batch); // both halves of a dividing leaf hold it
                    batch.Add(key, row with { IsMigrated = true }, page.Delta);
                    if (batch.IsFull(batchSize)) await FlushAsync(batch);
                }
            });
            await FlushAsync(overTombstones);
            await FlushAsync(overCopies);

            if (restored > 0)
            {
                Logger.LogInformation(
                    "Consolidation {OperationId} on tree {TreeId} restored {Count} key(s) on shard {Survivor} that were written or deleted on shard {Donor} after a range delete.",
                    state.State.OperationId, TreeId, restored, state.State.SurvivorShardIndex, state.State.DonorShardIndex);
            }

            async Task FlushAsync(CopyBatch batch)
            {
                var count = batch.Rows.Count;
                if (count == 0) return;
                using (LatticeMaintenanceContext.BeginScope())
                using (LatticeCrdtJoinMergeContext.BeginScope())
                {
                    // Joined with what the leaf may have read of the donor's changes before (issue #7080).
                    await batch.SendAsync(rows => survivor.MergeManyAsync(rows, isCrossShardMigration: batch == overCopies));
                }

                restored += count;
            }
        }
        finally
        {
            atomicWalk.RecordLeavesVisited(leavesVisited);
            atomicWalk.ReportIfSlow(Logger, Context.GrainId);
        }
    }

    /// <summary>Whether the map gives none of the folding slots to the donor any more. They change owner in one write.</summary>
    private async Task<bool> HasMapChangedAsync()
    {
        var map = await grainFactory.GetLatticeRegistry().GetShardMapAsync(TreeId);
        return map is not null && DonorSlots is { Length: > 0 } slots && !Array.Exists(slots, slot => map.Slots[slot] == state.State.DonorShardIndex);
    }

    /// <summary>
    /// Takes out of <paramref name="refused"/> each key a committed saga wrote or deleted on the
    /// survivor while its terminal has not reached the donor yet, and returns the number of
    /// leaves visited. The donor's row for such a key is the value from before the saga, and its
    /// stamp says nothing: the terminal was stamped by the survivor's clock. A prepare the
    /// survivor still holds has had no terminal there, and one the donor's row supersedes no
    /// longer decides the key.
    /// </summary>
    private async Task<int> ForgetRowsOfACommittedSagaAsync(
        IShardRootGrain donor, IShardRootGrain survivor, Dictionary<string, RefusedImport> refused)
    {
        var slots = DonorSlots;
        var vsc = VirtualShardCount;
        var undelivered = new HashSet<(string Key, Guid Saga)>();
        var visited = await WalkPreparesAsync(donor, slots, vsc, prepare =>
        {
            if (!prepare.SupersededByRow && refused.ContainsKey(prepare.Key))
                undelivered.Add((prepare.Key, prepare.TransactionId));
        });
        if (undelivered.Count == 0) return visited;

        visited += await WalkPreparesAsync(
            survivor, slots, vsc, prepare => undelivered.Remove((prepare.Key, prepare.TransactionId)));
        if (undelivered.Count == 0) return visited;

        var outcomes = await TxRegistryFanOut.GetStatusManyAsync(
            grainFactory, TxRegistryRouting.OwnerOf(TreeId, TreeId), [.. undelivered.Select(static entry => entry.Saga).Distinct()]);
        foreach (var (key, saga) in undelivered)
        {
            if (outcomes.GetValueOrDefault(saga) == TxStatus.Committed) refused.Remove(key);
        }

        return visited;
    }

    /// <summary>
    /// The stamp just above <paramref name="stamp"/>: the next counter value in
    /// the same wall-clock tick, or the next tick once the counter is spent.
    /// </summary>
    internal static HybridLogicalClock JustAbove(HybridLogicalClock stamp) =>
        stamp.Counter == int.MaxValue
            ? new HybridLogicalClock { WallClockTicks = stamp.WallClockTicks + 1, Counter = 0 }
            : stamp with { Counter = stamp.Counter + 1 };

    /// <summary>
    /// Visits every leaf of <paramref name="shard"/> with its rows, tombstones
    /// included, for <paramref name="slots"/>, and returns the number of leaves
    /// visited. A walk that meets a leaf a concurrent topology change retired
    /// restarts from the shard's first leaf, as the drain does; the visitor
    /// must therefore be idempotent.
    /// </summary>
    private async Task<int> WalkSlotRowsAsync(
        IShardRootGrain shard, int[] slots, int vsc, Func<LeafDeltaPage, Task> visit)
    {
        const int maxAttempts = 5;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var walk = await BoundedLeafWalk.StartAsync(grainFactory, shard, null, LeafWalkBudget.Unbounded());
                while (walk.HasLeaf)
                {
                    var page = await walk.CurrentLeaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), slots, vsc);
                    await visit(page);
                    if (!await walk.MoveNextAsync(page.Link)) break;
                }

                return walk.LeavesVisited;
            }
            catch (LeafStateRowLostException) when (attempt < maxAttempts)
            {
            }
        }
    }

    /// <summary>
    /// Visits every prepared mutation <paramref name="shard"/> holds for a key of
    /// <paramref name="slots"/>, and returns the number of leaves visited. The
    /// visitor must be idempotent, as for <see cref="WalkSlotRowsAsync"/>.
    /// </summary>
    private async Task<int> WalkPreparesAsync(IShardRootGrain shard, int[] slots, int vsc, Action<PendingMutationSnapshot> visit)
    {
        const int maxAttempts = 5;
        for (var attempt = 1; ; attempt++)
        {
            var visited = 0;
            try
            {
                var leafId = await shard.GetLeftmostLeafIdAsync();
                while (leafId is not null)
                {
                    var page = await PreparedBucketSweep.ReadPageAsync(grainFactory.GetGrain<IBPlusLeafGrain>(leafId.Value), slots, vsc);
                    visited++;
                    foreach (var mutation in page.Mutations) visit(mutation);
                    leafId = page.NextSibling;
                }

                return visited;
            }
            catch (LeafStateRowLostException) when (attempt < maxAttempts)
            {
            }
        }
    }

    /// <summary>
    /// See <see cref="MigrationCompactionHold"/>. Taken again after the flip, for a fold whose
    /// swap an older build ran.
    /// </summary>
    private async Task HoldSurvivorCompactionAsync() => await MigrationCompactionHold.TakeAsync(
        grainFactory, TreeId, await GetPhysicalTreeIdAsync(), state.State.DonorShardIndex, state.State.SurvivorShardIndex);

    /// <summary>
    /// Idempotent re-assertion of the donor's frozen state after the flip, so
    /// a coordinator that crashed between the flip and this phase still leaves
    /// stale routes self-healing. Exposed as <c>internal</c> for unit testing.
    /// </summary>
    internal async Task EnterRejectAsync()
    {
        await HoldSurvivorCompactionAsync();
        var donor = await GetDonorAsync();
        await donor.EnterRejectPhaseAsync();
        await AdvancePhaseAsync(ShardConsolidationPhase.Complete);
    }

    /// <summary>
    /// Final drain pass to capture anything written during the freeze window,
    /// then retires the donor: the folded slots move into its permanent
    /// moved-away map so every later stale route self-heals onto the survivor,
    /// the donor's storage is released (see <see cref="RetireDonorAsync"/>), and
    /// the coordinator clears its own in-progress state. Exposed as
    /// <c>internal</c> for unit testing.
    /// </summary>
    internal async Task<bool> FinaliseAsync()
    {
        await HoldSurvivorCompactionAsync();

        // The retirement below releases the donor's storage, and a snapshot or
        // merge that began before the fold may still read the shards it
        // recorded then - the donor among them - straight from their leaves.
        // Hold the whole finalise until they finish; the donor is frozen and
        // rejecting meanwhile, so waiting costs no correctness. A resize is
        // deliberately not waited for: once it completes, the old copy's shards
        // reject stale-tree routing and this fold's cached physical tree id
        // could never finalise, and RetireAsync already refuses - keeping the
        // storage - while a resize forwards or redirects the donor.
        if (await IsTreeMaintenanceInFlightAsync())
        {
            Logger.LogDebug(
                "Consolidation {OperationId} on tree {TreeId} defers finalising shard {Donor}: a snapshot or merge is in flight.",
                state.State.OperationId, TreeId, state.State.DonorShardIndex);
            return false;
        }

        state.State.DrainCursorKey = null;
        state.State.DrainSweepComplete = false;

        // The survivor passes tombstones on for slots it has itself handed on by now (#6963).
        using (LatticeFinaliseDrainContext.BeginScope())
        {
            await DrainToEndAtomicallyAsync("ConsolidationFinaliseFinalDrain");
        }

        var donor = await GetDonorAsync();
        await donor.CompleteSplitAsync();

        // Release the retired donor's storage. Every entry it held has now been
        // absorbed: each merge into the survivor is appended to the survivor's
        // write-ahead log before it returns, and the final sweep above ran over a
        // donor that could no longer accept a folded-slot write. What the donor
        // still holds is therefore unreachable data, plus one WAL materialiser
        // pin per leaf at a frontier that can never advance again - a permanent
        // floor under the tree's WAL trim horizon. Retiring clears them and
        // keeps the donor as a routing tombstone. Before the terminal write, so
        // a failure leaves the fold in Complete and the next pass retries it.
        // RetireAsync returns once the tombstone is durable; the storage walk
        // runs on a later turn of the donor's own activation, so a slow leaf
        // clear cannot hold this coordinator or time the fold out (#6384).
        await RetireDonorAsync(donor);

        var previous = Snapshot();
        state.State.InProgress = false;
        state.State.Complete = true;
        state.State.Cancelled = false;
        state.State.CancelRequested = false;
        state.State.Phase = ShardConsolidationPhase.None;
        state.State.DrainCursorKey = null;
        state.State.UpdatedAtTicks = Clock.GetUtcNow().UtcTicks;
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            Restore(previous);
            throw;
        }

        Logger.LogInformation(
            "Consolidation {OperationId} committed on tree {TreeId}: shard {Donor} retired into shard {Survivor} after draining {Entries} entr(y/ies) across {Leaves} leaf/leaves.",
            state.State.OperationId, TreeId, state.State.DonorShardIndex, state.State.SurvivorShardIndex,
            state.State.EntriesDrained, state.State.LeavesScanned);

        // Fired only after the terminal write succeeded, so an increment always
        // corresponds to a durably-committed fold rather than an attempt. The
        // shard tag carries the donor - the shard this fold retired.
        LatticeMetrics.ShardConsolidationsCommitted.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(TreeId)),
            new KeyValuePair<string, object?>(LatticeMetrics.TagShard, state.State.DonorShardIndex),
            LatticeTenantLabel.ForTree(TreeId));

        await CompleteCoordinatorAsync();
        return true;
    }

    /// <summary>
    /// Whether a snapshot of, or a merge into, this fold's tree is running. Read
    /// the coordinators directly under system origin, without forwarding
    /// ILattice hops, because this timer-driven step carries no caller identity
    /// for the access gate.
    /// </summary>
    private async Task<bool> IsTreeMaintenanceInFlightAsync()
    {
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            return await TreeMaintenanceProbe.IsSnapshotOrMergeInFlightAsync(grainFactory, TreeId);
        }
    }

    /// <summary>
    /// Retires the donor's storage once the fold has committed, but only when the
    /// live routing map confirms the donor owns no virtual slot.
    /// <para>
    /// Fails closed in both directions. A donor the map still routes a slot to
    /// may be the authoritative owner of live data, so it is left intact and the
    /// fold completes as a routing-only retirement, exactly as it did before
    /// storage was reclaimed. A donor that refuses retirement because it carries
    /// another migration or a resize forward is likewise left intact, rather than
    /// holding the fold in <see cref="ShardConsolidationPhase.Complete"/> forever.
    /// Any other failure propagates so the next pass retries it.
    /// </para>
    /// </summary>
    private async Task RetireDonorAsync(IShardRootGrain donor)
    {
        var map = await grainFactory.GetLatticeRegistry().GetShardMapAsync(TreeId);
        var donorIndex = state.State.DonorShardIndex;
        if (map is null || ShardConsolidationPlanner.CountOwnedSlots(map, donorIndex) > 0)
        {
            Logger.LogWarning(
                "Consolidation {OperationId} on tree {TreeId} left shard {Donor}'s storage in place: the routing map {Reason}.",
                state.State.OperationId, TreeId, donorIndex,
                map is null ? "could not be read" : "still routes a virtual slot to it");
            return;
        }

        try
        {
            await donor.RetireAsync();
        }
        catch (InvalidOperationException ex)
        {
            Logger.LogWarning(ex,
                "Consolidation {OperationId} on tree {TreeId} left shard {Donor}'s storage in place: the shard refused retirement.",
                state.State.OperationId, TreeId, donorIndex);
        }
    }

    /// <summary>
    /// Honours a cancel at a pre-swap boundary: clears the donor's migration
    /// record so the tree reads exactly as it did, and retires the coordinator.
    /// The survivor keeps whatever entries were already copied, sealed: see
    /// <see cref="SealLeftoversOnSurvivorAsync"/>. Exposed as <c>internal</c>
    /// for unit testing.
    /// </summary>
    internal async Task AbandonAsync()
    {
        await SealLeftoversOnSurvivorAsync();
        var donor = await GetDonorAsync();
        await donor.AbortSplitAsync();
        await EndSurvivorAdmissionAsync();
        await NoteFoldAsync(survivorShardIndex: null);

        var previous = Snapshot();
        state.State.InProgress = false;
        state.State.Complete = false;
        state.State.Cancelled = true;
        state.State.CancelRequested = false;
        state.State.Phase = ShardConsolidationPhase.None;
        state.State.DrainCursorKey = null;
        state.State.DrainSweepComplete = false;
        state.State.UpdatedAtTicks = Clock.GetUtcNow().UtcTicks;
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            Restore(previous);
            throw;
        }

        Logger.LogInformation(
            "Consolidation {OperationId} on tree {TreeId} abandoned before the routing swap; shard {Donor} is unchanged.",
            state.State.OperationId, TreeId, state.State.DonorShardIndex);

        await CompleteCoordinatorAsync();
    }

    /// <summary>
    /// Abandons a fold whose logical tree was cut over to another physical tree
    /// before the fold committed (issue #4264). Nothing is written to the routing
    /// map: the folding slots keep routing to the donor in the map the cutover
    /// carried, and that map describes the copy, which holds the donor's entries
    /// on its own donor shard. The donor's migration record on the replaced tree
    /// is cleared when it is still reversible (<paramref name="donorFrozen"/>
    /// false). Unlike a cancel, the fold reports neither complete nor cancelled.
    /// </summary>
    private async Task AbandonRetargetedAsync(bool donorFrozen)
    {
        var physicalTreeId = await GetPhysicalTreeIdAsync();
        Logger.LogWarning(
            "Consolidation {OperationId} of shard {Donor} into shard {Survivor} on tree {TreeId} abandoned in phase {Phase}: the tree no longer resolves to physical tree {PhysicalTreeId}, whose shards the fold migrated.",
            state.State.OperationId, state.State.DonorShardIndex, state.State.SurvivorShardIndex, TreeId,
            state.State.Phase, physicalTreeId);

        await AbandonUnreportedAsync(donorFrozen);
    }

    /// <summary>
    /// Notes on the physical tree's shard map that this fold has started, or has started its last copy, or removes
    /// that note (issue #6978). See <see cref="ILatticeRegistry.NoteFoldAsync"/>. A registry on an
    /// earlier build does not know the call; the fold then goes on without the note, as it did on
    /// that build.
    /// </summary>
    private async Task NoteFoldAsync(int? survivorShardIndex, bool beforeLastCopy = false)
    {
        try
        {
            await grainFactory.GetLatticeRegistry().NoteFoldAsync(
                await GetPhysicalTreeIdAsync(), state.State.DonorShardIndex, survivorShardIndex, beforeLastCopy);
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
        }
    }

    /// <summary>
    /// Clears the donor's migration record when it is still reversible and
    /// retires the coordinator, reporting the fold neither complete nor
    /// cancelled.
    /// </summary>
    private async Task AbandonUnreportedAsync(bool donorFrozen)
    {
        var physicalTreeId = await GetPhysicalTreeIdAsync();
        if (!donorFrozen)
        {
            var donor = await GetDonorAsync();
            try
            {
                await donor.AbortSplitAsync();
            }
            catch (InvalidOperationException ex)
            {
                // The donor already entered reject (a Swap interrupted after its
                // freeze); that is no longer reversible, and the replaced tree no
                // longer serves the logical id.
                Logger.LogWarning(ex,
                    "Consolidation {OperationId} on tree {TreeId} left the donor shard's migration record in place on physical tree {PhysicalTreeId}.",
                    state.State.OperationId, TreeId, physicalTreeId);
            }
        }

        await EndSurvivorAdmissionAsync();
        // Before the state write: a crash between the two repeats both.
        await NoteFoldAsync(survivorShardIndex: null);
        var previous = Snapshot();
        state.State.InProgress = false;
        state.State.Complete = false;
        state.State.Cancelled = false;
        state.State.CancelRequested = false;
        state.State.Phase = ShardConsolidationPhase.None;
        state.State.DrainCursorKey = null;
        state.State.DrainSweepComplete = false;
        state.State.UpdatedAtTicks = Clock.GetUtcNow().UtcTicks;
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            Restore(previous);
            throw;
        }

        await CompleteCoordinatorAsync();
    }

    /// <summary>
    /// Copies the donor's entries for the folding slots onto the survivor,
    /// visiting at most the leaves <paramref name="budget"/> allows and
    /// resuming from the persisted key cursor. Returns <see langword="true"/>
    /// when the donor's whole leaf chain has been swept.
    /// <para>
    /// <b>Allocation.</b> The per-entry path allocates nothing: the batch
    /// dictionary is created once per pass at the configured capacity and
    /// cleared rather than reallocated between flushes, the delta is walked
    /// through <c>Dictionary</c>'s struct enumerator, and each entry is a
    /// reference copy of the <see cref="LwwValue{T}"/> the donor already
    /// materialised for the response. Nothing on this path formats a string,
    /// projects through LINQ, or boxes.
    /// </para>
    /// <para>
    /// <b>Idempotence.</b> Every entry carries its original HLC, so
    /// re-draining a leaf - after a crash, a cursor reset, or the
    /// authoritative final sweep - is a fixed point under LWW merge.
    /// </para>
    /// <para>
    /// <b>What a pass boundary makes observable.</b> Nothing new. The bounded
    /// drain runs while the routing map still points every folding slot at the
    /// donor, the donor keeps serving reads and writes, and its hot-path
    /// shadow-forward mirrors accepted writes onto the survivor. The survivor's
    /// copy only becomes authoritative in <see cref="SwapAsync"/>, after the
    /// donor is sealed and frozen and an unbounded final sweep has run. So a
    /// yield here lengthens the pre-freeze window without changing what any
    /// reader can see (issue 1973).
    /// </para>
    /// </summary>
    /// <param name="budget">What one call may walk.</param>
    /// <param name="comparison">
    /// For the swap's final drain, compares the survivor's rows with each page once it is copied.
    /// </param>
    private async Task<bool> DrainPassAsync(LeafWalkBudget budget, SurvivorComparison? comparison = null)
    {
        if (state.State.DrainSweepComplete) return true;

        // Discard a leaf-id cursor left by an older build and restart the
        // sweep. Re-draining is a fixed point under LWW merge, so the cost is a
        // re-walk; trusting the id would risk a resumed sweep ending early
        // against a leaf that activated empty.
        var prevLegacyCursor = state.State.DrainCursorLeafId;
        if (prevLegacyCursor is not null)
        {
            state.State.DrainCursorLeafId = null;
            state.State.DrainCursorKey = null;
        }

        var donor = await GetDonorAsync();
        var slots = DonorSlots;
        var vsc = VirtualShardCount;

        var batchSize = Options.ConsolidationDrainBatchSize;
        if (batchSize <= 0) batchSize = LatticeOptions.DefaultConsolidationDrainBatchSize;

        var survivor = await GetSurvivorAsync();
        var sinceVersion = new VersionVector();

        // Bounded retry: BoundedLeafWalk's cursor is always a key, so
        // restarting from the ORIGINAL state.State.DrainCursorKey (never a
        // partial cursor this attempt advanced to) re-descends the donor's
        // shard root fresh and routes around a leaf a concurrent split
        // retired mid-walk. A retired-then-reactivated leaf has no persisted
        // row and no in-memory create-intent for this caller, so
        // BPlusLeafGrain's row-loss guard cannot tell it apart from a
        // genuinely lost row and fails closed with
        // LeafStateRowLostException - correctly, since the guard has no way
        // to recognise "legitimately retired" from here. Entries already
        // flushed to the survivor before the fault are idempotent re-merges
        // under LWW on retry, so re-walking from the original cursor never
        // double-applies or loses an entry. Mirrors the equivalent retry on
        // TreeShardSplitGrain.ForwardMovedSlotEntriesAsync.
        const int maxAttempts = 5;
        BoundedLeafWalk walk = default!;
        var entriesForwarded = 0L;
        for (var attempt = 1; ; attempt++)
        {
            walk = await BoundedLeafWalk.StartAsync(
                grainFactory, donor, state.State.DrainCursorKey, budget);
            comparison?.Restart();
            if (!walk.HasLeaf)
            {
                if (comparison is not null) await comparison.CompleteAsync();
                var prevCompareOnEmpty = state.State.CompareUnsealedRows;
                var prevCursorOnEmpty = state.State.DrainCursorKey;
                var prevSweepOnEmpty = state.State.DrainSweepComplete;
                state.State.DrainCursorKey = null;
                state.State.DrainSweepComplete = true;
                if (comparison is not null) state.State.CompareUnsealedRows = false;
                try
                {
                    await PersistDrainProgressAsync();
                }
                catch
                {
                    state.State.DrainCursorKey = prevCursorOnEmpty;
                    state.State.DrainSweepComplete = prevSweepOnEmpty;
                    state.State.CompareUnsealedRows = prevCompareOnEmpty;
                    state.State.DrainCursorLeafId = prevLegacyCursor;
                    throw;
                }
                return true;
            }

            var batch = new CopyBatch(batchSize);
            entriesForwarded = 0L;

            try
            {
                while (walk.HasLeaf)
                {
                    var leaf = walk.CurrentLeaf;

                    if (comparison is not null) await comparison.AddPreparesAsync(leaf);

                    // Slot filtering is pushed into the leaf so only
                    // folding-slot entries are serialised onto the response -
                    // the donor's other keys never cross the wire and never
                    // enter this batch. The leaf's chain link comes back in
                    // the same turn, so advancing costs no further call.
                    var page = await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(sinceVersion, slots, vsc);
                    foreach (var (key, lww) in page.Delta.Entries)
                    {
                        // Both halves of a dividing leaf can hold the key, the old one the newer row.
                        // The survivor takes the newer one, or joins them, if it gets each by itself.
                        if (batch.Rows.ContainsKey(key))
                        {
                            entriesForwarded += batch.Rows.Count;
                            await batch.SendAsync(MergeAsync);
                        }

                        batch.Add(key, lww, page.Delta);
                        if (batch.IsFull(batchSize))
                        {
                            entriesForwarded += batch.Rows.Count;
                            await batch.SendAsync(MergeAsync);
                        }
                    }

                    if (comparison is not null && comparison.Add(page, batchSize))
                    {
                        // Only rows the survivor has been given can be compared.
                        if (batch.Rows.Count > 0)
                        {
                            entriesForwarded += batch.Rows.Count;
                            await batch.SendAsync(MergeAsync);
                        }

                        await comparison.CompareAsync();
                    }

                    if (!await walk.MoveNextAsync(page.Link)) break;
                }

                // Flush before the cursor is persisted, so the recorded
                // position is never ahead of the entries the survivor has
                // accepted. A cursor past an unflushed batch would drop those
                // entries permanently: the next pass resumes beyond them and
                // no later sweep re-reads them.
                if (batch.Rows.Count > 0)
                {
                    entriesForwarded += batch.Rows.Count;
                    await batch.SendAsync(MergeAsync);
                }

                Task MergeAsync(Dictionary<string, LwwValue<byte[]>> rows) => survivor.MergeManyAsync(rows, isCrossShardMigration: true);

                if (comparison is not null) await comparison.CompleteAsync();
                break;
            }
            catch (LeafStateRowLostException) when (attempt < maxAttempts)
            {
            }
        }

        // Snapshot every progress field before mutating it, so a failing
        // persist leaves the activation observably equal to disk. Without this
        // the in-memory cursor would sit ahead of the persisted one: this
        // activation would resume past leaves storage still owes, which is
        // exactly the silent truncation a key cursor exists to prevent.
        var prevCursorKey = state.State.DrainCursorKey;
        var prevSweepComplete = state.State.DrainSweepComplete;
        var prevEntriesDrained = state.State.EntriesDrained;
        var prevLeavesScanned = state.State.LeavesScanned;
        var prevCompareUnsealed = state.State.CompareUnsealedRows;

        state.State.DrainCursorKey = walk.ResumeFromInclusive;
        state.State.DrainSweepComplete = walk.Completed;
        state.State.EntriesDrained += entriesForwarded;
        state.State.LeavesScanned += walk.LeavesVisited;
        // In the same write as the end of the sweep, so before the reclaim and the map change:
        // from then on clients write rows to the survivor that the donor never held.
        if (comparison is not null) state.State.CompareUnsealedRows = false;
        try
        {
            await PersistDrainProgressAsync();
        }
        catch
        {
            state.State.DrainCursorKey = prevCursorKey;
            state.State.DrainSweepComplete = prevSweepComplete;
            state.State.EntriesDrained = prevEntriesDrained;
            state.State.LeavesScanned = prevLeavesScanned;
            state.State.CompareUnsealedRows = prevCompareUnsealed;
            state.State.DrainCursorLeafId = prevLegacyCursor;
            throw;
        }

        return walk.Completed;
    }

    /// <summary>
    /// Sweeps the donor's whole leaf chain in one turn, for the two
    /// authoritative drains that run once the donor can no longer accept a
    /// folded-slot write.
    /// <para>
    /// <b>DELIBERATELY NOT WORK-BOUNDED</b> (issues 1956, 1973). Both callers
    /// run inside the freeze window: the donor is sealed and rejecting, so
    /// nothing this sweep reads can change, and the sweep is what turns
    /// "eventually equal" into "equal now" immediately before routing flips
    /// onto the survivor. Yielding mid-sweep would hold that freeze window open
    /// across timer ticks - a real availability cost - for no correctness gain.
    /// Made attributable through <see cref="AtomicLeafWalk"/> instead.
    /// </para>
    /// </summary>
    private async Task DrainToEndAtomicallyAsync(string operation, SurvivorComparison? comparison = null)
    {
        var atomicWalk = new AtomicLeafWalk(operation);
        var leavesBefore = state.State.LeavesScanned;
        await DrainPassAsync(LeafWalkBudget.Unbounded(), comparison);
        atomicWalk.RecordLeavesVisited((int)Math.Min(int.MaxValue, state.State.LeavesScanned - leavesBefore));
        atomicWalk.RecordLeavesVisited(comparison?.LeavesVisited ?? 0);
        atomicWalk.ReportIfSlow(Logger, Context.GrainId);
    }

    /// <summary>
    /// Persists drain progress, reverting the in-memory cursor and counters if
    /// the write fails so the activation and storage never disagree about how
    /// far the sweep got.
    /// </summary>
    private async Task PersistDrainProgressAsync()
    {
        var previousUpdatedAt = state.State.UpdatedAtTicks;
        state.State.UpdatedAtTicks = Clock.GetUtcNow().UtcTicks;
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            state.State.UpdatedAtTicks = previousUpdatedAt;
            throw;
        }
    }

    /// <summary>
    /// Persists a phase transition, reverting the in-memory phase when the
    /// write fails. Without the revert an activation would believe it had
    /// advanced while storage still held the previous phase, and every retry
    /// from that activation would skip the work the persisted state still owes.
    /// </summary>
    private async Task AdvancePhaseAsync(ShardConsolidationPhase next)
    {
        var previousPhase = state.State.Phase;
        var previousUpdatedAt = state.State.UpdatedAtTicks;
        var previousCursor = state.State.DrainCursorKey;
        var previousSweep = state.State.DrainSweepComplete;
        var previousCompareUnsealed = state.State.CompareUnsealedRows;

        state.State.Phase = next;
        state.State.CompareUnsealedRows = next == ShardConsolidationPhase.Swap;
        state.State.UpdatedAtTicks = Clock.GetUtcNow().UtcTicks;

        // Each phase gets a fresh sweep: the drain's completion flag is scoped
        // to the phase that set it, so the authoritative post-freeze sweep can
        // never be skipped because an earlier phase already finished one.
        state.State.DrainCursorKey = null;
        state.State.DrainSweepComplete = false;

        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            state.State.Phase = previousPhase;
            state.State.UpdatedAtTicks = previousUpdatedAt;
            state.State.DrainCursorKey = previousCursor;
            state.State.DrainSweepComplete = previousSweep;
            state.State.CompareUnsealedRows = previousCompareUnsealed;
            throw;
        }
    }

    private async Task<IShardRootGrain> GetDonorAsync()
    {
        if (_donorCache is { } cached) return cached;
        var physicalTreeId = await GetPhysicalTreeIdAsync();
        _donorCache = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{state.State.DonorShardIndex}");
        return _donorCache;
    }

    private async Task<IShardRootGrain> GetSurvivorAsync()
    {
        if (_survivorCache is { } cached) return cached;
        var physicalTreeId = await GetPhysicalTreeIdAsync();
        _survivorCache = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{state.State.SurvivorShardIndex}");
        return _survivorCache;
    }

    /// <summary>
    /// Captures the mutable coordinator fields so a failed
    /// <c>WriteStateAsync</c> can unwind the in-memory mutation. Orleans leaves
    /// the in-memory object mutated when a persist throws, and a coordinator
    /// whose memory says "finished" while storage says "in flight" short-
    /// circuits every retry from the same activation.
    /// </summary>
    private (bool InProgress, bool Complete, bool Cancelled, bool CancelRequested, ShardConsolidationPhase Phase, string? Cursor, bool Sweep, long UpdatedAt) Snapshot()
        => (state.State.InProgress, state.State.Complete, state.State.Cancelled, state.State.CancelRequested,
            state.State.Phase, state.State.DrainCursorKey, state.State.DrainSweepComplete, state.State.UpdatedAtTicks);

    private void Restore(
        (bool InProgress, bool Complete, bool Cancelled, bool CancelRequested, ShardConsolidationPhase Phase, string? Cursor, bool Sweep, long UpdatedAt) previous)
    {
        state.State.InProgress = previous.InProgress;
        state.State.Complete = previous.Complete;
        state.State.Cancelled = previous.Cancelled;
        state.State.CancelRequested = previous.CancelRequested;
        state.State.Phase = previous.Phase;
        state.State.DrainCursorKey = previous.Cursor;
        state.State.DrainSweepComplete = previous.Sweep;
        state.State.UpdatedAtTicks = previous.UpdatedAt;
    }
}
