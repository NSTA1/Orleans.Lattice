using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Internal (non-leaf) node grain implementation. Stores separator keys and
/// child references. Splits when the child count exceeds the internal-sizing
/// pin in the tree registry.
/// </summary>
internal sealed partial class BPlusInternalGrain(
    IGrainContext context,
    [PersistentState(TopologySeedPersist.InternalStateName, LatticeOptions.StorageProviderName)] IPersistentState<InternalNodeState> state,
    IGrainFactory grainFactory,
    LatticeOptionsResolver optionsResolver) : IBPlusInternalGrain, IGrainBase
{
    /// <summary>
    /// Implements <see cref="IGrainBase.GrainContext"/> so the
    /// <c>Orleans.GrainExtensions.GetGrainId(IAddressable)</c> extension can
    /// resolve this grain's identity directly from the activation instance.
    /// In production, callers receive a grain reference proxy whose identity
    /// is intrinsic; this property is never reached. Test/bench harnesses
    /// that hand an IGrainFactory mock real grain instances back to callers
    /// (see Orleans.Lattice.Benchmark.Microbench) require this self-describing
    /// shape - exactly the pattern <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/> already
    /// follows. Adding <see cref="IGrainBase"/> here aligns the two grain
    /// classes with no production-runtime impact.
    /// </summary>
    public IGrainContext GrainContext => context;

    private string? _metricTreeId;
    private string MetricTreeId => _metricTreeId ?? state.State.TreeId ?? string.Empty;

    async Task IGrainBase.OnActivateAsync(CancellationToken cancellationToken)
    {
        if (state.State.TreeId is { } treeId)
            _metricTreeId = await optionsResolver.ResolveMetricTreeIdAsync(treeId);
    }

    /// <summary>
    /// Per-activation gate that serialises every mutating entry into
    /// <see cref="AcceptSplitAsync"/> (and any future internal-node
    /// mutation that touches the split state machine).
    /// <para>
    /// U9p step 8c-c-iv-c2-vi: <see cref="IBPlusInternalGrain.AcceptSplitAsync"/>
    /// is marked <c>[AlwaysInterleave]</c> so concurrent overflow
    /// propagations from different leaves do not queue on the internal
    /// node's activation turn. The race window is the same shape as the
    /// c2-iii leaf race: two interleaved callers both reach the
    /// <see cref="Primitives.SplitState.SplitInProgress"/> recovery
    /// branch or both observe the <c>Children.Count &gt; MaxInternalChildren</c>
    /// predicate and both call <c>SplitAsync</c>, double-persisting
    /// <c>state.State</c> and corrupting the child chain. This gate
    /// serialises every <c>AcceptSplitAsync</c> body so the mutation /
    /// persist sequence is atomic per activation; the surrounding
    /// <c>[AlwaysInterleave]</c> still permits read-only RPCs
    /// (<c>RouteWithMetadataAsync</c>, <c>GetRoutingTableAsync</c>,
    /// etc.) to overlap, which is the actual throughput lever.
    /// </para>
    /// </summary>
    private readonly SemaphoreSlim _splitGate = new(1, 1);

    // Diagnostic: when LATTICE_BENCH_TRACE_PERSIST=1 (or 'true'), emit a line
    // before every state.WriteStateAsync so etag-failure investigations can
    // correlate a failing write with the caller. Zero-cost when disabled
    // (one Environment.GetEnvironmentVariable at type init, then a bool check).
    private static readonly bool _tracePersist =
        Environment.GetEnvironmentVariable("LATTICE_BENCH_TRACE_PERSIST") is { Length: > 0 } v
        && (v == "1" || string.Equals(v, "true", StringComparison.OrdinalIgnoreCase));

    private void TracePersist(string caller)
    {
        if (!_tracePersist) return;
        var etag = state.Etag is null
            ? "<null>"
            : (state.Etag.Length > 32 ? state.Etag.Substring(0, 32) + ".." : state.Etag);
        Console.WriteLine($"[diag persist] kind=internal caller={caller} gid={context.GrainId} treeId='{state.State.TreeId ?? "<null>"}' recordExists={state.RecordExists} etag={etag}");
    }

    /// <summary>
    /// Cached typed logger resolved on first use, for the best-effort
    /// first-create-race convergence debug line emitted by
    /// <see cref="TopologySeedPersist.WriteAdoptingBenignFirstCreateRaceAsync{TState}"/>.
    /// </summary>
    private ILogger<BPlusInternalGrain>? _logger;

    private ILogger<BPlusInternalGrain>? ResolveLogger()
    {
        if (_logger is not null)
            return _logger;

        _logger = context.ActivationServices?
            .GetService<ILoggerFactory>()?
            .CreateLogger<BPlusInternalGrain>();
        return _logger;
    }

    private ResolvedLatticeOptions? _options;
    private ValueTask<ResolvedLatticeOptions> GetOptionsAsync() =>
        _options is not null
            ? new ValueTask<ResolvedLatticeOptions>(_options)
            : ResolveOptionsSlowAsync();

    private async ValueTask<ResolvedLatticeOptions> ResolveOptionsSlowAsync() =>
        _options = await optionsResolver.ResolveAsync(state.State.TreeId ?? string.Empty);

    public async Task InitializeForTreeAsync(string treeId, string separatorKey, GrainId leftChild, GrainId rightChild, bool childrenAreLeaves)
    {
        // Elide dispatch only: binding must still be durable before topology
        // and child-parent seeding, including when recovery retries this call.
        await SetTreeIdAsync(treeId);
        await InitializeAsync(separatorKey, leftChild, rightChild, childrenAreLeaves);
    }

    public async Task InitializeWithChildrenForTreeAsync(string treeId, List<string?> separatorKeys, List<GrainId> childIds, bool childrenAreLeaves)
    {
        await SetTreeIdAsync(treeId);
        await InitializeWithChildrenAsync(separatorKeys, childIds, childrenAreLeaves);
    }

    public async Task InitializeAsync(string separatorKey, GrainId leftChild, GrainId rightChild, bool childrenAreLeaves)
    {
        // Serialised against OnChildDigestPublishedAsync, which is
        // [AlwaysInterleave]: a child re-parented to this node can publish
        // before the seeding below has finished, and two unserialised state
        // writes on one activation fail the second with a stale etag (issue
        // #3523). The upward flush stays outside the gate.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            await InitializeLockedAsync(separatorKey, leftChild, rightChild, childrenAreLeaves);
        }
        finally
        {
            await ReleaseSplitGateAsync();
        }

        await FlushUpwardPublishAsync();
    }

    private async Task InitializeLockedAsync(string separatorKey, GrainId leftChild, GrainId rightChild, bool childrenAreLeaves)
    {
        // Snapshot mutated fields BEFORE any in-memory change so a failing
        // WriteStateAsync below can revert the activation to the state every
        // peer (and any future reactivation) observes from storage. Without
        // this revert, a transient storage failure leaves this activation
        // routing against an initialised topology while every peer reads an
        // uninitialised one - the Class B "persisted / in-memory divergence
        // on write failure" anti-pattern.
        var childrenSnapshot = state.State.Children;
        var childrenAreLeavesSnapshot = state.State.ChildrenAreLeaves;
        var clockSnapshot = state.State.Clock;

        state.State.Children =
        [
            new ChildEntry { SeparatorKey = null, ChildId = leftChild },
            new ChildEntry { SeparatorKey = separatorKey, ChildId = rightChild }
        ];
        state.State.ChildrenAreLeaves = childrenAreLeaves;
        state.State.Clock = HybridLogicalClock.Tick(state.State.Clock);

        try
        {
            TracePersist(nameof(InitializeAsync));
            await TopologySeedPersist.WriteAdoptingBenignFirstCreateRaceAsync(state, ResolveLogger(), context);
        }
        catch
        {
            state.State.Children = childrenSnapshot;
            state.State.ChildrenAreLeaves = childrenAreLeavesSnapshot;
            state.State.Clock = clockSnapshot;
            throw;
        }

        // Wire the digest chain: tell both children this node is their
        // parent so a future mutation can publish a fresh
        // ChildDigestSnapshot upward. SetParentAsync is idempotent on
        // an unchanged parent id, so a re-call from a crash-recovery
        // path is a no-op aside from a refresher publish.
        //
        // Overlapped: the two children are distinct grains and the seed
        // calls touch only the child, so the two combined seed RPCs
        // are mutually independent. See SeedChildrenAsync.
        await SeedChildrenAsync([leftChild, rightChild], childrenAreLeaves);
    }

    /// <summary>
    /// Initialises this internal node with a pre-built list of children.
    /// <paramref name="separatorKeys"/> and <paramref name="childIds"/> must have
    /// equal length, and the first separator key must be <see langword="null"/>
    /// (leftmost catch-all). The core of
    /// <see cref="InitializeWithChildrenForTreeAsync"/>; not a grain call.
    /// </summary>
    internal async Task InitializeWithChildrenAsync(List<string?> separatorKeys, List<GrainId> childIds, bool childrenAreLeaves)
    {
        // See InitializeAsync for why this runs under _splitGate.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            await InitializeWithChildrenLockedAsync(separatorKeys, childIds, childrenAreLeaves);
        }
        finally
        {
            await ReleaseSplitGateAsync();
        }

        await FlushUpwardPublishAsync();
    }

    private async Task InitializeWithChildrenLockedAsync(List<string?> separatorKeys, List<GrainId> childIds, bool childrenAreLeaves)
    {
        var children = new List<ChildEntry>(separatorKeys.Count);
        for (int i = 0; i < separatorKeys.Count; i++)
            children.Add(new ChildEntry { SeparatorKey = separatorKeys[i], ChildId = childIds[i] });

        // See InitializeAsync for the snapshot/restore rationale.
        var childrenSnapshot = state.State.Children;
        var childrenAreLeavesSnapshot = state.State.ChildrenAreLeaves;
        var clockSnapshot = state.State.Clock;

        state.State.Children = children;
        state.State.ChildrenAreLeaves = childrenAreLeaves;
        state.State.Clock = HybridLogicalClock.Tick(state.State.Clock);

        try
        {
            TracePersist(nameof(InitializeWithChildrenAsync));
            await TopologySeedPersist.WriteAdoptingBenignFirstCreateRaceAsync(state, ResolveLogger(), context);
        }
        catch
        {
            state.State.Children = childrenSnapshot;
            state.State.ChildrenAreLeaves = childrenAreLeavesSnapshot;
            state.State.Clock = clockSnapshot;
            throw;
        }

        // Seed the parent slot on every child so the digest-publication
        // chain is live from the first mutation that touches one of
        // them. See InitializeAsync for the chain rationale.
        await SeedChildrenAsync(childIds, childrenAreLeaves);
    }

    /// <summary>
    /// Seeds the parent slot on every child in <paramref name="childIds"/> and
    /// folds each child's returned <see cref="ChildDigestSnapshot"/> into this
    /// node's aggregates.
    /// <para>
    /// <b>Why this is split into an overlapped read and one fold.</b> The
    /// per-child half persists the parent and reads its digest through one
    /// combined call, independently of every other child.
    /// <see cref="BoundedFanOut.ReadAheadAsync"/> issues N calls in
    /// ceil(N / <see cref="BoundedFanOut.DefaultWidth"/>) overlapped waves
    /// and yields the snapshots strictly in input order.
    /// </para>
    /// <para>
    /// The snapshots are folded together and stored once, when the last one is
    /// there. A store for each made the children of a bulk load wait for as many
    /// stores in a row as the node has children (epic #7131). A read that faults leaves
    /// the table as it was, and the caller's retry asks all children again.
    /// </para>
    /// </summary>
    private async Task SeedChildrenAsync(IReadOnlyList<GrainId> childIds, bool childrenAreLeaves)
    {
        if (childIds.Count == 1)
        {
            // Single child: nothing to overlap, so stay on the direct path and
            // pay no read-ahead window allocation.
            await SeedChildParentAsync(childIds[0], childrenAreLeaves);
            return;
        }

        var snapshots = new List<ChildDigestSnapshot>(childIds.Count);
        await foreach (var snapshot in BoundedFanOut.ReadAheadAsync(
            childIds,
            BoundedFanOut.DefaultWidth,
            id => SeedChildParentReadAsync(id, childrenAreLeaves)))
        {
            snapshots.Add(snapshot);
        }

        var isStoreOwed = false;
        for (var i = 0; i < snapshots.Count; i++)
            isStoreOwed |= FoldChildSnapshot(childIds[i], snapshots[i]);
        if (isStoreOwed)
            await StoreFoldedChildSnapshotsAsync();
    }

    /// <summary>
    /// Sets <paramref name="childId"/>'s persisted parent slot to this
    /// node's identity so the child publishes its
    /// <see cref="ChildDigestSnapshot"/> upward on the next
    /// digest-changing mutation. Dispatches to <c>IBPlusLeafGrain</c>
    /// or <c>IBPlusInternalGrain</c> based on <paramref name="childIsLeaf"/>.
    /// Idempotent (mirrors the per-grain <c>SetParentAsync</c> contract).
    /// <para>
    /// After persisting the parent slot, this method pulls the child's
    /// current <see cref="ChildDigestSnapshot"/> and folds it into this
    /// node's subtree aggregates via <see cref="ApplyChildSnapshotAsync"/>.
    /// The pull-then-fold shape avoids a reentrant callback into this
    /// non-reentrant internal grain that would otherwise deadlock when
    /// the child's <c>SetParentAsync</c> publishes back into our
    /// still-running mutation frame.
    /// </para>
    /// </summary>
    private async Task SeedChildParentAsync(GrainId childId, bool childIsLeaf)
    {
        var snapshot = await SeedChildParentReadAsync(childId, childIsLeaf);
        await ApplyChildSnapshotAsync(childId, snapshot);
    }

    /// <summary>
    /// The child-facing half of <see cref="SeedChildParentAsync"/>: persists this
    /// node's identity into <paramref name="childId"/>'s parent slot and pulls the
    /// child's current <see cref="ChildDigestSnapshot"/> back. Touches only the
    /// child grain, so calls for distinct children are mutually independent and
    /// safe to overlap; the caller folds the returned snapshot into this node's
    /// state separately, and in order.
    /// </summary>
    private async Task<ChildDigestSnapshot> SeedChildParentReadAsync(GrainId childId, bool childIsLeaf)
    {
        var myId = context.GrainId;
        if (childIsLeaf)
        {
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(childId);
            return await leaf.SetParentAndGetChildDigestSnapshotAsync(myId);
        }

        var inner = grainFactory.GetGrain<IBPlusInternalGrain>(childId);
        return await inner.SetParentAndGetChildDigestSnapshotAsync(myId);
    }

    public Task<(GrainId ChildId, bool ChildrenAreLeaves)> RouteWithMetadataAsync(string key) =>
        Task.FromResult((state.State.Route(key), state.State.ChildrenAreLeaves));

    public Task<RoutingTableSnapshot> GetRoutingTableAsync()
    {
        var children = state.State.Children;
        var seps = new string?[children.Count];
        var ids = new GrainId[children.Count];
        for (int i = 0; i < children.Count; i++)
        {
            seps[i] = children[i].SeparatorKey;
            ids[i] = children[i].ChildId;
        }
        return Task.FromResult(new RoutingTableSnapshot
        {
            SeparatorKeys = seps,
            ChildIds = ids,
            ChildrenAreLeaves = state.State.ChildrenAreLeaves,

            // #5876, V1-V2: SplitAsync sets SplitKey and trims Children in one synchronous
            // step, so a snapshot carries a bound consistent with its children.
            HighKeyExclusive = state.State.SplitKey,
        });
    }

    public Task<GrainId> GetLeftmostChildAsync() =>
        Task.FromResult(state.State.Children[0].ChildId);

    public Task<(GrainId ChildId, bool ChildrenAreLeaves)> GetLeftmostChildWithMetadataAsync() =>
        Task.FromResult((state.State.Children[0].ChildId, state.State.ChildrenAreLeaves));

    public Task<(GrainId ChildId, bool ChildrenAreLeaves)> GetRightmostChildWithMetadataAsync() =>
        Task.FromResult((state.State.Children[^1].ChildId, state.State.ChildrenAreLeaves));

    public Task<bool> AreChildrenLeavesAsync() =>
        Task.FromResult(state.State.ChildrenAreLeaves);

    public async Task<SplitResult?> AcceptSplitAsync(string promotedKey, GrainId newChild)
    {
        // U9p step 8c-c-iv-c2-vi: the interface is marked
        // [AlwaysInterleave] so concurrent overflow propagations from
        // different leaves do not queue on the activation turn. The
        // body itself is non-reentrant - it mutates state.State and
        // persists - so the per-activation _splitGate serialises every
        // execution. The gate's contention is bounded by the number of
        // concurrent overflows targeting THIS internal node (typically
        // 1-2 in flight under steady load); the surrounding interleave
        // lets all read traffic (Route*, GetRoutingTable*) overlap.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        SplitResult? result;
        try
        {
            result = await AcceptSplitCoreAsync(promotedKey, newChild);
        }
        finally
        {
            await ReleaseSplitGateAsync();
        }

        // Digest publish outside the gate and failure-contained (issue #3523):
        // the split is durable, and a publish fault here used to discard the
        // SplitResult, leaving its new sibling unlinked.
        await FlushUpwardPublishContainedAsync(nameof(AcceptSplitAsync));
        return result;
    }

    /// <summary>
    /// True while a division of this internal node has published durable intent
    /// but has not yet completed (issue #3265).
    /// </summary>
    /// <remarks>
    /// <b>Do not simplify this back to <c>SplitState == SplitInProgress</c>.</b>
    /// <see cref="Primitives.SplitState"/> is a monotone max lattice, so a node
    /// that has completed one division reads <c>SplitComplete</c> for the rest
    /// of its life and the <c>Merge(SplitInProgress)</c> opening every later
    /// division cannot move it back. The equality test therefore answers "no
    /// split was interrupted" for precisely the long-lived, repeatedly dividing
    /// nodes where an interrupted division is most likely. The next overflow
    /// then falls through to a fresh <c>SplitAsync</c>, which mints a new node
    /// identity from <c>Guid.NewGuid()</c> and abandons the previous one -
    /// created, persisted, and holding a separator nothing will ever deliver.
    /// <see cref="InternalNodeState.SplitRightChildren"/> is assigned beside the
    /// intent and cleared only on completion, so it is non-null exactly while a
    /// division is outstanding. This is the internal-node twin of
    /// <c>BPlusLeafGrain.HasInterruptedSplit</c>; the leaf case is the one whose
    /// damage was measured, because an abandoned leaf also carries a WAL
    /// materialiser pin that then freezes the shard's trim floor for good.
    /// </remarks>
    private bool HasInterruptedSplit
        => state.State.SplitState == Primitives.SplitState.SplitInProgress
            || state.State.SplitRightChildren is not null;

    private bool LeadsToFirstChild(string key) =>
        state.State.Children.Count == 1 || string.CompareOrdinal(key, state.State.Children[1].SeparatorKey) < 0;

    private async Task<SplitResult?> AcceptSplitCoreAsync(string promotedKey, GrainId newChild)
    {
        SplitResult? pendingRecovery = null;

        // Recovery: if a previous split was interrupted, complete it first.
        if (HasInterruptedSplit)
        {
            // Snapshot the recovery-mutated fields BEFORE CompleteSplitAsync
            // runs so that a failing WriteStateAsync below can revert the
            // activation to the pre-recovery state. Without this revert, the
            // recovery branch guard above (state.State.SplitState ==
            // SplitInProgress) would short-circuit every retry from this
            // activation - in-memory SplitState would be SplitComplete and
            // SplitRightChildren would be null, so the caller never
            // receives the prior split's pending SplitResult and the
            // structural promotion chain is silently dropped until the
            // activation is recycled. This is the Class B
            // "persisted / in-memory divergence on write failure"
            // anti-pattern, made high-priority by the guard short-circuit.
            var splitStateSnapshot = state.State.SplitState;
            var splitRightChildrenSnapshot = state.State.SplitRightChildren;

            pendingRecovery = await CompleteSplitAsync();
            try
            {
                TracePersist("AcceptSplitCoreAsync.recovery");
                await TopologySeedPersist.WriteRecoveringLandedConflictAsync(state, ResolveLogger(), context);
            }
            catch
            {
                state.State.SplitState = splitStateSnapshot;
                state.State.SplitRightChildren = splitRightChildrenSnapshot;
                throw;
            }

            // Route the caller's promotion to the correct node after recovery.
            if (string.Compare(promotedKey, state.State.SplitKey!, StringComparison.Ordinal) >= 0)
            {
                // The promotion belongs to the new sibling - forward it there.
                // The sibling can divide on accepting it, and that division is
                // as real as this node's own: returning only pendingRecovery
                // used to discard it, leaving the sibling's new node created,
                // persisted, and routed to by nothing (issue #3523).
                var sibling = grainFactory.GetGrain<IBPlusInternalGrain>(state.State.SplitSiblingId!.Value);
                var forwarded = await sibling.AcceptSplitAsync(promotedKey, newChild);
                return SplitResult.Combine(pendingRecovery, forwarded);
            }
            // Otherwise fall through to insert the promotion in THIS node.
        }

        // #6166: this node divided, and the division is durable - its intent was persisted
        // - but the write completing it may have landed while reporting a conflict this
        // node could not adopt. Its caller then never received the division, and the row,
        // reading complete, replays no recovery, so the new sibling holding the right half
        // stays unlinked and every key under it unreachable. Two deliveries reveal it, and
        // each hands the division back; linking is idempotent, so a caller that did link
        // it links nothing new.
        if (pendingRecovery is null
            && state.State.SplitSiblingId is { } splitSibling
            && state.State.SplitKey is { } splitKey)
        {
            var division = new SplitResult
            {
                PromotedKey = splitKey,
                NewSiblingId = splitSibling,
                ChildIsLeaf = false,
            };

            // A promotion at or above the bound belongs to the sibling, which a caller routes
            // here only while it is unlinked. Inserting it here would put it below the key it
            // sorts after, and could divide this node again and so lose the record below; the
            // sibling accepts it, as the recovery branch above forwards it.
            if (string.Compare(promotedKey, splitKey, StringComparison.Ordinal) >= 0)
            {
                var sibling = grainFactory.GetGrain<IBPlusInternalGrain>(splitSibling);
                return SplitResult.Combine(division, await sibling.AcceptSplitAsync(promotedKey, newChild));
            }

            // A redelivery of the promotion that caused the division, which stayed on this side.
            if (state.State.SplitTriggerChildId == newChild)
            {
                return division;
            }
        }

        // Idempotency check: if this separator+child pair already exists, this is a
        // duplicate delivery (e.g. crash recovery re-emit). Skip the insert. The first child is kept
        // without a key, so it is known by the key leading to it (issue #7127): a child that a
        // division has made the first one of this node would otherwise be entered again.
        for (int i = 0; i < state.State.Children.Count; i++)
        {
            if (state.State.Children[i].ChildId == newChild
                && (state.State.Children[i].SeparatorKey == promotedKey || (i == 0 && LeadsToFirstChild(promotedKey))))
            {
                await ReseedRedeliveredChildAsync(newChild);
                return pendingRecovery;
            }
        }

        // #6944: an insert that does not divide this node folds the new child's digest
        // into the same write as the link. A division keeps today's order: it decides
        // which node owns the new child. The gate is held, so the count cannot change
        // between this decision and the insert.
        var overflows = state.State.Children.Count + 1 > (await GetOptionsAsync()).MaxInternalChildren;
        var pulled = overflows
            ? null
            : await TryPullNewChildDigestAsync(newChild, state.State.ChildrenAreLeaves);

        // Snapshot mutated fields BEFORE any in-memory change so that a
        // failing WriteStateAsync below can revert the activation to the
        // state every peer (and any future reactivation) observes from
        // storage. Without this revert, a transient storage failure leaves
        // this activation routing as though the split landed while every
        // peer routes against the unmodified topology - the Class B
        // "persisted / in-memory divergence on write failure" anti-pattern.
        var clockSnapshot = state.State.Clock;
        var childrenSnapshot = new List<ChildEntry>(state.State.Children);

        state.State.Clock = HybridLogicalClock.Tick(state.State.Clock);

        // Insert the new child at the correct sorted position.
        var entry = new ChildEntry { SeparatorKey = promotedKey, ChildId = newChild };
        int insertIndex = 1; // skip the leftmost null-separator child
        for (; insertIndex < state.State.Children.Count; insertIndex++)
        {
            if (string.Compare(promotedKey, state.State.Children[insertIndex].SeparatorKey, StringComparison.Ordinal) < 0)
                break;
        }
        state.State.Children.Insert(insertIndex, entry);

        SplitResult? splitResult = null;
        var splitRan = false;
        ChildDigestSnapshot? displacedDigest = state.State.ChildDigests.TryGetValue(newChild, out var displaced)
            ? displaced
            : null;
        if (pulled is { } snapshot)
        {
            state.State.ChildDigests[newChild] = snapshot;
            RecomputeSubtreeAggregatesFromChildDigests();
        }

        if (overflows)
        {
            // Persisted with the division's intent, so a redelivery of this promotion can
            // be handed the division back (#6166).
            state.State.SplitTriggerChildId = newChild;
            splitResult = await SplitAsync();
            splitRan = true;
        }

        try
        {
            TracePersist("AcceptSplitCoreAsync.main");
            await TopologySeedPersist.WriteRecoveringLandedConflictAsync(state, ResolveLogger(), context);
        }
        catch
        {
            // Only revert the AcceptSplitAsync-local Clock/Children mutations
            // when SplitAsync did NOT run. When SplitAsync did run, its own
            // WriteStateAsync (BPlusInternalGrain.SplitAsync line ~179) has
            // already persisted Clock and Children at the post-mutation
            // values; rewinding them here would introduce a fresh divergence
            // (in-memory < persisted) and break the SplitInProgress recovery
            // branch which expects the post-SplitAsync state to match. The
            // Split-branch recovery is already covered by that path - on the
            // next activation, persisted SplitState=SplitInProgress drives
            // CompleteSplitAsync (idempotent) and the in-memory mutations
            // CompleteSplitAsync made (SplitState=SplitComplete,
            // SplitRightChildren=null) are reproduced.
            if (!splitRan)
            {
                state.State.Clock = clockSnapshot;
                state.State.Children = childrenSnapshot;
                if (pulled is not null)
                {
                    RestoreChildDigest(newChild, displacedDigest);
                }
            }
            throw;
        }

        if (pulled is not null)
        {
            MarkUpwardPublishPending();
        }

        // The new child has just been grafted under this node, so its
        // parent slot must point at us - but only if we still own it.
        // When the insert above pushed our child count over the limit,
        // SplitAsync ran and may have handed newChild to the new sibling
        // as part of the moved right half. In that case the sibling's
        // CompleteSplitAsync re-parents newChild to itself; seeding it
        // back to us here would corrupt the moved child's parent pointer
        // so it keeps publishing its digest to this donor (which no
        // longer owns it) forever, and the donor's ownership guard
        // rejects every such publish - permanently under-counting the
        // moved child in the chained fold. Only seed when we are still
        // the owner. Idempotent - if the child was already pointing here
        // (e.g. crash recovery), this is a no-op aside from a refresher
        // publish.
        //
        // This is what makes the digest fresh, whether or not the pull above ran
        // (#6944): a write the child took after that pull was published to a node that
        // did not own it yet, so it was dropped, and only this read sees it. A digest
        // the pull already stored costs no second write.
        if (OwnsChild(newChild))
        {
            await SeedChildParentAsync(newChild, state.State.ChildrenAreLeaves);
            _lastSeededLink = newChild;
        }

        // Both divisions are owed to the parent when a recovery completed an
        // interrupted split and this insert then overflowed again. Returning
        // `pendingRecovery ?? splitResult` kept the first and silently dropped
        // the second (issue #3523).
        return SplitResult.Combine(pendingRecovery, splitResult);
    }

    /// <summary>
    /// How long a link waits for the new child's digest before it goes on without it
    /// (#6944). The gate is held meanwhile, so this stays far below
    /// <see cref="LatticeOptions.DigestPublishTimeout"/>, which also bounds it.
    /// </summary>
    internal static readonly TimeSpan NewChildDigestPullTimeout = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The child this activation last linked and seeded. A redelivery of the same link
    /// owes it nothing; one this activation did not seed may follow a crash between the
    /// link's write and its seed.
    /// </summary>
    private GrainId? _lastSeededLink;

    private async ValueTask<TimeSpan> NewChildDigestPullBoundAsync()
    {
        var publishTimeout = (await GetOptionsAsync()).DigestPublishTimeout;
        return publishTimeout > TimeSpan.Zero && publishTimeout < NewChildDigestPullTimeout
            ? publishTimeout
            : NewChildDigestPullTimeout;
    }

    /// <summary>
    /// Reads the digest of a child about to be linked, so the link and the digest can be
    /// persisted together (#6944). Best effort: a child that faults or does not answer in
    /// time yields <see langword="null"/>, and the link goes on without it. The call goes
    /// downward, interleaves with any turn on the child and takes no gate there, so it
    /// cannot close a cycle with one (#3523).
    /// </summary>
    private async Task<ChildDigestSnapshot?> TryPullNewChildDigestAsync(GrainId childId, bool childIsLeaf)
    {
        var bound = await NewChildDigestPullBoundAsync();
        try
        {
            var pull = childIsLeaf
                ? grainFactory.GetGrain<IBPlusLeafGrain>(childId).GetChildDigestSnapshotAsync()
                : grainFactory.GetGrain<IBPlusInternalGrain>(childId).GetChildDigestSnapshotAsync();
            pull.Ignore();
            return await pull.WaitAsync(bound);
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogDebug(
                ex,
                "Internal node {GrainId} of tree {TreeId}: could not read the digest of new child {ChildId} before linking it; the link goes on and its seed reads it.",
                context.GrainId, state.State.TreeId ?? "<unknown>", childId);
            return null;
        }
    }

    /// <summary>
    /// Seeds a child whose link is already durable, for a redelivered link this
    /// activation never seeded (#6944): an activation lost between the link's write and
    /// its seed would otherwise leave the child's parent slot unset, or its digest stale
    /// until its next write. Contained and bounded, because the link itself is complete
    /// and must not be made to wait on the child (#4775).
    /// </summary>
    private async Task ReseedRedeliveredChildAsync(GrainId childId)
    {
        if (_lastSeededLink == childId)
        {
            return;
        }

        var bound = await NewChildDigestPullBoundAsync();
        try
        {
            var seed = SeedChildParentReadAsync(childId, state.State.ChildrenAreLeaves);
            seed.Ignore();
            await ApplyChildSnapshotAsync(childId, await seed.WaitAsync(bound));
            _lastSeededLink = childId;
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogDebug(
                ex,
                "Internal node {GrainId} of tree {TreeId}: could not seed redelivered child {ChildId}; its next digest publish converges it.",
                context.GrainId, state.State.TreeId ?? "<unknown>", childId);
        }
    }

    public async Task SetTreeIdAsync(string treeId)
    {
        if (state.State.TreeId is not null) return;
        _metricTreeId = await optionsResolver.ResolveMetricTreeIdAsync(treeId);

        // Snapshot the pre-mutation TreeId. The idempotency guard above
        // means a failing WriteStateAsync that leaks the mutated TreeId in
        // memory would short-circuit every retry from the same activation,
        // permanently diverging in-memory from storage - the Class B
        // "persisted / in-memory divergence on write failure" anti-pattern.
        var treeIdSnapshot = state.State.TreeId;
        state.State.TreeId = treeId;

        try
        {
            TracePersist(nameof(SetTreeIdAsync));
            await TopologySeedPersist.WriteAdoptingBenignFirstCreateRaceAsync(state, ResolveLogger(), context);
        }
        catch
        {
            state.State.TreeId = treeIdSnapshot;
            throw;
        }
    }

    public Task<string?> GetTreeIdAsync() => Task.FromResult(state.State.TreeId);

    private async Task<SplitResult> SplitAsync()
    {
        // Phase 1: Persist the split intent before any cross-grain calls.
        int mid = state.State.Children.Count / 2;
        var promotedKey = state.State.Children[mid].SeparatorKey!;

        // Right half becomes a new internal node.
        var rightChildren = state.State.Children.GetRange(mid, state.State.Children.Count - mid);
        // The first entry in the right node becomes the new leftmost (null separator).
        rightChildren[0] = new ChildEntry { SeparatorKey = null, ChildId = rightChildren[0].ChildId };

        state.State.SplitState = state.State.SplitState.Merge(Primitives.SplitState.SplitInProgress);
        state.State.SplitKey = promotedKey;
        state.State.SplitSiblingId = grainFactory.GetGrain<IBPlusInternalGrain>(Guid.NewGuid()).GetGrainId();
        state.State.SplitRightChildren = rightChildren;

        // Trim our children to the left half.
        state.State.Children.RemoveRange(mid, state.State.Children.Count - mid);

        // Prune the per-child digest rows for the children we just handed
        // to the new sibling, then re-derive our subtree aggregates from
        // the retained rows. Without this, the donor keeps summing the
        // moved children's EntryCount / hash contributions into its own
        // SubtreeProjectionHash and SubtreeEntryCount while the new
        // sibling also counts them - double-counting the moved subtree
        // across the chained fold. ChildDigests is the single source of
        // truth for the aggregate, so dropping the rows and recomputing
        // is sufficient and is folded into the split-intent persist
        // below. The new sibling rebuilds its own rows via
        // SeedChildParentAsync as each moved child is grafted in
        // CompleteSplitAsync.
        PruneMovedChildDigests(rightChildren.Select(c => c.ChildId));

        TracePersist(nameof(SplitAsync));
        await TopologySeedPersist.WriteRecoveringLandedConflictAsync(state, ResolveLogger(), context);

        // Republish our now-reduced subtree digest to the parent so it
        // refreshes its stored snapshot for us. The prune above recomputed
        // our local aggregate, but the parent still holds the pre-split
        // (inflated) snapshot; without this push the parent permanently
        // sums our old count plus the new sibling's count when the sibling
        // is grafted, double-counting the moved subtree one level up. When
        // we are the root (no parent), the shard root rebuilds the digest
        // chain from the promoted SplitResult, so there is nothing to push.
        // Deferred to after the gate is released (issue #3523); AcceptSplitAsync
        // flushes it before returning this result to the caller.
        MarkUpwardPublishPending();

        // Phase 2: Execute cross-grain operations using the persisted identity.
        return await CompleteSplitAsync();
    }

    /// <summary>
    /// Completes (or resumes) a split whose intent has already been persisted.
    /// Safe to call multiple times - <see cref="IBPlusInternalGrain.InitializeAsync"/>
    /// overwrites the new sibling's state, and <see cref="IBPlusInternalGrain.AcceptSplitAsync"/>
    /// has its own idempotency guard.
    /// </summary>
    private async Task<SplitResult> CompleteSplitAsync()
    {
        var promotedKey = state.State.SplitKey!;
        var siblingId = state.State.SplitSiblingId!.Value;
        var rightChildren = state.State.SplitRightChildren!;

        var newInternal = grainFactory.GetGrain<IBPlusInternalGrain>(siblingId);
        if (rightChildren.Count >= 2)
        {
            // Seed the sibling with its whole right half in one call: one gate
            // acquire and one persist, with the child parent-seeds overlapped,
            // instead of an initialise plus one AcceptSplitAsync round trip
            // (each with its own persist) per remaining child. The right half is
            // already sorted with a null leftmost separator and is at most half
            // of this node's children, so it can never overflow the sibling.
            // Re-running this after a crash overwrites the sibling's state, as
            // the two-child initialise it replaces did.
            var separators = new List<string?>(rightChildren.Count);
            var childIds = new List<GrainId>(rightChildren.Count);
            for (int i = 0; i < rightChildren.Count; i++)
            {
                separators.Add(rightChildren[i].SeparatorKey);
                childIds.Add(rightChildren[i].ChildId);
            }

            await newInternal.InitializeWithChildrenForTreeAsync(
                state.State.TreeId!, separators, childIds, state.State.ChildrenAreLeaves);
        }
        else
        {
            await newInternal.SetTreeIdAsync(state.State.TreeId!);
        }

        state.State.SplitState = state.State.SplitState.Merge(Primitives.SplitState.SplitComplete);
        state.State.SplitRightChildren = null;

        return new SplitResult
        {
            PromotedKey = promotedKey,
            NewSiblingId = siblingId,
            ChildIsLeaf = false,
        };
    }

    public Task<List<GrainId>> GetChildIdsAsync() =>
        Task.FromResult(state.State.Children.Select(c => c.ChildId).ToList());

    public async Task ClearGrainStateAsync()
    {
        await state.ClearStateAsync();
        context.Deactivate(new DeactivationReason(DeactivationReasonCode.ApplicationRequested, "Tree purged"));
    }
}
