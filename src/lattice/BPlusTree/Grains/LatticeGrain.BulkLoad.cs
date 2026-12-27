using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Configuration;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Bulk-load, tree deletion, recovery, and purge operations.
/// </summary>
internal sealed partial class LatticeGrain
{
    public async Task BulkLoadAsync(IReadOnlyList<KeyValuePair<string, byte[]>> entries, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(entries);
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.BulkLoad, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        IReadOnlyList<KeyValuePair<string, byte[]>> effectiveEntries = entries;
        if (WriteInterceptionActive)
        {
            var list = entries as List<KeyValuePair<string, byte[]>>
                ?? new List<KeyValuePair<string, byte[]>>(entries);
            effectiveEntries = await InterceptEntriesAsync(
                LatticeOperation.BulkLoad, list, atomic: false, cancellationToken);
        }
        // Forced, once per call (#4206): a shard root's bulk-load path checks no slot
        // ownership, so a map cached before a reshard would graft keys onto a shard
        // the live map no longer routes them to, and a cached alias onto a retired
        // physical tree; nothing on this path would ever invalidate either.
        var (physicalTreeId, shardMap) = await GetRoutingAsync(forceRefresh: true, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        var physicalShards = shardMap.GetPhysicalShardIndices();
        var operationId = Guid.NewGuid().ToString("N");

        var shardBuckets = new Dictionary<int, List<KeyValuePair<string, byte[]>>>(physicalShards.Count);
        foreach (var idx in physicalShards)
            shardBuckets[idx] = [];

        foreach (var entry in effectiveEntries)
        {
            var idx = shardMap.Resolve(entry.Key);
            shardBuckets[idx].Add(entry);
        }

        // Fan out to *every* physical shard, including those whose bucket
        // is empty. Each shard's own emptiness guard inside
        // `ShardRootGrain.BulkLoadAsync` fires before the empty-list
        // short-circuit, so a shard that already contains data on this
        // tree (from a prior `SetAsync` or earlier bulk load) rejects the
        // call with `InvalidOperationException`. Skipping empty buckets
        // would silently miss the case where pre-existing data lives on
        // a shard that the current batch's keys do not partition into.
        // Per the contract on `ILattice.BulkLoadAsync`, "Throws
        // InvalidOperationException if any shard already contains data".
        //
        // Per-shard buckets are sorted up-front. Each shard's RPC is
        // wrapped in its own ShardActivationRetry envelope so a single
        // shard's seed-timeout only retries that shard, not every
        // sibling. The shard-side `operationId` deduplication keeps the
        // per-shard retry idempotent.
        foreach (var (_, bucket) in shardBuckets)
        {
            if (bucket.Count > 0)
                bucket.Sort((a, b) => string.Compare(a.Key, b.Key, StringComparison.Ordinal));
        }

        var tasks = new List<Task>(shardBuckets.Count);
        foreach (var (shardIdx, bucket) in shardBuckets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIdx}");
            var capturedShardIdx = shardIdx;
            var capturedBucket = bucket;
            tasks.Add(ShardActivationRetry.RunAsync(
                () => shard.BulkLoadAsync(BulkPartId.For(operationId, capturedShardIdx, capturedBucket), capturedBucket),
                cancellationToken));
        }

        await Task.WhenAll(tasks);
    }

    public async Task<int> BulkAppendChunkAsync(
        string operationId,
        IReadOnlyList<KeyValuePair<string, byte[]>> sortedEntries,
        CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentException.ThrowIfNullOrEmpty(operationId);
        ArgumentNullException.ThrowIfNull(sortedEntries);
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.BulkLoad, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);

        if (sortedEntries.Count == 0)
            return 0;

        IReadOnlyList<KeyValuePair<string, byte[]>> effectiveEntries = sortedEntries;
        if (WriteInterceptionActive)
        {
            var list = sortedEntries as List<KeyValuePair<string, byte[]>>
                ?? new List<KeyValuePair<string, byte[]>>(sortedEntries);
            effectiveEntries = await InterceptEntriesAsync(
                LatticeOperation.BulkLoad, list, atomic: false, cancellationToken);
        }

        if (effectiveEntries.Count == 0)
            return 0;

        // Forced, once per chunk call rather than per entry (#4206), for the reason
        // BulkLoadAsync gives: the shard-side graft checks no slot ownership.
        var (physicalTreeId, shardMap) = await GetRoutingAsync(forceRefresh: true, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();

        // Partition this chunk across physical shards. Only shards that actually
        // receive an entry are grafted, so a sparse (post-split) map costs
        // nothing for the shards this chunk does not touch.
        //
        // The grouping key is a physical shard index, so the shared dense
        // fan-out helper indexes buckets by that index directly instead of
        // hashing it once per entry, and gives each bucket a shard-fair
        // capacity rather than growing it from empty.
        var physicalShards = shardMap.GetPhysicalShardIndices();
        var shardBuckets = ShardFanout.BucketEntries(
            effectiveEntries,
            shardMap,
            physicalShards,
            ShardFanout.BucketCapacity(effectiveEntries.Count, physicalShards.Count));

        // Each shard's graft is idempotent under the deterministic per-shard
        // operation id of BulkPartId: re-driving the same chunk
        // reissues the same ids, which the shard's LastCompletedBulkOperationId
        // dedup short-circuits. Each shard's RPC is wrapped in its own
        // ShardActivationRetry envelope so a single shard's seed timeout retries
        // only that shard, not its siblings.
        var tasks = new List<Task>(shardBuckets.Count);
        foreach (var (shardIdx, bucket) in shardBuckets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            bucket.Sort(static (a, b) => string.Compare(a.Key, b.Key, StringComparison.Ordinal));
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIdx}");
            var capturedShardIdx = shardIdx;
            var capturedBucket = bucket;
            tasks.Add(ShardActivationRetry.RunAsync(
                () => shard.BulkAppendAsync(BulkPartId.For(operationId, capturedShardIdx, capturedBucket), capturedBucket),
                cancellationToken));
        }

        await Task.WhenAll(tasks);
        return effectiveEntries.Count;
    }

    public async Task DeleteTreeAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedView();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.TreeLifecycle, cancellationToken);
        await ThrowIfSourceOfMaterialisedViewAsync(cancellationToken);
        var deletion = grainFactory.GetGrain<ITreeDeletionGrain>(TreeId);
        await ShardActivationRetry.RunAsync(
            () => deletion.DeleteTreeAsync(),
            cancellationToken);

        // The tree's catalogue row is gone, so drop the sticky registration memo
        // this activation may be holding: without the reset a delete arriving on
        // the same activation would route into the shard roots and re-provision
        // the tree that was just retired.
        InvalidateRegistrationMemo();
    }

    /// <summary>
    /// Rejects deleting this tree while it is the source of one or more
    /// materialised views. A view derives its contents from its source tree's
    /// write-ahead log; deleting the source out from under a live view would
    /// freeze the view at stale state, leak the maintainer's source-WAL cursor
    /// pin, and fault any later view rebuild. The dependent view(s) must be torn
    /// down first via <c>ILatticeViewFactory.DeleteAsync</c>. The guard is an
    /// optional service registered only by <c>AddLatticeViews</c>, so a host
    /// without materialised views resolves nothing and is unaffected.
    /// </summary>
    private async Task ThrowIfSourceOfMaterialisedViewAsync(CancellationToken cancellationToken)
    {
        var guard = services.GetService<IViewSourceGuard>();
        if (guard is null)
        {
            return;
        }

        var dependents = await guard.FindDependentViewsAsync(TreeId, cancellationToken);
        if (dependents.Count > 0)
        {
            throw new InvalidOperationException(
                $"Tree '{TreeId}' cannot be deleted because {dependents.Count} materialised view(s) derive from it: {string.Join(", ", dependents)}. Delete the dependent view(s) first via ILatticeViewFactory.DeleteAsync, then delete the source tree.");
        }
    }

    public async Task RecoverTreeAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedView();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.TreeLifecycle, cancellationToken);
        var deletion = grainFactory.GetGrain<ITreeDeletionGrain>(TreeId);

        // Accept, then poll (issue #6441), as PurgeTreeAsync does. Recovery walks
        // every shard twice, which a large tree cannot finish inside one grain
        // call; a synchronous walk that ran past the response timeout left the
        // caller's retry queued behind it with an unknown outcome. A recovery
        // already accepted is not re-accepted; anything else goes to
        // BeginRecoverAsync, which throws as before when the tree cannot be
        // recovered. A recovery that outlasts the budget is still running -
        // tree_deletion_status reports RecoverInProgress - so returning is not
        // a failure.
        var status = await deletion.GetDeletionStatusAsync();
        if (!status.RecoverInProgress)
        {
            await ShardActivationRetry.RunAsync(
                () => deletion.BeginRecoverAsync(),
                cancellationToken);
            status = await deletion.GetDeletionStatusAsync();
        }

        var deadline = Environment.TickCount64 + (long)PurgeWaitBudget.TotalMilliseconds;
        while (status.RecoverInProgress && Environment.TickCount64 < deadline)
        {
            await Task.Delay(PurgePollInterval, cancellationToken);
            status = await deletion.GetDeletionStatusAsync();
        }
    }

    public async Task PurgeTreeAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedView();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.TreeLifecycle, cancellationToken);
        var deletion = grainFactory.GetGrain<ITreeDeletionGrain>(TreeId);

        // Accept, then poll (issue 3941). The status read is interleaved, so a
        // retry while a purge walks its shards is answered at once instead of
        // queueing behind the walk; only a purge that has not been accepted yet
        // is handed to BeginPurgeAsync, which records it and returns while a
        // timer on the deletion grain walks the shards. This call then waits for
        // the walk within a budget kept inside the caller's response timeout. A
        // purge that outlasts the budget is still accepted and still running -
        // tree_deletion_status reports it - so returning is not a failure, and a
        // retry after it completed reports that success rather than throwing.
        var status = await deletion.GetDeletionStatusAsync();
        if (!status.PurgeComplete && !status.PurgeInProgress)
        {
            await ShardActivationRetry.RunAsync(
                () => deletion.BeginPurgeAsync(),
                cancellationToken);
            status = await deletion.GetDeletionStatusAsync();
        }

        var deadline = Environment.TickCount64 + (long)PurgeWaitBudget.TotalMilliseconds;
        while (!status.PurgeComplete && Environment.TickCount64 < deadline)
        {
            await Task.Delay(PurgePollInterval, cancellationToken);
            status = await deletion.GetDeletionStatusAsync();
        }

        InvalidateRegistrationMemo();

        // The purge stopped the tree's compaction reminder and autonomic loops.
        // Forget that this activation armed them, so a write that reuses the id
        // (issue #3940) arms them for the new tree instead of trusting a latch
        // set for the purged one (issue #4219).
        if (status.PurgeComplete)
        {
            _compactionEnsured = false;
            _monitorEnsured = false;
            _healingEnsured = false;
        }
    }

    /// <summary>
    /// How long <see cref="PurgeTreeAsync"/> waits for an accepted purge before
    /// returning with it still running: 15 s, or half the silo's response
    /// timeout when that is shorter, so the caller is answered rather than
    /// timed out.
    /// </summary>
    internal TimeSpan PurgeWaitBudget
    {
        get
        {
            var responseTimeout = services.GetService<IOptions<SiloMessagingOptions>>()?.Value.ResponseTimeout;
            var half = responseTimeout is { } t && t > TimeSpan.Zero ? t / 2 : MaxPurgeWaitBudget;
            return half < MaxPurgeWaitBudget ? half : MaxPurgeWaitBudget;
        }
    }

    /// <summary>The longest <see cref="PurgeWaitBudget"/> can be.</summary>
    internal static readonly TimeSpan MaxPurgeWaitBudget = TimeSpan.FromSeconds(15);

    private static readonly TimeSpan PurgePollInterval = TimeSpan.FromMilliseconds(100);

    public async Task ResizeAsync(int newMaxLeafKeys, int newMaxInternalChildren, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedView();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.TreeLifecycle, cancellationToken);
        var resize = grainFactory.GetGrain<ITreeResizeGrain>(TreeId);
        await ShardActivationRetry.RunAsync(
            () => resize.ResizeAsync(newMaxLeafKeys, newMaxInternalChildren),
            cancellationToken);
    }

    public async Task UndoResizeAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedView();
        cancellationToken.ThrowIfCancellationRequested();

        // The budget runs from entry, not from acceptance: the caller's response
        // timeout covers the whole call, so a slow accept (it registers the
        // coordinator's keepalive reminder) must shorten the wait rather than
        // add to it, and each poll is bounded by what is left (issue 6769).
        var deadline = Environment.TickCount64 + (long)ResizeUndoWaitBudget.TotalMilliseconds;
        await EnforceWholeTreeAsync(LatticeOperation.TreeLifecycle, cancellationToken);
        var resize = grainFactory.GetGrain<ITreeResizeGrain>(TreeId);

        // Accept, then poll (issue 3923). RequestUndoAsync is interleaved, so it is
        // admitted even while a resize phase holds the coordinator's turn; the
        // unwind itself runs on the coordinator's phase loop, and this worker only
        // waits for it within a budget that stays inside the caller's response
        // timeout. An unwind that outlasts the budget is still accepted and still
        // unwinding - the status surface reports it - so returning is not a
        // failure, and a retry is acknowledged rather than refused.
        var operationId = await ShardActivationRetry.RunAsync(
            () => resize.RequestUndoAsync(),
            cancellationToken);

        while (true)
        {
            var remaining = deadline - Environment.TickCount64;
            if (remaining <= 0) return;

            ResizeUndoProgress progress;
            try
            {
                progress = await resize.GetUndoProgressAsync()
                    .WaitAsync(TimeSpan.FromMilliseconds(remaining), cancellationToken);
            }
            catch (TimeoutException)
            {
                return;
            }

            if (!progress.Pending)
            {
                if (string.Equals(progress.FailedOperationId, operationId, StringComparison.Ordinal))
                    throw new InvalidOperationException(progress.FailureMessage);
                return;
            }

            remaining = deadline - Environment.TickCount64;
            if (remaining <= 0) return;
            await Task.Delay(
                TimeSpan.FromMilliseconds(Math.Min(remaining, (long)ResizeUndoPollInterval.TotalMilliseconds)),
                cancellationToken);
        }
    }

    /// <summary>
    /// How long <see cref="UndoResizeAsync"/> waits for an accepted unwind before
    /// returning with it still in flight. Kept well inside Orleans' default 30 s
    /// response timeout, so the caller is answered rather than timed out.
    /// </summary>
    internal static readonly TimeSpan ResizeUndoWaitBudget = TimeSpan.FromSeconds(15);

    private static readonly TimeSpan ResizeUndoPollInterval = TimeSpan.FromMilliseconds(200);

    public async Task SnapshotAsync(string destinationTreeId, SnapshotMode mode,
        int? maxLeafKeys = null, int? maxInternalChildren = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destinationTreeId);
        ThrowIfSystemTree();
        ThrowIfProtectedView();
        ThrowIfReservedSnapshotDestination(destinationTreeId);
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.Admin, cancellationToken);

        // The destination is a second, independent authorization boundary, as the
        // source is for MergeAsync. The namespace guard above only refuses reserved
        // and foreign-tenant ids - and accepts an asserted active tenant that nothing
        // has yet validated - so the destination is put to the gate (tenant gate
        // included) before anything is registered or copied.
        await EnforceSnapshotDestinationAsync(destinationTreeId, cancellationToken);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        await ShardActivationRetry.RunAsync(
            () => snapshot.SnapshotAsync(destinationTreeId, mode, maxLeafKeys, maxInternalChildren),
            cancellationToken);
    }

    public async Task<bool> TreeExistsAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();

        // A direct, unqualified existence oracle: it previously performed no gate
        // call at all, so any caller able to address the grain could probe whether
        // an arbitrary tree id is registered - and, because a tenant tree id is a
        // caller-composable `t/{tenant}/{name}` string, enumerate the tenant roster
        // and each tenant's tree names by dictionary probing.
        //
        // Denial reports the tree as ABSENT rather than throwing: the security
        // posture guarantees a caller who cannot read a tree's source data cannot
        // distinguish "exists but I cannot read it" from "does not exist", and
        // every consumer of this verb already treats false as a clean not-found.
        // A partial (prefix) allow still reports existence - the caller may read
        // part of the tree, so its existence is not a secret from them.
        if (!await IsWholeTreeReadAllowedAsync(cancellationToken))
        {
            return false;
        }

        var registry = grainFactory.GetLatticeRegistry();
        return await registry.ExistsAsync(TreeId);
    }

    public async Task<IReadOnlyList<string>> GetAllTreeIdsAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();

        // Enumerating every tree id in the cluster is a whole-tree read of the
        // registry, so it is gated exactly as its siblings in this file are
        // (SnapshotAsync, SetPublishEventsEnabledAsync, SetHistoryRetentionAsync).
        // This call previously performed no gate call at all, so an in-cluster
        // client could enumerate the whole catalog - including every other
        // tenant's tree ids - with only the (tenant-conditional) filter below
        // between it and the registry.
        await EnforceWholeTreeAsync(LatticeOperation.Read, cancellationToken);

        var registry = grainFactory.GetLatticeRegistry();
        var treeIds = await registry.GetAllTreeIdsAsync();
        return FilterTreeIdsByActiveTenant(treeIds);
    }

    /// <summary>
    /// Prunes a tree-id enumeration to the trees the ambient active tenant may
    /// observe. When tenancy is off - no <see cref="ITenantEnumerationFilter"/>
    /// is registered, the registered filter is inactive, or no active tenant is
    /// stamped on <see cref="LatticeActiveTenantContext"/> - the original list is
    /// returned unchanged (same reference, zero allocation), so an enumeration is
    /// byte-for-byte identical to a non-tenant cluster. Only when a filter is
    /// active and a tenant is present does the seam allocate the filtered subset.
    /// </summary>
    private IReadOnlyList<string> FilterTreeIdsByActiveTenant(IReadOnlyList<string> treeIds)
    {
        var filter = services.GetService<ITenantEnumerationFilter>();
        if (filter is not { IsActive: true })
        {
            return treeIds;
        }

        if (LatticeActiveTenantContext.Current is not { } tenant)
        {
            return treeIds;
        }

        return filter.Filter(tenant, treeIds);
    }

    public async Task SetPublishEventsEnabledAsync(bool? enabled, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.Admin, cancellationToken);
        var registry = grainFactory.GetLatticeRegistry();
        await SetConfigurationRegisteringAsync(
            registry,
            nameof(SetPublishEventsEnabledAsync),
            r => r.SetPublishEventsAsync(TreeId, enabled));
        // Make sure this activation re-reads the registry next time it publishes
        // so the override takes effect immediately locally.
        _eventsGate.Invalidate();
        LatticeMetrics.ConfigChanged.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagConfig, "publish_events"),
            LatticeTenantLabel.ForTree(TreeId));
    }

    public async Task SetHistoryRetentionAsync(HistoryRetentionMode? mode, TimeSpan? window, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.Admin, cancellationToken);
        var registry = grainFactory.GetLatticeRegistry();
        await SetConfigurationRegisteringAsync(
            registry,
            nameof(SetHistoryRetentionAsync),
            r => r.SetHistoryRetentionAsync(TreeId, mode, window));
        LatticeMetrics.ConfigChanged.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagConfig, "history_retention"),
            LatticeTenantLabel.ForTree(TreeId));
    }

    /// <summary>
    /// Registers this tree before a configuration verb rewrites its registry
    /// row, because the registry's per-field mutators no longer create a missing
    /// row (issue #4230). Configuring a tree before its first write is a
    /// supported flow - the system-data initializers pin history retention on
    /// trees that hold nothing yet - so an id that was never registered is
    /// registered here, with its structural pins seeded, exactly as its first
    /// write would. A purged id is refused instead: a configuration change is not
    /// a write, and registering it would silently undo the purge (issue #4219).
    /// Runs outside any registry turn, so the extra registry hops cannot re-enter
    /// it.
    /// <para>
    /// The setter is tried first, because it already refuses a missing row with
    /// <see cref="LatticeTreeNotRegisteredException"/> before writing anything.
    /// A registered tree - the common case - therefore costs one registry call
    /// instead of an existence probe plus the setter. Only on that refusal is the
    /// purge checked, the id registered and the setter retried.
    /// </para>
    /// </summary>
    private async Task SetConfigurationRegisteringAsync(
        ILatticeRegistry registry, string operation, Func<ILatticeRegistry, Task> setter)
    {
        try
        {
            await setter(registry);
            return;
        }
        catch (LatticeTreeNotRegisteredException)
        {
        }

        if (await PurgedTreeRegistrationGuard.IsPurgedAsync(grainFactory, TreeId))
            throw new LatticeTreeNotRegisteredException(TreeId, operation);
        await registry.RegisterAsync(TreeId);
        await setter(registry);
    }

    public async Task<HistoryRetentionSettings> GetHistoryRetentionAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();

        // Reading the tree's retention policy is a whole-tree registry read that
        // both discloses configuration and answers existence (an unregistered tree
        // yields the documented defaults). It is gated exactly as its write-side
        // sibling SetHistoryRetentionAsync is, and as the external tree-admin
        // facade already gates the same read, but on Read rather than Admin: this
        // verb only observes.
        await EnforceWholeTreeAsync(LatticeOperation.Read, cancellationToken);

        var registry = grainFactory.GetLatticeRegistry();
        var entry = await registry.GetEntryAsync(TreeId);
        return new HistoryRetentionSettings
        {
            Mode = entry?.HistoryRetentionMode ?? HistoryRetentionMode.MetadataOnly,
            Window = entry?.HistoryRetentionWindowTicks is { } ticks
                ? TimeSpan.FromTicks(ticks)
                : TimeSpan.Zero,
        };
    }

    public async Task MergeAsync(string sourceTreeId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sourceTreeId);
        ThrowIfSystemTree();
        ThrowIfProtectedView();
        ThrowIfReservedMergeSource(sourceTreeId);
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.Admin, cancellationToken);

        // The caller-supplied source is a second, independent authorization
        // boundary. A merge drains every entry of `sourceTreeId` into this tree,
        // where it is then readable under *this* tree's own read policy, so
        // authorizing only the destination would let a caller holding Admin on a
        // tree it owns siphon any other tree in the cluster - the dogfooded
        // control-plane trees, or another tenant's data - into one it can read.
        // The source must be uniformly readable by the caller: a filtered
        // (partial-coverage) allow is refused rather than narrowed, because a
        // merge that silently copied only an authorized key subset would diverge
        // from the source without telling anyone. Mirrors the source-side guard
        // LatticeTreeAdmin.CreateViewAsync applies to a view's source tree.
        await EnforceSourceTreeReadAsync(sourceTreeId, cancellationToken);

        var merge = grainFactory.GetGrain<ITreeMergeGrain>(TreeId);
        await ShardActivationRetry.RunAsync(
            () => merge.MergeAsync(sourceTreeId),
            cancellationToken);
    }

    /// <summary>
    /// Rejects a user-origin merge whose <paramref name="sourceTreeId"/> names a
    /// tree in a reserved namespace: the internal <c>_lattice_</c> system
    /// namespace, the dogfooded <c>sys-</c> system-data namespace (authorization
    /// policy, membership, backup catalogs), or the structural <c>t/</c> tenant
    /// namespace. Those trees hold control-plane or cross-tenant state that a
    /// user-origin caller must never be able to bulk-copy into an ordinary tree
    /// governed by that tree's own read policy, and - unlike a plain read - a
    /// merge launders the contents past the namespace's protection. Suppressed
    /// under <see cref="LatticeAccessGateContext.EnterSystemOrigin"/> so
    /// first-party machinery that legitimately composes these ids is unaffected,
    /// exactly as <see cref="ThrowIfUserOriginSystemDataTree"/> is on the
    /// mutation surface.
    /// </summary>
    /// <param name="sourceTreeId">The caller-supplied merge source.</param>
    private static void ThrowIfReservedMergeSource(string sourceTreeId)
    {
        if (LatticeAccessGateContext.IsSystemOrigin)
        {
            return;
        }

        if (sourceTreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal)
            || sourceTreeId.StartsWith(LatticeConstants.SystemDataTreePrefix, StringComparison.Ordinal)
            || LatticeTenantTrees.IsTenantScoped(sourceTreeId))
        {
            throw new InvalidOperationException(
                $"Merge source tree ID '{sourceTreeId}' is reserved: a merge source may not name a tree in the " +
                $"internal '{LatticeConstants.SystemTreePrefix}' namespace, the '{LatticeConstants.SystemDataTreePrefix}' " +
                $"system-data namespace, or the '{LatticeTenantTrees.SegmentPrefix}' tenant namespace. Merging such a " +
                "tree would copy control-plane or cross-tenant state into a tree governed only by its own read policy.");
        }
    }

    /// <summary>
    /// Rejects a user-origin snapshot whose <paramref name="destinationTreeId"/>
    /// names a tree in a reserved namespace: the internal <c>_lattice_</c> system
    /// namespace, the dogfooded <c>sys-</c> system-data namespace (authorization
    /// policy, membership, backup catalogs), or a <c>t/</c> tenant namespace the
    /// ambient active tenant does not own. A snapshot <em>creates and registers</em>
    /// its destination and seeds it with the source tree's contents, so an
    /// unguarded destination lets a caller holding Admin on one ordinary tree it
    /// owns plant a fully-populated tree inside a control-plane or foreign-tenant
    /// namespace that is otherwise uncreatable from the public surface - squatting
    /// a lazily-created <c>sys-</c> control-plane id, or landing attacker-chosen
    /// content inside another tenant's namespace where the victim reads it as its
    /// own data. This is the destination-side mirror of
    /// <see cref="ThrowIfReservedMergeSource"/>, which guards a merge's
    /// caller-supplied second tree id on the read side.
    /// <para>
    /// Suppressed under <see cref="LatticeAccessGateContext.EnterSystemOrigin"/> so
    /// first-party machinery that legitimately composes these ids (tree resize's
    /// <c>{treeId}/resized/{operationId}</c> staging target, backup shadow
    /// cutover, schema remediation) is unaffected, exactly as
    /// <see cref="ThrowIfUserOriginSystemDataTree"/> is on the mutation surface.
    /// The tenant-ownership exit mirrors that same guard, so a tenant may still
    /// snapshot into its own <c>t/{activeTenant}/...</c> namespace.
    /// </para>
    /// </summary>
    /// <param name="destinationTreeId">The caller-supplied snapshot destination.</param>
    private static void ThrowIfReservedSnapshotDestination(string destinationTreeId)
    {
        if (LatticeAccessGateContext.IsSystemOrigin)
        {
            return;
        }

        if (destinationTreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal)
            || destinationTreeId.StartsWith(LatticeConstants.SystemDataTreePrefix, StringComparison.Ordinal)
            || (LatticeTenantTrees.IsTenantScoped(destinationTreeId) && !IsOwnedByActiveTenant(destinationTreeId)))
        {
            throw new LatticeReservedTreeNamespaceException(
                destinationTreeId,
                $"Snapshot destination tree ID '{destinationTreeId}' is reserved: a snapshot destination may not " +
                $"name a tree in the internal '{LatticeConstants.SystemTreePrefix}' namespace, the " +
                $"'{LatticeConstants.SystemDataTreePrefix}' system-data namespace, or a " +
                $"'{LatticeTenantTrees.SegmentPrefix}' tenant namespace owned by another tenant. A snapshot " +
                "creates and populates its destination, so allowing one would plant a fully-readable tree inside " +
                "a control-plane or foreign-tenant namespace.");
        }
    }

    /// <remarks>
    /// Gated on <see cref="LatticeOperation.Read"/>: the verb that
    /// <em>initiates</em> the corresponding operation enforces Admin or
    /// TreeLifecycle, but this status verb previously enforced nothing, so an
    /// unauthorized in-cluster caller could confirm that the tree exists and
    /// observe its lifecycle state. Read (not Admin) because the verb only
    /// observes, matching the choice #1722 made for the observe-only metadata
    /// verbs.
    /// <para>
    /// <b>Internal pollers must carry system origin.</b>
    /// <see cref="HotShardMonitorGrain.RunSamplingPassAsync"/> polls this verb
    /// (and its three siblings) on a timer with no caller identity, so it opens
    /// a <see cref="LatticeAccessGateContext.EnterSystemOrigin"/> scope around
    /// those polls. Without it a deny-by-default tree would deny the monitor and
    /// its catch-and-warn handler would swallow the denial, silently disabling
    /// auto-split.
    /// </para>
    /// </remarks>
    public async Task<bool> IsMergeCompleteAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.Read, cancellationToken);
        var merge = grainFactory.GetGrain<ITreeMergeGrain>(TreeId);
        return await merge.IsCompleteAsync();
    }

    /// <inheritdoc cref="IsMergeCompleteAsync" />
    public async Task<bool> IsSnapshotCompleteAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.Read, cancellationToken);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        return await snapshot.IsIdleAsync();
    }

    /// <inheritdoc cref="IsMergeCompleteAsync" />
    public async Task<bool> IsResizeCompleteAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.Read, cancellationToken);
        var resize = grainFactory.GetGrain<ITreeResizeGrain>(TreeId);
        return await resize.IsIdleAsync();
    }

    /// <inheritdoc />
    public async Task<bool> IsResizeUndoPendingAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceWholeTreeAsync(LatticeOperation.Read, cancellationToken);
        var resize = grainFactory.GetGrain<ITreeResizeGrain>(TreeId);
        return (await resize.GetUndoProgressAsync()).Pending;
    }
}
