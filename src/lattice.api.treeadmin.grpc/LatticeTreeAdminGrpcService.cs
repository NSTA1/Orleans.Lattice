using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Api.Operations;
using Orleans.Runtime;

namespace Orleans.Lattice.Api.TreeAdmin.Grpc;

/// <summary>
/// Abstract base for the tree-administration control-API gRPC service. Carries
/// the <see cref="BindServiceMethodAttribute"/> that <c>Grpc.AspNetCore</c>
/// reflects against to discover and register the unary RPCs
/// (<c>ProbeCapabilities</c>, <c>GetAuthScheme</c>).
/// </summary>
/// <remarks>
/// The base/derived split mirrors the codegen shape <c>Grpc.Tools</c> produces
/// for a <c>.proto</c> service: the base type bears the binding metadata the
/// binder discovers, and the derived type is the concrete implementation resolved
/// from DI per request. <c>Grpc.AspNetCore</c> calls
/// <see cref="LatticeTreeAdminGrpcServiceBase.BindService"/> once at startup with
/// a <see langword="null"/> instance to record method metadata, then resolves the
/// actual instance per request.
/// </remarks>
[BindServiceMethod(typeof(LatticeTreeAdminGrpcServiceBase), nameof(BindService))]
internal abstract class LatticeTreeAdminGrpcServiceBase
{
    /// <summary>Probes the caller's tree-administration capabilities for a tree. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<LatticeTreeAdminCapabilities> ProbeCapabilities(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>
    /// Returns the endpoint's advertised auth schemes. Unauthenticated: this RPC
    /// is exempt from the authorization interceptor so a client can learn how to
    /// sign in before it holds any credential. Implemented in
    /// <see cref="LatticeTreeAdminGrpcService"/>.
    /// </summary>
    public abstract Task<AuthSchemeAdvertisement> GetAuthScheme(AuthSchemeAdvertisementRequest request, ServerCallContext context);

    /// <summary>Reads a whole-tree shard-hotness report. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeHotnessReport> GetShardHotness(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Reads a whole-tree diagnostic report. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeAdminDiagnosticReport> GetDiagnostics(TreeAdminDiagnosticsRequest request, ServerCallContext context);

    /// <summary>Inspects a tree's shard-map topology. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<ShardMapInspection> InspectShardMap(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Reads a single shard's leaf-projection digest. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<ShardProjectionDigestReport> GetProjectionDigest(TreeAdminShardRequest request, ServerCallContext context);

    /// <summary>Reads a tree's rolled-up statistics. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeStatsReport> GetTreeStats(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Reads the cluster-wide storage accounting summary. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<ClusterStorageUsageSummary> GetStorageUsage(TreeAdminStorageUsageRequest request, ServerCallContext context);

    /// <summary>Explicitly creates (registers) a tree. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeCreationResult> CreateTree(TreeAdminCreateRequest request, ServerCallContext context);

    /// <summary>Reports whether a tree is registered. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeExistenceResult> CheckTreeExists(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Points a logical tree at a physical tree. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeAliasResolution> SetTreeAlias(TreeAdminSetAliasRequest request, ServerCallContext context);

    /// <summary>Resolves a logical tree's physical target. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeAliasResolution> ResolveTreeAlias(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Reads a tree's registry-backed configuration. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeConfigurationReport> GetTreeConfig(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Applies a partial per-tree configuration update. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeConfigurationReport> SetTreeConfig(TreeAdminSetConfigRequest request, ServerCallContext context);

    /// <summary>Reads a tree's registry-persisted shard map. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeShardMapView> GetShardMap(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Soft-deletes a tree. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeDeletionStatus> DeleteTree(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Recovers a soft-deleted tree. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeDeletionStatus> RecoverTree(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Irreversibly hard-purges a soft-deleted tree. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeDeletionStatus> PurgeTree(TreeAdminPurgeRequest request, ServerCallContext context);

    /// <summary>Reads a tree's soft-deletion status. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeDeletionStatus> GetTreeDeletionStatus(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Opens a bulk-load session over an empty tree. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeBulkLoadSession> BeginBulkLoad(TreeAdminBulkLoadSessionRequest request, ServerCallContext context);

    /// <summary>Grafts one ordered chunk onto a bulk-load session. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeBulkLoadChunkAck> AppendBulkLoad(TreeAdminBulkLoadAppendRequest request, ServerCallContext context);

    /// <summary>Closes a bulk-load session and reports its summary. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeBulkLoadResult> CommitBulkLoad(TreeAdminBulkLoadSessionRequest request, ServerCallContext context);

    /// <summary>Restores a captured backup into a tree. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeRestoreResult> RestoreTree(TreeAdminRestoreRequest request, ServerCallContext context);

    /// <summary>Restores a captured backup set as a single unit. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeRestoreSetResult> RestoreTreeSet(TreeAdminRestoreSetRequest request, ServerCallContext context);

    /// <summary>Reverts a shadow-cutover restore, echoing back the result. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeRestoreResult> RevertTreeRestore(TreeRestoreResult request, ServerCallContext context);

    /// <summary>Triggers an online reshard on the wrapped facade.</summary>
    public abstract Task<TreeReshardStatus> ReshardTree(TreeAdminReshardRequest request, ServerCallContext context);

    /// <summary>Reads the online-reshard status from the wrapped facade.</summary>
    public abstract Task<TreeReshardStatus> GetReshardStatus(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Triggers an online resize on the wrapped facade.</summary>
    public abstract Task<TreeResizeStatus> ResizeTree(TreeAdminResizeRequest request, ServerCallContext context);

    /// <summary>Undoes the most recent completed resize on the wrapped facade.</summary>
    public abstract Task<TreeResizeStatus> UndoTreeResize(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Reads the online-resize status from the wrapped facade.</summary>
    public abstract Task<TreeResizeStatus> GetResizeStatus(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Triggers a snapshot capture on the wrapped facade.</summary>
    public abstract Task<TreeSnapshotStatus> SnapshotTree(TreeAdminSnapshotRequest request, ServerCallContext context);

    /// <summary>Reads the snapshot status from the wrapped facade.</summary>
    public abstract Task<TreeSnapshotStatus> GetSnapshotStatus(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Inspects the WAL placement on the wrapped facade.</summary>
    public abstract Task<TreeWalPlacement> GetWalPlacement(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Audits the WAL placement on the wrapped facade.</summary>
    public abstract Task<TreeWalPlacementAudit> AuditWalPlacement(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Audits the tree's orphaned leaves on the wrapped facade.</summary>
    public abstract Task<TreeOrphanedLeafReport> AuditOrphanedLeaves(TreeAdminOrphanedLeafRequest request, ServerCallContext context);

    /// <summary>Repairs the tree's orphaned leaves on the wrapped facade.</summary>
    public abstract Task<TreeOrphanedLeafReport> RepairOrphanedLeaves(TreeAdminOrphanedLeafRequest request, ServerCallContext context);

    /// <summary>Computes a WAL move plan on the wrapped facade.</summary>
    public abstract Task<TreeWalMovePlan> PlanWalMove(TreeAdminWalMovePlanRequest request, ServerCallContext context);

    /// <summary>Reclaims a moved WAL source on the wrapped facade.</summary>
    public abstract Task<TreeWalMoveReceipt> ReclaimMovedWalSource(TreeAdminWalReclaimRequest request, ServerCallContext context);

    /// <summary>Lists the cluster's runtime materialised views on the wrapped facade.</summary>
    public abstract Task<TreeViewCatalog> ListViews(TreeAdminViewListRequest request, ServerCallContext context);

    /// <summary>Creates a provider-backed runtime materialised view on the wrapped facade.</summary>
    public abstract Task<TreeViewStatus> CreateView(TreeAdminCreateViewRequest request, ServerCallContext context);

    /// <summary>Reads a materialised view's status from the wrapped facade.</summary>
    public abstract Task<TreeViewStatus> GetViewStatus(TreeAdminViewRequest request, ServerCallContext context);

    /// <summary>Drops a materialised view on the wrapped facade.</summary>
    public abstract Task<TreeAdminViewRequest> DropView(TreeAdminViewRequest request, ServerCallContext context);

    /// <summary>Lists the cluster's tag indexes on the wrapped facade.</summary>
    public abstract Task<TreeTagIndexCatalog> ListTagIndexes(TreeAdminTagIndexListRequest request, ServerCallContext context);

    /// <summary>Reads a tag index's status from the wrapped facade.</summary>
    public abstract Task<TreeTagIndexStatus> GetTagIndexStatus(TreeAdminTagIndexRequest request, ServerCallContext context);

    /// <summary>Triggers a shard tombstone-compaction pass on the wrapped facade.</summary>
    public abstract Task<TreeCompactionTriggerResult> TriggerShardCompaction(TreeAdminShardRequest request, ServerCallContext context);

    /// <summary>Reads a tree's durable-history retention policy from the wrapped facade.</summary>
    public abstract Task<TreeHistoryRetention> GetHistoryRetention(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Sets a tree's durable-history retention policy on the wrapped facade.</summary>
    public abstract Task<TreeHistoryRetention> SetHistoryRetention(TreeAdminSetRetentionRequest request, ServerCallContext context);

    /// <summary>Starts an accept-then-poll view rebuild on the wrapped operations facade.</summary>
    public abstract Task<LatticeOperationHandle> StartViewRebuild(TreeAdminViewRequest request, ServerCallContext context);

    /// <summary>Starts an accept-then-poll view reconcile on the wrapped operations facade.</summary>
    public abstract Task<LatticeOperationHandle> StartViewReconcile(TreeAdminViewRequest request, ServerCallContext context);

    /// <summary>Starts an accept-then-poll tag-index reconcile on the wrapped operations facade.</summary>
    public abstract Task<LatticeOperationHandle> StartTagIndexReconcile(TreeAdminTagIndexRequest request, ServerCallContext context);

    /// <summary>Starts an accept-then-poll WAL move on the wrapped operations facade.</summary>
    public abstract Task<LatticeOperationHandle> StartWalMove(TreeAdminWalMoveExecuteRequest request, ServerCallContext context);

    /// <summary>Starts an accept-then-poll orphaned-leaf audit on the wrapped operations facade.</summary>
    public abstract Task<LatticeOperationHandle> StartOrphanedLeavesAudit(TreeAdminOrphanedLeafRequest request, ServerCallContext context);

    /// <summary>Starts an accept-then-poll orphaned-leaf repair on the wrapped operations facade.</summary>
    public abstract Task<LatticeOperationHandle> StartOrphanedLeavesRepair(TreeAdminOrphanedLeafRequest request, ServerCallContext context);

    /// <summary>Reads a tree-administration operation's status from the wrapped operations facade.</summary>
    public abstract Task<TreeAdminOperationStatusResponse> GetTreeAdminOperationStatus(TreeAdminOperationRequest request, ServerCallContext context);

    /// <summary>Lists the caller's tree-administration operations from the wrapped operations facade.</summary>
    public abstract Task<LatticeOperationPage> ListTreeAdminOperations(LatticeOperationListRequest request, ServerCallContext context);

    /// <summary>Requests cancellation of a tree-administration operation on the wrapped operations facade.</summary>
    public abstract Task<TreeAdminOperationStatusResponse> CancelTreeAdminOperation(TreeAdminOperationRequest request, ServerCallContext context);

    /// <summary>Starts an accept-then-poll storage-usage refresh. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<LatticeOperationHandle> StartStorageUsageRefresh(TreeAdminStorageUsageRefreshRequest request, ServerCallContext context);

    /// <summary>Reads a storage-usage refresh's status. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeAdminStorageUsageOperationStatusResponse> GetStorageUsageRefreshStatus(TreeAdminStorageUsageOperationRequest request, ServerCallContext context);

    /// <summary>Lists the caller's storage-usage refreshes. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<LatticeOperationPage> ListStorageUsageRefreshes(LatticeOperationListRequest request, ServerCallContext context);

    /// <summary>Requests cancellation of a storage-usage refresh. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeAdminStorageUsageOperationStatusResponse> CancelStorageUsageRefresh(TreeAdminStorageUsageOperationRequest request, ServerCallContext context);

    /// <summary>Reads which durable pin holds a tree's WAL floor and whether it has wedged reclamation. Implemented in <see cref="LatticeTreeAdminGrpcService"/>.</summary>
    public abstract Task<TreeWalReclamationReport> GetWalReclamation(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Lists the runtime-view providers a caller may create a view with over one source tree on the wrapped facade.</summary>
    public abstract Task<TreeViewProviderCatalog> ListViewProviders(TreeAdminTreeRequest request, ServerCallContext context);

    /// <summary>Streams a bulk load: appends each chunk frame through the wrapped facade, acknowledges it, and commits on the client's half-close.</summary>
    public abstract Task StreamBulkLoad(
        IAsyncStreamReader<TreeAdminBulkLoadStreamRequest> requestStream,
        IServerStreamWriter<TreeAdminBulkLoadStreamResponse> responseStream,
        ServerCallContext context);

    /// <summary>
    /// gRPC binding hook invoked by <c>Grpc.AspNetCore</c>. Called once at startup
    /// with <paramref name="serviceImpl"/> set to <see langword="null"/> to record
    /// method metadata; the actual service instance is resolved per request from
    /// DI.
    /// </summary>
    public static void BindService(ServiceBinderBase binder, LatticeTreeAdminGrpcServiceBase? serviceImpl)
    {
        ArgumentNullException.ThrowIfNull(binder);

        var methods = LatticeTreeAdminGrpcMethodsHolder.Current
            ?? throw new InvalidOperationException(
                "LatticeTreeAdminGrpcMethodsHolder.Current was not initialised before BindService. "
                + $"Ensure {nameof(LatticeTreeAdminApiGrpcServiceCollectionExtensions.AddLatticeTreeAdminApiGrpc)} ran and that "
                + $"{nameof(LatticeTreeAdminApiGrpcServiceCollectionExtensions.MapLatticeTreeAdminApiGrpc)} pre-resolved "
                + "LatticeTreeAdminGrpcMethods before Grpc.AspNetCore reflected on the service type.");

        if (serviceImpl is null)
        {
            binder.AddMethod(methods.ProbeCapabilities, (UnaryServerMethod<TreeAdminTreeRequest, LatticeTreeAdminCapabilities>?)null);
            binder.AddMethod(methods.GetAuthScheme, (UnaryServerMethod<AuthSchemeAdvertisementRequest, AuthSchemeAdvertisement>?)null);
            binder.AddMethod(methods.GetShardHotness, (UnaryServerMethod<TreeAdminTreeRequest, TreeHotnessReport>?)null);
            binder.AddMethod(methods.GetDiagnostics, (UnaryServerMethod<TreeAdminDiagnosticsRequest, TreeAdminDiagnosticReport>?)null);
            binder.AddMethod(methods.InspectShardMap, (UnaryServerMethod<TreeAdminTreeRequest, ShardMapInspection>?)null);
            binder.AddMethod(methods.GetProjectionDigest, (UnaryServerMethod<TreeAdminShardRequest, ShardProjectionDigestReport>?)null);
            binder.AddMethod(methods.GetTreeStats, (UnaryServerMethod<TreeAdminTreeRequest, TreeStatsReport>?)null);
            binder.AddMethod(methods.GetStorageUsage, (UnaryServerMethod<TreeAdminStorageUsageRequest, ClusterStorageUsageSummary>?)null);
            binder.AddMethod(methods.CreateTree, (UnaryServerMethod<TreeAdminCreateRequest, TreeCreationResult>?)null);
            binder.AddMethod(methods.CheckTreeExists, (UnaryServerMethod<TreeAdminTreeRequest, TreeExistenceResult>?)null);
            binder.AddMethod(methods.SetTreeAlias, (UnaryServerMethod<TreeAdminSetAliasRequest, TreeAliasResolution>?)null);
            binder.AddMethod(methods.ResolveTreeAlias, (UnaryServerMethod<TreeAdminTreeRequest, TreeAliasResolution>?)null);
            binder.AddMethod(methods.GetTreeConfig, (UnaryServerMethod<TreeAdminTreeRequest, TreeConfigurationReport>?)null);
            binder.AddMethod(methods.SetTreeConfig, (UnaryServerMethod<TreeAdminSetConfigRequest, TreeConfigurationReport>?)null);
            binder.AddMethod(methods.GetShardMap, (UnaryServerMethod<TreeAdminTreeRequest, TreeShardMapView>?)null);
            binder.AddMethod(methods.DeleteTree, (UnaryServerMethod<TreeAdminTreeRequest, TreeDeletionStatus>?)null);
            binder.AddMethod(methods.RecoverTree, (UnaryServerMethod<TreeAdminTreeRequest, TreeDeletionStatus>?)null);
            binder.AddMethod(methods.PurgeTree, (UnaryServerMethod<TreeAdminPurgeRequest, TreeDeletionStatus>?)null);
            binder.AddMethod(methods.GetTreeDeletionStatus, (UnaryServerMethod<TreeAdminTreeRequest, TreeDeletionStatus>?)null);
            binder.AddMethod(methods.BeginBulkLoad, (UnaryServerMethod<TreeAdminBulkLoadSessionRequest, TreeBulkLoadSession>?)null);
            binder.AddMethod(methods.AppendBulkLoad, (UnaryServerMethod<TreeAdminBulkLoadAppendRequest, TreeBulkLoadChunkAck>?)null);
            binder.AddMethod(methods.CommitBulkLoad, (UnaryServerMethod<TreeAdminBulkLoadSessionRequest, TreeBulkLoadResult>?)null);
            binder.AddMethod(methods.RestoreTree, (UnaryServerMethod<TreeAdminRestoreRequest, TreeRestoreResult>?)null);
            binder.AddMethod(methods.RestoreTreeSet, (UnaryServerMethod<TreeAdminRestoreSetRequest, TreeRestoreSetResult>?)null);
            binder.AddMethod(methods.RevertTreeRestore, (UnaryServerMethod<TreeRestoreResult, TreeRestoreResult>?)null);
            binder.AddMethod(methods.ReshardTree, (UnaryServerMethod<TreeAdminReshardRequest, TreeReshardStatus>?)null);
            binder.AddMethod(methods.GetReshardStatus, (UnaryServerMethod<TreeAdminTreeRequest, TreeReshardStatus>?)null);
            binder.AddMethod(methods.ResizeTree, (UnaryServerMethod<TreeAdminResizeRequest, TreeResizeStatus>?)null);
            binder.AddMethod(methods.UndoTreeResize, (UnaryServerMethod<TreeAdminTreeRequest, TreeResizeStatus>?)null);
            binder.AddMethod(methods.GetResizeStatus, (UnaryServerMethod<TreeAdminTreeRequest, TreeResizeStatus>?)null);
            binder.AddMethod(methods.SnapshotTree, (UnaryServerMethod<TreeAdminSnapshotRequest, TreeSnapshotStatus>?)null);
            binder.AddMethod(methods.GetSnapshotStatus, (UnaryServerMethod<TreeAdminTreeRequest, TreeSnapshotStatus>?)null);
            binder.AddMethod(methods.GetWalPlacement, (UnaryServerMethod<TreeAdminTreeRequest, TreeWalPlacement>?)null);
            binder.AddMethod(methods.AuditWalPlacement, (UnaryServerMethod<TreeAdminTreeRequest, TreeWalPlacementAudit>?)null);
            binder.AddMethod(methods.AuditOrphanedLeaves, (UnaryServerMethod<TreeAdminOrphanedLeafRequest, TreeOrphanedLeafReport>?)null);
            binder.AddMethod(methods.RepairOrphanedLeaves, (UnaryServerMethod<TreeAdminOrphanedLeafRequest, TreeOrphanedLeafReport>?)null);
            binder.AddMethod(methods.PlanWalMove, (UnaryServerMethod<TreeAdminWalMovePlanRequest, TreeWalMovePlan>?)null);
            binder.AddMethod(methods.ReclaimMovedWalSource, (UnaryServerMethod<TreeAdminWalReclaimRequest, TreeWalMoveReceipt>?)null);
            binder.AddMethod(methods.ListViews, (UnaryServerMethod<TreeAdminViewListRequest, TreeViewCatalog>?)null);
            binder.AddMethod(methods.CreateView, (UnaryServerMethod<TreeAdminCreateViewRequest, TreeViewStatus>?)null);
            binder.AddMethod(methods.GetViewStatus, (UnaryServerMethod<TreeAdminViewRequest, TreeViewStatus>?)null);
            binder.AddMethod(methods.DropView, (UnaryServerMethod<TreeAdminViewRequest, TreeAdminViewRequest>?)null);
        binder.AddMethod(methods.ListTagIndexes, (UnaryServerMethod<TreeAdminTagIndexListRequest, TreeTagIndexCatalog>?)null);
        binder.AddMethod(methods.GetTagIndexStatus, (UnaryServerMethod<TreeAdminTagIndexRequest, TreeTagIndexStatus>?)null);
        binder.AddMethod(methods.TriggerShardCompaction, (UnaryServerMethod<TreeAdminShardRequest, TreeCompactionTriggerResult>?)null);
        binder.AddMethod(methods.GetHistoryRetention, (UnaryServerMethod<TreeAdminTreeRequest, TreeHistoryRetention>?)null);
        binder.AddMethod(methods.SetHistoryRetention, (UnaryServerMethod<TreeAdminSetRetentionRequest, TreeHistoryRetention>?)null);
            binder.AddMethod(methods.StartViewRebuild, (UnaryServerMethod<TreeAdminViewRequest, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartViewReconcile, (UnaryServerMethod<TreeAdminViewRequest, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartTagIndexReconcile, (UnaryServerMethod<TreeAdminTagIndexRequest, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartWalMove, (UnaryServerMethod<TreeAdminWalMoveExecuteRequest, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartOrphanedLeavesAudit, (UnaryServerMethod<TreeAdminOrphanedLeafRequest, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartOrphanedLeavesRepair, (UnaryServerMethod<TreeAdminOrphanedLeafRequest, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.GetTreeAdminOperationStatus, (UnaryServerMethod<TreeAdminOperationRequest, TreeAdminOperationStatusResponse>?)null);
            binder.AddMethod(methods.ListTreeAdminOperations, (UnaryServerMethod<LatticeOperationListRequest, LatticeOperationPage>?)null);
            binder.AddMethod(methods.CancelTreeAdminOperation, (UnaryServerMethod<TreeAdminOperationRequest, TreeAdminOperationStatusResponse>?)null);
            binder.AddMethod(methods.StartStorageUsageRefresh, (UnaryServerMethod<TreeAdminStorageUsageRefreshRequest, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.GetStorageUsageRefreshStatus, (UnaryServerMethod<TreeAdminStorageUsageOperationRequest, TreeAdminStorageUsageOperationStatusResponse>?)null);
            binder.AddMethod(methods.ListStorageUsageRefreshes, (UnaryServerMethod<LatticeOperationListRequest, LatticeOperationPage>?)null);
            binder.AddMethod(methods.CancelStorageUsageRefresh, (UnaryServerMethod<TreeAdminStorageUsageOperationRequest, TreeAdminStorageUsageOperationStatusResponse>?)null);
            binder.AddMethod(methods.GetWalReclamation, (UnaryServerMethod<TreeAdminTreeRequest, TreeWalReclamationReport>?)null);
            binder.AddMethod(methods.ListViewProviders, (UnaryServerMethod<TreeAdminTreeRequest, TreeViewProviderCatalog>?)null);
            binder.AddMethod(methods.StreamBulkLoad, (DuplexStreamingServerMethod<TreeAdminBulkLoadStreamRequest, TreeAdminBulkLoadStreamResponse>?)null);
            return;
        }

        binder.AddMethod(methods.ProbeCapabilities, new UnaryServerMethod<TreeAdminTreeRequest, LatticeTreeAdminCapabilities>(serviceImpl.ProbeCapabilities));
        binder.AddMethod(methods.GetAuthScheme, new UnaryServerMethod<AuthSchemeAdvertisementRequest, AuthSchemeAdvertisement>(serviceImpl.GetAuthScheme));
        binder.AddMethod(methods.GetShardHotness, new UnaryServerMethod<TreeAdminTreeRequest, TreeHotnessReport>(serviceImpl.GetShardHotness));
        binder.AddMethod(methods.GetDiagnostics, new UnaryServerMethod<TreeAdminDiagnosticsRequest, TreeAdminDiagnosticReport>(serviceImpl.GetDiagnostics));
        binder.AddMethod(methods.InspectShardMap, new UnaryServerMethod<TreeAdminTreeRequest, ShardMapInspection>(serviceImpl.InspectShardMap));
        binder.AddMethod(methods.GetProjectionDigest, new UnaryServerMethod<TreeAdminShardRequest, ShardProjectionDigestReport>(serviceImpl.GetProjectionDigest));
        binder.AddMethod(methods.GetTreeStats, new UnaryServerMethod<TreeAdminTreeRequest, TreeStatsReport>(serviceImpl.GetTreeStats));
        binder.AddMethod(methods.GetStorageUsage, new UnaryServerMethod<TreeAdminStorageUsageRequest, ClusterStorageUsageSummary>(serviceImpl.GetStorageUsage));
        binder.AddMethod(methods.CreateTree, new UnaryServerMethod<TreeAdminCreateRequest, TreeCreationResult>(serviceImpl.CreateTree));
        binder.AddMethod(methods.CheckTreeExists, new UnaryServerMethod<TreeAdminTreeRequest, TreeExistenceResult>(serviceImpl.CheckTreeExists));
        binder.AddMethod(methods.SetTreeAlias, new UnaryServerMethod<TreeAdminSetAliasRequest, TreeAliasResolution>(serviceImpl.SetTreeAlias));
        binder.AddMethod(methods.ResolveTreeAlias, new UnaryServerMethod<TreeAdminTreeRequest, TreeAliasResolution>(serviceImpl.ResolveTreeAlias));
        binder.AddMethod(methods.GetTreeConfig, new UnaryServerMethod<TreeAdminTreeRequest, TreeConfigurationReport>(serviceImpl.GetTreeConfig));
        binder.AddMethod(methods.SetTreeConfig, new UnaryServerMethod<TreeAdminSetConfigRequest, TreeConfigurationReport>(serviceImpl.SetTreeConfig));
        binder.AddMethod(methods.GetShardMap, new UnaryServerMethod<TreeAdminTreeRequest, TreeShardMapView>(serviceImpl.GetShardMap));
        binder.AddMethod(methods.DeleteTree, new UnaryServerMethod<TreeAdminTreeRequest, TreeDeletionStatus>(serviceImpl.DeleteTree));
        binder.AddMethod(methods.RecoverTree, new UnaryServerMethod<TreeAdminTreeRequest, TreeDeletionStatus>(serviceImpl.RecoverTree));
        binder.AddMethod(methods.PurgeTree, new UnaryServerMethod<TreeAdminPurgeRequest, TreeDeletionStatus>(serviceImpl.PurgeTree));
        binder.AddMethod(methods.GetTreeDeletionStatus, new UnaryServerMethod<TreeAdminTreeRequest, TreeDeletionStatus>(serviceImpl.GetTreeDeletionStatus));
        binder.AddMethod(methods.BeginBulkLoad, new UnaryServerMethod<TreeAdminBulkLoadSessionRequest, TreeBulkLoadSession>(serviceImpl.BeginBulkLoad));
        binder.AddMethod(methods.AppendBulkLoad, new UnaryServerMethod<TreeAdminBulkLoadAppendRequest, TreeBulkLoadChunkAck>(serviceImpl.AppendBulkLoad));
        binder.AddMethod(methods.CommitBulkLoad, new UnaryServerMethod<TreeAdminBulkLoadSessionRequest, TreeBulkLoadResult>(serviceImpl.CommitBulkLoad));
        binder.AddMethod(methods.RestoreTree, new UnaryServerMethod<TreeAdminRestoreRequest, TreeRestoreResult>(serviceImpl.RestoreTree));
        binder.AddMethod(methods.RestoreTreeSet, new UnaryServerMethod<TreeAdminRestoreSetRequest, TreeRestoreSetResult>(serviceImpl.RestoreTreeSet));
        binder.AddMethod(methods.RevertTreeRestore, new UnaryServerMethod<TreeRestoreResult, TreeRestoreResult>(serviceImpl.RevertTreeRestore));
        binder.AddMethod(methods.ReshardTree, new UnaryServerMethod<TreeAdminReshardRequest, TreeReshardStatus>(serviceImpl.ReshardTree));
        binder.AddMethod(methods.GetReshardStatus, new UnaryServerMethod<TreeAdminTreeRequest, TreeReshardStatus>(serviceImpl.GetReshardStatus));
        binder.AddMethod(methods.ResizeTree, new UnaryServerMethod<TreeAdminResizeRequest, TreeResizeStatus>(serviceImpl.ResizeTree));
        binder.AddMethod(methods.UndoTreeResize, new UnaryServerMethod<TreeAdminTreeRequest, TreeResizeStatus>(serviceImpl.UndoTreeResize));
        binder.AddMethod(methods.GetResizeStatus, new UnaryServerMethod<TreeAdminTreeRequest, TreeResizeStatus>(serviceImpl.GetResizeStatus));
        binder.AddMethod(methods.SnapshotTree, new UnaryServerMethod<TreeAdminSnapshotRequest, TreeSnapshotStatus>(serviceImpl.SnapshotTree));
        binder.AddMethod(methods.GetSnapshotStatus, new UnaryServerMethod<TreeAdminTreeRequest, TreeSnapshotStatus>(serviceImpl.GetSnapshotStatus));
        binder.AddMethod(methods.GetWalPlacement, new UnaryServerMethod<TreeAdminTreeRequest, TreeWalPlacement>(serviceImpl.GetWalPlacement));
        binder.AddMethod(methods.AuditWalPlacement, new UnaryServerMethod<TreeAdminTreeRequest, TreeWalPlacementAudit>(serviceImpl.AuditWalPlacement));
        binder.AddMethod(methods.AuditOrphanedLeaves, new UnaryServerMethod<TreeAdminOrphanedLeafRequest, TreeOrphanedLeafReport>(serviceImpl.AuditOrphanedLeaves));
        binder.AddMethod(methods.RepairOrphanedLeaves, new UnaryServerMethod<TreeAdminOrphanedLeafRequest, TreeOrphanedLeafReport>(serviceImpl.RepairOrphanedLeaves));
        binder.AddMethod(methods.PlanWalMove, new UnaryServerMethod<TreeAdminWalMovePlanRequest, TreeWalMovePlan>(serviceImpl.PlanWalMove));
        binder.AddMethod(methods.ReclaimMovedWalSource, new UnaryServerMethod<TreeAdminWalReclaimRequest, TreeWalMoveReceipt>(serviceImpl.ReclaimMovedWalSource));
        binder.AddMethod(methods.ListViews, new UnaryServerMethod<TreeAdminViewListRequest, TreeViewCatalog>(serviceImpl.ListViews));
        binder.AddMethod(methods.CreateView, new UnaryServerMethod<TreeAdminCreateViewRequest, TreeViewStatus>(serviceImpl.CreateView));
        binder.AddMethod(methods.GetViewStatus, new UnaryServerMethod<TreeAdminViewRequest, TreeViewStatus>(serviceImpl.GetViewStatus));
        binder.AddMethod(methods.DropView, new UnaryServerMethod<TreeAdminViewRequest, TreeAdminViewRequest>(serviceImpl.DropView));
        binder.AddMethod(methods.ListTagIndexes, new UnaryServerMethod<TreeAdminTagIndexListRequest, TreeTagIndexCatalog>(serviceImpl.ListTagIndexes));
        binder.AddMethod(methods.GetTagIndexStatus, new UnaryServerMethod<TreeAdminTagIndexRequest, TreeTagIndexStatus>(serviceImpl.GetTagIndexStatus));
        binder.AddMethod(methods.TriggerShardCompaction, new UnaryServerMethod<TreeAdminShardRequest, TreeCompactionTriggerResult>(serviceImpl.TriggerShardCompaction));
        binder.AddMethod(methods.GetHistoryRetention, new UnaryServerMethod<TreeAdminTreeRequest, TreeHistoryRetention>(serviceImpl.GetHistoryRetention));
        binder.AddMethod(methods.SetHistoryRetention, new UnaryServerMethod<TreeAdminSetRetentionRequest, TreeHistoryRetention>(serviceImpl.SetHistoryRetention));
        binder.AddMethod(methods.StartViewRebuild, new UnaryServerMethod<TreeAdminViewRequest, LatticeOperationHandle>(serviceImpl.StartViewRebuild));
        binder.AddMethod(methods.StartViewReconcile, new UnaryServerMethod<TreeAdminViewRequest, LatticeOperationHandle>(serviceImpl.StartViewReconcile));
        binder.AddMethod(methods.StartTagIndexReconcile, new UnaryServerMethod<TreeAdminTagIndexRequest, LatticeOperationHandle>(serviceImpl.StartTagIndexReconcile));
        binder.AddMethod(methods.StartWalMove, new UnaryServerMethod<TreeAdminWalMoveExecuteRequest, LatticeOperationHandle>(serviceImpl.StartWalMove));
        binder.AddMethod(methods.StartOrphanedLeavesAudit, new UnaryServerMethod<TreeAdminOrphanedLeafRequest, LatticeOperationHandle>(serviceImpl.StartOrphanedLeavesAudit));
        binder.AddMethod(methods.StartOrphanedLeavesRepair, new UnaryServerMethod<TreeAdminOrphanedLeafRequest, LatticeOperationHandle>(serviceImpl.StartOrphanedLeavesRepair));
        binder.AddMethod(methods.GetTreeAdminOperationStatus, new UnaryServerMethod<TreeAdminOperationRequest, TreeAdminOperationStatusResponse>(serviceImpl.GetTreeAdminOperationStatus));
        binder.AddMethod(methods.ListTreeAdminOperations, new UnaryServerMethod<LatticeOperationListRequest, LatticeOperationPage>(serviceImpl.ListTreeAdminOperations));
        binder.AddMethod(methods.CancelTreeAdminOperation, new UnaryServerMethod<TreeAdminOperationRequest, TreeAdminOperationStatusResponse>(serviceImpl.CancelTreeAdminOperation));
        binder.AddMethod(methods.StartStorageUsageRefresh, new UnaryServerMethod<TreeAdminStorageUsageRefreshRequest, LatticeOperationHandle>(serviceImpl.StartStorageUsageRefresh));
        binder.AddMethod(methods.GetStorageUsageRefreshStatus, new UnaryServerMethod<TreeAdminStorageUsageOperationRequest, TreeAdminStorageUsageOperationStatusResponse>(serviceImpl.GetStorageUsageRefreshStatus));
        binder.AddMethod(methods.ListStorageUsageRefreshes, new UnaryServerMethod<LatticeOperationListRequest, LatticeOperationPage>(serviceImpl.ListStorageUsageRefreshes));
        binder.AddMethod(methods.CancelStorageUsageRefresh, new UnaryServerMethod<TreeAdminStorageUsageOperationRequest, TreeAdminStorageUsageOperationStatusResponse>(serviceImpl.CancelStorageUsageRefresh));
        binder.AddMethod(methods.GetWalReclamation, new UnaryServerMethod<TreeAdminTreeRequest, TreeWalReclamationReport>(serviceImpl.GetWalReclamation));
        binder.AddMethod(methods.ListViewProviders, new UnaryServerMethod<TreeAdminTreeRequest, TreeViewProviderCatalog>(serviceImpl.ListViewProviders));
        binder.AddMethod(methods.StreamBulkLoad, new DuplexStreamingServerMethod<TreeAdminBulkLoadStreamRequest, TreeAdminBulkLoadStreamResponse>(serviceImpl.StreamBulkLoad));
    }
}

/// <summary>
/// Server-side gRPC service for the tree-administration control API. Adapts each
/// RPC onto the transport-agnostic <see cref="ILatticeTreeAdmin"/> facade, mapping
/// the facade's results onto the serializable wire responses and translating
/// argument failures, precondition failures, and authorization denials onto gRPC
/// status codes.
/// </summary>
internal sealed class LatticeTreeAdminGrpcService : LatticeTreeAdminGrpcServiceBase
{
    private readonly ILatticeTreeAdmin _control;
    private readonly ILatticeTreeAdminOperations? _operations;
    private readonly ILatticeTreeAdminApiCredentialBridge _credentialBridge;
    private readonly ILatticeTreeAdminApiAuthSchemeSource _authSchemeSource;
    private readonly IOptions<LatticeTreeAdminApiGrpcOptions> _options;
    private readonly ILogger<LatticeTreeAdminGrpcService> _logger;
    private readonly ILatticeStorageUsageOperations? _storageUsageOperations;
    private readonly ILatticeWalReclamation? _walReclamation;

    /// <summary>
    /// Initialises the service. The <paramref name="methods"/> parameter is unused
    /// in the body but load-bearing on the constructor: resolving it forces the DI
    /// container to build the <see cref="LatticeTreeAdminGrpcMethods"/> singleton
    /// (whose factory populates
    /// <see cref="LatticeTreeAdminGrpcMethodsHolder.Current"/>) before this service
    /// resolves, so the static
    /// <see cref="LatticeTreeAdminGrpcServiceBase.BindService"/> hook always
    /// observes a populated holder.
    /// </summary>
    public LatticeTreeAdminGrpcService(
        LatticeTreeAdminGrpcMethods methods,
        ILatticeTreeAdmin control,
        ILatticeTreeAdminApiCredentialBridge credentialBridge,
        ILatticeTreeAdminApiAuthSchemeSource authSchemeSource,
        IOptions<LatticeTreeAdminApiGrpcOptions> options,
        ILogger<LatticeTreeAdminGrpcService> logger,
        ILatticeStorageUsageOperations? storageUsageOperations = null,
        ILatticeTreeAdminOperations? operations = null,
        ILatticeWalReclamation? walReclamation = null)
    {
        ArgumentNullException.ThrowIfNull(methods);
        ArgumentNullException.ThrowIfNull(control);
        ArgumentNullException.ThrowIfNull(credentialBridge);
        ArgumentNullException.ThrowIfNull(authSchemeSource);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _control = control;
        _operations = operations;
        _credentialBridge = credentialBridge;
        _authSchemeSource = authSchemeSource;
        _options = options;
        _logger = logger;
        _storageUsageOperations = storageUsageOperations;
        _walReclamation = walReclamation;
    }

    /// <summary>
    /// Lifts the caller's asserted active tenant onto the ambient
    /// <see cref="LatticeActiveTenantContext"/> for the duration of the call, so
    /// this facade's tenant-scoped name resolution sees the caller's tenant rather
    /// than the reserved default. Returns <see langword="null"/> (no scope, no
    /// allocation) when no tenant is asserted, so a tenancy-off cluster is
    /// unchanged. The assertion is re-validated against the caller's own
    /// membership downstream; this seam only carries it.
    /// </summary>
    private IDisposable? StampActiveTenant(ServerCallContext context)
        => LatticeActiveTenantAssertion.Stamp(
            context,
            static (ctx, name) => ctx.RequestHeaders?.GetValue(name),
            _options.Value.ActiveTenantHeaderName);

    /// <summary>
    /// Bridges the caller identity on <paramref name="context"/> into the ambient
    /// <see cref="LatticeCredentialContext"/> for the duration of the returned
    /// scope, so the composed facade's own fail-closed access gate resolves the
    /// caller's subject. Returns <see langword="null"/> (no scope) when the call
    /// carries no credential, leaving the caller anonymous. This is orthogonal to,
    /// and runs after, the transport-level
    /// <see cref="ILatticeTreeAdminApiAuthorizer"/> gate.
    /// </summary>
    private IDisposable? StampCallerCredential(ServerCallContext context)
    {
        var credential = _credentialBridge.Resolve(context);
        return credential is null ? null : LatticeCredentialContext.With(credential);
    }

    /// <inheritdoc />
    public override Task<LatticeTreeAdminCapabilities> ProbeCapabilities(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ProbeCapabilitiesAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeHotnessReport> GetShardHotness(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetShardHotnessAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeAdminDiagnosticReport> GetDiagnostics(TreeAdminDiagnosticsRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetDiagnosticsAsync(req.TreeId, req.Deep, ct));

    /// <inheritdoc />
    public override Task<ShardMapInspection> InspectShardMap(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.InspectShardMapAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<ShardProjectionDigestReport> GetProjectionDigest(TreeAdminShardRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetProjectionDigestAsync(req.TreeId, req.ShardIndex, ct));

    /// <inheritdoc />
    public override Task<TreeStatsReport> GetTreeStats(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetTreeStatsAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<ClusterStorageUsageSummary> GetStorageUsage(TreeAdminStorageUsageRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetStorageUsageAsync(req.Deep, ct));

    /// <inheritdoc />
    public override Task<TreeCreationResult> CreateTree(TreeAdminCreateRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.CreateTreeAsync(req.TreeId, req.ShardCount, req.MaxLeafKeys, req.MaxInternalChildren, ct));

    /// <inheritdoc />
    public override Task<TreeExistenceResult> CheckTreeExists(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.CheckTreeExistsAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeAliasResolution> SetTreeAlias(TreeAdminSetAliasRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.SetTreeAliasAsync(req.TreeId, req.PhysicalTreeId, ct));

    /// <inheritdoc />
    public override Task<TreeAliasResolution> ResolveTreeAlias(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ResolveTreeAliasAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeConfigurationReport> GetTreeConfig(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetTreeConfigAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeConfigurationReport> SetTreeConfig(TreeAdminSetConfigRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.SetTreeConfigAsync(req.TreeId, req.Update, ct));

    /// <inheritdoc />
    public override Task<TreeShardMapView> GetShardMap(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetShardMapAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeDeletionStatus> DeleteTree(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.DeleteTreeAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeDeletionStatus> RecoverTree(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.RecoverTreeAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeDeletionStatus> PurgeTree(TreeAdminPurgeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.PurgeTreeAsync(req.TreeId, req.Confirm, ct));

    /// <inheritdoc />
    public override Task<TreeDeletionStatus> GetTreeDeletionStatus(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetTreeDeletionStatusAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeBulkLoadSession> BeginBulkLoad(TreeAdminBulkLoadSessionRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.BeginBulkLoadAsync(req.TreeId, req.OperationId, ct));

    /// <inheritdoc />
    public override Task<TreeBulkLoadChunkAck> AppendBulkLoad(TreeAdminBulkLoadAppendRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.AppendBulkLoadAsync(req.TreeId, req.OperationId, req.ChunkIndex, req.Entries, ct));

    /// <inheritdoc />
    public override Task<TreeBulkLoadResult> CommitBulkLoad(TreeAdminBulkLoadSessionRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.CommitBulkLoadAsync(req.TreeId, req.OperationId, ct));

    /// <inheritdoc />
    public override Task<TreeRestoreResult> RestoreTree(TreeAdminRestoreRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.RestoreTreeAsync(req.TreeId, req.BackupId, req.OperationId, ct));

    /// <inheritdoc />
    public override Task<TreeRestoreSetResult> RestoreTreeSet(TreeAdminRestoreSetRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
            new TreeRestoreSetResult { Results = await control.RestoreTreeSetAsync(req.SetId, ct).ConfigureAwait(false) });

    /// <inheritdoc />
    public override Task<TreeRestoreResult> RevertTreeRestore(TreeRestoreResult request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            // The facade revert is void; echo the reverted result back as the
            // completion ack so the unary RPC carries a typed response.
            await control.RevertTreeRestoreAsync(req, ct).ConfigureAwait(false);
            return req;
        });

    /// <inheritdoc />
    public override Task<TreeReshardStatus> ReshardTree(TreeAdminReshardRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ReshardTreeAsync(req.TreeId, req.TargetShardCount, ct));

    /// <inheritdoc />
    public override Task<TreeReshardStatus> GetReshardStatus(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetReshardStatusAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeResizeStatus> ResizeTree(TreeAdminResizeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ResizeTreeAsync(req.TreeId, req.NewMaxLeafKeys, req.NewMaxInternalChildren, ct));

    /// <inheritdoc />
    public override Task<TreeResizeStatus> UndoTreeResize(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.UndoTreeResizeAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeResizeStatus> GetResizeStatus(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetResizeStatusAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeSnapshotStatus> SnapshotTree(TreeAdminSnapshotRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.SnapshotTreeAsync(req.TreeId, req.DestinationTreeId, req.Mode, req.MaxLeafKeys, req.MaxInternalChildren, ct));

    /// <inheritdoc />
    public override Task<TreeSnapshotStatus> GetSnapshotStatus(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetSnapshotStatusAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeWalPlacement> GetWalPlacement(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetWalPlacementAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeWalPlacementAudit> AuditWalPlacement(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.AuditWalPlacementAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeOrphanedLeafReport> AuditOrphanedLeaves(TreeAdminOrphanedLeafRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => req.Survey
            ? control.SurveyOrphanedLeavesAsync(req.TreeId, req.ResumeFrom, ct)
            : control.AuditOrphanedLeavesAsync(req.TreeId, req.ResumeFrom, ct));

    /// <inheritdoc />
    public override Task<TreeOrphanedLeafReport> RepairOrphanedLeaves(TreeAdminOrphanedLeafRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.RepairOrphanedLeavesAsync(req.TreeId, req.ResumeFrom, ct));

    /// <inheritdoc />
    public override Task<TreeWalMovePlan> PlanWalMove(TreeAdminWalMovePlanRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.PlanWalMoveAsync(req.TreeId, req.Partition, req.TargetProviderKey, ct));

    // verbs, which now start the matching operation and wait for it in-process.
    /// <inheritdoc />

    /// <inheritdoc />
    public override Task<TreeWalMoveReceipt> ReclaimMovedWalSource(TreeAdminWalReclaimRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ReclaimMovedWalSourceAsync(req.TreeId, req.Partition, req.SourceProviderKey, ct));

    /// <inheritdoc />
    public override Task<TreeViewCatalog> ListViews(TreeAdminViewListRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ListViewsAsync(ct));

    /// <inheritdoc />
    public override Task<TreeViewProviderCatalog> ListViewProviders(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ListViewProvidersAsync(req.TreeId, ct));

    /// <inheritdoc />
    /// <remarks>
    /// Each frame's chunk is appended through <see cref="ILatticeTreeAdmin.AppendBulkLoadAsync"/>
    /// at the chunk index the client chose, so a resumed stream that re-sends a chunk is the
    /// same idempotent no-op as a re-driven unary append, and each append is authorized by the
    /// facade exactly as the unary one is. The frames are processed one at a time and each is
    /// acknowledged before the next is read, so the server holds one chunk per stream.
    /// </remarks>
    public override async Task StreamBulkLoad(
        IAsyncStreamReader<TreeAdminBulkLoadStreamRequest> requestStream,
        IServerStreamWriter<TreeAdminBulkLoadStreamResponse> responseStream,
        ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(requestStream);
        ArgumentNullException.ThrowIfNull(responseStream);
        ArgumentNullException.ThrowIfNull(context);
        using var credentialScope = StampCallerCredential(context);
        using var activeTenantScope = StampActiveTenant(context);
        var cancellationToken = context.CancellationToken;

        try
        {
            if (!await requestStream.MoveNext(cancellationToken).ConfigureAwait(false))
            {
                throw new ArgumentException("The bulk-load stream ended before its opening frame named a tree and an operation.");
            }

            var frame = requestStream.Current ?? throw new ArgumentException("The bulk-load stream's opening frame is empty.");
            var treeId = frame.TreeId;
            var operationId = frame.OperationId;
            ArgumentException.ThrowIfNullOrEmpty(treeId);
            ArgumentException.ThrowIfNullOrEmpty(operationId);

            if (!frame.Resume)
            {
                await _control.BeginBulkLoadAsync(treeId, operationId, cancellationToken).ConfigureAwait(false);
            }

            await responseStream.WriteAsync(new TreeAdminBulkLoadStreamResponse { Opened = true }, cancellationToken).ConfigureAwait(false);

            string? previousKey = null;
            while (true)
            {
                if (!string.Equals(frame.TreeId, treeId, StringComparison.Ordinal)
                    || !string.Equals(frame.OperationId, operationId, StringComparison.Ordinal))
                {
                    throw new ArgumentException("Every frame of a bulk-load stream must name the tree and operation its opening frame named.");
                }

                if (frame.Entries is { Count: > 0 } entries)
                {
                    // The facade checks order within the chunk; across chunks of one stream
                    // only the stream can see it.
                    if (previousKey is not null && string.CompareOrdinal(entries[0].Key, previousKey) <= 0)
                    {
                        throw new BulkLoadOrderException(treeId, frame.ChunkIndex, entries[0].Key, previousKey);
                    }

                    var ack = await _control.AppendBulkLoadAsync(treeId, operationId, frame.ChunkIndex, entries, cancellationToken).ConfigureAwait(false);
                    previousKey = entries[^1].Key;
                    await responseStream.WriteAsync(new TreeAdminBulkLoadStreamResponse { Ack = ack }, cancellationToken).ConfigureAwait(false);
                }

                if (!await requestStream.MoveNext(cancellationToken).ConfigureAwait(false))
                {
                    break;
                }

                frame = requestStream.Current ?? throw new ArgumentException("A bulk-load stream frame is empty.");
            }

            var result = await _control.CommitBulkLoadAsync(treeId, operationId, cancellationToken).ConfigureAwait(false);
            await responseStream.WriteAsync(new TreeAdminBulkLoadStreamResponse { Result = result }, cancellationToken).ConfigureAwait(false);
        }
        catch (LatticeTenantAccessDeniedException exception)
        {
            // Named on its own so the tenant-denial contract gate sees the clause; the
            // mapping is the same PermissionDenied the shared ladder below applies.
            throw ToRpcException(exception, context);
        }
        catch (LatticeSaturatedException exception)
        {
            // Named on its own so the saturation contract gate sees the clause (#5723); the
            // shared ladder below maps it to ResourceExhausted.
            throw ToRpcException(exception, context);
        }
        catch (TimeoutException exception)
        {
            // Named on its own so the transient-fault contract gate sees the clause (#5742); the
            // shared ladder below maps it to DeadlineExceeded.
            throw ToRpcException(exception, context);
        }
        catch (LatticeWalQuiescingException exception)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            throw ToRpcException(exception, context);
        }
        catch (LatticeWriteFencedException exception)
        {
            // A cross-cluster write fence refused the write without committing it (#6611):
            // transient, so the retryable Unavailable, never a server error.
            throw ToRpcException(exception, context);
        }
        catch (LatticeTreePurgeSettlingException exception)
        {
            // A purge still settling refused the write without committing it (#6611):
            // transient, so the retryable Unavailable, never a server error.
            throw ToRpcException(exception, context);
        }
        catch (LatticeShuttingDownException exception)
        {
            // A silo shutting down refused the operation without committing it (#6611):
            // transient, so the retryable Unavailable, never a server error.
            throw ToRpcException(exception, context);
        }
        catch (OrleansMessageRejectionException exception)
        {
            // Named on its own so the transient-fault contract gate sees the clause (#5742); the
            // shared ladder below maps it to Unavailable.
            throw ToRpcException(exception, context);
        }
        catch (EnumerationAbortedException exception)
        {
            // Named on its own so the transient-fault contract gate sees the clause (#5742); the
            // shared ladder below maps it to Unavailable.
            throw ToRpcException(exception, context);
        }
        catch (Exception exception) when (exception is not RpcException)
        {
            throw ToRpcException(exception, context);
        }
    }

    /// <inheritdoc />
    public override Task<TreeViewStatus> CreateView(TreeAdminCreateViewRequest request, ServerCallContext context)
        => InvokeAsync(
            request,
            context,
            static (control, req, ct) =>
            {
                if (req.Payload.Length > LatticeRuntimeViewProjectionDescriptor.MaxPayloadBytes)
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(req.Payload),
                        req.Payload.Length,
                        $"A runtime projection payload cannot exceed {LatticeRuntimeViewProjectionDescriptor.MaxPayloadBytes} bytes.");
                }

                return control.CreateViewAsync(
                    req.ViewName,
                    req.SourceTreeId,
                    req.ProviderKey,
                    req.Payload,
                    ct);
            });

    /// <inheritdoc />
    public override Task<TreeViewStatus> GetViewStatus(TreeAdminViewRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetViewStatusAsync(req.ViewName, ct));

    /// <inheritdoc />

    /// <inheritdoc />

    /// <inheritdoc />
    public override Task<TreeAdminViewRequest> DropView(TreeAdminViewRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            // The facade drop is void; echo the request back as the completion ack
            // so the unary RPC carries a typed response.
            await control.DropViewAsync(req.ViewName, ct).ConfigureAwait(false);
            return req;
        });

    /// <inheritdoc />
    public override Task<TreeTagIndexCatalog> ListTagIndexes(TreeAdminTagIndexListRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ListTagIndexesAsync(ct));

    /// <inheritdoc />
    public override Task<TreeTagIndexStatus> GetTagIndexStatus(TreeAdminTagIndexRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetTagIndexStatusAsync(req.IndexName, ct));

    /// <inheritdoc />

    /// <inheritdoc />
    public override Task<TreeCompactionTriggerResult> TriggerShardCompaction(TreeAdminShardRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.TriggerShardCompactionAsync(req.TreeId, req.ShardIndex, ct));

    /// <inheritdoc />
    public override Task<TreeHistoryRetention> GetHistoryRetention(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.GetHistoryRetentionAsync(req.TreeId, ct));

    /// <inheritdoc />
    public override Task<TreeHistoryRetention> SetHistoryRetention(TreeAdminSetRetentionRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.SetHistoryRetentionAsync(req.TreeId, req.Mode, req.Window, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartStorageUsageRefresh(TreeAdminStorageUsageRefreshRequest request, ServerCallContext context)
        => InvokeAsync(StorageUsageOperations, request, context, static (operations, req, ct) =>
            operations.StartStorageUsageRefreshAsync(req.OperationId, ct));

    /// <inheritdoc />
    public override Task<TreeAdminStorageUsageOperationStatusResponse> GetStorageUsageRefreshStatus(TreeAdminStorageUsageOperationRequest request, ServerCallContext context)
        => InvokeAsync(StorageUsageOperations, request, context, static async (operations, req, ct) =>
            new TreeAdminStorageUsageOperationStatusResponse
            {
                Status = await operations.GetOperationStatusAsync(req.OperationId, ct).ConfigureAwait(false),
            });

    /// <inheritdoc />
    public override Task<LatticeOperationPage> ListStorageUsageRefreshes(LatticeOperationListRequest request, ServerCallContext context)
        => InvokeAsync(StorageUsageOperations, request, context, static (operations, req, ct) => operations.ListOperationsAsync(req, ct));

    /// <inheritdoc />
    public override Task<TreeAdminStorageUsageOperationStatusResponse> CancelStorageUsageRefresh(TreeAdminStorageUsageOperationRequest request, ServerCallContext context)
        => InvokeAsync(StorageUsageOperations, request, context, static async (operations, req, ct) =>
            new TreeAdminStorageUsageOperationStatusResponse
            {
                Status = await operations.CancelOperationAsync(req.OperationId, ct).ConfigureAwait(false),
            });

    /// <inheritdoc />
    public override Task<TreeWalReclamationReport> GetWalReclamation(TreeAdminTreeRequest request, ServerCallContext context)
        => InvokeAsync(WalReclamation, request, context, static (reclamation, req, ct) => reclamation.GetWalReclamationAsync(req.TreeId, ct));

    private ILatticeWalReclamation WalReclamation => _walReclamation
        ?? throw new RpcException(new Status(
            StatusCode.Unimplemented,
            "This host registers no ILatticeWalReclamation, so the WAL reclamation read is unavailable."));

    private ILatticeStorageUsageOperations StorageUsageOperations => _storageUsageOperations
        ?? throw new RpcException(new Status(
            StatusCode.Unimplemented,
            "This host registers no ILatticeStorageUsageOperations, so the accept-then-poll storage-usage refresh RPCs are unavailable."));

    /// <inheritdoc />
    public override Task<AuthSchemeAdvertisement> GetAuthScheme(AuthSchemeAdvertisementRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        // Unauthenticated by design (the interceptor exempts this method), so no
        // credential is bridged and only the public advertisement is returned.
        return Task.FromResult(_authSchemeSource.GetAdvertisement());
    }

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartViewRebuild(TreeAdminViewRequest request, ServerCallContext context)
        => InvokeOperationsAsync(request, context, static (ops, req, ct) => ops.StartViewRebuildAsync(req.ViewName, req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartViewReconcile(TreeAdminViewRequest request, ServerCallContext context)
        => InvokeOperationsAsync(request, context, static (ops, req, ct) => ops.StartViewReconcileAsync(req.ViewName, req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartTagIndexReconcile(TreeAdminTagIndexRequest request, ServerCallContext context)
        => InvokeOperationsAsync(request, context, static (ops, req, ct) => ops.StartTagIndexReconcileAsync(req.IndexName, req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartWalMove(TreeAdminWalMoveExecuteRequest request, ServerCallContext context)
        => InvokeOperationsAsync(request, context, static (ops, req, ct) =>
            ops.StartWalMoveAsync(req.TreeId, req.Partition, req.TargetProviderKey, req.Options, req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartOrphanedLeavesAudit(TreeAdminOrphanedLeafRequest request, ServerCallContext context)
        => InvokeOperationsAsync(request, context, static (ops, req, ct) => ops.StartOrphanedLeavesAuditAsync(req.TreeId, req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartOrphanedLeavesRepair(TreeAdminOrphanedLeafRequest request, ServerCallContext context)
        => InvokeOperationsAsync(request, context, static (ops, req, ct) => ops.StartOrphanedLeavesRepairAsync(req.TreeId, req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<TreeAdminOperationStatusResponse> GetTreeAdminOperationStatus(TreeAdminOperationRequest request, ServerCallContext context)
        => InvokeOperationsAsync(request, context, static async (ops, req, ct) =>
            new TreeAdminOperationStatusResponse { Status = await ops.GetOperationStatusAsync(req.OperationId, ct).ConfigureAwait(false) });

    /// <inheritdoc />
    public override Task<LatticeOperationPage> ListTreeAdminOperations(LatticeOperationListRequest request, ServerCallContext context)
        => InvokeOperationsAsync(request, context, static (ops, req, ct) => ops.ListOperationsAsync(req, ct));

    /// <inheritdoc />
    public override Task<TreeAdminOperationStatusResponse> CancelTreeAdminOperation(TreeAdminOperationRequest request, ServerCallContext context)
        => InvokeOperationsAsync(request, context, static async (ops, req, ct) =>
            new TreeAdminOperationStatusResponse { Status = await ops.CancelOperationAsync(req.OperationId, ct).ConfigureAwait(false) });

    private Task<TResponse> InvokeAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeTreeAdmin, TRequest, CancellationToken, Task<TResponse>> handler)
        => InvokeAsync(_control, request, context, handler);

    private Task<TResponse> InvokeOperationsAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeTreeAdminOperations, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        if (_operations is not { } operations)
        {
            throw new RpcException(new Status(
                StatusCode.Unimplemented,
                "The accept-then-poll tree-administration operations are not registered on this host."));
        }

        return InvokeAsync(operations, request, context, handler);
    }

    private async Task<TResponse> InvokeAsync<TFacade, TRequest, TResponse>(
        TFacade facade,
        TRequest request,
        ServerCallContext context,
        Func<TFacade, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        using var credentialScope = StampCallerCredential(context);
        using var activeTenantScope = StampActiveTenant(context);

        try
        {
            return await handler(facade, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (LatticeTenantAccessDeniedException exception)
        {
            // Named on its own so the tenant-denial contract gate sees the clause; the
            // mapping is the same PermissionDenied the shared ladder below applies.
            throw ToRpcException(exception, context);
        }
        catch (LatticeSaturatedException exception)
        {
            // Named on its own so the saturation contract gate sees the clause (#5723); the
            // shared ladder below maps it to ResourceExhausted.
            throw ToRpcException(exception, context);
        }
        catch (TimeoutException exception)
        {
            // Named on its own so the transient-fault contract gate sees the clause (#5742); the
            // shared ladder below maps it to DeadlineExceeded.
            throw ToRpcException(exception, context);
        }
        catch (LatticeWalQuiescingException exception)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            throw ToRpcException(exception, context);
        }
        catch (LatticeWriteFencedException exception)
        {
            // A cross-cluster write fence refused the write without committing it (#6611):
            // transient, so the retryable Unavailable, never a server error.
            throw ToRpcException(exception, context);
        }
        catch (LatticeTreePurgeSettlingException exception)
        {
            // A purge still settling refused the write without committing it (#6611):
            // transient, so the retryable Unavailable, never a server error.
            throw ToRpcException(exception, context);
        }
        catch (LatticeShuttingDownException exception)
        {
            // A silo shutting down refused the operation without committing it (#6611):
            // transient, so the retryable Unavailable, never a server error.
            throw ToRpcException(exception, context);
        }
        catch (OrleansMessageRejectionException exception)
        {
            // Named on its own so the transient-fault contract gate sees the clause (#5742); the
            // shared ladder below maps it to Unavailable.
            throw ToRpcException(exception, context);
        }
        catch (EnumerationAbortedException exception)
        {
            // Named on its own so the transient-fault contract gate sees the clause (#5742); the
            // shared ladder below maps it to Unavailable.
            throw ToRpcException(exception, context);
        }
        catch (Exception exception) when (exception is not RpcException)
        {
            throw ToRpcException(exception, context);
        }
    }

    /// <summary>
    /// Translates a facade fault into the status the binding reports, shared by the unary
    /// handlers and the streamed bulk load so every RPC answers the same fault the same way.
    /// The arms are tested in order, most specific first.
    /// </summary>
    private RpcException ToRpcException(Exception exception, ServerCallContext context)
    {
        switch (exception)
        {
            case OperationCanceledException when context.CancellationToken.IsCancellationRequested:
                return new RpcException(new Status(StatusCode.Cancelled, "The tree-administration control-API request was cancelled."));
            case OperationCanceledException:
                // The caller did not cancel: a grain message expired inside the cluster before it
                // was placed or answered (a grain turn held past the message's lifetime). Like a
                // grain-call timeout the outcome is unknown and retryable, never Cancelled, which a
                // client reads as its own cancellation and does not retry.
                _logger.LogWarning(exception, "Api.TreeAdmin: gRPC call to {Method} expired inside the cluster; outcome unknown.", context.Method);
                return new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
            case LatticeAuthorizationDeniedException ex:
                return new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
            case LatticeTreeOwnershipDeniedException ex:
                return new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
            case KeyNotFoundException ex:
                return new RpcException(new Status(StatusCode.NotFound, ex.Message));
            case TreeNotEmptyException ex:
                // The bulk-load target already carries data: a distinct precondition
                // failure, surfaced as FailedPrecondition so a client can tell it apart
                // from a bad argument and retry against a fresh tree.
                return new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
            case BulkLoadOrderException ex:
                // An out-of-order chunk is a caller-side contract breach: the keys within
                // the chunk were not strictly ascending. InvalidArgument mirrors the
                // local ArgumentException mapping.
                return new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
            case LatticeSaturatedException saturatedEx:
                // Storage back-pressure is a deliberate "busy, retry later" refusal (#5723):
                // report the retryable ResourceExhausted, not the precondition arm below. A
                // transient storage fault (#6863) is retryable too, but its write may have landed.
                return new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? "A transient storage fault failed the request, so the outcome of any write it made is unknown: it may have been applied. Retry after a short backoff." : "The store is busy (storage back-pressure) and the request was refused. Retry after a short backoff."));
            case LatticeReservedTreeNamespaceException ex:
                // A reserved, internally-composed tree id is a caller-side error, not a
                // precondition: it derives from InvalidOperationException, so it is matched
                // ahead of that arm and mapped to InvalidArgument like the data API (#6819).
                return new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
            case LatticeWalQuiescingException:
                // A WAL shard quiesced for a placement move refused the write without committing
                // it (#5800). It derives from InvalidOperationException, so it is matched before
                // the precondition arm below: transient and self-healing, hence the retryable Unavailable.
                _logger.LogWarning(exception, "Api.TreeAdmin: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
                return new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
            case LatticeWriteFencedException:
                // A cross-cluster saga (for example a restore) holds the tree's write fence and
                // refused the write without committing it (#6611). It derives from
                // InvalidOperationException, so it is matched before the precondition arm below:
                // the fence lifts at the saga's decision or its cutover deadline, hence Unavailable.
                _logger.LogWarning(exception, "Api.TreeAdmin: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
                return new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
            case LatticeTreePurgeSettlingException:
                // A purge still holds the tree id and refused the write without committing it
                // (#6611, #5458). The purge tail settles within about a minute, so Unavailable
                // rather than the non-retryable precondition arm below.
                _logger.LogWarning(exception, "Api.TreeAdmin: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
                return new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
            case LatticeShuttingDownException:
                // The serving silo is draining for shutdown and refused the operation without
                // committing it (#6611). Unavailable lets the client fail over or retry later.
                _logger.LogWarning(exception, "Api.TreeAdmin: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
                return new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
            case InvalidOperationException ex:
                // A precondition failure surfaced by the composed facade. The message
                // is safe and actionable (no secrets), so surface it as
                // FailedPrecondition instead of the opaque Internal below.
                return new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
            case ArgumentException ex:
                return new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));

            // A fail-closed tenant resolution: the caller has no valid active tenant,
            // or may not act as the one it asserted. That is an authorization outcome,
            // not a server fault, so it must not fall through to Internal below - which
            // would replace the actionable reason with a generic message and invite a
            // client to retry a decision that will never change.
            case LatticeTenantAccessDeniedException ex:
                return new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));

            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            case TimeoutException:
                _logger.LogWarning(exception, "Api.TreeAdmin: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
                return new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));

            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            case OrleansMessageRejectionException:
                _logger.LogWarning(exception, "Api.TreeAdmin: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
                return new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));

            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            case EnumerationAbortedException:
                _logger.LogWarning(exception, "Api.TreeAdmin: gRPC call to {Method} lost a remote enumeration.", context.Method);
                return new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
            default:
                _logger.LogError(exception, "Api.TreeAdmin: gRPC call to {Method} failed.", context.Method);
                return new RpcException(new Status(StatusCode.Internal, "The tree-administration control-API request failed."));
        }
    }
}
