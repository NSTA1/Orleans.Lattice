using Orleans.Lattice.Backup;

namespace Orleans.Lattice.Api.Backup;

/// <summary>
/// Transport-agnostic backup / restore control facade. Every transport binding
/// (the gRPC service and the Orleans.Lattice.Api.Mcp MCP server) is a thin
/// adapter over this single surface, so the control semantics - authorization, chain walking,
/// safe deletion, and bounded-memory enumeration - are written and tested once
/// and no transport concern leaks into the control logic.
/// </summary>
/// <remarks>
/// Every operation authorizes through the backup access gate fail-closed
/// <i>before</i> it touches
/// data: a capture / incremental / restore authorizes its target scope, and a
/// list / describe / delete authorizes the scope carried by each manifest. List
/// and artifact export are streamed as <see cref="IAsyncEnumerable{T}"/> so a
/// large catalog or artifact enumerates with bounded memory rather than being
/// materialized whole.
/// </remarks>
public interface ILatticeBackupControl
{
    /// <summary>
    /// Registers (or updates) a recurring backup schedule for the request's
    /// scope, after authorizing the scope fail-closed with the same grant a
    /// capture requires. Each scheduled cycle captures a full or incremental
    /// backup per <see cref="LatticeBackupScheduleRequest.Incremental"/> at the
    /// request's interval (clamped up to the scheduler minimum when smaller),
    /// overriding the configured schedule cadence for the chosen kind.
    /// Idempotent.
    /// </summary>
    /// <param name="request">The schedule request. Must not be <c>null</c>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is <c>null</c>.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to back up the scope.</exception>
    Task ScheduleBackupAsync(
        LatticeBackupScheduleRequest request,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Removes a runtime recurring backup schedule for <paramref name="scope"/>,
    /// after authorizing the scope fail-closed with the same grant a capture
    /// requires. Idempotent.
    /// </summary>
    /// <param name="scope">The scope whose schedule should be removed. Must not be <c>null</c>.</param>
    /// <param name="incremental"><c>true</c> to remove the incremental schedule, <c>false</c> for the full schedule.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="ArgumentNullException"><paramref name="scope"/> is <c>null</c>.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to back up the scope.</exception>
    Task CancelScheduleAsync(
        BackupScopeSelector scope,
        bool incremental,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Lists the catalogued backups as a deterministic, cursor-resumable page
    /// ordered by the request's catalog order, hiding any manifest whose scope the caller may not
    /// read. Pass the previous page's
    /// <see cref="BackupCatalogPage.NextPageToken"/> to continue.
    /// </summary>
    /// <param name="request">Paging request. Must not be <c>null</c>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>One page of manifests plus a continuation cursor.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is <c>null</c>.</exception>
    Task<BackupCatalogPage> ListBackupsAsync(
        BackupCatalogRequest request,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Streams every catalogued backup the caller may read, in backup-id order,
    /// with bounded memory. The raw-enumeration analog of
    /// <see cref="ListBackupsAsync"/> for a consumer that wants to drain the
    /// whole catalog without managing a page cursor.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An async stream of manifests, ordered by backup id.</returns>
    IAsyncEnumerable<BackupManifest> StreamBackupsAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Describes a single backup and its base-first restore chain, or
    /// <see langword="null"/> when no backup with the id exists. Authorizes the
    /// backup's scope fail-closed before walking the chain.
    /// </summary>
    /// <param name="backupId">The backup id. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The manifest and its ordered ancestor chain, or <see langword="null"/> when absent.</returns>
    /// <exception cref="ArgumentException"><paramref name="backupId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to read the backup's scope.</exception>
    Task<BackupChainDescription?> DescribeBackupAsync(
        string backupId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes a backup: removes its manifest from the catalog and the sink and
    /// deletes only the artifacts it owns that are not shared with any other
    /// retained manifest. Authorizes the backup's scope fail-closed before
    /// deleting anything. Returns <see langword="true"/> when a backup was
    /// removed, <see langword="false"/> when none existed, or when the backup was
    /// listed again before the delete finished - a capture of identical content
    /// or a catalog rebuild, once the delete's reservation of the id had run out -
    /// and so was kept. The catalog row goes first and the sink manifest last, so
    /// a retry of a delete that was interrupted part-way finds the sink manifest
    /// and finishes it; a delete that cannot confirm its reservation of the id
    /// with the scope's scheduler stops with a <see cref="TimeoutException"/> and
    /// is retried the same way.
    /// </summary>
    /// <param name="backupId">The backup id. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true"/> when a backup was deleted; otherwise <see langword="false"/>.</returns>
    /// <exception cref="ArgumentException"><paramref name="backupId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to delete the backup's scope.</exception>
    Task<bool> DeleteBackupAsync(
        string backupId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reverts a shadow-cutover restore, after authorizing the target scope
    /// fail-closed. Idempotent.
    /// </summary>
    /// <param name="restore">The shadow-cutover restore result to revert. Must not be <c>null</c>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="ArgumentNullException"><paramref name="restore"/> is <c>null</c>.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to restore the target scope.</exception>
    Task RevertRestoreAsync(
        LatticeRestoreResult restore,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Streams one of a backup's manifest-declared artifacts back chunk-wise,
    /// with bounded memory, after authorizing the backup's scope fail-closed and
    /// verifying the artifact belongs to the backup.
    /// </summary>
    /// <param name="backupId">The owning backup id. Must not be <c>null</c> or empty.</param>
    /// <param name="artifactId">The artifact id to export. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The ordered chunk stream of the artifact bytes.</returns>
    /// <exception cref="ArgumentException"><paramref name="backupId"/> or <paramref name="artifactId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="KeyNotFoundException">No backup with <paramref name="backupId"/> exists, or it does not reference <paramref name="artifactId"/>.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to read the backup's scope.</exception>
    IAsyncEnumerable<ReadOnlyMemory<byte>> ExportArtifactAsync(
        string backupId,
        string artifactId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Builds an inventory summary of every backup the caller may read - absolute
    /// counts, byte totals, per-kind counts, and oldest / newest timestamps from
    /// the durable catalog, plus the process-lifetime failure and bytes-reclaimed
    /// tallies from the in-memory metric registry. A manifest whose scope the
    /// caller may not read is excluded from the counts.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The catalog-wide inventory report.</returns>
    Task<BackupInventoryReport> GetInventoryAsync(
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads a single scope's schedule and last-run status, or
    /// <see langword="null"/> when the scope has no registered schedule and no
    /// catalogued backup. Authorizes the scope's read grant fail-closed before
    /// returning anything.
    /// </summary>
    /// <param name="scope">The scope to describe. Must not be <c>null</c>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The scope's status, or <see langword="null"/> when the scope is unknown.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="scope"/> is <c>null</c>.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to read the scope.</exception>
    Task<BackupScopeStatus?> GetScopeStatusAsync(
        BackupScopeSelector scope,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Probes, with <b>no side effects</b>, which backup / restore operations the
    /// current caller may perform over <paramref name="scope"/>. Runs the same
    /// fail-closed backup access gate the real operations use but reads, captures,
    /// restores, and deletes nothing, reporting each capability as an
    /// allowed / denied flag. Unlike every other operation on this facade it never
    /// throws <see cref="LatticeAuthorizationDeniedException"/>: a denial is
    /// reported as a <see langword="false"/> flag, default-deny, so a management
    /// UI can grey out controls the caller cannot use. The reported flags are
    /// advisory; the server still authorizes each real operation on attempt.
    /// </summary>
    /// <param name="scope">The scope to probe. Must not be <c>null</c>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The caller's allowed-operation set for <paramref name="scope"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="scope"/> is <c>null</c>.</exception>
    Task<BackupScopeCapabilities> ProbeCapabilitiesAsync(
        BackupScopeSelector scope,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reports whether periodic backup-health monitoring is available on this
    /// deployment, which is true only when the configured backup sink is durable
    /// and external (<see cref="ILatticeBackupSink.IsDurable"/>). With the ephemeral
    /// in-cluster sink the payload lives in the same cluster that a disaster would
    /// destroy, so health verification is pointless and the monitor is inert; a
    /// management UI uses this flag to hide or disable the health column and the
    /// per-backup health controls. Never authorizes and never throws - it is an
    /// advisory capability flag.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true"/> when the sink is durable and monitoring applies; otherwise <see langword="false"/>.</returns>
    Task<bool> IsHealthMonitoringAvailableAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads the latest stored health report for the backup identified by
    /// <paramref name="backupId"/>, or <see langword="null"/> when no verification has
    /// run for it yet. Authorizes the backup's scope fail-closed before returning
    /// anything.
    /// </summary>
    /// <param name="backupId">The backup id. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The latest stored health report, or <see langword="null"/> when none exists.</returns>
    /// <exception cref="ArgumentException"><paramref name="backupId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to read the backup's scope.</exception>
    Task<BackupHealthReport?> GetBackupHealthAsync(
        string backupId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Overrides the per-backup health-monitor configuration (whether the periodic
    /// monitor verifies the backup and at what cadence) for the backup identified by
    /// <paramref name="backupId"/>. Authorizes the backup's scope fail-closed before
    /// writing. The override takes effect on the monitor's next sweep.
    /// </summary>
    /// <param name="backupId">The backup id. Must not be <c>null</c> or empty.</param>
    /// <param name="config">The per-backup monitor configuration. Must not be <c>null</c>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="ArgumentException"><paramref name="backupId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="config"/> is <c>null</c>.</exception>
    /// <exception cref="KeyNotFoundException">No backup with <paramref name="backupId"/> exists in the catalog.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to read the backup's scope.</exception>
    Task ConfigureBackupHealthAsync(
        string backupId,
        BackupHealthConfig config,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads the effective per-backup health-monitor configuration for the backup
    /// identified by <paramref name="backupId"/>: the override last stored with
    /// <see cref="ConfigureBackupHealthAsync"/>, or, when none was stored, the
    /// deployment default every backup is auto-enrolled with (monitored when the
    /// cluster-wide monitor is enabled, at its default interval). Returns
    /// <see langword="null"/> when no backup with the id exists. Authorizes the
    /// backup's scope fail-closed, with the same grant as
    /// <see cref="ConfigureBackupHealthAsync"/>, before returning anything.
    /// </summary>
    /// <param name="backupId">The backup id. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The backup's effective monitor configuration, or <see langword="null"/> when the backup does not exist.</returns>
    /// <exception cref="ArgumentException"><paramref name="backupId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to read the backup's scope.</exception>
    Task<BackupHealthConfig?> GetBackupHealthConfigAsync(
        string backupId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Registers (or updates) a named, recurring backup-set schedule and returns
    /// its status (issue #6067). Every interval one backup set is captured over
    /// the schedule's trees - cross-tree consistent by default - and the
    /// schedule's own retention prunes whole sets. Re-registering with an
    /// unchanged interval keeps the timing of the next run. The name is tenant
    /// local, and the caller must hold the backup grant over every tree the set
    /// captures; a schedule over all trees that also captures trees created
    /// later requires the backup grant over the whole tenant (or, for the default
    /// tenant, the whole cluster), because a reminder runs with no caller to
    /// authorize a new tree against.
    /// </summary>
    /// <param name="request">The schedule request. Must not be <c>null</c>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The schedule's status.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is <c>null</c>.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to back up a tree the set captures.</exception>
    /// <exception cref="NotSupportedException">The implementation does not support backup-set schedules.</exception>
    Task<BackupSetScheduleStatus> ScheduleBackupSetAsync(
        LatticeBackupSetScheduleRequest request,
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This backup control does not support backup-set schedules.");

    /// <summary>
    /// Pauses a backup-set schedule: no further run starts until it is scheduled
    /// again, while its retained sets stay restorable and held from per-tree
    /// retention. Authorized like <see cref="ScheduleBackupSetAsync"/>. Idempotent.
    /// </summary>
    /// <param name="name">The schedule's name. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true"/> when the schedule exists; otherwise <see langword="false"/>.</returns>
    /// <exception cref="ArgumentException"><paramref name="name"/> is not a valid schedule name.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to back up a tree the set captures, or no schedule has the name and the caller lacks the tenant-wide (or cluster-wide) backup grant; the two are deliberately indistinguishable.</exception>
    /// <exception cref="NotSupportedException">The implementation does not support backup-set schedules.</exception>
    Task<bool> CancelBackupSetScheduleAsync(
        string name,
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This backup control does not support backup-set schedules.");

    /// <summary>
    /// Removes a backup-set schedule: stops it, lifts its retention holds and
    /// forgets it. With <paramref name="deleteRetainedSets"/> set it first deletes
    /// the backups of its retained sets that no other schedule holds and no other
    /// capture has since taken over; otherwise those backups stay catalogued as
    /// ordinary backups. Authorized like <see cref="ScheduleBackupSetAsync"/>.
    /// </summary>
    /// <param name="name">The schedule's name. Must not be <c>null</c> or empty.</param>
    /// <param name="deleteRetainedSets">Whether to delete the retained sets' backups.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true"/> when a schedule was removed; otherwise <see langword="false"/>.</returns>
    /// <exception cref="ArgumentException"><paramref name="name"/> is not a valid schedule name.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to back up a tree the set captures, or no schedule has the name and the caller lacks the tenant-wide (or cluster-wide) backup grant; the two are deliberately indistinguishable.</exception>
    /// <exception cref="NotSupportedException">The implementation does not support backup-set schedules.</exception>
    Task<bool> RemoveBackupSetScheduleAsync(
        string name,
        bool deleteRetainedSets,
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This backup control does not support backup-set schedules.");

    /// <summary>
    /// Reads a backup-set schedule's status - configuration, member trees, next
    /// run, recent runs and retained sets - or <see langword="null"/> when no
    /// schedule has the name. Authorized like <see cref="ScheduleBackupSetAsync"/>.
    /// </summary>
    /// <param name="name">The schedule's name. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The schedule's status, or <see langword="null"/>.</returns>
    /// <exception cref="ArgumentException"><paramref name="name"/> is not a valid schedule name.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to back up a tree the set captures, or no schedule has the name and the caller lacks the tenant-wide (or cluster-wide) backup grant; the two are deliberately indistinguishable.</exception>
    /// <exception cref="NotSupportedException">The implementation does not support backup-set schedules.</exception>
    Task<BackupSetScheduleStatus?> GetBackupSetScheduleStatusAsync(
        string name,
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This backup control does not support backup-set schedules.");

    /// <summary>
    /// Reads only the live progress of a backup-set schedule's in-flight run - the
    /// lightweight counterpart of <see cref="GetBackupSetScheduleStatusAsync"/> for
    /// polling a run, which omits the schedule's member trees, recent runs and
    /// retained sets. Authorized like <see cref="ScheduleBackupSetAsync"/>.
    /// </summary>
    /// <param name="name">The schedule's name. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>
    /// The in-flight run's progress, or <see langword="null"/> when the schedule
    /// exists but no run is in flight (read the status for the run it recorded).
    /// </returns>
    /// <exception cref="ArgumentException"><paramref name="name"/> is not a valid schedule name.</exception>
    /// <exception cref="KeyNotFoundException">No schedule has the name.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to back up a tree the set captures, or no schedule has the name and the caller lacks the tenant-wide (or cluster-wide) backup grant; the two are deliberately indistinguishable.</exception>
    /// <exception cref="NotSupportedException">The implementation does not support backup-set schedule progress reads.</exception>
    Task<BackupSetScheduleRunProgress?> GetBackupSetScheduleProgressAsync(
        string name,
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This backup control does not support backup-set schedules.");

    /// <summary>
    /// Lists the backup-set schedules of the caller's tenant that the caller is
    /// authorized to read, in name order. A schedule the caller may not read is
    /// omitted rather than failing the listing.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The schedules' statuses.</returns>
    /// <exception cref="NotSupportedException">The implementation does not support backup-set schedules.</exception>
    Task<IReadOnlyList<BackupSetScheduleStatus>> ListBackupSetSchedulesAsync(
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This backup control does not support backup-set schedules.");

    /// <summary>
    /// Starts one run of a backup-set schedule now, without waiting for it.
    /// Returns <see langword="false"/> when a run is already in flight, which the
    /// request joins rather than stacking a second. Authorized like
    /// <see cref="ScheduleBackupSetAsync"/>; follow the run through
    /// <see cref="GetBackupSetScheduleStatusAsync"/>.
    /// </summary>
    /// <param name="name">The schedule's name. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true"/> when a run was started.</returns>
    /// <exception cref="ArgumentException"><paramref name="name"/> is not a valid schedule name.</exception>
    /// <exception cref="KeyNotFoundException">No schedule has the name.</exception>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to back up a tree the set captures, or no schedule has the name and the caller lacks the tenant-wide (or cluster-wide) backup grant; the two are deliberately indistinguishable.</exception>
    /// <exception cref="NotSupportedException">The implementation does not support backup-set schedules.</exception>
    Task<bool> RunBackupSetScheduleNowAsync(
        string name,
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This backup control does not support backup-set schedules.");
}
