using Orleans.Lattice.Operations;

namespace Orleans.Lattice.Backup;

/// <summary>
/// The default <see cref="ILatticeBackupCatalogScrubService"/>. Enumerates the
/// catalog, probes the sink for each row's resolvability, collects the orphans,
/// and - only when pruning is opted into - removes each orphan row. The removal
/// pass runs inside a single <see cref="LatticeAccessGateContext.EnterSystemOrigin"/>
/// scope so the reserved <c>sys-backup-catalog</c> tree accepts the
/// infrastructure-authored deletes; the read-only probe pass needs no such scope
/// because the sink enters its own system-origin scope for the reserved
/// <c>sys-backup-store</c> tree.
/// </summary>
internal sealed class LatticeBackupCatalogScrubService(
    ILatticeBackupCatalogStore catalog,
    ILatticeBackupSink sink,
    IBackupPublicationGate? publicationGate = null,
    TimeSpan? walkRetryBackoff = null) : ILatticeBackupCatalogScrubService
{
    internal const int MaxCatalogWalkAttempts = 5;

    private readonly TimeSpan _walkRetryBackoff = walkRetryBackoff ?? TimeSpan.FromSeconds(5);

    private readonly ILatticeBackupCatalogStore _catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
    private readonly ILatticeBackupSink _sink = sink ?? throw new ArgumentNullException(nameof(sink));

    // The removal runs under the orphan's per-id hold (issue #5418), and re-probes
    // there: a capture that republished the id since the read pass made it
    // resolvable again, and its row stays.
    private readonly IBackupPublicationGate _publicationGate =
        publicationGate ?? new DirectBackupPublicationGate(new BackupPublisher(catalog!, sink!));

    /// <inheritdoc />
    public async Task<BackupCatalogScrubReport> ScrubAsync(
        bool pruneOrphans = false,
        CancellationToken cancellationToken = default)
    {
        long scanned = 0;
        var orphans = new List<BackupManifest>();

        // Tracked-operation progress (#4125). The catalog is streamed, so the row
        // count is unknown until the walk ends and no total is invented.
        var progress = LatticeOperationProgress.Current;
        if (progress is not null)
        {
            await progress.ReportAsync(
                BackupOperationPhases.ScrubbingCatalog, 0, null, BackupOperationUnits.Manifests).ConfigureAwait(false);
        }

        // Read pass: collect every catalog row whose sink payload is unresolvable.
        // The catalog is drained first so the (possibly destructive) second pass
        // does not mutate the collection being enumerated.
        //
        // A catalog leaf whose WAL replay outlasts its wait budget throws a
        // TimeoutException while the replay keeps running (issue #6493), and a
        // read of the catalog or the sink abandoned under WAL saturation throws the
        // retryable LatticeSaturatedException (issue #6531). Either way the walk
        // restarts after a backoff and skips the rows it already probed; only an
        // exhausted bound fails the scrub. A row counts as probed only once its
        // probe returns, so a probe that faulted is re-run rather than skipped.
        var probed = new HashSet<string>(StringComparer.Ordinal);
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await foreach (var manifest in _catalog.ListAsync(cancellationToken).ConfigureAwait(false))
                {
                    if (probed.Contains(manifest.Id))
                    {
                        continue;
                    }

                    var resolution = await _sink.ProbeAsync(manifest.Id, cancellationToken).ConfigureAwait(false);
                    probed.Add(manifest.Id);
                    scanned++;

                    if (!resolution.IsResolvable)
                    {
                        orphans.Add(manifest);
                    }

                    if (progress is not null)
                    {
                        await progress.ReportAsync(
                            BackupOperationPhases.ScrubbingCatalog, scanned, null, BackupOperationUnits.Manifests)
                            .ConfigureAwait(false);
                    }
                }

                break;
            }
            catch (Exception ex) when (ex is TimeoutException or LatticeSaturatedException
                && attempt < MaxCatalogWalkAttempts && !cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(_walkRetryBackoff * attempt, cancellationToken).ConfigureAwait(false);
            }
        }

        long removed = 0;
        if (pruneOrphans && orphans.Count > 0)
        {
            if (progress is not null)
            {
                await progress.ReportAsync(
                    BackupOperationPhases.PruningOrphans, 0, orphans.Count, BackupOperationUnits.Manifests)
                    .ConfigureAwait(false);
            }

            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                long visited = 0;
                foreach (var orphan in orphans)
                {
                    if (await _publicationGate.RetireAsync(orphan, BackupRetireKind.OrphanRow, cancellationToken)
                            .ConfigureAwait(false))
                    {
                        removed++;
                    }

                    // Every orphan visited counts, removed or already gone, so the
                    // count reaches the total.
                    if (progress is not null)
                    {
                        await progress.ReportAsync(
                            BackupOperationPhases.PruningOrphans, ++visited, orphans.Count, BackupOperationUnits.Manifests)
                            .ConfigureAwait(false);
                    }
                }
            }
        }

        return new BackupCatalogScrubReport(
            scannedCount: scanned,
            orphanCount: orphans.Count,
            removedCount: removed,
            pruned: pruneOrphans,
            orphanBackupIds: orphans.Select(o => o.Id).ToList());
    }
}
