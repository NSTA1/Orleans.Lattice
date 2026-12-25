using System.Security.Cryptography;
using System.Text;
using Orleans.Lattice.Operations;
using Orleans.Serialization;

namespace Orleans.Lattice.Backup;

/// <summary>
/// The default <see cref="ILatticeBackupHealthService"/>. Verifies a backup in two
/// stages: it reuses <see cref="ILatticeBackupSink.ProbeAsync"/> for the cheap
/// presence signal (is the manifest present, and which referenced artifacts are
/// missing or uncommitted), then downloads every <i>present</i> artifact and
/// re-hashes its streamed content against the
/// <see cref="BackupContentDescriptor.ContentHash"/> the manifest recorded at
/// capture time, so silent bit-rot or an out-of-band edit is caught in addition to
/// a deletion. Missing artifacts are not downloaded (the probe already classified
/// them), so the extra cost over the probe is one streamed hash per present
/// artifact.
/// <para>
/// For a backup of a <b>replicated</b> tree the local verdict is not the whole
/// story: a coordinated restore resolves the same manifest chain from every
/// cluster's own sink, so a backup that is locally intact but sits in a sink no
/// peer can read is not a usable restore point. The service therefore reads the
/// most recent cross-cluster verdict from <see cref="IBackupSinkSharingProbe"/> -
/// a cached value, never fresh I/O, because sink sharing is a slow-moving
/// deployment fact refreshed once per health sweep - and downgrades an otherwise
/// healthy replicated-tree backup to <see cref="BackupHealthStatus.Warning"/> with
/// a reason naming the peers.
/// </para>
/// <para>
/// An increment that lacks changes of counters, sets or maps (issue #7106) is a
/// <see cref="BackupHealthStatus.Warning"/>, too. Only the backup itself is read, not the ones below it.
/// </para>
/// </summary>
internal sealed class LatticeBackupHealthService(
    ILatticeBackupSink sink,
    IBackupSinkSharingProbe? sharingProbe = null,
    IReplicatedTreeMembership? membership = null,
    Serializer? serializer = null) : ILatticeBackupHealthService
{
    private readonly ILatticeBackupSink _sink = sink ?? throw new ArgumentNullException(nameof(sink));

    /// <inheritdoc />
    public async Task<BackupHealthReport> VerifyAsync(string backupId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(backupId);

        var checkedAt = DateTimeOffset.UtcNow;

        var resolution = await _sink.ProbeAsync(backupId, cancellationToken).ConfigureAwait(false);
        if (!resolution.ManifestPresent)
        {
            return new BackupHealthReport(
                backupId,
                BackupHealthStatus.Missing,
                manifestPresent: false,
                missingArtifactIds: Array.Empty<string>(),
                hashMismatchArtifactIds: Array.Empty<string>(),
                checkedAt,
                $"The backup manifest '{backupId}' is absent from the durable sink; the backup cannot be resolved or restored.");
        }

        var manifest = await _sink.ReadManifestAsync(backupId, cancellationToken).ConfigureAwait(false);
        if (manifest is null)
        {
            // Raced with a concurrent delete between the probe and the manifest
            // read: treat it as missing rather than crash.
            return new BackupHealthReport(
                backupId,
                BackupHealthStatus.Missing,
                manifestPresent: false,
                missingArtifactIds: Array.Empty<string>(),
                hashMismatchArtifactIds: Array.Empty<string>(),
                checkedAt,
                $"The backup manifest '{backupId}' disappeared from the durable sink during verification; the backup cannot be resolved.");
        }

        var missing = resolution.MissingArtifactIds;
        var missingSet = new HashSet<string>(missing, StringComparer.Ordinal);

        // Tracked-operation progress (#4125): every distinct artifact the manifest
        // references counts as one checked unit, present (re-hashed) or missing
        // (classified by the probe), so the count reaches the total.
        var progress = LatticeOperationProgress.Current;
        long artifactTotal = 0;
        long artifactsChecked = 0;
        if (progress is not null)
        {
            artifactTotal = CountDistinctArtifacts(manifest);
            await progress.ReportAsync(
                BackupOperationPhases.Verifying, 0, artifactTotal, BackupOperationUnits.Artifacts).ConfigureAwait(false);
        }

        // Hash-verify only the artifacts the probe reported as present; a missing
        // artifact is already classified and downloading it would be pointless.
        var mismatches = new List<string>();
        var lacking = new MissingChanges();
        var verifiedHashes = new Dictionary<string, string>(StringComparer.Ordinal);
        HashSet<string>? counted = progress is null ? null : new HashSet<string>(StringComparer.Ordinal);
        foreach (var descriptor in manifest.ContentDescriptors)
        {
            if (counted is not null && !counted.Add(descriptor.ArtifactId))
            {
                continue;
            }

            if (!missingSet.Contains(descriptor.ArtifactId) && !verifiedHashes.ContainsKey(descriptor.ArtifactId))
            {
                var actualHash = await ComputeArtifactHashAsync(
                    descriptor.ArtifactId, manifest.Kind == BackupKind.Incremental ? lacking : null, cancellationToken).ConfigureAwait(false);
                verifiedHashes[descriptor.ArtifactId] = actualHash;
                if (!string.Equals(actualHash, descriptor.ContentHash, StringComparison.Ordinal))
                {
                    mismatches.Add(descriptor.ArtifactId);
                }
            }

            if (progress is not null)
            {
                await progress.ReportAsync(
                    BackupOperationPhases.Verifying, ++artifactsChecked, artifactTotal, BackupOperationUnits.Artifacts)
                    .ConfigureAwait(false);
            }
        }

        var status = missing.Count == 0 && mismatches.Count == 0 && lacking.Count == 0
            ? BackupHealthStatus.Healthy
            : BackupHealthStatus.Warning;

        // A replicated tree's backup is only a restore point if every peer can read
        // the sink holding it. Fold the last cross-cluster verdict in: a positively
        // refuted sink downgrades an otherwise healthy backup to Warning so the
        // misconfiguration is visible in the Explorer Backups area's backup catalogue Health column long before
        // anyone attempts a coordinated restore.
        var sharing = ResolveSharing(manifest.Scope.TreeId);
        if (sharing is { Status: BackupSinkSharingStatus.NotShared } && status == BackupHealthStatus.Healthy)
        {
            status = BackupHealthStatus.Warning;
        }

        var explanation = BuildExplanation(backupId, status, missing, mismatches, sharing, lacking.Count);
        return new BackupHealthReport(
            backupId,
            status,
            manifestPresent: true,
            missingArtifactIds: missing,
            hashMismatchArtifactIds: mismatches,
            checkedAt,
            explanation,
            peerVisibility: sharing?.Status ?? BackupSinkSharingStatus.NotApplicable,
            peerUnconfirmedClusterIds: sharing?.UnconfirmedPeerClusterIds);
    }

    /// <summary>
    /// Resolves the cached cross-cluster sharing verdict for a backup of
    /// <paramref name="treeId"/>, or <see langword="null"/> when the verdict does
    /// not apply. Returns <see langword="null"/> for a non-replicated tree, when the
    /// replication package is not wired, when the probe has never run, and when the
    /// probe reported <see cref="BackupSinkSharingStatus.NotApplicable"/> - so a
    /// single-cluster deployment's health reports are byte-for-byte what they were
    /// before the probe existed.
    /// </summary>
    private BackupSinkSharingReport? ResolveSharing(string treeId)
    {
        if (sharingProbe is null || membership is null || !membership.IsReplicated(treeId))
        {
            return null;
        }

        var report = sharingProbe.LastReport;
        return report is null || report.Status == BackupSinkSharingStatus.NotApplicable
            ? null
            : report;
    }

    private static long CountDistinctArtifacts(BackupManifest manifest)
    {
        var ids = new HashSet<string>(StringComparer.Ordinal);
        foreach (var descriptor in manifest.ContentDescriptors)
        {
            ids.Add(descriptor.ArtifactId);
        }

        return ids.Count;
    }

    private async Task<string> ComputeArtifactHashAsync(string artifactId, MissingChanges? lacking, CancellationToken cancellationToken)
    {
        // Hash the artifact's streamed chunks incrementally so a large artifact is
        // never buffered whole; the digest matches BackupContentHash.Compute, which
        // the capture path used to derive the recorded content hash.
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        await foreach (var chunk in _sink.ReadArtifactAsync(artifactId, cancellationToken).ConfigureAwait(false))
        {
            hasher.AppendData(chunk.Span);
            if (serializer is not null) lacking?.Observe(serializer, chunk);
        }

        return BackupContentHash.ToHexLowerAndReset(hasher);
    }

    private static string BuildExplanation(
        string backupId,
        BackupHealthStatus status,
        IReadOnlyList<string> missing,
        IReadOnlyList<string> mismatches,
        BackupSinkSharingReport? sharing,
        int keysWithMissingChanges)
    {
        var peerFault = sharing is { Status: BackupSinkSharingStatus.NotShared };
        if (status == BackupHealthStatus.Healthy)
        {
            var healthy = $"Backup '{backupId}' is healthy: its manifest and every referenced "
                + "artifact are present, committed, and hash-verified against the manifest.";
            return sharing is { Status: BackupSinkSharingStatus.Unverified }
                ? healthy + " " + DescribeSharing(sharing)
                : healthy;
        }

        var builder = new StringBuilder();
        if (keysWithMissingChanges > 0)
        {
            builder.Append(
                $"Increment '{backupId}' is incomplete: it does not hold the changes of at least {keysWithMissingChanges} counters, sets or maps. "
                + "Increments taken by v10.6.0 or earlier never do. Take a full backup. ");
            if (missing.Count == 0 && mismatches.Count == 0 && !peerFault) return builder.ToString().TrimEnd();
        }

        builder.Append(
            missing.Count == 0 && mismatches.Count == 0
                ? $"Backup '{backupId}' is intact locally but is not a usable restore point for the replication set. "
                : $"Backup '{backupId}' is not fully resolvable. ");
        if (missing.Count > 0)
        {
            builder.Append($"Missing or uncommitted artifact(s): {string.Join(", ", missing)}. ");
        }

        if (mismatches.Count > 0)
        {
            builder.Append(
                $"Artifact(s) whose stored content no longer matches the manifest's recorded hash: {string.Join(", ", mismatches)}. ");
        }

        if (sharing is not null && sharing.Status != BackupSinkSharingStatus.Shared)
        {
            builder.Append(DescribeSharing(sharing)).Append(' ');
        }

        builder.Append(
            peerFault
                ? "A coordinated restore of this replicated tree would abort until every cluster is pointed at the same backup sink."
                : "Do not rely on this backup as a restore point until the fault is investigated.");
        return builder.ToString();
    }

    /// <summary>
    /// Renders the cross-cluster sharing verdict as one sentence naming the peers
    /// that could not be confirmed, so the Explorer Backups area's backup catalogue Health column reason states
    /// the remediation rather than merely that something is wrong.
    /// </summary>
    private static string DescribeSharing(BackupSinkSharingReport sharing)
    {
        var peers = sharing.UnconfirmedPeerClusterIds.Count > 0
            ? string.Join(", ", sharing.UnconfirmedPeerClusterIds)
            : "(none reported)";
        return sharing.Status == BackupSinkSharingStatus.NotShared
            ? $"The backup sink is NOT shared with peer cluster(s) {peers}, which are running but cannot see this cluster's sink marker."
            : $"Backup sink sharing with peer cluster(s) {peers} is unconfirmed because they were not reachable.";
    }
}
