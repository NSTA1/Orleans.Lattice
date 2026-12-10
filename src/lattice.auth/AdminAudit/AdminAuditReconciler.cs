using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Auth;

/// <summary>
/// Per-silo background reconciler for the admin audit trail. Each sweep resolves
/// this region's intents that have been pending longer than
/// <see cref="LatticeAuthOptions.AdminAuditReconcileLease"/> from their anchor's
/// evidence (<see cref="AdminAuditEvidence"/>), and, when
/// <see cref="LatticeAuthOptions.AdminAuditTrailTimeToLive"/> is set, removes final
/// records older than it.
/// </summary>
/// <remarks>
/// <para>
/// Every silo runs one. Sweeps on different silos may race on the same intent; the
/// create-only finalize (<see cref="AdminAuditStore.WriteFinalAsync"/>) admits exactly
/// one final record per intent, so a race is harmless.
/// </para>
/// <para>
/// Only intents authored by this region are resolved. An intent replicated from
/// another region describes a commit that region attempted, and only that region's
/// own history can say whether it landed; resolving it here would judge a remote call
/// by local evidence.
/// </para>
/// </remarks>
internal sealed class AdminAuditReconciler(
    IGrainFactory grainFactory,
    IOptionsMonitor<LatticeAuthOptions> options,
    ILatticeReplicationContext replication,
    ILogger<AdminAuditReconciler> logger,
    TimeProvider? timeProvider = null) : BackgroundService
{
    /// <summary>The minimum spacing between two retention passes.</summary>
    internal static readonly TimeSpan RetentionSpacing = TimeSpan.FromHours(1);

    /// <summary>The longest delay a timer accepts (<c>uint.MaxValue - 1</c> milliseconds, about 49.7 days).</summary>
    internal static readonly TimeSpan MaxTimerDuration = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private DateTimeOffset _lastRetention = DateTimeOffset.MinValue;

    /// <summary>
    /// Clamps the configured reconcile interval to <see cref="MaxTimerDuration"/>. The interval
    /// is validated only as positive, and a longer delay would throw from every wait and stop
    /// the reconciler for good.
    /// </summary>
    /// <param name="configured">The configured interval.</param>
    /// <returns>The interval to wait.</returns>
    internal static TimeSpan EffectiveReconcileInterval(TimeSpan configured) =>
        configured > MaxTimerDuration ? MaxTimerDuration : configured;

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(EffectiveReconcileInterval(options.CurrentValue.AdminAuditReconcileInterval), _time, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            if (!options.CurrentValue.EnableAdminAuditTrail)
            {
                continue;
            }

            try
            {
                // A background sweep (#6596): its replays yield the permit gate
                // to foreground ones rather than queue ahead of them.
                using var admission = LatticeReplayAdmissionContext.BeginBulkScope();
                await SweepAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "The admin audit reconciler sweep failed; it will retry on the next interval.");
            }
        }
    }

    /// <summary>Runs one sweep: resolves stale intents, then applies retention when due.</summary>
    /// <param name="cancellationToken">Cancels the sweep.</param>
    /// <returns>The number of intents this sweep finalized.</returns>
    internal async Task<int> SweepAsync(CancellationToken cancellationToken)
    {
        var current = options.CurrentValue;
        var now = _time.GetUtcNow();
        var region = replication.LocalReplicaId ?? string.Empty;
        var tree = AdminAuditStore.Tree(grainFactory);

        // Nothing has ever been audited on this cluster: do not create the tree by reading it.
        if (!await grainFactory.GetLatticeRegistry().ExistsAsync(AuthConstants.AdminAuditTree).ConfigureAwait(false))
        {
            return 0;
        }

        var stale = new List<LatticeAdminAuditRecord>();
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await foreach (var entry in tree
                .ScanEntriesAsync(AdminAuditKeys.PendingPrefix, AdminAuditKeys.PendingEnd, cancellationToken: cancellationToken)
                .ConfigureAwait(false))
            {
                if (AdminAuditStore.Deserialize(entry.Value) is { } intent
                    && string.Equals(intent.OriginRegion, region, StringComparison.Ordinal)
                    && now - intent.TimestampUtc >= current.AdminAuditReconcileLease)
                {
                    stale.Add(intent);
                }
            }
        }

        // Every stale intent's final key is probed with one batched read instead of
        // one GetAsync per intent. The probe is only a short-circuit for an intent the
        // caller already finalized: the final write below is create-only, so a final
        // that lands after this read still admits exactly one writer, exactly as it
        // did when the read ran just before each intent. A failed batch falls back to
        // the per-intent read so one fault still costs only the intents it touches.
        Dictionary<string, byte[]>? finals = null;
        if (stale.Count > 0)
        {
            try
            {
                var finalKeys = new List<string>(stale.Count);
                foreach (var intent in stale)
                {
                    finalKeys.Add(AdminAuditKeys.Final(intent));
                }

                using (LatticeAccessGateContext.EnterSystemOrigin())
                {
                    finals = await tree.GetManyAsync(finalKeys, cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger.LogDebug(ex, "The admin audit reconciler's batched final probe failed; probing per intent.");
            }
        }

        var finalized = 0;
        foreach (var intent in stale)
        {
            try
            {
                // The caller already finalized but its intent delete was lost: remove
                // the leftover intent; the final record stands.
                using (LatticeAccessGateContext.EnterSystemOrigin())
                {
                    var alreadyFinal = finals is not null
                        ? finals.ContainsKey(AdminAuditKeys.Final(intent))
                        : await tree.GetAsync(AdminAuditKeys.Final(intent), cancellationToken).ConfigureAwait(false) is not null;
                    if (alreadyFinal)
                    {
                        await tree.DeleteAsync(AdminAuditKeys.Pending(intent.OperationId), cancellationToken).ConfigureAwait(false);
                        continue;
                    }
                }

                var completion = await AdminAuditEvidence
                    .ResolveAsync(grainFactory, intent, now - intent.TimestampUtc, current.AdminAuditMaxPendingAge, cancellationToken)
                    .ConfigureAwait(false);
                if (completion is not { } resolved)
                {
                    continue;
                }

                var final = intent with
                {
                    Outcome = resolved.Outcome,
                    ReasonCode = resolved.ReasonCode,
                    CompletedUtc = now,
                };
                if (await AdminAuditStore.WriteFinalAsync(grainFactory, final, cancellationToken).ConfigureAwait(false))
                {
                    finalized++;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                LatticeAuthMetrics.AdminAuditWriteFailures.Add(1, LatticeTenantLabel.Platform);
                logger.LogWarning(ex, "The admin audit reconciler could not resolve operation {OperationId}.", intent.OperationId);
            }
        }

        if (current.AdminAuditTrailTimeToLive is { } ttl && now - _lastRetention >= RetentionSpacing)
        {
            // The time-to-live is validated only as positive; one reaching past
            // the start of the calendar ages nothing out rather than throwing.
            var cutoff = ttl > now - DateTimeOffset.MinValue ? DateTimeOffset.MinValue : now - ttl;
            await ApplyRetentionAsync(tree, cutoff, cancellationToken).ConfigureAwait(false);
            _lastRetention = now;
        }

        return finalized;
    }

    /// <summary>
    /// Removes every final record whose intent is older than <paramref name="cutoff"/>. Pending intents are never aged out.
    /// </summary>
    /// <remarks>
    /// The scan is ordered, so expired records form contiguous runs (one per scope in the steady state,
    /// because a scope sorts oldest first). Each run is removed with one <see cref="ILattice.DeleteRangeAsync"/>
    /// over <c>[first, last + "\0")</c> rather than one <see cref="ILattice.DeleteAsync"/> per record. A run
    /// never spans two scopes or any retained key, so every key the range can cover shares the run's scope
    /// and has ticks between two expired records - it is itself expired, and no pending intent can fall inside it.
    /// </remarks>
    private static async Task ApplyRetentionAsync(ILattice tree, DateTimeOffset cutoff, CancellationToken cancellationToken)
    {
        var runs = new List<(string First, string Last)>();
        string? runFirst = null;
        string? runLast = null;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await foreach (var key in tree.ScanKeysAsync(cancellationToken: cancellationToken).ConfigureAwait(false))
            {
                if (AdminAuditKeys.TryReadTicks(key, out var ticks) && ticks < cutoff.UtcTicks)
                {
                    if (runLast is not null && !SameScope(runLast, key))
                    {
                        runs.Add((runFirst!, runLast));
                        runFirst = null;
                    }

                    runFirst ??= key;
                    runLast = key;
                }
                else if (runLast is not null)
                {
                    runs.Add((runFirst!, runLast));
                    runFirst = null;
                    runLast = null;
                }
            }

            if (runLast is not null)
            {
                runs.Add((runFirst!, runLast));
            }

            foreach (var (first, last) in runs)
            {
                await tree.DeleteRangeAsync(first, string.Concat(last, "\0"), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    // Two final keys share a scope when their text before the 19-digit ticks is identical.
    private static bool SameScope(string a, string b)
    {
        var scopeA = a.LastIndexOf(AdminAuditKeys.Separator) - 19;
        var scopeB = b.LastIndexOf(AdminAuditKeys.Separator) - 19;
        return scopeA == scopeB && a.AsSpan(0, scopeA).SequenceEqual(b.AsSpan(0, scopeB));
    }
}
