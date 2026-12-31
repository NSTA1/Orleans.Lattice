using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Replication;

namespace Orleans.Lattice.Replication.Tests.PublicApiContract;

/// <summary>
/// In-process <see cref="IReplicationTransport"/> that delivers
/// <see cref="ReplicationBatch"/> payloads from one
/// <see cref="Orleans.TestingHost.TestCluster"/> to another inside the same
/// test process. Production-shaped end-to-end coverage for the public
/// replication API surface: every send still travels through the
/// canonical encoder, the canonical applier, and the per-origin
/// high-water-mark dedup path on the receiving cluster, but without
/// actually opening a socket.
/// <para>
/// Routing works via a static cluster-id -> <see cref="IServiceProvider"/>
/// map populated at silo startup (one entry per silo, last-writer-wins).
/// On <see cref="SendAsync(ReplicationBatch, CancellationToken)"/> the
/// transport looks up the destination cluster's services and decodes
/// the batch's pre-encoded entry segments through the destination's
/// <see cref="IWalRecordEncoder"/>; the resulting <see cref="WalRecord"/>
/// list is handed to <see cref="IReplicationApplier.ApplyBatchAsync"/>
/// and the returned <see cref="ReplicationAck"/> carries the
/// receiver-side high-water-mark so the sender's per-peer cursor
/// advances as it would over a real wire. An empty batch with no
/// <see cref="ReplicationBatch.EncodedEnvelope"/> is honoured as a
/// heartbeat without invoking the applier.
/// </para>
/// </summary>
internal sealed class LoopbackDeliveringTransport : IReplicationTransport
{
    private static readonly ConcurrentDictionary<string, IServiceProvider> ClusterServices = new();
    private static readonly ConcurrentQueue<ReplicationBatch> SentBatches = new();
    private static readonly ConcurrentQueue<DeliveryRecord> Deliveries = new();
    private static readonly ConcurrentQueue<FailureRecord> Failures = new();

    /// <summary>
    /// Registers the supplied <paramref name="services"/> as the destination
    /// container for <paramref name="clusterId"/>. Called from the fixture
    /// silo configurator as soon as each silo's DI graph is built;
    /// idempotent across multiple silos in the same cluster (last writer
    /// wins, but every silo in the cluster shares the same DI graph for
    /// the singletons the transport touches).
    /// </summary>
    public static void RegisterCluster(string clusterId, IServiceProvider services)
    {
        ArgumentNullException.ThrowIfNull(clusterId);
        ArgumentNullException.ThrowIfNull(services);
        ClusterServices[clusterId] = services;
    }

    /// <summary>
    /// Removes the cached <see cref="IServiceProvider"/> for the supplied
    /// <paramref name="clusterId"/>. Called by the fixture's tear-down so
    /// stale entries from a previous fixture run do not leak across tests
    /// when both clusters are torn down.
    /// </summary>
    public static void UnregisterCluster(string clusterId)
    {
        ArgumentNullException.ThrowIfNull(clusterId);
        ClusterServices.TryRemove(clusterId, out _);
    }

    /// <summary>
    /// Returns the registered <see cref="IServiceProvider"/> for the
    /// supplied <paramref name="clusterId"/>. Used by the contract
    /// suite's concern partials to resolve singletons from the
    /// destination silo's DI graph (for example
    /// <see cref="IChangeFeed"/>, <see cref="ISnapshotProvider"/>
    /// <see cref="IReplicationApplier"/>, <see cref="IReplicationBatchEncoder"/>
    /// <see cref="ILatticeWalGc"/>, <see cref="ILatticeBootstrapCoordinator"/>
    /// <see cref="IWalCursorRegistry"/>, <see cref="ILatticeReplicationDeadLetters"/>, 
    /// <see cref="ReplicationPeerStats"/>) without re-constructing
    /// them in the test code.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// Thrown when no silo has registered itself under
    /// <paramref name="clusterId"/>; either the fixture has not been
    /// initialised yet or the silo has been torn down.
    /// </exception>
    public static IServiceProvider ServicesFor(string clusterId)
    {
        ArgumentNullException.ThrowIfNull(clusterId);
        if (!ClusterServices.TryGetValue(clusterId, out var services))
        {
            throw new InvalidOperationException(
                $"No silo registered for cluster id '{clusterId}'.");
        }

        return services;
    }

    /// <summary>Drops every recorded send and delivery so the next test starts clean.</summary>
    public static void Reset()
    {
        while (SentBatches.TryDequeue(out _)) { }
        while (Deliveries.TryDequeue(out _)) { }
        while (Failures.TryDequeue(out _)) { }
    }

    private static readonly ConcurrentDictionary<string, bool> HeldUp = new(StringComparer.Ordinal);

    /// <summary>Nothing of <paramref name="tree"/> gets through, either way, until the returned scope ends. The senders try again.</summary>
    public static IDisposable HoldUp(string tree)
    {
        HeldUp[tree] = true;
        return new Line(tree);
    }

    private sealed class Line(string tree) : IDisposable
    {
        public void Dispose() => HeldUp.TryRemove(tree, out _);
    }

    /// <summary>Every <see cref="ReplicationBatch"/> handed to <see cref="SendAsync"/>, in arrival order.</summary>
    public static IReadOnlyCollection<ReplicationBatch> Sent => SentBatches.ToArray();

    /// <summary>Every successful end-to-end delivery, in arrival order.</summary>
    public static IReadOnlyCollection<DeliveryRecord> DeliveredBatches => Deliveries.ToArray();

    /// <summary>Every send that failed routing or apply, in arrival order. Diagnostic only.</summary>
    public static IReadOnlyCollection<FailureRecord> RecordedFailures => Failures.ToArray();

    /// <summary>Cluster ids currently registered for cross-cluster delivery routing.</summary>
    public static IReadOnlyCollection<string> RegisteredClusterIds => ClusterServices.Keys.ToArray();

    /// <inheritdoc />
    public async Task<ReplicationAck> SendAsync(ReplicationBatch batch, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(batch.TargetClusterId))
        {
            throw new ArgumentException(
                $"{nameof(ReplicationBatch)}.{nameof(ReplicationBatch.TargetClusterId)} must be non-empty.",
                nameof(batch));
        }

        if (string.IsNullOrEmpty(batch.TreeName))
        {
            throw new ArgumentException(
                $"{nameof(ReplicationBatch)}.{nameof(ReplicationBatch.TreeName)} must be non-empty.",
                nameof(batch));
        }

        if (string.IsNullOrEmpty(batch.OriginClusterId))
        {
            throw new ArgumentException(
                $"{nameof(ReplicationBatch)}.{nameof(ReplicationBatch.OriginClusterId)} must be non-empty.",
                nameof(batch));
        }

        if (HeldUp.ContainsKey(batch.TreeName))
            return new ReplicationAck { Accepted = false, HighestAppliedHlc = default };

        SentBatches.Enqueue(batch);

        if (!ClusterServices.TryGetValue(batch.TargetClusterId, out var dest))
        {
            Failures.Enqueue(new FailureRecord(
                batch.TargetClusterId, batch.TreeName, batch.OriginClusterId,
                "destination-cluster-not-registered", null));
            return new ReplicationAck { Accepted = false, HighestAppliedHlc = default };
        }

        long? bootstrapEpoch = null;
        if (batch.ReseedAfterEpoch is { } reseedAfter
            && dest.GetRequiredService<ILatticeReplicationContext>().ResolveMergeMode(batch.TreeName) is not null)
        {
            bootstrapEpoch = await Task.Run(
                () => ReplicationReseedResponder.RespondAsync(
                    dest.GetRequiredService<IGrainFactory>(),
                    batch.TreeName,
                    batch.OriginClusterId,
                    reseedAfter,
                    dest.GetRequiredService<IOptionsMonitor<LatticeReplicationOptions>>()
                        .Get(batch.TreeName).AutoBootstrapOnFallOffLog,
                    dest.GetRequiredService<ILogger<LoopbackDeliveringTransport>>()),
                cancellationToken).ConfigureAwait(false);
        }

        // Empty payload AND no framing-only encoded envelope: this is
        // the heartbeat / no-op tick shape. Accept without invoking
        // the applier so the wire-shape contract for empty batches
        // is honoured end-to-end. Production today never sends this
        // shape (the shipper only constructs a batch when it has
        // segments to ship), but the cheap guard documents the
        // contract and keeps the routing-failure path narrow.
        if (batch.Payload.IsEmpty && batch.EncodedEnvelope is null)
        {
            return new ReplicationAck { Accepted = true, HighestAppliedHlc = default, BootstrapEpoch = bootstrapEpoch };
        }

        // Steady-state ship path: the shipper writes only
        // EncodedEnvelope (Payload is always empty, Envelope is always
        // null on the framing-only ship path). Decode each pre-encoded
        // entry segment via the destination's canonical
        // IWalRecordEncoder so the apply path sees the same WalRecord
        // shape it would have got from a typed envelope decode.
        try
        {
            var encoded = batch.EncodedEnvelope!.Value;
            var applier = dest.GetRequiredService<IReplicationApplier>();
            var walEncoder = dest.GetRequiredService<IWalRecordEncoder>();

            var segments = encoded.EncodedEntries.Span;
            var decoded = new WalRecord[segments.Length];
            for (var i = 0; i < segments.Length; i++)
            {
                // Re-stamp TreeId from the surrounding batch context
                // and Mode from the framing header: the producer's
                // Encode strips both slots, so the 2-arg Decode would
                // yield TreeId == "" / Mode == LwwRegister.
                decoded[i] = walEncoder.Decode(segments[i].AsSpan(), batch.TreeName, encoded.Header.Mode);
            }

            // Marshal the destination apply off the *sending* grain's
            // activation turn before invoking the destination cluster's
            // applier. A real transport hands the batch to the receiving
            // silo over a socket, so the receiver's apply (and the grain
            // calls it fans out to on the destination cluster) runs on
            // the receiver's own scheduler, fully decoupled from the
            // sender's grain turn. Running the applier inline here would
            // instead execute the destination cluster's grain-call chain
            // while still pinned to the sender activation's task
            // scheduler, which deadlocks the destination grain responses.
            // Task.Run hops to a neutral thread-pool context (no ambient
            // Orleans activation scheduler), reproducing the production
            // decoupling.
            var result = await Task.Run(
                async () =>
                {
                    if (dest.GetRequiredService<ILatticeReplicationContext>().ResolveMergeMode(batch.TreeName) is not null
                        && await ReplicationReseedResponder.RefusesStragglerAsync(
                            dest.GetRequiredService<IGrainFactory>(),
                            batch.TreeName,
                            batch.OriginClusterId,
                            decoded,
                            dest.GetRequiredService<ILogger<LoopbackDeliveringTransport>>()).ConfigureAwait(false))
                    {
                        return new ApplyResult { Deferred = true };
                    }

                    return await applier.ApplyBatchAsync(decoded, cancellationToken).ConfigureAwait(false);
                },
                cancellationToken).ConfigureAwait(false);
            Deliveries.Enqueue(new DeliveryRecord(
                batch.TargetClusterId,
                batch.TreeName,
                batch.OriginClusterId,
                decoded.Length,
                result));

            return new ReplicationAck
            {
                // DURABLE RECEIVE FENCE (issue #1173): a deferred result means
                // the batch was NOT applied because the tree's inbound receive
                // fence is engaged. Mirror the production receive path and
                // return a not-accepted ack so the sender keeps its per-peer
                // cursor and re-ships the same batch after the fence lifts;
                // every non-deferred result stays accepted so the sender makes
                // normal cursor progress.
                Accepted = !result.Deferred,
                HighestAppliedHlc = result.HighWaterMark,
                BootstrapEpoch = bootstrapEpoch,
            };
        }
        catch (Exception ex)
        {
            Failures.Enqueue(new FailureRecord(
                batch.TargetClusterId, batch.TreeName, batch.OriginClusterId,
                ex.GetType().FullName ?? "<unknown>", ex.ToString()));
            throw;
        }
    }

    /// <summary>
    /// One captured end-to-end delivery: routing metadata, decoded entry
    /// count, and the receiver-side <see cref="ApplyResult"/>.
    /// </summary>
    public readonly record struct DeliveryRecord(
        string TargetClusterId,
        string TreeName,
        string OriginClusterId,
        int EntryCount,
        ApplyResult Result);

    /// <summary>
    /// One captured send-side failure: routing metadata plus the failure
    /// kind ("destination-cluster-not-registered" or an exception type)
    /// and the optional exception text. Diagnostic-only.
    /// </summary>
    public readonly record struct FailureRecord(
        string TargetClusterId,
        string TreeName,
        string OriginClusterId,
        string Kind,
        string? Detail);
}
