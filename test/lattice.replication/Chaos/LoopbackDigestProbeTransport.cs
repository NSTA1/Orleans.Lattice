using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication.Grains;

namespace Orleans.Lattice.Replication.Tests.Chaos;

/// <summary>
/// In-process <see cref="IReplicationDigestProbeTransport"/> for <see cref="ProductionShipperFixture"/>: the peer answers from its own grains, as its gRPC
/// service does. Nothing asks it unless a test turns the digest probe on.
/// </summary>
internal sealed class LoopbackDigestProbeTransport(ProductionShipperFixture fixture) : IReplicationDigestProbeTransport
{
    private IClusterClient? PeerOf(string clusterId) => fixture.AnswersProbes ? fixture.InnerRegistry.GetCluster(clusterId) : null;

    /// <inheritdoc />
    public async Task<DigestProbeResponse> ProbeDigestAsync(string targetClusterId, DigestProbeRequest request, CancellationToken cancellationToken) =>
        PeerOf(targetClusterId) is not { } peer ? default : new()
        {
            DigestAvailable = true,
            Digest = await ReplicationSystemOriginDigestReader
                .ReadShardDigestAsync(peer.GetGrain<ILattice>(request.TreeName), request.ShardIndex, cancellationToken).ConfigureAwait(false),
        };

    /// <inheritdoc />
    public async Task<MerkleWalkProbeResponse> ProbeMerkleWalkAsync(string targetClusterId, MerkleWalkProbeRequest request, CancellationToken cancellationToken) =>
        PeerOf(targetClusterId) is not { } peer ? default : new()
        {
            Available = true,
            Digest = await ReplicationSystemOriginDigestReader
                .ReadRangeDigestAsync(peer.GetGrain<ILattice>(request.TreeName), request.ShardIndex, request.RangeStartKey, request.RangeEndKey, cancellationToken).ConfigureAwait(false),
        };

    /// <inheritdoc />
    public async Task<HybridLogicalClock> GetPeerHighWaterMarkAsync(string targetClusterId, string treeName, string originClusterId, CancellationToken cancellationToken) =>
        PeerOf(targetClusterId) is not { } peer ? HybridLogicalClock.Zero
            : await peer.GetGrain<IReplicationHighWaterMarkGrain>(treeName).GetAsync(originClusterId, cancellationToken).ConfigureAwait(false);
}
