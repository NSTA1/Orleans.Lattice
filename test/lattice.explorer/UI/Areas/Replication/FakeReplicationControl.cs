using Orleans.Lattice.Api.Replication;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Replication;

/// <summary>
/// A scripted <see cref="ILatticeReplicationControl"/>: it reports <see cref="Trees"/>,
/// records every enable and disable, applies them to <see cref="Trees"/>, and throws
/// <see cref="ReadFailure"/> or <see cref="ChangeFailure"/> when set.
/// </summary>
internal sealed class FakeReplicationControl : ILatticeReplicationControl
{
    public List<ReplicationTreeConfigEntry> Trees { get; } = [];

    public Exception? ReadFailure { get; set; }

    public Exception? ChangeFailure { get; set; }

    public TaskCompletionSource? ChangeGate { get; set; }

    public bool ChangeGateIgnoresCancellation { get; set; }

    public int Reads { get; private set; }

    /// <summary>Whether the caller may configure replication for a tree it is asked about.</summary>
    public bool MayConfigure { get; set; } = true;

    /// <summary>Thrown by <see cref="ProbeCapabilitiesAsync"/> when set.</summary>
    public Exception? ProbeFailure { get; set; }

    /// <summary>Every tree id <see cref="ProbeCapabilitiesAsync"/> was asked about, in order.</summary>
    public List<string> Probes { get; } = [];

    /// <summary>Trees the caller may configure even when <see cref="MayConfigure"/> is false.</summary>
    public HashSet<string> ConfigurableTrees { get; } = new(StringComparer.Ordinal);

    /// <summary>Trees whose probe faults, unless the probe fails outright.</summary>
    public HashSet<string> FailingTrees { get; } = new(StringComparer.Ordinal);

    public Task<ReplicationCapabilities> ProbeCapabilitiesAsync(string treeId, CancellationToken cancellationToken = default)
    {
        Probes.Add(treeId);
        if (ProbeFailure is not null)
        {
            return Task.FromException<ReplicationCapabilities>(ProbeFailure);
        }

        return FailingTrees.Contains(treeId)
            ? Task.FromException<ReplicationCapabilities>(new TimeoutException("probe timed out"))
            : Task.FromResult(new ReplicationCapabilities(treeId, MayConfigure || ConfigurableTrees.Contains(treeId)));
    }

    public List<(string TreeId, LatticeMergeMode Mode, string? Bootstrap)> Enables { get; } = [];

    public List<string> Disables { get; } = [];

    public async Task<ReplicationEnableResult> EnableReplicationAsync(
        string treeId,
        LatticeMergeMode mode,
        string? bootstrapSourceClusterId = null,
        CancellationToken cancellationToken = default)
    {
        Enables.Add((treeId, mode, bootstrapSourceClusterId));
        if (ChangeGate is { } gate)
        {
            await (ChangeGateIgnoresCancellation ? gate.Task : gate.Task.WaitAsync(cancellationToken));
        }

        if (ChangeFailure is not null)
        {
            throw ChangeFailure;
        }

        var existing = Trees.FindIndex(tree => tree.TreeId == treeId);
        var already = existing >= 0 && Trees[existing].Enabled;
        var entry = new ReplicationTreeConfigEntry(treeId, enabled: true, mode, ambiguous: false) { Source = ReplicationEnrollmentSource.Runtime };
        if (existing >= 0)
        {
            Trees[existing] = entry with { Source = Trees[existing].Source };
        }
        else
        {
            Trees.Add(entry);
        }

        return new ReplicationEnableResult(treeId, mode, already, bootstrapRequested: bootstrapSourceClusterId is not null);
    }

    public async Task<ReplicationDisableResult> DisableReplicationAsync(string treeId, CancellationToken cancellationToken = default)
    {
        Disables.Add(treeId);
        if (ChangeGate is { } gate)
        {
            await (ChangeGateIgnoresCancellation ? gate.Task : gate.Task.WaitAsync(cancellationToken));
        }

        if (ChangeFailure is not null)
        {
            throw ChangeFailure;
        }

        var existing = Trees.FindIndex(tree => tree.TreeId == treeId);
        var already = existing < 0 || !Trees[existing].Enabled;
        if (existing >= 0)
        {
            Trees[existing] = Trees[existing] with { Enabled = false };
        }

        return new ReplicationDisableResult(treeId, already);
    }

    public Task<ReplicationConfigReport> GetReplicationConfigAsync(CancellationToken cancellationToken = default)
    {
        Reads++;
        return ReadFailure is not null
            ? Task.FromException<ReplicationConfigReport>(ReadFailure)
            : Task.FromResult(new ReplicationConfigReport([.. Trees]));
    }

    public List<string> Decommissions { get; } = [];

    public Task<ReplicationDecommissionPeerResult> DecommissionPeerAsync(string peerClusterId, CancellationToken cancellationToken = default)
    {
        Decommissions.Add(peerClusterId);
        if (ChangeFailure is not null)
        {
            return Task.FromException<ReplicationDecommissionPeerResult>(ChangeFailure);
        }

        return Task.FromResult(new ReplicationDecommissionPeerResult(peerClusterId, Trees.Count, alreadyDecommissioned: false));
    }
}
