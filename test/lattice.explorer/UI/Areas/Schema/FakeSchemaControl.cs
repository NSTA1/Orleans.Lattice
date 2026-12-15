using System.Runtime.CompilerServices;
using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Schema;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Schema;

/// <summary>
/// A scripted <see cref="ILatticeSchemaControl"/>: per-tree policies, version
/// configs, dead letters, remediation status and capabilities, a fault per verb,
/// and gates that hold the long-running verbs until a test releases them, so no
/// test depends on timing.
/// </summary>
internal sealed partial class FakeSchemaControl : ILatticeSchemaControl
{
    /// <summary>The policies, by tree.</summary>
    public Dictionary<string, LatticeSchemaPolicy> Policies { get; } = new(StringComparer.Ordinal);

    /// <summary>The version configs, by tree.</summary>
    public Dictionary<string, LatticeSchemaVersionConfig> Versions { get; } = new(StringComparer.Ordinal);

    /// <summary>The dead letters, by tree.</summary>
    public Dictionary<string, List<LatticeSchemaDeadLetterEntry>> DeadLetters { get; } = new(StringComparer.Ordinal);

    /// <summary>The remediation status, by tree; absent reads as idle.</summary>
    public Dictionary<string, LatticeSchemaRemediationReport> Status { get; } = new(StringComparer.Ordinal);

    /// <summary>Per-tree capabilities; a tree without an entry gets <see cref="DefaultCapabilities"/>.</summary>
    public Dictionary<string, Func<string, LatticeSchemaCapabilities>> Capabilities { get; } = new(StringComparer.Ordinal);

    /// <summary>The capabilities of a tree without its own entry; every flag granted by default.</summary>
    public Func<string, LatticeSchemaCapabilities> DefaultCapabilities { get; set; } = All;

    /// <summary>A fault a verb throws, by verb name (such as <c>GetPolicy</c>).</summary>
    public Dictionary<string, Exception> Faults { get; } = new(StringComparer.Ordinal);

    /// <summary>Whether the versioning add-on is registered; when not, every version verb throws <see cref="InvalidOperationException"/>.</summary>
    public bool VersioningRegistered { get; set; } = true;

    /// <summary>
    /// Whether an unversioned tree reads as the value-type default config (family 0
    /// at version 0) rather than <see langword="null"/>, as a cluster whose store
    /// deserializes an absent config to its default answers.
    /// </summary>
    public bool UnversionedReadsAsDefault { get; set; }

    /// <summary>When set, a migration, an advance and migrate, and a remediation wait for it.</summary>
    public TaskCompletionSource<LatticeSchemaRemediationReport>? OperationGate { get; set; }

    /// <summary>When set, a version-config read waits for it, as a read held by a saturated estate.</summary>
    public TaskCompletionSource? VersionReadGate { get; set; }

    /// <summary>Every call, as <c>Verb:tree</c>.</summary>
    public List<string> Calls { get; } = [];

    /// <summary>The last remediation's transform and target policy.</summary>
    public (LatticeValueTransform Transform, LatticeSchemaPolicy Policy)? LastRemediation { get; private set; }

    /// <summary>Every capability granted.</summary>
    /// <param name="treeId">The tree.</param>
    /// <returns>The capabilities.</returns>
    public static LatticeSchemaCapabilities All(string treeId) => new()
    {
        TreeId = treeId,
        CanViewPolicy = true,
        CanManagePolicy = true,
        CanViewVersionConfig = true,
        CanManageVersion = true,
        CanViewRemediationStatus = true,
        CanRemediate = true,
        CanScanCompliance = true,
        CanViewDeadLetters = true,
        SupportsEnforcement = true,
        SupportsVersioning = true,
        SupportsRemediation = true,
        SupportsCompliance = true,
        SupportsDeadLetters = true,
        CanStartMigration = true,
        CanStartRemediation = true,
    };

    /// <summary>Read-only capabilities: every view and the scan, nothing that changes.</summary>
    /// <param name="treeId">The tree.</param>
    /// <returns>The capabilities.</returns>
    public static LatticeSchemaCapabilities ReadOnly(string treeId) => All(treeId) with
    {
        CanManagePolicy = false,
        CanManageVersion = false,
        CanRemediate = false,
    };

    /// <summary>No capability.</summary>
    /// <param name="treeId">The tree.</param>
    /// <returns>The capabilities.</returns>
    public static LatticeSchemaCapabilities None(string treeId) => new() { TreeId = treeId };

    /// <inheritdoc />
    public Task SetPolicyAsync(string treeId, LatticeSchemaPolicy policy, CancellationToken cancellationToken = default)
    {
        Record("SetPolicy", treeId);
        Policies[treeId] = policy;
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<bool> ClearPolicyAsync(string treeId, CancellationToken cancellationToken = default)
    {
        Record("ClearPolicy", treeId);
        return Task.FromResult(Policies.Remove(treeId));
    }

    /// <inheritdoc />
    public Task<LatticeSchemaPolicy?> GetPolicyAsync(string treeId, CancellationToken cancellationToken = default)
    {
        Record("GetPolicy", treeId);
        if (Hangs.Contains("GetPolicy"))
        {
            return HangAsync<LatticeSchemaPolicy?>(cancellationToken);
        }

        if (PolicyReadGates.TryGetValue(treeId, out var gate))
        {
            return GatedAsync(gate.Task, () => Policies.GetValueOrDefault(treeId), cancellationToken);
        }

        return Task.FromResult(Policies.GetValueOrDefault(treeId));
    }

    /// <summary>Per-tree gates a policy read of that tree waits for, as one tree held by a saturated store.</summary>
    public Dictionary<string, TaskCompletionSource> PolicyReadGates { get; } = new(StringComparer.Ordinal);

    private static async Task<T> GatedAsync<T>(Task gate, Func<T> answer, CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken);
        return answer();
    }

    /// <summary>Verbs that never answer until their caller gives up, as grains that cannot activate.</summary>
    public HashSet<string> Hangs { get; } = new(StringComparer.Ordinal);

    private static async Task<T> HangAsync<T>(CancellationToken cancellationToken)
    {
        await Task.Delay(Timeout.Infinite, cancellationToken);
        throw new InvalidOperationException("Unreachable.");
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<LatticeSchemaDeadLetterEntry> ListDeadLettersAsync(
        string treeId, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        Record("ListDeadLetters", treeId);
        await Task.CompletedTask;
        foreach (var entry in DeadLetters.GetValueOrDefault(treeId) ?? [])
        {
            yield return entry;
        }
    }

    /// <inheritdoc />
    public Task<int> CountDeadLettersAsync(string treeId, CancellationToken cancellationToken = default)
    {
        Record("CountDeadLetters", treeId);
        return Task.FromResult(DeadLetters.GetValueOrDefault(treeId)?.Count ?? 0);
    }

    /// <inheritdoc />
    public Task SetVersionConfigAsync(string treeId, LatticeSchemaVersionConfig config, CancellationToken cancellationToken = default)
    {
        RecordVersion("SetVersionConfig", treeId);
        Versions[treeId] = config;
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task<LatticeSchemaVersionConfig?> GetVersionConfigAsync(string treeId, CancellationToken cancellationToken = default)
    {
        RecordVersion("GetVersionConfig", treeId);
        if (VersionReadGate is { } gate)
        {
            await gate.Task.WaitAsync(cancellationToken);
        }

        return Versions.TryGetValue(treeId, out var config) ? config
            : UnversionedReadsAsDefault ? default(LatticeSchemaVersionConfig)
            : null;
    }

    /// <inheritdoc />
    public Task<LatticeSchemaVersionConfig> AdvanceTargetVersionAsync(string treeId, uint newTargetVersion, CancellationToken cancellationToken = default)
    {
        RecordVersion("AdvanceTargetVersion", treeId);
        return Task.FromResult(Advance(treeId, newTargetVersion));
    }

    /// <inheritdoc />
    public Task<bool> ClearVersionConfigAsync(string treeId, CancellationToken cancellationToken = default)
    {
        RecordVersion("ClearVersionConfig", treeId);
        return Task.FromResult(Versions.Remove(treeId));
    }

    /// <inheritdoc />
    public Task<LatticeSchemaRemediationReport> GetRemediationStatusAsync(string treeId, CancellationToken cancellationToken = default)
    {
        Record("GetRemediationStatus", treeId);
        var report = Status.TryGetValue(treeId, out var current) ? current : LatticeSchemaRemediationReport.Idle;
        if (StatusGate is { } gate)
        {
            StatusGate = null;
            return HoldAsync(gate, report, cancellationToken);
        }

        return Task.FromResult(report);
    }

    /// <summary>
    /// When set, the next status read captures the report current at call time and
    /// answers it only once this completes, as a slow read overtaken by a new operation.
    /// </summary>
    public TaskCompletionSource? StatusGate { get; set; }

    /// <summary>Holds a capability response captured under the caller who started the probe.</summary>
    public TaskCompletionSource? CapabilityGate { get; set; }

    private static async Task<LatticeSchemaRemediationReport> HoldAsync(
        TaskCompletionSource gate, LatticeSchemaRemediationReport report, CancellationToken cancellationToken)
    {
        await gate.Task.WaitAsync(cancellationToken);
        return report;
    }

    /// <inheritdoc />
    public async Task<LatticeSchemaCapabilities> ProbeCapabilitiesAsync(string treeId, CancellationToken cancellationToken = default)
    {
        Record("ProbeCapabilities", treeId);
        var capabilities = Capabilities.TryGetValue(treeId, out var own) ? own : DefaultCapabilities;
        var result = capabilities(treeId);
        if (!VersioningRegistered)
        {
            result = result with { SupportsVersioning = false, SupportsRuntimeRegistration = false, CanStartMigration = false };
        }
        if (CapabilityGate is { } gate)
        {
            CapabilityGate = null;
            await gate.Task.WaitAsync(cancellationToken);
        }

        if (Hangs.Contains("ProbeCapabilities"))
        {
            return await HangAsync<LatticeSchemaCapabilities>(cancellationToken);
        }

        return result;
    }

    /// <summary>How many times <paramref name="verb"/> was called.</summary>
    /// <param name="verb">The verb, such as <c>GetPolicy</c>.</param>
    /// <returns>The count.</returns>
    public int CountOf(string verb) => Calls.Count(call => call.StartsWith(verb + ":", StringComparison.Ordinal));

    private void Record(string verb, string treeId)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        lock (Calls)
        {
            Calls.Add(verb + ":" + treeId);
        }

        if (Faults.TryGetValue(verb, out var fault))
        {
            throw fault;
        }
    }

    private void RecordVersion(string verb, string treeId)
    {
        Record(verb, treeId);
        if (!VersioningRegistered)
        {
            throw new InvalidOperationException("Schema versioning is not registered.");
        }
    }

    private LatticeSchemaVersionConfig Advance(string treeId, uint target)
    {
        if (!Versions.TryGetValue(treeId, out var current) || target <= current.TargetVersion)
        {
            throw new InvalidOperationException("The target version does not advance.");
        }

        var advanced = current with { TargetVersion = target };
        Versions[treeId] = advanced;
        return advanced;
    }

    private async Task<LatticeSchemaRemediationReport> RunAsync(string treeId, CancellationToken cancellationToken)
    {
        if (OperationGate is { } gate)
        {
            var report = await gate.Task.WaitAsync(cancellationToken);
            Status[treeId] = report;
            return report;
        }

        var completed = LatticeSchemaRemediationReport.Completed(10, "physical-shadow-of-" + treeId, "op-1");
        Status[treeId] = completed;
        return completed;
    }
}
