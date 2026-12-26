using System.Globalization;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>One call the workload made. <paramref name="Fault"/> is null when it was acknowledged; otherwise its outcome is unknown.</summary>
internal sealed record OracleCall(string Operation, DateTime Started, DateTime Ended, string? Fault)
{
    /// <summary>Whether the call returned.</summary>
    public bool IsAcknowledged => Fault is null;

    /// <summary>The call as one entry of a key's history.</summary>
    public override string ToString() =>
        string.Create(CultureInfo.InvariantCulture, $"{Operation} {Started:HH:mm:ss.fff}-{Ended:HH:mm:ss.fff} {Fault ?? "ok"}");
}
