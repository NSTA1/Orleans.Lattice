using Azure.Data.Tables;
using Azure.Identity;

namespace Orleans.Lattice.Benchmark.UpgradeOnTables;

/// <summary>What the driver and its silos share: the storage account and the names in it.</summary>
internal static class UpgradeStorage
{
    /// <summary>A table service URI, for a managed identity, or a connection string.</summary>
    internal static string Account => Environment.GetEnvironmentVariable("UPGRADE_STORAGE") ?? throw new InvalidOperationException("UPGRADE_STORAGE is not set.");

    /// <summary>The cluster's id, and what the names of its tables begin with.</summary>
    internal static string Run => Environment.GetEnvironmentVariable("UPGRADE_RUN") ?? throw new InvalidOperationException("UPGRADE_RUN is not set.");

    internal static string Members => Run + "Members";

    /// <summary>What is added to the silos' ports, so that runs can go on side by side.</summary>
    internal static int Ports => int.Parse(Environment.GetEnvironmentVariable("UPGRADE_PORTS") ?? "0");

    /// <summary>Whether the log is not trimmed, so that it tells what became of each write.</summary>
    internal static bool KeepsLog => Environment.GetEnvironmentVariable("UPGRADE_KEEPLOG") == "1";

    internal static string State => Run + "State";

    internal static string Reminders => Run + "Reminders";

    internal static string Log => Run + "Log";

    internal static TableServiceClient Client() =>
        Account.StartsWith("https://", StringComparison.Ordinal) ? new(new Uri(Account), new DefaultAzureCredential()) : new(Account);
}
