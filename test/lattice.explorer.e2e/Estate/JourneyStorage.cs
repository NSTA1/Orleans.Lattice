using System.Diagnostics;
using Azure.Data.Tables;
using Azure.Storage.Blobs;
using NUnit.Framework.Internal;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;

/// <summary>
/// The estate's storage: every provider on Azurite, with the backup sink on a
/// <em>separate</em> account, as <c>reference-architecture/local/docker-compose.yml</c>
/// runs it. An estate with an east region (#5362) gives east an account of its own, as
/// each region of a deployment has its own storage. Endpoints named by
/// <see cref="StorageVariable"/>, <see cref="BackupStorageVariable"/> and
/// <see cref="EastStorageVariable"/> are used as they are; otherwise an Azurite container
/// is started for each account and removed with the estate. Every table and container
/// the estate creates carries the run-unique <see cref="Prefix"/>.
/// </summary>
/// <remarks>
/// <b>WAL fan-out.</b> One Azurite process serves a region's whole table load on one
/// core, which the Contoso story saturates (#6800). So each region also has
/// <see cref="WalAccountsPerRegion"/> table-only accounts, named by
/// <see cref="WalStorageVariable"/> and <see cref="EastWalStorageVariable"/> or started
/// beside the region's own container, across which the journey silo spreads its trees' WAL
/// through <c>LatticeOptions.WalStorageProvider</c>, as a deployment spreads WAL load
/// across storage accounts. Storage named by <see cref="StorageVariable"/> without a WAL
/// list has no extra accounts.
/// </remarks>
/// <remarks>
/// <b>Fail closed, never inconclusive.</b> With <see cref="RequiredVariable"/> set to
/// <c>1</c> (as the CI lane sets it) storage that cannot be reached fails the fixture.
/// Only without it may a workstation with no Docker skip the fixture as inconclusive -
/// the false green the testing master warns about is not available to CI.
/// </remarks>
internal sealed class JourneyStorage : IAsyncDisposable
{
    /// <summary>A connection string to an existing primary account (Table, Blob, Queue).</summary>
    public const string StorageVariable = "LATTICE_E2E_STORAGE";

    /// <summary>A connection string to an existing, separate backup account (Blob).</summary>
    public const string BackupStorageVariable = "LATTICE_E2E_BACKUP_STORAGE";

    /// <summary>A connection string to an existing east-region account (Table, Blob, Queue), separate from the primary.</summary>
    public const string EastStorageVariable = "LATTICE_E2E_EAST_STORAGE";

    /// <summary>The primary region's extra WAL accounts (Table): connection strings separated by <c>|</c>.</summary>
    public const string WalStorageVariable = "LATTICE_E2E_WAL_STORAGE";

    /// <summary>The east region's extra WAL accounts (Table): connection strings separated by <c>|</c>.</summary>
    public const string EastWalStorageVariable = "LATTICE_E2E_EAST_WAL_STORAGE";

    /// <summary>How many extra WAL accounts the harness starts for a region when it starts the region's storage.</summary>
    public const int WalAccountsPerRegion = 2;

    /// <summary>Set to <c>1</c> to make unreachable storage a failure rather than an inconclusive skip.</summary>
    public const string RequiredVariable = "LATTICE_E2E_REQUIRED";

    /// <summary>The Azurite image the harness starts, pinned.</summary>
    public const string AzuriteImage = "mcr.microsoft.com/azure-storage/azurite:3.36.0";

    /// <summary>The emulator's fixed, publicly documented account key (not a secret).</summary>
    private const string EmulatorKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

    private static readonly TimeSpan DefaultReadyTimeout = TimeSpan.FromSeconds(90);

    private readonly List<string> _containers;
    private bool _reached;

    private JourneyStorage(
        string prefix,
        string connectionString,
        string backupConnectionString,
        string? eastConnectionString,
        IReadOnlyList<string> walConnectionStrings,
        IReadOnlyList<string> eastWalConnectionStrings,
        List<string> containers)
    {
        Prefix = prefix;
        ConnectionString = connectionString;
        BackupConnectionString = backupConnectionString;
        EastConnectionString = eastConnectionString;
        WalConnectionStrings = walConnectionStrings;
        EastWalConnectionStrings = eastWalConnectionStrings;
        _containers = containers;
    }

    /// <summary>The primary region's extra WAL accounts (Table only); empty when it has none.</summary>
    public IReadOnlyList<string> WalConnectionStrings { get; }

    /// <summary>The east region's extra WAL accounts (Table only); empty when it has none.</summary>
    public IReadOnlyList<string> EastWalConnectionStrings { get; }

    /// <summary>The extra WAL accounts of <paramref name="region"/>, matching <see cref="ConnectionStringOf"/>.</summary>
    /// <param name="region">The region.</param>
    public IReadOnlyList<string> WalConnectionStringsOf(string region) =>
        region == JourneyEstate.East && EastConnectionString is not null ? EastWalConnectionStrings : WalConnectionStrings;

    /// <summary>The run-unique prefix of every table and container the estate uses: letters and digits only.</summary>
    public string Prefix { get; }

    /// <summary>The primary account's connection string.</summary>
    public string ConnectionString { get; }

    /// <summary>The backup account's connection string.</summary>
    public string BackupConnectionString { get; }

    /// <summary>The east region's account's connection string, or <see langword="null"/> when the estate has no east region.</summary>
    public string? EastConnectionString { get; }

    /// <summary>The connection string of <paramref name="region"/>'s own account: east's when it has one, the primary otherwise.</summary>
    /// <param name="region">The region.</param>
    public string ConnectionStringOf(string region) =>
        region == JourneyEstate.East && EastConnectionString is { } east ? east : ConnectionString;

    /// <summary>The backup sink's container.</summary>
    public string BackupContainer => Prefix.ToLowerInvariant() + "-backups";

    /// <summary>A table name under the estate's prefix.</summary>
    /// <param name="purpose">What the table holds, such as <c>Clustering</c>.</param>
    public string Table(string purpose) => Prefix + purpose;

    /// <summary>Whether the CI lane requires storage (<see cref="RequiredVariable"/> is <c>1</c>).</summary>
    public static bool Required =>
        string.Equals(Environment.GetEnvironmentVariable(RequiredVariable), "1", StringComparison.Ordinal);

    /// <summary>
    /// The outcome when storage cannot be reached: an exception that fails the fixture when
    /// <paramref name="required"/>, or NUnit's inconclusive signal otherwise.
    /// </summary>
    /// <param name="reason">Why storage is unavailable.</param>
    /// <param name="required">Whether storage is required.</param>
    public static Exception Unavailable(string reason, bool required) =>
        required
            ? new InvalidOperationException(
                $"The journey estate requires Azure Storage ({RequiredVariable}=1) and it is unavailable: {reason}")
            : new InconclusiveException(
                $"The journey estate needs Azure Storage (Azurite) and it is unavailable: {reason}. "
                + $"Start Docker, or set {StorageVariable} and {BackupStorageVariable}.");

    /// <summary>Provisions storage for one estate.</summary>
    /// <param name="readyTimeout">How long storage is given to answer; 90 seconds by default.</param>
    /// <param name="east">Whether the estate has an east region, which gets an account of its own.</param>
    /// <param name="cancellationToken">Cancels provisioning.</param>
    public static async Task<JourneyStorage> ProvisionAsync(TimeSpan? readyTimeout = null, bool east = false, CancellationToken cancellationToken = default)
    {
        var prefix = "e2e" + Guid.NewGuid().ToString("N")[..10];
        var primary = Environment.GetEnvironmentVariable(StorageVariable);
        var backup = Environment.GetEnvironmentVariable(BackupStorageVariable);
        var containers = new List<string>();

        if (string.IsNullOrWhiteSpace(primary) || string.IsNullOrWhiteSpace(backup))
        {
            var (tablePort, blobPort, queuePort, backupPort) = (LoopbackPorts.Next(), LoopbackPorts.Next(), LoopbackPorts.Next(), LoopbackPorts.Next());
            var primaryName = $"lattice-e2e-{prefix}";
            var backupName = $"lattice-e2e-{prefix}-backup";
            await StartAzuriteAsync(primaryName, $"-p 127.0.0.1:{blobPort}:10000 -p 127.0.0.1:{queuePort}:10001 -p 127.0.0.1:{tablePort}:10002", cancellationToken);
            containers.Add(primaryName);
            try
            {
                await StartAzuriteAsync(backupName, $"-p 127.0.0.1:{backupPort}:10000", cancellationToken);
                containers.Add(backupName);
            }
            catch
            {
                await RemoveContainersAsync(containers);
                throw;
            }

            primary = EmulatorConnectionString(blobPort, queuePort, tablePort);
            backup = EmulatorConnectionString(backupPort, null, null);
        }

        string? eastAccount = null;
        if (east)
        {
            eastAccount = Environment.GetEnvironmentVariable(EastStorageVariable);
            if (string.IsNullOrWhiteSpace(eastAccount))
            {
                var (tablePort, blobPort, queuePort) = (LoopbackPorts.Next(), LoopbackPorts.Next(), LoopbackPorts.Next());
                var eastName = $"lattice-e2e-{prefix}-east";
                try
                {
                    await StartAzuriteAsync(eastName, $"-p 127.0.0.1:{blobPort}:10000 -p 127.0.0.1:{queuePort}:10001 -p 127.0.0.1:{tablePort}:10002", cancellationToken);
                    containers.Add(eastName);
                }
                catch
                {
                    await RemoveContainersAsync(containers);
                    throw;
                }

                eastAccount = EmulatorConnectionString(blobPort, queuePort, tablePort);
            }
        }

        var startedPrimary = containers.Count > 0;
        var wal = await WalAccountsAsync(WalStorageVariable, startedPrimary, $"lattice-e2e-{prefix}-wal", containers, cancellationToken);
        var eastWal = east
            ? await WalAccountsAsync(EastWalStorageVariable, containers.Contains($"lattice-e2e-{prefix}-east"), $"lattice-e2e-{prefix}-east-wal", containers, cancellationToken)
            : [];

        var storage = new JourneyStorage(prefix, primary, backup, eastAccount, wal, eastWal, containers);
        try
        {
            await storage.WaitUntilReachableAsync(readyTimeout ?? DefaultReadyTimeout, cancellationToken);
        }
        catch
        {
            await storage.DisposeAsync();
            throw;
        }

        return storage;
    }

    // A region's extra WAL accounts: those named by the variable, or - when the harness
    // started the region's own account - WalAccountsPerRegion table-only containers.
    private static async Task<IReadOnlyList<string>> WalAccountsAsync(
        string variable, bool start, string namePrefix, List<string> containers, CancellationToken cancellationToken)
    {
        var named = Environment.GetEnvironmentVariable(variable);
        if (!string.IsNullOrWhiteSpace(named))
        {
            return named.Split('|', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        }

        if (!start)
        {
            return [];
        }

        var accounts = new List<string>(WalAccountsPerRegion);
        for (var i = 1; i <= WalAccountsPerRegion; i++)
        {
            var tablePort = LoopbackPorts.Next();
            var name = $"{namePrefix}{i}";
            try
            {
                await StartAzuriteAsync(name, $"-p 127.0.0.1:{tablePort}:10002", cancellationToken);
                containers.Add(name);
            }
            catch
            {
                await RemoveContainersAsync(containers);
                throw;
            }

            accounts.Add(TableConnectionString(tablePort));
        }

        return accounts;
    }

    /// <summary>The estate's backup container, for reaching behind the backup catalogue.</summary>
    public BlobContainerClient BackupBlobs() => new BlobServiceClient(BackupConnectionString).GetBlobContainerClient(BackupContainer);

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_containers.Count > 0)
        {
            await RemoveContainersAsync(_containers);
            return;
        }

        // Named, shared storage: drop what this estate created and leave the rest. Storage that
        // never answered holds nothing of this estate's, and is not asked again.
        if (!_reached)
        {
            return;
        }

        try
        {
            foreach (var account in Accounts())
            {
                var tables = new TableServiceClient(account);
                await foreach (var table in tables.QueryAsync($"TableName ge '{Prefix}' and TableName lt '{Prefix}~'"))
                {
                    await tables.DeleteTableAsync(table.Name);
                }

                // The estate's own containers (key rings among them), and nothing else's.
                var blobs = new BlobServiceClient(account);
                await foreach (var container in blobs.GetBlobContainersAsync(prefix: Prefix.ToLowerInvariant()))
                {
                    await blobs.DeleteBlobContainerAsync(container.Name);
                }
            }

            foreach (var account in WalConnectionStrings.Concat(EastWalConnectionStrings))
            {
                var tables = new TableServiceClient(account);
                await foreach (var table in tables.QueryAsync($"TableName ge '{Prefix}' and TableName lt '{Prefix}~'"))
                {
                    await tables.DeleteTableAsync(table.Name);
                }
            }

            await new BlobServiceClient(BackupConnectionString).GetBlobContainerClient(BackupContainer).DeleteIfExistsAsync();
        }
        catch (Exception ex) when (ex is Azure.RequestFailedException or HttpRequestException or AggregateException)
        {
            TestContext.Progress.WriteLine($"The journey estate could not remove its storage ({Prefix}): {ex.Message}");
        }
    }

    private IEnumerable<string> Accounts() =>
        EastConnectionString is { } east ? [ConnectionString, east] : [ConnectionString];

    private static string TableConnectionString(int tablePort) =>
        $"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey={EmulatorKey};TableEndpoint=http://127.0.0.1:{tablePort}/devstoreaccount1;";

    private static string EmulatorConnectionString(int blobPort, int? queuePort, int? tablePort)
    {
        var connection = $"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey={EmulatorKey};BlobEndpoint=http://127.0.0.1:{blobPort}/devstoreaccount1;";
        if (queuePort is { } queue)
        {
            connection += $"QueueEndpoint=http://127.0.0.1:{queue}/devstoreaccount1;";
        }

        if (tablePort is { } table)
        {
            connection += $"TableEndpoint=http://127.0.0.1:{table}/devstoreaccount1;";
        }

        return connection;
    }

    private async Task WaitUntilReachableAsync(TimeSpan readyTimeout, CancellationToken cancellationToken)
    {
        var deadline = Stopwatch.StartNew();
        string? last = null;
        while (deadline.Elapsed < readyTimeout)
        {
            try
            {
                using var attempt = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                attempt.CancelAfter(TimeSpan.FromSeconds(5));
                await new TableServiceClient(ConnectionString).GetPropertiesAsync(attempt.Token);
                await new BlobServiceClient(ConnectionString).GetPropertiesAsync(attempt.Token);
                await new BlobServiceClient(BackupConnectionString).GetPropertiesAsync(attempt.Token);
                if (EastConnectionString is { } east)
                {
                    await new TableServiceClient(east).GetPropertiesAsync(attempt.Token);
                    await new BlobServiceClient(east).GetPropertiesAsync(attempt.Token);
                }

                foreach (var wal in WalConnectionStrings.Concat(EastWalConnectionStrings))
                {
                    await new TableServiceClient(wal).GetPropertiesAsync(attempt.Token);
                }

                _reached = true;
                return;
            }
            catch (Exception ex) when (ex is Azure.RequestFailedException or HttpRequestException or OperationCanceledException or AggregateException)
            {
                cancellationToken.ThrowIfCancellationRequested();
                last = ex.Message;
                await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
            }
        }

        throw Unavailable($"storage did not answer within {readyTimeout.TotalSeconds:0} seconds ({last})", Required);
    }

    private static async Task StartAzuriteAsync(string name, string ports, CancellationToken cancellationToken)
    {
        var (exit, output) = await DockerAsync(
            $"run -d --rm --name {name} {ports} {AzuriteImage} azurite --blobHost 0.0.0.0 --queueHost 0.0.0.0 --tableHost 0.0.0.0 --skipApiVersionCheck --loose --inMemoryPersistence",
            cancellationToken);
        if (exit != 0)
        {
            throw Unavailable($"'docker run {AzuriteImage}' exited {exit}: {output.Trim()}", Required);
        }
    }

    private static async Task RemoveContainersAsync(IEnumerable<string> names)
    {
        foreach (var name in names)
        {
            await DockerAsync($"rm -f {name}", CancellationToken.None);
        }
    }

    internal static async Task<(int Exit, string Output)> DockerAsync(string arguments, CancellationToken cancellationToken)
    {
        Process process;
        try
        {
            process = Process.Start(new ProcessStartInfo("docker", arguments)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            }) ?? throw Unavailable("the docker CLI did not start", Required);
        }
        catch (System.ComponentModel.Win32Exception ex)
        {
            throw Unavailable($"the docker CLI is not available ({ex.Message})", Required);
        }

        using (process)
        {
            var stdout = process.StandardOutput.ReadToEndAsync(cancellationToken);
            var stderr = process.StandardError.ReadToEndAsync(cancellationToken);
            await process.WaitForExitAsync(cancellationToken);
            return (process.ExitCode, await stdout + await stderr);
        }
    }
}
