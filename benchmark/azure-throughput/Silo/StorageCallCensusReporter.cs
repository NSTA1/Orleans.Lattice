// Prints the storage-call census (#6917); see StorageCallCensus.cs.

using System.Diagnostics;
using Microsoft.Extensions.Hosting;

namespace VehicleFleetSimulator.AzureThroughput.Silo;

/// <summary>Prints <see cref="StorageCallCensus"/> windows and the final totals.</summary>
internal sealed class StorageCallCensusReporter : BackgroundService
{
    private readonly long _startedAt = Stopwatch.GetTimestamp();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var census = StorageCallCensus.Instance;
        if (census is null) return;

        Console.WriteLine($"[silo] storageCensusSec={StorageCallCensus.ReportSec}");
        try
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(StorageCallCensus.ReportSec));
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                census.WriteWindow(Stopwatch.GetElapsedTime(_startedAt).TotalSeconds, Console.WriteLine);
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            census.WriteFinal(Console.WriteLine);
        }
    }
}
