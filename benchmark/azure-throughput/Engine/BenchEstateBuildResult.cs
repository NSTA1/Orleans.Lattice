namespace VehicleFleetSimulator.AzureThroughput.Engine;

/// <summary>Outcome of <see cref="BenchEstate.BuildAsync"/>.</summary>
/// <param name="Entries">WAL entries written across every tree and round.</param>
/// <param name="FailedAttempts">Calls that failed and were retried.</param>
/// <param name="LostCalls">Calls that still failed after every retry; their keys were not written that round.</param>
/// <param name="Elapsed">Wall-clock time of the build.</param>
internal readonly record struct BenchEstateBuildResult(long Entries, long FailedAttempts, long LostCalls, TimeSpan Elapsed);
