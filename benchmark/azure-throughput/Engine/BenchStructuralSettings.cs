using System.Globalization;

namespace VehicleFleetSimulator.AzureThroughput.Engine;

/// <summary>What the writers of the structural scenario do.</summary>
internal enum BenchStructuralKind
{
    /// <summary>The scenario is off and the cohort runs its normal workload.</summary>
    Off,

    /// <summary>Batches of new keys, so leaves keep splitting.</summary>
    SplitBatch,

    /// <summary>Rounds of batches, each followed by a range delete of the round before.</summary>
    RangeDelete,
}

/// <summary>
/// Settings for the structural scenario (#6947): closed-loop writers whose batches split
/// leaves, or whose rounds are range-deleted, beside an open-loop background of point reads,
/// point writes, scans and atomic batches on the same tree. Read from
/// <c>BENCH_STRUCTURAL_*</c> on the producer; it replaces the cohort's normal workload.
/// </summary>
/// <param name="Kind">What the writers do (<c>BENCH_STRUCTURAL_SCENARIO</c>: <c>split-batch</c> or <c>range-delete</c>).</param>
/// <param name="Writers">Closed-loop writers (<c>BENCH_STRUCTURAL_WRITERS</c>); 1 is a lone writer.</param>
/// <param name="BatchKeys">Keys per batch (<c>BENCH_STRUCTURAL_BATCH_KEYS</c>).</param>
/// <param name="ValueBytes">Bytes per value (<c>BENCH_STRUCTURAL_VALUE_BYTES</c>).</param>
/// <param name="RoundBatches">Batches per range-deleted round (<c>BENCH_STRUCTURAL_ROUND_BATCHES</c>).</param>
/// <param name="BackgroundKeys">Keys the background works on, written before the window (<c>BENCH_STRUCTURAL_BACKGROUND_KEYS</c>).</param>
/// <param name="ReadRatePerSec">Background point reads per second (<c>BENCH_STRUCTURAL_READ_RATE</c>).</param>
/// <param name="WriteRatePerSec">Background point writes per second (<c>BENCH_STRUCTURAL_WRITE_RATE</c>).</param>
/// <param name="ScanRatePerSec">Background scans of a sixteenth of the background keys per second (<c>BENCH_STRUCTURAL_SCAN_RATE</c>).</param>
/// <param name="SagaRatePerSec">Background four-key atomic batches per second (<c>BENCH_STRUCTURAL_SAGA_RATE</c>).</param>
/// <param name="ReadBackRatePerSec">
/// Reads per second of a key the writers have just had acknowledged
/// (<c>BENCH_STRUCTURAL_READBACK_RATE</c>), <c>split-batch</c> only. One that comes back
/// absent is counted: nothing deletes those keys, so it is a wrong answer.
/// </param>
/// <param name="ReadBackManyRatePerSec">
/// The same for a <c>GetManyAsync</c> of <see cref="BenchStructuralScenario.ReadBackManyKeys"/>
/// such keys (<c>BENCH_STRUCTURAL_READBACKMANY_RATE</c>, off by default); each key is counted.
/// </param>
/// <param name="GetOrSetRatePerSec">
/// The same for a conditional write (<c>BENCH_STRUCTURAL_GETORSET_RATE</c>, off by default):
/// one that writes has replaced an acknowledged value.
/// </param>
/// <param name="SettleSec">
/// Seconds of quiet before the window opens and after the writers stop
/// (<c>BENCH_STRUCTURAL_SETTLE_SEC</c>). The first keeps the seeding's writes out of the
/// window; the second keeps in it the writes the last operations deferred.
/// </param>
internal sealed record BenchStructuralSettings(
    BenchStructuralKind Kind,
    int Writers,
    int BatchKeys,
    int ValueBytes,
    int RoundBatches,
    int BackgroundKeys,
    int ReadRatePerSec,
    int WriteRatePerSec,
    int ScanRatePerSec,
    int SagaRatePerSec,
    int ReadBackRatePerSec,
    int ReadBackManyRatePerSec,
    int GetOrSetRatePerSec,
    int SettleSec)
{
    /// <summary>Whether the scenario replaces the cohort's normal workload.</summary>
    public bool Enabled => Kind != BenchStructuralKind.Off;

    /// <summary>Reads the settings through <paramref name="env"/> (an environment lookup).</summary>
    /// <exception cref="ArgumentException"><c>BENCH_STRUCTURAL_SCENARIO</c> names no scenario.</exception>
    public static BenchStructuralSettings FromEnvironment(Func<string, string?> env)
    {
        ArgumentNullException.ThrowIfNull(env);
        var raw = env("BENCH_STRUCTURAL_SCENARIO");
        var kind = raw switch
        {
            null or "" or "off" => BenchStructuralKind.Off,
            "split-batch" => BenchStructuralKind.SplitBatch,
            "range-delete" => BenchStructuralKind.RangeDelete,
            _ => throw new ArgumentException($"BENCH_STRUCTURAL_SCENARIO '{raw}' is not 'split-batch', 'range-delete' or 'off'.", nameof(env)),
        };
        return new BenchStructuralSettings(
            kind,
            Writers: Read(env, "BENCH_STRUCTURAL_WRITERS", 1, 1, 256),
            BatchKeys: Read(env, "BENCH_STRUCTURAL_BATCH_KEYS", 32, 1, 4096),
            ValueBytes: Read(env, "BENCH_STRUCTURAL_VALUE_BYTES", 8192, 1, 48 * 1024),
            RoundBatches: Read(env, "BENCH_STRUCTURAL_ROUND_BATCHES", 8, 1, 1024),
            BackgroundKeys: Read(env, "BENCH_STRUCTURAL_BACKGROUND_KEYS", 4096, 64, 1_000_000),
            ReadRatePerSec: Read(env, "BENCH_STRUCTURAL_READ_RATE", 20, 0, 10_000),
            WriteRatePerSec: Read(env, "BENCH_STRUCTURAL_WRITE_RATE", 10, 0, 10_000),
            ScanRatePerSec: Read(env, "BENCH_STRUCTURAL_SCAN_RATE", 1, 0, 1_000),
            SagaRatePerSec: Read(env, "BENCH_STRUCTURAL_SAGA_RATE", 2, 0, 1_000),
            ReadBackRatePerSec: Read(env, "BENCH_STRUCTURAL_READBACK_RATE", 20, 0, 10_000),
            ReadBackManyRatePerSec: Read(env, "BENCH_STRUCTURAL_READBACKMANY_RATE", 0, 0, 10_000),
            GetOrSetRatePerSec: Read(env, "BENCH_STRUCTURAL_GETORSET_RATE", 0, 0, 10_000),
            SettleSec: Read(env, "BENCH_STRUCTURAL_SETTLE_SEC", 20, 0, 3600));
    }

    /// <summary>The settings as <c>name=value</c> tokens for the producer's log.</summary>
    public string Describe() => string.Create(CultureInfo.InvariantCulture,
        $"scenario={(Kind == BenchStructuralKind.SplitBatch ? "split-batch" : "range-delete")} writers={Writers} batchKeys={BatchKeys} valueBytes={ValueBytes} roundBatches={RoundBatches} backgroundKeys={BackgroundKeys} readRate={ReadRatePerSec} writeRate={WriteRatePerSec} scanRate={ScanRatePerSec} sagaRate={SagaRatePerSec} readBackRate={ReadBackRatePerSec} readBackManyRate={ReadBackManyRatePerSec} getOrSetRate={GetOrSetRatePerSec} settleSec={SettleSec}");

    private static int Read(Func<string, string?> env, string name, int fallback, int min, int max) =>
        int.TryParse(env(name), NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) ? Math.Clamp(value, min, max) : fallback;
}
