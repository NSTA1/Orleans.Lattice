using System.Globalization;

namespace VehicleFleetSimulator.AzureThroughput.Engine;

/// <summary>
/// Settings for the estate scenario (#6917): a set of extra trees, built with a
/// WAL backlog before the measured window, that the cluster's background
/// maintenance (WAL GC passes, storage-usage polls, leaf coverage-lag drives,
/// compaction) then works on while foreground traffic runs. Read from
/// <c>BENCH_ESTATE_*</c> on the producer; <see cref="Trees"/> = 0 turns the
/// scenario off and leaves a cohort unchanged.
/// </summary>
/// <param name="Trees">Estate trees to build (<c>BENCH_ESTATE_TREES</c>); 0 disables the scenario.</param>
/// <param name="KeysPerTree">Live keys per estate tree (<c>BENCH_ESTATE_KEYS_PER_TREE</c>).</param>
/// <param name="Rounds">
/// Times every key is written (<c>BENCH_ESTATE_ROUNDS</c>). Every round after the
/// first only overwrites, so the WAL holds <c>Rounds x KeysPerTree</c> entries per
/// tree for <c>KeysPerTree</c> live keys: the backlog the WAL GC has to trim.
/// </param>
/// <param name="BuildParallelism">Trees built concurrently (<c>BENCH_ESTATE_BUILD_PARALLELISM</c>).</param>
/// <param name="IdleSec">
/// Seconds to wait after the build before the measured window opens
/// (<c>BENCH_ESTATE_IDLE_SEC</c>), so idle estate grains can deactivate and the
/// background maintenance reaches its steady cadence.
/// </param>
/// <param name="ProbeRatePerSec">
/// Foreground probe calls per second against the estate during the measured
/// window (<c>BENCH_ESTATE_PROBE_RATE</c>); 0 disables the probe.
/// </param>
/// <param name="ProbeConcurrency">
/// Probe calls in flight at most (<c>BENCH_ESTATE_PROBE_CONCURRENCY</c>); a due
/// probe beyond it is counted as shed rather than queued.
/// </param>
/// <param name="ProbeWritePercent">Share of probes that write rather than read (<c>BENCH_ESTATE_PROBE_WRITE_PERCENT</c>).</param>
/// <param name="ProbeTimeoutSec">Client-side deadline per probe call (<c>BENCH_ESTATE_PROBE_TIMEOUT_SEC</c>).</param>
/// <param name="ProbeReportSec">Cadence of the per-window probe lines (<c>BENCH_ESTATE_PROBE_REPORT_SEC</c>).</param>
/// <param name="ShardCount">
/// Shards per estate tree (<c>BENCH_ESTATE_SHARD_COUNT</c>); 0 keeps the library
/// default. Fewer shards mean fewer, larger WAL appends per build call.
/// </param>
/// <param name="WalAccounts">
/// WAL accounts each estate tree's partitions are spread across
/// (<c>BENCH_ESTATE_WAL_ACCOUNTS</c>), as <c>BENCH_WAL_ACCOUNTS</c> spreads the
/// cohort's own tree; 1 (the default) leaves the estate on the default account.
/// </param>
internal sealed record BenchEstateSettings(
    int Trees,
    int KeysPerTree,
    int Rounds,
    int BuildParallelism,
    int IdleSec,
    int ProbeRatePerSec,
    int ProbeConcurrency,
    int ProbeWritePercent,
    int ProbeTimeoutSec,
    int ProbeReportSec,
    int ShardCount = 0,
    int WalAccounts = 1)
{
    /// <summary>Whether the estate scenario runs at all.</summary>
    public bool Enabled => Trees > 0 && KeysPerTree > 0 && Rounds > 0;

    /// <summary>Whether the foreground probe runs during the measured window.</summary>
    public bool ProbeEnabled => Enabled && ProbeRatePerSec > 0;

    /// <summary>Reads the settings through <paramref name="env"/> (an environment lookup).</summary>
    public static BenchEstateSettings FromEnvironment(Func<string, string?> env)
    {
        ArgumentNullException.ThrowIfNull(env);
        return new BenchEstateSettings(
            Trees: Read(env, "BENCH_ESTATE_TREES", 0, 0, 999),
            KeysPerTree: Read(env, "BENCH_ESTATE_KEYS_PER_TREE", 2048, 1, 1_000_000),
            Rounds: Read(env, "BENCH_ESTATE_ROUNDS", 4, 1, 1000),
            BuildParallelism: Read(env, "BENCH_ESTATE_BUILD_PARALLELISM", 4, 1, 256),
            IdleSec: Read(env, "BENCH_ESTATE_IDLE_SEC", 0, 0, 3600),
            ProbeRatePerSec: Read(env, "BENCH_ESTATE_PROBE_RATE", 0, 0, 10_000),
            ProbeConcurrency: Read(env, "BENCH_ESTATE_PROBE_CONCURRENCY", 32, 1, 4096),
            ProbeWritePercent: Read(env, "BENCH_ESTATE_PROBE_WRITE_PERCENT", 50, 0, 100),
            ProbeTimeoutSec: Read(env, "BENCH_ESTATE_PROBE_TIMEOUT_SEC", 30, 1, 3600),
            ProbeReportSec: Read(env, "BENCH_ESTATE_PROBE_REPORT_SEC", 5, 1, 3600),
            ShardCount: Read(env, "BENCH_ESTATE_SHARD_COUNT", 0, 0, 1024),
            WalAccounts: Read(env, "BENCH_ESTATE_WAL_ACCOUNTS", 1, 1, 16));
    }

    /// <summary>The tree id of estate tree <paramref name="index"/> under the cohort's tree <paramref name="treeId"/>.</summary>
    public static string TreeIdFor(string treeId, int index) =>
        string.Create(CultureInfo.InvariantCulture, $"{treeId}-estate-{index:D3}");

    /// <summary>The key of estate key <paramref name="index"/>; the same in every estate tree.</summary>
    public static string KeyFor(int index) =>
        string.Create(CultureInfo.InvariantCulture, $"e{index:D7}");

    /// <summary>Deterministic payload for <paramref name="key"/> written in round <paramref name="round"/>.</summary>
    public static byte[] PayloadFor(int key, int round)
    {
        var payload = new byte[BenchPreseed.PayloadBytes];
        for (var b = 0; b < payload.Length; b++) payload[b] = (byte)((key + round + b) & 0xFF);
        return payload;
    }

    /// <summary>The settings as one <c>key=value</c> line fragment.</summary>
    public string Describe() => string.Create(
        CultureInfo.InvariantCulture,
        $"trees={Trees} keysPerTree={KeysPerTree} rounds={Rounds} shardCount={ShardCount} walAccounts={WalAccounts} buildParallelism={BuildParallelism} idleSec={IdleSec} probeRate={ProbeRatePerSec} probeConcurrency={ProbeConcurrency} probeWritePercent={ProbeWritePercent} probeTimeoutSec={ProbeTimeoutSec}");

    private static int Read(Func<string, string?> env, string name, int fallback, int min, int max) =>
        int.TryParse(env(name), NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? Math.Clamp(value, min, max)
            : fallback;
}
