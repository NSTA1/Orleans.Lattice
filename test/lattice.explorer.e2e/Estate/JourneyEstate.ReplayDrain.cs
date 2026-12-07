using System.Globalization;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;

/// <summary>Readiness of a restarted silo beyond its gateway health check (#6480).</summary>
public sealed partial class JourneyEstate
{
    /// <summary>The silo-wide replay queue gauge, tagged <c>retained</c>; the queue is the sum over the tag.</summary>
    internal const string ReplayPermitsQueuedSeries = "orleans_lattice_wal_replay_permits_queued";

    /// <summary>The replay permits the silo has granted; it moves while the queue drains.</summary>
    internal const string ReplayPermitsServedSeries = "orleans_lattice_wal_replay_permits_served_total";

    private static readonly TimeSpan ReplayDrainStall = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan ReplayDrainCeiling = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Waits until silo <paramref name="index"/> of <paramref name="region"/> has drained the
    /// WAL replays its restart queued (#6480). A restarted silo passes its gateway health check
    /// as soon as it serves, but every activation it then takes on replays its WAL tail through
    /// a per-silo permit gate; until that queue drains, a system tree's activation waits behind
    /// view-tree replays and a read of its grants or schema can hang for minutes. The silo is
    /// restored only once its own scrape reads an empty queue. The wait is judged by whether
    /// replays keep being served, never by one fixed deadline: it fails when the queue has not
    /// moved for a stall window, or at a hang-guard ceiling, naming the queue it saw.
    /// </summary>
    /// <param name="region">The region.</param>
    /// <param name="index">The silo's index.</param>
    public async Task WaitForReplayDrainAsync(string region, int index)
    {
        var silo = RegionOf(region).Silos[index];
        var metrics = new Uri($"http://127.0.0.1:{silo.HttpPort}/metrics");
        double queued = double.NaN;
        double served = double.NaN;
        string? last = null;
        await ContractWait.UntilAdvancingAsync(
            $"{region} silo {index} to drain its WAL replay queue",
            async () =>
            {
                string text;
                try
                {
                    text = await _probe.GetStringAsync(metrics);
                }
                catch (HttpRequestException ex)
                {
                    last = ex.Message;
                    return false;
                }

                var reading = ReadReplayQueue(text);
                (queued, served) = (reading.Queued ?? double.NaN, reading.Served ?? double.NaN);
                last = reading.Queued is null ? $"no {ReplayPermitsQueuedSeries} series in the scrape" : null;
                return reading.Queued == 0;
            },
            () => HashCode.Combine(queued, served),
            ReplayDrainStall,
            ReplayDrainCeiling,
            () => $"queued={queued.ToString(CultureInfo.InvariantCulture)}, served={served.ToString(CultureInfo.InvariantCulture)}"
                + (last is null ? string.Empty : $", last={last}"));
    }

    /// <summary>
    /// The replay queue and served count in a Prometheus text scrape: each is the sum of every
    /// sample of its series, or <see langword="null"/> when the scrape has none.
    /// </summary>
    /// <param name="scrape">The scrape's text.</param>
    internal static (double? Queued, double? Served) ReadReplayQueue(string scrape)
    {
        ArgumentNullException.ThrowIfNull(scrape);
        double? queued = null;
        double? served = null;
        foreach (var raw in scrape.Split('\n'))
        {
            var line = raw.TrimEnd('\r');
            if (line.Length == 0 || line[0] == '#')
            {
                continue;
            }

            if (Sample(line, ReplayPermitsQueuedSeries) is { } q)
            {
                queued = (queued ?? 0) + q;
            }
            else if (Sample(line, ReplayPermitsServedSeries) is { } s)
            {
                served = (served ?? 0) + s;
            }
        }

        return (queued, served);
    }

    private static double? Sample(string line, string series)
    {
        if (!line.StartsWith(series, StringComparison.Ordinal) || line.Length == series.Length)
        {
            return null;
        }

        var next = line[series.Length];
        if (next != '{' && next != ' ')
        {
            return null;
        }

        var valueStart = next == '{' ? line.IndexOf("} ", series.Length, StringComparison.Ordinal) + 2 : series.Length + 1;
        if (valueStart < 2)
        {
            return null;
        }

        var token = line[valueStart..].Trim().Split(' ')[0];
        return double.TryParse(token, NumberStyles.Float, CultureInfo.InvariantCulture, out var value) ? value : null;
    }
}
