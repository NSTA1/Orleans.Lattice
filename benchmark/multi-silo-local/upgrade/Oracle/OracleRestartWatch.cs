using System.Collections.Concurrent;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Follows the keys written just before a silo stopped. A leaf that moves to another silo may open
/// without writes it has acknowledged (#6979), and only a read made soon after shows that: the keys
/// may be back before the checks at the end.
/// </summary>
internal sealed class OracleRestartWatch(OracleCounters counters, Action<string> say)
{
    private const int Watched = 256;
    private const int Named = 40;
    private readonly ConcurrentDictionary<(string Tree, string Key), DateTime> _touched = new();
    private readonly ConcurrentDictionary<(string Tree, string Key), (int Version, DateTime At, DateTime Touch)> _acknowledged = new();

    /// <summary>Says that a write to a key is about to start. What the key holds is not known again until it is acknowledged.</summary>
    public void Touch(string tree, string key) => _touched[(tree, key)] = DateTime.UtcNow;

    /// <summary>Says that the key now holds <paramref name="version"/>.</summary>
    public void Acknowledge(string tree, string key, int version) =>
        _acknowledged[(tree, key)] = (version, DateTime.UtcNow, _touched.GetValueOrDefault((tree, key)));

    /// <summary>
    /// Reads every key acknowledged within <paramref name="recent"/> at once and then every
    /// <paramref name="interval"/> for <paramref name="duration"/>, and reports how long each was
    /// answered wrongly. A key is left alone from the moment another write to it starts.
    /// </summary>
    public async Task WatchAsync(
        string label, TimeSpan recent, TimeSpan duration, TimeSpan interval, Func<string, string, Task<int>> read, Func<string, string, Task<string>> locate)
    {
        ArgumentNullException.ThrowIfNull(read);
        ArgumentNullException.ThrowIfNull(locate);
        var started = DateTime.UtcNow;
        var keys = _acknowledged
            .Where(p => p.Value.At >= started - recent && IsUntouched(p.Key, p.Value.Touch))
            .OrderByDescending(static p => p.Value.At)
            .Take(Watched)
            .ToList();
        var results = await Task.WhenAll(keys.Select(p => FollowAsync(p.Key.Tree, p.Key.Key, p.Value.Version, p.Value.At, p.Value.Touch))).ConfigureAwait(false);
        var wrong = results.Where(static r => r.Wrong > 0).ToList();
        if (wrong.Count > 0)
        {
            counters.Add("live:after-stop-wrong", wrong.Count);
        }

        say($"after-stop {label} keys={keys.Count} answered={results.Count(static r => r.Answers > 0)} wrong={wrong.Count} stillWrong={wrong.Count(static r => !r.Healed)} firstAnswerMsMedian={Median(results.Where(static r => r.Answers > 0).Select(static r => r.FirstAnswerMs))}");
        foreach (var line in wrong.Take(Named).Select(static r => r.Text))
        {
            say("  " + line);
        }

        async Task<(int Answers, int Wrong, bool Healed, double FirstAnswerMs, string Text)> FollowAsync(string tree, string key, int version, DateTime at, DateTime touch)
        {
            var (answers, wrongs, firstAnswer, found, where) = (0, 0, 0d, 0, "");
            DateTime? firstWrong = null, healed = null;
            while (DateTime.UtcNow - started < duration && healed is null)
            {
                int? seen = null;
                try
                {
                    seen = await read(tree, key).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Its leaf is still starting on another silo.
                }

                if (!IsUntouched((tree, key), touch))
                {
                    break;
                }

                if (seen is { } answer)
                {
                    firstAnswer = answers++ == 0 ? (DateTime.UtcNow - started).TotalMilliseconds : firstAnswer;
                    if (answer != version)
                    {
                        found = answer;
                        wrongs++;
                        if (firstWrong is null)
                        {
                            firstWrong = DateTime.UtcNow;
                            where = await locate(tree, key).ConfigureAwait(false);
                        }
                    }
                    else if (firstWrong is not null)
                    {
                        healed = DateTime.UtcNow;
                    }
                }

                await Task.Delay(interval).ConfigureAwait(false);
            }

            var lasted = firstWrong is { } from ? ((healed ?? DateTime.UtcNow) - from).TotalSeconds : 0;
            return (answers, wrongs, healed is not null, firstAnswer,
                $"{tree} {key}: found version {found}, acknowledged version {version} at {at:HH:mm:ss.fff}; first wrong {firstWrong:HH:mm:ss.fff}, {(healed is null ? "not seen right again, for" : "right again after")} {lasted:0.0} s, {wrongs} wrong answers; {where}");
        }
    }

    private bool IsUntouched((string, string) key, DateTime touch) => _touched.GetValueOrDefault(key) == touch;

    private static string Median(IEnumerable<double> values) =>
        values.Order().ToArray() is { Length: > 0 } sorted ? sorted[sorted.Length / 2].ToString("0", System.Globalization.CultureInfo.InvariantCulture) : "none";
}
