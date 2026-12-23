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
        var results = await Task.WhenAll(keys.Select(p => FollowAsync(p.Key.Tree, p.Key.Key, p.Value.Version, p.Value.At, p.Value.Touch, null, started, duration, interval, read, locate))).ConfigureAwait(false);
        var wrong = results.Where(static r => r.Wrong > 0).OrderBy(static r => r.End).ToList();
        if (wrong.Count > 0)
        {
            counters.Add("live:after-stop-wrong", wrong.Count);
        }

        say($"after-stop {label} keys={keys.Count} answered={results.Count(static r => r.Answers > 0)} wrong={wrong.Count} stillWrong={wrong.Count(static r => r.End == End.StillWrong)} touchedLater={wrong.Count(static r => r.End == End.Touched)} firstAnswerMsMedian={Median(results.Where(static r => r.Answers > 0).Select(static r => r.FirstAnswerMs))}");
        foreach (var line in wrong.Take(Named).Select(static r => r.Text))
        {
            say("  " + line);
        }
    }

    /// <summary>
    /// Reads every key whose contents are known, in groups, until each was answered or
    /// <paramref name="patience"/> is spent. A row that a leaf loses while it opens (#6985) is lost for
    /// good, but a later write to the key or a resize can hide that from the checks at the end. A wrong
    /// key is then followed as <see cref="WatchAsync"/> does, to tell a lost row from a late one.
    /// <paramref name="kind"/> names the report, and <paramref name="only"/> limits the keys.
    /// </summary>
    public async Task ReadAllAsync(
        string label, TimeSpan patience, TimeSpan duration, TimeSpan interval,
        Func<string, IReadOnlyList<string>, Task<IReadOnlyDictionary<string, int>>> readMany, Func<string, string, Task<int>> read, Func<string, string, Task<string>> locate,
        string kind = "after-start", Func<string, bool>? only = null)
    {
        ArgumentNullException.ThrowIfNull(readMany);
        var started = DateTime.UtcNow;
        var known = _acknowledged.Where(p => (only is null || only(p.Key.Key)) && IsUntouched(p.Key, p.Value.Touch)).ToList();
        var groups = known.GroupBy(static p => p.Key.Tree, StringComparer.Ordinal).SelectMany(static g => g.OrderBy(static p => p.Key.Key, StringComparer.Ordinal).Chunk(16)).ToList();
        var (checkedKeys, unread, skipped) = (0, 0, 0);
        var wrong = new ConcurrentBag<(string Tree, string Key, int Version, DateTime At, DateTime Touch, (int Version, DateTime At) Found)>();
        var waiting = new ConcurrentQueue<int>(Enumerable.Range(0, groups.Count));

        void Judge(int index, IReadOnlyDictionary<string, int>? found)
        {
            foreach (var entry in groups[index])
            {
                if (!IsUntouched(entry.Key, entry.Value.Touch))
                {
                    Interlocked.Increment(ref skipped);
                }
                else if (found is null)
                {
                    Interlocked.Increment(ref unread);
                }
                else
                {
                    Interlocked.Increment(ref checkedKeys);
                    var answer = found.GetValueOrDefault(entry.Key.Key, OracleModel.Absent);
                    if (answer != entry.Value.Version)
                    {
                        wrong.Add((entry.Key.Tree, entry.Key.Key, entry.Value.Version, entry.Value.At, entry.Value.Touch, (answer, DateTime.UtcNow)));
                    }
                }
            }
        }

        // A group that is not answered goes to the end of the queue, so that one slow leaf does not keep the others unread.
        await Task.WhenAll(Enumerable.Range(0, 8).Select(async _ =>
        {
            while (DateTime.UtcNow - started < patience && waiting.TryDequeue(out var next))
            {
                IReadOnlyDictionary<string, int> found;
                try
                {
                    found = await readMany(groups[next][0].Key.Tree, [.. groups[next].Select(static p => p.Key.Key)]).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    waiting.Enqueue(next);
                    await Task.Delay(interval, CancellationToken.None).ConfigureAwait(false);
                    continue;
                }

                Judge(next, found);
            }
        })).ConfigureAwait(false);

        foreach (var index in waiting)
        {
            Judge(index, found: null);
        }

        var followed = await Task.WhenAll(wrong.Take(Watched).Select(p =>
            FollowAsync(p.Tree, p.Key, p.Version, p.At, p.Touch, p.Found, DateTime.UtcNow, duration, interval, read, locate))).ConfigureAwait(false);
        int Ended(End end) => followed.Count(r => r.End == end);
        if (!wrong.IsEmpty)
        {
            counters.Add($"live:{kind}-wrong", wrong.Count);
        }

        say($"{kind} {label} known={known.Count} checked={checkedKeys} wrong={wrong.Count} followed={followed.Length} stillWrong={Ended(End.StillWrong)} noAnswer={Ended(End.NoAnswer)} touchedLater={Ended(End.Touched)} rightLater={Ended(End.Right)} unread={unread} touched={skipped} tookSec={(DateTime.UtcNow - started).TotalSeconds:0}");
        foreach (var line in followed.OrderBy(static r => r.End).Take(Named).Select(static r => r.Text))
        {
            say("  " + line);
        }
    }

    /// <summary>How following a key ended, worst first: only <see cref="StillWrong"/> says that a row may be lost.</summary>
    private enum End
    {
        StillWrong,
        NoAnswer,
        Touched,
        Right,
    }

    private async Task<(int Answers, int Wrong, End End, double FirstAnswerMs, string Text)> FollowAsync(
        string tree, string key, int version, DateTime at, DateTime touch, (int Version, DateTime At)? alreadyWrong, DateTime started, TimeSpan duration, TimeSpan interval,
        Func<string, string, Task<int>> read, Func<string, string, Task<string>> locate)
    {
        var (answers, wrongs, firstAnswer, found) = (0, alreadyWrong is null ? 0 : 1, 0d, alreadyWrong?.Version ?? 0);
        DateTime? firstWrong = alreadyWrong?.At, healed = null;
        var where = alreadyWrong is null ? "" : await locate(tree, key).ConfigureAwait(false);
        var touched = false;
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
                touched = true;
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
        var end = touched ? End.Touched : answers == 0 ? End.NoAnswer : wrongs > 0 && healed is null ? End.StillWrong : End.Right;
        var outcome = end switch
        {
            End.StillWrong => "still wrong after",
            End.NoAnswer => "not answered again for",
            End.Touched => "until another write to it started, after",
            _ => "right again after",
        };
        return (answers, wrongs, end, firstAnswer,
            $"{tree} {key}: found version {found}, acknowledged version {version} at {at:HH:mm:ss.fff}; first wrong {firstWrong:HH:mm:ss.fff}, {outcome} {lasted:0.0} s, {wrongs} wrong answers; {where}");
    }

    private bool IsUntouched((string, string) key, DateTime touch) => _touched.GetValueOrDefault(key) == touch;

    private static string Median(IEnumerable<double> values) =>
        values.Order().ToArray() is { Length: > 0 } sorted ? sorted[sorted.Length / 2].ToString("0", System.Globalization.CultureInfo.InvariantCulture) : "none";
}
