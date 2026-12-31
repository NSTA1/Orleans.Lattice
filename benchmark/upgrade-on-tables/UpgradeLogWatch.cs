using System.Globalization;
using Azure.Data.Tables;

namespace Orleans.Lattice.Benchmark.UpgradeOnTables;

/// <summary>
/// Follows the lines that the silos add to the manifests of the log. The key of a packed one, which v10.6.0 cannot read, ends with an i.
/// </summary>
internal sealed class UpgradeLogWatch : IAsyncDisposable
{
    private readonly CancellationTokenSource _end = new();
    private readonly HashSet<(string, string)> _seen = [];
    private readonly Dictionary<string, SortedList<long, (long End, string Line)>> _ranges = [];
    private readonly List<string> _twice = [];
    private Task _watch = Task.CompletedTask;
    private int _packed, _rows;

    /// <summary>When the service stored the first packed line that was seen.</summary>
    internal DateTimeOffset? FirstPacked { get; private set; }

    /// <summary>The lines that hold a place in the log that another line holds too, which must not be. Told once.</summary>
    internal List<string> TakeTwice()
    {
        lock (_twice)
        {
            List<string> twice = [.. _twice];
            _twice.Clear();
            return twice;
        }
    }

    internal void Start() => _watch = WatchAsync();

    public override string ToString() => $"{_packed} packed, {_rows} with rows";

    public async ValueTask DisposeAsync()
    {
        await _end.CancelAsync();
        await _watch.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    private void NoteRange(TableEntity line)
    {
        var (start, end) = (long.Parse(line.RowKey.AsSpan(1).TrimEnd('i')), line.GetInt64("Offset")!.Value);
        var text = $"{line.PartitionKey}/{line.RowKey} to {end}, stored {line.Timestamp:HH:mm:ss.fff}";
        if (!_ranges.TryGetValue(line.PartitionKey, out var ranges))
        {
            _ranges[line.PartitionKey] = ranges = [];
        }

        // A line holds 99 places at the most.
        foreach (var (otherStart, other) in ranges.Where(r => r.Key <= end && r.Value.End >= start))
        {
            lock (_twice)
            {
                _twice.Add($"{text}, and {other.Line}");
            }
        }

        ranges[start] = (end, text);
    }

    private async Task WatchAsync()
    {
        var table = UpgradeStorage.Client().GetTableClient(UpgradeStorage.Log);
        var since = DateTimeOffset.UtcNow.AddMinutes(-5);
        while (!_end.IsCancellationRequested)
        {
            var from = since.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture);
            try
            {
                await foreach (var line in table.QueryAsync<TableEntity>(
                    $"PartitionKey ge '_m_|' and PartitionKey lt '_m_}}' and RowKey ge 'M' and RowKey lt 'N' and Timestamp ge datetime'{from}'",
                    select: ["PartitionKey", "RowKey", "Offset", "Timestamp"], cancellationToken: _end.Token))
                {
                    if (!_seen.Add((line.PartitionKey, line.RowKey)))
                    {
                        continue;
                    }

                    NoteRange(line);
                    since = line.Timestamp > since ? line.Timestamp.Value : since;
                    if (!line.RowKey.EndsWith('i'))
                    {
                        _rows++;
                        continue;
                    }

                    _packed++;
                    FirstPacked = FirstPacked < line.Timestamp ? FirstPacked : line.Timestamp;
                }

                // Lines of several partitions do not come in the order of their time.
                since -= TimeSpan.FromSeconds(2);
            }
            catch (Exception) when (!_end.IsCancellationRequested)
            {
                // Asked again.
            }

            await Task.Delay(2000, _end.Token);
        }
    }
}
