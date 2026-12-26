using System.Globalization;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Follows every WAL partition of a tree, across a resize and in its copy, and keeps each record's header in a file.
/// The log itself is trimmed within a minute here, and is what explains a key that later goes wrong.
/// </summary>
/// <param name="grains">The cluster.</param>
/// <param name="tree">The tree to follow.</param>
/// <param name="path">The file.</param>
/// <param name="headsOnly">Read no record and only follow how long the log is: the silos record their own writes.</param>
internal sealed class OracleLogRecorder(IGrainFactory grains, string tree, string path, bool headsOnly)
{
    private static readonly TimeSpan Every = TimeSpan.FromSeconds(2);
    private readonly Dictionary<string, long> _next = new(StringComparer.Ordinal);
    private readonly HashSet<string> _physicalTrees = new(StringComparer.Ordinal) { tree };

    /// <summary>How many records each partition of the tree itself, not of a copy, has had on average.</summary>
    public long PerPartition { get; private set; }

    /// <summary>Records until <paramref name="stop"/>. A partition that cannot be read is tried again on the next round.</summary>
    public async Task RunAsync(CancellationToken stop)
    {
        await using var file = new StreamWriter(path);
        await file.WriteLineAsync("seen\tphysicalTree\tpartition\tsequence\top\tkey\tendExclusive\tshard\tstamp\ttombstone\tmigrated\tprepared\ttx").ConfigureAwait(false);
        while (!stop.IsCancellationRequested)
        {
            try
            {
                _physicalTrees.Add((await grains.GetGrain<ILattice>(tree).GetRoutingAsync(forceRefresh: true).ConfigureAwait(false)).PhysicalTreeId);

                // A resize fills its copy long before it swaps, and the copy's log is trimmed as well.
                _physicalTrees.UnionWith(await grains.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetAllTreeIdsAsync($"{tree}/resized/").ConfigureAwait(false));
            }
            catch (Exception)
            {
                // The silo that was asked is being replaced.
            }

            foreach (var physical in _physicalTrees)
            {
                for (var partition = 0; partition < LatticeOptions.DefaultWalPartitions; partition++)
                {
                    await FollowAsync(file, physical, partition).ConfigureAwait(false);
                }
            }

            PerPartition = Enumerable.Range(0, LatticeOptions.DefaultWalPartitions).Sum(p => _next.GetValueOrDefault($"{tree}/{p}")) / LatticeOptions.DefaultWalPartitions;
            await file.FlushAsync(CancellationToken.None).ConfigureAwait(false);
            await Task.Delay(Every, CancellationToken.None).ConfigureAwait(false);
        }
    }

    private async Task FollowAsync(StreamWriter file, string physical, int partition)
    {
        var key = $"{physical}/{partition}";
        try
        {
            var wal = grains.GetGrain<IWalShardGrain>(key);
            var head = await wal.GetReadableHeadAsync(CancellationToken.None).ConfigureAwait(false);
            if (headsOnly)
            {
                _next[key] = head;
                return;
            }

            var from = _next.GetValueOrDefault(key);
            var floor = await wal.GetResumeFloorAsync(CancellationToken.None).ConfigureAwait(false);
            if (floor > from)
            {
                if (from < head)
                {
                    Console.WriteLine($"[oracle] recorder missed {key} from {from} to {floor}: trimmed before it was read");
                }

                from = floor;
            }

            while (from < head)
            {
                var page = await wal.ReadAsync(from, 500, CancellationToken.None).ConfigureAwait(false);
                foreach (var entry in page.Entries)
                {
                    var r = entry.Entry;
                    await file.WriteLineAsync(string.Create(CultureInfo.InvariantCulture,
                        $"{DateTime.UtcNow:HH:mm:ss.fff}\t{physical}\t{partition}\t{entry.Sequence}\t{r.Op}\t{r.Key}\t{r.EndExclusiveKey?.Replace('\0', '~')}\t{r.ShardIndex}\t{new DateTime(r.Timestamp.WallClockTicks):HH:mm:ss.fffffff}:{r.Timestamp.Counter}\t{r.IsTombstone}\t{r.IsMigrated}\t{r.IsPrepared}\t{r.TransactionId:N}")).ConfigureAwait(false);
                }

                if (page.NextSequence <= from)
                {
                    break;
                }

                from = page.NextSequence;
            }

            _next[key] = from;
        }
        catch (Exception)
        {
            // Its silo is being replaced; the next round reads on from the same place.
        }
    }
}
