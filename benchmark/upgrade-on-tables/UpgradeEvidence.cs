using System.Globalization;
using System.Text;
using System.Text.Json;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Orleans.Lattice.Benchmark.UpgradeOnTables;

/// <summary>What the tables say when a counter is wrong: all records of its key in the log, with the ends of the batches that changed it. And which silos the cluster took for dead.</summary>
internal static class UpgradeEvidence
{
    /// <summary>Writes the log of the keys to a file. The log has to be whole: see <c>--evidence</c>.</summary>
    internal static async Task SaveAsync(string path, IEnumerable<(string Tree, string Key)> wrong)
    {
        // A silo that is never started: only for its services.
        using IHost silo = UpgradeSilo.Build(9);
        var store = silo.Services.GetRequiredService<IWalStorageProvider>();
        var options = silo.Services.GetRequiredService<IOptionsMonitor<LatticeOptions>>();
        await using var file = new StreamWriter(path);
        foreach (var tree in wrong.GroupBy(static one => one.Tree, static one => one.Key))
        {
            List<string> trimmed = [];
            HashSet<string> keys = [.. tree];
            var (records, ends) = (new List<(int Partition, WalEntry Entry)>(), new List<(int Partition, WalEntry Entry)>());
            for (var partition = 0; partition < options.Get(tree.Key).WalPartitions; partition++)
            {
                trimmed.Add($"{partition}/{await store.GetLowestOffsetAsync(tree.Key, partition, CancellationToken.None)} of {await store.GetHighestOffsetAsync(tree.Key, partition, CancellationToken.None)}");
                await foreach (var entry in store.ReadAsync(tree.Key, partition, -1, int.MaxValue, CancellationToken.None))
                {
                    if (entry.Mutation.Kind is MutationKind.TxCommit or MutationKind.TxAbort)
                    {
                        ends.Add((partition, entry));
                    }
                    else if (entry.Mutation.Key is { } key && keys.Contains(key))
                    {
                        records.Add((partition, entry));
                    }
                }
            }

            foreach (var key in keys.Order(StringComparer.Ordinal))
            {
                await file.WriteLineAsync($"==== {tree.Key}/{key}");
                var own = records.Where(one => one.Entry.Mutation.Key == key).ToList();
                HashSet<Guid> batches = [.. own.Where(static one => one.Entry.Mutation.IsPrepared).Select(static one => one.Entry.Mutation.TransactionId)];
                await file.WriteLineAsync($"trimmed up to: {string.Join(", ", trimmed)}");
                foreach (var (partition, entry) in own.Concat(ends.Where(end => batches.Contains(end.Entry.Mutation.TransactionId))).OrderBy(static one => one.Entry.Mutation.Timestamp).ThenBy(static one => one.Entry.Offset))
                {
                    var record = entry.Mutation;
                    await file.WriteLineAsync($"{new DateTime(record.Timestamp.WallClockTicks, DateTimeKind.Utc):HH:mm:ss.ffffff}.{record.Timestamp.Counter} {partition}/{entry.Offset} {record.Kind} {record.TransactionId.ToString("N")[..6]}{(record.IsPrepared ? " prepared" : "")}{(record.IsBackstop ? " row-at-end" : "")}{(record.IsMerge ? " merge" : "")} shard {record.ShardIndex} {record.Mode} change {Text(record.Delta)} value {Text(record.Value)}");
                }
            }
        }
    }

    /// <summary>
    /// The committed changes that a batch brought late: the value that it had computed when it was staged lacks an increase that stands before its prepare in the log. It was carried out long after
    /// its caller had been told that it failed, or beside other calls. Whoever stores such a value as it is takes the increase away. The log has to be whole: see <c>--evidence</c>.
    /// </summary>
    internal static async Task<List<string>> LateBatchesAsync(DateTimeOffset oldSilosGone)
    {
        using IHost silo = UpgradeSilo.Build(9);
        var store = silo.Services.GetRequiredService<IWalStorageProvider>();
        var options = silo.Services.GetRequiredService<IOptionsMonitor<LatticeOptions>>();
        List<string> told = [];
        foreach (var tree in new[] { UpgradeCounters.Free, UpgradeCounters.Declared })
        {
            HashSet<Guid> committed = [];
            List<(Guid Batch, DateTime At, LatticeMergeMode Kind)> late = [];
            for (var partition = 0; partition < options.Get(tree).WalPartitions; partition++)
            {
                Dictionary<(string Key, string Replica), long> counted = [];
                await foreach (var entry in store.ReadAsync(tree, partition, -1, int.MaxValue, CancellationToken.None))
                {
                    var record = entry.Mutation;
                    if (record.Kind == MutationKind.TxCommit)
                    {
                        committed.Add(record.TransactionId);
                    }
                    else if (record is { Kind: MutationKind.Set, IsMerge: false, IsBackstop: false, Key: { } key, Delta: { } change })
                    {
                        if (!record.IsPrepared)
                        {
                            foreach (var (replica, share) in Shares(change))
                            {
                                counted[(key, replica)] = Math.Max(share, counted.GetValueOrDefault((key, replica)));
                            }
                        }
                        else if (record.Value is { } whole && Shares(whole) is var held && counted.Any(one => one.Key.Key == key && one.Value > held.GetValueOrDefault(one.Key.Replica)))
                        {
                            late.Add((record.TransactionId, new DateTime(record.Timestamp.WallClockTicks, DateTimeKind.Utc), record.Mode));
                        }
                    }
                }
            }

            late.RemoveAll(one => !committed.Contains(one.Batch));
            var after = late.Where(one => one.At > oldSilosGone.UtcDateTime).ToList();
            told.Add($"{tree}: {late.Count} changes of committed batches came later than an increase that their value lacks, {after.Count} of them after the last silo of v10.6.0 was gone ({string.Join(", ", after.GroupBy(static one => one.Kind).Select(static g => $"{g.Count()} logged as {g.Key}"))})");
        }

        return told;
    }

    /// <summary>All records of a shard between two times of day, in the order of the log.</summary>
    internal static async Task<List<string>> NearAsync(string tree, int shard, TimeSpan from, TimeSpan until)
    {
        using IHost silo = UpgradeSilo.Build(9);
        var store = silo.Services.GetRequiredService<IWalStorageProvider>();
        List<(HybridLogicalClock At, string Text)> told = [];
        for (var partition = 0; partition < silo.Services.GetRequiredService<IOptionsMonitor<LatticeOptions>>().Get(tree).WalPartitions; partition++)
        {
            await foreach (var entry in store.ReadAsync(tree, partition, -1, int.MaxValue, CancellationToken.None))
            {
                var record = entry.Mutation;
                var at = new DateTime(Math.Max(0, record.Timestamp.WallClockTicks), DateTimeKind.Utc);
                if (at.TimeOfDay >= from && at.TimeOfDay <= until && (shard < 0 || record.ShardIndex == shard || record.Kind is not MutationKind.Set))
                {
                    told.Add((record.Timestamp, $"{at:HH:mm:ss.fff} {partition}/{entry.Offset} {record.Kind} shard {record.ShardIndex} {record.Key}{(record.EndExclusiveKey is { } end ? $" to {end}" : "")}{(record.IsPrepared ? " prepared" : "")}{(record.IsMerge ? " merge" : "")}{(record.IsBackstop ? " row-at-end" : "")} {record.TransactionId.ToString("N")[..6]} {Text(record.Delta)}"));
                }
            }
        }

        return [.. told.OrderBy(static one => one.At).Select(static one => one.Text)];
    }

    /// <summary>
    /// The single increases that were added to less than their writer had already counted on the key: what the read before them found was older than the log, or nothing at all.
    /// A batch's change is not looked at, for its value is computed when it is staged.
    /// </summary>
    internal static async Task<List<string>> ResetsAsync()
    {
        using IHost silo = UpgradeSilo.Build(9);
        var store = silo.Services.GetRequiredService<IWalStorageProvider>();
        var options = silo.Services.GetRequiredService<IOptionsMonitor<LatticeOptions>>();
        List<string> told = [];
        foreach (var tree in new[] { UpgradeCounters.Free, UpgradeCounters.Declared })
        {
            for (var partition = 0; partition < options.Get(tree).WalPartitions; partition++)
            {
                Dictionary<(string Key, string Replica), (long Share, string From)> counted = [];
                await foreach (var entry in store.ReadAsync(tree, partition, -1, int.MaxValue, CancellationToken.None))
                {
                    if (entry.Mutation is not { Kind: MutationKind.Set, IsMerge: false, IsBackstop: false, IsPrepared: false, Key: { } key, Delta: { } change } record)
                    {
                        continue;
                    }

                    var at = $"{new DateTime(record.Timestamp.WallClockTicks, DateTimeKind.Utc):HH:mm:ss.fff} {partition}/{entry.Offset} shard {record.ShardIndex}";
                    foreach (var (replica, share) in Shares(change))
                    {
                        if (counted.TryGetValue((key, replica), out var before) && share < before.Share)
                        {
                            told.Add($"{at} {tree}/{key} {replica} {share} after {before.Share} of {before.From}");
                        }

                        if (share >= before.Share)
                        {
                            counted[(key, replica)] = (share, at);
                        }
                    }
                }
            }
        }

        return told;
    }

    private static Dictionary<string, long> Shares(byte[] counter)
    {
        using var read = JsonDocument.Parse(counter);
        return read.RootElement.TryGetProperty("Increments", out var shares) && shares.ValueKind == JsonValueKind.Object
            ? shares.EnumerateObject().ToDictionary(static one => one.Name, static one => one.Value.GetInt64(), StringComparer.Ordinal) : [];
    }

    /// <summary>The silos that the cluster suspected or declared dead although this program had not ended them.</summary>
    internal static async Task<List<string>> NotEndedByUsAsync(IReadOnlyDictionary<int, DateTimeOffset> endedAt)
    {
        List<string> found = [];
        await foreach (var row in UpgradeStorage.Client().GetTableClient(UpgradeStorage.Members).QueryAsync<TableEntity>())
        {
            if (row.GetString("Status") is not { } status)
            {
                continue;
            }

            var suspected = row.GetString("SuspectingSilos");
            var started = DateTimeOffset.TryParse(row.GetString("StartTime")?.Replace(" GMT", "Z", StringComparison.Ordinal), CultureInfo.InvariantCulture, out var at) ? at : DateTimeOffset.MaxValue;
            if (int.TryParse(row.GetString("Port"), out var port) && (status == "Dead" || !string.IsNullOrEmpty(suspected)) && !(endedAt.TryGetValue(port, out var ended) && ended > started))
            {
                found.Add($"{row.RowKey} is {status}, suspected by {suspected} at {row.GetString("SuspectingTimes")}");
            }
        }

        return found;
    }

    private static string Text(byte[]? bytes) => bytes is null ? "-" : Encoding.UTF8.GetString(bytes) is var text && text.All(static c => c is >= ' ' and < (char)127) ? text : Convert.ToHexString(bytes.AsSpan(0, Math.Min(bytes.Length, 160)));
}
