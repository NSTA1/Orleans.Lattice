using Azure.Data.Tables;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>Copies every table of one storage account to another, so that a cluster's storage can be examined without touching it.</summary>
internal static class OracleStorageCopy
{
    private const int Parallelism = 32;

    /// <summary>Copies from <paramref name="source"/> to <paramref name="target"/>. Nothing may write to the source meanwhile, and the target must be empty.</summary>
    public static async Task RunAsync(string source, string target)
    {
        var from = new TableServiceClient(source);
        var to = new TableServiceClient(target);
        await foreach (var table in from.QueryAsync().ConfigureAwait(false))
        {
            await to.CreateTableIfNotExistsAsync(table.Name).ConfigureAwait(false);
            var destination = to.GetTableClient(table.Name);
            var copied = 0;
            await Parallel.ForEachAsync(
                from.GetTableClient(table.Name).QueryAsync<TableEntity>(),
                new ParallelOptions { MaxDegreeOfParallelism = Parallelism },
                async (entity, ct) =>
                {
                    // Inserted, not replaced: Azurite measures a replaced row as base64 text and refuses one of
                    // 0.8 MB, which Azure stores.
                    await destination.AddEntityAsync(entity, ct).ConfigureAwait(false);
                    Interlocked.Increment(ref copied);
                }).ConfigureAwait(false);
            Console.WriteLine($"[oracle] copied table={table.Name} entities={copied}");
        }
    }
}
