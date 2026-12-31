using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// A trim deletes the rows of a batch and then its manifest row. In between, a refused batch can store its own rows in the emptied place, and more of them than the manifest row names (issue #7131).
/// </summary>
[TestFixture]
public sealed class AzureTableWalEmptiedPlaceTests
{
    private const string TreeId = "tree-emptied";
    private ServiceProvider _services = null!;

    [OneTimeSetUp]
    public void OneTimeSetUp() => _services = new ServiceCollection().AddSerializer().BuildServiceProvider();

    [OneTimeTearDown]
    public void OneTimeTearDown() => _services.Dispose();

    private AzureTableWalStorageProvider Open(InMemoryWalTable table) => new(
        Options.Create(new AzureTableWalStorageOptions { ServiceClient = table.BuildServiceClient(), TableName = "Emptied", Compression = LatticeCompression.None, PipelinePhaseTwoCommits = false }),
        _services.GetRequiredService<Serializer<WalRecord>>());

    private static async Task<List<(long Offset, string Key)>> ReadAsync(AzureTableWalStorageProvider log)
    {
        List<(long, string)> read = [];
        await foreach (var entry in log.ReadAsync(TreeId, 0, fromOffsetExclusive: -1, maxEntries: 100, default))
            read.Add((entry.Offset, entry.Mutation.Key!));
        return read;
    }

    private static WalEntry[] Batch(long start, params string[] keys) =>
        [.. keys.Select((key, i) => new WalEntry { Offset = start + i, Mutation = new LatticeMutation { TreeId = TreeId, Key = key, Value = [1], Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero) } })];

    [Test]
    public async Task Read_returns_only_the_rows_that_the_manifest_names()
    {
        var table = new InMemoryWalTable();
        await using var log = Open(table);
        await log.AppendBatchAsync(TreeId, 0, Batch(0, "trimmed"), default);

        table.FaultAfterCommit = static actions => actions[0].ActionType == TableTransactionActionType.Delete ? new RequestFailedException("the answer is lost") : null;
        Assert.That(async () => await log.TrimAsync(TreeId, 0, 0, default), Throws.InstanceOf<RequestFailedException>());
        table.FaultAfterCommit = null;

        // Another activation of the log shard that still believes the log to be empty.
        Assert.That(async () => await log.AppendBatchAsync(TreeId, 0, Batch(0, "refused 0", "refused 1", "refused 2"), default), Throws.Exception);
        await log.ReconcileAsync(TreeId, 0, default);
        await log.AppendBatchAsync(TreeId, 0, Batch(1, "next 1", "next 2"), default);

        // This one has not asked for the trim watermark, so it reads what is left below it too.
        await using var fresh = Open(table);
        Assert.That((await ReadAsync(fresh)).Where(static entry => entry.Offset > 0), Is.EqualTo(new[] { (1L, "next 1"), (2L, "next 2") }));
        var encoded = await fresh.ReadEncodedAsync(TreeId, 0, -1, 100, Substitute.For<IWalRecordEncoder>(), default);
        Assert.That(encoded.Offsets.ToArray(), Is.EqualTo(new[] { 0L, 1L, 2L }));
    }

    /// <summary>What recovery in v10.6.0 leaves if a silo without <see cref="AzureTableWalStorageOptions.EliminateCandidateRowOnHotPath"/> named a shorter batch at the place of this one: the end is the other's.</summary>
    [Test]
    public async Task Read_ends_a_batch_where_the_manifest_does()
    {
        var table = new InMemoryWalTable();
        var partition = AzureTableWalStorageProvider.BuildManifestPartitionKey(TreeId, 0);
        await using (var other = Open(table))
            await other.AppendBatchAsync(TreeId, 0, Batch(0, "kept", "refused 1", "refused 2"), default);
        foreach (var row in new[] { AzureTableWalStorageProvider.BuildManifestRowKey(0), AzureTableWalStorageProvider.TailRowKey })
            table.Seed(new AzureTableWalEntity { PartitionKey = partition, RowKey = row, Offset = 0 });

        await using var log = Open(table);
        await log.ReconcileAsync(TreeId, 0, default);
        await log.AppendBatchAsync(TreeId, 0, Batch(1, "next 1"), default);

        Assert.That(await ReadAsync(log), Is.EqualTo(new[] { (0L, "kept"), (1L, "next 1") }));
    }
}
