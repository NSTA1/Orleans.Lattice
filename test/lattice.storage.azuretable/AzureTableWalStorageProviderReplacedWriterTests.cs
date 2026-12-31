using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// Two activations of one log shard on one table (issue #7107). The old one has lost its view of <c>TAIL</c>
/// without knowing that it was replaced, and must not write in a place the new one's readers have passed.
/// </summary>
[TestFixture]
public class AzureTableWalStorageProviderReplacedWriterTests
{
    private const string TreeId = "tree-replaced-writer";
    private const int ShardIndex = 0;

    private ServiceProvider _services = null!;

    [OneTimeSetUp]
    public void OneTimeSetUp() => _services = new ServiceCollection().AddSerializer().BuildServiceProvider();

    [OneTimeTearDown]
    public void OneTimeTearDown() => _services.Dispose();

    private AzureTableWalStorageProvider Activation(InMemoryWalTable table, bool withoutCandidateRows) => new(
        Options.Create(new AzureTableWalStorageOptions
        {
            ServiceClient = table.BuildServiceClient(),
            TableName = "Treplacedwriter",
            Compression = LatticeCompression.None,
            EliminateCandidateRowOnHotPath = withoutCandidateRows,
        }),
        _services.GetRequiredService<Serializer<WalRecord>>(),
        saturationSignal: null,
        compressors: [new ZstdLatticeCompressor(3)]);

    private static async Task AppendAsync(AzureTableWalStorageProvider activation, long offset, int count = 1)
    {
        var entries = Enumerable.Range(0, count)
            .Select(i => new WalEntry
            {
                Offset = offset + i,
                Mutation = new LatticeMutation { TreeId = TreeId, Kind = MutationKind.Set, Key = $"k{offset + i}", Value = [(byte)(offset + i)] },
            })
            .ToList();
        await activation.AppendBatchAsync(TreeId, ShardIndex, entries, CancellationToken.None);
        await activation.FlushPhaseTwoAsync(CancellationToken.None);
    }

    private static async Task<List<long>> ReadAsync(AzureTableWalStorageProvider activation)
    {
        var offsets = new List<long>();
        await foreach (var entry in activation.ReadAsync(TreeId, ShardIndex, -1L, 100, CancellationToken.None))
            offsets.Add(entry.Offset);
        return offsets;
    }

    private static bool IsManifestCommit(IReadOnlyList<TableTransactionAction> actions) =>
        actions.Any(a => ((AzureTableWalEntity)a.Entity).RowKey == AzureTableWalStorageProvider.TailRowKey);

    [Test]
    public async Task Replaced_activation_confirms_no_write_in_a_free_place_that_readers_have_passed(
        [Values] bool withoutCandidateRows, [Values] bool anotherCallHasReadTheTail, [Values] bool oldOnePacks)
    {
        var table = new InMemoryWalTable();
        await using var old = Activation(table, withoutCandidateRows);
        old.PackedBatchesForTesting = oldOnePacks;
        await using var replacement = Activation(table, withoutCandidateRows);

        // The old activation's commit is stored and its response is lost. The new one opens the shard before the old
        // one has looked whether its commit was stored.
        var opened = 0;
        table.ResendAfterCommit = actions =>
        {
            if (!IsManifestCommit(actions) || Interlocked.Exchange(ref opened, 1) != 0)
                return false;
            replacement.ReconcileAsync(TreeId, ShardIndex, CancellationToken.None).GetAwaiter().GetResult();
            return true;
        };
        await AppendAsync(old, offset: 0, count: 3);
        Assert.That(opened, Is.EqualTo(1), "precondition: the new activation opened during the resend");
        Assert.That(await replacement.GetHighestOffsetAsync(TreeId, ShardIndex, CancellationToken.None), Is.EqualTo(2L));

        // The new activation writes at 3 and at 4 together. The rows at 3 are refused for certain.
        var refused = AzureTableWalStorageProvider.BuildBatchPartitionKey(TreeId, ShardIndex, 3);
        table.BeforeTransaction = actions =>
        {
            if (actions[0].Entity.PartitionKey == refused)
                throw new RequestFailedException(400, "InvalidInput", "InvalidInput", innerException: null);
        };
        var atThree = AppendAsync(replacement, offset: 3);
        var atFour = AppendAsync(replacement, offset: 4);
        await Assert.ThatAsync(() => atThree, Throws.Exception);
        await atFour;
        table.BeforeTransaction = null;
        await replacement.ReconcileAsync(TreeId, ShardIndex, CancellationToken.None);
        Assert.That(await ReadAsync(replacement), Is.EqualTo(new[] { 0L, 1L, 2L, 4L }), "precondition: 3 is free, and readers pass it");

        // The append then finds the view of TAIL filled again, and does not read it itself.
        if (anotherCallHasReadTheTail)
            Assert.That(await old.GetHighestOffsetAsync(TreeId, ShardIndex, CancellationToken.None), Is.EqualTo(4L));

        await Assert.ThatAsync(() => AppendAsync(old, offset: 3), Throws.InstanceOf<TimeoutException>());

        Assert.That(await ReadAsync(replacement), Is.EqualTo(new[] { 0L, 1L, 2L, 4L }), "nothing appears below what readers have passed");

        await old.ReconcileAsync(TreeId, ShardIndex, CancellationToken.None);
        await AppendAsync(old, offset: 5);
        Assert.That(await ReadAsync(replacement), Is.EqualTo(new[] { 0L, 1L, 2L, 4L, 5L }), "after a resync the write has a place");
    }

    [Test]
    public async Task Repeated_append_of_a_committed_batch_below_TAIL_still_succeeds()
    {
        var table = new InMemoryWalTable();
        await using var activation = Activation(table, withoutCandidateRows: true);
        await AppendAsync(activation, offset: 0, count: 3);
        await AppendAsync(activation, offset: 3);
        await activation.ReconcileAsync(TreeId, ShardIndex, CancellationToken.None);

        await AppendAsync(activation, offset: 0, count: 3);
        await AppendAsync(activation, offset: 3);
        await AppendAsync(activation, offset: 4);

        Assert.That(await ReadAsync(activation), Is.EqualTo(new[] { 0L, 1L, 2L, 3L, 4L }));
    }

    [Test]
    public async Task Own_appends_of_one_activation_may_still_finish_out_of_order([Values] bool withoutCandidateRows)
    {
        var table = new InMemoryWalTable();
        await using var activation = Activation(table, withoutCandidateRows);
        await AppendAsync(activation, offset: 0);

        await AppendAsync(activation, offset: 2);
        await AppendAsync(activation, offset: 1);

        Assert.That(await ReadAsync(activation), Is.EqualTo(new[] { 0L, 1L, 2L }));
    }
}