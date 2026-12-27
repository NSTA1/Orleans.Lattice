using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// Issue #7113: a commit waits for others to join it only while one is on its way. The window here is far longer
/// than any test, so a commit that waits it out fails its test.
/// </summary>
[TestFixture]
public sealed class AzureTableWalCommitWaitTests
{
    private const string Tree = "commit-wait";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private ServiceProvider _services = null!;
    private InMemoryWalTable _table = null!;
    private ManualResetEventSlim _release = null!;
    private ManualResetEventSlim _writing = null!;
    private ManualResetEventSlim _firstIsWriting = null!;
    private List<long[]> _commits = null!;

    [SetUp]
    public void SetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _table = new InMemoryWalTable();
        _release = new ManualResetEventSlim();
        _writing = new ManualResetEventSlim();
        _firstIsWriting = new ManualResetEventSlim();
        _commits = [];
    }

    [TearDown]
    public void TearDown()
    {
        _release.Set();
        _services.Dispose();
    }

    [Test]
    public async Task An_append_that_is_alone_commits_at_once()
    {
        await using var provider = Create();

        await provider.AppendBatchAsync(Tree, 0, Entry(0), CancellationToken.None).WaitAsync(Limit);
        await provider.AppendBatchAsync(Tree, 0, Entry(1), CancellationToken.None).WaitAsync(Limit);

        Assert.That(await provider.GetHighestOffsetAsync(Tree, 0, CancellationToken.None), Is.EqualTo(1));
    }

    [Test]
    public async Task An_append_takes_along_the_one_that_is_still_writing_its_rows()
    {
        await using var provider = Create();
        await provider.AppendBatchAsync(Tree, 0, Entry(0), CancellationToken.None).WaitAsync(Limit);
        HoldRowsOf(2, fault: null);

        var second = Task.Run(() => provider.AppendBatchAsync(Tree, 0, Entry(2), CancellationToken.None));
        Assert.That(_writing.Wait(Limit), Is.True, "precondition: batch 2 is writing its rows");
        var first = provider.AppendBatchAsync(Tree, 0, Entry(1), CancellationToken.None);
        Assert.That(_firstIsWriting.Wait(Limit), Is.True, "precondition: batch 1 is writing its rows, or batch 2 would not wait for it");
        _release.Set();
        await Task.WhenAll(first, second).WaitAsync(Limit);

        Assert.That(_commits, Is.EqualTo(new[] { new long[] { 1, 2 } }), "both in one transaction");
    }

    [Test]
    public async Task An_append_does_not_wait_for_one_that_has_failed()
    {
        await using var provider = Create();
        await provider.AppendBatchAsync(Tree, 0, Entry(0), CancellationToken.None).WaitAsync(Limit);
        HoldRowsOf(2, new RequestFailedException(403, "refused"));

        var failing = Task.Run(() => provider.AppendBatchAsync(Tree, 0, Entry(2), CancellationToken.None));
        Assert.That(_writing.Wait(Limit), Is.True, "precondition: batch 2 is writing its rows");
        var first = provider.AppendBatchAsync(Tree, 0, Entry(1), CancellationToken.None);
        _release.Set();

        await first.WaitAsync(Limit);
        await Assert.ThatAsync(() => failing, Throws.InstanceOf<RequestFailedException>());
        Assert.That(_commits, Is.EqualTo(new[] { new long[] { 1 } }));
    }

    private void HoldRowsOf(long offset, Exception? fault) => _table.BeforeTransaction = actions =>
    {
        bool AreRowsOf(long batch) => actions[0].Entity.PartitionKey.EndsWith(AzureTableWalStorageProvider.BuildBatchPartitionKey(Tree, 0, batch), StringComparison.Ordinal);
        if (AreRowsOf(1))
            _firstIsWriting.Set();
        if (AreRowsOf(offset))
        {
            _writing.Set();
            _release.Wait(Limit);
            if (fault is not null)
                throw fault;
        }

        var rows = actions.Where(a => a.Entity.RowKey.StartsWith('M')).Select(a => ((AzureTableWalEntity)a.Entity).Offset).ToArray();
        if (rows.Length > 0)
            _commits.Add(rows);
    };

    private AzureTableWalStorageProvider Create() => new(
        Options.Create(new AzureTableWalStorageOptions
        {
            ServiceClient = _table.BuildServiceClient(),
            TableName = "Tcommitwait",
            Compression = LatticeCompression.None,
            PhaseTwoCoalescingWindow = TimeSpan.FromMinutes(10),
        }),
        _services.GetRequiredService<Serializer<WalRecord>>());

    private static WalEntry[] Entry(long offset) =>
        [new() { Offset = offset, Mutation = new LatticeMutation { Key = $"k{offset}", Value = [1] } }];
}
