using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// A confirmed append is in the log (issue #7016). Each case leaves a batch with stored
/// entry rows and no commit, which recovery deletes, and checks that nobody was told it
/// was stored.
/// </summary>
[TestFixture]
public sealed class AzureTableWalConfirmedAppendTests
{
    private const string Tree = "confirmed";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private ServiceProvider _services = null!;
    private InMemoryWalTable _table = null!;
    private ManualResetEventSlim _release = null!;

    [SetUp]
    public void SetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _table = new InMemoryWalTable();
        _release = new ManualResetEventSlim();
    }

    [TearDown]
    public void TearDown()
    {
        _release.Set();
        _services.Dispose();
    }

    [Test]
    public async Task A_commit_that_fails_before_the_next_append_passes_it()
    {
        await using var provider = await SeededAsync();
        _table.BeforeTransaction = actions =>
        {
            if (IsCommitOf(actions, 1))
            {
                throw Unavailable();
            }
        };
        var confirmed = await ConfirmsAsync(provider.AppendBatchAsync(Tree, 0, Entry(1), CancellationToken.None));
        await SettleAsync(provider);
        await ConfirmsAsync(provider.AppendBatchAsync(Tree, 0, Entry(2), CancellationToken.None));
        await SettleAsync(provider);

        await AssertInLogIfConfirmedAsync(provider, confirmed, 1);
    }

    [Test]
    public async Task A_batch_above_one_whose_rows_were_never_stored()
    {
        await using var provider = await SeededAsync();
        using var held = new ManualResetEventSlim();
        _table.BeforeTransaction = actions =>
        {
            if (IsRowsOf(actions, 1))
            {
                held.Set();
                _release.Wait(Limit);
                throw Unavailable();
            }

            if (IsCommitOf(actions, 2))
            {
                throw Unavailable();
            }
        };
        var lower = Task.Run(() => provider.AppendBatchAsync(Tree, 0, Entry(1), CancellationToken.None));
        Assert.That(held.Wait(Limit), Is.True, "precondition: the lower batch is writing its rows");
        var confirmed = await ConfirmsAsync(provider.AppendBatchAsync(Tree, 0, Entry(2), CancellationToken.None));
        await SettleAsync(provider);
        _release.Set();
        Assert.That(await ConfirmsAsync(lower), Is.False, "precondition: the lower batch failed");
        _table.BeforeTransaction = null;

        await AssertInLogIfConfirmedAsync(provider, confirmed, 2);
    }

    /// <summary>No storage fault: the silo is gone before its last two requests are sent.</summary>
    [Test]
    public async Task A_batch_above_an_unfinished_one_when_the_silo_stops()
    {
        var stopped = await SeededAsync();
        using var held = new ManualResetEventSlim();
        var successorOpens = false;
        _table.BeforeTransaction = actions =>
        {
            if (!Volatile.Read(ref successorOpens) && (IsRowsOf(actions, 1) || IsCommitOf(actions, 2)))
            {
                held.Set();
                _release.Wait(Limit);
                throw new RequestFailedException("the connection was closed");
            }
        };
        var lower = Task.Run(() => stopped.AppendBatchAsync(Tree, 0, Entry(1), CancellationToken.None));
        Assert.That(held.Wait(Limit), Is.True, "precondition: the lower batch is writing its rows");
        var upper = stopped.AppendBatchAsync(Tree, 0, Entry(2), CancellationToken.None);
        await Task.WhenAny(upper, Task.Delay(500));
        var confirmed = upper.IsCompletedSuccessfully;
        Volatile.Write(ref successorOpens, true);

        await using var successor = Create();
        await AssertInLogIfConfirmedAsync(successor, confirmed, 2);
        _release.Set();
        await ConfirmsAsync(lower);
        await ConfirmsAsync(upper);
    }

    [Test]
    public async Task A_batch_of_a_replaced_silo_that_its_successor_has_passed([Values] bool successorPipelined)
    {
        await using var replaced = await SeededAsync();
        using var held = new CountdownEvent(2);
        var hold = true;
        _table.BeforeTransaction = actions =>
        {
            if (Volatile.Read(ref hold) && (IsRowsOf(actions, 1) || IsRowsOf(actions, 2)))
            {
                held.Signal();
                _release.Wait(Limit);
            }
        };
        var lower = Task.Run(() => replaced.AppendBatchAsync(Tree, 0, Entry(1), CancellationToken.None));
        var upper = Task.Run(() => replaced.AppendBatchAsync(Tree, 0, Entry(2), CancellationToken.None));
        Assert.That(held.Wait(Limit), Is.True, "precondition: both batches are writing their rows");
        Volatile.Write(ref hold, false);

        await using var successor = Create(successorPipelined);
        await successor.ReconcileAsync(Tree, 0, CancellationToken.None);
        await successor.AppendBatchAsync(Tree, 0, [.. Entry(1, "new"), .. Entry(2, "new"), .. Entry(3, "new")], CancellationToken.None);
        await SettleAsync(successor);
        _release.Set();
        var confirmed = await ConfirmsAsync(upper);
        await ConfirmsAsync(lower);

        await successor.ReconcileAsync(Tree, 0, CancellationToken.None);
        var log = await ReadAsync(successor);
        Assert.That(log, Is.EqualTo(new[] { "0:k0", "1:new1", "2:new2", "3:new3" }), "the successor's records");
        Assert.That(confirmed, Is.False, "the replaced silo confirmed a batch that is not in the log");
    }

    [Test]
    public async Task A_batch_the_batch_above_it_has_already_passed()
    {
        await using var provider = await SeededAsync();
        using var held = new ManualResetEventSlim();
        _table.BeforeTransaction = actions =>
        {
            if (IsRowsOf(actions, 1))
            {
                held.Set();
                _release.Wait(Limit);
            }

            if (IsCommitOf(actions, 1))
            {
                throw Unavailable();
            }
        };
        var lower = Task.Run(() => provider.AppendBatchAsync(Tree, 0, Entry(1), CancellationToken.None));
        Assert.That(held.Wait(Limit), Is.True, "precondition: the lower batch is writing its rows");
        Assert.That(await ConfirmsAsync(provider.AppendBatchAsync(Tree, 0, Entry(2), CancellationToken.None)), Is.True);
        await SettleAsync(provider);
        _release.Set();
        var confirmed = await ConfirmsAsync(lower);
        await SettleAsync(provider);

        await AssertInLogIfConfirmedAsync(provider, confirmed, 1);
    }

    /// <summary>
    /// The option can be changed with a rolling restart: a shard that moves between silos in
    /// different modes keeps every record, in either direction.
    /// </summary>
    [Test]
    public async Task A_shard_that_moves_between_silos_in_different_modes_keeps_its_records([Values] bool startsPipelined)
    {
        var offset = 0L;
        for (var silo = 0; silo < 4; silo++)
        {
            await using var provider = Create(startsPipelined ^ (silo % 2 == 1));
            await provider.ReconcileAsync(Tree, 0, CancellationToken.None);
            Assert.That(await provider.GetHighestOffsetAsync(Tree, 0, CancellationToken.None), Is.EqualTo(offset - 1), $"silo {silo} takes over");
            await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => provider.AppendBatchAsync(Tree, 0, Entry(offset++), CancellationToken.None)));
            await SettleAsync(provider);
        }

        await using var last = Create();
        Assert.That(await ReadAsync(last), Is.EqualTo(Enumerable.Range(0, 32).Select(i => $"{i}:k{i}")));
    }

    private static RequestFailedException Unavailable() => new(503, "ServerBusy", "ServerBusy", innerException: null);

    private static bool IsRowsOf(IReadOnlyList<TableTransactionAction> actions, long start) =>
        actions[0].ActionType == TableTransactionActionType.Add
        && actions[0].Entity.PartitionKey.EndsWith($"S{start:D19}", StringComparison.Ordinal);

    private static bool IsCommitOf(IReadOnlyList<TableTransactionAction> actions, long start) =>
        actions.Any(a => a.Entity.RowKey == AzureTableWalStorageProvider.BuildManifestRowKey(start));

    private static List<WalEntry> Entry(long offset, string prefix = "k") =>
        [new WalEntry { Offset = offset, Mutation = new LatticeMutation { Key = $"{prefix}{offset}", Value = [1] } }];

    /// <summary>A provider in the given mode, or in the default one.</summary>
    private AzureTableWalStorageProvider Create(bool? pipelined = null)
    {
        var options = new AzureTableWalStorageOptions
        {
            ServiceClient = _table.BuildServiceClient(),
            TableName = "Tconfirmed",
            Compression = LatticeCompression.None,
        };
        options.PipelinePhaseTwoCommits = pipelined ?? options.PipelinePhaseTwoCommits;
        return new AzureTableWalStorageProvider(Options.Create(options), _services.GetRequiredService<Serializer<WalRecord>>());
    }

    private async Task<AzureTableWalStorageProvider> SeededAsync()
    {
        var provider = Create();
        await provider.AppendBatchAsync(Tree, 0, Entry(0), CancellationToken.None);
        await SettleAsync(provider);
        return provider;
    }

    private static async Task<bool> ConfirmsAsync(Task append)
    {
        try
        {
            await append.WaitAsync(Limit);
            return true;
        }
        catch (Exception ex) when (ex is RequestFailedException or TimeoutException)
        {
            return false;
        }
    }

    private static async Task SettleAsync(AzureTableWalStorageProvider provider)
    {
        try
        {
            await provider.FlushPhaseTwoAsync(CancellationToken.None);
        }
        catch (Exception ex) when (ex is RequestFailedException or TimeoutException)
        {
        }
    }

    private static async Task<List<string>> ReadAsync(AzureTableWalStorageProvider provider)
    {
        var read = new List<string>();
        await foreach (var entry in provider.ReadAsync(Tree, 0, -1L, 100, CancellationToken.None))
        {
            read.Add($"{entry.Offset}:{entry.Mutation.Key}");
        }

        return read;
    }

    /// <summary>Runs the recovery a log shard runs after a failed flush and when it opens.</summary>
    private static async Task AssertInLogIfConfirmedAsync(AzureTableWalStorageProvider provider, bool confirmed, long offset)
    {
        await provider.ReconcileAsync(Tree, 0, CancellationToken.None);
        var log = await ReadAsync(provider);
        Assert.That(confirmed && !log.Contains($"{offset}:k{offset}"), Is.False,
            $"offset {offset} was confirmed and is not in the log: [{string.Join(", ", log)}]");
    }
}
