using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// After a failed append the shard writes on after one resync, whatever the failed append
/// left behind and however long storage kept failing (issues #6537, #6543, #6677, #6683),
/// although a collision deletes nothing (issue #7017). Each case drives the provider as a
/// log shard does: a failed append is followed by a resync, and the next offset is one
/// above the highest offset the resync reports. A resync that fails too ends the shard's
/// activation, and the next one resyncs before it appends.
/// </summary>
[TestFixture(true)]
[TestFixture(false)]
public sealed class AzureTableWalFailedAppendRecoveryTests(bool candidateRowsElided)
{
    private const string Tree = "recovery";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private ServiceProvider _services = null!;
    private InMemoryWalTable _table = null!;
    private AzureTableWalStorageProvider _provider = null!;
    private bool _resyncOwed;

    [SetUp]
    public async Task SetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _table = new InMemoryWalTable();
        _resyncOwed = false;
        _provider = Create();
        await _provider.ReconcileAsync(Tree, 0, CancellationToken.None);
        await _provider.AppendBatchAsync(Tree, 0, Batch(0, 2, "seed"), CancellationToken.None);
    }

    [TearDown]
    public async Task TearDown()
    {
        _table.BeforeTransaction = null;
        _table.FaultAfterCommit = null;
        await _provider.DisposeAsync();
        _services.Dispose();
    }

    /// <summary>Which request of the append fails, and whether the service applied it.</summary>
    public enum Fault
    {
        /// <summary>The entry rows are not stored.</summary>
        RowsRefused,

        /// <summary>The entry rows are stored and the answer is lost.</summary>
        RowsStoredAnswerLost,

        /// <summary>The commit is not stored.</summary>
        CommitRefused,

        /// <summary>The commit is stored and the answer is lost.</summary>
        CommitStoredAnswerLost,
    }

    /// <summary>
    /// The writer repeats its write with other content and another length, as a shard that
    /// coalesces differently does, so an identical retry never hides a collision.
    /// </summary>
    [Test]
    public async Task The_shard_writes_on_after_storage_failed_for_a_while([Values] Fault fault, [Values(1, 4)] int failingAppends)
    {
        var failing = true;
        bool Hit(IReadOnlyList<TableTransactionAction> actions) => Volatile.Read(ref failing)
            && (fault is Fault.RowsRefused or Fault.RowsStoredAnswerLost ? IsRows(actions) : IsCommit(actions));
        _table.BeforeTransaction = actions =>
        {
            if (fault is Fault.RowsRefused or Fault.CommitRefused && Hit(actions))
            {
                throw Unavailable();
            }
        };
        _table.FaultAfterCommit = actions =>
            fault is Fault.RowsStoredAnswerLost or Fault.CommitStoredAnswerLost && Hit(actions) ? Unavailable() : null;

        for (var i = 0; i < failingAppends; i++)
        {
            await AppendOnceAsync(1 + (i % 3), $"failing{i}");
        }

        Volatile.Write(ref failing, false);
        Assert.That(await AppendOnceAsync(3, "after"), Is.True, "the first append after storage recovered");
        Assert.That(await AppendOnceAsync(1, "last"), Is.True);
        await AssertLogEndsWithAsync("after", "after", "after", "last");
    }

    /// <summary>
    /// The rows of a failed append land only after the resync that followed it. The next append
    /// meets them: one more failed append and one more resync, then the shard writes on.
    /// </summary>
    [TestCase(1, 2, TestName = "{m}(same start)")]
    [TestCase(2, 1, TestName = "{m}(from inside the leftover)")]
    [TestCase(3, 1, TestName = "{m}(overlap at another start)")]
    public async Task Rows_that_land_after_the_resync_cost_one_more_failed_append(int leftover, int length)
    {
        // Another instance stores the rows, so that this one has no knowledge of them.
        var start = await _provider.GetHighestOffsetAsync(Tree, 0, CancellationToken.None) + 1;
        if (leftover == 3)
        {
            // The leftover starts one above, so the next append of two runs into it.
            await StoreRowsOnlyAsync(start + 1, 2);
            length = 2;
        }
        else
        {
            await StoreRowsOnlyAsync(start, leftover == 1 ? 1 : 3);
        }

        var failures = 0;
        while (!await AppendOnceAsync(length, "next"))
        {
            Assert.That(++failures, Is.LessThanOrEqualTo(1), "the shard fails more than one append on one leftover");
        }

        Assert.That(await AppendOnceAsync(2, "last"), Is.True);
        await AssertLogEndsWithAsync([.. Enumerable.Repeat("next", length), "last", "last"]);
    }

    /// <summary>An append abandoned on its deadline stores its rows while its successor waits for it.</summary>
    [Test]
    public async Task An_abandoned_append_that_stores_its_rows_later_does_not_block_the_shard()
    {
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        _table.BeforeTransaction = actions =>
        {
            if (IsRows(actions) && !held.IsSet)
            {
                held.Set();
                release.Wait(Limit);
            }
        };
        var next = await _provider.GetHighestOffsetAsync(Tree, 0, CancellationToken.None) + 1;
        using var deadline = new CancellationTokenSource();
        var abandoned = Task.Run(() => _provider.AppendBatchAsync(Tree, 0, Batch(next, 3, "abandoned"), deadline.Token));
        Assert.That(held.Wait(Limit), Is.True, "precondition: the append is writing its rows");
        await deadline.CancelAsync();
        var follower = Task.Run(() => AppendOnceAsync(2, "follower"));
        await Task.Delay(100);
        release.Set();
        await FaultOfAsync(abandoned);
        await follower;

        var failures = 0;
        while (!await AppendOnceAsync(2, "next"))
        {
            Assert.That(++failures, Is.LessThanOrEqualTo(1));
        }

        await AssertLogEndsWithAsync("next", "next");
    }

    /// <summary>
    /// A leftover that starts at or below <c>TAIL</c> and reaches above it: the resync does not
    /// see it, and it does not refuse the appends that follow.
    /// </summary>
    [Test]
    public async Task A_leftover_that_starts_below_the_tail_and_reaches_above_it_blocks_nothing()
    {
        // Offsets 0 and 1 are committed; the leftover covers 1 to 4.
        await StoreRowsOnlyAsync(1, 4);
        await _provider.ReconcileAsync(Tree, 0, CancellationToken.None);

        Assert.That(await AppendOnceAsync(1, "a"), Is.True);
        Assert.That(await AppendOnceAsync(4, "b"), Is.True);
        await AssertLogEndsWithAsync("a", "b", "b", "b", "b");
        await using var reopened = Create();
        await reopened.ReconcileAsync(Tree, 0, CancellationToken.None);
        Assert.That(await ReadAsync(reopened), Is.EqualTo(new[] { "0:seed", "1:seed", "2:a", "3:b", "4:b", "5:b", "6:b" }));
    }

    /// <summary>A candidate row whose entry rows were never stored is not a batch.</summary>
    [Test]
    public async Task A_candidate_row_without_entry_rows_is_deleted_and_commits_nothing()
    {
        _table.Seed(new AzureTableWalEntity
        {
            PartitionKey = AzureTableWalStorageProvider.BuildManifestPartitionKey(Tree, 0),
            RowKey = AzureTableWalStorageProvider.BuildCandidateRowKey(2),
            Offset = 4,
        });

        await _provider.ReconcileAsync(Tree, 0, CancellationToken.None);

        Assert.That(await _provider.GetHighestOffsetAsync(Tree, 0, CancellationToken.None), Is.EqualTo(1));
        Assert.That(_table.Snapshot().Select(r => r.RowKey), Has.None.StartsWith("C"));
        Assert.That(await AppendOnceAsync(1, "next"), Is.True);
        await AssertLogEndsWithAsync("next");
    }

    /// <summary>One step of a log shard: append, and on a failure resync. Every failure is retryable.</summary>
    private async Task<bool> AppendOnceAsync(int count, string key)
    {
        if (_resyncOwed && !await ResyncAsync())
        {
            return false;
        }

        var next = await _provider.GetHighestOffsetAsync(Tree, 0, CancellationToken.None) + 1;
        var fault = await FaultOfAsync(_provider.AppendBatchAsync(Tree, 0, Batch(next, count, key), CancellationToken.None));
        if (fault is null)
        {
            return true;
        }

        Assert.That(_provider.IsTransientAppendFault(fault), Is.True, $"a failed append must stay retryable: {fault}");
        await ResyncAsync();
        return false;
    }

    private async Task<bool> ResyncAsync()
    {
        _resyncOwed = await FaultOfAsync(_provider.ReconcileAsync(Tree, 0, CancellationToken.None)) is not null;
        return !_resyncOwed;
    }

    /// <summary>What an append leaves behind whose commit never came: entry rows and, in that mode, a candidate row.</summary>
    private async Task StoreRowsOnlyAsync(long start, int count)
    {
        await using var other = Create();
        _table.BeforeTransaction = actions =>
        {
            if (IsCommit(actions))
            {
                throw Unavailable();
            }
        };
        await other.GetHighestOffsetAsync(Tree, 0, CancellationToken.None);
        if (start <= 1)
        {
            // Overlaps a committed batch, which an instance that sees it refuses; a stale writer does not see it.
            var batch = new InMemoryWalTable();
            await using var stale = Create(batch);
            await stale.AppendBatchAsync(Tree, 0, Batch(start, count, "leftover"), CancellationToken.None);
            foreach (var row in batch.Snapshot().Where(r => r.RowKey.StartsWith('E')))
            {
                _table.Seed(row);
            }
        }
        else
        {
            Assert.That(await FaultOfAsync(other.AppendBatchAsync(Tree, 0, Batch(start, count, "leftover"), CancellationToken.None)), Is.Not.Null);
        }

        _table.BeforeTransaction = null;
    }

    private static async Task<Exception?> FaultOfAsync(Task work)
    {
        try
        {
            await work.WaitAsync(Limit);
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private async Task AssertLogEndsWithAsync(params string[] keys)
    {
        var log = await ReadAsync(_provider);
        Assert.That(log.TakeLast(keys.Length).Select(e => e.Split(':')[1]), Is.EqualTo(keys), $"the log is [{string.Join(", ", log)}]");
        Assert.That(log.Select(e => e.Split(':')[0]), Is.Unique, "an offset is read twice");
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

    private static RequestFailedException Unavailable() => new(500, "OperationTimedOut", "OperationTimedOut", innerException: null);

    private static bool IsRows(IReadOnlyList<TableTransactionAction> actions) =>
        actions[0].ActionType == TableTransactionActionType.Add && actions[0].Entity.RowKey.StartsWith('E');

    private static bool IsCommit(IReadOnlyList<TableTransactionAction> actions) =>
        actions.Any(a => a.ActionType == TableTransactionActionType.Add && a.Entity.RowKey.StartsWith('M'));

    private static List<WalEntry> Batch(long start, int count, string key) =>
        [.. Enumerable.Range(0, count).Select(i => new WalEntry
        {
            Offset = start + i,
            Mutation = new LatticeMutation { Key = key, Value = [(byte)i] },
        })];

    private AzureTableWalStorageProvider Create(InMemoryWalTable? table = null) =>
        new(
            Options.Create(new AzureTableWalStorageOptions
            {
                ServiceClient = (table ?? _table).BuildServiceClient(),
                TableName = "Trecovery",
                Compression = LatticeCompression.None,
                EliminateCandidateRowOnHotPath = candidateRowsElided,
            }),
            _services.GetRequiredService<Serializer<WalRecord>>());
}
