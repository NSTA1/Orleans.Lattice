using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// Two silos on one log shard while it moves (issue #7017): the clean-up of one never takes
/// the rows of a batch the other confirms.
/// </summary>
[TestFixture]
public sealed class AzureTableWalTwoWriterCleanupTests
{
    private const string Tree = "two-writers";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private ServiceProvider _services = null!;
    private InMemoryWalTable _table = null!;

    [SetUp]
    public void SetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _table = new InMemoryWalTable();
    }

    [TearDown]
    public void TearDown() => _services.Dispose();

    /// <summary>
    /// The old silo holds a failed batch at the offset the new owner now writes, and meets the
    /// new owner's rows there.
    /// </summary>
    [Test]
    public async Task A_replaced_silo_that_collides_with_the_new_owners_rows_does_not_delete_them()
    {
        await using var old = Create();
        await old.AppendBatchAsync(Tree, 0, Entry(0, "old"), CancellationToken.None);
        _table.BeforeTransaction = actions =>
        {
            if (IsRowsOf(actions, 1))
            {
                throw new RequestFailedException(500, "OperationTimedOut", "OperationTimedOut", innerException: null);
            }
        };
        Assert.That(await ConfirmsAsync(old.AppendBatchAsync(Tree, 0, Entry(1, "old"), CancellationToken.None)), Is.False,
            "precondition: the old silo's batch failed with an unknown outcome");
        _table.BeforeTransaction = null;
        await old.ReconcileAsync(Tree, 0, CancellationToken.None);

        await using var owner = Create();
        await owner.ReconcileAsync(Tree, 0, CancellationToken.None);
        var ownersCommit = new Hold();
        var laterCommit = new Hold();
        var commits = 0;
        _table.BeforeTransaction = actions =>
        {
            if (IsCommitOf(actions, 1))
            {
                (Interlocked.Increment(ref commits) == 1 ? ownersCommit : laterCommit).Wait();
            }
        };
        var byOwner = Task.Run(() => owner.AppendBatchAsync(Tree, 0, Entry(1, "new"), CancellationToken.None));
        await ownersCommit.Reached;
        var byOld = Task.Run(() => old.AppendBatchAsync(Tree, 0, Entry(1, "old"), CancellationToken.None));
        await Task.WhenAny(byOld, laterCommit.Reached);
        ownersCommit.Release();
        var ownerConfirmed = await ConfirmsAsync(byOwner);
        laterCommit.Release();
        var oldConfirmed = await ConfirmsAsync(byOld);

        await AssertLogAsync(1, ("new1", ownerConfirmed), ("old1", oldConfirmed));
    }

    /// <summary>
    /// A coordinator left over from a lost silo still copies a log that lives here meanwhile, to
    /// places the live log has trimmed. Its silo has last seen a <c>TAIL</c> below them, so it
    /// stores the rows; their commit is refused on the <c>TAIL</c> that has moved.
    /// </summary>
    [Test]
    public async Task A_replaced_silo_cannot_bring_back_what_the_live_log_has_trimmed()
    {
        await using var old = Create();
        await old.AppendBatchAsync(Tree, 0, Entry(0, "log"), CancellationToken.None);
        await using var owner = Create();
        await owner.ReconcileAsync(Tree, 0, CancellationToken.None);
        for (var offset = 1; offset <= 4; offset++)
        {
            await owner.AppendBatchAsync(Tree, 0, Entry(offset, "log"), CancellationToken.None);
        }

        await owner.WaitForAppendVisibilityAsync(Tree, 0, CancellationToken.None);
        await owner.TrimAsync(Tree, 0, 2, CancellationToken.None);

        Assert.That(await ConfirmsAsync(old.AppendBatchAsync(Tree, 0, Entry(1, "log"), CancellationToken.None)), Is.False, "with what it last saw");
        await AssertLiveAsync();
        await old.ReconcileAsync(Tree, 0, CancellationToken.None);
        Assert.That(await ConfirmsAsync(old.AppendBatchAsync(Tree, 0, Entry(1, "log"), CancellationToken.None)), Is.False, "after it has looked again");
        await AssertLiveAsync();
        await owner.ReconcileAsync(Tree, 0, CancellationToken.None);
        await AssertLiveAsync();

        async Task AssertLiveAsync()
        {
            await using var reader = Create();
            var offsets = new List<long>();
            await foreach (var entry in reader.ReadAsync(Tree, 0, -1, 100, CancellationToken.None))
            {
                offsets.Add(entry.Offset);
            }

            Assert.That(offsets, Is.EqualTo(new long[] { 3, 4 }));
            Assert.That(await reader.GetLowestOffsetAsync(Tree, 0, CancellationToken.None), Is.EqualTo(3));
            Assert.That(await reader.GetHighestOffsetAsync(Tree, 0, CancellationToken.None), Is.EqualTo(4));
        }
    }

    /// <summary>
    /// Nothing was ever committed, so there is no <c>TAIL</c> whose version refuses the old
    /// silo's commit after the new owner has deleted its rows.
    /// </summary>
    [Test]
    public async Task A_batch_whose_rows_the_new_owner_deleted_is_not_committed_on_a_shard_without_a_tail()
    {
        await using var old = Create();
        var lowerRows = new Hold();
        var upperCommit = new Hold();
        var commits = 0;
        _table.BeforeTransaction = actions =>
        {
            if (IsRowsOf(actions, 0))
            {
                lowerRows.Wait();
                throw new RequestFailedException("the connection was closed");
            }

            // The first commit is the old silo's; the new owner may commit the same batch.
            if (IsCommitOf(actions, 1) && Interlocked.Increment(ref commits) == 1)
            {
                upperCommit.Wait();
            }
        };
        var lower = Task.Run(() => old.AppendBatchAsync(Tree, 0, Entry(0, "old"), CancellationToken.None));
        await lowerRows.Reached;
        var upper = Task.Run(() => old.AppendBatchAsync(Tree, 0, Entry(1, "old"), CancellationToken.None));
        await upperCommit.Reached;

        await using var owner = Create();
        await owner.ReconcileAsync(Tree, 0, CancellationToken.None);
        upperCommit.Release();
        var confirmed = await ConfirmsAsync(upper);
        lowerRows.Release();
        await ConfirmsAsync(lower);

        await AssertLogAsync(1, ("old1", confirmed));
    }

    /// <summary>
    /// The old silo decided to delete a leftover, and its delete reaches the store after the new
    /// owner has written on. The new owner never gets the leftover's start offset, so there is
    /// nothing of it to delete.
    /// </summary>
    [Test]
    public async Task A_slow_delete_of_a_replaced_silo_does_not_take_the_rows_the_new_owner_stored_since()
    {
        await using (var writer = Create())
        {
            await writer.AppendBatchAsync(Tree, 0, Entry(0, "old"), CancellationToken.None);
        }

        // Two batches without a commit that overlap: only the lower one can be kept.
        await StoreRowsOnlyAsync([.. Entry(2, "lower"), .. Entry(3, "lower")]);
        await StoreRowsOnlyAsync([.. Entry(3, "upper"), .. Entry(4, "upper")]);

        var slowDelete = new Hold();
        var deletes = 0;
        _table.BeforeTransaction = actions =>
        {
            if (actions[0].ActionType == TableTransactionActionType.Delete
                && actions[0].Entity.PartitionKey.EndsWith($"S{3:D19}", StringComparison.Ordinal)
                && Interlocked.Increment(ref deletes) == 1)
            {
                slowDelete.Wait();
            }
        };
        await using var old = Create();
        var resync = Task.Run(() => old.ReconcileAsync(Tree, 0, CancellationToken.None));
        await slowDelete.Reached;

        await using var owner = Create();
        await owner.ReconcileAsync(Tree, 0, CancellationToken.None);
        var next = await owner.GetHighestOffsetAsync(Tree, 0, CancellationToken.None) + 1;
        var confirmed = new List<(string Key, bool Confirmed)>();
        for (var offset = next; offset < next + 2; offset++)
        {
            confirmed.Add(($"new{offset}", await ConfirmsAsync(owner.AppendBatchAsync(Tree, 0, Entry(offset, "new"), CancellationToken.None))));
        }

        slowDelete.Release();
        await ConfirmsAsync(resync);

        Assert.That(next, Is.GreaterThan(3), "the new owner was given the start offset of the batch being deleted");
        Assert.That(confirmed.Select(c => c.Confirmed), Is.All.True, "precondition: the new owner writes on");
        await AssertLogAsync(null, [("lower2", true), ("lower3", true), .. confirmed]);
    }

    /// <summary>
    /// The old silo commits a batch at the moment the new owner deletes its rows. The new owner
    /// has moved <c>TAIL</c> before it deletes, so that commit is refused.
    /// </summary>
    [Test]
    public async Task A_batch_the_old_silo_commits_while_the_new_owner_deletes_it_is_not_confirmed()
    {
        await using var old = Create();
        await old.AppendBatchAsync(Tree, 0, Entry(0, "old"), CancellationToken.None);
        var commit = new Hold();
        Task? upper = null;
        _table.BeforeTransaction = actions =>
        {
            if (IsCommitOf(actions, 3))
            {
                commit.Wait();
            }
            else if (actions[0].ActionType == TableTransactionActionType.Delete
                && actions[0].Entity.PartitionKey.EndsWith($"S{3:D19}", StringComparison.Ordinal))
            {
                commit.Release();
                ConfirmsAsync(upper!).Wait(Limit);
            }
        };
        upper = Task.Run(() => old.AppendBatchAsync(Tree, 0, [.. Entry(3, "upper"), .. Entry(4, "upper")], CancellationToken.None));
        await commit.Reached;

        // It overlaps the old silo's batch, so the new owner keeps this one and deletes that.
        await StoreRowsOnlyAsync([.. Entry(2, "lower"), .. Entry(3, "lower")]);
        await using var owner = Create();
        await owner.ReconcileAsync(Tree, 0, CancellationToken.None);

        Assert.That(_table.Snapshot().Any(r => r.PartitionKey.EndsWith($"S{3:D19}", StringComparison.Ordinal)), Is.False,
            "precondition: the new owner deleted the batch");
        await AssertLogAsync(3, ("upper3", await ConfirmsAsync(upper)), ("lower2", true));
    }

    /// <summary>The rows of a batch whose writer stopped before its commit.</summary>
    private async Task StoreRowsOnlyAsync(List<WalEntry> batch)
    {
        var apart = new InMemoryWalTable();
        await using (var stopped = Create(apart))
        {
            await stopped.AppendBatchAsync(Tree, 0, batch, CancellationToken.None);
        }

        foreach (var row in apart.Snapshot().Where(r => r.RowKey.StartsWith('E')))
        {
            _table.Seed(row);
        }
    }

    private static bool IsRowsOf(IReadOnlyList<TableTransactionAction> actions, long start) =>
        actions[0].ActionType == TableTransactionActionType.Add
        && actions[0].Entity.PartitionKey.EndsWith($"S{start:D19}", StringComparison.Ordinal);

    private static bool IsCommitOf(IReadOnlyList<TableTransactionAction> actions, long start) =>
        actions.Any(a => a.Entity.RowKey == AzureTableWalStorageProvider.BuildManifestRowKey(start));

    private static List<WalEntry> Entry(long offset, string prefix) =>
        [new WalEntry { Offset = offset, Mutation = new LatticeMutation { Key = $"{prefix}{offset}", Value = [1] } }];

    private AzureTableWalStorageProvider Create(InMemoryWalTable? table = null) =>
        new(
            Options.Create(new AzureTableWalStorageOptions
            {
                ServiceClient = (table ?? _table).BuildServiceClient(),
                TableName = "Ttwowriters",
                Compression = LatticeCompression.None,
                PipelinePhaseTwoCommits = false,
            }),
            _services.GetRequiredService<Serializer<WalRecord>>());

    private static async Task<bool> ConfirmsAsync(Task work)
    {
        try
        {
            await work.WaitAsync(Limit);
            return true;
        }
        catch (Exception ex) when (ex is RequestFailedException or TimeoutException)
        {
            return false;
        }
    }

    /// <summary>A silo that opens the shard afterwards reads every record that was confirmed.</summary>
    private async Task AssertLogAsync(long? offset, params (string Key, bool Confirmed)[] written)
    {
        _table.BeforeTransaction = null;
        await using var reader = Create();
        await reader.ReconcileAsync(Tree, 0, CancellationToken.None);
        var log = new List<string>();
        await foreach (var entry in reader.ReadAsync(Tree, 0, -1L, 100, CancellationToken.None))
        {
            log.Add(entry.Mutation.Key);
        }

        var missing = written.Where(w => w.Confirmed && !log.Contains(w.Key)).Select(w => w.Key);
        Assert.That(missing, Is.Empty, $"confirmed{(offset is { } o ? $" at offset {o}" : "")} and not in the log: [{string.Join(", ", log)}]");
    }

    /// <summary>Keeps one request from reaching the store until the test lets it go.</summary>
    private sealed class Hold
    {
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _release = new();

        public Task Reached => _reached.Task.WaitAsync(Limit);

        public void Wait()
        {
            _reached.TrySetResult();
            _release.Wait(Limit);
        }

        public void Release() => _release.Set();
    }
}
