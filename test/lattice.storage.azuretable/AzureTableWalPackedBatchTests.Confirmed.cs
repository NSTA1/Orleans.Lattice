using Azure;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// A confirmed packed batch is in the log, and one that failed never appears below what readers
/// have passed. The letters name the ways in which issue #7016 lost a confirmed batch.
/// </summary>
public sealed partial class AzureTableWalPackedBatchTests
{
    /// <summary>A: its commit fails, and the next append passes it.</summary>
    [Test]
    public async Task A_packed_batch_whose_commit_fails_is_not_confirmed([Values] bool nextPacks)
    {
        var provider = await SeededAsync();
        _table.BeforeTransaction = a => FailIf(IsCommitOf(a, 1));
        Assert.That(await ConfirmsAsync(AppendAsync(provider, 1, 1)), Is.False);
        _table.BeforeTransaction = null;

        await provider.ReconcileAsync(Tree, Shard, CancellationToken.None);
        Assert.That(await provider.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None), Is.Zero, "nothing of it is left");
        provider.PackedBatchesForTesting = nextPacks;
        await AppendAsync(provider, 1, 1, "next");
        Assert.That(await ReadAsync(provider), Is.EqualTo(new[] { "0:k0", "1:next1" }));
    }

    /// <summary>B: the rows of the batch below were never stored, then its own commit fails.</summary>
    [Test]
    public async Task A_packed_batch_above_one_whose_rows_fail()
    {
        var provider = await SeededAsync();
        var release = new TaskCompletionSource();
        var held = Hold(a => IsRowsOf(a, 1), release);
        provider.PackedBatchesForTesting = false;
        var lower = AppendAsync(provider, 1, 1);
        await held.WaitAsync(Limit);
        provider.PackedBatchesForTesting = true;
        _table.BeforeTransaction = a => FailIf(IsCommitOf(a, 2) || IsRowsOf(a, 1));
        var upper = await ConfirmsAsync(AppendAsync(provider, 2, 1));
        release.SetResult();
        Assert.That(await ConfirmsAsync(lower), Is.False);
        _table.BeforeTransaction = null;

        Assert.That(upper, Is.False);
        await provider.ReconcileAsync(Tree, Shard, CancellationToken.None);
        Assert.That(await ReadAsync(provider), Is.EqualTo(Records(0, 1)));
    }

    /// <summary>C: the silo stops while the batch below still stores its rows.</summary>
    [Test]
    public async Task A_packed_batch_above_an_unfinished_one_when_the_silo_stops([Values] bool committed)
    {
        var stopped = await SeededAsync();
        var never = new TaskCompletionSource();
        var held = Hold(a => IsRowsOf(a, 1), never);
        stopped.PackedBatchesForTesting = false;
        var lower = AppendAsync(stopped, 1, 1);
        await held.WaitAsync(Limit);
        stopped.PackedBatchesForTesting = true;
        _table.BeforeTransaction = a => FailIf(!committed && IsCommitOf(a, 2));
        Assert.That(await ConfirmsAsync(AppendAsync(stopped, 2, 1)), Is.EqualTo(committed));
        _table.BeforeTransaction = null;

        var successor = Create(packs: true);
        await successor.ReconcileAsync(Tree, Shard, CancellationToken.None);
        Assert.That(await ReadAsync(successor), Is.EqualTo(committed ? new[] { "0:k0", "2:k2" } : ["0:k0"]));
        never.SetException(Unavailable());
        Assert.That(await ConfirmsAsync(lower), Is.False);
    }

    /// <summary>D: a silo that was replaced commits after its successor has passed the place.</summary>
    [Test]
    public async Task A_packed_batch_of_a_replaced_silo([Values] bool successorPacks)
    {
        var replaced = await SeededAsync();
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, 1), release);
        var late = AppendAsync(replaced, 1, 2, "late");
        await held.WaitAsync(Limit);

        var successor = Create(successorPacks);
        await successor.ReconcileAsync(Tree, Shard, CancellationToken.None);
        await AppendAsync(successor, 1, 1, "new");
        release.SetResult();

        Assert.That(await ConfirmsAsync(late), Is.False);
        Assert.That(await ReadAsync(successor), Is.EqualTo(new[] { "0:k0", "1:new1" }));
    }

    /// <summary>
    /// Two activations of the shard on one silo share the provider, and with it the commit fence. A packed batch
    /// leaves nothing in the table until it is committed, so the second append must not go by the table alone: in the
    /// other form its manifest row has another key, and one place in the log would be there twice.
    /// </summary>
    [Test]
    public async Task Two_batches_at_one_place_through_one_provider(
        [Values] bool firstGivesUp, [Values(1, 2)] int secondStart, [Values] bool secondPacks)
    {
        var provider = await SeededAsync();
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, 1), release);
        using var patience = new CancellationTokenSource();
        var first = provider.AppendBatchAsync(Tree, Shard, [Entry(1), Entry(2), Entry(3)], patience.Token);
        await held.WaitAsync(Limit);
        if (firstGivesUp)
        {
            await patience.CancelAsync();
            await Assert.ThatAsync(() => first, Throws.InstanceOf<OperationCanceledException>(), "precondition: its commit is still under way");
        }

        provider.PackedBatchesForTesting = secondPacks;
        var second = AppendAsync(provider, secondStart, 1, "second");
        await Task.WhenAny(second, Task.Delay(200));
        release.SetResult();

        await Assert.ThatAsync(() => second, Throws.InstanceOf<TimeoutException>().Or.InstanceOf<InvalidOperationException>());
        Assert.That(firstGivesUp || await ConfirmsAsync(first), Is.True);
        Assert.That(await ReadAsync(Create(packs: true)), Is.EqualTo(Records(0, 4)));
    }

    /// <summary>D, before the successor has written: the resync alone has to keep the late commit out.</summary>
    [Test]
    public async Task A_packed_batch_that_commits_after_the_resync_is_refused()
    {
        var replaced = await SeededAsync();
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, 1), release);
        var late = AppendAsync(replaced, 1, 1);
        await held.WaitAsync(Limit);
        var successor = Create(packs: true);
        await successor.ReconcileAsync(Tree, Shard, CancellationToken.None);
        release.SetResult();

        Assert.That(await ConfirmsAsync(late), Is.False);
        Assert.That(await ReadAsync(successor), Is.EqualTo(Records(0, 1)));
    }

    /// <summary>
    /// An empty log has no <c>TAIL</c> that the resync could rewrite, and a packed batch under way leaves
    /// it nothing to find. Its commit can land afterwards, above what readers have passed. The log keeps
    /// one batch at that place, whichever comes first.
    /// </summary>
    [Test]
    public async Task A_packed_batch_that_lands_after_the_resync_of_an_empty_log([Values] bool lateFirst, [Values] bool successorPacks)
    {
        var replaced = Create(packs: true);
        await replaced.ReconcileAsync(Tree, Shard, CancellationToken.None);
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, 0) && _table.Count == 0, release);
        var late = AppendAsync(replaced, 0, 2, "late");
        await held.WaitAsync(Limit);
        _table.HoldTransaction = null;

        var successor = Create(successorPacks);
        await successor.ReconcileAsync(Tree, Shard, CancellationToken.None);
        Assert.That(await successor.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None), Is.EqualTo(-1));
        if (lateFirst)
        {
            release.SetResult();
            Assert.That(await ConfirmsAsync(late), Is.True);
            Assert.That(await ConfirmsAsync(AppendAsync(successor, 0, 1, "new")), Is.False);
            await successor.ReconcileAsync(Tree, Shard, CancellationToken.None);
            await AppendAsync(successor, 2, 1, "new");
            Assert.That(await ReadAsync(successor), Is.EqualTo(new[] { "0:late0", "1:late1", "2:new2" }));
        }
        else
        {
            await AppendAsync(successor, 0, 1, "new");
            release.SetResult();
            Assert.That(await ConfirmsAsync(late), Is.False);
            Assert.That(await ReadAsync(successor), Is.EqualTo(new[] { "0:new0" }));
        }
    }

    /// <summary>
    /// Two silos that both believe to own the shard, and disagree about the gate, append at one start above
    /// all they know. The keys of the two forms do not collide, so it is the write of <c>TAIL</c> that
    /// refuses the second one: an insert in a log that had none, else a write under the ETag it had read.
    /// </summary>
    [TestCase(true, false, true)]
    [TestCase(true, false, false)]
    [TestCase(false, true, true)]
    [TestCase(false, true, false)]
    [TestCase(true, true, true)]
    [TestCase(true, true, false)]
    public async Task One_start_never_gets_both_forms(bool firstPacks, bool secondPacks, bool withTail)
    {
        if (withTail)
        {
            await SeededAsync();
        }

        var start = withTail ? 1 : 0;
        var first = Create(firstPacks);
        var second = Create(secondPacks);
        await first.ReconcileAsync(Tree, Shard, CancellationToken.None);
        await second.ReconcileAsync(Tree, Shard, CancellationToken.None);
        await first.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None);
        await second.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None);
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, start), release);
        var refused = AppendAsync(second, start, 1, "second");
        await held.WaitAsync(Limit);
        _table.HoldTransaction = null;
        await AppendAsync(first, start, 1, "first");
        release.SetResult();

        Assert.That(await ConfirmsAsync(refused), Is.False);
        string[] expected = [.. withTail ? ["0:k0"] : Array.Empty<string>(), $"{start}:first{start}"];
        Assert.That(ManifestKeys(), Has.Length.EqualTo(expected.Length), "one line for the start");
        Assert.That(await ReadAsync(first), Is.EqualTo(expected));

        await second.ReconcileAsync(Tree, Shard, CancellationToken.None);
        await AppendAsync(second, start + 1, 1, "second");
        Assert.That(await ReadAsync(first), Is.EqualTo(expected.Append($"{start + 1}:second{start + 1}")));
    }

    /// <summary>E: the batch above commits first, then the commit below fails.</summary>
    [Test]
    public async Task A_batch_that_a_packed_one_above_has_passed()
    {
        var provider = await SeededAsync();
        var release = new TaskCompletionSource();
        var held = Hold(a => IsRowsOf(a, 1), release);
        provider.PackedBatchesForTesting = false;
        var lower = AppendAsync(provider, 1, 1);
        await held.WaitAsync(Limit);
        provider.PackedBatchesForTesting = true;
        await AppendAsync(provider, 2, 1);
        _table.BeforeTransaction = a => FailIf(IsCommitOf(a, 1));
        release.SetResult();
        Assert.That(await ConfirmsAsync(lower), Is.False);
        _table.BeforeTransaction = null;

        await provider.ReconcileAsync(Tree, Shard, CancellationToken.None);
        await AppendAsync(provider, 3, 1);
        Assert.That(await ReadAsync(provider), Is.EqualTo(new[] { "0:k0", "2:k2", "3:k3" }));
    }

    [Test]
    public async Task A_packed_commit_whose_answer_was_lost_is_confirmed([Values] bool resent)
    {
        var provider = await SeededAsync();
        var once = 1;
        if (resent)
        {
            _table.ResendAfterCommit = a => IsCommitOf(a, 1) && Interlocked.Exchange(ref once, 0) == 1;
        }
        else
        {
            _table.FaultAfterCommit = a => IsCommitOf(a, 1)
                ? new RequestFailedException(500, "OperationTimedOut", "OperationTimedOut", innerException: null)
                : null;
        }

        await AppendAsync(provider, 1, 2);
        await AppendAsync(provider, 3, 1);
        Assert.That(await ReadAsync(provider), Is.EqualTo(Records(0, 4)));
    }

    /// <summary>Same place, same length, other content: the commit that lost must not take the winner's row for its own.</summary>
    [Test]
    public async Task A_packed_commit_does_not_take_another_batch_for_its_own()
    {
        var first = await SeededAsync();
        var second = Create(packs: true);
        await second.ReconcileAsync(Tree, Shard, CancellationToken.None);
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, 1), release);
        var loser = AppendAsync(second, 1, 1, "x");
        await held.WaitAsync(Limit);
        await first.ReconcileAsync(Tree, Shard, CancellationToken.None);
        await AppendAsync(first, 1, 1, "y");
        release.SetResult();

        Assert.That(await ConfirmsAsync(loser), Is.False);
        Assert.That(await ReadAsync(first), Is.EqualTo(new[] { "0:k0", "1:y1" }));
    }

    /// <summary>The gate closes while a packed batch waits: it is stored in the form it was given.</summary>
    [Test]
    public async Task A_packed_batch_in_the_worker_stays_packed_when_the_gate_closes()
    {
        var provider = await SeededAsync();
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, 1), release);
        var first = AppendAsync(provider, 1, 1);
        await held.WaitAsync(Limit);
        var waiting = AppendAsync(provider, 2, 1);
        provider.PackedBatchesForTesting = false;
        release.SetResult();
        await Task.WhenAll(first, waiting).WaitAsync(Limit);

        Assert.That(ManifestKeys()[^1], Is.EqualTo("M0000000000000000002i"));
        Assert.That(await ReadAsync(provider), Is.EqualTo(Records(0, 3)));
    }

    /// <summary>
    /// Rows a failed batch leaves at a start after the resync has looked: a packed batch takes the
    /// start, and the rows are never read, never committed, and go with a trim.
    /// </summary>
    [Test]
    public async Task Rows_left_at_the_start_of_a_packed_batch_stay_out_of_the_log()
    {
        var provider = await SeededAsync();
        await provider.ReconcileAsync(Tree, Shard, CancellationToken.None);
        await provider.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None);
        for (var offset = 1; offset <= 3; offset++)
        {
            _table.Seed(new AzureTableWalEntity
            {
                PartitionKey = AzureTableWalStorageProvider.BuildBatchPartitionKey(Tree, Shard, 1),
                RowKey = AzureTableWalStorageProvider.BuildEntryRowKey(offset),
                Offset = offset,
                Payload = [1],
            });
        }

        for (var offset = 1; offset <= 4; offset++)
        {
            await AppendAsync(provider, offset, 1);
            await provider.ReconcileAsync(Tree, Shard, CancellationToken.None);
        }

        Assert.That(await ReadAsync(provider), Is.EqualTo(Records(0, 5)));
        await provider.TrimAsync(Tree, Shard, long.MaxValue, CancellationToken.None);
        Assert.That(_table.Snapshot().Select(r => r.RowKey), Is.EquivalentTo(new[] { "TAIL", "TRIMMARK" }));
    }

    private static RequestFailedException Unavailable() => new(503, "ServerBusy", "ServerBusy", innerException: null);

    private static void FailIf(bool condition)
    {
        if (condition)
        {
            throw Unavailable();
        }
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
}
