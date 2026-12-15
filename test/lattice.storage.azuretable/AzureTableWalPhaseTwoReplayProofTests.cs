using Azure;
using Azure.Data.Tables;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// Unit coverage for the phase-2 idempotent-replay proof
/// (<see cref="AzureTableWalStorageProvider.IsIdempotentPhaseTwoReplayAsync"/>) and for
/// the <see cref="PhaseTwoWorker"/> seam that applies it to a failed manifest
/// commit (issue #5520). A 409 / 404 is resolved as a success only when every effect
/// of the transaction is proven resident; anything else surfaces the original fault.
/// </summary>
[TestFixture]
public class AzureTableWalPhaseTwoReplayProofTests
{
    private const string TreeId = "tree-phase2-proof";
    private const int ShardIndex = 0;

    private static AzureTableWalEntity ManifestEntity(string rowKey, long offset, long payloadBytes = 0L) => new()
    {
        PartitionKey = AzureTableWalStorageProvider.BuildManifestPartitionKey(TreeId, ShardIndex),
        RowKey = rowKey,
        Offset = offset,
        PayloadBytes = payloadBytes,
    };

    private static List<TableTransactionAction> ManifestCommit(bool withCandidateDelete = false)
    {
        var actions = new List<TableTransactionAction>();
        if (withCandidateDelete)
        {
            actions.Add(new TableTransactionAction(
                TableTransactionActionType.Delete,
                ManifestEntity(AzureTableWalStorageProvider.BuildCandidateRowKey(0), 2L),
                ETag.All));
        }

        actions.Add(new TableTransactionAction(
            TableTransactionActionType.Add,
            ManifestEntity(AzureTableWalStorageProvider.BuildManifestRowKey(0), 2L, payloadBytes: 30L)));
        actions.Add(new TableTransactionAction(
            TableTransactionActionType.UpsertReplace,
            ManifestEntity(AzureTableWalStorageProvider.TailRowKey, 2L)));
        return actions;
    }

    private static Task<bool> ProveAsync(InMemoryWalTable table, List<TableTransactionAction> actions) =>
        AzureTableWalStorageProvider.IsIdempotentPhaseTwoReplayAsync(table.BuildTableClient(), actions, CancellationToken.None);

    [Test]
    public async Task IsIdempotentPhaseTwoReplayAsync_is_true_when_every_effect_is_resident()
    {
        var table = new InMemoryWalTable();
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.BuildManifestRowKey(0), 2L, payloadBytes: 30L));
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.TailRowKey, 2L));

        Assert.That(await ProveAsync(table, ManifestCommit()), Is.True);
        Assert.That(await ProveAsync(table, ManifestCommit(withCandidateDelete: true)), Is.True, "a deleted candidate row is resident as absent");
    }

    [Test]
    public async Task IsIdempotentPhaseTwoReplayAsync_is_true_when_TAIL_has_moved_past_the_upsert()
    {
        var table = new InMemoryWalTable();
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.BuildManifestRowKey(0), 2L, payloadBytes: 30L));
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.TailRowKey, 9L));

        Assert.That(await ProveAsync(table, ManifestCommit()), Is.True);
    }

    [TestCase(5L, 30L, TestName = "IsIdempotentPhaseTwoReplayAsync_is_false_when_the_manifest_row_records_another_end_offset")]
    [TestCase(2L, 31L, TestName = "IsIdempotentPhaseTwoReplayAsync_is_false_when_the_manifest_row_records_other_payload_bytes")]
    public async Task IsIdempotentPhaseTwoReplayAsync_is_false_for_a_divergent_manifest_row(long offset, long payloadBytes)
    {
        var table = new InMemoryWalTable();
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.BuildManifestRowKey(0), offset, payloadBytes));
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.TailRowKey, 2L));

        Assert.That(await ProveAsync(table, ManifestCommit()), Is.False);
    }

    [Test]
    public async Task IsIdempotentPhaseTwoReplayAsync_is_false_when_the_manifest_row_is_absent()
    {
        var table = new InMemoryWalTable();
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.TailRowKey, 2L));

        Assert.That(await ProveAsync(table, ManifestCommit()), Is.False);
    }

    [Test]
    public async Task IsIdempotentPhaseTwoReplayAsync_is_false_when_the_candidate_row_is_still_present()
    {
        var table = new InMemoryWalTable();
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.BuildCandidateRowKey(0), 2L));
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.BuildManifestRowKey(0), 2L, payloadBytes: 30L));
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.TailRowKey, 2L));

        Assert.That(await ProveAsync(table, ManifestCommit(withCandidateDelete: true)), Is.False);
    }

    [Test]
    public async Task IsIdempotentPhaseTwoReplayAsync_is_false_when_TAIL_is_behind_the_upsert()
    {
        var table = new InMemoryWalTable();
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.BuildManifestRowKey(0), 2L, payloadBytes: 30L));
        table.Seed(ManifestEntity(AzureTableWalStorageProvider.TailRowKey, 1L));

        Assert.That(await ProveAsync(table, ManifestCommit()), Is.False);
    }

    [Test]
    public async Task IsIdempotentPhaseTwoReplayAsync_is_false_for_an_empty_transaction()
    {
        Assert.That(await ProveAsync(new InMemoryWalTable(), []), Is.False);
    }

    [Test]
    public async Task PhaseTwoWorker_fails_a_409_its_replay_proof_rejects_as_a_retryable_refusal_and_counts_no_replay()
    {
        // Issue #6689: an unproven conflict surfaced as a terminal 409 that pipelining
        // handed to every later append on the shard. It is now a retryable refusal
        // whose outcome the shard's resync decides, with the store's 409 as its cause.
        var verified = 0;
        await using var worker = new PhaseTwoWorker(
            (_, _) => throw new RequestFailedException(409, "EntityAlreadyExists", "EntityAlreadyExists", innerException: null),
            "manifest",
            TimeSpan.Zero,
            verifyReplay: (_, _) =>
            {
                Interlocked.Increment(ref verified);
                return Task.FromResult<PhaseTwoReplayProof>(default);
            });

        var refused = Assert.ThrowsAsync<TimeoutException>(
            async () => await worker.EnqueueAsync(0L, 2L, hasCandidateRow: false, payloadBytes: 30L));
        Assert.That(
            refused!.InnerException,
            Is.InstanceOf<RequestFailedException>().With.Property(nameof(RequestFailedException.Status)).EqualTo(409));
        Assert.That(verified, Is.EqualTo(1));
    }

    [Test]
    public async Task PhaseTwoWorker_settles_a_409_its_replay_proof_accepts()
    {
        await using var worker = new PhaseTwoWorker(
            (_, _) => throw new RequestFailedException(409, "EntityAlreadyExists", "EntityAlreadyExists", innerException: null),
            "manifest",
            TimeSpan.Zero,
            verifyReplay: (_, _) => Task.FromResult(new PhaseTwoReplayProof(true, null)));

        Assert.That(async () => await worker.EnqueueAsync(0L, 2L, hasCandidateRow: false, payloadBytes: 30L), Throws.Nothing);
    }

    [Test]
    public async Task PhaseTwoWorker_never_resolves_a_definite_non_conflict_fault_as_a_replay()
    {
        // A 400 is a refusal: the service applied nothing, so there is nothing to
        // prove. Only a conflict or an unknown outcome (issue #6118) is re-examined.
        var verified = 0;
        await using var worker = new PhaseTwoWorker(
            (_, _) => throw new RequestFailedException(400, "InvalidInput", "InvalidInput", innerException: null),
            "manifest",
            TimeSpan.Zero,
            verifyReplay: (_, _) =>
            {
                Interlocked.Increment(ref verified);
                return Task.FromResult(new PhaseTwoReplayProof(true, null));
            });

        Assert.That(
            async () => await worker.EnqueueAsync(0L, 2L, hasCandidateRow: false, payloadBytes: 30L),
            Throws.InstanceOf<RequestFailedException>().With.Property(nameof(RequestFailedException.Status)).EqualTo(400));
        Assert.That(verified, Is.Zero);
    }

    [Test]
    public async Task PhaseTwoWorker_fails_an_unknown_outcome_its_replay_proof_rejects()
    {
        var verified = 0;
        await using var worker = new PhaseTwoWorker(
            (_, _) => throw new RequestFailedException(500, "OperationTimedOut", "OperationTimedOut", innerException: null),
            "manifest",
            TimeSpan.Zero,
            verifyReplay: (_, _) =>
            {
                Interlocked.Increment(ref verified);
                return Task.FromResult<PhaseTwoReplayProof>(default);
            });

        Assert.That(
            async () => await worker.EnqueueAsync(0L, 2L, hasCandidateRow: false, payloadBytes: 30L),
            Throws.InstanceOf<RequestFailedException>().With.Property(nameof(RequestFailedException.Status)).EqualTo(500));
        Assert.That(verified, Is.EqualTo(1), "the original fault surfaces once the proof finds the commit absent");
    }

    [Test]
    public async Task PhaseTwoWorker_fails_a_409_when_the_replay_proof_read_keeps_failing()
    {
        var attempts = 0;
        await using var worker = new PhaseTwoWorker(
            (_, _) => throw new RequestFailedException(409, "EntityAlreadyExists", "EntityAlreadyExists", innerException: null),
            "manifest",
            TimeSpan.Zero,
            verifyReplay: (_, _) =>
            {
                Interlocked.Increment(ref attempts);
                throw new RequestFailedException(503, "ServerBusy", "ServerBusy", innerException: null);
            });

        var refused = Assert.ThrowsAsync<TimeoutException>(
            async () => await worker.EnqueueAsync(0L, 2L, hasCandidateRow: false, payloadBytes: 30L));
        Assert.That(
            refused!.InnerException,
            Is.InstanceOf<RequestFailedException>().With.Property(nameof(RequestFailedException.Status)).EqualTo(409));
        Assert.That(attempts, Is.EqualTo(PhaseTwoWorker.ReplayProofMaxAttempts), "a transient read fault is retried, but boundedly");
    }

    [Test]
    public async Task PhaseTwoWorker_refuses_an_unproven_404_as_retryable()
    {
        // Issue #6689: a TAIL or C row in an unexpected state is the same unresolved
        // conflict as a resident M row, decided by the shard's resync.
        await using var worker = new PhaseTwoWorker(
            (_, _) => throw new RequestFailedException(404, "ResourceNotFound", "ResourceNotFound", innerException: null),
            "manifest",
            TimeSpan.Zero,
            verifyReplay: (_, _) => Task.FromResult<PhaseTwoReplayProof>(default));

        var refused = Assert.ThrowsAsync<TimeoutException>(
            async () => await worker.EnqueueAsync(0L, 2L, hasCandidateRow: false, payloadBytes: 30L));
        Assert.That(
            refused!.InnerException,
            Is.InstanceOf<RequestFailedException>().With.Property(nameof(RequestFailedException.Status)).EqualTo(404));
    }
}

