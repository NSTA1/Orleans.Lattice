using System.Diagnostics.Metrics;
using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.Core;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// Regression coverage for the WAL phase-one idempotent-replay guard.
/// <para>
/// The Azure Tables SDK retry pipeline can resend a phase-one batch
/// whose first attempt committed server-side but whose response was
/// lost (a socket / read timeout under CPU or network pressure). The
/// resend collides with the durable rows and the service returns
/// <c>409 EntityAlreadyExists</c>. Before the fix, the provider rethrew
/// that 409 and the whole batch (up to ~4,000 operations on the bench
/// hot path) was counted as a hard write failure, collapsing write
/// throughput and - because the saturation classifier escalates on the
/// first provider failure - driving the tree into a saturation flap.
/// The fix verifies the resident rows are byte-identical to the batch
/// the call tried to write and, if so, resolves the conflict as a
/// success.
/// </para>
/// These tests drive the provider's phase-one submit path against a
/// substituted <see cref="TableClient"/> so no Azurite endpoint is
/// required; they are pure in-process unit tests and therefore carry no
/// slow-suite category.
/// </summary>
[TestFixture]
public class AzureTableWalStorageProviderIdempotentReplayTests
{
    private const string TreeId = "tree-replay";
    private const int ShardIndex = 0;

    private ServiceProvider _services = null!;
    private Serializer<WalRecord> _serializer = null!;

    [OneTimeSetUp]
    public void OneTimeSetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _serializer = _services.GetRequiredService<Serializer<WalRecord>>();
    }

    [OneTimeTearDown]
    public void OneTimeTearDown() => _services.Dispose();

    private AzureTableWalStorageProvider CreateProvider(Action<AzureTableWalStorageOptions>? configure = null)
    {
        var options = new AzureTableWalStorageOptions
        {
            // Never used: these tests pass a substituted TableClient
            // straight to SubmitPhaseOneAsync and never reach the
            // provider's own EnsureTableAsync codepath. The literal
            // must still parse as a valid connection-string shape.
            ConnectionString = "UseDevelopmentStorage=true",
            TableName = "Treplay" + Guid.NewGuid().ToString("N"),
            Compression = LatticeCompression.None,
            // Retry in place without delay so the transient-retry tests run
            // deterministically and fast (the backoff jitter is irrelevant to
            // the offset-preserving behaviour under test).
            PhaseOneTransientRetryBaseDelay = TimeSpan.Zero,
        };
        configure?.Invoke(options);
        return new(Options.Create(options), _serializer);
    }

    private static List<TableTransactionAction> BuildBatchActions(long firstOffset, int count)
    {
        var partitionKey = AzureTableWalStorageProvider.BuildBatchPartitionKey(TreeId, ShardIndex, firstOffset);
        var actions = new List<TableTransactionAction>(count);
        for (var i = 0; i < count; i++)
        {
            var offset = firstOffset + i;
            actions.Add(new TableTransactionAction(
                TableTransactionActionType.Add,
                new AzureTableWalEntity
                {
                    PartitionKey = partitionKey,
                    RowKey = AzureTableWalStorageProvider.BuildEntryRowKey(offset),
                    Offset = offset,
                    Payload = [(byte)offset, (byte)(offset + 1), 0xAB],
                    Compression = (int)LatticeCompression.None,
                }));
        }

        return actions;
    }

    private static AzureTableWalEntity Clone(AzureTableWalEntity source) => new()
    {
        PartitionKey = source.PartitionKey,
        RowKey = source.RowKey,
        Offset = source.Offset,
        Payload = source.Payload is null ? null : (byte[])source.Payload.Clone(),
        Compression = source.Compression,
        BatchHash = source.BatchHash is null ? null : (byte[])source.BatchHash.Clone(),
        BatchEntryCount = source.BatchEntryCount,
    };

    /// <summary>
    /// Builds the resident-row dictionary that simulates a durable batch as
    /// the service would hold it after a first attempt committed: the actions
    /// are stamped with the per-batch sentinel exactly as the production
    /// submit path does, then cloned. The first row therefore carries the
    /// <see cref="AzureTableWalEntity.BatchHash"/> /
    /// <see cref="AzureTableWalEntity.BatchEntryCount"/> sentinel, exercising
    /// the O(1) replay-proof path.
    /// </summary>
    private static Dictionary<string, AzureTableWalEntity> BuildStampedResident(IReadOnlyList<TableTransactionAction> actions)
    {
        AzureTableWalStorageProvider.StampPhaseOneBatchSentinel(actions);
        return actions.ToDictionary(
            a => ((AzureTableWalEntity)a.Entity).RowKey,
            a => Clone((AzureTableWalEntity)a.Entity));
    }

    /// <summary>
    /// Configures the substitute so the resident table contains exactly
    /// the rows in <paramref name="resident"/> keyed by row-key, with
    /// every <see cref="TableClient.SubmitTransactionAsync"/> rejected by
    /// a 409 (simulating the lost-response replay where the rows are
    /// already durable).
    /// </summary>
    private static TableClient CreateConflictingTable(IReadOnlyDictionary<string, AzureTableWalEntity> resident)
    {
        var table = Substitute.For<TableClient>();

        table.SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(),
                Arg.Any<CancellationToken>())
            .ThrowsAsync(new RequestFailedException(
                AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode,
                "0:The specified entity already exists.",
                "EntityAlreadyExists",
                innerException: null));

        table.GetEntityAsync<AzureTableWalEntity>(
                Arg.Any<string>(),
                Arg.Any<string>(),
                Arg.Any<IEnumerable<string>?>(),
                Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var rowKey = callInfo.ArgAt<string>(1);
                if (rowKey.StartsWith(AzureTableWalStorageProvider.ManifestRowKeyPrefix, StringComparison.Ordinal))
                {
                    // The resident batch is committed: its manifest row
                    // exists, so a divergent occupant is a genuine collision
                    // and never reclaimable (#6537).
                    return Task.FromResult(Response.FromValue(
                        new AzureTableWalEntity { PartitionKey = callInfo.ArgAt<string>(0), RowKey = rowKey },
                        Substitute.For<Response>()));
                }

                if (!resident.TryGetValue(rowKey, out var entity))
                {
                    throw new RequestFailedException(404, "Not found", "ResourceNotFound", innerException: null);
                }

                return Task.FromResult(Response.FromValue(Clone(entity), Substitute.For<Response>()));
            });

        return table;
    }

    private static string IsEntryRowKey() =>
        Arg.Is<string>(rk => rk.StartsWith(AzureTableWalStorageProvider.EntryRowKeyPrefix, StringComparison.Ordinal));

    [Test]
    public async Task SubmitPhaseOneAsync_resolves_409_as_success_when_every_resident_row_is_byte_identical()
    {
        // Lost-response replay: the first attempt committed exactly these
        // rows, the response was lost, the SDK resent, and the service
        // answered 409. The durable rows match the batch, so the call
        // must complete as a success rather than throwing.
        await using var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 100, count: 3);
        var resident = actions.ToDictionary(
            a => ((AzureTableWalEntity)a.Entity).RowKey,
            a => Clone((AzureTableWalEntity)a.Entity));
        var table = CreateConflictingTable(resident);

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.Nothing);
    }

    [Test]
    public void SubmitPhaseOneAsync_rethrows_409_when_a_resident_row_payload_differs()
    {
        // A genuine offset collision: a row with this offset already
        // exists but carries different bytes. Masking it would hide
        // upstream corruption, so the 409 must surface as a hard failure.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 200, count: 3);
        var resident = actions.ToDictionary(
            a => ((AzureTableWalEntity)a.Entity).RowKey,
            a => Clone((AzureTableWalEntity)a.Entity));
        var tampered = resident[((AzureTableWalEntity)actions[1].Entity).RowKey];
        tampered.Payload = [0xFF, 0xFF, 0xFF];
        var table = CreateConflictingTable(resident);

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));
    }

    [Test]
    public void SubmitPhaseOneAsync_rethrows_409_when_a_resident_row_is_missing()
    {
        // Not a clean replay: one of the rows the batch tried to add is
        // absent, so we cannot prove the whole batch already committed.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 300, count: 3);
        var resident = actions
            .Skip(1) // drop the first row from the resident set
            .ToDictionary(
                a => ((AzureTableWalEntity)a.Entity).RowKey,
                a => Clone((AzureTableWalEntity)a.Entity));
        var table = CreateConflictingTable(resident);

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));
    }

    [Test]
    public async Task IsIdempotentPhaseOneReplayAsync_returns_true_when_all_rows_match()
    {
        var actions = BuildBatchActions(firstOffset: 10, count: 4);
        var resident = actions.ToDictionary(
            a => ((AzureTableWalEntity)a.Entity).RowKey,
            a => Clone((AzureTableWalEntity)a.Entity));
        var table = CreateConflictingTable(resident);

        var result = await AzureTableWalStorageProvider.IsIdempotentPhaseOneReplayAsync(
            table, actions, CancellationToken.None);

        Assert.That(result, Is.True);
    }

    [Test]
    public void PhaseOneEntityPayloadMatches_is_true_for_identical_rows()
    {
        var a = new AzureTableWalEntity { Offset = 7, Compression = 0, Payload = [1, 2, 3] };
        var b = new AzureTableWalEntity { Offset = 7, Compression = 0, Payload = [1, 2, 3] };

        Assert.That(AzureTableWalStorageProvider.PhaseOneEntityPayloadMatches(a, b), Is.True);
    }

    [Test]
    public void PhaseOneEntityPayloadMatches_is_false_for_differing_payload()
    {
        var a = new AzureTableWalEntity { Offset = 7, Compression = 0, Payload = [1, 2, 3] };
        var b = new AzureTableWalEntity { Offset = 7, Compression = 0, Payload = [1, 2, 4] };

        Assert.That(AzureTableWalStorageProvider.PhaseOneEntityPayloadMatches(a, b), Is.False);
    }

    [Test]
    public void PhaseOneEntityPayloadMatches_is_false_for_differing_offset()
    {
        var a = new AzureTableWalEntity { Offset = 7, Compression = 0, Payload = [1, 2, 3] };
        var b = new AzureTableWalEntity { Offset = 8, Compression = 0, Payload = [1, 2, 3] };

        Assert.That(AzureTableWalStorageProvider.PhaseOneEntityPayloadMatches(a, b), Is.False);
    }

    [Test]
    public void PhaseOneEntityPayloadMatches_is_false_for_differing_compression_tag()
    {
        var a = new AzureTableWalEntity { Offset = 7, Compression = 0, Payload = [1, 2, 3] };
        var b = new AzureTableWalEntity { Offset = 7, Compression = 1, Payload = [1, 2, 3] };

        Assert.That(AzureTableWalStorageProvider.PhaseOneEntityPayloadMatches(a, b), Is.False);
    }

    [Test]
    public void PhaseOneEntityPayloadMatches_handles_null_payloads()
    {
        var bothNull = AzureTableWalStorageProvider.PhaseOneEntityPayloadMatches(
            new AzureTableWalEntity { Offset = 1, Payload = null },
            new AzureTableWalEntity { Offset = 1, Payload = null });
        var oneNull = AzureTableWalStorageProvider.PhaseOneEntityPayloadMatches(
            new AzureTableWalEntity { Offset = 1, Payload = null },
            new AzureTableWalEntity { Offset = 1, Payload = [1] });

        Assert.Multiple(() =>
        {
            Assert.That(bothNull, Is.True);
            Assert.That(oneNull, Is.False);
        });
    }

    [Test]
    public async Task IsIdempotentPhaseOneReplayAsync_returns_false_for_a_non_wal_entity_action()
    {
        // Defence-in-depth: an action whose entity is not the WAL entity
        // shape can never be proven a replay, so the guard must fail safe
        // without even touching the table.
        var table = Substitute.For<TableClient>();
        var actions = new List<TableTransactionAction>
        {
            new(TableTransactionActionType.Add, new TableEntity("pk", "rk")),
        };

        var result = await AzureTableWalStorageProvider.IsIdempotentPhaseOneReplayAsync(
            table, actions, CancellationToken.None);

        Assert.That(result, Is.False);
    }

    [Test]
    public void SubmitPhaseOneAsync_propagates_a_non_409_non_transient_failure_without_attempting_replay_verification()
    {
        // The idempotent-replay handler must be scoped strictly to 409, and a
        // genuinely non-transient failure (here a 400 BadRequest) must flow
        // straight through the generic failure path: no read-back, no retry.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 400, count: 3);
        var table = Substitute.For<TableClient>();
        table.SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(),
                Arg.Any<CancellationToken>())
            .ThrowsAsync(new RequestFailedException(400, "Bad request.", "InvalidInput", innerException: null));

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status)).EqualTo(400));

        // No verification read should ever have been issued for a non-409, and
        // a non-transient fault must not be retried in place.
        table.DidNotReceive().GetEntityAsync<AzureTableWalEntity>(
            Arg.Any<string>(), Arg.Any<string>(), Arg.Any<IEnumerable<string>?>(), Arg.Any<CancellationToken>());
        _ = table.Received(1).SubmitTransactionAsync(
            Arg.Any<IEnumerable<TableTransactionAction>>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public void SubmitPhaseOneAsync_rethrows_the_original_409_when_replay_verification_read_faults()
    {
        // If the verification read-back itself fails transiently we cannot
        // prove the 409 was an idempotent replay. The caller must see the
        // original 409 (the meaningful conflict), not the incidental read
        // fault, so a higher layer's retry re-drives the same batch.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 500, count: 3);
        var table = Substitute.For<TableClient>();
        table.SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(),
                Arg.Any<CancellationToken>())
            .ThrowsAsync(new RequestFailedException(
                AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode,
                "0:The specified entity already exists.",
                "EntityAlreadyExists",
                innerException: null));
        table.GetEntityAsync<AzureTableWalEntity>(
                Arg.Any<string>(), Arg.Any<string>(), Arg.Any<IEnumerable<string>?>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new RequestFailedException(503, "Server is busy.", "ServerBusy", innerException: null));

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));
    }

    [Test]
    public async Task SubmitPhaseOneAsync_counts_a_proven_replay_on_idempotent_replays_and_not_retry_exhausted()
    {
        // The whole point of the fix: a proven replay must NOT increment
        // provider.retry.exhausted, because that counter drives the WAL
        // saturation classifier - an already-durable write must not be
        // able to flap the tree into Saturated.
        await using var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 600, count: 3);
        var resident = actions.ToDictionary(
            a => ((AzureTableWalEntity)a.Entity).RowKey,
            a => Clone((AzureTableWalEntity)a.Entity));
        var table = CreateConflictingTable(resident);

        using var metrics = new ProviderCounterRecorder();
        await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(metrics.Sum(IdempotentReplaysInstrument), Is.EqualTo(1),
                "a proven replay must increment provider.idempotent_replays exactly once");
            Assert.That(metrics.Sum(RetryExhaustedInstrument), Is.EqualTo(0),
                "a proven replay must not increment provider.retry.exhausted");
        });
    }

    [Test]
    public void SubmitPhaseOneAsync_counts_a_genuine_collision_on_retry_exhausted_and_not_idempotent_replays()
    {
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 700, count: 3);
        var resident = actions.ToDictionary(
            a => ((AzureTableWalEntity)a.Entity).RowKey,
            a => Clone((AzureTableWalEntity)a.Entity));
        resident[((AzureTableWalEntity)actions[2].Entity).RowKey].Payload = [0xDE, 0xAD];
        var table = CreateConflictingTable(resident);

        using var metrics = new ProviderCounterRecorder();
        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>());

        Assert.Multiple(() =>
        {
            Assert.That(metrics.Sum(RetryExhaustedInstrument), Is.EqualTo(1),
                "a genuine offset collision must surface on provider.retry.exhausted");
            Assert.That(metrics.Sum(IdempotentReplaysInstrument), Is.EqualTo(0),
                "a genuine offset collision must not be masked as an idempotent replay");
        });
    }

    /// <summary>
    /// Builds a table whose batch partition holds an earlier batch's rows at
    /// the same start offset with different content (the leftover phase-1 rows
    /// of a never-committed append, #6537). The first
    /// <paramref name="conflictingSubmits"/> phase-1 submits answer 409; the
    /// manifest row for the start is present only when
    /// <paramref name="manifestPresent"/>. Every submitted transaction is
    /// recorded in <paramref name="submitted"/>.
    /// </summary>
    private static TableClient CreateDivergentOccupantTable(
        IReadOnlyList<TableTransactionAction> actions,
        bool manifestPresent,
        int conflictingSubmits,
        List<List<TableTransactionAction>> submitted)
    {
        var table = Substitute.For<TableClient>();
        var first = (AzureTableWalEntity)actions[0].Entity;
        var occupant = actions
            .Select(a => Clone((AzureTableWalEntity)a.Entity))
            .ToList();
        foreach (var row in occupant)
        {
            row.Payload = [0x5E, 0x1F];
        }

        var occupantByRowKey = occupant.ToDictionary(e => e.RowKey);
        var manifestRowKey = AzureTableWalStorageProvider.BuildManifestRowKey(first.Offset);
        var phaseOneSubmits = 0;

        table.SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(),
                Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var batch = callInfo.ArgAt<IEnumerable<TableTransactionAction>>(0).ToList();
                submitted.Add(batch);
                if (batch.All(a => a.ActionType == TableTransactionActionType.Delete))
                {
                    return Task.FromResult(Substitute.For<Response<IReadOnlyList<Response>>>());
                }

                if (phaseOneSubmits++ < conflictingSubmits)
                {
                    throw new RequestFailedException(
                        AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode,
                        "0:The specified entity already exists.",
                        "EntityAlreadyExists",
                        innerException: null);
                }

                return Task.FromResult(Substitute.For<Response<IReadOnlyList<Response>>>());
            });

        table.GetEntityAsync<AzureTableWalEntity>(
                Arg.Any<string>(),
                Arg.Any<string>(),
                Arg.Any<IEnumerable<string>?>(),
                Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var rowKey = callInfo.ArgAt<string>(1);
                if (rowKey == manifestRowKey && manifestPresent)
                {
                    return Task.FromResult(Response.FromValue(
                        new AzureTableWalEntity { PartitionKey = callInfo.ArgAt<string>(0), RowKey = rowKey },
                        Substitute.For<Response>()));
                }

                if (rowKey != manifestRowKey && occupantByRowKey.TryGetValue(rowKey, out var entity))
                {
                    return Task.FromResult(Response.FromValue(Clone(entity), Substitute.For<Response>()));
                }

                throw new RequestFailedException(404, "Not found", "ResourceNotFound", innerException: null);
            });

        table.QueryAsync<AzureTableWalEntity>(
                Arg.Any<string>(),
                Arg.Any<int?>(),
                Arg.Any<IEnumerable<string>?>(),
                Arg.Any<CancellationToken>())
            .Returns(_ => AsyncPageable<AzureTableWalEntity>.FromPages(
                [Page<AzureTableWalEntity>.FromValues(occupant.Select(Clone).ToList(), null, Substitute.For<Response>())]));

        return table;
    }

    private void RecordOwnFailedBatch(AzureTableWalStorageProvider sut, IReadOnlyList<TableTransactionAction> actions)
    {
        var start = ((AzureTableWalEntity)actions[0].Entity).Offset;
        sut.GetShardActivity(AzureTableWalStorageProvider.BuildManifestPartitionKey(TreeId, ShardIndex))
            .FailedBatches.Add(start, start + actions.Count - 1);
    }

    [Test]
    public async Task SubmitPhaseOneAsync_reclaims_its_own_failed_uncommitted_occupant_and_resubmits()
    {
        // #6537: this instance's own earlier append landed phase-1 rows at start
        // 359, its commit failed (recorded in FailedBatches) and no manifest row
        // exists; the writer reissued the offsets with new content. The occupant
        // is provably this instance's dead batch, so it is reclaimed and the new
        // batch lands instead of failing the append with a 409.
        await using var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 359, count: 2);
        RecordOwnFailedBatch(sut, actions);
        var submitted = new List<List<TableTransactionAction>>();
        var table = CreateDivergentOccupantTable(actions, manifestPresent: false, conflictingSubmits: 1, submitted);

        await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None);

        var batchPartitionKey = ((AzureTableWalEntity)actions[0].Entity).PartitionKey;
        Assert.Multiple(() =>
        {
            Assert.That(submitted, Has.Count.EqualTo(3), "409 submit, reclaim delete, resubmit");
            Assert.That(submitted[1].Select(a => a.ActionType), Is.All.EqualTo(TableTransactionActionType.Delete));
            Assert.That(submitted[1].Select(a => a.Entity.PartitionKey), Is.All.EqualTo(batchPartitionKey));
            Assert.That(submitted[1], Has.Count.EqualTo(actions.Count));
            Assert.That(submitted[2].Select(a => a.ActionType), Is.All.EqualTo(TableTransactionActionType.Add));
        });
    }

    [Test]
    public async Task SubmitPhaseOneAsync_reclaims_its_own_failed_occupant_while_an_unrelated_commit_is_outstanding()
    {
        // #6543: under pipelined phase 2 an unrelated commit (here [500..501])
        // is almost always outstanding. It cannot write the M-row of the
        // recorded failed batch at 370, so it must not veto the reclaim; the
        // old whole-shard OutstandingCommits guard refused and the reissue 409'd.
        await using var sut = CreateProvider();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = InstallStalledWorker(sut, gate);
        var outstanding = worker.EnqueueAsync(500, 501);
        var actions = BuildBatchActions(firstOffset: 370, count: 2);
        RecordOwnFailedBatch(sut, actions);
        var submitted = new List<List<TableTransactionAction>>();
        var table = CreateDivergentOccupantTable(actions, manifestPresent: false, conflictingSubmits: 1, submitted);

        try
        {
            await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None);
        }
        finally
        {
            await ReleaseStalledWorkerAsync(sut, worker, gate, outstanding);
        }

        Assert.Multiple(() =>
        {
            Assert.That(submitted, Has.Count.EqualTo(3), "409 submit, reclaim delete, resubmit");
            Assert.That(submitted[1].Select(a => a.ActionType), Is.All.EqualTo(TableTransactionActionType.Delete));
            Assert.That(submitted[2].Select(a => a.ActionType), Is.All.EqualTo(TableTransactionActionType.Add));
        });
    }

    [Test]
    public async Task SubmitPhaseOneAsync_refuses_to_reclaim_an_occupant_an_outstanding_commit_overlaps()
    {
        // #6543 / #5799: an outstanding commit whose range overlaps the occupant
        // may still write its M-row, so the occupant's rows are not provably dead
        // and are never deleted; the failed-batch record is kept for a later try.
        await using var sut = CreateProvider();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = InstallStalledWorker(sut, gate);
        var outstanding = worker.EnqueueAsync(371, 372);
        var actions = BuildBatchActions(firstOffset: 371, count: 2);
        RecordOwnFailedBatch(sut, actions);
        var submitted = new List<List<TableTransactionAction>>();
        var table = CreateDivergentOccupantTable(actions, manifestPresent: false, conflictingSubmits: 1, submitted);

        try
        {
            Assert.That(
                async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
                Throws.TypeOf<RequestFailedException>()
                    .With.Property(nameof(RequestFailedException.Status))
                    .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));
        }
        finally
        {
            await ReleaseStalledWorkerAsync(sut, worker, gate, outstanding);
        }

        var failedBatches = sut.GetShardActivity(AzureTableWalStorageProvider.BuildManifestPartitionKey(TreeId, ShardIndex)).FailedBatches;
        Assert.Multiple(() =>
        {
            Assert.That(submitted.SelectMany(b => b).Any(a => a.ActionType == TableTransactionActionType.Delete), Is.False);
            Assert.That(failedBatches.TryRemove(371, out var end), Is.True, "record kept for a later reclaim");
            Assert.That(end, Is.EqualTo(372));
        });
    }

    [Test]
    public async Task SubmitPhaseOneAsync_reclaims_its_own_failed_occupant_once_an_abandoned_submit_settles()
    {
        // #6683: a phase-2 submit abandoned on its deadline was still in motion
        // when the reissue collided with the recorded failed batch's rows. The
        // reclaim used to refuse outright, so the 409 latched the shard. It now
        // waits for the abandoned submit to settle, reads the manifest, and
        // reclaims the rows.
        await using var sut = CreateProvider();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = InstallStalledWorker(sut, gate);
        worker.AbandonedSubmits.Enter();
        var actions = BuildBatchActions(firstOffset: 373, count: 2);
        RecordOwnFailedBatch(sut, actions);
        var submitted = new List<List<TableTransactionAction>>();
        var table = CreateDivergentOccupantTable(actions, manifestPresent: false, conflictingSubmits: 1, submitted);

        Task submit;
        try
        {
            submit = sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None);
            await Task.Delay(100);
            Assert.Multiple(() =>
            {
                Assert.That(submit.IsCompleted, Is.False, "the reclaim waits for the abandoned submit");
                Assert.That(submitted.SelectMany(b => b).Any(a => a.ActionType == TableTransactionActionType.Delete), Is.False);
            });

            worker.AbandonedSubmits.Exit();
            await submit.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            await ReleaseStalledWorkerAsync(sut, worker, gate, Task.CompletedTask);
        }

        Assert.Multiple(() =>
        {
            Assert.That(submitted, Has.Count.EqualTo(3), "409 submit, reclaim delete, resubmit");
            Assert.That(submitted[1].Select(a => a.ActionType), Is.All.EqualTo(TableTransactionActionType.Delete));
            Assert.That(submitted[2].Select(a => a.ActionType), Is.All.EqualTo(TableTransactionActionType.Add));
        });
    }

    [Test]
    public async Task SubmitPhaseOneAsync_reclaims_its_own_failed_occupant_after_a_transient_manifest_read_fault()
    {
        // #6683: under storage brownout the reclaim's manifest read answered 503.
        // A transient fault proves nothing either way, so the idempotent read is
        // retried instead of surfacing the 409 as a sticky failure.
        await using var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 374, count: 2);
        RecordOwnFailedBatch(sut, actions);
        var submitted = new List<List<TableTransactionAction>>();
        var table = CreateDivergentOccupantTable(actions, manifestPresent: false, conflictingSubmits: 1, submitted);
        var manifestReads = FailManifestReads(table, actions, transientFaults: 1);

        await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(manifestReads(), Is.EqualTo(2), "one transient fault, one clean read");
            Assert.That(submitted, Has.Count.EqualTo(3), "409 submit, reclaim delete, resubmit");
            Assert.That(submitted[2].Select(a => a.ActionType), Is.All.EqualTo(TableTransactionActionType.Add));
        });
    }

    [Test]
    public void SubmitPhaseOneAsync_keeps_the_failed_batch_record_when_the_manifest_read_keeps_faulting()
    {
        // #6683: the retry is bounded. A fault that persists past it still proves
        // nothing, so the 409 surfaces, nothing is deleted, and the record is
        // kept for the reconciliation.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 375, count: 2);
        RecordOwnFailedBatch(sut, actions);
        var submitted = new List<List<TableTransactionAction>>();
        var table = CreateDivergentOccupantTable(actions, manifestPresent: false, conflictingSubmits: 1, submitted);
        var manifestReads = FailManifestReads(table, actions, transientFaults: int.MaxValue);

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));

        var failedBatches = sut.GetShardActivity(AzureTableWalStorageProvider.BuildManifestPartitionKey(TreeId, ShardIndex)).FailedBatches;
        Assert.Multiple(() =>
        {
            Assert.That(manifestReads(), Is.EqualTo(AzureTableWalStorageProvider.MaxReclaimAttempts));
            Assert.That(submitted.SelectMany(b => b).Any(a => a.ActionType == TableTransactionActionType.Delete), Is.False);
            Assert.That(failedBatches.TryRemove(375, out _), Is.True, "record kept for a later reclaim");
        });
    }

    /// <summary>
    /// Makes the first <paramref name="transientFaults"/> reads of the manifest row
    /// for the batch's start answer 503 and later reads answer 404. Returns a
    /// function reporting how many manifest reads were made.
    /// </summary>
    private static Func<int> FailManifestReads(
        TableClient table,
        IReadOnlyList<TableTransactionAction> actions,
        int transientFaults)
    {
        var manifestRowKey = AzureTableWalStorageProvider.BuildManifestRowKey(((AzureTableWalEntity)actions[0].Entity).Offset);
        var reads = 0;
        table.GetEntityAsync<AzureTableWalEntity>(
                Arg.Any<string>(),
                manifestRowKey,
                Arg.Any<IEnumerable<string>?>(),
                Arg.Any<CancellationToken>())
            .Returns<Task<Response<AzureTableWalEntity>>>(_ =>
            {
                if (reads++ < transientFaults)
                {
                    throw new RequestFailedException(503, "Server busy", "ServerBusy", innerException: null);
                }

                throw new RequestFailedException(404, "Not found", "ResourceNotFound", innerException: null);
            });
        return () => reads;
    }

    private static PhaseTwoWorker InstallStalledWorker(
        AzureTableWalStorageProvider sut,
        TaskCompletionSource gate)
    {
        var key = AzureTableWalStorageProvider.BuildManifestPartitionKey(TreeId, ShardIndex);
        var worker = new PhaseTwoWorker((_, _) => gate.Task, key);
        Assert.That(sut._phaseTwoWorkers.TryAdd(key, worker), Is.True);
        return worker;
    }

    private static async Task ReleaseStalledWorkerAsync(
        AzureTableWalStorageProvider sut,
        PhaseTwoWorker worker,
        TaskCompletionSource gate,
        Task outstanding)
    {
        sut._phaseTwoWorkers.TryRemove(AzureTableWalStorageProvider.BuildManifestPartitionKey(TreeId, ShardIndex), out _);
        gate.TrySetResult();
        await outstanding;
        await worker.DisposeAsync();
    }

    [Test]
    public void SubmitPhaseOneAsync_rethrows_409_without_deleting_an_uncommitted_occupant_it_does_not_own()
    {
        // An uncommitted occupant this instance never recorded as its own failed
        // batch may be another writer's batch still in motion (#5799): refused,
        // never deleted.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 362, count: 2);
        var submitted = new List<List<TableTransactionAction>>();
        var table = CreateDivergentOccupantTable(actions, manifestPresent: false, conflictingSubmits: 1, submitted);

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));
        Assert.That(
            submitted.SelectMany(b => b).Any(a => a.ActionType == TableTransactionActionType.Delete),
            Is.False);
    }

    [Test]
    public void SubmitPhaseOneAsync_rethrows_409_without_deleting_when_the_divergent_occupant_is_committed()
    {
        // A committed occupant (its manifest row exists) is a genuine offset
        // collision: its rows are live data and must never be reclaimed.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 360, count: 2);
        RecordOwnFailedBatch(sut, actions);
        var submitted = new List<List<TableTransactionAction>>();
        var table = CreateDivergentOccupantTable(actions, manifestPresent: true, conflictingSubmits: 1, submitted);

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));
        Assert.That(
            submitted.SelectMany(b => b).Any(a => a.ActionType == TableTransactionActionType.Delete),
            Is.False);
    }

    [Test]
    public void SubmitPhaseOneAsync_reclaims_at_most_once_and_rethrows_a_second_divergent_409()
    {
        // The reclaim is a one-shot: a collision that persists after it is
        // surfaced, not looped on.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 361, count: 2);
        RecordOwnFailedBatch(sut, actions);
        var submitted = new List<List<TableTransactionAction>>();
        var table = CreateDivergentOccupantTable(actions, manifestPresent: false, conflictingSubmits: int.MaxValue, submitted);

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));
        Assert.That(
            submitted.Count(b => b.All(a => a.ActionType == TableTransactionActionType.Delete)),
            Is.EqualTo(1));
    }

    [Test]
    public async Task SubmitPhaseOneAsync_proves_replay_with_a_single_read_when_first_row_carries_the_sentinel()
    {
        // O(1) fast path: the durable batch carries the per-batch sentinel on
        // its first row, so the guard proves the whole batch with exactly one
        // point-read - no per-entry read amplification.
        await using var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 800, count: 5);
        var resident = BuildStampedResident(actions);
        var table = CreateConflictingTable(resident);

        await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None);

        await table.Received(1).GetEntityAsync<AzureTableWalEntity>(
            Arg.Any<string>(), Arg.Any<string>(), Arg.Any<IEnumerable<string>?>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public void SubmitPhaseOneAsync_detects_tail_divergence_with_a_single_read_even_when_first_row_is_identical()
    {
        // The divergent-payload case the sentinel exists for: a different
        // batch is durable whose FIRST row is byte-identical but whose tail
        // differs. A first-row-payload-only check would mask it; the
        // whole-batch hash on the first row catches it with a single read.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 900, count: 4);

        // The durable rows are a divergent batch A' whose last entry differs
        // from what this call (batch A) tries to write, but whose first row
        // is identical.
        var divergent = BuildBatchActions(firstOffset: 900, count: 4);
        ((AzureTableWalEntity)divergent[3].Entity).Payload = [0xDE, 0xAD, 0xBE, 0xEF];
        var resident = BuildStampedResident(divergent);
        var table = CreateConflictingTable(resident);

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));

        // Divergence was proven without reading every entry row.
        table.Received(1).GetEntityAsync<AzureTableWalEntity>(
            Arg.Any<string>(), IsEntryRowKey(), Arg.Any<IEnumerable<string>?>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public void SubmitPhaseOneAsync_detects_a_different_batch_length_via_the_sentinel()
    {
        // A durable batch of a different length with an identical first row
        // must not be mistaken for a replay: the entry-count guard catches it.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 1000, count: 5);
        var shorter = BuildBatchActions(firstOffset: 1000, count: 3);
        var resident = BuildStampedResident(shorter);
        var table = CreateConflictingTable(resident);

        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));
    }

    [Test]
    public void ComputePhaseOneBatchHash_is_deterministic_and_payload_sensitive()
    {
        var a = BuildBatchActions(firstOffset: 1200, count: 3);
        var b = BuildBatchActions(firstOffset: 1200, count: 3);
        var c = BuildBatchActions(firstOffset: 1200, count: 3);
        ((AzureTableWalEntity)c[2].Entity).Payload = [0x01, 0x02, 0x03];

        var hashA = AzureTableWalStorageProvider.ComputePhaseOneBatchHash(a);
        var hashB = AzureTableWalStorageProvider.ComputePhaseOneBatchHash(b);
        var hashC = AzureTableWalStorageProvider.ComputePhaseOneBatchHash(c);

        Assert.Multiple(() =>
        {
            Assert.That(hashA, Is.EqualTo(hashB), "identical batches must hash identically");
            Assert.That(hashA, Is.Not.EqualTo(hashC), "a divergent tail payload must change the hash");
            Assert.That(hashA, Has.Length.EqualTo(16), "XxHash128 produces a 16-byte digest");
        });
    }

    // --- #824 offset-preserving transient phase-1 retry ---------------------

    /// <summary>
    /// Builds a substitute whose <see cref="TableClient.SubmitTransactionAsync"/> throws
    /// <paramref name="transientFault"/> for its first <paramref name="failuresBeforeSuccess"/>
    /// calls and then succeeds, letting a test assert that the provider re-issues the identical
    /// batch in place until it lands rather than surfacing the fault to the shard.
    /// </summary>
    private static TableClient CreateTransientThenSuccessTable(int failuresBeforeSuccess, Exception transientFault)
    {
        var table = Substitute.For<TableClient>();
        var calls = 0;
        Func<CallInfo, Response<IReadOnlyList<Response>>> handler = _ =>
        {
            calls++;
            if (calls <= failuresBeforeSuccess)
            {
                throw transientFault;
            }

            return Response.FromValue<IReadOnlyList<Response>>(Array.Empty<Response>(), Substitute.For<Response>());
        };
        table.SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(),
                Arg.Any<CancellationToken>())
            .Returns(handler);
        return table;
    }

    [Test]
    public async Task SubmitPhaseOneAsync_retries_the_identical_batch_in_place_on_a_transient_fault_then_succeeds()
    {
        // #824 ignition step: a phase-1 transaction faults transiently (here a
        // 500 OperationTimedOut, the exact shape observed wedging v1200). The
        // provider must resubmit the byte-identical batch at the same offsets
        // until it lands, so the calling shard never faults / resyncs /
        // re-drives divergent content.
        await using var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 1300, count: 4);
        var table = CreateTransientThenSuccessTable(
            failuresBeforeSuccess: 2,
            transientFault: new RequestFailedException(500, "Operation could not be completed within the specified time.", "OperationTimedOut", innerException: null));

        using var metrics = new ProviderCounterRecorder();
        await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None);

        Assert.Multiple(() =>
        {
            // 2 transient failures + 1 success = 3 submit attempts.
            _ = table.Received(3).SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(), Arg.Any<CancellationToken>());
            Assert.That(metrics.Sum(TransientRetriesInstrument), Is.EqualTo(2),
                "each in-place retry of a transient fault must increment provider.phase1.transient_retries");
            Assert.That(metrics.Sum(RetryExhaustedInstrument), Is.EqualTo(0),
                "a transient fault that resolves on retry must not surface on provider.retry.exhausted");
        });
    }

    [Test]
    public async Task SubmitPhaseOneAsync_resolves_a_transient_fault_followed_by_a_durable_409_as_an_idempotent_replay()
    {
        // The race that turns a transient fault durable: the first attempt
        // actually committed server-side but the response was lost (surfaced as
        // a timeout), so the in-place retry collides with the now-durable rows
        // and 409s. Because the retry is byte-identical, the O(1) replay proof
        // resolves it as a success - no fault reaches the shard.
        await using var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 1400, count: 3);
        var resident = BuildStampedResident(actions);

        var table = Substitute.For<TableClient>();
        var calls = 0;
        Func<CallInfo, Response<IReadOnlyList<Response>>> submit = _ =>
        {
            calls++;
            if (calls == 1)
            {
                throw new TimeoutException("network timeout");
            }

            throw new RequestFailedException(
                AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode,
                "0:The specified entity already exists.",
                "EntityAlreadyExists",
                innerException: null);
        };
        table.SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(),
                Arg.Any<CancellationToken>())
            .Returns(submit);
        table.GetEntityAsync<AzureTableWalEntity>(
                Arg.Any<string>(), Arg.Any<string>(), Arg.Any<IEnumerable<string>?>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var rowKey = callInfo.ArgAt<string>(1);
                var entity = resident[rowKey];
                return Task.FromResult(Response.FromValue(Clone(entity), Substitute.For<Response>()));
            });

        using var metrics = new ProviderCounterRecorder();
        await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(metrics.Sum(TransientRetriesInstrument), Is.EqualTo(1),
                "the transient fault must drive exactly one in-place retry");
            Assert.That(metrics.Sum(IdempotentReplaysInstrument), Is.EqualTo(1),
                "the retry's durable-409 must resolve via the idempotent-replay proof");
            Assert.That(metrics.Sum(RetryExhaustedInstrument), Is.EqualTo(0),
                "a proven replay reached via a transient retry must not surface as a hard failure");
        });
    }

    [Test]
    public void SubmitPhaseOneAsync_surfaces_a_transient_fault_after_exhausting_the_retry_budget()
    {
        // A transient fault that never clears must still fail (the shard's
        // sticky-failure resync remains the last-resort net), but only after
        // the bounded in-place budget is spent - never an unbounded loop.
        var sut = CreateProvider(o => o.PhaseOneTransientRetryMaxAttempts = 2);
        var actions = BuildBatchActions(firstOffset: 1500, count: 3);
        var table = Substitute.For<TableClient>();
        table.SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(),
                Arg.Any<CancellationToken>())
            .ThrowsAsync(new RequestFailedException(503, "Server is busy.", "ServerBusy", innerException: null));

        using var metrics = new ProviderCounterRecorder();
        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status)).EqualTo(503));

        Assert.Multiple(() =>
        {
            // 1 initial + 2 retries = 3 attempts.
            _ = table.Received(3).SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(), Arg.Any<CancellationToken>());
            Assert.That(metrics.Sum(TransientRetriesInstrument), Is.EqualTo(2),
                "the budget must allow exactly PhaseOneTransientRetryMaxAttempts in-place retries");
            Assert.That(metrics.Sum(RetryExhaustedInstrument), Is.EqualTo(1),
                "an exhausted transient retry must surface on provider.retry.exhausted exactly once");
        });
    }

    [Test]
    public void SubmitPhaseOneAsync_does_not_retry_when_the_drain_token_is_cancelled()
    {
        // A cancellation caused by the silo's own drain token is a shutdown,
        // not a transient network fault: it must surface immediately, never be
        // retried in place.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 1600, count: 3);
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var table = Substitute.For<TableClient>();
        table.SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(),
                Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException(cts.Token));

        using var metrics = new ProviderCounterRecorder();
        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, cts.Token),
            Throws.InstanceOf<OperationCanceledException>());

        Assert.Multiple(() =>
        {
            _ = table.Received(1).SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(), Arg.Any<CancellationToken>());
            Assert.That(metrics.Sum(TransientRetriesInstrument), Is.EqualTo(0),
                "a drain-token cancellation must not be treated as a transient fault");
        });
    }

    [Test]
    public void SubmitPhaseOneAsync_does_not_retry_an_unprovable_409_collision()
    {
        // A genuine offset collision (a different batch is already durable at
        // these offsets) is NOT transient and must surface on the first 409
        // without any in-place retry - the loop can never spin on a real
        // conflict.
        var sut = CreateProvider();
        var actions = BuildBatchActions(firstOffset: 1700, count: 3);
        var divergent = BuildBatchActions(firstOffset: 1700, count: 3);
        ((AzureTableWalEntity)divergent[2].Entity).Payload = [0xDE, 0xAD];
        var resident = BuildStampedResident(divergent);
        var table = CreateConflictingTable(resident);

        using var metrics = new ProviderCounterRecorder();
        Assert.That(
            async () => await sut.SubmitPhaseOneAsync(table, actions, TreeId, ShardIndex, CancellationToken.None),
            Throws.TypeOf<RequestFailedException>()
                .With.Property(nameof(RequestFailedException.Status))
                .EqualTo(AzureTableWalStorageProvider.EntityAlreadyExistsStatusCode));

        Assert.Multiple(() =>
        {
            _ = table.Received(1).SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(), Arg.Any<CancellationToken>());
            Assert.That(metrics.Sum(TransientRetriesInstrument), Is.EqualTo(0),
                "an unprovable 409 must never be retried in place");
        });
    }

    private const string IdempotentReplaysInstrument = "orleans.lattice.provider.idempotent_replays";
    private const string RetryExhaustedInstrument = "orleans.lattice.provider.retry.exhausted";
    private const string TransientRetriesInstrument = "orleans.lattice.provider.phase1.transient_retries";

    /// <summary>
    /// Captures <see cref="Counter{T}"/> measurements published on
    /// <see cref="LatticeMetrics.Meter"/> for the phase-one provider
    /// counters so a test can assert which counter a 409 was attributed
    /// to. Scoped to the instruments under test to keep the listener
    /// cheap and deterministic.
    /// </summary>
    private sealed class ProviderCounterRecorder : IDisposable
    {
        private readonly MeterListener _listener = new();
        private readonly Dictionary<string, long> _sums = new(StringComparer.Ordinal);
        private readonly object _gate = new();

        public ProviderCounterRecorder()
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter, LatticeMetrics.Meter)
                    && (instrument.Name == IdempotentReplaysInstrument
                        || instrument.Name == RetryExhaustedInstrument
                        || instrument.Name == TransientRetriesInstrument))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
            {
                lock (_gate)
                {
                    _sums[instrument.Name] = _sums.GetValueOrDefault(instrument.Name) + measurement;
                }
            });
            _listener.Start();
        }

        public long Sum(string instrumentName)
        {
            _listener.RecordObservableInstruments();
            lock (_gate)
            {
                return _sums.GetValueOrDefault(instrumentName);
            }
        }

        public void Dispose() => _listener.Dispose();
    }
}
