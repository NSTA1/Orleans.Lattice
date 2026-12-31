using System.Globalization;
using Azure;
using Azure.Core;
using Azure.Data.Tables;
using Azure.Data.Tables.Models;
using NSubstitute;

namespace Orleans.Lattice.Storage.AzureTable.Tests.Fakes;

/// <summary>
/// An in-memory stand-in for a single Azure Table, together with the
/// <see cref="TableClient"/> / <see cref="TableServiceClient"/> substitutes
/// that project it.
/// <para>
/// The provider's whole behavioural surface - the read path, the three-phase
/// append pipeline, trim, and activation-time reconciliation - reaches Azure
/// only through five <see cref="TableClient"/> members, every one of which the
/// SDK declares <c>virtual</c> on a non-sealed class with a protected
/// parameterless constructor. Substituting that surface and backing it with a
/// real ordered store therefore exercises the production code paths verbatim,
/// with no Azurite endpoint and no <c>AzureStorageEmulator</c> category gate,
/// which is what lets these fixtures run under the default test filter.
/// </para>
/// <para>
/// The store is deliberately behavioural rather than a per-test stub: rows are
/// held in one ordinal-sorted map keyed by (PartitionKey, RowKey) exactly as
/// Azure Tables orders them, transactions are all-or-nothing, an
/// <see cref="TableTransactionActionType.Add"/> of a resident row raises the
/// same <c>409 EntityAlreadyExists</c> the service raises, and a missing row
/// raises <c>404 ResourceNotFound</c>. Assertions can therefore be made against
/// round-tripped values and against the residual row set, not merely against
/// "a catch block was entered".
/// </para>
/// </summary>
internal sealed class InMemoryWalTable
{
    /// <summary>
    /// Azure Tables returns rows ordered by PartitionKey then RowKey, both
    /// ordinal. The provider's offset arithmetic depends on that order (its
    /// row keys are zero-padded to a fixed width precisely so ordinal order is
    /// numeric order), so the store must reproduce it rather than any
    /// insertion order.
    /// </summary>
    private readonly SortedDictionary<(string PartitionKey, string RowKey), AzureTableWalEntity> _rows =
        new(RowKeyComparer.Instance);

    private readonly object _gate = new();
    private long _eTagCounter;

    /// <summary>Number of <c>CreateIfNotExists</c> calls the client received.</summary>
    public int CreateIfNotExistsCalls { get; private set; }

    /// <summary>Number of transactions the client committed successfully.</summary>
    public int CommittedTransactions { get; private set; }

    /// <summary>Number of queries the client served.</summary>
    public int Queries { get; private set; }

    private int _manifestRowsReturned;

    /// <summary>Manifest rows (row key <c>M...</c>) the pages of every query have returned.</summary>
    public int ManifestRowsReturned => Volatile.Read(ref _manifestRowsReturned);

    private long _manifestPayloadBytesReturned;

    /// <summary>Payload bytes on the manifest rows the pages of every query have returned.</summary>
    public long ManifestPayloadBytesReturned => Interlocked.Read(ref _manifestPayloadBytesReturned);

    /// <summary>
    /// Partition keys whose <see cref="TableTransactionActionType.Add"/>
    /// actions must fail with <c>409 EntityAlreadyExists</c> even when the
    /// partition is empty. Models the lost-response replay in which the rows
    /// did commit server-side.
    /// </summary>
    public HashSet<string> ForceConflictPartitions { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// A hook invoked before every transaction commits, given the actions
    /// about to be applied. Throwing from it aborts the transaction with no
    /// rows written, which is how the fault-injection fixtures model a
    /// service-side rejection at an exact point in the pipeline.
    /// </summary>
    public Action<IReadOnlyList<TableTransactionAction>>? BeforeTransaction { get; set; }

    /// <summary>
    /// A hook invoked before <see cref="BeforeTransaction"/>, given the actions about to be
    /// applied. The transaction waits for the task it returns and fails when that task does,
    /// without blocking the caller's thread.
    /// </summary>
    public Func<IReadOnlyList<TableTransactionAction>, Task?>? HoldTransaction { get; set; }

    /// <summary>
    /// A hook invoked after a transaction commits, given its actions. When it
    /// returns <see langword="true"/> the same transaction is submitted again
    /// and the caller observes the resend's outcome instead of the commit's.
    /// Models the SDK retry pipeline resending a transaction whose first
    /// attempt committed server-side but whose response was lost: the resend
    /// collides with the rows the first attempt wrote.
    /// </summary>
    public Func<IReadOnlyList<TableTransactionAction>, bool>? ResendAfterCommit { get; set; }

    /// <summary>
    /// A hook invoked after a transaction commits, given its actions. A non-null
    /// exception it returns is thrown to the caller in place of the response:
    /// models a transaction the service applied whose caller saw a fault, such as a
    /// <c>500 OperationTimedOut</c> (issue #6118).
    /// </summary>
    public Func<IReadOnlyList<TableTransactionAction>, Exception?>? FaultAfterCommit { get; set; }

    /// <summary>
    /// A hook invoked before every point read, given the partition and row key.
    /// Throwing from it fails that read alone.
    /// </summary>
    public Action<string, string>? BeforeGet { get; set; }

    /// <summary>
    /// A hook invoked before every single-entity upsert, given the entity
    /// about to be written. Throwing from it fails that write alone, which is
    /// how a phase-0 candidate-row failure is modelled without disturbing the
    /// phase-1 transaction running beside it.
    /// </summary>
    public Action<AzureTableWalEntity>? BeforeUpsert { get; set; }

    /// <summary>
    /// A hook invoked before every query is served, given the OData filter.
    /// Throwing from it fails that query, which is how a read-side transport
    /// fault is injected at one specific scan.
    /// </summary>
    public Action<string>? BeforeQuery { get; set; }

    /// <summary>Total live row count.</summary>
    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _rows.Count;
            }
        }
    }

    /// <summary>Snapshot of every live row, in Azure's (PartitionKey, RowKey) order.</summary>
    public IReadOnlyList<AzureTableWalEntity> Snapshot()
    {
        lock (_gate)
        {
            return _rows.Values.Select(Clone).ToList();
        }
    }

    /// <summary>Snapshot of one partition's live rows, in RowKey order.</summary>
    public IReadOnlyList<AzureTableWalEntity> Partition(string partitionKey)
    {
        lock (_gate)
        {
            return _rows
                .Where(kv => string.Equals(kv.Key.PartitionKey, partitionKey, StringComparison.Ordinal))
                .Select(kv => Clone(kv.Value))
                .ToList();
        }
    }

    /// <summary>Directly seeds a row, bypassing the client surface.</summary>
    public void Seed(AzureTableWalEntity entity)
    {
        lock (_gate)
        {
            Upsert(entity);
        }
    }

    /// <summary>
    /// Builds a <see cref="TableServiceClient"/> substitute whose
    /// <c>GetTableClient</c> returns a <see cref="TableClient"/> substitute
    /// projecting this store. Assign the result to
    /// <c>AzureTableWalStorageOptions.ServiceClient</c>.
    /// </summary>
    public TableServiceClient BuildServiceClient()
    {
        var tableClient = BuildTableClient();
        var serviceClient = Substitute.For<TableServiceClient>();
        serviceClient.GetTableClient(Arg.Any<string>()).Returns(tableClient);
        return serviceClient;
    }

    /// <summary>Builds a <see cref="TableClient"/> substitute projecting this store.</summary>
    public TableClient BuildTableClient()
    {
        var client = Substitute.For<TableClient>();

        client.CreateIfNotExistsAsync(Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                lock (_gate)
                {
                    CreateIfNotExistsCalls++;
                }

                return Task.FromResult(Response.FromValue(
                    TableModelFactory.TableItem("wal"),
                    (Response)new FakeResponse(204)));
            });

        client.QueryAsync<AzureTableWalEntity>(
                Arg.Any<string>(),
                Arg.Any<int?>(),
                Arg.Any<IEnumerable<string>>(),
                Arg.Any<CancellationToken>())
            .Returns(call => Query(
                call.ArgAt<string>(0),
                call.ArgAt<int?>(1),
                call.ArgAt<IEnumerable<string>?>(2)));

        client.SubmitTransactionAsync(
                Arg.Any<IEnumerable<TableTransactionAction>>(),
                Arg.Any<CancellationToken>())
            .Returns(call => SubmitHeldTransaction(call.ArgAt<IEnumerable<TableTransactionAction>>(0)));

        client.GetEntityAsync<AzureTableWalEntity>(
                Arg.Any<string>(),
                Arg.Any<string>(),
                Arg.Any<IEnumerable<string>>(),
                Arg.Any<CancellationToken>())
            .Returns(call => GetEntity(call.ArgAt<string>(0), call.ArgAt<string>(1)));

        client.UpsertEntityAsync(
                Arg.Any<AzureTableWalEntity>(),
                Arg.Any<TableUpdateMode>(),
                Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                var entity = call.ArgAt<AzureTableWalEntity>(0);
                BeforeUpsert?.Invoke(entity);
                lock (_gate)
                {
                    Upsert(entity);
                }

                return Task.FromResult<Response>(new FakeResponse(204));
            });

        // The trim watermark row is written with these two.
        client.AddEntityAsync(Arg.Any<AzureTableWalEntity>(), Arg.Any<CancellationToken>())
            .Returns(call => AddOrUpdate(call.ArgAt<AzureTableWalEntity>(0), expected: null));
        client.UpdateEntityAsync(
                Arg.Any<AzureTableWalEntity>(),
                Arg.Any<ETag>(),
                Arg.Any<TableUpdateMode>(),
                Arg.Any<CancellationToken>())
            .Returns(call => AddOrUpdate(call.ArgAt<AzureTableWalEntity>(0), call.ArgAt<ETag>(1)));

        client.DeleteEntityAsync(
                Arg.Any<string>(),
                Arg.Any<string>(),
                Arg.Any<ETag>(),
                Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                lock (_gate)
                {
                    _rows.Remove((call.ArgAt<string>(0), call.ArgAt<string>(1)));
                }

                // Azure Tables treats a delete of an absent row as a success
                // when the caller supplies ETag.All, which is the only form
                // the provider uses.
                return Task.FromResult<Response>(new FakeResponse(204));
            });

        return client;
    }

    private Task<Response> AddOrUpdate(AzureTableWalEntity entity, ETag? expected)
    {
        lock (_gate)
        {
            var found = _rows.TryGetValue((entity.PartitionKey, entity.RowKey), out var current);
            if (expected is null && found)
            {
                throw new RequestFailedException(409, "EntityAlreadyExists", "EntityAlreadyExists", innerException: null);
            }

            if (expected is { } eTag && (!found || eTag != current!.ETag))
            {
                throw new RequestFailedException(found ? 412 : 404, "UpdateConditionNotSatisfied", "UpdateConditionNotSatisfied", innerException: null);
            }

            return Task.FromResult<Response>(new FakeResponse(204, Upsert(entity)));
        }
    }

    private Task<Response<AzureTableWalEntity>> GetEntity(string partitionKey, string rowKey)
    {
        BeforeGet?.Invoke(partitionKey, rowKey);
        lock (_gate)
        {
            if (!_rows.TryGetValue((partitionKey, rowKey), out var found))
            {
                throw new RequestFailedException(404, "ResourceNotFound", "ResourceNotFound", innerException: null);
            }

            return Task.FromResult(Response.FromValue(Clone(found), (Response)new FakeResponse(200)));
        }
    }

    private Task<Response<IReadOnlyList<Response>>> SubmitHeldTransaction(IEnumerable<TableTransactionAction> actions)
    {
        var materialised = actions as IReadOnlyList<TableTransactionAction> ?? actions.ToList();
        return HoldTransaction?.Invoke(materialised) is { } held ? AfterAsync(held) : SubmitTransaction(materialised);

        async Task<Response<IReadOnlyList<Response>>> AfterAsync(Task release)
        {
            await release;
            return await SubmitTransaction(materialised);
        }
    }

    private Task<Response<IReadOnlyList<Response>>> SubmitTransaction(IEnumerable<TableTransactionAction> actions)
    {
        var materialised = actions as IReadOnlyList<TableTransactionAction> ?? actions.ToList();
        BeforeTransaction?.Invoke(materialised);

        // Azure returns each insert or update sub-response with the row's new ETag, which
        // the provider's commit fence conditions its next TAIL write on (issue #5810); a
        // delete's sub-response carries none. Without them every commit looked like an
        // unverified replay, and the fence refused a pipelined commit claimed before it
        // landed (issue #5861).
        var eTags = new ETag?[materialised.Count];
        lock (_gate)
        {
            // Azure Tables applies a transaction atomically, so validate the
            // whole action list before mutating anything. A conflict must
            // leave the store exactly as it was.
            foreach (var action in materialised)
            {
                var entity = (AzureTableWalEntity)action.Entity;
                if (action.ActionType is TableTransactionActionType.UpdateReplace or TableTransactionActionType.UpdateMerge
                    && action.ETag != default)
                {
                    // An update is conditional, as on Azure: the row must exist and, unless the
                    // caller passed ETag.All, still carry the ETag the caller read. This is what
                    // makes the provider's commit fence refuse a stale TAIL (issue #5810). An
                    // update with default(ETag) is not conditional: the SDK then sends no
                    // If-Match header, which the service treats as an insert-or-replace, so it
                    // falls through to the upsert below.
                    if (!_rows.TryGetValue((entity.PartitionKey, entity.RowKey), out var current))
                    {
                        throw new RequestFailedException(404, "ResourceNotFound", "ResourceNotFound", innerException: null);
                    }

                    if (action.ETag != ETag.All && action.ETag != current.ETag)
                    {
                        throw new RequestFailedException(412, "UpdateConditionNotSatisfied", "UpdateConditionNotSatisfied", innerException: null);
                    }

                    continue;
                }

                if (action.ActionType != TableTransactionActionType.Add)
                {
                    continue;
                }

                if (_rows.ContainsKey((entity.PartitionKey, entity.RowKey))
                    || ForceConflictPartitions.Contains(entity.PartitionKey))
                {
                    throw new RequestFailedException(
                        409, "EntityAlreadyExists", "EntityAlreadyExists", innerException: null);
                }
            }

            for (var i = 0; i < materialised.Count; i++)
            {
                var entity = (AzureTableWalEntity)materialised[i].Entity;
                if (materialised[i].ActionType == TableTransactionActionType.Delete)
                {
                    _rows.Remove((entity.PartitionKey, entity.RowKey));
                }
                else
                {
                    eTags[i] = Upsert(entity);
                }
            }

            CommittedTransactions++;
        }

        if (ResendAfterCommit?.Invoke(materialised) == true)
        {
            return SubmitTransaction(materialised);
        }

        if (FaultAfterCommit?.Invoke(materialised) is { } fault)
        {
            return Task.FromException<Response<IReadOnlyList<Response>>>(fault);
        }

        IReadOnlyList<Response> perAction = eTags.Select(eTag => (Response)new FakeResponse(204, eTag)).ToList();
        return Task.FromResult(Response.FromValue(perAction, (Response)new FakeResponse(202)));
    }

    private ETag Upsert(AzureTableWalEntity entity)
    {
        var stored = Clone(entity);
        stored.ETag = NextETag();
        stored.Timestamp = DateTimeOffset.UnixEpoch;
        _rows[(stored.PartitionKey, stored.RowKey)] = stored;
        return stored.ETag;
    }

    private ETag NextETag() =>
        new(string.Create(CultureInfo.InvariantCulture, $"W/\"{++_eTagCounter}\""));

    private AsyncPageable<AzureTableWalEntity> Query(string filter, int? maxPerPage, IEnumerable<string>? select)
    {
        BeforeQuery?.Invoke(filter);

        List<AzureTableWalEntity> matches;
        var predicate = WalTableFilter.Parse(filter);
        var projection = select?.ToArray();

        lock (_gate)
        {
            Queries++;
            matches = _rows.Values
                .Where(predicate)
                .Select(row => projection is null || projection.Length == 0 ? Clone(row) : Project(row, projection))
                .ToList();
        }

        // maxPerPage of null means "let the service choose"; the provider only
        // relies on the page boundary for its Top(1) probes, so one page is a
        // faithful default.
        var pageSize = maxPerPage is > 0 ? maxPerPage.Value : Math.Max(matches.Count, 1);
        return new ListAsyncPageable(matches, pageSize, this);
    }

    /// <summary>
    /// Simulated service time per query, spent before its first page is
    /// returned. Zero (the default) adds none.
    /// </summary>
    public TimeSpan QueryLatency { get; set; }

    /// <summary>
    /// When set, the simulated service time of each query, overriding
    /// <see cref="QueryLatency"/>. Lets a fixture make queries finish out of the
    /// order they were issued.
    /// </summary>
    public Func<TimeSpan>? QueryLatencySource { get; set; }

    private int _queriesInService;

    /// <summary>
    /// Queries currently inside their <see cref="QueryLatency"/>.
    /// </summary>
    public int QueriesInService => Volatile.Read(ref _queriesInService);

    /// <summary>
    /// Removes one row directly, bypassing the client surface. Models a row a
    /// manifest extent claims but the table does not hold.
    /// </summary>
    public bool Remove(string partitionKey, string rowKey)
    {
        lock (_gate)
        {
            return _rows.Remove((partitionKey, rowKey));
        }
    }

    /// <summary>
    /// The most queries that were inside their <see cref="QueryLatency"/> at
    /// the same moment.
    /// </summary>
    public int MaxConcurrentQueries { get; private set; }

    private async Task ServeLatencyAsync()
    {
        TimeSpan latency;
        lock (_gate)
        {
            latency = QueryLatencySource?.Invoke() ?? QueryLatency;
        }

        if (latency <= TimeSpan.Zero)
            return;

        var inService = Interlocked.Increment(ref _queriesInService);
        lock (_gate)
        {
            MaxConcurrentQueries = Math.Max(MaxConcurrentQueries, inService);
        }

        try
        {
            await Task.Delay(latency);
        }
        finally
        {
            Interlocked.Decrement(ref _queriesInService);
        }
    }

    /// <summary>
    /// Reproduces Azure's <c>$select</c>: columns outside the projection come
    /// back at their CLR default. The provider's three projecting call sites
    /// read only the columns they asked for, so a fake that returned whole
    /// rows would hide a future regression that reads an unselected column.
    /// </summary>
    private static AzureTableWalEntity Project(AzureTableWalEntity row, string[] select)
    {
        var projected = new AzureTableWalEntity();
        foreach (var column in select)
        {
            switch (column)
            {
                case nameof(AzureTableWalEntity.PartitionKey):
                    projected.PartitionKey = row.PartitionKey;
                    break;
                case nameof(AzureTableWalEntity.RowKey):
                    projected.RowKey = row.RowKey;
                    break;
                case nameof(AzureTableWalEntity.Offset):
                    projected.Offset = row.Offset;
                    break;
                case nameof(AzureTableWalEntity.Payload):
                    projected.Payload = row.Payload;
                    break;
                case nameof(AzureTableWalEntity.PayloadBytes):
                    projected.PayloadBytes = row.PayloadBytes;
                    break;
                case nameof(AzureTableWalEntity.Compression):
                    projected.Compression = row.Compression;
                    break;
                case nameof(AzureTableWalEntity.BatchHash):
                    projected.BatchHash = row.BatchHash;
                    break;
                case nameof(AzureTableWalEntity.BatchEntryCount):
                    projected.BatchEntryCount = row.BatchEntryCount;
                    break;
                default:
                    throw new InvalidOperationException($"Unsupported projection column '{column}'.");
            }
        }

        projected.ETag = row.ETag;
        projected.Timestamp = row.Timestamp;
        return projected;
    }

    private static AzureTableWalEntity Clone(AzureTableWalEntity source) => new()
    {
        PartitionKey = source.PartitionKey,
        RowKey = source.RowKey,
        Timestamp = source.Timestamp,
        ETag = source.ETag,
        Offset = source.Offset,
        Payload = source.Payload is null ? null : (byte[])source.Payload.Clone(),
        PayloadBytes = source.PayloadBytes,
        Compression = source.Compression,
        BatchHash = source.BatchHash is null ? null : (byte[])source.BatchHash.Clone(),
        BatchEntryCount = source.BatchEntryCount,
        CommitNonce = source.CommitNonce,
    };

    private sealed class RowKeyComparer : IComparer<(string PartitionKey, string RowKey)>
    {
        public static readonly RowKeyComparer Instance = new();

        public int Compare((string PartitionKey, string RowKey) x, (string PartitionKey, string RowKey) y)
        {
            var byPartition = string.CompareOrdinal(x.PartitionKey, y.PartitionKey);
            return byPartition != 0 ? byPartition : string.CompareOrdinal(x.RowKey, y.RowKey);
        }
    }

    private sealed class FakeResponse(int status, ETag? eTag = null) : Response
    {
        public override int Status { get; } = status;

        public override string ReasonPhrase => string.Empty;

        public override Stream? ContentStream { get; set; }

        public override string ClientRequestId { get; set; } = string.Empty;

        public override void Dispose()
        {
        }

        protected override bool ContainsHeader(string name) => eTag is not null && IsETag(name);

        protected override IEnumerable<HttpHeader> EnumerateHeaders() =>
            eTag is { } value ? [new HttpHeader(HttpHeader.Names.ETag, value.ToString())] : [];

        protected override bool TryGetHeader(string name, out string value)
        {
            if (eTag is { } held && IsETag(name))
            {
                value = held.ToString();
                return true;
            }

            value = string.Empty;
            return false;
        }

        private static bool IsETag(string name) => string.Equals(name, HttpHeader.Names.ETag, StringComparison.OrdinalIgnoreCase);

        protected override bool TryGetHeaderValues(string name, out IEnumerable<string> values)
        {
            if (TryGetHeader(name, out var value))
            {
                values = [value];
                return true;
            }

            values = Array.Empty<string>();
            return false;
        }
    }

    private sealed class ListAsyncPageable(List<AzureTableWalEntity> items, int pageSize, InMemoryWalTable owner)
        : AsyncPageable<AzureTableWalEntity>
    {
        public override async IAsyncEnumerable<Page<AzureTableWalEntity>> AsPages(
            string? continuationToken = null,
            int? pageSizeHint = null)
        {
            await Task.Yield();
            await owner.ServeLatencyAsync();
            var effective = pageSizeHint is > 0 ? pageSizeHint.Value : pageSize;
            if (items.Count == 0)
            {
                yield return Page<AzureTableWalEntity>.FromValues(
                    Array.Empty<AzureTableWalEntity>(), null, new FakeResponse(200));
                yield break;
            }

            for (var i = 0; i < items.Count; i += effective)
            {
                var slice = items.GetRange(i, Math.Min(effective, items.Count - i));
                var more = i + effective < items.Count;
                Interlocked.Add(
                    ref owner._manifestRowsReturned,
                    slice.Count(row => row.RowKey?.StartsWith(AzureTableWalStorageProvider.ManifestRowKeyPrefix, StringComparison.Ordinal) == true));
                Interlocked.Add(
                    ref owner._manifestPayloadBytesReturned,
                    slice.Sum(row => row.RowKey?.StartsWith(AzureTableWalStorageProvider.ManifestRowKeyPrefix, StringComparison.Ordinal) == true
                        ? row.Payload?.LongLength ?? 0L
                        : 0L));
                yield return Page<AzureTableWalEntity>.FromValues(
                    slice,
                    more ? (i + effective).ToString(CultureInfo.InvariantCulture) : null,
                    new FakeResponse(200));
            }
        }
    }
}
