using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Orleans.Lattice.Api.Data;
using Orleans.Lattice.Api.Operations;
using Orleans.Lattice.Api.TreeAdmin;

namespace Orleans.Lattice.Explorer.UI.Areas.Data;

/// <summary>
/// One import of a file into a tree (issue #5365), streamed at every hop: the file is read a
/// buffer at a time, parsed a line at a time into a bounded channel, and drained from that
/// channel into the streaming facade member for the mode -
/// <see cref="ILatticeTreeAdmin.BulkLoadStreamAsync"/> to seed an empty tree, or
/// <see cref="ILatticeDataApi.SetManyStreamAsync"/> to write into any tree. Memory is
/// bounded by the channel and the facade's batch, never by the file.
/// </summary>
/// <remarks>
/// <para>
/// <b>Seed.</b> A pre-flight pass reads the whole file first and refuses it, with the line,
/// on the first line that does not parse or whose key does not sort after the one before;
/// nothing is written unless the whole file is valid. The load pass then reads it again.
/// </para>
/// <para>
/// <b>Upsert.</b> A line that does not parse, and an entry the cluster refuses, is counted
/// and recorded in <see cref="Rejections"/> with its line, and the import reads on. When the
/// stream faults because the cluster did not answer in time (issue #6472), the import
/// re-opens the file and resumes after the last batch the cluster acknowledged, up to
/// <see cref="UpsertAttempts"/> streams in all. An upsert is last-writer-wins, so re-sending
/// the batch that was in flight is harmless; a refusal or unreadable line is listed once.
/// </para>
/// <para>
/// <b>Upload.</b> The file is opened once and copied to a temporary spool as fast as the browser
/// sends it (<see cref="DataImportSpool"/>, issue #6765); every pass reads the spool. A Blazor
/// upload chunk holds the circuit until the server takes it, so an upload read at the cluster's
/// pace would leave the page - and its Stop button - unresponsive while the cluster stalls.
/// </para>
/// <para>
/// <b>Stop.</b> <see cref="Stop"/> ends the import gracefully: no entry is read after it, a
/// pending retry is abandoned at once, the batch or chunk already in flight has
/// <see cref="StopGrace"/> to complete, and the counts report exactly what the cluster
/// acknowledged. A write the cluster has not answered by then is abandoned, so a stop always
/// ends the import promptly (issue #6650). An abandoned write was still sent, so the cluster may
/// yet apply some or all of it: <see cref="WriteOutcomeUnknown"/> reports that the tree may hold
/// more than the counts say (issue #6673). Cancelling the token passed to
/// <see cref="RunAsync"/> - the circuit ending - abandons the import instead, recorded as
/// <see cref="DataImportPhase.Cancelled"/>.
/// </para>
/// </remarks>
internal sealed class DataImportRun : IDisposable
{
    /// <summary>How many parsed entries may wait between the reader and the writer.</summary>
    internal const int DefaultChannelCapacity = 1024;

    /// <summary>The entries per chunk a seed streams.</summary>
    internal const int SeedChunkSize = 1_000;

    /// <summary>The entries per batch an upsert streams.</summary>
    internal const int UpsertBatchSize = 256;

    /// <summary>How many streams an upsert opens, in all, when the cluster does not answer in time.</summary>
    internal const int UpsertAttempts = 3;

    private readonly string _treeId;
    private readonly DataImportSettings _settings;
    private readonly Func<Stream> _openFile;
    private readonly ILatticeDataApi? _data;
    private readonly ILatticeTreeAdmin? _admin;
    private readonly int _channelCapacity;
    private readonly int _maxLineBytes;
    private readonly Stopwatch _clock = new();
    private DataImportSpool? _spool;
    private DataImportCountingStream? _file;
    private DataImportReader? _reader;
    private long _committed;
    private long _yielded;
    private long _checked;
    private int _phase;
    private volatile bool _stopRequested;
    private CancellationTokenSource? _reading;

    // Cancelled the moment a stop is asked for: a retry waiting to re-open a stream gives up.
    private readonly CancellationTokenSource _stopNow = new();

    // Cancelled StopGrace after a stop is asked for: a write still unanswered is abandoned.
    private readonly CancellationTokenSource _stopGrace = new();
    private volatile bool _writeOutcomeUnknown;
    private string? _failure;
    private string? _note;
    private long? _treeKeys;

    // Readable entries of an upsert whose batch the cluster answered, across every stream:
    // a resumed stream skips exactly these.
    private long _upsertAcknowledged;

    // The last line whose format refusal is listed, so a resumed read does not list it twice.
    // Only the producer touches it, and one producer runs at a time.
    private long _formatRefusedThroughLine;

    // One idempotency key for the whole seed, so every resume of its stream continues the
    // same bulk-load session rather than beginning a new one on a tree it already wrote.
    private readonly string _seedOperationId = Guid.NewGuid().ToString("N");

    /// <summary>Prepares an import.</summary>
    /// <param name="treeId">The tree to write, as the facades name it under the caller's tenant.</param>
    /// <param name="settings">What to read and how; must be valid.</param>
    /// <param name="openFile">Opens the file from its start; called once per pass.</param>
    /// <param name="fileBytes">The file's size in bytes.</param>
    /// <param name="data">The Data API, for an upsert.</param>
    /// <param name="admin">The tree-administration API, for a seed.</param>
    /// <param name="channelCapacity">How many parsed entries may wait to be written.</param>
    /// <param name="maxLineBytes">The longest line or CSV record to read.</param>
    public DataImportRun(
        string treeId,
        DataImportSettings settings,
        Func<Stream> openFile,
        long fileBytes,
        ILatticeDataApi? data,
        ILatticeTreeAdmin? admin,
        int channelCapacity = DefaultChannelCapacity,
        int maxLineBytes = DataImportReader.DefaultMaxLineBytes)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(openFile);
        ArgumentOutOfRangeException.ThrowIfNegative(fileBytes);
        ArgumentOutOfRangeException.ThrowIfLessThan(channelCapacity, 1);
        if (settings.Mode == DataImportMode.Seed && admin is null)
        {
            throw new ArgumentException("A seed needs the tree-administration API.", nameof(admin));
        }

        if (settings.Mode == DataImportMode.Upsert && data is null)
        {
            throw new ArgumentException("An upsert needs the Data API.", nameof(data));
        }

        _treeId = treeId;
        _settings = settings;
        _openFile = openFile;
        FileBytes = fileBytes;
        _data = data;
        _admin = admin;
        _channelCapacity = channelCapacity;
        _maxLineBytes = maxLineBytes;
    }

    /// <summary>Raised, on the import's own thread, whenever its progress or phase changes.</summary>
    public event Action? Changed;

    /// <summary>The tree the import writes.</summary>
    public string TreeId => _treeId;

    /// <summary>What the import reads and how.</summary>
    public DataImportSettings Settings => _settings;

    /// <summary>Where the import is.</summary>
    public DataImportPhase Phase => (DataImportPhase)Volatile.Read(ref _phase);

    /// <summary>Whether the import has ended.</summary>
    public bool IsFinished => Phase is DataImportPhase.Succeeded or DataImportPhase.Stopped or DataImportPhase.Failed or DataImportPhase.Cancelled;

    /// <summary>The file's size in bytes.</summary>
    public long FileBytes { get; }

    /// <summary>The bytes of the file read by the current pass.</summary>
    public long BytesRead => _file?.BytesRead ?? 0;

    /// <summary>The lines read by the current pass.</summary>
    public long LinesRead => _reader?.LinesRead ?? 0;

    /// <summary>The entries the pre-flight pass found valid (a seed only).</summary>
    public long EntriesChecked => Interlocked.Read(ref _checked);

    /// <summary>The entries written so far, exactly: each is durable.</summary>
    public long EntriesCommitted => Interlocked.Read(ref _committed);

    /// <summary>Every line the import refused.</summary>
    public DataImportRejectionLog Rejections { get; } = new();

    /// <summary>Why the import failed, or <see langword="null"/>.</summary>
    public string? Failure => Volatile.Read(ref _failure);

    /// <summary>A caveat about a finished import, such as an export file with no trailer, or <see langword="null"/>.</summary>
    public string? Note => Volatile.Read(ref _note);

    /// <summary>The tree's live key count a seed's commit reported, or <see langword="null"/>.</summary>
    public long? TreeKeys => _treeKeys;

    /// <summary>How long the import has run.</summary>
    public TimeSpan Elapsed => _clock.Elapsed;

    /// <summary>Entries written per second, over the run so far.</summary>
    public double EntriesPerSecond => _clock.Elapsed.TotalSeconds is > 0.5 and var seconds ? EntriesCommitted / seconds : 0;

    /// <summary>Whether <see cref="Stop"/> has been asked for.</summary>
    public bool StopRequested => _stopRequested;

    /// <summary>
    /// Whether the stop abandoned a write the cluster had not answered within
    /// <see cref="StopGrace"/>. Such a write was sent, so some or all of it may still reach the
    /// tree: <see cref="EntriesCommitted"/> is then a floor, not the tree's contents.
    /// </summary>
    public bool WriteOutcomeUnknown => _writeOutcomeUnknown;

    /// <summary>
    /// How long, after <see cref="Stop"/>, the batch or chunk in flight may take to be answered
    /// before the import abandons it and ends as <see cref="DataImportPhase.Stopped"/>.
    /// </summary>
    internal TimeSpan StopGrace { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Asks the import to stop after the batch or chunk in flight, waiting at most <see cref="StopGrace"/> for it.</summary>
    public void Stop()
    {
        _stopRequested = true;

        // Stop reading the file now rather than once the chunk in flight commits: an unread
        // browser upload times out after a minute and takes the circuit down with it.
        try
        {
            _ = Volatile.Read(ref _reading)?.CancelAsync();
            _ = _stopNow.CancelAsync();
            _stopGrace.CancelAfter(StopGrace);
        }
        catch (ObjectDisposedException)
        {
        }

        Changed?.Invoke();
    }

    /// <summary>Runs the import to its end.</summary>
    /// <param name="cancellationToken">Abandons the import: its circuit ended.</param>
    /// <returns>A task that completes when the import has ended; it never faults.</returns>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.CompareExchange(ref _phase, (int)DataImportPhase.Checking, (int)DataImportPhase.Ready) != (int)DataImportPhase.Ready)
        {
            throw new InvalidOperationException("An import runs once.");
        }

        _clock.Start();
        using var writes = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _stopGrace.Token);
        try
        {
            if (_settings.Mode == DataImportMode.Seed)
            {
                if (!await CheckAsync(cancellationToken).ConfigureAwait(false))
                {
                    return;
                }

                SetPhase(DataImportPhase.Importing);
                await SeedAsync(writes.Token).ConfigureAwait(false);
            }
            else
            {
                SetPhase(DataImportPhase.Importing);
                await UpsertAsync(writes.Token).ConfigureAwait(false);
            }

            if (_settings.Format == DataImportFormat.LatticeExport && _reader is { } reader)
            {
                Volatile.Write(ref _note, !reader.TrailerSeen
                    ? "The file has no trailer line, so the export it came from may have been cut short."
                    : !reader.TrailerComplete ? "The file's trailer says the export it came from was not complete." : null);
            }

            SetPhase(_stopRequested ? DataImportPhase.Stopped : DataImportPhase.Succeeded);
        }
        catch (Exception) when (cancellationToken.IsCancellationRequested)
        {
            SetPhase(DataImportPhase.Cancelled);
        }
        catch (Exception exception) when (_stopRequested && (exception is OperationCanceledException || _stopGrace.IsCancellationRequested))
        {
            // The stop abandoned a pending retry, or a write the cluster did not answer within
            // StopGrace: what was acknowledged before it is exactly what the counts report. An
            // abandoned write was already sent, so the cluster may still apply it (#6673).
            _writeOutcomeUnknown = _stopGrace.IsCancellationRequested;
            SetPhase(DataImportPhase.Stopped);
        }
        catch (Exception exception)
        {
            Fail(Describe(exception));
        }
        finally
        {
            _clock.Stop();
            // Nothing reads the upload after this: release its spooled copy (#6765).
            _spool?.Dispose();
            Changed?.Invoke();
        }
    }

    /// <summary>The import as an operation status, for <c>LtOperationProgress</c>.</summary>
    /// <returns>The status.</returns>
    public LatticeOperationStatus ToStatus()
    {
        var phase = Phase;
        return new LatticeOperationStatus
        {
            OperationId = "import",
            Kind = "data.import",
            Scope = new LatticeOperationScope { TenantId = string.Empty, TreeIds = [_treeId] },
            State = phase switch
            {
                DataImportPhase.Ready => LatticeOperationState.Queued,
                DataImportPhase.Checking or DataImportPhase.Importing => LatticeOperationState.Running,
                DataImportPhase.Succeeded => LatticeOperationState.Succeeded,
                DataImportPhase.Failed => LatticeOperationState.Failed,
                _ => LatticeOperationState.Cancelled,
            },
            Phase = phase == DataImportPhase.Checking ? "Checking" : "Importing",
            PhaseIndex = _settings.Mode == DataImportMode.Seed ? (phase == DataImportPhase.Checking ? 0 : 1) : null,
            PhaseCount = _settings.Mode == DataImportMode.Seed ? 2 : null,
            CompletedUnits = BytesRead,
            TotalUnits = FileBytes > 0 ? FileBytes : null,
            UnitName = "bytes",
            FailureReason = Failure,
            CancelRequested = _stopRequested,
        };
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _file?.Dispose();
        _spool?.Dispose();
        Rejections.Dispose();
    }

    /// <summary>A plain sentence for a fault that ended an import.</summary>
    /// <param name="exception">The fault.</param>
    internal string Describe(Exception exception) => exception switch
    {
        DataImportFileException file => file.Message,
        BulkLoadOrderException order => $"The key \"{order.OffendingKey}\" does not sort after \"{order.PrecedingKey}\". A seed needs strictly ascending keys.",
        TreeNotEmptyException => "The tree is not empty, so it cannot be seeded. Import with Upsert to add to a tree that holds keys.",
        InvalidOperationException when _settings.Mode == DataImportMode.Seed =>
            "The cluster refused to seed the tree. A seed needs an empty tree; import with Upsert to add to one that holds keys.",
        LatticeQuotaExceededException or InvalidOperationException => "The cluster refused more writes: the tree, or its tenant, reached a limit.",
        _ when _settings.Mode == DataImportMode.Seed && EntriesCommitted > 0 =>
            DataErrors.Describe(exception, "finish seeding this tree").Replace(" Try again.", string.Empty, StringComparison.Ordinal)
            + " Part of the file was written, so the tree is no longer empty and cannot be seeded again. Import the same file with Upsert to write the rest.",
        _ => DataErrors.Describe(exception, _settings.Mode == DataImportMode.Seed ? "seed this tree" : "write to this tree"),
    };

    private async Task<bool> CheckAsync(CancellationToken cancellationToken)
    {
        var (file, reader) = Open();
        string? previousKey = null;
        long previousLine = 0;
        await using (file.ConfigureAwait(false))
        {
            await foreach (var record in reader.ReadAsync(file, cancellationToken).ConfigureAwait(false))
            {
                if (_stopRequested)
                {
                    SetPhase(DataImportPhase.Stopped);
                    return false;
                }

                if (record.Error is { } error)
                {
                    Fail(Invariant($"Line {record.Line:N0}: {error} A seed writes nothing unless every line is valid, and nothing was written."));
                    return false;
                }

                var key = record.Entry!.Key;
                if (previousKey is not null && string.CompareOrdinal(key, previousKey) <= 0)
                {
                    Fail(Invariant($"Line {record.Line:N0}: the key \"{key}\" does not sort after \"{previousKey}\" on line {previousLine:N0}. A seed needs strictly ascending keys, so nothing was written."));
                    return false;
                }

                previousKey = key;
                previousLine = record.Line;
                if (Interlocked.Increment(ref _checked) % 4096 == 0)
                {
                    Changed?.Invoke();
                }
            }
        }

        if (EntriesChecked == 0)
        {
            Fail("The file holds no entries, so nothing was written.");
            return false;
        }

        return true;
    }

    private async Task SeedAsync(CancellationToken cancellationToken)
    {
        var (file, reader) = Open();
        await using (file.ConfigureAwait(false))
        {
            var channel = NewChannel();
            using var reading = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var producer = ProduceAsync(file, reader, channel.Writer, lines: null, seed: true, Track(reading));
            var progress = new Sink<TreeBulkLoadChunkAck>(ack =>
            {
                // Every chunk but the last is full, so the entries through an acknowledged
                // chunk are exact even when an acknowledgement is re-sent after a resume.
                var through = Math.Min((ack.ChunkIndex + 1) * SeedChunkSize, Interlocked.Read(ref _yielded));
                InterlockedMax(ref _committed, through);
                Changed?.Invoke();
            });

            try
            {
                var result = await WithinStopGrace(_admin!.BulkLoadStreamAsync(
                    _treeId,
                    _seedOperationId,
                    UntilStopped(channel.Reader, cancellationToken),
                    progress,
                    new TreeBulkLoadStreamOptions { ChunkSize = SeedChunkSize },
                    cancellationToken)).ConfigureAwait(false);

                // The commit answered, so every entry handed to the load is durable.
                _treeKeys = result.TotalLiveKeys;
                Interlocked.Exchange(ref _committed, Interlocked.Read(ref _yielded));
            }
            finally
            {
                await DrainAsync(channel, producer, reading).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// The pause before the second stream of an upsert; each later stream waits twice as long.
    /// </summary>
    internal TimeSpan UpsertRetryDelay { get; init; } = TimeSpan.FromSeconds(1);

    private async Task UpsertAsync(CancellationToken cancellationToken)
    {
        var delay = UpsertRetryDelay;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await UpsertStreamAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception exception) when (
                attempt < UpsertAttempts
                && DataErrors.IsTransient(exception)
                && !_stopRequested
                && !cancellationToken.IsCancellationRequested)
            {
                // The cluster did not answer in time, or shed the call under storage
                // back-pressure (a restore or resize can hold a shard briefly): open a
                // fresh stream after the last acknowledged batch.
                // A stop abandons the pause at once rather than opening another stream.
                using var pause = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _stopNow.Token);
                await Task.Delay(delay, pause.Token).ConfigureAwait(false);
                delay += delay;
            }
        }
    }

    private async Task UpsertStreamAsync(CancellationToken cancellationToken)
    {
        var (file, reader) = Open();
        await using (file.ConfigureAwait(false))
        {
            var channel = NewChannel();
            using var reading = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var lines = new ConcurrentQueue<(long Ordinal, long Line)>();
            var producer = ProduceAsync(file, reader, channel.Writer, lines, seed: false, Track(reading), skip: Interlocked.Read(ref _upsertAcknowledged));
            var progress = new Sink<DataSetManyStreamBatch>(batch =>
            {
                var end = batch.FirstOrdinal + batch.EntryCount;
                Dictionary<long, long>? lineOf = batch.Rejections.Count > 0 ? new(batch.Rejections.Count) : null;
                while (lines.TryPeek(out var head) && head.Ordinal < end)
                {
                    lines.TryDequeue(out head);
                    lineOf?.TryAdd(head.Ordinal, head.Line);
                }

                foreach (var refused in batch.Rejections)
                {
                    long? line = lineOf!.TryGetValue(refused.Ordinal, out var known) ? known : null;
                    Rejections.Add(new DataImportRejection(line, refused.Key, refused.Code, refused.Reason));
                }

                Interlocked.Add(ref _upsertAcknowledged, batch.EntryCount);
                Interlocked.Add(ref _committed, batch.CommittedCount);
                Changed?.Invoke();
            });

            try
            {
                await WithinStopGrace(_data!.SetManyStreamAsync(
                    _treeId,
                    UntilStopped(channel.Reader, cancellationToken),
                    progress,
                    new DataSetManyStreamOptions { BatchSize = UpsertBatchSize },
                    cancellationToken)).ConfigureAwait(false);
            }
            finally
            {
                await DrainAsync(channel, producer, reading).ConfigureAwait(false);
            }
        }
    }

    private Task ProduceAsync(
        Stream file,
        DataImportReader reader,
        ChannelWriter<DataEntry> writer,
        ConcurrentQueue<(long Ordinal, long Line)>? lines,
        bool seed,
        CancellationToken cancellationToken,
        long skip = 0) => Task.Run(async () =>
    {
        try
        {
            long ordinal = 0;
            long skipped = 0;
            await foreach (var record in reader.ReadAsync(file, cancellationToken).ConfigureAwait(false))
            {
                if (_stopRequested)
                {
                    break;
                }

                if (record.Error is { } error)
                {
                    if (seed)
                    {
                        throw new DataImportFileException(record.Line, Invariant(
                            $"Line {record.Line:N0}: {error} The file changed after it was checked, so the seed stopped there."));
                    }

                    if (record.Line > _formatRefusedThroughLine)
                    {
                        _formatRefusedThroughLine = record.Line;
                        Rejections.Add(new DataImportRejection(record.Line, null, DataImportRejection.FormatCode, error));
                        Changed?.Invoke();
                    }

                    continue;
                }

                if (skipped < skip)
                {
                    // A resumed upsert: the cluster already answered for this entry.
                    skipped++;
                    continue;
                }

                lines?.Enqueue((ordinal++, record.Line));
                await writer.WriteAsync(record.Entry!, cancellationToken).ConfigureAwait(false);
            }

            writer.TryComplete();
        }
        catch (Exception) when (_stopRequested)
        {
            // Stop cancelled the read: the entries already handed over are still written.
            writer.TryComplete();
        }
        catch (Exception exception)
        {
            writer.TryComplete(exception);
        }
        finally
        {
            // Nothing reads the file after this, so release it; an upload let go of before its
            // end is read out in the background (DataImportUploadStream, #6671).
            await file.DisposeAsync().ConfigureAwait(false);
        }
    }, CancellationToken.None);

    /// <summary>
    /// The channel's entries until <see cref="Stop"/> is asked for: the writer then receives
    /// nothing more, so it finishes the batch or chunk it holds and reports exactly that.
    /// </summary>
    private async IAsyncEnumerable<DataEntry> UntilStopped(ChannelReader<DataEntry> reader, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        while (await reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
        {
            while (!_stopRequested && reader.TryRead(out var entry))
            {
                Interlocked.Increment(ref _yielded);
                yield return entry;
            }

            if (_stopRequested)
            {
                yield break;
            }
        }
    }

    private async Task DrainAsync(Channel<DataEntry> channel, Task producer, CancellationTokenSource reading)
    {
        // The writer has finished with the channel: stop the reader, and empty the channel so
        // a reader waiting for room wakes to the cancellation.
        Interlocked.CompareExchange(ref _reading, null, reading);
        await reading.CancelAsync().ConfigureAwait(false);
        channel.Writer.TryComplete();
        while (channel.Reader.TryRead(out _))
        {
        }

        await WithinStopGrace(producer).ConfigureAwait(false);
    }

    /// <summary>
    /// <paramref name="task"/>, abandoned once a stop's <see cref="StopGrace"/> runs out (#6723).
    /// A transport that does not honour cancellation - a gRPC request-stream write stalled by
    /// flow control against a distressed silo, say - would otherwise hold the import open
    /// after a stop, leaving the upload unread until the framework ends the circuit.
    /// </summary>
    private Task WithinStopGrace(Task task)
    {
        if (task.IsCompleted)
        {
            return task;
        }

        ObserveIfAbandoned(task);
        return task.WaitAsync(_stopGrace.Token);
    }

    /// <inheritdoc cref="WithinStopGrace(Task)"/>
    private Task<T> WithinStopGrace<T>(Task<T> task)
    {
        if (task.IsCompleted)
        {
            return task;
        }

        ObserveIfAbandoned(task);
        return task.WaitAsync(_stopGrace.Token);
    }

    // An abandoned task may fault later; observe it so the fault is not reported as unobserved.
    private static void ObserveIfAbandoned(Task task) => task.ContinueWith(
        static t => _ = t.Exception,
        CancellationToken.None,
        TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
        TaskScheduler.Default);

    /// <summary>Makes <paramref name="reading"/> the one <see cref="Stop"/> cancels.</summary>
    private CancellationToken Track(CancellationTokenSource reading)
    {
        Volatile.Write(ref _reading, reading);
        if (_stopRequested)
        {
            reading.Cancel();
        }

        return reading.Token;
    }

    private Channel<DataEntry> NewChannel() => Channel.CreateBounded<DataEntry>(new BoundedChannelOptions(_channelCapacity)
    {
        SingleReader = true,
        SingleWriter = true,
        FullMode = BoundedChannelFullMode.Wait,
    });

    private (DataImportCountingStream File, DataImportReader Reader) Open()
    {
        _file?.Dispose();
        // The upload is opened once and spooled at the browser's pace, so a stalled cluster never
        // holds the circuit's upload chunk (#6765); every pass reads the spool. The upload is
        // wrapped so one released before its end is still read out (#6671).
        _spool ??= new DataImportSpool(new DataImportUploadStream(_openFile()));
        var file = new DataImportCountingStream(_spool.OpenReader());
        var reader = new DataImportReader(_settings, _maxLineBytes);
        _file = file;
        _reader = reader;
        Changed?.Invoke();
        return (file, reader);
    }

    private void Fail(string reason)
    {
        Volatile.Write(ref _failure, reason);
        SetPhase(DataImportPhase.Failed);
    }

    private void SetPhase(DataImportPhase phase)
    {
        Volatile.Write(ref _phase, (int)phase);
        Changed?.Invoke();
    }

    private static void InterlockedMax(ref long target, long value)
    {
        var current = Interlocked.Read(ref target);
        while (value > current)
        {
            var seen = Interlocked.CompareExchange(ref target, value, current);
            if (seen == current)
            {
                return;
            }

            current = seen;
        }
    }

    private static string Invariant(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);

    /// <summary>An <see cref="IProgress{T}"/> that reports on the reporting thread, with no synchronization context.</summary>
    private sealed class Sink<T>(Action<T> report) : IProgress<T>
    {
        public void Report(T value) => report(value);
    }
}
