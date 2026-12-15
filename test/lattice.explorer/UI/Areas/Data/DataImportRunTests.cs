using System.Reflection;
using System.Text;
using Grpc.Core;
using Orleans.Lattice.Api.Data;
using Orleans.Lattice.Api.TreeAdmin;
using Orleans.Lattice.Explorer.Core.Connection;
using Orleans.Lattice.Explorer.UI.Areas.Data;
using Orleans.Lattice.Explorer.UI.Downloads;
using Orleans.Lattice.Explorer.UI.Transport;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>
/// The import pipeline (issue #5365) over fake streaming facades: an upsert writes every
/// readable line and lists each refused one with its line; a seed is refused by its
/// pre-flight pass, with the line, before anything is written; Stop ends within one batch
/// and reports exactly what was written; a G2 export re-imports identically.
/// </summary>
[TestFixture]
public sealed class DataImportRunTests
{
    [Test]
    public async Task An_upsert_writes_every_readable_line_and_lists_each_refusal_with_its_line()
    {
        var data = FakeStreamingData.Create();
        using var run = Upsert(data, "{\"id\":\"a\"}\nnot json\n{\"id\":\"deny-1\"}\n{\"id\":\"b\"}\n");

        await run.RunAsync(CancellationToken.None);

        var refused = run.Rejections.Shown;
        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Succeeded));
            Assert.That(FakeStreamingData.Of(data).Written, Is.EqualTo(new[] { "a", "b" }));
            Assert.That(run.EntriesCommitted, Is.EqualTo(2));
            Assert.That(run.Rejections.Count, Is.EqualTo(2));
            Assert.That(refused.Select(r => (r.Line, r.Key, r.Code)), Is.EquivalentTo(new[]
            {
                ((long?)2, (string?)null, DataImportRejection.FormatCode),
                (3, "deny-1", DataEntryRejection.DeniedCode),
            }));
        });
    }

    [Test]
    public async Task A_seed_whose_keys_do_not_ascend_is_refused_with_the_line_and_writes_nothing()
    {
        var admin = FakeStreamingAdmin.Create();
        using var run = Seed(admin, "{\"id\":\"a\"}\n{\"id\":\"c\"}\n{\"id\":\"b\"}\n");

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Failed));
            Assert.That(run.Failure, Does.StartWith("Line 3: the key \"b\" does not sort after \"c\" on line 2."));
            Assert.That(run.Failure, Does.Contain("nothing was written"));
            Assert.That(FakeStreamingAdmin.Of(admin).Loaded, Is.Null, "the load must never start");
        });
    }

    [Test]
    public async Task A_seed_with_an_unreadable_line_is_refused_with_the_line_and_writes_nothing()
    {
        var admin = FakeStreamingAdmin.Create();
        using var run = Seed(admin, "{\"id\":\"a\"}\n{oops\n");

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Failure, Does.StartWith("Line 2: The line is not one JSON value"));
            Assert.That(FakeStreamingAdmin.Of(admin).Loaded, Is.Null);
        });
    }

    [Test]
    public async Task A_seed_checks_the_whole_file_then_streams_it_and_reports_the_tree()
    {
        var admin = FakeStreamingAdmin.Create();
        var lines = string.Concat(Enumerable.Range(0, 2_500).Select(i => $"{{\"id\":\"k{i:D5}\"}}\n"));
        using var run = Seed(admin, lines);

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Succeeded), run.Failure);
            Assert.That(run.EntriesChecked, Is.EqualTo(2_500));
            Assert.That(run.EntriesCommitted, Is.EqualTo(2_500));
            Assert.That(run.TreeKeys, Is.EqualTo(2_500));
            Assert.That(FakeStreamingAdmin.Of(admin).Loaded!.Count, Is.EqualTo(2_500));
            Assert.That(FakeStreamingAdmin.Of(admin).ChunkSize, Is.EqualTo(DataImportRun.SeedChunkSize));
        });
    }

    [Test]
    public async Task A_seed_that_times_out_after_writing_a_chunk_points_at_upsert_rather_than_a_retry()
    {
        var admin = FakeStreamingAdmin.Create();
        FakeStreamingAdmin.Of(admin).FaultAfterFirstChunk = new LatticeStateApiException("deadline") { IsTransient = true };
        var lines = string.Concat(Enumerable.Range(0, 2_500).Select(i => $"{{\"id\":\"k{i:D5}\"}}\n"));
        using var run = Seed(admin, lines);

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Failed));
            Assert.That(run.EntriesCommitted, Is.EqualTo(DataImportRun.SeedChunkSize));
            Assert.That(run.Failure, Does.Contain("could not finish seeding this tree"));
            Assert.That(run.Failure, Does.Contain("Import the same file with Upsert"));
            Assert.That(run.Failure, Does.Not.Contain("Try again"));
        });
    }

    [Test]
    public async Task Stop_ends_the_import_within_one_batch_and_reports_exactly_what_was_written()
    {
        var data = FakeStreamingData.Create();
        DataImportRun? run = null;
        FakeStreamingData.Of(data).AfterBatch = batch =>
        {
            if (batch == 0)
            {
                run!.Stop();
            }
        };
        var lines = string.Concat(Enumerable.Range(0, 5_000).Select(i => $"{{\"id\":\"k{i}\"}}\n"));
        run = Upsert(data, lines);

        await run.RunAsync(CancellationToken.None);

        var written = FakeStreamingData.Of(data).Written.Count;
        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Stopped));
            Assert.That(run.EntriesCommitted, Is.EqualTo(written), "the count must be exactly what landed");
            Assert.That(written, Is.LessThanOrEqualTo(2 * DataImportRun.UpsertBatchSize), "no more than the batch in flight after the stop");
            Assert.That(run.WriteOutcomeUnknown, Is.False, "every write was answered, so the counts are the tree's contents");
        });
        run.Dispose();
    }

    [Test]
    public async Task Stop_releases_the_file_while_the_batch_in_flight_is_still_being_written()
    {
        var data = FakeStreamingData.Create();
        var bytes = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Range(0, 5_000).Select(i => $"{{\"id\":\"k{i}\"}}\n")));
        var file = new DisposalTrackingStream(bytes);
        DataImportRun? run = null;
        var releasedInFlight = false;
        FakeStreamingData.Of(data).AfterBatch = batch =>
        {
            if (batch == 0)
            {
                run!.Stop();
                releasedInFlight = SpinWait.SpinUntil(() => file.Disposed, TimeSpan.FromSeconds(10));
            }
        };
        run = new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id" }, () => file, bytes.Length, data, admin: null, channelCapacity: 16);

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(releasedInFlight, Is.True, "an unread browser upload times out and faults the circuit");
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Stopped));
            Assert.That(run.EntriesCommitted, Is.EqualTo(FakeStreamingData.Of(data).Written.Count));
        });
        run.Dispose();
    }

    [Test]
    public async Task Ending_the_circuit_cancels_the_import()
    {
        var data = FakeStreamingData.Create();
        using var circuit = new CancellationTokenSource();
        FakeStreamingData.Of(data).AfterBatch = _ => circuit.Cancel();
        var lines = string.Concat(Enumerable.Range(0, 5_000).Select(i => $"{{\"id\":\"k{i}\"}}\n"));
        using var run = Upsert(data, lines);

        await run.RunAsync(circuit.Token);

        Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Cancelled));
    }

    [Test]
    public async Task A_fault_that_is_not_a_refusal_fails_the_import_with_a_plain_reason()
    {
        var data = FakeStreamingData.Create();
        FakeStreamingData.Of(data).Fault = new LatticeQuotaExceededException("full");
        using var run = Upsert(data, "{\"id\":\"a\"}\n");

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Failed));
            Assert.That(run.Failure, Does.Contain("reached a limit"));
        });
    }

    [Test]
    public async Task A_lattice_export_reimports_into_an_empty_tree_identically()
    {
        var source = new SortedDictionary<string, byte[]>(StringComparer.Ordinal)
        {
            ["order/000017"] = Encoding.UTF8.GetBytes("{\"total\":-3}"),
            ["order/000101"] = [0, 1, 2, 255],
            ["order/000233"] = Encoding.UTF8.GetBytes("plain text"),
            ["z"] = [],
        };
        var file = new MemoryStream();
        using (var encoder = new DataExportEncoder(DataExportFormat.Ndjson))
        {
            foreach (var (key, value) in source)
            {
                file.Write(encoder.Entry(key, value).Span);
            }

            file.Write(encoder.Trailer(new(DataExportEncoder.FormatId, source.Count, true, ExplorerDownloadRefusal.None, null)).Span);
        }

        var bytes = file.ToArray();
        var admin = FakeStreamingAdmin.Create();
        using var run = new DataImportRun("copy", new DataImportSettings { Format = DataImportFormat.LatticeExport, Mode = DataImportMode.Seed },
            () => new MemoryStream(bytes), bytes.Length, data: null, admin);

        await run.RunAsync(CancellationToken.None);

        var loaded = FakeStreamingAdmin.Of(admin).Loaded!;
        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Succeeded), run.Failure);
            Assert.That(run.Note, Is.Null);
            Assert.That(loaded.Select(entry => entry.Key), Is.EqualTo(source.Keys));
            Assert.That(loaded.Select(entry => entry.Value), Is.EqualTo(source.Values));
        });
    }

    [Test]
    public void An_import_runs_once_and_needs_the_facade_for_its_mode()
    {
        Assert.Multiple(() =>
        {
            Assert.That(() => new DataImportRun("t", new DataImportSettings { KeyTemplate = "/id", Mode = DataImportMode.Seed }, () => Stream.Null, 0, FakeStreamingData.Create(), null),
                Throws.ArgumentException);
            Assert.That(() => new DataImportRun("t", new DataImportSettings { KeyTemplate = "/id" }, () => Stream.Null, 0, null, FakeStreamingAdmin.Create()),
                Throws.ArgumentException);
        });
    }

    [Test]
    public async Task The_rejection_log_keeps_the_first_page_in_memory_and_every_refusal_on_disk()
    {
        using var log = new DataImportRejectionLog();
        for (var i = 0; i < DataImportRejectionLog.ShownLimit + 5; i++)
        {
            log.Add(new DataImportRejection(i + 1, "k" + i, "denied", "no"));
        }

        using var reader = new StreamReader(log.OpenRead());
        var lines = (await reader.ReadToEndAsync()).Split('\n', StringSplitOptions.RemoveEmptyEntries);
        var path = log.FilePath!;

        Assert.Multiple(() =>
        {
            Assert.That(log.Count, Is.EqualTo(DataImportRejectionLog.ShownLimit + 5));
            Assert.That(log.Shown, Has.Count.EqualTo(DataImportRejectionLog.ShownLimit));
            Assert.That(lines, Has.Length.EqualTo(DataImportRejectionLog.ShownLimit + 5));
            Assert.That(lines[0], Is.EqualTo("{\"line\":1,\"key\":\"k0\",\"code\":\"denied\",\"reason\":\"no\"}"));
        });

        reader.Dispose();
        log.Dispose();
        Assert.That(File.Exists(path), Is.False, "the list of refused lines is deleted with the import");
    }

    [Test]
    public async Task An_upsert_whose_stream_times_out_resumes_after_the_last_answered_batch()
    {
        var data = FakeStreamingData.Create();
        var fake = FakeStreamingData.Of(data);
        fake.StreamFault = new LatticeStateApiException("deadline") { IsTransient = true };
        fake.FaultAfterBatches = 2;
        fake.FaultedCalls = 1;
        var text = "not json\n{\"id\":\"deny-1\"}\n"
            + string.Concat(Enumerable.Range(0, 1_000).Select(i => $"{{\"id\":\"k{i:D5}\"}}\n"));
        using var run = Upsert(data, text);

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Succeeded), run.Failure);
            Assert.That(fake.Calls, Is.EqualTo(2));
            Assert.That(fake.Written, Is.EqualTo(Enumerable.Range(0, 1_000).Select(i => $"k{i:D5}")), "each entry is written once, in order");
            Assert.That(run.EntriesCommitted, Is.EqualTo(1_000));
            Assert.That(run.Rejections.Shown.Select(r => (r.Line, r.Code)), Is.EquivalentTo(new[]
            {
                ((long?)1, DataImportRejection.FormatCode),
                (2, DataEntryRejection.DeniedCode),
            }), "a resumed stream lists no refusal twice");
        });
    }

    [Test]
    public async Task An_upsert_that_keeps_timing_out_fails_after_its_last_stream()
    {
        var data = FakeStreamingData.Create();
        var fake = FakeStreamingData.Of(data);
        fake.StreamFault = new LatticeStateApiException("deadline") { IsTransient = true };
        using var run = Upsert(data, "{\"id\":\"a\"}\n");

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Failed));
            Assert.That(fake.Calls, Is.EqualTo(DataImportRun.UpsertAttempts));
            Assert.That(run.Failure, Does.Contain("did not answer in time"));
        });
    }

    [Test]
    public async Task An_upsert_shed_by_storage_back_pressure_is_retried_and_succeeds()
    {
        var data = FakeStreamingData.Create();
        var fake = FakeStreamingData.Of(data);
        fake.StreamFault = ShellTransportFaults.Map(
            new RpcException(new Status(StatusCode.ResourceExhausted, "The requested tree is busy (storage back-pressure) and the operation was refused. Retry after a short backoff.")),
            CancellationToken.None);
        fake.FaultedCalls = 1;
        using var run = Upsert(data, "{\"id\":\"a\"}\n{\"id\":\"b\"}\n");

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Succeeded), run.Failure);
            Assert.That(fake.Calls, Is.EqualTo(2));
            Assert.That(fake.Written, Is.EqualTo(new[] { "a", "b" }));
        });
    }

    [Test]
    public async Task An_upsert_kept_busy_by_back_pressure_fails_saying_the_cluster_was_busy()
    {
        var data = FakeStreamingData.Create();
        var fake = FakeStreamingData.Of(data);
        fake.StreamFault = ShellTransportFaults.Map(
            new RpcException(new Status(StatusCode.ResourceExhausted, "The requested tree is busy (storage back-pressure) and the operation was refused. Retry after a short backoff.")),
            CancellationToken.None);
        using var run = Upsert(data, "{\"id\":\"a\"}\n");

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Failed));
            Assert.That(fake.Calls, Is.EqualTo(DataImportRun.UpsertAttempts));
            Assert.That(run.Failure, Does.Contain("too busy").And.Not.Contain("reached a limit"));
        });
    }

    [Test]
    public async Task An_upsert_refused_by_a_reached_quota_is_not_retried()
    {
        var data = FakeStreamingData.Create();
        var fake = FakeStreamingData.Of(data);
        fake.StreamFault = ShellTransportFaults.Map(
            new RpcException(
                new Status(StatusCode.ResourceExhausted, "The tree reached its admission quota (storage back-pressure)."),
                new global::Grpc.Core.Metadata { { "lattice-quota-dimension", "entries" } }),
            CancellationToken.None);
        using var run = Upsert(data, "{\"id\":\"a\"}\n");

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Failed));
            Assert.That(fake.Calls, Is.EqualTo(1));
            Assert.That(run.Failure, Does.Contain("reached a limit"));
        });
    }

    [Test]
    public async Task An_upsert_refused_for_a_lasting_reason_is_not_retried()
    {
        var data = FakeStreamingData.Create();
        var fake = FakeStreamingData.Of(data);
        fake.StreamFault = new LatticeStateApiException("refused") { IsTransient = false };
        using var run = Upsert(data, "{\"id\":\"a\"}\n");

        await run.RunAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Failed));
            Assert.That(fake.Calls, Is.EqualTo(1));
        });
    }

    [Test]
    public async Task Stop_ends_a_seed_whose_in_flight_chunk_never_answers_within_the_grace()
    {
        var admin = FakeStreamingAdmin.Create();
        DataImportRun? run = null;
        FakeStreamingAdmin.Of(admin).HangAfterFirstChunk = () => run!.Stop();
        var bytes = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Range(0, 2_500).Select(i => $"{{\"id\":\"k{i:D5}\"}}\n")));
        run = new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id", Mode = DataImportMode.Seed }, () => new MemoryStream(bytes), bytes.Length, data: null, admin)
        {
            StopGrace = TimeSpan.FromMilliseconds(100),
        };

        await Task.WhenAny(run.RunAsync(CancellationToken.None), Task.Delay(TimeSpan.FromSeconds(30)));

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Stopped), "a write the cluster never answers must not hold the import open");
            Assert.That(run.EntriesCommitted, Is.EqualTo(DataImportRun.SeedChunkSize), "the count is what was acknowledged before the stop");
            Assert.That(run.WriteOutcomeUnknown, Is.True, "an abandoned write was sent and may still reach the tree (#6673)");
        });
        run.Dispose();
    }

    [Test]
    public async Task Stop_ends_a_seed_whose_transport_ignores_cancellation_and_reads_out_the_upload()
    {
        var admin = FakeStreamingAdmin.Create();
        var fake = FakeStreamingAdmin.Of(admin);
        DataImportRun? run = null;
        fake.HangAfterFirstChunk = () => run!.Stop();
        fake.HangIgnoresCancellation = true;
        var bytes = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Range(0, 5_000).Select(i => $"{{\"id\":\"k{i:D5}\"}}\n")));
        DisposalTrackingStream file = null!;

        // A seed opens the upload twice: once to check it, once to write it.
        run = new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id", Mode = DataImportMode.Seed }, () => file = new DisposalTrackingStream(bytes), bytes.Length, data: null, admin)
        {
            StopGrace = TimeSpan.FromMilliseconds(100),
        };

        await Task.WhenAny(run.RunAsync(CancellationToken.None), Task.Delay(TimeSpan.FromSeconds(30)));

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Stopped), "a transport that ignores its token must not hold the import open past the grace (#6723)");
            Assert.That(run.EntriesCommitted, Is.EqualTo(DataImportRun.SeedChunkSize));
            Assert.That(run.WriteOutcomeUnknown, Is.True);
            Assert.That(SpinWait.SpinUntil(() => file.Disposed, TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(file.ReadToEndBeforeDispose, Is.True, "an upload left unread stalls the browser until the circuit is ended (#6671)");
        });
        run.Dispose();
    }

    [Test]
    public async Task Stop_ends_an_upsert_whose_transport_ignores_cancellation()
    {
        var data = FakeStreamingData.Create();
        DataImportRun? run = null;
        FakeStreamingData.Of(data).HangAfterFirstBatch = () => run!.Stop();
        var bytes = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Range(0, 2 * DataImportRun.UpsertBatchSize).Select(i => $"{{\"id\":\"k{i}\"}}\n")));
        run = new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id" }, () => new MemoryStream(bytes), bytes.Length, data, admin: null, channelCapacity: 16)
        {
            StopGrace = TimeSpan.FromMilliseconds(100),
        };

        await Task.WhenAny(run.RunAsync(CancellationToken.None), Task.Delay(TimeSpan.FromSeconds(30)));

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Stopped), "a transport that ignores its token must not hold the import open past the grace (#6723)");
            Assert.That(run.EntriesCommitted, Is.EqualTo(DataImportRun.UpsertBatchSize));
            Assert.That(run.WriteOutcomeUnknown, Is.True);
        });
        run.Dispose();
    }

    [Test]
    public async Task Ending_the_circuit_cancels_a_seed_whose_in_flight_chunk_never_answers()
    {
        var admin = FakeStreamingAdmin.Create();
        using var circuit = new CancellationTokenSource();
        FakeStreamingAdmin.Of(admin).HangAfterFirstChunk = () => circuit.CancelAfter(TimeSpan.FromMilliseconds(50));
        var lines = string.Concat(Enumerable.Range(0, 2_500).Select(i => $"{{\"id\":\"k{i:D5}\"}}\n"));
        using var run = Seed(admin, lines);

        await Task.WhenAny(run.RunAsync(circuit.Token), Task.Delay(TimeSpan.FromSeconds(30)));

        Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Cancelled));
    }

    [Test]
    public async Task Stop_abandons_a_pending_upsert_retry_without_opening_another_stream()
    {
        var data = FakeStreamingData.Create();
        var fake = FakeStreamingData.Of(data);
        DataImportRun? run = null;
        fake.StreamFault = new LatticeStateApiException("deadline") { IsTransient = true };
        fake.OnStreamFault = () => _ = Task.Delay(TimeSpan.FromMilliseconds(200)).ContinueWith(_ => run!.Stop(), TaskScheduler.Default);
        var bytes = Encoding.UTF8.GetBytes("{\"id\":\"a\"}\n");
        run = new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id" }, () => new MemoryStream(bytes), bytes.Length, data, admin: null, channelCapacity: 16)
        {
            UpsertRetryDelay = TimeSpan.FromHours(1),
        };

        await Task.WhenAny(run.RunAsync(CancellationToken.None), Task.Delay(TimeSpan.FromSeconds(30)));

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Stopped), "a stop must not wait out the back-off");
            Assert.That(fake.Calls, Is.EqualTo(1));
        });
        run.Dispose();
    }

    [Test]
    public async Task Stop_during_the_seed_check_reads_out_the_rest_of_the_upload_before_releasing_it()
    {
        var admin = FakeStreamingAdmin.Create();
        var bytes = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Range(0, 5_000).Select(i => $"{{\"id\":\"k{i:D5}\"}}\n")));
        DataImportRun? run = null;
        var file = new DisposalTrackingStream(bytes) { OnFirstRead = () => run!.Stop() };
        run = new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id", Mode = DataImportMode.Seed }, () => file, bytes.Length, data: null, admin);

        await Task.WhenAny(run.RunAsync(CancellationToken.None), Task.Delay(TimeSpan.FromSeconds(30)));

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Stopped));
            Assert.That(run.EntriesCommitted, Is.Zero);
            Assert.That(FakeStreamingAdmin.Of(admin).Loaded, Is.Null, "nothing is written after a stop in the check");
            Assert.That(SpinWait.SpinUntil(() => file.Disposed, TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(file.ReadToEndBeforeDispose, Is.True, "an upload left unread stalls the browser until the circuit is ended (#6671)");
        });
        run.Dispose();
    }

    [Test]
    public async Task Stop_before_the_first_upsert_batch_answers_reads_out_the_rest_of_the_upload()
    {
        var data = FakeStreamingData.Create();
        var bytes = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Range(0, 20_000).Select(i => $"{{\"id\":\"k{i}\"}}\n")));
        DataImportRun? run = null;
        var file = new DisposalTrackingStream(bytes) { OnFirstRead = () => run!.Stop() };
        run = new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id" }, () => file, bytes.Length, data, admin: null, channelCapacity: 16);

        await Task.WhenAny(run.RunAsync(CancellationToken.None), Task.Delay(TimeSpan.FromSeconds(30)));

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Stopped));
            Assert.That(run.EntriesCommitted, Is.EqualTo(FakeStreamingData.Of(data).Written.Count));
            Assert.That(SpinWait.SpinUntil(() => file.Disposed, TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(file.ReadToEndBeforeDispose, Is.True, "an upload left unread stalls the browser until the circuit is ended (#6671)");
        });
        run.Dispose();
    }

    [Test]
    public async Task A_stalled_upsert_still_reads_the_whole_upload_so_a_stop_reaches_it()
    {
        var data = FakeStreamingData.Create();
        var stalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        FakeStreamingData.Of(data).HangAfterFirstBatch = () => stalled.TrySetResult();
        var bytes = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Range(0, 20_000).Select(i => $"{{\"id\":\"k{i}\"}}\n")));
        var file = new DisposalTrackingStream(bytes);
        using var run = new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id" }, () => file, bytes.Length, data, admin: null, channelCapacity: 16)
        {
            StopGrace = TimeSpan.FromMilliseconds(100),
        };

        var running = run.RunAsync(CancellationToken.None);
        await stalled.Task.WaitAsync(TimeSpan.FromSeconds(30));

        // A Blazor upload chunk holds the circuit until the server reads it, so an upload read at
        // the stalled cluster's pace would keep the Stop click from ever arriving (#6765).
        Assert.That(SpinWait.SpinUntil(() => file.Disposed && file.ReadToEndBeforeDispose, TimeSpan.FromSeconds(10)), Is.True, "the upload must be read at the browser's pace, not the cluster's");

        run.Stop();
        await Task.WhenAny(running, Task.Delay(TimeSpan.FromSeconds(30)));

        Assert.Multiple(() =>
        {
            Assert.That(run.Phase, Is.EqualTo(DataImportPhase.Stopped));
            Assert.That(run.EntriesCommitted, Is.EqualTo(DataImportRun.UpsertBatchSize));
            Assert.That(SpinWait.SpinUntil(() => file.Disposed, TimeSpan.FromSeconds(10)), Is.True, "the upload is released once the import ends");
        });
    }

    private static DataImportRun Upsert(ILatticeDataApi data, string text)
    {
        var bytes = Encoding.UTF8.GetBytes(text);
        return new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id" }, () => new MemoryStream(bytes), bytes.Length, data, admin: null, channelCapacity: 16)
        {
            UpsertRetryDelay = TimeSpan.FromMilliseconds(1),
        };
    }

    private static DataImportRun Seed(ILatticeTreeAdmin admin, string text)
    {
        var bytes = Encoding.UTF8.GetBytes(text);
        return new DataImportRun("orders", new DataImportSettings { KeyTemplate = "/id", Mode = DataImportMode.Seed }, () => new MemoryStream(bytes), bytes.Length, data: null, admin);
    }

    /// <summary>A file that records when it is released.</summary>
    private sealed class DisposalTrackingStream(byte[] bytes) : MemoryStream(bytes)
    {
        private volatile bool _disposed;
        private int _reads;

        internal bool Disposed => _disposed;

        internal bool ReadToEndBeforeDispose { get; private set; }

        /// <summary>Runs on the first read, before any entry can have been written.</summary>
        internal Action? OnFirstRead { get; init; }

        public override int Read(byte[] buffer, int offset, int count)
        {
            FirstRead();
            return base.Read(buffer, offset, count);
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            FirstRead();
            return base.ReadAsync(buffer, cancellationToken);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        protected override void Dispose(bool disposing)
        {
            if (!_disposed)
            {
                ReadToEndBeforeDispose = Position >= Length;
            }

            _disposed = true;
            base.Dispose(disposing);
        }

        private void FirstRead()
        {
            if (Interlocked.Increment(ref _reads) == 1)
            {
                OnFirstRead?.Invoke();
            }
        }
    }

    /// <summary>
    /// A streaming Data API: writes each batch, refusing every key that starts with
    /// <c>deny</c> as the facade would, and reports each batch.
    /// </summary>
    public class FakeStreamingData : DispatchProxy
    {
        internal List<string> Written { get; } = [];

        internal Action<int>? AfterBatch { get; set; }

        internal Exception? Fault { get; set; }

        /// <summary>Thrown in place of the batch after <see cref="FaultAfterBatches"/> batches, on the first <see cref="FaultedCalls"/> calls.</summary>
        internal Exception? StreamFault { get; set; }

        internal int FaultAfterBatches { get; set; }

        internal int FaultedCalls { get; set; } = int.MaxValue;

        internal int Calls { get; private set; }

        internal Action? OnStreamFault { get; set; }

        /// <summary>Runs after the first batch is reported; the stream then never answers, ignoring its token.</summary>
        internal Action? HangAfterFirstBatch { get; set; }

        internal static ILatticeDataApi Create() => Create<ILatticeDataApi, FakeStreamingData>();

        internal static FakeStreamingData Of(ILatticeDataApi api) => (FakeStreamingData)(object)api;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod!.Name == nameof(ILatticeDataApi.SetManyStreamAsync)
                ? RunAsync((string)args![0]!, (IAsyncEnumerable<DataEntry>)args[1]!, (IProgress<DataSetManyStreamBatch>?)args[2], (DataSetManyStreamOptions?)args[3], (CancellationToken)args[4]!)
                : throw new NotSupportedException(targetMethod.Name);

        private async Task<DataSetManyStreamResult> RunAsync(string treeId, IAsyncEnumerable<DataEntry> entries, IProgress<DataSetManyStreamBatch>? progress, DataSetManyStreamOptions? options, CancellationToken cancellationToken)
        {
            var call = ++Calls;
            var size = options?.BatchSize ?? DataSetManyStreamOptions.DefaultBatchSize;
            var batch = new List<DataEntry>(size);
            long ordinal = 0;
            var index = 0;
            await foreach (var entry in entries.WithCancellation(cancellationToken))
            {
                batch.Add(entry);
                if (batch.Count == size)
                {
                    Write(batch, ref ordinal, ref index);
                    if (HangAfterFirstBatch is { } hang)
                    {
                        hang();
                        await new TaskCompletionSource().Task;
                    }
                }
            }

            if (batch.Count > 0)
            {
                Write(batch, ref ordinal, ref index);
            }

            return new DataSetManyStreamResult { TreeId = treeId, EntryCount = ordinal, CommittedCount = Written.Count, RejectedCount = 0, BatchCount = index };

            void Write(List<DataEntry> entries, ref long first, ref int batchIndex)
            {
                if (Fault is { } fault)
                {
                    throw fault;
                }

                if (StreamFault is { } streamFault && call <= FaultedCalls && batchIndex >= FaultAfterBatches)
                {
                    OnStreamFault?.Invoke();
                    throw streamFault;
                }

                var rejections = new List<DataEntryRejection>();
                for (var i = 0; i < entries.Count; i++)
                {
                    if (entries[i].Key.StartsWith("deny", StringComparison.Ordinal))
                    {
                        rejections.Add(new DataEntryRejection { Ordinal = first + i, Key = entries[i].Key, Code = DataEntryRejection.DeniedCode, Reason = "no" });
                    }
                    else
                    {
                        Written.Add(entries[i].Key);
                    }
                }

                progress?.Report(new DataSetManyStreamBatch
                {
                    TreeId = treeId,
                    BatchIndex = batchIndex,
                    FirstOrdinal = first,
                    EntryCount = entries.Count,
                    CommittedCount = entries.Count - rejections.Count,
                    Rejections = rejections,
                });
                AfterBatch?.Invoke(batchIndex);
                first += entries.Count;
                batchIndex++;
                entries.Clear();
            }
        }
    }

    /// <summary>A streaming tree-administration API: loads the entries in chunks and acknowledges each.</summary>
    public class FakeStreamingAdmin : DispatchProxy
    {
        internal List<DataEntry>? Loaded { get; private set; }

        internal int ChunkSize { get; private set; }

        internal Exception? FaultAfterFirstChunk { get; set; }

        /// <summary>Runs after the first chunk is acknowledged; the load then never answers until its token is cancelled.</summary>
        internal Action? HangAfterFirstChunk { get; set; }

        /// <summary>Whether the hang after the first chunk ignores the load's token, as a stalled transport write does.</summary>
        internal bool HangIgnoresCancellation { get; set; }

        internal static ILatticeTreeAdmin Create() => Create<ILatticeTreeAdmin, FakeStreamingAdmin>();

        internal static FakeStreamingAdmin Of(ILatticeTreeAdmin admin) => (FakeStreamingAdmin)(object)admin;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod!.Name == nameof(ILatticeTreeAdmin.BulkLoadStreamAsync)
                ? LoadAsync((string)args![0]!, (string)args[1]!, (IAsyncEnumerable<DataEntry>)args[2]!, (IProgress<TreeBulkLoadChunkAck>?)args[3], (TreeBulkLoadStreamOptions?)args[4], (CancellationToken)args[5]!)
                : throw new NotSupportedException(targetMethod.Name);

        private async Task<TreeBulkLoadResult> LoadAsync(string treeId, string operationId, IAsyncEnumerable<DataEntry> entries, IProgress<TreeBulkLoadChunkAck>? progress, TreeBulkLoadStreamOptions? options, CancellationToken cancellationToken)
        {
            ChunkSize = options?.ChunkSize ?? TreeBulkLoadStreamOptions.DefaultChunkSize;
            Loaded = [];
            long chunk = 0;
            var inChunk = 0;
            await foreach (var entry in entries.WithCancellation(cancellationToken))
            {
                Loaded.Add(entry);
                if (++inChunk == ChunkSize)
                {
                    progress?.Report(Ack(chunk++, inChunk));
                    inChunk = 0;
                    if (FaultAfterFirstChunk is { } fault)
                    {
                        throw fault;
                    }

                    if (HangAfterFirstChunk is { } hang)
                    {
                        hang();
                        await (HangIgnoresCancellation ? new TaskCompletionSource().Task : Task.Delay(Timeout.Infinite, cancellationToken));
                    }
                }
            }

            if (inChunk > 0)
            {
                progress?.Report(Ack(chunk, inChunk));
            }

            return new TreeBulkLoadResult { TreeId = treeId, OperationId = operationId, TotalLiveKeys = Loaded.Count };

            TreeBulkLoadChunkAck Ack(long index, int count) => new()
            {
                TreeId = treeId,
                OperationId = operationId,
                ChunkIndex = index,
                AcceptedEntryCount = count,
                NextChunkIndex = index + 1,
            };
        }
    }
}
