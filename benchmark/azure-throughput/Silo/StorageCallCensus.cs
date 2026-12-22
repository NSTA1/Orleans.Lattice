// Storage-call census for the Azure throughput harness (#6917).
//
// Opt-in with BENCH_STORAGE_CENSUS_SEC (default 0, off). While on, every Azure
// Table client the silo builds for the WAL and for grain state carries this
// per-call pipeline policy, which times each storage call as its caller sees it
// (retries included) and books it under a low-cardinality series key:
//
//   acct  the storage account: the host name's last '-'-separated token, so
//         the local rig's '<run>-azurite-w0' reads 'w0' and '<run>-azurite-gs'
//         reads 'gs'; a real account reads its account name
//   table 'wal' or 'state' (the provider that built the client)
//   op    point-get, query, insert, upsert, merge, delete or batch
//   src   who the call is about, from the request URL (an insert of a grain-state
//         row names its entity only in the body, so from there): 'estate' when it names
//         an estate tree (#6917), 'fg' when it names the cohort's own tree,
//         'sys' for a Lattice system tree; for a grain-state row, the grain
//         type (with '.estate' appended when its key names an estate tree);
//         'batch' for an entity-group transaction (its keys are in the body);
//         else 'other'
//
// Every BENCH_STORAGE_CENSUS_SEC seconds it prints one line per series that saw
// calls in the window, and at shutdown one cumulative line per series (which a
// silo killed inside its stop window never prints, so readers should prefer the
// windows):
//
//   [silo:storage] t=60.0s utc=2026-12-21T12:00:00.0000000Z acct=w0 table=wal op=query src=estate count=.. err=.. slow=.. p50Ms=.. p99Ms=.. maxMs=..
//   [silo:storage-final] acct=w0 table=wal op=query src=estate count=.. err=.. slow=.. p50Ms=.. p99Ms=.. maxMs=..
//
// err counts responses with status >= 500 or 429 and transport failures (404,
// 409 and 412 are ordinary outcomes of the providers' conditional writes and
// reads); slow counts calls that took at least SlowThreshold (10 s, the epic's
// EstateStorageStallThreshold). Diagnostic only.

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Data.Tables;
using VehicleFleetSimulator.AzureThroughput.Engine;

namespace VehicleFleetSimulator.AzureThroughput.Silo;

internal sealed class StorageCallCensus
{
    /// <summary>A call at least this long is counted as slow.</summary>
    internal static readonly TimeSpan SlowThreshold = TimeSpan.FromSeconds(10);

    private readonly ConcurrentDictionary<string, Series> _series = new(StringComparer.Ordinal);
    private readonly string _treeId;

    internal StorageCallCensus(string treeId) => _treeId = treeId;

    /// <summary>The process-wide census, or null when BENCH_STORAGE_CENSUS_SEC is off.</summary>
    internal static StorageCallCensus? Instance { get; private set; }

    /// <summary>The report cadence in seconds; 0 when the census is off.</summary>
    internal static int ReportSec { get; private set; }

    /// <summary>Turns the census on for this process when <c>BENCH_STORAGE_CENSUS_SEC</c> is positive.</summary>
    internal static void Initialise(string treeId)
    {
        ReportSec = int.TryParse(Environment.GetEnvironmentVariable("BENCH_STORAGE_CENSUS_SEC"), NumberStyles.Integer, CultureInfo.InvariantCulture, out var s) && s > 0 ? s : 0;
        Instance = ReportSec > 0 ? new StorageCallCensus(treeId) : null;
    }

    /// <summary>The pipeline policy that books calls for a client of <paramref name="table"/>.</summary>
    internal HttpPipelinePolicy PolicyFor(string table) => new Policy(this, table);

    /// <summary>Adds this census's per-call policy for <paramref name="table"/> to <paramref name="options"/>.</summary>
    internal void AttachTo(TableClientOptions options, string table) =>
        options.AddPolicy(PolicyFor(table), HttpPipelinePosition.PerCall);

    /// <summary>
    /// Client options for a <paramref name="table"/> client: the SDK defaults,
    /// plus the census policy when the census is on.
    /// </summary>
    internal static TableClientOptions ClientOptionsFor(string table)
    {
        var options = new TableClientOptions();
        Instance?.AttachTo(options, table);
        return options;
    }

    /// <summary>The series key for one call. Exposed for tests.</summary>
    internal string SeriesKey(string table, string method, Uri uri, RequestContent? body = null)
    {
        var account = AccountOf(uri);
        var path = Uri.UnescapeDataString(uri.AbsolutePath);
        var query = Uri.UnescapeDataString(uri.Query);
        string op;
        if (path.EndsWith("/$batch", StringComparison.Ordinal))
        {
            op = "batch";
        }
        else
        {
            var addressesEntity = path.Contains("(PartitionKey=", StringComparison.Ordinal);
            op = method switch
            {
                "GET" => addressesEntity ? "point-get" : "query",
                "POST" => "insert",
                "PUT" => "upsert",
                "PATCH" or "MERGE" => "merge",
                "DELETE" => "delete",
                _ => method.ToLowerInvariant(),
            };
        }

        var source = op switch
        {
            "batch" => "batch",
            "insert" when table == "state" && body is not null => SourceOf(table, EntityKeyOf(body)),
            _ => SourceOf(table, path + query),
        };
        return string.Create(CultureInfo.InvariantCulture, $"acct={account} table={table} op={op} src={source}");
    }

    /// <summary>Books one finished call.</summary>
    internal void Record(string key, long startTimestamp, bool error, Uri? sample = null)
    {
        var elapsed = Stopwatch.GetElapsedTime(startTimestamp);
        var series = _series.GetOrAdd(key, static _ => new Series());
        if (sample is not null && Interlocked.Exchange(ref series.Sampled, 1) == 0)
        {
            // One request URI per series, so the classification can be checked by eye.
            Console.WriteLine($"[silo:storage-sample] {key} uri={sample.GetLeftPart(UriPartial.Path)}");
        }

        series.Latency.RecordMicros(elapsed.TotalMicroseconds);
        if (error) Interlocked.Increment(ref series.Errors);
        if (elapsed >= SlowThreshold) Interlocked.Increment(ref series.Slow);
    }

    /// <summary>Writes one line per series that saw calls since the last window.</summary>
    internal void WriteWindow(double t, Action<string> write)
    {
        var utc = DateTime.UtcNow;
        foreach (var (key, series) in _series.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            var window = series.Latency.DrainWindow();
            var errors = Interlocked.Read(ref series.Errors);
            var slow = Interlocked.Read(ref series.Slow);
            var windowErrors = errors - series.LastErrors;
            var windowSlow = slow - series.LastSlow;
            series.LastErrors = errors;
            series.LastSlow = slow;
            if (window.Count == 0) continue;
            write(string.Create(CultureInfo.InvariantCulture,
                $"[silo:storage] t={t:0.0}s utc={utc:O} {key} count={window.Count} err={windowErrors} slow={windowSlow} p50Ms={window.P50Ms:0.0} p99Ms={window.P99Ms:0.0} maxMs={window.MaxMs:0.0}"));
        }
    }

    /// <summary>Writes one cumulative line per series.</summary>
    internal void WriteFinal(Action<string> write)
    {
        foreach (var (key, series) in _series.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            var total = series.Latency.Total();
            write(string.Create(CultureInfo.InvariantCulture,
                $"[silo:storage-final] {key} count={total.Count} err={Interlocked.Read(ref series.Errors)} slow={Interlocked.Read(ref series.Slow)} p50Ms={total.P50Ms:0.0} p99Ms={total.P99Ms:0.0} maxMs={total.MaxMs:0.0}"));
        }
    }

    /// <summary>The key of the entity in an insert's body, in the form the URL of any other call carries it.</summary>
    private static string EntityKeyOf(RequestContent body)
    {
        using var buffer = new MemoryStream();
        body.WriteTo(buffer, CancellationToken.None);
        var reader = new Utf8JsonReader(buffer.GetBuffer().AsSpan(0, (int)buffer.Length));
        string partition = "", row = "";
        while (reader.Read())
        {
            if (reader.TokenType != JsonTokenType.PropertyName || reader.CurrentDepth != 1)
            {
                continue;
            }

            if (reader.ValueTextEquals("PartitionKey"u8))
            {
                reader.Read();
                partition = reader.GetString() ?? "";
            }
            else if (reader.ValueTextEquals("RowKey"u8))
            {
                reader.Read();
                row = reader.GetString() ?? "";
            }
        }

        return $"(PartitionKey='{partition}',RowKey='{row}')";
    }

    private static string AccountOf(Uri uri)
    {
        var host = uri.Host;
        var dot = host.IndexOf('.', StringComparison.Ordinal);
        var name = dot > 0 ? host[..dot] : host;
        var dash = name.LastIndexOf('-');
        return dash >= 0 && dash < name.Length - 1 ? name[(dash + 1)..] : name;
    }

    private string SourceOf(string table, string text)
    {
        var estate = text.Contains("-estate-", StringComparison.Ordinal);
        if (table == "state")
        {
            // Orleans' Azure Table grain storage keys a row by
            // '<serviceId>_<grain type>_<key>' (the grain id's '/' sanitised to
            // '_'), so the grain type is the token after the first '_' of the key.
            // A Lattice system grain's type itself starts with '_lattice_', which
            // leaves that token empty; its row key (the state name) names it.
            var grainType = "other";
            var start = text.IndexOf("PartitionKey", StringComparison.Ordinal);
            if (start >= 0)
            {
                var quote = text.IndexOf('\'', start);
                var underscore = quote >= 0 ? text.IndexOf('_', quote) : -1;
                if (underscore > 0)
                {
                    var end = underscore + 1;
                    while (end < text.Length && (char.IsLetterOrDigit(text[end]) || text[end] == '.')) end++;
                    if (end > underscore + 1) grainType = text[(underscore + 1)..end].ToLowerInvariant();
                }
            }

            if (grainType == "other")
            {
                var rowKey = text.IndexOf("RowKey='", StringComparison.Ordinal);
                if (rowKey >= 0)
                {
                    var begin = rowKey + "RowKey='".Length;
                    var end = begin;
                    while (end < text.Length && (char.IsLetterOrDigit(text[end]) || text[end] is '_' or '-' or '.')) end++;
                    if (end > begin) grainType = text[begin..end].ToLowerInvariant();
                }
            }

            return estate ? grainType + ".estate" : grainType;
        }

        if (estate) return "estate";
        if (text.Contains(_treeId, StringComparison.Ordinal)) return "fg";
        if (text.Contains("_lattice", StringComparison.Ordinal)) return "sys";
        return "other";
    }

    private sealed class Series
    {
        public readonly BenchLatencyRecorder Latency = new();
        public long Errors;
        public long Slow;
        public long LastErrors;
        public long LastSlow;
        public int Sampled;
    }

    private sealed class Policy(StorageCallCensus census, string table) : HttpPipelinePolicy
    {
        public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
        {
            var uri = message.Request.Uri.ToUri();
            var key = census.SeriesKey(table, message.Request.Method.Method, uri, message.Request.Content);
            var started = Stopwatch.GetTimestamp();
            var error = true;
            try
            {
                ProcessNext(message, pipeline);
                error = IsError(message);
            }
            finally
            {
                census.Record(key, started, error, uri);
            }
        }

        public override async ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
        {
            var uri = message.Request.Uri.ToUri();
            var key = census.SeriesKey(table, message.Request.Method.Method, uri, message.Request.Content);
            var started = Stopwatch.GetTimestamp();
            var error = true;
            try
            {
                await ProcessNextAsync(message, pipeline).ConfigureAwait(false);
                error = IsError(message);
            }
            finally
            {
                census.Record(key, started, error, uri);
            }
        }

        private static bool IsError(HttpMessage message) =>
            !message.HasResponse || message.Response.Status >= 500 || message.Response.Status == 429;
    }
}
