using System.Globalization;
using System.IO.Compression;
using System.Text;
using System.Threading.Channels;
using Azure.Core;
using Azure.Core.Pipeline;

namespace Orleans.Lattice.Benchmark.UpgradeSilo;

/// <summary>
/// Keeps every write a table client sends, with its exact body and the answer, in a gzip file. Sampling a
/// table misses each version that is replaced before the next sample, a log is trimmed within a minute, and
/// what explains a lost key may be just that. Nothing is read from the storage.
/// </summary>
/// <remarks>
/// A record is one line of tab-separated fields - start, end, status, method, address, length - and then
/// that many bytes and a line break. The status is 0 when no answer came, so the write may have landed.
/// The file can be read up to about its last second when the silo was killed.
/// </remarks>
internal sealed class TableWriteLog : HttpPipelinePolicy, IAsyncDisposable
{
    private readonly Channel<(string Header, byte[] Body)> _records = Channel.CreateUnbounded<(string, byte[])>(new() { SingleReader = true });
    private readonly Task _writing;

    /// <summary>Opens a new file at <paramref name="path"/>.</summary>
    public TableWriteLog(string path)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);
        _writing = WriteAsync(new GZipStream(new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.Read), CompressionLevel.Fastest));
    }

    /// <inheritdoc />
    public override async ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
    {
        if (Copy(message) is not { } body)
        {
            await ProcessNextAsync(message, pipeline).ConfigureAwait(false);
            return;
        }

        var (started, status) = (DateTime.UtcNow, 0);
        try
        {
            await ProcessNextAsync(message, pipeline).ConfigureAwait(false);
            status = message.Response.Status;
        }
        finally
        {
            Record(message, body, started, status);
        }
    }

    /// <inheritdoc />
    public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
    {
        if (Copy(message) is not { } body)
        {
            ProcessNext(message, pipeline);
            return;
        }

        var (started, status) = (DateTime.UtcNow, 0);
        try
        {
            ProcessNext(message, pipeline);
            status = message.Response.Status;
        }
        finally
        {
            Record(message, body, started, status);
        }
    }

    /// <summary>Writes what is still waiting and closes the file.</summary>
    public async ValueTask DisposeAsync()
    {
        _records.Writer.TryComplete();
        await _writing.ConfigureAwait(false);
    }

    private static byte[]? Copy(HttpMessage message)
    {
        if (message.Request.Method == RequestMethod.Get)
        {
            return null;
        }

        using var body = new MemoryStream();
        message.Request.Content?.WriteTo(body, message.CancellationToken);
        return body.ToArray();
    }

    private void Record(HttpMessage message, byte[] body, DateTime started, int status) =>
        _records.Writer.TryWrite((string.Create(CultureInfo.InvariantCulture, $"{started:HH:mm:ss.fff}\t{DateTime.UtcNow:HH:mm:ss.fff}\t{status}\t{message.Request.Method}\t{message.Request.Uri.ToUri()}\t{body.Length}\n"), body));

    private async Task WriteAsync(GZipStream file)
    {
        await using (file.ConfigureAwait(false))
        {
            while (await _records.Reader.WaitToReadAsync().ConfigureAwait(false))
            {
                while (_records.Reader.TryRead(out var record))
                {
                    await file.WriteAsync(Encoding.UTF8.GetBytes(record.Header)).ConfigureAwait(false);
                    await file.WriteAsync(record.Body).ConfigureAwait(false);
                    file.WriteByte((byte)'\n');
                }

                await file.FlushAsync().ConfigureAwait(false);
                await Task.WhenAny(Task.Delay(1000), _records.Reader.Completion).ConfigureAwait(false);
            }
        }
    }
}
