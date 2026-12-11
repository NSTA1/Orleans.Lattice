namespace Orleans.Lattice.Explorer.UI.Areas.Data;

/// <summary>
/// A browser upload an import reads (issue #6671). Disposing it before the upload has been read
/// to its end reads the rest in the background and discards it before releasing the upload.
/// </summary>
/// <remarks>
/// A Blazor Server upload keeps streaming after the stream that reads it is disposed: the
/// browser sends every chunk, and the server parks each one in a pipe that nothing reads any
/// more. Once that pipe is full the browser waits for an acknowledgement that never comes, and
/// a minute later the framework ends the whole circuit with "Did not receive any data in the
/// allotted time" - so an import stopped, or refused, before its upload finished froze the page.
/// Reading the remainder lets the upload finish; it is bounded by <see cref="DrainIdleLimit"/>,
/// the longest the drain waits for the next chunk before abandoning the upload.
/// </remarks>
/// <param name="inner">The upload.</param>
internal sealed class DataImportUploadStream(Stream inner) : Stream
{
    private const int DrainBufferBytes = 32 * 1024;
    private int _ended;
    private int _disposed;
    private Task<int>? _pending;

    /// <summary>How long a background drain waits for the next chunk before abandoning the upload.</summary>
    internal TimeSpan DrainIdleLimit { get; init; } = TimeSpan.FromMinutes(2);

    /// <summary>The background drain started by an early dispose, or <see langword="null"/>; for tests.</summary>
    internal Task? Drain { get; private set; }

    /// <inheritdoc />
    public override bool CanRead => true;

    /// <inheritdoc />
    public override bool CanSeek => false;

    /// <inheritdoc />
    public override bool CanWrite => false;

    /// <inheritdoc />
    public override long Length => throw new NotSupportedException();

    /// <inheritdoc />
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    /// <inheritdoc />
    public override int Read(byte[] buffer, int offset, int count) => Observed(inner.Read(buffer, offset, count), count);

    /// <inheritdoc />
    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var read = inner.ReadAsync(buffer, cancellationToken);
        if (read.IsCompleted)
        {
            return Observed(read.Result, buffer.Length);
        }

        // Remembered so a drain started while this read is pending waits for it: an upload
        // takes one read at a time.
        var pending = read.AsTask();
        Volatile.Write(ref _pending, pending);
        return Observed(await pending.ConfigureAwait(false), buffer.Length);
    }

    /// <inheritdoc />
    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    /// <inheritdoc />
    public override void Flush()
    {
    }

    /// <inheritdoc />
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    /// <inheritdoc />
    public override void SetLength(long value) => throw new NotSupportedException();

    /// <inheritdoc />
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    /// <inheritdoc />
    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            Release();
        }

        base.Dispose(disposing);
    }

    /// <inheritdoc />
    public override ValueTask DisposeAsync()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    private void Release()
    {
        if (Volatile.Read(ref _ended) != 0)
        {
            inner.Dispose();
            return;
        }

        Drain = Task.Run(DrainAsync);
    }

    private async Task DrainAsync()
    {
        try
        {
            if (Volatile.Read(ref _pending) is { } pending)
            {
                try
                {
                    await pending.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
            }

            var buffer = new byte[DrainBufferBytes];
            while (true)
            {
                using var idle = new CancellationTokenSource(DrainIdleLimit);
                if (await inner.ReadAsync(buffer, idle.Token).ConfigureAwait(false) == 0)
                {
                    break;
                }
            }
        }
        catch (Exception)
        {
            // The upload failed or went quiet: there is nothing left to keep alive.
        }
        finally
        {
            try
            {
                inner.Dispose();
            }
            catch (Exception)
            {
            }
        }
    }

    private int Observed(int read, int requested)
    {
        if (read == 0 && requested > 0)
        {
            Volatile.Write(ref _ended, 1);
        }

        return read;
    }
}
