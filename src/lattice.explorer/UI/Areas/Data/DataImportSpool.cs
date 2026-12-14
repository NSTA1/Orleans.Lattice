using System.Buffers;
using System.Runtime.ExceptionServices;
using Microsoft.Win32.SafeHandles;

namespace Orleans.Lattice.Explorer.UI.Areas.Data;

/// <summary>
/// A browser upload copied to a temporary file as fast as the browser sends it, which every pass
/// of an import reads instead of the upload itself (issue #6765).
/// </summary>
/// <remarks>
/// <para>
/// A Blazor Server upload is delivered through the circuit: each chunk is a hub invocation that
/// waits, on the circuit, until the server has room for it. Read straight into an import, the
/// upload is consumed only as fast as the cluster accepts entries, so when the cluster stalls the
/// chunk waits, and because a circuit handles one invocation at a time nothing else reaches the
/// page - not even the click on Stop. A minute later the framework ends the circuit.
/// </para>
/// <para>
/// The spool decouples the two: a pump reads the upload to its end into a file deleted when the
/// spool is released, and <see cref="OpenReader"/> returns a stream that reads that file from its
/// start, waiting for the pump when it catches up with it. Memory stays bounded by one buffer; the
/// disk holds at most the upload, which the dialog caps at the Explorer's import limit. A pass
/// that re-reads the file - the seed's load after its check, an upsert resuming after a fault -
/// reads the spool rather than asking the browser to send the file again.
/// </para>
/// </remarks>
internal sealed class DataImportSpool : IDisposable
{
    private const int BufferBytes = 64 * 1024;

    private readonly Stream _upload;
    private readonly SafeFileHandle _file;
    private readonly CancellationTokenSource _released = new();
    private TaskCompletionSource _progress = NewProgress();
    private long _written;
    private volatile bool _completed;
    private ExceptionDispatchInfo? _fault;
    private int _disposed;

    /// <summary>Starts copying <paramref name="upload"/> to a temporary file.</summary>
    /// <param name="upload">The upload; the spool owns it, and releases it at its end or when the spool is disposed.</param>
    public DataImportSpool(Stream upload)
    {
        ArgumentNullException.ThrowIfNull(upload);
        _upload = upload;
        _file = File.OpenHandle(
            Path.Combine(Path.GetTempPath(), $"lattice-import-{Guid.NewGuid():N}.spool"),
            FileMode.CreateNew,
            FileAccess.ReadWrite,
            FileShare.None,
            FileOptions.DeleteOnClose | FileOptions.Asynchronous);
        Pump = Task.Run(PumpAsync);
    }

    /// <summary>How many bytes of the upload the spool holds so far.</summary>
    internal long Written => Interlocked.Read(ref _written);

    /// <summary>Whether the whole upload has been copied.</summary>
    internal bool Completed => _completed;

    /// <summary>The copy of the upload; ends when the upload ends, faults or the spool is disposed. For tests.</summary>
    internal Task Pump { get; }

    /// <summary>Opens the spooled upload from its start.</summary>
    /// <returns>A stream that reads the upload as the pump copies it, ending where the upload ends.</returns>
    public Stream OpenReader()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        return new Reader(this);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        // The pump releases the upload, and the file, once it has seen the cancellation; a
        // DataImportUploadStream upload then reads out whatever the browser still sends (#6671).
        _released.Cancel();
        Signal();
    }

    private async Task PumpAsync()
    {
        var buffer = ArrayPool<byte>.Shared.Rent(BufferBytes);
        try
        {
            while (true)
            {
                var read = await _upload.ReadAsync(buffer.AsMemory(0, BufferBytes), _released.Token).ConfigureAwait(false);
                if (read == 0)
                {
                    _completed = true;
                    break;
                }

                await RandomAccess.WriteAsync(_file, buffer.AsMemory(0, read), Interlocked.Read(ref _written), _released.Token).ConfigureAwait(false);
                Interlocked.Add(ref _written, read);
                Signal();
            }
        }
        catch (OperationCanceledException) when (_released.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            Volatile.Write(ref _fault, ExceptionDispatchInfo.Capture(exception));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
            Release(_upload);
            Signal();
            await WhenDisposedAsync().ConfigureAwait(false);
            Release(_file);
        }
    }

    private Task WhenDisposedAsync()
    {
        if (_released.IsCancellationRequested)
        {
            return Task.CompletedTask;
        }

        var disposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _released.Token.Register(static state => ((TaskCompletionSource)state!).TrySetResult(), disposed);
        return disposed.Task;
    }

    private void Signal() => Interlocked.Exchange(ref _progress, NewProgress()).TrySetResult();

    private static TaskCompletionSource NewProgress() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static void Release(IDisposable disposable)
    {
        try
        {
            disposable.Dispose();
        }
        catch (Exception)
        {
            // Releasing a failed upload or a deleted file has nothing left to report.
        }
    }

    /// <summary>One pass over the spooled upload.</summary>
    private sealed class Reader(DataImportSpool spool) : Stream
    {
        private long _position;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => _position;
            set => throw new NotSupportedException();
        }

        public override int Read(byte[] buffer, int offset, int count) =>
            ReadAsync(buffer.AsMemory(offset, count)).AsTask().GetAwaiter().GetResult();

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (buffer.IsEmpty)
            {
                return 0;
            }

            while (true)
            {
                // Taken before the counts are re-read, so a write landing after them still wakes this read.
                var progress = Volatile.Read(ref spool._progress).Task;
                ObjectDisposedException.ThrowIf(Volatile.Read(ref spool._disposed) != 0, spool);
                var available = spool.Written - _position;
                if (available > 0)
                {
                    var take = (int)Math.Min(buffer.Length, available);
                    var read = await RandomAccess.ReadAsync(spool._file, buffer[..take], _position, cancellationToken).ConfigureAwait(false);
                    _position += read;
                    return read;
                }

                if (spool._completed)
                {
                    return 0;
                }

                Volatile.Read(ref spool._fault)?.Throw();
                await progress.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        public override void Flush()
        {
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
