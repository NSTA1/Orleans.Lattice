using Orleans.Lattice.Explorer.UI.Areas.Data;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>
/// An upload let go of before its end is read out in the background so the browser can finish
/// sending it, rather than stalling until the framework ends the circuit (#6671).
/// </summary>
[TestFixture]
public sealed class DataImportUploadStreamTests
{
    [Test]
    public async Task Dispose_before_the_end_reads_the_rest_of_the_upload_then_releases_it()
    {
        var upload = new TrackingStream(new byte[100_000]);
        var stream = new DataImportUploadStream(upload);
        await stream.ReadExactlyAsync(new byte[10]);

        await stream.DisposeAsync();
        await stream.Drain!.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Multiple(() =>
        {
            Assert.That(upload.ReadToEnd, Is.True);
            Assert.That(upload.Disposed, Is.True);
        });
    }

    [Test]
    public async Task Dispose_after_the_end_releases_the_upload_without_draining()
    {
        var upload = new TrackingStream(new byte[16]);
        var stream = new DataImportUploadStream(upload);
        var buffer = new byte[64];
        while (await stream.ReadAsync(buffer) > 0)
        {
        }

        stream.Dispose();

        Assert.Multiple(() =>
        {
            Assert.That(stream.Drain, Is.Null);
            Assert.That(upload.Disposed, Is.True);
        });
    }

    [Test]
    public async Task A_drain_that_faults_still_releases_the_upload()
    {
        var upload = new TrackingStream(new byte[1_000]) { FaultReads = true };
        var stream = new DataImportUploadStream(upload);

        stream.Dispose();
        await stream.Drain!.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(upload.Disposed, Is.True);
    }

    [Test]
    public async Task A_drain_waits_for_the_read_still_pending_when_the_import_let_go()
    {
        var upload = new GatedStream(new byte[100_000]);
        var stream = new DataImportUploadStream(upload);
        using var cancel = new CancellationTokenSource();
        var pending = stream.ReadAsync(new byte[10], cancel.Token).AsTask();

        await cancel.CancelAsync();
        stream.Dispose();
        upload.Open();
        await stream.Drain!.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Multiple(() =>
        {
            Assert.That(upload.Overlapped, Is.False, "an upload takes one read at a time");
            Assert.That(upload.ReadToEnd, Is.True);
            Assert.That(upload.Disposed, Is.True);
        });
        Assert.That(async () => await pending, Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public void The_upload_is_read_only_and_cannot_seek()
    {
        using var stream = new DataImportUploadStream(new MemoryStream(new byte[4]));

        Assert.Multiple(() =>
        {
            Assert.That(stream.CanRead, Is.True);
            Assert.That(stream.CanSeek, Is.False);
            Assert.That(stream.CanWrite, Is.False);
            Assert.That(() => stream.Length, Throws.InstanceOf<NotSupportedException>());
            Assert.That(() => stream.Position, Throws.InstanceOf<NotSupportedException>());
            Assert.That(() => stream.Write([1], 0, 1), Throws.InstanceOf<NotSupportedException>());
            Assert.That(() => stream.Seek(0, SeekOrigin.Begin), Throws.InstanceOf<NotSupportedException>());
            Assert.That(stream.Read(new byte[8], 0, 8), Is.EqualTo(4));
        });
    }

    private sealed class TrackingStream(byte[] bytes) : MemoryStream(bytes)
    {
        private volatile bool _disposed;

        internal bool Disposed => _disposed;

        internal bool FaultReads { get; init; }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            FaultReads ? throw new IOException("upload lost") : base.ReadAsync(buffer, cancellationToken);

        internal bool ReadToEnd { get; private set; }

        protected override void Dispose(bool disposing)
        {
            if (!_disposed)
            {
                ReadToEnd = Position >= Length;
            }

            _disposed = true;
            base.Dispose(disposing);
        }
    }

    /// <summary>An upload whose reads wait until it is opened, honouring cancellation like a pipe.</summary>
    private sealed class GatedStream(byte[] bytes) : MemoryStream(bytes)
    {
        private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _reading;
        private volatile bool _disposed;

        internal bool Disposed => _disposed;

        internal bool Overlapped { get; private set; }

        internal void Open() => _open.TrySetResult();

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref _reading) > 1)
            {
                Overlapped = true;
            }

            try
            {
                await _open.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                return await base.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _reading);
            }
        }

        internal bool ReadToEnd { get; private set; }

        protected override void Dispose(bool disposing)
        {
            if (!_disposed)
            {
                ReadToEnd = Position >= Length;
            }

            _disposed = true;
            base.Dispose(disposing);
        }
    }
}
