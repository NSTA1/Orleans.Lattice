using System.IO.Pipelines;
using NUnit.Framework;
using Orleans.Lattice.Explorer.UI.Areas.Data;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

[TestFixture]
public sealed class DataImportSpoolTests
{
    [Test]
    public async Task Reader_follows_the_upload_as_it_arrives_and_ends_where_it_ends()
    {
        var pipe = new Pipe();
        using var spool = new DataImportSpool(pipe.Reader.AsStream());
        using var reader = spool.OpenReader();
        var buffer = new byte[16];

        var pending = reader.ReadAsync(buffer).AsTask();
        Assert.That(pending.IsCompleted, Is.False, "nothing has been uploaded yet");

        await pipe.Writer.WriteAsync("abc"u8.ToArray());
        Assert.That(await pending.WaitAsync(TimeSpan.FromSeconds(10)), Is.EqualTo(3));
        Assert.That(buffer[..3], Is.EqualTo("abc"u8.ToArray()));

        await pipe.Writer.CompleteAsync();
        Assert.That(await reader.ReadAsync(buffer).AsTask().WaitAsync(TimeSpan.FromSeconds(10)), Is.Zero);
    }

    [Test]
    public async Task Upload_is_read_to_its_end_without_any_reader()
    {
        var bytes = new byte[1_000_000];
        Random.Shared.NextBytes(bytes);
        var upload = new TrackingStream(bytes);
        using var spool = new DataImportSpool(upload);

        Assert.That(SpinWait.SpinUntil(() => spool.Completed, TimeSpan.FromSeconds(10)), Is.True);
        Assert.That(SpinWait.SpinUntil(() => upload.Disposed, TimeSpan.FromSeconds(10)), Is.True, "the upload is released once it is read out");
        Assert.That(spool.Written, Is.EqualTo(bytes.Length));

        foreach (var _ in Enumerable.Range(0, 2))
        {
            using var reader = spool.OpenReader();
            using var copy = new MemoryStream();
            await reader.CopyToAsync(copy);
            Assert.That(copy.ToArray(), Is.EqualTo(bytes), "every pass reads the whole upload");
        }
    }

    [Test]
    public async Task A_failed_upload_faults_the_reader()
    {
        using var spool = new DataImportSpool(new FaultingStream());
        using var reader = spool.OpenReader();

        Assert.That(async () => await reader.ReadAsync(new byte[8]).AsTask().WaitAsync(TimeSpan.FromSeconds(10)), Throws.TypeOf<IOException>());
        await Task.CompletedTask;
    }

    [Test]
    public async Task Dispose_releases_the_upload_and_deletes_the_spool_file()
    {
        var pipe = new Pipe();
        var before = SpoolFiles();
        var spool = new DataImportSpool(pipe.Reader.AsStream());
        await pipe.Writer.WriteAsync("abc"u8.ToArray());
        Assert.That(SpinWait.SpinUntil(() => spool.Written == 3, TimeSpan.FromSeconds(10)), Is.True);
        var reader = spool.OpenReader();

        spool.Dispose();
        await spool.Pump.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Multiple(() =>
        {
            Assert.That(SpoolFiles().Except(before), Is.Empty, "the spool file is deleted with the spool");
            Assert.That(async () => await reader.ReadAsync(new byte[8]), Throws.TypeOf<ObjectDisposedException>());
            Assert.That(() => spool.OpenReader(), Throws.TypeOf<ObjectDisposedException>());
        });
    }

    private static string[] SpoolFiles() => Directory.GetFiles(Path.GetTempPath(), "lattice-import-*.spool");

    private sealed class TrackingStream(byte[] bytes) : MemoryStream(bytes)
    {
        internal volatile bool Disposed;

        protected override void Dispose(bool disposing)
        {
            Disposed = true;
            base.Dispose(disposing);
        }
    }

    private sealed class FaultingStream : Stream
    {
        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => throw new IOException("upload failed");

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            ValueTask.FromException<int>(new IOException("upload failed"));

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
