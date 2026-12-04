using Orleans.Lattice.Explorer.UI.Areas.Data;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>Covers <see cref="DataImportCountingStream"/>, the read-only byte-counting wrapper an import reads its file through.</summary>
public sealed class DataImportCountingStreamTests
{
    [Test]
    public void Capabilities_are_read_only_and_forward_only()
    {
        using var stream = new DataImportCountingStream(new MemoryStream([1, 2, 3]));

        Assert.That(stream.CanRead, Is.True);
        Assert.That(stream.CanSeek, Is.False);
        Assert.That(stream.CanWrite, Is.False);
    }

    [Test]
    public void Read_counts_the_bytes_read_and_Position_reports_them()
    {
        using var stream = new DataImportCountingStream(new MemoryStream([1, 2, 3, 4, 5]));
        var buffer = new byte[3];

        var first = stream.Read(buffer, 0, 3);
        var second = stream.Read(buffer, 0, 3);
        var third = stream.Read(buffer, 0, 3);

        Assert.That((first, second, third), Is.EqualTo((3, 2, 0)));
        Assert.That(stream.BytesRead, Is.EqualTo(5));
        Assert.That(stream.Position, Is.EqualTo(5));
    }

    [Test]
    public async Task ReadAsync_memory_counts_the_bytes_read()
    {
        await using var stream = new DataImportCountingStream(new MemoryStream([1, 2, 3, 4]));
        var buffer = new byte[10];

        var read = await stream.ReadAsync(buffer.AsMemory());

        Assert.That(read, Is.EqualTo(4));
        Assert.That(stream.BytesRead, Is.EqualTo(4));
        Assert.That(buffer[..4], Is.EqualTo(new byte[] { 1, 2, 3, 4 }));
    }

    [Test]
    public async Task ReadAsync_array_reads_into_the_requested_slice_and_counts_it()
    {
        await using var stream = new DataImportCountingStream(new MemoryStream([7, 8, 9]));
        var buffer = new byte[5];

        var read = await stream.ReadAsync(buffer, 1, 2, CancellationToken.None);

        Assert.That(read, Is.EqualTo(2));
        Assert.That(buffer, Is.EqualTo(new byte[] { 0, 7, 8, 0, 0 }));
        Assert.That(stream.BytesRead, Is.EqualTo(2));
    }

    [Test]
    public void Unsupported_members_throw_NotSupportedException()
    {
        using var stream = new DataImportCountingStream(new MemoryStream([1]));

        Assert.That(() => stream.Length, Throws.TypeOf<NotSupportedException>());
        Assert.That(() => stream.Position = 0, Throws.TypeOf<NotSupportedException>());
        Assert.That(() => stream.Seek(0, SeekOrigin.Begin), Throws.TypeOf<NotSupportedException>());
        Assert.That(() => stream.SetLength(1), Throws.TypeOf<NotSupportedException>());
        Assert.That(() => stream.Write([1], 0, 1), Throws.TypeOf<NotSupportedException>());
    }

    [Test]
    public void Flush_does_nothing()
    {
        using var stream = new DataImportCountingStream(new MemoryStream([1]));

        Assert.That(stream.Flush, Throws.Nothing);
        Assert.That(stream.BytesRead, Is.Zero);
    }

    [Test]
    public void Dispose_disposes_the_inner_stream_once()
    {
        var inner = new CountingDisposeStream();
        var stream = new DataImportCountingStream(inner);

        stream.Dispose();
        stream.Dispose();

        Assert.That(inner.Disposals, Is.EqualTo(1));
    }

    [Test]
    public async Task DisposeAsync_disposes_the_inner_stream_once_even_after_Dispose()
    {
        var inner = new CountingDisposeStream();
        var stream = new DataImportCountingStream(inner);

        await stream.DisposeAsync();
        await stream.DisposeAsync();
        stream.Dispose();

        Assert.That(inner.Disposals, Is.EqualTo(1));
    }

    private sealed class CountingDisposeStream : MemoryStream
    {
        public int Disposals { get; private set; }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Disposals++;
            }

            base.Dispose(disposing);
        }

        public override ValueTask DisposeAsync()
        {
            Disposals++;
            return ValueTask.CompletedTask;
        }
    }
}
