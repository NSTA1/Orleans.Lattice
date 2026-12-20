using System.Collections.Concurrent;
using BenchmarkDotNet.Attributes;
using ZstdSharp;

namespace Orleans.Lattice.Benchmark.Microbench;

/// <summary>
/// Issue #6890: the Zstandard compressor's context pool. <see cref="Before"/> is
/// the previous <see cref="ConcurrentBag{T}"/> pool, copied verbatim;
/// <see cref="After"/> is the production <see cref="ZstdLatticeCompressor"/> and
/// its lock-free bounded pool, striped by processor; <see cref="Flat"/> is the
/// unstriped shape the issue proposed, kept because it measured slower than the
/// bag at WAL-batch sizes: it moves contexts, and their working memory, between
/// cores. Each worker compresses and decompresses a
/// WAL-batch-sized payload and yields every few operations, so its next
/// operation resumes on another thread-pool thread, as a WAL flush does across
/// its awaits. That hop is what makes the bag's per-thread queues steal from one
/// another under their locks.
/// </summary>
[MemoryDiagnoser]
public class ZstdCompressorPoolBenchmarks
{
    private const int OperationsPerWorker = 2_000;
    private const int YieldEvery = 4;

    /// <summary>Concurrent workers.</summary>
    [Params(8, 64)]
    public int Workers { get; set; }

    /// <summary>Uncompressed payload size: a one- or two-entry saga slice, or a full batch.</summary>
    [Params(512, 4096)]
    public int PayloadBytes { get; set; }

    private byte[] _payload = [];
    private BagPooledZstd _before = null!;
    private ZstdLatticeCompressor _after = null!;
    private FlatZstd _flat = null!;

    /// <summary>Builds a half-compressible payload and the compressors.</summary>
    [GlobalSetup]
    public void Setup()
    {
        _payload = new byte[PayloadBytes];
        new Random(6890).NextBytes(_payload.AsSpan(0, _payload.Length / 2));
        _before = new BagPooledZstd(3);
        _after = new ZstdLatticeCompressor(3);
        _flat = new FlatZstd(3);
    }

    /// <summary>Disposes the compressors.</summary>
    [GlobalCleanup]
    public void Cleanup()
    {
        _before.Dispose();
        _after.Dispose();
        _flat.Dispose();
    }

    /// <summary>The previous ConcurrentBag pool.</summary>
    [Benchmark(Baseline = true, OperationsPerInvoke = 1)]
    public Task Before() => RunAsync(_before.Compress, _before.Decompress);

    /// <summary>The production pool, striped by processor.</summary>
    [Benchmark]
    public Task After() => RunAsync(_after.Compress, _after.Decompress);

    /// <summary>The design issue #6890 proposed: one flat lock-free slot array shared by every core.</summary>
    [Benchmark]
    public Task Flat() => RunAsync(_flat.Compress, _flat.Decompress);

    private delegate int CompressFn(ReadOnlySpan<byte> source, Span<byte> destination);

    private delegate void DecompressFn(ReadOnlySpan<byte> source, Span<byte> destination, int uncompressedLength);

    private Task RunAsync(CompressFn compress, DecompressFn decompress)
    {
        var workers = new Task[Workers];
        for (var w = 0; w < workers.Length; w++)
        {
            workers[w] = Task.Run(async () =>
            {
                var compressed = new byte[Compressor.GetCompressBound(_payload.Length)];
                var restored = new byte[_payload.Length];
                for (var i = 0; i < OperationsPerWorker; i++)
                {
                    var written = compress(_payload, compressed);
                    decompress(compressed.AsSpan(0, written), restored, _payload.Length);
                    if (i % YieldEvery == YieldEvery - 1)
                        await Task.Yield();
                }
            });
        }

        return Task.WhenAll(workers);
    }

    private sealed class FlatZstd(int level) : IDisposable
    {
        private readonly FlatCandidatePool<Compressor> _compressors = new(() => new Compressor(level));
        private readonly FlatCandidatePool<Decompressor> _decompressors = new(static () => new Decompressor());

        public int Compress(ReadOnlySpan<byte> source, Span<byte> destination)
        {
            var compressor = _compressors.Rent();
            try
            {
                return compressor.Wrap(source, destination);
            }
            finally
            {
                _compressors.Return(compressor);
            }
        }

        public void Decompress(ReadOnlySpan<byte> source, Span<byte> destination, int uncompressedLength)
        {
            var decompressor = _decompressors.Rent();
            try
            {
                decompressor.Unwrap(source, destination);
            }
            finally
            {
                _decompressors.Return(decompressor);
            }
        }

        public void Dispose()
        {
            _compressors.Dispose();
            _decompressors.Dispose();
        }
    }

    /// <summary>The pre-#6890 pooling of <see cref="ZstdLatticeCompressor"/>, verbatim.</summary>
    private sealed class BagPooledZstd(int level) : IDisposable
    {
        private readonly ConcurrentBag<Compressor> _compressors = new();
        private readonly ConcurrentBag<Decompressor> _decompressors = new();

        public int Compress(ReadOnlySpan<byte> source, Span<byte> destination)
        {
            if (!_compressors.TryTake(out var compressor))
                compressor = new Compressor(level);
            try
            {
                return compressor.Wrap(source, destination);
            }
            finally
            {
                _compressors.Add(compressor);
            }
        }

        public void Decompress(ReadOnlySpan<byte> source, Span<byte> destination, int uncompressedLength)
        {
            if (!_decompressors.TryTake(out var decompressor))
                decompressor = new Decompressor();
            try
            {
                decompressor.Unwrap(source, destination);
            }
            finally
            {
                _decompressors.Add(decompressor);
            }
        }

        public void Dispose()
        {
            while (_compressors.TryTake(out var c))
                c.Dispose();
            while (_decompressors.TryTake(out var d))
                d.Dispose();
        }
    }
}
