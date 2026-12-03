using System.Buffers;

namespace Orleans.Lattice;

/// <summary>
/// Rents scratch byte buffers whose size scales with a write batch or a wire
/// message, pooling only the small ones (#6150).
/// <para>
/// <see cref="ArrayPool{T}.Shared"/> keeps a per-core stack of arrays for every
/// size bucket and trims it only on gen-2 collections, by age. A batch-sized
/// rental of a megabyte or more, returned from many cores under a sustained
/// upsert, therefore parks tens of megabytes in the pool that a forced full
/// collection does not reclaim, so a silo keeps a large fraction of an import
/// after it drains. Above <see cref="MaxPooledLength"/> a buffer is allocated
/// fresh and left to the collector instead, which costs one allocation per
/// batch against a copy of the same size the caller makes anyway.
/// </para>
/// </summary>
internal static class LargeBufferRental
{
    /// <summary>
    /// The largest request served from <see cref="ArrayPool{T}.Shared"/>. A power
    /// of two, so every pooled array is exactly this length or smaller.
    /// </summary>
    public const int MaxPooledLength = 64 * 1024;

    /// <summary>
    /// Returns a buffer of at least <paramref name="minimumLength"/> bytes: a
    /// pooled one up to <see cref="MaxPooledLength"/>, an unpooled one above it.
    /// </summary>
    /// <param name="minimumLength">The number of bytes the caller needs.</param>
    public static byte[] Rent(int minimumLength) =>
        minimumLength <= MaxPooledLength
            ? ArrayPool<byte>.Shared.Rent(minimumLength)
            : GC.AllocateUninitializedArray<byte>(minimumLength);

    /// <summary>
    /// Releases a buffer from <see cref="Rent"/>: a pooled one goes back to the
    /// pool, an unpooled one is left to the collector.
    /// </summary>
    /// <param name="buffer">The buffer <see cref="Rent"/> returned.</param>
    public static void Return(byte[] buffer)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        if (buffer.Length <= MaxPooledLength)
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
