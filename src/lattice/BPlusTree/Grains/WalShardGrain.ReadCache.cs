using System.Buffers;
using Orleans.Lattice.Internal;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The WAL shard's tail read cache: the decoded entries of the most recently flushed
/// batches, so a commit-log read of the tail is answered without a storage round-trip.
/// </summary>
/// <remarks>
/// <para>
/// Every follower of a shard - the replication shipper, each materialised-view
/// maintainer, each leaf replaying its partition - reads the same handful of entries
/// just behind the tail, and each such read used to cost the provider a manifest query
/// plus a batch-row fetch. On a shared table store that read volume ran at several times
/// the write volume and saturated it, so writes and acknowledgements timed out behind
/// reads of entries this activation had only just written.
/// </para>
/// <para>
/// R1: the cache is a window of the <see cref="ReadCacheMaxEntries"/> offsets below
/// <c>_readCacheHigh</c>, the highest cached offset plus one. Each slot records the
/// offset it holds, so the window may have holes: concurrent flushes complete out of
/// order (up to <see cref="LatticeOptions.WalMaxPendingBatches"/> at once), and a batch
/// is admitted wherever it lands in the window rather than only when it extends a
/// contiguous run. An earlier revision admitted only contiguous extensions and dropped
/// the run on any gap, so under concurrent flushes it was almost always empty and almost
/// every read went to storage. Entries are published under <see cref="_stateGate"/> in
/// the same step that applies the batch's acknowledgements, so every cached entry is
/// durable.
/// </para>
/// <para>
/// R2: a read is served from the longest run of cached offsets starting at the read's
/// first offset, bounded by the window the provider would have examined, or goes to the
/// provider when its first offset is not cached. The page then ends at the run's last
/// entry, which the page reports through its next sequence, exactly as a provider page
/// that stopped early would; the caller reads on from there. Entries are the same bytes
/// the provider persisted, decoded with the same encoder; the one difference is the tree
/// id, which the encoder stamps from the grain's tree where a table read may leave it
/// empty, and every consumer resolves an empty tree id to the grain's tree anyway. The
/// shipper's encoded read is served from an owned copy of the exact bytes the flush
/// persisted, copied again per read as the provider path copies them, because a
/// shipping page crosses grain boundaries.
/// </para>
/// <para>
/// R3: anything that can roll back or reassign an offset window - activation, the
/// post-failure resync, an incarnation advance - empties the cache, beside the read-zone
/// reset that has the same trigger. A flush failure or drain fault faults only slots
/// whose acknowledgements were never applied, so nothing it touches was ever cached. A
/// trim never lets the cache hide fall-off: the WAL GC raises the trim floor
/// (<see cref="NoteTrimPendingAsync"/>) before it trims storage, and every watermark read
/// raises it too. Entries at or below the floor are evicted and never admitted, and a
/// read starting at or below it always goes to the provider, so a trimmed offset is
/// reported missing exactly as storage reports it.
/// </para>
/// <para>
/// R4: the cache is bounded by <see cref="ReadCacheMaxEntries"/> offsets and
/// <see cref="ReadCacheMaxEncodedBytes"/> encoded bytes, evicting the lowest offsets.
/// </para>
/// </remarks>
internal sealed partial class WalShardGrain
{
    /// <summary>The width of the tail read cache's offset window (R1, R4).</summary>
    internal const int ReadCacheMaxEntries = 512;

    /// <summary>The most encoded bytes the tail read cache keeps (R4).</summary>
    internal const long ReadCacheMaxEncodedBytes = 256L * 1024;

    private readonly WalEntry[] _readCacheEntries = new WalEntry[ReadCacheMaxEntries];

    // Owned copies of the persisted bytes, for the shipper's encoded read. Never
    // mutated once published, so a reader may copy them after leaving the lock.
    private readonly byte[]?[] _readCacheEncoded = new byte[]?[ReadCacheMaxEntries];

    // The offset each slot holds, or -1 when the slot is empty (R1).
    private readonly long[] _readCacheOffsets = NewReadCacheOffsets();
    private long _readCacheHigh;
    private int _readCacheCount;
    private long _readCacheBytes;

    // The highest offset a trim has removed, or is about to remove, from storage (R3).
    // Monotone for the activation's lifetime: a stale high floor only costs cache misses.
    private long _readCacheTrimFloor = -1;

    private static long[] NewReadCacheOffsets()
    {
        var offsets = new long[ReadCacheMaxEntries];
        offsets.AsSpan().Fill(-1);
        return offsets;
    }

    /// <summary>The lowest offset the window (R1) can hold.</summary>
    private long ReadCacheWindowLow => Math.Max(0, _readCacheHigh - ReadCacheMaxEntries);

    /// <summary>
    /// Raises the trim floor (R3) and evicts every cached entry at or below it, so the
    /// cache can never answer for an offset storage no longer holds.
    /// </summary>
    private void RaiseReadCacheTrimFloor(long? trimmedThrough)
    {
        if (trimmedThrough is not { } through || through < 0)
        {
            return;
        }

        lock (_stateGate)
        {
            if (through > _readCacheTrimFloor)
            {
                _readCacheTrimFloor = through;
            }

            EvictBelowTrimFloorLocked();
        }
    }

    private void EvictBelowTrimFloorLocked()
    {
        if (_readCacheCount == 0)
        {
            return;
        }

        var end = Math.Min(_readCacheHigh, _readCacheTrimFloor + 1);
        for (var offset = ReadCacheWindowLow; offset < end; offset++)
        {
            EvictReadCacheOffset(offset);
        }
    }

    /// <summary>Empties the cache (R3). Called under <see cref="_stateGate"/>, or before any read is admitted.</summary>
    private void ResetReadCacheLocked()
    {
        if (_readCacheCount > 0)
        {
            Array.Clear(_readCacheEntries);
            Array.Clear(_readCacheEncoded);
            _readCacheOffsets.AsSpan().Fill(-1);
        }

        _readCacheHigh = 0;
        _readCacheCount = 0;
        _readCacheBytes = 0;
    }

    /// <summary>
    /// Decodes a flushed batch for <see cref="PublishToReadCacheLocked"/>, or returns
    /// <see langword="null"/> when its offsets are not contiguous or a segment does not
    /// decode, in which case the batch is simply not cached. The encoded bytes are copied
    /// into <paramref name="copies"/> because the flushed segments return to a pool.
    /// </summary>
    private WalEntry[]? DecodeForReadCache(ArraySegment<byte>[] encoded, long[] offsets, out byte[][] copies)
    {
        copies = Array.Empty<byte[]>();
        if (encoded.Length == 0 || encoded.Length != offsets.Length)
        {
            return null;
        }

        var decoded = new WalEntry[encoded.Length];
        var owned = new byte[encoded.Length][];
        try
        {
            for (var i = 0; i < encoded.Length; i++)
            {
                if (offsets[i] != offsets[0] + i)
                {
                    return null;
                }

                owned[i] = encoded[i].Count == 0 ? Array.Empty<byte>() : encoded[i].AsSpan().ToArray();
                var record = encoder.Decode(encoded[i].AsSpan(), _treeId);
                decoded[i] = new WalEntry
                {
                    Offset = offsets[i],
                    Mutation = WalRecordConverter.FromWalRecord(in record),
                };
            }
        }
        catch (Exception)
        {
            return null;
        }

        copies = owned;
        return decoded;
    }

    /// <summary>
    /// Admits a durable batch wherever it lands in the window (R1, R4). Called under
    /// <see cref="_stateGate"/> once the batch's acknowledgements are applied.
    /// </summary>
    private void PublishToReadCacheLocked(WalEntry[] decoded, byte[][] encoded)
    {
        for (var i = 0; i < decoded.Length; i++)
        {
            var offset = decoded[i].Offset;
            if (offset <= _readCacheTrimFloor)
            {
                continue;
            }

            if (offset >= _readCacheHigh)
            {
                AdvanceReadCacheHigh(offset + 1);
            }
            else if (offset < ReadCacheWindowLow)
            {
                // Older than the window: a newer batch already pushed it out.
                continue;
            }

            EvictReadCacheOffset(offset);
            var slot = Slot(offset);
            _readCacheEntries[slot] = decoded[i];
            _readCacheEncoded[slot] = encoded[i];
            _readCacheOffsets[slot] = offset;
            _readCacheBytes += encoded[i].Length;
            _readCacheCount++;
        }

        while (_readCacheBytes > ReadCacheMaxEncodedBytes && _readCacheCount > 0)
        {
            EvictLowestReadCacheEntry();
        }
    }

    /// <summary>Slides the window up to end at <paramref name="high"/>, evicting what falls out of it.</summary>
    private void AdvanceReadCacheHigh(long high)
    {
        if (high - _readCacheHigh >= ReadCacheMaxEntries)
        {
            var floor = _readCacheTrimFloor;
            ResetReadCacheLocked();
            _readCacheTrimFloor = floor;
        }
        else
        {
            // Offset k shares its slot with k - ReadCacheMaxEntries, which leaves the window.
            for (var offset = _readCacheHigh; offset < high; offset++)
            {
                EvictReadCacheOffset(offset - ReadCacheMaxEntries);
            }
        }

        _readCacheHigh = high;
    }

    private void EvictReadCacheOffset(long offset)
    {
        if (offset < 0)
        {
            return;
        }

        var slot = Slot(offset);
        if (_readCacheOffsets[slot] != offset)
        {
            return;
        }

        _readCacheBytes -= _readCacheEncoded[slot]?.Length ?? 0;
        _readCacheEntries[slot] = default;
        _readCacheEncoded[slot] = null;
        _readCacheOffsets[slot] = -1;
        _readCacheCount--;
    }

    private void EvictLowestReadCacheEntry()
    {
        for (var offset = ReadCacheWindowLow; offset < _readCacheHigh; offset++)
        {
            if (_readCacheOffsets[Slot(offset)] == offset)
            {
                EvictReadCacheOffset(offset);
                return;
            }
        }
    }

    /// <summary>
    /// The length of the run of cached offsets starting at <paramref name="fromOffset"/>
    /// and ending before <paramref name="endExclusive"/> (R2), or 0 when
    /// <paramref name="fromOffset"/> is not cached or lies at or below the trim floor.
    /// Called under <see cref="_stateGate"/>.
    /// </summary>
    private int ReadCachePrefixLengthLocked(long fromOffset, long endExclusive)
    {
        if (endExclusive <= fromOffset
            || fromOffset <= _readCacheTrimFloor
            || fromOffset < ReadCacheWindowLow
            || fromOffset >= _readCacheHigh)
        {
            AwaitDiagnostics.Count("wal.readcache.miss.outside");
            return 0;
        }

        var end = Math.Min(endExclusive, _readCacheHigh);
        var count = 0;
        while (fromOffset + count < end && _readCacheOffsets[Slot(fromOffset + count)] == fromOffset + count)
        {
            count++;
        }

        if (count == 0)
        {
            AwaitDiagnostics.Count("wal.readcache.miss.hole");
        }
        else
        {
            AwaitDiagnostics.Count(fromOffset + count < endExclusive ? "wal.readcache.hit.short" : "wal.readcache.hit");
        }

        return count;
    }

    /// <summary>
    /// Copies the cached run starting at <paramref name="fromOffset"/> and ending before
    /// <paramref name="endExclusive"/> into a pooled buffer (R2). Called under
    /// <see cref="_stateGate"/>; the caller returns the buffer with
    /// <see cref="ReturnReadCacheBuffer"/>.
    /// </summary>
    private bool TryCopyFromReadCacheLocked(long fromOffset, long endExclusive, out WalEntry[] buffer, out int count)
    {
        count = ReadCachePrefixLengthLocked(fromOffset, endExclusive);
        if (count == 0)
        {
            buffer = Array.Empty<WalEntry>();
            return false;
        }

        buffer = ArrayPool<WalEntry>.Shared.Rent(count);
        for (var i = 0; i < count; i++)
        {
            buffer[i] = _readCacheEntries[Slot(fromOffset + i)];
        }

        return true;
    }

    /// <summary>Clears and returns a buffer <see cref="TryCopyFromReadCacheLocked"/> rented.</summary>
    private static void ReturnReadCacheBuffer(WalEntry[] buffer, int count)
    {
        buffer.AsSpan(0, count).Clear();
        ArrayPool<WalEntry>.Shared.Return(buffer);
    }

    /// <summary>
    /// Serves <see cref="ReadAsync"/> from the cached run at its first offset (R2), or
    /// returns <see langword="false"/>.
    /// </summary>
    private bool TryReadFromCache(long fromSequence, int maxEntries, long durableTail, out WalShardPage page)
    {
        var endExclusive = Math.Min(durableTail, fromSequence + maxEntries);
        WalEntry[] buffer;
        int count;
        lock (_stateGate)
        {
            if (!TryCopyFromReadCacheLocked(fromSequence, endExclusive, out buffer, out count))
            {
                page = default;
                return false;
            }
        }

        try
        {
            var entries = new WalShardSequencedEntry[count];
            for (var i = 0; i < count; i++)
            {
                entries[i] = ToSequencedEntry(in buffer[i]);
            }

            page = new WalShardPage
            {
                Entries = entries,
                NextSequence = entries[^1].Sequence + 1,
            };
            return true;
        }
        finally
        {
            ReturnReadCacheBuffer(buffer, count);
        }
    }

    /// <summary>
    /// Serves <see cref="ReadFilteredAsync"/> from the cached run at its first offset (R2),
    /// treating the run as the window examined and applying the same filtered-read rule
    /// (<see cref="WalFilteredRead"/>), or returns <see langword="false"/>.
    /// </summary>
    private bool TryReadFilteredFromCache(
        long fromSequence,
        long upperInclusive,
        int maxEntries,
        WalKeyFilter filter,
        out WalShardPage page)
    {
        var endExclusive = Math.Min(upperInclusive + 1, fromSequence + maxEntries);
        WalEntry[] buffer;
        int count;
        lock (_stateGate)
        {
            if (!TryCopyFromReadCacheLocked(fromSequence, endExclusive, out buffer, out count))
            {
                page = default;
                return false;
            }
        }

        var kept = ArrayPool<WalShardSequencedEntry>.Shared.Rent(Math.Min(count, 64));
        var keptCount = 0;
        try
        {
            var trailingExcluded = false;
            var trailing = default(WalEntry);
            for (var i = 0; i < count; i++)
            {
                if (filter.Excludes(buffer[i].Mutation.Kind, buffer[i].Mutation.Key))
                {
                    trailingExcluded = true;
                    trailing = buffer[i];
                }
                else
                {
                    trailingExcluded = false;
                    Append(ref kept, ref keptCount, ToSequencedEntry(in buffer[i]));
                }
            }

            if (trailingExcluded)
            {
                Append(ref kept, ref keptCount, new WalShardSequencedEntry
                {
                    Sequence = trailing.Offset,
                    Entry = new WalRecord
                    {
                        TreeId = trailing.Mutation.TreeId ?? string.Empty,
                        Op = trailing.Mutation.Kind,
                        Key = trailing.Mutation.Key,
                    },
                });
            }

            var entries = kept.AsSpan(0, keptCount).ToArray();
            page = new WalShardPage
            {
                Entries = entries,
                NextSequence = entries[^1].Sequence + 1,
            };
            return true;
        }
        finally
        {
            kept.AsSpan(0, keptCount).Clear();
            ArrayPool<WalShardSequencedEntry>.Shared.Return(kept);
            ReturnReadCacheBuffer(buffer, count);
        }
    }

    /// <summary>
    /// Serves <see cref="ReadShippingAsync"/>'s entries from the cached run at its first
    /// offset (R2), or returns <see langword="false"/>. Each entry gets its own copy of the
    /// bytes, exactly as the provider path copies them.
    /// </summary>
    private bool TryReadShippingFromCache(long fromSequence, int maxEntries, long durableTail, out WalShardShippingEntry[] entries)
    {
        var endExclusive = Math.Min(durableTail, fromSequence + maxEntries);
        if (endExclusive <= fromSequence)
        {
            entries = Array.Empty<WalShardShippingEntry>();
            return false;
        }

        var buffer = ArrayPool<byte[]?>.Shared.Rent((int)Math.Min(endExclusive - fromSequence, ReadCacheMaxEntries));
        var count = 0;
        try
        {
            lock (_stateGate)
            {
                count = ReadCachePrefixLengthLocked(fromSequence, endExclusive);
                if (count == 0)
                {
                    entries = Array.Empty<WalShardShippingEntry>();
                    return false;
                }

                for (var i = 0; i < count; i++)
                {
                    buffer[i] = _readCacheEncoded[Slot(fromSequence + i)];
                }
            }

            entries = new WalShardShippingEntry[count];
            for (var i = 0; i < count; i++)
            {
                var bytes = buffer[i]!;
                entries[i] = new WalShardShippingEntry
                {
                    Sequence = fromSequence + i,
                    EncodedPayload = bytes.Length == 0 ? Array.Empty<byte>() : bytes.AsSpan().ToArray(),
                };
            }

            return true;
        }
        finally
        {
            buffer.AsSpan(0, count).Clear();
            ArrayPool<byte[]?>.Shared.Return(buffer);
        }
    }

    private static int Slot(long offset) => (int)(offset % ReadCacheMaxEntries);
}
