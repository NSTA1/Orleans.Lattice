using System.Buffers;
using Microsoft.Win32.SafeHandles;

namespace Orleans.Lattice.Storage.File;

/// <summary>
/// Compaction: rewriting the shard's live entries into a fresh segment file
/// and swapping it in, which is the only way the file provider returns the
/// space of trimmed entries.
/// </summary>
/// <remarks>
/// <para>
/// A compaction copies every live payload, so its cost grows with the shard's
/// live bytes, not its dead ones. It used to run whole under the shard gate and
/// on the calling thread, so every append and read on the shard waited for the
/// entire copy and fsync, and the call that triggered it (a WAL GC pass, or the
/// WAL grain's own activation or resync) was blocked for as long (issue #6905).
/// </para>
/// <para>
/// None of that work needs to exclude appenders. Records already in the log
/// are immutable, and an append only ever writes at or above the current end
/// of the file, wherever its offsets fall in the index. So a compaction runs in
/// four steps, and only short, bounded sections of them hold the gate:
/// </para>
/// <list type="number">
/// <item><description><b>Snapshot</b> (gate held): copy the index and record
/// the file's end and trim watermark. This copies the in-memory index and does
/// no I/O.</description></item>
/// <item><description><b>Copy</b> (no gate, on the thread pool): write every
/// snapshot entry to the compaction target, then its commit and trim records,
/// and flush it - the same records, in the same order, that the inline rewrite
/// wrote.</description></item>
/// <item><description><b>Catch up</b> (gate held only to list the entries):
/// while more than <see cref="CatchUpThresholdBytes"/> has been appended since
/// the last copy, copy and flush the entries appended since, as one more
/// committed batch, outside the gate. Without it the entries appended during
/// the copy - whose number grows with the copy's duration, and so with the
/// live bytes - would all be copied and flushed inside the swap. At most
/// <see cref="MaxCatchUpRounds"/> rounds run, so a writer that outpaces the
/// copy cannot postpone the swap indefinitely.</description></item>
/// <item><description><b>Swap</b> (gate held): copy the entries appended since
/// the last catch-up as one more committed batch, write the current watermark
/// if a trim moved it, flush, replace the log and remap the index. With no
/// concurrent append or trim this step writes nothing, and the rewritten file
/// is byte-identical to the one the inline rewrite produced. The replaced log
/// is first given a second name where the file system allows
/// (<see cref="IFileWalFileSystem.TryRetainLog"/>), so the replace only removes
/// a name and the old file's space is freed after the gate is released, rather
/// than inside it at a cost that grows with the old file.</description></item>
/// </list>
/// <para>
/// The calls that trigger a compaction still complete only once the rewritten
/// log has replaced the old one and the old one's space is freed, so
/// everything a caller could observe after awaiting them - the physical size,
/// the dead bytes, the compaction counters - is what it was. What changes is
/// that the returned task is no longer already complete, and that the shard
/// serves appends and reads while the copy runs.
/// </para>
/// <para>
/// Crash safety is unchanged. The target is flushed before it replaces the
/// log, the replace is a single atomic move, and the live log keeps its name
/// throughout, so a crash at any point leaves the old or the new log in place
/// for recovery to read as before. A stale target or retained name left by a
/// crash is removed by the next compaction and never read.
/// </para>
/// </remarks>
internal sealed partial class FileWalShard
{
    /// <summary>
    /// Bytes appended since the last copy below which the swap copies them
    /// itself rather than running another catch-up round.
    /// </summary>
    internal const long CatchUpThresholdBytes = 256 * 1024;

    /// <summary>The most catch-up rounds one compaction runs before it swaps.</summary>
    internal const int MaxCatchUpRounds = 4;

    /// <summary>
    /// Claims the compaction slot if it is free and snapshots the log in the
    /// same critical section, so the compaction acts on exactly the state the
    /// policy decision read. Returns <see langword="null"/> when another
    /// compaction holds the slot. Called with the gate held.
    /// </summary>
    private CompactionPass? TryBeginCompaction(CompactionTrigger trigger)
    {
        if (!_compactionSlot.Wait(0))
        {
            return null;
        }

        try
        {
            return BeginCompaction(trigger);
        }
        catch
        {
            _compactionSlot.Release();
            throw;
        }
    }

    /// <summary>
    /// Takes the snapshot a compaction copies. Called with the gate and the
    /// compaction slot held.
    /// </summary>
    private CompactionPass BeginCompaction(CompactionTrigger trigger)
    {
        var count = _entries.Count;
        var snapshot = ArrayPool<IndexEntry>.Shared.Rent(count);
        _entries.CopyTo(0, snapshot, 0, count);
        return new CompactionPass(
            trigger,
            snapshot,
            count,
            _writePosition,
            _trimWatermark,
            _stream!.SafeFileHandle,
            _fileSystem,
            _logPath,
            _options.FlushToDisk);
    }

    /// <summary>
    /// Runs a compaction that an evaluation admitted, completing once the
    /// rewritten log has replaced the old one. <paramref name="pass"/> is the
    /// snapshot taken with the decision, or <see langword="null"/> when another
    /// compaction held the slot at the time.
    /// </summary>
    private async Task CompactAsync(CompactionTrigger trigger, CompactionPass? pass, CancellationToken cancellationToken)
    {
        pass ??= await BeginCompactionAfterInFlightAsync(trigger, cancellationToken).ConfigureAwait(false);
        if (pass is null)
        {
            return;
        }

        try
        {
            // Off the caller's thread as well as outside the gate: the caller
            // may be a grain turn, and the copy is synchronous file I/O. From
            // here the compaction is no longer cancellable.
            await Task.Run(pass.CopySnapshot).ConfigureAwait(false);

            for (var round = 0; ; round++)
            {
                var swapped = false;
                await _gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                try
                {
                    // A write whose rollback failed while the copy ran
                    // fail-stopped the shard. The log's tail is then of
                    // unknown fate, so nothing is copied from it or swapped
                    // in over it.
                    EnsureLoaded();
                    if (round == MaxCatchUpRounds || !pass.TryCollectCatchUp(_entries, _writePosition))
                    {
                        CompleteCompaction(pass);
                        swapped = true;
                    }
                }
                finally
                {
                    _gate.Release();
                }

                if (swapped)
                {
                    break;
                }

                await Task.Run(pass.CopyCatchUp).ConfigureAwait(false);
            }

            pass.DeleteRetainedLog();
        }
        finally
        {
            pass.Dispose();
            _compactionSlot.Release();
        }
    }

    /// <summary>
    /// Waits for the compaction in flight, then applies the decision again to
    /// the state it left. That compaction reclaimed the dead bytes this
    /// evaluation counted, so the policy usually declines now; it admits
    /// another only for what was trimmed while the first one copied. The
    /// caller's token is observed only until this call starts I/O of its own.
    /// </summary>
    private async Task<CompactionPass?> BeginCompactionAfterInFlightAsync(
        CompactionTrigger trigger,
        CancellationToken cancellationToken)
    {
        await _compactionSlot.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                EnsureLoaded();
                CompactionTrigger? admitted;
                if (trigger == CompactionTrigger.Reconcile)
                {
                    admitted = _deadBytes > 0 ? CompactionTrigger.Reconcile : null;
                }
                else
                {
                    admitted = CompactionPolicyAdmits();
                }

                if (admitted is { } again)
                {
                    return BeginCompaction(again);
                }
            }
            finally
            {
                _gate.Release();
            }
        }
        catch
        {
            _compactionSlot.Release();
            throw;
        }

        _compactionSlot.Release();
        return null;
    }

    /// <summary>
    /// The swap step: brings the compaction target up to the live index,
    /// replaces the log with it, and remaps the index. Called with the gate
    /// and the compaction slot held, on a loaded shard that is not
    /// fail-stopped.
    /// </summary>
    private void CompleteCompaction(CompactionPass pass)
    {
        pass.LimitReads(_writePosition);
        var count = _entries.Count;
        var positions = ArrayPool<long>.Shared.Rent(count);
        try
        {
            var snapshot = pass.Snapshot;
            var next = 0;
            var appended = 0;
            var stillDeadBytes = 0L;
            var stillDeadEntries = 0L;
            var caughtUpLiveBytes = 0L;
            var caughtUpLiveEntries = 0L;
            for (var i = 0; i < count; i++)
            {
                var entry = _entries[i];
                if (entry.Position >= pass.CopiedEnd)
                {
                    // Appended since the last copy. Its record lies at or above
                    // the copied end, wherever its offset falls.
                    positions[i] = pass.CopyRecord(entry);
                    appended++;
                    continue;
                }

                if (entry.Position >= pass.SnapshotEnd)
                {
                    positions[i] = pass.CaughtUpPosition(entry.Offset);
                    caughtUpLiveBytes += entry.PayloadLength;
                    caughtUpLiveEntries++;
                    continue;
                }

                // Entries leave the index only by being trimmed, so every
                // snapshot entry skipped here was trimmed while the copy ran:
                // it is in the target, at or below the watermark, so dead.
                while (snapshot[next].Offset != entry.Offset)
                {
                    stillDeadBytes += snapshot[next].PayloadLength;
                    stillDeadEntries++;
                    next++;
                }

                positions[i] = pass.NewPositions[next++];
            }

            for (; next < pass.Count; next++)
            {
                stillDeadBytes += snapshot[next].PayloadLength;
                stillDeadEntries++;
            }

            // Likewise every caught-up entry no longer in the index.
            stillDeadBytes += pass.CaughtUpBytes - caughtUpLiveBytes;
            stillDeadEntries += pass.CaughtUpEntries - caughtUpLiveEntries;

            var watermarkMoved = _trimWatermark > pass.SnapshotWatermark;
            if (appended > 0)
            {
                pass.AppendCommit(appended);
            }

            if (watermarkMoved)
            {
                pass.AppendTrim(_trimWatermark);
            }

            if (appended > 0 || watermarkMoved)
            {
                pass.FlushTarget();
            }

            var newWritePosition = pass.Length;
            pass.CloseTarget();

            var reclaimed = _deadBytes - stillDeadBytes;
            _stream!.Dispose();
            pass.RetainLog();
            _fileSystem.ReplaceLog(pass.TargetPath, _logPath);
            _stream = _fileSystem.OpenLog(_logPath);

            for (var i = 0; i < count; i++)
            {
                _entries[i] = _entries[i] with { Position = positions[i] };
            }

            _writePosition = newWritePosition;
            _deadBytes = stillDeadBytes;
            _deadEntries = stillDeadEntries;
            RecordCompaction(pass.Trigger, reclaimed);
        }
        finally
        {
            ReturnToPool(positions);
        }
    }

    private static void ReturnToPool<T>(T[] array)
    {
        if (array.Length > 0)
        {
            ArrayPool<T>.Shared.Return(array);
        }
    }

    /// <summary>
    /// One compaction's state across its steps: the index snapshot it copies,
    /// the target file it builds, and the pooled buffers that move the bytes
    /// between them.
    /// </summary>
    /// <remarks>
    /// The live log is read with positional reads on its handle
    /// (<see cref="RandomAccess"/>), not through the shard's
    /// <see cref="FileStream"/>, which is what lets the copy run while appends
    /// write through that stream: a positional read neither uses nor moves the
    /// stream's position. Reads never reach past a bound taken under the gate,
    /// so they never see bytes an append is still writing. A second handle is
    /// not an option, because the log is opened <see cref="FileShare.None"/>.
    /// Payloads are read through a 1 MiB window and records are written
    /// through a 1 MiB buffer, so the copy issues a read and a write per
    /// mebibyte rather than one of each per entry, and allocates nothing per
    /// entry.
    /// </remarks>
    private sealed class CompactionPass : IDisposable
    {
        private const int BufferBytes = 1024 * 1024;

        private readonly SafeFileHandle _log;
        private readonly IFileWalFileSystem _fileSystem;
        private readonly bool _flushToDisk;
        private readonly string _logPath;
        private readonly string _retainedPath;
        private FileStream? _target;
        private long _readLimit;
        private byte[] _window = Array.Empty<byte>();
        private long _windowStart;
        private int _windowLength;
        private byte[] _output = Array.Empty<byte>();
        private int _buffered;
        private List<IndexEntry>? _catchUp;
        private long _catchUpEnd;
        private Dictionary<long, long>? _caughtUpPositions;
        private bool _logRetained;
        private bool _disposed;

        internal CompactionPass(
            CompactionTrigger trigger,
            IndexEntry[] snapshot,
            int count,
            long snapshotEnd,
            long snapshotWatermark,
            SafeFileHandle log,
            IFileWalFileSystem fileSystem,
            string logPath,
            bool flushToDisk)
        {
            Trigger = trigger;
            Snapshot = snapshot;
            Count = count;
            SnapshotEnd = snapshotEnd;
            CopiedEnd = snapshotEnd;
            SnapshotWatermark = snapshotWatermark;
            TargetPath = logPath + ".compacting";
            NewPositions = ArrayPool<long>.Shared.Rent(count);
            _log = log;
            _fileSystem = fileSystem;
            _logPath = logPath;
            _retainedPath = logPath + ".retired";
            _flushToDisk = flushToDisk;
            _readLimit = snapshotEnd;
        }

        internal CompactionTrigger Trigger { get; }

        /// <summary>The index at the snapshot, in its first <see cref="Count"/> elements.</summary>
        internal IndexEntry[] Snapshot { get; }

        internal int Count { get; }

        /// <summary>The log's end at the snapshot; every snapshot record lies below it.</summary>
        internal long SnapshotEnd { get; }

        /// <summary>
        /// The log position below which every record still in the index has
        /// been copied: the snapshot's end, raised by each catch-up round.
        /// </summary>
        internal long CopiedEnd { get; private set; }

        internal long SnapshotWatermark { get; }

        /// <summary>The target payload position of each snapshot entry, once copied.</summary>
        internal long[] NewPositions { get; }

        internal string TargetPath { get; }

        /// <summary>Bytes appended to the target so far, buffered or written.</summary>
        internal long Length { get; private set; }

        /// <summary>Payload bytes copied by catch-up rounds.</summary>
        internal long CaughtUpBytes { get; private set; }

        /// <summary>Entries copied by catch-up rounds.</summary>
        internal long CaughtUpEntries { get; private set; }

        /// <summary>
        /// The copy step. Touches no shard state: everything it reads was
        /// captured by the snapshot, and the log bytes it reads are immutable.
        /// </summary>
        internal void CopySnapshot()
        {
            // A name retained by a compaction that crashed before deleting it.
            // If it cannot be deleted, retaining fails and the swap falls back
            // to a plain replace.
            TryDeleteRetainedLog();
            _target = _fileSystem.CreateCompactionTarget(TargetPath);
            for (var i = 0; i < Count; i++)
            {
                NewPositions[i] = CopyRecord(Snapshot[i]);
            }

            AppendCommit(Count);
            if (SnapshotWatermark >= 0)
            {
                AppendTrim(SnapshotWatermark);
            }

            FlushTarget();
        }

        /// <summary>
        /// Lists the entries appended since the last copy, for
        /// <see cref="CopyCatchUp"/> to copy outside the gate, when they amount
        /// to at least <see cref="CatchUpThresholdBytes"/>. Returns
        /// <see langword="false"/>, listing nothing, when they do not. Called
        /// with the gate held.
        /// </summary>
        internal bool TryCollectCatchUp(List<IndexEntry> entries, long writePosition)
        {
            if (writePosition - CopiedEnd < CatchUpThresholdBytes)
            {
                return false;
            }

            _catchUp ??= new List<IndexEntry>();
            _catchUp.Clear();
            foreach (var entry in entries)
            {
                if (entry.Position >= CopiedEnd)
                {
                    _catchUp.Add(entry);
                }
            }

            _catchUpEnd = writePosition;
            return true;
        }

        /// <summary>
        /// Copies and flushes the entries <see cref="TryCollectCatchUp"/>
        /// listed, as one committed batch, outside the gate. The records lie
        /// below the end of the log taken with the list, so they are complete
        /// and immutable.
        /// </summary>
        internal void CopyCatchUp()
        {
            LimitReads(_catchUpEnd);
            if (_catchUp!.Count > 0)
            {
                _caughtUpPositions ??= new Dictionary<long, long>();
                foreach (var entry in _catchUp)
                {
                    _caughtUpPositions[entry.Offset] = CopyRecord(entry);
                    CaughtUpBytes += entry.PayloadLength;
                    CaughtUpEntries++;
                }

                AppendCommit(_catchUp.Count);
                FlushTarget();
            }

            CopiedEnd = _catchUpEnd;
        }

        /// <summary>The target payload position of an entry a catch-up round copied.</summary>
        internal long CaughtUpPosition(long offset)
        {
            if (_caughtUpPositions is not null && _caughtUpPositions.TryGetValue(offset, out var position))
            {
                return position;
            }

            throw new InvalidOperationException(
                $"Compaction of '{_logPath}' found offset {offset} in the copied range, but no catch-up round copied it.");
        }

        /// <summary>Allows reads up to <paramref name="readLimit"/>, discarding the window.</summary>
        internal void LimitReads(long readLimit)
        {
            _readLimit = readLimit;
            _windowLength = 0;
        }

        /// <summary>
        /// Appends a data record for <paramref name="entry"/>, read from the
        /// live log, and returns its payload's position in the target.
        /// </summary>
        internal long CopyRecord(in IndexEntry entry)
        {
            var payload = ReadLog(entry.Position, entry.PayloadLength);
            var payloadPosition = Length + FileWalRecordFormat.DataPayloadOffset;
            var destination = Reserve(FileWalRecordFormat.DataRecordLength(entry.PayloadLength));
            Advance(FileWalRecordFormat.WriteDataRecord(destination, entry.Offset, payload));
            return payloadPosition;
        }

        internal void AppendCommit(int count) =>
            Advance(FileWalRecordFormat.WriteCommitRecord(Reserve(FileWalRecordFormat.CommitRecordLength), count));

        internal void AppendTrim(long throughOffsetInclusive) =>
            Advance(FileWalRecordFormat.WriteTrimRecord(Reserve(FileWalRecordFormat.TrimRecordLength), throughOffsetInclusive));

        internal void FlushTarget()
        {
            WriteBuffered();
            _target!.Flush(_flushToDisk);
        }

        /// <summary>Closes the target, which must be flushed, so it can replace the log.</summary>
        internal void CloseTarget()
        {
            _target?.Dispose();
            _target = null;
        }

        /// <summary>
        /// Gives the closed log a second name where the file system allows, so
        /// replacing it frees nothing. Called with the gate held.
        /// </summary>
        internal void RetainLog() => _logRetained = _fileSystem.TryRetainLog(_logPath, _retainedPath);

        /// <summary>
        /// Frees the replaced log's space, outside the gate. Best effort: the
        /// log has already been replaced, so a name that cannot be deleted now
        /// costs only disk space, and the next compaction deletes it before it
        /// retains a log of its own.
        /// </summary>
        internal void DeleteRetainedLog()
        {
            if (_logRetained)
            {
                TryDeleteRetainedLog();
            }
        }

        private void TryDeleteRetainedLog()
        {
            try
            {
                _fileSystem.DeleteRetainedLog(_retainedPath);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
            }
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            CloseTarget();
            ReturnToPool(Snapshot);
            ReturnToPool(NewPositions);
            ReturnToPool(_window);
            ReturnToPool(_output);
        }

        private ReadOnlySpan<byte> ReadLog(long position, int length)
        {
            if (length == 0)
            {
                return default;
            }

            if (position < _windowStart || position + length > _windowStart + _windowLength)
            {
                FillWindow(position, length);
            }

            return _window.AsSpan((int)(position - _windowStart), length);
        }

        private void FillWindow(long position, int length)
        {
            var available = _readLimit - position;
            if (available < length)
            {
                throw new InvalidOperationException(
                    $"Compaction of '{_logPath}' was asked to read {length} bytes at position {position}, "
                    + $"past the {_readLimit} bytes it may read.");
            }

            var size = (int)Math.Min(Math.Max(length, BufferBytes), available);
            _windowLength = 0;
            if (_window.Length < size)
            {
                ReturnToPool(_window);
                _window = Array.Empty<byte>();
                _window = ArrayPool<byte>.Shared.Rent(size);
            }

            var filled = 0;
            while (filled < size)
            {
                var read = RandomAccess.Read(_log, _window.AsSpan(filled, size - filled), position + filled);
                if (read == 0)
                {
                    throw new EndOfStreamException(
                        $"The log ended at position {position + filled} while compaction was copying records below {_readLimit}.");
                }

                filled += read;
            }

            _windowStart = position;
            _windowLength = size;
        }

        private Span<byte> Reserve(int length)
        {
            if (_output.Length - _buffered < length)
            {
                WriteBuffered();
                if (_output.Length < length)
                {
                    ReturnToPool(_output);
                    _output = Array.Empty<byte>();
                    _output = ArrayPool<byte>.Shared.Rent(Math.Max(length, BufferBytes));
                }
            }

            return _output.AsSpan(_buffered, length);
        }

        private void Advance(int written)
        {
            _buffered += written;
            Length += written;
        }

        private void WriteBuffered()
        {
            if (_buffered > 0)
            {
                _target!.Write(_output, 0, _buffered);
                _buffered = 0;
            }
        }
    }
}
