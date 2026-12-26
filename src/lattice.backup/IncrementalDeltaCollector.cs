using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Wal;
using Orleans.Serialization;

namespace Orleans.Lattice.Backup;

/// <summary>
/// Drives the forward write-ahead-log drain for an incremental capture and streams
/// the delta to the sink. Resumes from the base backup's per-partition offsets,
/// tails every partition through the shared commit-log subscription seam (all
/// origins, maintenance-filtered, fall-off aware), scope-filters the surfaced
/// entries, and emits each drained page as a serialized
/// <see cref="LwwEntry"/> array chunk - byte-identical in shape to a full
/// capture, so the restore chain replay decodes a base and its increments through
/// one uniform path. A point set surfaces as a live entry and a point delete as a
/// tombstone entry, each carrying its full last-writer-wins envelope (value,
/// hybrid-logical-clock, expiry, origin, and version-vector).
/// <para>
/// The content digest hashes the streamed bytes alone; the capture engine folds
/// it and the base backup id into the chained backup id
/// (<see cref="BackupIdentity.Increment"/>), so two empty increments off different
/// bases never collide while an identical retry off the same base re-derives the
/// same id. The delta is never buffered whole - only one drained page is held at a time.
/// </para>
/// <para>
/// A range delete has no faithful point-keyed representation in the uniform
/// entry-array artifact (its effect depends on which keys are live at replay), so
/// when one surfaces in the delta window the collector raises
/// <see cref="RequiresFullFallback"/> and the caller captures a fresh full backup
/// instead of emitting a delta that a chain restore could not fold correctly.
/// </para>
/// <para>
/// So does a change of a counter, set or map (issue #7106). Its record holds the change and not the
/// value, and the artifact has no place for a change.
/// </para>
/// <para>
/// An atomic write's prepared writes are never copied as ordinary data (issue
/// #4589). They are staged by transaction through
/// <see cref="IncrementalSagaStaging{TEntry}"/> and resolved against the capture's
/// decision snapshot - the same #4485 decision gate a full capture resolves its
/// pending buckets against - which the caller supplies as a lookup: a committed
/// batch is emitted whole, an aborted or undecided one is left out, and an
/// undecided one holds the recorded frontier back so the next increment reads it
/// again (<see cref="NewPartitionOffsets"/>, <see cref="BlockedFloor"/>). A
/// committed batch the window does not hold whole raises
/// <see cref="RequiresSagaFallback"/>.
/// </para>
/// </summary>
internal sealed class IncrementalDeltaCollector : IWalSubscriptionHandler
{
    private readonly Serializer _serializer;
    private readonly IWalSubscriber _subscriber;
    private readonly string _treeId;
    private readonly string _consumerId;
    private readonly int _partitions;
    private readonly IReadOnlyDictionary<int, long> _baseOffsets;
    private readonly string? _startInclusive;
    private readonly string? _endExclusive;
    private readonly BackupKeyMergeMode _mergeMode;
    private readonly int _batchSize;
    private readonly Func<IReadOnlyList<Guid>, CancellationToken, Task<IReadOnlyDictionary<Guid, TxStatus>>> _resolveDecisions;
    private readonly IncrementalSagaStaging<CapturedWrite> _staging = new();

    private readonly IncrementalHash _hasher;
    private readonly List<BackupKeyDescriptor> _keyDescriptors = new();
    private readonly Dictionary<string, long> _perOriginHighWater = new(StringComparer.Ordinal);
    private readonly Dictionary<int, long> _maxAdvanced = new();
    private readonly List<LwwEntry> _pending = new();

    private long _byteLength;
    private int _chunkCount;
    private string? _contentHash;

    // The tree's own resolved origin, as WalCommitLogWriter stamped it onto an
    // own write's record (issue #5529).
    private readonly string? _localOrigin;
    private HybridLogicalClock _highestHlc = HybridLogicalClock.Zero;

    /// <summary>Initializes a new <see cref="IncrementalDeltaCollector"/>.</summary>
    public IncrementalDeltaCollector(
        Serializer serializer,
        IWalSubscriber subscriber,
        string treeId,
        string consumerId,
        int partitions,
        IReadOnlyDictionary<int, long> baseOffsets,
        string? startInclusive,
        string? endExclusive,
        BackupKeyMergeMode mergeMode,
        int batchSize,
        Func<IReadOnlyList<Guid>, CancellationToken, Task<IReadOnlyDictionary<Guid, TxStatus>>> resolveDecisions,
        IReadOnlyList<Guid>? baseUndecided = null,
        string? localOriginClusterId = null)
    {
        _localOrigin = localOriginClusterId;
        ArgumentNullException.ThrowIfNull(resolveDecisions);
        _staging.TrackBaseUndecided(baseUndecided);
        _serializer = serializer;
        _subscriber = subscriber;
        _treeId = treeId;
        _consumerId = consumerId;
        _partitions = partitions;
        _baseOffsets = baseOffsets;
        _startInclusive = startInclusive;
        _endExclusive = endExclusive;
        _mergeMode = mergeMode;
        _batchSize = batchSize;
        _resolveDecisions = resolveDecisions;

        // The content digest hashes only the streamed artifact bytes, so the restore
        // integrity gate (which re-hashes the artifact alone) reproduces it exactly.
        // The backup id is derived from it separately (BackupIdentity), keeping the
        // digest a pure hash of the payload.
        _hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
    }

    /// <summary>The per-key descriptors captured, in drain order.</summary>
    public IReadOnlyList<BackupKeyDescriptor> KeyDescriptors => _keyDescriptors;

    /// <summary>The per-origin causal high-water of the captured delta.</summary>
    public IReadOnlyDictionary<string, long> PerOriginHighWater => _perOriginHighWater;

    /// <summary>The total serialized byte length streamed to the sink.</summary>
    public long ByteLength => _byteLength;

    /// <summary>The number of chunks (drained pages) streamed to the sink.</summary>
    public int ChunkCount => _chunkCount;

    /// <summary>The highest hybrid-logical-clock read across the drain (surfaced or not).</summary>
    public HybridLogicalClock HighestHlc => _highestHlc;

    /// <summary>
    /// <c>true</c> when the WAL trimmed past the base resume point mid-drain, so the
    /// caller must fall back to a fresh full backup rather than emit a torn increment.
    /// </summary>
    public bool FellOffLog { get; private set; }

    /// <summary>
    /// <c>true</c> when a range delete, or a change of a CRDT value, surfaced in the delta
    /// window. Neither can be faithfully replayed from the uniform point-keyed entry artifact,
    /// so the caller falls back to a fresh full backup instead of a delta.
    /// </summary>
    public bool RequiresFullFallback { get; private set; }

    /// <summary>What <see cref="RequiresFullFallback"/> was raised for.</summary>
    public string? FullFallbackReason { get; private set; }

    /// <summary>
    /// <see langword="true"/> when the window holds a committed atomic write whose
    /// prepared writes it does not cover - some precede the base's frontier - so a
    /// delta cannot hold the batch whole and the caller falls back to a fresh full
    /// backup (issue #4589).
    /// </summary>
    public bool RequiresSagaFallback { get; private set; }

    /// <summary>
    /// The lowest timestamp of an atomic write the increment held back (undecided,
    /// or committed with shard terminals still to come), which the caller reports
    /// as the WAL blocked floor so the held entries stay readable by the next
    /// increment; <see langword="null"/> when nothing is held. Available after
    /// <see cref="StreamAsync"/> has been fully enumerated.
    /// </summary>
    public HybridLogicalClock? BlockedFloor => _staging.BlockedFloor;

    /// <summary>
    /// The atomic writes the base held as undecided that are still undecided at this
    /// increment's decision snapshot, which the increment's manifest hands on to the
    /// next increment (issue #4589). Available after <see cref="StreamAsync"/> has
    /// been fully enumerated.
    /// </summary>
    public IReadOnlyList<Guid> CarriedUndecided => _staging.CarriedUndecided;

    /// <summary>
    /// The lowercase hexadecimal SHA-256 content address of the streamed delta bytes
    /// alone. This is what the restore integrity gate re-hashes, so it is recorded on
    /// the content descriptor. Available only after <see cref="StreamAsync"/> has been
    /// fully enumerated.
    /// </summary>
    public string ContentHash =>
        _contentHash ?? throw new InvalidOperationException(
            "The content hash is not available until the delta stream has been fully drained.");

    /// <inheritdoc />
    public void OnEntry(in WalSubscriptionEntry entry)
    {
        var mutation = entry.Mutation;

        // Tombstone-reap compaction marks carry no key-value to restore; the
        // subscriber already skips maintenance-category entries.
        if (mutation.Kind == MutationKind.Tombstone)
        {
            return;
        }

        // Saga terminal marks carry no key-value either, but they settle the
        // transaction's staged prepares.
        if (mutation.Kind is MutationKind.TxCommit or MutationKind.TxAbort)
        {
            _staging.TryStage(mutation, entry.Partition, entry.Offset, emitted: null);
            return;
        }

        if (mutation.Kind == MutationKind.DeleteRange)
        {
            // A range delete that overlaps the scope forces a full-backup fallback:
            // the uniform point-keyed entry artifact cannot encode a range whose
            // replay effect depends on which keys are live at fold time.
            if (RangeIntersectsScope(mutation))
            {
                RequireFull("a range delete surfaced in the delta window");
            }

            return;
        }

        if (!KeyInScope(mutation.Key))
        {
            // An out-of-scope prepare still counts towards its batch's completeness.
            _staging.TryStage(mutation, entry.Partition, entry.Offset, emitted: null);
            return;
        }

        // Before staging: a batch commits its changes later, but holds them the same way.
        if (mutation.Kind == MutationKind.Set && (mutation.Value is null || mutation.Delta is not null))
        {
            RequireFull("a change of a counter, set or map surfaced in the delta window");
            return;
        }

        // An own write's record carries the tree's resolved origin (the local
        // cluster id on a replicated tree), while its row - and so a full backup -
        // stores no origin. Route it through the core's WAL-to-row seam so an
        // increment records own writes exactly as a full backup does (#5529).
        var origin = BackupChainFrontier.NormalizeOrigin(
            LatticeRowOrigin.FromRecord(mutation.OriginClusterId, _localOrigin));

        // The WAL mutation carries the authoring merge mode per record, so the
        // incremental path reads the true per-key mode directly - no durable
        // snapshot discriminator needed. A CRDT-mode record labels its key
        // Crdt; a plain last-writer-wins record (Mode == LwwRegister) carries no
        // per-key mode and falls back to the declared tree mode, matching the
        // full-capture fallback.
        var perKeyMode = mutation.Mode != LatticeMergeMode.LwwRegister
            ? (LatticeMergeMode?)mutation.Mode
            : null;

        var lww = new LwwEntry
        {
            Key = mutation.Key,
            Value = mutation.Kind == MutationKind.Delete ? null : mutation.Value,
            Timestamp = mutation.Timestamp,
            IsTombstone = mutation.Kind == MutationKind.Delete,
            ExpiresAtTicks = mutation.ExpiresAtTicks,
            OriginClusterId = origin,
            VectorClock = mutation.VectorClock,
            MergeMode = perKeyMode,
        };
        var write = new CapturedWrite(lww, perKeyMode is not null ? BackupKeyMergeMode.Crdt : _mergeMode, origin);

        // A saga's prepared write is staged until its transaction is resolved
        // against the decision snapshot; only an ordinary write is emitted now.
        if (_staging.TryStage(mutation, entry.Partition, entry.Offset, write))
        {
            return;
        }

        Emit(write);
    }

    private void RequireFull(string reason)
    {
        RequiresFullFallback = true;
        FullFallbackReason ??= reason;
    }

    private void Emit(CapturedWrite write)
    {
        _pending.Add(write.Entry);

        if (!string.IsNullOrEmpty(write.Entry.Key))
        {
            _keyDescriptors.Add(new BackupKeyDescriptor(write.Entry.Key, write.DescriptorMode, write.Origin));
        }

        if (write.Origin is { } originId)
        {
            BackupChainFrontier.Observe(_perOriginHighWater, originId, write.Entry.Timestamp.WallClockTicks);
        }
    }

    /// <summary>
    /// Looks the newly staged transactions up in the decision snapshot and emits
    /// every committed batch the window now holds whole.
    /// </summary>
    private async Task ResolveStagedAsync(CancellationToken cancellationToken)
    {
        var txIds = _staging.TakeUnresolved();
        if (txIds.Count > 0)
        {
            var decisions = await _resolveDecisions(txIds, cancellationToken).ConfigureAwait(false);
            _staging.ApplyDecisions(txIds, decisions);
        }

        var committed = new List<CapturedWrite>();
        _staging.DrainCommitted(committed);
        foreach (var write in committed)
        {
            Emit(write);
        }
    }

    /// <summary>
    /// The new per-partition next-offset (head) frontier reached by the drain,
    /// keyed by partition index. Partitions that surfaced no new entries carry the
    /// base offset forward so the next increment resumes cleanly. A partition that
    /// holds an entry of an atomic write the increment held back (issue #4589) resumes
    /// at that entry instead, so the next increment reads the batch again. Available
    /// after <see cref="StreamAsync"/> has been fully enumerated.
    /// </summary>
    public IReadOnlyDictionary<int, long> NewPartitionOffsets()
    {
        var held = _staging.HeldOffsets;
        var offsets = new Dictionary<int, long>(_partitions);
        for (var partition = 0; partition < _partitions; partition++)
        {
            var next = _maxAdvanced.TryGetValue(partition, out var advanced)
                ? advanced + 1
                : _baseOffsets.GetValueOrDefault(partition, 0L);
            if (held.TryGetValue(partition, out var heldAt) && heldAt < next)
            {
                next = heldAt;
            }

            offsets[partition] = next;
        }

        return offsets;
    }

    /// <summary>
    /// Drains the WAL forward from the base offsets, yielding each drained page's
    /// serialized delta bytes. Finalizes <see cref="ContentHash"/> when the WAL is
    /// fully caught up (or on fall-off / range-delete fallback).
    /// </summary>
    /// <param name="cancellationToken">Cancels the drain.</param>
    public async IAsyncEnumerable<ReadOnlyMemory<byte>> StreamAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // Checkpoint semantics: a checkpoint is the last applied offset, so the
        // base head H resumes at checkpoint H-1 (H=0 resumes at -1, i.e. the
        // start of the WAL).
        var checkpoints = new Dictionary<int, long>(_partitions);
        for (var partition = 0; partition < _partitions; partition++)
        {
            checkpoints[partition] = _baseOffsets.GetValueOrDefault(partition, 0L) - 1;
        }

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            _pending.Clear();

            var context = new WalSubscriptionContext(_treeId, _consumerId, _partitions, checkpoints)
            {
                BatchSize = _batchSize,
                MaintenancePolicy = WalMaintenancePolicy.Skip,
                // The caller owns the WAL pin (a fixed floor at the base frontier
                // during the drain, advanced to the increment frontier after), so
                // the per-pass forward-advancing pin is disabled here to avoid
                // self-inflicting a fall-off on a lagging partition.
                PinWal = false,
            };

            var result = await _subscriber.DrainAsync(context, this, cancellationToken).ConfigureAwait(false);

            if (result.FellOffLog)
            {
                FellOffLog = true;
                break;
            }

            if (result.HighestTimestamp > _highestHlc)
            {
                _highestHlc = result.HighestTimestamp;
            }

            foreach (var (partition, offset) in result.AdvancedOffsets)
            {
                checkpoints[partition] = offset;
                if (!_maxAdvanced.TryGetValue(partition, out var current) || offset > current)
                {
                    _maxAdvanced[partition] = offset;
                }
            }

            await ResolveStagedAsync(cancellationToken).ConfigureAwait(false);

            if (_pending.Count > 0)
            {
                var page = _pending.ToArray();
                var bytes = _serializer.SerializeToArray(page);
                _hasher.AppendData(bytes);
                _byteLength += bytes.Length;
                _chunkCount++;
                yield return bytes;
            }

            // A record the artifact cannot hold means the whole capture is abandoned for
            // a full backup; stop draining and let the caller fall back.
            if (RequiresFullFallback)
            {
                break;
            }

            if (result.EntriesRead == 0)
            {
                // Caught up: settle the staged transactions. A committed batch the
                // window does not hold whole abandons the delta for a full backup.
                _staging.Finish();
                RequiresSagaFallback = _staging.RequiresFullFallback;
                break;
            }
        }

        _contentHash = BackupContentHash.ToHexLowerAndReset(_hasher);
        _hasher.Dispose();
    }

    private bool RangeIntersectsScope(in LatticeMutation mutation)
    {
        // A range delete intersects the scope when its half-open range
        // [Key, EndExclusiveKey) overlaps the scope range [start, end).
        var rangeStart = mutation.Key;
        var rangeEnd = mutation.EndExclusiveKey;
        var startsBeforeScopeEnd = _endExclusive is null
            || string.CompareOrdinal(rangeStart, _endExclusive) < 0;
        var endsAfterScopeStart = _startInclusive is null
            || rangeEnd is null
            || string.CompareOrdinal(rangeEnd, _startInclusive) > 0;
        return startsBeforeScopeEnd && endsAfterScopeStart;
    }

    private bool KeyInScope(string key)
    {
        if (_startInclusive is not null && string.CompareOrdinal(key, _startInclusive) < 0)
        {
            return false;
        }
        if (_endExclusive is not null && string.CompareOrdinal(key, _endExclusive) >= 0)
        {
            return false;
        }
        return true;
    }
}
