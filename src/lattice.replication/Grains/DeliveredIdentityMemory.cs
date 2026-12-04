using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Replication.Grains;

/// <summary>
/// Per-activation memory of the row identities an anti-entropy repair pass has
/// already delivered to a peer, keyed by the peer's leaf digest for the range
/// the row falls in (issue #5714).
/// </summary>
/// <remarks>
/// <para>
/// A strict-ingest receiver acknowledges a refused replicated row as accepted
/// and diverts it to its dead letters instead of storing it, so the row stays a
/// digest divergence. Without this memory every probe round would localise the
/// same leaf and re-ship the same row, with no end and no circuit-breaker trip.
/// </para>
/// <para>
/// A row is reported as already delivered only while the peer's digest for its
/// range is unchanged since the delivery: the peer accepted that exact identity
/// (key, timestamp and operation) and has not changed since, so re-shipping it
/// cannot change the peer either. Last-writer-wins apply is idempotent and dead
/// letters are identity-idempotent, so a skip never withholds a write the peer
/// could still apply. Any change to the peer's digest for a range, or a range
/// that is no longer localised, forgets what was delivered into it, which
/// returns that range to ordinary repair. The memory is bounded per peer and
/// shard; past the bound it is cleared, which costs at most one more re-ship.
/// A shard whose digests match, a departed peer and a retired shard are
/// forgotten outright, so nothing is held for a converged or vanished pair.
/// </para>
/// <para>
/// Trust: the peer digest is peer-supplied and is only ever compared for
/// equality. The most a dishonest peer can achieve by freezing its digest is to
/// stop the repair of rows it has itself already acknowledged as accepted,
/// which it could equally achieve by discarding them, so the memory grants no
/// new authority. Peers and shards come from the local topology, ranges are
/// local leaf boundaries and identities are local rows, so a peer cannot grow
/// the memory beyond its bound.
/// </para>
/// </remarks>
internal sealed class DeliveredIdentityMemory
{
    /// <summary>The default bound on identities held per (peer, shard).</summary>
    public const int DefaultMaxIdentities = 4096;

    private readonly int _maxIdentities;
    private readonly Dictionary<(string Peer, int Shard), ShardMemory> _memory = new();

    /// <summary>Creates a memory bounded to <paramref name="maxIdentities"/> per (peer, shard).</summary>
    /// <param name="maxIdentities">The bound on identities held per (peer, shard); at least one.</param>
    public DeliveredIdentityMemory(int maxIdentities = DefaultMaxIdentities)
    {
        _maxIdentities = Math.Max(1, maxIdentities);
    }

    /// <summary>
    /// Opens the memory for one repair pass over the ranges a Merkle walk
    /// localised. Forgets every range that is no longer localised and every
    /// range whose peer digest changed.
    /// </summary>
    /// <param name="peer">The diverged peer cluster id.</param>
    /// <param name="shard">The shard the walk localised.</param>
    /// <param name="ranges">The localised leaf ranges.</param>
    /// <param name="remoteDigests">The peer's digest for each range, index-aligned with <paramref name="ranges"/>.</param>
    /// <returns>A scope that answers and records deliveries for this pass.</returns>
    public Scope Begin(
        string peer,
        int shard,
        IReadOnlyList<LeafReReplayRange> ranges,
        IReadOnlyList<LeafProjectionDigest> remoteDigests)
    {
        ArgumentNullException.ThrowIfNull(peer);
        ArgumentNullException.ThrowIfNull(ranges);
        ArgumentNullException.ThrowIfNull(remoteDigests);

        // Without a digest per range the delivery cannot be tied to a peer
        // state, so nothing is remembered and nothing is skipped.
        var digestsAligned = remoteDigests.Count == ranges.Count;
        var key = (peer, shard);
        if (_memory.TryGetValue(key, out var held))
        {
            List<LeafReReplayRange>? stale = null;
            foreach (var (range, memory) in held.Ranges)
            {
                var index = digestsAligned ? IndexOf(ranges, range) : -1;
                if (index < 0 || !SameState(memory.Digest, remoteDigests[index]))
                {
                    (stale ??= []).Add(range);
                }
            }

            if (stale is not null)
            {
                foreach (var range in stale)
                {
                    held.Remove(range);
                }
            }

            if (held.Count == 0)
            {
                _memory.Remove(key);
            }
        }

        return new Scope(this, key, ranges, digestsAligned ? remoteDigests : null);
    }

    /// <summary>
    /// Forgets every delivery recorded for a peer that is no longer in
    /// <paramref name="peers"/> or a shard that is no longer in
    /// <paramref name="shards"/>, so memory never outlives a departed peer or a
    /// retired shard.
    /// </summary>
    /// <param name="peers">The current peer cluster ids.</param>
    /// <param name="shards">The current physical shard indices.</param>
    public void Retain(IReadOnlyCollection<string> peers, IReadOnlyCollection<int> shards)
    {
        ArgumentNullException.ThrowIfNull(peers);
        ArgumentNullException.ThrowIfNull(shards);
        if (_memory.Count == 0)
        {
            return;
        }

        List<(string Peer, int Shard)>? gone = null;
        foreach (var key in _memory.Keys)
        {
            if (!peers.Contains(key.Peer) || !shards.Contains(key.Shard))
            {
                (gone ??= []).Add(key);
            }
        }

        if (gone is not null)
        {
            foreach (var key in gone)
            {
                _memory.Remove(key);
            }
        }
    }

    /// <summary>Forgets every delivery recorded for <paramref name="peer"/> on <paramref name="shard"/>.</summary>
    /// <param name="peer">The peer cluster id.</param>
    /// <param name="shard">The shard.</param>
    public void Forget(string peer, int shard) => _memory.Remove((peer, shard));

    /// <summary>The number of identities held for <paramref name="peer"/> on <paramref name="shard"/>.</summary>
    /// <param name="peer">The peer cluster id.</param>
    /// <param name="shard">The shard.</param>
    /// <returns>The held identity count.</returns>
    public int Count(string peer, int shard) =>
        _memory.TryGetValue((peer, shard), out var held) ? held.Count : 0;

    private static int IndexOf(IReadOnlyList<LeafReReplayRange> ranges, LeafReReplayRange range)
    {
        for (var i = 0; i < ranges.Count; i++)
        {
            if (ranges[i].Equals(range))
            {
                return i;
            }
        }

        return -1;
    }

    private static bool SameState(LeafProjectionDigest a, LeafProjectionDigest b) =>
        a.Version == b.Version
        && a.Hash is not null
        && b.Hash is not null
        && a.Hash.AsSpan().SequenceEqual(b.Hash);

    private static Identity IdentityOf(WalRecord record) =>
        new(record.Key, record.Timestamp, record.Op, record.IsTombstone);

    /// <summary>One repair pass's view of the memory.</summary>
    internal sealed class Scope
    {
        private readonly DeliveredIdentityMemory _owner;
        private readonly (string Peer, int Shard) _key;
        private readonly IReadOnlyList<LeafReReplayRange> _ranges;
        private readonly IReadOnlyList<LeafProjectionDigest>? _digests;

        internal Scope(
            DeliveredIdentityMemory owner,
            (string Peer, int Shard) key,
            IReadOnlyList<LeafReReplayRange> ranges,
            IReadOnlyList<LeafProjectionDigest>? digests)
        {
            _owner = owner;
            _key = key;
            _ranges = ranges;
            _digests = digests;
        }

        /// <summary>
        /// Whether the peer already accepted <paramref name="record"/> under its
        /// current digest for the record's range.
        /// </summary>
        /// <param name="record">The candidate row.</param>
        /// <returns><see langword="true"/> when re-shipping the row cannot change the peer.</returns>
        public bool IsDelivered(WalRecord record)
        {
            ArgumentNullException.ThrowIfNull(record);
            return _owner._memory.TryGetValue(_key, out var held)
                && TryRangeOf(record.Key, out var range, out _)
                && held.Ranges.TryGetValue(range, out var memory)
                && memory.Identities.Contains(IdentityOf(record));
        }

        /// <summary>Records <paramref name="records"/> as accepted by the peer under its current digests.</summary>
        /// <param name="records">The rows the peer accepted.</param>
        public void Record(IReadOnlyList<WalRecord> records)
        {
            ArgumentNullException.ThrowIfNull(records);
            if (_digests is null || records.Count == 0)
            {
                return;
            }

            if (!_owner._memory.TryGetValue(_key, out var held))
            {
                held = new ShardMemory();
                _owner._memory[_key] = held;
            }

            foreach (var record in records)
            {
                if (TryRangeOf(record.Key, out var range, out var digest))
                {
                    held.Add(range, digest, IdentityOf(record));
                }
            }

            // Past the bound the whole (peer, shard) memory is dropped: the
            // worst case is one more re-ship of each row, never a lost write.
            if (held.Count > _owner._maxIdentities || held.Count == 0)
            {
                _owner._memory.Remove(_key);
            }
        }

        private bool TryRangeOf(string key, out LeafReReplayRange range, out LeafProjectionDigest digest)
        {
            if (_digests is not null)
            {
                for (var i = 0; i < _ranges.Count; i++)
                {
                    if (_ranges[i].Contains(key))
                    {
                        range = _ranges[i];
                        digest = _digests[i];
                        return true;
                    }
                }
            }

            range = default;
            digest = default;
            return false;
        }
    }

    /// <summary>The delivered ranges of one (peer, shard) with a running identity count.</summary>
    private sealed class ShardMemory
    {
        public Dictionary<LeafReReplayRange, RangeMemory> Ranges { get; } = new();

        public int Count { get; private set; }

        public void Add(LeafReReplayRange range, LeafProjectionDigest digest, Identity identity)
        {
            if (!Ranges.TryGetValue(range, out var memory))
            {
                memory = new RangeMemory(digest);
                Ranges[range] = memory;
            }

            if (memory.Identities.Add(identity))
            {
                Count++;
            }
        }

        public void Remove(LeafReReplayRange range)
        {
            if (Ranges.Remove(range, out var memory))
            {
                Count -= memory.Identities.Count;
            }
        }
    }

    /// <summary>The delivered identities of one range under one peer digest.</summary>
    internal sealed class RangeMemory(LeafProjectionDigest digest)
    {
        /// <summary>The peer digest the identities were delivered under.</summary>
        public LeafProjectionDigest Digest { get; } = digest;

        /// <summary>The delivered identities.</summary>
        public HashSet<Identity> Identities { get; } = new();
    }

    /// <summary>A delivered row identity: key, timestamp and operation.</summary>
    internal readonly record struct Identity(string Key, HybridLogicalClock Timestamp, MutationKind Op, bool IsTombstone);

    /// <summary>
    /// An <see cref="ILeafReReplaySink"/> decorator that records every batch the
    /// peer accepts in full into a <see cref="Scope"/>.
    /// </summary>
    internal sealed class RecordingSink(ILeafReReplaySink inner, Scope scope) : ILeafReReplaySink
    {
        /// <inheritdoc />
        public async ValueTask<int> ReplayAsync(
            string peer,
            string treeName,
            IReadOnlyList<WalRecord> entries,
            CancellationToken cancellationToken)
        {
            var shipped = await inner.ReplayAsync(peer, treeName, entries, cancellationToken).ConfigureAwait(false);
            if (shipped > 0 && shipped == entries.Count)
            {
                scope.Record(entries);
            }

            return shipped;
        }
    }
}
