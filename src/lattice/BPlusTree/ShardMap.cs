using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Hashing;
using System.Text;
using System.Text.Json.Serialization;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice;

/// <summary>
/// Persistent indirection layer mapping a fixed virtual shard space onto
/// physical <c>ShardRootGrain</c> indices. Keys are first hashed into a
/// virtual slot in <c>[0, VirtualShardCount)</c>, then routed to the
/// physical shard recorded for that slot in <see cref="Slots"/>.
/// <para>
/// The map decouples logical key routing from the physical shard count,
/// enabling adaptive shard splits to retarget ranges of virtual slots to
/// new physical shards without rehashing existing keys.
/// </para>
/// <para>
/// The default identity map produced by <see cref="CreateDefault"/> assigns
/// <c>Slots[i] = i % physicalShardCount</c>. When the virtual shard count is
/// an integer multiple of the physical shard count, this preserves the legacy
/// <c>XxHash32(key) % physicalShardCount</c> routing exactly.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.ShardMap)]
public sealed class ShardMap
{
    /// <summary>
    /// Backing array indexed by virtual slot; each value is a physical shard index.
    /// Length equals <see cref="VirtualShardCount"/>.
    /// </summary>
    [Id(0)]
    public int[] Slots { get; set; } = [];

    /// <summary>
    /// Monotonically increasing version stamped by the registry on every persisted
    /// shard-map update.
    /// Used by strongly-consistent scan APIs as a fast-path stability
    /// signal: when the version observed at the start of a scan equals the
    /// version observed at the end, no swap occurred during the scan and the
    /// result is trivially consistent. The default identity map produced by
    /// <see cref="CreateDefault"/> has version <c>0</c>.
    /// </summary>
    [Id(1)]
    public long Version { get; set; }

    /// <summary>
    /// The shard folds that have started and have not changed this map yet
    /// (issue #6978), or <see langword="null"/> when there is none. Routing does not read it, so
    /// <see cref="Version"/> does not move with it. A build that does not know the member drops
    /// it, and its leaves then replay as they did before.
    /// </summary>
    /// <remarks>
    /// Only the registry's row acts on a note. A map copied into another tree's row, or published
    /// by an alias change, is built from its slots and version and carries none. Marked for both
    /// JSON serializers, which skip internal members: the row is stored with System.Text.Json,
    /// the grain states that hold a map with Newtonsoft.
    /// </remarks>
    [Id(2)]
    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    [Newtonsoft.Json.JsonProperty(NullValueHandling = Newtonsoft.Json.NullValueHandling.Ignore)]
    internal ShardFoldNote[]? FoldNotes { get; set; }

    /// <summary>
    /// Lazily-computed cache of the sorted, distinct physical shard indices
    /// referenced by <see cref="Slots"/>. Recomputed on first access in any
    /// new activation; <c>[NonSerialized]</c> excludes it from the wire format.
    /// </summary>
    [NonSerialized]
    private int[]? _physicalShards;

    /// <summary>
    /// Sorted slots that count as folding into the shard of the one leaf that holds this copy of the map, although no note of a last copy says so
    /// (<see cref="WithSlotsMaybeComingBack"/>). Never sent or stored.
    /// </summary>
    [NonSerialized]
    private int[]? _maybeComingBack;

    /// <summary>Number of virtual slots in this map.</summary>
    public int VirtualShardCount => Slots.Length;

    /// <summary>
    /// Computes the virtual slot for <paramref name="key"/> by hashing it into
    /// <c>[0, virtualShardCount)</c> using the same XxHash32 function used for
    /// legacy shard routing.
    /// </summary>
    public static int GetVirtualSlot(string key, int virtualShardCount)
    {
        ArgumentNullException.ThrowIfNull(key);
        if (virtualShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");

        var maxByteCount = Encoding.UTF8.GetMaxByteCount(key.Length);
        byte[]? rented = null;
        Span<byte> buffer = maxByteCount <= 256
            ? stackalloc byte[maxByteCount]
            : (rented = ArrayPool<byte>.Shared.Rent(maxByteCount));
        try
        {
            var written = Encoding.UTF8.GetBytes(key, buffer);
            var hash = XxHash32.HashToUInt32(buffer[..written]);
            return (int)(hash % (uint)virtualShardCount);
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Resolves the physical shard index that owns <paramref name="key"/>.
    /// </summary>
    public int Resolve(string key)
    {
        ArgumentNullException.ThrowIfNull(key);
        if (Slots.Length == 0)
            throw new InvalidOperationException("Shard map is empty.");

        var slot = GetVirtualSlot(key, Slots.Length);
        return Slots[slot];
    }

    /// <summary>
    /// Whether a fold in its last copy is moving <paramref name="virtualSlot"/>, which this map
    /// still routes to the fold's donor, to <paramref name="shardIndex"/> (issue #6978).
    /// </summary>
    internal bool IsFoldingInto(int virtualSlot, int shardIndex)
    {
        if (_maybeComingBack is { } slots && Array.BinarySearch(slots, virtualSlot) >= 0) return true;
        if (FoldNotes is not { } notes) return false;
        foreach (var note in notes)
        {
            if (!note.BeforeLastCopy && note.SurvivorShardIndex == shardIndex && note.DonorShardIndex == Slots[virtualSlot]) return true;
        }

        return false;
    }

    /// <summary>
    /// The sorted slots of the folds that are bringing theirs to <paramref name="shardIndex"/> and have not started their last copy, or <see langword="null"/> if there are none (issue #7131).
    /// </summary>
    internal int[]? SlotsOfStartedFoldsInto(int shardIndex)
    {
        if (FoldNotes is not { } notes || !Array.Exists(notes, IsInto)) return null;
        var slots = new List<int>();
        for (var slot = 0; slot < Slots.Length; slot++)
        {
            if (Array.Exists(notes, note => IsInto(note) && note.DonorShardIndex == Slots[slot])) slots.Add(slot);
        }

        return slots.Count == 0 ? null : [.. slots];

        bool IsInto(ShardFoldNote note) => note.BeforeLastCopy && note.SurvivorShardIndex == shardIndex;
    }

    /// <summary>
    /// This map for a leaf that opens while <paramref name="sortedSlots"/> are on their way to it (<see cref="SlotsOfStartedFoldsInto"/>), or that has given them away and cannot tell, since the fold's coordinator may be of v10.6.0
    /// and writes no <see cref="FoldNotes"/> (issue #7131). <see cref="IsFoldingInto"/> then holds for them, and <see cref="FoldNotes"/> stay as they are.
    /// </summary>
    internal ShardMap WithSlotsMaybeComingBack(int[] sortedSlots) => new() { Slots = Slots, Version = Version, FoldNotes = FoldNotes, _maybeComingBack = sortedSlots };

    /// <summary>
    /// <see cref="FoldNotes"/> once <paramref name="slots"/> have been taken from the shards this
    /// map routes them to: a note goes with the first slot taken from its donor, because that is
    /// the fold's own change of map, or a sign that the fold is over.
    /// </summary>
    internal ShardFoldNote[]? FoldNotesAfterReassigning(int[] slots)
    {
        if (FoldNotes is not { } notes) return null;
        var kept = Array.FindAll(notes, note => !Array.Exists(slots, slot => Slots[slot] == note.DonorShardIndex));
        return kept.Length == 0 ? null : kept;
    }

    /// <summary>
    /// Returns the sorted, distinct set of physical shard indices referenced
    /// by this map. Used by enumerations that fan out across all shards.
    /// The result is memoized on first call.
    /// <para>
    /// Implementation note. The values stored in <see cref="Slots"/> are
    /// physical shard indices bounded by the tree's pinned <i>physical</i>
    /// shard count (64 by default, and at most
    /// <see cref="LatticeOptions.MaxPhysicalShardsPerTree"/> - 256 by
    /// default - under autonomic splitting), not the virtual count
    /// (default 4096) of the slot array itself. A bool-bitmap of size <c>max(Slots)+1</c> dedupes in
    /// O(Slots.Length) time and O(max+1) bytes, vs the prior
    /// <c>new HashSet&lt;int&gt;(Slots.Length)</c> which pre-allocated
    /// <c>_buckets</c> and <c>_entries</c> sized to the virtual count and
    /// cost ~80 KB per cold call. Saga prepare invokes this path with a
    /// fresh deserialised <see cref="ShardMap"/> (the per-activation cache
    /// is cleared by <c>GetRoutingAsync(forceRefresh: true)</c>), so the
    /// cold path is exercised on every saga and dominated the saga
    /// allocation profile at 68% before this change.
    /// </para>
    /// </summary>
    public IReadOnlyList<int> GetPhysicalShardIndices()
    {
        var cached = _physicalShards;
        if (cached is not null) return cached;

        var slots = Slots;
        if (slots.Length == 0)
        {
            _physicalShards = Array.Empty<int>();
            return _physicalShards;
        }

        // First pass: find the range of physical indices referenced. The
        // bitmap dedup path below is sized to max+1 and indexes the bitmap by
        // the slot value, so it is only valid when every slot is non-negative.
        // Production maps always are (CreateDefault emits i % physicalShardCount
        // and split logic emits small non-negative indices), but a negative slot
        // is reachable through the public Slots setter or a corrupt/hand-built
        // map deserialised off the wire, so it is routed to the general HashSet
        // fallback below (which dedups arbitrary ints safely) rather than
        // indexing the bitmap out of bounds.
        var max = -1;
        var min = int.MaxValue;
        for (var i = 0; i < slots.Length; i++)
        {
            var v = slots[i];
            if (v > max) max = v;
            if (v < min) min = v;
        }

        // For pathologically large indices (only possible if a future
        // caller seeds Slots with arbitrary values; the production
        // CreateDefault path and split logic always emit small physical
        // indices), fall back to a HashSet sized to the max+1 sparsity
        // bound rather than to the virtual slot count. This still
        // dominates the prior `new HashSet<int>(Slots.Length)` shape
        // when max+1 < Slots.Length. A negative slot takes the same
        // fallback, since the bitmap cannot be indexed by a negative value.
        const int StackBitmapThreshold = 256;
        const int HeapBitmapThreshold = 1 << 20; // 1 MiB worth of bytes
        if (min >= 0 && max + 1 <= HeapBitmapThreshold)
        {
            // Bool-bitmap dedup. The scan-low-to-high copy-out
            // produces a pre-sorted result, so the trailing Array.Sort
            // is elided too. Small maps stackalloc the bitmap; large
            // maps rent from the array pool.
            var bitmapLen = max + 1;
            byte[]? rented = null;
            Span<byte> bitmap = bitmapLen <= StackBitmapThreshold
                ? stackalloc byte[StackBitmapThreshold].Slice(0, bitmapLen)
                : (rented = System.Buffers.ArrayPool<byte>.Shared.Rent(bitmapLen)).AsSpan(0, bitmapLen);
            try
            {
                if (rented is not null) bitmap.Clear();
                var distinct = 0;
                for (var i = 0; i < slots.Length; i++)
                {
                    var v = slots[i];
                    if (bitmap[v] == 0)
                    {
                        bitmap[v] = 1;
                        distinct++;
                    }
                }
                var result = new int[distinct];
                var w = 0;
                for (var v = 0; v < bitmapLen; v++)
                {
                    if (bitmap[v] != 0)
                        result[w++] = v;
                }
                _physicalShards = result;
                return result;
            }
            finally
            {
                if (rented is not null)
                    System.Buffers.ArrayPool<byte>.Shared.Return(rented);
            }
        }
        else
        {
            // Fallback: cap HashSet capacity to slots.Length / 4
            // (a sparsity heuristic) rather than slots.Length, to avoid
            // the worst-case pre-allocation of the prior shape. This
            // branch is not exercised on any production code path
            // today.
            var set = new HashSet<int>(Math.Min(slots.Length, 64));
            foreach (var idx in slots)
                set.Add(idx);
            var result = new int[set.Count];
            var i = 0;
            foreach (var idx in set)
                result[i++] = idx;
            Array.Sort(result);
            _physicalShards = result;
            return result;
        }
    }

    /// <summary>
    /// Creates an identity shard map of length <paramref name="virtualShardCount"/>
    /// where <c>Slots[i] = i % physicalShardCount</c>. When
    /// <paramref name="virtualShardCount"/> is an integer multiple of
    /// <paramref name="physicalShardCount"/>, this routing is bit-for-bit
    /// equivalent to the legacy <c>hash % physicalShardCount</c> formula.
    /// <para>
    /// Callers that need a fresh, mutable map (for example to hand to
    /// the registry persist path, which mutates <see cref="Version"/>)
    /// must use this method. Read-only fallback callers should prefer
    /// <see cref="GetOrCreateDefaultShared"/> to amortise the per-call
    /// <c>int[virtualShardCount]</c> allocation across activations.
    /// </para>
    /// </summary>
    public static ShardMap CreateDefault(int virtualShardCount, int physicalShardCount)
    {
        if (virtualShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");
        if (physicalShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(physicalShardCount), "Must be greater than 0.");
        if (virtualShardCount < physicalShardCount)
            throw new ArgumentException(
                $"{nameof(virtualShardCount)} must be greater than or equal to {nameof(physicalShardCount)}.",
                nameof(virtualShardCount));

        var slots = new int[virtualShardCount];
        for (int i = 0; i < virtualShardCount; i++)
            slots[i] = i % physicalShardCount;
        return new ShardMap { Slots = slots };
    }

    /// <summary>
    /// Process-wide cache of identity <see cref="ShardMap"/> instances keyed
    /// by <c>(virtualShardCount, physicalShardCount)</c>. The identity map is
    /// fully determined by those two arguments, so a single instance can be
    /// safely shared across all read-only fallback callers. See
    /// <see cref="GetOrCreateDefaultShared"/> for the safety contract.
    /// </summary>
    private static readonly ConcurrentDictionary<(int VirtualShardCount, int PhysicalShardCount), ShardMap> SharedDefaults = new();

    /// <summary>
    /// Returns a shared, process-wide identity <see cref="ShardMap"/> for
    /// <c>(virtualShardCount, physicalShardCount)</c>, allocating it on first
    /// use and returning the same instance on every subsequent call. Use this
    /// method only for the <c>?? ShardMap.CreateDefault(...)</c> fallback
    /// shape where the returned map is consumed read-only (typical callers
    /// invoke <see cref="Resolve"/>, <see cref="GetPhysicalShardIndices"/>,
    /// or <see cref="VirtualShardCount"/>). Never pass a shared instance to
    /// the registry persist path, which mutates
    /// <see cref="Version"/>; that path must keep using
    /// <see cref="CreateDefault"/> to obtain a fresh map.
    /// <para>
    /// Sharing the instance also amortises the lazy
    /// <see cref="GetPhysicalShardIndices"/> dedup walk: the first caller
    /// populates the <c>[NonSerialized]</c> physical-shard cache and every
    /// subsequent caller observes the memoised result.
    /// </para>
    /// </summary>
    internal static ShardMap GetOrCreateDefaultShared(int virtualShardCount, int physicalShardCount)
    {
        if (virtualShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");
        if (physicalShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(physicalShardCount), "Must be greater than 0.");
        if (virtualShardCount < physicalShardCount)
            throw new ArgumentException(
                $"{nameof(virtualShardCount)} must be greater than or equal to {nameof(physicalShardCount)}.",
                nameof(virtualShardCount));

        var key = (virtualShardCount, physicalShardCount);
        if (SharedDefaults.TryGetValue(key, out var cached))
            return cached;
        return SharedDefaults.GetOrAdd(key, static k => CreateDefault(k.VirtualShardCount, k.PhysicalShardCount));
    }
}
