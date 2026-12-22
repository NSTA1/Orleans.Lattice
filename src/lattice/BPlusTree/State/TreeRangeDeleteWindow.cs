using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// The range-delete window (#6941): the refinement of one ordinary marker token the fence
/// opened over the whole key range on every shard root its deletes fan out to. While the
/// token is open, a range delete is recorded here only, not on every shard's marker, and a
/// shard root that finds the token open reads this row and projects these open ranges and
/// closes in its place.
/// </summary>
/// <remarks>
/// <para>
/// <b>The token alone holds every leaf.</b> A reader that does not know the window, or
/// finds that the fence's row does not name the token (<see cref="IntentId"/>), leaves the
/// token as it stands. So a build without this type is slower, never unsafe, and dropping
/// this field on a rewrite is safe.
/// </para>
/// <para>
/// The token's own intent is an ordinary entry of
/// <see cref="TreeRangeDeleteFenceState.Intents"/>, whose shards are the ones the token was
/// opened on and whose deadline is later than every delete's; an older fence closes it from
/// there. The deletes under the window are never in <see cref="TreeRangeDeleteFenceState.Intents"/>:
/// an older fence then answers their open check "not open", and their walks go on unstamped.
/// </para>
/// <para>
/// Every member is a public property of a concrete type so the JSON grain-storage
/// serializer round trips it too (#5579).
/// </para>
/// </remarks>
[GenerateSerializer]
[Alias(TypeAliases.TreeRangeDeleteWindow)]
internal sealed class TreeRangeDeleteWindow : IHandOffMarker
{
    /// <summary>The intent whose marker token this window refines.</summary>
    [Id(0)]
    public Guid IntentId { get; set; }

    /// <summary>The range deletes open under the window, by intent id; their shards are not recorded.</summary>
    [Id(1)]
    public Dictionary<Guid, TreeRangeDeleteIntent> Deletes { get; set; } = new();

    /// <summary>The range each open delete holds, by its own token.</summary>
    [Id(2)]
    public Dictionary<string, HandOffMarkerRange> Open { get; set; } = new(StringComparer.Ordinal);

    /// <summary>The most recent closes of deletes under the window, oldest first, each over its own range.</summary>
    [Id(3)]
    public List<HandOffClose> Closes { get; set; } = [];

    /// <summary>The per-partition maximum of the heads of every close evicted from <see cref="Closes"/>.</summary>
    [Id(4)]
    public long[] CompactedHeads { get; set; } = [];

    /// <summary>Raised on every open and close.</summary>
    [Id(5)]
    public long Sequence { get; set; }

    /// <summary>
    /// Set durably before the window's close reaches its first shard root: no delete opens
    /// under it any more, and an interrupted close is finished before another window opens.
    /// </summary>
    [Id(6)]
    public bool Closing { get; set; }

    /// <summary>
    /// When a delete last opened or closed under the window, in UTC ticks, written with that
    /// delete: what the window's idle timeout is measured from. Liveness only.
    /// </summary>
    [Id(7)]
    public long LastUsedUtcTicks { get; set; }
}
