using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// A shard root's answer to a commit that carries values: whether it stored them, and which shard
/// needs the values of the slots it does not keep (issue #6991).
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.TxTerminalAnswer)]
[Immutable]
internal sealed record TxTerminalAnswer
{
    /// <summary>The terminal's log record, which the caller appends, or <see langword="null"/> when there is none.</summary>
    [Id(0)] public WalRecord? Terminal { get; init; }

    /// <summary>Whether the shard stored the values. A shard that a merge has retired does not.</summary>
    [Id(1)] public bool IsStored { get; init; }

    /// <summary>
    /// The shard that receives each of the values' slots that this shard is moving or has moved;
    /// <see langword="null"/> when it keeps all of them.
    /// </summary>
    [Id(2)] public Dictionary<int, int>? SlotTargets { get; init; }

    /// <summary>
    /// The keys in <see cref="SlotTargets"/>' slots that were written or deleted here after the batch had prepared them.
    /// The move takes the newer row along, so the receiver is not sent the batch's value (issue #7002).
    /// <see langword="null"/> when there are none, and from a shard that does not know the question.
    /// </summary>
    [Id(3)] public List<string>? ReplacedKeys { get; init; }
}
