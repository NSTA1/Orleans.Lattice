namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// A shard fold that has started and has not changed the map yet (issue #6978).
/// Until the map changes, the slots of <see cref="DonorShardIndex"/> still route to it, but the
/// rows copied to <see cref="SurvivorShardIndex"/> are in that shard's own log. A leaf of the
/// survivor that replays its log meanwhile must keep them.
/// <para>
/// The slots are not listed: they are the ones the map routes to the donor. A note therefore says
/// nothing about a slot once the map routes it elsewhere, whoever left the note behind.
/// </para>
/// </summary>
/// <param name="DonorShardIndex">The shard being folded away.</param>
/// <param name="SurvivorShardIndex">The shard that takes its slots.</param>
/// <param name="BeforeLastCopy">Whether the fold has not started its last copy. Only a leaf that opens goes by such a note: it would pass over the changes of open batches that the fold has given it (issue #7131).</param>
[GenerateSerializer]
[Alias(TypeAliases.ShardFoldNote)]
[Immutable]
internal readonly record struct ShardFoldNote(
    [property: Id(0)] int DonorShardIndex,
    [property: Id(1)] int SurvivorShardIndex,
    [property: Id(2)] bool BeforeLastCopy = false);
