using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>What an atomic batch says of an entry holds also if the leaf writes the entries one by one (issue #7147).</summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task Each_entry_of_a_batch_is_staged_with_what_the_batch_says_of_it(
        [Values("in one go", "one by one", "as single writes")] string how)
    {
        var grain = how == "one by one"
            ? CreateObserverGrain(new RecordingMergeObserver(_ => LatticeMergeOutcome.Accept()))
            : CreateGrain();
        KeyValuePair<string, byte[]>[] entries = [new("changed", [1]), new("deleted", []), new("set", [3])];
        var batch = Guid.NewGuid();
        LatticeTransactionContext.Set(batch);
        try
        {
            using var prepared = LatticePreparedContext.BeginScope();
            using var says = LatticeAtomicBatchContext.With(
                (7, 0), new Dictionary<string, int> { ["changed"] = 4, ["deleted"] = 2, ["set"] = 6 },
                new Dictionary<string, byte[]> { ["changed"] = [9] }, new HashSet<string> { "deleted" });
            if (how == "as single writes")
            {
                foreach (var (key, value) in entries)
                    await grain.SetAsync(key, value);
            }
            else
            {
                await grain.SetManyAsync([.. entries]);
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        var staged = (await grain.GetPendingMutationsForSlotsAsync([0], 1)).OrderBy(static entry => entry.Key, StringComparer.Ordinal)
            .Select(static entry => $"{entry.Key} {entry.AtomicBatchIndex}/{entry.AtomicBatchSize} {(entry.IsTombstone ? "delete" : entry.Value!.Length)}");
        Assert.That(staged, Is.EqualTo(new[] { "changed 4/7 1", "deleted 2/7 delete", "set 6/7 1" }));
    }
}
