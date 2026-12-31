using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>What is noted for a batch and a key is found from either side, and is gone from both once it is taken away.</summary>
[TestFixture]
public class NotesByBatchTests
{
    private static readonly Guid A = Guid.NewGuid(), B = Guid.NewGuid();

    private static NotesByBatch<int> Notes() => new() { [(A, "x")] = 1, [(A, "y")] = 2, [(B, "x")] = 3 };

    [Test]
    public void Notes_are_found_by_batch_and_by_key()
    {
        var notes = Notes();
        notes[(A, "x")] = 4;

        Assert.That(notes.Count, Is.EqualTo(3), "one was replaced");
        Assert.That(notes.Of(A).Select(static one => (one.Key, one.Value)), Is.EquivalentTo(new[] { ("x", 4), ("y", 2) }));
        Assert.That(notes.Of("x"), Is.EqualTo(new[] { (A, 4), (B, 3) }));
        Assert.That(notes.Select(static one => one.Value), Is.EquivalentTo(new[] { 4, 2, 3 }));
        Assert.That((notes.TryGetValue((B, "x"), out var found), found, notes.ContainsKey((B, "y")), notes.TryGetValue((Guid.NewGuid(), "x"), out _)), Is.EqualTo((true, 3, false, false)));
    }

    [Test]
    public void Remove_takes_a_note_away_from_both_sides([Values] bool wholeBatch)
    {
        var notes = Notes();
        if (wholeBatch)
            notes.Remove(A);
        else
            Assert.That((notes.Remove((A, "x")), notes.Remove((A, "x"))), Is.EqualTo((true, false)));

        Assert.That(notes.Count, Is.EqualTo(wholeBatch ? 1 : 2));
        Assert.That(notes.Of("x"), Is.EqualTo(new[] { (B, 3) }));
        Assert.That(notes.Of("y"), wholeBatch ? Is.Empty : Is.EqualTo(new[] { (A, 2) }));
        Assert.That(notes.Of(A).Length, Is.EqualTo(wholeBatch ? 0 : 1));
        Assert.That(notes.Keys, Has.Exactly(notes.Count).Items);
    }
}
