using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>What a row says of itself, for a copy that passes through a silo of v10.6.0 (issue #7131).</summary>
[TestFixture]
public class RowNotesTests
{
    private static readonly HybridLogicalClock At = new() { WallClockTicks = 42, Counter = 1 };

    private static readonly HybridLogicalClock Earlier = new() { WallClockTicks = 41 };

    private static LwwValue<byte[]> Row(params string[] clusters) => LwwValue<byte[]>.Create([1], At) with
    {
        VectorClock = clusters.Length == 0 ? null : new VersionVector { Entries = clusters.ToDictionary(static id => id, static _ => At) },
    };

    private static RowNotes.Said Open(params Guid[]? open) => new(open, HybridLogicalClock.Zero, null);

    [Test]
    public void A_row_names_its_batches_and_keeps_what_its_clock_had([Values] bool hasClock, [Values] bool says)
    {
        Guid[] open = [Guid.NewGuid(), Guid.NewGuid()];
        var row = hasClock ? Row("west") : Row();

        var named = RowNotes.With(row, new(open, says ? Earlier : null, says ? LatticeMergeMode.GCounter : null), static _ => At);

        Assert.That(RowNotes.TryRead(named, out var read), Is.True);
        Assert.That(read.OpenChanges, Is.EquivalentTo(open));
        Assert.That((read.DeletedUpTo, read.Kind), Is.EqualTo(says ? ((HybridLogicalClock?)Earlier, (LatticeMergeMode?)LatticeMergeMode.GCounter) : (null, null)));
        Assert.That(named with { VectorClock = null }, Is.EqualTo(row with { VectorClock = null }), "nothing else of it changes");
        Assert.That(RowNotes.Without(named).VectorClock?.Entries, Is.EqualTo(row.VectorClock?.Entries));
        Assert.That(row.VectorClock?.Entries.Count ?? 0, Is.EqualTo(hasClock ? 1 : 0), "the row it was made from");
    }

    [Test]
    public void A_row_with_too_many_batches_says_that_it_does_not_say_which([Values] bool isKnown)
    {
        var named = RowNotes.With(Row(), Open(isKnown ? [.. Enumerable.Range(0, RowNotes.MaxNamed + 1).Select(static _ => Guid.NewGuid())] : null), static _ => At);

        Assert.That(RowNotes.TryRead(named, out var read), Is.True);
        Assert.That(read.OpenChanges, Is.Null);
        Assert.That(named.VectorClock!.Entries, Has.Count.LessThan(5));
    }

    [Test]
    public void A_row_that_names_anew_does_not_keep_old_names()
    {
        var batch = Guid.NewGuid();
        var old = RowNotes.With(Row(), Open(Guid.NewGuid()), static _ => At);

        Assert.That(RowNotes.TryRead(RowNotes.With(old, Open(batch), static _ => At), out var read) ? read.OpenChanges : null, Is.EqualTo(new[] { batch }));
        Assert.That(RowNotes.With(old, Open(), static _ => At).VectorClock, Is.Null);
    }

    /// <summary>A copy on v10.6.0 has stored the row. The silo is upgraded, and the leaf opens from its log or its snapshot.</summary>
    [Test]
    public void The_names_are_gone_once_a_stored_row_is_read_back([Values] bool fromSnapshot, [Values] bool hasClock)
    {
        var row = hasClock ? Row("west") : Row();
        var stored = RowNotes.With(row, Open(Guid.NewGuid()), static _ => At);

        var read = fromSnapshot
            ? LeafSnapshotCodec.TryReadRowAt(LeafSnapshotCodec.Encode([new LeafSnapshotRow("k", stored, null)]), 0, out var kept) ? kept.Value.VectorClock : throw new InvalidDataException()
            : WalRecordConverter.FromWalRecord(new WalRecord { TreeId = "t", Op = MutationKind.Set, Key = "k", Value = [1], Timestamp = At, VectorClock = stored.VectorClock }).VectorClock;

        Assert.That(read?.Entries, Is.EqualTo(row.VectorClock?.Entries));
    }

    /// <summary>A leaf that reads a row of another one keeps only the row.</summary>
    [Test]
    public void The_names_are_gone_once_an_entry_is_a_row_again()
    {
        var row = Row("west");

        var read = new LwwEntry("k", RowNotes.With(row, Open(Guid.NewGuid()), static _ => At)).ToLwwValue();

        Assert.That(read.VectorClock?.Entries, Is.EqualTo(row.VectorClock?.Entries));
    }

    /// <summary>What an open batch replaces is named beside the open changes, with the stamp of its prepare, and goes as they do.</summary>
    [Test]
    public void A_row_names_the_batches_that_replace_what_is_open([Values] bool deletes, [Values] bool isOld)
    {
        var (change, replacement) = (Guid.NewGuid(), Guid.NewGuid());
        var named = RowNotes.With(Row("west"), Open(change) with { Replacements = [(replacement, At, deletes)] }, static _ => At);

        var taken = RowNotes.TakeFrom(new() { ["a"] = named }, isOld ? HybridLogicalClock.Tick(At) : At, out var said);

        Assert.That(said["a"].Replacements, Is.EqualTo(isOld ? [] : new[] { (replacement, At, deletes) }));
        Assert.That(taken["a"].VectorClock!.Entries.Keys, Is.EqualTo(new[] { "west" }));
        Assert.That(RowNotes.With(named, Open(change), static _ => At).VectorClock!.Entries, Has.Count.EqualTo(RowNotes.With(Row("west"), Open(change), static _ => At).VectorClock!.Entries.Count), "one that names anew");
    }

    [Test]
    public void Rows_that_say_nothing_are_not_copied()
    {
        var rows = new Dictionary<string, LwwValue<byte[]>> { ["a"] = Row(), ["b"] = Row("west") };

        Assert.That(RowNotes.TakeFrom(rows, default, out var said), Is.SameAs(rows));
        Assert.That(said, Is.Empty);
    }

    [Test]
    public void A_batch_that_prepared_long_ago_is_left_out([Values] bool isOld)
    {
        var batch = Guid.NewGuid();
        var rows = new Dictionary<string, LwwValue<byte[]>> { ["a"] = RowNotes.With(Row(), Open(batch), static _ => At), ["b"] = Row() };

        var taken = RowNotes.TakeFrom(rows, isOld ? HybridLogicalClock.Tick(At) : At, out var said);

        Assert.That(said.Keys, Is.EqualTo(new[] { "a" }));
        Assert.That(said["a"].OpenChanges, Is.EqualTo(isOld ? [] : new[] { batch }));
        Assert.That(taken.Values.All(static row => row.VectorClock is null), Is.True);
    }

    /// <summary>A plain value without an open change is what a silent row is taken for, and a delete stands on nothing.</summary>
    [TestCase(false, null, false, false)]
    [TestCase(false, LatticeMergeMode.GCounter, false, true)]
    [TestCase(false, null, true, true)]
    [TestCase(true, null, true, false)]
    public void Only_a_row_with_something_to_say_says_it(bool isTombstone, LatticeMergeMode? kind, bool isUnsure, bool says)
    {
        var row = Row() with { IsTombstone = isTombstone };

        var sent = RowNotes.With(row, new([], isUnsure ? null : HybridLogicalClock.Zero, kind), static _ => At);

        Assert.That(RowNotes.TryRead(sent, out _), Is.EqualTo(says));
    }

    /// <summary>A copy on v10.6.0 keeps the row's vector clock when a batch changes it there. What the clock says is then of the row as it was.</summary>
    [Test]
    public void A_row_that_has_been_changed_since_says_nothing()
    {
        var changed = RowNotes.With(Row(), Open(Guid.NewGuid()), static _ => At) with { Timestamp = HybridLogicalClock.Tick(At) };

        var taken = RowNotes.TakeFrom(new() { ["a"] = changed }, default, out var said);

        Assert.That(said, Is.Empty);
        Assert.That(taken["a"].VectorClock, Is.Null, "nor is it stored");
    }
}
