using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

[TestFixture]
public sealed class SplitForwardClosureTests
{
    private const int Slot = 5;

    [Test]
    public void ReceiversOf_follows_a_slot_from_its_owner()
    {
        var closure = Closure((0, 1), (1, 2), (7, 8));

        Assert.Multiple(() =>
        {
            Assert.That(closure.ReceiversOf(0, Slot), Is.EqualTo(new[] { 1, 2 }));
            Assert.That(closure.ReceiversOf(1, Slot), Is.EqualTo(new[] { 2 }), "not the shard that gave it to its owner");
            Assert.That(closure.ReceiversOf(2, Slot), Is.Empty);
            Assert.That(closure.ReceiversOf(0, Slot + 1), Is.Empty, "another slot");
            Assert.That(new SplitForwardClosure([0], null).ReceiversOf(0, Slot), Is.Empty);
        });
    }

    /// <summary>A merge gives a slot back to the shard that split it off.</summary>
    [Test]
    public void ReceiversOf_ends_when_shards_name_each_other()
    {
        Assert.Multiple(() =>
        {
            Assert.That(Closure((1, 0), (0, 1)).ReceiversOf(1, Slot), Is.EqualTo(new[] { 0 }));
            Assert.That(Closure((0, 1), (1, 2), (2, 1)).ReceiversOf(0, Slot).Distinct(), Is.EqualTo(new[] { 1, 2 }));
        });
    }

    private static SplitForwardClosure Closure(params (int From, int To)[] moves) =>
        new([.. moves.SelectMany(m => new[] { m.From, m.To }).Distinct()],
            moves.ToDictionary(m => m.From, m => (IReadOnlyDictionary<int, int>)new Dictionary<int, int> { [Slot] = m.To }));
}
