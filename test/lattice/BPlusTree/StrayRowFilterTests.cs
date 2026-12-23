using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>Unit tests for <see cref="StrayRowFilter"/> (issue #6991).</summary>
[TestFixture]
public sealed class StrayRowFilterTests
{
    private const string Key = "some-key";
    private static readonly ShardMap Map = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, 4);
    private static readonly IReadOnlyList<int> LiveShards = [0, 1, 2, 3];
    private static readonly int Slot = ShardMap.GetVirtualSlot(Key, Map.VirtualShardCount);

    private readonly (string? Key, long? Version)[] _cursors = new (string?, long?)[4];
    private readonly HashSet<int> _moved = [];
    private readonly HashSet<int> _reconciled = [];
    private ShardMap? _current = Map;
    private int _reads;

    private static int Owner => Map.Resolve(Key);

    private static int NonOwner => (Owner + 1) % 4;

    [SetUp]
    public void SetUp()
    {
        for (var i = 0; i < _cursors.Length; i++) _cursors[i] = ("z", 7);
        _moved.Clear();
        _reconciled.Clear();
        _current = Map;
        _reads = 0;
    }

    [Test]
    public async Task A_row_whose_owner_has_passed_the_key_without_it_is_stray()
    {
        Assert.That(await Create().IsStrayAsync(Key, NonOwner), Is.True);

        // The owner has no further rows at all.
        _cursors[Owner] = (null, 7);
        Assert.That(await Create().IsStrayAsync(Key, NonOwner), Is.True);

        _current = null;
        Assert.That(await Create().IsStrayAsync(Key, NonOwner), Is.True, "a tree without a saved map uses the default one");
    }

    [Test]
    public async Task The_owners_row_and_a_row_read_again_are_kept_without_a_map_read()
    {
        var filter = Create();
        Assert.That(await filter.IsStrayAsync(Key, Owner), Is.False);
        Assert.That(await filter.IsStrayAsync(Key, LiveShards.Count), Is.False, "a drain cursor");
        _cursors[Owner] = (Key, 7);
        Assert.That(await filter.IsStrayAsync(Key, NonOwner), Is.False, "the owner's cursor is at the key too");
        Assert.That(_reads, Is.Zero);
    }

    [Test]
    public async Task A_row_is_kept_when_the_owner_may_have_given_the_slot_away()
    {
        _cursors[Owner] = ("z", null);
        Assert.That(await Create().IsStrayAsync(Key, NonOwner), Is.False, "frozen, retired, or an older build");
        _cursors[Owner] = ("z", 7);
        _moved.Add(Slot);
        Assert.That(await Create().IsStrayAsync(Key, NonOwner), Is.False, "the owner left rows of the slot out");
        _moved.Clear();
        _reconciled.Add(Slot);
        Assert.That(await Create().IsStrayAsync(Key, NonOwner), Is.False, "the slot was read again");
        Assert.That(_reads, Is.Zero);

        _reconciled.Clear();
        _current = Moved(NonOwner);
        Assert.That(await Create().IsStrayAsync(Key, NonOwner), Is.False, "the map has given it to the row's shard");
    }

    /// <summary>The registry is one grain for the whole cluster (#3180).</summary>
    [Test]
    public async Task Many_pages_with_stray_rows_read_the_map_once_while_no_shard_gives_slots_away()
    {
        var filter = Create();
        for (var page = 0; page < 100; page++)
        {
            for (var i = 0; i < 20; i++)
            {
                var key = $"k-{page}-{i}";
                var stray = await filter.IsStrayAsync(key, page % 4);
                Assert.That(stray, Is.EqualTo(Map.Resolve(key) != page % 4));
            }
        }

        Assert.That(_reads, Is.EqualTo(1));
    }

    [Test]
    public async Task A_new_version_of_the_owners_page_reads_the_map_again()
    {
        var filter = Create();
        Assert.That(await filter.IsStrayAsync(Key, NonOwner), Is.True);

        _cursors[Owner] = ("z", 8);
        _current = Moved(NonOwner);
        Assert.That(await filter.IsStrayAsync(Key, NonOwner), Is.False);
        Assert.That(await filter.IsStrayAsync(Key, NonOwner), Is.False);
        Assert.That(_reads, Is.EqualTo(2));
    }

    private static ShardMap Moved(int newOwner)
    {
        var slots = (int[])Map.Slots.Clone();
        slots[Slot] = newOwner;
        return new ShardMap { Slots = slots, Version = Map.Version + 1 };
    }

    private StrayRowFilter Create() => new(Map, LiveShards, i => _cursors[i], _moved, _reconciled, () =>
    {
        _reads++;
        return Task.FromResult(_current);
    });
}
