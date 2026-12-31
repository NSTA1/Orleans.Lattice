using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.Crdt;

/// <summary>What a batch's delete becomes in a replicated tree (issue #7192): the change that takes away what a value shows, and no more.</summary>
[TestFixture]
public class CrdtRemovalTests
{
    private const string Here = CrdtRemoval.Reserved + "here";

    private static readonly LatticeMergeMode[] Kinds = [.. Enum.GetValues<LatticeMergeMode>().Where(static mode => mode != LatticeMergeMode.LwwRegister && !SingleShapeRule.OnlyGrows(mode))];

    private static CrdtShape ShapeOf(LatticeMergeMode kind) =>
        kind == LatticeMergeMode.OrMap ? CrdtShape.ForOrMap<string, GCounter>() : new CrdtShapeRegistry().TryGet("t", kind)!;

    /// <summary>A change by <paramref name="replica"/> that shows as <paramref name="amount"/>, or switches a flag on.</summary>
    private static void Change(object state, string replica, int amount)
    {
        var element = System.Text.Encoding.UTF8.GetBytes($"{amount}");
        switch (state)
        {
            case PnCounter counter: counter.Increment(replica, amount); break;
            case OrSet set: set.Add(element, replica, ObservedRemoveDots.NextCounter(set, replica)); break;
            case RwSet set: set.Add(element, replica, ObservedRemoveDots.NextCounter(set, replica)); break;
            case OrMap<string, GCounter> map: map.Set($"{amount}", replica, new()); break;
            case MvRegister register: register.Set(replica, element); break;
            case Rga list: list.InsertAfter(Rga.Root, replica, element); break;
            case OrFlag flag: flag.Enable(replica, ObservedRemoveDots.NextCounter(flag, replica)); break;
            case RwFlag flag: flag.Enable(replica, ObservedRemoveDots.NextCounter(flag, replica)); break;
            default: throw new ArgumentException(state.GetType().Name);
        }
    }

    private static string Shown(object state) => state switch
    {
        PnCounter counter => counter.Value == 0 ? "" : $"{counter.Value}",
        OrSet set => Join(set.Elements()),
        RwSet set => Join(set.Elements()),
        OrMap<string, GCounter> map => string.Join('+', map.Keys().Order(StringComparer.Ordinal)),
        MvRegister register => Join(register.Values()),
        Rga list => Join(list.ToList().Select(static one => one.Value)),
        OrFlag flag => flag.IsEnabled ? "on" : "",
        RwFlag flag => flag.IsEnabled ? "on" : "",
        _ => throw new ArgumentException(state.GetType().Name),
    };

    private static string Join(IEnumerable<byte[]> elements) => string.Join('+', elements.Select(static one => System.Text.Encoding.UTF8.GetString(one)).Order(StringComparer.Ordinal));

    private static object Copy(CrdtShape shape, object state) => shape.DeserializeState(shape.SerializeState(state));

    /// <summary>As it goes over the wire.</summary>
    private static object Sent(CrdtShape shape, object delta) => shape.DeserializeDelta(shape.SerializeDelta!(delta));

    [TestCaseSource(nameof(Kinds))]
    public void RemoveAll_takes_away_all_that_is_shown(LatticeMergeMode kind)
    {
        var shape = ShapeOf(kind);
        var state = shape.CreateEmpty();
        Change(state, "a", 1);
        Change(state, "b", 2);
        Assert.That(Shown(state), Is.Not.Empty, "precondition");

        shape.MergeDelta(state, Sent(shape, shape.RemoveAll!(state, Here)));

        Assert.That(Shown(state), Is.Empty);
        Change(state, "a", 4);
        Assert.That(Shown(state), Is.EqualTo(kind is LatticeMergeMode.OrFlag or LatticeMergeMode.RwFlag ? "on" : "4"), "what comes after it counts");
    }

    /// <summary>The other cluster changes the value before it hears of the removal. Whichever of the two comes first, and if one comes twice, both clusters show the same.</summary>
    [TestCaseSource(nameof(Kinds))]
    public void RemoveAll_leaves_what_it_has_not_seen_and_does_not_depend_on_the_order(LatticeMergeMode kind)
    {
        var shape = ShapeOf(kind);
        var here = shape.CreateEmpty();
        Change(here, "a", 1);
        var there = Copy(shape, here);
        var removal = shape.RemoveAll!(here, Here);
        shape.MergeDelta(here, Sent(shape, removal));
        Change(there, "b", 2);
        var change = Copy(shape, there);

        shape.MergeDelta(there, Sent(shape, removal));
        shape.MergeDelta(there, Sent(shape, removal));
        shape.MergeStates(here, change);

        // One that switches the flag off without having seen the other wins there, as always.
        var expected = kind switch { LatticeMergeMode.OrFlag => "on", LatticeMergeMode.RwFlag => "", _ => "2" };
        Assert.That((Shown(here), Shown(there)), Is.EqualTo((expected, expected)));
    }

    /// <summary>Both clusters delete at once, and one of them deletes a second time after a change that the other has not seen.</summary>
    [TestCaseSource(nameof(Kinds))]
    public void RemoveAll_by_both_clusters_ends_alike(LatticeMergeMode kind)
    {
        var shape = ShapeOf(kind);
        var here = shape.CreateEmpty();
        Change(here, "a", 1);
        var there = Copy(shape, here);
        List<object> toThere = [shape.RemoveAll!(here, Here)], toHere = [shape.RemoveAll!(there, CrdtRemoval.Reserved + "there")];
        shape.MergeDelta(here, toThere[0]);
        Change(here, "a", 4);
        toThere.Add(shape.RemoveAll!(here, Here));
        shape.MergeDelta(here, toThere[1]);
        shape.MergeDelta(there, toHere[0]);

        foreach (var delta in Enumerable.Reverse(toThere))
            shape.MergeDelta(there, Sent(shape, delta));
        shape.MergeDelta(here, Sent(shape, toHere[0]));

        Assert.That((Shown(here), Shown(there)), Is.EqualTo(("", "")));
    }

    [TestCaseSource(nameof(Kinds))]
    public void RemoveAll_of_nothing_changes_nothing(LatticeMergeMode kind)
    {
        var shape = ShapeOf(kind);
        var state = shape.CreateEmpty();
        shape.MergeDelta(state, Sent(shape, shape.RemoveAll!(state, Here)));

        Assert.That(shape.SerializeState(state), Is.EqualTo(shape.SerializeState(shape.CreateEmpty())));
    }

    /// <summary>A cluster of v10.6.0 deletes a counter by dropping its row, and an older increase with it. It must not fall below zero when the removal of that increase comes.</summary>
    [Test]
    public void RemoveAll_brings_a_counter_the_increases_that_it_takes_away()
    {
        var here = new PnCounter();
        here.Increment("a", 8);
        here.Decrement("b", 3);

        var there = new PnCounter();
        there.MergeDelta(CrdtRemoval.Of(here));

        Assert.That(there.Value, Is.Zero);
    }

    [Test]
    public void A_shape_has_a_removal_unless_its_kind_only_grows([Values] LatticeMergeMode kind)
    {
        if (kind == LatticeMergeMode.LwwRegister)
            Assert.Ignore("a plain value has no shape");

        Assert.That(ShapeOf(kind).RemoveAll is null, Is.EqualTo(SingleShapeRule.OnlyGrows(kind)));
    }
}
