using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// C3's task lookup against the ids U3 recorded: the journey records the ids the task board
/// generated, the contract records its own fixed ids, and both are in contract order.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class U3TaskLookupSelfTests
{
    /// <summary>Ids the task board generated, as the U3 journey records them, resolve by position.</summary>
    [Test]
    public void FirstOpenTask_resolves_ids_the_board_generated()
    {
        var task = U3Contract.FirstOpenTask(["m4k2x9", "p7q1z3", "r8t5w0"]);

        Assert.That(task, Is.EqualTo(("m4k2x9", "Schedule press maintenance")));
    }

    /// <summary>The contract's own ids resolve to the same card.</summary>
    [Test]
    public void FirstOpenTask_resolves_the_contract_ids()
    {
        var task = U3Contract.FirstOpenTask([.. U3Contract.Tasks.Select(card => card.Id)]);

        Assert.That(task, Is.EqualTo(("u3-press-maintenance", "Schedule press maintenance")));
    }

    /// <summary>A recorded list that does not line up with the contract's cards is refused.</summary>
    [Test]
    public void FirstOpenTask_with_a_mismatched_count_throws()
    {
        Assert.That(() => U3Contract.FirstOpenTask(["only-one"]), Throws.InvalidOperationException);
    }
}
