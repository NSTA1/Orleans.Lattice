using Orleans.Lattice.Testing.Coyote;

namespace Orleans.Lattice.Tests.BPlusTree.Coyote;

/// <summary>
/// Opt-in Coyote systematic-concurrency tests that drive the real
/// <see cref="Orleans.Lattice.BPlusTree.Grains.WalMaterialiserPinGrain"/> under the
/// interleaved turn model of its <c>[AlwaysInterleave]</c> seed and report methods and its
/// group-committed writes (issue #6554), against the fenced retirement of
/// <c>spec/wal/WalPinRetirement.tla</c>. <see cref="WalPinRetirementCoyoteTests"/> checks the
/// retirement decision in isolation; these check that the grain's interleaving still refines
/// the specification's atomic <c>Seed</c> step (<c>spec/wal/PinRetirementRefinement.md</c>).
/// Tagged <c>[Category("Coyote")]</c>; see the "Coyote concurrency tier" section of
/// <c>.github/instructions/testing.instructions.md</c>.
/// </summary>
[TestFixture]
[Category("Coyote")]
public sealed class WalMaterialiserPinGrainInterleavingCoyoteTests
{
    private const int Iterations = 1000;
    private const int MaxSteps = 20000;
    private const int Actions = 16;

    /// <summary>
    /// The legacy single-slot layout, whose write is exclusive: seeds, reports, a fenced
    /// removal and gated writes - one of which may fail - never remove a pin merged after the
    /// token, never return a seed before it is durable, and never lose a merge.
    /// </summary>
    [Test]
    public void Interleaved_seeds_and_writes_refine_the_atomic_seed_on_the_legacy_slot()
    {
        CoyoteModelHarness.AssertNoViolationInAnyExploredRun(
            new WalMaterialiserPinGrainInterleavingModel(bucketed: false, Actions), Iterations, MaxSteps);
    }

    /// <summary>
    /// The bucketed layout, whose slot writes claim their dirty marks and put them back when
    /// they fail: the same three properties hold.
    /// </summary>
    [Test]
    public void Interleaved_seeds_and_writes_refine_the_atomic_seed_on_bucketed_slots()
    {
        CoyoteModelHarness.AssertNoViolationInAnyExploredRun(
            new WalMaterialiserPinGrainInterleavingModel(bucketed: true, Actions), Iterations, MaxSteps);
    }
}
