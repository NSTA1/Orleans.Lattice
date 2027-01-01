using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A tree write of an action goes by the kind that the tree declares, as every other write does (issue #7192).</summary>
public sealed partial class AtomicActionGrainTests
{
    [TestCase(LatticeMergeMode.PnCounter, false, true)]
    [TestCase(LatticeMergeMode.PnCounter, true, false)]
    [TestCase(LatticeMergeMode.LwwRegister, false, false)]
    [TestCase(null, false, false)]
    public async Task ExecuteAsync_refuses_a_plain_value_for_a_tree_of_another_kind_when_the_plan_is_new(LatticeMergeMode? declared, bool isDelete, bool isRefused)
    {
        var (grain, state, factory) = CreateGrain(Catalog(), activationServices: Declaring(declared));
        StubTree(factory);
        AtomicActionPlan Plan(bool delete) => new()
        {
            Steps = [new() { Kind = AtomicActionStepKind.TreeWrite, TreeId = "t", Entries = [new("fine", [], true), new("k", [1], delete)] }],
        };

        if (!isRefused)
        {
            Assert.That((await grain.ExecuteAsync(Plan(isDelete))).Status, Is.EqualTo(AtomicActionStatus.Committed));
            return;
        }

        var refusal = Assert.ThrowsAsync<LatticeReplicationModeMismatchException>(() => grain.ExecuteAsync(Plan(false)))!;
        Assert.That((refusal.TreeId, refusal.DeclaredMode, refusal.AttemptedMode), Is.EqualTo(("t", declared, LatticeMergeMode.LwwRegister)));
        Assert.That(refusal.Message, Does.Contain("'k'"));
        Assert.That((state.State.Started, state.WriteCount), Is.EqualTo((false, 0)));
        Assert.That((await grain.ExecuteAsync(Plan(true))).Status, Is.EqualTo(AtomicActionStatus.Committed), "the operation id stays free");
    }

    /// <summary>Nothing can be taken away from such a value, so the clusters would differ for good. A batch's delete is refused for the same reason.</summary>
    [TestCase(LatticeMergeMode.GCounter, true, true)]
    [TestCase(LatticeMergeMode.GSet, true, true)]
    [TestCase(LatticeMergeMode.GCounter, false, false)]
    [TestCase(LatticeMergeMode.PnCounter, true, false)]
    [TestCase(LatticeMergeMode.OrSet, true, false)]
    public async Task ExecuteAsync_refuses_a_delete_of_what_only_grows_before_anything_is_written(LatticeMergeMode declared, bool isReplicated, bool isRefused)
    {
        var services = Declaring(declared);
        var cluster = Substitute.For<ILatticeOriginClusterIdResolver>();
        cluster.Resolve("t").Returns(isReplicated ? "here" : "");
        services.GetService(typeof(ILatticeOriginClusterIdResolver)).Returns(cluster);
        var (grain, state, factory) = CreateGrain(Catalog(), activationServices: services);
        StubTree(factory);
        var plan = new AtomicActionPlan
        {
            Steps =
            [
                new() { Kind = AtomicActionStepKind.TreeWrite, TreeId = "other", Entries = [new("fine", [1], false)] },
                new() { Kind = AtomicActionStepKind.TreeWrite, TreeId = "t", Entries = [new("k", [], true)] },
            ],
        };

        if (!isRefused)
        {
            Assert.That((await grain.ExecuteAsync(plan)).Status, Is.EqualTo(AtomicActionStatus.Committed));
            return;
        }

        var refusal = Assert.ThrowsAsync<LatticeReplicationModeMismatchException>(() => grain.ExecuteAsync(plan))!;
        Assert.That((refusal.TreeId, refusal.DeclaredMode), Is.EqualTo(("t", declared)));
        Assert.That(refusal.Message, Does.Contain("'k'").And.Contain("time to live"));
        Assert.That((state.State.Started, state.WriteCount), Is.EqualTo((false, 0)));
        factory.DidNotReceiveWithAnyArgs().GetGrain<IAtomicWriteGrain>(default(string)!);
    }

    [Test]
    public async Task ExecuteAsync_goes_on_with_a_plan_that_started_before_the_tree_was_declared()
    {
        var plan = new AtomicActionPlan { Steps = [new() { Kind = AtomicActionStepKind.TreeWrite, TreeId = "t", Entries = [new("k", [1], false)] }] };
        var (before, state, factory) = CreateGrain(Catalog());
        StubTree(factory);
        await before.ExecuteAsync(plan);
        state.State.Phase = AtomicActionPhase.Forward;
        state.State.StepStatuses = [AtomicActionStepStatus.Pending];
        var (grain, _, second) = CreateGrain(Catalog(), state, activationServices: Declaring(LatticeMergeMode.PnCounter));
        StubTree(second);

        Assert.That((await grain.ExecuteAsync(plan)).Status, Is.EqualTo(AtomicActionStatus.Committed));
    }

    private static IServiceProvider Declaring(LatticeMergeMode? declared)
    {
        var resolver = Substitute.For<ILatticeMergeModeResolver>();
        resolver.Resolve("t").Returns(declared);
        var services = Substitute.For<IServiceProvider>();
        services.GetService(typeof(ILatticeMergeModeResolver)).Returns(resolver);
        return services;
    }

    private static void StubTree(IGrainFactory factory)
    {
        var tree = Substitute.For<ILattice>();
        tree.GetManyAsync(default!, default).ReturnsForAnyArgs(new Dictionary<string, byte[]>());
        factory.GetGrain<ILattice>(Arg.Any<string>()).Returns(tree);
        factory.GetGrain<IAtomicWriteGrain>(Arg.Any<string>()).Returns(Substitute.For<IAtomicWriteGrain>());
    }
}