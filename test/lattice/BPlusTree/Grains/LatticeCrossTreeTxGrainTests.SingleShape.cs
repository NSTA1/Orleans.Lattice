using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A tree that is declared for replication holds one kind of value, in a batch as in every other write (issue #7192).
/// Trees are named after their kind here. <c>none</c> declares nothing.
/// </summary>
public partial class LatticeCrossTreeTxGrainTests
{
    [TestCase("PnCounter", "plain", LatticeMergeMode.LwwRegister)]
    [TestCase("PnCounter", "OrSet", LatticeMergeMode.OrSet)]
    [TestCase("LwwRegister", "PnCounter", LatticeMergeMode.PnCounter)]
    [TestCase("PnCounter", "PnCounter", null)]
    [TestCase("PnCounter", "delete", null)]
    [TestCase("PnCounter", "unsaid", null)]
    [TestCase("LwwRegister", "plain", null)]
    [TestCase("LwwRegister", "delete", null)]
    [TestCase("LwwRegister", "unsaid", null)]
    [TestCase("none", "plain", null)]
    [TestCase("none", "OrSet", null)]
    public async Task CommitAsync_refuses_a_value_of_another_kind_than_the_tree_declares(string tree, string write, LatticeMergeMode? refusedAs)
    {
        var (grain, state, _, participants) = CreateGrain(["none-other", tree], activationServices: DeclaringServices());
        // The other tree and the other key are right: one wrong write refuses the batch.
        List<LatticeTreeBatch> batches = [Holding("none-other", "plain"), Holding(tree, write)];

        if (refusedAs is null)
        {
            Assert.That(await grain.CommitAsync(batches), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
            return;
        }

        var refusal = Assert.ThrowsAsync<LatticeReplicationModeMismatchException>(() => grain.CommitAsync(batches))!;
        Assert.Multiple(() =>
        {
            Assert.That((refusal.TreeId, refusal.DeclaredMode, refusal.AttemptedMode), Is.EqualTo((tree, Enum.Parse<LatticeMergeMode>(tree), refusedAs)));
            Assert.That(refusal.Message, Does.Contain("'k'").And.Contain(tree == "LwwRegister" ? "a plain Set" : "PnCounter(key)"));
            Assert.That((state.State.Phase, state.WriteCount), Is.EqualTo((CrossTreeTxPhase.NotStarted, 0)), "nothing may be stored");
            Assert.That(participants.Values.SelectMany(static p => p.ReceivedCalls()), Is.Empty);
        });

        Assert.That(await grain.CommitAsync([Holding(tree, "delete")]), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed), "the operationId stays free");
    }

    // A delete is made to a change that takes away what the key shows (issue #7192). A value that only grows has none. Where nothing is replicated the delete is a real one.
    [TestCase("GCounter", true, true)]
    [TestCase("GSet", true, true)]
    [TestCase("MaxRegister", true, true)]
    [TestCase("MinRegister", true, true)]
    [TestCase("VersionVector", true, true)]
    [TestCase("GCounter", false, false)]
    [TestCase("LwwRegister", true, false)]
    [TestCase("none", true, false)]
    [TestCase("PnCounter", true, false)]
    [TestCase("OrSet", true, false)]
    [TestCase("RwSet", true, false)]
    [TestCase("OrMap", true, false)]
    [TestCase("MvRegister", true, false)]
    [TestCase("Sequence", true, false)]
    [TestCase("OrFlag", true, false)]
    [TestCase("RwFlag", true, false)]
    public async Task CommitAsync_refuses_a_delete_of_what_only_grows(string tree, bool isReplicated, bool isRefused)
    {
        var services = DeclaringServices();
        var cluster = Substitute.For<ILatticeOriginClusterIdResolver>();
        cluster.Resolve(Arg.Any<string>()).Returns(isReplicated ? "here" : "");
        services.GetService(typeof(ILatticeOriginClusterIdResolver)).Returns(cluster);
        var (grain, state, _, participants) = CreateGrain(["none-other", tree], activationServices: services);
        List<LatticeTreeBatch> batches = [Holding("none-other", "plain"), Holding(tree, "delete")];

        if (!isRefused)
        {
            Assert.That(await grain.CommitAsync(batches), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
            return;
        }

        var refusal = Assert.ThrowsAsync<LatticeReplicationModeMismatchException>(() => grain.CommitAsync(batches))!;
        Assert.That((refusal.TreeId, refusal.DeclaredMode), Is.EqualTo((tree, Enum.Parse<LatticeMergeMode>(tree))));
        Assert.That(refusal.Message, Does.Contain("'fine'").And.Contain($"ILattice.{tree}").And.Contain("time to live"));
        Assert.That((state.State.Phase, state.WriteCount), Is.EqualTo((CrossTreeTxPhase.NotStarted, 0)), "nothing may be stored");
        Assert.That(participants.Values.SelectMany(static p => p.ReceivedCalls()), Is.Empty);
        Assert.That(await grain.CommitAsync([Holding("none-other", "plain")]), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed), "the operationId stays free");
    }

    // The accessors are the ones that a caller has. The message may not send him to a method that is not there.
    [TestCase(LatticeMergeMode.OrSet, typeof(OrSetAccessor))]
    [TestCase(LatticeMergeMode.PnCounter, typeof(PnCounterAccessor))]
    [TestCase(LatticeMergeMode.VersionVector, typeof(VersionVectorAccessor))]
    [TestCase(LatticeMergeMode.MvRegister, typeof(MvRegisterAccessor<>))]
    [TestCase(LatticeMergeMode.OrMap, typeof(OrMapAccessor<,>))]
    [TestCase(LatticeMergeMode.Sequence, typeof(RgaAccessor<>))]
    [TestCase(LatticeMergeMode.OrFlag, typeof(OrFlagAccessor))]
    [TestCase(LatticeMergeMode.RwFlag, typeof(RwFlagAccessor))]
    [TestCase(LatticeMergeMode.GCounter, typeof(GCounterAccessor))]
    [TestCase(LatticeMergeMode.GSet, typeof(GSetAccessor))]
    [TestCase(LatticeMergeMode.RwSet, typeof(RwSetAccessor))]
    [TestCase(LatticeMergeMode.MaxRegister, typeof(MaxRegisterAccessor<>))]
    [TestCase(LatticeMergeMode.MinRegister, typeof(MinRegisterAccessor<>))]
    public void Refusal_names_the_accessor_and_Stage_methods_only_where_it_has_some(LatticeMergeMode declared, Type accessor)
    {
        var message = SingleShapeRule.PlainWrite("t", declared, "k").Message;
        var hasStage = accessor.GetMethods().Any(static method => method.Name.StartsWith("Stage", StringComparison.Ordinal));

        Assert.That(message, Does.Contain($"ILattice.{declared}").And.Contain(hasStage ? "Stage*" : "outside the batch"));
        Assert.That(message.Contains("Stage*", StringComparison.Ordinal), Is.EqualTo(hasStage));
    }

    [Test]
    public void CommitAsync_names_the_wrong_kind_before_the_schema_sees_the_batch()
    {
        // A schema that refuses a value can store it as a dead letter. A batch that may not start leaves none.
        var schema = Substitute.For<ILatticeWriteInterceptor>();
        schema.OnWriteAsync(default, default).ReturnsForAnyArgs<ValueTask<LatticeWriteDecision>>(static _ => throw new FormatException("breaks the schema"));
        var services = DeclaringServices();
        services.GetService(typeof(ILatticeWriteInterceptor)).Returns(schema);
        var (grain, _, _, _) = CreateGrain(["none-other", "PnCounter"], activationServices: services);

        Assert.ThrowsAsync<LatticeReplicationModeMismatchException>(() => grain.CommitAsync([Holding("none-other", "plain"), Holding("PnCounter", "plain")]));
        Assert.That(schema.ReceivedCalls().Where(static call => call.GetMethodInfo().Name == nameof(ILatticeWriteInterceptor.OnWriteAsync)), Is.Empty);

        // The schema does refuse the value once the kinds are right.
        Assert.ThrowsAsync<FormatException>(() => grain.CommitAsync([Holding("none-other", "plain")]));
    }

    [Test]
    public async Task CommitAsync_does_not_refuse_a_batch_that_has_started()
    {
        // It was let in before the tree was declared, or by a silo of an older build. Its writes may be staged already.
        List<LatticeTreeBatch> batches = [Holding("PnCounter", "plain")];
        var (before, state, _, _) = CreateGrain(["PnCounter"]);
        await before.CommitAsync(batches);
        state.State.Phase = CrossTreeTxPhase.Preparing;
        state.State.Outcome = null;
        var (grain, _, _, participants) = CreateGrain(["PnCounter"], state, DeclaringServices());

        Assert.That(await grain.CommitAsync(batches), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
        await participants["PnCounter"].Received(1).FinalizeAsync(true);
        Assert.That(await grain.CommitAsync(batches), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed), "nor one that is asked for again");
    }

    [Test]
    public async Task CommitAsync_does_not_refuse_what_another_cluster_wrote()
    {
        var (grain, _, _, _) = CreateGrain(["PnCounter"], activationServices: DeclaringServices());
        using var origin = LatticeOriginContext.With("elsewhere");

        Assert.That(await grain.CommitAsync([Holding("PnCounter", "plain")]), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
    }

    [Test]
    public void CommitAsync_leaves_a_batch_that_is_no_batch_to_the_message_it_has_always_had()
    {
        var (grain, _, _, _) = CreateGrain([], activationServices: DeclaringServices());

        Assert.ThrowsAsync<ArgumentException>(() => grain.CommitAsync([new LatticeTreeBatch(null!, [])]));
        Assert.ThrowsAsync<ArgumentException>(() => grain.CommitAsync([new LatticeTreeBatch("PnCounter", null!)]));
        Assert.ThrowsAsync<ArgumentException>(() => grain.CommitAsync([new LatticeTreeBatch("PnCounter", [new(null!, [1])])]));
    }

    private static IServiceProvider DeclaringServices()
    {
        var resolver = Substitute.For<ILatticeMergeModeResolver>();
        resolver.Resolve(Arg.Any<string>()).Returns(static call => Enum.TryParse<LatticeMergeMode>(call.Arg<string>(), out var mode) ? mode : null);
        var services = Substitute.For<IServiceProvider>();
        services.GetService(typeof(ILatticeMergeModeResolver)).Returns(resolver);
        return services;
    }

    // Two keys, so that a wrong list index shows: "fine" is deleted, "k" is written as told.
    private static LatticeTreeBatch Holding(string tree, string write) => new(
        tree,
        [new("fine", []), new("k", [1])],
        EntryDeltas: write is "plain" or "delete" ? null : [null, [2]],
        EntryDeletes: [true, write == "delete"])
    {
        ChangeKinds = Enum.TryParse<LatticeMergeMode>(write, out var kind) ? new() { ["k"] = kind } : null,
    };
}