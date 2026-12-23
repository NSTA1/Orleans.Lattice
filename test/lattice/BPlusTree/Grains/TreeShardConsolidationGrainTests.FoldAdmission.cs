using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6987: the coordinator has the survivor take the fold's saga prepares into slots it has
/// sealed, and gives the donor and its own sweep the name by which the survivor knows them.
/// </summary>
public partial class TreeShardConsolidationGrainTests
{
    /// <summary>Logs the survivor's admission calls and the name each call to the donor and each replay carries.</summary>
    private static List<string?> WireAdmission(Harness h, bool sealedSlots)
    {
        h.Survivor.AdmitFoldAsync(Arg.Any<string>(), Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ => { h.Log.Record("survivor.Admit"); return Task.FromResult(sealedSlots); });
        h.Survivor.EndFoldAdmissionAsync(Arg.Any<string>())
            .Returns(_ => { h.Log.Record("survivor.EndAdmission"); return Task.CompletedTask; });
        var names = new List<string?>();
        h.Donor.When(d => d.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>()))
            .Do(_ => names.Add(LatticeFoldOperationContext.Current));
        h.Survivor.When(s => s.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>()))
            .Do(_ => names.Add(LatticeFoldOperationContext.Current));
        return names;
    }

    private static int CountOf(Harness h, string step) => h.Log.Entries.Count(e => e == step);

    [Test]
    public async Task A_fold_is_admitted_before_the_donor_opens_and_names_every_prepare_it_brings([Values] bool resumed)
    {
        var h = CreateGrain(existingState: resumed ? InFlightState(ShardConsolidationPhase.BeginShadowWrite) : null);
        WireDonorPrepare(h, Guid.NewGuid());
        var names = WireAdmission(h, sealedSlots: true);

        if (resumed)
            await h.Grain.ReopenShadowWriteAsync();
        else
            await h.Grain.InitiateConsolidationStateAsync(1, 0);

        var operationId = h.State.State.OperationId!;
        await h.Survivor.Received(1).AdmitFoldAsync(
            operationId, Arg.Is<int[]>(s => s.SequenceEqual(h.State.State.DonorSlots)), VirtualShardCount);
        Assert.That(h.Log.IndexOf("survivor.Admit"), Is.LessThan(h.Log.IndexOf("donor.BeginSplit")));
        Assert.That(names, Is.EqualTo(new[] { operationId, operationId }), "the donor's window, then the sweep's replay");
        Assert.That(LatticeFoldOperationContext.Current, Is.Null);
    }

    [TestCase(true, 2)]
    [TestCase(false, 0)]
    public async Task Each_copy_pass_repeats_the_admission_only_while_the_survivor_has_a_sealed_slot(bool sealedSlots, int repeats)
    {
        var h = CreateGrain();
        WireAdmission(h, sealedSlots);
        await h.Grain.InitiateConsolidationStateAsync(1, 0);
        h.Log.Entries.Clear();

        await h.Grain.DrainAsync();
        await h.Grain.DrainAsync();

        Assert.That(CountOf(h, "survivor.Admit"), Is.EqualTo(repeats));
        Assert.That(CountOf(h, "donor.BeginSplit"), Is.EqualTo(repeats));
    }

    [Test]
    public async Task A_fold_onto_a_survivor_that_does_not_know_the_admission_lands_or_is_given_up_as_before([Values] bool cancelled)
    {
        var h = CreateGrain(leafEntries: DonorChain());
        h.Survivor.AdmitFoldAsync(Arg.Any<string>(), Arg.Any<int[]>(), Arg.Any<int>())
            .ThrowsAsync(ShardBulkLoadCompletionTests.MethodUnknown());
        h.Survivor.EndFoldAdmissionAsync(Arg.Any<string>()).ThrowsAsync(ShardBulkLoadCompletionTests.MethodUnknown());

        await h.Grain.StartAsync(0);
        if (cancelled) await h.Grain.CancelAsync();
        await TickUntilIdleAsync(h);

        Assert.That(h.State.State.Complete, Is.EqualTo(!cancelled));
        Assert.That(h.State.State.Cancelled, Is.EqualTo(cancelled));
    }

    [Test]
    public async Task A_fold_is_given_up_only_once_its_admission_has_ended_after_the_donors_record()
    {
        var h = CreateGrain(existingState: InFlightState(ShardConsolidationPhase.Drain));
        WireAdmission(h, sealedSlots: true);
        h.Survivor.EndFoldAdmissionAsync("op-1").Returns(
            _ => throw new TimeoutException(),
            _ => { h.Log.Record("survivor.EndAdmission"); return Task.CompletedTask; });

        Assert.ThrowsAsync<TimeoutException>(h.Grain.AbandonAsync);
        Assert.That(h.State.State.InProgress, Is.True);
        h.Log.Entries.Clear();

        await h.Grain.AbandonAsync();
        Assert.That(h.Log.Entries, Is.EqualTo(new[] { "survivor.Seal", "donor.AbortSplit", "survivor.EndAdmission" }));
        Assert.That(h.State.State.InProgress, Is.False);
    }

    [Test]
    public async Task A_fold_whose_donor_refuses_ends_its_admission([Values] bool resumed)
    {
        var h = CreateGrain(existingState: resumed ? InFlightState(ShardConsolidationPhase.BeginShadowWrite) : null);
        string? admitted = null;
        WireAdmission(h, sealedSlots: true);
        h.Survivor.When(s => s.AdmitFoldAsync(Arg.Any<string>(), Arg.Any<int[]>(), Arg.Any<int>())).Do(ci => admitted = (string)ci[0]);
        h.Donor.GetMigrationTargetShardIndexAsync().Returns(Task.FromResult<int?>(9));
        h.Donor.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>())
            .ThrowsAsync(new InvalidOperationException("already has a migration in progress to shard 9"));

        if (resumed)
            await h.Grain.ReopenShadowWriteAsync();
        else
            Assert.ThrowsAsync<InvalidOperationException>(() => h.Grain.InitiateConsolidationStateAsync(1, 0));

        Assert.That(admitted, Is.Not.Null);
        await h.Survivor.Received(1).EndFoldAdmissionAsync(admitted!);
        Assert.That(h.State.State.InProgress, Is.False);
    }
}
