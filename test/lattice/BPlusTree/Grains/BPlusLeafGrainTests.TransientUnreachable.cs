using System.Reflection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// #5872: a single verdict that descent does not reach a leaf - from its proof or its
/// live-advance view - is a suspicion, not the #5709 latch (a5e2e2ef's R1-R5). The leaf is
/// undecided: it appends unstamped for a backoff, never pre-arm and never a claim, then
/// proves again; a reachable re-check proves it, and only a second unreachable verdict
/// after the backoff, or a structural witness at once, latches it. At the split cut an
/// unconfirmed verdict means no hint and no latch.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task A_reachable_leaf_whose_view_reads_unreachable_once_appends_unstamped_then_is_proven()
    {
        // Detector 1.
        var rig = PreArmRig();
        rig.Reachable = false;
        var grain = CreateGrain(liveAdvance: rig);
        await InitialiseOwnMarkerAsync(rig);
        await SetStampedAsync(grain, "a", "1");
        var fence = grain.AppendFenceForTesting!;
        var latchedOnOneVerdict = fence.IsUnreachable;
        var suspected = fence.IsUnreachableSuspectedForTesting;
        await SetStampedAsync(grain, "b", "2");

        rig.Reachable = true;
        fence.ElapseBackoffForTesting();
        await SetStampedAsync(grain, "c", "3");

        Assert.Multiple(() =>
        {
            Assert.That(latchedOnOneVerdict, Is.False, "one unreachable verdict latched the leaf");
            Assert.That(suspected, Is.True, "precondition: the verdict left the leaf undecided");
            Assert.That(rig.Writer.Stamps.Take(2), Is.All.Null, "an undecided leaf stamped during its backoff");
            Assert.That(fence.IsReachabilityProvenForTesting, Is.True, "a reachable re-check did not prove the leaf");
            Assert.That(fence.IsUnreachable, Is.False);
            Assert.That(fence.IsUnreachableSuspectedForTesting, Is.False, "the proof left the suspicion pending");
            Assert.That(rig.Writer.Stamps[^1], Is.Not.Null, "a proven leaf still appended unstamped");
        });
    }

    [Test]
    public async Task A_leaf_unreachable_on_both_reads_across_the_backoff_latches()
    {
        // Detector 2.
        var rig = PreArmRig();
        rig.Reachable = false;
        var grain = CreateGrain(liveAdvance: rig);
        await InitialiseOwnMarkerAsync(rig);
        await SetStampedAsync(grain, "a", "1");
        var fence = grain.AppendFenceForTesting!;
        var latchedOnOneVerdict = fence.IsUnreachable;

        fence.ElapseBackoffForTesting();
        await SetStampedAsync(grain, "b", "2");

        Assert.Multiple(() =>
        {
            Assert.That(latchedOnOneVerdict, Is.False, "precondition: one verdict did not latch");
            Assert.That(fence.IsUnreachable, Is.True, "a second unreachable verdict after the backoff did not latch the leaf");
            Assert.That(rig.Writer.Stamps, Is.All.Null);
        });
    }

    [TestCase("orphan-repair")]
    [TestCase("absorbed")]
    [TestCase("superseded")]
    public async Task A_structural_witness_latches_on_the_first_unreachable_verdict(string witness)
    {
        // Detector 3: with a structural witness, the view's first unreachable verdict latches.
        var rig = PreArmRig();
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state, liveAdvance: rig);
        await InitialiseOwnMarkerAsync(rig);
        await SetStampedAsync(grain, "a", "1");
        var fence = grain.AppendFenceForTesting!;
        var provenFirst = fence.IsReachabilityProvenForTesting;
        rig.Reachable = false;
        switch (witness)
        {
            case "orphan-repair":
                rig.OrphanRepairInProgress = true;
                break;
            case "absorbed":
                state.State.ReclaimRetired = true;
                break;
            default:
                fence.MarkStaleForTesting();
                break;
        }

        await grain.TryAdvanceLiveCheckpointAsync();

        Assert.Multiple(() =>
        {
            Assert.That(provenFirst, Is.True, "precondition: the leaf was proven reachable");
            Assert.That(fence.IsUnreachable, Is.True, $"a structural witness ({witness}) did not latch on the first verdict");
        });
    }

    [Test]
    public async Task A_transient_unreachable_verdict_at_the_split_cut_takes_no_hint_and_does_not_latch()
    {
        // Detector 4: the view read after the cut reads unreachable once. The cut takes no
        // D4 hint - the sibling starts at the donor's frontier - and the donor is not latched.
        var cutTaken = false;
        var unreachableAtCut = 0;
        var (grain, _, sibling, _) = await PreArmSplitAsync(
            new WalSplitCut(Head: 42, ForeignHigh: 20, UnstampedWatermark: 25),
            frontier: 30,
            configure: rig =>
            {
                rig.Shard.When(s => s.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>()))
                    .Do(_ => cutTaken = true);
                rig.ShardRoot.GetLiveAdvanceViewAsync(Arg.Any<GrainId>(), Arg.Any<string?>(), Arg.Any<string?>())
                    .Returns(call =>
                    {
                        var reachable = !(cutTaken && unreachableAtCut++ == 0);
                        return Task.FromResult(LeafLiveAdvanceView.For(
                            rig.ShardMarker, call.ArgAt<string?>(1), call.ArgAt<string?>(2), reachable, false));
                    });
            });

        Assert.Multiple(() =>
        {
            Assert.That(unreachableAtCut, Is.GreaterThanOrEqualTo(1), "precondition: the view read after the cut was unreachable");
            Assert.That(grain.AppendFenceForTesting!.IsUnreachable, Is.False, "one unreachable verdict at the split cut latched the donor");
        });
        await sibling.Received(1).SetCheckpointOffsetHintsAsync(Arg.Is<long[]>(h => h.Length == 1 && h[0] == 30L));
    }

    [Test]
    public async Task A_split_by_a_claimed_leaf_demoted_by_a_transient_unreachable_verdict_closes_its_marker_once_reachable_again()
    {
        // #6711: a leaf that claimed, then read its view unreachable once (the root's link had
        // not landed), is demoted with its gate view closed for the backoff. Its split's eager
        // close must re-verify reachability rather than refuse its fence (#5664 (c)) and leave
        // the sibling's marker open with nothing to re-prove the leaf.
        var demoted = false;
        var (grain, state, _, rig) = await PreArmSplitAsync(
            new WalSplitCut(Head: 42, ForeignHigh: -1, UnstampedWatermark: -1),
            frontier: -1,
            configure: r => r.FenceGate.IsPreArmOpen = false,
            afterFirstWrite: async (g, r) =>
            {
                r.Reachable = false;
                await g.TryAdvanceLiveCheckpointAsync();
                demoted = g.AppendFenceForTesting!.SplitFenceNeedsReachability;
                r.Reachable = true;

                // Its gate view is closed, so nothing but its position tells what it has read.
                await g.SetCheckpointOffsetHintsAsync([0]);
            });

        Assert.That(state.State.UnlinkedSplitSiblingId, Is.Not.Null, "precondition: the donor split");
        var marker = (await HandOffMarkerRows.ReadLeafAsync(rig.Storage, state.State.UnlinkedSplitSiblingId!.Value.GetGuidKey())).State ?? throw new InvalidOperationException("The row read returned no state.");
        Assert.Multiple(() =>
        {
            Assert.That(demoted, Is.True, "precondition: one unreachable verdict demoted the claimed leaf");
            Assert.That(rig.Writer.Stamps[0], Is.Not.Null, "precondition: the leaf claimed before the verdict");
            Assert.That(marker.Open, Is.Empty, "the split marker stayed open after the leaf was reachable again");
            Assert.That(grain.AppendFenceForTesting!.IsUnreachable, Is.False);
        });
    }

    [TestCase("within the pause")]
    [TestCase("after the pause")]
    [TestCase("reachable while a donor bound was pending")]
    public async Task A_split_whose_donor_was_unreachable_once_closes_with_the_next_link_and_no_write(string when)
    {
        // The case above with every silo on a build that defers the close to the donor: the split's own close
        // meets the leaf unreachable and must leave the marker open. Nothing is written after that. Only an
        // append proved the leaf reachable again, so each further link of the same split failed as well.
        var (grain, state, _, rig) = await PreArmSplitAsync(
            new WalSplitCut(Head: 42, ForeignHigh: -1, UnstampedWatermark: -1),
            frontier: -1,
            configure: r =>
            {
                r.FenceGate.IsPreArmOpen = false;
                r.TimerRegistry = Substitute.For<Orleans.Timers.ITimerRegistry>();
            },
            afterFirstWrite: async (g, r) =>
            {
                r.FenceGate.IsPreArmOpen = true;
                r.Reachable = false;
                await g.TryAdvanceLiveCheckpointAsync();
                await g.SetCheckpointOffsetHintsAsync([0]);
            });
        Assert.That(state.State.UnlinkedSplitSiblingId, Is.Not.Null, "precondition: the donor split");
        var sibling = state.State.UnlinkedSplitSiblingId!.Value;
        async Task<int> OpenMarkersAsync() => (await HandOffMarkerRows.ReadLeafAsync(rig.Storage, sibling.GetGuidKey())).State!.Open.Count;
        var fence = grain.AppendFenceForTesting!;
        bool AsksAgainLater() => typeof(BPlusLeafGrain).GetField("_divisionWatchdog", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(grain) is not null;
        Assert.That(AsksAgainLater(), Is.False, "precondition: the write that divided the leaf reports the split");

        await grain.AcknowledgeSplitLinkRecordedAsync(sibling);
        Assert.That(AsksAgainLater(), Is.True, "no write and no further request would have the split linked again");
        var whileUnreachable = (Open: await OpenMarkersAsync(), Unlinked: state.State.UnlinkedSplitSiblingId);
        if (when == "after the pause")
        {
            fence.ElapseBackoffForTesting();
            await grain.AcknowledgeSplitLinkRecordedAsync(sibling);
            whileUnreachable = (Math.Min(whileUnreachable.Open, await OpenMarkersAsync()), state.State.UnlinkedSplitSiblingId);
        }
        else if (when.StartsWith("reachable", StringComparison.Ordinal))
        {
            fence.OnReachableVerdict(boundPending: true);
            fence.ElapseBackoffForTesting();
        }

        rig.Reachable = true;
        await grain.AcknowledgeSplitLinkRecordedAsync(sibling);
        Assert.Multiple(async () =>
        {
            Assert.That(rig.Writer.Stamps[0], Is.Not.Null, "precondition: the leaf claimed before the verdict");
            Assert.That(whileUnreachable, Is.EqualTo((1, (GrainId?)sibling)), "an unreachable leaf closed its split's marker");
            Assert.That(await OpenMarkersAsync(), Is.Zero, "the marker stayed open although the leaf is reachable");
            Assert.That(state.State.UnlinkedSplitSiblingId, Is.Null, "the leaf still wants its split linked");
            Assert.That(fence.IsUnreachable, Is.False);
        });
    }
}
