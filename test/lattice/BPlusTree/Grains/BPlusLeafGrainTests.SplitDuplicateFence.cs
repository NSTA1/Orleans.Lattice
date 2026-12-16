using System.Text;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The split's half of #5841's rule A in the leaf itself: the donor's narrowed state is
/// durable before its split fence reads the leaf's epoch row, so either the fence sees a
/// duplicate's claim, or the duplicate's state check sees the narrowing. It is the code
/// half of <c>HandOffBoundSplitReadsRowBeforePersist</c>. Under pre-arm the donor fences in
/// its own close too (#5837, rule S): after the same persist, and before the single marker
/// write that closes its sibling's window with its deferred bound.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task SplitReadsRowBeforePersist()
    {
        var rig = new LiveAdvanceRig();
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(
            state,
            liveAdvance: rig,
            configureGrainFactory: f => f.GetGrain<IWalShardGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(rig.Shard));
        await SetStampedAsync(grain, "a", "v");
        Assert.That(grain.AppendFenceForTesting!.HasClaimedAnywhere, Is.True, "precondition: the donor claimed, so its row exists");

        // A split resumed from its persisted intent, its sibling's marker opened at birth.
        var sibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        var clock = HybridLogicalClock.Zero;
        for (var i = 0; i < 127; i++)
        {
            clock = HybridLogicalClock.Tick(clock);
            grain.EntriesForTest[$"key-{i:D4}"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes($"v-{i}"), clock);
        }

        state.State.SplitState = SplitState.SplitInProgress;
        state.State.SplitKey = "key-0064";
        state.State.SplitSiblingId = sibling;
        state.State.NextSibling = sibling;
        await HandOffMarkerRows.UpdateLeafAsync(rig.Storage, sibling.GetGuidKey(), m =>
        {
            m.Initialised = true;
            return HandOffMarkerCore.Open(m, BPlusLeafGrain.SplitHandOffToken(rig.LeafId), null, null);
        });

        var events = new List<string>();
        state.OnWriteState = written =>
        {
            if (written.UnlinkedSplitSiblingId == sibling && written.HighKeyExclusive == "key-0064")
            {
                events.Add("narrow");
            }
        };
        rig.OnStorageRead = stateName =>
        {
            if (stateName == WalAppendFenceRows.LeafEpochGrainType)
            {
                events.Add("row");
            }
        };

        clock = HybridLogicalClock.Tick(clock);
        var result = await grain.MergeManyAsync(new Dictionary<string, LwwValue<byte[]>>
        {
            ["new-key"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("new"), clock),
        });

        var marker = (await HandOffMarkerRows.ReadLeafAsync(rig.Storage, sibling.GetGuidKey())).State ?? throw new InvalidOperationException("The row read returned no state.");
        var narrowed = events.IndexOf("narrow");
        Assert.Multiple(async () =>
        {
            Assert.That(result?.NewSiblingId, Is.EqualTo(sibling), "precondition: the split completed");
            Assert.That(narrowed, Is.GreaterThanOrEqualTo(0), "precondition: the narrowing was persisted");
            Assert.That(events.Skip(narrowed + 1), Does.Contain("row"), "the split fence did not read the epoch row after the narrowing was durable");
            Assert.That(events.Take(narrowed + 1).Count(e => e == "row"), Is.Zero,
                "the split fence read the epoch row before the narrowing was durable");
            Assert.That(((await WalAppendFenceRows.ReadLeafEpochAsync(rig.Storage, rig.LeafId)).State ?? throw new InvalidOperationException("The row read returned no state.")).Epoch, Is.EqualTo(2), "the split did not bump the row");
            Assert.That(marker.Open, Is.Empty, "the sibling's marker was not closed");
        });
    }

    [Test]
    public async Task PreArmDonorFencesAfterPersistBeforeClose()
    {
        // #5837 rule S with #5841 rule A: SplitPersist before SplitRowRead, both before the close.
        var rig = new LiveAdvanceRig();
        rig.FenceGate.IsPreArmOpen = true;
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(
            state,
            liveAdvance: rig,
            configureGrainFactory: f => f.GetGrain<IWalShardGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(rig.Shard));
        await SetStampedAsync(grain, "a", "v");

        var sibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        var clock = HybridLogicalClock.Zero;
        for (var i = 0; i < 127; i++)
        {
            clock = HybridLogicalClock.Tick(clock);
            grain.EntriesForTest[$"key-{i:D4}"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes($"v-{i}"), clock);
        }

        state.State.SplitState = SplitState.SplitInProgress;
        state.State.SplitKey = "key-0064";
        state.State.SplitSiblingId = sibling;
        state.State.NextSibling = sibling;
        await HandOffMarkerRows.UpdateLeafAsync(rig.Storage, sibling.GetGuidKey(), m =>
        {
            m.Initialised = true;
            return HandOffMarkerCore.Open(m, BPlusLeafGrain.SplitHandOffToken(rig.LeafId), null, null);
        });

        var events = new List<string>();
        state.OnWriteState = written =>
        {
            if (written.UnlinkedSplitSiblingId == sibling && written.HighKeyExclusive == "key-0064")
            {
                events.Add("narrow");
            }
        };
        rig.OnStorageRead = stateName =>
        {
            if (stateName == WalAppendFenceRows.LeafEpochGrainType)
            {
                events.Add("row");
            }
        };
        rig.OnStorageWrite = (stateName, grainId) =>
        {
            if (stateName == HandOffMarkerRows.LeafGrainType)
            {
                events.Add("close");
            }
        };

        clock = HybridLogicalClock.Tick(clock);
        var result = await grain.MergeManyAsync(new Dictionary<string, LwwValue<byte[]>>
        {
            ["new-key"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("new"), clock),
        });

        var marker = (await HandOffMarkerRows.ReadLeafAsync(rig.Storage, sibling.GetGuidKey())).State ?? throw new InvalidOperationException("The row read returned no state.");
        var narrowed = events.IndexOf("narrow");
        var row = events.IndexOf("row", Math.Max(0, narrowed));
        var closed = events.LastIndexOf("close");
        Assert.Multiple(() =>
        {
            Assert.That(result?.NewSiblingId, Is.EqualTo(sibling), "precondition: the split completed");
            Assert.That(narrowed, Is.GreaterThanOrEqualTo(0), "precondition: the narrowing was persisted");
            Assert.That(events.Take(narrowed + 1).Count(e => e == "row"), Is.Zero, "the donor fence read the epoch row before the narrowing was durable");
            Assert.That(row, Is.GreaterThan(narrowed), "the donor did not fence its duplicates after the narrowing was durable");
            Assert.That(closed, Is.GreaterThan(row), "the donor closed its sibling's window before fencing its duplicates");
            Assert.That(marker.Open, Is.Empty, "the donor did not close its sibling's window");
            Assert.That(marker.Closes.Single().DonorLeaf, Is.EqualTo(rig.LeafId), "the close carries no donor bound");
        });
    }

    [Test]
    public async Task PreArmDonorFenceFailureLeavesSiblingOpenAndObligationPending()
    {
        // #5837 rule S with #5841 rule A, and L3: a failed fence never releases the sibling,
        // and the acknowledgement keeps the link obligation until a re-drive closes it.
        var rig = new LiveAdvanceRig();
        rig.FenceGate.IsPreArmOpen = true;
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(
            state,
            liveAdvance: rig,
            configureGrainFactory: f => f.GetGrain<IWalShardGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(rig.Shard));
        await SetStampedAsync(grain, "a", "v");

        var sibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        var clock = HybridLogicalClock.Zero;
        for (var i = 0; i < 127; i++)
        {
            clock = HybridLogicalClock.Tick(clock);
            grain.EntriesForTest[$"key-{i:D4}"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes($"v-{i}"), clock);
        }

        state.State.SplitState = SplitState.SplitInProgress;
        state.State.SplitKey = "key-0064";
        state.State.SplitSiblingId = sibling;
        state.State.NextSibling = sibling;
        await HandOffMarkerRows.UpdateLeafAsync(rig.Storage, sibling.GetGuidKey(), m =>
        {
            m.Initialised = true;
            return HandOffMarkerCore.Open(m, BPlusLeafGrain.SplitHandOffToken(rig.LeafId), null, null);
        });

        var narrowed = false;
        var fenceFails = true;
        state.OnWriteState = written => narrowed |= written.HighKeyExclusive == "key-0064";
        rig.OnStorageRead = stateName =>
        {
            if (narrowed && fenceFails && stateName == WalAppendFenceRows.LeafEpochGrainType)
            {
                throw new InvalidOperationException("injected: the donor's fence failed");
            }
        };

        clock = HybridLogicalClock.Tick(clock);
        var result = await grain.MergeManyAsync(new Dictionary<string, LwwValue<byte[]>>
        {
            ["new-key"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("new"), clock),
        });
        await grain.AcknowledgeSplitLinkRecordedAsync(sibling);
        var afterFailure = (await HandOffMarkerRows.ReadLeafAsync(rig.Storage, sibling.GetGuidKey())).State ?? throw new InvalidOperationException("The row read returned no state.");
        var keptObligation = state.State.UnlinkedSplitSiblingId;

        fenceFails = false;
        await grain.AcknowledgeSplitLinkRecordedAsync(sibling);
        var afterRedrive = (await HandOffMarkerRows.ReadLeafAsync(rig.Storage, sibling.GetGuidKey())).State ?? throw new InvalidOperationException("The row read returned no state.");

        Assert.Multiple(() =>
        {
            Assert.That(result?.NewSiblingId, Is.EqualTo(sibling), "precondition: the split completed");
            Assert.That(afterFailure.Open, Is.Not.Empty, "a failed fence released the sibling");
            Assert.That(afterFailure.Closes, Is.Empty, "a failed fence wrote a close");
            Assert.That(keptObligation, Is.EqualTo(sibling), "the acknowledgement retired the obligation of an unclosed window");
            Assert.That(afterRedrive.Open, Is.Empty, "the re-driven acknowledgement did not close the window");
            Assert.That(afterRedrive.Closes.Single().DonorLeaf, Is.EqualTo(rig.LeafId), "the re-driven close carries no donor bound");
            Assert.That(state.State.UnlinkedSplitSiblingId, Is.Null, "the obligation outlived the close");
        });
    }

    [Test]
    public async Task EagerCloseFailureKeepsObligationPendingUntilReAcknowledged()
    {
        // #6570: with the pre-arm gate closed, a failed close used to retire the link
        // obligation anyway, leaving the sibling's window open with nothing to re-drive it.
        var rig = new LiveAdvanceRig();
        rig.FenceGate.IsPreArmOpen = false;
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(
            state,
            liveAdvance: rig,
            configureGrainFactory: f => f.GetGrain<IWalShardGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(rig.Shard));
        await SetStampedAsync(grain, "a", "v");

        var sibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        var clock = HybridLogicalClock.Zero;
        for (var i = 0; i < 127; i++)
        {
            clock = HybridLogicalClock.Tick(clock);
            grain.EntriesForTest[$"key-{i:D4}"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes($"v-{i}"), clock);
        }

        state.State.SplitState = SplitState.SplitInProgress;
        state.State.SplitKey = "key-0064";
        state.State.SplitSiblingId = sibling;
        state.State.NextSibling = sibling;
        await HandOffMarkerRows.UpdateLeafAsync(rig.Storage, sibling.GetGuidKey(), m =>
        {
            m.Initialised = true;
            return HandOffMarkerCore.Open(m, BPlusLeafGrain.SplitHandOffToken(rig.LeafId), null, null);
        });

        var narrowed = false;
        var closeFails = true;
        state.OnWriteState = written => narrowed |= written.HighKeyExclusive == "key-0064";
        rig.OnStorageWrite = (stateName, _) =>
        {
            if (narrowed && closeFails && stateName == HandOffMarkerRows.LeafGrainType)
            {
                throw new InvalidOperationException("injected: the sibling's marker close failed");
            }
        };

        clock = HybridLogicalClock.Tick(clock);
        var result = await grain.MergeManyAsync(new Dictionary<string, LwwValue<byte[]>>
        {
            ["new-key"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("new"), clock),
        });
        await grain.AcknowledgeSplitLinkRecordedAsync(sibling);
        var afterFailure = (await HandOffMarkerRows.ReadLeafAsync(rig.Storage, sibling.GetGuidKey())).State ?? throw new InvalidOperationException("The row read returned no state.");
        var keptObligation = state.State.UnlinkedSplitSiblingId;

        closeFails = false;
        await grain.AcknowledgeSplitLinkRecordedAsync(sibling);
        var afterRedrive = (await HandOffMarkerRows.ReadLeafAsync(rig.Storage, sibling.GetGuidKey())).State ?? throw new InvalidOperationException("The row read returned no state.");

        Assert.Multiple(() =>
        {
            Assert.That(result?.NewSiblingId, Is.EqualTo(sibling), "precondition: the split completed");
            Assert.That(afterFailure.Open, Is.Not.Empty, "precondition: the injected failure left the window open");
            Assert.That(keptObligation, Is.EqualTo(sibling), "the acknowledgement retired the obligation of an unclosed window");
            Assert.That(afterRedrive.Open, Is.Empty, "the re-driven acknowledgement did not close the window");
            Assert.That(state.State.UnlinkedSplitSiblingId, Is.Null, "the obligation outlived the close");
        });
    }
}
