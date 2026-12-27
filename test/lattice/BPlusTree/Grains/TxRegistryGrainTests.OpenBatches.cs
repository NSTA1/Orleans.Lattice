using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>Issue #7023: which batches a merge of two shards has to wait for, and for how long somebody has.</summary>
public partial class TxRegistryGrainTests
{
    [Test]
    public async Task Open_batches_are_those_with_participants_that_have_not_aborted()
    {
        var (open, committed, aborted, elsewhere) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        var state = new FakePersistentState<TxRegistryState>();
        state.State.Participants[open] = [1, 2];
        state.State.Participants[committed] = [2];
        state.State.Decisions[committed] = TxStatus.Committed;
        state.State.Participants[aborted] = [2];
        state.State.Decisions[aborted] = TxStatus.Aborted;
        state.State.Participants[elsewhere] = [7];
        state.State.Decisions[Guid.NewGuid()] = TxStatus.Committed;
        var (grain, _) = CreateGrain(state);

        Assert.That((await grain.GetOpenBatchesAsync([2, 3]))!.Keys, Is.EquivalentTo(new[] { open, committed }));
        Assert.That(state.WriteCount, Is.Zero);
        Assert.ThrowsAsync<ArgumentNullException>(() => grain.GetOpenBatchesAsync(null!));
    }

    [Test]
    public async Task Open_batches_cannot_be_told_beside_one_of_another_cluster([Values("arrivals", "expected", "authority")] string sign)
    {
        var batch = Guid.NewGuid();
        var state = new FakePersistentState<TxRegistryState>();
        state.State.Participants[batch] = [1];
        if (sign == "arrivals") state.State.TerminalArrivals[batch] = [0];
        else if (sign == "expected") state.State.ExpectedTerminals[batch] = 2;
        else state.State.ReceiverDecisionAuthorities[batch] = "elsewhere";
        var (grain, _) = CreateGrain(state);

        Assert.That(await grain.GetOpenBatchesAsync([1]), Is.Null);
        Assert.That(await grain.GetOpenBatchesAsync([2]), Is.Empty);
    }

    [Test]
    public async Task Open_batches_cannot_be_told_if_there_are_too_many_to_keep_their_time()
    {
        var state = new FakePersistentState<TxRegistryState>();
        for (var i = 0; i < TxRegistryGrain.MaxBatchesAskedAbout; i++)
            state.State.Participants[Guid.NewGuid()] = [1];
        var (grain, _) = CreateGrain(state);
        Assert.That(await grain.GetOpenBatchesAsync([1]), Has.Count.EqualTo(TxRegistryGrain.MaxBatchesAskedAbout));

        state.State.Participants[Guid.NewGuid()] = [1];
        Assert.That(await grain.GetOpenBatchesAsync([1]), Is.Null);
    }

    /// <summary>The time counts from the first question on, whoever asks. It ends with the batch.</summary>
    [Test]
    public async Task Open_batches_are_waited_for_once()
    {
        var batch = Guid.NewGuid();
        var state = new FakePersistentState<TxRegistryState>();
        state.State.Participants[batch] = [1, 2];
        var (grain, _) = CreateGrain(state);
        var clock = new Orleans.Lattice.Testing.ManualTimeProvider(DateTimeOffset.UtcNow);
        grain.TimeProvider = clock;

        Assert.That((await grain.GetOpenBatchesAsync([1]))![batch], Is.EqualTo(TimeSpan.Zero));
        clock.Advance(TimeSpan.FromMinutes(14));
        Assert.That((await grain.GetOpenBatchesAsync([2]))![batch], Is.EqualTo(TimeSpan.FromMinutes(14)));

        state.State.Participants.Remove(batch);
        Assert.That(await grain.GetOpenBatchesAsync([1]), Is.Empty);
        state.State.Participants[batch] = [1];
        Assert.That((await grain.GetOpenBatchesAsync([1]))![batch], Is.EqualTo(TimeSpan.Zero));
    }
}
