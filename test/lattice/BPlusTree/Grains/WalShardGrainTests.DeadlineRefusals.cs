using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

// Issue #6865: every deadline in the WAL shard that fails a write reaches the
// caller as a typed refusal classified by outcome, never as a bare
// TimeoutException. An append the shard never handed to the provider was not
// written (WalShardRefusal, or LatticeShuttingDownException on host shutdown);
// one whose provider call was in flight may have landed (WalStorageFault - see
// the drain-budget and flush-timeout fixtures).
public partial class WalShardGrainTests
{
    [Test]
    public async Task Flush_preflight_deadline_refuses_the_append_as_not_written()
    {
        var inner = new InMemoryWalStorageProvider();
        var grain = await CreateGrainAsync(inner, PreflightTripOptions());
        HoldFlushPastPreflight(grain);

        var append = grain.AppendAsync(MakeEntry("a"), CancellationToken.None);

        Assert.That(async () => await append, WalDeadlineRefusal.From(LatticeSaturationSource.WalShardRefusal));
        Assert.That(append.Exception?.InnerException is LatticeSaturatedException { WriteOutcomeUnknown: false });
        Assert.That(await inner.GetHighestOffsetAsync(TreeId, ShardIndex, CancellationToken.None), Is.EqualTo(-1L),
            "the preflight trips before the provider is called, so nothing was written");
    }

    [Test]
    public async Task Flush_preflight_deadline_during_host_shutdown_refuses_the_append_as_shutting_down()
    {
        var inner = new InMemoryWalStorageProvider();
        var grain = await CreateGrainAsync(inner, PreflightTripOptions());
        HoldFlushPastPreflight(grain);
        await grain.OnDeactivateAsync(
                new DeactivationReason(DeactivationReasonCode.ShuttingDown, "test"), CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        var append = grain.AppendAsync(MakeEntry("a"), CancellationToken.None);

        Assert.That(async () => await append,
            Throws.TypeOf<LatticeShuttingDownException>().With.InnerException.TypeOf<TimeoutException>(),
            "nothing was written and the host is going away, so the shutdown contract applies");
    }

    private static LatticeOptions PreflightTripOptions() => new()
    {
        WalMaxBatchEntries = 1,
        WalMaxPendingBatches = 1,
        WalFlushPreflightTimeout = TimeSpan.FromMilliseconds(50),
    };

    // Stands in for a scheduler that does not resume the flush: the flush is held after
    // its yield until the preflight deadline has fired, so the preflight trips before any
    // provider call.
    private static void HoldFlushPastPreflight(WalShardGrain grain)
        => grain.AfterFlushYieldForTesting = static async deadline =>
        {
            try
            {
                await Task.Delay(Timeout.Infinite, deadline);
            }
            catch (OperationCanceledException)
            {
            }
        };
}
