using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>A read of a leaf that is opening waits in the router, not in the shard, and its caller sees no refusal.</summary>
public sealed partial class ClosedLeafBlocksItsShardIntegrationTests
{
    private static readonly Dictionary<string, Func<ILattice, CancellationToken, Task<byte[]?>>> Reads = new()
    {
        ["get"] = (tree, stop) => tree.GetAsync(InClosed, stop),
        ["version"] = async (tree, stop) => (await tree.GetWithVersionAsync(InClosed, stop)).Value,
        ["exists"] = async (tree, stop) => await tree.ExistsAsync(InClosed, stop) ? Old : null,
        ["many"] = async (tree, stop) => (await tree.GetManyAsync([InClosed, InOpen], stop)).TryGetValue(InClosed, out var value) ? value : null,
    };

    private static IEnumerable<string> ReadNames => Reads.Keys;

    private OpeningLeafWaiters Waiters =>
        ((InProcessSiloHandle)_cluster.Primary!).SiloHost.Services.GetRequiredService<OpeningLeafWaiters>();

    [TestCaseSource(nameof(ReadNames))]
    public async Task Reads_get_the_value_when_the_leaf_opens_and_the_other_leaf_is_read_meanwhile(string read)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = await CloseOneLeafAsync();

        var calls = Enumerable.Range(0, Callers).Select(_ => Reads[read](tree, CancellationToken.None)).ToList();
        await UntilWaitingAsync(tree, Callers);
        Assert.That(await tree.ExistsAsync(InOpen), Is.True);

        // Another activation of the leaf does not know that somebody has waited in vain. A repeated call tells it.
        var end = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(_closed!.Id).ForceDeactivateAsync();
        _closed.BreakOff();
        await end;
        var refusals = _closed.Refusals;
        await TestPoll.UntilAsync(() => _closed.Refusals >= refusals + (3 * Callers), "every reader to ask again");
        Assert.That(calls, Has.None.Matches<Task>(call => call.IsCompleted));

        _closed.Open();
        Assert.That(await Task.WhenAll(calls), Is.All.EqualTo(Old));
        Assert.That(_closed.FullWaits, Is.EqualTo(1), "only the first caller held the shard up");
        await UntilWaitingAsync(tree, 0);
    }

    [TestCase("get")]
    [TestCase("many")]
    public async Task Read_of_a_leaf_that_never_opens_is_refused_before_its_caller_times_out(string read)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = await CloseOneLeafAsync();

        Assert.That(
            async () => await Reads[read](tree, CancellationToken.None),
            Throws.TypeOf<LatticeSaturatedException>().With.Property(nameof(LatticeSaturatedException.SaturationSource))
                .EqualTo(LatticeSaturationSource.ReplayPermitAdmission));
        Assert.That(_closed!.Refusals, Is.GreaterThan(1), "it asked more than once");
        await UntilWaitingAsync(tree, 0);
    }

    [TestCase("get")]
    [TestCase("many")]
    public async Task Cancelled_read_stops_waiting(string read)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = await CloseOneLeafAsync();
        using var stop = new CancellationTokenSource();
        var call = Reads[read](tree, stop.Token);
        await UntilWaitingAsync(tree, 1);

        await stop.CancelAsync();

        Assert.That(async () => await call, Throws.InstanceOf<OperationCanceledException>());
        await UntilWaitingAsync(tree, 0);
    }

    [Test]
    public async Task More_readers_of_a_closed_leaf_than_the_router_has_places_leave_room_for_the_others()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = await CloseOneLeafAsync();
        var first = tree.GetAsync(InClosed);
        await UntilWaitingAsync(tree, 1);

        var crowd = Enumerable.Range(0, LatticeGrain.MaxLocalWorkers + 50).Select(_ => tree.GetAsync(InClosed)).ToList();
        var most = 0;
        await TestPoll.UntilAsync(
            () =>
            {
                most = Math.Max(most, Waiters.WaitingFor(tree.GetPrimaryKeyString()));
                return crowd.Count(call => call.IsFaulted) >= crowd.Count - OpeningLeafWaiters.MaxPerTree;
            },
            "those above the limit to be refused",
            timeout: TimeSpan.FromMinutes(1));
        Assert.That(await tree.ExistsAsync(InOpen), Is.True);
        Assert.That(most, Is.InRange(2, OpeningLeafWaiters.MaxPerTree));

        _closed!.Open();
        var all = crowd.Append(first).ToList();
        await Task.WhenAny(Task.WhenAll(all));
        Assert.That(all.Where(call => !call.IsFaulted).Select(call => call.Result), Is.All.EqualTo(Old));
        Assert.That(all.Where(call => call.IsFaulted).Select(call => call.Exception!.InnerException), Is.All.TypeOf<LatticeSaturatedException>());
    }

    private Task UntilWaitingAsync(ILattice tree, int calls) => TestPoll.UntilAsync(
        () => Waiters.WaitingFor(tree.GetPrimaryKeyString()) == calls, $"{calls} calls to wait in the router",
        timeout: TimeSpan.FromMinutes(1));
}