using NSubstitute;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6381: arming and releasing an alias-cutover redirect fans out one
/// shard-root call per physical shard. An unbounded fan-out over a wide tree
/// races every call against one Orleans response deadline, so under saturated
/// storage the whole step times out. The fan-out is bounded to
/// <see cref="AliasCutoverShardMaps.RedirectFanOutWidth"/> calls in flight, and
/// still reaches every shard.
/// </summary>
[TestFixture]
public sealed class AliasCutoverShardMapsRedirectFanOutTests
{
    private const int ShardCount = 64;

    private IGrainFactory _grains = null!;
    private ConcurrencyProbe _probe = null!;

    [SetUp]
    public void SetUp()
    {
        _probe = new ConcurrencyProbe();
        _grains = Substitute.For<IGrainFactory>();
        _grains.GetGrain<IShardRootGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(call =>
        {
            var key = call.ArgAt<string>(0);
            var shard = Substitute.For<IShardRootGrain>();
            shard.MarkRetainedRedirectAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<string>())
                .Returns(_ => _probe.EnterAsync(key));
            shard.ReleaseRetainedRedirectAsync(Arg.Any<string>())
                .Returns(_ => _probe.EnterAsync(key));
            return shard;
        });
    }

    [Test]
    public async Task ArmRedirectsAsync_wide_tree_bounds_in_flight_shard_calls_and_reaches_every_shard()
    {
        await AliasCutoverShardMaps.ArmRedirectsAsync(
            _grains,
            "retained",
            ShardMap.CreateDefault(ShardCount, ShardCount),
            "destination",
            "logical",
            "op-1",
            CancellationToken.None);

        Assert.That(_probe.Visited, Has.Count.EqualTo(ShardCount));
        Assert.That(_probe.Peak, Is.LessThanOrEqualTo(AliasCutoverShardMaps.RedirectFanOutWidth));
    }

    [Test]
    public async Task ReleaseRedirectsAsync_wide_tree_bounds_in_flight_shard_calls_and_reaches_every_shard()
    {
        await AliasCutoverShardMaps.ReleaseRedirectsAsync(
            _grains,
            "shadow",
            ShardMap.CreateDefault(ShardCount, ShardCount),
            "logical",
            CancellationToken.None);

        Assert.That(_probe.Visited, Has.Count.EqualTo(ShardCount));
        Assert.That(_probe.Peak, Is.LessThanOrEqualTo(AliasCutoverShardMaps.RedirectFanOutWidth));
    }

    private sealed class ConcurrencyProbe
    {
        private int _inFlight;
        private int _peak;
        private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> _visited = new(StringComparer.Ordinal);

        public int Peak => Volatile.Read(ref _peak);

        public ICollection<string> Visited => _visited.Keys;

        public async Task EnterAsync(string key)
        {
            var now = Interlocked.Increment(ref _inFlight);
            int seen;
            while ((seen = Volatile.Read(ref _peak)) < now
                && Interlocked.CompareExchange(ref _peak, now, seen) != seen)
            {
            }

            await Task.Delay(5).ConfigureAwait(false);
            _visited.TryAdd(key, 0);
            Interlocked.Decrement(ref _inFlight);
        }
    }
}
