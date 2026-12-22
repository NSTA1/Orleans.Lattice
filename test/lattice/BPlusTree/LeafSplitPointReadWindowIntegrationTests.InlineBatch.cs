using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6951: calls that run beside a batch write's inline division. The shard root holds
/// serial calls off while a point write divides a leaf, but not while a batch write does, so
/// these reach the leaf after it has given rows away and before a parent routes to them.
/// </summary>
public sealed partial class LeafSplitPointReadWindowIntegrationTests
{
    /// <summary>
    /// One conditional write per case, so that each is known to have reached the donor while
    /// the division was held. A first division held at its link has no case: a descent waits
    /// for the new root that is being initialised, so no call reaches the leaf.
    /// </summary>
    [TestCase(SplitReadWindow.Transfer, Division.First, "get-or-set")]
    [TestCase(SplitReadWindow.Transfer, Division.First, "create-only")]
    [TestCase(SplitReadWindow.Transfer, Division.First, "expected-version")]
    [TestCase(SplitReadWindow.Transfer, Division.Later, "get-or-set")]
    [TestCase(SplitReadWindow.Transfer, Division.Later, "create-only")]
    [TestCase(SplitReadWindow.Transfer, Division.Later, "expected-version")]
    [TestCase(SplitReadWindow.Link, Division.Later, "get-or-set")]
    [TestCase(SplitReadWindow.Link, Division.Later, "create-only")]
    [TestCase(SplitReadWindow.Link, Division.Later, "expected-version")]
    public async Task A_conditional_write_that_reaches_a_dividing_leaf_decides_on_the_moved_value(
        SplitReadWindow window, Division division, string call)
    {
        var expected = HybridLogicalClock.Zero;
        var held = await HoldDivisionAsync(
            $"cas-{call}", window, division, asyncCompletion: false, batchTrigger: true,
            async (lattice, _, index) => expected = (await lattice.GetWithVersionAsync(Key(index - 1))).Version);
        var key = Key(held.TriggerIndex - 1);
        ConditionalWriteArrival.Arm(held.Donor);

        Task<bool> wrote = call switch
        {
            "get-or-set" => GetOrSetAsync(),
            "create-only" => held.Lattice.SetIfVersionAsync(key, Rewritten, HybridLogicalClock.Zero),
            _ => held.Lattice.SetIfVersionAsync(key, Rewritten, expected),
        };
        await ConditionalWriteArrival.Reached.WaitAsync(HoldReachedTimeout);
        var stillHeld = !ReadWindowHold.Released;
        await Task.WhenAny(wrote, Task.Delay(500));
        ReadWindowHold.Release();
        await held.Trigger;

        var shouldWrite = call == "expected-version";
        Assert.That(stillHeld, Is.True, "precondition: the call reached the donor while the division was held");
        Assert.That(await wrote, Is.EqualTo(shouldWrite), "the key held an acknowledged value at the expected version");
        await AwaitLinkedAsync(held.Shard, held.LeavesBefore + 1, "the held division to link");
        await AssertReadsAsync(held, shouldWrite ? held.TriggerIndex - 1 : null);

        async Task<bool> GetOrSetAsync() => await held.Lattice.GetOrSetAsync(key, Rewritten) is null;
    }

    /// <summary>
    /// A delete that lands on the donor while its rows are moving is newer than the copy the
    /// sibling holds, so the tombstone is the answer, from the leaf and from its cache.
    /// </summary>
    [TestCase(Division.First)]
    [TestCase(Division.Later)]
    public async Task A_key_deleted_on_a_dividing_leaf_reads_as_absent(Division division)
    {
        var held = await HoldDivisionAsync("deleted", SplitReadWindow.Transfer, division, asyncCompletion: false, batchTrigger: true);
        var donor = _cluster.Client.GetGrain<IBPlusLeafGrain>(held.Donor);
        var cache = _cluster.Client.GetGrain<ILeafCacheGrain>(held.Donor.ToString());
        var key = Key(held.TriggerIndex - 1);
        Assert.That(await donor.GetAsync(key), Is.EqualTo(Value(held.TriggerIndex - 1)), "precondition: the moved row is found");

        // A write that lands on the donor during the transfer: the tombstone is applied to its
        // own rows, as one that was already past its admission when the division began would be.
        await donor.MergeEntriesAsync(new Dictionary<string, LwwValue<byte[]>>
        {
            [key] = LwwValue<byte[]>.Tombstone(new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.AddSeconds(1).UtcTicks }),
        });

        var direct = await donor.GetAsync(key).WaitAsync(InWindowBudget);
        var exists = await donor.ExistsAsync(key).WaitAsync(InWindowBudget);
        var cached = await cache.GetAsync(key).WaitAsync(InWindowBudget);
        var cachedMany = await cache.GetManyAsync([key]).WaitAsync(InWindowBudget);
        var stillHeld = !ReadWindowHold.Released;
        ReadWindowHold.Release();
        await held.Trigger;

        Assert.Multiple(() =>
        {
            Assert.That(stillHeld, Is.True);
            Assert.That(direct, Is.Null);
            Assert.That(exists, Is.False);
            Assert.That(cached, Is.Null);
            Assert.That(cachedMany, Is.Empty);
        });
        await AwaitLinkedAsync(held.Shard, held.LeavesBefore + 1, "the held division to link");
        Assert.That(await held.Lattice.GetAsync(key), Is.Null, "and it stays deleted once the division is linked");
    }

    /// <summary>Every by-key read of the donor and of its cache finds a moved row.</summary>
    [Test]
    public async Task Reads_at_a_dividing_leaf_and_its_cache_find_moved_rows(
        [Values(SplitReadWindow.Transfer, SplitReadWindow.Link)] SplitReadWindow window, [Values] Division division)
    {
        var held = await HoldDivisionAsync("direct", window, division, asyncCompletion: false, batchTrigger: true);
        var donor = _cluster.Client.GetGrain<IBPlusLeafGrain>(held.Donor);
        var cache = _cluster.Client.GetGrain<ILeafCacheGrain>(held.Donor.ToString());
        var index = held.TriggerIndex - 1;
        var (key, value) = (Key(index), Value(index));

        var versioned = await donor.GetWithVersionAsync(key).WaitAsync(InWindowBudget);
        var many = await donor.GetManyAsync([Key(held.TriggerIndex - 3), key, "k999"]).WaitAsync(InWindowBudget);
        var cachedMany = await cache.GetManyAsync([key, "k999"]).WaitAsync(InWindowBudget);
        var single = await donor.GetAsync(key).WaitAsync(InWindowBudget);
        var cached = await cache.GetAsync(key).WaitAsync(InWindowBudget);
        var exists = await donor.ExistsAsync(key).WaitAsync(InWindowBudget);
        var cachedExists = await cache.ExistsAsync(key).WaitAsync(InWindowBudget);
        var absent = await cache.ExistsAsync("k999").WaitAsync(InWindowBudget);
        var stillHeld = !ReadWindowHold.Released;
        ReadWindowHold.Release();
        await held.Trigger;

        Assert.Multiple(() =>
        {
            Assert.That(stillHeld, Is.True, "the reads must not wait for the division");
            Assert.That(versioned.Value, Is.EqualTo(value));
            Assert.That(versioned.LeafRoutingGeneration, Is.Zero, "the answer describes another leaf, so it carries no routing stamp");
            Assert.That(many, Has.Count.EqualTo(2));
            Assert.That(many[key], Is.EqualTo(value));
            Assert.That(cachedMany.Keys, Is.EqualTo(new[] { key }));
            Assert.That(single, Is.EqualTo(value));
            Assert.That(cached, Is.EqualTo(value));
            Assert.That(exists, Is.True);
            Assert.That(cachedExists, Is.True);
            Assert.That(absent, Is.False);
        });
    }

    /// <summary>Signals the first conditional write that arrives at one leaf.</summary>
    private static class ConditionalWriteArrival
    {
        private static GrainId _leaf;
        private static TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static Task Reached => _reached.Task;

        internal static void Arm(GrainId leaf)
        {
            _reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _leaf = leaf;
        }

        internal static void Disarm() => _leaf = default;

        internal static void Observe(IIncomingGrainCallContext context)
        {
            if (context.TargetId == _leaf
                && context.InterfaceMethod?.Name is nameof(IBPlusLeafGrain.GetOrSetAsync)
                    or nameof(IBPlusLeafGrain.GetOrSetStampedAsync)
                    or nameof(IBPlusLeafGrain.SetIfVersionAsync)
                    or nameof(IBPlusLeafGrain.SetIfVersionStampedAsync))
            {
                _reached.TrySetResult();
            }
        }
    }

    private sealed class ConditionalWriteArrivalFilter : IIncomingGrainCallFilter
    {
        public Task Invoke(IIncomingGrainCallContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            ConditionalWriteArrival.Observe(context);
            return context.Invoke();
        }
    }
}
