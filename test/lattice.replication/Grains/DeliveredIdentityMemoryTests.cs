using NUnit.Framework;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Replication;
using Orleans.Lattice.Replication.Grains;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>Tests for the per-activation delivered-identity memory used by anti-entropy repair (#5714).</summary>
[TestFixture]
public sealed class DeliveredIdentityMemoryTests
{
    private const string Peer = "cluster-b";

    private static readonly LeafReReplayRange Left = new() { StartKey = null, EndKey = "m" };
    private static readonly LeafReReplayRange Right = new() { StartKey = "m", EndKey = null };

    private static LeafProjectionDigest Digest(byte hash, int version = 0) => new()
    {
        Hash = new[] { hash, hash },
        EntryCount = 1,
        CheckpointOffset = 0,
        Version = version,
    };

    private static WalRecord Row(string key, long ticks = 100) => new()
    {
        TreeId = "orders",
        Op = MutationKind.Set,
        Key = key,
        Value = new byte[] { 1 },
        Timestamp = new HybridLogicalClock { WallClockTicks = ticks },
        OriginClusterId = "cluster-a",
    };

    [Test]
    public void IsDelivered_is_true_after_record_under_an_unchanged_digest()
    {
        var memory = new DeliveredIdentityMemory();
        memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(1) }).Record(new[] { Row("b") });

        var next = memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(1) });

        Assert.Multiple(() =>
        {
            Assert.That(next.IsDelivered(Row("b")), Is.True);
            Assert.That(next.IsDelivered(Row("b", ticks: 101)), Is.False);
            Assert.That(next.IsDelivered(Row("c")), Is.False);
        });
    }

    [Test]
    public void Begin_with_a_changed_peer_digest_forgets_the_range()
    {
        var memory = new DeliveredIdentityMemory();
        memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(1) }).Record(new[] { Row("b") });

        var changedHash = memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(2) });
        Assert.That(changedHash.IsDelivered(Row("b")), Is.False);

        memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(1) }).Record(new[] { Row("b") });
        var changedVersion = memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(1, version: 1) });
        Assert.That(changedVersion.IsDelivered(Row("b")), Is.False);
    }

    [Test]
    public void Begin_forgets_a_range_that_is_no_longer_localised()
    {
        var memory = new DeliveredIdentityMemory();
        memory.Begin(Peer, 0, new[] { Left, Right }, new[] { Digest(1), Digest(2) })
            .Record(new[] { Row("b"), Row("x") });
        Assert.That(memory.Count(Peer, 0), Is.EqualTo(2));

        var next = memory.Begin(Peer, 0, new[] { Right }, new[] { Digest(2) });

        Assert.Multiple(() =>
        {
            Assert.That(memory.Count(Peer, 0), Is.EqualTo(1));
            Assert.That(next.IsDelivered(Row("x")), Is.True);
            Assert.That(next.IsDelivered(Row("b")), Is.False);
        });
    }

    [Test]
    public void Record_without_aligned_digests_remembers_nothing()
    {
        var memory = new DeliveredIdentityMemory();
        var scope = memory.Begin(Peer, 0, new[] { Left }, Array.Empty<LeafProjectionDigest>());

        scope.Record(new[] { Row("b") });

        Assert.Multiple(() =>
        {
            Assert.That(scope.IsDelivered(Row("b")), Is.False);
            Assert.That(memory.Count(Peer, 0), Is.Zero);
        });
    }

    [Test]
    public void Record_past_the_bound_clears_the_memory()
    {
        var memory = new DeliveredIdentityMemory(maxIdentities: 2);
        var scope = memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(1) });

        scope.Record(new[] { Row("a"), Row("b") });
        Assert.That(memory.Count(Peer, 0), Is.EqualTo(2));

        scope.Record(new[] { Row("c") });
        Assert.That(memory.Count(Peer, 0), Is.Zero);
    }

    [Test]
    public void Forget_drops_only_the_named_peer_and_shard()
    {
        var memory = new DeliveredIdentityMemory();
        memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(1) }).Record(new[] { Row("b") });
        memory.Begin(Peer, 1, new[] { Left }, new[] { Digest(1) }).Record(new[] { Row("b") });

        memory.Forget(Peer, 0);

        Assert.Multiple(() =>
        {
            Assert.That(memory.Count(Peer, 0), Is.Zero);
            Assert.That(memory.Count(Peer, 1), Is.EqualTo(1));
        });
    }

    [Test]
    public void Retain_forgets_departed_peers_and_retired_shards()
    {
        var memory = new DeliveredIdentityMemory();
        memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(1) }).Record(new[] { Row("b") });
        memory.Begin(Peer, 1, new[] { Left }, new[] { Digest(1) }).Record(new[] { Row("b") });
        memory.Begin("gone", 0, new[] { Left }, new[] { Digest(1) }).Record(new[] { Row("b") });

        memory.Retain(new[] { Peer }, new[] { 0 });

        Assert.Multiple(() =>
        {
            Assert.That(memory.Count(Peer, 0), Is.EqualTo(1));
            Assert.That(memory.Count(Peer, 1), Is.Zero);
            Assert.That(memory.Count("gone", 0), Is.Zero);
        });
    }

    [Test]
    public async Task RecordingSink_records_only_a_batch_the_peer_accepted_in_full()
    {
        var memory = new DeliveredIdentityMemory();
        var scope = memory.Begin(Peer, 0, new[] { Left }, new[] { Digest(1) });

        var partial = new DeliveredIdentityMemory.RecordingSink(new FixedSink(accepted: 1), scope);
        await partial.ReplayAsync(Peer, "orders", new[] { Row("a"), Row("b") }, CancellationToken.None);
        Assert.That(memory.Count(Peer, 0), Is.Zero);

        var full = new DeliveredIdentityMemory.RecordingSink(new FixedSink(accepted: 2), scope);
        var shipped = await full.ReplayAsync(Peer, "orders", new[] { Row("a"), Row("b") }, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(shipped, Is.EqualTo(2));
            Assert.That(scope.IsDelivered(Row("a")), Is.True);
            Assert.That(scope.IsDelivered(Row("b")), Is.True);
        });
    }

    private sealed class FixedSink(int accepted) : ILeafReReplaySink
    {
        public ValueTask<int> ReplayAsync(
            string peer, string treeName, IReadOnlyList<WalRecord> entries, CancellationToken cancellationToken)
            => new(accepted);
    }
}
