using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// the dormant seam - translation invariants between <see cref="LatticeMutation"/>
/// and <see cref="WalRecord"/>. Mirrors the field-by-field semantics
/// established by the existing <c>ReplicationMutationObserver</c>.
/// </summary>
[TestFixture]
public class WalRecordConverterTests
{
    [Test]
    public void ToWalRecord_translates_Set_mutation_with_all_fields()
    {
        var txId = Guid.NewGuid();
        var mutation = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            EndExclusiveKey = null,
            Value = new byte[] { 1, 2, 3 },
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            IsTombstone = false,
            ExpiresAtTicks = 12345L,
            OriginClusterId = null,
            VectorClock = null,
            TransactionId = txId,
            AtomicBatchSize = 7,
            AtomicBatchIndex = 3,
            Category = MutationCategory.User,
            Delta = new byte[] { 9, 9 },
        };

        var entry = WalRecordConverter.ToWalRecord(mutation, LatticeMergeMode.LwwRegister, "cluster-A");

        Assert.Multiple(() =>
        {
            Assert.That(entry.TreeId, Is.EqualTo("tree-A"));
            Assert.That(entry.Op, Is.EqualTo(MutationKind.Set));
            Assert.That(entry.Key, Is.EqualTo("k"));
            Assert.That(entry.EndExclusiveKey, Is.Null);
            Assert.That(entry.Value, Is.EqualTo(new byte[] { 1, 2, 3 }));
            Assert.That(entry.Timestamp, Is.EqualTo(mutation.Timestamp));
            Assert.That(entry.IsTombstone, Is.False);
            Assert.That(entry.ExpiresAtTicks, Is.EqualTo(12345L));
            Assert.That(entry.OriginClusterId, Is.EqualTo("cluster-A"));
            Assert.That(entry.Mode, Is.EqualTo(LatticeMergeMode.LwwRegister));
            Assert.That(entry.Delta, Is.EqualTo(new byte[] { 9, 9 }));
            Assert.That(entry.TransactionId, Is.EqualTo(txId));
            Assert.That(entry.AtomicBatchSize, Is.EqualTo(7));
            Assert.That(entry.AtomicBatchIndex, Is.EqualTo(3));
        });
    }

    [Test]
    public void ToWalRecord_preserves_existing_origin_over_supplied_default()
    {
        var mutation = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            Value = Array.Empty<byte>(),
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            OriginClusterId = "remote-origin",
        };

        var entry = WalRecordConverter.ToWalRecord(mutation, LatticeMergeMode.LwwRegister, "local-cluster");

        Assert.That(entry.OriginClusterId, Is.EqualTo("remote-origin"));
    }

    [Test]
    public void ToWalRecord_translates_DeleteRange()
    {
        var mutation = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.DeleteRange,
            Key = "a",
            EndExclusiveKey = "z",
            IsTombstone = true,
            Timestamp = HybridLogicalClock.Zero,
        };

        var entry = WalRecordConverter.ToWalRecord(mutation, LatticeMergeMode.LwwRegister, "cluster-A");

        Assert.Multiple(() =>
        {
            Assert.That(entry.Op, Is.EqualTo(MutationKind.DeleteRange));
            Assert.That(entry.Key, Is.EqualTo("a"));
            Assert.That(entry.EndExclusiveKey, Is.EqualTo("z"));
            Assert.That(entry.IsTombstone, Is.True);
            Assert.That(entry.MatchedKeys, Is.Null, "unconditional range delete carries no explicit key set");
        });
    }

    [Test]
    public void ToWalRecord_round_trips_predicate_filtered_DeleteRange_MatchedKeys()
    {
        var matched = new[] { "a", "c", "e" };
        var mutation = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.DeleteRange,
            Key = "a",
            EndExclusiveKey = "z",
            IsTombstone = true,
            Timestamp = HybridLogicalClock.Zero,
            MatchedKeys = matched,
        };

        var entry = WalRecordConverter.ToWalRecord(mutation, LatticeMergeMode.LwwRegister, "cluster-A");
        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.Multiple(() =>
        {
            Assert.That(entry.MatchedKeys, Is.EqualTo(matched), "ToWalRecord must copy the matched key set");
            Assert.That(roundTripped.MatchedKeys, Is.EqualTo(matched), "FromWalRecord must restore the matched key set");
            Assert.That(roundTripped.Kind, Is.EqualTo(MutationKind.DeleteRange));
        });
    }

    [Test]
    public void FromWalRecord_defaults_MatchedKeys_to_null_for_unconditional_range_delete()
    {
        var mutation = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.DeleteRange,
            Key = "a",
            EndExclusiveKey = "z",
            IsTombstone = true,
            Timestamp = HybridLogicalClock.Zero,
        };

        var roundTripped = WalRecordConverter.FromWalRecord(
            WalRecordConverter.ToWalRecord(mutation, LatticeMergeMode.LwwRegister, "cluster-A"));

        Assert.That(roundTripped.MatchedKeys, Is.Null);
    }

    [Test]
    public void ToWalRecord_clones_VectorClock_defensively()
    {
        var vc = new VersionVector();
        vc.Tick("origin-A");

        var mutation = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            Value = Array.Empty<byte>(),
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            VectorClock = vc,
        };

        var entry = WalRecordConverter.ToWalRecord(mutation, LatticeMergeMode.LwwRegister, "cluster-A");

        Assert.That(entry.VectorClock, Is.Not.Null);
        Assert.That(entry.VectorClock, Is.Not.SameAs(vc), "must be a defensive clone");
        Assert.That(entry.DependencySummary, Is.SameAs(entry.VectorClock), "summary aliases the cloned frontier");
    }

    [Test]
    public void FromWalRecord_reverses_a_Set_translation()
    {
        var original = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            Value = new byte[] { 7 },
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            ExpiresAtTicks = 999L,
            OriginClusterId = "origin-A",
            Delta = new byte[] { 1 },
        };

        var entry = WalRecordConverter.ToWalRecord(original, LatticeMergeMode.LwwRegister, "cluster-A");
        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.Multiple(() =>
        {
            Assert.That(roundTripped.TreeId, Is.EqualTo(original.TreeId));
            Assert.That(roundTripped.Kind, Is.EqualTo(original.Kind));
            Assert.That(roundTripped.Key, Is.EqualTo(original.Key));
            Assert.That(roundTripped.Value, Is.EqualTo(original.Value));
            Assert.That(roundTripped.Timestamp, Is.EqualTo(original.Timestamp));
            Assert.That(roundTripped.ExpiresAtTicks, Is.EqualTo(original.ExpiresAtTicks));
            Assert.That(roundTripped.OriginClusterId, Is.EqualTo(original.OriginClusterId));
            Assert.That(roundTripped.Delta, Is.EqualTo(original.Delta));
            // TransactionId round-trips verbatim through the wire format
            // (the original here did not set one, so it defaults to Empty).
            Assert.That(roundTripped.TransactionId, Is.EqualTo(Guid.Empty));
            // Category is not on the replication wire today; defaults to User.
            Assert.That(roundTripped.Category, Is.EqualTo(MutationCategory.User));
        });
    }

    [Test]
    public void FromWalRecord_reverses_a_Delete_translation()
    {
        var original = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Delete,
            Key = "k",
            IsTombstone = true,
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
        };

        var entry = WalRecordConverter.ToWalRecord(original, LatticeMergeMode.LwwRegister, "cluster-A");
        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.Multiple(() =>
        {
            Assert.That(roundTripped.Kind, Is.EqualTo(MutationKind.Delete));
            Assert.That(roundTripped.IsTombstone, Is.True);
            Assert.That(roundTripped.Key, Is.EqualTo("k"));
        });
    }

    [Test]
    public void ToWalRecord_preserves_atomic_batch_metadata_round_trip()
    {
        // Producer-side atomic-batch stamping (LatticeAtomicBatchContext +
        // BPlusLeafGrain.MutationObserver) writes AtomicBatchSize/Index and
        // a shared TransactionId onto every per-key LatticeMutation in the
        // batch. The converter is on the WAL read-back path
        // (WalShardGrain.GetPageAsync) and the commit-log write path
        // (WalCommitLogWriter), so it must preserve all three slots
        // verbatim in both directions - otherwise the receiver-side
        // atomic-batch buffer gate (entry.AtomicBatchSize > 0) is unreachable
        // for any cross-cluster atomic batch.
        var txId = Guid.NewGuid();
        var mutation = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            Value = new byte[] { 0xFF },
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            TransactionId = txId,
            AtomicBatchSize = 5,
            AtomicBatchIndex = 2,
        };

        var entry = WalRecordConverter.ToWalRecord(mutation, LatticeMergeMode.LwwRegister, "cluster-A");
        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.Multiple(() =>
        {
            Assert.That(entry.TransactionId, Is.EqualTo(txId), "forward: TransactionId");
            Assert.That(entry.AtomicBatchSize, Is.EqualTo(5), "forward: AtomicBatchSize");
            Assert.That(entry.AtomicBatchIndex, Is.EqualTo(2), "forward: AtomicBatchIndex");
            Assert.That(roundTripped.TransactionId, Is.EqualTo(txId), "reverse: TransactionId");
            Assert.That(roundTripped.AtomicBatchSize, Is.EqualTo(5), "reverse: AtomicBatchSize");
            Assert.That(roundTripped.AtomicBatchIndex, Is.EqualTo(2), "reverse: AtomicBatchIndex");
        });
    }

    [Test]
    public void Conversion_keeps_what_a_batchs_end_says_and_a_copied_deletes_true_stamp()
    {
        var stamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero);
        var end = new LatticeMutation { TreeId = "t", Kind = MutationKind.TxCommit, Key = "0", Timestamp = stamp, TransactionId = Guid.NewGuid(), TakesWholeValues = true, EndsAllKeys = true };
        var delete = new LatticeMutation { TreeId = "t", Kind = MutationKind.Delete, Key = "k", Timestamp = HybridLogicalClock.Tick(stamp), IsTombstone = true, ReplacedAt = stamp };

        var (endRecord, deleteRecord) = (WalRecordConverter.ToWalRecord(end, LatticeMergeMode.LwwRegister, "a"), WalRecordConverter.ToWalRecord(delete, LatticeMergeMode.LwwRegister, "a"));

        Assert.That((endRecord.TakesWholeValues, deleteRecord.TakesWholeValues), Is.EqualTo((true, false)));
        Assert.That((endRecord.EndsAllKeys, deleteRecord.EndsAllKeys, WalRecordConverter.FromWalRecord(endRecord).EndsAllKeys), Is.EqualTo((true, false, true)));
        Assert.That((endRecord.ReplacedAt, deleteRecord.ReplacedAt), Is.EqualTo(((HybridLogicalClock?)null, (HybridLogicalClock?)stamp)));
        Assert.That(WalRecordConverter.FromWalRecord(endRecord).TakesWholeValues);
        Assert.That(WalRecordConverter.FromWalRecord(deleteRecord).ReplacedAt, Is.EqualTo(stamp));
    }

    [Test]
    public void ToWalRecord_leaves_atomic_batch_metadata_at_defaults_for_non_atomic_writes()
    {
        // Non-atomic writes (the default SetAsync path) flow through the
        // same converter; their AtomicBatchSize/Index/TransactionId slots
        // must remain at their wire-compat defaults so the receiver-side
        // gate (AtomicBatchSize > 0) routes them through the point-apply
        // path rather than the buffered atomic-tx path.
        var mutation = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            Value = Array.Empty<byte>(),
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
        };

        var entry = WalRecordConverter.ToWalRecord(mutation, LatticeMergeMode.LwwRegister, "cluster-A");
        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.Multiple(() =>
        {
            Assert.That(entry.AtomicBatchSize, Is.Zero);
            Assert.That(entry.AtomicBatchIndex, Is.Zero);
            Assert.That(entry.TransactionId, Is.EqualTo(Guid.Empty));
            Assert.That(roundTripped.AtomicBatchSize, Is.Zero);
            Assert.That(roundTripped.AtomicBatchIndex, Is.Zero);
            Assert.That(roundTripped.TransactionId, Is.EqualTo(Guid.Empty));
        });
    }
}

[TestFixture]
public class WalRecordConverterShardIndexTests
{
    [Test]
    public void ToWalRecord_mirrors_ShardIndex_to_entry()
    {
        // Forward conversion: the ShardIndex slot stamped on the
        // foreground LatticeMutation must surface verbatim on the
        // resulting WalRecord so receivers (replication apply path,
        // operator tooling) see the originating chain shard.
        var mutation = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            Value = new byte[] { 0xFF },
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            ShardIndex = 4,
        };

        var entry = WalRecordConverter.ToWalRecord(mutation, LatticeMergeMode.LwwRegister, "cluster-A");

        Assert.That(entry.ShardIndex, Is.EqualTo(4));
    }

    [Test]
    public void FromWalRecord_mirrors_ShardIndex_back_to_mutation()
    {
        // Reverse conversion: when a WAL slice is read back at
        // activation-time replay, the persisted ShardIndex must
        // surface on the materialised LatticeMutation so the
        // apply-time filter on the leaf can compare it against the
        // leaf's own persisted shard index.
        var entry = new WalRecord
        {
            TreeId = "tree-A",
            Op = MutationKind.Set,
            Key = "k",
            Value = new byte[] { 0xFF },
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            OriginClusterId = "cluster-A",
            ShardIndex = 6,
        };

        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.That(roundTripped.ShardIndex, Is.EqualTo(6));
    }

    [Test]
    public void Conversion_preserves_ShardIndex_round_trip_through_both_directions()
    {
        var original = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            Value = new byte[] { 7 },
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            ShardIndex = 9,
        };

        var entry = WalRecordConverter.ToWalRecord(original, LatticeMergeMode.LwwRegister, "cluster-A");
        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.Multiple(() =>
        {
            Assert.That(entry.ShardIndex, Is.EqualTo(9), "forward: ShardIndex mirrored to entry");
            Assert.That(roundTripped.ShardIndex, Is.EqualTo(9), "reverse: ShardIndex mirrored back to mutation");
        });
    }

    [Test]
    public void Conversion_leaves_ShardIndex_at_zero_for_unstamped_mutation()
    {
        // Wire-compat: a mutation with no explicit ShardIndex
        // (e.g. legacy producers, V1 single-shard tests) carries
        // the default zero value, and that must survive both
        // conversion directions so the receiver-side filter
        // observes the shard-0 default rather than a corrupted
        // value.
        var original = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            Value = Array.Empty<byte>(),
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
        };

        var entry = WalRecordConverter.ToWalRecord(original, LatticeMergeMode.LwwRegister, "cluster-A");
        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.Multiple(() =>
        {
            Assert.That(entry.ShardIndex, Is.Zero);
            Assert.That(roundTripped.ShardIndex, Is.Zero);
        });
    }

    [Test]
    public void Conversion_round_trips_IsMerge_IsBackstop_and_Category_through_both_directions()
    {
        // The direct-WalRecord builder migration added the IsMerge /
        // IsBackstop / Category slots to WalRecord and rewired
        // FromWalRecord to read Category from
        // the slot rather than hardcode MutationCategory.User. This test
        // pins the additive round-trip so a future revert (which would
        // silently drop these fields on the WAL wire) lights up.
        var original = new LatticeMutation
        {
            TreeId = "tree-A",
            Kind = MutationKind.Set,
            Key = "k",
            Value = new byte[] { 7 },
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            IsMerge = true,
            IsBackstop = true,
            Category = MutationCategory.Maintenance,
        };

        var entry = WalRecordConverter.ToWalRecord(original, LatticeMergeMode.LwwRegister, "cluster-A");
        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.Multiple(() =>
        {
            Assert.That(entry.IsMerge, Is.True, "forward: IsMerge mirrored");
            Assert.That(entry.IsBackstop, Is.True, "forward: IsBackstop mirrored");
            Assert.That(entry.Category, Is.EqualTo(MutationCategory.Maintenance), "forward: Category mirrored");
            Assert.That(roundTripped.IsMerge, Is.True, "reverse: IsMerge round-trips");
            Assert.That(roundTripped.IsBackstop, Is.True, "reverse: IsBackstop round-trips");
            Assert.That(roundTripped.Category, Is.EqualTo(MutationCategory.Maintenance), "reverse: Category round-trips");
        });
    }

    [Test]
    public void FromWalRecord_defaults_legacy_slots_when_record_omits_them()
    {
        // Wire-compat: a WalRecord constructed without setting the
        // additive metadata slots decodes IsMerge=false, IsBackstop=false,
        // Category=User (the MutationCategory enum's zero value), exactly
        // matching the pre-builder hardcoded behaviour of
        // FromWalRecord. Receivers running the post-builder code
        // accept legacy persisted entries that pre-date the slots.
        var entry = new WalRecord
        {
            TreeId = "tree-A",
            Op = MutationKind.Set,
            Key = "k",
            Value = new byte[] { 1 },
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
            OriginClusterId = "cluster-A",
        };

        var roundTripped = WalRecordConverter.FromWalRecord(entry);

        Assert.Multiple(() =>
        {
            Assert.That(roundTripped.IsMerge, Is.False);
            Assert.That(roundTripped.IsBackstop, Is.False);
            Assert.That(roundTripped.Category, Is.EqualTo(MutationCategory.User));
        });
    }

    /// <summary>
    /// A range delete with a scope and no list comes from a build that was never released, and is read like
    /// one of v10.6.0, which has neither.
    /// </summary>
    [Test]
    public void The_scope_of_a_range_delete_without_a_list_is_not_read([Values] bool listed)
    {
        var record = new WalRecord { TreeId = "t", Op = MutationKind.DeleteRange, Key = "a", EndExclusiveKey = "b", MatchedKeys = listed ? ["a"] : null, DeleteScope = DeleteScope.NoneOpen };

        Assert.That(WalRecordConverter.FromWalRecord(record).DeleteScope, listed ? Is.Not.Null : Is.Null);
    }
}
