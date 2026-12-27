using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests;

public class LatticeOptionsValidatorTests
{
    private static ValidateOptionsResult Validate(Action<LatticeOptions> configure)
    {
        var options = new LatticeOptions();
        configure(options);
        var validator = new LatticeOptionsValidator();
        return validator.Validate(null, options);
    }

    [Test]
    public void Valid_defaults_pass()
    {
        var result = Validate(_ => { });
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void QueueCapacity_null_succeeds()
    {
        var result = Validate(o => o.QueueCapacity = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1)]
    [TestCase(1000)]
    public void QueueCapacity_positive_succeeds(int value)
    {
        var result = Validate(o => o.QueueCapacity = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void QueueCapacity_below_one_fails(int value)
    {
        var result = Validate(o => o.QueueCapacity = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("QueueCapacity"));
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void KeysPageSize_must_be_positive(int value)
    {
        var result = Validate(o => o.KeysPageSize = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("KeysPageSize"));
    }

    [TestCase(0L)]
    [TestCase(1L)]
    [TestCase(4L * 1024 * 1024)]
    public void LeafHydrationResidentBytes_zero_or_positive_succeeds(long value)
    {
        var result = Validate(o => o.LeafHydrationResidentBytes = value);
        Assert.That(result.Succeeded, Is.True,
            "0 leaves the resident snapshot footprint unbounded; a positive value caps it");
    }

    [TestCase(-1L)]
    [TestCase(long.MinValue)]
    public void LeafHydrationResidentBytes_negative_fails(long value)
    {
        var result = Validate(o => o.LeafHydrationResidentBytes = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("LeafHydrationResidentBytes"));
    }

    [Test]
    public void MaxKeyLength_null_succeeds()
    {
        var result = Validate(o => o.MaxKeyLength = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1)]
    [TestCase(4096)]
    public void MaxKeyLength_positive_succeeds(int value)
    {
        var result = Validate(o => o.MaxKeyLength = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void MaxKeyLength_below_one_fails(int value)
    {
        var result = Validate(o => o.MaxKeyLength = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("MaxKeyLength"));
    }

    [Test]
    public void MaxValueSizeBytes_null_succeeds()
    {
        var result = Validate(o => o.MaxValueSizeBytes = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1)]
    [TestCase(1048576)]
    public void MaxValueSizeBytes_positive_succeeds(int value)
    {
        var result = Validate(o => o.MaxValueSizeBytes = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void MaxValueSizeBytes_below_one_fails(int value)
    {
        var result = Validate(o => o.MaxValueSizeBytes = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("MaxValueSizeBytes"));
    }

    [Test]
    public void MaxCacheValueBytes_null_succeeds()
    {
        var result = Validate(o => o.MaxCacheValueBytes = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1L)]
    [TestCase(268435456L)]
    public void MaxCacheValueBytes_positive_succeeds(long value)
    {
        var result = Validate(o => o.MaxCacheValueBytes = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0L)]
    [TestCase(-1L)]
    public void MaxCacheValueBytes_below_one_fails(long value)
    {
        var result = Validate(o => o.MaxCacheValueBytes = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("MaxCacheValueBytes"));
    }

    [Test]
    public void MaxClusterConcurrentAutoSplits_null_succeeds()
    {
        var result = Validate(o => o.MaxClusterConcurrentAutoSplits = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1)]
    [TestCase(64)]
    public void MaxClusterConcurrentAutoSplits_positive_succeeds(int value)
    {
        var result = Validate(o => o.MaxClusterConcurrentAutoSplits = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void MaxClusterConcurrentAutoSplits_below_one_fails(int value)
    {
        var result = Validate(o => o.MaxClusterConcurrentAutoSplits = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("MaxClusterConcurrentAutoSplits"));
    }

    [TestCase(null, true)]
    [TestCase(1, true)]
    [TestCase(0, false)]
    [TestCase(-1, false)]
    public void MaxConcurrentBatchWritesPerShard_is_null_or_at_least_one(int? value, bool valid)
    {
        var result = Validate(o => o.MaxConcurrentBatchWritesPerShard = value);
        Assert.That(result.Succeeded, Is.EqualTo(valid));
        if (!valid) Assert.That(result.FailureMessage, Does.Contain("MaxConcurrentBatchWritesPerShard"));
    }

    [Test]
    public void MaxLiveKeys_null_succeeds()
    {
        var result = Validate(o => o.MaxLiveKeys = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1L)]
    [TestCase(5_000_000L)]
    public void MaxLiveKeys_positive_succeeds(long value)
    {
        var result = Validate(o => o.MaxLiveKeys = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0L)]
    [TestCase(-1L)]
    public void MaxLiveKeys_below_one_fails(long value)
    {
        var result = Validate(o => o.MaxLiveKeys = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("MaxLiveKeys"));
    }

    [Test]
    public void MaxEstimatedBytes_null_succeeds()
    {
        var result = Validate(o => o.MaxEstimatedBytes = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1L)]
    [TestCase(1073741824L)]
    public void MaxEstimatedBytes_positive_succeeds(long value)
    {
        var result = Validate(o => o.MaxEstimatedBytes = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0L)]
    [TestCase(-1L)]
    public void MaxEstimatedBytes_below_one_fails(long value)
    {
        var result = Validate(o => o.MaxEstimatedBytes = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("MaxEstimatedBytes"));
    }

    [Test]
    public void TxRegistryShardCount_defaults_to_1()
    {
        Assert.Multiple(() =>
        {
            Assert.That(LatticeOptions.DefaultTxRegistryShardCount, Is.EqualTo(1));
            Assert.That(LatticeOptions.MaxTxRegistryShardCount, Is.EqualTo(256));
            Assert.That(new LatticeOptions().TxRegistryShardCount, Is.EqualTo(LatticeOptions.DefaultTxRegistryShardCount));
        });
    }

    [TestCase(1)]
    [TestCase(8)]
    [TestCase(256)]
    public void TxRegistryShardCount_in_range_succeeds(int count)
    {
        var result = Validate(o => o.TxRegistryShardCount = count);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0)]
    [TestCase(-1)]
    [TestCase(257)]
    public void TxRegistryShardCount_out_of_range_fails(int count)
    {
        var result = Validate(o => o.TxRegistryShardCount = count);
        Assert.Multiple(() =>
        {
            Assert.That(result.Failed, Is.True);
            Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.TxRegistryShardCount)));
        });
    }

    [Test]
    public void TxRegistryAdmissionBudgetBytes_defaults_to_768_KiB()
    {
        Assert.Multiple(() =>
        {
            Assert.That(LatticeOptions.DefaultTxRegistryAdmissionBudgetBytes, Is.EqualTo(768L * 1024));
            Assert.That(new LatticeOptions().TxRegistryAdmissionBudgetBytes, Is.EqualTo(LatticeOptions.DefaultTxRegistryAdmissionBudgetBytes));
            Assert.That(Validate(_ => { }).Succeeded, Is.True);
        });
    }

    [Test]
    public void TxRegistryAdmissionBudgetBytes_null_succeeds()
    {
        var result = Validate(o => o.TxRegistryAdmissionBudgetBytes = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1L)]
    [TestCase(4_000_000L)]
    public void TxRegistryAdmissionBudgetBytes_positive_succeeds(long value)
    {
        var result = Validate(o => o.TxRegistryAdmissionBudgetBytes = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0L)]
    [TestCase(-1L)]
    public void TxRegistryAdmissionBudgetBytes_below_one_fails(long value)
    {
        var result = Validate(o => o.TxRegistryAdmissionBudgetBytes = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("TxRegistryAdmissionBudgetBytes"));
    }

    [Test]
    public void AdmissionAdvisoryLiveKeys_null_succeeds()
    {
        var result = Validate(o => o.AdmissionAdvisoryLiveKeys = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1L)]
    [TestCase(4_000_000L)]
    public void AdmissionAdvisoryLiveKeys_positive_succeeds(long value)
    {
        var result = Validate(o => o.AdmissionAdvisoryLiveKeys = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0L)]
    [TestCase(-1L)]
    public void AdmissionAdvisoryLiveKeys_below_one_fails(long value)
    {
        var result = Validate(o => o.AdmissionAdvisoryLiveKeys = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("AdmissionAdvisoryLiveKeys"));
    }

    [Test]
    public void AdmissionAdvisoryBytes_null_succeeds()
    {
        var result = Validate(o => o.AdmissionAdvisoryBytes = null);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1L)]
    [TestCase(536870912L)]
    public void AdmissionAdvisoryBytes_positive_succeeds(long value)
    {
        var result = Validate(o => o.AdmissionAdvisoryBytes = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0L)]
    [TestCase(-1L)]
    public void AdmissionAdvisoryBytes_below_one_fails(long value)
    {
        var result = Validate(o => o.AdmissionAdvisoryBytes = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain("AdmissionAdvisoryBytes"));
    }

    [Test]
    public void Valid_custom_values_pass()
    {
        var result = Validate(o =>
        {
            o.KeysPageSize = 1;
        });
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void MaxLeafReplayEntries_must_be_at_least_one(int value)
    {
        var result = Validate(o => o.MaxLeafReplayEntries = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.MaxLeafReplayEntries)));
    }

    [Test]
    public void MaxLeafReplayEntries_at_one_passes()
    {
        var result = Validate(o => o.MaxLeafReplayEntries = 1);
        Assert.That(result.Succeeded, Is.True);
    }

    // --- issue #1030: WAL replay throttles ------------------------------

    [TestCase(-2)]
    [TestCase(-8)]
    public void WalMaterialiserMaxConcurrentReplays_below_auto_fails(int value)
    {
        var result = Validate(o => o.WalMaterialiserMaxConcurrentReplays = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage,
            Does.Contain(nameof(LatticeOptions.WalMaterialiserMaxConcurrentReplays)));
    }

    [TestCase(-1)]
    [TestCase(0)]
    [TestCase(1)]
    [TestCase(32)]
    public void WalMaterialiserMaxConcurrentReplays_auto_zero_or_positive_passes(int value)
    {
        var result = Validate(o => o.WalMaterialiserMaxConcurrentReplays = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalMaterialiserMaxConcurrentReplays_default_is_auto_with_a_remote_ceiling_of_32()
    {
        Assert.That(new LatticeOptions().WalMaterialiserMaxConcurrentReplays, Is.EqualTo(-1));
        Assert.That(LatticeOptions.DefaultWalMaterialiserMaxConcurrentReplays,
            Is.EqualTo(LatticeOptions.AutoWalMaterialiserMaxConcurrentReplays));
        Assert.That(LatticeOptions.RemoteWalMaterialiserMaxConcurrentReplays, Is.EqualTo(32));
    }

    [TestCase(-1)]
    [TestCase(-256)]
    public void WalReplayMaxRecordsPerTurn_negative_fails(int value)
    {
        var result = Validate(o => o.WalReplayMaxRecordsPerTurn = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage,
            Does.Contain(nameof(LatticeOptions.WalReplayMaxRecordsPerTurn)));
    }

    [TestCase(0)]
    [TestCase(1)]
    [TestCase(256)]
    public void WalReplayMaxRecordsPerTurn_non_negative_passes(int value)
    {
        var result = Validate(o => o.WalReplayMaxRecordsPerTurn = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalReplayMaxRecordsPerTurn_default_is_256()
    {
        Assert.That(new LatticeOptions().WalReplayMaxRecordsPerTurn, Is.EqualTo(256));
        Assert.That(LatticeOptions.DefaultWalReplayMaxRecordsPerTurn, Is.EqualTo(256));
    }

    // Issue #2898. A width below one cannot be served at all: a zero-width read
    // returns nothing and the replay loop never advances, so the floor is a
    // real servability boundary rather than a tidiness convention. There is
    // deliberately no upper bound - every positive width IS servable, because
    // the width is a request the provider may refuse and a refusal for memory
    // pressure is what the narrow-and-retry already handles. An invented
    // ceiling would be a constant with no derivation, which is the defect class
    // this epic is about.

    [TestCase(0)]
    [TestCase(-1)]
    [TestCase(-256)]
    public void WalReplaySliceBudget_below_one_fails(int value)
    {
        var result = Validate(o => o.WalReplaySliceBudget = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage,
            Does.Contain(nameof(LatticeOptions.WalReplaySliceBudget)));
    }

    [TestCase(1)]
    [TestCase(64)]
    [TestCase(256)]
    [TestCase(int.MaxValue)]
    public void WalReplaySliceBudget_positive_passes(int value)
    {
        var result = Validate(o => o.WalReplaySliceBudget = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalReplaySliceBudget_default_is_256()
    {
        Assert.That(new LatticeOptions().WalReplaySliceBudget, Is.EqualTo(256));
        Assert.That(LatticeOptions.DefaultWalReplaySliceBudget, Is.EqualTo(256));
    }

    [TestCase(-1)]
    [TestCase(-100)]
    public void LeafSnapshotReClassifyEveryNCheckpoints_must_be_non_negative(int value)
    {
        var result = Validate(o => o.LeafSnapshotReClassifyEveryNCheckpoints = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage,
            Does.Contain(nameof(LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints)));
    }

    [TestCase(0)]
    [TestCase(1)]
    [TestCase(64)]
    public void LeafSnapshotReClassifyEveryNCheckpoints_non_negative_passes(int value)
    {
        var result = Validate(o => o.LeafSnapshotReClassifyEveryNCheckpoints = value);
        Assert.That(result.Succeeded, Is.True);
    }

    // --- v6.0.1 ship-default pins --------------------------------------
    // One per knob the throughput campaign flipped from a v6.0.0 baseline.
    // Each pin asserts (a) the live property's default matches the named
    // constant, and (b) the named constant carries the documented value.
    // The constant indirection exists so a future re-tune lands in one
    // place; the pin catches a future blind edit that flips the default
    // without coordinating with the docs / changelog.

    [Test]
    public void WalMaxPendingBatches_default_is_sixteen()
    {
        Assert.That(new LatticeOptions().WalMaxPendingBatches, Is.EqualTo(16));
        Assert.That(LatticeOptions.DefaultWalMaxPendingBatches, Is.EqualTo(16));
    }

    [Test]
    public void DirtyLeafFlushIntervalMs_default_is_fifty_ms()
    {
        Assert.That(new LatticeOptions().DirtyLeafFlushIntervalMs, Is.EqualTo(50));
        Assert.That(LatticeOptions.DefaultDirtyLeafFlushIntervalMs, Is.EqualTo(50));
    }

    [TestCase(0)]
    [TestCase(-1)]
    [TestCase(-8)]
    public void WalPartitions_must_be_at_least_one(int value)
    {
        var result = Validate(o => o.WalPartitions = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalPartitions)));
    }

    [TestCase(1)]
    [TestCase(2)]
    [TestCase(8)]
    [TestCase(1024)]
    public void WalPartitions_positive_passes(int value)
    {
        var result = Validate(o => o.WalPartitions = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalPartitions_default_is_eight()
    {
        Assert.That(new LatticeOptions().WalPartitions, Is.EqualTo(8));
        Assert.That(LatticeOptions.DefaultWalPartitions, Is.EqualTo(8));
    }

    [Test]
    public void WalFlushTimeout_default_is_fifteen_seconds()
    {
        Assert.That(new LatticeOptions().WalFlushTimeout, Is.EqualTo(TimeSpan.FromSeconds(15)));
        Assert.That(LatticeOptions.DefaultWalFlushTimeout, Is.EqualTo(TimeSpan.FromSeconds(15)));
    }

    [Test]
    public void WalFlushTimeout_positive_passes()
    {
        var result = Validate(o => o.WalFlushTimeout = TimeSpan.FromSeconds(5));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalFlushTimeout_infinite_passes()
    {
        var result = Validate(o => o.WalFlushTimeout = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalFlushTimeout_zero_fails()
    {
        var result = Validate(o => o.WalFlushTimeout = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalFlushTimeout)));
    }

    [Test]
    public void WalFlushTimeout_negative_fails()
    {
        var result = Validate(o => o.WalFlushTimeout = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalFlushTimeout)));
    }

    [Test]
    public void BulkAppendCatchUpBudget_default_is_ten_seconds()
    {
        Assert.That(new LatticeOptions().BulkAppendCatchUpBudget, Is.EqualTo(TimeSpan.FromSeconds(10)));
        Assert.That(LatticeOptions.DefaultBulkAppendCatchUpBudget, Is.EqualTo(TimeSpan.FromSeconds(10)));
    }

    [Test]
    public void BulkAppendCatchUpBudget_negative_fails()
    {
        var result = Validate(o => o.BulkAppendCatchUpBudget = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.BulkAppendCatchUpBudget)));
    }

    [Test]
    public void ShardForwardTimeout_default_is_fifteen_seconds()
    {
        Assert.That(new LatticeOptions().ShardForwardTimeout, Is.EqualTo(TimeSpan.FromSeconds(15)));
        Assert.That(LatticeOptions.DefaultShardForwardTimeout, Is.EqualTo(TimeSpan.FromSeconds(15)));
    }

    [Test]
    public void ShardForwardTimeout_positive_passes()
    {
        var result = Validate(o => o.ShardForwardTimeout = TimeSpan.FromSeconds(5));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void ShardForwardTimeout_infinite_passes()
    {
        var result = Validate(o => o.ShardForwardTimeout = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void ShardForwardTimeout_zero_fails()
    {
        var result = Validate(o => o.ShardForwardTimeout = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.ShardForwardTimeout)));
    }

    [Test]
    public void ShardForwardTimeout_negative_fails()
    {
        var result = Validate(o => o.ShardForwardTimeout = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.ShardForwardTimeout)));
    }

    [Test]
    public void EmptyTreeProbeBudget_default_is_ten_seconds()
    {
        Assert.That(new LatticeOptions().EmptyTreeProbeBudget, Is.EqualTo(TimeSpan.FromSeconds(10)));
        Assert.That(LatticeOptions.DefaultEmptyTreeProbeBudget, Is.EqualTo(TimeSpan.FromSeconds(10)));
    }

    [Test]
    public void EmptyTreeProbeBudget_positive_passes()
    {
        var result = Validate(o => o.EmptyTreeProbeBudget = TimeSpan.FromSeconds(5));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void EmptyTreeProbeBudget_infinite_passes()
    {
        var result = Validate(o => o.EmptyTreeProbeBudget = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void EmptyTreeProbeBudget_zero_fails()
    {
        var result = Validate(o => o.EmptyTreeProbeBudget = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.EmptyTreeProbeBudget)));
    }

    [Test]
    public void EmptyTreeProbeBudget_negative_fails()
    {
        var result = Validate(o => o.EmptyTreeProbeBudget = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.EmptyTreeProbeBudget)));
    }

    [Test]
    public void ActivationReadyTimeout_default_is_fifteen_seconds()
    {
        Assert.That(new LatticeOptions().ActivationReadyTimeout, Is.EqualTo(TimeSpan.FromSeconds(15)));
        Assert.That(LatticeOptions.DefaultActivationReadyTimeout, Is.EqualTo(TimeSpan.FromSeconds(15)));
    }

    [Test]
    public void ActivationReadyTimeout_positive_passes()
    {
        var result = Validate(o => o.ActivationReadyTimeout = TimeSpan.FromSeconds(5));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void DigestPublishTimeout_default_is_fifteen_seconds()
    {
        Assert.That(new LatticeOptions().DigestPublishTimeout, Is.EqualTo(TimeSpan.FromSeconds(15)));
        Assert.That(LatticeOptions.DefaultDigestPublishTimeout, Is.EqualTo(TimeSpan.FromSeconds(15)));
    }

    [Test]
    public void DigestPublishTimeout_positive_passes()
    {
        var result = Validate(o => o.DigestPublishTimeout = TimeSpan.FromSeconds(5));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void ActivationReadyTimeout_infinite_passes()
    {
        var result = Validate(o => o.ActivationReadyTimeout = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void DigestPublishTimeout_infinite_passes()
    {
        var result = Validate(o => o.DigestPublishTimeout = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void ActivationReadyTimeout_zero_fails()
    {
        var result = Validate(o => o.ActivationReadyTimeout = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.ActivationReadyTimeout)));
    }

    [Test]
    public void ActivationReadyTimeout_negative_fails()
    {
        var result = Validate(o => o.ActivationReadyTimeout = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.ActivationReadyTimeout)));
    }

    [Test]
    public void DigestPublishTimeout_zero_fails()
    {
        var result = Validate(o => o.DigestPublishTimeout = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.DigestPublishTimeout)));
    }

    [Test]
    public void DigestPublishTimeout_negative_fails()
    {
        var result = Validate(o => o.DigestPublishTimeout = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.DigestPublishTimeout)));
    }

    [Test]
    public void WalAppendDispatchTimeout_default_is_thirty_seconds()
    {
        Assert.That(new LatticeOptions().WalAppendDispatchTimeout, Is.EqualTo(TimeSpan.FromSeconds(30)));
        Assert.That(LatticeOptions.DefaultWalAppendDispatchTimeout, Is.EqualTo(TimeSpan.FromSeconds(30)));
    }

    [Test]
    public void WalAppendDispatchTimeout_positive_passes()
    {
        var result = Validate(o => o.WalAppendDispatchTimeout = TimeSpan.FromSeconds(5));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalAppendDispatchTimeout_infinite_passes()
    {
        var result = Validate(o => o.WalAppendDispatchTimeout = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalAppendDispatchTimeout_zero_fails()
    {
        var result = Validate(o => o.WalAppendDispatchTimeout = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalAppendDispatchTimeout)));
    }

    [Test]
    public void WalAppendDispatchTimeout_negative_fails()
    {
        var result = Validate(o => o.WalAppendDispatchTimeout = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalAppendDispatchTimeout)));
    }

    [Test]
    public void WalFlushPreflightTimeout_default_is_five_seconds()
    {
        Assert.That(new LatticeOptions().WalFlushPreflightTimeout, Is.EqualTo(TimeSpan.FromSeconds(5)));
        Assert.That(LatticeOptions.DefaultWalFlushPreflightTimeout, Is.EqualTo(TimeSpan.FromSeconds(5)));
    }

    [Test]
    public void WalFlushPreflightTimeout_positive_passes()
    {
        var result = Validate(o => o.WalFlushPreflightTimeout = TimeSpan.FromMilliseconds(50));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalFlushPreflightTimeout_infinite_passes()
    {
        var result = Validate(o => o.WalFlushPreflightTimeout = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalFlushPreflightTimeout_zero_fails()
    {
        var result = Validate(o => o.WalFlushPreflightTimeout = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalFlushPreflightTimeout)));
    }

    [Test]
    public void WalFlushPreflightTimeout_negative_fails()
    {
        var result = Validate(o => o.WalFlushPreflightTimeout = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalFlushPreflightTimeout)));
    }

    [Test]
    public void WalDrainBudget_default_is_seventy_five_seconds()
    {
        Assert.That(new LatticeOptions().WalDrainBudget, Is.EqualTo(TimeSpan.FromSeconds(75)));
        Assert.That(LatticeOptions.DefaultWalDrainBudget, Is.EqualTo(TimeSpan.FromSeconds(75)));
    }

    [Test]
    public void WalDrainBudget_default_is_five_times_default_flush_timeout()
    {
        // The default is documented as 5 * WalFlushTimeout. Pin the
        // relationship so a future change to WalFlushTimeout does not
        // silently break the documented scaling.
        Assert.That(LatticeOptions.DefaultWalDrainBudget,
            Is.EqualTo(LatticeOptions.DefaultWalFlushTimeout * 5),
            "WalDrainBudget default must remain 5 * WalFlushTimeout default per the documented scaling rule.");
    }

    [Test]
    public void WalDrainBudget_positive_passes()
    {
        var result = Validate(o => o.WalDrainBudget = TimeSpan.FromSeconds(5));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalDrainBudget_infinite_passes()
    {
        var result = Validate(o => o.WalDrainBudget = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalDrainBudget_zero_fails()
    {
        var result = Validate(o => o.WalDrainBudget = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalDrainBudget)));
    }

    [Test]
    public void WalDrainBudget_negative_fails()
    {
        var result = Validate(o => o.WalDrainBudget = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalDrainBudget)));
    }

    [Test]
    public void WalSaturationSampleInterval_default_is_two_hundred_milliseconds()
    {
        Assert.That(new LatticeOptions().WalSaturationSampleInterval, Is.EqualTo(TimeSpan.FromMilliseconds(200)));
        Assert.That(LatticeOptions.DefaultWalSaturationSampleInterval, Is.EqualTo(TimeSpan.FromMilliseconds(200)));
    }

    [Test]
    public void WalSaturationSampleInterval_positive_passes()
    {
        var result = Validate(o => o.WalSaturationSampleInterval = TimeSpan.FromMilliseconds(50));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalSaturationSampleInterval_infinite_passes()
    {
        // Infinite explicitly disables the sampler - signal pins to Healthy.
        var result = Validate(o => o.WalSaturationSampleInterval = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalSaturationSampleInterval_zero_fails()
    {
        var result = Validate(o => o.WalSaturationSampleInterval = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalSaturationSampleInterval)));
    }

    [Test]
    public void WalSaturationSampleInterval_negative_fails()
    {
        // Use -1s (not -1ms) because -1ms equals Timeout.InfiniteTimeSpan
        // and is therefore explicitly allowed as the "disable sampler"
        // sentinel.
        var result = Validate(o => o.WalSaturationSampleInterval = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalSaturationSampleInterval)));
    }

    [Test]
    public void StarvationDriveBudget_default_is_four_wal_drain_budgets()
    {
        // Issue #3065. Asserted as the multiple rather than as the literal five
        // minutes, because the derivation is what is load-bearing: the budget
        // must exceed a legitimately slow full replay, and a full replay is
        // bounded by the drain budget per partition. Restating "5 minutes"
        // alone would let the two drift apart silently.
        Assert.That(
            LatticeOptions.DefaultStarvationDriveBudget,
            Is.EqualTo(4 * LatticeOptions.DefaultWalDrainBudget));
        Assert.That(new LatticeOptions().StarvationDriveBudget, Is.EqualTo(LatticeOptions.DefaultStarvationDriveBudget));

        // The declaration-order hazard this default sits one edit away from: a
        // static readonly derived from a field declared BELOW it initialises
        // from that field's default, so moving this declaration above
        // DefaultWalDrainBudget yields TimeSpan.Zero - silently, and the
        // "4 x" assertion above would still hold, because 0 == 4 * 0. Pin the
        // absolute value too, so the reordering cannot pass.
        Assert.That(LatticeOptions.DefaultStarvationDriveBudget, Is.EqualTo(TimeSpan.FromMinutes(5)));
        Assert.That(LatticeOptions.DefaultStarvationDriveBudget, Is.GreaterThan(TimeSpan.Zero));
    }

    [Test]
    public void StarvationDriveBudget_positive_passes()
    {
        var result = Validate(o => o.StarvationDriveBudget = TimeSpan.FromSeconds(30));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void StarvationDriveBudget_infinite_fails()
    {
        // Deliberately NOT an escape hatch, unlike WalSaturationSampleInterval
        // above. An infinite budget restores exactly the defect this option
        // exists to bound: a drive parked in host-supplied storage holding one
        // of two per-silo replay permits forever. A knob whose extreme value
        // reintroduces the outage is a trap, so it is rejected at validation
        // rather than honoured at runtime.
        var result = Validate(o => o.StarvationDriveBudget = Timeout.InfiniteTimeSpan);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.StarvationDriveBudget)));
    }

    [Test]
    public void StarvationDriveBudget_zero_fails()
    {
        var result = Validate(o => o.StarvationDriveBudget = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.StarvationDriveBudget)));
    }

    [Test]
    public void StarvationDriveBudget_negative_fails()
    {
        var result = Validate(o => o.StarvationDriveBudget = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.StarvationDriveBudget)));
    }

    [Test]
    public void LeafReplayBarrierWaitBudget_default_is_fifteen_seconds_below_scan_stall_ceiling()
    {
        Assert.That(new LatticeOptions().LeafReplayBarrierWaitBudget, Is.EqualTo(TimeSpan.FromSeconds(15)));
        // The stall ceiling derives from Orleans' default 30 s response timeout minus the headroom.
        Assert.That(
            LatticeOptions.DefaultLeafReplayBarrierWaitBudget,
            Is.LessThan(TimeSpan.FromSeconds(30) - LatticeOptions.DefaultMaxScanPageStallHeadroom));
        Assert.That(Validate(_ => { }).Succeeded, Is.True);
    }

    [Test]
    public void LeafReplayBarrierWaitBudget_positive_passes()
    {
        var result = Validate(o => o.LeafReplayBarrierWaitBudget = TimeSpan.FromSeconds(5));
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0L)]
    [TestCase(-10_000_000L)]
    [TestCase(-10_000L)]
    public void LeafReplayBarrierWaitBudget_non_positive_or_infinite_fails(long ticks)
    {
        // -10_000 ticks is Timeout.InfiniteTimeSpan: an unbounded wait restores the #6447 wedge.
        var result = Validate(o => o.LeafReplayBarrierWaitBudget = TimeSpan.FromTicks(ticks));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.LeafReplayBarrierWaitBudget)));
    }

    [Test]
    public void WalSaturationThrottledRatio_default_is_zero_point_seventy_five()
    {
        Assert.That(new LatticeOptions().WalSaturationThrottledRatio, Is.EqualTo(0.75));
        Assert.That(LatticeOptions.DefaultWalSaturationThrottledRatio, Is.EqualTo(0.75));
    }

    [TestCase(0.0)]
    [TestCase(0.5)]
    [TestCase(1.0)]
    public void WalSaturationThrottledRatio_in_range_passes(double value)
    {
        var result = Validate(o => o.WalSaturationThrottledRatio = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(-0.01)]
    [TestCase(1.01)]
    [TestCase(double.NaN)]
    public void WalSaturationThrottledRatio_out_of_range_fails(double value)
    {
        var result = Validate(o => o.WalSaturationThrottledRatio = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalSaturationThrottledRatio)));
    }

    [Test]
    public void WalSaturationDispatchTimeoutThreshold_default_is_one()
    {
        Assert.That(new LatticeOptions().WalSaturationDispatchTimeoutThreshold, Is.EqualTo(1));
        Assert.That(LatticeOptions.DefaultWalSaturationDispatchTimeoutThreshold, Is.EqualTo(1));
    }

    [Test]
    public void WalSaturationDispatchTimeoutThreshold_positive_passes()
    {
        var result = Validate(o => o.WalSaturationDispatchTimeoutThreshold = 5);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void WalSaturationDispatchTimeoutThreshold_non_positive_fails(int value)
    {
        var result = Validate(o => o.WalSaturationDispatchTimeoutThreshold = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalSaturationDispatchTimeoutThreshold)));
    }

    [Test]
    public void WalSaturationProviderFailureRateThreshold_default_is_one()
    {
        Assert.That(new LatticeOptions().WalSaturationProviderFailureRateThreshold, Is.EqualTo(1));
        Assert.That(LatticeOptions.DefaultWalSaturationProviderFailureRateThreshold, Is.EqualTo(1));
    }

    [Test]
    public void WalSaturationProviderFailureRateThreshold_positive_passes()
    {
        var result = Validate(o => o.WalSaturationProviderFailureRateThreshold = 5);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalSaturationProviderFailureRateThreshold_zero_passes()
    {
        // Zero is the documented "disable the provider-failure-rate
        // trigger entirely" sentinel. The validator must accept it
        // (unlike the dispatch-timeout-threshold counterpart, where
        // zero is rejected because the dispatch-timeout signal cannot
        // be opted out of independently of the sampler interval).
        var result = Validate(o => o.WalSaturationProviderFailureRateThreshold = 0);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalSaturationProviderFailureRateThreshold_negative_fails()
    {
        var result = Validate(o => o.WalSaturationProviderFailureRateThreshold = -1);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalSaturationProviderFailureRateThreshold)));
    }

    [Test]
    public void WalSaturationRecoveryWindow_default_is_one_second()
    {
        Assert.That(new LatticeOptions().WalSaturationRecoveryWindow, Is.EqualTo(TimeSpan.FromSeconds(1)));
        Assert.That(LatticeOptions.DefaultWalSaturationRecoveryWindow, Is.EqualTo(TimeSpan.FromSeconds(1)));
    }

    [Test]
    public void WalSaturationRecoveryWindow_positive_passes()
    {
        var result = Validate(o => o.WalSaturationRecoveryWindow = TimeSpan.FromMilliseconds(500));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalSaturationRecoveryWindow_zero_passes()
    {
        // Zero is the documented "disable the upgrade entirely" sentinel
        // that restores the per-tick classifier behaviour the sampler
        // shipped with before the recovery-window upgrade. Validator
        // must accept it (unlike most TimeSpan options where zero is
        // rejected as a no-op).
        var result = Validate(o => o.WalSaturationRecoveryWindow = TimeSpan.Zero);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalSaturationRecoveryWindow_infinite_passes()
    {
        // Infinite holds the Throttled floor forever after the first
        // Saturated observation - the documented sentinel.
        var result = Validate(o => o.WalSaturationRecoveryWindow = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalSaturationRecoveryWindow_negative_fails()
    {
        // -1s is not the InfiniteTimeSpan sentinel (which is -1ms);
        // it is a genuine negative TimeSpan and must be rejected.
        var result = Validate(o => o.WalSaturationRecoveryWindow = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalSaturationRecoveryWindow)));
    }

    // --- Paced recovery release batch (#3402) ---

    [Test]
    public void WalSaturationRecoveryReleaseBatch_default_matches_the_admission_pipeline_depth()
    {
        // The batch is sized to refill one partition's admission
        // pipeline per sampler tick, so it tracks WalMaxPendingBatches.
        Assert.That(new LatticeOptions().WalSaturationRecoveryReleaseBatch, Is.EqualTo(16));
        Assert.That(LatticeOptions.DefaultWalSaturationRecoveryReleaseBatch, Is.EqualTo(16));
        Assert.That(
            LatticeOptions.DefaultWalSaturationRecoveryReleaseBatch,
            Is.EqualTo(LatticeOptions.DefaultWalMaxPendingBatches));
    }

    [Test]
    public void WalSaturationRecoveryReleaseBatch_positive_passes()
    {
        var result = Validate(o => o.WalSaturationRecoveryReleaseBatch = 4);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalSaturationRecoveryReleaseBatch_zero_passes()
    {
        // Zero is the documented "disable pacing" sentinel restoring the
        // pre-#3402 release-every-parked-waiter behaviour.
        var result = Validate(o => o.WalSaturationRecoveryReleaseBatch = 0);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalSaturationRecoveryReleaseBatch_negative_fails()
    {
        var result = Validate(o => o.WalSaturationRecoveryReleaseBatch = -1);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalSaturationRecoveryReleaseBatch)));
    }

    // --- Admission-gate saturation wait budget ---

    [Test]
    public void WalAdmissionSaturationWaitBudget_default_is_five_seconds()
    {
        Assert.That(new LatticeOptions().WalAdmissionSaturationWaitBudget, Is.EqualTo(TimeSpan.FromSeconds(5)));
        Assert.That(LatticeOptions.DefaultWalAdmissionSaturationWaitBudget, Is.EqualTo(TimeSpan.FromSeconds(5)));
    }

    [Test]
    public void WalAdmissionSaturationWaitBudget_positive_passes()
    {
        var result = Validate(o => o.WalAdmissionSaturationWaitBudget = TimeSpan.FromSeconds(10));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalAdmissionSaturationWaitBudget_zero_passes()
    {
        // Zero is the documented operator opt-out: the admission
        // gate is bypassed entirely (the historical
        // pre-admission-gate behaviour). The validator must accept
        // it (unlike most TimeSpan options where zero is rejected
        // as a no-op).
        var result = Validate(o => o.WalAdmissionSaturationWaitBudget = TimeSpan.Zero);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalAdmissionSaturationWaitBudget_infinite_passes()
    {
        // Infinite waits forever on WaitForHealthyAsync - the
        // documented sentinel.
        var result = Validate(o => o.WalAdmissionSaturationWaitBudget = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalAdmissionSaturationWaitBudget_negative_fails()
    {
        // -1s is not the InfiniteTimeSpan sentinel (which is -1ms);
        // it is a genuine negative TimeSpan and must be rejected.
        var result = Validate(o => o.WalAdmissionSaturationWaitBudget = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalAdmissionSaturationWaitBudget)));
    }

    [Test]
    public void WalAdmissionSaturationCallBudget_default_is_fifteen_seconds()
    {
        // (#3390) Finite from 10.0; Timeout.InfiniteTimeSpan retains the
        // pre-10.0 unbounded behaviour.
        Assert.That(new LatticeOptions().WalAdmissionSaturationCallBudget, Is.EqualTo(TimeSpan.FromSeconds(15)));
        Assert.That(LatticeOptions.DefaultWalAdmissionSaturationCallBudget, Is.EqualTo(TimeSpan.FromSeconds(15)));
    }

    [Test]
    public void WalAdmissionSaturationCallBudget_positive_passes()
    {
        var result = Validate(o => o.WalAdmissionSaturationCallBudget = TimeSpan.FromSeconds(15));
        Assert.That(result.Failed, Is.False);
    }

    [Test]
    public void WalAdmissionSaturationCallBudget_zero_passes()
    {
        // Zero means "never wait at the gate within a call", which is a
        // coherent fail-fast posture rather than a misconfiguration.
        var result = Validate(o => o.WalAdmissionSaturationCallBudget = TimeSpan.Zero);
        Assert.That(result.Failed, Is.False);
    }

    [Test]
    public void WalAdmissionSaturationCallBudget_infinite_passes()
    {
        var result = Validate(o => o.WalAdmissionSaturationCallBudget = Timeout.InfiniteTimeSpan);
        Assert.That(result.Failed, Is.False);
    }

    [Test]
    public void WalAdmissionSaturationCallBudget_negative_fails()
    {
        var result = Validate(o => o.WalAdmissionSaturationCallBudget = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalAdmissionSaturationCallBudget)));
    }

    [Test]
    public void SetManyFanOutBudget_default_is_thirty_seconds()
    {
        // (#3386) Finite from 10.0; Timeout.InfiniteTimeSpan retains the
        // pre-10.0 unbounded behaviour.
        Assert.That(new LatticeOptions().SetManyFanOutBudget, Is.EqualTo(TimeSpan.FromSeconds(30)));
        Assert.That(LatticeOptions.DefaultSetManyFanOutBudget, Is.EqualTo(TimeSpan.FromSeconds(30)));
    }

    [Test]
    public void SetManyFanOutBudget_positive_passes()
    {
        var result = Validate(o => o.SetManyFanOutBudget = TimeSpan.FromSeconds(5));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void SetManyFanOutBudget_infinite_passes()
    {
        // The documented escape hatch: restore the historical unbounded wait
        // on the slowest fan-out branch.
        var result = Validate(o => o.SetManyFanOutBudget = Timeout.InfiniteTimeSpan);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void SetManyFanOutBudget_zero_fails()
    {
        // Unlike WalAdmissionSaturationWaitBudget, zero is NOT a
        // disable sentinel here. A zero budget would refuse every
        // batch write immediately, which is never a useful
        // configuration and is far more likely to be a mistake than
        // an intention, so it is rejected rather than honoured.
        var result = Validate(o => o.SetManyFanOutBudget = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.SetManyFanOutBudget)));
    }

    [Test]
    public void SetManyFanOutBudget_negative_fails()
    {
        // -1s is not the InfiniteTimeSpan sentinel (which is -1ms);
        // it is a genuine negative TimeSpan and must be rejected.
        var result = Validate(o => o.SetManyFanOutBudget = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.SetManyFanOutBudget)));
    }

    [Test]
    public void WalThrottledAdmissionPace_default_is_twenty_five_milliseconds()
    {
        Assert.That(new LatticeOptions().WalThrottledAdmissionPace, Is.EqualTo(TimeSpan.FromMilliseconds(25)));
        Assert.That(LatticeOptions.DefaultWalThrottledAdmissionPace, Is.EqualTo(TimeSpan.FromMilliseconds(25)));
    }

    [Test]
    public void WalThrottledAdmissionPace_positive_passes()
    {
        var result = Validate(o => o.WalThrottledAdmissionPace = TimeSpan.FromMilliseconds(50));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalThrottledAdmissionPace_zero_passes()
    {
        // Zero is the documented operator opt-out: local pacing is
        // disabled entirely.
        var result = Validate(o => o.WalThrottledAdmissionPace = TimeSpan.Zero);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalThrottledAdmissionPace_negative_fails()
    {
        var result = Validate(o => o.WalThrottledAdmissionPace = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalThrottledAdmissionPace)));
    }

    [Test]
    public void WalDrainLagConsumerFreshness_default_is_five_minutes()
    {
        Assert.That(new LatticeOptions().WalDrainLagConsumerFreshness, Is.EqualTo(TimeSpan.FromMinutes(5)));
        Assert.That(LatticeOptions.DefaultWalDrainLagConsumerFreshness, Is.EqualTo(TimeSpan.FromMinutes(5)));
    }

    [Test]
    public void WalDrainLagConsumerFreshness_positive_passes()
    {
        var result = Validate(o => o.WalDrainLagConsumerFreshness = TimeSpan.FromMinutes(1));
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalDrainLagConsumerFreshness_zero_passes()
    {
        // Zero is the documented compatibility setting: the lag plane
        // includes every registered consumer, matching the historical input.
        var result = Validate(o => o.WalDrainLagConsumerFreshness = TimeSpan.Zero);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void WalDrainLagConsumerFreshness_negative_fails()
    {
        var result = Validate(o => o.WalDrainLagConsumerFreshness = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.WalDrainLagConsumerFreshness)));
    }

    [Test]
    public void DefaultLockLeaseDuration_zero_fails()
    {
        // A zero fallback lease is granted verbatim, so LeaseExpiresAtTicks equals
        // the grant instant and the lock is reclaimable immediately - two callers
        // can then believe they hold it.
        var result = Validate(o => o.DefaultLockLeaseDuration = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.DefaultLockLeaseDuration)));
    }

    [Test]
    public void DefaultLockLeaseDuration_negative_fails()
    {
        var result = Validate(o => o.DefaultLockLeaseDuration = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.DefaultLockLeaseDuration)));
    }

    [Test]
    public void MaxLockLeaseDuration_zero_fails()
    {
        // Non-positive does not mean "no ceiling": LatticeLockGrain.ResolveLeaseTicks
        // only clamps when the ceiling is positive, so zero silently disables the cap
        // that every lease-duration doc promises is always applied.
        var result = Validate(o => o.MaxLockLeaseDuration = TimeSpan.Zero);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.MaxLockLeaseDuration)));
    }

    [Test]
    public void MaxLockLeaseDuration_negative_fails()
    {
        var result = Validate(o => o.MaxLockLeaseDuration = TimeSpan.FromSeconds(-1));
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.MaxLockLeaseDuration)));
    }

    [Test]
    public void MaxLockLeaseDuration_below_default_lease_fails()
    {
        var result = Validate(o =>
        {
            o.DefaultLockLeaseDuration = TimeSpan.FromMinutes(2);
            o.MaxLockLeaseDuration = TimeSpan.FromMinutes(1);
        });
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.MaxLockLeaseDuration)));
    }

    [Test]
    public void MaxLockLeaseDuration_equal_to_default_lease_passes()
    {
        // The documented invariant is "at least the default", so the boundary must
        // not be rejected.
        var result = Validate(o =>
        {
            o.DefaultLockLeaseDuration = TimeSpan.FromMinutes(2);
            o.MaxLockLeaseDuration = TimeSpan.FromMinutes(2);
        });
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(1d)]
    [TestCase(1.5d)]
    [TestCase(10d)]
    public void HotShardMinSkewRatio_non_negative_succeeds(double value)
    {
        // A ratio at or below 1.0 is the documented opt-out that restores pure
        // rate-based split admission.
        var result = Validate(o =>
        {
            o.HotShardMinSkewRatio = value;
            o.HotShardConsolidationSkewRatio = 0.5d;
        });
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void HotShardMinSkewRatio_negative_fails()
    {
        var result = Validate(o => o.HotShardMinSkewRatio = -0.1d);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.HotShardMinSkewRatio)));
    }

    [Test]
    public void HotShardMinSkewRatio_nan_fails()
    {
        var result = Validate(o => o.HotShardMinSkewRatio = double.NaN);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.HotShardMinSkewRatio)));
    }

    [Test]
    public void HotShardConsolidationSkewRatio_negative_fails()
    {
        var result = Validate(o => o.HotShardConsolidationSkewRatio = -1d);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.HotShardConsolidationSkewRatio)));
    }

    [Test]
    public void HotShardConsolidationSkewRatio_nan_fails()
    {
        var result = Validate(o => o.HotShardConsolidationSkewRatio = double.NaN);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.HotShardConsolidationSkewRatio)));
    }

    [TestCase(1.5d)]
    [TestCase(2d)]
    public void HotShardConsolidationSkewRatio_at_or_above_the_split_ratio_fails(double value)
    {
        // Overlapping trigger regions let the split and consolidation control
        // loops oscillate: split a tree, immediately consolidate it, repeat.
        var result = Validate(o =>
        {
            o.HotShardMinSkewRatio = 1.5d;
            o.HotShardConsolidationSkewRatio = value;
        });
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.HotShardConsolidationSkewRatio)));
    }

    [Test]
    public void HotShardConsolidationSkewRatio_ordering_is_not_enforced_when_the_skew_gate_is_disabled()
    {
        // With the split-skew gate off there is no skew region to overlap with.
        var result = Validate(o =>
        {
            o.HotShardMinSkewRatio = 1d;
            o.HotShardConsolidationSkewRatio = 5d;
        });
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(0)]
    [TestCase(1024)]
    public void HotShardMinShardEntries_non_negative_succeeds(int value)
    {
        var result = Validate(o => o.HotShardMinShardEntries = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [Test]
    public void HotShardMinShardEntries_negative_fails()
    {
        var result = Validate(o => o.HotShardMinShardEntries = -1);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.HotShardMinShardEntries)));
    }

    [TestCase(0)]
    [TestCase(1)]
    [TestCase(LatticeOptions.DefaultLeafSnapshotMaxCoverageLagSeconds)]
    [TestCase(430)]
    [TestCase(LatticeOptions.MaxLeafSnapshotCoverageLagSeconds)]
    public void LeafSnapshotMaxCoverageLagSeconds_within_range_succeeds(int value)
    {
        var result = Validate(o => o.LeafSnapshotMaxCoverageLagSeconds = value);
        Assert.That(result.Succeeded, Is.True);
    }

    /// <summary>
    /// The ceiling is a real bound, not decoration. The option exists so that a
    /// leaf held permanently active by read traffic cannot hold its tree's WAL
    /// trim floor indefinitely (issue #3194); a lag configured in weeks concedes
    /// exactly the property the option was added to guarantee, so it is rejected
    /// at configuration time rather than silently accepted.
    /// </summary>
    [TestCase(-1)]
    [TestCase(LatticeOptions.MaxLeafSnapshotCoverageLagSeconds + 1)]
    [TestCase(int.MaxValue)]
    public void LeafSnapshotMaxCoverageLagSeconds_outside_range_fails(int value)
    {
        var result = Validate(o => o.LeafSnapshotMaxCoverageLagSeconds = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.LeafSnapshotMaxCoverageLagSeconds)));
    }

    [TestCase(0)]
    [TestCase(1)]
    [TestCase(LatticeOptions.DefaultLeafCheckpointStallCheckIntervalSeconds)]
    [TestCase(LatticeOptions.MaxLeafCheckpointStallCheckIntervalSeconds)]
    public void LeafCheckpointStallCheckIntervalSeconds_within_range_succeeds(int value)
    {
        var result = Validate(o => o.LeafCheckpointStallCheckIntervalSeconds = value);
        Assert.That(result.Succeeded, Is.True);
    }

    [TestCase(-1)]
    [TestCase(LatticeOptions.MaxLeafCheckpointStallCheckIntervalSeconds + 1)]
    public void LeafCheckpointStallCheckIntervalSeconds_outside_range_fails(int value)
    {
        var result = Validate(o => o.LeafCheckpointStallCheckIntervalSeconds = value);
        Assert.That(result.Failed, Is.True);
        Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.LeafCheckpointStallCheckIntervalSeconds)));
    }
}