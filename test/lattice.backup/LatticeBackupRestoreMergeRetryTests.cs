using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// The restore's per-shard merge runs inside the shard-activation retry envelope,
/// so a cold shard root that times out its activation seed does not fail the
/// restore in its Applying phase (issue #6405).
/// </summary>
public sealed class LatticeBackupRestoreMergeRetryTests
{
    [Test]
    public async Task MergeShardBatchWithRetryAsync_retries_a_shard_activation_timeout_and_applies_the_batch()
    {
        var shard = Substitute.For<IShardRootGrain>();
        var batch = new Dictionary<string, LwwValue<byte[]>>();
        shard.MergeManyAsync(batch, Arg.Any<bool>()).Returns(
            _ => Task.FromException(new ShardActivationTimeoutException("cold shard")),
            _ => Task.CompletedTask);

        await LatticeBackupRestoreService.MergeShardBatchWithRetryAsync(shard, batch, CancellationToken.None);

        await shard.Received(2).MergeManyAsync(batch, Arg.Any<bool>());
    }

    [Test]
    public void MergeShardBatchWithRetryAsync_does_not_retry_a_non_transient_fault()
    {
        var shard = Substitute.For<IShardRootGrain>();
        var batch = new Dictionary<string, LwwValue<byte[]>>();
        shard.MergeManyAsync(batch, Arg.Any<bool>()).ThrowsAsync(new InvalidOperationException("boom"));

        Assert.ThrowsAsync<InvalidOperationException>(
            () => LatticeBackupRestoreService.MergeShardBatchWithRetryAsync(shard, batch, CancellationToken.None));
        shard.Received(1).MergeManyAsync(batch, Arg.Any<bool>());
    }
}
