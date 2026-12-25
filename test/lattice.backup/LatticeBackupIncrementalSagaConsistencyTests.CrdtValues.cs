using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// Issue #7106: the log holds only the change of a counter, set or map, and an increment has no place for
/// it. Up to v10.6.0 it stored an empty row, which a restore put over the value of the base.
/// </summary>
public sealed partial class LatticeBackupIncrementalSagaConsistencyTests
{
    private const string MapTree = "increment-of-a-map";

    /// <summary>
    /// What v10.6.0 wrote for a base with a counter at 1, which was then increased, a new counter
    /// "later", and "plain" set to "new".
    /// </summary>
    private const string IncrementOfV1060 =
        "IAAHIehAD2NvdW50ZXLBASHogOBuCIePYt8IAQHgAQEBAcEBwQEBJeAg6EALbGF0ZXLBASHogEnLCIePYt8IAQHgAQEBAcEBwQEBJeAg"
        + "6EALcGxhaW5BB25ldyHogCkVCYePYt8IAQHgAQEBAcEBwQHBAeDg";

    [TestCase("counter", false)]
    [TestCase("counter", true)]
    [TestCase("set", false)]
    [TestCase("set", true)]
    [TestCase("map", false)]
    public async Task A_crdt_value_changed_after_the_base_is_restored_whole(string kind, bool inBatch)
    {
        var treeId = kind == "map" ? MapTree : TreeName(kind);
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await ChangeAsync(tree, kind, 1, inBatch: false);
        var backup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)));
        for (var change = 2; change <= 3; change++)
        {
            await ChangeAsync(tree, kind, change, inBatch);
            backup = await IncrementAsync(treeId, backup.BackupId);
            Assert.That(backup.Manifest.Kind, Is.EqualTo(BackupKind.Full), "an increment cannot hold the change");
        }

        Assert.That(await CountAsync(tree, kind), Is.EqualTo(3), "precondition: the source");
        var target = kind == "map" ? $"{MapTree}-restored" : $"{treeId}-restored";
        var result = await Restore.RestoreAsync(new LatticeRestoreRequest(backup.BackupId, targetTreeId: target));

        Assert.That(await CountAsync(_cluster.GrainFactory.GetGrain<ILattice>(target), kind), Is.EqualTo(3));
        Assert.That(result.KeysWithMissingChanges, Is.Zero);
    }

    /// <summary>Values that did not change need no full backup, and a tree can hold ordinary values, too.</summary>
    [Test]
    public async Task A_counter_that_did_not_change_leaves_the_backup_an_increment()
    {
        var treeId = TreeName("unchanged");
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await ChangeAsync(tree, "counter", 1, inBatch: false);
        await tree.SetAsync("plain", Bytes("old"));
        var baseBackup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)));
        await tree.SetAsync("plain", Bytes("new"));

        var increment = await IncrementAsync(treeId, baseBackup.BackupId);
        await Restore.RestoreAsync(new LatticeRestoreRequest(increment.BackupId, targetTreeId: $"{treeId}-restored"));

        var restored = _cluster.GrainFactory.GetGrain<ILattice>($"{treeId}-restored");
        Assert.That(increment.Manifest.Kind, Is.EqualTo(BackupKind.Incremental));
        Assert.That(await CountAsync(restored, "counter"), Is.EqualTo(1));
        Assert.That(await restored.GetAsync("plain"), Is.EqualTo(Bytes("new")));
    }

    [Test]
    public async Task An_increment_of_an_older_release_keeps_the_bases_counter_and_says_what_is_missing(
        [Values(1, LatticeRestoreRequest.DefaultApplyBatchSize)] int applyBatchSize)
    {
        var (treeId, old) = await IncrementOfAnOlderReleaseAsync();

        var result = await Restore.RestoreAsync(
            new LatticeRestoreRequest(old.Id, targetTreeId: $"{treeId}-restored", applyBatchSize: applyBatchSize));

        var restored = _cluster.GrainFactory.GetGrain<ILattice>($"{treeId}-restored");
        Assert.That(await CountAsync(restored, "counter"), Is.EqualTo(1), "the base's value");
        Assert.That(await restored.ExistsAsync("later"), Is.False, "no empty value where the base has none");
        Assert.That(await restored.GetAsync("plain"), Is.EqualTo(Bytes("new")));
        Assert.That(result.KeysWithMissingChanges, Is.EqualTo(2));
    }

    [Test]
    public async Task A_health_check_warns_of_an_increment_of_an_older_release_that_lacks_changes()
    {
        var (_, old) = await IncrementOfAnOlderReleaseAsync();
        var health = SiloServices.GetRequiredService<ILatticeBackupHealthService>();

        var report = await health.VerifyAsync(old.Id);

        Assert.That(report.Status, Is.EqualTo(BackupHealthStatus.Warning));
        Assert.That(report.Explanation, Does.Contain("at least 2 counters, sets or maps"));
        Assert.That((await health.VerifyAsync(old.BaseBackupId!)).Status, Is.EqualTo(BackupHealthStatus.Healthy));
    }

    /// <summary>A chunk that cannot be read must not hide what is wrong: its hash.</summary>
    [Test]
    public async Task A_damaged_increment_is_refused_for_its_hash()
    {
        var (treeId, old) = await IncrementOfAnOlderReleaseAsync();
        var artifact = old.ContentDescriptors[0].ArtifactId;
        await SiloServices.GetRequiredService<ILatticeBackupSink>().WriteArtifactAsync(artifact, OneChunk([0xff, 0xff, 0xff, 0xff]));

        Assert.That(
            async () => await Restore.RestoreAsync(new LatticeRestoreRequest(old.Id, targetTreeId: $"{treeId}-restored")),
            Throws.InstanceOf<LatticeRestoreValidationException>().With.Message.Contains("integrity"));
        var report = await SiloServices.GetRequiredService<ILatticeBackupHealthService>().VerifyAsync(old.Id);
        Assert.That(report.HashMismatchArtifactIds, Is.EqualTo(new[] { artifact }));
    }

    /// <summary>A further increment, also of ordinary values only, would leave the chain incomplete.</summary>
    [Test]
    public async Task No_increment_is_built_on_one_of_an_older_release_that_lacks_changes()
    {
        var (treeId, old) = await IncrementOfAnOlderReleaseAsync();
        await _cluster.GrainFactory.GetGrain<ILattice>(treeId).SetAsync("plain", Bytes("newest"));

        var next = await IncrementAsync(treeId, old.Id);

        Assert.That(next.Manifest.Kind, Is.EqualTo(BackupKind.Full));
    }

    /// <summary>The same increment without a counter is a base like any other.</summary>
    [Test]
    public async Task An_increment_is_built_on_one_of_an_older_release_that_lacks_nothing()
    {
        var (treeId, old) = await IncrementOfAnOlderReleaseAsync(onlyPlain: true);
        await _cluster.GrainFactory.GetGrain<ILattice>(treeId).SetAsync("plain", Bytes("newest"));

        var next = await IncrementAsync(treeId, old.Id);

        Assert.That((next.Manifest.Kind, next.Manifest.BaseBackupId), Is.EqualTo((BackupKind.Incremental, old.Id)));
    }

    private Task<LatticeBackupCaptureResult> IncrementAsync(string treeId, string baseBackupId) =>
        Incremental.CaptureIncrementalAsync(
            new LatticeBackupIncrementalCaptureRequest("inc", BackupScopeSelector.WholeTree(treeId), baseBackupId));

    /// <summary>A base with a counter at 1, and on it the increment that v10.6.0 wrote, an hour later.</summary>
    private async Task<(string TreeId, BackupManifest Old)> IncrementOfAnOlderReleaseAsync(bool onlyPlain = false)
    {
        var treeId = TreeName("old");
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await ChangeAsync(tree, "counter", 1, inBatch: false);
        var baseBackup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)));
        var serializer = SiloServices.GetRequiredService<Serializer>();
        var later = DateTime.UtcNow.AddHours(1).Ticks;
        var rows = serializer.Deserialize<LwwEntry[]>(Convert.FromBase64String(IncrementOfV1060))!
            .Select(row => row with { Timestamp = row.Timestamp with { WallClockTicks = later } }).ToArray();
        Assert.That(rows.Select(r => (r.Key, r.Value is null, r.IsTombstone)),
            Is.EqualTo(new[] { ("counter", true, false), ("later", true, false), ("plain", false, false) }), "precondition: what v10.6.0 wrote");
        if (onlyPlain) rows = [rows[^1]];
        var bytes = serializer.SerializeToArray(rows);
        var sink = SiloServices.GetRequiredService<ILatticeBackupSink>();
        var artifact = $"artifact-{Guid.NewGuid():N}";
        await sink.WriteArtifactAsync(artifact, OneChunk(bytes));
        var of = baseBackup.Manifest;
        var old = new BackupManifest(
            $"old-{Guid.NewGuid():N}", "inc", DateTimeOffset.UtcNow, BackupKind.Incremental, of.Scope, of.ConsistencyCut, of.Topology, of.StructuralDigest,
            [.. rows.Select(row => new BackupKeyDescriptor(row.Key, row.Value is null ? BackupKeyMergeMode.Crdt : BackupKeyMergeMode.LastWriterWins, null))],
            [new BackupContentDescriptor(artifact, BackupContentHash.Compute(bytes), bytes.Length, 1, of.Scope)],
            of.Provenance, baseBackup.BackupId, capturingClusterId: of.CapturingClusterId);
        await sink.WriteManifestAsync(old);
        await SiloServices.GetRequiredService<ILatticeBackupCatalogStore>().RegisterAsync(old);
        return (treeId, old);
    }

    private static async IAsyncEnumerable<ReadOnlyMemory<byte>> OneChunk(byte[] bytes)
    {
        await Task.Yield();
        yield return bytes;
    }

    private async Task ChangeAsync(ILattice tree, string kind, int change, bool inBatch)
    {
        var replica = $"r{change}";
        if (inBatch)
        {
            await _cluster.GrainFactory.BeginAtomicWrite($"op-{Guid.NewGuid():N}").ForTree(tree.GetPrimaryKeyString()).SetMany([
                kind == "set"
                    ? await tree.OrSet(kind).StageAddAsync(Bytes(replica), replica)
                    : await tree.GCounter(kind).StageIncrementAsync(replica)]).CommitAsync();
            return;
        }

        if (kind == "set") await tree.OrSet(kind).AddAsync(Bytes(replica), replica);
        else if (kind == "counter") await tree.GCounter(kind).IncrementAsync(replica);
        else
        {
            var value = new PnCounter();
            value.Increment(replica);
            await tree.OrMap<string, PnCounter>(kind).SetAsync(replica, replica, value);
        }
    }

    private static async Task<int> CountAsync(ILattice tree, string kind)
    {
        if (kind == "counter") return (int)await tree.GCounter(kind).ValueAsync();
        var count = 0;
        for (var change = 1; change <= 3; change++)
        {
            if (kind == "set" ? await tree.OrSet(kind).ContainsAsync(Bytes($"r{change}")) : await tree.OrMap<string, PnCounter>(kind).GetValueAsync($"r{change}") is not null)
                count++;
        }

        return count;
    }
}
