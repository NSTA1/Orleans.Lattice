using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// Regression coverage for the restore engine's backup-id and set-id existence
/// oracles. The engine reported "no such backup" / "no such set" before it
/// authorized anything, and its authorization refusals named the tree a hidden
/// backup was captured from (or the first hidden member of a set), so a caller
/// with no grant over a backup could learn whether an id existed and which tree it
/// captured. For a caller without cluster-wide backup authority an absent and a
/// hidden id must now be indistinguishable, and no refusal may name a hidden tree.
/// </summary>
[Category("Integration")]
public sealed class LatticeBackupRestoreExistenceOracleTests
{
    private const string Source = "oracle-orders";
    private const string Target = "oracle-orders-clone";
    private const string AbsentId = "0000000000000000000000000000000000000000000000000000000000000000";

    private RestoreClusterFixture _fixture = null!;

    [SetUp]
    public void SetUp() => _fixture = new RestoreClusterFixture();

    [TearDown]
    public async Task TearDown() => await _fixture.DisposeAsync();

    // ---- Single backup restore -------------------------------------------

    [Test]
    public async Task RestoreAsync_without_a_target_denies_an_absent_and_a_hidden_backup_identically()
    {
        await _fixture.InitializeAsync();
        var backupId = await CaptureSourceAsync();
        var restore = RestoreGatedBy(new PerTreeGate());

        await AssertIndistinguishableAsync(
            backupId, id => restore.RestoreAsync(new LatticeRestoreRequest(id)));
    }

    [Test]
    public async Task RestoreAsync_into_an_owned_target_denies_an_absent_and_a_hidden_backup_identically()
    {
        await _fixture.InitializeAsync();
        var backupId = await CaptureSourceAsync();

        // The caller owns the target it names, so the only refusal left is over the
        // captured source, which it must not learn the name of.
        var restore = RestoreGatedBy(new PerTreeGate(
            (Target, LatticeOperation.Restore),
            (Target, LatticeOperation.Backup)));

        await AssertIndistinguishableAsync(
            backupId, id => restore.RestoreAsync(new LatticeRestoreRequest(id, Target)));
        Assert.That(await _fixture.GrainFactory.GetGrain<ILattice>(Target).GetAsync("k1"), Is.Null);
    }

    [Test]
    public async Task ProbeAdmissionAsync_denies_an_absent_and_a_hidden_backup_identically()
    {
        await _fixture.InitializeAsync();
        var backupId = await CaptureSourceAsync();
        var engine = (ILatticeCoordinatedRestoreEngine)RestoreGatedBy(new PerTreeGate());

        await AssertIndistinguishableAsync(
            backupId, id => engine.ProbeAdmissionAsync(new LatticeRestoreRequest(id)));
    }

    [Test]
    public async Task BuildShadowAsync_denies_an_absent_and_a_hidden_backup_identically()
    {
        await _fixture.InitializeAsync();
        var backupId = await CaptureSourceAsync();
        var engine = (ILatticeCoordinatedRestoreEngine)RestoreGatedBy(new PerTreeGate(
            (Target, LatticeOperation.Restore),
            (Target, LatticeOperation.Backup)));

        await AssertIndistinguishableAsync(
            backupId,
            id => engine.BuildShadowAsync(
                new LatticeRestoreRequest(id, Target, scope: null, mode: LatticeRestoreMode.ShadowCutover)));
    }

    [Test]
    public async Task RestoreAsync_keeps_the_precise_diagnostic_for_a_caller_with_cluster_wide_backup_authority()
    {
        await _fixture.InitializeAsync();
        var restore = RestoreGatedBy(new PerTreeGate(
            ("*", LatticeOperation.Backup),
            (Target, LatticeOperation.Restore)));

        Assert.That(
            async () => await restore.RestoreAsync(new LatticeRestoreRequest(AbsentId, Target)),
            Throws.InstanceOf<LatticeRestoreValidationException>()
                .With.Message.Contains($"No backup with id '{AbsentId}' exists"));
    }

    // ---- Backup set restore ----------------------------------------------

    [Test]
    public async Task RestoreSetAsync_denies_an_unknown_set_and_a_hidden_member_identically()
    {
        await _fixture.InitializeAsync();
        const string treeA = "oracle-set-a";
        const string treeB = "oracle-set-b";
        await _fixture.GrainFactory.GetGrain<ILattice>(treeA).SetAsync("k", Bytes("a"));
        await _fixture.GrainFactory.GetGrain<ILattice>(treeB).SetAsync("k", Bytes("b"));
        var set = await _fixture.Capture.CaptureSetAsync(new LatticeBackupSetCaptureRequest(
            "oracle-set", [BackupScopeSelector.WholeTree(treeA), BackupScopeSelector.WholeTree(treeB)]));
        var setId = set.SetManifest.SetId!;
        await AwaitSetMembersAsync(setId, 2);

        // The caller may restore one member tree and not the other.
        var restore = RestoreGatedBy(new PerTreeGate((treeA, LatticeOperation.Restore)));

        var absent = await DenialMessageAsync(() => restore.RestoreSetAsync(AbsentId));
        var hidden = await DenialMessageAsync(() => restore.RestoreSetAsync(setId));

        Assert.Multiple(() =>
        {
            Assert.That(hidden, Is.EqualTo(absent.Replace(AbsentId, setId, StringComparison.Ordinal)));
            Assert.That(hidden, Does.Not.Contain(treeB));
            Assert.That(hidden, Does.Not.Contain(treeA));
        });
    }

    [Test]
    public async Task RestoreSetAsync_withholds_the_single_member_hint_from_a_caller_that_cannot_read_the_backup()
    {
        await _fixture.InitializeAsync();
        const string tree = "oracle-set-solo";
        await _fixture.GrainFactory.GetGrain<ILattice>(tree).SetAsync("k1", Bytes("v1"));
        var set = await _fixture.Capture.CaptureSetAsync(new LatticeBackupSetCaptureRequest(
            "oracle-solo", [BackupScopeSelector.WholeTree(tree)]));
        var member = set.Members.Single();
        var legacySetId = BackupSetIdentity.Compute(new[] { member.BackupId });
        await AwaitCataloguedAsync(member.BackupId);

        // Wide enough to see the diagnostic, but holding nothing over the member's
        // own tree: the hint would hand it a backup id it may not read.
        var restore = RestoreGatedBy(new PerTreeGate(("*", LatticeOperation.Backup)));

        var failure = Assert.ThrowsAsync<ArgumentException>(
            async () => await restore.RestoreSetAsync(legacySetId));

        Assert.Multiple(() =>
        {
            Assert.That(failure!.Message, Does.Not.Contain(member.BackupId));
            Assert.That(failure.Message, Does.Contain("No backup set with id"));
        });
    }

    // ---- Helpers ---------------------------------------------------------

    private async Task AssertIndistinguishableAsync(string backupId, Func<string, Task> call)
    {
        var absent = await DenialMessageAsync(() => call(AbsentId));
        var hidden = await DenialMessageAsync(() => call(backupId));

        Assert.Multiple(() =>
        {
            Assert.That(hidden, Is.EqualTo(absent.Replace(AbsentId, backupId, StringComparison.Ordinal)));
            Assert.That(hidden, Does.Not.Contain(Source));
            Assert.That(absent, Does.Not.Contain("exists in the catalog"));
        });
    }

    private static async Task<string> DenialMessageAsync(Func<Task> call)
    {
        try
        {
            await call();
        }
        catch (LatticeAuthorizationDeniedException denied)
        {
            return denied.Message;
        }

        Assert.Fail("the ungranted call was not denied");
        return string.Empty;
    }

    private ILatticeBackupRestoreService RestoreGatedBy(PerTreeGate gate) =>
        _fixture.CreateRestoreServiceWith(new BackupAccessAuthorizer(gate, membership: null));

    private async Task<string> CaptureSourceAsync()
    {
        await _fixture.GrainFactory.GetGrain<ILattice>(Source).SetAsync("k1", Bytes("v1"));
        var backup = await _fixture.Capture.CaptureAsync(
            new LatticeBackupCaptureRequest("nightly", BackupScopeSelector.WholeTree(Source)));
        return backup.BackupId;
    }

    private async Task AwaitSetMembersAsync(string setId, int expected)
    {
        var resolver = _fixture.SiloServices.GetRequiredService<ILatticeBackupSetResolver>();
        var stopwatch = Stopwatch.StartNew();
        while (stopwatch.ElapsedMilliseconds < 10_000)
        {
            if ((await resolver.ResolveMembersAsync(setId)).Count >= expected)
            {
                return;
            }

            await Task.Delay(50);
        }

        Assert.Fail($"The catalog never listed {expected} member(s) for set '{setId}'.");
    }

    private async Task AwaitCataloguedAsync(string backupId)
    {
        var stopwatch = Stopwatch.StartNew();
        while (stopwatch.ElapsedMilliseconds < 10_000)
        {
            await foreach (var manifest in _fixture.Catalog.ListAsync())
            {
                if (string.Equals(manifest.Id, backupId, StringComparison.Ordinal))
                {
                    return;
                }
            }

            await Task.Delay(50);
        }

        Assert.Fail($"Backup '{backupId}' was never catalogued.");
    }

    private static byte[] Bytes(string s) => Encoding.UTF8.GetBytes(s);

    /// <summary>
    /// Allows exactly the (tree id, operation) pairs it is seeded with and denies
    /// every other with a reason naming the tree, so a leaked gate refusal is
    /// visible in the message under test.
    /// </summary>
    private sealed class PerTreeGate(params (string TreeId, LatticeOperation Operation)[] allowed)
        : ILatticeAccessGate
    {
        private readonly HashSet<(string, LatticeOperation)> _allowed = [.. allowed];

        public ValueTask<LatticeAccessDecision> AuthorizeAsync(
            in LatticeAccessRequest request, CancellationToken cancellationToken = default) =>
            new(_allowed.Contains((request.TreeId, request.Operation))
                ? LatticeAccessDecision.Allow()
                : LatticeAccessDecision.Deny($"no {request.Operation} grant on '{request.TreeId}'"));
    }
}
