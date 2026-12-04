using System.Text;
using Orleans.Lattice;
using Orleans.Lattice.Api.Operations;
using Orleans.Lattice.Backup;

namespace Orleans.Lattice.Api.Backup.Tests;

/// <summary>
/// Regression coverage for the backup-id existence oracle on the per-id verbs of
/// <see cref="ILatticeBackupControl"/>: the verbs authorized only a backup that
/// existed, so a caller without the grant saw null / false /
/// <see cref="KeyNotFoundException"/> for an absent id and a denial naming the
/// backup's tree for a present one. Backup ids are predictable content addresses,
/// so that disclosed which backups exist and which tree each captured.
/// </summary>
[Category("Integration")]
public sealed class LatticeBackupControlBackupIdOracleTests
{
    private const string AbsentId = "0000000000000000000000000000000000000000000000000000000000000000";

    private ApiBackupClusterFixture _fixture = null!;

    [SetUp]
    public void SetUp()
    {
        BackupInventoryRegistry.Instance.Reset();
        _fixture = new ApiBackupClusterFixture();
    }

    [TearDown]
    public async Task TearDown() => await _fixture.DisposeAsync();

    [Test]
    public async Task Absent_and_unauthorized_backup_ids_are_indistinguishable_on_every_verb()
    {
        await _fixture.InitializeAsync();
        var source = $"oracle-{Guid.NewGuid():N}";
        var backupId = await CaptureBackupAsync(source);
        var ungranted = _fixture.CreateControlWith(
            new BackupAccessAuthorizer(new TreeDenyingAccessGate(source, "*"), membership: null));

        foreach (var (absentVerb, presentVerb) in Verbs(ungranted, AbsentId).Zip(Verbs(ungranted, backupId)))
        {
            var verb = absentVerb.Verb;
            var absent = await DenialMessageAsync(absentVerb.Call);
            var present = await DenialMessageAsync(presentVerb.Call);
            Assert.Multiple(() =>
            {
                Assert.That(present, Is.EqualTo(absent.Replace(AbsentId, backupId, StringComparison.Ordinal)), verb);
                Assert.That(present, Does.Not.Contain(source), verb);
            });
        }

        Assert.That(await _fixture.Control.DescribeBackupAsync(backupId), Is.Not.Null, "no denied verb deleted the backup");
    }

    [Test]
    public async Task A_backup_outside_a_wide_grant_reads_as_absent_without_naming_its_tree()
    {
        await _fixture.InitializeAsync();
        var source = $"oracle-{Guid.NewGuid():N}";
        var backupId = await CaptureBackupAsync(source);
        var wide = _fixture.CreateControlWith(
            new BackupAccessAuthorizer(new TreeDenyingAccessGate(source), membership: null));

        foreach (var id in new[] { AbsentId, backupId })
        {
            Assert.Multiple(() =>
            {
                Assert.That(async () => await wide.DescribeBackupAsync(id), Is.Null, id);
                Assert.That(async () => await wide.DeleteBackupAsync(id), Is.False, id);
                Assert.That(async () => await wide.GetBackupHealthAsync(id), Is.Null, id);
                Assert.That(async () => await wide.GetBackupHealthConfigAsync(id), Is.Null, id);
                Assert.That(async () => await Drain(wide.ExportArtifactAsync(id, "artifact")),
                    Throws.InstanceOf<KeyNotFoundException>(), id);
                Assert.That(async () => await wide.ConfigureBackupHealthAsync(id, new BackupHealthConfig(true, TimeSpan.FromHours(1))),
                    Throws.InstanceOf<KeyNotFoundException>(), id);
                Assert.That(async () => await ((ILatticeBackupOperations)wide).StartBackupHealthCheckAsync(id),
                    Throws.InstanceOf<KeyNotFoundException>(), id);
            });
        }

        Assert.That(await _fixture.Control.DescribeBackupAsync(backupId), Is.Not.Null, "the out-of-grant backup was not deleted");
    }

    private static IEnumerable<(string Verb, Func<Task> Call)> Verbs(ILatticeBackupControl control, string id) =>
    [
        ("describe", () => control.DescribeBackupAsync(id)),
        ("delete", () => control.DeleteBackupAsync(id)),
        ("export", () => Drain(control.ExportArtifactAsync(id, "artifact"))),
        ("health", () => control.GetBackupHealthAsync(id)),
        ("health-config", () => control.GetBackupHealthConfigAsync(id)),
        ("configure-health", () => control.ConfigureBackupHealthAsync(id, new BackupHealthConfig(true, TimeSpan.FromHours(1)))),
        ("health-check", () => ((ILatticeBackupOperations)control).StartBackupHealthCheckAsync(id)),
        ("restore", () => ((ILatticeBackupOperations)control).StartRestoreAsync(new LatticeRestoreRequest(id))),
        ("cold-restore", () => ((ILatticeBackupOperations)control).StartColdRestoreAsync(new LatticeRestoreRequest(id))),
    ];

    private static async Task Drain(IAsyncEnumerable<ReadOnlyMemory<byte>> chunks)
    {
        await foreach (var _ in chunks)
        {
        }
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

    private async Task<string> CaptureBackupAsync(string source)
    {
        await _fixture.GrainFactory.GetGrain<ILattice>(source).SetAsync("k", Encoding.UTF8.GetBytes("v"));
        var operations = (ILatticeBackupOperations)_fixture.Control;
        var handle = await operations.StartBackupAsync(
            new LatticeBackupCaptureRequest("full", BackupScopeSelector.WholeTree(source)));
        LatticeOperationStatus? status = null;
        await Orleans.Lattice.Testing.TestPoll.UntilAsync(
            async () => (status = await operations.GetOperationStatusAsync(handle.OperationId)) is { IsTerminal: true },
            $"backup of {source} to finish");
        return status!.ResultReference!;
    }

    private sealed class TreeDenyingAccessGate(params string[] deniedTrees) : ILatticeAccessGate
    {
        public ValueTask<LatticeAccessDecision> AuthorizeAsync(
            in LatticeAccessRequest request,
            CancellationToken cancellationToken = default) =>
            new(deniedTrees.Contains(request.TreeId, StringComparer.Ordinal)
                ? LatticeAccessDecision.Deny($"no grant over '{request.TreeId}'")
                : LatticeAccessDecision.Allow());
    }
}
