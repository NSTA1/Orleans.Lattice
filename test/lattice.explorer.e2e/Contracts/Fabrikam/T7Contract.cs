using Orleans.Lattice.Api.Apps;
using Orleans.Lattice.Backup;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using Apps = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso.Apps;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Fabrikam;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Fabrikam;

/// <summary>
/// The tenant-rooted walk (T7, #5395). Produces the task board (1.0.0 from <c>samples</c>)
/// installed and enabled in acme by hal, editor and viewer both bound to the tenant group
/// <c>acme-analysts</c>; acme's tree quota raised to six; and ada's backup <c>acme-inv-1</c> of <c>acme-inventory</c>, its id
/// at <see cref="StoryKeys.Backup"/> of its name; and <c>acme-inventory</c> enrolled for replication by hal.
/// </summary>
public sealed class T7Contract() : ChapterContract("T7")
{
    /// <summary>The merge mode hal enrols <c>acme-inventory</c> with.</summary>
    public const LatticeMergeMode InventoryMergeMode = LatticeMergeMode.LwwRegister;

    /// <inheritdoc />
    public override async Task EstablishAsync(ChapterContext context)
    {
        var tenants = ContractFacades.Of(context, Personas.Hal.Id).TenantAdmin;
        // Idempotent, so set unconditionally: the quota read is a report, not the record.
        await tenants.SetTenantQuotasAsync(Names.Tenants.Acme, FabrikamAccess.AcmeQuotasAfterT7);

        var apps = ContractFacades.Of(context, Personas.Hal.Id, tenant: Names.Tenants.Acme).Apps;
        // Describe of an uninstalled slug resolves across every source, and samples-next also offers the
        // task board, so it is ambiguous (FailedPrecondition) until installed: probe the catalogue instead.
        if (await A5Contract.InstalledAsync(apps) is null)
        {
            await apps.InstallAsync(new AppInstallRequest
            {
                Slug = Apps.TaskBoard,
                Version = Apps.TaskBoardVersion,
                SourceKey = Apps.SamplesSource,
                Ceiling = new AppCapabilityCeilingDescriptor { AllowedOperations = A5Contract.FirstCeiling },
                RoleBindings =
                [
                    new() { RoleName = Apps.EditorRole, GroupId = Names.Groups.AcmeAnalysts },
                    new() { RoleName = Apps.ViewerRole, GroupId = Names.Groups.AcmeAnalysts },
                ],
            });
        }

        if ((await apps.DescribeAsync(Apps.TaskBoard))!.State != AppLifecycleState.Enabled)
        {
            await apps.EnableAsync(Apps.TaskBoard);
        }

        var backup = ContractFacades.Of(context, Personas.Ada.Id, tenant: Names.Tenants.Acme).Backup;
        var id = (await ContractCalls.FindBackupAsync(backup, Names.Backups.AcmeInv1))?.Id;
        if (id is null)
        {
            var handle = await backup.StartBackupAsync(new LatticeBackupCaptureRequest(Names.Backups.AcmeInv1, BackupScopeSelector.WholeTree(Names.Trees.AcmeInventory)));
            id = await ContractCalls.CapturedBackupIdAsync(backup, handle.OperationId, "the acme-inv-1 capture");
        }

        await ContractFacades.Of(context, Personas.Hal.Id, tenant: Names.Tenants.Acme).Replication.EnableReplicationAsync(Names.Trees.AcmeInventory, InventoryMergeMode);

        context.Record(StoryKeys.Backup(Names.Backups.AcmeInv1), id);
    }

    /// <inheritdoc />
    public override async Task VerifyAsync(ChapterContext context)
    {
        var region = context.IsProduced("T5") ? FabrikamAccess.East : FabrikamAccess.West;
        var quotas = (await ContractFacades.Of(context, Personas.Hal.Id).TenantAdmin.GetTenantQuotaUsageAsync(Names.Tenants.Acme)).Quotas;
        RequireEqual(quotas.MaxTreeCount, FabrikamAccess.AcmeQuotasAfterT7.MaxTreeCount, "acme's tree quota after T7");
        var app = await ContractFacades.Of(context, Personas.Hal.Id, region, Names.Tenants.Acme).Apps.DescribeAsync(Apps.TaskBoard);
        Require(app is { State: AppLifecycleState.Enabled }, $"the task board is enabled in acme ({app?.State})");
        Require(app!.RoleBindings.Any(binding => binding.RoleName == Apps.ViewerRole && binding.GroupId == Names.Groups.AcmeAnalysts), "viewer is bound to acme-analysts");

        var id = context.Recall(StoryKeys.Backup(Names.Backups.AcmeInv1));
        // #6667: the backup store can refuse with "busy" under load; keep reading while the cluster answers.
        var described = await ContractWait.ReadWhileAnsweringAsync(
            "acme-inv-1 backup description",
            () => ContractFacades.Of(context, Personas.Ada.Id, region, Names.Tenants.Acme).Backup.DescribeBackupAsync(id));
        Require(described is { Manifest.Name: Names.Backups.AcmeInv1 }, "acme-inv-1 is catalogued");

        var config = await ContractFacades.Of(context, Personas.Ada.Id, region, Names.Tenants.Acme).Replication.GetReplicationConfigAsync();
        Require(
            config.Trees.Any(tree => (tree.TreeId == Names.Trees.AcmeInventory || tree.TreeId == $"t/{Names.Tenants.Acme}/{Names.Trees.AcmeInventory}") && tree.Enabled && tree.Mode == InventoryMergeMode),
            "acme-inventory is enrolled for replication");
    }
}
