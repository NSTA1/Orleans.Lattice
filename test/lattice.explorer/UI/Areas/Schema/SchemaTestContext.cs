using Bunit;
using Microsoft.AspNetCore.Components;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.Api.Apps;
using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Api.State;
using Orleans.Lattice.Api.TreeAdmin;
using Orleans.Lattice.Explorer.Core.Authentication;
using Orleans.Lattice.Explorer.UI.Areas.Schema;
using Orleans.Lattice.Explorer.UI.Design.Components;
using Orleans.Lattice.Explorer.UI.Design.Tokens;
using Orleans.Lattice.Explorer.UI.Navigation;
using Orleans.Lattice.Explorer.UI.Navigation.Address;
using Orleans.Lattice.Explorer.Tests.UI.Navigation;
using Orleans.Lattice.Explorer.Tests.UI.Session;
using Orleans.Lattice.Explorer.UI.Transport;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Schema;

/// <summary>
/// The bUnit context the Schema area is tested under: the Shell registered as a
/// head registers it, over a fake schema facade and a fake apps facade (so no
/// probe or read ever dials a transport), a scripted tree catalogue, and the
/// manual clock, and a scripted data reader for the rule builder's sample.
/// </summary>
public abstract class SchemaTestContext : ShellChromeTestContext
{
    /// <summary>Registers the fakes after the Shell, so they are what the area resolves.</summary>
    protected SchemaTestContext()
    {
        Schema = new FakeSchemaControl();
        Apps = new FakeSchemaAppsControl();
        Services.AddKeyedSingleton<ILatticeSchemaControl>(ShellFacades.Key, Schema);
        Services.AddKeyedSingleton<ILatticeSchemaOperations>(ShellFacades.Key, Schema);
        Services.AddKeyedSingleton<ILatticeAppsControl>(ShellFacades.Key, Apps);

        // The directory's registry point read (#6412, #6798): by default the registry
        // gives no answer, so existence is the scripted catalogue's, and no test dials
        // the real transport for it. A test that scripts the registry registers its own.
        TreeAdmin = Substitute.For<ILatticeTreeAdmin>();
        TreeAdmin.CheckTreeExistsAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns<Task<TreeExistenceResult>>(_ => throw new NotSupportedException("no registry in this test"));
        Services.AddKeyedSingleton(ShellFacades.Key, TreeAdmin);
        Data = new FakeSchemaDataReader();
        Services.AddSingleton<Orleans.Lattice.Explorer.Core.Data.IDataReader>(Data);

        // The chrome's test context may clear real areas; this one is under test.
        Services.AddExplorerArea<SchemaArea>();
        UseTrees();
    }

    /// <summary>
    /// The renderer <see cref="RenderAt{TPage}"/> renders under: an interactive circuit
    /// unless a test sets a prerender.
    /// </summary>
    internal RendererInfo RenderedAs { get; set; } = new("Server", isInteractive: true);

    internal FakeSchemaControl Schema { get; }

    internal FakeSchemaAppsControl Apps { get; }

    internal FakeSchemaDataReader Data { get; }

    internal ILatticeTreeAdmin TreeAdmin { get; }

    internal FakeAuthSession Auth => (FakeAuthSession)Services.GetRequiredService<IExplorerAuthSession>();

    internal LtToastService ToastService => Services.GetRequiredService<LtToastService>();

    internal SchemaDirectory Directory => Services.GetRequiredService<SchemaDirectory>();

    internal SchemaOperations Operations => Services.GetRequiredService<SchemaOperations>();

    internal SchemaComplianceLedger Ledger => Services.GetRequiredService<SchemaComplianceLedger>();

    internal SchemaArea Area => Services.GetServices<IExplorerArea>().OfType<SchemaArea>().Single();

    /// <summary>Makes the catalogue list exactly <paramref name="trees"/>.</summary>
    /// <param name="trees">The logical tree ids.</param>
    internal void UseTrees(params string[] trees) =>
        Explorer.Connection
            .ListTreesAsync(Arg.Any<CatalogRequest>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(new TreeCatalogPage { Entries = [.. trees.Select(SchemaTestData.Entry)] }));

    /// <summary>The usual estate: two governed trees, an app tree and an ungoverned one.</summary>
    internal void UseEstate()
    {
        UseTrees("a/crm/orders", "audit", "orders", "scratch");
        Schema.Policies["orders"] = SchemaTestData.Policy();
        Schema.Versions["orders"] = new(7, 3, strictIngest: true);
        Schema.Versions["audit"] = new(2, 1);
        Apps.Add("crm", "2.1.0", "orders");
    }

    /// <summary>
    /// Renders <typeparamref name="TPage"/> at <paramref name="relative"/>, with the
    /// location the layout would cascade and, optionally, a measured width band. The
    /// directory shows <paramref name="alsoShown"/>, so links into those areas are offered.
    /// </summary>
    internal IRenderedComponent<TPage> RenderAt<TPage>(string relative, LtBreakpoint? band = null, bool tenancy = false, params IExplorerArea[] alsoShown)
        where TPage : IComponent
    {
        SetRendererInfo(RenderedAs);
        Navigation.NavigateTo(relative);
        var address = ExplorerAddress.Parse(relative);
        var entries = alsoShown.Select(area => new ExplorerAreaEntry(area, AreaAvailability.Visible)).ToArray();
        var location = new ExplorerLocation(address, entries, EntriesLoaded: true, TenancyActive: tenancy);
        return Render<TPage>(parameters =>
        {
            parameters.AddCascadingValue(location);
            if (band is { } value)
            {
                parameters.AddCascadingValue(LtBreakpointCascade.Name, value);
            }
        });
    }
}
