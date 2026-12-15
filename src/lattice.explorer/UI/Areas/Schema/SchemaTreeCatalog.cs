using Orleans.Lattice.Api.State;
using Orleans.Lattice.Explorer.Core.Catalog;
using Orleans.Lattice.Explorer.UI.Transport;

namespace Orleans.Lattice.Explorer.UI.Areas.Schema;

/// <summary>
/// The circuit's list of trees, by logical id, read from Core's state connection
/// and remembered briefly, so the directory and completions do not page the
/// catalogue on every keystroke.
/// </summary>
/// <remarks>
/// The schema facade has no "list governed trees" verb, so the tree list comes
/// from the catalogue. Physical shadows are filtered out: a resize, remediation or
/// restore copy appears in the registry beside the logical tree that aliases it, and
/// the Schema area never shows one (<see cref="TreeCatalogShadows"/>). A tree an
/// operator gave a second name stays listed under its own id. The remembered list is keyed on the
/// caller (<see cref="SchemaFacades.Caller"/>), so a sign-in, a sign-out, a new
/// connection or a tenant switch reads the catalogue again.
/// </remarks>
/// <param name="facades">The area's facades.</param>
/// <param name="time">The clock the freshness window is measured on.</param>
internal sealed class SchemaTreeCatalog(SchemaFacades facades, TimeProvider time)
{
    /// <summary>How long a read catalogue is reused.</summary>
    public static readonly TimeSpan Freshness = TimeSpan.FromSeconds(30);

    /// <summary>The most catalogue pages one read follows.</summary>
    public const int MaximumPages = 20;

    /// <summary>What the caller is told when no cluster connection is configured.</summary>
    public const string NotConnected = "Connect to a cluster to list its trees.";

    private Remembered? _remembered;

    /// <summary>Whether the last read stopped at <see cref="MaximumPages"/> with more to come.</summary>
    public bool Truncated { get; private set; }

    /// <summary>Lists the logical trees, ordered by id.</summary>
    /// <param name="refresh">Read again even when the remembered list is fresh.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The logical tree ids.</returns>
    /// <exception cref="InvalidOperationException">No cluster connection is configured.</exception>
    public async Task<IReadOnlyList<string>> GetAsync(bool refresh, CancellationToken cancellationToken)
    {
        var caller = facades.Caller;
        if (!refresh
            && _remembered is { } remembered
            && remembered.Caller == caller
            && time.GetUtcNow() - remembered.ReadAt < Freshness)
        {
            return remembered.Trees;
        }

        if (facades.Session is not { IsConfigured: true } session)
        {
            throw new InvalidOperationException(NotConnected);
        }

        var entries = new List<TreeCatalogEntry>();
        string? token = null;
        var pages = 0;
        do
        {
            var page = await session.Connection
                .ListTreesAsync(new CatalogRequest { PageSize = CatalogRequest.MaxPageSize, PageToken = token }, cancellationToken)
                .ConfigureAwait(false);
            entries.AddRange(page.Entries);
            token = page.NextPageToken;
            pages++;
        }
        while (token is not null && pages < MaximumPages);

        var trees = Project(entries);
        Truncated = token is not null;

        // Remembered only for the caller it was read for, and only while that is
        // still the caller, so one caller's trees are never listed for another.
        if (facades.Caller == caller)
        {
            _remembered = new Remembered(trees, caller, time.GetUtcNow());
        }

        return trees;
    }

    /// <summary>
    /// The list remembered for the caller now while it is still fresh, without reading
    /// the cluster: a miss reads nothing, so asking costs no catalogue scan.
    /// </summary>
    /// <param name="trees">The remembered logical tree ids, when fresh.</param>
    /// <returns><see langword="true"/> when a fresh list is remembered for the caller.</returns>
    public bool TryGetRemembered([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out IReadOnlyList<string>? trees)
    {
        if (_remembered is { } remembered
            && remembered.Caller == facades.Caller
            && time.GetUtcNow() - remembered.ReadAt < Freshness)
        {
            trees = remembered.Trees;
            return true;
        }

        trees = null;
        return false;
    }

    /// <summary>Forgets the remembered list, so the next read goes to the cluster.</summary>
    public void Invalidate() => _remembered = null;

    /// <summary>Projects catalogue entries onto logical tree ids, dropping every physical shadow.</summary>
    /// <param name="entries">The raw catalogue.</param>
    /// <returns>The logical tree ids, ordered.</returns>
    internal static IReadOnlyList<string> Project(IEnumerable<TreeCatalogEntry> entries)
    {
        ArgumentNullException.ThrowIfNull(entries);
        var all = entries.ToList();
        var shadows = TreeCatalogShadows.Of(all);

        return all
            .Where(entry => !shadows.Contains(entry.TreeId))
            .Select(entry => entry.TreeId)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToArray();
    }

    /// <summary>A read catalogue, the caller it was read for, and when.</summary>
    private sealed record Remembered(IReadOnlyList<string> Trees, ShellCallerKey Caller, DateTimeOffset ReadAt);
}
