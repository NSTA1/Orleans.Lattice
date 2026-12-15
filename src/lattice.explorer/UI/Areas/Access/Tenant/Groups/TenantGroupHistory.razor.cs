using Microsoft.AspNetCore.Components;
using Orleans.Lattice.Api.State;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Lattice.Explorer.Core.Connection;
using Orleans.Lattice.Explorer.Core.History;
using Orleans.Lattice.Explorer.UI.Areas.Data;

namespace Orleans.Lattice.Explorer.UI.Areas.Access.Tenant.Groups;

/// <summary>
/// A tenant group's history (D19): the revisions of its record in the cluster's
/// membership store, read through the tenant directory facade's tenant-scoped
/// <see cref="ILatticeTenantDirectoryAdmin.GetGroupHistoryAsync"/> and shown newest
/// first. No new audit system: every change to a tenant group is a write to the
/// dogfooded membership tree, whose per-key history already records it.
/// </summary>
public partial class TenantGroupHistory
{
    /// <summary>How many revisions one read asks for.</summary>
    internal const int PageSize = 20;

    /// <summary>The note shown when this Explorer does not serve the tenant directory.</summary>
    internal const string NotServedText = "This Explorer cannot read the tenant directory, so the group's changes are not shown here.";

    /// <summary>The note shown when the caller may not read the tenant's group history.</summary>
    internal const string DeniedText = "You may not read this tenant's group history.";

    private readonly List<HistoryRevisionRow> _chronological = [];
    private IReadOnlyList<HistoryRevisionRow>? _rows;
    private string? _continuation;
    private string? _unavailable;
    private bool _loading;
    private (string Tenant, string Name)? _loaded;

    /// <summary>The group's tenant-local name.</summary>
    [Parameter]
    [EditorRequired]
    public string Name { get; set; } = string.Empty;

    private string HistoryState => _unavailable is not null ? "unavailable" : _rows is null ? "loading" : "ready";

    /// <inheritdoc />
    protected override async Task OnParametersSetAsync()
    {
        if (_loaded is { } loaded && loaded.Tenant == Tenant && loaded.Name == Name)
        {
            return;
        }

        _loaded = (Tenant, Name);
        _chronological.Clear();
        _rows = null;
        _continuation = null;
        _unavailable = null;
        await LoadPageAsync().ConfigureAwait(true);
    }

    /// <summary>The time a revision was written, as the Data area shows it.</summary>
    /// <param name="row">The revision.</param>
    /// <returns>The time, or <c>-</c> when it names none.</returns>
    internal static string When(HistoryRevisionRow row) => DataFormat.Time(row.Hlc);

    /// <summary>What a revision did to the group's record.</summary>
    /// <param name="row">The revision.</param>
    /// <returns>The text.</returns>
    internal static string ChangeText(HistoryRevisionRow row) => row.Kind switch
    {
        HistoryRowKind.Delete or HistoryRowKind.RangeTombstone => "Deleted",
        _ => "Created or changed",
    };

    /// <summary>Who wrote a revision, as the server recorded it.</summary>
    /// <param name="row">The revision.</param>
    /// <returns><c>by</c> and the authoring principal, or empty when the revision records none.</returns>
    internal static string AuthorText(HistoryRevisionRow row) =>
        string.IsNullOrEmpty(row.Principal) ? string.Empty : "by " + row.Principal;

    private Task LoadMoreAsync() => LoadPageAsync();

    private async Task LoadPageAsync()
    {
        if (Access.Directory is not { } directory)
        {
            _unavailable = NotServedText;
            return;
        }

        var (tenant, name) = (Tenant, Name);
        _loading = true;
        try
        {
            var page = await directory.GetGroupHistoryAsync(tenant, name, PageSize, _continuation, Lifetime.Token).ConfigureAwait(true);
            if (Lifetime.IsLeft || tenant != Tenant || name != Name)
            {
                return;
            }

            if (page.Status == StateQueryStatus.Found)
            {
                for (var i = 0; i < page.Revisions.Count; i++)
                {
                    _chronological.Add(HistoryRevisionRow.From(page.Revisions[i]));
                }
            }

            _continuation = string.IsNullOrEmpty(page.ContinuationToken) ? null : page.ContinuationToken;
            var newestFirst = new HistoryRevisionRow[_chronological.Count];
            for (var i = 0; i < newestFirst.Length; i++)
            {
                newestFirst[i] = _chronological[_chronological.Count - 1 - i];
            }

            _rows = newestFirst;
        }
        catch (OperationCanceledException) when (Lifetime.IsLeft)
        {
        }
        catch (LatticeAuthorizationDeniedException) when (!Lifetime.IsLeft && tenant == Tenant && name == Name)
        {
            _unavailable = DeniedText;
        }
        catch (Exception exception) when (exception is not OperationCanceledException && !Lifetime.IsLeft && tenant == Tenant && name == Name)
        {
            _unavailable = "The group's history could not be read. " + (TenantAccessFailure.From(exception, tenant)?.Message ?? string.Empty);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            // A read for a group the view has since left neither reports nor
            // ends the read of the group it now shows.
            return;
        }
        finally
        {
            if (tenant == Tenant && name == Name)
            {
                _loading = false;
            }
        }
    }
}
