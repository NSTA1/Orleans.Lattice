using Microsoft.AspNetCore.Components;
using Orleans.Lattice.Api.State;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Explorer.Core.History;
using Orleans.Lattice.Explorer.UI.Design.Components;

namespace Orleans.Lattice.Explorer.UI.Areas.Access.Tenant.Rules;

/// <summary>
/// A tenant rule's revisions in the cluster's policy store (decision D19: audit
/// uses what exists), read through the tenant policy facade's tenant-scoped
/// <see cref="ILatticeTenantPolicyAdmin.GetRuleHistoryAsync"/> and laid out by
/// <see cref="HistoryTimeline"/>, newest first.
/// </summary>
/// <remarks>
/// The policy store is a reserved tree the state API never opens; the facade
/// authorizes the caller for the tenant and composes the rule's key itself.
/// When the tenant policy surface is not served, or the read is refused, the
/// section says so rather than hiding.
/// </remarks>
public partial class TenantRuleHistory : IDisposable
{
    /// <summary>How many revisions one read asks for.</summary>
    internal const int PageSize = 50;

    /// <summary>What the section says when this Explorer does not serve the tenant policy surface.</summary>
    internal const string NotServedText = "This Explorer cannot read tenant rules, so the rule's revisions cannot be shown here.";

    /// <summary>What the section says when the rule's history could not be read.</summary>
    internal const string UnreadableText = "The rule's revisions could not be read.";

    /// <summary>What the section says when the caller may not read the rule's history.</summary>
    internal const string DeniedText = "You may not read this tenant's rule history.";

    private readonly ComponentLifetime _lifetime = new();
    private readonly string _headingId = LtIds.Next("lt-tenant-rule-history");
    private readonly List<HistoryRevisionRow> _rows = [];
    private (string Tenant, string RuleId)? _loaded;
    private HistoryTimeline? _timeline;
    private string? _continuation;
    private string? _unavailable;
    private bool _loading;

    /// <summary>The tenant whose rule it is.</summary>
    [Parameter]
    [EditorRequired]
    public string Tenant { get; set; } = string.Empty;

    /// <summary>The tenant rule whose history to show.</summary>
    [Parameter]
    [EditorRequired]
    public TenantRuleView Rule { get; set; } = default!;

    [Inject]
    internal TenantAccessCatalog Access { get; set; } = default!;

    private string State => _unavailable is not null ? "unavailable" : _timeline is null ? "loading" : "loaded";

    /// <inheritdoc />
    protected override async Task OnParametersSetAsync()
    {
        if (_loaded is { } loaded && loaded.Tenant == Tenant && loaded.RuleId == Rule.RuleId)
        {
            return;
        }

        _loaded = (Tenant, Rule.RuleId);
        _rows.Clear();
        _continuation = null;
        _timeline = null;
        _unavailable = null;
        await LoadPageAsync().ConfigureAwait(true);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _lifetime.Leave();
        GC.SuppressFinalize(this);
    }

    private Task LoadMoreAsync() => LoadPageAsync();

    private async Task LoadPageAsync()
    {
        if (string.IsNullOrEmpty(Tenant) || string.IsNullOrEmpty(Rule.RuleId))
        {
            _unavailable = UnreadableText;
            return;
        }

        if (Access.Policy is not { } policy)
        {
            _unavailable = NotServedText;
            return;
        }

        var (tenant, ruleId) = (Tenant, Rule.RuleId);
        _loading = true;
        try
        {
            var page = await policy
                .GetRuleHistoryAsync(tenant, ruleId, PageSize, _continuation, _lifetime.Token)
                .ConfigureAwait(true);
            if (_lifetime.IsLeft || tenant != Tenant || ruleId != Rule.RuleId)
            {
                return;
            }

            if (page.Status == StateQueryStatus.Found)
            {
                for (var i = 0; i < page.Revisions.Count; i++)
                {
                    _rows.Add(HistoryRevisionRow.From(page.Revisions[i]));
                }
            }

            _continuation = string.IsNullOrEmpty(page.ContinuationToken) ? null : page.ContinuationToken;
            _timeline = HistoryTimeline.Build(
                LatticeAuthReservedTrees.PolicyTreeId,
                ruleId,
                page.Status,
                _rows,
                page.Bound,
                page.EarliestAvailable,
                _continuation,
                newestFirst: true);
        }
        catch (OperationCanceledException) when (_lifetime.IsLeft)
        {
        }
        catch (LatticeAuthorizationDeniedException) when (!_lifetime.IsLeft)
        {
            _unavailable = DeniedText;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            _unavailable = UnreadableText;
        }
        finally
        {
            _loading = false;
        }
    }
}