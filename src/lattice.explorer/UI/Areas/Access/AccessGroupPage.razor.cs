using Microsoft.AspNetCore.Components;
using Orleans.Lattice.Api.Auth;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Explorer.UI.Areas.Access.Tenant;
using Orleans.Lattice.Explorer.UI.Design.Components;
using Orleans.Lattice.Explorer.UI.Navigation.Address;
using Orleans.Lattice.Membership;

namespace Orleans.Lattice.Explorer.UI.Areas.Access;

/// <summary>
/// One group (<c>/access/groups/{id}</c>): rename it, add and remove direct
/// members (users or nested groups), see the groups it belongs to and the rules
/// that apply to it, and delete it. Member changes are refused while the cluster
/// resolves membership from tokens alone. At a tenant-rooted address whose access
/// administration is delegated to the caller, one of the tenant's own groups,
/// by tenant-local name; any other tenant-rooted address names no group.
/// </summary>
public partial class AccessGroupPage : IDisposable
{
    private readonly ComponentLifetime _load = new();
    private ExplorerAddress? _loaded;
    private AuthGroup? _group;
    private List<string>? _members;
    private IReadOnlyList<string>? _parents;
    private IReadOnlyList<LatticeAuthorizationRule> _rules = [];
    private HashSet<string> _knownGroups = new(StringComparer.Ordinal);
    private AccessFailure? _failure;
    private AccessFailure? _relatedFailure;
    private bool _relatedLoading;
    private AccessModelDescriptor? _model;
    private string _displayName = string.Empty;
    private string? _displayNameError;
    private LatticeSubjectSelectorKind _memberKind = LatticeSubjectSelectorKind.User;
    private string _memberId = string.Empty;
    private string? _memberError;
    private string? _removing;
    private bool _deleteOpen;
    private bool _busy;
    private readonly AccessTenantGate _gate = new();

    [Inject]
    internal AccessCatalog Catalog { get; set; } = default!;

    [Inject]
    internal TenantAccessCatalog TenantAccess { get; set; } = default!;

    [Inject]
    internal LtToastService Toasts { get; set; } = default!;

    [Inject]
    internal NavigationManager Navigation { get; set; } = default!;

    private string? GroupId => Address.Path.Count > 1 ? Address.Path[1] : null;

    private bool MembershipEditable => _model?.LocalMembershipEffective != false;

    private string ExplainHref => Navigator.Canonicalize(AccessRoutes.Explain
        .WithQuery(AccessRoutes.SubjectQuery, GroupId)
        .WithQuery(AccessRoutes.KindQuery, "group")
        .WithQuery(AccessRoutes.ViewQuery, AccessRoutes.PermissionsView)).ToHref();

    /// <inheritdoc />
    public void Dispose() => _load.Leave();

    /// <inheritdoc />
    protected override async Task OnParametersSetAsync()
    {
        if (Equals(_loaded, Address))
        {
            return;
        }

        _loaded = Address;

        // Cancels the previous address's load: whatever it reads after this belongs
        // to a group the page no longer shows.
        var load = _load.Renew();
        if (await _gate.ResolveAsync(TenantAccess, Address.Tenant).ConfigureAwait(true))
        {
            // One of the tenant's own groups: its view reads it.
            return;
        }

        _model ??= await Catalog.GetAccessModelAsync(CancellationToken.None).ConfigureAwait(true);
        if (!load.IsCancellationRequested)
        {
            await LoadAsync(load).ConfigureAwait(true);
        }
    }

    private Task RetryAsync() => LoadAsync(_load.Renew());

    private async Task LoadAsync(CancellationToken load)
    {
        _failure = null;
        _group = null;
        _members = null;
        var groupId = GroupId;
        if (string.IsNullOrEmpty(groupId) || Address.Tenant is not null)
        {
            // A group belongs to no tenant, so no tenant-rooted address names one.
            Navigation.NotFound();
            return;
        }

        try
        {
            var group = await Catalog.Admin.GetGroupAsync(groupId, load).ConfigureAwait(true);
            if (load.IsCancellationRequested)
            {
                return;
            }

            if (group is null)
            {
                Navigation.NotFound();
                return;
            }

            var members = await Catalog.Admin.ListGroupMembersAsync(groupId, load).ConfigureAwait(true);
            if (load.IsCancellationRequested)
            {
                return;
            }

            _group = group;
            _displayName = group.DisplayName ?? string.Empty;
            _members = [.. members];
        }
        catch (Exception) when (load.IsCancellationRequested)
        {
            // Superseded by the next address's load, or the page was left.
            return;
        }
        catch (Exception exception) when (AccessFailure.From(exception) is { } failure)
        {
            _failure = failure;
            return;
        }

        // The group and its members are what the page is for: they are shown now,
        // and the related reads below (the slowest of them resolves effective
        // permissions) fill in their own sections, or say there that they could
        // not be read, without taking the members away.
        StateHasChanged();
        await LoadRelatedAsync(groupId, load).ConfigureAwait(true);
    }

    private Task RetryRelatedAsync() =>
        GroupId is { Length: > 0 } groupId ? LoadRelatedAsync(groupId, _load.Renew()) : Task.CompletedTask;

    private async Task LoadRelatedAsync(string groupId, CancellationToken load)
    {
        _relatedFailure = null;
        _parents = null;
        _rules = [];
        _relatedLoading = true;
        try
        {
            var parents = Catalog.Admin.ListSubjectGroupsAsync(groupId, load);
            var permissions = Catalog.Admin.EffectivePermissionsAsync(groupId, LatticeSubjectSelectorKind.Group, load);
            var known = Catalog.GetGroupsAsync(CancellationToken.None);
            await Task.WhenAll(parents, permissions, known).ConfigureAwait(true);
            if (load.IsCancellationRequested)
            {
                return;
            }

            _parents = parents.Result;
            _rules = AccessRuleFormat.InPrecedenceOrder(permissions.Result.Rules);
            _knownGroups = known.Result.Select(entry => entry.GroupId).ToHashSet(StringComparer.Ordinal);
        }
        catch (Exception) when (load.IsCancellationRequested)
        {
            // Superseded by the next address's load, or the page was left.
        }
        catch (Exception exception) when (AccessFailure.From(exception) is { } failure)
        {
            _relatedFailure = failure;
        }
        finally
        {
            if (!load.IsCancellationRequested)
            {
                _relatedLoading = false;
            }
        }
    }

    private bool IsKnownGroup(string memberId) => _knownGroups.Contains(memberId);

    private string GroupHref(string groupId) => Navigator.Canonicalize(AccessRoutes.Group(groupId)).ToHref();

    private async Task SaveDisplayNameAsync()
    {
        if (_group is null || _busy)
        {
            return;
        }

        _busy = true;
        _displayNameError = null;
        try
        {
            var name = _displayName.Trim();
            var updated = _group with { DisplayName = name.Length == 0 ? null : name };
            await Catalog.Admin.UpsertGroupAsync(updated).ConfigureAwait(true);
            _group = updated;
            Catalog.Invalidate();
            Toasts.Show($"Group {updated.GroupId} renamed.", LtToastTone.Success);
        }
        catch (Exception exception) when (AccessFailure.From(exception) is { } failure)
        {
            _displayNameError = failure.Message;
        }
        finally
        {
            _busy = false;
        }
    }

    private async Task AddMemberAsync()
    {
        if (_group is null || _members is null || _busy || !MembershipEditable)
        {
            return;
        }

        _memberError = null;
        var memberId = _memberId.Trim();
        if (memberId.Length == 0)
        {
            _memberError = "Enter the member's id.";
            return;
        }

        if (string.Equals(memberId, _group.GroupId, StringComparison.Ordinal))
        {
            _memberError = "A group cannot be a member of itself.";
            return;
        }

        var kind = _memberKind == LatticeSubjectSelectorKind.Group ? MembershipMemberKind.Group : MembershipMemberKind.User;
        _busy = true;
        try
        {
            _memberError = await AccessPrincipalValidation.ValidateAsync(
                Catalog.Admin,
                _model,
                memberId,
                kind == MembershipMemberKind.Group ? DirectoryPrincipalKind.Group : DirectoryPrincipalKind.User).ConfigureAwait(true);
            if (_memberError is not null)
            {
                return;
            }

            await Catalog.Admin.AddMemberAsync(_group.GroupId, memberId, kind).ConfigureAwait(true);
        }
        catch (Exception exception) when (AccessFailure.From(exception) is { } failure)
        {
            if (failure.Kind is AccessFailureKind.DirectoryValidation or AccessFailureKind.Invalid)
            {
                _memberError = failure.Message;
            }
            else
            {
                Toasts.Show(failure.Message, LtToastTone.Danger);
            }

            return;
        }
        finally
        {
            _busy = false;
        }

        if (!_members.Contains(memberId, StringComparer.Ordinal))
        {
            // A new list, not an in-place change: the table re-reads its rows only when its items change.
            _members = [.. _members.Append(memberId).Order(StringComparer.Ordinal)];
        }

        if (kind == MembershipMemberKind.Group)
        {
            _knownGroups.Add(memberId);
        }

        _memberId = string.Empty;
        Catalog.Invalidate();
        Toasts.Show($"{memberId} added to {_group.GroupId}.", LtToastTone.Success);
    }

    private void ConfirmRemove(string memberId) => _removing = memberId;

    private async Task RemoveMemberAsync()
    {
        var memberId = _removing;
        _removing = null;
        if (_group is null || _members is null || memberId is null || !MembershipEditable)
        {
            return;
        }

        _busy = true;
        try
        {
            await Catalog.Admin.RemoveMemberAsync(_group.GroupId, memberId).ConfigureAwait(true);
        }
        catch (Exception exception) when (AccessFailure.From(exception) is { } failure)
        {
            Toasts.Show(failure.Message, LtToastTone.Danger);
            return;
        }
        finally
        {
            _busy = false;
        }

        _members = [.. _members.Where(member => !string.Equals(member, memberId, StringComparison.Ordinal))];
        Catalog.Invalidate();
        Toasts.Show($"{memberId} removed from {_group.GroupId}.", LtToastTone.Success);
    }

    private async Task DeleteAsync()
    {
        if (_group is null)
        {
            return;
        }

        var groupId = _group.GroupId;
        try
        {
            await Catalog.Admin.RemoveGroupAsync(groupId).ConfigureAwait(true);
        }
        catch (Exception exception) when (AccessFailure.From(exception) is { } failure)
        {
            Toasts.Show(failure.Message, LtToastTone.Danger);
            return;
        }

        Catalog.Invalidate();
        Toasts.Show($"Group {groupId} deleted.", LtToastTone.Success);
        Navigator.NavigateTo(Navigator.Canonicalize(AccessRoutes.Groups));
    }
}
