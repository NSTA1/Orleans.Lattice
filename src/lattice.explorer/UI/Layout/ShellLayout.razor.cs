using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Rendering;
using Microsoft.JSInterop;
using Orleans.Lattice.Explorer.Core.Authentication;
using Orleans.Lattice.Explorer.Core.Configuration;
using Orleans.Lattice.Explorer.Core.Connection;
using Orleans.Lattice.Explorer.Core.Session;
using Orleans.Lattice.Explorer.Core.Tenancy;
using Orleans.Lattice.Explorer.UI.Design.Components;
using Orleans.Lattice.Explorer.UI.Design.Slots;
using Orleans.Lattice.Explorer.UI.Design.Tokens;
using Orleans.Lattice.Explorer.UI.Layout.Appearance;
using Orleans.Lattice.Explorer.UI.Navigation;
using Orleans.Lattice.Explorer.UI.Navigation.Address;
using Orleans.Lattice.Explorer.UI.Session;
using Orleans.Lattice.Explorer.UI.Transport;

namespace Orleans.Lattice.Explorer.UI.Layout;

/// <summary>
/// The Explorer's layout: the frame every page renders inside - skip links, the
/// header, the address line, the directory spine and the main landmark - and the
/// place where the address is made canonical and the width band is measured.
/// </summary>
/// <remarks>
/// <para>
/// On every navigation it resolves the browser's address for the caller's
/// tenancy (redirecting a non-canonical one and announcing a refused tenant
/// switch), asks the directory which areas are shown, and cascades the result as
/// the location every page and chrome component reads.
/// </para>
/// <para>
/// It cascades the measured <see cref="LtBreakpoint"/> as well, for behaviour and for
/// markup that differs by band: the chrome's compact controls and sheets, and the
/// primitives' compact forms. Styling never waits for it: the root is the size
/// container the band styles query (the compact band's stacked toolbars, paddings and
/// brand, the medium band's rail), at the widths the breakpoint layer declares, so the
/// browser styles each band before the first paint. Until the browser has reported the
/// band, nothing is cascaded under <see cref="LtBreakpointCascade.Name"/> (a primitive
/// renders its wide form, which hides no content), <see cref="LtBreakpointCascade.PendingName"/>
/// cascades <see langword="true"/>, and the chrome draws both its compact and its wide
/// markup, marked with the breakpoint layer's <c>lt-only-compact</c> and
/// <c>lt-medium-up</c> utilities, so the browser picks the right one before the first
/// paint and a late report changes nothing on screen.
/// </para>
/// <para>
/// At an address its area marks standalone (<see cref="IExplorerArea.IsStandaloneAt"/>)
/// it draws no skip links, header, address line or spine, and the main landmark fills
/// the viewport; every gate on the content, the session overlay and the toasts stay.
/// </para>
/// </remarks>
public partial class ShellLayout : IAsyncDisposable
{
    private static readonly LtBreakpoint? CompactBand = LtBreakpoint.Compact;

    private readonly ComponentLifetime _lifetime = new();
    private ExplorerLocation _location = ExplorerLocation.Initial;
    private LtBreakpoint? _breakpoint;
    private int _version;
    private bool _directoryOpen;
    private bool _menuOpen;
    private bool _addressObserved;
    private ExplorerAddress? _observedAddress;
    private ExplorerAddress? _shellRedirect;
    private bool _overlayTookFocus;
    private ElementReference _root;
    private ElementReference _directory;
    private ElementReference _content;
    private ElementReference _directoryToggle;
    private ElementReference _menuToggle;
    private AddressLine? _addressLine;
    private DotNetObjectReference<ShellLayoutCallbacks>? _callbacks;
    private IJSObjectReference? _shortcuts;
    private IJSObjectReference? _viewport;
    private ILatticeStateConnection? _watchedConnection;
    private LatticeConnectionState _connectionState;
    private bool _sessionReady;
    private bool _tenantProvisional;
    private bool _tenantPending;
    private bool _resolvedOnce;
    private string? _entriesTenant;
    private (bool Authenticated, string? User)? _tenantResolvedFor;
    private object? _bodyKey;

    [Inject]
    internal ExplorerNavigator Navigator { get; set; } = default!;

    [Inject]
    internal ExplorerAreaDirectory Directory { get; set; } = default!;

    [Inject]
    internal ExplorerTenancy Tenancy { get; set; } = default!;

    [Inject]
    internal ShellAppearance Appearance { get; set; } = default!;

    [Inject]
    internal ShellChromeInterop Interop { get; set; } = default!;

    [Inject]
    internal LtToastService Toasts { get; set; } = default!;

    [Inject]
    internal SessionChromeState Session { get; set; } = default!;

    [Inject]
    internal IExplorerSession ExplorerSession { get; set; } = default!;

    [Inject]
    internal IExplorerAuthSession AuthSession { get; set; } = default!;

    [Inject]
    internal IServiceProvider Services { get; set; } = default!;

    [Inject]
    internal SessionConnectionAnnouncer ConnectionAnnouncer { get; set; } = default!;

    [Inject]
    internal ShellAssertedTenant AssertedTenant { get; set; } = default!;

    [Inject]
    internal ShellCaller Caller { get; set; } = default!;

    [Inject]
    internal ExplorerTenantSwitch TenantSwitch { get; set; } = default!;

    [Inject]
    internal ShellHeaderPanels HeaderPanels { get; set; } = default!;

    private bool IsCompact => _breakpoint == LtBreakpoint.Compact;

    // The band the browser reported, or null before it has: the width cascade's value.
    private LtBreakpoint? Band => _breakpoint;

    private bool IsMeasured => _breakpoint is not null;

    // Before the band is measured both forms are drawn and a stylesheet utility picks one.
    private bool DrawsCompactChrome => !IsMeasured || IsCompact;

    private bool DrawsWideChrome => !IsCompact;

    private string CompactControlClass => IsMeasured
        ? "lt-btn lt-btn--quiet lt-shell-header__control"
        : "lt-btn lt-btn--quiet lt-shell-header__control lt-only-compact";

    private string WideControlsClass => IsMeasured ? "lt-shell-header__wide" : "lt-shell-header__wide lt-medium-up";

    private string BrandPrefixClass => IsMeasured ? "lt-shell-brand__prefix" : "lt-shell-brand__prefix lt-medium-up";

    // The browser's own address decides, so a standalone window never draws the chrome
    // while the layout is still resolving its location, nor a chromed page lose it. A
    // standalone address reached directly by a caller who is not signed in keeps the
    // chrome once the session is known, because sign-in lives in the header; it drops
    // the chrome as soon as the caller signs in.
    private bool IsStandalone =>
        Navigator.IsStandalone(Navigator.Current ?? _location.Address)
        && (!_sessionReady || AuthSession.IsAuthenticated);

    // The root is the size container every band style queries (the compact band's
    // stacked toolbars, paddings and brand; the medium band's rail), so the browser,
    // not the measured band, styles each band from the first paint. The standalone
    // modifier lets the main landmark fill the viewport when no chrome is drawn.
    private string RootClass => IsStandalone ? "lt-viewport lt-shell lt-shell--standalone" : "lt-viewport lt-shell";

    // One column form for the medium and expanded bands: the rail is a size-container
    // query on it, so measuring the band never changes the spine.
    private string DirectoryClass => IsMeasured ? "lt-shell-directory" : "lt-shell-directory lt-medium-up";

    private string HomeHref => Navigator.Canonicalize(ExplorerAddress.Home.WithTenant(_location.Address.Tenant)).ToHref();

    private IExplorerArea? GatedArea => Directory.Find(_location.Address.Area);

    // Whether the gated area's page renders, and whether the recheck notice stands
    // above it. A page that gates itself on its own object neither waits for the
    // area-wide probe (#6735) nor stays closed while it is unanswered (#6708).
    private bool OpensPage(IExplorerArea area, out bool showsNotice)
    {
        showsNotice = false;
        if (!_location.CurrentLoaded)
        {
            return area.OpensWhileUncheckedAt(_location.Address);
        }

        if (_location.CurrentEntry is not { } entry)
        {
            return false;
        }

        if (entry.IsUnchecked)
        {
            showsNotice = area.OpensWhileUncheckedAt(_location.Address);
            return showsNotice;
        }

        return entry.IsVisible;
    }

    /// <summary>What a signed-in caller is told when their tenant could not be established.</summary>
    internal const string TenantUnresolvedReason =
        "Your tenant could not be established, so nothing scoped to a tenant is shown. Reload the page or sign in again to retry.";

    /// <summary>What a caller whose tenant is not known yet is shown in place of the page.</summary>
    internal const string TenantPendingLabel = "Resolving your tenant";

    // A signed-in caller at a tenant-scoped address with tenancy on and no tenant
    // established: every call would reach the cluster as the reserved default
    // tenant, so the page is withheld rather than served under the wrong tenant.
    // The browser is at an address whose tenant differs from the one the layout
    // last resolved: the switch is still in flight, so the page would ask the
    // cluster under the tenant being left.
    private bool TenantResolving =>
        _sessionReady
        && Navigator.Current is { } current
        && !string.Equals(current.Tenant, _location.Address.Tenant, StringComparison.Ordinal);

    // The page, keyed on the caller: a sign-in, a sign-out, a new connection or a
    // tenant switch disposes it and builds a fresh one, so nothing a page read for
    // one caller is shown to another even when only its route parameters changed.
    private RenderFragment TenantBody => builder =>
    {
        builder.OpenComponent<ShellTenantBoundary>(0);
        builder.SetKey(BodyKey());
        builder.AddComponentParameter(1, nameof(ShellTenantBoundary.ChildContent), Body);
        builder.CloseComponent();
    };

    // The boxed key is reused while the caller holds, so a render allocates nothing for it.
    private object BodyKey()
    {
        var caller = Caller.Current;
        if (_bodyKey is not ShellCallerKey current || current != caller)
        {
            _bodyKey = caller;
        }

        return _bodyKey;
    }

    private bool TenantUnresolved =>
        AuthSession.IsAuthenticated
        && Tenancy.IsTenantUnresolved
        && Navigator.IsTenantScoped(_location.Address);

    /// <summary>Stops listening to the directory and the browser.</summary>
    public async ValueTask DisposeAsync()
    {
        Directory.Changed -= OnDirectoryChanged;
        Session.OverlayOpening -= OnSessionOverlayOpening;
        TenantSwitch.OpenRequested -= OnTenantSwitchRequested;
        AuthSession.AuthenticationChanged -= OnSessionStateChanged;
        ExplorerSession.ConfigurationChanged -= OnSessionStateChanged;
        Appearance.Changed -= OnAppearanceChanged;
        if (_watchedConnection is not null)
        {
            _watchedConnection.StatusChanged -= OnConnectionStatusChanged;
        }

        // A synchronisation still suspended sees a newer version and goes no further.
        _version++;
        _lifetime.Leave();

        await DisposeHandleAsync(_shortcuts);
        await DisposeHandleAsync(_viewport);
        _callbacks?.Dispose();
        GC.SuppressFinalize(this);
    }

    /// <inheritdoc />
    protected override void OnInitialized()
    {
        Directory.Changed += OnDirectoryChanged;
        Session.OverlayOpening += OnSessionOverlayOpening;
        TenantSwitch.OpenRequested += OnTenantSwitchRequested;

        // An area's availability follows the circuit's connection and sign-in,
        // which change without a navigation: the session initialises, the
        // environment credential signs the circuit in, the operator connects or
        // signs in or out. Each asks the directory again, so a probe that ran
        // before the session was ready is never left standing.
        AuthSession.AuthenticationChanged += OnSessionStateChanged;
        ExplorerSession.ConfigurationChanged += OnSessionStateChanged;

        // A change of identity before the preferences are read unloads the
        // appearance; render again so the load after render restores it.
        Appearance.Changed += OnAppearanceChanged;
        WatchConnection();

        // One announcement per lost connection for the whole circuit, whichever
        // connection indicators happen to be mounted.
        ConnectionAnnouncer.Start();
    }

    /// <inheritdoc />
    protected override Task OnParametersSetAsync() => SyncLocationAsync();

    /// <inheritdoc />
    protected override async Task OnAfterRenderAsync(bool firstRender)
    {
        if (firstRender)
        {
            _callbacks = DotNetObjectReference.Create(new ShellLayoutCallbacks(OpenAddressLineAsync, OnViewportBandAsync));
            _shortcuts = await Interop.RegisterShortcutsAsync(_callbacks);
            _viewport = await Interop.ObserveViewportAsync(
                _root,
                _callbacks,
                [LtBreakpoints.MediumMinimumWidth, LtBreakpoints.ExpandedMinimumWidth]);
            if (_lifetime.IsLeft)
            {
                // Left while the module answered: DisposeAsync has already run, so the
                // listeners registered since are released here.
                await DisposeHandleAsync(_shortcuts);
                await DisposeHandleAsync(_viewport);
                return;
            }
        }

        if (!_lifetime.IsLeft && !Appearance.IsLoaded)
        {
            await Appearance.EnsureLoadedAsync(_lifetime.Token);
        }
    }

    // The slot outlet is internal, and the Razor compiler resolves only public
    // component tags, so the layout composes it in code.
    private static RenderFragment Slot(string name) => (RenderTreeBuilder builder) =>
    {
        builder.OpenComponent<ShellSlotOutlet>(0);
        builder.AddComponentParameter(1, nameof(ShellSlotOutlet.Name), name);
        builder.CloseComponent();
    };

    private static async ValueTask DisposeHandleAsync(IJSObjectReference? handle)
    {
        if (handle is null)
        {
            return;
        }

        try
        {
            await handle.InvokeVoidAsync("dispose");
            await handle.DisposeAsync();
        }
        catch (Exception ex) when (ex is JSDisconnectedException or JSException or InvalidOperationException or TaskCanceledException)
        {
            // The circuit or the document has gone; so has the listener.
        }
    }

    private async Task SyncLocationAsync()
    {
        var version = ++_version;
        var token = _lifetime.Token;

        // A sheet closes when the caller goes somewhere else, not on every
        // re-sync: a session change re-syncs the same address, and the shell's
        // own replace-redirect (for example / to /t/{tenant}) lands where the
        // caller already was. Closing on those dismissed a sheet the caller had
        // just opened, leaving it to reopen with an empty spine (#6841).
        var observed = Navigator.Current;
        var redirectedHere = _shellRedirect is { } expected && expected.Equals(observed);
        _shellRedirect = null;
        if (_addressObserved && !redirectedHere && !Equals(_observedAddress, observed))
        {
            _directoryOpen = false;
            _menuOpen = false;
        }

        _addressObserved = true;
        _observedAddress = observed;

        // Areas probe the circuit's connection and sign-in, so the persisted
        // configuration and any stored credential are loaded before the first
        // probe. It runs once per circuit; every later navigation awaits the
        // same completed task. A failed initialisation leaves the session
        // unconfigured, which every area already answers fail-closed.
        await EnsureSessionInitializedAsync();
        if (version != _version)
        {
            return;
        }

        await ResolveTenantIdentityAsync(token);
        if (version != _version)
        {
            return;
        }

        var arrived = Navigator.Current ?? ExplorerAddress.Home;
        var mayGuess = await MayGuessTenantAsync(token);
        if (version != _version)
        {
            return;
        }

        // Only the address can settle a tenant the prerender would otherwise guess.
        var pending = mayGuess && !(arrived.Tenant is not null && Navigator.IsTenantScoped(arrived));
        _tenantPending = pending;
        Tenancy.IsTenantPending = pending;

        // Only now may a page ask the cluster anything: the configuration, the
        // sign-in and the caller's tenant are all established.
        _sessionReady = true;

        // The operator verdict decides whether a caller scoped to the reserved
        // default tenant sees tenancy chrome, and canonicalisation reads it
        // synchronously, so it is refreshed before the address is resolved.
        await Tenancy.RefreshAsync(token);
        if (version != _version)
        {
            return;
        }

        if (pending)
        {
            // With no tenant active, canonicalising only drops a root a cluster-wide
            // address never carries; nothing is rooted at, or resolved against, the
            // guessed tenant.
            var canonical = Navigator.Canonicalize(arrived);
            if (!canonical.Equals(arrived))
            {
                _shellRedirect = canonical;
                Navigator.NavigateTo(canonical, replace: true);
                return;
            }

            HoldForTenant(arrived);
            return;
        }

        var resolution = await Navigator.ResolveAsync(arrived, token);
        if (version != _version)
        {
            return;
        }

        if (mayGuess && !string.Equals(resolution.Address.Tenant, arrived.Tenant, StringComparison.Ordinal))
        {
            // The address named a tenant the switch refused, and the fallback it
            // would redirect to is the guess: withheld like any other address.
            _tenantPending = true;
            Tenancy.IsTenantPending = true;
            HoldForTenant(arrived);
            return;
        }

        if (resolution.Notice is { } notice)
        {
            if (resolution.RedirectTo is not null)
            {
                // A refused switch left the caller somewhere they did not ask to
                // be: that stays on screen until it is read and dismissed.
                Toasts.Show(notice, LtToastTone.Warning);
            }
            else if (_resolvedOnce)
            {
                // A switch the address and the header already show is only read
                // out. The circuit's first address merely establishes the tenant
                // (a reload, a bookmark, a pasted link), so it announces nothing.
                Toasts.Announce(notice);
            }
        }

        _resolvedOnce = true;

        if (resolution.RedirectTo is { } redirect)
        {
            _shellRedirect = redirect;
            Navigator.NavigateTo(redirect, replace: true);
            return;
        }

        var areaChanged = !string.Equals(_location.Address.Area, resolution.Address.Area, StringComparison.Ordinal);

        // The spine's entries answer for the tenant they were asked under; after a
        // tenant switch they are not trusted to gate a page until asked again.
        var tenantChanged = !ShellAssertedTenant.Same(_entriesTenant, AssertedTenant.AssertedTenant);
        _location = _location with
        {
            Address = resolution.Address,
            TenancyActive = Tenancy.IsActive,
            EntriesLoaded = _location.EntriesLoaded && !areaChanged && !tenantChanged,
            RoutedEntry = null,
            RoutedLoaded = false,
        };

        await RefreshEntriesAsync(version, token);
    }

    private async Task EnsureSessionInitializedAsync()
    {
        try
        {
            await Session.EnsureInitializedAsync(_lifetime.Token);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            // The session chrome reports the failure itself; the areas see an
            // unconfigured session and answer for it.
        }

        WatchConnection();
    }

    private void WatchConnection()
    {
        var connection = ExplorerSession.Connection;
        if (ReferenceEquals(connection, _watchedConnection))
        {
            return;
        }

        if (_watchedConnection is not null)
        {
            _watchedConnection.StatusChanged -= OnConnectionStatusChanged;
        }

        _watchedConnection = connection;
        _connectionState = connection.Status.State;
        connection.StatusChanged += OnConnectionStatusChanged;
    }

    // Raised on a thread-pool thread for every status report, including the
    // periodic health checks, so only a change of state asks the areas again.
    private void OnConnectionStatusChanged(LatticeConnectionStatus status)
    {
        if (status.State == _connectionState)
        {
            return;
        }

        _connectionState = status.State;
        if (_sessionReady)
        {
            Directory.Invalidate();
        }
    }

    // A sign-in or configuration change can move the caller's tenant and so the
    // canonical address as well as which areas are shown, so the whole location
    // is synchronised again rather than only the directory.
    private void OnAppearanceChanged()
    {
        if (!Appearance.IsLoaded && !_lifetime.IsLeft)
        {
            _ = InvokeAsync(StateHasChanged);
        }
    }

    private void OnSessionStateChanged()
    {
        WatchConnection();

        // The first synchronisation is still establishing the session, and it
        // reads the configuration, sign-in and tenant only after they settle, so a
        // change raised while it runs (the stored credential signing the circuit
        // in, say) is already accounted for. Re-entering it would only abandon it.
        if (!_sessionReady)
        {
            return;
        }

        _ = InvokeAsync(async () =>
        {
            try
            {
                await SyncLocationAsync();
                StateHasChanged();
            }
            catch (OperationCanceledException)
            {
                // The circuit is ending.
            }
        });
    }

    /// <summary>
    /// Maps the signed-in identity onto the circuit's active tenant through Core's
    /// resolver, once per identity. Core's tenant view is fail-closed: until this
    /// runs, an active view has no tenant and scopes every catalogue to nothing.
    /// A head without tenancy registers no resolver, and this does nothing.
    /// </summary>
    /// <remarks>
    /// The remembered tenant lives in the preference store, so the store is read
    /// first: the resolver then restores it on the circuit's first navigation rather
    /// than establishing a fallback that nothing reconsiders. A server prerender
    /// cannot read the store, so what the resolver establishes there is provisional,
    /// and it is resolved again on the next navigation until the store is readable.
    /// </remarks>
    private async Task ResolveTenantIdentityAsync(CancellationToken token)
    {
        var identity = (AuthSession.IsAuthenticated, AuthSession.Username);
        if ((_tenantResolvedFor == identity && !_tenantProvisional)
            || Services.GetService(typeof(IExplorerTenantIdentityResolver)) is not IExplorerTenantIdentityResolver resolver)
        {
            return;
        }

        var preferences = Services.GetService(typeof(IExplorerShellPreferences)) as IExplorerShellPreferences;
        if (preferences is { IsLoaded: false })
        {
            try
            {
                await preferences.EnsureLoadedAsync(token);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                // Unreadable (a prerender): the establishment below is provisional.
            }
        }

        try
        {
            await resolver.ResolveAsync(token);
            _tenantResolvedFor = identity;
            _tenantProvisional = AuthSession.IsAuthenticated
                && preferences is { IsLoaded: false }
                && Services.GetService(typeof(IExplorerTenantView)) is IExplorerTenantView { IsActive: true };
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            // Unresolved stays fail-closed: no active tenant, nothing scoped in.
        }
    }

    /// <summary>
    /// Whether the tenant the resolver established is one this render could only
    /// have guessed: a server prerender that could not read the caller's remembered
    /// tenant, for a caller who can reach more than one tenant. Only the address can
    /// then settle it; otherwise nothing may render under the guess.
    /// </summary>
    /// <remarks>
    /// The live circuit never guesses: it reads the store before it resolves, and a
    /// store it still cannot read leaves the documented fallback standing rather
    /// than a page that never renders. A reachable list that cannot be read counts
    /// as more than one tenant, so a fault fails closed to the neutral state.
    /// </remarks>
    /// <param name="token">Cancels the reachable-tenant read.</param>
    private async Task<bool> MayGuessTenantAsync(CancellationToken token)
    {
        if (!_tenantProvisional || RendererInfo.IsInteractive)
        {
            return false;
        }

        if (Services.GetService(typeof(IExplorerAccessibleTenantSource)) is not IExplorerAccessibleTenantSource tenants)
        {
            // With no reachable list nothing remembered can be restored, so the
            // fallback is the only tenant the circuit can hold.
            return false;
        }

        try
        {
            return (await tenants.GetAccessibleTenantsAsync(token)).Count > 1;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            return true;
        }
    }

    // The tenant is not known: the address stays as the browser gave it, and no
    // stop is asked for its availability under the guess.
    private void HoldForTenant(ExplorerAddress arrived) =>
        _location = _location with { Address = arrived, TenancyActive = Tenancy.IsActive, Entries = [], EntriesLoaded = false, RoutedEntry = null, RoutedLoaded = false };

    // Every area is asked at once, but the routed page waits only for its own
    // area's answer: one slow probe elsewhere (a schema check timing out, say)
    // delays the spine and Home, never the page the user opened (#6469).
    private async Task RefreshEntriesAsync(int version, CancellationToken token)
    {
        var tenant = AssertedTenant.AssertedTenant;
        var probes = Directory.ProbeEntries(token);
        if (!_location.EntriesLoaded && RoutedIndex(_location.Address.Area) is var index and >= 0)
        {
            var routed = await probes[index];
            if (version == _version && !_location.EntriesLoaded && ShellAssertedTenant.Same(tenant, AssertedTenant.AssertedTenant))
            {
                _location = _location with { RoutedEntry = routed, RoutedLoaded = true };
                StateHasChanged();
            }
        }

        var answers = await Task.WhenAll(probes);
        if (version == _version && ShellAssertedTenant.Same(tenant, AssertedTenant.AssertedTenant))
        {
            _location = _location with { Entries = ExplorerAreaDirectory.Collect(answers), EntriesLoaded = true, RoutedEntry = null, RoutedLoaded = false };
            _entriesTenant = tenant;
        }
    }

    private int RoutedIndex(string? areaKey)
    {
        if (areaKey is null)
        {
            return -1;
        }

        var areas = Directory.Areas;
        for (var i = 0; i < areas.Count; i++)
        {
            if (string.Equals(areas[i].Key, areaKey, StringComparison.Ordinal))
            {
                return i;
            }
        }

        return -1;
    }

    private void OnDirectoryChanged() => _ = InvokeAsync(async () =>
    {
        await RefreshEntriesAsync(_version, _lifetime.Token);
        StateHasChanged();
    });

    private Task OpenAddressLineAsync() => InvokeAsync(() => _addressLine?.OpenAsync() ?? Task.CompletedTask);

    private Task OnViewportBandAsync(int band) => InvokeAsync(() =>
    {
        var next = band switch
        {
            <= 0 => LtBreakpoint.Compact,
            1 => LtBreakpoint.Medium,
            _ => LtBreakpoint.Expanded,
        };

        if (next != _breakpoint)
        {
            // The first report only confirms what the breakpoint layer already shows,
            // so a sheet opened from the compact controls before it stays open; a
            // later change of band moves the chrome and closes both sheets.
            if (IsMeasured)
            {
                _directoryOpen = false;
                _menuOpen = false;
            }

            _breakpoint = next;
            StateHasChanged();
        }
    });

    private async Task SkipToDirectoryAsync()
    {
        if (IsCompact)
        {
            OpenDirectory();
        }
        else
        {
            await Interop.FocusAsync(_directory);
        }
    }

    private async Task SkipToAddressAsync()
    {
        if (_addressLine is not null)
        {
            await _addressLine.FocusAsync();
        }
    }

    private async Task SkipToContentAsync() => await Interop.FocusAsync(_content);

    // A sheet closed because a session modal opened hands focus to that modal rather than
    // back to its toggle: returning it would race the modal's own focus and could leave
    // keyboard focus - and Escape - outside the dialog the operator is now looking at.
    private ElementReference? DirectoryReturnFocus => _overlayTookFocus ? null : _directoryToggle;

    private ElementReference? MenuReturnFocus => _overlayTookFocus ? null : _menuToggle;

    private void OpenDirectory()
    {
        _overlayTookFocus = false;
        _directoryOpen = true;
    }

    private void CloseDirectory() => _directoryOpen = false;

    private void OnDirectoryOpenChanged(bool open) => _directoryOpen = open;

    private void OpenMenu()
    {
        _overlayTookFocus = false;
        _menuOpen = true;
    }

    private void OnMenuOpenChanged(bool open) => _menuOpen = open;

    // Anything activated in the overflow menu - an appearance choice, or a session
    // slot's own control such as Sign in - closes the sheet first, so a session
    // overlay it opens never stacks on top of it.
    private void CloseMenu() => _menuOpen = false;

    // Any session modal - asked for from anywhere, or the re-authentication
    // interstitial raised off the renderer by Core - closes both compact sheets
    // and every header panel before it opens, so modals never stack. The modal takes
    // the focus, so a sheet it closes - here, or by the overflow's own CloseMenu, which
    // may run first - does not hand focus back to its toggle. Set before marshalling for
    // that reason; a sheet opened afterwards clears it.
    private void OnSessionOverlayOpening(SessionOverlayKind kind)
    {
        _overlayTookFocus = true;
        _ = InvokeAsync(() =>
        {
            HeaderPanels.Opening(Session);
            if (_menuOpen || _directoryOpen)
            {
                _menuOpen = false;
                _directoryOpen = false;
                StateHasChanged();
            }
        });
    }

    // Compact, the tenant switcher lives in the directory sheet, so the palette's
    // Switch tenant opens the sheet; the switcher it mounts takes the request and
    // the focus. Wider, the header's switcher answers the request itself.
    private void OnTenantSwitchRequested() => _ = InvokeAsync(() =>
    {
        if (IsCompact && !_directoryOpen)
        {
            _overlayTookFocus = false;
            _menuOpen = false;
            _directoryOpen = true;
            StateHasChanged();
        }
    });
}
