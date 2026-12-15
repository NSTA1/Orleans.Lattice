using Microsoft.AspNetCore.Components;
using Orleans.Lattice.Api.Backup;
using Orleans.Lattice.Backup;
using Orleans.Lattice.Explorer.UI.Design.Components;
using Orleans.Lattice.Explorer.UI.Navigation;
using Orleans.Lattice.Explorer.UI.Navigation.Address;
using Orleans.Lattice.Explorer.UI.Transport;
using Orleans.Lattice.Explorer.UI.Suggestions;

namespace Orleans.Lattice.Explorer.UI.Areas.Backups;

/// <summary>
/// A tree's recurring backup schedules at <c>/backups/schedules?tree=</c>:
/// its schedule status, and - when the capability probe allows capture of the
/// kind - registering, changing and cancelling a schedule. Below them the page
/// hosts <see cref="BackupSetSchedulesSection"/>, the tenant's backup-set
/// schedules, which need no tree.
/// </summary>
public partial class BackupSchedulesPage : IDisposable
{
    private LtComboBox? _treeBox;
    private const string FullKind = "full";
    private const string IncrementalKind = "incremental";

    private static readonly IReadOnlyList<LtSelectOption> ScheduleKindOptions =
    [
        new(FullKind, "Full"),
        new(IncrementalKind, "Incremental"),
    ];

    private readonly ComponentLifetime _load = new();
    private ExplorerAddress? _loadedFor;
    private string? _treeInput;
    private string? _treeError;
    private BackupScopeCapabilities? _capabilities;
    private BackupScopeStatus? _status;
    private bool _statusLoaded;
    private string? _statusError;
    private string _kind = FullKind;
    private TimeSpan? _interval = TimeSpan.FromHours(24);
    private LtDurationInput? _intervalField;
    private string? _scheduleMessage;
    private string? _scheduleError;
    private bool _busy;
    private bool _confirmCancel;
    private bool _cancelIncremental;

    [Inject(Key = ShellFacades.Key)]
    internal ILatticeBackupControl Control { get; set; } = default!;

    [Inject]
    internal ExplorerSuggestions Suggestions { get; set; } = default!;

    [Inject]
    internal BackupsAccess Access { get; set; } = default!;

    [Inject]
    internal ExplorerChromeOptions ChromeOptions { get; set; } = default!;

    [Inject]
    internal TimeProvider Time { get; set; } = default!;

    private string? Tree => Address.GetQuery(BackupsAddresses.TreeQuery) is { } tree && !string.IsNullOrWhiteSpace(tree)
        ? tree.Trim()
        : null;

    private IReadOnlyList<ScheduleRow> Rows =>
    [
        new(
            "Full",
            Incremental: false,
            _status?.FullScheduleRegistered ?? false,
            Every(_status?.FullScheduleRegistered, _status?.RuntimeFullBackupInterval),
            BackupsFormat.Time(_status?.LastFullRunUtc, "Never"),
            BackupsFormat.Time(_status?.LastFullSuccessUtc, "Never")),
        new(
            "Incremental",
            Incremental: true,
            _status?.IncrementalScheduleRegistered ?? false,
            Every(_status?.IncrementalScheduleRegistered, _status?.RuntimeIncrementalBackupInterval),
            BackupsFormat.Time(_status?.LastIncrementalRunUtc, "Never"),
            BackupsFormat.Time(_status?.LastIncrementalSuccessUtc, "Never")),
    ];

    /// <inheritdoc />
    public void Dispose()
    {
        _load.Leave();
        GC.SuppressFinalize(this);
    }

    /// <inheritdoc />
    protected override async Task OnParametersSetAsync()
    {
        var address = Address;
        if (address.Equals(_loadedFor))
        {
            return;
        }

        _loadedFor = address;
        _treeInput = Tree;
        _scheduleMessage = null;
        _scheduleError = null;
        _confirmCancel = false;
        _busy = false;
        await LoadAsync();
    }

    private static string Every(bool? registered, TimeSpan? interval) =>
        registered == true
            ? interval is { } every ? BackupsFormat.Interval(every) : "Configured cadence"
            : "-";

    private bool CanChange(bool incremental) =>
        _capabilities is { } capabilities && (incremental ? capabilities.CanCaptureIncremental : capabilities.CanCapture);

    private async Task ShowTreeAsync()
    {
        var tree = _treeInput?.Trim();
        if (string.IsNullOrEmpty(tree))
        {
            _treeError = "Name a tree.";
            return;
        }

        _treeError = null;
        if (_treeBox is not null && !await _treeBox.ConfirmAsync().ConfigureAwait(true))
        {
            return;
        }

        if (string.Equals(tree, Tree, StringComparison.Ordinal))
        {
            // Navigating to the address already shown changes no parameter, so the page would
            // keep the status it read when it opened; showing the same tree again reads it afresh.
            _scheduleMessage = null;
            _scheduleError = null;
            _confirmCancel = false;
            await LoadAsync();
            return;
        }

        Navigator.NavigateTo(BackupsAddresses.SchedulesOf(tree));
    }

    private async Task LoadAsync()
    {
        var cancellationToken = _load.Renew();

        _capabilities = null;
        _status = null;
        _statusLoaded = false;
        _statusError = null;
        if (Tree is not { } tree)
        {
            return;
        }

        var scope = BackupScopeSelector.WholeTree(tree);
        if (!ShellAssertedTenant.Names(Access.ListingTenant, tree))
        {
            // Another tenant's tree is not this page's to read.
            _statusError = $"Tenant {Access.ListingTenant} has no tree named {tree}.";
            return;
        }

        // #6413: the probe and the status read share one deadline, so a backup store that holds the
        // call pending (back-pressure after an outage) ends in a retryable alert, never an endless skeleton.
        // WaitAsync bounds the wait by the deadline alone, even when a facade ignores its token; a reply
        // that a newer load replaced still arrives and is discarded below, as before.
        using var deadline = new CancellationTokenSource(ChromeOptions.BackupsReadTimeout, Time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
        var readToken = linked.Token;
        try
        {
            var capabilities = await Access.ProbeAsync(scope, readToken).WaitAsync(deadline.Token);
            if (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                // The probe swallows its own faults, so a timed-out probe reads as "no rights".
                _statusError = BackupsFaults.TimedOut;
                return;
            }

            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            _capabilities = capabilities;
            if (capabilities.CanList)
            {
                var status = await Control.GetScopeStatusAsync(scope, readToken).WaitAsync(deadline.Token);
                if (cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                _status = status;
                _statusLoaded = true;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // A newer load replaced this one.
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            _capabilities = null;
            _statusError = BackupsFaults.TimedOut;
        }
        catch (Exception exception)
        {
            if (!cancellationToken.IsCancellationRequested)
            {
                _statusError = BackupsFaults.Describe(exception);
            }
        }
    }

    private async Task ScheduleAsync()
    {
        if (Tree is not { } tree || _busy)
        {
            return;
        }

        _scheduleMessage = null;
        _scheduleError = null;
        var token = _load.Token;
        var incremental = _kind == IncrementalKind;
        if (!CanChange(incremental))
        {
            _scheduleError = BackupsFaults.NotPermitted;
            return;
        }

        if (_intervalField is not null && !await _intervalField.ConfirmAsync())
        {
            return;
        }

        if (token.IsCancellationRequested || _interval is not { } interval)
        {
            return;
        }

        _busy = true;
        try
        {
            await Control.ScheduleBackupAsync(
                new LatticeBackupScheduleRequest(BackupScopeSelector.WholeTree(tree), incremental, interval),
                token);
            if (token.IsCancellationRequested)
            {
                return;
            }

            _scheduleMessage = "Scheduled " + (incremental ? "an incremental" : "a full") + " backup every " + BackupsFormat.Interval(interval) + ".";
            await LoadStatusAfterChangeAsync(tree, token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            if (!token.IsCancellationRequested)
            {
                _scheduleError = BackupsFaults.Describe(exception);
            }
        }
        finally
        {
            if (!token.IsCancellationRequested)
            {
                _busy = false;
            }
        }
    }

    private void AskCancel(bool incremental)
    {
        if (_busy)
        {
            return;
        }

        _cancelIncremental = incremental;
        _confirmCancel = true;
    }

    private async Task CancelScheduleAsync()
    {
        _confirmCancel = false;
        if (Tree is not { } tree || _busy)
        {
            return;
        }

        _scheduleMessage = null;
        _scheduleError = null;
        var token = _load.Token;
        var incremental = _cancelIncremental;
        _busy = true;
        try
        {
            await Control.CancelScheduleAsync(BackupScopeSelector.WholeTree(tree), incremental, token);
            if (token.IsCancellationRequested)
            {
                return;
            }

            _scheduleMessage = "Cancelled the " + (incremental ? "incremental" : "full") + " schedule.";
            await LoadStatusAfterChangeAsync(tree, token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            if (!token.IsCancellationRequested)
            {
                _scheduleError = BackupsFaults.Describe(exception);
            }
        }
        finally
        {
            if (!token.IsCancellationRequested)
            {
                _busy = false;
            }
        }
    }

    private async Task LoadStatusAfterChangeAsync(string tree, CancellationToken token)
    {
        try
        {
            var status = await Control.GetScopeStatusAsync(BackupScopeSelector.WholeTree(tree), token);
            if (!token.IsCancellationRequested)
            {
                _status = status;
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            if (!token.IsCancellationRequested)
            {
                _statusError = BackupsFaults.Describe(exception);
            }
        }
    }


    private sealed record ScheduleRow(string Kind, bool Incremental, bool Registered, string Interval, string LastRun, string LastSuccess);
}
