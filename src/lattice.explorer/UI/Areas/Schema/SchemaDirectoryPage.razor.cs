using Microsoft.AspNetCore.Components;
using Orleans.Lattice.Explorer.UI.Design.Components;
using Orleans.Lattice.Explorer.UI.Design.Tokens;
using Orleans.Lattice.Explorer.UI.Navigation.Address;
using Orleans.Lattice.Explorer.UI.Transport;

namespace Orleans.Lattice.Explorer.UI.Areas.Schema;

/// <summary>
/// <c>/schema</c>: the trees under a schema policy, version config or app
/// declaration, with versioning and compliance summaries, and the "Scan
/// compliance..." picker the palette command opens.
/// </summary>
public partial class SchemaDirectoryPage
{
    private readonly ComponentLifetime _lifetime = new();
    private SchemaDirectoryRead? _read;
    private IReadOnlyList<SchemaTreeRow> _rows = [];
    private IReadOnlyList<LtSelectOption> _scanTargets = [];
    private string? _error;
    private bool _loading;
    private bool _pickerOpen;
    private string? _pickedTree;
    private ShellCallerKey _loadedCaller;
    private long _generation;

    [Inject]
    internal SchemaFacades Facades { get; set; } = default!;

    [Inject]
    internal SchemaDirectory Directory { get; set; } = default!;

    [Inject]
    internal SchemaComplianceLedger Ledger { get; set; } = default!;

    [Inject]
    internal SchemaCommandSignals Signals { get; set; } = default!;

    /// <summary>The width band the layout measured; <see langword="null"/> outside the layout reads as expanded.</summary>
    [CascadingParameter(Name = LtBreakpointCascade.Name)]
    internal LtBreakpoint? Breakpoint { get; set; }

    internal bool ShowAll => string.Equals(Address.GetQuery(SchemaAddresses.ShowQuery), SchemaAddresses.ShowAll, StringComparison.Ordinal);

    internal string Filter => Address.GetQuery(SchemaAddresses.FilterQuery) ?? string.Empty;

    internal IReadOnlyList<LtSelectOption> ScanTargets => _scanTargets;

    private LtDialogPlacement DialogPlacement => Breakpoint == LtBreakpoint.Compact ? LtDialogPlacement.End : LtDialogPlacement.Center;

    private string StatusLine
    {
        get
        {
            if (_read is null)
            {
                return string.Empty;
            }

            var governed = _read.Governed.Count();
            var line = $"{SchemaFormat.Count(governed, "tree")} of {SchemaFormat.Count(_read.TreeCount, "tree")} under schema. Read at {SchemaFormat.Time(_read.ReadAt)}.";
            return _read.Pending > 0 ? $"{line} Still reading {SchemaFormat.Count(_read.Pending, "tree")}." : line;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        Signals.Requested -= OnCommandRequested;
        Ledger.Recorded -= OnComplianceRecorded;
        if (Facades.Auth is { } auth)
        {
            auth.AuthenticationChanged -= OnCallerChanged;
        }
        if (Facades.Session is { } session)
        {
            session.ConfigurationChanged -= OnCallerChanged;
        }
        _lifetime.Leave();
        GC.SuppressFinalize(this);
    }

    /// <inheritdoc />
    protected override void OnInitialized()
    {
        Signals.Requested += OnCommandRequested;
        Ledger.Recorded += OnComplianceRecorded;
        if (Facades.Auth is { } auth)
        {
            auth.AuthenticationChanged += OnCallerChanged;
        }
        if (Facades.Session is { } session)
        {
            session.ConfigurationChanged += OnCallerChanged;
        }
    }

    /// <inheritdoc />
    protected override async Task OnParametersSetAsync()
    {
        if (_loadedCaller != Facades.Caller || (_read is null && _error is null))
        {
            await LoadAsync(refresh: false);
        }
        else
        {
            Project();
        }

        if (Signals.TryTake(SchemaArea.ScanCommandId))
        {
            OpenScanPicker();
        }
    }

    internal static string PolicyText(SchemaTreeRow row) => row.PolicyState switch
    {
        SchemaReadState.Denied => "Not permitted",
        SchemaReadState.Unavailable => "Not available",
        SchemaReadState.Failed => "Could not read",
        _ => row.Policy is { } policy ? SchemaFormat.Policy(policy) : "None",
    };

    internal static string VersionText(SchemaTreeRow row) => row.VersionState switch
    {
        SchemaReadState.Denied => "Not permitted",
        SchemaReadState.Unavailable => "Not available",
        SchemaReadState.Failed => "Could not read",
        _ => row.Version is { } version ? SchemaFormat.Version(version) : "Unversioned",
    };

    private string ComplianceText(SchemaTreeRow row) => Ledger.Find(row.TreeId) switch
    {
        null => "Not scanned",
        { Report.HasPolicy: false } => "No policy",
        { IsCompliant: true } result => $"Compliant, {SchemaFormat.Count(result.Report.ScannedCount, "value")}",
        { } result => $"{SchemaFormat.Count(result.Report.NonCompliantCount, "value")} non-compliant",
    };

    private LtStateRole? ComplianceState(SchemaTreeRow row) => Ledger.Find(row.TreeId) switch
    {
        null or { Report.HasPolicy: false } => null,
        { IsCompliant: true } => LtStateRole.Healthy,
        _ => LtStateRole.Drift,
    };

    private static string CompactSummary(SchemaTreeRow row) => $"Policy: {PolicyText(row)}. Versioning: {VersionText(row)}.";

    private string Href(ExplorerAddress address) => Navigator.Canonicalize(address.WithTenant(Address.Tenant)).ToHref();

    private ExplorerAddress ShowAddress(bool all)
    {
        var address = all ? SchemaAddresses.AllTrees : SchemaAddresses.Directory;
        return Filter.Length == 0 ? address : address.WithQuery(SchemaAddresses.FilterQuery, Filter);
    }

    private async Task LoadAsync(bool refresh)
    {
        var caller = Facades.Caller;
        var generation = ++_generation;
        _loadedCaller = caller;
        _loading = true;
        _error = null;
        try
        {
            // #6701: rows are shown as each tree is read, so one slow tree does not hold
            // every other behind the skeleton. A full listing already on screen is kept
            // until the new one completes rather than shrunk to the rows read so far.
            // #6713: at most one render is queued per load; a snapshot published while
            // one is queued replaces the one it would have shown.
            SchemaDirectoryRead? latest = null;
            var queued = 0;
            var read = await Directory.GetAsync(refresh, _lifetime.Token, partial =>
            {
                Volatile.Write(ref latest, partial);
                if (Interlocked.Exchange(ref queued, 1) == 0)
                {
                    _ = InvokeAsync(() =>
                    {
                        Volatile.Write(ref queued, 0);
                        var shown = Volatile.Read(ref latest);
                        if (shown is not null && IsCurrent(caller, generation) && (_read is null || _read.Pending > 0))
                        {
                            _read = shown;
                            Project();
                            StateHasChanged();
                        }
                    });
                }
            });
            if (IsCurrent(caller, generation))
            {
                _read = read;
                Project();
            }
        }
        catch (OperationCanceledException) when (_lifetime.IsLeft)
        {
            return;
        }
        catch (Exception exception)
        {
            if (!IsCurrent(caller, generation))
            {
                return;
            }
            _read = null;
            _error = exception switch
            {
                InvalidOperationException => exception.Message,
                _ => SchemaFailure.Describe(exception, "list the trees"),
            };
        }
        finally
        {
            if (IsCurrent(caller, generation))
            {
                _loading = false;
            }
        }
    }

    private bool IsCurrent(ShellCallerKey caller, long generation) =>
        !_lifetime.IsLeft && caller == Facades.Caller && generation == _generation;

    private void OnCallerChanged()
    {
        _read = null;
        _rows = [];
        _scanTargets = [];
        _pickerOpen = false;
        _pickedTree = null;
        _error = null;
        _ = InvokeAsync(async () =>
        {
            if (!_lifetime.IsLeft)
            {
                await LoadAsync(refresh: true);
                StateHasChanged();
            }
        });
    }

    private void Project()
    {
        if (_read is null)
        {
            _rows = [];
            _scanTargets = [];
            return;
        }

        var filter = Filter;
        _rows = _read.Rows
            .Where(row => (ShowAll || row.IsGoverned)
                && (filter.Length == 0 || row.TreeId.Contains(filter, StringComparison.OrdinalIgnoreCase)))
            .ToArray();
        _scanTargets = _read.Rows
            .Where(row => row.Policy is not null && row.CanScanCompliance)
            .Select(row => new LtSelectOption(row.TreeId, row.TreeId))
            .ToArray();
        if (_pickerOpen && string.IsNullOrEmpty(_pickedTree) && _scanTargets.Count > 0)
        {
            _pickedTree = _scanTargets[0].Value;
        }
    }

    private Task RefreshAsync() => LoadAsync(refresh: true);

    private void OnFilterChanged(string value)
    {
        var address = (ShowAll ? SchemaAddresses.AllTrees : SchemaAddresses.Directory)
            .WithQuery(SchemaAddresses.FilterQuery, string.IsNullOrEmpty(value) ? null : value)
            .WithTenant(Address.Tenant);
        Navigator.NavigateTo(address, replace: true);
    }

    private void OpenScanPicker()
    {
        _pickedTree = _scanTargets.Count > 0 ? _scanTargets[0].Value : null;
        _pickerOpen = true;
    }

    private void ClosePicker() => _pickerOpen = false;

    private void OnPickerOpenChanged(bool open) => _pickerOpen = open;

    private void OnPicked(string tree) => _pickedTree = tree;

    private void StartPickedScan()
    {
        if (string.IsNullOrEmpty(_pickedTree))
        {
            return;
        }

        _pickerOpen = false;
        Navigator.NavigateTo(SchemaAddresses.StartScan(_pickedTree).WithTenant(Address.Tenant));
    }

    private void OnCommandRequested(string commandId)
    {
        if (string.Equals(commandId, SchemaArea.ScanCommandId, StringComparison.Ordinal))
        {
            _ = InvokeAsync(() =>
            {
                OpenScanPicker();
                StateHasChanged();
            });
        }
    }

    private void OnComplianceRecorded(string treeId) => _ = InvokeAsync(StateHasChanged);
}
