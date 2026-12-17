using Microsoft.AspNetCore.Components;
using Orleans.Lattice.Api.State;
using Orleans.Lattice.Explorer.Core.Connection;
using Orleans.Lattice.Explorer.Core.Data;
using Orleans.Lattice.Explorer.Core.History;
using Orleans.Lattice.Explorer.UI.Navigation.Address;
using Orleans.Lattice.Explorer.UI.Design.Components;

namespace Orleans.Lattice.Explorer.UI.Areas.Data;

/// <summary>
/// The History tab: a key's revisions from the state API, newest first, with
/// diffs, a live tail, and a point in time; or, with only a prefix, a live tail
/// of the changes under it.
/// </summary>
public partial class DataHistoryPanel : IDisposable
{
    /// <summary>How many revisions one page asks for.</summary>
    internal const int PageSize = 50;

    /// <summary>The most prefix changes kept on screen.</summary>
    internal const int PrefixChangeLimit = 200;

    private readonly ComponentLifetime _lifetime = new();
    private readonly List<HistoryRevisionRow> _durable = [];
    private readonly List<HistoryRevisionRow> _liveRows = [];
    private readonly List<StateChangeNotification> _prefixChanges = [];
    private ILatticeStateClient? _client;
    private DataKeySuggestionSource? _keySource;
    private (string StateId, string? Key, string? Prefix, string? At)? _query;
    private HistoryTimeline? _timeline;
    private HistoryLiveTail? _tail;
    private StateQueryStatus _status;
    private EntryHistoryBound _bound;
    private HybridLogicalClock _earliest;
    private bool _catchingUp;
    private string? _continuation;
    private DateTimeOffset? _at;
    private DateTimeOffset? _atValue;
    private LtDateTimeInput? _atField;
    private string? _atError;
    private string? _keyInput;
    private bool _newestFirst = true;
    private bool _live = true;
    private bool _following;
    private bool _followOffered = true;
    private string? _liveNote;
    private bool _liveRestartable;
    private bool _loading;
    private string? _error;
    private readonly ComponentLifetime _follows = new();

    [CascadingParameter]
    internal DataWorkspace? Workspace { get; set; }

    [Inject]
    internal IServiceProvider Services { get; set; } = default!;

    private string CountText => _timeline is null
        ? string.Empty
        : DataArea.Plural(_timeline.Rows.Count, "revision") + (_continuation is null ? string.Empty : " so far");

    private string? BoundNote => _bound switch
    {
        EntryHistoryBound.Truncated => DataFormat.HasTime(_earliest)
            ? $"Older revisions were trimmed; history is available from {DataFormat.Time(_earliest)}."
            : TrimmedWithNoEarliestText,
        EntryHistoryBound.WalWindowFallback => WalWindowFallbackText,
        EntryHistoryBound.BoundedByAge when _catchingUp => ViewCatchingUpText,
        _ => null,
    };

    /// <summary>
    /// Whether the history was read from a change-history view that the state API reported it
    /// could not confirm caught up with its source, so a re-read can return newer revisions.
    /// </summary>
    private bool ReadFromView => _bound == EntryHistoryBound.BoundedByAge && _catchingUp;

    /// <summary>
    /// The history bound note when the revisions were read from a change-history view that the
    /// state API reports may be behind its source (<see cref="EntryHistoryResponse.ViewCatchingUp"/>):
    /// the view materialises asynchronously, so recent writes may not appear yet. A view confirmed
    /// caught up before the read shows no note.
    /// </summary>
    internal const string ViewCatchingUpText = "This history is read from a change-history view that is catching up; recent changes may not appear yet.";

    /// <summary>The As-of field's hint: how to choose a time, and what an empty field means.</summary>
    internal const string AtHint = "Pick a time, or type one as yyyy-MM-ddTHH:mm:ssZ; empty for the latest.";

    /// <summary>The history bound note when older revisions were trimmed and no earliest retained revision is known.</summary>
    internal const string TrimmedWithNoEarliestText = "Older revisions were trimmed; no earlier revision is retained.";

    /// <summary>
    /// The history bound note when the tree has no change-history view, so only the write-ahead
    /// log's window is read. It says what is missing, because a tree's retention mode (which
    /// decides what each revision keeps) does not by itself keep revisions beyond that window.
    /// </summary>
    internal const string WalWindowFallbackText = "This tree has no change-history view, so only changes still in the write-ahead log are shown; its retention setting decides what each revision keeps, not how long revisions are kept. A change-history view over the tree keeps every revision.";

    /// <summary>What a range deletion whose marker names no end key says, in place of the end key.</summary>
    internal const string RangeDeletedWithNoEndText = "A range of keys that included this one was deleted.";

    /// <summary>What a revision whose value bytes were not kept is called on the timeline.</summary>
    internal const string ValueNotKeptKindText = "Set - value not kept";

    /// <summary>What a revision whose value bytes were not kept holds, said once for the timeline.</summary>
    internal const string MetadataOnlyText = "\"Value not kept\" marks a write whose value this tree's history retention did not keep: only its size and hash are recorded, so there is no value to show. It is still a change to the key, not a metadata change.";

    private string? MetadataOnlyNote =>
        _timeline is { } timeline && timeline.Rows.Any(row => row.RenderMode == HistoryRowRenderMode.MetadataOnly)
            ? MetadataOnlyText
            : null;

    /// <inheritdoc />
    protected override void OnInitialized()
    {
        try
        {
            _client = DataServices.Find<ILatticeStateClient>(Services);
        }
        catch (InvalidOperationException)
        {
            _client = null;
        }
    }

    /// <inheritdoc />
    protected override async Task OnParametersSetAsync()
    {
        if (Workspace is not { } workspace)
        {
            return;
        }

        var atText = workspace.Address.GetQuery(ExplorerAddress.AtQuery);
        var query = (workspace.Tree.StateId, workspace.Key, workspace.Prefix, atText);
        if (_query == query)
        {
            return;
        }

        _query = query;
        var token = _lifetime.Renew();
        if (_keySource?.StateId != workspace.Tree.StateId)
        {
            _keySource = DataServices.Find<IDataReader>(Services) is { } reader ? new DataKeySuggestionSource(reader, workspace.Tree.StateId) : null;
        }

        StopFollow();
        _keyInput = null;
        _atError = null;
        _at = null;
        if (atText is not null)
        {
            if (DataFormat.TryParseInstant(atText, out var at))
            {
                _at = at;
            }
            else
            {
                _atError = "Write a time such as 2026-09-28T14:00:00Z.";
            }
        }

        _atValue = _at;
        _prefixChanges.Clear();
        if (workspace.Key is not null)
        {
            await ReloadAsync(token);
        }

        if (!token.IsCancellationRequested)
        {
            RestartFollow();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _following = false;
        _follows.Leave();
        _lifetime.Leave();
        GC.SuppressFinalize(this);
    }

    internal static string ChangeText(StateChangeKind kind) => kind switch
    {
        StateChangeKind.Delete => "Deleted",
        StateChangeKind.DeleteRange => "Range deleted",
        _ => "Set",
    };

    private static string RowKindText(HistoryRevisionRow row) => row.RenderMode switch
    {
        HistoryRowRenderMode.Delete => "Deleted",
        HistoryRowRenderMode.RangeTombstone => "Range deleted",
        HistoryRowRenderMode.CrdtMembers when row.IsSnapshot => "Full state",
        HistoryRowRenderMode.CrdtMembers => "CRDT change",
        HistoryRowRenderMode.LiveTail => row.Kind switch
        {
            HistoryRowKind.Delete => "Live delete",
            HistoryRowKind.RangeTombstone => "Live range delete",
            _ => "Live set",
        },
        HistoryRowRenderMode.MetadataOnly => ValueNotKeptKindText,
        _ => "Set",
    };

    private static string DiffClass(HistoryDiffLineKind kind) => kind switch
    {
        HistoryDiffLineKind.Added => "lt-data-diff__line lt-data-diff__line--added",
        HistoryDiffLineKind.Removed => "lt-data-diff__line lt-data-diff__line--removed",
        _ => "lt-data-diff__line",
    };

    private static string DiffPrefix(HistoryDiffLineKind kind) => kind switch
    {
        HistoryDiffLineKind.Added => "+ ",
        HistoryDiffLineKind.Removed => "- ",
        _ => "  ",
    };

    private bool IsInEffect(HistoryRevisionRow row)
    {
        if (_at is null || _timeline is null || row.IsLiveTail)
        {
            return false;
        }

        HistoryRevisionRow? newest = null;
        foreach (var candidate in _timeline.Rows)
        {
            if (!candidate.IsLiveTail && (newest is null || candidate.Hlc > newest.Hlc))
            {
                newest = candidate;
            }
        }

        return ReferenceEquals(row, newest);
    }

    private Task ReloadAsync() => ReloadAsync(_lifetime.Renew());

    private async Task ReloadAsync(CancellationToken token)
    {
        _durable.Clear();
        _liveRows.Clear();
        _tail = null;
        _continuation = null;
        _timeline = null;
        await LoadPageAsync(token);
    }

    private Task LoadOlderAsync() => LoadPageAsync();

    private Task LoadPageAsync() => LoadPageAsync(_lifetime.Token);

    private async Task LoadPageAsync(CancellationToken token)
    {
        if (Workspace is not { Key: { } key } workspace)
        {
            return;
        }

        if (_client is null)
        {
            _error = "This Explorer has no state API to read history through.";
            return;
        }

        _loading = true;
        _error = null;
        var firstPage = _continuation is null;
        try
        {
            var response = await _client.GetEntryHistoryAsync(
                new EntryHistoryRequest
                {
                    TreeId = workspace.Tree.StateId,
                    Key = key,
                    ToHlc = _at is { } at ? new HybridLogicalClock { WallClockTicks = at.UtcTicks, Counter = int.MaxValue } : null,
                    Limit = PageSize,
                    ContinuationToken = _continuation,
                    ValuePreviewBudget = HistoryReader.HistoryPreviewBudget,
                    Reverse = true,
                },
                token);
            if (token.IsCancellationRequested)
            {
                return;
            }

            _tail ??= new HistoryLiveTail(key);
            foreach (var record in response.Revisions)
            {
                _durable.Add(DataValueEnvelope.Revision(record));
                _tail.MarkSeen(record.Hlc);
            }

            var loadedClocks = response.Revisions.Select(record => record.Hlc).ToHashSet();
            _liveRows.RemoveAll(row => loadedClocks.Contains(row.Hlc));
            _status = response.Status;
            _bound = response.Bound;
            _earliest = response.EarliestAvailable;
            if (firstPage)
            {
                // Only the first page runs the view's catch-up barrier; an older page says nothing about lag.
                _catchingUp = response.ViewCatchingUp;
            }

            _continuation = string.IsNullOrEmpty(response.ContinuationToken) ? null : response.ContinuationToken;
            Build();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            if (!token.IsCancellationRequested)
            {
                _error = DataErrors.Describe(exception, "read this key's history");
            }
        }
        finally
        {
            if (!token.IsCancellationRequested)
            {
                _loading = false;
            }
        }
    }

    private void Build()
    {
        if (Workspace is not { Key: { } key } workspace)
        {
            return;
        }

        // WAL partitions and replicated writes can deliver live clocks out of order.
        // Merge by revision time so delayed changes stay in their chronological place.
        var chronological = new List<HistoryRevisionRow>(_durable.Count + _liveRows.Count);
        chronological.AddRange(_durable);
        chronological.AddRange(_liveRows);
        chronological.Sort(static (left, right) => left.Hlc.CompareTo(right.Hlc));
        _timeline = HistoryTimeline.Build(
            workspace.Tree.StateId,
            key,
            _status,
            chronological,
            _bound,
            _earliest,
            _continuation,
            _newestFirst);
    }

    private void SetNewestFirst(bool newestFirst)
    {
        _newestFirst = newestFirst;
        Build();
    }

    private void SetAt(DateTimeOffset? value)
    {
        _atValue = value;
        _atError = null;
    }

    private async Task ApplyAt()
    {
        if (Workspace is not { } workspace)
        {
            return;
        }

        _atError = null;
        if (_atField is not null && !await _atField.ConfirmAsync())
        {
            return;
        }

        if (_atValue is not { } at)
        {
            ClearAt();
            return;
        }

        workspace.NavigateTo(workspace.With(ExplorerAddress.AtQuery, DataFormat.Instant(at)));
    }

    private void ClearAt() => Workspace?.NavigateTo(Workspace.With(ExplorerAddress.AtQuery, null));

    private void ShowKey()
    {
        if (Workspace is { } workspace && !string.IsNullOrEmpty(_keyInput))
        {
            workspace.NavigateTo(workspace.With(ExplorerAddress.KeyQuery, _keyInput));
        }
    }

    private void SetLive(bool live)
    {
        _live = live;
        _liveNote = null;
        _liveRestartable = false;
        RestartFollow();
    }

    private void RestartLive() => SetLive(true);

    private void StopFollow()
    {
        _following = false;
        _follows.Renew();
    }

    private void RestartFollow()
    {
        StopFollow();
        if (_lifetime.IsLeft || _client is null || !_followOffered || !_live || _at is not null || Workspace is not { } workspace)
        {
            return;
        }

        StateObserveRequest request;
        if (workspace.Key is { } key)
        {
            request = new StateObserveRequest { TreeId = workspace.Tree.StateId, StartInclusive = key, EndExclusive = key + '\0' };
        }
        else if (workspace.Prefix is { Length: > 0 } prefix)
        {
            request = new StateObserveRequest
            {
                TreeId = workspace.Tree.StateId,
                StartInclusive = prefix,
                EndExclusive = DataTreeNames.PrefixUpperBound(prefix),
            };
        }
        else
        {
            return;
        }

        _following = true;
        _ = FollowAsync(_client, request, workspace.Key, _follows.Token);
    }

    private async Task FollowAsync(ILatticeStateClient client, StateObserveRequest request, string? key, CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var change in client.ObserveChangesAsync(request, cancellationToken))
            {
                await InvokeAsync(() =>
                {
                    if (cancellationToken.IsCancellationRequested)
                    {
                        return;
                    }

                    if (key is null)
                    {
                        var index = _prefixChanges.FindIndex(existing => existing.Hlc < change.Hlc);
                        _prefixChanges.Insert(index < 0 ? _prefixChanges.Count : index, change);
                        if (_prefixChanges.Count > PrefixChangeLimit)
                        {
                            _prefixChanges.RemoveAt(_prefixChanges.Count - 1);
                        }
                    }
                    else if (_tail is not null && _tail.TryAccept(change, out var row) && row is not null)
                    {
                        _liveRows.Add(row);
                        Build();
                    }

                    StateHasChanged();
                });
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            await InvokeAsync(() =>
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                _following = false;
                if (DataErrors.IsNotOffered(exception))
                {
                    _followOffered = false;
                    _liveNote = "Live updates are not available on this cluster.";
                }
                else
                {
                    _liveNote = DataErrors.IsCursorExpired(exception, resuming: false)
                        ? "Live updates stopped because the change feed moved past this position."
                        : DataErrors.Describe(exception, "follow changes to this key");
                    _liveRestartable = true;
                }

                StateHasChanged();
            });
        }
    }
}
