using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.Api.State;

/// <summary>
/// Default <see cref="ILatticeStateObserver"/> implementation. Tails the
/// requested tree's durable per-partition write-ahead log by sequence cursor,
/// maps each observable <see cref="WalRecord"/> onto a
/// <see cref="StateChangeNotification"/>, and yields the merged stream live
/// until the caller cancels. Registered as a silo singleton by
/// <c>AddLatticeStateApi</c>.
/// </summary>
/// <remarks>
/// Tailing the durable WAL by cursor (rather than buffering in memory) is what
/// gives the binding its back-pressure guarantee: there is no per-subscription
/// buffer to overflow and a foreground writer is never blocked by an observer.
/// A consumer that falls behind the WAL retention window observes an explicit
/// <see cref="LatticeStateCursorExpiredException"/> on resume rather than a
/// silent gap.
/// <para>
/// The caller-supplied tree id is composed through <see cref="ITenantContextResolver"/>
/// once, at the entry point, exactly as every verb on the sibling read facade
/// composes its own - the change feed reads the write-ahead log directly, so if it
/// resolved the raw wire value it would tail a different tree from the one the
/// read verbs bind the same name to. The effective id drives the classification
/// check, the registry lookups, the per-tree options lookup, the visibility
/// decision and the grain dial alike; the caller's own bare name is what the
/// emitted notifications echo back, so the composition never leaks onto the wire.
/// </para>
/// </remarks>
internal sealed class LatticeStateObserver(
    IGrainFactory grainFactory,
    IOptionsMonitor<LatticeOptions> options,
    IOptions<LatticeApiStateOptions> apiOptions,
    IServiceProvider services,
    ITenantContextResolver tenantResolver) : ILatticeStateObserver
{
    private const string TokenVersion = "1";

    private readonly IGrainFactory _grainFactory = grainFactory
        ?? throw new ArgumentNullException(nameof(grainFactory));

    private readonly ITenantContextResolver _tenantResolver = tenantResolver
        ?? throw new ArgumentNullException(nameof(tenantResolver));

    private readonly IOptionsMonitor<LatticeOptions> _options = options
        ?? throw new ArgumentNullException(nameof(options));

    private readonly LatticeApiStateOptions _apiOptions = (apiOptions
        ?? throw new ArgumentNullException(nameof(apiOptions))).Value;

    private readonly LatticeStateVisibilityFilter _visibility =
        new(services, (apiOptions ?? throw new ArgumentNullException(nameof(apiOptions))).Value);

    /// <inheritdoc />
    public async IAsyncEnumerable<StateChangeNotification> ObserveAsync(
        StateObserveRequest request,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrEmpty(request.TreeId);

        // Compose the caller-supplied, tenant-local name into the effective tree id before
        // anything else looks at it. This is the same single composition seam every verb on
        // the read facade passes through, and the change feed needs it for the same reason
        // and one more: it tails the write-ahead log directly, so there is no downstream
        // gate to compensate. Without it a confined tenant naming "orders" tailed the
        // GLOBAL "orders" tree instead of its own "t/{tenant}/orders", the seam's
        // fail-closed denial for an unattributable caller could never fire, and the
        // namespace-escape refusal that is the only guard on the deliberately-readable
        // "sys-" add-on trees was never consulted. With tenancy off the core no-op resolver
        // returns the bare name unchanged, synchronously, so the warm path is unaffected.
        var effectiveTreeId = await _tenantResolver
            .ResolveEffectiveTreeIdAsync(request.TreeId, cancellationToken)
            .ConfigureAwait(false);

        // Match the read facade's visibility boundary: silo-internal system
        // trees (the "_lattice_*" prefix) are hidden from every public read
        // surface - GetEntry / ScanEntries / GetTreeStructure / GetEntryHistory
        // all refuse them. The change feed must refuse them too; otherwise an
        // authorised caller could subscribe to an internal tree's write-ahead
        // log and observe its keys, change kinds, and HLC timestamps - the same
        // internal structure the rest of the surface deliberately hides.
        // Materialised-view ("view-*") trees stay observable, mirroring the
        // reads, which admit them read-only.
        if (IsSystemTree(effectiveTreeId))
        {
            throw new KeyNotFoundException($"Tree '{request.TreeId}' was not found.");
        }

        var tree = _grainFactory.GetGrain<ILattice>(effectiveTreeId);
        if (!await tree.TreeExistsAsync(cancellationToken).ConfigureAwait(false))
        {
            throw new KeyNotFoundException($"Tree '{request.TreeId}' was not found.");
        }

        var registry = _grainFactory.GetLatticeRegistry();
        // One registry read serves both the alias resolution and the partition
        // count: ResolveAsync is exactly GetEntryAsync(id)?.PhysicalTreeId ?? id.
        var entry = await registry.GetEntryAsync(effectiveTreeId).ConfigureAwait(false);
        var physicalTreeId = entry?.PhysicalTreeId ?? effectiveTreeId;
        var partitions = Math.Max(1, entry?.WalPartitions ?? _options.Get(effectiveTreeId).WalPartitions);

        // Auth-backed visibility. The change feed tails the write-ahead log
        // directly rather than flowing through the gated ILattice surface, so it
        // is the sole point that must honour the data-plane read policy for the
        // live stream. When a real access gate is registered (and the host did
        // not opt out) resolve the caller subject and decide current tree access:
        //   * an anonymous or unauthorized subject is denied outright and, like
        //     every other read surface, reported as not-found;
        //   * a whole-tree grant streams every change (null filter);
        //   * a partial (prefix) grant carries a per-key predicate applied to each
        //     emitted change so a partially-authorized subscriber only observes
        //     keys it may read.
        // A range-delete notification cannot be safely narrowed to an authorized
        // subset, so a partially-authorized subject never observes one.
        //
        // A materialised-view ("view-*") subscription is decided against the
        // view's SOURCE tree, exactly as the read facade decides one
        // (LatticeStateQuery.IsTreeReadHiddenAsync / ResolveViewKeyFilterAsync).
        // The view id is a caller-supplied name for someone else's data: a grant
        // on "view-orders" says nothing about who may read "orders", so deciding
        // the subscription against the view id asks a question whose answer cannot
        // protect the source. Because the feed reads the WAL directly there is no
        // downstream gate to compensate, so authorizing the view id alone let a
        // subject holding only a view grant - or a Tree:* grant, which reaches a
        // view because "view-" is not a reserved prefix - stream every key, change
        // kind and HLC timestamp of a source tree it may not read, and bypassed an
        // explicit Deny on that source, which was never evaluated. Resolving the
        // source also yields the source's key filter. Partial grants require a
        // known key-preserving projection; filtering transformed output keys
        // would not protect their source keys. Unknown provenance fails closed.
        await ResolveReadFilterAsync(effectiveTreeId, request.TreeId, cancellationToken).ConfigureAwait(false);

        var cursor = await SeedCursorAsync(physicalTreeId, partitions, request.ContinuationToken, cancellationToken)
            .ConfigureAwait(false);

        var pageSize = Math.Max(1, _apiOptions.ChangeObservationPageSize);
        var pollInterval = EffectivePollInterval(_apiOptions.ChangeObservationPollInterval);

        while (!cancellationToken.IsCancellationRequested)
        {
            var anyFullPage = false;

            for (var partition = 0; partition < partitions; partition++)
            {
                cancellationToken.ThrowIfCancellationRequested();

                var grain = _grainFactory.GetGrain<IWalShardGrain>($"{physicalTreeId}/{partition}");
                var page = await grain.ReadAsync(cursor[partition], pageSize, cancellationToken).ConfigureAwait(false);
                var keyFilter = await ResolveReadFilterAsync(
                    effectiveTreeId, request.TreeId, cancellationToken).ConfigureAwait(false);
                var pageEntries = page.Entries;
                if (pageEntries.Count == 0)
                {
                    continue;
                }

                for (var i = 0; i < pageEntries.Count; i++)
                {
                    // A yield suspends even within a buffered page; never reuse
                    // a verdict from before the consumer last resumed the feed.
                    if (i > 0)
                    {
                        keyFilter = await ResolveReadFilterAsync(
                            effectiveTreeId, request.TreeId, cancellationToken).ConfigureAwait(false);
                    }

                    var sequenced = pageEntries[i];
                    // Advance the per-partition cursor past every entry read
                    // (emitted or filtered) so filtered entries are never
                    // re-read; the cursor map is the resume position.
                    cursor[partition] = sequenced.Sequence + 1;

                    if (!TryProject(request, sequenced.Entry, out var kind))
                    {
                        continue;
                    }

                    // Prune the change to what the caller may observe. A range
                    // delete cannot be narrowed to an authorized key subset, so a
                    // partially-authorized subscriber (non-null filter) never sees
                    // one; point changes are kept only when the key passes.
                    if (keyFilter is not null &&
                        (kind == StateChangeKind.DeleteRange || !keyFilter(sequenced.Entry.Key)))
                    {
                        continue;
                    }

                    yield return new StateChangeNotification
                    {
                        TreeId = request.TreeId,
                        Key = sequenced.Entry.Key,
                        EndExclusiveKey = kind == StateChangeKind.DeleteRange ? sequenced.Entry.EndExclusiveKey : null,
                        Kind = kind,
                        Hlc = sequenced.Entry.Timestamp,
                        Category = sequenced.Entry.Category,
                        Position = EncodeToken(cursor),
                    };
                }

                if (pageEntries.Count >= pageSize)
                {
                    anyFullPage = true;
                }
            }

            if (!anyFullPage)
            {
                await DelayAsync(pollInterval, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Tests whether <paramref name="treeId"/> names a silo-internal system tree
    /// (the reserved <see cref="LatticeConstants.SystemTreePrefix"/>). System
    /// trees are hidden from every public state-API surface, including the
    /// change feed.
    /// </summary>
    private static bool IsSystemTree(string treeId) =>
        treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal);

    private async ValueTask<Func<string, bool>?> ResolveReadFilterAsync(
        string effectiveTreeId,
        string requestedTreeId,
        CancellationToken cancellationToken)
    {
        var subject = await _visibility.ResolveSubjectAsync(cancellationToken).ConfigureAwait(false);
        if (subject is not { } resolved)
        {
            return null;
        }

        var (allowed, filter) = LatticeViewTrees.IsViewTree(effectiveTreeId)
            ? await LatticeStateViewSource.ResolveReadAccessAsync(
                services, _grainFactory, _visibility, effectiveTreeId, resolved, cancellationToken).ConfigureAwait(false)
            : await _visibility.ResolveTreeReadAccessAsync(
                effectiveTreeId, resolved, cancellationToken).ConfigureAwait(false);
        if (!allowed)
        {
            throw new KeyNotFoundException($"Tree '{requestedTreeId}' was not found.");
        }

        return filter;
    }

    private async Task<long[]> SeedCursorAsync(
        string physicalTreeId,
        int partitions,
        string? continuationToken,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(continuationToken))
        {
            // Fresh subscription: start from the live tail so only changes
            // committed after the subscription opens are delivered. The
            // partitions are independent shards, so their tails are read
            // concurrently: opening costs one WAL round trip, not one per
            // partition.
            var tails = new Task<long>[partitions];
            for (var p = 0; p < partitions; p++)
            {
                tails[p] = _grainFactory.GetGrain<IWalShardGrain>($"{physicalTreeId}/{p}")
                    .GetNextSequenceAsync(cancellationToken).AsTask();
            }

            return await Task.WhenAll(tails).ConfigureAwait(false);
        }

        var decoded = DecodeToken(continuationToken, partitions);
        var checks = new Task[partitions];
        for (var p = 0; p < partitions; p++)
        {
            checks[p] = EnsureResumableAsync(
                _grainFactory.GetGrain<IWalShardGrain>($"{physicalTreeId}/{p}"), decoded[p], cancellationToken);
        }

        await Task.WhenAll(checks).ConfigureAwait(false);
        return decoded;
    }

    /// <summary>
    /// Throws <see cref="LatticeStateCursorExpiredException"/> when
    /// <paramref name="resumeOffset"/> falls below the earliest sequence the
    /// partition still retains. Each partition answers from its persisted
    /// offsets in one call; partitions are checked concurrently.
    /// </summary>
    private static async Task EnsureResumableAsync(
        IWalShardGrain grain,
        long resumeOffset,
        CancellationToken cancellationToken)
    {
        var earliestRetained = await grain.GetResumeFloorAsync(cancellationToken).ConfigureAwait(false);

        // A resume offset below the earliest still-retained sequence means
        // the missed changes have been trimmed: surface an explicit expiry
        // rather than a silent gap.
        if (resumeOffset < earliestRetained)
        {
            throw new LatticeStateCursorExpiredException();
        }
    }

    private bool TryProject(StateObserveRequest request, WalRecord entry, out StateChangeKind kind)
    {
        kind = default;

        switch (entry.Op)
        {
            case MutationKind.Set:
                kind = StateChangeKind.Set;
                break;
            case MutationKind.Delete:
                kind = StateChangeKind.Delete;
                break;
            case MutationKind.DeleteRange:
                kind = StateChangeKind.DeleteRange;
                break;
            default:
                // Saga-terminal (TxCommit/TxAbort) and tombstone-reap records
                // are not observable state changes.
                return false;
        }

        if (entry.Category == MutationCategory.Maintenance && !request.IncludeMaintenance)
        {
            return false;
        }

        return kind == StateChangeKind.DeleteRange
            ? RangeOverlaps(entry.Key, entry.EndExclusiveKey, request.StartInclusive, request.EndExclusive)
            : KeyInRange(entry.Key, request.StartInclusive, request.EndExclusive);
    }

    private static bool KeyInRange(string key, string? startInclusive, string? endExclusive)
    {
        if (startInclusive is not null && string.CompareOrdinal(key, startInclusive) < 0)
        {
            return false;
        }

        if (endExclusive is not null && string.CompareOrdinal(key, endExclusive) >= 0)
        {
            return false;
        }

        return true;
    }

    private static bool RangeOverlaps(string rangeStart, string? rangeEnd, string? filterStart, string? filterEnd)
    {
        // Two half-open ranges [rangeStart, rangeEnd) and [filterStart, filterEnd)
        // overlap iff rangeStart < filterEnd && filterStart < rangeEnd, with
        // null bounds treated as -inf / +inf.
        if (filterEnd is not null && string.CompareOrdinal(rangeStart, filterEnd) >= 0)
        {
            return false;
        }

        if (filterStart is not null && rangeEnd is not null && string.CompareOrdinal(filterStart, rangeEnd) >= 0)
        {
            return false;
        }

        return true;
    }

    private static string EncodeToken(long[] cursor)
    {
        // Hot path: runs per emitted notification on a live stream. Build the
        // "<version>|<c0>|<c1>|..." payload straight into a stack (or pooled)
        // byte buffer and Base64 the span, so the only allocation is the
        // returned token string itself - no StringBuilder, intermediate string,
        // or separate ASCII byte[] per notification.
        // Each partition contributes '|' plus at most 20 digits for a long.
        var maxLength = TokenVersion.Length + (cursor.Length * 21);
        byte[]? rented = maxLength > 256 ? ArrayPool<byte>.Shared.Rent(maxLength) : null;
        Span<byte> buffer = rented ?? stackalloc byte[256];
        try
        {
            var written = Encoding.ASCII.GetBytes(TokenVersion, buffer);
            for (var p = 0; p < cursor.Length; p++)
            {
                buffer[written++] = (byte)'|';
                cursor[p].TryFormat(buffer[written..], out var digits);
                written += digits;
            }

            return Convert.ToBase64String(buffer[..written]);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    private static long[] DecodeToken(string token, int partitions)
    {
        string decoded;
        try
        {
            decoded = Encoding.ASCII.GetString(Convert.FromBase64String(token));
        }
        catch (FormatException ex)
        {
            throw new ArgumentException("The change-observation continuation token is malformed.", nameof(token), ex);
        }

        var parts = decoded.Split('|');
        if (parts.Length != partitions + 1 || parts[0] != TokenVersion)
        {
            // A token whose partition count no longer matches the tree's WAL
            // topology cannot be resumed gap-free.
            throw new LatticeStateCursorExpiredException(
                "The change-observation continuation token does not match the tree's current WAL topology. "
                + "Restart the subscription from the live tail.");
        }

        var cursor = new long[partitions];
        for (var p = 0; p < partitions; p++)
        {
            if (!long.TryParse(parts[p + 1], out var value) || value < 0)
            {
                throw new ArgumentException("The change-observation continuation token is malformed.", nameof(token));
            }

            cursor[p] = value;
        }

        return cursor;
    }

    /// <summary>The longest delay a timer accepts (<c>uint.MaxValue - 1</c> milliseconds, about 49.7 days).</summary>
    internal static readonly TimeSpan MaxPollInterval = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    /// <summary>
    /// Resolves the idle poll interval: a non-positive value takes the 250 ms default, and one
    /// beyond <see cref="MaxPollInterval"/> is clamped so an idle subscription waits instead of throwing.
    /// </summary>
    /// <param name="configured">The configured interval.</param>
    /// <returns>The interval to wait between idle polls.</returns>
    internal static TimeSpan EffectivePollInterval(TimeSpan configured) =>
        configured <= TimeSpan.Zero ? TimeSpan.FromMilliseconds(250)
        : configured > MaxPollInterval ? MaxPollInterval
        : configured;

    private static async Task DelayAsync(TimeSpan interval, CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(interval, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Cancellation tears the subscription down cleanly.
        }
    }
}
