using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Explorer.Core.Tenancy;
using Orleans.Lattice.Explorer.UI.Navigation;
using Orleans.Lattice.Explorer.UI.Transport;
using Orleans.Lattice.Schema;

namespace Orleans.Lattice.Explorer.UI.Areas.Schema;

/// <summary>
/// Which trees are under schema, and how: every logical tree's enforcement policy
/// and version config, read through <see cref="ILatticeSchemaControl"/>, plus the
/// schema declarations of installed apps. Read once per circuit and remembered
/// briefly.
/// </summary>
/// <remarks>
/// The facade answers per tree, so a listing asks each tree. It asks a bounded
/// number of trees (<see cref="MaximumInspected"/>) at a bounded concurrency
/// (<see cref="Concurrency"/>) and says so when a cluster holds more; any tree is
/// still reachable by its address. Everything remembered is keyed on the caller
/// (<see cref="SchemaFacades.Caller"/>: the sign-in, the endpoint and the asserted
/// tenant), so a new caller or a tenant switch reads again rather than listing one
/// caller's trees for another.
/// </remarks>
internal sealed class SchemaDirectory
{
    /// <summary>How long a read listing is reused.</summary>
    public static readonly TimeSpan Freshness = TimeSpan.FromSeconds(30);

    /// <summary>The most trees one listing asks about.</summary>
    public const int MaximumInspected = 500;

    /// <summary>How many trees are asked about at once.</summary>
    public const int Concurrency = 8;

    /// <summary>
    /// How many listing-so-far snapshots, beyond the first few, one listing publishes
    /// as its rows are read, so publishing stays linear in the trees inspected.
    /// </summary>
    public const int ProgressSteps = 16;

    /// <summary>
    /// The longest one call for one tree's row (its grants probe, policy read or version
    /// read) is waited for; a call that does not answer in time fails that row closed.
    /// </summary>
    public static readonly TimeSpan RowReadTimeout = TimeSpan.FromSeconds(15);

    private readonly SchemaFacades _facades;
    private readonly SchemaTreeCatalog _catalog;
    private readonly TimeProvider _time;
    private readonly SchemaAccess _access;
    private SchemaDirectoryRead? _read;
    private ShellCallerKey _readCaller;
    private IReadOnlyDictionary<string, SchemaAppDeclaration>? _declarations;
    private ShellCallerKey _declarationsCaller;

    /// <summary>Creates the directory over the circuit's facades and tree catalogue.</summary>
    /// <param name="facades">The area's facades.</param>
    /// <param name="catalog">The circuit's tree catalogue.</param>
    /// <param name="time">The clock freshness is measured on.</param>
    /// <param name="access">The per-tree installed support and grants.</param>
    public SchemaDirectory(SchemaFacades facades, SchemaTreeCatalog catalog, TimeProvider time, SchemaAccess access)
    {
        ArgumentNullException.ThrowIfNull(facades);
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(time);
        ArgumentNullException.ThrowIfNull(access);
        _facades = facades;
        _catalog = catalog;
        _time = time;
        _access = access;
    }

    /// <summary>
    /// The last listing read for the caller now, or <see langword="null"/> before the
    /// first; a listing read for another caller is never returned.
    /// </summary>
    public SchemaDirectoryRead? Last => _readCaller == _facades.Caller ? _read : null;

    /// <summary>Lists the trees and their schema state.</summary>
    /// <param name="refresh">Read again even when the remembered listing is fresh.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <param name="progress">
    /// Told, as trees' rows are read, the listing so far (its
    /// <see cref="SchemaDirectoryRead.Pending"/> above zero), so one slow tree does not
    /// hide every other. It is called a bounded number of times rather than once per
    /// row: as the rows read so far double, at most <see cref="ProgressSteps"/> times
    /// more across the listing, and after each row once only the reads in flight remain.
    /// Called in order, under a lock, so it must not block. A remembered listing is
    /// returned without calling it.
    /// </param>
    /// <returns>The listing.</returns>
    /// <exception cref="InvalidOperationException">No cluster connection is configured.</exception>
    /// <exception cref="NotSupportedException">The head serves no schema administration.</exception>
    public async Task<SchemaDirectoryRead> GetAsync(bool refresh, CancellationToken cancellationToken, Action<SchemaDirectoryRead>? progress = null)
    {
        var caller = _facades.Caller;
        if (!refresh
            && _read is { } remembered
            && _readCaller == caller
            && _time.GetUtcNow() - remembered.ReadAt < Freshness)
        {
            return remembered;
        }

        var schema = _facades.RequireSchema();

        // The directory is tenant-scoped: the default tenant is handed every
        // tenant's trees, so it lists only its own, as the Data area does.
        var listing = _facades.ListingTenant;
        IReadOnlyList<string> trees = (await _catalog.GetAsync(refresh, cancellationToken).ConfigureAwait(false))
            .Where(tree => ShellAssertedTenant.Lists(listing, tree))
            .Select(tree => ShellAssertedTenant.LocalName(listing, tree))
            .ToArray();
        // #6701: the apps' declarations are read beside the rows, not before them, and
        // each row is published as it is read, so a slow apps catalogue or one slow tree
        // delays only itself rather than holding the whole listing behind a skeleton.
        var declarationsRead = GetDeclarationsAsync(refresh, cancellationToken);
        var inspected = trees.Count > MaximumInspected ? trees.Take(MaximumInspected).ToArray() : trees;
        var truncated = inspected.Count < trees.Count || _catalog.Truncated;
        var rows = new SchemaTreeRow?[inspected.Count];
        var gate = new object();
        var read = 0;
        // #6713: each snapshot copies every row read so far, so publishing after every
        // row cost O(N^2) over a listing. A snapshot is published when the rows read
        // since the last one at least match the rows it already showed (capped at a
        // fixed fraction of the listing), and after every row once no more than the
        // in-flight reads remain, so the rows behind one held tree still appear. That is
        // at most about log2(N / ProgressSteps) + ProgressSteps + Concurrency snapshots,
        // and O(N) row copies over the listing.
        var stride = Math.Max(1, (inspected.Count + ProgressSteps - 1) / ProgressSteps);
        var publishAt = 1;

        await Parallel.ForEachAsync(
            Enumerable.Range(0, inspected.Count),
            new ParallelOptions { MaxDegreeOfParallelism = Concurrency, CancellationToken = cancellationToken },
            async (index, token) =>
            {
                var row = await ReadRowAsync(schema, inspected[index], declaration: null, token).ConfigureAwait(false);
                lock (gate)
                {
                    rows[index] = row;
                    read++;
                    var pending = rows.Length - read;
                    if (progress is not null && pending > 0 && (read >= publishAt || pending <= Concurrency))
                    {
                        publishAt = read + Math.Clamp(read, 1, stride);
                        progress(Snapshot(rows, Declarations(declarationsRead), trees.Count, truncated, pending));
                    }
                }
            })
            .ConfigureAwait(false);

        var declarations = await declarationsRead.ConfigureAwait(false);
        var result = Snapshot(rows, declarations, trees.Count, truncated, pending: 0);
        // A listing holding a row that failed is not remembered: the next look reads it
        // again rather than offering nothing for that tree until the listing goes stale.
        var failed = result.Rows.Any(row => row.PolicyState == SchemaReadState.Failed || row.VersionState == SchemaReadState.Failed);
        if (_facades.Caller == caller && !failed)
        {
            _read = result;
            _readCaller = caller;
        }

        return result;
    }

    private static IReadOnlyDictionary<string, SchemaAppDeclaration>? Declarations(Task<IReadOnlyDictionary<string, SchemaAppDeclaration>> read) =>
        read.IsCompletedSuccessfully ? read.Result : null;

    private SchemaDirectoryRead Snapshot(
        SchemaTreeRow?[] rows,
        IReadOnlyDictionary<string, SchemaAppDeclaration>? declarations,
        int treeCount,
        bool truncated,
        int pending)
    {
        var listed = new List<SchemaTreeRow>(rows.Length);
        foreach (var row in rows)
        {
            if (row is null)
            {
                continue;
            }

            listed.Add(declarations is not null && declarations.TryGetValue(row.TreeId, out var declaration)
                ? row with { Declaration = declaration }
                : row);
        }

        return new SchemaDirectoryRead(listed, treeCount, truncated, _time.GetUtcNow()) { Pending = pending };
    }

    /// <summary>Reads one tree's schema state afresh, and updates the remembered listing with it.</summary>
    /// <param name="treeId">The logical tree id.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The tree's row.</returns>
    /// <exception cref="NotSupportedException">The head serves no schema administration.</exception>
    public async Task<SchemaTreeRow> ReadTreeAsync(string treeId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        var caller = _facades.Caller;
        var schema = _facades.RequireSchema();
        var declarations = await GetDeclarationsAsync(refresh: false, cancellationToken).ConfigureAwait(false);
        declarations.TryGetValue(treeId, out var declaration);
        var row = await ReadRowAsync(schema, treeId, declaration, cancellationToken).ConfigureAwait(false);
        if (_facades.Caller != caller)
        {
            throw new OperationCanceledException("The schema caller changed while reading the tree.");
        }

        if (_read is { } read && _readCaller == caller)
        {
            _read = read.Replace(row);
        }

        return row;
    }

    /// <summary>
    /// Whether <paramref name="treeId"/> is a tree: listed in the catalogue already
    /// remembered, otherwise registered according to the tree administration facade's
    /// point read, and only when no facade answers, listed in a catalogue read afresh.
    /// </summary>
    /// <remarks>
    /// #6798: the catalogue is a full scan of the registry singleton, which serves
    /// enumerations one at a time, so asking it on every tree page queued the page
    /// behind every other enumeration in the estate. The facade's existence check is a
    /// point read the registry interleaves, so it answers even while a scan runs.
    /// </remarks>
    /// <param name="treeId">The logical tree id.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns><see langword="true"/> when the tree exists.</returns>
    /// <exception cref="InvalidOperationException">No cluster connection is configured.</exception>
    public async Task<bool> ExistsAsync(string treeId, CancellationToken cancellationToken)
    {
        // The directory is tenant-scoped, so a tree it does not list does not exist
        // here: the default tenant is handed every tenant's trees, and another
        // tenant's tree must answer not found rather than be read.
        // A tenant's own tree is named by its tenant-local name, which the cluster
        // reads as that tenant's tree; its catalogue entry is the qualified id.
        if (ShellAssertedTenant.ReportedId(_facades.ListingTenant, treeId) is not { } stateId)
        {
            return false;
        }

        if (_facades.Session is not { IsConfigured: true })
        {
            throw new InvalidOperationException(SchemaTreeCatalog.NotConnected);
        }

        if (_catalog.TryGetRemembered(out var remembered) && Contains(remembered, stateId))
        {
            return true;
        }

        // #6412, #6798: the registry has the final word, by point read. A fault there is
        // not an answer: it surfaces as a retryable error rather than a permanent not found.
        if (_facades.TreeAdmin is { } admin)
        {
            try
            {
                var answer = await admin.CheckTreeExistsAsync(treeId, cancellationToken).ConfigureAwait(false);
                return answer.Exists;
            }
            catch (Exception exception) when (exception is KeyNotFoundException or NotSupportedException or LatticeAuthorizationDeniedException)
            {
                // No registry answer for this caller: the catalogue decides.
            }
        }

        var trees = await _catalog.GetAsync(refresh: false, cancellationToken).ConfigureAwait(false);
        if (Contains(trees, stateId))
        {
            return true;
        }

        // A tree created since the last read: read the catalogue once more before saying no.
        trees = await _catalog.GetAsync(refresh: true, cancellationToken).ConfigureAwait(false);
        return Contains(trees, stateId);
    }

    /// <summary>Forgets the remembered listing and catalogue, so the next read goes to the cluster.</summary>
    public void Invalidate()
    {
        _read = null;
        _declarations = null;
        _catalog.Invalidate();
    }

    private static bool Contains(IReadOnlyList<string> trees, string treeId)
    {
        for (var i = 0; i < trees.Count; i++)
        {
            if (string.Equals(trees[i], treeId, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private async Task<SchemaTreeRow> ReadRowAsync(
        ILatticeSchemaControl schema,
        string treeId,
        SchemaAppDeclaration? declaration,
        CancellationToken cancellationToken)
    {
        // #6480: every call a row makes is bounded, so a tree whose grains do not answer
        // (a silo still replaying after a restart) yields a failed row that offers nothing,
        // rather than holding the whole listing - and the scan picker - open indefinitely.
        var probe = await TimeBoxed.RunAsync(
            token => new ValueTask<SchemaGrants>(_access.GetGrantsAsync(treeId, refresh: false, token)),
            RowReadTimeout,
            _time,
            cancellationToken).ConfigureAwait(false);
        if (probe.Outcome != TimeBoxed.Outcome.Completed || probe.Value is not { } grants)
        {
            return new SchemaTreeRow(treeId, null, SchemaReadState.Failed, null, SchemaReadState.Failed, declaration);
        }

        LatticeSchemaPolicy? policy = null;
        var policyState = !grants.SupportsEnforcement ? SchemaReadState.Unavailable
            : !grants.ViewPolicy ? SchemaReadState.Denied : SchemaReadState.Read;
        if (policyState == SchemaReadState.Read)
        {
            var read = await TimeBoxed.RunAsync(
                token => new ValueTask<LatticeSchemaPolicy?>(schema.GetPolicyAsync(treeId, token)),
                RowReadTimeout,
                _time,
                cancellationToken).ConfigureAwait(false);
            (policy, policyState) = read.Outcome switch
            {
                TimeBoxed.Outcome.Completed => (read.Value, SchemaReadState.Read),
                TimeBoxed.Outcome.Faulted => (null, Classify(read.Error!)),
                _ => (null, SchemaReadState.Failed),
            };
        }

        LatticeSchemaVersionConfig? version = null;
        var versionState = !grants.SupportsVersioning ? SchemaReadState.Unavailable
            : !grants.ViewVersion ? SchemaReadState.Denied : SchemaReadState.Read;
        if (versionState == SchemaReadState.Read)
        {
            var read = await TimeBoxed.RunAsync(
                token => new ValueTask<LatticeSchemaVersionConfig?>(schema.GetVersionConfigAsync(treeId, token)),
                RowReadTimeout,
                _time,
                cancellationToken).ConfigureAwait(false);
            (version, versionState) = read.Outcome switch
            {
                TimeBoxed.Outcome.Completed => (SchemaVersioning.Effective(read.Value), SchemaReadState.Read),
                TimeBoxed.Outcome.Faulted => (null, Classify(read.Error!)),
                _ => (null, SchemaReadState.Failed),
            };
        }

        return new SchemaTreeRow(treeId, policy, policyState, version, versionState, declaration)
        {
            CanScanCompliance = grants.ScanCompliance,
        };
    }

    private static SchemaReadState Classify(Exception exception) => exception switch
    {
        LatticeAuthorizationDeniedException => SchemaReadState.Denied,
        InvalidOperationException or NotSupportedException => SchemaReadState.Unavailable,
        _ => SchemaReadState.Failed,
    };

    private async Task<IReadOnlyDictionary<string, SchemaAppDeclaration>> GetDeclarationsAsync(bool refresh, CancellationToken cancellationToken)
    {
        var caller = _facades.Caller;
        if (!refresh && _declarations is { } remembered && _declarationsCaller == caller)
        {
            return remembered;
        }

        var declarations = new Dictionary<string, SchemaAppDeclaration>(StringComparer.Ordinal);
        if (_facades.Apps is { } apps)
        {
            try
            {
                var catalog = await apps.ListAsync(cancellationToken).ConfigureAwait(false);
                foreach (var app in catalog.Apps)
                {
                    var descriptor = await apps.DescribeAsync(app.Slug, app.Version, cancellationToken).ConfigureAwait(false);
                    if (descriptor is null)
                    {
                        continue;
                    }

                    foreach (var declared in descriptor.Schema)
                    {
                        if (string.IsNullOrEmpty(declared.Tree))
                        {
                            continue;
                        }

                        var treeId = SchemaAppDeclaration.TreeIdFor(app.Slug, declared.Tree);
                        declarations[treeId] = new SchemaAppDeclaration(
                            app.Slug,
                            app.Version,
                            treeId,
                            declared.Family,
                            declared.Version,
                            declared.StrictIngest);
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception)
            {
                // The declaring app is a courtesy beside the tree's own schema state;
                // a caller who may not read the apps catalogue simply sees none.
            }
        }

        if (_facades.Caller == caller)
        {
            _declarations = declarations;
            _declarationsCaller = caller;
        }

        return declarations;
    }
}
