namespace Orleans.Lattice.BPlusTree.Grains;

using System.ComponentModel;

/// <summary>
/// Internal-only grain interface that mirrors the narrow subset of
/// <see cref="ILattice"/> operations the library itself needs to perform
/// against reserved system trees (names starting with
/// <see cref="LatticeConstants.SystemTreePrefix"/>, including the
/// registry tree <see cref="LatticeConstants.RegistryTreeId"/> and replication
/// dead-letter queue trees under <see cref="LatticeConstants.WalTreePrefix"/>).
/// <para>
/// <see cref="Orleans.Lattice.BPlusTree.Grains.LatticeGrain"/> implements both <see cref="ILattice"/>
/// (public, guarded) and this interface (internal, unguarded) against the
/// same activation: the public surface rejects any call whose primary
/// key starts with <see cref="LatticeConstants.SystemTreePrefix"/> with
/// <see cref="InvalidOperationException"/>, while internal callers that
/// legitimately bootstrap system trees resolve
/// <c>grainFactory.GetGrain&lt;ISystemLattice&gt;(...)</c> and bypass the
/// guard. Because this interface is <see langword="internal"/>, user
/// code in other assemblies cannot call
/// <c>grainFactory.GetGrain&lt;ISystemLattice&gt;</c> &#8212; the type is
/// not visible &#8212; which is what makes the public guard genuinely
/// unbypassable for external callers.
/// </para>
/// </summary>
[Alias(TypeAliases.ISystemLattice)]
[EditorBrowsable(EditorBrowsableState.Never)]
internal interface ISystemLattice : IGrainWithStringKey
{
    /// <summary>Gets the value associated with <paramref name="key"/>, or <c>null</c> if not found.</summary>
    Task<byte[]?> GetAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>Sets <paramref name="key"/> to <paramref name="value"/>.</summary>
    Task SetAsync(string key, byte[] value, CancellationToken cancellationToken = default);

    /// <summary>Deletes <paramref name="key"/>. Returns <c>true</c> if a live entry was tombstoned.</summary>
    Task<bool> DeleteAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>Returns <c>true</c> if <paramref name="key"/> exists and is not tombstoned.</summary>
    Task<bool> ExistsAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>
    /// Streams keys in sorted order, optionally bounded by
    /// <paramref name="startInclusive"/> / <paramref name="endExclusive"/>.
    /// </summary>
    /// <remarks>
    /// Raw stream. It surfaces <c>EnumerationAbortedException</c> when the remote
    /// enumerator is reclaimed mid-scan. Four causes are environmental and rare
    /// (silo failover, cold start, idle expiry, scale-down); the fifth is not.
    /// <c>LatticeGrain</c>, which serves this interface, is
    /// <c>[StatelessWorker]</c>, and Orleans routes each <c>MoveNext</c> to a
    /// worker independently of the one holding the enumerator state, so a scan
    /// can abort purely because a sibling worker answered. That cause is
    /// <b>load-proportional, not environmental</b> - it tracks concurrency on the
    /// tree rather than scan duration or cluster health. Prefer
    /// <c>SystemLatticeScanExtensions.ScanKeysAsync</c>.
    /// </remarks>
    IAsyncEnumerable<string> KeysAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Streams key/value entries in sorted key order, optionally bounded by
    /// <paramref name="startInclusive"/> / <paramref name="endExclusive"/>.
    /// </summary>
    /// <remarks>
    /// Raw stream: see <see cref="KeysAsync"/> for the aborts it surfaces.
    /// Prefer <c>SystemLatticeScanExtensions.ScanEntriesAsync</c>.
    /// </remarks>
    IAsyncEnumerable<KeyValuePair<string, byte[]>> EntriesAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// (#6446) Builds the frozen <see cref="LatticeSnapshotCoordinate"/> a
    /// snapshot cursor serves from: refreshes routing, captures every shard's
    /// gated baseline, applies the replay-budget gate and anchors the registry
    /// snapshot. Called only by a cursor grain's deferred snapshot open, in the
    /// background, so the caller's open never waits on this unbounded work.
    /// </summary>
    /// <param name="gateToken">
    /// The saga decision gate the opener already held (a backup set's), or
    /// <see langword="null"/> to acquire and release one for this capture.
    /// </param>
    /// <param name="cancellationToken">Cancels the capture.</param>
    /// <returns>The coordinate the cursor pins.</returns>
    [ResponseTimeout(SnapshotPrepareResponseTimeout)]
    Task<LatticeSnapshotCoordinate> PrepareSnapshotCoordinateAsync(Guid? gateToken, CancellationToken cancellationToken = default);

    /// <summary>
    /// The response timeout of <see cref="PrepareSnapshotCoordinateAsync"/>. The
    /// capture's duration scales with the tree's width and its shard roots'
    /// load, so it is a hang guard rather than an expected duration; a lost
    /// silo fails the call through cluster membership long before it.
    /// </summary>
    internal const string SnapshotPrepareResponseTimeout = "00:10:00";
}

