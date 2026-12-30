using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice;

/// <summary>
/// Internal orchestrator for a tag index. Holds the subject tree, the sibling
/// index tree (<c>tag-{indexName}</c>), and the grain factory, and composes all
/// tag-index operations from the public <see cref="ILattice"/> surface
/// (SetAsync / DeleteAsync / ExistsAsync for membership rows; the resilient
/// range scan for posting lists and reconcile). Membership rows are keyed
/// <c>tag \0 treeId \0 key</c>.
/// </summary>
internal sealed class LatticeTagIndexContext : ILatticeTagIndex
{
    private const char Sep = '\0';

    // String form of the separator, reused to avoid the per-call single-char
    // string allocation that `Sep.ToString()` would incur in the row/prefix
    // builders on the hot membership and query paths.
    private const string SepStr = "\0";

    // Reserved prefix for covered-tree marker rows (one idempotent row per
    // covered tree: `\0covered\0{treeId}`). Starts with NUL so markers sort
    // before, and never collide with, any membership row whose first segment is
    // a non-empty tag that cannot contain NUL.
    private const string CoveredMarkerPrefix = "\0covered\0";

    // Reserved prefix for key-major mirror rows (`\0k\0{treeId}\0{key}\0{tag}`).
    // Also NUL-led, so it shares the membership rows' reserved-row exclusion.
    private const string KeyMajorPrefix = "\0k\0";

    // Prefix that maps a logical index name to its sibling index tree id
    // (`tag-{indexName}`). Held as a constant so the id is produced with a
    // single two-operand string.Concat allocation rather than the `+` operator.
    private const string IndexTreeIdPrefix = "tag-";

    // Single shared flag value for every membership row. Never mutated, so it is
    // safe to reuse across all writes (avoids a per-row allocation).
    private static readonly byte[] Flag = [1];

    private readonly IGrainFactory _grainFactory;
    private readonly string _indexName;
    private readonly string _indexTreeId;
    private readonly ILattice _indexTree;
    private readonly string _subjectTreeId;
    private readonly ILattice _subjectTree;
    private readonly IReadOnlyCollection<string>? _allowlist;

    // Membership convergence mode for the index tree (`tag-{indexName}`).
    // LwwRegister (the default) keeps the original plain Set/Delete + presence
    // read path with no extra cost. OrFlag / RwFlag author every membership,
    // mirror, and covered-marker row as a typed flag-CRDT delta (enable on add,
    // disable on remove) and decode flag state on every read so a disabled /
    // tombstoned row reads as absent - the only configurations under which the
    // index converges under concurrent active-active writes from multiple
    // clusters. _replicaId is the dot-authoring identity required by the flag
    // modes; it is null in LwwRegister mode.
    private readonly LatticeMergeMode _membershipMode;
    private readonly string? _replicaId;

    private bool FlagMode => _membershipMode is LatticeMergeMode.OrFlag or LatticeMergeMode.RwFlag;

    // Caches shared by a context and every per-subject context derived from it
    // through ForSubject. The accepted-tree set memoises open-mode existence
    // checks; the hinted-tree set memoises covered-tree marker writes. They are
    // shared (rather than copied per ForSubject call) so a long-lived multi-tree
    // index pays each tree's existence probe, marker write and reconcile-schedule
    // call once, not once per Tree(t) handle; concurrent dictionaries because a
    // shared multi-tree index may be driven from several tasks at once.
    private readonly SharedCaches _caches;

    private sealed class SharedCaches
    {
        public readonly ConcurrentDictionary<string, byte> AcceptedTrees = new(StringComparer.Ordinal);

        // Replaced wholesale by GetCoveredTreesAsync with the authoritative
        // marker set, so it is read and swapped through Volatile.
        public ConcurrentDictionary<string, byte>? HintedTrees;
    }

    private LatticeTagIndexContext(
        IGrainFactory grainFactory,
        string indexName,
        string indexTreeId,
        ILattice indexTree,
        string subjectTreeId,
        ILattice subjectTree,
        IReadOnlyCollection<string>? allowlist,
        LatticeMergeMode membershipMode,
        string? replicaId,
        SharedCaches? caches = null)
    {
        _caches = caches ?? new SharedCaches();
        _grainFactory = grainFactory;
        _indexName = indexName;
        _indexTreeId = indexTreeId;
        _indexTree = indexTree;
        _subjectTreeId = subjectTreeId;
        _subjectTree = subjectTree;
        _allowlist = allowlist;
        _membershipMode = membershipMode;
        _replicaId = replicaId;
    }

    // Validates the membership descriptor a factory derived from the
    // replication-configuration seam: a flag mode (OrFlag / RwFlag) needs a
    // non-empty dot-authoring replica id to author its enable/disable dots.
    // Under replication this is guaranteed by the startup config validator
    // (flag-mode trees require a configured ClusterId); this stays as a
    // defensive runtime check for a misconfigured or hand-rolled context.
    internal static void ValidateMembership(LatticeMergeMode membershipMode, string? replicaId)
    {
        if (membershipMode is LatticeMergeMode.OrFlag or LatticeMergeMode.RwFlag
            && string.IsNullOrEmpty(replicaId))
        {
            throw new InvalidOperationException(
                $"Flag tag-index membership ('{membershipMode}') requires a non-empty local replica id "
                + "to author its flag-CRDT dots. Configure a non-empty ClusterId on the host so the "
                + "replication-configuration seam can supply one.");
        }
    }

    // Derives the membership descriptor for the sibling index tree from the
    // replication-configuration seam. A single-cluster host (no context, or a
    // context reporting replication disabled) and any non-flag declared mode
    // both map to the plain LwwRegister presence path. Only a tree explicitly
    // declared OrFlag / RwFlag activates flag-CRDT membership, using the seam's
    // LocalReplicaId as the dot-authoring identity.
    private static (LatticeMergeMode mode, string? replicaId) ResolveMembership(
        ILatticeReplicationContext? replicationContext,
        string indexTreeId)
    {
        if (replicationContext is null || !replicationContext.IsReplicationEnabled)
        {
            return (LatticeMergeMode.LwwRegister, null);
        }

        var mode = replicationContext.ResolveMergeMode(indexTreeId);
        if (mode is LatticeMergeMode.OrFlag or LatticeMergeMode.RwFlag)
        {
            var replicaId = replicationContext.LocalReplicaId;
            ValidateMembership(mode.Value, replicaId);
            return (mode.Value, replicaId);
        }

        return (LatticeMergeMode.LwwRegister, null);
    }

    internal static LatticeTagIndexContext Create(
        ILattice tree,
        IGrainFactory grainFactory,
        string indexName,
        ILatticeReplicationContext? replicationContext = null)
    {
        var indexTreeId = string.Concat(IndexTreeIdPrefix, indexName);
        var (membershipMode, replicaId) = ResolveMembership(replicationContext, indexTreeId);
        var indexTree = grainFactory.GetGrain<ILattice>(indexTreeId);
        var subjectTreeId = tree.GetPrimaryKeyString();
        // A single-tree index only ever writes to its bound subject tree, so a
        // closed allowlist could only no-op or self-reject; closed views are
        // created through CreateMultiTree instead.
        return new LatticeTagIndexContext(grainFactory, indexName, indexTreeId, indexTree, subjectTreeId, tree, allowlist: null, membershipMode, replicaId);
    }

    internal static ILatticeMultiTreeTagIndex CreateMultiTree(
        IGrainFactory grainFactory,
        string indexName,
        IReadOnlyCollection<string>? allowlist,
        ILatticeReplicationContext? replicationContext = null)
    {
        var indexTreeId = string.Concat(IndexTreeIdPrefix, indexName);
        var (membershipMode, replicaId) = ResolveMembership(replicationContext, indexTreeId);
        var indexTree = grainFactory.GetGrain<ILattice>(indexTreeId);
        // No subject is pre-bound; the index tree id stands in as a harmless
        // placeholder because the multi-tree surface never issues subject-only
        // operations against it (it ranges over discovered covered trees).
        var ctx = new LatticeTagIndexContext(grainFactory, indexName, indexTreeId, indexTree, indexTreeId, indexTree, allowlist, membershipMode, replicaId);
        return new MultiTreeView(ctx);
    }

    // Builds a context for the background reconciliation coordinator. Like the
    // multi-tree view it pre-binds no subject (covered trees are discovered from
    // the marker rows), but it exposes the underlying context directly so the
    // coordinator can call ReconcileSubjectAsync per covered tree. The
    // coordinator supplies the membership descriptor it resolved server-side
    // (from the merge-mode and origin-cluster-id seams) so its orphan cleanup
    // authors flag disables - never plain DeleteAsync - under a flag mode.
    internal static LatticeTagIndexContext CreateForCoordinator(
        IGrainFactory grainFactory,
        string indexName,
        LatticeMergeMode membershipMode = LatticeMergeMode.LwwRegister,
        string? replicaId = null)
    {
        var indexTreeId = string.Concat(IndexTreeIdPrefix, indexName);
        var indexTree = grainFactory.GetGrain<ILattice>(indexTreeId);
        return new LatticeTagIndexContext(grainFactory, indexName, indexTreeId, indexTree, indexTreeId, indexTree, allowlist: null, membershipMode, replicaId);
    }

    private LatticeTagIndexContext ForSubject(string treeId)
    {
        var subject = string.Equals(treeId, _subjectTreeId, StringComparison.Ordinal)
            ? _subjectTree
            : _grainFactory.GetGrain<ILattice>(treeId);
        return new LatticeTagIndexContext(_grainFactory, _indexName, _indexTreeId, _indexTree, treeId, subject, _allowlist, _membershipMode, _replicaId, _caches);
    }

    // ── ILatticeTagIndex ─────────────────────────────────────────────

    public string IndexName => _indexName;

    public string TreeId => _subjectTreeId;

    public ILatticeKeyTags Key(string key)
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        return new KeyTags(this, _subjectTreeId, key);
    }

    public ILatticeTagQuery WithAllTags(params string[] tags) =>
        new TagQuery(this, _subjectTreeId, NormalizeTags(tags), all: true);

    public ILatticeTagQuery WithAnyTags(params string[] tags) =>
        new TagQuery(this, _subjectTreeId, NormalizeTags(tags), all: false);

    public ILatticeValueTagWrite SetValueWithTags(string key, byte[] value, params string[] tags)
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(value);
        return new ValueTagWrite(this, _subjectTreeId, key, value, NormalizeTags(tags));
    }

    public Task<TagReconcileReport> ReconcileAsync(string? startInclusive = null, string? endExclusive = null, CancellationToken cancellationToken = default) =>
        ReconcileSubjectAsync(_subjectTreeId, startInclusive, endExclusive, cancellationToken);

    public IAsyncEnumerable<string> TagsAsync(CancellationToken cancellationToken = default) =>
        EnumerateTagsAsync(_subjectTreeId, cancellationToken);

    public ILatticeMultiTreeTagIndex MultiTree() => new MultiTreeView(this);

    // ── Membership row helpers ───────────────────────────────────────

    // Written in a single pass into the exact final length rather than through
    // string.Concat. Past four operands Concat has no dedicated overload, so it
    // sums the segment lengths in one pass and copies them in another; handing
    // string.Create the length up front collapses that to one pass. The state
    // is a ValueTuple and the callback is static, so neither boxes nor closes
    // over anything.
    private static string RowKey(string tag, string treeId, string key) =>
        string.Create(
            tag.Length + 1 + treeId.Length + 1 + key.Length,
            (tag, treeId, key),
            static (span, state) =>
            {
                var (tagPart, treeIdPart, keyPart) = state;
                tagPart.CopyTo(span);
                var at = tagPart.Length;
                span[at++] = Sep;
                treeIdPart.CopyTo(span[at..]);
                at += treeIdPart.Length;
                span[at++] = Sep;
                keyPart.CopyTo(span[at..]);
            });

    private static string PostingPrefix(string tag, string treeId) =>
        string.Concat(tag, SepStr, treeId, SepStr);

    // Key-major mirror of a membership row: `\0k \0 treeId \0 key \0 tag`. Written
    // and deleted alongside the tag-major row so the inverse direction
    // (key -> tags) is a bounded prefix scan rather than a full index scan. The
    // `\0` prefix keeps mirrors out of the membership namespace, so every
    // `rowKey[0] == Sep` guard and every tag/posting/marker prefix skips them.
    private static string KeyRowKey(string treeId, string key, string tag) =>
        string.Create(
            KeyMajorPrefix.Length + treeId.Length + 1 + key.Length + 1 + tag.Length,
            (treeId, key, tag),
            static (span, state) =>
            {
                var (treeIdPart, keyPart, tagPart) = state;
                KeyMajorPrefix.CopyTo(span);
                var at = KeyMajorPrefix.Length;
                treeIdPart.CopyTo(span[at..]);
                at += treeIdPart.Length;
                span[at++] = Sep;
                keyPart.CopyTo(span[at..]);
                at += keyPart.Length;
                span[at++] = Sep;
                tagPart.CopyTo(span[at..]);
            });

    private static string KeyMajorPrefixFor(string treeId, string key) =>
        string.Create(
            KeyMajorPrefix.Length + treeId.Length + 1 + key.Length + 1,
            (treeId, key),
            static (span, state) =>
            {
                var (treeIdPart, keyPart) = state;
                KeyMajorPrefix.CopyTo(span);
                var at = KeyMajorPrefix.Length;
                treeIdPart.CopyTo(span[at..]);
                at += treeIdPart.Length;
                span[at++] = Sep;
                keyPart.CopyTo(span[at..]);
                at += keyPart.Length;
                span[at] = Sep;
            });

    /// <summary>
    /// The segment boundaries of a parsed membership row key
    /// (<c>{tag}\0{treeId}\0{key}</c>), held as offsets into the row key rather
    /// than as three materialised substrings.
    /// </summary>
    /// <remarks>
    /// Every membership scan in this type walks one row per index entry and
    /// discards most of what it parses: the covered-tree self-scan wants only the
    /// tree id, the tag enumeration wants a tag only when the tag actually
    /// changes, and the reconcile scan drops every row belonging to another tree
    /// before it looks at the key. Splitting location from materialisation lets
    /// each of those call sites cut exactly the substrings it keeps, so a scanned
    /// row that is filtered out costs no allocation at all.
    /// </remarks>
    private readonly record struct RowSegments(int TagLength, int TreeStart, int TreeLength, int KeyStart);

    /// <summary>
    /// Locates the two separators of a membership row key without allocating.
    /// Mirrors the acceptance rule of the substring-cutting parser it replaced:
    /// two separators must be present and the tag segment must be non-empty.
    /// </summary>
    private static bool TryLocateRow(string rowKey, out RowSegments segments)
    {
        segments = default;
        var first = rowKey.IndexOf(Sep);
        if (first < 0) return false;
        var second = rowKey.IndexOf(Sep, first + 1);
        if (second < 0) return false;
        if (first == 0) return false;
        segments = new RowSegments(first, first + 1, second - first - 1, second + 1);
        return true;
    }

    /// <summary>Materialises the tag segment.</summary>
    private static string RowTag(string rowKey, in RowSegments segments) => rowKey[..segments.TagLength];

    /// <summary>Materialises the key segment (everything after the second separator).</summary>
    private static string RowKeySegment(string rowKey, in RowSegments segments) => rowKey[segments.KeyStart..];

    /// <summary>
    /// Ordinal equality of the tag segment against <paramref name="other"/>
    /// without cutting the segment out first.
    /// </summary>
    private static bool RowTagEquals(string rowKey, in RowSegments segments, string? other) =>
        other is not null
        && other.Length == segments.TagLength
        && rowKey.AsSpan(0, segments.TagLength).SequenceEqual(other.AsSpan());

    /// <summary>
    /// Ordinal equality of the tree-id segment against <paramref name="other"/>
    /// without cutting the segment out first.
    /// </summary>
    private static bool RowTreeEquals(string rowKey, in RowSegments segments, string other) =>
        other.Length == segments.TreeLength
        && rowKey.AsSpan(segments.TreeStart, segments.TreeLength).SequenceEqual(other.AsSpan());

    /// <summary>
    /// Ordinal comparison of the key segment against <paramref name="other"/>,
    /// equivalent to <c>string.CompareOrdinal(key, other)</c> in sign. Used for
    /// the reconcile scan's range bounds, which reject far more rows than they
    /// accept and so should not have to materialise the key to decide.
    /// </summary>
    private static int CompareRowKeyTo(string rowKey, in RowSegments segments, string other) =>
        rowKey.AsSpan(segments.KeyStart).CompareTo(other.AsSpan(), StringComparison.Ordinal);

    /// <summary>
    /// For a key-major row <c>\0k\0{treeId}\0{fullKey}\0{tag}</c>, returns the
    /// trailing tag when the row's full-key segment equals <paramref name="key"/>
    /// ordinally and the tag is non-empty; otherwise <see langword="null"/>.
    /// </summary>
    /// <remarks>
    /// Synchronous and static so the span work is legal: the caller is an async
    /// method, where a <see cref="ReadOnlySpan{T}"/> local cannot live across the
    /// enumerator's state machine.
    /// </remarks>
    private static string? TryMatchKeyRowTag(string rowKey, int headLen, string key)
    {
        var body = rowKey.AsSpan(headLen);
        var lastSep = body.LastIndexOf(Sep);
        if (lastSep < 0)
        {
            return null;
        }
        if (!body[..lastSep].SequenceEqual(key.AsSpan()))
        {
            return null;
        }
        var tag = body[(lastSep + 1)..];
        return tag.Length > 0 ? new string(tag) : null;
    }

    /// <summary>
    /// Adds the tree-id segment to <paramref name="set"/>. The tag and key
    /// segments a membership self-scan never looks at are not cut at all, so the
    /// row costs one substring instead of three.
    /// </summary>
    private static void AddRowTree(SortedSet<string> set, string rowKey, in RowSegments segments) =>
        set.Add(rowKey.Substring(segments.TreeStart, segments.TreeLength));

    // ── Membership write / read strategy (mode-aware) ────────────────

    // Authors a membership row presence. In LwwRegister mode this is a plain
    // value write; in a flag mode it authors an enable delta so the shipped
    // WAL record carries a real OrFlagDelta / RwFlagDelta (a plain Set would
    // leave WalRecord.Delta null and fault the receiver's typed apply).
    private Task WriteRowAsync(string rowKey, CancellationToken cancellationToken) => _membershipMode switch
    {
        LatticeMergeMode.OrFlag => _indexTree.OrFlag(rowKey).EnableAsync(_replicaId!, cancellationToken),
        LatticeMergeMode.RwFlag => _indexTree.RwFlag(rowKey).EnableAsync(_replicaId!, cancellationToken),
        _ => _indexTree.SetAsync(rowKey, Flag, cancellationToken),
    };

    // Removes a membership row. In LwwRegister mode this is a plain delete; in
    // a flag mode it authors a disable delta (enable-wins under OrFlag,
    // remove-wins under RwFlag) so removal also ships a typed delta.
    private async Task RemoveRowAsync(string rowKey, CancellationToken cancellationToken)
    {
        switch (_membershipMode)
        {
            case LatticeMergeMode.OrFlag:
                await _indexTree.OrFlag(rowKey).DisableAsync(cancellationToken).ConfigureAwait(false);
                break;
            case LatticeMergeMode.RwFlag:
                await _indexTree.RwFlag(rowKey).DisableAsync(_replicaId!, cancellationToken).ConfigureAwait(false);
                break;
            default:
                await _indexTree.DeleteAsync(rowKey, cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    // Decodes whether a membership row is currently live from its stored value
    // bytes. In LwwRegister mode a present row is live; in a flag mode the row
    // value is the serialised flag state and liveness is its enabled bit, so a
    // disabled / tombstoned row reads as absent.
    private bool IsRowLive(byte[]? bytes) => _membershipMode switch
    {
        LatticeMergeMode.OrFlag => bytes is not null && JsonLatticeSerializer<OrFlag>.Default.Deserialize(bytes).IsEnabled,
        LatticeMergeMode.RwFlag => bytes is not null && JsonLatticeSerializer<RwFlag>.Default.Deserialize(bytes).IsEnabled,
        _ => bytes is not null,
    };

    // Tests membership presence for a single row. In LwwRegister mode this is a
    // single ExistsAsync; in a flag mode it reads the row value and decodes the
    // flag state (a present-but-disabled row is absent).
    private async Task<bool> RowLiveAsync(string rowKey, CancellationToken cancellationToken)
    {
        if (!FlagMode)
        {
            return await _indexTree.ExistsAsync(rowKey, cancellationToken).ConfigureAwait(false);
        }
        var bytes = await _indexTree.GetAsync(rowKey, cancellationToken).ConfigureAwait(false);
        return IsRowLive(bytes);
    }

    // Range scan over the index tree that yields only the keys of live
    // membership rows. In LwwRegister mode this is the original key-only scan
    // (no value bytes cross the wire); in a flag mode it scans entries and
    // decodes each value, filtering out disabled / tombstoned rows in the same
    // pass so no extra round-trip is issued.
    private async IAsyncEnumerable<string> ScanLiveKeysAsync(
        string? startInclusive,
        string? endExclusive,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        if (!FlagMode)
        {
            await foreach (var rowKey in _indexTree.ScanKeysAsync(startInclusive, endExclusive, cancellationToken: cancellationToken).ConfigureAwait(false))
            {
                yield return rowKey;
            }
            yield break;
        }
        await foreach (var entry in _indexTree.ScanEntriesAsync(startInclusive, endExclusive, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            if (IsRowLive(entry.Value))
            {
                yield return entry.Key;
            }
        }
    }


    internal async IAsyncEnumerable<string> PostingListAsync(string treeId, string tag, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var prefix = PostingPrefix(tag, treeId);
        var end = LatticeKeyRange.PrefixUpperBound(prefix);
        await foreach (var rowKey in ScanLiveKeysAsync(prefix, end, cancellationToken).ConfigureAwait(false))
        {
            yield return rowKey[prefix.Length..];
        }
    }

    /// <summary>
    /// Number of AND-query candidate keys whose sibling-tag membership rows are
    /// probed in a single batched read.
    /// </summary>
    /// <remarks>
    /// An AND query streams the rarest-first posting list and must confirm, for
    /// each candidate key, that the remaining (T-1) tags also hold a live
    /// membership row for it. Confirming one candidate at a time costs one index
    /// round trip per candidate, so a posting list of C keys pays C of them
    /// however few tags are involved. Buffering a window of candidates and
    /// probing W x (T-1) row keys in one call reduces that to ceil(C / W): the
    /// number of rows read is unchanged, only the number of calls carrying them
    /// falls.
    /// <para>
    /// The window is a latency/throughput trade, not a correctness knob. It is
    /// deliberately modest: a window is fully buffered before any of its keys is
    /// emitted, so a consumer that breaks out after the first match waits for one
    /// window rather than one candidate, and each in-flight call carries
    /// W x (T-1) row keys. Widening it past the point where a single probe
    /// outgrows a shard batch trades a real first-result delay for a shrinking
    /// return, since the round trips already fell by a factor of W.
    /// </para>
    /// </remarks>
    internal const int AndQueryCandidateWindow = 32;

    /// <summary>
    /// Probes one window of AND-query candidates in a single batched read and
    /// returns, in posting-list order, those holding a live membership row for
    /// every tag in <paramref name="tags"/> after the first.
    /// </summary>
    /// <remarks>
    /// <paramref name="probe"/> and <paramref name="survivors"/> are caller-owned
    /// scratch buffers reused across the windows of one query, so a long posting
    /// list does not allocate a fresh row-key list per window. They are owned by
    /// a single <see cref="QueryAsync"/> invocation rather than by the context,
    /// because one context serves concurrent queries and a shared buffer would be
    /// trampled between them.
    /// </remarks>
    private async Task<List<string>> ProbeAndWindowAsync(
        string treeId,
        string[] tags,
        List<string> window,
        List<string> probe,
        List<string> survivors,
        CancellationToken cancellationToken)
    {
        probe.Clear();
        for (var c = 0; c < window.Count; c++)
        {
            for (var i = 1; i < tags.Length; i++)
            {
                probe.Add(RowKey(tags[i], treeId, window[c]));
            }
        }

        var rows = await _indexTree.GetManyAsync(probe, cancellationToken).ConfigureAwait(false);

        survivors.Clear();
        var perCandidate = tags.Length - 1;
        for (var c = 0; c < window.Count; c++)
        {
            var inAll = true;
            var start = c * perCandidate;
            for (var i = 0; i < perCandidate; i++)
            {
                if (!rows.TryGetValue(probe[start + i], out var bytes) || (FlagMode && !IsRowLive(bytes)))
                {
                    inAll = false;
                    break;
                }
            }

            if (inAll)
            {
                survivors.Add(window[c]);
            }
        }

        return survivors;
    }

    internal async IAsyncEnumerable<string> QueryAsync(string treeId, string[] tags, bool all, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        if (tags.Length == 0)
        {
            yield break;
        }

        if (tags.Length == 1)
        {
            await foreach (var key in PostingListAsync(treeId, tags[0], cancellationToken).ConfigureAwait(false))
            {
                yield return key;
            }
            yield break;
        }

        if (all)
        {
            // Stream the first tag's posting list; emit a key only when every
            // other tag's membership row also exists for it. The (T-1) sibling-tag
            // probes for each candidate are issued as a single batched
            // GetManyAsync rather than one sequential read apiece, collapsing the
            // AND query's index-tree reads from O(candidates x tags) to
            // O(candidates). GetManyAsync omits absent/tombstoned rows, so a row
            // missing from the result is not live; in a flag mode a returned row
            // is additionally decoded so a disabled/tombstoned flag reads as
            // absent - matching the per-row RowLiveAsync semantics exactly, and
            // correct even when the same tag appears more than once.
            //
            // The candidates are additionally probed a WINDOW at a time rather
            // than one at a time. Probing per candidate still costs one round
            // trip per candidate, so a posting list of C keys pays C of them;
            // batching W candidates into one call carries W x (T-1) row keys
            // instead of (T-1) and reduces that to ceil(C / W). The window is
            // buffered before any key is emitted, which delays the first result
            // by at most one window but does not change the result set or its
            // order: candidates are appended in posting-list order and emitted
            // in that same order after the probe resolves.
            var probe = new List<string>(AndQueryCandidateWindow * (tags.Length - 1));
            var window = new List<string>(AndQueryCandidateWindow);
            var survivors = new List<string>(AndQueryCandidateWindow);
            await foreach (var key in PostingListAsync(treeId, tags[0], cancellationToken).ConfigureAwait(false))
            {
                window.Add(key);
                if (window.Count < AndQueryCandidateWindow)
                {
                    continue;
                }

                foreach (var survivor in await ProbeAndWindowAsync(treeId, tags, window, probe, survivors, cancellationToken).ConfigureAwait(false))
                {
                    yield return survivor;
                }
                window.Clear();
            }

            if (window.Count > 0)
            {
                foreach (var survivor in await ProbeAndWindowAsync(treeId, tags, window, probe, survivors, cancellationToken).ConfigureAwait(false))
                {
                    yield return survivor;
                }
            }
        }
        else
        {
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var tag in tags)
            {
                await foreach (var key in PostingListAsync(treeId, tag, cancellationToken).ConfigureAwait(false))
                {
                    if (seen.Add(key))
                    {
                        yield return key;
                    }
                }
            }
        }
    }

    internal async Task<IReadOnlyList<string>> GetTagsForKeyAsync(string treeId, string key, CancellationToken cancellationToken)
    {
        // Bounded prefix scan over the key-major mirror rows. The range may
        // over-match when keys share a `key\0...` prefix (only possible when a
        // key itself contains NUL), so each row's full key is compared exactly.
        var prefix = KeyMajorPrefixFor(treeId, key);
        var headLen = KeyMajorPrefix.Length + treeId.Length + 1; // up to and incl. the treeId separator
        var end = LatticeKeyRange.PrefixUpperBound(prefix);
        var result = new List<string>();
        await foreach (var rowKey in ScanLiveKeysAsync(prefix, end, cancellationToken).ConfigureAwait(false))
        {
            // rowKey == `\0k\0{treeId}\0{fullKey}\0{tag}`; tag is the final
            // segment, fullKey is everything between the treeId separator and it.
            // The full-key comparison runs on the row's own span, so a row for
            // another key is rejected without cutting a substring; only a row
            // that actually matches materialises its tag.
            var tag = TryMatchKeyRowTag(rowKey, headLen, key);
            if (tag is not null)
            {
                result.Add(tag);
            }
        }
        result.Sort(OrdinalStringOrder.Comparison);
        return result;
    }

    // Streams the distinct tags found across membership rows, in ascending
    // ordinal order. When <paramref name="onlyTree"/> is non-null only tags with
    // at least one member key in that tree are emitted; when null every tag in
    // the index is emitted (multi-tree surface). Rows for a given tag are
    // contiguous because the scan is ordered and the tag is the leading segment,
    // so a single tag of state suffices to dedupe and stream without buffering.
    internal async IAsyncEnumerable<string> EnumerateTagsAsync(string? onlyTree, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        string? currentTag = null;
        var emitted = false;
        await foreach (var rowKey in ScanLiveKeysAsync(null, null, cancellationToken).ConfigureAwait(false))
        {
            if (rowKey.Length > 0 && rowKey[0] == Sep)
            {
                continue; // reserved hint row
            }
            if (!TryLocateRow(rowKey, out var segments))
            {
                continue;
            }
            if (!RowTagEquals(rowKey, segments, currentTag))
            {
                // Only a tag change materialises a tag, so a run of rows sharing
                // one tag - which is the shape of an ordered membership scan -
                // costs one substring for the whole run instead of one per row.
                currentTag = RowTag(rowKey, segments);
                emitted = false;
            }
            if (emitted)
            {
                continue;
            }
            if (onlyTree is null || RowTreeEquals(rowKey, segments, onlyTree))
            {
                emitted = true;
                yield return currentTag!;
            }
        }
    }

    internal async Task AddTagsForKeyAsync(string treeId, string key, IReadOnlyList<string> tags, CancellationToken cancellationToken)
    {
        if (tags.Count == 0)
        {
            return;
        }
        CheckAllowlist(treeId);
        await EnsureExistsAsync(treeId, cancellationToken).ConfigureAwait(false);

        if (FlagMode)
        {
            // A flag membership row is authored as a typed enable delta minted
            // against that row's own current state, so the rows cannot be
            // collapsed into one value batch the way the LwwRegister branch
            // below does. How far they collapse depends on the flag type; see
            // the two branches below.
            //
            // Validation runs as its own pass first, for the same reason the
            // LwwRegister branch hoists it: interleaved with the writes it could
            // reject tag i after tags 0..i-1 had already been durably written.
            for (var i = 0; i < tags.Count; i++)
            {
                ValidateTag(tags[i]);
            }

            // The covered-tree marker is one more enable row, so the first add
            // to a tree this index has not yet marked authors it alongside the
            // membership rows instead of in a serial round trip afterwards. As
            // on the LwwRegister path the hint is recorded only once every row
            // write has succeeded, so a failed marker is retried by the next
            // add, and a marker that lands without its rows only names a tree
            // the reconciler would scan anyway.
            var needsMarker = !IsHinted(treeId);

            if (_membershipMode == LatticeMergeMode.OrFlag)
            {
                // OR-Flag enables are safe to mint from one batched snapshot:
                // EnableDeltaFor floors every dot at a fresh, strictly
                // increasing counter, so a row the snapshot missed can never be
                // handed a dot an existing tombstone already cancels (#2208).
                // The whole add - rows, mirrors and marker - is therefore one
                // GetManyAsync plus one ApplyCrdtDeltaManyAsync instead of two
                // calls per row. Non-atomic exactly as the wave was.
                var keys = new List<string>((tags.Count * 2) + (needsMarker ? 1 : 0));
                for (var i = 0; i < tags.Count; i++)
                {
                    var tag = tags[i];
                    keys.Add(RowKey(tag, treeId, key));
                    keys.Add(KeyRowKey(treeId, key, tag));
                }
                if (needsMarker)
                {
                    keys.Add(CoveredMarkerKey(treeId));
                }
                await _indexTree.EnableManyAsync(keys, _replicaId!, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                // RW-Flag enables must stay per row: an RW enable tombstones the
                // disables it observed, so one minted from an incomplete batched
                // snapshot could leave a disabled row disabled. The marker joins
                // the same bounded wave instead of following it serially.
                await WriteRwFlagRowsAsync(treeId, key, tags, needsMarker, cancellationToken).ConfigureAwait(false);
            }

            if (needsMarker)
            {
                await RecordHintedAsync(treeId).ConfigureAwait(false);
            }
            return;
        }
        else
        {
            // LwwRegister membership: every row is the same constant presence
            // value under a distinct key, so the whole add collapses into one
            // batched fan-out write instead of 2N sequential round trips (a
            // tag-major row and its key-major mirror per tag). SetManyAsync
            // fans the rows out to their owning shards in parallel and is
            // per-key equivalent to the SetAsync loop it replaces: the rows are
            // distinct keys carrying an identical value, so their relative
            // write order is immaterial, and SetManyAsync is non-atomic exactly
            // as the loop was.
            //
            // Validation runs as its own pass first. Interleaved with the
            // writes it could reject tag i after tags 0..i-1 had already been
            // durably written; hoisting it means an invalid tag rejects the
            // whole add before anything is written.
            // The covered-tree marker is one more constant-presence row, so the
            // first add to a tree this index has not yet marked carries it in
            // the same batch instead of writing it in a separate round trip
            // afterwards. The batch is non-atomic exactly as the separate write
            // was ordered-but-independent: a marker that lands without its rows
            // only names a tree the reconciler would scan anyway, and a marker
            // that fails is retried by the next add, because the hint is
            // recorded only once the batch has succeeded.
            var needsMarker = !IsHinted(treeId);
            var rows = new List<KeyValuePair<string, byte[]>>((tags.Count * 2) + (needsMarker ? 1 : 0));
            for (var i = 0; i < tags.Count; i++)
            {
                ValidateTag(tags[i]);
            }
            for (var i = 0; i < tags.Count; i++)
            {
                var tag = tags[i];
                rows.Add(new KeyValuePair<string, byte[]>(RowKey(tag, treeId, key), Flag));
                rows.Add(new KeyValuePair<string, byte[]>(KeyRowKey(treeId, key, tag), Flag));
            }
            if (needsMarker)
            {
                rows.Add(new KeyValuePair<string, byte[]>(CoveredMarkerKey(treeId), Flag));
            }
            await _indexTree.SetManyAsync(rows, cancellationToken).ConfigureAwait(false);
            if (needsMarker)
            {
                await RecordHintedAsync(treeId).ConfigureAwait(false);
            }
            return;
        }
    }

    // Authors an RW-Flag add as one bounded wave of per-row enables: the rows
    // are distinct keys (a tag-major row and its key-major mirror per tag, plus
    // the covered marker on a tree's first add), so no two enables contend on
    // one row's state, and the router grain is a stateless worker, so writes
    // issued together are serviced by separate local workers. The window reuses
    // RemoveRowConcurrencyLimit for the reason documented there.
    private async Task WriteRwFlagRowsAsync(
        string treeId, string key, IReadOnlyList<string> tags, bool withMarker, CancellationToken cancellationToken)
    {
        var total = (tags.Count * 2) + (withMarker ? 1 : 0);
        if (total <= 2)
        {
            // One tag and no marker is two writes; a wave container would cost
            // more than the overlap saves.
            var tag = tags[0];
            var row = WriteRowAsync(RowKey(tag, treeId, key), cancellationToken);
            var mirror = WriteRowAsync(KeyRowKey(treeId, key, tag), cancellationToken);
            await row.ConfigureAwait(false);
            await mirror.ConfigureAwait(false);
            return;
        }

        var wave = new List<Task>(Math.Min(total, RemoveRowConcurrencyLimit));
        if (withMarker)
        {
            wave.Add(WriteRowAsync(CoveredMarkerKey(treeId), cancellationToken));
        }
        for (var i = 0; i < tags.Count; i++)
        {
            var tag = tags[i];
            wave.Add(WriteRowAsync(RowKey(tag, treeId, key), cancellationToken));
            wave.Add(WriteRowAsync(KeyRowKey(treeId, key, tag), cancellationToken));
            if (wave.Count >= RemoveRowConcurrencyLimit)
            {
                await Task.WhenAll(wave).ConfigureAwait(false);
                wave.Clear();
            }
        }

        if (wave.Count > 0)
        {
            await Task.WhenAll(wave).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Maximum number of membership-row removals issued concurrently by
    /// <see cref="RemoveTagsForKeyAsync"/>.
    /// </summary>
    /// <remarks>
    /// There is no batched delete on <see cref="ILattice"/>, so the removal of a
    /// key's rows cannot collapse into a single call the way the add path does.
    /// It can still stop being serial: the router grain is a stateless worker, so
    /// independent deletes issued together are serviced by separate local workers
    /// rather than queued behind one another. The window is capped at 32 - the
    /// router's original worker count, and well below its current pool of 256 -
    /// so a pathologically wide tag set cannot issue an unbounded wave of
    /// in-flight grain calls or monopolise the pool; beyond the cap the removal
    /// proceeds wave by wave.
    /// </remarks>
    internal const int RemoveRowConcurrencyLimit = 32;

    internal async Task RemoveTagsForKeyAsync(string treeId, string key, IReadOnlyList<string> tags, CancellationToken cancellationToken)
    {
        if (tags.Count == 0)
        {
            return;
        }

        // Validate up front for the same reason the add path does: a tag
        // rejected mid-wave would leave the earlier rows already deleted.
        for (var i = 0; i < tags.Count; i++)
        {
            ValidateTag(tags[i]);
        }

        // One row pair per tag. A single tag stays on the direct await so the
        // common case pays no task-array allocation at all.
        if (tags.Count == 1)
        {
            var only = tags[0];
            await RemoveRowAsync(RowKey(only, treeId, key), cancellationToken).ConfigureAwait(false);
            await RemoveRowAsync(KeyRowKey(treeId, key, only), cancellationToken).ConfigureAwait(false);
            return;
        }

        var wave = new List<Task>(Math.Min(tags.Count * 2, RemoveRowConcurrencyLimit));
        for (var i = 0; i < tags.Count; i++)
        {
            var tag = tags[i];
            wave.Add(RemoveRowAsync(RowKey(tag, treeId, key), cancellationToken));
            wave.Add(RemoveRowAsync(KeyRowKey(treeId, key, tag), cancellationToken));

            if (wave.Count >= RemoveRowConcurrencyLimit)
            {
                await Task.WhenAll(wave).ConfigureAwait(false);
                wave.Clear();
            }
        }

        if (wave.Count > 0)
        {
            await Task.WhenAll(wave).ConfigureAwait(false);
        }
    }

    internal async Task SetTagsForKeyAsync(string treeId, string key, IReadOnlyList<string> tags, CancellationToken cancellationToken)
    {
        var current = await GetTagsForKeyAsync(treeId, key, cancellationToken).ConfigureAwait(false);

        ReconcileTagSet(tags, current, out var toAdd, out var toRemove);

        if (toAdd is not null)
        {
            await AddTagsForKeyAsync(treeId, key, toAdd, cancellationToken).ConfigureAwait(false);
        }
        if (toRemove is not null)
        {
            await RemoveTagsForKeyAsync(treeId, key, toRemove, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Tag-set width at or below which membership of the current tag list is
    /// answered by a linear ordinal scan instead of by building a
    /// <see cref="HashSet{T}"/>.
    /// </summary>
    internal const int LinearTagScanThreshold = 16;

    /// <summary>
    /// Splits the desired-versus-current tag reconciliation into the tags to
    /// add and the tags to remove. Both outputs are <see langword="null"/> when
    /// that side of the reconciliation is empty.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Two allocation properties matter here, because this runs once per
    /// tag-carrying write. First, both partition lists are created lazily: the
    /// steady state of re-writing a key is "tags unchanged", where both sides
    /// are empty, and an empty <see cref="List{T}"/> is still a heap object.
    /// Deferring construction until the first member makes the converged case
    /// allocate neither list.
    /// </para>
    /// <para>
    /// Second, membership of <paramref name="current"/> is answered by a linear
    /// ordinal scan rather than by copying it into a <see cref="HashSet{T}"/>.
    /// A key's tag set is small by construction, and at those widths the scan
    /// beats the set outright - the set costs a bucket array, an entry array,
    /// and a hash per probe, purely to answer a handful of comparisons. Above
    /// <see cref="LinearTagScanThreshold"/> the set is built after all, so the
    /// quadratic term stays bounded for a pathologically wide tag set. The
    /// scan is deliberately linear rather than binary: <c>GetTagsForKeyAsync</c>
    /// happens to return its rows ordinally sorted, but it is typed
    /// <see cref="IReadOnlyList{T}"/> and publishes no ordering contract, so a
    /// binary search here would fail silently the day that changes.
    /// </para>
    /// <para>
    /// Third, <paramref name="tags"/> is deduplicated under the same rule
    /// rather than unconditionally. The desired side previously built a
    /// <see cref="HashSet{T}"/> at every width, which is the cost the paragraph
    /// above declines to pay for <paramref name="current"/> - at the widths a
    /// tag set actually reaches, the set's bucket and entry arrays exist only
    /// to answer a handful of ordinal comparisons. Below the threshold the
    /// desired side is deduped into a presized <see cref="List{T}"/> and probed
    /// linearly; at and above it the original hashing body runs unchanged, so
    /// the wide case cannot regress. First-seen order is preserved either way,
    /// so both partitions keep the order the hashing path produced.
    /// </para>
    /// <para>
    /// The two strategies are separate methods rather than two arms of one
    /// body, and that is a measured decision rather than a stylistic one.
    /// Fusing them into a single method left the hashing arm textually
    /// identical and still measurably slower, because the arm the JIT compiles
    /// is the whole method: one body carrying both strategies has roughly twice
    /// the live range, spills where the original kept values in registers, and
    /// stops inlining the probe helper. Keeping the hashing arm in a method of
    /// its own makes "the wide case cannot regress" a property of the compiled
    /// code rather than of the source text.
    /// </para>
    /// </remarks>
    internal static void ReconcileTagSet(
        IReadOnlyList<string> tags,
        IReadOnlyList<string> current,
        out List<string>? toAdd,
        out List<string>? toRemove)
    {
        if (tags.Count > LinearTagScanThreshold)
        {
            ReconcileHashedDesired(tags, current, out toAdd, out toRemove);
            return;
        }

        ReconcileLinearDesired(tags, current, out toAdd, out toRemove);
    }

    /// <summary>
    /// Wide-tag-set strategy: deduplicate the desired tags through a presized
    /// <see cref="HashSet{T}"/>, bounding the quadratic term.
    /// </summary>
    private static void ReconcileHashedDesired(
        IReadOnlyList<string> tags,
        IReadOnlyList<string> current,
        out List<string>? toAdd,
        out List<string>? toRemove)
    {
        toAdd = null;
        toRemove = null;

        // Presized from the tag list: the loop adds at most one entry per
        // tag, so tags.Count is an exact upper bound on the population.
        var desired = new HashSet<string>(tags.Count, StringComparer.Ordinal);
        foreach (var candidate in tags)
        {
            ValidateTag(candidate);
            desired.Add(candidate);
        }

        HashSet<string>? currentSet = null;
        if (current.Count > LinearTagScanThreshold)
        {
            currentSet = new HashSet<string>(current, StringComparer.Ordinal);
        }

        foreach (var tag in desired)
        {
            var present = currentSet is not null
                ? currentSet.Contains(tag)
                : OrdinalStrings.Contains(current, tag);
            if (!present)
            {
                (toAdd ??= []).Add(tag);
            }
        }

        for (var i = 0; i < current.Count; i++)
        {
            var tag = current[i];
            if (!desired.Contains(tag))
            {
                (toRemove ??= []).Add(tag);
            }
        }
    }

    /// <summary>
    /// Narrow-tag-set strategy: deduplicate the desired tags into a presized
    /// <see cref="List{T}"/> probed linearly, which is the common case.
    /// </summary>
    private static void ReconcileLinearDesired(
        IReadOnlyList<string> tags,
        IReadOnlyList<string> current,
        out List<string>? toAdd,
        out List<string>? toRemove)
    {
        toAdd = null;
        toRemove = null;

        var desired = new List<string>(tags.Count);
        foreach (var candidate in tags)
        {
            ValidateTag(candidate);
            if (!ContainsOrdinalConcrete(desired, candidate))
            {
                desired.Add(candidate);
            }
        }

        HashSet<string>? currentSet = null;
        if (current.Count > LinearTagScanThreshold)
        {
            currentSet = new HashSet<string>(current, StringComparer.Ordinal);
        }

        for (var i = 0; i < desired.Count; i++)
        {
            var tag = desired[i];
            var present = currentSet is not null
                ? currentSet.Contains(tag)
                : OrdinalStrings.Contains(current, tag);
            if (!present)
            {
                (toAdd ??= []).Add(tag);
            }
        }

        // Iterating the row list directly rather than a deduplicated copy is
        // safe: the key-major mirror stores one row per (treeId, key, tag), so
        // `current` carries no duplicates to collapse. RemoveRowAsync is
        // idempotent in any case.
        for (var i = 0; i < current.Count; i++)
        {
            var tag = current[i];
            if (!ContainsOrdinalConcrete(desired, tag))
            {
                (toRemove ??= []).Add(tag);
            }
        }
    }

    /// <summary>
    /// Ordinal linear membership test over the deduplicated desired list.
    /// </summary>
    /// <remarks>
    /// Typed to the concrete <see cref="List{T}"/> rather than
    /// <see cref="IReadOnlyList{T}"/> deliberately: the interface-typed overload
    /// below pays an interface dispatch on every <c>Count</c> read and every
    /// indexer access, which at the narrow widths this arm exists to serve costs
    /// more than the allocation it saves. Measured, not stylistic.
    /// </remarks>
    private static bool ContainsOrdinalConcrete(List<string> values, string value)
    {
        for (var i = 0; i < values.Count; i++)
        {
            if (string.Equals(values[i], value, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    internal async Task CommitValueWithTagsAsync(string treeId, string key, byte[] value, string[] tags, TagConsistency consistency, CancellationToken cancellationToken)
    {
        var subject = SubjectTreeFor(treeId);

        if (consistency == TagConsistency.Atomic && tags.Length > 0)
        {
            // The value write inside the saga registers the subject tree, so a
            // closed allowlist is still enforced but open-mode existence is not
            // pre-checked (the saga creates the tree atomically).
            //
            // Atomic value+tags coupling is honoured under every membership
            // mode. In LwwRegister mode each membership row is staged as a
            // plain value write (a null WAL delta is correct for the LWW
            // presence path). In a flag membership mode (OrFlag / RwFlag) each
            // membership row is staged with a freshly minted flag-enable delta:
            // the staged value carries the merged flag state so a local read
            // decodes presence without replaying the delta, while the attached
            // typed delta rides the same atomic write so every other cluster
            // converges the row by folding the author's enable dot (enable-wins
            // under OrFlag, remove-wins under RwFlag). The value write on the
            // subject tree stays a plain Set; only the index-tree membership
            // rows carry deltas.
            CheckAllowlist(treeId);
            var opId = "tagval-" + Guid.NewGuid().ToString("N");
            var builder = _grainFactory.BeginAtomicWrite(opId)
                .ForTree(treeId).Set(key, value)
                .ForTree(_indexTreeId);

            // The covered-tree marker for this subject tree, when this handle has
            // not yet recorded it, is staged into the same atomic write rather than
            // authored as a separate index-tree write after the saga commits. The
            // marker is an idempotent presence row on the index tree the saga
            // already writes, so folding it in saves that follow-up write (and,
            // under a flag mode, its separate state read) and makes the marker
            // commit atomically with the membership rows it describes instead of
            // trailing them.
            var stageMarker = !IsHinted(treeId);
            if (FlagMode)
            {
                // Every row is minted against its own current state, so the
                // states must be read before anything is staged. They used to
                // be read one GetAsync at a time - two serial index-tree round
                // trips per tag ahead of the saga. The rows are distinct keys
                // read without any intervening write, so one GetManyAsync
                // returns exactly the states those reads returned: GetManyAsync
                // fans the keys out to their owning shards in parallel, decodes
                // values through the same value decoder, and reports a key the
                // access gate withholds as absent, which GetAsync also returned
                // as null. Validation is hoisted ahead of the read so a rejected
                // tag costs no round trip at all.
                var rowKeys = new List<string>((tags.Length * 2) + 1);
                foreach (var tag in tags)
                {
                    ValidateTag(tag);
                    rowKeys.Add(RowKey(tag, treeId, key));
                    rowKeys.Add(KeyRowKey(treeId, key, tag));
                }

                if (stageMarker)
                {
                    rowKeys.Add(CoveredMarkerKey(treeId));
                }

                var states = await _indexTree.GetManyAsync(rowKeys, cancellationToken).ConfigureAwait(false);

                // Staged in the order the per-tag loop staged them: tag-major
                // row, then its key-major mirror, tag by tag, then the marker.
                foreach (var rowKey in rowKeys)
                {
                    var (state, delta) = MintFlagEnableRow(states.GetValueOrDefault(rowKey));
                    builder.SetWithDelta(rowKey, state, delta, _membershipMode);
                }
            }
            else
            {
                foreach (var tag in tags)
                {
                    ValidateTag(tag);
                    builder.Set(RowKey(tag, treeId, key), Flag);
                    builder.Set(KeyRowKey(treeId, key, tag), Flag);
                }

                if (stageMarker)
                {
                    builder.Set(CoveredMarkerKey(treeId), Flag);
                }
            }
            await builder.CommitAsync(cancellationToken).ConfigureAwait(false);
            MarkAccepted(treeId);
            if (stageMarker)
            {
                await RecordHintedAsync(treeId).ConfigureAwait(false);
            }
            return;
        }

        // Eventual (or atomic with no tags): two independent durable writes.
        // The value write registers the subject tree, so once it succeeds the
        // open-mode existence probe the tag write would otherwise issue
        // (TreeExistsAsync, a grain call plus its registry read) can only
        // answer "registered": record the tree as accepted instead.
        await subject.SetAsync(key, value, cancellationToken).ConfigureAwait(false);
        if (tags.Length > 0)
        {
            MarkAccepted(treeId);
            await AddTagsForKeyAsync(treeId, key, tags, cancellationToken).ConfigureAwait(false);
        }
    }

    // Mints a flag-enable for a single membership row under a flag membership
    // mode, returning the pair (mergedStateBytes, enableDeltaBytes):
    //  - mergedStateBytes is the serialised flag state after folding the freshly
    //    minted enable dot into the row's current state, stored as the row's LWW
    //    value so a local presence read decodes it without replaying the delta;
    //  - enableDeltaBytes is the serialised typed OrFlagDelta / RwFlagDelta that
    //    rides the atomic write so every other cluster converges the row by
    //    folding the same enable dot.
    // The enable dot is minted exactly once here and persisted verbatim on the
    // saga's per-entry delta carry, so a reminder-driven saga replay reuses the
    // identical dot and never authors a duplicate enable. An aborting saga drops
    // the staged enable on every cluster exactly as it drops the staged value
    // write (the enable never became visible), so a flag enable needs no
    // byte-inverse disable for compensation. The caller reads the row's current
    // state (null when absent) - batched across every row of the write - so this
    // step is pure.
    private (byte[] State, byte[] Delta) MintFlagEnableRow(byte[]? bytes)
    {
        var replicaId = _replicaId!;
        switch (_membershipMode)
        {
            case LatticeMergeMode.OrFlag:
            {
                var flag = bytes is null ? new OrFlag() : JsonLatticeSerializer<OrFlag>.Default.Deserialize(bytes);
                var counter = ObservedRemoveDots.NextCounter(flag, replicaId);
                var delta = new OrFlagDelta
                {
                    Enables = new[] { new OrSetDot { ReplicaId = replicaId, Counter = counter } },
                    Disables = Array.Empty<OrSetDot>(),
                };
                flag.MergeDelta(delta);
                return (
                    JsonLatticeSerializer<OrFlag>.Default.Serialize(flag),
                    JsonLatticeSerializer<OrFlagDelta>.Default.Serialize(delta));
            }
            case LatticeMergeMode.RwFlag:
            {
                var flag = bytes is null ? new RwFlag() : JsonLatticeSerializer<RwFlag>.Default.Deserialize(bytes);
                var counter = ObservedRemoveDots.NextCounter(flag, replicaId);
                var delta = new RwFlagDelta
                {
                    Enables = new[] { new OrSetDot { ReplicaId = replicaId, Counter = counter } },
                    Disables = Array.Empty<OrSetDot>(),
                    Tombstones = ObservedRemoveDots.ObservedDisables(flag),
                };
                flag.MergeDelta(delta);
                return (
                    JsonLatticeSerializer<RwFlag>.Default.Serialize(flag),
                    JsonLatticeSerializer<RwFlagDelta>.Default.Serialize(delta));
            }
            default:
                throw new InvalidOperationException(
                    $"MintFlagEnableRow is only valid under a flag membership mode, not '{_membershipMode}'.");
        }
    }

    // A membership row buffered by the read-only scan of ReconcileSubjectAsync
    // for orphan removal or missing-mirror repair. Both kinds of write wait
    // until the index-tree scan has fully drained (see issue 1351).
    private readonly record struct OrphanCandidate(string RowKey, string Tree, string Key, string Tag);

    internal async Task<TagReconcileReport> ReconcileSubjectAsync(string treeId, string? startInclusive, string? endExclusive, CancellationToken cancellationToken)
    {
        var subject = SubjectTreeFor(treeId);

        var live = new HashSet<string>(StringComparer.Ordinal);
        var keysScanned = 0;
        await foreach (var k in subject.ScanKeysAsync(startInclusive, endExclusive, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            live.Add(k);
            keysScanned++;
        }

        // Collect orphan candidates in a first, read-only pass, then delete them
        // in a second pass. Deleting membership rows while the index-tree scan is
        // still streaming mutates the very tree being enumerated: an orphan delete
        // can trigger a leaf merge that relocates a not-yet-visited page, so the
        // paginated cursor skips a contiguous tail of rows and leaves them
        // stranded (issue 1351). Draining the scan fully before the first write
        // keeps enumeration over a structurally stable tree, so every membership
        // row is visited exactly once regardless of page size or concurrent
        // readers.
        var rowsScanned = 0;
        List<OrphanCandidate>? candidates = null;
        List<OrphanCandidate>? mirrorWindow = null;
        List<OrphanCandidate>? missingMirrors = null;
        await foreach (var rowKey in ScanLiveKeysAsync(null, null, cancellationToken).ConfigureAwait(false))
        {
            if (rowKey.Length > 0 && rowKey[0] == Sep)
            {
                continue; // reserved hint row
            }
            if (!TryLocateRow(rowKey, out var segments))
            {
                continue;
            }
            // Tree and range filters reject on the row key's own spans, so a row
            // belonging to another tree - or outside the requested range - is
            // discarded without cutting a single substring out of it.
            if (!RowTreeEquals(rowKey, segments, treeId))
            {
                continue;
            }
            if (startInclusive is not null && CompareRowKeyTo(rowKey, segments, startInclusive) < 0)
            {
                continue;
            }
            if (endExclusive is not null && CompareRowKeyTo(rowKey, segments, endExclusive) >= 0)
            {
                continue;
            }
            rowsScanned++;
            var key = RowKeySegment(rowKey, segments);
            var candidate = new OrphanCandidate(rowKey, treeId, key, RowTag(rowKey, segments));
            if (!live.Contains(key))
            {
                (candidates ??= []).Add(candidate);
            }

            // A prior partial removal can leave a posting without its mirror.
            // Check the same posting stream in bounded read-only windows; defer
            // repairs, like deletions, until the scan has fully drained.
            (mirrorWindow ??= new List<OrphanCandidate>(OrphanVerifyWindow)).Add(candidate);
            if (mirrorWindow.Count == OrphanVerifyWindow)
            {
                missingMirrors = await FindMissingMirrorsAsync(mirrorWindow, missingMirrors, cancellationToken).ConfigureAwait(false);
                mirrorWindow.Clear();
            }
        }

        if (mirrorWindow is { Count: > 0 })
        {
            missingMirrors = await FindMissingMirrorsAsync(mirrorWindow, missingMirrors, cancellationToken).ConfigureAwait(false);
        }

        var orphans = 0;
        if (candidates is not null)
        {
            orphans = await DeleteConfirmedOrphansAsync(subject, candidates, cancellationToken).ConfigureAwait(false);
        }

        if (missingMirrors is not null)
        {
            await RepairMissingMirrorsAsync(subject, missingMirrors, cancellationToken).ConfigureAwait(false);
        }

        return new TagReconcileReport(1, keysScanned, rowsScanned, orphans);
    }

    private async Task<List<OrphanCandidate>?> FindMissingMirrorsAsync(
        List<OrphanCandidate> window,
        List<OrphanCandidate>? missing,
        CancellationToken cancellationToken)
    {
        var keys = new List<string>(window.Count);
        foreach (var row in window)
        {
            keys.Add(KeyRowKey(row.Tree, row.Key, row.Tag));
        }
        var result = await _indexTree.GetManyWithGateAccountingAsync(keys, cancellationToken).ConfigureAwait(false);
        RequireCompleteReconcileRead(result);
        for (var i = 0; i < window.Count; i++)
        {
            if (!result.Values.TryGetValue(keys[i], out var bytes) || !IsRowLive(bytes))
            {
                (missing ??= []).Add(window[i]);
            }
        }
        return missing;
    }

    private async Task RepairMissingMirrorsAsync(
        ILattice subject,
        List<OrphanCandidate> missing,
        CancellationToken cancellationToken)
    {
        for (var start = 0; start < missing.Count; start += OrphanVerifyWindow)
        {
            var end = Math.Min(start + OrphanVerifyWindow, missing.Count);
            var subjectKeys = new HashSet<string>(StringComparer.Ordinal);
            var rowKeys = new List<string>((end - start) * 2);
            for (var i = start; i < end; i++)
            {
                var row = missing[i];
                subjectKeys.Add(row.Key);
                rowKeys.Add(row.RowKey);
                rowKeys.Add(KeyRowKey(row.Tree, row.Key, row.Tag));
            }

            // The subject may have reappeared after the failed delete, or the
            // retained posting may since have been removed. Re-verify both;
            // never recreate a mirror from a stale or gate-filtered absence.
            // The two reads are independent, so they are issued together; both
            // must still be complete before anything is written.
            var subjectsRead = subject.GetManyWithGateAccountingAsync([.. subjectKeys], cancellationToken);
            var rowsRead = _indexTree.GetManyWithGateAccountingAsync(rowKeys, cancellationToken);
            var subjects = await subjectsRead.ConfigureAwait(false);
            var rows = await rowsRead.ConfigureAwait(false);
            RequireCompleteReconcileRead(subjects);
            RequireCompleteReconcileRead(rows);

            List<KeyValuePair<string, byte[]>>? batch = null;
            List<Task>? wave = null;
            for (var i = start; i < end; i++)
            {
                var row = missing[i];
                var mirrorKey = rowKeys[(i - start) * 2 + 1];
                byte[]? mirror = null;
                if (!subjects.Values.ContainsKey(row.Key)
                    || !rows.Values.TryGetValue(row.RowKey, out var posting) || !IsRowLive(posting)
                    || (rows.Values.TryGetValue(mirrorKey, out mirror) && IsRowLive(mirror)))
                {
                    continue;
                }

                switch (_membershipMode)
                {
                    case LatticeMergeMode.OrFlag:
                        // The complete verification read already holds the
                        // mirror's current state, so the enable is minted from
                        // it rather than re-read per row. EnableDeltaFor's fresh
                        // counter floor makes the dot safe even against a row
                        // that changed since the read (#2208).
                        var delta = OrFlagAccessor.EnableDeltaFor(OrFlagAccessor.DecodeFlag(mirror), _replicaId!);
                        (batch ??= new(end - start)).Add(new KeyValuePair<string, byte[]>(
                            mirrorKey, JsonLatticeSerializer<OrFlagDelta>.Default.Serialize(delta)));
                        break;
                    case LatticeMergeMode.RwFlag:
                        // An RW enable tombstones the disables it observes, so it
                        // stays a per-row read-and-apply at write time.
                        (wave ??= new List<Task>(end - start)).Add(WriteRowAsync(mirrorKey, cancellationToken));
                        break;
                    default:
                        (batch ??= new(end - start)).Add(new KeyValuePair<string, byte[]>(mirrorKey, Flag));
                        break;
                }
            }
            if (batch is not null)
            {
                await (_membershipMode == LatticeMergeMode.OrFlag
                    ? _indexTree.ApplyCrdtDeltaManyAsync(batch, LatticeMergeMode.OrFlag, cancellationToken)
                    : _indexTree.SetManyAsync(batch, cancellationToken)).ConfigureAwait(false);
            }
            if (wave is not null)
            {
                await Task.WhenAll(wave).ConfigureAwait(false);
            }
        }
    }

    private static void RequireCompleteReconcileRead(GatedMultiReadResult result)
    {
        if (!result.IsComplete)
        {
            // A successful report certifies the subject fingerprint in the
            // coordinator. Skipping a gated window would bank an incomplete
            // repair that a later, unchanged fingerprint never revisits.
            throw new InvalidOperationException(
                "Tag-index reconciliation cannot complete because the access gate pruned a required verification read. "
                + "Retry after the gate permits all required keys.");
        }
    }

    /// <summary>
    /// Maximum number of candidate keys re-verified against the subject tree in
    /// one call by <see cref="DeleteConfirmedOrphansAsync"/>.
    /// </summary>
    /// <remarks>
    /// The candidate list is request-sized - a scan of a large tree can produce
    /// arbitrarily many orphan rows - so the confirmation cannot be issued as a
    /// single unbounded read. It is windowed at the same 32 the rest of this
    /// file uses, matching <see cref="AndQueryCandidateWindow"/>, whose shape
    /// (confirm a request-sized candidate set against the subject tree) is
    /// identical.
    /// </remarks>
    internal const int OrphanVerifyWindow = 32;

    /// <summary>
    /// Re-verifies candidate orphan rows against the subject tree and deletes
    /// the rows whose key is confirmed absent.
    /// </summary>
    /// <remarks>
    /// Re-verification is needed because the live set is a point-in-time
    /// snapshot, so a key written concurrently after the snapshot (value first,
    /// then tags) could otherwise have its freshly-committed tag rows destroyed
    /// as false orphans.
    /// <para>
    /// Confirmation is per <em>key</em>, not per row: a key carrying T tags
    /// contributes T candidate rows, all naming the same key, so probing each
    /// row separately paid T identical reads for one answer. Folding the
    /// candidates to their distinct keys and confirming a window of them in one
    /// batched read reduces a scan's confirmation traffic from one call per
    /// candidate row to one call per 32 distinct keys.
    /// </para>
    /// <para>
    /// The confirmation reads through the gate-accounting overload because this
    /// loop concludes from a key's <em>absence</em>: a read filtered by the
    /// access gate is indistinguishable from a genuinely missing key on the
    /// plain overload, so a gated reconcile could delete live membership rows
    /// for keys the gate merely hid. When a window reports any gate-pruned key
    /// no key in the window is classified and reconciliation fails explicitly.
    /// A completed report would let the coordinator bank the subject fingerprint
    /// and skip the incomplete repair on later sweeps after the gate clears.
    /// </para>
    /// </remarks>
    private async Task<int> DeleteConfirmedOrphansAsync(
        ILattice subject,
        List<OrphanCandidate> candidates,
        CancellationToken cancellationToken)
    {
        var absent = await ConfirmAbsentKeysAsync(subject, candidates, cancellationToken).ConfigureAwait(false);
        if (absent.Count == 0)
        {
            return 0;
        }

        var orphans = 0;
        List<Task>? wave = null;
        foreach (var candidate in candidates)
        {
            if (!absent.Contains(candidate.Key))
            {
                continue;
            }

            // In a flag membership mode this authors a disable delta (the scan
            // already filtered out already-disabled rows), never a plain delete
            // - so orphan cleanup also ships a typed delta. Independent orphan
            // pairs overlap, with at most one row removal in flight per pair.
            wave ??= new List<Task>(RemoveRowConcurrencyLimit);
            wave.Add(RemoveOrphanRowsAsync(candidate, cancellationToken));
            orphans++;

            if (wave.Count >= RemoveRowConcurrencyLimit)
            {
                await Task.WhenAll(wave).ConfigureAwait(false);
                wave.Clear();
            }
        }

        if (wave is { Count: > 0 })
        {
            await Task.WhenAll(wave).ConfigureAwait(false);
        }

        return orphans;
    }

    private async Task RemoveOrphanRowsAsync(OrphanCandidate candidate, CancellationToken cancellationToken)
    {
        // Reconcile discovers candidates through live postings, not reserved
        // mirrors. Keep that retry anchor until the mirror removal succeeds;
        // otherwise a partial failure strands an undiscoverable mirror.
        await RemoveRowAsync(KeyRowKey(candidate.Tree, candidate.Key, candidate.Tag), cancellationToken).ConfigureAwait(false);
        await RemoveRowAsync(candidate.RowKey, cancellationToken).ConfigureAwait(false);
    }

    private async Task<HashSet<string>> ConfirmAbsentKeysAsync(
        ILattice subject,
        List<OrphanCandidate> candidates,
        CancellationToken cancellationToken)
    {
        var absent = new HashSet<string>(StringComparer.Ordinal);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var window = new List<string>(OrphanVerifyWindow);

        foreach (var candidate in candidates)
        {
            if (!seen.Add(candidate.Key))
            {
                continue;
            }

            window.Add(candidate.Key);
            if (window.Count < OrphanVerifyWindow)
            {
                continue;
            }

            await ConfirmWindowAsync(subject, window, absent, cancellationToken).ConfigureAwait(false);
            window.Clear();
        }

        if (window.Count > 0)
        {
            await ConfirmWindowAsync(subject, window, absent, cancellationToken).ConfigureAwait(false);
        }

        return absent;
    }

    private static async Task ConfirmWindowAsync(
        ILattice subject,
        List<string> window,
        HashSet<string> absent,
        CancellationToken cancellationToken)
    {
        var result = await subject
            .GetManyWithGateAccountingAsync(window, cancellationToken)
            .ConfigureAwait(false);

        RequireCompleteReconcileRead(result);

        foreach (var key in window)
        {
            if (!result.Values.ContainsKey(key))
            {
                absent.Add(key);
            }
        }
    }

    internal async Task<TagReconcileReport> ReconcileAllAsync(string? startInclusive, string? endExclusive, CancellationToken cancellationToken)
    {
        var trees = await GetCoveredTreesAsync(cancellationToken).ConfigureAwait(false);
        var report = TagReconcileReport.Empty;
        foreach (var treeId in trees)
        {
            report = report.Combine(await ReconcileSubjectAsync(treeId, startInclusive, endExclusive, cancellationToken).ConfigureAwait(false));
        }
        return report;
    }

    internal async IAsyncEnumerable<TaggedKey> MultiQueryAsync(string[] tags, bool all, string? onlyTree, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        IReadOnlyList<string> trees = onlyTree is not null
            ? new[] { onlyTree }
            : await GetCoveredTreesAsync(cancellationToken).ConfigureAwait(false);

        foreach (var treeId in trees)
        {
            await foreach (var key in QueryAsync(treeId, tags, all, cancellationToken).ConfigureAwait(false))
            {
                yield return new TaggedKey(treeId, key);
            }
        }
    }

    // ── Covered-tree markers ─────────────────────────────────────────

    internal async Task<IReadOnlyList<string>> GetCoveredTreesAsync(CancellationToken cancellationToken)
    {
        // Marker rows are authoritative and read fresh on every call: each is an
        // independent idempotent row, so concurrent first-time writes from
        // different subjects never clobber each other (unlike a single joined
        // blob), and a long-lived index object can never serve a stale set.
        var set = new SortedSet<string>(StringComparer.Ordinal);
        var end = LatticeKeyRange.PrefixUpperBound(CoveredMarkerPrefix);
        await foreach (var rowKey in _indexTree.ScanKeysAsync(CoveredMarkerPrefix, end, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            set.Add(rowKey[CoveredMarkerPrefix.Length..]);
        }

        if (set.Count > 0)
        {
            ReplaceHintedTrees(set);
            return set.ToList();
        }

        // Self-heal: no markers yet (e.g. an index populated before markers
        // existed). Rebuild the distinct covered-tree set from a full membership
        // self-scan and persist a marker for each discovered tree.
        await foreach (var rowKey in _indexTree.ScanKeysAsync(cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            if (rowKey.Length > 0 && rowKey[0] == Sep)
            {
                continue;
            }
            if (TryLocateRow(rowKey, out var segments))
            {
                AddRowTree(set, rowKey, segments);
            }
        }
        await WriteMarkerRowsAsync(set, cancellationToken).ConfigureAwait(false);
        ReplaceHintedTrees(set);
        return set.ToList();
    }

    private void ReplaceHintedTrees(SortedSet<string> set)
    {
        var hinted = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        foreach (var treeId in set)
        {
            hinted.TryAdd(treeId, 0);
        }
        Volatile.Write(ref _caches.HintedTrees, hinted);
    }

    // Persists one covered-tree marker per discovered tree for the self-heal
    // above. The markers used to be written one awaited WriteRowAsync at a time;
    // they are distinct, independent, idempotent rows, so their relative order is
    // immaterial. Under LwwRegister every marker is the same constant presence
    // value, so the whole set collapses into one SetManyAsync, which fans out to
    // the owning shards in parallel and is non-atomic exactly as the loop was.
    // Under a flag mode each marker is an enable delta minted against its own
    // row, so they cannot collapse into one value write; they are issued in a
    // wave bounded by RemoveRowConcurrencyLimit instead, as the flag-mode add
    // does.
    private async Task WriteMarkerRowsAsync(SortedSet<string> treeIds, CancellationToken cancellationToken)
    {
        if (treeIds.Count == 0)
        {
            return;
        }

        if (!FlagMode)
        {
            var entries = new List<KeyValuePair<string, byte[]>>(treeIds.Count);
            foreach (var treeId in treeIds)
            {
                entries.Add(new KeyValuePair<string, byte[]>(CoveredMarkerKey(treeId), Flag));
            }
            await _indexTree.SetManyAsync(entries, cancellationToken).ConfigureAwait(false);
            return;
        }

        var wave = new List<Task>(Math.Min(treeIds.Count, RemoveRowConcurrencyLimit));
        foreach (var treeId in treeIds)
        {
            wave.Add(WriteRowAsync(CoveredMarkerKey(treeId), cancellationToken));
            if (wave.Count >= RemoveRowConcurrencyLimit)
            {
                await Task.WhenAll(wave).ConfigureAwait(false);
                wave.Clear();
            }
        }

        if (wave.Count > 0)
        {
            await Task.WhenAll(wave).ConfigureAwait(false);
        }
    }

    // The hint cache is only a write-dedup memo (reads go to GetCoveredTreesAsync,
    // which is authoritative): a stale cache at worst stages a redundant idempotent
    // marker write, never a missed one.
    private bool IsHinted(string treeId) =>
        Volatile.Read(ref _caches.HintedTrees) is { } hinted && hinted.ContainsKey(treeId);

    // Records that this tree's covered marker has been written, then ensures the
    // reconcile schedule, which the first marker write for a tree triggers.
    private Task RecordHintedAsync(string treeId)
    {
        var hinted = Volatile.Read(ref _caches.HintedTrees);
        if (hinted is null)
        {
            hinted = Interlocked.CompareExchange(
                ref _caches.HintedTrees,
                new ConcurrentDictionary<string, byte>(StringComparer.Ordinal),
                null) ?? Volatile.Read(ref _caches.HintedTrees)!;
        }
        hinted.TryAdd(treeId, 0);

        // First time this index covers a tree it is materialised: ensure the
        // background reconciliation coordinator's schedule reminder. Idempotent
        // and best-effort - a tagging write must never fail because the
        // coordinator could not be scheduled (on-demand ReconcileAsync still
        // works, and the next covered-tree write retries).
        return EnsureReconcileScheduleAsync();
    }

    private async Task EnsureReconcileScheduleAsync()
    {
        try
        {
            var coordinator = _grainFactory.GetGrain<ITagIndexReconcileGrain>(_indexName);
            await coordinator.EnsureScheduleAsync().ConfigureAwait(false);
        }
        catch
        {
            // Swallowed by design: auto-enabling the background coordinator is a
            // convenience, not a correctness requirement for the tagging write.
        }
    }

    private static string CoveredMarkerKey(string treeId) => string.Concat(CoveredMarkerPrefix, treeId);

    // ── Acceptance validation ────────────────────────────────────────

    private ILattice SubjectTreeFor(string treeId) =>
        string.Equals(treeId, _subjectTreeId, StringComparison.Ordinal)
            ? _subjectTree
            : _grainFactory.GetGrain<ILattice>(treeId);

    private void CheckAllowlist(string treeId)
    {
        if (_allowlist is not null && !_allowlist.Contains(treeId))
        {
            throw new ArgumentException($"Tree '{treeId}' is not in the tag index's allowed-tree set.", nameof(treeId));
        }
    }

    private async Task EnsureExistsAsync(string treeId, CancellationToken cancellationToken)
    {
        if (_allowlist is not null)
        {
            return; // closed mode is enforced by CheckAllowlist
        }
        if (_caches.AcceptedTrees.ContainsKey(treeId))
        {
            return;
        }
        var tree = SubjectTreeFor(treeId);
        if (!await tree.TreeExistsAsync(cancellationToken).ConfigureAwait(false))
        {
            throw new InvalidOperationException(
                $"Tree '{treeId}' is not registered; write a value to it (e.g. via SetValueWithTags) before tagging its keys, or supply a closed allowlist of accepted trees.");
        }
        _caches.AcceptedTrees.TryAdd(treeId, 0);
    }

    // Records that a value write to the subject tree just succeeded, which
    // proves the tree is registered (the write registers it), so a following
    // open-mode tag write need not probe TreeExistsAsync for it.
    private void MarkAccepted(string treeId)
    {
        if (_allowlist is null)
        {
            _caches.AcceptedTrees.TryAdd(treeId, 0);
        }
    }

    // Above this many tags the linear dedup scan below is outgrown by a hash
    // set; a tag write or query in practice carries a handful of tags, so a
    // HashSet - and its bucket and entry arrays - is pure overhead on the
    // common path. Larger tag sets keep the O(n) set membership to avoid the
    // O(n^2) linear scan.
    private const int TagLinearDedupThreshold = 16;

    private static string[] NormalizeTags(string[]? tags)
    {
        if (tags is null || tags.Length == 0)
        {
            return Array.Empty<string>();
        }

        // Filled in place at the exactly-known upper bound rather than built in
        // a List and copied out. The loop admits at most one entry per element,
        // so tags.Length sizes the result exactly; the List shape materialised
        // the same payload twice - once into the list's own backing array and
        // again into the array ToArray returns - plus the list header. Writing
        // straight into the result leaves a single allocation on the common
        // duplicate-free path, and a second one only when a duplicate forces
        // the trim below.
        var result = new string[tags.Length];
        var count = 0;
        if (tags.Length <= TagLinearDedupThreshold)
        {
            // Small tag sets (the overwhelming common case) dedup against the
            // accumulating result with an ordinal linear scan and allocate no
            // HashSet. Semantics are identical to the set path: ValidateTag is
            // run for every element including duplicates, and first-seen order
            // is preserved.
            foreach (var tag in tags)
            {
                ValidateTag(tag);
                if (!ContainsOrdinal(result, count, tag))
                {
                    result[count++] = tag;
                }
            }
        }
        else
        {
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var tag in tags)
            {
                ValidateTag(tag);
                if (seen.Add(tag))
                {
                    result[count++] = tag;
                }
            }
        }
        return count == result.Length ? result : result[..count];
    }

    /// <summary>
    /// Ordinal linear membership test over the filled prefix of a tag buffer.
    /// </summary>
    private static bool ContainsOrdinal(string[] values, int count, string value)
    {
        for (var i = 0; i < count; i++)
        {
            if (string.Equals(values[i], value, StringComparison.Ordinal))
            {
                return true;
            }
        }
        return false;
    }

    private static void ValidateTag(string tag)
    {
        ArgumentException.ThrowIfNullOrEmpty(tag);
        if (tag.Contains(Sep))
        {
            throw new ArgumentException("A tag must not contain the NUL ('\\0') separator character.", nameof(tag));
        }
    }

    private static void ValidateTreeId(string treeId)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        if (treeId.Contains(Sep))
        {
            throw new ArgumentException("A tree id must not contain the NUL ('\\0') separator character.", nameof(treeId));
        }
    }

    // ── Facade implementations ───────────────────────────────────────

    private sealed class KeyTags(LatticeTagIndexContext ctx, string treeId, string key) : ILatticeKeyTags
    {
        public Task<IReadOnlyList<string>> GetAsync(CancellationToken cancellationToken = default) =>
            ctx.GetTagsForKeyAsync(treeId, key, cancellationToken);

        public Task SetAsync(IEnumerable<string> tags, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(tags);
            return ctx.SetTagsForKeyAsync(treeId, key, Materialize(tags), cancellationToken);
        }

        public Task AddAsync(IEnumerable<string> tags, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(tags);
            return ctx.AddTagsForKeyAsync(treeId, key, Materialize(tags), cancellationToken);
        }

        public Task RemoveAsync(IEnumerable<string> tags, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(tags);
            return ctx.RemoveTagsForKeyAsync(treeId, key, Materialize(tags), cancellationToken);
        }

        private static IReadOnlyList<string> Materialize(IEnumerable<string> tags) =>
            tags as IReadOnlyList<string> ?? tags.ToList();
    }

    private sealed class TagQuery(LatticeTagIndexContext ctx, string treeId, string[] tags, bool all) : ILatticeTagQuery
    {
        public IAsyncEnumerator<string> GetAsyncEnumerator(CancellationToken cancellationToken = default) =>
            ctx.QueryAsync(treeId, tags, all, cancellationToken).GetAsyncEnumerator(cancellationToken);

        public async Task<int> CountAsync(CancellationToken cancellationToken = default)
        {
            var count = 0;
            await foreach (var _ in ctx.QueryAsync(treeId, tags, all, cancellationToken).ConfigureAwait(false))
            {
                count++;
            }
            return count;
        }
    }

    private sealed class ValueTagWrite(LatticeTagIndexContext ctx, string treeId, string key, byte[] value, string[] tags) : ILatticeValueTagWrite
    {
        private TagConsistency _consistency = TagConsistency.Eventual;

        public ILatticeValueTagWrite Atomic()
        {
            _consistency = TagConsistency.Atomic;
            return this;
        }

        public ILatticeValueTagWrite Eventual()
        {
            _consistency = TagConsistency.Eventual;
            return this;
        }

        public Task CommitAsync(CancellationToken cancellationToken = default) =>
            ctx.CommitValueWithTagsAsync(treeId, key, value, tags, _consistency, cancellationToken);
    }

    private sealed class MultiTreeView(LatticeTagIndexContext ctx) : ILatticeMultiTreeTagIndex
    {
        public string IndexName => ctx._indexName;

        public ILatticeTagIndex Tree(string treeId)
        {
            ValidateTreeId(treeId);
            return ctx.ForSubject(treeId);
        }

        public ILatticeMultiTreeTagQuery WithAllTags(params string[] tags) =>
            new MultiTagQuery(ctx, NormalizeTags(tags), all: true, onlyTree: null);

        public ILatticeMultiTreeTagQuery WithAnyTags(params string[] tags) =>
            new MultiTagQuery(ctx, NormalizeTags(tags), all: false, onlyTree: null);

        public Task<IReadOnlyList<string>> CoveredTreesAsync(CancellationToken cancellationToken = default) =>
            ctx.GetCoveredTreesAsync(cancellationToken);

        public IAsyncEnumerable<string> TagsAsync(CancellationToken cancellationToken = default) =>
            ctx.EnumerateTagsAsync(onlyTree: null, cancellationToken);

        public Task<TagReconcileReport> ReconcileAsync(string? startInclusive = null, string? endExclusive = null, CancellationToken cancellationToken = default) =>
            ctx.ReconcileAllAsync(startInclusive, endExclusive, cancellationToken);
    }

    private sealed class MultiTagQuery(LatticeTagIndexContext ctx, string[] tags, bool all, string? onlyTree) : ILatticeMultiTreeTagQuery
    {
        public ILatticeMultiTreeTagQuery InTree(string treeId)
        {
            ValidateTreeId(treeId);
            return new MultiTagQuery(ctx, tags, all, treeId);
        }

        public IAsyncEnumerator<TaggedKey> GetAsyncEnumerator(CancellationToken cancellationToken = default) =>
            ctx.MultiQueryAsync(tags, all, onlyTree, cancellationToken).GetAsyncEnumerator(cancellationToken);

        public async Task<int> CountAsync(CancellationToken cancellationToken = default)
        {
            var count = 0;
            await foreach (var _ in ctx.MultiQueryAsync(tags, all, onlyTree, cancellationToken).ConfigureAwait(false))
            {
                count++;
            }
            return count;
        }
    }
}
