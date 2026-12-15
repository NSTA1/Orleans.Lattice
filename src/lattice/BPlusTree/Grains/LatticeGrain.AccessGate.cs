using Microsoft.Extensions.DependencyInjection;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Access-gate enforcement wiring for the <see cref="LatticeGrain"/> data-plane
/// choke point. This partial resolves the caller subject, consults the
/// registered <see cref="ILatticeAccessGate"/> once per call, and honours the
/// system-origin bypass so internal machinery (replication-apply, saga legs,
/// maintenance) never self-filters.
/// </summary>
/// <remarks>
/// <para>
/// This partial wires the <b>read-path key-filter</b>: the
/// <see cref="LatticeAccessDecision.KeyFilter"/> a gate returns is applied
/// server-side, during enumeration, so unauthorized keys are pruned before any
/// value crosses the grain boundary to the caller. It also carries the
/// fail-closed allow/deny enforcement for writes, deletes, CRDT apply, atomic
/// writes, range-delete, and whole-tree operations, which throws
/// <see cref="LatticeAuthorizationDeniedException"/> on a denial, while a denied
/// point read reports the key as absent.
/// </para>
/// <para>
/// <b>Zero-cost default.</b> With only <c>AddLattice</c> registered the gate
/// is <see cref="NullLatticeAccessGate"/>, so <see cref="AuthorizeAsync"/>
/// returns a cached allow-all decision <em>without</em> resolving the caller
/// subject or allocating a request: the default read path is byte-for-byte
/// identical to the pre-gate behaviour, and the per-key scan loop sees a
/// <c>null</c> filter and does no per-key work. Subject resolution and the
/// gate call happen only once a real gate is registered.
/// </para>
/// </remarks>
internal sealed partial class LatticeGrain
{
    private ILatticeAccessGate? _accessGate;
    private bool _accessGateResolved;
    private ILatticeMembershipContext? _membershipContext;
    private bool _membershipContextResolved;

    /// <summary>
    /// The registered access gate, resolved once per activation. Always
    /// non-<c>null</c> in a normally configured host because <c>AddLattice</c>
    /// registers <see cref="NullLatticeAccessGate"/>; falls back to the null
    /// gate if the service is somehow unregistered so the read path never
    /// throws on a missing gate.
    /// </summary>
    private ILatticeAccessGate AccessGate
    {
        get
        {
            if (!_accessGateResolved)
            {
                _accessGate = services.GetService<ILatticeAccessGate>();
                _accessGateResolved = true;
            }
            return _accessGate ?? NullAccessGateFallback;
        }
    }

    /// <summary>
    /// The registered membership context, resolved once per activation, or
    /// <c>null</c> when unregistered (in which case the subject resolver yields
    /// <see cref="LatticeSubject.Anonymous"/>).
    /// </summary>
    private ILatticeMembershipContext? MembershipContext
    {
        get
        {
            if (!_membershipContextResolved)
            {
                _membershipContext = services.GetService<ILatticeMembershipContext>();
                _membershipContextResolved = true;
            }
            return _membershipContext;
        }
    }

    private static readonly ILatticeAccessGate NullAccessGateFallback = new NullLatticeAccessGate();

    private bool _tenantCrossingEnforced;
    private bool _tenantCrossingEnforcedResolved;

    /// <summary>
    /// <c>true</c> when the tenancy layer registered its
    /// <see cref="LatticeTenantCrossingEnforcementMarker"/>, i.e. a real tenant
    /// gate decides a cross-tenant crossing against delegated grants. Resolved
    /// once per activation.
    /// </summary>
    private bool IsTenantCrossingEnforced
    {
        get
        {
            if (!_tenantCrossingEnforcedResolved)
            {
                _tenantCrossingEnforced = services.GetService<LatticeTenantCrossingEnforcementMarker>() is not null;
                _tenantCrossingEnforcedResolved = true;
            }
            return _tenantCrossingEnforced;
        }
    }

    /// <summary>
    /// <c>true</c> when the access gate that runs after the reserved-namespace
    /// guard will decide a cross-tenant crossing: the tenancy marker is
    /// registered, the gate is a real one, and the turn does not bypass it.
    /// </summary>
    private bool AccessGateDecidesTenantCrossing =>
        IsTenantCrossingEnforced
        && AccessGate is not NullLatticeAccessGate
        && !LatticeAccessGateContext.IsGateBypassed;

    /// <summary>
    /// Resolves the caller subject and consults the access gate for a single
    /// data-plane request shape, returning the full
    /// <see cref="LatticeAccessDecision"/>. Skips the gate entirely (returning
    /// an allow-all decision) when the ambient turn is a system-origin call.
    /// </summary>
    /// <param name="operation">The operation shape being authorized.</param>
    /// <param name="key">The single key touched, or <c>null</c> for range / whole-set shapes.</param>
    /// <param name="rangeStart">The inclusive range start, or <c>null</c>.</param>
    /// <param name="rangeEnd">The range end, or <c>null</c>.</param>
    /// <param name="cancellationToken">Cancels subject resolution and authorization.</param>
    /// <returns>The gate's decision, or <see cref="LatticeAccessDecision.Allow"/> for a system-origin turn.</returns>
    private async ValueTask<LatticeAccessDecision> AuthorizeAsync(
        LatticeOperation operation,
        string? key,
        string? rangeStart,
        string? rangeEnd,
        CancellationToken cancellationToken)
    {
        // Gate-bypass: internal machinery (replication-apply, saga legs,
        // maintenance) and authorised view-maintenance traffic never
        // self-filter. One RequestContext lookup.
        if (LatticeAccessGateContext.IsGateBypassed)
        {
            return LatticeAccessDecision.Allow();
        }

        // No authorization configured: with only the default null gate there is
        // no decision to make and no filter to apply, so skip subject resolution
        // entirely. This keeps the default path byte-for-byte identical to the
        // pre-gate behaviour (no membership resolution, no request allocation)
        // and - crucially - avoids re-entrancy: an infrastructure add-on that
        // dogfoods a tree (for example the membership directory) reads that tree
        // through the public scan surface, and resolving the caller subject here
        // would recurse back into the very directory being read.
        var gate = AccessGate;
        if (gate is NullLatticeAccessGate)
        {
            // A null gate is a permissive policy, not a bypassed adjudication:
            // "every request is allowed" is a decision, and the caller is still an
            // ordinary tenant caller whose read must be metered. Charging here is
            // what keeps the null-gate case consistent across the whole read
            // surface - the static-helper seams charge it too - and stops an
            // unrelated composition choice (tenancy registered without an auth
            // add-on) from silently becoming a quota bypass. Safe against the
            // re-entrancy this arm exists to avoid, because the charge is a
            // synchronous rate-limiter probe that reads no tree.
            if (IsReadOperation(operation))
            {
                ThrowIfReadNotAdmitted();
            }

            return LatticeAccessDecision.Allow();
        }

        // Caller-identity resolution is itself infrastructure: the membership
        // context resolves the subject by reading its dogfooded directory trees
        // through the public scan surface, which would otherwise re-enter this
        // gate and recurse. The resolver enters a system-origin scope only on a
        // subject-cache miss (when it actually reads the directory), so those
        // internal reads bypass the gate; the warm cached/anonymous path
        // resolves synchronously with no scope. The gate is then consulted for
        // the caller's actual request.
        var subject = await LatticeAccessGateSubjectResolver
            .ResolveAsync(MembershipContext, cancellationToken);

        var request = new LatticeAccessRequest(TreeId, operation, subject, key, rangeStart, rangeEnd);
        var decision = await gate.AuthorizeAsync(in request, cancellationToken);

        // Per-tenant read admission. Every read verb on the facade funnels through
        // this one method, so charging the tenant's request-rate budget here covers
        // the whole read surface at once - and, more importantly, a read verb added
        // later inherits the charge instead of having to remember it. Previously
        // the rate limiter was reachable only from the write-mutation sites, so
        // MaxOpsPerSecond - documented as a cluster-wide ops/sec ceiling - did not
        // bind on reads at all, leaving the read plane with no fairness mechanism
        // and a tenant free to starve its neighbours with unbounded scans.
        //
        // Charged only on an ALLOWED read, and only after the gate has decided:
        // the tenant this is billed to is a caller assertion that only the gate
        // validates, so charging a denied read would let an unauthorized caller
        // drain another tenant's budget.
        if (IsReadOperation(operation) && decision.Allowed)
        {
            ThrowIfReadNotAdmitted();
        }

        return decision;
    }

    /// <summary>
    /// True for the operation shapes that constitute a read of tree data, and for
    /// no shape that mutates. Single-key reads, range reads and backup captures
    /// are all charged: a range scan is by far the more expensive of the three, so
    /// excluding it would leave the cheapest possible budget-free path to the most
    /// expensive possible work.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Written as a mask test rather than an exact <c>is ... or ...</c> match
    /// because <see cref="LatticeOperation"/> is a <c>[Flags]</c> enum and a
    /// composite request is a legitimate value. An exact match silently
    /// classified every composite as a non-read and so left it uncharged.
    /// </para>
    /// <para>
    /// <see cref="LatticeOperation.Backup"/> is included so this agrees with the
    /// tenancy gate's own <c>ReadOnlyMask</c>, which has always counted a backup
    /// as a read capability. The mutating half of a composite disqualifies it:
    /// such an operation is charged by <see cref="ThrowIfWriteNotAdmittedAsync"/>
    /// at its own call site, and counting it here as well would double-bill one
    /// operation.
    /// </para>
    /// </remarks>
    private static bool IsReadOperation(LatticeOperation operation)
        => (operation & ReadChargeMask) != 0 && (operation & WriteChargeMask) == 0;

    private const LatticeOperation ReadChargeMask =
        LatticeOperation.Read | LatticeOperation.RangeRead | LatticeOperation.Backup;

    private const LatticeOperation WriteChargeMask =
        LatticeOperation.Write | LatticeOperation.Delete | LatticeOperation.RangeDelete
        | LatticeOperation.CrdtApply | LatticeOperation.AtomicWrite | LatticeOperation.BulkLoad
        | LatticeOperation.Restore;

    /// <summary>
    /// Applies the per-tenant read charge once <paramref name="enforced"/> - a
    /// fail-closed authorization enforcement that throws on denial - has
    /// completed successfully. Used by the read seams that enforce through the
    /// static <c>LatticeAccessGateEnforcement</c> helpers rather than the local
    /// <c>AuthorizeAsync</c> choke point, so the whole read surface is charged
    /// uniformly regardless of which enforcement shape a verb uses.
    /// <para>
    /// Keeps the overwhelmingly common synchronously-completed case
    /// allocation-free rather than unconditionally building an async
    /// continuation, because this sits on the read hot path.
    /// </para>
    /// </summary>
    private ValueTask ChargeReadAsync(ValueTask enforced)
    {
        if (enforced.IsCompletedSuccessfully)
        {
            ThrowIfReadNotAdmitted();
            return default;
        }

        return AwaitThenChargeReadAsync(enforced);
    }

    private async ValueTask AwaitThenChargeReadAsync(ValueTask enforced)
    {
        await enforced;
        ThrowIfReadNotAdmitted();
    }

    /// <summary>
    /// Fail-closed enforcement for a single-key mutation
    /// (<see cref="LatticeOperation.Write"/> / <see cref="LatticeOperation.Delete"/>
    /// / <see cref="LatticeOperation.CrdtApply"/>). Throws
    /// <see cref="LatticeAuthorizationDeniedException"/> when the gate denies the
    /// key. Inherits the null-gate / system-origin zero-cost short-circuits, so it
    /// is allocation-free and never throws under the default null gate.
    /// </summary>
    private ValueTask EnforcePointAsync(LatticeOperation operation, string key, CancellationToken cancellationToken) =>
        LatticeAccessGateEnforcement.EnforcePointAsync(AccessGate, MembershipContext, TreeId, operation, key, cancellationToken);

    /// <summary>
    /// Fail-closed enforcement for a batch of single-key mutations, resolving the
    /// caller subject once and throwing on the first denied key. Used to authorize
    /// every key of a batch (and every leg of an atomic batch) before any write is
    /// applied.
    /// </summary>
    private ValueTask EnforceManyPointsAsync(LatticeOperation operation, IReadOnlyList<string> keys, CancellationToken cancellationToken) =>
        LatticeAccessGateEnforcement.EnforceManyPointsAsync(AccessGate, MembershipContext, TreeId, operation, keys, cancellationToken);

    /// <summary>
    /// Fail-closed hard-deny enforcement for a <see cref="LatticeOperation.RangeDelete"/>:
    /// a plain deny or a partial-coverage (filtered) allow both throw and delete
    /// nothing; only a uniform whole-range allow proceeds.
    /// </summary>
    private ValueTask EnforceRangeDeleteAsync(string? startInclusive, string? endExclusive, CancellationToken cancellationToken) =>
        LatticeAccessGateEnforcement.EnforceRangeDeleteAsync(AccessGate, MembershipContext, TreeId, startInclusive, endExclusive, cancellationToken);

    /// <summary>
    /// Fail-closed enforcement for a whole-tree operation carrying no key or range
    /// (<see cref="LatticeOperation.Admin"/> / <see cref="LatticeOperation.BulkLoad"/>).
    /// </summary>
    private ValueTask EnforceWholeTreeAsync(LatticeOperation operation, CancellationToken cancellationToken)
    {
        var enforced = LatticeAccessGateEnforcement.EnforceWholeTreeAsync(
            AccessGate, MembershipContext, TreeId, operation, cancellationToken);

        // Whole-tree reads (DiagnoseAsync, GetStorageUsageAsync, GetAllTreeIdsAsync,
        // GetHistoryRetentionAsync, WarmUpAsync) enforce through the static helper
        // rather than the local AuthorizeAsync seam, so they need the read charge
        // applied here to stay consistent with the rest of the read surface. Write
        // and admin operations are excluded: they are already charged by
        // ThrowIfWriteNotAdmittedAsync at their own call sites, and charging both
        // would double-bill a single operation.
        return IsReadOperation(operation) ? ChargeReadAsync(enforced) : enforced;
    }

    /// <summary>
    /// Fail-closed enforcement of the caller's right to read the <b>whole</b> of a
    /// <em>different</em> tree than this activation's own - the caller-supplied
    /// source of a <see cref="ILattice.MergeAsync"/>. Every other enforcement
    /// helper on this partial is hard-bound to <see cref="TreeId"/>, which is
    /// correct for an operation confined to this tree but leaves a cross-tree
    /// operation's far side ungoverned; this one is parameterised by the tree
    /// actually being read.
    /// <para>
    /// Hard-deny semantics (via
    /// <see cref="LatticeAccessGateEnforcement.EnforceUniformRangeReadAsync"/>):
    /// a plain deny <em>and</em> a partial-coverage (filtered) allow both throw.
    /// A merge copies the source in its entirety, so a filtered allow must be
    /// refused rather than silently narrowed to the authorized subset. Inherits
    /// the null-gate / system-origin zero-cost short-circuits, so a default host
    /// and all internal machinery pay nothing.
    /// </para>
    /// </summary>
    /// <param name="sourceTreeId">The tree whose entire contents the caller will read.</param>
    /// <param name="cancellationToken">Cancels subject resolution and authorization.</param>
    private ValueTask EnforceSourceTreeReadAsync(string sourceTreeId, CancellationToken cancellationToken) =>
        ChargeReadAsync(LatticeAccessGateEnforcement.EnforceUniformRangeReadAsync(
            AccessGate, MembershipContext, sourceTreeId, rangeStart: null, rangeEnd: null, cancellationToken));

    /// <summary>
    /// Fail-closed authorization of a snapshot's caller-supplied destination: whole-tree
    /// <see cref="LatticeOperation.Admin"/> on <paramref name="destinationTreeId"/>,
    /// decided by the access gate - and so by the tenant gate composed inside it - for
    /// that tree exactly as for any other. A snapshot creates its destination and fills
    /// it with this tree's contents, so authorizing only the source would let a caller
    /// stand up a populated tree at an id it holds nothing on. Inherits the null-gate /
    /// system-origin short-circuit, so first-party snapshots pay nothing.
    /// </summary>
    private ValueTask EnforceSnapshotDestinationAsync(string destinationTreeId, CancellationToken cancellationToken) =>
        LatticeAccessGateEnforcement.EnforceWholeTreeAsync(
            AccessGate, MembershipContext, destinationTreeId, LatticeOperation.Admin, cancellationToken);

    /// <summary>
    /// Fail-closed authorization check for a single-key point read
    /// (<see cref="LatticeOperation.Read"/>). Returns <c>true</c> when the caller
    /// may observe <paramref name="key"/>; a denied key returns <c>false</c> so
    /// the read surface can report the key as absent (not-found / empty) rather
    /// than throwing, matching point-read semantics. Inherits the null-gate /
    /// system-origin zero-cost short-circuit, so the default path returns a
    /// synchronously-completed <c>true</c> without resolving the subject.
    /// </summary>
    private async ValueTask<bool> IsPointReadAllowedAsync(string key, CancellationToken cancellationToken)
    {
        var decision = await AuthorizeAsync(
            LatticeOperation.Read, key, rangeStart: null, rangeEnd: null, cancellationToken);
        if (!decision.Allowed)
        {
            return false;
        }

        // A filtered allow (should not occur for a point request, but honour it
        // defensively) admits the key only when its predicate keeps it.
        return decision.KeyFilter is null || decision.KeyFilter(key);
    }

    /// <summary>
    /// Fail-closed authorization check for a <b>whole-tree</b> read that carries
    /// no key or range and whose result must not disclose that the tree exists
    /// (<see cref="ILattice.TreeExistsAsync"/>). Returns <c>true</c> when the
    /// caller may observe the tree at all; a denied caller returns <c>false</c>
    /// so the surface reports the tree as absent rather than throwing, which is
    /// what keeps "exists but I cannot read it" indistinguishable from "does not
    /// exist" (the same not-found-on-deny shape
    /// <see cref="IsPointReadAllowedAsync"/> uses per key).
    /// <para>
    /// A partial (prefix) allow - an allow carrying a
    /// <see cref="LatticeAccessDecision.KeyFilter"/> - counts as observable: the
    /// caller demonstrably may read part of the tree, so its existence is not a
    /// secret from them, and the per-key surfaces still prune the individual keys
    /// they may not see. This is deliberately weaker than
    /// <see cref="EnforceWholeTreeAsync"/>, which refuses a filtered allow because
    /// the volumetric aggregates it guards cannot be narrowed per key.
    /// </para>
    /// Inherits the null-gate / system-origin zero-cost short-circuit, so the
    /// default path returns a synchronously-completed <c>true</c> without
    /// resolving the subject.
    /// </summary>
    private async ValueTask<bool> IsWholeTreeReadAllowedAsync(CancellationToken cancellationToken)
    {
        var decision = await AuthorizeAsync(
            LatticeOperation.Read, key: null, rangeStart: null, rangeEnd: null, cancellationToken);
        return decision.Allowed;
    }

    /// <summary>
    /// Fail-closed enforcement for a batch of entry writes, authorizing every
    /// entry's key (plus any <paramref name="additionalDeleteKeys"/>) before any
    /// write is applied. Materializes the key list only when a real gate is
    /// active, so the default null-gate path allocates nothing and returns
    /// synchronously. Used by the multi-key and atomic write surfaces so a single
    /// denied key aborts the whole batch before commit.
    /// </summary>
    private ValueTask EnforceEntryWritesAsync(
        IReadOnlyList<KeyValuePair<string, byte[]>> entries,
        IReadOnlyList<string>? additionalDeleteKeys,
        CancellationToken cancellationToken,
        LatticeOperation operation = LatticeOperation.Write)
    {
        var gate = AccessGate;
        var deleteCount = additionalDeleteKeys?.Count ?? 0;
        if (LatticeAccessGateEnforcement.SkipsEnforcement(gate) || (entries.Count == 0 && deleteCount == 0))
        {
            return ValueTask.CompletedTask;
        }

        var keys = new List<string>(entries.Count + deleteCount);
        for (var i = 0; i < entries.Count; i++)
        {
            keys.Add(entries[i].Key);
        }

        if (additionalDeleteKeys is not null)
        {
            for (var i = 0; i < additionalDeleteKeys.Count; i++)
            {
                keys.Add(additionalDeleteKeys[i]);
            }
        }

        return LatticeAccessGateEnforcement.EnforceManyPointsAsync(
            gate, MembershipContext, TreeId, operation, keys, cancellationToken);
    }

    /// <summary>
    /// Fail-closed hard-deny enforcement for a read that cannot be narrowed by a
    /// per-key filter (a per-shard count aggregate or a content digest): a plain
    /// deny or a partial-coverage (filtered) allow both throw; only a uniform
    /// whole-range allow proceeds.
    /// </summary>
    private ValueTask EnforceUniformRangeReadAsync(string? startInclusive, string? endExclusive, CancellationToken cancellationToken) =>
        ChargeReadAsync(LatticeAccessGateEnforcement.EnforceUniformRangeReadAsync(
            AccessGate, MembershipContext, TreeId, startInclusive, endExclusive, cancellationToken));

    /// <summary>
    /// Resolves the read-path key-filter for a range scan
    /// (<see cref="LatticeOperation.RangeRead"/>) over the half-open range
    /// [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>).
    /// Returns <c>null</c> when no per-key filtering is required (a plain allow,
    /// or a system-origin turn), in which case the scan admits every key with no
    /// per-key work. A returned predicate keeps a key when it returns <c>true</c>.
    /// </summary>
    private async ValueTask<Func<string, bool>?> ResolveRangeReadKeyFilterAsync(
        string? startInclusive,
        string? endExclusive,
        CancellationToken cancellationToken)
    {
        var (filter, _) = await ResolveRangeReadCoverageAsync(
            startInclusive, endExclusive, cancellationToken);
        return filter;
    }

    /// <summary>
    /// Resolves the read-path key-filter for a range read exactly as
    /// <see cref="ResolveRangeReadKeyFilterAsync"/> does, and additionally
    /// reports which of the three possible gate outcomes produced it.
    /// <para>
    /// The decision is three-way (admit the range, narrow it, deny it) but the
    /// filter it is projected onto is two-way, so a plain deny and a partial
    /// allow are indistinguishable once the predicate is all that is left. That
    /// collapse is why a denied scan is reported to callers as an ordinary empty
    /// result. Keeping the coverage alongside the filter is what lets
    /// <see cref="GetRangeReadGateCoverageAsync"/> answer for it.
    /// </para>
    /// </summary>
    private async ValueTask<(Func<string, bool>? Filter, LatticeRangeReadGateCoverage Coverage)>
        ResolveRangeReadCoverageAsync(
            string? startInclusive,
            string? endExclusive,
            CancellationToken cancellationToken)
    {
        var decision = await AuthorizeAsync(
            LatticeOperation.RangeRead, key: null, startInclusive, endExclusive, cancellationToken);
        // Fail-closed: a plain deny carries no key-filter, so translate it into a
        // reject-all predicate here rather than returning null (which the scan
        // surface reads as "no filtering required" and would fail OPEN, admitting
        // every key of a range the caller is not authorized to read).
        if (!decision.Allowed)
        {
            return (static _ => false, LatticeRangeReadGateCoverage.Denied);
        }

        return decision.KeyFilter is null
            ? (null, LatticeRangeReadGateCoverage.Unrestricted)
            : (decision.KeyFilter, LatticeRangeReadGateCoverage.Filtered);
    }

    /// <inheritdoc />
    public async Task<LatticeRangeReadGateCoverage> GetRangeReadGateCoverageAsync(
        string? startInclusive = null,
        string? endExclusive = null,
        CancellationToken cancellationToken = default)
    {
        var (_, coverage) = await ResolveRangeReadCoverageAsync(
            startInclusive, endExclusive, cancellationToken);
        return coverage;
    }

    /// <summary>
    /// Resolves the read-path key-filter for a multi-key point read
    /// (<see cref="LatticeOperation.Read"/>, <c>GetMany</c>). A single request is
    /// issued for the tree and the returned filter (if any) is applied across the
    /// requested keys. Returns <c>null</c> when no per-key filtering is required.
    /// </summary>
    private async ValueTask<Func<string, bool>?> ResolveMultiReadKeyFilterAsync(
        CancellationToken cancellationToken)
    {
        var decision = await AuthorizeAsync(
            LatticeOperation.Read, key: null, rangeStart: null, rangeEnd: null, cancellationToken);
        // Fail-closed: see ResolveRangeReadKeyFilterAsync. A uniform deny must
        // prune every requested key, not fall through to an unfiltered read.
        if (!decision.Allowed)
        {
            return static _ => false;
        }

        return decision.KeyFilter;
    }
}
