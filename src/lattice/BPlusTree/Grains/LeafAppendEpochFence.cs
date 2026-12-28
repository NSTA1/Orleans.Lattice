using Orleans.Lattice.BPlusTree.State;
using Orleans.Storage;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// One leaf activation's side of the WAL append fence (epic #5605, design note
/// <c>spec/wal/design/LiveAdvanceDesign.md</c>, section 1). Claims the
/// activation's append epoch eagerly - persisted once to the leaf's own epoch row,
/// then claimed at every WAL partition before the activation's first append there
/// - and stamps every append with it while the fence gate is open.
/// </summary>
/// <remarks>
/// <para>
/// <b>Step 1, the epoch row.</b> The activation reads its leaf's epoch row and
/// writes the value plus one as a strict conditional write on the ETag it read.
/// Only claims write that row, so any conflict - an empty-ETag create race
/// included - means another activation claimed: this one is superseded, stops,
/// and deactivates. It never adopts the winner's row
/// (<c>TopologySeedPersist.WriteAdoptingBenignFirstCreateRaceAsync</c> is the
/// shape of #5593).
/// </para>
/// <para>
/// <b>Steps 2 and 3</b> run at the partition
/// (<see cref="IWalShardGrain.ClaimAppendEpochAsync"/>). A refusal returns the
/// value the claim must exceed; the activation persists that value plus one,
/// conditionally on the ETag it last wrote. Whatever the refusal came from - the
/// partition's retired floor, or an entry another claim raised - a row that has not
/// moved means this activation is still the leaf's, so it claims again above the
/// refusal; a row that has moved means another activation claimed and this one is
/// superseded.
/// </para>
/// <para>
/// <b>Fail safe.</b> Wherever the claim cannot complete for any reason other than
/// being superseded - a storage fault, a timeout, <see cref="MaxClaimRounds"/>
/// refusals - the append goes unstamped, which the partition always admits, and the
/// activation reports it to itself. It then keeps its view of the gate closed for
/// <see cref="ClaimFailureBackoff"/>, so a faulting store costs one claim attempt per
/// backoff window, not one per append. So the fence adds no failure a caller can
/// observe; only a superseded activation fails,
/// with a superseded-activation <see cref="LeafRetiredException"/>, which the seam that called the
/// leaf retries against the live activation.
/// </para>
/// <para>
/// <b>Concurrency.</b> The commit-log writer calls this from its outbound dispatch,
/// off the grain turn, so every field is guarded by <see cref="_sync"/>. Claims are
/// serialised per partition: concurrent appends to one partition share one claim.
/// </para>
/// </remarks>
internal sealed class LeafAppendEpochFence : ILeafAppendFence
{
    /// <summary>How many claim rounds an append makes at a partition before it goes unstamped.</summary>
    internal const int MaxClaimRounds = 8;

    /// <summary>How long an activation keeps its view of the gate closed after a "method unknown" failure.</summary>
    internal static readonly TimeSpan MethodUnknownBackoff = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long an activation keeps its view of the gate closed after a claim failed
    /// for a reason other than supersession, or ran out of rounds: it appends
    /// unstamped meanwhile, rather than re-attempting the claim on every append.
    /// </summary>
    internal static readonly TimeSpan ClaimFailureBackoff = TimeSpan.FromSeconds(30);

    private readonly object _sync = new();
    private readonly Dictionary<int, PartitionClaim> _partitions = new();
    private readonly Guid _leafId;

    // #5833, revision 2, B1: this activation's token, attributed to every append it makes.
    private readonly Guid _activation = Guid.NewGuid();

    // #5837, X1/X3/X7: the sibling id of the last narrow this activation durably wrote, or empty.
    private Guid _narrowTag;

    // #5837: the donor closes pending on the leaf's marker, as last read; every stamp carries
    // them, and a partition advances claimlessly only on a report that covered them all.
    private WalPendingClose _close1;
    private WalPendingClose _close2;
    private bool _closesOverCap;

    /// <summary>
    /// The donor closes still carried, each with the partitions its sibling's arm has
    /// resolved (a5e2e2ef's G4, A3): a stamp at partition p carries only the closes not
    /// resolved there. <see cref="_close1"/> and <see cref="_close2"/> are their union, for
    /// a reader covering every partition (the split's cut).
    /// </summary>
    private (WalPendingClose Close, bool[] ResolvedAt)[] _carried = [];

    /// <summary>Whether a donor bound is pending on the leaf's marker as last read: its own link unwitnessed (A6).</summary>
    private bool _boundPending;

    // #5837, rule D: appends in flight by drain epoch, so a split's drain waits only for
    // those that started before its narrow; and, while a split window is armed, the
    // highest own offset per partition of a record whose key moved, and whether an append
    // touching the window failed without reporting its offset.
    private readonly int[] _appendsInFlight = new int[2];
    private int _drainEpoch;
    private TaskCompletionSource? _drained;
    private bool _movedArmed;
    private string? _movedLow;
    private string? _movedHigh;
    private long[]? _movedOwnHigh;
    private bool _movedAmbiguous;
    private int _routingShard = -1;
    private long _routingGeneration;
    private readonly IWalAppendFenceGate _gate;
    private readonly IGrainStorage _storage;
    private readonly Action<long> _onSuperseded;
    private readonly KeyValuePair<string, object?> _treeTag;
    private readonly KeyValuePair<string, object?> _tenantTag;
    private GrainState<LeafAppendEpochState>? _row;
    private long _epoch;
    private Task<long>? _rowClaim;
    private Task? _bump;
    private bool _stale;
    private long _gateClosedUntilTicks;
    private long _handOffCloses;

    // #5840 review S4: pre-arm split closes this activation counted and has not yet spent
    // on a probed re-claim, and the highest epoch it relinquished at such a close.
    private int _reclaimAllowance;
    private bool _closeCounted;
    private long _relinquishedEpoch;

    // Bumped by every relinquish; a row claim that began under an older value is discarded
    // (R2). The epochs a row claim or a bump is writing, while one is in flight.
    private int _relinquishes;
    private long _claimingEpoch;
    private long _bumpingEpoch;
    private int _refusedUnallocated;
    private readonly bool _requireReachability;
    private int _reachability;

    private const int ReachabilityUnproven = 0;
    private const int ReachabilityProven = 1;
    private const int ReachabilityUnreachable = 2;

    /// <summary>
    /// A split sibling not yet reached by descent whose marker holds its donor's pending
    /// bound (#5837's latch exemption; a5e2e2ef's D1 on #5851): neither proven nor latched.
    /// It stamps <see cref="WalAppendStamp.PreArm"/> under the pre-arm gate only, never
    /// claims, arms or advances claimlessly, and proves again after a backoff.
    /// </summary>
    private const int ReachabilityDeferred = 3;

    private long _deferredReproveAtTicks;

    /// <summary>
    /// Whether this activation's proof read its marker and found no pending donor bound
    /// (a5e2e2ef's G3 on #5866). Only such a proof admits an eager-gate claim: a proof made
    /// under the pre-arm gate - a split birth's (P1) or by descent alone - is re-made, with
    /// the marker, before this activation's first eager claim, so a sibling never claims
    /// before its own link is witnessed.
    /// </summary>
    private bool _markerChecked;

    /// <summary>
    /// When a single unreachable verdict was taken, the tick count at which its backoff
    /// ends; 0 when none is pending (#5872, a5e2e2ef's R1-R2). Until a second unreachable
    /// verdict after that time, the activation is undecided: it appends unstamped and never
    /// claims, then proves again; it is never latched on one verdict alone.
    /// </summary>
    private long _unreachableSuspectedUntilTicks;

    /// <summary>
    /// Whether the pending unreachable suspicion demoted a proven or deferred activation,
    /// and the gate-view deadline its close set (#6711). A reachable verdict that is also a
    /// proof - the marker read, no donor bound pending - undoes both, rather than leaving
    /// the activation unable to fence a split close until the backoff ends.
    /// </summary>
    private bool _suspicionDemoted;

    private long _suspicionGateClosedUntilTicks;

    /// <summary>Creates the fence for one leaf activation.</summary>
    /// <param name="leafId">The leaf's grain key.</param>
    /// <param name="gate">The silo's view of the fence gate.</param>
    /// <param name="storage">The tree's grain storage provider, for the leaf's epoch row.</param>
    /// <param name="onSuperseded">Called once, with the epoch held, when the activation is found superseded; it deactivates the leaf.</param>
    /// <param name="treeTag">The leaf's tree tag, for its metrics.</param>
    /// <param name="tenantTag">The leaf's tenant tag, for its metrics.</param>
    /// <param name="requireReachabilityProof">
    /// Whether the activation may stamp only once it has proven it is reachable by descent
    /// (#5709): until then, and for good once it is found unreachable, its view of the gate
    /// reads closed, so it claims nothing and appends unstamped.
    /// </param>
    /// <param name="loadedStateCurrent">
    /// Whether the leaf's durable state row is still the one this activation loaded or last
    /// wrote, read fresh from storage (#5841, rule A). A claim's row write is followed by
    /// this read: an activation whose leaf another activation has since persisted - a split
    /// donor's narrowing above all - holds a stale span and must not claim. <see langword="null"/>
    /// skips the check (a fence built without a leaf, in tests).
    /// </param>
    public LeafAppendEpochFence(
        Guid leafId,
        IWalAppendFenceGate gate,
        IGrainStorage storage,
        Action<long> onSuperseded,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        bool requireReachabilityProof = false,
        Func<Task<bool>>? loadedStateCurrent = null)
    {
        ArgumentNullException.ThrowIfNull(gate);
        ArgumentNullException.ThrowIfNull(storage);
        ArgumentNullException.ThrowIfNull(onSuperseded);
        _leafId = leafId;
        _gate = gate;
        _storage = storage;
        _onSuperseded = onSuperseded;
        _treeTag = treeTag;
        _tenantTag = tenantTag;
        _requireReachability = requireReachabilityProof;
        _loadedStateCurrent = loadedStateCurrent;
    }

    private readonly Func<Task<bool>>? _loadedStateCurrent;

    /// <summary>This activation's <see cref="ClaimFailureBackoff"/>; test seam.</summary>
    internal TimeSpan ClaimFailureBackoffForTesting { get; set; } = ClaimFailureBackoff;

    /// <summary>The epoch this activation holds; 0 before its first claim.</summary>
    internal long Epoch
    {
        get
        {
            lock (_sync)
            {
                return _epoch;
            }
        }
    }

    /// <summary><see langword="true"/> once the activation has been found superseded.</summary>
    internal bool IsStale
    {
        get
        {
            lock (_sync)
            {
                return _stale;
            }
        }
    }

    /// <summary>The claim head at <paramref name="partition"/>, or <see langword="null"/> when it is not claimed under the current epoch.</summary>
    internal long? ClaimHead(int partition)
    {
        lock (_sync)
        {
            return _partitions.TryGetValue(partition, out var p) && _epoch > 0 && p.ClaimedEpoch == _epoch ? p.Head : null;
        }
    }

    /// <summary>The highest unstamped offset reported to this activation at <paramref name="partition"/>; -1 when none.</summary>
    internal long ReportedUnstamped(int partition)
    {
        lock (_sync)
        {
            return _partitions.TryGetValue(partition, out var p) ? p.ReportedUnstamped : -1;
        }
    }

    /// <summary>
    /// The live advance's view of <paramref name="partition"/> (epic #5605, member 4),
    /// read in one step: the claim head under the current epoch and the highest
    /// unstamped offset reported to this activation there. <see langword="false"/>
    /// when the activation cannot arm on the partition at all: it is superseded, its
    /// view of the gate is closed, or the partition is not claimed under its current
    /// epoch (never claimed, reset by an unloaded rejection, or awaiting a re-claim
    /// after a bump).
    /// </summary>
    internal bool TryGetArmingView(int partition, out long claimHead, out long reportedUnstamped)
    {
        lock (_sync)
        {
            if (!_stale
                && IsGateOpenLocked()
                && _epoch > 0
                && _partitions.TryGetValue(partition, out var p)
                && p.ClaimedEpoch == _epoch)
            {
                // #5833, revision 2 (B1): an arm's view is bounded by its foreign high,
                // presented as the head below which the activation must have read.
                claimHead = p.OnDemand ? p.ForeignHigh + 1 : p.Head;
                reportedUnstamped = p.ReportedUnstamped;
                return true;
            }
        }

        claimHead = -1;
        reportedUnstamped = -1;
        return false;
    }

    /// <inheritdoc />
    public ValueTask<WalAppendStamp?> StampForAsync(IWalShardGrain shard, int partition, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(shard);
        lock (_sync)
        {
            if (_stale)
            {
                throw LeafRetiredException.ForSupersededActivation(_leafId, _epoch);
            }

            if (IsDeferredStampingLocked())
            {
                // D1-D2: a deferred sibling stamps pre-arm, attributed to this activation,
                // and never reaches a claim; the dispatch still sends an unrouted write
                // unstamped (C4).
                return new ValueTask<WalAppendStamp?>(DecorateLocked(WalAppendStamp.PreArm(_leafId, _activation), partition));
            }

            if (!IsGateOpenLocked())
            {
                CountUnstampedReason();
                return new ValueTask<WalAppendStamp?>((WalAppendStamp?)null);
            }

            if (_epoch > 0 && _partitions.TryGetValue(partition, out var claimed) && claimed.ClaimedEpoch == _epoch)
            {
                return new ValueTask<WalAppendStamp?>(DecorateLocked(WalAppendStamp.ForLeaf(_leafId, _epoch, _activation), partition));
            }

            if (_gate.IsPreArmOpen)
            {
                // #5833, revision 2: no claim until the leaf arms here (ArmAsync); the
                // append goes pre-arm, which the partition admits on its routing
                // generation alone and attributes to this activation.
                return new ValueTask<WalAppendStamp?>(DecorateLocked(WalAppendStamp.PreArm(_leafId, _activation), partition));
            }

            if (_requireReachability && !_markerChecked)
            {
                // G3: the activation was proven without reading its marker (under the
                // pre-arm gate); it proves again, with the marker, before it claims. This
                // append goes unstamped meanwhile.
                _reachability = ReachabilityUnproven;
                AwaitDiagnostics.Count("leaf.stamp.none.reprove-with-marker");
                return new ValueTask<WalAppendStamp?>((WalAppendStamp?)null);
            }
        }

        return ClaimAsync(shard, partition, cancellationToken);
    }

    /// <summary>
    /// <paramref name="stamp"/> with the forward chain of the call in flight and this
    /// activation's persisted narrow tag (#5837, F2', X1); <see langword="null"/>, so the
    /// write is appended unstamped, for a chain past its bound (C4). Called under
    /// <see cref="_sync"/>.
    /// </summary>
    private WalAppendStamp? DecorateLocked(WalAppendStamp stamp, int partition)
    {
        if (!WalForwardChain.TryApply(ref stamp, WalForwardChain.Current))
        {
            AwaitDiagnostics.Count("leaf.stamp.none.forward-chain-bound");
            return null;
        }

        CarriedAtLocked(partition, out var close1, out var close2, out _);
        return _narrowTag == Guid.Empty && !close1.IsSet
            ? stamp
            : stamp with { ReaderTag = _narrowTag, Close1 = close1, Close2 = close2 };
    }

    /// <summary>
    /// The first two donor closes carried at <paramref name="partition"/> - not resolved
    /// there by the sibling's arm (G4, A3) - and whether more are. Called under
    /// <see cref="_sync"/>; allocates nothing.
    /// </summary>
    private void CarriedAtLocked(int partition, out WalPendingClose close1, out WalPendingClose close2, out bool overCap)
    {
        close1 = default;
        close2 = default;
        overCap = false;
        var n = 0;
        foreach (var (close, resolvedAt) in _carried)
        {
            if (partition >= 0 && partition < resolvedAt.Length && resolvedAt[partition])
            {
                continue;
            }

            if (n == 0)
            {
                close1 = close;
            }
            else if (n == 1)
            {
                close2 = close;
            }
            else
            {
                overCap = true;
            }

            n++;
        }
    }

    /// <inheritdoc />
    public int BeginAppend(in WalRoutingStamp routing)
    {
        lock (_sync)
        {
            if (routing.IsSet && routing.Initiator.Kind == WalRoutingInitiatorKind.ShardRoot)
            {
                if (routing.Initiator.Index != _routingShard)
                {
                    _routingShard = routing.Initiator.Index;
                    _routingGeneration = routing.Generation;
                }
                else if (routing.Generation > _routingGeneration)
                {
                    _routingGeneration = routing.Generation;
                }
            }

            var ticket = _drainEpoch & 1;
            _appendsInFlight[ticket]++;
            return ticket;
        }
    }

    /// <inheritdoc />
    public void NoteOwnAppend(int partition, in WalRecord entry, long offset)
    {
        lock (_sync)
        {
            if (_movedArmed && _movedOwnHigh is { } high && IsMovedLocked(in entry))
            {
                if (partition < 0 || partition >= high.Length || offset < 0)
                {
                    _movedAmbiguous = true;
                }
                else if (offset > high[partition])
                {
                    high[partition] = offset;
                }
            }
        }
    }

    /// <inheritdoc />
    public void EndAppend(int ticket)
    {
        TaskCompletionSource? drained = null;
        lock (_sync)
        {
            if (--_appendsInFlight[ticket] == 0 && _drained is { } waiting && ticket != (_drainEpoch & 1))
            {
                drained = waiting;
                _drained = null;
            }
        }

        drained?.TrySetResult();
    }

    /// <summary>
    /// Arms a split's moved-key window over <c>[<paramref name="splitKey"/>,
    /// <paramref name="preSplitHigh"/>)</c> (#5837, rule D). Called before the split's
    /// heads are captured, so every own moved-key record allocated after them is noted:
    /// one whose append completed before arming was allocated before the heads.
    /// </summary>
    internal void ArmSplitWindow(string splitKey, string? preSplitHigh, int partitions)
    {
        ArgumentNullException.ThrowIfNull(splitKey);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitions);
        lock (_sync)
        {
            _movedArmed = true;
            _movedLow = splitKey;
            _movedHigh = preSplitHigh;
            _movedOwnHigh = new long[partitions];
            Array.Fill(_movedOwnHigh, -1L);
            _movedAmbiguous = false;
        }
    }

    /// <summary>Disarms the split window once its close is written or abandoned.</summary>
    internal void DisarmSplitWindow()
    {
        lock (_sync)
        {
            _movedArmed = false;
            _movedOwnHigh = null;
            _movedAmbiguous = false;
        }
    }

    /// <summary>
    /// Completes once every append that started before this call has ended (#5837, rule
    /// D, the donor's drain after its narrow). One drain at a time: a split runs under
    /// the leaf's split gate.
    /// </summary>
    internal Task DrainAsync()
    {
        lock (_sync)
        {
            if (_drained is { } pending)
            {
                return pending.Task;
            }

            var old = _drainEpoch & 1;
            _drainEpoch++;
            if (_appendsInFlight[old] == 0)
            {
                return Task.CompletedTask;
            }

            _drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return _drained.Task;
        }
    }

    /// <summary>
    /// The armed window's moved-key own highs, the shard and routing generation this
    /// activation's writes were admitted under, and whether the window is ambiguous: an
    /// append touching it ended without reporting its offset. Read after
    /// <see cref="DrainAsync"/>.
    /// </summary>
    internal bool TryGetSplitWindow(out long[] movedOwnHigh, out int shardIndex, out long generation, out bool ambiguous)
    {
        lock (_sync)
        {
            movedOwnHigh = _movedOwnHigh is { } high ? (long[])high.Clone() : [];
            shardIndex = _routingShard;
            generation = _routingGeneration;
            ambiguous = _movedAmbiguous;
            return _movedArmed;
        }
    }

    /// <inheritdoc />
    public void NoteFailedAppend(in WalRecord entry)
    {
        lock (_sync)
        {
            if (_movedArmed && IsMovedLocked(in entry))
            {
                _movedAmbiguous = true;
            }
        }
    }

    /// <summary>
    /// The partitions of <see cref="NoteUnappliedAppend"/>. Never cleared: such a record can
    /// still land later. Reading the log brings the leaf its value.
    /// </summary>
    private HashSet<int>? _unappliedAppends;

    /// <inheritdoc />
    public void NoteUnappliedAppend(int partition)
    {
        lock (_sync)
        {
            (_unappliedAppends ??= []).Add(partition);
        }
    }

    /// <summary>
    /// Whether the log may hold a record of this activation at <paramref name="partition"/>
    /// that the leaf has not applied, so that a position there may only follow what it reads.
    /// </summary>
    internal bool MayHoldUnappliedAppend(int partition)
    {
        lock (_sync)
        {
            return _unappliedAppends?.Contains(partition) == true;
        }
    }

    private bool IsMovedLocked(in WalRecord entry)
    {
        var key = entry.Key;
        return key is not null
            && string.CompareOrdinal(key, _movedLow) >= 0
            && (_movedHigh is null || string.CompareOrdinal(key, _movedHigh) < 0);
    }

    /// <summary>
    /// Records the donor closes pending on the leaf's marker (#5837), as the leaf last
    /// read it: every later stamp carries the first <see cref="WalAppendStamp.MaxPendingCloses"/>,
    /// and while more are pending no partition advances claimlessly.
    /// </summary>
    internal void SetPendingCloses(IReadOnlyList<WalPendingClose> closes)
    {
        ArgumentNullException.ThrowIfNull(closes);
        var carried = new (WalPendingClose, bool[])[closes.Count];
        for (var i = 0; i < closes.Count; i++)
        {
            carried[i] = (closes[i], []);
        }

        SetCarriedCloses(carried, boundPending: closes.Count > 0);
    }

    /// <summary>
    /// Records the donor closes still carried on the leaf's marker, each with the partitions
    /// its arm resolved, and whether a donor bound is pending (a5e2e2ef's G4, A3 and A6):
    /// a stamp at a partition carries only the closes unresolved there, and the leaf
    /// neither arms nor claims while a bound is pending.
    /// </summary>
    internal void SetCarriedCloses(IReadOnlyList<(WalPendingClose Close, bool[] ResolvedAt)> carried, bool boundPending)
    {
        ArgumentNullException.ThrowIfNull(carried);
        var copy = carried.Count == 0 ? [] : new (WalPendingClose, bool[])[carried.Count];
        for (var i = 0; i < copy.Length; i++)
        {
            copy[i] = (carried[i].Close, (bool[])carried[i].ResolvedAt.Clone());
        }

        lock (_sync)
        {
            _carried = copy;
            _close1 = copy.Length > 0 ? copy[0].Item1 : default;
            _close2 = copy.Length > 1 ? copy[1].Item1 : default;
            _closesOverCap = copy.Length > WalAppendStamp.MaxPendingCloses;
            _boundPending = boundPending;
        }
    }

    /// <summary>Whether any donor close is still carried at some partition (G4): the tick's backstop reads the view while one is.</summary>
    internal bool HasCarriedClosesForBackstop
    {
        get
        {
            lock (_sync)
            {
                return _carried.Length > 0;
            }
        }
    }

    /// <summary>Whether a donor close is carried at <paramref name="partition"/> (G4); test seam.</summary>
    internal bool IsCarriedAtForTesting(int partition)
    {
        lock (_sync)
        {
            CarriedAtLocked(partition, out var close1, out _, out _);
            return close1.IsSet;
        }
    }

    /// <summary>
    /// A pre-arm partition's claimless view (#5837): the highest foreign, stale or unrouted
    /// offset reported to this activation there, which it must have read past before it
    /// advances live without a claim. Only a partition whose latest report covered every
    /// donor close pending now has one, and none has while more closes are pending than a
    /// stamp carries.
    /// </summary>
    internal bool TryGetPreArmView(int partition, out long reportedBound)
    {
        lock (_sync)
        {
            CarriedAtLocked(partition, out var close1, out var close2, out var overCap);
            if (!_stale
                && !overCap
                && IsGateOpenLocked()
                && _gate.IsPreArmOpen
                && _partitions.TryGetValue(partition, out var p)
                && !(_epoch > 0 && p.ClaimedEpoch == _epoch)
                && p.Reported
                && Covers(p, close1)
                && Covers(p, close2))
            {
                reportedBound = p.ReportedUnstamped;
                return true;
            }
        }

        reportedBound = -1;
        return false;

        static bool Covers(PartitionClaim p, WalPendingClose close) =>
            !close.IsSet || p.CoveredClose1 == close || p.CoveredClose2 == close;
    }

    /// <summary>
    /// Records that this activation's narrow to the split sibling <paramref name="siblingId"/>
    /// has been durably written (#5837, X7): only then are that narrow's forwards left out
    /// of the foreign high reported to it.
    /// </summary>
    internal void NotePersistedNarrow(Guid siblingId)
    {
        lock (_sync)
        {
            _narrowTag = siblingId;
        }
    }

    /// <summary>
    /// Withdraws the persisted narrow tag (#5837, X7), on any ETag conflict on the leaf's
    /// state: this activation can no longer claim its narrow was the last written.
    /// </summary>
    internal void WithdrawNarrow()
    {
        lock (_sync)
        {
            _narrowTag = Guid.Empty;
        }
    }

    /// <summary>
    /// The reader a split's consistent cut is read for (#5837, D4): this leaf and
    /// activation, its persisted narrow tag and the donor closes pending on its marker.
    /// <see langword="false"/> while more closes are pending than a stamp carries, or once
    /// the activation is stale; the split then caps its heads at its own frontier.
    /// </summary>
    internal bool TryGetCutReader(out WalAppendStamp reader)
    {
        lock (_sync)
        {
            if (_stale || _closesOverCap)
            {
                reader = default;
                return false;
            }

            reader = WalAppendStamp.PreArm(_leafId, _activation) with
            {
                ReaderTag = _narrowTag,
                Close1 = _close1,
                Close2 = _close2,
            };
            return true;
        }
    }

    /// <summary>
    /// Whether <paramref name="reader"/> carried every donor close pending now (#5837):
    /// a cut read before the leaf learned of a close does not bound that donor's records.
    /// </summary>
    internal bool CarriesEveryPendingClose(in WalAppendStamp reader)
    {
        lock (_sync)
        {
            return !_closesOverCap && Carries(reader, _close1) && Carries(reader, _close2);
        }

        static bool Carries(in WalAppendStamp reader, WalPendingClose close) =>
            !close.IsSet || reader.Close1 == close || reader.Close2 == close;
    }

    /// <summary>
    /// The shard root and routing generation this activation's writes were last admitted
    /// under (#5837): the generation a split's sibling's span is established under (T1).
    /// </summary>
    internal bool TryGetAdmittedRouting(out int shardIndex, out long generation)
    {
        lock (_sync)
        {
            shardIndex = _routingShard;
            generation = _routingGeneration;
            return shardIndex >= 0 && generation > 0;
        }
    }

    /// <summary>This activation's token, which its stamps carry and a donor bound names (#5837).</summary>
    internal Guid ActivationToken => _activation;

    /// <summary>The persisted narrow tag this activation's stamps carry (#5837, X1, X3, X7).</summary>
    internal Guid PersistedNarrowTag
    {
        get
        {
            lock (_sync)
            {
                return _narrowTag;
            }
        }
    }

    /// <summary>Whether this activation has claimed at any partition, eagerly or by an arm.</summary>
    internal bool HasClaimedAnywhere
    {
        get
        {
            lock (_sync)
            {
                foreach (var p in _partitions.Values)
                {
                    if (p.EverClaimed)
                    {
                        return true;
                    }
                }

                return false;
            }
        }
    }

    /// <summary>
    /// Arms this activation at each requested partition (#5833, revision 2): persists the
    /// activation's epoch once, then claims it at each partition through
    /// <see cref="IWalShardGrain.ArmAppendEpochAsync"/>, in parallel, resolving a deferred
    /// hand-off close's generation where one is given. Afterwards the activation stamps
    /// its appends there, and its arming view reads the foreign high the arm returned.
    /// </summary>
    /// <param name="shardFor">The WAL shard grain of a partition.</param>
    /// <param name="requests">The partitions to arm, each with the deferred generation to resolve there, if any.</param>
    /// <param name="cancellationToken">The arm's cancellation.</param>
    /// <returns>
    /// Per request, the re-claim head of a resolved deferred generation and the generation
    /// the re-claim claimed (review N2), a head of <c>-1</c> when none was given, or
    /// <see langword="null"/> when the partition could not be armed; it then stays
    /// pre-arm, which holds it on the replay-based advance.
    /// </returns>
    /// <exception cref="LeafRetiredException">The activation was found superseded.</exception>
    internal async Task<(long Head, long Generation)?[]> ArmAsync(
        Func<int, IWalShardGrain> shardFor,
        IReadOnlyList<(int Partition, WalRoutingInitiator Initiator, long Generation)> requests,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(shardFor);
        ArgumentNullException.ThrowIfNull(requests);
        var arms = new Task<(long Head, long Generation)?>[requests.Count];
        for (var i = 0; i < requests.Count; i++)
        {
            var (partition, initiator, generation) = requests[i];
            arms[i] = ArmPartitionAsync(shardFor(partition), partition, initiator, generation, cancellationToken);
        }

        await Task.WhenAll(arms).ConfigureAwait(false);
        var heads = new (long Head, long Generation)?[arms.Length];
        for (var i = 0; i < arms.Length; i++)
        {
            heads[i] = arms[i].Result;
        }

        return heads;
    }

    /// <summary>One partition's arm: claim rounds as <see cref="ClaimAsync"/> makes, through the arm call.</summary>
    private async Task<(long Head, long Generation)?> ArmPartitionAsync(
        IWalShardGrain shard,
        int partition,
        WalRoutingInitiator initiator,
        long generation,
        CancellationToken cancellationToken)
    {
        try
        {
            for (var round = 1; round <= MaxClaimRounds; round++)
            {
                lock (_sync)
                {
                    if (_stale)
                    {
                        throw LeafRetiredException.ForSupersededActivation(_leafId, _epoch);
                    }
                }

                var epoch = await EnsureEpochAsync().ConfigureAwait(false);
                var result = await shard.ArmAppendEpochAsync(_leafId, epoch, _activation, initiator, generation, cancellationToken).ConfigureAwait(false);
                if (result.Accepted)
                {
                    lock (_sync)
                    {
                        if (_epoch != epoch)
                        {
                            // A concurrent bump raised the epoch: arm again under it.
                            continue;
                        }

                        var p = PartitionLocked(partition);
                        p.ClaimedEpoch = epoch;
                        p.EverClaimed = true;
                        p.Head = result.Head;
                        p.ForeignHigh = result.ForeignHigh;
                        p.OnDemand = true;
                    }

                    return (result.ReclaimHead, result.ReclaimGeneration);
                }

                await RaiseEpochAboveAsync(epoch, result.Refusal).ConfigureAwait(false);
            }
        }
        catch (LeafRetiredException superseded) when (superseded.ActivationSuperseded)
        {
            throw;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception)
        {
            // Fail safe: the partition stays pre-arm and advances by replay.
        }

        // Review N1: a failed arm is counted, never silent; the leaf logs it.
        LatticeMetrics.WalAppendFenceArmFailures.Add(1, _treeTag, _tenantTag);
        return null;
    }

    /// <inheritdoc />
    public void OnStampedAppended(int partition, long unstampedWatermark, in WalAppendStamp stamp) =>
        RecordStampedAppend(partition, unstampedWatermark, stamp.Close1, stamp.Close2, coversCloses: true);

    /// <summary>
    /// The stamp a pre-arm append at <paramref name="partition"/> would carry now (#5851, R2):
    /// this activation, its persisted narrow tag and the donor closes carried there.
    /// <see langword="false"/> once stale, while more closes are carried there than a stamp
    /// carries, past the forward-chain bound, or where the activation has claimed, since a
    /// claimed partition never reads a pre-arm view.
    /// </summary>
    internal bool TryGetReportReader(int partition, out WalAppendStamp reader)
    {
        lock (_sync)
        {
            CarriedAtLocked(partition, out _, out _, out var overCap);
            if (!_stale
                && !overCap
                && !(_epoch > 0 && _partitions.TryGetValue(partition, out var p) && p.ClaimedEpoch == _epoch)
                && DecorateLocked(WalAppendStamp.PreArm(_leafId, _activation), partition) is { } stamp)
            {
                reader = stamp;
                return true;
            }
        }

        reader = default;
        return false;
    }

    /// <summary>
    /// Records a fetched report (#5851, R1, R2): the bound a stamped append by
    /// <paramref name="reader"/> would have carried, recorded exactly as that append's
    /// response is, with the closes the reader carried.
    /// </summary>
    internal void OnReportFetched(int partition, long bound, in WalAppendStamp reader) =>
        RecordStampedAppend(partition, bound, reader.Close1, reader.Close2, coversCloses: true);

    /// <inheritdoc />
    public void OnStampedAppended(int partition, long unstampedWatermark) =>
        RecordStampedAppend(partition, unstampedWatermark, default, default, coversCloses: false);

    private void RecordStampedAppend(int partition, long unstampedWatermark, WalPendingClose close1, WalPendingClose close2, bool coversCloses)
    {
        bool report;
        lock (_sync)
        {
            var p = PartitionLocked(partition);
            report = unstampedWatermark > p.ReportedUnstamped && unstampedWatermark >= p.Head;
            if (unstampedWatermark > p.ReportedUnstamped)
            {
                p.ReportedUnstamped = unstampedWatermark;
            }

            // #5837: the latest report's closes, recorded with its watermark in one step; a
            // report out of order can only narrow them.
            if (coversCloses)
            {
                p.Reported = true;
                p.CoveredClose1 = close1;
                p.CoveredClose2 = close2;
            }
        }

        if (report)
        {
            LatticeMetrics.WalAppendFenceUnstampedReports.Add(1, _treeTag, _tenantTag);
        }
    }

    /// <inheritdoc />
    public void OnUnstampedAppended(int partition, long highestOffset)
    {
        lock (_sync)
        {
            var p = PartitionLocked(partition);
            if (highestOffset > p.ReportedUnstamped)
            {
                p.ReportedUnstamped = highestOffset;
            }
        }
    }

    /// <summary>
    /// How many hand-off closes have raised this activation's epoch. A write captures
    /// it at admission (<see cref="WalRoutingStamp.AdmissionMark"/>); it moves in the
    /// same step as the close's epoch, so a stamp carrying the raised epoch is never
    /// read alongside the old count.
    /// </summary>
    internal long HandOffCloses => Volatile.Read(ref _handOffCloses);

    /// <inheritdoc />
    public LeafRetiredException? OnAdmitted(long admissionMark)
    {
        if (admissionMark <= 0 || admissionMark - 1 == Volatile.Read(ref _handOffCloses))
        {
            return null;
        }

        long epoch;
        lock (_sync)
        {
            epoch = _epoch;
        }

        LatticeMetrics.WalAppendFenceSelfFenced.Add(1, _treeTag, _tenantTag);
        return LeafRetiredException.ForSupersededActivation(_leafId, epoch);
    }

    /// <inheritdoc />
    public void OnUnloaded(int partition, WalAppendStamp stamp)
    {
        lock (_sync)
        {
            if (_partitions.TryGetValue(partition, out var p) && p.ClaimedEpoch == stamp.Epoch)
            {
                p.ClaimedEpoch = 0;
            }
        }
    }

    /// <inheritdoc />
    public LeafRetiredException OnStale(WalAppendStamp stamp)
    {
        bool selfFenced;
        KeyValuePair<string, object?>? outcome = null;
        lock (_sync)
        {
            // Member 2 (design owner, Q1): a stamp below this activation's own current
            // epoch was taken before this activation raised its epoch itself - a
            // hand-off close's bump, or a bump after a floor refusal - so it was fenced
            // by this activation, not superseded by another. The write is retried by
            // its caller's seam and re-admitted under the current epoch (span
            // admission forwards a key a split moved); the activation keeps serving.
            // A genuine supersession still meets its next, current-epoch append.
            // Its caller retries on this same live activation, so a path that applied
            // before appending (the batched CRDT apply) applies again: safe only for
            // idempotent applies (review N1; see ApplyCrdtDeltaManyCoreAsync).
            selfFenced = !_stale && stamp.Epoch > 0 && (stamp.Epoch < _epoch || stamp.Epoch <= _relinquishedEpoch);

            // #5840 review S4: in pre-arm the shard root fences a split's donor at link time,
            // raising the leaf's entry above this activation's current epoch. Once per split
            // close it counted, the activation relinquishes the epoch and re-claims afresh -
            // a fresh row read, row+1 and the leaf-state probe - instead of superseding
            // itself; a duplicate counted no close, so it still supersedes here.
            if (!selfFenced && !_stale && stamp.Epoch > 0 && stamp.Epoch == _epoch && _reclaimAllowance > 0)
            {
                _reclaimAllowance = 0;
                RelinquishLocked();
                selfFenced = true;
                outcome = LatticeMetrics.ReclaimAllowanceSpentStaleEpoch;
            }
            else if (!selfFenced && !_stale && _closeCounted && _reclaimAllowance == 0)
            {
                outcome = LatticeMetrics.ReclaimAllowanceSupersededAfterClose;
            }
        }

        if (outcome is { } allowanceOutcome)
        {
            LatticeMetrics.WalAppendFenceReclaimAllowance.Add(1, _treeTag, _tenantTag, allowanceOutcome);
        }

        if (selfFenced)
        {
            LatticeMetrics.WalAppendFenceSelfFenced.Add(1, _treeTag, _tenantTag);
            return LeafRetiredException.ForSupersededActivation(_leafId, stamp.Epoch);
        }

        MarkStale();
        return LeafRetiredException.ForSupersededActivation(_leafId, stamp.Epoch);
    }

    /// <summary>
    /// A split close's fence (#5841, rule A, the split's half), run by the donor's live
    /// activation once its narrowed state is durable: raises the leaf's epoch row above every
    /// epoch issued and claims the raised epoch at every partition
    /// (<see cref="LeafSplitDuplicateFence"/>), so every other activation of the donor -
    /// one that claimed before the split, armed or not - is refused. This activation adopts
    /// the raised row, epoch and claims (A3), and counts the close in either case, so a write
    /// it admitted before the narrowing and dispatches after it is self-fenced and re-admitted
    /// (<see cref="OnAdmitted"/>, #5664 (a)).
    /// </summary>
    /// <param name="shardFor">The WAL shard grain of a partition.</param>
    /// <param name="partitionCount">The tree's WAL partition count.</param>
    /// <param name="cancellationToken">The close's cancellation.</param>
    /// <returns>The heads read after the raised claims, indexed by partition, or <see langword="null"/> when no activation of the leaf ever claimed.</returns>
    /// <exception cref="LeafRetiredException">This activation was already found superseded.</exception>
    internal async Task<long[]?> FenceSplitAsync(Func<int, IWalShardGrain> shardFor, int partitionCount, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(shardFor);
        TaskCompletionSource installed;
        while (true)
        {
            Task? pending;
            lock (_sync)
            {
                pending = _bump ?? (_rowClaim is { IsCompleted: false } rowClaim ? rowClaim : null);
                if (pending is null)
                {
                    if (_stale)
                    {
                        throw LeafRetiredException.ForSupersededActivation(_leafId, _epoch);
                    }

                    if (!IsGateOpenLocked())
                    {
                        // #5664 (c): with the gate view closed the fence cannot claim, but an
                        // append this activation stamped may still be in flight. Only an
                        // activation that never stamped may close on unfenced heads; this one
                        // leaves the marker open for a later, fenced close.
                        if (_partitions.Values.Any(p => p.EverClaimed))
                        {
                            throw new InvalidOperationException(
                                $"Leaf {_leafId:N} has stamped appends that may be in flight and may not claim now, because "
                                + (!_gate.IsOpen ? "this silo sees the append-fence gate closed"
                                    : _reachability == ReachabilityUnreachable ? "descent does not reach it"
                                    : !IsGateViewOpenLocked() ? "it has stopped claiming for a while after a failed claim or an undecided or unreachable answer from its shard root"
                                    : "it has not been shown that descent reaches it")
                                + "; the hand-off stays open until a fenced close.");
                        }

                        // Never stamped: its own appends were unstamped. The durable fence
                        // below still runs for a duplicate whose silo's view is open; it is
                        // one row read when nothing ever claimed.
                    }

                    // #5662: the fence's row write is this activation's bump. A floor
                    // refusal concurrent with it joins it rather than writing the row beside
                    // it; its epoch check then sends it to claim under the raised epoch.
                    installed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _bump = installed.Task;
                    break;
                }
            }

            try
            {
                await pending.ConfigureAwait(false);
            }
            catch (Exception)
            {
                // A claim or bump that failed has already settled this activation's state;
                // the loop re-checks it.
            }
        }

        try
        {
            var heads = await LeafSplitDuplicateFence.FenceAsync(
                _storage,
                shardFor,
                partitionCount,
                _leafId,
                row =>
                {
                    lock (_sync)
                    {
                        if (!_stale)
                        {
                            // The epoch and the close count move in one step, so a stamp
                            // carrying the raised epoch is never read alongside the old count.
                            _row = row;
                            _epoch = row.RequiredState().Epoch;
                            Volatile.Write(ref _handOffCloses, _handOffCloses + 1);
                        }
                    }
                },
                (partition, head) =>
                {
                    lock (_sync)
                    {
                        if (!_stale && _row is { } row && _epoch == row.RequiredState().Epoch)
                        {
                            var p = PartitionLocked(partition);
                            if (p.ClaimedEpoch <= _epoch)
                            {
                                p.ClaimedEpoch = _epoch;
                                p.EverClaimed = true;
                                p.Head = head;
                                p.OnDemand = false;
                            }
                        }
                    }
                },
                cancellationToken).ConfigureAwait(false);
            if (heads is null)
            {
                // Nothing ever claimed: no duplicate holds an epoch to refuse, but a write
                // this activation admitted before the narrowing must still not claim and
                // append after it.
                lock (_sync)
                {
                    if (!_stale)
                    {
                        Volatile.Write(ref _handOffCloses, _handOffCloses + 1);
                    }
                }
            }

            return heads;
        }
        finally
        {
            lock (_sync)
            {
                if (ReferenceEquals(_bump, installed.Task))
                {
                    _bump = null;
                }
            }

            installed.TrySetResult();
        }
    }

    /// <summary>
    /// Counts a split close that another grain fences durably (#5841, pre-arm): the shard
    /// root raises this leaf's epoch row and claims it when it links the split. Locally,
    /// only the close count moves, so a write this activation admitted before its narrowing
    /// and dispatches after it is self-fenced and re-admitted (<see cref="OnAdmitted"/>).
    /// </summary>
    internal void CountSplitClose()
    {
        lock (_sync)
        {
            if (!_stale)
            {
                Volatile.Write(ref _handOffCloses, _handOffCloses + 1);

                // #5840 review S4: the shard root raises this leaf's epoch row when it links
                // the split. The activation drops its claims now, with no I/O, so its next
                // appends go pre-arm and its next arm re-claims above the raise through the
                // probed claim; a stamped append still in flight at the dropped epoch is
                // self-fenced if the raise refuses it. One allowance covers an arm that
                // races the link: its refusal or row conflict re-claims once instead of
                // superseding.
                _reclaimAllowance = 1;
                _closeCounted = true;
                RelinquishLocked();
            }
        }
    }

    /// <summary>
    /// Drops this activation's epoch, cached row and claims locally (#5840 review S4, R1),
    /// recording as relinquished the highest epoch it held or was writing: a stamp at or below
    /// it is self-fenced (R3), and the next claim takes <see cref="ClaimRowAsync"/> - a fresh
    /// row read, row+1 and the leaf-state probe under the persist gate - never a write on the
    /// cached ETag. A row claim or bump in flight installs nothing when it completes (R2).
    /// Called under <see cref="_sync"/>.
    /// </summary>
    private void RelinquishLocked()
    {
        _relinquishes++;
        _relinquishedEpoch = Math.Max(_relinquishedEpoch, Math.Max(_epoch, Math.Max(_claimingEpoch, _bumpingEpoch)));
        _epoch = 0;
        _row = null;
        foreach (var p in _partitions.Values)
        {
            p.ClaimedEpoch = 0;
        }
    }

    /// <summary>The pre-arm split closes this activation may still spend on a probed re-claim; test seam (#5840 review S4).</summary>
    internal int ReclaimAllowanceForTesting
    {
        get
        {
            lock (_sync)
            {
                return _reclaimAllowance;
            }
        }
    }
    /// <inheritdoc />
    public void OnStampedMethodUnknown()
    {
        lock (_sync)
        {
            CloseGateViewLocked(MethodUnknownBackoff, "leaf.gate-view.close.method-unknown");
        }
    }

    /// <inheritdoc />
    public void OnClaimsExhausted()
    {
        lock (_sync)
        {
            CloseGateViewLocked(ClaimFailureBackoffForTesting, "leaf.gate-view.close.claims-exhausted");
        }
    }

    /// <inheritdoc />
    public void OnRefusedUnallocated() => Interlocked.Increment(ref _refusedUnallocated);

    /// <summary>
    /// Takes the count of append calls refused without allocating anything since the
    /// last take (#5708). The leaf releases that many counted appends on its own turn.
    /// </summary>
    internal int TakeRefusedUnallocated() => Interlocked.Exchange(ref _refusedUnallocated, 0);

    /// <summary>
    /// Forgets this activation's epoch and every partition claim after the leaf was
    /// cleared (#5605 review, N1): the clear retired every entry and deleted the
    /// epoch row, so an activation that keeps serving claims afresh as the re-created
    /// incarnation, instead of meeting its own retired entries and deactivating.
    /// A superseded activation stays superseded.
    /// </summary>
    internal void ResetAfterClear()
    {
        lock (_sync)
        {
            _partitions.Clear();
            _epoch = 0;
            _row = null;
            _rowClaim = null;
            _bump = null;
        }
    }

    private void CloseGateViewLocked(TimeSpan backoff, string censusReason)
    {
        // #6166: which backoff sends this activation's appends unstamped, on the census.
        AwaitDiagnostics.Count(censusReason);
        _gateClosedUntilTicks = Environment.TickCount64 + (long)backoff.TotalMilliseconds;
    }

    private bool IsGateOpenLocked() =>
        IsGateViewOpenLocked()
        && (_reachability == ReachabilityProven || (!_requireReachability && _reachability == ReachabilityUnproven));

    /// <summary>Whether this activation is deferred and may stamp pre-arm now (D1, D2).</summary>
    private bool IsDeferredStampingLocked() =>
        _reachability == ReachabilityDeferred && !_stale && IsGateViewOpenLocked() && _gate.IsPreArmOpen;

    /// <summary>
    /// Counts, on the benchmark census (#6166), why this activation's append goes
    /// unstamped: the gate closed, its view closed after a claim failure, or its
    /// reachability not proven (undecided, or never asked). Called under the lock.
    /// </summary>
    private void CountUnstampedReason()
    {
        if (!AwaitDiagnostics.Enabled)
        {
            return;
        }

        AwaitDiagnostics.Count(
            !_gate.IsOpen ? "leaf.stamp.none.gate-closed"
            : !IsGateViewOpenLocked() ? "leaf.stamp.none.gate-view-closed"
            : _reachability == ReachabilityUnreachable ? "leaf.stamp.none.unreachable"
            : _reachability == ReachabilityUnproven ? "leaf.stamp.none.reachability-unproven"
            : "leaf.stamp.none.reachability-other");
    }

    private bool IsGateViewOpenLocked() =>
        (_gateClosedUntilTicks == 0 || Environment.TickCount64 >= _gateClosedUntilTicks) && _gate.IsOpen;

    /// <summary>Whether this activation is proven reachable (#5709, #5837 P1-P3); test seam.</summary>
    internal bool IsReachabilityProvenForTesting
    {
        get
        {
            lock (_sync)
            {
                return _reachability == ReachabilityProven;
            }
        }
    }

    /// <summary>
    /// Whether the activation must prove it is reachable by descent before it may claim
    /// (#5709): the proof is required, not yet decided, and the activation would
    /// otherwise stamp. The leaf proves it on its own turn before its next append.
    /// </summary>
    internal bool NeedsReachabilityProof
    {
        get
        {
            lock (_sync)
            {
                return _requireReachability
                    && (_reachability == ReachabilityUnproven
                        || (_reachability == ReachabilityDeferred && Environment.TickCount64 >= _deferredReproveAtTicks))
                    && !_stale
                    && IsGateViewOpenLocked();
            }
        }
    }

    /// <summary>Whether the activation has stopped stamping for good because it was found unreachable (#5709).</summary>
    internal bool IsUnreachable
    {
        get
        {
            lock (_sync)
            {
                return _reachability == ReachabilityUnreachable;
            }
        }
    }

    /// <summary>The activation proved it is reachable by descent, or was born under an open hand-off marker; it may claim.</summary>
    internal void OnReachabilityProven(bool markerChecked = false)
    {
        lock (_sync)
        {
            _unreachableSuspectedUntilTicks = 0;
            if (_reachability is ReachabilityUnproven or ReachabilityDeferred)
            {
                _reachability = ReachabilityProven;
                _markerChecked = markerChecked;
            }
        }
    }

    /// <summary>
    /// The activation is a split sibling not yet reached by descent whose marker holds its
    /// donor's pending bound (a5e2e2ef's D1, D4): it stamps pre-arm until it proves again
    /// after a backoff, never claiming or arming meanwhile. A proven activation - one
    /// proven at its split birth (P1) - is demoted too, and is proven again once its own
    /// link makes it reachable (B2 ruling). A latched activation stays latched (D3).
    /// </summary>
    internal void OnReachabilityDeferred()
    {
        lock (_sync)
        {
            _unreachableSuspectedUntilTicks = 0;
            if (_reachability is ReachabilityUnproven or ReachabilityDeferred or ReachabilityProven)
            {
                _reachability = ReachabilityDeferred;
                _deferredReproveAtTicks = Environment.TickCount64 + (long)ClaimFailureBackoffForTesting.TotalMilliseconds;
            }
        }
    }

    /// <summary>
    /// A deferred activation that descent now reaches - its own link landed - is proven
    /// again (a5e2e2ef's B2 ruling); any other state is left alone.
    /// </summary>
    internal void PromoteDeferredReachable()
    {
        lock (_sync)
        {
            if (_reachability == ReachabilityDeferred)
            {
                _reachability = ReachabilityProven;
                _markerChecked = true;
                _unreachableSuspectedUntilTicks = 0;
            }
        }
    }

    /// <summary>Whether the activation is deferred (D1).</summary>
    internal bool IsDeferred
    {
        get
        {
            lock (_sync)
            {
                return _reachability == ReachabilityDeferred;
            }
        }
    }

    /// <summary>
    /// Whether a donor bound is pending on the leaf's marker as last read - its own link
    /// unwitnessed (B2, A6); the leaf neither arms nor claims while one is. A witnessed
    /// close may still be carried (G4): that gates only the stale high, never the arm that
    /// resolves it.
    /// </summary>
    internal bool HasPendingCloses
    {
        get
        {
            lock (_sync)
            {
                return _boundPending;
            }
        }
    }

    /// <summary>Whether the activation is deferred (D1); test seam.</summary>
    internal bool IsDeferredForTesting
    {
        get
        {
            lock (_sync)
            {
                return _reachability == ReachabilityDeferred;
            }
        }
    }

    /// <summary>
    /// The proof could not be decided (the shard root could not be asked): the activation
    /// appends unstamped for a backoff, then proves again.
    /// </summary>
    internal void OnReachabilityUndecided(string censusReason = "leaf.gate-view.close.proof-undecided")
    {
        lock (_sync)
        {
            CloseGateViewLocked(ClaimFailureBackoffForTesting, censusReason);
        }
    }

    /// <summary>
    /// The live-advance view's descent was undecided (#5876, D2): no verdict. An activation
    /// that may stamp appends unstamped for a backoff, as for an undecided proof. One not yet
    /// proven stamps nothing either way, so the backoff would only hold off its proof, which
    /// is a fresh descent of its own: it is left open (#6166). A leaf a bulk operation seeds
    /// reads its view while the operation's graft is pending, and its first live write - the
    /// next chunk's fill - would otherwise go unstamped and raise the shared watermark.
    /// </summary>
    internal void OnLiveViewUndecided()
    {
        lock (_sync)
        {
            if (_requireReachability && _reachability == ReachabilityUnproven)
            {
                AwaitDiagnostics.Count("leaf.gate-view.open.live-view-undecided-unproven");
                return;
            }

            CloseGateViewLocked(ClaimFailureBackoffForTesting, "leaf.gate-view.close.live-view-undecided");
        }
    }

    /// <summary>
    /// One verdict that descent does not reach the activation, with no structural witness
    /// (#5872, a5e2e2ef's R1-R2). The first sets it undecided: a proven or deferred
    /// activation is demoted, and for the backoff its view of the gate reads closed, so it appends
    /// unstamped - never pre-arm, never a claim - and then proves again. A second such
    /// verdict after the backoff latches it (<see cref="StopStampingUnreachable"/>); one
    /// within the backoff changes nothing. Returns whether this call latched it.
    /// </summary>
    internal bool OnUnreachableVerdict()
    {
        lock (_sync)
        {
            if (_reachability == ReachabilityUnreachable)
            {
                return false;
            }

            var now = Environment.TickCount64;
            if (_unreachableSuspectedUntilTicks != 0)
            {
                if (now < _unreachableSuspectedUntilTicks)
                {
                    return false;
                }

                _unreachableSuspectedUntilTicks = 0;
                _reachability = ReachabilityUnreachable;
                return true;
            }

            var backoff = (long)ClaimFailureBackoffForTesting.TotalMilliseconds;
            _unreachableSuspectedUntilTicks = Math.Max(1, now + backoff);

            // a5e2e2ef's S1 on #5884: a deferred activation is demoted too, so it never
            // stamps pre-arm once its backoff ends; only a fresh proof re-decides it.
            _suspicionDemoted = _reachability is ReachabilityProven or ReachabilityDeferred;
            if (_suspicionDemoted)
            {
                _reachability = ReachabilityUnproven;
                _markerChecked = false;
            }

            CloseGateViewLocked(ClaimFailureBackoffForTesting, "leaf.gate-view.close.unreachable-suspected");
            _suspicionGateClosedUntilTicks = _gateClosedUntilTicks;
            return false;
        }
    }

    /// <summary>
    /// A verdict that descent reaches the activation (#5872, R3): a pending unreachable
    /// suspicion is dropped. When the caller read the leaf's marker and found no donor bound
    /// pending, the verdict is a proof with the marker checked (a5e2e2ef's G2 and G3): an
    /// activation the suspicion demoted is proven again and the suspicion's gate-view close
    /// is lifted (#6711). Otherwise the activation proves again, with B2, G2 and G3, on its
    /// own proof path.
    /// </summary>
    /// <param name="boundPending">Whether the leaf's marker, read with the verdict, holds a donor bound still pending.</param>
    internal void OnReachableVerdict(bool boundPending = true)
    {
        lock (_sync)
        {
            var suspected = _unreachableSuspectedUntilTicks != 0;
            _unreachableSuspectedUntilTicks = 0;
            if (!suspected || !_suspicionDemoted)
            {
                return;
            }

            _suspicionDemoted = false;
            if (boundPending || _stale || _reachability != ReachabilityUnproven)
            {
                return;
            }

            // #6711: the demotion and its closed gate view outlived the suspicion. A split
            // close the activation runs meanwhile must fence (#5664 (c)) and cannot while
            // the view is closed, and no proof re-runs until the backoff ends, so the
            // split's hand-off would stay open for the whole backoff.
            _reachability = ReachabilityProven;
            _markerChecked = true;
            if (_gateClosedUntilTicks == _suspicionGateClosedUntilTicks)
            {
                _gateClosedUntilTicks = 0;
            }
        }
    }

    /// <summary>
    /// Whether <see cref="FenceSplitAsync"/> would refuse because this activation has claimed and is
    /// not, or no longer, proven reachable, and a reachable verdict could change that. Not once it is
    /// latched unreachable or superseded.
    /// </summary>
    internal bool SplitFenceNeedsReachability
    {
        get
        {
            lock (_sync)
            {
                return _requireReachability
                    && !_stale
                    && _reachability is ReachabilityUnproven or ReachabilityDeferred
                    && _partitions.Values.Any(p => p.EverClaimed);
            }
        }
    }

    /// <summary>Whether a single unreachable verdict awaits its confirmation (#5872); test seam.</summary>
    internal bool IsUnreachableSuspectedForTesting
    {
        get
        {
            lock (_sync)
            {
                return _unreachableSuspectedUntilTicks != 0;
            }
        }
    }

    /// <summary>Ends the current backoff now, as if it had elapsed (#5872); test seam.</summary>
    internal void ElapseBackoffForTesting()
    {
        lock (_sync)
        {
            _gateClosedUntilTicks = 0;
            if (_unreachableSuspectedUntilTicks != 0)
            {
                _unreachableSuspectedUntilTicks = 1;
            }

            _deferredReproveAtTicks = 0;
        }
    }

    /// <summary>Marks the activation superseded, as a refused claim would (#5872); test seam.</summary>
    internal void MarkStaleForTesting() => MarkStale();

    /// <summary>
    /// The activation is not reachable by descent and no hand-off marker is open on it
    /// (#5709): it never stamps again, so every append it makes is unstamped and reported
    /// to every leaf sharing the partition, whose replay applies it by key range. Returns
    /// whether this call latched it.
    /// </summary>
    internal bool StopStampingUnreachable()
    {
        lock (_sync)
        {
            if (_reachability == ReachabilityUnreachable)
            {
                return false;
            }

            _reachability = ReachabilityUnreachable;
            return true;
        }
    }

    private async ValueTask<WalAppendStamp?> ClaimAsync(IWalShardGrain shard, int partition, CancellationToken cancellationToken)
    {
        try
        {
            for (var round = 1; round <= MaxClaimRounds; round++)
            {
                Task claim;
                lock (_sync)
                {
                    if (_stale)
                    {
                        throw LeafRetiredException.ForSupersededActivation(_leafId, _epoch);
                    }

                    var p = PartitionLocked(partition);
                    if (_epoch > 0 && p.ClaimedEpoch == _epoch)
                    {
                        return DecorateLocked(WalAppendStamp.ForLeaf(_leafId, _epoch, _activation), partition);
                    }

                    claim = p.Claiming ??= ClaimAtPartitionAsync(shard, p, cancellationToken);
                }

                try
                {
                    await claim.ConfigureAwait(false);
                }
                finally
                {
                    lock (_sync)
                    {
                        if (_partitions.TryGetValue(partition, out var p) && ReferenceEquals(p.Claiming, claim))
                        {
                            p.Claiming = null;
                        }
                    }
                }
            }
        }
        catch (LeafRetiredException fenceStale) when (fenceStale.ActivationSuperseded)
        {
            throw;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception)
        {
            // Fail safe: an append that cannot be stamped goes unstamped, which the
            // partition always admits and reports. Nothing new reaches the caller,
            // and the claim is not re-attempted until the backoff passes.
            OnClaimsExhausted();
            return null;
        }

        // Every round was refused without this activation being superseded; the
        // append goes unstamped rather than spin, and so do the ones that follow
        // until the backoff passes.
        OnClaimsExhausted();
        return null;
    }

    /// <summary>One claim round at a partition: steps 2 and 3, and the bump on a refusal.</summary>
    private async Task ClaimAtPartitionAsync(IWalShardGrain shard, PartitionClaim partition, CancellationToken cancellationToken)
    {
        var epoch = await EnsureEpochAsync().ConfigureAwait(false);
        var result = await shard.ClaimAppendEpochAsync(_leafId, epoch, cancellationToken).ConfigureAwait(false);
        if (result.Accepted)
        {
            lock (_sync)
            {
                if (_epoch == epoch)
                {
                    partition.ClaimedEpoch = epoch;
                    partition.EverClaimed = true;
                    partition.Head = result.Head;
                    partition.OnDemand = false;
                }
            }

            return;
        }

        lock (_sync)
        {
            // #5840 review S4, R7: a write whose claim round ran under an epoch a split close
            // relinquished meanwhile never bumps on its refusal; it self-fences, and its seam
            // re-admits it - pre-arm, or under a fresh probed claim. Only a round under the
            // current epoch, above the relinquished one, may bump.
            if (!_stale && epoch != _epoch && epoch <= _relinquishedEpoch)
            {
                LatticeMetrics.WalAppendFenceSelfFenced.Add(1, _treeTag, _tenantTag);
                throw LeafRetiredException.ForSupersededActivation(_leafId, epoch);
            }
        }

        await RaiseEpochAboveAsync(epoch, result.Refusal).ConfigureAwait(false);
    }

    /// <summary>Step 1, once per activation: persists the epoch the row held plus one.</summary>
    private Task<long> EnsureEpochAsync()
    {
        lock (_sync)
        {
            if (_epoch > 0)
            {
                return Task.FromResult(_epoch);
            }

            if (_rowClaim is { } running)
            {
                return running;
            }

            // Assigned only while still running: a claim that completed
            // synchronously has already run its own clean-up, which must not be
            // overwritten with its completed task (#5605 review, N2). Its
            // continuation takes this lock, so it cannot clear before the assignment.
            var claim = ClaimRowAsync();
            if (!claim.IsCompleted)
            {
                _rowClaim = claim;
            }

            return claim;
        }
    }

    private async Task<long> ClaimRowAsync()
    {
        int relinquishes;
        lock (_sync)
        {
            relinquishes = _relinquishes;
        }

        try
        {
            var row = await WalAppendFenceRows.ReadLeafEpochAsync(_storage, _leafId).ConfigureAwait(false);
            row.RequiredState().Epoch++;
            lock (_sync)
            {
                _claimingEpoch = row.RequiredState().Epoch;
            }

            row = await WriteRowOrSupersedeAsync(row).ConfigureAwait(false);

            // #5841, rule A (the claim's half of a Dekker pair with the split fence): only
            // after the row write has landed, read the leaf's state fresh. A split persists
            // its narrowing before it reads this row, so either the split saw this write and
            // fences it, or this read sees the narrowing. An activation whose loaded state is
            // no longer current holds a stale span: it is superseded here, before it claims
            // at any partition, and every caller awaiting this claim observes that (A4).
            if (_loadedStateCurrent is { } current && !await current().ConfigureAwait(false))
            {
                MarkStale();
                throw LeafRetiredException.ForSupersededActivation(_leafId, row.RequiredState().Epoch);
            }

            var epoch = row.RequiredState().Epoch;
            lock (_sync)
            {
                _claimingEpoch = 0;
                _rowClaim = null;
                if (relinquishes != _relinquishes)
                {
                    // #5840 review S4, R2 and R5: a split close relinquished while this claim was
                    // in flight. Checked, discarded and recorded as relinquished in this one
                    // section (the relinquish may have run before the claim recorded its epoch);
                    // the next claim reads the row afresh. A stale probe above has already
                    // superseded the activation (R6). The refusal has the self-fence shape, so
                    // the seam retries.
                    _relinquishedEpoch = Math.Max(_relinquishedEpoch, epoch);
                    LatticeMetrics.WalAppendFenceSelfFenced.Add(1, _treeTag, _tenantTag);
                    throw LeafRetiredException.ForSupersededActivation(_leafId, epoch);
                }

                _row = row;
                _epoch = epoch;
            }

            return epoch;
        }
        catch
        {
            lock (_sync)
            {
                _claimingEpoch = 0;
                _rowClaim = null;
            }

            throw;
        }
    }

    /// <summary>
    /// After a refusal: persists the refused threshold plus one, conditionally on the
    /// ETag this activation last wrote. A conflict means another activation claimed.
    /// </summary>
    private Task RaiseEpochAboveAsync(long epoch, long refusal)
    {
        lock (_sync)
        {
            if (_epoch != epoch)
            {
                // Another partition's refusal already raised the epoch; claim again under it.
                return Task.CompletedTask;
            }

            if (_bump is { } running)
            {
                return running;
            }

            var bump = BumpAsync(epoch, refusal);
            if (!bump.IsCompleted)
            {
                _bump = bump;
            }

            return bump;
        }
    }

    private async Task BumpAsync(long epoch, long refusal)
    {
        try
        {
            GrainState<LeafAppendEpochState> row;
            lock (_sync)
            {
                row = _row!;
            }

            row.RequiredState().Epoch = Math.Max(refusal, epoch) + 1;
            lock (_sync)
            {
                _bumpingEpoch = row.RequiredState().Epoch;
            }

            row = await WriteRowOrSupersedeAsync(row, relinquishOnConflict: true).ConfigureAwait(false);
            lock (_sync)
            {
                // #5840 review S4, R2: a relinquish while this bump was in flight dropped the
                // epoch it raised from; the next claim reads the row afresh instead.
                if (_epoch == epoch)
                {
                    _row = row;
                    _epoch = row.RequiredState().Epoch;
                }
            }
        }
        finally
        {
            lock (_sync)
            {
                _bump = null;
                _bumpingEpoch = 0;
            }
        }
    }

    /// <summary>
    /// Writes this activation's epoch row conditionally on the ETag it last read or wrote,
    /// and returns the row written. Only claims and split fences write the row, so a
    /// conflict means another activation claimed since, or a split fenced this one: the
    /// activation is superseded - unless <paramref name="relinquishOnConflict"/> (a bump) and
    /// it holds the allowance of a counted pre-arm split close (#5840 review S4, R4), when it
    /// relinquishes its epoch and its next claim re-claims afresh through the probe.
    /// </summary>
    private async Task<GrainState<LeafAppendEpochState>> WriteRowOrSupersedeAsync(GrainState<LeafAppendEpochState> row, bool relinquishOnConflict = false)
    {
        try
        {
            await WalAppendFenceRows.WriteAsync(
                _storage,
                WalAppendFenceRows.LeafEpochGrainType,
                WalAppendFenceRows.LeafEpochKey(_leafId),
                row).ConfigureAwait(false);
            return row;
        }
        catch (InconsistentStateException)
        {
            lock (_sync)
            {
                // #5840 review S4: once per counted pre-arm split close, a conflict - the
                // shard root's link-time raise, or a duplicate's row write after it - drops
                // the epoch and leaves the next claim to read the row afresh and run the
                // probe. The refusal has the self-fence shape, so the caller's seam retries.
                if (relinquishOnConflict && !_stale && _reclaimAllowance > 0)
                {
                    _reclaimAllowance = 0;
                    RelinquishLocked();
                    LatticeMetrics.WalAppendFenceSelfFenced.Add(1, _treeTag, _tenantTag);
                    LatticeMetrics.WalAppendFenceReclaimAllowance.Add(1, _treeTag, _tenantTag, LatticeMetrics.ReclaimAllowanceSpentRowConflict);
                    throw LeafRetiredException.ForSupersededActivation(_leafId, row.RequiredState().Epoch);
                }

                if (relinquishOnConflict && !_stale && _closeCounted)
                {
                    // #5843: the allowance was spent already - by a duplicate's row write before
                    // the link, typically - so this conflict supersedes the live donor.
                    LatticeMetrics.WalAppendFenceReclaimAllowance.Add(1, _treeTag, _tenantTag, LatticeMetrics.ReclaimAllowanceSupersededAfterClose);
                }
            }

            MarkStale();
            throw LeafRetiredException.ForSupersededActivation(_leafId, row.RequiredState().Epoch);
        }
    }
    private void MarkStale()
    {
        long epoch;
        lock (_sync)
        {
            if (_stale)
            {
                return;
            }

            _stale = true;
            epoch = _epoch;
        }

        _onSuperseded(epoch);
    }

    private PartitionClaim PartitionLocked(int partition)
    {
        if (!_partitions.TryGetValue(partition, out var p))
        {
            p = new PartitionClaim();
            _partitions[partition] = p;
        }

        return p;
    }

    /// <summary>The activation's claim state at one partition. Guarded by <see cref="_sync"/>.</summary>
    private sealed class PartitionClaim
    {
        /// <summary>The epoch whose claim was raised here; 0 when none, or invalidated by an unloaded rejection.</summary>
        public long ClaimedEpoch;

        /// <summary>
        /// Whether this activation has claimed here at all. Unlike <see cref="ClaimedEpoch"/>,
        /// an unloaded rejection does not reset it: the activation may have stamped appends
        /// here before the partition restarted, so a hand-off close must re-claim here (#5664 (b)).
        /// </summary>
        public bool EverClaimed;

        /// <summary>The allocator head the accepted claim returned.</summary>
        public long Head;

        /// <summary>
        /// Whether the claim was made by an arm (#5833, revision 2): the activation then
        /// must have read to <see cref="ForeignHigh"/>, not to <see cref="Head"/>, before it
        /// may advance live, since its own pre-arm appends below the head are its own.
        /// </summary>
        public bool OnDemand;

        /// <summary>The arm's foreign high: the highest offset another activation of the leaf may have allocated here.</summary>
        public long ForeignHigh = -1;

        /// <summary>The highest unstamped offset reported to the activation here, its own included.</summary>
        public long ReportedUnstamped = -1;

        /// <summary>Whether a stamped append here has been admitted and reported (#5837).</summary>
        public bool Reported;

        /// <summary>The donor closes the latest admitted stamped append here carried (#5837).</summary>
        public WalPendingClose CoveredClose1;

        /// <summary>The second such close.</summary>
        public WalPendingClose CoveredClose2;

        /// <summary>The claim round in flight here, shared by concurrent appends.</summary>
        public Task? Claiming;
    }
}
