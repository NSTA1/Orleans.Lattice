using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The tree's range-delete fence (epic #5605, member 2); see
/// <see cref="ITreeRangeDeleteFenceGrain"/> for the protocol and design note section
/// 2, "Range delete: fenced at the tree", for why the fence is tree-level: a range
/// delete's record is replayed by every overlapping leaf of every shard, so a
/// shard-scoped fence fails after a partial fan-out.
/// </summary>
/// <remarks>
/// <para>
/// <b>One generation for every walk.</b> Every shard's walk of a fenced delete is
/// stamped with the tree's range-delete generation, so the close's one re-claim per
/// WAL partition fences every shard's walk at once, and the heads it returns are
/// valid for every shard's marker (<c>ReadPositionHonestRangeDeletePerShardClose</c>).
/// </para>
/// <para>
/// <b>Atomic open check (revision 5, B1).</b> The grain is non-reentrant: a close runs
/// from its first re-claim to its last marker close without another request of this
/// grain interleaving, and it marks its intent closing, durably, before the first
/// re-claim. <see cref="GetOpenIntentGenerationAsync"/> answers from that one state
/// (<c>ReadPositionHonestRestampDuringClose</c>).
/// </para>
/// <para>
/// <b>Generations are claimed before they are handed out.</b> An intent is handed a
/// generation only once it is durable at every partition, so a walk's stamped append
/// never meets a partition with no entry for it except after a WAL shard restart,
/// where the leaf re-presents the same generation. A close raises the generation
/// durably before it re-claims it, so a close interrupted mid-way is re-driven by the
/// reminder and finishes claiming the same generation.
/// </para>
/// <para>
/// <b>One close for many deletes (#6940).</b> A range delete reports the end of its walks
/// (<see cref="EndWalksAsync"/>) and does not wait: the close only re-arms leaves, so its
/// timing is liveness, never safety. The fence closes every intent whose walks have ended
/// together, a short time later, by one raise and one claim per partition, whose heads are
/// valid for every one of them.
/// </para>
/// <para>
/// The marker calls it makes go to <c>[AlwaysInterleave]</c> shard-root methods, so a
/// shard root that is itself waiting on this grain in a walk's open check can never
/// deadlock against a close.
/// </para>
/// </remarks>
internal sealed partial class TreeRangeDeleteFenceGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    LatticeOptionsResolver optionsResolver,
    ILogger<TreeRangeDeleteFenceGrain> logger,
    [PersistentState(TreeRangeDeleteFenceGrain.StateName, LatticeOptions.StorageProviderName)]
    IPersistentState<TreeRangeDeleteFenceState> state) : ITreeRangeDeleteFenceGrain, IRemindable, IGrainBase
{
    /// <summary>The state name of the fence's row, which a shard root reads straight from storage (#6941).</summary>
    internal const string StateName = "tree-range-delete-fence";

    /// <summary>
    /// The name of the per-tree reminder that closes intents past their deadline, and every
    /// close an activation left unfinished. Registered by the first open and unregistered
    /// only by a tick that finds no intent, never per delete (#6940).
    /// </summary>
    internal const string ReminderName = "range-delete-fence";

    /// <summary>How often the reminder ticks while an intent is open.</summary>
    internal static readonly TimeSpan ReminderPeriod = TimeSpan.FromMinutes(1);

    /// <summary>How many times a claim is re-issued above a refusal before the fence gives up.</summary>
    internal const int MaxClaimRounds = 8;

    private bool _reminderRegistered;

    IGrainContext IGrainBase.GrainContext => context;

    private string TreeId => context.GrainId.Key.ToString()!;

    /// <summary>The marker token a range-delete intent opens on every shard root.</summary>
    internal static string MarkerToken(Guid intentId) =>
        string.Concat(HandOffMarkerCore.RangeDeleteTokenPrefix, intentId.ToString("N"));

    /// <inheritdoc />
    public async Task<long> OpenIntentAsync(Guid intentId, string startInclusive, string endExclusive, long deadlineUtcTicks, int[] shards)
    {
        ArgumentNullException.ThrowIfNull(startInclusive);
        ArgumentNullException.ThrowIfNull(endExclusive);
        ArgumentNullException.ThrowIfNull(shards);
        if (intentId == Guid.Empty)
        {
            throw new ArgumentException("A range-delete intent needs an id.", nameof(intentId));
        }

        if (FindDelete(intentId) is { } existing)
        {
            if (existing.Closing)
            {
                throw new InvalidOperationException($"Range-delete intent {intentId:N} of tree '{TreeId}' is already closing.");
            }

            if (state.State.Window?.Deletes.ContainsKey(intentId) is true)
            {
                // Recorded, but perhaps not yet durable or not yet covered on every shard.
                await OpenUnderWindowAsync(existing, shards);
            }

            return state.State.Generation;
        }

        await EnsureGenerationClaimedAsync();
        var intent = new TreeRangeDeleteIntent
        {
            IntentId = intentId,
            StartInclusive = startInclusive,
            EndExclusive = endExclusive,
            DeadlineUtcTicks = deadlineUtcTicks,
        };
        if (WindowIdleTimeout > TimeSpan.Zero)
        {
            await OpenUnderWindowAsync(intent, shards);
        }
        else
        {
            intent.Shards = (int[])shards.Clone();
            await OpenOnOwnMarkersAsync(intent);
        }

        LatticeMetrics.RecordHandOffMarker(LatticeMetrics.HandOffKindRangeDelete, opened: true, TreeId);
        return state.State.Generation;
    }

    /// <summary>Opens <paramref name="intent"/> with a range-scoped marker of its own on every shard, with no window.</summary>
    private async Task OpenOnOwnMarkersAsync(TreeRangeDeleteIntent intent)
    {
        // Persisted before any marker opens, so a crash leaves an intent the reminder
        // closes, closing whatever markers it had opened.
        state.State.Intents[intent.IntentId] = intent;
        await WriteRowAsync();
        await EnsureReminderAsync();

        var token = MarkerToken(intent.IntentId);
        var opens = new Task[intent.Shards.Length];
        for (var i = 0; i < opens.Length; i++)
        {
            opens[i] = ShardRoot(intent.Shards[i]).OpenHandOffMarkerAsync(token, intent.StartInclusive, intent.EndExclusive);
        }

        await Task.WhenAll(opens);
    }

    /// <inheritdoc />
    public Task<long?> GetOpenIntentGenerationAsync(Guid intentId) =>
        Task.FromResult<long?>(
            FindDelete(intentId) is { Closing: false } ? state.State.Generation : null);

    /// <inheritdoc />
    public async Task CloseIntentAsync(Guid intentId)
    {
        if (FindDelete(intentId) is { } intent)
        {
            await CloseCoreAsync([intent]);
        }
    }

    /// <inheritdoc />
    public async Task RetireForPurgeAsync()
    {
        // Reports of ended walks are for intents this drops; their close must not run after it.
        CancelCoalescedClose();
        _windowShards.Clear();

        var storage = WalAppendFenceStorage.Resolve(context.ActivationServices)
            ?? throw new InvalidOperationException(
                $"Tree '{TreeId}': the range-delete fence cannot be retired: no grain storage provider is registered under '{LatticeOptions.StorageProviderName}'.");

        // The floor first: from the moment the state is gone, a re-created incarnation's
        // first generation is read from it, so it must already cover every generation
        // this incarnation handed out, including one a close raised but never claimed.
        var cover = Math.Max(state.State.Generation, state.State.ClaimedGeneration);
        if (cover > 0)
        {
            await WalAppendFenceRows.RaiseRoutingFloorAsync(storage, TreeId, WalRoutingInitiator.TreeRangeDelete, cover);
        }

        if (state.RecordExists || cover > 0 || state.State.Intents.Count > 0)
        {
            await state.ClearStateAsync();
            state.State = new TreeRangeDeleteFenceState();
        }

        await UnregisterReminderAsync();
    }

    /// <inheritdoc />
    public Task<long> GetRetiringGenerationAsync() =>
        Task.FromResult(Math.Max(state.State.Generation, state.State.ClaimedGeneration));

    /// <inheritdoc />
    public async Task<long[]> EnsureInitialisedAsync()
    {
        await SeedGenerationAsync();
        return await ClaimEverywhereAsync(persistClaim: true);
    }

    /// <inheritdoc />
    public async Task ReceiveReminder(string reminderName, TickStatus status)
    {
        if (!string.Equals(reminderName, ReminderName, StringComparison.Ordinal))
        {
            return;
        }

        await CloseDueIntentsAsync();
        await CloseIdleWindowAsync();

        // An open window keeps its token's intent, so it keeps the reminder too.
        if (state.State.Intents.Count == 0)
        {
            await UnregisterReminderAsync();
        }
    }

    /// <summary>
    /// Ensures the current generation is claimed at every partition before an intent
    /// is handed it: the first intent claims the generation above the range-delete
    /// initiator's routing floor (1 for a tree id never purged, #5668), and a close
    /// interrupted mid-claim is finished.
    /// </summary>
    private async Task EnsureGenerationClaimedAsync()
    {
        await SeedGenerationAsync();
        if (state.State.ClaimedGeneration < state.State.Generation)
        {
            await ClaimEverywhereAsync(persistClaim: true);
        }
    }

    /// <summary>
    /// Seeds the first generation above the range-delete initiator's routing floor (#5668):
    /// 1 for a tree id never purged. A no-op once the fence holds a generation.
    /// </summary>
    private async Task SeedGenerationAsync()
    {
        if (state.State.Generation == 0)
        {
            var floor = 0L;
            if (WalAppendFenceStorage.Resolve(context.ActivationServices) is { } storage)
            {
                floor = await WalAppendFenceRows.ReadRoutingFloorAsync(storage, TreeId, WalRoutingInitiator.TreeRangeDelete);
            }

            state.State.Generation = floor + 1;
            await WriteRowAsync();
        }
    }

    /// <summary>
    /// Claims <see cref="TreeRangeDeleteFenceState.Generation"/> at every WAL partition
    /// of the tree and returns the claim heads, indexed by partition. A refusal means a
    /// partition already holds a higher generation (this state was lost or reset): the
    /// fence raises its generation above it and claims again, everywhere.
    /// </summary>
    /// <param name="persistClaim">
    /// Whether to write <see cref="TreeRangeDeleteFenceState.ClaimedGeneration"/> before
    /// returning. A close passes <see langword="false"/> and records it in the write that
    /// removes its intents: a crash in between leaves the intents closing and the
    /// generation unclaimed in the row, and either makes the next use claim it again.
    /// </param>
    private async Task<long[]> ClaimEverywhereAsync(bool persistClaim)
    {
        var partitions = await optionsResolver.GetWalPartitionsAsync(TreeId);
        for (var round = 1; ; round++)
        {
            var generation = state.State.Generation;
            var claims = new Task<WalAppendFenceClaimResult>[partitions];
            for (var p = 0; p < partitions; p++)
            {
                claims[p] = grainFactory
                    .GetGrain<IWalShardGrain>(string.Concat(TreeId, "/", p.ToString(System.Globalization.CultureInfo.InvariantCulture)))
                    .ClaimRoutingGenerationAsync(WalRoutingInitiator.TreeRangeDelete, generation, CancellationToken.None);
            }

            var results = await Task.WhenAll(claims);
            var refusedAbove = 0L;
            var heads = new long[partitions];
            for (var p = 0; p < partitions; p++)
            {
                if (results[p].Accepted)
                {
                    heads[p] = results[p].Head;
                }
                else
                {
                    refusedAbove = Math.Max(refusedAbove, results[p].Refusal);
                }
            }

            if (refusedAbove == 0)
            {
                state.State.ClaimedGeneration = Math.Max(state.State.ClaimedGeneration, generation);
                if (persistClaim)
                {
                    await WriteRowAsync();
                }

                return heads;
            }

            if (round >= MaxClaimRounds)
            {
                throw new InvalidOperationException(
                    $"Tree '{TreeId}': the range-delete generation could not be claimed at every WAL partition after {MaxClaimRounds} rounds.");
            }

            state.State.Generation = Math.Max(state.State.Generation, refusedAbove) + 1;
            await WriteRowAsync();
        }
    }

    private IShardRootGrain ShardRoot(int shardIndex) =>
        grainFactory.GetGrain<IShardRootGrain>(
            string.Concat(TreeId, "/", shardIndex.ToString(System.Globalization.CultureInfo.InvariantCulture)));

    private async Task EnsureReminderAsync()
    {
        if (_reminderRegistered)
        {
            return;
        }

        await reminderRegistry.RegisterOrUpdateReminder(context.GrainId, ReminderName, ReminderPeriod, ReminderPeriod);
        _reminderRegistered = true;
    }

    private async Task UnregisterReminderAsync()
    {
        var reminder = await reminderRegistry.GetReminder(context.GrainId, ReminderName);
        if (reminder is not null)
        {
            await reminderRegistry.UnregisterReminder(context.GrainId, reminder);
        }

        _reminderRegistered = false;
    }
}
