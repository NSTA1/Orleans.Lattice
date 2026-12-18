using Microsoft.Extensions.Logging;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Api.Mcp.RepoContext;

/// <summary>
/// The durable, reminder-anchored coordinator for one repository's indexing job.
/// <para>
/// <b>Decoupled from the request.</b> <see cref="StartAsync"/> records the job,
/// arms a resume reminder, hands the work to the background
/// <see cref="IRepoIndexRunner"/>, and returns at once - so the run outlives the
/// client call that triggered it and a dropped MCP stream never aborts an index.
/// </para>
/// <para>
/// <b>Resumable across restart.</b> The resume reminder is the durable trigger:
/// while a run is in flight it beats as a harmless single-flight heartbeat, and
/// after a host restart it re-fires, reactivates this grain, and re-enqueues the
/// persisted request. The bootstrap pass is idempotent, so the resumed run skips
/// the chunks that already committed and finishes the remainder.
/// </para>
/// </summary>
internal sealed class RepoIndexJobGrain(
    IGrainContext grainContext,
    [PersistentState("repoIndexJob", global::Orleans.Lattice.LatticeOptions.StorageProviderName)]
    IPersistentState<RepoIndexJobState> state,
    IReminderRegistry reminderRegistry,
    IRepoIndexRunner runner,
    TimeProvider timeProvider,
    ILogger<RepoIndexJobGrain> logger) : IRepoIndexJobGrain, IRemindable, IGrainBase
{
    /// <summary>
    /// The stable name of the resume reminder. Never rename it: a rename would
    /// orphan the reminders already registered for in-flight jobs.
    /// </summary>
    private const string ResumeReminderName = "repo-index-resume";

    /// <summary>
    /// The reminder cadence. Orleans reminder granularity is one minute, so the
    /// resume backstop fires at most once a minute; between ticks the run is driven
    /// by the runner, not the reminder.
    /// </summary>
    private static readonly TimeSpan ResumePeriod = TimeSpan.FromMinutes(1);

    IGrainContext IGrainBase.GrainContext => grainContext;

    private string RepoId => this.GetPrimaryKeyString();

    /// <inheritdoc />
    public async Task<RepoIndexProgress> StartAsync(RepoIndexJobRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        // A run is already in flight: re-attach idempotently. Re-enqueue as a
        // belt-and-braces resume (the runner is single-flight, so this is a no-op
        // when the task is genuinely still running) and report current progress.
        if (state.State.Status == RepoIndexStatus.Running)
        {
            runner.Enqueue(state.State.Request ?? request);
            return state.State.ToProgress(RepoId);
        }

        var now = timeProvider.GetUtcNow();
        state.State.Request = request;
        state.State.Status = RepoIndexStatus.Running;
        state.State.Phase = RepoIndexPhase.Pending;
        state.State.FilesScanned = 0;
        state.State.FilesAdded = 0;
        state.State.FilesUpdated = 0;
        state.State.FilesRemoved = 0;
        state.State.FilesUnchanged = 0;
        state.State.ChunksTotal = 0;
        state.State.ChunksCommitted = 0;
        state.State.FilesEmbedded = 0;
        state.State.FilesContentProjected = 0;
        state.State.SymbolsEmbedded = 0;
        // The reset counters describe a reset job only. An ordinary run starting
        // after a reset must not keep quoting that teardown's figures (#6871).
        state.State.TreesSwept = 0;
        state.State.EntriesDeleted = 0;
        state.State.Attempt += 1;
        state.State.StartedAt = now;
        state.State.UpdatedAt = now;
        state.State.CompletedAt = null;
        state.State.ElapsedMilliseconds = null;
        state.State.Error = null;
        await state.WriteStateAsync().ConfigureAwait(true);

        await RegisterResumeReminderAsync().ConfigureAwait(true);
        logger.LogInformation(
            "Repo {RepoId}: indexing job started (attempt {Attempt}); running asynchronously.",
            RepoId, state.State.Attempt);

        runner.Enqueue(request);
        return state.State.ToProgress(RepoId);
    }

    /// <inheritdoc />
    public async Task<bool> EnsureIndexedAsync(bool forceEmbeddingGapScan = false)
    {
        // Never bootstrapped: there is no persisted request to re-drive, so the
        // self-heal sweep has nothing to do for this repository.
        if (state.State.Request is null)
        {
            return false;
        }

        // Already running: a run is in flight (or resuming), so the back-fill it
        // performs will close any embedding gap. Do not start a duplicate.
        if (state.State.Status == RepoIndexStatus.Running)
        {
            return false;
        }

        // A background reconcile or gap back-fill re-drives the persisted request
        // with pruning allowed: these run continuously, so the cheaper pruned walk
        // is the intended behaviour and its periodic full-sweep backstop catches the
        // in-place edits pruning cannot see. An explicit onboarding or re-bootstrap
        // comes through StartAsync with the request as built at the tool seam
        // (AllowPrune left false), so it stays a full, exact walk.
        //
        // A re-drive raised by the out-of-band gap sweep additionally forces the
        // in-pass embedding gap scan, because that sweep re-drives precisely because
        // a vector is missing. Without the flag the pass would honour the periodic
        // scan cadence, heal nothing, and be re-driven again on the sweep's next
        // cycle - so the flag is what keeps the two gap detectors from livelocking.
        await StartAsync(state.State.Request with
        {
            AllowPrune = true,
            ForceEmbeddingGapScan = forceEmbeddingGapScan,
        }).ConfigureAwait(true);
        return true;
    }

    /// <inheritdoc />
    public Task<RepoIndexProgress> GetProgressAsync() =>
        Task.FromResult(state.State.ToProgress(RepoId));

    /// <inheritdoc />
    public Task<RepoIndexJobRequest?> GetRequestAsync() =>
        Task.FromResult(state.State.Request);

    /// <inheritdoc />
    public async Task ReportProgressAsync(RepoIndexProgressUpdate update)
    {
        // A late report for a job that was cleared or already settled is ignored,
        // so a straggling runner callback cannot revive a removed repository.
        if (state.State.Status != RepoIndexStatus.Running)
        {
            return;
        }

        Merge(update);
        state.State.UpdatedAt = timeProvider.GetUtcNow();
        await state.WriteStateAsync().ConfigureAwait(true);
    }

    /// <inheritdoc />
    public async Task<RepoIndexProgress> BeginResetAsync()
    {
        var now = timeProvider.GetUtcNow();
        // A reset is a teardown, not an index run. It is not resumable from a
        // persisted request, so Request is left null and no resume reminder is
        // armed; its lifecycle is nevertheless written into the same job surface
        // index_status reads, so one status verb answers "is this repository being
        // built up or torn down right now". Every build counter is zeroed so a
        // reset never quotes a prior run's file figures, and the reset counters
        // start at zero to be advanced as trees are swept.
        state.State.Request = null;
        state.State.Status = RepoIndexStatus.Running;
        state.State.Phase = RepoIndexPhase.Resetting;
        state.State.FilesScanned = 0;
        state.State.FilesAdded = 0;
        state.State.FilesUpdated = 0;
        state.State.FilesRemoved = 0;
        state.State.FilesUnchanged = 0;
        state.State.ChunksTotal = 0;
        state.State.ChunksCommitted = 0;
        state.State.FilesEmbedded = 0;
        state.State.FilesContentProjected = 0;
        state.State.SymbolsEmbedded = 0;
        state.State.TreesSwept = 0;
        state.State.EntriesDeleted = 0;
        state.State.StartedAt = now;
        state.State.UpdatedAt = now;
        state.State.CompletedAt = null;
        state.State.ElapsedMilliseconds = null;
        state.State.Error = null;

        // Re-mint the index incarnation BEFORE the sweep that discards the derived
        // planes, so anything holding evidence about the old index can see that its
        // evidence no longer applies. The token is the only thing that distinguishes
        // "this repository's index" from "this repository's PREVIOUS index" - the
        // repository id does not, because a reset deliberately preserves the
        // repository (issue #2826).
        state.State.IndexIncarnation = NewIncarnation();
        await state.WriteStateAsync().ConfigureAwait(true);

        logger.LogInformation("Repo {RepoId}: index reset started; running as an observable teardown.", RepoId);
        return state.State.ToProgress(RepoId);
    }

    /// <inheritdoc />
    public async Task ReportResetProgressAsync(int treesSwept, int entriesDeleted)
    {
        // Only a live reset advances. A report for a reset that already settled -
        // or for a job that is now doing something else - is dropped, mirroring
        // ReportProgressAsync's guard, so a straggling call can neither revive a
        // completed teardown nor scribble reset counters onto a running index.
        if (state.State.Status != RepoIndexStatus.Running || state.State.Phase != RepoIndexPhase.Resetting)
        {
            return;
        }

        state.State.TreesSwept = treesSwept;
        state.State.EntriesDeleted = entriesDeleted;
        state.State.UpdatedAt = timeProvider.GetUtcNow();
        await state.WriteStateAsync().ConfigureAwait(true);
    }

    /// <inheritdoc />
    public async Task CompleteResetAsync(long elapsedMilliseconds, int treesSwept, int entriesDeleted)
    {
        var now = timeProvider.GetUtcNow();
        state.State.Status = RepoIndexStatus.Completed;
        state.State.Phase = RepoIndexPhase.Done;
        state.State.TreesSwept = treesSwept;
        state.State.EntriesDeleted = entriesDeleted;
        state.State.UpdatedAt = now;
        state.State.CompletedAt = now;
        state.State.ElapsedMilliseconds = elapsedMilliseconds;
        state.State.Error = null;
        await state.WriteStateAsync().ConfigureAwait(true);

        logger.LogInformation(
            "Repo {RepoId}: index reset completed in {Elapsed} ms ({Trees} trees swept, {Entries} entries dropped).",
            RepoId, elapsedMilliseconds, treesSwept, entriesDeleted);
    }

    /// <inheritdoc />
    public async Task CompleteAsync(RepoIndexProgressUpdate finalCounts, long elapsedMilliseconds)
    {
        Merge(finalCounts);
        var now = timeProvider.GetUtcNow();
        state.State.Status = RepoIndexStatus.Completed;
        state.State.Phase = RepoIndexPhase.Done;
        state.State.UpdatedAt = now;
        state.State.CompletedAt = now;
        state.State.ElapsedMilliseconds = elapsedMilliseconds;
        state.State.Error = null;
        await state.WriteStateAsync().ConfigureAwait(true);

        await UnregisterResumeReminderAsync().ConfigureAwait(true);
        logger.LogInformation(
            "Repo {RepoId}: indexing job completed in {Elapsed} ms ({Added} added, {Updated} updated, {Removed} removed, {Unchanged} unchanged, {Embedded} embedded, {ContentProjected} content projected).",
            RepoId, elapsedMilliseconds, state.State.FilesAdded, state.State.FilesUpdated,
            state.State.FilesRemoved, state.State.FilesUnchanged, state.State.FilesEmbedded, state.State.FilesContentProjected);
    }

    /// <inheritdoc />
    public async Task FailAsync(string error)
    {
        ArgumentNullException.ThrowIfNull(error);

        state.State.Status = RepoIndexStatus.Failed;
        state.State.UpdatedAt = timeProvider.GetUtcNow();
        state.State.Error = error;
        await state.WriteStateAsync().ConfigureAwait(true);

        // Clear the reminder so a logic failure does not retry forever; a fresh
        // client request restarts the job. (A host restart is a different case:
        // the runner never calls FailAsync for a shutdown cancellation, so the
        // reminder survives and resumes the run.)
        await UnregisterResumeReminderAsync().ConfigureAwait(true);
        logger.LogWarning("Repo {RepoId}: indexing job failed: {Error}", RepoId, error);
    }

    /// <inheritdoc />
    public async Task<string> EnsureIndexIncarnationAsync()
    {
        // Mint on first read rather than on StartAsync. StartAsync runs on EVERY
        // reconcile pass, so minting there would hand out a new token every pass
        // and invalidate the very cross-pass evidence the token exists to protect
        // (the gap back-fill's loop detection and saturation backoff). Minting
        // lazily also covers the remove/re-add cycle for free: CancelAndClearAsync
        // clears this state, so the token becomes absent and the next read mints a
        // fresh one - without needing the removal path to know about it.
        if (!string.IsNullOrEmpty(state.State.IndexIncarnation))
        {
            return state.State.IndexIncarnation;
        }

        var minted = NewIncarnation();
        state.State.IndexIncarnation = minted;
        await state.WriteStateAsync().ConfigureAwait(true);
        return minted;
    }

    /// <summary>
    /// Mints a fresh index-incarnation token. A GUID rather than a counter: a
    /// removal clears the state entirely, so a counter would restart at zero and
    /// collide with the incarnation the pre-removal index already used.
    /// </summary>
    /// <returns>A token distinct from every previously minted one.</returns>
    private static string NewIncarnation() => Guid.NewGuid().ToString("N");

    /// <inheritdoc />
    public async Task CancelAndClearAsync()
    {
        runner.Cancel(RepoId);
        await UnregisterResumeReminderAsync().ConfigureAwait(true);
        await state.ClearStateAsync().ConfigureAwait(true);
        state.State = new RepoIndexJobState();
        logger.LogInformation("Repo {RepoId}: indexing job cancelled and cleared.", RepoId);
        this.DeactivateOnIdle();
    }

    /// <inheritdoc />
    public async Task ReceiveReminder(string reminderName, TickStatus status)
    {
        if (reminderName != ResumeReminderName)
        {
            return;
        }

        if (state.State.Status != RepoIndexStatus.Running || state.State.Request is null)
        {
            // Nothing to resume: the job settled or was cleared. Drop the reminder.
            await UnregisterResumeReminderAsync().ConfigureAwait(true);
            return;
        }

        logger.LogInformation(
            "Repo {RepoId}: resume reminder fired; ensuring the index runner is active.", RepoId);
        runner.Enqueue(state.State.Request);
    }

    private void Merge(RepoIndexProgressUpdate update)
    {
        var filesEmbedded = state.State.FilesEmbedded;
        if (update.FilesEmbeddedDelta is { } delta)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(delta);
            filesEmbedded = checked(filesEmbedded + delta);
        }
        else if (update.FilesEmbedded is { } embedded)
        {
            filesEmbedded = Math.Max(filesEmbedded, embedded);
        }

        if (update.Phase is { } phase) state.State.Phase = phase;
        if (update.FilesScanned is { } scanned) state.State.FilesScanned = scanned;
        if (update.FilesAdded is { } added) state.State.FilesAdded = added;
        if (update.FilesUpdated is { } updated) state.State.FilesUpdated = updated;
        if (update.FilesRemoved is { } removed) state.State.FilesRemoved = removed;
        if (update.FilesUnchanged is { } unchanged) state.State.FilesUnchanged = unchanged;
        if (update.ChunksTotal is { } chunksTotal) state.State.ChunksTotal = chunksTotal;
        if (update.ChunksCommitted is { } chunksCommitted) state.State.ChunksCommitted = chunksCommitted;
        state.State.FilesEmbedded = filesEmbedded;
        if (update.FilesContentProjected is { } contentProjected) state.State.FilesContentProjected = contentProjected;
        if (update.SymbolsEmbedded is { } symbolsEmbedded) state.State.SymbolsEmbedded = symbolsEmbedded;
    }

    private async Task RegisterResumeReminderAsync()
    {
        try
        {
            await reminderRegistry.RegisterOrUpdateReminder(
                callingGrainId: grainContext.GrainId,
                reminderName: ResumeReminderName,
                dueTime: ResumePeriod,
                period: ResumePeriod).ConfigureAwait(true);
        }
        catch (Exception ex)
        {
            // A reminder hiccup must not fail the start; the run still proceeds via
            // the runner, only the restart-resume backstop is degraded.
            logger.LogWarning(ex,
                "Repo {RepoId}: failed to register the resume reminder (non-fatal).", RepoId);
        }
    }

    private async Task UnregisterResumeReminderAsync()
    {
        try
        {
            var reminder = await reminderRegistry
                .GetReminder(grainContext.GrainId, ResumeReminderName).ConfigureAwait(true);
            if (reminder is not null)
            {
                await reminderRegistry
                    .UnregisterReminder(grainContext.GrainId, reminder).ConfigureAwait(true);
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex,
                "Repo {RepoId}: failed to unregister the resume reminder (non-fatal).", RepoId);
        }
    }
}
