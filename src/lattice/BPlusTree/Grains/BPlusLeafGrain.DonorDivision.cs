using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Issue #7084: a leaf that a division has made does not divide before that division has ended.
/// <para>
/// Until then the leaf before it still holds rows of its range. If it divided now, a parent could
/// already lead to its own new half, and a delete of such a row would find nothing there and record
/// nothing. The row would arrive later and be live again.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// How long a leaf stays over its limit when the leaf before it does not say clearly whether that division has
    /// ended: it cannot be read, it is on 10.6.0, or in a chain an earlier version damaged it never gave up this
    /// leaf's range. Then clients may be writing to this leaf already, so it cannot wait for ever.
    /// </summary>
    internal static readonly TimeSpan DonorDivisionWaitLimit = TimeSpan.FromMinutes(10);

    /// <summary>How long a leaf waits for another grain to answer. Both calls are answered without a turn.</summary>
    private static readonly TimeSpan DonorAnswerLimit = TimeSpan.FromSeconds(2);

    /// <summary>
    /// How long a leaf does not ask again after it got no answer. A write that leaves it over its limit asks before it
    /// divides, and must not wait for a silent neighbour each time.
    /// </summary>
    private static readonly TimeSpan DonorSilencePause = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The division watchdog's count of requests is held at this while the leaf waits, so that it goes on, at its
    /// longest delay, for as long as that takes.
    /// </summary>
    private const int WatchdogRequestsWhileWaiting = 5;

    /// <summary>When the leaf before this one last did not answer; 0 if it has.</summary>
    private long _donorSilentSince;

    /// <summary>Whether this activation knows that the division which made the leaf has ended. It never begins again.</summary>
    private bool _donorDivisionEnded;

    /// <summary>When this activation first put off a division for it; 0 if it has not.</summary>
    private long _donorDivisionAwaitedSince;

    /// <summary>What a test shortens <see cref="DonorDivisionWaitLimit"/> to.</summary>
    internal TimeSpan DonorDivisionWait { get; set; } = DonorDivisionWaitLimit;

    /// <summary>
    /// Whether the division that made this leaf is still under way, by the answer of the leaf before it. Asks once per
    /// activation if that has ended. While it says that it is dividing into this leaf there is no limit: no parent
    /// leads here yet, so no client makes this leaf grow. If the answer is yes, the watchdog tries again, so that no
    /// write is needed.
    /// </summary>
    private async Task<bool> IsDonorStillDividingAsync()
    {
        if (_donorDivisionEnded || state.State is not { PrevSibling: { } before, LowKeyInclusive: { } low } || before == context.GrainId)
        {
            return false;
        }

        var dividing = await AskDonorAsync(before, low);
        if (dividing is false)
        {
            _donorDivisionEnded = true;
            return false;
        }

        if (_donorDivisionAwaitedSince == 0)
        {
            _donorDivisionAwaitedSince = Stopwatch.GetTimestamp();
        }
        else if (Stopwatch.GetElapsedTime(_donorDivisionAwaitedSince) >= DonorDivisionWait)
        {
            ResolveLogger()?.LogWarning(
                "Leaf {LeafId} of tree {TreeId} is over its limit and has waited {Limit} for the leaf before it, {Before}, to end the division that made it. {What} (issue #7084).",
                context.GrainId, state.State.TreeId, DonorDivisionWait, before,
                dividing is true ? "It goes on waiting, and asks the shard root to complete that division" : "It gets no clear answer and divides");
            _donorDivisionAwaitedSince = Stopwatch.GetTimestamp();
            if (dividing is null)
            {
                _donorDivisionEnded = true;
                return false;
            }

            await RequestDonorDivisionAsync(before);
        }

        _divisionWatchdogRequests = Math.Min(_divisionWatchdogRequests, WatchdogRequestsWhileWaiting);
        if (_divisionWatchdog is null)
        {
            TryArmDivisionWatchdog(DivisionWatchdogInitialDelay);
        }

        return true;
    }

    /// <summary>
    /// Whether <paramref name="before"/> is dividing into this leaf, which begins at <paramref name="low"/>;
    /// <see langword="null"/> if it does not say. One that ends exactly there has ended, whichever leaf it is: an empty
    /// one that made this leaf can have been taken over by its own neighbour since.
    /// </summary>
    private async Task<bool?> AskDonorAsync(GrainId before, string low)
    {
        if (_donorSilentSince != 0 && Stopwatch.GetElapsedTime(_donorSilentSince) < DonorSilencePause)
            return null;

        try
        {
            _donorSilentSince = 0;
            var link = await grainFactory.GetGrain<IBPlusLeafGrain>(before).GetKeyRangeAndPrevSiblingAsync().WaitAsync(DonorAnswerLimit);
            if (link.DividedInto == context.GrainId)
                return link.Dividing;

            return link.KeyRange.HighKeyExclusive == low ? false : null;
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogDebug(ex, "Leaf {LeafId} could not ask {Before} whether the division that made it has ended (issue #7084).", context.GrainId, before);
            _donorSilentSince = Stopwatch.GetTimestamp();
            return null;
        }
    }

    /// <summary>A leaf resumes its division when it opens or is written to. One that does neither is asked to here.</summary>
    private async Task RequestDonorDivisionAsync(GrainId before)
    {
        try
        {
            await DivisionShardRoot().RequestLeafDivisionAsync(before, requestedByWrite: false).WaitAsync(DonorAnswerLimit);
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogDebug(ex, "Leaf {LeafId} could not request the division of {Before} (issue #7084).", context.GrainId, before);
        }
    }
}
