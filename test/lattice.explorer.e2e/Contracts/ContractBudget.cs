using System.Diagnostics;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

/// <summary>
/// A wall-clock budget for a chapter's establish steps (#6593). Each step is logged as it
/// starts and finishes, and a step still running when the budget runs out fails with a
/// <see cref="TimeoutException"/> naming that step, rather than leaving the leg's hang guard
/// (vstest blame, which only resets on test start and finish events) to kill the testhost
/// without saying what it was waiting on.
/// </summary>
/// <param name="chapter">The chapter, for the log and failure text.</param>
/// <param name="budget">The total time the chapter's steps may take.</param>
public sealed class ContractBudget(string chapter, TimeSpan budget)
{
    private readonly Stopwatch _clock = Stopwatch.StartNew();

    /// <summary>Runs <paramref name="body"/> as the named step, within what remains of the budget.</summary>
    /// <param name="step">What the step does, for the log and failure text.</param>
    /// <param name="body">The step.</param>
    public async Task StepAsync(string step, Func<Task> body)
    {
        ArgumentNullException.ThrowIfNull(body);

        var start = _clock.Elapsed;
        var remaining = budget - start;
        if (remaining <= TimeSpan.Zero)
        {
            throw new TimeoutException(
                $"{chapter} spent its {budget.TotalSeconds:0} second budget before starting {step}.");
        }

        TestContext.Progress.WriteLine($"{chapter}: {step} start at {start.TotalSeconds:0.0} s");
        var task = body();
        try
        {
            await task.WaitAsync(remaining);
        }
        catch (TimeoutException) when (!task.IsCompleted)
        {
            // The abandoned step keeps running; observe its eventual fault so it is not reported
            // as unobserved after this failure.
            _ = task.ContinueWith(static t => _ = t.Exception, TaskScheduler.Default);
            throw new TimeoutException(
                $"{chapter} exceeded its {budget.TotalSeconds:0} second budget at "
                + $"{_clock.Elapsed.TotalSeconds:0} s, still waiting on {step} "
                + $"(started at {start.TotalSeconds:0} s).");
        }

        TestContext.Progress.WriteLine(
            $"{chapter}: {step} done at {_clock.Elapsed.TotalSeconds:0.0} s ({(_clock.Elapsed - start).TotalSeconds:0.0} s)");
    }
}
