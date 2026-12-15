using Orleans.Lattice.Explorer.EndToEnd.Tests.Checkpoints;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T2;

/// <summary>
/// T2's numbered steps: each runs inside a coverage scope named <c>T2.{n}</c>, and its
/// checkpoints are recorded under the step id <c>t2-{n}</c>.
/// </summary>
/// <param name="session">ada's session, in which most checkpoints are taken.</param>
internal sealed class T2Steps(PersonaSession session)
{
    /// <summary>The journey id checkpoints are recorded under.</summary>
    public const string JourneyId = "t2";

    private readonly JourneyRecorder _recorder = JourneyRecorder.For(JourneyId);

    private string? _step;

    /// <summary>Runs step <paramref name="number"/>, scoping its coverage hits to it.</summary>
    /// <param name="number">The step's number.</param>
    /// <param name="title">The step's title.</param>
    /// <param name="body">The step.</param>
    public async Task RunAsync(int number, string title, Func<Task> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        using var scope = Coverage.BeginScope($"T2.{number}");
        _step = $"{JourneyId}-{number}";
        TestContext.Progress.WriteLine($"T2.{number} {title}");
        try
        {
            await body();
        }
        finally
        {
            _step = null;
        }

        scope.Complete();
    }

    /// <summary>Takes a checkpoint of ada's session within the current step.</summary>
    /// <param name="substep">The checkpoint's id within the step.</param>
    /// <param name="title">What it shows.</param>
    public Task ShotAsync(string substep, string title) => ShotAsync(session, substep, title);

    /// <summary>Takes a checkpoint of <paramref name="other"/> within the current step.</summary>
    /// <param name="other">The session to capture.</param>
    /// <param name="substep">The checkpoint's id within the step.</param>
    /// <param name="title">What it shows.</param>
    public Task ShotAsync(PersonaSession other, string substep, string title)
    {
        ArgumentNullException.ThrowIfNull(other);
        return other.SubstepAsync(_recorder, _step ?? throw new InvalidOperationException("A checkpoint is taken inside a step."), substep, title);
    }
}
