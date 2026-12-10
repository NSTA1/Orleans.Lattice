using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.U3;

/// <summary>
/// The U3 window's reading of the task board's status line (#6595): the board retries an
/// "unavailable" read itself and says "(unavailable); retrying." meanwhile, which the window must
/// recognise as a failed read so its bounded reload path runs, rather than waiting out its
/// patience on a status it cannot read.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class TaskBoardWindowTests
{
    /// <summary>A read the board is retrying is a failed read with its code.</summary>
    [Test]
    public void ParseReadFailure_retrying_status_is_a_failure_with_its_code()
    {
        var failure = TaskBoardWindow.ParseReadFailure("The board could not be read (unavailable); retrying.");

        Assert.That(failure.Success, Is.True);
        Assert.That(failure.Groups["code"].Value, Is.EqualTo("unavailable"));
        Assert.That(failure.Groups["retrying"].Success, Is.True);
    }

    /// <summary>A failure that stands is a failed read with its code, not retrying.</summary>
    [Test]
    public void ParseReadFailure_final_status_is_a_failure_not_retrying()
    {
        var failure = TaskBoardWindow.ParseReadFailure("The board could not be read (denied).");

        Assert.That(failure.Success, Is.True);
        Assert.That(failure.Groups["code"].Value, Is.EqualTo("denied"));
        Assert.That(failure.Groups["retrying"].Success, Is.False);
    }

    /// <summary>Any other status line is not a failed read.</summary>
    /// <param name="status">A status line.</param>
    [TestCase("")]
    [TestCase("Saved.")]
    [TestCase("The board could not be read (unavailable); retrying")]
    public void ParseReadFailure_other_status_is_not_a_failure(string status)
    {
        Assert.That(TaskBoardWindow.ParseReadFailure(status).Success, Is.False);
    }

    /// <summary>
    /// The window acts on an "unavailable" read the board is retrying and on any failure that
    /// stands, and leaves another retried code to the board's own backoff.
    /// </summary>
    /// <param name="status">A failed-read status line.</param>
    /// <param name="actionable">Whether the window acts on it now.</param>
    [TestCase("The board could not be read (unavailable); retrying.", true)]
    [TestCase("The board could not be read (unavailable).", true)]
    [TestCase("The board could not be read (denied).", true)]
    [TestCase("The board could not be read (rate_limited); retrying.", false)]
    public void IsActionable_reloads_unavailable_and_leaves_other_retries_to_the_board(string status, bool actionable)
    {
        Assert.That(TaskBoardWindow.IsActionable(TaskBoardWindow.ParseReadFailure(status)), Is.EqualTo(actionable));
    }

    /// <summary>
    /// The board still writes both status forms the window parses, so a change to its wording
    /// fails here rather than silently disabling the window's reload path again.
    /// </summary>
    [Test]
    public void Board_writes_both_status_forms_the_window_parses()
    {
        var app = File.ReadAllText(Path.Combine(
            JourneyPaths.RepositoryRoot, "samples", "Explorer", "Apps", "TaskBoard", "src", "ui", "app.mjs"));

        Assert.That(app, Does.Contain("setStatus(\"The board could not be read (\" + code + \").\");"));
        Assert.That(app, Does.Contain("setStatus(\"The board could not be read (\" + code + \"); retrying.\");"));
    }
}
