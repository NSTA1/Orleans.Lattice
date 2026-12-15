using Orleans.Lattice.Explorer.UI.Design.Tokens;
using Orleans.Lattice.Explorer.UI.Layout.Appearance;

namespace Orleans.Lattice.Explorer.Tests.UI.Layout;

/// <summary>
/// An appearance applier whose first apply is held in flight until released, and
/// which records each apply when it lands on the document rather than when it is
/// issued - the order a browser would keep.
/// </summary>
internal sealed class FirstApplyHeldApplier : IShellAppearanceApplier
{
    private int _calls;

    /// <summary>Completes when the first apply has been issued.</summary>
    public TaskCompletionSource FirstStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Lets the first apply land.</summary>
    public TaskCompletionSource ReleaseFirst { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Completes when the second apply has landed.</summary>
    public TaskCompletionSource SecondLanded { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Every appearance that landed, in landing order.</summary>
    public List<(ShellTheme Theme, ShellContrast Contrast, LtDensity Density)> Landed { get; } = [];

    /// <inheritdoc />
    public async ValueTask ApplyAsync(ShellTheme theme, ShellContrast contrast, LtDensity density, CancellationToken cancellationToken = default)
    {
        var call = Interlocked.Increment(ref _calls);
        if (call == 1)
        {
            FirstStarted.SetResult();
            await ReleaseFirst.Task.ConfigureAwait(false);
        }

        lock (Landed)
        {
            Landed.Add((theme, contrast, density));
        }

        if (call == 2)
        {
            SecondLanded.SetResult();
        }
    }
}
