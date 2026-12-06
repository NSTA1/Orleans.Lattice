using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Drives a bootstrap-copy abort to completion. Since issue #6444 the abort is
/// recorded as an undo intent the phase loop carries out, so a test that needs
/// the copy discarded before it asserts drives the loop until the grain reports it.
/// </summary>
internal static class BootstrapCopyAbortTestExtensions
{
    public static async Task AbortBootstrapCopyToCompletionAsync(
        this ITreeResizeGrain resize, string operationId, int maxPasses = 20)
    {
        for (var pass = 0; pass < maxPasses; pass++)
        {
            if (await resize.RequestBootstrapCopyAbortAsync(operationId)) return;
            await resize.RunResizePassAsync();
        }

        Assert.Fail($"Bootstrap copy {operationId} was not discarded within {maxPasses} passes.");
    }
}
