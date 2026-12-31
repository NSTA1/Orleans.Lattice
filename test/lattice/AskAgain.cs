namespace Orleans.Lattice.Tests;

/// <summary>Asks for a page as a scan does that asks again when a leaf refuses it.</summary>
internal static class AskAgain
{
    internal static async Task<T> AskAsync<T>(Func<Task<T>> page)
    {
        LatticeMissingValueContext.Mark();
        return await page();
    }
}
