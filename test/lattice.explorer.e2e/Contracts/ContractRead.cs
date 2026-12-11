namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

/// <summary>
/// A paged read judged by the pages it has read rather than by one fixed retry budget per page
/// (#6636). A verify that reads a tree straight after a heavy establish (C1 after recovering the
/// archive and replaying the re-migration) meets leaves whose write-ahead log has not been
/// drained: a cold page must replay those leaves first, the silo's WAL replay admission gate
/// (a few permits per silo) refuses the replays it cannot admit with <c>ResourceExhausted</c>
/// ("tree is busy (storage back-pressure)"), and each refused read re-arms the replay. That is
/// designed, retryable back-pressure, not a fault, but under a backlog one page can stay refused
/// past the read interceptor's fixed budget. The read therefore keeps every page it has read,
/// resumes from the last continuation token after a transient failure, and fails only when no
/// page has been read for the stall window.
/// </summary>
public static class ContractRead
{
    /// <summary>How long a read may go without reading one more page.</summary>
    public static readonly TimeSpan DefaultStall = TimeSpan.FromMinutes(3);

    /// <summary>The absolute deadline of a read, however steadily it reads pages.</summary>
    public static readonly TimeSpan DefaultCeiling = TimeSpan.FromMinutes(12);

    /// <summary>
    /// Reads every page <paramref name="page"/> serves, from the first to the one that returns no
    /// continuation token; a page that fails transiently is read again from the same token, so the
    /// pages already read are kept.
    /// </summary>
    /// <typeparam name="T">The entry type.</typeparam>
    /// <param name="what">What is read, for retries and the timeout's message.</param>
    /// <param name="page">Reads the page at a continuation token (<see langword="null"/> for the first).</param>
    /// <param name="stall">How long the read may go without reading a page.</param>
    /// <param name="ceiling">The absolute deadline.</param>
    /// <returns>Every entry, in page order.</returns>
    /// <exception cref="TimeoutException">The read stalled, or ran past the ceiling.</exception>
    public static async Task<IReadOnlyList<T>> WhileAdvancingAsync<T>(
        string what,
        Func<string?, Task<(IReadOnlyList<T> Entries, string? Next)>> page,
        TimeSpan stall,
        TimeSpan ceiling)
    {
        ArgumentNullException.ThrowIfNull(page);
        var entries = new List<T>();
        string? token = null;
        long pages = 0;
        await ContractWait.UntilAdvancingAsync(
            what,
            async () =>
            {
                do
                {
                    var (read, next) = await page(token);
                    entries.AddRange(read);
                    token = next;
                    pages++;
                }
                while (token is not null);

                return true;
            },
            () => pages,
            stall,
            ceiling,
            () => $"{pages} pages ({entries.Count} entries) read");
        return entries;
    }
}
