using Orleans.Lattice.Explorer.UI.Navigation.Address;

namespace Orleans.Lattice.Explorer.UI.Navigation;

/// <summary>
/// Where the user is, as the layout cascades it to the chrome and to every page:
/// the canonical address and the directory's shown stops.
/// </summary>
/// <param name="Address">The canonical address of the current page.</param>
/// <param name="Entries">The shown stops, in spine order.</param>
/// <param name="EntriesLoaded">Whether <paramref name="Entries"/> has been asked for yet; until then it is empty.</param>
/// <param name="TenancyActive">Whether tenancy is on, so the address has a tenant node.</param>
internal sealed record ExplorerLocation(
    ExplorerAddress Address,
    IReadOnlyList<ExplorerAreaEntry> Entries,
    bool EntriesLoaded,
    bool TenancyActive)
{
    /// <summary>The location before anything is known: Home, no stops.</summary>
    public static ExplorerLocation Initial { get; } = new(ExplorerAddress.Home, [], EntriesLoaded: false, TenancyActive: false);

    /// <summary>
    /// The current area's own answer, known before the whole directory has
    /// answered: <see langword="null"/> when that area is hidden. Read only while
    /// <see cref="RoutedLoaded"/> and not <see cref="EntriesLoaded"/>.
    /// </summary>
    public ExplorerAreaEntry? RoutedEntry { get; init; }

    /// <summary>Whether the current area has answered for itself, so its page need not wait for every other area.</summary>
    public bool RoutedLoaded { get; init; }

    /// <summary>Whether the current area's entry is known: the whole directory has answered, or the current area has.</summary>
    public bool CurrentLoaded => EntriesLoaded || RoutedLoaded;

    /// <summary>The entry of the current area, or <see langword="null"/> at Home or when the area is not shown.</summary>
    public ExplorerAreaEntry? CurrentEntry
    {
        get
        {
            if (Address.Area is not { } key)
            {
                return null;
            }

            if (!EntriesLoaded && RoutedLoaded)
            {
                return RoutedEntry is { } routed && string.Equals(routed.Area.Key, key, StringComparison.Ordinal) ? routed : null;
            }

            return Entries.FirstOrDefault(entry => string.Equals(entry.Area.Key, key, StringComparison.Ordinal));
        }
    }

    /// <summary>
    /// Whether the directory shows the area keyed <paramref name="areaKey"/> as openable now.
    /// A hidden, unavailable or unchecked area answers <see langword="false"/>, so a
    /// link into another area is offered only when that area would open.
    /// </summary>
    /// <param name="areaKey">The area's key.</param>
    /// <returns><see langword="true"/> when the area's entry is visible.</returns>
    public bool Shows(string areaKey)
    {
        foreach (var entry in Entries)
        {
            if (entry.IsVisible && string.Equals(entry.Area.Key, areaKey, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }
}
