namespace Orleans.Lattice.Explorer.UI.Navigation;

/// <summary>
/// One shell-owned native area: a stop on the directory spine, a root segment of
/// the address grammar, and optionally a source of address completions and
/// palette commands (epic decision E2).
/// </summary>
/// <remarks>
/// <para>
/// The contract is <see langword="internal"/> on purpose, and nothing public lets
/// another assembly register an area or a completion source: an area
/// registration API would be an external extension model by another name. An
/// area registers itself
/// from its own <c>ShellServiceCollectionExtensions.&lt;Area&gt;.cs</c> partial
/// with <see cref="ExplorerAreaServiceCollectionExtensions.AddExplorerArea{TArea}"/>.
/// </para>
/// <para>
/// Areas are resolved per circuit. <see cref="ExplorerAreaDirectory"/> asks each
/// one for its availability, time-boxed. A definite fault answers
/// <see cref="AreaAvailability.Hidden"/>: an area that cannot say it may be seen
/// is not shown. A transient fault, no answer in time, or the area itself
/// reporting that it could not check answers <see cref="AreaAvailability.Unchecked"/>
/// (shown demoted and asked again), except that an area already known to be
/// hidden for the caller stays hidden, and one already known to be shown keeps
/// that answer, marked stale.
/// </para>
/// </remarks>
internal interface IExplorerArea
{
    /// <summary>
    /// The area's lower-case route segment and stable identity, such as
    /// <c>data</c>: a lower-case letter followed by lower-case letters, digits and
    /// hyphens.
    /// </summary>
    string Key { get; }

    /// <summary>The area's name on the spine and on Home, such as "Data".</summary>
    string DisplayName { get; }

    /// <summary>The area's position on the directory spine; lower comes first, ties by <see cref="Key"/>.</summary>
    int DirectoryOrder { get; }

    /// <summary>
    /// Whether the area's content follows the active tenant, so its address is
    /// rooted at <c>/t/{tenant}</c> when tenancy is on. Cluster-wide areas return
    /// <see langword="false"/> and are never tenant-rooted.
    /// </summary>
    bool IsTenantScoped => true;

    /// <summary>
    /// Whether <paramref name="address"/>, an address in this area, follows the
    /// active tenant. Defaults to <see cref="IsTenantScoped"/>; an area whose
    /// pages are rooted differently - a cluster-wide directory beside a
    /// tenant-rooted workspace - answers per address. The navigator asks this,
    /// not <see cref="IsTenantScoped"/>, when it canonicalizes, resolves or
    /// re-roots an address.
    /// </summary>
    /// <param name="address">An address whose area is this one.</param>
    bool IsTenantScopedAt(Address.ExplorerAddress address) => IsTenantScoped;

    /// <summary>
    /// How the address line groups the path of <paramref name="address"/>, an
    /// address in this area, into chain nodes: the number of consecutive path
    /// segments each node spans, outermost first. <see langword="null"/>, the
    /// default, is one node per segment. An area whose path holds a logical tree
    /// id answers so the whole id - <c>t/acme/a/crm/orders</c> - is one node.
    /// </summary>
    /// <remarks>
    /// The spans must be positive and sum to the path's length; an answer that
    /// does not is ignored and the path falls back to one node per segment.
    /// </remarks>
    /// <param name="address">An address whose area is this one.</param>
    IReadOnlyList<int>? GetChainSpans(Address.ExplorerAddress address) => null;

    /// <summary>
    /// Whether <paramref name="address"/>, an address in this area, renders
    /// standalone: the layout keeps every gate it applies to the content, but
    /// draws no header, address line or directory spine around it. Defaults to
    /// <see langword="false"/>; an area answers <see langword="true"/> only for a
    /// page meant to fill a browser window of its own, such as an app's UI opened
    /// in a new window.
    /// </summary>
    /// <param name="address">An address whose area is this one.</param>
    bool IsStandaloneAt(Address.ExplorerAddress address) => false;

    /// <summary>
    /// Whether the page at <paramref name="address"/>, an address in this area,
    /// opens while the area is <see cref="AreaAvailabilityKind.Unchecked"/>: the
    /// layout renders the page, beneath the notice that the area could not be
    /// checked, instead of closing it. The page also opens while the area's probe
    /// has not answered yet, rather than waiting it out (#6735). Defaults to
    /// <see langword="false"/>.
    /// </summary>
    /// <remarks>
    /// Answer <see langword="true"/> only for a page that gates itself: one that
    /// probes the caller's grants on the object it shows, admits nothing until that
    /// probe answers, and fails closed when it faults. An area that was definitely
    /// refused (<see cref="AreaAvailabilityKind.Hidden"/> or
    /// <see cref="AreaAvailabilityKind.Unavailable"/>) stays closed whatever this
    /// answers (#6708).
    /// </remarks>
    /// <param name="address">An address whose area is this one.</param>
    bool OpensWhileUncheckedAt(Address.ExplorerAddress address) => false;

    /// <summary>
    /// The area's completion source for the address line, or <see langword="null"/>
    /// for none. Only a <see cref="AreaAvailabilityKind.Visible"/> area is asked.
    /// </summary>
    IAddressCompletionSource? Completions => null;

    /// <summary>
    /// The commands the area contributes to the palette. Every one must also be a
    /// visible control in the area, carrying <c>data-lt-command="{Id}"</c>.
    /// </summary>
    IReadOnlyList<ExplorerCommand> Commands => [];

    /// <summary>
    /// Whether this caller may see the area now. Answer from the area's facade
    /// capability probe; do not turn a probe failure into
    /// <see cref="AreaAvailability.Visible"/>.
    /// </summary>
    /// <param name="cancellationToken">Cancelled when the directory stops waiting.</param>
    ValueTask<AreaAvailability> GetAvailabilityAsync(CancellationToken cancellationToken);

    /// <summary>
    /// One plain sentence for the Home estate overview, such as "12 trees, 2 with
    /// dead letters", or <see langword="null"/> for none.
    /// </summary>
    /// <param name="cancellationToken">Cancelled when Home stops waiting.</param>
    ValueTask<string?> GetHomeStatusAsync(CancellationToken cancellationToken) => ValueTask.FromResult<string?>(null);

    /// <summary>
    /// A very short figure shown beside the area's stop on the spine, such as
    /// <c>1,204</c> trees or <c>2 lag</c>, or <see langword="null"/> for none. Keep
    /// it to a few characters and cheap: the directory asks for it, time-boxed, on
    /// every navigation, and only of visible areas.
    /// </summary>
    /// <param name="cancellationToken">Cancelled when the directory stops waiting.</param>
    ValueTask<string?> GetDirectoryBadgeAsync(CancellationToken cancellationToken) => ValueTask.FromResult<string?>(null);
}
