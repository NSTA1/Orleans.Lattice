namespace Orleans.Lattice.Explorer.UI.Navigation;

/// <summary>
/// One in-flight per-tree grant scan that outlives the directory's time-box: a
/// check that stops waiting leaves the scan running, and the next check for the
/// same caller joins it instead of starting it again.
/// </summary>
/// <remarks>
/// A denied caller's area availability falls back to probing the catalogue's trees
/// a wave at a time. On a busy cluster that can take longer than the directory
/// waits; were the scan cancelled with the check, every recheck and every
/// navigation would restart it from nothing and the area would never be answered
/// (#6114). The answer is <see langword="true"/> when a tree grants anything,
/// <see langword="false"/> when none does, and <see langword="null"/> when the scan
/// was not answered. See <see cref="DetachedProbe{T}"/> for how waiters join it.
/// </remarks>
internal sealed class DetachedGrantScan : DetachedProbe<bool?>;
