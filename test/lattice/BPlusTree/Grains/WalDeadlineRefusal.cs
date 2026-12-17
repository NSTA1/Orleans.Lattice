using NUnit.Framework.Constraints;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Constraints for what a WAL write caller receives when a WAL deadline gives up
/// (issues #6863, #6865): never a bare <see cref="TimeoutException"/>, but a
/// <see cref="LatticeSaturatedException"/> whose inner exception is the deadline's
/// own <see cref="TimeoutException"/>, with a source that says whether the write
/// may have landed.
/// </summary>
internal static class WalDeadlineRefusal
{
    /// <summary>Any deadline refusal, whatever its source.</summary>
    public static Constraint Any()
        => Throws.TypeOf<LatticeSaturatedException>().And.InnerException.TypeOf<TimeoutException>();

    /// <summary>A deadline refusal raised by <paramref name="source"/>.</summary>
    public static Constraint From(LatticeSaturationSource source)
        => Throws.TypeOf<LatticeSaturatedException>()
            .With.Property(nameof(LatticeSaturatedException.SaturationSource)).EqualTo(source)
            .And.InnerException.TypeOf<TimeoutException>();
}
