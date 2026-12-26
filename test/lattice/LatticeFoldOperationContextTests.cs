using Orleans.Runtime;

namespace Orleans.Lattice.Tests;

/// <summary>Tests for <see cref="LatticeFoldOperationContext"/> (issue #6987).</summary>
[TestFixture]
public class LatticeFoldOperationContextTests
{
    [SetUp]
    [TearDown]
    public void EnsureCleanContext() => RequestContext.Remove(LatticeEventConstants.FoldOperationRequestContextKey);

    [Test]
    public void With_names_a_fold_or_none_and_restores_what_was_there()
    {
        using (LatticeFoldOperationContext.With("outer"))
        {
            using (LatticeFoldOperationContext.With("inner"))
                Assert.That(LatticeFoldOperationContext.Current, Is.EqualTo("inner"));

            using (LatticeFoldOperationContext.With(null))
                Assert.That(RequestContext.Get(LatticeEventConstants.FoldOperationRequestContextKey), Is.Null);

            Assert.That(LatticeFoldOperationContext.Current, Is.EqualTo("outer"));
        }

        Assert.That(LatticeFoldOperationContext.Current, Is.Null);
    }

    [TestCase(true)]
    [TestCase("")]
    [TestCase(42)]
    public void A_foreign_value_names_no_fold(object foreign)
    {
        RequestContext.Set(LatticeEventConstants.FoldOperationRequestContextKey, foreign);

        Assert.That(LatticeFoldOperationContext.Current, Is.Null);
    }
}
