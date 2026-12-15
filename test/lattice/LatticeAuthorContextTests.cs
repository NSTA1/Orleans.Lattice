namespace Orleans.Lattice.Tests;

/// <summary>
/// Unit tests for the <see cref="LatticeAuthorContext"/> ambient carrier of the
/// authoring principal recorded on history revisions (issue #6394).
/// </summary>
[TestFixture]
public class LatticeAuthorContextTests
{
    [Test]
    public void CurrentTrusted_is_null_outside_a_system_origin_scope()
    {
        using var author = LatticeAuthorContext.Enter("ada");

        Assert.That(LatticeAuthorContext.Current, Is.EqualTo("ada"));
        Assert.That(LatticeAuthorContext.CurrentTrusted, Is.Null);
    }

    [Test]
    public void CurrentTrusted_returns_principal_inside_a_system_origin_scope()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        using var author = LatticeAuthorContext.Enter("ada");

        Assert.That(LatticeAuthorContext.CurrentTrusted, Is.EqualTo("ada"));
    }

    [Test]
    public void Enter_restores_the_prior_principal_on_dispose()
    {
        using (LatticeAuthorContext.Enter("ada"))
        {
            using (LatticeAuthorContext.Enter("bob"))
            {
                Assert.That(LatticeAuthorContext.Current, Is.EqualTo("bob"));
            }

            Assert.That(LatticeAuthorContext.Current, Is.EqualTo("ada"));
        }

        Assert.That(LatticeAuthorContext.Current, Is.Null);
    }

    [TestCase(null)]
    [TestCase("")]
    public void Enter_with_no_principal_clears_an_outer_principal(string? principal)
    {
        using (LatticeAuthorContext.Enter("ada"))
        {
            using (LatticeAuthorContext.Enter(principal))
            {
                Assert.That(LatticeAuthorContext.Current, Is.Null);
            }

            Assert.That(LatticeAuthorContext.Current, Is.EqualTo("ada"));
        }
    }

    [Test]
    public void Dispose_is_idempotent()
    {
        using var outer = LatticeAuthorContext.Enter("ada");
        var inner = LatticeAuthorContext.Enter("bob");
        inner.Dispose();
        using (LatticeAuthorContext.Enter("carol"))
        {
            inner.Dispose();
            Assert.That(LatticeAuthorContext.Current, Is.EqualTo("carol"));
        }
    }

    [Test]
    public async Task ResolvePrincipalAsync_with_no_membership_returns_null()
    {
        Assert.That(await LatticeAuthorContext.ResolvePrincipalAsync(null, CancellationToken.None), Is.Null);
    }
}
