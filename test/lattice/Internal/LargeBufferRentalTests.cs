namespace Orleans.Lattice.Tests.Internal;

/// <summary>
/// Pins that <see cref="LargeBufferRental"/> pools only small buffers, so a
/// batch-sized rental is never parked in the shared pool after it is returned (#6150).
/// </summary>
[TestFixture]
public sealed class LargeBufferRentalTests
{
    [Test]
    public void A_large_rental_is_exact_length_and_never_reused_after_return()
    {
        var length = LargeBufferRental.MaxPooledLength + 1;

        var first = LargeBufferRental.Rent(length);
        LargeBufferRental.Return(first);
        var second = LargeBufferRental.Rent(length);

        Assert.That(first, Has.Length.EqualTo(length));
        Assert.That(second, Is.Not.SameAs(first));
    }

    [Test]
    public void A_small_rental_comes_from_the_shared_pool()
    {
        var buffer = LargeBufferRental.Rent(1000);
        try
        {
            Assert.That(buffer.Length, Is.GreaterThanOrEqualTo(1000));
            Assert.That(buffer.Length, Is.LessThanOrEqualTo(LargeBufferRental.MaxPooledLength));
            Assert.That(System.Numerics.BitOperations.IsPow2(buffer.Length), Is.True);
        }
        finally
        {
            LargeBufferRental.Return(buffer);
        }
    }

    [Test]
    public void Returning_null_throws()
    {
        Assert.Throws<ArgumentNullException>(() => LargeBufferRental.Return(null!));
    }
}
