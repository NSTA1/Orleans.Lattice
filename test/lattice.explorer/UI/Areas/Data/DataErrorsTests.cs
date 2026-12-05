using Grpc.Core;
using Orleans.Lattice.Explorer.Core.Connection;
using Orleans.Lattice.Explorer.UI.Areas.Data;
using Orleans.Lattice.Explorer.UI.Transport;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>
/// The Data area's fault classifier: every outcome it recognizes, the default for
/// everything else, and the fixed sentence each describes, which never repeats the
/// server's own words.
/// </summary>
[TestFixture]
public sealed class DataErrorsTests
{
    private const string Physical = "t/acme/orders";

    [TestCase(StatusCode.PermissionDenied, true)]
    [TestCase(StatusCode.Unauthenticated, true)]
    [TestCase(StatusCode.NotFound, false)]
    public void A_wrapped_status_reads_as_denied_only_for_a_refusal(StatusCode status, bool denied)
    {
        Assert.That(DataErrors.IsDenied(Wrapped(status)), Is.EqualTo(denied));
    }

    [TestCase(StatusCode.PermissionDenied, true)]
    [TestCase(StatusCode.Unauthenticated, true)]
    [TestCase(StatusCode.Internal, false)]
    public void A_bare_status_reads_as_denied_only_for_a_refusal(StatusCode status, bool denied)
    {
        Assert.That(DataErrors.IsDenied(Bare(status)), Is.EqualTo(denied));
    }

    [Test]
    public void A_state_fault_flagged_as_needing_sign_in_reads_as_denied()
    {
        Assert.That(DataErrors.IsDenied(new LatticeStateApiException(Physical) { RequiresAuthentication = true }), Is.True);
    }

    [Test]
    public void A_state_fault_without_a_status_or_flags_is_not_denied()
    {
        Assert.That(DataErrors.IsDenied(new LatticeStateApiException(Physical)), Is.False);
    }

    [Test]
    public void Any_other_fault_is_not_denied()
    {
        Assert.That(DataErrors.IsDenied(new InvalidOperationException(Physical)), Is.False);
    }

    [Test]
    public void A_bare_unimplemented_status_is_not_offered()
    {
        Assert.Multiple(() =>
        {
            Assert.That(DataErrors.IsNotOffered(Bare(StatusCode.Unimplemented)), Is.True);
            Assert.That(DataErrors.IsNotOffered(Bare(StatusCode.Internal)), Is.False);
            Assert.That(DataErrors.IsNotOffered(Wrapped(StatusCode.Internal)), Is.False);
            Assert.That(DataErrors.IsNotOffered(new InvalidOperationException(Physical)), Is.False);
        });
    }

    [TestCase(StatusCode.FailedPrecondition, false, true)]
    [TestCase(StatusCode.FailedPrecondition, true, true)]
    [TestCase(StatusCode.InvalidArgument, false, false)]
    [TestCase(StatusCode.InvalidArgument, true, true)]
    [TestCase(StatusCode.Internal, true, false)]
    public void A_bare_status_reads_as_an_expired_cursor(StatusCode status, bool resuming, bool expired)
    {
        Assert.That(DataErrors.IsCursorExpired(Bare(status), resuming), Is.EqualTo(expired));
    }

    [Test]
    public void A_state_fault_without_a_status_or_an_unrelated_fault_is_not_an_expired_cursor()
    {
        Assert.Multiple(() =>
        {
            Assert.That(DataErrors.IsCursorExpired(new LatticeStateApiException(Physical), resuming: true), Is.False);
            Assert.That(DataErrors.IsCursorExpired(Wrapped(StatusCode.Internal), resuming: true), Is.False);
            Assert.That(DataErrors.IsCursorExpired(new ArgumentException(Physical), resuming: false), Is.False);
            Assert.That(DataErrors.IsCursorExpired(new InvalidOperationException(Physical), resuming: true), Is.False);
        });
    }

    [Test]
    public void Describing_needs_a_fault_and_an_action()
    {
        Assert.Multiple(() =>
        {
            Assert.That(() => DataErrors.Describe(null!, "read it"), Throws.ArgumentNullException);
            Assert.That(() => DataErrors.Describe(new InvalidOperationException(), null!), Throws.ArgumentNullException);
            Assert.That(() => DataErrors.Describe(new InvalidOperationException(), string.Empty), Throws.ArgumentException);
        });
    }

    [Test]
    public void A_bootstrapping_tree_is_described_as_finishing_its_bootstrap()
    {
        Assert.That(
            DataErrors.Describe(new LatticeTreeBootstrappingException(Physical), "read it"),
            Is.EqualTo("This tree is finishing a legacy in-place bootstrap; reads resume when it completes."));
    }

    [Test]
    public void A_bare_refusal_and_a_bare_unimplemented_status_have_their_own_sentences()
    {
        Assert.Multiple(() =>
        {
            Assert.That(DataErrors.Describe(Bare(StatusCode.Unauthenticated), "read it"), Is.EqualTo("You do not have permission to read it."));
            Assert.That(DataErrors.Describe(Bare(StatusCode.Unimplemented), "seed it"), Is.EqualTo("This cluster does not let you seed it."));
        });
    }

    [Test]
    public void A_schema_rejection_carries_only_the_sanitized_reason()
    {
        var rejection = new ShellValueValidationException(
            Physical, Physical, "k/secret", "Field 'total' must be a number.", new InvalidOperationException(Physical));

        var sentence = DataErrors.Describe(rejection, "save it");

        Assert.Multiple(() =>
        {
            Assert.That(
                sentence,
                Is.EqualTo("The value was rejected by this tree's schema policy. Field 'total' must be a number. Correct the value or update the policy before retrying."));
            Assert.That(sentence, Does.Not.Contain(Physical));
            Assert.That(sentence, Does.Not.Contain("k/secret"));
        });
    }

    [Test]
    public void A_wrapped_not_found_is_described_as_gone()
    {
        Assert.That(DataErrors.Describe(Wrapped(StatusCode.NotFound), "read it"), Is.EqualTo("It no longer exists, or you cannot see it."));
    }

    [Test]
    public void A_transient_state_fault_is_described_as_a_timeout()
    {
        Assert.That(
            DataErrors.Describe(new LatticeStateApiException(Physical) { IsTransient = true }, "read it"),
            Is.EqualTo("The cluster did not answer in time, so the Explorer could not read it. Try again."));
    }

    [Test]
    public void A_non_transient_transport_or_state_fault_gets_the_generic_sentence()
    {
        Assert.Multiple(() =>
        {
            Assert.That(
                DataErrors.Describe(new ShellTransportException(Physical, isTransient: false, new InvalidOperationException(Physical)), "read it"),
                Is.EqualTo("The Explorer could not read it. Try again."));
            Assert.That(
                DataErrors.Describe(Wrapped(StatusCode.Internal), "read it"),
                Is.EqualTo("The Explorer could not read it. Try again."));
        });
    }

    private static RpcException Bare(StatusCode status) => new(new Status(status, Physical));

    private static LatticeStateApiException Wrapped(StatusCode status) => new(Physical, Bare(status));
}
