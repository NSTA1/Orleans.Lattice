using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// The connection indicator wait's contract (#6646): <c>Connecting</c> and <c>Reconnecting</c>
/// are waited out for as long as the page answers, past the stall window in all; a terminal
/// state fails at once; and a page that stops answering fails at the stall window.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class ConnectionWaitSelfTests
{
    private static readonly TimeSpan Stall = TimeSpan.FromSeconds(2);

    /// <summary>A console that reads Connecting past the stall window, while answering, is waited out until it connects.</summary>
    [Test]
    public async Task Connecting_is_waited_out_past_the_stall_window_while_the_page_answers()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();

        await ConnectionWait.UntilConnectedAsync(
            "in the self-test",
            () => Task.FromResult<string?>(clock.Elapsed > Stall * 2 ? "Connected" : "Connecting"),
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(clock.Elapsed, Is.GreaterThan(Stall * 2));
    }

    /// <summary>
    /// A head opened in a brownout reads Disconnected (its degrade window spent) and its health
    /// monitor recovers it: the wait goes on until it connects (#6657).
    /// </summary>
    [Test]
    public async Task Disconnected_is_waited_out_while_the_monitor_recovers_the_connection()
    {
        var reads = 0;

        await ConnectionWait.UntilConnectedAsync(
            "in the self-test",
            () => Task.FromResult<string?>(++reads switch { 1 => "Connecting", < 5 => "Disconnected", _ => "Connected" }),
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(reads, Is.EqualTo(5));
    }

    /// <summary>A console that stays Disconnected fails at the ceiling, naming the last reading.</summary>
    [Test]
    public void Disconnected_past_the_ceiling_fails()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => ConnectionWait.UntilConnectedAsync(
            "in the self-test",
            () => Task.FromResult<string?>("Disconnected"),
            TimeSpan.FromMinutes(1),
            Stall));

        Assert.That(ex!.Message, Does.Contain("ceiling").And.Contain("last reading 'Disconnected'"));
    }

    /// <summary>A terminal state fails the first read, naming the state.</summary>
    [TestCase("Sign-in required")]
    [TestCase("Not configured")]
    public void A_terminal_state_fails_at_once(string state)
    {
        var reads = 0;

        var ex = Assert.ThrowsAsync<InvalidOperationException>(() => ConnectionWait.UntilConnectedAsync(
            "in the self-test",
            () =>
            {
                reads++;
                return Task.FromResult<string?>(state);
            },
            Stall,
            TimeSpan.FromMinutes(1)));

        Assert.That(reads, Is.EqualTo(1));
        Assert.That(ex!.Message, Does.Contain($"'{state}'").And.Contain("terminal"));
    }

    /// <summary>A page that stops answering fails at the stall window, with the last reading.</summary>
    [Test]
    public void An_unanswering_page_fails_at_the_stall_window()
    {
        var reads = 0;

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ConnectionWait.UntilConnectedAsync(
            "in the self-test",
            () => Task.FromResult<string?>(++reads == 1 ? "Connecting" : null),
            Stall,
            TimeSpan.FromMinutes(1)));

        Assert.That(ex!.Message, Does.Contain("made no progress").And.Contain("last reading 'Connecting'"));
    }

    /// <summary>A console stuck on Connecting fails at the ceiling, however steadily it answers.</summary>
    [Test]
    public void Connecting_past_the_ceiling_fails()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => ConnectionWait.UntilConnectedAsync(
            "in the self-test",
            () => Task.FromResult<string?>("Connecting"),
            TimeSpan.FromMinutes(1),
            Stall));

        Assert.That(ex!.Message, Does.Contain("ceiling"));
    }
}
