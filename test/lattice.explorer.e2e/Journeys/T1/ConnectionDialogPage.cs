using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// The editable <b>Connect to a cluster</b> dialog a head offers when it allows interactive
/// endpoint configuration: the endpoint field, the two development switches, the
/// <b>Test connection</b> probe and <b>Save and connect</b>.
/// </summary>
/// <param name="shell">The shell the dialog belongs to.</param>
internal sealed class ConnectionDialogPage(ShellPage shell)
{
    /// <summary>The dialog, once open.</summary>
    public ILocator Dialog => shell.Page.GetByRole(AriaRole.Dialog, new() { Name = "Connect to a cluster" });

    /// <summary>The outcome of the last connection test.</summary>
    public ILocator Result => Dialog.Locator("form div[role=status]");

    /// <summary>
    /// Opens the dialog from the connection indicator's <b>Connection settings</b> button, which a
    /// head allowing interactive endpoint configuration renders in the header, or in the compact
    /// <b>Menu</b> sheet's <b>Connection</b> region.
    /// </summary>
    public async Task OpenAsync()
    {
        if (await shell.IsCompactAsync())
        {
            await shell.OpenMenuAsync();
            await shell.MenuSheet.GetByRole(AriaRole.Region, new() { Name = "Connection" })
                .GetByRole(AriaRole.Button, new() { Name = "Connection settings", Exact = true }).ClickAsync();
        }
        else
        {
            await shell.Banner.GetByRole(AriaRole.Button, new() { Name = "Connection settings", Exact = true }).ClickAsync();
        }

        await Expect(Dialog).ToBeVisibleAsync();
        await Expect(Dialog.GetByRole(AriaRole.Textbox, new() { Name = "Endpoint", Exact = true })).ToBeEditableAsync();
    }

    /// <summary>Fills the endpoint and the development switches.</summary>
    /// <param name="endpoint">The endpoint address.</param>
    /// <param name="plaintext">Whether the endpoint is a plaintext loopback one, which needs both development switches.</param>
    public async Task FillAsync(string endpoint, bool plaintext)
    {
        await Dialog.GetByRole(AriaRole.Textbox, new() { Name = "Endpoint", Exact = true }).FillAsync(endpoint);
        await Dialog.GetByRole(AriaRole.Checkbox, new() { Name = "Insecure loopback development mode", Exact = true }).SetCheckedAsync(plaintext);
        await Dialog.GetByRole(AriaRole.Checkbox, new() { Name = "Allow unencrypted HTTP/2 (h2c)", Exact = true }).SetCheckedAsync(plaintext);
    }

    /// <summary>Runs <b>Test connection</b> and waits for the probe to report.</summary>
    public async Task TestAsync()
    {
        await Dialog.GetByRole(AriaRole.Button, new() { Name = "Test connection", Exact = true }).ClickAsync();
        await Expect(Result).Not.ToContainTextAsync("Testing the connection");
        await Expect(Result).Not.ToBeEmptyAsync();
    }

    /// <summary>Asserts the last test found the endpoint unreachable.</summary>
    public Task ExpectUnreachableAsync() => Expect(Result).ToContainTextAsync("Unreachable");

    /// <summary>Asserts the last test reached the endpoint (with or without a sign-in still required).</summary>
    public Task ExpectReachableAsync() => Expect(Result).ToContainTextAsync("Reachable");

    /// <summary>Saves the endpoint and waits for the dialog to close on the new connection.</summary>
    public async Task SaveAsync()
    {
        await Dialog.GetByRole(AriaRole.Button, new() { Name = "Save and connect", Exact = true }).ClickAsync();
        await Expect(Dialog).ToBeHiddenAsync();
        if (await shell.IsCompactAsync() && await shell.MenuSheet.IsVisibleAsync())
        {
            await shell.CloseMenuAsync();
        }
    }
}
