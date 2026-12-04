using System.Text.Json;
using Orleans.Lattice.Explorer.UI.Areas.Data;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>
/// The RFC 6901 JSON Pointer an import resolves against each NDJSON line (issue #5365):
/// parsing and escapes, resolution through objects and arrays, and the scalar text a key
/// segment takes.
/// </summary>
[TestFixture]
public sealed class DataImportJsonPointerTests
{
    [TestCase(null)]
    [TestCase("")]
    [TestCase("id")]
    public void TryParse_text_not_starting_with_slash_is_refused(string? text)
    {
        Assert.That(DataImportJsonPointer.TryParse(text, out var pointer, out var error), Is.False);
        Assert.That(pointer, Is.Null);
        Assert.That(error, Is.EqualTo($"\"{text}\" is not a JSON Pointer: it starts with / and names a field, such as /id."));
    }

    [TestCase("/a~")]
    [TestCase("/a~2b")]
    [TestCase("/ok/~x")]
    public void TryParse_bad_tilde_escape_is_refused(string text)
    {
        Assert.That(DataImportJsonPointer.TryParse(text, out var pointer, out var error), Is.False);
        Assert.That(pointer, Is.Null);
        Assert.That(error, Is.EqualTo($"\"{text}\" is not a JSON Pointer: ~ must be written ~0, and / inside a name ~1."));
    }

    [Test]
    public void TryParse_valid_pointer_keeps_text_and_has_no_error()
    {
        Assert.That(DataImportJsonPointer.TryParse("/order/id", out var pointer, out var error), Is.True);
        Assert.That(error, Is.Null);
        Assert.That(pointer!.Text, Is.EqualTo("/order/id"));
    }

    [Test]
    public void TryResolve_escapes_name_slash_and_tilde_members()
    {
        using var document = JsonDocument.Parse("""{"a/b":{"c~d":{"~1":7}}}""");

        var value = Resolve("/a~1b/c~0d/~01", document.RootElement);

        Assert.That(value?.GetInt32(), Is.EqualTo(7));
    }

    [Test]
    public void TryResolve_nested_member_and_array_element()
    {
        using var document = JsonDocument.Parse("""{"lines":[{"sku":"x"},{"sku":"y"}]}""");

        Assert.That(Resolve("/lines/1/sku", document.RootElement)?.GetString(), Is.EqualTo("y"));
        Assert.That(Resolve("/lines/0", document.RootElement)?.ValueKind, Is.EqualTo(JsonValueKind.Object));
    }

    [Test]
    public void TryResolve_empty_member_name()
    {
        using var document = JsonDocument.Parse("""{"":"blank"}""");

        Assert.That(Resolve("/", document.RootElement)?.GetString(), Is.EqualTo("blank"));
    }

    [TestCase("/missing")]
    [TestCase("/id/deeper")]
    [TestCase("/list/2")]
    [TestCase("/list/01")]
    [TestCase("/list/-1")]
    [TestCase("/list/x")]
    [TestCase("/list/")]
    [TestCase("/list/99999999999")]
    [TestCase("/list/0/inner")]
    public void TryResolve_no_value_at_pointer_returns_false_and_default(string text)
    {
        using var document = JsonDocument.Parse("""{"id":5,"list":[10,20]}""");
        DataImportJsonPointer.TryParse(text, out var pointer, out _);

        Assert.That(pointer!.TryResolve(document.RootElement, out var value), Is.False);
        Assert.That(value.ValueKind, Is.EqualTo(JsonValueKind.Undefined));
    }

    [Test]
    public void TryResolve_index_zero_resolves()
    {
        using var document = JsonDocument.Parse("[42]");

        Assert.That(Resolve("/0", document.RootElement)?.GetInt32(), Is.EqualTo(42));
    }

    [TestCase("\"text\"", "text")]
    [TestCase("12.50", "12.50")]
    [TestCase("true", "true")]
    [TestCase("false", "false")]
    [TestCase("null", null)]
    [TestCase("{}", null)]
    [TestCase("[]", null)]
    public void ScalarText_scalar_text_or_null(string json, string? expected)
    {
        using var document = JsonDocument.Parse(json);

        Assert.That(DataImportJsonPointer.ScalarText(document.RootElement), Is.EqualTo(expected));
    }

    private static JsonElement? Resolve(string text, JsonElement root)
    {
        Assert.That(DataImportJsonPointer.TryParse(text, out var pointer, out var error), Is.True, error);
        return pointer!.TryResolve(root, out var value) ? value : null;
    }
}
