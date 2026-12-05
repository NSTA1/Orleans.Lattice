using System.Text;
using Orleans.Lattice.Explorer.UI.Areas.Data;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>
/// The CSV record reader on its own (issue #5365): quoting, records that span lines, blank
/// lines, and every way a record is marked malformed or the file refused.
/// </summary>
[TestFixture]
public sealed class DataImportCsvReaderTests
{
    [Test]
    public void Constructor_null_lines_throws()
    {
        Assert.That(() => new DataImportCsvReader(null!, ','), Throws.ArgumentNullException);
    }

    [Test]
    public async Task ReadRecordAsync_empty_file_returns_false()
    {
        var records = await ReadAllAsync(Array.Empty<byte>());

        Assert.That(records, Is.Empty);
    }

    [Test]
    public async Task ReadRecordAsync_plain_fields_split_on_delimiter_and_skip_blank_lines()
    {
        var records = await ReadAllAsync("a;b;c\n\n\nd;;e\n", ';');

        Assert.That(records, Has.Count.EqualTo(2));
        Assert.That(records[0].Fields, Is.EqualTo(new[] { "a", "b", "c" }));
        Assert.That(records[0].Line, Is.EqualTo(1));
        Assert.That(records[1].Fields, Is.EqualTo(new[] { "d", string.Empty, "e" }));
        Assert.That(records[1].Line, Is.EqualTo(4));
        Assert.That(records.Select(r => r.Error), Is.All.Null);
    }

    [Test]
    public async Task ReadRecordAsync_quoted_field_keeps_delimiter_and_doubled_quote()
    {
        var records = await ReadAllAsync("\"a,b\",\"say \"\"hi\"\"\"\n");

        Assert.That(records.Single().Fields, Is.EqualTo(new[] { "a,b", "say \"hi\"" }));
        Assert.That(records.Single().Error, Is.Null);
    }

    [Test]
    public async Task ReadRecordAsync_quoted_field_spanning_lines_keeps_crlf_and_starts_on_first_line()
    {
        var records = await ReadAllAsync("\r\n\"one\r\ntwo\nthree\",x\r\nnext\n");

        Assert.That(records, Has.Count.EqualTo(2));
        Assert.That(records[0].Fields, Is.EqualTo(new[] { "one\r\ntwo\nthree", "x" }));
        Assert.That(records[0].Line, Is.EqualTo(2));
        Assert.That(records[1].Fields, Is.EqualTo(new[] { "next" }));
        Assert.That(records[1].Line, Is.EqualTo(5));
    }

    [Test]
    public async Task ReadRecordAsync_quote_inside_unquoted_field_is_text()
    {
        var records = await ReadAllAsync("ab\"c,d\n");

        Assert.That(records.Single().Fields, Is.EqualTo(new[] { "ab\"c", "d" }));
        Assert.That(records.Single().Error, Is.Null);
    }

    [Test]
    public async Task ReadRecordAsync_text_after_closing_quote_is_an_error_naming_the_field()
    {
        var records = await ReadAllAsync("x,\"ab\"cd,y\n");

        Assert.That(records.Single().Error, Is.EqualTo("There is text after the closing quote of field 2."));
        Assert.That(records.Single().Fields, Is.EqualTo(new[] { "x", "abcd", "y" }));
    }

    [Test]
    public async Task ReadRecordAsync_quote_unclosed_at_end_of_file_is_an_error()
    {
        var records = await ReadAllAsync("a,\"bc\nde");

        Assert.That(records.Single().Error, Is.EqualTo("A quoted field is never closed."));
        Assert.That(records.Single().Fields, Is.EqualTo(new[] { "a", "bc\nde" }));
    }

    [Test]
    public async Task ReadRecordAsync_quote_unclosed_keeps_first_error()
    {
        var records = await ReadAllAsync("\"a\"b,\"c");

        Assert.That(records.Single().Error, Is.EqualTo("There is text after the closing quote of field 1."));
    }

    [Test]
    public async Task ReadRecordAsync_invalid_utf8_is_an_error_but_the_next_record_is_clean()
    {
        var bytes = new byte[] { (byte)'a', 0xFF, (byte)',', (byte)'b', (byte)'\n', (byte)'c', (byte)'\n' };

        var records = await ReadAllAsync(bytes);

        Assert.That(records, Has.Count.EqualTo(2));
        Assert.That(records[0].Error, Is.EqualTo("The text is not valid UTF-8."));
        Assert.That(records[0].Fields, Has.Length.EqualTo(2));
        Assert.That(records[1].Error, Is.Null);
        Assert.That(records[1].Fields, Is.EqualTo(new[] { "c" }));
    }

    [Test]
    public async Task ReadRecordAsync_longer_line_after_shorter_one_reads_whole()
    {
        var longField = new string('z', 600);

        var records = await ReadAllAsync("s\n" + longField + ",t\n");

        Assert.That(records, Has.Count.EqualTo(2));
        Assert.That(records[1].Fields, Is.EqualTo(new[] { longField, "t" }));
    }

    [Test]
    public async Task ReadRecordAsync_more_than_max_fields_is_an_error_and_caps_fields()
    {
        var line = new string(',', DataImportCsvReader.MaxFields) + "\n";

        var records = await ReadAllAsync(line);

        Assert.That(records.Single().Fields, Has.Length.EqualTo(DataImportCsvReader.MaxFields));
        Assert.That(records.Single().Error, Is.EqualTo("The record has more than 10,000 fields."));
    }

    [Test]
    public async Task ReadRecordAsync_too_many_fields_keeps_an_earlier_error()
    {
        var bytes = new List<byte> { 0xFF };
        bytes.AddRange(Encoding.UTF8.GetBytes(new string(',', DataImportCsvReader.MaxFields) + "\n"));

        var records = await ReadAllAsync(bytes.ToArray());

        Assert.That(records.Single().Fields, Has.Length.EqualTo(DataImportCsvReader.MaxFields));
        Assert.That(records.Single().Error, Is.EqualTo("The text is not valid UTF-8."));
    }

    [Test]
    public void ReadRecordAsync_quoted_record_longer_than_bound_throws_with_record_line()
    {
        var bytes = Encoding.UTF8.GetBytes("ok\n\"abcdef\nghijkl\"\n");
        using var lines = new DataImportLineReader(new MemoryStream(bytes), 10);
        var reader = new DataImportCsvReader(lines, ',');

        var exception = Assert.ThrowsAsync<DataImportFileException>(async () =>
        {
            while (await reader.ReadRecordAsync(CancellationToken.None))
            {
            }
        });

        Assert.That(exception!.Line, Is.EqualTo(2));
        Assert.That(exception.Message, Does.StartWith("The record on line 2 is longer than"));
    }

    [Test]
    public void ReadRecordAsync_cancelled_token_throws()
    {
        using var lines = new DataImportLineReader(new MemoryStream(Encoding.UTF8.GetBytes("a\n")), 1024);
        var reader = new DataImportCsvReader(lines, ',');
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        Assert.That(
            async () => await reader.ReadRecordAsync(cancellation.Token),
            Throws.InstanceOf<OperationCanceledException>());
    }

    private static Task<List<Record>> ReadAllAsync(string text, char delimiter = ',') =>
        ReadAllAsync(Encoding.UTF8.GetBytes(text), delimiter);

    private static async Task<List<Record>> ReadAllAsync(byte[] bytes, char delimiter = ',')
    {
        using var lines = new DataImportLineReader(new MemoryStream(bytes), 64 * 1024);
        var reader = new DataImportCsvReader(lines, delimiter);
        var records = new List<Record>();
        while (await reader.ReadRecordAsync(CancellationToken.None))
        {
            records.Add(new Record(reader.Fields.ToArray(), reader.RecordLine, reader.Error));
        }

        return records;
    }

    private sealed record Record(string[] Fields, long Line, string? Error);
}
