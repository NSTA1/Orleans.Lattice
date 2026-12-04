using System.Text;
using Orleans.Lattice.Explorer.UI.Areas.Data;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>
/// The edges of <see cref="DataImportReader"/>: construction and argument
/// guards, the rarer refusals of each format, and the number grammar's corners.
/// </summary>
public sealed partial class DataImportReaderTests
{
    [Test]
    public void A_reader_needs_valid_settings_and_a_stream()
    {
        var reader = new DataImportReader(new DataImportSettings { Format = DataImportFormat.KeyValue });

        Assert.Multiple(() =>
        {
            Assert.That(() => new DataImportReader(null!), Throws.ArgumentNullException);
            Assert.That(() => new DataImportReader(new DataImportSettings { KeyTemplate = "id" }), Throws.ArgumentException.With.Property(nameof(ArgumentException.ParamName)).EqualTo("settings"));
            Assert.That(async () => await reader.ReadAsync(null!).GetAsyncEnumerator().MoveNextAsync(), Throws.ArgumentNullException);
        });
    }

    [Test]
    public async Task Lines_read_counts_every_line_including_blank_ones()
    {
        var reader = new DataImportReader(new DataImportSettings { Format = DataImportFormat.KeyValue });
        var records = new List<DataImportRecord>();
        await foreach (var record in reader.ReadAsync(new MemoryStream(Encoding.UTF8.GetBytes("a=1\n\n \t\r\nb=2\n"))))
        {
            records.Add(record);
        }

        Assert.Multiple(() =>
        {
            Assert.That(records.Select(r => r.Line), Is.EqualTo(new[] { 1L, 4L }));
            Assert.That(reader.LinesRead, Is.EqualTo(4));
        });
    }

    [Test]
    public async Task A_key_value_key_that_is_not_utf8_is_refused()
    {
        var reader = new DataImportReader(new DataImportSettings { Format = DataImportFormat.KeyValue });
        var records = new List<DataImportRecord>();
        await foreach (var record in reader.ReadAsync(new MemoryStream([0xFF, (byte)'=', (byte)'v', (byte)'\n', (byte)'k', (byte)'=', (byte)'v'])))
        {
            records.Add(record);
        }

        Assert.Multiple(() =>
        {
            Assert.That(records[0].Error, Is.EqualTo("The key is not valid UTF-8 text."));
            Assert.That(records[1].Entry!.Key, Is.EqualTo("k"));
        });
    }

    [TestCase("{\"id\":[1]}", "is an array")]
    [TestCase("{\"id\":true}", null)]
    [TestCase("{\"id\":1.5}", null)]
    public async Task Ndjson_keys_come_from_scalars_only(string line, string? reason)
    {
        var records = await ReadAsync(new DataImportSettings { Format = DataImportFormat.Ndjson, KeyTemplate = "/id" }, line + "\n");

        if (reason is null)
        {
            Assert.That(records.Single().Entry, Is.Not.Null);
        }
        else
        {
            Assert.That(records.Single().Error, Does.Contain(reason));
        }
    }

    [Test]
    public async Task Ndjson_refuses_a_line_missing_the_value_field()
    {
        var records = await ReadAsync(
            new DataImportSettings { Format = DataImportFormat.Ndjson, KeyTemplate = "/id", ValueSource = DataImportValueSource.Field, ValueField = "/v" },
            "{\"id\":1}\n{\"id\":2,\"v\":null}\n");

        Assert.Multiple(() =>
        {
            Assert.That(records[0].Error, Is.EqualTo("There is no value at /v."));
            Assert.That(Encoding.UTF8.GetString(records[1].Entry!.Value), Is.EqualTo("null"));
        });
    }

    [Test]
    public async Task A_lattice_export_line_that_is_not_json_or_has_an_empty_key_is_refused()
    {
        var records = await ReadAsync(
            new DataImportSettings { Format = DataImportFormat.LatticeExport },
            "{oops\n{\"key\":\"\",\"value\":1}\n{\"key\":1,\"value\":1}\n");

        Assert.Multiple(() =>
        {
            Assert.That(records[0].Error, Does.StartWith("The line is not one JSON value"));
            Assert.That(records[1].Error, Is.EqualTo("The key is empty."));
            Assert.That(records[2].Error, Does.Contain("no \"key\" string"));
        });
    }

    [Test]
    public async Task A_lattice_export_decodes_base64_and_refuses_a_non_string_one_or_a_non_string_encoding()
    {
        var records = await ReadAsync(
            new DataImportSettings { Format = DataImportFormat.LatticeExport },
            "{\"key\":\"a\",\"value\":\"AP8=\",\"encoding\":\"base64\"}\n"
            + "{\"key\":\"b\",\"value\":5,\"encoding\":\"base64\"}\n"
            + "{\"key\":\"c\",\"value\":\"AA==\",\"encoding\":1}\n");

        Assert.Multiple(() =>
        {
            Assert.That(records[0].Entry!.Value, Is.EqualTo(new byte[] { 0, 255 }));
            Assert.That(records[1].Error, Does.Contain("not valid base64"));
            Assert.That(records[2].Error, Does.Contain("only encoding"));
        });
    }

    [TestCase("{\"trailer\":1}", false)]
    [TestCase("{\"trailer\":{}}", false)]
    [TestCase("{\"trailer\":{\"complete\":\"true\"}}", false)]
    [TestCase("{\"trailer\":{\"complete\":true}}", true)]
    public async Task Only_a_trailer_object_saying_complete_true_marks_the_export_complete(string trailer, bool complete)
    {
        var reader = new DataImportReader(new DataImportSettings { Format = DataImportFormat.LatticeExport });
        var records = new List<DataImportRecord>();
        await foreach (var record in reader.ReadAsync(new MemoryStream(Encoding.UTF8.GetBytes("{\"key\":\"k\",\"value\":1}\n" + trailer + "\n"))))
        {
            records.Add(record);
        }

        Assert.Multiple(() =>
        {
            Assert.That(records, Has.Count.EqualTo(1));
            Assert.That(reader.TrailerSeen, Is.True);
            Assert.That(reader.TrailerComplete, Is.EqualTo(complete));
        });
    }

    [Test]
    public async Task Reading_again_forgets_the_previous_files_trailer()
    {
        var reader = new DataImportReader(new DataImportSettings { Format = DataImportFormat.LatticeExport });
        await foreach (var _ in reader.ReadAsync(new MemoryStream(Encoding.UTF8.GetBytes("{\"trailer\":{\"complete\":true}}\n"))))
        {
        }

        Assert.That(reader.TrailerSeen, Is.True);

        var records = new List<DataImportRecord>();
        await foreach (var record in reader.ReadAsync(new MemoryStream(Encoding.UTF8.GetBytes("{\"key\":\"k\",\"value\":1}\n"))))
        {
            records.Add(record);
        }

        Assert.Multiple(() =>
        {
            Assert.That(records.Single().Entry!.Key, Is.EqualTo("k"));
            Assert.That(reader.TrailerSeen, Is.False);
            Assert.That(reader.TrailerComplete, Is.False);
        });
    }

    [Test]
    public void Csv_refuses_a_header_it_cannot_parse()
    {
        var error = Assert.ThrowsAsync<DataImportFileException>(() =>
            ReadAsync(new DataImportSettings { Format = DataImportFormat.Csv, KeyTemplate = "a" }, "\"a\"b,c\n1,2\n"));

        Assert.That(error!.Message, Does.StartWith("The header row cannot be read"));
    }

    [Test]
    public void Csv_refuses_a_value_column_the_header_does_not_have()
    {
        var error = Assert.ThrowsAsync<DataImportFileException>(() => ReadAsync(
            new DataImportSettings { Format = DataImportFormat.Csv, KeyTemplate = "id", ValueSource = DataImportValueSource.Field, ValueField = "text" },
            "id,v\n1,2\n"));

        Assert.That(error!.Message, Does.Contain("The value names the column \"text\""));
    }

    [Test]
    public async Task Csv_refuses_an_empty_key_and_infers_false()
    {
        var records = await ReadAsync(
            new DataImportSettings { Format = DataImportFormat.Csv, KeyTemplate = "id", InferTypes = true },
            "id,v\n,1\nk,false\n");

        Assert.Multiple(() =>
        {
            Assert.That(records[0].Error, Is.EqualTo("The key is empty."));
            Assert.That(Encoding.UTF8.GetString(records[1].Entry!.Value), Is.EqualTo("{\"id\":\"k\",\"v\":false}"));
        });
    }

    [Test]
    public async Task Csv_reuses_its_row_writer_across_rows()
    {
        var records = await ReadAsync(new DataImportSettings { Format = DataImportFormat.Csv, KeyTemplate = "id" }, "id,v\na,1\nb,2\nc,3\n");

        Assert.That(
            records.Select(r => Encoding.UTF8.GetString(r.Entry!.Value)),
            Is.EqualTo(new[] { "{\"id\":\"a\",\"v\":\"1\"}", "{\"id\":\"b\",\"v\":\"2\"}", "{\"id\":\"c\",\"v\":\"3\"}" }));
    }

    [TestCase("-", false)]
    [TestCase("-a", false)]
    [TestCase("1e", false)]
    [TestCase("1e+", false)]
    [TestCase("1.e5", false)]
    [TestCase("1.5x", false)]
    [TestCase("00", false)]
    [TestCase("-0", true)]
    [TestCase("0.5e-1", true)]
    [TestCase("1E+5", true)]
    [TestCase("123", true)]
    public void Json_number_inference_covers_every_part_of_the_grammar(string text, bool number) =>
        Assert.That(DataImportReader.IsJsonNumber(text), Is.EqualTo(number));
}
