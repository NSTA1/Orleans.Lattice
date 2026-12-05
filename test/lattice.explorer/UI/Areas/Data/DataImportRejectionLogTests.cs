using Orleans.Lattice.Explorer.UI.Areas.Data;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>
/// The import's list of refused lines: its JSON-lines file, the in-memory first page,
/// reading it back, and its removal with the import, including when the file cannot
/// be deleted.
/// </summary>
[TestFixture]
public sealed class DataImportRejectionLogTests
{
    private string _directory = null!;

    [SetUp]
    public void SetUp()
    {
        _directory = Path.Combine(Path.GetTempPath(), "lattice-rejection-log-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_directory);
    }

    [TearDown]
    public void TearDown()
    {
        foreach (var file in Directory.EnumerateFiles(_directory))
        {
            File.SetAttributes(file, FileAttributes.Normal);
        }

        Directory.Delete(_directory, recursive: true);
    }

    [Test]
    public void Adding_no_refusal_is_refused()
    {
        using var log = new DataImportRejectionLog(_directory);

        Assert.That(() => log.Add(null!), Throws.ArgumentNullException);
    }

    [Test]
    public void A_log_without_refusals_writes_no_file_and_reads_back_empty()
    {
        using var log = new DataImportRejectionLog(_directory);

        using var stream = log.OpenRead();

        Assert.Multiple(() =>
        {
            Assert.That(log.Count, Is.Zero);
            Assert.That(log.Shown, Is.Empty);
            Assert.That(log.FilePath, Is.Null);
            Assert.That(stream.Length, Is.Zero);
            Assert.That(stream.CanWrite, Is.False);
            Assert.That(Directory.EnumerateFiles(_directory), Is.Empty);
        });
    }

    [Test]
    public async Task A_refusal_without_a_line_and_with_unusual_text_is_written_as_one_json_line()
    {
        using var log = new DataImportRejectionLog(_directory);
        log.Add(new DataImportRejection(null, "caf\u00e9 <&>", "format", "said \"no\"\nthen stopped"));

        using var reader = new StreamReader(log.OpenRead());
        var text = await reader.ReadToEndAsync();

        Assert.Multiple(() =>
        {
            Assert.That(text, Is.EqualTo("{\"line\":null,\"key\":\"caf\u00e9 <&>\",\"code\":\"format\",\"reason\":\"said \\\"no\\\"\\nthen stopped\"}\n"));
            Assert.That(log.FilePath, Does.StartWith(_directory));
            Assert.That(log.Shown.Single().Line, Is.Null);
        });
    }

    [Test]
    public async Task A_refusal_without_a_key_writes_a_null_key()
    {
        using var log = new DataImportRejectionLog(_directory);
        log.Add(new DataImportRejection(7, null, "denied", "no"));

        using var reader = new StreamReader(log.OpenRead());

        Assert.That(await reader.ReadToEndAsync(), Is.EqualTo("{\"line\":7,\"key\":null,\"code\":\"denied\",\"reason\":\"no\"}\n"));
    }

    [Test]
    public async Task The_file_can_be_read_while_refusals_are_still_being_added()
    {
        using var log = new DataImportRejectionLog(_directory);
        log.Add(new DataImportRejection(1, "a", "denied", "no"));

        using (var reader = new StreamReader(log.OpenRead()))
        {
            log.Add(new DataImportRejection(2, "b", "denied", "no"));
            Assert.That(await reader.ReadToEndAsync(), Does.Contain("\"key\":\"a\""));
        }

        using var again = new StreamReader(log.OpenRead());
        var lines = (await again.ReadToEndAsync()).Split('\n', StringSplitOptions.RemoveEmptyEntries);

        Assert.That(lines, Has.Length.EqualTo(2));
    }

    [Test]
    public void Refusals_added_after_disposal_are_ignored()
    {
        var log = new DataImportRejectionLog(_directory);
        log.Dispose();

        log.Add(new DataImportRejection(1, "a", "denied", "no"));

        Assert.Multiple(() =>
        {
            Assert.That(log.Count, Is.Zero);
            Assert.That(log.Shown, Is.Empty);
            Assert.That(Directory.EnumerateFiles(_directory), Is.Empty);
        });
    }

    [Test]
    public void Reading_a_disposed_log_is_refused()
    {
        var log = new DataImportRejectionLog(_directory);
        log.Dispose();

        Assert.That(() => log.OpenRead(), Throws.InstanceOf<ObjectDisposedException>());
    }

    [Test]
    public void Disposing_twice_is_harmless_and_disposing_an_empty_log_deletes_nothing()
    {
        var log = new DataImportRejectionLog(_directory);

        Assert.Multiple(() =>
        {
            Assert.That(log.Dispose, Throws.Nothing);
            Assert.That(log.Dispose, Throws.Nothing);
        });
    }

    [Test]
    public void Disposing_deletes_the_file_once()
    {
        var log = new DataImportRejectionLog(_directory);
        log.Add(new DataImportRejection(1, "a", "denied", "no"));
        var path = log.FilePath!;

        log.Dispose();
        log.Dispose();

        Assert.That(File.Exists(path), Is.False);
    }

    [Test]
    public void A_file_still_held_open_does_not_stop_the_import_closing()
    {
        var log = new DataImportRejectionLog(_directory);
        log.Add(new DataImportRejection(1, "a", "denied", "no"));
        var path = log.FilePath!;

        // A reader that does not share delete access makes the delete fail on Windows.
        using (new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
        {
            Assert.That(log.Dispose, Throws.Nothing);
        }

        Assert.That(log.Count, Is.EqualTo(1));
    }

    [Test]
    public void A_file_that_may_not_be_deleted_does_not_stop_the_import_closing()
    {
        var log = new DataImportRejectionLog(_directory);
        log.Add(new DataImportRejection(1, "a", "denied", "no"));

        // A read-only file refuses deletion on Windows; elsewhere the delete succeeds.
        File.SetAttributes(log.FilePath!, FileAttributes.ReadOnly);

        Assert.That(log.Dispose, Throws.Nothing);
    }

    [Test]
    public void A_log_without_a_directory_uses_the_temporary_directory()
    {
        using var log = new DataImportRejectionLog();
        log.Add(new DataImportRejection(1, "a", "denied", "no"));

        Assert.That(Path.GetDirectoryName(log.FilePath), Is.EqualTo(Path.GetDirectoryName(Path.Combine(Path.GetTempPath(), "x"))));
    }
}
