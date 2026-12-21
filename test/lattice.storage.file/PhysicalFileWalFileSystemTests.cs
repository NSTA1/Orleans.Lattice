namespace Orleans.Lattice.Storage.File.Tests;

/// <summary>
/// Pins <see cref="PhysicalFileWalFileSystem.TryRetainLog"/>, which lets a
/// compaction free the replaced log after releasing the shard gate rather
/// than inside the replace (issue #6905).
/// </summary>
[TestFixture]
public sealed class PhysicalFileWalFileSystemTests
{
    private string _root = null!;

    [SetUp]
    public void SetUp()
    {
        _root = Path.Combine(Path.GetTempPath(), "lattice-file-wal-physical-fs", Guid.NewGuid().ToString("N"));
        System.IO.Directory.CreateDirectory(_root);
    }

    [TearDown]
    public void TearDown()
    {
        try
        {
            if (System.IO.Directory.Exists(_root))
            {
                System.IO.Directory.Delete(_root, recursive: true);
            }
        }
        catch (IOException)
        {
            // Best-effort cleanup; a leaked temp directory does not fail the test.
        }
    }

    [Test]
    public void TryRetainLog_keeps_the_replaced_log_under_its_second_name_until_it_is_deleted()
    {
        var fileSystem = PhysicalFileWalFileSystem.Instance;
        var log = Path.Combine(_root, "wal.log");
        var compacted = log + ".compacting";
        var retained = log + ".retired";
        System.IO.File.WriteAllBytes(log, [1, 2, 3]);
        System.IO.File.WriteAllBytes(compacted, [9]);

        var wasRetained = fileSystem.TryRetainLog(log, retained);
        fileSystem.ReplaceLog(compacted, log);

        Assert.Multiple(() =>
        {
            Assert.That(wasRetained, Is.EqualTo(OperatingSystem.IsWindows()),
                "A second name is created on Windows, and nowhere else.");
            Assert.That(System.IO.File.ReadAllBytes(log), Is.EqualTo(new byte[] { 9 }));
            Assert.That(System.IO.File.Exists(retained), Is.EqualTo(wasRetained));
        });

        if (wasRetained)
        {
            Assert.That(System.IO.File.ReadAllBytes(retained), Is.EqualTo(new byte[] { 1, 2, 3 }),
                "The second name must still reach the replaced log's content.");
        }

        fileSystem.DeleteRetainedLog(retained);
        fileSystem.DeleteRetainedLog(retained);

        Assert.Multiple(() =>
        {
            Assert.That(System.IO.File.Exists(retained), Is.False);
            Assert.That(System.IO.File.ReadAllBytes(log), Is.EqualTo(new byte[] { 9 }),
                "Deleting the second name must leave the live log untouched.");
        });
    }

    [Test]
    public void TryRetainLog_declines_when_the_second_name_already_exists()
    {
        var log = Path.Combine(_root, "wal.log");
        var retained = log + ".retired";
        System.IO.File.WriteAllBytes(log, [1]);
        System.IO.File.WriteAllBytes(retained, [2]);

        Assert.Multiple(() =>
        {
            Assert.That(PhysicalFileWalFileSystem.Instance.TryRetainLog(log, retained), Is.False);
            Assert.That(System.IO.File.ReadAllBytes(retained), Is.EqualTo(new byte[] { 2 }));
        });
    }
}
