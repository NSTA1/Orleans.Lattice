using System.Globalization;
using System.IO.Compression;
using System.Net;
using System.Text;
using Azure;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Data.Tables;
using Orleans.Lattice.Benchmark.UpgradeSilo;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Tests for <see cref="TableWriteLog"/>.</summary>
[TestFixture]
public sealed class UpgradeOracleTableWriteLogTests
{
    private string _path = null!;

    [SetUp]
    public void SetUp() => _path = Path.Combine(TestContext.CurrentContext.WorkDirectory, $"{Guid.NewGuid():N}.gz");

    [TearDown]
    public void TearDown() => File.Delete(_path);

    [Test]
    public async Task Every_write_is_kept_with_its_body_and_its_answer_and_reads_are_not()
    {
        await using (var log = new TableWriteLog(_path))
        {
            var table = Table(log, HttpStatusCode.NoContent, HttpStatusCode.PreconditionFailed, null, HttpStatusCode.NotFound);
            await table.UpsertEntityAsync(new TableEntity("leaf", "row") { ["Data"] = new byte[] { 1, 2, 3 } }, TableUpdateMode.Replace);
            Assert.ThrowsAsync<RequestFailedException>(() => table.UpdateEntityAsync(new TableEntity("leaf", "row") { ["Data"] = "second" }, new ETag("old"), TableUpdateMode.Replace));
            Assert.ThrowsAsync<RequestFailedException>(() => table.DeleteEntityAsync("leaf", "row"));
            Assert.ThrowsAsync<RequestFailedException>(() => table.GetEntityAsync<TableEntity>("leaf", "row"));
        }

        var records = Read(_path);
        Assert.Multiple(() =>
        {
            Assert.That(records.Select(static r => r.Status), Is.EqualTo(new[] { 204, 412, 0 }));
            Assert.That(records.Select(static r => r.Path), Has.All.Contains("PartitionKey='leaf'"));
            Assert.That(records[0].Body, Does.Contain(Convert.ToBase64String([1, 2, 3])));
            Assert.That(records[1].Body, Does.Contain("second"));
            Assert.That(records[2].Body, Is.Empty);
        });
    }

    [Test]
    public async Task What_was_written_can_be_read_while_the_silo_still_runs()
    {
        await using var log = new TableWriteLog(_path);
        await Table(log, HttpStatusCode.NoContent).UpsertEntityAsync(new TableEntity("leaf", "row"), TableUpdateMode.Replace);

        Assert.That(() => Read(_path), Has.Count.EqualTo(1).After(5000, 50));
    }

    private static TableClient Table(TableWriteLog log, params HttpStatusCode?[] answers)
    {
        var options = new TableClientOptions { Transport = new HttpClientTransport(new HttpClient(new Answers(answers))) };
        options.Retry.MaxRetries = 0;
        options.AddPolicy(log, HttpPipelinePosition.PerRetry);
        return new TableServiceClient(
            "DefaultEndpointsProtocol=http;AccountName=a;AccountKey=AAAA;TableEndpoint=http://state:10002/a;", options).GetTableClient("OrleansGrainState");
    }

    private static List<(int Status, string Path, string Body)> Read(string path)
    {
        using var copy = new MemoryStream();
        using (var file = new GZipStream(new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite), CompressionMode.Decompress))
        {
            try
            {
                file.CopyTo(copy);
            }
            catch (InvalidDataException)
            {
                // The silo still writes to it, so its end is missing.
            }
        }

        var (bytes, records) = (copy.ToArray(), new List<(int, string, string)>());
        for (var at = 0; at < bytes.Length;)
        {
            var end = Array.IndexOf(bytes, (byte)'\n', at);
            var fields = Encoding.UTF8.GetString(bytes, at, end - at).Split('\t');
            var length = int.Parse(fields[5], CultureInfo.InvariantCulture);
            records.Add((int.Parse(fields[2], CultureInfo.InvariantCulture), Uri.UnescapeDataString(fields[4]), Encoding.UTF8.GetString(bytes, end + 1, length)));
            at = end + length + 2;
        }

        return records;
    }

    private sealed class Answers(HttpStatusCode?[] answers) : HttpMessageHandler
    {
        private int _next;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            answers[_next++] is { } status
                ? Task.FromResult(new HttpResponseMessage(status) { Content = new StringContent("") })
                : throw new HttpRequestException("no answer");
    }
}
