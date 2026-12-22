using System.Diagnostics;
using Azure.Core;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>
/// Pins the storage-call census (#6917): how a storage call is classified by
/// account, table, operation and source, and what a report window carries.
/// </summary>
[TestFixture]
public class StorageCallCensusTests
{
    private readonly StorageCallCensus _census = new("msl-x");

    [TestCase("wal", "GET", "http://run-azurite-w0:10002/devstoreaccount1/OrleansLatticeWal()?$filter=PartitionKey%20eq%20%27_m_%7Cmsl-x-estate-003%7C2%27", "acct=w0 table=wal op=query src=estate")]
    [TestCase("wal", "GET", "http://run-azurite-w1:10002/devstoreaccount1/OrleansLatticeWal(PartitionKey='_m_%7Cmsl-x%7C3',RowKey='TAIL')", "acct=w1 table=wal op=point-get src=fg")]
    [TestCase("wal", "POST", "http://run-azurite-w0:10002/devstoreaccount1/$batch", "acct=w0 table=wal op=batch src=batch")]
    [TestCase("wal", "DELETE", "https://myaccount.table.core.windows.net/OrleansLatticeWal(PartitionKey='_lattice_trees%7C0',RowKey='x')", "acct=myaccount table=wal op=delete src=sys")]
    [TestCase("state", "PUT", "http://run-azurite-gs:10002/devstoreaccount1/OrleansLatticeGrainState(PartitionKey='azure-throughput_bplusleaf_d61bc20f',RowKey='leaf')", "acct=gs table=state op=upsert src=bplusleaf")]
    [TestCase("state", "GET", "http://run-azurite-gs:10002/devstoreaccount1/OrleansLatticeGrainState(PartitionKey='azure-throughput_shardroot_msl-x-estate-001_3',RowKey='shardroot')", "acct=gs table=state op=point-get src=shardroot.estate")]
    [TestCase("state", "GET", "http://run-azurite-gs:10002/devstoreaccount1/OrleansLatticeGrainState(PartitionKey='azure-throughput__lattice_shard-handoff_msl-x-estate-003~57',RowKey='_lattice_shard-handoff')", "acct=gs table=state op=point-get src=_lattice_shard-handoff.estate")]
    public void SeriesKey_classifies_account_table_operation_and_source(string table, string method, string uri, string expected)
    {
        Assert.That(_census.SeriesKey(table, method, new Uri(uri)), Is.EqualTo(expected));
    }

    [TestCase("""{"PartitionKey":"azure-throughput_bplusleaf_d61bc20f","RowKey":"leaf","Data":"AA=="}""", "bplusleaf")]
    [TestCase("""{"Data":"AA==","RowKey":"_lattice_leaf-handoff","PartitionKey":"azure-throughput__lattice_leaf-handoff_d61bc20f"}""", "_lattice_leaf-handoff")]
    public void SeriesKey_classifies_an_insert_by_the_entity_in_its_body(string body, string source)
    {
        Assert.That(
            _census.SeriesKey("state", "POST", new Uri("http://run-azurite-gs:10002/devstoreaccount1/OrleansLatticeGrainState"), RequestContent.Create(body)),
            Is.EqualTo("acct=gs table=state op=insert src=" + source));
    }

    [Test]
    public void Window_counts_calls_errors_and_slow_calls_then_resets()
    {
        const string key = "acct=w0 table=wal op=query src=estate";
        _census.Record(key, Stopwatch.GetTimestamp(), error: false);
        _census.Record(key, Stopwatch.GetTimestamp(), error: true);
        _census.Record(key, Stopwatch.GetTimestamp() - (11 * Stopwatch.Frequency), error: false);
        var first = new List<string>();
        var second = new List<string>();

        _census.WriteWindow(15, first.Add);
        _census.WriteWindow(30, second.Add);

        Assert.Multiple(() =>
        {
            Assert.That(first, Has.Count.EqualTo(1));
            Assert.That(first[0], Does.StartWith("[silo:storage] t=15.0s utc="));
            Assert.That(first[0], Does.Contain($"{key} count=3 err=1 slow=1 "));
            Assert.That(second, Is.Empty, "a window with no calls prints nothing");
        });
    }
}
