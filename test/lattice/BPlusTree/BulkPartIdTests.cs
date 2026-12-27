using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

[TestFixture]
public sealed class BulkPartIdTests
{
    private static string IdOf(params string[] keys) => BulkPartId.For("op", 3, [.. keys.Select(static key => KeyValuePair.Create(key, new byte[] { 1 }))]);

    [Test]
    public void The_id_names_the_operation_the_shard_and_the_keys() =>
        Assert.That(IdOf("a", "b"), Does.StartWith("op-3-").And.EqualTo(BulkPartId.For("op", 3, [new("a", [9]), new("b", [])])), "whatever the values are");

    [Test]
    public void Other_keys_give_another_id() =>
        Assert.That(new[] { IdOf(), IdOf("ab"), IdOf("a"), IdOf("a", "b"), IdOf("", "ab"), IdOf("ab", ""), IdOf("b", "a") }, Is.Unique);
}
