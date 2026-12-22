using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Serialization;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree.State;

/// <summary>
/// Every state type member 2 of epic #5605 adds - the hand-off marker rows and the
/// tree range-delete fence's state - round trips through Lattice's binary
/// grain-storage serializer and through the JSON grain-storage serializer a host
/// falls back to when it bypasses Lattice's (#5579): every member is a public
/// property of a concrete type. Each is a new type under a new alias, so 10.2.0 never
/// reads one, and an absent row reads as uninitialised with nothing open, which holds.
/// </summary>
[TestFixture]
public sealed class HandOffMarkerRowRoundTripTests
{
    private static ServiceProvider Services()
    {
        var services = new ServiceCollection();
        services.AddSerializer();
        services.AddSingleton<OrleansJsonSerializer>();
        services.AddSingleton<JsonGrainStorageSerializer>();
        return services.BuildServiceProvider();
    }

    private static T JsonRoundTrip<T>(T value)
    {
        using var services = Services();
        var json = services.GetRequiredService<JsonGrainStorageSerializer>();
        return json.Deserialize<T>(json.Serialize(value)) ?? throw new InvalidOperationException("Round-trip produced null.");
    }

    private static T BinaryRoundTrip<T>(T value)
    {
        using var services = Services();
        var binary = new LatticeGrainStorageSerializer(
            services.GetRequiredService<Serializer>(),
            services.GetRequiredService<JsonGrainStorageSerializer>());
        var payload = binary.Serialize(value);
        Assert.That(payload.ToArray().AsSpan(0, 4).ToArray(), Is.EqualTo("LGB1"u8.ToArray()),
            $"{typeof(T).Name} is marked ILatticeBinaryPersistedState, so it is written in binary");
        return binary.Deserialize<T>(payload) ?? throw new InvalidOperationException("Round-trip produced null.");
    }

    private static ShardHandOffState SampleShard() => new()
    {
        Initialised = true,
        Open = { ["rd:1"] = new HandOffMarkerRange { Token = "rd:1", LowInclusive = "a", HighExclusive = "m" } },
        Closes = { new HandOffClose { Token = "fold:2", LowInclusive = null, HighExclusive = "z", Heads = [3, 4], Sequence = 5 } },
        CompactedHeads = [1, 2],
        RoutingGeneration = 7,
        BulkBirthHints = { ["bulk-op"] = [10, 11] },
        Sequence = 9,
        ReseedLineage = new Guid("5716a000-0000-0000-0000-000000000009"),
    };

    private static void AssertShard(ShardHandOffState round)
    {
        Assert.Multiple(() =>
        {
            Assert.That(round.Initialised, Is.True);
            Assert.That(round.Open["rd:1"].LowInclusive, Is.EqualTo("a"));
            Assert.That(round.Open["rd:1"].HighExclusive, Is.EqualTo("m"));
            Assert.That(round.Closes.Single().Token, Is.EqualTo("fold:2"));
            Assert.That(round.Closes.Single().LowInclusive, Is.Null);
            Assert.That(round.Closes.Single().Heads, Is.EqualTo(new long[] { 3, 4 }));
            Assert.That(round.Closes.Single().Sequence, Is.EqualTo(5));
            Assert.That(round.CompactedHeads, Is.EqualTo(new long[] { 1, 2 }));
            Assert.That(round.RoutingGeneration, Is.EqualTo(7));
            Assert.That(round.BulkBirthHints["bulk-op"], Is.EqualTo(new long[] { 10, 11 }));
            Assert.That(round.Sequence, Is.EqualTo(9));
            Assert.That(round.ReseedLineage, Is.EqualTo(new Guid("5716a000-0000-0000-0000-000000000009")), "the re-seed stamp (#5716)");
        });
    }

    [Test]
    public void Shard_hand_off_marker_round_trips_in_json_and_binary()
    {
        AssertShard(JsonRoundTrip(SampleShard()));
        AssertShard(BinaryRoundTrip(SampleShard()));
    }

    [Test]
    public void Leaf_hand_off_marker_round_trips_in_json_and_binary()
    {
        var row = new LeafHandOffState
        {
            Initialised = true,
            Open = { ["split:x"] = new HandOffMarkerRange { Token = "split:x" } },
            Closes = { new HandOffClose { Token = "reclaim:y", Heads = [6] } },
            CompactedHeads = [2],
            Sequence = 3,
        };

        foreach (var round in new[] { JsonRoundTrip(row), BinaryRoundTrip(row) })
        {
            Assert.Multiple(() =>
            {
                Assert.That(round.Initialised, Is.True);
                Assert.That(round.Open.Keys, Is.EquivalentTo(new[] { "split:x" }));
                Assert.That(round.Closes.Single().Heads, Is.EqualTo(new long[] { 6 }));
                Assert.That(round.CompactedHeads, Is.EqualTo(new long[] { 2 }));
                Assert.That(round.Sequence, Is.EqualTo(3));
            });
        }
    }

    [Test]
    public void A_donor_bound_on_a_leaf_close_round_trips_in_json_and_binary()
    {
        // #5837, rule S: the bound is written with the close's heads, so it must survive both serializers.
        var donor = new Guid("d0000000-0000-0000-0000-0000000005d1");
        var token = new Guid("c0000000-0000-0000-0000-0000000005c1");
        var row = new LeafHandOffState
        {
            Initialised = true,
            SiblingLinkedGeneration = 13,
            SiblingLinkedShard = 3,
            Closes =
            {
                new HandOffClose
                {
                    Token = "split:d",
                    Heads = [7, 8],
                    DonorLeaf = donor,
                    DonorToken = token,
                    AdmittedShard = 2,
                    AdmittedGeneration = 11,
                    LinkedGeneration = 13,
                    LinkedShard = 2,
                    CarryResolvedAt = [true, false],
                },
            },
        };

        foreach (var round in new[] { JsonRoundTrip(row), BinaryRoundTrip(row) })
        {
            var close = round.Closes.Single();
            Assert.Multiple(() =>
            {
                Assert.That(close.Heads, Is.EqualTo(new long[] { 7, 8 }));
                Assert.That(close.DonorLeaf, Is.EqualTo(donor));
                Assert.That(close.DonorToken, Is.EqualTo(token));
                Assert.That(close.AdmittedShard, Is.EqualTo(2));
                Assert.That(close.AdmittedGeneration, Is.EqualTo(11));
                Assert.That(close.LinkedGeneration, Is.EqualTo(13), "the link witness (#5866, B2) did not survive");
                Assert.That(round.SiblingLinkedGeneration, Is.EqualTo(13), "the marker-level witness (#5866, G1) did not survive");
                Assert.That(close.LinkedShard, Is.EqualTo(2), "the witness's shard (#5866, G4 A1) did not survive");
                Assert.That(round.SiblingLinkedShard, Is.EqualTo(3), "the marker-level witness's shard (#5866, G4 A1) did not survive");
                Assert.That(close.CarryResolvedAt, Is.EqualTo(new[] { true, false }), "the per-partition carry resolution (#5866, G4) did not survive");
            });
        }
    }

    [Test]
    public void A_close_written_before_the_link_witness_existed_reads_as_unwitnessed()
    {
        // #5866, B2: the witness is additive; a stored row without it is a pending bound.
        var row = new LeafHandOffState
        {
            Initialised = true,
            Closes = { new HandOffClose { Token = "split:d", Heads = [7], DonorLeaf = Guid.NewGuid(), LinkedGeneration = 13 } },
        };
        using var services = Services();
        var json = services.GetRequiredService<JsonGrainStorageSerializer>();
        var text = json.Serialize(row).ToString();
        var stripped = System.Text.RegularExpressions.Regex.Replace(text, @",?\s*""LinkedGeneration""\s*:\s*13", string.Empty);

        var read = json.Deserialize<LeafHandOffState>(BinaryData.FromString(stripped)) ?? throw new InvalidOperationException("Round-trip produced null.");

        Assert.Multiple(() =>
        {
            Assert.That(stripped, Does.Not.Contain("LinkedGeneration"), "precondition: the witness was stripped from the stored row");
            Assert.That(read.Closes.Single().LinkedGeneration, Is.Zero);
        });
    }

    [Test]
    public void A_close_written_before_carry_resolution_existed_reads_as_carried_everywhere()
    {
        // #5866, G4: the resolved bits are additive; a stored row without them is carried at
        // every partition, never resolved, and never null.
        var row = new LeafHandOffState
        {
            Initialised = true,
            Closes = { new HandOffClose { Token = "split:d", Heads = [7], DonorLeaf = Guid.NewGuid(), CarryResolvedAt = [true] } },
        };
        using var services = Services();
        var json = services.GetRequiredService<JsonGrainStorageSerializer>();
        var text = json.Serialize(row).ToString();
        var stripped = System.Text.RegularExpressions.Regex.Replace(text, @",?\s*""CarryResolvedAt""\s*:\s*(\{[^{}]*\}|\[[^\]]*\])", string.Empty);

        var read = json.Deserialize<LeafHandOffState>(BinaryData.FromString(stripped)) ?? throw new InvalidOperationException("Round-trip produced null.");

        Assert.Multiple(() =>
        {
            Assert.That(stripped, Does.Not.Contain("CarryResolvedAt"), "precondition: the resolved bits were stripped from the stored row");
            Assert.That(read.Closes.Single().CarryResolvedAt, Is.Not.Null.And.Empty);
            Assert.That(HandOffMarkerCore.IsCarryResolvedEverywhere(read.Closes.Single(), 1), Is.False);
        });
    }

    [Test]
    public void Tree_range_delete_fence_state_round_trips_in_json_and_binary()
    {
        var intentId = Guid.NewGuid();
        var row = new TreeRangeDeleteFenceState
        {
            Generation = 4,
            ClaimedGeneration = 3,
            Intents =
            {
                [intentId] = new TreeRangeDeleteIntent
                {
                    IntentId = intentId,
                    StartInclusive = "a",
                    EndExclusive = "b",
                    DeadlineUtcTicks = 42,
                    Shards = [0, 2],
                    Closing = true,
                },
            },
        };

        foreach (var round in new[] { JsonRoundTrip(row), BinaryRoundTrip(row) })
        {
            var intent = round.Intents[intentId];
            Assert.Multiple(() =>
            {
                Assert.That(round.Generation, Is.EqualTo(4));
                Assert.That(round.ClaimedGeneration, Is.EqualTo(3));
                Assert.That(intent.StartInclusive, Is.EqualTo("a"));
                Assert.That(intent.EndExclusive, Is.EqualTo("b"));
                Assert.That(intent.DeadlineUtcTicks, Is.EqualTo(42));
                Assert.That(intent.Shards, Is.EqualTo(new[] { 0, 2 }));
                Assert.That(intent.Closing, Is.True);
            });
        }
    }

    private static TreeRangeDeleteFenceState SampleWindowRow(Guid token, Guid delete) => new()
    {
        Generation = 4,
        ClaimedGeneration = 4,
        Intents = { [token] = new TreeRangeDeleteIntent { IntentId = token, DeadlineUtcTicks = 43, Shards = [0, 2] } },
        Window = new TreeRangeDeleteWindow
        {
            IntentId = token,
            Deletes = { [delete] = new TreeRangeDeleteIntent { IntentId = delete, StartInclusive = "a", EndExclusive = "b", DeadlineUtcTicks = 42 } },
            Open = { ["rd:d"] = new HandOffMarkerRange { Token = "rd:d", LowInclusive = "a", HighExclusive = "b" } },
            Closes = { new HandOffClose { Token = "rd:c", LowInclusive = "c", HighExclusive = "d", Heads = [6, 7] } },
            CompactedHeads = [1, 2],
            Sequence = 3,
            Closing = true,
            LastUsedUtcTicks = 44,
        },
    };

    [Test]
    public void A_fence_row_with_a_range_delete_window_round_trips_in_json_and_binary()
    {
        var token = Guid.NewGuid();
        var delete = Guid.NewGuid();
        var row = SampleWindowRow(token, delete);

        foreach (var round in new[] { JsonRoundTrip(row), BinaryRoundTrip(row) })
        {
            var window = round.Window ?? throw new InvalidOperationException("The window was dropped.");
            Assert.Multiple(() =>
            {
                Assert.That(window.IntentId, Is.EqualTo(token));
                Assert.That(window.Deletes[delete].EndExclusive, Is.EqualTo("b"));
                Assert.That(window.Deletes[delete].DeadlineUtcTicks, Is.EqualTo(42));
                Assert.That(window.Open["rd:d"].HighExclusive, Is.EqualTo("b"));
                Assert.That(window.Closes.Single().Heads, Is.EqualTo(new long[] { 6, 7 }));
                Assert.That(window.Closes.Single().LowInclusive, Is.EqualTo("c"));
                Assert.That(window.CompactedHeads, Is.EqualTo(new long[] { 1, 2 }));
                Assert.That(window.Sequence, Is.EqualTo(3));
                Assert.That(window.Closing, Is.True);
                Assert.That(window.LastUsedUtcTicks, Is.EqualTo(44));
            });
        }
    }

    [Test]
    public void A_fence_row_rewritten_by_the_v10_6_0_type_keeps_the_token_and_drops_the_window_so_it_holds()
    {
        // #6941: a silo rolled back to v10.6.0 reads the row, knows no window and writes it back.
        var token = Guid.NewGuid();
        var delete = Guid.NewGuid();
        using var services = Services();
        var current = services.GetRequiredService<Serializer<TreeRangeDeleteFenceState>>();
        var older = services.GetRequiredService<Serializer<TreeRangeDeleteFenceStateV1060>>();

        var read = older.Deserialize(current.SerializeToArray(SampleWindowRow(token, delete))) ?? throw new InvalidOperationException("Round-trip produced null.");
        var back = current.Deserialize(older.SerializeToArray(read)) ?? throw new InvalidOperationException("Round-trip produced null.");

        var marker = new ShardHandOffState { Initialised = true };
        HandOffMarkerCore.Open(marker, TreeRangeDeleteFenceGrain.MarkerToken(token), null, null);
        Assert.Multiple(() =>
        {
            Assert.That(read.Generation, Is.EqualTo(4));
            Assert.That(read.Intents.Keys, Is.EqualTo(new[] { token }), "the older fence sees the token, never the delete under it");
            Assert.That(read.Intents[token].Shards, Is.EqualTo(new[] { 0, 2 }), "and closes it on every shard it is open on");
            Assert.That(back.Window, Is.Null);
            Assert.That(back.Intents.Keys, Is.EqualTo(new[] { token }));
            Assert.That(HandOffMarkerCore.IsHeldOpen(marker, "x", "z"), Is.True, "with no window to name it, the token holds every leaf");
        });
    }

    [Test]
    public void An_absent_marker_reads_as_uninitialised_with_nothing_open()
    {
        var shard = new ShardHandOffState();
        var leaf = new LeafHandOffState();

        Assert.Multiple(() =>
        {
            Assert.That(shard.Initialised, Is.False, "absence never means closed (B2)");
            Assert.That(leaf.Initialised, Is.False);
            Assert.That(shard.RoutingGeneration, Is.Zero);
            Assert.That(shard.Open, Is.Empty);
            Assert.That(leaf.Open, Is.Empty);
        });
    }
}

/// <summary>The fence's state as v10.6.0 shipped it, field for field, with no window (#6941).</summary>
[GenerateSerializer]
[Alias("test.TreeRangeDeleteFenceStateV1060")]
internal sealed class TreeRangeDeleteFenceStateV1060
{
    /// <summary>The generation.</summary>
    [Id(0)]
    public long Generation { get; set; }

    /// <summary>The claimed generation.</summary>
    [Id(1)]
    public long ClaimedGeneration { get; set; }

    /// <summary>The open intents.</summary>
    [Id(2)]
    public Dictionary<Guid, TreeRangeDeleteIntent> Intents { get; set; } = new();
}
