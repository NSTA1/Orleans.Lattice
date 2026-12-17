using System.Text;
using Bunit;
using Grpc.Core;
using Orleans.Lattice.Api.State;
using Orleans.Lattice.Explorer.Core.Connection;
using Orleans.Lattice.Explorer.Tests.UI.Navigation;
using Orleans.Lattice.Explorer.UI.Areas.Data;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>
/// The History tab: a key's timeline with diffs, order, older pages, a point in
/// time, the live tail; a prefix's live changes; and choosing a key.
/// </summary>
[TestFixture]
[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public sealed class DataHistoryPanelTests : DataTestContext
{
    private static readonly DateTimeOffset Start = new(2026, 9, 28, 14, 0, 0, TimeSpan.Zero);

    [Test]
    public void The_timeline_lists_revisions_newest_first_with_a_diff_against_the_previous_value()
    {
        SeedHistory("orders", "k", "{\"status\":\"open\"}", "{\"status\":\"shipped\"}");

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() =>
        {
            var revisions = cut.FindAll(".lt-data-timeline__rev");
            Assert.That(revisions, Has.Count.EqualTo(2));
            Assert.That(revisions[0].QuerySelector(".lt-data-timeline__time")!.TextContent, Is.EqualTo("2026-09-28 14:01:00 UTC"));
            Assert.That(cut.Find(".lt-data-diff__line--added").TextContent, Does.Contain("+   \"status\": \"shipped\""));
            Assert.That(cut.Find(".lt-data-diff__line--removed").TextContent, Does.Contain("-   \"status\": \"open\""));
            Assert.That(cut.Find(".lt-data-toolbar__status").TextContent, Is.EqualTo("2 revisions"));
        });

        Switch(cut, "Newest first").Click();

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__time")[0].TextContent, Is.EqualTo("2026-09-28 14:00:00 UTC")));
    }

    [Test]
    public void Older_revisions_load_on_demand()
    {
        SeedHistory("orders", "k", [.. Enumerable.Range(0, 60).Select(i => $"\"v{i}\"")]);

        var cut = RenderAt("data/orders?tab=history&key=k");
        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(50)));

        Button(cut, "Load older revisions").Click();

        cut.WaitUntil(() =>
        {
            Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(60));
            Assert.That(cut.FindAll("button").Any(button => button.TextContent.Trim() == "Load older revisions"), Is.False);
        });
    }

    [Test]
    public void A_point_in_time_shows_the_key_as_it_stood_and_marks_the_revision_then_in_effect()
    {
        SeedHistory("orders", "k", "\"a\"", "\"b\"", "\"c\"");

        var cut = RenderAt("data/orders?tab=history&key=k&at=2026-09-28T14:01:30Z");

        cut.WaitUntil(() =>
        {
            var revisions = cut.FindAll(".lt-data-timeline__rev");
            Assert.That(revisions, Has.Count.EqualTo(2));
            Assert.That(revisions[0].GetAttribute("aria-current"), Is.EqualTo("true"));
            Assert.That(revisions[0].QuerySelector(".lt-node--join"), Is.Not.Null);
            Assert.That(revisions[1].GetAttribute("aria-current"), Is.Null);
            Assert.That(cut.Markup, Does.Contain("Showing the key as it stood at 2026-09-28 14:01:30 UTC"));
            Assert.That(cut.FindAll("button[role=switch]").Select(s => s.TextContent), Has.None.Contains("Follow new revisions"));
        });

        Button(cut, "Latest").Click();

        cut.WaitUntil(() => Assert.That(CurrentRelative, Is.EqualTo("/data/orders?tab=history&key=k")));
    }

    [Test]
    public void Setting_a_point_in_time_puts_it_in_the_address_and_a_bad_one_is_refused()
    {
        // The As-of field refuses the future, so the clock stands after the time typed.
        Time.Advance(Start.AddDays(3) - Time.GetUtcNow());
        SeedHistory("orders", "k", "\"a\"");
        var cut = RenderAt("data/orders?tab=history&key=k");
        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));

        Control(cut, "As of").Input("not a time");
        cut.Find("form.lt-toolbar").Submit();
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-field__error").TextContent, Does.Contain("Write a time such as")));

        Control(cut, "As of").Input("2026-09-28 14:05:00");
        cut.Find("form.lt-toolbar").Submit();

        cut.WaitUntil(() => Assert.That(CurrentRelative, Is.EqualTo("/data/orders?tab=history&key=k&at=2026-09-28T14%3A05%3A00Z")));
    }

    [Test]
    public void A_point_in_time_is_picked_from_the_calendar_and_put_in_the_address()
    {
        // #4148: the As-of field was free text; it is a date and time picker in UTC.
        SeedHistory("orders", "k", "\"a\"");
        var cut = RenderAt("data/orders?tab=history&key=k");
        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));

        cut.Find("form.lt-toolbar .lt-datetime__toggle").Click();
        cut.FindAll(".lt-datetime__pick").Single(pick => pick.TextContent == "1 hour ago").Click();
        var picked = Control(cut, "As of").GetAttribute("value");
        cut.Find("form.lt-toolbar").Submit();

        Assert.That(picked, Does.Match(@"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$"), "the picked time is shown as an ISO instant in UTC");
        cut.WaitUntil(() => Assert.That(CurrentRelative, Is.EqualTo("/data/orders?tab=history&key=k&at=" + Uri.EscapeDataString(picked!))));
    }

    [Test]
    public void A_point_in_time_in_the_future_is_refused_before_it_reaches_the_address()
    {
        SeedHistory("orders", "k", "\"a\"");
        var cut = RenderAt("data/orders?tab=history&key=k");
        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));

        Control(cut, "As of").Input("2999-01-01T00:00:00Z");
        cut.Find("form.lt-toolbar").Submit();

        Assert.Multiple(() =>
        {
            Assert.That(cut.Find(".lt-field__error").TextContent, Does.Contain("Choose a time that is not in the future."));
            Assert.That(CurrentRelative, Is.EqualTo("/data/orders?tab=history&key=k"));
        });
    }

    [Test]
    public void Metadata_only_revisions_are_explained_once_for_the_timeline_not_under_each_revision()
    {
        // #3987: "Only the value's size and hash were retained." repeated on every revision.
        SeedHistory("orders", "k", "\"a\"", "\"b\"", "\"c\"");
        Client.History[("orders", "k")] =
        [
            .. Client.History[("orders", "k")].Select(revision => revision with
            {
                ValuePreview = [],
                Retention = new RevisionRetention { Mode = HistoryRetentionMode.MetadataOnly, ValueRetained = false },
            }),
        ];

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(3)));
        Assert.Multiple(() =>
        {
            Assert.That(cut.FindAll(".lt-data-timeline__rev .lt-data-note"), Is.Empty, "no revision repeats the note");
            Assert.That(cut.FindAll(".lt-data-note").Count(note => note.TextContent == DataHistoryPanel.MetadataOnlyText), Is.EqualTo(1));
            Assert.That(cut.FindAll(".lt-data-timeline__kind").Select(kind => kind.TextContent), Is.All.EqualTo("Set - value not kept"));
        });
    }

    [Test]
    public void A_revision_whose_value_was_not_kept_is_not_called_a_metadata_change()
    {
        // #4149: "Set (metadata only)" read as a change to the key's metadata, when it
        // is a write whose value bytes the retention mode did not keep.
        SeedHistory("orders", "k", "\"a\"");
        Client.History[("orders", "k")] =
        [
            .. Client.History[("orders", "k")].Select(revision => revision with
            {
                ValuePreview = [],
                Retention = new RevisionRetention { Mode = HistoryRetentionMode.MetadataOnly, ValueRetained = false },
            }),
        ];

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));
        var timeline = cut.Find(".lt-data-timeline").TextContent;
        var note = string.Join(" ", cut.FindAll(".lt-data-note").Select(element => element.TextContent));
        Assert.Multiple(() =>
        {
            Assert.That(timeline, Does.Not.Contain("metadata only"));
            Assert.That(cut.Find(".lt-data-timeline__kind").TextContent, Is.EqualTo("Set - value not kept"));
            Assert.That(note, Does.Contain("size and hash"));
            Assert.That(note, Does.Contain("not a metadata change"));
        });
    }

    [Test]
    public void A_timeline_with_retained_values_has_no_metadata_only_note()
    {
        SeedHistory("orders", "k", "\"a\"");

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));
        Assert.That(cut.FindAll(".lt-data-note").Select(note => note.TextContent), Has.None.EqualTo(DataHistoryPanel.MetadataOnlyText));
    }

    [Test]
    public void The_as_of_field_starts_empty_says_empty_means_latest_and_shows_its_zone_without_a_stale_sample_time()
    {
        // #3987: a placeholder of 2026-09-28T14:00:00Z read as a pre-filled, stale value.
        // #4148: the empty state is prose, and the zone is always shown.
        SeedHistory("orders", "k", "\"a\"");

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));
        var field = Control(cut, "As of");
        var described = field.GetAttribute("aria-describedby")!.Split(' ').Select(id => cut.Find("#" + id).TextContent).ToArray();
        Assert.Multiple(() =>
        {
            Assert.That(field.GetAttribute("value") ?? string.Empty, Is.Empty);
            Assert.That(field.GetAttribute("placeholder"), Is.EqualTo("Latest"));
            Assert.That(described, Does.Contain("UTC").And.Contain(DataHistoryPanel.AtHint));
        });
    }

    [Test]
    public void The_live_tail_appends_new_revisions_as_they_happen()
    {
        SeedHistory("orders", "k", "\"a\"");
        var cut = RenderAt("data/orders?tab=history&key=k");
        cut.WaitUntil(() => Assert.That(Client.OpenFeeds, Is.EqualTo(1)));
        Assert.That(Client.ObserveRequests[^1].StartInclusive, Is.EqualTo("k"));

        Client.Feeds[^1].Writer.TryWrite(FakeStateClient.Change("orders", "k", ticks: Start.AddMinutes(5).UtcTicks));

        cut.WaitUntil(() =>
        {
            Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(2));
            Assert.That(cut.FindAll(".lt-data-timeline__kind")[0].TextContent, Is.EqualTo("Live set"));
        });

        Switch(cut, "Follow new revisions").Click();

        cut.WaitUntil(() => Assert.That(Client.OpenFeeds, Is.EqualTo(0)));
    }

    [Test]
    public void With_only_a_prefix_the_tab_follows_every_change_under_it()
    {
        Client.WithTree("orders");
        var cut = RenderAt("data/orders?tab=history&prefix=order%2F");
        cut.WaitUntil(() =>
        {
            Assert.That(Client.OpenFeeds, Is.EqualTo(1));
            Assert.That(cut.Find(".lt-data-section-title").TextContent, Is.EqualTo("Changes under order/"));
        });

        Client.Feeds[^1].Writer.TryWrite(FakeStateClient.Change("orders", "order/9", StateChangeKind.Delete));

        cut.WaitUntil(() =>
        {
            var change = cut.Find(".lt-data-timeline__rev");
            Assert.That(change.TextContent, Does.Contain("Deleted").And.Contain("order/9"));
            Assert.That(change.QuerySelector("a")!.GetAttribute("href"), Is.EqualTo("data/orders?tab=history&prefix=order%2F&key=order%2F9"));
            Assert.That(change.QuerySelector("a")!.ClassList, Does.Contain("lt-data-key"), "a live change's key link is a 24px target (WCAG 2.5.8)");
        });
    }

    [Test]
    public void With_neither_key_nor_prefix_the_tab_asks_for_a_key()
    {
        Client.WithTree("orders");
        var cut = RenderAt("data/orders?tab=history");
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-empty h2").TextContent, Is.EqualTo("Choose a key")));

        Control(cut, "Key").Input("order/1");
        cut.Find(".lt-empty form").Submit();

        cut.WaitUntil(() => Assert.That(CurrentRelative, Is.EqualTo("/data/orders?tab=history&key=order%2F1")));
    }

    [Test]
    public void The_key_picker_offers_the_trees_keys_by_prefix_and_accepts_a_key_that_no_longer_exists()
    {
        Client.WithTree("orders", keys: 30, prefix: "order/");
        var cut = RenderAt("data/orders?tab=history");
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-empty h2").TextContent, Is.EqualTo("Choose a key")));

        var offered = Orleans.Lattice.Explorer.Tests.UI.Suggestions.SuggestionFields.Offers(cut, "Key", "order/002");

        Assert.That(offered, Is.EqualTo(Enumerable.Range(20, 8).Select(i => $"order/{i:D4}")), "a bounded prefix scan, in key order");

        Control(cut, "Key").Input("order/deleted");
        cut.Find(".lt-empty form").Submit();
        cut.WaitUntil(() => Assert.That(CurrentRelative, Is.EqualTo("/data/orders?tab=history&key=order%2Fdeleted")));
    }
    [Test]
    public void An_expired_live_tail_offers_a_restart_and_a_history_failure_offers_a_retry()
    {
        SeedHistory("orders", "k", "\"a\"");
        var cut = RenderAt("data/orders?tab=history&key=k");
        cut.WaitUntil(() => Assert.That(Client.OpenFeeds, Is.EqualTo(1)));

        Client.Feeds[^1].Writer.TryComplete(new LatticeStateCursorExpiredException());
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-data-note[role=status]").TextContent, Does.Contain("moved past this position")));
        Button(cut, "Restart live updates").Click();
        cut.WaitUntil(() => Assert.That(Client.OpenFeeds, Is.EqualTo(1)));

        Client.Fault = call => call == nameof(ILatticeStateClient.GetEntryHistoryAsync) ? new RpcException(new Status(StatusCode.Internal, "x")) : null;
        Navigation.NavigateTo("data/orders?tab=history&key=other");
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-empty h3").TextContent, Is.EqualTo("The history did not load")));
    }

    [Test]
    public void A_key_with_no_history_says_so()
    {
        Client.WithTree("orders");
        var cut = RenderAt("data/orders?tab=history&key=none");

        cut.WaitUntil(() => Assert.That(cut.Find(".lt-empty h3").TextContent, Is.EqualTo("No revisions")));
    }

    [Test]
    public void A_trimmed_history_with_no_earliest_revision_says_so_in_words_not_with_a_dash()
    {
        // #4178: a Truncated bound with no earliest retained revision read "history is available from -."
        SeedHistory("orders", "k", "\"a\"");
        Client.HistoryBounds[("orders", "k")] = (EntryHistoryBound.Truncated, default);

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));
        var notes = cut.FindAll(".lt-data-note").Select(note => note.TextContent).ToArray();
        Assert.Multiple(() =>
        {
            Assert.That(notes, Does.Contain(DataHistoryPanel.TrimmedWithNoEarliestText));
            Assert.That(notes, Has.None.Contains("available from"));
            Assert.That(notes, Has.None.Matches(@"(^|\s)-(\.|\s*$)"), "no placeholder dash in prose");
        });
    }

    [Test]
    public void A_tree_without_a_change_history_view_says_its_retention_does_not_keep_revisions()
    {
        // U4 (#5388): factory-orders held full-value retention and no change-history view, and
        // History said only "keeps no durable history" - nothing named what was missing.
        SeedHistory("orders", "k", "\"a\"");
        Client.HistoryBounds[("orders", "k")] = (EntryHistoryBound.WalWindowFallback, default);

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));
        var notes = cut.FindAll(".lt-data-note").Select(note => note.TextContent).ToArray();
        Assert.Multiple(() =>
        {
            Assert.That(notes, Does.Contain(DataHistoryPanel.WalWindowFallbackText));
            Assert.That(DataHistoryPanel.WalWindowFallbackText, Does.Contain("no change-history view").And.Contain("retention setting"));
        });
    }

    [Test]
    public void A_view_sourced_history_that_is_catching_up_says_so_and_can_be_read_again()
    {
        // #5740: a history read from a change-history view gave no sign the view can lag its source.
        SeedHistory("orders", "k", "\"a\"");
        Client.HistoryBounds[("orders", "k")] = (EntryHistoryBound.BoundedByAge, default);
        Client.HistoryCatchingUp.Add(("orders", "k"));

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));
        Assert.That(cut.FindAll(".lt-data-note").Select(note => note.TextContent), Does.Contain(DataHistoryPanel.ViewCatchingUpText));

        var reads = HistoryReads();
        Client.History[("orders", "k")].Add(Client.History[("orders", "k")][0] with { Hlc = new HybridLogicalClock { WallClockTicks = Start.AddMinutes(5).UtcTicks } });
        Client.HistoryCatchingUp.Clear();
        Button(cut, "Read again").Click();

        cut.WaitUntil(() =>
        {
            Assert.That(HistoryReads(), Is.GreaterThan(reads));
            Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(2));
            Assert.That(cut.FindAll(".lt-data-note").Select(note => note.TextContent), Has.None.EqualTo(DataHistoryPanel.ViewCatchingUpText));
        });
    }

    [Test]
    public void A_view_sourced_history_confirmed_caught_up_shows_no_catching_up_cue()
    {
        SeedHistory("orders", "k", "\"a\"");
        Client.HistoryBounds[("orders", "k")] = (EntryHistoryBound.BoundedByAge, default);

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));
        Assert.Multiple(() =>
        {
            Assert.That(cut.FindAll(".lt-data-note").Select(note => note.TextContent), Has.None.EqualTo(DataHistoryPanel.ViewCatchingUpText));
            Assert.That(cut.FindAll("button").Select(button => button.TextContent.Trim()), Has.None.EqualTo("Read again"));
        });
    }

    [Test]
    public void A_history_read_from_the_write_ahead_log_offers_no_view_re_read()
    {
        SeedHistory("orders", "k", "\"a\"");
        Client.HistoryBounds[("orders", "k")] = (EntryHistoryBound.WalWindowFallback, default);

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));
        Assert.Multiple(() =>
        {
            Assert.That(cut.FindAll(".lt-data-note").Select(note => note.TextContent), Has.None.EqualTo(DataHistoryPanel.ViewCatchingUpText));
            Assert.That(cut.FindAll("button").Select(button => button.TextContent.Trim()), Has.None.EqualTo("Read again"));
        });
    }

    private int HistoryReads()
    {
        lock (Client.Calls)
        {
            return Client.Calls.Count(call => call.StartsWith(nameof(FakeStateClient.GetEntryHistoryAsync) + ":first", StringComparison.Ordinal));
        }
    }

    [Test]
    public void A_trimmed_history_with_no_retained_revision_says_so_in_words_not_with_a_dash()
    {
        Client.WithTree("orders");
        Client.HistoryBounds[("orders", "gone")] = (EntryHistoryBound.Truncated, default);

        var cut = RenderAt("data/orders?tab=history&key=gone");

        cut.WaitUntil(() => Assert.That(cut.Find(".lt-empty h3").TextContent, Is.EqualTo("No revisions")));
        var notes = cut.FindAll(".lt-data-note").Select(note => note.TextContent).ToArray();
        Assert.Multiple(() =>
        {
            Assert.That(notes, Does.Contain(DataHistoryPanel.TrimmedWithNoEarliestText));
            Assert.That(notes, Has.None.Matches(@"(^|\s)-(\.|\s*$)"), "no placeholder dash in prose");
        });
    }

    [Test]
    public void A_trimmed_history_names_the_earliest_retained_revision()
    {
        SeedHistory("orders", "k", "\"a\"");
        Client.HistoryBounds[("orders", "k")] = (EntryHistoryBound.Truncated, new HybridLogicalClock { WallClockTicks = Start.UtcTicks });

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(
            cut.FindAll(".lt-data-note").Select(note => note.TextContent),
            Does.Contain("Older revisions were trimmed; history is available from 2026-09-28 14:00:00 UTC.")));
    }

    [Test]
    public void A_range_deletion_with_no_end_key_says_so_in_words_not_with_a_blank()
    {
        // Audit for #4178: "Every key up to  was deleted." when the marker carries no end key.
        Client.WithTree("orders");
        Client.History[("orders", "k")] =
        [
            new EntryRevisionRecord
            {
                SourceKey = "k",
                Hlc = new HybridLogicalClock { WallClockTicks = Start.UtcTicks },
                Kind = HistoryRowKind.RangeTombstone,
                EndKey = null,
            },
        ];

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.FindAll(".lt-data-timeline__rev"), Has.Count.EqualTo(1)));
        var note = cut.Find(".lt-data-timeline__rev .lt-data-note").TextContent;
        Assert.Multiple(() =>
        {
            Assert.That(note, Is.EqualTo(DataHistoryPanel.RangeDeletedWithNoEndText));
            Assert.That(note, Does.Not.Contain("up to"));
        });
    }

    [Test]
    public void A_range_deletion_names_its_end_key()
    {
        Client.WithTree("orders");
        Client.History[("orders", "k")] =
        [
            new EntryRevisionRecord
            {
                SourceKey = "k",
                Hlc = new HybridLogicalClock { WallClockTicks = Start.UtcTicks },
                Kind = HistoryRowKind.RangeTombstone,
                EndKey = "m",
            },
        ];

        var cut = RenderAt("data/orders?tab=history&key=k");

        cut.WaitUntil(() => Assert.That(cut.Find(".lt-data-timeline__rev .lt-data-note").TextContent, Is.EqualTo("Every key up to m was deleted.")));
    }

    private void SeedHistory(string tree, string key, params string[] values)
    {
        if (!Client.Entries.ContainsKey(tree))
        {
            Client.WithTree(tree);
        }

        Client.History[(tree, key)] =
        [
            .. values.Select((value, index) => new EntryRevisionRecord
            {
                SourceKey = key,
                Hlc = new HybridLogicalClock { WallClockTicks = Start.AddMinutes(index).UtcTicks },
                Kind = HistoryRowKind.Set,
                ValuePreview = Encoding.UTF8.GetBytes(value),
                ValueLength = value.Length,
                Retention = new RevisionRetention { Mode = HistoryRetentionMode.FullValue, ValueRetained = true },
            }),
        ];
    }
}
