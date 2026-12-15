using System.Collections.Immutable;
using Bunit;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Api.TreeAdmin;
using Orleans.Lattice.Explorer.UI.Areas.Cluster;
using Orleans.Lattice.Explorer.UI.Areas.Cluster.Pages;
using Orleans.Lattice.Explorer.UI.Design.Tokens;
using Orleans.Lattice.Explorer.Tests.UI.Navigation;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Cluster;

/// <summary>
/// A tree's tabs: lifecycle verbs behind typed confirmations and the TreeLifecycle
/// grant (purge stating it is not an app operation), alias behind admin
/// authority, configuration and retention changes that apply only what changed,
/// the shard join and its expensive deep read, and storage with WAL placement.
/// </summary>
[TestFixture]
[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public sealed class ClusterTreeTabsTests : ClusterTestContext
{
    private const string TreeId = "a/crm/orders";

    [Test]
    public void Delete_needs_the_trees_name_typed_then_soft_deletes_it()
    {
        Admin.GetTreeDeletionStatusAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeDeletionStatus { TreeId = TreeId });
        Admin.DeleteTreeAsync(TreeId, Arg.Any<CancellationToken>())
            .Returns(new TreeDeletionStatus { TreeId = TreeId, IsDeleted = true, CanRecover = true, RecoveryDeadlineUtc = new DateTimeOffset(2026, 10, 5, 0, 0, 0, TimeSpan.Zero) });
        var cut = RenderTab<ClusterTreeLifecycle>();

        Button(cut, "Delete tree...").Click();
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-confirm__consequence").TextContent, Does.Contain("Every read and write on it fails at once")));
        cut.Find(".lt-confirm input").Input("a/crm/Orders");
        Assert.That(cut.Find(".lt-confirm button[type=submit]").HasAttribute("disabled"), Is.True);
        ConfirmTyping(cut, TreeId);

        cut.WaitUntil(() =>
        {
            Assert.That(cut.Markup, Does.Contain("Deleted, recoverable").And.Contain("2026-10-05 00:00:00 UTC"));
            Assert.That(HasButton(cut, "Recover tree..."), Is.True);
            Assert.That(HasButton(cut, "Purge now..."), Is.True);
            Assert.That(Toasts, Does.Contain("Tree deleted. It can be recovered until its window closes."));
        });
    }

    [Test]
    public void Recover_and_purge_each_confirm_and_purge_states_its_grant_and_that_it_is_no_app_operation()
    {
        Admin.GetTreeDeletionStatusAsync(TreeId, Arg.Any<CancellationToken>())
            .Returns(new TreeDeletionStatus { TreeId = TreeId, IsDeleted = true, CanRecover = true });
        Admin.RecoverTreeAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeDeletionStatus { TreeId = TreeId });
        Admin.PurgeTreeAsync(TreeId, true, Arg.Any<CancellationToken>())
            .Returns(new TreeDeletionStatus { TreeId = TreeId, IsDeleted = true, PurgeComplete = true });
        var cut = RenderTab<ClusterTreeLifecycle>();

        Button(cut, "Purge now...").Click();
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-confirm__consequence").TextContent,
            Does.Contain("cannot be undone").And.Contain("Purge requires the TreeLifecycle grant and is not an app operation")));
        ConfirmTyping(cut, TreeId);
        cut.WaitUntil(() => Assert.That(cut.Markup, Does.Contain("Purged")));
        Admin.Received(1).PurgeTreeAsync(TreeId, true, Arg.Any<CancellationToken>());

        var recover = RenderTab<ClusterTreeLifecycle>();
        Admin.GetTreeDeletionStatusAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeDeletionStatus { TreeId = TreeId, IsDeleted = true, CanRecover = true });
        Button(recover, "Recover tree...").Click();
        ConfirmTyping(recover, TreeId);
        recover.WaitUntil(() => Assert.That(Toasts, Does.Contain("Tree recovered.")));
    }

    [Test]
    public async Task An_accepted_recovery_still_running_is_followed_until_the_tree_serves_again()
    {
        var deleted = new TreeDeletionStatus { TreeId = TreeId, IsDeleted = true, CanRecover = true };
        Admin.GetTreeDeletionStatusAsync(TreeId, Arg.Any<CancellationToken>()).Returns(deleted);
        Admin.RecoverTreeAsync(TreeId, Arg.Any<CancellationToken>()).Returns(deleted with { RecoverInProgress = true });
        var cut = RenderTab<ClusterTreeLifecycle>();

        Button(cut, "Recover tree...").Click();
        ConfirmTyping(cut, TreeId);
        cut.WaitUntil(() =>
        {
            Assert.That(cut.Markup, Does.Contain("Recovering").And.Not.Contain("Deleted, recoverable"));
            Assert.That(Toasts, Does.Contain("Recovery accepted. It is still running; this page follows it."));
            Assert.That(Toasts, Does.Not.Contain("Tree recovered."));
            Assert.That(HasButton(cut, "Recover tree..."), Is.False);
            Assert.That(HasButton(cut, "Purge now..."), Is.False);
            Assert.That(Time.ArmedTimers, Is.EqualTo(1));
        });

        Admin.GetTreeDeletionStatusAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeDeletionStatus { TreeId = TreeId });
        await cut.InvokeAsync(() => Time.Advance(ClusterStatusPoller.Interval));

        cut.WaitUntil(() =>
        {
            Assert.That(cut.Markup, Does.Contain("Live").And.Not.Contain("Recovering"));
            Assert.That(Toasts, Does.Contain("Tree recovered."));
            Assert.That(Time.ArmedTimers, Is.Zero);
        });
    }

    [Test]
    public void Lifecycle_verbs_are_hidden_without_the_grant_and_a_failure_is_a_toast()
    {
        Admin.GetTreeDeletionStatusAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeDeletionStatus { TreeId = TreeId });
        var hidden = RenderTab<ClusterTreeLifecycle>(Grants.Read | Grants.Admin);
        Assert.That(HasButton(hidden, "Delete tree..."), Is.False);

        Admin.DeleteTreeAsync(TreeId, Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException("The tree is the source of a view."));
        var cut = RenderTab<ClusterTreeLifecycle>();
        Button(cut, "Delete tree...").Click();
        ConfirmTyping(cut, TreeId);

        cut.WaitUntil(() => Assert.That(Toasts, Does.Contain("The tree is the source of a view.")));
    }

    [Test]
    public void Alias_needs_admin_a_target_and_the_trees_name_typed()
    {
        Admin.GetTreeDeletionStatusAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeDeletionStatus { TreeId = TreeId });
        Admin.SetTreeAliasAsync(TreeId, "a/crm/orders-v2", Arg.Any<CancellationToken>())
            .Returns(new TreeAliasResolution { TreeId = TreeId, PhysicalTreeId = "a/crm/orders-v2", IsAliased = true });
        UseTrees(Tree(TreeId), Tree("a/crm/orders-v2"));
        Assert.That(HasButton(RenderTab<ClusterTreeLifecycle>(Grants.Read | Grants.Lifecycle), "Set alias..."), Is.False);
        var cut = RenderTab<ClusterTreeLifecycle>();

        cut.Find("form[aria-label='Set alias']").Submit();
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-field__error").TextContent, Does.Contain("Name the tree this name should reach.")));
        cut.Find("form[aria-label='Set alias'] input").Input(TreeId);
        cut.Find("form[aria-label='Set alias']").Submit();
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-field__error").TextContent, Does.Contain("A tree cannot alias itself.")));

        cut.Find("form[aria-label='Set alias'] input").Input("a/crm/orders-v2");
        cut.Find("form[aria-label='Set alias']").Submit();
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-confirm__consequence").TextContent, Does.Contain("a/crm/orders-v2")));
        ConfirmTyping(cut, TreeId);

        cut.WaitUntil(() => Assert.That(Toasts, Does.Contain("Alias set.")));
    }

    [Test]
    public void Add_name_aliases_a_free_name_to_this_tree_after_its_name_is_typed()
    {
        Admin.GetTreeDeletionStatusAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeDeletionStatus { TreeId = TreeId });
        Admin.CheckTreeExistsAsync("orders", Arg.Any<CancellationToken>()).Returns(new TreeExistenceResult { TreeId = "orders" });
        Admin.CheckTreeExistsAsync("a/crm/orders-v2", Arg.Any<CancellationToken>()).Returns(new TreeExistenceResult { TreeId = "a/crm/orders-v2", Exists = true });
        Admin.SetTreeAliasAsync("orders", TreeId, Arg.Any<CancellationToken>())
            .Returns(new TreeAliasResolution { TreeId = "orders", PhysicalTreeId = TreeId, IsAliased = true });
        Assert.That(HasButton(RenderTab<ClusterTreeLifecycle>(Grants.Read | Grants.Lifecycle), "Add name..."), Is.False);
        var cut = RenderTab<ClusterTreeLifecycle>();

        cut.Find("form[aria-label='Add a name']").Submit();
        cut.WaitUntil(() => Assert.That(cut.Find("form[aria-label='Add a name'] .lt-field__error").TextContent, Does.Contain("Name the alias.")));
        cut.Find("form[aria-label='Add a name'] input").Input(TreeId);
        cut.Find("form[aria-label='Add a name']").Submit();
        cut.WaitUntil(() => Assert.That(cut.Find("form[aria-label='Add a name'] .lt-field__error").TextContent, Does.Contain("A tree cannot alias itself.")));
        cut.Find("form[aria-label='Add a name'] input").Input("a/crm/orders-v2");
        cut.Find("form[aria-label='Add a name']").Submit();
        cut.WaitUntil(() => Assert.That(cut.Find("form[aria-label='Add a name'] .lt-field__error").TextContent, Does.Contain("A tree named a/crm/orders-v2 already exists.")));

        cut.Find("form[aria-label='Add a name'] input").Input("orders");
        cut.Find("form[aria-label='Add a name']").Submit();
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-confirm__consequence").TextContent, Does.Contain("orders").And.Contain(TreeId)));
        ConfirmTyping(cut, "orders");

        cut.WaitUntil(() => Assert.That(Toasts, Does.Contain($"orders now reaches {TreeId}.")));
        Admin.Received(1).SetTreeAliasAsync("orders", TreeId, Arg.Any<CancellationToken>());
        Admin.DidNotReceive().SetTreeAliasAsync(TreeId, Arg.Any<string>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public void Configuration_saves_only_what_changed()
    {
        Admin.GetTreeConfigAsync(TreeId, Arg.Any<CancellationToken>())
            .Returns(new TreeConfigurationReport { TreeId = TreeId, Exists = true, ShardCount = 4, PublishEvents = true, WalMaxRetainedBytes = 1024 });
        Admin.GetHistoryRetentionAsync(TreeId, Arg.Any<CancellationToken>())
            .Returns(new TreeHistoryRetention { TreeId = TreeId, Mode = TreeHistoryRetentionMode.MetadataOnly });
        Admin.SetTreeConfigAsync(TreeId, Arg.Any<TreeConfigurationUpdate>(), Arg.Any<CancellationToken>())
            .Returns(new TreeConfigurationReport { TreeId = TreeId, Exists = true, PublishEvents = false, WalMaxRetainedBytes = 1024 });
        var cut = RenderTab<ClusterTreeConfiguration>();
        cut.WaitUntil(() => Assert.That(cut.Markup, Does.Contain("1.0 KiB")));

        cut.Find("form[aria-label='Change configuration']").Submit();
        cut.WaitUntil(() => Assert.That(Toasts, Does.Contain("Nothing to change.")));

        cut.Find("form[aria-label='Change configuration'] select").Change("off");
        cut.Find("form[aria-label='Change configuration']").Submit();

        cut.WaitUntil(() => Assert.That(Toasts, Does.Contain("Configuration saved.")));
        Admin.Received(1).SetTreeConfigAsync(TreeId, Arg.Is<TreeConfigurationUpdate>(update =>
            update.ApplyPublishEvents && update.PublishEvents == false
            && !update.ApplyMaintainProjectionDigest && !update.ApplyWalMaxRetainedBytes), Arg.Any<CancellationToken>());
    }

    [Test]
    public void A_bad_wal_ceiling_is_refused_before_any_call()
    {
        Admin.GetTreeConfigAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeConfigurationReport { TreeId = TreeId, Exists = true });
        var cut = RenderTab<ClusterTreeConfiguration>();
        cut.WaitUntil(() => Assert.That(cut.FindAll("form"), Has.Count.EqualTo(2)));

        cut.Find("form[aria-label='Change configuration'] input").Input("-3");
        cut.Find("form[aria-label='Change configuration']").Submit();

        cut.WaitUntil(() => Assert.That(cut.Find(".lt-field__error").TextContent, Does.Contain("greater than zero")));
        Admin.DidNotReceive().SetTreeConfigAsync(Arg.Any<string>(), Arg.Any<TreeConfigurationUpdate>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public void History_retention_saves_its_mode_and_window()
    {
        Admin.GetTreeConfigAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeConfigurationReport { TreeId = TreeId, Exists = true });
        Admin.GetHistoryRetentionAsync(TreeId, Arg.Any<CancellationToken>())
            .Returns(new TreeHistoryRetention { TreeId = TreeId, Mode = TreeHistoryRetentionMode.Hybrid, Window = TimeSpan.FromDays(7) });
        Admin.SetHistoryRetentionAsync(TreeId, Arg.Any<TreeHistoryRetentionMode?>(), Arg.Any<TimeSpan?>(), Arg.Any<CancellationToken>())
            .Returns(new TreeHistoryRetention { TreeId = TreeId, Mode = TreeHistoryRetentionMode.FullValue, Window = TimeSpan.FromHours(1) });
        var cut = RenderTab<ClusterTreeConfiguration>();
        cut.WaitUntil(() => Assert.That(cut.Markup, Does.Contain("7 days").And.Contain("Hybrid")));

        var form = cut.Find("form[aria-label='Change history retention']");
        form.QuerySelector("select")!.Change("FullValue");
        // #4148: the window is a duration in days, hours, minutes and seconds, not a count of seconds typed as text.
        // #4254: the re-render after Change is async, so wait for the duration boxes rather than finding them immediately.
        cut.WaitUntil(() => Assert.That(cut.FindAll("form[aria-label='Change history retention'] .lt-duration__input"), Has.Count.EqualTo(4)));
        var boxes = cut.FindAll("form[aria-label='Change history retention'] .lt-duration__input");
        Assert.That(boxes.Select(box => box.GetAttribute("aria-label")), Is.EqualTo(new[] { "Window, days", "Window, hours", "Window, minutes", "Window, seconds" }));
        Assert.That(boxes.Select(box => box.GetAttribute("value")), Is.EqualTo(new[] { "7", "0", "0", "0" }), "the stored window, in its units");
        boxes[0].Input("0");
        cut.FindAll("form[aria-label='Change history retention'] .lt-duration__input")[1].Input("1");
        cut.Find("form[aria-label='Change history retention']").Submit();

        cut.WaitUntil(() => Assert.That(cut.Markup, Does.Contain("1 hour")));
        Admin.Received(1).SetHistoryRetentionAsync(TreeId, TreeHistoryRetentionMode.FullValue, TimeSpan.FromHours(1), Arg.Any<CancellationToken>());
    }

    [Test]
    public void Configuration_is_read_only_without_admin_and_hidden_without_read()
    {
        Admin.GetTreeConfigAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeConfigurationReport { TreeId = TreeId, Exists = true });
        var readOnly = RenderTab<ClusterTreeConfiguration>(Grants.Read);
        var none = RenderTab<ClusterTreeConfiguration>(Grants.Lifecycle);

        readOnly.WaitUntil(() => Assert.That(readOnly.Markup, Does.Contain("Library default")));
        Assert.Multiple(() =>
        {
            Assert.That(readOnly.FindAll("form"), Is.Empty);
            Assert.That(none.Markup, Does.Contain("cannot read this tree's configuration"));
        });
    }

    [Test]
    public void Shards_join_the_map_diagnostics_and_hotness_and_counting_tombstones_asks_first()
    {
        Admin.InspectShardMapAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new ShardMapInspection
        {
            TreeId = TreeId, PhysicalTreeId = "hidden-physical", PhysicalShardCount = 2, VirtualShardCount = 4, MapVersion = 3,
            PhysicalShardIndices = [0, 1], SlotCounts = [2, 2],
        });
        Admin.GetShardMapAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeShardMapView { TreeId = TreeId, HasCustomMap = true, MapVersion = 3 });
        Admin.GetDiagnosticsAsync(TreeId, Arg.Any<bool>(), Arg.Any<CancellationToken>()).Returns(call => new TreeAdminDiagnosticReport
        {
            TreeId = TreeId, Deep = call.ArgAt<bool>(1),
            Shards = [new ShardDiagnosticSnapshot { ShardIndex = 0, Depth = 3, LiveKeys = 1200, Tombstones = 7 }, new ShardDiagnosticSnapshot { ShardIndex = 1, SplitInProgress = true }],
        });
        Admin.GetShardHotnessAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeHotnessReport
        {
            TreeId = TreeId, Shards = [new ShardHotnessSnapshot { ShardIndex = 0, Reads = 10, Writes = 4, OpsPerSecond = 2.5 }],
        });
        var cut = RenderTab<ClusterTreeShards>();

        cut.WaitUntil(() => Assert.That(cut.FindAll("tbody tr"), Has.Count.EqualTo(2)));
        var first = cut.FindAll("tbody tr")[0].QuerySelectorAll("th, td").Select(cell => cell.TextContent.Trim()).ToArray();
        Assert.Multiple(() =>
        {
            Assert.That(first, Is.EqualTo(new[] { "0", "2", "3", "1,200", "-", "10", "4", "2.5", "Steady" }), "tombstones are counted only by a deep read");
            Assert.That(cut.FindAll("tbody tr")[1].TextContent, Does.Contain("Splitting"));
            Assert.That(cut.Markup, Does.Contain("Custom, version 3"));
            Assert.That(cut.Markup, Does.Not.Contain("hidden-physical"));
        });

        Button(cut, "Count tombstones...").Click();
        ConfirmTyping(cut, TreeId);

        cut.WaitUntil(() => Assert.That(cut.FindAll("tbody tr")[0].TextContent, Does.Contain("7")));
        Admin.Received(1).GetDiagnosticsAsync(TreeId, true, Arg.Any<CancellationToken>());
    }

    [Test]
    public void Shards_read_as_compact_rows_and_report_partial_failures()
    {
        Admin.InspectShardMapAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new ShardMapInspection { TreeId = TreeId, PhysicalTreeId = "p", PhysicalShardIndices = [0] });
        Admin.GetDiagnosticsAsync(TreeId, false, Arg.Any<CancellationToken>()).ThrowsAsync(new TimeoutException());
        Admin.GetShardHotnessAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeHotnessReport { TreeId = TreeId });
        var cut = RenderTab<ClusterTreeShards>(breakpoint: LtBreakpoint.Compact);

        cut.WaitUntil(() =>
        {
            Assert.That(cut.Find(".lt-table-list__row .lt-compact-row__primary").TextContent, Is.EqualTo("shard 0"));
            Assert.That(cut.Find(".lt-cluster-error").TextContent, Is.EqualTo("Diagnostics: The cluster did not answer in time."));
        });
    }

    [Test]
    public void Shards_are_enumerated_from_the_shard_map_so_a_retired_shard_is_not_listed()
    {
        // Shard 1 was folded into shard 0 by a shrink. Its shard root survives as
        // a routing tombstone, and a cached diagnostics or hotness read can still
        // name it, but the live map routes no slot to it.
        Admin.InspectShardMapAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new ShardMapInspection
        {
            TreeId = TreeId, PhysicalTreeId = "p", PhysicalShardCount = 2, VirtualShardCount = 6, MapVersion = 9,
            PhysicalShardIndices = [0, 2, 5], SlotCounts = [3, 2, 1],
        });
        Admin.GetShardMapAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeShardMapView { TreeId = TreeId, HasCustomMap = true, MapVersion = 9 });
        Admin.GetDiagnosticsAsync(TreeId, Arg.Any<bool>(), Arg.Any<CancellationToken>()).Returns(new TreeAdminDiagnosticReport
        {
            TreeId = TreeId,
            Shards = [new ShardDiagnosticSnapshot { ShardIndex = 0, LiveKeys = 10 }, new ShardDiagnosticSnapshot { ShardIndex = 1, LiveKeys = 0 }, new ShardDiagnosticSnapshot { ShardIndex = 2, LiveKeys = 5 }],
        });
        Admin.GetShardHotnessAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeHotnessReport
        {
            TreeId = TreeId, Shards = [new ShardHotnessSnapshot { ShardIndex = 1, OpsPerSecond = 1 }, new ShardHotnessSnapshot { ShardIndex = 7, OpsPerSecond = 1 }],
        });

        var cut = RenderTab<ClusterTreeShards>();

        cut.WaitUntil(() => Assert.That(
            cut.FindAll("tbody tr").Select(row => row.QuerySelector("th")!.TextContent.Trim()),
            Is.EqualTo(new[] { "0", "2", "5" }),
            "one row per physical shard the map routes to, never a retired index"));
        Assert.That(cut.FindAll("tbody tr")[0].QuerySelectorAll("td")[0].TextContent.Trim(), Is.EqualTo("3"), "shard 0 now owns the folded slots");
    }

    [Test]
    public void Each_shard_shows_the_virtual_slots_it_owns_not_one_per_distinct_index()
    {
        // Issue #4146: the inspection lists each physical shard once, so counting
        // its indices gave every shard one slot. The counts come from the map.
        Admin.InspectShardMapAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new ShardMapInspection
        {
            TreeId = TreeId, PhysicalTreeId = "p", PhysicalShardCount = 32, VirtualShardCount = 4096, MapVersion = 33,
            PhysicalShardIndices = [.. Enumerable.Range(0, 32)], SlotCounts = [.. Enumerable.Repeat(128, 32)],
        });
        Admin.GetShardMapAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeShardMapView { TreeId = TreeId, HasCustomMap = true, MapVersion = 33 });
        Admin.GetDiagnosticsAsync(TreeId, Arg.Any<bool>(), Arg.Any<CancellationToken>()).Returns(new TreeAdminDiagnosticReport { TreeId = TreeId });
        Admin.GetShardHotnessAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeHotnessReport { TreeId = TreeId });

        var cut = RenderTab<ClusterTreeShards>();

        cut.WaitUntil(() => Assert.That(cut.FindAll("tbody tr"), Has.Count.EqualTo(32)));
        Assert.That(cut.FindAll("tbody tr").Select(row => row.QuerySelectorAll("td")[0].TextContent.Trim()), Has.All.EqualTo("128"));
    }

    [Test]
    public void A_cluster_that_does_not_count_slots_leaves_the_figure_unknown_rather_than_one()
    {
        Admin.InspectShardMapAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new ShardMapInspection
        {
            TreeId = TreeId, PhysicalTreeId = "p", PhysicalShardCount = 2, VirtualShardCount = 4096, PhysicalShardIndices = [0, 1],
        });
        Admin.GetDiagnosticsAsync(TreeId, Arg.Any<bool>(), Arg.Any<CancellationToken>()).Returns(new TreeAdminDiagnosticReport { TreeId = TreeId });
        Admin.GetShardHotnessAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeHotnessReport { TreeId = TreeId });

        var cut = RenderTab<ClusterTreeShards>();

        cut.WaitUntil(() => Assert.That(cut.FindAll("tbody tr"), Has.Count.EqualTo(2)));
        Assert.That(cut.FindAll("tbody tr").Select(row => row.QuerySelectorAll("td")[0].TextContent.Trim()), Has.All.EqualTo("-"));
    }

    [Test]
    public void Without_the_shard_map_the_shards_come_from_the_clusters_own_reports()
    {
        Admin.InspectShardMapAsync(TreeId, Arg.Any<CancellationToken>()).ThrowsAsync(new TimeoutException());
        Admin.GetDiagnosticsAsync(TreeId, Arg.Any<bool>(), Arg.Any<CancellationToken>()).Returns(new TreeAdminDiagnosticReport
        {
            TreeId = TreeId, Shards = [new ShardDiagnosticSnapshot { ShardIndex = 0 }, new ShardDiagnosticSnapshot { ShardIndex = 3 }],
        });
        Admin.GetShardHotnessAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeHotnessReport { TreeId = TreeId });

        var cut = RenderTab<ClusterTreeShards>();

        cut.WaitUntil(() => Assert.That(cut.FindAll("tbody tr").Select(row => row.QuerySelector("th")!.TextContent.Trim()), Is.EqualTo(new[] { "0", "3" })));
    }

    [Test]
    public void Storage_shows_bytes_by_surface_and_each_wal_partitions_provider()
    {
        Admin.GetTreeStatsAsync(TreeId, Arg.Any<CancellationToken>())
            .Returns(new TreeStatsReport { TreeId = TreeId, LeafStateBytes = 2048, WalRetainedBytes = 512, TotalBytes = 2560, PartialStorage = true });
        Admin.GetWalPlacementAsync(TreeId, Arg.Any<CancellationToken>()).Returns(new TreeWalPlacement
        {
            TreeId = TreeId, Version = 4, DefaultProviderKey = "blob-a",
            Partitions = [new TreeWalPartitionPlacement { Partition = 0, ProviderKey = "blob-a", ResolvableOnThisSilo = true }, new TreeWalPartitionPlacement { Partition = 1, ProviderKey = "blob-b" }],
        });
        var cut = RenderTab<ClusterTreeStorage>();

        cut.WaitUntil(() =>
        {
            Assert.That(cut.Markup, Does.Contain("2.0 KiB").And.Contain("partial"));
            Assert.That(cut.FindAll("tbody tr").Select(row => row.TextContent), Has.Some.Contains("blob-b").And.Some.Contains("Does not resolve"));
            Assert.That(cut.Find("a.lt-cluster-link").GetAttribute("href"), Is.EqualTo("cluster/wal?tree=a%2Fcrm%2Forders"));
        });
    }

    [Test]
    public void Tabs_that_need_read_say_so_without_it()
    {
        Assert.Multiple(() =>
        {
            Assert.That(RenderTab<ClusterTreeShards>(Grants.Admin).Markup, Does.Contain("cannot read this tree's shards"));
            Assert.That(RenderTab<ClusterTreeStorage>(Grants.Admin).Markup, Does.Contain("cannot read this tree's storage"));
            Assert.That(RenderTab<ClusterTreeSummary>(Grants.Admin).Markup, Does.Contain("cannot read this tree's diagnostics"));
        });
    }

    [Test]
    public void Wal_partitions_render_nothing_for_an_empty_placement()
    {
        var cut = Render<ClusterWalPartitions>(parameters => parameters.Add(table => table.Partitions, default(ImmutableArray<TreeWalPartitionPlacement>)));

        Assert.That(cut.Find(".lt-empty h3").TextContent, Is.EqualTo("No partitions reported"));
    }

    private IRenderedComponent<TTab> RenderTab<TTab>(Grants grants = Grants.All, LtBreakpoint? breakpoint = null)
        where TTab : Microsoft.AspNetCore.Components.IComponent
    {
        var capabilities = new LatticeTreeAdminCapabilities
        {
            TreeId = TreeId,
            Schema = new LatticeSchemaCapabilities { TreeId = TreeId },
            CanViewDiagnostics = grants.HasFlag(Grants.Read),
            CanAdministerTree = grants.HasFlag(Grants.Admin),
            CanManageTreeLifecycle = grants.HasFlag(Grants.Lifecycle),
            CanBulkLoad = grants.HasFlag(Grants.BulkLoad),
        };

        void Tab(Microsoft.AspNetCore.Components.Rendering.RenderTreeBuilder builder)
        {
            builder.OpenComponent<TTab>(0);
            builder.AddComponentParameter(1, "TreeId", TreeId);
            builder.AddComponentParameter(2, "Capabilities", capabilities);
            builder.CloseComponent();
        }

        var host = Render(builder =>
        {
            builder.OpenComponent<Microsoft.AspNetCore.Components.CascadingValue<LtBreakpoint?>>(0);
            builder.AddComponentParameter(1, "Name", Orleans.Lattice.Explorer.UI.Design.Components.LtBreakpointCascade.Name);
            builder.AddComponentParameter(2, "Value", breakpoint);
            builder.AddComponentParameter(3, "ChildContent", (Microsoft.AspNetCore.Components.RenderFragment)Tab);
            builder.CloseComponent();
        });

        return host.FindComponent<TTab>();
    }
}