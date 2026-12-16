using System.Text;
using System.Text.RegularExpressions;
using Orleans.Lattice.Testing.Hygiene;

namespace Orleans.Lattice.Tests.Hygiene;

/// <summary>
/// The integration-branch trigger gate: no workflow runs on a push to an epic
/// or bucket branch, and no step reachable on a push lane may read
/// pull-request context without saying so.
/// <para>
/// <b>Why there is no integration-branch push lane (#6848).</b> An earlier
/// revision required every workflow that gates pull requests INTO an
/// integration branch to run ON it as well, so that a collision between two
/// members was attributed to the merge that introduced it. In practice the
/// epic coordinator cancelled every such run on every member merge, because
/// CI is contended and the run blocked nothing. A lane that is always
/// cancelled reports nothing, while still costing a runner per member merge
/// and a member-push classifier in every workflow (the push glob
/// <c>*/epic/**</c> matches member branches too). The integration branch is
/// therefore gated by its member pull requests and by its own pull request
/// into <c>main</c>, which is the cross-item gate.
/// </para>
/// <para>
/// <b>What still pushes.</b> <c>ci.yml</c> keeps its <c>push</c> trigger on
/// <c>release/**</c>, because Publish requires a successful
/// <c>build-and-test</c> run for the exact tag SHA. Steps on that lane must
/// still guard any read of pull-request context, which is empty on a push.
/// </para>
/// <para>
/// <b>Why the population is derived and not listed.</b> The tests below
/// quantify over sets read out of the workflow files themselves, so a
/// workflow added later is in the population the moment it exists, with no
/// edit here.
/// </para>
/// </summary>
[TestFixture]
public sealed class CiIntegrationBranchTriggerTests
{
    /// <summary>
    /// The branch pattern that denotes an epic or bucket integration branch.
    /// Mirrors <c>.github/copilot-instructions.md</c>, which is the single
    /// source of truth for the shape.
    /// </summary>
    private const string IntegrationBranchPattern = "*/epic/**";

    /// <summary>
    /// Expressions that are only populated on a <c>pull_request</c> event. On a
    /// push every one of them evaluates to the EMPTY STRING rather than
    /// failing, which is what makes an unguarded read dangerous: it does not
    /// error, it silently compares or diffs against nothing.
    /// </summary>
    private static readonly string[] PullRequestOnlyContext =
    [
        "github.event.pull_request",
        "github.head_ref",
    ];

    private const string EventGuard = "github.event_name == 'pull_request'";

    /// <summary>
    /// Non-vacuity floor for the pull-request-context scan. <c>ci.yml</c> reads
    /// that context in the branch-name guard, the inert-closing-keyword guard,
    /// and four change-detection steps, plus the two change-detection steps in
    /// the <c>extras</c> job, so the true count is comfortably above this. The
    /// floor exists so that a scan which silently stopped matching - a changed
    /// step indentation, a renamed key - reddens instead of reporting a clean
    /// zero. A gate that finds nothing to check must never pass.
    /// </summary>
    private const int MinimumPullRequestContextReaders = 6;

    /// <summary>
    /// Anti-vacuity floor for the workflow enumeration. The repository has eight
    /// workflow files at the time of writing; the floor sits below that so
    /// deleting one does not red the gate, but far enough above zero that a
    /// broken directory walk cannot pass as a clean scan.
    /// </summary>
    private const int MinimumWorkflowCount = 5;

    [Test]
    public void No_workflow_runs_on_a_push_to_an_integration_branch()
    {
        var declaring = new List<string>();
        var pushing = new List<string>();
        var classifying = new List<string>();

        foreach (var workflow in Workflows())
        {
            var text = File.ReadAllText(workflow.Path);
            var on = OnBlock(text);

            if (BranchesOf(on, "pull_request").Contains(IntegrationBranchPattern))
            {
                declaring.Add(workflow.Name);
            }

            if (BranchesOf(on, "push").Contains(IntegrationBranchPattern))
            {
                pushing.Add(workflow.Name);
            }

            if (Regex.IsMatch(text, @"\bpush_is_member\b|^\s*id: pushref\b", RegexOptions.Multiline))
            {
                classifying.Add(workflow.Name);
            }
        }

        // Anti-vacuity: the integration pull-request gate must still be visible
        // to the scan, or a broken trigger parse would also read as "no push".
        Assert.That(
            declaring,
            Does.Contain("ci.yml"),
            "ci.yml no longer declares '" + IntegrationBranchPattern
                + "' under pull_request (or the scan stopped matching); member pull requests must still run CI");

        Assert.That(
            pushing,
            Is.Empty,
            "these workflows run on a push to '" + IntegrationBranchPattern + "', a lane removed by #6848 because "
                + "it was cancelled on every member merge: " + string.Join(", ", pushing));

        Assert.That(
            classifying,
            Is.Empty,
            "these workflows still carry the member-push classifier (pushref / push_is_member), which exists only "
                + "for the removed integration-branch push lane: " + string.Join(", ", classifying));
    }

    [Test]
    public void Ci_runs_full_validation_on_release_line_pushes_before_tags_are_cut()
    {
        var ciPath = Path.Combine(HygieneRepository.FindRepoRoot(), ".github", "workflows", "ci.yml");
        var branches = BranchesOf(OnBlock(File.ReadAllText(ciPath)), "push");

        Assert.That(
            branches,
            Does.Contain("release/**"),
            "Publish requires a successful build-and-test run for the exact tag SHA, so every release-line commit must run CI");
    }

    [Test]
    public void No_push_reachable_step_reads_pull_request_context_without_an_event_guard()
    {
        var guarded = new List<string>();
        var unguarded = new List<string>();

        foreach (var workflow in Workflows())
        {
            var text = File.ReadAllText(workflow.Path);
            if (BranchesOf(OnBlock(text), "push").Count == 0)
            {
                continue;
            }

            foreach (var (jobId, jobBlock) in Jobs(text))
            {
                var jobGuarded = Condition(jobBlock, indent: 4).Contains(EventGuard, StringComparison.Ordinal);

                foreach (var (stepName, stepBlock) in Steps(jobBlock))
                {
                    if (!ReadsPullRequestContext(stepBlock))
                    {
                        continue;
                    }

                    var site = workflow.Name + " :: " + jobId + " :: " + stepName;

                    if (jobGuarded || Condition(stepBlock, indent: 8).Contains(EventGuard, StringComparison.Ordinal))
                    {
                        guarded.Add(site);
                    }
                    else
                    {
                        unguarded.Add(site);
                    }
                }
            }
        }

        // Anti-vacuity. The failure mode this floor catches is the one that
        // matters most here: a scan that no longer recognises a step at all
        // reports zero unguarded readers, which is indistinguishable from a
        // clean result. Requiring that the scan SEE readers before believing it
        // found no bad ones is the difference between a detector and decoration.
        Assert.That(
            guarded.Count + unguarded.Count,
            Is.GreaterThanOrEqualTo(MinimumPullRequestContextReaders),
            "the pull-request-context scan found only " + (guarded.Count + unguarded.Count)
                + " reader(s) across the push-triggered workflows, below the floor of "
                + MinimumPullRequestContextReaders
                + "; the scan is not matching and a clean result here would mean nothing");

        Assert.That(
            guarded,
            Is.Not.Empty,
            "no guarded reader was found, so the scan has never demonstrated that it can tell a guarded step "
                + "from an unguarded one");

        Assert.That(
            unguarded,
            Is.Empty,
            "these steps are reachable on a branch push lane and read pull-request context, which is "
                + "EMPTY on a push - so they do not fail, they silently compare or diff against nothing: "
                + string.Join("; ", unguarded)
                + ". Condition the step (or its job) on \"" + EventGuard + "\".");
    }

    /// <summary>
    /// No workflow mapping may declare the same key twice. GitHub Actions
    /// rejects a duplicate key by failing the whole workflow at STARTUP, with no
    /// jobs and only the generic message "This run likely failed because of a
    /// workflow file issue".
    /// <para>
    /// <b>Why a gate rather than local validation.</b> This class of defect was
    /// introduced, and shipped, while a local PyYAML parse of the same file
    /// reported it valid: PyYAML resolves a duplicate key by keeping the LAST
    /// occurrence and raising nothing, so parsing is not a detector for it. The
    /// concrete case was a step that already carried an <c>if:</c> and acquired a
    /// second one when an event guard was added above it instead of merged into
    /// it. The first condition was silently discarded, so the file parsed, read
    /// correctly to a human, and was invalid to the only parser that matters.
    /// </para>
    /// <para>
    /// The failure direction is what makes this worth gating: a discarded key
    /// changes behaviour without changing how the file reads, and a startup
    /// failure reports no job and no step, so the run cannot say which line is at
    /// fault.
    /// </para>
    /// </summary>
    [Test]
    public void No_workflow_mapping_declares_the_same_key_twice()
    {
        // Positive control FIRST: the scan is asserted to observe a duplicate it
        // is handed, before its silence on the real files is read as a clean
        // result. Without this, a scan that matched nothing would pass.
        var control = string.Join(
            "\n",
            "steps:",
            "  - name: probe",
            "    if: a",
            "    if: b");

        Assert.That(
            DuplicateKeys(control).Select(duplicate => duplicate.Key),
            Does.Contain("if"),
            "the duplicate-key scan did not find the duplicate in its own control sample, so its silence on the "
                + "real workflow files would mean nothing");

        // ... and the control must not fire on a well-formed sibling, or the
        // scan would be reporting every file as broken and still "pass" above.
        var negativeControl = string.Join(
            "\n",
            "steps:",
            "  - name: probe",
            "    if: a",
            "  - name: probe",
            "    if: b");

        Assert.That(
            DuplicateKeys(negativeControl),
            Is.Empty,
            "the duplicate-key scan reported a duplicate across two SEPARATE list items, so it is not tracking "
                + "mapping scope and would red-flag well-formed workflows");

        var offenders = new List<string>();
        var scanned = 0;

        foreach (var workflow in Workflows())
        {
            var text = File.ReadAllText(workflow.Path);
            scanned++;

            foreach (var duplicate in DuplicateKeys(text))
            {
                offenders.Add(workflow.Name + " line " + duplicate.Line + ": duplicate key '" + duplicate.Key + "'");
            }
        }

        Assert.That(
            scanned,
            Is.GreaterThanOrEqualTo(MinimumWorkflowCount),
            "the scan read only " + scanned + " workflow file(s), below the floor of " + MinimumWorkflowCount
                + "; it is not enumerating the workflow directory and a clean result would mean nothing");

        Assert.That(
            offenders,
            Is.Empty,
            "these workflow mappings declare the same key twice. GitHub Actions fails the run at startup with no "
                + "jobs and a generic message, while a YAML parser silently keeps the last occurrence: "
                + string.Join("; ", offenders));
    }

    private sealed record DuplicateKey(string Key, int Line);
    /// <summary>
    /// Duplicate keys within a single YAML mapping, tracked by indentation.
    /// Block scalars (<c>|</c>, <c>&gt;-</c>, ...) are skipped entirely, because
    /// their content is literal text - a <c>run:</c> script full of shell is not
    /// a mapping and must never be scanned as one.
    /// </summary>
    private static IReadOnlyList<DuplicateKey> DuplicateKeys(string yaml)
    {
        var duplicates = new List<DuplicateKey>();
        var scopes = new SortedDictionary<int, HashSet<string>>();
        var lines = yaml.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n');
        var blockScalarIndent = -1;

        for (var index = 0; index < lines.Length; index++)
        {
            var line = lines[index];

            if (line.Trim().Length == 0)
            {
                continue;
            }

            var indent = line.Length - line.TrimStart(' ').Length;

            if (blockScalarIndent >= 0)
            {
                if (indent > blockScalarIndent)
                {
                    continue;
                }

                blockScalarIndent = -1;
            }

            var trimmed = line.TrimStart(' ');

            if (trimmed.StartsWith('#'))
            {
                continue;
            }

            // A list item opens a fresh mapping scope at the column of its first
            // key, so `- if: a` and a sibling `- if: b` are not duplicates.
            var itemMarker = Regex.Match(trimmed, @"^-[ \t]+");

            if (itemMarker.Success)
            {
                indent += itemMarker.Length;
                trimmed = trimmed[itemMarker.Length..];

                foreach (var scope in scopes.Keys.Where(key => key >= indent).ToList())
                {
                    scopes.Remove(scope);
                }
            }
            else if (trimmed.StartsWith("- ", StringComparison.Ordinal) || trimmed == "-")
            {
                continue;
            }

            var key = Regex.Match(trimmed, @"^(?<key>[A-Za-z_][A-Za-z0-9_.-]*):(?=[ \t]|$)");

            if (!key.Success)
            {
                continue;
            }

            foreach (var scope in scopes.Keys.Where(existing => existing > indent).ToList())
            {
                scopes.Remove(scope);
            }

            if (!scopes.TryGetValue(indent, out var keys))
            {
                keys = new HashSet<string>(StringComparer.Ordinal);
                scopes[indent] = keys;
            }

            var name = key.Groups["key"].Value;

            if (!keys.Add(name))
            {
                duplicates.Add(new DuplicateKey(name, index + 1));
            }

            var value = trimmed[key.Length..].Trim();

            if (Regex.IsMatch(value, @"^[|>][+-]?\d*([ \t]+#.*)?$"))
            {
                blockScalarIndent = indent;
            }
        }

        return duplicates;
    }

    private sealed record Workflow(string Name, string Path);

    private static IEnumerable<Workflow> Workflows()
    {
        var directory = Path.Combine(
            HygieneRepository.FindRepoRoot(),
            ".github",
            "workflows");

        return Directory.EnumerateFiles(directory, "*.yml", SearchOption.TopDirectoryOnly)
            .OrderBy(path => path, StringComparer.Ordinal)
            .Select(path => new Workflow(Path.GetFileName(path), path));
    }

    /// <summary>
    /// The workflow's <c>on:</c> block, from the key to the next column-zero
    /// key. Note GitHub Actions' <c>on</c> is the YAML 1.1 boolean <c>true</c>
    /// when parsed strictly, which is one reason this repository scans these
    /// files textually rather than through a parser.
    /// </summary>
    private static string OnBlock(string yaml)
    {
        var start = Regex.Match(yaml, @"^on:[ \t]*\r?$", RegexOptions.Multiline);
        if (!start.Success)
        {
            return string.Empty;
        }

        var rest = yaml[(start.Index + start.Length)..];
        var next = Regex.Match(rest, @"^[A-Za-z]", RegexOptions.Multiline);

        return next.Success ? rest[..next.Index] : rest;
    }

    /// <summary>
    /// The branch patterns listed for one trigger inside an <c>on:</c> block.
    /// Handles the inline flow sequence this repository uses throughout.
    /// </summary>
    private static IReadOnlyList<string> BranchesOf(string onBlock, string trigger)
    {
        var start = Regex.Match(
            onBlock,
            $@"^  {Regex.Escape(trigger)}:[ \t]*\r?$",
            RegexOptions.Multiline);

        if (!start.Success)
        {
            return [];
        }

        var rest = onBlock[(start.Index + start.Length)..];
        var next = Regex.Match(rest, @"^  [A-Za-z]", RegexOptions.Multiline);
        var block = next.Success ? rest[..next.Index] : rest;

        var branches = Regex.Match(block, @"^    branches:[ \t]*(?<list>.+?)[ \t]*\r?$", RegexOptions.Multiline);
        if (!branches.Success)
        {
            return [];
        }

        return branches.Groups["list"].Value
            .Trim('[', ']')
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(entry => entry.Trim('\'', '"'))
            .ToArray();
    }

    /// <summary>
    /// Every top-level job, keyed by id. Scoped to the text after the
    /// column-zero <c>jobs:</c> key so that the two-space trigger keys inside
    /// <c>on:</c> are not mistaken for jobs.
    /// </summary>
    private static IEnumerable<(string Id, string Block)> Jobs(string yaml)
    {
        var jobs = Regex.Match(yaml, @"^jobs:[ \t]*\r?$", RegexOptions.Multiline);
        if (!jobs.Success)
        {
            yield break;
        }

        var body = yaml[(jobs.Index + jobs.Length)..];
        var starts = Regex.Matches(body, @"^  (?<id>[A-Za-z0-9_.-]+):[ \t]*\r?$", RegexOptions.Multiline);

        for (var i = 0; i < starts.Count; i++)
        {
            var from = starts[i].Index + starts[i].Length;
            var to = i + 1 < starts.Count ? starts[i + 1].Index : body.Length;

            yield return (starts[i].Groups["id"].Value, body[from..to]);
        }
    }

    /// <summary>
    /// Every step of one job, named by its <c>name:</c> or <c>uses:</c>.
    /// </summary>
    private static IEnumerable<(string Name, string Block)> Steps(string jobBlock)
    {
        var starts = Regex.Matches(jobBlock, @"^      - (?<head>.*)$", RegexOptions.Multiline);

        for (var i = 0; i < starts.Count; i++)
        {
            var from = starts[i].Index;
            var to = i + 1 < starts.Count ? starts[i + 1].Index : jobBlock.Length;

            yield return (starts[i].Groups["head"].Value.Trim(), jobBlock[from..to]);
        }
    }

    /// <summary>
    /// Whether a block reads pull-request-only context outside a comment.
    /// <para>
    /// Whole-line comments are stripped, in both the YAML and the embedded
    /// shell, because prose ABOUT this trap is not an instance of it - and this
    /// repository's workflows document the trap at length. Trailing comments are
    /// deliberately NOT stripped: doing so would require distinguishing a
    /// comment marker from a literal <c>#</c> inside a <c>run:</c> body, and the
    /// failure direction of leaving them in is a false RED, which is loud and
    /// cheap, rather than a false green.
    /// </para>
    /// </summary>
    private static bool ReadsPullRequestContext(string block) =>
        block.Replace("\r\n", "\n").Split('\n')
            .Where(line => !line.TrimStart().StartsWith('#'))
            .Any(line => PullRequestOnlyContext.Any(token => line.Contains(token, StringComparison.Ordinal)));

    /// <summary>
    /// The value of the <c>if:</c> key at a given indent, including the
    /// continuation lines of a folded block scalar.
    /// </summary>
    private static string Condition(string block, int indent)
    {
        var key = new string(' ', indent) + "if:";
        var condition = new StringBuilder();
        var capturing = false;

        foreach (var line in block.Replace("\r\n", "\n").Split('\n'))
        {
            if (!capturing)
            {
                if (line.StartsWith(key, StringComparison.Ordinal))
                {
                    capturing = true;
                    condition.Append(line[key.Length..].Trim()).Append(' ');
                }

                continue;
            }

            var lead = line.Length - line.TrimStart(' ').Length;
            if (line.Trim().Length == 0 || lead <= indent)
            {
                break;
            }

            condition.Append(line.Trim()).Append(' ');
        }

        return condition.ToString();
    }
}
