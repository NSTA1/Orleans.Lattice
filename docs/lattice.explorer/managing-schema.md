---
agent_spec: "docs/agents/api/schema.json"
---

# Managing schema from the Explorer

The **Schema** area is a native compiled-in Explorer area. No extra registration is needed. It appears when the schema control facade's capability probe grants the caller at least one installed schema capability.

Schema is tenant-scoped. In a tenant-rooted Explorer, the same address under `/t/{tenant}` scopes the caller-supplied tree name through the active tenant before the cluster authorizes or acts on it.

## Availability

Schema is visible when its fail-closed capability probe returns a grant for an installed feature. The probe names a reserved sentinel tree and does not change schema or data. When the sentinel grants a signed-in caller nothing, the first 64 trees the catalogue lists are probed, eight at a time, and a grant on any of them admits the area, so a caller whose grants name trees still reads their schema. Definite answers expire after 30 seconds and are invalidated by sign-in, endpoint or tenant changes. A transport fault is not remembered, so the next navigation asks again. Replies from a previous caller cannot restore old grants or open editors.

The area is hidden when the schema facade is absent, when a signed-in identity receives no grant or is refused by the probe, when the cluster does not serve schema administration, or when the probe faults definitely (for example, no connection is configured). A probe the cluster did not answer (a transient fault) leaves the area not checked rather than hidden, and is not remembered; see [Area availability](area-availability.md#faults-the-cluster-did-not-answer).

An anonymous caller whose probe returns no grants, or is refused, sees the area as unavailable. The exact sentence shown is:

> Sign in to manage schema on this cluster.

Per-tree grants are probed separately and reused briefly. If the caller has no grant on a selected tree, the tree page says:

> You may not manage this tree's schema

Panel-level denials are shown beside the panel, for example **You may not read this tree's policy**, **You may not scan this tree**, or **You may not read this tree's dead letters**. Installed support is separate from permission: an enforcement-only cluster keeps policy and compliance useful while Versions explains the missing host capability. Unsupported panels do not offer their mutation controls. A host with no installed schema features is hidden; an unreachable host does not imply authorization denial. The display policy is:

| Backend / caller | Schema area and controls |
| --- | --- |
| No installed schema features | Hidden; a direct route explains missing support when the caller has authority. |
| Enforcement only | Visible for a permitted installed feature; policy and compliance remain usable. Versions explains missing versioning. |
| Versioning only | The engine supports this, but the stock schema API registration still requires enforcement. This facade combination is not supported. |
| Full registration | Visible for permitted features; installed support and per-tree readiness gate each action separately. |
| Unauthorized | Hidden for a signed-in caller with no grant; anonymous callers see the sign-in unavailable state. Direct routes still require per-tree grants. |
| Unreachable | Not checked: shown demoted, without caching the failure, and asked again on the next navigation. The directory does not open, but a tree's own page does, under the notice that some areas could not be checked: it checks your grants on that tree and admits no action until they answer, or at all if that check faults. Direct routes show a retryable load error, not an authorization claim. |

## Addresses

The Schema area is tenant-scoped. These route forms exist in the shipped pages:

| Page | Plain address | Tenant-rooted form | Notes |
| --- | --- | --- | --- |
| Schema directory | `/schema` | `/t/{tenant}/schema` | Lists governed trees by default. Use `?show=all` to include ungoverned trees and `?filter={text}` to filter by tree id. |
| Tree workspace | `/schema/{tree-path}` | `/t/{tenant}/schema/{tree-path}` | Supports tree ids carried in up to six path segments after `/schema`. The tab is selected with `?tab=...`. |

The area uses these query keys:

- `show=all` lists every tree, not only trees with schema state.
- `filter={text}` filters the directory by tree id.
- `tab=policy|versions|compliance|remediation|dead-letters` selects a tree-workspace tab. Missing or unknown values fall back to `policy`.
- `scan=start` on the compliance tab starts one read-only compliance scan, then the page removes the key from the address so refresh or history navigation does not start another scan.

## Directory page

The directory page shows the logical trees under a schema policy, version config, or app declaration. The **Under schema** and **All trees** links switch between governed trees and every logical tree. The filter narrows by tree id. **Refresh** reads again. **Scan compliance...** opens a picker listing visible trees that have a policy.

Each row shows:

- the logical tree id, linking to `/schema/{tree}`;
- policy state: a policy summary, **None**, **Not permitted**, **Not available**, or **Could not read**;
- versioning state: the target version summary, **Unversioned**, **Not permitted**, **Not available**, or **Could not read**. A version config whose target version is 0, the reserved unversioned value, counts as **Unversioned**, here and on the Versions tab;
- the last compliance scan result recorded in this Explorer circuit;
- the declaring app, when an installed app manifest declares the tree's schema.

A declaring app link goes to `/apps/{slug}` in the same tenant. A row with a policy has a **Scan compliance** action linking to `/schema/{tree}?tab=compliance&scan=start`.

The directory shows a truncated note when the cluster holds more trees than one bounded listing inspects. A tree can still be opened directly by address.

## Tree workspace and tabs

A tree workspace heading shows the logical tree id, badges for policy and version state, and app declaration metadata when present. The declaring app line links to `/apps/{slug}` and names the app version, schema family, schema version, and strict-ingest flag.

The workspace has five tabs.

### Policy

The Policy tab reads, sets, edits, and clears the tree's write-validation policy. A tree with no policy accepts every value. A value must satisfy every rule. Rules are written with the rule builder below.

A policy needs at least one rule, so **Save policy** is disabled until there is a rule, or one being written, with a note saying so; to accept every value, clear the policy instead. Saving replaces the whole policy and affects new writes at once on the silo that serves the change and on every other silo within the propagation interval (one second by default). Existing stored values are not changed.

On a versioned tree the tab notes that this one policy covers values of every version - rules cannot be scoped to a version - and that values are checked as they are written, so advancing the target version re-checks nothing already stored; run a compliance scan to check stored values.

#### Rule builder

The rule builder writes the policy as a list of plain-language rules, each read back as a sentence such as "total must be a number between 0 and 10,000". Rules can be edited, moved up or down, and removed. **Add a rule** opens a composer with three steps:

1. **What it checks.** Pick a member from the tree's shape, or type its dotted path, such as `order.total`; leave it empty to check the whole value. The shape is inferred from a sample of the tree's values and the members the policy already names: each member shows the kinds of value seen in the sample. It is bounded (8 levels deep, 64 members per object, 400 members in all), so a very large value shows only part of its shape.
2. **What it must be.** Pick a card from the gallery. Each card shows a live example drawn from the sample for the chosen member, such as "Seen 9.99 to 1,210." A card that does not fit is disabled with the reason.
3. **Details.** Fill in the card's settings. The composer reads the rule back as a sentence and says how many sampled values it passes.

The gallery's cards, and what each one compiles to:

| Card | Checks | Compiles to |
| --- | --- | --- |
| Required | The member is there and not null. | A structured rule. With "It holds an object or a list" on, a presence test (`TypeOf` `Present`) that accepts any value. Off, a "not null" comparison, which older clusters also understand but which reads an object or a list as missing, so the card then says "must be present as text, a number or true or false". The switch is turned on for a member the sample showed holding an object or a list, and its example counts only the values the chosen form accepts. |
| Type | Text, a number, true or false, an object or a list. | A structured rule. Text uses a string test, number and true-or-false use comparisons, and object and list use a `TypeOf` test. |
| One of a set | Only the listed values. "Compare as numbers" treats `5` and `5.0` as the same value. | A structured rule: an "or" of equality comparisons. |
| Number range | A smallest and largest number, optionally whole numbers only. | A structured rule: comparisons, plus a `TypeOf` `Integer` test for whole numbers only. |
| Text length | The fewest and most characters. | A structured rule: a `TypeOf` `String` test and comparisons on `LengthOf`. |
| Common format | An email address, URL, UUID, ISO date, time or date and time, IPv4 or IPv6 address, slug, country or currency code, hex colour, semantic version or E.164 phone number. | A regular-expression rule on the member. |
| Starts, ends or contains | A prefix, a suffix or some text anywhere. | A structured rule: a string test. |
| List length | The fewest and most items. | A structured rule: a `TypeOf` `Array` test and comparisons on `LengthOf`. |
| Every item | Each item of a list satisfies another card. | A structured rule: an `Every` quantifier over the list. |
| Custom pattern | A regular expression, with a live tester. | A regular-expression rule on the member or the whole value. |
| Well-formed value | The whole value is well-formed UTF-8, or one JSON document. | A UTF-8 or JSON rule. Whole value only. |
| Largest size | The whole value is at most a number of bytes. | A size rule. Whole value only. |

Cards combine in three ways:

- **Every item.** The card nests another card, which checks each item; an empty path there means the item itself. Only cards that compile to a structured predicate can be nested, so a format, pattern or whole-value card cannot sit inside it, and a list must be a list for the card to pass.
- **Any of.** **Or...** on a rule adds an alternative, and the rule then passes when at least one alternative holds. Alternatives are structured-predicate cards, so a format, pattern or whole-value card cannot be one.
- **Also accept a missing value.** This toggle makes a card optional: a missing or null member passes, and a present one must satisfy the card. It is offered on structured-predicate cards other than Required and an "any of" group, so not on a format, pattern or whole-value card.

A card can also carry an optional message, which enforcement reports as the violation reason when a value fails it. A rule the builder cannot express as a card, such as one written through the API, is kept exactly as it is and shown as a read-only **Custom rule** card marked "kept as it is". It can be moved or removed, but not edited.

The Common format and Starts, ends or contains cards show the same check as a regular expression. On a top-level rule, **Edit as regex** turns the card into a Custom pattern card holding that expression, so it can be adjusted by hand.

The structured cards use the [structural predicate kinds](../lattice/predicated-operations.md#structural-predicate-kinds). The builder combines checks only with *and* and *or*, so during a rolling upgrade a silo that does not know a structural kind rejects a value a newer silo would accept, never the reverse. The Required card avoids the structural kinds unless the member holds an object or a list.

#### Checking against a sample

Beside the rules, **Check against a sample** reads one page of the tree's values, the first 100 in key order. A value too large for the page's preview is read in full, and one that cannot be read is skipped and counted. Nothing is written, and the read's cursor is released straight away. For a versioned tree the version envelope is stripped first, because a policy judges the body.

The draft is checked locally, with the cluster's own `LatticeSchemaPolicyValidator`, so the result agrees with what enforcement and a compliance scan would say about the same values. The panel shows how many sampled values pass, how many fail each rule, and the first failing values with the rule and its reason. **Read the sample again** refreshes it. The sample is a preview only; the full scan is on the [Compliance](#compliance) tab.

If sampled values would fail the draft, **Save policy** asks first, in a dialog named **Some sampled values would not comply**. It explains that saving does not change stored values, links to **Plan a remediation** on the Remediation tab, and offers **Save anyway** or **Keep editing**. A rule still open in the composer is added before saving, or the save stops and says what to finish.

#### Advanced view

The **Advanced** switch shows the exact policy as JSON, as the cluster will store it, beside the raw rule editor, which adds the four basic rule shapes directly: well-formed UTF-8, one JSON document, a largest size, and a regular expression, optionally on a member. Turning it off returns to the rules as sentences.

The member-path fields in the builder and the raw editor are [pickers](navigation-model.md#pickers) that suggest the members of the inferred shape and accept any path, because a value's members are not known to the cluster until a rule names them.

**Strict ingest** is the tree's half of [strict-mode ingest](../lattice.schema/schema-enforcement.md#strict-mode-ingest), which takes effect only where the silo's schema enforcement also turns strict ingest on (`LatticeSchemaEnforcementOptions.StrictIngest`). With both on, a value that replication or another internal write path sends through the tree's checked write operations, and that fails the policy, is diverted to dead letters instead of being applied. A backup restore, a tree merge and a last-writer-wins replication apply outside an atomic batch write straight into the tree's storage instead, so their values are stored unchecked even with strict ingest on; see [which writes are checked](../lattice.schema/schema-enforcement.md#setting-a-policy-on-a-tree).

Clearing a policy uses a destructive confirmation named **Clear this tree's policy**. The confirmation states that every value will be accepted from then on, strict ingest stops diverting values, and the rules are not kept.

### Versions

The Versions tab manages the tree's envelope-version config. A version is a stamp, not a shape: new writes are stamped with the schema family and target version, and older values are upgraded when they are read or migrated. When runtime registration is installed, the tab lists named versions, migration hops and the host's supported transform ids. Descriptors name versions rather than validation shapes.

A **How versioning works** note explains five separate operations:

- **Stamping** - every new write is stamped with the tree's family and target version.
- **Advancing the target** - changes the stamp on later writes only, and cannot be undone. Stored values are not rewritten, and materialised views over the tree are not refreshed: a view keeps seeing each value at the version it was stamped with.
- **Upgrading on read** - a value stamped below the target is upgraded through the registered migration hops each time it is read. A value with no path to the target, or stamped above it, cannot be read.
- **Migrating** - rewrites every stored value at the target once, in the background, so it no longer needs upgrading; views see the rewritten values.
- **Enforcing** - the Policy tab's rules check values as they are written. One policy covers every version.

The note also says that a change on this tab applies at once on the silo that serves it, and that the cluster's other silos pick it up shortly after (within the propagation interval, one second by default).

Under **Versions and migration paths**, a version map lists each registered version of each family, with how a value stamped with it reads at the tree's current target:

- **Reads as stored** - the version is the target.
- **Upgraded as it is read** - a chain of registered hops leads to the target; the versions it passes through are listed.
- **Cannot be read: no migration path leads to the target**.
- **Cannot be read: it is newer than the target**.

A version of a family the tree does not stamp reads **Not this tree's family**.

Each hop is described in plain language from its declarative transform, for example **Renames qty to quantity.** A hop that runs a host transform names only its transform id, because the cluster does not describe what installed code changes; when the silo that answered does not install that transform, the tab says that a value needing the hop fails to read there. The catalog combines what the host provisions at startup with what is registered here, and the cluster does not say which is which. When the host defines its versions and migration paths in code without reporting them, the tab says so instead of listing them: a value stamped below the target then reads only when the host provides a path from its version to the target.

When versioning is off, **Turn on versioning** asks for a schema family, a target version of 1 or more, and strict ingest. When versioning is on, the tab can:

- **Advance target version...** after a confirmation named **Advance to version N**;
- **Advance and migrate...** after a confirmation named **Advance to version N and migrate**;
- **Migrate stored values...** after a review dialog;
- **Change config** by replacing the config as typed;
- **Turn off versioning** after a destructive confirmation named **Turn off versioning**.

Advancing can only move the target version up, so at the highest target version, 4,294,967,295, **Advance target version...** is turned off and the tab says no higher version exists. The advance and advance-and-migrate confirmations warn when the new version is not registered for the tree's family, and name every registered version that would have no migration path to the new target, because a value stamped with one of them could not be read once the target advances and a migration would stop at it. **Change config** notes that it replaces the config as typed without the advance check, and that values stamped with a previous family are then read as they were stored.

Migration and advance-and-migrate start cluster-tracked background operations. Their confirmations state the abort contract: if a stored value cannot be upgraded to the target - no migration path leads there, or it is stamped above it - the migration stops at that value, names it and leaves every value as it was; register the missing path, then start it again. The tab links to the Remediation tab while one is running.

If the cluster has not registered schema versioning, the tab says **Versioning is not available** instead of failing opaquely. A migration that is not ready is disabled with the server's explanation.

**Register versions and migration paths** opens an advanced JSON definition editor for schema administrators. It starts with a declarative rename example; supply `descriptors` and `upcasters`, with each hop carrying either `transform` IR or one advertised `transformId`. Malformed JSON is explained without sending it. Conflicts are reported rather than replacing existing definitions. Readers can inspect the catalog but cannot register. Registrations survive silo restart in this region and tenant tree; provision matching catalogs in every serving region before advancing replicated data. Registration never uploads executable code.

### Compliance

The Compliance tab runs a read-only scan of every value in the tree against the current policy. The scan changes nothing. It can be started from the tab, from the directory picker, or by the address `?tab=compliance&scan=start`.

The scan runs on the cluster as a [tracked operation](../lattice.api.schema/operations.md) of kind `schema.compliance-scan`, so leaving the tab, closing it, or reloading does not stop it. While it runs, the tab shows **Scanning every value of {tree}...**, its progress in entries scanned against the tree's entry count, and a **Stop scanning** control that cancels the operation. Stopping a scan reports that it was stopped before it finished; a scan that fails on the cluster gives its reason. On arrival the tab picks up the tree's newest scan: it follows one still running rather than starting another, and shows a finished one when this circuit has no result yet. A finished scan shows scanned, compliant, and non-compliant counts, finish time, and a breakdown of non-compliance reasons. The last scan result is kept for this Explorer circuit and summarised in the directory.

If the tree has no policy, the tab says there is nothing to scan against and links back to the Policy tab.

### Remediation

The Remediation tab is the status page for a tree's background migration or remediation, and the place to start a remediation when the caller may manage schema.

A remediation rewrites every value through ordered transform steps, checks each rewritten value against the current policy, and cuts over only when every value passes. If a value still fails, nothing is cut over. The editor can add only top-level member steps: set, remove, and rename. A step's member is a [picker](navigation-model.md#pickers) that suggests the member paths the tree's policy already names and accepts any path. A rename's new name is a plain name box: it accepts any path, and flags one the policy already names ("The policy already names a member with this name.") without refusing it. A set step can be limited to the values whose member meets a condition: turn on **Only where the member meets a condition**, then choose how the member compares in **Where the member is** (less than, at most, equal to, not equal to, at least, greater than), the kind of value it is compared with in **Compared value kind** (Text, Number, True or false, or Null), and, unless that kind is Null, the **Compared value**. A member can be compared with null only as equal to or not equal to; any other comparison is refused with "Compare a member with null only as equal to or not equal to." The step reads back as, for example, "Set total to 0 where total is less than 0": only a value whose `total` is negative is rewritten, and every other value keeps its member as it is, so a remediation can fix exactly the values a compliance scan found. A value that has no such member gains it: the condition reads a missing member as null, so the value gets the constant where that meets the condition (as "equal to null" does) and null otherwise. Computed transforms, and conditions on another member, can be supplied through the API's validated declarative IR and are not authored by this step editor.

Starting a remediation opens a destructive confirmation named **Remediate this tree**. It says every value is rewritten and checked, that a successful run cuts over to the rewritten values, and that a failed value leaves the tree unchanged. The operation runs in the background and the page can be left while it runs.

The status section follows the cluster operation when an operation id is known, including after the tab or circuit was closed. Progress is shown per phase - dry run, build, and cutover, plus advance for advance-and-migrate - with the values processed when the cluster reports them. A running remediation can be cancelled before cutover; once cutover starts it runs to completion. If the operation is no longer visible, the section falls back to the remediation report and still shows aborted-key detail, failure text, **Refresh status**, and **Clear this result** for a finished circuit operation.

### Dead letters

The Dead letters tab counts strict-mode dead letters on arrival and lists entries on demand because the queue can be large. It is read-only: there is no replay or delete action here.

**Load dead letters** reads the first 100 entries. **Load more dead letters** increases the limit by another 100. Rows show key, reason, source, diverted time, and value size. The detail view shows the full key and a text preview of the rejected value's first bytes.

## Palette and address completions

Schema contributes these commands:

| Command id | Label | Target |
| --- | --- | --- |
| `schema.scan-compliance` | `Scan compliance...` | `/schema` and opens the picker on the directory page |
| `schema.all-trees` | `Show every tree's schema` | `/schema?show=all` |

The visible controls carry the same command ids: the **Scan compliance...** button and the **All trees** link.

Address completions list governed trees from the remembered directory read. Search mode matches tree ids; app mode matches declaring app slugs; address mode matches `/schema/...` paths. Completions stay in the current tenant and include details such as **Schema policy**, **Schema versioning**, **Schema policy and versioning**, or **Schema declared by an app**.

## Limits and caching

- The tree catalogue is cached for 30 seconds and follows at most 20 catalogue pages per read.
- A directory listing inspects at most 500 logical trees at a time and probes up to 8 trees concurrently.
- The directory read is cached for 30 seconds.
- Per-tree grants are cached for 30 seconds unless a refresh is requested.
- Dead-letter reads load 100 entries at a time.
- Running operation status is re-read every 2 seconds while it is running.
- Compliance scan results are remembered only in the current Explorer circuit; a scan still running on the cluster is picked up again on return.
- The rule builder's sample is the first 100 values in key order, and its inferred shape stops at 8 levels, 64 members per object and 400 members in all.

## Server authority

The schema control facade scopes caller-supplied tree names through the active tenant, then authorizes and acts on the same effective tree. Read authority gates policy reads, version reads, remediation status, dead-letter reads, and compliance scans. Schema-admin authority gates policy changes, version changes, and remediation. Version operations require the versioning add-on on the silo.

## See also

- [Explorer overview](README.md)
- [Navigation model](navigation-model.md)
- [Area availability](area-availability.md)
- [Areas reference](areas.md#schema)
- [Lattice Apps](lattice-apps.md)
- [Schema engine](../lattice.schema/README.md)
- [Schema API](../lattice.api.schema/README.md)
- [Schema gRPC binding](../lattice.api.schema.grpc/README.md)