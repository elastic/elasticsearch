The `EQL` source command runs an [EQL (Event Query Language)](docs-content://explore-analyze/query-filter/languages/eql.md)
query and returns its matches as a table, so you can continue processing them with {{esql}}. Rather than
re-implementing EQL, the command delegates execution to the EQL engine and exposes the matches as typed
columns that the rest of the query can filter, aggregate and reshape.

## Syntax

```esql
EQL index_pattern [, index_pattern]* eql_query [METADATA fields] [WITH { "<option>": <value> [, ...] }]
```

## Parameters

`index_pattern`
:   The indices, data streams or aliases to query, given as one or more comma-separated patterns
    directly after the command name — the same leading position `FROM` uses. Supports wildcards, exclusions
    (`-<target>`), date math and remote-cluster patterns (`<remote_cluster>:<target>`).

`eql_query`
:   The EQL query to run, as a string or a query parameter (such as `?query`). Supports event queries, `sequence`
    queries and `sample` queries. See the [EQL syntax reference](/reference/query-languages/eql/eql-syntax.md).
    A triple-quoted string (`"""…"""`) saves escaping the double quotes inside the EQL query.

`fields`
:   A comma-separated list of [metadata fields](/reference/query-languages/esql/esql-metadata-fields.md)
    to retrieve. Only `_index`, `_id` and `_source` are supported (see [Metadata](#metadata)).

`WITH { ... }`
:   An optional map of [options](#with-options) controlling how the EQL query is executed.

## Description

The `EQL` command runs its query on the coordinating node and turns the matches into an {{esql}} table
whose columns are resolved from the target index mapping the same way `FROM` resolves its columns: each
mapped event field becomes a typed column. The command reads `keyword`, `text`, `date`, `ip`, `version`,
`boolean` and numeric fields other than `unsigned_long` and time series counter metrics. A field of any other
type, such as `date_nanos`, `unsigned_long`, a counter metric or a spatial type, is an `unsupported` column, `null`
in every row, even where `FROM` can read it. So is a field whose types in the target indices {{esql}} treats as
different, such as `long` and `keyword`, or `date` and `date_nanos`. A field that an event does not contain is
`null` in that row. A multivalued field is a multivalued column, without `null` elements, as with `FROM`.

The EQL query is always evaluated in UTC, as `_eql/search` evaluates it.
[`SET time_zone`](/reference/query-languages/esql/directives/set.md) applies only to the {{esql}} commands after
the `EQL` command.

The EQL search runs with the privileges of the user who runs the query, so it needs the same `read` privilege
on the target indices as an [EQL search](/reference/query-languages/eql.md). Document- and field-level security
apply to the EQL search, including to `METADATA _source`. The rows follow the order of the EQL
response; to rely on an order, add a [`SORT`](/reference/query-languages/esql/commands/sort.md).

For **event queries**, the command returns one row per matching event.

For **`sequence`** and **`sample`** queries, each match is *unnested* to one row per event, so the shape
is the same regardless of how many stages the query has. Three synthetic columns are prepended to the
mapped fields to identify the match each row belongs to:

| Column | Type | Description |
| --- | --- | --- |
| `_sequence` | `long` | Which match this event belongs to (`0`, `1`, …). |
| `_sequence_stage` | `integer` | The stage index of this event within the match (`0`-based). |
| `_join_keys` | `keyword` | The join-key values shared by the match, one per `by` field (multivalued), as strings: numbers as text and dates in ISO 8601 format (in a `sample` query, in the date field's mapping format). A `null` [optional field](/reference/query-languages/eql/eql-syntax.md#eql-syntax-optional-fields) value is the string `null`. |

A `null` join key is the string `null` because a multivalued column cannot hold a `null` entry. It therefore does
not match `IS NULL`, and it cannot be told apart from a key whose actual value is the string `null`. `_join_keys`
itself is `null` only when the query has no `by` fields.

A [missing event](/reference/query-languages/eql/eql-syntax.md#eql-missing-events) stage (`![…]`) of a `sequence`
still has its row, with its `_sequence_stage` and `null` in every field and metadata column.

Use `STATS ... BY _sequence` to aggregate or reconstruct whole matches. In a `sequence` or `sample` query, a
mapped field named `_sequence`, `_sequence_stage` or `_join_keys` is shadowed by the synthetic column of the
same name, with a warning. To read the field, query the index with `FROM`. If the document stores it, you can also
add `METADATA _source` and extract it with
[`JSON_EXTRACT`](/reference/query-languages/esql/functions-operators/string-functions/json_extract.md); field
aliases, runtime fields and `copy_to` targets are not stored in `_source`.

### Coordinator-only execution

Unlike `FROM`, an `EQL` source is not distributed to data nodes. The command issues an EQL search from
the coordinating node and keeps the whole EQL response in memory there, converting it into pages as the
pipeline reads them. The {{esql}} pipeline attached to it runs on the coordinator too, without data-node
parallelism. Coordinator memory and CPU therefore bound the query, sized by the EQL result set. The response
counts against the request circuit breaker until it is converted, so a large `size` can fail the query with a
circuit breaker error. Keep the result set small with `WITH { "size": … }` (see below).

### Limiting the number of results

`size` and `LIMIT` are independent:

* `WITH { "size": n }` bounds how many matches the EQL engine returns: events for an event query, whole
  sequences or samples otherwise. It defaults to `10`, the same as a standalone EQL search, and `LIMIT` never
  raises it. The default size also bounds an EQL `head` or `tail` pipe, so `| head 12` returns at most 10 events
  unless you raise `size`.
* `LIMIT`, whether you write it or {{esql}} adds the default one, only trims rows from the matches that were
  fetched. For a `sequence` or `sample` query, whose rows are unnested per event, it can cut a match part-way.

Tune `size`, `LIMIT`, or both, depending on what you need. Two consequences are worth knowing:

* For event and sequence queries, the default `result_position: tail` makes `| LIMIT n` return the first `n`
  rows of the last `size` matches, not the `n` most recent events. Use `result_position: head` to read from the
  oldest matches, or lower `size` to fetch fewer matches.
* Downstream commands only see the fetched matches. `| STATS COUNT(*)` counts the rows of at most `size`
  matches, and a `WHERE` never considers a match beyond `size`, even if it would pass. Raise `size` to include
  more.

As an optimization that returns the same rows, a `LIMIT` directly after the command, or one {{esql}} moves down to
it past commands such as `KEEP` and `EVAL`, can lower the request `size` of an event query that sets
`result_position: head` and has no `head` or `tail` pipe of its own. This includes the default `LIMIT` {{esql}} adds.

When the request size is set neither by `WITH { "size": … }` nor by a `LIMIT` of `10` or less that reaches the
command as described above, the command uses the default size and the query returns a warning saying so.

### Partial results

The command honors the enclosing {{esql}} query's
[`allow_partial_results`]({{es-apis}}operation/operation-esql-query) request parameter.
When the query does not set it, [`esql.query.allow_partial_results`](/reference/elasticsearch/configuration-reference/esql-settings.md#esql-query-allow-partial-results) supplies the default.
When partial results are not
allowed, a shard failure fails the query. When they are allowed and a shard fails, an event or `sample` query
returns the events or samples it could, and a `sequence` query follows the coordinating cluster's
`xpack.eql.default_allow_partial_sequence_results` setting, also when the index pattern targets a remote cluster.
The setting defaults to `false`, which returns no sequences rather than the ones found on the remaining shards.
`WITH { "allow_partial_sequence_results": … }` overrides the setting for a single query; set it to `true` to
prefer resilience over completeness. Whenever a shard fails and the query still returns, even with no sequences,
the response sets `is_partial` to `true` and lists the failed shards under `_clusters`, on the cluster each
belongs to. A `sequence` or `sample` match is dropped, and reported the same way, when the fetch does not
return one of its documents; a `sequence` query then returns no sequences unless partial sequence results are
allowed. Each EQL search lists at most five failed shards per cluster, so the list can be incomplete.

### Unavailable remote clusters

```{applies_to}
stack: ga 9.7+
serverless: unavailable
```

A remote cluster that is unavailable follows its `skip_unavailable` setting. When the setting is `true`, the EQL
search leaves the cluster out, or skips it if it becomes unavailable during the search, and returns the events of
the other clusters. The response marks the cluster `skipped` under `_clusters` when it contributed no events, or
`partial` when it already contributed events, with the failure, and sets `is_partial` to `true`. When the setting
is `false`, the query fails. When it is `true` and a remote cluster is lost after the EQL search matched some of
its documents, the `sequence` or `sample` matches holding those documents are dropped and reported on that cluster,
which is marked `partial`; a `sequence` query then returns no sequences unless partial sequence results are
allowed (see [Partial results](#partial-results)). A remote cluster lost while its shards are being searched counts
as failed shards instead. When partial results are not allowed, a shard failure on a remote cluster fails the query
whatever its `skip_unavailable` setting, while `FROM` skips that cluster when the setting is `true`.

### Cross-project search

```{applies_to}
serverless: preview
stack: unavailable
```

In [cross-project search](/reference/query-languages/esql/esql-cross-serverless-projects.md), the EQL search
reads the projects the index pattern resolves to and honors the query's project routing. When partial results
are allowed, a project the search skips is listed under `_clusters` with a `project [<alias>] was skipped`
failure, and the response sets `is_partial` to `true`. Otherwise the query fails.

### Unmapped fields

The command honors [`SET unmapped_fields`](/reference/query-languages/esql/esql-unmapped-fields.md) for
fields a downstream {{esql}} command references but the mapping does not contain, the same as `FROM`: `nullify`
adds a `null` column, and `load` adds a `keyword` column read from `_source`. Field references inside the
EQL query string itself are resolved by the EQL engine, not by this setting. `load_all` is not supported with the
`EQL` command and fails the query.

### Errors

An error in the EQL query starts with its position in the {{esql}} query: the EQL query string for a syntax error,
which is reported when the {{esql}} query is parsed, and the `EQL` command for an error the EQL engine finds when
the query runs, such as an unknown field or a wrong function call. When the EQL engine reports where the problem is,
that position follows as `line l:c of the EQL query`. The engine's message is kept, with its suggestions:

```txt
line 1:1: EQL query failed: line 1:15 of the EQL query: Unknown column [process.nam], did you mean any of [process.name, process.pid]?
```

When the EQL engine finds several problems, each is listed on its own line:

```txt
line 1:1: EQL query failed with 2 problems:
    line 1:15 of the EQL query: Unknown column [process.nam], did you mean any of [process.name, process.pid]?
    line 1:38 of the EQL query: Unknown column [zzz]
```

When the EQL command is in the body of a view, the {{esql}} position names the view, as `line l:c (in view [v])`.
A failure that is not about the EQL query, such as a shard failure when [partial results](#partial-results) are not
allowed, is returned unchanged.

## Metadata [metadata]

Add a `METADATA` clause — after the query string, before `WITH` — to append provenance columns, populated
from the EQL response. Only the fields the response carries per event are supported:

| Column | Type | Description |
| --- | --- | --- |
| `_index` | `keyword` | The index the event came from. |
| `_id` | `keyword` | The event document `_id`. |
| `_source` | `_source` | The event document source, as an opaque [`_source`](/reference/query-languages/esql/esql-metadata-fields.md) value. |

Any other metadata field (for example `_score` or `_version`), an unknown name, or a wildcard is rejected.

## `WITH` options [with-options]

The `WITH` map tunes how the EQL query runs. `indices` is **not** an option — the target goes in the
leading index pattern, and passing it here is rejected. Any unknown option, a wrong-typed or `null` value, or a
number that is not a whole number in the option's range is rejected when the query is parsed.

`size`
:   The maximum number of events (event queries) or whole matches (`sequence`/`sample` queries) to return.
    Defaults to `10`. Must be `0` or greater.
    See [Limiting the number of results](#limiting-the-number-of-results) for how it interacts with `LIMIT`.

`fetch_size`
:   The number of events to search at a time when paging through `sequence` and `sample` matches. Defaults to `1000`.
    Must be at least `2`. A `sample` query with a `fetch_size` greater than `1000` fails when it runs.

`timestamp_field`
:   The field used to sort events by time. Defaults to `@timestamp`.

`tiebreaker_field`
:   The field used to break ties between events with the same timestamp.

`event_category_field`
:   The field that classifies events into categories (the value an EQL query matches on, such as `process`
    in `process where …`). Defaults to `event.category`.

`result_position`
:   Whether to return results from the beginning (`head`) or the end (`tail`) of the timeline, given as exactly
    `head` or `tail`. Defaults to `tail`,
    the same as a standalone EQL search. Either way, the returned events are in ascending time order. Does not
    apply to `sample` queries.

`allow_partial_sequence_results`
:   Whether a `sequence` query returns the sequences found on the remaining shards when a shard fails. Defaults
    to the `xpack.eql.default_allow_partial_sequence_results` cluster setting, which is `false` unless changed
    (see [Partial results](#partial-results)).

`max_samples_per_key`
:   For `sample` queries, the maximum number of samples returned per set of join-key values. Defaults to `1`.
    Must be at least `1`.

The other `_eql/search` parameters have no `WITH` option, because the {{esql}} query decides them:

| `_eql/search` parameter | With the `EQL` command |
| --- | --- |
| `filter` | The {{esql}} request `filter` (see [Limitations](#limitations)). |
| `fields` | The columns the rest of the query uses. |
| `runtime_mappings` | Not supported. Compute derived columns after the command with `EVAL`. |
| `allow_partial_search_results` | The {{esql}} `allow_partial_results` setting (see [Partial results](#partial-results)). |
| `project_routing` | The {{esql}} query's project routing (see [Cross-project search](#cross-project-search)). |
| `wait_for_completion_timeout`, `keep_alive`, `keep_on_completion` | The {{esql}} [async query](/reference/query-languages/esql/esql-rest.md#esql-rest-async-query) parameters. |
| `allow_no_indices`, `expand_wildcards`, `ignore_unavailable` | The index options {{esql}} resolves the pattern with, the same as `FROM`. |
| `ccs_minimize_roundtrips` | Always `false`, so the response can report each cluster's status under `_clusters`. |

## Composition

The `EQL` command is a source command, so you can also use it in these positions:

* As a [subquery](/reference/query-languages/esql/esql-subquery.md) source — `FROM (EQL … | …)` — alone or
  alongside index patterns and other subqueries in the same `FROM`.
* On the right-hand side of `IN` — `WHERE x IN (EQL … | KEEP col)`.
* As the body of a [`LET`](/reference/query-languages/esql/directives/let.md) named subquery —
  `LET name = (EQL … | …);`.
* As the upstream of [`FORK`](/reference/query-languages/esql/commands/fork.md) — `EQL … | FORK (…) (…)`.
* As the stored body of a [view](/reference/query-languages/esql/esql-views.md), read with `FROM <view>`.

Under `FORK`, the EQL source is run once per branch, each branch issuing its own EQL search, so `_sequence`
numbers matches *within* a branch.
Combine it with `_fork` — `… BY _fork, _sequence` — to identify a match across branches.

## Examples

Count the `svchost.exe` process events, up to 1,000 (`size` caps the events that are counted). A triple-quoted string saves escaping the quotes inside the EQL query:

:::{include} ../../generated/x-pack-esql/commands/examples/eql.csv-spec/docsEventQueryCount.md
:::

Return the matching events as typed columns and keep a few of the columns:

:::{include} ../../generated/x-pack-esql/commands/examples/eql.csv-spec/docsEventQueryColumns.md
:::

Run a `sequence` query and count its events and its distinct matches:

:::{include} ../../generated/x-pack-esql/commands/examples/eql.csv-spec/docsSequenceCount.md
:::

Inspect the events of each matched sequence, ordered by stage:

:::{include} ../../generated/x-pack-esql/commands/examples/eql.csv-spec/docsSequenceStages.md
:::

Add the source index and document id with `METADATA`:

:::{include} ../../generated/x-pack-esql/commands/examples/eql.csv-spec/docsMetadata.md
:::

Use an `EQL` source in an `IN` subquery, to count the events of the processes that matched a sequence, by event type:

:::{include} ../../generated/x-pack-esql/commands/examples/eql.csv-spec/docsInSubquery.md
:::

Split an event query into two branches with `FORK`:

:::{include} ../../generated/x-pack-esql/commands/examples/eql.csv-spec/docsFork.md
:::

{applies_to}`stack: ga 9.7+` {applies_to}`serverless: unavailable` Query a remote cluster by prefixing the leading pattern with the cluster name, here counting up to the 1,000 most recent matches:

```esql
EQL my_remote:logs-endpoint """process where process.name == "regsvr32.exe" """ WITH { "size": 1000 }
| STATS count = COUNT(*)
```

## Limitations

* **Coordinator-bound compute.** The EQL source and everything downstream of it run on the coordinating
  node (see [Coordinator-only execution](#coordinator-only-execution)); there is no data-node parallelism.
  Bound the result set with `WITH { "size": … }`.
* **No remote `ENRICH` after the command.** The EQL events arrive on the coordinating node even when the
  pattern targets a remote cluster, so `ENRICH _remote:` after an `EQL` source is rejected. `LOOKUP JOIN`
  and the other `ENRICH` modes use the lookup index or enrich policy of the coordinating cluster.
* **A cluster's `took` adds up its EQL searches.** Under `_clusters`, a cluster that only the command searches
  shows the `took` of the EQL searches that reported its shards, added up; a cluster a search skipped, or whose
  shards no search reported, shows the time since the query started.
* **Compute derived columns after the command, not inside it.** The EQL predicate matches against the index
  mapping; there is no way to define an {{esql}}-computed field for use inside it. Compute derived columns
  *after* the command with [`EVAL`](/reference/query-languages/esql/commands/eval.md).
* **The request `filter` narrows the EQL search, not the columns.** An enclosing {{esql}} request `filter` is
  passed to the EQL search, which applies it to every search it runs, as `_eql/search` does with its `filter`.
  The index pattern is resolved without the filter, so a field mapped only in indices the filter excludes is
  still a column, `null` on every row. Each EQL search resolves relative dates such as `now-15m` itself, so the
  EQL searches of one query (one per `FORK` branch, for example) can resolve them slightly apart.
* **A view applies the request `filter` to its output.** When the EQL command is in the body of a view,
  {{esql}} does not pass the filter to the EQL search. The search then returns up to `size` matches (10 by
  default: the most recent events or sequences, or the first samples) before the filter applies, so a time range
  that excludes them can return fewer rows than expected, or none. Raise `size` in the view body to keep more. A
  `sequence` or `sample` view can return partial matches, keeping the events that pass the filter and dropping
  the rest.
* **With older nodes, the request `filter` goes to an EQL search inside a view.** During a rolling
  upgrade, or when a remote cluster in a cross-cluster search runs an earlier version, a node can be too old
  to filter a view's output. No view then applies the filter to its output: it is passed to the EQL search
  instead, as it is to the view's other sources.
* **A view is not a valid EQL target.** The leading pattern must be indices, data streams or aliases. A
  view named in it, alone or alongside other targets, is rejected with an error that suggests `FROM <view>`
  instead, and a wildcard does not match views. A view whose *body* is an EQL command is supported and read
  with `FROM <view>`.
* **Nested fields cannot be searched.** As with `_eql/search`, the EQL query cannot search a
  [`nested`](/reference/query-languages/eql/eql-syntax.md#eql-nested-fields) field or its sub-fields. When the pattern
  targets no remote cluster and the query is not a cross-project search, the command reuses the field list {{esql}}
  resolved, which leaves out nested fields. Then a query that names one fails
  with a different error than `_eql/search` returns, and one named with the optional `?` syntax is treated as
  missing instead of failing the query.
* {applies_to}`stack: ga 9.7+` {applies_to}`serverless: unavailable` **A remote cluster lost before the EQL search resolves its fields can fail the query.** The EQL search resolves
  the fields of a pattern with a remote cluster again. If a remote cluster became unavailable after {{esql}}
  planned the query, the pattern also targets a cluster that is still available, and the EQL query uses a field
  mapped only on the lost cluster, the query fails with an unknown-column error instead of skipping the cluster
  under `skip_unavailable`.
* **Full-text functions cannot search the columns of an `EQL` source.** `QSTR` and `KQL` are rejected after an
  `EQL` source, and `MATCH` and `MATCH_PHRASE` on its columns fail when the query runs, because the events are
  not read from an index on the node that runs the query.
* **The EQL engine's rules apply.** As with `_eql/search`, event and `sequence` queries sort by the timestamp
  field. A `sequence` query reads the timestamp from `_source` and needs a single value in it and in the
  tiebreaker field. An event query searches with `size`, so `size` cannot exceed the target's
  [`index.max_result_window`](/reference/elasticsearch/index-settings/index-modules.md#index-max-result-window).
