```yaml {applies_to}
serverless: ga
stack: preview 9.4, ga 9.5
```

The `PROMQL` source command queries [time series indices](docs-content://manage-data/data-store/data-streams/time-series-data-stream-tsds.md) using [**{{prom}} Query Language ({{promql}})**](https://prometheus.io/docs/prometheus/latest/querying/basics/).
Like [`TS`](/reference/query-languages/esql/commands/ts.md), it enables time series aggregation functions, but accepts {{promql}} syntax instead of {{esql}}.

::::{note}
`PROMQL` supports most, but not all, of {{promql}}. Refer to [{{prom}} compatibility](#esql-prometheus-compatibility) for unsupported constructs and differences from {{prom}}, and to [{{promql}} functions](/reference/query-languages/promql/functions.md) for the supported functions and their restrictions.
::::


## Syntax

The `PROMQL` command accepts zero or more space-separated `<option>=<value>` pairs, followed by a {{promql}} expression in parentheses that can be prefixed with a result name.

```esql
PROMQL [ <option>=<value> ... ] [ <result_name>= ](<PromQL Expression>)
```

## Options

The options are inspired by the {{prom}} [HTTP API](https://prometheus.io/docs/prometheus/latest/querying/api/#range-queries) with some additions specific to {{esql}}.

`index`
:   A list of indices, data streams, or aliases. Supports wildcards and date math.
    Defaults to `metrics-*` querying matching indices with [`index.mode: time_series`](docs-content://manage-data/data-store/data-streams/time-series-data-stream-tsds.md).
    Example: `PROMQL index=metrics-*.otel-* http_rate=(sum(rate(http_requests_total)))`

`step`
:   Query resolution step width (optional).
    Automatically determined given the number of target `buckets` and the selected time range.
    Example: `PROMQL step=1m http_rate=(sum(rate(http_requests_total)))`

`buckets`
:   Target number of buckets for auto-step derivation.
    Defaults to `100`. Mutually exclusive with `step`. Requires a known time range, either by setting
    `start` and `end` explicitly or implicitly through Kibana's time range filter.
    Example: `PROMQL buckets=50 start="2026-04-01T00:00:00Z" end="2026-04-01T01:00:00Z" http_rate=(sum(rate(http_requests_total)))`

`start`
:   Start time of the query, inclusive (optional).
    Uses the start based on Kibana's date picker if missing. Set together with `end`.
    Refer to [Time range](#esql-promql-time-range) for queries without a time range.
    Example: `PROMQL start="2026-04-01T00:00:00Z" end="2026-04-01T01:00:00Z" http_rate=(sum(rate(http_requests_total)))`

`end`
:   End time of the query, inclusive (optional).
    Uses the end based on Kibana's date picker if missing. Set together with `start`, and not before it.
    Refer to [Time range](#esql-promql-time-range) for queries without a time range.
    Example: `PROMQL start="2026-04-01T00:00:00Z" end="2026-04-01T02:00:00Z" http_rate=(sum(rate(http_requests_total)))`

`time`
:   {applies_to}`stack: ga 9.5` {applies_to}`serverless: ga` Evaluation time of an instant query (optional).
    Evaluates the expression once, at this time, instead of at each step of a range query.
    Mutually exclusive with `start`, `end`, `step`, and `buckets`.
    Example: `PROMQL time="2026-04-01T01:00:00Z" http_rate=(sum(rate(http_requests_total)))`

`scrape_interval`
:   The expected metric collection interval.
    Defaults to `1m`. Used to determine implicit range selector windows as `max(step, scrape_interval)`.
    Example: `PROMQL scrape_interval=15s http_rate=(sum(rate(http_requests_total)))`

`<result_name>=(<PromQL Expression>)`
:   Name of the output column with the query result timeseries (optional).
    By default, the name of the output column is the {{promql}} expression itself.
    Example: `PROMQL http_rate=(sum by (instance) (rate(http_requests_total))) | SORT http_rate DESC`

`start`, `end`, and `time` accept an RFC 3339 timestamp with a UTC offset, such as `"2026-04-01T00:00:00Z"`,
or a Unix timestamp in seconds, which can be fractional, such as `1775001600`. Date math, such as `now-1h`,
isn't supported. In Kibana, the `?_tstart` and `?_tend` parameters reference the time range of the date picker,
such as `time=?_tend`.
`step` and `scrape_interval` accept a {{promql}} duration, such as `30s` or `5m`, or a number of seconds.


## Description

The `PROMQL` command takes standard {{promql}} parameters and a {{promql}} expression, runs the query, and returns the
results as regular {{esql}} columns. You can continue to process the columns with other {{esql}} commands.

As in {{prom}}, a selector that matches no series (for example, a metric name that doesn't exist in the index pattern)
returns no rows and no error. If a label in `by (...)` isn't in the index mapping, `PROMQL` ignores it and returns the same result as omitting it from the `by` clause. If the label is mapped but absent from the matched series, `PROMQL` still includes its column with `null` values.

### Time range [esql-promql-time-range]

A range query needs either `step`, or both `start` and `end`, from which the step is derived using `buckets`.
In Kibana, the date picker provides `start` and `end`. Without a time range and without `step`, the query fails.
With `step` but no time range, the query covers all data in the index.

### Output columns

The result contains the following columns:

| Column | Type | Description |
|--------|------|-------------|
| The {{promql}} expression (or `<result_name>` if specified) | `double` | The computed metric value |
| `step` | `date` | The timestamp for each evaluation step. For an instant query, the evaluation time |
| Grouping labels (if any) | `keyword` | One column per grouping label from `by` clauses |
| `_timeseries` (if any) | `keyword` | The labels of each series as a JSON string |

The label columns depend on the outermost aggregation of the {{promql}} expression:

- With a `by` grouping, such as `sum by (instance) (...)`, each grouping label gets its own output column.
- With an aggregation without grouping, such as `sum(...)`, there are no label columns, and the result is a single series.
- Without a cross-series aggregation, such as `rate(http_requests_total)`, or with a `without` grouping, such as
  `sum without (pod) (...)`, the remaining labels of each series are returned in a single `_timeseries` column as a JSON string.

A range query returns one row per series and evaluation step. An instant query returns one row per series.

### Index patterns

The `index` parameter accepts the same patterns as `FROM` and `TS`, including wildcards and comma-separated lists.
If omitted, it defaults to `metrics-*`, which queries matching indices configured with
[`index.mode: time_series`](docs-content://manage-data/data-store/data-streams/time-series-data-stream-tsds.md).
The {{prom}}-compatible `query` and `query_range` endpoints use the same default when the `{index}` path parameter is omitted.

### Exemplars [esql-promql-exemplars]

{applies_to}`stack: preview 9.7` {applies_to}`serverless: preview`

With [`SET exemplars=true`](/reference/query-languages/esql/directives/set.md#esql-exemplars), a `PROMQL` query
returns the exemplars of the series its selectors select instead of its result. The metric names and label matchers
of the selectors and the evaluated time range of the query select the exemplars. Only the exemplars that influenced
the metric values are returned. For example, for a selector with `offset 1h`, these are exemplars older than one hour.
For how exemplars are found, the returned columns, and the limitations, refer to
[Query exemplars](/reference/query-languages/esql/commands/ts.md#esql-ts-exemplars).

### Implicit range selectors [esql-promql-implicit-range-selectors]

In standard {{promql}}, functions like `rate` require a range selector: `rate(http_requests_total[5m])`.
The `PROMQL` command allows omitting the range selector entirely. When the range selector is absent, the window is
determined automatically as `max(step, scrape_interval)`.
For example: `PROMQL scrape_interval=15s http_rate=(sum(rate(http_requests_total)))`.

An implicit window adapts to the time range and step. A fixed window doesn't: when it's shorter than the step,
such as `[5m]` with a step of `1h`, each step only reflects the last 5 minutes and ignores the samples in between.
A fixed window is only useful when you need exactly that window, such as the rate over the last 5 minutes.

### Time range durations [esql-promql-time-range-durations]

{applies_to}`stack: ga 9.6` {applies_to}`serverless: ga`

A duration, such as in a range selector, can be the difference of two RFC 3339 timestamp parameters. For example,
`[?_tend - ?_tstart]` spans the time range of the date picker in Kibana.

### Label parameters [esql-promql-label-parameters]

{applies_to}`stack: ga 9.6` {applies_to}`serverless: ga`

A label name in a label list, such as `by (...)` or `on (...)`, can be a named or positional
[identifier parameter](/reference/query-languages/esql/esql-rest.md#esql-rest-identifier-params), such as `??label` or `??1`.
For example, with `"params": [{"label": "instance"}]`, this query returns request rates per `instance`:

```esql
PROMQL index=metrics-* step=1m http_rate=(sum by (??label) (rate(http_requests_total[5m])))
```

Each parameter holds one label name. Anonymous `??` parameters aren't supported in a label list.

## Best practices [esql-promql-best-practices]

% This section serves both human readers and AI agents that write PROMQL queries.
% Only add a practice that a reader who already understands the command would still benefit from,
% and state the user-facing reason (performance, stable results, correct semantics).
% Don't add warnings against mistakes only a confused writer would make, or restate facts
% documented elsewhere on this page. Put those facts in the relevant reference section instead.

- Set `index` explicitly instead of relying on the `metrics-*` default, to narrow the data scanned.
- Omit range selectors, also when porting a {{prom}} query: write `rate(http_requests_total)` instead of
  `rate(http_requests_total[5m])`, so the window adapts to the time range and step.
  Refer to [Implicit range selectors](#esql-promql-implicit-range-selectors).
  The exception is a value over the whole time range. Refer to [Single-value results](#esql-promql-single-value).
- Name the result, such as `http_rate=(...)`. Otherwise, the value column is named after the expression text,
  which changes whenever the expression is reformatted, so later commands can't reliably reference it.
- Match the function to the metric type: use `rate`, `irate`, or `increase` for counters, and functions such as
  `avg_over_time` or `max_over_time`, or the raw metric, for gauges.
  For native histograms, use `increase` instead of `rate`, and wrap the result in a histogram function, such as
  `histogram_quantile(0.99, sum by (job) (increase(http_request_duration_seconds)))`.
- In Kibana, omit `start` and `end` so the query follows the date picker. Elsewhere, set `start` and `end`
  explicitly, rather than only `step`, which covers all data in the index.
- Filter by labels in the {{promql}} selector, such as `network.cost{cluster!="prod"}`, rather than with `WHERE`
  after `PROMQL`. Selector filters reduce the data read, and a later `WHERE` doesn't.

### Single-value results [esql-promql-single-value]

A range query returns a value for every step. To get a single value per series, such as for a metric or gauge chart
or a ranking, use an [instant query](#esql-promql-instant-query). In Kibana, set `time=?_tend` to evaluate the
expression at the end of the time range of the date picker
(refer to [time range parameters](docs-content://explore-analyze/query-filter/languages/esql-kibana.md)).

- For the current value, such as the current request rate, omit the range selector:

  ```esql
  PROMQL index=metrics-generic.prometheus-* time=?_tend http_rate=(sum(rate(http_requests_total)))
  ```

- For a value over the whole time range, such as the total number of requests, use a range selector that spans the
  time range, `[?_tend - ?_tstart]` {applies_to}`stack: ga 9.6` {applies_to}`serverless: ga`:

  ```esql
  PROMQL index=metrics-generic.prometheus-* time=?_tend
    total_requests=(sum(increase(http_requests_total[?_tend - ?_tstart])))
  ```

  This is also how to port a Grafana query that uses the `$__range` variable, or its `$__range_s` and
  `$__range_ms` variants: replace the range selector, such as `[$__range]` or `[${__range_s}s]`, with
  `[?_tend - ?_tstart]`, and set `time=?_tend`.
  Refer to [Time range durations](#esql-promql-time-range-durations).

## Examples

### Fully adaptive query

Rely on Kibana's date picker for the time range, and let `step` and range selectors be inferred automatically:

```esql
PROMQL index=metrics-generic.prometheus-* http_rate=(sum(rate(http_requests_total)))
```

This is the recommended pattern for Kibana dashboards. The query responds to the date picker, adjusts the step size
to the selected time range, and sizes the range selector window accordingly.

### Instant query [esql-promql-instant-query]

{applies_to}`stack: ga 9.5` {applies_to}`serverless: ga`

Evaluate the expression once, for example to get the current value of a metric:

```esql
PROMQL index=metrics-generic.prometheus-*
  time="2026-04-01T01:00:00Z"
  http_rate=(sum(rate(http_requests_total)))
```

### Cross-series aggregation by label

::::{include} ../examples/k8s-timeseries-promql.csv-spec/cross_series_grouping_on_mapped_label.md
::::

### Label filtering with named result

::::{include} ../examples/k8s-timeseries-promql.csv-spec/not_equals_filter.md
::::

### Post-processing with {{esql}}

Pipe {{promql}} results into {{esql}} commands for further aggregation:

::::{include} ../examples/k8s-timeseries-promql.csv-spec/post_processing_stats_by_cluster.md
::::

### Ad-hoc query with inferred step

For queries outside Kibana, set `start` and `end` explicitly. The step and range selector are still inferred
automatically from the time range and the default `buckets` count:

```esql
PROMQL index=metrics-generic.prometheus-*
  start="2026-04-01T00:00:00Z"
  end="2026-04-01T01:00:00Z"
  http_rate=(sum(rate(http_requests_total)))
```

### Enrich with a lookup

Join {{promql}} results with external data using {{esql}} commands:

```esql
PROMQL index=metrics-generic.prometheus-*
  http_rate=(sum by (instance) (rate(http_requests_total)))
| LOOKUP JOIN instance_metadata ON instance
```

## {{prom}} compatibility [esql-prometheus-compatibility]

This section lists the differences from {{prom}} 3.x.

:::{include} ../../../../promql/_snippets/compatibility/basics.md
:::

:::{include} ../../../../promql/_snippets/compatibility/operators.md
:::

### Functions [esql-prometheus-compatibility-functions]

:::{include} ../../../../promql/_snippets/compatibility/functions.md
:::

