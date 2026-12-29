% Section of prometheus-compatibility.md, also included in the PROMQL command page. The command page is copied
% verbatim into the context of agents: Kibana's ES|QL generation docs (esql_docs/esql-promql.txt) and the
% elasticsearch-esql agent skill (references/promql-command.md).
% Headings follow https://prometheus.io/docs/prometheus/latest/querying/basics/.
% Rows are numbered across all snippets in _snippets/compatibility/, in page order. A row without a version badge
% applies to every version. "Not supported yet" columns: # | Construct | Example | Workaround | Issue.
% "Behaves differently" columns: # | Construct | Example | Elasticsearch | Prometheus | Issue.

Sections follow [Querying basics](https://prometheus.io/docs/prometheus/latest/querying/basics/) in the {{prom}} documentation.

### Histograms [prometheus-compatibility-histograms]

In the examples on this page, `h` is a native histogram metric.

**Supported**

{applies_to}`stack: ga 9.5+` {applies_to}`serverless: ga` Native histograms, stored as `exponential_histogram` fields.
`histogram_quantile`, `histogram_count`, `histogram_sum`, `histogram_avg`, `increase`, and `sum` support them, such as `histogram_quantile(0.9, sum by (job) (increase(h[5m])))`.

{applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga` `histogram_fraction` and `changes` support them too.

Classic histograms, stored as `_bucket` series with an `le` label, such as `histogram_quantile(0.9, sum by (le) (rate(x_bucket[5m])))`.

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 1 | Native histogram as the result {applies_to}`stack: ga 9.5+` {applies_to}`serverless: ga` | `h`, `increase(h[5m])` | Wrap it in a histogram function, such as `histogram_count` | [#152263]({{es-issue}}152263) |
:::

### Range vector [prometheus-compatibility-range-vector]

**Supported**

Range vectors as function arguments, such as `rate(x[5m])`.
In the `PROMQL` command, the range can be left out, such as `rate(x)`.
Refer to [Implicit range selectors](/reference/query-languages/esql/commands/promql.md#esql-promql-implicit-range-selectors).

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 2 | Range vector as the result of an instant query | `x[5m]` | - | [#164220]({{es-issue}}164220) |
:::

### Literals [prometheus-compatibility-literals]

**Supported**

String literals in single quotes, double quotes, or backticks.
Float literals, including scientific notation, hexadecimal, `Inf`, and `NaN`, such as `1e3` and `0x1f`.
Time durations, such as `1h30m`, and duration arithmetic, such as `x[5m + 1m]`.

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 3 | `step()`, `range()`, `min_of()`, and `max_of()` in a duration ({{prom}}: `promql-duration-expr` feature flag) | `x[step()]`, `x[min_of(5m, step())]` | Use a fixed duration | [#164221]({{es-issue}}164221) |
:::

### Time series selectors [prometheus-compatibility-time-series-selectors]

#### Instant vector selectors [prometheus-compatibility-instant-vector-selectors]

**Supported**

A metric name with the label matchers `=`, `!=`, `=~`, and `!~`, such as `http_requests_total{job="api", code=~"5.."}`.

{applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` The regex of `=~` and `!~` in RE2 syntax, as in {{prom}}, such as `http_requests_total{code=~"\\d{3}"}` and `http_requests_total{path=~"(?i)/api/.*"}`. While the cluster has nodes on an earlier version, or a remote cluster the query reads does, a matcher is rejected if both of the following are true, even when every queried shard is on an upgraded node:

- It still needs a regex after rewriting.
- Lucene regexp syntax reads it differently, as with `(?i)/api/.*`.

A regex is matched with an automaton, within the limits listed in **Not supported yet**. Requests coordinated by a node on an earlier version still use Lucene regexp syntax.

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 4 | Selector without a metric name | `{job="api"}` | - | [#146977]({{es-issue}}146977) |
| 5 | Regex matcher on `__name__` | `{__name__=~"node_.*"}` | Combine the metrics with `or`: `node_cpu or node_mem` | [#146977]({{es-issue}}146977) |
| 6 | In a regex matcher, a capture group name used twice, a long or lowercase Unicode class name, or a `{` that starts no count followed by a repetition {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` | `up{l=~"(?P<n>a)(?P<n>b)"}`, `up{l=~"\\p{Letter}"}`, `up{l=~"x{*"}` | Use distinct group names, short class names such as `\\p{L}`, and `\\{` | - |
| 7 | A regex matcher longer than 1,000 UTF-16 code units, where a character outside the Basic Multilingual Plane counts as two. A regex whose automaton is too large to build. A regex that runs as a query on a shard, rather than as exact matches, is also checked against that index's [`index.max_regex_length`](/reference/elasticsearch/index-settings/index-modules.md#index-max-regex-length). {{prom}} runs a regex without building one {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` | `up{l=~".*a.{20}"}` | Shorten or simplify the regex | - |
:::

**Behaves differently**

:::{table}
:widths: 1-3-2-3-2-1

| # | Construct | Example | {{es}} | {{prom}} | Issue |
|---|---|---|---|---|---|
| 8 | Negative matcher on `__name__` | `{__name__!="up", job="node"}` | {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` A client error (`400`)<br>{applies_to}`stack: ga =9.6` The series of the excluded metric, `up{job="node"}`<br>{applies_to}`stack: ga =9.5` No results | Every other matching metric | [#168132]({{es-issue}}168132) |
| 9 | Regex matcher syntax {applies_to}`stack: preview =9.4, ga 9.5-9.6` | `http_requests_total{path=~".*a~b.*"}`, `up{v=~".*<1-5>.*"}` | Lucene regexp syntax, where `~`, `&`, `@`, `"`, and `<1-5>` are operators, in a regex that is not rewritten to an exact, prefix, or suffix match | RE2 syntax, where they are literals | - |
| 10 | Unicode classes in a regex matcher {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` | `up{l=~"\\pL+"}` | The classes of Unicode 6.0 | The classes of Unicode 15.0, which hold characters added since | - |
| 11 | A backslash before a non-ASCII character in a regex matcher {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` | `up{l=~"\\é"}` | Matches `é` | Rejected | - |
| 12 | A regex matcher on a label mapped as a `keyword` with a [normalizer](/reference/elasticsearch/mapping-reference/normalizer.md) {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` | `up{l=~"[A-Z]+"}`, where `l` has a `lowercase` normalizer | A regex that is not rewritten to exact matches, as one of literal alternatives only is, is matched as written against the normalized values: `[A-Z]+` matches none of them. While the cluster has nodes on an earlier version, such a regex is matched as on those versions, in the next row, if both syntaxes read it alike, and rejected otherwise | The values as ingested. {{prom}} has no normalizers | - |
| 13 | A regex matcher on a label mapped as a `keyword` with a [normalizer](/reference/elasticsearch/mapping-reference/normalizer.md) {applies_to}`stack: preview =9.4, ga 9.5-9.6` | `up{l=~"[A-Z]+"}`, where `l` has a `lowercase` normalizer | A regex that is not rewritten to an exact, prefix, or suffix match is normalized first where it runs as a Lucene query: `[A-Z]+` matches `abc`. Where it is evaluated on loaded values instead, it is matched as written | The values as ingested. {{prom}} has no normalizers | - |
:::

#### Range vector selectors [prometheus-compatibility-range-vector-selectors]

**Supported**

A range selector with a duration, such as `x[5m]` or `x[1h30m]`.

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 14 | `anchored` and `smoothed` modifiers ({{prom}}: `promql-extended-range-selectors` feature flag) | `increase(x[5m] anchored)` | - | [#164222]({{es-issue}}164222) |
:::

#### Offset modifier [prometheus-compatibility-offset-modifier]

**Supported**

{applies_to}`stack: ga 9.5+` {applies_to}`serverless: ga` `offset` on instant and range selectors, such as `x offset 5m` and `rate(x[5m] offset 1h)`.

**Behaves differently**

:::{table}
:widths: 1-3-2-3-2-1

| # | Construct | Example | {{es}} | {{prom}} | Issue |
|---|---|---|---|---|---|
| 15 | Negative offset at the end of the query range | `x offset -5m` | No value at the last steps. Samples after the query end aren't read | Reads samples after the query end | - |
:::

#### @ modifier [prometheus-compatibility-at-modifier]

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 16 | `@` modifier | `x @ 1700000000`, `x @ end()` | - | [#164139]({{es-issue}}164139) |
:::

### Subquery [prometheus-compatibility-subquery]

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 17 | Subquery | `max_over_time(rate(x[5m])[1h:1m])` | - | [#164139]({{es-issue}}164139) |
:::

### Gotchas [prometheus-compatibility-gotchas]

#### Staleness [prometheus-compatibility-staleness]

**Supported**

A selector without a range, such as `http_requests_total`, returns the latest sample of each series within the lookback window at each evaluation time.

**Behaves differently**

:::{table}
:widths: 1-3-2-3-2-1

| # | Construct | Example | {{es}} | {{prom}} | Issue |
|---|---|---|---|---|---|
| 18 | Lookback in instant queries | `/api/v1/query` | Five minutes, fixed | Five minutes by default, configurable with `lookback_delta` | [#149939]({{es-issue}}149939) |
| 19 | Lookback in range queries | `/api/v1/query_range` | One `step`. A series disappears at the first step without its own sample | Five minutes. The last sample repeats until then | - |
| 20 | Staleness markers | - | Ignored. A series disappears once its samples leave the lookback window | A series disappears at its staleness marker | - |
:::
