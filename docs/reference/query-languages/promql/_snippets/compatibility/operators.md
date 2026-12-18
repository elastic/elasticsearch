% Section of prometheus-compatibility.md, also included in the PROMQL command page. The command page is copied
% verbatim into the context of agents: Kibana's ES|QL generation docs (esql_docs/esql-promql.txt) and the
% elasticsearch-esql agent skill (references/promql-command.md).
% Headings follow https://prometheus.io/docs/prometheus/latest/querying/operators/.
% Rows are numbered across all snippets in _snippets/compatibility/, in page order. A row without a version badge
% applies to every version. "Not supported yet" columns: # | Construct | Example | Workaround | Issue.
% "Behaves differently" columns: # | Construct | Example | Elasticsearch | Prometheus | Issue.

Sections follow [Operators](https://prometheus.io/docs/prometheus/latest/querying/operators/) in the {{prom}} documentation.
Each [operator reference entry](/reference/query-languages/promql/operators.md) lists further differences.

### Binary operators [prometheus-compatibility-binary-operators]

#### Arithmetic binary operators [prometheus-compatibility-arithmetic-binary-operators]

**Supported**

`+`, `-`, `*`, `/`, `%`, and `^` between scalars, between an instant vector and a scalar, such as `rate(x[5m]) * 60`, and between two instant vectors.
[Vector matching](#prometheus-compatibility-vector-matching) lists which pairs of instant vectors match.

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 21 | Native histogram operands {applies_to}`stack: ga 9.5+` {applies_to}`serverless: ga` | `h * 2`, `h1 + h2` | - | [#152263]({{es-issue}}152263) |
:::

#### Trigonometric binary operators [prometheus-compatibility-trigonometric-binary-operators]

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 22 | `atan2` | `x atan2 y` | - | [#164153]({{es-issue}}164153) |
:::

#### Comparison binary operators [prometheus-compatibility-comparison-binary-operators]

**Supported**

`==`, `!=`, `>`, `<`, `>=`, and `<=` between an instant vector and a number, such as `rate(x[5m]) > 100`, with or without `bool`, such as `x > bool 100`.

{applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga` Between two aggregated instant vectors with `on(...)` or `ignoring(...)`, such as `sum by (job) (x) > on(job) sum by (job) (y)`, with or without `bool`, also inside another expression.

{applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` `==`, `!=`, `>`, `<`, `>=`, and `<=` between two instant vectors, such as `x > y`, with a scalar as the first operand, such as `100 < x` or `100 > bool x`, with a computed scalar as the second, such as `x > time()` or `x > scalar(y)`, and inside another expression, such as `(x > 100) + 1` or `count(x > 100)`.

#### Logical/set binary operators [prometheus-compatibility-logical-set-binary-operators]

**Supported**

{applies_to}`stack: ga 9.5+` {applies_to}`serverless: ga` `or` between instant vectors, such as `rate(a[5m]) or rate(b[5m])`.
An `or` chain takes at most 8 operands by default.

{applies_to}`stack: ga 9.6+` Change the limit with the [`esql.query.max_branch_count_per_merge`](/reference/elasticsearch/configuration-reference/esql-settings.md#esql-query-max-branch-count-per-merge) cluster setting.

{applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` `and` and `unless`, such as `a and on(job) b` and `a unless b`, `or` with `on(...)` or `ignoring(...)`, such as `a or on(job) b`, and `or` inside another expression, such as `(sum(a) or sum(b)) * 2` or `count(a or b)`. A nested `or` that reads one of its operands twice counts the copies toward the same limit.

### Vector matching [prometheus-compatibility-vector-matching]

**Supported**

Arithmetic between unaggregated metrics stored together in the same time series, such as `network.bytes_in / network.connections`, without explicit vector matching modifiers.

Arithmetic between operands aggregated without grouping, such as `sum(a) / sum(b)`.

{applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga` One-to-one, many-to-one, and one-to-many matching between operands aggregated with `by(...)`, including `on`, `ignoring`, `group_left`, and `group_right`.
For example: `sum by (instance) (a) / on(instance) sum by (instance) (b)`.

{applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` A number operand with empty `on()` or `ignoring()` matching, such as `a + on() 2`. Like {{prom}}, {{es}} drops the empty matching and computes `a + 2`.

{applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` Matching between any two instant vectors, whether aggregated or not and whether aggregated alike or differently, such as `a / b`, `sum(a) / b`, or `topk(2, a) * b`. Different metrics match on their other labels, as in {{prom}}. `on`, `ignoring`, `group_left`, and `group_right` work on operands that are not aggregated, such as `a / on(instance) b`, and on operands that call `label_replace` or `label_join`. Operands can read different `offset`s, such as `rate(x[5m]) / rate(x[5m] offset 1h)`, or aggregate in nested levels, such as `count(count by (pod) (a)) / sum(b)`. A series that matches several on a "one" side fails the query, as in {{prom}}.

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 23 | `fill()`, `fill_left()`, and `fill_right()` ({{prom}}: `promql-binop-fill-modifiers` feature flag) | `a + fill(0) b` | - | [#164223]({{es-issue}}164223) |
:::

**Behaves differently**

:::{table}
:widths: 1-3-2-3-2-1

| # | Construct | Example | {{es}} | {{prom}} | Issue |
|---|---|---|---|---|---|
| 24 | Different unaggregated metrics stored as separate series {applies_to}`stack: preview =9.4, ga =9.5` | `a / b` | No results | Series matched on their other labels | [#158184]({{es-issue}}158184) |
:::

### Aggregation operators [prometheus-compatibility-aggregation-operators]

**Supported**

- `sum`, `avg`, `min`, `max`, `count`, `quantile`, `stddev`, and `stdvar`, with `by(...)`, `without(...)`, or no grouping.
- {applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga` `topk`, `bottomk`, `limitk`, and `limit_ratio`.
- {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` `topk`, `bottomk`, `limitk`, and `limit_ratio` with `without(...)`, such as `topk without (instance) (1, x)`. `without(...)` over another `without(...)`, such as `sum without (pod) (max without (container) (x))`, and `without(...)` as an operand, such as `sum without (method) (x) * 2`.
- {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` `count_values`, with `by(...)` or no grouping, such as `count_values("version", build_version)`.

**Not supported yet**

:::{table}
:widths: 1-4-3-3-1

| # | Construct | Example | Workaround | Issue |
|---|---|---|---|---|
| 25 | `group` | `group by (job) (x)` | - | [#164009]({{es-issue}}164009) |
| 26 | `count_values` on native histograms {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` | `count_values("v", h)` | - | [#152263]({{es-issue}}152263) |
| 27 | `or` between `count_values` and a vector whose label of the same name is mapped as a type other than `keyword` {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` | `sum by (shard) (x) or count_values("shard", x)`, where `shard` is a `long` field | - | - |
| 28 | `count_values` with `without(...)` | `count_values without (instance) ("v", x)` | Use `by(...)` | [#157671]({{es-issue}}157671) |
| 29 | Parameter that isn't a number literal | `topk(scalar(a), b)`, `quantile(scalar(a), b)` | Use a number | [#164225]({{es-issue}}164225) |
| 30 | Grouping by a label named `step`, or a `count_values` label named `step`, `_timeseries`, or with the same name as the value column (set by `name=(...)`) | `sum by (step) (x)`, `count_values("step", x)`, `value=(count_values("value", x))` | `step`, `_timeseries`, and the value column are output columns of the `PROMQL` command | - |
| 31 | Grouping by `__name__` over an `or` of different metrics where no index maps `__name__` {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` | `sum by (__name__) (a or b)` | - | - |
| 32 | A value column name that starts with `$prom_` {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` | `` `$prom_x`=(sum(x)) `` | The `PROMQL` command reserves these names for the columns it derives. Pick another name | - |
:::

**Behaves differently**

:::{table}
:widths: 1-3-2-3-2-1

| # | Construct | Example | {{es}} | {{prom}} | Issue |
|---|---|---|---|---|---|
| 33 | `quantile` | `quantile(0.9, x)` | Approximate, using t-digest | Exact, with linear interpolation | - |
| 34 | `limitk`, `limit_ratio` {applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga` | `limitk(10, x)` | A different, equally valid subset | A deterministic pseudo-random subset, with the `promql-experimental-functions` feature flag | - |
:::
