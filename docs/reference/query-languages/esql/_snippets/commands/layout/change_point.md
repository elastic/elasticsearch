```yaml {applies_to}
serverless: ga
stack: preview =9.1, ga 9.2+
```

:::{note}
The `CHANGE_POINT` command requires a [platinum license](https://www.elastic.co/subscriptions).
:::

`CHANGE_POINT` detects spikes, dips, and change points in a metric.

## Syntax

::::{applies-switch}

:::{applies-item} { stack: ga 9.2+, "serverless": "ga"}
```esql
CHANGE_POINT value [ON key] [AS type_name, pvalue_name]
```
:::

:::{applies-item} { "stack": "ga 9.5", "serverless": "ga" }
```esql
CHANGE_POINT value [ON key] [AS type_name, pvalue_name] [BY grouping_expression1[, ..., grouping_expressionN]]
```
:::

::::


## Parameters

`value`
:   The column with the metric in which you want to detect a change point.

`key`
:   The column with the key to order the values by. `CHANGE_POINT` orders by this column, so a preceding `SORT` is optional.
    The output is sorted by the key, ascending, so add a `SORT` after `CHANGE_POINT` only when you need another order.
    If you omit `ON`, `@timestamp` is used. If the table has no `@timestamp` column, for example after a `STATS` that groups by a named bucket, the query fails with an unknown column error.

    {applies_to}`stack: ga 9.5` {applies_to}`serverless: ga` With `BY`, the output is sorted by the `BY` columns first, then by the key.

`group` {applies_to}`stack: ga 9.5` {applies_to}`serverless: ga`
:   The column to group values by. When specified, change point detection is performed independently for each group.

`type_name`
:   The name of the output column with the change point type. If not specified, `type` is used.

`pvalue_name`
:   The name of the output column with the p-value that indicates how extreme the change point is. If not specified, `pvalue` is used.

## Description

`CHANGE_POINT` detects spikes, dips, and change points in a metric. The command adds columns to
the table with the change point type and p-value, that indicates how extreme the change point is
(lower values indicate greater changes).

The possible change point types are:
* `dip`: a significant dip occurs at this change point
* `distribution_change`: the overall distribution of the values has changed significantly
* `spike`: a significant spike occurs at this point
* `step_change`: the change indicates a statistically significant step up or down in value distribution
* `trend_change`: there is an overall trend change occurring at this point

::::{note}
There must be at least 22 values for change point detection. Any values beyond the first 1,000 are ignored.

When a `BY` clause is provided, these rules apply per group. {applies_to}`stack: ga 9.5` {applies_to}`serverless: ga`
::::

## Examples

The following example detects a spike in aggregated data. [`STATS`](/reference/query-languages/esql/commands/stats-by.md) doesn't keep `@timestamp` here, so the example names the [`BUCKET`](/reference/query-languages/esql/functions-operators/grouping-functions/bucket.md) column and passes that name to `ON`:

:::{include} ../../generated/x-pack-esql/commands/examples/change_point.csv-spec/changePointForDocsAfterStats.md
:::

{applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga` `BUCKET` returns only buckets that contain documents. To count minutes with no events as zero, use the range form of `BUCKET` with the `include_empty_buckets` option, and replace the `null` sums of the empty buckets with `0` using [`COALESCE`](/reference/query-languages/esql/functions-operators/conditional-functions-and-expressions/coalesce.md):

:::{include} ../../generated/x-pack-esql/commands/examples/change_point.csv-spec/changePointForDocsEmptyBuckets.md
:::

The following example detects a step change in a metric:

:::{include} ../../generated/x-pack-esql/commands/examples/change_point.csv-spec/changePointForDocs.md
:::

The following example detects two step changes in a metric: {applies_to}`stack: ga 9.6` {applies_to}`serverless: ga`

:::{include} ../../generated/x-pack-esql/commands/examples/change_point.csv-spec/changePointForDocsMultipleChanges.md
:::

The following example detects a step change independently for each group: {applies_to}`stack: ga 9.5` {applies_to}`serverless: ga`

:::{include} ../../generated/x-pack-esql/commands/examples/change_point.csv-spec/changePointForDocsByGroup.md
:::

The following example detects two step changes independently for each group: {applies_to}`stack: ga 9.6` {applies_to}`serverless: ga`

:::{include} ../../generated/x-pack-esql/commands/examples/change_point.csv-spec/changePointForDocsByGroupMultipleChanges.md
:::
