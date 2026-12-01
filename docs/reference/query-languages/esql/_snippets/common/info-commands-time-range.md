```{applies_to}
stack: ga 9.7.0
serverless: ga
```

`METRICS_INFO` and `TS_INFO` read every time series in their time range, so they get slower as the time range gets
wider. By default, they read at most the most recent day of data:

- If the request has a [Query DSL filter](/reference/query-languages/esql/esql-rest.md#esql-rest-filtering) with a
  range on `@timestamp` that has a lower and an upper bound, they read the most recent day of that range. A range of
  one day or less is read in full.
- Otherwise, they read the day that ends when the query runs.

Only the `filter` of the request sets the time range, for example the time picker in {{kib}}. A
[`WHERE`](/reference/query-languages/esql/commands/where.md) on `@timestamp` in the query filters the data that is
read, but doesn't move the time range. A query that selects a time range more than a day old with `WHERE` alone
returns no rows.

When the time range is narrowed, the response includes this warning:

```text
METRICS_INFO and TS_INFO are limited to the most recent [1d]
```

To read older data, send the time range in the `filter` of the request:

```console
POST /_query
{
  "query": "TS k8s | METRICS_INFO",
  "filter": {
    "range": {
      "@timestamp": {
        "gte": "2024-05-10T00:00:00Z",
        "lte": "2024-05-10T12:00:00Z"
      }
    }
  }
}
```
% TEST[skip:no index]

The limit also applies to the [metadata and discovery endpoints](/reference/query-languages/promql/promql-http-api.md#promql-http-api-metadata)
of the {{prom}}-compatible HTTP API, which are built on these commands. There, the time range is the one between the
`start` and `end` parameters.

{applies_to}`serverless: unavailable` To read more than a day at a time, change the limit with the
`esql.query.metrics_info_max_time_range` dynamic cluster setting. It takes a time value such as `12h` or `7d`, and `-1`
removes the limit:

```console
PUT /_cluster/settings
{
  "persistent": {
    "esql.query.metrics_info_max_time_range": "7d"
  }
}
```
% TEST[skip:changes a cluster setting]
