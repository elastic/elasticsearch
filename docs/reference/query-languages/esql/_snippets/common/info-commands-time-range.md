```{applies_to}
stack: ga 9.7.0
serverless: ga
```

`METRICS_INFO` and `TS_INFO` read every time series in their time range, so they get slower as the time range gets
wider. By default, they read at most the most recent day of the time range that the request asks for. The time range
comes from:

- A [`WHERE`](/reference/query-languages/esql/commands/where.md) on `@timestamp` ahead of the command.
- A range on `@timestamp` in the [Query DSL filter](/reference/query-languages/esql/esql-rest.md#esql-rest-filtering)
  of the request, for example the time picker in {{kib}}.

If the request has both, the time range is what both allow. A time range of one day or less is read in full. From a
wider one, the commands read the most recent day:

- If the time range ends in the past, the day before its end.
- If the time range has no end or ends in the future, or if the request has no time range, the day before the query
  runs.

When the time range is narrowed, the response includes this warning:

```text
METRICS_INFO and TS_INFO are limited to the most recent [1d]
```

To read older data, select a time range of up to a day:

```esql
TS k8s
| WHERE @timestamp >= "2024-05-10T00:00:00Z" AND @timestamp <= "2024-05-10T12:00:00Z"
| METRICS_INFO
```

The limit also applies to the metadata and discovery endpoints
of the {{prom}}-compatible HTTP API that are built on these commands:

- [Series]({{es-apis}}operation/operation-prometheus-series),
  [label names]({{es-apis}}operation/operation-prometheus-labels), and
  [label values]({{es-apis}}operation/operation-prometheus-label-values) for the `__name__`
  label: the time range is the one between the `start` and `end` parameters. The values of other labels are not limited.
- [Metric metadata]({{es-apis}}operation/operation-prometheus-metadata): the
  endpoint takes no time range and looks back 24 hours, so only a limit below 24 hours shortens what it reads.

For {{serverless-short}}, refer to [{{prom}} APIs]({{es-serverless-apis}}group/endpoint-prometheus).

{applies_to}`serverless: unavailable` To read more than a day at a time, change the limit with the
[`esql.query.metrics_info_max_time_range`](/reference/elasticsearch/configuration-reference/esql-settings.md#esql-query-metrics-info-max-time-range) dynamic cluster setting. It takes a time value such as `12h` or `7d`, and `-1`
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
