---
description: Prometheus-compatible HTTP endpoints for PromQL queries and metric discovery against time series data in Elasticsearch.
navigation_title: HTTP API
applies_to:
  stack: preview 9.4, ga 9.5
  serverless: ga
products:
  - id: elasticsearch
---

# {{promql}} HTTP API [promql-http-api]

These endpoints run under the `/_prometheus/` prefix.
They are intended for {{prom}}-compatible tooling such as Grafana data sources, autocompletion, variable queries, and similar clients.
To connect Grafana to {{es}}, refer to [Use {{es}} as a {{prom}} data source in Grafana](promql-grafana.md).

These APIs only consider metric data stored in indices with `index.mode: time_series`, such as [time series data streams](docs-content://manage-data/data-store/data-streams/time-series-data-stream-tsds.md) (TSDS).

## Index scoping [promql-http-api-index-scope]

Every path has two forms:

- Cluster default: `/_prometheus/api/v1/<path>`
- Explicit index expression: `/_prometheus/{index}/api/v1/<path>`

The `{index}` segment is an {{es}} index expression (for example, `metrics-generic.prometheus-*`) that restricts which indices are considered in the query.
Index aliases are also accepted; when using an alias, API key privileges must be granted on the alias name, not the underlying index names.
This can reduce latency on clusters that contain many large time series data streams when you query a subset of indices.

When you omit `{index}` in the path, qualifying indices are identified through the default index expression `metrics-*`.

## Query endpoints [promql-http-api-query-endpoints]

These endpoints mirror the {{prom}} [range query](https://prometheus.io/docs/prometheus/latest/querying/api/#range-queries), [instant query](https://prometheus.io/docs/prometheus/latest/querying/api/#instant-queries), and [exemplar query](https://prometheus.io/docs/prometheus/latest/querying/api/#querying-exemplars) APIs.

### Range query [promql-http-api-query-range]

`GET  /_prometheus/api/v1/query_range`\
`POST /_prometheus/api/v1/query_range`\
`GET  /_prometheus/{index}/api/v1/query_range`\
`POST /_prometheus/{index}/api/v1/query_range`

This endpoint evaluates a {{promql}} expression over a time window and returns matrix data (`resultType: "matrix"`).

| Parameter | Required | Description |
| --- | --- | --- |
| `query` | Yes | {{promql}} expression |
| `start` | Yes | Range start, [Timestamp](#promql-http-api-param-timestamp) |
| `end` | Yes | Range end, [Timestamp](#promql-http-api-param-timestamp) |
| `step` | Yes | Resolution between samples, [Step width](#promql-http-api-param-step) |
| `limit` | No (default: `0`) | Maximum number of series returned, [`limit`](#promql-http-api-limit) |
| `timeout` | No (default: [`xpack.prometheus.query.timeout`](#promql-http-api-timeout)) | Evaluation timeout, [Duration](#promql-http-api-timeout). Capped by `xpack.prometheus.query.timeout` |

The `lookback_delta` and `stats` parameters are not supported yet (refer to [Differences from {{prom}}](#promql-http-api-differences)).

### Instant query [promql-http-api-query-instant]

`GET  /_prometheus/api/v1/query`\
`POST /_prometheus/api/v1/query`\
`GET  /_prometheus/{index}/api/v1/query`\
`POST /_prometheus/{index}/api/v1/query`

This endpoint evaluates at a single instant and returns vector data (`resultType: "vector"`).

| Parameter | Required | Description |
| --- | --- | --- |
| `query` | Yes | {{promql}} expression |
| `time` | No (default: now) | Evaluation instant, [Timestamp](#promql-http-api-param-timestamp). Selectors look back five minutes for the latest sample (refer to [Staleness](prometheus-compatibility.md#prometheus-compatibility-staleness)) |
| `limit` | No (default: `0`) | Maximum number of series returned, [`limit`](#promql-http-api-limit) |
| `timeout` | No (default: [`xpack.prometheus.query.timeout`](#promql-http-api-timeout)) | Evaluation timeout, [Duration](#promql-http-api-timeout). Capped by `xpack.prometheus.query.timeout` |

The `lookback_delta` and `stats` parameters are not supported yet (refer to [Differences from {{prom}}](#promql-http-api-differences)).

### Exemplar query [promql-http-api-query-exemplars]

{applies_to}`stack: preview 9.7` {applies_to}`serverless: preview`

`GET  /_prometheus/api/v1/query_exemplars`\
`POST /_prometheus/api/v1/query_exemplars`\
`GET  /_prometheus/{index}/api/v1/query_exemplars`\
`POST /_prometheus/{index}/api/v1/query_exemplars`

This endpoint returns the exemplars of the series that the selectors of a {{promql}} expression select within a time range, grouped by series.
It accepts the same expressions as the [range query](#promql-http-api-query-range) endpoint.

| Parameter | Required | Description |
| --- | --- | --- |
| `query` | Yes | {{promql}} expression |
| `start` | Yes | Range start, [Timestamp](#promql-http-api-param-timestamp) |
| `end` | Yes | Range end, [Timestamp](#promql-http-api-param-timestamp) |
| `timeout` | No (default: [`xpack.prometheus.query.timeout`](#promql-http-api-timeout)) | Evaluation timeout, [Duration](#promql-http-api-timeout). Capped by `xpack.prometheus.query.timeout` |

At most the 10,000 most recent exemplars are returned (refer to [Differences from {{prom}}](#promql-http-api-differences)).

## Metadata and discovery endpoints [promql-http-api-metadata]

These entrypoints mirror the {{prom}} [metric metadata](https://prometheus.io/docs/prometheus/latest/querying/api/#querying-metric-metadata), [label-name discovery](https://prometheus.io/docs/prometheus/latest/querying/api/#getting-label-names), [label-value queries](https://prometheus.io/docs/prometheus/latest/querying/api/#querying-label-values), and [series discovery by matchers](https://prometheus.io/docs/prometheus/latest/querying/api/#finding-series-by-label-matchers) APIs so UIs can browse metrics, build [time series selectors](https://prometheus.io/docs/prometheus/latest/querying/basics/#time-series-selectors), and populate template variables.

{applies_to}`stack: ga 9.7` {applies_to}`serverless: ga` The [label names](#promql-http-api-labels) and [series](#promql-http-api-series) endpoints, and the [label values](#promql-http-api-label-values) endpoint for the `__name__` label, read at most one day of data by default. If `start` and `end` are more than a day apart, they read the most recent day of that range, and the response says so in its `warnings`, for example `series are limited to the most recent [1d] of the time range`. This is the [time range limit](/reference/query-languages/esql/commands/metrics-info.md#esql-metrics-info-time-range) of the {{esql}} `METRICS_INFO` and `TS_INFO` commands that these endpoints are built on. {applies_to}`serverless: unavailable` The `esql.query.metrics_info_max_time_range` cluster setting changes the limit. A value below 24 hours also shortens the lookback of the [metric metadata](#promql-http-api-metadata-endpoint) endpoint.

### Label names [promql-http-api-labels]

`GET  /_prometheus/api/v1/labels`\
`POST /_prometheus/api/v1/labels`\
`GET  /_prometheus/{index}/api/v1/labels`\
`POST /_prometheus/{index}/api/v1/labels`

This endpoint returns sorted label names present on matching series.
`match[]` is not required. If you omit every `match[]`, results are still limited to the `start` and `end` time range.

| Parameter | Required | Description |
| --- | --- | --- |
| `match[]` | No (default: no selectors) | Optional repeated [selectors](#promql-http-api-param-match) (for example, `match[]=up{job="prometheus"}`). Omit all to return label names for every series in the selected time window |
| `start` | No (default: 24h before `end`) | Start of time range, [Timestamp](#promql-http-api-param-timestamp) |
| `end` | No (default: now) | End of time range, [Timestamp](#promql-http-api-param-timestamp) |
| `limit` | No (default: `0`) | Maximum number of label names in the response, [`limit`](#promql-http-api-limit) |

### Label values [promql-http-api-label-values]

`GET /_prometheus/api/v1/label/{name}/values`\
`GET /_prometheus/{index}/api/v1/label/{name}/values`

This endpoint returns sorted, deduplicated values for one label.
`match[]` is not required. If you omit every `match[]`, results are still limited to the `start` and `end` time range.
Label names can use OpenMetrics `U__` encoding for characters that are not valid in {{prom}} label names. The server decodes them before matching series.

| Parameter | Required | Description |
| --- | --- | --- |
| `match[]` | No (default: no selectors) | Optional repeated [selectors](#promql-http-api-param-match). Same semantics as [`labels`](#promql-http-api-labels) |
| `start` | No (default: 24h before `end`) | Start of time range, [Timestamp](#promql-http-api-param-timestamp) |
| `end` | No (default: now) | End of time range, [Timestamp](#promql-http-api-param-timestamp) |
| `limit` | No (default: `0`) | Maximum number of values returned for this label, [`limit`](#promql-http-api-limit) |

Unknown label names are returned as an empty successful result (`data: []`), matching typical {{prom}} client expectations.

### Series [promql-http-api-series]

`GET  /_prometheus/api/v1/series`\
`POST /_prometheus/api/v1/series`\
`GET  /_prometheus/{index}/api/v1/series`\
`POST /_prometheus/{index}/api/v1/series`

This endpoint returns the set of series matching the given selectors.
At least one `match[]` parameter is required.

| Parameter | Required | Description |
| --- | --- | --- |
| `match[]` | Yes (at least one) | Repeated [selectors](#promql-http-api-param-match) |
| `start` | No (default: 24h before `end`) | Start of time range, [Timestamp](#promql-http-api-param-timestamp) |
| `end` | No (default: now) | End of time range, [Timestamp](#promql-http-api-param-timestamp) |
| `limit` | No (default: `0`) | Maximum number of series in the response, [`limit`](#promql-http-api-limit) |

### Metric metadata [promql-http-api-metadata-endpoint]

{applies_to}`stack: preview 9.5` {applies_to}`stack: ga 9.5`

`GET /_prometheus/api/v1/metadata`\
`GET /_prometheus/{index}/api/v1/metadata`

This endpoint returns metric-level information such as type, help, and unit, analogous to {{prom}} `TYPE`, `HELP`, and `UNIT` lines.

The `help` field is always an empty string (refer to [Differences from {{prom}}](#promql-http-api-differences)).

| Parameter | Required | Description |
| --- | --- | --- |
| `metric` | No (default: all metrics in lookback) | Restrict to a single metric name |
| `limit` | No (default: `0`) | Maximum number of distinct metrics in the response, [`limit`](#promql-http-api-limit) |
| `limit_per_metric` | No (default: `0`) | Maximum number of metadata entries returned per metric, [`limit`](#promql-http-api-limit) |

The `metadata` route does not support `match[]`, `start`, or `end`.
{{es}} discovers type and unit using the {{esql}} [`METRICS_INFO`](/reference/query-languages/esql/commands/metrics-info.md) command over [time series data streams](docs-content://manage-data/data-store/data-streams/time-series-data-stream-tsds.md) (TSDS), with a fixed 24-hour lookback ending when the request runs.

## Status endpoints [promql-http-api-status]

### Build information [promql-http-api-buildinfo]

{applies_to}`stack: preview 9.5` {applies_to}`stack: ga 9.5`

`GET /_prometheus/api/v1/status/buildinfo`\
`GET /_prometheus/{index}/api/v1/status/buildinfo`

Returns build information about the {{es}} instance in the standard {{prom}} buildinfo format.
Grafana queries this endpoint to identify the backend type and determine available features.
The `{index}` segment is accepted for datasource configurations that use a scoped base URL, but it does not affect the response.

Example response:

```json
{
  "status": "success",
  "data": {
    "application": "Elasticsearch",
    "version": "9.5.0",
    "revision": "af328d7d33ae419957d8e12beec76219710760fb",
    "buildDate": "2026-05-27T22:17:45.329682193Z"
  }
}
```

## Request parameter formats [promql-http-api-parameters]

Parameter encodings match the [{{prom}} HTTP API](https://prometheus.io/docs/prometheus/latest/querying/api/). See the upstream [format overview](https://prometheus.io/docs/prometheus/latest/querying/api/#format-overview).

For `GET` requests, send parameters in the query string.
For endpoints that support `POST`, send parameters in an `application/x-www-form-urlencoded` request body.
Do not repeat a parameter in both the URL and the form body.

::::{note}
Form-encoded `POST` requests are accepted only when [security](/reference/elasticsearch/configuration-reference/security-settings.md) is enabled, [`xpack.security.http.ssl.enabled`](/reference/elasticsearch/configuration-reference/security-settings.md) is `true` on the Elasticsearch HTTP interface, and the request is authenticated (not anonymous). The check uses Elasticsearch’s own HTTP TLS setting, so deployments that terminate TLS before Elasticsearch and expose plain HTTP to the node must use `GET` with query-string parameters instead. Unauthenticated or plain-HTTP `POST` requests with `application/x-www-form-urlencoded` bodies return HTTP `406 Not Acceptable`.
::::

### Timestamps [promql-http-api-param-timestamp]

Values may be an [RFC 3339](https://www.ietf.org/rfc/rfc3339.txt) timestamp or Unix time in seconds as a numeric string, with optional fractional digits for sub-second precision. This matches {{prom}} request parsing. Sample timestamps inside JSON results use Unix seconds, as in {{prom}}.

### Selectors (`match[]`) [promql-http-api-param-match]

Each value must be URL-encoded. Syntax is the same as {{prom}} [time series selectors](https://prometheus.io/docs/prometheus/latest/querying/basics/#time-series-selectors) (for example, `up` or `http_requests_total{job="api"}`).

Repeatable query parameters use a `[]` suffix, matching {{prom}}. Whether any `match[]` must be present is defined in each endpoint’s parameter table.

### Step [promql-http-api-param-step]

The `step` query parameter accepts:

- A non-negative decimal integer string: seconds between samples (for example, `15` for 15s resolution).
- Or {{prom}}-style duration literals such as `30s`, `5m`, or `1h30m`: a non-negative integer plus a unit suffix (`ms`, `s`, `m`, `h`, `d`, `w`, or `y`), repeated and concatenated when needed (for example, `1h30m`). See {{prom}} [float literals and time durations](https://prometheus.io/docs/prometheus/latest/querying/basics/#float-literals-and-time-durations).

As in {{prom}}, a range query can return at most 11,000 points per series. If `(end - start) / step` is greater than 11,000, the request fails with `400` and `errorType` `bad_data`. Use a larger `step` or a shorter time range.

### `timeout` [promql-http-api-timeout]

The `timeout` parameter of the [range](#promql-http-api-query-range), [instant](#promql-http-api-query-instant), and [exemplar](#promql-http-api-query-exemplars) query endpoints accepts the same formats as [`step`](#promql-http-api-param-step): a decimal integer number of seconds, or a {{prom}}-style duration literal such as `30s` or `1m30s`. The timeout must be positive.

The dynamic cluster setting `xpack.prometheus.query.timeout` (default: `2m`) is both the default and the maximum timeout, like the {{prom}} `-query.timeout` flag. A `timeout` parameter can only lower it. Set `xpack.prometheus.query.timeout` to `-1` to remove the default and the maximum. Unlike in {{prom}}, where a timeout of `0` makes every query time out immediately, `0` is rejected.

When the timeout elapses, {{es}} cancels the query and, once the cancelled query has stopped, returns HTTP `503 Service Unavailable` with `errorType: timeout`. Queries are also cancelled when the client closes the connection before receiving the response.

### `limit` [promql-http-api-limit]

`limit` defaults to `0`, which means no cap from the request ({{prom}}-style unlimited) on routes that accept it. {{es}} may still truncate very large responses when enforcing [`esql.query.timeseries_result_truncation_max_size`](/reference/query-languages/esql/limitations.md#esql-max-rows).

The [metadata](#promql-http-api-metadata-endpoint) route also takes `limit_per_metric` with the same `0` default (no per-metric cap from the request).

## Response format [promql-http-api-response]

Responses use JSON. Successful calls return HTTP 200 with:

```json
{
  "status": "success",
  "data": { ... }
}
```

The `data` object shape depends on the route (for example, `resultType` and `result` for `query` / `query_range`).

When the `limit` is reached and the server detects truncation, the response might include a top-level `warnings` array (strings). The preview uses a fixed message such as `results truncated due to limit`.

Numeric sample values in query results are JSON strings (including `NaN`, `+Inf`, and `-Inf`), matching common {{prom}} JSON encoding.

Errors return a non-2xx HTTP status and a JSON body of the form:

```json
{
  "status": "error",
  "errorType": "bad_data",
  "error": "<message>"
}
```

Client errors (HTTP 4xx) mean the request or expression is not valid for this implementation, for example, malformed parameters, parameters not supported yet on a route, invalid selectors, or {{promql}} that {{es}} does not evaluate yet (refer to [{{prom}} compatibility](prometheus-compatibility.md)). Those failures usually return `errorType: bad_data`.

Server errors (HTTP 5xx) and timeout responses reflect operational failures inside {{es}}. Those responses typically use `errorType: timeout` or `execution` depending on the situation.

## Differences from {{prom}} [promql-http-api-differences]

These rows are part of [{{prom}} compatibility](prometheus-compatibility.md), which also covers the differences in query evaluation.

:::{include} _snippets/compatibility/http-api.md
:::

## Further reading

- [{{prom}} query API](https://prometheus.io/docs/prometheus/latest/querying/api/)
- [{{prom}} remote write](docs-content://manage-data/data-store/data-streams/tsds-ingest-prometheus-remote-write.md)
- [`PROMQL` command ({{esql}})](/reference/query-languages/esql/commands/promql.md)
- [Use {{es}} as a {{prom}} data source in Grafana](promql-grafana.md)
- [{{prom}} compatibility](prometheus-compatibility.md)
