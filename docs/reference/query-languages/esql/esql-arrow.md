---
navigation_title: Arrow response format
applies_to:
  stack: experimental 9.0-9.6, ga 9.7+
  serverless: ga
products:
  - id: elasticsearch
---

# {{esql}} Arrow response format [esql-arrow]

The [{{esql}} REST API](/reference/query-languages/esql/esql-rest.md) returns results in the [Apache Arrow](https://arrow.apache.org/) columnar format when you set the
`format=arrow` request parameter or send the `Accept: application/vnd.apache.arrow.stream` header.
The `format` parameter takes precedence over the `Accept` header, so send the header only when the request doesn't set `format`.

The response is an [Arrow-IPC stream](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format) starting with a schema, followed by record batches.

Each {{esql}} result column becomes an Arrow field with the column's name.
The field metadata entry `elastic:type` records its {{esql}} type.
Because several {{esql}} types share an Arrow physical type, use this metadata to interpret the result.

## Requesting Arrow responses [esql-arrow-requests]

Responses always return `Content-Type: application/vnd.apache.arrow.stream` (for REST API compatibility mode, `Accept: application/vnd.elasticsearch+arrow+stream; compatible-with=<major>` is also accepted).

* **Query parameters**: `drop_null_columns=true` is supported, `columnar` is ignored, and `profile`, `include_ccs_metadata`, `include_execution_metadata`, and `delimiter` return HTTP `400`.
* **Async queries**: `POST /_query/async` and `GET /_query/async/{id}` return `X-Elasticsearch-Async-Id` and `X-Elasticsearch-Async-Is-Running` (`?1` running, `?0` done) headers; while running, the body is an empty-schema Arrow stream.

## Encoding notes [esql-arrow-encoding-notes]

{{es}} accepts single and multiple values for most field types, and the index mapping doesn't say which one a field holds (see [Multivalued fields](/reference/query-languages/esql/esql-multivalued-fields.md)).
The Arrow schema therefore depends on the data in the {{esql}} response: if a column may contain multivalued entries, its Arrow field is a nullable `List` (the check is conservative, so a column can be a `List` even when no returned row has multiple values).
Inspect each column's schema in the stream to determine whether it is single-valued or multivalued.

The `List` child field is named `$data$` and is nullable for multivalued columns (non-nullable for `dense_vector`).
On multivalued columns, `elastic:type` is set on both the outer `List` and inner `$data$` field, while Arrow extension metadata (`ARROW:extension:*`) appears only on the inner `$data$` field.

The following runtime behaviors aren't expressed in the Arrow schema alone:

* **`date` and `date_nanos`**: UTC Unix epoch timestamps with no time zone.
* **`geohash` and `geohex`**: Packed 64-bit integers rather than strings (`geohash` stores 60 bits of hash and 4 bits of precision; `geohex` stores the H3 cell index).
* **`ip`**: 4 bytes for IPv4 addresses and 16 bytes for IPv6 addresses, in network byte order.
* **`_source` and `flattened`**: Empty values become `null` (and are skipped inside multivalued entries) because an empty string isn't valid JSON.
* **`dense_vector`**: `byte` and `bit` vectors widen to `Float32`; `dims` is not encoded in the Arrow type.
* **Distributions (`histogram`, `exponential_histogram`, `tdigest`) and `aggregate_metric_double`**: Missing values are null structs; empty distributions are valid structs with empty lists and null `sum`/`min`/`max` (never `NaN`), and `aggregate_metric_double` is a null struct only when all four metrics are absent.
* **Numeric widening and `unsupported`**: Narrower {{es}} numeric types (`byte`, `short`, `float`, `half_float`, `scaled_float`) widen to `integer` or `double` before output. Unsupported field types or cross-index type conflicts map to `unsupported` (`Null`), omitting JSON's `original_types` and `suggested_cast`.

:::{include} _snippets/generated/x-pack-esql/syntax/arrow-types.md
:::
