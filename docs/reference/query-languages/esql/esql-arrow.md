---
navigation_title: Arrow response format
applies_to:
  stack: experimental 9.0-9.6, ga 9.7+
  serverless: ga
products:
  - id: elasticsearch
---

# {{esql}} Arrow response format [esql-arrow]

The {{esql}} REST API returns results in the [Apache Arrow IPC streaming format](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format) when you set the
`format=arrow` request parameter or send the `Accept: application/vnd.apache.arrow.stream` header.
The `format` parameter takes precedence over the `Accept` header, so send the header only when the request doesn't set `format`.

The response is then a binary Arrow stream starting with a schema, followed by record batches.

Each {{esql}} result column becomes an Arrow field with the column's name.
The field metadata entry `elastic:type` records its {{esql}} type.
Several {{esql}} types share an Arrow physical type, so this metadata can be used to
interpret the result.

The following table shows the Arrow type for each {{esql}} type.
The dropdowns after it show each type's full schema, including nullability and metadata.

## Encoding notes [esql-arrow-encoding-notes]

These notes explain how the encoding represents multivalued columns and specific types.

### Multivalued columns

{{es}} accepts single and multiple values for most field types, and the index mapping doesn't say which one a field holds.
The Arrow schema therefore depends on the data in the {{esql}} response.
If a result column may contain multivalued entries, its Arrow field is a nullable `list`. The check is conservative for most types, so a column can be a `list` even when no returned row has multiple values. Otherwise, it uses the type in the mapping table.

The `list` child field is non-nullable because {{esql}} multivalue positions can't contain null elements.

This means that, depending on the data present in your indices, you must inspect the
column schema of the stream to determine if a column is single valued or multivalued.

Some types are never multivalued, as indicated in the **May be multivalued** column of the mapping table.

### Type-specific notes

These notes describe how specific {{esql}} types are encoded.

* `date` and `date_nanos` use timestamps with millisecond and nanosecond precision, respectively, without a timezone annotation.
* `dense_vector` uses `List(Float32)` for its coordinates, even for a single-dimensional vector.
* `ip` uses 4 bytes for IPv4 addresses and 16 bytes for IPv6 addresses, in network byte order.
* `geo_point`, `geo_shape`, `cartesian_point`, and `cartesian_shape` use the well-known binary (WKB) format with the `geoarrow.wkb` extension name.
* `_source` and `flattened` use JSON text with the `arrow.json` extension name.
* `version` uses the decoded version string.

:::{include} _snippets/generated/x-pack-esql/syntax/arrow-types.md
:::
