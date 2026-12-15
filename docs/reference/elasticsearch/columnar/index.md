---
navigation_title: Columnar
applies_to:
  stack: preview 9.5
  serverless:
    elasticsearch: preview
    observability: preview
    security: preview
    vectordb: unavailable
---

# Columnar index mode [columnar-index-mode]

When you turn on columnar mode, {{es}} becomes a full **analytical and search columnar store**.
For a conceptual introduction to when and why to use it, go to [Columnar index mode](docs-content://manage-data/data-store/columnar.md). This page describes how to turn it on and configure index sorting and provides more details about`_source` modes and limitations.

You activate a set of changes that collectively align the {{es}} storage model with dedicated columnar stores:

- Fields are stored **once, as doc values only**. Non-text fields are not indexed by default, eliminating the storage cost of maintaining redundant index structures. Text fields (e.g. `text` and `match_only_text`) remain indexed by default to support full-text search.
- {applies_to}`stack: preview 9.6+` The `text` field type defaults to `index_options: docs`, so it doesn't store positions or frequencies unless you set `index_phrases` or `position_increment_gap`.
- {applies_to}`stack: preview =9.5` The `text` field type uses the standard default of `index_options: positions`.
- For non-indexed fields, [doc values skippers](/reference/elasticsearch/mapping-reference/doc-values.md#doc-values-skippers) are enabled by default. Doc values skippers are compact skip lists with metadata (for example, minimum and maximum values) to avoid scanning large blocks of data when executing a query.
- Mappings are always flat, and object and passthrough fields in mappings are always auto-flattened. Nested fields are not auto flattened.
- Depending on your license, you can choose between two [`_source` modes](#columnar-source). If using synthetic source, a flattened or columnar representation of the source is generated automatically when it's requested at query time. Alternatively, this columnar source can be generated at index time and stored to the disk as doc values.
- New multi-value semantics: the original ordering of multiple values per field per document (for example, in arrays) is preserved by default. Optionally, fields in mappings can be configured to only allow one value per document.
- {applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` `null` values are dropped. After a field's `null_value` is applied, any remaining `null` is removed, whether it's the field's whole value or an element of an array. A field with only `null` values has no value, and `["a", null, "b"]` is stored as `["a", "b"]`.
- Fields in mappings can be configured to reject documents that have no value for them.
- Metadata fields like `_routing` and `_id` are stored using doc values as well.
- An optimized doc values format is used, further reducing storage footprint, especially when combined with index sorting. {applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` This format is fixed: settings that select or tune the doc values format, such as [`index.use_time_series_doc_values_format`](/reference/elasticsearch/index-settings/index-modules.md#index-use_time_series_doc_values_format), are rejected if you set them explicitly on a columnar index.

Together with index sorting, columnar mode brings Elasticsearch's storage footprint and columnar access in line with dedicated columnar stores while retaining its full search and aggregation capabilities.

## Columnar index modes [columnar-modes]

The following columnar index modes are available:

`columnar`
:   A general-purpose columnar store with no use-case-specific defaults. Use this mode for bare indices and data streams that do not fit the logging paradigm.

`logsdb_columnar`
:   A columnar store with logging-oriented defaults. It inherits all behavior of the `columnar` mode and additionally:
    - Applies a default mapping that includes a `@timestamp` field (and optionally `host.name`).
    - Enables index sorting if `@timestamp` and `host.name` mappings exist.

    Use this mode for log data.

`vectordb_columnar` {applies_to}`stack: preview 9.6+`
:   A columnar store optimized for vector search and hybrid search that combines text with vectors. It applies the vector search defaults of the `vectordb_document` index mode and, unlike the other columnar modes, keeps `dense_vector` and `text` fields indexed for search by default. For details, refer to [`vectordb_columnar`](/reference/elasticsearch/mapping-reference/dense-vector.md#dense-vector-vectordb-columnar-mode).

All columnar modes are strictly columnar: they reject mapping-level runtime fields and prevent turning off `_source`.

### `vectordb_columnar` settings [vectordb-columnar-settings]

{applies_to}`stack: preview 9.6+`

The `vectordb_columnar` mode applies the same vector search settings and defaults as the [`vectordb_document`](/reference/elasticsearch/mapping-reference/dense-vector.md#dense-vector-vectordb-document-mode) index mode. In addition, it changes the following columnar defaults unless you explicitly configure them:

`index` (`dense_vector`)
:   Defaults to `true`, so vectors can be searched with `knn`. In the other columnar modes, `dense_vector` fields are stored as doc values only.

`index_options` and `norms` (`text`)
:   Default to `positions` and `true`, so that full-text queries are scored by relevance. In the other columnar modes, `text` fields default to `index_options: docs` and have norms turned off.

Dynamic mapping
:   Strings are mapped as indexed `text` fields without a `.keyword` multi-field, instead of as `keyword` fields. For details, refer to [Dynamic mappings](#dynamic-mappings).

`index.queries.cache.enabled`
:   Defaults to `true`, unlike the other columnar modes where it defaults to `false`. Filtered vector searches use the query cache to reuse the filter's matching documents across requests.

For more information about vector search index modes, refer to [Index modes for vector search](/reference/elasticsearch/mapping-reference/dense-vector.md#dense-vector-index-modes).

## Turning on columnar mode [enabling-columnar-mode]

Set `mode` index setting at index creation time. The setting cannot be changed after the index is created.

```console
PUT my-index
{
  "settings": {
    "mode": "columnar"
  }
}
```

For log data, use a component template to enable the `logsdb_columnar` mode for all `logs-*-*` data streams:

```console
PUT _component_template/logs@custom
{
  "template": {
    "settings": {
      "mode": "logsdb_columnar"
    }
  }
}
```

By default, all data streams matching with `logs-*-*` use `logsdb`, but with the custom component template in place, all data streams matching with `logs-*-*` will use `logsdb_columnar`.

Or set it directly at index creation:

```console
PUT my-logs-index
{
  "settings": {
    "mode": "logsdb_columnar"
  }
}
```

### Index sorting [index-sorting]

When you set up columnar index mode, you must determine the index sort fields.
Good index sorting fields facilitate more efficient data storage and improved query response times.
Good index sorting fields are dependent on the use case and the data.

The `logsdb_columnar` index mode, like `logsdb` index mode, uses by default the `host.name` field in ascending order and `@timestamp` field in descending order as the index sort fields.
Hosts typically emit similar logs, so storing log entries from the same host sequentially on disk improves the efficiency of compression techniques such as run-length and delta encoding.
The `@timestamp` field is also used as the index sort field with recent log entries appearing first, improving query performance for queries over recent data.

{applies_to}`stack: preview 9.7+` The `columnar` index mode doesn't enable index sorting by default. If you collect logs from different agents, sorting by agent ID and timestamp might be a good choice:

```console
PUT my-index
{
  "settings": {
    "mode": "columnar",
    "sort": "agent.id, @timestamp DESC"
  }
}
```

If query latency is more important than storage efficiency, sorting by just `@timestamp` might improve query response times:

```console
PUT my-logs-index
{
  "settings": {
    "mode": "logsdb_columnar",
    "sort": "@timestamp DESC"
  }
}
```

::::{dropdown} Configure the sort with separate settings
Use `index.sort.field` and `index.sort.order` instead of the `index.sort` expression.

```console
PUT my-index
{
  "settings": {
    "mode": "columnar",
    "sort.field": [ "agent.id", "@timestamp" ],
    "sort.order": [ "asc", "desc" ]
  }
}
```

```console
PUT my-logs-index
{
  "settings": {
    "mode": "logsdb_columnar",
    "sort.field": [ "@timestamp" ],
    "sort.order": [ "desc" ]
  }
}
```
::::

## Dynamic mappings [dynamic-mappings]

With the columnar modes, fields that are not referenced in static mappings get dynamically mapped as follows:

| JSON value | `columnar` and `logsdb_columnar` | `vectordb_columnar` {applies_to}`stack: preview 9.6+` |
| --- | --- | --- |
| Whole number | `long` | `long` |
| Decimal number | `double` | `double` |
| String | `keyword`, not indexed | `text`, indexed, with no `.keyword` multi-field |
| Array of at least 128 decimal numbers | `dense_vector`, not indexed, with `element_type: float` | `dense_vector`, indexed, with `element_type: bfloat16` |
| Array of 32 to 127 decimal numbers | `double` | `dense_vector`, indexed, with `element_type: bfloat16` |

Objects and arrays of objects are mapped as one or more leaf fields, depending on the number of unmapped field paths. Mappings are flattened in columnar mode and that applies to unmapped objects too. Each leaf field under the unmapped object will be mapped as a separate leaf field. No object fields are added to the mappings.

In line with the columnar premise of storing each field once using doc values, dynamically mapped fields have doc values turned on and are not indexed by default. The `vectordb_columnar` mode is the exception for strings and vectors: it indexes dynamically mapped `text` and `dense_vector` fields so that they can be used for full-text and kNN search.

Dynamic mapping behavior is controlled by the [`dynamic`](/reference/elasticsearch/mapping-reference/dynamic.md) configuration parameter, which can be set to:
- `true` (default): Turns on the dynamic mapping behavior as described in the preceding paragraphs.
- `strict`: Documents containing unmapped fields don't get indexed, raising indexing errors instead.
- `false`: {applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` Columnar modes can't keep unmapped fields, so `false`, which would drop them, is ignored and returns a deprecation warning. The object inherits its parent's `dynamic` setting. In columnar indices created before 9.7, unmapped fields are not mapped or stored, and their data is lost.

Note that the `runtime` option is not supported in columnar mode.

## Auto flattening [auto-flattening]

If you use columnar mode, mappings are always flattened. When you define mappings, object and passthrough field mappers are removed and leaf field mappings are created for each field path.
The same applies to dynamic mapping updates during indexing.

During `object` flattening, the `dynamic` setting is preserved and tracked. The same applies to `passthrough` fields, along with their `priority` setting.

{applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` `enabled: false` is ignored and returns a deprecation warning. The setting isn't stored in the mapping, and the object's fields are mapped and stored like any other fields. In columnar indices created before 9.7, `enabled: false` is tracked under `prefix_properties` and the object's data is dropped.

For example, given a mapping with an `attributes` object (`dynamic: strict`) and a `labels` passthrough field (`priority: 10`):

```console
PUT my-index
{
  "settings": {
    "mode": "columnar"
  },
  "mappings": {
    "properties": {
      "attributes": {
        "type": "object",
        "dynamic": "strict",
        "properties": {
          "host": { "type": "keyword" },
          "ip":   { "type": "ip" }
        }
      },
      "labels": {
        "type": "passthrough",
        "priority": 10,
        "properties": {
          "env": { "type": "keyword" }
        }
      }
    }
  }
}
```

The processed mapping shows the object mappers removed and their settings captured under `prefix_properties`. For example, `GET my-index/_mapping` returns:

```json
{
  "my-index": {
    "mappings": {
      "prefix_properties": {
        "attributes": {
          "dynamic": "strict"
        },
        "labels": {
          "passthrough": 10
        }
      },
      "properties": {
        "attributes.host": { "type": "keyword" },
        "attributes.ip":   { "type": "ip" },
        "labels.env":      { "type": "keyword" }
      }
    }
  }
}
```

The `attributes` and `labels` object mappers are gone from `properties`; only the flat dotted-path leaf fields remain. The `dynamic: strict` from `attributes` is preserved under `prefix_properties.attributes.dynamic`, rejecting documents that introduce new fields under `attributes.*` at index time. The `priority: 10` from `labels` is preserved under `prefix_properties.labels.passthrough`.

## Columnar `_source` [columnar-source]

Columnar index modes don't store the original JSON `_source` on disk. Two `_source` modes are supported:

**Synthetic columnar `_source`**
:   Reconstructs a flattened representation of `_source` from doc values at query time. Requires an [appropriate license](https://www.elastic.co/subscriptions) for synthetic columnar `_source`. For more information, refer to [Synthetic `_source`](/reference/elasticsearch/mapping-reference/mapping-source-field.md#synthetic-source).

**Columnar stored `_source`**
:   Materializes and stores the columnar `_source` representation on disk at index time as doc values. Used automatically when synthetic columnar `_source` is not licensed, and can also be configured explicitly to speed up `_source` retrieval. For more information, see [Columnar source](/reference/elasticsearch/mapping-reference/mapping-source-field.md#columnar-stored).

Both modes return the same content. `columnar_stored` changes only **when** the columnar `_source` is built (at index time instead of at query time), not what it contains.

### What columnar `_source` preserves [columnar-source-fidelity]

Columnar `_source` is reconstructed from the values of mapped fields, over an [auto-flattened](#auto-flattening) mapping. It reflects how your data is stored rather than the exact content you sent at index time, so `_source` differs from the indexed document in the following ways:

**Field paths are flat**
:   Objects are returned as dotted leaf paths, so a document indexed as `{"host": {"name": "host-1"}}` is returned as `{"host.name": "host-1"}`. Use the dotted paths in `_source` include and exclude filters as well.

**Leaf arrays keep their order and duplicates, but not their nulls**
:   A multi-valued leaf field is returned with the original order of its values and any duplicates

    How `null` elements are handled depends on your version:
    * {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` `null` elements are dropped, so `["a", null, "b"]` is returned as `["a", "b"]`, an array left with a single value is returned as that value, and a field with only `null` values is missing from `_source`. A field's [`null_value`](/reference/elasticsearch/mapping-reference/null-value.md) replaces each `null` in its position before anything is dropped.
    * {applies_to}`stack: preview 9.5-9.6` `null` elements are preserved.

    Some field types are exceptions to the order guarantee:
    * `counted_keyword` fields return their values sorted, with duplicates kept, because they store a count of each value rather than its position.
    * {applies_to}`stack: preview 9.5-9.6` `version`, `point`, `geo_point`, and range fields other than `ip_range` return their values sorted. `version` and range fields, including `ip_range`, drop duplicates.

**Arrays of objects lose their grouping**
:   Auto-flattening turns an array of objects into one multi-valued leaf field per property. Which values belonged to which object is not retained and can't be recovered.

**Nested fields keep their objects**
:   [`nested`](/reference/elasticsearch/mapping-reference/nested.md) fields are not auto-flattened, so an array of nested objects is returned as an array of objects, with each object's values intact. Columnar modes support only a single level of nesting.

**Unmapped content is not allowed**
:   Fields that are not mapped are lost and therefor not allowed. This includes fields skipped because of `dynamic: false` or `enabled: false`, and, if [`index.mapping.total_fields.ignore_dynamic_beyond_limit`](/reference/elasticsearch/index-settings/mapping-limit.md#ignore-dynamic-beyond-limit) is `true`, dynamic fields beyond the total fields limit. These settings are ignored and
trimmed away if these would result in unmapped content.

::::{note}
There's no way to opt a single field or object into keeping its original source. The `synthetic_source_keep` mapping parameter, the `index.mapping.synthetic_source_keep` index setting, and `store: true` are all rejected in columnar modes.
::::

For example, take this document:

```json
{
  "@timestamp": "2026-09-18T10:00:00.000Z",
  "host": { "name": "host-1" },
  "tags": [ "prod", "web", "prod" ],
  "links": [
    { "trace_id": "t1", "span_id": "s1" },
    { "trace_id": "t2", "span_id": "s2" }
  ]
}
```

In a `logsdb_columnar` index where `links` is a plain object, `_source` comes back as:

```json
{
  "@timestamp": "2026-09-18T10:00:00.000Z",
  "host.name": "host-1",
  "tags": [ "prod", "web", "prod" ],
  "links.trace_id": [ "t1", "t2" ],
  "links.span_id": [ "s1", "s2" ]
}
```

The `tags` array survives unchanged, including the duplicate `prod` and the original ordering. The `links` array is gone: the pairing of each `trace_id` with its `span_id` can no longer be recovered. If necessary, mapping `links` as `nested` would keep the array of objects.

### Differences from `logsdb` synthetic `_source` [columnar-source-vs-logsdb]

Both `logsdb` and the columnar modes default to synthetic `_source`, but they make different trade-offs, so migrating an index from `logsdb` to `logsdb_columnar` can change the `_source` you get back:

| | `logsdb` | `logsdb_columnar` |
| --- | --- | --- |
| Object structure | Objects as named in the mapping; dotted input is expanded into objects | Always flat, dotted leaf paths |
| Leaf arrays | Preserved by default; order and duplicates are lost where `synthetic_source_keep` is set to `none` | Order and duplicates always preserved, except for [some field types](#columnar-source-fidelity)<br><br>{applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` `null` elements dropped |
| Arrays of objects | Preserved | Flattened into one multi-valued field per property, grouping lost |
| Nested fields | Preserved, any depth | Preserved, single level of nesting only |
| Unmapped, `dynamic: false`, or `enabled: false` content | Retained in `_source` | Dropped |
| Per-field source retention | `synthetic_source_keep`, `store` | Not available |

`logsdb` achieves its higher fidelity by defaulting [`index.mapping.synthetic_source_keep`](/reference/elasticsearch/mapping-reference/mapping-source-field.md#synthetic-source-keep) to `arrays` and by retaining the parts of a document that synthetic source can't otherwise reconstruct, at the cost of extra storage. Columnar modes trade that fidelity for a smaller storage footprint and improved indexing throughput.

If a consumer of your data depends on an object array being returned faithfully, map that field as [`nested`](/reference/elasticsearch/mapping-reference/nested.md) before migrating to a columnar mode.

## Searching text fields that are not indexed [columnar-text-not-indexed]
```yaml {applies_to}
stack: preview 9.6
serverless: preview
```

A `text` or `match_only_text` field with `index: false` can still be searched: full-text queries such as `match`, `match_phrase`, `query_string` and the ES|QL `match` function read and analyze the field's values instead of an inverted index. Because they read every document, these queries count as expensive and are rejected when `search.allow_expensive_queries` is `false`.

Term-level queries (`term`, `terms`, `prefix`, `wildcard` and `regexp`) match a token of the analyzed value, as they do on an indexed text field. Before 9.6 they matched the whole value.

Without term statistics, a document scores one point for each query term it matches, and a phrase counts as one term.

## Limitations [columnar-limitations]

The following features are not supported in columnar index modes:

- **Nested field type**: The [nested field type](/reference/elasticsearch/mapping-reference/nested.md) is supported in a limited fashion in the columnar index modes. Nesting of nested field types is not supported. {applies_to}`stack: preview 9.7` The `include_in_parent` and `include_in_root` parameters are rejected; indices created before 9.7 still accept them.
- **Mapping-level runtime fields**: Defining runtime fields in the index mappings is rejected. Runtime fields can still be defined on individual search requests.
- **Turning off doc values**:
  - {applies_to}`stack: preview 9.7` Doc values are always on, including for multi-fields. `doc_values: true` and `doc_values: false` are ignored and not stored in the mapping, and `doc_values: false` returns a deprecation warning.
  - In indices created before 9.7, setting `doc_values: false` on a root field leads to mapping errors. Multi-fields may still turn off doc values.
- **Multi-field independence from parent constraints**: A parent field's [`multi_value: false` or `nullability: false`](/reference/elasticsearch/mapping-reference/doc-values.md#doc-values-on-failure-multi-fields) constraint is **not** inherited by its sub-fields. Each multi-field applies its own configuration independently. As a result, a value rejected (and redirected to `._on_failure`) by the parent may still be indexed by the multi-field, so the two can hold different value sets. Configure `multi_value: false` on the sub-field itself if you need the same constraint there.
- **Incompatible field types**: Field types that don't support doc values are not supported in columnar mode (for example, `search_as_you_type`).
- **Turning off `_source`**: Setting `"_source": {"enabled": false}` is not allowed.
- **Stored source mode**: The traditional `stored` source mode is not supported; only synthetic columnar and columnar stored modes are available. See [Columnar `_source`](#columnar-source).
- **`dynamic: false` is ignored**: {applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` On the root and on any object, with a deprecation warning. The object inherits its parent's `dynamic` setting instead. See [Dynamic mappings](#dynamic-mappings). In columnar indices created before 9.7, setting `dynamic: false` on an object prevents unmapped sub-fields from being stored; their data is permanently lost.
- **`index.mapping.total_fields.ignore_dynamic_beyond_limit: true` is ignored**: {applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` It is removed from the index settings at creation, with a deprecation warning if the create index request sets it, and defaults to `false` in columnar modes. Updating it to `true` on an existing index is rejected. Component and index templates that set it to `true` together with a columnar `index.mode` return a deprecation warning. Documents that add fields beyond the total fields limit fail instead of losing those fields. See [`index.mapping.total_fields.ignore_dynamic_beyond_limit`](/reference/elasticsearch/index-settings/mapping-limit.md#ignore-dynamic-beyond-limit).
- **`enabled: false` is ignored**: {applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` On the root, on any object, and in `prefix_properties`, with a deprecation warning. The setting isn't stored in the mapping, and the object's fields are mapped and stored like any other fields. In columnar indices created before 9.7, setting `enabled: false` on an object permanently drops its data, and setting it on the root is rejected.
- **Per-field source retention**: The `synthetic_source_keep` mapping parameter, the `index.mapping.synthetic_source_keep` index setting, and `store: true` are rejected. A field or object can't opt into keeping its original source, so the flattening described in [What columnar `_source` preserves](#columnar-source-fidelity) can't be avoided for individual fields.
- **Default query fields**: The `index.query.default_field` index setting in columnar mode will by default only include fields that are indexed (by default text based fields are indexed).
- **[`ignore_above`](/reference/elasticsearch/mapping-reference/ignore-above.md) has no effect**: {applies_to}`stack: preview 9.6` {applies_to}`serverless: preview` Because `_source` is reconstructed from doc values, every value is stored regardless of length, whether or not the field is indexed. The parameter is accepted rather than rejected and is echoed back by `GET _mapping`, but nothing is dropped and nothing is added to `_ignored`. Consequently `ignore_above` no longer guards Lucene's term byte-length limit: a value longer than `32766` bytes fails the indexing request. Indices created before 9.6 keep the previous behavior.
- **[`ignore_malformed`](/reference/elasticsearch/mapping-reference/ignore-malformed.md) shares the failure column**: {applies_to}`stack: preview 9.6` {applies_to}`serverless: preview` Malformed values go to the field's hidden `<field>._on_failure` column rather than a separate `._ignore_malformed` column, alongside [`doc_values` constraint violations](/reference/elasticsearch/mapping-reference/doc-values.md#doc-values-on-failure-ignore). Indices created before 9.6 keep using `._ignore_malformed`.
