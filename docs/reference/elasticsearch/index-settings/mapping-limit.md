---
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/mapping-settings-limit.html
navigation_title: Mapping limit
applies_to:
  stack: all
  serverless: all
---

# Mapping limit settings [mapping-settings-limit]

:::{include} _snippets/serverless-availability.md
:::

Use the following settings to limit the number of field mappings (created manually or dynamically) and prevent documents from causing a mapping explosion:

$$$total-fields-limit$$$
`index.mapping.total_fields.limit` {applies_to}`serverless: all`
:   The maximum number of fields in an index. Field and object mappings, field aliases, and mapped runtime fields all count towards this limit. The default value is `1000`. Beyond this limit, Elasticsearch returns the error `Limit of total fields [X] has been exceeded`.

    ::::{important}
    The limit is in place to prevent mappings and searches from becoming too large. Higher values can lead to performance degradations and memory issues, especially in clusters with a high load or few resources.

    If you increase this setting, we recommend you also increase the [`indices.query.bool.max_clause_count`](/reference/elasticsearch/configuration-reference/search-settings.md) setting, which limits the maximum number of clauses in a query.

    ::::


    ::::{tip}
    If your field mappings contain a large, arbitrary set of keys, consider using the [flattened](/reference/elasticsearch/mapping-reference/flattened.md) data type, or setting the index setting `index.mapping.total_fields.ignore_dynamic_beyond_limit` to `true`.

    ::::

### How fields are counted [mapping-fields-counting]

The `index.mapping.total_fields.limit` setting counts **all mappers**, not just leaf fields. This includes:

- **Object mappers**: Each level in a dotted field path counts separately
- **Field mappers**: Leaf fields like `keyword`, `text`, `long`, etc.
- **Multi-fields**: Each sub-field (e.g., `.keyword`, `.raw`) counts individually
- **Field aliases**: Each alias counts as one mapper
- **Runtime fields**: Each runtime field counts towards the limit

Metadata fields (`_id`, `_source`, `_routing`, etc.) do **not** count towards this limit.

#### Example: Counting a nested field path

For a field path like `host.os.name`, Elasticsearch creates three mappers:

- `host` (object mapper)
- `host.os` (object mapper)
- `host.os.name` (field mapper)

A common mistake is counting only leaf fields (fields with a `type` property). This undercounts because object mappers have `properties` instead of `type`.

#### Example: Full mapping count

```json
{
  "mappings": {
    "properties": {
      "host": {
        "properties": {
          "name": { "type": "keyword" }
        }
      },
      "message": {
        "type": "text",
        "fields": {
          "keyword": { "type": "keyword" }
        }
      }
    }
  }
}
```

This mapping counts as **4 mappers**:

- `host` (object mapper)
- `host.name` (field mapper)
- `message` (field mapper)
- `message.keyword` (multi-field)

#### Example: Multi-fields

Each multi-field counts separately. A text field with multiple sub-fields can quickly add up:

```json
{
  "mappings": {
    "properties": {
      "title": {
        "type": "text",
        "fields": {
          "keyword": { "type": "keyword" },
          "raw": { "type": "keyword", "index": false }
        }
      }
    }
  }
}
```

This mapping counts as **3 mappers**:

- `title` (field mapper)
- `title.keyword` (multi-field)
- `title.raw` (multi-field)

#### Example: Runtime fields

Runtime fields also count towards the limit:

```json
{
  "mappings": {
    "properties": {
      "timestamp": { "type": "date" }
    },
    "runtime": {
      "day_of_week": {
        "type": "keyword",
        "script": {
          "source": "emit(doc['timestamp'].value.dayOfWeekEnum.getDisplayName(TextStyle.FULL, Locale.ROOT))"
        }
      }
    }
  }
}
```

This mapping counts as **2 mappers**:

- `timestamp` (field mapper)
- `day_of_week` (runtime field)

#### Example: Field aliases

Field aliases count towards the limit:

```json
{
  "mappings": {
    "properties": {
      "user_id": { "type": "keyword" },
      "user": {
        "type": "alias",
        "path": "user_id"
      }
    }
  }
}
```

This mapping counts as **2 mappers**:

- `user_id` (field mapper)
- `user` (field alias)

### Reducing field count with `subobjects: false` [reducing-field-count]

```{applies_to}
stack: ga 8.3
```

The [`subobjects`](/reference/elasticsearch/mapping-reference/subobjects.md) setting prevents the creation of intermediate object mappers. With `subobjects: false`, dotted field names are stored as literal strings rather than creating nested objects.

```json
{
  "mappings": {
    "subobjects": false,
    "properties": {
      "host.os.name": { "type": "keyword" }
    }
  }
}
```

This creates only **1 mapper** instead of 3, because `host.os.name` is treated as a literal field name rather than a nested path.

For indices with deeply nested fields (such as ECS-style mappings), using `subobjects: false` can significantly reduce the mapper count.

$$$ignore-dynamic-beyond-limit$$$
`index.mapping.total_fields.ignore_dynamic_beyond_limit` {applies_to}`serverless: all`
:   This setting determines what happens when a dynamically mapped field would exceed the total fields limit. When set to `false`, the index request of the document that tries to add a dynamic field to the mapping will fail with the message `Limit of total fields [X] has been exceeded`. When set to `true`, the index request will not fail. Instead, fields that would exceed the limit are not added to the mapping, similar to [`dynamic: false`](/reference/elasticsearch/mapping-reference/dynamic.md). The fields that were not added to the mapping will be added to the [`_ignored` field](/reference/elasticsearch/mapping-reference/mapping-ignored-field.md). The default is `true` for the `logsdb` [index mode](/reference/elasticsearch/index-settings/index-modules.md#index-mode-setting), and `false` otherwise. In `logsdb_columnar`, the default is `true` only for indices created before 9.7.

    In [columnar index modes](/reference/elasticsearch/columnar/index.md), {applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` `true` is ignored and removed from the index settings at creation, because the values of the skipped fields can't be kept. A create index request that sets it returns a deprecation warning, and an update to `true` is rejected. The index request fails instead. In columnar indices created before 9.7, only the name of the field is added to `_ignored`, and its value is lost. Shrunk, split, and cloned indices, including those created by {{ilm-init}}, keep the creation version of their source index, so they keep its behavior.

`index.mapping.depth.limit`
:   The maximum depth for a field, which is measured as the number of inner objects. For instance, if all fields are defined at the root object level, then the depth is `1`. If there is one object mapping, then the depth is `2`, etc. Default is `20`.

`index.mapping.nested_fields.limit`
:   The maximum number of distinct `nested` mappings in an index. The `nested` type should only be used in special cases, when arrays of objects need to be queried independently of each other. To safeguard against poorly designed mappings, this setting limits the number of unique `nested` types per index. Default is `100`.

`index.mapping.nested_parents.limit`
:   The maximum number of nested fields that act as parents of other nested fields. Each nested parent requires its own in-memory parent bitset. Root-level nested fields share a parent bitset, but nested fields under other nested fields require additional bitsets. This setting limits the number of unique nested parents to prevent excessive memory usage. Default is `50`.

`index.mapping.nested_objects.limit`
:   The maximum number of nested JSON objects that a single document can contain across all `nested` types. This limit helps to prevent out of memory errors when a document contains too many nested objects. Default is `10000`.

`index.mapping.array_objects.limit` {applies_to}`stack: ga 9.5`
:   The maximum cumulative number of JSON object elements that a single document can contain across all arrays. The count spans every nested and sibling array, so splitting a payload across multiple arrays cannot bypass the limit. This setting guards against "poison documents" whose arrays contain a very large number of objects, which can cause excessive memory consumption during parsing and dynamic mapping materialization. The limit is enforced on the document source at parse time, before mapping is applied: it counts JSON object elements inside arrays, not mappers, and applies whether the surrounding array is mapped (for example as `object` or `nested`) or unmapped. Field types that consume an entire array as a single value (for example `completion`) are not affected. Default is `50000`. The minimum value is `1`. To effectively disable the limit, set it to `9223372036854775807` (`Long.MAX_VALUE`).

`index.mapping.field_name_length.limit`
:   Setting for the maximum length of a field name. This setting isn’t really something that addresses mappings explosion but might still be useful if you want to limit the field length. It usually shouldn’t be necessary to set this setting. The default is okay unless a user starts to add a huge number of fields with really long names. Default is `Long.MAX_VALUE` (no limit).

`index.mapping.field_name_length.ignore_dynamic_beyond_limit` {applies_to}`stack: ga 9.3`
:   This setting determines what happens when a the name of a dynamically mapped field would exceed the configured maximum length. When set to `false` (the default), the index request of the document that tries to add a dynamic field to the mapping will fail with the message `Field name [x] is longer than the limit of [y] characters`. When set to `true`, the index request will not fail. Instead, fields that would exceed the limit are not added to the mapping, similar to [`dynamic: false`](/reference/elasticsearch/mapping-reference/dynamic.md). The fields that were not added to the mapping will be added to the [`_ignored` field](/reference/elasticsearch/mapping-reference/mapping-ignored-field.md). The default value is `false`.

`index.mapping.dimension_fields.limit`
:   (Dynamic, integer) Maximum number of [time series dimensions](docs-content://manage-data/data-store/data-streams/time-series-data-stream-tsds.md#time-series-dimension) for the index. Defaults to `32768`.

$$$non-indexed-field-max-value-length$$$
`index.mapping.non_indexed_field.max_value_length` {applies_to}`stack: preview 9.6` {applies_to}`serverless: preview`
:   (Byte value) Maximum size of a single value in a non-indexed `keyword` or `flattened` field in a [columnar index mode](/reference/elasticsearch/columnar/index.md). For a `flattened` field the size covers the key and the value together. Fields that are indexed and all fields in other index modes, keep Lucene's term limit of `32766` bytes. Defaults to `1mb`. The minimum value is `32766b` and the maximum is `2147483647b`. You can only set this setting in a columnar index mode, when you create the index. You cannot change it later.

