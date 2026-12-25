---
navigation_title: Migrate from logsdb
applies_to:
  stack: preview 9.7
  serverless:
    elasticsearch: preview
    observability: preview
    security: preview
    vectordb: unavailable
---

# Migrate from logsdb to logsdb_columnar [migrate-logsdb-to-logsdb-columnar]

This guide describes how to move a `logsdb` data stream to the [`logsdb_columnar`](/reference/elasticsearch/columnar/index.md) index mode, as of 9.7.

The index mode is fixed at index creation, so the switch is a template change that takes effect at the next rollover. New backing indices use `logsdb_columnar`. Existing backing indices stay `logsdb` until retention deletes them, so there is no need to reindex.

The switch is a breaking change for consumers of `_source`, and some queries can get slower. Run the following checks before you change a template.

## Check that your mappings are compatible [migrate-check-mappings]

Make sure the data stream doesn't use anything that's [not supported](/reference/elasticsearch/columnar/index.md#columnar-limitations) in columnar modes. Typical blockers are:

- Mapping-level runtime fields.
- A `nested` field inside another `nested` field.
- `synthetic_source_keep`, `store: true` and `copy_to`.
- `_source.enabled: false`.
- Field types without doc values, such as `search_as_you_type`.

{{es}} validates the composed mappings when you create or update the template, and rejects an incompatible template with an error. Updating a component template also re-validates every index template that uses it. Note that dashboards, alerts, transforms and anomaly detection datafeeds that depend on an unsupported feature still need changes after you remove it.

## Expect every field to be mapped [migrate-unmapped-fields]

A `logsdb` data stream can keep fields unmapped and still return them in `_source`. A `logsdb_columnar` data stream maps every field, because each field is stored once as doc values. The settings that leave fields unmapped are ignored, and a deprecation warning is returned when you set them:

- `dynamic: false` and `enabled: false` on objects. The fields under them are mapped.
- `index.mapping.total_fields.ignore_dynamic_beyond_limit: true`. The built-in `logs@settings` component template sets it for `logs-*-*`. A document that adds fields beyond [`index.mapping.total_fields.limit`](/reference/elasticsearch/index-settings/mapping-limit.md) fails to index. In `logsdb`, those fields are skipped and their names are added to `_ignored`.

So the number of mapped fields can grow after the switch, and indexing can start to fail at the limit. To check, compare the field count of the current backing index with the limit, and search for documents where `_ignored` lists fields skipped because of the limit. If the limit is a problem, either raise it in the `@custom` template, or map objects with many dynamic keys as a [`flattened`](/reference/elasticsearch/mapping-reference/flattened.md) field.

Mappings are also [flattened automatically](/reference/elasticsearch/columnar/index.md#auto-flattening). A dotted leaf field that has the same path as a sub-field of an object, such as `object1.field1` next to `object1: { field1 }`, collides with it. Only one definition survives, without a warning. This is typically a mapping mistake, so remove the duplicate before you migrate and check the dashboards and rules that use that field.

## Update consumers of `_source` [migrate-source-consumers]

Columnar `_source` is a flat representation rebuilt from doc values. Objects come back as dotted paths, and arrays of objects lose their grouping. For the complete list, refer to [Differences from `logsdb` synthetic `_source`](/reference/elasticsearch/columnar/index.md#columnar-source-vs-logsdb).

The following consumers read `_source` and might need changes:

- `script_fields` and runtime fields in search requests.
- {{esql}} queries that use `METADATA _source`.
- Dashboards, alerts and transforms built on any of these.

For example, a Painless script that reads a nested value changes as follows:

```painless
// logsdb
params._source['object1']['field1']

// logsdb_columnar
params._source['object1.field1']
```

An {{esql}} query that extracts a value with `JSON_EXTRACT` needs bracket notation, because the key now contains a dot:

```esql
// logsdb
FROM my-logs METADATA _source
| EVAL value = JSON_EXTRACT(_source, "object1.field1")

// logsdb_columnar
FROM my-logs METADATA _source
| EVAL value = JSON_EXTRACT(_source, "['object1.field1']")
```

Where possible, read mapped fields instead (`doc[...]` in scripts, the `fields` search option, or {{esql}} columns). They return the same result in both modes, which matters while a data stream holds backing indices of both modes.

If a consumer depends on an array of objects, map that field as [`nested`](/reference/elasticsearch/mapping-reference/nested.md) before you migrate.

## Review queries that don't name fields [migrate-default-field]

In columnar modes, only text-based fields are indexed by default. The `index.query.default_field` setting expands to indexed fields only. So `query_string`, `simple_query_string` and `multi_match` queries that don't name fields, such as free text typed in Discover, don't search keyword fields. If no field is indexed, they return no hits.

Dashboards and alerts typically name their fields and are not affected. If a template overrides `index.query.default_field`, list only fields that are indexed. Otherwise those searches get slower.

## Plan for query performance [migrate-query-performance]

Non-text fields are stored as doc values only, without an inverted index. Filters on index sort fields are fast, because [doc values skippers](/reference/elasticsearch/mapping-reference/doc-values.md#doc-values-skippers) skip blocks of data using min and max values. Filters on other fields typically scan more data than in `logsdb`.

- Choose the [index sort](/reference/elasticsearch/columnar/index.md#index-sorting) for the dataset. The default is `host.name` and `@timestamp`. Fields that dashboards typically filter or group by are good candidates.
- Bloom filter skippers are written automatically for `keyword` and `ip` fields with `index: false`, except the primary sort field. There is nothing to configure. They let `term` and `terms` queries skip blocks that can't contain the value, so they likely help queries that are selective on high-cardinality fields (for example user names, IP addresses, file hashes or trace IDs) without setting `index: true`.
- Set `index: true` on a field only if tests show that such a filter is still too slow. Note that this brings back the index storage cost for that field.
- Full-text queries on a text field with `index: false` read every document and count as [expensive queries](/reference/elasticsearch/columnar/index.md#columnar-text-not-indexed).

Test the queries that your dashboards, alerts and detection rules run, on a representative data volume. Include Query DSL and EQL queries, not only {{esql}}, and pay special attention to needle-in-a-haystack searches.

## Switch a data stream to `logsdb_columnar` [migrate-enable]

1. Check the current mode of the data stream. The `index_mode` field is `logsdb` for `logs-*-*` data streams by default.

    ```console
    GET _data_stream/logs-myapp-default
    ```

2. Set the `mode` index setting in a `@custom` component template. Use the `@custom` template of one integration or dataset to pilot the change, for example `logs-nginx.access@custom`. Use `logs@custom` to switch all `logs-*-*` data streams.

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

    If the component template already exists, add the setting to its current content. This request replaces the whole template.

3. Optionally preview the settings and mappings that the next backing index gets:

    ```console
    POST _index_template/_simulate_index/logs-myapp-default
    ```

4. Optionally roll over the data stream now. Data streams managed by {{ilm-init}} or a data stream lifecycle roll over on their own at some point.

    ```console
    POST logs-myapp-default/_rollover
    ```

5. Verify the mode. The data stream and each of its backing indices report their `index_mode` in the get data stream API response. You can also count documents per mode with {{esql}}:

    ```esql
    FROM logs-myapp-default METADATA _index_mode
    | STATS COUNT(*) BY _index_mode
    ```

## Query data streams with both index modes [migrate-mixed-modes]

Until the `logsdb` backing indices expire, a data stream holds both modes. Queries on mapped fields return the same results from both. `_source` has a different shape in each backing index, and query speed can be different for older and newer data. Update `_source` consumers before you roll over, so that they work with both shapes.

## Roll back to `logsdb` [migrate-rollback]

Remove the `mode` setting from the `@custom` component template, or set it to `logsdb`, and roll over the data stream. Backing indices that already use `logsdb_columnar` stay that way until retention deletes them, or until you reindex them.
