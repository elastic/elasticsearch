---
applies_to:
  stack:
  serverless:
navigation_title: "Metadata fields"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql-metadata-fields.html
---

# {{esql}} metadata fields [esql-metadata-fields]

{{esql}} can access [metadata fields](/reference/elasticsearch/mapping-reference/document-metadata-fields.md).

To access these fields, use the `METADATA` directive with the [`FROM`](/reference/query-languages/esql/commands/from.md) source command. For example:

```esql
FROM index METADATA _index, _id
```

## Available metadata fields

### Source metadata fields
```{applies_to}
stack: ga 9.6+
```

The following fields identify the source that produced each row:

| Metadata field | Type | Description |
|---------------|------|-------------|
| `_class` | [keyword](/reference/elasticsearch/mapping-reference/keyword.md) | What kind of source the row came from: `index`, `view`, `subquery`, or `dataset`. |
| `_name` | [keyword](/reference/elasticsearch/mapping-reference/keyword.md) | What the source is called: the index name on an index, the view name on a view, the name of a [`LET`](/reference/query-languages/esql/directives/let.md) named subquery {applies_to}`stack: ga 9.7+`, `null` on any other subquery, and the dataset name on a dataset. |

### Index metadata fields

The following fields describe index and document metadata:

| Metadata field | Type | Description |
|---------------|------|-------------|
| [`_id`](/reference/elasticsearch/mapping-reference/mapping-id-field.md) | [keyword](/reference/elasticsearch/mapping-reference/keyword.md) | Unique document ID. |
| [`_ignored`](/reference/elasticsearch/mapping-reference/mapping-ignored-field.md) | [keyword](/reference/elasticsearch/mapping-reference/keyword.md) | Names every field in a document that was ignored when the document was indexed. |
| [`_index`](/reference/elasticsearch/mapping-reference/mapping-index-field.md) | [keyword](/reference/elasticsearch/mapping-reference/keyword.md) | Index name. |
| `_index_mode` | [keyword](/reference/elasticsearch/mapping-reference/keyword.md) | [Index mode](/reference/elasticsearch/index-settings/index-modules.md#index-mode-setting). For example: `standard`, `lookup`, or `logsdb`. |
| `_score` | [`float`](/reference/elasticsearch/mapping-reference/number.md) | Query relevance score (when enabled). Scores are updated when using [full text search functions](/reference/query-languages/esql/functions-operators/search-functions.md). To boost `_score` by distance, refer to [](/reference/query-languages/esql/esql-decay-scoring.md). {applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga` A [runtime search](/reference/query-languages/esql/esql-runtime-search.md#esql-runtime-search-scoring) scores without BM25 and contributes to `_score` only after it runs. |
| `_slice` {applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` | [keyword](/reference/elasticsearch/mapping-reference/keyword.md) | Slice of the document in a [slice index](/reference/elasticsearch/index-settings/slice-indices.md), `null` for documents of other indices. A query of a slice index must filter on `_slice`. Refer to [Slice indices](/reference/elasticsearch/index-settings/slice-indices.md#slice-esql). |
| `_size` | [`integer`](/reference/elasticsearch/mapping-reference/number.md) | Size in bytes of the original `_source` field when the [mapper-size plugin](../../elasticsearch-plugins/mapper-size.md) is enabled. |
| [`_source`](/reference/elasticsearch/mapping-reference/mapping-source-field.md) | Special `_source` type | Original JSON document body passed at index time (or a reconstructed version if [synthetic `_source`](/reference/elasticsearch/mapping-reference/mapping-source-field.md#synthetic-source) is enabled). |
| `_version` | [`long`](/reference/elasticsearch/mapping-reference/number.md) | Document version number |

## Usage and limitations

- Most index metadata fields are available only for index sources. When a field is unavailable for a given source, its value is `null`. For source-specific behavior, refer to [views](esql-views.md#views-with-metadata), [subqueries](esql-from-subquery.md#subqueries-with-metadata), and [datasets](esql-data-federation-querying.md#use-metadata-columns).
- The `_source` type is not supported by functions
- Only the `FROM` command supports the `METADATA` directive
- Once enabled, metadata fields work like regular index fields

## Examples

### Basic metadata usage

Once enabled, metadata fields are available to subsequent processing commands, just like other index fields:

```esql
FROM ul_logs, apps METADATA _index, _version
| WHERE id IN (13, 14) AND _version == 1
| EVAL key = CONCAT(_index, "_", TO_STR(id))
| SORT id, _index
| KEEP id, _index, _version, key
```

| id:long | _index:keyword | _version:long | key:keyword |
| --- | --- | --- | --- |
| 13 | apps | 1 | apps_13 |
| 13 | ul_logs | 1 | ul_logs_13 |
| 14 | apps | 1 | apps_14 |
| 14 | ul_logs | 1 | ul_logs_14 |

### Metadata fields and aggregations

Similar to index fields, once an aggregation is performed, a metadata field will no longer be accessible to subsequent commands, unless used as a grouping field:

```esql
FROM employees METADATA _index, _id
| STATS max = MAX(emp_no) BY _index
```

| max:integer | _index:keyword |
| --- | --- |
| 10100 | employees |

### Sort results by search score

```esql
FROM products METADATA _score
| WHERE MATCH(description, "wireless headphones")
| SORT _score DESC
| KEEP name, description, _score
```

:::{tip}
Refer to [{{esql}} for search](docs-content://solutions/search/esql-for-search.md#esql-for-search-scoring) for more information on relevance scoring and how to use `_score` in your queries.
:::

### Scores across mixed sources

A [subquery](esql-from-subquery.md#subqueries-with-metadata) or [view](esql-views.md#views-with-metadata) returns `null` for `_score` when its output does not contain that field. This example combines rows from a subquery over `languages` with rows read directly from the same index:

:::{include} _snippets/generated/x-pack-esql/commands/examples/metadata-views-and-subqueries.csv-spec/scoresAcrossMixedSources.md
:::

The `WHERE` filter applies to both sources. The index rows return a score from `MATCH`. The subquery rows return `null`, because the subquery does not produce `_score`. The example only checks that each score is positive, because the score values depend on how many shards the index has. A descending sort places `null` values first by default, so use `DESC NULLS LAST` to keep rows without scores after scored rows, as shown in the example.

### Retrieving _source

Using _`source` is useful when you want to retrieve most or all fields from a document.

You should consider retrieving `_source` instead of individual fields when:
- You need several fields from a document, and most of them are text fields.
- You have long text fields or geoshape fields in your documents.
- You want the original document instead of the indexed values for your fields.
- You have nested objects or arrays that you want to preserve in their original structure.


You might want to avoid retrieving `_source` when:
- Your fields are stored as [doc_values](/reference/elasticsearch/mapping-reference/doc-values.md). `doc_values` access is faster than _`source`.
- Your index uses [synthetic source](/reference/elasticsearch/mapping-reference/mapping-source-field.md#synthetic-source). Accessing _`source` in synthetic source mode has a performance penalty.
- The text fields you need are [stored fields](/reference/elasticsearch/mapping-reference/mapping-store.md).

Using `_source` or selecting fields are both valid options, but can have performance and data format implications that you should consider based on your use case.
