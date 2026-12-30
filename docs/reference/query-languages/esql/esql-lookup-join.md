---
applies_to:
   stack: preview =9.0, ga 9.1+
   serverless: ga
navigation_title: "Join data with LOOKUP JOIN"
mapped_pages:
 - https://www.elastic.co/guide/en/elasticsearch/reference/8.18/_lookup_join.html
---

# Join data from multiple indices with `LOOKUP JOIN` [esql-lookup-join-reference]

The {{esql}} [`LOOKUP JOIN`](/reference/query-languages/esql/commands/lookup-join.md) processing command combines data from your {{esql}} query results table with matching records from a specified lookup index. It adds fields from the lookup index as new columns to your results table based on matching values in the join field.

Teams often have data scattered across multiple indices – like logs, IPs, user IDs, hosts, employees etc. Without a direct way to enrich or correlate each event with reference data, root-cause analysis, security checks, and operational insights become time-consuming.

For example, you can use `LOOKUP JOIN` to:

* Retrieve environment or ownership details for each host to correlate your metrics data.
* Quickly see if any source IPs match known malicious addresses.
* Tag logs with the owning team or escalation info for faster triage and incident response.

## Compare with `ENRICH`

[`LOOKUP JOIN`](/reference/query-languages/esql/commands/lookup-join.md) is similar to [`ENRICH`](/reference/query-languages/esql/commands/enrich.md) in the fact that they both help you join data together. You should use `LOOKUP JOIN` when:

* Your enrichment data changes frequently
* You want to avoid index-time processing
* You want SQL-like behavior, so that multiple matches result in multiple rows
* You need to match on any field in a lookup index
* You use document or field level security
* You want to restrict users to use only specific lookup indices
* You do not need to match using ranges or spatial relations

## Syntax reference

Refer to [`LOOKUP JOIN`](/reference/query-languages/esql/commands/lookup-join.md) for the detailed syntax reference.

## How the command works [esql-how-lookup-join-works]

The `LOOKUP JOIN` command adds fields from the lookup index as new columns to your results table based on matching values in the join field.

The command requires two parameters:
* The name of the lookup index (which must have the `lookup` [`index.mode setting`](/reference/elasticsearch/index-settings/index-modules.md#index-mode-setting)) {applies_to}`vectordb: unavailable`
* The join condition. Can be one of the following:
   * A single field name
   * A comma-separated list of field names {applies_to}`stack: ga 9.2+`
   * An expression with one or more join conditions linked by `AND`. {applies_to}`stack: preview 9.2-9.5, ga 9.6+` {applies_to}`serverless: ga`
   * An expression that includes [Full Text Functions](/reference/query-languages/esql/functions-operators/search-functions.md) and other Lucene pushable functions applied only to fields from the lookup index {applies_to}`stack: preview 9.3-9.5, ga 9.6+` {applies_to}`serverless: ga`

```esql
LOOKUP JOIN <lookup_index> ON <field_name>  # Join on a single field
LOOKUP JOIN <lookup_index> ON <field_name1>, <field_name2>, <field_name3>  # Join on multiple fields
LOOKUP JOIN <lookup_index> ON <left_field> == <lookup_field>  # Join on fields with different names
LOOKUP JOIN <lookup_index> ON <left_field1> >= <lookup_field1> AND <left_field2> == <lookup_field2>  # Join on expression
LOOKUP JOIN <lookup_index> ON MATCH(lookup_field, "search term") AND <left_field> == <lookup_field>  # Join with Full Text Functions
```

:::{image} ../images/esql-lookup-join.png
:alt: Illustration of the `LOOKUP JOIN` command, where the input table is joined with a lookup index to create an enriched output table.
:::

If you're familiar with SQL, `LOOKUP JOIN` has left-join behavior. This means that if no rows match in the lookup index, the incoming row is retained and `null`s are added. If many rows in the lookup index match, `LOOKUP JOIN` adds one row per match.

### Cross-cluster support

```{applies_to}
stack: ga 9.2.0+
```

Remote lookup joins are supported in [cross-cluster queries](/reference/query-languages/esql/esql-cross-clusters.md).

By default, {{esql}} resolves the lookup index on every cluster in the query and each cluster joins against its own local index with that name. This follows the same pattern as [remote mode Enrich](/reference/query-languages/esql/esql-cross-clusters.md#esql-enrich-remote).

If the lookup index is missing from one or more remote clusters, use [coordinator mode](#coordinator-mode).

```esql
FROM log-cluster-*:logs-* | LOOKUP JOIN hosts ON source.ip
```

### Cross-{{serverless-short}} project support
```{applies_to}
serverless: ga
```

`LOOKUP JOIN` is also supported in [cross-project search (CPS)](/reference/query-languages/esql/esql-cross-serverless-projects.md).

By default, {{esql}} resolves the lookup index on every project in the query and each project joins against its own local index with that name. In this case, the lookup index must exist on every project being queried.

If the lookup index is missing from one or more linked projects, use [coordinator mode](#coordinator-mode).

### Run `LOOKUP JOIN` on coordinating node [coordinator-mode]

```{applies_to}
stack: ga 9.6+
serverless: ga
```

In cross-cluster or cross-project queries, you can prefix the index name with `_coordinator:` to run the lookup on the local cluster or origin project instead of on each remote cluster or linked project.

Use this when the lookup index is missing from one or more remote clusters or linked projects in the query, or when you need `LOOKUP JOIN` after pipeline-breaking commands such as `STATS`, `LIMIT`, or `SORT`.

```esql
FROM *:data | LOOKUP JOIN _coordinator:lookup-index ON field
```

The lookup runs against the local lookup index on the coordinating node rather than against lookup index copies on each remote cluster.
The join runs on the coordinating node and reads the lookup index from the local cluster or origin project only.

Source rows from remote clusters or linked projects are still queried, then joined against that single lookup index.

Note the following constraints specific to coordinator mode:

* On {{stack}} deployments, the remote cluster name `_coordinator` is reserved. If a remote cluster is registered under that name, coordinator mode cannot be used. The query fails with a validation error until the remote cluster is renamed.
* After a coordinator `LOOKUP JOIN`, remote operations are not supported in the same query. Specifically, a `LOOKUP JOIN` (without the `_coordinator:` prefix) and `ENRICH _remote:` cannot appear later in the pipeline.

## Example

You can run this example for yourself if you'd like to see how it works, by setting up the indices and adding sample data.

### Sample data
:::{dropdown} Expand for setup instructions

**Set up indices**

First let's create two indices with mappings: `threat_list` and `firewall_logs`.

```console
PUT threat_list
{
  "settings": {
    "index.mode": "lookup" <1>
  },
  "mappings": {
    "properties": {
      "source.ip": { "type": "ip" },
      "threat_level": { "type": "keyword" },
      "threat_type": { "type": "keyword" },
      "last_updated": { "type": "date" }
    }
  }
}
```
1. The lookup index must use this mode

```console
PUT firewall_logs
{
  "mappings": {
    "properties": {
      "timestamp": { "type": "date" },
      "source.ip": { "type": "ip" },
      "destination.ip": { "type": "ip" },
      "action": { "type": "keyword" },
      "bytes_transferred": { "type": "long" }
    }
  }
}
```

**Add sample data**

Next, let's add some sample data to both indices. The `threat_list` index contains known malicious IPs, while the `firewall_logs` index contains logs of network traffic.

```console
POST threat_list/_bulk
{"index":{}}
{"source.ip":"203.0.113.5","threat_level":"high","threat_type":"C2_SERVER","last_updated":"2025-04-22"}
{"index":{}}
{"source.ip":"198.51.100.2","threat_level":"medium","threat_type":"SCANNER","last_updated":"2025-04-23"}
```

```console
POST firewall_logs/_bulk
{"index":{}}
{"timestamp":"2025-04-23T10:00:01Z","source.ip":"192.0.2.1","destination.ip":"10.0.0.100","action":"allow","bytes_transferred":1024}
{"index":{}}
{"timestamp":"2025-04-23T10:00:05Z","source.ip":"203.0.113.5","destination.ip":"10.0.0.55","action":"allow","bytes_transferred":2048}
{"index":{}}
{"timestamp":"2025-04-23T10:00:08Z","source.ip":"198.51.100.2","destination.ip":"10.0.0.200","action":"block","bytes_transferred":0}
{"index":{}}
{"timestamp":"2025-04-23T10:00:15Z","source.ip":"203.0.113.5","destination.ip":"10.0.0.44","action":"allow","bytes_transferred":4096}
{"index":{}}
{"timestamp":"2025-04-23T10:00:30Z","source.ip":"192.0.2.1","destination.ip":"10.0.0.100","action":"allow","bytes_transferred":512}
```
:::

### Query the data

```esql
FROM firewall_logs # The source index
| LOOKUP JOIN threat_list ON source.ip # The lookup index and join field
| WHERE threat_level IS NOT NULL # Filter for rows non-null threat levels
| SORT timestamp # LOOKUP JOIN does not guarantee output order, so you must explicitly sort the results if needed
| KEEP source.ip, action, threat_type, threat_level # Keep only relevant fields
| LIMIT 10 # Limit the output to 10 rows
```

### Response

A successful query will output a table. In this example, you can see that the `source.ip` field from the `firewall_logs` index is matched with the `source.ip` field in the `threat_list` index, and the corresponding `threat_level` and `threat_type` fields are added to the output.

|source.ip|action|threat_type|threat_level|
|---|---|---|---|
|203.0.113.5|allow|C2_SERVER|high|
|198.51.100.2|block|SCANNER|medium|
|203.0.113.5|allow|C2_SERVER|high|

### Additional examples

Refer to the examples section of the [`LOOKUP JOIN`](/reference/query-languages/esql/commands/lookup-join.md) command reference for more examples.

## Prerequisites [esql-lookup-join-prereqs]

### Index configuration

Indices used for lookups must be configured with the [`lookup` index mode](/reference/elasticsearch/index-settings/index-modules.md#index-mode-setting). {applies_to}`vectordb: unavailable`

### Find existing lookup indices

```{applies_to}
stack: ga 9.2+
serverless: ga
```

To list the lookup indices you can join against, use the [resolve index API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-resolve-index) with the `mode` filter:

```console
GET /_resolve/index/*?mode=lookup
```

Without the filter, the response includes a `mode` value for each index.

### Data type compatibility

Join keys must have compatible data types between the source and lookup indices. Types within the same compatibility group can be joined together:

| Compatibility group    | Types                                                                               | Notes                                                                            |
|------------------------|-------------------------------------------------------------------------------------|----------------------------------------------------------------------------------|
| **Numeric family**     | `byte`, `short`, `integer`, `long`, `half_float`, `float`, `scaled_float`, `double` | All compatible                    |
| **Keyword family**     | `keyword`, `text.keyword`                                                           | Text fields only as join key on left-hand side and must have `.keyword` subfield |
| **Date (Exact)**       | `date`                                                                              | Must match exactly                                                               |
| **Date Nanos (Exact)** | `date_nanos`                                                                        | Must match exactly                                                               |
| **Boolean**            | `boolean`                                                                           | Must match exactly                                                               |

```{tip}
To obtain a join key with a compatible type, use a [conversion function](/reference/query-languages/esql/functions-operators/type-conversion-functions.md) if needed.
```

### Unsupported Types

In addition to the [{{esql}} unsupported field types](/reference/query-languages/esql/limitations.md#_unsupported_types), `LOOKUP JOIN` does not support:

* `VERSION`
* `UNSIGNED_LONG`
* Spatial types like `GEO_POINT`, `GEO_SHAPE`
* Temporal intervals like `DURATION`, `PERIOD`

```{note}
For a complete list of all types supported in `LOOKUP JOIN`, refer to the [`LOOKUP JOIN` supported types table](/reference/query-languages/esql/commands/lookup-join.md).
```

## Usage notes

This section covers important details about `LOOKUP JOIN` that impact query behavior and results. Review these details to ensure your queries work as expected and to troubleshoot unexpected results.

### Handling name collisions

When fields from the lookup index match existing column names, the new columns override the existing ones.
Before the `LOOKUP JOIN` command, preserve columns by either:

* Using `RENAME` to assign non-conflicting names
* Using `EVAL` to create new columns with different names

### Sorting behavior

The output rows produced by `LOOKUP JOIN` can be in any order and may not
respect preceding `SORT`s. To guarantee a certain ordering, place a `SORT` after
any `LOOKUP JOIN`s.

## Limitations

The following are the current limitations with `LOOKUP JOIN`:

* Indices in [`lookup` mode](/reference/elasticsearch/index-settings/index-modules.md#index-mode-setting) are always single-sharded.
* {applies_to}`{"stack": "preview 9.6+, experimental =9.5", "serverless": "preview"}` The lookup target can't be an [{{esql}} Data Federation dataset](/reference/query-languages/esql/esql-data-federation-datasets.md). A dataset can be the source of the query that runs `LOOKUP JOIN`.
* Cross cluster search is unsupported in versions prior to `9.2.0`. Both source and lookup indices must be local for these versions.
* In Stack versions `9.0-9.1`,`LOOKUP JOIN` can only use a single match field and a single index. Wildcards are not supported.
  * Aliases, datemath, and datastreams are supported, as long as the index pattern matches a single concrete index {applies_to}`stack: ga 9.1.0`.
* The name of the match field in `LOOKUP JOIN lu_idx ON match_field` must match an existing field in the query.
  * {applies_to}`stack: preview 9.2-9.5, ga 9.6+` {applies_to}`serverless: ga` To match fields with different names, use a join expression such as `ON left_field == lookup_field`. For an example, refer to [Join on fields with different names](/reference/query-languages/esql/commands/lookup-join.md#join-on-fields-with-different-names).
  * {applies_to}`stack: preview =9.0, ga 9.1` Use `RENAME` or `EVAL` to give the match field the same name in both indices.
* The query will circuit break if there are too many matching documents in the lookup index, or if the documents are too large. More precisely, `LOOKUP JOIN` works in batches of, normally, about 10,000 rows; a large amount of heap space is needed if the matching documents from the lookup index for a batch are multiple megabytes or larger. This is roughly the same as for `ENRICH`.
* Cross-cluster or cross-project `LOOKUP JOIN` cannot be used after a command that runs on the querying cluster. This includes all pipeline-breaking commands — `STATS`, `INLINE STATS`, `SORT`, `LIMIT`, `TS_INFO`, and `METRICS_INFO` among them — and any command that only ever runs on the querying cluster, such as `CHANGE_POINT`, `FORK`, `FUSE`, `RERANK`, `COMPLETION`, `DECISION`, `MMR`, and coordinator-side `ENRICH`. Use the [`_coordinator:` prefix](#coordinator-mode) to avoid this restriction.
