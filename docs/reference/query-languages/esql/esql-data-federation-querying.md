---
navigation_title: "Query datasets"
description: "Query external data with ES|QL Data Federation. Learn how the engine reduces storage reads, query external and indexed data together, and troubleshoot common issues."
applies_to:
  stack: preview 9.6+, experimental =9.5
  serverless: preview
products:
  - id: elasticsearch
---

# Query external datasets with {{esql}} Data Federation

A dataset is a read source for the standard {{esql}} pipeline. You query it with `FROM` like an index, and every processing command works the same way it does for an index.

```esql
FROM my_dataset
```

:::{tip}
:applies_to: { "stack": "preview 9.6+", "serverless": "preview" }
To query a dataset from the {{kib}} UI, click **Open in Discover** ({icon}`product_discover`) in the dataset's row on the [**Datasets** tab](esql-data-federation-manage-datasets-ui.md#view-datasets). **Discover** opens with a `FROM <dataset>` query.
:::

For a hands-on example, refer to [get started with {{esql}} Data Federation](esql-data-federation-quickstart.md).

## How external data is read

When you query a dataset, {{es}} reads data from object storage (such as Amazon S3) rather than from a local index. This means every column and every row that a query touches results in network I/O. The query engine applies several optimizations automatically, and there are things you can do to help it read less data. Your storage provider also bills for these reads. For details, refer to [](esql-data-federation-costs.md).

### Column selection

Use [`KEEP`](/reference/query-languages/esql/commands/keep.md) or [`DROP`](/reference/query-languages/esql/commands/drop.md) to select only the columns your query needs. For Parquet files, column selection pushes down to the reader so that unrequested columns are never fetched from storage. For CSV and NDJSON, the full row is read but unrequested columns are discarded early.

In practice, this can make a significant difference. A filtered query over a Parquet dataset that selects three columns reads roughly a third of the bytes that the same query reads without column selection.

### Partition pruning

When a dataset's resource path uses Hive-style partitioning (for example, `year=2024/month=3/`), the engine detects partition keys automatically and promotes them to queryable columns. A `WHERE` condition on a partition column evaluates during file discovery, before any data is read. On a two-year monthly-partitioned dataset, `WHERE year = 2024 AND month = 3` skips 23 out of 24 partitions at zero I/O cost.

A filter on a column inside the file can skip folders too, when the dataset sets [`partition_spec`](esql-data-federation-partition-spec.md). `WHERE ts > "2024-03-15T00:00:00Z"` skips folders whose time range does not overlap that filter. `::datetime` on the ISO string is optional: ES|QL casts a keyword literal to datetime on comparison with a date column. Path keys you do not list in the spec still prune on their own name.

Pruning applies when the partition filter comes before any `LIMIT`, `SORT`, or `STATS` in the query. If one of those commands sits between `FROM` and the `WHERE` on a partition column, pruning is silently skipped and every partition is read. Try to put partition filters first.

For details on partition detection modes, refer to [`partition_detection`](esql-data-federation-dataset-settings.md#partition-detection). AWS log folders use a delivery date; for VPC Flow Logs, CloudTrail, and Application Load Balancer examples, refer to [](esql-data-federation-aws-logs.md). For which globs and filters shrink the listing itself, refer to [Filters that narrow the listing](#filters-that-narrow-the-listing).

### Filter and limit pushdown

[`WHERE`](/reference/query-languages/esql/commands/where.md) conditions and [`LIMIT`](/reference/query-languages/esql/commands/limit.md) reduce how much data a query reads, but how far they push down depends on the format. For Parquet files, filters push down into the reader itself: the engine uses row-group statistics and page indexes to skip data that cannot match the filter. Only row groups whose statistics overlap the filter condition are read, and within those row groups, late materialization reads predicate columns first and materializes other columns only for rows that survive the filter.

For CSV and NDJSON, filters do not reach the reader: every row must be read and parsed, but rows that fail the filter are discarded before further processing.

```esql
FROM access_logs
| WHERE status_code >= 500
| KEEP @timestamp, status_code, request_path
| LIMIT 100
```

The general query performance advice in [optimize {{esql}} query performance](esql-query-performance.md) applies to datasets too. In particular, adding a `WHERE`, a `KEEP`, and a `LIMIT` are the three most effective ways to reduce how much data a query reads from storage.

### Caching

{{es}} caches dataset metadata on each node so that repeated queries against the same dataset don't discover files and read file metadata again each time:

- **File listings** are reused for a fixed time before {{es}} lists the storage again. A file added to or removed from the bucket becomes visible once the listing expires.
- **Inferred schemas** are invalidated when the underlying file changes.
  - {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` Additionally, a schema is reused for at most 20 minutes by default.
- {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` **Footers of columnar files**, such as Parquet footers, are kept while queries keep reading them, and dropped 5 minutes after the last read by default. Footer entries are keyed by the object's version, so a file overwritten in place is read with its new footer. Objects without a version aren't footer-cached.
- {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` **Column statistics for text files**, meaning CSV, TSV and NDJSON, are collected as a file is read, and let some aggregates be answered without reading the file again. Refer to [column statistics for text files](#column-statistics-for-text-files).

Row data itself is not cached. Unless cached statistics answer a query directly, every query reads the rows it needs from object storage, so running the same query again or refreshing a dashboard reads the data again.

To change cache sizes and TTLs, refer to [caching settings](esql-data-federation-cluster-settings.md#caching).

#### Column statistics for text files
```{applies_to}
stack: preview 9.6+
serverless: preview
```

As a CSV, TSV or NDJSON file is read, {{es}} records how many rows it has, and for each column the query itself uses, how many values and nulls that column has and its minimum and maximum. Only those columns are measured by default, so warming a file with `COUNT(*)` leaves a later `MIN` over one of its columns still reading it.

Ungrouped `COUNT(*)`, which the row count alone answers, and ungrouped `COUNT`, `MIN` or `MAX` over a plain column are what these statistics answer directly. A query is answered from them, instead of reading its files, only where they answer every aggregate it asks for and settle whatever it filters on; otherwise its files are read, as for a query that groups, an aggregate wrapping the column such as `MIN(ABS(id))`, another aggregate such as `SUM(id)`, or a column whose statistics are incomplete. [Partition pruning](#partition-pruning) drops files by path before any of this, whatever the format.

By default a minimum or maximum wider than 1 KB isn't stored, and a column whose bound is withheld keeps its counts. The limit applies to each end on its own, so a `MIN` is still answered where only the maximum was too wide, while one `STATS` asking for both reads the file for both. A comparison filter on that column can no longer skip a file on that column's bounds, although another condition that rules the file out in an `AND`, or matches every row in an `OR`, still can. When several workers read one large file, each measures only the rows it reads, so a bound can be withheld even where the file's overall minimum or maximum would have fitted.

{applies_to}`serverless: unavailable` You can configure this width limit with [`esql.external.cache.stats.max_extremum_size`](esql-data-federation-cluster-settings.md#esql-external-cache-stats-max-extremum-size).

### File discovery limits

A dataset's resource path can use [glob patterns](esql-data-federation-patterns.md) to match many files. Listing cost (objects visited in storage) is independent of the file cap (files the query keeps). A query can stay under the cap and still list the whole dataset.

These cluster settings bound file discovery:

- {applies_to}`stack: preview 9.6+` `esql.external.max_listed_objects` (default 10,000,000): the maximum number of objects visited while listing a glob, including keys that do not match the pattern and keys dropped by exclusion. Applied independently to each glob listing. A comma-separated resource of N globs therefore does N listings; a rewrite-empty fallback can list the same glob again. A `_file.*` LIKE does not shrink this count. The kept-files cap (`esql.external.max_discovered_files`) is shared across that list.
- `esql.external.max_discovered_files` (default derived from node heap, minimum 25,000, maximum 10,000,000): the maximum number of files a single dataset keeps after listing filters. The cap counts files that survive partition value filters, case-sensitive `_file.*` LIKE, and closed-range folder filters, not every listed key.
- `esql.external.max_glob_expansion` (default 100): the maximum number of concrete paths a brace pattern (`{a,b,c}`) expands to. Past this cap, the engine falls back to listing the storage instead of failing.
- {applies_to}`stack: preview 9.7+` `esql.external.max_directory_listings` (default 3,000): the ceiling on directory listings issued during one partition-pruning walk. Comma-separated resources share this ceiling.

If your dataset exceeds these limits, write a [walkable resource](esql-data-federation-patterns.md#write-the-resource-for-a-partitioned-dataset) and add partition filters, or adjust the settings. Refer to [cluster settings](esql-data-federation-cluster-settings.md) for details. For how these caps meet a wide AWS log bucket, refer to [](esql-data-federation-aws-logs.md#scale).

#### Filters that narrow the listing

The following table separates listing cost from the kept-file cap. Prefer a `key=*` Hive resource: the same filter that is only cap-safe on a bare `*` also skips folders on `key=*`.

| Glob or filter | Listing cost | Files counted toward `max_discovered_files` |
|---|---|---|
| `key=*` Hive path (`.../year=*/month=*/day=*/hour=*/*.parquet`) or a leading `**` | Matching folders when the walk completes. If the walk hits [`esql.external.max_directory_listings`](esql-data-federation-cluster-settings.md#esql-external-max-directory-listings), it can fall back to the prefix. Integer and boolean values match by type, so `6` and `06` are both kept. | Files kept after listing filters. |
| Some `key=` segments, not leading (`data/*/month=*/...`) | Whole prefix. No folder walk. | Integer and boolean `==`/`IN` drop before the cap. |
| Bare `*` (`vpc/*/*/*/*/*.parquet`) | Every object. Not a walk. | {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` Integer and boolean `==`/`IN` drop before the cap. The same filter on `key=*` also skips folders. |
| Fixed-depth template (`AWSLogs/{account}/vpcflowlogs/{region}/{year}/{month}/{day}`) | Matching folders when [`partition_detection`](esql-data-federation-dataset-settings.md#partition-detection) is `template`. A numeric `{account}` stays `*` and still walks. | Files kept after listing filters. |
| `==`, `IN`, or a single range on a partition key | Matching folders on a walkable glob. | Files kept after listing filters. |
| `==`, `IN`, or a range on `@timestamp` | Matching folders only when [`partition_spec`](esql-data-federation-partition-spec.md) binds `@timestamp` to the path. Without that spec, a file-column filter does not skip folders. | Files kept after listing filters. |
| OR of `==`/`IN` on partition columns {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` | Matching folders. | Files kept after listing filters. |
| OR of ranges on a partition key {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` | Outer bounds of the ranges, including hours between them. | Files kept after listing filters. |
| OR of two `@timestamp` windows with a temporal [`partition_spec`](esql-data-federation-partition-spec.md) {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` | Folders that overlap either window, not the gap. | Files kept after listing filters. |
| Wraparound (`hour >= 22 OR hour <= 1`) | No listing narrowing. The OR has no combined upper and lower bound, so Elasticsearch lists the superset. | Can still trip the cap. |
| Case-sensitive `_file.name` / `_file.path` LIKE | Does not shrink `max_listed_objects`. | Yes, before the cap. |
| [`FORK`](/reference/query-languages/esql/commands/fork.md) branches and [`FROM` subqueries](esql-from-subquery.md) | Repeated references to the same dataset path share one listing at resolution. Narrows only on filters identical in every branch. Subqueries over different datasets list separately. {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` An empty bounded sample stays bounded. | Shared cap on that listing. A wide shared filter can still trip it. |
| Comma-separated resources | N globs = N listings. {applies_to}`stack: preview 9.7+` They share one directory-listing ceiling. | Shared kept-files cap. |

{applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` When a listing hits `max_discovered_files` or `max_listed_objects`, the error names partition keys that had no filter. Why a folder walk stopped is included only when a walk ran.

:::{note}
:applies_to: { "stack": "preview =9.6" }
On 9.6, an OR of partition equalities does not narrow the listing. Rewrite it as `IN`: `WHERE region == "eu-west-1" OR region == "us-east-1"` becomes `WHERE region IN ("eu-west-1", "us-east-1")`. 9.7 does not need this for `==`/`IN` or for range windows.
:::

Declaring a type or format for a partition column is not supported. Every query infers partition types from the folders it lists.

## Query across datasets and indices

Datasets share the same namespace as indices, data streams, aliases, and [{{esql}} views](esql-views.md), so `FROM` resolves each name independently.

```esql
FROM speedtest_data, network_incidents METADATA _class, _name
| KEEP _class, _name, category, severity, avg_d_kbps, avg_lat_ms
| LIMIT 10
```

When sources have different schemas, columns that do not exist in a given source return `null` for rows from that source. To see which source each row came from, request a metadata column. For details, refer to [Use metadata columns](#use-metadata-columns).

- {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` Use `METADATA _name` and `METADATA _class`. `_name` returns the dataset name for dataset rows and the index name for index rows. `_class` returns `index` or `dataset`, so a query can tell the two apart without knowing the names in advance. `_index` returns `null` for dataset rows, because a dataset is not an index.
- {applies_to}`stack: experimental =9.5` Use `METADATA _index`, which returns the dataset name for dataset rows. `_class` and `_name` are not available.

A view definition can also read from a dataset. For how datasets behave inside views, refer to [](/reference/query-languages/esql/esql-views.md#data-federation-datasets).

### Match datasets with wildcards
```{applies_to}
stack: preview 9.6+, experimental =9.5
```

::::{applies-switch}

:::{applies-item} stack: preview 9.6+
By default, a wildcard does not match datasets. `FROM speedtest_data` reads the dataset, while `FROM speedtest*` resolves to indices, data streams, aliases, and views only. Registering a dataset therefore does not change what an existing wildcard query reads.

To let wildcards discover datasets, enable the `wildcards_match_datasets` query setting:

```esql
SET wildcards_match_datasets = true;
FROM speedtest*
```

You can also send it in the `_query` request body as `"settings": {"wildcards_match_datasets": true}`, or change the cluster-wide default with [`esql.query.settings.wildcards_match_datasets`](/reference/elasticsearch/configuration-reference/esql-settings.md#esql-query-settings-wildcards-match-datasets). A value set in the query overrides the request body, which overrides the cluster default.
:::

:::{applies-item} stack: experimental =9.5
A wildcard also matches datasets, so registering a dataset can change what an existing wildcard query reads.
:::

::::

## Use metadata columns

[Metadata columns](/reference/query-languages/esql/esql-metadata-fields.md) are available using the `METADATA` directive:

| Column | Returned for a dataset |
|---|---|
| `_class` {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` | `dataset` |
| `_name` {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` | The dataset name. |
| `_file.path`, `_file.name`, `_file.directory`, `_file.size`, `_file.modified` | The object each row was read from. |
| `_ignored` | null |
| `_index_mode`, `_tsid`, `_size` | null |
| `_score` | {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` `0.0`, or a real per-row value under a scoring `MATCH` or `MATCH_PHRASE`. Refer to [Use search functions](#use-search-functions).<br>{applies_to}`stack: experimental =9.5` null |
| `_index` | {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` null<br>{applies_to}`stack: experimental =9.5` The dataset name. |
| `_id` | {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` null<br>{applies_to}`stack: experimental =9.5` A synthetic row ID. |
| `_version` | {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` null<br>{applies_to}`stack: experimental =9.5` The file modification time. |
| `_source` | {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` null<br>{applies_to}`stack: experimental =9.5` The row as JSON. |

{applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` `_index`, `_id`, `_version`, and `_source` return `null` on a dataset. A dataset is not an index, and files carry no document identity, version, or stored source.

For example, this query returns file-level metadata for each matching row:

```esql
FROM access_logs METADATA _file.path, _file.name, _file.size
| KEEP _file.path, _file.name, _file.size, status_code
| LIMIT 10
```

{applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` If a field named in the `METADATA` clause matches a file column, the engine-generated value takes precedence and the file column is dropped. A warning identifies the file column that was dropped. To keep both values, rename the file column in the dataset mapping. If the query omits `METADATA`, the file column remains available as a regular data column.

## Use search functions

[Search functions](/reference/query-languages/esql/functions-operators/search-functions.md) can filter dataset rows by evaluating the query against values read from the files. This [runtime search](esql-runtime-search.md) does not use an inverted index.

Because there is no inverted index, search functions on a dataset evaluate by scanning values row by row. For large datasets where search is the primary access pattern, consider ingesting the data into {{es}} for indexed search performance.

How dataset rows contribute to `METADATA _score` depends on the version:

- {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` `MATCH` and `MATCH_PHRASE` on dataset rows contribute to the relevance score based on the `boost` option and the query terms matched. Scoring does not use BM25, because a dataset has no index statistics.
- {applies_to}`stack: experimental =9.5` Dataset rows do not contribute to `_score`.

Runtime `MATCH` on a dataset requires the query value's type to match the field's type. How it handles options and analyzers depends on the version:

- {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` Text is analyzed with the standard analyzer unless a values analyzer is declared through [`TO_TEXT`](functions-operators/type-conversion-functions/to_text.md)'s `analyzer` option. `MATCH`'s own `analyzer` option applies to the query string only, and defaults to the values analyzer.
- {applies_to}`stack: experimental =9.5` `MATCH` does not accept function options, and text is analyzed with a fixed standard analyzer.

The following search functions are available for datasets:

| Function | Stack |
|---|---|
| [`MATCH`](functions-operators/search-functions/match.md) | {applies_to}`stack: preview 9.6+, experimental =9.5` {applies_to}`serverless: preview` |
| [`MATCH_PHRASE`](functions-operators/search-functions/match_phrase.md) | {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` |
| [`KNN`](functions-operators/dense-vector-functions/knn.md) on a `dense_vector` column | {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` |
| `_score` for dataset rows | {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` |

## Work with values in CSV and TSV files [csv-tsv-values]

CSV and TSV files store every value as text. Unless you [declare the schema](esql-data-federation-schema.md#declare-a-schema-explicitly), {{es}} infers each column's type from a sample of rows. This affects how you aggregate numbers and how you find missing values.

### Convert numeric columns before you aggregate

A column is inferred as a number only when every sampled value is a number, empty, or `null`. A single other value, such as `-` or `N/A`, makes the whole column `keyword`.

{applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` To check a column's type, run [`DESCRIBE`](commands/describe.md) on the dataset.

Numeric aggregations such as [`SUM`](functions-operators/aggregation-functions/sum.md) and [`AVG`](functions-operators/aggregation-functions/avg.md) don't accept `keyword`, so convert the column first, for example with [`TO_LONG`](functions-operators/type-conversion-functions/to_long.md):

```esql
FROM my_dataset
| EVAL bytes = TO_LONG(bytes)
| STATS total_bytes = SUM(bytes)
```

Values that can't be converted, such as `-`, become `null` and the response includes a warning. To get the right type in every query, [declare the column's type](esql-data-federation-schema.md#declare-a-schema-explicitly) and set [`null_value`](esql-data-federation-dataset-settings.md#csv-null-value) to the placeholder.

### Match placeholders for missing values

A placeholder for a missing value, such as `-` or `N/A`, reads as that text, so [`IS NULL`](functions-operators/operators.md#esql-is_null) doesn't match it. In a `keyword` column, the text `null` also reads as text. To read a placeholder as null, set the dataset's [`null_value`](esql-data-federation-dataset-settings.md#csv-null-value) setting to it. Otherwise, match the placeholder in the query:

```esql
FROM my_dataset
| WHERE status IS NULL OR status == "-"
```

## Limitations

The limitations below include operations that require structures available only in an {{es}} index, such as the inverted index, doc values, or time series metadata, as well as unsupported data shapes. Unsupported operations fail with a clear error; representation limitations are described in the table.

| Operation | Reason | Error |
|---|---|---|
| `LOOKUP JOIN`, with a dataset as the lookup target | A dataset works as the left (source) side of the join. The lookup target must be an {{es}} index. | `LOOKUP JOIN against a dataset is not supported; dataset(s) requested: [...]` |
| `TS` (time series) | A time-series source must be an {{es}} index. | `TS command is not supported for datasets; dataset(s) requested: [...]` |
| Search functions | Search functions work on datasets as runtime search functions, scanning values row by row without an inverted index. Availability varies by version. Refer to the [availability table](#use-search-functions). | `… cannot operate on [<field>], which is not a field from an index mapping (the source is a federated data source, not an index)` |
| `KNN` {applies_to}`stack: experimental =9.5` | `KNN` requires a vector field from an index mapping, which a dataset does not have. | `… cannot operate on [<field>], which is not a field from an index mapping (the source is a federated data source, not an index)` |
| `KNN` {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` | `KNN` performs an exact search over every row instead of an approximate search. Dataset columns don't map to `dense_vector`, so create one at query time with [`TO_DENSE_VECTOR`](/reference/query-languages/esql/functions-operators/type-conversion-functions/to_dense_vector.md) or with the [`DENSE_VECTOR`](commands/dense-vector.md) command. | |
| More than 8 sources in one `FROM` {applies_to}`stack: experimental =9.5` | A `FROM` that includes datasets runs one execution branch per resolved source, up to a limit of 8 branches. Query fewer sources together. | |
| More sources in one `FROM` than `max_branch_count_per_merge` allows | A `FROM` that includes datasets runs one execution branch per resolved source. Query fewer sources together.<br><br>- {applies_to}`serverless: preview` The limit is 8 and you can't change it.<br><br>- {applies_to}`stack: preview 9.6+` The limit is the [`esql.query.max_branch_count_per_merge`](/reference/elasticsearch/configuration-reference/esql-settings.md#esql-query-max-branch-count-per-merge) cluster setting. You can raise it. | |
| A column with conflicting types across sources | When you query a dataset together with other sources and the same column has types that cannot be reconciled, the query fails rather than returning mixed types. | `Column [<name>] has conflicting data types in subqueries` |
| A file column whose name matches a requested `METADATA` name {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` | The engine-generated value replaces the file column. Rename the file column in the dataset mapping to keep both. | A warning names the dropped column. |
| Document-level security (DLS) and field-level security (FLS) | A dataset's `read` grant cannot carry document- or field-level security. Queries where DLS or FLS applies to a dataset are rejected during authorization. The same check covers [{{esql}} views](esql-views.md). | `Datasets with document or field level security restrictions are not supported. Remove DLS/FLS restrictions from the affected datasets in the role definition, or exclude them from the request.` |
| [Cross-cluster search](/reference/query-languages/esql/esql-cross-clusters.md) {applies_to}`stack: preview 9.6+` | Only local datasets can be queried. A dataset on a remote cluster is invisible: a wildcard that matches its name returns that cluster's indices beside it, and naming it directly resolves to nothing, so the remote's `skip_unavailable` setting decides whether the query fails or that cluster is skipped. | `Unknown index [<cluster>:<dataset>]`, when `skip_unavailable` is `false`. |
| [Cross-cluster search](/reference/query-languages/esql/esql-cross-clusters.md) {applies_to}`stack: experimental =9.5` | Only local datasets can be queried. A query that matches a remote dataset fails. | `ES\|QL queries with remote datasets are not supported. Matched [...]` |
| [Cross-project search](/reference/query-languages/esql/esql-cross-serverless-projects.md#federated-datasets-across-projects) {applies_to}`serverless: preview` | Only datasets in the origin project can be queried. Datasets in linked projects are invisible. An unqualified name that matches a dataset in the origin project also reads indices with that name in linked projects. | |
| Snapshot and restore {applies_to}`stack: preview 9.6+` | Data sources and datasets are included in snapshots when `include_global_state=true`. After a restore, data source configuration (non-credential settings) and datasets are recovered, but credentials must be re-entered because they are stripped from the snapshot blob. Data sources and datasets that were not present at snapshot time are removed when global state is restored. | |
| Snapshot and restore {applies_to}`stack: experimental =9.5` | Data sources and datasets cannot be snapshotted or restored. | |
| Windows {applies_to}`self:` | {{esql}} Data Federation isn't available on Windows. If you explicitly set `esql.federation.enabled` to `true` on a Windows node, {{es}} ignores it and logs an error at startup. The node still starts. | |
| Archived S3 storage classes | Objects in the S3 Glacier Flexible Retrieval or S3 Glacier Deep Archive storage classes cannot be read in real time. The same applies to objects that have transitioned to the Archive Access or Deep Archive Access tiers within S3 Intelligent-Tiering. Objects in other Intelligent-Tiering tiers are not affected. A `GetObject` call to archived objects returns `InvalidObjectState` until the object is restored. Restore the objects before querying. S3 Glacier Instant Retrieval is also not affected because it supports real-time access. | {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` `External data object [<object>] is archived (HTTP 403 InvalidObjectState). It is in storage class [<class>]; restore it, or wait for a restore in progress to finish, before reading it.` |
| Parquet MAP, nested LIST, and VARIANT | These complex types are not currently supported and return null. STRUCT is supported and flattened to dot-notation column names (for example, `address.city`). | |
| `null` elements inside a Parquet LIST | An {{esql}} multivalued field cannot hold `null`, so a `null` element inside a list is omitted and the column returns fewer values than the file holds. A list of `[1, null, 2]` reads as `[1, 2]`, and a list whose elements are all `null` reads as `null`. The response includes a warning naming the affected columns. | |

## Troubleshooting

If a query against a dataset returns unexpected results or errors, check the following common causes.

Unexpected nulls in query results
:   If you query a dataset and an index together with `FROM`, columns that do not exist in one source return null for rows from that source. To check which source each row came from, refer to [Query across datasets and indices](#query-across-datasets-and-indices).

    Complex Parquet types MAP, nested LIST, and VARIANT also return null, because they are not currently supported.

Slow queries
:   Add [`KEEP`](/reference/query-languages/esql/commands/keep.md) to select only the columns you need, add a [`WHERE`](/reference/query-languages/esql/commands/where.md) filter, and add a [`LIMIT`](/reference/query-languages/esql/commands/limit.md). For Parquet datasets, these push down to the reader and can significantly reduce the amount of data read from storage. Check the number of files your dataset's resource path resolves to. Large file counts increase query planning time. Refer to [Write the resource for a partitioned dataset](esql-data-federation-patterns.md#write-the-resource-for-a-partitioned-dataset) and [Filters that narrow the listing](#filters-that-narrow-the-listing).

    {applies_to}`elasticsearch: preview` If you expect an increase in federated query load, increase [Minimum Search VCUs](docs-content://deploy-manage/deploy/elastic-cloud/project-settings.md#minimum-search-vcus) in your project settings to pre-scale the Search tier ahead of it.

    {applies_to}`stack: preview 9.6+, experimental =9.5` {applies_to}`serverless: preview` To end a long query against a dataset and get the rows produced so far, run it as an [async query](/reference/query-languages/esql/esql-rest.md#esql-rest-async-query) and stop it with the async stop API. The response returns those rows with `is_partial: true`. If the query already finished, the response has `is_partial: false`.

`Glob pattern discovered too many files` or `Glob pattern listed too many objects`
:   Narrow the resource to `key=*` Hive folders or a fixed-depth template with [`partition_detection`](esql-data-federation-dataset-settings.md#partition-detection) set to `template`, and filter every partition key you can. Put those filters before `LIMIT`, `SORT`, or `STATS`. A wraparound such as `hour >= 22 OR hour <= 1` does not narrow the listing. {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` The error names partition keys that had no filter. Why a folder walk stopped is included only when a walk ran. Refer to [Filters that narrow the listing](#filters-that-narrow-the-listing).

503 error when creating a data source with credentials
:   {{es}} encrypts credentials before storing them. If the cluster state encryption key is not available, the request returns `503 SERVICE_UNAVAILABLE`. Refer to [credential encryption](esql-data-federation-security.md#credential-encryption) for details.

503 error after changing a dataset or adding a node {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview`
:   A node that has not yet applied a recent dataset change, or that has just joined the cluster, cannot read external data until it catches up. {{es}} waits briefly for it. If it does not catch up in time, the query fails with a retryable `503` error whose `external_condition` is `worker_not_ready`. Retry the query.

$$$unknown-index-dataset$$$

`Unknown index` or `external data sources are not available` error for a dataset that exists
:   A query on a dataset fails when {{esql}} Data Federation is off on a node that the query uses:

    - Off on the coordinating node: `Unknown index [<dataset>]`
    - Off on a data node that the query reads from: `external data sources are not available`

    Check that [`esql.federation.enabled`](esql-data-federation-cluster-settings.md#esql-federation-enabled) isn't `false` on any node.

    :::{dropdown} During a rolling upgrade from 9.5
    Queries can fail with either error until the upgrade finishes, because upgraded nodes have the feature on and older nodes have it off. Data sources and datasets stay in the cluster state and aren't changed.<br><br>To avoid this, wait until the upgrade finishes before you create or query datasets. Or add `esql.federation.enabled: false` to every node before you upgrade, then remove it and restart each node afterwards.

    :::

New files not appearing in query results
:   {{es}} caches file listings for each dataset. A file added to or removed from the bucket might not show up until the listing cache expires. Lower the listing cache TTL when new or removed files must be visible sooner. Refer to [caching settings](esql-data-federation-cluster-settings.md#caching).

Columns with unexpected types or missing values
:   When {{es}} infers a dataset's schema from its files, it might infer types differently than you expect. For example, a date column might appear as a keyword if the values do not match the default datetime format. To inspect the inferred types, refer to [check field mappings](esql-data-federation-quickstart.md#check-field-mappings).

    {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` Run [`DESCRIBE`](commands/describe.md) on the dataset to list each column and its type.

    [Declare the schema explicitly](esql-data-federation-schema.md#declare-a-schema-explicitly) to control column types, or adjust the `datetime_format` setting for [CSV and TSV](esql-data-federation-dataset-settings.md#csv-datetime-format) or [NDJSON](esql-data-federation-dataset-settings.md#ndjson-datetime-format). If some rows have null values for a column that exists in other files, review [schema inference and resolution](esql-data-federation-schema.md).

Access denied or connection errors
:   Credential and permission errors appear at query time, not when the data source or dataset is created. For each access denied message and the permission it needs, refer to [troubleshoot access errors](esql-data-federation-s3.md#s3-access-errors) for Amazon S3, and verify that the region is correct.

## Next steps

Use the following resources to tune queries and dataset behavior:

- To register a dataset over VPC Flow Logs, CloudTrail, or ALB logs, refer to [](esql-data-federation-aws-logs.md).
- To write a `key=*` Hive resource or a fixed-depth template, refer to [Write the resource for a partitioned dataset](esql-data-federation-patterns.md#write-the-resource-for-a-partitioned-dataset).
- To adjust caching TTLs, file-discovery limits, or request concurrency, refer to [cluster settings](esql-data-federation-cluster-settings.md).
- To control column types or rename columns, [declare the dataset schema explicitly](esql-data-federation-schema.md#declare-a-schema-explicitly).
- For general {{esql}} tuning advice that also applies to datasets, refer to [optimize {{esql}} query performance](esql-query-performance.md).
- {applies_to}`elasticsearch: preview` To pre-scale the Search tier ahead of an expected increase in federated query load, increase [Minimum Search VCUs](docs-content://deploy-manage/deploy/elastic-cloud/project-settings.md#minimum-search-vcus) in your project settings.
