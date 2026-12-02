---
navigation_title: "Schema inference"
description: "Learn how ES|QL Data Federation infers, merges, and selects schemas for datasets that span files in external storage."
applies_to:
  stack: preview 9.6+, experimental =9.5
  serverless: preview
products:
  - id: elasticsearch
---

# Schema inference for datasets in {{esql}} Data Federation

A dataset's schema defines the columns and data types that queries can use. A dataset can get its schema in three ways:

- **Infer every column:** Columns and types are discovered from the dataset's files. Each file's [format](#schema-sources-by-file-format) determines how its schema is found, and the [schema resolution strategy](#choose-a-schema-resolution-strategy) combines schemas from multiple files.
- **Declare every column:** Only the columns you [declare](#declare-a-schema-explicitly) are available, and nothing is inferred.
- **Declare some columns and infer the rest:** Declared columns override what's inferred for them, and every other column is still inferred.

## Schema sources by file format

The following table shows where each [supported file format](esql-data-federation-file-formats.md) gets its schema and how it names columns:

| Format | Schema source | Column names |
|---|---|---|
| Parquet | File metadata | Field names. Nested fields use dotted names, such as `user.id`. |
| CSV and TSV with a header row | Sampled rows | Header names |
| CSV and TSV without a header row | Sampled rows | `col0`, `col1`, and so on, by position. The [`column_prefix`](esql-data-federation-dataset-settings.md#csv-column-prefix) setting controls the prefix. |
| NDJSON | Sampled rows | JSON keys. Nested objects use dotted names, such as `user.id`. |

Parquet metadata can also contain column statistics and bloom filters that let queries skip irrelevant data. For text formats, use `schema_sample_size` for [CSV and TSV](esql-data-federation-dataset-settings.md#csv-schema-sample-size) or [NDJSON](esql-data-federation-dataset-settings.md#ndjson-schema-sample-size) to control how many rows or lines are sampled. Sampling also stops after 32 MiB of decoded bytes, so files with very wide rows can't load an unlimited amount of data onto the coordinating node. If the first record is larger than that limit, the query fails. In that case, declare a schema.

### How the sample is shared across files [shared-schema-sample]
```{applies_to}
stack: preview 9.6+
```

With the `union_by_name` and `strict` [strategies](#choose-a-schema-resolution-strategy), every file a query reads is sampled, and the files split `schema_sample_size` between them. Each file gets `schema_sample_size` divided by the number of files, with that number rounded up to a power of two, and never fewer than `100` rows or lines unless `schema_sample_size` is lower. The 32 MiB decoded-byte cap is split the same way, never fewer than 1 MiB per file.

For example, with the default CSV `schema_sample_size` of `40000`:

- A query over 3 files samples `10000` rows from each, up to 8 MiB decoded.
- A query over 3000 files samples `100` rows from each, `300000` rows in total, up to 1 MiB decoded per file.

A file's share is the rows or lines sampled from it. A column that first appears after those rows isn't part of the inferred schema, and neither is a type change in an existing column. With `strict`, this means a type difference after the sampled rows isn't caught when the query is planned. The value is read as the inferred type instead, and if it can't be converted, [`error_mode`](esql-data-federation-dataset-settings.md#error-mode) decides whether the query fails, the row is skipped, or the value becomes null.

## Choose a schema resolution strategy

When a dataset spans multiple files, [`schema_resolution`](esql-data-federation-dataset-settings.md#schema-resolution) controls how differences between their schemas are reconciled.

{applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` The default is `first_file_wins`. Datasets created before `first_file_wins` became the default keep using `union_by_name` when they have no stored `schema_resolution` value.

{applies_to}`stack: experimental =9.5` The default is `union_by_name`.

The following table compares the available strategies:

| Strategy | Behavior | Use when |
|---|---|---|
| `first_file_wins` | Reads the schema from the first file after [file ordering](#control-which-file-supplies-the-schema), and reads later files with that schema. Columns that exist only in other files aren't included. Only one file's schema is inspected.<br>{applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` Other CSV and TSV files [match it by header name](#first-file-wins-csv-tsv). | Files share a schema, and you want the least schema-discovery work. |
| `union_by_name` | Inspects every file and merges columns by name. Missing columns contain null values. Compatible types are widened, and incompatible types become `keyword`. | Files can gain or lose columns, and those differences shouldn't fail the query. |
| `strict` | Inspects every file and requires the same schema, apart from nullability. | Schema drift should fail the query. |

### How `first_file_wins` handles type mismatches [first-file-wins-type-mismatches]

{applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` If a column in a later Parquet file has a different type that can be converted to the query's type, such as a 64-bit integer where the first file has a 32-bit integer, each value is converted. If a value can't be converted, [`error_mode`](esql-data-federation-dataset-settings.md#error-mode) decides what happens, and only when a query reads the column:

- `fail_fast` (default): The query fails, naming the column and the value.
- `null_field`: That value is null, and the response includes a warning.
- `skip_row`: That row is dropped and counted as a malformed row against [`max_errors`](esql-data-federation-dataset-settings.md#max-errors) and [`max_error_ratio`](esql-data-federation-dataset-settings.md#max-error-ratio).

{applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` If a column's type in a later Parquet file can't be converted to the query's type at all, `error_mode` applies to the whole file rather than to each value:

- `fail_fast` (default): The query fails.
- `null_field`: The column contains null values for that file, and the response includes a warning.
- `skip_row`: All rows of that file are skipped. Each counts as a malformed row, so the file exceeds any nonzero `max_error_ratio` below `1.0`, and a large file can exceed a small `max_errors`.

{applies_to}`stack: experimental =9.5, preview =9.6` A type mismatch in a later Parquet file doesn't fail the query. If a column's type can't be read as the type from the first file, that column contains null values for the file, and the response includes a warning. The [`error_mode`](esql-data-federation-dataset-settings.md#error-mode) setting doesn't control this case.

{applies_to}`stack: preview =9.6` If the column is [declared in `mappings`](#declare-a-schema-explicitly), `error_mode` decides instead, and only when a query reads the column:

- `fail_fast`: The query fails.
- `null_field`: The column contains null values for that file, and the response includes a warning.
- `skip_row`: All rows of that file are skipped. Each counts as a malformed row against [`max_errors`](esql-data-federation-dataset-settings.md#max-errors) and [`max_error_ratio`](esql-data-federation-dataset-settings.md#max-error-ratio), so the file exceeds any `max_error_ratio` below `1.0`, and a large file can exceed a small `max_errors`.

### How `first_file_wins` matches columns in CSV and TSV files [first-file-wins-csv-tsv]
```{applies_to}
stack: preview 9.6+
```

Each CSV or TSV file after the one that supplies the schema is matched to the schema's columns by its own header names, so files whose columns come in a different order read the same values. A column that a file lacks contains null values for that file, and the response includes a warning. Columns that only that file has are ignored. A file with duplicate header names fails the query.

Files without a header row are read by position. A row with more fields than the schema is handled according to [`error_mode`](esql-data-federation-dataset-settings.md#error-mode). Declared schemas follow the same header rules, as described in [How declared columns match file columns](#how-declared-columns-match-file-columns).

## Control which file supplies the schema
```{applies_to}
stack: preview 9.6+
```

When [`schema_resolution`](esql-data-federation-dataset-settings.md#schema-resolution) is `first_file_wins`, the schema comes from the first file after the discovered files are ordered. Files are ordered after any partition filters prune the listing. Use [`file_sort_by`](esql-data-federation-dataset-settings.md#file-sort-by) to choose how files are ordered, and [`file_order`](esql-data-federation-dataset-settings.md#file-order) to take the first or last file. The other strategies reject these settings, because they inspect every file.

The following table shows which `file_sort_by` value to use:

| Schema source | `file_sort_by` value |
|---|---|
| First or last file in declaration or listing order | [`list`](#use-resource-declaration-order) (default) |
| First or last file by path | [`name`](#sort-by-object-path) |
| Oldest or newest file | [`mtime`](#sort-by-modification-time) |

File order controls schema selection, not query row order. For example, `LIMIT` does not restrict a query to rows from the file that supplied the schema.

### Use resource declaration order

The default `list` and `asc` combination preserves the order of files in a comma-separated `resource`. Put a dedicated schema file first to select it without reading every file footer:

```console
PUT /_query/dataset/logs
{
  "data_source": "prod_s3",
  "resource": "s3://logs/_schema.parquet,s3://logs/events/**/*.parquet",
  "settings": {
    "schema_resolution": "first_file_wins"
  }
}
```

The schema file can contain no rows as long as its Parquet footer or CSV header contains the complete column set. Set `file_order` to `desc` to use the last declared file instead.

For a resource that contains only a glob, `list` preserves the storage provider's listing order. Amazon S3, Azure Blob Storage, and Google Cloud Storage return keys in lexicographic order. A local directory is not necessarily sorted, so use `file_sort_by: name` when local schema selection must be stable.

### Sort by object path

Set `file_sort_by` to `name` to sort by path independently of declaration or provider order. For example, the following dataset uses the lexicographically greatest date path as its schema source:

```console
PUT /_query/dataset/logs
{
  "data_source": "prod_s3",
  "resource": "s3://logs/events/dt=*/*.parquet",
  "settings": {
    "schema_resolution": "first_file_wins",
    "file_sort_by": "name",
    "file_order": "desc"
  }
}
```

### Sort by modification time

Set `file_sort_by` to `mtime` to select a schema based on object modification time. For example, the following dataset uses the most recently modified object:

```console
PUT /_query/dataset/logs
{
  "data_source": "prod_s3",
  "resource": "s3://logs/events/**/*.parquet",
  "settings": {
    "schema_resolution": "first_file_wins",
    "file_sort_by": "mtime",
    "file_order": "desc"
  }
}
```

Files without a modification time sort as the oldest. Equal modification times use the path in ascending order as a tie-breaker. Object stores expose modification time, not creation time. Copying an object to another prefix gives the copy a new modification time. Prefer `name` when the object path already encodes the relevant time.

## Declare a schema explicitly

By default, a dataset's schema is inferred from its files. To control column names and types, add an optional `mappings` block to the [create or update request](esql-data-federation-manage-datasets-api.md#create-or-update-a-dataset).

{applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` You can also declare columns in the **Schema mappings** step when you [add a dataset in {{kib}}](esql-data-federation-manage-datasets-ui.md#schema-mappings). The step's controls set the same properties:

- **Use mapped fields only** sets `dynamic` to `false`.
- **Original field name** sets `path`.
- **Enable time-based filtering** declares an `@timestamp` column whose `path` is the date column you enter.

The following example declares the complete schema, renames the physical `event_time` column to `@timestamp`, and supplies its date format:

```console
PUT /_query/dataset/access_logs
{
  "data_source": "prod_s3_logs",
  "resource": "s3://logs-bucket/access/**/*.csv",
  "mappings": {
    "dynamic": false,
    "properties": {
      "@timestamp": {
        "type": "date",
        "path": "event_time",
        "format": "yyyy-MM-dd HH:mm:ss"
      },
      "request_id": { "type": "keyword" },
      "service": { "type": "keyword" },
      "status_code": { "type": "integer" }
    }
  }
}
```

### Mapping properties

The `mappings` block supports the following properties:

- `properties`: Columns keyed by their logical name. Each column supports:
  - `type`: Required. The column's data type. Refer to [supported types](#declared-types).
  - `path`: Optional physical column name. Use it to expose a file column under a different logical name. For example, to rename a timestamp column to `@timestamp`.
    - {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` To keep a file column whose name matches a metadata name, rename it here before requesting that name through `METADATA`.
  - `format`: Optional date parsing pattern for a column with type `date` or `date_nanos`. Refer to [date columns](#declared-date-columns).
- `dynamic`: Controls undeclared columns. The default, `true`, overlays the declared columns on the inferred schema. Set it to `false` to treat the declaration as the complete schema, skip schema inference, and leave undeclared columns unavailable to queries.

### Supported types [declared-types]

Declared types use the same names and value ranges as {{es}} [field data types](/reference/elasticsearch/mapping-reference/field-data-types.md). The supported types are `boolean`, `date`, `date_nanos`, `double`, `integer`, `ip`, `keyword`, `long`, and `unsigned_long`.

::::{applies-switch}

:::{applies-item} stack: preview 9.6+
`text` isn't supported. Declare the column as `keyword` and convert it with `TO_TEXT` in the query.
:::

:::{applies-item} stack: experimental =9.5
`text` is also supported.
:::

::::

### Date columns [declared-date-columns]

Without a `format`, a plain number in a `date` column is read as epoch milliseconds. Set `format` to `epoch_second` for epoch seconds.

How a plain number in a `date_nanos` column is read without a `format` depends on your version:

::::{applies-switch}

:::{applies-item} stack: preview 9.6+
The number is read as epoch milliseconds. A value before 1970 or after 2262, such as an epoch-nanoseconds count, can't be represented and is handled according to [`error_mode`](esql-data-federation-dataset-settings.md#error-mode). There is no `format` for epoch nanoseconds. To read epoch-nanoseconds values, declare the column as `long` and convert it with `TO_DATE_NANOS` in the query.
:::

:::{applies-item} stack: experimental =9.5
The number is read as epoch nanoseconds.
:::

::::

### Invalid mappings [invalid-mappings]

{{es}} validates the `mappings` block when you create or update a dataset. The request is rejected with a `400` error when:

- A column uses an unsupported type, such as `geo_point`.
- {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` A column uses the `text` type.
- A column includes a mapping parameter other than `type`, `path`, and `format`, such as `ignore_above`.
- A column sets `format`, but its type isn't `date` or `date_nanos`.
- {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` The `mappings` block includes `_id`.

### How declared columns match file columns

Each declared column is read from one file column:

- **With `path`:** The file column named by `path`.
- **Without `path`:** The file column with the same name as the declared column.

Matching is exact and case-sensitive, and it works the same way whether `dynamic` is `true` or `false`. File columns are named as described in [Schema sources by file format](#schema-sources-by-file-format). Two formats need extra care:

- **CSV and TSV without a header row:** Columns are named by position. To read the third field as `status_code`, set its `path` to `col2`.
- **NDJSON:** A dotted name such as `user.id` matches either a nested key or a flat key with that name.

When a declared column can't be found, it reads as null for each file that lacks it, and the response includes a warning. This applies whether `dynamic` is `true` or `false`.

For Parquet, a declared type must match the file's type or be one it can be converted to. An incompatible type makes the query fail. With `dynamic: false`, this check uses one file. With `dynamic: true`, it uses the merged schema.

{applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview` If another file has a type that can't be read as the declared type, [`error_mode`](esql-data-federation-dataset-settings.md#error-mode) decides, as described in [How `first_file_wins` handles type mismatches](#first-file-wins-type-mismatches). With `dynamic: true` and `schema_resolution` set to `union_by_name`, the types of every file are known when the query is planned, so `fail_fast` fails the query then, whether or not the query reads the column.

## Schema width limits [schema-width-limits]
```{applies_to}
stack: preview 9.6+
serverless: preview
```

The [`schema_max_fields`](esql-data-federation-dataset-settings.md#csv-schema-max-fields) dataset setting, and the `esql.external.schema_max_fields` [cluster setting](esql-data-federation-cluster-settings.md#esql-external-schema-max-fields) that sets its default, limit how many fields or columns a schema can have. If a file's schema exceeds the limit, the query fails with an HTTP 400 error.

The same limit applies to the number of columns a dataset declares with `mappings`, and to the width of the schema merged from all files under `schema_resolution: union_by_name`. With `dynamic: false`, a declared schema is held to the limit by its number of declared columns rather than by the width of the files it reads, since only the declared columns are read. With `dynamic: true`, each file's inferred schema is held to the limit as well.

{applies_to}`stack: preview 9.7+` Under `first_file_wins`, only the first file is checked against the limit. Later files are read with the first file's schema even if they have more columns or fields than the limit.

With a declared schema, a Parquet file with more than 100,000 columns, the highest value the limit accepts, can still fail the query whatever the limit is set to, because the planner reads the file's footer to check the declared types.

{applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` CSV, TSV, and NDJSON files wider than 100,000 columns or fields can also fail the query whatever the limit is set to:

- **CSV and TSV:** A file whose header names more than 100,000 columns, or a gzip- or zstd-compressed file whose sample is wider than that.
- **NDJSON:** A file compressed with gzip or zstd that has more than 100,000 fields.
