---
navigation_title: "Resource patterns"
description: "Reference for ES|QL Data Federation resource pattern syntax, including wildcards, character classes, alternation, numeric ranges, and file exclusions."
applies_to:
  stack: preview 9.6+
  serverless: preview
products:
  - id: elasticsearch
---

# Resource pattern syntax for {{esql}} Data Federation

A dataset's `resource` uses a glob pattern to select objects in external storage. This syntax reference explains how resource patterns are split and matched, which pattern constructs are available, and which patterns are rejected. The [`file_exclusions` setting](#exclude-non-data-objects) uses the same syntax.

## How resource patterns are resolved

A `resource` is a storage URI whose path can contain pattern metacharacters: `*`, `?`, `[`, and `{`. It is
resolved by separating the storage location to list from the pattern to match.

### Separate the listing prefix from the pattern

A resource is split into two parts:

- The **listing prefix**: everything up to and including the last `/` before the first metacharacter. This is
  the location that gets listed.
- The **pattern**: the remainder. Every listed object's path, taken relative to the listing prefix, is matched
  against it. The pattern must match the whole relative path, not a part of it.

The following examples show how resources are split:

| Resource | Listing prefix | The pattern, matched against paths under the prefix |
|---|---|---|
| `s3://logs/access/2024/*.parquet` | `s3://logs/access/2024/` | `*.parquet` |
| `s3://logs/access/year=*/month=*/*.parquet` | `s3://logs/access/` | `year=*/month=*/*.parquet` |
| `s3://logs/data-*/part-1.parquet` | `s3://logs/` | `data-*/part-1.parquet` |
| `s3://logs/access/**/*.csv` | `s3://logs/access/` | `**/*.csv` |

For example, with the resource `s3://logs/access/year=*/month=*/*.parquet`, the object
`s3://logs/access/year=2024/month=06/part-0.parquet` is matched as the relative path
`year=2024/month=06/part-0.parquet`.

### Apply resource-level matching rules

Resource patterns follow these matching rules:

- **Matching is case-sensitive.** `*.csv` does not match `data.CSV`.
- **Metacharacters are only special in the path.** A `*` or `{` in the scheme or bucket name is literal text,
  not a pattern.
- **A resource with no metacharacters names exactly one object**, which is read directly without any listing, unless it
  ends in `/`. A resource that ends in `/` and has no metacharacters names a folder. It means every file beneath
  the folder, recursively, as if you had written the resource followed by `**`. For example,
  `s3://b/logs/` is `s3://b/logs/**` plus a filter on the object names, described next. A folder resource needs the dataset
  `format` setting.
  Only objects whose names imply that format are read, matched without regard to case. Compressed variants (`.ndjson.gz`, `.jsonl.zst` and so on) are read for
  formats that support whole-file compression, such as NDJSON and CSV, but not for Parquet or ORC. Other objects, such as a checksum file next to the data, are
  skipped. The default `file_exclusions` still apply. A folder with no matching file fails with the no-files error.
  A trailing `/` means a folder only when the dataset declares a `format` that {{esql}} reads as files. Without one,
  the resource is used as written. A comma list cannot mix a folder with other resources, such as an object or a
  pattern, because the format filter applies to the whole list: list each folder in its own dataset or use patterns
  throughout. The `http` and `https` schemes cannot list, so a trailing `/` is part of the URL, not a folder.
- **A comma separates resources.** `s3://b/a.csv, s3://b/b.csv` is a list of two resources, each resolved
  independently. A comma inside a brace group belongs to the pattern, so `s3://b/x.{csv,tsv}` is a single
  resource. Whitespace around each listed resource is trimmed, and empty entries are ignored.

### Resolve finite patterns without listing

Use a pattern containing only literal text and finite brace groups when you know which objects to check. For
example:

- `s3://b/data/{a,b}.csv` checks `data/a.csv` and `data/b.csv`.
- `s3://b/file-{01..12}.parquet` checks 12 numbered files.

These objects are checked directly instead of listing the prefix, which is faster for prefixes containing
many objects.

The [`esql.external.max_glob_expansion` cluster setting](esql-data-federation-cluster-settings.md#glob-and-file-discovery-limits)
limits the number of direct checks. If a pattern exceeds the limit, the prefix is listed instead.

## Write the resource for a partitioned dataset

When objects sit in Hive `key=value` folders, write each partition level as `key=*`:

`s3://logs/vpc/year=*/month=*/day=*/hour=*/*.parquet`

{{es}} walks those folders and lists only the ones that match the query's filters, unless the walk
hits [`esql.external.max_directory_listings`](esql-data-federation-cluster-settings.md#esql-external-max-directory-listings)
and falls back to the prefix. Integer and boolean partition values are matched by type, so
`WHERE month == 6` keeps both `month=6` and `month=06`.

`**` also walks, but it is wider: it can match extra directory levels and can stop at an unfiltered
level, so filtering only `month` can still list every year. Prefer `key=*` when the layout is a
fixed Hive tree.

A resource of bare `*` segments such as `s3://logs/vpc/*/*/*/*/*.parquet` is not a walk. {{es}}
lists every object under the prefix. {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview`
An integer or boolean `==` or `IN` filter still drops non-matching files before
[`esql.external.max_discovered_files`](esql-data-federation-cluster-settings.md#esql-external-max-discovered-files),
so the query can succeed when the matching files fit the cap. Listing cost stays the whole prefix.
Write `key=*` when you care about how many objects the query lists.

For date folders that are not Hive `key=value`, set [`partition_detection`](esql-data-federation-dataset-settings.md#partition-detection)
to `template`, use a [`partition_path`](#define-partition-paths) template, and a `*` per placeholder.
Leaving detection at `auto` can infer columns from `partition_path` without walking those folders.
A fixed-depth template such as `AWSLogs/*/vpcflowlogs/*/*/*/*/*.log.gz` with
`partition_path: {account}/vpcflowlogs/{region}/{year}/{month}/{day}` walks matching folders. A
numeric account folder stays `*` in the glob and still walks. For AWS log recipes, refer to
[](esql-data-federation-aws-logs.md). For which filters shrink the listing, refer to
[Filters that narrow the listing](esql-data-federation-querying.md#filters-that-narrow-the-listing).

## Pattern constructs

The following table summarizes the supported pattern constructs:

| Construct | Matches |
|---|---|
| `*` | Any run of characters, including none, within one path segment. Never crosses `/`. |
| `?` | Exactly one character. Never matches `/`. |
| `**` | Zero or more whole path segments. Only special when it is a complete segment. |
| `[abc]`, `[a-z]` | One character from a set or range. |
| `[!abc]`, `[^abc]` | One character not in the set. Never matches `/`. |
| `{a,b}` | Either alternative. Each alternative can itself contain wildcards. |
| `{N..M}` | One integer from a numeric range, optionally zero-padded. |
| Anything else | Itself. There is no escape character; `\` is an ordinary character. |

### Match characters within a path segment

`*` matches any run of characters within a single path segment, including the empty run. `?` matches exactly
one character. Neither ever matches the `/` separator, so both are contained within one directory or file
name.

| Pattern | Matches | Does not match |
|---|---|---|
| `*.parquet` | `file.parquet` | `dir/file.parquet` (crosses a `/`), `file.csv` |
| `data-*-out.csv` | `data-2024-out.csv`, `data--out.csv` | `data-a/b-out.csv` |
| `file?.parquet` | `file1.parquet`, `fileA.parquet` | `file.parquet` (`?` requires a character), `file12.parquet` |

### Match path segments recursively

`**` matches zero or more whole path segments, and is the way to search a directory tree recursively. It is
only special when it stands alone as a complete segment: written next to other characters, a run of stars is
the same as a single `*`, so `a**` means `a*` and stays within one segment.

| Pattern | Matches | Does not match |
|---|---|---|
| `**/*.parquet` | `x.parquet`, `a/b/x.parquet` | `x.csv` |
| `logs/**/events.csv` | `logs/events.csv` (zero segments), `logs/2024/06/events.csv` | `logs/old_events.csv` |
| `**` | every object under the prefix | |
| `a**` | `abc` (same as `a*`) | `a/b` |

Note what `logs/**/events.csv` does not match: `**` matches whole segments only, so the pattern requires a
file named exactly `events.csv`. It cannot stop partway through a name and treat `old_events.csv` as a
match.

Because `**` can match zero segments, a trailing `/**` also matches its anchor itself: `logs/**` matches an
object named `logs` as well as everything under `logs/`.

### Match one character from a set

`[...]` matches exactly one character from a set. The set can list characters, ranges, or both:
`[abc]`, `[0-9]`, `[a-cx-z0-9]`. A class beginning with `!` or `^` is negated and matches one character not
in the set.

| Pattern | Matches | Does not match |
|---|---|---|
| `part-[0-9].csv` | `part-7.csv` | `part-x.csv`, `part-10.csv` (a class is one character) |
| `file[abc].txt` | `filea.txt` | `filed.txt` |
| `file[!0-9].txt` | `filea.txt` | `file1.txt` |

Like `*` and `?`, a class never matches the `/` separator, negated or not, and a class containing `/` is
rejected as invalid.

Within a class, a few positions make a metacharacter literal:

- `]` as the first member is a literal `]`: the class `[]]` matches the character `]`.
- `-` first, last, or anywhere it does not sit between two characters is a literal `-`: `[-x]` and `[x-]`
  both match `-` or `x`.

### Match literal metacharacters

There is no escape character in this language. `\` matches a literal backslash and does not change the
meaning of the character after it: the pattern `a\*b` matches `a\` followed by anything and then `b`, because
the `*` is still a wildcard.

To match a `*`, `?`, `[`, or `{` that appears literally in an object name, put it in a one-character class:

| Pattern | Matches | Does not match |
|---|---|---|
| `a[*]b` | `a*b` | `axb` |
| `report[?].pdf` | `report?.pdf` | `reportx.pdf` |
| `x[[]y` | `x[y` | |
| `v[{]1}` | `v{1}` | |

`]` and `}` need no such treatment: outside a class or brace group they are ordinary characters.

### Match one of several alternatives

A brace group with commas matches any one of its alternatives. Each alternative is itself a small pattern, so
it can contain `*`, `?`, and classes. An empty alternative matches the empty string. Brace groups cannot be
nested.

| Pattern | Matches | Does not match |
|---|---|---|
| `*.{parquet,csv}` | `data.parquet`, `data.csv` | `data.json` |
| `{a*,b}.csv` | `a.csv`, `axyz.csv`, `b.csv` | `.csv` |
| `report{,-final}.pdf` | `report.pdf`, `report-final.pdf` | `report-draft.pdf` |

`*.{parquet,csv}` is a matcher: it selects objects whose names end in either extension. A dataset still needs a single format. Use this pattern only with an explicit [`format`](esql-data-federation-dataset-settings.md#format) setting, or split the files into two datasets.

### Match a numeric range

A brace group of the form `{N..M}`, where both endpoints are non-negative integers and the group contains no
comma, matches each integer in the range, endpoints included. Descending ranges such as `{3..1}` work too.

If either endpoint is written with a leading zero and more than one digit, every value is left-padded with
zeros to the width of the wider endpoint. Otherwise there is no padding: a bare `0` does not turn it on, so
`{0..10}` matches `0` through `10` unpadded, while `{00..10}` matches `00` through `10`.

| Pattern | Matches | Does not match |
|---|---|---|
| `file-{1..12}.csv` | `file-1.csv`, `file-7.csv`, `file-12.csv` | `file-07.csv` (no padding without a leading zero) |
| `file-{01..12}.csv` | `file-01.csv`, `file-07.csv`, `file-12.csv` | `file-7.csv` |
| `shard-{3..1}.csv` | `shard-1.csv`, `shard-2.csv`, `shard-3.csv` | |

A brace body with `..` that is not two bare integers is not a range. It falls back to plain alternation, and
`..` within an alternative is literal text: `{a..c}` matches only the literal `a..c`, not `b`, and
`{-1..3}` matches only `-1..3`. Likewise, when a comma is present the body is alternation: `{1..3,5}`
matches `1..3` or `5`, not `2`.

A numeric range can produce at most 1024 values. A wider one, such as `{1..100000}`, is rejected as invalid
rather than silently truncated. The cap is on ranges because a range turns a dozen characters into any number
of values. A comma list is limited by how much of it you type and is not capped.

## Invalid patterns

Malformed patterns are rejected with an error naming the problem, rather than being silently reinterpreted. A
malformed `resource` fails the query that reads the dataset. A malformed `file_exclusions` entry is rejected
when you register the dataset. The error always starts with `Invalid glob pattern [<pattern>]:` followed by
one of:

| Pattern shape | Example | Error |
|---|---|---|
| Unclosed character class | `file[abc` | `unterminated character class, missing ']' — note that a character class cannot contain or span a path separator` |
| Character class containing `/` | `a[/]b` | same as above: an unclosed class and a class holding a `/` are the same error, because a `/` ends the class it appears in |
| POSIX class syntax | `[[:digit:]]` | `POSIX character classes such as [[:digit:]] are not supported` |
| Reversed range in a class | `[z-a]` | `reversed range [z-a]` |
| Unclosed brace group | `file{a,b` | `unterminated brace group, missing '}'` |
| Nested brace groups | `{a,{b,c}}` | `nested brace groups are not supported` |
| Brace group that cannot be expanded | `{1..100000}`, `{99999999999999999999..2}` | `brace group [...] cannot be expanded; a numeric range needs parseable endpoints and at most 1024 alternatives` |

By contrast, a stray `]` or `}` with no matching opener is an ordinary character, not an error: `a]b` and
`a}b` match themselves.

## Storage-specific resource restrictions

In addition to the pattern syntax, a storage provider can restrict which resource identifiers a dataset can use.

$$$s3-resource-requirements$$$
### Amazon S3 resource restrictions
```{applies_to}
stack: preview 9.6+
```

{{es}} rejects an Amazon S3 resource when the AWS SDK routes its bucket identifier somewhere other than the regional object endpoint. Setting `endpoint` on the data source does not override this behavior for S3 on Outposts aliases.

The following S3 resource identifiers are not supported:

- An S3 Express directory bucket whose name ends in `--x-s3` or `--xa-s3`.
- An S3 on Outposts access point alias that the AWS SDK recognizes from a sufficiently long bucket name ending in `--op-s3`. Shorter names ending in `--op-s3` remain ordinary bucket names and are supported.
- A multi-region access point specified as an alias ending in `.mrap` or as its full hostname.
- An Amazon Resource Name (ARN). Use the bucket name, or an access point alias if the bucket is behind an access point.

No node setting permits these identifiers. The `esql.external.allowed_endpoint_hosts` setting governs the data source endpoint, not the bucket. Use a bucket that is reachable through the regional endpoint instead.

## Patterns in dataset settings

[Dataset settings](esql-data-federation-dataset-settings.md) use the resource pattern language for partition
placeholders and file exclusions.

### Define partition paths

The `partition_path` dataset setting, which declares partition columns for paths that do not follow the
Hive `name=value` convention, uses single braces as column placeholders: in `partition_path`, `{year}`
means "this path segment is the `year` column". A `resource` gives the same spelling a different meaning:
`{year}` is a brace group with one alternative, which matches only a directory literally named `year`.

```console
PUT /_query/dataset/access_logs
{
  "data_source": "prod_s3_logs",
  "resource": "s3://logs-bucket/access/*/*.parquet",
  "settings": {
    "partition_detection": "template",
    "partition_path": "{year}"
  }
}
```

Set `"partition_detection": "template"` explicitly. Leaving `partition_detection` at its default of
`auto` can still infer partition columns from `partition_path` without walking those folders to narrow
the listing.

Here the placeholder belongs in `partition_path`, and the corresponding `resource` segment is a plain `*`.
Writing `"resource": "s3://logs-bucket/access/{year}/*.parquet"` instead would read only a directory named
`year`, which almost certainly does not exist, and the query would report that the pattern matched no files.
`{second}` in `partition_path` is a path placeholder for a folder level. It isn't the `epoch_second` unit of
[`partition_spec`](esql-data-federation-partition-spec.md).

#### Composite path segments

```{applies_to}
stack: preview 9.7+
serverless: preview
```

When [`partition_detection`](esql-data-federation-dataset-settings.md#partition-detection)
is set to `template`, a single path segment in `partition_path` can combine literal text and one or more
placeholders, such as `dt={year}-{month}-{day}`, `dt={year}-{month}-{day}-{hour}`, `{year}-{month}-{day}/{hour}`,
`{year}{month}{day}`, or `y={year}/m={month}/d={day}/h={hour}/m={minute}`:

- Registration rejects composite segments unless `partition_detection` is `template` (`auto` is rejected).
- A single segment accepts at most 8 placeholders, and column names must be unique across the whole template.
  Literal parts cannot contain glob metacharacters (`*`, `?`, `[`, `]`, `{`, `}`).
- Adjacent placeholders with no literal separator between them (for example `{year}{month}{day}`) are allowed
  only for fixed-width temporal names: `year` (4 digits) and `month`, `day`, `hour`, `minute` (2 digits).
  Separated temporal placeholders accept variable-width digits (for example `dt=2026-9-5`).
- Non-temporal separated placeholders match lazily from left to right up to the next literal separator (for
  example, `{a}-{b}` binds `a="us"` and `b="east-1"` on `us-east-1`). Segments are matched raw before
  percent-decoding, so an encoded separator such as `%2D` does not split a placeholder.
- When all listed files share the same directory depth, a folder whose name does not match a composite segment
  (for example `dt=bad`) reads `null` for that segment's partition columns and emits one warning per query,
  keeping partition columns for matching folders. Files at mixed directory depths fall back to no detected
  partition columns rather than mixing levels.
- Datasets stored before composite segments were supported:
  - With `auto`, a composite template keeps Hive detection. Switching to `template` replaces Hive columns such
    as `dt` with the template's columns.
  - With `template`, a segment such as `dt={year}-{month}-{day}` used to be a literal folder name. It now parses
    into partition columns.

For Hive `key=value` folders, write `key=*` in the resource rather than a bare `*`. Refer to
[Write the resource for a partitioned dataset](#write-the-resource-for-a-partitioned-dataset).

#### Common partition path templates

Each layout below sets `"partition_detection": "template"` and uses one `*` segment per placeholder in
`resource`. {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` Declare column types with
[`partition_types`](esql-data-federation-dataset-settings.md#partition-types) (for example, `keyword` for
identifiers whose leading zeros must be preserved); on Stack 9.6, omit `partition_types` from the examples
below so types are inferred. Add an optional
[`partition_spec`](esql-data-federation-partition-spec.md) when you want filters on a file timestamp column
to skip folders.

| Layout | Example folder | `resource` | `partition_path` | Recommended `partition_types` {applies_to}`stack: preview 9.7+` {applies_to}`serverless: preview` |
|---|---|---|---|---|
| **Slash date** | `2026/08/29/` | `s3://logs/*/*/*/*.parquet` | `{year}/{month}/{day}` | `year:integer, month:integer, day:integer` |
| **Slash date and hour** | `2026/08/29/14/` | `s3://logs/*/*/*/*/*.parquet` | `{year}/{month}/{day}/{hour}` | `year:integer, month:integer, day:integer, hour:integer` |
| **Prefixed positional** | `012345678901/service/us-east-1/2026/08/29/` | `s3://logs/*/service/*/*/*/*/*.parquet` | `{account}/service/{region}/{year}/{month}/{day}` | `account:keyword, region:keyword, year:integer, month:integer, day:integer` |
| **Multi-attribute positional** | `prod/us-east-1/2026/08/29/` | `s3://logs/*/*/*/*/*/*.parquet` | `{env}/{region}/{year}/{month}/{day}` | `env:keyword, region:keyword, year:integer, month:integer, day:integer` |

**Slash date with `partition_types` and optional `partition_spec`:**

```console
PUT /_query/dataset/daily_logs
{
  "data_source": "prod_s3_logs",
  "resource": "s3://logs/*/*/*/*.parquet",
  "settings": {
    "partition_detection": "template",
    "partition_path": "{year}/{month}/{day}",
    "partition_types": "year:integer, month:integer, day:integer",
    "partition_spec": "year=year(@timestamp), month=month(@timestamp), day=day(@timestamp)"
  }
}
```

**Slash date and hour:**

```console
PUT /_query/dataset/hourly_logs
{
  "data_source": "prod_s3_logs",
  "resource": "s3://logs/*/*/*/*/*.parquet",
  "settings": {
    "partition_detection": "template",
    "partition_path": "{year}/{month}/{day}/{hour}",
    "partition_types": "year:integer, month:integer, day:integer, hour:integer"
  }
}
```

**Prefixed positional layout with a literal directory segment (`service`) and `account:keyword`:**

```console
PUT /_query/dataset/service_logs
{
  "data_source": "prod_s3_logs",
  "resource": "s3://logs/*/service/*/*/*/*/*.parquet",
  "settings": {
    "partition_detection": "template",
    "partition_path": "{account}/service/{region}/{year}/{month}/{day}",
    "partition_types": "account:keyword, region:keyword, year:integer, month:integer, day:integer"
  }
}
```

Declaring `account:keyword` preserves leading zeros (for example, `012345678901`) instead of inferring the
segment as a number. Keep literal segments such as `service` identical in both `resource` and
`partition_path`.

#### Composite partition path templates

```{applies_to}
stack: preview 9.7+
serverless: preview
```

Each layout below uses [composite path segments](#composite-path-segments) and requires
`"partition_detection": "template"`. Keep literal prefixes identical in both `resource` and `partition_path`
(for example, replace `dt=` with `date=` or `ds=` in both if your folders use another prefix).

| Layout | Example folder | `resource` | `partition_path` | Recommended `partition_types` |
|---|---|---|---|---|
| **ISO date** | `2026-08-29/` | `s3://logs-bucket/logs/*/*.parquet` | `{year}-{month}-{day}` | `year:integer, month:integer, day:integer` |
| **ISO date and hour** | `2026-08-29/14/` | `s3://logs-bucket/logs/*/*/*.parquet` | `{year}-{month}-{day}/{hour}` | `year:integer, month:integer, day:integer, hour:integer` |
| **ISO date-hour** | `2026-08-29-14/` | `s3://logs-bucket/logs/*/*.parquet` | `{year}-{month}-{day}-{hour}` | `year:integer, month:integer, day:integer, hour:integer` |
| **Compact date** | `20260829/` | `s3://logs-bucket/logs/*/*.parquet` | `{year}{month}{day}` | `year:integer, month:integer, day:integer` |
| **Keyed ISO date** | `dt=2026-08-29/` | `s3://logs-bucket/logs/dt=*/*.parquet` | `dt={year}-{month}-{day}` | `year:integer, month:integer, day:integer` |
| **Keyed ISO date and hour** | `dt=2026-08-29/hour=14/` | `s3://logs-bucket/logs/dt=*/hour=*/*.parquet` | `dt={year}-{month}-{day}/hour={hour}` | `year:integer, month:integer, day:integer, hour:integer` |
| **Mixed keyed and slash date** | `env=prod/2026/08/29/` | `s3://logs-bucket/logs/env=*/*/*/*/*.parquet` | `env={env}/{year}/{month}/{day}` | `env:keyword, year:integer, month:integer, day:integer` |

**Keyed ISO date with `partition_types` and optional `partition_spec`:**

```console
PUT /_query/dataset/keyed_iso_logs
{
  "data_source": "prod_s3_logs",
  "resource": "s3://logs-bucket/logs/dt=*/*.parquet",
  "settings": {
    "partition_detection": "template",
    "partition_path": "dt={year}-{month}-{day}",
    "partition_types": "year:integer, month:integer, day:integer",
    "partition_spec": "year=year(@timestamp), month=month(@timestamp), day=day(@timestamp)"
  }
}
```

### Exclude non-data objects
```{applies_to}
stack: preview 9.6+
```

#### Exclusion behavior

Object-store prefixes can contain markers, sidecars, temporary files, and transaction logs alongside data.
The `file_exclusions` setting drops these objects after the `resource` pattern selects them. Each exclusion
uses the same pattern language as `resource` and matches the object's path relative to the listing prefix.

Exclusions apply only to objects found by wildcard discovery. An object named explicitly in `resource` is
always read, including a pattern-free member of a comma-separated resource or an object named by a finite
brace pattern such as `data/{a,b}.csv`.

Objects whose keys end in `/` are directory placeholders rather than files. These objects are skipped
before patterns are applied, so they stay skipped even when `file_exclusions` is set to `[]`.

#### Default exclusions

By default, datasets use the following exclusions:

| Pattern | Objects excluded |
|---|---|
| `**/_*` | Files whose names begin with `_`, such as `_SUCCESS` and `_metadata`, at any depth. |
| `**/.*` | Files whose names begin with `.`, such as `.part-0.crc`, at any depth. |
| `**/_temporary/**` | Contents of directories named `_temporary`. |
| `**/_delta_log/**` | Contents of directories named `_delta_log`. |

The file-name patterns match only the final path segment because `*` does not cross `/`. They do not exclude
partition directories such as `_dept=alpha/` or `_foo/`. Avoid a broad directory pattern such as `**/_*/**`,
which would exclude those partitions.

#### Custom exclusions

Setting `file_exclusions` replaces the default list. To preserve the defaults while excluding a retired
`backup_2024` directory, include all default patterns and add the directory:

```console
PUT /_query/dataset/access_logs
{
  "data_source": "prod_s3_logs",
  "resource": "s3://logs-bucket/access/**/*.parquet",
  "settings": {
    "file_exclusions": ["**/_*", "**/.*", "**/_temporary/**", "**/_delta_log/**", "backup_2024/**"]
  }
}
```

Here, `backup_2024/**` is relative to the listing prefix `s3://logs-bucket/access/`. Use
`**/backup_2024/**` instead to exclude a directory with that name at any depth. To turn off exclusions, set
`"file_exclusions": []`.

#### Exclusion diagnostics

When an exclusion drops an object, the node log records the count, an example object, and its matching
pattern at `DEBUG` level. If every object matched by a wildcard is excluded, the query's "matched no
files" error identifies exclusions as the reason. For a comma-separated resource whose other members match,
the response reports the same condition as a warning.

A malformed exclusion is rejected when the dataset is registered. The error begins with
`[file_exclusions] must contain only valid patterns` and includes the [specific pattern error](#invalid-patterns).

## ClickHouse compatibility

The language is compatible with the glob syntax of the ClickHouse `s3` table function: `*`, `?`, `**`,
`{a,b}` alternation, and `{N..M}` numeric ranges mean the same thing, and `\` is a literal there too. A
pattern written for ClickHouse selects the same objects here, with two deliberate exceptions:

- **Character classes are supported here.** ClickHouse treats `[` and `]` as literal characters. A pattern
  relying on that, such as one matching a file literally named `part[0].csv` with bare brackets, must use a
  one-character class here: `part[[]0].csv`.
- **Malformed patterns are rejected here.** ClickHouse treats shapes such as an unclosed `[` or `{` as
  literal text. Here they are [errors](#invalid-patterns).

Four smaller differences:

- Here a `*` inside a brace alternative is a wildcard of that alternative, so `{a*,b}.csv` matches `a.csv`,
  `axyz.csv` and `b.csv`. In ClickHouse the braces and comma become literal characters while the `*` stays a
  live wildcard, so the same pattern matches names such as `{ax,b}.csv`.
- Here a run of stars glued to other text, such as `a**`, stays within one segment like `a*`. In ClickHouse it
  can cross directory levels. This follows ClickHouse's stated rule, that `**` is special only as a complete
  path component, rather than its behavior.
- Zero-padding of a numeric range differs at the edges. Here a range pads when either endpoint is written
  padded, so `{1..05}` pads. ClickHouse pads from one endpoint only.
- A numeric range here expands to at most 1024 values. ClickHouse has no such cap.
