---
navigation_title: "REST API"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql-rest.html
applies_to:
  stack: ga
  serverless: ga
products:
  - id: elasticsearch
---

# Use the {{esql}} REST API [esql-rest]

::::{tip}
The [Search and filter with {{esql}}](/reference/query-languages/esql/esql-search-tutorial.md) tutorial provides a hands-on introduction to the {{esql}} `_query` API.
::::

## Overview [esql-rest-overview]

The [`_query` API](https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-esql) accepts an {{esql}} query string in the `query` parameter, runs it, and returns the results. For example:

```console
POST /_query?format=txt
{
  "query": "FROM library | KEEP author, name, page_count, release_date | SORT page_count DESC | LIMIT 5"
}
```
% TEST[setup:library]

Which returns:

```text
     author      |        name        |  page_count   | release_date
-----------------+--------------------+---------------+------------------------
Peter F. Hamilton|Pandora's Star      |768            |2004-03-02T00:00:00.000Z
Vernor Vinge     |A Fire Upon the Deep|613            |1992-06-01T00:00:00.000Z
Frank Herbert    |Dune                |604            |1965-06-01T00:00:00.000Z
Alastair Reynolds|Revelation Space    |585            |2000-03-15T00:00:00.000Z
James S.A. Corey |Leviathan Wakes     |561            |2011-06-02T00:00:00.000Z
```
% TESTRESPONSE[s/\|/\\|/ s/\+/\\+/]
% TESTRESPONSE[non_json]

## Prerequisites [esql-rest-prerequisites]

To run an {{esql}} query with [`POST /_query`]({{es-apis}}operation/operation-esql-query) or [`POST /_query/async`]({{es-apis}}operation/operation-esql-async-query), you need the [`read`](/reference/elasticsearch/security-privileges.md#privileges-list-indices) index privilege on the indices, data streams, aliases, or views you query.

The [`monitor_esql`](/reference/elasticsearch/security-privileges.md#privileges-list-cluster) cluster privilege is only for inspecting queries that are currently running.
It doesn't grant the ability to run queries or to retrieve async results.


## Run the {{esql}} query API in Console [esql-kibana-console]

We recommend using [Console](docs-content://explore-analyze/query-filter/tools/console.md) to run the {{esql}} query API, because of its rich autocomplete features.

When creating the query, using triple quotes (`"""`) allows you to use special characters like quotes (`"`) without having to escape them. They also make it easier to write multi-line requests.

```console
POST /_query?format=txt
{
  "query": """
    FROM library
    | KEEP author, name, page_count, release_date
    | SORT page_count DESC
    | LIMIT 5
  """
}
```
% TEST[setup:library]

## Response formats [esql-rest-format]

{{esql}} can return the data in the following human readable and binary formats. You can set the format by specifying the `format` parameter in the URL or by setting the `Accept` or `Content-Type` HTTP header.

For example:

```console
POST /_query?format=yaml
{
  "query": """
    FROM library
    | KEEP author, name, page_count, release_date
    | SORT page_count DESC
    | LIMIT 5
  """
}
```
% TEST[setup:library]

::::{note}
The URL parameter takes precedence over the HTTP headers. If neither is specified then the response is returned in the same format as the request.
::::

### Structured formats

Complete responses with metadata. Useful for automatic parsing.

| `format` | HTTP header | Description |
| --- | --- | --- |
| `json` | `application/json` | [JSON](https://www.json.org/) (JavaScript Object Notation) human-readable format |
| `yaml` | `application/yaml` | [YAML](https://en.wikipedia.org/wiki/YAML) (YAML Ain’t Markup Language) human-readable format |

### Tabular formats

Query results only, without metadata. Useful for quick and manual data previews.

| `format` | HTTP header | Description |
| --- | --- | --- |
| `csv` | `text/csv` | [Comma-separated values](https://en.wikipedia.org/wiki/Comma-separated_values) |
| `tsv` | `text/tab-separated-values` | [Tab-separated values](https://en.wikipedia.org/wiki/Tab-separated_values) |
| `txt` | `text/plain` | CLI-like representation |
| `md` | `text/markdown` | Markdown/GitHub-flavored pipe table |

#### Change the CSV delimiter [esql-rest-csv-delimiter]

The `csv` format accepts a formatting URL query attribute, `delimiter`, which indicates which character should be used to separate the CSV values. It defaults to comma (`,`) and cannot take any of the following values: double quote (`"`), carriage-return (`\r`) and new-line (`\n`). The tab (`\t`) can also not be used. Use the `tsv` format instead.

#### Read escaped values in TSV output [esql-rest-tsv-escaping]

The `tsv` format keeps each row on a single line by escaping special characters in values: a tab is written as `\t` and a newline as `\n`.

{applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` A backslash is written as `\\`. For example, a value containing a real tab is written as `x\ty`, while a value containing a backslash followed by `t` is written as `x\\ty`. Reverse these escapes to recover the original values.

#### Include or omit the header row [esql-rest-header-row]

The `md` format always includes a header row. Requesting `header=absent` (for example, via `Accept: text/markdown; header=absent`) returns a `400` error, unlike `csv`, `tsv`, and `txt`, which support both `header=present` and `header=absent`.

### Binary formats

Compact binary encoding. To be used by applications.

| `format` | HTTP header | Description |
| --- | --- | --- |
| `cbor` | `application/cbor` | [Concise Binary Object Representation](https://cbor.io/) |
| `smile` | `application/smile` | [Smile](https://en.wikipedia.org/wiki/Smile_(data_interchange_format)) binary data format similarto CBOR |
| `arrow` | `application/vnd.apache.arrow.stream` | [Apache Arrow](https://arrow.apache.org/) dataframes. See [Arrow response format](/reference/query-languages/esql/esql-arrow.md). {applies_to}`stack: experimental 9.0-9.6, ga 9.7+` {applies_to}`serverless: ga` |


## Filter using {{es}} Query DSL [esql-rest-filtering]

Specify a Query DSL query in the `filter` parameter to filter the set of documents that an {{esql}} query runs on.

```console
POST /_query?format=txt
{
  "query": """
    FROM library
    | KEEP author, name, page_count, release_date
    | SORT page_count DESC
    | LIMIT 5
  """,
  "filter": {
    "range": {
      "page_count": {
        "gte": 100,
        "lte": 200
      }
    }
  }
}
```
% TEST[setup:library]

Which returns:

```text
    author     |                name                |  page_count   | release_date
---------------+------------------------------------+---------------+------------------------
Douglas Adams  |The Hitchhiker's Guide to the Galaxy|180            |1979-10-12T00:00:00.000Z
```
% TESTRESPONSE[s/\|/\\|/ s/\+/\\+/]
% TESTRESPONSE[non_json]

### Filter vs WHERE clause behavior

The `filter` parameter can eliminate columns from the result set when it skips entire indices.
This is useful for resolving type conflicts between attributes of different indices.

For example, if several days of data in a data stream were indexed with an incorrect type, you can use a filter to exclude the incorrect range.
This allows {{esql}} to use the correct type for the remaining data without changing the source pattern.

#### Example

Consider querying `index-1` with an `f1` attribute and `index-2` with an `f2` attribute.

Using a filter the following query returns only the `f1` column:

```console
POST /_query?format=txt
{
  "query": "FROM index-*",
  "filter": {
    "term": {
      "f1": "*"
    }
  }
}
```
% TEST[skip:no index]

Using a WHERE clause returns both the `f1` and `f2` columns:

```console
POST /_query?format=txt
{
  "query": "FROM index-* WHERE f1 is not null"
}
```
% TEST[skip:no index]

## Columnar results [esql-rest-columnar]

By default, {{esql}} returns results as rows. For example, `FROM` returns each individual document as one row. For the `json`, `yaml`, `cbor` and `smile` [formats](#esql-rest-format), {{esql}} can return the results in a columnar fashion where one row represents all the values of a certain column in the results.

```console
POST /_query?format=json
{
  "query": """
    FROM library
    | KEEP author, name, page_count, release_date
    | SORT page_count DESC
    | LIMIT 5
  """,
  "columnar": true
}
```
% TEST[setup:library]

Which returns:

```console-result
{
  "took": 28,
  "is_partial": false,
  "documents_found": 5,
  "values_loaded": 20,
  "columns": [
    {"name": "author", "type": "text"},
    {"name": "name", "type": "text"},
    {"name": "page_count", "type": "integer"},
    {"name": "release_date", "type": "date"}
  ],
  "values": [
    ["Peter F. Hamilton", "Vernor Vinge", "Frank Herbert", "Alastair Reynolds", "James S.A. Corey"],
    ["Pandora's Star", "A Fire Upon the Deep", "Dune", "Revelation Space", "Leviathan Wakes"],
    [768, 613, 604, 585, 561],
    ["2004-03-02T00:00:00.000Z", "1992-06-01T00:00:00.000Z", "1965-06-01T00:00:00.000Z", "2000-03-15T00:00:00.000Z", "2011-06-02T00:00:00.000Z"]
  ]
}
```
% TESTRESPONSE[s/"took": 28/"took": "$body.took"/]

### Setting query settings [esql-rest-query-settings]
```{applies_to}
stack: ga 9.5+
serverless: ga
```

You can pass [query settings](directives/set.md#esql-set-sources) in the `settings` object of the request body. Each key is the name of a query setting. This is useful when an application builds the request and keeps settings apart from the query text.

For example, this request sets the time zone of the query:

```console
POST /_query
{
  "query": "ROW date = TO_DATETIME(\"2023-01-15T00:00:00\")",
  "settings": {
    "time_zone": "Europe/Paris"
  }
}
```

It is equivalent to starting the query with a [`SET` directive](directives/set.md): `SET time_zone = "Europe/Paris"; ROW date = TO_DATETIME("2023-01-15T00:00:00")`.

The `settings` object works the same way in [`POST /_query/async`]({{es-apis}}operation/operation-esql-async-query).

* A `SET` directive in the query overrides the same setting in `settings`. A setting with a map value can combine the values from several places instead of replacing them. Refer to the documentation of the [setting](directives/set.md#allowed-settings).
* Only settings that support the request body are accepted, which the documentation of each [setting](directives/set.md#allowed-settings) says. An unknown setting, or a setting that does not support the request body, is rejected with a `400` error.
* A few settings that were in the request body before the `settings` object existed, such as `time_zone`, can also be passed as top-level fields. If you pass such a setting at the top level and in `settings`, the values must be the same, otherwise the request is rejected with a `400` error.

### Setting the query timezone [esql-timezones]
```{applies_to}
stack: ga 9.4
serverless: ga
```

To set the default timezone for the query, use the `time_zone` parameter in the request body. If not specified, the default timezone is UTC. {applies_to}`stack: ga 9.5+` You can also pass it as `settings.time_zone`, like any [query setting](#esql-rest-query-settings).

This parameter accepts both an offset (e.g. `+01:00`) or a timezone ID (e.g. `Europe/Paris`).

This will affect the following:

- Functions working with dates, like `DATE_DIFF`, will use it if possible.
  - If a function has a custom `time_zone` parameter, that parameter takes precedence
- The API response format of the date values will be formatted according to the specified timezone. This is format-dependent.

For example, this query:

```console
POST /_query
{
  "time_zone": "Europe/Paris",
  "query": """
    ROW date_string = "2023-01-15T00:00:00.000"
    | EVAL date = date_parse(date_string)
  """
}
```
% TEST[setup:library]

Will return:

```console-result
{
  "took": 28,
  "is_partial": false,
  "documents_found": 2,
  "values_loaded": 2,
  "columns": [
    {"name": "date_string", "type": "keyword"},
    {"name": "date", "type": "date"},
  ],
  "values": [
    ["2023-01-15T00:00:00.000", "2023-01-15T00:00:00.000+01:00"]
  ]
}
```
% TESTRESPONSE[s/"took": 28/"took": "$body.took"/]

### Returning localized results [esql-locale-param]

Use the `locale` parameter in the request body to return results (especially dates) formatted per the conventions of the locale. If `locale` is not specified, defaults to `en-US` (English). Refer to [JDK Supported Locales](https://www.oracle.com/java/technologies/javase/jdk17-suported-locales.html).

Syntax: the `locale` parameter accepts language tags in the (case-insensitive) format `xy` and `xy-XY`.

For example, to return a month name in French:

```console
POST /_query
{
  "locale": "fr-FR",
  "query": """
    ROW birth_date_string = "2023-01-15T00:00:00.000Z"
    | EVAL birth_date = date_parse(birth_date_string)
    | EVAL month_of_birth = DATE_FORMAT("MMMM",birth_date)
    | LIMIT 5
  """
}
```
% TEST[setup:library]
% TEST[skip:This can output a warning, and asciidoc doesn't support allowed_warnings]

### Enabling query approximation [esql-approximation-param]

```{applies_to}
stack: preview 9.4, ga 9.5
serverless: ga
```

Use the `approximation` parameter to enable [fast approximation for `STATS` queries](esql-query-approximation.md).
If not specified, defaults to `false`. {applies_to}`stack: ga 9.5+` You can also pass it as `settings.approximation`, like any [query setting](#esql-rest-query-settings).

For example:
```console
POST /_query
{
  "approximation": true,
  "query": """
    FROM web_traffic
    | STATS total_hits = COUNT(), avg_load_time = AVG(page_load_ms)
  """
}
```

For more advanced settings, use a [query approximation settings](directives/set.md#esql-approximation) object.

## Column metadata [esql-rest-column-metadata]

For structured [response formats](#esql-rest-format), the `columns` array describes the columns in the response.
Each column object includes the column `name` and {{esql}} `type`.
Depending on the query and the source mappings, a column object can also include additional metadata:

| Field | Description |
| --- | --- |
| `name` | The column name. |
| `type` | The resolved {{esql}} type for the column. |
| `original_types` | The original {{es}} mapping types for a column. This is returned when the column has an unsupported type or conflicting types across the queried indices. {applies_to}`stack: ga 9.1` {applies_to}`serverless: ga` |
| `suggested_cast` | A type that {{esql}} can use to resolve the values from `original_types` to a supported type. This is returned only when {{esql}} can suggest a cast for the original types. {applies_to}`stack: ga 9.1` {applies_to}`serverless: ga` |
| `_meta` | Additional column metadata produced by {{esql}}. |

For example, a column with conflicting mapping types can include `original_types` and `suggested_cast`:

```json
{
  "name": "client_ip",
  "type": "unsupported",
  "original_types": ["ip", "keyword"],
  "suggested_cast": "keyword"
}
```

{applies_to}`stack: preview 9.5` {applies_to}`serverless: preview` Columns created with `BUCKET` can include bucket interval metadata:

```json
{
  "name": "bucket",
  "type": "date",
  "_meta": {
    "bucket": {
      "interval": 1,
      "unit": "day"
    }
  }
}
```

{applies_to}`stack: preview 9.5` {applies_to}`serverless: preview` Numeric bucket columns include only the `interval` value:

```json
{
  "name": "bucket",
  "type": "double",
  "_meta": {
    "bucket": {
      "interval": 100.0
    }
  }
}
```

{applies_to}`stack: preview 9.4, ga 9.5+` {applies_to}`serverless: ga` Approximation helper columns can include approximation metadata.
The `approximation.type` value is `confidence_interval` or `certified`, and `approximation.column` identifies the source column:

```json
{
  "name": "_approximation_confidence_interval(count)",
  "type": "long",
  "_meta": {
    "approximation": {
      "type": "confidence_interval",
      "column": "count"
    }
  }
}
```

## Pass parameters to a query [esql-rest-params]

Instead of embedding values directly in a query string, you can use parameters to separate the query logic from its data. This approach prevents injection attacks when queries include user input and makes queries reusable with different values.

{{esql}} supports value and identifier parameters:

- [**Value** (`?`)](#esql-rest-value-params) inserts a literal. Strings are quoted, numbers stay as-is.
- [**Identifier** (`??`)](#esql-rest-identifier-params) inserts a field name or function name. {applies_to}`stack: preview 9.1`

These parameters can be named, positional, or anonymous:

- **Named** (`?name`, `??name`) are matched to params by name.
- **Positional** (`?1`, `??2`) are matched to params by position in the array.
- **Anonymous** (`?`, `??`) are matched to params in the order they appear in the query.

::::{important}
Don't mix parameter styles in the same query. For example, you cannot use named parameter `?name` with positional parameter `??1`. Choose one style and use it consistently across both value and identifier parameters.
::::

### Value parameters (`?`) [esql-rest-value-params]

::::{tip}
:applies_to: stack: ga 9.1.0
We recommend using the [`??`](#esql-rest-identifier-params) syntax instead in 9.1 and above.
::::

**Syntax:**

| Style | Placeholder | `params` format |
| --- | --- | --- |
| Named | `?name` | `[{"name": value}, ...]` |
| Positional | `?1`, `?2` | `[value1, value2, ...]` |
| Anonymous | `?` | `[value1, value2, ...]` (consumed in order) |

#### Example

##### Named parameters

```console
POST /_query
{
  "query": """
    FROM library
    | WHERE page_count > ?min_pages AND author == ?author <1>
    | KEEP author, name, page_count
    | SORT page_count DESC
  """,
  "params": [{"min_pages" : 300}, {"author" : "Frank Herbert"}] <2>
}
```
% TEST[setup:library]

1. Named parameters `?min_pages` and `?author` mark where values are substituted
2. Each object in `params` maps a name to its value

##### Positional parameters

You can also reference params by position:

```console
POST /_query
{
  "query": """
    FROM library
    | WHERE page_count > ?1 AND author == ?2 <1>
    | KEEP author, name, page_count
    | SORT page_count DESC
  """,
  "params": [300, "Frank Herbert"] <2>
}
```
% TEST[setup:library]

1. `?1` refers to the first param, `?2` to the second param
2. Values are provided as a simple array, matched by position

##### Anonymous parameters

With anonymous parameters, each `?` consumes the next param in order:

```console
POST /_query
{
  "query": """
    FROM library
    | WHERE page_count > ? AND author == ? <1>
    | KEEP author, name, page_count
    | SORT page_count DESC
  """,
  "params": [300, "Frank Herbert"] <2>
}
```
% TEST[setup:library]

1. Each `?` is replaced by the next param in the array
2. Values are provided as a simple array

### Identifier parameters (`??`) [esql-rest-identifier-params]

```{applies_to}
stack: preview 9.1
```

The `??` placeholder lets you pass field and function names as plain strings in `params`, without needing to annotate them as identifiers.

We recommend using this syntax instead of the original `?` syntax.

**Syntax:**

| Style | Placeholder | `params` format |
| --- | --- | --- |
| Named | `??name` | `[{"name": "field_name"}, ...]` |
| Positional | `??1`, `??2` | `["field_name", ...]` |
| Anonymous | `??` | `["field_name", ...]` (consumed in order) |

#### Example

##### Named parameters

This query uses named identifier parameters for the aggregation function, field, and grouping:

```console
POST /_query?format=txt
{
  "query": """
    FROM sample_data
    | STATS result = ??agg_fn(??field) BY ??group_by <1>
    | SORT ??group_by
  """,
  "params": [{"agg_fn": "avg"}, {"field": "event.duration"}, {"group_by": "client.ip"}] <2>
}
```
% TEST[skip:no sample_data index]

1. `??agg_fn` is inserted as the function name, `??field` and `??group_by` as field names
2. Parameter values are substituted as identifiers, not quoted strings

##### Positional parameters

With positional parameters, placeholders reference params by their position in the array:

```console
POST /_query?format=txt
{
  "query": """
    FROM sample_data
    | STATS result = ??1(??2) BY ??3 <1>
    | SORT ??3
  """,
  "params": ["avg", "event.duration", "client.ip"] <2>
}
```
% TEST[skip:no sample_data index]

1. `??1` is the first param (function name), `??2` second (field), `??3` third (group by field)
2. Simple array of identifier names

##### Anonymous parameters

With anonymous parameters, each `??` consumes the next param in order:

```console
POST /_query?format=txt
{
  "query": """
    FROM sample_data
    | STATS result = ??(??) BY ?? <1>
    | SORT ??
  """,
  "params": ["avg", "event.duration", "client.ip", "client.ip"] <2>
}
```
% TEST[skip:no sample_data index]

1. Each `??` is replaced by the next param in the array
2. `client.ip` appears twice because `SORT ??` consumes a separate param

#### Qualified field names

For dot-separated field names like `car.make`, you can parameterize each segment separately. This is useful when the same namespace prefix applies to multiple fields:

```console
POST /_query?format=txt
{
  "query": """
    FROM persons
    | WHERE ??namespace.??field == ?value <1>
    | KEEP ??namespace.??field, ??namespace.??model, ??sort_field
    | SORT ??sort_field
  """,
  "params": [{"namespace": "car"}, {"field": "make"}, {"value": "Tesla"}, {"model": "model"}, {"sort_field": "first_name"}] <2>
}
```
% TEST[skip:no persons index]

1. `??namespace.??field` is inserted as the qualified field name `car.make`
2. Each identifier parameter supplies one segment of the dot-separated name

### Combine value and identifier parameters

You can mix both parameter types in the same query. This is useful when both the field to filter on and the filter value are dynamic.

#### Example: Filter on a parameterized field

```console
POST /_query?format=txt
{
  "query": """
    FROM sample_data
    | WHERE ??field == ?value <1>
    | KEEP ??field
  """,
  "params": [{"field": "client.ip"}, {"value": "192.168.1.1"}] <2>
}
```
% TEST[skip:no sample_data index]

1. `??field` is an identifier parameter (field name), `?value` is a value parameter (filter value)
2. Both parameter types can be named and provided together

### Parameters that match everything [esql-rest-any-params]
```{applies_to}
stack: ga 9.7+
serverless: ga
```

Use "Any" parameters to make filters optional without changing the query text. When a parameter has the reserved value `"__ANY__"`, a supported `WHERE` condition containing it evaluates to `true`. For example, a form can send this value when no filter is selected.

A query parameter is treated as "Any" when its value is the reserved string or a list containing only that string. Lists with more than one element, parameters declared as patterns, and string literals written directly in the query are not treated as "Any". Parameters used as `SET` values are also treated as ordinary values.

To use a different reserved string, configure the [`param_any_value`](directives/set.md#esql-param_any_value) setting in the request body (`settings.param_any_value`) or with `SET`. If your data contains the string `__ANY__` and you want to search for it using a parameter, set `param_any_value` to a different string first.

#### Supported WHERE conditions

The following conditions evaluate to `true` when the parameter is "Any", including for documents where the field is missing. These conditions can appear alone in `WHERE` or be combined with `AND` and `OR`.

| Condition | Example |
| --- | --- |
| Equality | `emp_no == ?id` |
| `IN` | `languages IN (?lang, 5)` |
| `MV_CONTAINS` and `MV_INTERSECTS` | `MV_CONTAINS(job_positions, ?job)` or `MV_INTERSECTS(job_positions, ?job)` |
| `IS NULL` applied to the parameter | `?id IS NULL` |

#### Optional grouping keys

In `STATS` and `INLINE STATS`, an identifier parameter with the "Any" value is removed from `BY` if it has no explicit alias, as in `BY ??group`. At least one aggregate expression or another grouping key must remain. If a later `SORT` command uses the same parameter to sort by the removed key, the query fails.

A grouping key with an explicit alias, such as `BY name = ??group`, cannot use "Any". A value parameter such as `?group` also cannot use "Any" as a grouping key.

#### Example

This query filters by `languages` and counts the matching rows. The "Any" values make the `emp_no` condition match all documents and remove the grouping key.

```console
POST /_query?format=txt
{
  "query": """
    FROM employees
    | WHERE emp_no == ?id AND languages == ?lang <1>
    | STATS count = COUNT(*) BY ??group <2>
  """,
  "params": [{"id": "__ANY__"}, {"lang": 3}, {"group": "__ANY__"}]
}
```
% TEST[skip:no employees index]

1. `emp_no == ?id` evaluates to `true`, so only `languages == 3` filters the rows
2. The `BY` key is removed, so `count` is the number of rows that pass the filter

#### Unsupported uses

Using an "Any" parameter outside the supported conditions and grouping keys causes the query to fail. Unsupported uses include:

- Comparisons such as `>` and negated conditions that use `NOT` or `!=`.
- Expressions in `EVAL`, aggregate filters, and function arguments other than the supported `MV_CONTAINS` and `MV_INTERSECTS` forms.
- Grouping keys with an explicit alias, and value parameters used as grouping keys.
- Join conditions in `LOOKUP JOIN` or a `JOIN` with a subquery.
- Patterns in `LIKE`, parameters in `PROMQL` queries, and other positions that require an identifier or a constant.

The following request uses the reserved value with an unsupported comparison:

```console
POST /_query
{
  "query": "FROM employees | WHERE emp_no > ?x",
  "params": [{"x": "__ANY__"}]
}
```
% TEST[skip:no employees index]

The request returns an error containing:

```text
Query parameter [?x] has the value [__ANY__], which stands for "Any" and can't be used here
```

The message varies depending on where the parameter is used.

## Run an async {{esql}} query [esql-rest-async-query]

The [{{esql}} async query API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-esql-async-query) lets you asynchronously execute a query request, monitor its progress, and retrieve results when they become available.

Executing an {{esql}} query is commonly quite fast, however queries across large data sets or frozen data can take some time. To avoid long waits, run an async {{esql}} query.

Queries initiated by the async query API may return results or not. The `wait_for_completion_timeout` property determines how long to wait for the results. If the results are not available by this time, a [query id](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-esql-async-query#esql-async-query-api-response-body-query-id) is returned which can be later used to retrieve the results. For example:

```console
POST /_query/async
{
  "query": """
    FROM library
    | EVAL year = DATE_TRUNC(1 YEARS, release_date)
    | STATS MAX(page_count) BY year
    | SORT year
    | LIMIT 5
  """,
  "wait_for_completion_timeout": "2s"
}
```
% TEST[setup:library]
% TEST[skip:awaitsfix https://github.com/elastic/elasticsearch/issues/104013]

If the results are not available within the given timeout period, 2 seconds in this case, no results are returned but rather a response that includes:

* A query ID
* An `is_running` value of *true*, indicating the query is ongoing

The query continues to run in the background without blocking other requests.

```console-result
{
  "id": "FmNJRUZ1YWZCU3dHY1BIOUhaenVSRkEaaXFlZ3h4c1RTWFNocDdnY2FSaERnUTozNDE=",
  "is_running": true
}
```
% TEST[skip: no access to query ID - may return response values]

To check the progress of an async query, use the [{{esql}} async query get API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-esql-async-query-get) with the query ID. Specify how long you’d like to wait for complete results in the `wait_for_completion_timeout` parameter.

```console
GET /_query/async/FmNJRUZ1YWZCU3dHY1BIOUhaenVSRkEaaXFlZ3h4c1RTWFNocDdnY2FSaERnUTozNDE=?wait_for_completion_timeout=30s
```
% TEST[skip: no access to query ID - may return response values]

If the response’s `is_running` value is `false`, the query has finished and the results are returned, along with the `took` time for the query.

```console-result
{
  "is_running": false,
  "took": 48,
  "columns": ...
}
```
% TEST[skip: no access to query ID - may return response values]

To stop a running async query and return the results computed so far, use the [async stop API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-esql-async-query-stop) with the query ID.

```console
POST /_query/async/FmNJRUZ1YWZCU3dHY1BIOUhaenVSRkEaaXFlZ3h4c1RTWFNocDdnY2FSaERnUTozNDE=/stop
```
% TEST[skip: no access to query ID - may return response values]

The query will be stopped and the response will contain the results computed so far. The response format is the same as the `get` API.

```console-result
{
  "is_running": false,
  "took": 48,
  "is_partial": true,
  "columns": ...
}
```
% TEST[skip: no access to query ID - may return response values]

This API can be used to retrieve results even if the query has already completed, as long as it's within the `keep_alive` window.
The `is_partial` field indicates result completeness. A value of `true` means the results are potentially incomplete.

Use the [{{esql}} async query delete API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-esql-async-query-delete) to delete an async query before the `keep_alive` period ends. If the query is still running, {{es}} cancels it.

```console
DELETE /_query/async/FmdMX2pIang3UWhLRU5QS0lqdlppYncaMUpYQ05oSkpTc3kwZ21EdC1tbFJXQToxOTI=
```
% TEST[skip: no access to query ID]

::::{note}
You will also receive the async ID and running status in the `X-Elasticsearch-Async-Id` and `X-Elasticsearch-Async-Is-Running` HTTP headers of the response, respectively.
Useful if you use a tabular text format like `txt`, `csv` or `tsv`, as you won't receive those fields in the body there.

If your client only exposes the response body, submit `POST /_query/async` with `"wait_for_completion_timeout": 0` and omit `format` to receive the query `id` in the JSON response. Then use that `id` in `GET /_query/async/{id}?format=csv` to retrieve the results as CSV.
::::

## `documents_found` and `values_loaded` [esql-rest-documents-found]

```{applies_to}
stack: ga 9.1
```

In addition to {{es}}'s traditional `took` time, {{esql}} returns `documents_found` and `values_loaded` which you can think
of as rough proxies for how much effort Elasticsearch had to expend to run the query. Generally, bigger numbers mean the
query took more effort.

`documents_found` are the number of documents that we had to find to run the query. If this is low, Elasticsearch was able
to effectively use its search index to return results. A few queries, like `FROM idx | STATS COUNT(*)` can run without
looking at documents at all. They cheekily report one "found" document per count.

`values_loaded` are the number of values loaded to run the query. If Elasticsearch must load one value per
document, like it would for `FROM idx | STATS BY DATE_TRUNC(1 hour, @timestamp)`, this will be the same as `documents_found`.
If Elasticsearch had to load many fields for each document, it will be many times `documents_found`. Again, bigger numbers
*generally* mean the query took more effort.

Plenty of queries will still be fast even though `documents_found` and `values_loaded` are high. Some queries will be slow
even with a low `documents_found` and `values_loaded` for various reasons:
* The query was super fast or slow.
* Some values load very fast, like `@timestamp`, and other values load much more slowly, like `text` fields.
* Some functions are quite fast, like `+`, `DATE_TRUNC`, `BUCKET`, etc.
* Some commands are quite heavy, like `GROK`.
