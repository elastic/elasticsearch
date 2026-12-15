```yaml {applies_to}
stack: ga 9.7+
serverless: ga
```

The `FILLNULL` processing command replaces null values in one or more columns with a value you choose, or with a per-type default.

## Syntax

```esql
FILLNULL fill_value ON columns
```

## Parameters

`fill_value`
:   The value used to replace nulls. It can be one of:

    - A literal number, string, or boolean (or a [query parameter](/reference/query-languages/esql/esql-rest.md#esql-rest-params) that resolves to one).
    - `DEFAULT`, to fill each targeted column with a default for its type.
    - `NULL`, to leave nulls unchanged (an explicit no-op). Write the `NULL` keyword in the query itself: a [query parameter](/reference/query-languages/esql/esql-rest.md#esql-rest-params) that resolves to null is rejected with an error, so the keyword is how you request a no-op, for example when the fill value is only conditionally present.

`columns`
:   A comma-separated list of column names and wildcard patterns to fill, for example `gender`, `a, b`, or `*_name`. Use `*` to target every column.

    A bare `*` targets only the query's own columns; it never targets a column whose name starts with an underscore, such as the metadata columns `_index` and `_score`, whatever the column holds and wherever it comes from. That includes a column that a union or a [`FORK`](/reference/query-languages/esql/commands/fork.md) passes on, and one that your own query makes with such a name. This exclusion applies only to bare `*`: to target such a column, name it, or use a wildcard pattern that matches it, such as `_ind*` for `_index`.

## Description

The `FILLNULL` processing command replaces null values in the targeted columns with `fill_value`. Non-null values are never changed, and each column keeps its type, so a `text` column stays `text`. A multivalued value is not null, so it is kept as it is. Only a row that has no value in the column is filled.

### Fill values by type [esql-fillnull-types]

| Column type | `DEFAULT` fills with | Can be filled with an explicit value |
|---|---|---|
| Numeric types | `0` | Yes |
| `keyword`, `text` | An empty string | Yes |
| `boolean` | `false` | Yes, including a string |
| `datetime`, `date_nanos`, `ip`, `version` | No default | Yes, with a string |
| `dense_vector`, `flattened`, ranges, histograms, counter fields, `aggregate_metric_double`, spatial types such as `geo_point` | No default | No |
| `unsupported` or `null`-typed columns | No default | No |

### Columns left unchanged [esql-fillnull-unchanged]

`FILLNULL` leaves a targeted column unchanged in these cases:

- **The literal value doesn't fit.** If the type doesn't match or the value is out of range, the column is skipped and a warning lists it.
- **`DEFAULT` has no value for the type.** Columns that accept an explicit value are listed in a warning that suggests providing one. Columns that no value can fill are listed in a separate warning without that suggestion.
- **The column is `null`-typed**, for example one produced by `ROW a = null`. Cast it to a concrete type first, for example `EVAL a = a::keyword`.
- **The column is `unsupported`**, for example a field that the queried indices map to conflicting types. Cast it to a single type first, for example `EVAL emp_no = emp_no::long`. With a bare `*`, the column is reported in a warning. Targeting it by name or with a wildcard pattern makes the query fail, as using it in any other command does. A column that is always `null`, such as a field whose type {{esql}} doesn't support, is skipped without a warning.

### Targeting columns [esql-fillnull-targeting]

Targeting works the same for named columns, wildcard patterns, and `*`. Listing `*` together with a name or pattern still targets every column.

- A column that resolves but whose type the value doesn't fit is skipped with a warning.
- A target that doesn't resolve fails the query with a verification error, even when `*` is listed alongside it. This covers an unknown column name and a wildcard pattern that matches no column.
- If [`SET unmapped_fields`](/reference/query-languages/esql/esql-unmapped-fields.md) is `LOAD` or `LOAD_ALL`, a name that is absent from the mapping but loaded at the source resolves as an unmapped column, and `FILLNULL` can fill it. This only holds while the column is still in `FILLNULL`'s input. A name that an earlier command dropped, for example a [`STATS`](/reference/query-languages/esql/commands/stats-by.md) that doesn't output it, still fails as an unknown column.

### Column limit [esql-fillnull-limit]

The columns filled by all the `FILLNULL` commands in a single query share a limit, [`esql.query.max_fillnull_fields`](/reference/elasticsearch/configuration-reference/esql-settings.md#esql-query-max-fillnull-fields). Each `FORK` branch and view reference that runs one counts toward that query's total. An `IN` subquery runs as a query of its own with its own budget, so its columns aren't added to the outer query's total. A query that would exceed its limit is rejected rather than filling a subset. With wide data, name the columns you need, or narrow the input with [`KEEP`](/reference/query-languages/esql/commands/keep.md) or [`DROP`](/reference/query-languages/esql/commands/drop.md) before `FILLNULL ... ON *`.

## Performance [esql-fillnull-performance]

A filled column is computed by {{esql}} rather than read from the index. A [`WHERE`](/reference/query-languages/esql/commands/where.md) filter or a [`SORT`](/reference/query-languages/esql/commands/sort.md) on a filled column therefore cannot be pushed down to Lucene, and it can be slower than the same query on the original field.

`FILLNULL ... ON *` does work for every column it targets, up to the `esql.query.max_fillnull_fields` limit. Use [`KEEP`](/reference/query-languages/esql/commands/keep.md) or [`DROP`](/reference/query-languages/esql/commands/drop.md) before it to fill only the columns that you need.

## Examples

Replace the nulls in a single column with a value, leaving the rows that already have a value untouched:

:::{include} ../../generated/x-pack-esql/commands/examples/fillnull.csv-spec/onColumnForDocs.md
:::

Fill every column with the default for its type using `DEFAULT ON *`:

:::{include} ../../generated/x-pack-esql/commands/examples/fillnull.csv-spec/defaultAllForDocs.md
:::
