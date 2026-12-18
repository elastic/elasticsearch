```yaml {applies_to}
serverless: ga
stack: preview 9.1-9.3, ga 9.4+
```

The `FORK` processing command creates multiple execution branches to operate
on the same input data and combines the results in a single output table.

## Syntax

```esql
FORK ( <processing_commands> ) ( <processing_commands> ) ... ( <processing_commands> )
```

## Description

The `FORK` processing command creates multiple execution branches to operate
on the same input data and combines the results in a single output table. A discriminator column (`_fork`) is added to identify which branch each row came from.

Together with the [`FUSE`](/reference/query-languages/esql/commands/fuse.md) command, `FORK` enables hybrid search to combine and score results from multiple queries. To learn more about using {{esql}} for search, refer to [ES|QL for search](docs-content://solutions/search/esql-for-search.md).


::::{applies-switch}

:::{applies-item} { serverless: ga, stack: ga 9.4+ }
`FORK` branches do not have an implicit `LIMIT 1000`.
:::

:::{applies-item} stack: preview 9.1-9.3
An implicit `LIMIT 1000` is added to each `FORK` branch.
:::

::::

## Output behavior

`FORK` merges its branch outputs into a single table, adding a `_fork` discriminator
column to each row to indicate which branch it came from.

### Branch identification

The `_fork` column takes values like `fork1`, `fork2`, `fork3`, corresponding to the
order branches are defined.

### Column handling

Branches can output different columns. Columns with the same name must have the same
data type across all branches; missing columns are filled with `null` values.

### Row ordering

Row order is preserved within each branch, but rows from different branches may be
interleaved. Use `SORT _fork` to group results by branch.

## Comparing FORK with views and subqueries

`FORK` is one of several ways to branch or combine data in ES|QL. For a detailed comparison with `FROM` subqueries and views, refer to [Combine and reuse ES|QL queries](/reference/query-languages/esql/esql-combine-reuse-queries.md#comparing-views-subqueries-and-fork).

## Limitations

:::::{applies-switch}

::::{applies-item} { "stack": "ga 9.6+", "serverless": "ga" }

- `FORK` supports a maximum number of execution branches. The limit is the [`esql.query.max_branch_count_per_merge`](/reference/elasticsearch/configuration-reference/esql-settings.md#esql-query-max-branch-count-per-merge) cluster setting.
- Multiple user-written `FORK` commands can't occur along the same uninterrupted
  pipeline. A query can contain multiple `FORK` commands when a view or
  multi-source `FROM` combines branches between them, or when separate source
  branches contain their own `FORK` commands.

For example, consecutive `FORK` commands are not supported:

```esql
FROM employees
| FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
| FORK (WHERE salary > 50000) (WHERE salary <= 50000)
```

The following query is supported because the multi-source `FROM` combines its
branches before the final `FORK`:

:::{include} ../../generated/x-pack-esql/commands/examples/nested_subquery.csv-spec/forkInsideAndAfterMultiSourceFrom.md
:::
::::

::::{applies-item} stack: preview 9.1-9.3, ga 9.4-9.5
- `FORK` supports at most 8 execution branches.
- Using more than one `FORK` command in a query is not supported.
::::

:::::

- In versions older than 9.3.0 using remote cluster references and `FORK` is not supported.
- {applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga` A full-text search after `FORK` is a
  [runtime search](/reference/query-languages/esql/esql-runtime-search.md#esql-runtime-search-analyzers-fork) when
  a branch contains a command that changes the rows, such as `LIMIT` or `STATS`. A mapped `text` field in the
  output then needs an analyzer declared with `TO_TEXT` to be searched. {applies_to}`stack: ga =9.6.0` In 9.6.0, a
  runtime search after `FORK` also doesn't contribute to `_score`. This is fixed in 9.6.1.

## Examples

The following examples show how to run parallel branches and combine their results.

### Run two branches and identify rows by branch

Each `FORK` branch returns one row. `FORK` adds a `_fork` column that indicates
which branch each row came from:

:::{include} ../../generated/x-pack-esql/commands/examples/fork.csv-spec/simpleFork.md
:::

### Return row count alongside top results

Returns the total number of rows that match the query along with
the top five rows sorted by score:

:::{include} ../../generated/x-pack-esql/commands/examples/fork.csv-spec/simpleForkWithStats.md
:::
