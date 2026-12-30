`LOOKUP JOIN` enables you to add data from another index, AKA a 'lookup'
index, to your {{esql}} query results, simplifying data enrichment
and analysis workflows.

Refer to [the high-level landing page](../../../../esql/esql-lookup-join.md) for an overview of the `LOOKUP JOIN` command, including use cases, prerequisites, and current limitations.

## Syntax

```esql
FROM <source_index>
| LOOKUP JOIN <lookup_index> ON <join_condition>
```

## Parameters

`<lookup_index>`
:   The name of the lookup index. This must be a specific index name or alias. Wildcards and remote cluster prefixes are not supported. If the query source includes remote indices, the lookup index must exist on all involved clusters. Indices used for lookups must be configured with the [`lookup` index mode](/reference/elasticsearch/index-settings/index-modules.md#index-mode-setting). {applies_to}`vectordb: unavailable`

    In cross-cluster or cross-project queries, you can prefix the index name with `_coordinator:` to run the lookup on the coordinating node of the local cluster or origin project instead of on each remote cluster or linked project. This allows `LOOKUP JOIN` to be used after pipeline-breaking commands such as `STATS`, `LIMIT`, `SORT`. {applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga`
   
     
`<join_condition>`
:   Can be one of the following:
   * A single field name
   * A comma-separated list of field names, for example `<field1>, <field2>, <field3>`  {applies_to}`stack: ga 9.2`
   * An expression with one or more predicates linked by `AND`, for example `<left_field1> >= <lookup_field1> AND <left_field2> == <lookup_field2>`. Each predicate compares a field from the left index with a field from the lookup index using [binary operators](/reference/query-languages/esql/functions-operators/operators.md#esql-binary-operators) (`==`, `>=`, `<=`, `>`, `<`, `!=`). Each field name in the join condition must exist in only one of the indexes. Use RENAME to resolve naming conflicts. {applies_to}`stack: preview 9.2-9.5, ga 9.6+` {applies_to}`serverless: ga`
   * An expression that includes [full text functions](/reference/query-languages/esql/functions-operators/search-functions.md) and other Lucene-pushable functions, for example `MATCH(<lookup_field>, "search term") AND <left_field> == <lookup_field>`. These functions can be combined with binary operators and logical operators (`AND`, `OR`, `NOT`) to create complex join conditions. At least one condition that relates the lookup index fields to the left side of the join fields is still required.
     Any condition that is not a comparison between a left field and a lookup field can only reference fields from the lookup index.
     For example, `MATCH(<lookup_field>, <left_field>)` fails with an `Unsupported join filter expression` error. {applies_to}`stack: preview 9.3-9.5, ga 9.6+` {applies_to}`serverless: ga`
:   If using join on a single field or a field list, the fields used must exist in both your current query results and in the lookup index. If the fields contains multi-valued entries, those entries will not match anything (the added fields will contain `null` for those rows).


## Description

The `LOOKUP JOIN` command adds new columns to your {{esql}} query
results table by finding documents in a lookup index that share the same
join field value as your result rows.

For each row in your results table that matches a document in the lookup
index based on the join fields, all fields from the matching document are
added as new columns to that row.

If multiple documents in the lookup index match a single row in your
results, the output will contain one row for each matching combination.

::::{tip}
For important information about using `LOOKUP JOIN`, refer to [Usage notes](../../../../esql/esql-lookup-join.md#usage-notes).
::::

:::{include} ../../generated/x-pack-esql/commands/types/lookup-join.md
:::

## Examples

The following examples show common `LOOKUP JOIN` use cases.

### IP threat correlation

Check whether source IPs match known malicious addresses:

:::{include} ../../generated/x-pack-esql/commands/examples/docs-lookup-join.csv-spec/lookupJoinSourceIp.md
:::

To filter only for those rows that have a matching `threat_list` entry, use `WHERE ... IS NOT NULL` with a field from the lookup index:

:::{include} ../../generated/x-pack-esql/commands/examples/docs-lookup-join.csv-spec/lookupJoinSourceIpWhere.md
:::

### Host metadata correlation

Pull in environment or ownership details for each host to correlate with metrics data:

:::{include} ../../generated/x-pack-esql/commands/examples/docs-lookup-join.csv-spec/lookupJoinHostNameTwice.md
:::

### Service ownership mapping

Show logs alongside the owning team or escalation information for faster triage:

:::{include} ../../generated/x-pack-esql/commands/examples/docs-lookup-join.csv-spec/lookupJoinServiceId.md
:::

### Join on fields with different names

```{applies_to}
stack: preview 9.2-9.5, ga 9.6+
serverless: ga
```

When the join key has a different name in each index, compare the two fields in the join condition instead of renaming one of them.
In this example, `orders` stores the key in `product_id` and the `products` lookup index stores it in `id`:

```esql
FROM orders
| LOOKUP JOIN products ON product_id == id
| KEEP order_id, product_id, id, product_name
```

The order of the fields in the comparison doesn't matter.
Both key fields are kept in the output.

### Filter lookup matches with full-text search

```{applies_to}
stack: preview 9.3-9.5, ga 9.6+
serverless: ga
```

Add a [full-text function](/reference/query-languages/esql/functions-operators/search-functions.md) to the join condition to only join lookup documents that match a search.
The function must reference lookup index fields only.
In this example, only products with `running` in their `description` are joined:

```esql
FROM orders
| LOOKUP JOIN products ON product_id == id AND MATCH(description, "running")
| KEEP order_id, product_name
```

Orders that don't match any product keep their row, with `null` in the lookup fields.

### Filter before LOOKUP JOIN

`LOOKUP JOIN` is generally faster when there are fewer rows to join with. {{esql}} will try to perform any `WHERE` clause before the `LOOKUP JOIN` where possible. The following two queries produce the same results. One filters before the join, the other after. The optimizer will push the filter before the lookup when possible:

:::{include} ../../generated/x-pack-esql/commands/examples/lookup-join.csv-spec/filterOnLeftSide.md
:::

:::{include} ../../generated/x-pack-esql/commands/examples/lookup-join.csv-spec/filterOnRightSide.md
:::
