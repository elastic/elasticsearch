### `IS NOT NULL` [esql-is_not_null]
```{applies_to}
stack: ga
serverless: ga
```

For NULL comparison, use the `IS NULL` and `IS NOT NULL` predicates.
To learn how `NULL` affects comparisons, `WHERE`, boolean logic, and aggregation, refer to [Working with NULL values in {{esql}}](/reference/query-languages/esql/esql-null-values.md).

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/is_not_null.svg
:alt: Syntax diagram for the IS NOT NULL operator
:class: text-center
:::

```esql
field IS NOT NULL
```

:::{include} ../../generated/x-pack-esql/operators/examples/is_not_null.md
:::
