### Less than or equal to `<=` [esql-less_than_or_equal]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/less_than_or_equal.svg
:alt: Syntax diagram for the Less than or equal to operator
:class: text-center
:::

```esql
lhs <= rhs
```

Check if one field is less than or equal to another. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.

:::{include} ../../generated/x-pack-esql/operators/detailedDescription/less_than_or_equal.md
:::

:::{include} ../../generated/x-pack-esql/operators/types/less_than_or_equal.md
:::
