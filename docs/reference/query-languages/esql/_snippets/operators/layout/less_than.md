### Less than `<` [esql-less_than]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/less_than.svg
:alt: Syntax diagram for the Less than operator
:class: text-center
:::

```esql
lhs < rhs
```

Check if one field is less than another. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.

:::{include} ../../generated/x-pack-esql/operators/detailedDescription/less_than.md
:::

:::{include} ../../generated/x-pack-esql/operators/types/less_than.md
:::
