### Greater than `>` [esql-greater_than]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/greater_than.svg
:alt: Syntax diagram for the Greater than operator
:class: text-center
:::

```esql
lhs > rhs
```

Check if one field is greater than another. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.

:::{include} ../../generated/x-pack-esql/operators/detailedDescription/greater_than.md
:::

:::{include} ../../generated/x-pack-esql/operators/types/greater_than.md
:::
