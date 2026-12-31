### Greater than or equal to `>=` [esql-greater_than_or_equal]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/greater_than_or_equal.svg
:alt: Syntax diagram for the Greater than or equal to operator
:class: text-center
:::

```esql
lhs >= rhs
```

Check if one field is greater than or equal to another. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.

:::{include} ../../generated/x-pack-esql/operators/detailedDescription/greater_than_or_equal.md
:::

:::{include} ../../generated/x-pack-esql/operators/types/greater_than_or_equal.md
:::
