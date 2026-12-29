### Inequality `!=` [esql-not_equals]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/not_equals.svg
:alt: Syntax diagram for the Inequality operator
:class: text-center
:::

```esql
lhs != rhs
```

Check if two fields are unequal. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.

:::{include} ../../generated/x-pack-esql/operators/detailedDescription/not_equals.md
:::

:::{include} ../../generated/x-pack-esql/operators/types/not_equals.md
:::
