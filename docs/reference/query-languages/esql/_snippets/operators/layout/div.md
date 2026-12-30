### Divide `/` [esql-div]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/div.svg
:alt: Syntax diagram for the Divide operator
:class: text-center
:::

```esql
lhs / rhs
```

Divide one number by another. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.

:::{include} ../../generated/x-pack-esql/operators/detailedDescription/div.md
:::

:::{include} ../../generated/x-pack-esql/operators/types/div.md
:::
