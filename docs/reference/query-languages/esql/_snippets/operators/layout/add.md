### Add `+` [esql-add]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/add.svg
:alt: Syntax diagram for the Add operator
:class: text-center
:::

```esql
lhs + rhs
```

Add two numbers together. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.



:::{include} ../../generated/x-pack-esql/operators/types/add.md
:::
