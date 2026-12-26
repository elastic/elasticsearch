### Multiply `*` [esql-mul]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/mul.svg
:alt: Syntax diagram for the Multiply operator
:class: text-center
:::

```esql
lhs * rhs
```

Multiply two numbers together. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.



:::{include} ../../generated/x-pack-esql/operators/types/mul.md
:::
