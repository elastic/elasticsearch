### Modulus `%` [esql-mod]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/mod.svg
:alt: Syntax diagram for the Modulus operator
:class: text-center
:::

```esql
lhs % rhs
```

Divide one number by another and return the remainder. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.



:::{include} ../../generated/x-pack-esql/operators/types/mod.md
:::
