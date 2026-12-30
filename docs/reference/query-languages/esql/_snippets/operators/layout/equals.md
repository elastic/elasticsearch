### Equality [esql-equals]
```{applies_to}
stack: ga
serverless: ga
```

**Syntax**

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/equals.svg
:alt: Syntax diagram for the Equality operator
:class: text-center
:::

```esql
lhs == rhs
```

Check if two fields are equal. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.

:::{include} ../../generated/x-pack-esql/operators/detailedDescription/equals.md
:::

:::{include} ../../generated/x-pack-esql/operators/types/equals.md
:::
