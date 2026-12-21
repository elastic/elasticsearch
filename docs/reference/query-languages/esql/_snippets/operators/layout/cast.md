### Cast (`::`) [esql-cast-operator]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/cast.svg
:alt: Syntax diagram for the Cast operator
:class: text-center
:::

```esql
field::type
```

The `::` operator provides a convenient alternative syntax to the TO_<type> [conversion functions](../../../functions-operators/type-conversion-functions.md).


:::{include} ../../generated/x-pack-esql/operators/examples/cast.md
:::
