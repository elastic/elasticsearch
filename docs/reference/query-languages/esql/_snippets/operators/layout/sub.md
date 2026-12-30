### Subtract `-` [esql-sub]
```{applies_to}
stack: ga
serverless: ga
```

:::{image} /reference/query-languages/esql/images/generated/x-pack-esql/operators/sub.svg
:alt: Syntax diagram for the Subtract operator
:class: text-center
:::

```esql
lhs - rhs
```

Subtract one value from another. If either field is [multivalued](/reference/query-languages/esql/esql-multivalued-fields.md) then the result is `null`.
You can subtract a time duration or a date period from a date, but you can't subtract one date from another.
To get the difference between two dates, use [`DATE_DIFF`](/reference/query-languages/esql/functions-operators/date-time-functions/date_diff.md).



:::{include} ../../generated/x-pack-esql/operators/types/sub.md
:::
