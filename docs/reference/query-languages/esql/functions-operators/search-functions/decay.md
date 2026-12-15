---
navigation_title: "DECAY"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql-functions-operators.html#esql-decay
---

# ES|QL `DECAY` function [esql-decay]

:::{include} ../../_snippets/generated/x-pack-esql/functions/layout/decay.md
:::

For a guide to the decay curves and to combining `DECAY` with search relevance, refer to
[](/reference/query-languages/esql/esql-decay-scoring.md).

## Decay curves [esql-decay-curves]

The `type` option sets how the score `S` falls off with the distance `d`, which is the distance from `origin` minus
`offset`, and at least 0.

`linear`
:   Reaches 0 at a distance of `scale / (1 - decay)`, which is twice the `scale` with the default `decay` of 0.5:

    :::{math}
    S = max \left( \dfrac{s - d}{s}, 0 \right), \quad s = \dfrac{scale}{1 - decay}
    :::

`exp`
:   Never reaches 0:

    :::{math}
    S = exp(\lambda \cdot d), \quad \lambda = \dfrac{ln(decay)}{scale}
    :::

`gauss`
:   Never reaches 0:

    :::{math}
    S = exp \left( - \dfrac{d^2}{2\sigma^2} \right), \quad \sigma^2 = - \dfrac{scale^2}{2 \cdot ln(decay)}
    :::

## Differences from `function_score` decay functions [esql-decay-function-score-differences]

If you already use the [decay functions](/reference/query-languages/query-dsl/query-dsl-function-score-query.md#function-decay)
of the `function_score` query, the following table shows how each of its options maps to `DECAY`:

| `function_score` | {{esql}} `DECAY` |
| --- | --- |
| `gauss`, `exp`, and `linear` functions | The `type` option |
| `origin` defaults to `now` for dates, and accepts date math | `origin` is required. Use `NOW()` or an expression such as `NOW() - 1 day` |
| `scale` and `offset` as strings with units, such as `"10d"` or `"2km"` | Time durations such as `240 hours` for dates, and distance strings such as `"2km"` for geo points. {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` Dates also accept periods of days and weeks, such as `10 days` |
| `multi_value_mode` of `min` or `max` | `MV_EXPAND`, then `STATS` with `MAX` of `DECAY` for `min`, or `MIN` of `DECAY` for `max`. There is no direct equivalent of `avg` and `sum`, which combine the distances before applying the curve |
| Documents without the field score 1 | `DECAY` returns `null`. Use `COALESCE` to choose the score |
| `boost_mode` | Arithmetic on `_score` and the result of `DECAY`. `_score * DECAY(...)` matches the default `multiply` |
| `score_mode` and `weight` | Arithmetic on the results of `DECAY`. Multiplying them matches the default `multiply` |
