---
applies_to:
  stack: ga 9.7+
  serverless: ga
navigation_title: "Score by distance"
description: "Use DECAY in ES|QL to score rows by how close a number, date, or point is to an origin, and to combine that score with search relevance."
type: how-to
products:
  - id: elasticsearch
---

# Score by distance with {{esql}} `DECAY` [esql-decay-scoring]

Use `DECAY` to score rows by how close a number, date, or point is to an origin, and to combine that score with search
relevance. For the parameters, units, and curve formulas, refer to
[](/reference/query-languages/esql/functions-operators/search-functions/decay.md).

`DECAY` returns a score between 0 and 1. Values at the origin score 1, and the score falls as the distance grows, so a
row far from the origin isn't excluded but ranks lower. Use it to boost recent documents, places near a location, or
prices near a target.

This query scores employees by how close their salary is to 50,000:

:::{include} _snippets/generated/x-pack-esql/commands/examples/docs-decay.csv-spec/decaySalary.md
:::

## Choose a curve [esql-decay-scoring-curves]

To change how quickly the score falls, set the `type` option:

`linear`
:   The default. Falls in a straight line and reaches 0.

`exp`
:   Falls quickly near the origin and then more slowly, without reaching 0.

`gauss`
:   Falls slowly near the origin, then quickly, then slowly again, without reaching 0.

All three curves go through the score `decay` at distance `scale`. This query compares them for a `scale` of 10:

:::{include} _snippets/generated/x-pack-esql/commands/examples/docs-decay.csv-spec/decayCurves.md
:::

The following chart compares the three curves for the same origin, offset, and scale:

![Linear, exponential, and Gaussian decay curves](../images/decay_2d.png "")

## Choose `scale`, `offset`, and `decay` [esql-decay-scoring-parameters]

To control how quickly the score falls, choose a distance and the score it should get. A `scale` of 10 with the
default `decay` of 0.5 means a value 10 away from the origin scores 0.5, and `DECAY` works out the curve through that
point.

* Set `scale` to the distance at which the score should drop to `decay`.
* Set `offset` to the distance from the origin within which distance shouldn't matter. Values within `offset` score 1,
  and the curve starts at `offset`, so the score drops to `decay` at `offset` plus `scale`.
* Set `decay` to the score at that point, for example `0.25` for a steeper drop.

The unit of `scale` and `offset` depends on the type of the value: numbers for numeric values and Cartesian points,
time durations and periods such as `12 hours` or `7 days` for dates, and distance strings such as `"200km"` for geo
points. For details, refer to [](/reference/query-languages/esql/functions-operators/search-functions/decay.md).

This query scores employees by how close they were hired to the start of 1990. Hires within 30 days of it all score 1:

:::{include} _snippets/generated/x-pack-esql/commands/examples/docs-decay.csv-spec/decayHireDate.md
:::

To test a choice before you apply it to your data, score a list of distances with
[`ROW`](/reference/query-languages/esql/commands/row.md). With an `offset` of 5, every distance up to 5 scores 1, and
the curve then falls as before:

:::{include} _snippets/generated/x-pack-esql/commands/examples/docs-decay.csv-spec/decayOffset.md
:::

## Combine with relevance [esql-decay-scoring-relevance]

To boost search results, multiply the relevance score [`_score`](/reference/query-languages/esql/esql-metadata-fields.md)
by `DECAY`. This query finds books by Faulkner and boosts those published close to 2005. The `exp` curve with a
`decay` of 0.25 and a `scale` of 1 keeps a quarter of the score for each year away from 2005:

:::{include} _snippets/generated/x-pack-esql/commands/examples/docs-decay.csv-spec/decayBoostBooks.md
:::

The book from 2004 has the higher `_score`, but keeps only a quarter of it and ranks second.

Multiplying keeps the order of documents at the same distance and scales the others down. Other combinations give
`DECAY` a different weight:

* `_score * DECAY(...)` lets the distance reduce the relevance score.
* `_score + DECAY(...)` adds a bonus of at most 1, so the distance matters most when the relevance scores are close.
* `_score * (1 + DECAY(...))` boosts documents near the origin by up to twice their score, and keeps the score of
  distant documents.

## Boost recent documents [esql-decay-scoring-recent]

To boost recent documents, multiply `_score` by the `DECAY` of their timestamp. Add an `offset` so that the newest
documents all keep their full score.

This query finds log messages about cats and boosts the newest ones. The messages are a minute apart, so the query
uses a `scale` of 1 minute and an `offset` of 30 seconds. The origin is the time of the latest message, so the results
stay the same over time:

:::{include} _snippets/generated/x-pack-esql/commands/examples/docs-decay.csv-spec/decayRecent.md
:::

The three messages match equally well, so their age sets the order. The `_score` values depend on the number of
shards in the index, but `boosted` is always `_score` times `recency`. On live data, use
[`NOW`](/reference/query-languages/esql/functions-operators/date-time-functions/now.md) as the origin, for example
`DECAY(@timestamp, NOW(), 7 days, {"offset": 1 day})`.

## Rank nearby places [esql-decay-scoring-nearby]

To rank places by distance, pass the origin as a `geo_point` and `scale` as a distance string such as `"100km"` or
`"50mi"`. This query ranks airports by their distance from the center of Paris:

:::{include} _snippets/generated/x-pack-esql/commands/examples/docs-decay.csv-spec/decayNearby.md
:::

The `linear` curve reaches 0, at 200 km in this query, so filtering on the score drops places that are too far away.
`WHERE proximity > 0.1` keeps the airports within about 180 km.

## Combine several factors [esql-decay-scoring-several]

To combine several criteria, multiply their decay scores. This query looks for airports near Paris and boosts the
major ones. The `scalerank` field is 1 for the largest airports:

:::{include} _snippets/generated/x-pack-esql/commands/examples/docs-decay.csv-spec/decaySeveralFactors.md
:::

Orly is closer to the center of Paris, but Charles de Gaulle ranks first because it's the larger airport.

## Score multivalued fields [esql-decay-scoring-multivalued]

To score a [multivalued field](/reference/query-languages/esql/esql-multivalued-fields.md), score each value
separately, because `DECAY` returns `null` with a warning for multivalued input.

To score the value closest to the origin, expand the field with
[`MV_EXPAND`](/reference/query-languages/esql/commands/mv_expand.md) and keep the highest score of each document with
[`STATS`](/reference/query-languages/esql/commands/stats-by.md). `DECAY` scores each expanded value, and `MAX` keeps
the best one. Use `MIN` instead to score the value farthest from the origin.

:::{include} _snippets/generated/x-pack-esql/commands/examples/docs-decay.csv-spec/decayMultivalued.md
:::

## Handle missing values [esql-decay-scoring-missing]

To control where documents without the field rank, give them a fixed score. `DECAY` returns `null` when `value` is
`null`, for example because a document doesn't have the field, and a descending sort places `null` values first, so
these documents would rank above all others. Use
[`COALESCE`](/reference/query-languages/esql/functions-operators/conditional-functions-and-expressions/coalesce.md) to
set the score. Use `1` to treat them like values at the origin and `0` to rank them last. For example,
`COALESCE(DECAY(year, 2011, 10), 0.5)` scores books without a year 0.5.
