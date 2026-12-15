
```yaml {applies_to}
serverless: ga
stack: ga 9.4+, preview 9.2-9.3
```

The `RERANK` command uses an inference model to compute a new relevance score
for an initial set of documents, directly within your ES|QL queries.

::::{applies-switch}

:::{applies-item} { "stack": "ga 9.4+, preview =9.3", "serverless": "ga" }

`RERANK` automatically limits processing to **1000
rows by default** to prevent accidental high consumption. This limit is applied
before the `RERANK` command executes.

If you need to process more rows, you can adjust the limit using the cluster setting:
```
PUT _cluster/settings
{
  "persistent": {
    "esql.command.rerank.limit": 5000
  }
}
```

For endpoints that report a listwise model, such as `.jina-reranker-v3`,
`RERANK` sends all of these rows in a single request, so a higher limit also
means a larger request.

You can also disable the command entirely if needed:
```
PUT _cluster/settings
{
  "persistent": {
    "esql.command.rerank.enabled": false
  }
}
```
:::

:::{applies-item} stack: preview =9.2

No automatic row limit is applied. **You should always use `LIMIT` before or after `RERANK` to control the number of documents processed**, to avoid accidentally reranking large datasets which can result in high latency and increased costs.

For example:
```esql
FROM books
| WHERE title:"search query"
| SORT _score DESC
| LIMIT 100  // Limit to top 100 results before reranking
| RERANK "search query" ON title WITH { "inference_id" : "my_rerank_endpoint" }
```
:::

::::

## Syntax

::::{applies-switch}

:::{applies-item} {"stack": "ga 9.5+", "serverless": "ga"}

```esql
RERANK [column =] query ON field [, field, ...] [WITH { "inference_id" : "my_inference_endpoint" [, "timeout" : "<timeout_duration>"] }]
```

:::

:::{applies-item} stack: ga =9.4, preview 9.2-9.3

```esql
RERANK [column =] query ON field [, field, ...] [WITH { "inference_id" : "my_inference_endpoint" }]
```

:::

::::

## Parameters

`column`
:   (Optional) The name of the output column containing the reranked scores.
If not specified, the results will be stored in a column named `_score`.
If the specified column already exists, it will be overwritten with the new
results.

`query`
:   The query text used to rerank the documents. This is typically the same
query used in the initial search.

`field`
:   One or more fields to use for reranking. These fields should contain the
text that the reranking model will evaluate.

`inference_id`
:   (Optional) The ID of
the [inference endpoint](docs-content://explore-analyze/elastic-inference/inference-api.md)
to use for the task.
The inference endpoint must be configured with the `rerank` task type.
If not specified, defaults to the preconfigured `.rerank-v1-elasticsearch`
endpoint.

`timeout` {applies_to}`stack: ga 9.5+` {applies_to}`serverless: ga`
:   (Optional) Timeout for the inference request (for example, `"30s"`, `"1m"`).
    If not specified, the default search timeout applies. Use this to set a
    per-call timeout independent of the cluster-wide search timeout.

## Description

Use `RERANK` to re-score search results using a machine learning model for improved relevance.

Typically, you first use a `WHERE` clause with a function like `MATCH` to
retrieve an initial set of documents. This set is often sorted by `_score` and
reduced to the top results (for example, 100) using `LIMIT`. The `RERANK`
command then processes this smaller, refined subset, which is a good balance
between performance and accuracy.

`RERANK` writes the new scores but doesn't sort the rows by them. To get the
rows in reranked order, add a [`SORT`](/reference/query-languages/esql/commands/sort.md)
on the score column, descending, after `RERANK`.

When using `RERANK` with a multivalue column, each value is ranked individually.
The score column is then assigned the maximum score resulting from ranking the
individual values.

Each non-empty value of an `ON` field is sent to the inference endpoint as a
separate document. How `RERANK` sends the documents depends on how the
endpoint's model scores them:

* A listwise model scores each document relative to the other documents in the
  same request, so its scores are only comparable within one request. When an
  endpoint reports a listwise model, as the preconfigured `.jina-reranker-v3`
  endpoint does, `RERANK` sends the documents for all of its input rows in a
  single request.
* For every other endpoint, including the default `.rerank-v1-elasticsearch`,
  `RERANK` sends the documents in small parallel batches to reduce latency.
  This suits pointwise models, which score each document independently.

An inference endpoint that you create yourself doesn't report how its model
scores, so `RERANK` sends its documents in batches. If its model is listwise,
scores from different batches can't be compared, and sorting by them doesn't
give a reliable ranking.

When `RERANK` sends a single request, the documents are in the order in which
rows reach `RERANK`, and a listwise model can score the same documents
differently when they arrive in a different order. For reproducible results,
sort the rows before you limit and rerank them, for example with
`SORT _score DESC | LIMIT 100` before `RERANK`.

:::{tip}
Learn more about using [ES|QL for search use cases](docs-content://solutions/search/esql-for-search.md).
:::

## Requirements

The `RERANK` command requires an
[inference endpoint](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-inference-put)
configured with the `rerank` task type. If you omit the `inference_id` option,
`RERANK` uses the preconfigured `.rerank-v1-elasticsearch` endpoint, which is
available by default.

For improved relevance, you can use the preconfigured
`.jina-reranker-v3` endpoint, powered by the
[Elastic Inference Service (EIS)](docs-content://explore-analyze/elastic-inference/eis.md).
`.jina-reranker-v3` is a listwise model, which scores documents relative to the other
documents in the same request.
To use a different model, create a `rerank` inference endpoint and specify
its ID in the `WITH` clause. Refer to
[semantic reranking](docs-content://solutions/search/ranking/semantic-reranking.md)
for a full list of supported reranking models.

For endpoints that report a listwise model, `RERANK` sends all of its documents
in a single request. A large request can exceed the provider's request size
limit or the model's context window and cause the query to fail. To keep the
request small, use `LIMIT` before `RERANK`. For long text fields, rerank on
snippets from
[`TOP_SNIPPETS`](/reference/query-languages/esql/functions-operators/search-functions/top-snippets.md)
instead of the whole field, as in the document snippets example below.

If such an endpoint is configured to return only the top results, for example
with `top_n`, set that value to at least the number of documents `RERANK`
sends, or the query fails.

Each row contributes one document for each non-empty value of each `ON` field,
so a request can contain more documents than rows. To control the number of
documents:

* With a single `ON` field that has at most one value per row, `LIMIT n` before
  `RERANK` sends at most `n` documents.
* With several `ON` fields, each row contributes up to one document per field.
  For example, `LIMIT 50` with two single-valued `ON` fields sends up to 100
  documents.
* With multivalued fields, the number of documents per row varies, so `LIMIT`
  alone can't cap it. Use
  [`MV_SLICE`](/reference/query-languages/esql/functions-operators/mv-functions/mv_slice.md)
  before `RERANK` to keep a fixed number of values per row, or rerank on a
  single-valued field instead.

In a [cross-cluster query](/reference/query-languages/esql/esql-cross-clusters.md#ccq-inference-endpoints), `RERANK` runs on
the cluster that receives the query, so the inference endpoint must exist on that cluster even when
the documents come from a remote.

### Handling timeouts

`RERANK` commands may time out when processing large datasets or complex
queries. The default timeout is 30 seconds.

For endpoints that report a listwise model, the timeout applies to the single
request that contains every document, so a higher `LIMIT` makes that request
take longer.


{applies_to}`stack: ga 9.5+` {applies_to}`serverless: ga` You can set a per-call timeout using the `"timeout"` option in the `WITH` clause:
```esql
RERANK "search query" ON title WITH { "inference_id": "my_inference_endpoint", "timeout": "1m" }
```


If you can't modify your timeout limits, try the following:

* Reduce data volume with `LIMIT` or more selective filters before the `RERANK` command
* Split complex operations into multiple simpler queries
* Configure your HTTP client's response timeout (Refer to [HTTP client configuration](/reference/elasticsearch/configuration-reference/networking-settings.md#_http_client_configuration))


## Examples

### Rerank with a single field

:::{include} ../../generated/x-pack-esql/commands/examples/rerank.csv-spec/simple-query.md
:::

### Rerank with multiple fields and a custom score column

:::{include} ../../generated/x-pack-esql/commands/examples/rerank.csv-spec/two-queries.md
:::

### Combine original score with reranked score

:::{include} ../../generated/x-pack-esql/commands/examples/rerank.csv-spec/combine.md
:::

### Rerank using document snippets

:::{include} ../../generated/x-pack-esql/commands/examples/rerank.csv-spec/rerank-top-snippets.md
:::
