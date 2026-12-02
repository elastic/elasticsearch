# ES|QL TO\_SEMANTIC\_TEXT: semantic search on non-semantic\_text fields

Nov 24, 2026 · @Kishor Kharbas

## Summary

Add a `TO_SEMANTIC_TEXT` function that marks a `text` or `keyword` value as semantic at query time, so that `MATCH` on it ranks by embedding similarity instead of terms. ES|QL does the chunking, embedding and exact vector scoring itself, on the coordinator, over at most 1000 rows by default.

- **A function, not a command.** `EVAL s = TO_SEMANTIC_TEXT(title)` declares a semantic column, and `MATCH(TO_SEMANTIC_TEXT(title), "q")` does it inline. No grammar change and no new plan node for the declaration.
- **The expression carries its own configuration.** The function holds the endpoint and chunking settings, and a column assigned from it inherits them, the way `TO_TEXT` already passes on an analyzer. `MATCH` reads them from its field; there is no plan-wide binding rule.
- **Lazy and fused.** The function is an identity at runtime. One rule inserts a single chunk-embed-score node under each filter that uses a semantic `MATCH`, after all earlier filters. Chunk vectors are never materialized, so no multi-vector type is needed.
- **Build on `DENSE_VECTOR`.** The scoring node reuses `InferencePlan`, the inference operator, endpoint resolution and the runtime `_score` path. The new parts are chunking inside the operator and a max-over-chunks score.
- **No new data type in v1.** The value is `TEXT` internally, as mapped `semantic_text` already is.
- **Dense endpoints only in v1.** Sparse endpoints such as ELSER are rejected; a sparse scorer is a follow-up.
- **Ships snapshot-only first,** as a snapshot function behind a capability.

Three decisions are needed before the first PR: the reported column type, whether `LIMIT` without `SORT` implies top-n, and sparse support. They are the first three items under Open questions.

## Background

Most of the machinery already exists: `DENSE_VECTOR` embeds a text column at query time and runtime `KNN` brute-force scores it. What is missing is chunking, a best-chunk score, and `MATCH` dispatching to it.

**Mapped `semantic_text` today**

- At index time `ShardBulkInferenceActionFilter` chunks each value and calls `chunkedInfer` on the field's endpoint. Chunks and embeddings are stored with the document.
- ES|QL has no `semantic_text` data type. `DataType.fromEs` maps it to `TEXT`, and field caps only carries a boolean `isInference`. No inference ID reaches the `FieldAttribute`.
- `MATCH` on such a field is pushed down as a plain match query. The inference plugin's `SemanticMatchQueryRewriteInterceptor` turns it into a semantic query during `QueryBuilderResolver` rewrite: query inference on the coordinator, vector query on the data node.
- This only works for a `FieldAttribute`. Once the value passes through `EVAL`, `Match.isRuntimeSearch()` is true and the match becomes lexical, evaluated in memory.

**Query-time building blocks**

| Piece | What it does | Gap for this feature |
| --- | --- | --- |
| `DENSE_VECTOR` command (`DenseVector`, `DenseVectorExec`) | Embeds `text`/`keyword` columns per row through `TextEmbeddingOperator`, on the coordinator, under an implicit 1000-row limit | No chunking. Only the first value of a multi-valued input is embedded |
| Runtime `KNN` (`Knn.isRuntimeSearch()`) | Exact similarity per row on a computed `dense_vector` column, contributes to `_score` | One vector per row. No multi-vector column type exists |
| `InferKnnSimilarity` analyzer rule | Traces a column back to the `DENSE_VECTOR` node that produced it and takes the similarity from the endpoint | The same provenance trace is what `MATCH` needs |
| `TEXT_EMBEDDING` function | Folded to a literal vector before optimization by `FoldInferenceFunctions` | Constant input only, which is exactly the query side |
| `CHUNK` function (`ChunkUtils.chunkText`) | Chunks with the shared `ChunkerBuilder` and `ChunkingSettings` classes from x-pack core | Emits multi-valued keyword, not tied to embedding |
| `InferencePlan` base class | Endpoint resolution, row limit via `surrogate()`, coordinator execution, timeout | Reusable as is |

A `dense_vector` value occupies one multi-valued position of a `FloatBlock`, with the value count equal to the dimensions. That is why a row cannot hold several chunk vectors today, and it drives the main design choice below.

The user-visible workaround today is `DENSE_VECTOR` + `KNN` + `TEXT_EMBEDDING`, documented in `esql-runtime-search.md`. It needs three constructs and the endpoint named twice, and it ranks long documents poorly because nothing is chunked: the endpoint sees only what fits its input window.

## Goals and non-goals

The goal is parity with index-mapped `semantic_text` for search: a user who has only a `text` or `keyword` column can run `MATCH` against it and get semantic ranking. Source: the [syntax doc](https://docs.google.com/document/d/1w0d7uVyBSQU3xDq-MIJhNXnj-AVfoZkBf93salrrHx0/edit) and [esql-planning#1270](https://github.com/elastic/esql-planning/issues/1270).

**Goals**

- A `TO_SEMANTIC_TEXT` function that marks a `text` or `keyword` value as semantic, usable in `EVAL` to define a column or inline as the `MATCH` field.
- `MATCH` (and the `:` operator) on that value performs semantic search: chunk, embed, score by vector similarity against the query embedding.
- `_score` from a runtime semantic `MATCH` is usable in `SORT _score DESC`, the same as for a mapped field.
- Works on any source that yields text columns, including external datasets with no Lucene index behind them.
- Everywhere other than `MATCH`, the value behaves like `text` and is the original full value.
- The design leaves room for a first-class `semantic_text` type later without a syntax break.

**Non-goals**

- A `SEMANTIC_TEXT` command. The syntax doc proposes it; this design replaces it with the function. It can return later as parser sugar.
- A first-class `semantic_text` type that exposes chunks and embeddings, or accepts user-supplied ones.
- Approximate (HNSW) search. Scoring is exact brute-force over the rows that reach the `MATCH`.
- Persisting or caching embeddings across queries.
- Sparse-only behaviour beyond what the chosen inference endpoint dictates; see Open questions for ELSER.

## Syntax and semantics

`TO_SEMANTIC_TEXT` returns its input unchanged and marks the result as semantic; the embedding work happens only when a `MATCH` uses it. The syntax doc proposes a `SEMANTIC_TEXT` command and lists the function as future work. This proposal makes the function the only surface, and keeps the command's options.

```
TO_SEMANTIC_TEXT(field [, { options }])
```

**Named column.** Declare once with `EVAL`, then match on the column as often as needed.

```esql
FROM products METADATA _score
| WHERE category : "clothes"
| EVAL semantic_description = TO_SEMANTIC_TEXT(description)
| WHERE MATCH(semantic_description, "Floral bridesmaid classic dress")
| SORT _score DESC
| LIMIT 10
```

**Inline.** No intermediate column.

```esql
FROM products METADATA _score
| WHERE MATCH(TO_SEMANTIC_TEXT(description), "Floral bridesmaid classic dress")
| SORT _score DESC
| LIMIT 10
```

**Options.**

```esql
FROM products METADATA _score
| EVAL semantic_description = TO_SEMANTIC_TEXT(description, {
    "inference_id": ".jina-embeddings-v5-omni",
    "chunking_settings": { "strategy": "word", "max_chunk_size": 120, "overlap": 40 }
  })
| WHERE MATCH(semantic_description, "Floral bridesmaid classic dress")
| SORT _score DESC
| LIMIT 10
```

| Option | Required | Meaning |
| --- | --- | --- |
| `inference_id` | No | Endpoint that embeds the chunks. Must be a dense embedding endpoint in v1. Defaults as `DENSE_VECTOR` does: `.jina-embeddings-v5-text-small` if registered, else `.multilingual-e5-small-elasticsearch`. |
| `search_inference_id` | No | Endpoint that embeds the query string. Defaults to `inference_id`. |
| `chunking_settings` | No | Same object as the mapping: `strategy` (`sentence`, `word`, `recursive`, `none`), `max_chunk_size`, `overlap` (word only), `sentence_overlap` (sentence only). Defaults to the endpoint's chunking settings. |

**Rules**

- `field` is any expression of type `text` or `keyword`, not only a column. `TO_SEMANTIC_TEXT(CONCAT(title, " ", body))` is valid. Any other type is an analysis error.
- *Proposed:* a field already mapped as `semantic_text` is an error, with a message pointing the user at plain `MATCH`.
- The options map must be a constant. Unknown keys are an analysis error.
- The result reports `"type": "semantic_text"`. Functions and operators that accept `text` accept it and see the full original value.
- The function may appear wherever an expression may. It is an identity at runtime and makes no inference call. Only `MATCH` and the `:` operator act on the semantic marking.
- The marking survives `KEEP`, `RENAME` and `EVAL x = col`. It is lost through any function that transforms the value, such as `CONCAT` or `TO_UPPER`; `MATCH` on that result is lexical.
- *Proposed:* a multi-valued input is treated as the mapping treats an array of strings. Each value is chunked on its own and the row's score is taken over all chunks.
- With the inline form, each `MATCH` restates the options. Two inline calls with equal arguments and options are treated as the same column.

The syntax doc spells the chunking option both `chunking_settings` and `chunk_settings`. This proposal uses `chunking_settings` to match the mapping.

A `SEMANTIC_TEXT` command can be added later as pure parser sugar for `EVAL name = TO_SEMANTIC_TEXT(...)` if a default column name such as `description.semantic` is still wanted.

## Design

`TO_SEMANTIC_TEXT` is an identity function that carries the semantic configuration, and a column assigned from it carries the same configuration. `MATCH` decides by looking at its own field. A single rule then puts one fused chunk-embed-score step under the filter that uses it. Chunk vectors never become a column, so no multi-vector type is needed for v1.

### Type: `TEXT` plus a property on the expression

The function returns `DataType.TEXT` and carries a `SemanticTextConfig`: endpoint IDs, similarity and chunking settings. No `DataType.SEMANTIC_TEXT` is added in v1.

- Mapped `semantic_text` is already `TEXT` in ES|QL, so every existing function keeps working with no type-resolution changes.
- ES|QL already has this exact pattern. `TO_TEXT(x, {"analyzer": ...})` declares a values analyzer, `ReferenceAttribute` stores it, and `Alias#toAttribute` copies it across `EVAL` and `RENAME`. The interface is `AnalyzedTextExpression`; its Javadoc asks to revisit the design when a second text-column property appears. This is that property, and `TO_SEMANTIC_TEXT` is its declaration site.
- The response column type is reported as `semantic_text` through column metadata, not through `DataType`. Whether mapped fields should report the same is an open question.

### What is added, by stage

| Stage | New or changed | Role |
| --- | --- | --- |
| Function | `ToSemanticText extends EsqlScalarFunction`, registered in `snapshotFunctions()` at first | `(field, options)`. Its evaluator is the field's evaluator. Implements the property interface |
| Grammar | none | A function needs no lexer or parser change |
| Pre-analysis | `PreAnalyzer` (extended) | Already collects `inference_id` from unresolved inference functions. Extended to read this function's two IDs from its options map, or the default candidates when omitted |
| Analyzer | `ResolveInference` (extended) | Validates task types and matching similarity, picks the default endpoint, and stores the resolved `SemanticTextConfig` on the function |
| Attribute | `ReferenceAttribute`, `Alias#toAttribute` | Carry `SemanticTextConfig` next to the values analyzer |
| Pre-optimizer | `FoldInferenceFunctions` (extended) | Embeds each semantic `MATCH` query string once with `searchInferenceId`. Must skip `ToSemanticText` itself: it has endpoints but nothing to fold |
| Optimizer | new `ExtractSemanticScore` | Rewrites a `Filter` that contains semantic `MATCH` calls; inserts `SemanticScore` under it |
| Logical / physical | `SemanticScore extends InferencePlan`, `SemanticScoreExec extends InferenceExec` | The only plan node the feature adds, and the only place inference runs. Carries the row limit and timeout |
| Operator | `SemanticScoreOperator extends InferenceOperator` | Chunks, embeds, scores, appends one `DoubleBlock` per query |

### How `MATCH` is rewritten

1. **Decide locally.** `Match` asks its field expression for a `SemanticTextConfig`. The field is either a column that carries one or a `TO_SEMANTIC_TEXT(...)` call. If there is a configuration and the match is a runtime search, it is a semantic match. Otherwise nothing changes: pushed down for mapped fields, lexical for other runtime columns.
2. **Embed the query.** The query string is constant, so it is embedded before optimization, the same way `TEXT_EMBEDDING` is folded.
3. **Extract.** `ExtractSemanticScore` visits each `Filter`. For every semantic `MATCH` in its condition it creates a hidden `$$semantic_score` attribute and inserts a `SemanticScore` node directly under the filter that computes it. Matches on the same input and configuration share one node. Each MATCH gets its own synthetic attribute, named with Attribute.rawTemporaryName(field name, "semantic\_score", new NameId().toString()) as HoistProjects and TemporaryNameGenerator do, so names are unique per query even when several matches share a node or target the same field.
4. **Materialize the input if needed.** The score node reads its text from a column. For the inline form `MATCH(TO_SEMANTIC_TEXT(expr), q)` where `expr` is not a plain column, the rule adds an `Eval` under the score node that computes `expr` once.
5. **Replace the function.** In the condition, `MATCH(field, q)` becomes an internal expression over `$$semantic_score`. It is true when the score is not null, and it contributes the score times the `MATCH` `boost` option to `_score` through the existing `ScoreOperator` path.

The optimizer never has to move or remove the inference node. Declaring a semantic column adds no plan node; the node is created only where the `MATCH` is, so `WHERE price < 50 | WHERE MATCH(...)` embeds only rows that pass the price test, and a semantic column that is never matched never causes an inference call. Other conjuncts of the same filter are split off below the new node.

Both forms from the Syntax section produce the same plan. The inline form on an indexed field is still a runtime search: it is bounded by the row limit and is never pushed to Lucene.

In v1 a semantic `MATCH` is supported in `WHERE`. Supporting it under `SCORE()` in `EVAL` is the same extraction applied to `Eval`; see the `_score` item under Open questions. In `STATS ... WHERE` it is an analysis error.

&#91;embedded content: query as written vs plan as executed · 2 data-node steps, 3 coordinator steps\]

The price filter and the row limit run before any inference call; the accented step is the only new operator.

### How the binding works

There is no plan-wide rule. The configuration travels with the attribute, and each consumer reads it from the expression in front of it.

**Existing code this copies.** `Alias#toAttribute` already forwards the analyzer when it mints the reference for an `EVAL` or `RENAME` output:

```java
new ReferenceAttribute(
    source(), null, name(), dataType(), nullable(), id(), synthetic(),
    AnalyzedTextExpression.valuesAnalyzerOf(child)   // TO_TEXT, or a reference that already carries it
)
```

Runtime `MATCH` reads it back with `AnalyzedTextExpression.valuesAnalyzerOf(field())` in `SingleFieldFullTextFunction`.

**Proposed.** Generalize the interface so one object carries every text-column property, and add the semantic configuration to it:

```java
/** Replaces AnalyzedTextExpression. Implemented by ToText, ToSemanticText and ReferenceAttribute. */
public interface TextPropertiesExpression {
    TextProperties textProperties();

    static TextProperties of(Expression e) {
        return e instanceof TextPropertiesExpression t ? t.textProperties() : TextProperties.NONE;
    }
}

public record TextProperties(@Nullable String valuesAnalyzer, @Nullable SemanticTextConfig semantic) implements Writeable {}

public record SemanticTextConfig(
    String inferenceId,
    String searchInferenceId,
    SimilarityMeasure similarity,
    ChunkingSettings chunkingSettings
) implements Writeable {}

/** The declaration site, as ToText is for the analyzer. An identity at runtime. */
public class ToSemanticText extends EsqlScalarFunction implements OptionalArgument, TextPropertiesExpression {
    @Override
    public TextProperties textProperties() {
        return new TextProperties(TextPropertiesExpression.of(field).valuesAnalyzer(), resolvedConfig);
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return toEvaluator.apply(field);
    }
}
```

Because the helper takes any expression, the column form and the inline form need no separate handling. The whole binding is one method on `Match`:

```java
boolean isRuntimeSemantic() {
    return isRuntimeSearch() && TextPropertiesExpression.of(field()).semantic() != null;
}
```

**Where the property flows, and where it stops**

- `Alias#toAttribute` forwards it, so `EVAL x = col`, `RENAME` and `KEEP` preserve it. This is the existing line above with `TextProperties` in place of the analyzer string.
- Any function that transforms the value, such as `CONCAT` or `TO_UPPER`, does not implement the interface. Its output is plain text and `MATCH` on it is lexical. No rule is needed to make that happen.
- The sites that already forward the analyzer need the same one-line change: the `Analyzer` resolution site, `HoistProjects`, and `Fork`. `Fork` and `SingleFieldFullTextFunction` already compare the analyzers declared by different branches; the same comparison should reject branches that disagree on semantic configuration.
- `ReferenceAttribute` serializes the property behind the new transport version and fails with a 400 on older peers, as it does for the analyzer today.

**Cost of this approach.** Propagation is per site, so a newly added place that mints attributes can forget it. The failure is quiet: `MATCH` falls back to lexical. A csv-spec test per propagating command guards against it.

### Scoring

A row's score is the maximum over its chunks of the normalized similarity between chunk vector and query vector. This is the same best-chunk rule the mapped field uses for dense embeddings, and the same `[0, 1]` normalization as `KnnRuntimeScoreEvaluator`.

- The similarity function comes from the endpoint through `ResolvedInference.similarity()`, defaulting to cosine.
- If `inference_id` and `search_inference_id` resolve to different similarities or dimensions, analysis fails.
- A row with null or empty text has a null score and does not match.
- A row whose inference call fails gets a null score and a warning, as `DENSE_VECTOR` does with `tolerateFailures`.
- Every row with a score matches. There is no implicit top-k: ranking is `SORT _score DESC | LIMIT n`, the same contract as runtime `KNN`.

### v1 supports dense endpoints only

`inference_id` must resolve to a `text_embedding` or `embedding` task type. A `sparse_embedding` endpoint such as ELSER is rejected at analysis with a clear message. The default endpoint is therefore chosen the way `DENSE_VECTOR` chooses it: a cluster setting, then `.jina-embeddings-v5-text-small` if registered, then `.multilingual-e5-small-elasticsearch`. This differs from the mapping default, which can fall back to ELSER.

## Execution details

`SemanticScoreOperator` runs on the coordinator and holds chunk vectors only for the lifetime of one inference response. Its output is one `double` per row per distinct query.

**Where it runs.** `InferencePlan` is `ExecutesOn.Coordinator`, and its `surrogate()` puts a `Limit(rowLimit)` under the node. The limit is a pipeline breaker, so the mapper places an exchange below it. Data nodes run the scan and any pushed-down filters, then ship at most `rowLimit` rows of text. This is identical to `DENSE_VECTOR` and also covers cross-cluster and external sources, because inference is resolved and called on the coordinating cluster only.

**Per page, the operator does this:**

1. **Chunk.** For each row, every value of the input column is chunked with `ChunkUtils.chunkText`, which uses the shared `ChunkerBuilder`. Chunking is CPU-only and runs on the driver thread.
2. **Batch.** A new `ChunkedEmbeddingRequestIterator` packs chunks from consecutive rows into requests of `batch_size` texts. Each request records which row each chunk belongs to, extending the `positionValueCounts` bookkeeping that `BulkInferenceRequestItem` already has.
3. **Embed.** Requests go through the existing `InferenceOperator` machinery: at most 50 outstanding requests, responses reordered by sequence number. Documents are embedded with `InputType.INTERNAL_INGEST`.
4. **Score and discard.** The output builder computes the similarity of each returned vector against each query vector and keeps a running maximum per row. The vectors are then released.
5. **Emit.** When all chunks of a page have returned, the operator appends the score blocks and passes the page on.

**Query embedding input type.** The query is embedded with `InputType.INTERNAL_SEARCH`. `TEXT_EMBEDDING` folding currently sends `InputType.UNSPECIFIED`, so the folding path needs a parameter for it. This matters for asymmetric models such as E5 and Jina, where query and passage prefixes differ.

**Chunking defaults.** When `chunking_settings` is absent, use the endpoint's own chunking settings, else the shared default of sentence strategy, 250 words, 1 sentence overlap (`ChunkingSettingsBuilder.DEFAULT_SETTINGS`). `ResolvedInference` carries only ID, task type and similarity today, so it gains a chunking-settings field behind a new transport version.

**Memory.** Peak transient memory is bounded by outstanding requests times batch size times dimensions. With 50 requests, 16 chunks each and 1024 float dimensions that is about 3.3 MB of vectors. The buffered input pages dominate, as they do for `DENSE_VECTOR`, and are already accounted by the block factory's circuit breaker. Response vectors should be charged to the request breaker for the short time they live.

**Failures and timeouts.** The `timeout` option and failure tolerance are inherited from `InferencePlan` and `DenseVectorExec`: a failed request nulls the scores of the rows it covered and registers a warning. A row whose chunks span two requests is null if either fails.

**Several semantic columns or queries.** Within one filter, `MATCH` calls on the same column and configuration share one `SemanticScore` node: one embedding pass, one score column per distinct query string. Adjacent `WHERE` clauses each get their own node in the first implementation, because extraction runs in the pre-optimizer before filters are combined; the PR 2 spec explains why. Two different semantic columns give two nodes stacked under the filter; only the lower one adds the row limit. Two filters separated by another command each get their own node and embed the column twice, which is accepted for v1.

## Performance, cost and limits

Cost is one inference request per `batch_size` chunks, paid on every query, so the feature is bounded by a row limit and a per-row chunk cap rather than by index size. Vector scoring itself is negligible next to inference.

**Proposed settings**, all dynamic and modelled on the `esql.command.dense_vector.*` family:

| Setting | Proposed default | Effect |
| --- | --- | --- |
| `esql.semantic_text.enabled` | `true` once released | Kill switch. When off, `TO_SEMANTIC_TEXT` fails analysis |
| `esql.semantic_text.limit` | 1000 rows | Implicit `LIMIT` under each score node, same value as `DENSE_VECTOR` |
| `esql.semantic_text.max_chunks_per_row` | 32 | Chunks past the cap are not embedded; a warning is registered |
| `esql.semantic_text.batch_size` | per model, as `DenseVector.defaultBatchSizeFor` (16 for Jina, 10 for E5) | Chunks per inference request |
| `esql.semantic_text.default_inference_id` | unset | Overrides the built-in default endpoint |

The chunk cap and its value are placeholders to settle by benchmark. At the defaults the worst case is 32,000 chunks, or 2,000 requests at batch size 16.

**Expected request counts** at the default row limit and batch size 16:

| Text per row | Chunks per row (250-word sentence chunks) | Requests for 1000 rows |
| --- | --- | --- |
| Product description, under 250 words | 1 | 63 |
| Article, about 1,000 words | 4 to 5 | 250 to 313 |
| Long document, 8,000 words or more | 32 (capped) | 2,000 |

**What users must know**

- The row limit selects the *first* 1000 rows that reach the semantic match, not the best 1000. A lexical or structured `WHERE` before the `MATCH` is what makes results good. The docs should lead with the filter-then-rank pattern.
- When the implicit limit actually truncates input, the query should say so. Proposed: a response warning naming the setting. `DENSE_VECTOR` has the same behaviour and should get the same warning.
- Nothing is cached. Running the same query twice embeds the same chunks twice. Users with a stable corpus should map the field as `semantic_text`.
- Latency is dominated by inference round trips: requests divided by 50 concurrent, times endpoint latency.

**Benchmarks to run before leaving snapshot**

- End-to-end latency for 100, 1000 and 5000 rows at 1, 4 and 32 chunks per row, against EIS Jina and local E5.
- Ranking quality against the same corpus mapped as `semantic_text`. Exact scoring should match or beat HNSW on the filtered subset.
- Coordinator heap under concurrent queries at the limits.

## Alternatives considered

The fused score operator is recommended because it is the only option that needs no new block type and never changes row cardinality.

| Option | How it works | Why not for v1 |
| --- | --- | --- |
| **A. Fused chunk-embed-score operator (recommended)** | `MATCH` becomes a hidden `double` column computed by one inference operator | Chunks and embeddings are not visible to the user. Acceptable: exposing them is a stated non-goal |
| B. Multi-vector column | `SEMANTIC_TEXT` materializes chunk texts and vectors per row in a new composite block; `MATCH` and `KNN` learn max-over-vectors | Needs a new block type, serialization, and changes across MV and vector functions. This is the first-class type and should be its own project. Option A does not block it |
| C. Desugar to existing commands | Rewrite to `CHUNK` + `MV_EXPAND` + `DENSE_VECTOR` + `KNN` + `STATS MAX(_score) BY row` | Needs a synthetic row identity, changes cardinality mid-plan, loses row order, and carries every other column through an aggregation |
| D. Eager embedding at the declaration | `TO_SEMANTIC_TEXT` embeds every row where it is evaluated, like `DENSE_VECTOR` | Pays inference when no `MATCH` follows, and before later filters. Also needs option B to hold the vectors |
| E. Push to data nodes | Chunk and embed on data nodes next to the scan | Removes the coordinator bottleneck, but fans inference calls out from every data node and makes a global row limit hard to enforce. Worth revisiting once limits need to grow |
| F. No declaration; `MATCH` option only | `MATCH(description, "q", {"semantic": true, "inference_id": ...})` | Repeats configuration at every call and gives no column to reuse. The inline function form gives the same one-line use without a new option |

**Why not a real `DataType.SEMANTIC_TEXT` now.** A new data type touches type resolution for every function that accepts `TEXT`, plus casting, block loaders and serialization. Mapped `semantic_text` fields would still be `TEXT`, so the two would behave differently until the mapped side is migrated too. Carrying the configuration as a property of the column gives the same user-visible behaviour with a fraction of the surface.

**Why not bind `MATCH` by provenance.** An earlier draft kept the configuration on the `SEMANTIC_TEXT` plan node and had an analyzer rule trace each `MATCH` field back to it through alias chains, as `InferKnnSimilarity` does for `KNN`. It works, but it needs a plan-wide rule to bind, score requests attached to a distant node, a step to sink that node under the filter and a step to prune it when unused. Carrying the property on the column replaces all four with one local check and one local rewrite.

**Why a function rather than a command.** The syntax doc's `SEMANTIC_TEXT` command would need a lexer token, a parser rule, a plan node and its own endpoint-resolution hook, all to produce what `EVAL` already produces. The function needs none of them, composes with any expression, and allows the inline form. What the command offered beyond that is a default output name, which sugar can restore later.

## Testing, rollout and backwards compatibility

The function ships snapshot-only behind a capability, then is released as preview the way `DENSE_VECTOR` was.

**Gating**

- Registry: `TO_SEMANTIC_TEXT` is listed in `EsqlFunctionRegistry.snapshotFunctions()` until release. No lexer or parser change.
- Capability: `TO_SEMANTIC_TEXT_FUNCTION(Build.current().isSnapshot())` in `EsqlCapabilities.Cap`. Every csv-spec and YAML test requires it. Read the Javadoc of `EsqlCapabilities.Cap` and `FunctionDefinition.Builder#capabilities` first to choose between the two capability mechanisms.
- Setting: `esql.semantic_text.enabled`, checked when the function is resolved.

**Serialization**

- `ToSemanticText.ENTRY` registered with the other scalar functions. `SemanticScore.ENTRY` and `SemanticScoreExec.ENTRY` registered in `PlanWritables`.
- One new named transport version, `esql_to_semantic_text`, generated with `./gradlew generateTransportVersion`. It guards the function, both plan nodes, the `TextProperties` field on `ReferenceAttribute`, and the new chunking-settings field on `ResolvedInference`.
- `ReferenceAttribute` refuses to write a semantic property to a peer that predates the version, returning a 400, as it does for the values analyzer. A `Verifier` check modelled on `checkDenseVectorSupported` gives the same answer earlier with a clearer message.

**Existing behaviour that must not change**

- `MATCH` on a mapped `semantic_text` field: still pushed down and rewritten by the inference plugin.
- `MATCH` on any other runtime `text` column: still lexical.
- `TO_TEXT` and its analyzer option: the interface is generalized, behaviour and wire format are unchanged.

**Tests**

| Layer | What it covers |
| --- | --- |
| Parser (`StatementParserTests`) | Column form and inline form, options map, errors for non-constant options and unknown keys |
| Analyzer and verifier | Input type errors, sparse endpoint rejected, mismatched `search_inference_id`, property carried through `EVAL` and `RENAME`, decay to lexical after `CONCAT` |
| Optimizer | Score node inserted under the consuming filter, no node when the column is never matched, non-semantic conjuncts split below, one embedding pass for two queries |
| Operator (`SemanticScoreOperatorTests`) | Chunk-to-row bookkeeping across request boundaries, max over chunks, multi-valued input, chunk cap warning, failed request gives null plus warning |
| csv-spec (`to_semantic_text.csv-spec`) | End to end with the test inference service. Assert order by pinning on a uniquely nearest row or assert counts, not exact score tables |
| YAML REST | Column type in the response, warnings, setting toggles, explicit mappings in `indices.create` |
| Mixed cluster / CCS | Function rejected on old versions; remote rows scored on the coordinating cluster |

Other touchpoints: `FeatureMetric` or function telemetry so usage is counted, `ApproximationVerifier` for the new `SemanticScore` node, generated function docs, and the docs pages under `docs/reference/query-languages/esql/` including `esql-runtime-search.md`.

**Suggested PR sequence**

1. **PR 1, function and binding**: `ToSemanticText` as a snapshot function, endpoint resolution, `SemanticTextConfig` carried by the column, `Match.isRuntimeSemantic()`. `MATCH` on a semantic value is rejected for now. Spec: PR 1 spec
2. **PR 2, execution**: query embedding and `ExtractSemanticScore` in the pre-optimizer, `SemanticScore`, `SemanticScoreExec`, `SemanticScoreOperator`, scoring, limits, warnings and docs. Feature works end to end in snapshot. Spec: PR 2 spec
3. Benchmarks, then release the function as preview.

## Open questions

Each has a recommendation; the first three change user-visible behaviour and need a decision before the first PR.

1. **Reported column type.** The syntax doc says the output type is `semantic_text`, but mapped `semantic_text` fields report `text` today. Recommendation: report `semantic_text` for runtime columns only if mapped fields switch too, otherwise report `text` for both and expose the semantic role through the existing `_meta.field` role (`Role.SEMANTIC`).
2. **`WHERE MATCH(...) | LIMIT 10` without a sort.** The syntax doc's examples have no `SORT _score DESC`. With pass-all semantics they return 10 arbitrary rows. Recommendation: keep pass-all, matching runtime `KNN`, and fix the examples to use `METADATA _score` and `SORT _score DESC`. The alternative is to treat a directly following `LIMIT n` as top-n by score, which mirrors how a pushed-down `KNN` takes `k` from `LIMIT` but makes `LIMIT` reorder rows.
3. **Sparse endpoints.** The mapping default can be ELSER, and users will expect `inference_id: ".elser-2-elasticsearch"` to work. Recommendation: reject in v1, then add a sparse scorer (dot product of token weights, max over chunks) as a follow-up, since the operator shape is the same.
4. **Sources without `_score`.** Ranking needs `METADATA _score`. Confirm that external datasets and `ROW` can declare it, or expose the score another way, for example by allowing `SCORE(MATCH(...))` in `EVAL` after the declaration.
5. **Silent truncation.** Should hitting the implicit row limit be a warning (recommended) or an error unless the user wrote an explicit `LIMIT`?
6. **Default chunking source.** Endpoint chunking settings (recommended, needs the `ResolvedInference` change) or always the shared default?
7. **Already-semantic input.** Error (recommended) or silently pass the mapped field through so one query works across indices where the field is mapped differently?
8. **Other consumers.** `KNN`, `MATCH_PHRASE`, `QSTR` and `KQL` on the column stay lexical or unsupported in v1. `TOP_SNIPPETS` and `HIGHLIGHT` could later return the best chunk, since the operator already knows which chunk won.
9. **Command sugar.** Is a `SEMANTIC_TEXT` command still wanted on top of the function, for the default `description.semantic` column name? Recommendation: not in v1; decide after the function has had preview feedback.
