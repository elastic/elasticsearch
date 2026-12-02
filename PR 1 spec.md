# PR 1: TO\_SEMANTIC\_TEXT function and semantic binding

PR 1 adds the `TO_SEMANTIC_TEXT` function, resolves its inference endpoints during analysis, and makes the resulting `SemanticTextConfig` travel with the column. It adds no execution: a semantic `MATCH` is detected and rejected with a clear error until PR 2.

## Scope

**In this PR**

- `TO_SEMANTIC_TEXT(field [, options])`, snapshot-only, behind a capability.
- Endpoint resolution for the function: explicit `inference_id`, `search_inference_id`, and the default endpoint when none is given.
- `SemanticTextConfig`, bound to the function during analysis and carried by `ReferenceAttribute` through `EVAL`, `RENAME`, `KEEP` and `MV_EXPAND`.
- `Match.isRuntimeSemantic()`, the single check PR 2 builds on.
- A temporary verifier error for a semantic `MATCH`.

**Behaviour after this PR (snapshot builds only)**

| Query | Result |
| --- | --- |
| `EVAL s = TO_SEMANTIC_TEXT(title) \| KEEP s` | Returns `title` values unchanged, type `text` |
| `EVAL s = TO_SEMANTIC_TEXT(title, {"inference_id": "missing"})` | 400, endpoint resolution error |
| `... \| WHERE MATCH(s, "q")` or `WHERE MATCH(TO_SEMANTIC_TEXT(title), "q")` | 400: `semantic MATCH on [s] is not supported yet` |
| `MATCH` on a mapped `semantic_text` field or on any other column | Unchanged |

**Left for PR 2**: query embedding, the `SemanticScore` plan node, the operator, scoring, row and chunk limits, settings other than the kill switch, docs.

**Not changed**: grammar, `DataType`, `MATCH` signature, existing `TO_TEXT` behaviour and wire format.

## Changes by file

Paths are relative to `x-pack/plugin/esql/src/main/java/org/elasticsearch/xpack/esql/`.

| File | Change |
| --- | --- |
| `expression/function/scalar/convert/ToSemanticText.java` | **New.** The function. `EsqlScalarFunction`, `OptionalArgument`, `TextPropertiesExpression` |
| `core/expression/SemanticTextConfig.java` | **New.** Record with the resolved endpoints, similarity and chunking settings |
| `core/expression/TextProperties.java` | **New.** Record `(valuesAnalyzer, semantic)` with `NONE` |
| `core/expression/TextPropertiesExpression.java` | **New.** Interface with `textProperties()` and static `of(Expression)` |
| `core/expression/AnalyzedTextExpression.java` | Extends the new interface; `valuesAnalyzerOf` delegates to `TextPropertiesExpression.of`. The ten existing callers do not change |
| `core/expression/ReferenceAttribute.java` | Holds `TextProperties` instead of `String valuesAnalyzer`; serializes the semantic part under the new transport version |
| `core/expression/Alias.java` | `toAttribute()` passes `TextPropertiesExpression.of(child)` |
| `analysis/Analyzer.java` | `ResolveInference` binds the config; the `MV_EXPAND` reference (near line 2231) passes the full properties |
| `optimizer/rules/logical/HoistProjects.java` | The synthetic expanded reference (near line 286) passes the full properties |
| `plan/logical/Fork.java` | `checkForMergeConflict` also compares semantic configs |
| `analysis/PreAnalyzer.java` | Collects the function's endpoint IDs, or the default candidates |
| `inference/InferenceService.java`, `inference/ResolvedInference.java` | Capture the endpoint's chunking settings |
| `inference/InferenceSettings.java` | `esql.semantic_text.enabled` kill switch |
| `expression/function/fulltext/Match.java` | `isRuntimeSemantic()` and the temporary verifier failure |
| `expression/function/scalar/string/Chunk.java` | Extract option-map validation and `toChunkingSettings` into a shared static helper |
| `expression/function/EsqlFunctionRegistry.java` | Register in `snapshotFunctions()` |
| `analysis/Verifier.java` | Mixed-version check modelled on `checkDenseVectorSupported` |
| `action/EsqlCapabilities.java` | `TO_SEMANTIC_TEXT_FUNCTION(Build.current().isSnapshot())` |
| Scalar function writeables list | Register `ToSemanticText.ENTRY` |
| Transport version resources | `esql_to_semantic_text`, generated with `./gradlew generateTransportVersion` |

No grammar, `DataType` or planner change.

## Function contract

```
TO_SEMANTIC_TEXT(field [, options])  ->  text
```

| Argument | Type | Rule |
| --- | --- | --- |
| `field` | `keyword`, `text` | Any expression, single- or multi-valued. `null` in, `null` out |
| `options` | map, optional | Constant. Keys below; unknown keys are a type-resolution error |

| Option | Type | Default |
| --- | --- | --- |
| `inference_id` | keyword | First available of `DenseVector.DEFAULT_INFERENCE_ID_CANDIDATES`, after the cluster default that `DENSE_VECTOR` already honours |
| `search_inference_id` | keyword | Same as `inference_id` |
| `chunking_settings` | map | The endpoint's chunking settings, else `ChunkingSettingsBuilder.DEFAULT_SETTINGS` |

**Class shape**

```java
public class ToSemanticText extends EsqlScalarFunction
    implements OptionalArgument, TextPropertiesExpression, PostAnalysisPlanVerificationAware {

    public static final FunctionDefinition DEFINITION =
        FunctionDefinition.def(ToSemanticText.class).binary(ToSemanticText::new).name("to_semantic_text");

    private final Expression field;
    private final Expression options;                  // MapExpression or null
    @Nullable private final SemanticTextConfig config; // bound by ResolveInference
    @Nullable private final String resolutionError;    // set instead of config on failure

    ToSemanticText withConfig(SemanticTextConfig config);
    ToSemanticText withResolutionError(String error);
}
```

**Rules**

1. `dataType()` is `TEXT`. `toEvaluator` returns `toEvaluator.apply(field)`: no copy, no conversion, same as `ToText` for string inputs.
2. `foldable()` returns `false`, so constant folding cannot replace the call with a literal and drop the property.
3. `resolveType()` checks `isString(field)`, then the options map, then returns `new TypeResolution(resolutionError)` when one is set. The Verifier then reports it like any other type error.
4. `Options.resolve` only accepts literal values (`Options.java:130`), so the map is validated by hand: the two ID keys must be non-empty keyword literals; `chunking_settings` must be a nested `MapExpression` checked by the helper extracted from `Chunk` (`ALLOWED_CHUNKING_SETTING_OPTIONS` plus `ChunkingSettingsBuilder.fromMap`). The parser already builds nested maps (`ExpressionBuilder.visitMapExpression`).
5. `textProperties()` returns `new TextProperties(TextPropertiesExpression.of(field).valuesAnalyzer(), config)`. A declared analyzer on the input is kept; the semantic part is this call's.
6. `config`, `resolutionError` are part of `equals`, `hashCode`, `info()` and `replaceChildren`.
7. Only `inference_id`, `search_inference_id` and `chunking_settings` are accepted. The syntax doc's `chunk_settings` spelling is not, to match `CHUNK`.

**Error messages**

| Case | Message |
| --- | --- |
| Wrong input type | Standard `isString` message, first argument |
| Unknown option | `Invalid option [x] in [TO_SEMANTIC_TEXT(...)], expected one of [inference_id, search_inference_id, chunking_settings]` |
| Endpoint not found | The resolver's message, as `TEXT_EMBEDDING` reports it |
| Sparse or other task type | `cannot use inference endpoint [id] with task type [sparse_embedding] within a TO_SEMANTIC_TEXT function. Only inference endpoints with the task type [text_embedding, embedding] are supported.` |
| No default endpoint available | Lists each candidate and why, then `Specify an endpoint using the [inference_id] option.` |
| Feature disabled | `TO_SEMANTIC_TEXT is disabled` naming `esql.semantic_text.enabled` |

## Text properties and propagation

The config rides on the column the same way the `TO_TEXT` analyzer does today. This PR widens that one mechanism instead of adding a second.

```java
public record SemanticTextConfig(
    String inferenceId,
    String searchInferenceId,
    TaskType taskType,              // of the document endpoint; PR 2 picks the request shape from it
    SimilarityMeasure similarity,
    ChunkingSettings chunkingSettings
) implements Writeable {}

public record TextProperties(@Nullable String valuesAnalyzer, @Nullable SemanticTextConfig semantic) {
    public static final TextProperties NONE = new TextProperties(null, null);
}

public interface TextPropertiesExpression {
    TextProperties textProperties();

    static TextProperties of(Expression e) {
        return e instanceof TextPropertiesExpression t ? t.textProperties() : TextProperties.NONE;
    }
}

public interface AnalyzedTextExpression extends TextPropertiesExpression {
    @Nullable String valuesAnalyzer();

    @Override
    default TextProperties textProperties() {
        return new TextProperties(valuesAnalyzer(), null);
    }

    static String valuesAnalyzerOf(Expression e) {
        return TextPropertiesExpression.of(e).valuesAnalyzer();
    }
}
```

`SemanticTextConfig` writes `chunkingSettings` as a generic map (`asMap()`), and reads it back with `ChunkingSettingsBuilder.fromMap`. This avoids depending on the inference plugin's named writeables inside plan serialization.

**Propagation sites**

| Site | Today | After |
| --- | --- | --- |
| `Alias#toAttribute` | Passes `valuesAnalyzerOf(child)` | Passes `TextPropertiesExpression.of(child)`. Covers `EVAL s = TO_SEMANTIC_TEXT(x)`, `EVAL u = s`, `RENAME s AS u` |
| `Analyzer` `MV_EXPAND` reference | Passes the analyzer | Passes the full properties. Each expanded value is scored on its own |
| `HoistProjects` temporary reference | Passes the analyzer | Passes the full properties |
| `ReferenceAttribute` copy methods (`clone`, `withQualifier` and similar) | Keep the analyzer | Keep the full properties |
| `Fork.checkForMergeConflict` | Compares analyzers | Also compares semantic configs; mismatch reports property `semantic configurations` |

**What drops the property**

- Any function that computes a new value: `CONCAT(s, "x")`, `SUBSTRING(s, ...)`, `COALESCE(s, t)`. They do not implement the interface, so `of()` returns `NONE`.
- `TO_TEXT(s)`: `ToText` keeps returning only its own analyzer option. This is the documented way to run a lexical `MATCH` on a semantic column.
- `STATS`, `VALUES(s)`, joins and `ENRICH` outputs.

**`ReferenceAttribute` wire format**

- Keep the existing optional analyzer string where it is.
- Under `esql_to_semantic_text`, append an optional `SemanticTextConfig`.
- When the peer does not support the version and the config is non-null, throw the same 400-class exception the analyzer branch throws today (`ReferenceAttribute.java:104`). In practice the Verifier check rejects the query first.
- `innerEquals` and `innerHashCode` use the whole `TextProperties`.

**`Match.isRuntimeSemantic()`**

```java
boolean isRuntimeSemantic() {
    return isRuntimeSearch() && TextPropertiesExpression.of(field()).semantic() != null;
}
```

`ToSemanticText` is not an `AbstractConvertFunction`, so `fieldAsFieldAttribute` returns `null` for the inline form and `isRuntimeSearch()` is already `true`, even over a mapped field. In this PR, `Match`'s post-analysis verification adds a failure when `isRuntimeSemantic()` is true. PR 2 deletes that failure.

## Endpoint resolution

Inference resolution runs once per query, before analysis. Every endpoint the function may use must be collected up front, as `InferencePlan.candidateInferenceIds()` already does for `DENSE_VECTOR`.

**Step 1. `PreAnalyzer`: collect IDs**

In the existing `forEachExpression(UnresolvedFunction.class, ...)` loop (`PreAnalyzer.java:211`), add a branch for the name `to_semantic_text`:

- If argument 2 is a `MapExpression`, read `inference_id` and `search_inference_id` when they are string literals and add them.
- If `inference_id` is absent, add the cluster default when configured, else every entry of `DenseVector.DEFAULT_INFERENCE_ID_CANDIDATES`.
- Malformed options add nothing; type resolution reports them later.

The current helper `inferenceId(fn, def)` looks for a positional parameter named `inference_id`, so it does not fit a map argument. Add a separate helper instead of extending it.

**Step 2. `InferenceService.resolveInferenceIds`: capture chunking settings**

`ResolvedInference` gains `@Nullable ChunkingSettings chunkingSettings`, filled from `endpoint.getChunkingSettings()` (`ModelConfigurations`). Its `writeTo` and reader gate the new field on `esql_to_semantic_text` and use the same generic-map encoding as `SemanticTextConfig`.

**Step 3. `Analyzer.ResolveInference`: bind**

Add a third pass to `apply`:

```java
plan.transformExpressionsOnly(ToSemanticText.class, f -> resolveToSemanticText(f, context))
```

`resolveToSemanticText` does, in order:

1. If the kill switch is off, return `f.withResolutionError(...)`.
2. Pick `inferenceId`: the option if given; else the first default candidate that resolved with an accepted task type. Reuse the loop in `selectDefaultInferenceId`, generalized to return an ID or a list of rejections.
3. Pick `searchInferenceId`: the option if given, else `inferenceId`.
4. Look both up in `context.inferenceResolution()`. A missing one gives `withResolutionError(getError(id))`.
5. Check both task types are `TEXT_EMBEDDING` or `EMBEDDING`. Otherwise use the task-type message from the Function contract.
6. `similarity` = the document endpoint's `ResolvedInference.similarity()`, or `COSINE` when the endpoint reports none. When the two endpoints report different similarities, fail: the query and document vectors would not be comparable.
7. `chunkingSettings` = the option if given, else the endpoint's, else `ChunkingSettingsBuilder.DEFAULT_SETTINGS`.
8. Return `f.withConfig(new SemanticTextConfig(...))`.

**Why binding here is early enough**

`ResolveFunctions` and `ResolveInference` both run in the `Initialize` batch (`Analyzer.java:337` and `:340`). `ResolveRefs` runs in the next batch. A downstream reference to `s` is minted from `Alias#toAttribute` only during `ResolveRefs`, so it always sees a bound config. No fix-up pass over references is needed. An analyzer test must lock this ordering in.

**Settings plumbing**

The kill switch and the cluster default live in `InferenceSettings`. `DENSE_VECTOR` reads them in the parser (`LogicalPlanBuilder.java:1867` and `:1974`), which a function call does not pass through. This PR must hand `InferenceSettings` to `PreAnalyzer` and `AnalyzerContext`. I have not traced that path; it is the one piece of plumbing to confirm first.

- New: `esql.semantic_text.enabled`, dynamic, default `true`. The function is snapshot-only, so the default does not expose it.
- Reused: `esql.command.dense_vector.default_inference_id` as the cluster default. A dedicated setting can come later if the two need to differ.

**Not validated in this PR**

Embedding dimensions of the two endpoints are not compared, because `ResolvedInference` does not carry them. PR 2 fails the query at run time when the lengths differ.

## Gating, serialization and tests

**Gating**

- Function registered in `snapshotFunctions()` only.
- Capability `TO_SEMANTIC_TEXT_FUNCTION(Build.current().isSnapshot())`. Every csv-spec and YAML test requires it. Read the Javadoc of `EsqlCapabilities.Cap` and `FunctionDefinition.Builder#capabilities` first; `AGENTS.md` requires it and they describe two different mechanisms.
- Verifier: when `minimumVersion` does not support `esql_to_semantic_text` and the plan holds a `ToSemanticText`, fail with a 4xx, as `checkDenseVectorSupported` does.

**Serialization**

| Type | How |
| --- | --- |
| `ToSemanticText` | `NamedWriteableRegistry.Entry`; writes source, field, optional options, optional config. Never sent to a node below the new version because of the Verifier check |
| `SemanticTextConfig` | Plain `Writeable`, chunking settings as a generic map |
| `ReferenceAttribute` | Optional config appended under the new version |
| `ResolvedInference` | Optional chunking settings appended under the new version |

Generate the version with `./gradlew generateTransportVersion` after confirming backport branches. Do not hand-edit the resource files.

**Tests**

| Test | Covers |
| --- | --- |
| `ToSemanticTextTests` (`AbstractScalarFunctionTestCase`) | Identity for `keyword` and `text`, multi-valued, null |
| `ToSemanticTextErrorTests` | Wrong input type, unknown option, non-map `chunking_settings`, invalid chunking values |
| `ToSemanticTextSerializationTests` | Round trip with and without options and config |
| `SemanticTextConfigTests` (`AbstractWireSerializingTestCase`) | Round trip for each chunking strategy |
| `ReferenceAttributeTests` | Round trip with properties; old-version write with a config throws; old-version read gives `null` |
| `PreAnalyzerTests` | Explicit IDs collected; default candidates collected when no ID; nothing for malformed options |
| `AnalyzerTests` | Config bound for explicit, search-only and default endpoints; each error from the contract table; kill switch |
| `AnalyzerTests` (propagation) | Config present after `EVAL`, `EVAL u = s`, `RENAME`, `KEEP`, `MV_EXPAND`; absent after `CONCAT`, `TO_TEXT`, `STATS` |
| `AnalyzerTests` (ordering) | A reference resolved downstream of `EVAL s = TO_SEMANTIC_TEXT(x)` carries a bound config, not `null` |
| `VerifierTests` | Temporary semantic `MATCH` error for column and inline forms; `FORK` branches with different configs conflict; mixed-version failure |
| `MatchTests` | `isRuntimeSemantic()` true for both forms, false for mapped `semantic_text` and plain runtime text |
| Existing `TO_TEXT` analyzer tests | Pass unchanged; proves the interface refactor is behaviour-neutral |
| `to_semantic_text.csv-spec` | Identity output and reported type, with the test inference endpoints the csv fixtures already define |

**Acceptance criteria**

1. `./gradlew :x-pack:plugin:esql:test` and the csv `internalClusterTest` pass, with no change to existing expected outputs.
2. Release builds do not resolve `to_semantic_text` (unknown function).
3. In snapshot builds every row of the behaviour table under Scope holds.
4. A semantic `MATCH` fails in verification, never at run time, and never falls back to lexical matching silently.
5. `spotlessApply` clean, no wildcard imports, Javadoc on each new public class explaining why it exists.

**Estimated size**: about 600 lines of main code and 900 of tests. The riskiest part is the `ReferenceAttribute` change, because it touches a core wire format.
