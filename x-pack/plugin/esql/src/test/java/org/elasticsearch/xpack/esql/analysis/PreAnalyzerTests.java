/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.inference.InferenceFunction;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class PreAnalyzerTests extends ESTestCase {

    public void testCollectInferenceIds() {
        PreAnalyzer preAnalyzer = new PreAnalyzer();

        // Rerank inference plan
        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books METADATA _score | RERANK \"italian food recipe\" ON title WITH { \"inference_id\": \"rerank-inference-id\" }",
            List.of("rerank-inference-id")
        );

        // Completion inference plan
        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books METADATA _score | COMPLETION \"italian food recipe\" WITH { \"inference_id\": \"completion-inference-id\" }",
            List.of("completion-inference-id")
        );

        // Text embedding function
        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books METADATA _score | EVAL embedding = TEXT_EMBEDDING(\"description\", \"text-embedding-inference-id\")",
            List.of("text-embedding-inference-id")
        );

        // Embedding function
        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books METADATA _score | EVAL embedding = EMBEDDING(\"description\", \"embedding-inference-id\")",
            List.of("embedding-inference-id")
        );

        // Nested inference functions
        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books METADATA _score | EVAL embedding = TEXT_EMBEDDING(TEXT_EMBEDDING(\"nested\", \"nested-id\"), \"outer-id\")",
            List.of("nested-id", "outer-id")
        );

        // Inference function wrapping a regular (non-inference) function: the cheap short-circuit must
        // skip CONCAT but still collect the inference function's id.
        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books METADATA _score | EVAL embedding = TEXT_EMBEDDING(CONCAT(\"a\", \"b\"), \"text-embedding-inference-id\")",
            List.of("text-embedding-inference-id")
        );

        // Multiple inference plans
        assertCollectInferenceIds(preAnalyzer, """
            FROM books METADATA _score
            | RERANK "italian food recipe" ON title WITH { "inference_id": "rerank-inference-id" }
            | COMPLETION "italian food recipe" WITH { "inference_id": "completion-inference-id" }
            """, List.of("rerank-inference-id", "completion-inference-id"));

        // No inference operations
        assertCollectInferenceIds(preAnalyzer, "FROM books | WHERE title:\"test\"", List.of());

        // No inference operations, but several regular functions are present: the cheap short-circuit must
        // skip every one of them without collecting any inference id.
        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books | EVAL x = LENGTH(CONCAT(TO_LOWER(title), \"!\")) | WHERE x > ABS(-1)",
            List.of()
        );
    }

    /**
     * A {@code DENSE_VECTOR} that names no endpoint contributes every candidate it may settle on, so that the single inference
     * resolution pass validates all of them and analysis can then choose one.
     */
    public void testCollectInferenceIdsForDenseVectorFallback() {
        assumeTrue("DENSE_VECTOR requires corresponding capability", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND.isEnabled());
        PreAnalyzer preAnalyzer = new PreAnalyzer();

        assertCollectInferenceIds(preAnalyzer, "FROM books | DENSE_VECTOR title", DenseVector.DEFAULT_INFERENCE_ID_CANDIDATES);
        assertCollectInferenceIds(preAnalyzer, "FROM books | DENSE_VECTOR title WITH { }", DenseVector.DEFAULT_INFERENCE_ID_CANDIDATES);

        // Chained clauses each contribute the candidates; resolution de-duplicates them.
        List<String> candidatesTwice = new ArrayList<>(DenseVector.DEFAULT_INFERENCE_ID_CANDIDATES);
        candidatesTwice.addAll(DenseVector.DEFAULT_INFERENCE_ID_CANDIDATES);
        assertCollectInferenceIds(preAnalyzer, "FROM books | DENSE_VECTOR title | DENSE_VECTOR author", candidatesTwice);
    }

    /**
     * An endpoint the query named is resolved on its own. This holds even when the query names
     * {@link DenseVector#DEFAULT_INFERENCE_ID}, which is also the last candidate: the choice must not be widened into the
     * candidate list, or a user pinned to that endpoint could be moved off it.
     */
    public void testCollectInferenceIdsForDenseVectorExplicitEndpoint() {
        assumeTrue("DENSE_VECTOR requires corresponding capability", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND.isEnabled());
        PreAnalyzer preAnalyzer = new PreAnalyzer();

        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books | DENSE_VECTOR title WITH { \"inference_id\": \"dense-vector-inference-id\" }",
            List.of("dense-vector-inference-id")
        );

        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books | DENSE_VECTOR title WITH { \"inference_id\": \"" + DenseVector.DEFAULT_INFERENCE_ID + "\" }",
            List.of(DenseVector.DEFAULT_INFERENCE_ID)
        );
    }

    /**
     * The candidates are text embedding endpoints, so an {@code image} input resolves only the endpoint it names. Such a query
     * has to name one, so no fallback reaches pre-analysis - the parser rejects it first.
     */
    public void testCollectInferenceIdsForDenseVectorImageInput() {
        assumeTrue("DENSE_VECTOR requires corresponding capability", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND.isEnabled());
        PreAnalyzer preAnalyzer = new PreAnalyzer();

        assertCollectInferenceIds(
            preAnalyzer,
            "FROM books | DENSE_VECTOR title WITH { \"type\": \"image\", \"inference_id\": \"embedding-inference-id\" }",
            List.of("embedding-inference-id")
        );
    }

    /**
     * Guards that a newly registered {@link InferenceFunction} is also added to
     * {@link PreAnalyzer#INFERENCE_FUNCTION_DEFINITIONS} for inference id collection.
     */
    public void testRegisteredInferenceFunctionsIncludedInPreAnalyzer() {
        Set<String> registeredInferenceFunctions = TEST_FUNCTION_REGISTRY.listFunctions()
            .stream()
            .filter(def -> InferenceFunction.class.isAssignableFrom(def.clazz()))
            .map(FunctionDefinition::name)
            .collect(Collectors.toCollection(TreeSet::new));

        Set<String> preAnalysisInferenceFunctions = PreAnalyzer.INFERENCE_FUNCTION_DEFINITIONS.stream()
            .map(FunctionDefinition::name)
            .collect(Collectors.toCollection(TreeSet::new));

        assertEquals(
            "registered inference functions must match PreAnalyzer.INFERENCE_FUNCTION_DEFINITIONS",
            registeredInferenceFunctions,
            preAnalysisInferenceFunctions
        );
    }

    /**
     * PromQL groups every series by all of its labels, so the field-caps request must resolve every dimension the index
     * has, not just the ones the query names. This is the only shape that sets the flag.
     */
    public void testPromqlRequiresAllDimensionFields() {
        assertRequiresAllDimensionFields("PROMQL index=k8s step=1m (avg(network.bytes_in))", true);
    }

    /**
     * {@code WITHOUT} reads the surviving dimensions off the shard through the {@code _timeseries} packed-dimension loader,
     * keyed by the excluded dimension names. It never enumerates the dimensions at plan time, so it does not need field-caps
     * to resolve every dimension.
     */
    public void testTsWithoutGroupingDoesNotRequireAllDimensionFields() {
        assertRequiresAllDimensionFields("TS k8s | STATS total_cost = sum(network.cost) BY WITHOUT(pod)", false);
    }

    /**
     * A plain over-time aggregation names the fields it needs (the metric and any explicit grouping dimension), so it does
     * not force resolving dimensions the query never mentions.
     */
    public void testBareTsOverTimeAggregateDoesNotRequireAllDimensionFields() {
        assertRequiresAllDimensionFields("TS k8s | STATS max(rate(network.total_bytes_in)) BY cluster", false);
    }

    public void testFromDoesNotRequireAllDimensionFields() {
        assertRequiresAllDimensionFields("FROM k8s | STATS count(*) BY cluster", false);
    }

    /** Only a HIGHLIGHT that analyzes with the mapping analyzers reads which indices use which one. */
    public void testNeedsAnalyzerGroupsOnlyForHighlightWithoutAnalyzer() {
        assertNeedsAnalyzerGroups("FROM books | HIGHLIGHT \"ring\" ON title", true);
        assertNeedsAnalyzerGroups("FROM books | WHERE MATCH(title, \"ring\") | HIGHLIGHT", true);
        assertNeedsAnalyzerGroups("FROM books | HIGHLIGHT \"ring\" ON title WITH {\"analyzer\": \"keyword\"}", false);
        assertNeedsAnalyzerGroups("FROM books | WHERE MATCH(title, \"ring\")", false);
    }

    /** Where the {@code type} option exists, TOP_SNIPPETS needs the field semantics to tell semantic_text from text. */
    public void testTopSnippetsNeedsFieldSemanticsWhereTheTypeOptionExists() {
        assumeSemanticChunksCapability();
        assertNeedsFieldSemantics("FROM books | EVAL s = TOP_SNIPPETS(title, \"ring\")", true);
        assertNeedsFieldSemantics("FROM books | EVAL s = top_snippets(title, \"ring\", {\"num_snippets\": 2})", true);
        assertNeedsFieldSemantics("FROM books | WHERE LENGTH(TOP_SNIPPETS(title, \"ring\")) > 0", true);
        assertNeedsFieldSemantics("FROM books | WHERE title:\"ring\" | EVAL x = LENGTH(title)", false);
    }

    /** Release builds have no use for the field semantics of a TOP_SNIPPETS query, so they must not pay for them. */
    public void testTopSnippetsDoesNotNeedFieldSemanticsWithoutTheTypeOption() {
        assumeFalse("the type option is advertised on this build", semanticChunksCapabilityAdvertised());
        assertNeedsFieldSemantics("FROM books | EVAL s = TOP_SNIPPETS(title, \"ring\")", false);
        assertNeedsFieldSemantics("FROM books | EVAL s = top_snippets(title, \"ring\", {\"num_snippets\": 2})", false);
        assertNeedsFieldSemantics("FROM books | WHERE LENGTH(TOP_SNIPPETS(title, \"ring\")) > 0", false);
    }

    /** One index pattern cannot be resolved as both a standard and a time-series index, whichever source comes first. */
    /** The plans of these can run in several executions, which then read one snapshot. It opens on the names security grants. */
    public void testNeedsGrantedNamesForAQueryThatMayReadASnapshot() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        assertNeedsGrantedNames("FROM books | INLINE STATS c = COUNT(*) BY author", true);
        assertNeedsGrantedNames("FROM books | WHERE author IN (FROM authors | KEEP author)", true);
        assertNeedsGrantedNames("FROM books | WHERE author NOT IN (FROM authors | KEEP author)", true);
        assertNeedsGrantedNames("FROM books | EVAL known = author IN (FROM authors | KEEP author)", true);
        assertNeedsGrantedNames("FROM books | FORK (WHERE year > 1900) (WHERE year < 1800)", true);
        assertNeedsGrantedNames("FROM (FROM books | INLINE STATS c = COUNT(*)), (FROM authors)", true);
        assertNeedsGrantedNames("PROMQL index=k8s step=1h (sum(network.cost) / sum(network.bytes_in))", true);
    }

    /** Resolving the names costs a lookup for each index the query reads, so a query that runs once doesn't ask for them. */
    public void testNeedsNoGrantedNamesForAQueryThatRunsOnce() {
        assertNeedsGrantedNames("FROM books", false);
        assertNeedsGrantedNames("FROM books | WHERE year > 1900 | SORT year | LIMIT 10 | KEEP title", false);
        assertNeedsGrantedNames("FROM books | STATS c = COUNT(*) BY author", false);
        assertNeedsGrantedNames("FROM books | LOOKUP JOIN authors ON author", false);
        assertNeedsGrantedNames("FROM (FROM books), (FROM authors)", false);
        assertNeedsGrantedNames("TS k8s | STATS m = MAX(MAX_OVER_TIME(network.cost)) BY cluster", false);
    }

    public void testSameIndexPatternWithDifferentIndexModesFails() {
        expectThrows(
            IllegalStateException.class,
            containsString("index pattern 'p' found with different index mode"),
            () -> new PreAnalyzer().preAnalyze(TEST_PARSER.parseQuery(randomFrom("FROM (FROM p), (TS p)", "FROM (TS p), (FROM p)")))
        );
    }

    private static void assertNeedsGrantedNames(String query, boolean expected) {
        // the session resolves the subqueries of IN before the pre-analysis
        var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery(query));
        assertThat(query, new PreAnalyzer().preAnalyze(plan).needsGrantedNames(), equalTo(expected));
    }

    private static boolean semanticChunksCapabilityAdvertised() {
        return EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_top_snippets_semantic_chunks");
    }

    private static void assumeSemanticChunksCapability() {
        assumeTrue("requires capability fn_top_snippets_semantic_chunks", semanticChunksCapabilityAdvertised());
    }

    private static void assertNeedsFieldSemantics(String query, boolean expected) {
        assertThat(new PreAnalyzer().preAnalyze(TEST_PARSER.parseQuery(query)).needsFieldSemantics(), equalTo(expected));
    }

    private static void assertNeedsAnalyzerGroups(String query, boolean expected) {
        assertThat(new PreAnalyzer().preAnalyze(TEST_PARSER.parseQuery(query)).needsAnalyzerGroups(), equalTo(expected));
    }

    private static void assertRequiresAllDimensionFields(String query, boolean expected) {
        PreAnalyzer.PreAnalysis preAnalysis = new PreAnalyzer().preAnalyze(TEST_PARSER.parseQuery(query));
        assertThat(preAnalysis.requiresAllDimensionFields(), equalTo(expected));
    }

    private void assertCollectInferenceIds(PreAnalyzer preAnalyzer, String query, List<String> expectedInferenceIds) {
        List<String> inferenceIds = preAnalyzer.preAnalyze(TEST_PARSER.parseQuery(query)).inferenceIds();
        assertThat(inferenceIds, containsInAnyOrder(expectedInferenceIds.toArray(new String[0])));
    }
}
