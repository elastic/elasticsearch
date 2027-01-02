/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperatorStatus;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.fetch.FetchOperator;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * A vector similarity function after a cut runs in the loader of the vector field on the data nodes, for the rows of the node cut,
 * so only the score crosses the exchange.
 */
public class VectorSimilarityAfterCutIT extends AbstractEsqlIntegTestCase {
    private static final String INDEX = "vector_similarity_after_cut";
    private static final String LOOKUP = "vector_lookup";
    private static final int SHARDS = 4;
    private static final int DOCS = 64;
    private static final float[] QUERY = { 0.5f, 0.2f, 0.9f };
    private static final String QUERY_VECTOR = "[0.5, 0.2, 0.9]";

    /** What a query returned, the vector fields the readers built, and the documents the similarity loaders scored. */
    private record Run(List<List<Object>> rows, Set<String> loaders, long scored, long fetched) {
        boolean loadedVectors() {
            return loaders.stream().anyMatch(key -> key.startsWith("vec:") && key.contains("V_") == false);
        }

        boolean computed(String function) {
            return loaders.stream().anyMatch(key -> key.startsWith("vec:") && key.contains(function));
        }
    }

    @Before
    public void createIndex() throws IOException {
        assumeTrue("the test needs pragmas", canUseQueryPragmas());
        XContentBuilder mapping = XContentFactory.jsonBuilder()
            .startObject()
            .startObject("properties")
            .startObject("unique_sort")
            .field("type", "long")
            .endObject()
            .startObject("vec")
            .field("type", "dense_vector")
            .field("dims", 3)
            .field("index", true)
            .field("similarity", "cosine")
            .endObject()
            .startObject("payload")
            .field("type", "keyword")
            .endObject()
            .endObject()
            .endObject();
        assertAcked(indicesAdmin().prepareCreate(INDEX).setSettings(indexSettings(SHARDS, 0)).setMapping(mapping));
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < DOCS; i++) {
            bulk.add(
                prepareIndex(INDEX).setId(Integer.toString(i))
                    .setSource(Map.of("unique_sort", i, "vec", vector(i), "payload", "payload-" + i))
            );
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        assertAcked(
            indicesAdmin().prepareCreate(LOOKUP)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.mode", "lookup"))
                .setMapping("unique_sort", "type=long", "label", "type=keyword")
        );
        BulkRequestBuilder labels = client().prepareBulk();
        for (int i = 0; i < DOCS; i++) {
            labels.add(prepareIndex(LOOKUP).setId(Integer.toString(i)).setSource(Map.of("unique_sort", i, "label", "label-" + i)));
        }
        labels.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
    }

    private static List<Integer> vector(int doc) {
        return List.of(doc % 7 + 1, doc % 5 + 1, doc % 3 + 1);
    }

    private static double cosine(int doc) {
        List<Integer> v = vector(doc);
        double dot = 0;
        double norm = 0;
        double queryNorm = 0;
        for (int d = 0; d < 3; d++) {
            dot += v.get(d) * QUERY[d];
            norm += v.get(d) * v.get(d);
            queryNorm += QUERY[d] * QUERY[d];
        }
        return dot / Math.sqrt(norm * queryNorm);
    }

    /** The documents {@code first} to {@code last} ranked by their score, best first, ties by the lower id. */
    private static List<Integer> best(int first, int last, int count) {
        List<Integer> docs = new ArrayList<>();
        for (int doc = first; doc <= last; doc++) {
            docs.add(doc);
        }
        docs.sort(Comparator.comparingDouble((Integer doc) -> -cosine(doc)).thenComparingInt(doc -> doc));
        return docs.subList(0, count);
    }

    private static String cut() {
        return "FROM " + INDEX + " | SORT unique_sort DESC | LIMIT 20";
    }

    public void testRescoreTheSurvivorsOfASort() {
        Run run = profiled(
            cut() + " | EVAL s = V_COSINE(vec, " + QUERY_VECTOR + ") | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        List<Integer> expected = best(44, 63, 5);
        assertThat(run.rows().size(), equalTo(5));
        for (int row = 0; row < 5; row++) {
            assertThat(((Number) run.rows().get(row).get(0)).intValue(), equalTo(expected.get(row)));
            assertThat(((Number) run.rows().get(row).get(1)).doubleValue(), closeTo(cosine(expected.get(row)), 1e-5));
        }
        assertOnlyTheScoreIsLoaded(run);
    }

    /** The node reduce driver reads rows of every shard of the node, also when the shards are searched in several batches. */
    public void testRescoreWithTheShardsInSeveralBatches() {
        Run run = profiled(
            cut() + " | EVAL s = V_COSINE(vec, " + QUERY_VECTOR + ") | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s",
            true,
            Settings.builder().put(QueryPragmas.MAX_CONCURRENT_SHARDS_PER_NODE.getKey(), 1).build()
        );
        List<Integer> expected = best(44, 63, 5);
        for (int row = 0; row < 5; row++) {
            assertThat(((Number) run.rows().get(row).get(0)).intValue(), equalTo(expected.get(row)));
        }
        assertOnlyTheScoreIsLoaded(run);
    }

    /** Without the node reduce, the data drivers score the rows of their own cut, and the rows are the same. */
    public void testRescoreWithoutTheNodeReduce() {
        String query = cut() + " | EVAL s = V_COSINE(vec, " + QUERY_VECTOR + ") | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s";
        Run withNodeReduce = profiled(query);
        Run withoutNodeReduce = profiled(query, true, Settings.builder().put(QueryPragmas.NODE_LEVEL_REDUCTION.getKey(), false).build());
        assertThat(withoutNodeReduce.rows(), equalTo(withNodeReduce.rows()));
        assertOnlyTheScoreIsLoaded(withoutNodeReduce);
    }

    /** Another call of the same {@code EVAL} that a loader could compute does not stop the score from being computed by it. */
    public void testScoreBesideAnotherLoaderCall() {
        String query = cut()
            + " | EVAL s = V_COSINE(vec, "
            + QUERY_VECTOR
            + ") + ROUND_TO(unique_sort, 0, 10, 100) | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s";
        Run expected = profiled(query, false);
        assertThat(expected.rows().size(), equalTo(5));
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(expected.rows()));
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testRescoreAfterAPlainLimit() {
        Run run = profiled(
            "FROM "
                + INDEX
                + " | LIMIT 100 | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        assertThat(run.rows().size(), equalTo(5));
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testFilterBetweenTheCutAndTheFunction() {
        Run run = profiled(
            cut()
                + " | WHERE unique_sort > 50 | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | SORT s DESC, unique_sort | LIMIT 3 | KEEP unique_sort, s"
        );
        List<Integer> expected = best(51, 63, 3);
        assertThat(run.rows().size(), equalTo(expected.size()));
        assertOnlyTheScoreIsLoaded(run);
    }

    /** Without a projection the output has the columns of the commands only. */
    public void testOutputIsTheSameWithoutAProjection() {
        try (EsqlQueryResponse response = run(cut() + " | WHERE V_COSINE(vec, " + QUERY_VECTOR + ") > 0.9")) {
            assertThat(response.columns().stream().map(c -> c.name()).toList(), equalTo(List.of("payload", "unique_sort", "vec")));
        }
    }

    /** A call in a CASE arm runs only for the rows that reach it. */
    public void testCallInALazyArmOnlyRunsForTheRowsThatReachIt() {
        Run run = profiled(
            cut()
                + " | EVAL s = CASE(unique_sort >= 0, V_DOT_PRODUCT(vec, [1.0, 2.0, 3.0]), V_DOT_PRODUCT(vec, [1.0, 2.0]))"
                + " | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        assertThat(run.rows().size(), equalTo(5));
        assertFalse("the arms should not be computed by a loader: " + run.loaders(), run.computed("V_DOT_PRODUCT"));
    }

    /** The first argument of a COALESCE is evaluated for every row, so the loader still computes the call. */
    public void testCallInTheFirstArgumentOfACoalesce() {
        Run run = profiled(
            cut()
                + " | EVAL s = COALESCE(V_COSINE(vec, "
                + QUERY_VECTOR
                + "), 0.0) | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        assertThat(run.rows().size(), equalTo(5));
        assertThat(((Number) run.rows().getFirst().get(0)).intValue(), equalTo(best(44, 63, 1).getFirst()));
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testCutAndScoreInsideAForkBranch() {
        Run run = profiled(
            "FROM "
                + INDEX
                + " | FORK (SORT unique_sort DESC | LIMIT 20 | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | KEEP unique_sort, s) (SORT unique_sort | LIMIT 1 | KEEP unique_sort)"
        );
        int scored = 0;
        for (List<Object> row : run.rows()) {
            if (row.get(1) != null) {
                scored++;
                int doc = ((Number) row.get(0)).intValue();
                assertThat(((Number) row.get(1)).doubleValue(), closeTo(cosine(doc), 1e-5));
                assertThat(doc, greaterThan(43));
            }
        }
        assertThat(scored, equalTo(20));
        assertThat(run.rows().size(), equalTo(21));
    }

    public void testGroupedLimitBeforeTheScore() {
        Run run = profiled(
            "FROM "
                + INDEX
                + " | SORT unique_sort DESC | LIMIT 2 BY payload | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | SORT unique_sort DESC | LIMIT 5 | KEEP unique_sort, s"
        );
        assertThat(run.rows().size(), equalTo(5));
        for (List<Object> row : run.rows()) {
            assertThat(((Number) row.get(1)).doubleValue(), closeTo(cosine(((Number) row.get(0)).intValue()), 1e-5));
        }
    }

    /** Without the pragma the plan is the one without the rules: the coordinator receives the vectors and scores them. */
    public void testNothingMovesWithoutThePragma() {
        Run run = profiled(
            cut() + " | EVAL s = V_COSINE(vec, " + QUERY_VECTOR + ") | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s",
            false
        );
        assertThat(((Number) run.rows().getFirst().get(0)).intValue(), equalTo(best(44, 63, 1).getFirst()));
        assertTrue("the vectors should be loaded as values: " + run.loaders(), run.loadedVectors());
        assertFalse("no loader should score: " + run.loaders(), run.computed("V_COSINE"));
    }

    /** An {@code EVAL} that redefines a column a {@code WHERE} before it reads. */
    public void testEvalRedefiningAColumnAFilterReads() {
        Run run = profiled(
            "FROM "
                + INDEX
                + " | LIMIT 100 | EVAL k = unique_sort * 2 | WHERE k > 100 | EVAL k = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | KEEP unique_sort, k"
        );
        // the filter keeps the documents 51 to 63
        assertThat(run.rows().size(), equalTo(13));
        for (List<Object> row : run.rows()) {
            int doc = ((Number) row.get(0)).intValue();
            assertThat(doc, greaterThan(50));
            assertThat(((Number) row.get(1)).doubleValue(), closeTo(cosine(doc), 1e-5));
        }
    }

    public void testDotProductAfterACut() {
        Run run = profiled(
            cut() + " | EVAL s = V_DOT_PRODUCT(vec, [1.0, 2.0, 3.0]) | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        assertThat(run.rows().size(), equalTo(5));
        assertTrue("the dot product should be computed by the loader: " + run.loaders(), run.computed("V_DOT_PRODUCT"));
        assertFalse("a vector was loaded as a value: " + run.loaders(), run.loadedVectors());
    }

    public void testFilterAndEvalHoldingTheSameCall() {
        Run run = profiled(
            cut()
                + " | WHERE V_COSINE(vec, "
                + QUERY_VECTOR
                + ") > 0.5 | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | SORT s DESC, unique_sort | LIMIT 3 | KEEP unique_sort, s"
        );
        assertThat(run.rows().size(), equalTo(3));
        assertThat(((Number) run.rows().getFirst().get(0)).intValue(), equalTo(best(44, 63, 1).getFirst()));
        assertOnlyTheScoreIsLoaded(run);
    }

    /** A literal that a byte vector can't hold keeps its fraction. */
    public void testByteVectorWithAFractionalQuery() throws IOException {
        XContentBuilder mapping = XContentFactory.jsonBuilder()
            .startObject()
            .startObject("properties")
            .startObject("unique_sort")
            .field("type", "long")
            .endObject()
            .startObject("vec")
            .field("type", "dense_vector")
            .field("element_type", "byte")
            .field("dims", 2)
            .field("index", true)
            .field("similarity", "cosine")
            .endObject()
            .endObject()
            .endObject();
        assertAcked(indicesAdmin().prepareCreate("byte_vectors").setSettings(indexSettings(1, 0)).setMapping(mapping));
        prepareIndex("byte_vectors").setId("1")
            .setSource(Map.of("unique_sort", 1, "vec", List.of(1, 2)))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        Run run = profiled("FROM byte_vectors | SORT unique_sort | LIMIT 10 | EVAL s = V_DOT_PRODUCT(vec, [0.5, 0.5]) | KEEP s");
        assertThat(((Number) run.rows().getFirst().get(0)).doubleValue(), closeTo(1.5, 1e-5));
    }

    /** An {@code EVAL} the score reads moves with it. */
    public void testScoreReadingAnotherEval() {
        Run run = profiled(
            cut()
                + " | EVAL k = unique_sort * 2 | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") + k | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        List<Integer> expected = new ArrayList<>();
        for (int doc = 44; doc <= 63; doc++) {
            expected.add(doc);
        }
        expected.sort(Comparator.comparingDouble((Integer doc) -> -(cosine(doc) + doc * 2)).thenComparingInt(doc -> doc));
        for (int row = 0; row < 5; row++) {
            assertThat(((Number) run.rows().get(row).get(0)).intValue(), equalTo(expected.get(row)));
        }
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testFunctionInsideACombinedScore() {
        Run run = profiled(
            cut()
                + " | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") * 0.7 + unique_sort * 0.01 | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        List<Integer> expected = new ArrayList<>();
        for (int doc = 44; doc <= 63; doc++) {
            expected.add(doc);
        }
        expected.sort(Comparator.comparingDouble((Integer doc) -> -(cosine(doc) * 0.7 + doc * 0.01)).thenComparingInt(doc -> doc));
        for (int row = 0; row < 5; row++) {
            assertThat(((Number) run.rows().get(row).get(0)).intValue(), equalTo(expected.get(row)));
        }
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testFunctionInAFilter() {
        Run run = profiled(cut() + " | WHERE V_COSINE(vec, " + QUERY_VECTOR + ") > 0.9 | KEEP unique_sort");
        Set<Integer> expected = new HashSet<>();
        for (int doc = 44; doc <= 63; doc++) {
            if (cosine(doc) > 0.9) {
                expected.add(doc);
            }
        }
        assertThat(expected.isEmpty(), equalTo(false));
        Set<Integer> actual = new HashSet<>();
        run.rows().forEach(row -> actual.add(((Number) row.get(0)).intValue()));
        assertThat(actual, equalTo(expected));
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testAliasNamedLikeAColumnOfTheCut() {
        Run run = profiled(
            cut() + " | EVAL unique_sort = V_COSINE(vec, " + QUERY_VECTOR + ") | SORT unique_sort DESC | LIMIT 5 | KEEP unique_sort"
        );
        assertThat(run.rows().size(), equalTo(5));
        assertThat(((Number) run.rows().getFirst().get(0)).doubleValue(), closeTo(cosine(best(44, 63, 1).getFirst()), 1e-5));
    }

    public void testSeveralFunctionsAndAnotherColumn() {
        Run run = profiled(
            cut()
                + " | EVAL a = V_COSINE(vec, "
                + QUERY_VECTOR
                + "), b = V_DOT_PRODUCT(vec, [0.9, 0.1, 0.3]) | SORT a DESC, unique_sort | LIMIT 5 | KEEP unique_sort, payload, a, b"
        );
        assertThat(run.rows().size(), equalTo(5));
        assertThat(((Number) run.rows().getFirst().get(0)).intValue(), equalTo(best(44, 63, 1).getFirst()));
        assertThat(
            run.loaders()
                .stream()
                .noneMatch(key -> key.startsWith("vec:") && key.contains("V_COSINE") == false && key.contains("V_DOT_PRODUCT") == false),
            equalTo(true)
        );
    }

    /** The data nodes score the rows of their local cut, not every document of the index. */
    public void testScoresTheRowsOfTheNodeCutOnly() {
        Run run = profiled(
            "FROM "
                + INDEX
                + " | SORT unique_sort DESC | LIMIT 10 | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | SORT s DESC, unique_sort | LIMIT 5"
        );
        assertThat(run.scored(), greaterThan(0L));
        assertThat(run.scored(), lessThanOrEqualTo((long) internalCluster().numDataNodes() * 10));
    }

    public void testRescoreWithTheFetchPhase() {
        String query = cut() + " | EVAL s = V_COSINE(vec, " + QUERY_VECTOR + ") | KEEP unique_sort, payload, s";
        Settings fetch = Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), true).build();
        Run run = profiled(query, true, fetch);
        assertThat(run.fetched(), equalTo(20L));
        assertThat(run.rows(), equalTo(profiled(query, false).rows()));
        assertThat(run.scored(), greaterThan(0L));
        assertThat(run.scored(), lessThanOrEqualTo((long) internalCluster().numDataNodes() * 20));
        assertFalse("a vector was loaded as a value: " + run.loaders(), run.loadedVectors());
    }

    private static String scoreAfterFuse(String index) {
        return "FROM "
            + index
            + " METADATA _id, _index, _score | FORK (WHERE unique_sort > 10 | SORT unique_sort DESC | LIMIT 20)"
            + " (WHERE unique_sort < 50 | SORT unique_sort ASC | LIMIT 20) | FUSE"
            + " | SORT _score DESC, unique_sort | LIMIT 10"
            + " | EVAL s = V_COSINE(vec, "
            + QUERY_VECTOR
            + ") | KEEP unique_sort, payload, s";
    }

    /** After a {@code FUSE} the hoist can't reach the nodes, so the fetch computes the score while it loads the documents. */
    public void testFetchComputesTheScoreAfterAFuse() {
        String query = scoreAfterFuse(INDEX);
        Settings fetch = Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), true).build();
        Run run = profiled(query, true, fetch);
        assertThat(run.fetched(), equalTo(10L));
        assertOnlyTheScoreIsLoaded(run);
        assertThat(run.rows(), equalTo(profiled(query, false).rows()));
        assertScores(run);
    }

    /** A filter between the cut and the score only drops rows, so the fetch still computes the score. */
    public void testFetchComputesTheScoreBelowAFilter() {
        String query = scoreAfterFuse(INDEX).replace(" | EVAL s =", " | WHERE unique_sort > 20 | EVAL s =");
        Settings fetch = Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), true).build();
        Run run = profiled(query, true, fetch);
        assertThat(run.fetched(), equalTo(10L));
        assertOnlyTheScoreIsLoaded(run);
        assertThat(run.rows(), equalTo(profiled(query, false).rows()));
        for (List<Object> row : run.rows()) {
            assertThat(((Number) row.get(0)).intValue(), greaterThan(20));
            assertThat(((Number) row.get(2)).doubleValue(), closeTo(cosine(((Number) row.get(0)).intValue()), 1e-5));
        }
    }

    /** A shard whose loader can't compute the score leaves it to an evaluator after the load, with the same rows. */
    public void testFetchEvaluatesTheScoreWhereTheLoaderCannot() throws IOException {
        String unindexed = "vector_unindexed";
        XContentBuilder mapping = XContentFactory.jsonBuilder()
            .startObject()
            .startObject("properties")
            .startObject("unique_sort")
            .field("type", "long")
            .endObject()
            .startObject("vec")
            .field("type", "dense_vector")
            .field("dims", 3)
            .field("index", false)
            .endObject()
            .startObject("payload")
            .field("type", "keyword")
            .endObject()
            .endObject()
            .endObject();
        assertAcked(indicesAdmin().prepareCreate(unindexed).setSettings(indexSettings(SHARDS, 0)).setMapping(mapping));
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < DOCS; i++) {
            bulk.add(
                prepareIndex(unindexed).setId(Integer.toString(i)).setSource(Map.of("unique_sort", i, "vec", vector(i), "payload", "p" + i))
            );
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        String query = scoreAfterFuse(unindexed);
        Settings fetch = Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), true).build();
        Run run = profiled(query, true, fetch);
        assertThat(run.fetched(), equalTo(10L));
        assertFalse("the loader should not compute the score: " + run.loaders(), run.computed("V_COSINE"));
        assertThat(run.rows(), equalTo(profiled(query, false).rows()));
        assertScores(run);
    }

    private static void assertScores(Run run) {
        assertThat(run.rows().size(), equalTo(10));
        for (List<Object> row : run.rows()) {
            int doc = ((Number) row.get(0)).intValue();
            assertThat(((Number) row.get(2)).doubleValue(), closeTo(cosine(doc), 1e-5));
        }
    }

    public void testScoreFeedsAnAggregation() {
        Run run = profiled(cut() + " | EVAL s = V_COSINE(vec, " + QUERY_VECTOR + ") | STATS best = MAX(s), n = COUNT(*)");
        assertThat(((Number) run.rows().getFirst().get(1)).longValue(), equalTo(20L));
        assertThat(((Number) run.rows().getFirst().get(0)).doubleValue(), closeTo(cosine(best(44, 63, 1).getFirst()), 1e-5));
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testScoreBeforeALookupJoin() {
        Run run = profiled(
            cut()
                + " | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | LOOKUP JOIN "
                + LOOKUP
                + " ON unique_sort | KEEP unique_sort, label, s"
        );
        assertThat(run.rows().size(), equalTo(20));
        assertScoresAndLabels(run);
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testScoreAfterALookupJoin() {
        Run run = profiled(
            cut()
                + " | LOOKUP JOIN "
                + LOOKUP
                + " ON unique_sort | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | KEEP unique_sort, label, s"
        );
        assertThat(run.rows().size(), equalTo(20));
        assertScoresAndLabels(run);
    }

    public void testScoreOfAColumnTheLookupJoinReplaces() throws IOException {
        String joined = "vector_joined";
        assertAcked(
            indicesAdmin().prepareCreate(joined)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.mode", "lookup"))
                .setMapping(
                    XContentFactory.jsonBuilder()
                        .startObject()
                        .startObject("properties")
                        .startObject("unique_sort")
                        .field("type", "long")
                        .endObject()
                        .startObject("vec")
                        .field("type", "dense_vector")
                        .field("dims", 3)
                        .field("index", true)
                        .field("similarity", "cosine")
                        .endObject()
                        .endObject()
                        .endObject()
                )
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < DOCS; i++) {
            bulk.add(prepareIndex(joined).setId(Integer.toString(i)).setSource(Map.of("unique_sort", i, "vec", List.of(1, 1, 1))));
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        String query = "FROM "
            + INDEX
            + " | LOOKUP JOIN "
            + joined
            + " ON unique_sort | SORT unique_sort DESC | LIMIT 20 | EVAL s = V_COSINE(vec, "
            + QUERY_VECTOR
            + ") | KEEP s";
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(profiled(query, false).rows()));
    }

    public void testScoreAfterAnMvExpand() {
        Run run = profiled(
            cut() + " | EVAL t = [1, 2] | MV_EXPAND t | EVAL s = V_COSINE(vec, " + QUERY_VECTOR + ") | KEEP unique_sort, t, s"
        );
        assertThat(run.rows().size(), equalTo(40));
        for (List<Object> row : run.rows()) {
            assertThat(((Number) row.get(2)).doubleValue(), closeTo(cosine(((Number) row.get(0)).intValue()), 1e-5));
        }
    }

    public void testScoreAfterAProjection() {
        Run run = profiled(cut() + " | KEEP unique_sort, vec | EVAL s = V_COSINE(vec, " + QUERY_VECTOR + ") | KEEP unique_sort, s");
        assertThat(run.rows().size(), equalTo(20));
        for (List<Object> row : run.rows()) {
            assertThat(((Number) row.get(1)).doubleValue(), closeTo(cosine(((Number) row.get(0)).intValue()), 1e-5));
        }
    }

    private static void assertScoresAndLabels(Run run) {
        for (List<Object> row : run.rows()) {
            int doc = ((Number) row.get(0)).intValue();
            assertThat(row.get(1), equalTo("label-" + doc));
            assertThat(((Number) row.get(2)).doubleValue(), closeTo(cosine(doc), 1e-5));
        }
    }

    /** A function over two fields isn't evaluated by a loader, so it stays on the coordinator. */
    public void testFunctionOverTwoColumnsStillRuns() {
        Run run = profiled(cut() + " | EVAL s = V_COSINE(vec, vec) | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s");
        assertThat(run.rows().size(), equalTo(5));
        assertThat(((Number) run.rows().getFirst().get(1)).doubleValue(), closeTo(1.0, 1e-5));
    }

    /** A {@code WHERE} with a search adds to {@code _score} once it has filtered, so a run that holds one stays where it is. */
    public void testVectorPredicateBesideARuntimeSearch() {
        String query = "FROM "
            + INDEX
            + " METADATA _score | SORT unique_sort DESC | LIMIT 20"
            + " | WHERE match(to_text(concat(payload, \" hello\")), \"hello\") AND V_COSINE(vec, [1, 2, 3]) > 0.1"
            + " | KEEP unique_sort, _score";
        Run expected = profiled(query, false);
        assertThat(expected.rows().size(), equalTo(20));
        assertThat(((Number) expected.rows().getFirst().get(1)).doubleValue(), greaterThan(0.0));
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(expected.rows()));
    }

    public void testSearchAndSimilarityInOneCondition() {
        String query = "FROM "
            + INDEX
            + " METADATA _score | SORT unique_sort DESC | LIMIT 20"
            + " | WHERE match(to_text(concat(payload, \" hello\")), \"hello\") OR V_COSINE(vec, [1, 2, 3]) > 0.9"
            + " | KEEP unique_sort, _score";
        Run expected = profiled(query, false);
        assertThat(expected.rows().size(), equalTo(20));
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(expected.rows()));
    }

    /** A condition on {@code _score} beside a search sees the score the search added. */
    public void testScoreConditionBesideARuntimeSearch() {
        String query = "FROM "
            + INDEX
            + " METADATA _score | SORT unique_sort DESC | LIMIT 20"
            + " | WHERE match(to_text(concat(payload, \" hello\")), \"hello\") AND _score + V_COSINE(vec, [1, 2, 3]) > 1.5"
            + " | KEEP unique_sort, _score";
        Run expected = profiled(query, false);
        assertThat(expected.rows().isEmpty(), equalTo(false));
        assertThat(profiled(query).rows(), equalTo(expected.rows()));
    }

    /** An {@code EVAL} that reads {@code _score} after a search sees the score the search added. */
    public void testRescoreReadsTheScoreAfterARuntimeSearch() {
        String query = "FROM "
            + INDEX
            + " METADATA _score | SORT unique_sort DESC | LIMIT 20"
            + " | WHERE match(to_text(concat(payload, \" hello\")), \"hello\")"
            + " | EVAL s = _score + V_DOT_PRODUCT(vec, [1, 2, 3]) | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s";
        Run expected = profiled(query, false);
        assertThat(expected.rows().size(), equalTo(5));
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(expected.rows()));
    }

    /** A search before the cut is part of the query to the shards, so the rescoring after the cut moves. */
    public void testRescoreAfterAFullTextSearch() {
        String query = "FROM "
            + INDEX
            + " METADATA _score | WHERE "
            + payloadIn(12)
            + " | SORT _score DESC, unique_sort DESC | LIMIT 10"
            + " | EVAL s = V_COSINE(vec, [1, 2, 3]) | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s";
        Run expected = profiled(query, false);
        assertThat(expected.rows().size(), equalTo(5));
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(expected.rows()));
        assertTrue("the similarity loader should have run: " + run.loaders(), run.computed("V_COSINE"));
        assertFalse("a vector was loaded as a value: " + run.loaders(), run.loadedVectors());
    }

    /** A rescoring after a {@code FUSE} returns the same rows as without the pragma. */
    public void testRescoreAfterForkAndFuse() {
        String query = "FROM "
            + INDEX
            + " METADATA _id, _index, _score | FORK (WHERE "
            + payloadIn(12)
            + " | SORT _score DESC, unique_sort | LIMIT 20) (WHERE unique_sort > 40 | SORT unique_sort DESC | LIMIT 20) | FUSE"
            + " | SORT _score DESC, unique_sort | LIMIT 10"
            + " | EVAL s = V_COSINE(vec, [1, 2, 3]) | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s";
        Run expected = profiled(query, false);
        assertThat(expected.rows().size(), equalTo(5));
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(expected.rows()));
    }

    private static String payloadIn(int count) {
        return IntStream.range(0, count).mapToObj(i -> "match(payload, \"payload-" + i + "\")").collect(Collectors.joining(" OR "));
    }

    /** Hamming distance on a float field compares the vectors as bytes, as the evaluator does. */
    public void testHammingOnAFloatField() {
        String query = cut() + " | EVAL s = V_HAMMING(vec, [1, 2, 3]) | SORT s, unique_sort | LIMIT 5 | KEEP unique_sort, s";
        Run expected = profiled(query, false);
        assertThat(expected.rows().size(), equalTo(5));
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(expected.rows()));
        assertTrue("the hamming distance should be computed by the loader: " + run.loaders(), run.computed("V_HAMMING"));
        assertFalse("a vector was loaded as a value: " + run.loaders(), run.loadedVectors());
    }

    /** One field can be a byte vector in an index and a float vector in another, on the same node. */
    public void testDotProductAcrossByteAndFloatIndices() throws IOException {
        createMixedIndices();
        String query = "FROM mixed_* | SORT unique_sort DESC | LIMIT 20 | EVAL s = V_DOT_PRODUCT(vec, [1, 2, 3]) | KEEP unique_sort, s";
        Run expected = profiled(query, false);
        assertThat(expected.rows().size(), equalTo(2));
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(expected.rows()));
        assertTrue("both fields hold the query vector, the loader should compute it: " + run.loaders(), run.computed("V_DOT_PRODUCT"));
    }

    /** A query vector with a fraction gives the same scores on a byte field as on a float field. */
    public void testFractionalQueryAcrossByteAndFloatIndices() throws IOException {
        createMixedIndices();
        String query = "FROM mixed_* | SORT unique_sort DESC | LIMIT 20 | EVAL s = V_DOT_PRODUCT(vec, [0.5, 1, 2]) | KEEP unique_sort, s";
        Run expected = profiled(query, false);
        assertThat(expected.rows().size(), equalTo(2));
        Run run = profiled(query);
        assertThat(run.rows(), equalTo(expected.rows()));
    }

    private void createMixedIndices() throws IOException {
        String node = internalCluster().getRandomDataNodeName();
        for (String type : List.of("byte", "float")) {
            String name = "mixed_" + type;
            XContentBuilder mapping = XContentFactory.jsonBuilder()
                .startObject()
                .startObject("properties")
                .startObject("unique_sort")
                .field("type", "long")
                .endObject()
                .startObject("vec")
                .field("type", "dense_vector")
                .field("dims", 3)
                .field("element_type", type)
                .field("index", true)
                .field("similarity", "cosine")
                .endObject()
                .endObject()
                .endObject();
            assertAcked(
                indicesAdmin().prepareCreate(name)
                    .setSettings(indexSettings(1, 0).put("index.routing.allocation.require._name", node))
                    .setMapping(mapping)
            );
            prepareIndex(name).setId("1")
                .setSource(Map.of("unique_sort", type.equals("byte") ? 1 : 2, "vec", List.of(1, 2, 3)))
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get();
        }
    }

    private static void assertOnlyTheScoreIsLoaded(Run run) {
        assertTrue("the similarity loader should have run: " + run.loaders(), run.computed("V_COSINE"));
        assertFalse("a vector was loaded as a value: " + run.loaders(), run.loadedVectors());
        // the loader reads a page of documents at a time, not one document at a time
        assertTrue(
            "the similarity should be computed a column at a time: " + run.loaders(),
            run.loaders().stream().anyMatch(key -> key.contains("V_COSINE") && key.contains("column_at_a_time"))
        );
    }

    private Run profiled(String query) {
        return profiled(query, true);
    }

    private Run profiled(String query, boolean evaluateOnDataNodes) {
        return profiled(query, evaluateOnDataNodes, Settings.EMPTY);
    }

    private Run profiled(String query, boolean evaluateOnDataNodes, Settings more) {
        Settings pragmas = Settings.builder()
            .put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1)
            .put(QueryPragmas.DATA_PARTITIONING.getKey(), "shard")
            .put(QueryPragmas.EVALUATE_ON_DATA_NODES.getKey(), evaluateOnDataNodes)
            .put(more)
            .build();
        EsqlQueryRequest request = syncEsqlQueryRequest(query).acceptedPragmaRisks(true).pragmas(new QueryPragmas(pragmas)).profile(true);
        try (EsqlQueryResponse response = client().execute(EsqlQueryAction.INSTANCE, request).actionGet(1, TimeUnit.MINUTES)) {
            Set<String> loaders = new HashSet<>();
            long scored = 0;
            long fetched = 0;
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    if (operator.status() instanceof FetchOperator.Status status) {
                        fetched += status.documents();
                    }
                    if (operator.status() instanceof ValuesSourceReaderOperatorStatus status) {
                        loaders.addAll(status.readersBuilt().keySet());
                        if (status.readersBuilt().isEmpty() == false
                            && status.readersBuilt().keySet().stream().allMatch(key -> key.contains("V_COSINE"))) {
                            scored += status.valuesLoaded();
                        }
                    }
                }
            }
            return new Run(EsqlTestUtils.getValuesList(response), loaders, scored, fetched);
        }
    }
}
