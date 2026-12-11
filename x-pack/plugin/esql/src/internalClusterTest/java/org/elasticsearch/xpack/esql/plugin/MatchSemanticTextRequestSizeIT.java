/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.inference.action.PutInferenceModelAction;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.inference.FakeMlPlugin;
import org.junit.After;
import org.junit.Before;

import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Tests that a {@code MATCH} on a {@code semantic_text} field with dense embeddings matches as many documents as the
 * query's {@code LIMIT} asks for. The field runs a kNN search, which matches its {@code k} nearest documents and takes
 * {@code k} from the request size of the shard's search context, 10 by default. The data node sets that request size from
 * the plan it runs: see {@link org.elasticsearch.xpack.esql.planner.PlannerUtils#requestSizeForDataNodeRequest}.
 * <p>
 * The index has a single shard that holds more documents than any limit used here, so the number of rows a query returns
 * is the {@code k} the search ran with. The embeddings of the test service carry no meaning, which is fine: the tests
 * count the documents the search matched and do not look at which ones they are.
 */
public class MatchSemanticTextRequestSizeIT extends InferenceCommandIntegTestCase {

    private static final String INDEX = "semantic-docs";
    private static final String INFERENCE_ID = "test-dense-request-size";
    private static final int DOCS = 40;
    /**
     * The {@code k} of a kNN search that is not told how many documents the request asks for.
     */
    private static final int DEFAULT_K = 10;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        // FakeMlPlugin registers the InferenceResults named writeables that the query carries to the data nodes in the plan.
        // Production gets them from the ML plugin, which this cluster does not load.
        return CollectionUtils.appendToCopy(super.nodePlugins(), FakeMlPlugin.class);
    }

    @Before
    public void setupIndex() {
        String config = """
            {
              "service": "text_embedding_test_service",
              "service_settings": {
                "model_id": "test-dense",
                "api_key": "test-key",
                "dimensions": 3,
                "similarity": "cosine",
                "element_type": "float"
              }
            }
            """;
        client().execute(
            PutInferenceModelAction.INSTANCE,
            new PutInferenceModelAction.Request(
                TaskType.TEXT_EMBEDDING,
                INFERENCE_ID,
                new BytesArray(config),
                XContentType.JSON,
                TEST_REQUEST_TIMEOUT
            )
        ).actionGet(TEST_REQUEST_TIMEOUT);

        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(INDEX)
                // A single shard, so that the rows a query returns are the documents one kNN search matched
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
                .setMapping("id", "type=integer", "body", "type=semantic_text,inference_id=" + INFERENCE_ID)
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < DOCS; i++) {
            bulk.add(new IndexRequest(INDEX).id(String.valueOf(i)).source("id", i, "body", "document number " + i));
        }
        BulkResponse response = bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        ensureGreen(INDEX);
    }

    @After
    public void cleanup() {
        // The endpoint can only be deleted once no index uses it
        assertAcked(client().admin().indices().prepareDelete(INDEX));
        deleteTestInferenceEndpoint(INFERENCE_ID, TaskType.TEXT_EMBEDDING);
    }

    public void testLimit() {
        for (int limit : List.of(15, 25, DOCS)) {
            assertThat(rowCount("FROM " + INDEX + " | WHERE MATCH(body, \"document\") | LIMIT " + limit + " | KEEP id"), equalTo(limit));
        }
    }

    /**
     * The search never runs with a {@code k} below its default, so a small limit is filled too.
     */
    public void testLimitBelowDefault() {
        assertThat(rowCount("FROM " + INDEX + " | WHERE MATCH(body, \"document\") | LIMIT 5 | KEEP id"), equalTo(5));
    }

    /**
     * A query without a {@code LIMIT} gets the default one, which is far more than the documents of the index.
     */
    public void testDefaultLimit() {
        assertThat(rowCount("FROM " + INDEX + " | WHERE MATCH(body, \"document\") | KEEP id"), equalTo(DOCS));
    }

    public void testLimitWithMatchOperator() {
        assertThat(rowCount("FROM " + INDEX + " | WHERE body : \"document\" | LIMIT 25 | KEEP id"), equalTo(25));
    }

    public void testTopNOnScore() {
        String query = "FROM " + INDEX + " METADATA _score | WHERE MATCH(body, \"document\") | SORT _score DESC | LIMIT 25 | KEEP _score";
        try (EsqlQueryResponse response = run(query)) {
            List<List<Object>> values = getValuesList(response);
            assertThat(values, hasSize(25));
            for (int i = 1; i < values.size(); i++) {
                assertThat((Double) values.get(i).get(0), lessThanOrEqualTo((Double) values.get(i - 1).get(0)));
            }
        }
    }

    public void testTopNOnField() {
        assertThat(rowCount("FROM " + INDEX + " | WHERE MATCH(body, \"document\") | SORT id | LIMIT 25 | KEEP id"), equalTo(25));
    }

    /**
     * Each subquery is sent to the data node in a request of its own, so each search runs with the limit of its subquery.
     */
    public void testSubqueriesWithDifferentLimits() {
        assumeTrue("Requires subquery in FROM command support", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        String query = "FROM (FROM "
            + INDEX
            + " | WHERE MATCH(body, \"document\") | LIMIT 15 | EVAL branch = \"limit 15\" | KEEP id, branch), (FROM "
            + INDEX
            + " | WHERE MATCH(body, \"document\") | SORT id | LIMIT 25 | EVAL branch = \"top 25\" | KEEP id, branch)"
            + " | STATS c = COUNT(*) BY branch | SORT branch";
        try (EsqlQueryResponse response = run(query)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(15L, "limit 15"), List.of(25L, "top 25"))));
        }
    }

    /**
     * Like subqueries, each branch of a {@code FORK} is sent to the data node in a request of its own.
     */
    public void testForkBranchesWithDifferentLimits() {
        String query = "FROM "
            + INDEX
            + " | FORK (WHERE MATCH(body, \"document\") | LIMIT 15) (WHERE MATCH(body, \"document\") | SORT id | LIMIT 25)"
            + " | STATS c = COUNT(*) BY _fork | SORT _fork";
        try (EsqlQueryResponse response = run(query)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(15L, "fork1"), List.of(25L, "fork2"))));
        }
    }

    /**
     * An aggregation has no limit to ask the shard for, so the search runs with its default {@code k} and the aggregation
     * only sees that many documents. This pins the behaviour down rather than endorses it: a query that counts the matches
     * of a semantic search has to be given the number of matches some other way.
     */
    public void testAggregationWithoutLimit() {
        try (EsqlQueryResponse response = run("FROM " + INDEX + " | WHERE MATCH(body, \"document\") | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) DEFAULT_K))));
        }
    }

    /**
     * A limit above an aggregation bounds its groups, not the documents it reads, so it does not reach the search either.
     */
    public void testLimitAboveAggregation() {
        String query = "FROM " + INDEX + " | WHERE MATCH(body, \"document\") | STATS c = COUNT(*) BY id | LIMIT 25";
        assertThat(rowCount(query), equalTo(DEFAULT_K));
    }

    public void testAggregationAboveLimit() {
        try (EsqlQueryResponse response = run("FROM " + INDEX + " | WHERE MATCH(body, \"document\") | LIMIT 25 | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(25L))));
        }
    }

    private int rowCount(String query) {
        try (EsqlQueryResponse response = run(query)) {
            return getValuesList(response).size();
        }
    }
}
