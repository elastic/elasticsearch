/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.single_node;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xpack.esql.AssertWarnings;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.qa.rest.ProfileLogger;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Rule;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Writes {@code TOP_SNIPPETS} chunks to an index with {@code INTO} and reads them back. {@code INTO} reads the columns of the plan
 * under it, and nothing in its expressions names them, so a chunk column that only {@code INTO} writes must still be embedded, and the
 * hidden column that carries the chunks must not be written as a field of its own.
 * <p>
 * Chunk mode and {@code INTO} are snapshot-only, so every test here skips unless the cluster advertises both. {@code INTO} writes
 * through batch indexing, which a test cluster has to turn on.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class TopSnippetsChunksIntoIT extends ESRestTestCase {

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster(
        spec -> spec.plugin("inference-service-test").feature(FeatureFlag.BATCH_INDEXING).setting("indices.batch_indexing", "true")
    );

    @Rule(order = Integer.MIN_VALUE)
    public ProfileLogger profileLogger = new ProfileLogger();

    private static final String ENDPOINT = "test_sparse_inference";
    private static final String SOURCE = "into-source";
    private static final int DOCUMENTS = 3;

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Before
    public void createSource() throws IOException {
        assumeTrue(
            "INTO and TOP_SNIPPETS semantic chunks are not available",
            RestEsqlTestCase.hasCapabilities(
                adminClient(),
                List.of("into_command", "fn_top_snippets_semantic_chunks", EsqlCapabilities.Cap.SEMANTIC_TEXT_FIELD_CAPS.capabilityName())
            )
        );
        Request endpoint = new Request("PUT", "/_inference/sparse_embedding/" + ENDPOINT);
        endpoint.setJsonEntity("""
            {"service": "test_service", "service_settings": {"model": "my_model", "api_key": "abc64"}, "task_settings": {}}
            """);
        try {
            adminClient().performRequest(endpoint);
        } catch (ResponseException e) {
            // the endpoint is left over from an earlier run whose cleanup failed
            assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        }
        createIndex(SOURCE, Settings.EMPTY, """
            "properties": {
              "title": {"type": "keyword"},
              "body": {
                "type": "semantic_text",
                "inference_id": "test_sparse_inference",
                "chunking_settings": {"strategy": "word", "max_chunk_size": 20, "overlap": 1}
              }
            }
            """);
        for (int i = 0; i < DOCUMENTS; i++) {
            Request doc = new Request("PUT", "/" + SOURCE + "/_doc/" + i);
            doc.addParameter("refresh", "true");
            doc.setJsonEntity(Strings.format("""
                {"title": "doc %d", "body": "%s"}
                """, i, "dragons breathe fire over the mountain and the castle ".repeat(6 + i)));
            assertOK(adminClient().performRequest(doc));
        }
    }

    @After
    public void deleteIndicesAndEndpoint() throws IOException {
        adminClient().performRequest(new Request("DELETE", "*"));
        try {
            adminClient().performRequest(new Request("DELETE", "/_inference/" + ENDPOINT));
        } catch (ResponseException e) {
            // 404 means the endpoint was never created, because createSource was skipped
            if (e.getResponse().getStatusLine().getStatusCode() != 404) {
                throw e;
            }
        }
    }

    /**
     * With no {@code KEEP}, {@code INTO} writes the source columns and the chunks. The destination rejects fields it does not map, so
     * a write of the hidden chunk column would fail the query.
     */
    public void testDestinationHoldsTheChunksAndNotTheHiddenColumn() throws IOException {
        assertChunksAreWritten("into-all", "");
    }

    public void testKeptChunksAreWritten() throws IOException {
        assertChunksAreWritten("into-kept", "| KEEP title, chunks");
    }

    private void assertChunksAreWritten(String destination, String keep) throws IOException {
        createIndex(destination, Settings.EMPTY, """
            "dynamic": "strict",
            "properties": {
              "title": {"type": "keyword"},
              "body": {"type": "text"},
              "chunks": {"type": "keyword"}
            }
            """);
        String query = Strings.format("""
            FROM %s
            | EVAL chunks = TOP_SNIPPETS(body, "how do dragons breathe fire", {"type": "semantic", "num_snippets": 3})
            %s
            | INTO %s
            """, SOURCE, keep, destination);
        Map<String, Object> summary = RestEsqlTestCase.runEsqlSync(
            RestEsqlTestCase.requestObjectBuilder().query(query),
            new AssertWarnings.NoWarnings(),
            profileLogger
        );
        // total, created, updated, version_conflicts, failures, failure_details
        assertThat(summary.get("values"), equalTo(List.of(Arrays.asList(DOCUMENTS, DOCUMENTS, 0, 0, 0, null))));

        Request search = new Request("GET", "/" + destination + "/_search");
        search.addParameter("size", "10");
        List<?> hits = (List<?>) ((Map<?, ?>) entityAsMap(adminClient().performRequest(search)).get("hits")).get("hits");
        assertThat(hits, hasSize(DOCUMENTS));
        for (Object hit : hits) {
            Map<?, ?> source = (Map<?, ?>) ((Map<?, ?>) hit).get("_source");
            Set<String> expectedKeys = keep.isEmpty() ? Set.of("title", "body", "chunks") : Set.of("title", "chunks");
            assertThat("exactly the visible columns are written, no hidden one", source.keySet(), equalTo(expectedKeys));
            Object chunks = source.get("chunks");
            assertThat("the chunks are written, not null", chunks, notNullValue());
            assertThat(chunks instanceof List<?> list ? list : List.of(chunks), not(empty()));
        }
    }
}
