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
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;

/**
 * A remote cluster computes the score where its vectors are, so no vector crosses to the coordinating cluster.
 */
public class CrossClusterVectorSimilarityIT extends AbstractCrossClusterTestCase {
    private static final String LOCAL = "vectors_local";
    private static final String REMOTE = "vectors_remote";
    private static final int DOCS_PER_CLUSTER = 32;
    private static final float[] QUERY = { 0.5f, 0.2f, 0.9f };
    private static final String QUERY_VECTOR = "[0.5, 0.2, 0.9]";

    private record Run(List<List<Object>> rows, Map<String, Set<String>> loadersByCluster) {
        boolean loadedVectors() {
            return loadersByCluster.values()
                .stream()
                .flatMap(Set::stream)
                .anyMatch(key -> key.startsWith("vec:") && key.contains("V_COSINE") == false);
        }
    }

    private void populate() throws IOException {
        populateVectors(LOCAL_CLUSTER, LOCAL, 0, randomIntBetween(1, 4));
        populateVectors(REMOTE_CLUSTER_1, REMOTE, DOCS_PER_CLUSTER, randomIntBetween(1, 4));
    }

    private void populateVectors(String cluster, String index, int firstId, int shards) throws IOException {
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
            .endObject()
            .endObject();
        assertAcked(client(cluster).admin().indices().prepareCreate(index).setSettings(indexSettings(shards, 0)).setMapping(mapping));
        BulkRequestBuilder bulk = client(cluster).prepareBulk();
        for (int id = firstId; id < firstId + DOCS_PER_CLUSTER; id++) {
            bulk.add(
                client(cluster).prepareIndex(index).setId(Integer.toString(id)).setSource(Map.of("unique_sort", id, "vec", vector(id)))
            );
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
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

    private static List<Integer> best(int first, int last, int count) {
        List<Integer> docs = new ArrayList<>();
        for (int doc = first; doc <= last; doc++) {
            docs.add(doc);
        }
        docs.sort(Comparator.comparingDouble((Integer doc) -> -cosine(doc)).thenComparingInt(doc -> doc));
        return docs.subList(0, count);
    }

    private Run profiled(String query) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.acceptedPragmaRisks(true);
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.EVALUATE_ON_DATA_NODES.getKey(), true).build()));
        request.profile(true);
        request.columnar(false);
        try (EsqlQueryResponse response = runQuery(request)) {
            Map<String, Set<String>> loaders = new HashMap<>();
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    if (operator.status() instanceof ValuesSourceReaderOperatorStatus status) {
                        loaders.computeIfAbsent(driver.clusterName(), c -> new HashSet<>()).addAll(status.readersBuilt().keySet());
                    }
                }
            }
            return new Run(EsqlTestUtils.getValuesList(response), loaders);
        }
    }

    private static void assertOnlyTheScoreIsLoaded(Run run) {
        assertFalse("a vector was loaded as a value: " + run.loadersByCluster(), run.loadedVectors());
        for (Set<String> loaders : run.loadersByCluster().values()) {
            assertTrue(loaders.stream().anyMatch(key -> key.startsWith("vec:") && key.contains("V_COSINE")));
        }
    }

    /** The cut keeps documents of both clusters, and each cluster scores the rows of its own local cut. */
    public void testRescoreRowsOfBothClusters() throws IOException {
        populate();
        Run run = profiled(
            "FROM "
                + LOCAL
                + ","
                + REMOTE_CLUSTER_1
                + ":"
                + REMOTE
                + " | SORT unique_sort DESC | LIMIT 40 | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        List<Integer> expected = best(24, 63, 5);
        assertThat(run.rows().size(), equalTo(5));
        for (int row = 0; row < 5; row++) {
            assertThat(((Number) run.rows().get(row).get(0)).intValue(), equalTo(expected.get(row)));
            assertThat(((Number) run.rows().get(row).get(1)).doubleValue(), closeTo(cosine(expected.get(row)), 1e-5));
        }
        // the survivors come from both clusters, and both of them computed the score where the vectors are
        assertThat(run.loadersByCluster().keySet(), hasItem(REMOTE_CLUSTER_1));
        assertThat(run.loadersByCluster().keySet().size(), equalTo(2));
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testRescoreRowsOfTheRemoteClusterOnly() throws IOException {
        populate();
        Run run = profiled(
            "FROM "
                + REMOTE_CLUSTER_1
                + ":"
                + REMOTE
                + " | SORT unique_sort DESC | LIMIT 20 | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        List<Integer> expected = best(44, 63, 5);
        assertThat(run.rows().size(), equalTo(5));
        for (int row = 0; row < 5; row++) {
            assertThat(((Number) run.rows().get(row).get(0)).intValue(), equalTo(expected.get(row)));
        }
        assertThat(run.loadersByCluster().keySet(), hasItem(REMOTE_CLUSTER_1));
        assertOnlyTheScoreIsLoaded(run);
    }

    public void testRescoreAfterAPlainLimitAndAFilter() throws IOException {
        populate();
        Run run = profiled(
            "FROM "
                + LOCAL
                + ","
                + REMOTE_CLUSTER_1
                + ":"
                + REMOTE
                + " | SORT unique_sort DESC | LIMIT 30 | WHERE unique_sort > 40 | EVAL s = V_COSINE(vec, "
                + QUERY_VECTOR
                + ") * 0.7 + unique_sort * 0.01 | SORT s DESC, unique_sort | LIMIT 5 | KEEP unique_sort, s"
        );
        List<Integer> expected = new ArrayList<>();
        for (int doc = 41; doc <= 63; doc++) {
            expected.add(doc);
        }
        expected.sort(Comparator.comparingDouble((Integer doc) -> -(cosine(doc) * 0.7 + doc * 0.01)).thenComparingInt(doc -> doc));
        assertThat(run.rows().size(), equalTo(5));
        for (int row = 0; row < 5; row++) {
            assertThat(((Number) run.rows().get(row).get(0)).intValue(), equalTo(expected.get(row)));
        }
        assertOnlyTheScoreIsLoaded(run);
    }
}
