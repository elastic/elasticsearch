/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.ccq;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpHost;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xpack.esql.AssertWarnings;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

/**
 * A coordinator that knows {@code include_empty_buckets} must send the query to a remote that predates it without failing the
 * remote's plan fragment. Before the fix the remote was skipped and every bucket came back with a zero count.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class BucketIncludeEmptyBucketsBwcIT extends ESRestTestCase {

    static ElasticsearchCluster remoteCluster = Clusters.remoteCluster();
    static ElasticsearchCluster localCluster = Clusters.localCluster(remoteCluster);

    @ClassRule
    public static TestRule clusterRule = RuleChain.outerRule(remoteCluster).around(localCluster);

    private static final String REMOTE_INDEX = "bucket-include-empty-bwc-remote";

    private static final String MAPPING = """
         "properties": {
           "@timestamp": { "type": "date" }
         }
        """;

    @Override
    protected String getTestRestCluster() {
        return localCluster.getHttpAddresses();
    }

    @Before
    public void assumeCoordinatorSupportsIncludeEmptyBuckets() throws IOException {
        assumeTrue(
            "the coordinating cluster must support include_empty_buckets to run the query",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.BUCKET_INCLUDE_EMPTY_BUCKETS.capabilityName()))
        );
    }

    @Before
    public void setUpRemoteIndex() throws IOException {
        // Two documents in minute 10:00, none in 10:01, three in 10:02, none in 10:03.
        try (RestClient remoteClient = remoteClusterClient()) {
            createIndex(remoteClient, REMOTE_INDEX, Settings.EMPTY, MAPPING, null);
            indexDoc(remoteClient, REMOTE_INDEX, "1", "{\"@timestamp\":\"2026-01-01T10:00:10Z\"}");
            indexDoc(remoteClient, REMOTE_INDEX, "2", "{\"@timestamp\":\"2026-01-01T10:00:40Z\"}");
            indexDoc(remoteClient, REMOTE_INDEX, "3", "{\"@timestamp\":\"2026-01-01T10:02:05Z\"}");
            indexDoc(remoteClient, REMOTE_INDEX, "4", "{\"@timestamp\":\"2026-01-01T10:02:30Z\"}");
            indexDoc(remoteClient, REMOTE_INDEX, "5", "{\"@timestamp\":\"2026-01-01T10:02:55Z\"}");
            refresh(remoteClient, REMOTE_INDEX);
        }
    }

    @After
    public void wipeRemoteIndex() throws IOException {
        // The capability @Before may skip the test before setUpRemoteIndex runs, yet @After still executes; delete only an
        // index that was actually created so a skipped old-coordinator run does not fail on a missing index.
        try (RestClient remoteClient = remoteClusterClient()) {
            if (indexExists(remoteClient, REMOTE_INDEX)) {
                deleteIndex(remoteClient, REMOTE_INDEX);
            }
        }
    }

    /**
     * The empty buckets are filled in by the coordinator, and the counts on either side of the gap come from the (possibly old) remote.
     */
    public void testIncludeEmptyBucketsOverRemoteIndex() throws IOException {
        Map<String, Object> result = RestEsqlTestCase.runEsqlSync(
            new RestEsqlTestCase.RequestObjectBuilder().includeCCSMetadata(true).query(Strings.format("""
                FROM %s:%s
                | STATS c = COUNT(*) BY m = BUCKET(
                    @timestamp,
                    1 minute,
                    "2026-01-01T10:00:00Z",
                    "2026-01-01T10:04:00Z",
                    {"include_empty_buckets": true}
                )
                | SORT m
                """, Clusters.REMOTE_CLUSTER_NAME, REMOTE_INDEX)),
            new AssertWarnings.NoWarnings(),
            null
        );
        assertEquals(List.of(Map.of("name", "c", "type", "long"), Map.of("name", "m", "type", "date")), result.get("columns"));
        assertEquals(
            List.of(
                List.of(2, "2026-01-01T10:00:00.000Z"),
                List.of(0, "2026-01-01T10:01:00.000Z"),
                List.of(3, "2026-01-01T10:02:00.000Z"),
                List.of(0, "2026-01-01T10:03:00.000Z")
            ),
            result.get("values")
        );
        assertThat("unexpected partial results: " + result.get("_clusters"), result.get("is_partial"), anyOf(nullValue(), is(false)));
    }

    private static void indexDoc(RestClient client, String index, String id, String json) throws IOException {
        Request request = new Request("PUT", "/" + index + "/_doc/" + id);
        request.setJsonEntity(json);
        assertOK(client.performRequest(request));
    }

    private RestClient remoteClusterClient() throws IOException {
        var clusterHosts = parseClusterHosts(remoteCluster.getHttpAddresses());
        return buildClient(restClientSettings(), clusterHosts.toArray(new HttpHost[0]));
    }
}
