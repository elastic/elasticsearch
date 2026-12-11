/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.Constants;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportMessageListener;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.core.security.authc.support.AuthenticationContextSerializer;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo.Cluster.Status;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.StreamSupport;

import static java.util.stream.Collectors.toSet;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase.randomIncludeCCSMetadata;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;

public class CrossClusterQueryUnavailableRemotesIT extends AbstractCrossClusterTestCase {

    @Override
    protected boolean reuseClusters() {
        return false;
    }

    protected void assertClusterInfoSkipped(EsqlExecutionInfo.Cluster clusterInfo, long overallTookMillis) {
        assertThat(clusterInfo.getIndexExpression(), equalTo("logs-*"));
        assertThat(clusterInfo.getTook().millis(), lessThanOrEqualTo(overallTookMillis));
        super.assertClusterInfoSkipped(clusterInfo);
    }

    protected void assertClusterInfoSuccess(EsqlExecutionInfo.Cluster clusterInfo, int numShards, long overallTookMillis) {
        assertThat(clusterInfo.getIndexExpression(), equalTo("logs-*"));
        assertThat(clusterInfo.getTook().millis(), lessThanOrEqualTo(overallTookMillis));
        super.assertClusterInfoSuccess(clusterInfo, numShards);
    }

    public void testCCSAgainstDisconnectedRemoteWithSkipUnavailableTrue() throws Exception {
        int numClusters = 3;
        Map<String, Object> testClusterInfo = setupClusters(numClusters);
        int localNumShards = (Integer) testClusterInfo.get("local.num_shards");
        int remote2NumShards = (Integer) testClusterInfo.get("remote2.num_shards");
        setSkipUnavailable(REMOTE_CLUSTER_1, true);
        setSkipUnavailable(REMOTE_CLUSTER_2, true);

        Tuple<Boolean, Boolean> includeCCSMetadata = randomIncludeCCSMetadata();
        Boolean requestIncludeMeta = includeCCSMetadata.v1();
        boolean responseExpectMeta = includeCCSMetadata.v2();

        try {
            // close remote-cluster-1 so that it is unavailable
            cluster(REMOTE_CLUSTER_1).close();

            try (EsqlQueryResponse resp = runQuery("FROM logs-*,*:logs-* | STATS sum (v)", requestIncludeMeta)) {
                List<List<Object>> values = getValuesList(resp);
                assertThat(values, hasSize(1));
                assertThat(values.get(0), equalTo(List.of(330L)));

                EsqlExecutionInfo executionInfo = resp.getExecutionInfo();
                assertNotNull(executionInfo);
                assertThat(executionInfo.isCrossClusterSearch(), is(true));
                long overallTookMillis = executionInfo.overallTook().millis();
                assertThat(overallTookMillis, greaterThanOrEqualTo(0L));
                assertThat(executionInfo.includeCCSMetadata(), equalTo(responseExpectMeta));
                assertThat(executionInfo.isPartial(), equalTo(true));

                assertThat(executionInfo.clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2, LOCAL_CLUSTER)));

                EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE_CLUSTER_1);
                assertClusterInfoSkipped(remote1Cluster, overallTookMillis);

                EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE_CLUSTER_2);
                assertClusterInfoSuccess(remote2Cluster, remote2NumShards, overallTookMillis);

                EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER);
                assertClusterInfoSuccess(localCluster, localNumShards, overallTookMillis);

                // ensure that the _clusters metadata is present only if requested
                assertClusterMetadataInResponse(resp, responseExpectMeta, numClusters);
            }

            // scenario where there are no indices to match because
            // 1) the local cluster indexExpression and REMOTE_CLUSTER_2 indexExpression match no indices
            // 2) the REMOTE_CLUSTER_1 is unavailable
            // 3) both remotes are marked as skip_un=true
            String query = "FROM nomatch*," + REMOTE_CLUSTER_1 + ":logs-*," + REMOTE_CLUSTER_2 + ":nomatch* | STATS sum (v)";
            try (EsqlQueryResponse resp = runQuery(query, requestIncludeMeta)) {
                List<List<Object>> values = getValuesList(resp);
                assertThat(values, hasSize(0));

                EsqlExecutionInfo executionInfo = resp.getExecutionInfo();
                assertNotNull(executionInfo);
                assertThat(executionInfo.isCrossClusterSearch(), is(true));
                long overallTookMillis = executionInfo.overallTook().millis();
                assertThat(overallTookMillis, greaterThanOrEqualTo(0L));
                assertThat(executionInfo.includeCCSMetadata(), equalTo(responseExpectMeta));
                assertThat(executionInfo.isPartial(), equalTo(true));

                assertThat(executionInfo.clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2, LOCAL_CLUSTER)));

                EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE_CLUSTER_1);
                assertClusterInfoSkipped(remote1Cluster, overallTookMillis);

                EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE_CLUSTER_2);
                assertClusterInfoSkipped(remote1Cluster);
                assertThat(remote2Cluster.getIndexExpression(), equalTo("nomatch*"));
                assertThat(remote2Cluster.getTook().millis(), lessThanOrEqualTo(overallTookMillis));

                EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER);
                assertThat(localCluster.getIndexExpression(), equalTo("nomatch*"));
                // local cluster should never be marked as SKIPPED
                assertClusterInfoSuccess(localCluster, 0);
                assertThat(localCluster.getTook().millis(), lessThanOrEqualTo(overallTookMillis));

                // ensure that the _clusters metadata is present only if requested
                assertClusterMetadataInResponse(resp, responseExpectMeta, numClusters);
            }

            // close remote-cluster-2 so that it is also unavailable
            cluster(REMOTE_CLUSTER_2).close();

            try (EsqlQueryResponse resp = runQuery("FROM logs-*,*:logs-* | STATS sum (v)", requestIncludeMeta)) {
                List<List<Object>> values = getValuesList(resp);
                assertThat(values, hasSize(1));
                assertThat(values.get(0), equalTo(List.of(45L)));

                EsqlExecutionInfo executionInfo = resp.getExecutionInfo();
                assertNotNull(executionInfo);
                assertThat(executionInfo.isCrossClusterSearch(), is(true));
                long overallTookMillis = executionInfo.overallTook().millis();
                assertThat(overallTookMillis, greaterThanOrEqualTo(0L));
                assertThat(executionInfo.includeCCSMetadata(), equalTo(responseExpectMeta));
                assertThat(executionInfo.isPartial(), equalTo(true));

                assertThat(executionInfo.clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2, LOCAL_CLUSTER)));

                EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE_CLUSTER_1);
                assertClusterInfoSkipped(remote1Cluster, overallTookMillis);

                EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE_CLUSTER_2);
                assertClusterInfoSkipped(remote2Cluster, overallTookMillis);

                EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER);
                assertClusterInfoSuccess(localCluster, localNumShards, overallTookMillis);

                // ensure that the _clusters metadata is present only if requested
                assertClusterMetadataInResponse(resp, responseExpectMeta, numClusters);
            }
        } finally {
            clearSkipUnavailable(numClusters);
        }
    }

    public void testCCSAgainstDisconnectedRemoteWithSkipUnavailableTrueInlineStats() throws Exception {
        assumeTrue("requires inlinestats", EsqlCapabilities.Cap.INLINE_STATS_SUPPORTS_REMOTE.isEnabled());
        int numClusters = 3;
        Map<String, Object> testClusterInfo = setupClusters(numClusters);
        int localNumShards = (Integer) testClusterInfo.get("local.num_shards");
        int remote2NumShards = (Integer) testClusterInfo.get("remote2.num_shards");
        setSkipUnavailable(REMOTE_CLUSTER_1, true);
        setSkipUnavailable(REMOTE_CLUSTER_2, true);

        Tuple<Boolean, Boolean> includeCCSMetadata = randomIncludeCCSMetadata();
        Boolean requestIncludeMeta = includeCCSMetadata.v1();
        boolean responseExpectMeta = includeCCSMetadata.v2();

        try {
            // close remote-cluster-1 so that it is unavailable
            cluster(REMOTE_CLUSTER_1).close();

            try (EsqlQueryResponse resp = runQuery("FROM logs-*,*:logs-* | INLINE STATS sum (v) | SORT v", requestIncludeMeta)) {
                List<List<Object>> values = getValuesList(resp);
                // 20 is local + cluster2 but not cluster1
                assertThat(values, hasSize(20));
                values.forEach(row -> assertThat(row.get(4), equalTo(330L)));

                EsqlExecutionInfo executionInfo = resp.getExecutionInfo();
                assertNotNull(executionInfo);
                assertThat(executionInfo.isCrossClusterSearch(), is(true));
                long overallTookMillis = executionInfo.overallTook().millis();
                assertThat(overallTookMillis, greaterThanOrEqualTo(0L));
                assertThat(executionInfo.includeCCSMetadata(), equalTo(responseExpectMeta));
                assertThat(executionInfo.isPartial(), equalTo(true));

                assertThat(executionInfo.clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2, LOCAL_CLUSTER)));

                EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE_CLUSTER_1);
                assertClusterInfoSkipped(remote1Cluster, overallTookMillis);

                EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE_CLUSTER_2);
                assertClusterInfoSuccess(remote2Cluster, remote2NumShards, overallTookMillis);

                EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER);
                assertClusterInfoSuccess(localCluster, localNumShards, overallTookMillis);

                // ensure that the _clusters metadata is present only if requested
                assertClusterMetadataInResponse(resp, responseExpectMeta, numClusters);
            }

            // scenario where there are no indices to match because
            // 1) the local cluster indexExpression and REMOTE_CLUSTER_2 indexExpression match no indices
            // 2) the REMOTE_CLUSTER_1 is unavailable
            // 3) both remotes are marked as skip_un=true
            String query = "FROM nomatch*," + REMOTE_CLUSTER_1 + ":logs-*," + REMOTE_CLUSTER_2 + ":nomatch* | INLINE STATS sum (v)";
            try (EsqlQueryResponse resp = runQuery(query, requestIncludeMeta)) {
                List<List<Object>> values = getValuesList(resp);
                assertThat(values, hasSize(0));

                EsqlExecutionInfo executionInfo = resp.getExecutionInfo();
                assertNotNull(executionInfo);
                assertThat(executionInfo.isCrossClusterSearch(), is(true));
                long overallTookMillis = executionInfo.overallTook().millis();
                assertThat(overallTookMillis, greaterThanOrEqualTo(0L));
                assertThat(executionInfo.includeCCSMetadata(), equalTo(responseExpectMeta));
                assertThat(executionInfo.isPartial(), equalTo(true));

                assertThat(executionInfo.clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2, LOCAL_CLUSTER)));

                EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE_CLUSTER_1);
                assertClusterInfoSkipped(remote1Cluster, overallTookMillis);

                EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE_CLUSTER_2);
                assertClusterInfoSkipped(remote1Cluster);
                assertThat(remote2Cluster.getIndexExpression(), equalTo("nomatch*"));
                assertThat(remote2Cluster.getTook().millis(), lessThanOrEqualTo(overallTookMillis));

                EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER);
                assertThat(localCluster.getIndexExpression(), equalTo("nomatch*"));
                // local cluster should never be marked as SKIPPED
                assertClusterInfoSuccess(localCluster, 0);
                assertThat(localCluster.getTook().millis(), lessThanOrEqualTo(overallTookMillis));

                // ensure that the _clusters metadata is present only if requested
                assertClusterMetadataInResponse(resp, responseExpectMeta, numClusters);
            }

            // close remote-cluster-2 so that it is also unavailable
            cluster(REMOTE_CLUSTER_2).close();

            try (EsqlQueryResponse resp = runQuery("FROM logs-*,*:logs-* | INLINE STATS sum (v) | SORT v", requestIncludeMeta)) {
                List<List<Object>> values = getValuesList(resp);
                assertThat(values, hasSize(10));
                values.forEach(row -> assertThat(row.get(4), equalTo(45L)));

                EsqlExecutionInfo executionInfo = resp.getExecutionInfo();
                assertNotNull(executionInfo);
                assertThat(executionInfo.isCrossClusterSearch(), is(true));
                long overallTookMillis = executionInfo.overallTook().millis();
                assertThat(overallTookMillis, greaterThanOrEqualTo(0L));
                assertThat(executionInfo.includeCCSMetadata(), equalTo(responseExpectMeta));
                assertThat(executionInfo.isPartial(), equalTo(true));

                assertThat(executionInfo.clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2, LOCAL_CLUSTER)));

                EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE_CLUSTER_1);
                assertClusterInfoSkipped(remote1Cluster, overallTookMillis);

                EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE_CLUSTER_2);
                assertClusterInfoSkipped(remote2Cluster, overallTookMillis);

                EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER);
                assertClusterInfoSuccess(localCluster, localNumShards, overallTookMillis);

                // ensure that the _clusters metadata is present only if requested
                assertClusterMetadataInResponse(resp, responseExpectMeta, numClusters);
            }
        } finally {
            clearSkipUnavailable(numClusters);
        }
    }

    public void testRemoteOnlyCCSAgainstDisconnectedRemoteWithSkipUnavailableTrue() throws Exception {
        int numClusters = 3;
        setupClusters(numClusters);
        setSkipUnavailable(REMOTE_CLUSTER_1, true);
        setSkipUnavailable(REMOTE_CLUSTER_2, true);

        try {
            // close remote cluster 1 so that it is unavailable
            cluster(REMOTE_CLUSTER_1).close();

            Tuple<Boolean, Boolean> includeCCSMetadata = randomIncludeCCSMetadata();
            Boolean requestIncludeMeta = includeCCSMetadata.v1();
            boolean responseExpectMeta = includeCCSMetadata.v2();

            String stats = randomStats();
            // query only the REMOTE_CLUSTER_1
            try (
                EsqlQueryResponse resp = runQuery(
                    "FROM " + REMOTE_CLUSTER_1 + ":logs-* | " + stats + " sum (v) | SORT v",
                    requestIncludeMeta
                )
            ) {
                List<ColumnInfoImpl> columns = resp.columns();
                assertThat(columns.size(), equalTo(1));
                // column from an empty result should be {"name":"<no-fields>","type":"null"}
                assertThat(columns.get(0).name(), equalTo("<no-fields>"));
                assertThat(columns.get(0).type(), equalTo(DataType.NULL));

                List<List<Object>> values = getValuesList(resp);
                assertThat(values, hasSize(0));

                EsqlExecutionInfo executionInfo = resp.getExecutionInfo();
                assertNotNull(executionInfo);
                assertThat(executionInfo.isCrossClusterSearch(), is(true));
                long overallTookMillis = executionInfo.overallTook().millis();
                assertThat(overallTookMillis, greaterThanOrEqualTo(0L));
                assertThat(executionInfo.includeCCSMetadata(), equalTo(responseExpectMeta));
                assertThat(executionInfo.isPartial(), equalTo(true));
                if (Constants.WINDOWS == false) { // thread CPU time advances in ~15.6 ms ticks on Windows
                    assertThat(
                        "the empty result skips execution but still reports planning CPU",
                        executionInfo.queryProfile().planningCpuNanos(),
                        greaterThan(0L)
                    );
                }

                assertThat(executionInfo.clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1)));

                EsqlExecutionInfo.Cluster remoteCluster = executionInfo.getCluster(REMOTE_CLUSTER_1);
                assertClusterInfoSkipped(remoteCluster, overallTookMillis);

                // ensure that the _clusters metadata is present only if requested
                assertClusterMetadataInResponse(resp, responseExpectMeta, 1);
            }

            // close remote cluster 2 so that it is also unavailable
            cluster(REMOTE_CLUSTER_2).close();

            // query only the both remote clusters
            try (
                EsqlQueryResponse resp = runQuery(
                    "FROM " + REMOTE_CLUSTER_1 + ":logs-*," + REMOTE_CLUSTER_2 + ":logs-* | " + stats + " sum (v)",
                    requestIncludeMeta
                )
            ) {
                List<ColumnInfoImpl> columns = resp.columns();
                assertThat(columns.size(), equalTo(1));
                // column from an empty result should be {"name":"<no-fields>","type":"null"}
                assertThat(columns.get(0).name(), equalTo("<no-fields>"));
                assertThat(columns.get(0).type(), equalTo(DataType.NULL));

                List<List<Object>> values = getValuesList(resp);
                assertThat(values, hasSize(0));

                EsqlExecutionInfo executionInfo = resp.getExecutionInfo();
                assertNotNull(executionInfo);
                assertThat(executionInfo.isCrossClusterSearch(), is(true));
                long overallTookMillis = executionInfo.overallTook().millis();
                assertThat(overallTookMillis, greaterThanOrEqualTo(0L));
                assertThat(executionInfo.includeCCSMetadata(), equalTo(responseExpectMeta));
                assertThat(executionInfo.isPartial(), equalTo(true));
                if (Constants.WINDOWS == false) { // thread CPU time advances in ~15.6 ms ticks on Windows
                    assertThat(
                        "the empty result skips execution but still reports planning CPU",
                        executionInfo.queryProfile().planningCpuNanos(),
                        greaterThan(0L)
                    );
                }

                assertThat(executionInfo.clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2)));

                EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE_CLUSTER_1);
                assertClusterInfoSkipped(remote1Cluster, overallTookMillis);

                EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE_CLUSTER_2);
                assertClusterInfoSkipped(remote2Cluster, overallTookMillis);

                // ensure that the _clusters metadata is present only if requested
                assertClusterMetadataInResponse(resp, responseExpectMeta, 2);
            }

        } finally {
            clearSkipUnavailable(numClusters);
        }
    }

    public void testStreamingRemoteOnlyCCSAgainstDisconnectedRemoteWithSkipUnavailableTrue() throws Exception {
        int numClusters = 3;
        setupClusters(numClusters);
        setSkipUnavailable(REMOTE_CLUSTER_1, true);

        try {
            cluster(REMOTE_CLUSTER_1).close();

            EsqlQueryRequest source = EsqlQueryRequest.syncEsqlQueryRequest(
                "FROM " + REMOTE_CLUSTER_1 + ":logs-* | " + randomStats() + " sum(v)"
            );
            StreamQueryTestUtils.CountingStreamSubscriber subscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
            EsqlStreamQueryAction.ResultStream resultStream = StreamQueryTestUtils.executeStreamRequest(
                client(LOCAL_CLUSTER),
                source,
                subscriber
            );

            assertThat(resultStream.columns(), hasSize(1));
            assertThat(resultStream.columns().get(0).name(), equalTo("<no-fields>"));
            assertThat(resultStream.columns().get(0).type(), equalTo(DataType.NULL));

            assertThat("no rows expected for empty-result CCS stream", subscriber.rowCount.get(), equalTo(0));

            PageStreamPublisher.StreamFooter footer = resultStream.publisher().footer();
            assertNotNull("publisher footer must be set after the stream completes", footer);
            assertThat(footer.status(), equalTo(200));
            assertThat("is_partial must be true because the remote was skipped", footer.isPartial(), is(true));
            assertThat("clusters payload must be non-null for a partial CCS stream", footer.clusters(), notNullValue());

        } finally {
            clearSkipUnavailable(numClusters);
        }
    }

    /**
     * A query that ends with an empty result because its only remote is skipped runs no plan that produces rows, so its stream is
     * started after the query has finished. A stream that is started there has the owner of the query too.
     */
    public void testStreamingRemoteOnlyCCSAgainstDisconnectedRemoteHasTheOwner() throws Exception {
        int numClusters = 3;
        setupClusters(numClusters);
        setSkipUnavailable(REMOTE_CLUSTER_1, true);

        try {
            cluster(REMOTE_CLUSTER_1).close();

            Authentication owner = Authentication.newRealmAuthentication(
                new User("owner", "role"),
                new Authentication.RealmRef("realm", "file", "node")
            );
            // The security plugin is not loaded in this cluster, so the authentication is put into the request as it would do it.
            Client asOwner = client(LOCAL_CLUSTER).filterWithHeader(Map.of(AuthenticationField.AUTHENTICATION_KEY, owner.encode()));
            EsqlQueryRequest source = EsqlQueryRequest.syncEsqlQueryRequest(
                "FROM " + REMOTE_CLUSTER_1 + ":logs-* | " + randomStats() + " sum(v)"
            );
            StreamQueryTestUtils.CountingStreamSubscriber subscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
            EsqlStreamQueryAction.ResultStream resultStream = StreamQueryTestUtils.executeStreamRequest(asOwner, source, subscriber);

            assertThat("the query ended with an empty result", resultStream.columns().get(0).name(), equalTo("<no-fields>"));
            assertThat(resultStream.originHeaders().keySet(), equalTo(Set.of(AuthenticationField.AUTHENTICATION_KEY)));
            assertThat(
                AuthenticationContextSerializer.decode(resultStream.originHeaders().get(AuthenticationField.AUTHENTICATION_KEY)),
                equalTo(owner)
            );
        } finally {
            clearSkipUnavailable(numClusters);
        }
    }

    public void testCCSAgainstDisconnectedRemoteWithSkipUnavailableFalse() throws Exception {
        int numClusters = 2;
        setupClusters(numClusters);
        setSkipUnavailable(REMOTE_CLUSTER_1, false);

        try {
            // close the remote cluster so that it is unavailable
            cluster(REMOTE_CLUSTER_1).close();

            Tuple<Boolean, Boolean> includeCCSMetadata = randomIncludeCCSMetadata();
            Boolean requestIncludeMeta = includeCCSMetadata.v1();

            String stats = randomStats();
            final Exception exception = expectThrows(
                Exception.class,
                () -> runQuery("FROM logs-*,*:logs-* | " + stats + " sum (v) | SORT v", requestIncludeMeta)
            );
            assertThat(ExceptionsHelper.isRemoteUnavailableException(exception), is(true));
        } finally {
            clearSkipUnavailable(numClusters);
        }
    }

    public void testRemoteOnlyCCSAgainstDisconnectedRemoteWithSkipUnavailableFalse() throws Exception {
        int numClusters = 3;
        setupClusters(numClusters);
        setSkipUnavailable(REMOTE_CLUSTER_1, false);
        setSkipUnavailable(REMOTE_CLUSTER_2, randomBoolean());

        try {
            Tuple<Boolean, Boolean> includeCCSMetadata = randomIncludeCCSMetadata();
            Boolean requestIncludeMeta = includeCCSMetadata.v1();
            String stats = randomStats();
            {
                // close the remote cluster so that it is unavailable
                cluster(REMOTE_CLUSTER_1).close();
                Exception exception = expectThrows(
                    Exception.class,
                    () -> runQuery("FROM *:logs-* | " + stats + " sum (v) | SORT v", requestIncludeMeta)
                );
                assertThat(ExceptionsHelper.isRemoteUnavailableException(exception), is(true));
            }
            {
                // close remote cluster 2 so that it is unavailable
                cluster(REMOTE_CLUSTER_2).close();
                Exception exception = expectThrows(
                    Exception.class,
                    () -> runQuery("FROM *:logs-* | " + stats + " sum (v)", requestIncludeMeta)
                );
                assertThat(ExceptionsHelper.isRemoteUnavailableException(exception), is(true));
            }
        } finally {
            clearSkipUnavailable(numClusters);
        }
    }

    public void testAllowPartialResultsWithClusterDisconnectedBeforePlanning() throws Exception {
        int numClusters = 3;
        setupClusters(numClusters);
        setSkipUnavailable(REMOTE_CLUSTER_1, null);
        setSkipUnavailable(REMOTE_CLUSTER_2, null);

        try {
            cluster(REMOTE_CLUSTER_1).close();

            try (
                var result = runQuery(
                    syncEsqlQueryRequest("FROM *:logs-* | STATS count()").allowPartialResults(true).includeCCSMetadata(true)
                )
            ) {
                // each cluster has 10 rows. We only get rows from the second one
                assertThat(EsqlTestUtils.getValuesList(result), equalTo(List.of(List.of(10L))));
                assertThat(result.isPartial(), equalTo(true));
                assertThat(result.getExecutionInfo().clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2)));
                assertThat(result.getExecutionInfo().getCluster(REMOTE_CLUSTER_1).getStatus(), equalTo(Status.SKIPPED));
                assertThat(result.getExecutionInfo().getCluster(REMOTE_CLUSTER_2).getStatus(), equalTo(Status.SUCCESSFUL));
            }
        } finally {
            clearSkipUnavailable(numClusters);
        }
    }

    public void testAllowPartialResultsWithClusterDisconnectedBeforeExecution() throws Exception {
        int numClusters = 3;
        setupClusters(numClusters);
        setSkipUnavailable(REMOTE_CLUSTER_1, null);
        setSkipUnavailable(REMOTE_CLUSTER_2, null);

        var localTransports = cluster(LOCAL_CLUSTER).getInstances(TransportService.class);
        Set<String> remoteNodeIds = StreamSupport.stream(
            cluster(REMOTE_CLUSTER_1).getInstances(TransportService.class).spliterator(),
            false
        ).map(it -> it.getLocalNode().getId()).collect(toSet());

        var resolved = new CountDownLatch(1);
        var disconnected = new CountDownLatch(1);
        var responses = new AtomicInteger(0);

        var listener = new TransportMessageListener() {
            @Override
            @SuppressWarnings("rawtypes")
            public void onResponseReceived(long requestId, Transport.ResponseContext context, int networkMessageSize) {
                if (context != null && EsqlResolveFieldsAction.NAME.equals(context.action())) {
                    logger.info("Received index resolution response from {}", context.connection().getNode());
                    if (responses.incrementAndGet() == 2) {// one from each remote
                        // a cluster cannot be closed from a transport thread, so hold the response until the test thread closes it
                        resolved.countDown();
                        safeAwait(disconnected);
                        logger.info("Disconnected remote cluster");
                    }
                }
            }
        };
        try {
            for (TransportService localTransport : localTransports) {
                asInstanceOf(MockTransportService.class, localTransport).addMessageListener(listener);
            }
            var request = syncEsqlQueryRequest("FROM *:logs-* | STATS count()").allowPartialResults(true).includeCCSMetadata(true);
            var response = client(LOCAL_CLUSTER).execute(EsqlQueryAction.INSTANCE, request);
            safeAwait(resolved);
            try {
                cluster(REMOTE_CLUSTER_1).close();
            } finally {
                disconnected.countDown();
            }

            try (var result = response.actionGet(30, TimeUnit.SECONDS)) {
                assertThat(EsqlTestUtils.getValuesList(result), equalTo(List.of(List.of(10L))));
                assertThat(result.isPartial(), equalTo(true));
                assertThat(result.getExecutionInfo().clusterAliases(), equalTo(Set.of(REMOTE_CLUSTER_1, REMOTE_CLUSTER_2)));
                assertThat(result.getExecutionInfo().getCluster(REMOTE_CLUSTER_1).getStatus(), equalTo(Status.SKIPPED));
                assertThat(result.getExecutionInfo().getCluster(REMOTE_CLUSTER_2).getStatus(), equalTo(Status.SUCCESSFUL));
            }
        } finally {
            for (TransportService localTransport : localTransports) {
                asInstanceOf(MockTransportService.class, localTransport).removeMessageListener(listener);
            }
            clearSkipUnavailable(numClusters);
        }
    }
}
