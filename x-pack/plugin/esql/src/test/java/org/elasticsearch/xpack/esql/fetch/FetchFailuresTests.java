/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.search.SearchContextMissingException;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.NoSuchRemoteClusterException;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo.IncludeExecutionMetadata;

import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.sameInstance;

public class FetchFailuresTests extends ESTestCase {
    private static final String SKIPPABLE = "skippable";
    private static final String REQUIRED = "required";

    private final FetchFailures failures = new FetchFailures(SKIPPABLE::equals);

    public void testSkipsOnlyAClusterTheQuerySkipsOnFailure() {
        assertTrue(failures.skip(SKIPPABLE, new SearchContextMissingException(new ShardSearchContextId("session", 1))));
        assertFalse(failures.skip(REQUIRED, new IllegalStateException("failed")));
        assertFalse("the local cluster", failures.skip("", new IllegalStateException("failed")));
        assertThat(failures.skippedClusters(), equalTo(Set.of(SKIPPABLE)));
    }

    /**
     * A cancelled query must end, and a user who may not read the documents must learn it, whatever the cluster.
     */
    public void testCancellationAndSecurityFailTheQuery() {
        Exception fatal = randomFrom(new TaskCancelledException("cancelled"), new ElasticsearchSecurityException("denied"));
        assertFalse(failures.skip(SKIPPABLE, randomBoolean() ? fatal : new RemoteTransportException("node", fatal)));
        assertThat(failures.skippedClusters(), empty());
    }

    /**
     * A breaker of this node protects this node, so the query fails. A breaker of a remote node only fails its cluster.
     */
    public void testOnlyABreakerOfThisNodeFailsTheQuery() {
        CircuitBreakingException tripped = new CircuitBreakingException("too much", CircuitBreaker.Durability.TRANSIENT);
        assertFalse(failures.skip(SKIPPABLE, tripped));
        assertTrue(failures.skip(SKIPPABLE, new RemoteTransportException("node", tripped)));
    }

    /**
     * The setting of a cluster goes with the cluster. Without it the query doesn't guess that the cluster may be skipped.
     */
    public void testAClusterRemovedDuringTheQueryFailsIt() {
        FetchFailures removed = new FetchFailures(clusterAlias -> { throw new NoSuchRemoteClusterException(clusterAlias); });
        assertFalse(removed.skip(SKIPPABLE, new IllegalStateException("failed")));
    }

    /**
     * The query phase of the cluster succeeded, but none of its rows is in the result. So the cluster counts no shard, and
     * lists its first failure as the remote node reported it.
     */
    public void testReportsASkippedClusterWithoutShards() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(SKIPPABLE::equals, IncludeExecutionMetadata.ALWAYS);
        for (String cluster : new String[] { SKIPPABLE, REQUIRED }) {
            executionInfo.swapCluster(
                cluster,
                (alias, none) -> new EsqlExecutionInfo.Cluster.Builder(new EsqlExecutionInfo.Cluster(alias, alias, "idx")).setStatus(
                    EsqlExecutionInfo.Cluster.Status.SUCCESSFUL
                ).setTotalShards(3).setSuccessfulShards(3).setSkippedShards(0).setFailedShards(0).build()
            );
        }
        FetchFailures failures = FetchFailures.of(executionInfo);
        IllegalStateException first = new IllegalStateException("first");
        assertTrue(failures.skip(SKIPPABLE, new RemoteTransportException("node", first)));
        assertTrue(failures.skip(SKIPPABLE, new IllegalStateException("second")));
        assertFalse("nothing changes before the query ends", executionInfo.isPartial());

        failures.applyTo(executionInfo);

        EsqlExecutionInfo.Cluster skipped = executionInfo.getCluster(SKIPPABLE);
        assertThat(skipped.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED));
        assertThat(skipped.getTotalShards(), equalTo(0));
        assertThat(skipped.getSuccessfulShards(), equalTo(0));
        assertThat(skipped.getFailures(), hasSize(1));
        assertThat(skipped.getFailures().getFirst().getCause(), sameInstance(first));
        assertTrue(executionInfo.isPartial());
        assertThat(executionInfo.getCluster(REQUIRED).getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL));
    }
}
