/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import org.elasticsearch.action.admin.cluster.health.ClusterHealthResponse;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.common.Priority;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.disruption.ServiceDisruptionScheme;

import static org.elasticsearch.test.ESIntegTestCase.internalCluster;
import static org.elasticsearch.test.ESTestCase.TEST_REQUEST_TIMEOUT;
import static org.elasticsearch.test.ESTestCase.assertBusy;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

/// A [Disruption] that runs a [ServiceDisruptionScheme] for as long as it is active. See [Disruption#of].
final class ServiceDisruptionSchemeDisruption implements Disruption {

    private static final Logger logger = LogManager.getLogger(ServiceDisruptionSchemeDisruption.class);

    /// Extra time on top of [ServiceDisruptionScheme#expectedTimeToHeal()] to wait for the cluster to heal, since many cluster
    /// operations use a 30s timeout.
    private static final TimeValue HEALING_OVERHEAD = TimeValue.timeValueSeconds(40);

    private final ServiceDisruptionScheme scheme;

    ServiceDisruptionSchemeDisruption(ServiceDisruptionScheme scheme) {
        this.scheme = scheme;
    }

    @Override
    public void start() throws Exception {
        logger.info("--> starting disruption [{}]", scheme);
        // Registering the scheme with the test cluster removes it from nodes that stop while it is active, and clears it when the
        // test ends even if the test fails before healing it.
        internalCluster().setDisruptionScheme(scheme);
        scheme.startDisrupting();
    }

    @Override
    public void heal() throws Exception {
        logger.info("--> stopping disruption [{}]", scheme);
        scheme.stopDisrupting();
        final InternalTestCluster cluster = internalCluster();
        final TimeValue timeout = TimeValue.timeValueMillis(scheme.expectedTimeToHeal().millis() + HEALING_OVERHEAD.millis());
        final String nodeCount = Integer.toString(cluster.size());
        for (String node : cluster.getNodeNames()) {
            // Ask each node itself, since a node that was partitioned may not have rejoined even once the master sees all nodes.
            final ClusterHealthResponse health = cluster.client(node)
                .admin()
                .cluster()
                .prepareHealth(TEST_REQUEST_TIMEOUT)
                .setLocal(true)
                .setWaitForEvents(Priority.LANGUID)
                .setWaitForNodes(nodeCount)
                .setTimeout(timeout)
                .get();
            assertThat("node [" + node + "] did not see [" + nodeCount + "] nodes after [" + scheme + "]", health.isTimedOut(), is(false));
        }
        // Removes the scheme from the nodes and checks the cluster is healthy, for example that every node is connected to every
        // other node again after a NetworkDisruption.
        cluster.clearDisruptionScheme();
        // A disruption can make a shard exhaust its allocation retries, for instance if its recovery source and target were on
        // opposite sides of a partition, so retry them now that the cluster has healed.
        // The reroute is not acknowledged while a node is still catching up with the cluster state, so retry it.
        assertBusy(() -> ClusterRerouteUtils.rerouteRetryFailed(cluster.client()));
        logger.info("--> healed disruption [{}]", scheme);
    }

    @Override
    public String toString() {
        return scheme.toString();
    }
}
