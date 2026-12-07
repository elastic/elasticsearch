/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.disruption.ServiceDisruptionScheme;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;

import java.util.ArrayList;
import java.util.List;

/// Checks that stateless does not lose acknowledged writes while the cluster is disrupted. This is the stateless counterpart of
/// `ClusterDisruptionIT#testAckedIndexing`.
///
/// Indexers send writes through every node while a random disruption from [StatelessDisruptions#randomDisruptionScheme] is active.
/// Once the cluster has healed, it must accept writes again, and [AckedWriteTracker] checks that every acknowledged write is readable
/// through every node.
public class StatelessAckedIndexingIT extends AbstractStatelessPluginIntegTestCase {

    private static final String INDEX_NAME = "test";

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(StatelessDisruptions.fastFaultDetectionSettings());
    }

    public void testAckedIndexing() throws Exception {
        final List<String> nodes = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            nodes.add(startMasterAndIndexNode());
        }
        nodes.addAll(startSearchNodes(2));
        ensureStableCluster(nodes.size());
        createIndex(INDEX_NAME, indexSettings(between(1, 3), between(1, 2)).build());
        ensureGreen(INDEX_NAME);

        final AckedWriteTracker tracker = new AckedWriteTracker(INDEX_NAME, randomBoolean());
        tracker.indexDocs(nodes, between(0, 3));
        tracker.assertAckedDocsReadable(nodes);

        for (int round = between(1, 3); round > 0; round--) {
            final ServiceDisruptionScheme scheme = StatelessDisruptions.randomDisruptionScheme(random(), nodes);
            logger.info("--> starting disruption [{}]", scheme);
            setDisruptionScheme(scheme);
            scheme.startDisrupting();
            // Keep writing for long enough that the cluster sometimes reacts to the disruption, for instance by removing a node, while
            // writes are in flight, since the fault detection settings notice a failure within about 5s.
            tracker.indexFor(nodes, TimeValue.timeValueSeconds(between(1, 15)));
            logger.info("--> healing disruption [{}]", scheme);
            StatelessDisruptions.heal(scheme);
            ensureGreen(INDEX_NAME);
            // The healed cluster must accept writes again, which also ensures that there are acknowledged writes to check.
            tracker.indexDocs(nodes, between(1, 3));
            tracker.assertAckedDocsReadable(nodes);
        }
        logger.info("--> [{}] acked docs, failed writes by type {}", tracker.ackedDocCount(), tracker.failuresByType());
    }
}
