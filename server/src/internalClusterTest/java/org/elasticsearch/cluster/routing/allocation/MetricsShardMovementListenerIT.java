/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.elasticsearch.cluster.routing.MoveType;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.Collection;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class MetricsShardMovementListenerIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), TestTelemetryPlugin.class);
    }

    public void testShardMovementMetricsArePublished() throws Exception {
        internalCluster().startNodes(2);
        prepareCreate("test").setSettings(indexSettings(1, 0)).get();
        ensureGreen();

        final var telemetryPlugin = internalCluster().getInstance(PluginsService.class, internalCluster().getMasterName())
            .filterPlugins(TestTelemetryPlugin.class)
            .findFirst()
            .orElseThrow();
        assertThat(
            telemetryPlugin.getLongCounterMeasurement(MetricsShardMovementListener.SHARD_INITIALIZING_METRIC)
                .stream()
                .mapToLong(Measurement::getLong)
                .sum(),
            equalTo(1L)
        );
        assertThat(
            telemetryPlugin.getLongHistogramMeasurement(MetricsShardMovementListener.UNASSIGNED_TO_INITIALIZING_METRIC),
            not(empty())
        );
        assertBusy(
            () -> assertThat(
                telemetryPlugin.getLongHistogramMeasurement(MetricsShardMovementListener.UNASSIGNED_TO_STARTED_METRIC),
                not(empty())
            )
        );

        // exclude the node holding the shard to force a relocation
        final var state = internalCluster().clusterService().state();
        final var nodeName = state.nodes().get(state.routingTable().index("test").shard(0).primaryShard().currentNodeId()).getName();
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", nodeName), "test");
        assertBusy(() -> {
            final var relocations = telemetryPlugin.getLongCounterMeasurement(MetricsShardMovementListener.RELOCATION_STARTED_METRIC);
            assertThat(relocations, hasSize(1));
            assertThat(relocations.getFirst().attributes().get("es_relocation_reason"), equalTo(MoveType.CANNOT_REMAIN.reason()));
        });
    }
}
