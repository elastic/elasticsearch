/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search;

import org.elasticsearch.common.logging.activity.QueryMetrics;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class QueryMetricsIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Stream.concat(super.nodePlugins().stream(), Stream.of(TestTelemetryPlugin.class)).toList();
    }

    public void testKibanaQuery() {
        createIndex("logs");
        prepareIndex("logs").setId("1").setSource("message", "hello").get();
        refresh("logs");

        String node = internalCluster().getRandomNodeName();
        TestTelemetryPlugin telemetry = telemetry(node);
        telemetry.resetMeter();
        assertHitCount(
            client(node).filterWithHeader(Map.of(Task.X_OPAQUE_ID_HTTP_HEADER, "req;kibana:dashboard:dashboards:d;lens:lnsXY:p"))
                .prepareSearch("logs"),
            1
        );

        List<Measurement> total = telemetry.getLongCounterMeasurement(QueryMetrics.QUERY_TOTAL);
        assertThat(total, hasSize(1));
        Map<String, Object> attributes = total.getFirst().attributes();
        assertThat(attributes.get(QueryMetrics.LANGUAGE_ATTRIBUTE), equalTo("dsl"));
        assertThat(attributes.get(QueryMetrics.OUTCOME_ATTRIBUTE), equalTo("success"));
        assertThat(attributes.get(QueryMetrics.TARGET_ATTRIBUTE), equalTo("user"));
        assertThat(attributes.get(QueryMetrics.CONTEXT_ATTRIBUTE), equalTo("dashboards"));
        assertThat(attributes.get(QueryMetrics.LEAF_ATTRIBUTE), equalTo("lens:lnsXY"));
        assertThat(telemetry.getLongHistogramMeasurement(QueryMetrics.QUERY_DURATION), hasSize(1));
    }

    public void testDisabled() {
        createIndex("logs");
        updateClusterSettings(Settings.builder().put(QueryMetrics.QUERY_METRICS_ENABLED.getKey(), false));
        try {
            String node = internalCluster().getRandomNodeName();
            TestTelemetryPlugin telemetry = telemetry(node);
            telemetry.resetMeter();
            assertHitCount(client(node).prepareSearch("logs"), 0);
            assertThat(telemetry.getLongCounterMeasurement(QueryMetrics.QUERY_TOTAL), hasSize(0));
        } finally {
            updateClusterSettings(Settings.builder().putNull(QueryMetrics.QUERY_METRICS_ENABLED.getKey()));
        }
    }

    private static TestTelemetryPlugin telemetry(String node) {
        return internalCluster().getInstance(PluginsService.class, node).filterPlugins(TestTelemetryPlugin.class).findFirst().orElseThrow();
    }
}
