/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.search.telemetry;

import org.elasticsearch.common.logging.activity.QueryMetrics;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.search.query.ThrowingQueryBuilder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.StreamSupport;

import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/** Each search is counted once in {@link QueryMetrics}, with its outcome. */
public class QueryMetricsIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(TestTelemetryPlugin.class, ThrowingQueryBuilderPlugin.class);
    }

    public static class ThrowingQueryBuilderPlugin extends Plugin implements SearchPlugin {
        @Override
        public List<SearchPlugin.QuerySpec<?>> getQueries() {
            return List.of(new SearchPlugin.QuerySpec<>(ThrowingQueryBuilder.NAME, ThrowingQueryBuilder::new, p -> {
                throw new IllegalStateException("XContent parsing not supported in test");
            }));
        }
    }

    public void testSearch() {
        // One shard, so that its failure fails the search instead of returning partial results.
        createIndex("logs", indexSettings(1, 0).build());
        prepareIndex("logs").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        telemetryPlugins().forEach(TestTelemetryPlugin::resetMeter);

        assertNoFailures(prepareSearch("logs").setQuery(matchAllQuery()));
        assertRecorded("success", true);

        expectThrows(
            Exception.class,
            () -> prepareSearch("logs").setQuery(new ThrowingQueryBuilder(randomLong(), new IllegalStateException(), 0)).get()
        );
        assertRecorded("failed", false);
    }

    public void testCostByKibanaContext() {
        createIndex("logs", indexSettings(1, 0).build());
        prepareIndex("logs").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        telemetryPlugins().forEach(TestTelemetryPlugin::resetMeter);

        client().filterWithHeader(Map.of(Task.X_OPAQUE_ID_HTTP_HEADER, "r1;kibana:application:dashboards:d1;control:optionsList:c1"))
            .prepareSearch("logs")
            .setQuery(matchAllQuery())
            .get()
            .decRef();

        List<Measurement> load = telemetryPlugins().stream()
            .flatMap(p -> p.getLongCounterMeasurement(QueryMetrics.QUERY_LOAD_TIME).stream())
            .toList();
        assertThat(load, hasSize(1));
        assertThat(
            load.getFirst().attributes(),
            equalTo(
                Map.of(
                    QueryMetrics.LANGUAGE_ATTRIBUTE,
                    "dsl",
                    QueryMetrics.KIBANA_CONTEXT_ATTRIBUTE,
                    "dashboards",
                    QueryMetrics.KIBANA_LEAF_ATTRIBUTE,
                    "control"
                )
            )
        );
    }

    private void assertRecorded(String outcome, boolean hasDuration) {
        List<Measurement> counts = telemetryPlugins().stream()
            .flatMap(p -> p.getLongCounterMeasurement(QueryMetrics.QUERY_TOTAL).stream())
            .toList();
        assertThat(counts, hasSize(1));
        assertThat(
            counts.getFirst().attributes(),
            equalTo(Map.of(QueryMetrics.LANGUAGE_ATTRIBUTE, "dsl", QueryMetrics.OUTCOME_ATTRIBUTE, outcome))
        );
        List<Measurement> durations = telemetryPlugins().stream()
            .flatMap(p -> p.getLongHistogramMeasurement(QueryMetrics.QUERY_DURATION).stream())
            .toList();
        if (hasDuration) {
            assertThat(durations, hasSize(1));
        } else {
            assertThat(durations, empty());
        }
        telemetryPlugins().forEach(TestTelemetryPlugin::resetMeter);
    }

    private List<TestTelemetryPlugin> telemetryPlugins() {
        return StreamSupport.stream(internalCluster().getInstances(PluginsService.class).spliterator(), false)
            .flatMap(ps -> ps.filterPlugins(TestTelemetryPlugin.class))
            .toList();
    }
}
