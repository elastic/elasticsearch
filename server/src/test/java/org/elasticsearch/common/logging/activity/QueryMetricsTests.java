/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.common.logging.activity.QueryMetrics.CONTEXT_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.LANGUAGE_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.LEAF_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.OUTCOME_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.TARGET_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.TIME_RANGE_ATTRIBUTE;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class QueryMetricsTests extends ESTestCase {

    private static final long NOW = 1_800_000_000_000L;

    private final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
    private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, Set.of(QueryMetrics.QUERY_METRICS_ENABLED));
    private final QueryMetrics metrics = new QueryMetrics(clusterSettings, meterRegistry, index -> index.startsWith("."));

    public void testEnabledByDefault() {
        assertTrue(metrics.isEnabled());
        clusterSettings.applySettings(Settings.builder().put(QueryMetrics.QUERY_METRICS_ENABLED.getKey(), false).build());
        assertFalse(metrics.isEnabled());
    }

    public void testRecordsEveryQuery() {
        var load = new SearchLoadMetrics(randomLongBetween(1, 1000), randomLongBetween(1, 1000), randomLongBetween(1, 1000));
        long tookMillis = randomLongBetween(0, 10_000);
        metrics.accept(new TestContext("esql", "logs", null, TimeUnit.MILLISECONDS.toNanos(tookMillis), null, load, null));

        Map<String, Object> attributes = Map.of(LANGUAGE_ATTRIBUTE, "esql", OUTCOME_ATTRIBUTE, "success", TARGET_ATTRIBUTE, "user");
        assertThat(only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL), equalTo(new Measurement(1L, attributes, false)));
        assertThat(
            only(InstrumentType.LONG_HISTOGRAM, QueryMetrics.QUERY_DURATION),
            equalTo(new Measurement(tookMillis, attributes, false))
        );
        assertThat(only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME).getLong(), equalTo(load.loadNanos()));
        assertThat(only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_CPU_TIME).getLong(), equalTo(load.cpuNanos()));
        assertThat(only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_WAIT_TIME).getLong(), equalTo(load.waitingNanos()));
    }

    public void testNoLoad() {
        metrics.accept(new TestContext("dsl", "logs", null, 0, null, null, null));
        assertThat(meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL), hasSize(1));
        assertThat(meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME), hasSize(0));
    }

    public void testOutcome() {
        assertThat(
            attributes(new TestContext("dsl", "logs", null, 0, new IllegalStateException(), null, null)).get(OUTCOME_ATTRIBUTE),
            equalTo("failure")
        );
        TestContext timedOut = new TestContext("dsl", "logs", null, 0, null, null, null) {
            @Override
            public boolean isTimedOut() {
                return true;
            }
        };
        assertThat(attributes(timedOut).get(OUTCOME_ATTRIBUTE), equalTo("timed_out"));
    }

    public void testSystemTarget() {
        assertThat(attributes(new TestContext("dsl", ".kibana", null, 0, null, null, null)).get(TARGET_ATTRIBUTE), equalTo("system"));
    }

    public void testTimeRange() {
        long fifteenMinutes = TimeUnit.MINUTES.toMillis(15);
        var attributes = attributes(new TestContext("dsl", "logs", null, 0, null, null, NOW - fifteenMinutes + 1));
        assertThat(attributes.get(TIME_RANGE_ATTRIBUTE), equalTo("15_minutes"));
    }

    public void testKnownKibanaNames() {
        var attributes = attributes(new TestContext("esql", "logs", "req;kibana:dashboard:dashboards:d;lens:lnsXY:p", 0, null, null, null));
        assertThat(attributes.get(CONTEXT_ATTRIBUTE), equalTo("dashboards"));
        assertThat(attributes.get(LEAF_ATTRIBUTE), equalTo("lens:lnsXY"));
    }

    public void testUnknownKibanaNames() {
        var attributes = attributes(
            new TestContext(
                "dsl",
                "logs",
                "req;kibana:application:" + randomAlphaOfLength(20) + ":d;my:" + randomAlphaOfLength(20) + ":p",
                0,
                null,
                null,
                null
            )
        );
        assertThat(attributes.get(CONTEXT_ATTRIBUTE), equalTo("other"));
        assertThat(attributes.get(LEAF_ATTRIBUTE), equalTo("other"));
    }

    public void testNoKibanaContext() {
        var attributes = attributes(
            new TestContext(
                "dsl",
                "logs",
                randomBoolean() ? null : randomFrom("my-app", "req;kibana:dashboard:dashboards:d"),
                0,
                null,
                null,
                null
            )
        );
        assertFalse(attributes.containsKey(LEAF_ATTRIBUTE));
    }

    private Map<String, Object> attributes(QueryCaptureContext context) {
        meterRegistry.getRecorder().resetCalls();
        metrics.accept(context);
        return only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL).attributes();
    }

    private Measurement only(InstrumentType type, String name) {
        List<Measurement> measurements = meterRegistry.getRecorder().getMeasurements(type, name);
        assertThat(measurements, hasSize(1));
        return measurements.getFirst();
    }

    private static class TestContext extends QueryCaptureContext {
        private final String index;
        private final SearchLoadMetrics load;
        private final Long timeRangeFrom;

        TestContext(
            String type,
            String index,
            @Nullable String opaqueId,
            long tookInNanos,
            @Nullable Exception error,
            @Nullable SearchLoadMetrics load,
            @Nullable Long timeRangeFrom
        ) {
            super(
                new Task(
                    1,
                    "transport",
                    "indices:data/read/search",
                    "",
                    TaskId.EMPTY_TASK_ID,
                    NOW,
                    0,
                    opaqueId == null ? Map.of() : Map.of(Task.X_OPAQUE_ID_HTTP_HEADER, opaqueId)
                ),
                type,
                tookInNanos,
                error
            );
            this.index = index;
            this.load = load;
            this.timeRangeFrom = timeRangeFrom;
        }

        @Override
        public Long getTimeRangeFromMillis() {
            return timeRangeFrom;
        }

        @Override
        public SearchLoadMetrics getSearchLoad() {
            return load;
        }

        @Override
        public String getQuery(ToXContent.Params params) {
            return "";
        }

        @Override
        public int getResultCount() {
            return 0;
        }

        @Override
        public String[] getIndices() {
            return new String[] { index };
        }
    }
}
