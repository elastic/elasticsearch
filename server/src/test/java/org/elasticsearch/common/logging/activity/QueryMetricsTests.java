/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.common.logging.activity;

import org.elasticsearch.common.logging.activity.QueryMetrics.Outcome;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;

import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.common.logging.activity.QueryMetrics.LANGUAGE_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.OUTCOME_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.TIME_RANGE_ATTRIBUTE;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class QueryMetricsTests extends ESTestCase {

    private final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
    private final QueryMetrics metrics = new QueryMetrics(meterRegistry);

    public void testSuccess() {
        String language = randomFrom("dsl", "esql");
        long tookMillis = randomLongBetween(0, 10_000);
        metrics.record(context(language), Map.of(TIME_RANGE_ATTRIBUTE, "1_hour"), Outcome.SUCCESS, TimeValue.timeValueMillis(tookMillis));

        Map<String, Object> attributes = Map.of(LANGUAGE_ATTRIBUTE, language, TIME_RANGE_ATTRIBUTE, "1_hour");
        assertThat(
            only(InstrumentType.LONG_HISTOGRAM, QueryMetrics.QUERY_DURATION),
            equalTo(new Measurement(tookMillis, attributes, false))
        );
        assertThat(
            only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL),
            equalTo(
                new Measurement(
                    1L,
                    Map.of(LANGUAGE_ATTRIBUTE, language, TIME_RANGE_ATTRIBUTE, "1_hour", OUTCOME_ATTRIBUTE, "success"),
                    false
                )
            )
        );
    }

    /** PromQL queries run through the ES|QL sink, as a language of their own. */
    public void testPromql() {
        metrics.record(context("promql"), Map.of(), Outcome.SUCCESS, TimeValue.ZERO);
        assertThat(only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL).attributes().get(LANGUAGE_ATTRIBUTE), equalTo("promql"));
        metrics.recordCost(context("promql"), new SearchLoadMetrics(3, 2, 1));
        assertThat(only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME).attributes().get(LANGUAGE_ATTRIBUTE), equalTo("promql"));
    }

    /** Only queries that returned results have a duration, as the others would bias the tail low. */
    public void testDurationOnlyOnSuccess() {
        for (Outcome outcome : new Outcome[] { Outcome.FAILED, Outcome.CANCELLED }) {
            metrics.record(context("dsl"), Map.of(), outcome, TimeValue.timeValueMillis(5));
            assertThat(
                only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL).attributes().get(OUTCOME_ATTRIBUTE),
                equalTo(outcome.name().toLowerCase(Locale.ROOT))
            );
            assertThat(meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_HISTOGRAM, QueryMetrics.QUERY_DURATION), empty());
            meterRegistry.getRecorder().resetCalls();
        }
    }

    /** A language supplies the attributes of its own metrics; the ones that this family does not declare are left out. */
    public void testUndeclaredAttributesAreLeftOut() {
        metrics.record(context("esql"), Map.of("es_esql_source_command", "FROM", "sort", "score"), Outcome.SUCCESS, TimeValue.ZERO);
        assertThat(
            only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL).attributes(),
            equalTo(Map.of(LANGUAGE_ATTRIBUTE, "esql", OUTCOME_ATTRIBUTE, "success"))
        );
    }

    /** A value that is not declared is recorded as {@code other}, so that a client cannot create series. */
    public void testUndeclaredValueIsOther() {
        metrics.record(context("dsl"), Map.of(TIME_RANGE_ATTRIBUTE, randomAlphaOfLength(10)), Outcome.SUCCESS, TimeValue.ZERO);
        assertThat(only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL).attributes().get(TIME_RANGE_ATTRIBUTE), equalTo("other"));
    }

    public void testCost() {
        var load = new SearchLoadMetrics(randomLongBetween(1, 1000), randomLongBetween(1, 1000), randomLongBetween(1, 1000));
        metrics.recordCost(context("esql", "r1;kibana:application:dashboards:d1;lens:lnsXY:l1"), load);

        Map<String, Object> attributes = Map.of(
            LANGUAGE_ATTRIBUTE,
            "esql",
            QueryMetrics.KIBANA_CONTEXT_ATTRIBUTE,
            "dashboards",
            QueryMetrics.KIBANA_LEAF_ATTRIBUTE,
            "lens"
        );
        assertThat(
            only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME),
            equalTo(new Measurement(load.loadNanos(), attributes, false))
        );
        assertThat(
            only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_CPU_TIME),
            equalTo(new Measurement(load.cpuNanos(), attributes, false))
        );
        assertThat(
            only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_WAIT_TIME),
            equalTo(new Measurement(load.waitingNanos(), attributes, false))
        );
    }

    public void testCostWithoutKibana() {
        metrics.recordCost(context("dsl"), new SearchLoadMetrics(3, 2, 1));
        assertThat(
            only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME).attributes(),
            equalTo(Map.of(LANGUAGE_ATTRIBUTE, "dsl"))
        );
    }

    /** A rule run is run by a task, which is not recorded; the rule is the widget. */
    public void testCostOfRule() {
        metrics.recordCost(
            context("esql", "r1;kibana:task%20manager:run%20alerting%3Asiem.queryRule:t;alert:execute%20siem.queryRule:r"),
            new SearchLoadMetrics(3, 2, 1)
        );
        Map<String, Object> attributes = only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME).attributes();
        assertThat(attributes.get(QueryMetrics.KIBANA_CONTEXT_ATTRIBUTE), equalTo("other"));
        assertThat(attributes.get(QueryMetrics.KIBANA_LEAF_ATTRIBUTE), equalTo("alert"));
    }

    /** Any client can send a Kibana context, so what Kibana does not send is not recorded. */
    public void testCostOfUnknownKibanaContext() {
        String name = randomAlphaOfLength(20);
        metrics.recordCost(context("dsl", "r1;kibana:application:" + name + ":1;" + name + ":x:2"), new SearchLoadMetrics(3, 2, 1));
        Map<String, Object> attributes = only(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME).attributes();
        assertThat(attributes.get(QueryMetrics.KIBANA_CONTEXT_ATTRIBUTE), equalTo("other"));
        assertThat(attributes.get(QueryMetrics.KIBANA_LEAF_ATTRIBUTE), equalTo("other"));
    }

    /** Each attribute multiplies the series that every node exports, so a new one has to fit the budget. */
    public void testSeriesBudget() {
        assertThat(QueryMetrics.ATTRIBUTES.series(), lessThanOrEqualTo(500L));
        assertThat(QueryMetrics.COST_ATTRIBUTES.series(), lessThanOrEqualTo(500L));
    }

    private Measurement only(InstrumentType type, String name) {
        var measurements = meterRegistry.getRecorder().getMeasurements(type, name);
        assertThat(measurements, hasSize(1));
        return measurements.getFirst();
    }

    private static QueryCaptureContext context(String language) {
        return context(language, null);
    }

    private static QueryCaptureContext context(String language, String opaqueId) {
        Map<String, String> headers = opaqueId == null ? Map.of() : Map.of(Task.X_OPAQUE_ID_HTTP_HEADER, opaqueId);
        return new QueryCaptureContext(new Task(1, "transport", "test", "", null, headers), language, 0) {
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
                return new String[] { "logs" };
            }
        };
    }
}
