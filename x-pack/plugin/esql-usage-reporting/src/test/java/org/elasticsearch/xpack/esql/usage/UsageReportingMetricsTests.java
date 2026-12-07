/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.test.ESTestCase;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.matchesPattern;

public class UsageReportingMetricsTests extends ESTestCase {

    private static final Instant NOW = Instant.parse("2026-12-02T10:00:00Z");
    private static final SourceIdentity IDENTITY = new SourceIdentity("node", "deployment", "cluster", "aws", "eu-west-1");

    private static UsageRecord record(String id, Instant usageTimestamp, long quantityMillis, UsageRecord.Exemption exemption) {
        return new UsageRecord(
            id,
            usageTimestamp,
            usageTimestamp,
            UsageTypes.EXTERNAL_SOURCES_CPU,
            quantityMillis,
            300,
            Map.of(),
            exemption,
            IDENTITY
        );
    }

    /** The APM registry rejects names that break these rules (see {@code MetricValidator}), and only fails when it runs. */
    public void testNamesFollowTheApmNamingRules() {
        Pattern metric = Pattern.compile(
            "es(\\.[a-z][a-z0-9_]{0,29}){1,8}\\.(total|current|ratio|status|usage|size|utilization|histogram|time|duration)"
        );
        for (String name : List.of(
            UsageReportingMetrics.REQUESTS_TOTAL,
            UsageReportingMetrics.ERRORS_TOTAL,
            UsageReportingMetrics.REQUEST_DURATION,
            UsageReportingMetrics.REQUEST_SIZE,
            UsageReportingMetrics.CYCLES_TOTAL,
            UsageReportingMetrics.RECORDS_SENT_TOTAL,
            UsageReportingMetrics.USAGE_SENT_MILLIS_TOTAL,
            UsageReportingMetrics.RECORDS_DROPPED_TOTAL,
            UsageReportingMetrics.RECORDS_PENDING,
            UsageReportingMetrics.RECORDS_PENDING_OLDEST_AGE,
            UsageReportingMetrics.CPU_NANOS_TOTAL
        )) {
            assertThat(name, matchesPattern(metric));
        }
        Pattern attribute = Pattern.compile("es(_[a-z][a-z0-9]{0,29}){2,8}");
        for (String name : List.of(
            UsageReportingMetrics.RESULT_ATTRIBUTE,
            UsageReportingMetrics.REASON_ATTRIBUTE,
            UsageReportingMetrics.OUTCOME_ATTRIBUTE,
            UsageReportingMetrics.STATUS_ATTRIBUTE
        )) {
            assertThat(name, matchesPattern(attribute));
        }
    }

    public void testRequestMetrics() {
        RecordedMetrics recorded = new RecordedMetrics(Clock.fixed(NOW, ZoneOffset.UTC));
        recorded.metrics.recordRequest(120);
        recorded.metrics.recordRequest(80);
        recorded.metrics.recordRequestDuration(7);
        recorded.metrics.recordRequestError("503");
        recorded.metrics.recordRequestError("503");
        recorded.metrics.recordRequestError("timeout");

        assertThat(recorded.counter(UsageReportingMetrics.REQUESTS_TOTAL), equalTo(2L));
        assertThat(recorded.histogram(UsageReportingMetrics.REQUEST_SIZE), containsInAnyOrder(120L, 80L));
        assertThat(recorded.histogram(UsageReportingMetrics.REQUEST_DURATION), containsInAnyOrder(7L));
        assertThat(
            recorded.counter(UsageReportingMetrics.ERRORS_TOTAL, Map.of(UsageReportingMetrics.STATUS_ATTRIBUTE, "503")),
            equalTo(2L)
        );
        assertThat(
            recorded.counter(UsageReportingMetrics.ERRORS_TOTAL, Map.of(UsageReportingMetrics.STATUS_ATTRIBUTE, "timeout")),
            equalTo(1L)
        );
    }

    /** The status attribute stays bounded whatever a server, or a proxy on the way, answers. */
    public void testStatusIsFoldedToABoundedSet() {
        assertThat(UsageReportingMetrics.canonicalStatus("403"), equalTo("403"));
        assertThat(UsageReportingMetrics.canonicalStatus("io"), equalTo("io"));
        assertThat(UsageReportingMetrics.canonicalStatus("timeout"), equalTo("timeout"));
        assertThat(UsageReportingMetrics.canonicalStatus("local"), equalTo("local"));
        assertThat(UsageReportingMetrics.canonicalStatus("something else"), equalTo("other"));
        assertThat(UsageReportingMetrics.canonicalStatus("12345"), equalTo("other"));
    }

    public void testSentRecordsAreCountedWithTheirQuantityByOutcome() {
        RecordedMetrics recorded = new RecordedMetrics(Clock.fixed(NOW, ZoneOffset.UTC));
        recorded.metrics.recordSent(
            List.of(
                record("a", NOW, 10, null),
                record("b", NOW, 5, new UsageRecord.Exemption("failed")),
                record("c", NOW, 1, new UsageRecord.Exemption("cancelled")),
                record("d", NOW, 20, null)
            )
        );
        recorded.metrics.recordSent(List.of());

        assertThat(recorded.counter(UsageReportingMetrics.RECORDS_SENT_TOTAL), equalTo(4L));
        assertThat(
            recorded.counter(UsageReportingMetrics.USAGE_SENT_MILLIS_TOTAL, Map.of(UsageReportingMetrics.OUTCOME_ATTRIBUTE, "success")),
            equalTo(30L)
        );
        assertThat(
            recorded.counter(UsageReportingMetrics.USAGE_SENT_MILLIS_TOTAL, Map.of(UsageReportingMetrics.OUTCOME_ATTRIBUTE, "failed")),
            equalTo(5L)
        );
        assertThat(
            recorded.counter(UsageReportingMetrics.USAGE_SENT_MILLIS_TOTAL, Map.of(UsageReportingMetrics.OUTCOME_ATTRIBUTE, "cancelled")),
            equalTo(1L)
        );
    }

    public void testCyclesAndDropsAreCountedByTheirClosedAttribute() {
        RecordedMetrics recorded = new RecordedMetrics(Clock.fixed(NOW, ZoneOffset.UTC));
        recorded.metrics.recordCycle(UsageReportingMetrics.CycleResult.OK);
        recorded.metrics.recordCycle(UsageReportingMetrics.CycleResult.OK);
        recorded.metrics.recordCycle(UsageReportingMetrics.CycleResult.SKIPPED);
        recorded.metrics.recordDropped(UsageReportingMetrics.DropReason.BOUND, 3);
        recorded.metrics.recordDropped(UsageReportingMetrics.DropReason.INVALID, 0);

        assertThat(recorded.counter(UsageReportingMetrics.CYCLES_TOTAL, Map.of(UsageReportingMetrics.RESULT_ATTRIBUTE, "ok")), equalTo(2L));
        assertThat(
            recorded.counter(UsageReportingMetrics.CYCLES_TOTAL, Map.of(UsageReportingMetrics.RESULT_ATTRIBUTE, "skipped")),
            equalTo(1L)
        );
        assertThat(
            recorded.counter(UsageReportingMetrics.RECORDS_DROPPED_TOTAL, Map.of(UsageReportingMetrics.REASON_ATTRIBUTE, "bound")),
            equalTo(3L)
        );
        assertThat(recorded.counter(UsageReportingMetrics.RECORDS_DROPPED_TOTAL), equalTo(3L));
    }

    public void testPendingGaugesReadTheStore() {
        RecordedMetrics recorded = new RecordedMetrics(Clock.fixed(NOW, ZoneOffset.UTC));
        UnboundedPendingStore store = new UnboundedPendingStore();
        recorded.metrics.observePending(store);

        assertThat(recorded.gauge(UsageReportingMetrics.RECORDS_PENDING), equalTo(0L));
        assertThat(recorded.gauge(UsageReportingMetrics.RECORDS_PENDING_OLDEST_AGE), equalTo(0L));

        store.add(List.of(record("new", NOW.minusSeconds(60), 1, null), record("old", NOW.minusSeconds(900), 1, null)));
        assertThat(recorded.gauge(UsageReportingMetrics.RECORDS_PENDING), equalTo(2L));
        assertThat(recorded.gauge(UsageReportingMetrics.RECORDS_PENDING_OLDEST_AGE), equalTo(900_000L));

        store.acknowledge(Set.of("old"));
        assertThat(recorded.gauge(UsageReportingMetrics.RECORDS_PENDING_OLDEST_AGE), equalTo(60_000L));
    }

    public void testCloseUnregistersTheAsynchronousInstrumentsAndIsIdempotent() {
        RecordedMetrics recorded = new RecordedMetrics(Clock.fixed(NOW, ZoneOffset.UTC));
        recorded.metrics.observePending(new UnboundedPendingStore());
        recorded.metrics.observeCpuNanos(outcome -> 0);
        assertThat(
            recorded.registeredAsync(),
            containsInAnyOrder(
                UsageReportingMetrics.RECORDS_PENDING,
                UsageReportingMetrics.RECORDS_PENDING_OLDEST_AGE,
                UsageReportingMetrics.CPU_NANOS_TOTAL
            )
        );

        recorded.metrics.close();
        recorded.metrics.close();

        assertThat(recorded.registeredAsync(), empty());
        // An instrument registered after the close is closed at once, so that a late registration cannot leak.
        recorded.metrics.observePending(new UnboundedPendingStore());
        assertThat(recorded.registeredAsync(), empty());
    }

    public void testNoopHolderRecordsNothingAndFailsNowhere() {
        UsageReportingMetrics.noop().recordRequest(1);
        UsageReportingMetrics.noop().recordRequestDuration(1);
        UsageReportingMetrics.noop().recordRequestError("500");
        UsageReportingMetrics.noop().recordCycle(UsageReportingMetrics.CycleResult.FAILED);
        UsageReportingMetrics.noop().recordDropped(UsageReportingMetrics.DropReason.CONFLICT, 1);
        UsageReportingMetrics.noop().observePending(new UnboundedPendingStore());
        UsageReportingMetrics.noop().observeCpuNanos(outcome -> 0);
    }

    /** A new kind of exemption must not make the delivered quantity silently stop counting. */
    public void testAnExemptionThatIsNotAnOutcomeIsCountedAsOther() {
        RecordedMetrics recorded = new RecordedMetrics(Clock.fixed(NOW, ZoneOffset.UTC));
        recorded.metrics.recordSent(List.of(record("a", NOW, 9, new UsageRecord.Exemption("quota_terminated"))));
        assertThat(
            recorded.counter(UsageReportingMetrics.USAGE_SENT_MILLIS_TOTAL, Map.of(UsageReportingMetrics.OUTCOME_ATTRIBUTE, "other")),
            equalTo(9L)
        );
    }
}
