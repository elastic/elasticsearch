/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

/**
 * The tests use {@link FakeStoreWriter}, a scripted stand-in for the call to the store: the real one needs a node with the store
 * plugin. It remembers the stored records by id, as the store deduplicates, so that a resend after a timeout that did write is
 * counted once.
 */
public class StoreUsagePublisherTests extends ESTestCase {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(7);
    private static final Instant NOW = Instant.parse("2026-12-09T10:00:00Z");

    private final FakeStoreWriter writer = new FakeStoreWriter();
    private final StoreUsagePublisher publisher = new StoreUsagePublisher(writer, TIMEOUT, "es-node-1", UsageReportingMetrics.noop());

    public void testRecordsAreConvertedWithANullInstanceGroupId() {
        UsageRecord record = record("es-node-1_usage_1", 1234, null);
        PublishResult result = publisher.publish(List.of(record));

        assertThat(result.acceptedIds(), equalTo(Set.of(record.id())));
        assertThat(result.failures(), empty());
        assertThat(writer.calls, hasSize(1));
        StoreWriter.StoreRecord written = writer.calls.get(0).get(0);
        assertThat(written.type(), equalTo(UsageTypes.EXTERNAL_SOURCES_CPU));
        assertThat(written.id(), equalTo("es-node-1_usage_1"));
        assertThat(written.usageTimestamp(), equalTo(NOW));
        assertThat(written.quantityMillis(), equalTo(1234L));
        assertThat(written.instanceGroupId(), nullValue());
        assertThat(writer.timeouts, contains(TIMEOUT));
    }

    public void testEmptyBatchWritesNothing() {
        PublishResult result = publisher.publish(List.of());
        assertThat(result.acceptedIds(), empty());
        assertThat(result.failures(), empty());
        assertThat(writer.calls, empty());
    }

    public void testExemptRecordsNeverReachTheWriterButAreAcknowledged() {
        UsageRecord billed = record("billed", 5, null);
        UsageRecord failed = record("failed", 6, new UsageRecord.Exemption("failed"));
        UsageRecord cancelled = record("cancelled", 7, new UsageRecord.Exemption("cancelled"));

        PublishResult result = publisher.publish(List.of(billed, failed, cancelled));

        assertThat(result.acceptedIds(), equalTo(Set.of("billed", "failed", "cancelled")));
        assertThat(writer.calls, hasSize(1));
        assertThat(writer.calls.get(0).stream().map(StoreWriter.StoreRecord::id).toList(), contains("billed"));

        writer.calls.clear();
        result = publisher.publish(List.of(failed, cancelled));
        assertThat(result.acceptedIds(), equalTo(Set.of("failed", "cancelled")));
        assertThat("a batch of exempt records is not written at all", writer.calls, empty());
    }

    public void testRetryLeavesTheWholeBatchPendingWithTheSameIds() {
        writer.script.add(StoreWriter.Outcome.RETRY);
        List<UsageRecord> batch = List.of(record("a", 1, null), record("b", 2, null));

        PublishResult result = publisher.publish(batch);

        assertThat(result.acceptedIds(), empty());
        assertWholeBatchRetryable(result);

        // The store opens: the same batch with the same ids is accepted.
        result = publisher.publish(batch);
        assertThat(result.acceptedIds(), equalTo(Set.of("a", "b")));
        assertThat(result.failures(), empty());
        assertThat(writer.calls.get(1).stream().map(StoreWriter.StoreRecord::id).toList(), contains("a", "b"));
        assertThat(writer.stored.keySet(), equalTo(Set.of("a", "b")));
    }

    public void testRetryOfBilledRecordsStillAcknowledgesTheExemptOnes() {
        writer.script.add(StoreWriter.Outcome.RETRY);
        PublishResult result = publisher.publish(List.of(record("a", 1, null), record("x", 2, new UsageRecord.Exemption("failed"))));
        assertThat(result.acceptedIds(), equalTo(Set.of("x")));
        assertWholeBatchRetryable(result);
    }

    public void testATimeoutThatDidWriteIsSafeToResend() {
        writer.script.add(new TimeoutException("no answer in time"));
        writer.writeBeforeFailing = true;
        List<UsageRecord> batch = List.of(record("a", 10, null));

        PublishResult result = publisher.publish(batch);
        assertWholeBatchRetryable(result);
        assertThat(result.failures().get(0).message(), containsString("TimeoutException"));

        result = publisher.publish(batch);
        assertThat(result.acceptedIds(), equalTo(Set.of("a")));
        assertThat("the store deduplicates by id: counted once", writer.stored.size(), equalTo(1));
        assertThat(writer.stored.get("a").quantityMillis(), equalTo(10L));
    }

    public void testAFailingCallIsRetryable() {
        writer.script.add(new IllegalStateException("boom"));
        PublishResult result = publisher.publish(List.of(record("a", 1, null)));
        assertThat(result.acceptedIds(), empty());
        assertWholeBatchRetryable(result);
        assertThat(result.failures().get(0).message(), containsString("boom"));
    }

    public void testAHeldBatchIsWarnedAboutOnceAndTheEndIsLogged() throws Exception {
        try (MockLog mockLog = MockLog.capture(StoreUsagePublisher.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "held",
                    StoreUsagePublisher.class.getCanonicalName(),
                    Level.WARN,
                    "usage-reporting batch-held: deployment=\"es-node-1\" detail=\"*\""
                )
            );
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "cleared",
                    StoreUsagePublisher.class.getCanonicalName(),
                    Level.INFO,
                    "usage-reporting batch-held-cleared: deployment=\"es-node-1\""
                )
            );
            // The first retry is the startup grace, the second warns, the third and fourth are the same problem repeated.
            WarningCounter warnings = new WarningCounter();
            mockLog.addExpectation(warnings);
            for (int i = 0; i < 4; i++) {
                writer.script.add(StoreWriter.Outcome.RETRY);
            }
            for (int i = 0; i < 5; i++) {
                publisher.publish(List.of(record("a", 1, null)));
            }
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testAFailingCallWarnsAtOnceEvenAtStartup() throws Exception {
        try (MockLog mockLog = MockLog.capture(StoreUsagePublisher.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "failure warns",
                    StoreUsagePublisher.class.getCanonicalName(),
                    Level.WARN,
                    "usage-reporting batch-held: deployment=\"es-node-1\" detail=\"writing to the usage store failed*\""
                )
            );
            writer.script.add(new IllegalStateException("boom"));
            publisher.publish(List.of(record("a", 1, null)));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** Counts the warnings of a held batch and requires exactly one: a repeated problem must not warn again. */
    private static final class WarningCounter implements MockLog.LoggingExpectation {
        private int warnings;

        @Override
        public void match(LogEvent event) {
            if (event.getLevel() == Level.WARN && event.getMessage().getFormattedMessage().startsWith("usage-reporting batch-held:")) {
                warnings++;
            }
        }

        @Override
        public void assertMatched() {
            assertThat(warnings, equalTo(1));
        }
    }

    public void testTimeoutsAndOtherFailuresAreCountedByKind() {
        RecordedMetrics recorded = new RecordedMetrics(Clock.systemUTC());
        StoreUsagePublisher counting = new StoreUsagePublisher(writer, TIMEOUT, "es-node-1", recorded.metrics);
        writer.script.add(new TimeoutException("a"));
        writer.script.add(new RuntimeException("wrapped", new ElasticsearchTimeoutException("b")));
        writer.script.add(new IllegalStateException("c"));
        writer.script.add(StoreWriter.Outcome.RETRY);
        writer.script.add(StoreWriter.Outcome.DONE);
        for (int i = 0; i < 5; i++) {
            counting.publish(List.of(record("a", 1, null)));
        }
        assertThat(
            recorded.counter(UsageReportingMetrics.ERRORS_TOTAL, Map.of(UsageReportingMetrics.STATUS_ATTRIBUTE, "timeout")),
            equalTo(2L)
        );
        assertThat(
            recorded.counter(UsageReportingMetrics.ERRORS_TOTAL, Map.of(UsageReportingMetrics.STATUS_ATTRIBUTE, "local")),
            equalTo(2L)
        );
        assertThat(recorded.counter(UsageReportingMetrics.REQUESTS_TOTAL), equalTo(5L));
        assertThat("one duration per call", recorded.histogram(UsageReportingMetrics.REQUEST_DURATION), hasSize(5));
    }

    public void testAnInterruptIsKeptAndTheBatchStaysPending() {
        writer.script.add(new InterruptedException("stop"));
        try {
            PublishResult result = publisher.publish(List.of(record("a", 1, null)));
            assertWholeBatchRetryable(result);
            assertTrue("the interrupt flag is kept", Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    public void testAStoreThatIsNotOpenYetGetsOneQuietCycleAtStartupOnly() throws Exception {
        String held = "usage-reporting batch-held: deployment=\"es-node-1\" detail=\"the usage store is not ready*\"";
        List<UsageRecord> batch = List.of(record("a", 1, null));
        try (MockLog mockLog = MockLog.capture(StoreUsagePublisher.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("quiet first", StoreUsagePublisher.class.getCanonicalName(), Level.WARN, held)
            );
            writer.script.add(StoreWriter.Outcome.RETRY);
            publisher.publish(batch);
            mockLog.assertAllExpectationsMatched();
        }
        try (MockLog mockLog = MockLog.capture(StoreUsagePublisher.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("second warns", StoreUsagePublisher.class.getCanonicalName(), Level.WARN, held)
            );
            writer.script.add(StoreWriter.Outcome.RETRY);
            assertWholeBatchRetryable(publisher.publish(batch));
            mockLog.assertAllExpectationsMatched();
        }
        // Once the store has accepted a batch, a closed store is not normal: no more grace, even for the first retry after that.
        StoreUsagePublisher opened = new StoreUsagePublisher(writer, TIMEOUT, "es-node-1", UsageReportingMetrics.noop());
        assertThat(opened.publish(batch).acceptedIds(), equalTo(Set.of("a")));
        try (MockLog mockLog = MockLog.capture(StoreUsagePublisher.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("warns at once", StoreUsagePublisher.class.getCanonicalName(), Level.WARN, held)
            );
            writer.script.add(StoreWriter.Outcome.RETRY);
            assertWholeBatchRetryable(opened.publish(batch));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testALongIdGoesThroughUnchanged() {
        // The store, not the publisher, enforces the length of an id (512 bytes with the type prefix): ids are never altered here.
        String id = "es-node-1_" + "x".repeat(300);
        PublishResult result = publisher.publish(List.of(record(id, 1, null)));
        assertThat(result.acceptedIds(), equalTo(Set.of(id)));
        assertThat(writer.calls.get(0).get(0).id(), equalTo(id));
    }

    private static void assertWholeBatchRetryable(PublishResult result) {
        assertThat(result.failures(), hasSize(1));
        PublishResult.Failure failure = result.failures().get(0);
        assertThat(failure.failureClass(), equalTo(PublishResult.FailureClass.RETRYABLE));
        assertThat("an empty set of ids means the whole batch", failure.recordIds(), empty());
    }

    private static UsageRecord record(String id, long quantityMillis, UsageRecord.Exemption exemption) {
        return new UsageRecord(
            id,
            NOW,
            NOW.plusSeconds(300),
            UsageTypes.EXTERNAL_SOURCES_CPU,
            quantityMillis,
            300,
            Map.of(),
            exemption,
            new SourceIdentity("node-1", "d", "c", "aws", "r")
        );
    }

    /**
     * Scripted answers, consumed in order: an {@link StoreWriter.Outcome} is returned and an {@link Exception} is thrown; once the
     * script is empty every write is {@link StoreWriter.Outcome#DONE}.
     */
    private static final class FakeStoreWriter implements StoreWriter {
        final List<List<StoreRecord>> calls = new ArrayList<>();
        final List<TimeValue> timeouts = new ArrayList<>();
        final List<Object> script = new ArrayList<>();
        final Map<String, StoreRecord> stored = new LinkedHashMap<>();
        boolean writeBeforeFailing;

        @Override
        public Outcome write(List<StoreRecord> records, TimeValue timeout) throws Exception {
            calls.add(List.copyOf(records));
            timeouts.add(timeout);
            Object next = script.isEmpty() ? Outcome.DONE : script.remove(0);
            if (next instanceof Exception e) {
                if (writeBeforeFailing) {
                    records.forEach(r -> stored.putIfAbsent(r.id(), r));
                }
                throw e;
            }
            Outcome outcome = (Outcome) next;
            if (outcome == Outcome.DONE) {
                records.forEach(r -> stored.putIfAbsent(r.id(), r));
            }
            return outcome;
        }
    }
}
