/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener.Outcome;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * Drives {@link ScheduledUsageReporter} with the simple {@link UnboundedPendingStore} (and the real {@link BoundedPendingStore} where the
 * bound matters), a clock backed by a {@link DeterministicTaskQueue}, and small scripted implementations of the accumulator, the
 * builder and the publisher, so that every failure of a piece can be scripted. A few tests use the real {@link AtomicUsageAccumulator},
 * {@link HostedUsageRecordBuilder} and {@link BoundedPendingStore} instead, to check what a record really carries.
 */
public class ScheduledUsageReporterTests extends ESTestCase {

    private static final Instant START = Instant.parse("2026-11-23T10:03:20Z");
    private static final SourceIdentity IDENTITY = new SourceIdentity("node", "deployment", "cluster", "aws", "eu-west-1");

    private final DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
    private final Clock clock = new Clock() {
        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return START.plusMillis(taskQueue.getCurrentTimeMillis() - clockLagMillis);
        }
    };

    /** How far the clock is behind the timers, to make a timer fire before its boundary as seen by the clock. */
    private long clockLagMillis;

    /** Returns a snapshot with usage, or an empty one, and records the time of every drain. */
    private static class ScriptedAccumulator implements UsageAccumulator {
        final List<Instant> drains = new ArrayList<>();
        boolean hasUsage = true;
        /** When set, returned by the next drain instead of the usual snapshot. */
        Map<Outcome, CpuComponents> nextUsage;
        RuntimeException failure;

        @Override
        public void record(Outcome outcome, Map<String, Long> metrics) {
            throw new AssertionError("the reporter never records");
        }

        @Override
        public UsageSnapshot drain(Instant drainTime) {
            drains.add(drainTime);
            if (failure != null) {
                throw failure;
            }
            Map<Outcome, CpuComponents> usage = hasUsage ? Map.of(Outcome.SUCCESS, new CpuComponents(0, 0, 2_000_000, 0)) : Map.of();
            if (nextUsage != null) {
                usage = nextUsage;
                nextUsage = null;
            }
            return new UsageSnapshot(drainTime, usage);
        }
    }

    /**
     * Builds {@link #recordsPerSnapshot} records per snapshot with usage, with ids that depend only on the drain time, like the real
     * builder, which is also the one that decides that a snapshot has no usage. Records the period of every call.
     */
    private static class ScriptedBuilder implements UsageRecordBuilder {
        final List<Duration> periods = new ArrayList<>();
        int recordsPerSnapshot = 1;
        RuntimeException failure;

        @Override
        public List<UsageRecord> build(UsageSnapshot snapshot, SourceIdentity identity, Duration period, Instant creationTime) {
            periods.add(period);
            if (failure != null) {
                throw failure;
            }
            List<UsageRecord> records = new ArrayList<>();
            if (snapshot.byOutcome().isEmpty()) {
                return records;
            }
            for (int i = 0; i < recordsPerSnapshot; i++) {
                records.add(
                    new UsageRecord(
                        "es-" + identity.nodeId() + "_" + snapshot.drainTime() + "_" + i,
                        snapshot.drainTime(),
                        creationTime,
                        UsageTypes.EXTERNAL_SOURCES_CPU,
                        2,
                        period.toSeconds(),
                        Map.of(),
                        null,
                        identity
                    )
                );
            }
            return records;
        }
    }

    /** A store that can fail to add, to check that the reporter goes on publishing what is pending. */
    private static class FailingAddStore implements PendingStore {
        private final UnboundedPendingStore delegate = new UnboundedPendingStore();
        boolean failAdd;

        @Override
        public void add(List<UsageRecord> records) {
            if (failAdd) {
                throw new IllegalStateException("add failed");
            }
            delegate.add(records);
        }

        @Override
        public List<UsageRecord> next(int max) {
            return delegate.next(max);
        }

        @Override
        public void acknowledge(Set<String> ids) {
            delegate.acknowledge(ids);
        }

        @Override
        public void drop(Set<String> ids, String reason) {
            delegate.drop(ids, reason);
        }

        @Override
        public int size() {
            return delegate.size();
        }

        @Override
        public java.util.Optional<Instant> oldestUsageTimestamp() {
            return delegate.oldestUsageTimestamp();
        }
    }

    /** Answers every batch with the next function of the script, or with an acceptance of the whole batch when there is none. */
    private static class ScriptedPublisher implements UsagePublisher {
        final List<List<String>> batches = new ArrayList<>();
        final List<UsageRecord> published = new ArrayList<>();
        final List<Function<List<UsageRecord>, PublishResult>> script = new ArrayList<>();
        RuntimeException failure;
        boolean closed;

        @Override
        public PublishResult publish(List<UsageRecord> records) {
            batches.add(records.stream().map(UsageRecord::id).toList());
            published.addAll(records);
            if (failure != null) {
                throw failure;
            }
            if (script.isEmpty() == false) {
                return script.remove(0).apply(records);
            }
            return accepted(records);
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private final ScriptedAccumulator accumulator = new ScriptedAccumulator();
    private final ScriptedBuilder builder = new ScriptedBuilder();
    private final ScriptedPublisher publisher = new ScriptedPublisher();
    private final UnboundedPendingStore store = new UnboundedPendingStore();
    private final RecordedMetrics recorded = new RecordedMetrics(clock);

    private ScheduledUsageReporter reporter(int batchSize) {
        return reporter(batchSize, "1s");
    }

    private ScheduledUsageReporter reporter(int batchSize, String requestTimeout) {
        return reporter(batchSize, requestTimeout, store);
    }

    private ScheduledUsageReporter reporter(int batchSize, String requestTimeout, PendingStore pendingStore) {
        return reporter(accumulator, builder, batchSize, requestTimeout, pendingStore);
    }

    private ScheduledUsageReporter reporter(
        UsageAccumulator accumulator,
        UsageRecordBuilder builder,
        int batchSize,
        String requestTimeout,
        PendingStore pendingStore
    ) {
        Settings settings = Settings.builder()
            .put(UsageReportingSettings.PERIOD.getKey(), "5m")
            .put(UsageReportingSettings.BATCH_SIZE.getKey(), batchSize)
            .put(UsageReportingSettings.REQUEST_TIMEOUT.getKey(), requestTimeout)
            .build();
        return new ScheduledUsageReporter(
            UsageReportingSettings.of(settings),
            accumulator,
            builder,
            pendingStore,
            publisher,
            IDENTITY,
            taskQueue.getThreadPool(),
            clock,
            // The deadline of the final flush follows the task queue, so that a test moves it without real time.
            () -> TimeUnit.MILLISECONDS.toNanos(taskQueue.getCurrentTimeMillis()),
            recorded.metrics
        );
    }

    /** Puts records in the store as a previous cycle that could not publish them would have. */
    private void addPending(int count) {
        store.add(pendingRecords(count));
    }

    private List<UsageRecord> pendingRecords(int count) {
        builder.recordsPerSnapshot = count;
        Instant time = at("2026-11-23T10:00:00Z");
        UsageSnapshot snapshot = new UsageSnapshot(time, Map.of(Outcome.SUCCESS, new CpuComponents(0, 0, 2_000_000, 0)));
        return builder.build(snapshot, IDENTITY, Duration.ofMinutes(5), time);
    }

    private static PublishResult accepted(List<UsageRecord> records) {
        return new PublishResult(Set.copyOf(records.stream().map(UsageRecord::id).toList()), List.of());
    }

    private static PublishResult failed(PublishResult.FailureClass failureClass, Set<String> ids) {
        return new PublishResult(Set.of(), List.of(new PublishResult.Failure(ids, failureClass, "failed")));
    }

    private void runUntil(String instant) {
        taskQueue.runTasksUpToTimeInOrder(Instant.parse(instant).toEpochMilli() - START.toEpochMilli());
    }

    /** The lag that makes the clock read {@code instant} now. */
    private long clockLagFor(String instant) {
        return START.toEpochMilli() + taskQueue.getCurrentTimeMillis() - Instant.parse(instant).toEpochMilli();
    }

    private static Instant at(String instant) {
        return Instant.parse(instant);
    }

    public void testNextBoundaryIsStrictlyAfter() {
        Duration period = Duration.ofMinutes(5);
        assertThat(ScheduledUsageReporter.nextBoundary(at("2026-11-23T10:03:20Z"), period), equalTo(at("2026-11-23T10:05:00Z")));
        assertThat(ScheduledUsageReporter.nextBoundary(at("2026-11-23T10:05:00Z"), period), equalTo(at("2026-11-23T10:10:00Z")));
        assertThat(ScheduledUsageReporter.nextBoundary(at("2026-11-23T10:04:59.999Z"), period), equalTo(at("2026-11-23T10:05:00Z")));
        assertThat(ScheduledUsageReporter.nextBoundary(at("2026-11-23T10:59:00Z"), period), equalTo(at("2026-11-23T11:00:00Z")));
    }

    public void testTicksAreAlignedToTheBoundariesOfThePeriod() {
        ScheduledUsageReporter reporter = reporter(10);
        reporter.start();

        runUntil("2026-11-23T10:04:59Z");
        assertThat(accumulator.drains, empty());

        runUntil("2026-11-23T10:20:00Z");
        assertThat(
            accumulator.drains,
            contains(at("2026-11-23T10:05:00Z"), at("2026-11-23T10:10:00Z"), at("2026-11-23T10:15:00Z"), at("2026-11-23T10:20:00Z"))
        );
        assertThat(reporter.recordsSent(), equalTo(4L));
        assertThat(reporter.recordsPending(), equalTo(0));
    }

    public void testThePeriodOfTheRecordsIsTheWindowSinceThePreviousDrain() {
        ScheduledUsageReporter reporter = reporter(10); // created at 10:03:20, when the accumulator starts

        reporter.tick(at("2026-11-23T10:05:00Z"));
        reporter.tick(at("2026-11-23T10:10:00Z"));
        reporter.tick(at("2026-11-23T10:25:00Z")); // the cycles of 10:15 and 10:20 did not run

        assertThat(builder.periods, contains(Duration.ofSeconds(100), Duration.ofMinutes(5), Duration.ofMinutes(15)));
    }

    public void testDrainsLessThanASecondAfterThePreviousOneGetLaterDrainTimesAndDistinctIds() {
        ScheduledUsageReporter reporter = reporter(10);

        reporter.tick(at("2026-11-23T10:05:00Z"));
        reporter.tick(at("2026-11-23T10:05:00Z")); // the same instant
        reporter.tick(at("2026-11-23T10:04:00Z")); // the clock went back
        reporter.tick(at("2026-11-23T10:05:02.999Z")); // later, but in the second of the previous drain
        reporter.tick(at("2026-11-23T10:05:04Z")); // a whole second after the previous one: not moved

        // The ids have the drain time to the second, so drain times are at least a second apart.
        assertThat(
            accumulator.drains,
            contains(
                at("2026-11-23T10:05:00Z"),
                at("2026-11-23T10:05:01Z"),
                at("2026-11-23T10:05:02Z"),
                at("2026-11-23T10:05:03Z"),
                at("2026-11-23T10:05:04Z")
            )
        );
        assertThat(publisher.batches.stream().flatMap(List::stream).distinct().count(), equalTo(5L));
        assertThat(reporter.recordsSent(), equalTo(5L));
        assertThat(
            builder.periods,
            contains(Duration.ofSeconds(100), Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofSeconds(1))
        );
    }

    /** A final flush just after midnight of the first of a month covers its own minute and is not stamped in the previous month. */
    public void testTheFinalDrainCoversOnlyTheWindowSinceTheLastTick() {
        clockLagMillis = clockLagFor("2026-11-30T23:55:00Z");
        ScheduledUsageReporter reporter = reporter(10); // created at 23:55:00, when the accumulator starts

        reporter.tick(at("2026-12-01T00:00:00Z"));
        clockLagMillis = clockLagFor("2026-12-01T00:01:00Z");
        reporter.close();

        assertThat(accumulator.drains, contains(at("2026-12-01T00:00:00Z"), at("2026-12-01T00:01:00Z")));
        assertThat(builder.periods, contains(Duration.ofMinutes(5), Duration.ofSeconds(60)));
    }

    public void testAStoreThatFailsToAddDoesNotKeepATickFromPublishingThePendingRecords() {
        FailingAddStore failing = new FailingAddStore();
        failing.add(pendingRecords(1));
        failing.failAdd = true;
        ScheduledUsageReporter reporter = reporter(10, "1s", failing);

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "add failed",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting usage-lost: deployment=\"deployment\" type=\"es_esql_external_sources_cpu\" reason=\""
                        + "store_failure\" records=\"1\" quantity_ms=\"2\" window=\"*\" ids=\"*\" detail=\"*add failed\""
                )
            );
            reporter.tick(at("2026-11-23T10:05:00Z"));
            mockLog.assertAllExpectationsMatched();
        }

        assertThat(publisher.batches.size(), equalTo(1));
        assertThat(failing.size(), equalTo(0));
    }

    public void testAStoreThatFailsToAddDoesNotKeepCloseFromFlushingThePendingRecords() {
        FailingAddStore failing = new FailingAddStore();
        failing.add(pendingRecords(1));
        failing.failAdd = true;
        ScheduledUsageReporter reporter = reporter(10, "1s", failing);

        reporter.close();

        assertThat(publisher.batches.size(), equalTo(1));
        assertThat(failing.size(), equalTo(0));
    }

    /** The reporter with the real accumulator, builder and bounded store, which are what the plugin wires. */
    private ScheduledUsageReporter realReporter(AtomicUsageAccumulator real, BoundedPendingStore bounded) {
        return reporter(real, new HostedUsageRecordBuilder(Duration.ofMinutes(5)), 10, "1s", bounded);
    }

    /** A flush just after midnight of the first of a month: its record is stamped with its drain time, and says what window it covers. */
    public void testWithTheRealPiecesTheFinalDrainIsStampedWithItsDrainTimeAndCarriesItsWindow() {
        clockLagMillis = clockLagFor("2026-11-30T23:55:00Z");
        AtomicUsageAccumulator real = new AtomicUsageAccumulator();
        BoundedPendingStore bounded = new BoundedPendingStore(10);
        ScheduledUsageReporter reporter = realReporter(real, bounded);

        real.record(Outcome.SUCCESS, Map.of(QueryMetricsListener.CPU_NANOS, 5_000_000L));
        reporter.tick(at("2026-12-01T00:00:00Z"));
        real.record(Outcome.SUCCESS, Map.of(QueryMetricsListener.CPU_NANOS, 2_000_000L));
        clockLagMillis = clockLagFor("2026-12-01T00:01:00Z");
        reporter.close();

        assertThat(publisher.published.size(), equalTo(2));
        UsageRecord tick = publisher.published.get(0);
        assertThat(tick.id(), equalTo("es_esql_external_sources_cpu:node:deployment:2026-12-01T00:00:00Z"));
        assertThat(tick.usageTimestamp(), equalTo(at("2026-12-01T00:00:00Z")));
        assertThat(tick.periodSeconds(), equalTo(300L));
        assertThat(tick.metadata().get("period_start"), equalTo("2026-11-30T23:55:00.000Z"));
        assertThat(tick.metadata().get("window_seconds"), equalTo("300"));
        assertThat(tick.quantityMillis(), equalTo(5L));
        UsageRecord last = publisher.published.get(1);
        assertThat(last.id(), equalTo("es_esql_external_sources_cpu:node:deployment:2026-12-01T00:01:00Z"));
        assertThat(last.usageTimestamp(), equalTo(at("2026-12-01T00:01:00Z")));
        // the configured period, whatever the window; the real one is in the metadata
        assertThat(last.periodSeconds(), equalTo(300L));
        assertThat(last.metadata().get("period_start"), equalTo("2026-12-01T00:00:00.000Z"));
        assertThat(last.metadata().get("window_seconds"), equalTo("60"));
        assertThat(last.quantityMillis(), equalTo(2L));
        assertThat(bounded.size(), equalTo(0));
    }

    /** The final drain right after a tick gets the next second, so the real ids differ and the store drops nothing. */
    public void testWithTheRealPiecesAFinalDrainAtTheInstantOfATickKeepsBothRecords() {
        AtomicUsageAccumulator real = new AtomicUsageAccumulator();
        BoundedPendingStore bounded = new BoundedPendingStore(10);
        ScheduledUsageReporter reporter = realReporter(real, bounded);

        real.record(Outcome.SUCCESS, Map.of(QueryMetricsListener.CPU_NANOS, 5_000_000L));
        reporter.tick(at("2026-11-23T10:05:00Z"));
        real.record(Outcome.SUCCESS, Map.of(QueryMetricsListener.CPU_NANOS, 3_000_000L));
        clockLagMillis = clockLagFor("2026-11-23T10:05:00Z");
        try (MockLog mockLog = MockLog.capture(BoundedPendingStore.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no loss", BoundedPendingStore.class.getCanonicalName(), Level.ERROR, "*")
            );
            reporter.close();
            mockLog.assertAllExpectationsMatched();
        }

        assertThat(publisher.published.stream().map(UsageRecord::id).distinct().count(), equalTo(2L));
        assertThat(publisher.published.stream().mapToLong(UsageRecord::quantityMillis).sum(), equalTo(8L));
        assertThat(bounded.droppedCount(), equalTo(0L));
    }

    /**
     * A drain less than a second after the start is moved to a whole second, so its window is a second and its usage is not lost; the
     * period_seconds is the configured one, as for every record.
     */
    public void testWithTheRealPiecesAWindowUnderOneSecondIsMovedToASecond() {
        AtomicUsageAccumulator real = new AtomicUsageAccumulator();
        BoundedPendingStore bounded = new BoundedPendingStore(10);
        ScheduledUsageReporter reporter = realReporter(real, bounded); // created at 10:03:20.000

        real.record(Outcome.SUCCESS, Map.of(QueryMetricsListener.CPU_NANOS, 3_000_000L));
        reporter.tick(at("2026-11-23T10:03:20.500Z"));

        assertThat(publisher.published.size(), equalTo(1));
        assertThat(publisher.published.get(0).periodSeconds(), equalTo(300L));
        assertThat(publisher.published.get(0).metadata().get("window_seconds"), equalTo("1"));
        assertThat(publisher.published.get(0).quantityMillis(), equalTo(3L));
        assertThat(publisher.published.get(0).usageTimestamp(), equalTo(at("2026-11-23T10:03:21Z")));
    }

    /** Two ticks in the same second would have the same id, the second would be taken for a retry and lost. */
    public void testWithTheRealPiecesTwoDrainsInTheSameSecondKeepBothRecords() {
        AtomicUsageAccumulator real = new AtomicUsageAccumulator();
        BoundedPendingStore bounded = new BoundedPendingStore(10);
        ScheduledUsageReporter reporter = realReporter(real, bounded);

        real.record(Outcome.SUCCESS, Map.of(QueryMetricsListener.CPU_NANOS, 5_000_000L));
        reporter.tick(at("2026-11-23T10:05:00.100Z"));
        real.record(Outcome.SUCCESS, Map.of(QueryMetricsListener.CPU_NANOS, 3_000_000L));
        reporter.tick(at("2026-11-23T10:05:00.900Z"));

        assertThat(
            publisher.published.stream().map(UsageRecord::id).toList(),
            contains(
                "es_esql_external_sources_cpu:node:deployment:2026-11-23T10:05:00Z",
                "es_esql_external_sources_cpu:node:deployment:2026-11-23T10:05:01Z"
            )
        );
        assertThat(publisher.published.stream().mapToLong(UsageRecord::quantityMillis).sum(), equalTo(8L));
        assertThat(bounded.droppedCount(), equalTo(0L));
    }

    public void testTheFinalDrainDoesNotShareAnIdWithATickAtTheSameInstant() {
        ScheduledUsageReporter reporter = reporter(10);
        reporter.tick(at("2026-11-23T10:05:00Z"));
        clockLagMillis = clockLagFor("2026-11-23T10:05:00Z");

        reporter.close();

        assertThat(accumulator.drains, contains(at("2026-11-23T10:05:00Z"), at("2026-11-23T10:05:01Z")));
        assertThat(publisher.batches.stream().flatMap(List::stream).distinct().count(), equalTo(2L));
        assertThat(reporter.recordsSent(), equalTo(2L));
    }

    public void testTheWindowDoesNotMoveWhenTheDrainFails() {
        ScheduledUsageReporter reporter = reporter(10);
        accumulator.failure = new IllegalStateException("boom");
        reporter.tick(at("2026-11-23T10:05:00Z"));
        accumulator.failure = null;

        reporter.tick(at("2026-11-23T10:10:00Z"));

        // The failed drain did not reset the sums, so the next one covers both windows.
        assertThat(builder.periods, contains(Duration.ofMinutes(6).plusSeconds(40)));
    }

    public void testTheWindowMovesWhenTheBuilderFails() {
        ScheduledUsageReporter reporter = reporter(10);
        builder.failure = new IllegalStateException("boom");
        reporter.tick(at("2026-11-23T10:05:00Z"));
        builder.failure = null;
        builder.periods.clear();

        reporter.tick(at("2026-11-23T10:10:00Z"));

        // The usage of the failed window was drained and is lost, so the next record must not claim it.
        assertThat(builder.periods, contains(Duration.ofMinutes(5)));
    }

    public void testTheBuilderDecidesWhetherASnapshotHasUsage() {
        ScheduledUsageReporter reporter = reporter(10);
        // A negative component counts as zero when the components are added, so this snapshot has 2 ms of usage: the reporter hands
        // every drained snapshot to the builder, which alone decides whether it holds usage.
        accumulator.nextUsage = Map.of(Outcome.SUCCESS, new CpuComponents(-2_000_000, 0, 2_000_000, 0));

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(builder.periods.size(), equalTo(1));
        assertThat(reporter.recordsSent(), equalTo(1L));
    }

    public void testAPeriodWithoutUsagePublishesNothing() {
        accumulator.hasUsage = false;
        ScheduledUsageReporter reporter = reporter(10);

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(accumulator.drains, contains(at("2026-11-23T10:05:00Z")));
        assertThat(publisher.batches, empty());
        assertThat(reporter.recordsSent(), equalTo(0L));
    }

    public void testRecordsArePublishedInBatches() {
        builder.recordsPerSnapshot = 5;
        ScheduledUsageReporter reporter = reporter(2);

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(publisher.batches.stream().map(List::size).toList(), contains(2, 2, 1));
        assertThat(reporter.recordsSent(), equalTo(5L));
        assertThat(store.size(), equalTo(0));
    }

    public void testOnlyAcceptedRecordsAreAcknowledged() {
        builder.recordsPerSnapshot = 3;
        ScheduledUsageReporter reporter = reporter(10);
        publisher.script.add(records -> {
            Set<String> accepted = Set.of(records.get(0).id());
            Set<String> retry = Set.of(records.get(1).id(), records.get(2).id());
            return new PublishResult(
                accepted,
                List.of(new PublishResult.Failure(retry, PublishResult.FailureClass.RETRYABLE, "unavailable"))
            );
        });

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(reporter.recordsSent(), equalTo(1L));
        assertThat(
            store.next(10).stream().map(UsageRecord::id).toList(),
            contains("es-node_2026-11-23T10:05:00Z_1", "es-node_2026-11-23T10:05:00Z_2")
        );
    }

    public void testInvalidRecordsAreDroppedAndTheCycleContinues() {
        builder.recordsPerSnapshot = 3;
        ScheduledUsageReporter reporter = reporter(2);
        publisher.script.add(records -> failed(PublishResult.FailureClass.INVALID, Set.of(records.get(0).id())));

        reporter.tick(at("2026-11-23T10:05:00Z"));

        // The first batch [0, 1] loses record 0 for good; record 1 was not answered, so it is in the second batch [1, 2].
        assertThat(publisher.batches.size(), equalTo(2));
        assertThat(store.size(), equalTo(0));
        assertThat(reporter.recordsSent(), equalTo(2L));
    }

    public void testInvalidWithoutIdsDropsTheWholeBatch() {
        builder.recordsPerSnapshot = 2;
        ScheduledUsageReporter reporter = reporter(10);
        publisher.script.add(records -> failed(PublishResult.FailureClass.INVALID, Set.of()));

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(publisher.batches.size(), equalTo(1));
        assertThat(store.size(), equalTo(0));
        assertThat(reporter.recordsSent(), equalTo(0L));
    }

    public void testRetryableAndAuthFailuresStayPendingAndStopTheCycle() {
        for (PublishResult.FailureClass failureClass : List.of(PublishResult.FailureClass.RETRYABLE, PublishResult.FailureClass.AUTH)) {
            UnboundedPendingStore pending = new UnboundedPendingStore();
            ScriptedPublisher failing = new ScriptedPublisher();
            // The first record is accepted, so the batch makes progress: only the failure can stop the cycle.
            failing.script.add(
                records -> new PublishResult(
                    Set.of(records.get(0).id()),
                    List.of(new PublishResult.Failure(Set.of(), failureClass, "failed"))
                )
            );
            builder.recordsPerSnapshot = 3;
            ScheduledUsageReporter reporter = new ScheduledUsageReporter(
                UsageReportingSettings.of(Settings.builder().put(UsageReportingSettings.BATCH_SIZE.getKey(), 1).build()),
                accumulator,
                builder,
                pending,
                failing,
                IDENTITY,
                taskQueue.getThreadPool(),
                clock
            );

            reporter.tick(at("2026-11-23T10:05:00Z"));

            assertThat(failureClass.name(), failing.batches.size(), equalTo(1));
            assertThat(failureClass.name(), pending.size(), equalTo(2));
        }
    }

    public void testPendingRecordsAreSentAgainWithTheSameIdsOnTheNextTick() {
        ScheduledUsageReporter reporter = reporter(10);
        publisher.script.add(records -> failed(PublishResult.FailureClass.RETRYABLE, Set.of()));

        reporter.tick(at("2026-11-23T10:05:00Z"));
        reporter.tick(at("2026-11-23T10:10:00Z"));

        assertThat(publisher.batches.get(0), contains("es-node_2026-11-23T10:05:00Z_0"));
        assertThat(publisher.batches.get(1), contains("es-node_2026-11-23T10:05:00Z_0", "es-node_2026-11-23T10:10:00Z_0"));
        assertThat(store.size(), equalTo(0));
        assertThat(reporter.recordsSent(), equalTo(2L));
    }

    public void testAPublisherThatAcceptsNothingDoesNotLoop() {
        builder.recordsPerSnapshot = 3;
        ScheduledUsageReporter reporter = reporter(1);
        publisher.script.add(records -> PublishResult.empty());

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(publisher.batches.size(), equalTo(1));
        assertThat(store.size(), equalTo(3));
    }

    public void testAFailingBuilderDoesNotStopTheScheduleNorThePublicationOfPendingRecords() {
        ScheduledUsageReporter reporter = reporter(10);
        publisher.script.add(records -> failed(PublishResult.FailureClass.RETRYABLE, Set.of()));
        reporter.start();
        runUntil("2026-11-23T10:05:00Z");
        assertThat(store.size(), equalTo(1));

        builder.failure = new IllegalStateException("boom");
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "build failure",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting usage-lost: deployment=\"deployment\" type=\"es_esql_external_sources_cpu\" reason=\""
                        + "build_failed\" records=\"0\" quantity_ms=\"*\" window=\"*\" ids=\"none\" detail=\"*\""
                )
            );
            runUntil("2026-11-23T10:10:00Z");
            mockLog.assertAllExpectationsMatched();
        }
        // The record that was pending is published although the builder failed in the same cycle.
        assertThat(store.size(), equalTo(0));

        builder.failure = null;
        runUntil("2026-11-23T10:15:00Z");
        assertThat(accumulator.drains.size(), equalTo(3));
        assertThat(reporter.recordsSent(), equalTo(2L));
    }

    public void testAFailingPublisherOrAccumulatorDoesNotStopTheSchedule() {
        ScheduledUsageReporter reporter = reporter(10);
        reporter.start();

        publisher.failure = new IllegalStateException("publisher boom");
        runUntil("2026-11-23T10:05:00Z");
        assertThat(store.size(), equalTo(1));

        publisher.failure = null;
        accumulator.failure = new IllegalStateException("accumulator boom");
        runUntil("2026-11-23T10:10:00Z");
        assertThat("the pending record is still published", store.size(), equalTo(0));

        accumulator.failure = null;
        runUntil("2026-11-23T10:15:00Z");
        assertThat(accumulator.drains.size(), equalTo(3));
        assertThat(reporter.recordsSent(), equalTo(2L));
    }

    public void testEveryBoundaryIsTickedExactlyOnce() {
        ScheduledUsageReporter reporter = reporter(10);
        reporter.start();

        runUntil("2026-11-23T10:30:00Z");

        assertThat(accumulator.drains.size(), equalTo(6));
        assertThat(accumulator.drains.stream().distinct().count(), equalTo(6L));
    }

    public void testACycleThatIsStillRunningIsNotStartedAgain() {
        ScheduledUsageReporter reporter = reporter(10);
        publisher.script.add(records -> {
            reporter.tick(at("2026-11-23T10:10:00Z"));
            return accepted(records);
        });

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(reporter.ticksSkipped(), equalTo(1L));
        assertThat(accumulator.drains, contains(at("2026-11-23T10:05:00Z")));
    }

    public void testCloseDrainsTheLastWindowAndFlushesThenStopsTheSchedule() {
        ScheduledUsageReporter reporter = reporter(10);
        reporter.start();
        runUntil("2026-11-23T10:05:00Z");
        assertThat(accumulator.drains.size(), equalTo(1));
        publisher.script.add(records -> failed(PublishResult.FailureClass.RETRYABLE, Set.of()));
        runUntil("2026-11-23T10:10:00Z");
        assertThat(store.size(), equalTo(1));
        // Closes a few seconds after the tick, as in production.
        taskQueue.scheduleAt(Duration.ofSeconds(405).toMillis(), () -> {});
        runUntil("2026-11-23T10:10:05Z");

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no warning", ScheduledUsageReporter.class.getCanonicalName(), Level.WARN, "*")
            );
            reporter.close();
            mockLog.assertAllExpectationsMatched();
        }

        assertThat("the pending record and the last window are flushed", store.size(), equalTo(0));
        assertThat(
            "the last window is drained",
            accumulator.drains,
            contains(at("2026-11-23T10:05:00Z"), at("2026-11-23T10:10:00Z"), at("2026-11-23T10:10:05Z"))
        );
        assertThat("the record of the last window covers the five seconds", builder.periods.get(2), equalTo(Duration.ofSeconds(5)));
        // The store has room, so the pending record and the record of the last window go in the same batch, in one request.
        assertThat(
            publisher.batches.get(publisher.batches.size() - 1),
            contains("es-node_2026-11-23T10:10:00Z_0", "es-node_2026-11-23T10:10:05Z_0")
        );

        reporter.close(); // idempotent
        runUntil("2026-11-23T10:30:00Z");
        assertThat(accumulator.drains.size(), equalTo(3));
        assertThat(publisher.closed, equalTo(false));
    }

    public void testATimerThatFiresBeforeItsBoundaryDoesNotRepeatTheBoundary() {
        ScheduledUsageReporter reporter = reporter(10);
        reporter.start();
        clockLagMillis = 1; // the first timer fires 1 ms before its boundary as the clock sees it

        // One second more than the last boundary: the timers that follow the early one run 1 ms late. Without the guard in run(),
        // the early timer would be followed by another one for the same boundary, and the list below would have a repeated time.
        runUntil("2026-11-23T10:20:01Z");

        assertThat(
            accumulator.drains,
            contains(at("2026-11-23T10:05:00Z"), at("2026-11-23T10:10:00Z"), at("2026-11-23T10:15:00Z"), at("2026-11-23T10:20:00Z"))
        );
    }

    public void testAcceptedIdsOutsideTheBatchAreIgnored() {
        builder.recordsPerSnapshot = 3;
        ScheduledUsageReporter reporter = reporter(1);
        publisher.script.add(records -> new PublishResult(Set.of(records.get(0).id(), "es-node_2026-11-23T10:05:00Z_2"), List.of()));
        publisher.script.add(records -> failed(PublishResult.FailureClass.RETRYABLE, Set.of()));

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(reporter.recordsSent(), equalTo(1L));
        assertThat(
            store.next(10).stream().map(UsageRecord::id).toList(),
            contains("es-node_2026-11-23T10:05:00Z_1", "es-node_2026-11-23T10:05:00Z_2")
        );
    }

    /**
     * The deadline is measured with a clock that the reporter is given, which here follows the task queue: the first publish moves it
     * past the timeout, so that no real time is involved.
     */
    public void testCloseStopsStartingBatchesAfterTheTimeout() {
        ScheduledUsageReporter reporter = reporter(1, "1s");
        accumulator.hasUsage = false; // the final drain adds nothing, only the three pending records are left to publish
        addPending(3);
        publisher.script.add(records -> {
            taskQueue.scheduleAt(taskQueue.getCurrentTimeMillis() + 2000, () -> {});
            taskQueue.advanceTime();
            return accepted(records);
        });

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "usage may be lost",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting usage-lost: deployment=\"deployment\" type=\"es_esql_external_sources_cpu\" reason=\""
                        + "shutdown_pending\" records=\"2\" quantity_ms=\"*\" window=\"*\" ids=\"*\" "
                        + "detail=\"records are still pending after the final flush\""
                )
            );
            reporter.close();
            mockLog.assertAllExpectationsMatched();
        }
        assertThat(publisher.batches.size(), equalTo(1));
    }

    public void testStartingExactlyOnABoundaryWaitsOneFullPeriod() {
        // Moves the time to 10:05:00 with a task that does nothing: an empty queue does not advance by itself.
        taskQueue.scheduleAt(Duration.ofSeconds(100).toMillis(), () -> {});
        runUntil("2026-11-23T10:05:00Z");
        assertThat(clock.instant(), equalTo(at("2026-11-23T10:05:00Z")));
        ScheduledUsageReporter reporter = reporter(10);
        reporter.start();

        runUntil("2026-11-23T10:09:59Z");
        assertThat(accumulator.drains, empty());
        runUntil("2026-11-23T10:10:00Z");
        assertThat(accumulator.drains, contains(at("2026-11-23T10:10:00Z")));
    }

    public void testATickAfterCloseDoesNothing() {
        ScheduledUsageReporter reporter = reporter(10);
        reporter.close();
        int drains = accumulator.drains.size();
        publisher.batches.clear();

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(accumulator.drains.size(), equalTo(drains));
        assertThat(publisher.batches, empty());
    }

    public void testAuthFailuresAreLoggedAsWarnings() {
        ScheduledUsageReporter reporter = reporter(10);
        publisher.script.add(records -> failed(PublishResult.FailureClass.AUTH, Set.of()));

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "auth",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.WARN,
                    "usage-reporting refusal-started: deployment=\"deployment\" detail=\"failed\""
                )
            );
            reporter.tick(at("2026-11-23T10:05:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testInvalidIdsOfRecordsThatWereNotSentAreIgnored() {
        builder.recordsPerSnapshot = 3;
        ScheduledUsageReporter reporter = reporter(1);
        publisher.script.add(
            records -> failed(PublishResult.FailureClass.INVALID, Set.of(records.get(0).id(), "es-node_2026-11-23T10:05:00Z_2"))
        );
        publisher.script.add(records -> failed(PublishResult.FailureClass.RETRYABLE, Set.of()));

        reporter.tick(at("2026-11-23T10:05:00Z"));

        // Record 0 is dropped; record 2 was not in the batch, so it stays pending together with record 1.
        assertThat(
            store.next(10).stream().map(UsageRecord::id).toList(),
            contains("es-node_2026-11-23T10:05:00Z_1", "es-node_2026-11-23T10:05:00Z_2")
        );
    }

    public void testInvalidIdsOutsideTheBatchDropNothingAndStopTheCycle() {
        builder.recordsPerSnapshot = 3;
        ScheduledUsageReporter reporter = reporter(1);
        publisher.script.add(records -> failed(PublishResult.FailureClass.INVALID, Set.of("es-node_2026-11-23T10:05:00Z_2")));

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(publisher.batches.size(), equalTo(1));
        assertThat(store.size(), equalTo(3));
    }

    /**
     * The cycle that is running cannot be waited for from the same thread, so a publisher that calls {@code close()} stands for the
     * node stopping while the cycle is stuck in a request.
     */
    public void testCloseWarnsWhenARunningCycleDoesNotFinish() {
        ScheduledUsageReporter reporter = reporter(10, "1ms");
        publisher.script.add(records -> {
            try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "flush did not run",
                        ScheduledUsageReporter.class.getCanonicalName(),
                        Level.ERROR,
                        "usage-reporting usage-lost: deployment=\"deployment\" type=\"es_esql_external_sources_cpu\" reason=\""
                            + "flush_timeout\" records=\"*\" quantity_ms=\"*\" window=\"*\" ids=\"*\" "
                            + "detail=\"the cycle that was running did not finish, so the final flush did not run\""
                    )
                );
                reporter.close();
                mockLog.assertAllExpectationsMatched();
            }
            return accepted(records);
        });

        reporter.tick(at("2026-11-23T10:05:00Z"));
    }

    /** As above, the node stops while the cycle is in a request: the cycle must not start another batch once the close has begun. */
    public void testACycleStopsStartingBatchesOnceCloseHasBegun() {
        builder.recordsPerSnapshot = 3;
        ScheduledUsageReporter reporter = reporter(1, "1ms");
        publisher.script.add(records -> {
            reporter.close(); // cannot get the permit held by this cycle: it only marks the reporter as closed
            return accepted(records);
        });

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(publisher.batches.size(), equalTo(1));
        assertThat(store.size(), equalTo(2));
    }

    public void testCloseWarnsWhenTheFinalFlushFails() {
        ScheduledUsageReporter reporter = reporter(10);
        publisher.failure = new IllegalStateException("down");

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "usage may be lost",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting usage-lost: deployment=\"deployment\" type=\"es_esql_external_sources_cpu\" reason=\""
                        + "shutdown_pending\" records=\"1\" quantity_ms=\"2\" window=\"*\" ids=\"*\" "
                        + "detail=\"records are still pending after the final flush\""
                )
            );
            reporter.close();
            mockLog.assertAllExpectationsMatched();
        }
    }

    private long cycles(String result) {
        return recorded.counter(UsageReportingMetrics.CYCLES_TOTAL, Map.of(UsageReportingMetrics.RESULT_ATTRIBUTE, result));
    }

    public void testCyclesAreCountedByResult() {
        ScheduledUsageReporter reporter = reporter(10);
        reporter.tick(at("2026-11-23T10:05:00Z"));
        assertThat(cycles("ok"), equalTo(1L));

        publisher.script.add(records -> failed(PublishResult.FailureClass.RETRYABLE, Set.of()));
        reporter.tick(at("2026-11-23T10:10:00Z"));
        publisher.script.add(records -> failed(PublishResult.FailureClass.AUTH, Set.of()));
        reporter.tick(at("2026-11-23T10:15:00Z"));
        accumulator.failure = new IllegalStateException("drain failed");
        reporter.tick(at("2026-11-23T10:20:00Z"));
        accumulator.failure = null;
        builder.failure = new IllegalStateException("build failed");
        reporter.tick(at("2026-11-23T10:25:00Z"));
        builder.failure = null;
        publisher.failure = new IllegalStateException("publish failed");
        reporter.tick(at("2026-11-23T10:30:00Z"));

        assertThat(cycles("ok"), equalTo(1L));
        assertThat(cycles("failed"), equalTo(5L));
        assertThat(cycles("skipped"), equalTo(0L));
    }

    public void testASkippedCycleIsCounted() {
        ScheduledUsageReporter reporter = reporter(10);
        publisher.script.add(records -> {
            reporter.tick(at("2026-11-23T10:10:00Z"));
            return accepted(records);
        });

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(cycles("skipped"), equalTo(1L));
        assertThat(cycles("ok"), equalTo(1L));
    }

    public void testTheFinalFlushIsACycle() {
        ScheduledUsageReporter reporter = reporter(10);
        reporter.close();
        assertThat(cycles("ok"), equalTo(1L));
    }

    public void testAcceptedRecordsAreCountedWithTheirQuantity() {
        builder.recordsPerSnapshot = 3;
        ScheduledUsageReporter reporter = reporter(2);
        // The first record of the first batch is rejected for good: only what was accepted is sent.
        publisher.script.add(
            records -> new PublishResult(
                Set.of(records.get(1).id()),
                List.of(new PublishResult.Failure(Set.of(records.get(0).id()), PublishResult.FailureClass.INVALID, "bad"))
            )
        );

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(reporter.recordsSent(), equalTo(2L));
        assertThat(recorded.counter(UsageReportingMetrics.RECORDS_SENT_TOTAL), equalTo(2L));
        // The scripted builder gives each record a quantity of 2 ms.
        assertThat(
            recorded.counter(UsageReportingMetrics.USAGE_SENT_MILLIS_TOTAL, Map.of(UsageReportingMetrics.OUTCOME_ATTRIBUTE, "success")),
            equalTo(4L)
        );
    }

    public void testAStoreThatFailsToAddCountsTheLostRecords() {
        FailingAddStore failing = new FailingAddStore();
        failing.failAdd = true;
        builder.recordsPerSnapshot = 2;
        ScheduledUsageReporter reporter = reporter(10, "1s", failing);

        reporter.tick(at("2026-11-23T10:05:00Z"));

        assertThat(
            recorded.counter(UsageReportingMetrics.RECORDS_DROPPED_TOTAL, Map.of(UsageReportingMetrics.REASON_ATTRIBUTE, "store_failure")),
            equalTo(2L)
        );
        assertThat(cycles("failed"), equalTo(1L));
    }

    public void testARefusalThatLastsIsLoggedOnceAndTheEndOfItIsLoggedOnce() {
        ScheduledUsageReporter reporter = reporter(10);
        String logger = ScheduledUsageReporter.class.getCanonicalName();
        publisher.script.add(records -> failed(PublishResult.FailureClass.AUTH, Set.of()));
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "first refusal",
                    logger,
                    Level.WARN,
                    "usage-reporting refusal-started: deployment=\"deployment\" detail=\"failed\""
                )
            );
            reporter.tick(at("2026-11-23T10:05:00Z"));
            mockLog.assertAllExpectationsMatched();
        }

        publisher.script.add(records -> failed(PublishResult.FailureClass.AUTH, Set.of()));
        publisher.script.add(records -> failed(PublishResult.FailureClass.AUTH, Set.of()));
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("repeated refusal", logger, Level.WARN, "usage-reporting refusal-started*")
            );
            reporter.tick(at("2026-11-23T10:10:00Z"));
            reporter.tick(at("2026-11-23T10:15:00Z"));
            mockLog.assertAllExpectationsMatched();
        }

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "end of the refusal",
                    logger,
                    Level.INFO,
                    "usage-reporting refusal-cleared: deployment=\"deployment\""
                )
            );
            reporter.tick(at("2026-11-23T10:20:00Z"));
            reporter.tick(at("2026-11-23T10:25:00Z"));
            mockLog.assertAllExpectationsMatched();
        }

        publisher.script.add(records -> failed(PublishResult.FailureClass.AUTH, Set.of()));
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "refused again",
                    logger,
                    Level.WARN,
                    "usage-reporting refusal-started: deployment=\"deployment\" detail=\"failed\""
                )
            );
            reporter.tick(at("2026-11-23T10:30:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testTheFinalFlushLogsOneLineForTheRecordsThatAreLost() {
        ScheduledUsageReporter reporter = reporter(10);
        accumulator.hasUsage = false;
        addPending(2);
        publisher.failure = new IllegalStateException("down");
        String logger = ScheduledUsageReporter.class.getCanonicalName();
        List<String> ids = store.next(10).stream().map(UsageRecord::id).toList();

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "one line for both records",
                    logger,
                    Level.ERROR,
                    "usage-reporting usage-lost: deployment=\"deployment\" type=\"es_esql_external_sources_cpu\" reason=\""
                        + "shutdown_pending\" records=\"2\" quantity_ms=\"4\" window=\"2026-11-23T09:55:00Z/2026-11-23T10:00:00Z\" ids=\""
                        + String.join(",", ids)
                        + "\" detail=\"records are still pending after the final flush\""
                )
            );
            for (String id : ids) {
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation("no line for " + id, logger, Level.ERROR, "*ids=\"" + id + "\"*")
                );
            }
            reporter.close();
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testAFailedDrainIsLoggedWithTheDeploymentAndNothingIsLost() {
        ScheduledUsageReporter reporter = reporter(10);
        accumulator.failure = new IllegalStateException("boom");
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "drain failed",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.WARN,
                    "usage-reporting cycle-error: deployment=\"deployment\" stage=\"drain\" detail=\"nothing is "
                        + "lost, the next cycle covers "
                        + "both windows: java.lang.IllegalStateException: boom\""
                )
            );
            reporter.tick(at("2026-11-23T10:05:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testALostPeriodIsLoggedWithTheWindowAndTheUsageThatWasDrained() {
        ScheduledUsageReporter reporter = reporter(10);
        accumulator.nextUsage = Map.of(Outcome.SUCCESS, new CpuComponents(1, 2, 3, 4));
        builder.failure = new IllegalStateException("boom");
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "build failed",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting usage-lost: deployment=\"deployment\" type=\"es_esql_external_sources_cpu\" reason=\""
                        + "build_failed\" records=\"0\" quantity_ms=\"0\" "
                        + "window=\"2026-11-23T10:03:20Z/2026-11-23T10:05:00Z\" ids=\"none\" "
                        + "detail=\"drained nanoseconds by outcome {SUCCESS=10}: java.lang.IllegalStateException: boom\""
                )
            );
            reporter.tick(at("2026-11-23T10:05:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** Counts the events of a level that start with a text: {@link MockLog} says that an event was seen, not how often. */
    private static class LineCounter implements MockLog.LoggingExpectation {
        private final AtomicInteger count = new AtomicInteger();
        private final Level level;
        private final String prefix;
        private final int expected;

        LineCounter(Level level, String prefix, int expected) {
            this.level = level;
            this.prefix = prefix;
            this.expected = expected;
        }

        @Override
        public void match(LogEvent event) {
            if (event.getLevel() == level && event.getMessage().getFormattedMessage().startsWith(prefix)) {
                count.incrementAndGet();
            }
        }

        @Override
        public void assertMatched() {
            assertThat("lines starting with [" + prefix + "]", count.get(), equalTo(expected));
        }
    }

    private static final String SUMMARY_PREFIX = "usage-reporting summary: ";

    /** One summary per hour of the wall clock, by the first cycle of the hour, with the exact text that a rule matches; none in between. */
    public void testTheSummaryIsLoggedOncePerHourAndNotInBetween() {
        ScheduledUsageReporter reporter = reporter(10); // created at 10:03:20
        String logger = ScheduledUsageReporter.class.getCanonicalName();

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.INFO, SUMMARY_PREFIX, 0));
            for (int minute = 5; minute <= 55; minute += 5) {
                reporter.tick(at(String.format(Locale.ROOT, "2026-11-23T10:%02d:00Z", minute)));
            }
            mockLog.assertAllExpectationsMatched();
        }

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.INFO, SUMMARY_PREFIX, 1));
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "first summary",
                    logger,
                    Level.INFO,
                    "usage-reporting summary: deployment=\"deployment\" node=\"node\" interval_s=\"3400\" "
                        + "records_sent=\"12\" records_pending=\"0\" "
                        + "oldest_pending_age_ms=\"0\" records_dropped=\"0\" failed_cycles=\"0\" last_cycle=\"ok\" "
                        + "usage_recorded_ms=\"0\" usage_sent_ms=\"24\""
                )
            );
            reporter.tick(at("2026-11-23T11:00:00Z"));
            mockLog.assertAllExpectationsMatched();
        }

        // The counts of records are since the previous summary, the interval is the time since it.
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.INFO, SUMMARY_PREFIX, 1));
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "second summary",
                    logger,
                    Level.INFO,
                    "usage-reporting summary: deployment=\"deployment\" node=\"node\" interval_s=\"3600\" "
                        + "records_sent=\"12\" records_pending=\"0\" "
                        + "oldest_pending_age_ms=\"0\" records_dropped=\"0\" failed_cycles=\"0\" last_cycle=\"ok\" "
                        + "usage_recorded_ms=\"0\" usage_sent_ms=\"48\""
                )
            );
            for (int minute = 5; minute <= 55; minute += 5) {
                reporter.tick(at(String.format(Locale.ROOT, "2026-11-23T11:%02d:00Z", minute)));
            }
            reporter.tick(at("2026-11-23T12:00:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** A node with nothing to report still writes its summary: it is how a quiet node is told from a node that does not report. */
    public void testASummaryWithNothingToReportHasZerosAndStillLogs() {
        accumulator.hasUsage = false;
        ScheduledUsageReporter reporter = reporter(10);

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.INFO, SUMMARY_PREFIX, 1));
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "empty summary",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.INFO,
                    "usage-reporting summary: deployment=\"deployment\" node=\"node\" interval_s=\"3400\" "
                        + "records_sent=\"0\" records_pending=\"0\" "
                        + "oldest_pending_age_ms=\"0\" records_dropped=\"0\" failed_cycles=\"0\" last_cycle=\"ok\" "
                        + "usage_recorded_ms=\"0\" usage_sent_ms=\"0\""
                )
            );
            for (int minute = 5; minute <= 55; minute += 5) {
                reporter.tick(at(String.format(Locale.ROOT, "2026-11-23T10:%02d:00Z", minute)));
            }
            reporter.tick(at("2026-11-23T11:00:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** Pending records show in the summary, with the age of the oldest read from the clock. */
    public void testTheSummaryShowsPendingRecordsAndTheirAge() {
        ScheduledUsageReporter reporter = reporter(10);
        publisher.failure = new IllegalStateException("down");

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "summary with pending records",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.INFO,
                    "usage-reporting summary: deployment=\"deployment\" node=\"node\" interval_s=\"3400\" "
                        + "records_sent=\"0\" records_pending=\"12\" "
                        + "oldest_pending_age_ms=\"*\" records_dropped=\"0\" failed_cycles=\"12\" last_cycle=\"failed\" "
                        + "usage_recorded_ms=\"0\" usage_sent_ms=\"0\""
                )
            );
            for (int minute = 5; minute <= 55; minute += 5) {
                reporter.tick(at(String.format(Locale.ROOT, "2026-11-23T10:%02d:00Z", minute)));
            }
            reporter.tick(at("2026-11-23T11:00:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** Failing is logged once, at the third whole cycle that fails in a row, and its end once, whatever the number of cycles. */
    public void testReportingFailingIsLoggedOnceAndTheRecoveryOnce() {
        ScheduledUsageReporter reporter = reporter(10);
        String logger = ScheduledUsageReporter.class.getCanonicalName();
        publisher.failure = new IllegalStateException("down");

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.WARN, "usage-reporting reporting-failing: ", 0));
            reporter.tick(at("2026-11-23T10:05:00Z"));
            reporter.tick(at("2026-11-23T10:10:00Z"));
            mockLog.assertAllExpectationsMatched();
        }

        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.WARN, "usage-reporting reporting-failing: ", 1));
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "failing",
                    logger,
                    Level.WARN,
                    "usage-reporting reporting-failing: deployment=\"deployment\" cycles=\"3\" detail=\"*down*\""
                )
            );
            for (String minute : List.of("10:15", "10:20", "10:25", "10:30")) {
                reporter.tick(at("2026-11-23T" + minute + ":00Z"));
            }
            mockLog.assertAllExpectationsMatched();
        }

        publisher.failure = null;
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.INFO, "usage-reporting reporting-recovered: ", 1));
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "recovered",
                    logger,
                    Level.INFO,
                    "usage-reporting reporting-recovered: deployment=\"deployment\" failed_cycles=\"6\""
                )
            );
            reporter.tick(at("2026-11-23T10:35:00Z"));
            reporter.tick(at("2026-11-23T10:40:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** Two failed cycles and a good one are not news: the failing line needs three in a row, and the count starts again. */
    public void testNoFailingLineWhenTheFailuresAreNotInARow() {
        ScheduledUsageReporter reporter = reporter(10);
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.WARN, "usage-reporting reporting-failing: ", 0));
            mockLog.addExpectation(new LineCounter(Level.INFO, "usage-reporting reporting-recovered: ", 0));
            String[] minutes = { "05", "10", "15", "20", "25", "30" };
            for (int i = 0; i < minutes.length; i++) {
                publisher.failure = i % 3 == 2 ? null : new IllegalStateException("down");
                reporter.tick(at("2026-11-23T10:" + minutes[i] + ":00Z"));
            }
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** A clock that steps back by hours must not silence the summary until it catches up: that would look like a stalled node. */
    public void testTheSummaryFollowsAClockThatStepsBack() {
        ScheduledUsageReporter reporter = reporter(10); // created at 10:03:20
        reporter.tick(at("2026-11-23T11:00:00Z"));
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.INFO, SUMMARY_PREFIX, 1));
            reporter.tick(at("2026-11-23T08:00:00Z")); // stepped back: no summary, the hour is followed
            reporter.tick(at("2026-11-23T08:05:00Z"));
            reporter.tick(at("2026-11-23T09:00:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** A retryable failure after a refusal says nothing about it: it is not logged as cleared. */
    public void testARetryableFailureAfterARefusalDoesNotClearIt() {
        ScheduledUsageReporter reporter = reporter(10);
        String logger = ScheduledUsageReporter.class.getCanonicalName();
        publisher.script.add(records -> failed(PublishResult.FailureClass.AUTH, Set.of()));
        reporter.tick(at("2026-11-23T10:05:00Z"));

        publisher.script.add(records -> failed(PublishResult.FailureClass.RETRYABLE, Set.of()));
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("not cleared", logger, Level.INFO, "usage-reporting refusal-cleared*")
            );
            reporter.tick(at("2026-11-23T10:10:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
        // The refusal is still the one that is open, so another one is not logged as a new start either.
        publisher.script.add(records -> failed(PublishResult.FailureClass.AUTH, Set.of()));
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(new LineCounter(Level.WARN, "usage-reporting refusal-started: ", 0));
            reporter.tick(at("2026-11-23T10:15:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** With nothing pending a flush that did not run is a warning without a zero loss: an alert on losses must not fire on it. */
    public void testAFlushThatDidNotRunWithNothingPendingIsNotALossLine() {
        accumulator.hasUsage = false;
        ScheduledUsageReporter reporter = reporter(10, "1ms");
        publisher.script.add(records -> {
            // The batch is accepted while the close waits for the cycle, so nothing is pending when the close reports.
            store.acknowledge(Set.copyOf(records.stream().map(UsageRecord::id).toList()));
            try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
                mockLog.addExpectation(new LineCounter(Level.ERROR, "usage-reporting usage-lost: ", 0));
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "warning",
                        ScheduledUsageReporter.class.getCanonicalName(),
                        Level.WARN,
                        "usage-reporting usage-lost: deployment=\"deployment\" type=\"unknown\" reason=\"flush_timeout\" records=\"0\" "
                            + "quantity_ms=\"0\" window=\"n/a\" ids=\"none\" detail=\"the cycle that was running did not finish, so the "
                            + "final flush did not run; the usage of the open window may be lost\""
                    )
                );
                reporter.close();
                mockLog.assertAllExpectationsMatched();
            }
            return accepted(records);
        });
        addPending(1);
        reporter.tick(at("2026-11-23T10:05:00Z"));
    }

    /** A publisher that accepts nothing and says nothing leaves the batch pending: that cycle is a failure, not a success. */
    public void testACycleThatMakesNoProgressWithoutAFailureIsNotASuccess() {
        ScheduledUsageReporter reporter = reporter(10);
        publisher.script.add(records -> new PublishResult(Set.of(), List.of()));
        publisher.script.add(records -> new PublishResult(Set.of(), List.of()));
        publisher.script.add(records -> new PublishResult(Set.of(), List.of()));
        try (MockLog mockLog = MockLog.capture(ScheduledUsageReporter.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "failing",
                    ScheduledUsageReporter.class.getCanonicalName(),
                    Level.WARN,
                    "usage-reporting reporting-failing: deployment=\"deployment\" cycles=\"3\" detail=\"the Usage API accepted none of the "
                        + "records and reported no failure\""
                )
            );
            reporter.tick(at("2026-11-23T10:05:00Z"));
            reporter.tick(at("2026-11-23T10:10:00Z"));
            reporter.tick(at("2026-11-23T10:15:00Z"));
            mockLog.assertAllExpectationsMatched();
        }
        assertThat(cycles("failed"), equalTo(3L));
        assertThat(cycles("ok"), equalTo(0L));
    }
}
