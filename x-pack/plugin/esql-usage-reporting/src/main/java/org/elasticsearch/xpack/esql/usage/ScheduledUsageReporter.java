/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener.Outcome;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * The {@link UsageReporter} that runs the cycle: at every wall-clock multiple of the period it drains the {@link UsageAccumulator},
 * builds the records, adds them to the {@link PendingStore} and publishes them in batches. It only depends on the interfaces of the
 * pieces, so each of them can be replaced without touching the schedule.
 * <p>
 * The period given to the {@link UsageRecordBuilder} is the window the snapshot really covers: the time since the previous drain, or
 * since this reporter was created, which is when the accumulator started, for the first one. It is the configured period only when
 * every cycle runs on time, and it is shorter for the first cycle and longer after a cycle that overran boundaries; the builder keeps
 * it in the metadata of the records. The drain time, which is the {@code usage_timestamp} and the end of the id of the records, is the
 * boundary the cycle was scheduled for and not the instant it ran, so that ids are aligned: a timer that fires late attributes the
 * usage of its delay to the window before the boundary. Drain times are at least a second apart, since the id has them to the second.
 * <p>
 * The invariants that keep the count safe: a snapshot is drained once and its records are in the store before anything is published,
 * so a failure of the publisher loses nothing that the store holds (a failure of the builder or the store after the drain loses that
 * period, with a warning); a record leaves the store only when it was accepted or rejected for good, so everything else is sent again
 * with the same id; and no failure ends the schedule: one of the accumulator, the builder or the store loses that period but the
 * pending records are still published, and one of the publisher ends the cycle. Whatever is lost on the way can only under-count.
 * <p>
 * {@link #start} is called once, by the node.
 */
public final class ScheduledUsageReporter implements UsageReporter {

    private static final Logger logger = LogManager.getLogger(ScheduledUsageReporter.class);

    private final UsageAccumulator accumulator;
    private final UsageRecordBuilder builder;
    private final PendingStore store;
    private final UsagePublisher publisher;
    private final SourceIdentity identity;
    private final Duration period;
    private final int batchSize;
    private final TimeValue flushTimeout;
    private final ThreadPool threadPool;
    private final Clock clock;
    private final LongSupplier relativeNanos;

    /** Where the window of the next drain starts; only used by the cycle that holds the permit. */
    private Instant windowStart;

    /** Single flight: the one permit is held by the cycle that is running, or by the final flush. */
    private final Semaphore cycle = new Semaphore(1);
    private final AtomicBoolean closed = new AtomicBoolean();
    private Scheduler.Cancellable scheduled; // guarded by this

    private final AtomicLong recordsSent = new AtomicLong();
    private final AtomicLong ticksSkipped = new AtomicLong();
    private final UsageReportingMetrics metrics;
    /** A refusal repeats at every cycle until someone fixes the identity or the certificate: it is logged once per change. */
    private final ChangeLogger refusal = new ChangeLogger(logger);

    // Only used by the cycle that holds the permit.
    /** The cycles that failed in a row, and why the last one did; {@link UsageReportingLogs#REPORTING_FAILING} is logged once. */
    private int failedCyclesInARow;
    private String lastFailure = "none";
    /** The hour of the last summary line, as hours since the epoch; the next one is due when a cycle falls in a later hour. */
    private long lastSummaryHour;
    private Instant lastSummaryTime;
    private UsageReportingMetrics.Totals lastSummaryTotals;

    public ScheduledUsageReporter(
        UsageReportingSettings settings,
        UsageAccumulator accumulator,
        UsageRecordBuilder builder,
        PendingStore store,
        UsagePublisher publisher,
        SourceIdentity identity,
        ThreadPool threadPool,
        Clock clock,
        UsageReportingMetrics metrics
    ) {
        this(settings, accumulator, builder, store, publisher, identity, threadPool, clock, System::nanoTime, metrics);
    }

    ScheduledUsageReporter(
        UsageReportingSettings settings,
        UsageAccumulator accumulator,
        UsageRecordBuilder builder,
        PendingStore store,
        UsagePublisher publisher,
        SourceIdentity identity,
        ThreadPool threadPool,
        Clock clock
    ) {
        this(settings, accumulator, builder, store, publisher, identity, threadPool, clock, System::nanoTime, UsageReportingMetrics.noop());
    }

    ScheduledUsageReporter(
        UsageReportingSettings settings,
        UsageAccumulator accumulator,
        UsageRecordBuilder builder,
        PendingStore store,
        UsagePublisher publisher,
        SourceIdentity identity,
        ThreadPool threadPool,
        Clock clock,
        LongSupplier relativeNanos
    ) {
        this(settings, accumulator, builder, store, publisher, identity, threadPool, clock, relativeNanos, UsageReportingMetrics.noop());
    }

    /**
     * @param relativeNanos a monotonic clock for the deadline of the final flush; not {@code threadPool.relativeTimeInNanos()}, which is
     *                      cached for 200 ms by default and would make a short request timeout expire early or late. Tests pass a clock
     *                      they control.
     */
    ScheduledUsageReporter(
        UsageReportingSettings settings,
        UsageAccumulator accumulator,
        UsageRecordBuilder builder,
        PendingStore store,
        UsagePublisher publisher,
        SourceIdentity identity,
        ThreadPool threadPool,
        Clock clock,
        LongSupplier relativeNanos,
        UsageReportingMetrics metrics
    ) {
        this.metrics = metrics;
        this.relativeNanos = relativeNanos;
        this.accumulator = accumulator;
        this.builder = builder;
        this.store = store;
        this.publisher = publisher;
        this.identity = identity;
        this.period = Duration.ofMillis(settings.period().millis());
        this.batchSize = settings.batchSize();
        this.flushTimeout = settings.requestTimeout();
        this.threadPool = threadPool;
        this.clock = clock;
        this.windowStart = clock.instant().truncatedTo(ChronoUnit.MILLIS);
        this.lastSummaryHour = hourOf(windowStart);
        this.lastSummaryTime = windowStart;
        this.lastSummaryTotals = metrics.totals();
    }

    private static long hourOf(Instant instant) {
        return Math.floorDiv(instant.toEpochMilli(), Duration.ofHours(1).toMillis());
    }

    @Override
    public void start() {
        scheduleAfter(clock.instant());
    }

    /**
     * Runs on the generic executor at the boundary it was scheduled for. The boundary, not the instant at which the timer fired, is the
     * time of the cycle, so that the ids of the records are aligned and do not depend on the delay of the timer.
     */
    private void run(Instant boundary) {
        if (closed.get()) {
            return;
        }
        try {
            tick(boundary);
        } finally {
            // From the later of the two instants: a timer that fires a little early must not schedule the same boundary again.
            Instant now = clock.instant();
            try {
                scheduleAfter(now.isAfter(boundary) ? now : boundary);
            } catch (Exception e) {
                // Typically a thread pool that is shutting down; it must not replace what tick threw.
                logger.error(
                    "{}",
                    UsageReportingLogs.line(
                        UsageReportingLogs.SCHEDULE_FAILED,
                        "deployment",
                        identity.logLabel(),
                        "detail",
                        "usage is not reported until the node restarts: " + e
                    ),
                    e
                );
            }
        }
    }

    private synchronized void scheduleAfter(Instant after) {
        if (closed.get()) {
            return;
        }
        Instant boundary = nextBoundary(after, period);
        long delayMillis = Math.max(0, Duration.between(clock.instant(), boundary).toMillis());
        scheduled = threadPool.schedule(() -> run(boundary), TimeValue.timeValueMillis(delayMillis), threadPool.generic());
    }

    /**
     * The first multiple of {@code period} after {@code instant}, counted from the epoch. Strictly after: at exactly a boundary the
     * next one is a period away, so that the cycle that has just run is never repeated with the same time, and therefore the same ids.
     * The period divides an hour, so the multiples fall on the same wall-clock minutes in every time zone.
     */
    static Instant nextBoundary(Instant instant, Duration period) {
        long periodMillis = period.toMillis();
        return Instant.ofEpochMilli((Math.floorDiv(instant.toEpochMilli(), periodMillis) + 1) * periodMillis);
    }

    @Override
    public void tick(Instant now) {
        if (cycle.tryAcquire() == false) {
            ticksSkipped.incrementAndGet();
            metrics.recordCycle(UsageReportingMetrics.CycleResult.SKIPPED);
            logger.debug("skipping the usage cycle of [{}]: the previous one is still running", now);
            return;
        }
        try {
            // A cycle that races with close() must not run after the final flush, when the publisher is about to be closed.
            if (closed.get() == false) {
                // Both halves run whatever the first did: the pending records are published even if this period was lost.
                boolean drained = drain(now);
                boolean published = publish(() -> closed.get() == false);
                boolean ok = drained && published;
                metrics.recordCycle(ok ? UsageReportingMetrics.CycleResult.OK : UsageReportingMetrics.CycleResult.FAILED);
                trackFailures(ok);
                summarizeIfDue(now);
            }
        } finally {
            cycle.release();
        }
    }

    /**
     * The first half of a cycle: drains the accumulator and puts the records in the store, before anything is published. A failure is
     * logged once, and loses that period only. Returns whether nothing failed.
     */
    private boolean drain(Instant now) {
        Drained drained = drainRecords(now);
        return addToStore(drained) && drained.failed() == false;
    }

    /**
     * Adds the records to the store; a failure is logged, and loses them only: the pending records are still published. Returns
     * whether the records were kept.
     */
    private boolean addToStore(Drained drained) {
        List<UsageRecord> records = drained.records();
        if (records.isEmpty()) {
            return true;
        }
        try {
            store.add(records);
            return true;
        } catch (Exception e) {
            metrics.recordDropped(UsageReportingMetrics.DropReason.STORE_FAILURE, records.size());
            lastFailure = "the store failed to keep the records: " + e;
            logger.error(
                "{}",
                UsageReportingLogs.loss(
                    UsageReportingLogs.USAGE_LOST,
                    identity.logLabel(),
                    records.stream().map(UsageRecord::usageType).distinct().collect(Collectors.joining(",")),
                    "store_failure",
                    records.size(),
                    records.stream().mapToLong(UsageRecord::quantityMillis).sum(),
                    UsageReportingLogs.window(drained.start(), drained.end()),
                    records.stream().map(UsageRecord::id).toList(),
                    String.valueOf(e)
                ),
                e
            );
            return false;
        }
    }

    /**
     * The records of a drain and the window they cover, and whether the drain or the build failed (the records are then empty).
     */
    private record Drained(List<UsageRecord> records, boolean failed, Instant start, Instant end) {}

    /**
     * Drains the accumulator and builds the records of the window, without putting them in the store; empty if anything failed. The
     * builder, not this method, decides whether a snapshot has usage to report, so that there is one definition of it. The window moves
     * only when the drain itself succeeded: a drain that failed has not reset the sums, and the next one covers both windows.
     * <p>
     * The drain time is in the id of the records, to the second, so it must be at least a second after the previous one: two records
     * with the same id are taken for a retry and the later one is lost. Scheduled boundaries are at least a period (a second or more)
     * apart already; this only bumps a call that is less than a second after the previous drain, which the public {@link #tick} allows
     * and a final flush right after a tick or after a step back of the clock makes.
     */
    private Drained drainRecords(Instant now) {
        Instant drainTime = now.truncatedTo(ChronoUnit.MILLIS);
        Instant earliest = windowStart.plusSeconds(1);
        if (drainTime.isBefore(earliest)) {
            drainTime = earliest;
        }
        UsageSnapshot snapshot;
        try {
            snapshot = accumulator.drain(drainTime);
        } catch (Exception e) {
            lastFailure = "the drain of the usage failed: " + e;
            logger.warn(
                "{}",
                UsageReportingLogs.line(
                    UsageReportingLogs.CYCLE_ERROR,
                    "deployment",
                    identity.logLabel(),
                    "stage",
                    "drain",
                    "detail",
                    "nothing is lost, the next cycle covers both windows: " + e
                ),
                e
            );
            return new Drained(List.of(), true, windowStart, drainTime);
        }
        Instant start = windowStart;
        Duration window = Duration.between(start, drainTime);
        windowStart = drainTime;
        try {
            return new Drained(builder.build(snapshot, identity, window, drainTime), false, start, drainTime);
        } catch (Exception e) {
            // The sums were reset by the drain: that usage is lost, and only numbers are logged.
            lastFailure = "the records of the period could not be built: " + e;
            Map<Outcome, Long> nanos = nanosByOutcome(snapshot);
            logger.error(
                "{}",
                UsageReportingLogs.loss(
                    UsageReportingLogs.USAGE_LOST,
                    identity.logLabel(),
                    UsageTypes.EXTERNAL_SOURCES_CPU,
                    "build_failed",
                    0,
                    nanos.values().stream().mapToLong(Long::longValue).sum() / 1_000_000L,
                    UsageReportingLogs.window(start, drainTime),
                    List.of(),
                    "drained nanoseconds by outcome " + nanos + ": " + e
                ),
                e
            );
            return new Drained(List.of(), true, start, drainTime);
        }
    }

    private static Map<Outcome, Long> nanosByOutcome(UsageSnapshot snapshot) {
        Map<Outcome, Long> nanos = new EnumMap<>(Outcome.class);
        snapshot.byOutcome().forEach((outcome, components) -> nanos.put(outcome, components.totalNanos()));
        return nanos;
    }

    /**
     * The second half of a cycle: publishes what is pending. A failure is logged once and ends the cycle; what was not published stays
     * in the store to be sent again with the same ids. Returns whether nothing failed.
     */
    private boolean publish(BooleanSupplier mayContinue) {
        try {
            return publishPending(mayContinue);
        } catch (Exception e) {
            lastFailure = "publishing failed: " + e;
            logger.warn(
                "{}",
                UsageReportingLogs.line(
                    UsageReportingLogs.CYCLE_ERROR,
                    "deployment",
                    identity.logLabel(),
                    "stage",
                    "publish",
                    "detail",
                    "the records stay pending: " + e
                ),
                e
            );
            return false;
        }
    }

    /**
     * Publishes batches until the store is empty, a failure says to stop, or a batch makes no progress. Progress is measured on the
     * store, not on what the publisher reports, so that a publisher that accepts nothing without a failure, or that names ids the store
     * does not hold, cannot make this loop ask for the same batch forever. Returns whether the publisher reported no retryable or
     * refusal failure.
     */
    private boolean publishPending(BooleanSupplier mayContinue) {
        boolean ok = true;
        while (true) {
            List<UsageRecord> batch = store.next(batchSize);
            // Asked last, right before the hand-off to the publisher, so that a close or a deadline that came while the batch was read
            // is not missed.
            if (batch.isEmpty()) {
                return ok;
            }
            if (mayContinue.getAsBoolean() == false) {
                // Records are still pending and the cycle was told to stop (the deadline of the final flush, a close): not a success.
                lastFailure = "the cycle was stopped while records were still pending";
                return false;
            }
            int before = store.size();
            PublishResult result = publisher.publish(batch);
            // Only ids of this batch: a record that was not sent cannot have been accepted, whatever the publisher says.
            Set<String> batchIds = Set.copyOf(batch.stream().map(UsageRecord::id).toList());
            Set<String> accepted = result.acceptedIds().stream().filter(batchIds::contains).collect(Collectors.toUnmodifiableSet());
            store.acknowledge(accepted);
            recordsSent.addAndGet(before - store.size());
            metrics.recordSent(batch.stream().filter(record -> accepted.contains(record.id())).toList());
            boolean stop = false;
            boolean refused = false;
            for (PublishResult.Failure failure : result.failures()) {
                switch (failure.failureClass()) {
                    case INVALID -> store.drop(idsOf(failure, batchIds), failure.message());
                    case RETRYABLE -> {
                        logger.debug("publishing usage records failed, to be retried: {}", failure.message());
                        lastFailure = failure.message();
                        stop = true;
                        ok = false;
                    }
                    case AUTH -> {
                        // Lasts until someone fixes the identity or the certificate, so it must be visible at the default level,
                        // once: the metrics count every cycle that is refused.
                        refusal.problem(
                            ChangeLogger.keyOf(failure.message()),
                            UsageReportingLogs.line(
                                UsageReportingLogs.REFUSAL_STARTED,
                                "deployment",
                                identity.logLabel(),
                                "detail",
                                failure.message()
                            )
                        );
                        lastFailure = failure.message();
                        stop = true;
                        refused = true;
                        ok = false;
                    }
                }
            }
            // Cleared by an answer that accepted something or had no failure: a retryable failure says nothing about the refusal.
            if (refused == false && (accepted.isEmpty() == false || result.failures().isEmpty())) {
                refusal.cleared(UsageReportingLogs.line(UsageReportingLogs.REFUSAL_CLEARED, "deployment", identity.logLabel()));
            }
            if (stop) {
                return ok;
            }
            if (store.size() >= before) {
                // Nothing was removed and no failure said why: the batch stays pending, so this is not a success.
                lastFailure = "the Usage API accepted none of the records and reported no failure";
                return false;
            }
        }
    }

    /** A failure without ids is a failure of the whole batch; ids of other records are ignored, as they were not sent. */
    private static Set<String> idsOf(PublishResult.Failure failure, Set<String> batchIds) {
        if (failure.recordIds().isEmpty()) {
            return batchIds;
        }
        return failure.recordIds().stream().filter(batchIds::contains).collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Stops the schedule and makes a last cycle, so that the usage since the last tick is not lost on a restart. It is a normal cycle:
     * the drain covers a partial window, which is correct because the record carries the real window (see the class javadoc), and its
     * drain time is moved past the previous one if needed, so that it never shares an id with the last tick. It waits at most the
     * request timeout for a cycle that is still running, and stops starting batches after the same timeout from the start of the close.
     * It cannot bound a batch that is already being published: a publisher may make several requests for one batch, so the close can
     * take longer than the timeout. Usage recorded while the flush runs is not sent. What is not sent is lost, which can only
     * under-count, and is reported with a warning.
     */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true) == false) {
            return;
        }
        synchronized (this) {
            if (scheduled != null) {
                scheduled.cancel();
            }
        }
        long deadline = relativeNanos.getAsLong() + flushTimeout.nanos();
        boolean acquired = false;
        boolean interrupted = false;
        try {
            acquired = cycle.tryAcquire(flushTimeout.nanos(), TimeUnit.NANOSECONDS);
            if (acquired) {
                boolean drained = drain(clock.instant());
                boolean published = publish(() -> relativeNanos.getAsLong() - deadline < 0);
                metrics.recordCycle(drained && published ? UsageReportingMetrics.CycleResult.OK : UsageReportingMetrics.CycleResult.FAILED);
            }
        } catch (InterruptedException e) {
            interrupted = true;
            Thread.currentThread().interrupt();
        } finally {
            if (acquired) {
                cycle.release();
            }
        }
        if (interrupted) {
            logPendingLoss("flush_interrupted", "the close was interrupted while it waited to flush, so the final flush did not run");
        } else if (acquired == false) {
            logPendingLoss("flush_timeout", "the cycle that was running did not finish, so the final flush did not run");
        } else if (store.size() > 0) {
            logPendingLoss("shutdown_pending", "records are still pending after the final flush");
        }
    }

    /** One ERROR line for the records that are still pending when the node stops: they are lost with the process. */
    private void logPendingLoss(String reason, String detail) {
        List<UsageRecord> left = store.next(Integer.MAX_VALUE);
        // With nothing pending the quantity lost is not known: the usage of the open window may be lost, which is a warning, not a
        // loss line that an alert would count as zero.
        String text = left.isEmpty() ? detail + "; the usage of the open window may be lost" : detail;
        String line = UsageReportingLogs.loss(
            UsageReportingLogs.USAGE_LOST,
            identity.logLabel(),
            left.stream().map(UsageRecord::usageType).distinct().collect(Collectors.joining(",")),
            reason,
            left.size(),
            left.stream().mapToLong(UsageRecord::quantityMillis).sum(),
            UsageReportingLogs.windowOf(left),
            left.stream().map(UsageRecord::id).toList(),
            text
        );
        if (left.isEmpty()) {
            logger.warn("{}", line);
        } else {
            logger.error("{}", line);
        }
    }

    /**
     * Logs {@link UsageReportingLogs#REPORTING_FAILING} when {@link UsageReportingLogs#FAILING_CYCLES} cycles failed in a row, once, and
     * {@link UsageReportingLogs#REPORTING_RECOVERED} when a cycle succeeds after that. A single failed cycle is not news: the next one
     * sends the same records again.
     */
    private void trackFailures(boolean ok) {
        if (ok == false) {
            failedCyclesInARow++;
            if (failedCyclesInARow == UsageReportingLogs.FAILING_CYCLES) {
                logger.warn(
                    "{}",
                    UsageReportingLogs.line(
                        UsageReportingLogs.REPORTING_FAILING,
                        "deployment",
                        identity.logLabel(),
                        "cycles",
                        failedCyclesInARow,
                        "detail",
                        lastFailure
                    )
                );
            }
            return;
        }
        if (failedCyclesInARow >= UsageReportingLogs.FAILING_CYCLES) {
            logger.info(
                "{}",
                UsageReportingLogs.line(
                    UsageReportingLogs.REPORTING_RECOVERED,
                    "deployment",
                    identity.logLabel(),
                    "failed_cycles",
                    failedCyclesInARow
                )
            );
        }
        failedCyclesInARow = 0;
    }

    /**
     * Logs the {@link UsageReportingLogs#SUMMARY} line once an hour, by the first cycle that falls in a later hour than the last
     * summary (hours of the wall clock, like the boundaries of the cycles). It is what tells that a node is alive and how its counts
     * compare with what was delivered, without metrics: a node that stops reporting stops writing it. The counts of
     * records are since the previous summary, the usage in milliseconds is since the node started.
     */
    private void summarizeIfDue(Instant now) {
        long hour = hourOf(now);
        if (hour < lastSummaryHour) {
            // The clock stepped back: follow it, or the node would write no summary until the clock catches up.
            lastSummaryHour = hour;
            lastSummaryTime = now;
            return;
        }
        if (hour == lastSummaryHour) {
            return;
        }
        UsageReportingMetrics.Totals totals = metrics.totals();
        Optional<Instant> oldest = store.oldestUsageTimestamp();
        long oldestAgeMillis = oldest.map(start -> Math.max(0L, Duration.between(start, clock.instant()).toMillis())).orElse(0L);
        logger.info(
            "{}",
            UsageReportingLogs.line(
                UsageReportingLogs.SUMMARY,
                "deployment",
                identity.logLabel(),
                "node",
                identity.nodeId(),
                "interval_s",
                Duration.between(lastSummaryTime, now).toSeconds(),
                "records_sent",
                totals.sentRecords() - lastSummaryTotals.sentRecords(),
                "records_pending",
                store.size(),
                "oldest_pending_age_ms",
                oldestAgeMillis,
                "records_dropped",
                totals.droppedRecords() - lastSummaryTotals.droppedRecords(),
                "failed_cycles",
                failedCyclesInARow,
                "last_cycle",
                totals.lastCycle() == null ? "none" : totals.lastCycle().name().toLowerCase(Locale.ROOT),
                "usage_recorded_ms",
                totals.recordedMillis(),
                "usage_sent_ms",
                totals.sentMillis()
            )
        );
        lastSummaryHour = hour;
        lastSummaryTime = now;
        lastSummaryTotals = totals;
    }

    long recordsSent() {
        return recordsSent.get();
    }

    int recordsPending() {
        return store.size();
    }

    long ticksSkipped() {
        return ticksSkipped.get();
    }
}
