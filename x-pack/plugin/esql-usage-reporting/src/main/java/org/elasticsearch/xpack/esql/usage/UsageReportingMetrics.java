/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.telemetry.metric.LongAsyncCounter;
import org.elasticsearch.telemetry.metric.LongAsyncGauge;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener.Outcome;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToLongFunction;

/**
 * The metrics of the usage reporting itself, published through the node's {@link MeterRegistry}, so that a failing, stalled or lossy
 * reporting can be alerted on. They are not the usage: that goes to the Usage API. The README of the plugin lists each metric and the
 * alert that it supports.
 * <p>
 * Attributes are closed sets of tokens (an outcome, a reason, a result, an HTTP status): never an id, a query or customer data.
 * Every recording method is best effort and never throws, because it is called on the paths that decide whether usage is lost.
 * The query thread records nothing here: the only thing it does is one atomic addition in the accumulator, which an asynchronous
 * counter reads (see {@link #observeCpuNanos}).
 * <p>
 * One holder is built when the plugin activates, so a disabled plugin registers nothing, and is closed with the other components,
 * which unregisters its asynchronous instruments. {@link #noop()} is for tests and for pieces built without a registry.
 */
public final class UsageReportingMetrics implements Releasable {

    private static final Logger logger = LogManager.getLogger(UsageReportingMetrics.class);

    private static final String PREFIX = "es.esql.usage_reporting.";

    /** Requests sent to the Usage API (a batch may need several, see {@code HttpUsagePublisher}). */
    public static final String REQUESTS_TOTAL = PREFIX + "requests.total";
    /**
     * Requests that did not end in an accepted batch, by {@link #STATUS_ATTRIBUTE}: an HTTP status, {@code io}, {@code timeout} or
     * {@code local}.
     */
    public static final String ERRORS_TOTAL = PREFIX + "errors.total";
    /** Wall time of one request, in milliseconds. */
    public static final String REQUEST_DURATION = PREFIX + "request.duration.histogram";
    /** Size of the body of one request, in bytes. */
    public static final String REQUEST_SIZE = PREFIX + "request.size.histogram";
    /** Reporter cycles, by {@link #RESULT_ATTRIBUTE}. */
    public static final String CYCLES_TOTAL = PREFIX + "cycles.total";
    /** Records accepted by the Usage API. */
    public static final String RECORDS_SENT_TOTAL = PREFIX + "records.sent.total";
    /** Quantity, in milliseconds, of the records accepted by the Usage API, by {@link #OUTCOME_ATTRIBUTE}. */
    public static final String USAGE_SENT_MILLIS_TOTAL = PREFIX + "usage.sent.millis.total";
    /** Records lost, by {@link #REASON_ATTRIBUTE}. */
    public static final String RECORDS_DROPPED_TOTAL = PREFIX + "records.dropped.total";
    /** Records built and not yet accepted. */
    public static final String RECORDS_PENDING = PREFIX + "records.pending.current";
    /** Age of the drain time (the usage timestamp) of the oldest pending record, in milliseconds; 0 when nothing is pending. */
    public static final String RECORDS_PENDING_OLDEST_AGE = PREFIX + "records.pending.oldest_age_millis.current";
    /** CPU time recorded by this node's queries since it started, in nanoseconds, by {@link #OUTCOME_ATTRIBUTE}. */
    public static final String CPU_NANOS_TOTAL = PREFIX + "usage.cpu.nanos.total";

    public static final String RESULT_ATTRIBUTE = "es_usage_result";
    public static final String REASON_ATTRIBUTE = "es_usage_reason";
    public static final String OUTCOME_ATTRIBUTE = "es_usage_outcome";
    public static final String STATUS_ATTRIBUTE = "es_usage_status";

    /** How a reporter cycle ended. */
    public enum CycleResult {
        /** Nothing failed. */
        OK,
        /** The drain, the builder, the store or the publisher failed, or the Usage API did not accept what was sent. */
        FAILED,
        /** The previous cycle was still running. */
        SKIPPED
    }

    /** Why a record was lost; the usage in it is never reported, which can only under-count. */
    public enum DropReason {
        /** The pending store was full and its oldest record was evicted. */
        BOUND,
        /** The Usage API rejected the record, and it was isolated and dropped. */
        INVALID,
        /** A different record with the same id was already pending. */
        CONFLICT,
        /** The store failed to keep the records of a drain. */
        STORE_FAILURE
    }

    /** Metrics that publish nothing, a new holder each time because a holder keeps the totals that the summary line reports. */
    public static UsageReportingMetrics noop() {
        return new UsageReportingMetrics(MeterRegistry.NOOP, Clock.systemUTC());
    }

    private static final Map<CycleResult, Map<String, Object>> RESULT_ATTRIBUTES = attributes(CycleResult.values(), RESULT_ATTRIBUTE);
    private static final Map<DropReason, Map<String, Object>> REASON_ATTRIBUTES = attributes(DropReason.values(), REASON_ATTRIBUTE);
    private static final Map<Outcome, Map<String, Object>> OUTCOME_ATTRIBUTES = attributes(Outcome.values(), OUTCOME_ATTRIBUTE);

    private final MeterRegistry registry;
    private final Clock clock;
    private final LongCounter requestsTotal;
    private final LongCounter errorsTotal;
    private final LongHistogram requestDuration;
    private final LongHistogram requestSize;
    private final LongCounter cyclesTotal;
    private final LongCounter recordsSentTotal;
    private final LongCounter usageSentMillisTotal;
    private final LongCounter recordsDroppedTotal;
    /** The asynchronous instruments, closed with this holder; guarded by {@code this}. */
    private final List<Runnable> closers = new ArrayList<>();
    // What the hourly summary line reports; kept here so that the log can report them whether or not metrics are collected.
    private final AtomicLong sentRecords = new AtomicLong();
    private final AtomicLong sentMillis = new AtomicLong();
    private final AtomicLong droppedRecords = new AtomicLong();
    private volatile CycleResult lastCycle;
    private volatile ToLongFunction<Outcome> cpuNanosSource = outcome -> 0L;
    private boolean closed;

    /**
     * @param clock the clock the age of the pending records is measured with; a parameter so that tests control it
     */
    public UsageReportingMetrics(MeterRegistry registry, Clock clock) {
        this.registry = registry;
        this.clock = clock;
        this.requestsTotal = registry.registerLongCounter(REQUESTS_TOTAL, "Requests sent to the Usage API", "unit");
        this.errorsTotal = registry.registerLongCounter(
            ERRORS_TOTAL,
            "Requests to the Usage API that did not end in an accepted batch, by HTTP status, io, timeout or local",
            "unit"
        );
        this.requestDuration = registry.registerLongHistogram(REQUEST_DURATION, "Wall time of one request to the Usage API", "ms");
        this.requestSize = registry.registerLongHistogram(REQUEST_SIZE, "Size of the body of one request to the Usage API", "bytes");
        this.cyclesTotal = registry.registerLongCounter(CYCLES_TOTAL, "Usage reporting cycles, by result (ok, failed, skipped)", "unit");
        this.recordsSentTotal = registry.registerLongCounter(RECORDS_SENT_TOTAL, "Usage records accepted by the Usage API", "unit");
        this.usageSentMillisTotal = registry.registerLongCounter(
            USAGE_SENT_MILLIS_TOTAL,
            "Quantity of the usage records accepted by the Usage API, by outcome of the queries",
            "ms"
        );
        this.recordsDroppedTotal = registry.registerLongCounter(
            RECORDS_DROPPED_TOTAL,
            "Usage records lost and never reported, by reason (bound, invalid, conflict, store_failure)",
            "unit"
        );
    }

    /** Totals since this holder was created, for the summary line; the CPU is what the queries of this node recorded, in ms. */
    public record Totals(long sentRecords, long sentMillis, long droppedRecords, CycleResult lastCycle, long recordedMillis) {}

    public Totals totals() {
        long recordedNanos = 0;
        for (Outcome outcome : Outcome.values()) {
            recordedNanos += cpuNanosSource.applyAsLong(outcome);
        }
        return new Totals(sentRecords.get(), sentMillis.get(), droppedRecords.get(), lastCycle, recordedNanos / 1_000_000L);
    }

    /** One request is being made that has no body to measure, as a call to the local usage store. */
    public void recordRequest() {
        try {
            requestsTotal.incrementBy(1);
        } catch (Exception e) {
            logger.trace("telemetry: recordRequest failed", e);
        }
    }

    /** One request is being sent, with a body of {@code bytes}. */
    public void recordRequest(long bytes) {
        try {
            requestsTotal.incrementBy(1);
            requestSize.record(Math.max(0L, bytes));
        } catch (Exception e) {
            logger.trace("telemetry: recordRequest failed", e);
        }
    }

    /** One request has ended, successful or not. */
    public void recordRequestDuration(long millis) {
        try {
            requestDuration.record(Math.max(0L, millis));
        } catch (Exception e) {
            logger.trace("telemetry: recordRequestDuration failed", e);
        }
    }

    /**
     * One request did not end in an accepted batch. {@code status} is closed: an HTTP status code of three digits, or {@code io},
     * {@code timeout} or {@code local}, and anything else is folded to {@code other}.
     */
    public void recordRequestError(String status) {
        try {
            errorsTotal.incrementBy(1, Map.of(STATUS_ATTRIBUTE, canonicalStatus(status)));
        } catch (Exception e) {
            logger.trace("telemetry: recordRequestError failed", e);
        }
    }

    static String canonicalStatus(String status) {
        if (status.equals("io") || status.equals("timeout") || status.equals("local")) {
            return status;
        }
        boolean httpStatus = status.length() == 3 && status.chars().allMatch(c -> c >= '0' && c <= '9');
        return httpStatus ? status : "other";
    }

    public void recordCycle(CycleResult result) {
        try {
            if (result != CycleResult.SKIPPED) {
                lastCycle = result;
            }
            cyclesTotal.incrementBy(1, RESULT_ATTRIBUTES.get(result));
        } catch (Exception e) {
            logger.trace("telemetry: recordCycle failed", e);
        }
    }

    /** The records the Usage API accepted: their number, and their quantity by the outcome of the queries behind them. */
    public void recordSent(List<UsageRecord> records) {
        try {
            if (records.isEmpty()) {
                return;
            }
            // The counts of the summary line first: they must not depend on the registry.
            sentRecords.addAndGet(records.size());
            for (UsageRecord record : records) {
                sentMillis.addAndGet(record.quantityMillis());
            }
            recordsSentTotal.incrementBy(records.size());
            for (UsageRecord record : records) {
                usageSentMillisTotal.incrementBy(record.quantityMillis(), outcomeAttributes(record));
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordSent failed", e);
        }
    }

    public void recordDropped(DropReason reason, long records) {
        try {
            if (records > 0) {
                droppedRecords.addAndGet(records);
                recordsDroppedTotal.incrementBy(records, REASON_ATTRIBUTES.get(reason));
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordDropped failed", e);
        }
    }

    private static final Map<String, Object> OTHER_OUTCOME = Map.of(OUTCOME_ATTRIBUTE, "other");

    /**
     * The outcome of the queries behind a record: an exempt record carries its reason, which is the lowercase outcome. A reason that is
     * not an outcome, which a new kind of exemption would be, counts as {@code other} instead of dropping the measurement.
     */
    private static Map<String, Object> outcomeAttributes(UsageRecord record) {
        if (record.exemption() == null) {
            return OUTCOME_ATTRIBUTES.get(Outcome.SUCCESS);
        }
        for (Outcome outcome : Outcome.values()) {
            if (outcome.name().toLowerCase(Locale.ROOT).equals(record.exemption().reason())) {
                return OUTCOME_ATTRIBUTES.get(outcome);
            }
        }
        return OTHER_OUTCOME;
    }

    /**
     * Registers the gauges of the store: how many records are pending and how old the oldest is. They are read by the registry on its
     * own thread, once per export, and only call the store, which has a lock of its own that the reporter holds for a moment.
     */
    public void observePending(PendingStore store) {
        try {
            registerPending(store);
        } catch (Exception e) {
            // A telemetry failure must never stop the store, and so the reporting, from being built.
            logger.warn("could not register the gauges of the pending usage records, they are not published", e);
        }
    }

    private void registerPending(PendingStore store) {
        register(registry.registerLongAsyncGauge(RECORDS_PENDING, "Usage records built and not yet accepted", "unit", () -> store.size()));
        register(registry.registerLongAsyncGauge(RECORDS_PENDING_OLDEST_AGE, "Age of the oldest pending usage record", "ms", () -> {
            Optional<Instant> oldest = store.oldestUsageTimestamp();
            // usage_timestamp is the drain time of a record, so a record that is built and published at once is about 0 old.
            return oldest.map(start -> Math.max(0L, Duration.between(start, clock.instant()).toMillis())).orElse(0L);
        }));
    }

    /**
     * Registers the counter of the CPU time the queries of this node recorded, read from {@code cumulative}: a monotonic total per
     * outcome that the accumulator maintains with the atomic addition it does anyway, so that the query thread runs no callback and
     * takes no lock for the metric. The registry reads it on its own thread.
     */
    public void observeCpuNanos(ToLongFunction<Outcome> cumulative) {
        cpuNanosSource = cumulative;
        try {
            register(
                registry.registerLongAsyncCounter(CPU_NANOS_TOTAL, "CPU time of the queries recorded by this node", "ns", measurement -> {
                    for (Outcome outcome : Outcome.values()) {
                        measurement.record(cumulative.applyAsLong(outcome), OUTCOME_ATTRIBUTES.get(outcome));
                    }
                })
            );
        } catch (Exception e) {
            // A telemetry failure must never stop the accumulator, and so the billing, from being built.
            logger.warn("could not register the counter of the CPU time of the queries, it is not published", e);
        }
    }

    /** The no-op instruments of {@link MeterRegistry#NOOP} are shared and have nothing to close: keeping them would only grow the list. */
    private void register(LongAsyncGauge gauge) {
        if (gauge != LongAsyncGauge.NOOP) {
            add(gauge::close);
        }
    }

    private void register(LongAsyncCounter counter) {
        if (counter != LongAsyncCounter.NOOP) {
            add(counter::close);
        }
    }

    private synchronized void add(Runnable closer) {
        if (closed) {
            closer.run();
        } else {
            closers.add(closer);
        }
    }

    /** Unregisters the asynchronous instruments; idempotent. */
    @Override
    public void close() {
        List<Runnable> toClose;
        synchronized (this) {
            closed = true;
            toClose = List.copyOf(closers);
            closers.clear();
        }
        toClose.forEach(Runnable::run);
    }

    private static <E extends Enum<E>> Map<E, Map<String, Object>> attributes(E[] values, String attribute) {
        Map<E, Map<String, Object>> byValue = new EnumMap<>(values[0].getDeclaringClass());
        for (E value : values) {
            byValue.put(value, Map.of(attribute, value.name().toLowerCase(Locale.ROOT)));
        }
        return Map.copyOf(byValue);
    }
}
