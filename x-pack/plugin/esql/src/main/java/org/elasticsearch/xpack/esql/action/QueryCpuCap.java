/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.DriverStatus;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * The cap on the CPU time of one query that reads an external source ({@link ExternalSourceSettings#MAX_QUERY_CPU_TIME}).
 * <p>
 * The cap is enforced from <em>measured</em> CPU, which is never more than the CPU that was spent. So a query is cut only when what
 * has been measured already proves that the cap is exceeded, never on an estimate, and a query that stays under the cap is never
 * cut. The price is that a query can run past the cap by what is spent before it is measured.
 * <p>
 * A query that exceeds the cap fails with an {@link ElasticsearchStatusException} that carries the metadata {@link #METADATA_KEY}.
 * Exception metadata crosses the wire with the exception, so a data node can fail its part of the query with it and the
 * coordinator recognises it with {@link #isExceeded}, without a new exception type and so without a new transport version.
 * A query that failed that way is reported as cancelled, not as failed: see {@code PlanExecutor#outcomeOf}.
 */
public final class QueryCpuCap {
    private static final Logger logger = LogManager.getLogger(QueryCpuCap.class);

    /** The metadata of the exception of a query that exceeded the cap. Must start with {@code es.}. */
    public static final String METADATA_KEY = "es.esql.quota_terminated";

    private QueryCpuCap() {}

    /** The failure of a query that used {@code usedNanos} of CPU, which is more than the cap of {@code capNanos}. */
    public static ElasticsearchStatusException exceeded(long capNanos, long usedNanos) {
        // 400 rather than 429: the same query would exceed the cap again, so a client must not retry it as is
        ElasticsearchStatusException e = new ElasticsearchStatusException(
            "query exceeded the maximum CPU time of [{}] set by [{}]: at least [{}] was used",
            RestStatus.BAD_REQUEST,
            TimeValue.timeValueNanos(capNanos),
            ExternalSourceSettings.MAX_QUERY_CPU_TIME.getKey(),
            TimeValue.timeValueNanos(usedNanos)
        );
        e.addMetadata(METADATA_KEY, "true");
        return e;
    }

    /** Whether {@code failure}, or anything it was caused by or suppressed, is the failure of a query that exceeded the cap. */
    public static boolean isExceeded(@Nullable Throwable failure) {
        return find(failure) != null;
    }

    /** The failure of a query that exceeded the cap in {@code failure}, what caused it or what it suppressed, or {@code null}. */
    @Nullable
    private static ElasticsearchException find(@Nullable Throwable failure) {
        if (failure == null) {
            return null;
        }
        return ExceptionsHelper.<ElasticsearchException>unwrapCausesAndSuppressed(
            failure,
            t -> t instanceof ElasticsearchException e && isMarked(e)
        ).orElse(null);
    }

    private static boolean isMarked(ElasticsearchException e) {
        return e.getMetadata(METADATA_KEY) != null;
    }

    /**
     * The failure to report for a query that ended with {@code failure}. A query that was cut by the cap is cancelled, and the
     * exception that comes out of a cancelled query is not deterministic, so the failure that names the cap is reported instead,
     * whether it is {@code failure} itself, something it wraps or suppresses, or what was recorded when the query was cut.
     * Records on {@code executionInfo} that the query exceeded the cap if {@code failure} carries it, which is how a cap that a
     * data node enforced is known to the coordinator.
     */
    public static Exception resolve(Exception failure, EsqlExecutionInfo executionInfo) {
        ElasticsearchException exceeded = find(failure);
        if (exceeded != null) {
            executionInfo.recordCpuCapExceeded(exceeded);
        }
        Exception recorded = executionInfo.cpuCapFailure();
        if (recorded == null) {
            return failure;
        }
        // a failure of another node that came first is not hidden by the cap that was noticed during the teardown; a cancel says nothing
        if (exceeded == null && ExceptionsHelper.unwrap(failure, TaskCancelledException.class) == null) {
            recorded.addSuppressed(failure);
        }
        return recorded;
    }

    /** The CPU time that {@code info} bills for the drivers of a compute that has finished: the two terms of {@link #executionCpuNanos}. */
    public static long executionCpuNanos(DriverCompletionInfo info) {
        return info.cpuNanos() + info.readCpuNanos();
    }

    /**
     * The CPU time the drivers have used so far, as measured: the thread CPU of the drivers and the CPU of the format readers on
     * their own threads. They are the two terms that are billed for execution ({@code cpu_nanos} and {@code read_cpu_nanos}) and
     * are added up here the way {@code DriverCompletionInfo} adds them up, so a driver is not counted twice. It is as fresh as the
     * last status update of each driver.
     */
    public static long executionCpuNanos(List<Driver> drivers) {
        long nanos = 0;
        for (Driver driver : drivers) {
            DriverStatus status = driver.status();
            nanos += status.cpuNanos();
            for (OperatorStatus operator : status.completedOperators()) {
                nanos += operator.readCpuNanos();
            }
            for (OperatorStatus operator : status.activeOperators()) {
                nanos += operator.readCpuNanos();
            }
        }
        return nanos;
    }

    /**
     * Watches the drivers of one compute and, when the CPU they used, added to {@code baseline}, exceeds the cap, tells
     * {@code onExceeded} once with the failure to fail the compute with.
     * <p>
     * {@code baseline} is the CPU of the query that is known and is not in these drivers: planning and split discovery, and the work
     * of the computes of the query that have finished. A watcher must be {@link #close closed} before the result of its compute is
     * delivered: after that, the drivers are in the baseline, and counting them again could cut a query that is under the cap.
     * Closing waits for a check that is under way, so no CPU is read after it returns; the callback of a check that found the cap
     * exceeded can still be delivered afterwards, and must tolerate a compute that is already over.
     */
    public static final class Watcher implements Releasable {
        private final long capNanos;
        private final LongSupplier baselineNanos;
        private final LongSupplier driversNanos;
        private final Consumer<ElasticsearchStatusException> onExceeded;
        private boolean closed;
        private boolean fired;
        private Scheduler.Cancellable scheduled;

        public Watcher(long capNanos, LongSupplier baselineNanos, List<Driver> drivers, Consumer<ElasticsearchStatusException> onExceeded) {
            this(capNanos, baselineNanos, () -> executionCpuNanos(drivers), onExceeded);
        }

        /** Visible for testing, which has no drivers: {@code driversNanos} reads what they used. */
        Watcher(long capNanos, LongSupplier baselineNanos, LongSupplier driversNanos, Consumer<ElasticsearchStatusException> onExceeded) {
            assert capNanos > 0 : "no cap to watch";
            this.capNanos = capNanos;
            this.baselineNanos = baselineNanos;
            this.driversNanos = driversNanos;
            this.onExceeded = onExceeded;
        }

        /**
         * Starts the periodic check, on the generic pool: it only reads statuses and never blocks. Drivers publish their CPU every
         * {@code statusInterval}, so that is as often as there is something new to see.
         * <p>
         * Never throws: the drivers are already running, and the pool refuses the check while the node shuts down. The cap is best
         * effort, so a compute that cannot be watched is left to run, rather than failing a compute that has already started.
         */
        public void start(ThreadPool threadPool, TimeValue statusInterval) {
            synchronized (this) {
                if (closed == false) {
                    TimeValue interval = statusInterval.nanos() > 0 ? statusInterval : TimeValue.timeValueSeconds(1);
                    try {
                        scheduled = threadPool.scheduleWithFixedDelay(this::check, interval, threadPool.generic());
                    } catch (Exception e) {
                        logger.debug("could not schedule the check of the CPU cap", e);
                    }
                }
            }
        }

        /** Adds up the CPU now. Package private for tests, which run it without a thread pool. */
        void check() {
            ElasticsearchStatusException exceeded = null;
            synchronized (this) {
                if (closed || fired) {
                    return;
                }
                long used = baselineNanos.getAsLong() + driversNanos.getAsLong();
                if (used > capNanos) {
                    fired = true;
                    exceeded = exceeded(capNanos, used);
                }
            }
            // outside the lock: cancelling the drivers can run their pending tasks, and a driver that finishes closes the watcher
            if (exceeded != null) {
                onExceeded.accept(exceeded);
            }
        }

        @Override
        public synchronized void close() {
            closed = true;
            if (scheduled != null) {
                scheduled.cancel();
            }
        }
    }
}
