/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * The timeout of an ES|QL query, which is the same for {@code POST /_query}, {@code POST /_query/async} and
 * {@code POST /_query/stream}.
 * <p>
 * The clock starts when the request arrives, before it waits to be run, so the time a query spends queued counts against its timeout. When
 * the timeout passes, the task of the query is cancelled, with a reason that identifies the cancellation as a timeout. A query that ends
 * because of that cancellation fails with an {@link EsqlQueryTimeoutException}, see {@link #translate}.
 * <p>
 * The timeout is not the {@code keep_alive} of an async query, which is how long its results are kept, and which a request for the
 * results can extend. The timeout of a query never changes once its request has arrived.
 */
public final class EsqlQueryTimeout {
    private static final Logger logger = LogManager.getLogger(EsqlQueryTimeout.class);

    /** What a cancellation reason starts with when the cancellation is a timeout. */
    static final String REASON_PREFIX = "ES|QL query timed out after [";

    private static final Releasable NOTHING_TO_RELEASE = () -> {};

    private final ThreadPool threadPool;
    private final TaskManager taskManager;
    private volatile TimeValue defaultTimeout = TimeValue.MINUS_ONE;
    private volatile TimeValue maxTimeout = TimeValue.MINUS_ONE;

    public EsqlQueryTimeout(ClusterService clusterService, ThreadPool threadPool, TaskManager taskManager) {
        this.threadPool = threadPool;
        this.taskManager = taskManager;
        // While the feature is off the settings do not exist, and no query has a timeout.
        if (EsqlPlugin.QUERY_TIMEOUT_FEATURE_FLAG.isEnabled()) {
            clusterService.getClusterSettings().initializeAndWatch(EsqlPlugin.QUERY_DEFAULT_TIMEOUT, v -> defaultTimeout = v);
            clusterService.getClusterSettings().initializeAndWatch(EsqlPlugin.QUERY_MAX_TIMEOUT, v -> maxTimeout = v);
        }
    }

    /**
     * Starts the timeout of a request that has just arrived: works out how long the query may take, records when it times out in the
     * request, and schedules the cancellation of {@code task}. Schedules nothing for a query that has no timeout.
     *
     * @return the timeout of the request, which the caller closes when the query ends
     * @throws IllegalArgumentException if the request asks for a timeout that is not allowed
     */
    public Timeout start(CancellableTask task, EsqlQueryRequest request) {
        TimeValue timeout = resolve(request.timeout());
        Timeout handle = new Timeout(task);
        if (timeout.nanos() < 0) {
            return handle;
        }
        request.timeout(timeout);
        request.deadlineNanos(threadPool.relativeTimeInNanos() + timeout.nanos());
        handle.cancellation = scheduleCancellation(task, request, handle::onExpired);
        return handle;
    }

    /**
     * The timeout of one request that has just arrived, while it waits to start and while it runs.
     * <p>
     * A request that waits for a thread is not running, and nothing would complete it until it gets one, which can be a long time when
     * the pool is busy: that is the time the timeout is there to bound. So when the timeout passes before the request started, the
     * listener from {@link #wrap} is failed at once, and the request that gets its thread later finds its task cancelled and does not run.
     * A request that started is left to its cancellation, which ends the query and reports it.
     */
    public static final class Timeout implements Releasable {
        private final CancellableTask task;
        private final AtomicBoolean started = new AtomicBoolean();
        private volatile boolean expired;
        private volatile Consumer<Exception> failQueued;
        private volatile Releasable cancellation = NOTHING_TO_RELEASE;

        private Timeout(CancellableTask task) {
            this.task = task;
        }

        /**
         * Records that the request left the queue and is about to run. Called from the thread that runs it, before anything else it does,
         * so that a timeout that passes from now on is left to the cancellation of the task.
         */
        public void markStarted() {
            started.set(true);
        }

        /**
         * Wraps {@code listener}: it is completed once, a failure caused by the timeout is reported as one (see {@link #translate}),
         * and the scheduled cancellation is stopped when it completes. It is also what a timeout that passes while the request
         * is queued fails.
         */
        public <T> ActionListener<T> wrap(ActionListener<T> listener) {
            ActionListener<T> once = ActionListener.notifyOnce(listener.delegateResponse((l, e) -> l.onFailure(translate(task, e))));
            failQueued = once::onFailure;
            if (expired) {
                // The timeout passed before there was a listener to fail.
                failIfQueued();
            }
            return ActionListener.runBefore(once, this::close);
        }

        /** Called by the scheduled cancellation, once it has cancelled the task. */
        private void onExpired() {
            expired = true;
            failIfQueued();
        }

        private void failIfQueued() {
            Consumer<Exception> fail = failQueued;
            if (fail != null && started.get() == false) {
                fail.accept(new TaskCancelledException(Objects.requireNonNullElse(task.getReasonCancelled(), "task cancelled")));
            }
        }

        /** Stops the scheduled cancellation, if the request has one. */
        @Override
        public void close() {
            cancellation.close();
        }
    }

    /**
     * Schedules the cancellation of {@code task} at the deadline that {@link #start} set in {@code request}, for a task that is not the
     * one {@link #start} was given, such as the task of an async query, which goes on after the task of its submission is done. Does
     * nothing for a request that has no deadline.
     *
     * @return what stops the scheduled cancellation, which the caller closes when the query ends
     */
    public Releasable continueFor(CancellableTask task, EsqlQueryRequest request) {
        if (request.deadlineNanos() == EsqlQueryRequest.NO_DEADLINE) {
            return NOTHING_TO_RELEASE;
        }
        return scheduleCancellation(task, request, () -> {});
    }

    /**
     * How long a query may take: what the request asked for, or else the cluster default. A query that asks for nothing and has no
     * default is capped by the maximum, when there is one.
     *
     * A negative value is {@code -1}, in whatever unit: a {@link TimeValue} holds no other negative, and the parser of the request does
     * not accept one. It is compared in nanoseconds, as {@code -1} of a unit smaller than a millisecond is no milliseconds at all.
     *
     * @param requested what the request asked for, or {@code null}; a negative value asks for no limit
     * @return the timeout, which is negative for a query that has none
     * @throws IllegalArgumentException if the request asks for a timeout that is not allowed
     */
    TimeValue resolve(@Nullable TimeValue requested) {
        TimeValue max = maxTimeout;
        boolean hasMax = max.nanos() >= 0;
        if (requested == null) {
            TimeValue resolved = defaultTimeout;
            return hasMax && (resolved.nanos() < 0 || resolved.nanos() > max.nanos()) ? max : resolved;
        }
        if (hasMax && (requested.nanos() < 0 || requested.nanos() > max.nanos())) {
            throw new IllegalArgumentException(
                "Timeout for request ("
                    + (requested.nanos() < 0 ? "none" : requested.toString())
                    + ") is too large. It must be less than or equal to ("
                    + max
                    + ")."
            );
        }
        return requested;
    }

    private Releasable scheduleCancellation(CancellableTask task, EsqlQueryRequest request, Runnable afterCancelled) {
        long delayNanos = Math.max(request.deadlineNanos() - threadPool.relativeTimeInNanos(), 0L);
        String reason = REASON_PREFIX + request.timeout() + "]";
        Scheduler.ScheduledCancellable cancellation = threadPool.schedule(new AbstractRunnable() {
            @Override
            public void onFailure(Exception e) {
                logger.warn("failed to cancel a query that timed out", e);
            }

            @Override
            protected void doRun() {
                taskManager.cancelTaskAndDescendants(task, reason, false, ActionListener.noop());
                afterCancelled.run();
            }
        }, TimeValue.timeValueNanos(delayNanos), threadPool.generic());
        return cancellation::cancel;
    }

    /**
     * Turns the failure of a query whose task was cancelled by its timeout into an {@link EsqlQueryTimeoutException}. A failure of any
     * other kind, and a cancellation for any other reason, is returned as it is. It can be applied more than once to the same failure.
     */
    public static Exception translate(Task task, Exception failure) {
        if (failure instanceof EsqlQueryTimeoutException) {
            return failure;
        }
        if (task instanceof CancellableTask cancellable && cancellable.isCancelled()) {
            String reason = cancellable.getReasonCancelled();
            boolean cancelledByTimeout = reason != null && reason.startsWith(REASON_PREFIX);
            if (cancelledByTimeout && ExceptionsHelper.unwrap(failure, TaskCancelledException.class) != null) {
                return new EsqlQueryTimeoutException(reason, failure);
            }
        }
        return failure;
    }

    /**
     * Wraps {@code listener} so that the query's timeout ends with it: when it completes, in either way, the scheduled cancellation is
     * stopped, and a failure caused by the timeout is reported as such, see {@link #translate}.
     */
    public static <T> ActionListener<T> endingWith(Task task, Releasable cancellation, ActionListener<T> listener) {
        return ActionListener.runBefore(listener.delegateResponse((l, e) -> l.onFailure(translate(task, e))), cancellation::close);
    }
}
