/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.compute.EsqlRefCountingListener;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;

import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * An {@link ExchangeSourceHandler} asynchronously fetches pages and status from multiple {@link RemoteSink}s
 * and feeds them to its {@link ExchangeSource}, which are created using the {@link #createExchangeSource()}) method.
 * {@link RemoteSink}s are added using the {@link #addRemoteSink(RemoteSink, boolean, Runnable, int, ActionListener)}) method.
 *
 * @see #createExchangeSource()
 * @see #addRemoteSink(RemoteSink, boolean, Runnable, int, ActionListener)
 */
public final class ExchangeSourceHandler {
    /**
     * Setting for the number of concurrent client instances for fetching pages from a remote sink.
     * Multiple instances improve throughput by allowing concurrent page fetching.
     *
     * @see #addRemoteSink(RemoteSink, boolean, Runnable, int, ActionListener)
     */
    public static final Setting<Integer> CONCURRENT_CLIENTS_SETTING = Setting.intSetting("exchange_concurrent_clients", 2);

    /**
     * Gets the configured number of concurrent clients from settings.
     */
    public static int getConcurrentClients(Settings settings) {
        return CONCURRENT_CLIENTS_SETTING.get(settings);
    }

    private final ExchangeBuffer buffer;
    private final Executor fetchExecutor;

    private final PendingInstances outstandingSinks;
    private final PendingInstances outstandingSources;
    // Track if this exchange source should abort. There is no need to track the actual failure since the actual failure
    // should be notified via #addRemoteSink(RemoteSink, boolean, Runnable, int, ActionListener).
    private volatile boolean aborted = false;

    private final AtomicInteger nextSinkId = new AtomicInteger();
    private final Map<Integer, RemoteSink> remoteSinks = ConcurrentCollections.newConcurrentMap();
    private final SubscribableListener<Void> inputsStopped = new SubscribableListener<>();
    /** What the sinks said when they were asked to stop their inputs, once they are. */
    private final AtomicReference<SubscribableListener<Boolean>> stopInputsResult = new AtomicReference<>();

    /**
     * Creates a new ExchangeSourceHandler.
     *
     * @param maxBufferSize      the maximum size of the exchange buffer. A larger buffer reduces ``pauses`` but uses more memory,
     *                           which could otherwise be allocated for other purposes.
     * @param fetchExecutor      the executor used to fetch pages.
     */
    public ExchangeSourceHandler(int maxBufferSize, Executor fetchExecutor) {
        this.buffer = new ExchangeBuffer(maxBufferSize);
        this.fetchExecutor = fetchExecutor;
        this.outstandingSinks = new PendingInstances(() -> buffer.finish(false));
        this.outstandingSources = new PendingInstances(() -> finishEarly(true, ActionListener.noop()));
    }

    public boolean isFinished() {
        return buffer.isFinished();
    }

    /** Whether the exchange takes no more pages, though some may still be queued. */
    public boolean noMoreInputs() {
        return buffer.noMoreInputs();
    }

    /**
     * Adds a listener that completes, on any thread, when this source will take no more pages.
     */
    public void addCompletionListener(ActionListener<Void> listener) {
        buffer.addCompletionListener(listener);
    }

    private void checkFailure() {
        if (aborted) {
            throw new TaskCancelledException("remote sinks failed");
        }
    }

    private class ExchangeSourceImpl implements ExchangeSource {
        private boolean finished;

        ExchangeSourceImpl() {
            outstandingSources.trackNewInstance();
        }

        @Override
        public Page pollPage() {
            checkFailure();
            return buffer.pollPage();
        }

        @Override
        public boolean isFinished() {
            checkFailure();
            return finished || buffer.isFinished();
        }

        @Override
        public IsBlockedResult waitForReading() {
            return buffer.waitForReading();
        }

        @Override
        public void finish() {
            if (finished == false) {
                finished = true;
                outstandingSources.finishInstance();
            }
        }

        @Override
        public int bufferSize() {
            return buffer.size();
        }
    }

    /**
     * Create a new {@link ExchangeSource} for exchanging data
     *
     * @see ExchangeSinkOperator
     */
    public ExchangeSource createExchangeSource() {
        return new ExchangeSourceImpl();
    }

    /**
     * If we continue fetching pages using the same thread, we risk encountering a StackOverflow error.
     * On the other hand, if we fork when receiving a reply on the same thread, we add unnecessary overhead
     * from thread scheduling and context switching. LoopControl can be used to avoid these issues.
     */
    private static class LoopControl {
        enum Status {
            RUNNING,
            EXITING,
            EXITED
        }

        private final Thread startedThread;
        private Status status = Status.RUNNING;

        LoopControl() {
            this.startedThread = Thread.currentThread();
        }

        boolean isRunning() {
            return status == Status.RUNNING;
        }

        boolean tryResume() {
            if (startedThread == Thread.currentThread() && status != Status.EXITED) {
                status = Status.RUNNING;
                return true;
            } else {
                return false;
            }
        }

        void exiting() {
            status = Status.EXITING;
        }

        void exited() {
            status = Status.EXITED;
        }
    }

    /**
     * Wraps {@link RemoteSink} with a fetch loop and error handling
     */
    private final class RemoteSinkFetcher {
        private volatile boolean finished = false;
        private final RemoteSink remoteSink;
        private final boolean failFast;
        private final Consumer<Page> onPageFetched;
        private final ActionListener<Void> completionListener;

        RemoteSinkFetcher(RemoteSink remoteSink, boolean failFast, Consumer<Page> onPageFetched, ActionListener<Void> completionListener) {
            outstandingSinks.trackNewInstance();
            this.remoteSink = remoteSink;
            this.onPageFetched = onPageFetched;
            this.failFast = failFast;
            this.completionListener = completionListener;
        }

        void fetchPage() {
            final LoopControl loopControl = new LoopControl();
            while (loopControl.isRunning()) {
                loopControl.exiting();
                // finish other sinks if one of them failed or source no longer need pages.
                boolean toFinishSinks = buffer.noMoreInputs() || aborted;
                // fetchPageAsync never throws and always completes its listener
                remoteSink.fetchPageAsync(toFinishSinks, ActionListener.wrap(resp -> {
                    Page page = resp.takePage();
                    if (page != null) {
                        onPageFetched.accept(page); // does not throw
                        buffer.addPage(page);
                    }
                    if (resp.finished()) {
                        onSinkComplete();
                    } else {
                        IsBlockedResult future = buffer.waitForWriting();
                        if (future.listener().isDone()) {
                            if (loopControl.tryResume() == false) {
                                fetchPage();
                            }
                        } else {
                            future.listener().addListener(ActionListener.wrap(unused -> {
                                if (loopControl.tryResume() == false) {
                                    fetchExecutor.execute(this::fetchPage);
                                }
                            }, this::onSinkFailed));
                        }
                    }
                }, this::onSinkFailed));
            }
            loopControl.exited();
        }

        void onSinkFailed(Exception e) {
            if (failFast) {
                aborted = true;
            }
            buffer.waitForReading().listener().onResponse(null); // resume the Driver if it is being blocked on reading
            if (finished == false) {
                finished = true;
                // RemoteSink#close never throws and always completes its listener
                remoteSink.close(ActionListener.running(() -> {
                    outstandingSinks.finishInstance();
                    completionListener.onFailure(e);
                }));
            }
        }

        void onSinkComplete() {
            if (finished == false) {
                finished = true;
                outstandingSinks.finishInstance();
                completionListener.onResponse(null);
            }
        }
    }

    /**
     * Add a remote sink as a new data source of this handler. The handler will start fetching data from this remote sink intermediately.
     *
     * @param remoteSink    the remote sink
     * @param failFast      determines how failures in this remote sink are handled:
     *                      - If {@code false}, failures from this remote sink will not cause the exchange source to abort.
     *                      Callers must handle these failures notified via {@code listener}.
     *                      - If {@code true}, failures from this remote sink will cause the exchange source to abort.
     *
     * @param onPageFetched a callback that will be called when a page is fetched from the remote sink
     * @param instances     the number of concurrent ``clients`` that this handler should use to fetch pages.
     *                      More clients reduce latency, but add overhead.
     * @param listener      a listener that will be notified when the sink fails or completes. Callers must handle failures notified via
     *                      this listener.
     * @see ExchangeSinkHandler#fetchPageAsync(boolean, ActionListener)
     */
    public void addRemoteSink(
        RemoteSink remoteSink,
        boolean failFast,
        Runnable onPageFetched,
        int instances,
        ActionListener<Void> listener
    ) {
        addRemoteSink(remoteSink, failFast, page -> onPageFetched.run(), instances, listener);
    }

    /**
     * Like {@link #addRemoteSink(RemoteSink, boolean, Runnable, int, ActionListener)}, and {@code onPageFetched} gets each page
     * that arrives, before the buffer takes it. It must not throw, and must not keep the page: the buffer can discard it, for
     * example once the source finished.
     */
    public void addRemoteSink(
        RemoteSink remoteSink,
        boolean failFast,
        Consumer<Page> onPageFetched,
        int instances,
        ActionListener<Void> listener
    ) {
        final int sinkId = nextSinkId.incrementAndGet();
        remoteSinks.put(sinkId, remoteSink);
        if (inputsStopped()) {
            // Added while or after the others were asked
            remoteSink.stopInputs(ActionListener.noop());
        }
        final ActionListener<Void> sinkListener = ActionListener.assertAtLeastOnce(
            ActionListener.notifyOnce(ActionListener.runBefore(listener, () -> remoteSinks.remove(sinkId)))
        );
        try (var refs = new EsqlRefCountingListener(ActionListener.releaseAfter(sinkListener, addEmptySink()))) {
            for (int i = 0; i < instances; i++) {
                fetchExecutor.execute(new ActionRunnable<>(refs.acquire()) {
                    @Override
                    protected void doRun() {
                        var fetcher = new RemoteSinkFetcher(remoteSink, failFast, onPageFetched, this.listener);
                        fetcher.fetchPage();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        if (failFast) {
                            aborted = true;
                        }
                        buffer.waitForReading().listener().onResponse(null); // resume the Driver if it is being blocked on reading
                        remoteSink.close(this.listener);
                    }
                });
            }
        }
    }

    /**
     * Links this exchange source with an empty/dummy remote sink. The purpose of this is to prevent this exchange source from finishing
     * until we have performed other async actions, such as linking actual remote sinks.
     *
     * @return a Releasable that should be called when the caller no longer needs to prevent the exchange source from completing.
     */
    public Releasable addEmptySink() {
        outstandingSinks.trackNewInstance();
        return outstandingSinks::finishInstance;
    }

    /**
     * Gracefully terminates the exchange source early by instructing all remote exchange sinks to stop their computations.
     * This can happen when the exchange source has accumulated enough data (e.g., reaching the LIMIT) or when users want to
     * see the current result immediately.
     *
     * @param drainingPages whether to discard pages already fetched in the exchange
     */
    public void finishEarly(boolean drainingPages, ActionListener<Void> listener) {
        buffer.finish(drainingPages);
        try (EsqlRefCountingListener refs = new EsqlRefCountingListener(listener)) {
            for (RemoteSink remoteSink : remoteSinks.values()) {
                // RemoteSink#close never throws and always completes its listener
                remoteSink.close(refs.acquire());
            }
        }
    }

    /** Whether {@link #stopInputs} was called: the sinks that are added from now on are asked to stop their inputs right away. */
    public boolean inputsStopped() {
        return inputsStopped.isDone();
    }

    /** Adds a listener that completes, on any thread, once {@link #stopInputs} is called. */
    public void addInputsStoppedListener(ActionListener<Void> listener) {
        inputsStopped.addListener(listener);
    }

    /**
     * Asks every remote exchange sink to stop what feeds it, see {@link RemoteSink#stopInputs}. This source keeps fetching pages.
     *
     * @param listener told whether any sink stopped a driver. A sink that fails to answer counts as one that did not. Asking again
     *     does not ask the sinks again, and tells what they said the first time.
     */
    public void stopInputs(ActionListener<Boolean> listener) {
        SubscribableListener<Boolean> result = new SubscribableListener<>();
        SubscribableListener<Boolean> first = stopInputsResult.compareAndExchange(null, result);
        if (first != null) {
            // The sinks were asked before, and what they said then stands: one that stopped a driver may be gone by now, with what
            // the driver finished with still on its way here, so that asking again would say that nothing was stopped.
            first.addListener(listener);
            return;
        }
        result.addListener(listener);
        inputsStopped.onResponse(null);
        AtomicBoolean stopped = new AtomicBoolean();
        try (EsqlRefCountingListener refs = new EsqlRefCountingListener(result.map(v -> stopped.get()))) {
            for (RemoteSink remoteSink : remoteSinks.values()) {
                ActionListener<Void> ref = refs.acquire();
                remoteSink.stopInputs(ActionListener.wrap(cut -> {
                    if (cut) {
                        stopped.set(true);
                    }
                    ref.onResponse(null);
                }, e -> ref.onResponse(null)));
            }
        }
    }

    private static class PendingInstances {
        private final AtomicInteger instances = new AtomicInteger();
        private final SubscribableListener<Void> completion = new SubscribableListener<>();

        PendingInstances(Runnable onComplete) {
            completion.addListener(ActionListener.running(onComplete));
        }

        void trackNewInstance() {
            int refs = instances.incrementAndGet();
            assert refs > 0;
        }

        void finishInstance() {
            int refs = instances.decrementAndGet();
            assert refs >= 0;
            if (refs == 0) {
                completion.onResponse(null);
            }
        }
    }

}
