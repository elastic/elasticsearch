/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.transport.Transports;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * {@link ExchangeService} is responsible for exchanging pages between exchange sinks and sources on the same or different nodes.
 * It holds a map of {@link ExchangeSinkHandler} instances for each node in the cluster to serve {@link ExchangeRequest}s
 * To connect exchange sources to exchange sinks,
 * use {@link ExchangeSourceHandler#addRemoteSink(RemoteSink, boolean, Runnable, int, ActionListener)}.
 */
public final class ExchangeService extends AbstractLifecycleComponent {

    private static final Logger logger = LogManager.getLogger(ExchangeService.class);

    // TODO: Make this a child action of the data node transport to ensure that exchanges
    // are accessed only by the user initialized the session.
    public static final String EXCHANGE_ACTION_NAME = "internal:data/read/esql/exchange";
    public static final String EXCHANGE_ACTION_NAME_FOR_CCS = "cluster:internal:data/read/esql/exchange";

    public static final String OPEN_EXCHANGE_ACTION_NAME = "internal:data/read/esql/open_exchange";
    private static final String OPEN_EXCHANGE_ACTION_NAME_FOR_CCS = "cluster:internal:data/read/esql/open_exchange";

    public static final String BATCH_EXCHANGE_STATUS_ACTION_NAME = "internal:data/read/esql/batch_exchange_status";

    /**
     * The time interval for an exchange sink handler to be considered inactive and subsequently
     * removed from the exchange service if no sinks are attached (i.e., no computation uses that sink handler).
     */
    public static final String INACTIVE_SINKS_INTERVAL_SETTING = "esql.exchange.sink_inactive_interval";
    public static final TimeValue INACTIVE_SINKS_INTERVAL_DEFAULT = TimeValue.timeValueMinutes(5);

    private final ThreadPool threadPool;
    private final Executor executor;
    private final BlockFactory blockFactory;

    private final Map<String, ExchangeSinkHandler> sinks = ConcurrentCollections.newConcurrentMap();
    /**
     * Exchange ids removed because the coordinator sent {@code sourcesFinished}. A compute request that has not yet
     * resolved its sink treats this as "do not start a driver" rather than a missing exchange. Entries expire so a
     * node does not retain one id per early-finished query. The deadline is fixed, not the inactive-sink interval:
     * tests shorten that interval to a few seconds, which is shorter than a data-node request can take to arrive.
     */
    private final Map<String, Long> sourcesFinishedSinks = ConcurrentCollections.newConcurrentMap();
    /**
     * Exchange ids with a cancelled fetch, including sinks that stay registered for their owner. A compute request that
     * has not yet resolved such a sink fails as cancelled rather than with a missing exchange, which would replace the
     * query's own error. It must not complete empty: a fetch can be cancelled without its query, and an empty compute
     * would then drop this node's rows from a result that is not marked partial. A close that the coordinator sends
     * afterwards is still recorded in {@link #sourcesFinishedSinks}, and that one wins. Entries expire like
     * {@link #sourcesFinishedSinks}.
     */
    private final Map<String, CancelledSink> cancelledSinks = ConcurrentCollections.newConcurrentMap();
    private static final long SINK_MARKER_REMEMBER_NANOS = TimeUnit.MINUTES.toNanos(5);

    /** Why a fetch on an exchange was cancelled, for the failure a late compute request gets, and when to forget it. */
    private record CancelledSink(String reason, long expiresAtNanos) {}

    private final Map<String, ExchangeSourceHandler> exchangeSources = ConcurrentCollections.newConcurrentMap();
    private final Map<String, LocalExchange> localExchanges = ConcurrentCollections.newConcurrentMap();
    // Registry for bidirectional batch exchange servers, keyed by serverToClientId
    private final Map<String, BidirectionalBatchExchangeServer> batchExchangeServers = ConcurrentCollections.newConcurrentMap();

    public ExchangeService(Settings settings, ThreadPool threadPool, String executorName, BlockFactory blockFactory) {
        this.threadPool = threadPool;
        this.executor = threadPool.executor(executorName);
        this.blockFactory = blockFactory;
        final var inactiveInterval = settings.getAsTime(INACTIVE_SINKS_INTERVAL_SETTING, INACTIVE_SINKS_INTERVAL_DEFAULT);
        // Run the reaper every half of the keep_alive interval
        this.threadPool.scheduleWithFixedDelay(
            new InactiveSinksReaper(threadPool, inactiveInterval),
            TimeValue.timeValueMillis(Math.max(1, inactiveInterval.millis() / 2)),
            executor
        );
    }

    public void registerTransportHandler(TransportService transportService) {
        transportService.registerRequestHandler(EXCHANGE_ACTION_NAME, this.executor, ExchangeRequest::new, new ExchangeTransportAction());
        transportService.registerRequestHandler(
            OPEN_EXCHANGE_ACTION_NAME,
            this.executor,
            OpenExchangeRequest::new,
            new OpenExchangeRequestHandler()
        );

        // This allows the system user access this action when executed over CCS and the API key based security model is in use
        transportService.registerRequestHandler(
            EXCHANGE_ACTION_NAME_FOR_CCS,
            this.executor,
            ExchangeRequest::new,
            new ExchangeTransportAction()
        );
        transportService.registerRequestHandler(
            OPEN_EXCHANGE_ACTION_NAME_FOR_CCS,
            this.executor,
            OpenExchangeRequest::new,
            new OpenExchangeRequestHandler()
        );

        // Register batch exchange status handler once (singleton pattern)
        // This handler routes requests to the appropriate server based on exchangeId
        transportService.registerRequestHandler(
            BATCH_EXCHANGE_STATUS_ACTION_NAME,
            this.executor,
            BatchExchangeStatusRequest::new,
            new TransportRequestHandler<BatchExchangeStatusRequest>() {
                @Override
                public void messageReceived(BatchExchangeStatusRequest request, TransportChannel channel, Task task) throws Exception {
                    final String exchangeId = request.exchangeId();
                    BidirectionalBatchExchangeServer server = batchExchangeServers.get(exchangeId);
                    if (server != null) {
                        server.handleBatchExchangeStatusRequest(request, channel, task);
                    } else {
                        logger.warn("Received BatchExchangeStatusRequest for unknown exchangeId={}", exchangeId);
                        channel.sendResponse(
                            new BatchExchangeStatusResponse(new ResourceNotFoundException("exchange [{}] not found", exchangeId))
                        );
                    }
                }
            }
        );
    }

    /**
     * Register a bidirectional batch exchange server.
     * The server will receive BatchExchangeStatusRequest messages for its exchangeId.
     */
    public void registerBatchExchangeServer(String serverToClientId, BidirectionalBatchExchangeServer server) {
        if (batchExchangeServers.putIfAbsent(serverToClientId, server) != null) {
            throw new IllegalStateException("batch exchange server for id [" + serverToClientId + "] already exists");
        }
    }

    /**
     * Unregister a bidirectional batch exchange server.
     */
    public void unregisterBatchExchangeServer(String serverToClientId) {
        batchExchangeServers.remove(serverToClientId);
    }

    /**
     * Creates an {@link ExchangeSinkHandler} for the specified exchange id.
     *
     * @throws IllegalStateException if a sink handler for the given id already exists
     */
    public ExchangeSinkHandler createSinkHandler(String exchangeId, int maxBufferSize) {
        ExchangeSinkHandler sinkHandler = new ExchangeSinkHandler(maxBufferSize, threadPool.relativeTimeInMillisSupplier());
        if (sinks.putIfAbsent(exchangeId, sinkHandler) != null) {
            throw new IllegalStateException("sink exchanger for id [" + exchangeId + "] already exists");
        }
        return sinkHandler;
    }

    /**
     * Returns an exchange sink handler for the given id.
     */
    public ExchangeSinkHandler getSinkHandler(String exchangeId) {
        ExchangeSinkHandler sinkHandler = sinks.get(exchangeId);
        if (sinkHandler == null) {
            throw new ResourceNotFoundException("sink exchanger for id [{}] doesn't exist", exchangeId);
        }
        return sinkHandler;
    }

    /**
     * The open sink for {@code exchangeId}, or {@code null} when the coordinator already finished it with
     * {@code sourcesFinished}. {@code null} means the caller must complete its compute request successfully and
     * must not start a driver: the coordinator has stopped reading, and failing here with
     * {@link ResourceNotFoundException} would replace the original query error. This holds while the close is still
     * unregistering the sink too: the sink is left unclaimed, for the close to unregister.
     * <p>
     * A sink that was never opened still throws {@link ResourceNotFoundException}. The marker is left in place
     * until it expires, so a transport retry of the same compute request also completes empty.
     * <p>
     * A sink with a cancelled fetch throws {@link TaskCancelledException}, which the caller fails its compute request
     * with, also while the cancel is still failing and unregistering it. A cancellation cannot replace the query's own
     * error, and an empty result would drop this node's rows when only the fetch, not the query, was cancelled. When the
     * coordinator also finished the exchange, before or after the cancel, that wins: the coordinator has stopped reading
     * either way.
     * <p>
     * The caller owns the sink it gets: a cancelled fetch leaves it registered for the caller to unregister. See
     * {@link ExchangeSinkHandler#markOwned()}.
     */
    @Nullable
    public ExchangeSinkHandler getSinkHandlerIfOpen(String exchangeId) {
        // Claimed under the map's lock for the id, so a cancelled fetch cannot unregister it between the lookup and the claim.
        final AtomicReference<ExchangeSinkHandler> claimed = new AtomicReference<>();
        sinks.computeIfPresent(exchangeId, (id, handler) -> {
            // The close sets its marker before it finishes the sink, and whichever thread completes the sink unregisters
            // it, which can be after the close was answered. Leave the sink unclaimed for the close to unregister, or for
            // the cancel when a cancelled fetch failed it first, and complete empty below.
            if (sourcesFinishedSinks.containsKey(id)) {
                return handler;
            }
            // The cancel listener sets the marker before it fails the sink and unregisters it unless it is owned. Claiming
            // it in between would keep a failed sink for a compute that may then answer empty. Throwing leaves the mapping
            // as it is, for the cancel listener to remove.
            CancelledSink cancelled = cancelledSinks.get(id);
            if (cancelled != null) {
                throw cancelledException(id, cancelled);
            }
            handler.markOwned();
            claimed.set(handler);
            return handler;
        });
        if (claimed.get() != null) {
            return claimed.get();
        }
        if (sourcesFinishedSinks.containsKey(exchangeId)) {
            return null;
        }
        CancelledSink cancelled = cancelledSinks.get(exchangeId);
        if (cancelled != null) {
            throw cancelledException(exchangeId, cancelled);
        }
        throw new ResourceNotFoundException("sink exchanger for id [{}] doesn't exist", exchangeId);
    }

    private static TaskCancelledException cancelledException(String exchangeId, CancelledSink cancelled) {
        return new TaskCancelledException("exchange [" + exchangeId + "] was cancelled [" + cancelled.reason() + "]");
    }

    /**
     * Gets an existing {@link ExchangeSinkHandler} for the specified exchange id, or creates one if it doesn't exist.
     * This is useful when the sink handler may have been pre-registered (e.g., for test setup coordination).
     * The caller owns the sink: a cancelled fetch leaves it registered for the caller to unregister. See
     * {@link ExchangeSinkHandler#markOwned()}.
     */
    public ExchangeSinkHandler getOrCreateSinkHandler(String exchangeId, int maxBufferSize) {
        return sinks.compute(exchangeId, (id, handler) -> {
            ExchangeSinkHandler owned = handler != null
                ? handler
                : new ExchangeSinkHandler(maxBufferSize, threadPool.relativeTimeInMillisSupplier());
            owned.markOwned();
            return owned;
        });
    }

    /**
     * Removes the exchange sink handler associated with the given exchange id.
     * W will abort the sink handler if the given failure is not null.
     */
    public void finishSinkHandler(String exchangeId, @Nullable Exception failure) {
        final ExchangeSinkHandler sinkHandler = sinks.remove(exchangeId);
        if (sinkHandler != null) {
            if (failure != null) {
                sinkHandler.onFailure(failure);
            }
            assert sinkHandler.isFinished() : "Exchange sink " + exchangeId + " wasn't finished yet";
        }
    }

    /**
     * Opens a remote sink handler on the remote node for the given session ID.
     */
    public static void openExchange(
        TransportService transportService,
        Transport.Connection connection,
        String sessionId,
        int exchangeBuffer,
        Executor responseExecutor,
        ActionListener<Void> listener
    ) {
        transportService.sendRequest(
            connection,
            OPEN_EXCHANGE_ACTION_NAME,
            new OpenExchangeRequest(sessionId, exchangeBuffer),
            TransportRequestOptions.EMPTY,
            new ActionListenerResponseHandler<>(listener.map(unused -> null), in -> ActionResponse.Empty.INSTANCE, responseExecutor)
        );
    }

    /**
     * Remember the exchange source handler for the given session ID.
     * This can be used for async/stop requests.
     */
    public void addExchangeSourceHandler(String sessionId, ExchangeSourceHandler sourceHandler) {
        exchangeSources.put(sessionId, sourceHandler);
    }

    public ExchangeSourceHandler removeExchangeSourceHandler(String sessionId) {
        return exchangeSources.remove(sessionId);
    }

    public void addLocalExchange(String sessionId, LocalExchange exchange) {
        if (localExchanges.putIfAbsent(sessionId, exchange) != null) {
            throw new IllegalStateException("local exchange for session [" + sessionId + "] already exists");
        }
    }

    public LocalExchange removeLocalExchange(String sessionId) {
        return localExchanges.remove(sessionId);
    }

    /**
     * Finishes the session early, i.e., before all sources are finished.
     * It is called by async/stop API and should be called on the node that coordinates the async request.
     * It will close all sources and return the results - unlike cancel, this does not discard the results.
     *
     * @param listener receives {@code true} when an active exchange source was found and closed by this call,
     *                 {@code false} when no session was registered (typically because the query already finished).
     *                 Callers use this to distinguish "STOP actually interrupted execution" from "STOP was a no-op
     *                 because the query had already completed".
     */
    public void finishSessionEarly(String sessionId, ActionListener<Boolean> listener) {
        ExchangeSourceHandler exchangeSource = removeExchangeSourceHandler(sessionId);
        if (exchangeSource != null) {
            exchangeSource.finishEarly(false, listener.map(v -> Boolean.TRUE));
            return;
        }
        LocalExchange localExchange = removeLocalExchange(sessionId);
        if (localExchange != null) {
            localExchange.finish(false);
            listener.onResponse(Boolean.TRUE);
            return;
        }
        listener.onResponse(Boolean.FALSE);
    }

    private static class OpenExchangeRequest extends AbstractTransportRequest {
        private final String sessionId;
        private final int exchangeBuffer;

        OpenExchangeRequest(String sessionId, int exchangeBuffer) {
            this.sessionId = sessionId;
            this.exchangeBuffer = exchangeBuffer;
        }

        OpenExchangeRequest(StreamInput in) throws IOException {
            super(in);
            this.sessionId = in.readString();
            this.exchangeBuffer = in.readVInt();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(sessionId);
            out.writeVInt(exchangeBuffer);
        }
    }

    private class OpenExchangeRequestHandler implements TransportRequestHandler<OpenExchangeRequest> {
        @Override
        public void messageReceived(OpenExchangeRequest request, TransportChannel channel, Task task) throws Exception {
            createSinkHandler(request.sessionId, request.exchangeBuffer);
            channel.sendResponse(ActionResponse.Empty.INSTANCE);
        }
    }

    private class ExchangeTransportAction implements TransportRequestHandler<ExchangeRequest> {
        @Override
        public void messageReceived(ExchangeRequest request, TransportChannel channel, Task exchangeTask) {
            final String exchangeId = request.exchangeId();
            ActionListener<ExchangeResponse> listener = new ActionListener<>() {
                @Override
                public void onResponse(ExchangeResponse response) {
                    // The serialized page is charged to its query until it is written, so a page waiting for a slow reader is charged.
                    new ChannelActionListener<ExchangeResponse>(channel, response.pageBreaker()).onResponse(response);
                }

                @Override
                public void onFailure(Exception e) {
                    new ChannelActionListener<ExchangeResponse>(channel).onFailure(e);
                }
            };
            final ExchangeSinkHandler sinkHandler = sinks.get(exchangeId);
            if (sinkHandler == null) {
                // A cancelled fetch may have removed the sink before this close. The coordinator has stopped reading, so the close is
                // recorded as it is for a sink that is still there, and a late compute request completes empty. Only for an exchange
                // that is remembered already: a close for any other id leaves nothing behind.
                if (request.sourcesFinished() && cancelledSinks.containsKey(exchangeId)) {
                    rememberSourcesFinished(exchangeId);
                }
                listener.onResponse(new ExchangeResponse(null, true));
            } else {
                final CancellableTask task = (CancellableTask) exchangeTask;
                task.addListener(() -> {
                    // A compute on this node unregisters the sink when it ends, but there may be none: the ban refuses a compute
                    // request that arrives after it, and the request may never have been sent. The coordinator does not close a
                    // remote sink once a fetch has been answered as finished, so unregister a sink nobody owns here. An owner
                    // unregisters its own: it may still write pages, such as the batch pages a batch exchange keeps after its
                    // sink finished, which need the sink registered to be discarded. Leave the marker first: from then on a
                    // compute request that looks the sink up fails as cancelled instead of claiming it, and onFailure runs the
                    // sink's completion listeners, which can unregister it.
                    rememberCancelled(exchangeId, task.getReasonCancelled());
                    sinkHandler.onFailure(new TaskCancelledException("request cancelled " + task.getReasonCancelled()));
                    sinks.computeIfPresent(
                        exchangeId,
                        (id, handler) -> handler == sinkHandler && handler.isOwned() == false ? null : handler
                    );
                });
                // Remember the id before the fetch runs. fetchPageAsync(sourcesFinished) finishes the buffer and can
                // remove the handler from a completion listener on this thread; a compute request arriving in that
                // window must still see the marker rather than a sink that was never opened.
                if (request.sourcesFinished()) {
                    rememberSourcesFinished(request.exchangeId());
                    // Unregister the sink once the handler completes, and only this handler. Listen before the fetch: when
                    // fetchPageAsync(true) completes the handler, the sink is gone before the close is answered, and when a
                    // fetch racing on another thread completes it instead, the removal runs there. A handler that fails is
                    // left to whatever failed it: a cancelled fetch unregisters a sink nobody owns, and an owner unregisters
                    // its own, which also discards the pages it may still write.
                    sinkHandler.addCompletionListener(ActionListener.wrap(ignored -> sinks.remove(exchangeId, sinkHandler), e -> {}));
                }
                sinkHandler.fetchPageAsync(request.sourcesFinished(), listener);
            }
        }
    }

    private void rememberSourcesFinished(String exchangeId) {
        sourcesFinishedSinks.put(exchangeId, System.nanoTime() + SINK_MARKER_REMEMBER_NANOS);
    }

    private void rememberCancelled(String exchangeId, String reason) {
        cancelledSinks.put(exchangeId, new CancelledSink(reason, System.nanoTime() + SINK_MARKER_REMEMBER_NANOS));
    }

    private void expireSinkMarkers() {
        long now = System.nanoTime();
        sourcesFinishedSinks.entrySet().removeIf(entry -> entry.getValue() <= now);
        cancelledSinks.values().removeIf(cancelled -> cancelled.expiresAtNanos() <= now);
    }

    private final class InactiveSinksReaper extends AbstractRunnable {
        private final TimeValue keepAlive;
        private final ThreadPool threadPool;

        InactiveSinksReaper(ThreadPool threadPool, TimeValue keepAlive) {
            this.keepAlive = keepAlive;
            this.threadPool = threadPool;
        }

        @Override
        public void onFailure(Exception e) {
            logger.error("unexpected error when closing inactive sinks", e);
            assert false : e;
        }

        @Override
        public void onRejection(Exception e) {
            if (e instanceof EsRejectedExecutionException esre && esre.isExecutorShutdown()) {
                logger.debug("rejected execution when closing inactive sinks");
            } else {
                onFailure(e);
            }
        }

        @Override
        public boolean isForceExecution() {
            // mustn't reject this task even if the queue is full
            return true;
        }

        @Override
        protected void doRun() {
            assert Transports.assertNotTransportThread("reaping inactive exchanges can be expensive");
            assert ThreadPool.assertNotScheduleThread("reaping inactive exchanges can be expensive");
            logger.debug("start removing inactive sinks");
            final long nowInMillis = threadPool.relativeTimeInMillis();
            for (Map.Entry<String, ExchangeSinkHandler> e : sinks.entrySet()) {
                ExchangeSinkHandler sink = e.getValue();
                if (sink.hasData() && sink.hasListeners()) {
                    continue;
                }
                long elapsedInMillis = nowInMillis - sink.lastUpdatedTimeInMillis();
                if (elapsedInMillis > keepAlive.millis()) {
                    TimeValue elapsedTime = TimeValue.timeValueMillis(elapsedInMillis);
                    logger.debug("removed sink {} inactive for {}", e.getKey(), elapsedTime);
                    finishSinkHandler(
                        e.getKey(),
                        new ElasticsearchTimeoutException("Exchange sink {} has been inactive for {}", e.getKey(), elapsedTime)
                    );
                }
            }
            expireSinkMarkers();
        }
    }

    /**
     * Asks the remote node to remove the sink of an exchange that the caller opened there but will not use, e.g. because its query was
     * cancelled before the compute request was sent. No {@link RemoteSink} exists for the exchange at that point, so this sends the
     * {@code sourcesFinished} request that {@link RemoteSink#close} would. That request carries no parent task
     * ({@link ExchangeRequest#getParentTask()}), so it reaches the remote node even though the query's task is cancelled. Best effort:
     * if the request fails, the remote node's inactive-sink reaper removes the sink.
     */
    public void finishUnusedRemoteSink(TransportService transportService, Transport.Connection connection, String exchangeId) {
        transportService.sendRequest(
            connection,
            EXCHANGE_ACTION_NAME,
            new ExchangeRequest(exchangeId, true),
            TransportRequestOptions.EMPTY,
            new ActionListenerResponseHandler<>(ActionListener.wrap(r -> {
                final Page page = r.takePage();
                if (page != null) {
                    page.releaseBlocks();
                }
            },
                e -> logger.debug(
                    () -> Strings.format("failed to finish unused exchange sink [%s] on [%s]", exchangeId, connection.getNode()),
                    e
                )
            ), in -> {
                try (BlockStreamInput bsi = new BlockStreamInput(in, blockFactory)) {
                    return new ExchangeResponse(bsi);
                }
            }, executor)
        );
    }

    /**
     * Like {@link #newRemoteSink(Task, String, TransportService, Transport.Connection, BlockFactory)}, but reads and charges the
     * pages through the block factory of this service.
     */
    RemoteSink newRemoteSink(Task parentTask, String exchangeId, TransportService transportService, Transport.Connection conn) {
        return newRemoteSink(parentTask, exchangeId, transportService, conn, blockFactory);
    }

    /**
     * Creates a new {@link RemoteSink} that fetches pages from an exchange sink located on the remote node.
     *
     * @param parentTask       the parent task that initialized the ESQL request
     * @param exchangeId       the exchange ID
     * @param transportService the transport service
     * @param conn             the connection to the remote node where the remote exchange sink is located
     * @param blockFactory     reads and charges the pages
     */
    public RemoteSink newRemoteSink(
        Task parentTask,
        String exchangeId,
        TransportService transportService,
        Transport.Connection conn,
        BlockFactory blockFactory
    ) {
        return new TransportRemoteSink(transportService, blockFactory, conn, parentTask, exchangeId, executor);
    }

    static final class TransportRemoteSink implements RemoteSink {
        final TransportService transportService;
        final BlockFactory blockFactory;
        final Transport.Connection connection;
        final Task parentTask;
        final String exchangeId;
        final Executor responseExecutor;

        final AtomicLong estimatedPageSizeInBytes = new AtomicLong(0L);
        final AtomicReference<SubscribableListener<Void>> completionListenerRef = new AtomicReference<>(null);

        TransportRemoteSink(
            TransportService transportService,
            BlockFactory blockFactory,
            Transport.Connection connection,
            Task parentTask,
            String exchangeId,
            Executor responseExecutor
        ) {
            this.transportService = transportService;
            this.blockFactory = blockFactory;
            this.connection = connection;
            this.parentTask = parentTask;
            this.exchangeId = exchangeId;
            this.responseExecutor = responseExecutor;
        }

        @Override
        public void fetchPageAsync(boolean allSourcesFinished, ActionListener<ExchangeResponse> listener) {
            if (allSourcesFinished) {
                close(listener.map(unused -> new ExchangeResponse(null, true)));
                return;
            }
            // already finished
            SubscribableListener<Void> completionListener = completionListenerRef.get();
            if (completionListener != null) {
                completionListener.addListener(listener.map(unused -> new ExchangeResponse(null, true)));
                return;
            }
            doFetchPageAsync(false, ActionListener.wrap(r -> {
                if (r.finished()) {
                    completionListenerRef.compareAndSet(null, SubscribableListener.nullSuccess());
                }
                listener.onResponse(r);
            }, e -> close(ActionListener.running(() -> listener.onFailure(e)))));
        }

        private void doFetchPageAsync(boolean allSourcesFinished, ActionListener<ExchangeResponse> listener) {
            final long reservedBytes = allSourcesFinished ? 0 : estimatedPageSizeInBytes.get();
            if (reservedBytes > 0) {
                // This doesn't fully protect ESQL from OOM, but reduces the likelihood.
                try {
                    blockFactory.breaker().addEstimateBytesAndMaybeBreak(reservedBytes, "fetch page");
                } catch (Exception e) {
                    assert e instanceof CircuitBreakingException : new AssertionError(e);
                    listener.onFailure(e);
                    return;
                }
                listener = ActionListener.runAfter(listener, () -> blockFactory.breaker().addWithoutBreaking(-reservedBytes));
            }
            transportService.sendChildRequest(
                connection,
                EXCHANGE_ACTION_NAME,
                new ExchangeRequest(exchangeId, allSourcesFinished),
                parentTask,
                TransportRequestOptions.EMPTY,
                new ActionListenerResponseHandler<>(listener, in -> {
                    try (BlockStreamInput bsi = new BlockStreamInput(in, blockFactory)) {
                        final ExchangeResponse resp = new ExchangeResponse(bsi);
                        final long responseBytes = resp.ramBytesUsedByPage();
                        estimatedPageSizeInBytes.getAndUpdate(curr -> Math.max(responseBytes, curr / 2));
                        // Old remotes send ESQL warnings as transport response headers on every exchange
                        // page fetch. Strip them here — warnings are delivered through the structured
                        // DriverCompletionInfo.warnings path, and leaving them in the thread context would
                        // cause duplicates when ResponseHeadersCollector merges them back later.
                        transportService.getThreadPool().getThreadContext().takeResponseHeaders("Warning");
                        return resp;
                    }
                }, responseExecutor) {
                    /** The bytes of the response that have arrived. Its pieces arrive one after another on a transport worker. */
                    private long arrivedBytes;

                    @Override
                    public Releasable reserveResponseBytes(int bytes) {
                        // The fetch reserved an estimate of the page, which is zero for the first page. Charge what arrives beyond it,
                        // until the page is read and its blocks are charged.
                        final long covered = Math.clamp(reservedBytes - arrivedBytes, 0L, bytes);
                        arrivedBytes += bytes;
                        final long uncovered = bytes - covered;
                        if (uncovered == 0) {
                            // Not NO_RESERVATION, which would stop the reservations for the rest of the response.
                            return () -> {};
                        }
                        blockFactory.breaker().addEstimateBytesAndMaybeBreak(uncovered, "fetch page");
                        return Releasables.assertOnce(() -> blockFactory.breaker().addWithoutBreaking(-uncovered));
                    }
                }
            );
        }

        @Override
        public void close(ActionListener<Void> listener) {
            final SubscribableListener<Void> candidate = new SubscribableListener<>();
            final SubscribableListener<Void> actual = completionListenerRef.updateAndGet(
                curr -> Objects.requireNonNullElse(curr, candidate)
            );
            actual.addListener(listener);
            if (candidate == actual) {
                doFetchPageAsync(true, ActionListener.wrap(r -> {
                    final Page page = r.takePage();
                    if (page != null) {
                        page.releaseBlocks();
                    }
                    candidate.onResponse(null);
                }, e -> candidate.onResponse(null)));
            }
        }
    }

    /**
     * Sends a batch exchange status request from client to server.
     * The server will reply after batch processing completes.
     */
    public static void sendBatchExchangeStatusRequest(
        TransportService transportService,
        Transport.Connection connection,
        String exchangeId,
        Executor responseExecutor,
        ActionListener<BatchExchangeStatusResponse> listener
    ) {
        transportService.sendRequest(
            connection,
            BATCH_EXCHANGE_STATUS_ACTION_NAME,
            new BatchExchangeStatusRequest(exchangeId),
            TransportRequestOptions.EMPTY,
            new ActionListenerResponseHandler<>(
                listener,
                in -> new BatchExchangeStatusResponse(in, transportService.getThreadPool().getThreadContext()),
                responseExecutor
            )
        );
    }

    // For testing
    public boolean isEmpty() {
        return sinks.isEmpty();
    }

    public Set<String> sinkKeys() {
        return sinks.keySet();
    }

    /**
     * The registered exchange source ids, for tests that need to check the consumer side too. {@link #isEmpty()} and {@link #sinkKeys()}
     * only cover sinks, so a test asserting on those alone would not notice a leaked source handler.
     */
    public Set<String> sourceKeys() {
        return Sets.union(exchangeSources.keySet(), localExchanges.keySet());
    }

    @Override
    protected void doStart() {

    }

    @Override
    protected void doStop() {

    }

    @Override
    protected void doClose() {
        doStop();
    }

    @Override
    public String toString() {
        return "ExchangeService{" + "sinks=" + sinks.keySet() + '}';
    }
}
