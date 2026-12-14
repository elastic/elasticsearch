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
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.ThreadedActionListener;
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
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.TaskTransportChannel;
import org.elasticsearch.transport.TcpChannel;
import org.elasticsearch.transport.TcpTransportChannel;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.transport.Transports;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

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

    static final TransportVersion ESQL_OPEN_EXCHANGE_KIND = TransportVersion.fromName("esql_open_exchange_kind");
    static final TransportVersion ESQL_OPEN_EXCHANGE_DATA_FEDERATION = TransportVersion.fromName("esql_open_exchange_data_federation");
    static final TransportVersion ESQL_OPEN_EXCHANGE_CROSS_CLUSTER = TransportVersion.fromName("esql_open_exchange_cross_cluster");

    /**
     * What a peer opens an exchange for. A draining node admits, records or refuses an open by its kind, see
     * {@link #closeAdmission()}. Written to the wire by ordinal: append only. A node that does not know a constant fails to read the
     * request, so a new constant comes with a transport version of its own and is sent only to nodes that have it.
     */
    public enum OpenKind {
        /** A data node leg over shards. Its sender resolves the shards again when the open is refused. */
        SHARD_BOUND(ESQL_OPEN_EXCHANGE_KIND),
        /** A worker leg over external splits. Its sender hands the splits to another worker when the open is refused. */
        DATA_FEDERATION(ESQL_OPEN_EXCHANGE_DATA_FEDERATION),
        /**
         * The entry of a cross-cluster query into a remote cluster. Recorded, and so waited for, when admitted before the cutoff; never
         * refused, and admitted without a record after the cutoff.
         */
        CROSS_CLUSTER(ESQL_OPEN_EXCHANGE_CROSS_CLUSTER);

        /** The transport version a node reads this constant from. */
        private final TransportVersion since;

        OpenKind(TransportVersion since) {
            this.since = since;
        }
    }

    /**
     * What a completed drain of {@link #closeAdmission()} waited for.
     *
     * @param admittedAtCutoff how many admitted exchanges were outstanding when admission was closed
     * @param duration         the time from the cutoff until the last of them finished, measured by the cached clock of the thread pool,
     *                         see {@link ThreadPool#relativeTimeInNanos()}: zero when there was nothing to wait for
     */
    public record DrainSummary(int admittedAtCutoff, TimeValue duration) {}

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
     * Exchange ids removed because a fetch for them was cancelled. A compute request that has not yet resolved its sink fails with
     * the cancellation, as it would on the aborted sink. This is not the graceful end that {@link #sourcesFinishedSinks} records: a
     * fetch can be cancelled while its query goes on, and a compute request that completed empty would then report its shards as
     * successful without any of their rows. A close that the coordinator sends afterwards is still recorded in
     * {@link #sourcesFinishedSinks}, and that one wins. Entries expire like those of {@link #sourcesFinishedSinks}.
     */
    private final Map<String, Long> fetchCancelledSinks = ConcurrentCollections.newConcurrentMap();
    private static final long SOURCES_FINISHED_REMEMBER_NANOS = TimeUnit.MINUTES.toNanos(5);
    /**
     * From this version on, a coordinator does not open the exchange sink on a data node ahead of its compute request:
     * the data node creates the sink when the compute request arrives ({@link #createSinkHandlerIfNotFinished}), and a
     * fetch flagged {@link ExchangeRequest#waitForSink()} that gets there first waits for it ({@link #parkFetch}).
     */
    public static final TransportVersion SINK_CREATED_BY_DATA_REQUEST = TransportVersion.fromName("esql_data_node_exchange_protocol");
    /**
     * Exchange ids whose sink finished and was removed, kept for a while so that a {@link ExchangeRequest#waitForSink()}
     * fetch that arrives after the removal, typically the one sent right after the last page, is told the sink is finished
     * rather than parked for a sink that will never be created again. Entries expire; see {@link #FINISHED_REMEMBER_NANOS}.
     */
    private final Map<String, Long> finishedSinks = ConcurrentCollections.newConcurrentMap();
    private static final long FINISHED_REMEMBER_NANOS = TimeUnit.MINUTES.toNanos(1);
    /** Fetches waiting for their sink to be created by the compute request; guarded by {@link #pendingFetchesLock}. */
    private final Map<String, List<PendingFetch>> pendingFetches = new HashMap<>();
    private final Object pendingFetchesLock = new Object();

    private record PendingFetch(ActionListener<ExchangeResponse> listener, long receivedNanos) {}

    private final Map<String, ExchangeSourceHandler> exchangeSources = ConcurrentCollections.newConcurrentMap();
    private final Map<String, LocalExchange> localExchanges = ConcurrentCollections.newConcurrentMap();
    // Registry for bidirectional batch exchange servers, keyed by serverToClientId
    private final Map<String, BidirectionalBatchExchangeServer> batchExchangeServers = ConcurrentCollections.newConcurrentMap();

    /**
     * Makes the admission decision for an open with a kind atomic with creating its sink, and
     * {@link #closeAdmission()} atomic with capturing the exchanges admitted before it. Without that, an open could pass the check, the
     * drain could find nothing outstanding and complete, and the sink would then be created on a node that is about to close.
     * It also guards the removal of {@link #sinks}, so that a sink cannot leave the map between its creation and its being recorded.
     */
    private final Object admissionMutex = new Object();
    /** Set once by {@link #closeAdmission()}, and never cleared: the node is shutting down. */
    private boolean admissionClosed; // guarded by admissionMutex
    /**
     * The exchanges admitted through an open with a kind before the cutoff that are not over yet. An exchange stays here while its sink
     * is registered and, after that, until the abort of the sink has returned, see {@link #finishSinkHandler}.
     */
    private final Set<String> admittedExchanges = new HashSet<>(); // guarded by admissionMutex
    /** The {@link OpenKind#SHARD_BOUND shard-bound} opens refused since admission was closed. */
    private final LongAdder refusedShardBoundOpens = new LongAdder();
    /** The {@link OpenKind#DATA_FEDERATION data federation} opens refused since admission was closed. */
    private final LongAdder refusedDataFederationOpens = new LongAdder();
    /** When admission was closed, in {@link ThreadPool#relativeTimeInNanos()}. */
    private long admissionClosedNanos; // guarded by admissionMutex
    /** How many exchanges of {@link #admittedExchanges} were outstanding when admission was closed. */
    private int admittedAtCutoff; // guarded by admissionMutex
    /**
     * Completes once admission is closed and every exchange in {@link #admittedExchanges} has been removed. It is completed
     * by the call that closes admission if there is nothing to wait for then, and otherwise by the finisher of the last exchange.
     */
    private final SubscribableListener<DrainSummary> admittedExchangesFinished = new SubscribableListener<>();
    /**
     * The exchanges admitted through an open with a kind that their opener has not claimed yet, by the channel the open came over. An
     * exchange is claimed once a page fetch for it arrives or the compute request resolves its sink, see {@link #claimSinkHandler}:
     * from then on a cancellable task of the opener runs here, which is cancelled when its channel closes and removes the sink. Before
     * that nothing of the opener is on this node, so the channel is watched instead, see {@link #watchUnclaimedOpen}.
     */
    private final Map<String, TcpChannel> unclaimedOpens = ConcurrentCollections.newConcurrentMap();
    /** The channels of {@link #unclaimedOpens} that have their close listener, so that a channel gets one, not one per open. */
    private final Set<TcpChannel> watchedChannels = ConcurrentCollections.newConcurrentSet();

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
            new OpenExchangeRequestHandler(transportService)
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
            new OpenExchangeRequestHandler(transportService)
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
        attachPendingFetches(exchangeId, sinkHandler);
        return sinkHandler;
    }

    /**
     * The sink for a compute request that creates its own sink (see {@link #SINK_CREATED_BY_DATA_REQUEST}): the sink
     * already open for {@code exchangeId} when the coordinator opened it ahead of the request, a new one otherwise, or
     * {@code null} when the coordinator has already finished this exchange, in which case the caller completes its
     * request empty and starts no driver, as with {@link #getSinkHandlerIfOpen}.
     */
    @Nullable
    public ExchangeSinkHandler createSinkHandlerIfNotFinished(String exchangeId, int maxBufferSize) {
        return createSinkHandlerIfNotFinished(exchangeId, maxBufferSize, null).sink();
    }

    /**
     * What {@link #createSinkHandlerIfNotFinished(String, int, OpenKind)} decided for a compute request.
     *
     * @param sink    the sink to run on, or {@code null} when the request must not run
     * @param refused the node is shutting down and turned the exchange away, as it turns an open away, see {@link #closeAdmission()}
     */
    public record ComputeSink(@Nullable ExchangeSinkHandler sink, boolean refused) {}

    /**
     * Like {@link #createSinkHandlerIfNotFinished(String, int)}, for a compute request that stands for the open of its exchange as
     * well: a sink created here goes through the admission of {@link #admitOpen}. A sink that is already open was admitted when it
     * was opened. A refused exchange gets no sink, and its fetches are told that it is finished.
     */
    public ComputeSink createSinkHandlerIfNotFinished(String exchangeId, int maxBufferSize, @Nullable OpenKind kind) {
        final ExchangeSinkHandler sinkHandler;
        boolean refused = false;
        // Under the mutex, so that the admission, the sink and the record are one step, and so that the coordinator's close either
        // finds the sink or is seen here, see rememberSourcesFinishedIfNoSink.
        synchronized (admissionMutex) {
            ExchangeSinkHandler existing = sinks.get(exchangeId);
            if (existing != null) {
                // the request claims an exchange that was opened ahead of it, see claimSinkHandler
                unclaimedOpens.remove(exchangeId);
                return new ComputeSink(existing, false);
            }
            if (sourcesFinishedSinks.containsKey(exchangeId)) {
                sinkHandler = null;
            } else if (fetchCancelledSinks.containsKey(exchangeId)) {
                // As in getSinkHandlerIfOpen: the coordinator may still count on the results, so the request fails rather than
                // run on a sink that no fetch will read.
                throw new TaskCancelledException("exchange [" + exchangeId + "] was removed because a fetch for it was cancelled");
            } else if (kind == OpenKind.SHARD_BOUND && admissionClosed) {
                sinkHandler = null;
                refused = true;
                refusedShardBoundOpens.increment();
                // a fetch that comes later must not wait for a sink that will not be created, see mustWaitForSink
                finishedSinks.put(exchangeId, System.nanoTime() + FINISHED_REMEMBER_NANOS);
            } else {
                sinkHandler = new ExchangeSinkHandler(maxBufferSize, threadPool.relativeTimeInMillisSupplier());
                sinks.put(exchangeId, sinkHandler);
                if (kind == OpenKind.SHARD_BOUND) {
                    admittedExchanges.add(exchangeId);
                }
            }
        }
        if (sinkHandler == null) {
            finishPendingFetches(exchangeId);
            return new ComputeSink(null, refused);
        }
        attachPendingFetches(exchangeId, sinkHandler);
        return new ComputeSink(sinkHandler, false);
    }

    /**
     * Records that the coordinator finished an exchange that has no sink, so that the compute request does not create one
     * afterwards. Returns the sink instead when the compute request created it in the meantime: the close must then finish
     * that sink, which nothing else would until the inactive sink reaper.
     */
    @Nullable
    private ExchangeSinkHandler rememberSourcesFinishedIfNoSink(String exchangeId) {
        synchronized (admissionMutex) {
            ExchangeSinkHandler created = sinks.get(exchangeId);
            if (created == null) {
                rememberSourcesFinished(exchangeId);
            } else {
                // a request of the opener, see claimSinkHandler
                unclaimedOpens.remove(exchangeId);
            }
            return created;
        }
    }

    /** Hands the fetches that arrived before the sink to the sink that now exists. */
    private void attachPendingFetches(String exchangeId, ExchangeSinkHandler sinkHandler) {
        final List<PendingFetch> waiting;
        synchronized (pendingFetchesLock) {
            waiting = pendingFetches.remove(exchangeId);
        }
        if (waiting != null) {
            for (PendingFetch fetch : waiting) {
                sinkHandler.fetchPageAsync(false, fetch.listener());
            }
        }
    }

    /**
     * Holds a fetch for a sink that the compute request of the same exchange has not created yet. The fetch is served
     * as soon as the sink is created, fails when the fetch's task is cancelled, and times out with the inactive sink
     * interval otherwise, so a compute request that never arrives cannot pin it forever.
     */
    private void parkFetch(String exchangeId, ActionListener<ExchangeResponse> listener, CancellableTask task) {
        final ActionListener<ExchangeResponse> once = ActionListener.notifyOnce(listener);
        final PendingFetch fetch = new PendingFetch(once, System.nanoTime());
        final ExchangeSinkHandler sinkHandler;
        final boolean parked;
        synchronized (pendingFetchesLock) {
            // Re-check under the lock: a sink created, or finished, between the caller's lookup and here drains the parked
            // fetches under this lock, so a fetch parked after that would never be answered.
            sinkHandler = sinks.get(exchangeId);
            parked = sinkHandler == null && mustWaitForSink(exchangeId);
            if (parked) {
                pendingFetches.computeIfAbsent(exchangeId, k -> new ArrayList<>()).add(fetch);
            }
        }
        // Answered outside the lock: a fetch can finish its sink, which takes the admission mutex.
        if (sinkHandler != null) {
            sinkHandler.fetchPageAsync(false, once);
            return;
        }
        if (parked == false) {
            once.onResponse(new ExchangeResponse(null, true));
            return;
        }
        task.addListener(() -> {
            if (removePendingFetch(exchangeId, fetch)) {
                // No fetch will read the sink that the compute request is about to create, so that request is told of the
                // cancellation instead, see fetchCancelledSinks.
                rememberFetchCancelled(exchangeId);
                once.onFailure(new TaskCancelledException("request cancelled " + task.getReasonCancelled()));
            }
        });
    }

    /** Answers the fetches parked for an exchange that will not get a sink anymore. */
    private void finishPendingFetches(String exchangeId) {
        final List<PendingFetch> waiting;
        synchronized (pendingFetchesLock) {
            waiting = pendingFetches.remove(exchangeId);
        }
        if (waiting != null) {
            for (PendingFetch fetch : waiting) {
                fetch.listener().onResponse(new ExchangeResponse(null, true));
            }
        }
    }

    private boolean removePendingFetch(String exchangeId, PendingFetch fetch) {
        synchronized (pendingFetchesLock) {
            List<PendingFetch> waiting = pendingFetches.get(exchangeId);
            if (waiting == null || waiting.remove(fetch) == false) {
                return false;
            }
            if (waiting.isEmpty()) {
                pendingFetches.remove(exchangeId);
            }
            return true;
        }
    }

    private void expirePendingFetches(long keepAliveNanos) {
        final long now = System.nanoTime();
        final List<PendingFetch> expired = new ArrayList<>();
        synchronized (pendingFetchesLock) {
            for (var it = pendingFetches.entrySet().iterator(); it.hasNext();) {
                var entry = it.next();
                entry.getValue().removeIf(fetch -> {
                    if (now - fetch.receivedNanos() > keepAliveNanos) {
                        expired.add(fetch);
                        return true;
                    }
                    return false;
                });
                if (entry.getValue().isEmpty()) {
                    it.remove();
                }
            }
        }
        for (PendingFetch fetch : expired) {
            fetch.listener().onFailure(new ElasticsearchTimeoutException("Exchange sink was not created in time for a waiting fetch"));
        }
    }

    /**
     * Whether a fetch flagged {@link ExchangeRequest#waitForSink()} for an exchange with no sink must wait for the sink:
     * yes unless the sink has already finished, or the coordinator finished the exchange before the sink was created.
     */
    private boolean mustWaitForSink(String exchangeId) {
        return finishedSinks.containsKey(exchangeId) == false
            && sourcesFinishedSinks.containsKey(exchangeId) == false
            && fetchCancelledSinks.containsKey(exchangeId) == false;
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
     * {@link ResourceNotFoundException} would replace the original query error.
     * <p>
     * A sink that was never opened still throws {@link ResourceNotFoundException}, and so does one that was removed unclaimed
     * because the connection of its opener closed. The marker is left in place until it expires, so a transport retry of the same
     * compute request also completes empty.
     * <p>
     * Resolving the sink {@link #claimSinkHandler claims} the exchange: the caller's task has to remove the sink when it is cancelled.
     * <p>
     * A sink that was removed because a fetch for it was cancelled throws {@link TaskCancelledException}, unless the coordinator
     * also finished the exchange, before or after that: the caller must fail its compute request, since the coordinator may still
     * count on its results.
     */
    @Nullable
    public ExchangeSinkHandler getSinkHandlerIfOpen(String exchangeId) {
        ExchangeSinkHandler sinkHandler = claimSinkHandler(exchangeId);
        if (sinkHandler != null) {
            return sinkHandler;
        }
        if (sourcesFinishedSinks.containsKey(exchangeId)) {
            return null;
        }
        if (fetchCancelledSinks.containsKey(exchangeId)) {
            throw new TaskCancelledException("exchange [" + exchangeId + "] was removed because a fetch for it was cancelled");
        }
        throw new ResourceNotFoundException("sink exchanger for id [{}] doesn't exist", exchangeId);
    }

    /**
     * Gets an existing {@link ExchangeSinkHandler} for the specified exchange id, or creates one if it doesn't exist.
     * This is useful when the sink handler may have been pre-registered (e.g., for test setup coordination).
     */
    public ExchangeSinkHandler getOrCreateSinkHandler(String exchangeId, int maxBufferSize) {
        return sinks.computeIfAbsent(exchangeId, id -> new ExchangeSinkHandler(maxBufferSize, threadPool.relativeTimeInMillisSupplier()));
    }

    /**
     * The sink of an exchange for a request of its opener, which claims the exchange, see {@link #unclaimedOpens}. A claim and the
     * removal of the exchange for want of one exclude each other: either the claim comes first and the sink stays, or no sink is
     * found. A request thus never runs on a sink that is being removed, which would end it without its rows and without a failure.
     * Only the first request of an exchange takes the mutex for that: {@link #finishSinkHandler} removes the sink before the record
     * of the open, so a request that finds no record finds either a claimed exchange or no sink.
     */
    @Nullable
    private ExchangeSinkHandler claimSinkHandler(String exchangeId) {
        if (unclaimedOpens.containsKey(exchangeId)) {
            synchronized (admissionMutex) {
                unclaimedOpens.remove(exchangeId);
                return sinks.get(exchangeId);
            }
        }
        return sinks.get(exchangeId);
    }

    /**
     * Removes the exchange sink handler associated with the given exchange id.
     * W will abort the sink handler if the given failure is not null.
     * <p>
     * Only the caller that takes the sink out of the map finishes it; any other finds it gone and does nothing. The drain of
     * {@link #closeAdmission()} keeps waiting for the exchange until the abort has returned, since the abort runs the completion
     * listeners of the sink, and those are still work of the query on this node.
     */
    public void finishSinkHandler(String exchangeId, @Nullable Exception failure) {
        finishSinkHandler(exchangeId, failure, null);
    }

    /**
     * @param unclaimedOpener if not {@code null}, the sink is only removed if the exchange is still unclaimed, and was opened over
     *                        this channel
     */
    private void finishSinkHandler(String exchangeId, @Nullable Exception failure, @Nullable TcpChannel unclaimedOpener) {
        final ExchangeSinkHandler sinkHandler;
        synchronized (admissionMutex) {
            if (unclaimedOpener != null && unclaimedOpens.get(exchangeId) != unclaimedOpener) {
                return;
            }
            // Recorded before the removal so that a fetch which no longer finds the sink always finds this record (see
            // mustWaitForSink), then any fetch parked in between is finished as well.
            finishedSinks.put(exchangeId, System.nanoTime() + FINISHED_REMEMBER_NANOS);
            // the sink first, see claimSinkHandler
            sinkHandler = sinks.remove(exchangeId);
            unclaimedOpens.remove(exchangeId);
        }
        if (unclaimedOpener != null) {
            logger.debug("removing exchange [{}]: the connection of its opener closed before it was claimed", exchangeId);
        }
        finishPendingFetches(exchangeId);
        if (sinkHandler == null) {
            return;
        }
        try {
            if (failure != null) {
                sinkHandler.onFailure(failure);
            }
            assert sinkHandler.isFinished() : "Exchange sink " + exchangeId + " wasn't finished yet";
        } finally {
            final boolean lastAdmittedExchange;
            synchronized (admissionMutex) {
                lastAdmittedExchange = admittedExchanges.remove(exchangeId) && admissionClosed && admittedExchanges.isEmpty();
            }
            if (lastAdmittedExchange) {
                logger.debug("all admitted exchanges finished after admission was closed");
                completeDrain(threadPool.relativeTimeInNanos());
            }
        }
    }

    private void completeDrain(long endNanos) {
        assert admittedExchangesFinished.isDone() == false : "the drain is completed once";
        final DrainSummary summary;
        synchronized (admissionMutex) {
            summary = new DrainSummary(admittedAtCutoff, TimeValue.timeValueNanos(endNanos - admissionClosedNanos));
        }
        admittedExchangesFinished.onResponse(summary);
    }

    /**
     * Creates the sink of an exchange that a peer opens, unless admission has been closed by {@link #closeAdmission()} and the open is
     * shard-bound or data federation: those are refused after the cutoff. Every open with a kind that is admitted before the cutoff is
     * recorded until its sink is removed, so that the drain waits for it. A cross-cluster open is never refused: after the cutoff it is
     * admitted and not recorded. An open without a kind, from a node that predates the kind, for work that has none, or that a node
     * sends to itself, is always admitted and not recorded.
     *
     * @return {@code false} if the open was refused, in which case no sink was created
     */
    public boolean admitOpen(String exchangeId, int maxBufferSize, @Nullable OpenKind kind) {
        switch (kind) {
            case null -> createSinkHandler(exchangeId, maxBufferSize);
            case SHARD_BOUND, DATA_FEDERATION -> {
                // the check, the sink and the record are one step: see admissionMutex
                synchronized (admissionMutex) {
                    if (admissionClosed) {
                        switch (kind) {
                            case SHARD_BOUND -> refusedShardBoundOpens.increment();
                            case DATA_FEDERATION -> refusedDataFederationOpens.increment();
                            case CROSS_CLUSTER -> throw new AssertionError(kind);
                        }
                        return false;
                    }
                    createSinkHandler(exchangeId, maxBufferSize);
                    admittedExchanges.add(exchangeId);
                }
            }
            case CROSS_CLUSTER -> {
                synchronized (admissionMutex) {
                    createSinkHandler(exchangeId, maxBufferSize);
                    if (admissionClosed == false) {
                        admittedExchanges.add(exchangeId);
                    }
                }
            }
        }
        return true;
    }

    /**
     * Stops admitting shard-bound and data federation exchanges, and returns a listener that completes once all exchanges admitted
     * with a kind so far are over. Called when the node shuts down gracefully, once its shards can be served elsewhere; admission
     * is not reopened. The exchanges are removed when their compute finishes, when the coordinator finishes them early, or, for one
     * that is never claimed, when the connection of its opener closes, see {@link #watchUnclaimedOpen}, and at the latest by the
     * inactive-sink reaper, so the listener always completes eventually. An exchange whose sink is being aborted when this is called
     * is still waited for. The listener completes with a {@link DrainSummary}, and never fails.
     * <p>
     * A cross-cluster exchange admitted before the cutoff holds the drain for as long as its compute runs, as its cluster task would
     * hold the task wait anyway. Cross-cluster opens and opens without a kind are still admitted after it and are not waited for,
     * see {@link #admitOpen}. Repeated calls return the same listener and change nothing.
     */
    public SubscribableListener<DrainSummary> closeAdmission() {
        final boolean firstCall;
        final int outstanding;
        final long cutoffNanos;
        final List<String> outstandingIds;
        synchronized (admissionMutex) {
            firstCall = admissionClosed == false;
            if (firstCall) {
                admissionClosedNanos = threadPool.relativeTimeInNanos();
                admittedAtCutoff = admittedExchanges.size();
            }
            admissionClosed = true;
            outstanding = admittedAtCutoff;
            cutoffNanos = admissionClosedNanos;
            // names what a drain that does not end waits for
            outstandingIds = firstCall && logger.isDebugEnabled() ? List.copyOf(admittedExchanges) : List.of();
        }
        if (firstCall) {
            logger.info("stopped admitting new exchanges, waiting for [{}] admitted exchanges to finish", outstanding);
            logger.debug("admitted exchanges to wait for: {}", outstandingIds);
            if (outstanding == 0) {
                // Later calls leave the completion to the finisher of the last exchange, which may still be at it. The cutoff is
                // the end too: nothing was waited for.
                completeDrain(cutoffNanos);
            }
        }
        return admittedExchangesFinished;
    }

    /**
     * How many {@link OpenKind#SHARD_BOUND shard-bound} opens this node refused because admission was closed, including those it sent
     * to itself.
     */
    public long refusedShardBoundOpens() {
        return refusedShardBoundOpens.sum();
    }

    /**
     * How many {@link OpenKind#DATA_FEDERATION data federation} opens this node refused because admission was closed.
     */
    public long refusedDataFederationOpens() {
        return refusedDataFederationOpens.sum();
    }

    /**
     * Whether {@link #closeAdmission()} has been called.
     */
    public boolean isAdmissionClosed() {
        synchronized (admissionMutex) {
            return admissionClosed;
        }
    }

    /**
     * Opens a remote sink handler on the remote node for the given session ID, without a kind: a remote node that is shutting down
     * admits it and does not wait for it, see {@link #closeAdmission()}.
     */
    public static void openExchange(
        TransportService transportService,
        Transport.Connection connection,
        String sessionId,
        int exchangeBuffer,
        Executor responseExecutor,
        ActionListener<Void> listener
    ) {
        openExchange(transportService, connection, sessionId, exchangeBuffer, null, responseExecutor, listener);
    }

    /**
     * Opens a remote sink handler on the remote node for the given session ID.
     *
     * @param kind what the exchange is opened for, which is what a remote node that is shutting down goes by, see
     *             {@link #closeAdmission()}. It refuses a shard-bound or data federation open: the listener then fails with a
     *             {@link NodeClosedException} from the remote node. A kind is not sent to a node that predates it, which admits
     *             the open.
     */
    public static void openExchange(
        TransportService transportService,
        Transport.Connection connection,
        String sessionId,
        int exchangeBuffer,
        @Nullable OpenKind kind,
        Executor responseExecutor,
        ActionListener<Void> listener
    ) {
        transportService.sendRequest(
            connection,
            OPEN_EXCHANGE_ACTION_NAME,
            new OpenExchangeRequest(sessionId, exchangeBuffer, kind),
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

    static final class OpenExchangeRequest extends AbstractTransportRequest {
        private final String sessionId;
        private final int exchangeBuffer;
        /** See {@link #openExchange}. Optional on the wire, and never sent to a node that predates its constant. */
        @Nullable
        private final OpenKind kind;

        OpenExchangeRequest(String sessionId, int exchangeBuffer, @Nullable OpenKind kind) {
            this.sessionId = sessionId;
            this.exchangeBuffer = exchangeBuffer;
            this.kind = kind;
        }

        OpenExchangeRequest(StreamInput in) throws IOException {
            super(in);
            this.sessionId = in.readString();
            this.exchangeBuffer = in.readVInt();
            this.kind = in.getTransportVersion().supports(ESQL_OPEN_EXCHANGE_KIND) ? in.readOptionalEnum(OpenKind.class) : null;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(sessionId);
            out.writeVInt(exchangeBuffer);
            if (out.getTransportVersion().supports(ESQL_OPEN_EXCHANGE_KIND)) {
                out.writeOptionalEnum(kind != null && out.getTransportVersion().supports(kind.since) ? kind : null);
            }
        }

        String sessionId() {
            return sessionId;
        }

        int exchangeBuffer() {
            return exchangeBuffer;
        }

        @Nullable
        OpenKind kind() {
            return kind;
        }
    }

    private class OpenExchangeRequestHandler implements TransportRequestHandler<OpenExchangeRequest> {
        private final TransportService transportService;

        OpenExchangeRequestHandler(TransportService transportService) {
            this.transportService = transportService;
        }

        @Override
        public void messageReceived(OpenExchangeRequest request, TransportChannel channel, Task task) throws Exception {
            if (admitOpen(request.sessionId(), request.exchangeBuffer(), request.kind()) == false) {
                throw new NodeClosedException(transportService.getLocalNode());
            }
            if (request.kind() != null) {
                watchUnclaimedOpen(request.sessionId(), channel);
            }
            channel.sendResponse(ActionResponse.Empty.INSTANCE);
        }
    }

    /**
     * Has the exchange just admitted through an open with a kind removed if the channel the open came over closes before the
     * exchange is {@link #unclaimedOpens claimed}. The opener sends every request for an exchange over the connection it opened it
     * on, and a connection closes all its channels when one of them closes. So it cannot use the exchange any more, whether or not
     * the reply to its open reached it: it moves the work to another node or gives it up, and the sink left here would
     * stay, and hold a {@link #closeAdmission() drain} if it was recorded, until the reaper removes it.
     * <p>
     * Not for an open without a kind, which is never recorded. An open that a node sends to itself comes over no channel that
     * could close.
     */
    private void watchUnclaimedOpen(String exchangeId, TransportChannel channel) {
        while (channel instanceof TaskTransportChannel taskChannel) {
            channel = taskChannel.getChannel();
        }
        if (channel instanceof TcpTransportChannel tcpTransportChannel) {
            final TcpChannel opener = tcpTransportChannel.getChannel();
            unclaimedOpens.put(exchangeId, opener);
            if (watchedChannels.add(opener)) {
                // runs at once if the channel is closed already
                opener.addCloseListener(ActionListener.running(() -> removeUnclaimedOpens(opener)));
            }
        }
    }

    private void removeUnclaimedOpens(TcpChannel opener) {
        // Before the exchanges are looked up: an open that still finds the channel watched has recorded its exchange by then.
        watchedChannels.remove(opener);
        if (unclaimedOpens.containsValue(opener) == false) {
            return;
        }
        // Not on the transport thread: finishing a sink runs its listeners, and can complete the drain.
        executor.execute(new AbstractRunnable() {
            @Override
            public void onFailure(Exception e) {
                // the reaper removes what is left
                logger.warn("failed to remove the unclaimed exchanges of a closed connection", e);
            }

            @Override
            public void onRejection(Exception e) {
                if (e instanceof EsRejectedExecutionException esre && esre.isExecutorShutdown()) {
                    logger.debug("this node is stopping: unclaimed exchanges of a closed connection are not removed");
                } else {
                    onFailure(e);
                }
            }

            @Override
            public boolean isForceExecution() {
                // a full queue must not leave the exchanges, and a drain that waits for them, to the reaper
                return true;
            }

            @Override
            protected void doRun() {
                unclaimedOpens.forEach((exchangeId, channel) -> {
                    if (channel == opener) {
                        // does nothing if a claim came first: the task that claimed the exchange is cancelled with its channel
                        finishSinkHandler(
                            exchangeId,
                            new TransportException("the connection that opened exchange [" + exchangeId + "] closed before it was used"),
                            opener
                        );
                    }
                });
            }
        });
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
            ExchangeSinkHandler found = claimSinkHandler(exchangeId);
            if (found == null && request.sourcesFinished() && (request.waitForSink() || fetchCancelledSinks.containsKey(exchangeId))) {
                // The coordinator has stopped reading. Either it is done before the compute request created the sink, and the
                // request must not create it (createSinkHandlerIfNotFinished), or a cancelled fetch removed the sink before
                // this close, and the close is recorded as it is for a sink that is still there. In both cases a late compute
                // request completes empty, and fetches parked for the sink are finished right here. A close for any other id
                // leaves nothing behind. A sink that the compute request created since the lookup is closed like any other.
                found = rememberSourcesFinishedIfNoSink(exchangeId);
                if (found == null) {
                    finishPendingFetches(exchangeId);
                    listener.onResponse(new ExchangeResponse(null, true));
                    return;
                }
            }
            final ExchangeSinkHandler sinkHandler = found;
            if (sinkHandler == null) {
                if (request.waitForSink() && mustWaitForSink(exchangeId)) {
                    parkFetch(exchangeId, listener, (CancellableTask) exchangeTask);
                } else {
                    listener.onResponse(new ExchangeResponse(null, true));
                }
            } else {
                final CancellableTask task = (CancellableTask) exchangeTask;
                task.addListener(() -> {
                    // The fetch now answers that the sink is finished, so the coordinator sends no sourcesFinished for it, and the ban
                    // on its cancelled task can keep the compute request, which would remove the sink, from ever running here. Remove
                    // the sink, so that it does not stay until the reaper. A compute request that still arrives is told of the
                    // cancellation, as the aborted sink would tell it, see fetchCancelledSinks. The marker comes first for the same
                    // reason as on the sourcesFinished path below: the abort runs the completion listeners on this thread, and one of
                    // them can remove the sink.
                    rememberFetchCancelled(exchangeId);
                    sinkHandler.onFailure(new TaskCancelledException("request cancelled " + task.getReasonCancelled()));
                    // Null failure: aborted above.
                    finishSinkHandler(exchangeId, null);
                });
                // Remember the id before the fetch runs. fetchPageAsync(sourcesFinished) finishes the buffer and can
                // remove the handler from a completion listener on this thread; a compute request arriving in that
                // window must still see the marker rather than a sink that was never opened.
                if (request.sourcesFinished()) {
                    rememberSourcesFinished(request.exchangeId());
                    // RemoteSink.close returns on this reply, so the sink must be gone by then. The buffer can be finished before
                    // the handler completes, e.g. by a sink that has yet to notify it, so reply from the handler's completion.
                    // Null failure: the handler is already complete.
                    listener = ActionListener.runBefore(listener, () -> finishSinkHandler(exchangeId, null))
                        .delegateFailure((l, response) -> {
                            response.incRef();
                            sinkHandler.addCompletionListener(ActionListener.running(() -> ActionListener.respondAndRelease(l, response)));
                        });
                }
                sinkHandler.fetchPageAsync(request.sourcesFinished(), listener);
            }
        }
    }

    private void rememberSourcesFinished(String exchangeId) {
        sourcesFinishedSinks.put(exchangeId, System.nanoTime() + SOURCES_FINISHED_REMEMBER_NANOS);
    }

    private void rememberFetchCancelled(String exchangeId) {
        fetchCancelledSinks.put(exchangeId, System.nanoTime() + SOURCES_FINISHED_REMEMBER_NANOS);
    }

    private void expireSourcesFinishedSinks() {
        long now = System.nanoTime();
        sourcesFinishedSinks.entrySet().removeIf(entry -> entry.getValue() <= now);
        finishedSinks.entrySet().removeIf(entry -> entry.getValue() <= now);
        fetchCancelledSinks.entrySet().removeIf(entry -> entry.getValue() <= now);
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
            expireSourcesFinishedSinks();
            expirePendingFetches(keepAlive.nanos());
        }
    }

    /**
     * Asks the remote node to remove the sink of an exchange that the caller opened there but will not use, e.g. because its query was
     * cancelled before the compute request was sent. No {@link RemoteSink} exists for the exchange at that point, so this sends the
     * {@code sourcesFinished} request that {@link RemoteSink#close} would. That request carries no parent task
     * ({@link ExchangeRequest#getParentTask()}), so it reaches the remote node even though the query's task is cancelled. Best effort:
     * if the request fails, the sink stays until the remote node sees the connection closed, for an exchange opened with a kind, see
     * {@link #watchUnclaimedOpen}, or until its inactive-sink reaper removes it.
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
     * Like {@link #newRemoteSink(Task, String, TransportService, Transport.Connection, BlockFactory, boolean, boolean)}, but reads
     * and charges the pages through the block factory of this service.
     */
    RemoteSink newRemoteSink(
        Task parentTask,
        String exchangeId,
        TransportService transportService,
        Transport.Connection conn,
        boolean inProcessIfLocal,
        boolean sinkCreatedByCompute
    ) {
        return newRemoteSink(parentTask, exchangeId, transportService, conn, blockFactory, inProcessIfLocal, sinkCreatedByCompute);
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
        return newRemoteSink(parentTask, exchangeId, transportService, conn, blockFactory, false, false);
    }

    /**
     * Same as {@link #newRemoteSink(Task, String, TransportService, Transport.Connection, BlockFactory)} with two shortcuts.
     * When {@code inProcessIfLocal} is set and the connection targets this node, pages are fetched from the sink directly instead
     * of through the transport layer. Callers keep the transport path when they need every fetch to be visible to the transport
     * layer, for instance when a query pragma turns the same-node shortcuts off. {@code sinkCreatedByCompute} flags the fetches
     * with {@link ExchangeRequest#waitForSink()} because the remote sink is created by the compute request rather than opened
     * ahead of it (see {@link #SINK_CREATED_BY_DATA_REQUEST}).
     */
    public RemoteSink newRemoteSink(
        Task parentTask,
        String exchangeId,
        TransportService transportService,
        Transport.Connection conn,
        BlockFactory blockFactory,
        boolean inProcessIfLocal,
        boolean sinkCreatedByCompute
    ) {
        boolean local = inProcessIfLocal
            && transportService.getLocalNode() != null
            && transportService.getLocalNode().equals(conn.getNode());
        return new TransportRemoteSink(
            transportService,
            blockFactory,
            conn,
            parentTask,
            exchangeId,
            executor,
            local ? this : null,
            sinkCreatedByCompute
        );
    }

    /**
     * Serves a page fetch for a sink on this node without going through the transport layer: the same steps as
     * {@link ExchangeTransportAction#messageReceived} minus the per-request child task, for a coordinator that is also
     * the data node. The caller's own task cancellation still reaches the sink through the compute running on it.
     */
    void fetchPageLocally(String exchangeId, boolean sourcesFinished, ActionListener<ExchangeResponse> listener) {
        final ExchangeSinkHandler sinkHandler = sinks.get(exchangeId);
        if (sinkHandler == null) {
            listener.onResponse(new ExchangeResponse(null, true));
            return;
        }
        if (sourcesFinished) {
            rememberSourcesFinished(exchangeId);
            // As in ExchangeTransportAction: the sink is gone by the time the close is answered, and the answer waits for the
            // handler to complete. Null failure: the handler is already complete.
            listener = ActionListener.runBefore(listener, () -> finishSinkHandler(exchangeId, null)).delegateFailure((l, response) -> {
                response.incRef();
                sinkHandler.addCompletionListener(ActionListener.running(() -> ActionListener.respondAndRelease(l, response)));
            });
        }
        sinkHandler.fetchPageAsync(sourcesFinished, listener);
    }

    static final class TransportRemoteSink implements RemoteSink {
        final TransportService transportService;
        final BlockFactory blockFactory;
        final Transport.Connection connection;
        final Task parentTask;
        final String exchangeId;
        final Executor responseExecutor;
        /** Non-null when the sink lives on this node: pages are then fetched in-process instead of over the transport. */
        @Nullable
        final ExchangeService localService;
        final boolean waitForSink;

        final AtomicLong estimatedPageSizeInBytes = new AtomicLong(0L);
        final AtomicReference<SubscribableListener<Void>> completionListenerRef = new AtomicReference<>(null);
        // Guarded by `this`: the fetches whose response is still outstanding, the pages received so far, and the total
        // the remote side announced through allPagesSent (-1 until it does).
        private final Map<Long, ActionListener<ExchangeResponse>> inFlight = new HashMap<>();
        private long nextFetchId = 0;
        private long pagesReceived = 0;
        private long expectedPages = -1;

        TransportRemoteSink(
            TransportService transportService,
            BlockFactory blockFactory,
            Transport.Connection connection,
            Task parentTask,
            String exchangeId,
            Executor responseExecutor,
            @Nullable ExchangeService localService,
            boolean waitForSink
        ) {
            this.waitForSink = waitForSink;
            this.transportService = transportService;
            this.blockFactory = blockFactory;
            this.connection = connection;
            this.parentTask = parentTask;
            this.exchangeId = exchangeId;
            this.responseExecutor = responseExecutor;
            this.localService = localService;
        }

        @Override
        public void allPagesSent(long pages) {
            final List<ActionListener<ExchangeResponse>> toFinish;
            synchronized (this) {
                expectedPages = pages;
                if (pagesReceived < pages) {
                    return;
                }
                toFinish = new ArrayList<>(inFlight.values());
                inFlight.clear();
            }
            // Every page has arrived: the fetches still in flight can only bring back the finished flag, so answer them here
            // and let their eventual responses go.
            completionListenerRef.compareAndSet(null, SubscribableListener.nullSuccess());
            for (ActionListener<ExchangeResponse> l : toFinish) {
                l.onResponse(new ExchangeResponse(null, true));
            }
        }

        /**
         * Tracks the fetch so that {@link #allPagesSent} can answer it early, and marks the response finished when it
         * brings the last announced page. Returns null when the fetch was answered early, in which case the response
         * carries no page.
         */
        private ActionListener<ExchangeResponse> trackFetch(ActionListener<ExchangeResponse> listener) {
            final long id;
            synchronized (this) {
                id = nextFetchId++;
                inFlight.put(id, listener);
            }
            return ActionListener.wrap(r -> {
                final ActionListener<ExchangeResponse> target;
                final boolean lastPage;
                synchronized (this) {
                    target = inFlight.remove(id);
                    if (r.hasPage()) {
                        pagesReceived++;
                    }
                    lastPage = expectedPages >= 0 && pagesReceived >= expectedPages;
                }
                if (target == null) {
                    assert r.hasPage() == false : "page arrived after the remote sink announced all its pages were received";
                    return;
                }
                if (lastPage && r.finished() == false) {
                    target.onResponse(new ExchangeResponse(r.takePage(), true));
                } else {
                    target.onResponse(r);
                }
            }, e -> {
                final ActionListener<ExchangeResponse> target;
                synchronized (this) {
                    target = inFlight.remove(id);
                }
                if (target != null) {
                    target.onFailure(e);
                }
            });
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
            doFetchPageAsync(false, trackFetch(ActionListener.wrap(r -> {
                if (r.finished()) {
                    completionListenerRef.compareAndSet(null, SubscribableListener.nullSuccess());
                }
                listener.onResponse(r);
            }, e -> close(ActionListener.running(() -> listener.onFailure(e))))));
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
            if (localService != null) {
                final ActionListener<ExchangeResponse> finalListener = listener;
                localService.fetchPageLocally(exchangeId, allSourcesFinished, new ActionListener<>() {
                    @Override
                    public void onResponse(ExchangeResponse response) {
                        final long responseBytes = response.ramBytesUsedByPage();
                        estimatedPageSizeInBytes.getAndUpdate(curr -> Math.max(responseBytes, curr / 2));
                        // The sink releases the response once this returns (respondAndRelease), so hold a reference across the
                        // hand-off, and deliver on the response executor like a transport response would: the consumers
                        // assume the search pool.
                        response.mustIncRef();
                        new ThreadedActionListener<>(responseExecutor, ActionListener.runAfter(finalListener, response::decRef)).onResponse(
                            response
                        );
                    }

                    @Override
                    public void onFailure(Exception e) {
                        finalListener.onFailure(e);
                    }
                });
                return;
            }
            transportService.sendChildRequest(
                connection,
                EXCHANGE_ACTION_NAME,
                new ExchangeRequest(exchangeId, allSourcesFinished, waitForSink),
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
