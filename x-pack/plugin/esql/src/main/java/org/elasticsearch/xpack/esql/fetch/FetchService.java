/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromList;
import org.elasticsearch.compute.lucene.read.FetchDocsSourceOperator;
import org.elasticsearch.compute.lucene.read.FetchSliceQueue;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperator;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.DriverExecutor;
import org.elasticsearch.compute.operator.DriverRunner;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.OutputOperator;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchContextMissingException;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.TransportActionProxy;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders.DefaultShardContext;
import org.elasticsearch.xpack.esql.planner.FetchOperatorProvider;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlSearchExecutionContext;
import org.elasticsearch.xpack.esql.plugin.FailedComputeUsageHeader;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The fetch action of this node: it loads the fetched columns of the documents this node holds, at the request of a
 * coordinator. The handler is registered whether the fetch phase is on or not, so a node answers even when the feature
 * flags of the nodes differ.
 * <p>
 * For each shard of a request it finds the reader context the query phase kept open and builds a search context on it,
 * on the thread that received the request, so the searcher applies the document and field level security of that request.
 * A query that reads a snapshot keeps no contexts of its own: the documents name the snapshot's readers. A node that no
 * longer holds such a reader reopens it, as the query phase does. It frees a reader it reopened under a new id after the
 * request, and keeps one that relocated here under the snapshot's id for the next reads.
 * Then it cuts the documents into slices of a {@link FetchSliceQueue}, and at most {@code task_concurrency} drivers take
 * the slices as they go, like the drivers of the query phase take theirs. So the node loads its shards, and the segments
 * of one shard, in parallel. Without the pragma, the processors of this node set that number. A request starts no more
 * drivers than it has full slices of documents, so a small fetch runs on one driver. The drivers run through the query
 * scheduler of this node under the query's id, and charge their time to the search load of the shards they read, like the
 * drivers of the query phase. The response reports that load and the waiting of the request as part of the query's. The
 * response holds the rows in request order. A request that fails for one shard fails as a whole, like a fetch request of
 * {@code _search}.
 * <p>
 * The request holds the first reference on the context of each shard, and the pages take their own while they load. It
 * drops its references once the response is sent, because dropping the last reference to a reader can block. Before that
 * it frees the contexts the request reads for the last time, like the fetch phase of {@code _search} frees the context it
 * read.
 * <p>
 * On the coordinator of a query, it builds the fetch operators that send these requests, see {@link #operatorProvider}.
 */
public final class FetchService {
    private static final Logger logger = LogManager.getLogger(FetchService.class);

    /**
     * A coordinator that knows the peak memory header takes it off a response that succeeded, so it never reaches the client.
     */
    private static final TransportVersion SEARCH_PEAK_MEMORY = TransportVersion.fromName("search_peak_memory");
    /**
     * A jumbo size no page reaches, so {@link ValuesSourceReaderOperator} loads each slice as one page.
     */
    private static final ByteSizeValue NO_JUMBO_SIZE = ByteSizeValue.ofBytes(Long.MAX_VALUE);

    /**
     * Loads documents on the node that holds them. Its requests carry the index expressions of the query, which security
     * resolves to what the user may read. The node refuses a request for a shard outside them.
     */
    public static final String FETCH_ACTION_NAME = EsqlQueryAction.NAME + "/fetch";

    /**
     * Describes the driver that loads the fetched columns, in profiles.
     */
    public static final String DESCRIPTION = "fetch";

    private final TransportService transportService;
    private final ClusterService clusterService;
    private final ProjectResolver projectResolver;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private final SearchService searchService;
    private final BigArrays bigArrays;
    private final BlockFactory blockFactory;
    private final Supplier<PlannerSettings> plannerSettings;
    private final FetchDriverExecutors driverExecutors;
    private final LocalCircuitBreaker.SizeSettings localBreakerSettings;
    private final Supplier<EsqlFlags> flags;

    /**
     * @param indexNameExpressionResolver resolves the indices a request names, to check that they hold its shards
     * @param blockFactory    the root block factory of the node. Its breaker charges a serialized response until it is
     *                        written.
     * @param driverExecutors runs the drivers that load the documents of each request, on the worker pool of ES|QL next to
     *                        the drivers of the query phase, through the query scheduler
     */
    public FetchService(
        TransportService transportService,
        ClusterService clusterService,
        ProjectResolver projectResolver,
        IndexNameExpressionResolver indexNameExpressionResolver,
        SearchService searchService,
        BigArrays bigArrays,
        BlockFactory blockFactory,
        Supplier<PlannerSettings> plannerSettings,
        Supplier<EsqlFlags> flags,
        FetchDriverExecutors driverExecutors
    ) {
        this.transportService = transportService;
        this.clusterService = clusterService;
        this.projectResolver = projectResolver;
        this.indexNameExpressionResolver = indexNameExpressionResolver;
        this.searchService = searchService;
        this.bigArrays = bigArrays;
        this.blockFactory = blockFactory;
        this.plannerSettings = plannerSettings;
        this.driverExecutors = driverExecutors;
        this.localBreakerSettings = new LocalCircuitBreaker.SizeSettings(clusterService.getSettings());
        this.flags = flags;
    }

    /**
     * Sends a fetch request to {@code target}, the node that {@code node} names, as a child of the task of the query. The
     * response is read on the search pool, and its pages charge the query. A request to this node is handed over without
     * serialization, through the same handler and the same authorization. A node of a remote cluster that this node isn't
     * connected to gets the request through a gateway node of its cluster.
     */
    public void sendFetch(
        FetchNode node,
        DiscoveryNode target,
        FetchRequest request,
        Task parentTask,
        ActionListener<FetchResponse> listener
    ) {
        // a part of the query its task already coordinates
        TaskId queryId = new TaskId(clusterService.localNode().getId(), parentTask.getId());
        QueryScheduler.QueryPart part = searchService.queryPart(queryId, parentTask);
        sendFetch(transportService, blockFactory, bigArrays, part, node, target, request, parentTask, listener);
    }

    /**
     * {@link #sendFetch(FetchNode, DiscoveryNode, FetchRequest, Task, ActionListener)} without the rest of the service, so the tests of
     * the fetch operator send their requests the same way.
     *
     * @param blockFactory the root block factory of the node
     * @param part         a part of the query, which the pages of the response charge. Closes once {@code listener} completed, and
     *                     the query stays tracked until the pages are released.
     */
    static void sendFetch(
        TransportService transportService,
        BlockFactory blockFactory,
        BigArrays bigArrays,
        QueryScheduler.QueryPart part,
        FetchNode node,
        DiscoveryNode target,
        FetchRequest request,
        Task parentTask,
        ActionListener<FetchResponse> listener
    ) {
        ActionListener.run(ActionListener.releaseAfter(listener, part), l -> {
            BlockFactory queryBlockFactory = blockFactory.newQueryFactory(part.breaker(), part.bigArrays(bigArrays));
            transportService.sendChildRequest(
                FetchNodeDirectory.connection(transportService, node, target),
                FETCH_ACTION_NAME,
                request,
                parentTask,
                TransportRequestOptions.EMPTY,
                new FetchResponseHandler(
                    l,
                    in -> readResponse(in, queryBlockFactory, transportService.getThreadPool().getThreadContext()),
                    transportService.getThreadPool().executor(ThreadPool.Names.SEARCH)
                )
            );
        });
    }

    /**
     * Fails with the {@link CircuitBreakingException} itself when this node runs out of memory for the response. The transport wraps it
     * in a {@link RemoteTransportException}, like a failure that the other node sent. But this one is no reason to skip the cluster of
     * that node, see {@link FetchFailures}.
     */
    private static final class FetchResponseHandler extends ActionListenerResponseHandler<FetchResponse> {
        // the transport reads the response and reports the failure on the same thread
        private CircuitBreakingException trippedOnThisNode;

        FetchResponseHandler(ActionListener<FetchResponse> listener, Writeable.Reader<FetchResponse> reader, Executor executor) {
            super(listener, reader, executor);
        }

        @Override
        public FetchResponse read(StreamInput in) throws IOException {
            try {
                return super.read(in);
            } catch (CircuitBreakingException e) {
                trippedOnThisNode = e;
                throw e;
            }
        }

        @Override
        public void handleException(TransportException e) {
            if (trippedOnThisNode != null) {
                listener.onFailure(trippedOnThisNode);
            } else {
                super.handleException(e);
            }
        }
    }

    private static FetchResponse readResponse(StreamInput in, BlockFactory blockFactory, ThreadContext threadContext) throws IOException {
        // the stream keeps a reference to the last block of nulls it read, which closing it releases
        try (BlockStreamInput blocks = new BlockStreamInput(in, blockFactory)) {
            return new FetchResponse(blocks, threadContext);
        }
    }

    /**
     * The fetch operators of the query that {@code scope} describes, on its coordinator. Each sends its requests through
     * this service to the nodes that hold the documents, with the index expressions of its {@link FetchExec} and the indices
     * options of the query's data node requests.
     */
    public FetchOperatorProvider operatorProvider(QueryFetchScope scope) {
        FetchNodeDirectory nodes = FetchNodeDirectory.create(
            transportService,
            clusterService.threadPool().getThreadContext(),
            () -> clusterService.state().nodes()
        );
        return new FetchOperatorProvider() {
            @Override
            public Operator.OperatorFactory fetchOperator(FetchExec exec, int docChannel) {
                Map<String, OriginalIndices> indicesByCluster = Maps.transformValues(
                    exec.originalIndices(),
                    indices -> new OriginalIndices(indices.toArray(String[]::new), SearchRequest.DEFAULT_INDICES_OPTIONS)
                );
                // the operators are built before the data nodes start, so the nodes are known once the fetch needs them
                indicesByCluster.keySet().forEach(nodes::prepare);
                return FetchOperator.Factory.forExec(
                    exec,
                    docChannel,
                    new QueryFetchClient(
                        FetchService.this::sendFetch,
                        clusterService.threadPool().getThreadContext(),
                        nodes,
                        scope,
                        indicesByCluster
                    )
                );
            }

            @Override
            public boolean receivesDetachedDocuments() {
                return true;
            }
        };
    }

    /**
     * Serves fetch requests on the search pool, where reader contexts open their searchers and document level security
     * can run queries. A node also forwards requests to the other nodes of its cluster, for the coordinator of another
     * cluster that isn't connected to them.
     */
    public void registerHandlers(NamedWriteableRegistry namedWriteableRegistry) {
        transportService.registerRequestHandler(
            FETCH_ACTION_NAME,
            transportService.getThreadPool().executor(ThreadPool.Names.SEARCH),
            FetchRequest::new,
            // the serialized response stays charged until it is written, like a page of the exchange
            (request, channel, task) -> execute(
                request,
                (CancellableTask) task,
                channel.getVersion().supports(SEARCH_PEAK_MEMORY),
                new ChannelActionListener<>(channel, blockFactory.breaker())
            )
        );
        // the gateway reads a response only when the versions of its two connections differ, outside any query of its own
        TransportActionProxy.registerProxyAction(
            transportService,
            FETCH_ACTION_NAME,
            true,
            in -> readResponse(in, blockFactory, transportService.getThreadPool().getThreadContext()),
            namedWriteableRegistry
        );
    }

    /**
     * Loads the documents of {@code request} on this node. Runs on the thread that received it, whose thread context holds
     * the authorization of the request.
     */
    void execute(FetchRequest request, CancellableTask task, ActionListener<FetchResponse> listener) {
        execute(request, task, true, listener);
    }

    /**
     * @param peakMemoryHeader whether a response that succeeds also sends the peak memory in a header, in case it fails to send
     */
    void execute(FetchRequest request, CancellableTask task, boolean peakMemoryHeader, ActionListener<FetchResponse> listener) {
        new Execution(request, task, peakMemoryHeader, listener).start();
    }

    /**
     * One fetch request, from receiving it to dropping the references of its shards.
     */
    private final class Execution {
        private final long startNanos = System.nanoTime();
        private final FetchRequest request;
        private final CancellableTask task;
        private final boolean peakMemoryHeader;
        private final ActionListener<FetchResponse> listener;
        /**
         * The context of each shard the request opened, in request order. A request that fails to open a shard opens no
         * further one.
         */
        private final List<DefaultShardContext> contexts;
        /**
         * The shard of each context, in the same order.
         */
        private final List<IndexShard> indexShards;
        /**
         * The search load of the request outside its drivers, and the waiting of its tasks for the worker pool.
         */
        private final QueryLoad load = new QueryLoad();
        private final AtomicBoolean released = new AtomicBoolean();
        /**
         * The part of the query the request is, a child of the query's task. Its drivers allocate through the query's breaker,
         * so the memory of the fetch is the query's.
         */
        private final QueryScheduler.QueryPart part;
        private final BlockFactory queryBlockFactory;

        Execution(FetchRequest request, CancellableTask task, boolean peakMemoryHeader, ActionListener<FetchResponse> listener) {
            this.request = request;
            this.task = task;
            this.peakMemoryHeader = peakMemoryHeader;
            this.listener = listener;
            this.contexts = new ArrayList<>(request.shardDocs().size());
            this.indexShards = new ArrayList<>(request.shardDocs().size());
            this.part = searchService.queryPart(task);
            this.queryBlockFactory = blockFactory.newQueryFactory(part.breaker(), part.bigArrays(bigArrays));
        }

        void start() {
            // the rows of each slice, in slice order. Only the driver that took a slice adds to its list, and the response
            // reads them once every driver finished.
            List<List<Page>> pagesBySlice;
            List<Driver> drivers;
            DriverExecutor driverExecutor;
            TaskLoadAttribution.Target setupLoad;
            try {
                task.ensureNotCancelled();
                ensureTheIndicesHoldEveryShard();
                Set<String> unmappedFieldNames = unmappedFieldNames(request.attributes(), request.computed());
                List<FetchDocsSourceOperator.ShardDocs> docs = new ArrayList<>(request.shardDocs().size());
                for (int position = 0; position < request.shardDocs().size(); position++) {
                    FetchRequest.ShardDocs shard = request.shardDocs().get(position);
                    contexts.add(openShard(position, shard, unmappedFieldNames));
                    docs.add(new FetchDocsSourceOperator.ShardDocs(position, shard.segments(), shard.docs()));
                }
                // the drivers charge the time their sources don't attribute to a shard to all of them, like a data node
                // compute of the query phase
                TaskLoadAttribution.Target shardsLoad = ShardSearchStats.target(contexts.stream().map(DefaultShardContext::stats).toList());
                // opening the shards on this thread is work for them, like acquiring the search contexts of the query phase
                setupLoad = shardsLoad == null ? null : load.charging(shardsLoad);
                if (setupLoad != null) {
                    TaskLoadAttribution.attribute(setupLoad);
                }
                FetchSliceQueue slices = FetchSliceQueue.create(docs);
                pagesBySlice = new ArrayList<>(slices.sliceCount());
                for (int s = 0; s < slices.sliceCount(); s++) {
                    pagesBySlice.add(new ArrayList<>(1));
                }
                drivers = createDrivers(slices, pagesBySlice, shardsLoad);
                driverExecutor = driverExecutors.forRequest(queryId(), searchedShards(slices), load);
            } catch (Exception e) {
                fail(e);
                return;
            }
            if (setupLoad != null) {
                // a driver can respond before this task ends, and the response reports what the load holds then
                TaskLoadAttribution.chargeSoFar(setupLoad, System.nanoTime());
            }
            long setupNanos = System.nanoTime() - startNanos;
            // runs at once when the task is already cancelled, and the drivers fail on their first iteration
            task.addListener(() -> {
                String reason = Objects.requireNonNullElse(task.getReasonCancelled(), "task was cancelled");
                drivers.forEach(driver -> driver.cancel(reason));
            });
            ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
            // a driver that fails cancels the others, and the request fails once all of them ended
            new DriverRunner(threadContext) {
                @Override
                protected void start(Driver driver, ActionListener<Void> driverListener) {
                    Driver.start(threadContext, driverExecutor, driver, Driver.DEFAULT_MAX_ITERATIONS, driverListener);
                }
            }.runToCompletion(drivers, new ActionListener<>() {
                // not ActionListener#wrap: when respond throws, wrap would fail the request again and release the pages twice
                @Override
                public void onResponse(Void ignored) {
                    respond(concat(pagesBySlice), drivers, setupNanos);
                }

                @Override
                public void onFailure(Exception e) {
                    Releasables.closeExpectNoException(concat(pagesBySlice));
                    fail(e);
                }
            });
        }

        /**
         * Security replaced the index expressions of the request with the indices and aliases the user may read, and the
         * searcher of a shard of another index would read it without the document and field level security of that index.
         * That happens when an alias the query read through moved to other indices before the fetch. So such a shard fails
         * the request.
         */
        private void ensureTheIndicesHoldEveryShard() {
            String[] resolved = indexNameExpressionResolver.concreteIndexNames(
                projectResolver.getProjectMetadata(clusterService.state()),
                request
            );
            Set<String> indices = new HashSet<>(Arrays.asList(resolved));
            for (FetchRequest.ShardDocs shard : request.shardDocs()) {
                if (indices.contains(shard.shardId().getIndexName()) == false) {
                    throw new IllegalArgumentException(
                        "shard "
                            + shard.shardId()
                            + " isn't in the indices "
                            + Arrays.toString(request.indices())
                            + " of the fetch request, an alias the query read through may have moved"
                    );
                }
            }
        }

        private DefaultShardContext openShard(int position, FetchRequest.ShardDocs shard, Set<String> unmappedFieldNames)
            throws IOException {
            ReaderContext readerContext;
            try {
                readerContext = searchService.findReaderContext(shard.contextId(), request, shard.shardId());
            } catch (SearchContextMissingException e) {
                // A reader this node no longer holds, like a reader of the query's snapshot on a copy that relocated, which the
                // query phase read by reopening it. A retryable id carries the id of its segments, and a reader reopened on the
                // same segments holds the same documents under the same doc ids. Any other reader may hold other documents.
                if (shard.contextId().isRetryable() == false) {
                    throw e;
                }
                readerContext = searchService.createOrGetReaderContext(reopenRequest(shard), task);
            }
            ShardSearchRequest shardRequest = new ShardSearchRequest(
                shard.shardId(),
                request.configuration().absoluteStartedTimeInMillis(),
                AliasFilter.EMPTY,
                request.clusterAlias(),
                SplitShardCountSummary.UNSET
            );
            // A context under the id the documents name stays: it is the one the query phase read, or a copy that relocated
            // here, which another request may have opened and the next reads find again. A context under a new id is one this
            // request opened and no one else knows, so it is freed here.
            ShardSearchContextId openedId = readerContext.id();
            Releasable freeOpened = openedId.equals(shard.contextId()) ? () -> {} : () -> searchService.freeReaderContext(openedId);
            SearchContext searchContext;
            try {
                searchContext = searchService.createSearchContext(
                    readerContext,
                    shardRequest,
                    SearchService.NO_TIMEOUT,
                    searchService.queryPart(task)
                );
            } catch (Exception e) {
                freeOpened.close();
                throw e;
            }
            // once the request and the pages dropped their references, after the response
            searchContext.addReleasable(freeOpened);
            boolean success = false;
            try {
                // reads the fields as the query phase did, a name under a flattened field included
                EsqlSearchExecutionContext executionContext = new EsqlSearchExecutionContext(
                    searchContext.getSearchExecutionContext(),
                    QueryWarnings.EMIT,
                    unmappedFieldNames,
                    request.configuration().flattenedKeys()
                );
                searchContext.addReleasable(executionContext::releaseQueryConstructionMemory);
                // the request's reference, the first on the context. The search context closes once every reference is gone.
                DefaultShardContext context = new DefaultShardContext(position, searchContext, executionContext, AliasFilter.EMPTY);
                indexShards.add(searchContext.indexShard());
                success = true;
                return context;
            } finally {
                if (success == false) {
                    searchContext.close();
                }
            }
        }

        /**
         * The request that reopens the reader of {@code shard} on the segments its id names, with the default keep-alive
         * of this node, see {@link SearchService#createOrGetReaderContext}.
         */
        private ShardSearchRequest reopenRequest(FetchRequest.ShardDocs shard) {
            return new ShardSearchRequest(
                OriginalIndices.NONE,
                shard.shardId(),
                -1,
                -1,
                SearchType.QUERY_THEN_FETCH,
                null,
                null,
                AliasFilter.EMPTY,
                1.0f,
                true,
                null,
                request.configuration().absoluteStartedTimeInMillis(),
                request.clusterAlias(),
                shard.contextId(),
                null,
                SequenceNumbers.UNASSIGNED_SEQ_NO,
                SearchService.NO_TIMEOUT,
                false,
                SplitShardCountSummary.UNSET,
                null,
                true
            );
        }

        /**
         * The query of this request: the task of the query's coordinator, its parent. The query scheduler tracks a query by
         * it on every node.
         */
        private TaskId queryId() {
            TaskId parent = task.getParentTaskId();
            return parent.isSet() ? parent : new TaskId(clusterService.localNode().getId(), task.getId());
        }

        /**
         * The shards the drivers read, for the query scheduler. A shard has work while one of its slices is unfinished. The
         * scheduler wants each shard once, and a request may read a shard through more than one context.
         */
        private List<QueryScheduler.SearchedShard> searchedShards(FetchSliceQueue slices) {
            Map<IndexShard, List<BooleanSupplier>> work = new LinkedHashMap<>();
            for (int position = 0; position < indexShards.size(); position++) {
                work.computeIfAbsent(indexShards.get(position), shard -> new ArrayList<>(1)).add(slices.hasUnfinishedSlices(position));
            }
            List<QueryScheduler.SearchedShard> shards = new ArrayList<>(work.size());
            work.forEach((shard, hasWork) -> shards.add(new QueryScheduler.SearchedShard(shard, () -> {
                for (BooleanSupplier contextHasWork : hasWork) {
                    if (contextHasWork.getAsBoolean()) {
                        return true;
                    }
                }
                return false;
            })));
            return shards;
        }

        /**
         * The drivers that load the documents. They share {@code slices} and take them as they go, at most
         * {@code task_concurrency} drivers, and never more drivers than full slices of documents.
         *
         * @param shardsLoad the search load of the request's shards, for the time of the drivers their sources don't
         *                   attribute to one shard
         */
        private List<Driver> createDrivers(
            FetchSliceQueue slices,
            List<List<Page>> pagesBySlice,
            @Nullable TaskLoadAttribution.Target shardsLoad
        ) {
            IndexedByShardIdFromList<DefaultShardContext> shardContexts = new IndexedByShardIdFromList<>(contexts);
            EsPhysicalOperationProviders operationProviders = new EsPhysicalOperationProviders(
                request.configuration().newFoldContext(),
                request.configuration(),
                shardContexts,
                searchService.getIndicesService().getAnalysis(),
                // a slice already bounds its documents, so the reader never cuts its page, and each slice is one page
                plannerSettings.get().valuesLoadingJumboSize(NO_JUMBO_SIZE),
                searchService.getIndicesService().storeBytesReadSupplier(),
                QueryWarnings.EMIT
            );
            FetchComputation computation = FetchComputation.plan(
                plannerSettings.get(),
                flags.get(),
                request.configuration(),
                request.attributes(),
                request.computed(),
                contexts
            );
            ValuesSourceReaderOperator.Factory reader = operationProviders.valuesSourceReader(computation.loaded(), 0);
            List<Operator.OperatorFactory> evaluators = computation.evaluators(
                request.configuration().newFoldContext(),
                shardContexts,
                searchService.getIndicesService().getAnalysis(),
                plannerSettings.get()
            );
            int taskConcurrency = request.configuration().pragmas().taskConcurrency(clusterService.getSettings());
            // A driver gets at least about one full slice of documents, also when the documents lie in many small slices.
            // A slice holds at most SLICE_DOCS documents, so this never starts more drivers than slices.
            int fullSlices = Math.ceilDiv(slices.docCount(), FetchSliceQueue.SLICE_DOCS);
            int driverCount = Math.max(1, Math.min(taskConcurrency, fullSlices));
            List<Driver> drivers = new ArrayList<>(driverCount);
            boolean success = false;
            try {
                for (int d = 0; d < driverCount; d++) {
                    Driver driver = createDriver(shardContexts, reader, evaluators, computation.responseChannels(), slices, pagesBySlice);
                    drivers.add(driver);
                    driver.loadTarget(shardsLoad);
                }
                success = true;
                return drivers;
            } finally {
                if (success == false) {
                    // no driver started, so nothing else closes them
                    Releasables.closeExpectNoException(drivers);
                }
            }
        }

        /**
         * A driver that takes slices from {@code slices} and loads the attributes of the request for their documents. It
         * adds the rows of each slice, without the {@code _doc} column and the position of the slice, to the list of that
         * slice in {@code pagesBySlice}.
         */
        private Driver createDriver(
            IndexedByShardIdFromList<DefaultShardContext> shardContexts,
            ValuesSourceReaderOperator.Factory readerFactory,
            List<Operator.OperatorFactory> evaluatorFactories,
            int[] responseChannels,
            FetchSliceQueue slices,
            List<List<Page>> pagesBySlice
        ) {
            LocalCircuitBreaker localBreaker = new LocalCircuitBreaker(
                queryBlockFactory.breaker(),
                localBreakerSettings.overReservedBytes(),
                localBreakerSettings.maxOverReservedBytes()
            );
            List<Releasable> built = new ArrayList<>();
            built.add(localBreaker);
            boolean success = false;
            try {
                DriverContext driverContext = new DriverContext(
                    queryBlockFactory.bigArrays(),
                    queryBlockFactory.newChildFactory(localBreaker),
                    localBreakerSettings,
                    DESCRIPTION
                );
                FetchDocsSourceOperator source = new FetchDocsSourceOperator(driverContext.blockFactory(), shardContexts, slices);
                built.add(source);
                Operator reader = readerFactory.get(driverContext);
                built.add(reader);
                List<Operator> operators = new ArrayList<>();
                operators.add(reader);
                for (Operator.OperatorFactory evaluator : evaluatorFactories) {
                    Operator operator = evaluator.get(driverContext);
                    built.add(operator);
                    operators.add(operator);
                }
                // the source emits the _doc column and the position of the slice, the reader adds the loaded columns and the
                // evaluators the computed ones
                int[] attributes = responseChannels;
                OutputOperator output = new OutputOperator(List.of(), Function.identity(), page -> {
                    try {
                        int slice = page.<IntBlock>getBlock(1).getInt(0);
                        Page rows = page.projectBlocks(attributes);
                        // the response releases the rows on another thread
                        rows.allowPassingToDifferentDriver();
                        pagesBySlice.get(slice).add(rows);
                    } finally {
                        // releases the _doc column and with it the references of the page on its shard
                        page.releaseBlocks();
                    }
                });
                Driver driver = new Driver(
                    new TaskId(clusterService.localNode().getId(), task.getId()).toString(),
                    DESCRIPTION,
                    clusterService.getClusterName().value(),
                    clusterService.getNodeName(),
                    System.currentTimeMillis(),
                    System.nanoTime(),
                    driverContext,
                    request::getDescription,
                    source,
                    operators,
                    output,
                    request.configuration().pragmas().statusInterval(),
                    localBreaker
                );
                success = true;
                return driver;
            } finally {
                if (success == false) {
                    // the driver never existed, so nothing else closes them
                    Releasables.closeExpectNoException(built);
                }
            }
        }

        private void respond(List<Page> pages, List<Driver> drivers, long setupNanos) {
            FetchResponse response;
            try {
                response = new FetchResponse(pages, completionInfo(drivers), System.nanoTime() - startNanos, setupNanos);
            } catch (Exception e) {
                Releasables.closeExpectNoException(pages);
                fail(e);
                return;
            }
            // the coordinator places the rows of the response by their position, so every document needs one row
            assert response.rows() == request.totalDocs()
                : "fetched [" + response.rows() + "] rows for [" + request.totalDocs() + "] documents";
            logger.debug(
                "fetch [{}] loaded [{}] rows from [{}] shards on [{}] drivers in [{}]",
                request.sessionId(),
                response.rows(),
                request.shardDocs().size(),
                drivers.size(),
                TimeValue.timeValueNanos(response.tookNanos())
            );
            try {
                if (peakMemoryHeader) {
                    // a response that trips the breaker while it is serialized goes back as an error, which carries the header
                    writePeakMemory();
                }
                ActionListener.respondAndRelease(listener, response);
            } finally {
                release();
            }
        }

        /**
         * The counters of the drivers, and their profiles when the query is profiled.
         */
        private DriverCompletionInfo completionInfo(List<Driver> drivers) {
            if (request.configuration().profile()) {
                return DriverCompletionInfo.includingProfiles(
                    drivers,
                    DESCRIPTION,
                    clusterService.getClusterName().value(),
                    clusterService.getNodeName(),
                    request.attributes().toString(),
                    null,
                    new PlanTimeProfile(),
                    0L,
                    load,
                    part.peakMemoryBytes(),
                    false,
                    null,
                    null
                );
            }
            return DriverCompletionInfo.excludingProfiles(drivers, 0L, load, part.peakMemoryBytes(), false);
        }

        /**
         * Fails the request. The peak memory of the query goes in a response header, as the failure can't carry it.
         */
        private void fail(Exception e) {
            try {
                writePeakMemory();
            } finally {
                try {
                    listener.onFailure(e);
                } finally {
                    release();
                }
            }
        }

        private void writePeakMemory() {
            FailedComputeUsageHeader.write(
                transportService.getThreadPool().getThreadContext(),
                DriverCompletionInfo.EMPTY.withPeakMemory(part.peakMemoryBytes())
            );
        }

        /**
         * Frees the contexts the request reads for the last time, then drops the request's references on its shards, on the
         * pool that frees search contexts. Once, whichever way the request ended. Only the shards the request opened free
         * their contexts, so a request frees only contexts it was allowed to read.
         */
        private void release() {
            if (released.compareAndSet(false, true) == false) {
                return;
            }
            // the pages of the response may outlive it, the query stays tracked until they are released
            part.close();
            searchService.getFreeContextExecutor().execute(new AbstractRunnable() {
                @Override
                protected void doRun() {
                    for (int position = 0; position < contexts.size(); position++) {
                        FetchRequest.ShardDocs shard = request.shardDocs().get(position);
                        if (shard.freeAfterFetch()) {
                            // the request's reference keeps the reader open until it drops it below
                            boolean found = searchService.freeReaderContext(shard.contextId());
                            logger.debug(
                                "freed fetch context [{}] after its last fetch{}",
                                shard.contextId(),
                                found ? "" : ", it was gone"
                            );
                        }
                    }
                    Releasables.close(contexts.stream().map(context -> (Releasable) context::decRef).toList());
                }

                @Override
                public void onFailure(Exception e) {
                    logger.warn("failed to release the shards of a fetch request", e);
                }
            });
        }
    }

    private static List<Page> concat(List<List<Page>> pagesBySlice) {
        List<Page> pages = new ArrayList<>();
        for (List<Page> slicePages : pagesBySlice) {
            pages.addAll(slicePages);
        }
        return pages;
    }

    /**
     * The fields among {@code attributes} that some shards may not map. Each shard resolves them to what it holds, like in
     * the query phase, so a fetched column has the values the query phase would have loaded.
     */
    private static Set<String> unmappedFieldNames(List<Attribute> attributes, List<Alias> computed) {
        Set<String> names = new HashSet<>();
        for (Attribute attribute : attributes) {
            if (attribute instanceof FieldAttribute field) {
                PlannerUtils.collectUnmappedFieldName(field, names);
            }
        }
        computed.forEach(alias -> alias.forEachDown(FieldAttribute.class, field -> PlannerUtils.collectUnmappedFieldName(field, names)));
        return names;
    }
}
