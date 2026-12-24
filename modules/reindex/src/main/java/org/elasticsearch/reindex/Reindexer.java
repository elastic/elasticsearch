/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.apache.http.Header;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.nio.reactor.IOReactorConfig;
import org.apache.http.message.BasicHeader;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MetadataIndexTemplateService;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.BackoffPolicy;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.uid.Versions;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchTask;
import org.elasticsearch.index.reindex.PaginatedSearchFailure;
import org.elasticsearch.index.reindex.ReindexAction;
import org.elasticsearch.index.reindex.ReindexRequest;
import org.elasticsearch.index.reindex.RejectAwareActionListener;
import org.elasticsearch.index.reindex.RemoteInfo;
import org.elasticsearch.index.reindex.ResumeBulkByPaginatedSearchRequest;
import org.elasticsearch.index.reindex.ResumeBulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.ResumeInfo;
import org.elasticsearch.index.reindex.ResumeReindexAction;
import org.elasticsearch.index.reindex.TaskRelocatedException;
import org.elasticsearch.index.reindex.WorkerBulkByPaginatedSearchTaskState;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.node.ShutdownPrepareService;
import org.elasticsearch.reindex.remote.RemotePitPaginatedHitSource;
import org.elasticsearch.reindex.remote.RemoteReindexingUtils;
import org.elasticsearch.reindex.remote.RemoteScrollablePaginatedHitSource;
import org.elasticsearch.script.CtxMap;
import org.elasticsearch.script.ReindexMetadata;
import org.elasticsearch.script.ReindexScript;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.slice.SliceBuilder;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.tasks.TaskResult;
import org.elasticsearch.tasks.TaskResultsService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;

import static java.util.Collections.emptyList;
import static java.util.Collections.synchronizedList;
import static org.elasticsearch.common.BackoffPolicy.exponentialBackoff;
import static org.elasticsearch.index.VersionType.INTERNAL;
import static org.elasticsearch.reindex.ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE;
import static org.elasticsearch.reindex.remote.RemoteReindexingUtils.closePit;
import static org.elasticsearch.reindex.remote.RemoteReindexingUtils.openPit;

public class Reindexer {

    private static final Logger logger = LogManager.getLogger(Reindexer.class);

    private final ClusterService clusterService;
    private final ReindexSettings reindexSettings;
    private final ProjectResolver projectResolver;
    private final Client client;
    private final ThreadPool threadPool;
    private final ScriptService scriptService;
    private final ReindexSslConfig reindexSslConfig;
    @Nullable
    private final ReindexMetrics reindexMetrics;
    @Nullable
    private final BulkByPaginatedSearchSearchContextMetrics bulkByPaginatedSearchSearchContextMetrics;
    private final TaskManager taskManager;
    private final TransportService transportService;
    private final ReindexRelocationNodePicker relocationNodePicker;
    private final FeatureService featureService;
    private final TaskResultsService taskResultsService;
    private final TimeValue reindexShutdownGracePeriod;
    private final CircuitBreaker requestBreaker;

    Reindexer(
        ClusterService clusterService,
        ReindexSettings reindexSettings,
        ProjectResolver projectResolver,
        Client client,
        ThreadPool threadPool,
        ScriptService scriptService,
        ReindexSslConfig reindexSslConfig,
        @Nullable ReindexMetrics reindexMetrics,
        @Nullable BulkByPaginatedSearchSearchContextMetrics bulkByPaginatedSearchSearchContextMetrics,
        TransportService transportService,
        ReindexRelocationNodePicker relocationNodePicker,
        FeatureService featureService,
        TaskResultsService taskResultsService,
        CircuitBreakerService circuitBreakerService
    ) {
        this.clusterService = clusterService;
        this.reindexSettings = Objects.requireNonNull(reindexSettings);
        this.projectResolver = projectResolver;
        this.client = client;
        this.threadPool = threadPool;
        this.scriptService = scriptService;
        this.reindexSslConfig = reindexSslConfig;
        this.reindexMetrics = reindexMetrics;
        this.bulkByPaginatedSearchSearchContextMetrics = bulkByPaginatedSearchSearchContextMetrics;
        this.taskManager = transportService.getTaskManager(); // implicit null check
        this.transportService = transportService;
        this.relocationNodePicker = Objects.requireNonNull(relocationNodePicker);
        this.featureService = featureService;
        this.taskResultsService = Objects.requireNonNull(taskResultsService);
        this.reindexShutdownGracePeriod = ShutdownPrepareService.MAXIMUM_REINDEXING_TIMEOUT_SETTING.get(clusterService.getSettings());
        this.requestBreaker = Objects.requireNonNull(circuitBreakerService.getBreaker(CircuitBreaker.REQUEST));
    }

    public void initTask(BulkByPaginatedSearchTask task, ReindexRequest request, ActionListener<Void> listener) {
        final ActionListener<Void> initListener = listener.delegateFailure((l, v) -> {
            initTaskForRelocationIfEnabled(task);
            l.onResponse(v);
        });
        BulkByPaginatedSearchParallelizationHelper.initTaskState(task, request, client, initListener);
    }

    public void execute(
        final BulkByPaginatedSearchTask task,
        final ReindexRequest request,
        final Client bulkClient,
        final ActionListener<BulkByPaginatedSearchResponse> listener
    ) {
        final var closeRemoteInfoListener = ActionListener.releaseAfter(listener, request.getRemoteInfo()); // null-safe
        final ResumeInfo resumeInfo = request.getResumeInfo().orElse(null);
        if (resumeInfo != null && resumeInfo.sourceTaskResult() != null) {
            // source task result should be present for top-level tasks only (e.g. leader or non-sliced worker)
            storeRelocationSourceTaskResult(
                task,
                resumeInfo,
                ActionListener.wrap(v -> doExecute(task, request, bulkClient, closeRemoteInfoListener), closeRemoteInfoListener::onFailure)
            );
        } else {
            doExecute(task, request, bulkClient, closeRemoteInfoListener);
        }
    }

    /**
     * Stores the source task's result in the {@code .tasks} index, patching the error with a {@link TaskRelocatedException} that contains
     * the new task ID on the destination node. This preserves the relocation chain for the management APIs even if the source node fails
     * to store its task result. For sliced reindex tasks, only the leader will store the source task result.
     */
    private void storeRelocationSourceTaskResult(BulkByPaginatedSearchTask task, ResumeInfo resumeInfo, ActionListener<Void> listener) {
        assert task.isLeader() || (task.isWorker() && task.getParentTaskId().isSet() == false)
            : "Only top level source task result should be stored, result for sliced workers should not be stored";
        final var relocatedException = new TaskRelocatedException(
            resumeInfo.relocationOrigin().originalTaskId(),
            new TaskId(clusterService.localNode().getId(), task.getId())
        );
        final TaskResult patched;
        try {
            patched = resumeInfo.sourceTaskResult().withError(relocatedException);
        } catch (IOException e) {
            listener.onFailure(e);
            return;
        }
        taskResultsService.storeResult(patched, listener);
    }

    private void doExecute(
        BulkByPaginatedSearchTask task,
        ReindexRequest request,
        Client bulkClient,
        ActionListener<BulkByPaginatedSearchResponse> listener
    ) {
        // todo: move relocations to BulkByPaginatedSearchParallelizationHelper rather than having it in Reindexer, makes it generic
        // for update-by-query and delete-by-query
        final ActionListener<BulkByPaginatedSearchResponse> responseListener = wrapWithMetrics(
            listenerWithRelocations(task, request, relocationResponseLoggingListener(task), listener),
            reindexMetrics,
            task,
            request
        );

        final boolean isRemote = request.getRemoteInfo() != null;
        Consumer<Version> workerAction = createWorkerAction(task, request, bulkClient, responseListener);

        // Point-in-time searching is disabled, so default to scroll
        if (featureService.clusterHasFeature(clusterService.state(), REINDEX_PIT_SEARCH_FEATURE) == false) {
            executePaginatedSearch(task, request, responseListener, workerAction, null);
        }
        /**
         * Point-in-time searching is enabled
         * As this is a request to reindex from remote, we need to determine the remote version prior to execution
         * NB {@link ReindexRequest} forbids remote requests and slices > 1, so we're guaranteed to be running on the only slice.
         * Once slicing for remote is enabled, we'll need to change this to prevent duplicate remote version look-ups
         */
        else if (isRemote) {
            assert request.getSlices() == 1 : "remote reindex must use slices==1";
            lookupRemoteVersionAndExecute(task, request, bulkClient, responseListener, workerAction);
        }
        // Point-in-time searching is enabled, and this is a local request
        else {
            // If PIT is already set (worker received sliced request from leader), skip opening a new PIT
            if (request.getSearchRequest().source() != null && request.getSearchRequest().source().pointInTimeBuilder() != null) {
                ActionListener<BulkByPaginatedSearchResponse> listenerWithClosePit = wrapListenerWithClosePit(
                    request.getSearchRequest().source().pointInTimeBuilder().getEncodedId(),
                    responseListener,
                    this::closeLocalPit,
                    task,
                    shouldNotClosePitOnResponse(task)
                );
                Consumer<Version> workerActionWithClosePit = createWorkerAction(task, request, bulkClient, listenerWithClosePit);
                executePaginatedSearch(task, request, listenerWithClosePit, workerActionWithClosePit, null);
            } else {
                normalizeRequestOnOpeningPit(request);
                openPitAndExecute(task, request, bulkClient, responseListener);
            }
        }
    }

    /**
     * Creates the worker action that runs the reindex.
     * When PIT is used, the listener should include runAfter logic to close the PIT.
     */
    private Consumer<Version> createWorkerAction(
        BulkByPaginatedSearchTask task,
        ReindexRequest request,
        Client bulkClient,
        ActionListener<BulkByPaginatedSearchResponse> listener
    ) {
        return remoteVersion -> {
            ParentTaskAssigningClient assigningClient = new ParentTaskAssigningClient(client, clusterService.localNode(), task);
            ParentTaskAssigningClient assigningBulkClient = new ParentTaskAssigningClient(bulkClient, clusterService.localNode(), task);
            AsyncIndexBySearchAction searchAction = new AsyncIndexBySearchAction(
                task,
                logger,
                assigningClient,
                assigningBulkClient,
                threadPool,
                scriptService,
                projectResolver.getProjectState(clusterService.state()),
                reindexSslConfig,
                request,
                listener,
                remoteVersion,
                reindexShutdownGracePeriod,
                bulkByPaginatedSearchSearchContextMetrics,
                reindexSettings,
                requestBreaker
            );
            searchAction.start();
        };
    }

    /**
     * Runs the sliced action
     */
    private void executePaginatedSearch(
        BulkByPaginatedSearchTask task,
        ReindexRequest request,
        ActionListener<BulkByPaginatedSearchResponse> listener,
        Consumer<Version> workerAction,
        @Nullable Version remoteVersion
    ) {
        BulkByPaginatedSearchParallelizationHelper.executeSlicedAction(
            task,
            request,
            ReindexAction.INSTANCE,
            listener,
            client,
            clusterService.localNode(),
            remoteVersion,
            workerAction
        );
    }

    /// Performs normalization required on the `ReindexRequest` when using PIT.
    private void normalizeRequestOnOpeningPit(ReindexRequest request) {
        SearchSourceBuilder source = request.getSearchRequest().source();
        // If we are performing a sliced operation and not sharing a PIT between slices, we have to disable some optimizations to guarantee
        // consistency. This applies for manually sliced operations, when source.slice() is non-null on the request when we open the PIT.
        // It does not apply for automatically sliced operations, which share a PIT: for the parent request, source.slice() will be null;
        // for the children, we will not call this method because the PIT was already opened for the parent.
        if (source != null && source.slice() != null) {
            // If the user has not specified a slicing field, use _id (instead of Lucene ID, the default for PIT slicing) for ensure
            // consistency if document updates occur between slices:
            if (source.slice().getField() == null) {
                source.slice(new SliceBuilder(IdFieldMapper.NAME, source.slice().getId(), source.slice().getMax()));
            }
            // We also have to disable slicing by shard to maintain slice consistency in the presence of resharding, which can cause
            // the set of documents on a shard to change between slices when PIT is not shared.
            source.slice(SliceBuilder.withoutShardOptimization(source.slice()));
        }
    }

    /**
     * Opens a PIT on the local cluster, runs the sliced action, and closes the PIT when done.
     */
    private void openPitAndExecute(
        BulkByPaginatedSearchTask task,
        ReindexRequest request,
        Client bulkClient,
        ActionListener<BulkByPaginatedSearchResponse> listener
    ) {
        SearchRequest searchRequest = request.getSearchRequest();
        String[] indices = searchRequest.indices();

        // The routing and preference parameters can be set for a PIT request. However, scroll currently does not use these,
        // so for parity we assert here in case that changes. A source [_slice] is the exception: it sets routing to scope the read to a
        // slice and is forwarded to the PIT so the point-in-time is opened over the correct shards.
        assert searchRequest.routing() == null || searchRequest.isRoutingFromSlice()
            : "Routing is set in the search request, but is not being used when opening the PIT.";
        assert searchRequest.preference() == null : "Preference is set in the search request, but is not being used when opening the PIT.";
        assert searchRequest.allowPartialSearchResults() == null || searchRequest.allowPartialSearchResults() == false
            : "allow_partial_search_results must be false when opening a PIT to match scroll search behavior";

        OpenPointInTimeRequest pitRequest = new OpenPointInTimeRequest(indices).indicesOptions(searchRequest.indicesOptions())
            .keepAlive(reindexSettings.pitKeepAlive())
            .allowPartialSearchResults(false);
        // The PIT is opened in slice mode like its source; with no [_slice] that reads every slice.
        if (searchRequest.isRoutingFromSlice()) {
            pitRequest.routing(searchRequest.routing()).setRoutingFromSlice(true);
        }
        if (searchRequest.getProjectRouting() != null) {
            pitRequest.projectRouting(searchRequest.getProjectRouting());
        }
        // Elasticsearch uses an index-filter when opening a PIT to perform shard-level pruning (removing unnecessary shards from the
        // point-in-time snapshot, improving performance and memory demands). Document filtering still runs for each subsequent pit
        // search. When the source query is null, the effective query is match_all, and we omit the index_filter parameter rather than
        // explicitly setting it, saving the cost of the match_all search incurred during the shard-level pruning.
        if (searchRequest.source() != null && searchRequest.source().query() != null) {
            pitRequest.indexFilter(searchRequest.source().query());
        }

        // NB this is a local request, so we call the TransportAction rather than issuing a REST call
        client.execute(TransportOpenPointInTimeAction.TYPE, pitRequest, listener.delegateFailureAndWrap((l, pitResponse) -> {
            BytesReference pitId = pitResponse.getPointInTimeId();
            request.convertSearchRequestToUsePit(pitId, reindexSettings.pitKeepAlive());
            ActionListener<BulkByPaginatedSearchResponse> listenerWithClosePit = wrapListenerWithClosePit(
                pitId,
                l,
                this::closeLocalPit,
                task,
                shouldNotClosePitOnResponse(task)
            );
            Consumer<Version> workerActionWithClosePit = createWorkerAction(task, request, bulkClient, listenerWithClosePit);
            executePaginatedSearch(task, request, listenerWithClosePit, workerActionWithClosePit, null);
        }));
    }

    /**
     * Wraps a listener to close the PIT when the task completes (success or failure).
     * <p>
     * On <strong>response</strong>: closes the PIT unless the response carries {@link BulkByPaginatedSearchResponse#getTaskResumeInfo()}
     * (relocation handoff to another node) or {@code shouldNotCloseOnResponse} is true (e.g. a sliced worker whose leader
     * owns the shared PIT).
     * <p>
     * On <strong>failure</strong>: skips closing when the failure is {@link TaskRelocatedException}, or when the task
     * has transitioned into {@link BulkByPaginatedSearchTask.RelocationProgress.State#HANDOFF_INITIATED} so the destination
     * can still adopt the PIT.
     * <p>
     * The wrapped listener is notified only after {@code closePit} completes (including any async remote close and
     * {@link RestClient#close()} for remote reindex).
     * Visible for testing
     */
    static ActionListener<BulkByPaginatedSearchResponse> wrapListenerWithClosePit(
        BytesReference pitId,
        ActionListener<BulkByPaginatedSearchResponse> listener,
        BiConsumer<BytesReference, ActionListener<Void>> closePit
    ) {
        return wrapListenerWithClosePit(pitId, listener, closePit, null, () -> false);
    }

    /**
     * Same as {@link #wrapListenerWithClosePit(BytesReference, ActionListener, BiConsumer)} but with task context.
     * When {@code shouldNotCloseOnResponse} returns true, the PIT is not closed on response (e.g. sliced workers
     * must not close the shared PIT; only the leader closes when all complete).
     */
    static ActionListener<BulkByPaginatedSearchResponse> wrapListenerWithClosePit(
        BytesReference pitId,
        ActionListener<BulkByPaginatedSearchResponse> listener,
        BiConsumer<BytesReference, ActionListener<Void>> closePit,
        @Nullable BulkByPaginatedSearchTask task,
        BooleanSupplier shouldNotCloseOnResponse
    ) {
        return wrapListenerWithClosePit(pitId, listener, closePit, task, shouldNotCloseOnResponse, Runnable::run);
    }

    /**
     * Same as {@link #wrapListenerWithClosePit(BytesReference, ActionListener, BiConsumer, BulkByPaginatedSearchTask, BooleanSupplier)}
     * but with {@code onSkipClosePit}: when the PIT is not closed on response (resume info present or slice worker),
     * or not closed on failure (relocation in progress), this runs before delegating to the listener.
     * For local PIT use {@link Runnable#run}; for remote PIT use
     * {@code next -> closeRestClientAndRun(restClient, next)} so the RestClient is closed before notifying.
     */
    static ActionListener<BulkByPaginatedSearchResponse> wrapListenerWithClosePit(
        BytesReference pitId,
        ActionListener<BulkByPaginatedSearchResponse> listener,
        BiConsumer<BytesReference, ActionListener<Void>> closePit,
        @Nullable BulkByPaginatedSearchTask task,
        BooleanSupplier shouldNotCloseOnResponse,
        Consumer<Runnable> onSkipClosePit
    ) {
        return new ActionListener<>() {
            @Override
            public void onResponse(BulkByPaginatedSearchResponse response) {
                if (response.getTaskResumeInfo().isEmpty() && shouldNotCloseOnResponse.getAsBoolean() == false) {
                    BytesReference idToClose = response.getPitId().orElse(pitId);
                    closePit.accept(idToClose, ActionListener.wrap(v -> listener.onResponse(response), listener::onFailure));
                } else {
                    onSkipClosePit.accept(() -> listener.onResponse(response));
                }
            }

            @Override
            public void onFailure(Exception e) {
                boolean skipClose = e instanceof TaskRelocatedException || (task != null && task.isRelocationHandoffInitiated());
                if (skipClose == false) {
                    closePit.accept(pitId, ActionListener.wrap(v -> listener.onFailure(e), listener::onFailure));
                } else {
                    onSkipClosePit.accept(() -> listener.onFailure(e));
                }
            }
        };
    }

    /**
     * Closes a point-in-time on the local cluster, releasing the associated search contexts.
     * Failures are logged but not propagated to avoid masking the original completion or failure.
     *
     * @param pitId the encoded PIT identifier to close
     */
    private void closeLocalPit(BytesReference pitId, ActionListener<Void> listener) {
        client.execute(
            TransportClosePointInTimeAction.TYPE,
            new ClosePointInTimeRequest(pitId),
            ActionListener.wrap(r -> listener.onResponse(null), e -> {
                logger.warn("Failed to close local PIT", e);
                listener.onResponse(null);
            })
        );
    }

    /**
     * Closes a point-in-time on the remote cluster and then closes the RestClient.
     * Failures are logged but the RestClient is always closed to avoid connection leaks.
     *
     * @param pitId      the encoded PIT identifier to close on the remote cluster
     * @param restClient the RestClient to close after the PIT is closed
     */
    private void closeRemotePitAndRestClient(BytesReference pitId, RestClient restClient, ActionListener<Void> listener) {
        closePit(pitId, RejectAwareActionListener.wrap(v -> closeRestClientAndRun(restClient, () -> listener.onResponse(null)), e -> {
            logger.warn("Failed to close remote PIT", e);
            closeRestClientAndRun(restClient, () -> listener.onResponse(null));
        }, e -> {
            logger.warn("Failed to close remote PIT (rejected)", e);
            closeRestClientAndRun(restClient, () -> listener.onResponse(null));
        }), threadPool, restClient, requestBreaker, reindexSettings.getMemoryAccountingThresholdInBytes());
    }

    /**
     * Looks up the remote cluster version when reindexing from a remote source.
     * If the remote supports PIT (7.10.0+), this opens a PIT, runs the sliced action, and closes the PIT when done.
     * Otherwise, the default search method is scroll.
     * The RestClient used for lookup (and PIT open/close when applicable) is closed after completion.
     */
    private void lookupRemoteVersionAndExecute(
        BulkByPaginatedSearchTask task,
        ReindexRequest request,
        Client bulkClient,
        ActionListener<BulkByPaginatedSearchResponse> listener,
        Consumer<Version> workerAction
    ) {
        RemoteInfo remoteInfo = request.getRemoteInfo();
        assert reindexSslConfig != null : "Reindex ssl config must be set";
        RestClient restClient = buildRestClient(remoteInfo, reindexSslConfig, task.getId(), synchronizedList(new ArrayList<>()));
        RejectAwareActionListener<Version> rejectAwareListener = new RejectAwareActionListener<>() {
            @Override
            public void onResponse(Version version) {
                boolean canUsePit = version.onOrAfter(Version.V_7_10_0);
                if (canUsePit) {
                    // If PIT is already set (resumed after relocation), skip opening a new PIT
                    if (request.getSearchRequest().source() != null && request.getSearchRequest().source().pointInTimeBuilder() != null) {
                        BytesReference pitId = request.getSearchRequest().source().pointInTimeBuilder().getEncodedId();
                        ActionListener<BulkByPaginatedSearchResponse> listenerWithClosePit = wrapListenerWithClosePit(
                            pitId,
                            listener,
                            (id, whenClosed) -> closeRemotePitAndRestClient(id, restClient, whenClosed),
                            task,
                            shouldNotClosePitOnResponse(task),
                            next -> closeRestClientAndRun(restClient, next)
                        );
                        Consumer<Version> workerActionWithClosePit = createWorkerAction(task, request, bulkClient, listenerWithClosePit);
                        executePaginatedSearch(task, request, listenerWithClosePit, workerActionWithClosePit, version);
                    } else {
                        normalizeRequestOnOpeningPit(request);
                        openRemotePitAndExecute(task, request, bulkClient, listener, restClient, version);
                    }
                }
                // Default to scroll-based search
                else {
                    closeRestClientAndRun(restClient, () -> executePaginatedSearch(task, request, listener, workerAction, version));
                }
            }

            @Override
            public void onFailure(Exception e) {
                closeRestClientAndRun(restClient, () -> listener.onFailure(e));
            }

            @Override
            public void onRejection(Exception e) {
                closeRestClientAndRun(restClient, () -> listener.onFailure(e));
            }
        };

        RemoteReindexingUtils.lookupRemoteVersionWithRetries(
            logger,
            exponentialBackoff(request.getRetryBackoffInitialTime(), request.getMaxRetries()),
            threadPool,
            restClient,
            rejectAwareListener,
            requestBreaker,
            reindexSettings.getMemoryAccountingThresholdInBytes()
        );
    }

    /**
     * Opens a PIT on the remote cluster, runs the sliced action, and closes the PIT when done.
     * The RestClient is closed after the PIT is closed.
     */
    private void openRemotePitAndExecute(
        BulkByPaginatedSearchTask task,
        ReindexRequest request,
        Client bulkClient,
        ActionListener<BulkByPaginatedSearchResponse> listenerWithRelocations,
        RestClient restClient,
        Version remoteVersion
    ) {
        SearchRequest searchRequest = request.getSearchRequest();
        String[] indices = searchRequest.indices();
        // Sends a REST request to the remote node to open a PIT
        openPit(searchRequest, indices, reindexSettings.pitKeepAlive(), remoteVersion, RejectAwareActionListener.wrap(pitId -> {
            request.convertSearchRequestToUsePit(pitId, reindexSettings.pitKeepAlive());
            ActionListener<BulkByPaginatedSearchResponse> listenerWithClosePit = wrapListenerWithClosePit(
                pitId,
                listenerWithRelocations,
                (id, whenClosed) -> closeRemotePitAndRestClient(id, restClient, whenClosed),
                task,
                shouldNotClosePitOnResponse(task),
                next -> closeRestClientAndRun(restClient, next)
            );
            Consumer<Version> workerActionWithClosePit = createWorkerAction(task, request, bulkClient, listenerWithClosePit);
            executePaginatedSearch(task, request, listenerWithClosePit, workerActionWithClosePit, remoteVersion);
        },
            e -> closeRestClientAndRun(restClient, () -> listenerWithRelocations.onFailure(e)),
            e -> closeRestClientAndRun(restClient, () -> listenerWithRelocations.onFailure(e))
        ), threadPool, restClient, requestBreaker, reindexSettings.getMemoryAccountingThresholdInBytes());
    }

    /**
     * Closes the RestClient on the generic thread pool (to avoid closing from the client's own thread), then runs the given action.
     * Package-private for unit tests.
     */
    void closeRestClientAndRun(RestClient restClient, Runnable onCompletion) {
        threadPool.generic().submit(() -> {
            try {
                restClient.close();
            } catch (IOException e) {
                logger.warn("Failed to close RestClient after version lookup", e);
            } finally {
                onCompletion.run();
            }
        });
    }

    /// Listener to log the outcome of a relocation on the **source** node. These logs are used for dashboards.
    ///
    /// We log instead of emitting a metric because the source is being shut down (SIGTERM is what triggered the
    /// relocation), and the metrics agent stops publishing on SIGTERM — so any source-side metric would be dropped.
    ///
    /// Visible for testing.
    static ActionListener<ResumeBulkByPaginatedSearchResponse> relocationResponseLoggingListener(final BulkByPaginatedSearchTask task) {
        return ActionListener.assertOnce(ActionListener.wrap(resp -> {
            logger.info("reindex task [{}] relocation succeeded on source node", task.getId());
        }, e -> {
            if (e instanceof TaskCancelledException) {
                // task cancellation exception is expected from user operation, should not count as a failure
                return;
            }
            logger.warn(() -> Strings.format("reindex task [%s] relocation failed on source node", task.getId()), e);
        }));
    }

    /**
     * Wrap listener with reindex metrics. For sliced reindex, this should record once only when all slices complete
     * Visible for testing
     */
    static ActionListener<BulkByPaginatedSearchResponse> wrapWithMetrics(
        ActionListener<BulkByPaginatedSearchResponse> listener,
        @Nullable ReindexMetrics metrics,
        BulkByPaginatedSearchTask task,
        ReindexRequest request
    ) {
        return wrapWithMetrics(listener, metrics, task, request, System::currentTimeMillis);
    }

    /** Overload accepting a clock supplier for testability. Visible for testing*/
    static ActionListener<BulkByPaginatedSearchResponse> wrapWithMetrics(
        final ActionListener<BulkByPaginatedSearchResponse> listener,
        final @Nullable ReindexMetrics metrics,
        final BulkByPaginatedSearchTask task,
        final ReindexRequest request,
        final LongSupplier currentTimeMillisSupplier
    ) {
        if (metrics == null) {
            return listener;
        }
        if (task.isWorker() && task.getParentTaskId().isSet()) {
            // Do not record metrics for slice worker, only leader will record them when all slices are completed
            // Potentially add slice-level metrics for slice worker
            return listener;
        }
        final boolean isRemote = request.getRemoteInfo() != null;
        final ReindexMetrics.SlicingMode slicingMode = ReindexMetrics.resolveSlicingMode(request);
        final boolean relocated = task.isRelocatedTask();
        return new ActionListener<>() {
            private void recordDuration() {
                // handles relocations
                long elapsedTimeSeconds = TimeUnit.MILLISECONDS.toSeconds(
                    currentTimeMillisSupplier.getAsLong() - task.relocationOrigin().originalStartTimeMillis()
                );
                metrics.recordTookTime(elapsedTimeSeconds, isRemote, slicingMode, relocated);
            }

            @Override
            public void onResponse(BulkByPaginatedSearchResponse bulkByPaginatedSearchResponse) {
                if (bulkByPaginatedSearchResponse.getTaskResumeInfo().isPresent()) {
                    // Task will be relocated to a different node
                    // Do not record metrics on the source node, the destination node will record metrics when the relocated task completes
                    assert bulkByPaginatedSearchResponse.getBulkFailures().isEmpty() : "bulk failures should be empty if relocating";
                    assert bulkByPaginatedSearchResponse.getSearchFailures().isEmpty() : "search failures should be empty if relocating";
                    listener.onResponse(bulkByPaginatedSearchResponse);
                    return;
                }
                try {
                    var searchExceptionSample = Optional.ofNullable(bulkByPaginatedSearchResponse.getSearchFailures())
                        .stream()
                        .flatMap(List::stream)
                        .map(PaginatedSearchFailure::getReason)
                        .findFirst();
                    var bulkExceptionSample = Optional.ofNullable(bulkByPaginatedSearchResponse.getBulkFailures())
                        .stream()
                        .flatMap(List::stream)
                        .map(BulkItemResponse.Failure::getCause)
                        .findFirst();
                    if (searchExceptionSample.isPresent() || bulkExceptionSample.isPresent()) {
                        Throwable e = searchExceptionSample.orElseGet(bulkExceptionSample::get);
                        metrics.recordFailure(isRemote, slicingMode, relocated, e);
                    } else {
                        metrics.recordSuccess(isRemote, slicingMode, relocated);
                    }
                    listener.onResponse(bulkByPaginatedSearchResponse);
                } finally {
                    recordDuration();
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    metrics.recordFailure(isRemote, slicingMode, relocated, e);
                    listener.onFailure(e);
                } finally {
                    recordDuration();
                }
            }
        };
    }

    /** Wraps the listener with relocation handling (if applicable). Visible for testing. */
    ActionListener<BulkByPaginatedSearchResponse> listenerWithRelocations(
        final BulkByPaginatedSearchTask task,
        final ReindexRequest request,
        final ActionListener<ResumeBulkByPaginatedSearchResponse> onRelocationResponseListener,
        final ActionListener<BulkByPaginatedSearchResponse> listener
    ) {
        final boolean isRelocationHandledByLeader = getReindexParent(task).isPresent();
        if (isRelocationHandledByLeader) {
            return listener;
        }
        return listener.delegateFailureAndWrap((l, response) -> {
            // note: isRelocationRequested will never be true if the entire cluster doesn't support relocations
            // note: getTaskResumeInfo will only be populated if there's a suitable node to relocate to
            if (task.isRelocationRequested() == false || response.getTaskResumeInfo().isEmpty()) {
                l.onResponse(response);
                return;
            }
            final ClusterState clusterState = clusterService.state();
            final DiscoveryNode nodeToRelocateToNode = relocationNodePicker.pickNode(
                clusterState.nodes(),
                clusterState.metadata().nodeShutdowns()
            ).or(() -> {
                // Hail-mary: during normal graceful conditions this shouldn't be reachable because we should always have a node to relocate
                // to when we're shutting down. But outside of those, the available node(s) to relocate to that made reindex stop to
                // relocate could've died or gotten a shutdown request. Do best-effort relocation to a shutting-down node which might
                // wait for reindex to complete or relocate again.
                final var shuttingDownTargetNode = relocationNodePicker.pickNode(clusterState.nodes(), NodesShutdownMetadata.EMPTY);
                shuttingDownTargetNode.ifPresent(
                    nodeId -> logger.warn(
                        "no node available to relocate reindex task [{}] to, relocating to node [{}] marked for shutdown",
                        task.getId(),
                        nodeId
                    )
                );
                return shuttingDownTargetNode;
            }).map(clusterState.nodes()::get).orElse(null);
            if (nodeToRelocateToNode == null) {
                final var noNodeToRelocateTo = new IllegalStateException(
                    Strings.format("no node available to relocate reindex task [%s] to", task.getId())
                );
                onRelocationResponseListener.onFailure(noNodeToRelocateTo);
                l.onFailure(noNodeToRelocateTo);
                return;
            }
            final ResumeInfo resumeInfo = response.getTaskResumeInfo().get();
            // Source task result is needed to preserve the relocation chain in the .tasks index on destination node.
            // This is to guard against the source node failing before storing its task result containing the new relocated task ID,
            // which would break the relocation chain and cause the management APIs to not be able to follow the chain to find
            // the relocated task
            final TaskResult sourceTaskResult;
            try {
                sourceTaskResult = task.result(clusterService.localNode(), new TaskRelocatedException());
            } catch (IOException e) {
                // Relocation never made it to the destination; notify the logging listener so the failure is recorded
                onRelocationResponseListener.onFailure(e);
                l.onFailure(e);
                return;
            }

            // Capture RPS under the relocation guard, blocking concurrent rethrottle from this point on.
            // RPS is carried on the request itself; the destination allocates the RPS amongst incomplete slices.
            // Completed slices will have the old RPS values.
            final float capturedRPS = task.isLeader()
                ? task.getLeaderState().captureRequestsPerSecondForRelocation()
                : task.getWorkerState().captureRequestsPerSecondForRelocation();
            request.setRequestsPerSecond(capturedRPS);
            request.setResumeInfo(
                new ResumeInfo(resumeInfo.relocationOrigin(), resumeInfo.worker(), resumeInfo.slices(), sourceTaskResult)
            );
            final ResumeBulkByPaginatedSearchRequest resumeRequest = new ResumeBulkByPaginatedSearchRequest(request);
            final ActionListener<ResumeBulkByPaginatedSearchResponse> relocationListener = ActionListener.wrap(resp -> {
                onRelocationResponseListener.onResponse(resp);
                l.onFailure(new TaskRelocatedException(resumeInfo.relocationOrigin().originalTaskId(), resp.getTaskId()));
            }, e -> {
                onRelocationResponseListener.onFailure(e);
                l.onFailure(e);
            });
            // Claim the handoff on the task's RelocationProgress. If a concurrent cancel already won, we must abort
            // relocation so the task is not resumed on the destination while the source is being cancelled.
            if (task.tryInitiateRelocationHandoff() == false) {
                final TaskCancelledException cancelled = new TaskCancelledException(
                    "task cancelled before relocation handoff could begin [" + task.getReasonCancelled() + "]"
                );
                onRelocationResponseListener.onFailure(cancelled);
                l.onFailure(cancelled);
                return;
            }
            sendResume(nodeToRelocateToNode, resumeRequest, new HashSet<>(), relocationListener);
        });
    }

    private void sendResume(
        DiscoveryNode target,
        ResumeBulkByPaginatedSearchRequest request,
        Set<String> rejected,
        ActionListener<ResumeBulkByPaginatedSearchResponse> listener
    ) {
        // Only a rejection before registration proves that another attempt cannot start a duplicate task.
        var attempt = listener.delegateResponse((next, failure) -> {
            if (AbstractResumeBulkByPaginatedSearchAction.rejectedBeforeResume(ExceptionsHelper.unwrapCause(failure), target.getId())) {
                rejected.add(target.getId());
                ClusterState state = clusterService.state();
                var candidates = DiscoveryNodes.builder(state.nodes());
                rejected.forEach(candidates::remove);
                var alternative = relocationNodePicker.pickNode(candidates.build(), state.metadata().nodeShutdowns())
                    .filter(id -> rejected.contains(id) == false)
                    .map(state.nodes()::get);
                if (alternative.isPresent()) {
                    sendResume(alternative.get(), request, rejected, next);
                    return;
                }
            }
            next.onFailure(failure);
        });
        transportService.sendRequest(
            target,
            ResumeReindexAction.NAME,
            request,
            new ActionListenerResponseHandler<>(attempt, ResumeBulkByPaginatedSearchResponse::new, threadPool.generic())
        );
    }

    private void initTaskForRelocationIfEnabled(final BulkByPaginatedSearchTask task) {
        // todo: move initialization to BulkByPaginatedSearchParallelizationHelper rather than having it in Reindexer, makes it generic
        // for update-by-query and delete-by-query
        // set up reindex relocation, specifically the supplier which says whether there is a node to relocate to.
        // we have 3 states to handle:
        // 1. leader which has >= 2 subslices: initialized with a centralized supplier. workers will fetch this and use it.
        // 2. worker which is one of many subslices: fetch the leader supplier and use it to decide whether to stop.
        // 3. worker which is the only slice, no leader: set up its own supplier, call that, and when it's done, relocate itself.
        // n.b.
        // - the supplier only says whether a node exists, therefore, whether slices should stop. the node itself is picked in
        // listenerWithRelocations when the hand-off request is sent.
        // - leader then relocates the entire reindex once workers have completed.
        // - approach relies on the entire reindex (including subtasks) existing on the same node.
        if (task.isLeader()) {
            task.getLeaderState().setHasNodeToRelocateToSupplier(new HasNodeToRelocateToSupplier(clusterService, relocationNodePicker));
        } else {
            task.getWorkerState().setHasNodeToRelocateToSupplier(getWorkerHasNodeToRelocateToSupplier(task));
        }
    }

    /// Thread-safe supplier of whether a node to relocate to exists, for the slice(s) of a reindex task.
    /// Once true, it stays true so all slices stop, so we never enter some strange state where one slice sees a cluster state with a node
    /// to relocate to, and another slice doesn't see any nodes to relocate to and continues.
    private static class HasNodeToRelocateToSupplier implements BooleanSupplier {

        private final ClusterService clusterService;
        private final ReindexRelocationNodePicker relocationNodePicker;
        private final AtomicBoolean hasNodeToRelocateTo;

        HasNodeToRelocateToSupplier(final ClusterService clusterService, final ReindexRelocationNodePicker relocationNodePicker) {
            this.clusterService = Objects.requireNonNull(clusterService);
            this.relocationNodePicker = Objects.requireNonNull(relocationNodePicker);
            this.hasNodeToRelocateTo = new AtomicBoolean(false);
        }

        @Override
        public boolean getAsBoolean() {
            if (hasNodeToRelocateTo.get()) {
                return true;
            }
            final ClusterState clusterState = clusterService.state(); // capture so isn't updated while we read both nodes and metadata
            if (relocationNodePicker.pickNode(clusterState.nodes(), clusterState.metadata().nodeShutdowns()).isPresent()) {
                hasNodeToRelocateTo.set(true);
                return true;
            }
            return hasNodeToRelocateTo.get(); // another thread may have set it while we were picking
        }
    }

    /**
     * Returns the parent {@link BulkByPaginatedSearchTask} leader if this task is a worker whose parent will handle relocation on its
     * behalf. A parent task ID can also refer to an external caller (e.g. enrich, system migration) -- those don't handle relocation.
     * N.b. relies on reindex subtasks existing on the same node as the parent.
     */
    private Optional<BulkByPaginatedSearchTask> getReindexParent(final BulkByPaginatedSearchTask task) {
        if (task.isWorker() == false || task.getParentTaskId().isSet() == false) {
            return Optional.empty();
        }
        final CancellableTask parent = taskManager.getCancellableTasks().get(task.getParentTaskId().getId());
        if (parent instanceof BulkByPaginatedSearchTask parentBbs && parentBbs.isLeader()) {
            return Optional.of(parentBbs);
        }
        return Optional.empty();
    }

    /**
     * Returns a supplier that indicates whether the PIT should not be closed on the <strong>response</strong> path.
     * True only for a sliced worker whose {@linkplain #getReindexParent(BulkByPaginatedSearchTask) reindex parent} closes the
     * shared PIT when all slices complete. Relocation handoff is indicated by non-empty
     * {@link BulkByPaginatedSearchResponse#getTaskResumeInfo()} on the response, not by
     * {@link BulkByPaginatedSearchTask#isRelocationRequested()}, so a task that requested relocation
     * but finishes in place without relocating must still close the PIT here.
     */
    private BooleanSupplier shouldNotClosePitOnResponse(BulkByPaginatedSearchTask task) {
        return () -> task != null && getReindexParent(task).isPresent();
    }

    private BooleanSupplier getWorkerHasNodeToRelocateToSupplier(final BulkByPaginatedSearchTask workerTask) {
        assert workerTask.isWorker() : "task should be a worker";
        return getReindexParent(workerTask).map(leader -> (BooleanSupplier) leader.getLeaderState()::hasNodeToRelocateTo)
            // we don't need a thread-safe supplier for non-sliced, but re-using leads to less code
            .orElseGet(() -> new HasNodeToRelocateToSupplier(clusterService, relocationNodePicker));
    }

    /**
     * Build the {@link RestClient} used for reindexing from remote clusters.
     * @param remoteInfo connection information for the remote cluster
     * @param sslConfig configuration for potential outgoing HTTPS connections
     * @param taskId the id of the current task. This is added to the thread name for easier tracking
     * @param threadCollector a list in which we collect all the threads created by the client
     */
    static RestClient buildRestClient(RemoteInfo remoteInfo, ReindexSslConfig sslConfig, long taskId, List<Thread> threadCollector) {
        Header[] clientHeaders = new Header[remoteInfo.getHeaders().size()];
        int i = 0;
        for (Map.Entry<String, String> header : remoteInfo.getHeaders().entrySet()) {
            clientHeaders[i++] = new BasicHeader(header.getKey(), header.getValue());
        }
        final RestClientBuilder builder = RestClient.builder(
            new HttpHost(remoteInfo.getHost(), remoteInfo.getPort(), remoteInfo.getScheme())
        ).setDefaultHeaders(clientHeaders).setRequestConfigCallback(c -> {
            c.setConnectTimeout(Math.toIntExact(remoteInfo.getConnectTimeout().millis()));
            c.setSocketTimeout(Math.toIntExact(remoteInfo.getSocketTimeout().millis()));
            return c;
        }).setHttpClientConfigCallback(c -> {
            // Enable basic auth if it is configured
            if (remoteInfo.getUsername() != null) {
                UsernamePasswordCredentials creds = new UsernamePasswordCredentials(
                    remoteInfo.getUsername(),
                    remoteInfo.getPassword().toString()
                );
                CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
                credentialsProvider.setCredentials(AuthScope.ANY, creds);
                c.setDefaultCredentialsProvider(credentialsProvider);
            }
            // Stick the task id in the thread name so we can track down tasks from stack traces
            AtomicInteger threads = new AtomicInteger();
            c.setThreadFactory(r -> {
                String name = "es-client-" + taskId + "-" + threads.getAndIncrement();
                Thread t = new Thread(r, name);
                threadCollector.add(t);
                return t;
            });
            // Limit ourselves to one reactor thread because for now the search process is single threaded.
            c.setDefaultIOReactorConfig(IOReactorConfig.custom().setIoThreadCount(1).build());
            c.setSSLStrategy(sslConfig.getStrategy());
            return c;
        });
        if (Strings.hasLength(remoteInfo.getPathPrefix()) && "/".equals(remoteInfo.getPathPrefix()) == false) {
            builder.setPathPrefix(remoteInfo.getPathPrefix());
        }
        return builder.build();
    }

    /**
     * Simple implementation of reindex using paginated search and bulk. There are tons
     * of optimizations that can be done on certain types of reindex requests
     * but this makes no attempt to do any of them so it can be as simple
     * possible.
     */
    static class AsyncIndexBySearchAction extends AbstractAsyncBulkByPaginatedSearchAction<ReindexRequest, TransportReindexAction> {
        /**
         * Transformer for the {@code _id} of the destination index used to
         * normalize {@code _id}s landing in the index.
         */
        private final Function<String, String> destinationIndexIdMapper;

        /**
         * Whether the destination index (or the template that would create it) is slice-enabled. When {@code true} and no destination
         * {@code slice} was provided, documents read in slice mode preserve the slice they were read from.
         */
        private final boolean destinationSliceEnabled;

        /**
         * List of threads created by this process. Usually actions don't create threads in Elasticsearch. Instead they use the builtin
         * {@link ThreadPool}s. But reindex-from-remote uses Elasticsearch's {@link RestClient} which doesn't use the
         * {@linkplain ThreadPool}s because it uses httpasyncclient. It'd be a ton of trouble to work around creating those threads. So
         * instead we let it create threads but we watch them carefully and assert that they are dead when the process is over.
         */
        private List<Thread> createdThreads = emptyList();

        AsyncIndexBySearchAction(
            BulkByPaginatedSearchTask task,
            Logger logger,
            ParentTaskAssigningClient searchClient,
            ParentTaskAssigningClient bulkClient,
            ThreadPool threadPool,
            ScriptService scriptService,
            ProjectState state,
            ReindexSslConfig sslConfig,
            ReindexRequest request,
            ActionListener<BulkByPaginatedSearchResponse> listener,
            @Nullable Version remoteVersion,
            TimeValue maxTaskShutdownGracePeriod,
            @Nullable BulkByPaginatedSearchSearchContextMetrics bulkByPaginatedSearchSearchContextMetrics,
            ReindexSettings reindexSettings,
            CircuitBreaker requestBreaker
        ) {
            super(
                task,
                /*
                 * We only need the source version if we're going to use it when write and we only do that when the destination request uses
                 * external versioning.
                 */
                request.getDestination().versionType() != VersionType.INTERNAL,
                false,
                true,
                logger,
                searchClient,
                bulkClient,
                threadPool,
                request,
                listener,
                scriptService,
                sslConfig,
                remoteVersion,
                bulkByPaginatedSearchSearchContextMetrics,
                BulkByPaginatedSearchSearchContextMetrics.TaskKind.REINDEX,
                request.getRemoteInfo() != null,
                maxTaskShutdownGracePeriod,
                reindexSettings,
                requestBreaker,
                "reindex_bulk_batch",
                "reindex_search_hits"
            );
            ProjectMetadata projectMetadata = state.metadata();
            String destination = request.getDestination().index();
            IndexAbstraction target = projectMetadata.getIndicesLookup().get(destination);
            IndexMetadata writeIndexMetadata = writeIndexMetadata(projectMetadata, target);
            // The first bulk request rolls a data stream that is marked for lazy rollover over before it writes, so the documents land
            // in a backing index that is created from the current template and not in the write index that exists now. The id has to
            // suit that new index, so the index mode comes from the template.
            boolean awaitingLazyRollover = target instanceof DataStream dataStream && dataStream.rolloverOnWrite();
            this.destinationIndexIdMapper = destinationIndexMode(
                projectMetadata,
                destination,
                awaitingLazyRollover ? null : writeIndexMetadata
            ).idTransformerForReindex();
            // The slice decision stays with the current write index even then, because bulk checks the slice of every document against
            // it before it rolls the data stream over. A request that fails that check is rejected without rolling over, so it would
            // fail the same way on every retry.
            this.destinationSliceEnabled = destinationSliceEnabled(projectMetadata, destination, writeIndexMetadata);
        }

        /**
         * The metadata of the index that writes to the destination currently go to, so that an alias or a data stream is judged by its
         * write index rather than by its own name. Returns {@code null} when there is no such index yet and it will be created from the
         * templates matching the destination, in which case the caller reads the template settings instead.
         */
        @Nullable
        private static IndexMetadata writeIndexMetadata(ProjectMetadata projectMetadata, @Nullable IndexAbstraction target) {
            if (target == null) {
                return null;
            }
            Index writeIndex = target.getWriteIndex();
            return writeIndex == null ? null : projectMetadata.index(writeIndex);
        }

        private static boolean destinationSliceEnabled(
            ProjectMetadata projectMetadata,
            String destination,
            @Nullable IndexMetadata metadata
        ) {
            if (metadata != null) {
                return IndexSettings.SLICE_ENABLED.get(metadata.getSettings());
            }
            String template = MetadataIndexTemplateService.findV2Template(projectMetadata, destination, false);
            if (template != null) {
                return IndexSettings.SLICE_ENABLED.get(MetadataIndexTemplateService.resolveSettings(projectMetadata, template));
            }
            var v1Templates = MetadataIndexTemplateService.findV1Templates(projectMetadata, destination, null);
            if (v1Templates.isEmpty()) {
                return false;
            }
            return IndexSettings.SLICE_ENABLED.get(MetadataIndexTemplateService.resolveSettings(v1Templates));
        }

        private static IndexMode destinationIndexMode(
            ProjectMetadata projectMetadata,
            String destination,
            @Nullable IndexMetadata metadata
        ) {
            if (metadata != null) {
                return IndexSettings.MODE.get(metadata.getSettings());
            }
            String template = MetadataIndexTemplateService.findV2Template(projectMetadata, destination, false);
            if (template == null) {
                return IndexMode.STANDARD;
            }
            Settings settings = MetadataIndexTemplateService.resolveSettings(projectMetadata, template);
            // We retrieve the setting without performing any validation because that the template has already been validated
            return IndexMode.fromIndexSettingsWithoutValidation(settings);
        }

        @Override
        protected PaginatedHitSource buildPaginatedSearchResultSource(BackoffPolicy backoffPolicy, SearchRequest searchRequest) {
            if (mainRequest.getRemoteInfo() != null) {
                RemoteInfo remoteInfo = mainRequest.getRemoteInfo();
                createdThreads = synchronizedList(new ArrayList<>());
                assert sslConfig != null : "Reindex ssl config must be set";
                RestClient restClient = buildRestClient(remoteInfo, sslConfig, task.getId(), createdThreads);
                if (searchRequest.source() != null && searchRequest.source().pointInTimeBuilder() != null) {
                    assert remoteVersion != null : "remoteVersion must be set when using remote PIT";
                    return new RemotePitPaginatedHitSource(
                        logger,
                        backoffPolicy,
                        threadPool,
                        worker::countSearchRetry,
                        this::onPaginatedSearchResponse,
                        this::finishHim,
                        restClient,
                        remoteInfo,
                        searchRequest,
                        remoteVersion,
                        searchContextKeepaliveDeadline,
                        getCircuitBreaker(),
                        reindexSettings.getMemoryAccountingThresholdInBytes()
                    );
                }
                return new RemoteScrollablePaginatedHitSource(
                    logger,
                    backoffPolicy,
                    threadPool,
                    worker::countSearchRetry,
                    this::onPaginatedSearchResponse,
                    this::finishHim,
                    restClient,
                    remoteInfo,
                    searchRequest,
                    remoteVersion,
                    searchContextKeepaliveDeadline,
                    getCircuitBreaker(),
                    reindexSettings.getMemoryAccountingThresholdInBytes()
                );
            }
            return super.buildPaginatedSearchResultSource(backoffPolicy, searchRequest);
        }

        @Override
        protected void finishHim(
            Exception failure,
            List<BulkItemResponse.Failure> indexingFailures,
            List<PaginatedSearchFailure> searchFailures,
            boolean timedOut
        ) {
            super.finishHim(failure, indexingFailures, searchFailures, timedOut);
            // A little extra paranoia so we log something if we leave any threads running
            for (Thread thread : createdThreads) {
                if (thread.isAlive()) {
                    assert false : "Failed to properly stop client thread [" + thread.getName() + "]";
                    logger.error("Failed to properly stop client thread [{}]", thread.getName());
                }
            }
        }

        @Override
        public BiFunction<RequestWrapper<?>, PaginatedHitSource.Hit, RequestWrapper<?>> buildScriptApplier() {
            Script script = mainRequest.getScript();
            if (script != null) {
                assert scriptService != null : "Script service must be set";
                return new ReindexScriptApplier(worker, scriptService, script, script.getParams(), threadPool::absoluteTimeInMillis);
            }
            return super.buildScriptApplier();
        }

        @Override
        protected RequestWrapper<IndexRequest> buildRequest(PaginatedHitSource.Hit doc) {
            IndexRequest index = new IndexRequest();

            // Copy the index from the request so we always write where it asked to write
            index.index(mainRequest.getDestination().index());

            /*
             * Internal versioning can just use what we copied from the destination request. Otherwise we assume we're using external
             * versioning and use the doc's version.
             */
            index.versionType(mainRequest.getDestination().versionType());
            if (index.versionType() == INTERNAL) {
                assert doc.getVersion() == -1 : "fetched version when we didn't have to";
                index.version(mainRequest.getDestination().version());
            } else {
                index.version(doc.getVersion());
            }

            // id and source always come from the found doc. Scripts can change them but they operate on the index request.
            index.id(destinationIndexIdMapper.apply(doc.getId()));

            // the source xcontent type and destination could be different
            final XContentType sourceXContentType = doc.getXContentType();
            final XContentType mainRequestXContentType = mainRequest.getDestination().getContentType();
            if (mainRequestXContentType != null && doc.getXContentType() != mainRequestXContentType) {
                // we need to convert
                try (
                    XContentParser parser = XContentHelper.createParserNotCompressed(
                        XContentParserConfiguration.EMPTY,
                        doc.getSource(),
                        sourceXContentType
                    );
                    XContentBuilder builder = XContentBuilder.builder(mainRequestXContentType.xContent())
                ) {
                    parser.nextToken();
                    builder.copyCurrentStructure(parser);
                    index.source(BytesReference.bytes(builder), builder.contentType());
                } catch (IOException e) {
                    throw new UncheckedIOException(
                        "failed to convert hit ["
                            + doc.getIndex()
                            + "]["
                            + doc.getId()
                            + "] from "
                            + sourceXContentType
                            + " to "
                            + mainRequestXContentType,
                        e
                    );
                } catch (XContentParseException e) {
                    throw new XContentParseException(
                        e.getLocation(),
                        "failed to convert hit ["
                            + doc.getIndex()
                            + "]["
                            + doc.getId()
                            + "] from "
                            + sourceXContentType
                            + " to "
                            + mainRequestXContentType,
                        e
                    );
                }
            } else {
                index.source(doc.getSource(), doc.getXContentType());
            }

            /*
             * The rest of the index request just has to be copied from the template. It may be changed later from scripts or the superclass
             * here on out operates on the index request rather than the template.
             */
            index.routing(mainRequest.getDestination().routing());
            index.setRoutingFromSlice(mainRequest.getDestination().isRoutingFromSlice());
            index.setPipeline(mainRequest.getDestination().getPipeline());
            if (mainRequest.getDestination().opType() == DocWriteRequest.OpType.CREATE) {
                index.opType(mainRequest.getDestination().opType());
            }

            return wrap(index);
        }

        /**
         * Override the simple copy behavior to allow more fine grained control.
         */
        @Override
        protected void copyRouting(RequestWrapper<?> request, PaginatedHitSource.Hit doc) {
            final IndexRequest dest = mainRequest.getDestination();
            final String routing = doc.getRouting();
            // A destination [_slice] routes every reindexed document to the given slice value.
            if (dest.isRoutingFromSlice()) {
                request.setRouting(dest.routing());
                request.setRoutingFromSlice(true);
                return;
            }
            // When the hit is a slice of a slice-enabled index and the user did not explicitly request a [routing] behavior, decide
            // based on the destination: a slice-enabled destination preserves each document's source slice; a non-slice-enabled
            // destination drops the slice value so it is not silently persisted as ordinary routing.
            if (doc.isRoutingFromSlice() && dest.routing() == null) {
                if (destinationSliceEnabled) {
                    request.setRouting(routing);
                    request.setRoutingFromSlice(true);
                } else {
                    // Dropping the slice value means documents that were kept distinct by their slice in the source (a slice-enabled
                    // index prevents id collisions across slices) may now collide on _id in the non-slice-enabled destination and
                    // overwrite each other. This is expected: reindexing several source slices into a single unsliced index cannot
                    // preserve that separation, and it differs from the [routing: discard] case below where collisions only happen
                    // when the colliding ids route to the same shard.
                    request.setRouting(null);
                    request.setRoutingFromSlice(false);
                }
                return;
            }
            // Otherwise fall back to the standard [routing] handling. Slice provenance never applies on this path.
            String routingSpec = dest.routing();
            if (routingSpec == null) {
                request.setRouting(routing);
                // Prevent saying "routing from slice" on empty routing on write, as this is invalid
                request.setRoutingFromSlice(false);
                return;
            }
            if (routingSpec.startsWith("=")) {
                request.setRouting(routingSpec.substring(1));
                request.setRoutingFromSlice(false);
                return;
            }
            switch (routingSpec) {
                case "keep" -> {
                    request.setRouting(routing);
                    request.setRoutingFromSlice(false);
                }
                case "discard" -> {
                    request.setRouting(null);
                    request.setRoutingFromSlice(false);
                }
                default -> throw new IllegalArgumentException("Unsupported routing command");
            }
        }

        static class ReindexScriptApplier extends ScriptApplier<ReindexMetadata> {
            private ReindexScript.Factory reindex;

            ReindexScriptApplier(
                WorkerBulkByPaginatedSearchTaskState taskWorker,
                ScriptService scriptService,
                Script script,
                Map<String, Object> params,
                LongSupplier nowInMillisSupplier
            ) {
                super(taskWorker, scriptService, script, params, nowInMillisSupplier);
            }

            @Override
            protected CtxMap<ReindexMetadata> execute(PaginatedHitSource.Hit doc, Map<String, Object> source, boolean routingFromSlice) {
                if (reindex == null) {
                    reindex = scriptService.compile(script, ReindexScript.CONTEXT);
                }
                CtxMap<ReindexMetadata> ctxMap = new CtxMap<>(
                    source,
                    new ReindexMetadata(
                        doc.getIndex(),
                        doc.getId(),
                        doc.getVersion(),
                        doc.getRouting(),
                        routingFromSlice,
                        INDEX,
                        nowInMillisSupplier.getAsLong()
                    )
                );
                ReindexScript instance = reindex.newInstance(params, ctxMap);
                instance._setCancellationCheck(buildCancellationCheck());
                instance.execute();
                return ctxMap;
            }

            @Override
            protected void updateRequest(RequestWrapper<?> request, ReindexMetadata metadata) {
                if (metadata.indexChanged()) {
                    request.setIndex(metadata.getIndex());
                }
                if (metadata.idChanged()) {
                    request.setId(metadata.getId());
                }
                if (metadata.versionChanged()) {
                    if (metadata.isVersionInternal()) {
                        request.setVersion(Versions.MATCH_ANY);
                        request.setVersionType(INTERNAL);
                    } else {
                        request.setVersion(metadata.getVersion());
                    }
                }
                /*
                 * Its important that routing comes after parent in case you want to
                 * change them both.
                 */
                // The prepared routing stays unless the script changes it, also on an _index change: a target that does not accept a
                // slice rejects it rather than the slice being silently dropped, and the script can clear it explicitly.
                if (metadata.routingChangedWithSlice()) {
                    request.setRouting(metadata.getRouting());
                    request.setRoutingFromSlice(metadata.isRoutingFromSlice());
                }
            }
        }
    }
}
