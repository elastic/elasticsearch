/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.node.tasks.list.ListTasksRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.util.ArrayList;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;

/**
 * One run removes the expired streams of one project: it searches their metadata, and {@link SystemIndexStreamDeleter#reap} removes each of
 * them. One delete by query on the expiration, as for async results, would leave the pages, which have no expiration.
 * <p>
 * A {@link StreamMetadata.Status#RUNNING} stream may still have a writer, and pages stored after its removal would stay forever. So it is
 * skipped until its task has been gone for {@link #TASK_GONE_WAIT}: its node has left the cluster, or runs no stream query with that number
 * any more, as after a restart or a failure of the writer. The query of a stream is never cancelled, also if it outlives the expiration.
 * <p>
 * A stream that fails, or whose metadata cannot be read, is left for the next run. Runs of one reaper must not overlap.
 */
final class ExpiredStreamReaper implements StreamResultsMaintenanceService.Cleanup {

    private static final Logger logger = LogManager.getLogger(ExpiredStreamReaper.class);

    /** The streams one search returns. */
    static final int SEARCH_PAGE_SIZE = 100;
    /**
     * The most streams one run removes, or leaves after a try: one that was extended or has changed in between, or whose index was not
     * found. These count because the try has read their metadata. A {@link StreamMetadata.Status#RUNNING} stream, which is skipped
     * without a try, does not count: every run finds it again, and such streams would hide the streams after them. For the same reason
     * a stream whose removal fails does not count. A run in which everything fails still has to end, so it also ends after as many
     * failed removals.
     */
    static final int MAX_STREAMS_PER_RUN = 10_000;
    /**
     * How long the task of a running stream must be gone. A writer goes on for a while after its task has ended, and so does a node that
     * lost the master.
     */
    static final TimeValue TASK_GONE_WAIT = TimeValue.timeValueMinutes(10);
    /** How long a node may take to list its stream queries. Without an answer the running streams of the node are left. */
    static final TimeValue LIST_TASKS_TIMEOUT = TimeValue.timeValueSeconds(30);

    private final String description;
    private final Client storeClient;
    private final SystemIndexStreamDeleter deleter;
    private final Predicate<String> nodeInCluster;
    private final BooleanSupplier stopped;
    private final LongSupplier currentTimeMillis;
    private final LongSupplier relativeTimeMillis;
    private final StreamMetrics metrics;
    private final int searchPageSize;
    private final int maxStreamsPerRun;

    /** The running streams whose task is gone, and the relative time a run first found it so. */
    private volatile Map<String, Long> taskGoneSince = Map.of();

    /**
     * @param description        names the project in the logs
     * @param storeClient        scoped to the project and the ESQL origin
     * @param nodeInCluster      whether the node with this id is in the cluster
     * @param stopped            whether to end the run before its next search
     * @param currentTimeMillis  the wall clock, for expirations
     * @param relativeTimeMillis a monotonic clock, for {@link #TASK_GONE_WAIT}
     */
    ExpiredStreamReaper(
        String description,
        Client storeClient,
        Predicate<String> nodeInCluster,
        BooleanSupplier stopped,
        LongSupplier currentTimeMillis,
        LongSupplier relativeTimeMillis,
        StreamMetrics metrics
    ) {
        this(
            description,
            storeClient,
            nodeInCluster,
            stopped,
            currentTimeMillis,
            relativeTimeMillis,
            metrics,
            SEARCH_PAGE_SIZE,
            MAX_STREAMS_PER_RUN
        );
    }

    ExpiredStreamReaper(
        String description,
        Client storeClient,
        Predicate<String> nodeInCluster,
        BooleanSupplier stopped,
        LongSupplier currentTimeMillis,
        LongSupplier relativeTimeMillis,
        StreamMetrics metrics,
        int searchPageSize,
        int maxStreamsPerRun
    ) {
        this.description = description;
        this.storeClient = Objects.requireNonNull(storeClient);
        this.deleter = new SystemIndexStreamDeleter(storeClient);
        this.nodeInCluster = Objects.requireNonNull(nodeInCluster);
        this.stopped = Objects.requireNonNull(stopped);
        this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis);
        this.relativeTimeMillis = Objects.requireNonNull(relativeTimeMillis);
        this.metrics = Objects.requireNonNull(metrics);
        this.searchPageSize = searchPageSize;
        this.maxStreamsPerRun = maxStreamsPerRun;
    }

    /**
     * What one run did. {@code found} counts the streams the run looked at, and every hit of its searches that it could not read. It
     * leaves out the streams a search returned after the run had reached a limit.
     */
    record Result(int found, int deleted, int skipped, int failed) {}

    /** The state of one run. */
    private final class Run {
        final long nowMillis = currentTimeMillis.getAsLong();
        final AtomicInteger found = new AtomicInteger();
        /** The streams that were removed, or left after a try. Limited by {@link #maxStreamsPerRun}. */
        final AtomicInteger handled = new AtomicInteger();
        /** The streams whose removal failed. Limited by {@link #maxStreamsPerRun} as well, on their own. */
        final AtomicInteger failedTries = new AtomicInteger();
        final AtomicInteger deleted = new AtomicInteger();
        final AtomicInteger skipped = new AtomicInteger();
        /** The failed removals, and the metadata that could not be read. */
        final AtomicInteger failed = new AtomicInteger();
        final AtomicReference<Exception> firstFailure = new AtomicReference<>();
        /** Starts with what earlier runs remembered, so that a run that ends early forgets nothing. */
        final Map<String, Long> taskGone = new ConcurrentHashMap<>(taskGoneSince);
        /** The nodes that were asked for their stream queries. Each is asked once. */
        final Set<String> askedNodes = ConcurrentHashMap.newKeySet();
        /** The numbers of the stream queries that run on each of these nodes. A node that did not answer is missing. */
        final Map<String, Set<Long>> streamTasks = new ConcurrentHashMap<>();
        /** The remembered streams that no search has returned. They are forgotten if the run saw every stream. */
        final Set<String> notFound = ConcurrentHashMap.newKeySet();
        /** A shard did not answer a search, so a stream that was not found may still be there. */
        volatile boolean searchIncomplete;
        /** The run saw every expired stream. */
        volatile boolean searchedToTheEnd;
        /** A refresh before a search for pages missed a shard copy. The run then skips the other streams that need one. */
        volatile boolean refreshIncomplete;

        Run() {
            notFound.addAll(taskGone.keySet());
        }

        /** Whether the run has removed or left as many streams as it may, or has failed to remove as many. */
        boolean atLimit() {
            return handled.get() >= maxStreamsPerRun || failedTries.get() >= maxStreamsPerRun;
        }

        void failed(Exception e) {
            failed.incrementAndGet();
            firstFailure.compareAndSet(null, e);
        }

        Result result() {
            return new Result(found.get(), deleted.get(), skipped.get(), failed.get());
        }
    }

    /** Never fails: a failed run is logged, and the next run starts over. */
    @Override
    public void run(ActionListener<Void> listener) {
        runOnce(listener.delegateResponse((l, e) -> l.onResponse(null)).map(result -> null));
    }

    /** As {@link #run}, but returns what the run did, or its failure. */
    void runOnce(ActionListener<Result> listener) {
        Run run = new Run();
        SubscribableListener.<BroadcastResponse>newForked(l -> storeClient.admin().indices().refresh(new RefreshRequest(INDEX), l))
            .<Void>andThen((l, refreshed) -> {
                // the search can be behind if a shard was not refreshed: the deleter reads the metadata again before it deletes anything
                searchAndReap(run, null, l);
            })
            .addListener(ActionListener.wrap(ignored -> {
                finish(run, null);
                listener.onResponse(run.result());
            }, e -> {
                if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                    // no stream was stored yet
                    finish(run, null);
                    listener.onResponse(run.result());
                } else {
                    finish(run, e);
                    listener.onFailure(e);
                }
            }));
    }

    private void finish(Run run, @Nullable Exception runFailure) {
        if (run.searchedToTheEnd && run.searchIncomplete == false) {
            run.taskGone.keySet().removeAll(run.notFound);
        }
        taskGoneSince = Map.copyOf(run.taskGone);
        Result result = run.result();
        metrics.recordReaped(result.deleted(), result.failed());
        TimeValue took = TimeValue.timeValueMillis(Math.max(0, currentTimeMillis.getAsLong() - run.nowMillis));
        if (runFailure != null) {
            Exception firstFailure = run.firstFailure.get();
            if (firstFailure != null && firstFailure != runFailure) {
                runFailure.addSuppressed(firstFailure);
            }
            logger.warn(
                () -> Strings.format("failed to remove the expired streams of %s, after %s in [%s]", description, result, took),
                runFailure
            );
        } else if (result.failed() > 0) {
            logger.warn(
                () -> Strings.format(
                    "failed to remove [%s] expired streams of %s, the first failure follows",
                    result.failed(),
                    description
                ),
                run.firstFailure.get()
            );
        }
        logger.debug("expired streams of {}: {}, took [{}]", description, result, took);
    }

    /** Searches the expired streams after {@code searchAfter}, reaps them, and repeats. */
    private void searchAndReap(Run run, @Nullable Object[] searchAfter, ActionListener<Void> listener) {
        int size = searchPageSize;
        if (run.atLimit() || stopped.getAsBoolean()) {
            listener.onResponse(null);
            return;
        }
        // Pages have no expiration, so only metadata matches, and the streams that expired first come first. This is not a range query:
        // the field has doc values only, and a range on it fails when search.allow_expensive_queries is false
        SearchSourceBuilder source = new SearchSourceBuilder().query(QueryBuilders.existsQuery(STREAM_EXPIRATION_TIME_FIELD))
            .size(size)
            .sort(STREAM_EXPIRATION_TIME_FIELD, SortOrder.ASC)
            .sort(STREAM_ID_FIELD, SortOrder.ASC)
            .trackTotalHits(false);
        if (searchAfter != null) {
            source.searchAfter(searchAfter);
        }
        storeClient.search(new SearchRequest(INDEX).source(source), listener.delegateFailureAndWrap((l, response) -> {
            // the streams of a shard that did not answer are missing from the hits
            if (response.getSuccessfulShards() < response.getTotalShards() || response.isTimedOut()) {
                run.searchIncomplete = true;
            }
            SearchHit[] hits = response.getHits().getHits();
            // the hits are released when this returns
            List<StreamMetadata> streams = new ArrayList<>(hits.length);
            boolean allExpired = true;
            for (SearchHit hit : hits) {
                if (((Number) hit.getSortValues()[0]).longValue() >= run.nowMillis) {
                    // this stream and those after it have not expired: a read at its expiration time still finds a stream
                    allExpired = false;
                    break;
                }
                // the id of the metadata document is the stream id
                run.notFound.remove(hit.getId());
                try {
                    StreamMetadata stream = StreamMetadataDocument.fromSource(hit.getSourceAsMap());
                    if (stream == null || hit.getId().equals(stream.streamId()) == false) {
                        throw new IllegalStateException("document [" + hit.getId() + "] has an expiration but is not a stream");
                    }
                    streams.add(stream);
                } catch (Exception e) {
                    run.found.incrementAndGet();
                    run.failed(e);
                }
            }
            if (allExpired == false || hits.length < size) {
                run.searchedToTheEnd = true;
            }
            Object[] last = hits.length == 0 ? null : hits[hits.length - 1].getSortValues();
            boolean more = allExpired && hits.length > 0 && hits.length == size;
            boolean timedOut = response.isTimedOut();
            reapNext(run, streams.listIterator(), l.delegateFailureAndWrap((next, ignored) -> {
                if (timedOut) {
                    // it answered with the hits it had by then, or with none, so there may be more. Those it had are reaped above
                    next.onFailure(new ElasticsearchTimeoutException("the search for the expired streams timed out"));
                } else if (more) {
                    searchAndReap(run, last, next);
                } else {
                    next.onResponse(null);
                }
            }));
        }));
    }

    /** Reaps the streams one after the other. One that fails does not stop the others. */
    private void reapNext(Run run, ListIterator<StreamMetadata> streams, ActionListener<Void> listener) {
        while (streams.hasNext() && run.atLimit() == false) {
            StreamMetadata stream = streams.next();
            run.found.incrementAndGet();
            boolean hasFinalStatus = stream.completionInfo() != null;
            boolean writerHasEnded;
            try {
                if (hasFinalStatus == false && shouldAskNode(run, stream)) {
                    // comes back to this stream with the answer
                    run.found.decrementAndGet();
                    streams.previous();
                    listStreamTasks(run, stream.taskId().getNodeId(), () -> reapNext(run, streams, listener));
                    return;
                }
                if (hasFinalStatus) {
                    run.taskGone.remove(stream.streamId());
                }
                writerHasEnded = hasFinalStatus || writerIsDead(run, stream);
            } catch (Exception e) {
                // thrown from here, it would be lost in the listener of the stream before, and the run would never end
                run.failed(e);
                continue;
            }
            if (writerHasEnded) {
                SubscribableListener.<Boolean>newForked(l -> {
                    if (hasFinalStatus) {
                        l.onResponse(true);
                    } else {
                        refreshBeforePageSearch(run, l);
                    }
                }).<Boolean>andThen((l, mayReap) -> {
                    if (mayReap) {
                        // the try: once it has answered, the stream counts towards the limit of the run. Only a stream that the search
                        // returned as running has had the wait for its task and the refresh that a search for its pages needs
                        deleter.reap(stream.streamId(), run.nowMillis, hasFinalStatus == false, l.map(reaped -> {
                            run.handled.incrementAndGet();
                            return reaped;
                        }));
                    } else {
                        l.onResponse(false);
                    }
                }).addListener(new ActionListener<>() {
                    @Override
                    public void onResponse(Boolean reaped) {
                        if (reaped) {
                            run.taskGone.remove(stream.streamId());
                            run.deleted.incrementAndGet();
                        } else {
                            run.skipped.incrementAndGet();
                        }
                        reapNext(run, streams, listener);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        logger.debug(() -> Strings.format("failed to remove the expired stream [%s]", stream.streamId()), e);
                        run.failedTries.incrementAndGet();
                        run.failed(e);
                        reapNext(run, streams, listener);
                    }
                });
                return;
            }
            run.skipped.incrementAndGet();
        }
        listener.onResponse(null);
    }

    /** Whether the node of a running stream is in the cluster and this run has not asked it yet. */
    private boolean shouldAskNode(Run run, StreamMetadata stream) {
        String nodeId = stream.taskId().getNodeId();
        return nodeInCluster.test(nodeId) && run.askedNodes.add(nodeId);
    }

    /**
     * Asks a node for the stream queries it runs, and then goes on with {@code next}, also if the node does not answer. It is asked for all
     * of them and not for one task: that a single task is missing is reported as a failure of the node, as if it could not be reached.
     */
    private void listStreamTasks(Run run, String nodeId, Runnable next) {
        ListTasksRequest request = new ListTasksRequest().setNodes(nodeId)
            .setActions(EsqlStreamQueryAction.NAME)
            .setTimeout(LIST_TASKS_TIMEOUT);
        ActionListener.run(ActionListener.runAfter(ActionListener.<ListTasksResponse>wrap(response -> {
            if (response.getNodeFailures().isEmpty() && response.getTaskFailures().isEmpty()) {
                run.streamTasks.put(
                    nodeId,
                    response.getTasks().stream().map(task -> task.taskId().getId()).collect(Collectors.toUnmodifiableSet())
                );
            } else {
                logger.debug("node [{}] did not list its stream queries: {}", nodeId, response.getNodeFailures());
            }
        }, e -> logger.debug(() -> Strings.format("failed to list the stream queries of node [%s]", nodeId), e)), next), l -> {
            storeClient.admin().cluster().listTasks(request, l);
        });
    }

    /**
     * Whether an earlier run, at least {@link #TASK_GONE_WAIT} ago, already found the task of this running stream gone, and it still is.
     * Remembers a stream whose task is gone, and forgets it when the task runs. A stream whose node did not answer is left as it is.
     * <p>
     * The number of a task may belong to the query of another stream after the node has restarted. That only delays the removal until that
     * query has ended.
     */
    private boolean writerIsDead(Run run, StreamMetadata stream) {
        String nodeId = stream.taskId().getNodeId();
        if (nodeInCluster.test(nodeId)) {
            Set<Long> running = run.streamTasks.get(nodeId);
            if (running == null) {
                return false;
            }
            if (running.contains(stream.taskId().getId())) {
                run.taskGone.remove(stream.streamId());
                return false;
            }
        }
        long now = relativeTimeMillis.getAsLong();
        Long since = run.taskGone.putIfAbsent(stream.streamId(), now);
        // after a refresh that missed a shard copy, another one would most likely miss it too
        return since != null && now - since >= TASK_GONE_WAIT.millis() && run.refreshIncomplete == false;
    }

    /**
     * Refreshes the index again, so that the search finds every page: the stream may have been written since the run began.
     * The listener gets {@code false} if a shard copy was missed, as pages the search misses would stay forever.
     */
    private void refreshBeforePageSearch(Run run, ActionListener<Boolean> listener) {
        ActionListener.run(ActionListener.<BroadcastResponse>wrap(refreshed -> {
            // an unavailable shard is not counted as failed, it is only missing from the successful ones
            boolean complete = refreshed.getFailedShards() == 0 && refreshed.getSuccessfulShards() == refreshed.getTotalShards();
            if (complete == false) {
                logger.debug("a refresh before a search for pages missed a shard copy: [{}]", refreshed);
                run.refreshIncomplete = true;
            }
            listener.onResponse(complete);
        }, e -> {
            logger.debug("failed to refresh before a search for pages", e);
            run.refreshIncomplete = true;
            listener.onResponse(false);
        }), l -> storeClient.admin().indices().refresh(new RefreshRequest(INDEX), l));
    }
}
