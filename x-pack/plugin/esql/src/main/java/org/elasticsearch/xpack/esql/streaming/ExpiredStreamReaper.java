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
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.concurrent.ThrottledIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.aggregations.bucket.composite.CompositeAggregation;
import org.elasticsearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.elasticsearch.search.aggregations.metrics.Min;
import org.elasticsearch.search.aggregations.metrics.MinAggregationBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.StoredFieldsContext;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.METADATA_SEQ;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;

/**
 * One run cleans up the stored streams of one project:
 * <ol>
 *     <li>It removes the expired streams, whatever their status: it searches their metadata, and {@link SystemIndexStreamDeleter#reap}
 *     removes each of them. One delete by query on the expiration, as for async results, would leave the pages, which have no
 *     expiration.</li>
 *     <li>It sweeps: {@link SystemIndexStreamDeleter#sweep} removes the pages of each stream that has no metadata. Nothing else finds
 *     them. They come from a query that goes on after its expired stream was removed, for example.</li>
 * </ol>
 * A stream that fails, or whose metadata cannot be read, is left for the next run. Runs of one reaper must not overlap.
 */
final class ExpiredStreamReaper implements StreamResultsMaintenanceService.Cleanup {

    private static final Logger logger = LogManager.getLogger(ExpiredStreamReaper.class);

    private static final String STREAMS_AGGREGATION = "streams";
    private static final String LOWEST_SEQ_AGGREGATION = "lowest_seq";

    /** The streams one search returns. */
    static final int SEARCH_PAGE_SIZE = 100;
    /** The most streams, or documents, one search of the sweep returns. */
    static final int SWEEP_PAGE_SIZE = 10_000;
    /** A search of the sweep that hits a circuit breaker is not made smaller than this. */
    static final int MIN_SWEEP_PAGE_SIZE = 100;
    /**
     * The most expired streams one run removes, or leaves after a try: one that was extended or has changed in between, or whose index was
     * not found. A stream whose removal fails does not count: every run finds it again, and such streams would hide the streams after
     * them. A run in which everything fails still has to end, so it also ends after as many failed removals. The sweep has a limit of its
     * own, of as many tries.
     */
    static final int MAX_STREAMS_PER_RUN = 10_000;

    private final String description;
    private final Client storeClient;
    private final SystemIndexStreamDeleter deleter;
    private final BooleanSupplier stopped;
    private final LongSupplier currentTimeMillis;
    private final IntSupplier maxBuckets;
    private final StreamMetrics metrics;
    private final int searchPageSize;
    private final int sweepPageSize;
    private final int maxStreamsPerRun;

    /**
     * @param description       names the project in the logs
     * @param storeClient       scoped to the project and the ESQL origin
     * @param stopped           whether to end the run before its next search or sweep
     * @param currentTimeMillis the wall clock, for expirations
     * @param maxBuckets        the current value of {@code search.max_buckets}
     */
    ExpiredStreamReaper(
        String description,
        Client storeClient,
        BooleanSupplier stopped,
        LongSupplier currentTimeMillis,
        IntSupplier maxBuckets,
        StreamMetrics metrics
    ) {
        this(
            description,
            storeClient,
            stopped,
            currentTimeMillis,
            maxBuckets,
            metrics,
            SEARCH_PAGE_SIZE,
            SWEEP_PAGE_SIZE,
            MAX_STREAMS_PER_RUN
        );
    }

    ExpiredStreamReaper(
        String description,
        Client storeClient,
        BooleanSupplier stopped,
        LongSupplier currentTimeMillis,
        IntSupplier maxBuckets,
        StreamMetrics metrics,
        int searchPageSize,
        int sweepPageSize,
        int maxStreamsPerRun
    ) {
        this.description = description;
        this.storeClient = Objects.requireNonNull(storeClient);
        this.deleter = new SystemIndexStreamDeleter(storeClient);
        this.stopped = Objects.requireNonNull(stopped);
        this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis);
        this.maxBuckets = Objects.requireNonNull(maxBuckets);
        this.metrics = Objects.requireNonNull(metrics);
        this.searchPageSize = searchPageSize;
        this.sweepPageSize = sweepPageSize;
        this.maxStreamsPerRun = maxStreamsPerRun;
    }

    /**
     * What one run did.
     *
     * @param found   the expired streams the run looked at, and every hit of its searches that it could not read. Not the streams a search
     *                returned after the run had reached a limit
     * @param deleted the expired streams it removed
     * @param skipped the expired streams it left after a try
     * @param failed  the streams it could not remove, sweep or read
     * @param swept   the streams without metadata whose pages it removed
     */
    record Result(int found, int deleted, int skipped, int failed, int swept) {

        /** A run that swept nothing. */
        Result(int found, int deleted, int skipped, int failed) {
            this(found, deleted, skipped, failed, 0);
        }
    }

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
        /** The streams without metadata that the sweep tried to remove. Limited by {@link #maxStreamsPerRun}. */
        final AtomicInteger sweepTries = new AtomicInteger();
        final AtomicInteger swept = new AtomicInteger();
        /** The failed removals and sweeps, and the metadata that could not be read. */
        final AtomicInteger failed = new AtomicInteger();
        final AtomicReference<Exception> firstFailure = new AtomicReference<>();

        /** Whether the run has removed or left as many streams as it may, or has failed to remove as many. */
        boolean atLimit() {
            return handled.get() >= maxStreamsPerRun || failedTries.get() >= maxStreamsPerRun;
        }

        void failed(Exception e) {
            failed.incrementAndGet();
            firstFailure.compareAndSet(null, e);
        }

        Result result() {
            return new Result(found.get(), deleted.get(), skipped.get(), failed.get(), swept.get());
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
            .<Void>andThen((l, ignored) -> sweep(run, null, sweepPageSize, l))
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
        Result result = run.result();
        metrics.recordReaped(result.deleted(), result.failed(), result.swept());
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
            Object[] last = hits.length == 0 ? null : hits[hits.length - 1].getSortValues();
            boolean more = allExpired && hits.length > 0 && hits.length == size;
            boolean timedOut = response.isTimedOut();
            reapEach(run, streams.iterator(), l.delegateFailureAndWrap((next, ignored) -> {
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
    private void reapEach(Run run, Iterator<StreamMetadata> streams, ActionListener<Void> listener) {
        // the listener does not start the next stream: requests can fail on this thread, and many failures would fill the stack
        ThrottledIterator.run(streams, (ref, stream) -> {
            if (run.atLimit()) {
                ref.close();
                return;
            }
            String streamId = stream.streamId();
            run.found.incrementAndGet();
            ActionListener<Boolean> done = ActionListener.wrap(reaped -> {
                run.handled.incrementAndGet();
                (reaped ? run.deleted : run.skipped).incrementAndGet();
            }, e -> {
                logger.debug(() -> Strings.format("failed to remove the expired stream [%s]", streamId), e);
                run.failedTries.incrementAndGet();
                run.failed(e);
            });
            ActionListener.run(ActionListener.releaseAfter(done, ref), l -> deleter.reap(streamId, run.nowMillis, l));
        }, 1, () -> listener.onResponse(null));
    }

    /**
     * Removes the pages of streams that have no metadata. Each call looks at the next streams, in the order of their ids, and then calls
     * itself for the ones after them.
     * <p>
     * The metadata has {@code seq} -1, and pages start at 0. So a stream has no metadata if its lowest {@code seq} is 0 or more.
     * <p>
     * A stream that is still being written is safe: its metadata is stored before its first page, so a search that sees a page also sees
     * the metadata.
     */
    private void sweep(Run run, @Nullable String after, int pageSize, ActionListener<Void> listener) {
        if (run.sweepTries.get() >= maxStreamsPerRun || stopped.getAsBoolean()) {
            listener.onResponse(null);
            return;
        }
        int buckets = maxBuckets.getAsInt();
        // an aggregation that asks for more buckets than the limit fails, and with a limit of 0 every one does
        boolean aggregate = buckets > 0;
        int size = aggregate ? Math.min(buckets, pageSize) : pageSize;
        ActionListener<SweepPage> pageListener = listener.delegateFailureAndWrap(
            (l, page) -> sweepEach(run, page.withoutMetadata().iterator(), l.delegateFailureAndWrap((next, ignored) -> {
                if (page.last() != null) {
                    sweep(run, page.last(), pageSize, next);
                } else {
                    next.onResponse(null);
                }
            }))
        );
        // without partial results: a shard that hits a circuit breaker would only be missing from the response
        SearchRequest request = new SearchRequest(INDEX).source(aggregate ? lowestSeqs(after, size) : inOrder(after, size))
            .allowPartialSearchResults(false)
            .requestCache(false);
        storeClient.search(
            request,
            pageListener.<SearchResponse>map(response -> aggregate ? fromLowestSeqs(response, size) : fromOrder(response, size))
                .delegateResponse((l, e) -> {
                    if (size > MIN_SWEEP_PAGE_SIZE && ExceptionsHelper.unwrap(e, CircuitBreakingException.class) != null) {
                        int smaller = Math.max(size / 10, MIN_SWEEP_PAGE_SIZE);
                        logger.debug(() -> Strings.format("sweep [%s] instead of [%s] streams at a time", smaller, size), e);
                        sweep(run, after, smaller, listener);
                    } else {
                        l.onFailure(e);
                    }
                })
        );
    }

    /**
     * What one search of the sweep found.
     *
     * @param withoutMetadata the streams to sweep
     * @param last            the last stream it looked at, or null if there are no more
     */
    private record SweepPage(List<String> withoutMetadata, @Nullable String last) {}

    /**
     * The search that the sweep normally uses: an aggregation with one bucket for each of the next {@code size} streams, in the order of
     * their ids. A bucket has the lowest {@code seq} of its stream, which is -1 if the stream has metadata. The memory this takes depends
     * on {@code size}, not on how many streams or pages there are.
     */
    private static SearchSourceBuilder lowestSeqs(@Nullable String after, int size) {
        CompositeAggregationBuilder streams = new CompositeAggregationBuilder(
            STREAMS_AGGREGATION,
            List.of(new TermsValuesSourceBuilder(STREAM_ID_FIELD).field(STREAM_ID_FIELD))
        ).size(size).subAggregation(new MinAggregationBuilder(LOWEST_SEQ_AGGREGATION).field(PAGE_SEQ_FIELD));
        if (after != null) {
            streams.aggregateAfter(Map.of(STREAM_ID_FIELD, after));
        }
        return new SearchSourceBuilder().size(0).trackTotalHits(false).aggregation(streams);
    }

    private static SweepPage fromLowestSeqs(SearchResponse response, int size) {
        CompositeAggregation streams = response.getAggregations().get(STREAMS_AGGREGATION);
        List<String> withoutMetadata = new ArrayList<>();
        String last = null;
        for (CompositeAggregation.Bucket stream : streams.getBuckets()) {
            last = (String) stream.getKey().get(STREAM_ID_FIELD);
            Min lowestSeq = stream.getAggregations().get(LOWEST_SEQ_AGGREGATION);
            if (lowestSeq.value() > METADATA_SEQ) {
                withoutMetadata.add(last);
            }
        }
        return new SweepPage(withoutMetadata, streams.getBuckets().size() == size ? last : null);
    }

    /**
     * The search that the sweep uses if {@code search.max_buckets} is 0, when no aggregation with buckets works. It returns the next
     * {@code size} documents, without their content, sorted by stream id and then by {@code seq}. So the first document of a stream is its
     * metadata, or a page if it has none. Slower than {@link #lowestSeqs} if streams have many pages, because it returns each page.
     */
    private static SearchSourceBuilder inOrder(@Nullable String after, int size) {
        SearchSourceBuilder source = new SearchSourceBuilder().size(size)
            .storedField(StoredFieldsContext._NONE_)
            .fetchSource(false)
            .sort(STREAM_ID_FIELD, SortOrder.ASC)
            .sort(PAGE_SEQ_FIELD, SortOrder.ASC)
            .trackTotalHits(false);
        if (after != null) {
            // the first document of that stream was enough, so skip the rest of it
            source.searchAfter(new Object[] { after, Integer.MAX_VALUE });
        }
        return source;
    }

    private static SweepPage fromOrder(SearchResponse response, int size) {
        SearchHit[] hits = response.getHits().getHits();
        List<String> withoutMetadata = new ArrayList<>();
        String last = null;
        for (SearchHit hit : hits) {
            String streamId = (String) hit.getSortValues()[0];
            if (streamId.equals(last)) {
                continue;
            }
            last = streamId;
            if (((Number) hit.getSortValues()[1]).longValue() > METADATA_SEQ) {
                withoutMetadata.add(streamId);
            }
        }
        return new SweepPage(withoutMetadata, hits.length == size ? last : null);
    }

    /** Sweeps the streams one after the other, in the same way as {@link #reapEach}. */
    private void sweepEach(Run run, Iterator<String> streamIds, ActionListener<Void> listener) {
        ThrottledIterator.run(streamIds, (ref, streamId) -> {
            if (run.sweepTries.get() >= maxStreamsPerRun || stopped.getAsBoolean()) {
                ref.close();
                return;
            }
            run.sweepTries.incrementAndGet();
            ActionListener<Boolean> done = ActionListener.wrap(swept -> {
                if (swept) {
                    run.swept.incrementAndGet();
                }
            }, e -> {
                logger.debug(() -> Strings.format("failed to remove the pages of stream [%s], which has no metadata", streamId), e);
                run.failed(e);
            });
            ActionListener.run(ActionListener.releaseAfter(done, ref), l -> deleter.sweep(streamId, l));
        }, 1, () -> listener.onResponse(null));
    }
}
