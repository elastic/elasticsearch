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
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.util.concurrent.ThrottledIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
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
import org.elasticsearch.search.sort.SortOrder;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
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
 * TODO: run it periodically.
 * <p>
 * A stream that fails, or whose metadata cannot be read, is left for the next run. Runs of one reaper must not overlap.
 */
final class ExpiredStreamReaper {

    private static final Logger logger = LogManager.getLogger(ExpiredStreamReaper.class);

    private static final String STREAMS_AGGREGATION = "streams";
    private static final String LOWEST_SEQ_AGGREGATION = "lowest_seq";

    /** The streams one search returns. */
    static final int SEARCH_PAGE_SIZE = 100;
    /** The most streams one search of the sweep looks at. */
    static final int SWEEP_PAGE_SIZE = 1000;

    private final Client storeClient;
    private final SystemIndexStreamDeleter deleter;
    private final LongSupplier currentTimeMillis;
    private final IntSupplier maxBuckets;
    private final int searchPageSize;
    private final int sweepPageSize;

    /**
     * @param storeClient       scoped to the project and the ESQL origin
     * @param currentTimeMillis the wall clock, for expirations
     * @param maxBuckets        the current value of {@code search.max_buckets}
     */
    ExpiredStreamReaper(Client storeClient, LongSupplier currentTimeMillis, IntSupplier maxBuckets) {
        this(storeClient, currentTimeMillis, maxBuckets, SEARCH_PAGE_SIZE, SWEEP_PAGE_SIZE);
    }

    ExpiredStreamReaper(Client storeClient, LongSupplier currentTimeMillis, IntSupplier maxBuckets, int searchPageSize, int sweepPageSize) {
        this.storeClient = Objects.requireNonNull(storeClient);
        this.deleter = new SystemIndexStreamDeleter(storeClient);
        this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis);
        this.maxBuckets = Objects.requireNonNull(maxBuckets);
        this.searchPageSize = searchPageSize;
        this.sweepPageSize = sweepPageSize;
    }

    /**
     * What one run did.
     *
     * @param found   the expired streams, also those it could not read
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
        final AtomicInteger deleted = new AtomicInteger();
        final AtomicInteger skipped = new AtomicInteger();
        final AtomicInteger swept = new AtomicInteger();
        /** The failed removals and sweeps, and the metadata that could not be read. */
        final AtomicInteger failed = new AtomicInteger();

        Result result() {
            return new Result(found.get(), deleted.get(), skipped.get(), failed.get(), swept.get());
        }
    }

    /** Returns what the run did, or its failure. */
    void runOnce(ActionListener<Result> listener) {
        Run run = new Run();
        SubscribableListener.<BroadcastResponse>newForked(l -> storeClient.admin().indices().refresh(new RefreshRequest(INDEX), l))
            .<Void>andThen((l, refreshed) -> {
                // the search can be behind if a shard was not refreshed: the deleter reads the metadata again before it deletes anything
                searchAndReap(run, null, l);
            })
            .<Void>andThen((l, ignored) -> sweep(run, null, l))
            .addListener(ActionListener.wrap(ignored -> listener.onResponse(run.result()), e -> {
                if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                    // no stream was stored yet
                    listener.onResponse(run.result());
                } else {
                    listener.onFailure(e);
                }
            }));
    }

    /** Searches the expired streams after {@code searchAfter}, reaps them, and repeats. */
    private void searchAndReap(Run run, @Nullable Object[] searchAfter, ActionListener<Void> listener) {
        int size = searchPageSize;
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
                    if (stream == null) {
                        throw new IllegalStateException("document [" + hit.getId() + "] has an expiration but is not a stream");
                    }
                    streams.add(stream);
                } catch (Exception e) {
                    logger.debug(() -> Strings.format("failed to read the expired stream [%s]", hit.getId()), e);
                    run.found.incrementAndGet();
                    run.failed.incrementAndGet();
                }
            }
            if (hits.length == 0) {
                l.onResponse(null);
                return;
            }
            Object[] last = hits[hits.length - 1].getSortValues();
            boolean more = allExpired && hits.length == size;
            reapEach(run, streams.iterator(), l.delegateFailureAndWrap((next, ignored) -> {
                if (more) {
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
            String streamId = stream.streamId();
            run.found.incrementAndGet();
            ActionListener<Boolean> done = ActionListener.wrap(reaped -> (reaped ? run.deleted : run.skipped).incrementAndGet(), e -> {
                logger.debug(() -> Strings.format("failed to remove the expired stream [%s]", streamId), e);
                run.failed.incrementAndGet();
            });
            ActionListener.run(ActionListener.releaseAfter(done, ref), l -> deleter.reap(streamId, run.nowMillis, l));
        }, 1, () -> listener.onResponse(null));
    }

    /**
     * Looks for streams without metadata among the streams after {@code after}, sweeps them, and repeats. The page number of the metadata
     * is below that of every page, so a stream whose lowest number is that of a page has none. That is never a stream whose first pages are
     * being stored: a shard stores the metadata before them, so whoever sees a page sees the metadata too.
     */
    private void sweep(Run run, @Nullable Map<String, Object> after, ActionListener<Void> listener) {
        // a search that asks for more buckets than the limit fails. With a limit of 0 this one fails too, and its error names the setting
        int size = Math.clamp(maxBuckets.getAsInt(), 1, sweepPageSize);
        CompositeAggregationBuilder streams = new CompositeAggregationBuilder(
            STREAMS_AGGREGATION,
            List.of(new TermsValuesSourceBuilder(STREAM_ID_FIELD).field(STREAM_ID_FIELD))
        ).size(size).subAggregation(new MinAggregationBuilder(LOWEST_SEQ_AGGREGATION).field(PAGE_SEQ_FIELD));
        if (after != null) {
            streams.aggregateAfter(after);
        }
        SearchRequest request = new SearchRequest(INDEX).source(
            new SearchSourceBuilder().size(0).trackTotalHits(false).aggregation(streams)
        ).requestCache(false);
        storeClient.search(request, listener.delegateFailureAndWrap((l, response) -> {
            if (response.isTimedOut()) {
                // it may have seen a page of a stream and not its metadata yet
                throw new ElasticsearchTimeoutException("the search for pages without metadata timed out");
            }
            CompositeAggregation result = response.getAggregations().get(STREAMS_AGGREGATION);
            List<String> withoutMetadata = new ArrayList<>();
            for (CompositeAggregation.Bucket stream : result.getBuckets()) {
                Min lowestSeq = stream.getAggregations().get(LOWEST_SEQ_AGGREGATION);
                if (lowestSeq.value() > METADATA_SEQ) {
                    withoutMetadata.add((String) stream.getKey().get(STREAM_ID_FIELD));
                }
            }
            Map<String, Object> last = result.afterKey();
            boolean more = result.getBuckets().size() == size;
            sweepEach(run, withoutMetadata.iterator(), l.delegateFailureAndWrap((next, ignored) -> {
                if (more) {
                    sweep(run, last, next);
                } else {
                    next.onResponse(null);
                }
            }));
        }));
    }

    /** Sweeps the streams one after the other, in the same way as {@link #reapEach}. */
    private void sweepEach(Run run, Iterator<String> streamIds, ActionListener<Void> listener) {
        ThrottledIterator.run(streamIds, (ref, streamId) -> {
            ActionListener<Boolean> done = ActionListener.wrap(swept -> {
                if (swept) {
                    run.swept.incrementAndGet();
                }
            }, e -> {
                logger.debug(() -> Strings.format("failed to remove the pages of stream [%s], which has no metadata", streamId), e);
                run.failed.incrementAndGet();
            });
            ActionListener.run(ActionListener.releaseAfter(done, ref), l -> deleter.sweep(streamId, l));
        }, 1, () -> listener.onResponse(null));
    }
}
