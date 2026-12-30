/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortOrder;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;

/**
 * One run removes the expired streams of one project: it searches their metadata, and {@link SystemIndexStreamDeleter#reap} removes each of
 * them. One delete by query on the expiration, as for async results, would leave the pages, which have no expiration.
 * <p>
 * A {@link StreamMetadata.Status#RUNNING} stream may still have a writer, and pages stored after its removal would stay forever. So it is
 * skipped.
 * <p>
 * TODO: run it periodically, and remove the running streams whose writer is gone.
 * <p>
 * A stream that fails, or whose metadata cannot be read, is left for the next run. Runs of one reaper must not overlap.
 */
final class ExpiredStreamReaper {

    private static final Logger logger = LogManager.getLogger(ExpiredStreamReaper.class);

    /** The streams one search returns. */
    static final int SEARCH_PAGE_SIZE = 100;

    private final Client storeClient;
    private final SystemIndexStreamDeleter deleter;
    private final LongSupplier currentTimeMillis;
    private final int searchPageSize;

    /**
     * @param storeClient       scoped to the project and the ESQL origin
     * @param currentTimeMillis the wall clock, for expirations
     */
    ExpiredStreamReaper(Client storeClient, LongSupplier currentTimeMillis) {
        this(storeClient, currentTimeMillis, SEARCH_PAGE_SIZE);
    }

    ExpiredStreamReaper(Client storeClient, LongSupplier currentTimeMillis, int searchPageSize) {
        this.storeClient = Objects.requireNonNull(storeClient);
        this.deleter = new SystemIndexStreamDeleter(storeClient);
        this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis);
        this.searchPageSize = searchPageSize;
    }

    /** What one run did. */
    record Result(int found, int deleted, int skipped, int failed) {}

    /** The state of one run. */
    private final class Run {
        final long nowMillis = currentTimeMillis.getAsLong();
        final AtomicInteger found = new AtomicInteger();
        final AtomicInteger deleted = new AtomicInteger();
        final AtomicInteger skipped = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();

        Result result() {
            return new Result(found.get(), deleted.get(), skipped.get(), failed.get());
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
            reapNext(run, streams.iterator(), l.delegateFailureAndWrap((next, ignored) -> {
                if (more) {
                    searchAndReap(run, last, next);
                } else {
                    next.onResponse(null);
                }
            }));
        }));
    }

    /** Reaps the streams one after the other. One that fails does not stop the others. */
    private void reapNext(Run run, Iterator<StreamMetadata> streams, ActionListener<Void> listener) {
        while (streams.hasNext()) {
            StreamMetadata stream = streams.next();
            run.found.incrementAndGet();
            if (stream.completionInfo() != null) {
                ActionListener.run(new ActionListener<Boolean>() {
                    @Override
                    public void onResponse(Boolean reaped) {
                        (reaped ? run.deleted : run.skipped).incrementAndGet();
                        reapNext(run, streams, listener);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        logger.debug(() -> Strings.format("failed to remove the expired stream [%s]", stream.streamId()), e);
                        run.failed.incrementAndGet();
                        reapNext(run, streams, listener);
                    }
                }, l -> deleter.reap(stream.streamId(), run.nowMillis, l));
                return;
            }
            run.skipped.incrementAndGet();
        }
        listener.onResponse(null);
    }
}
