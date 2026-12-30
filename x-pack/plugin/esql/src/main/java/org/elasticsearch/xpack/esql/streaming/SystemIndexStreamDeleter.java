/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.DocumentMissingException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortOrder;

import java.time.Instant;
import java.util.Objects;
import java.util.function.LongSupplier;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.METADATA_SEQ;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;

/**
 * Deletes a stored ES|QL stream from the system index of {@link EsqlStreamResultsIndexDescriptor}, in three steps:
 * <ol>
 *     <li>Tombstone: the expiration of the metadata is set to the epoch, so readers no longer find the stream.</li>
 *     <li>Delete the pages, in bulks, stopping at the first bulk that fails.</li>
 *     <li>Delete the metadata, once every page is gone.</li>
 * </ol>
 * A delete that fails after the tombstone leaves an expired stream, and another delete does not finish it. So does a delete with force of
 * a running stream. {@link ExpiredStreamReaper} removes what they leave behind.
 */
public class SystemIndexStreamDeleter {

    /** The most pages one bulk deletes. TODO make this configurable through cluster settings */
    static final int DELETE_BATCH_SIZE = 1000;
    /** The documents that the first search for the pages of a stream asks for. A search returns those of the next streams too. */
    static final int FIRST_PAGE_SEARCH_SIZE = 10;
    /** How often the shard retries the tombstone on a version conflict, the number async search uses for its updates. */
    static final int TOMBSTONE_RETRIES_ON_CONFLICT = 5;
    private final Client storeClient;
    private final SystemIndexStreamReader reader;
    private final int deleteBatchSize;
    private final LongSupplier currentTimeMillis;

    /**
     * @param storeClient scoped to the project that owns the stream and the ESQL origin, see
     *                    {@link EsqlStreamResultsIndexDescriptor#createSystemIndexClient}.
     */
    public SystemIndexStreamDeleter(Client storeClient) {
        this(storeClient, DELETE_BATCH_SIZE, System::currentTimeMillis);
    }

    SystemIndexStreamDeleter(Client storeClient, int deleteBatchSize) {
        this(storeClient, deleteBatchSize, System::currentTimeMillis);
    }

    SystemIndexStreamDeleter(Client storeClient, int deleteBatchSize, LongSupplier currentTimeMillis) {
        this.storeClient = Objects.requireNonNull(storeClient);
        this.reader = new SystemIndexStreamReader(storeClient);
        this.deleteBatchSize = deleteBatchSize;
        this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis);
    }

    /**
     * The listener gets {@code true} if the stream is now gone for readers, and {@code false} if it was not stored or had already
     * expired. It fails if a step failed: before the tombstone nothing is deleted, after it the stream stays tombstoned.
     * <p>
     * A {@link StreamMetadata.Status#RUNNING} stream is rejected with {@link RestStatus#CONFLICT} unless {@code forceDelete} is set.
     * Force is for a stream whose writer is gone, which the caller makes sure of: the final status of a live writer would bring the
     * stream back. A running stream has no number of pages, so it is only tombstoned: its pages and metadata stay.
     *
     * @param forceDelete whether to delete the stream even if it is {@link StreamMetadata.Status#RUNNING}.
     */
    public void delete(String streamId, boolean forceDelete, ActionListener<Boolean> listener) {
        // the read comes first: it has the expiration and the status as stored, and an update of a stream that is not stored would
        // create a missing index
        SubscribableListener.<StreamMetadata>newForked(stored -> readStored(streamId, stored)).<Boolean>andThen((deleted, stored) -> {
            // a reader treats a stream as expired when its expiration is before the time of the read
            if (stored == null || stored.expiration().toEpochMilli() < currentTimeMillis.getAsLong()) {
                deleted.onResponse(false);
            } else if (forceDelete == false && stored.status() == StreamMetadata.Status.RUNNING) {
                deleted.onFailure(new ElasticsearchStatusException("stream [{}] is still running", RestStatus.CONFLICT, streamId));
            } else {
                deleteStored(streamId, deleted);
            }
        }).addListener(listener);
    }

    private void readStored(String streamId, ActionListener<StreamMetadata> listener) {
        reader.getStreamMetadata(streamId, listener.delegateResponse((l, e) -> {
            // the reader says "not found" for a missing index, a missing document and an id that names a page
            if (ExceptionsHelper.unwrapCause(e) instanceof ResourceNotFoundException) {
                l.onResponse(null);
            } else {
                l.onFailure(e);
            }
        }));
    }

    /**
     * Deletes the pages by the metadata the tombstone returns, not the one read before: it has the number of pages even if the final
     * status was stored in between.
     */
    private void deleteStored(String streamId, ActionListener<Boolean> listener) {
        SubscribableListener.<StreamMetadata>newForked(l -> tombstone(streamId, l)).<Boolean>andThen((deleted, tombstoned) -> {
            if (tombstoned == null) {
                deleted.onResponse(false);
                return;
            }
            StreamMetadata.StreamCompletionInfo completion = tombstoned.completionInfo();
            if (completion == null) {
                // a running stream that was deleted with force: it has no number of pages, so nothing more is deleted here. The
                // tombstone makes it an expired stream, and its pages and metadata are left for the reaper of expired streams.
                deleted.onResponse(true);
            } else {
                SubscribableListener.<Void>newForked(pagesDeleted -> deletePages(streamId, 0, completion.pages(), pagesDeleted))
                    .<Boolean>andThen(metadataDeleted -> deleteMetadata(streamId, metadataDeleted))
                    .addListener(deleted);
            }
        }).addListener(listener);
    }

    /**
     * Sets the expiration to the epoch, so that a reader finds the stream expired whatever its clock says. This is a partial update: it
     * cannot overwrite what another write stored in the other fields, such as the final status.
     * <p>
     * The listener gets the metadata as stored with the tombstone, or {@code null} if another delete got there first. This is similar to
     * {@code AsyncTaskIndexService.updateExpirationTime}.
     */
    private void tombstone(String streamId, ActionListener<StreamMetadata> listener) {
        ActionListener<UpdateResponse> afterUpdate = ActionListener.wrap(response -> {
            if (response.getResult() == DocWriteResponse.Result.NOOP) {
                listener.onResponse(null);
            } else {
                listener.onResponse(StreamMetadataDocument.fromSource(response.getGetResult().sourceAsMap()));
            }
        }, e -> {
            if (ExceptionsHelper.unwrapCause(e) instanceof DocumentMissingException) {
                listener.onResponse(null);
            } else {
                listener.onFailure(e);
            }
        });
        ActionListener.run(
            afterUpdate,
            l -> storeClient.update(
                new UpdateRequest(INDEX, streamId).routing(streamId)
                    .doc(StreamMetadataDocument.expirationUpdate(Instant.EPOCH))
                    .retryOnConflict(TOMBSTONE_RETRIES_ON_CONFLICT)
                    .fetchSource(true),
                l
            )
        );
    }

    private void deleteMetadata(String streamId, ActionListener<Boolean> listener) {
        storeClient.delete(
            new DeleteRequest(INDEX).id(streamId).routing(streamId),
            ActionListener.wrap(response -> listener.onResponse(true), e -> {
                // nothing is stored where the index does not exist
                if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                    listener.onResponse(false);
                } else {
                    listener.onFailure(e);
                }
            })
        );
    }

    /** Deletes the pages from {@code from} on, one bulk after the other. */
    private void deletePages(String streamId, long from, long pages, ActionListener<Void> listener) {
        if (from >= pages) {
            listener.onResponse(null);
            return;
        }
        long to = Math.min(pages, from + deleteBatchSize);
        deleteBatch(streamId, from, to, listener.delegateFailureAndWrap((l, ignored) -> deletePages(streamId, to, pages, l)));
    }

    /**
     * Deletes the pages from {@code from} to {@code to}, exclusive, in one bulk. A page that is already gone is no failure. A failure has
     * the status of its first cause, so that a rejection is a 429 and not a 500.
     */
    private void deleteBatch(String streamId, long from, long to, ActionListener<Void> listener) {
        BulkRequest bulk = new BulkRequest();
        for (long seq = from; seq < to; seq++) {
            bulk.add(new DeleteRequest(INDEX).id(pageId(streamId, seq)).routing(streamId));
        }
        deleteBatch(streamId, bulk, from, to, listener);
    }

    private void deleteBatch(String streamId, BulkRequest bulk, long from, long to, ActionListener<Void> listener) {
        storeClient.bulk(bulk, ActionListener.wrap(response -> {
            int failed = 0;
            BulkItemResponse.Failure first = null;
            for (BulkItemResponse item : response.getItems()) {
                if (item.isFailed()) {
                    if (first == null) {
                        first = item.getFailure();
                    }
                    failed++;
                }
            }
            if (first == null) {
                listener.onResponse(null);
            } else {
                listener.onFailure(
                    new ElasticsearchStatusException(
                        "failed to delete [{}] pages of stream [{}], the first is [{}]",
                        first.getStatus(),
                        first.getCause(),
                        failed,
                        streamId,
                        first.getId()
                    )
                );
            }
        },
            e -> listener.onFailure(
                new ElasticsearchStatusException(
                    "failed to delete the pages [{}] to [{}] of stream [{}]",
                    ExceptionsHelper.status(e),
                    e,
                    from,
                    to - 1,
                    streamId
                )
            )
        ));
    }

    /**
     * Removes an expired stream for {@link ExpiredStreamReaper}: its pages, then its metadata. If a page cannot be deleted the metadata
     * stays, so that a later run finds the stream again. An index that is not found is such a failure too, as it can be temporary.
     * <p>
     * A {@link StreamMetadata.Status#RUNNING} stream has no number of pages, so they are found by a search. It may still have a writer.
     * What that stores later, and a page that the search misses, is left to {@link #sweep}.
     * <p>
     * TODO: decide whether to wait for a while after the expiration, before the reaper runs periodically. A read that found the stream
     *  before it expired ends early, as not complete, once its pages are gone.
     *
     * @param streamId  the id of the stream to remove
     * @param expiredBy epoch millis: a stream that expires then or later is left alone. A read at its expiration time still finds a
     *                  stream, and a read may have extended it
     * @param listener  gets whether the stream was removed: {@code false} if it was left alone, or if the index was not found when its
     *                  metadata was to be deleted
     */
    void reap(String streamId, long expiredBy, ActionListener<Boolean> listener) {
        SubscribableListener.<StreamMetadata>newForked(l -> tombstoneIfExpired(streamId, expiredBy, l))
            .<Boolean>andThen((removed, tombstoned) -> {
                if (tombstoned == null) {
                    removed.onResponse(false);
                    return;
                }
                StreamMetadata.StreamCompletionInfo completion = tombstoned.completionInfo();
                SubscribableListener.<Void>newForked(pagesDeleted -> {
                    if (completion == null) {
                        searchAndDeletePages(streamId, METADATA_SEQ, Math.min(FIRST_PAGE_SEARCH_SIZE, deleteBatchSize), pagesDeleted);
                    } else {
                        deletePages(streamId, 0, completion.pages(), pagesDeleted);
                    }
                }).<Boolean>andThen(metadataDeleted -> deleteMetadata(streamId, metadataDeleted)).addListener(removed);
            })
            .addListener(listener);
    }

    /**
     * Writes a tombstone, so that no read with a keep-alive extends the stream while it is removed. Both write only if the metadata has not
     * changed since they read it, so only one of them succeeds.
     */
    private void tombstoneIfExpired(String streamId, long expiredBy, ActionListener<StreamMetadata> listener) {
        reader.getStoredStream(streamId, ActionListener.wrap(stored -> {
            StreamMetadata metadata = stored.metadata();
            if (metadata.expiration().toEpochMilli() >= expiredBy) {
                listener.onResponse(null);
            } else {
                // a tombstone is written again: the replica may not have the one this read found, and must before a page is deleted
                SystemIndexStreamWriter.updateExpiration(
                    storeClient,
                    streamId,
                    Instant.EPOCH,
                    stored.seqNo(),
                    stored.primaryTerm(),
                    ActionListener.wrap(updated -> listener.onResponse(updated ? metadata : null), e -> {
                        if (ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException) {
                            // changed since the read: a later run looks at it again
                            listener.onResponse(null);
                        } else {
                            listener.onFailure(e);
                        }
                    })
                );
            }
        }, e -> {
            if (ExceptionsHelper.unwrapCause(e) instanceof ResourceNotFoundException) {
                listener.onResponse(null);
            } else {
                listener.onFailure(e);
            }
        }));
    }

    /**
     * Deletes the pages of a stream without a page count, from the one after {@code afterSeq} on: searches for {@code size} of them,
     * deletes them and repeats, each time with ten times as many, up to a full batch. Fails if a search may have missed a page or a page
     * was not deleted.
     */
    private void searchAndDeletePages(String streamId, long afterSeq, int size, ActionListener<Void> listener) {
        // In the order of the index, from the metadata on, up to the next stream. This is not a term query on the stream id: the field has
        // doc values only, and the query fails when search.allow_expensive_queries is false
        SearchSourceBuilder source = new SearchSourceBuilder().fetchSource(false)
            .size(size)
            .sort(STREAM_ID_FIELD, SortOrder.ASC)
            .sort(PAGE_SEQ_FIELD, SortOrder.ASC)
            .searchAfter(new Object[] { streamId, afterSeq })
            .trackTotalHits(false);
        storeClient.search(new SearchRequest(INDEX).routing(streamId).source(source), listener.delegateFailureAndWrap((l, response) -> {
            if (response.isTimedOut() || response.getFailedShards() > 0 || response.getSuccessfulShards() < response.getTotalShards()) {
                throw new ElasticsearchException("the search for the pages of stream [{}] did not finish", streamId);
            }
            BulkRequest bulk = new BulkRequest();
            long first = -1;
            long last = -1;
            for (SearchHit hit : response.getHits().getHits()) {
                if (streamId.equals(hit.getSortValues()[0]) == false) {
                    break;
                }
                last = ((Number) hit.getSortValues()[1]).longValue();
                if (bulk.numberOfActions() == 0) {
                    first = last;
                }
                bulk.add(new DeleteRequest(INDEX).id(hit.getId()).routing(streamId));
            }
            if (bulk.numberOfActions() == 0) {
                l.onResponse(null);
                return;
            }
            boolean more = bulk.numberOfActions() == size;
            long lastSeq = last;
            deleteBatch(streamId, bulk, first, last + 1, l.delegateFailureAndWrap((next, ignored) -> {
                if (more) {
                    searchAndDeletePages(streamId, lastSeq, Math.min(size * 10, deleteBatchSize), next);
                } else {
                    next.onResponse(null);
                }
            }));
        }));
    }

    /**
     * Removes the pages of a stream that has no metadata, for {@link ExpiredStreamReaper}. Nobody can read them. If the stream still has a
     * writer, another sweep removes what it stores later: its final status does not bring the metadata back.
     */
    void sweep(String streamId, ActionListener<Boolean> listener) {
        // not with the reader: it also says "not found" for an index that is not found, which can be temporary
        storeClient.prepareGet(INDEX, streamId)
            .setRouting(streamId)
            .setFetchSource(false)
            .execute(listener.delegateFailureAndWrap((l, metadata) -> {
                if (metadata.isExists()) {
                    l.onResponse(false);
                } else {
                    searchAndDeletePages(streamId, METADATA_SEQ, Math.min(FIRST_PAGE_SEARCH_SIZE, deleteBatchSize), l.map(ignored -> true));
                }
            }));
    }
}
