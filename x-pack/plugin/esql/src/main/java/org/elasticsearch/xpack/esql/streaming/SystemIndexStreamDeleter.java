/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.rest.RestStatus;

import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import java.util.function.LongSupplier;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;

/**
 * Deletes a stored ES|QL stream from the system index of {@link EsqlStreamResultsIndexDescriptor}: its metadata document and one
 * document per page, all routed by the stream id.
 * <p>
 * Only the metadata knows the expiration and the number of pages of a stream, so it is deleted last:
 * <ol>
 *     <li>Tombstone: the expiration is set to the past, so that readers no longer find the stream while its pages go.</li>
 *     <li>Pages, in bulks. The delete stops at the first bulk that fails: the pages are on one shard, so the next bulk would most likely
 *     fail too.</li>
 *     <li>Metadata, once every page is gone.</li>
 * </ol>
 * A stream that has expired, by its time or by an earlier tombstone, is not found by readers and is not deleted here. A reaper of
 * expired streams removes what is left of it, such as the pages that remain after a delete that failed after the tombstone.
 */
public class SystemIndexStreamDeleter {

    /** The most pages one bulk deletes. */
    static final int DELETE_BATCH_SIZE = 1000;
    /** The most times a delete reads the stream, see {@link #deleteStream}. */
    static final int MAX_DELETE_ATTEMPTS = 5;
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
     * The listener gets {@code true} if the stream was found and is now gone for readers, and {@code false} if it was not stored or had
     * expired, in which case nothing is deleted. It fails if the stream could not be read or tombstoned, in which case nothing was deleted,
     * or if a page or the metadata could not be deleted, in which case the stream stays tombstoned.
     * <p>
     * A {@link StreamMetadata.Status#RUNNING} stream that has not expired is rejected with {@link RestStatus#CONFLICT} unless
     * {@code force} is set. Its writer may still add pages, and its final status would bring the metadata back, so {@code force} is for a
     * stream stuck in {@code RUNNING} whose writer is gone: the caller makes sure of that.
     * <p>
     * Such a stream has no number of pages, and its pages are not refreshed, so they cannot be found. It is only tombstoned, and its pages
     * and metadata stay for a reaper of expired streams.
     *
     * @param metadata    the stream as last read: its id and status.
     * @param forceDelete whether to delete the stream even if it is {@link StreamMetadata.Status#RUNNING}.
     */
    public void delete(StreamMetadata metadata, boolean forceDelete, ActionListener<Boolean> listener) {
        boolean rejectedAsRunning = forceDelete == false && metadata.status() == StreamMetadata.Status.RUNNING;
        deleteStream(metadata.streamId(), rejectedAsRunning, MAX_DELETE_ATTEMPTS, listener);
    }

    /**
     * The tombstone is conditional on the version that was read. A conflict means that another write came in between, so the delete
     * reads again and finds the stream expired or gone. After {@code attemptsLeft} reads the conflict is passed on, so that the delete
     * always ends.
     */
    private void deleteStream(String streamId, boolean rejectedAsRunning, int attemptsLeft, ActionListener<Boolean> listener) {
        SubscribableListener.<SystemIndexStreamReader.StoredStream>newForked(stored -> readStored(streamId, stored))
            .<Boolean>andThen((deleted, stored) -> {
                // a reader treats a stream as expired when its expiration is before the time of the read, so the tombstone is one
                // millisecond before now. The same time tells whether the stream has expired, so the tombstone is never later
                long tombstone = currentTimeMillis.getAsLong() - 1;
                if (stored == null || stored.metadata().expiration().toEpochMilli() <= tombstone) {
                    deleted.onResponse(false);
                } else if (rejectedAsRunning) {
                    deleted.onFailure(new ElasticsearchStatusException("stream [{}] is still running", RestStatus.CONFLICT, streamId));
                } else {
                    deleteStored(stored, tombstone, deleted);
                }
            })
            .addListener(listener.delegateResponse((l, e) -> {
                if (attemptsLeft > 1 && ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException) {
                    deleteStream(streamId, rejectedAsRunning, attemptsLeft - 1, l);
                } else {
                    l.onFailure(e);
                }
            }));
    }

    private void readStored(String streamId, ActionListener<SystemIndexStreamReader.StoredStream> listener) {
        reader.getStoredStream(streamId, listener.delegateResponse((l, e) -> {
            // the reader says "not found" for a missing index, a missing document and an id that names a page
            if (ExceptionsHelper.unwrapCause(e) instanceof ResourceNotFoundException) {
                l.onResponse(null);
            } else {
                l.onFailure(e);
            }
        }));
    }

    private void deleteStored(SystemIndexStreamReader.StoredStream stored, long tombstone, ActionListener<Boolean> listener) {
        StreamMetadata metadata = stored.metadata();
        SubscribableListener<Void> tombstoned = SubscribableListener.newForked(l -> tombstone(stored, tombstone, l));
        StreamMetadata.StreamCompletionInfo completion = metadata.completionInfo();
        if (completion == null) {
            tombstoned.<Boolean>andThen(l -> l.onResponse(true)).addListener(listener);
        } else {
            tombstoned.<Void>andThen(pagesDeleted -> deletePages(metadata.streamId(), 0, completion.pages(), pagesDeleted))
                .<Boolean>andThen(metadataDeleted -> deleteMetadata(metadata.streamId(), metadataDeleted))
                .addListener(listener);
        }
    }

    /**
     * Sets the expiration of the stream to {@code tombstone}. The write is conditional on the version that was read, so that a concurrent
     * delete cannot replace an earlier tombstone with a later expiration.
     */
    private void tombstone(SystemIndexStreamReader.StoredStream stored, long tombstone, ActionListener<Void> listener) throws IOException {
        IndexRequest request = StreamMetadataDocument.indexRequest(stored.metadata().withExpiration(Instant.ofEpochMilli(tombstone)))
            .setIfSeqNo(stored.seqNo())
            .setIfPrimaryTerm(stored.primaryTerm());
        storeClient.index(request, listener.delegateFailureAndWrap((l, response) -> l.onResponse(null)));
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
        long[] seqs = new long[(int) (to - from)];
        for (int i = 0; i < seqs.length; i++) {
            seqs[i] = from + i;
        }
        deleteBatch(streamId, seqs, listener.delegateFailureAndWrap((l, ignored) -> deletePages(streamId, to, pages, l)));
    }

    /**
     * Deletes these pages in one bulk. A page that is not there is {@code NOT_FOUND}, which is no failure. If the bulk or any page failed,
     * it fails with the status of the first failure, so that for example a rejection is a 429 and not a 500.
     */
    private void deleteBatch(String streamId, long[] seqs, ActionListener<Void> listener) {
        BulkRequest bulk = new BulkRequest();
        for (long seq : seqs) {
            bulk.add(new DeleteRequest(INDEX).id(pageId(streamId, seq)).routing(streamId));
        }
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
                    seqs[0],
                    seqs[seqs.length - 1],
                    streamId
                )
            )
        ));
    }
}
