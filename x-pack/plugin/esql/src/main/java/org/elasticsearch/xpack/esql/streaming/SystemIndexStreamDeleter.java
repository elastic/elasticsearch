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
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.rest.RestStatus;

import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import java.util.function.LongSupplier;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;

/**
 * Deletes the documents of a stored ES|QL stream from the system index of {@link EsqlStreamResultsIndexDescriptor}: one metadata
 * document and one document per page, all routed by the stream id.
 * <p>
 * Only the metadata document knows the stream, its expiration and its number of pages, so it is deleted last, and only once every page
 * is gone:
 * <ol>
 *     <li>Tombstone: the expiration is set to the past, so that readers see the stream as not found while its pages go.</li>
 *     <li>Pages, in bulks. The delete stops at the first bulk that fails: the pages are on one shard, so the next bulk would most likely
 *     fail too.</li>
 *     <li>Metadata.</li>
 * </ol>
 * A delete that fails after the tombstone leaves expired metadata and some pages. The next delete, or a reaper of expired streams,
 * finishes it. Every step can be repeated.
 */
public class SystemIndexStreamDeleter {

    /** The most pages one bulk deletes. */
    static final int DELETE_BATCH_SIZE = 1000;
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
     * The listener gets {@code true} if this call deleted the metadata and {@code false} if the stream was already gone, in which case
     * nothing is sent. It fails if the stream could not be read or tombstoned, in which case nothing was deleted, or if some pages or the
     * metadata could not be deleted, in which case the stream stays tombstoned.
     * <p>
     * A {@link StreamMetadata.Status#RUNNING} stream is rejected with {@link RestStatus#CONFLICT} unless {@code force} is set: its
     * writer may still add pages, and its final status would bring the metadata back. {@code force} is for streams stuck in
     * {@code RUNNING}; the caller makes sure nothing writes them anymore.
     * <p>
     * A stream without a final status has no number of pages. Its pages are deleted by id from page 0 on, a batch after the other, until
     * a batch is not fully deleted, which is taken as the end of the pages: the writer stores them in order. That holds only if the pages
     * have no gap and no other delete of the stream runs at the same time. Otherwise the loop stops early and the pages after it are left
     * without metadata.
     *
     * @param metadata    the stream as last read: its id and status.
     * @param forceDelete whether to delete the stream even if it is {@link StreamMetadata.Status#RUNNING}.
     */
    public void delete(StreamMetadata metadata, boolean forceDelete, ActionListener<Boolean> listener) {
        String streamId = metadata.streamId();
        if (forceDelete == false && metadata.status() == StreamMetadata.Status.RUNNING) {
            listener.onFailure(new ElasticsearchStatusException("stream [{}] is still running", RestStatus.CONFLICT, streamId));
            return;
        }
        SubscribableListener.<StreamMetadata>newForked(stored -> readStored(streamId, stored)).<Boolean>andThen((deleted, stored) -> {
            if (stored == null) {
                deleted.onResponse(false);
            } else {
                deleteStored(stored, deleted);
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

    private void deleteStored(StreamMetadata stored, ActionListener<Boolean> listener) {
        SubscribableListener.<Void>newForked(tombstoned -> tombstone(stored, tombstoned))
            .<Void>andThen(pagesDeleted -> deleteAllPages(stored, pagesDeleted))
            .<Boolean>andThen(metadataDeleted -> deleteMetadata(stored.streamId(), metadataDeleted))
            .addListener(listener);
    }

    /**
     * Makes the stream read as expired, unless it has expired already. A reader treats a stream as expired when its expiration is before
     * the time of the read, so the tombstone is one millisecond before now.
     */
    private void tombstone(StreamMetadata stored, ActionListener<Void> listener) throws IOException {
        long tombstone = currentTimeMillis.getAsLong() - 1;
        if (stored.expiration().toEpochMilli() <= tombstone) {
            listener.onResponse(null);
            return;
        }
        IndexRequest request = StreamMetadataDocument.indexRequest(stored.withExpiration(Instant.ofEpochMilli(tombstone)));
        storeClient.index(request, listener.delegateFailureAndWrap((l, response) -> l.onResponse(null)));
    }

    private void deleteAllPages(StreamMetadata stored, ActionListener<Void> listener) {
        StreamMetadata.StreamCompletionInfo completion = stored.completionInfo();
        if (completion != null) {
            deletePages(stored.streamId(), 0, completion.pages(), listener);
        } else {
            deletePagesUntilTheEnd(stored.streamId(), 0, listener);
        }
    }

    private void deleteMetadata(String streamId, ActionListener<Boolean> listener) {
        storeClient.delete(new DeleteRequest(INDEX).id(streamId).routing(streamId), ActionListener.wrap(response -> {
            listener.onResponse(response.getResult() == DocWriteResponse.Result.DELETED);
        }, e -> {
            // nothing is stored where the index does not exist
            if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                listener.onResponse(false);
            } else {
                listener.onFailure(e);
            }
        }));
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
        deleteBatch(streamId, seqs, listener.delegateFailureAndWrap((l, deleted) -> deletePages(streamId, to, pages, l)));
    }

    /** Deletes pages by id from {@code from} on, a batch after the other, until a bulk deletes fewer than it was asked to. */
    private void deletePagesUntilTheEnd(String streamId, long from, ActionListener<Void> listener) {
        long[] seqs = new long[deleteBatchSize];
        for (int i = 0; i < seqs.length; i++) {
            seqs[i] = from + i;
        }
        deleteBatch(streamId, seqs, listener.delegateFailureAndWrap((l, deleted) -> {
            if (deleted == seqs.length) {
                deletePagesUntilTheEnd(streamId, from + seqs.length, l);
            } else {
                l.onResponse(null);
            }
        }));
    }

    /**
     * Deletes these pages in one bulk. The listener gets how many were deleted: a page that is not there is {@code NOT_FOUND}. It fails if
     * the bulk or any page failed. The failed pages are one exception, caused by the first: pages on one shard usually fail together, for
     * the same reason. It has the status of the first failure, so that for example a rejection is a 429 and not a 500.
     */
    private void deleteBatch(String streamId, long[] seqs, ActionListener<Integer> listener) {
        BulkRequest bulk = new BulkRequest();
        for (long seq : seqs) {
            bulk.add(new DeleteRequest(INDEX).id(pageId(streamId, seq)).routing(streamId));
        }
        storeClient.bulk(bulk, ActionListener.wrap(response -> {
            int failed = 0;
            int deleted = 0;
            BulkItemResponse.Failure first = null;
            for (BulkItemResponse item : response.getItems()) {
                if (item.isFailed()) {
                    if (first == null) {
                        first = item.getFailure();
                    }
                    failed++;
                } else if (item.getResponse().getResult() == DocWriteResponse.Result.DELETED) {
                    deleted++;
                }
            }
            if (first == null) {
                listener.onResponse(deleted);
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
