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
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.rest.RestStatus;

import java.util.Objects;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;

/**
 * Deletes the documents of a stored ES|QL stream from the system index of {@link EsqlStreamResultsIndexDescriptor}: one metadata
 * document and one document per page, all deleted by id and routed by the stream id.
 */
public class SystemIndexStreamDeleter {

    /** The most pages one bulk deletes. */
    static final int DELETE_BATCH_SIZE = 1000;
    private final Client storeClient;
    private final int deleteBatchSize;

    /**
     * @param storeClient scoped to the project that owns the stream and the ESQL origin, see
     *                    {@link EsqlStreamResultsIndexDescriptor#createSystemIndexClient}.
     */
    public SystemIndexStreamDeleter(Client storeClient) {
        this(storeClient, DELETE_BATCH_SIZE);
    }

    SystemIndexStreamDeleter(Client storeClient, int deleteBatchSize) {
        this.storeClient = Objects.requireNonNull(storeClient);
        this.deleteBatchSize = deleteBatchSize;
    }

    /**
     * Deletes the metadata document first, in a request of its own, and the pages only once it is gone, so a stream is never readable
     * with pages missing. The listener gets {@code true} if this call deleted the metadata and {@code false} if it was already gone. It
     * fails if the metadata could not be deleted, or if some pages could not be deleted, in which case the metadata is already gone.
     * <p>
     * A {@link StreamMetadata.Status#RUNNING} stream is rejected with {@link RestStatus#CONFLICT} unless {@code force} is set: its
     * writer may still add pages, and its final status would bring the metadata back. {@code force} is for streams stuck in
     * {@code RUNNING}; the caller makes sure nothing writes them anymore.
     * <p>
     * TODO: pages left behind are never found again: they have no expiration time and their metadata is gone.
     * <ul>
     *     <li>Store the number of pages with every final status, so the pages of failed and cancelled streams are deleted too.</li>
     *     <li>When the number of pages is unknown, as for a forced delete of a running stream, find the pages with a refresh and a
     *     search.</li>
     *     <li>Delete from the first stored page rather than from page 0 once pages can be dropped, as in overflow mode: store the first
     *     stored sequence number with the number of pages, and delete {@code [first, pages)}, as a delete of a missing page still costs.
     *     </li>
     *     <li>Make pages left behind by a failed delete findable, for a retry or for the cleanup of expired streams.</li>
     * </ul>
     *
     * @param metadata    the stream as last read: its id, status and number of pages.
     * @param forceDelete whether to delete the stream even if it is {@link StreamMetadata.Status#RUNNING}.
     */
    public void delete(StreamMetadata metadata, boolean forceDelete, ActionListener<Boolean> listener) {
        String streamId = metadata.streamId();
        if (forceDelete == false && metadata.status() == StreamMetadata.Status.RUNNING) {
            listener.onFailure(new ElasticsearchStatusException("stream [{}] is still running", RestStatus.CONFLICT, streamId));
            return;
        }
        StreamMetadata.StreamCompletionInfo completion = metadata.completionInfo();
        long pages = completion != null && completion.pages() != null ? completion.pages() : 0;

        ActionListener<DeleteResponse> afterMetadata = listener.delegateFailureAndWrap((l, response) -> {
            boolean deleted = response.getResult() == DocWriteResponse.Result.DELETED;
            deletePages(streamId, 0, pages, 0, null, l.map(ignored -> deleted));
        });
        storeClient.delete(new DeleteRequest(INDEX).id(streamId).routing(streamId), afterMetadata.delegateResponse((l, e) -> {
            // nothing is stored where the index does not exist
            if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                listener.onResponse(false);
            } else {
                l.onFailure(e);
            }
        }));
    }

    /**
     * Deletes the pages from {@code from} on, one bulk after the other.
     * <p>
     * Failed pages do not stop the next bulks and are reported at the end. That includes a bulk where every page failed, which is how a
     * bulk comes back when the shard holding the stream fails: a later bulk may still go through, for example once a relocating shard is
     * back, and a page left behind cannot be found again. A bulk that fails as a whole was not processed at all, so the delete stops
     * there: whatever stopped it would most likely stop the next one too.
     */
    private void deletePages(
        String streamId,
        long from,
        long pages,
        int failed,
        @Nullable BulkItemResponse.Failure firstFailure,
        ActionListener<Void> listener
    ) {
        if (from >= pages) {
            if (firstFailure == null) {
                listener.onResponse(null);
            } else {
                listener.onFailure(pageFailures(streamId, failed, firstFailure));
            }
            return;
        }
        long to = Math.min(pages, from + deleteBatchSize);
        BulkRequest bulk = new BulkRequest();
        for (long seq = from; seq < to; seq++) {
            bulk.add(new DeleteRequest(INDEX).id(pageId(streamId, seq)).routing(streamId));
        }
        ActionListener<BulkResponse> nextBulk = listener.delegateFailureAndWrap((l, response) -> {
            int failedSoFar = failed;
            BulkItemResponse.Failure first = firstFailure;
            for (BulkItemResponse item : response.getItems()) {
                if (item.isFailed()) {
                    if (first == null) {
                        first = item.getFailure();
                    }
                    failedSoFar++;
                }
            }
            deletePages(streamId, to, pages, failedSoFar, first, l);
        });
        storeClient.bulk(bulk, nextBulk.delegateResponse((l, e) -> {
            ElasticsearchException bulkFailure = new ElasticsearchStatusException(
                "failed to delete the pages [{}] to [{}] of stream [{}]",
                ExceptionsHelper.status(e),
                e,
                from,
                to - 1,
                streamId
            );
            if (firstFailure != null) {
                bulkFailure.addSuppressed(pageFailures(streamId, failed, firstFailure));
            }
            l.onFailure(bulkFailure);
        }));
    }

    /**
     * One exception for all failed pages, caused by the first: pages on one shard usually fail together, for the same reason. It has the
     * status of the first failure, so that for example a rejection is a 429 and not a 500.
     */
    private static ElasticsearchException pageFailures(String streamId, int failed, BulkItemResponse.Failure first) {
        return new ElasticsearchStatusException(
            "failed to delete [{}] pages of stream [{}], the first is [{}]",
            first.getStatus(),
            first.getCause(),
            failed,
            streamId,
            first.getId()
        );
    }
}
