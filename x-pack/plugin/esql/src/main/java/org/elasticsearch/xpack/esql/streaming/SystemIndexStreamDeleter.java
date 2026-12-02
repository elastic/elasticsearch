/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.Strings;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.Objects;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;

/**
 * Deletes the documents of a stored ES|QL stream from the system index of {@link EsqlStreamResultsIndexDescriptor}. The counterpart of
 * what {@code AsyncTaskIndexService} does for the delete of an async result. The metadata of a stream is read with
 * {@link SystemIndexMetadataReader}.
 * <p>
 * A stream is one metadata document, whose id is the stream id, and one document per page, whose id is the stream id followed by the
 * sequence number of the page, as {@link SystemIndexStreamWriter} writes them. All of them are routed by the stream id, so every request
 * here carries that routing.
 */
public class SystemIndexStreamDeleter {

    private static final Logger logger = LogManager.getLogger(SystemIndexStreamDeleter.class);

    /** The most documents one bulk deletes. A stream with more pages is deleted with several bulks, one after the other. */
    static final int DELETE_BATCH_SIZE = 1000;
    private final Client storeClient;
    private final int deleteBatchSize;

    /**
     * @param storeClient the client that sends the bulks. As for {@link SystemIndexStreamWriter} and {@link SystemIndexMetadataReader},
     *                    it must be scoped to the project that owns the stream and set the ESQL origin, see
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
     * Deletes the documents of a stream: its metadata document and its pages.
     * <p>
     * The metadata document is what makes the stream exist, and it is deleted first. The listener gets {@code true} when this call deleted
     * it and {@code false} when it was already gone, which is how a second delete of the same stream is told apart.
     * <p>
     * Nothing may be writing the stream anymore. The writer of a running stream stores its final status with an index operation, which
     * would create the metadata document again, so the caller stops the stream and waits for that status before it deletes. This is the
     * caller's to make sure of, because the stored status does not tell: a stream whose writer failed, or whose node is gone, stays
     * running forever, and it is deleted like any other.
     * <p>
     * The pages are deleted by id, so their number must be known. It is stored with a stream that completed. The pages of a failed or
     * cancelled stream are not deleted here.
     * <p>
     * A page that cannot be deleted does not fail the delete: without its metadata the stream is gone for every reader, and the failure is
     * logged, once for each bulk. When a bulk of pages fails as a whole, the pages after it are not tried.
     * <p>
     * TODO: pages can be left in the index, and nothing finds them afterwards: a page holds no expiration time, and the metadata document
     *  that names its stream is gone. Two things are left to do:
     * <ul>
     *     <li>Store the number of pages with every final status, not only with a completed stream, so the pages of a failed or cancelled
     *     stream are deleted too. Whatever removes expired streams with this class needs the same.</li>
     *     <li>Make the pages that a failed delete left behind findable, for a retry or for the cleanup of expired streams.</li>
     * </ul>
     *
     * @param metadata the metadata of the stream as it was last read, which names the stream and the number of its pages.
     */
    public void delete(StreamMetadata metadata, ActionListener<Boolean> listener) {
        String streamId = metadata.streamId();
        StreamMetadata.StreamCompletionInfo completion = metadata.completionInfo();
        long pages = completion != null && completion.pages() != null ? completion.pages() : 0;

        BulkRequest first = new BulkRequest();
        first.add(new DeleteRequest(INDEX).id(streamId).routing(streamId));
        long firstEnd = Math.min(pages, deleteBatchSize - 1);
        addPages(first, streamId, 0, firstEnd);
        storeClient.bulk(first, ActionListener.wrap(response -> {
            BulkItemResponse metadataItem = response.getItems()[0];
            if (metadataItem.isFailed()) {
                if (ExceptionsHelper.unwrapCause(metadataItem.getFailure().getCause()) instanceof IndexNotFoundException) {
                    listener.onResponse(false);
                } else {
                    listener.onFailure(metadataItem.getFailure().getCause());
                }
                return;
            }
            logPageFailures(streamId, response.getItems(), 1);
            boolean deleted = metadataItem.getResponse().getResult() == DocWriteResponse.Result.DELETED;
            deleteRemainingPages(streamId, firstEnd, pages, () -> listener.onResponse(deleted));
        }, e -> {
            if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                listener.onResponse(false);
            } else {
                listener.onFailure(e);
            }
        }));
    }

    private static void addPages(BulkRequest bulk, String streamId, long from, long to) {
        for (long seq = from; seq < to; seq++) {
            bulk.add(new DeleteRequest(INDEX).id(pageId(streamId, seq)).routing(streamId));
        }
    }

    /**
     * Deletes the pages from {@code from} on, one bulk after the other, and then runs {@code onDone}. The metadata is gone by now,
     * so a failure is logged and does not stop the delete from being answered.
     */
    private void deleteRemainingPages(String streamId, long from, long pages, Runnable onDone) {
        if (from >= pages) {
            onDone.run();
            return;
        }
        long to = Math.min(pages, from + deleteBatchSize);
        BulkRequest bulk = new BulkRequest();
        addPages(bulk, streamId, from, to);
        storeClient.bulk(bulk, new ActionListener<>() {
            @Override
            public void onResponse(BulkResponse response) {
                logPageFailures(streamId, response.getItems(), 0);
                deleteRemainingPages(streamId, to, pages, onDone);
            }

            @Override
            public void onFailure(Exception e) {
                logger.warn(() -> Strings.format("failed to delete the pages [%s] to [%s] of stream [%s]", from, to, streamId), e);
                onDone.run();
            }
        });
    }

    /**
     * Logs the pages of one bulk that were not deleted, from the item {@code from} on. One line for the bulk, with the first failure:
     * the pages of a stream are on one shard, so they usually fail together and for the same reason, and a line for each would flood the
     * log.
     */
    private static void logPageFailures(String streamId, BulkItemResponse[] items, int from) {
        int failed = 0;
        BulkItemResponse.Failure first = null;
        for (int i = from; i < items.length; i++) {
            if (items[i].isFailed()) {
                if (first == null) {
                    first = items[i].getFailure();
                }
                failed++;
            }
        }
        if (first != null) {
            int count = failed;
            BulkItemResponse.Failure firstFailure = first;
            logger.warn(
                () -> Strings.format(
                    "failed to delete [%s] pages of stream [%s], the first is [%s]",
                    count,
                    streamId,
                    firstFailure.getId()
                ),
                firstFailure.getCause()
            );
        }
    }
}
