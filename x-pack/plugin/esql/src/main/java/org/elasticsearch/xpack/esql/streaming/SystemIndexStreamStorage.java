/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;

/**
 * The read side of the stored streams: a {@link StreamStorage} over {@code .esql-stream-results}.
 * <p>
 * Only the metadata is read from the index for now. It is the document whose id and routing are both the stream id, read with a realtime
 * get, so a status written a moment ago is seen without waiting for a refresh. The pages are not read yet: {@link #getPages} returns
 * none, so a stream read from this storage has a header and a last line but no rows.
 * <p>
 * Nothing is written through this class. A stream is written by {@link SystemIndexStreamWriter} while the query runs, and deleted by the
 * delete of a stream.
 */
public class SystemIndexStreamStorage implements StreamStorage {

    private final Client client;

    /**
     * @param client a client that sets the origin of the ES|QL plugin, so the system index is read as an internal call. This class does not
     *               check who owns a stream: that is the job of {@link StreamSearchSecurity}, so nothing else may expose this storage.
     */
    public SystemIndexStreamStorage(Client client) {
        this.client = client;
    }

    /** Reads the metadata of the stream, or fails with a {@link ResourceNotFoundException} if the stream or the index does not exist. */
    @Override
    public void getMetadata(String streamId, ActionListener<StreamMetadata> listener) {
        // an index that does not exist is mapped to a stream that is not found
        ActionListener<StreamMetadata> mapped = listener.delegateResponse((l, e) -> {
            if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                // nothing was ever stored, so the stream is not there either
                l.onFailure(new ResourceNotFoundException(streamId));
            } else {
                l.onFailure(e);
            }
        });
        client.prepareGet(INDEX, streamId).setRouting(streamId).execute(mapped.delegateFailureAndWrap((l, get) -> {
            if (get.isExists() == false) {
                throw new ResourceNotFoundException(streamId);
            }
            Map<String, Object> source = get.getSourceAsMap();
            if (source.containsKey(STREAM_STATUS) == false) {
                // The pages of a stream are documents of the same index, with the id <stream id>_<seq>. An id like that can find a
                // page, which is not a stream: only the metadata document has a status.
                throw new ResourceNotFoundException(streamId);
            }
            l.onResponse(StreamMetadataDocument.fromSource(source));
        }));
    }

    /**
     * No pages are read from the index yet, so a read finds no rows.
     * <p>
     * Until they are, a stored stream that is complete and has rows is answered with no rows, {@code complete: false} and a
     * {@code next_offset} that does not move, at once. A client that reads on from {@code next_offset} until the result is complete
     * would not end. This is why the stream GET stays behind the feature flag for now.
     * <p>
     * TODO (follow-up, page read): the PR that reads the pages removes this. The feature flag must not be enabled before it is merged.
     */
    @Override
    public void getPages(String streamId, long offset, long rows, ActionListener<List<Page>> listener) {
        // TODO (follow-up, page read): read the pages of the stream from the index. Decode each with the transport version it was
        // stored with, trim the first one to start at the offset and the last one to end after rows, release the response of the read
        // after decoding, and wait for rows on the shard for up to the wait_timeout of the request.
        listener.onResponse(List.of());
    }

    @Override
    public void create(
        String streamId,
        TaskId taskId,
        Map<String, String> headers,
        List<ColumnInfo> columns,
        long expirationMillis,
        ZoneId zoneId,
        ActionListener<Void> listener
    ) {
        throw new UnsupportedOperationException("a stream is written by the SystemIndexStreamWriter of its query");
    }

    @Override
    public void extendTtl(String streamId, long expirationMillis, ActionListener<Void> listener) {
        throw new UnsupportedOperationException("a stream is written by the SystemIndexStreamWriter of its query");
    }

    @Override
    public void appendPage(String streamId, long offset, Page page, ActionListener<Void> listener) {
        // The page is not released: the caller keeps ownership of it, as nothing was taken.
        throw new UnsupportedOperationException("a stream is written by the SystemIndexStreamWriter of its query");
    }

    @Override
    public void markComplete(String streamId, boolean isPartial, long totalRows, long totalPages, ActionListener<Void> listener) {
        throw new UnsupportedOperationException("a stream is written by the SystemIndexStreamWriter of its query");
    }

    @Override
    public void markFailed(String streamId, Exception exception, ActionListener<Void> listener) {
        throw new UnsupportedOperationException("a stream is written by the SystemIndexStreamWriter of its query");
    }

    @Override
    public void delete(String streamId, ActionListener<Void> listener) {
        throw new UnsupportedOperationException("a stream is deleted by the delete of a stream, which does not use this storage yet");
    }
}
