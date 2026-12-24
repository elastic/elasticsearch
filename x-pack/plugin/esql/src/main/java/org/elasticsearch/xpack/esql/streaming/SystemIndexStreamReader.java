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
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;

public class SystemIndexStreamReader {

    private final Client client;

    /**
     * @param client configured with esql origin using EsqlStreamResultsIndexDescriptor#createSystemIndexClient
     */
    public SystemIndexStreamReader(Client client) {
        this.client = client;
    }

    /** The metadata of a stream and the version of the document it was read from, for a write that depends on that read. */
    public record StoredStream(StreamMetadata metadata, long seqNo, long primaryTerm) {}

    public void getStreamMetadata(String streamId, ActionListener<StreamMetadata> listener) {
        getStoredStream(streamId, listener.map(StoredStream::metadata));
    }

    public void getStoredStream(String streamId, ActionListener<StoredStream> listener) {
        client.prepareGet(INDEX, streamId).setRouting(streamId).execute(ActionListener.wrap(get -> {
            if (get.isExists() == false) {
                throw new ResourceNotFoundException(streamId);
            }
            StreamMetadata metadata = StreamMetadataDocument.fromSource(get.getSourceAsMap());
            if (metadata == null) {
                // The pages of a stream are documents of the same index, with the id <stream id>_<seq>. An id like that can find a
                // page, which is not a stream.
                throw new ResourceNotFoundException(streamId);
            }
            listener.onResponse(new StoredStream(metadata, get.getSeqNo(), get.getPrimaryTerm()));
        }, e -> {
            if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                listener.onFailure(new ResourceNotFoundException(streamId));
            } else {
                listener.onFailure(e);
            }
        }));
    }

    /**
     * Reads pages of a stream, refreshing the stream index if the stream is still running, see
     * {@link TransportReadStreamPagesAction}.
     * <p>
     * Call this after {@link #getStreamMetadata}, which is a realtime read. Without it a page read cannot tell a missing stream, a
     * running stream and a finished stream apart, as all of them look like a read without pages.
     */
    public void getStreamPages(
        TransportReadStreamPagesAction.Request request,
        ActionListener<TransportReadStreamPagesAction.Response> listener
    ) {
        client.execute(TransportReadStreamPagesAction.TYPE, request, listener);
    }
}
