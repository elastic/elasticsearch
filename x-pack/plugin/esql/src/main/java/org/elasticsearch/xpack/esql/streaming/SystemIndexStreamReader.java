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

    /** The metadata of a stream and the version of the document that holds it, for a write that must not replace a newer one. */
    record StoredStream(StreamMetadata metadata, long seqNo, long primaryTerm) {}

    public void getStreamMetadata(String streamId, ActionListener<StreamMetadata> listener) {
        getStoredStream(streamId, listener.map(StoredStream::metadata));
    }

    void getStoredStream(String streamId, ActionListener<StoredStream> listener) {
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

    public void getStreamPages(
        TransportReadStreamPagesAction.Request request,
        ActionListener<TransportReadStreamPagesAction.Response> listener
    ) {
        client.execute(TransportReadStreamPagesAction.TYPE, request, listener);
    }
}
