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

import java.util.Map;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.METADATA_SEQ;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;

public class SystemIndexStreamReader {

    private final Client client;

    /**
     * @param client configured with esql origin using EsqlStreamResultsIndexDescriptor#createSystemIndexClient
     */
    public SystemIndexStreamReader(Client client) {
        this.client = client;
    }

    /**
     * Reads the metadata of the stream with a realtime get, so a status written a moment ago is seen without waiting for a refresh.
     * Fails with a {@link ResourceNotFoundException} if the stream or the index does not exist.
     */
    public void getStreamMetadata(String streamId, ActionListener<StreamMetadata> listener) {
        client.prepareGet(INDEX, streamId).setRouting(streamId).execute(ActionListener.wrap(get -> {
            if (get.isExists() == false) {
                throw new ResourceNotFoundException(streamId);
            }
            Map<String, Object> source = get.getSourceAsMap();
            if ((source.get(PAGE_SEQ_FIELD) instanceof Number seq && seq.longValue() == METADATA_SEQ) == false) {
                // The pages of a stream are documents of the same index, with the id <stream id>_<seq>. An id like that can find a
                // page, which is not a stream: only the metadata document has the sequence number of the metadata.
                throw new ResourceNotFoundException(streamId);
            }
            listener.onResponse(StreamMetadataDocument.fromSource(source));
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
