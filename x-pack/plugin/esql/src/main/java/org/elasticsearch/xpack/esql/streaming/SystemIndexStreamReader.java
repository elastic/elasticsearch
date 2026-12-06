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

    /**
     * The metadata of a stream with the version of the document it was read from. The sequence number and primary term tell an exact
     * version of the document, so that a later write can be made conditional on the document not having changed since this read.
     */
    public record VersionedStreamMetadata(StreamMetadata metadata, long seqNo, long primaryTerm) {}

    /**
     * Completes with the metadata of the stream, or fails with a {@link ResourceNotFoundException} if none is stored. Use
     * {@link #findVersionedStreamMetadata} when a stream that is not stored is an expected answer.
     */
    public void getStreamMetadata(String streamId, ActionListener<StreamMetadata> listener) {
        findVersionedStreamMetadata(streamId, listener.delegateFailureAndWrap((l, found) -> {
            if (found == null) {
                l.onFailure(new ResourceNotFoundException(streamId));
            } else {
                l.onResponse(found.metadata());
            }
        }));
    }

    /**
     * Completes with the metadata of the stream and the version of its document, or with {@code null} if none is stored, which includes
     * that the stream index does not exist yet. A document that cannot be parsed fails the read.
     */
    public void findVersionedStreamMetadata(String streamId, ActionListener<VersionedStreamMetadata> listener) {
        client.prepareGet(INDEX, streamId).setRouting(streamId).execute(ActionListener.wrap(get -> {
            listener.onResponse(
                get.isExists()
                    ? new VersionedStreamMetadata(
                        StreamMetadataDocument.fromSource(get.getSourceAsMap()),
                        get.getSeqNo(),
                        get.getPrimaryTerm()
                    )
                    : null
            );
        }, e -> {
            if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                listener.onResponse(null);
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
