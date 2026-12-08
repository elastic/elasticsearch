/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockFactoryProvider;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.esql.action.EsqlStreamGetResultAction;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.StoredStreamPageProducer;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
import org.elasticsearch.xpack.esql.streaming.StreamSearchSecurity;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamReader;

/**
 * Reads a stored stream result on the node that receives the request, the counterpart of {@code TransportEsqlAsyncGetResultsAction}.
 * Unlike the async action it never forwards the request to another node: the result is read from the stream index, not from the memory of
 * the node that ran the query.
 * <p>
 * The request carries only a stream id, so the action first reads the metadata of the stream and checks that the stream exists, has not
 * expired and belongs to the caller, see {@link #findStream}. Only then does a {@link StoredStreamPageProducer} read the pages and
 * publish them to the result stream listener of the request, which writes the response, as for {@code POST /_query/stream}. The action
 * completes when everything is published.
 * <p>
 * Streams are stored behind a feature flag: on a node that has it off, every stream is not found.
 * <p>
 * TODO (follow-up): on a cluster with security the request does not get here. {@code RBACEngine} does not know the action as one that
 *  carries no indices, as it knows the async GET, and fails the request. The action has to be added to
 *  {@code RBACEngine#isAsyncRelatedAction}.
 */
public class TransportEsqlStreamGetResultsAction extends TransportAction<GetStreamResultRequest, ActionResponse.Empty> {

    private static final Logger logger = LogManager.getLogger(TransportEsqlStreamGetResultsAction.class);

    private final Client client;
    private final ProjectResolver projectResolver;
    private final BlockFactory blockFactory;
    private final StreamSearchSecurity security;

    @Inject
    public TransportEsqlStreamGetResultsAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ClusterService clusterService,
        ThreadPool threadPool,
        Client client,
        ProjectResolver projectResolver,
        BlockFactoryProvider blockFactoryProvider
    ) {
        super(EsqlStreamGetResultAction.NAME, actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = client;
        this.projectResolver = projectResolver;
        this.blockFactory = blockFactoryProvider.blockFactory();
        this.security = new StreamSearchSecurity(new SecurityContext(clusterService.getSettings(), threadPool.getThreadContext()), client);
    }

    @Override
    protected void doExecute(Task task, GetStreamResultRequest request, ActionListener<ActionResponse.Empty> listener) {
        if (EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled() == false) {
            listener.onFailure(new ResourceNotFoundException(request.streamId()));
            return;
        }
        SystemIndexStreamReader reader = new SystemIndexStreamReader(
            EsqlStreamResultsIndexDescriptor.createSystemIndexClient(client, projectResolver.getProjectId())
        );
        findStream(reader, request.streamId(), listener.delegateFailureAndWrap((l, metadata) -> {
            if (request.resultStreamListener() == null) {
                throw new IllegalStateException("[resultStreamListener] is required to read a stream");
            }
            new StoredStreamPageProducer((CancellableTask) task, request, metadata, reader, blockFactory, l).start();
        }));
    }

    /**
     * Reads the metadata of the stream and passes it on if the stream exists, has not expired and was created by a user the current user
     * may access, see {@link StreamSearchSecurity}. Otherwise it fails with the same {@link ResourceNotFoundException} in every case, so
     * a caller cannot tell an unknown stream from one that has expired or belongs to someone else. Any other failure is passed on.
     * <p>
     * The "not found" of the reader is logged at debug before it is replaced: it is also what the reader reports when the stream index
     * does not exist, which the client must not be told but whoever runs the cluster may need to know.
     */
    private void findStream(SystemIndexStreamReader reader, String id, ActionListener<StreamMetadata> listener) {
        ActionListener<StreamMetadata> uniform = listener.delegateResponse((l, e) -> {
            if (ExceptionsHelper.status(e) == RestStatus.NOT_FOUND) {
                logger.debug(() -> Strings.format("stream [%s] was not found", id), e);
                l.onFailure(new ResourceNotFoundException(id));
            } else {
                l.onFailure(e);
            }
        });
        long nowMillis = System.currentTimeMillis();
        reader.getStreamMetadata(
            id,
            uniform.delegateFailureAndWrap((l, metadata) -> l.onResponse(security.getStreamAndCheckAuthentication(id, metadata, nowMillis)))
        );
    }
}
