/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.esql.action.EsqlStreamGetResultAction;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.InMemoryStreamStore;
import org.elasticsearch.xpack.esql.streaming.NoopStreamStore;
import org.elasticsearch.xpack.esql.streaming.StoredStreamPageProducer;
import org.elasticsearch.xpack.esql.streaming.StreamSearchSecurity;
import org.elasticsearch.xpack.esql.streaming.StreamStorage;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamStorage;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;

/**
 * Reads a stored stream result on the node that receives the request, the counterpart of {@code TransportEsqlAsyncGetResultsAction}.
 * <p>
 * Unlike the async action it never forwards the request to another node: the result is read from the {@link StreamStorage}, not from
 * the memory of the node that runs the query.
 * <p>
 * The request carries a stream id and no indices, so this action checks that the stream exists, has not expired and belongs to the
 * caller before anything is read, see {@link StreamSearchSecurity}. The pages are not returned: a {@link StoredStreamPageProducer}
 * publishes them to the result stream listener of the request, which writes the response, as for {@code POST /_query/stream}. The
 * action completes when everything is published, whether or not the client has read it yet.
 */
public class TransportEsqlStreamGetResultsAction extends TransportAction<GetStreamResultRequest, ActionResponse.Empty> {

    private final Client client;
    private final ProjectResolver projectResolver;
    private final StreamSearchSecurity security;

    @Inject
    public TransportEsqlStreamGetResultsAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ClusterService clusterService,
        ThreadPool threadPool,
        Client client,
        ProjectResolver projectResolver
    ) {
        super(EsqlStreamGetResultAction.NAME, actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = client;
        this.projectResolver = projectResolver;
        this.security = new StreamSearchSecurity(new SecurityContext(clusterService.getSettings(), threadPool.getThreadContext()));
    }

    /**
     * The storage the streams of a project are read from. It is the system index storage when streams are stored, which is behind a
     * feature flag, and otherwise a {@link NoopStreamStore}, which knows no stream: every stream is then not found. Tests override it
     * to read from an {@link InMemoryStreamStore}.
     * <p>
     * It is asked for with every request, not once when the action is created: the project is the one of the request, and there is no
     * request, and so no project, when the node creates the action.
     */
    protected StreamStorage streamStorage(ProjectId projectId) {
        if (EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled()) {
            return new SystemIndexStreamStorage(new OriginSettingClient(client.projectClient(projectId), ESQL_ORIGIN));
        }
        return NoopStreamStore.INSTANCE;
    }

    @Override
    protected void doExecute(Task task, GetStreamResultRequest request, ActionListener<ActionResponse.Empty> listener) {
        StreamStorage storage = streamStorage(projectResolver.getProjectId());
        // The stream is looked up first, so an unknown stream is a 404 for every request, whoever makes it and however.
        security.findStream(storage, request.streamId(), System.currentTimeMillis(), listener.delegateFailureAndWrap((l, metadata) -> {
            if (request.resultStreamListener() == null) {
                // the pages go to this listener, so a request without one has nobody to write the response
                throw new IllegalStateException("[resultStreamListener] is required to read a stream");
            }
            new StoredStreamPageProducer((CancellableTask) task, request, metadata, storage, l).start();
        }));
    }
}
