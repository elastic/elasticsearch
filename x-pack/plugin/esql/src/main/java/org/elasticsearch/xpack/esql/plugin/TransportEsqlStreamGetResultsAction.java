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
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockFactoryProvider;
import org.elasticsearch.injection.guice.Inject;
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

import java.util.List;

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
 * On a cluster with security the request carries no indices for {@code RBACEngine} to authorize. The engine only checks that the caller
 * has the privilege for the action on some index, see {@code RBACEngine#isStreamRelatedAction}, and the check above decides whether
 * the caller may read this stream.
 */
public class TransportEsqlStreamGetResultsAction extends TransportAction<GetStreamResultRequest, ActionResponse.Empty> {

    /** Cluster-wide cap on the number of rows in one batch of pages read from a stored result. */
    public static final Setting<Integer> STREAM_MAX_BATCH_ROWS_SETTING = Setting.intSetting(
        "esql.stream.max_batch_rows",
        1000,
        1,
        10_000,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /** Cluster-wide cap on the bytes in one batch of pages read from a stored result. */
    public static final Setting<ByteSizeValue> STREAM_MAX_BATCH_BYTES_SETTING = Setting.byteSizeSetting(
        "esql.stream.max_batch_bytes",
        ByteSizeValue.ofMb(1),
        ByteSizeValue.ofBytes(1),
        ByteSizeValue.ofMb(16),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /** Gate the settings behind {@link EsqlStreamResultsIndexDescriptor#FEATURE_FLAG} */
    public static List<Setting<?>> settings() {
        return settings(EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
    }

    static List<Setting<?>> settings(boolean resultsStored) {
        return resultsStored ? List.of(STREAM_MAX_BATCH_ROWS_SETTING, STREAM_MAX_BATCH_BYTES_SETTING) : List.of();
    }

    private final TransportService transportService;
    private final ThreadPool threadPool;
    private final Client client;
    private final ProjectResolver projectResolver;
    private final BlockFactory blockFactory;
    private final StreamSearchSecurity security;
    /** The current values of the batch settings. A change applies to the reads that start after it. */
    private volatile int maxBatchRows;
    private volatile long maxBatchBytes;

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
        this.transportService = transportService;
        this.threadPool = threadPool;
        this.client = client;
        this.projectResolver = projectResolver;
        this.blockFactory = blockFactoryProvider.blockFactory();
        this.security = new StreamSearchSecurity(new SecurityContext(clusterService.getSettings(), threadPool.getThreadContext()), client);
        ClusterSettings clusterSettings = clusterService.getClusterSettings();
        clusterSettings.initializeAndWatchIfRegistered(STREAM_MAX_BATCH_ROWS_SETTING, v -> maxBatchRows = v);
        clusterSettings.initializeAndWatchIfRegistered(STREAM_MAX_BATCH_BYTES_SETTING, v -> maxBatchBytes = v.getBytes());
    }

    @Override
    protected void doExecute(Task task, GetStreamResultRequest request, ActionListener<ActionResponse.Empty> actionListener) {
        ActionListener<ActionResponse.Empty> listener = actionListener.delegateResponse((l, e) -> {
            if (request.streamSubscriber() != null) {
                request.streamSubscriber().failBeforeStart(null, e, l);
            } else {
                l.onFailure(e);
            }
        });
        if (EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled() == false) {
            listener.onFailure(new ResourceNotFoundException(request.streamId()));
            return;
        }
        if (request.streamSubscriber() == null) {
            throw new IllegalStateException("[streamListener] is required to read a stream");
        }
        SystemIndexStreamReader reader = new SystemIndexStreamReader(
            new ParentTaskAssigningClient(
                EsqlStreamResultsIndexDescriptor.createSystemIndexClient(client, projectResolver.getProjectId()),
                transportService.getLocalNode(),
                task
            )
        );
        // the limits only apply to reads of data pages, not to the lookup of the stream: they are fixed once the producer is created
        findStream(reader, request.streamId(), listener.delegateFailureAndWrap((l, metadata) -> {
            new StoredStreamPageProducer(
                (CancellableTask) task,
                request,
                metadata,
                reader,
                blockFactory,
                l,
                maxBatchRows,
                maxBatchBytes,
                threadPool::relativeTimeInMillis
            ).start();
        }));
    }

    /**
     * Reads the metadata of the stream and passes it on if the stream exists, has not expired and was created by a user the current user
     * may access, see {@link StreamSearchSecurity}. Otherwise it fails with the same {@link ResourceNotFoundException} in every case, so
     * a caller cannot tell an unknown stream from one that has expired or belongs to someone else. Any other failure is passed on.
     */
    private void findStream(SystemIndexStreamReader reader, String id, ActionListener<StreamMetadata> listener) {
        ActionListener<StreamMetadata> uniform = listener.delegateResponse((l, e) -> {
            if (ExceptionsHelper.status(e) == RestStatus.NOT_FOUND) {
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
