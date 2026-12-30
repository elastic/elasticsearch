/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.dataset;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.DestructiveOperations;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.support.master.AcknowledgedTransportMasterNodeProjectAction;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.util.Arrays;
import java.util.List;

public class TransportCloseDatasetAction extends AcknowledgedTransportMasterNodeProjectAction<CloseDatasetAction.Request> {
    private final DatasetService datasetService;
    private final DatasetResolutionService datasetResolutionService;
    private final DestructiveOperations destructiveOperations;

    @Inject
    public TransportCloseDatasetAction(
        TransportService transportService,
        ClusterService clusterService,
        ThreadPool threadPool,
        ActionFilters actionFilters,
        DatasetService datasetService,
        ProjectResolver projectResolver,
        IndexNameExpressionResolver indexNameExpressionResolver,
        DestructiveOperations destructiveOperations
    ) {
        super(
            CloseDatasetAction.NAME,
            transportService,
            clusterService,
            threadPool,
            actionFilters,
            CloseDatasetAction.Request::new,
            projectResolver,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        this.datasetService = datasetService;
        this.datasetResolutionService = new DatasetResolutionService(indexNameExpressionResolver);
        this.destructiveOperations = destructiveOperations;
    }

    /**
     * Closing every dataset with one wildcard takes them all out of service, so it follows {@code action.destructive_requires_name}
     * like closing an index and deleting a dataset do. The check is on the names the caller sent: under security the request names
     * are already expanded when this runs.
     */
    @Override
    protected void doExecute(Task task, CloseDatasetAction.Request request, ActionListener<AcknowledgedResponse> listener) {
        try {
            destructiveOperations.failDestructive(request.requestedNames());
        } catch (IllegalArgumentException e) {
            // A refused change is counted as rejected, like a missing name. The service records the others, and is not reached here.
            datasetService.recordRejected(null, e);
            listener.onFailure(e);
            return;
        }
        super.doExecute(task, request, listener);
    }

    @Override
    protected void masterOperation(
        Task task,
        CloseDatasetAction.Request request,
        ProjectState state,
        ActionListener<AcknowledgedResponse> listener
    ) {
        // Resolve to datasets only: `resolveDatasets` is additive, so a wildcard expands across the whole
        // namespace; index names must not reach the registry. Explicit names must still resolve to datasets;
        // missing, hidden, or co-resident foreign resources are reported as not-found.
        final DatasetResolutionService.DatasetResolutionResult result;
        try {
            result = datasetResolutionService.resolveDatasets(
                state,
                request.indices(),
                request.indicesOptions(),
                request.getResolvedIndexExpressions()
            );
        } catch (IndexNotFoundException e) {
            final String missing = e.getIndex() != null ? e.getIndex().getName() : String.join(",", request.names());
            ResourceNotFoundException notFound = new ResourceNotFoundException("dataset [{}] not found", missing);
            datasetService.recordRejected(null, notFound);
            listener.onFailure(notFound);
            return;
        }
        if (result.datasets().length == 0) {
            listener.onResponse(AcknowledgedResponse.TRUE);
            return;
        }
        final List<String> datasetNames = Arrays.stream(result.datasets()).map(Dataset::name).toList();
        datasetService.setDatasetsEnabled(
            state.projectId(),
            request.masterNodeTimeout(),
            request.ackTimeout(),
            datasetNames,
            false,
            listener
        );
    }

    @Override
    protected ClusterBlockException checkBlock(CloseDatasetAction.Request request, ProjectState state) {
        return state.blocks().globalBlockedException(state.projectId(), ClusterBlockLevel.METADATA_WRITE);
    }
}
