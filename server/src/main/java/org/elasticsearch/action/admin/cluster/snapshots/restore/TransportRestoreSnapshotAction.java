/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.cluster.snapshots.restore;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.master.TransportMasterNodeAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.snapshots.RestoreService;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executor;

import static org.elasticsearch.snapshots.SnapshotsService.NO_FEATURE_STATES_VALUE;

/**
 * Transport action for restore snapshot operation
 */
public class TransportRestoreSnapshotAction extends TransportMasterNodeAction<RestoreSnapshotRequest, RestoreSnapshotResponse> {
    public static final ActionType<RestoreSnapshotResponse> TYPE = new ActionType<>("cluster:admin/snapshot/restore");
    private final RestoreService restoreService;
    private final ProjectResolver projectResolver;
    private final SystemIndices systemIndices;
    private final Executor snapshotMetaExecutor;

    @Inject
    public TransportRestoreSnapshotAction(
        TransportService transportService,
        ClusterService clusterService,
        ThreadPool threadPool,
        RestoreService restoreService,
        ActionFilters actionFilters,
        ProjectResolver projectResolver,
        SystemIndices systemIndices
    ) {
        super(
            TYPE.name(),
            transportService,
            clusterService,
            threadPool,
            actionFilters,
            RestoreSnapshotRequest::new,
            RestoreSnapshotResponse::new,
            threadPool.executor(ThreadPool.Names.SNAPSHOT_META)
        );
        this.restoreService = restoreService;
        this.projectResolver = projectResolver;
        this.systemIndices = systemIndices;
        this.snapshotMetaExecutor = threadPool.executor(ThreadPool.Names.SNAPSHOT_META);
    }

    @Override
    protected ClusterBlockException checkBlock(RestoreSnapshotRequest request, ClusterState state) {
        // Restoring a snapshot might change the global state and create/change an index,
        // so we need to check for METADATA_WRITE and WRITE blocks
        ClusterBlockException blockException = state.blocks()
            .globalBlockedException(projectResolver.getProjectId(), ClusterBlockLevel.METADATA_WRITE);
        if (blockException != null) {
            return blockException;
        }
        return state.blocks().globalBlockedException(ClusterBlockLevel.WRITE);

    }

    @Override
    protected void masterOperation(
        Task task,
        final RestoreSnapshotRequest request,
        final ClusterState state,
        final ActionListener<RestoreSnapshotResponse> listener
    ) {
        final Collection<SystemIndices.Feature> features = requestedFeatureStates(request, systemIndices);
        if (features.isEmpty()) {
            restore(request, listener);
        } else {
            authorizeFeatureStates(
                features.stream().map(SystemIndices.Feature::getRestoreAuthorizationHandler).iterator(),
                snapshotMetaExecutor,
                listener.delegateFailureAndWrap((l, ignored) -> restore(request, l))
            );
        }
    }

    /**
     * Runs the hooks one at a time, each from the previous hook's callback, and then completes the listener on {@code executor}. This
     * keeps response headers that a hook adds, such as deprecation warnings, in the context the restore runs in. Hooks may complete on
     * any thread, so the listener is completed on the {@code snapshot_meta} pool that {@link RestoreService} requires.
     */
    static void authorizeFeatureStates(
        Iterator<SystemIndices.Feature.RestoreAuthorizationHandler> handlers,
        Executor executor,
        ActionListener<Void> listener
    ) {
        if (handlers.hasNext() == false) {
            executor.execute(ActionRunnable.run(listener, () -> {}));
            return;
        }
        final SystemIndices.Feature.RestoreAuthorizationHandler handler = handlers.next();
        ActionListener.run(
            ActionListener.notifyOnce(listener.<Void>delegateFailureAndWrap((l, ignored) -> authorizeFeatureStates(handlers, executor, l))),
            handler::authorizeFeatureStateRestore
        );
    }

    /**
     * The features whose state the request may restore, decided from the request alone so the decision does not depend on the snapshot's
     * contents. With {@code include_global_state} and no explicit feature states this is every installed feature, even those absent from
     * the snapshot, which {@link RestoreService} would skip. Unknown feature names are left for {@link RestoreService} to reject.
     */
    static Collection<SystemIndices.Feature> requestedFeatureStates(RestoreSnapshotRequest request, SystemIndices systemIndices) {
        final String[] featureStates = request.featureStates();
        if (featureStates == null || featureStates.length == 0) {
            return request.includeGlobalState() ? systemIndices.getFeatures() : List.of();
        }
        if (featureStates.length == 1 && NO_FEATURE_STATES_VALUE.equalsIgnoreCase(featureStates[0])) {
            return List.of();
        }
        return Arrays.stream(featureStates).distinct().map(systemIndices::getFeature).filter(Objects::nonNull).toList();
    }

    private void restore(RestoreSnapshotRequest request, ActionListener<RestoreSnapshotResponse> listener) {
        restoreService.restoreSnapshot(
            projectResolver.getProjectId(),
            request,
            listener.delegateFailure((delegatedListener, restoreCompletionResponse) -> {
                if (restoreCompletionResponse.restoreInfo() == null && request.waitForCompletion()) {
                    RestoreClusterStateListener.createAndRegisterListener(
                        clusterService,
                        restoreCompletionResponse,
                        delegatedListener,
                        threadPool.getThreadContext()
                    );
                } else {
                    delegatedListener.onResponse(new RestoreSnapshotResponse(restoreCompletionResponse.restoreInfo()));
                }
            })
        );
    }
}
