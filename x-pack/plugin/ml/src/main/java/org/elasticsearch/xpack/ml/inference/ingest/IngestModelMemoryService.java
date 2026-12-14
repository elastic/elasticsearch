/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.inference.ingest;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.ingest.IngestMetadata;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ml.action.GetTrainedModelsAction;
import org.elasticsearch.xpack.core.ml.inference.IngestModelMemoryProvider;
import org.elasticsearch.xpack.core.ml.inference.ModelAliasMetadata;
import org.elasticsearch.xpack.core.ml.inference.TrainedModelConfig;
import org.elasticsearch.xpack.core.ml.inference.TrainedModelType;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.inference.persistence.TrainedModelProvider;

import java.util.HashSet;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

/**
 * Master-only service that tracks JVM heap bytes required to load trained models referenced by ingest pipelines.
 */
public class IngestModelMemoryService implements ClusterStateListener, IngestModelMemoryProvider {

    private static final Logger logger = LogManager.getLogger(IngestModelMemoryService.class);

    static final TimeValue RESOLVED_MODEL_SIZE_REVALIDATE_INTERVAL = TimeValue.timeValueSeconds(30);

    private final TrainedModelProvider trainedModelProvider;
    private final ThreadPool threadPool;

    private final ConcurrentHashMap<ProjectId, Set<String>> referencedModelsByProject = new ConcurrentHashMap<>();
    /**
     * Resolved size and in-flight fetch of each tracked model. They live in one entry so that every transition (schedule, complete,
     * drop) is a single atomic {@code compute}; keeping them in separate collections leaves a window in which one says "fetch done"
     * and the other does not yet hold the size.
     */
    private final ConcurrentHashMap<String, ModelState> modelStates = new ConcurrentHashMap<>();
    private final AtomicLong fetchTokens = new AtomicLong();
    private final AtomicReference<HeapRequirement> cachedRequirement = new AtomicReference<>(new HeapRequirement(0L, true));
    private final AtomicBoolean initialized = new AtomicBoolean(false);
    private volatile TimeValue resolvedModelSizeRevalidateInterval = RESOLVED_MODEL_SIZE_REVALIDATE_INTERVAL;
    private volatile Scheduler.Cancellable revalidateCancellable;

    /**
     * @param size resolved heap bytes; empty until the first fetch succeeds
     * @param fetchToken identifies the in-flight fetch whose completion may update this entry, or {@link #NO_FETCH}. A completion
     *                   carrying another token belongs to a model that was dropped (and possibly re-added) and is ignored.
     * @param revalidatePending a revalidation was requested while a fetch was in flight and runs when that fetch completes
     */
    private record ModelState(OptionalLong size, long fetchToken, boolean revalidatePending) {

        static final long NO_FETCH = 0L;
        static final ModelState UNRESOLVED = new ModelState(OptionalLong.empty(), NO_FETCH, false);

        ModelState {
            assert fetchToken != NO_FETCH || revalidatePending == false : "revalidation can only be pending while a fetch is in flight";
        }

        boolean fetchInFlight() {
            return fetchToken != NO_FETCH;
        }

        boolean needsInitialFetch() {
            return size.isEmpty() && fetchInFlight() == false;
        }

        boolean needsRevalidation() {
            return size.isPresent() && size.getAsLong() > 0;
        }

        ModelState withSize(OptionalLong newSize) {
            return new ModelState(newSize, fetchToken, revalidatePending);
        }

        ModelState withFetch(long token) {
            return new ModelState(size, token, false);
        }

        ModelState withRevalidatePending() {
            return new ModelState(size, fetchToken, true);
        }

        ModelState withoutFetch(OptionalLong newSize) {
            return new ModelState(newSize, NO_FETCH, false);
        }
    }

    public IngestModelMemoryService(TrainedModelProvider trainedModelProvider, ThreadPool threadPool) {
        this.trainedModelProvider = trainedModelProvider;
        this.threadPool = threadPool;
    }

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        if (event.state().nodes().isLocalNodeElectedMaster() == false) {
            if (initialized.getAndSet(false)) {
                clearAllState();
            }
            return;
        }

        if (event.state().blocks().hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK)) {
            return;
        }

        if (initialized.compareAndSet(false, true)) {
            repopulateAllProjects(event.state());
            startPeriodicRevalidation();
            return;
        }

        handleRemovedProjects(event);
        handleAddedProjects(event);
        handleChangedProjects(event);
    }

    private void repopulateAllProjects(ClusterState state) {
        clearAllState();
        for (var project : state.metadata().projects().values()) {
            refreshProjectFromFullScan(project.id(), state);
        }
    }

    private void handleRemovedProjects(ClusterChangedEvent event) {
        for (ProjectId removed : event.projectDelta().removed()) {
            Set<String> removedModels = referencedModelsByProject.remove(removed);
            if (removedModels != null) {
                removedModels.forEach(this::reconcileGlobalAfterProjectDrop);
            }
        }
    }

    private void handleAddedProjects(ClusterChangedEvent event) {
        for (ProjectId added : event.projectDelta().added()) {
            if (ingestOrAliasRelevant(event, added)) {
                refreshProjectFromFullScan(added, event.state());
            }
        }
    }

    private void handleChangedProjects(ClusterChangedEvent event) {
        for (var project : event.state().metadata().projects().values()) {
            ProjectId projectId = project.id();
            if (event.projectDelta().added().contains(projectId)) {
                continue;
            }
            if (event.customMetadataChanged(projectId, IngestMetadata.TYPE)
                || event.customMetadataChanged(projectId, ModelAliasMetadata.NAME)) {
                refreshProjectFromFullScan(projectId, event.state());
            }
        }
    }

    @Override
    public HeapRequirement getRequiredHeapBytes() {
        return cachedRequirement.get();
    }

    private void clearAllState() {
        stopPeriodicRevalidation();
        referencedModelsByProject.clear();
        modelStates.clear();
        recomputeHeapRequirement();
    }

    private synchronized void startPeriodicRevalidation() {
        if (revalidateCancellable != null) {
            return;
        }
        TimeValue interval = resolvedModelSizeRevalidateInterval;
        if (interval == null || interval.millis() <= 0) {
            return;
        }
        try {
            revalidateCancellable = threadPool.scheduleWithFixedDelay(
                this::revalidateResolvedModelSizes,
                interval,
                threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME)
            );
        } catch (EsRejectedExecutionException e) {
            if (e.isExecutorShutdown() == false) {
                throw e;
            }
        }
    }

    private synchronized void stopPeriodicRevalidation() {
        if (revalidateCancellable != null && revalidateCancellable.isCancelled() == false) {
            revalidateCancellable.cancel();
            revalidateCancellable = null;
        }
    }

    private void revalidateResolvedModelSizes() {
        for (String modelId : modelStates.keySet()) {
            scheduleRevalidateIfNeeded(modelId);
        }
    }

    private synchronized void recomputeHeapRequirement() {
        long total = 0L;
        boolean exact = true;
        for (ModelState state : modelStates.values()) {
            OptionalLong size = state.size();
            if (size.isPresent()) {
                total += size.getAsLong();
            } else {
                exact = false;
            }
        }
        cachedRequirement.set(new HeapRequirement(total, exact));
    }

    private boolean ingestOrAliasRelevant(ClusterChangedEvent event, ProjectId projectId) {
        return event.customMetadataChanged(projectId, IngestMetadata.TYPE)
            || event.customMetadataChanged(projectId, ModelAliasMetadata.NAME)
            || event.previousState().metadata().projects().get(projectId) == null;
    }

    private void refreshProjectFromFullScan(ProjectId projectId, ClusterState state) {
        Set<String> nowReferenced = IngestPipelineModelReferences.resolveReferencedModelsForProject(state, projectId);
        Set<String> perProject = referencedModelsByProject.computeIfAbsent(projectId, k -> ConcurrentHashMap.newKeySet());
        Set<String> current = new HashSet<>(perProject);
        Set<String> added = Sets.difference(nowReferenced, current);
        Set<String> removed = Sets.difference(current, nowReferenced);
        for (String modelId : removed) {
            perProject.remove(modelId);
            reconcileGlobalAfterProjectDrop(modelId);
        }
        for (String modelId : added) {
            perProject.add(modelId);
            modelStates.putIfAbsent(modelId, ModelState.UNRESOLVED);
        }
        for (String modelId : nowReferenced) {
            scheduleFetchIfNeeded(modelId);
        }
        recomputeHeapRequirement();
    }

    private void reconcileGlobalAfterProjectDrop(String modelId) {
        boolean stillReferenced = referencedModelsByProject.values().stream().anyMatch(set -> set.contains(modelId));
        if (stillReferenced == false) {
            modelStates.remove(modelId);
            recomputeHeapRequirement();
        }
    }

    private void scheduleFetchIfNeeded(String modelId) {
        long token = fetchTokens.incrementAndGet();
        ModelState updated = modelStates.computeIfPresent(
            modelId,
            (id, state) -> state.needsInitialFetch() ? state.withFetch(token) : state
        );
        if (updated != null && updated.fetchToken() == token) {
            dispatchFetch(modelId, token, false);
        }
    }

    private void scheduleRevalidateIfNeeded(String modelId) {
        long token = fetchTokens.incrementAndGet();
        ModelState updated = modelStates.computeIfPresent(modelId, (id, state) -> {
            if (state.needsRevalidation() == false) {
                return state;
            }
            // Do not drop the request while a fetch is in flight: that fetch may be older than the change being revalidated.
            return state.fetchInFlight() ? state.withRevalidatePending() : state.withFetch(token);
        });
        if (updated != null && updated.fetchToken() == token) {
            dispatchFetch(modelId, token, true);
        }
    }

    private void dispatchFetch(String modelId, long token, boolean revalidate) {
        threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME)
            .execute(
                () -> trainedModelProvider.getTrainedModel(
                    modelId,
                    GetTrainedModelsAction.Includes.empty(),
                    null,
                    ActionListener.wrap(
                        config -> completeFetch(modelId, token, current -> storedSizeForConfig(config)),
                        e -> onFetchFailure(modelId, token, revalidate, e)
                    )
                )
            );
    }

    private void onFetchFailure(String modelId, long token, boolean revalidate, Exception e) {
        if (ExceptionsHelper.unwrapCause(e) instanceof ResourceNotFoundException) {
            // Inference endpoint, typo, deleted or permanently missing model: terminal zero ingest heap.
            logger.debug("Ingest model [{}] not found; treating heap contribution as 0: {}", modelId, e.getMessage());
            completeFetch(modelId, token, current -> OptionalLong.of(0L));
        } else {
            // Transient error: keep the last resolved size (an over-estimate is safe for autoscaling) or stay unresolved so
            // that the next ingest or alias change retries.
            logger.debug("Could not {} config for ingest model [{}]: {}", revalidate ? "revalidate" : "fetch", modelId, e.getMessage());
            completeFetch(modelId, token, UnaryOperator.identity());
        }
    }

    /**
     * Applies the outcome of the fetch identified by {@code token} and clears its in-flight marker in one atomic step.
     * Ignored when the model was dropped meanwhile, even if it was re-added and is now being fetched by a newer fetch.
     */
    private void completeFetch(String modelId, long token, UnaryOperator<OptionalLong> sizeUpdate) {
        long followUpToken = fetchTokens.incrementAndGet();
        ModelState updated = modelStates.computeIfPresent(modelId, (id, state) -> {
            if (state.fetchToken() != token) {
                return state;
            }
            if (isReferenced(id) == false) {
                return null;
            }
            OptionalLong newSize = sizeUpdate.apply(state.size());
            ModelState resolved = state.withoutFetch(newSize);
            return state.revalidatePending() && resolved.needsRevalidation() ? resolved.withFetch(followUpToken) : resolved;
        });
        recomputeHeapRequirement();
        if (updated != null && updated.fetchToken() == followUpToken) {
            dispatchFetch(modelId, followUpToken, true);
        }
    }

    private boolean isReferenced(String modelId) {
        return referencedModelsByProject.values().stream().anyMatch(set -> set.contains(modelId));
    }

    private void propagateModelSize(String modelId, OptionalLong size) {
        modelStates.computeIfPresent(modelId, (id, state) -> isReferenced(id) ? state.withSize(size) : null);
        recomputeHeapRequirement();
    }

    private static OptionalLong storedSizeForConfig(TrainedModelConfig config) {
        TrainedModelType modelType = config.getModelType();
        if (modelType == TrainedModelType.PYTORCH) {
            return OptionalLong.of(0L);
        }
        return OptionalLong.of(config.getModelSize());
    }

    // Visible for tests
    OptionalLong getGlobalModelSizeForTests(String modelId) {
        ModelState state = modelStates.get(modelId);
        return state == null ? null : state.size();
    }

    boolean isTrackingModelForProjectForTests(ProjectId projectId, String modelId) {
        return referencedModelsByProject.getOrDefault(projectId, Set.of()).contains(modelId);
    }

    void propagateModelSizeForTests(String modelId, OptionalLong size) {
        propagateModelSize(modelId, size);
    }

    boolean isFetchScheduledForTests(String modelId) {
        ModelState state = modelStates.get(modelId);
        return state != null && state.fetchInFlight();
    }

    boolean hasScheduledFetchesForTests() {
        return modelStates.values().stream().anyMatch(ModelState::fetchInFlight);
    }

    void setResolvedModelSizeRevalidateIntervalForTests(TimeValue interval) {
        this.resolvedModelSizeRevalidateInterval = interval;
    }

    void revalidateResolvedModelSizesForTests() {
        revalidateResolvedModelSizes();
    }
}
