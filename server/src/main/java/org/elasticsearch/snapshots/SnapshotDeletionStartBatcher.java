/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.snapshots;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateTaskExecutor;
import org.elasticsearch.cluster.ClusterStateTaskListener;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.SnapshotDeletionsInProgress;
import org.elasticsearch.cluster.SnapshotsInProgress;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.MasterServiceTaskQueue;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.repositories.ProjectRepo;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.Repository;
import org.elasticsearch.repositories.RepositoryData;
import org.elasticsearch.repositories.RepositoryDataMasterServiceCache;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

import static org.elasticsearch.repositories.ProjectRepo.projectRepoString;

/**
 * Looks after starting snapshot deletions: each request becomes a task in a {@link MasterServiceTaskQueue}, which the master service
 * batches up for us, and the task executor then folds all the requests for each repository in the batch into a single update of the
 * {@link SnapshotsInProgress} and {@link SnapshotDeletionsInProgress}.
 * <p>
 * The cluster state update depends on the latest {@link RepositoryData}, so each task holds a claim on the shared
 * {@link RepositoryDataMasterServiceCache} from the time it is submitted until it is completed. If the cached data turns out to be stale
 * when the batch executes then the affected tasks are resubmitted with a fresh claim.
 */
final class SnapshotDeletionStartBatcher {

    private static final Logger logger = LogManager.getLogger(SnapshotDeletionStartBatcher.class);

    private static final String QUEUE_NAME = "snapshot-deletion-start";

    private final RepositoriesService repositoriesService;
    private final ThreadPool threadPool;
    private final RepositoryDataMasterServiceCache repositoryDataMasterServiceCache;
    private final Consumer<Snapshot> notifyAbortedByDeletion;
    private final SnapshotsService.RepositoryDataWriteTaskRunner repositoryDataWriteTaskRunner;
    private final ItemCompletionHandler subscribeToPendingDelete;
    private final MasterServiceTaskQueue<DeletionTask> taskQueue;
    private final RestoreSourceProtection restoreSourceProtection;

    /**
     * @param repositoriesService              The {@link RepositoriesService}, needed because the underlying {@link Repository} instance
     *                                         may change from time to time as settings are updated etc.
     * @param clusterService                   The {@link ClusterService} used to construct the task queue.
     * @param threadPool                       The {@link ThreadPool}, used as a time source.
     * @param repositoryDataMasterServiceCache Supplies the {@link RepositoryData} on which each batch of deletions is based.
     * @param notifyAbortedByDeletion          Callback invoked after successfully updating the cluster state where the cluster state update
     *                                         has aborted a running snapshot before that snapshot wrote any data to the repository (i.e.
     *                                         while all shards were in state {@link SnapshotsInProgress.ShardState#QUEUED}). Such snapshots
     *                                         need no actual deletion to occur, and therefore need not even be finalized: they are simply
     *                                         removed from the cluster state, and any listeners waiting for the completion of the snapshot
     *                                         are immediately notified of the failure.
     * @param repositoryDataWriteTaskRunner    Callback invoked after successfully updating the cluster state to make snapshot finalizations
     *                                         or deletions ready to run, to ensure that repository writes are processed.
     * @param subscribeToPendingDelete         Callback invoked after successfully updating the cluster state to reflect the requested
     *                                         aborts, to subscribe all the listeners submitted to {@link #startDeletion} to wait for a
     *                                         particular {@link SnapshotDeletionsInProgress.Entry} to complete.
     * @param restoreSourceProtection          Consulted alongside {@link RestoreInProgress} to determine which snapshots are still the
     *                                         source of a restore and therefore cannot be deleted. {@link RestoreSourceProtection#NOOP}
     *                                         leaves {@link RestoreInProgress} as the only such evidence.
     */
    SnapshotDeletionStartBatcher(
        RepositoriesService repositoriesService,
        ClusterService clusterService,
        ThreadPool threadPool,
        RepositoryDataMasterServiceCache repositoryDataMasterServiceCache,
        Consumer<Snapshot> notifyAbortedByDeletion,
        SnapshotsService.RepositoryDataWriteTaskRunner repositoryDataWriteTaskRunner,
        ItemCompletionHandler subscribeToPendingDelete,
        RestoreSourceProtection restoreSourceProtection
    ) {
        this.repositoriesService = repositoriesService;
        this.threadPool = threadPool;
        this.repositoryDataMasterServiceCache = repositoryDataMasterServiceCache;
        this.notifyAbortedByDeletion = notifyAbortedByDeletion;
        this.repositoryDataWriteTaskRunner = repositoryDataWriteTaskRunner;
        this.subscribeToPendingDelete = subscribeToPendingDelete;
        this.taskQueue = clusterService.createTaskQueue(QUEUE_NAME, Priority.NORMAL, new Executor());
        this.restoreSourceProtection = Objects.requireNonNull(restoreSourceProtection);
    }

    /**
     * A single snapshot deletion request, to be added to the cluster state's {@link SnapshotDeletionsInProgress}.
     */
    private static final class DeletionTask implements ClusterStateTaskListener {

        final ProjectId projectId;
        final String repositoryName;

        /**
         * Snapshot names and patterns from the original request.
         */
        final String[] snapshots;

        /**
         * Whether to notify the listener after updating the cluster state to start the deletion, or to wait for the deletion to complete.
         */
        final boolean waitForCompletion;

        /**
         * The master-node timeout from the original request, which only bounds the time spent waiting in the queue.
         */
        final TimeValue timeout;

        /**
         * Claim on the {@link RepositoryData} for the repository, released when the task completes or fails.
         */
        final RepositoryDataMasterServiceCache.Reference repositoryDataRef;

        /**
         * Listener to be completed by success or timeout or other failure.
         */
        final ActionListener<Void> listener;

        /**
         * Callback to run when the task is processed; set during execution of the batch of tasks
         */
        @Nullable // if the item has not been resolved yet
        ItemCompletionHandler itemCompletionHandler;

        /**
         * If the item targets only snapshots that are already targetted by a STARTED deletion on this repository, it should be subscribed
         * to this UUID rather than the one that the batch creates.
         */
        @Nullable
        String startedDeletionUuid;

        DeletionTask(
            ProjectId projectId,
            String repositoryName,
            String[] snapshots,
            boolean waitForCompletion,
            TimeValue timeout,
            RepositoryDataMasterServiceCache.Reference repositoryDataRef,
            ActionListener<Void> listener
        ) {
            this.projectId = projectId;
            this.repositoryName = repositoryName;
            this.snapshots = snapshots;
            this.waitForCompletion = waitForCompletion;
            this.timeout = timeout;
            this.repositoryDataRef = repositoryDataRef;
            this.listener = listener;
        }

        @Override
        public void onFailure(Exception e) {
            try (repositoryDataRef) {
                listener.onFailure(e);
            }
        }

        @Override
        public String toString() {
            return "DeletionTask{repository="
                + projectRepoString(projectId, repositoryName)
                + ", snapshots="
                + Arrays.toString(snapshots)
                + ", waitForCompletion="
                + waitForCompletion
                + '}';
        }
    }

    /**
     * Adjust the cluster state to (effectively) enqueue some snapshot deletions and then (if possible) process them.
     * <p>
     * "Effectively" because deletion of a not-started-yet snapshot just drops it from the {@link SnapshotsInProgress} straight away.
     * We only create a {@link SnapshotDeletionsInProgress} entry if there's snapshots that need to be cleaned up.
     * <p>
     * "If possible" because deletions only run when there's no snapshots being taken - otherwise, the {@link SnapshotDeletionsInProgress}
     * entry is left in state {@link SnapshotDeletionsInProgress.State#WAITING} and will be picked up when a snapshot finalization
     * removes the last entry from {@link SnapshotsInProgress}.
     *
     * @param timeout bounds the time the start-deletion task spends on the master-service queue. Note that starting the deletion may
     *                involve other delays, including other waits to execute cluster state updates, and this timeout does not apply to
     *                those tasks.
     */
    void startDeletion(
        ProjectId projectId,
        String repositoryName,
        String[] snapshots,
        boolean waitForCompletion,
        TimeValue timeout,
        ActionListener<Void> listener
    ) {
        logger.trace("startDeletion[{}]", Arrays.toString(snapshots));
        final Repository repository;
        try {
            repository = repositoriesService.repository(projectId, repositoryName);
            if (RepositoriesService.isReadOnly(repository.getMetadata().settings())) {
                throw new IllegalArgumentException("[" + repositoryName + "] repository is readonly");
            }
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }

        repositoryDataMasterServiceCache.acquire(
            repository,
            EsExecutors.DIRECT_EXECUTOR_SERVICE, // Listener is lightweight, only submits a cluster state update task, no need to fork
            listener.delegateFailureAndWrap(
                (l, repositoryDataRef) -> taskQueue.submitTask(
                    QUEUE_NAME + projectRepoString(projectId, repositoryName),
                    new DeletionTask(projectId, repositoryName, snapshots, waitForCompletion, timeout, repositoryDataRef, l),
                    timeout
                )
            )
        );
    }

    /**
     * Computes the cluster state update that adds a batch of deletions to the queue and possibly aborts some of the running snapshots.
     * Deletions for each repository are folded together into a single update.
     */
    private class Executor implements ClusterStateTaskExecutor<DeletionTask> {
        @Override
        public ClusterState execute(BatchExecutionContext<DeletionTask> batchExecutionContext) {
            final var taskContextsByRepository = new LinkedHashMap<ProjectRepo, List<TaskContext<DeletionTask>>>();
            for (final var taskContext : batchExecutionContext.taskContexts()) {
                final var task = taskContext.getTask();
                taskContextsByRepository.computeIfAbsent(new ProjectRepo(task.projectId, task.repositoryName), ignored -> new ArrayList<>())
                    .add(taskContext);
            }

            var state = batchExecutionContext.initialState();
            for (final var entry : taskContextsByRepository.entrySet()) {
                state = executeForRepository(state, entry.getKey(), entry.getValue());
            }
            return state;
        }

        private ClusterState executeForRepository(
            ClusterState initialState,
            ProjectRepo projectRepo,
            List<TaskContext<DeletionTask>> taskContexts
        ) {
            final var projectId = projectRepo.projectId();
            final var repositoryName = projectRepo.name();

            final RepositoryData repositoryData;
            final ProjectMetadata projectMetadata;
            try {
                projectMetadata = initialState.metadata().getProject(projectId);
                final var repositoryMetadata = SnapshotsServiceUtils.getWriteableRepositoryMetadataSafe(repositoryName, projectMetadata);
                // All the tasks for a repository hold claims on the same cache entry, so any one of them sees the same data as the rest.
                repositoryData = taskContexts.getFirst().getTask().repositoryDataRef.getIfAvailable(repositoryMetadata);
            } catch (Exception e) {
                taskContexts.forEach(taskContext -> taskContext.onFailure(e));
                return initialState;
            }

            if (repositoryData == null) {
                // The cached RepositoryData is stale (or the repository changed out from under us) so resubmit every task with a fresh
                // claim after this (no-op) update has been published.
                logger.trace("repository data for {} not available, retrying", projectRepo);
                for (final var taskContext : taskContexts) {
                    final var task = taskContext.getTask();
                    taskContext.success(() -> {
                        task.repositoryDataRef.close();
                        startDeletion(
                            task.projectId,
                            task.repositoryName,
                            task.snapshots,
                            task.waitForCompletion,
                            task.timeout,
                            task.listener
                        );
                    });
                }
                return initialState;
            }

            final var tasks = taskContexts.stream().map(TaskContext::getTask).toList();
            final var repositoryBatch = new RepositoryBatch(projectId, repositoryName, initialState, repositoryData, tasks);
            final ClusterState updatedState;
            try {
                updatedState = repositoryBatch.computeUpdatedState();
            } catch (Exception e) {
                taskContexts.forEach(taskContext -> taskContext.onFailure(e));
                return initialState;
            }

            for (int i = 0; i < taskContexts.size(); i++) {
                final var task = tasks.get(i);
                final var isFirst = i == 0;
                taskContexts.get(i).success(() -> {
                    task.repositoryDataRef.close();
                    if (isFirst) {
                        repositoryBatch.onPublished();
                    }
                    repositoryBatch.completeItem(task);
                });
            }
            return updatedState;
        }

        @Override
        public String describeTasks(List<DeletionTask> tasks) {
            final var output = new StringBuilder();
            final var collector = new Strings.BoundedDelimitedStringCollector(output, ", ", 1024);
            for (var task : tasks) {
                for (var snapshot : task.snapshots) {
                    collector.appendItem("[" + snapshot + "]");
                }
            }
            collector.finish();
            return output.toString();
        }
    }

    /**
     * The deletions requested for a single repository in a single batch: computes the cluster state update and then, if it is published,
     * collects up the tasks (completing listeners and triggering follow-ups) to execute.
     */
    private class RepositoryBatch {

        private final ProjectId projectId;
        private final String repositoryName;
        private final ClusterState initialState;
        private final RepositoryData repositoryData;
        private final List<DeletionTask> tasks;

        // Snapshots to be aborted that had all of their shard snapshots in QUEUED state, hence have not yet written anything to the
        // repository, and thus they could be removed from the cluster state right away, but we now need to notify their listeners.
        private final Collection<Snapshot> abortedAndImmediatelyRemoved = new ArrayList<>();

        // Trigger repository work if a deletion is ready to start, or aborting a snapshot made it ready to finalize
        // (e.g. all shard snapshots were either complete or QUEUED, since the QUEUED ones all move straight to FAILED).
        private boolean triggerRepositoryDataWriteTask;

        // Constructs the log message
        private final StringBuilder finalLogBuilder = new StringBuilder("deleting snapshots [");
        private boolean finalLogBuilderStarted;
        private final Strings.BoundedDelimitedStringCollector finalLogCollector = new Strings.BoundedDelimitedStringCollector(
            finalLogBuilder,
            ", ",
            ByteSizeUnit.KB.toIntBytes(4)
        );

        /**
         * Identifies the deletion task in the cluster state, so that wait_for_completion tasks can subscribe to it.
         */
        @Nullable
        private String deletionUuid;

        RepositoryBatch(
            ProjectId projectId,
            String repositoryName,
            ClusterState initialState,
            RepositoryData repositoryData,
            List<DeletionTask> tasks
        ) {
            this.projectId = projectId;
            this.repositoryName = repositoryName;
            this.initialState = initialState;
            this.repositoryData = repositoryData;
            this.tasks = tasks;
        }

        /**
         * Runs once, on the master thread, after the cluster state update has been published.
         */
        void onPublished() {
            if (finalLogBuilderStarted) {
                finalLogCollector.finish();
                finalLogBuilder.append("] from repository ").append(projectRepoString(projectId, repositoryName));
                logger.info(finalLogBuilder::toString);
            }

            for (var snapshot : abortedAndImmediatelyRemoved) {
                notifyAbortedByDeletion.accept(snapshot);
            }

            if (triggerRepositoryDataWriteTask) {
                repositoryDataWriteTaskRunner.ensureRepositoryDataWriteTaskRunning(projectId, repositoryName, repositoryData);
            }
        }

        void completeItem(DeletionTask task) {
            assert task.itemCompletionHandler != null;
            task.itemCompletionHandler.onCompletion(
                task.startedDeletionUuid != null ? task.startedDeletionUuid : deletionUuid,
                task.listener
            );
        }

        private void appendToFinalLog(String[] snapshots) {
            if (snapshots.length == 0) {
                return;
            }

            finalLogBuilderStarted = true;
            for (var snapshot : snapshots) {
                finalLogCollector.appendItem(snapshot);
            }
        }

        ClusterState computeUpdatedState() {
            // NB it is ok if we're in the middle of a RepositoryData update (i.e. the pending and safe generations are unequal) because
            // this update will either be finalizing the creation of a snapshot or the deletion of some collection of snapshots. If this
            // batch requests to delete a snapshot whose creation that is being finalized then this snapshot will be added to the deletion
            // queue, requiring the finalization to complete before the deletion starts. On the other hand if it requests to delete a
            // snapshot whose deletion is already being finalized then the listener will be subscribed to that deletion and need not be
            // added to the cluster state (see DeletionTask#startedDeletionUuid).

            final var snapshotsInProgress = SnapshotsInProgress.get(initialState);
            final var repoSnapshotsInProgress = snapshotsInProgress.forRepo(projectId, repositoryName);

            final var snapshotIds = resolveSnapshotIdsAndItemCompletionHandlers(repoSnapshotsInProgress);
            if (snapshotIds.isEmpty()) {
                logger.debug("snapshot deletion targets no snapshots");
                return initialState;
            }

            // Check this _after_ checking to make sure the request is not a no-op because no-op deletes are ok during cleanup:
            SnapshotsServiceUtils.ensureNoCleanupInProgress(initialState, repositoryName, "<delete>", "delete snapshot");

            // Snapshot ids that will have to be physically deleted from the repository - either completed snapshots or running snapshots
            // that have started to write to the repository and therefore need to be allowed to finalize first. Note that this will include
            // snapshots whose deletion is already in progress (either WAITING or STARTED).
            final Set<SnapshotId> snapshotIdsRequiringCleanup = new HashSet<>(snapshotIds);
            final var updatedSnapshots = abortRunningSnapshots(snapshotsInProgress, repoSnapshotsInProgress, snapshotIdsRequiringCleanup);

            if (snapshotIdsRequiringCleanup.isEmpty()) {
                // We only saw snapshots that could be removed from the cluster state right away, no need to update the deletions
                logger.debug("snapshot deletion targets no completed snapshots");
                return SnapshotsServiceUtils.updateWithSnapshots(initialState, updatedSnapshots, null);
            }

            final SnapshotDeletionsInProgress deletionsInProgress = SnapshotDeletionsInProgress.get(initialState);

            // Check for an existing STARTED deletion that's already going to delete all the target snapshots: in this case no cluster state
            // update is needed.
            for (var entry : deletionsInProgress.getEntries()) {
                if (entry.projectId().equals(projectId)
                    && entry.repository().equals(repositoryName)
                    && entry.state() == SnapshotDeletionsInProgress.State.STARTED) {
                    final var runningSnapshotIds = Set.copyOf(entry.snapshots());
                    if (runningSnapshotIds.containsAll(snapshotIds)) {
                        // NB copied over from the unbatched implementation, may now already be handled in resolveItemAndAddSnapshotIds?
                        assert false : "should be already handled"; // TODO remove all this if tests are reliably passing

                        // all target snapshots are already marked for deletion so any running ones must already be aborted
                        assert updatedSnapshots == snapshotsInProgress;
                        deletionUuid = entry.uuid();
                        logger.debug("new snapshot deletions are a subset of running deletions, nothing to do");
                        return initialState;
                    }
                }
            }

            // Check for an existing WAITING deletion for the right repository: in this case we can combine it with the new snapshots.
            for (var entry : deletionsInProgress.getEntries()) {
                if (entry.projectId().equals(projectId)
                    && entry.repository().equals(repositoryName)
                    && entry.state() == SnapshotDeletionsInProgress.State.WAITING) {

                    deletionUuid = entry.uuid();
                    logger.debug("combining new snapshot deletions with existing waiting batch");
                    final var updatedDeletionsInProgress = deletionsInProgress.withReplacedEntry(
                        entry.withAddedSnapshots(snapshotIdsRequiringCleanup)
                    );
                    if (updatedSnapshots == snapshotsInProgress && updatedDeletionsInProgress == deletionsInProgress) {
                        return initialState;
                    } else {
                        return SnapshotsServiceUtils.updateWithSnapshots(initialState, updatedSnapshots, updatedDeletionsInProgress);
                    }
                }
            }

            // Otherwise we must add a new snapshot deletion to the cluster state
            final var newEntryState = updatedSnapshots.forRepo(projectId, repositoryName)
                .stream()
                .noneMatch(SnapshotsServiceUtils::isWritingToRepository)
                && deletionsInProgress.hasExecutingDeletion(projectId, repositoryName) == false
                    ? SnapshotDeletionsInProgress.State.STARTED
                    : SnapshotDeletionsInProgress.State.WAITING;
            final var newEntry = new SnapshotDeletionsInProgress.Entry(
                projectId,
                repositoryName,
                List.copyOf(snapshotIdsRequiringCleanup),
                threadPool.absoluteTimeInMillis(),
                repositoryData.getGenId(),
                newEntryState
            );
            deletionUuid = newEntry.uuid();

            if (newEntryState == SnapshotDeletionsInProgress.State.STARTED) {
                assert triggerRepositoryDataWriteTask == false : "cannot start a deletion while aborted snapshots need finalization";
                logger.debug("creating new batch of deletions and starting their processing");
                triggerRepositoryDataWriteTask = true;
            } else {
                logger.debug("creating new batch of deletions to be executed later");
            }

            return SnapshotsServiceUtils.updateWithSnapshots(initialState, updatedSnapshots, deletionsInProgress.withAddedEntry(newEntry));
        }

        /**
         * Compute an updated {@link SnapshotsInProgress} marking any affected snapshots as {@link SnapshotsInProgress.State#ABORTED}.
         */
        private SnapshotsInProgress abortRunningSnapshots(
            SnapshotsInProgress snapshotsInProgress,
            List<SnapshotsInProgress.Entry> repoSnapshotsInProgress,
            Set<SnapshotId> snapshotIdsRequiringCleanup
        ) {
            final List<SnapshotsInProgress.Entry> updatedEntries = new ArrayList<>(repoSnapshotsInProgress.size());
            boolean anySnapshotsAborted = false;
            for (var existing : repoSnapshotsInProgress) {
                if (existing.state() == SnapshotsInProgress.State.STARTED
                    && snapshotIdsRequiringCleanup.contains(existing.snapshot().getSnapshotId())) {
                    // snapshot is started - mark every non-completed shard as aborted
                    anySnapshotsAborted = true;
                    final SnapshotsInProgress.Entry abortedEntry = existing.abort();
                    if (abortedEntry == null) {
                        // No work has been done for this snapshot yet so we remove it from the cluster state directly
                        final Snapshot existingNotYetStartedSnapshot = existing.snapshot();
                        abortedAndImmediatelyRemoved.add(existingNotYetStartedSnapshot);
                        snapshotIdsRequiringCleanup.remove(existingNotYetStartedSnapshot.getSnapshotId());
                    } else {
                        if (abortedEntry.state().completed()) {
                            triggerRepositoryDataWriteTask = true;
                        }
                        updatedEntries.add(abortedEntry);
                    }
                } else {
                    updatedEntries.add(existing);
                }
            }
            return anySnapshotsAborted
                ? snapshotsInProgress.createCopyWithUpdatedEntriesForRepo(projectId, repositoryName, updatedEntries)
                : snapshotsInProgress;
        }

        /**
         * Resolve the tasks in the batch into concrete {@link SnapshotId} instances, and also configure each
         * {@link DeletionTask#itemCompletionHandler} and {@link DeletionTask#startedDeletionUuid} according to the conditions on which the
         * task eventually needs to wait.
         */
        private Set<SnapshotId> resolveSnapshotIdsAndItemCompletionHandlers(List<SnapshotsInProgress.Entry> repoSnapshotsInProgress) {
            final HashSet<SnapshotId> activeRestoreSources = new HashSet<>();
            final RestoreInProgress restoreInProgress = RestoreInProgress.get(initialState);
            for (final var entry : restoreInProgress) {
                if (repositoryName.equals(entry.snapshot().getRepository()) && projectId.equals(entry.snapshot().getProjectId())) {
                    activeRestoreSources.add(entry.snapshot().getSnapshotId());
                }
            }

            final Map<SnapshotId, String> protectedRestoreSources = restoreSourceProtection.protectedSnapshots(
                initialState,
                projectId,
                repositoryName
            );

            final HashSet<SnapshotId> activeCloneSources = new HashSet<>();
            for (final var entry : repoSnapshotsInProgress) {
                if (entry.isClone()) {
                    activeCloneSources.add(entry.source());
                }
            }

            final var completedSnapshotCount = repositoryData.getSnapshotIds().size();
            final Map<String, SnapshotId> snapshotsIdsInRepository = Maps.newHashMapWithExpectedSize(completedSnapshotCount);
            for (var snapshotId : repositoryData.getSnapshotIds()) {
                snapshotsIdsInRepository.put(snapshotId.getName(), snapshotId);
            }

            final Set<SnapshotId> snapshotIds = new HashSet<>();

            class ItemCompletionHandlerResolver {

                // working space for each item: cleared each time but kept in place to save on allocations
                private final Set<SnapshotId> itemCompletedSnapshotIds = Sets.newHashSetWithExpectedSize(completedSnapshotCount);
                private final Set<SnapshotId> itemInProgressSnapshotIds = Sets.newHashSetWithExpectedSize(repoSnapshotsInProgress.size());
                private final Set<String> itemUnmatchedNames = new HashSet<>();

                private final Set<SnapshotId> startedDeletionSnapshots = new HashSet<>();
                private final String startedDeletionUuid = resolveStartedDeletionSnapshots(initialState, startedDeletionSnapshots);

                ItemCompletionHandler resolveItemAndAddSnapshotIds(DeletionTask item) {
                    try {
                        assert item.itemCompletionHandler == null;
                        assert item.startedDeletionUuid == null;

                        assert itemCompletedSnapshotIds.isEmpty();
                        assert itemInProgressSnapshotIds.isEmpty();
                        assert itemUnmatchedNames.isEmpty();

                        resolveCompletedSnapshots(item);
                        resolveInProgressSnapshots(item);

                        // ensure all non-wildcard names are matched
                        if (itemUnmatchedNames.isEmpty() == false) {
                            return failItem(new SnapshotMissingException(repositoryName, itemUnmatchedNames.iterator().next()));
                        }

                        // skip no-op items
                        if (itemCompletedSnapshotIds.isEmpty() && itemInProgressSnapshotIds.isEmpty()) {
                            return ItemCompletionHandler.COMPLETE_LISTENER_IMMEDIATELY;
                        }

                        // check for ongoing operations which conflict
                        final var concurrentSnapshotExecutionException = checkConcurrentClonesAndRestores();
                        if (concurrentSnapshotExecutionException != null) {
                            return failItem(concurrentSnapshotExecutionException);
                        }

                        if (startedDeletionSnapshots.containsAll(itemCompletedSnapshotIds)
                            && startedDeletionSnapshots.containsAll(itemInProgressSnapshotIds)) {
                            // item is only targeting snapshots whose deletion is already present and STARTED so it need only wait for that
                            // deletion to finish, even if the rest of the batch creates/updates a WAITING deletion
                            appendToFinalLog(item.snapshots);
                            if (item.waitForCompletion) {
                                item.startedDeletionUuid = startedDeletionUuid;
                                return subscribeToPendingDelete;
                            } else {
                                return ItemCompletionHandler.COMPLETE_LISTENER_IMMEDIATELY;
                            }
                        }
                        // else add all the item's snapshots to a WAITING deletion D2 (creating D2 if it does not already exist) even though
                        // this may duplicate entries which are already present in an ongoing STARTED deletion D1: D1 may fail but if D2
                        // then
                        // goes on to succeed then it's important that D2 alone really did delete all the snapshots requested by this item,
                        // because the item's listener will report only the outcome of D2.

                        snapshotIds.addAll(itemCompletedSnapshotIds);
                        snapshotIds.addAll(itemInProgressSnapshotIds);
                        appendToFinalLog(item.snapshots);
                        return item.waitForCompletion ? subscribeToPendingDelete : ItemCompletionHandler.COMPLETE_LISTENER_IMMEDIATELY;
                    } finally {
                        itemCompletedSnapshotIds.clear();
                        itemInProgressSnapshotIds.clear();
                        itemUnmatchedNames.clear();
                    }
                }

                private void resolveCompletedSnapshots(DeletionTask item) {
                    for (String snapshotOrPattern : item.snapshots) {
                        if (Regex.isSimpleMatchPattern(snapshotOrPattern)) {
                            for (final var snapshotId : repositoryData.getSnapshotIds()) {
                                if (Regex.simpleMatch(snapshotOrPattern, snapshotId.getName())) {
                                    itemCompletedSnapshotIds.add(snapshotId);
                                }
                            }
                        } else {
                            final SnapshotId foundId = snapshotsIdsInRepository.get(snapshotOrPattern);
                            if (foundId == null) {
                                itemUnmatchedNames.add(snapshotOrPattern);
                            } else {
                                itemCompletedSnapshotIds.add(foundId);
                            }
                        }
                    }
                }

                private void resolveInProgressSnapshots(DeletionTask item) {
                    for (SnapshotsInProgress.Entry entry : repoSnapshotsInProgress) {
                        final SnapshotId snapshotId = entry.snapshot().getSnapshotId();
                        if (Regex.simpleMatch(item.snapshots, snapshotId.getName())) {
                            itemInProgressSnapshotIds.add(snapshotId);
                            itemUnmatchedNames.remove(snapshotId.getName());
                        }
                    }
                }

                private ConcurrentSnapshotExecutionException checkConcurrentClonesAndRestores() {
                    for (final var snapshotId : itemCompletedSnapshotIds) {
                        if (activeCloneSources.contains(snapshotId)) {
                            return new ConcurrentSnapshotExecutionException(
                                new Snapshot(projectId, repositoryName, snapshotId),
                                "cannot delete snapshot while it is being cloned"
                            );
                        }
                        if (activeRestoreSources.contains(snapshotId)) {
                            return new ConcurrentSnapshotExecutionException(
                                new Snapshot(projectId, repositoryName, snapshotId),
                                "cannot delete snapshot during a restore in progress in [" + restoreInProgress + "]"
                            );
                        }
                        final String protectingRestoreUuid = protectedRestoreSources.get(snapshotId);
                        if (protectingRestoreUuid != null) {
                            return new ConcurrentSnapshotExecutionException(
                                new Snapshot(projectId, repositoryName, snapshotId),
                                "cannot delete snapshot because restore [" + protectingRestoreUuid + "] from it may still be in progress"
                            );
                        }
                    }
                    return null;
                }

                private ItemCompletionHandler failItem(Exception exception) {
                    return (ignoredUuid, listener) -> listener.onFailure(exception);
                }

                @Nullable // if no STARTED snapshot deletion running for this repository
                private String resolveStartedDeletionSnapshots(ClusterState clusterState, Set<SnapshotId> startedDeletionSnapshots) {
                    assert startedDeletionSnapshots.isEmpty(); // only one STARTED deletion per repository
                    for (var snapshotDeletionInProgress : SnapshotDeletionsInProgress.get(clusterState).getEntries()) {
                        if (snapshotDeletionInProgress.state() == SnapshotDeletionsInProgress.State.STARTED
                            && projectId.equals(snapshotDeletionInProgress.projectId())
                            && repositoryName.equals(snapshotDeletionInProgress.repository())) {
                            startedDeletionSnapshots.addAll(snapshotDeletionInProgress.snapshots());
                            return snapshotDeletionInProgress.uuid();
                        }
                    }
                    return null;
                }
            }

            final var itemCompletionHandlerResolver = new ItemCompletionHandlerResolver();
            for (final var item : tasks) {
                item.itemCompletionHandler = itemCompletionHandlerResolver.resolveItemAndAddSnapshotIds(item);
            }
            return snapshotIds;
        }
    }

    /**
     * Completion handler for individual items in the batch - e.g. completing the item's listener straight away, or subscribing to an
     * enqueued delete operation by UUID.
     */
    interface ItemCompletionHandler {

        /**
         * Called when the item has been processed (e.g. enqueued in the cluster state).
         * @param deletionUuid UUID of the {@link SnapshotDeletionsInProgress.Entry}, if applicable
         * @param itemListener Listener for the item that was processed.
         */
        void onCompletion(@Nullable String deletionUuid, ActionListener<Void> itemListener);

        /**
         * Completion handler for tasks that do not need to wait for the deletion itself to complete.
         */
        ItemCompletionHandler COMPLETE_LISTENER_IMMEDIATELY = (ignoredUuid, listener) -> listener.onResponse(null);
    }
}
