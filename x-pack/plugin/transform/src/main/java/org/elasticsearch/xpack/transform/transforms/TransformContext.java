/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.transform.transforms;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.snapshots.ShardRestoringException;
import org.elasticsearch.xpack.core.security.cloud.PersistedCloudCredential;
import org.elasticsearch.xpack.core.transform.transforms.AuthorizationState;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskState;
import org.elasticsearch.xpack.transform.Transform;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class TransformContext {

    public interface Listener {
        void shutdown();

        void failureCountChanged();

        void fail(Throwable exception, String failureMessage, ActionListener<Void> listener);
    }

    private final AtomicReference<TransformTaskState> taskState;
    private final AtomicReference<String> stateReason;
    private volatile Instant stateFailureTime;
    private final Listener taskListener;
    private volatile int numFailureRetries = Transform.DEFAULT_FAILURE_RETRIES;
    private final AtomicInteger failureCount;
    // Keeps track of the last failure that occurred, used for throttling logs and audit
    private final AtomicReference<Throwable> lastFailure = new AtomicReference<>();
    private volatile Instant lastFailureStartTime;
    private final AtomicInteger statePersistenceFailureCount = new AtomicInteger();
    private final AtomicReference<Throwable> lastStatePersistenceFailure = new AtomicReference<>();
    private volatile Instant lastStatePersistenceFailureStartTime;
    private final AtomicInteger startUpFailureCount = new AtomicInteger();
    private final AtomicReference<Throwable> lastStartUpFailure = new AtomicReference<>();
    private volatile Instant startUpFailureTime;
    private volatile Instant changesLastDetectedAt;
    private volatile Instant lastSearchTime;
    private volatile boolean shouldStopAtCheckpoint = false;
    private volatile boolean shouldRecreateDestinationIndex = false;
    private volatile AuthorizationState authState;
    private volatile int pageSize = 0;
    // Atomic so the indexer's onStart credential-swap (replacePersistedCredential) cannot tear
    // against a concurrent reader using getPersistedCloudCredential to wrap an outbound client.
    private final AtomicReference<PersistedCloudCredential> persistedCloudCredential = new AtomicReference<>();

    /**
     * Set to {@code true} once the transform has processed its first source document, i.e. it has moved past its initial
     * catch-up phase. Only ever transitions from {@code false} to {@code true}. A {@code _start}-time {@code initial_delay}
     * override is applied by the checkpoint provider only while this is {@code false}.
     */
    private final AtomicBoolean hasProcessedData = new AtomicBoolean(false);

    /**
     * If the destination index is blocked (e.g. during a reindex), the Transform will fail to write to it.
     * {@link TransformFailureHandler} will silence the error so the Transform automatically retries.
     * Every time the Transform runs, it will check if the index is unblocked and reset this to false.
     * Users can override this via the `_schedule_now` API.
     */
    private volatile boolean isWaitingForIndexToUnblock = false;

    /**
     * How many runs in a row have failed because a shard of an index the transform uses is being restored from a snapshot. A restore is
     * expected to finish on its own and can take a long time, so these runs are retried without counting against
     * {@code num_failure_retries}, and are tracked here, separately from {@link #failureCount}, so that the wait is still reported in the
     * transform's health. Unlike {@link #isWaitingForIndexToUnblock}, the transform does not look in the cluster state for the end of
     * the wait, so this is reset by the next run that succeeds or fails for another reason.
     * <p>
     * Starting the wait leaves {@link #failureCount} as it is. While a shard is being restored the transform cannot tell whether an
     * earlier failure still applies, so failures counted before the wait keep their count, their backoff and their place in the
     * transform's health until a run succeeds.
     */
    private final AtomicInteger restoreWaitCount = new AtomicInteger();
    private final AtomicReference<ShardRestoringException> lastRestoreWaitFailure = new AtomicReference<>();
    private volatile Instant restoreWaitStartTime;

    // Facts from this transform's most recent completed search, recorded by the indexer and read
    // by the per-node APM gauges via the TransformNode task registry. Null until the first search
    // completes; the gauges skip transforms with unknown status.
    private volatile Boolean uiamAuth = null;
    private volatile Boolean lastSearchCrossProject = null;

    // the checkpoint of this transform, storing the checkpoint until data indexing from source to dest is _complete_
    // Note: Each indexer run creates a new future checkpoint which becomes the current checkpoint only after the indexer run finished
    private final AtomicLong currentCheckpoint;

    private final Instant from;
    private final ProjectId projectId;

    public TransformContext(TransformTaskState taskState, String stateReason, long currentCheckpoint, Listener taskListener) {
        this(taskState, stateReason, currentCheckpoint, null, taskListener);
    }

    public TransformContext(TransformTaskState taskState, String stateReason, long currentCheckpoint, Instant from, Listener taskListener) {
        this(taskState, stateReason, currentCheckpoint, from, taskListener, ProjectId.DEFAULT);
    }

    public TransformContext(
        TransformTaskState taskState,
        String stateReason,
        long currentCheckpoint,
        Instant from,
        Listener taskListener,
        ProjectId projectId
    ) {
        this.taskState = new AtomicReference<>(taskState);
        this.stateReason = new AtomicReference<>(stateReason);
        this.currentCheckpoint = new AtomicLong(currentCheckpoint);
        this.from = from;
        this.taskListener = taskListener;
        this.failureCount = new AtomicInteger(0);
        this.projectId = projectId;
    }

    TransformTaskState getTaskState() {
        return taskState.get();
    }

    boolean setTaskState(TransformTaskState oldState, TransformTaskState newState) {
        return taskState.compareAndSet(oldState, newState);
    }

    void resetTaskState() {
        taskState.set(TransformTaskState.STARTED);
        stateReason.set(null);
    }

    void setTaskStateToFailed(String reason) {
        taskState.set(TransformTaskState.FAILED);
        stateReason.set(reason);
        stateFailureTime = Instant.now();
    }

    void resetReasonAndFailureCounter() {
        stateReason.set(null);
        failureCount.set(0);
        lastFailure.set(null);
        stateFailureTime = null;
        lastFailureStartTime = null;
        resetRestoreWait();
        taskListener.failureCountChanged();
    }

    String getStateReason() {
        return stateReason.get();
    }

    Instant getStateFailureTime() {
        return stateFailureTime;
    }

    void setCheckpoint(long newValue) {
        currentCheckpoint.set(newValue);
    }

    long getCheckpoint() {
        return currentCheckpoint.get();
    }

    Instant from() {
        return from;
    }

    public boolean hasProcessedData() {
        return hasProcessedData.get();
    }

    /**
     * Marks that the transform has processed at least one source document. Monotonic: once set it never reverts.
     */
    public void setHasProcessedData() {
        hasProcessedData.set(true);
    }

    ProjectId projectId() {
        return projectId;
    }

    long incrementAndGetCheckpoint() {
        return currentCheckpoint.incrementAndGet();
    }

    void setNumFailureRetries(int numFailureRetries) {
        this.numFailureRetries = numFailureRetries;
    }

    int getNumFailureRetries() {
        return numFailureRetries;
    }

    int getFailureCount() {
        return failureCount.get();
    }

    int incrementAndGetFailureCount(Throwable failure) {
        int newFailureCount = failureCount.incrementAndGet();
        lastFailure.set(failure);
        if (newFailureCount == 1) {
            lastFailureStartTime = Instant.now();
        }

        taskListener.failureCountChanged();
        return newFailureCount;
    }

    Throwable getLastFailure() {
        return lastFailure.get();
    }

    Instant getLastFailureStartTime() {
        return lastFailureStartTime;
    }

    void setChangesLastDetectedAt(Instant time) {
        changesLastDetectedAt = time;
    }

    Instant getChangesLastDetectedAt() {
        return changesLastDetectedAt;
    }

    void setLastSearchTime(Instant time) {
        lastSearchTime = time;
    }

    Instant getLastSearchTime() {
        return lastSearchTime;
    }

    public boolean shouldStopAtCheckpoint() {
        return shouldStopAtCheckpoint;
    }

    public void setShouldStopAtCheckpoint(boolean shouldStopAtCheckpoint) {
        this.shouldStopAtCheckpoint = shouldStopAtCheckpoint;
    }

    public boolean shouldRecreateDestinationIndex() {
        return shouldRecreateDestinationIndex;
    }

    public void setShouldRecreateDestinationIndex(boolean shouldRecreateDestinationIndex) {
        this.shouldRecreateDestinationIndex = shouldRecreateDestinationIndex;
    }

    public boolean isWaitingForIndexToUnblock() {
        return isWaitingForIndexToUnblock;
    }

    public void setIsWaitingForIndexToUnblock(boolean isWaitingForIndexToUnblock) {
        this.isWaitingForIndexToUnblock = isWaitingForIndexToUnblock;
    }

    /** {@code true} when the config carries a UIAM cloud credential (migrated), or {@code null} if no search has completed yet. */
    public Boolean getUiamAuth() {
        return uiamAuth;
    }

    /** {@code true} when the last search touched at least one linked project, or {@code null} if no search has completed yet. */
    public Boolean getLastSearchCrossProject() {
        return lastSearchCrossProject;
    }

    /** Records the per-search facts. Called once per completed search so values stay current after {@code _update}. */
    public void recordSearchMetrics(boolean uiamAuth, boolean crossProject) {
        this.uiamAuth = uiamAuth;
        this.lastSearchCrossProject = crossProject;
    }

    public AuthorizationState getAuthState() {
        return authState;
    }

    public void setAuthState(AuthorizationState authState) {
        this.authState = authState;
    }

    int getPageSize() {
        return pageSize;
    }

    void setPageSize(int pageSize) {
        this.pageSize = pageSize;
    }

    void resetStatePersistenceFailureCount() {
        statePersistenceFailureCount.set(0);
        lastStatePersistenceFailure.set(null);
        lastStatePersistenceFailureStartTime = null;
    }

    int getStatePersistenceFailureCount() {
        return statePersistenceFailureCount.get();
    }

    Throwable getLastStatePersistenceFailure() {
        return lastStatePersistenceFailure.get();
    }

    int incrementAndGetStatePersistenceFailureCount(Throwable failure) {
        lastStatePersistenceFailure.set(failure);
        int newFailureCount = statePersistenceFailureCount.incrementAndGet();
        if (newFailureCount == 1) {
            lastStatePersistenceFailureStartTime = Instant.now();
        }
        return newFailureCount;
    }

    Instant getLastStatePersistenceFailureStartTime() {
        return lastStatePersistenceFailureStartTime;
    }

    void resetStartUpFailureCount() {
        startUpFailureCount.set(0);
        lastStartUpFailure.set(null);
        startUpFailureTime = null;
    }

    int getStartUpFailureCount() {
        return startUpFailureCount.get();
    }

    Throwable getStartUpFailure() {
        return lastStartUpFailure.get();
    }

    int incrementAndGetStartUpFailureCount(Throwable failure) {
        lastStartUpFailure.set(failure);
        int newFailureCount = startUpFailureCount.incrementAndGet();
        if (newFailureCount == 1) {
            startUpFailureTime = Instant.now();
        }
        return newFailureCount;
    }

    Instant getStartUpFailureTime() {
        return startUpFailureTime;
    }

    /**
     * Records a run that failed because a shard is being restored from a snapshot. This does not notify the task listener of a changed
     * failure count: the run is not counted against {@code num_failure_retries} and does not change how far the schedule is backed off.
     */
    int incrementAndGetRestoreWaitCount(ShardRestoringException failure) {
        lastRestoreWaitFailure.set(failure);
        int newCount = restoreWaitCount.incrementAndGet();
        if (newCount == 1) {
            restoreWaitStartTime = Instant.now();
        }
        return newCount;
    }

    void resetRestoreWait() {
        restoreWaitCount.set(0);
        lastRestoreWaitFailure.set(null);
        restoreWaitStartTime = null;
    }

    int getRestoreWaitCount() {
        return restoreWaitCount.get();
    }

    ShardRestoringException getLastRestoreWaitFailure() {
        return lastRestoreWaitFailure.get();
    }

    Instant getRestoreWaitStartTime() {
        return restoreWaitStartTime;
    }

    boolean doesNotHaveFailures() {
        return getFailureCount() == 0
            && getStatePersistenceFailureCount() == 0
            && getStartUpFailureCount() == 0
            && getRestoreWaitCount() == 0;
    }

    @Nullable
    PersistedCloudCredential getPersistedCloudCredential() {
        return persistedCloudCredential.get();
    }

    void setPersistedCloudCredential(@Nullable PersistedCloudCredential persistedCloudCredential) {
        this.persistedCloudCredential.set(persistedCloudCredential);
    }

    /**
     * Atomically replaces the held active credential with {@code next} and returns the
     * previously-held credential for the caller to revoke + close. Returns {@code null} if there
     * was no prior credential.
     */
    @Nullable
    PersistedCloudCredential replacePersistedCredential(@Nullable PersistedCloudCredential next) {
        return persistedCloudCredential.getAndSet(next);
    }

    /**
     * Releases the held active cloud credential. Idempotent. Does NOT revoke with UIAM — shutdown
     * may be transient (node restart) and the credential may still be valid; revocation happens
     * at delete time and after a successful rotation swap (see
     * {@code ClientTransformIndexer.doMaybeRefreshCloudToken}).
     */
    void close() {
        PersistedCloudCredential prevActive = replacePersistedCredential(null);
        if (prevActive != null) {
            prevActive.close();
        }
    }

    void shutdown() {
        close();
        taskListener.shutdown();
    }

    void markAsFailed(Throwable exception, String failureMessage) {
        taskListener.fail(exception, failureMessage, ActionListener.wrap(r -> {
            // Successfully marked as failed, reset counter so that task can be restarted
            failureCount.set(0);
        }, e -> {}));
    }
}
