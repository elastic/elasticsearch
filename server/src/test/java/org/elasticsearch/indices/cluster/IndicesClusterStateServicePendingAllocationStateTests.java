/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.indices.cluster;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.MetadataIndexStateService;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.AllocationId;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RecoverySource.SnapshotRecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardAllocationId;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.service.ClusterApplierService;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.ShardLockObtainFailedException;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.seqno.RetentionLeaseSyncer;
import org.elasticsearch.index.shard.GlobalCheckpointSyncer;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.PrimaryReplicaSyncer;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardLongFieldRange;
import org.elasticsearch.indices.cluster.IndicesClusterStateService.PendingAllocationState.AttemptConcluded;
import org.elasticsearch.indices.cluster.IndicesClusterStateService.PendingAllocationState.AwaitingRecoveryRetry;
import org.elasticsearch.indices.recovery.FailureStrategy;
import org.elasticsearch.indices.recovery.PeerRecoveryTargetService;
import org.elasticsearch.indices.recovery.RecoveryCancelledException;
import org.elasticsearch.indices.recovery.RecoveryFailedException;
import org.elasticsearch.indices.recovery.RecoveryListener;
import org.elasticsearch.indices.recovery.RecoveryMetricsCollector;
import org.elasticsearch.indices.recovery.RecoveryState;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.snapshots.Snapshot;
import org.elasticsearch.snapshots.SnapshotId;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.elasticsearch.indices.cluster.IndicesClusterStateService.INDICES_RECOVERY_LOCAL_RETRY_ENABLED_SETTING;
import static org.elasticsearch.indices.cluster.IndicesClusterStateService.INDICES_RECOVERY_LOCAL_RETRY_MAX_ATTEMPTS_SETTING;
import static org.elasticsearch.indices.cluster.IndicesClusterStateService.SHARD_LOCK_RETRY_INTERVAL_SETTING;
import static org.elasticsearch.indices.cluster.IndicesClusterStateService.SHARD_LOCK_RETRY_TIMEOUT_SETTING;
import static org.elasticsearch.indices.recovery.FailureStrategy.ABORT;
import static org.elasticsearch.indices.recovery.FailureStrategy.FAIL_SEND;
import static org.elasticsearch.indices.recovery.FailureStrategy.FAIL_SILENT;
import static org.elasticsearch.indices.recovery.FailureStrategy.FAIL_SILENT_AND_BLOCK;
import static org.elasticsearch.indices.recovery.FailureStrategy.RETRY;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/// Unit tests for the unified pending-allocation-state bookkeeping ([ShardAllocationId],
/// [IndicesClusterStateService.PendingAllocationState]) and the ticket lifecycle built on top of it: claiming
/// ownership of a shard-creation attempt, holding it through the whole recovery (not just construction), the
/// cluster-state sweep that evicts stale tickets, the shard-lock-retry continuation re-resolving routing and
/// source node on each iteration, and the node-local recovery-retry mechanism that recreates a shard's own
/// allocation in place (carrying its retry count forward) instead of always notifying master.
public class IndicesClusterStateServicePendingAllocationStateTests extends AbstractIndicesClusterStateServiceTestCase {

    private DeterministicTaskQueue deterministicTaskQueue;
    private ClusterService clusterService;
    private ShardStateAction shardStateAction;
    private RecordingIndicesService indicesService;
    private IndicesClusterStateService indicesClusterStateService;
    private ClusterState state;

    @Before
    public void setUpService() {
        disableRandomFailures();
        deterministicTaskQueue = new DeterministicTaskQueue();
        shardStateAction = mock(ShardStateAction.class);
        clusterService = mock(ClusterService.class);
        ClusterApplierService clusterApplierService = mock(ClusterApplierService.class);
        when(clusterService.getClusterApplierService()).thenReturn(clusterApplierService);
        doAnswer(invocation -> {
            final Consumer<ClusterState> consumer = invocation.getArgument(2);
            final ActionListener<Void> listener = invocation.getArgument(3);
            // Forked onto the deterministic task queue rather than run inline, so tests can
            // inspect/race against a pending task (lock-wait continuation or recovery retry)
            // before letting it run via deterministicTaskQueue.runAllRunnableTasks().
            deterministicTaskQueue.getThreadPool().generic().execute(() -> {
                consumer.accept(state);
                listener.onResponse(null);
            });
            return null;
        }).when(clusterApplierService).runOnApplierThread(anyString(), any(Priority.class), any(), any());

        indicesClusterStateService = createService();
        indicesClusterStateService.start();
    }

    @After
    public void tearDownService() {
        if (indicesClusterStateService != null) {
            indicesClusterStateService.close();
        }
    }

    public void testFailSendNotifyMaster() {
        ShardRouting shardRouting = applyInitializingPrimary();
        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SEND,
            primaryTerm(shardRouting),
            new Exception("simulated recovery failure"),
            currentInFlight(shardRouting)
        );

        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testRetrySetContextWithoutNotifyingMaster() {
        ShardRouting shardRouting = applyInitializingPrimary();

        handleRecoveryFailureWithRetry(shardRouting);

        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertThat(awaitingRecoveryRetryCount(shardRouting), equalTo(1));
        assertFalse(isFailureReported(shardRouting));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
        assertTrue(deterministicTaskQueue.hasRunnableTasks());
    }

    public void testRetryStillRetriesWhenShardPastRecovering() {
        ShardRouting shardRouting = applyInitializingPrimary();
        MockIndexShard shard = indicesService.getShardOrNull(shardRouting.shardId());
        assertNotNull(shard);
        shard.setState(IndexShardState.POST_RECOVERY);

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            RETRY,
            primaryTerm(shardRouting),
            new Exception("simulated recovery failure"),
            currentInFlight(shardRouting)
        );

        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(isAwaitingRecoveryRetry(shardRouting));
        assertFalse(isFailureReported(shardRouting));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
        assertTrue(deterministicTaskQueue.hasRunnableTasks());
    }

    public void testRetryApplierRecreatesShardAndSetAttemptConcluded() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int createsBefore = indicesService.createShardCalls.get();

        handleRecoveryFailureWithRetry(shardRouting);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(isAwaitingRecoveryRetry(shardRouting));

        deterministicTaskQueue.runAllRunnableTasks();

        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertThat(indicesService.getShardOrNull(shardRouting.shardId()).recoveryState().getLocalRetries(), equalTo(1));
        // InFlight is held through recovery
        assertTrue(isInFlight(shardRouting));
        assertThat(indicesService.createShardCalls.get(), equalTo(createsBefore + 1));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());

        indicesService.completeRecoveryViaListener();
        assertFalse(isInFlight(shardRouting));
        assertTrue(isAttemptConcluded(shardRouting));
    }

    public void testConsecutiveRetriesIncrementLocalRetries() {
        ShardRouting shardRouting = applyInitializingPrimary();
        assertThat(indicesService.getShardOrNull(shardRouting.shardId()).recoveryState().getLocalRetries(), equalTo(0));

        indicesService.failRecoveryViaListener(RETRY);
        assertThat(awaitingRecoveryRetryCount(shardRouting), equalTo(1));
        deterministicTaskQueue.runAllRunnableTasks();
        shardRouting = indicesService.getShardOrNull(shardRouting.shardId()).routingEntry();
        assertThat(indicesService.getShardOrNull(shardRouting.shardId()).recoveryState().getLocalRetries(), equalTo(1));

        indicesService.failRecoveryViaListener(RETRY);
        assertThat(awaitingRecoveryRetryCount(shardRouting), equalTo(2));
        deterministicTaskQueue.runAllRunnableTasks();
        assertThat(indicesService.getShardOrNull(shardRouting.shardId()).recoveryState().getLocalRetries(), equalTo(2));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
    }

    public void testNewAllocationAfterRetryResetsLocalRetriesToZero() {
        ShardRouting shardRouting = applyInitializingPrimary();
        indicesService.failRecoveryViaListener(RETRY);
        deterministicTaskQueue.runAllRunnableTasks();
        assertThat(indicesService.getShardOrNull(shardRouting.shardId()).recoveryState().getLocalRetries(), equalTo(1));

        // New allocation id → context cleared; cluster-state create owns recreate with localRecoveryRetries=0.
        ShardRouting newAllocation = TestShardRouting.newShardRouting(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        assertFalse(newAllocation.isSameAllocation(shardRouting));
        applyState(stateWithShardRouting(newAllocation));

        assertThat(indicesService.getShardOrNull(shardRouting.shardId()).recoveryState().getLocalRetries(), equalTo(0));
        assertThat(
            indicesService.getShardOrNull(shardRouting.shardId()).routingEntry().allocationId(),
            equalTo(newAllocation.allocationId())
        );
    }

    public void testRetryDisabledBecomesFailSend() {
        // Disable local retries
        clusterService.getClusterSettings()
            .applySettings(Settings.builder().put(INDICES_RECOVERY_LOCAL_RETRY_ENABLED_SETTING.getKey(), false).build());
        ShardRouting shardRouting = applyInitializingPrimary();

        handleRecoveryFailureWithRetry(shardRouting);

        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        assertTrue(isFailureReported(shardRouting));
        assertFalse(deterministicTaskQueue.hasRunnableTasks());
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testRetryLimitExceededBecomesFailSend() {
        final int maxAttempts = randomIntBetween(1, 4);
        clusterService.getClusterSettings()
            .applySettings(
                Settings.builder()
                    .put(INDICES_RECOVERY_LOCAL_RETRY_ENABLED_SETTING.getKey(), true)
                    .put(INDICES_RECOVERY_LOCAL_RETRY_MAX_ATTEMPTS_SETTING.getKey(), maxAttempts)
                    .build()
            );
        ShardRouting shardRouting = applyInitializingPrimary();

        // The first `maxAttempts - 1` failures are retried locally, as the initial attempt counts towards the limit.
        for (int i = 0; i < maxAttempts - 1; i++) {
            handleRecoveryFailureWithRetry(shardRouting);
            assertTrue(isAwaitingRecoveryRetry(shardRouting));
            deterministicTaskQueue.runAllRunnableTasks();
            assertThat(currentInFlight(shardRouting).localRecoveryRetries(), equalTo(i + 1));
        }

        // The next failure is the last attempt allowed by the limit, so it is reported to master instead.
        handleRecoveryFailureWithRetry(shardRouting);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        assertTrue(isFailureReported(shardRouting));
        assertFalse(deterministicTaskQueue.hasRunnableTasks());
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testRaisingRetryLimitAllowsFurtherRetries() {
        setLocalRetryMaxAttempts(2);
        ShardRouting shardRouting = applyInitializingPrimary();

        // The first failure is retried locally. The second attempt would be the last one allowed by the limit.
        handleRecoveryFailureWithRetry(shardRouting);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));
        deterministicTaskQueue.runAllRunnableTasks();
        assertThat(currentInFlight(shardRouting).localRecoveryRetries(), equalTo(1));

        // Raising the limit means the next failure is retried instead of being reported to master.
        setLocalRetryMaxAttempts(3);
        handleRecoveryFailureWithRetry(shardRouting);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));
        assertFalse(isFailureReported(shardRouting));
        deterministicTaskQueue.runAllRunnableTasks();
        assertThat(currentInFlight(shardRouting).localRecoveryRetries(), equalTo(2));

        // Raising the limit did not remove it, and a third failure is reported to the master.
        handleRecoveryFailureWithRetry(shardRouting);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testLoweringRetryLimitDoesNotCancelPendingRetry() {
        setLocalRetryMaxAttempts(4);
        ShardRouting shardRouting = applyInitializingPrimary();

        handleRecoveryFailureWithRetry(shardRouting);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));

        // Lowering the limit to the number of attempts made so far, while the retry is pending, does not cancel it.
        setLocalRetryMaxAttempts(1);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));
        assertTrue(deterministicTaskQueue.hasRunnableTasks());
        deterministicTaskQueue.runAllRunnableTasks();
        assertThat(currentInFlight(shardRouting).localRecoveryRetries(), equalTo(1));

        // But the next failure is reported to master, because the lowered limit applies to future retries.
        handleRecoveryFailureWithRetry(shardRouting);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        assertTrue(isFailureReported(shardRouting));
        assertFalse(deterministicTaskQueue.hasRunnableTasks());
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testReshardSplitRetryBecomesFailSend() {
        // RESHARD_SPLIT doesn't support local retry yet (elasticsearch-team/#5759), so a RETRY
        // classification must still be downgraded to FAIL_SEND for it, even with local retry enabled.
        // Built directly rather than through a real createShard, since RESHARD_SPLIT also requires a
        // resolvable source shard that this unit test has no need to model.
        final var shardRouting = TestShardRouting.shardRoutingBuilder(
            new ShardId(randomIndexName(), randomUUID(), 0),
            "node1",
            true,
            ShardRoutingState.INITIALIZING
        ).withRecoverySource(new RecoverySource.ReshardSplitRecoverySource(new ShardId(randomIndexName(), randomUUID(), 0))).build();
        final var inFlightTicket = new IndicesClusterStateService.PendingAllocationState.InFlight(0, 0, 1);
        indicesClusterStateService.pendingAllocationStates.put(allocationKey(shardRouting), inFlightTicket);

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            RETRY,
            1,
            new Exception("simulated recovery failure"),
            inFlightTicket
        );

        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        assertTrue(isFailureReported(shardRouting));
        assertFalse(deterministicTaskQueue.hasRunnableTasks());
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testPeerRecoveryRetryBecomesFailSend() {
        // PEER doesn't support local retry yet (elasticsearch-team/#4347, elasticsearch-team/#4348,
        // elasticsearch-team/#4334), so a RETRY classification must still be downgraded to FAIL_SEND
        // for it, even with local retry enabled. Built directly rather than through a real createShard,
        // since PEER also requires a resolvable source node that this unit test has no need to model.
        final var shardRouting = TestShardRouting.shardRoutingBuilder(
            new ShardId(randomIndexName(), randomUUID(), 0),
            "node1",
            false,
            ShardRoutingState.INITIALIZING
        ).build();
        assertThat(shardRouting.recoverySource().getType(), equalTo(RecoverySource.Type.PEER));
        final var inFlightTicket = new IndicesClusterStateService.PendingAllocationState.InFlight(0, 0, 1);
        indicesClusterStateService.pendingAllocationStates.put(allocationKey(shardRouting), inFlightTicket);

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            RETRY,
            1,
            new Exception("simulated recovery failure"),
            inFlightTicket
        );

        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        assertTrue(isFailureReported(shardRouting));
        assertFalse(deterministicTaskQueue.hasRunnableTasks());
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testClusterStateCreateWhileContextAppliesLocalRetries() {
        ShardRouting shardRouting = applyInitializingPrimary();
        handleRecoveryFailureWithRetry(shardRouting);
        int createsAfterFail = indicesService.createShardCalls.get();
        assertTrue(isAwaitingRecoveryRetry(shardRouting));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));

        // Intervening cluster-state apply may recreate; context supplies localRecoveryRetries.
        applyState(ClusterState.builder(state).version(state.version() + 1).build());
        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertThat(indicesService.getShardOrNull(shardRouting.shardId()).recoveryState().getLocalRetries(), equalTo(1));
        assertThat(indicesService.createShardCalls.get(), equalTo(createsAfterFail + 1));
        assertTrue(isInFlight(shardRouting));

        // Retry applier still pending; context already cleared so it must not create again.
        assertTrue(deterministicTaskQueue.hasRunnableTasks());
        int createsAfterCs = indicesService.createShardCalls.get();
        deterministicTaskQueue.runAllRunnableTasks();
        assertThat(indicesService.createShardCalls.get(), equalTo(createsAfterCs));
        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));

        indicesService.completeRecoveryViaListener();
        assertFalse(isInFlight(shardRouting));
        assertTrue(isAttemptConcluded(shardRouting));
    }

    public void testGiveUpOnAllocationChangeThenClusterStateCreates() {
        ShardRouting shardRouting = applyInitializingPrimary();
        handleRecoveryFailureWithRetry(shardRouting);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));

        ShardRouting newAllocation = TestShardRouting.newShardRouting(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        assertFalse(newAllocation.isSameAllocation(shardRouting));
        applyState(stateWithShardRouting(newAllocation));

        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(shardRouting)));
        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertThat(
            indicesService.getShardOrNull(shardRouting.shardId()).routingEntry().allocationId(),
            equalTo(newAllocation.allocationId())
        );
        // Retry applier task is still pending; when drained it must give up without another create.
        assertTrue(deterministicTaskQueue.hasRunnableTasks());
        int createsAfterCs = indicesService.createShardCalls.get();
        deterministicTaskQueue.runAllRunnableTasks();
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(shardRouting)));
        assertThat(indicesService.createShardCalls.get(), equalTo(createsAfterCs));
        assertThat(
            indicesService.getShardOrNull(shardRouting.shardId()).routingEntry().allocationId(),
            equalTo(newAllocation.allocationId())
        );
    }

    public void testRecoveryRetryGivesUpWhenNodeShuttingDown() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int createsBefore = indicesService.createShardCalls.get();

        handleRecoveryFailureWithRetry(shardRouting);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(isAwaitingRecoveryRetry(shardRouting));
        assertTrue(deterministicTaskQueue.hasRunnableTasks());

        // The node starts shutting down while the recovery-retry fork is still pending.
        indicesClusterStateService.stop();

        deterministicTaskQueue.runAllRunnableTasks();

        // Must give up quietly rather than attempt to create a shard after the service has stopped;
        // doApplyClusterState (and hence the sweep) no longer runs once stopped, so the ticket is left
        // untouched rather than cleaned up -- shutdown means nothing further will act on it anyway.
        assertThat(indicesService.createShardCalls.get(), equalTo(createsBefore));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(isAwaitingRecoveryRetry(shardRouting));
    }

    public void testUpdateRetryContextClearsWhenShardNotOnLocalNode() {
        ShardRouting shardRouting = applyInitializingPrimary();
        handleRecoveryFailureWithRetry(shardRouting);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));

        applyState(stateWithShardMovedOffLocalNode(shardRouting));
        assertTrue(indicesClusterStateService.pendingAllocationStates.isEmpty());
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
    }

    public void testAbortReplacesInFlightTicketWithoutNotifyingMaster() {
        ShardRouting shardRouting = applyInitializingPrimary();
        assertNotNull(indicesService.lastRecoveryListener);
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();
        assertThat(currentInFlight(shardRouting).localRecoveryRetries(), equalTo(retries));

        // ABORT is the symptom of a shard closing; master is told through other means (or already knows), so this
        // must only replace the ticket with AttemptConcluded, carrying the retry count forward, never notify master.
        indicesService.failRecoveryViaListener(ABORT);

        assertThat(attemptConcludedRetryCount(shardRouting), equalTo(retries));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
    }

    public void testHandleRecoveryFailureAllowsClosedShard() {
        // IndicesService can close the shard without clearing the InFlight ticket.
        ShardRouting shardRouting = applyInitializingPrimary();
        MockIndexShard shard = indicesService.getShardOrNull(shardRouting.shardId());
        assertNotNull(shard);
        final var inFlight = currentInFlight(shardRouting);
        shard.setState(IndexShardState.CLOSED);

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SEND,
            primaryTerm(shardRouting),
            new Exception("simulated recovery failure after close"),
            inFlight
        );

        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testAbortIgnoredWhenTicketSuperseded() {
        ShardRouting shardRouting = applyInitializingPrimary();
        RecoveryListener supersededListener = indicesService.lastRecoveryListener;
        assertNotNull(supersededListener);
        MockIndexShard supersededShard = indicesService.getShardOrNull(shardRouting.shardId());
        assertNotNull(supersededShard);

        // A primary term bump for this same allocation (e.g. a batched cluster-state application
        // that goes straight from initializing(term1) to initializing(term2)) evicts the old ticket
        // via updatePendingAllocationTracker and claims a new one for the recreated allocation.
        applyState(stateWithPrimaryTermBumped(shardRouting));
        final var newTicket = currentInFlight(shardRouting);

        // The superseded attempt's own recovery listener aborts late. It must be a no-op: the new
        // ticket survives untouched, and master is never notified (ABORT's whole point).
        supersededListener.onRecoveryFailure(
            new RecoveryFailedException(supersededShard.recoveryState(), "simulated", new Exception("simulated")),
            ABORT
        );

        assertSame(newTicket, indicesClusterStateService.pendingAllocationStates.get(allocationKey(shardRouting)));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
    }

    public void testAbortIgnoredWhenAllocationNoLongerCurrent() {
        ShardRouting shardRouting = applyInitializingPrimary();
        RecoveryListener recoveryListener = indicesService.lastRecoveryListener;
        assertNotNull(recoveryListener);
        MockIndexShard shard = indicesService.getShardOrNull(shardRouting.shardId());
        assertNotNull(shard);

        // The allocation moves off this node entirely: updatePendingAllocationTracker's sweep cleans up the
        // InFlight ticket, with nothing replacing it (this node has no further stake in this allocation).
        applyState(stateWithShardMovedOffLocalNode(shardRouting));
        assertTrue(indicesClusterStateService.pendingAllocationStates.isEmpty());

        // The stale recovery's own listener aborts late must not leave an AttemptConcluded ticket
        recoveryListener.onRecoveryFailure(
            new RecoveryFailedException(shard.recoveryState(), "simulated", new Exception("simulated")),
            ABORT
        );

        assertTrue(indicesClusterStateService.pendingAllocationStates.isEmpty());
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
    }

    public void testInFlightHeldThroughRecoveryReleasedOnCompletion() {
        ShardRouting shardRouting = applyInitializingPrimary();
        // Unlike shard construction alone, the InFlight ticket spans the whole recovery: it must still
        // be the live ticket here, well after createShard's own listener has already resolved.
        assertTrue(isInFlight(shardRouting));

        indicesService.completeRecoveryViaListener();
        assertFalse(isInFlight(shardRouting));
        assertTrue(isAttemptConcluded(shardRouting));
        verify(shardStateAction).shardStarted(eq(shardRouting), anyLong(), anyString(), any(), any(), any());
    }

    public void testCreateShardFailureReportsToMaster() {
        ClusterState initial = ClusterStateCreationUtils.state(randomIndexName(), true, ShardRoutingState.INITIALIZING);
        ShardRouting shardRouting = initial.getRoutingNodes().node(initial.nodes().getLocalNodeId()).iterator().next();
        indicesService.failNextCreateShard = new ElasticsearchException("simulated create failure");

        applyState(initial);

        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testPendingAllocationStateClearedWhenShardNotOnLocalNode() {
        ShardRouting shardRouting = applyInitializingPrimary();
        currentInFlight(shardRouting); // sanity: a live ticket exists before the move below

        applyState(stateWithShardMovedOffLocalNode(shardRouting));
        assertTrue(indicesClusterStateService.pendingAllocationStates.isEmpty());
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
    }

    public void testPendingAllocationStateClearedWhenAllocationIdChanges() {
        ShardRouting shardRouting = applyInitializingPrimary();
        currentInFlight(shardRouting);

        ShardRouting newAllocation = TestShardRouting.newShardRouting(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        applyState(stateWithShardRouting(newAllocation));
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(shardRouting)));
    }

    public void testPendingAllocationStateClearedWhenIndexCloses() {
        ShardRouting shardRouting = applyInitializingPrimary();
        Index index = shardRouting.index();
        currentInFlight(shardRouting);

        // Closing an index rebuilds its routing table with fresh, unassigned shards (see
        // RoutingTable.Builder#addAsFromOpenToClose), so the sweep in updatePendingAllocationTracker
        // evicts the stale ticket on its own via the currentRouting == null case.
        applyState(stateWithIndexClosed(index));
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(shardRouting)));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));

        int createsBefore = indicesService.createShardCalls.get();

        // Once the index reopens and the allocator assigns a fresh allocation, the shard is created
        // normally -- nothing is left over from before the close to block it.
        ShardRouting reopenedRouting = TestShardRouting.newShardRouting(
            shardRouting.shardId(),
            state.nodes().getLocalNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        assertNotEquals(shardRouting.allocationId().getId(), reopenedRouting.allocationId().getId());
        applyState(stateWithIndexReopenedAndShardRouting(reopenedRouting));
        assertThat(indicesService.createShardCalls.get(), equalTo(createsBefore + 1));
        final var newTicket = indicesClusterStateService.pendingAllocationStates.get(allocationKey(reopenedRouting));
        assertThat(newTicket, instanceOf(IndicesClusterStateService.PendingAllocationState.InFlight.class));
    }

    public void testPendingAllocationStateClearedWhenRestoredOverOpenIndex() {
        ShardRouting shardRouting = applyInitializingPrimary();
        Index index = shardRouting.index();
        currentInFlight(shardRouting);

        // A restore over an already-open index (different history UUID, same index UUID) rebuilds the
        // routing table with fresh, unassigned shards the same way close/reopen does (see
        // RoutingTable.Builder#addAsRestore), so the sweep evicts the stale ticket the same way.
        applyState(stateWithIndexRestoredOverOpen(index));
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(shardRouting)));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
    }

    public void testPendingAllocationStateClearedWhenPrimaryTermBumped() {
        ShardRouting shardRouting = applyInitializingPrimary();
        final var originalInFlight = currentInFlight(shardRouting);
        int createsBefore = indicesService.createShardCalls.get();

        // Batched cluster-state processing can take a primary straight from initializing(term1) to
        // initializing(term2) with the same routing/allocation id (see
        // IndicesClusterStateService#removeIndicesAndShards's "primary term bumped" branch). The old
        // ticket must not survive this, or the new term's createShard would find it still "owned".
        applyState(stateWithPrimaryTermBumped(shardRouting));

        assertThat(indicesService.createShardCalls.get(), equalTo(createsBefore + 1));
        final var newTicket = indicesClusterStateService.pendingAllocationStates.get(allocationKey(shardRouting));
        assertThat(newTicket, instanceOf(IndicesClusterStateService.PendingAllocationState.InFlight.class));
        assertNotSame(originalInFlight, newTicket);
    }

    public void testAwaitingRecoveryRetryResetsLocalRetriesWhenPrimaryTermBumped() {
        ShardRouting shardRouting = applyInitializingPrimary();
        handleRecoveryFailureWithRetry(shardRouting);
        assertThat(awaitingRecoveryRetryCount(shardRouting), equalTo(1));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));

        // The sweep in updatePendingAllocationTracker must evict the retry ticket,
        // or the next attempt would inherit the stale (pre-bump) retry count.
        applyState(stateWithPrimaryTermBumped(shardRouting));

        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertThat(indicesService.getShardOrNull(shardRouting.shardId()).recoveryState().getLocalRetries(), equalTo(0));
    }

    public void testAttemptConcludedEvictedWhenAllocationIdChanges() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SILENT,
            primaryTerm(shardRouting),
            new Exception("master will find out another way"),
            currentInFlight(shardRouting)
        );
        assertTrue(isAttemptConcluded(shardRouting));

        // A fresh allocation for the same shardId must evict the old allocation's
        // AttemptConcluded via the key for the OLD allocation
        ShardRouting newAllocation = TestShardRouting.newShardRouting(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        applyState(stateWithShardRouting(newAllocation));

        assertFalse(isAttemptConcluded(shardRouting));
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(shardRouting)));
    }

    /// [IndicesClusterStateService#getLocalRecoveryRetryCount] must cover the awaiting retry window when no [IndexShard] is alive.
    public void testGetLocalRecoveryRetryCountIncludesAwaitingRecoveryRetry() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));
    }

    /// Once the retry applier recreates the shard, InFlight carries the same retry count forward, so it
    /// must still be reported -- the count doesn't just live in the no-shard window.
    public void testGetLocalRecoveryRetryCountIncludesInFlightCarriedRetryCount() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();
        assertTrue(isInFlight(shardRouting));
        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));
    }

    /// [RecoveryListener#onRecoveryDone] replaces the InFlight ticket with [AttemptConcluded] before
    /// [ShardStateAction#shardStarted] reaches master, so a shard that just finished recovering still has
    /// something for [IndicesClusterStateService#getLocalRecoveryRetryCount] to read while master still sees it
    /// as initializing.
    public void testGetLocalRecoveryRetryCountReadsAttemptConcludedTicketAfterRecoveryDone() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();
        assertTrue(isInFlight(shardRouting));

        indicesService.completeRecoveryViaListener();
        assertThat(attemptConcludedRetryCount(shardRouting), equalTo(retries));
        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));
    }

    /// Once a cluster state is applied showing the shard as started, the [AttemptConcluded] ticket left by
    /// [RecoveryListener#onRecoveryDone] is evicted like any other stale ticket , and
    /// [IndicesClusterStateService#getLocalRecoveryRetryCount] has nothing left to report.
    public void testGetLocalRecoveryRetryCountIsZeroOnceShardStartedIsApplied() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();
        indicesService.completeRecoveryViaListener();

        ShardRouting started = TestShardRouting.shardRoutingBuilder(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.STARTED
        ).withAllocationId(shardRouting.allocationId()).build();
        applyState(stateWithShardRouting(started));
        assertTrue(indicesService.getShardOrNull(shardRouting.shardId()).routingEntry().active());
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(started)));

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(started), equalTo(0));
    }

    /// A shard that's never failed has an InFlight ticket with a zero retry count.
    public void testGetLocalRecoveryRetryCountWithZeroRetries() {
        ShardRouting shardRouting = applyInitializingPrimary();
        assertTrue(isInFlight(shardRouting));

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(0));
    }

    /// A shard whose failure was reported to master still reports the retry count it had at the moment of escalation.
    public void testGetLocalRecoveryRetryCountCarriesForwardOnFailureReported() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();
        assertThat(currentInFlight(shardRouting).localRecoveryRetries(), equalTo(retries));

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SEND,
            primaryTerm(shardRouting),
            new Exception("already failed to master"),
            currentInFlight(shardRouting)
        );
        assertTrue(isFailureReported(shardRouting));

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));
    }

    /// [FailureStrategy#FAIL_SILENT_AND_BLOCK] replaces the InFlight ticket directly, make sure it carries the retry count forward.
    public void testGetLocalRecoveryRetryCountCarriesForwardOnFailSilentAndBlock() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();
        assertThat(currentInFlight(shardRouting).localRecoveryRetries(), equalTo(retries));

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SILENT_AND_BLOCK,
            primaryTerm(shardRouting),
            new Exception("master will find out another way"),
            currentInFlight(shardRouting)
        );
        assertTrue(isFailureReported(shardRouting));

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));
    }

    /// When failing a shard we must carry forward the retry count from [AttemptConcluded].
    public void testGetLocalRecoveryRetryCountCarriesForwardWhenShardFailsAfterTicketReleased() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();

        indicesService.completeRecoveryViaListener();
        assertThat(attemptConcludedRetryCount(shardRouting), equalTo(retries));
        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));

        // An unrelated engine failure, reported via the onShardFailure callback
        final var onShardFailure = indicesService.lastOnShardFailure;
        assertNotNull(onShardFailure);
        onShardFailure.accept(new IndexShard.ShardFailure(shardRouting, primaryTerm(shardRouting), "simulated engine failure", null));
        deterministicTaskQueue.runAllRunnableTasks();

        assertTrue(isFailureReported(shardRouting));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));
    }

    /// Unlike [testGetLocalRecoveryRetryCountCarriesForwardWhenShardFailsAfterTicketReleased] , once a cluster state
    /// is applied that actually reflects the shard as started, the [AttemptConcluded] ticket is evicted and there's
    /// nothing left to carry forward: a later unrelated failure must not inherit any retry count, since we're no longer
    /// "inside" a recovery attempt -- it's a fresh failure against a long-settled shard, same as if it had never retried
    /// at all.
    public void testGetLocalRecoveryRetryCountDoesNotCarryForwardAfterShardStartedIsApplied() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();
        indicesService.completeRecoveryViaListener();

        ShardRouting started = TestShardRouting.shardRoutingBuilder(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.STARTED
        ).withAllocationId(shardRouting.allocationId()).build();
        applyState(stateWithShardRouting(started));
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(started)));

        // An unrelated engine failure, reported via the onShardFailure callback like IndicesService#createShard wires it.
        final var onShardFailure = indicesService.lastOnShardFailure;
        assertNotNull(onShardFailure);
        onShardFailure.accept(new IndexShard.ShardFailure(started, primaryTerm(started), "simulated engine failure", null));
        deterministicTaskQueue.runAllRunnableTasks();

        assertTrue(isFailureReported(started));
        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(started), equalTo(0));
    }

    /// No pending allocation state and no local [IndexShard] at all.
    public void testGetLocalRecoveryRetryCountReturnsZeroForUnknownIndex() {
        ShardRouting unknownRouting = TestShardRouting.newShardRouting(
            new ShardId(randomIndexName(), randomUUID(), 0),
            randomAlphaOfLength(8),
            true,
            ShardRoutingState.INITIALIZING
        );

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(unknownRouting), equalTo(0));
    }

    /// No pending allocation state and no local [IndexShard] for this specific allocation, but the index itself is loaded.
    public void testGetLocalRecoveryRetryCountReturnsZeroForUnknownShardInKnownIndex() {
        ShardRouting shardRouting = applyInitializingPrimary();

        ShardRouting siblingRouting = TestShardRouting.newShardRouting(
            new ShardId(shardRouting.index(), shardRouting.id() + 1),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(siblingRouting), equalTo(0));
    }

    /// getShardOrNull looks up by shard number alone, so once the applier has replaced this shard with a new
    /// allocation, the local shard found there belongs to that new allocation, not the stale `routing` passed
    /// in. Its retry count must not be attributed back to the old allocation's key.
    public void testGetLocalRecoveryRetryCountDoesNotLeakReplacementAllocationsRetries() {
        ShardRouting oldRouting = applyInitializingPrimary();

        ShardRouting newRouting = TestShardRouting.newShardRouting(
            oldRouting.shardId(),
            oldRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        applyState(stateWithShardRouting(newRouting));
        assertFalse(oldRouting.isSameAllocation(newRouting));
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(oldRouting)));

        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(newRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();
        assertTrue(isInFlight(newRouting));
        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(newRouting), equalTo(retries));

        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(oldRouting), equalTo(0));
    }

    public void testFailureReportedEvictedWhenPrimaryTermBumped() {
        ShardRouting shardRouting = applyInitializingPrimary();
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SEND,
            primaryTerm(shardRouting),
            new Exception("already failed to master"),
            currentInFlight(shardRouting)
        );
        assertTrue(isFailureReported(shardRouting));

        // Same routing/allocation id, only the primary term advances -- exactly what a batched
        // cluster-state application can produce without this node ever observing the shard as
        // unassigned in between. failureReport should be evicted.
        applyState(stateWithPrimaryTermBumped(shardRouting));

        assertFalse(isFailureReported(shardRouting));
    }

    public void testFailureReportedClearedWhenAllocationIdChanges() {
        ShardRouting shardRouting = applyInitializingPrimary();
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SEND,
            primaryTerm(shardRouting),
            new Exception("already failed to master"),
            currentInFlight(shardRouting)
        );
        assertTrue(isFailureReported(shardRouting));

        // A fresh allocation for the same shardId (e.g. a close/reopen this node observes as a single
        // batched jump) must evict the old allocation's FailureReported via evictOrResendFailure's
        // allocation-id-mismatch branch, not just its primary-term-bump one.
        ShardRouting newAllocation = TestShardRouting.newShardRouting(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        applyState(stateWithShardRouting(newAllocation));

        assertFalse(isFailureReported(shardRouting));
    }

    public void testFailureReportedResentWhileMasterHasNotProcessed() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SEND,
            primaryTerm(shardRouting),
            new Exception("already failed to master"),
            currentInFlight(shardRouting)
        );
        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction, times(1)).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));

        // Same allocation, same primary term -- nothing here tells this node master has actually
        // processed the failure, so evictOrResendFailure's resend branch should fire again rather
        // than silently going quiet. It never reconstructs the ticket, so the retry count must survive too.
        applyState(stateWithShardRouting(shardRouting));

        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction, times(2)).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));
    }

    /// Regression check for the resend being dispatched outside the [IndicesClusterStateService#pendingAllocationStates]
    /// monitor: blocks inside a resend for one shard's FailureReported ticket, and confirms a completely unrelated
    /// shard's recovery can still complete (needing only that same monitor, briefly, for its own ticket) while the
    /// resend is still in flight. If the resend ever moved back under the lock, this would time out instead of
    /// completing promptly.
    public void testFailureResendDoesNotBlockUnrelatedRecoveryCompletion() throws Exception {
        ShardRouting shardA = applyInitializingPrimary();
        ShardRouting shardB = applyAdditionalInitializingPrimary();
        assertTrue(isInFlight(shardB));

        indicesClusterStateService.handleRecoveryFailure(
            shardA,
            FAIL_SEND,
            primaryTerm(shardA),
            new Exception("already failed to master"),
            currentInFlight(shardA)
        );
        assertTrue(isFailureReported(shardA));

        final CountDownLatch resendStarted = new CountDownLatch(1);
        final CountDownLatch releaseResend = new CountDownLatch(1);
        doAnswer(invocation -> {
            resendStarted.countDown();
            safeAwait(releaseResend);
            return null;
        }).when(shardStateAction).localShardFailed(any(), anyString(), any(), any(), any());

        // Same allocation and primary term as before: reapplying it (via a no-op-but-distinct state, so shardB's
        // routing isn't disturbed) makes evictOrResendFailure decide to resend shardA's failure again.
        Thread resendThread = new Thread(() -> applyState(ClusterState.builder(state).stateUUID(UUIDs.randomBase64UUID()).build()));
        resendThread.start();
        safeAwait(resendStarted);
        try {
            final CountDownLatch recoveryCompleted = new CountDownLatch(1);
            Thread completeThread = new Thread(() -> {
                indicesService.completeRecoveryViaListener();
                recoveryCompleted.countDown();
            });
            completeThread.start();
            try {
                // We'll time out here if we can't grab the pendingAllocationStates monitor
                safeAwait(recoveryCompleted);
            } finally {
                completeThread.join();
            }

            assertTrue(isAttemptConcluded(shardB));
        } finally {
            releaseResend.countDown();
            resendThread.join();
        }

        // Once for the original FAIL_SEND report, once for the resend we just blocked-then-released.
        verify(shardStateAction, times(2)).localShardFailed(eq(shardA), anyString(), any(), any(), any());
    }

    public void testFailSilentAndBlockDoesNotNotifyMasterImmediately() {
        ShardRouting shardRouting = applyInitializingPrimary();
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SILENT_AND_BLOCK,
            primaryTerm(shardRouting),
            new Exception("master will find out another way"),
            currentInFlight(shardRouting)
        );

        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
    }

    public void testFailSilentAndBlockReportsFailureIfClusterStateStillAssignsAllocation() {
        ShardRouting shardRouting = applyInitializingPrimary();
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SILENT_AND_BLOCK,
            primaryTerm(shardRouting),
            new RecoveryCancelledException(shardRouting.shardId(), null, state.nodes().getLocalNode()),
            currentInFlight(shardRouting)
        );
        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
        int createsBefore = indicesService.createShardCalls.get();

        // Same allocation and primary term: master has not acted (e.g. the response telling it was lost), so the failure is sent
        // now, rather than the shard being recreated.
        applyState(stateWithShardRouting(shardRouting));

        assertThat(indicesService.createShardCalls.get(), equalTo(createsBefore));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction, times(1)).localShardFailed(
            eq(shardRouting),
            anyString(),
            argThat(failure -> failure instanceof RecoveryCancelledException),
            any(),
            any()
        );

        // It is re-sent while master still hasn't acted, and the shard is still not recreated.
        applyState(stateWithShardRouting(shardRouting));

        assertThat(indicesService.createShardCalls.get(), equalTo(createsBefore));
        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction, times(2)).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testFailSilentDoesNotBlockRecreation() {
        ShardRouting shardRouting = applyInitializingPrimary();
        int retries = randomIntBetween(1, 5);
        handleRecoveryFailureWithRetries(shardRouting, retries);
        deterministicTaskQueue.runAllRunnableTasks();

        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SILENT,
            primaryTerm(shardRouting),
            new Exception("master will find out another way"),
            currentInFlight(shardRouting)
        );
        // Replaced with AttemptConcluded, not cleared outright, so the count survives until this node's cluster
        // state reflects what happens to this allocation next.
        assertThat(attemptConcludedRetryCount(shardRouting), equalTo(retries));
        assertThat(indicesClusterStateService.getLocalRecoveryRetryCount(shardRouting), equalTo(retries));

        int createsBefore = indicesService.createShardCalls.get();
        applyState(stateWithShardRouting(shardRouting));

        assertThat(indicesService.createShardCalls.get(), equalTo(createsBefore + 1));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
        // Not a continuation of the attempt that was silently dropped -- the recreated shard starts counting fresh.
        assertThat(indicesService.getShardOrNull(shardRouting.shardId()).recoveryState().getLocalRetries(), equalTo(0));
    }

    public void testFailSilentAndBlockEvictedWhenPrimaryTermBumped() {
        ShardRouting shardRouting = applyInitializingPrimary();
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SILENT_AND_BLOCK,
            primaryTerm(shardRouting),
            new Exception("master already knows"),
            currentInFlight(shardRouting)
        );
        assertTrue(isFailureReported(shardRouting));

        // Master has acted on the failure, bumping the primary term of the same allocation, so the entry is stale, and there is no
        // need to report the failure.
        applyState(stateWithPrimaryTermBumped(shardRouting));

        assertFalse(isFailureReported(shardRouting));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
    }

    public void testFailSilentAndBlockEvictedWhenAllocationIdChanges() {
        ShardRouting shardRouting = applyInitializingPrimary();
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SILENT_AND_BLOCK,
            primaryTerm(shardRouting),
            new Exception("master already knows"),
            currentInFlight(shardRouting)
        );
        assertTrue(isFailureReported(shardRouting));

        ShardRouting newAllocation = TestShardRouting.newShardRouting(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        assertNotEquals(shardRouting.allocationId().getId(), newAllocation.allocationId().getId());
        applyState(stateWithShardRouting(newAllocation));

        // Master has already replaced the allocation, so the entry is stale, and there is no need to report the failure.
        assertFalse(isFailureReported(shardRouting));
        verify(shardStateAction, never()).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testFailSilentAndBlockSurvivesWhenStatePersistenceDisabled() {
        ShardRouting shardRouting = applyInitializingPrimary();
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SILENT_AND_BLOCK,
            primaryTerm(shardRouting),
            new Exception("master already knows"),
            currentInFlight(shardRouting)
        );
        assertTrue(isFailureReported(shardRouting));

        applyState(
            ClusterState.builder(state)
                .blocks(ClusterBlocks.builder().blocks(state.blocks()).addGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK).build())
                .build()
        );

        // Like any FailureReported, this doesn't describe a local shard, so it must survive the teardown of every index.
        assertTrue(isFailureReported(shardRouting));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
    }

    public void testInFlightTicketResetWhenPrimaryTermBumpedDuringLockWait() {
        ClusterState initial = ClusterStateCreationUtils.state(randomIndexName(), true, ShardRoutingState.INITIALIZING);
        ShardRouting shardRouting = initial.getRoutingNodes().node(initial.nodes().getLocalNodeId()).iterator().next();

        // Force the very first createShard attempt to hit shard-lock contention -> lock-wait retry loop
        indicesService.failNextCreateShard = new ShardLockObtainFailedException(shardRouting.shardId(), "test lock held");
        applyState(initial);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(deterministicTaskQueue.hasDeferredTasks());

        final var originalInFlight = currentInFlight(shardRouting);
        int createsBefore = indicesService.createShardCalls.get();

        // The sweep in updatePendingAllocationTracker must evict the stale ticket,
        // or the eventual lock-wait wakeup could act on a superseded term.
        applyState(stateWithPrimaryTermBumped(shardRouting));

        assertThat(indicesService.createShardCalls.get(), equalTo(createsBefore + 1));
        final var newTicket = indicesClusterStateService.pendingAllocationStates.get(allocationKey(shardRouting));
        assertThat(newTicket, instanceOf(IndicesClusterStateService.PendingAllocationState.InFlight.class));
        assertNotSame(originalInFlight, newTicket);

        // The orphaned lock-wait retry (still holding the old, now-evicted ticket) must give up quietly
        // rather than clobber the new attempt's ticket.
        deterministicTaskQueue.runAllTasksInTimeOrder();
        assertSame(newTicket, indicesClusterStateService.pendingAllocationStates.get(allocationKey(shardRouting)));
    }

    public void testPendingAllocationStatesClearedWhenStatePersistenceDisabled() {
        ShardRouting shardRouting = applyInitializingPrimary();
        assertFalse(indicesClusterStateService.pendingAllocationStates.isEmpty());

        applyState(
            ClusterState.builder(state)
                .blocks(ClusterBlocks.builder().blocks(state.blocks()).addGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK).build())
                .build()
        );

        assertTrue(indicesClusterStateService.pendingAllocationStates.isEmpty());
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
    }

    public void testFailureReportedSurvivesWhenStatePersistenceDisabled() {
        ShardRouting shardRouting = applyInitializingPrimary();
        final var inFlight = currentInFlight(shardRouting);

        // A failure already reported to master for this exact allocation.
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SEND,
            primaryTerm(shardRouting),
            new Exception("already failed to master"),
            inFlight
        );
        assertTrue(isFailureReported(shardRouting));

        applyState(
            ClusterState.builder(state)
                .blocks(ClusterBlocks.builder().blocks(state.blocks()).addGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK).build())
                .build()
        );

        // FailureReported tracks what master has been told, not a local shard, so it must survive even
        // though every index (and any InFlight/AwaitingRecoveryRetry ticket) was just torn down.
        assertTrue(isFailureReported(shardRouting));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
    }

    public void testStaleTicketDoesNotClobberFailureReported() {
        final var shardRouting = applyInitializingPrimary();
        final var inFlight = currentInFlight(shardRouting);

        // A failure already reported to master for this exact allocation.
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SEND,
            primaryTerm(shardRouting),
            new Exception("already failed to master"),
            inFlight
        );
        assertTrue(isFailureReported(shardRouting));

        // A second call presenting the same (now-spent) ticket must be a no-op: FailureReported survives.
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SILENT,
            primaryTerm(shardRouting),
            new Exception("stale failure"),
            inFlight
        );
        assertTrue(isFailureReported(shardRouting));
    }

    public void testStaleShardStartedWhileWaitingForRetryEvictsTicketAndFailShard() {
        ShardRouting shardRouting = applyInitializingPrimary();
        handleRecoveryFailureWithRetry(shardRouting);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));

        ShardRouting started = TestShardRouting.shardRoutingBuilder(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.STARTED
        ).withAllocationId(shardRouting.allocationId()).build();
        applyState(stateWithShardRouting(started));
        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        // Master thinks this allocation is active but we have no shard for it (it was removed by the
        // earlier recovery failure) -- createIndicesAndUpdateShards reports it as failed separately.
        assertTrue(isFailureReported(shardRouting));
    }

    public void testStaleShardStartedWhileRecoveryInFlightEvictsTicket() {
        ShardRouting shardRouting = applyInitializingPrimary();
        currentInFlight(shardRouting); // sanity: ticket is live before the state transition below

        // See description about why this make sense to test in ICSS.evictIfAttemptStale
        ShardRouting started = TestShardRouting.shardRoutingBuilder(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.STARTED
        ).withAllocationId(shardRouting.allocationId()).build();
        applyState(stateWithShardRouting(started));

        assertFalse(isInFlight(shardRouting));
        assertNull(indicesClusterStateService.pendingAllocationStates.get(allocationKey(shardRouting)));
    }

    public void testRetryContextClearedWhenCreateFails() {
        ShardRouting shardRouting = applyInitializingPrimary();
        handleRecoveryFailureWithRetry(shardRouting);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));

        indicesService.failNextCreateShard = new ElasticsearchException("simulated create failure");
        deterministicTaskQueue.runAllRunnableTasks();

        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        // create failure path notifies master via failAndRemoveShard
        verify(shardStateAction).localShardFailed(any(), anyString(), any(), any(), any());
        assertTrue(isFailureReported(shardRouting));
    }

    public void testRetryUsesCurrentRoutingFromClusterState() {
        ShardRouting shardRouting = applyInitializingPrimary();
        ShardId shardId = shardRouting.shardId();
        String otherNodeId = null;
        for (DiscoveryNode node : state.nodes()) {
            if (node.getId().equals(state.nodes().getLocalNodeId()) == false) {
                otherNodeId = node.getId();
                break;
            }
        }
        assertNotNull(otherNodeId);

        final var withRelocating = TestShardRouting.shardRoutingBuilder(
            shardId,
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        ).withAllocationId(AllocationId.newRelocation(shardRouting.allocationId())).withRelocatingNodeId(otherNodeId).build();
        applyState(stateWithShardRouting(withRelocating));
        assertNotNull(indicesService.getShardOrNull(shardId));

        handleRecoveryFailureWithRetry(withRelocating);
        assertThat(awaitingRecoveryRetryCount(shardRouting), equalTo(1));

        final var clearedRelocating = TestShardRouting.shardRoutingBuilder(
            shardId,
            withRelocating.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        ).withAllocationId(AllocationId.finishRelocation(withRelocating.allocationId())).build();
        assertTrue(clearedRelocating.isSameAllocation(withRelocating));
        assertNotEquals(clearedRelocating.allocationId(), withRelocating.allocationId());
        assertThat(clearedRelocating.relocatingNodeId(), nullValue());
        // Publish routing change without CS create so the retry applier is what recreates,
        // proving the retry path passes currentRouting (relocating cleared) into createShard.
        state = stateWithShardRouting(clearedRelocating);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));

        deterministicTaskQueue.runAllRunnableTasks();

        MockIndexShard recreated = indicesService.getShardOrNull(shardId);
        assertNotNull(recreated);
        assertThat(recreated.routingEntry().relocatingNodeId(), nullValue());
        assertThat(recreated.routingEntry().allocationId(), equalTo(clearedRelocating.allocationId()));
        assertThat(recreated.recoveryState().getLocalRetries(), equalTo(1));
        assertFalse(isAwaitingRecoveryRetry(shardRouting));
    }

    public void testRetryIgnoresStaleTicketWhenAwaitingRecoveryRetryIsCurrent() {
        final var shardRouting = applyInitializingPrimary();
        // Capture the ticket before it's spent, so the later stale call below can present it.
        final var originalInFlight = currentInFlight(shardRouting);

        handleRecoveryFailureWithRetry(shardRouting);
        final var currentTicket = indicesClusterStateService.pendingAllocationStates.get(allocationKey(shardRouting));
        assertThat(currentTicket, instanceOf(AwaitingRecoveryRetry.class));
        assertTrue(deterministicTaskQueue.hasRunnableTasks());

        // A late failure from the original (now-superseded) attempt, presenting its own stale ticket,
        // must be ignored by handleRecoveryFailure's `pendingAllocationStates.get(key) != inFlight`
        // check -- it's no longer the owner, so it must not touch the current marker or schedule a
        // second retry task.
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            RETRY,
            primaryTerm(shardRouting),
            new Exception("stale failure"),
            originalInFlight
        );
        assertSame(currentTicket, indicesClusterStateService.pendingAllocationStates.get(allocationKey(shardRouting)));
        assertTrue(deterministicTaskQueue.hasRunnableTasks());
    }

    public void testRetryDoesNotClobberFailureReported() {
        final var shardRouting = applyInitializingPrimary();
        final var inFlight = currentInFlight(shardRouting);

        // A failure already reported to master for this exact allocation.
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            FAIL_SEND,
            primaryTerm(shardRouting),
            new Exception("already failed to master"),
            inFlight
        );
        assertTrue(isFailureReported(shardRouting));
        assertFalse(deterministicTaskQueue.hasRunnableTasks());

        // A second call presenting the same (now-spent) ticket must be a no-op: FailureReported survives.
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            RETRY,
            primaryTerm(shardRouting),
            new Exception("stale failure"),
            inFlight
        );
        assertTrue(isFailureReported(shardRouting));
        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        assertFalse(deterministicTaskQueue.hasRunnableTasks());
    }

    public void testLateFailureFromPreviousAllocationPreservesReplacementRetry() {
        final var oldRouting = applyInitializingPrimary();
        final var oldListener = indicesService.lastRecoveryListener;
        final var oldRecoveryState = indicesService.getShardOrNull(oldRouting.shardId()).recoveryState();
        final var replacement = TestShardRouting.newShardRouting(
            oldRouting.shardId(),
            oldRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        applyState(stateWithShardRouting(replacement));
        indicesService.failRecoveryViaListener(RETRY);
        final var replacementTicket = indicesClusterStateService.pendingAllocationStates.get(allocationKey(replacement));
        assertThat(replacementTicket, instanceOf(AwaitingRecoveryRetry.class));

        oldListener.onRecoveryFailure(new RecoveryFailedException(oldRecoveryState, "late failure", new IOException("old attempt")), RETRY);
        // The stale call must not touch replacement's ticket, nor resurrect an entry for the
        // now-evicted old allocation.
        assertSame(replacementTicket, indicesClusterStateService.pendingAllocationStates.get(allocationKey(replacement)));
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(oldRouting)));

        deterministicTaskQueue.runAllRunnableTasks();

        final var recreated = indicesService.getShardOrNull(replacement.shardId());
        assertNotNull(recreated);
        assertTrue(recreated.routingEntry().isSameAllocation(replacement));
        assertThat(recreated.recoveryState().getLocalRetries(), equalTo(1));
        assertFalse(isAwaitingRecoveryRetry(replacement));
        verify(shardStateAction, never()).localShardFailed(any(), anyString(), any(), any(), any());
    }

    public void testFailedShardHandlerRaceWithPendingRetryTicket() {
        final var shardRouting = applyInitializingPrimary();
        final var onShardFailure = indicesService.lastOnShardFailure;
        assertNotNull(onShardFailure);

        handleRecoveryFailureWithRetry(shardRouting);
        assertTrue(isAwaitingRecoveryRetry(shardRouting));
        assertTrue(deterministicTaskQueue.hasRunnableTasks());

        // A genuinely independent engine failure for the same allocation, reported the way
        // IndicesService#createShard wires it: via the onShardFailure callback, not through the
        // recovery listener.
        onShardFailure.accept(new IndexShard.ShardFailure(shardRouting, primaryTerm(shardRouting), "simulated engine failure", null));
        // Run the tasks, failAndRemoveShard and retry-createShard, in random order
        // exercising both variants over multiple runs
        deterministicTaskQueue.runAllRunnableTasks();

        assertTrue(isFailureReported(shardRouting));
        assertFalse(isAwaitingRecoveryRetry(shardRouting));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testFailedShardHandlerNotifiesMasterWhenCauseIsNullAndShardRemovalThrows() {
        final var shardRouting = applyInitializingPrimary();
        final var onShardFailure = indicesService.lastOnShardFailure;
        assertNotNull(onShardFailure);

        // Looking up the index service is the first thing the removal does, so this makes it throw.
        indicesService.failNextIndexServiceLookup = new IllegalStateException("simulated removal failure");
        onShardFailure.accept(new IndexShard.ShardFailure(shardRouting, primaryTerm(shardRouting), "simulated engine failure", null));
        deterministicTaskQueue.runAllRunnableTasks();

        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    public void testUpdateShardDoesNotResendShardStartedWhileRecoveryInFlight() {
        ShardRouting shardRouting = applyInitializingPrimary();
        currentInFlight(shardRouting); // sanity: ticket is live before the state transition below
        MockIndexShard shard = indicesService.getShardOrNull(shardRouting.shardId());
        assertNotNull(shard);

        // The shard reaches POST_RECOVERY locally (IndexShard#postRecovery's own synchronous
        // transition) before the recovery's own completion callback (onRecoveryDone) has run, so the
        // InFlight ticket is still held. A cluster state update for the same (still-initializing)
        // allocation must not have updateShard resend shardStarted on its behalf -- that would be the
        // first shardStarted ever sent for this attempt, racing ahead of recovery's own completion.
        shard.setState(IndexShardState.POST_RECOVERY);
        applyState(stateWithShardRouting(shardRouting));

        verify(shardStateAction, never()).shardStarted(any(), anyLong(), anyString(), any(), any(), any(), any());
        assertTrue(isInFlight(shardRouting));
    }

    public void testUpdateShardResendsShardStartedOnceRecoveryNoLongerInFlight() {
        ShardRouting shardRouting = applyInitializingPrimary();
        MockIndexShard shard = indicesService.getShardOrNull(shardRouting.shardId());
        assertNotNull(shard);

        // Recovery already finished and released its own ticket (independent of whether master
        // actually received the resulting shardStarted, e.g. a master failover lost it), but the
        // cluster state still shows this allocation as initializing. With no InFlight ticket left,
        // updateShard's resend is legitimate.
        indicesClusterStateService.pendingAllocationStates.remove(allocationKey(shardRouting));
        shard.setState(IndexShardState.POST_RECOVERY);
        applyState(stateWithShardRouting(shardRouting));

        verify(shardStateAction).shardStarted(eq(shardRouting), anyLong(), anyString(), any(), any(), any(), any());
    }

    public void testLockWaitSurvivesUnrelatedClusterStateUpdate() {
        ClusterState initial = ClusterStateCreationUtils.state(randomIndexName(), true, ShardRoutingState.INITIALIZING);
        ShardRouting shardRouting = initial.getRoutingNodes().node(initial.nodes().getLocalNodeId()).iterator().next();
        indicesService.failNextCreateShard = new ShardLockObtainFailedException(shardRouting.shardId(), "test lock held");

        applyState(initial);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(deterministicTaskQueue.hasDeferredTasks());

        // An unrelated cluster-state update (same allocation, just a different stateUUID) while the
        // lock-wait is pending must not cause the continuation to give up -- only a genuine
        // allocation change should. The claim survives and uses the fresh state once it wakes up.
        state = ClusterState.builder(state).stateUUID(UUIDs.randomBase64UUID()).build();

        deterministicTaskQueue.runAllTasksInTimeOrder();

        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));
        // InFlight is held through recovery, then replaced with AttemptConcluded once recovery actually finishes.
        assertTrue(isInFlight(shardRouting));
        indicesService.completeRecoveryViaListener();
        assertFalse(isInFlight(shardRouting));
        assertTrue(isAttemptConcluded(shardRouting));
    }

    public void testLockWaitGivesUpWhenAllocationGoesStale() {
        ClusterState initial = ClusterStateCreationUtils.state(randomIndexName(), true, ShardRoutingState.INITIALIZING);
        ShardRouting shardRouting = initial.getRoutingNodes().node(initial.nodes().getLocalNodeId()).iterator().next();
        indicesService.failNextCreateShard = new ShardLockObtainFailedException(shardRouting.shardId(), "test lock held");

        applyState(initial);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(deterministicTaskQueue.hasDeferredTasks());

        // A genuine allocation change while the lock-wait is pending must cause the continuation to
        // give up quietly and clean up its own claim, rather than attempt to create a shard for an
        // allocation that no longer exists.
        ShardRouting newAllocation = TestShardRouting.newShardRouting(
            shardRouting.shardId(),
            shardRouting.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        applyState(stateWithShardRouting(newAllocation));
        int createsAfterCs = indicesService.createShardCalls.get();

        deterministicTaskQueue.runAllTasksInTimeOrder();

        assertThat(indicesService.createShardCalls.get(), equalTo(createsAfterCs));
        assertThat(
            indicesService.getShardOrNull(shardRouting.shardId()).routingEntry().allocationId(),
            equalTo(newAllocation.allocationId())
        );
    }

    public void testLockWaitGivesUpWhenSourceNodeGoesStale() {
        String indexName = randomIndexName();
        ClusterState base = ClusterStateCreationUtils.state(indexName, false, ShardRoutingState.STARTED, ShardRoutingState.INITIALIZING);
        String localNodeId = base.nodes().getLocalNodeId();
        Index index = base.metadata().getProject().index(indexName).getIndex();
        ShardRouting primary = base.routingTable().index(index).shard(0).primaryShard();
        assertTrue(primary.active());
        assertNotEquals(primary.currentNodeId(), localNodeId);
        ShardRouting replica = TestShardRouting.newShardRouting(primary.shardId(), localNodeId, false, ShardRoutingState.INITIALIZING);

        indicesService.failNextCreateShard = new ShardLockObtainFailedException(replica.shardId(), "test lock held");
        applyState(
            ClusterState.builder(base)
                .routingTable(
                    RoutingTable.builder().add(IndexRoutingTable.builder(index).addShard(primary).addShard(replica).build()).build()
                )
                .build()
        );
        assertNull(indicesService.getShardOrNull(replica.shardId()));
        assertTrue(deterministicTaskQueue.hasDeferredTasks());

        // The primary relocates to a node this cluster state doesn't know about (routing changes,
        // DiscoveryNodes doesn't) -- the replica's own routing/allocation id is unchanged, so its
        // InFlight ticket survives the sweep, but the primary can no longer be resolved to an actual node.
        ShardRouting primaryOnUnknownNode = TestShardRouting.newShardRouting(
            primary.shardId(),
            "unknown-node",
            true,
            ShardRoutingState.STARTED
        );
        applyState(
            ClusterState.builder(state)
                .routingTable(
                    RoutingTable.builder()
                        .add(IndexRoutingTable.builder(index).addShard(primaryOnUnknownNode).addShard(replica).build())
                        .build()
                )
                .build()
        );
        assertTrue(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(replica)));
        int createsBefore = indicesService.createShardCalls.get();

        // Recomputing the source node from the current state (not the stale, captured one) must give up
        // quietly -- no source can be found anymore -- rather than recover from the gone primary.
        deterministicTaskQueue.runAllTasksInTimeOrder();

        assertThat(indicesService.createShardCalls.get(), equalTo(createsBefore));
        assertFalse(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(replica)));
    }

    public void testLockWaitUsesRelocatedSourceNode() {
        String indexName = randomIndexName();
        ClusterState base = ClusterStateCreationUtils.state(indexName, false, ShardRoutingState.STARTED, ShardRoutingState.INITIALIZING);
        String localNodeId = base.nodes().getLocalNodeId();
        Index index = base.metadata().getProject().index(indexName).getIndex();
        ShardRouting primary = base.routingTable().index(index).shard(0).primaryShard();
        assertTrue(primary.active());
        assertNotEquals(primary.currentNodeId(), localNodeId);
        ShardRouting replica = TestShardRouting.newShardRouting(primary.shardId(), localNodeId, false, ShardRoutingState.INITIALIZING);

        indicesService.failNextCreateShard = new ShardLockObtainFailedException(replica.shardId(), "test lock held");
        applyState(
            ClusterState.builder(base)
                .routingTable(
                    RoutingTable.builder().add(IndexRoutingTable.builder(index).addShard(primary).addShard(replica).build()).build()
                )
                .build()
        );
        assertNull(indicesService.getShardOrNull(replica.shardId()));
        assertTrue(deterministicTaskQueue.hasDeferredTasks());

        // The primary relocates to a brand new node while the lock-wait is pending. The replica's own
        // routing/allocation id is untouched, so its InFlight ticket survives the sweep.
        DiscoveryNode newPrimaryNode = DiscoveryNodeUtils.builder("new-primary-node").name("new-primary-node").build();
        ShardRouting relocatedPrimary = TestShardRouting.newShardRouting(
            primary.shardId(),
            newPrimaryNode.getId(),
            true,
            ShardRoutingState.STARTED
        );
        applyState(
            ClusterState.builder(state)
                .nodes(DiscoveryNodes.builder(state.nodes()).add(newPrimaryNode))
                .routingTable(
                    RoutingTable.builder()
                        .add(IndexRoutingTable.builder(index).addShard(relocatedPrimary).addShard(replica).build())
                        .build()
                )
                .build()
        );
        assertTrue(indicesClusterStateService.pendingAllocationStates.containsKey(allocationKey(replica)));

        // The retry must recompute and use the relocated primary's new node, not the stale one captured
        // at the original attempt.
        deterministicTaskQueue.runAllTasksInTimeOrder();

        MockIndexShard shard = indicesService.getShardOrNull(replica.shardId());
        assertNotNull(shard);
        assertThat(shard.recoveryState().getSourceNode(), equalTo(newPrimaryNode));
    }

    public void testLockWaitGivesUpWhenNodeShuttingDown() {
        ClusterState initial = ClusterStateCreationUtils.state(randomIndexName(), true, ShardRoutingState.INITIALIZING);
        ShardRouting shardRouting = initial.getRoutingNodes().node(initial.nodes().getLocalNodeId()).iterator().next();
        indicesService.failNextCreateShard = new ShardLockObtainFailedException(shardRouting.shardId(), "test lock held");

        applyState(initial);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(deterministicTaskQueue.hasDeferredTasks());

        // The node starts shutting down while the shard-lock-retry continuation is pending.
        indicesClusterStateService.stop();
        int createsBeforeShutdownRetry = indicesService.createShardCalls.get();

        deterministicTaskQueue.runAllTasksInTimeOrder();

        // Must give up quietly rather than attempt to create a shard after the service has stopped;
        // doApplyClusterState (and hence the sweep) no longer runs once stopped, so pendingAllocationStates
        // can no longer be trusted to reflect currentState's routing/term.
        assertThat(indicesService.createShardCalls.get(), equalTo(createsBeforeShutdownRetry));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
    }

    public void testLockWaitGivesUpAfterTimeout() {
        // A zero timeout means that any failed attempt after the first, once the virtual clock has moved on, exceeds it
        indicesClusterStateService.close();
        indicesClusterStateService = createService(TimeValue.ZERO);
        indicesClusterStateService.start();

        ClusterState initial = ClusterStateCreationUtils.state(randomIndexName(), true, ShardRoutingState.INITIALIZING);
        ShardRouting shardRouting = initial.getRoutingNodes().node(initial.nodes().getLocalNodeId()).iterator().next();
        indicesService.failNextCreateShard = new ShardLockObtainFailedException(shardRouting.shardId(), "test lock held");

        applyState(initial);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(deterministicTaskQueue.hasDeferredTasks());
        assertFalse("no time has passed, so the timeout is not exceeded by the first failure", isFailureReported(shardRouting));

        // The lock is still held when the scheduled retry runs, advancing the virtual clock to its scheduled time in the process.
        indicesService.failNextCreateShard = new ShardLockObtainFailedException(shardRouting.shardId(), "test lock held");
        deterministicTaskQueue.runAllTasksInTimeOrder();

        assertTrue(isFailureReported(shardRouting));
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
    }

    public void testLockWaitRetryBodyFailureReleasesTicketAndReportsToMaster() {
        ClusterState initial = ClusterStateCreationUtils.state(randomIndexName(), true, ShardRoutingState.INITIALIZING);
        ShardRouting shardRouting = initial.getRoutingNodes().node(initial.nodes().getLocalNodeId()).iterator().next();
        indicesService.failNextCreateShard = new ShardLockObtainFailedException(shardRouting.shardId(), "test lock held");

        applyState(initial);
        assertNull(indicesService.getShardOrNull(shardRouting.shardId()));
        assertTrue(deterministicTaskQueue.hasDeferredTasks());

        // Simulate an unexpected exception partway through the retry's own body (the kind of thing
        // findSourceNode could in principle throw). Without a catch around this body, this would leave
        // the InFlight ticket owned forever with nothing left to ever release or recreate it.
        indicesService.failNextIndexServiceLookup = new IllegalStateException("simulated");

        deterministicTaskQueue.runAllTasksInTimeOrder();

        assertTrue(isFailureReported(shardRouting));
        verify(shardStateAction).localShardFailed(eq(shardRouting), anyString(), any(), any(), any());
    }

    // --- helpers ---

    private IndicesClusterStateService createService() {
        return createService(SHARD_LOCK_RETRY_TIMEOUT_SETTING.getDefault(Settings.EMPTY));
    }

    private IndicesClusterStateService createService(TimeValue shardLockRetryTimeout) {
        Set<Setting<?>> settingsSet = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        settingsSet.add(INDICES_RECOVERY_LOCAL_RETRY_ENABLED_SETTING);
        settingsSet.add(INDICES_RECOVERY_LOCAL_RETRY_MAX_ATTEMPTS_SETTING);
        Settings settings = Settings.builder()
            .put(INDICES_RECOVERY_LOCAL_RETRY_ENABLED_SETTING.getKey(), true)
            .put(SHARD_LOCK_RETRY_INTERVAL_SETTING.getKey(), TimeValue.timeValueMillis(1))
            .put(SHARD_LOCK_RETRY_TIMEOUT_SETTING.getKey(), shardLockRetryTimeout)
            .build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, settingsSet);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);

        state = ClusterState.EMPTY_STATE;
        when(clusterService.state()).thenAnswer(ignored -> state);

        indicesService = new RecordingIndicesService();
        return new IndicesClusterStateService(
            settings,
            indicesService,
            clusterService,
            deterministicTaskQueue.getThreadPool(),
            null,
            shardStateAction,
            null,
            null,
            null,
            null,
            mock(PrimaryReplicaSyncer.class),
            RetentionLeaseSyncer.EMPTY,
            null,
            RecoveryMetricsCollector.NOOP
        );
    }

    private ShardRouting applyInitializingPrimary() {
        applyState(ClusterStateCreationUtils.state(randomIndexName(), true, ShardRoutingState.INITIALIZING));
        ShardRouting shardRouting = state.getRoutingNodes().node(state.nodes().getLocalNodeId()).iterator().next();
        assertTrue(shardRouting.primary());
        assertTrue(shardRouting.initializing());
        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));
        return shardRouting;
    }

    /// Like [#applyInitializingPrimary], but adds a second, independent initializing primary (a fresh index) on top
    /// of whatever this node is already tracking, instead of replacing the whole cluster state -- needed to hold two
    /// shards' tickets alive at once. Builds the index directly with an explicit, unique UUID rather than going
    /// through [ClusterStateCreationUtils#state], which always hardcodes the index UUID to "_na_" -- MockIndicesService
    /// keys its indices map by UUID alone, so two such indices (even under different names) would collide and
    /// silently replace one another.
    private ShardRouting applyAdditionalInitializingPrimary() {
        final Index index = new Index(randomIndexName(), randomUUID());
        IndexMetadata indexMetadata = IndexMetadata.builder(index.getName())
            .settings(indexSettings(IndexVersion.current(), index.getUUID(), 1, 0))
            .build();
        ShardId shardId = new ShardId(index, 0);
        ShardRouting newShardRouting = TestShardRouting.newShardRouting(
            shardId,
            state.nodes().getLocalNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        );
        IndexRoutingTable indexRoutingTable = IndexRoutingTable.builder(index).addShard(newShardRouting).build();

        applyState(
            ClusterState.builder(state)
                .metadata(Metadata.builder(state.metadata()).put(indexMetadata, false))
                .routingTable(RoutingTable.builder(state.routingTable()).add(indexRoutingTable).build())
                .build()
        );

        ShardRouting shardRouting = state.getRoutingNodes().node(state.nodes().getLocalNodeId()).getByShardId(shardId);
        assertNotNull(shardRouting);
        assertTrue(shardRouting.primary());
        assertTrue(shardRouting.initializing());
        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));
        return shardRouting;
    }

    private static ShardAllocationId allocationKey(ShardRouting routing) {
        return ShardAllocationId.fromRouting(routing);
    }

    private IndicesClusterStateService.PendingAllocationState.InFlight currentInFlight(ShardRouting routing) {
        var current = indicesClusterStateService.pendingAllocationStates.get(allocationKey(routing));
        assertThat(current, instanceOf(IndicesClusterStateService.PendingAllocationState.InFlight.class));
        return (IndicesClusterStateService.PendingAllocationState.InFlight) current;
    }

    private void setLocalRetryMaxAttempts(int maxAttempts) {
        clusterService.getClusterSettings()
            .applySettings(
                Settings.builder()
                    .put(INDICES_RECOVERY_LOCAL_RETRY_ENABLED_SETTING.getKey(), true)
                    .put(INDICES_RECOVERY_LOCAL_RETRY_MAX_ATTEMPTS_SETTING.getKey(), maxAttempts)
                    .build()
            );
    }

    private void handleRecoveryFailureWithRetry(ShardRouting shardRouting) {
        assertNotNull(indicesService.getShardOrNull(shardRouting.shardId()));
        indicesClusterStateService.handleRecoveryFailure(
            shardRouting,
            RETRY,
            primaryTerm(shardRouting),
            new Exception("simulated recovery failure"),
            currentInFlight(shardRouting)
        );
    }

    /// Fail and retry recovery the given number of times, ending in [AwaitingRecoveryRetry].
    private void handleRecoveryFailureWithRetries(ShardRouting shardRouting, int retries) {
        for (int i = 0; i < retries - 1; i++) {
            handleRecoveryFailureWithRetry(shardRouting);
            deterministicTaskQueue.runAllRunnableTasks();
        }
        handleRecoveryFailureWithRetry(shardRouting);
    }

    private boolean isInFlight(ShardRouting shardRouting) {
        return indicesClusterStateService.pendingAllocationStates.get(
            allocationKey(shardRouting)
        ) instanceof IndicesClusterStateService.PendingAllocationState.InFlight;
    }

    private boolean isAwaitingRecoveryRetry(ShardRouting routing) {
        return indicesClusterStateService.pendingAllocationStates.get(allocationKey(routing)) instanceof AwaitingRecoveryRetry;
    }

    private int awaitingRecoveryRetryCount(ShardRouting routing) {
        var current = indicesClusterStateService.pendingAllocationStates.get(allocationKey(routing));
        assertThat(current, instanceOf(AwaitingRecoveryRetry.class));
        return ((AwaitingRecoveryRetry) current).localRecoveryRetries();
    }

    private boolean isFailureReported(ShardRouting routing) {
        return indicesClusterStateService.pendingAllocationStates.get(
            allocationKey(routing)
        ) instanceof IndicesClusterStateService.PendingAllocationState.FailureReported;
    }

    private boolean isAttemptConcluded(ShardRouting routing) {
        return indicesClusterStateService.pendingAllocationStates.get(allocationKey(routing)) instanceof AttemptConcluded;
    }

    private int attemptConcludedRetryCount(ShardRouting routing) {
        var current = indicesClusterStateService.pendingAllocationStates.get(allocationKey(routing));
        assertThat(current, instanceOf(AttemptConcluded.class));
        return current.localRecoveryRetries();
    }

    private long primaryTerm(ShardRouting shardRouting) {
        return state.metadata().getProject().index(shardRouting.index()).primaryTerm(shardRouting.id());
    }

    private void applyState(ClusterState newState) {
        ClusterState previous = state;
        state = newState;
        indicesClusterStateService.applyClusterState(new ClusterChangedEvent("test", state, previous));
    }

    private ClusterState stateWithShardRouting(ShardRouting shardRouting) {
        Index index = shardRouting.index();
        IndexMetadata indexMetadata = state.metadata().getProject().index(index);
        assertNotNull("index metadata must exist for " + index, indexMetadata);
        IndexRoutingTable indexRoutingTable = IndexRoutingTable.builder(index).addShard(shardRouting).build();
        return ClusterState.builder(state).routingTable(RoutingTable.builder().add(indexRoutingTable).build()).build();
    }

    private ClusterState stateWithIndexClosed(Index index) {
        IndexMetadata current = state.metadata().getProject().index(index);
        IndexMetadata closed = IndexMetadata.builder(current)
            .state(IndexMetadata.State.CLOSE)
            .settings(
                Settings.builder().put(current.getSettings()).put(MetadataIndexStateService.VERIFIED_BEFORE_CLOSE_SETTING.getKey(), true)
            )
            .settingsVersion(current.getSettingsVersion() + 1)
            .build();
        RoutingTable routingTable = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY, state.routingTable())
            .addAsFromOpenToClose(closed)
            .build();
        return ClusterState.builder(state)
            .metadata(Metadata.builder(state.metadata()).put(closed, false))
            .routingTable(routingTable)
            .build();
    }

    /// Simulates the index reopening and the allocator assigning `shardRouting` (a fresh allocation):
    /// reopening and allocation are two separate cluster-state updates in production, but only the
    /// combined end state matters for the tests using this helper.
    private ClusterState stateWithIndexReopenedAndShardRouting(ShardRouting shardRouting) {
        Index index = shardRouting.index();
        IndexMetadata reopened = IndexMetadata.builder(state.metadata().getProject().index(index)).state(IndexMetadata.State.OPEN).build();
        IndexRoutingTable indexRoutingTable = IndexRoutingTable.builder(index).addShard(shardRouting).build();
        return ClusterState.builder(state)
            .metadata(Metadata.builder(state.metadata()).put(reopened, false))
            .routingTable(RoutingTable.builder().add(indexRoutingTable).build())
            .build();
    }

    /// Simulates a restore over an already-open index: same index UUID, different history UUID,
    /// routing rebuilt via the real RoutingTable.Builder#addAsRestore production path.
    private ClusterState stateWithIndexRestoredOverOpen(Index index) {
        IndexMetadata current = state.metadata().getProject().index(index);
        IndexMetadata restored = IndexMetadata.builder(current)
            .settings(Settings.builder().put(current.getSettings()).put(IndexMetadata.SETTING_HISTORY_UUID, UUIDs.randomBase64UUID()))
            .settingsVersion(current.getSettingsVersion() + 1)
            .build();
        SnapshotRecoverySource recoverySource = new SnapshotRecoverySource(
            UUIDs.randomBase64UUID(),
            new Snapshot("repo", new SnapshotId("snap", UUIDs.randomBase64UUID())),
            IndexVersion.current(),
            new IndexId(index.getName(), index.getUUID())
        );
        RoutingTable routingTable = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY, state.routingTable())
            .addAsRestore(restored, recoverySource)
            .build();
        return ClusterState.builder(state)
            .metadata(Metadata.builder(state.metadata()).put(restored, false))
            .routingTable(routingTable)
            .build();
    }

    private ClusterState stateWithPrimaryTermBumped(ShardRouting shardRouting) {
        Index index = shardRouting.index();
        IndexMetadata current = state.metadata().getProject().index(index);
        long newTerm = current.primaryTerm(shardRouting.id()) + 1;
        IndexMetadata bumped = IndexMetadata.builder(current).primaryTerm(shardRouting.id(), newTerm).build();
        return ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(bumped, false)).build();
    }

    private ClusterState stateWithShardMovedOffLocalNode(ShardRouting shardRouting) {
        Index index = shardRouting.index();
        IndexMetadata indexMetadata = state.metadata().getProject().index(index);
        String otherNodeId = null;
        for (DiscoveryNode node : state.nodes()) {
            if (node.getId().equals(state.nodes().getLocalNodeId()) == false) {
                otherNodeId = node.getId();
                break;
            }
        }
        assertNotNull(otherNodeId);
        ShardRouting elsewhere = TestShardRouting.newShardRouting(
            shardRouting.shardId(),
            otherNodeId,
            true,
            ShardRoutingState.INITIALIZING
        );
        IndexRoutingTable indexRoutingTable = IndexRoutingTable.builder(index).addShard(elsewhere).build();
        return ClusterState.builder(state)
            .routingTable(RoutingTable.builder().add(indexRoutingTable).build())
            .metadata(Metadata.builder(state.metadata()).put(indexMetadata, false))
            .build();
    }

    private class RecordingIndicesService extends MockIndicesService {
        final AtomicInteger createShardCalls = new AtomicInteger();
        volatile RuntimeException failNextCreateShard;
        volatile RuntimeException failNextIndexServiceLookup;
        volatile RecoveryListener lastRecoveryListener;
        volatile ShardId lastCreatedShardId;
        volatile Consumer<IndexShard.ShardFailure> lastOnShardFailure;

        @Override
        protected boolean autoCompleteRecovery() {
            // This test drives recovery completion/failure manually via lastRecoveryListener/failRecoveryViaListener.
            return false;
        }

        @Override
        public MockIndexService indexService(Index index) {
            RuntimeException toFail = failNextIndexServiceLookup;
            if (toFail != null) {
                failNextIndexServiceLookup = null;
                throw toFail;
            }
            return super.indexService(index);
        }

        @Override
        public void createShard(
            ProjectId projectId,
            ShardRouting shardRouting,
            PeerRecoveryTargetService recoveryTargetService,
            RecoveryListener recoveryListener,
            RepositoriesService repositoriesService,
            Consumer<IndexShard.ShardFailure> onShardFailure,
            GlobalCheckpointSyncer globalCheckpointSyncer,
            RetentionLeaseSyncer retentionLeaseSyncer,
            DiscoveryNode targetNode,
            DiscoveryNode sourceNode,
            long clusterStateVersion,
            int localRecoveryRetries
        ) throws IOException {
            createShardCalls.incrementAndGet();
            lastRecoveryListener = recoveryListener;
            lastCreatedShardId = shardRouting.shardId();
            lastOnShardFailure = onShardFailure;
            RuntimeException toFail = failNextCreateShard;
            if (toFail != null) {
                failNextCreateShard = null;
                throw toFail;
            }
            super.createShard(
                projectId,
                shardRouting,
                recoveryTargetService,
                recoveryListener,
                repositoriesService,
                onShardFailure,
                globalCheckpointSyncer,
                retentionLeaseSyncer,
                targetNode,
                sourceNode,
                clusterStateVersion,
                localRecoveryRetries
            );
        }

        /// Drives the production path via [RecoveryListener#onRecoveryFailure] rather than calling
        /// [IndicesClusterStateService#handleRecoveryFailure] directly.
        void failRecoveryViaListener(FailureStrategy failureStrategy) {
            assertNotNull("createShard must have captured a RecoveryListener", lastRecoveryListener);
            MockIndexShard shard = getShardOrNull(lastCreatedShardId);
            assertNotNull(shard);
            RecoveryState recoveryState = shard.recoveryState();
            lastRecoveryListener.onRecoveryFailure(
                new RecoveryFailedException(recoveryState, "simulated", new Exception("simulated")),
                failureStrategy
            );
        }

        /// Completes the currently-captured [RecoveryListener] successfully via
        /// [RecoveryListener#onRecoveryDone], so tests can verify the InFlight ticket is released
        /// once recovery actually finishes (it's deliberately held through recovery, not just construction
        /// -- see [#autoCompleteRecovery]).
        void completeRecoveryViaListener() {
            assertNotNull("createShard must have captured a RecoveryListener", lastRecoveryListener);
            MockIndexShard shard = getShardOrNull(lastCreatedShardId);
            assertNotNull(shard);
            lastRecoveryListener.onRecoveryDone(shard.recoveryState(), ShardLongFieldRange.UNKNOWN, ShardLongFieldRange.UNKNOWN);
        }
    }
}
