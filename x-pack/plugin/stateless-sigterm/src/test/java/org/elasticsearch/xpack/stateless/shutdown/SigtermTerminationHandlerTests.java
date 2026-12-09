/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.shutdown;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.ShutdownPersistentTasksStatus;
import org.elasticsearch.cluster.metadata.ShutdownPluginsStatus;
import org.elasticsearch.cluster.metadata.ShutdownShardMigrationStatus;
import org.elasticsearch.cluster.metadata.ShutdownShardSnapshotsStatus;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.node.internal.TerminationHandler;
import org.elasticsearch.readiness.ReadinessRequest;
import org.elasticsearch.readiness.ReadinessService;
import org.elasticsearch.readiness.TransportReadinessAction;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteTransportClient;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.xpack.shutdown.GetShutdownStatusAction;
import org.elasticsearch.xpack.shutdown.PutShutdownNodeAction;
import org.elasticsearch.xpack.shutdown.SingleNodeShutdownStatus;
import org.junit.After;
import org.junit.Before;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.regex.Pattern;

import static org.elasticsearch.action.support.master.MasterNodeRequest.INFINITE_MASTER_NODE_TIMEOUT;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.INDEX_ROLE;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.ML_ROLE;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.SEARCH_ROLE;
import static org.elasticsearch.core.TimeValue.timeValueSeconds;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class SigtermTerminationHandlerTests extends ESTestCase {
    private static final TimeValue DEFAULT_LINGERING_NODE_WARN_THRESHOLD = StatelessSigtermPlugin.LINGERING_NODE_WARN_THRESHOLD_SETTING
        .getDefault(Settings.EMPTY);

    ThreadPool threadPool;

    @Before
    public void setup() {
        threadPool = new TestThreadPool(this.getTestName());
    }

    @After
    public void teardown() {
        terminate(threadPool);
    }

    /**
     * Production runs the lingering node warning on its own timer thread. Tests run it on a thread pool instead, so that it uses
     * deterministic time or is dropped when the test terminates the pool, and no thread outlives the test.
     */
    private static BiConsumer<Runnable, TimeValue> watchdogOn(ThreadPool pool) {
        return (command, delay) -> pool.schedule(command, delay, EsExecutors.DIRECT_EXECUTOR_SERVICE);
    }

    @TestLogging(
        reason = "Testing logging at INFO level",
        value = "org.elasticsearch.xpack.stateless.shutdown.SigtermTerminationHandler:INFO"
    )
    public void testShutdownCompletesImmediate() {
        final TimeValue pollInterval = randomPositiveTimeValue();
        final TimeValue timeout = randomPositiveTimeValue();
        final String nodeId = randomAlphaOfLength(10);
        TestThreadPool threadPool = new TestThreadPool(this.getTestName());

        try (var mockLog = MockLog.capture(SigtermTerminationHandler.class)) {
            Client client = mock(Client.class);
            when(client.threadPool()).thenReturn(threadPool);
            doAnswer(invocation -> {
                PutShutdownNodeAction.Request putRequest = invocation.getArgument(1, PutShutdownNodeAction.Request.class);
                assertEquals(timeout, putRequest.ackTimeout());
                assertEquals(timeout, putRequest.masterNodeTimeout());
                assertThat(putRequest.getNodeId(), equalTo(nodeId));
                assertThat(putRequest.getType(), equalTo(SingleNodeShutdownMetadata.Type.SIGTERM));
                ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
                listener.onResponse(AcknowledgedResponse.TRUE);
                return null; // real method is void
            }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());

            doAnswer(invocation -> {
                GetShutdownStatusAction.Request getRequest = invocation.getArgument(1, GetShutdownStatusAction.Request.class);
                assertThat(getRequest.getNodeIds()[0], equalTo(nodeId));
                assertEquals(INFINITE_MASTER_NODE_TIMEOUT, getRequest.masterNodeTimeout());
                ActionListener<GetShutdownStatusAction.Response> listener = invocation.getArgument(2);
                listener.onResponse(
                    new GetShutdownStatusAction.Response(
                        Collections.singletonList(
                            new SingleNodeShutdownStatus(
                                SingleNodeShutdownMetadata.builder()
                                    .setNodeId(nodeId)
                                    .setNodeEphemeralId(nodeId)
                                    .setType(SingleNodeShutdownMetadata.Type.SIGTERM)
                                    .setReason(this.getTestName())
                                    .setStartedAtMillis(randomNonNegativeLong())
                                    .setGracePeriod(timeout)
                                    .build(),
                                new ShutdownShardMigrationStatus(SingleNodeShutdownMetadata.Status.COMPLETE, 0, 0, 0),
                                ShutdownPersistentTasksStatus.fromRemainingTasks(0, 0),
                                new ShutdownPluginsStatus(true),
                                ShutdownShardSnapshotsStatus.fromShardCounts(0, 0, 0)
                            )
                        )
                    )
                );
                return null; // real method is void
            }).when(client).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "handler started message",
                    SigtermTerminationHandler.class.getCanonicalName(),
                    Level.INFO,
                    "handling graceful shutdown request"
                )
            );
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "handler completed message",
                    SigtermTerminationHandler.class.getCanonicalName(),
                    Level.INFO,
                    "shutdown completed"
                )
            );

            RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
            final var outcome = new SigtermTerminationHandler(
                client,
                threadPool,
                null,
                null,
                pollInterval,
                timeout,
                nodeId,
                new SigtermShutdownMetrics(meterRegistry),
                watchdogOn(threadPool),
                DEFAULT_LINGERING_NODE_WARN_THRESHOLD
            ).handleTermination();

            mockLog.assertAllExpectationsMatched();
            assertThat(outcome, equalTo(TerminationHandler.Outcome.READY));

            verify(client, times(1)).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());
            verify(client, times(1)).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

            assertShutdownAndMigrationMetrics(meterRegistry, SigtermTerminationHandler.ShutdownStatus.COMPLETE, false, true);
        } finally {
            threadPool.shutdownNow();
        }
    }

    public void testMigrationMetricSkippedWhenPutShutdownFails() {
        final TimeValue pollInterval = randomPositiveTimeValue();
        final TimeValue timeout = randomPositiveTimeValue();
        final String nodeId = randomAlphaOfLength(10);

        final var client = mock(Client.class);
        when(client.threadPool()).thenReturn(threadPool);
        doAnswer(invocation -> {
            ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
            listener.onFailure(new RuntimeException("put shutdown failed"));
            return null;
        }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());

        final var meterRegistry = new RecordingMeterRegistry();
        final var outcome = new SigtermTerminationHandler(
            client,
            threadPool,
            null,
            null,
            pollInterval,
            timeout,
            nodeId,
            new SigtermShutdownMetrics(meterRegistry),
            watchdogOn(threadPool),
            DEFAULT_LINGERING_NODE_WARN_THRESHOLD
        ).handleTermination();
        assertThat(outcome, equalTo(TerminationHandler.Outcome.NOT_READY));

        final List<Measurement> shutdownMeasurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SigtermShutdownMetrics.SHUTDOWN_DURATION_HISTOGRAM);
        assertThat(shutdownMeasurements, hasSize(1));
        assertThat(
            shutdownMeasurements.getFirst().attributes().get(SigtermShutdownMetrics.ATTRIBUTE_NAME_STATUS),
            equalTo(SigtermTerminationHandler.ShutdownStatus.FAILED.name().toLowerCase(Locale.ROOT))
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SigtermShutdownMetrics.SHARD_MIGRATION_DURATION_HISTOGRAM),
            hasSize(0)
        );
    }

    public void testMigrationMetricNotCompletedWhenGetShutdownFails() {
        final TimeValue pollInterval = randomPositiveTimeValue();
        final TimeValue timeout = randomPositiveTimeValue();
        final String nodeId = randomAlphaOfLength(10);

        final var client = mock(Client.class);
        when(client.threadPool()).thenReturn(threadPool);
        doAnswer(invocation -> {
            ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
            listener.onResponse(AcknowledgedResponse.TRUE);
            return null;
        }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());
        doAnswer(invocation -> {
            ActionListener<GetShutdownStatusAction.Response> listener = invocation.getArgument(2);
            listener.onFailure(new RuntimeException("get shutdown status failed"));
            return null;
        }).when(client).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

        final var meterRegistry = new RecordingMeterRegistry();
        final var outcome = new SigtermTerminationHandler(
            client,
            threadPool,
            null,
            null,
            pollInterval,
            timeout,
            nodeId,
            new SigtermShutdownMetrics(meterRegistry),
            watchdogOn(threadPool),
            DEFAULT_LINGERING_NODE_WARN_THRESHOLD
        ).handleTermination();
        assertThat(outcome, equalTo(TerminationHandler.Outcome.NOT_READY));

        final List<Measurement> migrationMeasurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SigtermShutdownMetrics.SHARD_MIGRATION_DURATION_HISTOGRAM);
        assertThat(migrationMeasurements, hasSize(1));
        assertThat(
            migrationMeasurements.getFirst().attributes().get(SigtermShutdownMetrics.ATTRIBUTE_NAME_MIGRATION_COMPLETED),
            equalTo(false)
        );

        final List<Measurement> shutdownMeasurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SigtermShutdownMetrics.SHUTDOWN_DURATION_HISTOGRAM);
        assertThat(shutdownMeasurements, hasSize(1));
        assertThat(shutdownMeasurements.getFirst().attributes().get(SigtermShutdownMetrics.ATTRIBUTE_NAME_TIMED_OUT), equalTo(false));
    }

    public void testMigrationMetricUsesMigrationCompleteTimeBeforeOverallComplete() throws Exception {
        final var taskQueue = new DeterministicTaskQueue(new Random(random().nextLong()));
        taskQueue.setExecutionDelayVariabilityMillis(0);
        final var deterministicThreadPool = taskQueue.getThreadPool();
        final TimeValue pollInterval = TimeValue.timeValueMillis(5);
        final TimeValue timeout = timeValueSeconds(10);
        final String nodeId = randomAlphaOfLength(10);
        // Capture on the test thread, the GetShutdownStatus mock may run on the handler thread.
        final String reason = getTestName();

        // Three polls: migration COMPLETE on the second, plugins ready only on the last.
        // Migration lasts 1 * pollInterval; overall shutdown lasts 2 * pollInterval.
        final int totalPolls = 3;
        final var rounds = new AtomicInteger(totalPolls);

        final var client = mock(Client.class);
        when(client.threadPool()).thenReturn(deterministicThreadPool);
        doAnswer(invocation -> {
            ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
            listener.onResponse(AcknowledgedResponse.TRUE);
            return null;
        }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());

        doAnswer(invocation -> {
            int remaining = rounds.decrementAndGet();
            final boolean migrationComplete = remaining <= 1; // incomplete on first poll, complete from second onward
            final boolean pluginsReady = remaining == 0;
            ActionListener<GetShutdownStatusAction.Response> listener = invocation.getArgument(2);
            listener.onResponse(
                new GetShutdownStatusAction.Response(
                    Collections.singletonList(
                        new SingleNodeShutdownStatus(
                            SingleNodeShutdownMetadata.builder()
                                .setNodeId(nodeId)
                                .setNodeEphemeralId(nodeId)
                                .setType(SingleNodeShutdownMetadata.Type.SIGTERM)
                                .setReason(reason)
                                .setStartedAtMillis(randomNonNegativeLong())
                                .setGracePeriod(timeout)
                                .build(),
                            new ShutdownShardMigrationStatus(
                                migrationComplete
                                    ? SingleNodeShutdownMetadata.Status.COMPLETE
                                    : SingleNodeShutdownMetadata.Status.IN_PROGRESS,
                                0,
                                0,
                                0
                            ),
                            ShutdownPersistentTasksStatus.fromRemainingTasks(0, 0),
                            new ShutdownPluginsStatus(pluginsReady),
                            ShutdownShardSnapshotsStatus.fromShardCounts(0, 0, 0)
                        )
                    )
                )
            );
            return null;
        }).when(client).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

        final var meterRegistry = new RecordingMeterRegistry();
        final var handler = new SigtermTerminationHandler(
            client,
            deterministicThreadPool,
            null,
            null,
            pollInterval,
            timeout,
            nodeId,
            new SigtermShutdownMetrics(meterRegistry),
            watchdogOn(threadPool),
            DEFAULT_LINGERING_NODE_WARN_THRESHOLD
        );

        // handleTermination blocks on a latch while deferred polls are scheduled. Drive the queue from this thread.
        // First poll runs synchronously on the handler thread and schedules (totalPolls - 1) deferred polls.
        final var outcome = new AtomicReference<TerminationHandler.Outcome>();
        final var handlerThread = new Thread(() -> outcome.set(handler.handleTermination()), "sigterm-handler");
        handlerThread.start();
        assertBusy(() -> assertTrue("first poll should have scheduled the next deferred poll", taskQueue.hasDeferredTasks()));
        for (int i = 0; i < totalPolls - 1; i++) {
            assertTrue("expected deferred poll " + (i + 1), taskQueue.hasDeferredTasks());
            taskQueue.advanceTime();
            taskQueue.runAllRunnableTasks();
        }
        assertFalse("no further deferred polls after overall COMPLETE", taskQueue.hasDeferredTasks());
        assertFalse(taskQueue.hasRunnableTasks());
        safeJoin(handlerThread);
        assertThat(outcome.get(), equalTo(TerminationHandler.Outcome.READY));

        verify(client, times(totalPolls)).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

        final List<Measurement> migrationMeasurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SigtermShutdownMetrics.SHARD_MIGRATION_DURATION_HISTOGRAM);
        assertThat(migrationMeasurements, hasSize(1));
        assertThat(migrationMeasurements.getFirst().getDouble(), equalTo(pollInterval.millis() / 1000.0));
        assertThat(
            migrationMeasurements.getFirst().attributes().get(SigtermShutdownMetrics.ATTRIBUTE_NAME_MIGRATION_COMPLETED),
            equalTo(true)
        );

        final List<Measurement> shutdownMeasurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SigtermShutdownMetrics.SHUTDOWN_DURATION_HISTOGRAM);
        assertThat(shutdownMeasurements, hasSize(1));
        assertThat(shutdownMeasurements.getFirst().getDouble(), equalTo((totalPolls - 1L) * pollInterval.millis() / 1000.0));
        assertThat(
            shutdownMeasurements.getFirst().attributes().get(SigtermShutdownMetrics.ATTRIBUTE_NAME_STATUS),
            equalTo(SigtermTerminationHandler.ShutdownStatus.COMPLETE.name().toLowerCase(Locale.ROOT))
        );
        assertThat(shutdownMeasurements.getFirst().attributes().get(SigtermShutdownMetrics.ATTRIBUTE_NAME_TIMED_OUT), equalTo(false));
    }

    /**
     * Once the shard migration is complete, a node that is still running after
     * the configured threshold logs one warning that includes the last polled shutdown status. The warning outlives the handler, since
     * the hang may be later in the shutdown. It runs on its own watchdog queue, since the hang may be after the node thread pool shut down.
     */
    public void testWarnsWhenNodeStillRunningLongAfterMigrationComplete() throws Exception {
        final var taskQueue = new DeterministicTaskQueue(new Random(random().nextLong()));
        taskQueue.setExecutionDelayVariabilityMillis(0);
        final var deterministicThreadPool = taskQueue.getThreadPool();
        final var watchdogQueue = new DeterministicTaskQueue(new Random(random().nextLong()));
        watchdogQueue.setExecutionDelayVariabilityMillis(0);
        final TimeValue pollInterval = TimeValue.timeValueMillis(5);
        final TimeValue timeout = timeValueSeconds(10);
        final String nodeId = randomAlphaOfLength(10);
        final String reason = getTestName();
        final TimeValue lingeringThreshold = TimeValue.timeValueMinutes(randomIntBetween(1, 120));

        // Migration is complete on both polls and the handler finishes on the second, so the warning is scheduled once, by the first poll.
        final var polls = new AtomicInteger();
        // The handler thread queues the warning and then the next poll, and the task queues are not thread safe. Wait for both before
        // driving the queues from this thread.
        final var firstPollHandled = new CountDownLatch(1);

        final var client = mock(Client.class);
        when(client.threadPool()).thenReturn(deterministicThreadPool);
        doAnswer(invocation -> {
            ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
            listener.onResponse(AcknowledgedResponse.TRUE);
            return null;
        }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());
        doAnswer(invocation -> {
            final boolean pluginsReady = polls.incrementAndGet() > 1;
            ActionListener<GetShutdownStatusAction.Response> listener = invocation.getArgument(2);
            listener.onResponse(
                new GetShutdownStatusAction.Response(
                    Collections.singletonList(
                        new SingleNodeShutdownStatus(
                            SingleNodeShutdownMetadata.builder()
                                .setNodeId(nodeId)
                                .setNodeEphemeralId(nodeId)
                                .setType(SingleNodeShutdownMetadata.Type.SIGTERM)
                                .setReason(reason)
                                .setStartedAtMillis(randomNonNegativeLong())
                                .setGracePeriod(timeout)
                                .build(),
                            new ShutdownShardMigrationStatus(SingleNodeShutdownMetadata.Status.COMPLETE, 0, 0, 0),
                            ShutdownPersistentTasksStatus.fromRemainingTasks(0, 0),
                            new ShutdownPluginsStatus(pluginsReady),
                            ShutdownShardSnapshotsStatus.fromShardCounts(0, 0, 0)
                        )
                    )
                )
            );
            firstPollHandled.countDown();
            return null;
        }).when(client).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

        final var handler = new SigtermTerminationHandler(
            client,
            deterministicThreadPool,
            null,
            null,
            pollInterval,
            timeout,
            nodeId,
            new SigtermShutdownMetrics(new RecordingMeterRegistry()),
            watchdogOn(watchdogQueue.getThreadPool()),
            lingeringThreshold
        );

        try (var mockLog = MockLog.capture(SigtermTerminationHandler.class)) {
            mockLog.addExpectation(
                new MockLog.PatternSeenEventExpectation(
                    "lingering node warning with last status",
                    SigtermTerminationHandler.class.getCanonicalName(),
                    Level.WARN,
                    "(?s).*node \\["
                        + nodeId
                        + "\\] is still running \\["
                        + Pattern.quote(lingeringThreshold.toString())
                        + "\\] after its shard migration for shutdown completed, "
                        + "last polled shutdown status \\[.*"
                        + Pattern.quote(reason)
                        + ".*\\].*"
                )
            );

            final var outcome = new AtomicReference<TerminationHandler.Outcome>();
            final var handlerThread = new Thread(() -> outcome.set(handler.handleTermination()), "sigterm-handler");
            handlerThread.start();
            safeAwait(firstPollHandled);
            assertTrue("first poll should have scheduled the next poll", taskQueue.hasDeferredTasks());
            taskQueue.advanceTime();
            taskQueue.runAllRunnableTasks();
            safeJoin(handlerThread);
            assertThat(outcome.get(), equalTo(TerminationHandler.Outcome.READY));
            assertFalse("the warning must not depend on the node thread pool", taskQueue.hasDeferredTasks());
            assertFalse(taskQueue.hasRunnableTasks());

            assertTrue("the warning stays scheduled after the handler returns", watchdogQueue.hasDeferredTasks());
            assertFalse("the warning must not fire before the threshold", watchdogQueue.hasRunnableTasks());
            watchdogQueue.advanceTime();
            assertThat(watchdogQueue.getCurrentTimeMillis(), equalTo(lingeringThreshold.millis()));
            watchdogQueue.runRandomTask();
            assertFalse("the warning is scheduled only once", watchdogQueue.hasRunnableTasks() || watchdogQueue.hasDeferredTasks());
            mockLog.assertAllExpectationsMatched();
        }
    }

    /**
     * The lingering node warning must run even after the node has shut down its thread pool, and must not keep the process alive, so it
     * runs on a daemon thread of its own. That thread must stop once the warning has run.
     */
    public void testRunOnOwnTimerRunsOnceOnDaemonThreadThenStopsIt() {
        final String threadName = randomAlphaOfLength(10);
        final var ranOn = new AtomicReference<Thread>();
        final var ran = new CountDownLatch(1);

        SigtermTerminationHandler.runOnOwnTimer(threadName, () -> {
            ranOn.set(Thread.currentThread());
            ran.countDown();
        }, TimeValue.timeValueMillis(randomIntBetween(0, 100)));

        safeAwait(ran);
        final Thread timerThread = ranOn.get();
        assertThat(timerThread.getName(), equalTo(threadName));
        assertTrue("the timer thread must not keep the process alive", timerThread.isDaemon());
        safeJoin(timerThread);
    }

    public void testShutdownTimeoutRecordsTimedOutMetrics() {
        final TimeValue pollInterval = TimeValue.timeValueMillis(5);
        // Short timeout so the test waits for the latch to expire rather than for shutdown to complete.
        final TimeValue timeout = TimeValue.timeValueMillis(100);
        final String nodeId = randomAlphaOfLength(10);

        final var testThreadPool = new TestThreadPool(this.getTestName());
        try {
            final var client = mock(Client.class);
            when(client.threadPool()).thenReturn(testThreadPool);
            doAnswer(invocation -> {
                ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
                listener.onResponse(AcknowledgedResponse.TRUE);
                return null;
            }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());

            doAnswer(invocation -> {
                ActionListener<GetShutdownStatusAction.Response> listener = invocation.getArgument(2);
                listener.onResponse(
                    new GetShutdownStatusAction.Response(
                        Collections.singletonList(
                            new SingleNodeShutdownStatus(
                                SingleNodeShutdownMetadata.builder()
                                    .setNodeId(nodeId)
                                    .setNodeEphemeralId(nodeId)
                                    .setType(SingleNodeShutdownMetadata.Type.SIGTERM)
                                    .setReason(this.getTestName())
                                    .setStartedAtMillis(randomNonNegativeLong())
                                    .setGracePeriod(timeout)
                                    .build(),
                                // Keep migration incomplete so overall status never reaches COMPLETE before the timeout.
                                new ShutdownShardMigrationStatus(SingleNodeShutdownMetadata.Status.IN_PROGRESS, 0, 0, 0),
                                ShutdownPersistentTasksStatus.fromRemainingTasks(0, 0),
                                new ShutdownPluginsStatus(true),
                                ShutdownShardSnapshotsStatus.fromShardCounts(0, 0, 0)
                            )
                        )
                    )
                );
                return null;
            }).when(client).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

            final var meterRegistry = new RecordingMeterRegistry();
            final var outcome = new SigtermTerminationHandler(
                client,
                testThreadPool,
                null,
                null,
                pollInterval,
                timeout,
                nodeId,
                new SigtermShutdownMetrics(meterRegistry),
                watchdogOn(testThreadPool),
                DEFAULT_LINGERING_NODE_WARN_THRESHOLD
            ).handleTermination();
            assertThat(outcome, equalTo(TerminationHandler.Outcome.NOT_READY));

            assertShutdownAndMigrationMetrics(meterRegistry, SigtermTerminationHandler.ShutdownStatus.IN_PROGRESS, true, false);

            final List<Measurement> shutdownMeasurements = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SigtermShutdownMetrics.SHUTDOWN_DURATION_HISTOGRAM);
            assertThat(shutdownMeasurements.getFirst().getDouble(), greaterThanOrEqualTo(timeout.millis() / 1000.0));
        } finally {
            // Polling outlives the timeout. Wait for the in-flight poll so the warning it logs when its reschedule is rejected cannot
            // leak into the next test's MockLog.
            terminate(testThreadPool);
        }
    }

    /**
     * A failed status poll after an incomplete status leaves the node not ready.
     */
    public void testStatusPollFailureAfterIncompleteStatusIsNotReady() {
        final TimeValue timeout = timeValueSeconds(10);
        final String nodeId = randomAlphaOfLength(10);
        final var polls = new AtomicInteger();

        final var client = mock(Client.class);
        when(client.threadPool()).thenReturn(threadPool);
        doAnswer(invocation -> {
            ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
            listener.onResponse(AcknowledgedResponse.TRUE);
            return null;
        }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());
        doAnswer(invocation -> {
            ActionListener<GetShutdownStatusAction.Response> listener = invocation.getArgument(2);
            if (polls.getAndIncrement() == 0) {
                listener.onResponse(statusResponse(nodeId, timeout, SingleNodeShutdownMetadata.Status.IN_PROGRESS, true));
            } else {
                listener.onFailure(new RuntimeException("get shutdown status failed"));
            }
            return null;
        }).when(client).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

        final var outcome = new SigtermTerminationHandler(
            client,
            threadPool,
            null,
            null,
            TimeValue.timeValueMillis(5),
            timeout,
            nodeId,
            SigtermShutdownMetrics.NOOP,
            watchdogOn(threadPool),
            DEFAULT_LINGERING_NODE_WARN_THRESHOLD
        ).handleTermination();

        assertThat(outcome, equalTo(TerminationHandler.Outcome.NOT_READY));
        assertThat(polls.get(), equalTo(2));
    }

    public void testMissingShutdownRecordOnFirstPollIsNotReady() {
        assertMissingRecordIsNotReady(false);
    }

    public void testMissingShutdownRecordAfterIncompleteStatusIsNotReady() {
        assertMissingRecordIsNotReady(true);
    }

    private void assertMissingRecordIsNotReady(boolean incompleteFirst) {
        final TimeValue timeout = timeValueSeconds(10);
        final String nodeId = randomAlphaOfLength(10);
        final var polls = new AtomicInteger();

        final var client = mock(Client.class);
        when(client.threadPool()).thenReturn(threadPool);
        doAnswer(invocation -> {
            ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
            listener.onResponse(AcknowledgedResponse.TRUE);
            return null;
        }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());
        doAnswer(invocation -> {
            ActionListener<GetShutdownStatusAction.Response> listener = invocation.getArgument(2);
            final int poll = polls.getAndIncrement();
            if (incompleteFirst && poll == 0) {
                listener.onResponse(statusResponse(nodeId, timeout, SingleNodeShutdownMetadata.Status.IN_PROGRESS, true));
            } else {
                listener.onResponse(new GetShutdownStatusAction.Response(List.of()));
            }
            return null;
        }).when(client).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

        final var meterRegistry = new RecordingMeterRegistry();
        try (var mockLog = MockLog.capture(SigtermTerminationHandler.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "missing shutdown record",
                    SigtermTerminationHandler.class.getCanonicalName(),
                    Level.WARN,
                    "no shutdown record found for this node, ending shutdown status polling"
                )
            );
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no generic poll failure",
                    SigtermTerminationHandler.class.getCanonicalName(),
                    Level.WARN,
                    "failed to get shutdown status*"
                )
            );

            final var outcome = new SigtermTerminationHandler(
                client,
                threadPool,
                null,
                null,
                TimeValue.timeValueMillis(5),
                timeout,
                nodeId,
                new SigtermShutdownMetrics(meterRegistry),
                watchdogOn(threadPool),
                DEFAULT_LINGERING_NODE_WARN_THRESHOLD
            ).handleTermination();

            mockLog.assertAllExpectationsMatched();
            assertThat(outcome, equalTo(TerminationHandler.Outcome.NOT_READY));
        }

        assertThat(polls.get(), equalTo(incompleteFirst ? 2 : 1));
        assertShutdownAndMigrationMetrics(
            meterRegistry,
            incompleteFirst ? SigtermTerminationHandler.ShutdownStatus.IN_PROGRESS : SigtermTerminationHandler.ShutdownStatus.UNKNOWN,
            false,
            false
        );
    }

    /**
     * Completed shard migration is not enough: on timeout, the node is ready only if the overall status was complete.
     */
    public void testTimeoutWithMigrationCompleteButOverallIncompleteIsNotReady() {
        final TimeValue timeout = TimeValue.timeValueMillis(100);
        final String nodeId = randomAlphaOfLength(10);

        final var client = mock(Client.class);
        when(client.threadPool()).thenReturn(threadPool);
        doAnswer(invocation -> {
            ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
            listener.onResponse(AcknowledgedResponse.TRUE);
            return null;
        }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());
        doAnswer(invocation -> {
            ActionListener<GetShutdownStatusAction.Response> listener = invocation.getArgument(2);
            // plugins never ready, so the overall status never reaches COMPLETE
            listener.onResponse(statusResponse(nodeId, timeout, SingleNodeShutdownMetadata.Status.COMPLETE, false));
            return null;
        }).when(client).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

        final var outcome = new SigtermTerminationHandler(
            client,
            threadPool,
            null,
            null,
            TimeValue.timeValueMillis(5),
            timeout,
            nodeId,
            SigtermShutdownMetrics.NOOP,
            watchdogOn(threadPool),
            DEFAULT_LINGERING_NODE_WARN_THRESHOLD
        ).handleTermination();

        assertThat(outcome, equalTo(TerminationHandler.Outcome.NOT_READY));
    }

    /**
     * An interrupt while waiting for the shutdown status throws, with the interrupt status restored.
     */
    public void testInterruptedWhileWaitingThrows() {
        final var putSent = new CountDownLatch(1);
        final var client = mock(Client.class);
        when(client.threadPool()).thenReturn(threadPool);
        doAnswer(invocation -> {
            putSent.countDown(); // never responds, so the handler waits until interrupted
            return null;
        }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());

        final var handler = new SigtermTerminationHandler(
            client,
            threadPool,
            null,
            null,
            TimeValue.timeValueMillis(5),
            TimeValue.timeValueHours(1),
            randomAlphaOfLength(10),
            SigtermShutdownMetrics.NOOP,
            watchdogOn(threadPool),
            DEFAULT_LINGERING_NODE_WARN_THRESHOLD
        );
        final var thrown = new AtomicReference<RuntimeException>();
        final var interruptedAtEnd = new AtomicBoolean();
        final var handlerThread = new Thread(() -> {
            try {
                handler.handleTermination();
            } catch (RuntimeException e) {
                thrown.set(e);
                interruptedAtEnd.set(Thread.currentThread().isInterrupted());
            }
        }, "sigterm-handler");
        handlerThread.start();
        safeAwait(putSent);
        handlerThread.interrupt();
        safeJoin(handlerThread);

        assertThat(thrown.get(), notNullValue());
        assertThat(thrown.get().getCause(), instanceOf(InterruptedException.class));
        assertTrue(interruptedAtEnd.get());
    }

    private static GetShutdownStatusAction.Response statusResponse(
        String nodeId,
        TimeValue gracePeriod,
        SingleNodeShutdownMetadata.Status migrationStatus,
        boolean pluginsReady
    ) {
        return new GetShutdownStatusAction.Response(
            Collections.singletonList(
                new SingleNodeShutdownStatus(
                    SingleNodeShutdownMetadata.builder()
                        .setNodeId(nodeId)
                        .setNodeEphemeralId(nodeId)
                        .setType(SingleNodeShutdownMetadata.Type.SIGTERM)
                        .setReason("test")
                        .setStartedAtMillis(randomNonNegativeLong())
                        .setGracePeriod(gracePeriod)
                        .build(),
                    new ShutdownShardMigrationStatus(migrationStatus, 0, 0, 0),
                    ShutdownPersistentTasksStatus.fromRemainingTasks(0, 0),
                    new ShutdownPluginsStatus(pluginsReady),
                    ShutdownShardSnapshotsStatus.fromShardCounts(0, 0, 0)
                )
            )
        );
    }

    public void testShutdownStalledRequiresPolling() {
        shutdownRequiresPolling(SingleNodeShutdownMetadata.Status.STALLED, SingleNodeShutdownMetadata.Status.COMPLETE);
    }

    public void testShutdownRequestPollingThenCompletes() {
        shutdownRequiresPolling(SingleNodeShutdownMetadata.Status.IN_PROGRESS, SingleNodeShutdownMetadata.Status.COMPLETE);
    }

    public void testShutdownRequestPollingThenStalls() {
        shutdownRequiresPolling(SingleNodeShutdownMetadata.Status.IN_PROGRESS, SingleNodeShutdownMetadata.Status.COMPLETE);
    }

    public void testShutdownNotStartedThenCompletes() {
        shutdownRequiresPolling(SingleNodeShutdownMetadata.Status.NOT_STARTED, SingleNodeShutdownMetadata.Status.COMPLETE);
    }

    public void testShutdownBlockEarly() {
        assertShutdownBlock(ClusterState.EMPTY_STATE, l -> { fail("no listener should be added with no nodes in cluster state"); }, l -> {
            fail("no listener should be removed with no nodes in cluster state");
        }, (node, handler) -> { fail("no readiness requests should be made with no nodes in cluster state"); });
    }

    public void testShutdownBlockAlreadyReady() {
        ClusterState initialState = createClusterState(
            "local-node",
            Map.of("local-node", Set.of(INDEX_ROLE), "other-node", Set.of(INDEX_ROLE))
        );
        assertShutdownBlock(initialState, l -> {}, l -> {}, (node, handler) -> {
            assertThat(node.getId(), equalTo("other-node"));
            handler.handleResponse(ActionResponse.Empty.INSTANCE);
        });
    }

    public void testShutdownBlockIgnoreOtherRoles() {
        ClusterState initialState = createClusterState("local-node", Map.of("local-node", Set.of(INDEX_ROLE)));
        AtomicReference<ClusterStateListener> listenerRef = new AtomicReference<>();
        CountDownLatch listeningLatch = new CountDownLatch(1);
        Thread shutdownThread = new Thread(() -> assertShutdownBlock(initialState, l -> {
            listenerRef.compareAndSet(null, l);
            listeningLatch.countDown();
        }, l -> assertThat(l, is(listenerRef.getAndSet(null))), (node, handler) -> {
            assertThat(node.getId(), not(equalTo("other-node")));
            if (node.getId().equals("ready-node")) {
                handler.handleResponse(ActionResponse.Empty.INSTANCE);
            }

        }));
        shutdownThread.start();
        safeAwait(listeningLatch);

        ClusterState newClusterState = createClusterState(
            "local-node",
            Map.of("local-node", Set.of(INDEX_ROLE), "other-node", Set.of(SEARCH_ROLE), "ready-node", Set.of(INDEX_ROLE))
        );
        ClusterChangedEvent otherNodeAdded = new ClusterChangedEvent("test", newClusterState, initialState);
        listenerRef.get().clusterChanged(otherNodeAdded);

        safeJoin(shutdownThread);
    }

    public void testShutdownBlockMultipleMatchingNodesFirstReadyWins() {
        ClusterState initialState = createClusterState(
            "local-node",
            Map.of("local-node", Set.of(INDEX_ROLE), "speedy-node-1", Set.of(INDEX_ROLE), "pokey-node-2", Set.of(INDEX_ROLE))
        );

        AtomicInteger node1Counter = new AtomicInteger();
        AtomicInteger node2Counter = new AtomicInteger();

        CountDownLatch node1Responded = new CountDownLatch(1);
        CountDownLatch node2Responded = new CountDownLatch(1);

        assertShutdownBlock(initialState, l -> {}, l -> {}, (node, handler) -> {
            if (node.getId().equals("speedy-node-1")) {
                node1Counter.incrementAndGet();
                handler.handleResponse(ActionResponse.Empty.INSTANCE);
                node1Responded.countDown();
            } else if (node.getId().equals("pokey-node-2")) {
                node2Counter.incrementAndGet();
                // Simulate a very long delay by just never calling the handler
                node2Responded.countDown();
            } else {
                fail("Unexpected node id " + node.getId());
            }
        });

        safeAwait(node1Responded);
        safeAwait(node2Responded);

        // At least one request to each node
        assertThat(node1Counter.get(), greaterThanOrEqualTo(1));
        assertThat(node2Counter.get(), greaterThanOrEqualTo(1));
    }

    public void testShutdownBlockReadinessFailureThenSuccess() {
        // Single replacement node that fails first readiness, then succeeds on retry
        ClusterState initialState = createClusterState(
            "local-node",
            Map.of("local-node", Set.of(INDEX_ROLE), "replacement", Set.of(INDEX_ROLE))
        );

        AtomicInteger attempts = new AtomicInteger();

        assertShutdownBlock(initialState, l -> {}, l -> {}, (node, handler) -> {
            assertThat(node.getId(), equalTo("replacement"));
            int attempt = attempts.incrementAndGet();
            if (attempt == 1) {
                handler.handleException(new TransportException("simulated failure"));
            } else {
                handler.handleResponse(ActionResponse.Empty.INSTANCE);
            }
        });

        assertThat(attempts.get(), greaterThanOrEqualTo(2));
    }

    public void testShutdownBlockNoDuplicateReadinessRequestsPerNode() {
        // Same node appears as added multiple times; pendingNodes should prevent duplicate outstanding checks
        ClusterState initialState = createClusterState("local-node", Map.of("local-node", Set.of(INDEX_ROLE)));

        AtomicReference<ClusterStateListener> listenerRef = new AtomicReference<>();
        CountDownLatch listenerAdded = new CountDownLatch(1);
        AtomicInteger readinessRequests = new AtomicInteger();

        Thread shutdownThread = new Thread(() -> assertShutdownBlock(initialState, l -> {
            assertTrue(listenerRef.compareAndSet(null, l));
            listenerAdded.countDown();
        }, l -> assertThat(l, is(listenerRef.getAndSet(null))), (node, handler) -> {
            assertThat(node.getId(), equalTo("ready-node"));
            int count = readinessRequests.incrementAndGet();
            // Only respond once, but we assert below that there was only one outstanding request
            if (count == 1) {
                handler.handleResponse(ActionResponse.Empty.INSTANCE);
            }
        }));
        shutdownThread.start();
        safeAwait(listenerAdded);
        ClusterStateListener listener = listenerRef.get();

        // First cluster state with ready-node
        ClusterState withReadyNode = createClusterState(
            "local-node",
            Map.of("local-node", Set.of(INDEX_ROLE), "ready-node", Set.of(INDEX_ROLE))
        );
        ClusterChangedEvent event1 = new ClusterChangedEvent("add ready-node", withReadyNode, initialState);

        listener.clusterChanged(event1);
        // Simulate another nodesChanged event that again "adds" the same node
        listener.clusterChanged(event1);

        safeJoin(shutdownThread);

        // Only a single readiness check should be in flight per node id
        assertThat(readinessRequests.get(), equalTo(1));
    }

    public void testShutdownBlockScaleToZero() {
        // ML nodes are allowed to scale to zero, so shutdown should not be blocked even without a replacement
        ClusterState initialState = createClusterState("local-node", Map.of("local-node", Set.of(ML_ROLE)));
        assertShutdownBlock(initialState, l -> fail("no listener should be added when scaling to zero"), l -> {
            fail("no listener should be removed when scaling to zero");
        }, (node, handler) -> fail("no readiness requests should be made when scaling to zero"));
    }

    private ClusterState createClusterState(String localNode, Map<String, Set<DiscoveryNodeRole>> nodeToRole) {
        ClusterState.Builder builder = ClusterState.builder(ClusterState.EMPTY_STATE);
        DiscoveryNodes.Builder nodesBuilder = DiscoveryNodes.builder();
        nodesBuilder.localNodeId(localNode);
        for (var entry : nodeToRole.entrySet()) {
            nodesBuilder.add(DiscoveryNodeUtils.builder(entry.getKey()).roles(entry.getValue()).build());
        }
        builder.nodes(nodesBuilder);
        return builder.build();
    }

    private void assertShutdownBlock(
        ClusterState initialState,
        Consumer<ClusterStateListener> addListener,
        Consumer<ClusterStateListener> removeListener,
        BiConsumer<DiscoveryNode, TransportResponseHandler<ActionResponse.Empty>> readinessCheck
    ) {
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getSettings()).thenReturn(Settings.builder().put(ReadinessService.PORT.getKey(), "0").build());
        when(clusterService.state()).thenAnswer(invocation -> initialState);
        doAnswer(answer -> {
            var listener = answer.getArgument(0, ClusterStateListener.class);
            addListener.accept(listener);
            return null;
        }).when(clusterService).addListener(any());
        doAnswer(answer -> {
            var listener = answer.getArgument(0, ClusterStateListener.class);
            removeListener.accept(listener);
            return null;
        }).when(clusterService).removeListener(any());
        RemoteTransportClient remoteClient = new RemoteTransportClient() {
            @Override
            public <T extends TransportResponse> void sendRequest(
                DiscoveryNode node,
                String action,
                TransportRequest request,
                TransportResponseHandler<T> handler
            ) {
                assertThat(action, equalTo(TransportReadinessAction.TYPE.name()));
                assertThat(request.getClass(), equalTo(ReadinessRequest.class));
                @SuppressWarnings("unchecked")
                var readinessHandler = (TransportResponseHandler<ActionResponse.Empty>) handler;
                readinessCheck.accept(node, readinessHandler);
            }
        };
        Client client = mock(Client.class);

        SigtermTerminationHandler handler = new SigtermTerminationHandler(
            client,
            threadPool,
            clusterService,
            remoteClient,
            timeValueSeconds(1),
            null,
            "local-node",
            SigtermShutdownMetrics.NOOP,
            watchdogOn(threadPool),
            DEFAULT_LINGERING_NODE_WARN_THRESHOLD
        );
        handler.blockTermination();
    }

    private static void assertShutdownAndMigrationMetrics(
        RecordingMeterRegistry meterRegistry,
        SigtermTerminationHandler.ShutdownStatus expectedShutdownStatus,
        boolean expectedTimedOut,
        boolean expectedMigrationCompleted
    ) {
        final List<Measurement> shutdownMeasurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SigtermShutdownMetrics.SHUTDOWN_DURATION_HISTOGRAM);
        assertThat(shutdownMeasurements, hasSize(1));
        assertThat(
            shutdownMeasurements.getFirst().attributes().get(SigtermShutdownMetrics.ATTRIBUTE_NAME_STATUS),
            equalTo(expectedShutdownStatus.name().toLowerCase(Locale.ROOT))
        );
        assertThat(
            shutdownMeasurements.getFirst().attributes().get(SigtermShutdownMetrics.ATTRIBUTE_NAME_TIMED_OUT),
            equalTo(expectedTimedOut)
        );
        assertThat(shutdownMeasurements.getFirst().getDouble(), greaterThanOrEqualTo(0.0));

        final List<Measurement> migrationMeasurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SigtermShutdownMetrics.SHARD_MIGRATION_DURATION_HISTOGRAM);
        assertThat(migrationMeasurements, hasSize(1));
        assertThat(
            migrationMeasurements.getFirst().attributes().get(SigtermShutdownMetrics.ATTRIBUTE_NAME_MIGRATION_COMPLETED),
            equalTo(expectedMigrationCompleted)
        );
        assertThat(migrationMeasurements.getFirst().getDouble(), greaterThanOrEqualTo(0.0));
    }

    public void shutdownRequiresPolling(
        SingleNodeShutdownMetadata.Status incompleteStatus,
        SingleNodeShutdownMetadata.Status finishedStatus
    ) {
        final TimeValue pollInterval = TimeValue.timeValueMillis(5);
        // Should be way more than enough to allow rounds of iteration but not block tests forever if something breaks
        final TimeValue timeout = timeValueSeconds(10);
        final String nodeId = randomAlphaOfLength(10);

        int initialRounds = randomIntBetween(2, 5);
        AtomicInteger rounds = new AtomicInteger(initialRounds);

        TestThreadPool threadPool = new TestThreadPool(this.getTestName());
        try {
            Client client = mock(Client.class);
            when(client.threadPool()).thenReturn(threadPool);
            doAnswer(invocation -> {
                PutShutdownNodeAction.Request putRequest = invocation.getArgument(1, PutShutdownNodeAction.Request.class);
                assertThat(putRequest.getNodeId(), equalTo(nodeId));
                assertThat(putRequest.getType(), equalTo(SingleNodeShutdownMetadata.Type.SIGTERM));
                ActionListener<AcknowledgedResponse> listener = invocation.getArgument(2);
                listener.onResponse(randomFrom(AcknowledgedResponse.TRUE, AcknowledgedResponse.FALSE));
                return null; // real method is void
            }).when(client).execute(eq(PutShutdownNodeAction.INSTANCE), any(), any());

            doAnswer(invocation -> {
                int thisRound = rounds.decrementAndGet();
                assertThat(thisRound, greaterThanOrEqualTo(0));
                SingleNodeShutdownMetadata.Status status = thisRound == 0 ? finishedStatus : incompleteStatus;
                GetShutdownStatusAction.Request getRequest = invocation.getArgument(1, GetShutdownStatusAction.Request.class);
                assertThat(getRequest.getNodeIds()[0], equalTo(nodeId));
                ActionListener<GetShutdownStatusAction.Response> listener = invocation.getArgument(2);
                listener.onResponse(
                    new GetShutdownStatusAction.Response(
                        Collections.singletonList(
                            new SingleNodeShutdownStatus(
                                SingleNodeShutdownMetadata.builder()
                                    .setNodeId(nodeId)
                                    .setNodeEphemeralId(nodeId)
                                    .setType(SingleNodeShutdownMetadata.Type.SIGTERM)
                                    .setReason(this.getTestName())
                                    .setStartedAtMillis(randomNonNegativeLong())
                                    .setGracePeriod(timeout)
                                    .build(),
                                new ShutdownShardMigrationStatus(status, 0, 0, 0),
                                ShutdownPersistentTasksStatus.fromRemainingTasks(0, 0),
                                new ShutdownPluginsStatus(true),
                                ShutdownShardSnapshotsStatus.fromShardCounts(0, 0, 0)
                            )
                        )
                    )
                );
                return null; // real method is void
            }).when(client).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());

            RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
            SigtermTerminationHandler handler = new SigtermTerminationHandler(
                client,
                threadPool,
                null,
                null,
                pollInterval,
                timeout,
                nodeId,
                new SigtermShutdownMetrics(meterRegistry),
                watchdogOn(threadPool),
                DEFAULT_LINGERING_NODE_WARN_THRESHOLD
            );
            assertThat(handler.handleTermination(), equalTo(TerminationHandler.Outcome.READY));

            verify(client, times(initialRounds)).execute(eq(GetShutdownStatusAction.INSTANCE), any(), any());
            assertShutdownAndMigrationMetrics(meterRegistry, SigtermTerminationHandler.ShutdownStatus.COMPLETE, false, true);
        } finally {
            threadPool.shutdownNow();
        }
    }

}
