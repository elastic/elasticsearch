/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.TestThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.StreamResultsMaintenanceService.STREAM_RESULTS_CLEANUP_INTERVAL_SETTING;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Where and when {@link StreamResultsMaintenanceService} starts a run. A {@link RecordingCleanup} replaces the reaper, and time is that of
 * a {@link DeterministicTaskQueue}.
 */
public class StreamResultsMaintenanceServiceTests extends ESTestCase {

    private static final ProjectId PROJECT = ProjectId.fromId("p1");

    private final String localNodeId = randomIdentifier();
    private final String otherNodeId = randomValueOtherThan(localNodeId, ESTestCase::randomIdentifier);
    private final TimeValue interval = TimeValue.timeValueSeconds(between(1, 3600));
    private final Map<ProjectId, List<RecordingCleanup>> cleanups = new HashMap<>();

    private DeterministicTaskQueue taskQueue;
    private TestThreadPool clusterServiceThreadPool;
    private ClusterService clusterService;
    private StreamResultsMaintenanceService service;

    @Before
    public void createService() {
        taskQueue = new DeterministicTaskQueue();
        // only to register with: the tests pass the cluster states themselves
        clusterServiceThreadPool = new TestThreadPool(getTestName());
        clusterService = ClusterServiceUtils.createClusterService(clusterServiceThreadPool);
        service = new StreamResultsMaintenanceService(
            clusterService,
            localNodeId,
            Settings.builder().put(STREAM_RESULTS_CLEANUP_INTERVAL_SETTING.getKey(), interval).build(),
            taskQueue.getThreadPool(),
            project -> {
                RecordingCleanup cleanup = new RecordingCleanup();
                cleanups.computeIfAbsent(project, p -> new ArrayList<>()).add(cleanup);
                return cleanup;
            }
        );
        service.start();
    }

    @After
    public void stopService() {
        service.close();
        clusterService.close();
        terminate(clusterServiceThreadPool);
    }

    /** A run that the test ends. */
    private static class RecordingCleanup implements StreamResultsMaintenanceService.Cleanup {
        int runs;
        ActionListener<Void> inFlight;
        RuntimeException thrown;

        @Override
        public void run(ActionListener<Void> listener) {
            assertNull("a run started before the last one ended", inFlight);
            runs++;
            if (thrown != null) {
                throw thrown;
            }
            inFlight = listener;
        }

        void complete() {
            ActionListener<Void> listener = inFlight;
            inFlight = null;
            listener.onResponse(null);
        }

        void fail() {
            ActionListener<Void> listener = inFlight;
            inFlight = null;
            listener.onFailure(new ElasticsearchException("simulated failure of a run"));
        }
    }

    public void testRunsOnTheNodeOfThePrimaryOfShardZero() {
        ProjectId elsewhere = ProjectId.fromId("p2");
        ProjectId withoutIndex = ProjectId.fromId("p3");
        ProjectId alsoLocal = ProjectId.fromId("p4");
        ClusterState state = state(Map.of(PROJECT, localNodeId, elsewhere, otherNodeId, alsoLocal, localNodeId), withoutIndex);

        apply(state);

        assertThat(cleanup(PROJECT).runs, equalTo(1));
        assertThat(cleanup(alsoLocal).runs, equalTo(1));
        assertThat(cleanups.keySet(), equalTo(Set.of(PROJECT, alsoLocal)));

        // another cluster state changes nothing while the run is in flight, or while the next one is scheduled
        apply(state);
        cleanup(PROJECT).complete();
        apply(state);
        cleanup(alsoLocal).complete();
        apply(state);
        assertThat(cleanup(PROJECT).runs, equalTo(1));
        assertThat(cleanup(alsoLocal).runs, equalTo(1));
        assertThat(cleanups.get(PROJECT), hasSize(1));
    }

    /** Otherwise two nodes would run it. */
    public void testOnlyThePrimaryOfShardZeroCounts() {
        apply(stateWithReplicas(otherNodeId, localNodeId));
        assertThat(cleanups.isEmpty(), is(true));

        apply(stateWithReplicas(localNodeId, otherNodeId));
        assertThat(cleanup(PROJECT).runs, equalTo(1));
    }

    public void testWaitsForTheGateway() {
        ClusterState recovered = state(Map.of(PROJECT, localNodeId));
        ClusterState notRecovered = ClusterState.builder(recovered)
            .blocks(ClusterBlocks.builder().addGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK))
            .build();

        apply(notRecovered);
        assertThat(cleanups.isEmpty(), is(true));

        apply(recovered);
        assertThat(cleanup(PROJECT).runs, equalTo(1));
    }

    /** As while a cluster starts. */
    public void testWaitsForThePrimaryOfShardZero() {
        IndexMetadata index = IndexMetadata.builder(INDEX).settings(indexSettings(IndexVersion.current(), 1, 0)).build();
        Metadata metadata = Metadata.builder().put(ProjectMetadata.builder(PROJECT).put(index, false)).build();
        RoutingTable unassigned = RoutingTable.builder()
            .add(
                IndexRoutingTable.builder(index.getIndex())
                    .addShard(TestShardRouting.newShardRouting(new ShardId(index.getIndex(), 0), null, true, ShardRoutingState.UNASSIGNED))
                    .build()
            )
            .build();
        RoutingTable withoutTheIndex = RoutingTable.builder().build();

        for (RoutingTable routing : List.of(unassigned, withoutTheIndex)) {
            apply(
                ClusterState.builder(ClusterName.DEFAULT)
                    .metadata(metadata)
                    .routingTable(GlobalRoutingTable.builder().put(PROJECT, routing).build())
                    .build()
            );
            assertThat(cleanups.isEmpty(), is(true));
            assertThat(taskQueue.hasDeferredTasks(), is(false));
        }

        apply(state(Map.of(PROJECT, localNodeId)));
        assertThat(cleanup(PROJECT).runs, equalTo(1));
    }

    public void testNextRunStartsOneIntervalAfterTheLastOneEnded() {
        apply(state(Map.of(PROJECT, localNodeId)));
        RecordingCleanup cleanup = cleanup(PROJECT);
        assertThat(cleanup.runs, equalTo(1));

        // however long a run takes, nothing is scheduled before it has ended
        assertThat(taskQueue.hasDeferredTasks(), is(false));
        assertThat(taskQueue.hasRunnableTasks(), is(false));

        for (int run = 2; run < 5; run++) {
            long ended = taskQueue.getCurrentTimeMillis();
            if (randomBoolean()) {
                cleanup.complete();
            } else {
                cleanup.fail();
            }
            assertThat(cleanup.runs, equalTo(run - 1));
            taskQueue.advanceTime();
            taskQueue.runAllRunnableTasks();
            assertThat(cleanup.runs, equalTo(run));
            assertThat(taskQueue.getCurrentTimeMillis() - ended, equalTo(interval.millis()));
        }
        assertThat("the same reaper, which remembers its last run", cleanups.get(PROJECT), hasSize(1));
    }

    /** The projects share one schedule. Otherwise the reaper of a project that takes longer would start again during its run. */
    public void testNextRunWaitsForTheRunsOfAllProjects() {
        ProjectId slow = ProjectId.fromId("p2");
        apply(state(Map.of(PROJECT, localNodeId, slow, localNodeId)));

        if (randomBoolean()) {
            cleanup(PROJECT).complete();
        } else {
            cleanup(PROJECT).fail();
        }
        assertThat("nothing is scheduled while the run of a project is in flight", taskQueue.hasDeferredTasks(), is(false));
        assertThat(taskQueue.hasRunnableTasks(), is(false));

        // the other run takes longer than an interval
        taskQueue.scheduleAt(taskQueue.getCurrentTimeMillis() + 2 * interval.millis(), () -> {});
        taskQueue.advanceTime();
        taskQueue.runAllRunnableTasks();
        assertThat(cleanup(PROJECT).runs, equalTo(1));
        assertThat(cleanup(slow).runs, equalTo(1));

        long ended = taskQueue.getCurrentTimeMillis();
        cleanup(slow).complete();
        taskQueue.advanceTime();
        taskQueue.runAllRunnableTasks();
        assertThat(cleanup(PROJECT).runs, equalTo(2));
        assertThat(cleanup(slow).runs, equalTo(2));
        assertThat(taskQueue.getCurrentTimeMillis() - ended, equalTo(interval.millis()));
    }

    public void testRunThatThrowsIsFollowedByTheNextRun() {
        ProjectId other = ProjectId.fromId("p2");
        apply(state(Map.of(PROJECT, localNodeId)));
        cleanup(PROJECT).thrown = new IllegalStateException("simulated bug");
        cleanup(PROJECT).complete();
        apply(state(Map.of(PROJECT, localNodeId, other, localNodeId)));

        taskQueue.advanceTime();
        taskQueue.runAllRunnableTasks();
        assertThat(cleanup(PROJECT).runs, equalTo(2));
        assertThat("the other project is not held up", cleanup(other).runs, equalTo(1));
        cleanup(other).complete();

        taskQueue.advanceTime();
        taskQueue.runAllRunnableTasks();
        assertThat(cleanup(PROJECT).runs, equalTo(3));
        assertThat(cleanup(other).runs, equalTo(2));
    }

    /** The reaper logs its failed runs itself and does not fail. What fails here is a bug, and nothing else would show it. */
    public void testRunThatThrowsOrFailsIsLogged() {
        String logger = StreamResultsMaintenanceService.class.getCanonicalName();
        apply(state(Map.of(PROJECT, localNodeId)));
        RecordingCleanup cleanup = cleanup(PROJECT);

        MockLog.assertThatLogger(
            cleanup::fail,
            StreamResultsMaintenanceService.class,
            new MockLog.ExceptionSeenEventExpectation(
                "a run that fails",
                logger,
                Level.WARN,
                "*project [" + PROJECT + "]*",
                ElasticsearchException.class,
                "simulated failure of a run"
            )
        );

        cleanup.thrown = new IllegalStateException("simulated bug");
        MockLog.assertThatLogger(() -> {
            taskQueue.advanceTime();
            taskQueue.runAllRunnableTasks();
        },
            StreamResultsMaintenanceService.class,
            new MockLog.ExceptionSeenEventExpectation(
                "a run that throws",
                logger,
                Level.WARN,
                "*project [" + PROJECT + "]*",
                IllegalStateException.class,
                "simulated bug"
            )
        );
        assertThat(cleanup.runs, equalTo(2));

        cleanup.thrown = null;
        taskQueue.advanceTime();
        taskQueue.runAllRunnableTasks();
        MockLog.assertThatLogger(
            cleanup::complete,
            StreamResultsMaintenanceService.class,
            new MockLog.UnseenEventExpectation("a run that ends", logger, Level.WARN, "*")
        );
        assertThat(cleanup.runs, equalTo(3));
    }

    public void testStopsWhenThePrimaryMovesAwayAndStartsAgainWhenItIsBack() {
        apply(state(Map.of(PROJECT, localNodeId)));
        RecordingCleanup first = cleanup(PROJECT);
        first.complete();

        apply(state(Map.of(PROJECT, otherNodeId)));
        taskQueue.advanceTime();
        taskQueue.runAllRunnableTasks();
        assertThat("the scheduled run was cancelled", first.runs, equalTo(1));
        assertThat(taskQueue.hasDeferredTasks(), is(false));

        apply(state(Map.of(PROJECT, localNodeId)));
        assertThat(cleanups.get(PROJECT), hasSize(2));
        RecordingCleanup second = cleanup(PROJECT);
        assertThat("what the first reaper remembered is of no use any more", second, not(sameInstance(first)));
        assertThat("it starts right away", second.runs, equalTo(1));
        assertThat(first.runs, equalTo(1));
    }

    public void testRunInFlightAcrossAStopIsNotOverlapped() {
        ProjectId other = ProjectId.fromId("p2");
        apply(state(Map.of(PROJECT, localNodeId)));
        RecordingCleanup first = cleanup(PROJECT);

        apply(state(Map.of(PROJECT, otherNodeId)));
        apply(state(Map.of(PROJECT, otherNodeId, other, localNodeId)));
        assertThat("no run while the old one is in flight", cleanup(other).runs, equalTo(0));

        first.complete();
        taskQueue.advanceTime();
        taskQueue.runAllRunnableTasks();
        assertThat(cleanup(other).runs, equalTo(1));
        assertThat(first.runs, equalTo(1));
    }

    public void testRunThatEndsAfterAStopSchedulesNothing() {
        apply(state(Map.of(PROJECT, localNodeId)));
        RecordingCleanup first = cleanup(PROJECT);
        apply(state(Map.of(PROJECT, otherNodeId)));

        first.complete();
        assertThat(taskQueue.hasDeferredTasks(), is(false));

        apply(state(Map.of(PROJECT, localNodeId)));
        assertThat(cleanup(PROJECT).runs, equalTo(1));
        assertThat(first.runs, equalTo(1));
    }

    /** The stop came too late for a run that a thread already had, and it starts after the primary is back. */
    public void testRunThatCouldNotBeCancelledDoesNotDoubleTheSchedule() {
        apply(state(Map.of(PROJECT, localNodeId)));
        cleanup(PROJECT).complete();
        apply(state(Map.of(PROJECT, otherNodeId)));
        apply(state(Map.of(PROJECT, localNodeId)));
        RecordingCleanup cleanup = cleanup(PROJECT);
        cleanup.complete();
        assertThat(cleanup.runs, equalTo(1));

        // that run, half an interval later
        taskQueue.scheduleAt(taskQueue.getCurrentTimeMillis() + interval.millis() / 2, service::executeNextCleanup);
        taskQueue.advanceTime();
        taskQueue.runAllRunnableTasks();
        assertThat(cleanup.runs, equalTo(2));
        cleanup.complete();

        long end = taskQueue.getCurrentTimeMillis() + 5 * interval.millis();
        while (taskQueue.getCurrentTimeMillis() < end) {
            int before = cleanup.runs;
            taskQueue.advanceTime();
            taskQueue.runAllRunnableTasks();
            if (cleanup.runs > before) {
                cleanup.complete();
            }
        }
        assertThat("one run per interval", cleanup.runs, equalTo(2 + 5));
    }

    /** Also while the service goes on for another project. */
    public void testRunIsStoppedWhenItsProjectMovesAway() {
        ProjectId other = ProjectId.fromId("p2");
        assertThat("not started", service.cleanupStopped(PROJECT), is(true));

        apply(state(Map.of(PROJECT, localNodeId, other, localNodeId)));
        assertThat(service.cleanupStopped(PROJECT), is(false));
        assertThat(service.cleanupStopped(other), is(false));

        apply(state(Map.of(PROJECT, otherNodeId, other, localNodeId)));
        assertThat(service.cleanupStopped(PROJECT), is(true));
        assertThat(service.cleanupStopped(other), is(false));

        service.stop();
        assertThat(service.cleanupStopped(other), is(true));
    }

    public void testStopCancelsTheScheduledRun() {
        apply(state(Map.of(PROJECT, localNodeId)));
        cleanup(PROJECT).complete();
        assertThat(taskQueue.hasDeferredTasks(), is(true));

        service.stop();
        taskQueue.advanceTime();
        taskQueue.runAllRunnableTasks();
        assertThat(cleanup(PROJECT).runs, equalTo(1));
        assertThat(taskQueue.hasDeferredTasks(), is(false));
    }

    public void testRejectionOfTheNextRunAtShutdownIsSwallowed() {
        AtomicInteger rejected = new AtomicInteger();
        TestThreadPool rejecting = new TestThreadPool(getTestName()) {
            @Override
            public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                rejected.incrementAndGet();
                throw new EsRejectedExecutionException("simulated shutdown", true);
            }
        };
        RecordingCleanup cleanup = new RecordingCleanup();
        StreamResultsMaintenanceService shuttingDown = new StreamResultsMaintenanceService(
            clusterService,
            localNodeId,
            Settings.EMPTY,
            rejecting,
            project -> cleanup
        );
        try {
            shuttingDown.start();
            shuttingDown.clusterChanged(
                new ClusterChangedEvent(getTestName(), state(Map.of(PROJECT, localNodeId)), ClusterState.EMPTY_STATE)
            );
            assertThat(cleanup.runs, equalTo(1));

            cleanup.complete();

            assertThat(rejected.get(), equalTo(1));
            assertThat(cleanup.runs, equalTo(1));
        } finally {
            shuttingDown.close();
            terminate(rejecting);
        }
    }

    public void testInterval() {
        assertThat(STREAM_RESULTS_CLEANUP_INTERVAL_SETTING.get(Settings.EMPTY), equalTo(TimeValue.timeValueHours(1)));
        Settings tooShort = Settings.builder().put(STREAM_RESULTS_CLEANUP_INTERVAL_SETTING.getKey(), "999ms").build();
        expectThrows(
            IllegalArgumentException.class,
            containsString("must be >= [1s]"),
            () -> STREAM_RESULTS_CLEANUP_INTERVAL_SETTING.get(tooShort)
        );
        assertThat(STREAM_RESULTS_CLEANUP_INTERVAL_SETTING.isDynamic(), is(false));
    }

    /** The latest reaper the service made for a project. */
    private RecordingCleanup cleanup(ProjectId project) {
        return cleanups.get(project).getLast();
    }

    private void apply(ClusterState state) {
        service.clusterChanged(new ClusterChangedEvent(getTestName(), state, ClusterState.EMPTY_STATE));
    }

    /** Two shards with their primaries on the nodes given, and the replica of each on the node of the other's primary. */
    private static ClusterState stateWithReplicas(String primaryOfShardZero, String primaryOfShardOne) {
        IndexMetadata index = IndexMetadata.builder(INDEX).settings(indexSettings(IndexVersion.current(), 2, 1)).build();
        ShardId zero = new ShardId(index.getIndex(), 0);
        ShardId one = new ShardId(index.getIndex(), 1);
        IndexRoutingTable routing = IndexRoutingTable.builder(index.getIndex())
            .addShard(TestShardRouting.newShardRouting(zero, primaryOfShardZero, true, ShardRoutingState.STARTED))
            .addShard(TestShardRouting.newShardRouting(zero, primaryOfShardOne, false, ShardRoutingState.STARTED))
            .addShard(TestShardRouting.newShardRouting(one, primaryOfShardOne, true, ShardRoutingState.STARTED))
            .addShard(TestShardRouting.newShardRouting(one, primaryOfShardZero, false, ShardRoutingState.STARTED))
            .build();
        return ClusterState.builder(ClusterName.DEFAULT)
            .metadata(Metadata.builder().put(ProjectMetadata.builder(PROJECT).put(index, false)))
            .routingTable(GlobalRoutingTable.builder().put(PROJECT, RoutingTable.builder().add(routing)).build())
            .build();
    }

    /** A recovered cluster state with the stream index in each project, and the primary of its shard 0 on the node given. */
    private static ClusterState state(Map<ProjectId, String> primaryNodeOfProject, ProjectId... projectsWithoutIndex) {
        Metadata.Builder metadata = Metadata.builder();
        GlobalRoutingTable.Builder routing = GlobalRoutingTable.builder();
        primaryNodeOfProject.forEach((project, node) -> {
            IndexMetadata index = IndexMetadata.builder(INDEX).settings(indexSettings(IndexVersion.current(), 1, 0)).build();
            metadata.put(ProjectMetadata.builder(project).put(index, false));
            routing.put(
                project,
                RoutingTable.builder()
                    .add(
                        IndexRoutingTable.builder(index.getIndex())
                            .addShard(
                                TestShardRouting.newShardRouting(new ShardId(index.getIndex(), 0), node, true, ShardRoutingState.STARTED)
                            )
                            .build()
                    )
            );
        });
        for (ProjectId project : projectsWithoutIndex) {
            metadata.put(ProjectMetadata.builder(project));
            routing.put(project, RoutingTable.builder());
        }
        return ClusterState.builder(ClusterName.DEFAULT).metadata(metadata).routingTable(routing.build()).build();
    }
}
