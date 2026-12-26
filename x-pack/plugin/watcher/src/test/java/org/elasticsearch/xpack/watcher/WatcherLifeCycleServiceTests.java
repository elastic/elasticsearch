/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.watcher;

import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.cluster.AckedClusterStateUpdateTask;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateUpdateTask;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.coordination.NoMasterBlockService;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.core.NotMultiProjectCapable;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.watcher.WatcherMetadata;
import org.elasticsearch.xpack.core.watcher.WatcherState;
import org.elasticsearch.xpack.core.watcher.watch.Watch;
import org.junit.Before;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static java.util.Arrays.asList;
import static org.elasticsearch.cluster.routing.ShardRoutingState.RELOCATING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.xpack.core.watcher.support.WatcherIndexTemplateRegistryField.HISTORY_TEMPLATE_NAME;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class WatcherLifeCycleServiceTests extends ESTestCase {

    private WatcherService watcherService;
    private WatcherLifeCycleService lifeCycleService;
    @NotMultiProjectCapable(description = "Watcher is not available in serverless")
    private ProjectId projectId = ProjectId.DEFAULT;

    @Before
    public void prepareServices() {
        ClusterService clusterService = mock(ClusterService.class);
        Answer<Object> answer = invocationOnMock -> {
            AckedClusterStateUpdateTask updateTask = (AckedClusterStateUpdateTask) invocationOnMock.getArguments()[1];
            updateTask.onAllNodesAcked();
            return null;
        };
        doAnswer(answer).when(clusterService).submitUnbatchedStateUpdateTask(anyString(), any(ClusterStateUpdateTask.class));
        watcherService = mock(WatcherService.class);
        lifeCycleService = new WatcherLifeCycleService(clusterService, watcherService);
    }

    public void testNoRestartWithoutAllocationIdsConfigured() {
        IndexRoutingTable indexRoutingTable = IndexRoutingTable.builder(new Index("anything", "foo")).build();
        ClusterState previousClusterState = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putRoutingTable(projectId, RoutingTable.builder().add(indexRoutingTable).build())
            .build();

        IndexRoutingTable watchRoutingTable = IndexRoutingTable.builder(new Index(Watch.INDEX, "foo")).build();
        ClusterState clusterState = ClusterState.builder(new ClusterName("my-cluster"))
            .putProjectMetadata(
                ProjectMetadata.builder(projectId)
                    .put(IndexTemplateMetadata.builder(HISTORY_TEMPLATE_NAME).patterns(randomIndexPatterns()))
                    .build()
            )
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putRoutingTable(projectId, RoutingTable.builder().add(watchRoutingTable).build())
            .build();

        when(watcherService.validate(clusterState)).thenReturn(true);
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterState, previousClusterState));
        verifyNoMoreInteractions(watcherService);

        // Trying to start a second time, but that should have no effect.
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterState, previousClusterState));
        verifyNoMoreInteractions(watcherService);
    }

    public void testStartWithStateNotRecoveredBlock() {
        DiscoveryNodes.Builder nodes = new DiscoveryNodes.Builder().add(
            DiscoveryNodeUtils.builder("id1").roles(new HashSet<>(DiscoveryNodeRole.roles())).build()
        ).masterNodeId("id1").localNodeId("id1");
        ClusterState clusterState = ClusterState.builder(new ClusterName("my-cluster"))
            .blocks(ClusterBlocks.builder().addGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK))
            .nodes(nodes)
            .build();
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterState, clusterState));
        verifyNoMoreInteractions(watcherService);
    }

    public void testShutdown() {
        IndexRoutingTable watchRoutingTable = IndexRoutingTable.builder(new Index(Watch.INDEX, "foo")).build();
        ClusterState clusterState = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putRoutingTable(projectId, RoutingTable.builder().add(watchRoutingTable).build())
            .putProjectMetadata(
                ProjectMetadata.builder(projectId)
                    .put(IndexTemplateMetadata.builder(HISTORY_TEMPLATE_NAME).patterns(randomIndexPatterns()))
                    .build()
            )
            .build();

        when(watcherService.validate(clusterState)).thenReturn(true);

        lifeCycleService.shutDown();
        verify(watcherService, never()).stop(anyString(), any());
        verify(watcherService, times(1)).shutDown(any());

        reset(watcherService);
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterState, clusterState));
        verifyNoMoreInteractions(watcherService);
    }

    public void testManualStartStop() {
        Index index = new Index(Watch.INDEX, "uuid");
        IndexRoutingTable.Builder indexRoutingTableBuilder = IndexRoutingTable.builder(index);
        indexRoutingTableBuilder.addShard(
            TestShardRouting.newShardRouting(new ShardId(index, 0), "node_1", true, ShardRoutingState.STARTED)
        );
        IndexMetadata.Builder indexMetadataBuilder = IndexMetadata.builder(Watch.INDEX)
            .settings(settings(IndexVersion.current()).put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 6)) // the internal index format,
                                                                                                            // required
            .numberOfShards(1)
            .numberOfReplicas(0);
        ProjectMetadata.Builder metadataBuilder = ProjectMetadata.builder(projectId)
            .put(indexMetadataBuilder)
            .put(IndexTemplateMetadata.builder(HISTORY_TEMPLATE_NAME).patterns(randomIndexPatterns()));
        if (randomBoolean()) {
            metadataBuilder.putCustom(WatcherMetadata.TYPE, new WatcherMetadata(false));
        }
        ProjectMetadata metadata = metadataBuilder.build();
        IndexRoutingTable indexRoutingTable = indexRoutingTableBuilder.build();
        ClusterState clusterState = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putRoutingTable(projectId, RoutingTable.builder().add(indexRoutingTable).build())
            .putProjectMetadata(metadata)
            .build();

        when(watcherService.validate(clusterState)).thenReturn(true);

        // mark watcher manually as stopped
        ClusterState stoppedClusterState = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putRoutingTable(projectId, RoutingTable.builder().add(indexRoutingTable).build())
            .putProjectMetadata(ProjectMetadata.builder(metadata).putCustom(WatcherMetadata.TYPE, new WatcherMetadata(true)).build())
            .build();

        lifeCycleService.clusterChanged(new ClusterChangedEvent("foo", stoppedClusterState, clusterState));
        ArgumentCaptor<Runnable> captor = ArgumentCaptor.forClass(Runnable.class);
        verify(watcherService, times(1)).stop(eq("watcher manually marked to shutdown by cluster state update"), captor.capture());
        assertEquals(WatcherState.STOPPING, lifeCycleService.getState().get());
        captor.getValue().run();
        assertEquals(WatcherState.STOPPED, lifeCycleService.getState().get());

        // Starting via cluster state update, as the watcher metadata block is removed/set to true
        reset(watcherService);
        when(watcherService.validate(clusterState)).thenReturn(true);
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterState, stoppedClusterState));
        verify(watcherService, times(1)).start(eq(clusterState), any(), any());

        // no change, keep going
        reset(watcherService);
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterState, clusterState));
        verifyNoMoreInteractions(watcherService);
    }

    @SuppressWarnings("unchecked")
    public void testExceptionOnStart() {
        /*
         * This tests that if watcher fails to start because of some exception (for example a timeout while refreshing indices) that it
         * will fail gracefully, and will start the next time there is a cluster change event if there is no exception that time.
         */
        Index index = new Index(Watch.INDEX, "uuid");
        IndexRoutingTable.Builder indexRoutingTableBuilder = IndexRoutingTable.builder(index);
        indexRoutingTableBuilder.addShard(
            TestShardRouting.newShardRouting(new ShardId(index, 0), "node_1", true, ShardRoutingState.STARTED)
        );
        IndexMetadata.Builder indexMetadataBuilder = IndexMetadata.builder(Watch.INDEX)
            .settings(settings(IndexVersion.current()).put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 6)) // the internal index format,
                                                                                                            // required
            .numberOfShards(1)
            .numberOfReplicas(0);
        ProjectMetadata.Builder metadataBuilder = ProjectMetadata.builder(projectId)
            .put(indexMetadataBuilder)
            .put(IndexTemplateMetadata.builder(HISTORY_TEMPLATE_NAME).patterns(randomIndexPatterns()));
        if (randomBoolean()) {
            metadataBuilder.putCustom(WatcherMetadata.TYPE, new WatcherMetadata(false));
        }
        ProjectMetadata metadata = metadataBuilder.build();
        IndexRoutingTable indexRoutingTable = indexRoutingTableBuilder.build();
        ClusterState clusterState = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putRoutingTable(projectId, RoutingTable.builder().add(indexRoutingTable).build())
            .putProjectMetadata(metadata)
            .build();

        // mark watcher manually as stopped
        ClusterState stoppedClusterState = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putRoutingTable(projectId, RoutingTable.builder().add(indexRoutingTable).build())
            .putProjectMetadata(ProjectMetadata.builder(metadata).putCustom(WatcherMetadata.TYPE, new WatcherMetadata(true)).build())
            .build();

        lifeCycleService.clusterChanged(new ClusterChangedEvent("foo", stoppedClusterState, clusterState));
        assertThat(lifeCycleService.getState().get(), equalTo(WatcherState.STOPPING));

        // Now attempt to start watcher with a simulated TimeoutException. Should be stopped
        when(watcherService.validate(clusterState)).thenReturn(true);
        AtomicBoolean exceptionHit = new AtomicBoolean(false);
        doAnswer(invocation -> {
            Consumer<Exception> exceptionConsumer = invocation.getArgument(2);
            exceptionConsumer.accept(new ElasticsearchTimeoutException(new TimeoutException("Artificial timeout")));
            exceptionHit.set(true);
            return null;
        }).when(watcherService).start(any(), any(), any(Consumer.class));
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterState, clusterState));
        assertTrue("Expected simulated timeout not hit", exceptionHit.get());
        assertThat(lifeCycleService.getState().get(), equalTo(WatcherState.STOPPED));

        // And now attempt to start watcher with no exception. It should start up.
        AtomicBoolean runnableCalled = new AtomicBoolean(false);
        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(1);
            runnable.run();
            runnableCalled.set(true);
            return null;
        }).when(watcherService).start(any(), any(Runnable.class), any());
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterState, clusterState));
        assertTrue("Runnable not called", runnableCalled.get());
        assertThat(lifeCycleService.getState().get(), equalTo(WatcherState.STARTED));
    }

    public void testRoutingChangeWhileStartingTriggersReload() {
        /*
         * Regression test for a race where a replica shard transitions to STARTED while watcher
         * is mid-start (state=STARTING, reloadInner in flight). Without handling this case the
         * stale reloadInner completes with shardCount=1, causing every node to schedule all
         * watches and producing an alternating throttled/executed history pattern.
         *
         * The STARTING state is reached here via validate() returning false on the first
         * cluster-changed event (e.g. index not yet ready), which drives state to STOPPED; the
         * next event with the same routing but validate()=true then transitions STOPPED→STARTING.
         */
        Index watchIndex = new Index(Watch.INDEX, "uuid");
        ShardId shardId = new ShardId(watchIndex, 0);
        DiscoveryNodes nodes = new DiscoveryNodes.Builder().masterNodeId("node_1")
            .localNodeId("node_1")
            .add(newNode("node_1"))
            .add(newNode("node_2"))
            .build();
        IndexMetadata.Builder indexMetadataBuilder = IndexMetadata.builder(Watch.INDEX)
            .settings(settings(IndexVersion.current()).put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 6))
            .numberOfShards(1)
            .numberOfReplicas(1);
        ProjectMetadata metadata = ProjectMetadata.builder(projectId)
            .put(IndexTemplateMetadata.builder(HISTORY_TEMPLATE_NAME).patterns(randomIndexPatterns()))
            .put(indexMetadataBuilder)
            .build();

        // CS_S: only the primary on the local node (replica not yet allocated)
        IndexRoutingTable primaryOnly = IndexRoutingTable.builder(watchIndex)
            .addShard(TestShardRouting.newShardRouting(shardId, "node_1", true, STARTED))
            .build();
        ClusterState csWithPrimary = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(nodes)
            .putRoutingTable(projectId, RoutingTable.builder().add(primaryOnly).build())
            .putProjectMetadata(metadata)
            .build();

        // CS_3: primary on node_1, replica now STARTED on node_2
        IndexRoutingTable primaryAndReplica = IndexRoutingTable.builder(watchIndex)
            .addShard(TestShardRouting.newShardRouting(shardId, "node_1", true, STARTED))
            .addShard(TestShardRouting.newShardRouting(shardId, "node_2", false, STARTED))
            .build();
        ClusterState csWithReplica = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(nodes)
            .putRoutingTable(projectId, RoutingTable.builder().add(primaryAndReplica).build())
            .putProjectMetadata(metadata)
            .build();

        ClusterState emptyState = ClusterState.builder(new ClusterName("my-cluster")).nodes(nodes).putProjectMetadata(metadata).build();

        // Step 1: validate() returns false (e.g. index not ready) → state driven to STOPPED
        // This is to put the lifecycle service in STOPPED state, the bug is in the transition from STOPPED to STARTED
        when(watcherService.validate(csWithPrimary)).thenReturn(false);
        lifeCycleService.clusterChanged(new ClusterChangedEvent(randomIdentifier(), csWithPrimary, emptyState));
        assertThat(lifeCycleService.getState().get(), is(WatcherState.STOPPED));

        // Step 2: same routing, validate() now returns true → STOPPED→STARTING, start(CS_S).
        // Capture the success callback so we can fire it later to simulate reloadInner completing.
        ArgumentCaptor<Runnable> successCaptor = ArgumentCaptor.forClass(Runnable.class);
        when(watcherService.validate(csWithPrimary)).thenReturn(true);
        lifeCycleService.clusterChanged(new ClusterChangedEvent(randomIdentifier(), csWithPrimary, emptyState));
        assertThat(lifeCycleService.getState().get(), is(WatcherState.STARTING));
        verify(watcherService, times(1)).start(eq(csWithPrimary), successCaptor.capture(), any());

        // Step 3: replica becomes STARTED while start() is still in flight.
        // The fix must NOT submit a concurrent reload task (at most one lifecycle task in flight).
        // Instead it records the new cluster state as a pending reload to be drained by the
        // start() success callback. State must remain STARTING.
        reset(watcherService);
        when(watcherService.validate(csWithReplica)).thenReturn(true);
        lifeCycleService.clusterChanged(new ClusterChangedEvent(randomIdentifier(), csWithReplica, csWithPrimary));
        verify(watcherService, never()).reload(any(), any(), any());
        assertThat(lifeCycleService.getState().get(), is(WatcherState.STARTING));

        // Step 4: start()'s success callback fires (reloadInner completes). It must advance state
        // to STARTED and immediately submit a reload for the pending cluster state, so the routing
        // change is acted on without waiting for the next cluster state event.
        successCaptor.getValue().run();
        assertThat(lifeCycleService.getState().get(), is(WatcherState.STARTED));
        verify(watcherService, times(1)).reload(eq(csWithReplica), anyString(), any());
    }

    public void testReloadWithIdenticalRoutingTable() {
        /*
         * This tests that the identical routing table causes reload only once.
         */
        startWatcher();

        ClusterChangedEvent[] events = masterChangeScenario();
        assertThat(events[1].previousState(), equalTo(events[0].state()));
        assertFalse(events[1].routingTableChanged());

        for (ClusterChangedEvent event : events) {
            when(watcherService.validate(event.state())).thenReturn(true);
            lifeCycleService.clusterChanged(event);
        }
        // reload should occur on the first event
        verify(watcherService).reload(eq(events[0].state()), anyString(), any());
        // but it shouldn't on the second event unless routing table changes
        verify(watcherService, never()).reload(eq(events[1].state()), anyString(), any());
    }

    public void testReloadWithIdenticalRoutingTableAfterException() {
        /*
         * This tests that even the identical routing table causes reload again if some exception (for example a timeout while loading
         * watches) interrupted the previous one.
         */
        startWatcher();

        ClusterChangedEvent[] events = masterChangeScenario();
        assertThat(events[1].previousState(), equalTo(events[0].state()));
        assertFalse(events[1].routingTableChanged());

        // simulate exception on the first event
        doAnswer(invocation -> {
            Consumer<Exception> exceptionConsumer = invocation.getArgument(2);
            exceptionConsumer.accept(new ElasticsearchTimeoutException(new TimeoutException("Artificial timeout")));
            return null;
        }).when(watcherService).reload(eq(events[0].state()), anyString(), any());

        for (ClusterChangedEvent event : events) {
            when(watcherService.validate(event.state())).thenReturn(true);
            lifeCycleService.clusterChanged(event);
        }
        // reload should occur on the first event but it fails
        verify(watcherService).reload(eq(events[0].state()), anyString(), any());
        // reload should occur again on the second event because the previous one failed
        verify(watcherService).reload(eq(events[1].state()), anyString(), any());
    }

    private ClusterChangedEvent[] masterChangeScenario() {
        DiscoveryNodes nodes = new DiscoveryNodes.Builder().localNodeId("node_1").add(newNode("node_1")).add(newNode("node_2")).build();

        Index index = new Index(Watch.INDEX, "uuid");
        IndexRoutingTable.Builder indexRoutingTableBuilder = IndexRoutingTable.builder(index);
        indexRoutingTableBuilder.addShard(
            TestShardRouting.newShardRouting(new ShardId(index, 0), "node_1", true, ShardRoutingState.STARTED)
        );
        RoutingTable routingTable = RoutingTable.builder().add(indexRoutingTableBuilder.build()).build();

        IndexMetadata.Builder indexMetadataBuilder = IndexMetadata.builder(Watch.INDEX)
            .settings(settings(IndexVersion.current()).put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 6)) // the internal index format,
            // required
            .numberOfShards(1)
            .numberOfReplicas(0);
        ProjectMetadata metadata = ProjectMetadata.builder(projectId)
            .put(IndexTemplateMetadata.builder(HISTORY_TEMPLATE_NAME).patterns(randomIndexPatterns()))
            .put(indexMetadataBuilder)
            .build();

        GlobalRoutingTable globalRoutingTable = GlobalRoutingTable.builder().put(metadata.id(), routingTable).build();

        ClusterState emptyState = ClusterState.builder(new ClusterName("my-cluster")).nodes(nodes).putProjectMetadata(metadata).build();
        ClusterState stateWithMasterNode1 = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(nodes.withMasterNodeId("node_1"))
            .putProjectMetadata(metadata)
            .routingTable(globalRoutingTable)
            .build();
        ClusterState stateWithMasterNode2 = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(nodes.withMasterNodeId("node_2"))
            .putProjectMetadata(metadata)
            .routingTable(globalRoutingTable)
            .build();

        return new ClusterChangedEvent[] {
            new ClusterChangedEvent("any", stateWithMasterNode1, emptyState),
            new ClusterChangedEvent("any", stateWithMasterNode2, stateWithMasterNode1) };
    }

    public void testNoLocalShards() {
        Index watchIndex = new Index(Watch.INDEX, "foo");
        ShardId shardId = new ShardId(watchIndex, 0);
        DiscoveryNodes nodes = new DiscoveryNodes.Builder().masterNodeId("node_1")
            .localNodeId("node_1")
            .add(newNode("node_1"))
            .add(newNode("node_2"))
            .build();
        IndexMetadata indexMetadata = IndexMetadata.builder(Watch.INDEX)
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 6))
            .build();

        IndexRoutingTable watchRoutingTable = IndexRoutingTable.builder(watchIndex)
            .addShard(
                randomBoolean()
                    ? TestShardRouting.newShardRouting(shardId, "node_1", true, STARTED)
                    : TestShardRouting.newShardRouting(shardId, "node_1", "node_2", true, RELOCATING)
            )
            .build();
        ClusterState clusterStateWithLocalShards = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(nodes)
            .putRoutingTable(projectId, RoutingTable.builder().add(watchRoutingTable).build())
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(indexMetadata, false))
            .build();

        // shard moved over to node 2
        IndexRoutingTable watchRoutingTableNode2 = IndexRoutingTable.builder(watchIndex)
            .addShard(
                randomBoolean()
                    ? TestShardRouting.newShardRouting(shardId, "node_2", true, STARTED)
                    : TestShardRouting.newShardRouting(shardId, "node_2", "node_1", true, RELOCATING)
            )
            .build();
        ClusterState clusterStateWithoutLocalShards = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(nodes)
            .putRoutingTable(projectId, RoutingTable.builder().add(watchRoutingTableNode2).build())
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(indexMetadata, false))
            .build();

        // set current allocation ids
        when(watcherService.validate(eq(clusterStateWithLocalShards))).thenReturn(true);
        when(watcherService.validate(eq(clusterStateWithoutLocalShards))).thenReturn(false);
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterStateWithLocalShards, clusterStateWithoutLocalShards));
        verify(watcherService, times(1)).reload(eq(clusterStateWithLocalShards), eq("new local watcher shard allocation ids"), any());
        verify(watcherService, times(1)).validate(eq(clusterStateWithLocalShards));
        verifyNoMoreInteractions(watcherService);

        // no more local shards, lets pause execution
        reset(watcherService);
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterStateWithoutLocalShards, clusterStateWithLocalShards));
        verify(watcherService, times(1)).pauseExecution(eq("no local watcher shards found"), anyLong());
        verifyNoMoreInteractions(watcherService);

        // no further invocations should happen if the cluster state does not change in regard to local shards
        reset(watcherService);
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterStateWithoutLocalShards, clusterStateWithoutLocalShards));
        verifyNoMoreInteractions(watcherService);
    }

    public void testReplicaWasAddedOrRemoved() {
        Index watchIndex = new Index(Watch.INDEX, "foo");
        ShardId shardId = new ShardId(watchIndex, 0);
        ShardId secondShardId = new ShardId(watchIndex, 1);
        DiscoveryNodes discoveryNodes = new DiscoveryNodes.Builder().masterNodeId("node_1")
            .localNodeId("node_1")
            .add(newNode("node_1"))
            .add(newNode("node_2"))
            .build();

        ShardRouting firstShardOnSecondNode = TestShardRouting.newShardRouting(shardId, "node_2", true, STARTED);
        ShardRouting secondShardOnFirstNode = TestShardRouting.newShardRouting(secondShardId, "node_1", true, STARTED);

        IndexRoutingTable previousWatchRoutingTable = IndexRoutingTable.builder(watchIndex)
            .addShard(secondShardOnFirstNode)
            .addShard(firstShardOnSecondNode)
            .build();

        IndexMetadata indexMetadata = IndexMetadata.builder(Watch.INDEX)
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 6))
            .build();

        ClusterState stateWithPrimaryShard = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(discoveryNodes)
            .putRoutingTable(projectId, RoutingTable.builder().add(previousWatchRoutingTable).build())
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(indexMetadata, false))
            .build();

        // add a replica in the local node
        boolean addShardOnLocalNode = randomBoolean();
        final ShardRouting addedShardRouting;
        if (addShardOnLocalNode) {
            addedShardRouting = TestShardRouting.newShardRouting(shardId, "node_1", false, STARTED);
        } else {
            addedShardRouting = TestShardRouting.newShardRouting(secondShardId, "node_2", false, STARTED);
        }

        IndexRoutingTable currentWatchRoutingTable = IndexRoutingTable.builder(watchIndex)
            .addShard(secondShardOnFirstNode)
            .addShard(firstShardOnSecondNode)
            .addShard(addedShardRouting)
            .build();

        ClusterState stateWithReplicaAdded = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(discoveryNodes)
            .putRoutingTable(projectId, RoutingTable.builder().add(currentWatchRoutingTable).build())
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(indexMetadata, false))
            .build();

        // randomize between addition or removal of a replica
        boolean replicaAdded = randomBoolean();
        ClusterChangedEvent firstEvent;
        ClusterChangedEvent secondEvent;
        if (replicaAdded) {
            firstEvent = new ClusterChangedEvent("any", stateWithPrimaryShard, stateWithReplicaAdded);
            secondEvent = new ClusterChangedEvent("any", stateWithReplicaAdded, stateWithPrimaryShard);
        } else {
            firstEvent = new ClusterChangedEvent("any", stateWithReplicaAdded, stateWithPrimaryShard);
            secondEvent = new ClusterChangedEvent("any", stateWithPrimaryShard, stateWithReplicaAdded);
        }

        when(watcherService.validate(eq(firstEvent.state()))).thenReturn(true);
        lifeCycleService.clusterChanged(firstEvent);
        verify(watcherService).reload(eq(firstEvent.state()), anyString(), any());

        reset(watcherService);
        when(watcherService.validate(eq(secondEvent.state()))).thenReturn(true);
        lifeCycleService.clusterChanged(secondEvent);
        verify(watcherService).reload(eq(secondEvent.state()), anyString(), any());
    }

    // make sure that cluster state changes can be processed on nodes that do not hold data
    public void testNonDataNode() {
        Index index = new Index(Watch.INDEX, "foo");
        ShardId shardId = new ShardId(index, 0);
        ShardRouting shardRouting = TestShardRouting.newShardRouting(shardId, "node2", true, STARTED);
        IndexRoutingTable.Builder indexRoutingTable = IndexRoutingTable.builder(index).addShard(shardRouting);

        DiscoveryNode node1 = DiscoveryNodeUtils.builder("node_1")
            .roles(new HashSet<>(asList(randomFrom(DiscoveryNodeRole.INGEST_ROLE, DiscoveryNodeRole.MASTER_ROLE))))
            .build();

        DiscoveryNode node2 = DiscoveryNodeUtils.builder("node_2").roles(new HashSet<>(asList(DiscoveryNodeRole.DATA_ROLE))).build();

        DiscoveryNode node3 = DiscoveryNodeUtils.builder("node_3").roles(new HashSet<>(asList(DiscoveryNodeRole.DATA_ROLE))).build();

        IndexMetadata.Builder indexMetadataBuilder = IndexMetadata.builder(Watch.INDEX)
            .settings(indexSettings(IndexVersion.current(), 1, 0));

        ClusterState previousState = ClusterState.builder(new ClusterName("my-cluster"))
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(indexMetadataBuilder))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(node1).add(node2).add(node3))
            .putRoutingTable(projectId, RoutingTable.builder().add(indexRoutingTable).build())
            .build();

        IndexMetadata.Builder newIndexMetadataBuilder = IndexMetadata.builder(Watch.INDEX)
            .settings(indexSettings(IndexVersion.current(), 1, 1));

        ShardRouting replicaShardRouting = TestShardRouting.newShardRouting(shardId, "node3", false, STARTED);
        IndexRoutingTable.Builder newRoutingTable = IndexRoutingTable.builder(index).addShard(shardRouting).addShard(replicaShardRouting);
        ClusterState currentState = ClusterState.builder(new ClusterName("my-cluster"))
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(newIndexMetadataBuilder))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(node1).add(node2).add(node3))
            .putRoutingTable(projectId, RoutingTable.builder().add(newRoutingTable).build())
            .build();

        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", currentState, previousState));
        verify(watcherService, times(0)).pauseExecution(anyString(), anyLong());
        verify(watcherService, times(0)).reload(any(), any(), any());
    }

    public void testThatMissingWatcherIndexMetadataOnlyResetsOnce() {
        Index watchIndex = new Index(Watch.INDEX, "foo");
        ShardId shardId = new ShardId(watchIndex, 0);
        IndexRoutingTable watchRoutingTable = IndexRoutingTable.builder(watchIndex)
            .addShard(TestShardRouting.newShardRouting(shardId, "node_1", true, STARTED))
            .build();
        DiscoveryNodes nodes = new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")).build();

        IndexMetadata.Builder newIndexMetadataBuilder = IndexMetadata.builder(Watch.INDEX)
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 6));

        ClusterState clusterStateWithWatcherIndex = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(nodes)
            .putRoutingTable(projectId, RoutingTable.builder().add(watchRoutingTable).build())
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(newIndexMetadataBuilder))
            .build();

        ClusterState clusterStateWithoutWatcherIndex = ClusterState.builder(new ClusterName("my-cluster")).nodes(nodes).build();

        when(watcherService.validate(eq(clusterStateWithWatcherIndex))).thenReturn(true);
        when(watcherService.validate(eq(clusterStateWithoutWatcherIndex))).thenReturn(false);

        // first add the shard allocation ids, by going from empty cs to CS with watcher index
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterStateWithWatcherIndex, clusterStateWithoutWatcherIndex));
        verify(watcherService).reload(eq(clusterStateWithWatcherIndex), anyString(), any());

        // now remove watches index, and ensure that pausing is only called once, no matter how often called (i.e. each CS update)
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterStateWithoutWatcherIndex, clusterStateWithWatcherIndex));
        verify(watcherService, times(1)).pauseExecution(anyString(), anyLong());

        reset(watcherService);
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", clusterStateWithoutWatcherIndex, clusterStateWithWatcherIndex));
        verifyNoMoreInteractions(watcherService);
    }

    public void testWatcherServiceDoesNotStartIfIndexTemplatesAreMissing() throws Exception {
        DiscoveryNodes nodes = new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")).build();

        ProjectMetadata.Builder metadataBuilder = ProjectMetadata.builder(projectId);
        boolean isHistoryTemplateAdded = randomBoolean();
        if (isHistoryTemplateAdded) {
            metadataBuilder.put(IndexTemplateMetadata.builder(HISTORY_TEMPLATE_NAME).patterns(randomIndexPatterns()));
        }
        ClusterState state = ClusterState.builder(new ClusterName("my-cluster")).nodes(nodes).putProjectMetadata(metadataBuilder).build();
        when(watcherService.validate(eq(state))).thenReturn(true);

        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", state, state));
        verify(watcherService, times(0)).start(any(ClusterState.class), any(), any());
    }

    public void testWatcherStopsWhenMasterNodeIsMissing() {
        startWatcher();

        DiscoveryNodes nodes = new DiscoveryNodes.Builder().localNodeId("node_1").add(newNode("node_1")).build();
        ClusterState state = ClusterState.builder(new ClusterName("my-cluster")).nodes(nodes).build();
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", state, state));
        verify(watcherService, times(1)).pauseExecution(eq("no master node"), anyLong());
    }

    public void testWatcherStopsOnClusterLevelBlock() {
        startWatcher();

        DiscoveryNodes nodes = new DiscoveryNodes.Builder().localNodeId("node_1").masterNodeId("node_1").add(newNode("node_1")).build();
        ClusterBlocks clusterBlocks = ClusterBlocks.builder().addGlobalBlock(NoMasterBlockService.NO_MASTER_BLOCK_WRITES).build();
        ClusterState state = ClusterState.builder(new ClusterName("my-cluster")).nodes(nodes).blocks(clusterBlocks).build();
        lifeCycleService.clusterChanged(new ClusterChangedEvent("any", state, state));
        verify(watcherService, times(1)).pauseExecution(eq("write level cluster block"), anyLong());
    }

    public void testMasterOnlyNodeCanStart() {
        List<DiscoveryNodeRole> roles = Collections.singletonList(randomFrom(DiscoveryNodeRole.MASTER_ROLE, DiscoveryNodeRole.INGEST_ROLE));
        ClusterState state = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(
                new DiscoveryNodes.Builder().masterNodeId("node_1")
                    .localNodeId("node_1")
                    .add(DiscoveryNodeUtils.builder("node_1").roles(new HashSet<>(roles)).build())
            )
            .build();

        lifeCycleService.clusterChanged(new ClusterChangedEvent("test", state, state));
        assertThat(lifeCycleService.getState().get(), is(WatcherState.STARTED));
    }

    public void testDataNodeWithoutDataCanStart() {
        ProjectMetadata metadata = ProjectMetadata.builder(projectId)
            .put(IndexTemplateMetadata.builder(HISTORY_TEMPLATE_NAME).patterns(randomIndexPatterns()))
            .build();
        ClusterState state = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putProjectMetadata(metadata)
            .build();

        lifeCycleService.clusterChanged(new ClusterChangedEvent("test", state, state));
        assertThat(lifeCycleService.getState().get(), is(WatcherState.STARTED));
    }

    // this emulates a node outage somewhere in the cluster that carried a watcher shard
    // the number of shards remains the same, but we need to ensure that watcher properly reloads
    // previously we only checked the local shard allocations, but we also need to check if shards in the cluster have changed
    public void testWatcherReloadsOnNodeOutageWithWatcherShard() {
        Index watchIndex = new Index(Watch.INDEX, "foo");
        ShardId shardId = new ShardId(watchIndex, 0);
        String localNodeId = randomFrom("node_1", "node_2");
        String outageNodeId = localNodeId.equals("node_1") ? "node_2" : "node_1";
        DiscoveryNodes previousDiscoveryNodes = new DiscoveryNodes.Builder().masterNodeId(localNodeId)
            .localNodeId(localNodeId)
            .add(newNode(localNodeId))
            .add(newNode(outageNodeId))
            .build();

        ShardRouting replicaShardRouting = TestShardRouting.newShardRouting(shardId, localNodeId, false, STARTED);
        ShardRouting primartShardRouting = TestShardRouting.newShardRouting(shardId, outageNodeId, true, STARTED);
        IndexRoutingTable previousWatchRoutingTable = IndexRoutingTable.builder(watchIndex)
            .addShard(replicaShardRouting)
            .addShard(primartShardRouting)
            .build();

        IndexMetadata indexMetadata = IndexMetadata.builder(Watch.INDEX)
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 6))
            .build();

        ClusterState previousState = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(previousDiscoveryNodes)
            .putRoutingTable(projectId, RoutingTable.builder().add(previousWatchRoutingTable).build())
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(indexMetadata, false))
            .build();

        ShardRouting nowPrimaryShardRouting = replicaShardRouting.moveActiveReplicaToPrimary();
        IndexRoutingTable currentWatchRoutingTable = IndexRoutingTable.builder(watchIndex).addShard(nowPrimaryShardRouting).build();

        DiscoveryNodes currentDiscoveryNodes = new DiscoveryNodes.Builder().masterNodeId(localNodeId)
            .localNodeId(localNodeId)
            .add(newNode(localNodeId))
            .build();

        ClusterState currentState = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(currentDiscoveryNodes)
            .putRoutingTable(projectId, RoutingTable.builder().add(currentWatchRoutingTable).build())
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(indexMetadata, false))
            .build();

        // initialize the previous state, so all the allocation ids are loaded
        when(watcherService.validate(any())).thenReturn(true);
        lifeCycleService.clusterChanged(new ClusterChangedEvent("whatever", previousState, currentState));

        reset(watcherService);
        when(watcherService.validate(any())).thenReturn(true);
        ClusterChangedEvent event = new ClusterChangedEvent("whatever", currentState, previousState);
        lifeCycleService.clusterChanged(event);
        verify(watcherService).reload(eq(event.state()), anyString(), any());
    }

    private void startWatcher() {
        Index index = new Index(Watch.INDEX, "uuid");
        IndexRoutingTable.Builder indexRoutingTableBuilder = IndexRoutingTable.builder(index);
        indexRoutingTableBuilder.addShard(
            TestShardRouting.newShardRouting(new ShardId(index, 0), "node_1", true, ShardRoutingState.STARTED)
        );
        IndexMetadata.Builder indexMetadataBuilder = IndexMetadata.builder(Watch.INDEX)
            .settings(settings(IndexVersion.current()).put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 6)) // the internal index format,
                                                                                                            // required
            .numberOfShards(1)
            .numberOfReplicas(0);
        ProjectMetadata metadata = ProjectMetadata.builder(projectId)
            .put(IndexTemplateMetadata.builder(HISTORY_TEMPLATE_NAME).patterns(randomIndexPatterns()))
            .put(indexMetadataBuilder)
            .build();
        ClusterState state = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putRoutingTable(projectId, RoutingTable.builder().add(indexRoutingTableBuilder.build()).build())
            .putProjectMetadata(metadata)
            .build();
        ClusterState emptyState = ClusterState.builder(new ClusterName("my-cluster"))
            .nodes(new DiscoveryNodes.Builder().masterNodeId("node_1").localNodeId("node_1").add(newNode("node_1")))
            .putProjectMetadata(metadata)
            .build();

        when(watcherService.validate(state)).thenReturn(true);

        lifeCycleService.clusterChanged(new ClusterChangedEvent("foo", state, emptyState));
        assertThat(lifeCycleService.getState().get(), is(WatcherState.STARTED));
        verify(watcherService, times(1)).reload(eq(state), anyString(), any());
        assertThat(lifeCycleService.shardRoutings(), hasSize(1));

        // reset the mock, the user has to mock everything themselves again
        reset(watcherService);
    }

    private List<String> randomIndexPatterns() {
        return IntStream.range(0, between(1, 10)).mapToObj(n -> randomAlphaOfLengthBetween(1, 100)).collect(Collectors.toList());
    }

    private static DiscoveryNode newNode(String nodeName) {
        return DiscoveryNodeUtils.builder(nodeName).build();
    }
}
