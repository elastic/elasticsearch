/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.datastreams;

import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.datastreams.DeleteDataStreamAction;
import org.elasticsearch.action.datastreams.ModifyDataStreamsAction;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.DataStreamAction;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.Collection;
import java.util.List;

import static org.elasticsearch.cluster.routing.allocation.decider.ShardsLimitAllocationDecider.CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;

/**
 * Deleting indices other than through the delete index API, which reroutes on its own, must also reroute, because the shards it removes
 * may have been what kept another shard from being allocated. Each test fills the only data node up to
 * {@code cluster.routing.allocation.total_shards_per_node}, creates an index whose shard cannot be allocated, and then deletes shards in
 * a way that does not otherwise start or fail any shard, so that only a reroute triggered by the deletion can allocate the waiting shard.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class DeleteIndicesRerouteIT extends ESIntegTestCase {

    private static final String DATA_STREAM = "logs-reroute";
    private static final String WAITING_INDEX = "waiting";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(DataStreamsPlugin.class);
    }

    public void testDeletingADataStreamReroutes() throws Exception {
        createDataStream();
        fillNodeAndCreateWaitingIndex();

        assertAcked(
            client().execute(DeleteDataStreamAction.INSTANCE, new DeleteDataStreamAction.Request(TEST_REQUEST_TIMEOUT, DATA_STREAM))
        );

        ensureGreen(WAITING_INDEX);
    }

    public void testDeletingABackingIndexReroutes() throws Exception {
        createDataStream();
        assertAcked(indicesAdmin().prepareRolloverIndex(DATA_STREAM));
        final String oldBackingIndex = clusterState().metadata().getProject().dataStreams().get(DATA_STREAM).getIndices().get(0).getName();
        ensureGreen(DATA_STREAM);
        fillNodeAndCreateWaitingIndex();

        assertAcked(
            client().execute(
                ModifyDataStreamsAction.INSTANCE,
                new ModifyDataStreamsAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    List.of(DataStreamAction.deleteBackingIndex(DATA_STREAM, oldBackingIndex))
                )
            )
        );

        ensureGreen(WAITING_INDEX);
    }

    public void testRemovingAnIndexByAliasActionReroutes() throws Exception {
        final String removedIndex = "removed";
        createIndex(removedIndex, 1, 0);
        ensureGreen(removedIndex);
        fillNodeAndCreateWaitingIndex();

        assertAcked(indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).removeIndex(removedIndex));

        ensureGreen(WAITING_INDEX);
    }

    private void createDataStream() throws Exception {
        DataStreamIT.putComposableIndexTemplate("reroute-template", null, List.of(DATA_STREAM), indexSettings(1, 0).build(), null);
        assertAcked(
            client().execute(
                CreateDataStreamAction.INSTANCE,
                new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, DATA_STREAM)
            )
        );
        ensureGreen(DATA_STREAM);
    }

    /**
     * Limits the data node to the shards it already holds, then creates an index whose shard therefore cannot be allocated.
     */
    private void fillNodeAndCreateWaitingIndex() {
        final ClusterState state = clusterState();
        final int shardsOnNode = state.getRoutingNodes().node(state.nodes().getDataNodes().keySet().iterator().next()).size();
        updateClusterSettings(Settings.builder().put(CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING.getKey(), shardsOnNode));

        assertAcked(
            indicesAdmin().prepareCreate(WAITING_INDEX).setSettings(indexSettings(1, 0)).setWaitForActiveShards(ActiveShardCount.NONE)
        );
        assertTrue(
            "the shard of [" + WAITING_INDEX + "] must not fit on the node",
            clusterState().routingTable().index(WAITING_INDEX).allPrimaryShardsUnassigned()
        );
    }

    private static ClusterState clusterState() {
        return internalCluster().getCurrentMasterNodeInstance(ClusterService.class).state();
    }
}
