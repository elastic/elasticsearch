/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.search.SearchContextIdForNode;
import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Where a cluster's coordinator reads each shard of a query's snapshot.
 */
public class SnapshotReadersTests extends AbstractWireSerializingTestCase<SnapshotReaders> {

    /**
     * One index with one shard, on a primary and two replicas.
     */
    private final ProjectState project = ClusterStateCreationUtils.state(
        "idx",
        true,
        ShardRoutingState.STARTED,
        ShardRoutingState.STARTED,
        ShardRoutingState.STARTED
    ).projectState();
    private final IndexShardRoutingTable routing = project.routingTable().index("idx").shard(0);
    private final ShardId shard = routing.shardId();

    /**
     * A writable shard's reader is bound to the copy that holds it, so the shard is read there only.
     */
    public void testWritableShardIsReadWhereItsReaderIs() {
        DiscoveryNode holder = copy(1);
        SnapshotReaders readers = new SnapshotReaders(Map.of(shard, reader(holder, null)));
        assertFalse(readers.reproducible(shard));
        assertThat(readers.copies(project, shard), equalTo(List.of(holder)));
    }

    /**
     * Any copy can reopen a reader with a searcher id, so the shard is read where the reader is first, then on the others.
     */
    public void testReproducibleShardIsReadOnAnyCopyItsReaderFirst() {
        DiscoveryNode holder = copy(2);
        SnapshotReaders readers = new SnapshotReaders(Map.of(shard, reader(holder, "commit")));
        assertTrue(readers.reproducible(shard));
        List<DiscoveryNode> nodes = readers.copies(project, shard);
        assertThat(nodes.getFirst(), equalTo(holder));
        assertThat(nodes, containsInAnyOrder(copy(0), copy(1), copy(2)));
    }

    /**
     * A reproducible shard falls back to initializing copies too, as a search on a point in time does.
     */
    public void testFallsBackToInitializingCopies() {
        ProjectState initializing = ClusterStateCreationUtils.state(
            "idx",
            true,
            ShardRoutingState.STARTED,
            ShardRoutingState.STARTED,
            ShardRoutingState.INITIALIZING
        ).projectState();
        IndexShardRoutingTable copies = initializing.routingTable().index("idx").shard(0);
        DiscoveryNode holder = initializing.cluster().nodes().get(copies.primaryShard().currentNodeId());
        SnapshotReaders readers = new SnapshotReaders(Map.of(copies.shardId(), reader(holder, "commit")));
        List<DiscoveryNode> nodes = readers.copies(initializing, copies.shardId());
        DiscoveryNode started = null;
        DiscoveryNode recovering = null;
        for (int c = 0; c < copies.size(); c++) {
            var copy = copies.shard(c);
            DiscoveryNode node = initializing.cluster().nodes().get(copy.currentNodeId());
            if (copy.primary() == false && copy.started()) {
                started = node;
            } else if (copy.initializing()) {
                recovering = node;
            }
        }
        assertThat("the holder, then the started copies, then the initializing ones", nodes, equalTo(List.of(holder, started, recovering)));
    }

    /**
     * A shard the snapshot doesn't hold has no reader and no copy.
     */
    public void testShardWithoutReader() {
        SnapshotReaders readers = new SnapshotReaders(Map.of());
        assertThat(readers.readerId(shard), nullValue());
        assertFalse(readers.reproducible(shard));
        assertThat(readers.copies(project, shard), equalTo(List.of()));
    }

    /**
     * The sender takes the nodes out of a shard's list as it tries them, so each call returns its own list.
     */
    public void testEachCallReturnsItsOwnCopies() {
        SnapshotReaders readers = new SnapshotReaders(Map.of(shard, reader(copy(0), "commit")));
        readers.copies(project, shard).clear();
        assertThat(readers.copies(project, shard).size(), equalTo(3));
    }

    @Override
    protected Writeable.Reader<SnapshotReaders> instanceReader() {
        return SnapshotReaders::new;
    }

    @Override
    protected SnapshotReaders createTestInstance() {
        return randomReaders();
    }

    @Override
    protected SnapshotReaders mutateInstance(SnapshotReaders instance) {
        Map<ShardId, SearchContextIdForNode> readers = new HashMap<>(instance.readers());
        if (readers.isEmpty() || randomBoolean()) {
            readers.put(randomShardId(), randomReader());
        } else {
            readers.remove(randomFrom(readers.keySet()));
        }
        return new SnapshotReaders(readers);
    }

    static SnapshotReaders randomReaders() {
        Map<ShardId, SearchContextIdForNode> readers = new HashMap<>();
        for (int i = between(0, 5); i > 0; i--) {
            readers.put(randomShardId(), randomReader());
        }
        return new SnapshotReaders(readers);
    }

    private static ShardId randomShardId() {
        return new ShardId(new Index(randomAlphaOfLength(5), randomAlphaOfLength(10)), between(0, 10));
    }

    private static SearchContextIdForNode randomReader() {
        return new SearchContextIdForNode(
            randomBoolean() ? null : randomAlphaOfLength(5),
            randomAlphaOfLength(10),
            new ShardSearchContextId(randomAlphaOfLength(10), randomNonNegativeLong(), randomBoolean() ? null : randomAlphaOfLength(10))
        );
    }

    private DiscoveryNode copy(int i) {
        List<DiscoveryNode> nodes = new ArrayList<>();
        for (int c = 0; c < routing.size(); c++) {
            nodes.add(project.cluster().nodes().get(routing.shard(c).currentNodeId()));
        }
        return nodes.get(i);
    }

    private static SearchContextIdForNode reader(DiscoveryNode node, String searcherId) {
        return new SearchContextIdForNode(null, node.getId(), new ShardSearchContextId("session", randomNonNegativeLong(), searcherId));
    }
}
