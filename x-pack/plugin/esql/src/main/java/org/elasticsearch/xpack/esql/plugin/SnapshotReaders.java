/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.search.SearchContextIdForNode;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.internal.ShardSearchContextId;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The readers a {@link QuerySnapshot} holds on one cluster. A shard it doesn't hold is skipped, and a shard it holds without a
 * reader failed when the snapshot was taken.
 */
final class SnapshotReaders implements Writeable {
    private final Map<ShardId, SearchContextIdForNode> readers;

    SnapshotReaders(Map<ShardId, SearchContextIdForNode> readers) {
        this.readers = Map.copyOf(readers);
    }

    SnapshotReaders(StreamInput in) throws IOException {
        this.readers = in.readImmutableMap(ShardId::new, SearchContextIdForNode::new);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeMap(readers, StreamOutput::writeWriteable, StreamOutput::writeWriteable);
    }

    /**
     * Whether the snapshot holds {@code shard}, with a reader or as a shard that failed.
     */
    boolean holds(ShardId shard) {
        return readers.containsKey(shard);
    }

    /**
     * The reader of {@code shard}, or {@code null} if the snapshot holds none.
     */
    @Nullable
    ShardSearchContextId readerId(ShardId shard) {
        SearchContextIdForNode reader = readers.get(shard);
        return reader == null ? null : reader.getSearchContextId();
    }

    /**
     * Whether any copy of {@code shard} can reopen its reader, rather than only the copy that holds it.
     */
    boolean reproducible(ShardId shard) {
        ShardSearchContextId readerId = readerId(shard);
        return readerId != null && readerId.isRetryable();
    }

    /**
     * The copies {@code shard} may be read on: the one that holds its reader, then the other searchable ones if they can reopen it.
     */
    List<DiscoveryNode> copies(ProjectState project, ShardId shard) {
        SearchContextIdForNode reader = readers.get(shard);
        List<DiscoveryNode> copies = new ArrayList<>();
        if (reader == null || reader.getNode() == null) {
            return copies;
        }
        DiscoveryNodes nodes = project.cluster().nodes();
        DiscoveryNode holder = nodes.get(reader.getNode());
        if (holder != null) {
            copies.add(holder);
        }
        IndexRoutingTable routing = project.routingTable().index(shard.getIndex());
        if (reproducible(shard) && routing != null) {
            // the copies a search on a point in time falls back to
            for (ShardRouting copy : routing.shard(shard.id()).activeInitializingShardsRandomIt()) {
                DiscoveryNode node = nodes.get(copy.currentNodeId());
                if (copy.isSearchable() && node != null && node.equals(holder) == false) {
                    copies.add(node);
                }
            }
        }
        return copies;
    }

    Map<ShardId, SearchContextIdForNode> readers() {
        return readers;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof SnapshotReaders other && readers.equals(other.readers);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(readers);
    }

    @Override
    public String toString() {
        return "SnapshotReaders" + readers;
    }
}
