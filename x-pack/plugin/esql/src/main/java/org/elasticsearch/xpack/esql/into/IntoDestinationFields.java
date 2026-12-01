/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.Index;

import java.util.Arrays;
import java.util.Map;

/**
 * What the mapping of an {@code INTO} destination says about a column, for the one decision that the writer cannot leave to the
 * destination: how to encode a value that has no JSON number. It is the mapping of the node that writes, the same view of the
 * cluster that its other checks of the destination use, and it only answers whether a field is mapped explicitly, as opposed to
 * left to dynamic mapping.
 * <p>
 * The mapping is parsed once, when this is created, since a wide query asks about many columns.
 */
final class IntoDestinationFields {
    private static final IntoDestinationFields UNKNOWN = new IntoDestinationFields(Map.of());

    private final Map<?, ?> mapping;

    private IntoDestinationFields(Map<?, ?> mapping) {
        this.mapping = mapping;
    }

    /**
     * The fields of the index that a write to {@code target} goes to. When that cannot be told, nothing is mapped explicitly, so that
     * a value that needs a mapped field fails instead of being written to a field that dynamic mapping may add.
     * <p>
     * That is the case for a data stream that is due to roll over on its next write: the write creates a new backing index first, and
     * the current write index says nothing about the mapping of the new one.
     */
    static IntoDestinationFields of(ProjectMetadata project, String target) {
        IndexAbstraction abstraction = project.getIndicesLookup().get(target);
        Index writeIndex = abstraction == null ? null : abstraction.getWriteIndex();
        if (writeIndex == null || rollsOverOnWrite(project, writeIndex)) {
            return UNKNOWN;
        }
        MappingMetadata mapping = project.index(writeIndex).mapping();
        return mapping == null ? UNKNOWN : new IntoDestinationFields(mapping.sourceAsMap());
    }

    private static boolean rollsOverOnWrite(ProjectMetadata project, Index writeIndex) {
        IndexAbstraction backingIndex = project.getIndicesLookup().get(writeIndex.getName());
        DataStream dataStream = backingIndex == null ? null : backingIndex.getParentDataStream();
        return dataStream != null && dataStream.rolloverOnWrite();
    }

    /** Whether {@code column} is mapped explicitly. A field that dynamic mapping would add, by default or by a template, is not. */
    boolean isMappedExplicitly(String column) {
        return isMapped(mapping, column.split("\\."), 0);
    }

    /**
     * Whether the fields of {@code object} map {@code path} from {@code from} on. The name of a field is a prefix of what remains of
     * the path, not necessarily one segment of it: an object with {@code subobjects} turned off keeps its fields under their dotted
     * names, such as {@code "metrics.count"}.
     */
    private static boolean isMapped(Map<?, ?> object, String[] path, int from) {
        if (object.get("properties") instanceof Map<?, ?> properties) {
            for (int end = path.length; end > from; end--) {
                String name = String.join(".", Arrays.copyOfRange(path, from, end));
                if (properties.get(name) instanceof Map<?, ?> field && (end == path.length || isMapped(field, path, end))) {
                    return true;
                }
            }
        }
        return false;
    }
}
