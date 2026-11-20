/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.Index;

import java.util.Map;

/**
 * What the mapping of an {@code INTO} destination says about a column, for the one decision that the writer cannot leave to the
 * destination: how to encode a value that has no JSON number. It is the mapping of the node that writes, the same view of the
 * cluster that its other checks of the destination use, and it only answers whether a field is mapped explicitly, as opposed to
 * left to dynamic mapping.
 */
final class IntoDestinationFields {
    private IntoDestinationFields() {}

    /**
     * Whether the write index of {@code target} maps {@code column} explicitly. A field that dynamic mapping would add, whether by
     * default or by a dynamic template, is not.
     */
    static boolean isMappedExplicitly(ProjectMetadata project, String target, String column) {
        IndexAbstraction abstraction = project.getIndicesLookup().get(target);
        Index writeIndex = abstraction == null ? null : abstraction.getWriteIndex();
        MappingMetadata mapping = writeIndex == null ? null : project.index(writeIndex).mapping();
        if (mapping == null) {
            return false;
        }
        Map<?, ?> node = mapping.sourceAsMap();
        for (String segment : column.split("\\.")) {
            if (node.get("properties") instanceof Map<?, ?> properties && properties.get(segment) instanceof Map<?, ?> field) {
                node = field;
            } else {
                return false;
            }
        }
        return true;
    }
}
