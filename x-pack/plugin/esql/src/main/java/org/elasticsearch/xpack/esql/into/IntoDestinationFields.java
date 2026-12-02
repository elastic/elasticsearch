/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;

import java.util.Arrays;
import java.util.Map;

/**
 * Tells whether an {@code INTO} destination maps a column explicitly, as opposed to leaving it to dynamic mapping.
 * <p>
 * The writer needs that for an {@code unsigned_long} above {@link Long#MAX_VALUE}. It has no JSON number, so it can only be
 * written as its decimal string, which an explicitly mapped {@code unsigned_long} field parses exactly. A field that dynamic
 * mapping adds would take its type from that string, and become a text field.
 */
final class IntoDestinationFields {
    private static final IntoDestinationFields UNKNOWN = new IntoDestinationFields(Map.of(), true);

    /**
     * The mapping source of the write index. A node of it holds the parameters of an object, such as {@code subobjects}, and its
     * {@code properties}, which maps the name of each field to the node of that field.
     */
    private final Map<String, Object> mapping;
    private final boolean expandsDottedNames;

    private IntoDestinationFields(Map<String, Object> mapping, boolean expandsDottedNames) {
        this.mapping = mapping;
        this.expandsDottedNames = expandsDottedNames;
    }

    /**
     * The fields of the index that a write to {@code target} goes to. When that cannot be told, nothing is mapped explicitly, so that
     * a value that needs a mapped field fails instead of being written to a field that dynamic mapping may add.
     * <p>
     * That is the case for a data stream that is due to roll over on its next write: the write creates a new backing index first, and
     * the current write index says nothing about the mapping of the new one. Only a write that names the data stream triggers that
     * lazy rollover. One through an alias does not, so it goes to the current write index.
     */
    static IntoDestinationFields of(ProjectMetadata project, String target) {
        IndexAbstraction abstraction = project.getIndicesLookup().get(target);
        Index writeIndex = abstraction == null ? null : abstraction.getWriteIndex();
        if (writeIndex == null || (abstraction instanceof DataStream dataStream && dataStream.rolloverOnWrite())) {
            return UNKNOWN;
        }
        IndexMetadata index = project.index(writeIndex);
        MappingMetadata mapping = index.mapping();
        // A strict columnar index mode does not expand dotted names by default, though its mapping does not say so
        IndexMode mode = index.getIndexMode();
        boolean expandsDottedNames = mode == null || mode.isStrictColumnar() == false;
        return mapping == null ? UNKNOWN : new IntoDestinationFields(mapping.sourceAsMap(), expandsDottedNames);
    }

    /** Whether {@code column} is mapped explicitly. A field that dynamic mapping would add, by default or by a template, is not. */
    boolean isMappedExplicitly(String column) {
        String[] path = column.split("\\.", -1);
        if (isMapped(mapping, path, 0, path.length, expandsDottedNames, false)) {
            return true;
        }
        // When dotted names are expanded, which is the default, the mapper takes a trailing dot for no dot at all: "f." is "f"
        boolean trailingDot = path.length > 1 && path[path.length - 1].isEmpty();
        return trailingDot && isMapped(mapping, path, 0, path.length - 1, expandsDottedNames, true);
    }

    /**
     * Whether the fields under {@code node} map {@code path} from {@code from} up to {@code to}. The name of a field is a prefix of
     * what remains of the path, not necessarily one segment of it: an object with {@code subobjects} turned off keeps its fields
     * under their dotted names, such as {@code "metrics.count"}.
     *
     * @param parentExpands whether the enclosing object expands dotted names, which an object inherits unless it says otherwise. For the
     *                      root it is what the index mode makes of it, which the mapping does not say.
     * @param requireExpanding whether every object on the way must expand dotted names
     */
    private static boolean isMapped(
        Map<String, Object> node,
        String[] path,
        int from,
        int to,
        boolean parentExpands,
        boolean requireExpanding
    ) {
        Object subobjects = node.get("subobjects");
        boolean expands = subobjects == null ? parentExpands : expands(subobjects);
        Map<String, Object> fields = asNode(node.get("properties"));
        if ((requireExpanding && expands == false) || fields == null) {
            return false;
        }
        for (int end = to; end > from; end--) {
            String name = String.join(".", Arrays.copyOfRange(path, from, end));
            Map<String, Object> field = asNode(fields.get(name));
            if (field != null && (end == to || isMapped(field, path, end, to, expands, requireExpanding))) {
                return true;
            }
        }
        return false;
    }

    /** The node of a mapping source that {@code value} is, or {@code null} when it is not one. */
    @Nullable
    @SuppressWarnings("unchecked") // A mapping source is parsed from JSON, so the keys of its objects are strings
    private static Map<String, Object> asNode(@Nullable Object value) {
        return value instanceof Map<?, ?> ? (Map<String, Object>) value : null;
    }

    /** Only {@code subobjects} set to true expands dotted names. {@code auto} and {@code false} keep them, so are not relied on. */
    private static boolean expands(Object subobjects) {
        return Boolean.TRUE.equals(subobjects) || "true".equals(subobjects);
    }
}
