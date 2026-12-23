/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.core.Nullable;

import java.util.Map;

import static org.elasticsearch.xpack.esql.session.IndexResolver.isNested;

/**
 * Which documents hold each field of one index: the top-level documents, or the nested objects of a collection. Field caps names
 * every field by its dotted path and does not say what holds it, so the nested object that holds it is found among its dotted
 * prefixes. That is exact: where an object has subobjects, the dots of a name are objects, and where it has none, a mapping is
 * rejected if a field beside a nested object has a name under it.
 * <p>
 * This knows one index only. {@link IndexResolver} groups the fields of every index by the documents that hold them. A dataset's
 * schema is a tree already and needs none of this.
 */
final class IndexNestedFields {
    private IndexNestedFields() {}

    /**
     * The nested object whose documents hold {@code field} in this index: the nearest nested object above it, or {@code null} for a
     * field of the top-level documents. A nested object is held by the one above it, and a runtime field, defined at the root of the
     * mapping whatever its name, by the top-level documents.
     */
    @Nullable
    static String nestedOwner(IndexFieldCapabilities field, Map<String, IndexFieldCapabilities> fields) {
        return field.isRuntimeField() ? null : nestedObjectAbove(field.name(), fields);
    }

    /** The nearest nested object that {@code name} is under in this index, or {@code null} when none is. */
    @Nullable
    static String nestedObjectAbove(String name, Map<String, IndexFieldCapabilities> fields) {
        int dot = name.lastIndexOf('.');
        return dot < 0 ? null : pathFor(name.substring(0, dot), fields);
    }

    /** The nested object that is {@code name} or holds it in this index, or {@code null} when none does. */
    @Nullable
    private static String pathFor(String name, Map<String, IndexFieldCapabilities> fields) {
        String candidate = name;
        while (true) {
            IndexFieldCapabilities field = fields.get(candidate);
            if (field != null && isNested(field)) {
                return candidate;
            }
            int dot = candidate.lastIndexOf('.');
            if (dot < 0) {
                return null;
            }
            candidate = candidate.substring(0, dot);
        }
    }
}
