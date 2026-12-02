/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import java.util.List;

/**
 * The path of a leaf below the {@link FieldMapper#resolvesColumnGroup() group mapper} that owns it, as the source spelled it: one
 * entry per source field name, dots included. {@code {"h":{"zero":{"count":1}}}} and {@code {"h":{"zero.count":1}}} both join to
 * {@code zero.count}, but their path names are {@code [zero, count]} and {@code [zero.count]}.
 * <p>
 * The row path leaves it to the mapper whether dots in the field names within its value are expanded into objects: a mapper that
 * sets {@link ContentPath#setWithinLeafObject} sees {@code zero.count} as one field name. Handing over the path names, rather than
 * only the joined key, gives a group mapper the same choice on the batch path.
 * <p>
 * Two paths are equal when their path names are. Group mappers read the joined key once per column of every chunk, so it is
 * computed on first use and cached.
 */
public final class SubFieldPath {

    private final List<String> pathNames;
    /**
     * Not volatile: a racing thread at worst joins the path names again, and as a {@link String} is immutable it can only ever see
     * {@code null} or a complete value.
     */
    private String joined;

    /**
     * @param pathNames the source field names below the owner, outermost first. A source name that spans the owner's path
     *                   contributes the part below it, so for an owner at {@code h}, {@code {"h.zero":{"count":1}}} has the
     *                   path names {@code [zero, count]}.
     */
    public SubFieldPath(List<String> pathNames) {
        this.pathNames = List.copyOf(pathNames);
        assert this.pathNames.isEmpty() == false : "a sub-field path has at least one path name";
    }

    public static SubFieldPath of(String... pathNames) {
        return new SubFieldPath(List.of(pathNames));
    }

    /** The source field names below the owner, outermost first. */
    public List<String> pathNames() {
        return pathNames;
    }

    /**
     * The path names joined with dots: the key the row path sees with every dot expanded, and the key a {@code flattened} field
     * indexes either way.
     */
    public String joined() {
        String result = joined;
        if (result == null) {
            result = pathNames.size() == 1 ? pathNames.getFirst() : String.join(".", pathNames);
            joined = result;
        }
        return result;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof SubFieldPath other && pathNames.equals(other.pathNames);
    }

    @Override
    public int hashCode() {
        return pathNames.hashCode();
    }

    @Override
    public String toString() {
        return pathNames.toString();
    }
}
