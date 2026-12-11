/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.support;

import java.util.function.ToLongFunction;

/**
 * Distinct-value counts of fields, used to decide whether to collect in parallel. {@link #applyAsLong} is an upper
 * bound, or {@code -1} if unknown.
 */
public interface FieldCardinalityResolver extends ToLongFunction<String> {

    /**
     * Like {@link #applyAsLong}, but exact when the bound alone can't tell whether the field has fewer than
     * {@code limit} distinct values.
     */
    long cardinality(String field, long limit);

    /** {@link #cardinality} if {@code resolver} supports it, else its upper bound. */
    static long cardinality(ToLongFunction<String> resolver, String field, long limit) {
        return resolver instanceof FieldCardinalityResolver r ? r.cardinality(field, limit) : resolver.applyAsLong(field);
    }
}
