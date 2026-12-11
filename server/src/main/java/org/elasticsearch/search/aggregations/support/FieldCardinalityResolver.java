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
 * Counts the distinct values of fields to decide on parallel collection.
 * {@link #applyAsLong} returns an upper bound, or {@code -1} if unknown.
 */
public interface FieldCardinalityResolver extends ToLongFunction<String> {

    /** Like {@link #applyAsLong}, but exact when needed to compare with {@code limit}. */
    long cardinality(String field, long limit);

    /** Calls {@link #cardinality} if supported, else {@link #applyAsLong}. */
    static long cardinality(ToLongFunction<String> resolver, String field, long limit) {
        return resolver instanceof FieldCardinalityResolver r ? r.cardinality(field, limit) : resolver.applyAsLong(field);
    }
}
