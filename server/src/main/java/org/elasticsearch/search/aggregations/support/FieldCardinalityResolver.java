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
 */
@FunctionalInterface
public interface FieldCardinalityResolver extends ToLongFunction<String> {

    /** Upper bound, exact when needed to compare with {@code limit}, or {@code -1} if unknown. */
    long cardinality(String field, long limit);

    /** Upper bound, or {@code -1} if unknown. */
    @Override
    default long applyAsLong(String field) {
        return cardinality(field, Long.MAX_VALUE);
    }
}
