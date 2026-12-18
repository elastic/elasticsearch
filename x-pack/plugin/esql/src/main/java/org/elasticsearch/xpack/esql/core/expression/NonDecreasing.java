/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSortParser.NonDecreasingKey;

/**
 * A function that never decreases as one of its arguments grows while its other arguments are constant, such as
 * {@code DATE_TRUNC(1 hour, field)} in {@code field}.
 */
public interface NonDecreasing {
    /**
     * The argument the function never decreases in.
     */
    Expression nonDecreasingArgument();

    /**
     * The function of that argument as longs, with its other arguments folded, or {@code null} if it isn't defined for every
     * value of the argument.
     */
    @Nullable
    NonDecreasingKey nonDecreasingFunction(FoldContext ctx);
}
