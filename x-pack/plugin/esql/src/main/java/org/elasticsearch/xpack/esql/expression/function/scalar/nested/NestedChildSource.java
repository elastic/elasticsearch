/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;

/**
 * Where {@link NestedExpandOperator} finds the children of the rows of a page. Each driver needs its own instance.
 */
interface NestedChildSource extends Releasable {
    /** Expands the rows of {@code page} into at most {@code maxRows} rows per call. Does not take {@code page}. */
    NestedExpansion expand(Page page, int maxRows);

    /**
     * The rows each expanded row repeats, as a page. Takes {@code page} and the caller owns the result. If it throws it has not
     * taken {@code page}, so it must not release it: the caller still owns it and releases it.
     */
    Page repeated(Page page);
}
