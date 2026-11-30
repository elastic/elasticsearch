/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;

import java.util.function.Consumer;

/**
 * Where {@link NestedExpandOperator} gets the children of the rows it expands: the nested documents of an index, or the
 * element columns a dataset's reader carries beside its rows. Holds per-driver state, so each driver gets its own.
 */
public interface NestedChildSource extends Releasable {
    /**
     * Hands the children of every row of {@code parents} to {@code consumer}, in row order, in pages of at most
     * {@link NestedChildren#PAGE_SIZE} children. Block 0 of each page is an {@link IntVector} of each child's row position
     * in {@code parents}, non-decreasing, and the child fields follow it. Each page is released once {@code consumer}
     * returns.
     */
    void read(Page parents, Consumer<Page> consumer);

    /** Builds one {@link NestedChildSource} per driver. */
    interface Factory {
        NestedChildSource get(DriverContext context);
    }
}
