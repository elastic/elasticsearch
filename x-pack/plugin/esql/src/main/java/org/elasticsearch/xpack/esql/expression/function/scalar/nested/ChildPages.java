/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;

import java.util.function.Consumer;
import java.util.function.IntPredicate;

/**
 * Where the child documents of the parents of a page come from, so {@code NESTED_EXPAND} and {@code NESTED_ANY} read them the same way
 * whether they are stored in the parents' index or carried by a container column. Holds state, so each driver needs its own
 * instance.
 */
interface ChildPages extends Releasable {
    /**
     * Passes the children of the parents of {@code parents} to {@code consumer}, in order of parent position, in pages of
     * about {@link NestedChildren#PAGE_SIZE} children. Block 0 of each page is an {@code IntVector} of each child's parent
     * position, and the child fields follow it. Each page is released once {@code consumer} returns. A parent's remaining
     * children are skipped once {@code keepReading} says its position needs no more; it is asked after each page is consumed.
     */
    void read(Page parents, IntPredicate keepReading, Consumer<Page> consumer);

    interface Factory {
        ChildPages get(DriverContext context);
    }
}
