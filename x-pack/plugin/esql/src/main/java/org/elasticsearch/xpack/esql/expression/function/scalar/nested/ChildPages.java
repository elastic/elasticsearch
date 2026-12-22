/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;

import java.util.function.Consumer;
import java.util.function.IntPredicate;

/**
 * Where the nested objects of the parents of a page come from, so {@code NESTED_ANY} reads them the same way whether they are child
 * documents of the parents' index or the value of a column. Holds state, so each driver needs its own instance.
 */
interface ChildPages extends Releasable {
    /**
     * Passes the nested objects of the parents of {@code parents} to {@code consumer}, in order of parent position, in pages. Block 0
     * of each page is an {@code IntVector} of each object's parent position, and the fields follow it. Each page is released once
     * {@code consumer} returns. A parent's remaining objects are skipped once {@code keepReading} says its position needs no more; it
     * is asked after each page is consumed.
     */
    void read(Page parents, IntPredicate keepReading, Consumer<Page> consumer);
}
