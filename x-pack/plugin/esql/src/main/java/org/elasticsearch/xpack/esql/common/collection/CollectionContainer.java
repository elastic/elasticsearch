/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.common.collection;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A typed collection of objects, stored column by column: the {@link #names} and {@link #types} of the fields of the objects, and
 * a {@link #page} with one position per object and one block per field, null where an object has none.
 * {@link CollectionContainerCodec} stores a whole collection as a single value, so one position of a column can hold many objects.
 * <p>
 * Each field has a name of its own, and a block of its type's element type or of nulls. A collection owns its page once it is
 * created: closing the collection releases the page. If it can't be created, the page is still the caller's to release.
 * </p>
 */
public record CollectionContainer(List<String> names, List<DataType> types, Page page) implements Releasable {
    /**
     * @throws IllegalArgumentException if there isn't one name and one type for each block, if two fields share a name, or if a
     *                                  block can't hold its field's type
     */
    public CollectionContainer {
        names = List.copyOf(names);
        types = List.copyOf(types);
        checkCounts(names, types, page);
        checkNames(names);
        checkBlocks(names, types, page);
    }

    private static void checkCounts(List<String> names, List<DataType> types, Page page) {
        if (names.size() != types.size() || types.size() != page.getBlockCount()) {
            throw new IllegalArgumentException(
                "a collection container names ["
                    + names.size()
                    + "] fields of ["
                    + types.size()
                    + "] types for ["
                    + page.getBlockCount()
                    + "] blocks"
            );
        }
    }

    private static void checkNames(List<String> names) {
        Set<String> seen = new HashSet<>();
        for (String name : names) {
            if (seen.add(name) == false) {
                throw new IllegalArgumentException("a collection container has more than one field [" + name + "]");
            }
        }
    }

    private static void checkBlocks(List<String> names, List<DataType> types, Page page) {
        for (int f = 0; f < types.size(); f++) {
            Block block = page.getBlock(f);
            ElementType actual = block.elementType();
            if (actual != ElementType.NULL && actual != PlannerUtils.toElementType(types.get(f))) {
                throw new IllegalArgumentException(
                    "field [" + names.get(f) + "] of type [" + types.get(f).typeName() + "] can't be held in a block of [" + actual + "]"
                );
            }
        }
    }

    @Override
    public void close() {
        page.releaseBlocks();
    }
}
