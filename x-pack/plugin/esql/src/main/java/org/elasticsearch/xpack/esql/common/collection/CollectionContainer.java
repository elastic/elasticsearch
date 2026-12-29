/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.common.collection;

import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

/**
 * A typed collection of objects, stored column by column: the {@link #schema} of the objects, and a {@link #page} with one
 * position per object and one block per child of the schema, null where an object has none.
 * {@link CollectionContainerCodec} stores a whole collection as a single value, so one position of a column can hold many objects.
 * <p>
 * Each child has a block of its type's element type or of nulls. A {@link DataType#NESTED} child has a block of bytes, each
 * value a collection of the child's own schema stored by {@link CollectionContainerCodec}, or of nulls. A collection owns its
 * page once it is created: closing the collection releases the page. If it can't be created, the page is still the caller's to
 * release.
 * </p>
 */
public record CollectionContainer(CollectionSchema schema, Page page) implements Releasable {
    /**
     * Checks the block of each child, but not the collections a {@link DataType#NESTED} child holds:
     * {@link CollectionContainerCodec#decode} checks those as it reads them.
     *
     * @throws IllegalArgumentException if there isn't one child for each block, or if a block can't hold its child's type
     */
    public CollectionContainer {
        if (schema.children().size() != page.getBlockCount()) {
            throw new IllegalArgumentException(
                "a collection schema of [" + schema.children().size() + "] children for [" + page.getBlockCount() + "] blocks"
            );
        }
        for (int c = 0; c < schema.children().size(); c++) {
            CollectionSchema.Child child = schema.children().get(c);
            ElementType actual = page.getBlock(c).elementType();
            if (actual != ElementType.NULL && actual != elementType(child.type())) {
                throw new IllegalArgumentException(
                    "child [" + child.name() + "] of type [" + child.type().typeName() + "] can't be held in a block of [" + actual + "]"
                );
            }
        }
    }

    /** The element type of a block that holds values of a child of {@code type}. */
    private static ElementType elementType(DataType type) {
        return type == DataType.NESTED ? ElementType.BYTES_REF : PlannerUtils.toElementType(type);
    }

    @Override
    public void close() {
        page.releaseBlocks();
    }
}
