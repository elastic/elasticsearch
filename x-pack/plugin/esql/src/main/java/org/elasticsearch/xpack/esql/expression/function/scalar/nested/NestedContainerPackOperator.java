/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AbstractPageMappingToIteratorOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainer;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.List;

/**
 * Appends the value of a column of the {@link DataType#NESTED} type: for each parent, its child documents as one
 * {@link CollectionContainer} written by {@link CollectionContainerCodec}, or null for a parent without children. One input
 * position stays one output position, but an input page is given back as several pages when its containers take more than
 * {@code outputPageBytes}. The children come from {@link NestedChildren}, the reader {@code NESTED_EXPAND} uses, so a node that
 * has no access to the parent's index can still read them through the value.
 */
public final class NestedContainerPackOperator extends AbstractPageMappingToIteratorOperator {
    /**
     * Packs the child fields {@code names} of {@code types} of the nested field {@code path}, which {@code children} reads in
     * that order. A container may take {@code maxBytes}, and an output page ends with the container that brings it to
     * {@code outputPageBytes}.
     */
    public record Factory(
        int docChannel,
        String path,
        @Nullable NestedChildren.Factory children,
        List<String> names,
        List<DataType> types,
        int maxBytes,
        long outputPageBytes
    ) implements Operator.OperatorFactory {
        public Factory(int docChannel, String path, @Nullable NestedChildren.Factory children, List<String> names, List<DataType> types) {
            this(docChannel, path, children, names, types, CollectionContainerCodec.MAX_ENCODED_BYTES, Operator.TARGET_PAGE_SIZE);
        }

        @Override
        public Operator get(DriverContext context) {
            return new NestedContainerPackOperator(context, this);
        }

        @Override
        public String describe() {
            return "NestedContainerPackOperator[columns=" + types.size() + "]";
        }
    }

    private final DriverContext context;
    private final Factory factory;
    @Nullable
    private final NestedChildren children;
    private final String description;

    private NestedContainerPackOperator(DriverContext context, Factory factory) {
        this.context = context;
        this.factory = factory;
        this.description = "nested field [" + factory.path() + "] in one document";
        this.children = factory.children() == null ? null : factory.children().get(context);
    }

    @Override
    protected ReleasableIterator<Page> receive(Page page) {
        if (children == null) {
            return appendBlocks(page, ReleasableIterator.single(context.blockFactory().newConstantNullBlock(page.getPositionCount())));
        }
        DocVector docs = ((DocBlock) page.getBlock(factory.docChannel())).asVector();
        return new Packed(page, children.expand(docs, NestedChildren.PAGE_SIZE));
    }

    /** Slices of {@code page} with their containers. Owns {@code page} until the last slice is given or it is closed. */
    private final class Packed implements ReleasableIterator<Page> {
        private final Page page;
        private final NestedChildren.Expansion expansion;
        /** The rows being packed. A parent's children can go on in the rows after them. */
        @Nullable
        private NestedChildren.Rows rows;
        private int nextRow;
        private int nextParent;

        private Packed(Page page, NestedChildren.Expansion expansion) {
            this.page = page;
            this.expansion = expansion;
        }

        @Override
        public boolean hasNext() {
            return nextParent < page.getPositionCount();
        }

        @Override
        public Page next() {
            int start = nextParent;
            Block containers = null;
            Page parents = null;
            Page result = null;
            try {
                containers = packUntilPageIsFull();
                parents = page.slice(start, nextParent);
                result = parents.appendBlock(containers);
            } finally {
                if (result == null) {
                    Releasables.closeExpectNoException(containers, parents);
                }
            }
            if (hasNext() == false) {
                close();
            }
            return result;
        }

        private Block packUntilPageIsFull() {
            try (BytesRefBlock.Builder packed = context.blockFactory().newBytesRefBlockBuilder(page.getPositionCount() - nextParent)) {
                long bytes = 0;
                while (hasNext() && bytes < factory.outputPageBytes()) {
                    bytes += packParent(packed, nextParent);
                    nextParent++;
                }
                return packed.build();
            }
        }

        /** Appends the container of {@code parent}, or null when it has no children, and returns the bytes it takes. */
        private int packParent(BytesRefBlock.Builder packed, int parent) {
            if (hasRowOf(parent) == false) {
                throw new IllegalStateException("the parent at [" + parent + "] has no row");
            }
            if (rows.isChild(nextRow) == false) {
                nextRow++;
                packed.appendNull();
                return 0;
            }
            try (CollectionContainer objects = readChildren(parent)) {
                return CollectionContainerCodec.append(packed, objects, context.blockFactory(), factory.maxBytes(), description);
            }
        }

        private CollectionContainer readChildren(int parent) {
            Block.Builder[] builders = new Block.Builder[factory.types().size()];
            Block[] fields = new Block[builders.length];
            CollectionContainer objects = null;
            try {
                for (int f = 0; f < builders.length; f++) {
                    builders[f] = PlannerUtils.toElementType(factory.types().get(f)).newBlockBuilder(1, context.blockFactory());
                }
                int count = 0;
                long valueBytes = 0;
                while (hasRowOf(parent)) {
                    int end = endOfRowsOf(parent);
                    for (Block field : rows.fields()) {
                        valueBytes += CollectionContainerCodec.valueBytes(field, nextRow, end);
                    }
                    CollectionContainerCodec.checkValueBytes(valueBytes, factory.maxBytes(), description);
                    for (int f = 0; f < builders.length; f++) {
                        builders[f].copyFrom(rows.fields()[f], nextRow, end);
                    }
                    count += end - nextRow;
                    nextRow = end;
                }
                for (int f = 0; f < builders.length; f++) {
                    fields[f] = builders[f].build();
                }
                objects = new CollectionContainer(factory.names(), factory.types(), new Page(count, fields));
                return objects;
            } finally {
                Releasables.closeExpectNoException(builders);
                if (objects == null) {
                    Releasables.closeExpectNoException(fields);
                }
            }
        }

        /** Whether the next row is one of {@code parent}, which takes the next rows from the expansion once these are used up. */
        private boolean hasRowOf(int parent) {
            if (rows == null || nextRow == rows.count()) {
                releaseRows();
                if (expansion.hasNext() == false) {
                    return false;
                }
                rows = expansion.next();
                nextRow = 0;
            }
            return rows.positions()[rows.offset() + nextRow] == parent;
        }

        private int endOfRowsOf(int parent) {
            int end = nextRow + 1;
            while (end < rows.count() && rows.positions()[rows.offset() + end] == parent) {
                end++;
            }
            return end;
        }

        private void releaseRows() {
            if (rows != null) {
                Releasables.closeExpectNoException(rows.fields());
                rows = null;
            }
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(this::releaseRows, page, expansion);
        }
    }

    @Override
    public String toString() {
        return factory.describe();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(children, super::close);
    }
}
