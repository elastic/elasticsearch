/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AbstractPageMappingToIteratorOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainer;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.List;

/**
 * Appends the value of a column of the {@link DataType#NESTED} type: for each parent, its child documents as one
 * {@link CollectionContainer} written by {@link CollectionContainerCodec}, or null for a parent without children. One input
 * position stays one output position, but an input page is given back as several pages when its containers take more than
 * {@code outputPageBytes}. The children come from {@link NestedChildren}, the reader {@code NESTED_EXPAND} uses, so a node that
 * has no access to the parent's index can still read them through the value.
 * <p>
 * After {@code NESTED_EXPAND}, a document with {@code n} nested objects comes as {@code n} consecutive positions, and each of
 * them holds the parent's whole array. Packing each position on its own would read all {@code n} children {@code n} times and
 * keep {@code n} copies of the same container. So consecutive positions of the same document are a run: the children of a
 * run are read once, from its first position, and its positions share one container through an {@link OrdinalBytesRefBlock}.
 * A page without a run is packed position by position.
 */
public final class NestedContainerPackOperator extends AbstractPageMappingToIteratorOperator {
    /**
     * Packs the children of {@code schema}, which {@code children} reads in that order. An output page ends with the container
     * that brings it to {@code outputPageBytes}.
     */
    public record Factory(int docChannel, @Nullable NestedChildren.Factory children, CollectionSchema schema, long outputPageBytes)
        implements
            Operator.OperatorFactory {
        public Factory {
            if (outputPageBytes <= 0) {
                throw new IllegalArgumentException("outputPageBytes must be positive but was [" + outputPageBytes + "]");
            }
        }

        public Factory(int docChannel, @Nullable NestedChildren.Factory children, CollectionSchema schema) {
            this(docChannel, children, schema, Operator.TARGET_PAGE_SIZE);
        }

        @Override
        public Operator get(DriverContext context) {
            return new NestedContainerPackOperator(context, this);
        }

        @Override
        public String describe() {
            return "NestedContainerPackOperator[columns=" + schema.children().size() + "]";
        }
    }

    private final DriverContext context;
    private final Factory factory;
    @Nullable
    private final NestedChildren children;

    private NestedContainerPackOperator(DriverContext context, Factory factory) {
        this.context = context;
        this.factory = factory;
        this.children = factory.children() == null ? null : factory.children().get(context);
    }

    @Override
    protected ReleasableIterator<Page> receive(Page page) {
        if (children == null) {
            return appendBlocks(page, ReleasableIterator.single(context.blockFactory().newConstantNullBlock(page.getPositionCount())));
        }
        DocVector docs = ((DocBlock) page.getBlock(factory.docChannel())).asVector();
        int[] runs = runs(docs);
        if (runs == null) {
            return new Packed(page, null, null, children.expand(docs, NestedChildren.PAGE_SIZE));
        }
        DocVector firsts = null;
        NestedChildren.Expansion expansion = null;
        try {
            firsts = docs.filter(false, firstPositions(runs));
            expansion = children.expand(firsts, NestedChildren.PAGE_SIZE);
            Packed packed = new Packed(page, runs, firsts, expansion);
            firsts = null;
            expansion = null;
            return packed;
        } finally {
            Releasables.closeExpectNoException(expansion, firsts);
        }
    }

    /**
     * The run of each position of {@code docs}, where a run is consecutive positions of the same document, or null when no two
     * consecutive positions are the same document.
     */
    @Nullable
    private static int[] runs(DocVector docs) {
        int[] runs = null;
        for (int p = 1; p < docs.getPositionCount(); p++) {
            if (sameDocument(docs, p - 1, p)) {
                runs = new int[docs.getPositionCount()];
                break;
            }
        }
        if (runs == null) {
            return null;
        }
        for (int p = 1; p < runs.length; p++) {
            runs[p] = sameDocument(docs, p - 1, p) ? runs[p - 1] : runs[p - 1] + 1;
        }
        return runs;
    }

    private static boolean sameDocument(DocVector docs, int first, int second) {
        return docs.docs().getInt(first) == docs.docs().getInt(second)
            && docs.segments().getInt(first) == docs.segments().getInt(second)
            && docs.shards().getInt(first) == docs.shards().getInt(second);
    }

    private static int[] firstPositions(int[] runs) {
        int[] firsts = new int[runs[runs.length - 1] + 1];
        for (int p = runs.length - 1; p >= 0; p--) {
            firsts[runs[p]] = p;
        }
        return firsts;
    }

    /**
     * Slices of {@code page} with their containers. Owns {@code page}, {@code expanded} and {@code expansion} until the last slice
     * is given or it is closed. With {@code runs}, {@code expansion} reads {@code expanded}, the first position of each run.
     */
    private final class Packed implements ReleasableIterator<Page> {
        private final Page page;
        @Nullable
        private final int[] runs;
        @Nullable
        private DocVector expanded;
        private final NestedChildren.Expansion expansion;
        /** The rows being packed. A parent's children can go on in the rows after them. */
        @Nullable
        private NestedChildren.Rows rows;
        private int nextRow;
        private int nextParent;

        private Packed(Page page, @Nullable int[] runs, @Nullable DocVector expanded, NestedChildren.Expansion expansion) {
            this.page = page;
            this.runs = runs;
            this.expanded = expanded;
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
            if (runs != null) {
                return packRunsUntilPageIsFull();
            }
            try (BytesRefBlock.Builder packed = context.blockFactory().newBytesRefBlockBuilder(page.getPositionCount() - nextParent)) {
                long bytes = 0;
                while (hasNext() && bytes < factory.outputPageBytes()) {
                    bytes += packParent(packed, nextParent);
                    nextParent++;
                }
                return packed.build();
            }
        }

        /**
         * Packs each run once into a dictionary that its positions point to. A run is not split between pages: its positions
         * after the first take no bytes.
         */
        private Block packRunsUntilPageIsFull() {
            int positions = page.getPositionCount() - nextParent;
            BytesRefBlock dictionary = null;
            IntBlock ordinals = null;
            Block result = null;
            try {
                int start = nextParent;
                int containers = 0;
                try (
                    BytesRefBlock.Builder values = context.blockFactory().newBytesRefBlockBuilder(positions);
                    IntBlock.Builder positionOrdinals = context.blockFactory().newIntBlockBuilder(positions)
                ) {
                    long bytes = 0;
                    int run = -1;
                    boolean runHasChildren = false;
                    while (hasNext() && (bytes < factory.outputPageBytes() || runs[nextParent] == run)) {
                        if (runs[nextParent] != run) {
                            run = runs[nextParent];
                            runHasChildren = hasChildren(run);
                            if (runHasChildren) {
                                bytes += appendChildren(values, run);
                                containers++;
                            }
                        }
                        if (runHasChildren) {
                            positionOrdinals.appendInt(containers - 1);
                        } else {
                            positionOrdinals.appendNull();
                        }
                        nextParent++;
                    }
                    dictionary = values.build();
                    ordinals = positionOrdinals.build();
                }
                if (containers == 0) {
                    result = context.blockFactory().newConstantNullBlock(nextParent - start);
                } else {
                    BytesRefVector dictionaryVector = dictionary.asVector();
                    dictionaryVector.incRef();
                    result = new OrdinalBytesRefBlock(ordinals, dictionaryVector);
                    ordinals = null;
                }
                return result;
            } finally {
                Releasables.closeExpectNoException(dictionary, ordinals);
            }
        }

        /** Appends the container of {@code parent}, or null when it has no children, and returns the bytes it takes. */
        private int packParent(BytesRefBlock.Builder packed, int parent) {
            if (hasChildren(parent) == false) {
                packed.appendNull();
                return 0;
            }
            return appendChildren(packed, parent);
        }

        /** Whether {@code parent} has children. Without them, the row of nulls the expansion gives for it is used up. */
        private boolean hasChildren(int parent) {
            if (hasRowOf(parent) == false) {
                throw new IllegalStateException("the parent at [" + parent + "] has no row");
            }
            if (rows.isChild(nextRow)) {
                return true;
            }
            nextRow++;
            return false;
        }

        /** Appends the container of the children of {@code parent} and returns the bytes it takes. */
        private int appendChildren(BytesRefBlock.Builder packed, int parent) {
            try (CollectionContainer objects = readChildren(parent)) {
                return CollectionContainerCodec.append(packed, objects, context.blockFactory());
            }
        }

        private CollectionContainer readChildren(int parent) {
            List<CollectionSchema.Child> schemaChildren = factory.schema().children();
            Block.Builder[] builders = new Block.Builder[schemaChildren.size()];
            Block[] fields = new Block[builders.length];
            CollectionContainer objects = null;
            try {
                for (int f = 0; f < builders.length; f++) {
                    builders[f] = PlannerUtils.toElementType(schemaChildren.get(f).type()).newBlockBuilder(1, context.blockFactory());
                }
                int count = 0;
                while (hasRowOf(parent)) {
                    int end = endOfRowsOf(parent);
                    for (int f = 0; f < builders.length; f++) {
                        builders[f].copyFrom(rows.fields()[f], nextRow, end);
                    }
                    count += end - nextRow;
                    nextRow = end;
                }
                for (int f = 0; f < builders.length; f++) {
                    fields[f] = builders[f].build();
                }
                objects = new CollectionContainer(factory.schema(), new Page(count, fields));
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

        private void releaseExpanded() {
            if (expanded != null) {
                expanded.close();
                expanded = null;
            }
        }

        private void releaseRows() {
            if (rows != null) {
                Releasables.closeExpectNoException(rows.fields());
                rows = null;
            }
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(this::releaseRows, page, expansion, this::releaseExpanded);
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
