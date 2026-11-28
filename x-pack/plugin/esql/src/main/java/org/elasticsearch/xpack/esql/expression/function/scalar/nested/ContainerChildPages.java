/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.IntPredicate;

/**
 * The children a container column carries. A parent whose container holds several values, one for each document the lookup
 * matched, gets the children of all of them. The pages' blocks take the given element types, because a parent whose children are
 * all null decodes to a block of no type. A page ends once it holds {@code pageSize} children, so it can hold the children of
 * several parents, and a parent's children can end one page and start the next.
 */
final class ContainerChildPages implements ChildPages {
    static final int DEFAULT_PAGE_SIZE = NestedChildren.PAGE_SIZE;

    static ChildPages.Factory ofEvaluator(ExpressionEvaluator.Factory container, List<ElementType> types) {
        return context -> new ContainerChildPages(context, container.get(context), types, DEFAULT_PAGE_SIZE);
    }

    private final DriverContext context;
    private final ExpressionEvaluator container;
    private final List<ElementType> types;
    private final int pageSize;

    ContainerChildPages(DriverContext context, ExpressionEvaluator container, List<ElementType> types, int pageSize) {
        this.context = context;
        this.container = container;
        this.types = types;
        this.pageSize = pageSize;
    }

    @Override
    public void read(Page parents, IntPredicate keepReading, Consumer<Page> consumer) {
        try {
            try (Block carried = container.eval(parents)) {
                read((BytesRefBlock) carried, keepReading, consumer);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void read(BytesRefBlock carried, IntPredicate keepReading, Consumer<Page> consumer) throws IOException {
        try (Pending pending = new Pending()) {
            BytesRef scratch = new BytesRef();
            for (int p = 0; p < carried.getPositionCount(); p++) {
                int values = carried.getValueCount(p);
                for (int v = 0; v < values && keepReading.test(p); v++) {
                    try (
                        Page children = NestedContainerCodec.decode(
                            context.blockFactory(),
                            carried.getBytesRef(carried.getFirstValueIndex(p) + v, scratch)
                        )
                    ) {
                        pending.add(p, children);
                    }
                    if (pending.rows >= pageSize) {
                        pending.emit(consumer);
                    }
                }
            }
            pending.emit(consumer);
        }
    }

    /** The children gathered since the last page, with the position of the parent that owns each. */
    private final class Pending implements AutoCloseable {
        private Block.Builder[] fields;
        private IntVector.Builder parents;
        private int rows;

        void add(int parent, Page children) {
            int count = children.getPositionCount();
            if (count == 0) {
                return;
            }
            if (fields == null) {
                parents = context.blockFactory().newIntVectorBuilder(count);
                fields = new Block.Builder[types.size()];
                for (int c = 0; c < fields.length; c++) {
                    fields[c] = types.get(c).newBlockBuilder(count, context.blockFactory());
                }
            }
            for (int c = 0; c < fields.length; c++) {
                fields[c].copyFrom(children.getBlock(c), 0, count);
            }
            for (int i = 0; i < count; i++) {
                parents.appendInt(parent);
            }
            rows += count;
        }

        void emit(Consumer<Page> consumer) {
            if (rows == 0) {
                return;
            }
            Block[] blocks = new Block[fields.length + 1];
            Page page = null;
            try {
                blocks[0] = parents.build().asBlock();
                for (int c = 0; c < fields.length; c++) {
                    blocks[c + 1] = fields[c].build();
                }
                page = new Page(rows, blocks);
                consumer.accept(page);
            } finally {
                if (page != null) {
                    page.releaseBlocks();
                } else {
                    Releasables.closeExpectNoException(blocks);
                }
                close();
                rows = 0;
            }
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(parents);
            if (fields != null) {
                Releasables.closeExpectNoException(fields);
            }
            parents = null;
            fields = null;
        }
    }

    @Override
    public void close() {
        Releasables.close(container);
    }
}
