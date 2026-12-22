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
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.IntPredicate;

/**
 * The nested objects the value of a column of the {@link DataType#NESTED} type holds, see {@link NestedContainerCodec}. The fields are
 * read by their name in the value, and one the value does not hold is null. A parent whose column holds several values gets the
 * objects of all of them. A page ends once it holds {@code pageSize} objects, so it can hold the objects of several parents, and the
 * objects of one parent can end one page and start the next.
 */
final class ContainerChildPages implements ChildPages {
    static final int DEFAULT_PAGE_SIZE = NestedChildren.PAGE_SIZE;

    private final DriverContext context;
    private final ExpressionEvaluator container;
    private final List<String> names;
    private final List<DataType> types;
    private final int pageSize;

    ContainerChildPages(DriverContext context, ExpressionEvaluator container, List<String> names, List<DataType> types, int pageSize) {
        assert names.size() == types.size() : "a type for each of the fields " + names;
        this.context = context;
        this.container = container;
        this.names = names;
        this.types = types;
        this.pageSize = pageSize;
    }

    @Override
    public void read(Page parents, IntPredicate keepReading, Consumer<Page> consumer) {
        try (Block carried = container.eval(parents); Pending pending = new Pending()) {
            if (carried.areAllValuesNull()) {
                return;
            }
            BytesRefBlock values = (BytesRefBlock) carried;
            BytesRef scratch = new BytesRef();
            for (int p = 0; p < values.getPositionCount(); p++) {
                int count = values.getValueCount(p);
                for (int v = 0; v < count && keepReading.test(p); v++) {
                    BytesRef bytes = values.getBytesRef(values.getFirstValueIndex(p) + v, scratch);
                    try (NestedContainerCodec.Children children = NestedContainerCodec.decode(context.blockFactory(), bytes)) {
                        pending.add(p, children);
                    }
                    if (pending.rows >= pageSize) {
                        pending.emit(consumer);
                    }
                }
            }
            pending.emit(consumer);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The objects gathered since the last page, with the position of the parent that holds each. */
    private final class Pending implements AutoCloseable {
        private Block.Builder[] fields;
        private IntVector.Builder parents;
        private int rows;

        void add(int parent, NestedContainerCodec.Children children) {
            int count = children.page().getPositionCount();
            if (count == 0) {
                return;
            }
            if (fields == null) {
                parents = context.blockFactory().newIntVectorBuilder(count);
                fields = new Block.Builder[types.size()];
                for (int f = 0; f < fields.length; f++) {
                    fields[f] = PlannerUtils.toElementType(types.get(f)).newBlockBuilder(count, context.blockFactory());
                }
            }
            for (int f = 0; f < fields.length; f++) {
                copyField(children, names.get(f), fields[f], count);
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
                for (int f = 0; f < fields.length; f++) {
                    blocks[f + 1] = fields[f].build();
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

    /**
     * Copies the field {@code name} of the {@code count} objects of {@code children} into {@code target}, or nulls where the value
     * does not hold that field.
     */
    static void copyField(NestedContainerCodec.Children children, String name, Block.Builder target, int count) {
        int index = children.names().indexOf(name);
        if (index < 0) {
            for (int i = 0; i < count; i++) {
                target.appendNull();
            }
            return;
        }
        target.copyFrom(children.page().getBlock(index), 0, count);
    }

    @Override
    public void close() {
        Releasables.close(container);
    }
}
