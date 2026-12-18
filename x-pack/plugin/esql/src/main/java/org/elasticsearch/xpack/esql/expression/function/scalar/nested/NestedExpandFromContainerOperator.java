/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AbstractPageMappingOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.stream.IntStream;

/**
 * {@code NESTED_EXPAND} over a column of the {@link DataType#NESTED} type: emits one row per nested object its value holds, repeating
 * the other columns, and appends one block per field, read by its name in the value. A parent whose column has no value or no objects
 * keeps one row with null fields. A parent whose column holds several values gets the objects of all of them. The column itself is
 * null in the rows it emits, rather than a copy of the value for each object, as an expanded parent is no value of the result. Each
 * input page becomes one output page, so its size grows with the number of objects.
 */
public final class NestedExpandFromContainerOperator extends AbstractPageMappingOperator {
    static final String BREAKER_LABEL = "nested_expand";

    public record Factory(int containerChannel, List<String> names, List<DataType> types) implements Operator.OperatorFactory {
        public Factory {
            assert names.size() == types.size() : "a type for each of the fields " + names;
        }

        @Override
        public Operator get(DriverContext context) {
            return new NestedExpandFromContainerOperator(context, this);
        }

        @Override
        public String describe() {
            return "NestedExpandFromContainerOperator[columns=" + types.size() + "]";
        }
    }

    private final DriverContext context;
    private final Factory factory;

    private NestedExpandFromContainerOperator(DriverContext context, Factory factory) {
        this.context = context;
        this.factory = factory;
    }

    @Override
    protected Page process(Page page) {
        try {
            return expand(page);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            page.releaseBlocks();
        }
    }

    private Page expand(Page page) throws IOException {
        int columns = factory.types().size();
        Block.Builder[] built = new Block.Builder[columns];
        Block[] blocks = new Block[columns];
        int[] positions = new int[page.getPositionCount()];
        int count = 0;
        long reserved = 0;
        try {
            for (int c = 0; c < columns; c++) {
                built[c] = PlannerUtils.toElementType(factory.types().get(c))
                    .newBlockBuilder(page.getPositionCount(), context.blockFactory());
            }
            Block container = page.getBlock(factory.containerChannel());
            BytesRef scratch = new BytesRef();
            for (int p = 0; p < page.getPositionCount(); p++) {
                int rows = 0;
                int values = container.getValueCount(p);
                for (int v = 0; v < values; v++) {
                    BytesRef bytes = ((BytesRefBlock) container).getBytesRef(container.getFirstValueIndex(p) + v, scratch);
                    try (NestedContainerCodec.Children children = NestedContainerCodec.decode(context.blockFactory(), bytes)) {
                        int objects = children.page().getPositionCount();
                        for (int c = 0; c < columns; c++) {
                            ContainerChildPages.copyField(children, factory.names().get(c), built[c], objects);
                        }
                        rows += objects;
                    }
                }
                if (rows == 0) {
                    for (Block.Builder builder : built) {
                        builder.appendNull();
                    }
                    rows = 1;
                }
                if (count + rows > positions.length) {
                    int size = ArrayUtil.oversize(count + rows, Integer.BYTES);
                    long bytes = (long) (size - positions.length) * Integer.BYTES;
                    context.breaker().addEstimateBytesAndMaybeBreak(bytes, BREAKER_LABEL);
                    reserved += bytes;
                    positions = ArrayUtil.growExact(positions, size);
                }
                for (int r = 0; r < rows; r++) {
                    positions[count++] = p;
                }
            }
            for (int c = 0; c < columns; c++) {
                blocks[c] = built[c].build();
            }
            Page parents = rowsOfTheParents(page, positions, count);
            Page result = parents.appendBlocks(blocks);
            blocks = null;
            return result;
        } finally {
            context.breaker().addWithoutBreaking(-reserved);
            Releasables.closeExpectNoException(built);
            if (blocks != null) {
                Releasables.closeExpectNoException(blocks);
            }
        }
    }

    /** The rows of the parents' columns, with the container column null rather than a copy of its value for each object. */
    private Page rowsOfTheParents(Page page, int[] positions, int count) {
        int containerChannel = factory.containerChannel();
        int[] others = IntStream.range(0, page.getBlockCount()).filter(channel -> channel != containerChannel).toArray();
        Page withoutContainer = page.projectBlocks(others);
        Page filtered = null;
        Block[] blocks = new Block[page.getBlockCount()];
        try {
            filtered = withoutContainer.filter(true, positions, 0, count);
            for (int i = 0; i < others.length; i++) {
                blocks[others[i]] = filtered.getBlock(i);
            }
            blocks[containerChannel] = context.blockFactory().newConstantNullBlock(count);
            Page rows = new Page(count, blocks);
            filtered = null;
            blocks = null;
            return rows;
        } finally {
            withoutContainer.releaseBlocks();
            if (filtered != null) {
                filtered.releaseBlocks();
            }
            if (blocks != null && blocks[containerChannel] != null) {
                blocks[containerChannel].close();
            }
        }
    }

    @Override
    public String toString() {
        return factory.describe();
    }
}
