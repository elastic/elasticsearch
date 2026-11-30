/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElementColumns;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

/**
 * The children of a dataset's rows: the element columns a format reader carried beside them in the
 * {@link NestedElementColumns} layout, read element by element.
 */
public final class ColumnNestedChildSource implements NestedChildSource {

    /**
     * @param elementsChannel the channel of the element counts
     * @param valuesChannels  per leaf, the channel of its values
     * @param countsChannels  per leaf, the channel of its counts
     * @param types           per leaf, its type
     */
    public record Factory(int elementsChannel, int[] valuesChannels, int[] countsChannels, List<DataType> types)
        implements
            NestedChildSource.Factory {
        public Factory {
            if (valuesChannels.length != types.size() || countsChannels.length != types.size()) {
                throw new IllegalArgumentException("each of the [" + types.size() + "] leaves needs a values and a counts channel");
            }
        }

        @Override
        public NestedChildSource get(DriverContext context) {
            return new ColumnNestedChildSource(this, context.blockFactory());
        }
    }

    private final Factory factory;
    private final BlockFactory blockFactory;

    private ColumnNestedChildSource(Factory factory, BlockFactory blockFactory) {
        this.factory = factory;
        this.blockFactory = blockFactory;
    }

    @Override
    public void read(Page parents, Consumer<Page> consumer) {
        int leaves = factory.types().size();
        Block[] values = new Block[leaves];
        Block[] counts = new Block[leaves];
        for (int l = 0; l < leaves; l++) {
            values[l] = parents.getBlock(factory.valuesChannels()[l]);
            counts[l] = parents.getBlock(factory.countsChannels()[l]);
        }
        NestedElementColumns.Cursor cursor = new NestedElementColumns.Cursor(parents.getBlock(factory.elementsChannel()), values, counts);
        Children children = new Children(leaves);
        try {
            // Inside the try: the builders are charged as they are made, so a trip on one releases those made before it
            children.start();
            for (int row = 0; row < parents.getPositionCount(); row++) {
                int elements = cursor.row(row);
                for (int e = 0; e < elements; e++) {
                    children.parents.appendInt(row);
                    for (int l = 0; l < leaves; l++) {
                        cursor.appendElement(l, children.leaves[l]);
                    }
                    cursor.nextElement();
                    if (++children.count == NestedChildren.PAGE_SIZE) {
                        children.emit(consumer);
                    }
                }
            }
            if (children.count > 0) {
                children.emit(consumer);
            }
        } finally {
            children.close();
        }
    }

    /** One page of children being built. */
    private final class Children {
        private final Block.Builder[] leaves;
        private IntVector.Builder parents;
        private int count;

        Children(int leaves) {
            this.leaves = new Block.Builder[leaves];
        }

        void start() {
            count = 0;
            parents = blockFactory.newIntVectorBuilder(NestedChildren.PAGE_SIZE);
            for (int l = 0; l < leaves.length; l++) {
                leaves[l] = PlannerUtils.toElementType(factory.types().get(l)).newBlockBuilder(NestedChildren.PAGE_SIZE, blockFactory);
            }
        }

        /** Hands the page built so far to {@code consumer}, releases it once it returns, and starts the next. */
        void emit(Consumer<Page> consumer) {
            Block[] blocks = new Block[1 + leaves.length];
            try {
                blocks[0] = parents.build().asBlock();
                for (int l = 0; l < leaves.length; l++) {
                    blocks[1 + l] = leaves[l].build();
                }
                close();
                Page page = new Page(count, blocks);
                blocks = null;
                try {
                    consumer.accept(page);
                } finally {
                    page.releaseBlocks();
                }
            } finally {
                if (blocks != null) {
                    Releasables.closeExpectNoException(blocks);
                }
            }
            start();
        }

        /** Releases the builders of the page in progress; safe to call more than once. */
        void close() {
            Releasables.closeExpectNoException(parents);
            Releasables.closeExpectNoException(leaves);
            parents = null;
            Arrays.fill(leaves, null);
        }
    }

    @Override
    public void close() {}
}
