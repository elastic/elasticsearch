/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AbstractPageMappingOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Releasables;

import java.util.List;

/**
 * PROTOTYPE (map type). Loads the struct fields of one {@code map} as columns of the row: for each field, its values across the
 * row's structs as one multivalue, null for a row with no struct or no value, the row count unchanged. The structs come from
 * {@link NestedChildren}, whatever source the shard has (child documents or a {@code flattened} field's entries), and all the
 * fields of the map are read in one pass. Field extraction plans it for the columns a {@code StructFieldEsField} marks, so it
 * sits where any field load sits: after a {@code LIMIT} or {@code TopN}.
 */
public final class NestedGatherOperator extends AbstractPageMappingOperator {
    public record Factory(int docChannel, NestedChildren.Factory children, String path, List<ElementType> types)
        implements
            Operator.OperatorFactory {
        @Override
        public Operator get(DriverContext context) {
            return new NestedGatherOperator(context, this);
        }

        @Override
        public String describe() {
            return "NestedGatherOperator[path=" + path + "]";
        }
    }

    private final DriverContext context;
    private final Factory factory;
    private final NestedChildren children;

    private NestedGatherOperator(DriverContext context, Factory factory) {
        this.context = context;
        this.factory = factory;
        this.children = factory.children().get(context);
    }

    @Override
    protected Page process(Page page) {
        int columns = factory.types().size();
        int parents = page.getPositionCount();
        Block.Builder[] builders = new Block.Builder[columns];
        Block[] blocks = new Block[columns];
        boolean success = false;
        try {
            for (int c = 0; c < columns; c++) {
                builders[c] = factory.types().get(c).newBlockBuilder(parents, context.blockFactory());
            }
            Gather gather = new Gather(builders, factory.types());
            DocVector docs = ((DocBlock) page.getBlock(factory.docChannel())).asVector();
            // PROTOTYPE cost: values are copied one by one, boxed
            children.read(docs, p -> true, gather::accept);
            gather.finishTo(parents);
            for (int c = 0; c < columns; c++) {
                blocks[c] = builders[c].build();
            }
            success = true;
        } finally {
            Releasables.closeExpectNoException(builders);
            if (success == false) {
                Releasables.closeExpectNoException(blocks);
                page.releaseBlocks();
            }
        }
        return page.appendBlocks(blocks);
    }

    /** Appends the values of each parent's structs, in parent order, as one position per parent. */
    private static final class Gather {
        private final Block.Builder[] builders;
        private final List<ElementType> types;
        private final boolean[] open;
        /** The parent whose position is being filled; every parent before it has its position. */
        private int current;

        Gather(Block.Builder[] builders, List<ElementType> types) {
            this.builders = builders;
            this.types = types;
            this.open = new boolean[builders.length];
        }

        void accept(Page loaded) {
            IntVector parents = loaded.<IntBlock>getBlock(0).asVector();
            for (int s = 0; s < loaded.getPositionCount(); s++) {
                finishTo(parents.getInt(s));
                for (int c = 0; c < builders.length; c++) {
                    Object value = BlockUtils.toJavaObject(loaded.getBlock(1 + c), s);
                    if (value == null) {
                        continue;
                    }
                    if (open[c] == false) {
                        builders[c].beginPositionEntry();
                        open[c] = true;
                    }
                    if (value instanceof List<?> values) {
                        for (Object v : values) {
                            BlockUtils.appendValue(builders[c], v, types.get(c));
                        }
                    } else {
                        BlockUtils.appendValue(builders[c], value, types.get(c));
                    }
                }
            }
        }

        /** Closes the positions of the parents before {@code parent}: their values, or null when they had none. */
        void finishTo(int parent) {
            for (; current < parent; current++) {
                for (int c = 0; c < builders.length; c++) {
                    if (open[c]) {
                        builders[c].endPositionEntry();
                        open[c] = false;
                    } else {
                        builders[c].appendNull();
                    }
                }
            }
        }
    }

    @Override
    public String toString() {
        return factory.describe();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(super::close, children);
    }
}
