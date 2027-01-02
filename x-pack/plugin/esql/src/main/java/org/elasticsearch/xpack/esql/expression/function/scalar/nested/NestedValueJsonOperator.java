/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AbstractPageMappingOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.action.ResponseValueUtils;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;

/**
 * Replaces the values of columns of the {@link DataType#NESTED} type, each written by {@link CollectionContainerCodec} with the schema
 * the plan gives the column, by the json arrays of their nested objects, as a column of the flattened type holds json. The coordinator
 * runs it before the result is built, so the result holds json, which the formatters write as it is, and the schema stays in the plan.
 */
public final class NestedValueJsonOperator extends AbstractPageMappingOperator {
    /**
     * Converts the column at each of {@code channels} with the schema at the same index of {@code schemas}.
     */
    public record Factory(int[] channels, List<CollectionSchema> schemas, ZoneId zoneId) implements Operator.OperatorFactory {
        public Factory {
            if (channels.length != schemas.size()) {
                throw new IllegalArgumentException("[" + channels.length + "] channels for [" + schemas.size() + "] schemas");
            }
            schemas = List.copyOf(schemas);
        }

        @Override
        public Operator get(DriverContext context) {
            return new NestedValueJsonOperator(context.blockFactory(), this);
        }

        @Override
        public String describe() {
            return "NestedValueJsonOperator[channels=" + Arrays.toString(channels) + "]";
        }
    }

    private final BlockFactory blockFactory;
    private final Factory factory;

    private NestedValueJsonOperator(BlockFactory blockFactory, Factory factory) {
        this.blockFactory = blockFactory;
        this.factory = factory;
    }

    @Override
    protected Page process(Page page) {
        Block[] converted = new Block[factory.channels.length];
        boolean success = false;
        try {
            for (int c = 0; c < converted.length; c++) {
                converted[c] = convert(page.getBlock(factory.channels[c]), factory.schemas.get(c));
            }
            Block[] blocks = new Block[page.getBlockCount()];
            for (int b = 0; b < blocks.length; b++) {
                blocks[b] = page.getBlock(b);
            }
            for (int c = 0; c < converted.length; c++) {
                blocks[factory.channels[c]] = converted[c];
            }
            Page result = new Page(page.batchMetadata(), blocks);
            success = true;
            return result;
        } finally {
            if (success) {
                for (int channel : factory.channels) {
                    page.getBlock(channel).close();
                }
            } else {
                Releasables.closeExpectNoException(Releasables.wrap(converted), page::releaseBlocks);
            }
        }
    }

    private Block convert(Block block, CollectionSchema schema) {
        if (block.areAllValuesNull()) {
            block.incRef();
            return block;
        }
        return convertEach((BytesRefBlock) block, schema);
    }

    private BytesRefBlock convertEach(BytesRefBlock block, CollectionSchema schema) {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(block.getPositionCount())) {
            BytesRef scratch = new BytesRef();
            for (int p = 0; p < block.getPositionCount(); p++) {
                int count = block.getValueCount(p);
                if (count == 0) {
                    builder.appendNull();
                    continue;
                }
                int first = block.getFirstValueIndex(p);
                if (count > 1) {
                    builder.beginPositionEntry();
                }
                for (int v = first; v < first + count; v++) {
                    ResponseValueUtils.appendNestedAsJson(builder, blockFactory, block.getBytesRef(v, scratch), schema, factory.zoneId);
                }
                if (count > 1) {
                    builder.endPositionEntry();
                }
            }
            return builder.build();
        }
    }

    @Override
    public String toString() {
        return factory.describe();
    }
}
